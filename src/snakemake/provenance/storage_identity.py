"""Content identity for storage-backed files.

Object stores already answer the question Snakemake needs. S3 has ETags and
version ids, GCS has generation numbers, Azure has ETags -- each a strong,
opaque token that changes exactly when the object does. Reading one costs a
metadata call and no transfer, which matters when the object is a hundred
gigabytes and lives on the other side of a network.

This module defines the capability a storage plugin can advertise to expose
such a token, plus an adapter that gets the best identity available from
plugins that do not implement it yet. Nothing here compares timestamps for
ordering: even the weakest fallback is only ever checked for equality against a
value previously recorded from the same backend.
"""

from __future__ import annotations

__authors__ = "Johannes Köster, Sven Nahnsen"
__copyright__ = "Copyright 2022, Johannes Köster, Sven Nahnsen"
__email__ = "johannes.koester@uni-due.de"
__license__ = "MIT"

from abc import abstractmethod
from typing import Optional

from snakemake_interface_common.exceptions import WorkflowError
from snakemake_interface_storage_plugins.common import Operation
from snakemake_interface_storage_plugins.storage_object import StorageObjectRead

from snakemake.provenance.identity import (
    UNKNOWN,
    FileIdentity,
    storage_identity,
    weak_identity,
)

#: Attributes commonly exposed by storage plugins that already hold a native
#: version token but do not (yet) advertise the capability.
_DUCK_TYPED_TOKENS = ("content_identity", "etag", "version_id", "generation")


class StorageObjectIdentity(StorageObjectRead):
    """Capability: this backend can name an object's content state directly.

    Implementations return an opaque token -- an ETag, a version id, a
    generation number, a digest -- that differs whenever the object's content
    differs. The token is never parsed or ordered, only compared.

    Vendored here so the fork can use it before the capability exists upstream
    in snakemake-interface-storage-plugins; plugins that do not implement it are
    handled by :func:`resolve_storage_identity`.
    """

    @abstractmethod
    def content_identity(self) -> Optional[str]:
        """Return an opaque token identifying this object's content, or None."""
        ...

    async def managed_content_identity(self) -> Optional[str]:
        try:
            # The interface's Operation enum has no identity bucket, so bill
            # this to MTIME -- the metadata call it replaces.
            async with self._rate_limiter(Operation.MTIME):
                return self.content_identity()
        except Exception as e:
            self._raise_object_not_found_if_not_exists()
            raise WorkflowError(
                f"Failed to get content identity of {self.print_query}", e
            )


def _scheme(storage_object) -> str:
    provider = getattr(storage_object, "provider", None)
    return (
        type(provider).__module__.removeprefix("snakemake_storage_plugin_") or "storage"
    )


async def _native_token(storage_object) -> Optional[str]:
    """Ask the backend for a version token, however it chooses to offer one."""
    if isinstance(storage_object, StorageObjectIdentity):
        return await storage_object.managed_content_identity()

    # Duck typing covers plugins that expose a token without inheriting the
    # capability, which is the common case until it exists upstream.
    for attribute in _DUCK_TYPED_TOKENS:
        candidate = getattr(storage_object, attribute, None)
        if candidate is None:
            continue
        value = candidate() if callable(candidate) else candidate
        if value:
            return str(value)
    return None


async def resolve_storage_identity(storage_object) -> FileIdentity:
    """Best available identity for a storage object.

    Tried in order of how much the backend actually tells us:

    1. a native version token (ETag, generation, version id);
    2. ``checksum()``, which the storage plugin interface already defines as an
       optional capability;
    3. mtime and size together, as a weak identity.

    The weak fallback still carries no ordering: it is compared only against a
    value recorded from this same backend, so no clock needs to agree with any
    other.
    """
    scheme = _scheme(storage_object)

    token = await _native_token(storage_object)
    if token:
        return storage_identity(scheme, token)

    checksum = await storage_object.managed_checksum()
    if checksum:
        return storage_identity(scheme, checksum)

    try:
        mtime = await storage_object.managed_mtime()
        size = await storage_object.managed_size()
    except Exception:
        # An object we cannot describe is one we must not claim is unchanged.
        return UNKNOWN
    if mtime is None:
        return UNKNOWN
    return weak_identity(mtime, size)
