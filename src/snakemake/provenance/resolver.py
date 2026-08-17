"""Resolving a workflow file to its content identity."""

from __future__ import annotations

__authors__ = "Johannes Köster, Sven Nahnsen"
__copyright__ = "Copyright 2022, Johannes Köster, Sven Nahnsen"
__email__ = "johannes.koester@uni-due.de"
__license__ = "MIT"

from typing import TYPE_CHECKING, Optional

from snakemake.provenance.identity import (
    UNKNOWN,
    FileIdentity,
    IdentityCache,
    compute_local_identity,
)
from snakemake.provenance.storage_identity import resolve_storage_identity

if TYPE_CHECKING:
    from snakemake.io import _IOFile


def identity_key(f: "_IOFile") -> str:
    """A name for a file that stays the same between runs.

    Storage files are named by their query rather than by wherever they happen
    to have been retrieved to, and files pulled through the source cache by the
    path they actually came from -- the cache puts each run's copy under a fresh
    temporary directory, so the cache path is different every time and would
    make every recorded identity unfindable on the next run.
    """
    from snakemake.io import get_flag_value, is_flagged

    if f.is_storage:
        return str(f.storage_object.query)
    if is_flagged(f, "sourcecache_entry"):
        return str(get_flag_value(f, "sourcecache_entry"))
    return str(f)


class IdentityResolver:
    """Answers "what is this file, right now?" without consulting a clock.

    A file that exists is identified from its content, so an edit made outside
    the workflow is still noticed. A file that no longer exists -- the usual
    fate of ``temp()`` output -- falls back to the identity recorded when it was
    produced, which is why deleting temporary files does not force everything
    downstream to be rebuilt.
    """

    def __init__(self, workflow) -> None:
        self.workflow = workflow
        self.cache = IdentityCache()

    @property
    def _max_full_hash_size(self) -> int:
        return self.workflow.dag_settings.max_checksum_file_size

    @property
    def _force_full(self) -> bool:
        return self.workflow.dag_settings.full_file_identity

    def _recorded_identity(self, f: "_IOFile") -> FileIdentity:
        record = self.workflow.persistence.metadata(f)
        if record is None:
            return UNKNOWN
        return FileIdentity.deserialize(getattr(record, "output_identity", None))

    async def identity(self, f: "_IOFile") -> FileIdentity:
        """Identity of a file, preferring what is actually on disk or in storage."""
        if f.is_ancient:
            # Ancient inputs are declared irrelevant to whether a job is out of
            # date, so they contribute nothing to identify.
            return UNKNOWN

        if f.is_storage:
            if await f.exists_in_storage():
                return await resolve_storage_identity(f.storage_object)
            return self._recorded_identity(f)

        if await f.exists_local():
            identity = self.cache.get(f)
            if identity is not None:
                return identity
            identity = compute_local_identity(
                str(f),
                max_full_hash_size=self._max_full_hash_size,
                force_full=self._force_full,
            )
            self.cache.put(f, identity)
            return identity

        return self._recorded_identity(f)

    async def output_identity(self, f: "_IOFile") -> Optional[str]:
        """Serialized identity to record for a freshly produced output file."""
        identity = await self.identity(f)
        return identity.serialize() if identity.is_known else None

    def clear(self) -> None:
        self.cache.clear()
