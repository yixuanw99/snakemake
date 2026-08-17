"""A local-filesystem-backed storage plugin whose clock and identity capability
are injectable, for testing staleness detection under clock skew.

The plugin is registered in-process (see :mod:`tests.fakestorage`), so no
package needs to be installed and no network or credentials are involved.

Three knobs matter:

``clock_offset``
    Added to every mtime the backend reports. This simulates a storage service
    whose clock disagrees with the host running Snakemake. Several backends can
    be registered with different offsets to build a DAG spanning mutually
    contradictory clock domains.

``identity_mode``
    Which content-identity capability the backend advertises:

    ``native``    implements ``content_identity()`` (the capability Snakemake
                  prefers), returning an ETag-like token.
    ``checksum``  implements only ``checksum()``, which already exists in
                  snakemake-interface-storage-plugins.
    ``none``      offers neither, so Snakemake must fall back to a weak
                  identity built from mtime and size.

``mtime_jitter``
    Adds a deterministic per-query wobble to reported mtimes, simulating a
    backend that is not even self-consistent between calls.
"""

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, List, Optional
import hashlib
import os
import shutil

from snakemake_interface_storage_plugins.io import (
    IOCacheStorageInterface,
    Mtime,
)
from snakemake_interface_storage_plugins.settings import StorageProviderSettingsBase
from snakemake_interface_storage_plugins.storage_object import (
    StorageObjectGlob,
    StorageObjectRead,
    StorageObjectTouch,
    StorageObjectWrite,
)
from snakemake_interface_storage_plugins.storage_provider import (
    ExampleQuery,
    Operation,
    QueryType,
    StorageProviderBase,
    StorageQueryValidationResult,
)

NATIVE = "native"
CHECKSUM = "checksum"
NONE = "none"


@dataclass
class FakeStorageSettings(StorageProviderSettingsBase):
    clock_offset: float = field(
        default=0.0,
        metadata={
            "help": "Seconds added to every mtime reported by this backend.",
            "env_var": True,
        },
    )
    identity_mode: str = field(
        default=NATIVE,
        metadata={
            "help": f"One of {NATIVE}, {CHECKSUM}, {NONE}.",
            "env_var": True,
        },
    )
    mtime_jitter: float = field(
        default=0.0,
        metadata={
            "help": "Deterministic per-query wobble added to reported mtimes.",
            "env_var": True,
        },
    )


class FakeStorageProvider(StorageProviderBase):
    @classmethod
    def example_queries(cls) -> List[ExampleQuery]:
        return [
            ExampleQuery(
                query="fake/test.txt",
                type=QueryType.ANY,
                description="A path below the fake storage root.",
            )
        ]

    def rate_limiter_key(self, query: str, operation: Operation) -> Any:
        return "fake"

    def default_max_requests_per_second(self) -> float:
        return 100.0

    def use_rate_limiter(self) -> bool:
        return False

    @classmethod
    def is_valid_query(cls, query: str) -> StorageQueryValidationResult:
        try:
            Path(query)
        except Exception:
            return StorageQueryValidationResult(
                query=query, valid=False, reason="Query is not a valid path."
            )
        return StorageQueryValidationResult(query=query, valid=True)

    def list_objects(self, query: Any) -> Iterable[str]:
        path = Path(query)
        if path.is_dir():
            return map(str, path.rglob("*"))
        elif path.exists():
            return (str(path),)
        return ()


class FakeStorageObject(
    StorageObjectRead, StorageObjectWrite, StorageObjectGlob, StorageObjectTouch
):
    def __post_init__(self):
        self.query_path = Path(self.query)

    # -- configuration -----------------------------------------------------

    @property
    def _settings(self) -> FakeStorageSettings:
        return self.provider.settings

    @property
    def clock_offset(self) -> float:
        return float(getattr(self._settings, "clock_offset", 0.0) or 0.0)

    @property
    def identity_mode(self) -> str:
        return getattr(self._settings, "identity_mode", NATIVE) or NATIVE

    def _jitter(self) -> float:
        amount = float(getattr(self._settings, "mtime_jitter", 0.0) or 0.0)
        if not amount:
            return 0.0
        # Deterministic in the query, so a test can predict the reported value.
        digest = hashlib.sha256(self.query.encode()).digest()
        return amount * (digest[0] / 255.0)

    # -- read --------------------------------------------------------------

    async def inventory(self, cache: IOCacheStorageInterface):
        key = self.cache_key()
        if key in cache.exists_in_storage:
            return
        if not self.exists():
            cache.exists_in_storage[key] = False
            return
        cache.mtime[key] = Mtime(storage=self.mtime())
        cache.size[key] = self.size()
        cache.exists_in_storage[key] = True

    def get_inventory_parent(self) -> Optional[str]:
        parent = self.query_path.parent
        return None if parent == Path(".") else str(parent)

    def local_suffix(self) -> str:
        return self.query.removeprefix("/")

    def cleanup(self):
        pass

    def exists(self) -> bool:
        return self.query_path.exists()

    def mtime(self) -> float:
        """The whole point of this plugin: a clock that is not the host's."""
        return self.query_path.lstat().st_mtime + self.clock_offset + self._jitter()

    def size(self) -> int:
        if self.query_path.is_dir():
            return 0
        return self.query_path.stat().st_size

    def _content_digest(self) -> Optional[str]:
        if not self.query_path.exists() or self.query_path.is_dir():
            return None
        h = hashlib.sha256()
        with open(self.query_path, "rb") as f:
            for chunk in iter(lambda: f.read(1024 * 1024), b""):
                h.update(chunk)
        return h.hexdigest()

    def checksum(self) -> Optional[str]:
        if self.identity_mode != CHECKSUM:
            return None
        digest = self._content_digest()
        return None if digest is None else f"sha256:{digest}"

    def content_identity(self) -> Optional[str]:
        """An ETag-like opaque token, as S3/GCS/Azure would provide."""
        if self.identity_mode != NATIVE:
            return None
        digest = self._content_digest()
        if digest is None:
            return None
        return f"etag-{digest[:32]}"

    def retrieve_object(self):
        local = self.local_path()
        local.parent.mkdir(parents=True, exist_ok=True)
        if self.query_path.is_dir():
            if local.exists():
                shutil.rmtree(local)
            shutil.copytree(self.query_path, local)
        else:
            shutil.copy2(self.query_path, local)

    # -- write -------------------------------------------------------------

    def store_object(self):
        local = self.local_path()
        self.query_path.parent.mkdir(parents=True, exist_ok=True)
        if local.is_dir():
            if self.query_path.exists():
                shutil.rmtree(self.query_path, ignore_errors=True)
            shutil.copytree(local, self.query_path)
        else:
            shutil.copy2(local, self.query_path)

    def remove(self):
        if self.query_path.is_dir():
            shutil.rmtree(self.query_path, ignore_errors=True)
        else:
            self.query_path.unlink(missing_ok=True)

    # -- glob / touch ------------------------------------------------------

    def list_candidate_matches(self) -> Iterable[str]:
        return self.provider.list_objects(self.query)

    def touch(self):
        if self.query_path.exists():
            os.utime(self.query_path)
        else:
            self.query_path.parent.mkdir(parents=True, exist_ok=True)
            self.query_path.touch()
