"""Content identity for files, as an alternative to comparing modification times.

The rule this module exists to enforce is that identities are **only ever
compared for equality**. Two timestamps taken from different machines cannot be
ordered reliably -- that is what makes clock skew a correctness problem rather
than a cosmetic one -- but asking whether a recorded token still matches the
current one needs no shared time base at all.

An mtime may still appear *inside* an identity (see ``weak``) or as a key in the
fingerprint cache. Neither reintroduces the problem: both are equality tests
against a value recorded from the same source.
"""

from __future__ import annotations

__authors__ = "Johannes Köster, Sven Nahnsen"
__copyright__ = "Copyright 2022, Johannes Köster, Sven Nahnsen"
__email__ = "johannes.koester@uni-due.de"
__license__ = "MIT"

from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Optional
import hashlib
import os

# Bump whenever the way any identity is computed changes, so that recorded
# identities from an older scheme never compare equal to new ones.
IDENTITY_SCHEME_VERSION = 1

#: Number of blocks sampled from a large file, and their size. Sampling a fixed
#: number of blocks keeps the cost of identifying a file independent of how big
#: it is, which is what makes this affordable for the multi-gigabyte files
#: typical of bioinformatics workflows.
SAMPLE_BLOCKS = 8
SAMPLE_BLOCK_SIZE = 1024 * 1024

_ALGORITHM = "sha256"


class IdentityKind(Enum):
    CONTENT = "content"
    SAMPLED = "sampled"
    STORAGE = "storage"
    WEAK = "weak"
    DERIVED = "derived"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class FileIdentity:
    """An opaque token standing for the content state of a file.

    Instances are compared with ``==`` and never with ``<`` or ``>``. An
    ``UNKNOWN`` identity is deliberately unequal to everything, including
    another ``UNKNOWN``, so that "we cannot tell" always means "rerun".
    """

    kind: IdentityKind
    value: str

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, FileIdentity):
            return NotImplemented
        if self.kind is IdentityKind.UNKNOWN or other.kind is IdentityKind.UNKNOWN:
            return False
        return self.kind is other.kind and self.value == other.value

    def __hash__(self) -> int:
        return hash((self.kind, self.value))

    @property
    def is_known(self) -> bool:
        return self.kind is not IdentityKind.UNKNOWN

    def serialize(self) -> str:
        return f"{self.kind.value}:{self.value}"

    @classmethod
    def deserialize(cls, token: Optional[str]) -> "FileIdentity":
        if not token:
            return UNKNOWN
        kind, _, value = token.partition(":")
        try:
            return cls(IdentityKind(kind), value)
        except ValueError:
            # A token written by an older or unknown scheme. Treating it as
            # unknown means we rerun rather than trust something we cannot read.
            return UNKNOWN

    def __str__(self) -> str:
        return self.serialize()


UNKNOWN = FileIdentity(IdentityKind.UNKNOWN, "")


def content_identity(digest: str) -> FileIdentity:
    return FileIdentity(IdentityKind.CONTENT, f"{_ALGORITHM}:{digest}")


def sampled_identity(digest: str, size: int) -> FileIdentity:
    return FileIdentity(IdentityKind.SAMPLED, f"{_ALGORITHM}:{digest}:{size}")


def storage_identity(scheme: str, token: str) -> FileIdentity:
    return FileIdentity(IdentityKind.STORAGE, f"{scheme}:{token}")


def weak_identity(mtime: float, size: int) -> FileIdentity:
    """Identity for backends offering nothing better than an mtime.

    Still clock-safe: this is only ever compared against a value recorded from
    the same backend, so no cross-clock ordering is implied.
    """
    return FileIdentity(IdentityKind.WEAK, f"{mtime!r}:{size}")


def derived_identity(producer_identity: str) -> FileIdentity:
    """Identity of a file taken from the record of the job that produced it."""
    return FileIdentity(IdentityKind.DERIVED, producer_identity)


def _sample_offsets(size: int, blocks: int, block_size: int) -> list[int]:
    """Evenly spread block offsets across a file, first and last included.

    Spreading the blocks rather than taking only the head and tail means an edit
    in the middle of a large file has a good chance of being seen, while the
    number of reads stays constant.
    """
    if size <= blocks * block_size:
        return [0]
    last = size - block_size
    return [round(i * last / (blocks - 1)) for i in range(blocks)]


def compute_sampled_hash(
    path: os.PathLike | str,
    size: int,
    blocks: int = SAMPLE_BLOCKS,
    block_size: int = SAMPLE_BLOCK_SIZE,
) -> str:
    """Hash a fixed number of blocks plus the size, in O(1) reads.

    Unlike a stat fingerprint this survives copying, rsync and restore from
    backup, because it depends only on the bytes. Unlike a full hash it can miss
    an edit that falls entirely between sampled blocks; workflows that cannot
    accept that can force full hashing.
    """
    h = hashlib.sha256()
    h.update(str(size).encode())
    offsets = _sample_offsets(size, blocks, block_size)
    with open(path, "rb") as f:
        for offset in offsets:
            f.seek(offset)
            h.update(f.read(block_size))
    return h.hexdigest()


def compute_full_hash(path: os.PathLike | str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(SAMPLE_BLOCK_SIZE), b""):
            h.update(chunk)
    return h.hexdigest()


def compute_directory_identity(
    path: os.PathLike | str,
    max_full_hash_size: int,
    force_full: bool = False,
) -> FileIdentity:
    """Identify a directory from the files it contains.

    A directory has no bytes of its own, so its identity combines the identity
    of everything below it with the relative paths those files sit at. Adding,
    removing, renaming or editing a file therefore changes it, while touching
    the directory does not.

    ``.snakemake_timestamp`` is excluded: it is Snakemake's own marker for when
    the directory was produced, and including it would make a directory's
    identity depend on a clock again.
    """
    root = Path(path)
    h = hashlib.sha256()
    try:
        entries = sorted(p for p in root.rglob("*") if p.is_file())
    except OSError:
        return UNKNOWN
    for entry in entries:
        if entry.name == ".snakemake_timestamp":
            continue
        member = compute_local_identity(entry, max_full_hash_size, force_full)
        if not member.is_known:
            return UNKNOWN
        h.update(str(entry.relative_to(root)).encode())
        h.update(member.serialize().encode())
    return FileIdentity(IdentityKind.CONTENT, f"dir:{_ALGORITHM}:{h.hexdigest()}")


def compute_local_identity(
    path: os.PathLike | str,
    max_full_hash_size: int,
    force_full: bool = False,
) -> FileIdentity:
    """Identify a local file or directory from its content."""
    p = Path(path)
    try:
        stat = p.stat()
    except OSError:
        return UNKNOWN
    if p.is_dir():
        return compute_directory_identity(p, max_full_hash_size, force_full)
    if not p.is_file():
        # Sockets, FIFOs and devices have no content that can be read twice.
        return UNKNOWN
    size = stat.st_size
    if force_full or size <= max_full_hash_size:
        return content_identity(compute_full_hash(p))
    return sampled_identity(compute_sampled_hash(p, size), size)


@dataclass(frozen=True)
class Fingerprint:
    """Cheap stat-based key for caching an identity.

    The mtime here is a cache key, not an ordering: a hit means "the file has
    not been touched since we hashed it", which is a same-machine equality
    question and so unaffected by any other clock in the system.
    """

    dev: int
    inode: int
    size: int
    mtime_ns: int
    ctime_ns: int

    @classmethod
    def of(cls, path: os.PathLike | str) -> Optional["Fingerprint"]:
        try:
            stat = os.stat(path, follow_symlinks=True)
        except OSError:
            return None
        return cls(
            dev=stat.st_dev,
            inode=stat.st_ino,
            size=stat.st_size,
            mtime_ns=stat.st_mtime_ns,
            ctime_ns=stat.st_ctime_ns,
        )


class IdentityCache:
    """Maps a file's fingerprint to its identity, so repeats cost one stat."""

    def __init__(self) -> None:
        self._by_path: dict[str, tuple[Fingerprint, FileIdentity]] = {}

    def get(self, path: os.PathLike | str) -> Optional[FileIdentity]:
        key = str(path)
        entry = self._by_path.get(key)
        if entry is None:
            return None
        fingerprint, identity = entry
        current = Fingerprint.of(key)
        if current is None or current != fingerprint:
            self._by_path.pop(key, None)
            return None
        return identity

    def put(self, path: os.PathLike | str, identity: FileIdentity) -> None:
        fingerprint = Fingerprint.of(path)
        if fingerprint is not None:
            self._by_path[str(path)] = (fingerprint, identity)

    def clear(self) -> None:
        self._by_path.clear()

    def __len__(self) -> int:
        return len(self._by_path)
