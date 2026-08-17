"""Unit tests for content identity.

The properties that matter are: identities never imply an ordering, an unknown
identity is never mistaken for a match, and identifying a file depends on its
bytes rather than on when anyone's clock says it was written.
"""

import os
import time

import pytest

from snakemake.provenance.identity import (
    UNKNOWN,
    FileIdentity,
    Fingerprint,
    IdentityCache,
    IdentityKind,
    _sample_offsets,
    compute_local_identity,
    compute_sampled_hash,
    content_identity,
    weak_identity,
)

SMALL = 1024
# Comfortably above SAMPLE_BLOCKS * SAMPLE_BLOCK_SIZE, so sampling really skips.
LARGE_THRESHOLD = 4096


def _write(path, data: bytes):
    path.write_bytes(data)
    return path


class TestEquality:
    def test_unknown_never_matches_anything(self):
        assert UNKNOWN != UNKNOWN
        assert UNKNOWN != content_identity("abc")
        assert content_identity("abc") != UNKNOWN

    def test_same_content_same_identity(self):
        assert content_identity("abc") == content_identity("abc")

    def test_different_kinds_never_match(self):
        # A sampled hash and a full hash of the same file describe different
        # amounts of evidence and must not be treated as interchangeable.
        same_digest = "abc"
        assert FileIdentity(IdentityKind.CONTENT, same_digest) != FileIdentity(
            IdentityKind.SAMPLED, same_digest
        )

    def test_identities_are_not_ordered(self):
        # The whole point: there is no < or > to get wrong.
        with pytest.raises(TypeError):
            content_identity("a") < content_identity("b")  # type: ignore[operator]

    def test_roundtrips_through_serialization(self):
        identity = content_identity("deadbeef")
        assert FileIdentity.deserialize(identity.serialize()) == identity

    def test_unreadable_token_deserializes_to_unknown(self):
        assert not FileIdentity.deserialize("fromthefuture:xyz").is_known
        assert not FileIdentity.deserialize(None).is_known
        assert not FileIdentity.deserialize("").is_known


class TestWeakIdentity:
    def test_weak_identity_is_equality_only(self):
        """A weak token embeds an mtime but still implies no ordering.

        Comparing it against a value recorded from the same backend needs no
        agreement between clocks, which is what keeps it safe.
        """
        assert weak_identity(100.0, 5) == weak_identity(100.0, 5)
        assert weak_identity(100.0, 5) != weak_identity(200.0, 5)
        assert weak_identity(100.0, 5) != weak_identity(100.0, 6)


class TestSampledHash:
    def test_offsets_span_the_whole_file(self):
        offsets = _sample_offsets(size=1000, blocks=4, block_size=10)
        assert offsets[0] == 0
        assert offsets[-1] == 990
        assert offsets == sorted(offsets)

    def test_small_file_is_read_from_the_start(self):
        assert _sample_offsets(size=10, blocks=8, block_size=100) == [0]

    def test_detects_change_at_the_start(self, tmp_path):
        a = _write(tmp_path / "a", b"x" * 100 + b"tail")
        before = compute_sampled_hash(a, a.stat().st_size, blocks=4, block_size=8)
        _write(a, b"y" * 100 + b"tail")
        after = compute_sampled_hash(a, a.stat().st_size, blocks=4, block_size=8)
        assert before != after

    def test_detects_change_of_size_alone(self, tmp_path):
        a = _write(tmp_path / "a", b"abc")
        before = compute_sampled_hash(a, a.stat().st_size, blocks=4, block_size=2)
        _write(a, b"abcd")
        after = compute_sampled_hash(a, a.stat().st_size, blocks=4, block_size=2)
        assert before != after

    def test_is_independent_of_mtime(self, tmp_path):
        """Touching a file must not change what it is."""
        a = _write(tmp_path / "a", b"z" * 500)
        before = compute_sampled_hash(a, a.stat().st_size)
        os.utime(a, (0, 0))
        assert compute_sampled_hash(a, a.stat().st_size) == before

    def test_survives_copying(self, tmp_path):
        """A copy has a new inode and mtime but the same identity."""
        a = _write(tmp_path / "a", b"q" * 500)
        b = _write(tmp_path / "b", a.read_bytes())
        assert compute_sampled_hash(a, a.stat().st_size) == compute_sampled_hash(
            b, b.stat().st_size
        )


class TestLocalIdentity:
    def test_small_files_are_hashed_fully(self, tmp_path):
        a = _write(tmp_path / "a", b"small")
        identity = compute_local_identity(a, max_full_hash_size=SMALL)
        assert identity.kind is IdentityKind.CONTENT

    def test_large_files_are_sampled(self, tmp_path):
        a = _write(tmp_path / "a", b"x" * (LARGE_THRESHOLD * 4))
        identity = compute_local_identity(a, max_full_hash_size=LARGE_THRESHOLD)
        assert identity.kind is IdentityKind.SAMPLED

    def test_full_hashing_can_be_forced(self, tmp_path):
        a = _write(tmp_path / "a", b"x" * (LARGE_THRESHOLD * 4))
        identity = compute_local_identity(
            a, max_full_hash_size=LARGE_THRESHOLD, force_full=True
        )
        assert identity.kind is IdentityKind.CONTENT

    def test_missing_file_is_unknown(self, tmp_path):
        assert not compute_local_identity(
            tmp_path / "nope", max_full_hash_size=SMALL
        ).is_known

    def test_directory_is_identified_by_what_it_contains(self, tmp_path):
        """A directory has no bytes of its own, but it is still identifiable.

        Without this a workflow consuming a ``directory()`` would find its input
        unidentifiable and rerun on every invocation.
        """
        d = tmp_path / "d"
        d.mkdir()
        _write(d / "f1", b"one")
        before = compute_local_identity(d, max_full_hash_size=SMALL)
        assert before.is_known

        # Stable across repeated reads, and unaffected by touching.
        os.utime(d)
        assert compute_local_identity(d, max_full_hash_size=SMALL) == before

        # Sensitive to what is inside it.
        _write(d / "f2", b"two")
        assert compute_local_identity(d, max_full_hash_size=SMALL) != before

    def test_directory_identity_ignores_the_snakemake_timestamp(self, tmp_path):
        """Snakemake's own marker file must not put the clock back in the loop."""
        d = tmp_path / "d"
        d.mkdir()
        _write(d / "f1", b"one")
        before = compute_local_identity(d, max_full_hash_size=SMALL)
        _write(d / ".snakemake_timestamp", b"")
        assert compute_local_identity(d, max_full_hash_size=SMALL) == before

    def test_touching_does_not_change_identity(self, tmp_path):
        a = _write(tmp_path / "a", b"content")
        before = compute_local_identity(a, max_full_hash_size=SMALL)
        os.utime(a, (time.time() + 10_000, time.time() + 10_000))
        assert compute_local_identity(a, max_full_hash_size=SMALL) == before


class TestIdentityCache:
    def test_returns_cached_identity_when_unchanged(self, tmp_path):
        a = _write(tmp_path / "a", b"v1")
        cache = IdentityCache()
        identity = content_identity("stand-in")
        cache.put(a, identity)
        assert cache.get(a) == identity

    def test_misses_after_content_changes(self, tmp_path):
        a = _write(tmp_path / "a", b"v1")
        cache = IdentityCache()
        cache.put(a, content_identity("stand-in"))
        time.sleep(0.01)
        _write(a, b"v2-longer")
        assert cache.get(a) is None

    def test_misses_for_unknown_path(self, tmp_path):
        assert IdentityCache().get(tmp_path / "nope") is None

    def test_misses_after_file_disappears(self, tmp_path):
        a = _write(tmp_path / "a", b"v1")
        cache = IdentityCache()
        cache.put(a, content_identity("stand-in"))
        a.unlink()
        assert cache.get(a) is None

    def test_fingerprint_of_missing_file_is_none(self, tmp_path):
        assert Fingerprint.of(tmp_path / "nope") is None
