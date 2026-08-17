"""The storage identity adapter must extract the best token a backend offers.

Each tier is exercised against the fake backend, whose identity capability is
switchable, so the fallbacks are tested rather than assumed.
"""

import asyncio
import logging

import pytest

from snakemake.provenance.identity import IdentityKind
from snakemake.provenance.storage_identity import resolve_storage_identity
from tests.fakestorage import CHECKSUM, NATIVE, NONE
from tests.fakestorage.plugin import FakeStorageObject, FakeStorageProvider
from tests.fakestorage import settings_for


def _storage_object(tmp_path, path, contents=b"data", **kwargs):
    target = tmp_path / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(contents)
    provider = FakeStorageProvider(
        local_prefix=tmp_path / "local",
        logger=logging.getLogger(__name__),
        settings=settings_for(**kwargs),
    )
    return FakeStorageObject(
        query=str(target), keep_local=True, retrieve=True, provider=provider
    )


def _resolve(obj):
    return asyncio.run(resolve_storage_identity(obj))


class TestTiers:
    def test_prefers_a_native_token(self, tmp_path):
        identity = _resolve(_storage_object(tmp_path, "a.txt", identity_mode=NATIVE))
        assert identity.kind is IdentityKind.STORAGE
        assert "etag-" in identity.value

    def test_falls_back_to_checksum(self, tmp_path):
        identity = _resolve(_storage_object(tmp_path, "a.txt", identity_mode=CHECKSUM))
        assert identity.kind is IdentityKind.STORAGE
        assert "sha256:" in identity.value

    def test_falls_back_to_weak_identity(self, tmp_path):
        identity = _resolve(_storage_object(tmp_path, "a.txt", identity_mode=NONE))
        assert identity.kind is IdentityKind.WEAK


class TestSensitivity:
    @pytest.mark.parametrize("mode", [NATIVE, CHECKSUM, NONE])
    def test_changed_content_changes_identity(self, tmp_path, mode):
        before = _resolve(
            _storage_object(tmp_path, "a.txt", contents=b"one", identity_mode=mode)
        )
        after = _resolve(
            _storage_object(
                tmp_path, "a.txt", contents=b"two-longer", identity_mode=mode
            )
        )
        assert before != after

    @pytest.mark.parametrize("mode", [NATIVE, CHECKSUM])
    def test_clock_offset_does_not_change_identity(self, tmp_path, mode):
        """A backend whose clock moves must not look like changed data."""
        before = _resolve(
            _storage_object(tmp_path, "a.txt", identity_mode=mode, clock_offset=0.0)
        )
        after = _resolve(
            _storage_object(tmp_path, "a.txt", identity_mode=mode, clock_offset=18.0)
        )
        assert before == after

    def test_weak_identity_is_stable_for_a_fixed_clock(self, tmp_path):
        """Even the weak tier is stable, as long as the backend is consistent.

        The offset is part of what this backend reports for this object, so two
        reads agree. That is all equality comparison needs -- no agreement with
        any other clock is required.
        """
        obj = _storage_object(tmp_path, "a.txt", identity_mode=NONE, clock_offset=18.0)
        assert _resolve(obj) == _resolve(obj)

    def test_missing_object_is_unknown(self, tmp_path):
        obj = _storage_object(tmp_path, "a.txt", identity_mode=NONE)
        (tmp_path / "a.txt").unlink()
        assert not _resolve(obj).is_known
