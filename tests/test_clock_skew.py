"""Staleness detection must not depend on agreement between clocks.

These tests drive real workflows over storage backends whose clocks are
deliberately offset from the host running Snakemake. Everything runs in-process:
no cluster, no cloud, no credentials, no docker.

They are written against the *target* behaviour. Until staleness stops deriving
a happens-before relation from wall-clock timestamps, the ones marked xfail
reproduce snakemake/snakemake#3261.
"""

import os
from contextlib import contextmanager
from pathlib import Path

import pytest
from snakemake_interface_common.plugin_registry.plugin import TaggedSettings

from tests.common import dpath, run
from tests.conftest import skip_on_windows
from tests.fakestorage import CHECKSUM, NATIVE, NONE, fake_storage, settings_for

# A skew large enough to dominate any real timing difference between two jobs,
# and small enough to keep tests fast. The reporter of #3261 saw ~1 ms; the
# original investigation reproduced it at -0.3 s and +18 s.
AHEAD = 18.0
BEHIND = -18.0

# Flipped to passing by the switch to provenance-based staleness. Until then
# these reproduce the upstream bug rather than describing a regression.
clock_dependent = pytest.mark.xfail(
    strict=True,
    reason="staleness still derives ordering from wall-clock timestamps "
    "(snakemake/snakemake#3261)",
)


def _settings(**kwargs) -> TaggedSettings:
    tagged = TaggedSettings()
    tagged.register_settings(settings_for(**kwargs))
    return tagged


def _run_skewed(tmp_path, *, clock_offset, identity_mode=NATIVE, **kwargs):
    """Run the two-step chain over one fake backend with the given clock."""
    with fake_storage("skewed") as name:
        return run(
            dpath("test_clock_skew_storage"),
            default_storage_provider=name,
            default_storage_prefix="fakestore",
            storage_provider_settings={
                name: _settings(clock_offset=clock_offset, identity_mode=identity_mode)
            },
            check_results=False,
            **kwargs,
        )


@skip_on_windows
@pytest.mark.parametrize(
    "clock_offset",
    [pytest.param(AHEAD, marks=clock_dependent), BEHIND],
    ids=["ahead", "behind"],
)
def test_storage_clock_skew_does_not_fail_workflow(tmp_path, clock_offset):
    """A skewed storage clock must not abort the workflow.

    With the clock ahead this is exactly #3261: b.txt is written after a.txt but
    is stamped by a different clock, so it looks older than its own input.
    """
    _run_skewed(tmp_path, clock_offset=clock_offset)


@skip_on_windows
@pytest.mark.parametrize(
    "clock_offset",
    [pytest.param(AHEAD, marks=clock_dependent), BEHIND],
    ids=["ahead", "behind"],
)
def test_storage_clock_skew_causes_no_phantom_rerun(tmp_path, clock_offset):
    """A second invocation over a skewed clock must report nothing to do.

    Skew that merely reorders timestamps must not be mistaken for changed data.
    """
    tmpdir = _run_skewed(tmp_path, clock_offset=clock_offset, cleanup=False)
    produced = Path(tmpdir) / "fakestore" / "b.txt"
    first = produced.stat().st_mtime_ns

    _run_skewed(tmp_path, clock_offset=clock_offset, tmpdir=tmpdir, cleanup=False)
    assert produced.stat().st_mtime_ns == first, "clock skew triggered a phantom rerun"


@skip_on_windows
@clock_dependent
@pytest.mark.parametrize("identity_mode", [NATIVE, CHECKSUM, NONE])
def test_storage_identity_tiers(tmp_path, identity_mode):
    """Every identity tier must survive a skewed clock.

    NATIVE is an ETag-like token, CHECKSUM is the capability the storage plugin
    interface already ships, and NONE forces the weak fallback built from mtime
    and size — which is still safe, because it is only ever compared for
    equality against a value recorded from the same backend.
    """
    tmpdir = _run_skewed(
        tmp_path, clock_offset=AHEAD, identity_mode=identity_mode, cleanup=False
    )
    produced = Path(tmpdir) / "fakestore" / "b.txt"
    first = produced.stat().st_mtime_ns

    _run_skewed(
        tmp_path,
        clock_offset=AHEAD,
        identity_mode=identity_mode,
        tmpdir=tmpdir,
        cleanup=False,
    )
    assert produced.stat().st_mtime_ns == first


@skip_on_windows
@clock_dependent
def test_changed_leaf_input_still_reruns(tmp_path):
    """Skew immunity must not become blindness: real changes still rerun."""
    with fake_storage("skewed") as name:
        settings = {
            name: _settings(clock_offset=AHEAD, identity_mode=NATIVE),
        }
        common = dict(
            default_storage_provider=name,
            default_storage_prefix="fakestore",
            storage_provider_settings=settings,
            check_results=False,
            cleanup=False,
        )
        tmpdir = run(dpath("test_clock_skew_storage"), **common)

        source = Path(tmpdir) / "fakestore" / "a.txt"
        source.write_text("changed\n")
        # Stamp it into the past, so nothing about the rerun can be explained by
        # the file merely looking newer.
        past = source.stat().st_mtime - 3600
        os.utime(source, (past, past))

        run(dpath("test_clock_skew_storage"), tmpdir=tmpdir, **common)

        assert (Path(tmpdir) / "fakestore" / "b.txt").read_text() == "changed\n"


@contextmanager
def _two_contradictory_backends():
    """Two backends whose clocks disagree with the host and with each other."""
    with fake_storage("skewahead") as ahead, fake_storage("skewbehind") as behind:
        yield {
            ahead: _settings(clock_offset=AHEAD),
            behind: _settings(clock_offset=BEHIND),
        }


@skip_on_windows
@clock_dependent
def test_two_storage_backends_with_contradictory_clocks(tmp_path):
    """A DAG may span storage backends that no single clock can order.

    This is the case a compute-side timestamp fix cannot reach: the timestamps
    come from two independent services, neither under the control of the host
    running Snakemake.
    """
    with _two_contradictory_backends() as settings:
        run(
            dpath("test_clock_skew_multi"),
            storage_provider_settings=settings,
            check_results=False,
        )


@skip_on_windows
@clock_dependent
def test_contradictory_clocks_cause_no_phantom_rerun(tmp_path):
    with _two_contradictory_backends() as settings:
        common = dict(
            storage_provider_settings=settings,
            check_results=False,
            cleanup=False,
        )
        tmpdir = run(dpath("test_clock_skew_multi"), **common)
        produced = Path(tmpdir) / "store_b" / "b.txt"
        first = produced.stat().st_mtime_ns

        run(dpath("test_clock_skew_multi"), tmpdir=tmpdir, **common)
        assert produced.stat().st_mtime_ns == first
