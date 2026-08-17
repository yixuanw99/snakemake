"""What does and does not make a job out of date.

These exercise the consequences of deciding staleness from content rather than
from modification times. Several of them describe behaviour that mtime ordering
got wrong: an edit stamped into the past used to be missed entirely, and a file
that was merely touched used to trigger a rebuild of everything below it.
"""

import os
import shutil
from pathlib import Path

import pytest

from snakemake.settings.types import SharedFSUsage
from tests.common import dpath, run
from tests.conftest import skip_on_windows

CHAIN = "test_clock_skew_storage"


def _mtimes(tmpdir, *names):
    return {n: (Path(tmpdir) / n).stat().st_mtime_ns for n in names}


@pytest.fixture
def chain(tmp_path):
    """A two-step a.txt -> b.txt workflow on a plain local filesystem."""
    workdir = tmp_path / "wf"
    shutil.copytree(dpath(CHAIN), workdir)
    run(workdir, no_tmpdir=True, check_results=False)
    return workdir


def _rerun(workdir):
    run(workdir, no_tmpdir=True, check_results=False)


class TestDoesNotRerun:
    def test_nothing_changed(self, chain):
        before = _mtimes(chain, "a.txt", "b.txt")
        _rerun(chain)
        assert _mtimes(chain, "a.txt", "b.txt") == before

    def test_input_touched(self, chain):
        """Touching a file does not change what it contains."""
        before = _mtimes(chain, "b.txt")
        os.utime(chain / "a.txt")
        _rerun(chain)
        assert _mtimes(chain, "b.txt") == before

    def test_input_stamped_far_into_the_future(self, chain):
        """A clock that runs ahead is not evidence that anything changed."""
        before = _mtimes(chain, "b.txt")
        future = os.stat(chain / "a.txt").st_mtime + 86_400
        os.utime(chain / "a.txt", (future, future))
        _rerun(chain)
        assert _mtimes(chain, "b.txt") == before

    def test_rewritten_with_identical_content(self, chain):
        """This is what a git checkout or an rsync does to an unchanged file."""
        before = _mtimes(chain, "b.txt")
        contents = (chain / "a.txt").read_bytes()
        (chain / "a.txt").unlink()
        (chain / "a.txt").write_bytes(contents)
        _rerun(chain)
        assert _mtimes(chain, "b.txt") == before


class TestDoesRerun:
    def test_changed_input(self, chain):
        before = _mtimes(chain, "b.txt")
        (chain / "a.txt").write_text("different\n")
        _rerun(chain)
        assert _mtimes(chain, "b.txt") != before
        assert (chain / "b.txt").read_text() == "different\n"

    def test_changed_input_stamped_into_the_past(self, chain):
        """The case timestamp ordering silently gets wrong.

        The input is genuinely different but looks older than the output built
        from it, so comparing modification times concludes nothing needs doing
        and leaves stale output in place.
        """
        before = _mtimes(chain, "b.txt")
        (chain / "a.txt").write_text("edited in the past\n")
        past = os.stat(chain / "b.txt").st_mtime - 86_400
        os.utime(chain / "a.txt", (past, past))
        _rerun(chain)
        assert _mtimes(chain, "b.txt") != before
        assert (chain / "b.txt").read_text() == "edited in the past\n"

    def test_deleted_output(self, chain):
        (chain / "b.txt").unlink()
        _rerun(chain)
        assert (chain / "b.txt").exists()


@skip_on_windows
class TestTempFiles:
    def test_deleted_temp_does_not_force_a_rerun(self, tmp_path):
        """A temp file's identity outlives the file itself.

        Its consumers were built from something, and the record of what that was
        survives the deletion -- so removing the file does not make everything
        downstream look unexplained.
        """
        workdir = tmp_path / "wf"
        shutil.copytree(dpath("test_temp_identity"), workdir)
        run(workdir, no_tmpdir=True, check_results=False)
        assert not (workdir / "b.txt").exists(), "temp file should have been removed"

        before = _mtimes(workdir, "c.txt")
        run(workdir, no_tmpdir=True, check_results=False)
        assert _mtimes(workdir, "c.txt") == before
        assert not (workdir / "b.txt").exists()


@skip_on_windows
@pytest.mark.skipif(
    shutil.which("snakemake") is None,
    reason="submitted jobs invoke the snakemake command, which is not on PATH",
)
class TestClusterExecution:
    """Jobs submitted through a scheduler, without a shared filesystem.

    The submission command runs the jobscript locally, which is how the existing
    cluster tests simulate SLURM-like execution. Combined with a storage backend
    whose clock is offset, this covers the case that motivated the change: the
    machine deciding what to rerun is not the machine that stamped the files.
    """

    @pytest.mark.parametrize("clock_offset", [18.0, -18.0], ids=["ahead", "behind"])
    def test_skewed_storage_under_cluster_execution(
        self, tmp_path, clock_offset, skewfs
    ):
        common = dict(
            cluster="./qsub",
            default_storage_provider="skewfs",
            default_storage_prefix="fakestore",
            remote_job_local_storage_prefix=tmp_path / "remotejobs/$JOBID",
            local_storage_prefix=tmp_path / "localjobs",
            shared_fs_usage=[
                SharedFSUsage.PERSISTENCE,
                SharedFSUsage.SOURCE_CACHE,
                SharedFSUsage.SOURCES,
            ],
            check_results=False,
            cleanup=False,
        )
        with skewfs(clock_offset=clock_offset):
            tmpdir = run(dpath("test_clock_skew_cluster"), **common)

            produced = Path(tmpdir) / "fakestore" / "b.txt"
            first = produced.stat().st_mtime_ns

            run(dpath("test_clock_skew_cluster"), tmpdir=tmpdir, **common)
            assert produced.stat().st_mtime_ns == first
