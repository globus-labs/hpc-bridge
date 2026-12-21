"""The block's remaining walltime, read in the block (`session_shell.REMAINING_SH`: every row's wrapper, the warmth
check, a campaign chunk's per-row check), on GNU as on BSD.

CI found it (PR #263, 2026-12-02: every Linux job, none on macOS): on PBS, with a `qstat -f` that says nothing, the
snippet passed an EMPTY stime to `date -d` — GNU (and uutils) coreutils read "" as today's midnight, rc 0, where BSD's
date refuses `-d` — and an empty walltime counts 0 inside `$(( ))`. So the block "ended" this morning: a negative time
left, and a campaign chunk's per-row check sent every row back, forever, instead of starting it with its end unknown.
Each part is now checked on its own before any arithmetic, and an empty stime never reaches `date`.

These tests put a GNU-like `date` first on PATH (`-d ""` → a midnight epoch), so the portability class is caught on
macOS too, where the real date would refuse `-d` and hide it.
"""
from __future__ import annotations

import shutil
import subprocess
import time
from pathlib import Path

import pytest

from tests.test_campaign_phase3b import REAL_TEMPLATE, _opened, _polaris, _polaris_entry, _rows, _until_done
from tests.test_campaign_phase3b_r1 import DRAIN_LINE

_BASH = shutil.which("bash")
pytestmark = [pytest.mark.skipif(_BASH is None, reason="needs bash")]
MIDNIGHT = 1796169600   # what GNU date -d "" said on 2026-12-02 (any epoch in the past serves)
_REAL_DATE = shutil.which("date") or "/bin/date"


def _gnu_like_date(bin_: Path, *, stime_epoch: int | None = None) -> None:
    """A `date` that answers `-d` as GNU coreutils does where it matters here: an empty string is today's midnight
    (rc 0); any other text is `stime_epoch` (else midnight too). Everything else goes to the real date."""
    bin_.mkdir(parents=True, exist_ok=True)
    other = stime_epoch if stime_epoch is not None else MIDNIGHT
    (bin_ / "date").write_text(
        "#!/bin/sh\n"
        f'if [ "$1" = "-d" ]; then if [ -z "$2" ]; then echo {MIDNIGHT}; else echo {other}; fi; exit 0; fi\n'
        f'exec {_REAL_DATE} "$@"\n')
    (bin_ / "date").chmod(0o755)


def _qstat(bin_: Path, body: str = "") -> None:
    """A `qstat -f` that prints `body` (the job record's lines), or nothing at all."""
    bin_.mkdir(parents=True, exist_ok=True)
    (bin_ / "qstat.out").write_text(body + ("\n" if body else ""))
    (bin_ / "qstat").write_text(f"#!/bin/sh\ncat {bin_ / 'qstat.out'}\nexit 0\n")
    (bin_ / "qstat").chmod(0o755)


def _remaining(tmp_path: Path) -> str:
    from hpc_bridge import session_shell

    p = subprocess.run([_BASH, "-c", session_shell.REMAINING_SH + '; echo "REM=[$__hb_rem]"'], capture_output=True,
                       text=True, timeout=30,
                       env={"PATH": f"{tmp_path / 'bin'}:/usr/bin:/bin", "PBS_JOBID": "12.fakepbs",
                            "TMPDIR": str(tmp_path), "HOME": str(tmp_path)})
    assert p.returncode == 0, p.stderr
    return p.stdout.strip().rsplit("REM=", 1)[-1]


def test_a_qstat_that_says_nothing_is_an_unknown_end_not_this_morning(tmp_path):
    """Red before the fix (with a GNU-like date): REM=[-<seconds since midnight>]."""
    _gnu_like_date(tmp_path / "bin")
    _qstat(tmp_path / "bin")
    assert _remaining(tmp_path) == "[]"


@pytest.mark.slow
def test_a_stime_without_a_walltime_is_an_unknown_end(tmp_path):
    _gnu_like_date(tmp_path / "bin", stime_epoch=int(time.time()) - 60)
    _qstat(tmp_path / "bin", "    stime = Wed Dec  2 10:00:00 2026")
    assert _remaining(tmp_path) == "[]"


def test_a_pbs_stime_and_walltime_give_the_time_left(tmp_path):
    _gnu_like_date(tmp_path / "bin", stime_epoch=int(time.time()) - 60)
    _qstat(tmp_path / "bin", "    stime = Wed Dec  2 10:00:00 2026\n    Resource_List.walltime = 00:30:00")
    left = int(_remaining(tmp_path).strip("[]"))
    assert 1730 <= left <= 1740, left


@pytest.mark.slow
async def test_a_campaign_row_on_a_gnu_block_whose_end_is_unknown_runs(tmp_path, monkeypatch):
    """CI's failure, on any host: a PBS block with no readable end and GNU's date — the row runs and is done (it had
    been sent back unrun, every pass)."""
    app = await _polaris(tmp_path, monkeypatch, template=REAL_TEMPLATE.replace(DRAIN_LINE, ""),
                         entry=_polaris_entry("pbs"), job="12.fakepbs")
    _gnu_like_date(app.runners.block.bin)
    _ask, out = await _opened(app)
    b = await _rows(app, out.campaign.campaign_id, n=2)
    done = await _until_done(app, b.batch_id)
    assert done.phase == "done" and done.counts.done == 2, done
