"""The counterpart's install at a swarm's submit (`swarm_sched.lay_down`), when its dispatch does not run.

Found live on Aurora (2026-12-03): the swarm's collect was the server's first Globus Compute call after 8.5 h idle. The
install's task was sent but never ran on the login node, and came back `failed` (the cause in its notice, no output).
lay_down threw the notice away ("no answer from the login node") and the swarm closed as `submit_failed` with nothing
submitted, wasting the user's fresh `hpc-bridge confirm` sign-in. The same install answered HPCB_CP_READY minutes later.

What it pins (each written failing first: (a)-(c) against e6be57f, (d) as revised against ddd6693):
(a) an install that never ran is sent once more at once (it is idempotent), and the swarm opens;
(b) two that never ran fail the submit, in the outcome's own words (its notice), never "no answer";
(c) a real install failure (HPCB_CP_FAILED: the venv build) is not retried, and fails with its reason;
    (since B8, 2026-12-20, (b) and (c) leave the swarm open, `not_submitted` — nothing reached the scheduler — for the
    next collect to send the install again: tests/test_swarm_presubmit_20261220.py)
(d) an install still running past the sync-wait leaves the swarm open and its submit claimable (retryable: a collect
    stays within one sync-wait, under a harness's 180 s per call); the next collect of this server reads that same
    task, never a second copy beside it — it answered, and the job is submitted; or it still runs, and the answer is
    the same. (Within one process: a restart loses the task; the install's flock keeps two from racing.)
"""
from __future__ import annotations

import pytest

from tests.swarm_world import pbs_world
from tests.test_server import _PendingFuture
from tests.test_swarm_phase2 import COORD, _fake_globus, _ledger, _user_confirms
from tests.test_swarm_phase3 import _as, _ask
from tests.test_swarm_phase3 import pytestmark as _phase3_marks

pytestmark = _phase3_marks

INSTALL = "HPCB_CP_READY"   # only the counterpart's install command carries its marker


def _installs(w) -> int:
    """How many times the counterpart's install reached the login node (ran there)."""
    return sum(INSTALL in c for c in w.login.commands)


def _install_never_runs(monkeypatch, times: int, notice: str = "X") -> list[str]:
    """The install's dispatch comes back `failed` with `notice`, having never run, the first `times` times it is sent;
    after that it reaches the login node. Returns each send's fate, in order ("failed" or "ran")."""
    from hpc_bridge import swarm_sched
    from hpc_bridge.models import ShellOutcome

    real = swarm_sched._login_shell
    sends: list[str] = []

    async def flaky(app, cmd, session):
        if INSTALL not in cmd:
            return await real(app, cmd, session)
        if len(sends) < times:
            sends.append("failed")
            return ShellOutcome(phase="failed", block_state="warm", notice=notice)
        sends.append("ran")
        return await real(app, cmd, session)

    monkeypatch.setattr(swarm_sched, "_login_shell", flaky)
    return sends


class _Late(_PendingFuture):
    """A task still running when the sync-wait ends; `answer()` gives it the answer its command produced (`res`)."""

    def __init__(self, res) -> None:
        super().__init__()
        self.res = res

    def answer(self) -> None:
        self.finish(self.res)


def _install_runs_long(w, monkeypatch) -> list[_Late]:
    """Each install runs on the login node, but its task is still running when the dispatch's sync-wait ends (a cold
    login endpoint, a slow first venv build) until the test calls its `answer()`."""
    real = w.login.submit
    late: list[_Late] = []

    def submit(command):
        fut = real(command)
        if INSTALL not in w.login.commands[-1]:
            return fut
        late.append(_Late(fut.result()))
        return late[-1]

    monkeypatch.setattr(w.login, "submit", submit)
    return late


async def _confirmed(w, g) -> str:
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    return sid


# ---- (a) and (b): a dispatch that never ran ----------------------------------------------------------------------------

async def test_an_install_that_never_ran_is_sent_once_more_and_the_swarm_opens(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _confirmed(w, g)
    sends = _install_never_runs(monkeypatch, 1)
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "open" and out.job is not None, out
    assert sends == ["failed", "ran"] and _installs(w) == 1, sends              # sent twice, ran once
    assert len(w.sched.calls("qsub")) == 1, w.sched.calls("qsub")


async def test_two_installs_that_never_ran_fail_the_submit_in_the_outcomes_own_words(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _confirmed(w, g)
    sends = _install_never_runs(monkeypatch, 2, notice="Dispatch error: the endpoint went quiet")
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "refused" and out.reason == "not_submitted", out      # (B8: nothing reached the scheduler:
    assert "Dispatch error: the endpoint went quiet" in (out.notice or ""), out.notice   # the swarm stays open for
    assert "failed" in (out.notice or ""), out.notice                          # the next collect)
    assert sends == ["failed", "failed"] and _installs(w) == 0, sends          # only one retry within the call
    assert w.sched.calls("qsub") == [] and _ledger().swarm(sid)["state"] == "open"


# ---- (c): a real install failure ---------------------------------------------------------------------------------------

async def test_a_failed_venv_build_is_not_retried_and_fails_with_its_reason(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)                                                    # no node_proxy to fall back on…
    (w.home / ".pypi_needs_proxy").write_text("")                              # …and no direct route to PyPI
    sid = await _confirmed(w, g)
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "refused" and out.reason == "not_submitted", out      # (B8: the swarm stays open)
    assert "the counterpart venv" in (out.notice or ""), out.notice            # HPCB_CP_FAILED's own reason
    assert _installs(w) == 1                                                   # never sent again within the call
    assert w.sched.calls("qsub") == [] and _ledger().swarm(sid)["state"] == "open"


# ---- (d): an install still running past the sync-wait -----------------------------------------------------------------

@pytest.mark.slow
async def test_an_install_still_running_leaves_the_swarm_open_and_the_next_collect_reads_that_task(tmp_path,
                                                                                               monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _confirmed(w, g)
    late = _install_runs_long(w, monkeypatch)
    first = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert first.phase == "open" and first.job is None, first                  # retryable: nothing closed
    assert "being set up" in (first.notice or "") and "open_swarm" in (first.notice or ""), first.notice
    row = _ledger().swarm(sid)
    assert row["state"] == "open" and row["job_id"] is None, row               # open, its submit claimable again
    assert w.sched.calls("qsub") == [] and _installs(w) == 1
    late[0].answer()                                                           # the install finished meanwhile
    second = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert second.phase == "open" and second.job is not None, second
    assert _installs(w) == 1 and len(late) == 1                                # that same task, never a second copy
    assert len(w.sched.calls("qsub")) == 1, w.sched.calls("qsub")


async def test_an_install_still_running_at_the_next_collect_is_never_sent_again(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _confirmed(w, g)
    _install_runs_long(w, monkeypatch)
    for _ in range(2):
        out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
        assert out.phase == "open" and out.job is None, out
        assert "being set up" in (out.notice or "") and "task" in (out.notice or ""), out.notice
    assert _installs(w) == 1                                                   # never a second copy beside it
    assert w.sched.calls("qsub") == [] and _ledger().swarm(sid)["state"] == "open"
