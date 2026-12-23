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
(e) the files the install puts in place go by a function task of their own, only when it answers that they are not on
    the facility home (HPCB_CP_NEEDS_FILES): a first install is the command, the upload, the command; a ready home is
    one command. An upload that fails, or is still running, or lands in another home, leaves the swarm open.
(f) the credential the submit writes goes with its expiry, never in place of one that expires later, and the submit
    starts the rotation of the home's credential, which counts a running swarm like an open steward.
(a)-(d) are about the command alone: their facility home has the files already (`_confirmed`).
"""
from __future__ import annotations

import json
import subprocess
from pathlib import Path

from tests.support import node_home
from tests.support.runners import _DoneFuture, _PendingFuture
from tests.swarm_world import BASH, HOSTS, counterpart_dir, pbs_world, swarm_job
from tests.test_swarm_phase2 import COORD, _fake_globus, _ledger, _user_confirms
from tests.test_swarm_phase3 import _as, _ask, _open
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


async def _confirmed(w, g, *, staged: bool = True) -> str:
    """A swarm the user has confirmed. `staged`: the facility home holds this version's files already."""
    if staged:
        node_home.stage(w.home)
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


# ---- (e): the files the install puts in place ------------------------------------------------------------------------

def _uploads(w) -> int:
    return sum(name == "lay_down" for name, _args, _kw in w.login.functions)


async def test_a_first_install_uploads_the_files_once_and_a_ready_home_takes_one_command(tmp_path, monkeypatch):
    from hpc_bridge import node_install

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _open(w, g)
    assert out.phase == "open" and out.job is not None, out
    assert (_installs(w), _uploads(w)) == (2, 1)                               # the command, the files, the command
    first, again = [c for c in w.login.commands if INSTALL in c]
    assert first == again                                                      # nothing about them but their hashes
    name, args, _kw = w.login.functions[0]
    assert (name, args) == ("lay_down", (node_install.COUNTERPART_DIR, node_install.shipped_files()))
    assert (counterpart_dir(w) / "counterpart.py").read_bytes() == node_install.shipped()
    assert (await _open(w, g, agents=2)).phase == "open"                       # the next swarm: a ready home
    assert (_installs(w), _uploads(w)) == (3, 1)


async def test_an_upload_still_running_leaves_the_swarm_open_and_the_next_collect_goes_on(tmp_path, monkeypatch):
    from hpc_bridge import node_install

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _confirmed(w, g, staged=False)
    real = w.login.submit_function
    monkeypatch.setattr(node_install, "UPLOAD_S", 0.05)
    monkeypatch.setattr(w.login, "submit_function", lambda fn, *a, **kw: _PendingFuture())
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "open" and out.job is None, out                        # retryable, as an install still running
    assert "still being uploaded" in (out.notice or ""), out.notice
    assert _ledger().swarm(sid)["state"] == "open" and w.sched.calls("qsub") == []
    monkeypatch.setattr(w.login, "submit_function", real)
    done = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert done.phase == "open" and done.job is not None, done
    assert len(w.sched.calls("qsub")) == 1, w.sched.calls("qsub")


async def test_files_uploaded_to_another_home_than_the_installs_are_never_sent_round_and_round(tmp_path, monkeypatch):
    """The upload ran, and the install still finds nothing staged (its login node has a home of its own): said, after
    one upload, never a loop."""
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _confirmed(w, g, staged=False)
    sent: list[str] = []
    monkeypatch.setattr(w.login, "submit_function",
                        lambda fn, *a, **kw: sent.append(fn.__name__) or _DoneFuture({"dir": "elsewhere"}))
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "refused" and out.reason == "not_submitted", out
    assert "its files were uploaded, and are not in" in (out.notice or ""), out.notice
    assert sent == ["lay_down"] and _installs(w) == 2
    assert _ledger().swarm(sid)["state"] == "open" and w.sched.calls("qsub") == []


# ---- nodes of an architecture the facility home has no venv for ------------------------------------------------------

async def test_a_swarm_whose_nodes_have_no_venv_closes_with_both_architectures_named(tmp_path, monkeypatch):
    """The login node that built the home's venv was another architecture than the job's nodes: the job starts no node
    program and ends at once, and the swarm's close says which architectures, from the nodes' own record of it."""
    from hpc_bridge import node_install, swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _open(w, g)).swarm.swarm_id
    d = counterpart_dir(w)
    (d / node_home.ARCH).rename(d / node_home.OTHER)                           # what that login node would have built
    job = swarm_job(w)
    script, nodefile = Path(job["script_path"]), tmp_path / "nodefile"
    nodefile.write_text("".join(f"{h}\n" for h in HOSTS))
    p = subprocess.run([BASH, str(script)], cwd=str(script.parent), capture_output=True, text=True, timeout=30,
                       env={**w.login.env(), "PBS_JOBID": f"{job['id']}.pbsserver", "PBS_NODEFILE": str(nodefile)})
    assert p.returncode == node_install.NO_VENV_EXIT, (p.returncode, p.stderr[-400:])   # the job ends: nothing bills on
    assert not (w.home / "counterparts.started").exists()                      # no other venv's python was tried
    said = [json.loads(f.read_text()) for f in script.parent.glob("refused.*.json")]
    assert said and all((r["refused"], r["machine"], r["built"]) == ("no_venv", node_home.ARCH, node_home.OTHER)
                        for r in said), said
    w.sched.set(str(job["id"]), state="FAILED", start_time=w.clock.t, end_time=w.clock.t + 2)
    w.clock.advance(60)
    await swarm_nodes.tick(w.app)
    row = _ledger().swarm(sid)
    assert row["state"] == "closed", row
    assert f"is {node_home.ARCH}" in row["close_reason"] and f"one for: {node_home.OTHER}" in row["close_reason"], row


# ---- (f): the credential, and its rotation while the swarm runs ----------------------------------------------------------

async def test_a_swarms_submit_writes_its_credential_with_its_expiry_and_starts_the_rotation(tmp_path, monkeypatch):
    from hpc_bridge import node_install, stewards

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    w.app.stewards = True
    started: list[str] = []
    monkeypatch.setattr(stewards, "ensure_rotation", lambda app: started.append(app.state.endpoint_id))
    sid = (await _open(w, g)).swarm.swarm_id
    tok, exp = _ledger().swarm_exchange_token(sid)
    (args,) = [a for name, a, _kw in w.login.functions if name == "write_secret"]
    assert args[:3] == (f"{node_install.COUNTERPART_DIR}/credential", tok, exp) and exp is not None
    assert (counterpart_dir(w) / "credential.exp").read_text().strip() == repr(exp)
    eid = w.app.state.endpoint_id
    assert stewards.local(w.app).written[eid][1] == exp and not stewards.rotation_due(w.app, eid)
    assert started == [eid]


async def test_a_swarms_submit_keeps_a_credential_in_the_home_that_expires_later(tmp_path, monkeypatch):
    """Its own token outlives it, and so does the later one kept: the nodes run on either."""
    import time

    from hpc_bridge import node_install, stewards

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    later = time.time() + 400 * 3600.0
    await node_install.write_credential(w.app, "a-later-one", later)
    out = await _open(w, g)
    assert out.job is not None, out
    assert (counterpart_dir(w) / "credential").read_text() == "a-later-one\n"
    assert stewards.local(w.app).written[w.app.state.endpoint_id][1] == later


async def test_a_running_swarm_alone_keeps_the_rotation_going_until_it_is_closed(tmp_path, monkeypatch):
    from hpc_bridge import stewards, warmth

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    w.app.stewards = True
    sid = (await _open(w, g)).swarm.swarm_id
    eid = w.app.state.endpoint_id
    stewards.hand_token(w.app, "a-fresh-one", 4_000_000_000.0)
    warmth._runner_for(w.app, "login")
    monkeypatch.setattr(stewards, "_login_up", lambda app, eid: True)
    assert _ledger().open_steward_records(eid) == []                 # no steward: the swarm alone
    assert await stewards.rotate(w.app) == "fresh"
    stewards.local(w.app).written[eid] = (0.0, 0.0)                    # due
    assert await stewards.rotate(w.app) == "rotated"
    assert (counterpart_dir(w) / "credential").read_text() == "a-fresh-one\n"
    assert stewards.local(w.app).written[eid][1] == 4_000_000_000.0
    _ledger().update_swarm(sid, state="closed")
    stewards.local(w.app).written[eid] = (0.0, 0.0)
    assert await stewards.rotate(w.app) == "none"                      # nothing left to rotate for
