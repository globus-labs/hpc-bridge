"""The counterpart's install at a swarm's submit (`swarm_sched.lay_down`), when its dispatch does not run.

Found live on Aurora (2026-12-03): the swarm's collect was the server's first Globus Compute call after 8.5 h idle. The
install's task was sent but never ran on the login node, and came back `failed` (the cause in its notice, no output).
lay_down threw the notice away ("no answer from the login node") and the swarm closed as `submit_failed` with nothing
submitted, wasting the user's fresh `hpc-bridge confirm` sign-in. The same install answered HPCB_CP_READY minutes later.

What it pins (each written failing first: (a)-(c) against e6be57f, (d) as revised against ddd6693):
(a) an install that never ran is sent once more at once (it is idempotent), and the swarm opens;
(b) two that never ran fail the submit, in the outcome's own words (its notice), never "no answer";
(c) a real install failure (HPCB_CP_FAILED: no Python for the nodes) is not retried, and fails with its reason;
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

import asyncio
import contextlib
import json
import subprocess
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from hpc_bridge import config
from tests.support import node_home
from tests.support.runners import _DoneFuture, _PendingFuture
from tests.swarm_world import BASH, HOSTS, counterpart_dir, pbs_world, swarm_job
from tests.test_swarm_phase2 import COORD, _fake_globus, _ledger, _user_confirms
from tests.test_swarm_phase3 import _as, _ask, _clocked, _node_env, _open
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

    async def flaky(app, cmd, session, wait=None):
        if INSTALL not in cmd:
            return await real(app, cmd, session, wait)
        if len(sends) < times:
            sends.append("failed")
            return ShellOutcome(phase="failed", block_state="warm", notice=notice)
        sends.append("ran")
        return await real(app, cmd, session, wait)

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

async def test_an_install_that_can_get_no_python_is_not_retried_and_fails_with_its_reason(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)                                                    # no node_proxy to fall back on…
    (w.home / ".github_needs_proxy").write_text("")                            # …and no direct route for uv
    sid = await _confirmed(w, g)
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "refused" and out.reason == "not_submitted", out      # (B8: the swarm stays open)
    assert "no Python 3.10 or later for" in (out.notice or ""), out.notice     # HPCB_CP_FAILED's own reason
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


@pytest.mark.parametrize("first_s,upload_s,steps", [
    (70.0, 45.0, [("command", None), ("upload", 50.0), ("command", 5.0)]),    # each step: what the ones before left
    (120.0, 45.0, [("command", None), ("upload", 1.0)]),                       # used up: the upload is only sent
], ids=["the second command waits for the rest", "the upload is not waited for"])
async def test_a_first_installs_steps_share_one_sync_wait(tmp_path, monkeypatch, first_s, upload_s, steps):
    """The command, the upload, the command again: one call waits for them no longer, together, than one sync-wait
    (a harness gives a call 180 s), and what still runs then is `running`."""
    from hpc_bridge import node_install, swarm_sched
    from hpc_bridge.models import ShellOutcome

    monkeypatch.setattr(config, "SYNC_WAIT_S", 120.0)
    now = [1000.0]
    monkeypatch.setattr(swarm_sched, "time", SimpleNamespace(**{**vars(time), "monotonic": lambda: now[0]}))
    took: list[tuple[str, float | None]] = []

    async def shell(app, cmd, session, wait=None):
        took.append(("command", wait))
        now[0] += first_s if wait is None else wait
        if wait is None:
            return ShellOutcome(phase="complete", block_state="warm", exit_code=0, stdout=swarm_sched.NEEDS_FILES)
        return ShellOutcome(phase="running", block_state="warm", task_id="t-2")

    async def upload(app, wait):
        took.append(("upload", wait))
        now[0] += min(upload_s, wait)
        if wait < upload_s:
            raise TimeoutError

    monkeypatch.setattr(swarm_sched, "_login_shell", shell)
    monkeypatch.setattr(node_install, "upload", upload)
    got = await swarm_sched.install(pbs_world(tmp_path).app, "https://exchange.example", "s-1")
    assert got is not None and got[0] == "running", got
    assert took == steps and now[0] - 1000.0 <= 121.0, (took, now)


async def test_a_first_install_cut_at_any_step_is_gone_on_with_by_the_next_collect(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _confirmed(w, g, staged=False)
    late = _install_runs_long(w, monkeypatch)
    for sent in (1, 2):                                                        # the command; the upload, and again
        out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
        assert out.phase == "open" and out.job is None and len(late) == sent, (out, late)
        late[-1].answer()
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "open" and out.job is not None, out
    assert (_installs(w), _uploads(w)) == (2, 1)                               # nothing sent twice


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


# ---- nodes with no Python for the node program ------------------------------------------------------------------------

async def test_a_swarm_whose_nodes_have_no_python_closes_saying_what_to_do(tmp_path, monkeypatch):
    """The login node that recorded the home's Python was another architecture than the job's nodes, whose own system
    has none new enough: the job starts no node program and ends at once, and the swarm's close says so and what to do,
    from the nodes' own record of it."""
    from hpc_bridge import node_install, swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _open(w, g)).swarm.swarm_id
    d = counterpart_dir(w)
    (d / node_home.ARCH).rename(d / node_home.OTHER)                           # what that login node recorded
    job = swarm_job(w)
    script, nodefile = Path(job["script_path"]), tmp_path / "nodefile"
    nodefile.write_text("".join(f"{h}\n" for h in HOSTS))
    p = subprocess.run([BASH, str(script)], cwd=str(script.parent), capture_output=True, text=True, timeout=30,
                       env={**w.login.env(), "PBS_JOBID": f"{job['id']}.pbsserver", "PBS_NODEFILE": str(nodefile)})
    assert p.returncode == node_install.NO_PYTHON_EXIT, (p.returncode, p.stderr[-400:])   # the job ends: nothing bills on
    assert not (w.home / "counterparts.started").exists()                      # the other's Python was not tried
    till = time.monotonic() + 20                                               # (node 0 ends the job; the others are nohup'd)
    while len(left := list(script.parent.glob("refused.*.json"))) < len(HOSTS) and time.monotonic() < till:
        time.sleep(0.05)
    said = [json.loads(f.read_text()) for f in left]
    assert sorted(r["node"] for r in said) == list(range(len(HOSTS)))          # (here all of them run on one host)
    assert all((r["refused"], r["machine"]) == ("no_python", node_home.ARCH) for r in said), said
    w.sched.set(str(job["id"]), state="FAILED", start_time=w.clock.t, end_time=w.clock.t + 2)
    w.clock.advance(60)
    await swarm_nodes.tick(w.app)
    row = _ledger().swarm(sid)
    assert row["state"] == "closed", row
    assert "no Python 3.10 or later" in row["close_reason"] and "uv python install" in row["close_reason"], row
    assert f"/{node_home.ARCH}/python" in row["close_reason"], row


def _refused(w, node: int) -> None:
    """The record `node-python` leaves in the job's directory where it finds no Python on the node (what it writes:
    tests/test_node_roles.py)."""
    said = {"refused": "no_python", "host": HOSTS[node], "machine": node_home.ARCH, "node": node}
    (Path(swarm_job(w)["script_path"]).parent / f"refused.{HOSTS[node]}.{node}.json").write_text(json.dumps(said) + "\n")


async def test_a_node_that_could_not_start_is_refused_in_the_swarms_status_and_billed_with_its_job(tmp_path,
                                                                                                  monkeypatch):
    """One node of a job is of another architecture: its launch refused, the others run. The swarm's status says so of
    that node, with why, and counts its hours as lost; its handle's command says so too; and it is given to no one. A
    steward's next start on this facility installs again, for the user may have added a Python there."""
    from hpc_bridge import stewards, swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g)).swarm.swarm_id
    handles = [(await _as(w.app, COORD, "assign_node", swarm_id=sid, worker=f"w{i}")).handle for i in range(4)]
    w.exchange.start(w, skip=(3,))
    _refused(w, 3)
    stewards.local(w.app).ready.add(w.app.state.endpoint_id)   # a steward's start installed here before
    await swarm_nodes.tick(w.app)
    assert not stewards.local(w.app).ready
    reads: list[str] = []
    login_run = swarm_nodes._login_run

    async def counted(app, cmd, *a, **kw):
        reads.append(cmd)
        return await login_run(app, cmd, *a, **kw)

    monkeypatch.setattr(swarm_nodes, "_login_run", counted)
    w.clock.advance(60)
    await swarm_nodes.tick(w.app)
    assert not [c for c in reads if "HPCB_CP_BEGIN" in c]                      # it is looked for no more
    out = await _as(w.app, COORD, "status", id=sid)
    by = {n.node: n for n in out.swarm.nodes}
    assert [by[i].state for i in range(4)] == ["assigned"] * 3 + ["refused"], by
    assert by[3].reason and HOSTS[3] in by[3].reason and "no Python" in by[3].reason, by[3]
    assert by[3].host == HOSTS[3]                      # the reason names it: an issue report knows hosts from here
    assert [by[i].reason for i in range(3)] == [None] * 3
    assert by[3].lost_node_hours == pytest.approx(60 / 3600, abs=0.002) and by[3].starting_node_hours < 0.002, by[3]
    assert by[3].reason in out.notice and "bill" in out.notice.split(by[3].reason)[1], out.notice

    ran = await _as(w.app, "worker-3", "run_shell", node=handles[3], command="true")
    assert (ran.phase, ran.reason) == ("refused", "node_refused"), ran
    back = await _as(w.app, COORD, "cancel", id=handles[3])
    assert back.status == "down" and "can be given again" not in back.notice, back
    again = await _as(w.app, COORD, "assign_node", swarm_id=sid, worker="w4")
    assert (again.phase, again.reason) == ("refused", "swarm_full"), again


async def test_nodes_that_could_not_start_are_no_sign_that_hpc_bridge_hears_nothing(tmp_path, monkeypatch):
    """None of a swarm's nodes confirmed, though its job has run a while, has hpc-bridge build its exchange client again
    (every other job's too): not when each of them said that it could not start."""
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g)).swarm.swarm_id
    w.exchange.start(w, skip=(0, 1, 2, 3))
    for node in range(4):
        _refused(w, node)
    for _ in range(3):
        await swarm_nodes.tick(w.app)
        w.clock.advance(swarm_nodes.CONFIRM_GRACE_S)
    assert {n["state"] for n in _ledger().swarm_slices(sid)} == {"refused"} and _ledger().swarm_jobs(sid)[0]["started_at"]
    assert w.exchange.reconnects == 0
    assert not [c for c in w.exchange.calls if c[1] == "renew"]


async def test_a_swarm_whose_lead_node_could_not_start_closes_with_why_though_its_others_ran(tmp_path, monkeypatch):
    """The job ends with its lead node: where only that one refused, the close names it, not a job that just ended."""
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g)).swarm.swarm_id
    w.exchange.start(w, skip=(0,))
    await swarm_nodes.tick(w.app)
    assert [bool(n["counterpart"]) for n in _ledger().swarm_slices(sid)] == [False, True, True, True]
    _refused(w, 0)
    w.sched.set(str(swarm_job(w)["id"]), state="FAILED", end_time=w.clock.t + 2)
    w.clock.advance(60)
    await swarm_nodes.tick(w.app)
    row = _ledger().swarm(sid)
    assert row["state"] == "closed" and HOSTS[0] in row["close_reason"], row
    assert "lead node" in row["close_reason"] and "no Python 3.10 or later" in row["close_reason"], row
    assert _ledger().swarm_slices(sid)[0]["host"] == HOSTS[0]   # the close names it: an issue report knows it from here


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


@pytest.mark.parametrize("on", [True, False])
async def test_a_running_swarm_alone_keeps_the_rotation_going_until_it_is_closed(tmp_path, monkeypatch, on):
    """Whatever the stewards' flag: its token is the login's, and nothing is asked for it."""
    from hpc_bridge import login, stewards, warmth

    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: ("a-fresh-one", 4_000_000_000.0))
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    w.app.stewards = on
    sid = (await _open(w, g)).swarm.swarm_id
    eid = w.app.state.endpoint_id
    warmth._runner_for(w.app, "login")
    monkeypatch.setattr(stewards, "_login_up", lambda app, eid: True)
    assert _ledger().open_steward_records(eid) == []                 # no steward: the swarm alone
    assert await stewards.rotate(w.app) == "fresh"
    stewards.local(w.app).written[eid] = (0.0, 0.0)                    # due
    assert await stewards.rotate(w.app) == "rotated"
    assert (counterpart_dir(w) / "credential").read_text() == "a-fresh-one\n"
    assert stewards.local(w.app).written[eid][1] == 4_000_000_000.0
    assert not w.app.exchange_asked and w.app.exchange_note == ""
    _ledger().update_swarm(sid, state="closed")
    stewards.local(w.app).written[eid] = (0.0, 0.0)
    assert await stewards.rotate(w.app) == "none"                      # nothing left to rotate for


async def test_with_stewards_off_a_swarms_submit_and_a_later_bind_start_the_rotation(tmp_path, monkeypatch):
    """The loop itself: it runs while the swarm does, and with the swarm closed nothing starts."""
    from hpc_bridge import stewards

    real = stewards.ensure_rotation

    def ensure(app):   # the tests' switch for background loops, on for this one alone
        app.batch_autoloop = True
        try:
            real(app)
        finally:
            app.batch_autoloop = False

    monkeypatch.setattr(stewards, "ensure_rotation", ensure)
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    w.app.stewards = False
    stewards.ensure_rotation(w.app)
    assert stewards.local(w.app).rotation is None                       # no swarm yet
    sid = (await _open(w, g)).swarm.swarm_id
    for again in (False, True):
        if again:   # a restarted server's bind, the swarm still running
            stewards.ensure_rotation(w.app)
        loop = stewards.local(w.app).rotation
        assert loop is not None
        await asyncio.sleep(0.1)
        assert not loop.done()                                          # its look found the swarm
        loop.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await loop
        stewards.local(w.app).rotation = None
    _ledger().update_swarm(sid, state="closed")
    stewards.ensure_rotation(w.app)
    assert stewards.local(w.app).rotation is None
