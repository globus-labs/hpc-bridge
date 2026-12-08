"""The Aurora swarm pilot of 2026-12-08 (vault `Planned/Agent swarms.md` §13 "Phase 5"): five small findings, each
written failing first against aa1782e (the 0.1.30 release).

1. G6, ask then refuse. While a swarm was open, run_shell with no node and no confirm_spend answered the block's spend
   question (needs_confirmation), for the coordinator and for a worker; the refusal (`swarm_open`, `swarm_worker`)
   came only at confirm_spend=True. Nothing was billed, but an agent could ask the user to approve a block that would
   then be refused. Every billed path now refuses at once, as ensure_endpoint_up does: the block's shape, a reset of
   the block's session, a scheduler job started by hand from the login shape. A free login-shape command still runs.
2. The close event. The coordinator-gone drain (D14) logged `swarm.close` twice in one second; a job that ended on its
   own (the dead-man) logged none; the coordinator's abort logged one. One rule now: exactly once, when the swarm's
   close is decided, on every path.
3. No release event. The log had `swarm.assign` and no give-back, so a node given back and given again read as two
   assigns of one worker to one node. A handle retired — by its worker's cancel, the coordinator's, or a close — now
   logs `swarm.release` (handle, node, worker, why).
4. A stale running count. A command still running when the dead-man ended the job (`sleep 1500`) stayed recorded:
   its node read `ended` with running 1. When a swarm's job ends, the commands still recorded on its nodes are settled
   as ended with the job; a later poll answers that, with no result.
5. Wording. A handle its worker gave back was refused as "given back (drain)", and the ledger's handles said the same.
   They now say who gave it back, or what retired it with the swarm.
"""
from __future__ import annotations

import json

import pytest

from tests.swarm_world import pbs_world
from tests.test_swarm_phase2 import COORD, W1, _call, _fake_globus, _ledger, _opened, _rows, _world
from tests.test_swarm_phase3 import (
    _as,
    _assign,
    _idle_workers,
    _job_ended,
    _on,
    _running,
    _settle,
)
from tests.test_swarm_phase3 import pytestmark as _phase3_marks

pytestmark = _phase3_marks


def _events(sid: str, *kinds: str) -> list[tuple[str, dict]]:
    """The swarm's events of these kinds, in the order they were written: (kind, data)."""
    rows = sorted((r for r in _rows("event", batch_id=sid) if r["kind"] in kinds), key=lambda r: r["seq"])
    return [(r["kind"], json.loads(r["data"])) for r in rows]


def _closes(sid: str) -> list[dict]:
    return [d for _k, d in _events(sid, "swarm.close")]


def _releases(sid: str) -> list[dict]:
    return [d for _k, d in _events(sid, "swarm.release")]


def _reset_all(w) -> None:
    for n in w.exchange.nodes.values():
        n.act("reset", {})


# ================================================================================================================
# 1. G6: while a swarm is open, a billed call is refused at once — never asked first, then refused at the yes
# ================================================================================================================

_ASKED_THEN_REFUSED = [
    ("run_shell", {"command": "hostname"}),                                   # the block's shape, no node, no yes
    ("reset_session", {}),                                                    # the block's session: needs the block
    ("run_shell", {"command": "sbatch job.sh", "shape": "login"}),            # a scheduler job by hand, no yes
]


@pytest.mark.parametrize("agent", [COORD, W1], ids=["coordinator", "worker"])
@pytest.mark.parametrize("tool,args", _ASKED_THEN_REFUSED, ids=["run_shell", "reset_session", "hand_submit"])
async def test_a_billed_call_in_an_open_swarm_is_refused_at_once_never_asked(tmp_path, monkeypatch, agent, tool, args):
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    await _opened(w, g)
    sent = len(w.login.commands)
    out = await _call(w.app, tool, agent=agent, **args)
    want = "swarm_open" if agent == COORD else "swarm_worker"
    assert out.phase == "refused" and out.reason == want, out                 # not needs_confirmation: no ask
    assert (out.notice or "").startswith("Refused, nothing "), out.notice      # was started / ran (a hand submit)
    assert w.compute == [] and len(w.login.commands) == sent                  # nothing sent anywhere


_ALREADY_AT_ONCE = [
    ("ensure_endpoint_up", {"shape": "compute"}),
    ("submit_job", {"command": "echo hi", "walltime": "00:10:00"}),
    ("run_batch", {"command": "echo {n}", "rows": [{"n": 1}], "task_walltime_s": 60}),
    ("open_campaign", {"pool": {"max_blocks": 1, "walltime": "01:00:00", "task_walltime_s": 300, "partition": "main",
                                "whole_node": True}}),
    ("export_handoff", {"user_endpoint_config": {"partition": "main"}}),
]


@pytest.mark.parametrize("agent", [COORD, W1], ids=["coordinator", "worker"])
@pytest.mark.parametrize("tool,args", _ALREADY_AT_ONCE, ids=[t for t, _ in _ALREADY_AT_ONCE])
async def test_the_other_billed_tools_refuse_at_once_too(tmp_path, monkeypatch, agent, tool, args):
    """A guard (green before and after): the reach tools and ensure_endpoint_up refuse at their door, with no yes."""
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    await _opened(w, g)
    out = await _call(w.app, tool, agent=agent, **args)
    phase = getattr(out, "phase", None) or getattr(out, "status", None)
    assert phase == "refused" and out.reason == ("swarm_open" if agent == COORD else "swarm_worker"), out


@pytest.mark.parametrize("agent", [COORD, W1], ids=["coordinator", "worker"])
async def test_a_free_login_shape_command_still_runs_in_an_open_swarm(tmp_path, monkeypatch, agent):
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    await _opened(w, g)
    out = await _call(w.app, "run_shell", agent=agent, command="echo free", shape="login")
    assert out.phase == "complete" and "free" in out.stdout, out


# ================================================================================================================
# 2. The close event: exactly once, on every close path
# ================================================================================================================

async def _closed_by_d14(w, g, monkeypatch) -> str:
    """The coordinator gone and no worker active: the drain (nothing runs, so its job ends at once), then closed."""
    from hpc_bridge import counterpart, swarm_nodes

    sid, _hs = await _idle_workers(w, g, monkeypatch)
    w.clock.advance(swarm_nodes.COORDINATOR_LAPSE_S + swarm_nodes.ACTIVE_GRACE_S + 1)
    await swarm_nodes.tick(w.app)
    w.clock.advance(counterpart.GRACE_S + 1)
    await swarm_nodes.tick(w.app)
    w.exchange.tick()
    assert _settle(lambda: _job_ended(w))
    await swarm_nodes.tick(w.app)
    return sid


async def _dead_man(w, g, monkeypatch, *, command: str | None = None) -> tuple[str, str, str | None]:
    """The laptop gone past the dead-man time: the counterparts wind down and end the job themselves; then a look
    (the laptop back) reads the job gone and closes the swarm — "its job ended on its own". `command`: run on w1's
    node first, still running when the job ends. Returns (swarm, w1's handle, the command's task id)."""
    from hpc_bridge import counterpart, swarm_nodes

    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    task = None
    if command is not None:
        out = await _on(w, W1, h, command)
        assert out.phase == "running", out
        task = out.task_id
    w.clock.advance(3600 + 1)                                                  # no tick, no renewal: T passes
    w.exchange.tick()
    w.clock.advance(counterpart.GRACE_S + 1)
    w.exchange.tick()
    assert _settle(lambda: _job_ended(w))
    w.exchange.dead |= set(w.exchange.nodes)                                   # the job's processes went with it
    await swarm_nodes.tick(w.app)
    s = _ledger().swarm(sid)
    assert s["state"] == "closed" and "on its own" in (s["close_reason"] or ""), s
    return sid, h, task


async def _closed_by_abort(w, g, monkeypatch) -> str:
    from hpc_bridge import swarm_nodes

    sid, _hs = await _idle_workers(w, g, monkeypatch)
    await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    for _ in range(3):
        if _ledger().swarm(sid)["state"] == "closed":
            break
        await swarm_nodes.tick(w.app)
    return sid


async def _drained_then_closed_by_the_user(w, g, monkeypatch) -> str:
    """The coordinator drains while a command runs (TERM, the grace); the user then closes it in their own terminal:
    a second close path on a swarm already closing."""
    from hpc_bridge import confirm, swarm_nodes

    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    assert (await _on(w, W1, h, "sleep 600")).phase == "running"
    assert (await _as(w.app, COORD, "cancel", id=sid, mode="drain")).status == "draining"
    assert confirm.close(sid, say=lambda s: None, run_login=lambda cmd: w.login.submit(cmd).result().stdout)
    for _ in range(3):
        if _ledger().swarm(sid)["state"] == "closed":
            break
        await swarm_nodes.tick(w.app)
    _reset_all(w)
    return sid


async def _closed_on_its_own(w, g, monkeypatch) -> str:
    return (await _dead_man(w, g, monkeypatch))[0]


_CLOSE_PATHS = {"d14": _closed_by_d14, "on_its_own": _closed_on_its_own, "abort": _closed_by_abort,
                "drain_then_user_close": _drained_then_closed_by_the_user}


@pytest.mark.parametrize("path", list(_CLOSE_PATHS))
async def test_a_swarm_logs_its_close_exactly_once_on_every_path(tmp_path, monkeypatch, path):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _CLOSE_PATHS[path](w, g, monkeypatch)
    assert _ledger().swarm(sid)["state"] == "closed"
    closes = _closes(sid)
    assert len(closes) == 1, closes
    assert closes[0]["reason"] == _ledger().swarm(sid)["close_reason"].split("; closed unconfirmed")[0], closes


# ================================================================================================================
# 3. The release event: a handle retired is logged, whoever retired it
# ================================================================================================================

async def test_a_node_given_back_and_given_again_reads_as_assign_release_assign(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h1 = (await _assign(w, sid, "w1")).handle
    assert (await _on(w, W1, h1, "echo hi")).phase == "complete"
    assert (await _as(w.app, W1, "cancel", id=h1)).status == "down"           # its worker gives it back
    h2 = (await _assign(w, sid, "w1")).handle                                  # and gets a node again: node 0
    got = _events(sid, "swarm.assign", "swarm.release")
    assert got == [("swarm.assign", {"handle": h1, "node": 0, "worker": "w1"}),
                   ("swarm.release", {"handle": h1, "node": 0, "worker": "w1", "why": "given back by its worker"}),
                   ("swarm.assign", {"handle": h2, "node": 0, "worker": "w1"})], got
    assert (await _as(w.app, W1, "cancel", id=h1)).status == "down"           # given back twice: logged once
    assert len(_releases(sid)) == 1, _releases(sid)


async def test_a_node_the_coordinator_gives_back_is_logged_as_the_coordinators(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w2")).handle
    assert (await _as(w.app, COORD, "cancel", id=h)).status == "down"
    assert _releases(sid) == [{"handle": h, "node": 0, "worker": "w2", "why": "given back by the coordinator"}]


@pytest.mark.parametrize("path,why", [("abort", "ended with the swarm"), ("d14", "drained with the swarm"),
                                      ("on_its_own", "ended with the swarm's job")])
async def test_a_close_logs_a_release_for_every_handle_it_retires(tmp_path, monkeypatch, path, why):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _CLOSE_PATHS[path](w, g, monkeypatch)
    handles = _ledger().swarm_handles(sid)
    assert handles and all(h["released_at"] is not None for h in handles), handles
    got = _releases(sid)
    assert sorted(d["handle"] for d in got) == sorted(h["handle"] for h in handles), got   # each once
    assert {d["why"] for d in got} == {why}, got
    assert {h["released_why"] for h in handles} == {why}, handles


# ================================================================================================================
# 4. A command still recorded when the swarm's job ends is settled with the job
# ================================================================================================================

async def test_a_command_running_when_the_dead_man_ended_the_job_is_settled_with_it(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid, h, _task = await _dead_man(w, g, monkeypatch, command="sleep 600")
        nodes = _ledger().swarm_nodes(sid)
        assert [(n["state"], n["running"]) for n in nodes] == [("ended", 0)] * len(nodes), nodes
        req = next(r for r in _rows("swarm_request", handle=h) if r["command"] == "sleep 600")
        assert req["ended_at"] is not None and req["returned"] == 0, req      # settled; its outcome never came
    finally:
        _reset_all(w)


async def test_a_poll_of_a_command_that_ended_with_its_swarms_job_says_so_with_no_result(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid, _h, task = await _dead_man(w, g, monkeypatch, command="sleep 600")
        calls = len(w.exchange.calls)
        out = await _as(w.app, W1, "poll_task", task_id=task)
        notice = out.notice or ""
        assert out.phase == "failed" and out.exit_code is None and out.stdout == "", out   # no result, none to come
        assert "ended with" in notice and sid in notice and "no result" in notice, notice
        assert len(w.exchange.calls) == calls                                  # nothing asked of a gone node
    finally:
        _reset_all(w)


# ================================================================================================================
# 5. Wording: a retired handle says what retired it
# ================================================================================================================

async def test_a_handle_its_worker_gave_back_says_so(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    assert (await _on(w, W1, h, "echo hi")).phase == "complete"
    assert (await _as(w.app, W1, "cancel", id=h)).status == "down"
    got = await _on(w, W1, h, "pwd")
    notice = got.notice or ""
    assert got.reason == "node_released" and "given back by its worker" in notice, notice
    assert "(drain)" not in notice and "(abort)" not in notice, notice
    assert _ledger().swarm_handle(h)["released_why"] == "given back by its worker"


# ================================================================================================================
# Review round 1 (of 0f10c86), each written failing first against it — but the guards marked so
# ================================================================================================================

def _login_exec(w) -> list[str]:
    """The facility's fresh-SSH channel (login_shell), recording what it was asked to run."""
    ran: list[str] = []

    async def login_exec(cmd):
        ran.append(cmd)
        return 0, "Submitted batch job 4242\n", ""

    w.app.facility.login_exec = login_exec
    return ran


@pytest.mark.parametrize("agent", [COORD, W1], ids=["coordinator", "worker"])
async def test_a_hand_submit_inside_a_function_is_refused_at_the_login_door(tmp_path, monkeypatch, agent):
    """The login door reads a command as the node guard does: the bodies of the functions it defines too."""
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    await _opened(w, g)
    sent = len(w.login.commands)
    out = await _call(w.app, "run_shell", agent=agent, command="f(){ sbatch job.sh; }; f", shape="login")
    assert out.phase == "refused" and out.reason == ("swarm_open" if agent == COORD else "swarm_worker"), out
    assert "`sbatch`" in (out.notice or ""), out.notice
    assert len(w.login.commands) == sent


@pytest.mark.parametrize("command", ["sbatch job.sh", "f(){ sbatch job.sh; }; f"], ids=["direct", "in_a_function"])
@pytest.mark.parametrize("agent", [COORD, W1], ids=["coordinator", "worker"])
async def test_a_hand_submit_over_login_shell_is_refused_while_a_swarm_is_open(tmp_path, monkeypatch, agent, command):
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    await _opened(w, g)
    ran = _login_exec(w)
    out = await _call(w.app, "login_shell", agent=agent, command=command)
    assert out.exit_code != 0 and ran == [], (out, ran)                        # nothing ran over the fresh SSH
    assert "Refused" in (out.notice or "") and "`sbatch`" in (out.notice or ""), out.notice


async def test_with_no_swarm_open_login_shells_hand_submit_keeps_its_advisory(tmp_path, monkeypatch):
    """A guard (green before and after): #176 unchanged where no swarm is open."""
    _fake_globus(monkeypatch)
    w = _world(tmp_path)
    ran = _login_exec(w)
    out = await _call(w.app, "login_shell", agent=W1, command="sbatch job.sh")
    assert out.exit_code == 0 and ran == ["sbatch job.sh"], (out, ran)
    assert "`sbatch` here submitted a scheduler job" in (out.notice or ""), out.notice


async def test_with_no_swarm_open_run_shells_hand_submit_keeps_its_advisory(tmp_path, monkeypatch):
    """A guard (green before and after), through the tool and its door: #176 unchanged where no swarm is open."""
    _fake_globus(monkeypatch)
    w = _world(tmp_path)
    (tmp_path / "job.sh").write_text("#!/bin/bash\nhostname\n")
    for agent in (COORD, None):
        out = await _call(w.app, "run_shell", agent=agent, command=f"sbatch {tmp_path}/job.sh", shape="login")
        assert out.phase == "complete" and "Submitted batch job" in out.stdout, out
        assert "`sbatch` here submitted a scheduler job" in (out.notice or ""), out.notice


@pytest.mark.parametrize("agent", [COORD, W1], ids=["coordinator", "worker"])
async def test_a_free_login_command_that_names_a_submit_command_runs_in_a_swarm(tmp_path, monkeypatch, agent):
    """A guard (green before and after): a name in an argument is not a submit."""
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    await _opened(w, g)
    (tmp_path / "log").write_text("qsub ran here\n")
    out = await _call(w.app, "run_shell", agent=agent, command=f"grep qsub {tmp_path}/log", shape="login")
    assert out.phase == "complete" and "qsub ran here" in out.stdout, out


async def test_the_coordinators_hand_submit_refusal_names_it_and_the_way_on(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    w.app.reach = True                                                         # a server started with the reach tools
    sid = (await _opened(w, g)).swarm.swarm_id
    out = await _call(w.app, "run_shell", agent=COORD, command="qsub job.sh", shape="login")
    notice = out.notice or ""
    assert out.reason == "swarm_open" and "`qsub`" in notice and sid in notice, notice
    assert "assign_node" in notice and f'cancel("{sid}")' in notice, notice


async def test_a_workers_hand_submit_refusal_never_sends_it_to_the_coordinator(tmp_path, monkeypatch):
    """The coordinator is refused the same submit: the refusal says so, and that work goes on a node of the swarm."""
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    w.app.reach = True
    sid = (await _opened(w, g)).swarm.swarm_id
    out = await _call(w.app, "run_shell", agent=W1, command="sbatch job.sh", shape="login")
    notice = out.notice or ""
    assert out.reason == "swarm_worker" and "`sbatch`" in notice and sid in notice, notice
    assert "Ask the coordinator" not in notice and "coordinator" in notice and "node" in notice, notice


async def test_a_give_back_in_flight_as_the_job_ends_leaves_nothing_running(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        h = (await _assign(w, sid, "w1")).handle
        assert (await _on(w, W1, h, "echo hi")).phase == "complete"

        async def call(cp, action, args, *, timeout=10.0):
            if action == "status":                     # the job ends meanwhile; the loop closes the swarm
                other = _ledger()
                other.finish_swarm(sid, reason="its job ended on its own (exit 0)")
                other.close()
                raise TimeoutError()
            raise AssertionError(action)

        monkeypatch.setattr(w.exchange, "call", call)
        out = await _as(w.app, W1, "cancel", id=h)
        nodes = [(n["state"], n["running"]) for n in _ledger().swarm_nodes(sid)]
        assert nodes == [("ended", 0)] * len(nodes), nodes
        assert out.status == "down" and "assign_node" not in (out.notice or ""), out
        # (the give-back claims the handle before it asks the node — the reviews of 2026-12-08 — so it is its
        # worker's retirement; the answer says the swarm closed with its job)
        assert "is closed (its job ended on its own" in (out.notice or ""), out.notice
        assert len(_releases(sid)) == 1, _releases(sid)
    finally:
        _reset_all(w)


async def test_a_result_delivered_as_the_job_ended_is_never_reported_lost(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        h = (await _assign(w, sid, "w1")).handle
        out = await _on(w, W1, h, "sleep 2; echo done")
        assert out.phase == "running", out
        real = w.exchange.call

        async def call(cp, action, args, *, timeout=10.0):
            got = await real(cp, action, args, timeout=timeout)
            if action == "poll":                       # the job ends just as the poll's answer comes back
                other = _ledger()
                other.finish_swarm(sid, reason="its job ended on its own (exit 0)")
                other.close()
            return got

        monkeypatch.setattr(w.exchange, "call", call)
        first = await _as(w.app, W1, "poll_task", task_id=out.task_id, wait=10)
        assert first.phase == "complete" and first.stdout == "done\n", first   # delivered
        again = await _as(w.app, W1, "poll_task", task_id=out.task_id)
        assert "no result" not in (again.notice or ""), again                   # never said lost afterwards
    finally:
        _reset_all(w)


# ================================================================================================================
# Review round 2 (of 912e155), each written failing first against it — but the guard marked so
# ================================================================================================================

async def test_a_second_give_back_in_an_open_swarm_says_it_was_already_given_back(tmp_path, monkeypatch):
    """W1 and the coordinator give the same node back at once: the coordinator's, while W1's waits on its counterpart,
    finds the handle retired by W1's — the swarm still open, the node free once W1's is done. Never "its job is being
    ended". (Since the reviews of 2026-12-08 a give-back claims the handle before it asks the node, so the first one
    retires it and the second finds it retired: before, the later to finish found it so.)"""
    import asyncio

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    assert (await _on(w, W1, h, "echo hi")).phase == "complete"
    real, gate, asked = w.exchange.call, asyncio.Event(), []

    async def call(cp, action, args, *, timeout=10.0):
        if action == "status":
            asked.append(cp)
            if len(asked) == 1:
                await gate.wait()                      # the first give-back waits on its counterpart…
        return await real(cp, action, args, timeout=timeout)

    monkeypatch.setattr(w.exchange, "call", call)
    first = asyncio.create_task(_as(w.app, W1, "cancel", id=h))
    await asyncio.sleep(0.05)
    second = await _as(w.app, COORD, "cancel", id=h)                           # …while the coordinator's completes
    gate.set()
    first = await first
    assert first.status == "down" and "already given back" not in (first.notice or ""), first
    assert second.status == "down" and "already given back" in (second.notice or ""), second
    assert "given back by its worker" in (second.notice or ""), second.notice
    assert "being ended" not in (second.notice or "") and _ledger().swarm(sid)["state"] == "open", second.notice
    assert next(n for n in _ledger().swarm_nodes(sid) if n["idx"] == 0)["state"] == "free"
    assert len(_releases(sid)) == 1, _releases(sid)
    _reset_all(w)


async def test_a_draining_give_back_sets_the_nodes_count_with_the_handles_retirement(tmp_path, monkeypatch):
    """No gap for another process's close: the node's `running` is written in one transaction with its return to the
    pool (`return_swarm_node`; since the reviews of 2026-12-08 that is after the node was signalled, the handle claimed
    before), so a finish_swarm that runs right after it leaves the ended node with nothing running. (A finish_swarm
    between the claim and the return: test_a_give_back_in_flight_as_the_job_ends_leaves_nothing_running.)"""
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    assert (await _on(w, W1, h, "echo hi")).phase == "complete"

    async def call(cp, action, args, *, timeout=10.0):
        raise TimeoutError()                           # no answer: the give-back drains

    monkeypatch.setattr(w.exchange, "call", call)
    led = w.app.ledger
    give_back = led.return_swarm_node
    returned: list[tuple] = []

    def then_the_job_ends(handle, **kw):
        give_back(handle, **kw)
        returned.append((kw["node_state"], kw["running"]))
        other = _ledger()                              # another process closes the swarm right after
        other.finish_swarm(sid, reason="its job ended on its own (exit 0)")
        other.close()

    monkeypatch.setattr(led, "return_swarm_node", then_the_job_ends)
    await _as(w.app, W1, "cancel", id=h)
    assert returned == [("draining", 1)], returned     # the premise: a draining return, its count 1
    nodes = [(n["state"], n["running"]) for n in _ledger().swarm_nodes(sid)]
    assert nodes == [("ended", 0)] * len(nodes), nodes
    _reset_all(w)


def _unreadable(monkeypatch) -> None:
    """The swarm guard's reading fails (an executor shutting down, a lexer surprise)."""
    from hpc_bridge import swarm_nodes

    def fails(command, *, inside_job=True):
        raise RuntimeError("cannot schedule new futures after shutdown")

    monkeypatch.setattr(swarm_nodes, "_node_submit", fails)


@pytest.mark.parametrize("agent", [COORD, W1], ids=["coordinator", "worker"])
async def test_a_login_command_the_swarm_door_cannot_read_is_refused_never_run(tmp_path, monkeypatch, agent):
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    await _opened(w, g)
    _unreadable(monkeypatch)
    ran = _login_exec(w)
    sent = len(w.login.commands)
    out = await _call(w.app, "run_shell", agent=agent, command="echo free", shape="login")
    assert out.phase == "refused" and "could not read" in (out.notice or ""), out
    assert len(w.login.commands) == sent
    over_ssh = await _call(w.app, "login_shell", agent=agent, command="echo free")
    assert over_ssh.exit_code != 0 and "could not read" in (over_ssh.notice or "") and ran == [], (over_ssh, ran)


async def test_a_node_command_the_guard_cannot_read_is_refused_never_sent(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    _unreadable(monkeypatch)
    calls = len(w.exchange.calls)
    out = await _on(w, W1, h, "echo hi")
    assert out.phase == "refused" and out.reason == "node_submit" and "could not read" in (out.notice or ""), out
    assert not [c for c in w.exchange.calls[calls:] if c[1] == "run"], w.exchange.calls[calls:]


async def test_with_no_swarm_open_an_unreadable_guard_changes_nothing(tmp_path, monkeypatch):
    """A guard (green before and after): outside a swarm the swarm's reading is never consulted — #176 as it is."""
    _fake_globus(monkeypatch)
    w = _world(tmp_path)
    _unreadable(monkeypatch)
    out = await _call(w.app, "run_shell", agent=W1, command="echo free", shape="login")
    assert out.phase == "complete" and "free" in out.stdout, out
