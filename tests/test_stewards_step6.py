"""Stewards, step 6 (vault `Planned/Stewards.md` §15): rotation, one shared steward process per node, and an agent run
again after a 403. Written against the build's own seams; the local-exchange tier (tests/test_steward_exchange.py) runs
the shipped node program for the same three.

What is pinned:
- rotation (part 1): while a record that carries a steward is open, the facility home's credential is rewritten once
  the one this process wrote there has less than ROTATE_LEFT_S left — on SSH by a function task on the free login
  shape, only while it is up (never brought up); on a facility endpoint by ONE task riding right behind the block's
  own answer, sent only within ROTATE_RIDE_S and only at an idle moment, its future what a stop's drain waits for.
  Where it rotates, `token_short` is lifted (a placement's token covers only until the next rotation); a facility pool
  sends no task of its own, so it keeps `token_short`. Flag off: nothing rotates, nothing is written.
- the shared process (part 2), node side: a job's steward as an agent of its node's process — its job script watched by
  pid and start time, job.sh's TERM marker read, what it said kept beside job.sh (so the next process goes on as the
  same agent, its seq never reused), `steward.done` written for job.sh; the spool (requests, the lock: one process at a
  time); server side: an array's evidence per task, at most ARRAY_SAID named, never "running" (no task is asked) and
  never tied to the job's end.
- an agent run again (part 3): it waits for a NEWER usable credential — never the refused one, never a loose file —
  and gives up only once it has nothing more to say.
- the test-only knob: a stand-in token, and every token clock scaled to it.
"""
from __future__ import annotations

import asyncio
import itertools
import json
import os
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest

from hpc_bridge import counterpart, login, node_install, sched_jobs, stewards
from hpc_bridge.ledger import Ledger
from tests.support import node_home
from tests.test_stewards import HOUR, TOKEN, _box, _led, _submit, _world
from tests.test_stewards_mep import _landed, _mep, _yes

MAILBOX = "6e1f2c3a-4b5d-4e6f-8a7b-9c0d1e2f3a4b"
SLURM_TASK = {"SLURM_JOB_ID": "6002", "SLURM_ARRAY_JOB_ID": "6000", "SLURM_ARRAY_TASK_ID": "2"}


@pytest.fixture
def hub():
    from tests.swarm_world import FakeClock, FakeExchange

    return FakeExchange(FakeClock())


@pytest.fixture
def no_login(monkeypatch):
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: None)


@pytest.fixture
def ssh(tmp_path, monkeypatch, no_login):
    """An SSH route, stewards on, a token handed in good for 48 h, the free login shape up."""
    w = _world(tmp_path, on=True)
    monkeypatch.setattr(stewards, "_now", w.clock)
    stewards.hand_token(w.app, TOKEN, w.clock.t + 48 * HOUR)
    return w


def _login_up(w) -> None:
    from hpc_bridge import warmth

    warmth._runner_for(w.app, "login")
    w.app.shapes["login"].block.warm_confirmed_at = time.monotonic()


def _cred(w) -> str:
    return (w.home / node_install.COUNTERPART_DIR / "credential").read_text().strip()


# ---- part 1: rotation on an SSH route --------------------------------------------------------------------------------

async def test_a_job_outliving_the_token_gets_a_steward_now_that_its_credential_is_rotated(ssh):
    """`token_short` lifted on SSH: the token written must last only until the next rotation (ROTATE_LEFT_S at most)
    plus an hour — a 72 h job gets its steward with a 48 h token."""
    got = await stewards.place(ssh.app, "job", "job-0123456789ab", walltime_s=72 * HOUR, footprint_ok=True)
    assert got.mailbox is not None and got.why_none is None, got


async def test_a_token_that_cannot_reach_the_next_rotation_is_still_token_short(ssh):
    """A token handed in (a live test, no login to refresh from) with less left than the rotation's period and an
    hour: no steward — the rotation could not replace it in time."""
    stewards.hand_token(ssh.app, TOKEN, ssh.clock.t + 10 * HOUR)
    got = await stewards.place(ssh.app, "job", "job-0123456789ab", walltime_s=72 * HOUR, footprint_ok=True)
    assert got == stewards.Placement(None, "token_short")
    short = await stewards.place(ssh.app, "job", "job-0123456789ac", walltime_s=2 * HOUR, footprint_ok=True)
    assert short.mailbox is not None   # (it covers a short job, as before)


async def test_the_ssh_rotation_rewrites_the_credential_while_a_record_is_open_and_stops_when_none_is(ssh,
                                                                                                    monkeypatch):
    n = [0]

    def fresh(app_factory=None):   # the login refreshes a new 48 h token each time it is asked
        n[0] += 1
        return f"tok-rotated-{n[0]}", ssh.clock.t + 48 * HOUR

    monkeypatch.setattr(login, "exchange_token", fresh)
    out = await _submit(ssh.app, walltime="01:00:00")
    _login_up(ssh)
    eid = ssh.app.state.endpoint_id
    assert _led(ssh).open_steward_records(eid) == [("job", out.job.job_id)]
    assert await stewards.rotate(ssh.app) == "fresh"                       # the placement just wrote one
    writes = len(ssh.login.functions)
    ssh.clock.advance(21 * HOUR)                                           # 27 h left: under ROTATE_LEFT_S (28 h)
    assert stewards.rotation_due(ssh.app, eid)
    assert await stewards.rotate(ssh.app) == "rotated"
    assert [f[0] for f in ssh.login.functions[writes:]] == ["write_secret"] and _cred(ssh) == "tok-rotated-1"
    exp = float((ssh.home / node_install.COUNTERPART_DIR / "credential.exp").read_text())
    assert exp == pytest.approx(ssh.clock.t + 48 * HOUR)                   # its expiry beside it
    assert all("tok-rotated" not in c for c in ssh.login.commands)          # never in a command's text
    assert await stewards.rotate(ssh.app) == "fresh"
    ssh.clock.advance(21 * HOUR)
    ssh.app.shapes["login"].block.warm_confirmed_at = None                 # the login shape is not up
    assert await stewards.rotate(ssh.app) == "down" and _cred(ssh) == "tok-rotated-1"   # never brought up to rotate
    _led(ssh).update_job(out.job.job_id, state="done")                     # the record ended
    assert _led(ssh).open_steward_records(eid) == []
    assert await stewards.rotate(ssh.app) == "none"                        # nothing open: the loop ends


async def test_a_credential_in_the_home_good_for_longer_is_kept_and_the_rotation_counts_from_it(ssh, monkeypatch):
    """Another server on the same home wrote one that expires later: this one's write is not made, and its next is due
    once THAT one has less than ROTATE_LEFT_S left."""
    out = await _submit(ssh.app, walltime="01:00:00")
    _login_up(ssh)
    eid, later = ssh.app.state.endpoint_id, max(ssh.clock.t, time.time()) + 400 * HOUR
    await node_install.write_credential(ssh.app, "another-servers", later)
    monkeypatch.setattr(stewards, "rotation_due", lambda app, eid, now=None: True)
    assert out.job and await stewards.rotate(ssh.app) == "rotated"
    assert _cred(ssh) == "another-servers" and stewards.local(ssh.app).written[eid] == (ssh.clock.t, later)


async def test_after_a_new_login_the_rotations_next_look_writes_its_token(ssh, monkeypatch):
    """The old login's token is never written as the new one's, and the home's is due however long it has left: it may
    be another identity's, or revoked (why the user signed in again)."""
    from hpc_bridge import warmth

    out = await _submit(ssh.app, walltime="01:00:00")
    _login_up(ssh)
    assert out.job and await stewards.rotate(ssh.app) == "fresh" and _cred(ssh) == TOKEN
    warmth._forget_identity_verdicts(ssh.app)
    assert stewards.local(ssh.app).token is None
    ssh.clock.advance(60)
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: ("tok-new-login", ssh.clock.t + 48 * HOUR))
    _login_up(ssh)                                                         # (its runner made again)
    assert await stewards.rotate(ssh.app) == "rotated" and _cred(ssh) == "tok-new-login"


async def test_a_restarted_server_rotates_at_its_first_look(ssh, monkeypatch):
    """This process wrote nothing on that home yet (a restart: an earlier process's records still open): due."""
    out = await _submit(ssh.app)
    stewards.local(ssh.app).written.clear()
    _login_up(ssh)
    assert out.job and stewards.rotation_due(ssh.app, ssh.app.state.endpoint_id)
    assert await stewards.rotate(ssh.app) == "rotated"


async def test_with_stewards_off_nothing_rotates_for_a_steward(ssh):
    """An earlier process's stewards left their record open: with stewards off now, it is no reason to rotate (a swarm
    is: tests/test_swarm_laydown.py (f))."""
    assert (await _submit(ssh.app)).job
    ssh.app.stewards = False
    ssh.app.batch_autoloop = True
    stewards.local(ssh.app).written.clear()                                # (due, were anything to rotate for)
    _login_up(ssh)
    sent = len(ssh.login.functions)
    assert _led(ssh).open_steward_records(ssh.app.state.endpoint_id)
    assert await stewards.rotate(ssh.app) == "none" and len(ssh.login.functions) == sent
    stewards.ensure_rotation(ssh.app)
    assert stewards.local(ssh.app).rotation is None


async def test_the_rotation_loop_starts_with_a_mailbox_and_ends_with_nothing_open(ssh, monkeypatch):
    ssh.app.batch_autoloop = True
    looks: list[str] = []

    async def rotate(app):
        looks.append("look")
        return "none"

    monkeypatch.setattr(stewards, "rotate", rotate)
    await stewards.place(ssh.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    task = stewards.local(ssh.app).rotation
    assert task is not None
    await asyncio.wait_for(task, 5)
    assert looks == ["look"]


async def test_a_blocks_or_campaigns_row_starts_the_rotation_loop_too(ssh, monkeypatch):
    """A block or campaign placed after the bind's look (which found nothing open and ended) restarts the loop:
    its row (keep_box, called under app.lock: a task scheduled, never awaited)."""
    ssh.app.batch_autoloop = True
    looks: list[str] = []

    async def rotate(app):
        looks.append("look")
        return "none"

    monkeypatch.setattr(stewards, "rotate", rotate)
    stewards.keep_box(ssh.app, "campaign", "camp-0123456789ab",
                      stewards.Prepared(stewards.Placement(MAILBOX, None), "http://x"))
    task = stewards.local(ssh.app).rotation
    assert task is not None
    await asyncio.wait_for(task, 5)
    assert looks == ["look"]
    stewards.local(ssh.app).rotation = None
    stewards.keep_box(ssh.app, "block", "e/1", stewards.Prepared(stewards.Placement(None, "small")))
    assert stewards.local(ssh.app).rotation is None                       # no mailbox: nothing to rotate for


# ---- part 1: rotation on a facility endpoint -------------------------------------------------------------------------

async def test_a_facility_session_block_outliving_the_token_gets_a_steward_but_a_pool_does_not(monkeypatch, hub,
                                                                                            no_login):
    """The session block's credential is rotated by a task riding behind its own answers: `token_short` lifted. A
    facility POOL sends no task of its own, so nothing rotates for it: a 50 h pool with a 48 h token is token_short."""
    app = await _mep(monkeypatch, hub, on=True)
    stewards.hand_token(app, TOKEN, time.time() + 48 * HOUR)
    block = await stewards.prepare(app, "block", walltime_s=50 * HOUR, footprint_ok=True, facility=True)
    pool = await stewards.prepare(app, "campaign", walltime_s=50 * HOUR, footprint_ok=True, facility=True,
                                  needs_landed=True)
    assert block.mailbox is not None, block
    assert pool == stewards.Placement(None, "token_short")


async def test_a_facility_rotation_rides_right_behind_the_blocks_answer_to_a_command(monkeypatch, hub, no_login):
    from hpc_bridge.server import _run_shell

    monkeypatch.setattr(stewards, "LAY_DOWN_RETRY_S", 0.05)
    app = await _mep(monkeypatch, hub, on=True)
    await _yes(app)
    await _landed(app)
    eid, rt = app.state.endpoint_id, app.shapes["compute"]
    assert not stewards.rotation_due(app, eid)                             # the lay-down just wrote one
    sent = len(app.lay.functions)
    await _run_shell(app, "true", shape="compute", agent_call=True)
    await asyncio.sleep(0.2)
    assert len(app.lay.functions) == sent                                  # not due: nothing rides
    stewards.local(app).written[eid] = (time.time() - 21 * HOUR, time.time() + 3600)   # due
    await _run_shell(app, "true", shape="compute", agent_call=True)       # the block answers…
    for _ in range(100):
        if len(app.lay.functions) > sent:
            break
        await asyncio.sleep(0.05)
    (fn, args), = app.lay.functions[sent:]                                 # …and one rotation rides behind it
    assert fn is counterpart.write_secret and args[0] == f"{node_install.COUNTERPART_DIR}/credential"
    assert args[1] == TOKEN and args[2] > time.time() + 47 * HOUR          # the token its argument only
    assert TOKEN not in json.dumps(app.built) and all(TOKEN not in c for c in app.lay.commands)
    for _ in range(100):
        if not stewards.rotation_due(app, eid):
            break
        await asyncio.sleep(0.05)
    assert not stewards.rotation_due(app, eid)
    assert stewards.lay_down_done(app, eid, str(rt.block.job))


async def test_a_blocks_tasks_say_whose_the_token_is_and_a_later_one_kept_there_is_counted(monkeypatch, hub, no_login):
    """The lay-down and the rotation on a facility endpoint: each says whose the token it sends is, and where one in
    the home that expires later was kept, that one's expiry is what this process counts from."""
    from hpc_bridge import exchange

    async def whose(app):
        return "id-a an-exchange"

    monkeypatch.setattr(exchange, "token_owner", whose)
    monkeypatch.setattr(stewards, "LAY_DOWN_RETRY_S", 0.05)
    app = await _mep(monkeypatch, hub, on=True)
    eid, first, second = app.state.endpoint_id, time.time() + 300 * HOUR, time.time() + 400 * HOUR
    real, kept = app.lay.submit_function, [first, second]

    def keeps(fn, *args):
        fut = real(fn, *args)
        fut.result().update(kept="newer", expires=repr(kept[len(app.lay.functions) - 1]))
        return fut

    monkeypatch.setattr(app.lay, "submit_function", keeps)
    await _yes(app)
    await _landed(app)
    assert stewards.local(app).landed[eid] == first and stewards.local(app).written[eid][1] == first
    stewards.local(app).written[eid] = (time.time(), time.time() + 3600)   # due
    assert await stewards._rotate_facility(app, "compute", app.shapes["compute"], eid, "41",
                                           time.monotonic() + 5) == "rotated"
    assert [(fn, args[-1]) for fn, args in app.lay.functions] == [
        (counterpart.lay_down, "id-a an-exchange"), (counterpart.write_secret, "id-a an-exchange")]
    assert stewards.local(app).landed[eid] == second and stewards.local(app).written[eid][1] == second


async def test_a_facility_rotation_never_goes_later_than_its_ride_nor_onto_a_busy_block(monkeypatch, hub, no_login):
    from hpc_bridge.server import _run_shell

    monkeypatch.setattr(stewards, "LAY_DOWN_RETRY_S", 0.05)
    monkeypatch.setattr(stewards, "ROTATE_RIDE_S", 0.3)
    app = await _mep(monkeypatch, hub, on=True)
    await _yes(app)
    await _landed(app)
    eid = app.state.endpoint_id
    stewards.local(app).written[eid] = (time.time() - 21 * HOUR, time.time() + 3600)
    monkeypatch.setattr(stewards, "_idle", lambda *a: False)               # our work holds the block throughout
    sent = len(app.lay.functions)
    await _run_shell(app, "true", shape="compute", agent_call=True)
    await asyncio.sleep(1.0)
    assert len(app.lay.functions) == sent                                  # never sent: its ride's time is up
    assert stewards.rotation_due(app, eid) and eid not in stewards.local(app).rotating   # the next answer tries again


async def test_a_stop_waits_for_a_rotation_still_out_as_for_the_lay_down(monkeypatch, hub, no_login):
    """A rotation whose answer has not come may still be queued at the facility: a queued task makes a replacement
    block (A4), so a stop's drain (lay_down_done) waits for it as for the lay-down."""
    from hpc_bridge.server import _run_shell

    monkeypatch.setattr(stewards, "LAY_DOWN_RETRY_S", 0.05)
    monkeypatch.setattr(stewards, "ROTATE_SEND_S", 0.2)
    app = await _mep(monkeypatch, hub, on=True)
    await _yes(app)
    await _landed(app)
    eid, job = app.state.endpoint_id, str(app.shapes["compute"].block.job)
    stewards.local(app).written[eid] = (time.time() - 21 * HOUR, time.time() + 3600)
    app.lay.lay_pending = True                                             # its answer never comes
    await _run_shell(app, "true", shape="compute", agent_call=True)
    for _ in range(100):
        if not stewards.lay_down_done(app, eid, job):
            break
        await asyncio.sleep(0.05)
    assert not stewards.lay_down_done(app, eid, job)


async def test_flag_off_no_facility_rotation(monkeypatch, hub, no_login):
    from hpc_bridge.server import _run_shell

    app = await _mep(monkeypatch, hub, on=False)
    await _yes(app)
    await _run_shell(app, "true", shape="compute", agent_call=True)
    await asyncio.sleep(0.2)
    assert app.lay.functions == [] and stewards.local(app).written == {}


# ---- the test-only knob ---------------------------------------------------------------------------------------------

def test_the_knob_mints_a_stand_in_and_scales_every_token_clock(monkeypatch):
    monkeypatch.delenv("HPC_BRIDGE_STEWARD_TEST_TOKEN_S", raising=False)
    assert stewards._stand_in() is None and stewards._scale() == 1.0
    assert stewards._cover(72 * HOUR, rotates=True) == stewards.ROTATE_LEFT_S + 3600.0
    monkeypatch.setenv("HPC_BRIDGE_STEWARD_TEST_TOKEN_S", "480")
    tok, exp = stewards._stand_in()
    assert tok.startswith("hpcb-test.") and int(tok.split(".")[1]) == int(exp)
    assert exp == pytest.approx(time.time() + 480, abs=5)
    assert stewards._scale() == 480 / stewards.TOKEN_LIFE_S
    assert stewards._cover(72 * HOUR, rotates=True) == pytest.approx((stewards.ROTATE_LEFT_S + 3600.0) * 480 / 172800)


async def test_the_knob_gives_a_token_even_where_no_scope_applies(tmp_path, monkeypatch, no_login):
    monkeypatch.setenv("HPC_BRIDGE_EXCHANGE_URL", "http://127.0.0.1:9/v1")   # an exchange of the user's own, no scope
    monkeypatch.delenv("HPC_BRIDGE_EXCHANGE_SCOPE", raising=False)
    w = _world(tmp_path, on=True)
    assert await stewards._token(w.app, 60, wait_s=1) == (None, None)       # no knob: none needed, none minted
    monkeypatch.setenv("HPC_BRIDGE_STEWARD_TEST_TOKEN_S", "480")
    tok, why = await stewards._token(w.app, 60, wait_s=1)
    assert why is None and tok.startswith("hpcb-test.")


def test_the_host_floor_knob(monkeypatch):
    kw = {"whole_node": False, "memory_gb": 0.5, "cores": 1, "shape": None}
    monkeypatch.delenv("HPC_BRIDGE_STEWARD_TEST_HOST_GB", raising=False)
    assert stewards.footprint_ok(**kw) is False
    monkeypatch.setenv("HPC_BRIDGE_STEWARD_TEST_HOST_GB", "0")
    assert stewards.footprint_ok(**kw) is True


# ---- part 2, server side: an array's evidence, per task ---------------------------------------------------------------

def _ev(seq: int, kind: str, agent: str, task: str | None, **kw) -> dict:
    return {"v": 1, "kind": kind, "agent": agent, "seq": seq, "t": kw.pop("t", time.time()), "scheduler": "slurm",
            "job": "4242", "task": task, "host": kw.pop("host", "c1"), **kw}


async def test_an_arrays_evidence_is_per_task_each_tasks_newest_steward_its_current_one(ssh):
    got = await stewards.place(ssh.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=False)
    assert got.mailbox
    led, now = _led(ssh), time.time()
    a1, a2, a3 = (str(uuid.uuid4()) for _ in range(3))
    for agent, task in ((a1, "1"), (a2, "2")):
        led.hear("job", "job-0123456789ab", stewards.clean(_ev(1, "started", agent, task)), now)
    led.hear("job", "job-0123456789ab", stewards.clean(_ev(2, "exit", a1, "1", rc=3)), now)
    led.hear("job", "job-0123456789ab", stewards.clean(_ev(1, "started", a3, "2")), now + 1)   # task 2 requeued
    led.read_result("job", "job-0123456789ab", ok=True, now=now + 1)
    rows = {r["agent"]: r for r in led.stewards_of("job", "job-0123456789ab")}
    assert (rows[a1]["native"], rows[a2]["native"]) == ("4242_1", "4242_2")
    evs = stewards.evidence(led, "job", "job-0123456789ab", now + 2, array=True)
    by = {(e.agent, e.task): e for e in evs}
    assert by[(a1, "1")].value == "exited" and not by[(a1, "1")].earlier   # task 1's run: its own current steward
    assert (a2, "2") not in by                                             # task 2's earlier run said no end
    assert by[(a3, "2")].value == "reported"
    flat = stewards.evidence(led, "job", "job-0123456789ab", now + 2)
    assert {e.agent for e in flat if not e.earlier} == {a3}                 # (a non-array record: one current run)
    said = stewards.words(evs, sched="running")
    assert "Its steward of task 1 reported its command exited 3" in said and "Its steward of task 2 last reported" in said
    assert "running" not in said.replace("Its steward of", "")              # no task was asked: never "running"


def test_an_arrays_answer_names_at_most_array_said_tasks_failures_first(tmp_path):
    led = Ledger.open(tmp_path / "l.db")
    led.add_steward_box("job", "job-0123456789ab", mailbox=MAILBOX, why_none=None, exchange="x", now=time.time())
    now = time.time()
    for i in range(1, 9):
        agent = str(uuid.uuid4())
        led.hear("job", "job-0123456789ab", stewards.clean(_ev(1, "started", agent, str(i))), now)
        led.hear("job", "job-0123456789ab", stewards.clean(_ev(2, "exit", agent, str(i), rc=1 if i == 7 else 0)),
                 now + i)
    led.read_result("job", "job-0123456789ab", ok=True, now=now + 10)
    said = stewards.words(stewards.evidence(led, "job", "job-0123456789ab", now + 11, array=True), sched="ended")
    assert said.count("Its steward of task") == stewards.ARRAY_SAID
    assert said.index("of task 7 ") < said.index("exited 0")                 # the failure first
    assert said.endswith(f"Stewards of 3 more tasks of this array were heard; at most {stewards.ARRAY_SAID} are named "
                         "here.")
    assert "the scheduler's accounting follows" not in said                  # never tied to the job's end


def test_a_pbs_array_tasks_native_is_its_own_subjob_id(tmp_path):
    led = Ledger.open(tmp_path / "l.db")
    agent = str(uuid.uuid4())
    led.hear("job", "job-0123456789ab", {**stewards.clean(_ev(1, "started", agent, "3")), "scheduler": "pbs",
                                         "job": "12[].pbsserver"}, time.time())
    assert led.stewards_of("job", "job-0123456789ab")[0]["native"] == "12[3].pbsserver"
    assert stewards._task_of("12[3].pbsserver") == "3" and stewards._task_of("4242_7") == "7"
    assert stewards._task_of("4242") is None


async def test_an_array_jobs_status_asks_no_steward_and_ties_no_task_to_the_jobs_end(ssh):
    got = await stewards.place(ssh.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=False)
    led, agent = _led(ssh), str(uuid.uuid4())
    ssh.exchange.post(got.mailbox, _ev(1, "started", agent, "0", t=ssh.clock.t))
    row = {"id": "job-0123456789ab", "state": "running", "array_spec": "0-3", "sched_state": "RUNNING",
           "exit_code": None, "ended_at": None}
    said = await sched_jobs._steward_words(ssh.app, row)
    assert ssh.exchange.calls == []                                          # no task's steward asked
    assert "Its steward of task 0 last reported" in said, said
    assert _box(ssh, "job-0123456789ab")["read_at"] is not None and led.stewards_of("job", "job-0123456789ab")


# ---- part 2, node side: a job's steward as an agent of its node's shared process -------------------------------------

def _shared(tmp_path: Path, batch: int, **kw) -> counterpart.Steward:
    d = tmp_path / "job"
    d.mkdir(exist_ok=True)
    return counterpart.Steward(mailbox=MAILBOX, record="job-0123456789ab", dir=str(d), walltime_s=600.0, payload=True,
                               env=SLURM_TASK, host="c1", later=lambda s, fn: None, batch=batch,
                               batch_start=counterpart.proc_start(batch), exclude=kw.pop("exclude", 1), **kw)


def _sleeper() -> subprocess.Popen[bytes]:
    return subprocess.Popen(["sleep", "60"])


def test_a_shared_agent_watches_its_job_script_by_pid_not_its_parent(tmp_path):
    p = _sleeper()
    try:
        st = _shared(tmp_path, p.pid)
        assert st.shared and st.parent == p.pid and st.script_alive() and st.cancel_id == "6000_2"
        assert st.claim_ending("USR2", time.time()) is None                 # its job script lives: no script_exited
        p.kill()
        p.wait()
        assert not st.script_alive() and st.over()
        assert st.claim_ending("USR2", time.time()) == "script_exited"
    finally:
        if p.poll() is None:
            p.kill()


def test_a_shared_agent_reads_job_shs_term_marker_and_writes_done(tmp_path):
    p = _sleeper()
    try:
        st = _shared(tmp_path, p.pid)
        assert st.term_marker() is None
        Path(st.term_path).write_text("1800000000\n")
        assert st.term_marker() == 1800000000.0
        st.mark_done()
        assert st.finished and Path(st.done_path).exists() and st.done_path.endswith("steward.done.2")
    finally:
        p.kill()


def test_what_a_shared_agent_said_is_kept_so_the_next_process_goes_on_as_the_same_agent(tmp_path):
    p = _sleeper()
    try:
        d = tmp_path / "job"
        d.mkdir()
        (d / "exit_code.2").write_text("0\n")                                # an earlier run's, there at its start
        st = _shared(tmp_path, p.pid)
        st.registered("11111111-2222-4333-8444-555555555555")
        st.started()
        st.started_sent = True
        st.keep_state()
        st.heartbeat()
        assert json.loads(Path(st.state_path).read_text())["seq"] == 2
        later = _shared(tmp_path, p.pid)                                      # the node's next process takes it over
        assert later.id == st.id and later.started_sent and later.seq == 2
        assert later.payload_exit() == (False, None)                         # the earlier run's file is still not its
        assert later.heartbeat()["seq"] == 3                                  # its seq goes on, never reused
        own = counterpart.Steward(mailbox=MAILBOX, record="r", dir=str(tmp_path / "own"), walltime_s=60.0,
                                  env=SLURM_TASK, parent=os.getpid())
        assert not own.shared and not Path(own.state_path).exists()           # its own process keeps no state file
    finally:
        p.kill()


def test_a_shared_agents_checkpoint_never_reaches_its_keeper(tmp_path, monkeypatch):
    seen: list[tuple[int, int, tuple[int, ...]]] = []
    monkeypatch.setattr(counterpart, "payload_targets", lambda parent, signum, me, tree, *a, skip=(): seen.append(
                        (parent, me, skip)) or [])
    p = _sleeper()
    try:
        st = _shared(tmp_path, p.pid, exclude=4242)
        st.act("checkpoint", {"sig": "USR1"})
        assert seen == [(p.pid, 4242, ())]                                   # the payload under its job script, never
    finally:                                                                 # its keeper (whose tree holds the process)
        p.kill()                                                             # (no sampler launcher here: none skipped)


def test_the_spool_requests_and_one_node_process_at_a_time(tmp_path, monkeypatch):
    spool = counterpart.node_spool("c1", home=str(tmp_path))
    assert spool and (Path(spool) / "agents").is_dir()
    assert counterpart.node_spool("bad host/name", home=str(tmp_path)) is None
    kw = {"mailbox": MAILBOX, "record": "job-0123456789ab", "dir": "/j", "walltime_s": 60.0, "payload": True,
          "t0": None, "hb_s": 30.0, "batch": os.getpid()}
    req = counterpart.make_request(kw, {**SLURM_TASK, "HOME": "/h", "SECRET": "x"}, keeper=os.getppid())
    assert req["key"] == "6000_2" and req["env"] == SLURM_TASK and req["keeper"] == os.getppid()
    assert counterpart.make_request(kw, {}, keeper=1) is None                 # no job: nothing to witness
    counterpart.write_request(spool, req)
    assert counterpart.read_requests(spool) == [req]
    st = counterpart.steward_of(req, host="c1")
    assert st.shared and st.cancel_id == "6000_2" and st.task == "2" and st.exclude == os.getppid()
    start = req["batch_start"]
    counterpart.drop_request(spool, "6000_2", 1, start)                        # another run's: kept
    assert counterpart.read_requests(spool) == [req]
    counterpart.drop_request(spool, "6000_2", os.getpid(), "an-earlier-start")  # review round 2, #3: a requeued run's,
    assert counterpart.read_requests(spool) == [req]                            # under the old pid: kept
    counterpart.drop_request(spool, "6000_2", os.getpid(), start)
    assert counterpart.read_requests(spool) == []
    assert not counterpart.host_alive(spool)
    fd = counterpart.take_host(spool)
    assert fd is not None and counterpart.host_alive(spool)
    code = ("import sys; sys.path.insert(0, sys.argv[2]); from hpc_bridge import counterpart; "
            "print(counterpart.take_host(sys.argv[1]) is None)")
    other = subprocess.run([sys.executable, "-c", code, spool, str(Path(counterpart.__file__).parents[1])],
                           capture_output=True, text=True, timeout=30)
    assert other.stdout.strip() == "True", other.stderr                       # one node process at a time
    os.close(fd)


def test_the_node_spool_is_named_by_the_host_name_bash_sees():
    """job.sh's keeper reads `nodes/$HOSTNAME/host.pid`; bash's HOSTNAME is gethostname(), as Python's."""
    out = subprocess.run(["bash", "-c", "echo $HOSTNAME"], capture_output=True, text=True).stdout.strip()
    assert out == socket.gethostname()


# ---- part 3: run again after a 403, as the same agent ------------------------------------------------------------------

async def test_an_agent_refused_waits_for_a_newer_usable_credential_never_the_refused_or_a_loose_one(tmp_path):
    home = tmp_path / "cp"
    home.mkdir()
    path = home / "credential"

    def write(tok: str, mode: int = 0o600, exp: float | None = None) -> None:
        if path.exists():
            path.unlink()
        fd = os.open(path, os.O_WRONLY | os.O_CREAT, 0o600)
        os.write(fd, (tok + "\n").encode())
        os.close(fd)
        path.chmod(mode)
        if exp is not None:
            Path(str(path) + ".exp").write_text(repr(exp))

    write("tok-A")
    headers: dict[str, str] = {}
    watch = counterpart.CredentialWatch(str(path), headers)
    p = _sleeper()
    try:
        st = _shared(tmp_path, p.pid)
        steps: list[str] = []

        async def sleep(_s: float) -> None:
            steps.append("look")
            if len(steps) == 1:
                write("tok-loose", 0o644)                                    # rewritten loose: refused, never sent
            elif len(steps) == 2:
                write("tok-B", exp=time.time() - 10)                         # past its stated expiry: not usable
            elif len(steps) == 3:
                write("tok-C", exp=time.time() + 3600)

        ok = await counterpart.wait_newer_credential(watch, st, "Bearer tok-A", need_exp=False, sleep=sleep)
        assert ok and headers["Authorization"] == "Bearer tok-C" and len(steps) == 3
        p.kill()
        p.wait()                                                             # its job script ended: nothing to say
        assert not await counterpart.wait_newer_credential(watch, st, "Bearer tok-C", need_exp=False, sleep=sleep)
    finally:
        if p.poll() is None:
            p.kill()


@pytest.mark.parametrize("registered", [True, False])
async def test_a_steward_waiting_for_a_credential_still_tells_its_job_s_samplers_that_it_is_there(tmp_path, registered):
    """They end once `steward.state` has not changed for LEAD_SILENT_S: a refusal of that long (a laptop asleep past
    its credential's life) ended every one of them, though their job, and its steward, went on. A steward refused as it
    registers has no id yet: its samplers wait for that, and none is taken from its state."""
    path = tmp_path / "credential"
    watch = counterpart.CredentialWatch(str(path), {})
    p = _sleeper()
    try:
        st = _shared(tmp_path, p.pid)
        st.hb_s = 0.0                                                         # each look, in place of every 30 s
        if registered:
            st.registered(str(uuid.uuid4()))
        now = [0.0]
        end = counterpart.JobEnd(st.dir, st.task or "", t0=None, walltime_s=1e6, mono=lambda: now[0])
        looks: list[str | None] = []

        async def sleep(_s: float) -> None:
            now[0] += counterpart.LEAD_SILENT_S - 1.0
            looks.append(end.why())
            if len(looks) == 4:
                path.touch(0o600)
                path.write_text("tok-new\n")

        assert await counterpart.wait_newer_credential(watch, st, None, need_exp=False, sleep=sleep)
        assert looks == [None] * 4
        assert end.why() is None and end.lead == (st.id or None)
        Path(st._exit_path).write_text("0\n")                                 # its payload ends, and its process with it:
        after = _shared(tmp_path, p.pid)                                      # the next one has its id, if it had any,
        assert after.id == st.id and after.payload_exit()[0]                  # and knows that exit for its own
        os.unlink(st._exit_path)
        now[0] += counterpart.LEAD_SILENT_S                                   # one that is silent is gone, as before
        assert "said nothing" in str(end.why())
    finally:
        p.kill()
        p.wait()


def test_refused_is_the_exchanges_403_or_401_and_nothing_else():
    def answered(status: int) -> counterpart.ClientResponseError:
        return counterpart.ClientResponseError(status, "/mailbox/listen")

    assert counterpart.refused(answered(403)) and counterpart.refused(answered(401))
    assert not any(counterpart.refused(answered(s)) for s in (400, 404, 407, 419, 502))
    assert not counterpart.refused(counterpart.ProxyError(403)) and not counterpart.refused(TimeoutError())
    assert not counterpart.refused(None)


def test_attach_needs_the_job_scripts_pid():
    base = ["--mailbox", MAILBOX, "--record", "job-0123456789ab", "--walltime-s", "60", "--dir", "/j"]
    with pytest.raises(SystemExit):
        counterpart.parse_steward_args([*base, "--attach"])
    got = counterpart.parse_steward_args([*base, "--attach", "--batch", "4242", "--host-ok"])
    assert (got["attach"], got["batch"], got["host_ok"]) == (True, 4242, True)


# ---- review round 1 ------------------------------------------------------------------------------------------------

def _keeper(tmp_path: Path, monkeypatch, *, stub: str, hostname: str | None, run_s: float = 7,
            live_host: bool = True, max_s: int | None = None) -> list[tuple[float, int]]:
    """job.sh's own steward lines (host_ok) around a `run_s` payload, the node program a stub that notes each start
    (`stub`: its body after the note), a node process already named in nodes/<uname -n>/host.pid when `live_host`.
    `hostname`: an inherited HOSTNAME (sbatch's --export=ALL carries the login node's). STEWARD_KEEP_S is 1 s, and
    STEWARD_KEEP_MAX_S `max_s` when given. Returns each attach's (time from the script's start, its keeper's pid)."""
    monkeypatch.setattr(sched_jobs, "STEWARD_KEEP_S", 1)
    if max_s is not None:
        monkeypatch.setattr(sched_jobs, "STEWARD_KEEP_MAX_S", max_s)
    t0, start, wait = sched_jobs.steward_lines("job-0123456789ab", MAILBOX, 3600, host_ok=True, proxy=None)
    nh = tmp_path / "home" / ".hpc-bridge" / "counterpart"
    count = tmp_path / "attaches"
    now = f"{sys.executable} -c 'import time; print(time.time())'"
    node_home.program(nh / node_install.NODE_PYTHON, f'#!/bin/sh\necho "$({now}) $PPID" >> {count}\n{stub}\n')
    (nh / "counterpart.py").write_text("")
    (nh / "counterpart.json").write_text("{}")
    live = subprocess.Popen(["sleep", "60"])
    try:
        if live_host:
            spool = nh / "nodes" / os.uname().nodename
            spool.mkdir(parents=True)
            (spool / "host.pid").write_text(f"{live.pid} 0\n")
        job = tmp_path / "job"
        job.mkdir()
        (tmp_path / "job.sh").write_text("\n".join(["#!/bin/bash", t0, f"__hpcb_dir={job}", "__hpcb_task=",
                                                    *start[1:], f"sleep {run_s}", "__hpcb_rc=0", *wait[1:],
                                                    'exit "$__hpcb_rc"']) + "\n")
        env = {k: v for k, v in os.environ.items() if k != "HOSTNAME"}
        env["HOME"] = str(tmp_path / "home")
        if hostname is not None:
            env["HOSTNAME"] = hostname
        t_start = time.time()
        subprocess.run(["bash", str(tmp_path / "job.sh")], env=env, check=True, timeout=60)
        time.sleep(1.5)
    finally:
        live.kill()
    lines = count.read_text().split("\n") if count.exists() else []
    return [(float(t) - t_start, int(pid)) for t, pid in (ln.split() for ln in lines if ln.strip())]


@pytest.mark.slow
@pytest.mark.parametrize("hostname", [None, "login04.example.org"])
def test_the_keeper_names_its_node_as_the_node_program_does_never_by_an_inherited_hostname(tmp_path, monkeypatch,
                                                                                           hostname):
    """Review round 1, #1: an inherited HOSTNAME (bash keeps it) named another node's spool, so the keeper never found
    the node process and attached every look for the job's life. It reads `$(uname -n)` — node_name()'s."""
    assert len(_keeper(tmp_path, monkeypatch, stub="exit 0", hostname=hostname)) == 1
    assert counterpart.node_name() == os.uname().nodename


@pytest.mark.slow
def test_a_keeper_backs_off_while_its_attaches_leave_no_node_process_it_can_see(tmp_path, monkeypatch):
    """None appears (a lost race every time, a spool it cannot read): its looks double, 1, 2, 4 … s, not every 1 s."""
    n = len(_keeper(tmp_path, monkeypatch, stub="exit 0", hostname=None, live_host=False))
    assert 2 <= n <= 4, n                                                     # every look (1 s) would be ~7


@pytest.mark.slow
@pytest.mark.parametrize("stop", [counterpart.ATTACH_STOP, node_install.NO_PYTHON_EXIT], ids=["attach", "node-python"])
def test_a_launch_that_says_none_can_run_here_ends_the_keepers_looks(tmp_path, monkeypatch, stop):
    """The attach itself (ATTACH_STOP), or `node-python` on a node with no Python for the node program (NO_PYTHON_EXIT:
    no later look would find one but an install's, hours away)."""
    assert counterpart.ATTACH_STOP == sched_jobs.ATTACH_STOP
    assert len(_keeper(tmp_path, monkeypatch, stub=f"exit {stop}", hostname=None, live_host=False)) == 1


def test_a_home_without_flock_is_no_lock_never_another_process_holding_it(tmp_path, monkeypatch):
    """Review round 1, #1: any flock error read as "another took it", so host.pid was never written and every keeper
    looped. ENOLCK/EOPNOTSUPP: NO_LOCK (the attach says so once and stops its keeper: fails safe); EWOULDBLOCK/EAGAIN:
    another node process holds it."""
    import errno
    import fcntl

    spool = counterpart.node_spool("c1", home=str(tmp_path))
    for code, want in ((errno.ENOLCK, counterpart.NO_LOCK), (errno.EOPNOTSUPP, counterpart.NO_LOCK),
                       (errno.ENOSYS, counterpart.NO_LOCK), (errno.EWOULDBLOCK, None), (errno.EAGAIN, None)):
        def refuse(_fd, _op, code=code):
            raise OSError(code, os.strerror(code))

        monkeypatch.setattr(fcntl, "flock", refuse)
        assert counterpart.take_host(spool) == want, code
        assert not (Path(spool) / "host.pid").exists()


def test_an_attach_imports_no_academy_before_it_carries_the_node_process(tmp_path):
    """Review round 1, #1: an attach that hands its request to a live node process reads nothing heavy — with Academy
    unimportable it still writes its request and exits 0."""
    home = tmp_path / "home"
    d = home / ".hpc-bridge" / "counterpart"
    d.mkdir(parents=True)
    cp = d / "counterpart.py"
    cp.write_text(Path(counterpart.__file__).read_text())
    live = subprocess.Popen(["sleep", "60"])
    batch = subprocess.Popen(["sleep", "60"])
    try:
        spool = d / "nodes" / os.uname().nodename
        spool.mkdir(parents=True)
        (spool / "host.pid").write_text(f"{live.pid} {counterpart.proc_start(live.pid) or ''}\n")
        code = ("import runpy, sys; sys.modules['academy'] = None; sys.argv = sys.argv[1:]; "
                "runpy.run_path(sys.argv[0], run_name='__main__')")
        argv = [sys.executable, "-I", "-c", code, str(cp), "--role", "steward", "--attach", "--mailbox", MAILBOX,
                "--record", "job-0123456789ab", "--payload", "--walltime-s", "600", "--dir", str(tmp_path),
                "--batch", str(batch.pid), "--host-ok"]
        env = {"HOME": str(home), "PATH": os.environ.get("PATH", "/usr/bin:/bin"), **SLURM_TASK}
        p = subprocess.run(argv, env=env, capture_output=True, text=True, timeout=60)
        assert p.returncode == 0, (p.stdout, p.stderr)
        assert "steward stops" not in p.stderr and "Traceback" not in p.stderr, p.stderr
        assert json.loads((spool / "agents" / "6000_2.json").read_text())["batch"] == batch.pid
    finally:
        live.kill()
        batch.kill()


async def test_a_facility_block_outliving_the_token_is_laid_down_by_the_rotations_cover(monkeypatch, hub, no_login):
    """Review round 1, #2: a 50 h facility session block got its mailbox (`_cover`) but its lay-down — the only writer
    of its credential and its job's `laid` marker — still asked walltime + 1 h: token_short, so its steward waited
    forever. The lay-down asks the rotation's cover too."""
    app = await _mep(monkeypatch, hub, on=True)
    await _yes(app)
    await _landed(app)
    stewards.local(app).token = None
    stewards.hand_token(app, TOKEN, time.time() + 48 * HOUR)
    placed = await stewards.prepare(app, "block", walltime_s=50 * HOUR, footprint_ok=True, facility=True)
    assert placed.mailbox is not None
    rt = app.shapes["compute"]
    got = await stewards._lay_down(app, "compute", rt, app.state.endpoint_id, str(rt.block.job), 50 * HOUR)
    assert got == "started", got
    (fn, args) = app.lay.functions[-1]
    assert fn is counterpart.lay_down and args[6] == stewards.LAID          # the marker its steward waits for


async def test_a_rides_deadline_is_counted_from_the_blocks_answer_and_a_cut_refresh_lands_for_the_next(monkeypatch,
                                                                                                    hub):
    """Review round 1, #3: the ride's 10 s were counted after the token's refresh (up to 30 s), so a rotation could
    go ~40 s after the block's answer. Now the deadline is the answer's: a slow refresh past it sends nothing — and that
    refresh, not dropped, lands for the next answer's ride, which sends at once."""
    from hpc_bridge.server import _run_shell

    monkeypatch.setattr(stewards, "LAY_DOWN_RETRY_S", 0.05)
    monkeypatch.setattr(stewards, "ROTATE_RIDE_S", 0.5)
    app = await _mep(monkeypatch, hub, on=True)
    await _yes(app)
    await _landed(app)
    eid = app.state.endpoint_id
    stewards.local(app).written[eid] = (time.time() - 21 * HOUR, time.time() + 3600)    # due
    stewards.local(app).token = None
    stewards.hand_token(app, TOKEN, time.time() + 20 * HOUR)                           # short of 29 h: refreshed
    fresh = "fresh-" + TOKEN

    def slow(app_factory=None):
        time.sleep(1.5)
        return fresh, time.time() + 48 * HOUR

    monkeypatch.setattr(login, "exchange_token", slow)
    sent = len(app.lay.functions)
    await _run_shell(app, "true", shape="compute", agent_call=True)
    await asyncio.sleep(2.5)
    assert len(app.lay.functions) == sent                                    # past its ride: nothing sent
    assert stewards.local(app).token[0] == fresh                             # the refresh landed all the same
    t = time.monotonic()
    await _run_shell(app, "true", shape="compute", agent_call=True)          # the next answer
    while len(app.lay.functions) == sent and time.monotonic() - t < 3:
        await asyncio.sleep(0.05)
    (fn, args), = app.lay.functions[sent:]
    assert fn is counterpart.write_secret and args[1] == fresh and time.monotonic() - t < 1.0


async def test_a_credential_that_lands_as_a_refused_run_ends_is_taken_at_once(tmp_path, monkeypatch):
    """Review round 1, #4: `rejected` was read from the live headers after the Runtime shut down — a rotation the watch
    took in that window was then the one waited past, silent until the next rotation. It is the one the exchange
    refused, as its client noted it."""
    path = tmp_path / "credential"
    fd = os.open(path, os.O_WRONLY | os.O_CREAT, 0o600)
    os.write(fd, b"tok-B\n")
    os.close(fd)
    headers: dict[str, str] = {}
    watch = counterpart.CredentialWatch(str(path), headers)
    headers["Authorization"] = "Bearer tok-A"                                 # the run starts with A
    ex = counterpart.Exchange("https://exchange.test", watch)
    runs: list[str] = []

    async def run_once(factory, st, cls, slot, name):
        runs.append(headers["Authorization"])
        if len(runs) == 1:
            ex.refused = "Bearer tok-A"
            headers["Authorization"] = "Bearer tok-B"                         # the watch took the rotation meanwhile
            return "refused"                                                  # …and the refusal was A's
        st.finished = True
        return "finished"

    monkeypatch.setattr(counterpart, "run_once", run_once)
    p = _sleeper()
    try:
        st = _shared(tmp_path, p.pid)
        how = await asyncio.wait_for(counterpart.serve_steward(ex, st, None, counterpart.Slot(), "n", watch,
                                                               need_exp=False), 5)
    finally:
        p.kill()
    assert how == "finished" and runs == ["Bearer tok-A", "Bearer tok-B"]     # B taken at once, never waited past


async def test_a_terminal_event_claimed_while_refused_waits_for_a_credential_until_its_job_script_ends(tmp_path):
    """Review round 1, #5: the wait gave up as soon as the payload exited or an ending was claimed, so the "send it
    once the agent runs again" branch never ran. It waits while the job script lives (job.sh's own 15 s wait for the
    report bounds it), then gives up."""
    path = tmp_path / "credential"
    headers: dict[str, str] = {}
    watch = counterpart.CredentialWatch(str(path), headers)
    p = _sleeper()
    try:
        st = _shared(tmp_path, p.pid)
        assert st.claim_exit(3) and st.over()                                 # its payload exited: claimed, unsent
        looks: list[int] = []

        async def sleep(_s):
            looks.append(1)
            if len(looks) == 2:
                fd = os.open(path, os.O_WRONLY | os.O_CREAT, 0o600)
                os.write(fd, b"tok-new\n")
                os.close(fd)

        assert await counterpart.wait_newer_credential(watch, st, None, need_exp=False, sleep=sleep)
        assert len(looks) == 2 and headers["Authorization"] == "Bearer tok-new"   # waited on, past the payload's exit
        path.unlink()
        p.kill()
        p.wait()
        assert not await counterpart.wait_newer_credential(watch, st, "Bearer tok-new", need_exp=False, sleep=sleep)
    finally:
        if p.poll() is None:
            p.kill()


# ---- review round 2 ------------------------------------------------------------------------------------------------

def _running(pid: int) -> bool:
    """A process that still runs (a zombie, its exit not yet reaped, does not)."""
    import psutil

    try:
        return psutil.Process(pid).status() != psutil.STATUS_ZOMBIE
    except psutil.Error:
        return False


@pytest.mark.parametrize("code", ["EIO", "ENOSPC", "EDQUOT", "ESTALE"])
def test_a_failed_try_at_the_nodes_lock_is_not_this_time_never_a_home_without_one(tmp_path, monkeypatch, caplog,
                                                                                    code):
    """Review round 2, #1: any os.open error, and every flock errno but the three that mean "another holds it", read
    as NO_LOCK — ATTACH_STOP, the keeper's looks ended for good on a full home or one I/O error, logged as a home that
    takes no lock. Only ENOSYS/EOPNOTSUPP/ENOLCK say that (above); anything else is "not this time" (None: the keeper's
    next look tries again), its errno said in the job's steward log."""
    import errno
    import fcntl

    num = getattr(errno, code)
    spool = counterpart.node_spool("c1", home=str(tmp_path))
    assert spool

    def no_lock(_fd, _op):
        raise OSError(num, os.strerror(num))

    with monkeypatch.context() as m, caplog.at_level("WARNING", logger="hpc_bridge.steward"):
        m.setattr(fcntl, "flock", no_lock)
        assert counterpart.take_host(spool) is None
    assert code in caplog.text and not (Path(spool) / "host.pid").exists()
    caplog.clear()
    real_open = os.open

    def no_file(path, flags, mode=0o777, **kw):
        if str(path).endswith("host.lock"):
            raise OSError(num, os.strerror(num))
        return real_open(path, flags, mode, **kw)

    with monkeypatch.context() as m, caplog.at_level("WARNING", logger="hpc_bridge.steward"):
        m.setattr(os, "open", no_file)
        assert counterpart.take_host(spool) is None
    assert code in caplog.text
    fd = counterpart.take_host(spool)                                         # the next look takes it
    assert fd is not None and fd != counterpart.NO_LOCK and counterpart.host_alive(spool)
    os.close(fd)


def test_a_host_pid_it_cannot_write_lets_the_lock_go_for_the_next_look(tmp_path, caplog):
    if os.geteuid() == 0:
        pytest.skip("root writes into a read-only directory")
    spool = Path(counterpart.node_spool("c1", home=str(tmp_path)) or "")
    (spool / "host.lock").touch(mode=0o600)
    spool.chmod(0o500)
    try:
        with caplog.at_level("WARNING", logger="hpc_bridge.steward"):
            assert counterpart.take_host(str(spool)) is None
    finally:
        spool.chmod(0o700)
    assert "EACCES" in caplog.text
    fd = counterpart.take_host(str(spool))                                    # the lock went with the descriptor
    assert fd is not None and fd != counterpart.NO_LOCK
    os.close(fd)


def test_an_attach_that_fails_this_time_leaves_its_keeper_looking_and_only_a_home_without_flock_stops_it(
        tmp_path, monkeypatch, caplog):
    """Review round 2, #1: a spool that could not be made (a full home) or a lock not taken this time ended the
    keeper's looks for good (ATTACH_STOP), said as a bad node name or a home without flock. Now: exit 0, its errno
    logged, and the keeper looks again; ATTACH_STOP only for a node name no directory may take, or a home with no
    flock at all. (No node process runs here and none is started: nothing but the standard library is imported.)"""
    import errno
    import fcntl

    monkeypatch.setattr(counterpart, "HOME", str(tmp_path / "home"))
    monkeypatch.setattr(counterpart, "node_name", lambda: "c1")
    for k, v in SLURM_TASK.items():
        monkeypatch.setenv(k, v)
    kw = {"mailbox": MAILBOX, "record": "job-0123456789ab", "dir": str(tmp_path), "walltime_s": 60.0,
          "payload": True, "t0": None, "hb_s": 30.0}

    def attach() -> int:
        return counterpart.run_attach(dict(kw), batch=os.getpid(), host_ok=True, early=[])

    real_makedirs = os.makedirs

    def full(path, *a, **k):
        if counterpart.NODES_DIR in str(path):
            raise OSError(errno.ENOSPC, os.strerror(errno.ENOSPC))
        return real_makedirs(path, *a, **k)

    with monkeypatch.context() as m, caplog.at_level("WARNING", logger="hpc_bridge.steward"):
        m.setattr(os, "makedirs", full)
        assert attach() == 0
    assert "ENOSPC" in caplog.text
    for code, want in ((errno.EIO, 0), (errno.ENOSYS, counterpart.ATTACH_STOP)):
        def no_lock(_fd, _op, code=code):
            raise OSError(code, os.strerror(code))

        with monkeypatch.context() as m:
            m.setattr(fcntl, "flock", no_lock)
            assert attach() == want, code
    monkeypatch.setattr(counterpart, "node_name", lambda: "bad host/name")
    assert attach() == counterpart.ATTACH_STOP


@pytest.mark.slow
def test_a_backed_off_keeper_ends_within_one_slice_of_its_job_and_never_waits_past_the_cap(tmp_path, monkeypatch):
    """Review round 2, #2: the keeper looked whether its job script lived only between sleeps, and its back-off went
    one doubling past STEWARD_KEEP_MAX_S (160 s to 320 s with the defaults): TERM ignored, it outlived its job by
    minutes where the scheduler does not track by cgroup. Its wait is slept in STEWARD_KEEP_S slices, each looking that
    the job script lives, and never past the cap — here 1 s slices and a 3 s cap: waits of 1, 2, 3, 3 s."""
    got = _keeper(tmp_path, monkeypatch, stub="exit 0", hostname=None, live_host=False, run_s=10, max_s=3)
    gaps = [b[0] - a[0] for a, b in itertools.pairwise(got)]
    assert len(got) >= 4 and 2.5 < max(gaps) < 3.6, got                       # it reached the cap, never past it
    keeper = got[-1][1]
    for _ in range(3):                                                        # (`_keeper` gave it 1.5 s already)
        if not _running(keeper):
            break
        time.sleep(0.1)
    assert not _running(keeper), "the keeper outlived its job script by more than one slice"


async def test_the_node_process_serves_a_requeued_run_under_the_old_pid_as_a_new_run(tmp_path, monkeypatch):
    """Review round 2, #3: the node process took a request as already served when its job script's pid was the served
    run's — a requeued run on the node given the old pid (a wrap-around, a container's pids) kept the earlier run's
    agent. It compares the pid and its start (`same_run`), and serves the new run in the earlier one's place."""
    import signal
    import types

    spool = counterpart.node_spool("c1", home=str(tmp_path))
    assert spool
    alive: set[tuple[int, str | None]] = set()
    served: list[tuple[str, int | None, str | None]] = []
    tasks: list[asyncio.Task[str]] = []

    class Exited(Exception):
        pass

    def exit_(code: int) -> None:
        raise Exited(code)

    async def serve_steward(_ex, st, _agent, _slot, _name, _watch, *, need_exp):
        served.append((st.cancel_id, st.batch, st.batch_start))
        tasks.append(asyncio.current_task())
        await asyncio.Event().wait()
        return "never"

    monkeypatch.setattr(counterpart, "serve_steward", serve_steward)
    monkeypatch.setattr(counterpart, "connect", lambda cfg, watch: types.SimpleNamespace(beside=lambda: None))
    monkeypatch.setattr(counterpart, "steward_agent", lambda *a: None)
    monkeypatch.setattr(counterpart, "pid_alive", lambda pid, start=None: (pid, start) in alive)
    monkeypatch.setattr(counterpart, "HOST_SCAN_S", 0.02)
    monkeypatch.setattr(counterpart, "SCRIPT_EXITED_S", 0.1)
    monkeypatch.setattr(os, "_exit", exit_)

    def request(env: dict[str, str], batch: int, start: str) -> dict:
        req = counterpart.make_request({"mailbox": MAILBOX, "record": "job-0123456789ab", "dir": str(tmp_path),
                                        "walltime_s": 60.0, "payload": True, "t0": None, "batch": batch}, env,
                                       keeper=1)
        assert req is not None
        req["batch_start"] = start
        counterpart.write_request(spool, req)
        alive.add((batch, start))
        return req

    async def until(cond) -> None:
        for _ in range(250):
            if cond():
                return
            await asyncio.sleep(0.02)
        raise AssertionError(served)

    own = request(SLURM_TASK, 101, "s-own")
    other = request({"SLURM_JOB_ID": "7000"}, 202, "s-earlier")
    watch = types.SimpleNamespace(check=lambda: None, path=str(tmp_path / "credential"))
    host = asyncio.ensure_future(counterpart._host_main({}, watch, spool, str(own["key"]), "c1", [], hosted=False))
    try:
        await until(lambda: len(served) == 2)
        alive.discard((202, "s-earlier"))                                     # the earlier run ended; requeued,
        request({"SLURM_JOB_ID": "7000"}, 202, "s-requeued")                  # it runs again under the old pid
        await until(lambda: len(served) == 3)
        assert served[2] == (other["key"], 202, "s-requeued"), served
        await asyncio.sleep(0)
        assert tasks[1].cancelled()                                           # the earlier run's agent went
        alive.discard((101, "s-own"))                                         # its own job ends: it ends
        with pytest.raises(Exited):
            await asyncio.wait_for(host, 5)
    finally:
        for t in [host, *tasks]:
            t.cancel()
        await asyncio.gather(host, *tasks, return_exceptions=True)
        loop = asyncio.get_running_loop()
        loop.remove_signal_handler(signal.SIGTERM)
        loop.remove_signal_handler(signal.SIGUSR2)


# ---- Linux CI: a steward still connecting dies with its job script -------------------------------------------------

def test_a_steward_whose_agent_is_not_up_ends_at_once_when_its_job_script_is_gone(tmp_path, monkeypatch):
    """Linux CI (test_steward_exchange's PDEATHSIG test, macOS-skipped): step 6 put the job's signals on the event loop
    from its start, so a SIGUSR2 (PR_SET_PDEATHSIG: the job script gone) to a steward still registering only claimed
    the ending and armed SCRIPT_EXITED_S — it outlived its job by 20 s. Its own process with no agent up ends at once,
    as before step 6 (`die_with_parent`); a SIGTERM is only claimed (sent once the agent is up); a shared process's
    agent never ends its process; an agent that is up gets the signal (it reports the ending)."""
    class Exited(Exception):
        pass

    def exit_(code: int) -> None:
        raise Exited(code)

    monkeypatch.setattr(os, "_exit", exit_)
    gone = subprocess.Popen(["true"])
    gone.wait()                                                               # a parent that is no more
    own = counterpart.Steward(mailbox=MAILBOX, record="job-0123456789ab", dir=str(tmp_path), walltime_s=600.0,
                              payload=True, parent=gone.pid)
    with pytest.raises(Exited):
        counterpart._on_signal(own, counterpart.Slot(), "USR2")
    assert own.reason == "script_exited"
    termed = counterpart.Steward(mailbox=MAILBOX, record="job-0123456789ab", dir=str(tmp_path), walltime_s=600.0,
                                 payload=True, parent=gone.pid)
    counterpart._on_signal(termed, counterpart.Slot(), "TERM")                # claimed, and it goes on
    assert termed.reason == "signal"
    shared = _shared(tmp_path, gone.pid)
    counterpart._on_signal(shared, counterpart.Slot(), "USR2")                # the node's process goes on
    assert shared.reason == "script_exited"
    up = counterpart.Slot()
    got: list[str] = []
    up.agent = type("Up", (), {"signalled": lambda self, sig, t: got.append(sig)})()
    counterpart._on_signal(counterpart.Steward(mailbox=MAILBOX, record="job-0123456789ab", dir=str(tmp_path),
                                               walltime_s=600.0, parent=gone.pid), up, "USR2")
    assert got == ["USR2"]


async def test_an_agent_is_in_its_slot_only_once_its_report_loop_runs(tmp_path, monkeypatch):
    """Up = its `report` loop started (where the signal handlers went before step 6): built, or registered and its
    Runtime still starting, it is not in the slot, so a job script gone meanwhile ends the steward at once."""
    async def push(_agent, _mailbox, _ev, timeout=10.0):
        return True

    monkeypatch.setattr(counterpart, "push_event", push)
    st = counterpart.Steward(mailbox=MAILBOX, record="job-0123456789ab", dir=str(tmp_path), walltime_s=600.0,
                             parent=os.getpid())
    st.registered("agent-uuid-1")
    slot = counterpart.Slot()
    agent = counterpart.steward_agent(st, counterpart.CredentialWatch(str(tmp_path / "none"), {}), slot)()
    assert slot.agent is None
    shutdown = asyncio.Event()
    shutdown.set()
    await agent.report(shutdown)
    assert slot.agent is agent
