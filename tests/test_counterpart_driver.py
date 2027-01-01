"""A session's compute block as one node job (`hpc_bridge.counterpart_driver`), through the tools an agent calls.

The world is the swarm's (tests/swarm_world.py), on a fake PBS and a fake Slurm: the login shape is this machine's bash,
the block's frozen script runs under it, and the node program it starts is a real `counterpart.Node`, which runs the
session's commands for real. Only the exchange between them is a stand-in."""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import datetime
import functools
import json
import math
import os
import random
import re
import shlex
import signal
import subprocess
import time
import types
import uuid
from pathlib import Path

import pytest

from hpc_bridge import (
    backends,
    bring_up,
    calls,
    commands,
    config,
    connect,
    core,
    cost,
    counterpart,
    counterpart_block,
    counterpart_driver,
    counterpart_pool,
    earlier,
    governance,
    login,
    login_gate,
    meter,
    node_install,
    node_job,
    pool_backend,
    row_engine,
    sched_channel,
    sched_jobs,
    session_block,
    sizing,
    stewards,
    stopping,
    swarm_sched,
    telemetry,
    warmth,
    work_queue,
)
from hpc_bridge.facility import remote
from hpc_bridge.ledger import HOLDING, JOB_LIVE, Ledger, LedgerBusy, NetworkFilesystemError, Owner, job_hold
from hpc_bridge.ledger_session import ledger_of, owner_of
from hpc_bridge.lifecycle import EndpointState
from hpc_bridge.models import EndpointStatus, PartitionShape, ShellOutcome
from hpc_bridge.turns import NotYet
from tests.fakes import fake_entry
from tests.support import node_block
from tests.support.node_pool import READS, _under, kill
from tests.swarm_world import BASH, EID, HOSTS, FakeClock, new_server, pbs_world, slurm_stub, slurm_world
from tests.test_batch_phase1 import _BashRunner, _canary

pytestmark = [pytest.mark.skipif(BASH is None, reason="needs bash")]

HOUR = 3600.0
WORLDS = {"pbs": pbs_world, "slurm": slurm_world}
# a queue that shares its nodes: a block may be a slice of one
SHARED = PartitionShape(name="shared", kind="fractional", cores=16, memory_gb=64.0, billing={"cpu": 1.0})


# ---- the world -------------------------------------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def quick(monkeypatch, tmp_path):
    node_block.quick(monkeypatch, tmp_path)


@pytest.fixture
def watched(monkeypatch, quick):
    """The blocks that a switch let go of are looked at in the background too, and soon."""
    monkeypatch.setattr(counterpart_driver, "LEAVING_EVERY_S", 0.05)
    monkeypatch.setattr(counterpart_driver, "LEAVING_MAX_S", 0.2)


def _world(kind, tmp_path, **kw):
    w = WORLDS[kind](tmp_path, **kw)
    node_block.own_home()
    w.kind = kind
    w.app.facility.config_template = lambda profile: ("", {
        "partition": "capacity", "walltime": "01:00:00", "nodes_per_block": 1, "max_workers_per_node": 2})
    return w


@pytest.fixture(params=["pbs", "slurm"])
def w(request, tmp_path):
    return _world(request.param, tmp_path)


@pytest.fixture
def pbs(tmp_path):
    return _world("pbs", tmp_path)


def _both_clocks(monkeypatch) -> None:
    """The ledger's clock (`time.time`) goes on with the world's."""
    real, turn, ahead = time.time, FakeClock.advance, [0.0]

    def advance(self, s):
        ahead[0] += float(s)
        return turn(self, s)

    monkeypatch.setattr(time, "time", lambda: real() + ahead[0])
    monkeypatch.setattr(FakeClock, "advance", advance)


def _submits(w) -> list[list[str]]:
    return w.sched.calls("qsub") + w.sched.calls("sbatch")


def _cancels(w) -> list[list[str]]:
    return w.sched.calls("qdel") + w.sched.calls("scancel")


def _row(w) -> dict:
    rows = [j for e in ledger_of(w.app).envelopes() for j in ledger_of(w.app).jobs(envelope_id=e["id"])]
    assert len(rows) == 1, rows
    return rows[0]


# the calls that take a block from the yes to a node that answers (tests/support/node_block.py)
_yes, _up, _ran, _sh = node_block.yes, node_block.up, node_block.ran, node_block.sh


# ---- the whole way ---------------------------------------------------------------------------------------------------

@pytest.mark.slow
async def test_a_block_is_one_job_from_the_yes_to_the_stop(w):
    asked = await bring_up._ensure_endpoint_up(w.app)
    assert asked.status == "needs_confirmation" and not _submits(w)

    st = await _yes(w)
    row = _row(w)
    assert (st.status, st.block_job_id, st.block.nodes, len(_submits(w))) == ("provisioning", row["native_id"], 1, 1)
    assert row["mailbox"] and row["source"] == "pool_block"
    assert w.sched.job(row["native_id"])["name"] == f"hpcb-{row['id']}"

    w.exchange.start(w, hosts=HOSTS[:1], native=row["native_id"])
    st = await bring_up._ensure_endpoint_up(w.app)
    assert (st.status, st.block_job_id) == ("up", row["native_id"])

    out = await _sh(w, "cd /tmp && export FOO=bar && echo to-out && echo to-err >&2")
    assert (out.phase, out.exit_code, out.stdout.strip(), out.stderr_snippet.strip()) == (
        "complete", 0, "to-out", "to-err")
    out = await _sh(w, "pwd -P; echo $FOO")
    assert out.stdout.split() == [str(os.path.realpath("/tmp")), "bar"]

    again = await _yes(w)
    assert (again.status, again.block_job_id, len(_submits(w))) == ("up", row["native_id"], 1)

    await commands._reset_session(w.app, agent_call=True)
    out = await _sh(w, "echo [$FOO]")
    assert out.stdout.strip() == "[]"

    down = await stopping._stop_endpoint(w.app)
    assert (down.status, down.spend_stopped) == ("down", True), down
    released = re.search(r"(?:^|\()released((?: +\d+(?:_\d+)?(?:\.[A-Za-z][\w.-]*)?)+)", down.notice)
    assert released and released[1].split() == [row["native_id"]] and len(_cancels(w)) == 1, down.notice
    assert _row(w)["state"] not in JOB_LIVE and len(_submits(w)) == 1
    assert not w.compute   # nothing was sent to the endpoint's own pilots


# ---- the yes and the one submit ----------------------------------------------------------------------------------

def _kill_logins(monkeypatch, broken):
    """The login shape: a command `broken` says True of runs, or not (it says "unsent"), and its answer is lost."""
    real = sched_channel._login

    async def login_(app, cmd, *a, **kw):
        if (how := broken(cmd)) != "unsent":
            out = await real(app, cmd, *a, **kw)
        if how:
            raise ConnectionError("the login shape did not answer")
        return out

    monkeypatch.setattr(sched_channel, "_login", login_)


def _submitting(cmd) -> bool:
    return "qsub" in cmd or "sbatch" in cmd


async def test_a_refused_submit_gives_the_reservation_back_in_the_scheduler_s_words(w):
    w.sched.knob(refuse=True)
    st = await _yes(w)
    row = _row(w)
    assert (st.status, row["state"], row["committed"] or 0.0, len(_submits(w))) == ("down", "refused", 0.0, 1), st
    said = {"pbs": "Unknown queue", "slurm": "Invalid account"}[w.kind]
    assert said in st.notice and said in row["reason"]
    assert w.exchange.ended and not w.exchange.boxes   # the mailbox no job was given
    st = await bring_up._ensure_endpoint_up(w.app)     # no yes stands
    assert st.status == "needs_confirmation" and len(_submits(w)) == 1, st
    st = await _yes(w)
    assert (st.status, len(_submits(w))) == ("provisioning", 2), st
    assert [j["state"] in JOB_LIVE for j in _rows(w)] == [False, True]


async def test_a_call_whose_block_another_call_saw_refused_says_so(w, monkeypatch):
    """The other call has read the refusal, so this one has no verdict of its own to give: never "being submitted"."""
    w.sched.knob(refuse=True)
    monkeypatch.setattr(bring_up, "_still_watchable", lambda *a: False)
    st = await _yes(w)
    assert "is over: the scheduler refused its job" in st.notice and "being submitted" not in st.notice, st.notice


async def test_a_yes_that_no_ledger_can_count_submits_nothing_and_runs_nothing_on_the_login_node(w, monkeypatch):
    """The state dir can hold no ledger: the question says a yes would start nothing, and a yes given all the same
    starts nothing, not even a check of the endpoint, whose only workers are on its login node."""
    def refuses(*_a, **_kw):
        raise NetworkFilesystemError("the state dir is on a network filesystem")

    monkeypatch.setattr(Ledger, "open", refuses)
    asked = await bring_up._ensure_endpoint_up(w.app)
    assert (asked.status, asked.envelope) == ("needs_confirmation", None), asked
    assert "A yes would start nothing" in asked.notice and "network filesystem" in asked.notice, asked.notice
    st = await _yes(w)
    assert (st.status, st.reason, st.block_state, st.block_job_id) == ("down", "ledger_unreadable", "cold", None), st
    assert "was not submitted" in st.notice and "network filesystem" in st.notice, st.notice
    rt = w.app.shapes.get("compute")
    assert rt is None or (rt.spend_confirmed, rt.runner, rt.block.driver) == (False, None, None)
    out = await _sh(w, "hostname")
    assert (out.phase, out.exit_code, _submits(w), w.compute) == ("needs_confirmation", None, [], []), out


async def test_a_yes_met_by_a_busy_ledger_submits_nothing_and_leaves_the_block_that_is_up(w, monkeypatch):
    """A yes to another size while another process holds the ledger: the block that is up stays the session's."""
    st = await _up(w)

    def busy(*_a, **_kw):
        raise LedgerBusy("another process holds the ledger")

    with monkeypatch.context() as held:
        held.setattr(Ledger, "reserve_job", busy)
        other = await _yes(w, nodes=2)
    assert (other.status, other.reason) == ("refused", "ledger_unreadable"), other
    assert "was not submitted" in other.notice and "another process holds" in other.notice, other.notice
    assert (len(_submits(w)), _cancels(w), w.compute) == (1, [], [])
    now = await bring_up._ensure_endpoint_up(w.app)
    assert (now.status, now.block_job_id) == ("up", st.block_job_id), now


async def test_a_submit_without_a_receipt_is_found_by_its_name(w):
    w.sched.knob(no_receipt=True)
    st = await _yes(w)
    row = _row(w)
    assert (st.status, st.block_job_id, row["state"]) == ("provisioning", row["native_id"], "queued"), st
    assert str(row["native_id"]).split(".")[0] == "1001" and len(_submits(w)) == 1


async def test_a_submit_whose_answer_was_lost_is_never_sent_again(w, monkeypatch):
    """The job is there, and nothing says so yet: a second yes waits for the first, and the job is found by its name
    once the login shape answers."""
    lost = [False]

    def broken(cmd):
        lost[0] = lost[0] or _submitting(cmd)
        return lost[0] and ((_submitting(cmd) and not _submits(w)) or "unsent")

    _kill_logins(monkeypatch, broken)
    st = await _yes(w)
    row = _row(w)
    assert (st.status, row["state"], row["native_id"], len(_submits(w))) == (
        "provisioning", "submit_unknown", None, 1), st
    assert f"hpcb-{row['id']}" in st.notice
    for said in ({"confirm_spend": True}, {}):
        st = await bring_up._ensure_endpoint_up(w.app, **said)
        assert (st.status, len(_submits(w)), _row(w)["state"]) == ("provisioning", 1, "submit_unknown"), st
    monkeypatch.undo()
    st = await bring_up._ensure_endpoint_up(w.app)
    row = _row(w)
    assert (st.status, st.block_job_id, row["state"], len(_submits(w))) == (
        "provisioning", row["native_id"], "queued", 1), st


def _no_job_came(w) -> list[str]:
    """Each submit with no answer whose job the scheduler does not have, settled as a reading settles one that made no
    job and can make none any more: its row `refused`."""
    names, led = {job["name"] for job in w.sched.jobs().values()}, ledger_of(w.app)
    return [r["id"] for r in _rows(w) if r["state"] == "submit_unknown" and f"hpcb-{r['id']}" not in names
            and led.move_job(r["id"], only_from=("submit_unknown",), state="refused",
                             reason="its submit had no answer, and made no job")]


async def test_a_submit_that_made_no_job_stands_until_a_reading_settles_it(pbs):
    """qsub said nothing and made nothing. A stop cancels by the name, and a listing without that name does not say that
    no job can come any more: only a reading that settles the submit does."""
    pbs.sched.knob(lost_submit=True)
    st = await _yes(pbs)
    assert (st.status, _row(pbs)["state"], len(_submits(pbs))) == ("provisioning", "submit_unknown", 1), st
    assert (await _yes(pbs)).status == "provisioning" and len(_submits(pbs)) == 1
    st = await stopping._stop_endpoint(pbs.app)
    row = _row(pbs)
    assert (st.status, bool(st.spend_stopped), row["state"], job_hold(row)) == (
        "draining", False, "submit_unknown", 1.05), st
    assert f"hpcb-{row['id']}" in st.notice and "still lists" not in st.notice, st
    assert _no_job_came(pbs) == [row["id"]]
    st = await stopping._stop_endpoint(pbs.app)
    assert (st.status, st.spend_stopped, job_hold(_row(pbs)), len(_rows(pbs))) == ("down", True, 0.0, 1), st
    st = await _yes(pbs)
    assert (st.status, len(_submits(pbs))) == ("provisioning", 2) and st.block_job_id, st


@pytest.mark.parametrize("call", ["look", "stop"])
async def test_a_block_that_may_have_been_a_job_is_over_at_its_worst_case(pbs, monkeypatch, call):
    """qsub's answer was lost, and PBS lists no ended job here: whether one ran and is gone will never be known. The
    block is over, its mailbox is ended, and the session's spend says what it may have billed, not that nothing was."""
    _both_clocks(monkeypatch)
    date = pbs.stubs / "date"   # the login node's clock is the world's
    date.write_text('#!/bin/sh\n[ "$1" = +%s ] && { echo "${HPCB_TEST_NOW%.*}"; exit 0; }\nexec /bin/date "$@"\n')
    date.chmod(0o755)
    pbs.sched.knob(lost_submit=True)
    await _yes(pbs)
    [box] = pbs.exchange.boxes
    pbs.clock.advance(sched_channel.SUBMIT_SETTLE_S + 10)
    st = await (bring_up._ensure_endpoint_up if call == "look" else stopping._stop_endpoint)(pbs.app)
    row = _row(pbs)
    assert (st.status, len(_submits(pbs))) == ("needs_confirmation" if call == "look" else "down", 1), st
    assert (row["state"], row["native_id"], job_hold(row)) == ("ended", None, 1.05) and governance.maybe_made(row), row
    billed = governance.row_billed(row)
    assert (billed.amount, billed.basis) == (1.05, meter.WORST_CASE)
    assert box in pbs.exchange.ended and not pbs.exchange.boxes
    if call == "look":
        assert f"the previous block is over: {governance.MAYBE_MADE}" in st.notice, st
        assert "its worst case stays counted" in st.notice and "what it wrote" not in st.notice, st


async def test_a_block_whose_submit_made_no_job_is_over_once_a_reading_says_so(pbs):
    """The session still has the block: the next look says that nothing was submitted, and its mailbox is ended."""
    pbs.sched.knob(lost_submit=True)
    await _yes(pbs)
    [box] = pbs.exchange.boxes
    _no_job_came(pbs)
    st = await bring_up._ensure_endpoint_up(pbs.app)
    assert (st.status, st.block_job_id, len(_submits(pbs))) == ("needs_confirmation", None, 1), st
    assert "its job was not submitted" in st.notice and "made no job" in st.notice, st
    assert box in pbs.exchange.ended and not pbs.exchange.boxes
    st = await _yes(pbs)
    assert (st.status, len(_submits(pbs))) == ("provisioning", 2) and st.block_job_id, st


def _busy_ledger(monkeypatch) -> list[int]:
    """How many of the next writes find the ledger held by another process: the first of the list, for a test to set."""
    real, left = Ledger._tx, [0]

    def tx(self, immediate=False):
        if left[0] > 0:
            left[0] -= 1
            raise LedgerBusy("another process holds the ledger")
        return real(self, immediate)

    monkeypatch.setattr(Ledger, "_tx", tx)
    return left


def _busy_at(monkeypatch, k, writes) -> dict[str, int]:
    """While `on`, the ledger is held by another process at the `k`-th write and at the ones after it, `writes` in all.
    `met`: how many writes found it so."""
    real, seen = Ledger._tx, {"on": 0, "n": 0, "met": 0}

    def tx(self, immediate=False):
        seen["n"] += seen["on"]
        if seen["on"] and k <= seen["n"] < k + writes:
            seen["met"] += 1
            raise LedgerBusy("another process holds the ledger")
        return real(self, immediate)

    monkeypatch.setattr(Ledger, "_tx", tx)
    return seen


def _busy_after_the_submit(monkeypatch, writes) -> list[int]:
    """The ledger is busy for the `writes` first writes after the job's submit went."""
    real, left = sched_channel._login, _busy_ledger(monkeypatch)

    async def login_(app, cmd, *a, **kw):
        out = await real(app, cmd, *a, **kw)
        if _submitting(cmd):
            left[0] = writes
        return out

    monkeypatch.setattr(sched_channel, "_login", login_)
    return left


@pytest.mark.parametrize("writes", [1, 2, 3])
async def test_a_submit_that_could_not_be_written_down_is_looked_up(w, monkeypatch, writes):
    """The job is there. Nothing says that it was not submitted, none is submitted beside it, and a stop ends it."""
    left = _busy_after_the_submit(monkeypatch, writes)
    st = await _yes(w)
    row = _row(w)
    assert (st.status, left[0] < writes, len(_submits(w)), row["state"] in JOB_LIVE) == (
        "provisioning", True, 1, True), st
    assert "not submitted" not in st.notice and "Nothing bills" not in st.notice, st
    assert row["mailbox"] in w.exchange.boxes and not w.exchange.ended
    for said in ({"confirm_spend": True}, {}):
        st = await bring_up._ensure_endpoint_up(w.app, **said)
        row = _row(w)
        assert (st.status, st.block_job_id, row["state"], len(_submits(w))) == (
            "provisioning", row["native_id"], "queued", 1) and st.block_job_id, st
    st = await stopping._stop_endpoint(w.app)
    [job] = w.sched.jobs().values()
    assert (st.status, st.spend_stopped, job["state"]) == ("down", True, "CANCELLED"), st


async def test_a_job_keeps_its_mailbox_when_the_server_closes_with_its_submit_out(w, monkeypatch):
    """Its node program is given that mailbox, and a later server reaches the block by it."""
    real, went = sched_channel._login, asyncio.Event()

    async def login_(app, cmd, *a, **kw):
        out = await real(app, cmd, *a, **kw)
        if _submitting(cmd):
            went.set()
            await asyncio.Event().wait()   # its answer never comes
        return out

    with monkeypatch.context() as m:
        m.setattr(sched_channel, "_login", login_)
        first = asyncio.create_task(_yes(w))
        await went.wait()
        task = w.app.shapes["compute"].block.driver._task
        task.cancel()
        first.cancel()
        await asyncio.gather(task, first, return_exceptions=True)
    row = _row(w)
    assert (row["state"], row["native_id"], len(_submits(w))) == ("reserved", None, 1), row
    assert row["mailbox"] in w.exchange.boxes and not w.exchange.ended


async def test_the_hand_cancel_of_a_job_with_no_id_goes_by_its_name(w, monkeypatch):
    """What the user can run where hpc-bridge's own cancel did not go: an id is not there to give."""
    lost = [False]

    def broken(cmd):
        lost[0] = lost[0] or _submitting(cmd)
        return lost[0] and "unsent"

    _kill_logins(monkeypatch, broken)
    await _yes(w)
    st = await stopping._teardown_endpoint(w.app)
    name = f"hpcb-{_row(w)['id']}"
    by_hand = {"slurm": (f"`squeue --name={name}`", f"`scancel --name={name}`"),
               "pbs": (f"`qstat $(qselect -N {name})`", f"`qdel $(qselect -N {name})`")}[w.kind]
    assert st.status == "draining" and all(cmd in st.notice for cmd in by_hand), st


async def test_a_stop_with_the_login_endpoint_offline_leaves_the_cancel_to_the_user(w, monkeypatch):
    """The cancel goes through the login endpoint: with its manager gone the job runs on, and another stop sends
    nothing either."""
    await _yes(w)
    w.app.facility.manager_up = False
    _kill_logins(monkeypatch, lambda cmd: "unsent")
    st = await stopping._stop_endpoint(w.app)
    cancel = {"slurm": "scancel", "pbs": "qdel"}[w.kind]
    assert (st.status, bool(st.spend_stopped), _row(w)["state"] in JOB_LIVE) == ("draining", False, True), st
    assert f"`{cancel} {_row(w)['native_id']}`" in st.notice, st
    assert "OFFLINE" in st.notice and "Call stop_endpoint again in a few" not in st.notice, st


@pytest.mark.slow
async def test_a_cancelled_call_and_two_at_once_make_one_job(w, monkeypatch):
    real, gate, there = node_job.submit, asyncio.Event(), asyncio.Event()

    async def slow(app, job):
        there.set()
        await gate.wait()
        return await real(app, job)

    monkeypatch.setattr(node_job, "submit", slow)
    first = asyncio.create_task(_yes(w))
    await there.wait()
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    both = [asyncio.create_task(_yes(w)), asyncio.create_task(bring_up._ensure_endpoint_up(w.app))]
    await asyncio.sleep(0.1)
    gate.set()
    got = await asyncio.gather(*both)
    native = _row(w)["native_id"]
    assert [(st.status, st.block_job_id) for st in got] == [("provisioning", native)] * 2, got
    assert len(_submits(w)) == 1


@pytest.mark.slow
async def test_what_a_block_is_billed_is_the_scheduler_s_figure(w):
    await _up(w)
    native, row = _row(w)["native_id"], _row(w)
    w.clock.advance(900.0)
    w.sched.set(native, elapsed=900, billing=1)
    await stopping._stop_endpoint(w.app)
    row = _row(w)
    assert (row["state"], row["charged"], row["committed"]) == ("cancelled", 0.25, 0.0), row
    assert row["meter_source"] in ("sacct", "qstat") and row["worst_case"] == 1.05
    said = await core._status(w.app, row["envelope_id"])
    assert (said.phase, said.envelope.spent, said.envelope.committed) == ("closed", 0.25, 0.0), said
    assert (await bring_up._ensure_endpoint_up(w.app)).session_spend == 0.25


@pytest.mark.slow
async def test_a_figure_the_accounting_gives_late_is_read_by_a_status_of_the_budget(tmp_path):
    w = _world("slurm", tmp_path)
    await _up(w)
    w.clock.advance(900.0)
    w.sched.knob(sacct_down=True)
    await stopping._stop_endpoint(w.app)
    row = _row(w)
    assert row["state"] not in JOB_LIVE and (row["charged"] or row["committed"]) >= row["worst_case"], row
    w.sched.knob(sacct_down=False)
    _ran(w, row["native_id"], 900)
    said = await core._status(w.app, row["envelope_id"])
    assert (said.envelope.spent, _row(w)["charged"], _row(w)["meter_source"]) == (0.25, 0.25, "sacct"), said


async def _walltime_ran_out(w, monkeypatch) -> str:
    """The block's job was read running a minute after its start, its node still starting, and then nobody asked until
    long after its walltime. Its job: it billed 0.5."""
    monkeypatch.setattr(governance, "READ_S", 0.5)
    native = (await _yes(w, walltime="00:30:00")).block_job_id
    w.clock.advance(60)
    _ran(w, native, 60)
    st = await bring_up._ensure_endpoint_up(w.app)
    assert (st.status, st.session_spend_basis) == ("provisioning", "scheduler") and st.session_spend < 0.02, st
    w.clock.advance(13 * HOUR)
    w.sched.set(native, state="TIMEOUT", elapsed=1800, end_time=w.sched.job(native)["start_time"] + 1800)
    return native


@pytest.mark.slow
@pytest.mark.parametrize("first", ["stop", "ask"])
@pytest.mark.parametrize("says", ["its figure", "nothing"])
async def test_a_block_that_ran_out_unwatched_is_billed_for_its_walltime(w, monkeypatch, says, first):
    """Not for the minute it had run when it was last read, whether the accounting still knows it or not."""
    _both_clocks(monkeypatch)
    native = await _walltime_ran_out(w, monkeypatch)
    if says == "nothing":
        w.sched.knob(**({"no_history": True} if w.kind == "pbs" else {"sacct_down": True}))
    if first == "ask":
        await bring_up._ensure_endpoint_up(w.app)
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, st.spend_stopped) == ("down", True) and (first == "ask" or native in st.notice), st
    said = (pytest.approx(0.5, abs=0.02), "scheduler" if says == "its figure" else "clock")
    assert (st.session_spend, st.session_spend_basis) == said, st
    assert ("was not read yet" in st.notice) == (says == "nothing"), st.notice
    assert ("keeps no job history" in st.notice) == (says == "nothing" and w.kind == "pbs"), st.notice
    got = await core._status(w.app)
    assert (got.session_spend, got.session_spend_basis) == said, got


@pytest.mark.slow
async def test_the_stop_of_any_client_reads_what_a_block_that_ran_out_billed(pbs, monkeypatch):
    """Its walltime bound alone had ended it, for the client that said yes to it: another client's stop closes its
    budget, so that stop reads the bill first."""
    _both_clocks(monkeypatch)
    await _walltime_ran_out(pbs, monkeypatch)
    ledger_of(pbs.app).update_job(_row(pbs)["id"], state="ended", sched_state="ENDED", meter_source=governance.RAN_OUT)
    other = pbs.app.for_client(core.Core(pbs.app).new_client())
    st = await stopping._stop_endpoint(other)
    assert (st.status, "was not read yet" in st.notice) == ("down", False), st
    assert _row(pbs)["meter_source"] != governance.RAN_OUT, _row(pbs)
    got = await core._status(pbs.app)
    assert (got.session_spend, got.session_spend_basis) == (pytest.approx(0.5, abs=0.02), "scheduler"), got


@pytest.mark.slow
async def test_the_spend_of_a_block_that_a_stop_ended_does_not_go_on(w, monkeypatch):
    """The accounting has not said what it billed: its clock ends with it."""
    _both_clocks(monkeypatch)
    real, began = time.monotonic, w.clock.t
    monkeypatch.setattr(time, "monotonic", lambda: real() + w.clock.t - began)
    monkeypatch.setattr(governance, "READ_S", 0.5)
    await _up(w)
    w.clock.advance(600)
    w.sched.knob(**({"no_history": True} if w.kind == "pbs" else {"sacct_down": True}))
    st = await stopping._stop_endpoint(w.app)
    assert st.status == "down" and st.session_spend == pytest.approx(600 / HOUR, abs=0.02), st
    for _ in range(2):
        w.clock.advance(900)
        assert (await core._status(w.app)).session_spend == pytest.approx(st.session_spend, abs=0.005)


@pytest.mark.parametrize("stopped", [True, False])
async def test_a_stopped_block_whose_script_ended_on_the_term_is_not_a_failure(pbs, stopped):
    """PBS Pro's Exit_status of it is the script's own 143, not a qdel's 271 (Crux, live 2026-12-25)."""
    pbs.sched.knob(qdel_exit=143)
    await _up(pbs)
    pbs.sched.set(_row(pbs)["native_id"], start_time=pbs.clock.t)
    pbs.clock.advance(60)
    if stopped:
        assert (await stopping._stop_endpoint(pbs.app)).status == "down"
    else:   # somebody else's qdel, or its own end: not known to be ours
        pbs.sched.set(_row(pbs)["native_id"], state="CANCELLED", end_time=pbs.clock.t, qdel_exit=143)
    await governance.tick(pbs.app)
    row = _row(pbs)
    assert (row["state"], row["sched_state"], row["exit_code"]) == (
        ("cancelled", "CANCELLED", 143) if stopped else ("failed", "FAILED", 143)), row


async def test_the_answer_after_a_submit_does_not_wait_out_a_silent_accounting(w, monkeypatch):
    """The login node answers all but the accounting's read: the job is said as submitted, and a later reading has more."""
    monkeypatch.setattr(governance, "READ_SOON_S", 0.2)
    with monkeypatch.context() as m:
        reads = node_block.accounting_hangs(m, w)
        st = await asyncio.wait_for(bring_up._ensure_endpoint_up(w.app, confirm_spend=True), 20)
        assert reads and (st.status, st.block_job_id) == ("provisioning", _row(w)["native_id"]), st
    w.sched.set(st.block_job_id, reason="Priority")
    assert "Priority" in (await bring_up._ensure_endpoint_up(w.app)).notice and len(_submits(w)) == 1


async def test_a_status_whose_reading_gets_no_answer_says_what_the_ledger_holds(w, monkeypatch):
    await node_block.yes(w)
    env = _row(w)["envelope_id"]
    before = await core._status(w.app, env)
    reads = node_block.accounting_hangs(monkeypatch, w)
    monkeypatch.setattr(governance, "READ_S", 0.2)
    said = await asyncio.wait_for(core._status(w.app, env), 20)
    assert reads and (said.phase, said.envelope.committed) == ("open", before.envelope.committed), said
    assert "Not read just now" in said.notice, said


# ---- before anything is asked for --------------------------------------------------------------------------------

async def test_without_a_consent_to_the_exchange_no_block_is_offered(w, monkeypatch):
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: None)
    for said in ({}, {"confirm_spend": True}):
        st = await bring_up._ensure_endpoint_up(w.app, **said)
        assert st.status not in ("up", "provisioning", "needs_confirmation"), st
        assert login_gate.SIGN_IN in st.notice and "nothing bills" in st.notice, st
    assert not _submits(w) and not ledger_of(w.app).envelopes()


async def test_where_the_nodes_cannot_reach_the_exchange_no_block_is_offered(w):
    """The registry says so (`node_exchange: none`): a block there would bill until it was given up and never answer."""
    w.app.facility.node_exchange = "none"
    for said in ({}, {"confirm_spend": True}):
        st = await bring_up._ensure_endpoint_up(w.app, **said)
        assert (st.status, "submit_job" in st.notice, "nothing bills" in st.notice) == ("down", True, True), st
        assert "authenticate(" not in st.notice, st   # no consent would help
    assert not _submits(w) and not ledger_of(w.app).envelopes()


async def test_an_install_that_is_still_running_loses_nothing(w, monkeypatch):
    real, ready = stewards.make_ready, [False]

    async def make_ready(app, *, walltime_s):
        if not ready[0]:
            return stewards.Ready("installing", why="uv is fetching Python")
        return await real(app, walltime_s=walltime_s)

    monkeypatch.setattr(stewards, "make_ready", make_ready)
    st = await _yes(w)
    row = _row(w)
    assert (st.status, row["state"], len(_submits(w))) == ("provisioning", "reserved", 0), st
    assert "uv is fetching Python" in st.notice
    st = await bring_up._ensure_endpoint_up(w.app)
    assert (st.status, len(_submits(w))) == ("provisioning", 0), st
    ready[0] = True
    st = await bring_up._ensure_endpoint_up(w.app)   # under the yes already given
    assert (st.status, st.block_job_id, _row(w)["id"], len(_submits(w))) == (
        "provisioning", _row(w)["native_id"], row["id"], 1), st


async def test_a_look_at_the_blocks_submits_nothing_though_the_client_that_asked_has_left(w, monkeypatch):
    """The daemon's own look (`Core.look_at_blocks`) finds a submit on its way. That one ends with no job, its install
    still running, while the look waits for its turn at the block."""
    real, there, gate = stewards.make_ready, asyncio.Event(), asyncio.Event()

    async def make_ready(app, *, walltime_s):
        if there.is_set():
            return await real(app, walltime_s=walltime_s)
        there.set()
        await gate.wait()
        return stewards.Ready("installing", why="uv is fetching Python")

    monkeypatch.setattr(stewards, "make_ready", make_ready)
    yes = asyncio.create_task(_yes(w))
    await there.wait()
    yes.cancel()
    await asyncio.wait({yes})
    driver, session = w.app.shapes["compute"].block.driver, core.Core(w.app)
    async with driver._turn:   # (another call of the client that leaves)
        session.look_at_blocks()
        look, = w.app.reconciler.running(core._LOOKING)
        await asyncio.sleep(0.05)
        gate.set()
        await asyncio.wait({driver._task})
    await look
    assert not _submits(w) and not driver.asked and _row(w)["state"] == "reserved"
    await driver.advance()   # a client's own call goes on with it
    assert len(_submits(w)) == 1 and driver.asked


async def test_a_stop_before_the_submit_bills_nothing(pbs, monkeypatch):
    async def make_ready(app, *, walltime_s):
        return stewards.Ready("installing", why="uv is fetching Python")

    monkeypatch.setattr(stewards, "make_ready", make_ready)
    await _yes(pbs)
    st = await stopping._stop_endpoint(pbs.app)
    row = _row(pbs)
    assert (st.status, row["state"], row["committed"] or 0.0) == ("down", "refused", 0.0), (st, row)
    assert not _submits(pbs) and not _cancels(pbs)


def _held_after_the_release(m, w):
    """Another operation has the endpoint once a stop's release is done, for longer than the stop waits."""
    turn = stopping._block_turn

    @contextlib.asynccontextmanager
    async def not_again(app, deadline):
        if _row(w)["state"] not in JOB_LIVE:
            raise NotYet
        async with turn(app, deadline):
            yield

    m.setattr(stopping, "_block_turn", not_again)


@pytest.mark.parametrize("asks", [{}, {"confirm_spend": True}])
@pytest.mark.parametrize("cut", ["its caller went", "the endpoint was held"])
async def test_a_stop_cut_off_before_the_submit_leaves_a_block_that_can_be_asked_for_again(w, monkeypatch, cut, asks):
    """The stop had given the reservation back, and did not get to letting go of the block."""
    real, release, there = stewards.make_ready, counterpart_driver.release, asyncio.Event()

    async def installing(app, *, walltime_s):
        return stewards.Ready("installing", why="uv is fetching Python")

    monkeypatch.setattr(stewards, "make_ready", installing)
    await _yes(w)
    with monkeypatch.context() as m:
        if cut == "its caller went":
            async def held(*a, **kw):
                await release(*a, **kw)
                there.set()
                await asyncio.Event().wait()

            m.setattr(counterpart_driver, "release", held)
            stop = asyncio.create_task(stopping._stop_endpoint(w.app))
            await there.wait()
            stop.cancel()
            await asyncio.wait({stop})
        else:
            _held_after_the_release(m, w)
            st = await stopping._stop_endpoint(w.app)
            assert st.status == "draining", st
    assert _row(w)["state"] == "refused"
    monkeypatch.setattr(stewards, "make_ready", real)
    st = await bring_up._ensure_endpoint_up(w.app, **asks)
    assert (st.status, len(_submits(w))) == ("needs_confirmation", 0), st   # the yes went with the stop, and is told so
    st = await _yes(w)
    assert (st.status, len(_submits(w))) == ("provisioning", 1) and st.block_job_id, st
    assert [j["state"] for j in _rows(w)] == ["refused", "queued"]


async def test_a_stop_cut_off_after_its_cancel_leaves_a_block_that_needs_a_new_yes(w, monkeypatch):
    await _yes(w)
    with monkeypatch.context() as m:
        _held_after_the_release(m, w)
        st = await stopping._stop_endpoint(w.app)
    assert st.status == "draining" and _row(w)["state"] == "cancelled", st
    st = await bring_up._ensure_endpoint_up(w.app)
    assert (st.status, len(_submits(w))) == ("needs_confirmation", 1), st
    st = await _yes(w)
    assert (st.status, len(_submits(w))) == ("provisioning", 2), st


@pytest.mark.slow
@pytest.mark.parametrize("ends", ["stop", "teardown"])
@pytest.mark.parametrize("held", ["the install", "the login channel"])
async def test_nothing_is_submitted_after_an_end_that_came_while_it_was_made_ready(pbs, monkeypatch, ends, held):
    _deletes(pbs)
    there, gate = asyncio.Event(), asyncio.Event()
    where, name = {"the install": (stewards, "make_ready"), "the login channel": (sched_channel, "_login_free")}[held]
    real = getattr(where, name)

    async def waits(*a, **kw):
        if not there.is_set():
            there.set()
            await gate.wait()
        return await real(*a, **kw)

    monkeypatch.setattr(where, name, waits)
    yes = asyncio.create_task(_yes(pbs))
    await there.wait()
    yes.cancel()                                             # the call that asked is gone; its submit is not
    await asyncio.wait({yes})
    end = asyncio.create_task({"stop": stopping._stop_endpoint, "teardown": stopping._teardown_endpoint}[ends](pbs.app))
    await asyncio.sleep(0.1)
    gate.set()
    st = await end
    row = _row(pbs)
    assert (st.status, row["state"], job_hold(row), len(_submits(pbs))) == ("down", "refused", 0.0, 0), (st, row)
    assert not pbs.exchange.boxes, "the mailbox no job was given is left open"


@pytest.mark.slow
@pytest.mark.parametrize("ends", ["stop", "teardown"])
@pytest.mark.parametrize("held", ["the install", "the submit"])
async def test_an_end_covers_the_block_that_a_cut_call_had_let_go_of(pbs, monkeypatch, ends, held):
    """The call that changed the terms was cut before it ended the block it left, which was still on its way to its
    job. The end waits for a submit that is out, as it does for the session's own block, and says `down` once its job
    is gone; no job comes after it."""
    _deletes(pbs)
    there, gate = asyncio.Event(), asyncio.Event()
    where, name = {"the install": (stewards, "make_ready"), "the submit": (sched_jobs, "_submit_script")}[held]
    real = getattr(where, name)

    async def waits(*a, **kw):
        if not there.is_set():
            there.set()
            await gate.wait()
        return await real(*a, **kw)

    async def cut(app):
        raise asyncio.CancelledError

    monkeypatch.setattr(where, name, waits)
    yes = asyncio.create_task(_yes(pbs))
    await there.wait()
    yes.cancel()
    await asyncio.wait({yes})
    with monkeypatch.context() as m:
        m.setattr(counterpart_driver, "end_switched", cut)
        with pytest.raises(asyncio.CancelledError):
            await bring_up._ensure_endpoint_up(pbs.app, walltime="00:30:00")
    assert _row(pbs)["state"] == "reserved" and not _submits(pbs)
    end = asyncio.create_task({"stop": stopping._stop_endpoint, "teardown": stopping._teardown_endpoint}[ends](pbs.app))
    await asyncio.sleep(0.5)
    gate.set()
    st = await end
    sent = int(held == "the submit")
    row = _row(pbs)
    # (two cancels: the submit's own, which found the end asked for on its row, and the end's)
    assert (st.status, row["state"] in JOB_LIVE, len(_submits(pbs)), len(_cancels(pbs))) == (
        "down", False, sent, 2 * sent), (st, row)
    assert not [j for j in pbs.sched.jobs().values() if j["state"] in ("PENDING", "RUNNING")], row
    await asyncio.sleep(0.5)
    assert len(_submits(pbs)) == sent and (sent or not pbs.exchange.boxes), row


# ---- while it is cold --------------------------------------------------------------------------------------------

@pytest.mark.slow
async def test_a_queued_block_says_its_job_its_state_and_why_from_the_first_answer_on(w):
    first = await _yes(w)
    native = _row(w)["native_id"]
    reason = {"slurm": "Priority", "pbs": "Not Running: Insufficient amount of resource"}[w.kind]
    if w.kind == "pbs":
        w.sched.set(native, reason=reason)
    for st in (first if w.kind == "slurm" else await bring_up._ensure_endpoint_up(w.app),
               await bring_up._ensure_endpoint_up(w.app)):
        assert (st.status, st.block_state, st.block_job_id) == ("provisioning", "provisioning", native), st
        assert native in st.notice and "queued" in st.notice and reason in st.notice, st.notice
        assert st._waits and "ensure_endpoint_up(wait_s=60) waits for it in one call." in st.notice, st.notice


async def test_a_queued_block_whose_scheduler_cannot_be_read_may_have_started(w, monkeypatch):
    native = (await _yes(w)).block_job_id
    monkeypatch.setattr(counterpart_driver, "READ_EVERY_S", 0.0)
    assert f"{native} is queued" in (await bring_up._ensure_endpoint_up(w.app)).notice
    down = node_block.login_down(monkeypatch)
    notice = (await bring_up._ensure_endpoint_up(w.app)).notice
    assert f"{native} was queued" in notice and "may have started since" in notice, notice
    down[0] = False
    assert f"{native} is queued" in (await bring_up._ensure_endpoint_up(w.app)).notice


@pytest.mark.slow
async def test_a_wait_ends_when_the_node_says_it_started(w, monkeypatch):
    monkeypatch.setattr(bring_up, "_WAIT_POLL_S", 0.02)
    first = await _yes(w)
    t0 = time.monotonic()
    wait = asyncio.create_task(bring_up._wait_for_block(w.app, "compute", first, started=t0, wait_s=30))
    await asyncio.sleep(0.2)
    assert not wait.done()
    w.exchange.start(w, hosts=HOSTS[:1], native=first.block_job_id)
    st = await wait
    assert (st.status, st.block_job_id, len(_submits(w))) == ("up", first.block_job_id, 1), st
    assert time.monotonic() - t0 < 15


async def test_a_node_that_cannot_run_the_program_is_said_and_its_block_is_over(w, monkeypatch):
    st = await _yes(w)
    job = w.sched.job(st.block_job_id)
    rec = {"refused": "no_python", "host": HOSTS[0], "node": 0, "machine": "riscv64"}
    with open(os.path.join(os.path.dirname(job["script_path"]), f"refused.{HOSTS[0]}.0.json"), "w") as fh:
        json.dump(rec, fh)
    w.sched.set(st.block_job_id, state="FAILED")
    st = await bring_up._ensure_endpoint_up(w.app)
    assert st.status == "needs_confirmation" and node_install.refusal(rec) in st.notice, st
    assert _row(w)["state"] not in JOB_LIVE and len(_submits(w)) == 1
    # the user does what it says: the next block's install looks again, and records the Python now there
    installs = []
    real = swarm_sched.install
    monkeypatch.setattr(swarm_sched, "install", lambda *a, **kw: installs.append(1) or real(*a, **kw))
    await _yes(w)
    assert len(_submits(w)) == 2 and installs == [1]


def _aged(w, native, seconds) -> None:
    """`seconds` pass on the facility, and the job runs on."""
    w.clock.advance(seconds)
    w.sched.set(native, elapsed=seconds)


async def _unheard(w, seconds=900):
    """A block that has run for `seconds`, and whose node program is not on the exchange: its job."""
    st = await _yes(w)
    w.exchange.start(w, hosts=HOSTS[:1], native=st.block_job_id, skip=(0,))
    _aged(w, st.block_job_id, seconds)
    return st.block_job_id


def _gives_up(w, native) -> None:
    """The job ends as one whose node program never got onto the exchange does: after the idle window, with a record
    of an id nobody can reach."""
    d = Path(w.sched.job(native)["script_path"]).parent / "counterparts"
    d.mkdir(exist_ok=True)
    (d / "node0.json").write_text(json.dumps({"node": 0, "host": HOSTS[0], "counterpart": str(uuid.uuid4()),
                                              "lead": True, "began": time.time() - 900, "ended": "idle"}))
    w.sched.set(native, state="COMPLETED", end_time=w.clock.t)


@pytest.mark.parametrize("yes", [False, True])
async def test_a_block_that_never_reached_the_exchange_is_said_with_the_next(w, yes):
    """Not that it was idle: the next one would do the same, and bill the same."""
    native = await _unheard(w)
    _gives_up(w, native)
    st = await bring_up._ensure_endpoint_up(w.app, confirm_spend=yes)
    assert counterpart_driver.UNREACHED in st.notice and native in st.notice, st
    assert "node_proxy" in st.notice and "idle-released" not in st.notice, st
    if not yes:
        assert (st.status, len(_submits(w))) == ("needs_confirmation", 1), st


async def test_a_running_block_that_is_not_heard_of_is_said_and_not_waited_for(w):
    native = await _unheard(w)
    st = await bring_up._ensure_endpoint_up(w.app)
    cold = w.app.shapes["compute"].block.driver.cold()
    assert (st.status, st.block_job_id, cold.stuck, st._waits) == ("provisioning", native, True, False), st
    assert counterpart_driver.UNREACHED in st.notice and "stop_endpoint" in st.notice, st
    assert "waits for it in one call" not in st.notice, st.notice
    w.exchange.start(w, hosts=HOSTS[:1], native=native)          # it was only late
    assert (await bring_up._ensure_endpoint_up(w.app)).status == "up"


@pytest.mark.parametrize("why", ["just started", "the exchange is not read", "the directory is not read"])
async def test_a_node_is_not_said_to_be_off_the_exchange_without_a_look(w, monkeypatch, why):
    native = await _unheard(w, seconds=5 if why == "just started" else 900)
    if why == "the exchange is not read":
        w.exchange.read_fails = "no route to the exchange"
    if why == "the directory is not read":
        _kill_logins(monkeypatch, lambda cmd: "HPCB_NODE_BEGIN" in cmd)
    st = await bring_up._ensure_endpoint_up(w.app)
    cold = w.app.shapes["compute"].block.driver.cold()
    assert (st.status, st.block_job_id, cold.stuck) == ("provisioning", native, False), st
    assert counterpart_driver.UNREACHED not in st.notice, st


# ---- its size ----------------------------------------------------------------------------------------------------

async def test_a_block_of_two_nodes_runs_its_commands_on_the_first(w):
    st = await _yes(w, nodes=2)
    w.exchange.start(w, hosts=HOSTS[:2], native=st.block_job_id)
    row = _row(w)
    nodes = sorted(w.exchange.nodes.values(), key=lambda n: n.node)
    # a node program on each, and one shell: the lead's
    assert (st.block.nodes, row["nodes"], [(n.node, n.shell) for n in nodes]) == (2, 2, [(0, True), (1, False)]), st
    assert (await _sh(w, "echo here")).stdout.strip() == "here"
    assert {agent for agent, action, _args in w.exchange.calls if action == "run"} == {nodes[0].id}
    assert row["whole_node"] == (w.kind == "slurm")   # (nothing is known about the PBS queue)


def _shares(kind, tmp_path, queue=SHARED):
    w = _world(kind, tmp_path, partitions=(queue,))
    real = remote.SlurmFacility(remote.MachineProfile(
        name="aurora-small", endpoint_name="hpc-bridge-aurora-small", env_setup="true", interface="ib0",
        partition="shared", account="", worker_init="true", partitions=(queue,), scheduler=kind), cli=None)
    f = w.app.facility
    f.dispatch_uec, f.block_size = real.dispatch_uec, real.block_size
    f.config_template = lambda profile: ("", {
        "partition": "shared", "walltime": "01:00:00", "nodes_per_block": 1, "max_workers_per_node": 2})
    return w


@pytest.mark.parametrize("kind", ["pbs", "slurm"])
async def test_a_slice_of_a_node_is_asked_for_as_one(kind, tmp_path):
    w = _shares(kind, tmp_path)
    st = await _up(w, cores=2)
    row = _row(w)
    script = Path(row["script_path"]).read_text()
    want = {"slurm": "--cpus-per-task=2", "pbs": "ncpus=2"}[kind]
    assert row["whole_node"] == 0 and want in script and "--exclusive" not in script, script[:900]
    assert w.sched.job(st.block_job_id)["state"] == "RUNNING"
    assert (await _sh(w, "echo ok")).stdout.strip() == "ok"


@pytest.mark.parametrize(("size", "default", "asks"), [
    ({"cores": 2}, None, []), ({"cores": 2, "nodes": 2}, None, ["scatter"]), ({"cores": 2}, "free:shared", ["free:shared"]),
    ({"cores": 2, "nodes": 2}, "free:shared", ["scatter:shared"]), ({"whole_node": True, "nodes": 2}, None, ["scatter:excl"])])
async def test_a_slice_of_several_nodes_is_spread_over_them_on_pbs(tmp_path, size, default, asks):
    """Left to itself PBS may put both chunks on one node; and where its default place is exclusive, a slice would hold
    the whole of it."""
    w = _shares("pbs", tmp_path, SHARED.model_copy(update={"place": default}))
    await _yes(w, **size)
    script = Path(_row(w)["script_path"]).read_text()
    assert [ln.split("place=")[1] for ln in script.splitlines() if "place=" in ln] == asks


@pytest.mark.parametrize("nodes", [1, 2])
@pytest.mark.parametrize(("kind", "whole", "asks"), [("pbs", None, []), ("slurm", True, ["#SBATCH --exclusive"])])
async def test_a_job_asks_for_whole_nodes_only_where_its_terms_say_so(kind, tmp_path, whole, asks, nodes):
    """Nothing was asked and nobody knows the queue: on PBS the queue's own placement decides, and the terms say that
    the size is not known; on Slurm the terms say exclusive, the default."""
    w = _shares(kind, tmp_path, SHARED.model_copy(update={"name": "another"}))
    st = await _yes(w, **({"nodes": nodes} if nodes > 1 else {}))
    script = Path(_row(w)["script_path"]).read_text()
    assert (st.block.nodes, st.block.whole_node) == (nodes, whole), st
    assert [ln for ln in script.splitlines() if "place=" in ln or "--exclusive" in ln] == asks
    assert ("--no-whole-node" in script) == (whole is None)


@pytest.mark.parametrize(("size", "known", "asks"), [
    ({"cores": 2}, True, "1:ncpus=2:system=small:mem=8gb:ngpus=2"),
    ({"cores": 2, "nodes": 2}, True, "2:ncpus=2:system=small:mem=8gb:ngpus=2"),
    ({"whole_node": True}, True, "1:ncpus=16:system=small:ngpus=2"),
    ({}, False, "1:ncpus=8:system=small:ngpus=2")])
async def test_a_chunk_on_pbs_asks_what_an_endpoint_s_block_does(tmp_path, size, known, asks):
    """The facility's own chunk options go on it, and where nobody knows the queue's nodes, the config's own CPUs."""
    w = _shares("pbs", tmp_path) if known else _world("pbs", tmp_path, partitions=())
    w.app.facility.config_template = lambda profile: ("", {
        "partition": "shared", "walltime": "01:00:00", "nodes_per_block": 1, "cpus_per_node": 8,
        "select_options": "system=small:ngpus=2"})
    await _yes(w, **size)
    script = Path(_row(w)["script_path"]).read_text()
    assert [ln.split("select=")[1] for ln in script.splitlines() if ln.startswith("#PBS -l select=")] == [asks]


async def test_the_facility_s_block_setup_goes_before_the_job_s_own_lines(w):
    """What the user's own endpoint runs first on a block (a site's module line), for the session's commands here."""
    w.app.facility.block_setup = "module load gcc; export DATA=/proj"
    await _yes(w)
    text = Path(_row(w)["script_path"]).read_text()
    assert "eval 'module load gcc; export DATA=/proj'" in text
    assert text.index("eval 'module load gcc") < text.index("counterpart.py")


# ---- its commands ------------------------------------------------------------------------------------------------

async def test_long_output_comes_back_whole_and_the_streams_apart(w):
    """Past what one answer of the node holds, it is read from the job's directory."""
    await _up(w)
    out = await _sh(w, "seq 1 3000; seq 5001 8000 >&2")
    assert out.phase == "complete" and out.stdout.split() == [str(n) for n in range(1, 3001)], out.stdout[:200]
    assert "7999\n8000" in out.stderr_snippet and "3000" not in out.stderr_snippet


@pytest.mark.slow
async def test_a_command_past_its_ceiling_is_ended(pbs, monkeypatch):
    monkeypatch.setenv("HPC_BRIDGE_MAX_TASK_S", "1")
    await _up(pbs)
    out = await _sh(pbs, "echo before; sleep 30; echo after")
    assert (out.phase, out.exit_code, out.stdout.split()) == ("complete", 124, ["before"]), out


@pytest.mark.slow
async def test_two_sessions_do_not_wait_for_each_other(w, tmp_path):
    """And one session runs one command at a time: its second is refused while the first runs, as on every block."""
    await _up(w)
    go = tmp_path / "go"
    log = tmp_path / "log"
    long = await commands._run_shell(w.app, f"until [ -e {go} ]; do sleep 0.02; done; echo a >> {log}", "s1",
                                     agent_call=True, sync_wait=0.1)
    assert long.phase == "running", long
    after = await commands._run_shell(w.app, f"echo b >> {log}", "s1", agent_call=True, sync_wait=0.1)
    assert after.phase == "failed" and long.task_id in after.notice, after
    other = await _sh(w, "echo other", "s2")
    assert (other.phase, other.stdout.strip()) == ("complete", "other"), other
    go.write_text("")
    assert (await _polled(w, long.task_id)).phase == "complete"
    assert (await _sh(w, f"echo b >> {log}", "s1")).phase == "complete"
    assert log.read_text().split() == ["a", "b"]


@pytest.mark.slow
async def test_a_command_whose_answers_were_lost_runs_once(w, tmp_path):
    await _up(w)
    lead = next(iter(w.exchange.nodes))
    log = tmp_path / "log"
    w.exchange.lose_answer.add(lead)          # the answer to `run`
    out = await _sh(w, f"echo ran >> {log}; echo done")
    assert (out.phase, out.stdout.strip(), log.read_text().split()) == ("complete", "done", ["ran"]), out
    asked = [args for _agent, action, args in w.exchange.calls if action == "run" and args.get("result")]
    assert len(asked) == 2 and asked[0]["request"] == asked[1]["request"], asked


# ---- its end by itself -------------------------------------------------------------------------------------------

@pytest.mark.slow
async def test_a_block_with_nothing_to_do_ends_itself_and_the_next_call_asks_again(w):
    await _up(w)
    await _sh(w, "echo one")
    row = _row(w)
    lead = next(iter(w.exchange.nodes.values()))
    end = time.monotonic() + 30
    while time.monotonic() < end:   # a look that cannot read one of the machine's processes (one just starting, on
        w.clock.advance(warmth._idle_window(w.app) + 60)   # Linux) takes the node for busy, and its idle time runs again
        w.exchange.tick()
        if lead.stopped:
            break
        await asyncio.sleep(0.2)
    assert lead.stopped
    lead._record()   # as the program does once it has stopped for idleness
    assert w.sched.job(row["native_id"])["state"] == "COMPLETED"
    _ran(w, row["native_id"], 360)
    w.app.shapes["compute"].block.driver.woke()   # its last answer is as old as the wait was
    out = await _sh(w, "echo two")
    assert (out.phase, out.block_state) == ("needs_confirmation", "cold") and "idle-released" in out.notice, out
    row = _row(w)
    assert (row["state"], round(row["charged"], 3), len(_submits(w))) == ("done", 0.1, 1), row
    st = await _yes(w)
    assert (st.status, len(_submits(w))) == ("provisioning", 2), st


@pytest.mark.slow
async def test_a_block_at_its_walltime_is_said_so(w):
    await _up(w)
    native = _row(w)["native_id"]
    w.exchange.dead.update(w.exchange.nodes)
    w.clock.advance(HOUR)
    w.sched.set(native, state="TIMEOUT", end_time=w.clock.t)
    _ran(w, native, 3600)
    w.app.shapes["compute"].block.driver.woke()
    st = await bring_up._ensure_endpoint_up(w.app)
    assert st.status == "needs_confirmation" and "walltime" in st.notice and native in st.notice, st
    assert (_row(w)["charged"], len(_submits(w))) == (1.0, 1)


# ---- where the endpoint starts its own blocks --------------------------------------------------------------------------

def _names_none(w) -> None:
    """The endpoint is one the user runs (HPC_BRIDGE_ENDPOINT_ID): its facility names no scheduler."""
    w.app.facility.profile.scheduler = None


async def test_the_block_of_an_endpoint_the_user_runs_is_the_endpoint_s_own(w):
    _names_none(w)
    asked = []
    factory = w.app.runner_factory
    w.app.runner_factory = lambda eid, user_endpoint_config=None, **kw: (
        asked.append((dict(user_endpoint_config or {}), kw)), factory(eid, user_endpoint_config, **kw))[1]
    st = await _yes(w)
    rt = w.app.shapes["compute"]
    assert st.status in ("up", "provisioning") and rt.block.driver is None and rt.runner is w.compute[-1], st
    assert not _submits(w) and not w.exchange.boxes and not w.exchange.calls
    j = _row(w)
    assert j["mailbox"] is None and j["source"] == "pool_block"
    uec, kw = next((u, k) for u, k in asked if u.get("compute"))
    assert not [k for k in uec if "counterpart" in k or "mailbox" in k], uec
    assert set(kw) <= {"timeout", "walltime", "client", "kills_at_ceiling"}, kw


async def test_a_facility_endpoint_s_block_is_its_own(w):
    assert counterpart_driver.serves(w.app)
    w.app.facility.supported_shapes = ("compute",)
    assert not counterpart_driver.serves(w.app)


# ---- two facilities ----------------------------------------------------------------------------------------------------

def _two(tmp_path) -> tuple[types.SimpleNamespace, types.SimpleNamespace]:
    """One session on two facilities, a PBS and a Slurm, each with a login node, a home and a scheduler of its own, on
    the one exchange and clock they share."""
    login.login_identity()   # the login's store is there: two threads that both make it leave the process's umask at 0177
    for name in ("one", "two"):
        (tmp_path / name).mkdir()
    a = _world("pbs", tmp_path / "one")
    b = _world("slurm", tmp_path / "two", exchange=a.exchange, clock=a.clock)
    b.app.state.endpoint_id, b.app.machine = "00000000-0000-4000-8000-0000000000b2", "delta-small"
    session, made = a.app, {v.app.state.endpoint_id: v.app.runner_factory for v in (a, b)}
    session.runner_factory = lambda eid, *args, **kw: made[eid](eid, *args, **kw)
    a.app, b.app = session.on(a.app.here), session.on(session.facility_manager.bind(b.app.here))
    return a, b


@pytest.mark.slow
async def test_two_facilities_each_have_a_block_of_their_own(tmp_path):
    a, b = _two(tmp_path)
    got = await asyncio.gather(*(_yes(v) for v in (a, b)))
    rows = {r["native_id"]: r for r in _rows(a)}
    assert [st.status for st in got] == ["provisioning"] * 2 and len(rows) == 2, got
    for v, st in zip((a, b), got, strict=True):
        assert v.sched.job(st.block_job_id)["name"] == f"hpcb-{rows[st.block_job_id]['id']}"
        assert len(_submits(v)) == 1
        v.exchange.start(v, hosts=HOSTS[:1], native=st.block_job_id)
    for v, st in zip((a, b), got, strict=True):
        up = await bring_up._ensure_endpoint_up(v.app)
        assert (up.status, up.block_job_id) == ("up", st.block_job_id)

    # the same agent session on both: its directory and variables are each block's own
    for v, name in ((a, "one"), (b, "two")):
        await _sh(v, f"cd {shlex.quote(str(v.tmp))} && export WHERE={name}")
    for v, name in ((a, "one"), (b, "two")):
        out = await _sh(v, "pwd -P; echo $WHERE")
        assert out.stdout.split() == [os.path.realpath(v.tmp), name]

    # the first is stopped: its job alone is ended, and the other's runs on
    down = await stopping._stop_endpoint(a.app)
    assert (down.status, down.spend_stopped, len(_cancels(a)), _cancels(b)) == ("down", True, 1, []), down
    assert (await _sh(b, "echo $WHERE")).stdout.strip() == "two"
    states = {r["native_id"]: r["state"] in JOB_LIVE for r in _rows(a)}
    assert states == {got[0].block_job_id: False, got[1].block_job_id: True}
    down = await stopping._stop_endpoint(b.app)
    assert (down.status, down.spend_stopped, len(_cancels(a)), len(_cancels(b))) == ("down", True, 1, 1), down


# ---- a reconnect -----------------------------------------------------------------------------------------------------

async def _reconnect(w) -> str:
    """connect_facility of the same machine again: what it says the scheduler still has from before it."""
    app = w.app
    async with app.lock:
        old = await connect._rebind(app, "aurora-small", fake_entry(id="aurora-small", facility_key="aurora-small"),
                                    app.facility)
        app.state.endpoint_id = EID
    return connect._left_job_note(app, old.endpoint_id, old.ssh_left)


@pytest.mark.slow
@pytest.mark.parametrize("up", [True, False], ids=["up", "queued"])
async def test_a_reconnect_names_the_block_it_leaves_and_a_stop_ends_it(w, up):
    await (_up(w) if up else _yes(w))
    native = _row(w)["native_id"]
    said = await _reconnect(w)
    assert native in said and "stop_endpoint" in said, said
    assert not _cancels(w) and _row(w)["state"] in JOB_LIVE
    st = await bring_up._ensure_endpoint_up(w.app)          # a new block is a new yes
    assert (st.status, len(_submits(w))) == ("needs_confirmation", 1), st
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, st.spend_stopped, len(_cancels(w))) == ("down", True, 1), st
    assert _row(w)["state"] == "cancelled" and w.sched.job(native)["state"] == "CANCELLED"


@pytest.mark.slow
async def test_a_reconnect_before_the_submit_gives_the_reservation_back(pbs, monkeypatch):
    async def make_ready(app, *, walltime_s):
        return stewards.Ready("installing", why="uv is fetching Python")

    monkeypatch.setattr(stewards, "make_ready", make_ready)
    await _yes(pbs)
    said = await _reconnect(pbs)
    row = _row(pbs)
    assert (row["state"], row["committed"] or 0.0, len(_submits(pbs))) == ("refused", 0.0, 0), (row, said)


@pytest.mark.slow
async def test_a_reconnect_after_a_submit_whose_answer_was_lost_says_a_job_may_be_queued(w, monkeypatch):
    lost = [False]

    def broken(cmd):
        lost[0] = lost[0] or _submitting(cmd)
        return lost[0] and ((_submitting(cmd) and not _submits(w)) or "unsent")

    _kill_logins(monkeypatch, broken)
    await _yes(w)
    said = await _reconnect(w)
    row = _row(w)
    assert row["state"] == "submit_unknown" and f"hpcb-{row['id']}" in said and "stop_endpoint" in said, said
    monkeypatch.undo()
    st = await stopping._stop_endpoint(w.app)               # found by its name, and cancelled
    assert (st.status, st.spend_stopped, len(_submits(w))) == ("down", True, 1), st
    assert _row(w)["state"] == "cancelled" and next(iter(w.sched.jobs().values()))["state"] == "CANCELLED"


@pytest.mark.slow
@pytest.mark.parametrize("up", [True, False], ids=["up", "queued"])
async def test_a_yes_after_a_reconnect_takes_the_block_it_left(w, up):
    """Its login node was not up yet at the connect, so nothing had read the scheduler since the block was let go of."""
    await (_up(w) if up else _yes(w))
    native = _row(w)["native_id"]
    await _reconnect(w)
    st = await bring_up._ensure_endpoint_up(w.app)
    assert st.status == "needs_confirmation" and native in st.notice, st
    st = await _yes(w)
    assert (st.block_job_id, len(_submits(w)), len(_cancels(w))) == (native, 1, 0), st
    assert "stop could not end" not in st.notice, st         # (nothing tried to)
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, st.spend_stopped) == ("down", True) and w.sched.job(native)["state"] == "CANCELLED", st


@pytest.mark.slow
async def test_a_reconnect_while_the_install_is_checked_submits_nothing_after_it(pbs, monkeypatch):
    real, gate, there = stewards.make_ready, asyncio.Event(), asyncio.Event()

    async def make_ready(app, *, walltime_s):
        there.set()
        await gate.wait()
        return await real(app, walltime_s=walltime_s)

    monkeypatch.setattr(stewards, "make_ready", make_ready)
    yes = asyncio.create_task(_yes(pbs))
    await there.wait()
    yes.cancel()                                             # the call that asked is gone; the install goes on
    await asyncio.wait({yes})
    await _reconnect(pbs)
    gate.set()
    for _ in range(100):
        if _row(pbs)["state"] not in JOB_LIVE:
            break
        await asyncio.sleep(0.02)
    assert (_row(pbs)["state"], len(_submits(pbs))) == ("refused", 0), _row(pbs)


# ---- teardown --------------------------------------------------------------------------------------------------------

def _deletes(w) -> list[str]:
    """The facility's own teardown, over SSH: the endpoints it deleted."""
    gone: list[str] = []

    async def teardown(eid, *, wipe_credentials=False):
        gone.append(eid)
        return {"stopped": True, "deleted": True}

    w.app.facility.teardown = teardown
    return gone


@pytest.mark.slow
async def test_a_teardown_ends_the_job_before_it_deletes_the_endpoint(w):
    gone = _deletes(w)
    await _up(w)
    native = _row(w)["native_id"]
    st = await stopping._teardown_endpoint(w.app)
    assert (st.status, gone, len(_cancels(w))) == ("down", [EID], 1), st
    assert w.sched.job(native)["state"] not in ("PENDING", "RUNNING")
    assert _row(w)["state"] not in JOB_LIVE


@pytest.mark.slow
@pytest.mark.parametrize("own", [True, False])
async def test_a_teardown_beside_another_live_session_s_block_is_refused_and_ends_nothing(w, own):
    """Nothing could end that block once the endpoint is gone, and it is not this session's to end: that session stops
    it, then the endpoint can go."""
    theirs = (await _yes(w)).block_job_id
    w2 = _later(w, first_gone=False)
    gone = _deletes(w2)
    mine = (await _yes(w2)).block_job_id if own else None
    st = await stopping._teardown_endpoint(w2.app)
    assert (st.status, st.endpoint_id, st.spend_stopped, st.block_job_id) == ("up", EID, False, mine), st
    assert st.block_state == ("provisioning" if own else "cold"), st
    assert st.notice.startswith("TEARDOWN NOT DONE") and "Nothing was cancelled or changed." in st.notice, st.notice
    assert theirs in st.notice and "stop_endpoint in that session" in st.notice, st.notice
    assert f"{'qdel' if w.kind == 'pbs' else 'scancel'} {theirs}" in st.notice, st.notice   # …where it cannot be reached
    assert (f"Job {mine}" in st.notice) is own, st.notice
    assert (gone, _cancels(w), w2.app.state.endpoint_id, w2.app.teardown_task) == ([], [], EID, None)
    assert {w.sched.job(j)["state"] for j in (theirs, mine) if j} == {"PENDING"}
    st = await stopping._stop_endpoint(w.app)
    assert w.sched.job(theirs)["state"] == "CANCELLED", st
    st = await stopping._teardown_endpoint(w2.app)
    assert (st.status, gone) == ("down", [EID]), st
    assert mine is None or w.sched.job(mine)["state"] == "CANCELLED"


@pytest.mark.slow
async def test_a_teardown_goes_on_once_the_user_ended_the_other_session_s_job_by_hand(w, monkeypatch):
    """Its server still runs, and reads nothing any more: this one asks the scheduler, also where the accounting keeps
    nothing of an ended job."""
    _both_clocks(monkeypatch)
    if w.kind == "pbs":
        w.sched.knob(no_history=True)
    theirs = (await _yes(w)).block_job_id
    w2 = _later(w, first_gone=False)
    gone = _deletes(w2)
    assert (await stopping._teardown_endpoint(w2.app)).status == "up"
    w.sched.set(theirs, state="CANCELLED", end_time=w.clock.t)
    w.clock.advance(120)
    assert _row(w)["state"] in JOB_LIVE
    st = await stopping._teardown_endpoint(w2.app)
    assert (st.status, gone, _cancels(w)) == ("down", [EID], []), st
    assert _row(w2)["state"] not in JOB_LIVE


@pytest.mark.slow
@pytest.mark.parametrize("read", ["not listed yet", "no answer"])
async def test_a_teardown_takes_no_unread_block_of_another_session_for_ended(pbs, read):
    """A job submitted a moment ago may not be in the listing yet; and a login node that says nothing says nothing of
    the job."""
    theirs = (await _yes(pbs)).block_job_id
    w2 = _later(pbs, first_gone=False)
    gone = _deletes(w2)
    if read == "no answer":
        pbs.sched.knob(down=list(READS))
    else:
        pbs.sched.knob(no_history=True)
        pbs.sched.set(theirs, state="COMPLETED", end_time=pbs.clock.t)
        ledger_of(w2.app).update_job(_row(w2)["id"], metered_at=None, live_seen_at=None)   # no reading has shown it
    st = await stopping._teardown_endpoint(w2.app)
    assert (st.status, gone, theirs in st.notice) == ("up", [], True), st
    assert _row(w2)["state"] in JOB_LIVE and not _cancels(pbs)


@pytest.mark.slow
@pytest.mark.parametrize("state", ["reserved", "submit_unknown"])
async def test_a_teardown_beside_a_block_with_no_job_id_yet_says_what_is_known(w, monkeypatch, state):
    await _yes(w)
    row = _row(w)["id"]
    w2 = _later(w, first_gone=False)
    gone = _deletes(w2)
    ledger_of(w2.app).update_job(row, state=state, native_id=None, **({"script_path": None} if state == "reserved" else {}))
    _kill_logins(monkeypatch, lambda cmd: "unsent")   # (a read would find the job by its name, and its id with it)
    st = await stopping._teardown_endpoint(w2.app)
    assert (st.status, st.spend_stopped, gone, _cancels(w)) == ("up", False, [], []), st
    assert "stop_endpoint in that session" in st.notice, st.notice
    if state == "reserved":
        assert "being submitted" in st.notice and "qdel" not in st.notice and "scancel" not in st.notice, st.notice
    else:   # it may be in the queue: the user finds it, and ends it, by its name
        by_name = f"qselect -N hpcb-{row}" if w.kind == "pbs" else f"scancel --name=hpcb-{row}"
        assert f"hpcb-{row}" in st.notice and by_name in st.notice, st.notice


@pytest.mark.slow
@pytest.mark.parametrize("when", ["before its cancel", "after its cancel"])
async def test_a_block_another_session_gets_while_a_teardown_is_under_way_is_never_ended(w, monkeypatch, when):
    """The question came before that session's yes: the endpoint is kept for it, whatever this one has ended by then."""
    w2 = _later(w, first_gone=False)
    gone = _deletes(w2)
    mine = (await _yes(w2)).block_job_id
    name = "_settle_env_repairs" if when == "before its cancel" else "_drop_compute_shape"
    real, got = getattr(warmth, name), []

    async def meanwhile(app, *a, **kw):
        if app.teardown_task is not None and not got:
            got.append((await _yes(w)).block_job_id)
        return await real(app, *a, **kw)

    monkeypatch.setattr(warmth, name, meanwhile)
    st = await stopping._teardown_endpoint(w2.app)
    [theirs] = got
    assert (st.status, st.spend_stopped, gone, w2.app.state.endpoint_id) == ("up", False, [], EID), st
    assert st.notice.startswith("TEARDOWN NOT DONE") and theirs in st.notice, st.notice
    assert "Nothing was cancelled" not in st.notice, st.notice   # what the call ended before its claim is said beside it
    assert w.sched.job(theirs)["state"] == "PENDING", st
    kept = when == "before its cancel"
    assert w.sched.job(mine)["state"] == ("PENDING" if kept else "CANCELLED"), st
    assert (st.block_job_id, f"Job {mine}" in st.notice) == (mine if kept else None, kept), st
    st = await stopping._teardown_endpoint(w2.app)   # asked again, and not answered with that result again
    assert (st.status, gone, "Nothing was cancelled or changed." in st.notice) == ("up", [], True), st


@pytest.mark.slow
async def test_a_teardown_under_way_still_answers_for_itself_beside_a_new_block(pbs, monkeypatch):
    """Another session's yes while the endpoint is being deleted: the call that asks again gets that teardown's state,
    then its end."""
    w2 = _later(pbs, first_gone=False)
    gone, slow = _deletes(w2), asyncio.Event()
    deletes = w2.app.facility.teardown

    async def teardown(eid, **kw):
        await slow.wait()
        return await deletes(eid, **kw)

    w2.app.facility.teardown = teardown
    monkeypatch.setattr(config, "teardown_wait_s", lambda: 0.2)
    assert (await stopping._teardown_endpoint(w2.app)).status == "tearing_down"
    await _yes(pbs)
    assert counterpart_driver.standing(w2.app, EID).others
    st = await stopping._teardown_endpoint(w2.app)
    assert (st.status, gone) == ("tearing_down", []), st
    slow.set()
    await asyncio.wait_for(asyncio.shield(w2.app.teardown_task), 20)
    st = await stopping._teardown_endpoint(w2.app)
    assert (st.status, gone) == ("down", [EID]), st


@pytest.mark.slow
async def test_a_teardown_that_cannot_read_the_ledger_deletes_and_ends_nothing(pbs, monkeypatch):
    """Whether another session has a block here is not known then: never taken for none."""
    theirs = (await _yes(pbs)).block_job_id
    w2 = _later(pbs, first_gone=False)
    gone = _deletes(w2)
    real, busy = Ledger.jobs, [True]

    def jobs(self, *a, **kw):
        if busy[0]:
            raise LedgerBusy("another process holds the ledger")
        return real(self, *a, **kw)

    monkeypatch.setattr(Ledger, "jobs", jobs)
    st = await stopping._teardown_endpoint(w2.app)
    assert (st.status, st.spend_stopped is True, gone, w2.app.teardown_task) == ("draining", False, [], None), st
    assert "could not be read" in st.notice and pbs.sched.job(theirs)["state"] == "PENDING", st
    busy[0] = False
    st = await stopping._teardown_endpoint(w2.app)
    assert (st.status, gone, theirs in st.notice) == ("up", [], True), st


async def test_a_detach_is_not_held_up_by_another_session_s_block(pbs, monkeypatch):
    """An endpoint that is not hpc-bridge's to delete is let go of here alone: nothing of the other session's ends."""
    theirs = (await _yes(pbs)).block_job_id
    w2 = _later(pbs, first_gone=False)
    monkeypatch.setattr(stopping, "_deletes_endpoint", lambda app: False)
    st = await stopping._teardown_endpoint(w2.app)
    assert (st.status, w2.app.state.endpoint_id) == ("down", None), st
    assert pbs.sched.job(theirs)["state"] == "PENDING" and not _cancels(pbs)


@pytest.mark.slow
async def test_a_teardown_whose_cancel_did_not_go_deletes_nothing(pbs, monkeypatch):
    """The login endpoint is the one channel the job can be ended by: it is kept until the job is."""
    gone = _deletes(pbs)
    await _up(pbs)
    native = _row(pbs)["native_id"]
    real, down = sched_channel._login, [True]

    async def login_down(app, cmd, *a, **kw):
        if down[0]:
            raise ConnectionError("the login shape did not answer")
        return await real(app, cmd, *a, **kw)

    monkeypatch.setattr(sched_channel, "_login", login_down)
    st = await stopping._teardown_endpoint(pbs.app)
    assert (st.status, st.block_job_id, gone) == ("draining", native, []), st
    assert _row(pbs)["state"] in JOB_LIVE and pbs.app.state.endpoint_id == EID
    down[0] = False
    st = await stopping._teardown_endpoint(pbs.app)
    assert (st.status, gone) == ("down", [EID]), st
    assert _row(pbs)["state"] not in JOB_LIVE


# ---- a switch of terms -----------------------------------------------------------------------------------------------

def _rows(w) -> list[dict]:
    led = ledger_of(w.app)
    return sorted((j for e in led.envelopes() for j in led.jobs(envelope_id=e["id"])), key=lambda j: j["created_at"])


@pytest.mark.slow
async def test_a_switch_of_terms_ends_the_old_job_and_asks_again(w):
    await _up(w)
    old = _row(w)["native_id"]
    st = await bring_up._ensure_endpoint_up(w.app, walltime="00:30:00")
    assert (st.status, len(_submits(w)), len(_cancels(w))) == ("needs_confirmation", 1, 1), st
    assert w.sched.job(old)["state"] not in ("PENDING", "RUNNING") and _row(w)["state"] not in JOB_LIVE
    assert old in st.notice and "Nothing cancels" not in st.notice
    st = await _yes(w)
    assert (st.status, len(_submits(w)), len(_cancels(w))) == ("provisioning", 2, 1), st
    assert [j["walltime_s"] for j in _rows(w)] == [3600, 1800]
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, st.spend_stopped, len(_cancels(w))) == ("down", True, 2), st


@pytest.mark.slow
async def test_a_switch_confirmed_at_once_is_one_job_ended_and_one_asked_for(pbs):
    st = await _yes(pbs)   # still queued: a switch ends a queued job too
    old = st.block_job_id
    st = await _yes(pbs, walltime="00:30:00")
    assert (st.status, len(_submits(pbs)), len(_cancels(pbs))) == ("provisioning", 2, 1), st
    was, now = _rows(pbs)
    assert (was["native_id"], was["state"] in JOB_LIVE, now["native_id"]) == (old, False, st.block_job_id)
    assert old in st.notice and "Nothing cancelled" not in st.notice


@pytest.mark.slow
@pytest.mark.parametrize("yes", [False, True])
async def test_other_terms_for_a_job_not_submitted_yet_never_submit_it_on_the_old_ones(w, yes):
    w.exchange.mailbox_fails = "no route to the exchange"
    st = await _yes(w)
    assert (st.status, len(_submits(w))) == ("provisioning", 0), st
    w.exchange.mailbox_fails = None
    st = await bring_up._ensure_endpoint_up(w.app, walltime="00:30:00", confirm_spend=yes)
    assert (st.status, len(_submits(w)), _cancels(w)) == (
        "provisioning" if yes else "needs_confirmation", int(yes), []), st
    assert [r["walltime_s"] for r in _rows(w) if r["state"] in JOB_LIVE] == [1800] * yes, _rows(w)


@pytest.mark.slow
async def test_a_switch_whose_cancel_did_not_go_says_so_and_cancels_again(pbs, monkeypatch):
    await _up(pbs)
    old = _row(pbs)["native_id"]
    real, down = sched_channel._login, [True]

    async def login_down(app, cmd, *a, **kw):
        if down[0] and "qdel" in cmd:
            raise ConnectionError("the login shape did not answer")
        return await real(app, cmd, *a, **kw)

    monkeypatch.setattr(sched_channel, "_login", login_down)
    st = await bring_up._ensure_endpoint_up(pbs.app, walltime="00:30:00")
    assert st.status == "needs_confirmation" and old in st.notice and _row(pbs)["state"] in JOB_LIVE, st
    down[0] = False
    st = await bring_up._ensure_endpoint_up(pbs.app)
    assert st.status == "needs_confirmation" and _row(pbs)["state"] not in JOB_LIVE, st
    assert len(_submits(pbs)) == 1


def _billing(w, native) -> str:
    """The state of the ledger's row that counts the job."""
    [row] = [r for r in _rows(w) if r["native_id"] == native and r["state"] != "refused"]
    return row["state"]


@pytest.mark.slow
async def test_a_switch_leaves_the_job_of_a_node_that_does_not_answer(w):
    """What runs there is not known: it goes on, named and counted, and the next look that the node answers ends it."""
    await _up(w)
    old = _row(w)["native_id"]
    w.exchange.dead.update(w.exchange.nodes)
    st = await bring_up._ensure_endpoint_up(w.app, walltime="00:30:00")
    assert st.status == "needs_confirmation" and old in st.notice and not _cancels(w), st
    assert _billing(w, old) in JOB_LIVE and w.sched.job(old)["state"] == "RUNNING"
    w.exchange.dead.clear()
    st = await bring_up._ensure_endpoint_up(w.app)
    assert st.status == "needs_confirmation" and old in st.notice and len(_cancels(w)) == 1, st
    assert _billing(w, old) not in JOB_LIVE and len(_submits(w)) == 1


@pytest.mark.slow
async def test_a_switch_keeps_the_hold_of_a_block_whose_job_id_is_not_known_yet(w):
    """Its submit gave no receipt and the scheduler has not been read since, but its node came up: the row stays live and
    held in full until a reading finds the job by its name, and what it is charged is the scheduler's figure."""
    w.sched.knob(no_receipt=True, down=list(READS))
    assert (await _yes(w)).block_job_id is None
    w.exchange.start(w, hosts=HOSTS[:1], native="1001")
    assert (await bring_up._ensure_endpoint_up(w.app)).status == "up"
    w.exchange.dead.update(w.exchange.nodes)
    for said in ({"walltime": "00:30:00"}, {}):
        st = await bring_up._ensure_endpoint_up(w.app, **said)
        [row] = _rows(w)
        assert st.status == "needs_confirmation" and f"hpcb-{row['id']}" in st.notice, st
        assert row["native_id"] is None and row["state"] in JOB_LIVE and job_hold(row) == row["worst_case"], row
    w.sched.knob(down=[])
    w.exchange.dead.clear()
    st = await bring_up._ensure_endpoint_up(w.app)
    assert st.status == "needs_confirmation" and len(_cancels(w)) == 1, st
    _ran(w, "1001", 1800)
    await governance.tick(w.app)
    [row] = _rows(w)
    assert (row["native_id"].split(".")[0], row["state"] in JOB_LIVE) == ("1001", False), row
    assert row["charged"] == pytest.approx(0.5), row


# ---- a restart -------------------------------------------------------------------------------------------------------

def _later(w, *, first_gone=True):
    """A later server on the same state directory and facility: nothing of the first one's memory."""
    w2 = new_server(w, first_gone=first_gone)
    w2.kind, w2.app.facility.config_template = w.kind, w.app.facility.config_template
    for name in {"dispatch_uec", "block_size"} & set(vars(w.app.facility)):   # `_shares`
        setattr(w2.app.facility, name, getattr(w.app.facility, name))
    if w.kind == "slurm":
        w2.sched = w.sched
        w2.app.facility.profile.scheduler = "slurm"
        slurm_stub(w2)
    if first_gone:   # and so is every server between them: each has a process of its own
        pid = owner_of(w.app).pid + 100_000
        w2.app.batch_owner = Owner(host=Owner.here().host, pid=pid)
        w2.app.ledger.pid_alive = lambda p: p == pid
    return w2


@pytest.mark.slow
async def test_a_later_server_names_the_block_and_takes_it_over_on_the_same_terms(w):
    await _up(w)
    old = _row(w)
    native = old["native_id"]
    assert (await _sh(w, "cd /tmp; export FOO=kept; echo $$")).phase == "complete"
    w2 = _later(w)
    asked = await bring_up._ensure_endpoint_up(w2.app)
    assert asked.status == "needs_confirmation" and native in asked.notice, asked
    st = await _yes(w2)
    assert (st.status, st.block_job_id, len(_submits(w2)), len(_cancels(w2))) == ("up", native, 1, 0), st
    live = [j for j in _rows(w2) if j["state"] in JOB_LIVE]
    assert [(j["native_id"], j["mailbox"]) for j in live] == [(native, old["mailbox"])]   # billed once
    out = await _sh(w2, "pwd -P; echo $FOO")
    assert out.stdout.split() == [os.path.realpath("/tmp"), "kept"]
    down = await stopping._stop_endpoint(w2.app)
    assert (down.status, down.spend_stopped, len(_cancels(w2))) == ("down", True, 1), down
    assert not ledger_of(w2.app).open_blocks(EID)
    assert not [j for j in _rows(w2) if j["state"] in JOB_LIVE]


@pytest.mark.slow
async def test_a_later_server_takes_a_queued_block_over(w):
    st = await _yes(w)
    native = st.block_job_id
    w2 = _later(w)
    asked = await bring_up._ensure_endpoint_up(w2.app)
    assert asked.status == "needs_confirmation" and native in asked.notice, asked
    st = await _yes(w2)
    assert (st.status, st.block_job_id, len(_submits(w2))) == ("provisioning", native, 1), st
    w2.exchange.start(w2, hosts=HOSTS[:1], native=native)
    st = await bring_up._ensure_endpoint_up(w2.app)
    assert (st.status, st.block_job_id, len(_submits(w2))) == ("up", native, 1), st


def _live(w) -> list[str | None]:
    """The job of each of the ledger's rows that may still bill."""
    return [r["native_id"] for r in _rows(w) if r["state"] in JOB_LIVE]


@pytest.mark.slow
@pytest.mark.parametrize("writes", [1, 3])
@pytest.mark.parametrize("left", ["restart", "reconnect"])
@pytest.mark.parametrize("kind", ["pbs", "slurm"])
async def test_a_take_over_the_ledger_was_busy_for_leaves_the_block_as_it_was(tmp_path, monkeypatch, kind, left, writes):
    """Whichever of its writes the ledger is busy at, one row counts the job, and no block is started beside it: the
    user is asked again, and the next yes takes the block over."""
    ends: list[str] = []
    for k in range(1, 30):
        (here := tmp_path / f"k{k}").mkdir()
        monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(here / "state"))
        w = _world(kind, here)
        await _up(w)
        native = _row(w)["native_id"]
        if left == "restart":
            w = _later(w)
        else:
            await _reconnect(w)
        assert native in (await bring_up._ensure_endpoint_up(w.app)).notice
        with monkeypatch.context() as m:
            busy = _busy_at(m, k, writes)
            busy["on"] = 1
            try:
                st = await _yes(w)
            except LedgerBusy:   # before anything was set or started: the call says that itself
                st = None
            busy["on"] = 0
        at = f"busy from write {k}: {st}"
        assert native in _live(w) and _live(w).count(native) == 1 and not w.compute, at
        ends.append("raised" if st is None else st.status)
        if st is None or st.status != "up":
            assert st is None or (st.status == "needs_confirmation" and native in st.notice), at
            assert not w.app.shapes["compute"].spend_confirmed, at
            st = await bring_up._ensure_endpoint_up(w.app)
            assert st.status == "needs_confirmation" and native in st.notice, (at, st)
            # the reservation of the yes that did not stand is given back: at the next yes, where the ledger was busy
            held = {r["id"] for r in _rows(w) if r["state"] in JOB_LIVE and r["native_id"] != native}
            assert held == set(w.app.block_drops_owed) and (writes > 1 or not held), at
            st = await _yes(w)
        assert (st.status, st.block_job_id, len(_submits(w))) == ("up", native, 1), (at, st)
        assert _live(w) == [native], at
        assert (await _sh(w, "echo there")).stdout.strip() == "there", at
        st = await stopping._stop_endpoint(w.app)
        assert (st.status, st.spend_stopped, len(_cancels(w)), _live(w)) == ("down", True, 1, []), (at, st)
        if not busy["met"]:
            break
    else:
        raise AssertionError("no yes went without a busy write")
    assert "needs_confirmation" in ends and ends[-1] == "up", ends


@pytest.mark.slow
@pytest.mark.parametrize("gone", ["reservation", "row", "elsewhere"])
async def test_a_take_over_with_no_row_to_count_the_job_on_is_none(w, monkeypatch, gone):
    """The yes got no row, the job's own row is not there, or another server has just taken the block over: the job runs
    on as it was counted, and nothing is started."""
    await _up(w)
    native, old = _row(w)["native_id"], _row(w)["id"]
    w2 = _later(w)
    await bring_up._ensure_endpoint_up(w2.app)
    led = ledger_of(w2.app)
    if gone == "reservation":
        def none(app, e, uec, b):
            raise LedgerBusy("another process holds the ledger")

        monkeypatch.setattr(governance, "_reserve_block", none)
    else:
        real = governance._reserve_block

        def reserve(app, e, uec, b):
            rid = real(app, e, uec, b)
            if gone == "row":
                with led._tx() as c:
                    c.execute("update job set id = 'job-000000000000' where id = ?", (old,))
            else:   # the row of a server that is there still
                other = real(app, None, uec, b)
                assert led.take_over_job(old, other, reason=f"counted on {other}")
            return rid

        monkeypatch.setattr(governance, "_reserve_block", reserve)
    st = await _yes(w2)
    assert (st.status, len(_submits(w2)), len(_cancels(w2))) == ("needs_confirmation", 1, 0) and native in st.notice, st
    assert _live(w2) == [native] and not w2.compute and w2.sched.job(native)["state"] == "RUNNING"
    assert not w2.app.shapes["compute"].spend_confirmed


async def test_other_terms_beside_an_earlier_block_ask_first(pbs):
    await _up(pbs)
    native = _row(pbs)["native_id"]
    w2 = _later(pbs)
    st = await _yes(w2, walltime="00:30:00")
    assert (st.status, len(_submits(w2))) == ("needs_confirmation", 1) and native in st.notice, st


async def test_a_yes_beside_an_earlier_block_that_no_row_counts_is_asked_again(pbs, monkeypatch):
    """The user knows of the block an earlier server left and says yes to other terms while the ledger is busy: nothing
    is submitted, and the answer names the block that runs on, never `down`."""
    await _up(pbs)
    native = _row(pbs)["native_id"]
    w2 = _later(pbs)
    assert native in (await _yes(w2, walltime="00:30:00")).notice

    def busy(*_a, **_kw):
        raise LedgerBusy("another process holds the ledger")

    with monkeypatch.context() as held:
        held.setattr(Ledger, "reserve_job", busy)
        st = await _yes(w2, walltime="00:30:00")
    assert (st.status, st.reason, st.block_state) == ("needs_confirmation", "ledger_unreadable", "cold"), st
    assert native in st.notice and "was not submitted" in st.notice, st.notice
    assert (len(_submits(w2)), _cancels(w2), w2.compute, _live(w2)) == (1, [], [], [native])
    st = await _yes(w2, walltime="00:30:00")
    assert (st.status, len(_submits(w2))) == ("provisioning", 2), st


@pytest.mark.slow
async def test_a_command_is_polled_after_a_restart(w):
    await _up(w)
    out = await commands._run_shell(w.app, "sleep 1; echo late", agent_call=True, sync_wait=0.2)
    assert out.phase == "running" and out.task_id, out
    w2 = _later(w)
    task = out.globus_task_id   # the id that outlives the server
    here, w2.app.state = w2.app.state, EndpointState()   # as before its first connect
    first = await commands._poll_task(w2.app, task)
    assert (first.phase, first.task_id) == ("running", task) and "connect_facility" in first.notice, first
    w2.app.state = here
    for _ in range(100):
        got = await commands._poll_task(w2.app, task, wait=0.3)
        if got.phase != "running":
            break
    assert (got.phase, got.exit_code, got.stdout.strip()) == ("complete", 0, "late"), got
    assert len(_submits(w2)) == 1


async def _taken_over(w, native) -> None:
    """The user's yes in a later server, which goes on with the block an earlier one started."""
    st = await _yes(w)
    if st.status == "needs_confirmation":   # to terms this server had not shown
        st = await _yes(w)
    assert (st.status, st.block_job_id, len(_submits(w))) == ("up", native, 1), st


@pytest.mark.slow
async def test_a_command_polled_before_the_block_is_taken_over_is_waited_for_after(w, tmp_path):
    """The view of the block that poll made is of the earlier session's ledger row, which the yes ends. The job runs
    on, and calls its node does not answer are no end of it."""
    await _up(w)
    native = _row(w)["native_id"]
    out = await commands._run_shell(w.app, f"until [ -e {tmp_path}/go ]; do sleep 0.05; done; echo late",
                                    agent_call=True, sync_wait=0.2)
    task = out.globus_task_id
    w2 = _later(w)
    assert (await commands._poll_task(w2.app, task, wait=0.1)).phase == "running"
    await _taken_over(w2, native)
    for _ in range(4):
        w2.exchange.lose_answer.update(w2.exchange.nodes)
        got = await commands._poll_task(w2.app, task, wait=0.7)
        assert got.phase == "running", got
    (tmp_path / "go").touch()
    for _ in range(100):
        got = await commands._poll_task(w2.app, task, wait=0.3)
        if got.phase != "running":
            break
    assert (got.phase, got.exit_code, got.stdout.strip()) == ("complete", 0, "late"), got


@pytest.mark.slow
async def test_a_command_an_earlier_server_had_not_sent_yet_is_not_waited_for_to_the_block_s_end(w, tmp_path):
    """It waited there for its session's last command when that server ended. The node runs that one, and then nothing."""
    await _up(w)
    native = _row(w)["native_id"]
    first = await commands._run_shell(w.app, f"until [ -e {tmp_path}/go ]; do sleep 0.05; done", agent_call=True,
                                      sync_wait=0.2)
    w2 = _later(w)
    await _taken_over(w2, native)
    out = await commands._run_shell(w2.app, f"touch {tmp_path}/ran", agent_call=True, sync_wait=0.3)
    assert (first.phase, out.phase) == ("running", "running"), (first, out)
    await w2.app.reconciler.close()
    w3 = _later(w2)
    await _taken_over(w3, native)
    for _ in range(3):
        assert (got := await commands._poll_task(w3.app, out.globus_task_id, wait=0.5)).phase == "running", got
    (tmp_path / "go").touch()
    for _ in range(60):
        got = await commands._poll_task(w3.app, out.globus_task_id, wait=0.3)
        if got.phase != "running":
            break
    assert (got.phase, got.exit_code) == ("failed", None) and not (tmp_path / "ran").exists(), got
    assert _billing(w3, native) in JOB_LIVE and not _cancels(w3)


@pytest.mark.slow
async def test_a_switch_of_terms_waits_for_an_earlier_session_s_command_to_end_the_job(w, tmp_path):
    """The session that sent it is gone, so nothing here counts it: the block's node says what runs."""
    await _up(w)
    native = _row(w)["native_id"]
    out = await commands._run_shell(w.app, f"until [ -e {tmp_path}/go ]; do sleep 0.05; done; echo late",
                                    agent_call=True, sync_wait=0.2)
    w2 = _later(w)
    await _taken_over(w2, native)
    for said in ({"walltime": "00:30:00"}, {}):
        st = await bring_up._ensure_endpoint_up(w2.app, **said)
        assert st.status == "needs_confirmation" and native in st.notice and not _cancels(w2), st
    assert _billing(w2, native) in JOB_LIVE
    (tmp_path / "go").touch()
    for _ in range(100):
        got = await commands._poll_task(w2.app, out.globus_task_id, wait=0.3)
        if got.phase != "running":
            break
    assert (got.phase, got.exit_code, got.stdout.strip()) == ("complete", 0, "late"), got
    st = await bring_up._ensure_endpoint_up(w2.app)
    assert native in st.notice and len(_cancels(w2)) == 1 and _billing(w2, native) not in JOB_LIVE, st


@pytest.mark.slow
@pytest.mark.parametrize("writes", [1, 3])
async def test_a_command_whose_ticket_could_not_be_written_down_runs_on(w, monkeypatch, writes):
    """The node has it. A later write puts the node's name for it on its record, which a stop by a later server reads."""
    await _up(w)
    real, left = node_job.run, _busy_ledger(monkeypatch)

    async def run(app, agent, text, *, request, **kw):
        got = await real(app, agent, text, request=request, **kw)
        while request not in on_record:
            await asyncio.sleep(0.01)
        left[0] = writes
        return got

    on_record: set[str] = set()
    record = Ledger.record_itask

    def recorded(self, task_id, **kw):
        record(self, task_id, **kw)
        on_record.add(task_id)

    monkeypatch.setattr(Ledger, "record_itask", recorded)
    monkeypatch.setattr(node_job, "run", run)
    monkeypatch.setattr(counterpart_driver, "POLL_WAIT_S", 0.1)
    out = await commands._run_shell(w.app, "sleep 1.5; echo done", agent_call=True, sync_wait=0.1)
    assert out.phase == "running" and out.task_id, out
    for _ in range(100):
        if (at := ledger_of(w.app).itask(out.globus_task_id)["ticket"]) or left[0] == 0:
            break
        await asyncio.sleep(0.05)
    got = await commands._poll_task(w.app, out.task_id, wait=0.2)
    assert got.phase == "running", got
    while got.phase == "running":
        got = await commands._poll_task(w.app, out.task_id, wait=0.5)
        at = at or ledger_of(w.app).itask(out.globus_task_id)["ticket"]
    assert (got.phase, got.exit_code, got.stdout.strip(), bool(at)) == ("complete", 0, "done", True), got


@pytest.mark.slow
async def test_a_later_server_s_stop_releases_the_block_it_never_took(w):
    await _up(w)
    native = _row(w)["native_id"]
    w2 = _later(w)
    await bring_up._ensure_endpoint_up(w2.app)
    st = await stopping._stop_endpoint(w2.app)
    assert (st.status, st.spend_stopped, len(_cancels(w2))) == ("down", True, 1), st
    assert f"released {native}" in st.notice, st.notice
    assert not ledger_of(w2.app).open_blocks(EID)
    assert w.sched.job(native)["state"] not in ("PENDING", "RUNNING")


async def _long(w, tmp_path, **said):
    """A command that makes the file `began`, and runs until the test makes the file `go`."""
    return await commands._run_shell(
        w.app, f"touch {tmp_path}/began; until [ -e {tmp_path}/go ]; do sleep 0.05; done; echo late", agent_call=True,
        **said)


@pytest.mark.slow
@pytest.mark.parametrize("taken_over", [False, True])
async def test_a_later_server_s_stop_names_only_the_commands_of_its_own_block(w, tmp_path, taken_over):
    """Each node numbers its commands from 1, so another block's record, long over, has the same number. A block that
    a later server took over has a row of its own there, and its commands are on the first one's."""
    await _up(w)
    native = _row(w)["native_id"]
    out = await _long(w, tmp_path, sync_wait=0.2)
    led = ledger_of(w.app)
    ticket = led.itask(out.globus_task_id)["ticket"]
    for other, eid in (("of-an-older-block", EID), ("of-another-facility", "ep-elsewhere")):
        led.record_itask(other, endpoint_id=eid, shape="compute", session_id="default", result_key="k",
                         state_dir="/scratch", handle=None, block_row=f"job-{other}", ticket=ticket)
    w2 = _later(w)
    if taken_over:
        await _taken_over(w2, native)
        w2 = _later(w2)
    st = await stopping._stop_endpoint(w2.app)
    assert (st.status, st.block_job_id, st.spend_stopped, _cancels(w2)) == ("up", native, False, []), st
    assert out.globus_task_id in st.notice and "of-a" not in st.notice, st
    (tmp_path / "go").touch()
    for _ in range(100):
        if (await commands._poll_task(w2.app, out.globus_task_id, wait=0.3)).phase != "running":
            break
    st = await stopping._stop_endpoint(w2.app)
    assert (st.status, st.spend_stopped, len(_cancels(w2))) == ("down", True, 1), st


@pytest.mark.slow
@pytest.mark.parametrize("busy", ["", "record_itask", "itask_ticket"])
async def test_a_command_whose_server_ended_inside_its_call_is_named_by_a_later_stop(w, tmp_path, monkeypatch, busy):
    """No answer had given it a `poll_task` id yet. It is on the record from the send on, until its call answers; one
    write of that record that finds the ledger busy is made up for while it runs."""
    await _up(w)
    if busy:
        real, tries = getattr(Ledger, busy), []

        def busy_once(self, *a, **kw):
            tries.append(1)
            if len(tries) == 1:
                raise LedgerBusy("another process holds the ledger")
            return real(self, *a, **kw)
        monkeypatch.setattr(Ledger, busy, busy_once)
    native = _row(w)["native_id"]
    call = asyncio.create_task(_long(w, tmp_path, sync_wait=60))
    while not (tmp_path / "began").exists():
        await asyncio.sleep(0.02)
    await asyncio.sleep(1.0)   # its node's answer, with its number there, is in
    w2 = _later(w)
    st = await stopping._stop_endpoint(w2.app)
    assert (st.status, st.block_job_id, st.spend_stopped, _cancels(w2)) == ("up", native, False, []), st
    [task] = re.findall(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", st.notice)
    assert (await commands._poll_task(w2.app, task, wait=0.1)).phase == "running"
    (tmp_path / "go").touch()
    for _ in range(100):
        got = await commands._poll_task(w2.app, task, wait=0.3)
        if got.phase != "running":
            break
    assert (got.phase, got.exit_code, got.stdout.strip()) == ("complete", 0, "late"), got
    await call
    st = await stopping._stop_endpoint(w2.app)
    assert (st.status, st.spend_stopped, len(_cancels(w2))) == ("down", True, 1), st


@pytest.mark.slow
async def test_a_record_whose_job_is_gone_is_closed_and_a_yes_starts_a_new_job(w):
    await _up(w)
    native = _row(w)["native_id"]
    w.sched.set(native, state="COMPLETED")
    w2 = _later(w)
    asked = await bring_up._ensure_endpoint_up(w2.app)
    assert asked.status == "needs_confirmation" and native not in asked.notice, asked
    assert not ledger_of(w2.app).open_blocks(EID)
    st = await _yes(w2)
    assert (st.status, len(_submits(w2))) == ("provisioning", 2) and st.block_job_id != native, st


@pytest.mark.slow
@pytest.mark.parametrize("then", ["yes", "stop"])
async def test_a_server_that_ended_with_its_submit_out_leaves_a_job_found_by_its_name(w, then):
    native = (await _yes(w)).block_job_id
    row = _row(w)
    ledger_of(w.app).update_job(row["id"], state="reserved", native_id=None)   # its answer was never read
    w2 = _later(w)
    asked = await bring_up._ensure_endpoint_up(w2.app)
    base = native.split(".")[0]   # a listing by name gives the id without its server
    assert asked.status == "needs_confirmation" and base in asked.notice, asked
    if then == "yes":
        st = await _yes(w2)
        assert (st.block_job_id.split(".")[0], len(_submits(w2)), len(_cancels(w2))) == (base, 1, 0), st
        return
    st = await stopping._stop_endpoint(w2.app)
    assert (st.status, st.spend_stopped, len(_submits(w2)), len(_cancels(w2))) == ("down", True, 1, 1), st
    assert w.sched.job(native)["state"] not in ("PENDING", "RUNNING")


@pytest.mark.slow
async def test_a_stop_before_any_look_cancels_such_a_job_by_its_name(w):
    native = (await _yes(w)).block_job_id
    ledger_of(w.app).update_job(_row(w)["id"], state="reserved", native_id=None)
    w2 = _later(w)
    st = await stopping._stop_endpoint(w2.app)
    assert w.sched.job(native)["state"] not in ("PENDING", "RUNNING"), st
    assert (st.status, st.spend_stopped, len(_submits(w2))) == ("down", True, 1), st
    assert not [j for j in _rows(w2) if j["state"] in JOB_LIVE]


@pytest.mark.slow
@pytest.mark.parametrize("then", ["yes", "stop"])
async def test_such_a_job_that_only_the_queue_lists_is_found_too(tmp_path, monkeypatch, then):
    """Slurm's accounting does not list it yet, long after its submit: `squeue` does, by the same name."""
    w = _world("slurm", tmp_path)
    _both_clocks(monkeypatch)
    native = (await _yes(w)).block_job_id
    ledger_of(w.app).update_job(_row(w)["id"], state="reserved", native_id=None)
    w.sched.knob(hide_sacct=[native])
    w.clock.advance(2 * earlier.YOUNG_S)
    w2 = _later(w)
    asked = await bring_up._ensure_endpoint_up(w2.app)
    assert asked.status == "needs_confirmation" and native in asked.notice and _live(w2) == [native], asked
    st = await (_yes if then == "yes" else lambda x: stopping._stop_endpoint(x.app))(w2)
    assert (st.status, len(_submits(w2)), len(_cancels(w2))) == (
        ("provisioning", 1, 0) if then == "yes" else ("down", 1, 1)), st
    assert _live(w2) == ([native] if then == "yes" else []), st


@pytest.mark.slow
@pytest.mark.parametrize("left", ["restart", "reconnect"])
@pytest.mark.parametrize("hours,taken", [(20, True), (24.5, False), (30, False)])
async def test_a_block_that_waited_past_its_time_is_not_taken_over(pbs, monkeypatch, left, hours, taken):
    """A day in the queue, and what is left before its deadline is less than its walltime: a yes to that walltime is
    for a block of its own, and the question says so. A stop ends both."""
    _both_clocks(monkeypatch)
    native = (await _yes(pbs)).block_job_id
    pbs.clock.advance(hours * HOUR)
    w = _later(pbs) if left == "restart" else pbs
    if left == "reconnect":
        await _reconnect(w)
    asked = await bring_up._ensure_endpoint_up(w.app)
    assert asked.status == "needs_confirmation" and native in asked.notice, asked
    assert ("reuses it" in asked.notice, "starts a second block" in asked.notice) == (taken, not taken), asked
    st = await _yes(w)
    assert (st.status, st.block_job_id == native, len(_submits(w))) == ("provisioning", taken, 1 if taken else 2), st
    assert len(_live(w)) == len(_submits(w)) and native in _live(w)
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, st.spend_stopped, _live(w)) == ("down", True, []), st


async def test_a_block_never_submitted_holds_nothing_for_a_later_server(w, monkeypatch):
    async def installing(app, *, walltime_s):
        return stewards.Ready("installing", None, "the node program is being installed")

    with monkeypatch.context() as m:
        m.setattr(stewards, "make_ready", installing)
        await _yes(w)
    row = _row(w)
    assert (row["state"], len(_submits(w))) == ("reserved", 0)
    w2 = _later(w)
    asked = await bring_up._ensure_endpoint_up(w2.app)
    assert asked.status == "needs_confirmation" and "earlier hpc-bridge session" not in asked.notice, asked
    assert ledger_of(w2.app).job(row["id"])["state"] == "refused" and not ledger_of(w2.app).open_blocks(EID)
    st = await _yes(w2)
    assert len(_submits(w2)) == 1 and st.block_job_id, st


async def test_a_submit_that_broke_off_before_its_script_was_on_record_submitted_nothing(w, monkeypatch):
    """The ledger was busy as the job was about to be submitted: nothing went, so nothing is held for it, and there is
    no job to look for."""
    real, broke = Ledger.move_job, []

    def busy(self, *args, **kw):
        if kw.get("while_admitting") and not broke:
            broke.append(True)
            raise LedgerBusy("another process holds the ledger")
        return real(self, *args, **kw)

    monkeypatch.setattr(Ledger, "move_job", busy)
    st = await _yes(w)
    [row] = _rows(w)
    assert (broke, st.status, row["state"], job_hold(row), len(_submits(w))) == (
        [True], "needs_confirmation", "refused", 0.0, 0), st
    assert "another process holds the ledger" in st.notice and not w.exchange.boxes, st
    st = await _yes(w)
    assert (st.status, len(_submits(w)), len(_rows(w))) == ("provisioning", 1, 2) and st.block_job_id, st


@pytest.mark.parametrize("then", ["look", "stop"])
async def test_a_server_that_ended_before_its_job_s_script_was_written_submitted_nothing(w, monkeypatch, then):
    """The job had its mailbox, and its script, which is on the row before a submit goes, was never there."""
    async def never(app, job):
        return sched_jobs.JobSubmit("not_sent", "login_busy", why="busy")

    with monkeypatch.context() as m:
        m.setattr(node_job, "submit", never)
        await _yes(w)
    row = _row(w)
    ledger_of(w.app).update_job(row["id"], state="reserved")
    assert (row["mailbox"] is not None, row["script_path"], len(_submits(w))) == (True, None, 0)
    w2 = _later(w)
    if then == "look":
        asked = await bring_up._ensure_endpoint_up(w2.app)
        assert asked.status == "needs_confirmation" and "earlier hpc-bridge session" not in asked.notice, asked
    else:
        st = await stopping._stop_endpoint(w2.app)
        assert (st.status, st.spend_stopped) == ("down", True), st
    row = _row(w2)
    assert (row["state"], job_hold(row), len(_submits(w2))) == ("refused", 0.0, 0), row


@pytest.mark.slow
@pytest.mark.parametrize("beside", [False, True])
async def test_a_later_server_s_stop_gives_back_what_a_server_never_came_to_submit(w, beside):
    """Beside a job it ends too: `down` holds nothing of any of them, and bills nothing of what was never submitted."""
    if beside:
        await _yes(w)
        w = _later(w)
    w.exchange.mailbox_fails = "no route to the exchange"
    st = await _yes(w, walltime="00:30:00")
    if beside:                         # it is asked about the block beside it first
        assert st.status == "needs_confirmation", st
        st = await _yes(w, walltime="00:30:00")
    assert (st.status, len(_submits(w)), len(_live(w))) == ("provisioning", int(beside), 1 + beside), st
    w2 = _later(w)
    st = await stopping._stop_endpoint(w2.app)
    assert (st.status, st.spend_stopped, _live(w2)) == ("down", True, []), _rows(w2)
    assert sum(job_hold(r) for r in _rows(w2)) == sum(r["charged"] or 0.0 for r in _rows(w2)) == 0.0, _rows(w2)


@pytest.mark.parametrize("hours", [0, 3])
async def test_what_a_server_never_came_to_submit_is_given_back_by_the_first_spend_question(w, monkeypatch, hours):
    """The question before a command reads the ledger alone. What it finds is no block that may have run, also for one
    asked again when a block of that walltime would be over."""
    _both_clocks(monkeypatch)
    w.exchange.mailbox_fails = "no route to the exchange"
    assert (await _yes(w)).status == "provisioning"
    w2 = _later(w)
    for _ in range(1 + bool(hours)):
        asked = await _sh(w2, "hostname")
        assert asked.phase == "needs_confirmation", asked
        w2.clock.advance(hours * HOUR)
    row = _row(w2)
    assert (row["state"], job_hold(row), row["charged"], len(_submits(w2))) == ("refused", 0.0, 0.0, 0), row


@pytest.mark.slow
@pytest.mark.parametrize("cancel", ["goes", "is refused"])
async def test_a_stop_with_nothing_connected_reaches_the_block_on_record(w, monkeypatch, cancel):
    await _up(w)
    native = _row(w)["native_id"]
    w2 = _later(w)
    w2.app.state = EndpointState()   # before its first connect
    if cancel == "is refused":
        real = sched_channel._login

        async def login(app, cmd, *a, **kw):
            if "qdel" in cmd or "scancel" in cmd:
                raise ConnectionError("the login shape did not answer")
            return await real(app, cmd, *a, **kw)

        monkeypatch.setattr(sched_channel, "_login", login)
        monkeypatch.setattr(counterpart_driver, "RELEASE_S", 0.2)
    st = await stopping._stop_endpoint(w2.app)
    listed = w.sched.job(native)["state"] in ("PENDING", "RUNNING")
    open_ = ledger_of(w2.app).open_blocks(EID)
    if cancel == "goes":
        assert (st.status, st.spend_stopped, listed, open_) == ("down", True, False, []), st
    else:
        assert st.status == "draining" and st.spend_stopped is not True and listed and open_, st
    assert native in st.notice


@pytest.mark.slow
@pytest.mark.parametrize("call", ["a stop", "a stop that reaches nothing", "a teardown"])
async def test_with_nothing_connected_a_live_session_s_block_does_not_hide_a_gone_one_s(w, monkeypatch, call):
    """Two blocks on one endpoint: the server of the first is gone, that of the second runs on."""
    def is_server(it, pid, alive):
        it.app.batch_owner = me = Owner(host=Owner.here().host, pid=pid)
        monkeypatch.setattr(earlier, "_me", lambda: me)
        ledger_of(it.app).pid_alive = lambda p: p in alive

    is_server(w, 1111, {1111})
    first = (await _yes(w)).block_job_id
    w2 = _later(w, first_gone=False)
    is_server(w2, 2222, {2222})
    await bring_up._ensure_endpoint_up(w2.app)
    second = (await _yes(w2, walltime="00:30:00")).block_job_id
    assert second not in (None, first)
    w3 = _later(w2, first_gone=False)
    is_server(w3, 3333, {2222, 3333})
    w3.app.state = EndpointState()
    if call == "a stop that reaches nothing":
        async def unknown(app, recs):
            return None, None, "the record does not say how to reach it"
        monkeypatch.setattr(earlier, "_facility", unknown)
    st = await (stopping._teardown_endpoint if call == "a teardown" else stopping._stop_endpoint)(w3.app)
    assert st.status == "draining" and st.spend_stopped is not True, st
    assert first in st.notice and second in st.notice, st.notice
    ended = "CANCELLED" if call == "a stop" else "PENDING"
    assert [w.sched.job(j)["state"] for j in (first, second)] == [ended, "PENDING"]
    if call == "a stop":
        assert "NOT confirmed" not in st.notice and f"released {first}" in st.notice, st.notice
        assert [b["job"] for b in earlier._records(w3.app, EID)[0]] == [second]


@pytest.mark.slow
async def test_the_whole_charge_of_a_block_taken_over_is_counted_once(w):
    await _up(w)
    old = _row(w)
    w.clock.advance(600)
    w2 = _later(w)
    await bring_up._ensure_endpoint_up(w2.app)
    assert (await _yes(w2)).status == "up"
    w.clock.advance(600)
    w.sched.set(old["native_id"], elapsed=1200, billing=1)
    st = await stopping._stop_endpoint(w2.app)
    assert (st.status, st.spend_stopped) == ("down", True), st
    rows = {j["id"]: j for j in _rows(w2)}
    was, now = rows.pop(old["id"]), rows.popitem()[1]
    assert not rows and was["state"] == "refused" and not was["charged"], (was, now)
    assert now["native_id"] == old["native_id"] and now["state"] not in JOB_LIVE, now
    assert now["charged"] == pytest.approx(1200 / HOUR, abs=1e-5), now   # the queue bills 1 unit an hour for its node


@pytest.mark.slow
@pytest.mark.parametrize("own", [True, False])
async def test_a_stop_leaves_another_live_session_s_block_alone_and_never_says_down(pbs, own):
    theirs = (await _yes(pbs)).block_job_id
    w2 = _later(pbs, first_gone=False)
    if own:
        mine = (await _yes(w2)).block_job_id
        assert mine != theirs and len(_submits(pbs)) == 2
    st = await stopping._stop_endpoint(w2.app)
    assert (st.status, st.spend_stopped, st.block_job_id) == ("draining", False, theirs), st
    assert pbs.sched.job(theirs)["state"] == "PENDING"
    assert [b["row"] for b in ledger_of(w2.app).open_blocks(EID)] == [
        j["id"] for j in _rows(w2) if j["native_id"] == theirs]
    if own:
        assert pbs.sched.job(mine)["state"] == "CANCELLED" and mine in st.notice


async def _reserved_only(w, monkeypatch, why) -> dict:
    """A yes whose block never came to a submit, and its server ended."""
    if why == "mailbox":
        w.exchange.mailbox_fails = "no route to the exchange"
    else:
        async def make_ready(app, *, walltime_s):
            return stewards.Ready("installing", why="uv is fetching Python")

        monkeypatch.setattr(stewards, "make_ready", make_ready)
    await _yes(w)
    row = _row(w)
    assert (row["state"], row["mailbox"], row["script_path"], len(_submits(w))) == ("reserved", None, None, 0), row
    return row


@pytest.mark.parametrize("why", ["mailbox", "installing"])
@pytest.mark.parametrize("end", ["stop", "teardown"])
async def test_a_block_that_never_came_to_a_submit_costs_nothing_once_its_server_is_gone(w, monkeypatch, why, end):
    """No connect looked at the record before the stop: the ledger alone proves that there was no job."""
    row = await _reserved_only(w, monkeypatch, why)
    w2 = _later(w)
    _deletes(w2)
    st = await (stopping._stop_endpoint if end == "stop" else stopping._teardown_endpoint)(w2.app)
    assert st.status == "down", st
    row = ledger_of(w2.app).job(row["id"])
    assert (row["state"], row["charged"], job_hold(row)) == ("refused", 0.0, 0.0), row
    env = ledger_of(w2.app).envelope(row["envelope_id"])
    assert (env["state"], env["cap"]) == ("closed", 0.0), env
    assert not ledger_of(w2.app).open_blocks(EID)


async def test_a_block_no_record_says_is_a_job_of_ours_is_still_charged_and_named(w, monkeypatch):
    """A block that an older hpc-bridge had the endpoint start leaves the same row: its job is not known, and may have
    billed, or still bill."""
    row = await _reserved_only(w, monkeypatch, "mailbox")
    w2 = _later(w)
    with ledger_of(w2.app)._tx() as c:
        c.execute("update block set row = null")
    st = await stopping._stop_endpoint(w2.app)
    row = ledger_of(w2.app).job(row["id"])
    assert (st.status, row["state"], row["charged"]) == ("draining", "done", row["worst_case"]), (st, row)
    assert st.spend_stopped is False and "a block that an older hpc-bridge asked for" in st.notice
    assert ledger_of(w2.app).open_blocks(EID)                              # …until a teardown, or its latest end
    _deletes(w2)
    st = await stopping._teardown_endpoint(w2.app)
    assert (st.status, st.spend_stopped, st.block_job_id) == ("draining", None, None), st
    assert "its job id is not on record" in st.notice and "nothing here confirmed that" in st.notice, st.notice
    assert w2.app.state.endpoint_id is None and not ledger_of(w2.app).open_blocks(EID), st


def _older(w):
    """Job 990 on record: a block that an older version had the endpoint start, for a server that has ended."""
    led = ledger_of(w.app)
    led.record_block(EID, "1", facility="f", entry=None, mep=False, scheduler=w.kind, uec_hash="h", partition="main",
                     account=None, walltime_s=HOUR, session="older", owner_host=Owner.here().host,
                     owner_pid=owner_of(w.app).pid + 1, owner_start=None, owner_ns=earlier._me_ns(),
                     owner_machine=earlier._machine_id())
    led.block_up(EID, "1", "990")
    led.pid_alive = lambda p: p == owner_of(w.app).pid
    return led


async def _torn_down_unwatched(w, monkeypatch):
    """A teardown that ended after its call no longer waited for it."""
    deletes, slow = w.app.facility.teardown, asyncio.Event()

    async def teardown(eid, **kw):
        await slow.wait()
        return await deletes(eid, **kw)

    w.app.facility.teardown = teardown
    monkeypatch.setattr(config, "teardown_wait_s", lambda: 0.2)
    assert (await stopping._teardown_endpoint(w.app)).status == "tearing_down"
    slow.set()
    await asyncio.wait_for(asyncio.shield(w.app.teardown_task), 20)


@pytest.mark.slow
async def test_an_older_version_s_block_is_named_by_its_job_and_nothing_says_that_it_ended(w, monkeypatch):
    """Its record has the job, and no row of hpc-bridge's own: the question names it, and a stop ends this session's
    block alone, sends nothing for the other and is never `down` beside it. A teardown sends nothing for it either: its
    answer names the job once more, for the user to look at, also where the call that started it no longer waited."""
    led = _older(w)
    asked = await bring_up._ensure_endpoint_up(w.app)
    assert asked.status == "needs_confirmation" and "An older hpc-bridge's block job 990" in asked.notice, asked
    mine = (await _yes(w)).block_job_id
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, st.spend_stopped, st.block_job_id) == ("draining", False, "990"), st
    assert w.sched.job(mine)["state"] == "CANCELLED" and f"released {mine}" in st.notice
    assert _cancels(w) and not any("990" in arg for call in _cancels(w) for arg in call), _cancels(w)
    assert [(b["request"], b["job"]) for b in led.open_blocks(EID)] == [("1", "990")]
    _deletes(w)
    await _torn_down_unwatched(w, monkeypatch)
    st = await stopping._teardown_endpoint(w.app)
    assert (st.status, st.spend_stopped, st.block_job_id) == ("draining", None, "990"), st
    assert "nothing here confirmed that" in st.notice and "endpoint fully torn down" in st.notice, st.notice
    assert not any("990" in arg for call in _cancels(w) for arg in call), _cancels(w)
    assert w.app.state.endpoint_id is None and not led.open_blocks(EID), st


@pytest.mark.slow
@pytest.mark.parametrize("older", [True, False])
@pytest.mark.parametrize("seen", ["by its call", "by the next call"])
async def test_a_teardown_that_could_not_read_the_older_blocks_record_never_says_down(w, monkeypatch, older, seen):
    """Whether an older version's block is still up is not known then: the answer says so, once, and the next call reads
    the record again, which that teardown left open."""
    if older:
        _older(w)
    gone, busy, real = _deletes(w), [], earlier._records
    deletes = w.app.facility.teardown

    async def teardown(eid, **kw):
        busy.append("one read")
        return await deletes(eid, **kw)

    def records(app, eid=None):
        if busy:
            busy.clear()
            return [], "LedgerBusy: another process holds the ledger"
        return real(app, eid)

    w.app.facility.teardown = teardown
    monkeypatch.setattr(earlier, "_records", records)
    if seen == "by the next call":
        await _torn_down_unwatched(w, monkeypatch)
    st = await stopping._teardown_endpoint(w.app)
    assert (st.status, st.spend_stopped, gone, w.app.state.endpoint_id) == ("draining", None, [EID], None), st
    lists = "qstat -u $USER" if w.kind == "pbs" else "squeue -u $USER"
    assert "could not be read (LedgerBusy" in st.notice and f"`{lists}`" in st.notice, st.notice
    assert "endpoint fully torn down" in st.notice, st.notice
    st = await stopping._teardown_endpoint(w.app)
    assert (gone, "could not be read" in st.notice) == ([EID], False), st
    if older:
        assert st.status != "down" and st.spend_stopped is not True and "990" in st.notice, st
    else:
        assert st.status == "down", st


async def test_a_stop_with_no_block_on_the_endpoint_is_down_and_sends_no_cancel(w):
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, st.spend_stopped, st.block_job_id) == ("down", True, None), st
    assert not _cancels(w) and not _submits(w)


# ---- a long queue ----------------------------------------------------------------------------------------------------

async def _let_go(w, monkeypatch, how):
    """A block in the queue that was let go of: by a stop whose cancel did not go, or by its server, which ended. The
    session it is asked about in."""
    _both_clocks(monkeypatch)
    monkeypatch.setattr(counterpart_driver, "RELEASE_S", 0.2)
    st = await _yes(w)
    if how == "its server ended":
        w = _later(w)
        assert (await bring_up._ensure_endpoint_up(w.app)).status == "needs_confirmation"
    else:
        w.no_cancel = [True]
        _kill_logins(monkeypatch, lambda cmd: "unsent" if w.no_cancel[0] and ("scancel" in cmd or "qdel" in cmd) else "")
        assert (await stopping._stop_endpoint(w.app)).status == "draining"
        w.no_cancel[0] = False
    w.clock.advance(3 * HOUR)
    return w, st.block_job_id


LET_GO = pytest.mark.parametrize("how", ["its server ended", "a stop's cancel did not go"])


@pytest.mark.slow
@LET_GO
@pytest.mark.parametrize("look", ["a status", "an ask", "a stop's own", "a reading that failed"])
async def test_a_block_let_go_of_is_held_for_as_long_as_it_is_listed(w, monkeypatch, how, look):
    """Its walltime, and more, after it was let go of it waits in the queue as before, and can start any time."""
    w, native = await _let_go(w, monkeypatch, how)
    [row] = _rows(w)
    if look == "a status":
        st = await core._status(w.app, row["envelope_id"])
        assert st.envelope.committed > 1.04 and native in st.notice, st
    elif look == "an ask":
        st = await bring_up._ensure_endpoint_up(w.app)
        assert st.status == "needs_confirmation" and native in st.notice, st
    elif look == "a reading that failed":
        w.sched.knob(down=[*READS, "scancel", "qdel"])
        await core._status(w.app, row["envelope_id"])
        st = await stopping._stop_endpoint(w.app)
        assert (st.status, bool(st.spend_stopped)) == ("draining", False) and native in st.notice, st
        w.sched.knob(down=[])
    [row] = _rows(w)
    assert row["state"] in JOB_LIVE and job_hold(row) > 1.04, row
    w.sched.knob(cancel_lag=10_000)
    w.sched.set(native, state="RUNNING", start_time=w.clock.t)
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, bool(st.spend_stopped)) == ("draining", False) and native in st.notice, st
    w.sched.knob(cancel_lag=0)
    w.sched.set(native, state="CANCELLED", end_time=w.clock.t, cancel_reads=0)
    monkeypatch.setattr(counterpart_driver, "RELEASE_S", 20.0)   # (this one is to find it ended, on a busy machine too)
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, st.spend_stopped, len(_submits(w))) == ("down", True, 1), st


@pytest.mark.slow
@LET_GO
async def test_a_yes_hours_later_takes_the_block_that_still_waits(w, monkeypatch, how):
    w, native = await _let_go(w, monkeypatch, how)
    st = await _yes(w)
    assert (st.status, st.block_job_id, len(_submits(w))) == ("provisioning", native, 1), st
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, st.spend_stopped) == ("down", True), st
    assert w.sched.job(native)["state"] == "CANCELLED"


@pytest.mark.slow
async def test_a_block_that_is_ending_is_named_and_never_taken(w, monkeypatch):
    """The cancel went, and the scheduler lists the job while it ends: a block of the next yes is a new one, and the
    question says so first."""
    monkeypatch.setattr(counterpart_driver, "RELEASE_S", 0.2)
    await _up(w)
    [native] = [r["native_id"] for r in _rows(w)]
    w.sched.knob(cancel_lag=10_000)
    assert (await stopping._stop_endpoint(w.app)).status == "draining"
    st = await _yes(w)
    assert (st.status, len(_submits(w))) == ("needs_confirmation", 1) and native in st.notice, st
    st = await _yes(w)
    assert (st.status, len(_submits(w))) == ("provisioning", 2) and st.block_job_id not in (None, native), st
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, bool(st.spend_stopped)) == ("draining", False) and native in st.notice, st


@pytest.mark.slow
@LET_GO
async def test_a_block_let_go_of_that_is_listed_no_more_is_over(w, monkeypatch, how):
    """Neither the live listing nor the accounting has it: ended, unconfirmed, and what it may have billed is held."""
    w, native = await _let_go(w, monkeypatch, how)
    w.sched.set(native, state="CANCELLED", end_time=w.clock.t)
    w.sched.knob(no_history=True, hide_sacct=[native], hide_squeue=[native])
    [row] = _rows(w)
    await core._status(w.app, row["envelope_id"])
    [row] = _rows(w)
    assert row["state"] == "ended" and job_hold(row) > 1.04, row
    st = await stopping._stop_endpoint(w.app)
    assert st.status == "down", st


# ---- its deadline ----------------------------------------------------------------------------------------------------

async def _one_over(w, **said) -> str:
    """A first block of the session, approved, run and at the end of its walltime: its job."""
    await _up(w, **said)
    [native] = [r["native_id"] for r in _rows(w)]
    w.exchange.dead.update(w.exchange.nodes)
    w.clock.advance(HOUR)
    w.sched.set(native, state="TIMEOUT", end_time=w.clock.t)
    _ran(w, native, 3600)
    w.app.shapes["compute"].block.driver.woke()
    assert (await bring_up._ensure_endpoint_up(w.app)).status == "needs_confirmation"
    return native


def _iso(at) -> float:
    return datetime.datetime.fromisoformat(at).timestamp()


def _said_deadline(row) -> int:
    """When the job of `row` ends its node program at the latest."""
    [at] = re.findall(r"--deadline (\d+) --mailbox", Path(row["script_path"]).read_text())
    return int(at)


@pytest.mark.slow
@pytest.mark.parametrize("hours,wall", [(20, "12:00:00"), (22, "04:00:00"), (24.5, "01:00:00")])
async def test_a_later_block_runs_on_its_own_yes(w, monkeypatch, hours, wall):
    """An earlier block's yes opened the session's budget most of a day ago: this one's has its own day."""
    _both_clocks(monkeypatch)
    await _one_over(w)
    w.clock.advance((hours - 1) * HOUR)
    asked = await bring_up._ensure_endpoint_up(w.app, walltime=wall)
    assert asked.status == "needs_confirmation", asked
    st = await _yes(w, walltime=wall)
    assert (st.status, len(_submits(w))) == ("provisioning", 2), st
    own = time.time() + 24 * HOUR + int(wall[:2]) * HOUR
    [first, row] = _rows(w)
    assert row["envelope_id"] == first["envelope_id"] == asked.envelope.envelope_id, "one budget of the session's"
    budget = await core._status(w.app, row["envelope_id"])
    for at in (_iso(asked.envelope.deadline), row["deadline"], _said_deadline(row), _iso(budget.envelope.deadline)):
        assert at == pytest.approx(own, abs=60), (at - own) / HOUR
    assert first["deadline"] < own - 10 * HOUR   # the job that ran keeps the one it was submitted with


@pytest.mark.slow
async def test_a_shorter_block_leaves_the_budget_its_later_deadline(w):
    await _one_over(w, walltime="12:00:00")
    before = ledger_of(w.app).envelopes()[0]["deadline"]
    assert (await _yes(w, walltime="01:00:00")).status == "provisioning"
    [_, row] = _rows(w)
    assert row["deadline"] < before - 10 * HOUR and ledger_of(w.app).envelopes()[0]["deadline"] == before


@pytest.mark.slow
@pytest.mark.parametrize("in_h", [0.5, 3, 48])
async def test_a_block_in_a_budget_of_the_session_s_jobs_leaves_that_budget_its_deadline(w, in_h):
    """What the user approved the jobs' budget until stands (`at_deadline` acts then); the block has its own yes."""
    led, until = ledger_of(w.app), time.time() + in_h * HOUR
    e = governance.block_budget(w.app, {"partition": "capacity", "walltime": "01:00:00"}, "a")
    led.add_envelope("env-00000000feed", facility=governance.facility_key(w.app), account=None, unit=e.price.unit,
                     cap=1000.0, deadline=until, approved_by=w.app.session_token, owner=Owner.here())
    st = await bring_up._ensure_endpoint_up(w.app, partition="capacity", walltime="01:00:00")
    assert (st.status, st.envelope.deadline) == ("needs_confirmation", governance.iso_utc(until)), st
    assert ("past that budget's deadline" in st.notice) == (in_h < 25), st.notice   # …and the question says so
    st = await _yes(w)
    row = _row(w)
    assert (st.status, row["envelope_id"], len(_submits(w))) == ("provisioning", "env-00000000feed", 1), st
    assert led.envelope("env-00000000feed")["deadline"] == until
    for at in (row["deadline"], _said_deadline(row)):
        assert at == pytest.approx(time.time() + 25 * HOUR, abs=60)


@pytest.mark.slow
@pytest.mark.parametrize("kind,queued_h,words", [
    ("slurm", 24.5, "before it started"),    # Slurm takes a job out of the queue once it cannot end in time
    ("pbs", 25.5, "as soon as it started"),  # elsewhere it starts, and its node program ends it
    ("pbs", 24.5, "before its walltime was over")])
async def test_a_block_that_waited_past_its_deadline_says_so(tmp_path, monkeypatch, kind, queued_h, words):
    _both_clocks(monkeypatch)
    w = _world(kind, tmp_path)
    native = (await _yes(w)).block_job_id
    w.clock.advance(queued_h * HOUR)
    if kind == "slurm":
        w.sched.set(native, state="DEADLINE", end_time=w.clock.t)
    else:
        w.exchange.start(w, hosts=HOSTS[:1], native=native)
        for _ in range(4):
            w.clock.advance(HOUR / 4)
            w.exchange.tick()
        assert w.sched.job(native)["state"] == "COMPLETED"
    w.app.shapes["compute"].block.driver.woke()
    st = await bring_up._ensure_endpoint_up(w.app)
    assert (st.status, len(_submits(w))) == ("needs_confirmation", 1), st
    assert native in st.notice and "deadline" in st.notice and words in st.notice, st


# ---- what the answers say of the block -------------------------------------------------------------------------------

@pytest.mark.slow
async def test_a_refusal_says_queued_warm_or_gone_as_the_job_is(w):
    """Every answer that names the session's block by its runtime alone (`sched_jobs.session_block`)."""
    native = (await _yes(w)).block_job_id
    assert sched_jobs.session_block(w.app, EID) == {"block_state": "provisioning", "block_job_id": native}
    assert (calls._standing_block(w.app, "compute"), calls._standing_job(w.app.shapes["compute"])) == (
        "provisioning", native)
    w.exchange.start(w, hosts=HOSTS[:1], native=native)
    assert (await bring_up._ensure_endpoint_up(w.app)).status == "up"
    assert sched_jobs.session_block(w.app, EID) == {"block_state": "warm", "block_job_id": native}
    w.exchange.dead.update(w.exchange.nodes)
    w.sched.set(native, state="COMPLETED")
    await w.app.shapes["compute"].block.driver.advance(force=True)
    assert sched_jobs.session_block(w.app, EID) == {"block_state": "cold", "block_job_id": None}


@pytest.mark.slow
async def test_a_stop_waits_for_a_running_command_and_says_what_ending_the_job_would_do(w):
    await _up(w)
    native = _row(w)["native_id"]
    out = await commands._run_shell(w.app, "sleep 20", agent_call=True, sync_wait=0.1)
    assert out.phase == "running", out
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, st.block_state, st.block_job_id, st.spend_stopped) == ("up", "warm", native, False), st
    assert not _cancels(w) and "relaunch" not in st.notice, st


@pytest.mark.slow
async def test_a_stop_of_a_block_whose_job_has_ended_says_it_ended(w):
    await _up(w)
    native = _row(w)["native_id"]
    w.clock.advance(600)
    w.sched.set(native, state="COMPLETED", end_time=w.clock.t)
    _ran(w, native, 600)
    await governance.tick(w.app)
    row = _row(w)
    assert row["state"] not in JOB_LIVE and row["charged"] > 0, row
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, st.spend_stopped, len(_cancels(w))) == ("down", True, 0), st
    assert native in st.notice and "not submitted" not in st.notice, st


@pytest.mark.slow
@pytest.mark.parametrize("sync_wait,named", [(0.1, "compute-1"), (20.0, "default")], ids=["a handle", "a call"])
async def test_a_stop_names_a_command_that_reached_the_block_after_it_had_looked(w, monkeypatch, tmp_path, sync_wait,
                                                                                named):
    await _up(w)
    real, mark, calls = counterpart_driver.release, tmp_path / "mark", []

    async def release(*a, **kw):
        calls.append(asyncio.create_task(commands._run_shell(
            w.app, f"touch {mark}; sleep 60", agent_call=True, sync_wait=sync_wait)))
        while not mark.exists():
            await asyncio.sleep(0.02)
        if sync_wait < 1:
            await calls[0]
        freed = await real(*a, **kw)
        for node in w.exchange.nodes.values():
            kill(node)
        return freed

    monkeypatch.setattr(counterpart_driver, "release", release)
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, st.spend_stopped, len(_cancels(w))) == ("down", True, 1), st
    assert named in st.notice and "while it was being released" in st.notice, st
    out = await calls[0]
    out = await _polled(w, out.task_id) if out.phase == "running" else out
    assert out.exit_code != 0 and ("stop" in out.notice or "cancelled" in out.notice), out


@pytest.mark.slow
async def test_a_stop_names_no_command_that_ended_by_itself(w, monkeypatch):
    await _up(w)
    real, said = counterpart_driver.release, []

    async def release(*a, **kw):
        said.append(await _sh(w, "echo one"))
        return await real(*a, **kw)

    monkeypatch.setattr(counterpart_driver, "release", release)
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, said[0].exit_code) == ("down", 0), (st, said)
    assert "while it was being released" not in st.notice, st


# ---- a command that is cancelled -------------------------------------------------------------------------------------

def _by_posix_session(node, session=None, groups=None, slice_idx=None, by=None):
    """`Node._marked` on a machine without /proc: what the commands started that left their process group (as `timeout`
    does), found by the POSIX session it is still in."""
    with node._lock:
        leaders = {c.proc.pid for c in node.commands.values() if session is None or c.session == session}
        groups = {c.proc.pid for c in node._groups()} if groups is None else groups
    found = []
    for pid in map(int, subprocess.run(["ps", "-axo", "pid="], capture_output=True, text=True).stdout.split()):
        try:
            if os.getsid(pid) in leaders and os.getpgid(pid) not in groups:
                found.append(pid)
        except OSError:
            pass
    return counterpart.Scan(found, 0, 0)


@pytest.mark.slow
@pytest.mark.parametrize("ignores_term", [False, True])
async def test_a_client_s_cancel_ends_the_command_and_leaves_the_block(w, monkeypatch, tmp_path, ignores_term):
    monkeypatch.setattr(counterpart_driver, "KILL_AFTER_S", 0.3)
    if not os.path.isdir("/proc"):
        monkeypatch.setattr(counterpart.Node, "_marked", _by_posix_session)
    await _up(w)
    assert (await _sh(w, "cd /tmp")).phase == "complete"
    beat = tmp_path / "beat"
    trap = "trap '' TERM; " if ignores_term else ""
    loop = f"{trap}for i in $(seq 400); do date +%s%N > {beat}; sleep 0.05; done"
    call = asyncio.create_task(commands._run_shell(w.app, f"bash -c {shlex.quote(loop)}", agent_call=True))
    for _ in range(200):
        if beat.exists():
            break
        await asyncio.sleep(0.05)
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    (tid, handle), = w.app.tasks.items()
    assert (handle.client_cancelled, handle.stop) == (True, "block")
    for _ in range(100):
        got = await commands._poll_task(w.app, tid, wait=0.2)
        if got.phase != "running":
            break
    assert got.phase != "running" and got.exit_code not in (0, None), got
    await asyncio.sleep(0.1)          # a `date` already started as the kill came may still write its line
    last = beat.read_text()
    await asyncio.sleep(0.3)
    assert beat.read_text() == last   # nothing of it runs on
    out = await _sh(w, "pwd -P")
    assert (out.phase, out.stdout.strip()) == ("complete", os.path.realpath("/tmp")), out
    assert not _cancels(w) and _row(w)["state"] in JOB_LIVE


# ---- a command whose block ended -------------------------------------------------------------------------------------

def _looks(w, monkeypatch):
    """The looks for what a command left, over the login shape: each one's time, and how many are still to fail."""
    real, seen = sched_channel._login, types.SimpleNamespace(at=[], fail=0)

    async def login(app, cmd, *a, **kw):
        if "HPCB_LEFT_BEGIN" in cmd:
            seen.at.append(time.monotonic())
            if seen.fail > 0:
                seen.fail -= 1
                raise ConnectionError("the login shape did not answer")
        return await real(app, cmd, *a, **kw)

    monkeypatch.setattr(sched_channel, "_login", login)
    return seen


async def _dead_with_a_command(w, command, *, until=None):
    """A command sent to a node that then dies with its job: its poll handle. `until` is a file it makes."""
    out = await commands._run_shell(w.app, command, agent_call=True, sync_wait=0.1)
    assert out.phase == "running", out
    for _ in range(200):
        if until is None or until.exists():
            break
        await asyncio.sleep(0.02)
    w.exchange.dead.update(w.exchange.nodes)
    return out.task_id


async def _seen(mark) -> None:
    """A command has begun: the file it makes is there."""
    for _ in range(300):
        if mark.exists():
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"{mark} is not there")


async def _polled(w, tid, n=200):
    for _ in range(n):
        got = await commands._poll_task(w.app, tid, wait=0.2)
        if got.phase != "running":
            return got
    raise AssertionError(got)


@pytest.mark.slow
async def test_a_result_written_before_the_job_ended_is_read_after_it(w, monkeypatch, tmp_path):
    await _up(w)
    looks = _looks(w, monkeypatch)
    mark = tmp_path / "mark"
    tid = await _dead_with_a_command(w, f"touch {mark}; sleep 0.5; echo the-result; exit 3", until=mark)
    await asyncio.sleep(1.0)   # the command has ended, the node cannot say so, and the scheduler still lists the job
    got = await commands._poll_task(w.app, tid, wait=0.2)
    assert got.phase == "running" and not looks.at, got
    said = time.monotonic()
    w.sched.set(_row(w)["native_id"], state="FAILED")
    got = await _polled(w, tid)
    assert (got.phase, got.exit_code, got.stdout.strip()) == ("complete", 3, "the-result"), got
    assert looks.at and min(looks.at) >= said


@pytest.mark.slow
async def test_a_look_that_failed_proves_nothing(w, monkeypatch, tmp_path):
    await _up(w)
    looks = _looks(w, monkeypatch)
    looks.fail = 3
    mark = tmp_path / "mark"
    tid = await _dead_with_a_command(w, f"touch {mark}; sleep 0.2; echo the-result", until=mark)
    await asyncio.sleep(0.6)
    w.sched.set(_row(w)["native_id"], state="FAILED")
    got = await _polled(w, tid)
    assert (got.phase, got.exit_code, got.stdout.strip()) == ("complete", 0, "the-result"), got
    assert len(looks.at) == 4


@pytest.mark.slow
async def test_a_command_that_left_no_result_is_lost_after_one_good_look(w, monkeypatch, tmp_path):
    await _up(w)
    looks = _looks(w, monkeypatch)
    looks.fail = 1
    mark = tmp_path / "mark"
    tid = await _dead_with_a_command(w, f"touch {mark}; sleep 30", until=mark)
    w.sched.set(_row(w)["native_id"], state="FAILED")
    got = await _polled(w, tid)
    assert (got.phase, got.exit_code, got.block_state) == ("failed", None, "cold"), got
    assert len(looks.at) == 2


@pytest.mark.slow
async def test_a_command_whose_block_ended_holds_no_stop(w, monkeypatch, tmp_path):
    await _up(w)
    looks = _looks(w, monkeypatch)
    looks.fail = 10**6
    mark = tmp_path / "mark"
    tid = await _dead_with_a_command(w, f"touch {mark}; sleep 30", until=mark)
    w.sched.set(_row(w)["native_id"], state="FAILED")
    await w.app.shapes["compute"].block.driver.advance(force=True)
    got = await commands._poll_task(w.app, tid, wait=0.2)
    assert (got.phase, got.block_state) == ("running", "cold"), got   # not lost: no look has worked
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, st.spend_stopped, len(_cancels(w))) == ("down", True, 0), st


@pytest.mark.slow
@pytest.mark.parametrize("server", ["the same", "a later one"])
async def test_the_look_for_a_result_ends_with_the_endpoint(w, monkeypatch, tmp_path, server):
    """A login command of a session that has no endpoint would stand one up: the look sends none."""
    await _up(w)
    looks = _looks(w, monkeypatch)
    looks.fail = 10**6
    mark = tmp_path / "mark"
    out = await commands._run_shell(w.app, f"touch {mark}; sleep 30", agent_call=True, sync_wait=0.5)
    w.exchange.dead.update(w.exchange.nodes)
    w.sched.set(_row(w)["native_id"], state="FAILED")
    tid = out.task_id
    if server != "the same":
        await w.app.reconciler.close()
        w, tid = _later(w), out.globus_task_id
    unbound: list[str] = []
    _kill_logins(monkeypatch, lambda cmd: w.app.state.endpoint_id is None and (unbound.append(cmd) or "unsent"))
    _deletes(w)
    for _ in range(100):
        assert (await commands._poll_task(w.app, tid, wait=0.05)).phase == "running"
        if looks.at:
            break
    st = await stopping._teardown_endpoint(w.app)
    assert st.status == "down", st
    for _ in range(200):
        if not w.app.reconciler.running("session-block-command"):
            break
        await asyncio.sleep(0.02)
    assert not w.app.reconciler.running("session-block-command") and not unbound, unbound


# ---- near its walltime -----------------------------------------------------------------------------------------------

async def test_what_is_left_of_a_block_is_counted_from_when_the_scheduler_started_it(w):
    """Not from when its node program did, which may be much later."""
    st = await _up(w)
    _aged(w, st.block_job_id, 3500)
    await governance.tick(w.app)
    left = w.app.shapes["compute"].block.driver.remaining_s()
    assert left == pytest.approx(100, abs=10)


async def test_no_command_is_started_on_a_block_about_to_reach_its_walltime(w, tmp_path):
    st = await _up(w)
    _aged(w, st.block_job_id, HOUR - 10)
    await governance.tick(w.app)
    mark = tmp_path / "mark"
    out = await _sh(w, f"touch {mark}")
    assert (out.phase, out.exit_code, mark.exists()) == ("failed", None, False), out
    assert "walltime" in out.notice, out


@pytest.mark.slow
@pytest.mark.parametrize("ends", ["walltime", "deadline"])
async def test_a_command_the_block_s_end_cut_says_so(w, monkeypatch, tmp_path, ends):
    """Its exit code alone reads as the command's own failure. The node still answers for it."""
    _both_clocks(monkeypatch)
    st = await _up(w)
    mark, [node] = tmp_path / "mark", w.exchange.nodes.values()
    out = await commands._run_shell(w.app, f"touch {mark}; sleep 60", agent_call=True, sync_wait=0.1)
    await _seen(mark)
    if ends == "deadline":            # it waited most of a day in the queue first
        ledger_of(w.app).update_job(_row(w)["id"], deadline=time.time() + 600)
        node.deadline = w.clock.t + 600
        _aged(w, st.block_job_id, 601)
        node.tick()
    else:
        _aged(w, st.block_job_id, HOUR + 1)
        await governance.tick(w.app)
        node._signal(signal.SIGTERM)  # as the scheduler does to every process of the job
    got = await _polled(w, out.task_id)
    assert (got.phase, got.exit_code) == ("complete", 143), got
    assert ends in (got.notice or "") and "block" in got.notice, got


@pytest.mark.parametrize("ends", ["walltime", "deadline"])
async def test_a_block_whose_scheduler_cannot_be_read_stands_until_it_can_run_no_more(w, monkeypatch, ends):
    """What a daemon with no client stays for (`Core.obligations`): never for good."""
    _both_clocks(monkeypatch)
    await _up(w)
    _kill_logins(monkeypatch, lambda _cmd: True)
    rt = w.app.shapes["compute"]
    if ends == "deadline":
        ledger_of(w.app).update_job(_row(w)["id"], deadline=time.time() + 600)
    left = {"walltime": HOUR, "deadline": 600}[ends]
    for later, stands in ((left - 60, True), (120, False)):
        w.clock.advance(later)
        await rt.block.driver.advance(force=True)
        assert rt.block.driver.gone() is None and warmth.block_stands(w.app, "compute", rt) is stands


@pytest.mark.slow
async def test_a_result_the_block_s_end_cut_says_so_after_it(w, tmp_path):
    """Read from what the command left, once the job and its node are gone."""
    await _up(w)
    mark = tmp_path / "mark"
    tid = await _dead_with_a_command(w, f"touch {mark}; sleep 0.3; exit 143", until=mark)
    await asyncio.sleep(0.6)
    w.sched.set(_row(w)["native_id"], state="TIMEOUT")
    got = await _polled(w, tid)
    assert (got.phase, got.exit_code) == ("complete", 143), got
    said = "walltime" if w.kind == "slurm" else "ended"     # PBS does not say what ended a job
    assert said in (got.notice or "") and "block" in got.notice, got


@pytest.mark.slow
@pytest.mark.parametrize("read", ["while its block goes on", "after its block's end"])
async def test_a_pipeline_whose_reader_stopped_early_is_not_said_to_be_cut(w, tmp_path, read):
    """Under `pipefail` it ends with 141, and nothing is wrong. So does a command whose block ended the reader of its
    output: once the block is over nothing tells the two apart, and both are named."""
    await _up(w)
    mark, does = tmp_path / "mark", "set -o pipefail; seq 100000 | head -1"
    if read == "while its block goes on":
        out = await _sh(w, does)
        assert (out.phase, out.exit_code, out.notice) == ("complete", 141, None), out
        return
    tid = await _dead_with_a_command(w, f"touch {mark}; sleep 0.3; {does}", until=mark)
    await asyncio.sleep(0.6)           # (it ended before its block did)
    w.sched.set(_row(w)["native_id"], state="TIMEOUT")
    got = await _polled(w, tid)
    assert (got.phase, got.exit_code) == ("complete", 141), got
    assert "a pipeline whose reader stopped early" in (got.notice or ""), got
    assert "was ended by a signal" not in got.notice, got


@pytest.mark.slow
@pytest.mark.parametrize("sig, rc", [("TERM", 143), ("HUP", 129)])
@pytest.mark.parametrize("does", ["true; sleep 60", "until false; do sleep 0.05; done"])
async def test_a_command_cut_with_its_node_is_not_said_to_have_ended_by_itself(w, tmp_path, does, sig, rc):
    """The block's end reaches its shell as a TERM, or as a HUP once what started it is gone, and the node is gone
    before anybody asks: what the shell leaves is not the exit code of the last thing it had run."""
    await _up(w)
    mark, [node] = tmp_path / "mark", w.exchange.nodes.values()
    out = await commands._run_shell(w.app, f"touch {mark}; {does}", agent_call=True, sync_wait=0.1)
    await _seen(mark)
    w.exchange.dead.add(node.id)
    pids = _under({c.proc.pid for c in node._groups()})
    if sig == "HUP":   # not to `timeout`: uutils' (Ubuntu 26.04) KILLs its command for it at once, which leaves nothing
        listed = subprocess.run(["ps", "-A", "-o", "pid=,comm="], capture_output=True, text=True, check=True).stdout
        pids -= {int(line.split()[0]) for line in listed.splitlines() if line.endswith("timeout")}
    for pid in pids:
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, getattr(signal, f"SIG{sig}"))
    for _ in range(100):              # what the shell writes as it goes
        if any(rc.stat().st_size for rc in tmp_path.glob("scratch/sessions/default/results/*/rc")):
            break
        await asyncio.sleep(0.02)
    w.sched.set(_row(w)["native_id"], state="TIMEOUT")
    got = await _polled(w, out.task_id)
    assert (got.phase, got.exit_code) == ("complete", rc), got
    said = "walltime" if w.kind == "slurm" else "ended"     # PBS does not say what ended a job
    assert said in (got.notice or "") and "block" in got.notice, got


@pytest.mark.slow
async def test_a_command_ended_by_a_signal_of_its_own_says_nothing_of_the_block(w):
    await _up(w)
    for sig in ("TERM", "KILL"):
        out = await _sh(w, f"kill -{sig} $$")
        assert out.phase == "complete" and out.exit_code == 128 + signal.Signals[f"SIG{sig}"], out
        assert "block" not in (out.notice or ""), out


@pytest.mark.slow
@pytest.mark.parametrize("job", ["still listed", "over"])
async def test_an_idle_release_ended_no_command(w, tmp_path, job):
    """Nothing runs on a block that gives itself back for want of work: a signal ended the command before it."""
    await _up(w)
    [node] = w.exchange.nodes.values()
    out = await commands._run_shell(w.app, f"sleep 0.6; touch {tmp_path / 'mark'}; bash -c 'kill -KILL $$'",
                                    agent_call=True, sync_wait=0.1)
    assert out.phase == "running", out
    w2 = _later(w)                     # nobody read it while the block was up
    await _seen(tmp_path / "mark")
    while not all(c.over.is_set() for c in node.commands.values()):
        await asyncio.sleep(0.02)
    for _ in range(6):       # (a look that cannot read one of the machine's other processes takes the node for busy)
        w.clock.advance(1200)
        node.tick()
        if node.stopped:
            break
    assert node.stopped and node.winding[0] == "idle"
    node._record()
    if job == "over":
        w.exchange.tick()
        assert w.sched.job(_row(w)["native_id"])["state"] == "COMPLETED"
        w.exchange.dead.add(node.id)
    got = await _polled(w2, out.globus_task_id)
    assert (got.phase, got.exit_code, got.notice) == ("complete", 137, None), got


@pytest.mark.slow
@pytest.mark.parametrize("end", ["a stop whose caller went", "a teardown whose cancel did not go",
                                 "a teardown whose cancel may have gone"])
async def test_a_block_whose_end_did_not_come_through_is_not_said_to_be_ending(w, monkeypatch, end):
    """The block goes on as the session's: what ends a later command there is not the end asked for before it, which
    its node knows nothing of."""
    await _up(w)
    with monkeypatch.context() as m:
        if end == "a stop whose caller went":
            there = asyncio.Event()

            async def held(*a, **kw):
                there.set()
                await asyncio.Event().wait()

            m.setattr(sched_channel, "_scancel", held)
            stop = asyncio.create_task(stopping._stop_endpoint(w.app))
            await there.wait()
            stop.cancel()
            await asyncio.wait({stop})
        else:
            if end == "a teardown whose cancel may have gone":
                async def cut(app, ids, **_kw):
                    why = "its login command was cut"
                    return sched_channel.Cancelled(failed=dict.fromkeys(ids, why), text="", error=why, unrun=why,
                                                   maybe_sent=True)

                m.setattr(sched_channel, "_scancel", cut)
            _kill_logins(m, lambda cmd: "unsent" if "scancel" in cmd or "qdel" in cmd else False)
            st = await stopping._teardown_endpoint(w.app)
            assert st.status == "draining", st
    st = await bring_up._ensure_endpoint_up(w.app)
    assert (st.status, st.block_job_id, len(_submits(w))) == ("up", _row(w)["native_id"], 1), st
    out = await _sh(w, "kill -TERM $$")
    assert (out.phase, out.exit_code, out.notice) == ("complete", 143, None), out
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, _row(w)["state"]) == ("down", "cancelled"), st


def _silent_once_it_ended(monkeypatch, w) -> asyncio.Event:
    """The exchange goes silent as the driver asks how the block is: the command's own answer is in hand by then."""
    real, asked = counterpart_driver.NodeBlock._ending, asyncio.Event()

    async def ending(self):
        if not asked.is_set():
            w.exchange.dead.update(w.exchange.nodes)
            asked.set()
        return await real(self)

    monkeypatch.setattr(counterpart_driver.NodeBlock, "_ending", ending)
    return asked


@pytest.mark.slow
async def test_a_command_that_ended_is_not_held_back_by_a_node_gone_silent(w, monkeypatch):
    """Its exit code is here, and only a word on the block was still asked for: `run_shell` said "running" for as long
    as the silence lasted, and a stop was refused for it."""
    monkeypatch.setattr(counterpart_driver, "ENDING_S", 0.5)
    await _up(w)
    _silent_once_it_ended(monkeypatch, w)
    out = await _sh(w, "echo printed; exit 137")
    assert (out.phase, out.exit_code, out.stdout.strip(), out.notice) == ("complete", 137, "printed", None), out
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, _row(w)["state"], len(_cancels(w))) == ("down", "cancelled", 1), st


@pytest.mark.slow
async def test_no_command_waits_for_a_word_on_its_block_after_a_teardown(w, monkeypatch):
    """With no endpoint bound the scheduler cannot be asked any more, and the node is gone."""
    await _up(w)
    asked = _silent_once_it_ended(monkeypatch, w)

    async def unread(self):            # (the teardown was over before the scheduler was asked again)
        return self.gone()

    monkeypatch.setattr(counterpart_driver.NodeBlock, "_word", unread)
    out = await commands._run_shell(w.app, "exit 137", agent_call=True, sync_wait=0.1)
    await asyncio.wait_for(asked.wait(), 20)
    task = w.app.tasks[out.task_id]
    st = await stopping._teardown_endpoint(w.app)
    assert w.app.state.endpoint_id is None, st
    await asyncio.wait({asyncio.ensure_future(asyncio.wrap_future(task.future))}, timeout=10)
    assert task.future.done()


@pytest.mark.slow
@pytest.mark.parametrize("end", ["a teardown", "a stop whose caller went"])
async def test_a_command_hpc_bridge_s_own_cancel_cut_says_so(w, monkeypatch, tmp_path, end):
    """The cancel went, and the scheduler took its time: the session still has the block, and what ends the command on
    it is that cancel."""
    monkeypatch.setattr(counterpart_driver, "RELEASE_S", 0.3 if end == "a teardown" else 60)
    _deletes(w)
    await _up(w)
    w.sched.knob(cancel_lag=10_000)
    if end != "a teardown":
        stop = asyncio.create_task(stopping._stop_endpoint(w.app))
        while not _cancels(w):
            await asyncio.sleep(0.02)
        await asyncio.sleep(0.5)       # (the cancel has its answer)
        stop.cancel()
        await asyncio.wait({stop})
    mark, [node] = tmp_path / "mark", w.exchange.nodes.values()
    out = await commands._run_shell(w.app, f"touch {mark}; sleep 60", agent_call=True, sync_wait=0.1)
    await _seen(mark)
    if end == "a teardown":
        assert (await stopping._teardown_endpoint(w.app)).status == "draining"
    assert (await commands._poll_task(w.app, out.task_id, wait=0.1)).phase == "running"
    node.cancelled.set()               # as the scheduler's signal does, once it comes to it
    node.tick()
    got = await _polled(w, out.task_id)
    assert (got.phase, got.exit_code) == ("complete", 143), got
    assert "block" in (got.notice or ""), got


@pytest.mark.slow
async def test_a_stop_whose_caller_goes_just_as_a_look_ends_does_not_go_on(w, monkeypatch):
    monkeypatch.setattr(counterpart_driver, "RELEASE_S", 3)
    await _up(w)
    w.sched.knob(cancel_lag=10_000)
    real, looks = sched_jobs.listing, []

    async def listing(app, ids):
        got = await real(app, ids)
        if not looks:
            stop.cancel()
        looks.append(got)
        return got

    monkeypatch.setattr(sched_jobs, "listing", listing)
    stop = asyncio.create_task(stopping._stop_endpoint(w.app))
    await asyncio.wait({stop})
    assert stop.cancelled() and len(looks) == 1


async def test_no_command_is_started_on_a_block_about_to_reach_its_deadline(w, tmp_path):
    """A block that waited long in the queue: its deadline comes before its walltime is over."""
    await _up(w)
    ledger_of(w.app).update_job(_row(w)["id"], deadline=time.time() + 10)
    mark = tmp_path / "mark"
    out = await _sh(w, f"touch {mark}")
    assert (out.phase, out.exit_code, mark.exists()) == ("failed", None, False), out
    assert "deadline" in out.notice, out


@pytest.mark.slow
async def test_a_command_nobody_answered_for_is_not_asked_for_again_near_the_walltime(w, tmp_path):
    """The node may have it or not: asked again it could start with seconds left. The block's end settles it."""
    st = await _up(w)
    w.exchange.dead.update(w.exchange.nodes)
    mark = tmp_path / "mark"
    out = await commands._run_shell(w.app, f"touch {mark}", agent_call=True, sync_wait=0.1)
    assert out.phase == "running", out
    _aged(w, st.block_job_id, HOUR - 10)
    await governance.tick(w.app)
    await asyncio.sleep(0.7)                                  # an ask that was out is over
    w.exchange.dead.clear()
    await asyncio.sleep(0.7)
    got = await commands._poll_task(w.app, out.task_id, wait=0.1)
    assert got.phase == "running" and not mark.exists(), got
    w.sched.set(st.block_job_id, state="TIMEOUT")
    got = await _polled(w, out.task_id)
    assert (got.phase, got.exit_code, mark.exists()) == ("failed", None, False), got


# ---- a sleep of this machine -----------------------------------------------------------------------------------------

def _slept(w, monkeypatch, seconds=3 * HOUR):
    """This machine slept since the last tool call: time.monotonic(), which dates the node's last answer, stood still."""
    w.app.sleep_mark = 0.0
    monkeypatch.setattr(warmth, "sleep_counter", lambda: seconds)
    assert warmth.note_wake(w.app) == seconds


@pytest.mark.slow
async def test_a_block_that_ended_while_this_machine_slept_is_asked_for_again(w, monkeypatch):
    """The node's last answer says nothing after a sleep: no command goes to it before the scheduler was asked."""
    await _up(w)
    assert (await _sh(w, "echo one")).phase == "complete"
    w.exchange.dead.update(w.exchange.nodes)
    w.sched.set(_row(w)["native_id"], state="COMPLETED")
    _slept(w, monkeypatch)
    out = await _sh(w, "echo two")
    assert (out.phase, out.block_state) == ("needs_confirmation", "cold"), out
    assert (await bring_up._ensure_endpoint_up(w.app)).status == "needs_confirmation"
    assert len(_submits(w)) == 1 and _row(w)["state"] not in JOB_LIVE


async def test_a_block_that_is_still_there_after_a_sleep_goes_on(w, monkeypatch):
    await _up(w)
    _slept(w, monkeypatch)
    assert (await bring_up._ensure_endpoint_up(w.app)).status == "up"
    _slept(w, monkeypatch)
    out = await _sh(w, "echo two")
    assert (out.phase, out.stdout.strip(), len(_submits(w))) == ("complete", "two", 1), out


@pytest.mark.slow
async def test_a_command_out_across_a_sleep_is_found_by_its_ticket(w, monkeypatch, tmp_path):
    """Its block is over by the time this machine wakes: what the command left is read, and it is not run again."""
    await _up(w)
    mark = tmp_path / "mark"
    tid = await _dead_with_a_command(w, f"echo ran >> {mark}; sleep 0.3; echo the-result", until=mark)
    await asyncio.sleep(0.6)
    w.sched.set(_row(w)["native_id"], state="COMPLETED")
    _slept(w, monkeypatch)
    got = await _polled(w, tid)
    assert (got.phase, got.exit_code, got.stdout.strip()) == ("complete", 0, "the-result"), got
    assert mark.read_text().split() == ["ran"] and len(_submits(w)) == 1


# ---- run_batch: its rows on the block --------------------------------------------------------------------------------

@pytest.fixture
def rows_quick(monkeypatch):
    """The waits of a batch's passes short; the tests make the passes themselves (`_until`)."""
    monkeypatch.setattr(work_queue, "REST_EVERY_S", 0.0)
    monkeypatch.setattr(counterpart_pool, "END_SETTLE_S", 0.3)
    for name, value in {"RECOVER_WAIT_S": 0.2, "ASK_AGAIN_S": 0.02, "FILES_QUIET_S": 0.05, "FILES_QUIET_MAX_S": 0.1,
                        "READY_EVERY_S": 0.0}.items():
        monkeypatch.setattr(counterpart_block, name, value)
    monkeypatch.setattr("hpc_bridge.ledger.LEASE_STALE_S", 0.0)   # a dead server's batch is taken over at once


rowed = pytest.mark.usefixtures("rows_quick")


async def _batch(w, command="echo {x}", n=2, *, wall=30, tool=False, **said):
    """A batch of `n` rows, or a call about one (`batch_id`). `tool`: as an agent calls it, a failure an answer too."""
    rows = {} if "batch_id" in said else {"command": command, "rows": [{"x": str(i)} for i in range(n)],
                                          "task_walltime_s": wall}
    if tool:
        return await core.ToolCall(w.app, core.Agent()).run_batch(**rows, **said)
    return await core._run_batch(w.app, **rows, **said)


def _locked(*_a, **_kw):
    """In place of a write of the ledger: another process holds it."""
    raise LedgerBusy("database is locked")


async def _until(w, bid, done=lambda got: got.phase == "done", *, n=600):
    """The queue's passes, as its background loop makes them, until its status is as `done` says."""
    for _ in range(n):
        await work_queue.tick(w.app, bid)
        got = await core._status(w.app, bid, detail="page")
        if done(got):
            return got
        await asyncio.sleep(0.02)
    raise AssertionError(got)


def _gate(tmp_path) -> tuple[str, Path]:
    """A row that says it began and waits for the file `go` (or its own, `go.<x>`), and that file."""
    return (f"echo x >> {tmp_path}/began.{{x}}; until [ -e {tmp_path}/go ] || [ -e {tmp_path}/go.{{x}} ]; "
            "do sleep 0.05; done; echo out-{x}", tmp_path / "go")


def _began(tmp_path) -> list[str]:
    """How often each row began, by its value: `["0", "1"]` is each once."""
    return sorted(p.name.split(".")[1] for p in tmp_path.glob("began.*") for _ in p.read_text().split())


async def _held(w, tmp_path, n=2, *, more=0, up=True, own=False, **said):
    """A batch with `n` rows that all began and wait for the file that is returned with it, and `more` behind them.
    `own`: on the block derived from its rows (`_shares`), which its own yes brings."""
    if up and not own:
        await _up(w)
    command, go = _gate(tmp_path)
    said = {"cores": 1, "concurrency": n, **said}
    got = await _batch(w, command, n + more, **said)
    if own:
        got = await _batch(w, command, n + more, confirm_spend=True, **said)
        w.exchange.start(w, hosts=HOSTS[:1], native=_row(w)["native_id"])
    assert got.phase == ("waiting" if own else "admitting"), got
    return await _until(w, got.batch_id, lambda _got: len(_began(tmp_path)) >= n), go


async def _row_over(w, bid, idx) -> None:
    """The row ended on its node, whether or not anyone heard it: its exit code is in its files."""
    for _ in range(500):
        if any(Path(w.app.scratch_root).glob(f"batches/{bid}/tasks/{idx}/attempt-*/rc")):
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"row {idx} did not end")


def _block_over(w, state="TIMEOUT") -> None:
    """The scheduler ends the one job that runs: every process of it goes at once, and its node answers nothing."""
    [native] = [n for n, job in w.sched.jobs().items() if job["state"] == "RUNNING"]
    full = f"{native}.pbsserver" if w.kind == "pbs" and "." not in native else native   # two facilities' may be alike
    for node in [node for node in w.exchange.nodes.values() if str(node.native) == full]:
        kill(node)
        w.exchange.dead.add(node.id)
    w.sched.set(native, state=state, end_time=w.clock.t)


def _jobs(w) -> int:
    """How many jobs were ever submitted here (asking Slurm for a start time leaves one of its own in the fake)."""
    return sum(str(job["name"]).startswith("hpcb-") for job in w.sched.jobs().values())


def _states(got) -> list[str]:
    return [r.state for r in got.results]


def _asked_to_run(w) -> list[str]:
    """The requests of the `run` calls that a batch's rows went out on, in order."""
    return [args["request"] for _node, action, args in w.exchange.calls
            if action == "run" and str(args.get("request")).startswith("batch-")]


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("held", [True, False], ids=["held", "never as submitted"])
async def test_a_batch_says_that_the_block_s_job_does_not_start_by_itself(w, held):
    """Its first answer and its status say so in the words `ensure_endpoint_up` has for it: no wait brings the rows on.
    Once the hold is released they wait for the block as before."""
    why = {("pbs", True): "HELD by the site: every job must request the filesystems it uses",
           ("pbs", False): "Can Never Run: walltime over the queue's limit",
           ("slurm", True): "JobHeldAdmin", ("slurm", False): "PartitionTimeLimit"}[w.kind, held]
    await _yes(w)
    native = _row(w)["native_id"]
    w.sched.set(native, held=held, reason=why)
    got = await _batch(w)
    said = (await bring_up._ensure_endpoint_up(w.app)).notice
    words = said[said.index(f"The block's job {native} "):].split(" Tell the user")[0]
    assert "will not start" in words and why in words and (" is held" in words) is held, said
    later = await _until(w, got.batch_id, lambda _got: True)
    for st in (got, later):
        assert (st.phase, words in (st.reason or "")) == ("waiting", True), st
        assert "Tell the user" in st.reason and "stop_endpoint cancels it" in st.reason, st
    w.sched.set(native, held=False, reason="Priority" if w.kind == "slurm" else "")
    later = await _until(w, got.batch_id, lambda got: "will not start" not in (got.reason or ""))
    assert later.phase == "waiting" and _states(later) == ["backlog"] * 2, later


@pytest.mark.slow
@rowed
async def test_a_batch_s_rows_run_side_by_side_on_the_block_the_session_has(w, tmp_path):
    await _up(w)
    held, go = _gate(tmp_path)
    got = await _batch(w, f"{held}; echo err-{{x}} >&2; exit {{x}}", 3, cores=1, concurrency=3)
    assert (got.phase, got.admitted) == ("admitting", 3), got
    await _until(w, got.batch_id, lambda _got: len(_began(tmp_path)) == 3)   # all at once: none ends before `go`
    rt, led = w.app.shapes["compute"], ledger_of(w.app)
    assert (rt.batch_inflight, rt.block.rows, led.batch(got.batch_id)["backend"]) == (3, 3, "counterpart_block")
    assert (await _sh(w, "echo mine")).stdout.strip() == "mine"     # the session's own command waits for no row
    names = [t["task_id"].partition(":") for t in led.tasks(got.batch_id)]
    assert {row for row, _, _ in names} == {_row(w)["id"]}
    assert sorted(key for _, _, key in names) == sorted(_asked_to_run(w)) and len(names) == 3
    go.touch()
    got = await _until(w, got.batch_id)
    assert [(r.index, r.exit_code, r.tail.strip(), r.stderr_tail.strip()) for r in got.results] == [
        (i, i, f"out-{i}", f"err-{i}") for i in range(3)], got
    assert (got.counts.done, got.counts.failed, _began(tmp_path)) == (1, 2, ["0", "1", "2"])
    assert (rt.batch_inflight, rt.block.rows, got.blocks_seen) == (0, 0, [_row(w)["native_id"]])
    assert len(_submits(w)) == 1 and not w.compute


@rowed
@pytest.mark.parametrize("queue_s_note", ["written", "lost"])
async def test_a_row_s_name_is_on_the_ledger_before_its_node_is_asked(pbs, monkeypatch, queue_s_note):
    await _up(pbs)
    real, seen = node_job.run, []

    async def run(app, agent, text, **kw):
        bid = "-".join(kw["request"].split("-")[:2])
        seen.append(f"{_row(pbs)['id']}:{kw['request']}" in {t["task_id"] for t in ledger_of(pbs.app).tasks(bid)})
        return await real(app, agent, text, **kw)

    def busy(self, *args, **kw):
        if "sent_job" in kw:   # the queue's own note of a send that is on its way
            raise LedgerBusy("the ledger is busy")
        return settle(self, *args, **kw)

    settle = Ledger.settle
    monkeypatch.setattr(node_job, "run", run)
    if queue_s_note == "lost":
        monkeypatch.setattr(Ledger, "settle", busy)
        with contextlib.suppress(LedgerBusy):
            await _batch(pbs, n=1, cores=1)
        for _ in range(100):
            await asyncio.sleep(0.02)
            if seen:
                break
        assert seen == [True]
        return
    await _until(pbs, (await _batch(pbs, cores=1)).batch_id)
    assert seen == [True, True]


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("kind", ["pbs", "slurm"])
async def test_a_batch_s_yes_brings_its_block_and_its_rows_wait_for_the_node(kind, tmp_path):
    """No block: the batch asks, one yes submits one job, and no row goes out before the node has measured itself."""
    w = _shares(kind, tmp_path)
    got = await _batch(w, cores=1, concurrency=2)
    assert got.phase == "needs_confirmation" and not _submits(w), got
    got = await _batch(w, cores=1, concurrency=2, confirm_spend=True)
    assert (got.phase, got.admitted, len(_submits(w))) == ("waiting", 0, 1), got
    await work_queue.tick(w.app, got.batch_id)
    assert not _asked_to_run(w)
    w.exchange.start(w, hosts=HOSTS[:1], native=_row(w)["native_id"])
    got = await _until(w, got.batch_id)
    assert [r.tail.strip() for r in got.results] == ["0", "1"] and len(_submits(w)) == 1 and not w.compute, got


@pytest.mark.slow
@pytest.mark.parametrize("why", ["ledger busy", "rows too long"])
@pytest.mark.parametrize("kind", ["pbs", "slurm"])
async def test_a_refused_batch_names_the_block_its_yes_had_started(kind, why, tmp_path, monkeypatch):
    """The yes submits the block's job before the batch is recorded: a refusal after that says the job is there."""
    w = _shares(kind, tmp_path)
    if why == "ledger busy":
        assert (await _batch(w, cores=1, concurrency=2)).phase == "needs_confirmation"
        with monkeypatch.context() as m:
            m.setattr(Ledger, "add_batch", _locked)
            got = await _batch(w, cores=1, concurrency=2, confirm_spend=True, tool=True)
    else:   # a pilot's block has the session's walltime, which its rows do not fit
        got = await _batch(w, pilot=1, wall=2 * HOUR, confirm_spend=True)
    job = _row(w)["native_id"]
    assert (got.phase, len(_submits(w))) == ("refused", 1) and not ledger_of(w.app).batches(), got
    assert "Nothing was recorded or started" not in got.notice and job in got.notice, got.notice
    assert "bills once it runs" in got.notice and "stop_endpoint" in got.notice, got.notice

    # the block was there before the call: its refusal is about the batch alone
    got = await _batch(w, cores=1, wall=2 * HOUR, confirm_spend=True)
    assert got.phase == "refused" and "Nothing was recorded or started" in got.notice, got
    assert job not in got.notice and len(_submits(w)) == 1, got.notice


@pytest.mark.slow
@rowed
async def test_a_resume_that_fails_names_the_block_its_yes_had_started(w, monkeypatch):
    """The batch stays paused, and the block it was to go on with is there."""
    await _yes(w)
    first = _row(w)["native_id"]
    bid = (await _batch(w, cores=1)).batch_id
    await stopping._stop_endpoint(w.app)
    with monkeypatch.context() as m:
        m.setattr(Ledger, "unretire", _locked)
        got = await _batch(w, batch_id=bid, confirm_spend=True, tool=True)
    assert got.phase == "refused" and len(_submits(w)) == 2, got
    [job] = [j["native_id"] for j in ledger_of(w.app).jobs() if j["native_id"] != first]
    assert job in got.notice and "bills once it runs" in got.notice and "stop_endpoint" in got.notice, got.notice


@pytest.mark.slow
@rowed
async def test_a_row_s_long_output_is_kept_whole_and_its_end_comes_back(w):
    await _up(w)
    got = await _batch(w, "head -c 65536 /dev/zero | tr '\\0' x; echo; echo the-end; echo apart >&2", 1, cores=1)
    [r] = (await _until(w, got.batch_id)).results
    said = Path(r.stdout_path).read_text()
    assert said == "x" * 65536 + "\nthe-end\n" and r.stdout_bytes == len(said) and not r.truncated, r
    assert r.tail == said[-row_engine.TAIL_BYTES:] and r.stderr_tail == "apart\n"


@pytest.mark.slow
@rowed
async def test_a_pilot_runs_alone_and_the_window_opens_on_the_yes(w, tmp_path):
    await _up(w)
    held, go = _gate(tmp_path)
    got = await _batch(w, held, 4, pilot=1)
    got = await _until(w, got.batch_id, lambda _got: _began(tmp_path))
    assert (got.counts.in_flight, _began(tmp_path)) == (1, ["0"]), got
    go.touch()
    got = await _until(w, got.batch_id, lambda got: got.phase == "needs_sizing")
    assert _began(tmp_path) == ["0"] and got.proposal is not None and got.proposal.cores, got
    got = await _batch(w, batch_id=got.batch_id, cores=1, concurrency=3, confirm_spend=True)
    assert got.capacity == 3, got
    got = await _until(w, got.batch_id)
    assert (got.counts.done, _began(tmp_path), len(_submits(w))) == (4, ["0", "1", "2", "3"], 1), got


@pytest.mark.slow
@rowed
async def test_a_row_that_finds_no_free_cpu_goes_back_and_runs_later(pbs, tmp_path, monkeypatch):
    """Another row has claimed every CPU of the node: this one gives way there, and has run nothing."""
    monkeypatch.setattr(row_engine, "Slot", functools.partial(row_engine.Slot, claim_wait_s=0))
    monkeypatch.setattr(work_queue, "SLOT_BUSY_BACKOFF_S", 0.0)
    monkeypatch.setattr(work_queue, "SLOT_BUSY_PAUSE", 1000)
    await _up(pbs)
    wide = pbs.app.shapes["compute"].block.driver.measure.cpus
    first, go = await _held(pbs, tmp_path, 1, up=False, cores=wide)
    (tmp_path / "second").mkdir()
    led = ledger_of(pbs.app)
    monkeypatch.setattr(led, "_on_block_use", lambda *a, **kw: ({}, {}, {}, {}, None))   # a row this ledger knows nothing of
    second = await _batch(pbs, f"echo ran >> {tmp_path}/second/mark", 1, cores=1, concurrency=1)
    await _until(pbs, second.batch_id, lambda _got: int(led.task(second.batch_id, 0)["attempt"]) >= 3)
    assert not (tmp_path / "second" / "mark").exists()
    go.touch()
    assert (await _until(pbs, first.batch_id)).counts.done == 1
    got = await _until(pbs, second.batch_id)
    assert got.counts.done == 1 and (tmp_path / "second" / "mark").read_text().split() == ["ran"], got


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("by", ["its walltime", "the block's ceiling"])
async def test_a_row_past_its_time_is_ended_and_fails(pbs, tmp_path, monkeypatch, by):
    if by != "its walltime":
        monkeypatch.setattr(counterpart_block, "_task_ceiling_s", lambda uec: 1.0)
    await _up(pbs)
    got = await _batch(pbs, f"echo began; sleep 20; echo x > {tmp_path}/ran-on", 1, wall=1 if by == "its walltime" else 60,
                       cores=1)
    [r] = (await _until(pbs, got.batch_id)).results
    assert (r.state, r.exit_code) == ("failed", row_engine.TIMEOUT_RC), r
    assert (await bring_up._ensure_endpoint_up(pbs.app)).status == "up" and not _cancels(pbs)


@pytest.mark.slow
@rowed
async def test_an_abort_ends_the_rows_on_the_node_and_leaves_the_block(w, tmp_path):
    await _up(w)
    beat = f"echo x >> {tmp_path}/began.{{x}}; while :; do date +%s%N > {tmp_path}/beat.{{x}}; sleep 0.05; done"
    got = await _batch(w, beat, 3, cores=1, concurrency=2)
    await _until(w, got.batch_id, lambda _got: len(_began(tmp_path)) == 2)
    said = await core._cancel(w.app, got.batch_id, "abort")
    assert (said.status, said.backlog_dropped) == ("draining", 1), said
    got = await _until(w, got.batch_id, lambda got: got.phase == "cancelled" and not got.counts.in_flight)
    assert (got.counts.cancelled, _began(tmp_path)) == (3, ["0", "1"]), got
    await asyncio.sleep(0.2)
    last = [p.read_text() for p in sorted(tmp_path.glob("beat.*"))]
    await asyncio.sleep(0.3)
    assert [p.read_text() for p in sorted(tmp_path.glob("beat.*"))] == last and len(last) == 2
    assert (await bring_up._ensure_endpoint_up(w.app)).status == "up" and not _cancels(w)
    assert (await _sh(w, "echo mine")).stdout.strip() == "mine"
    assert w.app.shapes["compute"].block.rows == 0


@pytest.mark.slow
@rowed
async def test_a_row_killed_on_its_node_is_lost_only_once_the_block_s_job_is_over(w, tmp_path):
    """It left no exit code. While the job is listed that proves nothing of it."""
    got, _ = await _held(w, tmp_path, 1, more=1)
    bid, driver = got.batch_id, w.app.shapes["compute"].block.driver
    [key] = _asked_to_run(w)
    await node_job.signal(w.app, driver.agent, key, "KILL")
    end = time.monotonic() + 5 * counterpart_pool.END_SETTLE_S
    while time.monotonic() < end:
        await work_queue.tick(w.app, bid)
        await asyncio.sleep(0.05)
    assert _states(await core._status(w.app, bid, detail="page")) == ["in_flight", "backlog"]
    _block_over(w)
    got = await _until(w, bid, lambda got: not got.counts.in_flight)
    assert (_states(got), got.phase, _began(tmp_path)) == (["lost", "backlog"], "needs_confirmation", ["0"]), got


def _cancelled(w) -> None:
    """A signal reaches the node program of the one job that runs, as its cancel sends it: it tells its commands to end.
    The scheduler lists the job until the program is gone."""
    [native] = [n for n, job in w.sched.jobs().items() if job["state"] == "RUNNING"]
    for node in w.exchange.nodes.values():
        if str(node.native).split(".")[0] == native.split(".")[0]:
            node.cancelled.set()
            node.tick()


async def _some_passes(w, bid, n=15) -> list[str]:
    for _ in range(n):
        await work_queue.tick(w.app, bid)
        await asyncio.sleep(0.05)
    return _states(await core._status(w.app, bid, detail="page"))


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("node", ["answers", "is gone"])
@pytest.mark.parametrize("again", [False, True], ids=["once", "idempotent"])
async def test_a_row_cut_by_its_block_s_cancel_is_lost_and_never_failed(w, tmp_path, monkeypatch, again, node):
    """Its node says that a signal ended it, and that the job is ending; or it is gone before it can say that. The
    row is out until the scheduler says that the job is over."""
    got, _ = await _held(w, tmp_path, 2, more=1, idempotent=again)
    bid = got.batch_id
    if node == "is gone":
        async def status(*_a, **_kw):
            raise node_job.NoAnswer("it is gone")
        monkeypatch.setattr(node_job, "status", status)
    _cancelled(w)
    assert await _some_passes(w, bid) == ["in_flight", "in_flight", "backlog"]
    _block_over(w, "CANCELLED")
    got = await _until(w, bid, lambda got: not got.counts.in_flight)
    assert _states(got) == ["backlog" if again else "lost"] * 2 + ["backlog"], got
    assert (got.phase, got.counts.failed) == ("needs_confirmation", 0) and "gone" in got.reason, got


@pytest.mark.slow
@rowed
async def test_a_row_that_a_signal_ended_on_a_block_that_goes_on_has_failed(w, tmp_path, monkeypatch):
    """Its node says nothing of an end, once it has answered: its first two answers to that are lost."""
    got, go = await _held(w, tmp_path, 1, more=1)
    [key] = _asked_to_run(w)
    real, lost = node_job.status, [2]

    async def status(*a, **kw):
        if lost[0]:
            lost[0] -= 1
            raise node_job.NoAnswer("lost")
        return await real(*a, **kw)

    monkeypatch.setattr(node_job, "status", status)
    await node_job.signal(w.app, w.app.shapes["compute"].block.driver.agent, key, "TERM")
    got = await _until(w, got.batch_id, lambda got: got.counts.failed == 1)
    assert (got.results[0].state, got.results[0].exit_code, lost) == ("failed", 143, [0]), got
    go.touch()
    got = await _until(w, got.batch_id)
    assert _states(got) == ["failed", "done"], got


@pytest.mark.slow
@rowed
async def test_a_batch_runs_on_a_block_whose_teardown_did_not_go_and_whose_submit_had_no_answer(pbs, monkeypatch):
    """The job is found by its name, and the block runs commands: its batches waited for the end of a release that
    nobody was at any more."""
    w = pbs
    _deletes(w)
    lost = [False]

    def broken(cmd):
        lost[0] = lost[0] or _submitting(cmd)
        return lost[0] and ((_submitting(cmd) and not _submits(w)) or "unsent")

    with monkeypatch.context() as m:
        _kill_logins(m, broken)
        await _yes(w)
        await stopping._teardown_endpoint(w.app)
    assert _row(w)["native_id"] is None
    await bring_up._ensure_endpoint_up(w.app)
    w.exchange.start(w, hosts=HOSTS[:1], native=_row(w)["native_id"])
    st = await bring_up._ensure_endpoint_up(w.app)
    assert (st.status, len(_submits(w))) == ("up", 1), st
    assert (await _sh(w, "echo hello")).stdout.strip() == "hello"
    got = await _batch(w, "echo {x}", 2, cores=1)
    got = await _until(w, got.batch_id)
    assert _states(got) == ["done", "done"], got


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("again", [False, True], ids=["once", "idempotent"])
@pytest.mark.parametrize("asks", ["a later server", "the server that sent it"])
async def test_an_ending_block_s_refusal_does_not_say_that_a_row_never_ran(w, tmp_path, monkeypatch, asks, again):
    """The node took the row, and nobody heard it. A job that is ending refuses every ask for it, also one it ran: the
    row is out until the job is over, and what it left says the rest."""
    await _up(w)
    monkeypatch.setattr(node_job, "CALL_TIMEOUT_S", 3.0)   # the unheard ask waits it out
    w.exchange.deaf = asks != "a later server"
    command, go = _gate(tmp_path)
    # (macOS: the signal misses what runs under the row's `timeout`, which would write its own end at a short limit)
    got = await _batch(w, command, 2, wall=600, cores=1, concurrency=1, idempotent=again)
    await _until(w, got.batch_id, lambda _got: _began(tmp_path) == ["0"])
    if asks == "a later server":
        await w.app.reconciler.close()
    _cancelled(w)
    w.exchange.deaf = False
    w2 = _later(w) if asks == "a later server" else w
    assert await _some_passes(w2, got.batch_id, 25) == ["in_flight", "backlog"]
    _block_over(w, "CANCELLED")
    got = await _until(w2, got.batch_id, lambda got: not got.counts.in_flight)
    assert (_states(got), got.phase) == (["backlog" if again else "lost", "backlog"], "needs_confirmation"), got
    assert _began(tmp_path) == ["0"]
    go.touch()


@pytest.mark.slow
@rowed
async def test_a_long_row_that_cannot_be_written_again_may_run_already(w, tmp_path, monkeypatch):
    """Its command goes by a file in the job's directory. The node took it and no answer came; the next ask cannot
    write that file, which says nothing of the row the node has."""
    await _up(w)
    real, asks = node_job.run, []

    async def run(*a, **kw):
        if not str(kw.get("request")).startswith("batch-"):
            return await real(*a, **kw)
        asks.append(kw["request"])
        if len(asks) == 1:
            await real(*a, **kw)
            raise node_job.NoAnswer("lost")
        return node_job.Declined("not_staged", "no space left", "", False) if len(asks) < 4 else await real(*a, **kw)

    monkeypatch.setattr(node_job, "run", run)
    got = await _batch(w, f"echo ran >> {tmp_path}/log; echo done", 1, cores=1)
    got = await _until(w, got.batch_id, n=100)
    assert (got.counts.done, (tmp_path / "log").read_text().split(), len(set(asks))) == (1, ["ran"], 1), got


@pytest.mark.slow
@rowed
async def test_a_block_that_is_ending_is_given_no_rows_and_is_not_said_to_start_none(w, tmp_path, monkeypatch):
    """It refuses them for as long as the scheduler lists its job. They wait, whatever their number, and the batch
    then says that the block is over."""
    monkeypatch.setattr(counterpart_block, "READY_EVERY_S", 0.2)
    got, _go = await _held(w, tmp_path, 1, more=6, concurrency=1)
    bid = got.batch_id
    _cancelled(w)
    before = len(_asked_to_run(w))
    states = await _some_passes(w, bid, 40)
    got = await core._status(w.app, bid)
    assert (states[1:], got.phase) == (["backlog"] * 6, "admitting"), got
    assert len(_asked_to_run(w)) - before <= 1, _asked_to_run(w)
    _block_over(w, "CANCELLED")
    got = await _until(w, bid, lambda got: got.phase == "needs_confirmation")
    assert "gone" in got.reason and got.counts.backlog == 6, got


@pytest.mark.slow
@rowed
async def test_a_batch_whose_rows_have_not_gone_yet_is_aborted_without_one(pbs, monkeypatch):
    """Rows admitted and not asked for yet, the node being silent: the abort drops them, and none goes later."""
    await _up(pbs)
    gate, real = asyncio.Event(), node_job.run

    async def run(*args, **kw):
        await gate.wait()
        return await real(*args, **kw)

    monkeypatch.setattr(node_job, "run", run)
    got = await _batch(pbs, cores=1)
    await core._cancel(pbs.app, got.batch_id, "abort")
    gate.set()
    got = await _until(pbs, got.batch_id, lambda got: got.phase == "cancelled" and not got.counts.in_flight)
    assert got.counts.done == 0, got


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("again", [False, True], ids=["once", "idempotent"])
@pytest.mark.parametrize("kind", ["pbs", "slurm"])
async def test_a_block_that_ends_under_its_rows_answers_for_them_by_what_they_left(kind, tmp_path, again):
    """Row 0 ended and nobody heard it, row 1 was cut off, row 2 never went. While the job is there its node's silence
    says nothing of either; once the scheduler says that it is over, their files do."""
    w = _shares(kind, tmp_path)
    got, go = await _held(w, tmp_path, 2, more=1, idempotent=again)
    bid = got.batch_id
    w.exchange.dead.update(w.exchange.nodes)
    (tmp_path / "go.0").touch()
    await _row_over(w, bid, 0)
    for _ in range(10):
        await work_queue.tick(w.app, bid)
        await asyncio.sleep(0.05)
    assert _states(await core._status(w.app, bid, detail="page")) == ["in_flight", "in_flight", "backlog"]
    _block_over(w)
    got = await _until(w, bid, lambda got: not got.counts.in_flight)
    assert _states(got) == ["done", "backlog" if again else "lost", "backlog"], got
    assert (got.phase, got.results[0].tail.strip()) == ("needs_confirmation", "out-0"), got
    rt = w.app.shapes["compute"]
    assert (rt.batch_inflight, rt.block.rows, _jobs(w)) == (0, 0, 1)
    asked = await _batch(w, batch_id=bid)
    assert asked.phase == "needs_confirmation" and _jobs(w) == 1, asked
    got = await _batch(w, batch_id=bid, confirm_spend=True)
    assert got.phase in ("admitting", "waiting") and _jobs(w) == 2, got
    new = [r for r in _rows(w) if r["state"] in JOB_LIVE]
    w.exchange.start(w, hosts=HOSTS[:1], native=new[0]["native_id"])
    go.touch()
    got = await _until(w, bid)
    assert (got.counts.done, got.counts.lost) == ((3, 0) if again else (2, 1)), got
    assert _began(tmp_path) == (["0", "1", "1", "2"] if again else ["0", "1", "2"]) and _jobs(w) == 2


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("ended", [False, True], ids=["the block runs on", "the block ended too"])
@pytest.mark.parametrize("kind", ["pbs", "slurm"])
async def test_a_later_server_asks_for_the_rows_the_first_one_sent(kind, tmp_path, ended):
    """One row ends while nobody is there. Each of the two is told once by its name, and neither is sent again."""
    w = _shares(kind, tmp_path)
    got, go = await _held(w, tmp_path, 2, more=1, own=True)
    bid = got.batch_id
    await w.app.reconciler.close()
    (tmp_path / "go.0").touch()
    await _row_over(w, bid, 0)
    if ended:
        _block_over(w)
    w2 = _later(w)
    got = await _until(w2, bid, lambda got: got.counts.done == 1 and (not ended or not got.counts.in_flight))
    assert _states(got) == ["done", "lost" if ended else "in_flight", "backlog"], got
    assert (got.phase, got.results[0].tail.strip()) == ("needs_confirmation", "out-0"), got
    go.touch()
    if not ended:
        got = await _until(w2, bid, lambda got: got.counts.done == 2)
        assert got.phase == "needs_confirmation", got
    assert _jobs(w2) == 1
    got = await _batch(w2, batch_id=bid, confirm_spend=True)   # to a block whose terms this server had not shown
    assert got.phase == "needs_confirmation" and _jobs(w2) == 1, got
    got = await _batch(w2, batch_id=bid, confirm_spend=True)
    assert got.phase in ("admitting", "waiting"), got
    [live] = [r for r in _rows(w2) if r["state"] in JOB_LIVE]
    if ended:
        w2.exchange.start(w2, hosts=HOSTS[:1], native=live["native_id"])
    got = await _until(w2, bid)
    assert (got.counts.done, got.counts.lost) == ((2, 1) if ended else (3, 0)), got
    assert _began(tmp_path) == ["0", "1", "2"] and _jobs(w2) == 1 + ended and not w2.compute


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("again", [False, True], ids=["once", "idempotent"])
async def test_a_row_asked_for_before_its_block_is_taken_over_stays_out_after(w, tmp_path, again):
    """The same of a batch's row: the ledger row it was asked for by ends with the yes, and the block does not. It is
    neither called lost nor, where it may run again, started a second time beside itself."""
    got, go = await _held(w, tmp_path, 1, more=1, idempotent=again)
    bid, native = got.batch_id, _row(w)["native_id"]
    await w.app.reconciler.close()
    w2 = _later(w)
    await _until(w2, bid, lambda _got: bool(w2.app.batches[bid].backend.found))   # status(batch): it asks for the row
    await _taken_over(w2, native)
    for n in range(45):
        if n % 15 == 0:
            w2.exchange.lose_answer.update(w2.exchange.nodes)
        await work_queue.tick(w2.app, bid)
        await asyncio.sleep(0.05)
    got = await core._status(w2.app, bid, detail="page")
    assert (_states(got), _began(tmp_path)) == (["in_flight", "backlog"], ["0"]), got
    got = await _batch(w2, batch_id=bid, confirm_spend=True)
    assert got.phase == "admitting", got
    go.touch()
    got = await _until(w2, bid)
    assert (got.counts.done, _began(tmp_path), _jobs(w2)) == (2, ["0", "1"], 1), got


@pytest.mark.slow
@rowed
async def test_a_second_server_only_reads_a_batch_the_first_one_runs(w, tmp_path):
    """Both live, on one ledger: the rows are the first one's, and an abort asked of the second is carried out by it."""
    got, _ = await _held(w, tmp_path, 2, more=1)
    bid, sent = got.batch_id, len(_asked_to_run(w))
    w2 = _later(w, first_gone=False)
    for _ in range(5):
        await work_queue.tick(w2.app, bid)
    got = await core._status(w2.app, bid, detail="page")
    assert (got.counts.in_flight, got.counts.backlog) == (2, 1), got
    said = await _batch(w2, batch_id=bid, confirm_spend=True)
    assert said.phase == "refused" and _jobs(w2) == 1, said
    assert (len(_asked_to_run(w2)), w2.app.batches.get(bid)) == (sent, None)
    (tmp_path / "go.0").touch()
    await _until(w, bid, lambda _got: len(_began(tmp_path)) == 3)
    assert (await core._status(w2.app, bid, detail="page")).counts.done == 1
    await core._cancel(w2.app, bid, "abort")
    got = await _until(w, bid, lambda got: got.phase == "cancelled" and not got.counts.in_flight)
    assert _states(got) == ["done", "cancelled", "cancelled"] and _began(tmp_path) == ["0", "1", "2"], got
    assert (await bring_up._ensure_endpoint_up(w.app)).status == "up" and not _cancels(w)


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("out", [0, 1], ids=["nothing out", "a row out"])
@pytest.mark.parametrize("kind", ["pbs", "slurm"])
async def test_a_batch_that_outlasts_its_block_goes_on_the_next_with_one_yes(kind, tmp_path, out):
    """Too little of the block is left for a row: the batch asks, and one yes submits one job, once what runs on this
    one has come home. The block that was left is cancelled then."""
    w = _shares(kind, tmp_path)
    got, go = await _held(w, tmp_path, 2, more=1, own=True)
    bid, native = got.batch_id, _row(w)["native_id"]
    _aged(w, native, HOUR - 40)
    await governance.tick(w.app)
    for idx in range(2 - out):
        (tmp_path / f"go.{idx}").touch()
    got = await _until(w, bid, lambda got: got.counts.done == 2 - out)
    assert (got.phase, got.counts.backlog, _jobs(w)) == ("needs_confirmation", 1, 1), got
    got = await _batch(w, batch_id=bid, confirm_spend=True)
    if out:
        for _ in range(5):
            await work_queue.tick(w.app, bid)
        assert _jobs(w) == 1 and not _cancels(w)
    go.touch()
    await _until(w, bid, lambda _got: _jobs(w) == 2)
    assert w.sched.job(native)["state"] in ("CANCELLED", "COMPLETED", "FINISHED") and len(_cancels(w)) == 1
    [live] = [r for r in _rows(w) if r["state"] in JOB_LIVE]
    assert live["native_id"] != native
    w.exchange.start(w, hosts=HOSTS[:1], native=live["native_id"])
    got = await _until(w, bid)
    assert (got.counts.done, _began(tmp_path), _jobs(w)) == (3, ["0", "1", "2"], 2), got


async def _next_promised(w, tmp_path) -> tuple[str, str]:
    """A batch with a row still out on a block that has too little left for another, and the user's yes for the next
    block given: its id, and the job of the block in front."""
    got, _go = await _held(w, tmp_path, 2, more=1, own=True)
    bid, native = got.batch_id, _row(w)["native_id"]
    _aged(w, native, HOUR - 40)
    await governance.tick(w.app)
    (tmp_path / "go.0").touch()
    got = await _until(w, bid, lambda got: got.counts.done == 1)
    assert (got.phase, got.counts.backlog, _jobs(w)) == ("needs_confirmation", 1, 1), got
    await _batch(w, batch_id=bid, confirm_spend=True)
    assert w.app.batches[bid].next_block and _jobs(w) == 1
    return bid, native


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("said", ["a drain", "a refused stop"])
@pytest.mark.parametrize("kind", ["pbs", "slurm"])
async def test_the_yes_for_the_next_block_is_withdrawn(kind, tmp_path, said):
    """The user has asked for less since: once the row that is out comes home, no block is submitted for the rest."""
    w = _shares(kind, tmp_path)
    bid, native = await _next_promised(w, tmp_path)
    if said == "a drain":
        assert (await core._cancel(w.app, bid, "drain")).status == "draining"
    else:
        st = await stopping._stop_endpoint(w.app)
        assert st.status == "up" and bid in (st.notice or ""), st      # the row that is out holds the block
    assert not w.app.batches[bid].next_block
    (tmp_path / "go.1").touch()
    got = await _until(w, bid, lambda got: got.counts.done == 2)
    for _ in range(5):
        await work_queue.tick(w.app, bid)
    assert (_jobs(w), _began(tmp_path), w.app.shapes["compute"].block.driver.native) == (1, ["0", "1"], native), got


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("kind", ["pbs", "slurm"])
async def test_only_the_loop_submits_the_next_block(kind, tmp_path):
    """A `status` call has a time to answer in, and a submission may take minutes."""
    w = _shares(kind, tmp_path)
    bid, _native = await _next_promised(w, tmp_path)
    (tmp_path / "go.1").touch()
    await _row_over(w, bid, 1)
    for _ in range(100):
        if (got := await core._status(w.app, bid, detail="page")).counts.done == 2:
            break
        await asyncio.sleep(0.02)
    await core._status(w.app, bid, detail="page")
    assert (got.counts.done, _jobs(w)) == (2, 1) and w.app.batches[bid].next_block is not None, got
    await work_queue.tick(w.app, bid)
    assert _jobs(w) == 2


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("left", [None, "before", "as it is asked for"], ids=["connected", "left", "leaving"])
async def test_the_next_block_is_the_clients_whose_yes_it_is(left, tmp_path, monkeypatch):
    """The batch's loop is another client's, which started it, and a third asks about the batch after the yes. The block
    is asked for as the client that said yes to it, and as the agent; once that one has left, not at all, also when it
    leaves on the way to the block: the batch waits for a yes."""
    w = _shares("pbs", tmp_path)
    bid, native = await _next_promised(w, tmp_path)
    session = core.Core(w.app)
    client, other = session.new_client(), session.new_client()

    async def says(who, yes):
        return await core._run_batch(w.app.for_client(who), batch_id=bid, confirm_spend=yes,
                                     agent=core.Agent(client=who.client_key))

    for who, yes in ((other, True), (client, True), (other, False)):
        got = await says(who, yes)
    q = w.app.batches[bid]
    assert "resumed" in got.notice and q.next_block.by is client and _jobs(w) == 1, got
    if left == "before":
        session.release_client(client)
        assert q.next_block is None
        assert isinstance(q.backend.room(w.app, q, ledger_of(w.app).batch(bid)), pool_backend.Pause), "at once"
    elif left:
        real = bring_up._ensure_endpoint_up

        async def leaves(*a, **kw):
            session.release_client(client)
            return await real(*a, **kw)
        monkeypatch.setattr(bring_up, "_ensure_endpoint_up", leaves)
    (tmp_path / "go.1").touch()
    got = await _until(w, bid, lambda got: got.counts.done == 2 and (got.phase == "needs_confirmation" or not left))
    await work_queue.tick(w.app, bid)
    if left:
        assert (got.phase, _jobs(w), len(_rows(w))) == ("needs_confirmation", 1, 1), got
        assert ("needs the user's yes" if left == "before" else "has left") in str(got), got
        if left == "before":
            assert w.app.shapes["compute"].block.driver.native == native, "the block in front is left as it is"
    else:
        assert _jobs(w) == 2, got
        led = ledger_of(w.app)
        [row] = [j for j in led.jobs() if j["source"] == "pool_block" and j["native_id"] != native]
        assert led.envelope(row["envelope_id"])["approved_by"] == client.session_token, row
        assert w.app.shapes["compute"].confirmed_by == {client.client_key}


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("kind", ["pbs", "slurm"])
async def test_a_next_block_over_the_ceiling_pauses_the_batch_naming_it(kind, tmp_path, monkeypatch):
    """The user said yes, and what the first block holds leaves no room for a second under HPC_BRIDGE_ENVELOPE_MAX."""
    w = _shares(kind, tmp_path)
    bid, _native = await _next_promised(w, tmp_path)
    held = (await bring_up._ensure_endpoint_up(w.app)).envelope
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", f"{held.spent + held.committed} {held.unit}")
    (tmp_path / "go.1").touch()
    got = await _until(w, bid, lambda got: got.counts.done == 2 and got.phase == "needs_confirmation")
    assert "HPC_BRIDGE_ENVELOPE_MAX" in str(got) and _jobs(w) == 1, got
    assert ledger_of(w.app).batch(bid)["state"] == "needs_confirmation"


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("kind", ["pbs", "slurm"])
async def test_a_batch_s_next_block_is_a_new_one(kind, tmp_path, monkeypatch):
    """The block a batch moves on from is this session's still: no spend question names it as an earlier one, and the
    yes to the next block does not take it back."""
    monkeypatch.setattr(earlier, "VIEW_TTL_S", 0.0)   # the earlier blocks are looked for anew at every question
    w = _shares(kind, tmp_path)
    got, _go = await _held(w, tmp_path, 1, more=1, own=True)
    bid, native = got.batch_id, _row(w)["native_id"]
    _aged(w, native, HOUR - 60)
    await governance.tick(w.app)
    (tmp_path / "go.0").touch()
    await _until(w, bid, lambda got: got.phase == "needs_confirmation" and got.counts.done == 1)
    await _batch(w, batch_id=bid, confirm_spend=True)
    await _until(w, bid, lambda _got: _jobs(w) == 2, n=100)
    driver = w.app.shapes["compute"].block.driver
    assert driver.native not in (None, native) and driver.remaining_s() is None, driver.native


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("kind", ["pbs", "slurm"])
async def test_a_row_goes_out_only_where_it_ends_before_the_block_s_deadline(kind, tmp_path):
    """A block that waited most of a day in the queue ends at its deadline, with walltime left. A row has the smaller
    of the two: with too little the batch asks for the next block, and says why. What the old block may bill is counted
    by its walltime, for its deadline is no promise that its job is over."""
    w = _shares(kind, tmp_path)
    got, go = await _held(w, tmp_path, 1, more=1, own=True)
    bid, row, rt = got.batch_id, _row(w), w.app.shapes["compute"]
    ledger_of(w.app).update_job(row["id"], deadline=time.time() + 50)
    (tmp_path / "go.0").touch()
    got = await _until(w, bid, lambda got: got.counts.done == 1)
    assert (got.phase, got.counts.backlog, _began(tmp_path)) == ("needs_confirmation", 1, ["0"]), got
    assert "deadline" in ledger_of(w.app).batch(bid)["pause_reason"], got
    go.touch()
    await _batch(w, batch_id=bid, confirm_spend=True)
    await _until(w, bid, lambda _got: _jobs(w) == 2, n=100)
    assert rt.spend_accrued > 0.9 * cost.node_hours(HOUR, 1)
    w.exchange.start(w, hosts=HOSTS[:1], native=w.app.shapes["compute"].block.driver.native)
    got = await _until(w, bid)
    assert (got.counts.done, _began(tmp_path), _jobs(w)) == (2, ["0", "1"], 2), got


def _memory(monkeypatch, *readings) -> None:
    """What a node says of its memory, each time it is asked and then as the last: (its limit, what its programs hold
    of it) in MB."""
    real, left = counterpart_driver.parse_measure, list(readings)

    def measured(text):
        limit, idle = left.pop(0) if len(left) > 1 else left[0]
        return dataclasses.replace(real(text), mem_limit_mb=limit, mem_source="MemTotal", idle_mb=idle)

    monkeypatch.setattr(counterpart_driver, "parse_measure", measured)


NODE_MB = 11_264


@rowed
async def test_a_node_that_does_not_say_its_size_is_asked_again_while_a_batch_waits_for_it(w, monkeypatch):
    """Its rows go out once it has: a node with much to do may not answer in time, more than once."""
    real, left = counterpart_driver.parse_measure, [None] * 4
    monkeypatch.setattr(counterpart_driver, "parse_measure", lambda text: left.pop() if left else real(text))
    await _up(w)
    got = await _until(w, (await _batch(w, cores=1)).batch_id, n=200)
    assert (got.counts.done, left) == (2, []), got


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("said", [{}, {"cores": 1, "concurrency": 1}, {"cores": 1, "concurrency": 3}],
                         ids=["no size", "one at once", "three at once"])
async def test_a_batch_goes_on_after_a_restart_whatever_its_node_holds_then(tmp_path, monkeypatch, said):
    """A row nobody gave a memory has the block's share. What the block offers is the same to a later server, which
    asks the node again while its programs, and a row, hold more."""
    _memory(monkeypatch, (NODE_MB, 84), (NODE_MB, 93))
    w = _world("slurm", tmp_path)
    await _up(w)
    command, go = _gate(tmp_path)
    bid = (await _batch(w, command, 5, **said)).batch_id
    before = await _until(w, bid, lambda got: got.counts.in_flight == min(5, got.capacity))
    await w.app.reconciler.close()
    w2 = _later(w)
    await _taken_over(w2, _row(w)["native_id"])
    got = await _batch(w2, batch_id=bid, confirm_spend=True)
    assert got.phase == "admitting", got
    await _passes(w2, bid)
    got = await core._status(w2.app, bid, detail="page")
    assert (got.phase, got.sizing, got.capacity) == ("admitting", before.sizing, before.capacity), got
    go.touch()
    got = await _until(w2, bid)
    assert (got.counts.done, _jobs(w2)) == (5, 1), got


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("rows", [1, 3])
@pytest.mark.parametrize("memory", [None, 1.0, "all of it"], ids=["its share", "the user's", "the user's, all of it"])
async def test_a_batch_goes_on_the_next_block_with_a_share_of_that_one(tmp_path, monkeypatch, rows, memory):
    """A node of the same kind has a little less memory: a share is taken again there, as many rows at once. A size
    the user gave is what it is: it fits, or the batch asks."""
    kept = sizing.NODE_PROGRAM_MB
    _memory(monkeypatch, (NODE_MB, 84), (NODE_MB - 40, 84))
    w = _world("slurm", tmp_path)
    said = {} if memory is None else {"memory_gb": (NODE_MB - kept) / rows / 1024 if memory == "all of it" else memory}
    got, go = await _held(w, tmp_path, rows, more=1, concurrency=rows, **said)
    bid, native = got.batch_id, _row(w)["native_id"]
    first = got.sizing
    _aged(w, native, HOUR - 40)
    await governance.tick(w.app)
    go.touch()
    got = await _until(w, bid, lambda got: got.counts.done == rows)
    assert (got.phase, got.counts.backlog) == ("needs_confirmation", 1), got
    await _batch(w, batch_id=bid, confirm_spend=True)
    await _until(w, bid, lambda _got: _jobs(w) == 2)
    [live] = [r for r in _rows(w) if r["state"] in JOB_LIVE]
    w.exchange.start(w, hosts=HOSTS[:1], native=live["native_id"])
    if memory == "all of it" and rows == 1:
        got = await _until(w, bid, lambda got: got.phase != "admitting")
        assert (got.phase, got.sizing.memory_gb) == ("needs_sizing", first.memory_gb), got
        return
    got = await _until(w, bid)
    slots = 2 if memory == "all of it" else rows   # the user's own: a row fewer at once
    assert (got.counts.done, got.sizing.slots) == (rows + 1, slots), got
    if memory is None:
        share = (NODE_MB - 40 - kept) // rows
        assert (got.sizing.memory_gb, got.sizing.defaulted) == (round(share / 1024, 2), ["memory_gb"]), got
    else:
        assert got.sizing.memory_gb == first.memory_gb, got


async def _passes(w, bid, n=5) -> None:
    for _ in range(n):
        await work_queue.tick(w.app, bid)
        await asyncio.sleep(0.02)


def _left(w, bid) -> list[str]:
    """The jobs that a cancel of the batch would name as ones that can still bill."""
    q = w.app.batches[bid]
    return [b.job_id for b in q.backend.blocks_left(w.app, q, ledger_of(w.app).batch(bid))]


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("what", ["a row", "a command"])
async def test_the_block_a_batch_moves_on_from_runs_on_under_an_earlier_server_s_work(w, tmp_path, watched, what):
    """A row of another batch, or a command, that a server now gone sent. The next block comes at the yes. The one
    before bills on beside it, named, and is ended once its node says that nothing runs there."""
    got, _ = await _held(w, tmp_path, 1, more=1, memory_gb=0.1)   # (the default is all a row's share: no room beside it)
    bid, native = got.batch_id, _row(w)["native_id"]
    script = f"touch {tmp_path}/on; until [ -e {tmp_path}/end ]; do sleep 0.05; done; echo late"
    if what == "a row":
        other = (await _batch(w, script + "-{x}", 1, cores=1, memory_gb=0.1)).batch_id
    else:
        other, sent = None, await commands._run_shell(w.app, script, agent_call=True, sync_wait=0.2)
    await _until(w, bid, lambda _got: (tmp_path / "on").exists())
    await w.app.reconciler.close()
    w2 = _later(w)
    for b in filter(None, (bid, other)):
        await _until(w2, b, lambda _got, b=b: bool(w2.app.batches[b].backend.found))
    await _taken_over(w2, native)
    assert (await _batch(w2, batch_id=bid, confirm_spend=True)).phase == "admitting"
    _aged(w2, native, HOUR - 40)
    await governance.tick(w2.app)
    (tmp_path / "go.0").touch()
    got = await _until(w2, bid, lambda got: got.counts.done == 1)
    assert got.phase == "needs_confirmation", got
    got = await _batch(w2, batch_id=bid, confirm_spend=True)
    await _until(w2, bid, lambda _got: _jobs(w2) == 2)
    await _passes(w2, bid)
    assert not _cancels(w2) and native in _left(w2, bid) and _billing(w2, native) in JOB_LIVE
    assert native in (await core._status(w2.app, bid)).notice
    (tmp_path / "end").touch()
    if other is not None:
        done = await _until(w2, other, lambda got: not got.counts.in_flight)
        assert (_states(done), done.results[0].tail.strip()) == (["done"], "late-0"), done
    else:
        for _ in range(100):
            out = await commands._poll_task(w2.app, sent.globus_task_id, wait=0.3)
            if out.phase != "running":
                break
        assert (out.phase, out.exit_code, out.stdout.strip()) == ("complete", 0, "late"), out
    await _until(w2, bid, lambda _got: _billing(w2, native) not in JOB_LIVE)
    assert len(_cancels(w2)) == 1 and native not in _left(w2, bid)
    assert native not in (await core._status(w2.app, bid)).notice


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("kind", ["pbs", "slurm"])
async def test_a_command_that_goes_out_as_the_batch_moves_on_is_waited_for(kind, tmp_path, monkeypatch):
    """The batch's pass waits for the lock that the command is being sent under: what runs on the block is asked once
    the pass has it."""
    w = _shares(kind, tmp_path)
    got, _ = await _held(w, tmp_path, 2, more=1, own=True)
    bid, native = got.batch_id, _row(w)["native_id"]
    _aged(w, native, HOUR - 60)
    await governance.tick(w.app)
    (tmp_path / "go.0").touch()
    got = await _until(w, bid, lambda got: got.counts.done == 1)
    assert got.phase == "needs_confirmation", got
    await _batch(w, batch_id=bid, confirm_spend=True)
    await _passes(w, bid, 3)
    assert _jobs(w) == 1
    (tmp_path / "go.1").touch()
    for _ in range(200):
        if all(s.handle.done() for s in w.app.batches[bid].sent.values()):
            break
        await asyncio.sleep(0.02)
    real, inside = commands._ensure_warm_runner, asyncio.Event()

    async def slow(app, shape, **kw):   # the check a command makes under the lock takes a moment
        got = await real(app, shape, **kw)
        inside.set()
        await asyncio.sleep(0.5)
        return got

    monkeypatch.setattr(commands, "_ensure_warm_runner", slow)
    call = asyncio.create_task(commands._run_shell(
        w.app, f"until [ -e {tmp_path}/end ]; do sleep 0.05; done; echo fine", agent_call=True, sync_wait=0.2))
    await inside.wait()
    await work_queue.tick(w.app, bid)   # the batch's loop, meanwhile
    out = await call
    await _passes(w, bid)
    assert out.phase == "running" and _jobs(w) == 1 and not _cancels(w), out
    (tmp_path / "end").touch()
    for _ in range(100):
        if out.phase != "running":
            break
        out = await commands._poll_task(w.app, out.task_id, wait=0.3)
    assert (out.phase, out.exit_code, out.stdout.strip()) == ("complete", 0, "fine"), out
    await _until(w, bid, lambda _got: _jobs(w) == 2 and _billing(w, native) not in JOB_LIVE)
    assert len(_cancels(w)) == 1


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("then", ["nothing", "the yes again", "ensure_endpoint_up"])
@pytest.mark.parametrize("kind", ["pbs", "slurm"])
async def test_a_yes_cut_off_as_the_batch_moves_on_leaves_no_block_unnamed(kind, tmp_path, request, then):
    """The client drops the call once the next block's job is submitted: the block before is named and ended by what
    comes next, and no third job is asked for."""
    if then == "nothing":
        request.getfixturevalue("watched")
    w = _shares(kind, tmp_path)
    got, go = await _held(w, tmp_path, 1, more=1, own=True)
    bid, native = got.batch_id, _row(w)["native_id"]
    _aged(w, native, HOUR - 60)
    await governance.tick(w.app)
    (tmp_path / "go.0").touch()
    await _until(w, bid, lambda got: got.phase == "needs_confirmation" and got.counts.done == 1)
    w.exchange.dead.update(w.exchange.nodes)   # so that the call, if it gets that far, cannot end the block itself
    call = asyncio.create_task(_batch(w, batch_id=bid, confirm_spend=True))
    for _ in range(100000):
        await asyncio.sleep(0)
        if _jobs(w) == 2 or call.done():
            break
    assert not call.done()
    call.cancel()
    await asyncio.gather(call, return_exceptions=True)
    assert native in _left(w, bid) and native in (await core._status(w.app, bid)).notice
    w.exchange.dead.clear()
    if then == "nothing":
        await _until(w, bid, lambda _got: _billing(w, native) not in JOB_LIVE)
    elif then == "the yes again":
        assert (await _batch(w, batch_id=bid, confirm_spend=True)).phase == "admitting"
    else:
        assert native in (await bring_up._ensure_endpoint_up(w.app)).notice
    assert len(_cancels(w)) == 1 and _billing(w, native) not in JOB_LIVE and native not in _left(w, bid)
    if then != "the yes again":
        assert (await _batch(w, batch_id=bid, confirm_spend=True)).phase == "admitting"
    [live] = [r for r in _rows(w) if r["state"] in JOB_LIVE]
    w.exchange.start(w, hosts=HOSTS[:1], native=live["native_id"])
    go.touch()
    got = await _until(w, bid)
    assert (got.counts.done, _began(tmp_path), _jobs(w)) == (2, ["0", "1"], 2), got


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("then", ["finish", "abort"])
async def test_a_stop_waits_for_the_rows_and_says_down_once_no_job_is_listed(w, tmp_path, monkeypatch, then):
    """With rows out the stop ends nothing, and nothing more goes out. Once they ended, or were aborted, it ends the
    block, and says `down` only when the scheduler lists it no more."""
    monkeypatch.setattr(counterpart_driver, "RELEASE_S", 0.2)
    got, go = await _held(w, tmp_path, 2, more=1)
    bid = got.batch_id
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, st.block_job_id, _cancels(w)) == ("up", _row(w)["native_id"], []) and bid in st.notice, st
    if then == "finish":
        go.touch()
    else:
        await core._cancel(w.app, bid, "abort")
    got = await _until(w, bid, lambda got: not got.counts.in_flight)
    assert _states(got) == (["done", "done", "backlog"] if then == "finish" else ["cancelled"] * 3), got
    w.sched.knob(cancel_lag=1000)
    st = await stopping._stop_endpoint(w.app)
    assert st.status == "draining" and st.spend_stopped is not True and len(_cancels(w)) == 1, st
    w.sched.set(_row(w)["native_id"], cancel_reads=0)   # it left the listing
    st = await stopping._stop_endpoint(w.app)
    assert (st.status, st.spend_stopped, _row(w)["state"] in JOB_LIVE) == ("down", True, False), st
    for _ in range(5):
        await work_queue.tick(w.app, bid)
    assert (_jobs(w), _began(tmp_path), len(_asked_to_run(w))) == (1, ["0", "1"], 2)


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("ends", [True, False], ids=["it ends", "it does not"])
async def test_a_batch_sends_no_row_to_a_block_that_a_stop_is_releasing(w, tmp_path, monkeypatch, ends):
    """The rows of a batch that is asked for while the stop waits for the scheduler: they would end with the job. They
    stay in the backlog, and the batch asks for the yes to another block, whether or not the stop saw this one end."""
    await _up(w)
    if not ends:
        monkeypatch.setattr(counterpart_driver, "RELEASE_S", 2.0)
    w.sched.knob(cancel_lag=1000)
    stop = asyncio.create_task(stopping._stop_endpoint(w.app))
    while not _cancels(w):
        await asyncio.sleep(0.01)
    got = await _batch(w, _gate(tmp_path)[0], 2, cores=1, concurrency=2)
    for _ in range(5):
        await work_queue.tick(w.app, got.batch_id)
    assert not stop.done() and (_asked_to_run(w), w.app.shapes["compute"].batch_inflight) == ([], 0)
    if ends:
        w.sched.set(_row(w)["native_id"], cancel_reads=0)   # it left the listing
    assert (await stop).status == ("down" if ends else "draining")
    got = await _until(w, got.batch_id, lambda got: got.phase == "needs_confirmation")
    assert (got.counts.backlog, _began(tmp_path), _asked_to_run(w)) == (2, [], [])


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("sent", ["rows", "a command"])
async def test_a_stop_refuses_for_work_sent_while_it_asked_the_node(w, tmp_path, monkeypatch, sent):
    await _up(w)
    real, (command, go) = counterpart_driver.still_running, _gate(tmp_path)

    async def asked(*a, **kw):
        found = await real(*a, **kw)
        if sent == "rows":
            await _batch(w, command, 2, cores=1, concurrency=2)
        else:
            await commands._run_shell(w.app, command.replace("{x}", "0"), agent_call=True, sync_wait=0.1)
        return found

    monkeypatch.setattr(counterpart_driver, "still_running", asked)
    st = await stopping._stop_endpoint(w.app)
    go.touch()   # what it sent ends with the test
    assert (st.status, st.block_job_id, st.spend_stopped, _cancels(w)) == ("up", _row(w)["native_id"], False, []), st


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("kind", ["pbs", "slurm"])
async def test_a_stop_beside_the_batch_s_submit_leaves_no_job(kind, tmp_path, monkeypatch):
    """The stop arrives while the batch's own yes is submitting its block: whichever is first, nothing runs after it."""
    w = _shares(kind, tmp_path)
    real, gate, there = node_job.submit, asyncio.Event(), asyncio.Event()

    async def slow(app, job):
        there.set()
        await gate.wait()
        return await real(app, job)

    monkeypatch.setattr(node_job, "submit", slow)
    said = {"cores": 1, "concurrency": 2}
    await _batch(w, **said)
    yes = asyncio.create_task(_batch(w, confirm_spend=True, **said))
    await there.wait()
    stop = asyncio.create_task(stopping._stop_endpoint(w.app))
    await asyncio.sleep(0.1)
    gate.set()
    got, st = await asyncio.gather(yes, stop)
    if st.status != "down":
        st = await stopping._stop_endpoint(w.app)
    assert (st.status, st.spend_stopped) == ("down", True), st
    assert not [r for r in _rows(w) if r["state"] in JOB_LIVE]
    assert all(j["state"] not in ("PENDING", "RUNNING") for j in w.sched.jobs().values() if j["name"].startswith("hpcb-"))
    before = _jobs(w)
    if got.batch_id:
        for _ in range(5):
            await work_queue.tick(w.app, got.batch_id)
        assert (await core._status(w.app, got.batch_id)).counts.backlog == 2
    assert _jobs(w) == before <= 1 and not _asked_to_run(w)


@pytest.mark.slow
@rowed
async def test_two_facilities_each_run_a_batch_of_their_own(tmp_path):
    a, b = _two(tmp_path)
    held = {}
    for v in (a, b):
        native = (await _yes(v)).block_job_id
        v.exchange.start(v, hosts=HOSTS[:1], native=native)
        assert (await bring_up._ensure_endpoint_up(v.app)).status == "up"
        got, go = await _held(v, v.tmp, 2, more=1, up=False)
        held[native] = (v, got.batch_id, go)
    rows = {r["native_id"]: r for r in _rows(a)}
    for native, (v, bid, _go) in held.items():
        led = ledger_of(v.app)
        assert {t["task_id"].partition(":")[0] for t in led.tasks(bid) if t["task_id"]} == {rows[native]["id"]}
        assert v.app.shapes["compute"].block.rows == 2
    [(one, first, _), (two, second, go)] = held.values()
    agents = {v.app.shapes["compute"].block.driver.agent: bid for v, bid, _go in held.values()}
    assert {(node, args["request"].rsplit("-", 3)[0]) for node, action, args in one.exchange.calls
            if action == "run" and args.get("request", "").startswith("batch-")} == set(agents.items())
    _block_over(one)
    _ran(one, next(iter(held)), 900)
    got = await _until(one, first, lambda got: not got.counts.in_flight)
    assert _states(got) == ["lost", "lost", "backlog"], got
    down = await stopping._stop_endpoint(one.app)
    assert (down.status, _cancels(two)) == ("down", []), down
    [ended, live] = [next(r for r in _rows(a) if r["native_id"] == native) for native in held]
    assert (round(ended["charged"], 3), live["charged"] or 0.0, live["state"] in JOB_LIVE) == (0.25, 0.0, True)
    assert (await core._status(two.app, second, detail="page")).counts.in_flight == 2
    go.touch()
    got = await _until(two, second)
    assert (got.counts.done, _began(two.tmp), _began(one.tmp)) == (3, ["0", "1", "2"], ["0", "1"]), got


@pytest.mark.slow
@rowed
async def test_a_block_does_not_end_as_idle_under_a_row(w, tmp_path):
    got, go = await _held(w, tmp_path, 2)
    for _ in range(3):
        w.clock.advance(warmth._idle_window(w.app) + 60)
        w.exchange.tick()
    await work_queue.tick(w.app, got.batch_id)
    assert w.sched.job(_row(w)["native_id"])["state"] == "RUNNING"
    st = await bring_up._ensure_endpoint_up(w.app)
    assert (st.status, w.app.shapes["compute"].block.rows) == ("up", 2), st
    go.touch()
    got = await _until(w, got.batch_id)
    assert (got.counts.done, _began(tmp_path), len(_submits(w))) == (2, ["0", "1"], 1), got


@pytest.mark.slow
@rowed
async def test_a_row_whose_send_had_no_answer_runs_once(w, tmp_path):
    await _up(w)
    w.exchange.lose_answer.update(w.exchange.nodes)
    got = await _batch(w, f"echo ran >> {tmp_path}/log; echo done", 1, cores=1)
    got = await _until(w, got.batch_id)
    assert (got.counts.done, (tmp_path / "log").read_text().split()) == (1, ["ran"]), got
    assert len(_asked_to_run(w)) == 2 and len(set(_asked_to_run(w))) == 1


def _globus(w) -> _BashRunner:
    """Compute blocks of Globus Compute's in this world, of eight workers: one runner, which runs its rows here."""
    g = _BashRunner(w.tmp, live=True, canary=dataclasses.replace(_canary(), worker_count=8))
    real = w.app.runner_factory
    w.app.runner_factory = lambda eid, user_endpoint_config=None, **kw: (
        g if (user_endpoint_config or {}).get("compute") else real(eid, user_endpoint_config, **kw))
    return g


async def _served(g, i) -> None:
    """The service has the result of the `i`-th row that Globus Compute was given."""
    for _ in range(500):
        if g.futures[i].done():
            break
        await asyncio.sleep(0.02)
    g.rest[g.futures[i].task_id] = ("success", g.futures[i].result(0))


@pytest.mark.slow
@rowed
async def test_a_batch_on_an_endpoint_the_user_runs_goes_through_globus_compute(w, tmp_path):
    _names_none(w)
    g = _globus(w)
    await _yes(w)
    got = await _until(w, (await _batch(w, "echo out-{x}", 3, cores=1, concurrency=2)).batch_id)
    assert (got.counts.done, [r.tail.strip() for r in got.results]) == (3, ["out-0", "out-1", "out-2"]), got
    led = ledger_of(w.app)
    assert led.batch(got.batch_id)["backend"] == "session_block"
    assert [t["task_id"] for t in led.tasks(got.batch_id)] == [f.task_id for f in g.futures]
    assert not (w.exchange.calls or w.exchange.boxes or _submits(w)) and not list(tmp_path.rglob("chunks"))


OWN = "its rows' own"


async def _window(w, tmp_path, block, **said):
    """What a batch of eight rows is told of the block it runs on, with as many of them out as go: (window, size, what
    the block is). `block`: how the session's own is asked for; `OWN`: it has none, and the batch brings its own."""
    tmp_path.mkdir(exist_ok=True)
    command, go = _gate(tmp_path)
    if block != OWN:
        await _yes(w, **block)
    got = await _batch(w, command, 8, **said)
    if block == OWN:
        got = await _batch(w, command, 8, confirm_spend=True, **said)
    w.exchange.start(w, hosts=HOSTS[:1], native=_row(w)["native_id"])
    if block != OWN:
        assert (await _yes(w, **block)).status == "up"
    got = await _until(w, got.batch_id, lambda got: got.counts.in_flight == min(8, got.capacity))
    go.touch()
    await _until(w, got.batch_id)
    rt = w.app.shapes["compute"]
    return got.capacity, got.sizing, backends.for_batch(w.app, got.batch_id, rt).measure(w.app, rt)


@pytest.mark.slow
@rowed
@pytest.mark.parametrize(("block", "queue", "said", "asked"), [
    (OWN, SHARED, {"cores": 1, "concurrency": 3}, 4),
    ({"cores": 3}, SHARED, {}, 3), ({"cores": 3}, SHARED, {"cores": 1, "concurrency": 6}, 3),
    ({"whole_node": True}, SHARED, {}, 16), ({"whole_node": True}, SHARED, {"cores": 1, "concurrency": 3}, 16),
    ({}, SHARED.model_copy(update={"cores": None}), {}, 1024),
    ({}, SHARED.model_copy(update={"cores": None}), {"cores": 1, "concurrency": 3}, 1024),
], ids=["its own", "a slice", "a slice, sized", "a whole node", "a whole node, sized", "of unknown cores",
        "of unknown cores, sized"])
async def test_a_batch_s_window_and_size_are_its_block_s(tmp_path, monkeypatch, block, queue, said, asked):
    """`asked` is the number of workers the block's size gives, and a block never has more than its node has CPUs. One
    worker stays free for a command. What the node's job inherited from the worker that submitted it, the login
    shape's, says nothing of its block."""
    monkeypatch.setenv("PARSL_WORKER_COUNT", "2")
    _memory(monkeypatch, (None, None))   # (not said, whatever machine this runs on: the memory's share is below)
    w = _shares("slurm", tmp_path / "node", queue)
    capacity, sizing, measure = await _window(w, tmp_path / "rows", block, **said)
    workers = min(asked, w.app.shapes["compute"].block.driver.measure.cpus)
    assert measure.workers == workers > 1
    most = said.get("concurrency", workers)
    assert capacity == sizing.slots == min(workers - 1, most)
    assert sizing.bound_by == ("concurrency" if most < workers else "workers")
    assert (sizing.cores, sizing.memory_gb, sizing.gpus, sizing.pin) == (1, None, 0, True)


@rowed
async def test_a_batch_s_record_says_what_ran_it(w):
    """To a server that knows no block of it: one taken over after a restart."""
    await _up(w)
    bid = (await _until(w, (await _batch(w, cores=1)).batch_id)).batch_id
    led, rt = ledger_of(w.app), w.app.shapes["compute"]
    kinds = []
    for word in ("counterpart_block", "session_block", None):
        led.update_batch(bid, backend=word)
        kinds.append(type(backends.for_batch(w.app, bid)))
        assert type(backends.for_batch(w.app, bid, rt)) is counterpart_block.CounterpartSessionBlock   # the block there is
    assert kinds == [counterpart_block.CounterpartSessionBlock, session_block.SessionBlock, session_block.SessionBlock]


@pytest.mark.slow
@rowed
async def test_a_row_out_is_counted_once_and_shares_no_worker(w, tmp_path):
    got, go = await _held(w, tmp_path, 2)
    rt, q = w.app.shapes["compute"], w.app.batches[got.batch_id]
    assert q.backend.config_hash() == pool_backend.uec_hash(rt) and not q.backend.shares_worker(rt)
    sent = next(iter(q.sent.values()))
    for _ in range(2):
        q.backend.dropped(w.app, sent)
        assert (rt.batch_inflight, rt.block.rows) == (1, 1)
    go.touch()
    assert (await _until(w, got.batch_id)).counts.done == 2
    assert (rt.batch_inflight, rt.block.rows) == (0, 0)


async def _lease_lost(w, monkeypatch, bid):
    """Another server has the batch's lease from now on: this one lets go of its rows."""
    with monkeypatch.context() as m:
        m.setattr(type(ledger_of(w.app)), "heartbeat", lambda self, *a, **k: False)
        await work_queue.tick(w.app, bid)
    assert bid not in w.app.batches


@pytest.mark.slow
@rowed
async def test_a_node_job_keeps_nothing_of_the_rows_another_server_took_over(w, tmp_path, monkeypatch):
    """Rows let go of are kept only for a block whose end is presumed by the clock, which they hold off. A node job's end
    is asked for: its rows still run, count nowhere here, and say nothing of the block that comes after it."""
    got, go = await _held(w, tmp_path, 2)
    rt = w.app.shapes["compute"]
    assert (rt.batch_inflight, rt.block.rows) == (2, 2)
    await _lease_lost(w, monkeypatch, got.batch_id)
    assert w.app.let_go_rows == [] and (rt.batch_inflight, rt.block.rows) == (0, 0)
    go.touch()
    for i in range(2):
        await _row_over(w, got.batch_id, i)
    assert _began(tmp_path) == ["0", "1"]


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("end", ["finish", "abort", "let go"])
@pytest.mark.parametrize(("first", "kind"), [("globus", "pbs"), ("node", "slurm")])
async def test_a_batch_resumed_on_the_other_kind_of_block_settles_what_the_first_one_has_out(
        first, kind, end, tmp_path, monkeypatch):
    """A restart, and the block of the new yes is of the other kind (the batch moved to the facility's other route, or an
    older hpc-bridge sent the rows), with two rows out: they stay with the kind that sent them, and the third goes to
    the block that the new yes brought. Each runs once."""
    _memory(monkeypatch, (None, None))   # (it bounds no window here, whatever machine this runs on)
    w = _world(kind, tmp_path)
    if first == "globus":
        _names_none(w)
        g = _globus(w)
        assert (await _yes(w)).status == "up"
    else:
        await _up(w, walltime="00:30:00")   # not the terms the later server's yes is for
    got, go = await _held(w, tmp_path, 2, more=1, up=False)
    bid = got.batch_id
    await w.app.reconciler.close()
    w2 = _later(w)
    w2.app.facility.profile.scheduler = kind if first == "globus" else None
    if first == "globus":
        w2.login.task_client = g.task_client
    else:
        w2.tmp, g = w.tmp, _globus(w2)
        assert (await _yes(w2)).status == "needs_confirmation"   # it names the block still there
    assert (await _yes(w2)).status in ("up", "provisioning")
    got = await _batch(w2, batch_id=bid, confirm_spend=True)
    q, led = w2.app.batches[bid], ledger_of(w2.app)
    assert got.phase == "admitting" and isinstance(q.backend, counterpart_block.Handover), got
    assert led.batch(bid)["backend"] == ("counterpart_block" if first == "globus" else "session_block")
    if first == "globus":
        w2.exchange.start(w2, hosts=HOSTS[:1], native=_rows(w2)[-1]["native_id"])
    (tmp_path / "go.0").touch()
    if first == "globus":
        await _served(g, 0)
    await _until(w2, bid, lambda _got: len(_began(tmp_path)) == 3)
    got = await _until(w2, bid, lambda got: got.counts.done == 1)
    assert _states(got) == ["done", "in_flight", "in_flight"] and _jobs(w2) == 1, got
    left = q.backend.blocks_left(w2.app, q, led.batch(bid))   # the one block, once, and in its own kind's words
    assert [b.how_to_end.startswith("stop_endpoint()") for b in left] == [first == "globus"], left
    assert len(g.futures) == (2 if first == "globus" else 1)
    if end == "let go":   # to another server: of what this one sent, only a row of Globus Compute's is kept
        await _lease_lost(w2, monkeypatch, bid)
        assert [r.index for r in w2.app.let_go_rows] == ([] if first == "globus" else [2])
        assert w2.app.shapes["compute"].batch_inflight == 0
        go.touch()
        await _served(g, len(g.futures) - 1)
        return
    if end == "finish":
        go.touch()
    else:
        await core._cancel(w2.app, bid, "abort")
    if first == "globus":
        await _served(g, 1)
    got = await _until(w2, bid, lambda got: got.phase in ("done", "cancelled") and not got.counts.in_flight)
    assert _states(got) == ["done"] + (["done"] * 2 if end == "finish" else ["cancelled"] * 2), got
    assert _began(tmp_path) == ["0", "1", "2"] and not _cancels(w2)
    assert w2.app.shapes["compute"].batch_inflight == 0


@pytest.mark.parametrize("read", ["whole", "one still runs", "not read"])
async def test_a_row_with_no_id_is_looked_for_in_the_task_groups_beside_the_node_s_rows(pbs, read):
    """One row out has the name the node program knows it by, and another has none: it may be a task of the batch's
    group. The service is asked for the group, and only its answer says that every task was accounted for."""
    asked, theirs = [], pool_backend.Recovered(
        strays=[("task-1", pool_backend.Answer())] if read == "whole" else [], pending=read == "one still runs",
        complete=read == "whole")

    async def service(app, q, known, groups, recorded):
        asked.append((dict(known), list(groups)))
        return theirs

    node, came = counterpart_block.CounterpartSessionBlock("batch-1", None), asyncio.get_running_loop().create_future()
    came.set_result(pool_backend.Answer())
    node.found["job-1:0.0"] = came
    both = counterpart_block.Handover(now=node, before=types.SimpleNamespace(recover=service))
    got = await both.recover(pbs.app, pool_backend.Queue("batch-1", both), {"job-1:0.0": "0.0"}, ["group-1"], frozenset)
    assert asked == [({}, ["group-1"])], asked
    assert (list(got.answers), got.strays, got.pending, got.complete) == (
        ["0.0"], theirs.strays, theirs.pending, theirs.complete), got


@pytest.mark.slow
@rowed
async def test_a_row_presumed_lost_is_settled_by_its_block_s_end(w, tmp_path, monkeypatch):
    """Its clock ran out in a server that could not reach the node. It is not sent again on that; what it left counts
    once the block's job is over."""
    got, _ = await _held(w, tmp_path, 2, more=1, idempotent=True)
    bid = got.batch_id
    await w.app.reconciler.close()
    w.exchange.dead.update(w.exchange.nodes)
    w2 = _later(w)
    monkeypatch.setattr(work_queue, "presumed_lost", functools.partial(work_queue.presumed_lost, grace_s=-HOUR))
    got = await _until(w2, bid, lambda got: got.counts.presumed_lost == 2)
    (tmp_path / "go.0").touch()
    await _row_over(w, bid, 0)
    for _ in range(5):
        await work_queue.tick(w2.app, bid)
    assert (await core._status(w2.app, bid)).counts.presumed_lost == 2
    _block_over(w)
    got = await _until(w2, bid, lambda got: not got.counts.presumed_lost)
    assert _states(got) == ["done", "backlog", "backlog"] and got.phase == "needs_confirmation", got


@pytest.mark.slow
@rowed
async def test_rows_presumed_lost_keep_the_loop_for_a_day_at_most(w, tmp_path, monkeypatch):
    """The scheduler tells the end of the job they ran on, so the loop of a batch that admits nothing more goes on for
    them. It may never say: PRESUMED_WATCH_S past their walltime the loop ends."""
    got, _ = await _held(w, tmp_path, 2, more=1)
    bid = got.batch_id
    await w.app.reconciler.close()
    w.exchange.dead.update(w.exchange.nodes)
    w2 = _later(w)
    monkeypatch.setattr(work_queue, "presumed_lost", functools.partial(work_queue.presumed_lost, grace_s=-HOUR))
    await _until(w2, bid, lambda got: got.counts.presumed_lost == 2)
    await core._cancel(w2.app, bid, "drain")
    led = ledger_of(w2.app)
    assert led.batch(bid)["state"] != "admitting" and work_queue._rest_s(w2.app, bid) is not None
    now = time.time()
    monkeypatch.setattr(work_queue, "_now", lambda: now + work_queue.PRESUMED_WATCH_S + 60)
    assert work_queue._rest_s(w2.app, bid) is None


@pytest.mark.slow
@rowed
async def test_a_node_that_starts_nothing_pauses_the_batch(w, monkeypatch):
    """Its rows would go round for as long as the block bills. They wait for the user's yes, and none has run."""
    await _up(w)
    real = node_job.run

    async def run(*a, **kw):
        return node_job.Declined("not_staged", "its files are not there", "", False)

    monkeypatch.setattr(node_job, "run", run)
    got = await _batch(w, "echo out-{x}", 2, cores=1, concurrency=1)
    got = await _until(w, got.batch_id, lambda got: got.phase == "needs_confirmation")
    assert (got.counts.backlog, got.counts.in_flight) == (2, 0) and "not there" in got.reason, got
    monkeypatch.setattr(node_job, "run", real)
    assert (await _batch(w, batch_id=got.batch_id, confirm_spend=True)).phase == "admitting"
    got = await _until(w, got.batch_id)
    assert (got.counts.done, _jobs(w)) == (2, 1), got


# ---- any order of what can happen ------------------------------------------------------------------------------------

DOES = ["quick", "held", "fails"]
# What an agent sends, as a program of its own: `began` and `ended` in its log $1, and beside it, while it runs, its job
# and its process. An attempt that finds an earlier one at work says that one's job.
WORK = """\
if [ -e "$1.at" ] && read -r job pid < "$1.at" && kill -0 "$pid" 2>/dev/null; then echo "$job" >> "$1.beside"; fi
job=${SLURM_JOB_ID:-$PBS_JOBID}
echo "${job%%.*} $$" > "$1.at"
echo began >> "$1"
if [ "$3" = held ]; then until [ -e "$2" ]; do sleep 0.05; done; fi
echo "$4"
rm -f "$1.at"
echo ended >> "$1"
if [ "$3" = fails ]; then exit 3; fi
"""


class Sent:
    """One command an agent sent: what it does, and what was said of it."""

    def __init__(self, does: str, session: str) -> None:
        self.does, self.session = does, session
        self.handle: str | None = None    # to poll it, in this server
        self.durable: str | None = None   # in any
        self.dropped = False              # its call was cancelled
        self.said: ShellOutcome | None = None
        self.went = True                  # False: the answer says nothing was sent


class AnyOrder:
    """Random calls and random trouble on one session's block, held after each step against what really happened: the
    jobs the fake scheduler has, and a line that every command writes as it starts and as it ends. The ledger's clock
    goes with the facility's, and either wait may last for hours."""

    BUSY = (0.0, 0.0, 0.02, 0.1)   # how often a write finds the ledger held by another process, when things go wrong

    def __init__(self, kind: str, tmp_path: Path, monkeypatch, seed: int) -> None:
        self.w, self.dir, self.mp, self.r = _world(kind, tmp_path), tmp_path, monkeypatch, random.Random(seed)
        _both_clocks(monkeypatch)
        self.log: list[str] = []
        self.sent: list[Sent] = []
        self.yeses = 0
        self.queued: dict[str, float] = {}   # when each job came into the queue
        self.asked: set[str] = set()         # the jobs that a stop, a teardown or somebody else ended, or could have
        self.unread: set[str] = set()        # the jobs that a yes could not see, or take: the question before it said so
        self.slept = 0.0
        self.cold = 0.0                   # how often the login shape does not answer
        self.busy = 0.0
        self.well = True                  # nothing is wrong: a question names every job that is listed...
        self.stopping = 0                 # ...that no stop is ending meanwhile
        self.silent: set[str] = set()     # nodes that do not answer though their job runs
        self.unbound: list[str] = []      # the login commands of a session with no endpoint: each would stand one up
        self.stopped: set[str] = set()    # the jobs that ended in a stop or a teardown
        self.torn: set[str] = set()       # those of a teardown: the user's word on all that runs there
        self.others: set[str] = set()     # those that hpc-bridge had no part in the end of
        self.left: set[str] = set()       # those of the blocks a switch let go of
        self.cut: list[str] = []          # the work that a cancel of hpc-bridge's ended
        self.clipped: set[int] = set()    # commands that ended as their block did
        (tmp_path / "work.sh").write_text(WORK)
        # how soon the blocks let go of are looked at with no call for it
        monkeypatch.setattr(counterpart_driver, "LEAVING_EVERY_S", self.r.choice([0.05, HOUR]))
        monkeypatch.setattr(counterpart_driver, "LEAVING_MAX_S", 0.2)
        ends = counterpart_driver._end_left

        async def end_left(app):
            self.let_go()
            return await ends(app)

        monkeypatch.setattr(counterpart_driver, "_end_left", end_left)
        monkeypatch.setattr(counterpart, "exit_within", lambda s: None)   # they end this process
        monkeypatch.setattr(counterpart, "cancel_if_left", lambda *a: None)
        monkeypatch.setattr(counterpart_driver, "KILL_AFTER_S", 0.2)
        if not os.path.isdir("/proc"):
            monkeypatch.setattr(counterpart.Node, "_marked", _by_posix_session)
        _kill_logins(monkeypatch, self._broken)
        self.gone = _deletes(self.w)
        real = Ledger._tx

        def tx(led, immediate=False):
            if immediate and self.r.random() < self.busy:
                self.log.append("  (the ledger is busy)")
                raise LedgerBusy("another process holds the ledger")
            return real(led, immediate)

        monkeypatch.setattr(Ledger, "_tx", tx)

    def _broken(self, cmd: str) -> bool | str:
        if self.w.app.state.endpoint_id is None and sched_channel.call_changed(self.w.app) is None:
            self.unbound.append(cmd)   # (one of a call bound to the endpoint torn down is refused, not sent)
        return self.r.random() < self.cold and self.r.choice([True, "unsent"])

    # -- the agent's calls --

    def _terms(self) -> dict[str, str]:
        return self.r.choice([{}, {}, {}, {"walltime": "00:30:00"}, {"walltime": "01:00:00"}])

    async def yes(self, terms: dict[str, str] | None = None) -> None:
        self.yeses += 1
        terms = self._terms() if terms is None else terms
        up, had, late = self.up(), set(self.w.sched.jobs()), self.late()
        st = await _yes(self.w, **terms)
        self.log.append(f"  -> yes{terms or ''}: {st.status} {st.block_job_id} {st.notice}")
        self._names(st, up)
        jobs = self.w.sched.jobs()
        new = set(jobs) - had
        # one that names another walltime ends the block on the old one, also where nothing is started yet
        named = {"00:30:00": 30, "01:00:00": 60}.get(terms.get("walltime", ""))
        self.asked.update(n for n in up if named and jobs[n]["timelimit_min"] != named)
        if self.w.sched.load()["knobs"].get("down"):
            self.unread.update(up)
            return
        self.unread.update(late)
        assert not new or str(st.block_job_id).split(".")[0] not in up, f"{new} beside the block it reuses: {st}"
        # a yes on other terms ends the block on the old ones (and one whose question said that the scheduler could not
        # be read starts another beside what it named)
        for old in set(up) - self.asked - self.unread if new else ():
            assert {jobs[n]["timelimit_min"] for n in new} != {jobs[old]["timelimit_min"]}, f"{new} for {old}: {st}"
            self.asked.add(old)

    async def ask(self) -> None:
        terms, before = self._terms(), self.up()
        st = await bring_up._ensure_endpoint_up(self.w.app, **terms)
        self.asked.update([*before, *self.w.sched.jobs()] if terms else [])   # other terms end the block on the old ones
        self.log.append(f"  -> {st.status} {st.block_job_id} {st.notice}")
        self._names(st, before)

    def _names(self, st: EndpointStatus, before: list[str]) -> None:
        """A question about a new block names every job that is there already."""
        asks = st.status == "needs_confirmation" and self.well and not self.stopping
        for native in set(before) & set(self.up()) if asks else ():
            assert native in (st.notice or ""), f"{native} is listed, and not named: {st}"

    def _command(self) -> tuple[Sent, str]:
        sent, n = Sent(self.r.choice([*DOES, "held"]), self.r.choice(["default", "s2"])), len(self.sent)
        self.sent.append(sent)
        return sent, f"bash {self.dir}/work.sh {self.dir}/ran.{n} {self.dir}/go.{n} {sent.does} out-{n}"

    async def run_(self) -> None:
        sent, command = self._command()
        out = await commands._run_shell(self.w.app, command, sent.session, agent_call=True,
                                        sync_wait=self.r.choice([0.05, 0.5]))
        self._heard(sent, out, first=True)

    def _heard(self, sent: Sent, out: ShellOutcome, first: bool = False) -> None:
        self.log.append(f"  -> {self.sent.index(sent)} ({sent.does}, {sent.session}): {out.phase} {out.exit_code} "
                        f"{out.task_id or ''} {out.notice or ''}")
        if out.phase == "running":
            sent.handle, sent.durable = out.task_id or sent.handle, out.globus_task_id or sent.durable
            return
        if out.phase in ("no_answer",):
            return
        if out.phase == "failed" and out.exit_code is None and sent.durable and self._ran(sent) == ["began"]:
            job = self.w.sched.jobs().get(self._job_of(sent))
            assert not job or job["state"] != "RUNNING", f"said to be over, and still runs: {out}"
        if first and out.exit_code is None and self._ran(sent) == []:
            sent.went = False
        sent.said = out

    def _job_of(self, sent: Sent) -> str:
        """The job whose node has a command, by its record."""
        led = ledger_of(self.w.app)
        row = led.job(str((led.itask(sent.durable) or {}).get("block_row"))) or {}
        return str(row.get("native_id") or "").split(".")[0]

    def _open(self) -> list[Sent]:
        return [s for s in self.sent if s.said is None and (s.handle or s.durable)]

    async def poll(self, sent: Sent | None = None) -> None:
        if sent is None and not (some := self._open()):
            return
        sent = sent or self.r.choice(some)
        by = [i for i in (sent.handle, sent.durable) if i]
        self._heard(sent, await commands._poll_task(self.w.app, self.r.choice(by), wait=0.1))

    async def cancel(self) -> None:
        """The client drops a call while its command runs."""
        sent, command = self._command()
        before = set(self.w.app.tasks)
        call = asyncio.create_task(commands._run_shell(self.w.app, command, sent.session, agent_call=True))
        await asyncio.wait([call], timeout=self.r.choice([0.01, 0.3]))
        call.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            self._heard(sent, await call, first=True)
            return
        sent.dropped = True
        for tid in set(self.w.app.tasks) - before:
            sent.handle = tid
        self.log.append(f"  -> {self.sent.index(sent)} dropped ({sent.does}, {sent.session}): {sent.handle}")

    async def reset(self) -> None:
        out = await commands._reset_session(self.w.app, self.r.choice(["default", "s2"]), agent_call=True)
        self.log.append(f"  -> {out.phase} {out.notice}")

    async def stop(self) -> EndpointStatus:
        before = self.up()
        self.asked.update(before)
        self.stopping += 1
        try:
            st = await stopping._stop_endpoint(self.w.app)
        finally:
            self.stopping -= 1
        self.asked.update(self.w.sched.jobs())   # (one submitted beside it too)
        self.stopped.update(set(before) - set(self.up()))
        self.log.append(f"  -> stop: {st.status} {st.notice}")
        assert st.status != "down" or not set(before) & set(self.up()), st
        assert st.spend_stopped is not True or not set(before) & set(self.up()), st
        return st

    async def teardown(self) -> None:
        deleted, before = len(self.gone), self.up()
        self.asked.update(before)
        st = await stopping._teardown_endpoint(self.w.app)
        self.torn.update(set(before) - set(self.up()))
        self.stopped |= self.torn
        self.log.append(f"  -> teardown: {st.status} {st.notice}")
        assert (st.status != "down" and len(self.gone) == deleted) or not self.up(), st

    async def reconnect(self) -> None:
        self.log.append(f"  -> connected again: {await _reconnect(self.w)}")
        for sent in self.sent:   # (its short handle was the connection's)
            sent.handle = None if sent.durable else sent.handle

    async def dropped(self) -> None:
        """The client drops a call that is not a command part of the way."""
        does = self.r.choice([self.yes, self.ask, self.stop, self.teardown, self.poll])
        after = self.r.choice([0.0, 0.005, 0.02, 0.05, 0.1, 0.2, 0.4])
        self.asked.update(self.up())
        call = asyncio.create_task(does())
        await asyncio.wait([call], timeout=after)
        call.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await call
        self.asked.update(self.w.sched.jobs())
        self.log.append(f"  -> {does.__name__} dropped after {after}")

    async def together(self) -> None:
        """Calls of one harness at the same time."""
        some = self.r.sample([self.yes, self.ask, self.run_, self.run_, self.poll, self.cancel, self.stop], 2)
        self.log.append("  " + ", ".join(s.__name__ for s in some))
        await asyncio.gather(*(s() for s in some))

    # -- what happens --

    async def start(self, fails: float = 0.15) -> None:
        for native, job in self.w.sched.jobs().items():
            if job["state"] == "PENDING":
                never = (0,) if self.r.random() < fails else ()   # its node program does not get onto the exchange
                self.w.exchange.start(self.w, hosts=HOSTS[:1], native=native, skip=never)
                self.w.sched.set(native, billing=1)
        self.pass_(60)

    async def go(self) -> None:
        """A command that waits may end."""
        for n, sent in enumerate(self.sent):
            if sent.does == "held" and self.r.random() < 0.5:
                (self.dir / f"go.{n}").touch()

    async def end(self) -> None:
        """A block goes with what runs on it: its walltime, a preemption, another person's cancel, a dead node. A cancel
        that its node program hears first (`winds`) ends its commands, and the job is listed until they are gone."""
        if up := [n for n, job in self.w.sched.jobs().items() if job["state"] == "RUNNING"]:
            native = self.r.choice(up)
            state = self.r.choice(["TIMEOUT", "PREEMPTED", "CANCELLED", "NODE_FAIL", "winds", "winds"])
            self.asked.add(native)
            self.others.add(native)
            for node in self.w.exchange.nodes.values() if state == "winds" else ():
                if str(node.native).split(".")[0] == native:
                    node.cancelled.set()
                    node.tick()
            if state != "winds":
                self.w.sched.set(native, state=state, end_time=self.w.clock.t)
            self.log.append(f"  -> {native} {state}")

    async def wrong(self) -> None:
        ex, some = self.w.exchange, lambda p=0.3: self.r.random() < p
        ex.lose_answer.update(n for n in ex.nodes if some())
        self.silent = {n for n in ex.nodes if some(0.2)}
        ex.deaf, ex.heals_on_reconnect = some(0.2), some()
        ex.mailbox_fails = "no route to the exchange" if some(0.1) else None
        self.cold, self.busy, self.well = self.r.choice([0.0, 0.0, 0.3, 1.0]), self.r.choice(self.BUSY), False
        self.w.sched.knob(refuse=some(0.2), no_receipt=some(), lost_submit=some(0.1),
                          down=list(READS) if some(0.2) else [], cancel_lag=self.r.choice([0, 0, 2]))
        self.log.append(f"  -> silent {len(self.silent)}, deaf {ex.deaf}, cold {self.cold}, busy {self.busy}, "
                        f"{self.w.sched.load()['knobs']}")

    async def right(self) -> None:
        ex = self.w.exchange
        self.silent, ex.deaf, ex.mailbox_fails, self.cold, self.busy, self.well = set(), False, None, 0.0, 0.0, True
        ex.lose_answer.clear()
        self.w.sched.knob(refuse=False, no_receipt=False, lost_submit=False, down=[], cancel_lag=0)

    async def later(self) -> None:
        """Time passes on the nodes, an idle block releases itself, and the meter reads again."""
        if self.r.random() < 0.5 and (none := _no_job_came(self.w)):
            self.log.append(f"  -> no job came of {none}")
        await self._time(self.r.choice([5, 200, 1000]))

    async def hours(self) -> None:
        """A long queue, or nobody at the keyboard: the meter read on the way, or not once (its server was asleep)."""
        hours, reads = self.r.choice([2, 7, 13, 20]), self.r.choice([1, 4])
        self.log.append(f"  -> {hours} h, {reads} readings")
        for _ in range(reads):
            await self._time(hours * HOUR / reads)

    def _winds(self) -> None:
        """The jobs whose node program heard of their cancel (`end`): each is over once that is gone."""
        for node in self.w.exchange.nodes.values():
            if node.cancelled.is_set() and self.w.sched.job(node.native)["state"] == "RUNNING":
                node.tick()
                if node.stopped:
                    self.w.sched.set(node.native, state="CANCELLED", end_time=self.w.clock.t)

    async def _time(self, seconds: float) -> None:
        nodes = [n for n in self.w.exchange.nodes.values()   # (one whose job was over before has written its last)
                 if self.w.sched.job(n.native)["state"] in ("PENDING", "RUNNING")]
        self.pass_(seconds)
        self._winds()
        for node in nodes:
            node.tick()
            if node.stopped:
                node._record()   # as the program does as it ends
        self.w.exchange.tick()
        self.reap()
        await governance.tick(self.w.app)

    def pass_(self, seconds: float) -> None:
        """The jobs run on for `seconds`, each to its walltime at most, and Slurm takes out of the queue each one that
        could not end by its deadline any more."""
        self.w.clock.advance(seconds)
        for native, job in self.w.sched.jobs().items():
            if job["state"] == "PENDING" and self.w.clock.t + 60 * job["timelimit_min"] > (job["deadline_epoch"]
                                                                                          or math.inf):
                self.w.sched.set(native, state="DEADLINE", end_time=self.w.clock.t)
            if job["state"] == "RUNNING":
                left = job["start_time"] + 60 * job["timelimit_min"] - self.w.clock.t
                self.w.sched.set(native, elapsed=int(self.w.clock.t - job["start_time"] + min(left, 0)))
                if left <= 0:
                    self.w.sched.set(native, state="TIMEOUT", end_time=self.w.clock.t + left)

    async def sleep(self) -> None:
        self.slept += 3 * HOUR
        _slept(self.w, self.mp, self.slept)

    async def restart(self) -> None:
        self.let_go()
        old = self.w
        await old.app.reconciler.close()
        old.app.tasks.clear()
        self.w = _later(old)
        self.w.app.facility.teardown = old.app.facility.teardown
        for sent in self.sent:
            sent.handle = None

    # -- what must hold --

    def up(self) -> list[str]:
        return [n for n, job in self.w.sched.jobs().items() if job["state"] in ("PENDING", "RUNNING")]

    def late(self) -> set[str]:
        """The jobs in the queue with less than their walltime left before their deadline."""
        ends = {f"hpcb-{r['id']}": r["deadline"] for r in _rows(self.w)}
        return {n for n, job in self.w.sched.jobs().items()
                if job["state"] == "PENDING" and ends[job["name"]] - self.w.clock.t < 60 * job["timelimit_min"]}

    def _ran(self, sent: Sent) -> list[str]:
        with contextlib.suppress(FileNotFoundError):
            return (self.dir / f"ran.{self.sent.index(sent)}").read_text().split()
        return []

    def reap(self) -> None:
        """A job that is over has no process left, and its node answers nothing."""
        self._winds()
        over = {n.id for n in self.w.exchange.nodes.values()
                if self.w.sched.job(n.native)["state"] not in ("PENDING", "RUNNING")}
        for node in [self.w.exchange.nodes[i] for i in over - self.w.exchange.dead]:
            native = str(node.native).split(".")[0]
            if self.w.sched.job(native)["state"] == "CANCELLED" and native not in self.others:
                self.cut += [f"{log.name} on {native}" for log in self._at_work(native) if self._may_not_be_cut(log, native)]
            closing = [c for c in node.commands.values() if not c.over.is_set()]
            kill(node)
            if closing:   # one that had ended may have had its last words still on their way to its file
                self.clipped.update(n for n, s in enumerate(self.sent) if s.said is None and "ended" in self._ran(s))
        self.w.exchange.dead = over | self.silent

    def _at_work(self, native: str) -> list[Path]:
        """The logs of what runs in the job now."""
        some = []
        for at in self.dir.glob("*.at"):
            with contextlib.suppress(FileNotFoundError, ProcessLookupError, ValueError):   # it ends as it is looked at
                job, pid = at.read_text().split()
                os.kill(int(pid), 0)
                some += [at.with_suffix("")] if job == native else []
        return some

    def _may_not_be_cut(self, log: Path, native: str) -> bool:
        """A stop ends a command with its block, and nothing else of hpc-bridge's does."""
        return native not in self.stopped

    def let_go(self) -> None:
        """The blocks that the session has moved on from: by the job's number, or its name where that is all it has."""
        jobs = [j for d in self.w.app.leaving if (j := ledger_of(self.w.app).job(d.row)) is not None]
        names, numbers = {f"hpcb-{j['id']}" for j in jobs}, {str(j["native_id"]).split(".")[0] for j in jobs}
        self.left.update(n for n, job in self.w.sched.jobs().items() if job["name"] in names or n in numbers)
        self.asked |= self.left   # each is ended before its time

    def holds(self) -> None:
        jobs, rows = self.w.sched.jobs(), _rows(self.w)
        self.let_go()
        assert not self.unbound, self.unbound
        assert not self.cut, f"a job was cancelled under what ran there: {self.cut}"
        assert len(jobs) <= self.yeses, "a job with no yes of its own"
        names = [job["name"] for job in jobs.values()]
        assert len(names) == len(set(names)), f"a second submit for one row: {names}"
        assert set(names) <= {f"hpcb-{r['id']}" for r in rows}, "a job no row says"
        for native, job in jobs.items():
            its = [r for r in rows if str(r["native_id"] or "").split(".")[0] == native
                   or (f"hpcb-{r['id']}" == job["name"] and not r["native_id"])]
            held = sum(job_hold(r) for r in its)
            may = job["timelimit_min"] / 60 if job["state"] in ("PENDING", "RUNNING") else self.cost(job)
            assert held >= may - 1e-6, f"{native} bills up to {may}, and {held} is held: {its}"
            assert job["state"] not in ("PENDING", "RUNNING") or any(r["state"] in JOB_LIVE for r in its), (
                f"{native} is {job['state']}, and no row of it is live: {its}")
            self.runs_its_time(native, job, next(r for r in rows if job["name"] == f"hpcb-{r['id']}"))
        # (a yes on other terms may start one beside another, and a batch's next block one beside the one it moves from)
        limits = [jobs[n]["timelimit_min"] for n in self.up() if n not in self.unread | self.left]
        assert len(limits) == len(set(limits)), f"two blocks on the same terms: {self.up()}"
        for sent in self.sent:
            at, ran = (self.sent.index(sent), sent.does, sent.said), self._ran(sent)
            assert ran.count("began") <= 1, f"{at} ran twice"
            assert sent.went or not ran, f"{at} ran though it was said not to have been sent"
            if sent.said is not None and sent.said.phase == "complete" and not sent.dropped:
                # none does this by itself: its block's end cut it, and is said
                if sent.said.exit_code in (129, 137, 143):
                    assert sent.said.notice, at
                    continue
                assert ran == ["began", "ended"], (at, ran)
                assert sent.said.exit_code == (3 if sent.does == "fails" else 0), at
                n = self.sent.index(sent)
                assert sent.said.stdout.strip() == f"out-{n}" or n in self.clipped, at

    def runs_its_time(self, native: str, job: dict, row: dict) -> None:
        """A block has a day in the queue and then its walltime, from its own yes, whatever was approved before it."""
        queued, wall = self.queued.setdefault(native, self.w.clock.t), 60 * job["timelimit_min"]
        given = [d for d in (job["deadline_epoch"], *(n.deadline for n in self.w.exchange.nodes.values()
                                                      if n.native == native)) if d is not None]
        for until in (row["deadline"], *given):
            assert until >= row["created_at"] + 24 * HOUR + wall - 60, f"{native} is given until {until}: {row}"
        if job["state"] in ("CANCELLED", "DEADLINE") and native not in self.asked:
            began, ended = job.get("start_time"), job.get("end_time") or self.w.clock.t
            assert (began or ended) - queued >= 24 * HOUR - 60 or (began and ended - began >= wall - 60), (
                f"{native} was cut short: {job}, {row}")

    def cost(self, job: dict) -> float:
        """What the scheduler bills: a block is one node, at 1 an hour."""
        return ((job.get("end_time") or self.w.clock.t) - job["start_time"]) / HOUR if job.get("start_time") else 0.0

    # -- the run --

    async def step(self, step) -> None:
        self.log.append(step.__name__)
        try:
            if self.w.app.state.endpoint_id is None:   # torn down
                await self.reconnect()
            await step()
        except LedgerBusy:   # the call's answer is an error: what it left must hold all the same
            self.log.append(f"  -> {step.__name__}: the ledger is busy")
            self.asked.update(self.w.sched.jobs())
        await asyncio.sleep(0.02)
        self.reap()
        self.holds()

    async def run(self, n: int) -> None:
        steps = [self.run_] * 5 + [self.start, self.yes, self.poll, self.together] * 3 + [
            self.go, self.wrong, self.right, self.ask, self.later, self.cancel, self.stop] * 2 + [
            self.end, self.restart, self.sleep, self.reconnect, self.teardown, self.reset] + [
            self.hours, self.dropped] * 3
        for _ in range(n):
            await self.step(self.r.choice(steps))
        await self.settles()

    async def settles(self) -> None:
        """All is put right: every command that was not cut off comes to its end, and the session to nothing listed,
        billed what the scheduler says."""
        self.log.append("settles")
        await self.step(self.right)
        for n in range(len(self.sent)):
            (self.dir / f"go.{n}").touch()
        until = time.monotonic() + 120
        while some := self._open():
            assert time.monotonic() < until, [(self.sent.index(s), s.handle, s.durable) for s in some]
            await self.poll(some[0])
            self.reap()
        if none := _no_job_came(self.w):
            self.log.append(f"  -> no job came of {none}")
        for _ in range(8):
            if (st := await self.stop()).status == "down":
                break
        self.reap()
        assert st.status == "down" and not self.up(), st
        for env in ledger_of(self.w.app).envelopes():
            await core._status(self.w.app, env["id"])
        self.holds()
        rows = _rows(self.w)
        assert not [r for r in rows if r["state"] in JOB_LIVE], rows
        billed = [r for r in rows if r["state"] != "refused"]   # (one whose job a later server counts on a row of its own)
        assert not [r for r in billed if job_hold(r) > (r["charged"] or 0.0) + 1e-6], billed
        for native, job in self.w.sched.jobs().items():
            its = [r for r in billed if str(r["native_id"] or "").split(".")[0] == native]
            charged = sum(r["charged"] or 0.0 for r in its)
            assert charged == pytest.approx(self.cost(job), abs=1e-4), f"{native}: {charged}, {self.cost(job)}: {its}"
        assert sum(r["charged"] or 0.0 for r in billed) == pytest.approx(
            sum(map(self.cost, self.w.sched.jobs().values())), abs=1e-3), rows


async def _runs(sim, n: int) -> None:
    try:
        await sim.run(n)
    except Exception as exc:
        raise AssertionError(f"{type(exc).__name__}: {exc}\n" + "\n".join(sim.log)) from exc
    finally:
        await sim.w.app.reconciler.close()
        for node in sim.w.exchange.nodes.values():
            kill(node)


@pytest.mark.slow
@pytest.mark.parametrize("seed", range(int(os.environ.get("SIM_FROM", "0")), int(os.environ.get("SIM_TO", "8"))))
async def test_no_order_of_events_bills_unseen_or_runs_a_command_twice(tmp_path, monkeypatch, seed):
    await _runs(AnyOrder("slurm" if seed % 2 else "pbs", tmp_path, monkeypatch, seed), 30)


class Rows:
    """One batch an agent sent: what each of its rows does, and whether it was aborted."""

    def __init__(self, bid: str, name: str, does: list[str], idempotent: bool) -> None:
        self.id, self.name, self.does, self.idempotent = bid, name, does, idempotent
        self.aborted = False


ROW_S = 600   # a row's walltime. It runs in real time, and a slow machine takes minutes over a few steps


class AnyOrderOfRows(AnyOrder):
    """The same, with batches on the session's block: every row says as it starts and as it ends too."""

    BUSY = (0.0,)

    def __init__(self, *args) -> None:
        super().__init__(*args)
        self.batches: list[Rows] = []
        self.named = 0
        self.since: dict[tuple[str, str], float] = {}   # when a row's log was first seen at work, and in which job

    # -- the agent's calls --

    async def batch(self) -> None:
        self.named += 1
        name, idempotent = f"b{self.named}", self.r.random() < 0.5
        does = [self.r.choice([*DOES, "held"]) for _ in range(self.r.choice([1, 3, 5]))]
        confirm, rt = self.r.random() < 0.5, self.w.app.shapes.get("compute")
        self.yeses += confirm
        size = [{}, {"cores": 1, "concurrency": 2}, {"cores": 1, "concurrency": 4}] if rt and rt.spend_confirmed else [{}]
        got = await core._run_batch(
            self.w.app, f"bash {self.dir}/work.sh {self.dir}/row.{name}.{{x}} {self.dir}/go.{name}.{{x}} {{does}} "
            f"out-{name}-{{x}}",
            rows=[{"x": str(i), "does": d} for i, d in enumerate(does)], task_walltime_s=ROW_S, idempotent=idempotent,
            confirm_spend=confirm, **self.r.choice(size))
        self.log.append(f"  -> {name} {does}, idempotent {idempotent}, yes {confirm}: {got.phase} {got.batch_id} "
                        f"{got.reason or got.notice}")
        if got.batch_id:
            self.batches.append(Rows(got.batch_id, name, does, idempotent))

    async def passes(self) -> None:
        """What each batch's loop does while the agent does something else, or looks at them."""
        for b in self.batches if self.r.random() < 0.3 else ():
            await core._status(self.w.app, b.id)
        for _ in range(self.r.choice([1, 3, 10])):
            await self._pass()
        for b in self.batches:
            self.log.append(f"  -> {b.name}: {' '.join(t['state'] for t in self._tasks(b))}")

    async def _pass(self) -> None:
        for b in self.batches:
            await work_queue.tick(self.w.app, b.id)
        await asyncio.sleep(0.02)
        self.reap()

    async def resume(self, b: Rows | None = None) -> None:
        if b is None and not self.batches:
            return
        b = b or self.r.choice(self.batches)
        self.yeses += 1
        got = await core._run_batch(self.w.app, batch_id=b.id, confirm_spend=True)
        self.log.append(f"  -> {b.name}: {got.phase} {got.reason or got.notice}")

    async def abort(self) -> None:
        if self.batches:
            b = self.r.choice(self.batches)
            b.aborted = True
            got = await core._cancel(self.w.app, b.id, "abort")
            self.log.append(f"  -> {b.name}: {got.status} {got.notice}")

    async def takeover(self) -> None:
        """A later server goes on with what the one before it left: it looks at the batches, or takes the block over
        first, on whichever terms."""
        await self.restart()
        for step in self.r.sample([self.passes, self.yes, self.passes], self.r.choice([2, 3])):
            await step()
        for n in range(self.r.choice([0, 30])):   # what it asked for before it took the block over is asked again
            if n % 10 == 0:
                self.w.exchange.lose_answer.update(self.w.exchange.nodes)
            await self._pass()

    async def moves_on(self) -> None:
        """The blocks come so near to their walltime that no row has the time there, some of what runs ends, and the
        user says yes to a batch's next block."""
        if not self.up():
            await self.yes()
        await self.start()
        await self.passes()
        t, jobs = self.w.clock.t, self.w.sched.jobs().values()
        left = [job["start_time"] + 60 * job["timelimit_min"] - t for job in jobs if job["state"] == "RUNNING"]
        if left and max(left) > 120:
            self.pass_(max(left) - self.r.choice([20, 100]))
            self.reap()
        waits = [b for b in self.batches if any(t["state"] == "backlog" for t in self._tasks(b)) and not b.aborted]
        if not waits:
            await self.batch()
        await self.go(self.r.choice([0.5, 1.0]))
        await self.passes()
        waits = waits or [b for b in self.batches[-1:] if not b.aborted]
        for b in self.r.sample(waits, min(len(waits), self.r.choice([1, 1, 2]))):
            await self.resume(b)
            await self.r.choice([self.passes, self.run_, self.together])()

    async def goes_again(self) -> None:
        """A block goes with rows on it, and the user says yes to another block for a batch that waits."""
        await self.start()
        await self.passes()
        await self.end()
        self.reap()
        await self.later()
        await self.passes()
        if waits := [b for b in self.batches if any(t["state"] == "backlog" for t in self._tasks(b)) and not b.aborted]:
            await self.resume(self.r.choice(waits))
            await self.start()
            await self.passes()

    async def inherited(self) -> None:
        """Commands and rows run on as their server goes. The next one takes the block over with them on it, and is
        then told other terms, or that a batch goes on to its next block."""
        if not self.up():
            await self.yes()
        await self.start(fails=0)
        for send in self.r.sample([self.run_, self.run_, self.batch], 2):
            await send()
        await self.passes()
        await self.restart()
        if self.r.random() < 0.7:
            await self.passes()
        await self.yes({})
        await self.passes()
        if self.r.random() < 0.3:
            await self.moves_on()
        else:
            await self.yes({"walltime": self.r.choice(["00:30:00", "01:00:00"])})
        await self.passes()

    async def go(self, some: float = 0.5) -> None:
        await super().go()
        for b in self.batches:
            for x in range(len(b.does)):
                if self.r.random() < some:
                    (self.dir / f"go.{b.name}.{x}").touch()

    async def together(self) -> None:
        some = self.r.sample([self.yes, self.batch, self.resume, self.passes, self.passes, self.run_, self.abort,
                              self.stop], 2)
        self.log.append("  " + ", ".join(s.__name__ for s in some))
        await asyncio.gather(*(s() for s in some))

    # -- what must hold --

    def _tasks(self, b: Rows) -> list[dict]:
        return ledger_of(self.w.app).tasks(b.id)

    def _log(self, b: Rows, x: int) -> list[str]:
        with contextlib.suppress(FileNotFoundError):
            return (self.dir / f"row.{b.name}.{x}").read_text().split()
        return []

    def reap(self) -> None:
        for native in self.up():
            for log in self._at_work(native):
                self.since.setdefault((log.name, native), self.w.clock.t)
        super().reap()

    def _may_not_be_cut(self, log: Path, native: str) -> bool:
        """Nothing ends a row with its block but the user's own word: on its batch, in a teardown, or in a stop once
        the row is past its walltime (its node would have ended it then; here it runs in real time)."""
        if not log.name.startswith("row."):
            return super()._may_not_be_cut(log, native)
        over = self.w.clock.t - self.since.get((log.name, native), self.w.clock.t) > ROW_S
        return not (native in self.torn or (native in self.stopped and over)
                    or next(b for b in self.batches if b.name == log.name.split(".")[1]).aborted)

    def _beside(self, b: Rows, x: int) -> list[str]:
        """The jobs in which an attempt of the row still ran as the next one began."""
        with contextlib.suppress(FileNotFoundError):
            return [n for n in (self.dir / f"row.{b.name}.{x}.beside").read_text().split() if n in self.up()]
        return []

    def holds(self) -> None:
        super().holds()
        for b in self.batches:
            for t in self._tasks(b):
                x, state, ran = t["idx"], t["state"], self._log(b, t["idx"])
                at = (b.name, x, b.does[x], ran, {k: v for k, v in t.items() if v is not None})
                assert ran.count("began") <= (int(t["attempt"]) if b.idempotent else 1), f"ran twice: {at}"
                assert not self._beside(b, x), f"two attempts at once: {at}"
                if state in ("done", "failed"):
                    assert ran[-2:] == ["began", "ended"] and t["rc"] == (3 if b.does[x] == "fails" else 0), at
                    assert (state == "failed") == (b.does[x] == "fails"), at
                    assert t["tail"].strip() == f"out-{b.name}-{x}", at
                elif state == "lost":
                    assert self._over(t["task_id"]) and (b.aborted or not b.idempotent), at
                elif state == "cancelled":
                    assert b.aborted, at
                elif state == "backlog":
                    assert not ran or b.idempotent, at

    def _over(self, task_id: str) -> bool:
        """The scheduler's own word on the job of the block that the row went out on."""
        origin = task_id.partition(":")[0]
        [name] = {f"hpcb-{r['id']}" for r in _rows(self.w) if r["id"] == origin}
        return all(job["state"] not in ("PENDING", "RUNNING") for job in self.w.sched.jobs().values()
                   if job["name"] == name)

    # -- the run --

    async def run(self, n: int) -> None:
        steps = [self.batch, self.passes, self.start] * 4 + [
            self.yes, self.together, self.takeover, self.moves_on, self.goes_again, self.inherited] * 3 + [
            self.go, self.wrong, self.right, self.resume, self.later, self.stop, self.run_, self.end] * 2 + [
            self.poll, self.hours, self.restart, self.sleep, self.reconnect, self.teardown, self.abort]
        for _ in range(n):
            await self.step(self.r.choice(steps))
        await self.settles()

    async def settles(self) -> None:
        """All is put right: each row comes to its end, on one block or the next, and then the session to nothing."""
        self.log.append("settles the batches")
        await self.step(self.right)
        until = time.monotonic() + 300
        for b in self.batches:
            for x in range(len(b.does)):
                (self.dir / f"go.{b.name}.{x}").touch()
        before, still = None, 0
        while some := [b for b in self.batches if (await core._status(self.w.app, b.id)).phase not in ("done", "cancelled")
                       or any(t["state"] in HOLDING for t in self._tasks(b))]:
            assert time.monotonic() < until, [(b.name, t) for b in some for t in self._tasks(b)]
            now = [t["state"] for b in some for t in self._tasks(b)]
            before, still = now, still + 1 if now == before else 0
            if still > 6:   # a block whose node program never came up holds the batch until its walltime
                if none := _no_job_came(self.w):
                    self.log.append(f"  -> no job came of {none}")
                await self._time(1000)
            await self.start(fails=0)
            await self._pass()
            for b in some:
                if (await core._status(self.w.app, b.id)).phase == "needs_confirmation":
                    await self.yes({})   # (on the terms of now: other terms would end the block for each batch)
                    await self.resume(b)
            self.holds()
        rt = self.w.app.shapes.get("compute")
        assert rt is None or (rt.batch_inflight, rt.block.rows) == (0, 0), rt
        await super().settles()


@pytest.mark.slow
@rowed
@pytest.mark.parametrize("seed", range(int(os.environ.get("SIM_FROM", "0")), int(os.environ.get("SIM_TO", "4"))))
async def test_no_order_of_events_runs_a_row_twice_or_leaves_one_unsettled(tmp_path, monkeypatch, seed):
    await _runs(AnyOrderOfRows("slurm" if seed % 2 else "pbs", tmp_path, monkeypatch, seed), 30)


# ---- the node health page --------------------------------------------------------------------------------------------

BUSY = {"period_s": 60.0, "ncpu": 4, "mem_total_mb": 16384.0, "job_cpu_used": 3.0, "job_cpus": 4, "job_mem_mb": 4096.0,
        "job_mem_limit_mb": 8192.0, "job_oom_kills": 0, "gpus": None, "unknown": []}


@pytest.fixture
def sampling(w):
    """Node telemetry on, as a server has it unless its user turned it off."""
    w.app.stewards = w.app.telemetry = True
    return w


def _samples(w, *nodes, minutes=6, **said) -> None:
    """What each node says of itself once a minute, the last `minutes` of them, waiting in its job's mailbox."""
    for node in nodes:
        for ago in reversed(range(minutes)):
            ev = node.sample_event({**BUSY, **said})
            w.exchange.post(node.mailbox, {**ev, "t": time.time() - 60 * ago})


def _page(w) -> list[dict]:
    return telemetry.timeline(ledger_of(w.app), time.time())["holders"]


@pytest.mark.slow
async def test_a_blocks_node_is_on_the_page_as_the_blocks_own(sampling):
    w = sampling
    await _up(w)
    node, = w.exchange.nodes.values()
    _samples(w, node)
    assert await telemetry.read_once(w.app) == 1
    held, = _page(w)   # the block's row and no other: what it bills is counted once
    assert (held["kind"], held["live"], held["heard"], held["notSampled"]) == ("block", True, 1, 0), held
    series, = held["nodes"]
    assert (series["host"], series["agent"], series["native"]) == (node.host, node.id, _row(w)["native_id"])
    assert series["cpuSrc"] == "job" and series["last"]["job_cpu_used"] == 3.0
    assert "steward" not in series["steward"], series["steward"]
    shown, = telemetry.view(ledger_of(w.app), time.time())
    assert not shown.flags, shown.flags   # read just now, and busy


@pytest.mark.slow
async def test_samples_that_wait_beside_the_first_word_are_kept_by_the_read_that_takes_it(sampling):
    w = sampling
    native = (await _yes(w)).block_job_id
    node, = w.exchange.start(w, hosts=HOSTS[:1], native=native)
    _samples(w, node)
    await telemetry.read_once(w.app)
    assert len(w.exchange.boxes[node.mailbox]) == 7   # not up yet: its first word is left to the block's own read
    assert (await bring_up._ensure_endpoint_up(w.app)).status == "up"
    assert len(ledger_of(w.app).samples_since(0)) == 6 and not w.exchange.boxes[node.mailbox]


@pytest.mark.slow
async def test_an_idle_blocks_node_is_flagged_and_a_silent_one_is_unknown(sampling, monkeypatch):
    w = sampling
    await _up(w)
    held, = _page(w)
    assert (held["live"], held["notSampled"], held["notSampledWhy"]) == (True, 1, telemetry.NODE_UNHEARD), held
    node, = w.exchange.nodes.values()
    _samples(w, node, job_cpu_used=0.01)
    await telemetry.read_once(w.app)
    led = ledger_of(w.app)
    assert [f.key for f in telemetry.view(led, time.time())[0].flags] == ["cpu_idle_billed"]
    real = time.time
    monkeypatch.setattr(sched_channel, "_now", lambda: real() + 600)
    await telemetry.read_once(w.app)   # read ten minutes later, and nothing had come
    assert [f.key for f in telemetry.view(led, real() + 600)[0].flags] == ["silent"]


@pytest.mark.slow
async def test_every_node_of_a_block_is_on_the_page_and_one_that_says_nothing_is_said(sampling):
    w = sampling
    template = w.app.facility.config_template(None)[1]
    w.app.facility.config_template = lambda profile: ("", {**template, "nodes_per_block": 3})
    await _up(w, hosts=HOSTS[:3])
    lead, second, _third = sorted(w.exchange.nodes.values(), key=lambda n: n.node)
    _samples(w, lead, second)
    await telemetry.read_once(w.app)
    held, = _page(w)
    assert {n["host"] for n in held["nodes"]} == {lead.host, second.host}
    assert (held["heard"], held["notSampled"], held["notSampledWhy"]) == (2, 1, telemetry.NODE_UNHEARD), held


@pytest.mark.slow
async def test_a_block_a_later_server_goes_on_with_keeps_its_history_on_one_row(sampling):
    w = sampling
    await _up(w)
    node, = w.exchange.nodes.values()
    _samples(w, node)
    await telemetry.read_once(w.app)
    w2 = _later(w)
    w2.app.stewards = w2.app.telemetry = True
    await _taken_over(w2, _row(w)["native_id"])
    _samples(w2, node, minutes=1)
    await telemetry.read_once(w2.app)
    held, = [h for h in _page(w2) if h["nodes"]]
    assert (held["live"], held["heard"]) == (True, 1) and len(held["nodes"]) == 1, held
    assert len(ledger_of(w2.app).samples_since(0)) == 7
    assert sum(h["live"] for h in _page(w2)) == 1


@pytest.mark.slow
async def test_a_block_that_ended_is_not_said_to_run(sampling):
    w = sampling
    await _up(w)
    node, = w.exchange.nodes.values()
    _samples(w, node)
    await telemetry.read_once(w.app)
    await stopping._stop_endpoint(w.app)
    held, = _page(w)
    assert (held["live"], held["phase"], len(held["nodes"])) == (False, "ended", 1), held
    assert await telemetry.read_once(w.app) == 0   # and its mailbox is read no more


@pytest.mark.slow
async def test_a_block_that_released_itself_bills_nothing_on_the_page(sampling):
    """Its record is open until a later yes or stop looks at it; the scheduler's word on its job is on the ledger."""
    w = sampling
    await _up(w)
    node, = w.exchange.nodes.values()
    _samples(w, node)
    await telemetry.read_once(w.app)
    kill(node)
    w.exchange.nodes.clear()
    w.sched.set(_row(w)["native_id"], state="COMPLETED", end_time=w.clock.advance(300), elapsed=300)
    await governance.tick(w.app)
    led = ledger_of(w.app)
    assert _row(w)["state"] == "done" and led.open_blocks(EID) and led.live_records() == []
    held, = _page(w)
    assert (held["live"], held["phase"], held["outcome"], len(held["nodes"])) == (False, "ended", "done", 1), held


def _advertises(w, node, *names) -> None:
    """What the block's node says is advertised there now, waiting in its job's mailbox."""
    w.exchange.post(node.mailbox, {
        **node.sample_event({}), "kind": "services", "fabric_host": f"10.20.0.{node.node + 1}", "services": [
            {"name": name, "port": 8000 + i, "protocol": "http", "ready": True, "listening": True,
             "loopback_only": False, "meta": {}} for i, name in enumerate(names)]})


@pytest.mark.slow
@pytest.mark.parametrize("on", [True, False], ids=["stewards", "no stewards"])
async def test_what_a_blocks_programs_advertise_is_shown_until_the_block_ends(w, on):
    """Through the block's own mailbox: no steward and no telemetry is needed for it."""
    w.app.stewards, w.app.telemetry = on, False
    await _up(w)
    node, = w.exchange.nodes.values()
    _advertises(w, node, "infer")
    said, = (await core._status(w.app, detail="services")).services
    assert (said.name, said.host, said.port, said.holder, said.node) == ("infer", "10.20.0.1", 8000, "block", node.host)
    assert not said.stale and not said.ended and said.walltime_left_s > 0, said
    await stopping._stop_endpoint(w.app)
    assert (await core._status(w.app, detail="services")).services == []
    said, = (await core._status(w.app, "block", detail="services")).services
    assert (said.name, said.ended) == ("infer", True)


@pytest.mark.slow
async def test_with_telemetry_off_no_sample_of_a_block_is_kept(w):
    w.app.stewards, w.app.telemetry = True, False
    await _up(w)
    node, = w.exchange.nodes.values()
    _samples(w, node)
    assert await telemetry.read_once(w.app) == 0 and len(w.exchange.boxes[node.mailbox]) == 6
    assert ledger_of(w.app).samples_since(0) == []
