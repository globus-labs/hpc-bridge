"""A compute block's yes is the session's budget (the one spend system, step 4: vault `Planned/One spend system.md` §6).

The user's decisions of 2026-12-22, one section each:

- D1: a block confirmed with no envelope of the session's open here opens one, at that block's worst case — on an SSH
  endpoint and on a facility endpoint alike, with HPC_BRIDGE_REACH on or off. The yes stays the block's own.
- D2: a block that does not fit raises the cap by its worst case, checked against HPC_BRIDGE_ENVELOPE_MAX in the
  ledger's own transaction, and the question says which before the yes. A campaign's yes raises nothing; a relayed yes
  never reaches a swarm's envelope, which its user signed.
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import sqlite3
import threading
import time
from concurrent.futures import Future
from types import SimpleNamespace

import pytest

from hpc_bridge import (
    bring_up,
    counterpart_driver,
    earlier,
    governance,
    ledger_session,
    node_job,
    sched_channel,
    sched_jobs,
    server,
    spend_view,
    stopping,
    warmth,
)
from hpc_bridge.agents import Agent
from hpc_bridge.core import Core
from hpc_bridge.facility.base import EndpointHandle
from hpc_bridge.ledger import JOB_LIVE, EnvelopeCeiling, Ledger, NetworkFilesystemError, Owner
from hpc_bridge.models import EndpointStatus
from tests.support import node_block
from tests.test_batch_phase2a import _app, _confirmed, _submit, world  # noqa: F401 - the fixture
from tests.test_batch_phase2a import pytestmark as _phase2a_marks
from tests.test_mep_stop_names_block import _attached, _reconnect

pytestmark = _phase2a_marks

CEILING = "HPC_BRIDGE_ENVELOPE_MAX"
# What a session started without HPC_BRIDGE_REACH=1 cannot call, nor should be told to
REACH_ONLY = re.compile(r"submit_job|open_campaign|open_swarm|assign_node|run_batch|cancel\(")


async def _block(app, *, yes: bool = True, partition: str | None = "main", wall: str | None = "01:00:00",
                 up: bool = True, **kw):
    """ensure_endpoint_up of a compute block: on `main`, one hour — 4 billing units an hour, 4.2 with the 3 minutes a
    facility may bill past its walltime. A node job's answer is the one after its node came up, unless `up` is False:
    then its job is queued still."""
    if wall is not None:
        server._shape_runtime(app, "compute").user_endpoint_config["walltime"] = wall
    st = await server._ensure_endpoint_up(app, "compute", partition=partition, confirm_spend=yes, **kw)
    w = getattr(app, "test_world", None)     # (a facility endpoint's app has none)
    said = {"agent": kw["agent"]} if "agent" in kw else {}
    return st if w is None or not up else await node_block.came_up(w, st, **said)


def _rows(app) -> list[dict]:
    return [j for j in ledger_session.ledger_of(app).jobs() if j["source"] == "pool_block"]


def _envelopes(app) -> list[dict]:
    return ledger_session.ledger_of(app).envelopes()


def _no_ledger(*_a, **_k):
    raise NetworkFilesystemError("the state dir is on a network filesystem")


async def _on(kind: str, world, monkeypatch):  # noqa: F811
    """(a session on an SSH or a facility endpoint, how its block is asked, that block's worst case)"""
    if kind == "ssh":
        return world.app, {}, 4.2, "billing units"
    app, _runner = await _attached(monkeypatch)
    return app, {"partition": None, "wall": None}, 2.05, "node-hours"     # one node, the registry's 2 h


# ---- D1: the first block's yes opens the session's budget ---------------------------------------------------------------

@pytest.mark.parametrize("reach", [False, True])
@pytest.mark.parametrize("kind", ["ssh", "mep"])
async def test_the_first_blocks_yes_opens_the_budget_at_its_worst_case(kind, reach, world, monkeypatch):  # noqa: F811
    app, ask, worst, unit = await _on(kind, world, monkeypatch)
    app.reach = reach
    asked = await _block(app, yes=False, **ask)
    assert asked.status == "needs_confirmation" and asked.envelope is not None, asked
    assert (asked.envelope.state, asked.envelope.cap, asked.envelope.unit) == ("proposed", worst, unit), asked.envelope
    assert _envelopes(app) == []                                       # a question opens nothing
    up = await _block(app, **ask)
    assert up.status == "up" and up.envelope is not None, up
    [e], [row] = _envelopes(app), _rows(app)
    assert (e["id"], e["state"], e["cap"], e["unit"]) == (up.envelope.envelope_id, "open", worst, unit), e
    assert e["approved_by"] == app.session_token and governance.is_block_budget(e), e
    assert (row["envelope_id"], row["worst_case"], row["cap_added"]) == (e["id"], worst, worst), row
    assert not REACH_ONLY.search((asked.notice or "") + (up.notice or "")), (asked.notice, up.notice)


async def test_a_poll_of_a_confirmed_block_reserves_nothing_more(world):  # noqa: F811
    """The yes is one block's: the same call again, while its block is up, is a poll."""
    app = world.app
    first = await _block(app)
    again = await _block(app)
    assert (first.status, again.status) == ("up", "up"), again
    assert len(_rows(app)) == 1 and [e["cap"] for e in _envelopes(app)] == [4.2]


async def test_a_job_still_asks_for_a_budget_of_its_own_beside_the_blocks(world):  # noqa: F811
    """What a block's yes opened admits blocks alone: a job never slips under it, it asks as it always did."""
    await _block(world.app)
    job = await _submit(world.app)
    assert (job.phase, job.reason) == ("needs_confirmation", "envelope_needed"), job
    out = await _confirmed(world.app, envelope={"cap": 10})
    assert out.envelope.envelope_id != _rows(world.app)[0]["envelope_id"], out.envelope


async def test_the_listing_tells_the_blocks_budget_from_the_jobs_envelope(world):  # noqa: F811
    await _block(world.app)
    jobs = (await _confirmed(world.app, envelope={"cap": 10})).envelope.envelope_id
    listed = {e.id: e for e in (await server._status(world.app)).entries if e.kind == "envelope"}
    blocks = listed.pop(_rows(world.app)[0]["envelope_id"])
    assert (listed[jobs].facility, listed[jobs].state) == (blocks.facility, blocks.state) and len(listed) == 1, listed
    assert "compute blocks" in (blocks.command or "") and listed[jobs].command is None, (blocks, listed)


async def test_no_ledger_no_budget_and_a_facility_endpoints_block_still_starts(monkeypatch):
    """The state dir cannot hold a ledger (a network filesystem) and no ceiling is set: the block's own yes is enough,
    as it always was, and its hours are the in-memory clock's, under the client whose yes it is."""
    monkeypatch.setattr(Ledger, "open", _no_ledger)
    app, _runner = await _attached(monkeypatch)
    asked = await _block(app, yes=False, partition=None, wall=None)
    assert asked.status == "needs_confirmation" and asked.envelope is None, asked
    up = await _block(app, partition=None, wall=None)
    [(rid, clock)] = app.block_clocks.items()
    assert up.status == "up" and up.envelope is None, up
    assert rid.startswith("no-row-") and clock.session == app.session_token


async def test_without_a_ledger_no_node_job_is_submitted(world, monkeypatch):  # noqa: F811
    """A job of hpc-bridge's own is counted before it is submitted, so one that no ledger can count never goes."""
    monkeypatch.setattr(Ledger, "open", _no_ledger)
    out = await _block(world.app)
    assert (out.status, out.block_job_id, world.sched.jobs()) == ("down", None, {}), out
    assert "was not submitted" in out.notice, out.notice


# ---- D1: the operator's ceiling holds for a block too -----------------------------------------------------------------

@pytest.mark.parametrize("reach", [False, True])
@pytest.mark.parametrize("kind,ceiling", [("ssh", "4"), ("mep", "2 node-hours")])
async def test_the_ceiling_refuses_a_block_over_it_and_nothing_is_left_open(
        kind, ceiling, reach, world, monkeypatch):  # noqa: F811
    monkeypatch.setenv(CEILING, ceiling)
    app, ask, _worst, _unit = await _on(kind, world, monkeypatch)
    app.reach = reach
    asked = await _block(app, yes=False, **ask)
    assert asked.status == "needs_confirmation" and CEILING in (asked.notice or ""), asked   # said before the yes
    out = await _block(app, **ask)
    assert (out.status, out.reason) == ("refused", "envelope_ceiling"), out
    assert _rows(app) == [] and [e for e in _envelopes(app) if e["state"] != "closed"] == []
    assert not REACH_ONLY.search(out.notice or ""), out.notice
    assert not app.shapes["compute"].spend_confirmed


@pytest.mark.parametrize("missing", ["ledger", "walltime"])
async def test_a_ceiling_that_cannot_be_held_starts_no_block_and_the_question_says_so(
        missing, world, monkeypatch):  # noqa: F811
    """No ledger to hold the ceiling in, or a walltime nobody knows (nothing bounds what the block bills): the yes is
    refused, and the question before it says so, for the very reason the refusal then gives."""
    app = world.app
    monkeypatch.setenv(CEILING, "100")
    if missing == "ledger":
        monkeypatch.setattr(Ledger, "open", _no_ledger)
    wall = "01:00:00" if missing == "ledger" else ""
    asked = await _block(app, yes=False, wall=wall)
    out = await _block(app, wall=wall)
    assert (out.status, out.reason) == ("refused", "envelope_ceiling"), out
    assert not app.shapes["compute"].spend_confirmed and app.block_reserved == {}, out
    why = out.notice.removeprefix("Refused: ").removesuffix(" Nothing was started.")
    assert why.startswith(CEILING), why
    assert asked.status == "needs_confirmation" and asked.envelope is None, asked
    assert f"A yes would be refused: {why}" in asked.notice, asked.notice


@pytest.mark.parametrize("beside", ["nothing", "a budget of its jobs"])
@pytest.mark.parametrize("kind", ["ssh", "mep"])
async def test_a_yes_to_a_block_that_nothing_bounds_starts_no_job_and_the_question_says_so(
        kind, beside, world, monkeypatch):  # noqa: F811
    """Its walltime is not known, and no ceiling is set. A job of hpc-bridge's own is counted before it is submitted, as
    any block in an envelope is: the question says that the yes comes to nothing, for the reason the yes then gives.
    Globus Compute starts a facility endpoint's block with no row, as before."""
    app, ask, *_ = await _on(kind, world, monkeypatch)
    if beside != "nothing":
        ledger_session.ledger_of(app).add_envelope(
            "env-00000000feed", facility=governance.facility_key(app), account=None, unit="node-hours", cap=10.0,
            deadline=time.time() + 86400, approved_by=app.session_token, owner=Owner.here())
    asked = await _block(app, yes=False, **{**ask, "wall": ""})
    assert asked.status == "needs_confirmation" and asked.envelope is None, asked
    counted = kind == "ssh" or beside != "nothing"
    assert ("A yes would start nothing: " in asked.notice) is counted, asked.notice
    out = await _block(app, up=False, **{**ask, "wall": ""})
    if not counted:
        assert out.status == "up" and _rows(app) == [], out
        return
    assert (out.status, out.block_job_id, _rows(app)) == ("needs_confirmation", None, []), out
    assert not app.shapes["compute"].spend_confirmed, out
    why = out.notice.removeprefix("Nothing was started: ")
    assert "walltime is not known" in why and why.endswith("walltime=."), out.notice   # …and what to name
    assert f"A yes would start nothing: {why}" in asked.notice, (asked.notice, why)
    if kind == "ssh":
        assert world.sched.jobs() == {}, world.sched.jobs()
    if beside == "nothing":
        assert (await _block(app, wall="01:00:00")).status == "up"      # the walltime named: it starts


# ---- D2: a block that does not fit adds its worst case ------------------------------------------------------------------

async def test_a_second_blocks_yes_adds_its_worst_case_and_the_question_says_so(world):  # noqa: F811
    app = world.app
    await _block(app)
    [e] = _envelopes(app)
    asked = await _block(app, yes=False, partition="shared", wall="02:00:00")
    assert asked.status == "needs_confirmation" and asked.envelope.envelope_id == e["id"], asked
    assert asked.envelope.cap == 4.2, asked.envelope                                       # not raised by a question
    assert "adds up to 8.2 billing units" in asked.notice, asked.notice                    # 4/h × 2 h 3 min
    up = await _block(app, partition="shared", wall="02:00:00")
    assert up.status == "up" and up.envelope.envelope_id == e["id"], up
    assert up.envelope.cap == pytest.approx(4.2 + 8.2), up.envelope
    assert len(_envelopes(app)) == 1


async def test_the_ceiling_bounds_what_a_block_can_add(world, monkeypatch):  # noqa: F811
    """4.2 held, 8 allowed: another 4.2 is refused, the budget as it was. The first block runs on."""
    monkeypatch.setenv(CEILING, "8")
    await _confirmed(world.app, envelope={"cap": 4.2})                    # a job holds 4.2 of it
    out = await _block(world.app)
    assert (out.status, out.reason) == ("refused", "envelope_ceiling"), out
    assert [(e["state"], e["cap"]) for e in _envelopes(world.app)] == [("open", 4.2)] and _rows(world.app) == []


async def test_the_question_gives_the_ceilings_room_on_every_account_the_yes_is_held_to(world, monkeypatch):  # noqa: F811
    """The block goes into a budget for two accounts, and the ceiling is short on the other one: the question's figures
    are the refusal's (they had left room for the block)."""
    monkeypatch.setenv(CEILING, "9")
    app = world.app
    await _confirmed(app, account="other", envelope={"cap": 4.2})
    await _confirmed(app, account="hpcb", envelope={"cap": 4.2, "accounts": ["hpcb", "other"]})
    asked, out = await _block(app, yes=False, account="hpcb"), await _block(app, account="hpcb")
    assert (asked.status, out.reason) == ("needs_confirmation", "envelope_ceiling"), (asked, out)
    why = out.notice.removeprefix("Refused: ").removesuffix(" Nothing was started.")
    assert why in asked.notice, (asked.notice, out.notice)


@pytest.mark.parametrize("ceiling,cap", [(None, 24.0), (30.0, 24.0), (23.0, 20.0), (22.0, None)])
def test_what_ended_blocks_may_still_bill_counts_against_the_ceiling_and_never_moves_the_cap(tmp_path, ceiling, cap):
    """An envelope of 20 with 19 held, 15 of it by ended blocks the accounting has not charged yet. A block of 4 raises
    the cap by 4; where the ceiling has no room for that, the cap stays: it has room for the block once they are read.
    Neither is admitted where what may be billed, 23, is over the ceiling."""
    led = Ledger.open(tmp_path)
    env = led.add_envelope("env-0123456789ab", facility="f", account="a", unit="billing units", cap=20.0,
                           deadline=time.time() + 3600, approved_by="s", owner=Owner.here())
    led.reserve_job(env, "job-0", session="s", worst_case=4.0)
    for i in (1, 2, 3):
        led.reserve_job(env, f"job-{i}", session="s", worst_case=5.0, source="pool_block")
        led.update_job(f"job-{i}", released_at=time.time())

    def block():
        return led.reserve_job(env, "job-9", session="s", worst_case=4.0, account="a", source="pool_block",
                               raise_cap=True, ceiling=ceiling, ceiling_unit="billing units" if ceiling else None)

    if cap is None:
        with pytest.raises(EnvelopeCeiling):
            block()
        assert led.envelope(env)["cap"] == 20.0 and led.job("job-9") is None
        return
    row = block()
    assert (led.envelope(env)["cap"], row["cap_added"]) == (cap, cap - 20.0)
    for i in (1, 2, 3):
        led.update_job(f"job-{i}", state="cancelled", meter_source="sacct", charged=0.0, committed=0.0)
    led.update_job("job-9", state="ended", meter_source="sacct", charged=1.0, committed=0.0)
    assert led.envelope(env)["cap"] == min(cap, 21.0)                 # what the block billed of it is all that stays


def test_two_servers_blocks_at_once_never_pass_the_ceiling_together(tmp_path):
    """The ceiling is checked in the transaction that raises the cap: of eight sessions' blocks at once, each fitting
    alone, only as many are admitted as fit together."""
    led = Ledger.open(tmp_path)
    for i in range(8):
        led.add_envelope(f"env-{i:012x}", facility="f", account="a", unit="billing units", cap=0.1, deadline=4e9,
                         approved_by=f"s{i}", owner=Owner.here(), accounts=["a"], opened_for="block")
    led.close()
    got, start = [], threading.Barrier(8)

    def reserve(i: int) -> None:
        mine = Ledger.open(tmp_path)
        start.wait()
        try:
            mine.reserve_job(f"env-{i:012x}", f"job-{i:012x}", session=f"s{i}", worst_case=4.0, account="a",
                             source="pool_block", raise_cap=True, ceiling=13.0, ceiling_unit="billing units")
            got.append(i)
        except EnvelopeCeiling:
            pass
        finally:
            mine.close()

    threads = [threading.Thread(target=reserve, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)
    assert len(got) == 3, got                                             # 3 × 4 fits under 13 beside the rest's 0.1s


def _a_job_of_an_earlier_server(tmp_path):
    """(the ledger, what a yes on its terms reserves): one server's block with its job, in a budget of its own."""
    led = Ledger.open(tmp_path)

    def reserve(i: int) -> str:
        env, row = f"env-{i:012x}", f"job-{i:012x}"
        led.add_envelope(env, facility="f", account="a", unit="billing units", cap=0.1, deadline=4e9,
                         approved_by=f"s{i}", owner=Owner.here(), accounts=["a"], opened_for="block")
        led.reserve_job(env, row, session=f"s{i}", worst_case=4.0, account="a", source="pool_block", raise_cap=True)
        return row

    led.update_job(reserve(0), state="running", native_id="77", mailbox="mbx", sched_state="RUNNING", charged=1.5,
                   committed=2.5, limit_s=3600, script_hash="abc", live_seen_at=5.0)
    return led, reserve


@pytest.mark.parametrize("wrong", ["none", "no-row", "no-earlier", "over", "no-job", "taken", "started", "same"])
def test_a_job_moves_to_a_new_row_whole_or_not_at_all(tmp_path, wrong):
    """What is known of the job, and what it may still bill, is on the new row, and the old one and its budget hold
    nothing. Where either row is not there or not fit for it, nothing at all is written."""
    led, reserve = _a_job_of_an_earlier_server(tmp_path)
    old, new = "job-000000000000", reserve(1)
    if wrong == "over":
        led.update_job(old, state="ended")
    elif wrong == "no-job":
        led.update_job(old, native_id=None)
    elif wrong == "taken":
        led.drop_reservation(new, reason="given up")
    elif wrong == "started":
        led.update_job(new, state="queued", native_id="78")

    def all_rows():
        return [[tuple(r) for r in led._con.execute(f"select * from {t} order by id")] for t in ("job", "envelope")]

    before = all_rows()
    moved = led.take_over_job("job-ffffffffffff" if wrong == "no-earlier" else old,
                              {"no-row": "no-row-1", "same": old}.get(wrong, new), reason="counted on the new one")
    assert moved is (wrong == "none")
    if not moved:
        assert all_rows() == before
        return
    was, now = led.job(old), led.job(new)
    assert (was["state"], was["reason"], led.envelope("env-000000000000")["state"]) == (
        "refused", "counted on the new one", "closed")
    assert [now[k] for k in ("state", "native_id", "mailbox", "charged", "committed", "limit_s", "envelope_id")] == [
        "running", "77", "mbx", 1.5, 2.5, 3600, "env-000000000001"]
    assert not led.take_over_job(old, reserve(2), reason="again")


def test_of_servers_taking_one_job_over_at_once_one_gets_it(tmp_path):
    led, reserve = _a_job_of_an_earlier_server(tmp_path)
    rows = [reserve(i) for i in range(1, 9)]
    got, start = [], threading.Barrier(8)

    def take(row: str) -> None:
        mine = Ledger.open(tmp_path)
        start.wait()
        try:
            if mine.take_over_job("job-000000000000", row, reason=f"counted on {row}"):
                got.append(row)
        finally:
            mine.close()

    threads = [threading.Thread(target=take, args=(r,)) for r in rows]
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)
    assert len(got) == 1 and [r for r in rows if led.job(r)["native_id"] == "77"] == got, got


async def test_a_block_the_scheduler_refuses_takes_back_what_its_yes_added(world):  # noqa: F811
    """Nothing bills, so its hold and what its yes added go — as the real rejection leaves them."""
    app = world.app
    await _confirmed(app, envelope={"cap": 5})
    before = _envelopes(app)[0]["cap"]
    world.sched.knob(refuse=True)
    out = await _block(app)
    assert out.status == "down", out
    assert _rows(app)[0]["state"] == "refused" and _envelopes(app)[0]["cap"] == pytest.approx(before)


def _running(world, *, ran_s: int = 900) -> str:  # noqa: F811
    """The session's block's job, `ran_s` of it run so far."""
    job = world.app.shapes["compute"].block.driver.native
    node_block.ran(world, job, ran_s, billing=4)
    return job


async def _idled_out(world, *, ran_s: int = 900) -> str:  # noqa: F811
    """The session's block, its job read running, then ended for idleness after `ran_s`, with nobody looking: its node's
    last answer is as old as that idle time."""
    job = _running(world, ran_s=ran_s)
    await governance.tick(world.app)
    node_block.job_ended(world, job)
    world.app.shapes["compute"].block.driver.woke()
    return job


def _removable(app, monkeypatch) -> None:
    """The endpoint is this session's to remove from the login node, and a later yes stands one up there again."""
    async def teardown(_eid, *, wipe_credentials=False):
        return {"stopped": True, "deleted": True}

    async def bootstrap(*_a, **_k):
        return EndpointHandle(endpoint_id="fake-eid", name="fake", reused=False)

    monkeypatch.setattr(app.facility, "teardown", teardown, raising=False)
    monkeypatch.setattr(app.facility, "bootstrap", bootstrap, raising=False)


def _held_release(monkeypatch, where: str = "after") -> tuple[asyncio.Event, asyncio.Event]:
    """The next release of a block's job waits `before` it does anything, or `after` the scheduler lists the job no
    more: (it is there, what lets it go on). Any other release goes through."""
    there, go, real, first = asyncio.Event(), asyncio.Event(), counterpart_driver.release, [True]

    async def held(*a, **k):
        mine = bool(first and first.pop())
        out = await real(*a, **k) if where == "after" or not mine else None
        if mine:
            there.set()
            await go.wait()
        return out if out is not None else await real(*a, **k)

    monkeypatch.setattr(counterpart_driver, "release", held)
    return there, go


def _no_cancel_goes(m) -> None:
    """The login node does not answer a cancel: none is sent."""
    real = sched_channel._login

    async def login(app, cmd, *a, **k):
        if "scancel" in cmd:
            raise ConnectionError("the login node did not answer")
        return await real(app, cmd, *a, **k)

    m.setattr(sched_channel, "_login", login)


async def test_what_a_block_did_not_bill_of_its_yes_is_no_room_for_a_job(world):  # noqa: F811
    """The room a block's yes added was that block's: once it ended, what it did not bill goes back, so the next job
    asks as it did before the block (it had been queued on no yes)."""
    app = world.app
    await _confirmed(app, envelope={"cap": 4.2})                          # all of it held by the job
    second = {"command": "echo two", "walltime": "00:45:00"}
    assert (await _submit(app, **second)).phase == "needs_confirmation"
    await _block(app)
    await _idled_out(world, ran_s=600)                                    # 0.67 of the 4.2 it added
    await server._run_shell(app, "true")
    assert (await _submit(app, **second)).phase == "needs_confirmation"
    [e] = _envelopes(app)
    assert e["cap"] == pytest.approx(4.2 + 4 * 600 / 3600, abs=0.01), e


async def test_a_cap_the_user_named_is_not_lowered_when_a_block_ends(world):  # noqa: F811
    """What a block's yes added goes back when it ends — but not out of a cap the user has named since."""
    app = world.app
    await _confirmed(app, envelope={"cap": 4.2})
    await _block(app)
    await _submit(app, command="echo big", envelope={"cap": 20}, confirm_spend=True)
    await _idled_out(world, ran_s=600)
    await server._run_shell(app, "true")
    await governance.tick(app)
    assert _rows(app)[0]["charged"] == pytest.approx(4 * 600 / 3600, abs=0.01), _rows(app)
    assert _envelopes(app)[0]["cap"] == pytest.approx(20)


async def test_a_question_that_a_reading_may_settle_does_not_say_refused(world, monkeypatch):  # noqa: F811
    """The question reads no scheduler and the yes does: a block that ended early holds its worst case until then. The
    question had said the yes would be refused, and it was admitted."""
    monkeypatch.setenv(CEILING, "5.5")
    await _block(world.app)
    world.sched.knob(hide_sacct=[_running(world)])              # (its accounting comes after the question)
    await _idled_out(world)
    asked = await _block(world.app, yes=False)
    assert asked.status == "needs_confirmation" and "would be refused" not in asked.notice, asked.notice
    assert "may be refused" in asked.notice, asked.notice
    world.sched.knob(hide_sacct=[])
    assert (await _block(world.app)).status == "up"


async def test_a_yes_reads_the_ended_block_where_the_question_said_it_would(world, monkeypatch):  # noqa: F811
    """The room the reading frees may be the operator's ceiling's, not the cap's: this budget had room for the block,
    another session's since had taken the ceiling's, and the yes was refused without the reading it had promised."""
    monkeypatch.setenv(CEILING, "10")
    app = world.app
    await _block(app)
    [e], led = _envelopes(app), ledger_session.ledger_of(app)
    led.update_envelope(e["id"], cap=8.4)                       # as a second block's yes left it
    world.sched.knob(hide_sacct=[_running(world)])              # (its accounting comes after the question)
    await _idled_out(world, ran_s=600)
    await server._run_shell(app, "true")                        # finds the block gone
    led.add_envelope("env-00000000beef", facility="fakehpc", account=None, unit="billing units", cap=3.0, deadline=4e9,
                     approved_by="another-session", owner=Owner.here())
    asked = await _block(app, yes=False)
    assert "first reads what an ended block here really billed" in asked.notice, asked.notice
    world.sched.knob(hide_sacct=[])
    assert (await _block(app)).status == "up"


async def _failed_bring_up(app, monkeypatch, *, rows: bool = True) -> None:
    """The user's yes went to a block whose bring-up failed before anything was sent: its hold is kept for a retry
    (`rows`: there is a ledger to hold it in)."""
    async def fails(*_a, **_k):
        raise RuntimeError("the login node refused the connection")

    app.state.endpoint_id = None
    with monkeypatch.context() as m:
        m.setattr(app.facility, "bootstrap", fails, raising=False)
        assert (await _block(app)).status == "down"
    assert not rows or [r["state"] for r in _rows(app)] == ["reserved"]


@pytest.mark.parametrize("by", ["ensure_endpoint_up", "run_shell"])
async def test_a_bring_up_that_failed_is_tried_again_on_the_same_yes(world, monkeypatch, by):  # noqa: F811
    """Its endpoint comes up at the next call, which submits the block's job on the yes the user gave."""
    app = world.app
    await _failed_bring_up(app, monkeypatch)

    async def bootstrap(*_a, **_k):
        return EndpointHandle(endpoint_id="fake-eid", name="fake", reused=False)

    monkeypatch.setattr(app.facility, "bootstrap", bootstrap, raising=False)
    if by == "run_shell":   # (a command submits no block: it says that there is none, and the yes stands)
        ran = await server._run_shell(app, "true")
        assert ran.phase == "needs_confirmation" and node_block.submitted(world) == [], ran
    assert (await _block(app)).status == "up"
    assert [r["state"] for r in _rows(app)] == ["queued"], _rows(app)
    assert len(node_block.submitted(world)) == 1 and app.shapes["compute"].spend_confirmed


async def test_a_bring_up_that_failed_holds_nothing_once_other_terms_are_chosen(world, monkeypatch):  # noqa: F811
    """Nothing was sent, so the same yes can be tried again, its hold kept — but it is no block for the ceiling to count
    beside the one the user chose in its place."""
    app = world.app
    monkeypatch.setenv(CEILING, "5")
    await _failed_bring_up(app, monkeypatch)
    assert (await _block(app, partition="shared")).status == "up"
    assert [r["state"] for r in _rows(app)] == ["refused", "queued"], _rows(app)


async def test_a_yes_given_up_for_terms_the_ceiling_refuses_is_said(world, monkeypatch):  # noqa: F811
    """The block it was for asks again: the answer that gave it up says so."""
    app = world.app
    monkeypatch.setenv(CEILING, "5")
    await _failed_bring_up(app, monkeypatch)
    out = await _block(app, partition="shared", wall=None, walltime="02:00:00")
    assert (out.status, out.reason) == ("refused", "envelope_ceiling") and "given up" in out.notice, out
    assert (await _block(app, yes=False)).status == "needs_confirmation"


@pytest.mark.parametrize("how", ["stop", "teardown"])
async def test_a_bring_up_that_failed_holds_nothing_after_a_stop(world, monkeypatch, how):  # noqa: F811
    """No endpoint came up, so there is no block to stop — only the yes, and it ends there. (Its hold had stood for the
    rest of the session.)"""
    app = world.app
    await _failed_bring_up(app, monkeypatch)
    end = server._stop_endpoint if how == "stop" else server._teardown_endpoint
    assert (await end(app, jobs="cancel")).status == "down"
    assert [r["state"] for r in _rows(app)] == ["refused"] and not app.shapes["compute"].spend_confirmed, _rows(app)


@pytest.mark.parametrize("how", ["stop", "teardown"])
async def test_a_stop_ends_a_yes_that_no_ledger_holds(world, monkeypatch, how):  # noqa: F811
    """With no ledger the block has no reservation, and the yes to it ends with the stop all the same: the next command
    asks (it had started the billed block)."""
    app = world.app
    monkeypatch.setattr(Ledger, "open", _no_ledger)
    await _failed_bring_up(app, monkeypatch, rows=False)
    end = server._stop_endpoint if how == "stop" else server._teardown_endpoint
    assert (await end(app)).status == "down"
    assert not app.shapes["compute"].spend_confirmed
    ran = await server._run_shell(app, "true")
    assert ran.phase == "needs_confirmation" and not app.shapes["compute"].spend_confirmed, ran


async def _left_behind(kind: str, world, monkeypatch):  # noqa: F811
    """A session with no endpoint up whose stop still has something to end: an earlier server's block on record (SSH),
    or a block its own teardown left to drain on a facility endpoint."""
    if kind == "ssh":
        world.app.state.endpoint_id = None

        async def ended(*_a, **_k):
            return EndpointStatus(status="down", block_state="cold", spend_stopped=True)

        monkeypatch.setattr(earlier, "stop_cold", ended)
        return world.app
    app, _runner = await _attached(monkeypatch)
    assert (await _block(app, wall=None, partition=None)).status == "up"
    assert (await server._teardown_endpoint(app)).status == "down" and app.state.endpoint_id is None
    return app


@pytest.mark.parametrize("kind,how", [("ssh", "stop"), ("facility", "stop"), ("facility", "teardown")])
async def test_a_stop_that_ends_something_else_ends_an_unused_yes_too(kind, how, world, monkeypatch):  # noqa: F811
    """The next command asks. (It had started a billed block on the yes, after a stop that answered `down`.)"""
    app = await _left_behind(kind, world, monkeypatch)

    async def fails(*_a, **_k):
        raise RuntimeError("the service did not answer")

    ask = {} if kind == "ssh" else {"wall": None, "partition": None}
    with monkeypatch.context() as m:
        m.setattr(warmth, "ensure_warm", fails)
        m.setattr(app.facility, "bootstrap", fails if kind == "ssh" else None, raising=False)
        await _block(app, **ask)
    assert app.shapes["compute"].spend_confirmed
    end = server._stop_endpoint if how == "stop" else server._teardown_endpoint
    assert (await end(app)).status in ("down", "draining")
    assert not app.shapes["compute"].spend_confirmed and _rows(app)[-1]["state"] == "refused", _rows(app)
    assert (await server._run_shell(app, "true")).phase == "needs_confirmation"


@pytest.mark.parametrize("how", ["stop", "teardown"])
async def test_a_stop_beside_a_first_bring_up_ends_that_yes_and_says_so(world, monkeypatch, how):  # noqa: F811
    """No endpoint is up yet, and the block the user confirmed is on its way: the stop closed its budget, so its job is
    never submitted. (The stop had said that it leaves that block as it is.)"""
    app, started, go = world.app, asyncio.Event(), asyncio.Event()
    app.state.endpoint_id = None

    async def slow(*_a, **_k):
        started.set()
        await go.wait()
        raise RuntimeError("the login node refused the connection")

    monkeypatch.setattr(app.facility, "bootstrap", slow, raising=False)
    yes = asyncio.create_task(_block(app))
    await asyncio.wait_for(started.wait(), 20)
    end = asyncio.create_task((server._stop_endpoint if how == "stop" else server._teardown_endpoint)(app))
    if how == "teardown":   # (it waits its turn: by then the bring-up is over)
        await asyncio.sleep(0.05)
        go.set()
    out = await asyncio.wait_for(end, 20)
    go.set()
    await yes
    if how == "teardown":
        assert out.status == "down" and not app.shapes["compute"].spend_confirmed, out
        return
    assert (out.status, out.block_state, out.block_job_id) == ("down", "cold", None), out
    assert "ended that yes as well" in out.notice and "leaves that block" not in out.notice, out.notice
    assert not app.shapes["compute"].spend_confirmed and [r["state"] for r in _rows(app)] == ["refused"], _rows(app)
    app.state.endpoint_id = "fake-eid"   # (stood up since)
    assert (await server._run_shell(app, "true")).phase == "needs_confirmation"
    assert node_block.submitted(world) == []
    assert (await _block(app)).status == "up"


@pytest.mark.parametrize("how", ["stop", "teardown"])
@pytest.mark.parametrize("at", ["warm_template_reads", "_require_login",   # …then the yes is recorded
                                "check_stored_login", "bootstrap", "ensure_warm", "adopt_endpoint", "submit"])
async def test_no_block_is_up_after_a_stop_that_answered_down(world, monkeypatch, at, how):  # noqa: F811
    """The confirmed bring-up of a session with no endpoint up, held at each step it waits on in turn: a stop or a
    teardown beside it ends the yes, and nothing starts, or ends the block, or does not answer `down`."""
    app, held, go, loop = world.app, asyncio.Event(), asyncio.Event(), asyncio.get_running_loop()
    app.state.endpoint_id = None

    async def reached(step):
        # (the job is submitted outside the shape's turn)
        if step == at and (step == "submit" or app.turns.taken("compute")) and not held.is_set():
            held.set()
            await go.wait()

    if how == "teardown":
        _removable(app, monkeypatch)

    async def bootstrap(*_a, **_k):
        await reached("bootstrap")
        return EndpointHandle(endpoint_id="fake-eid", name="fake", reused=False)

    async def adopt(_eid):
        await reached("adopt_endpoint")

    def check_stored_login(**_k):   # (asked in a thread)
        asyncio.run_coroutine_threadsafe(reached("check_stored_login"), loop).result(20)
        return "works", None

    monkeypatch.setattr(app.facility, "bootstrap", bootstrap, raising=False)
    monkeypatch.setattr(app.facility, "adopt_endpoint", adopt, raising=False)
    app.login_flow = SimpleNamespace(login_required=lambda: False, check_stored_login=check_stored_login)

    def waits(step, real):
        async def first(*a, **k):
            await reached(step)
            return await real(*a, **k)
        return first

    for step in ("warm_template_reads", "_require_login", "ensure_warm"):
        monkeypatch.setattr(warmth, step, waits(step, getattr(warmth, step)))
    monkeypatch.setattr(node_job, "submit", waits("submit", node_job.submit))
    if how == "stop":
        yes = asyncio.create_task(_block(app))
        await asyncio.wait_for(held.wait(), 20)
        end = asyncio.create_task(server._stop_endpoint(app))
    else:   # it found nothing up just before the bring-up took its turn, and reads our jobs beside it
        found, jobs = asyncio.Event(), stopping._teardown_jobs

        async def beside(*a, **k):
            found.set()
            await held.wait()
            return await jobs(*a, **k)

        monkeypatch.setattr(stopping, "_teardown_jobs", beside)
        yes, turn = await _waits(monkeypatch, app, wall="01:00:00")
        end = asyncio.create_task(server._teardown_endpoint(app))
        await asyncio.wait_for(found.wait(), 20)
        turn.set()
        await asyncio.wait_for(held.wait(), 20)
    await asyncio.wait({end}, timeout=0.3)
    go.set()
    ended, out = await asyncio.wait_for(end, 20), await asyncio.wait_for(yes, 20)
    up = "compute" in app.shapes and app.shapes["compute"].spend_confirmed
    assert ended.status == ("draining" if up else "down"), (ended, out)
    if ended.status == "down" and ended.notice:
        assert "leaves that block as it is" not in ended.notice, ended.notice
    if at in ("warm_template_reads", "_require_login"):
        assert out.status == "needs_confirmation" and [r["state"] for r in _rows(app)] == ["refused"], (out, _rows(app))


def _cannot_write(*_a, **_k):
    raise sqlite3.OperationalError("disk I/O error")


async def _yes_that_starts_nothing(app, monkeypatch):
    """A yes that is not recorded (an earlier block is asked about first), its hold not given back: the ledger cannot
    be written then."""
    with monkeypatch.context() as m:
        m.setattr(earlier, "must_ask", lambda *_a: True)
        m.setattr(Ledger, "drop_reservation", _cannot_write)
        out = await _block(app)
    assert out.status == "needs_confirmation" and app.block_confirming == set(), out
    assert [r["state"] for r in _rows(app)] == ["reserved"], _rows(app)


async def test_a_hold_the_ledger_could_not_give_back_ends_at_the_next_yes(world, monkeypatch):  # noqa: F811
    """It had made every later yes wait for a call that was over (`busy`), for the life of the server."""
    app = world.app
    monkeypatch.setenv(CEILING, "5")
    await _yes_that_starts_nothing(app, monkeypatch)
    out = await _block(app)
    assert out.status == "up", out
    assert [r["state"] for r in _rows(app)] == ["refused", "queued"], _rows(app)


async def test_a_hold_the_ledger_could_not_give_back_ends_at_a_stop(world, monkeypatch):  # noqa: F811
    app = world.app
    monkeypatch.setenv(CEILING, "5")
    await _yes_that_starts_nothing(app, monkeypatch)
    assert (await server._stop_endpoint(app, jobs="cancel")).status == "down"
    assert [(r["state"], r["charged"] or 0) for r in _rows(app)] == [("refused", 0)], _rows(app)   # never billed
    assert [e["state"] for e in _envelopes(app)] == ["closed"]
    assert (await _block(app)).status == "up"


@pytest.mark.parametrize("how", ["stop", "teardown"])
async def test_a_stop_answers_when_the_ledger_cannot_give_a_hold_back(world, monkeypatch, how):  # noqa: F811
    app = world.app
    await _failed_bring_up(app, monkeypatch)
    end = server._stop_endpoint if how == "stop" else server._teardown_endpoint
    with monkeypatch.context() as m:
        m.setattr(Ledger, "drop_reservation", _cannot_write)
        assert (await end(app, jobs="cancel")).status == "down"
    assert not app.shapes["compute"].spend_confirmed and list(app.block_drops_owed) == [r["id"] for r in _rows(app)]
    assert (await end(app, jobs="cancel")).status == "down"
    assert [r["state"] for r in _rows(app)] == ["refused"] and not app.block_drops_owed, _rows(app)


@pytest.mark.parametrize("kind", ["ssh", "mep"])
async def test_two_calls_confirming_one_block_at_once_hold_it_once(kind, world, monkeypatch):  # noqa: F811
    """One block, one hold: the call that lost is told of the other, never that the ceiling refuses its block."""
    app, ask, worst, unit = await _on(kind, world, monkeypatch)
    monkeypatch.setenv(CEILING, f"{worst * 1.1:.2f}" + (f" {unit}" if unit == "node-hours" else ""))
    got = await asyncio.gather(_block(app, **ask), _block(app, **ask))
    assert {g.status for g in got} <= {"up", "busy"} and "up" in {g.status for g in got}, got
    assert [r["state"] != "refused" for r in _rows(app)].count(True) == 1, _rows(app)


async def test_a_yes_that_waited_for_a_refused_block_reserves_its_own(world, monkeypatch):  # noqa: F811
    """The second yes found the block confirmed already, so it reserved nothing, and waited. The scheduler refused that
    block meanwhile: a block the second yes then started was counted by no budget and no ceiling."""
    monkeypatch.setenv(CEILING, "5")
    app = world.app
    asked, waits, go, real = asyncio.Event(), asyncio.Event(), asyncio.Event(), node_job.submit
    advance = counterpart_driver.NodeBlock.advance

    async def advanced(self, **k):
        if asked.is_set():
            waits.set()
        await advance(self, **k)

    async def refused_first(*a, **k):
        if not asked.is_set():
            asked.set()
            await go.wait()
            world.sched.knob(refuse=True)                            # (this one submit's)
        return await real(*a, **k)

    monkeypatch.setattr(node_job, "submit", refused_first)
    monkeypatch.setattr(counterpart_driver.NodeBlock, "advance", advanced)
    first = asyncio.create_task(_block(app))
    await asyncio.wait_for(asked.wait(), 10)
    second = asyncio.create_task(_block(app))
    await asyncio.wait_for(waits.wait(), 10)
    go.set()
    got, up = await first, await second
    assert "nvalid account" in got.notice, got
    if up.status == "down":   # the second read the refusal first, and said it: nothing goes on without a new yes
        assert "is over" in got.notice and [r["state"] for r in _rows(app)] == ["refused"], (got, _rows(app))
        up = await _block(app)
    assert up.status == "up" and [r["state"] for r in _rows(app)] == ["refused", "queued"], (up, _rows(app))


async def test_a_stop_never_ends_the_block_a_yes_is_asking_for(world, monkeypatch):  # noqa: F811
    """A yes given while a stop runs has reserved its block, and not asked for it yet: nothing the stop released can
    have been that block, so the stop ends nothing of it. The stop spent the yes, though: the block is asked about
    again, and what it held is given back."""
    app = world.app
    await _block(app)
    releasing, release = _held_release(monkeypatch, "before")
    stop = asyncio.create_task(server._stop_endpoint(app, jobs="cancel"))
    await asyncio.wait_for(releasing.wait(), 20)
    yes, go = await _waits(monkeypatch, app, partition="shared")
    release.set()
    assert (await stop).status == "down"
    row = _rows(app)[-1]
    assert (row["partition"], row["state"], row["released_at"]) == ("shared", "reserved", None), _rows(app)
    go.set()
    out = await yes
    row = _rows(app)[-1]
    assert (out.status, out.block.queue) == ("needs_confirmation", "shared"), out
    assert (row["partition"], row["state"]) == ("shared", "refused") and not row["charged"], _rows(app)


async def _let_go(world, monkeypatch, tool: str, reads: str, jobs: str | None = "cancel"):  # noqa: F811
    """The tool `stop_endpoint` or `teardown_endpoint`, held once it has let go of the session's block, in one of the
    reads that follow: (its task, let it read, the block's job)."""
    from hpc_bridge import commands, sched_jobs, stewards
    from hpc_bridge.core import Core

    app, reading, read = world.app, asyncio.Event(), asyncio.Event()
    if tool == "teardown_endpoint":
        _removable(app, monkeypatch)
    await _block(app)
    first = _running(world, ran_s=360)                               # 0.1 h, at 4 billing units an hour
    where = {"billing_jobs": sched_jobs, "close_ended": stewards, "_with_footprint": commands}[reads]
    real = getattr(where, reads)

    async def held(a, *args, **k):
        if "compute" not in app.shapes and not reading.is_set():
            reading.set()
            await read.wait()
        return await real(a, *args, **k)

    monkeypatch.setattr(where, reads, held)
    task = asyncio.create_task(getattr(Core(app).call(), tool)(jobs=jobs))
    await asyncio.wait({task, asyncio.create_task(reading.wait())}, timeout=20, return_when=asyncio.FIRST_COMPLETED)
    assert reading.is_set(), task.result()
    return task, read, first


@pytest.mark.parametrize("reads,yes_at", [("billing_jobs", "answered"), ("billing_jobs", "_ensure_up_steps"),
                                          ("_with_footprint", "warm_template_reads")])
async def test_a_yes_given_after_a_stops_release_keeps_its_block_and_its_budget(
        reads, yes_at, world, monkeypatch):  # noqa: F811
    """The stop reads the accounting, then the login node, once its block is released. A yes given then is for the next
    block: up when the stop answers, or still on its way there (off the session's lock, or holding it). The stop leaves
    that block and its budget as they are, and does not answer `down`; the next stop releases the block."""
    app = world.app
    stop, read, first = await _let_go(world, monkeypatch, "stop_endpoint", reads)
    assert world.sched.job(first)["state"] == "CANCELLED"
    on_its_way, go = asyncio.Event(), asyncio.Event()
    if yes_at == "answered":
        go.set()
    else:
        where = warmth if yes_at == "warm_template_reads" else bring_up
        real = getattr(where, yes_at)

        async def slow(*a, **k):
            on_its_way.set()
            await go.wait()
            return await real(*a, **k)

        monkeypatch.setattr(where, yes_at, slow)
    yes = asyncio.create_task(_block(app))
    await asyncio.wait({yes, asyncio.create_task(on_its_way.wait())}, timeout=20, return_when=asyncio.FIRST_COMPLETED)
    read.set()
    st = await asyncio.wait_for(stop, 20)
    assert (st.status, st.spend_stopped) == ("draining", False), st
    assert st.session_spend == pytest.approx(0.4, abs=0.02), st      # the released block's, to its cancel
    if yes_at == "answered":
        assert (st.block_state, st.block_job_id) == ("warm", yes.result().block_job_id), st
    go.set()
    up = await asyncio.wait_for(yes, 20)
    second = up.block_job_id
    assert up.status == "up" and second not in (None, first) and app.shapes["compute"].spend_confirmed, up
    assert world.sched.job(second)["state"] == "RUNNING"
    assert [e["state"] for e in _envelopes(app) if e["id"] == up.envelope.envelope_id] == ["open"], _envelopes(app)
    st = await server._stop_endpoint(app, jobs="cancel")
    assert (st.status, st.spend_stopped, st.block_state) == ("down", True, "cold"), st
    assert world.sched.job(second)["state"] == "CANCELLED" and "compute" not in app.shapes


@pytest.mark.parametrize("tool,reads", [("teardown_endpoint", "billing_jobs"), ("stop_endpoint", "_with_footprint"),
                                        ("teardown_endpoint", "close_ended")])
async def test_a_block_that_comes_up_in_the_last_reads_of_a_stop_or_a_teardown_is_in_its_answer(
        tool, reads, world, monkeypatch):  # noqa: F811
    """What the stop leaves on the login node, or the mailboxes of what the teardown ended, are read last: a yes given
    then brings the next block up, and the answer is not `down`. While a teardown still ends things, the yes is told to
    wait (`busy`) and starts nothing."""
    app = world.app
    end, read, _first = await _let_go(world, monkeypatch, tool, reads)
    out = await asyncio.wait_for(_block(app), 20)
    read.set()
    st = await asyncio.wait_for(end, 20)
    if reads == "billing_jobs":
        assert (out.status, out.reason, st.status) == ("busy", "call_in_flight", "down"), (out, st)
        assert not app.shapes["compute"].spend_confirmed
        return
    assert (out.status, st.status, st.spend_stopped) == ("up", "draining", False), (out, st)
    assert (st.block_state, st.block_job_id) == ("warm", out.block_job_id), st


@pytest.mark.parametrize("tool,then", [("stop_endpoint", "stop"), ("stop_endpoint", "switch"),
                                       ("teardown_endpoint", "stop"), ("stop_endpoint", "confirmed")])
async def test_a_newer_block_let_go_of_in_the_last_reads_keeps_a_stop_from_down_until_it_is_released(
        tool, then, world, monkeypatch):  # noqa: F811
    """The next yes's block comes up while a stop makes its last read, and another call lets go of it before that stop
    answers: a second stop, or a switch to other terms, whose cancel did not go. It may still run, so the first stop
    does not answer `down` either. Once a release is confirmed, it does."""
    app = world.app
    reads = "close_ended" if tool == "teardown_endpoint" else "_with_footprint"
    end, read, _first = await _let_go(world, monkeypatch, tool, reads)
    up = await asyncio.wait_for(_block(app), 20)
    second = up.block_job_id
    assert up.status == "up", up
    with monkeypatch.context() as m:
        if then != "confirmed":
            _no_cancel_goes(m)
        if then == "switch":
            other = await _block(app, partition="shared", yes=False)
        else:
            other = await server._stop_endpoint(app, jobs="cancel")
    assert other.status == {"stop": "draining", "switch": "needs_confirmation", "confirmed": "down"}[then], other
    read.set()
    st = await asyncio.wait_for(end, 20)
    if then == "confirmed":
        assert (st.status, world.sched.job(second)["state"]) == ("down", "CANCELLED"), st
        return
    assert world.sched.job(second)["state"] == "RUNNING"
    assert (st.status, st.spend_stopped) == ("draining", False), st
    st = await server._stop_endpoint(app, jobs="cancel")
    assert (st.status, st.spend_stopped, world.sched.job(second)["state"]) == ("down", True, "CANCELLED"), st


async def test_a_switch_says_one_figure_for_what_its_last_block_billed(world):  # noqa: F811
    """The block ran a minute when the call that names another queue ends it. The question that follows says what is
    spent of the budget: the figure of the reading that the end made, as the envelope beside it and `session_spend`
    say it."""
    app = world.app
    await _block(app)
    _running(world, ran_s=360)                                       # 0.1 h, at 4 billing units an hour
    st = await _block(app, partition="shared", yes=False)
    assert st.status == "needs_confirmation" and _rows(app)[0]["state"] == "cancelled", (st, _rows(app))
    assert st.session_spend_basis == "scheduler" and st.session_spend == pytest.approx(0.4, abs=0.01), st
    assert st.envelope.spent == pytest.approx(st.session_spend, abs=1e-3), st.envelope
    assert f"({st.session_spend:.2g} {st.session_spend_unit} of it spent)" in st.notice, st.notice


@pytest.mark.parametrize("then", ["stop", "switch"])
async def test_a_block_that_comes_up_while_a_stops_own_release_is_out_is_not_covered_by_it(
        then, world, monkeypatch):  # noqa: F811
    """The stop's release has cancelled its block's job, and its answer is on the way. A yes to another queue brings up
    the next block, and another call lets go of that one, its cancel not gone. The first release says nothing of it, so
    the stop does not answer `down`; the next one does, once it has cancelled it."""
    app = world.app
    first = (await _block(app)).block_job_id
    released, go = _held_release(monkeypatch)
    stop = asyncio.create_task(server._stop_endpoint(app, jobs="cancel"))
    await asyncio.wait_for(released.wait(), 20)
    up = await asyncio.wait_for(_block(app, partition="shared"), 20)
    second = up.block_job_id
    assert up.status == "up" and second not in (None, first), up
    with monkeypatch.context() as m:
        _no_cancel_goes(m)
        if then == "switch":
            assert (await _block(app, partition="main", yes=False)).status == "needs_confirmation"
        else:
            assert (await server._stop_endpoint(app, jobs="cancel")).status == "draining"
    go.set()
    st = await asyncio.wait_for(stop, 25)
    assert (st.status, st.spend_stopped, world.sched.job(second)["state"]) == ("draining", False, "RUNNING"), st
    st = await server._stop_endpoint(app, jobs="cancel")
    assert (st.status, st.spend_stopped, world.sched.job(second)["state"]) == ("down", True, "CANCELLED"), st


@pytest.mark.parametrize("yes", [True, False])
async def test_a_block_whose_cancel_has_gone_is_never_said_to_be_up(yes, world, monkeypatch):  # noqa: F811
    """A stop has cancelled the block's job and has not answered yet; the session still holds the block. A call for the
    same block starts nothing and is not told `up`: it is to be made again once the stop has answered, and the same yes
    then starts the next block."""
    app = world.app
    first = (await _block(app)).block_job_id
    released, go = _held_release(monkeypatch)
    stop = asyncio.create_task(server._stop_endpoint(app, jobs="cancel"))
    await asyncio.wait_for(released.wait(), 20)
    assert app.shapes["compute"].spend_confirmed and world.sched.job(first)["state"] == "CANCELLED"
    out = await asyncio.wait_for(_block(app, yes=yes, up=False), 20)
    assert (out.status, out.reason, out.block_job_id) == ("busy", "call_in_flight", None), out
    assert len(_rows(app)) == app.blocks_asked == 1, _rows(app)
    go.set()
    st = await asyncio.wait_for(stop, 25)
    assert (st.status, st.spend_stopped) == ("down", True), st
    up = await asyncio.wait_for(_block(app), 20)
    assert up.status == "up" and up.block_job_id not in (None, first), up


async def test_a_wait_ends_when_a_stop_cancels_the_block_it_waits_for(world, monkeypatch):  # noqa: F811
    """The block's job is queued and one call waits for it to come up. A stop that has cancelled the job, and has not
    answered yet, ends that wait: it is told to stop waiting, not that the block is still coming up."""
    app = world.app
    asked = await _block(app, up=False)
    released, go = _held_release(monkeypatch)
    waits = asyncio.create_task(bring_up._wait_for_block(app, "compute", asked, started=time.monotonic(), wait_s=15))
    await asyncio.sleep(0.05)
    stop = asyncio.create_task(server._stop_endpoint(app, jobs="cancel"))
    await asyncio.wait_for(released.wait(), 20)
    out = await asyncio.wait_for(waits, 5)
    assert not stop.done() and "Stopped waiting" in out.notice, out
    go.set()
    assert (await asyncio.wait_for(stop, 25)).status == "down"


async def test_a_newer_block_whose_submit_had_no_answer_keeps_a_stop_from_down(world, monkeypatch):  # noqa: F811
    """A stop is in its last read; a yes submits its block's job, and the answer is lost. A second stop finds no job of
    that name listed, but one may still come, so it answers `draining`. So does the first."""
    app = world.app
    end, read, first = await _let_go(world, monkeypatch, "stop_endpoint", "_with_footprint")
    world.sched.knob(no_receipt=True, hide_squeue=[(unseen := str(int(first) + 1))], hide_sacct=[unseen])
    asked = await _block(app, up=False)
    assert (asked.status, asked.block_job_id, _rows(app)[-1]["state"]) == ("provisioning", None, "submit_unknown"), asked
    assert (await server._stop_endpoint(app, jobs="cancel")).status == "draining"
    read.set()
    st = await asyncio.wait_for(end, 20)
    assert (st.status, st.spend_stopped) == ("draining", False), st


async def test_a_running_block_let_go_of_is_not_called_an_ended_job(world, monkeypatch):  # noqa: F811
    """A switch whose cancel did not go leaves the block running in the session's jobs budget. What it may still bill is
    no hold that a reading frees, so the refusal of a job there does not say so."""
    from hpc_bridge.ledger import envelope_hold

    app = world.app
    eid = (await _confirmed(app, envelope={"cap": 9})).envelope.envelope_id
    await _block(app)
    _running(world, ran_s=360)
    with monkeypatch.context() as m:
        _no_cancel_goes(m)
        assert (await _block(app, partition="shared", yes=False)).status == "needs_confirmation"
    await governance.tick(app)
    for n in range(4):
        if (out := await _submit(app, command=f"echo {n}")).reason == "envelope_exhausted":
            break
    assert [r["state"] for r in _rows(app)] == ["running"] and envelope_hold(ledger_session.ledger_of(app)._con, eid)[0] > 4
    assert out.reason == "envelope_exhausted" and "ended jobs" not in out.notice, out.notice


async def test_a_yes_that_started_nothing_does_not_keep_a_stop_from_down(world, monkeypatch):  # noqa: F811
    """The stop is in its last read; the scheduler refuses the block another call's yes asks for. No block came of it."""
    app = world.app
    end, read, _first = await _let_go(world, monkeypatch, "stop_endpoint", "_with_footprint")
    world.sched.knob(refuse=True)
    out = await asyncio.wait_for(_block(app), 20)
    read.set()
    st = await asyncio.wait_for(end, 20)
    assert (out.status, st.status) == ("down", "down"), (out, st)


def _accounting_hangs(world, monkeypatch) -> list[Future]:  # noqa: F811
    """No read of the accounting is answered (`node_block.accounting_hangs`), and a stop waits a moment for one."""
    reads = node_block.accounting_hangs(monkeypatch, world)
    monkeypatch.setattr(counterpart_driver, "RELEASE_S", 3.0)
    monkeypatch.setattr(stopping, "STOP_AFTER_S", 0.1)
    return reads


@pytest.mark.parametrize("tool,answered", [("stop", True), ("stop", False), ("teardown", False)])
async def test_a_confirmed_stop_of_a_block_alone_is_down_though_the_accounting_does_not_answer(
        tool, answered, world, monkeypatch):  # noqa: F811
    """A loaded login node: the release is confirmed, and the one read after it never comes back. Whether anything else
    of ours can bill is in the ledger, so the answer is `down`. What the block billed is then its clock's, or its worst
    case; `status` of its budget has the scheduler's figure once the login node answers."""
    app = world.app
    if tool == "teardown":
        _removable(app, monkeypatch)
    job = (await _block(app, up=answered)).block_job_id
    node_block.ran(world, job, 360, billing=4)                       # 0.1 h, at 4 billing units an hour
    if answered:
        app.shapes["compute"].warm_since -= 360                      # its own clock has it too
    with monkeypatch.context() as m:
        reads = _accounting_hangs(world, m)
        out = await getattr(server, f"_{tool}_endpoint")(app, jobs="cancel")
    # (a teardown that ends `down` says so by its status alone)
    assert (out.status, out.spend_stopped, len(reads)) == ("down", True if tool == "stop" else None, 1), out
    assert world.sched.job(job)["state"] == "CANCELLED"
    spend = (0.4, "clock") if answered else (4.2, "worst_case")
    assert (out.session_spend, out.session_spend_basis) == (pytest.approx(spend[0], abs=0.02), spend[1]), out
    if tool == "teardown":
        return
    (row,), (env,) = _rows(app), _envelopes(app)
    assert row["native_id"] == job and env["id"] in out.notice and not REACH_ONLY.search(out.notice), out
    said = await server._status(app, env["id"])
    assert (said.session_spend, said.session_spend_basis) == (pytest.approx(0.4, abs=0.01), "scheduler"), said
    assert (_rows(app)[0]["state"], _envelopes(app)[0]["state"]) == ("cancelled", "closed"), (_rows(app), _envelopes(app))


@pytest.mark.parametrize("beside", ["submit_job", "campaign", "hand", "another endpoint", "another facility", "a yes"])
async def test_what_the_ledger_holds_beside_the_block_decides_a_stop_whose_last_read_hangs(
        beside, world, monkeypatch):  # noqa: F811
    """Recorded while the stop released the block: work of ours here that can still bill keeps it from `down`, another
    facility's is named beside it, and a newer yes's block is said as after any other stop."""
    app, led = world.app, ledger_session.ledger_of(world.app)
    first = (await _block(app)).block_job_id
    reads, real = _accounting_hangs(world, monkeypatch), counterpart_driver.release

    async def released(*a, **k):
        done = await real(*a, **k)
        if beside == "a yes":
            return done
        elsewhere, block = beside == "another facility", beside == "another endpoint"
        led.add_envelope("env-0123456789ab", facility="elsewhere" if elsewhere else app.machine, account=None,
                         unit="billing units", cap=10.0, deadline=time.time() + 86400, approved_by=app.session_token,
                         owner=Owner.here(), endpoint_id="other-eid" if elsewhere or block else "fake-eid")
        if beside == "hand":
            led.add_hand("0123456789ab", envelope_id="env-0123456789ab", facility=app.machine,
                         session=app.session_token, mark_path=str(world.tmp / "mark"))
        else:
            led.reserve_job("env-0123456789ab", "job-0123456789ab", session=app.session_token, worst_case=4.0,
                            source="pool_block" if block else "campaign" if beside == "campaign" else "submit_job",
                            native_id="901", state="queued", walltime_s=3600.0, rate=4.0)
        return done

    yeses, after = [], sched_jobs.after_stop

    async def last_look(*a, **k):   # (the block is let go of by now: a yes asks for another)
        if beside == "a yes":
            yeses.append(asyncio.create_task(_block(app, up=False)))
            while len(world.sched.jobs()) < 2 and not yeses[0].done():
                await asyncio.sleep(0.01)
        return await after(*a, **k)

    monkeypatch.setattr(counterpart_driver, "release", released)
    monkeypatch.setattr(sched_jobs, "after_stop", last_look)
    out = await asyncio.wait_for(server._stop_endpoint(app, jobs="cancel"), 40)
    assert reads, out
    assert (out.status, out.spend_stopped) == {"another facility": ("down", True), "a yes": ("draining", False)}.get(
        beside, ("draining", None)), out
    assert len(out.jobs_elsewhere or []) == (beside == "another facility"), out
    if beside == "a yes":
        yeses[0].cancel()   # its answer reads the accounting too: the block is asked for, and that is what counts
        assert out.block_state != "cold" and [r["native_id"] for r in _rows(app)] == [first, "1002"], (out, _rows(app))
        assert [e["state"] for e in _envelopes(app)][-1] == "open", _envelopes(app)


async def test_an_earlier_servers_block_never_makes_a_yes_wait(world, monkeypatch):  # noqa: F811
    """`busy` is for another call of this session on its way to its block. A row an earlier server left, in a budget
    this session took over, had said it for ever."""
    from tests.test_batch_phase2a import _new_session

    monkeypatch.setenv(CEILING, "10")
    await _confirmed(world.app, envelope={"cap": 4.2})
    await _block(world.app)
    app2 = _new_session(world)
    assert (await _submit(app2, command="echo two", walltime="00:10:00", confirm_spend=True)).phase != "refused"
    out = await _block(app2)
    assert (out.status, out.reason) == ("refused", "envelope_ceiling"), out


# ---- whose budget: never a swarm's, nor another session's ----------------------------------------------------------------

@pytest.mark.parametrize("whose", ["swm-0123456789ab", "another-session"])
async def test_a_blocks_yes_never_touches_an_envelope_that_is_not_the_sessions(world, whose):  # noqa: F811
    """Two-tier consent: a swarm's envelope is the one its user signed in their own terminal, and another session's is
    its own user's. A relayed confirm_spend=True opens this session's own beside it."""
    app = world.app
    led = ledger_session.ledger_of(app)
    led.add_envelope("env-00000000feed", facility="fakehpc", account=None, unit="billing units", cap=1000.0,
                     deadline=4e9, approved_by=whose, owner=Owner.here())
    before = led.envelope("env-00000000feed")
    up = await _block(app)
    assert up.status == "up" and up.envelope.envelope_id != "env-00000000feed", up
    assert led.envelope("env-00000000feed") == before and led.jobs(envelope_id="env-00000000feed") == []


async def test_a_blocks_yes_never_adds_to_another_conversations_budget(world):  # noqa: F811
    """As for a job or a campaign: a budget one conversation's user approved is not another's to raise. Theirs opens
    beside it, and holds blocks alone."""
    app = world.app
    a, b = Agent(id="a", root="a"), Agent(id="b", root="b")
    await _submit(app, envelope={"cap": 5}, agent=a)
    out = await _submit(app, envelope={"cap": 5}, confirm_spend=True, agent=a)
    asked = await _block(app, yes=False, agent=b)
    assert asked.envelope is not None and asked.envelope.state == "proposed", asked.envelope
    up = await _block(app, agent=b)
    assert up.status == "up" and up.envelope.envelope_id != out.envelope.envelope_id, up
    assert [(e["cap"], bool(governance.is_block_budget(e))) for e in _envelopes(app)] == [(5.0, False), (4.2, True)]


async def test_run_shells_question_names_the_budget_its_conversation_has(world):  # noqa: F811
    """run_shell asks for the block it needs: its question is for the conversation that called, as
    ensure_endpoint_up's is — it had said the yes would open a budget the user had already."""
    app, a = world.app, Agent(id="", root="conversation-1", main=True)
    await _submit(app, envelope={"cap": 9}, agent=a)
    await _submit(app, envelope={"cap": 9}, confirm_spend=True, agent=a)
    server._shape_runtime(app, "compute").user_endpoint_config.update(walltime="01:00:00", partition="main")
    asked = await server._run_shell(app, "true", agent=a)
    assert asked.phase == "needs_confirmation" and "counts in this session's budget" in asked.notice, asked.notice


@pytest.mark.parametrize("ceiling", [None, "5"])
async def test_run_shells_question_on_another_conversations_block_says_nothing_of_a_budget(
        ceiling, world, monkeypatch):  # noqa: F811
    """The block is reserved already, by the yes that started it: one more yes to it adds nothing and meets no ceiling.
    run_shell asks in the words ensure_endpoint_up uses."""
    if ceiling is not None:
        monkeypatch.setenv(CEILING, ceiling)
    app, a, b = world.app, Agent(id="", root="conversation-1", main=True), Agent(id="", root="conversation-2", main=True)
    assert (await _block(app, agent=a)).status == "up"
    asked = await server._run_shell(app, "true", agent=b)
    assert asked.phase == "needs_confirmation" and asked.block is not None, asked
    assert asked.notice == (await _block(app, yes=False, agent=b)).notice, asked.notice
    assert "budget" not in asked.notice and CEILING not in asked.notice, asked.notice
    assert (await _block(app, agent=b)).status == "up" and [e["cap"] for e in _envelopes(app)] == [4.2]


async def test_a_block_is_not_held_up_by_a_campaigns_budget_past_its_deadline(tmp_path, monkeypatch):
    """On a facility endpoint no tick ends an envelope at its deadline: every block's yes was sent to it, turned away
    and asked for again, for ever."""
    from tests.test_campaign_phase3b import _opened, _polaris

    app = await _polaris(tmp_path, monkeypatch)
    _ask, out = await _opened(app)
    led, past = ledger_session.ledger_of(app), time.time() - 60
    led.update_envelope(out.envelope.envelope_id, deadline=past)
    led.update_campaign(out.campaign.campaign_id, deadline=past)
    await server._status(app, out.campaign.campaign_id)
    kw = {"account": "hpcb", "walltime": "00:15:00"}
    asked = await server._ensure_endpoint_up(app, "compute", confirm_spend=False, **kw)
    assert asked.envelope is not None and asked.envelope.state == "proposed", asked.envelope
    up = await server._ensure_endpoint_up(app, "compute", confirm_spend=True, **kw)
    assert up.status in ("up", "provisioning"), up
    assert led.envelope(out.envelope.envelope_id)["state"] in ("draining", "closed")


@pytest.mark.parametrize("ceiling", [None, "9"])
@pytest.mark.parametrize("passes", ["before the question", "before the yes", "while the yes reads"])
async def test_a_yes_never_meets_a_jobs_budget_past_its_deadline(passes, ceiling, world, monkeypatch):  # noqa: F811
    """Whenever that budget's deadline passes, the block's yes starts the block, in a budget of its own. What is left
    under the passed budget's cap is no longer anyone's to spend: the ceiling counts only what its job holds."""
    from hpc_bridge import sched_channel

    if ceiling is not None:
        monkeypatch.setenv(CEILING, ceiling)
    app = world.app
    eid = (await _confirmed(app, envelope={"cap": 8})).envelope.envelope_id    # its job holds 4.2
    led, login = ledger_session.ledger_of(app), sched_channel._login

    def runs_out(in_s: float) -> float:
        led.update_envelope(eid, deadline=(at := time.time() + in_s))
        return at

    if passes == "before the question":
        runs_out(-1)
    asked = await _block(app, yes=False)
    assert asked.status == "needs_confirmation", asked
    if passes == "before the question":
        assert asked.envelope.state == "proposed" and CEILING not in asked.notice, asked
    else:
        assert asked.envelope.envelope_id == eid, asked
    if passes == "before the yes":
        runs_out(-1)
    elif passes == "while the yes reads":
        at = runs_out(1.0)

        async def slow(*a, **k):
            await asyncio.sleep(max(0.0, at + 0.01 - time.time()))
            return await login(*a, **k)

        monkeypatch.setattr(sched_channel, "_login", slow)
    up = await _block(app)
    assert up.status == "up", up
    [row] = _rows(app)
    assert row["envelope_id"] != eid and governance.is_block_budget(led.envelope(row["envelope_id"])), row


async def test_a_block_budget_nothing_fits_beside_is_closed_by_the_step_its_answers_name(world, monkeypatch):  # noqa: F811
    """What the budget holds cannot be read as a figure, so it admits no block and leaves a job no room under the
    ceiling. No answer sends the user to a cancel of it, which refuses a block's budget: they name the stop."""
    from hpc_bridge import sched_jobs

    monkeypatch.setenv(CEILING, "100")
    app = world.app
    await _block(app)
    await _idled_out(world, ran_s=600)
    assert (await _block(app, yes=False)).status == "needs_confirmation"            # (the block's end is read here)
    led, [row] = ledger_session.ledger_of(app), _rows(app)
    led.update_job(row["id"], meter_source="sacct", charged=float("inf"), state="ended")
    asked, yes, job = await _block(app, yes=False), await _block(app), await _submit(app, envelope={"cap": 9})
    assert (asked.status, yes.status) == ("needs_confirmation", "needs_confirmation") and len(_rows(app)) == 1, yes
    assert (job.phase, job.reason) == ("refused", "envelope_ceiling"), job
    assert (await sched_jobs.cancel(app, row["envelope_id"], "drain")).status == "refused"
    for notice in (asked.notice, yes.notice, job.notice):
        assert row["envelope_id"] not in " ".join(re.findall(r"cancel\([^)]*\)", notice)), notice
        assert "stop_endpoint" in notice, notice
    await server._stop_endpoint(app)
    assert led.envelope(row["envelope_id"])["state"] == "closed"
    assert (await _submit(app, envelope={"cap": 9})).phase == "needs_confirmation"
    assert (await _block(app)).status == "up"


def _counted_against_the_ceiling(app) -> float:
    led = ledger_session.ledger_of(app)
    return sum(led.ceiling_share(e) for e in _envelopes(app) if e["state"] != "closed")


@pytest.mark.parametrize("up", [True, False])
async def test_a_job_proposed_beside_a_block_no_reading_has_met_counts_the_job_alone(
        up, world, monkeypatch):  # noqa: F811
    """The block's own budget holds it from its yes on, its job running or still queued, so a job beside it is asked
    for, and let in, under a ceiling with room for the two."""
    monkeypatch.setenv(CEILING, "9")                                      # 4.2 for the block and 4.2 for the job
    app = world.app
    block = await _block(app, up=up)
    assert block.status == ("up" if up else "provisioning"), block
    asked = await _submit(app)
    assert asked.phase == "needs_confirmation" and asked.envelope.unledgered == [], asked
    assert asked.envelope.cap == pytest.approx(4.2), asked.envelope
    await _confirmed(app)
    assert _rows(app)[0]["native_id"] == block.block_job_id
    assert _counted_against_the_ceiling(app) == pytest.approx(8.4)


async def test_a_job_is_still_asked_about_while_the_blocks_row_cannot_be_written(world, monkeypatch):  # noqa: F811
    """Another process holds the ledger's write lock: the block's row has had its job since the submit, so the block is
    counted there, once, and never left out."""
    app = world.app
    await _block(app)
    job = _running(world)
    monkeypatch.setattr(Ledger, "update_job", _cannot_write)
    asked = await _submit(app)
    assert asked.phase == "needs_confirmation" and asked.envelope.unledgered == [], asked
    assert _rows(app)[0]["native_id"] == job and _counted_against_the_ceiling(app) == pytest.approx(4.2), _rows(app)


@pytest.mark.parametrize("jobs_budget", ["open already", "asked for later"])
async def test_a_block_that_outlives_its_budgets_deadline_is_counted_there_until_it_ends(
        jobs_budget, world, monkeypatch):  # noqa: F811
    """A block runs on past its budget's deadline, and that budget goes on holding it: a jobs' budget counts it only
    once its row there is settled."""
    monkeypatch.setenv(CEILING, "9")
    app, led = world.app, ledger_session.ledger_of(world.app)
    await _block(app)
    job, [row] = _running(world), _rows(app)
    await governance.tick(app)
    jobs = (await _confirmed(app)).envelope.envelope_id if jobs_budget == "open already" else None
    led.update_envelope(row["envelope_id"], deadline=time.time() - 1)
    await governance.tick(app)
    assert led.envelope(row["envelope_id"])["state"] == "draining"
    if jobs is None:
        jobs = (await _confirmed(app)).envelope.envelope_id
    await governance.tick(app)

    def unledgered() -> list[str]:
        return [u["native_id"] for u in json.loads(led.envelope(jobs)["unledgered"] or "[]")]

    assert unledgered() == [] and _counted_against_the_ceiling(app) == pytest.approx(8.4, abs=0.01)
    world.sched.set(job, state="COMPLETED", elapsed=1800)
    await governance.tick(app)
    assert led.envelope(row["envelope_id"])["state"] == "closed" and unledgered() == [job], _envelopes(app)


async def test_a_block_that_outlives_its_budget_is_counted_by_another_sessions_jobs(world):  # noqa: F811
    from tests.test_batch_phase2a import _new_session

    app = world.app
    await _block(app)
    job, [row] = _running(world), _rows(app)
    await governance.tick(app)
    ledger_session.ledger_of(app).update_envelope(row["envelope_id"], deadline=time.time() - 1)
    await governance.tick(app)
    asked = await _submit(_new_session(world, owner_gone=False))
    assert [u.native_id for u in asked.envelope.unledgered] == [job], asked.envelope


@pytest.mark.parametrize("budgets_endpoint", ["this", "none yet", "an earlier one"])
async def test_a_stop_frees_the_ceiling_of_a_gone_servers_block_nobody_read(world, monkeypatch,  # noqa: F811
                                                                            budgets_endpoint):
    """Its job was never known: once a stop has released every block of the endpoint, it holds nothing. (Its hold had
    stood for a walltime after the stop said "released".) The refusal before it names the stop. The block's row names
    its endpoint: its budget may have been opened before any was bound, or on one since made again."""
    from tests.test_batch_phase2a import _new_session

    monkeypatch.setenv(CEILING, "5")
    app = world.app
    if budgets_endpoint == "none yet":
        app.state.endpoint_id = None
    await _block(app)
    if budgets_endpoint == "an earlier one":
        led = ledger_session.ledger_of(app)
        led.update_envelope(led.envelopes(facility=governance.facility_key(app))[0]["id"], endpoint_id="earlier-eid")
    app2 = _new_session(world)
    app2.state.endpoint_id = app.state.endpoint_id
    out = await _block(app2)
    assert (out.status, out.reason) == ("refused", "envelope_ceiling") and "stop_endpoint" in out.notice, out
    assert (await server._stop_endpoint(app2, jobs="cancel")).status == "down"
    assert (await _block(app2)).status == "up", _rows(app2)


async def test_a_stop_ends_no_block_of_another_endpoint(world, monkeypatch):  # noqa: F811
    """Its release reached this endpoint alone: a gone server's block on another one may still run, and is held."""
    from tests.test_batch_phase2a import _new_session

    monkeypatch.setenv(CEILING, "5")
    world.app.state.endpoint_id = "other-eid"
    await _block(world.app)
    app2 = _new_session(world)
    assert (await server._stop_endpoint(app2, jobs="cancel")).status == "down"
    assert _rows(app2)[0]["state"] == "running" and (await _block(app2)).reason == "envelope_ceiling", _rows(app2)


@pytest.mark.parametrize("how", ["stop", "teardown"])
async def test_a_ledger_that_fails_after_the_release_does_not_fail_the_stop(world, monkeypatch, how):  # noqa: F811
    """The blocks are gone, and the answer says so: what is left is bookkeeping, which the rows' own bound settles."""
    import sqlite3

    app = world.app
    await _block(app)
    real, envelopes = governance.end_gone_blocks, Ledger.envelopes

    def fails(*_a, **_k):
        raise sqlite3.OperationalError("disk I/O error")

    def end_gone_blocks(*a):
        monkeypatch.setattr(Ledger, "envelopes", fails)
        try:
            real(*a)
        finally:
            monkeypatch.setattr(Ledger, "envelopes", envelopes)

    monkeypatch.setattr(governance, "end_gone_blocks", end_gone_blocks)
    end = server._stop_endpoint if how == "stop" else server._teardown_endpoint
    assert (await end(app, jobs="cancel")).status == "down"


async def test_a_gone_servers_block_in_a_jobs_budget_is_not_held_for_good_on_a_facility_endpoint(
        tmp_path, monkeypatch):
    """No tick reads that scheduler, so nothing had ended the block at its bound: the budget held it for ever."""
    from hpc_bridge import sched_channel
    from tests.support.facility_world import _mep_app

    app = await _mep_app(tmp_path, monkeypatch)
    led, now = ledger_session.ledger_of(app), time.time()
    led.add_envelope("env-0000000090ne", facility=governance.facility_key(app), account="hpcb", unit="node-hours",
                     cap=10.0, deadline=now + 4 * 3600, approved_by="gone", owner=Owner(Owner.here().host, 2 ** 22 + 7),
                     endpoint_id=app.state.endpoint_id)
    led.reserve_job("env-0000000090ne", "job-0000000090ne", session="gone", worst_case=4.2, source="pool_block",
                    walltime_s=3600, ignore_owner=True)
    await server._stop_endpoint(app, jobs="cancel", campaigns="cancel")
    assert led.envelope("env-0000000090ne")["state"] == "draining"
    monkeypatch.setattr(sched_channel, "_now", lambda: now + 5 * 3600)
    governance.retire_block_budgets(app)
    assert led.envelope("env-0000000090ne")["state"] == "closed", led.jobs(envelope_id="env-0000000090ne")


@pytest.mark.parametrize("left", [True, False], ids=["left", "connected"])
async def test_a_block_of_another_client_is_the_servers_still(left, world):  # noqa: F811
    """Its budget stays open while the block is up, for the other clients work on it, and nothing calls it an earlier
    server's, or another live one's: not the budget sweep, the next question, nor the stop, which ends it as it always
    did. So too once the client that said yes to it has left."""
    core = Core(world.app)
    a, b = (world.app.for_client(core.new_client()) for _ in range(2))
    a.test_world = b.test_world = world
    st = await _block(a)
    assert st.status == "up", st
    [row] = _rows(b)
    if left:
        core.release_client(a.client)
    governance.retire_block_budgets(b)
    led = ledger_session.ledger_of(b)
    assert led.envelope(row["envelope_id"])["state"] == "open" and led.job(row["id"])["released_at"] is None
    assert governance.earlier_blocks(b) == set() and earlier._whose(b, {"session": a.session_token}) == "mine"
    stopped = await server._stop_endpoint(b)
    assert stopped.status == "down" and world.sched.job(row["native_id"])["state"] == "CANCELLED", stopped


@pytest.mark.parametrize("over", ["ended", "let go of"])
async def test_a_left_clients_budget_frees_the_ceiling_once_its_block_is_over(over, world, monkeypatch):  # noqa: F811
    """No client can start another block in it: with its block over by itself, no stop asked, it is closed at the next
    question, not at its deadline a day later. A block let go of keeps it no longer: what it may bill is still held."""
    monkeypatch.setenv(CEILING, "5")
    core = Core(world.app)
    a, b = (world.app.for_client(core.new_client()) for _ in range(2))
    a.test_world = b.test_world = world
    assert (await _block(a)).status == "up"
    [row], led = _rows(a), ledger_session.ledger_of(a)
    core.release_client(a.client)
    if over == "let go of":
        led.update_job(row["id"], released_at=sched_channel._now())
        governance.retire_block_budgets(b)
        assert led.envelope(row["envelope_id"])["state"] == "draining" and led.job(row["id"])["state"] in JOB_LIVE
        return
    node_block.job_ended(world, row["native_id"], "TIMEOUT")
    asked = await _block(b)
    assert asked.status == "needs_confirmation" and row["native_id"] in asked.notice, asked   # the block before is gone
    out = await _block(b)
    assert out.status == "up", out
    assert [(e["state"], e["approved_by"]) for e in _envelopes(b)] == [("closed", a.session_token),
                                                                       ("open", b.session_token)], _envelopes(b)


def test_an_earlier_block_is_named_to_each_client(world, monkeypatch):  # noqa: F811
    """A yes is given knowing of a gone server's block once a question has named it to that client, not to another."""
    app = world.app
    core = Core(app)
    a, b = (app.for_client(core.new_client()) for _ in range(2))
    left = SimpleNamespace(endpoint_id="ep-1", job_ids=["4242"], request=None)
    monkeypatch.setattr(earlier, "_billing", lambda *_a: [left])
    monkeypatch.setattr(earlier, "_note", lambda *_a, **_k: "Job 4242 still bills.")
    earlier.name_blocks(a, {})
    assert earlier._told(a, left) and not earlier._told(b, left) and not earlier._told(app, left)


@pytest.mark.parametrize("kind", ["ssh", "mep"])
async def test_a_gone_servers_block_budget_frees_the_ceiling(kind, world, monkeypatch):  # noqa: F811
    """A server that ended with its budget open leaves nobody to close it: the next one drains it, and once its block
    has certainly ended — a node job once the next yes has read the scheduler's accounting, as its question said it
    would, a facility endpoint's by its walltime —, what it held no longer counts against the ceiling."""
    from hpc_bridge import sched_channel
    from tests.test_batch_phase2a import _new_session
    from tests.test_restart_block_record import _mep_server

    monkeypatch.setenv(CEILING, "5" if kind == "ssh" else "3 node-hours")
    if kind == "ssh":
        ask, app = {}, world.app
        await _block(app)
        app2 = _new_session(world)
    else:
        ask, app, app2 = {"partition": None, "wall": None}, _mep_server(monkeypatch), _mep_server(monkeypatch)
        await server._connect_facility(app, "globus1")
        assert (await _block(app, **ask)).status == "up"
        app2.batch_owner = Owner(host=Owner.here().host, pid=os.getpid() + 100_000)
        app2.ledger.pid_alive = lambda pid: pid != os.getpid()
        await server._connect_facility(app2, "globus1")
    out = await _block(app2, **ask)
    assert (out.status, out.reason) == ("refused", "envelope_ceiling"), out          # that block may still run
    if kind == "ssh":
        world.sched.set(_running(world), state="TIMEOUT", elapsed=3600)
        asked = await _block(app2, yes=False)
        assert asked.status == "needs_confirmation" and "It may be refused" in asked.notice, asked.notice
    else:
        ran_out = sched_channel._now() + 2 * 3600 + governance.RAN_OUT_GRACE_S + 60
        monkeypatch.setattr(sched_channel, "_now", lambda: ran_out)
    out = await _block(app2, **ask)
    assert out.status == "up", out
    assert [e["state"] for e in _envelopes(app2)] == ["closed", "open"], _envelopes(app2)


# ---- a yes covers the block it was admitted for, and nothing else -------------------------------------------------------

async def _waits(monkeypatch, app, **ask):
    """A yes given now that is admitted, and then waits before it holds the session's lock: (its call, what lets it go
    on)."""
    admitted, go, real = asyncio.Event(), asyncio.Event(), bring_up._ensure_up_steps

    async def steps(*a, **k):
        if k["confirm_spend"] and not admitted.is_set():
            admitted.set()
            await go.wait()
        return await real(*a, **k)

    monkeypatch.setattr(bring_up, "_ensure_up_steps", steps)
    yes = asyncio.create_task(_block(app, **{"wall": None, **ask}))
    await asyncio.wait_for(admitted.wait(), 20)
    return yes, go


@pytest.mark.parametrize("ceiling,status,reason", [("9", "refused", "envelope_ceiling"), (None, "up", None)])
async def test_a_yes_that_names_its_block_is_admitted_again_after_a_siblings_switch(
        ceiling, status, reason, world, monkeypatch):  # noqa: F811
    """`main` is up, so a yes to `main` reserves nothing; a sibling's yes then moves the session to `shared`. The first
    one now asks for a new block: answered as if it had come second, never started on no reservation."""
    app = world.app
    if ceiling is not None:
        monkeypatch.setenv(CEILING, ceiling)
    await _block(app)
    _running(world, ran_s=900)                      # 1.0 billed: with 4.2 for `shared`, no room under 9 for 4.2 again
    yes, go = await _waits(monkeypatch, app)
    assert (await _block(app, partition="shared")).status == "up"
    go.set()
    out = await yes
    assert (out.status, out.reason) == (status, reason), out
    rt, rows = app.shapes["compute"], _rows(app)
    assert [r["partition"] for r in rows] == (["main", "shared"] if ceiling else ["main", "shared", "main"]), rows
    assert rt.spend_confirmed and rt.block.reservation == rows[-1]["id"], rt.block
    assert rt.user_endpoint_config["partition"] == rows[-1]["partition"]


def _terms(st) -> tuple:
    b = st.block
    return b.queue, b.account, b.nodes, b.cores_per_node, b.walltime, b.max_charge


@pytest.mark.parametrize("up", [False, True])
@pytest.mark.parametrize("moved,partition", [({"nodes": 2}, "main"), ({"walltime": "02:00:00"}, "main"),
                                             ({"partition": "shared"}, None)])
async def test_a_yes_never_starts_the_block_a_parallel_question_moved_it_to(
        moved, partition, up, world, monkeypatch):  # noqa: F811
    """The yes names nothing of what the question changed, so its user never saw that block: it is asked about, and
    nothing is started or held for it — whether the yes was for a new block or for the one already up."""
    app = world.app
    if up:
        await _block(app)
    else:
        server._shape_runtime(app, "compute").user_endpoint_config.update(partition="main", walltime="01:00:00")
    yes, go = await _waits(monkeypatch, app, partition=partition)
    asked = await _block(app, yes=False, **{"partition": None, "wall": None, **moved})
    assert asked.status == "needs_confirmation", asked
    go.set()
    out = await yes
    assert out.status == "needs_confirmation" and _terms(out) == _terms(asked), (out, asked)
    rt = app.shapes["compute"]
    assert not rt.spend_confirmed and rt.block.reservation is None and app.block_confirming == set(), rt.block
    assert [r["state"] for r in _rows(app)] == (["cancelled"] if up else ["refused"]), _rows(app)   # (by the question)


async def test_a_yes_is_spent_by_a_stop_that_ended_its_block(world, monkeypatch):  # noqa: F811
    """A call that polls the block carries the yes it was started with. The stop answered `down` while it waited: a new
    block then is a new question."""
    app = world.app
    await _block(app)
    yes, go = await _waits(monkeypatch, app)
    assert (await server._stop_endpoint(app, jobs="cancel")).status == "down"
    go.set()
    out = await yes
    assert out.status == "needs_confirmation" and not app.shapes["compute"].spend_confirmed, out
    assert len(_rows(app)) == 1, _rows(app)
    assert (await _block(app)).status == "up"                                       # the user's yes to that question


async def test_a_yes_is_spent_by_a_stop_made_while_its_terms_are_checked(world, monkeypatch):  # noqa: F811
    """The stop found nothing up and answered `down`, before the yes was admitted: the block may not start after it."""
    app, stopped, real = world.app, [], bring_up._template_refusal

    async def check(*a, **k):
        if not stopped:
            stopped.append(await server._stop_endpoint(app))
        return await real(*a, **k)

    monkeypatch.setattr(bring_up, "_template_refusal", check)
    out = await _block(app)
    assert (stopped[0].status, out.status) == ("down", "needs_confirmation"), out
    assert "a stop or a new connection let go of the block it was for" in out.notice, out.notice
    assert not app.shapes["compute"].spend_confirmed and app.block_confirming == set()


@pytest.mark.parametrize("up", [False, True])
async def test_a_yes_is_spent_by_a_connect_that_binds_its_facility_again(up, monkeypatch):
    """The yes was for a block of the binding that went, new or already up. On the new one it is a new question."""
    app, _runner = await _attached(monkeypatch)
    if up:
        assert (await _block(app, wall=None, partition=None)).status == "up"
    yes, go = await _waits(monkeypatch, app, partition=None)
    await _reconnect(app)
    go.set()
    out = await yes
    assert out.status == "needs_confirmation" and not app.shapes["compute"].spend_confirmed, out
    spend_view.write_clocks(app)
    assert len(_rows(app)) == 1 and app.block_confirming == set(), _rows(app)
    assert (await _block(app, wall=None, partition=None)).status == "up"            # the user's yes to that question


async def test_a_yes_is_spent_by_a_reap_another_call_was_told_of(world, monkeypatch):  # noqa: F811
    """The block idled out: the command sent beside the poll is told so and asks. The poll carries the old block's yes,
    so it asks too (it had started a new block)."""
    app = world.app
    await _block(app)
    yes, go = await _waits(monkeypatch, app)
    await _idled_out(world)
    assert (await server._run_shell(app, "true")).phase == "needs_confirmation"
    go.set()
    out = await yes
    assert out.status == "needs_confirmation" and not app.shapes["compute"].spend_confirmed, out
    assert len(_rows(app)) == 1, _rows(app)
    assert (await _block(app)).status == "up"                                       # the user's yes to that question


async def test_a_spent_yes_leaves_the_block_another_call_started(world, monkeypatch):  # noqa: F811
    """Its own terms are not set either: they would let go of the block that is up."""
    app = world.app
    await _block(app)
    yes, go = await _waits(monkeypatch, app, partition=None, nodes=2)
    assert (await _block(app, partition="shared")).status == "up"
    rt = app.shapes["compute"]
    before = dict(rt.user_endpoint_config)
    go.set()
    out = await yes
    assert (out.status, out.partition) == ("up", "shared") and rt.user_endpoint_config == before, out
    assert rt.spend_confirmed and [r["state"] for r in _rows(app)][-2:] == ["refused", "queued"], _rows(app)


async def test_a_spent_yes_leaves_the_env_another_calls_block_runs_in(world, monkeypatch):  # noqa: F811
    """The env a call names is the whole session's: set by a call that started nothing, it would move the commands of
    the block another call confirmed to it."""
    app = world.app
    await _block(app)
    yes, go = await _waits(monkeypatch, app, partition=None, nodes=2, env={"activate": "export HPCB_TAG=late"})
    up = await _block(app, partition="shared", env={"activate": "export HPCB_TAG=in-use"})
    assert up.status == "up" and app.env_spec.activate == "export HPCB_TAG=in-use", up
    go.set()
    out = await yes
    assert (out.status, out.partition) == ("up", "shared"), out
    assert app.env_spec.activate == "export HPCB_TAG=in-use" and out.env == up.env is not None, out


async def test_a_yes_is_spent_by_a_teardown_under_way(world, monkeypatch):  # noqa: F811
    """A yes to another block is admitted, and waits; a teardown then answers `tearing_down`, runs on and drops the
    block: that yes starts nothing on the endpoint being removed, and gives back what it held."""
    from hpc_bridge import config

    app = world.app
    _removable(app, monkeypatch)
    await _block(app)
    releasing, release = _held_release(monkeypatch, "before")
    monkeypatch.setattr(config, "teardown_wait_s", lambda: 0.2)
    yes, go = await _waits(monkeypatch, app, partition="shared")
    assert (await server._teardown_endpoint(app, jobs="cancel")).status == "tearing_down" and releasing.is_set()
    gate = stopping._teardown_preauth_gate

    async def after_the_block(*a, **k):                              # the block is dropped, the endpoint not yet
        go.set()
        await asyncio.wait({yes}, timeout=20)
        return await gate(*a, **k)

    monkeypatch.setattr(stopping, "_teardown_preauth_gate", after_the_block)
    release.set()
    out = await yes
    assert out.status == "needs_confirmation" and app.block_confirming == set(), out
    await asyncio.wait_for(asyncio.shield(app.teardown_task), 20)
    assert [r["state"] for r in _rows(app)] == ["cancelled", "refused"], _rows(app)


async def _torn_down_beside(world, monkeypatch, at: str):  # noqa: F811
    """The session's block is up and a teardown has answered `tearing_down`: it runs on, held where its release has
    cancelled that block (`release`) or where the endpoint is about to be removed (`login node`): (the block's job, what
    lets it go on)."""
    from hpc_bridge import config

    app, held, go = world.app, asyncio.Event(), asyncio.Event()
    _removable(app, monkeypatch)
    await _block(app)
    first = _running(world, ran_s=360)
    where, name = {"release": (counterpart_driver, "release"),
                   "login node": (stopping, "_teardown_preauth_gate")}[at]
    real = getattr(where, name)

    async def slow(*a, **k):
        out = await real(*a, **k)
        held.set()
        await go.wait()
        return out

    monkeypatch.setattr(where, name, slow)
    monkeypatch.setattr(config, "teardown_wait_s", lambda: 0.2)
    assert (await server._teardown_endpoint(app, jobs="cancel")).status == "tearing_down"
    await asyncio.wait_for(held.wait(), 20)
    monkeypatch.setattr(config, "teardown_wait_s", lambda: 20.0)
    return first, go


@pytest.mark.parametrize("second_call", ["waits beside", "asks after"])
@pytest.mark.parametrize("at", ["release", "login node"])
async def test_a_yes_beside_a_teardown_still_running_starts_nothing(at, second_call, world, monkeypatch):  # noqa: F811
    """A yes given while a teardown runs on is told to wait: a block started then would be on an endpoint being
    removed, and no call could release it once that is gone. So the teardown's `down` is true whichever call reads it,
    and after it the same yes starts the block, which the next stop releases."""
    app = world.app
    first, go = await _torn_down_beside(world, monkeypatch, at)
    second = None
    if second_call == "waits beside":
        second = asyncio.create_task(server._teardown_endpoint(app, jobs="cancel"))
        await asyncio.sleep(0.05)                                    # (it awaits the same teardown now)
    out = await asyncio.wait_for(_block(app, partition="shared"), 20)
    assert (out.status, out.reason, out.block_job_id) == ("busy", "call_in_flight", None), out
    assert app.blocks_open.keys() <= {1} and not app.block_confirming, app.blocks_open
    go.set()
    if second is None:
        await asyncio.wait_for(asyncio.shield(app.teardown_task), 20)
        second = asyncio.create_task(server._teardown_endpoint(app, jobs="cancel"))
    st = await asyncio.wait_for(second, 25)
    assert (st.status, world.sched.job(first)["state"], app.blocks_open) == ("down", "CANCELLED", {}), st
    assert [r for r in _rows(app) if r["partition"] == "shared"] == [], _rows(app)   # (told before it was reserved)
    up = await asyncio.wait_for(_block(app, partition="shared"), 20)
    job = up.block_job_id
    assert up.status == "up" and job not in (None, first), up
    st = await server._stop_endpoint(app, jobs="cancel")
    assert (st.status, st.spend_stopped, world.sched.job(job)["state"]) == ("down", True, "CANCELLED"), st


def _counted(monkeypatch, where, name: str) -> list:
    """The calls of `where.name` from now on."""
    calls, real = [], getattr(where, name)

    async def counts(*a, **k):
        calls.append(k)
        return await real(*a, **k)

    monkeypatch.setattr(where, name, counts)
    return calls


async def test_a_yes_to_the_same_block_beside_a_teardown_starts_nothing(world, monkeypatch):  # noqa: F811
    """The teardown's release has cancelled the block, which this session still holds as confirmed: a yes on its terms
    is told to wait too. The job it would submit is one more, which that release has not seen. It is told before
    anything is reserved or the session's lock is asked for, and the same yes after the teardown starts the block."""
    app = world.app
    first, go = await _torn_down_beside(world, monkeypatch, "release")
    rt = app.shapes["compute"]
    assert rt.spend_confirmed and world.sched.job(first)["state"] == "CANCELLED"
    admitted = _counted(monkeypatch, governance, "block_admission")
    stepped = _counted(monkeypatch, bring_up, "_ensure_up_steps")
    provisioned = _counted(monkeypatch, warmth, "_provision")
    out = await asyncio.wait_for(_block(app), 20)
    assert (out.status, out.reason, out.block_state) == ("busy", "call_in_flight", "warm"), out
    assert admitted == stepped == provisioned == [] and app.blocks_asked == 1, (admitted, stepped, provisioned)
    assert (await asyncio.wait_for(server._ensure_endpoint_up(app, "login"), 20)).status == "up"   # (it bills nothing)
    go.set()
    st = await asyncio.wait_for(server._teardown_endpoint(app, jobs="cancel"), 25)
    assert (st.status, app.blocks_open, len(_rows(app))) == ("down", {}, 1), st
    up = await asyncio.wait_for(_block(app), 20)
    assert (up.status, app.blocks_asked) == ("up", 2) and up.block_job_id not in (None, first), up


@pytest.mark.parametrize("partition", ["main", "shared"])
async def test_a_yes_a_teardown_overtook_starts_nothing(partition, world, monkeypatch):  # noqa: F811
    """The teardown begins once the yes was admitted (to the block that is up, or to another one) and before it holds
    the session's lock: it starts nothing, and gives back what it reserved."""
    app = world.app
    _removable(app, monkeypatch)
    await _block(app)
    yes, go_on = await _waits(monkeypatch, app, partition=partition)
    held, go = _held_release(monkeypatch)
    ends = asyncio.create_task(server._teardown_endpoint(app, jobs="cancel"))
    await asyncio.wait_for(held.wait(), 20)
    provisioned = _counted(monkeypatch, warmth, "_provision")
    go_on.set()
    out = await asyncio.wait_for(yes, 20)
    assert (out.status, out.reason, provisioned) == ("busy", "call_in_flight", []), out
    assert app.blocks_asked == 1 and not app.block_confirming and not app.block_reserved
    assert [r["state"] for r in _rows(app) if r["partition"] == "shared"] == ["refused"] * (partition == "shared")
    go.set()
    st = await asyncio.wait_for(ends, 25)
    assert (st.status, app.blocks_open) == ("down", {}), st


async def test_a_teardown_that_failed_before_it_let_go_leaves_the_block_to_its_yes(world, monkeypatch):  # noqa: F811
    """The teardown ends in an error while it releases: the block is up and confirmed as before. The yes given beside
    it was told to wait, and the same yes now is answered from that block, on its one reservation."""
    app, held, go = world.app, asyncio.Event(), asyncio.Event()
    _removable(app, monkeypatch)
    job = (await _block(app)).block_job_id

    async def fails(*_a, **_k):
        held.set()
        await go.wait()
        raise RuntimeError("the release could not be sent")

    monkeypatch.setattr(counterpart_driver, "release", fails)
    ends = asyncio.create_task(server._teardown_endpoint(app, jobs="cancel"))
    await asyncio.wait_for(held.wait(), 20)
    assert (await asyncio.wait_for(_block(app), 20)).status == "busy"
    go.set()
    st = await asyncio.wait_for(ends, 25)
    assert st.status not in ("down", "tearing_down") and app.shapes["compute"].spend_confirmed, st
    up = await asyncio.wait_for(_block(app), 20)
    assert (up.status, up.block_job_id, len(_rows(app)), app.blocks_asked) == ("up", job, 1, 1), up


async def test_a_teardown_that_failed_leaves_the_next_yes_its_block(world, monkeypatch):  # noqa: F811
    """The login node answers the teardown with an error, so the endpoint stays: a yes given while it ran was told to
    wait, and the same yes after it starts the block there."""
    app = world.app

    async def fails(*_a, **_k):
        raise RuntimeError("the login node did not answer")

    first, go = await _torn_down_beside(world, monkeypatch, "login node")
    monkeypatch.setattr(app.facility, "teardown", fails)
    assert (await asyncio.wait_for(_block(app), 20)).status == "busy"
    go.set()
    st = await asyncio.wait_for(server._teardown_endpoint(app, jobs="cancel"), 25)
    assert st.status not in ("down", "tearing_down") and app.state.endpoint_id == "fake-eid", st
    up = await asyncio.wait_for(_block(app), 20)
    assert up.status == "up" and up.block_job_id not in (None, first), up


async def test_a_teardown_clears_no_block_asked_for_after_its_release_began(world, monkeypatch):  # noqa: F811
    """What a teardown's confirmed release cancelled are the blocks asked for before it began. One recorded later is
    not among them: it stays on the session's list of blocks that may still have a job."""
    from hpc_bridge import cost

    app = world.app
    _first, go = await _torn_down_beside(world, monkeypatch, "release")
    cost.start_clock(server._shape_runtime(app, "compute"), app, None)
    go.set()
    await asyncio.wait_for(asyncio.shield(app.teardown_task), 25)
    assert list(app.blocks_open) == [2], app.blocks_open


async def test_a_poll_that_waited_beside_an_unchanged_block_is_still_a_poll(world, monkeypatch):  # noqa: F811
    app = world.app
    await _block(app)
    yes, go = await _waits(monkeypatch, app)
    assert (await _block(app, yes=False)).status == "up"
    go.set()
    assert (await yes).status == "up" and len(_rows(app)) == 1, _rows(app)


async def test_a_spent_yes_covers_no_block_its_conversation_did_not_see(world, monkeypatch):  # noqa: F811
    """Another conversation's yes, spent while it waited, is not taken for one to the block now up."""
    app = world.app
    a, b = Agent(id="a", root="a"), Agent(id="b", root="b")
    await _block(app, agent=a)
    yes, go = await _waits(monkeypatch, app, agent=b)
    assert (await _block(app, agent=a, nodes=2)).status == "up"
    go.set()
    out = await yes
    assert out.status == "needs_confirmation" and out.block.nodes == 2, out
    assert app.shapes["compute"].confirmed_by == {a.consent}
