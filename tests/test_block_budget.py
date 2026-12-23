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
import re
import threading
import time

import pytest

from hpc_bridge import batch, governance, server, spend_view
from hpc_bridge.agents import Agent
from hpc_bridge.ledger import EnvelopeCeiling, Ledger, Owner
from tests.test_batch_phase2a import _app, _confirmed, _submit, world  # noqa: F401 - the fixture
from tests.test_batch_phase2a import pytestmark as _phase2a_marks
from tests.test_block_identity import _REJECTED
from tests.test_mep_stop_names_block import _age, _attached

pytestmark = _phase2a_marks

CEILING = "HPC_BRIDGE_ENVELOPE_MAX"
# What a session started without HPC_BRIDGE_REACH=1 cannot call, nor should be told to
REACH_ONLY = re.compile(r"submit_job|open_campaign|open_swarm|assign_node|run_batch|cancel\(")


async def _block(app, *, yes: bool = True, partition: str | None = "main", wall: str | None = "01:00:00", **kw):
    """ensure_endpoint_up of a compute block: on `main`, one hour — 4 billing units an hour, 4.2 with the 3 minutes a
    facility may bill past its walltime."""
    if wall is not None:
        server._shape_runtime(app, "compute").user_endpoint_config["walltime"] = wall
    return await server._ensure_endpoint_up(app, "compute", partition=partition, confirm_spend=yes, **kw)


def _rows(app) -> list[dict]:
    return [j for j in batch.ledger_of(app).jobs() if j["source"] == "pool_block"]


def _envelopes(app) -> list[dict]:
    return batch.ledger_of(app).envelopes()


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


async def test_no_ledger_no_budget_and_the_block_still_starts(world, monkeypatch):  # noqa: F811
    """The state dir cannot hold a ledger (a network filesystem) and no ceiling is set: the block's own yes is enough,
    as it always was, and its hours are the in-memory clock's."""
    from hpc_bridge.ledger import NetworkFilesystemError

    def none(*_a, **_k):
        raise NetworkFilesystemError("the state dir is on a network filesystem")

    monkeypatch.setattr(Ledger, "open", none)
    asked = await _block(world.app, yes=False)
    assert asked.status == "needs_confirmation" and asked.envelope is None, asked
    up = await _block(world.app)
    assert up.status == "up" and up.envelope is None and world.app.block_clocks == {}, up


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


async def test_a_ceiling_with_no_ledger_to_hold_it_in_starts_no_block(world, monkeypatch):  # noqa: F811
    from hpc_bridge.ledger import NetworkFilesystemError

    def none(*_a, **_k):
        raise NetworkFilesystemError("the state dir is on a network filesystem")

    monkeypatch.setenv(CEILING, "100")
    monkeypatch.setattr(Ledger, "open", none)
    out = await _block(world.app)
    assert (out.status, out.reason) == ("refused", "envelope_ceiling"), out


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


async def test_a_block_the_scheduler_refuses_takes_back_what_its_yes_added(world):  # noqa: F811
    """Nothing bills, so its hold and what its yes added go — as the real rejection leaves them."""
    app = world.app
    await _confirmed(app, envelope={"cap": 5})
    before = _envelopes(app)[0]["cap"]
    app.test_runner._canary = _REJECTED
    out = await _block(app)
    spend_view.write_clocks(app)
    assert out.status == "down", out
    assert _rows(app)[0]["state"] == "refused" and _envelopes(app)[0]["cap"] == pytest.approx(before)


async def _idled_out(world, *, ran_s: int = 900) -> str:  # noqa: F811
    """The session's block, its job read running, then idle-released after `ran_s` with nobody looking for 3 hours."""
    app = world.app
    uep = f"/home/u/.globus_compute/uep.{app.state.endpoint_id}.0123/submit_scripts"
    job = world.sched.add_job(name="parsl.slurm.1", state="RUNNING", elapsed=ran_s, timelimit_min=60, billing=4,
                              stdout=f"{uep}/parsl.slurm.1.submit.stdout")
    rt, now = app.shapes["compute"], time.monotonic()
    rt.block.job, rt.block.since, rt.block.warm_confirmed_at, rt.warm_since = job, now, now, now
    spend_view.write_clocks(app)
    await governance.tick(app)
    world.sched.set(job, state="COMPLETED", elapsed=ran_s)
    _age(rt, 3 * 3600)
    return job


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


async def test_a_question_that_a_reading_may_settle_does_not_say_refused(world, monkeypatch):  # noqa: F811
    """The question reads no scheduler and the yes does: a block that ended early holds its worst case until then. The
    question had said the yes would be refused, and it was admitted."""
    monkeypatch.setenv(CEILING, "5.5")
    await _block(world.app)
    await _idled_out(world)
    asked = await _block(world.app, yes=False)
    assert asked.status == "needs_confirmation" and "would be refused" not in asked.notice, asked.notice
    assert "may be refused" in asked.notice, asked.notice
    assert (await _block(world.app)).status == "up"


async def test_a_bring_up_that_failed_holds_nothing_once_other_terms_are_chosen(world, monkeypatch):  # noqa: F811
    """Nothing was sent, so the same yes can be tried again, its hold kept — but it is no block for the ceiling to count
    beside the one the user chose in its place."""
    app = world.app
    monkeypatch.setenv(CEILING, "5")

    async def fails(*_a, **_k):
        raise RuntimeError("the login node refused the connection")

    app.state.endpoint_id = None
    with monkeypatch.context() as m:
        m.setattr(app.facility, "bootstrap", fails, raising=False)
        assert (await _block(app)).status == "down"
    assert [r["state"] for r in _rows(app)] == ["reserved"]
    assert (await _block(app, partition="shared")).status == "up"
    assert [r["state"] for r in _rows(app)] == ["refused", "reserved"], _rows(app)


@pytest.mark.parametrize("kind", ["ssh", "mep"])
async def test_two_calls_confirming_one_block_at_once_hold_it_once(kind, world, monkeypatch):  # noqa: F811
    """One block, one hold: the call that lost is told of the other, never that the ceiling refuses its block."""
    app, ask, worst, unit = await _on(kind, world, monkeypatch)
    monkeypatch.setenv(CEILING, f"{worst * 1.1:.2f}" + (f" {unit}" if unit == "node-hours" else ""))
    got = await asyncio.gather(_block(app, **ask), _block(app, **ask))
    assert {g.status for g in got} <= {"up", "busy"} and "up" in {g.status for g in got}, got
    assert [r["state"] != "refused" for r in _rows(app)].count(True) == 1, _rows(app)


# ---- whose budget: never a swarm's, nor another session's ----------------------------------------------------------------

@pytest.mark.parametrize("whose", ["swm-0123456789ab", "another-session"])
async def test_a_blocks_yes_never_touches_an_envelope_that_is_not_the_sessions(world, whose):  # noqa: F811
    """Two-tier consent: a swarm's envelope is the one its user signed in their own terminal, and another session's is
    its own user's. A relayed confirm_spend=True opens this session's own beside it."""
    app = world.app
    led = batch.ledger_of(app)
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


async def test_a_block_is_not_held_up_by_a_campaigns_budget_past_its_deadline(tmp_path, monkeypatch):
    """On a facility endpoint no tick ends an envelope at its deadline: every block's yes was sent to it, turned away
    and asked for again, for ever."""
    from tests.test_campaign_phase3b import _opened, _polaris

    app = await _polaris(tmp_path, monkeypatch)
    _ask, out = await _opened(app)
    led, past = batch.ledger_of(app), time.time() - 60
    led.update_envelope(out.envelope.envelope_id, deadline=past)
    led.update_campaign(out.campaign.campaign_id, deadline=past)
    await server._status(app, out.campaign.campaign_id)
    kw = {"account": "hpcb", "walltime": "00:15:00"}
    asked = await server._ensure_endpoint_up(app, "compute", confirm_spend=False, **kw)
    assert asked.envelope is not None and asked.envelope.state == "proposed", asked.envelope
    up = await server._ensure_endpoint_up(app, "compute", confirm_spend=True, **kw)
    assert up.status in ("up", "provisioning"), up
    assert led.envelope(out.envelope.envelope_id)["state"] in ("draining", "closed")


async def test_a_stop_frees_the_ceiling_of_a_gone_servers_block_nobody_read(world, monkeypatch):  # noqa: F811
    """Its job was never known: once a stop has released every block of the endpoint, it holds nothing. (Its hold had
    stood for a walltime after the stop said "released".) The refusal before it names the stop."""
    from tests.test_batch_phase2a import _new_session

    monkeypatch.setenv(CEILING, "5")
    await _block(world.app)
    app2 = _new_session(world)
    out = await _block(app2)
    assert (out.status, out.reason) == ("refused", "envelope_ceiling") and "stop_endpoint" in out.notice, out
    assert (await server._stop_endpoint(app2, jobs="cancel")).status == "down"
    assert (await _block(app2)).status == "up", _rows(app2)


async def test_a_gone_servers_block_budget_frees_the_ceiling(world, monkeypatch):  # noqa: F811
    """A server that ended with its budget open leaves nobody to close it: the next one drains it, and once its block
    has certainly ended, what it held no longer counts against the ceiling."""
    from hpc_bridge import sched_channel
    from tests.test_batch_phase2a import _new_session

    monkeypatch.setenv(CEILING, "5")
    await _block(world.app)
    app2 = _new_session(world)
    out = await _block(app2)
    assert (out.status, out.reason) == ("refused", "envelope_ceiling"), out          # that block may still run
    real = sched_channel._now()
    monkeypatch.setattr(sched_channel, "_now", lambda: real + 3600 + governance.RAN_OUT_GRACE_S + 60)
    out = await _block(app2)
    assert out.status == "up", out
    assert [e["state"] for e in _envelopes(app2)] == ["closed", "open"], _envelopes(app2)
