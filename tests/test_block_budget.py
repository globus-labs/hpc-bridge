"""A compute block's yes is the session's budget (the one spend system, step 4: vault `Planned/One spend system.md` §6).

The user's decisions of 2026-12-22, one section each:

- D1: a block confirmed with no envelope of the session's open here opens one, at that block's worst case — on an SSH
  endpoint and on a facility endpoint alike, with HPC_BRIDGE_REACH on or off. The yes stays the block's own.
- D2: a block that does not fit raises the cap by its worst case, checked against HPC_BRIDGE_ENVELOPE_MAX in the
  ledger's own transaction, and the question says which before the yes. A campaign's yes raises nothing; a relayed yes
  never reaches a swarm's envelope, which its user signed.
"""
from __future__ import annotations

import re
import threading

import pytest

from hpc_bridge import batch, governance, server
from hpc_bridge.ledger import EnvelopeCeiling, Ledger, Owner
from tests.test_batch_phase2a import _app, _confirmed, _submit, world  # noqa: F401 - the fixture
from tests.test_batch_phase2a import pytestmark as _phase2a_marks
from tests.test_mep_stop_names_block import _attached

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


async def test_a_block_that_never_started_takes_back_what_its_yes_added(world, monkeypatch):  # noqa: F811
    """The scheduler refuses the block: nothing bills, so its hold and what its yes added go."""
    from hpc_bridge import cost, spend_view

    app = world.app
    await _confirmed(app, envelope={"cap": 5})
    before = _envelopes(app)[0]["cap"]
    await _block(app)
    [row] = _rows(app)
    assert _envelopes(app)[0]["cap"] == pytest.approx(before + 4.2)
    clock = app.block_clocks[row["id"]]
    clock.seen, clock.hours = False, 0.0
    rt = app.shapes["compute"]
    rt.warm_since = None
    cost.end_block(rt, app, "refused")
    spend_view.write_clocks(app)
    assert _rows(app)[0]["state"] == "refused" and _envelopes(app)[0]["cap"] == pytest.approx(before)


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
