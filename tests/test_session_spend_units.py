"""`session_spend` in node-hours by default, and the session's spend kept across a re-bind (the user's decision #8 of
2026-12-06: the modelling review's M2 D1 and D2). Test-first: every behaviour test here ran red on main at edeab7a.

- D1: with no HPC_BRIDGE_CHARGE_FACTOR (every registry facility) the figure was null ("not known") once a billed block
  had run, so the whole spend clock told the agent one bit. It is now the session's node-hours, and every answer names
  its unit beside it (`session_spend_unit`: "node-hours", or "billing units" where a set factor prices them — the same
  two words the envelope code keeps apart, never mixed nor converted).
- "A 0 read as free" cannot come back: a billed block's figure is above 0 from its first instant (once one's clock has
  started, the session's figure is at least one second of one node), the free login shape's is 0.
- D2: a re-bind (a connect, a teardown, a facility detach) started the figure again at 0, though the field says "this
  session's". The binding's blocks now stay in the session's total, so a teardown or a detach no longer needs a figure
  of its own read before the reset: the one boundary fill says it.
"""
from __future__ import annotations

import asyncio
import importlib
import json
import pathlib
import re
import time

import pytest

from hpc_bridge import connect, cost, scheduler_ops, server, warmth
from hpc_bridge.context import AppCtx, ShapeRuntime
from hpc_bridge.models import BatchStatus, EndpointStatus, ShellOutcome
from hpc_bridge.profile import Profile
from tests.fakes import FakeFacility
from tests.test_batch_phase2a import world  # noqa: F401  (a fixture: the envelope ceiling's world)
from tests.test_mep_stop_names_block import _age, _reconnect, _warm
from tests.test_server import _Ctx, _FakeRunner, _Res
from tests.test_session_spend import _EARLY, _app, _filled_read, _read_at_the_boundary, _same


def _billed(monkeypatch, app: AppCtx, *, nodes: int = 4, hours: float = 1.0) -> tuple[ShapeRuntime, dict]:
    """A billable block of `nodes` nodes whose spend clock has run `hours`, on a clock the test moves by hand."""
    clock = {"t": 1000.0}
    monkeypatch.setattr(cost.time, "monotonic", lambda: clock["t"])
    rt = ShapeRuntime(user_endpoint_config={"nodes_per_block": nodes, "provider_type": "SlurmProvider"})
    app.shapes["compute"] = rt
    cost._settle_billing(rt, app, "warm")
    clock["t"] += hours * 3600
    return rt, clock


def _filled(app: AppCtx) -> dict:
    """What the agent reads: an answer filled at the boundary, as JSON."""
    return json.loads(cost.with_session_spend(app, ShellOutcome(phase="complete", block_state="warm")).model_dump_json())


# ---- D1: node-hours by default, the unit named beside the figure ---------------------------------------------------

def test_a_billed_block_with_no_charge_factor_reads_its_node_hours(monkeypatch):
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=None)
    _billed(monkeypatch, app)                                    # 4 nodes, 1 h
    said = _filled(app)
    assert said["session_spend"] == pytest.approx(4.0)           # it said null
    assert said["session_spend_unit"] == "node-hours"


def test_it_stays_node_hours_after_the_block_is_released(monkeypatch):
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=None)
    rt, _clock = _billed(monkeypatch, app)
    cost._settle_billing(rt, app, "cold")                        # banked: the clock stops, the hours stay held
    assert rt.warm_since is None and cost._total_session_spend(app) == pytest.approx(4.0)


def test_a_set_charge_factor_keeps_its_meaning_in_billing_units(monkeypatch):
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=2.0)
    _billed(monkeypatch, app)
    said = _filled(app)
    assert said["session_spend"] == pytest.approx(8.0)           # 4 nodes × 1 h × 2.0, as before
    assert said["session_spend_unit"] == "billing units"         # never called node-hours, nor converted back


def test_a_charge_factor_never_prices_a_second_facilitys_node_hours(monkeypatch):
    """Review round 1 (M1): with a factor set, 1 node-hour on one facility and 1 on another read 2.0 "billing units" —
    one allocation's price for both, though a node-hour of one machine is not priced as one of another's. The factor
    prices the one facility the session has billed on; once a second one's blocks have billed, it is node-hours."""
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=2.0)
    app.machine = "anvil"
    _billed(monkeypatch, app, nodes=1)                           # 1 node-hour on anvil
    said = _filled(app)
    assert said["session_spend"] == pytest.approx(2.0) and said["session_spend_unit"] == "billing units"
    warmth._drop_all_shapes(app, bank=True)                      # connect_facility("polaris") re-binds
    app.machine = "polaris"
    said = _filled(app)                                          # a bind alone bills nothing: still the one facility
    assert said["session_spend"] == pytest.approx(2.0) and said["session_spend_unit"] == "billing units"
    _billed(monkeypatch, app, nodes=1)                           # 1 node-hour on polaris
    said = _filled(app)
    assert said["session_spend_unit"] == "node-hours"            # it said 4.0 "billing units"
    assert said["session_spend"] == pytest.approx(2.0)


async def test_a_re_bind_to_another_facility_says_the_factor_prices_one():
    from tests.fakes import fake_entry
    from tests.test_spend_gate_holes import _warm as _ssh_warm

    app = await _ssh_warm()                                      # billed on the startup facility
    app.charge_factor = 2.0
    async with app.lock:
        rebound = await connect._rebind(app, "polaris", fake_entry(id="polaris", facility_key="alcf"), FakeFacility())
    note = rebound.prior_note(same=False)
    assert "HPC_BRIDGE_CHARGE_FACTOR" in note and "node-hours" in note, note
    assert rebound.unit == "billing units"                       # nothing has billed here yet


async def _pinned_warm(monkeypatch, spelling: str) -> AppCtx:
    """`test_spend_gate_holes._warm` on a server pinned at startup (HPC_BRIDGE_MACHINE=`spelling`) to the catalog
    machine `anvil`, recorded as lifespan records it (`AppCtx.pinned_machine`). The facility's own name is another: a
    facility endpoint's entry can name its endpoint (`compute.endpoint_name`)."""
    from tests.test_spend_gate_holes import _ok

    monkeypatch.setenv("HPC_BRIDGE_MACHINE", spelling)
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.pinned_machine = "anvil"
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, "ok", ""),
                                                                                  canary_result=_ok("112"))
    assert (await server._ensure_endpoint_up(app, partition="debug", account="hpcb", confirm_spend=True)).status == "up"
    assert (await server._run_shell(app, "true")).phase == "complete"
    return app


@pytest.mark.parametrize("spelling", ["anvil", "access:anvil"])
async def test_a_startup_pin_and_a_connect_to_the_same_machine_are_one_facility(monkeypatch, spelling):
    """Review round 2 (N3): a startup pin (HPC_BRIDGE_MACHINE) leaves `app.machine` unset — only connect_facility sets
    it — so the pinned block billed under the facility's own name, and a connect to the same machine then keyed it
    `anvil`: two facilities for one. The factor was dropped and the note said another facility had billed. Round 2
    keyed the pin by its spelling, so `access:anvil` (its subject) split again (review round 3, N6); it is keyed by the
    catalog id it resolved to."""
    from tests.fakes import fake_entry

    app = await _pinned_warm(monkeypatch, spelling)              # billed on the pinned facility
    app.charge_factor = 2.0
    assert app.machine is None
    async with app.lock:
        rebound = await connect._rebind(app, "anvil", fake_entry(id="anvil", facility_key="access"), FakeFacility())
    note = rebound.prior_note(same=True)
    assert not rebound.factor_ends and "another" not in note, note
    assert rebound.unit == "billing units" and cost.spend_unit(app) == "billing units"
    assert app.billed_on == {"anvil"}


@pytest.mark.parametrize("spelling", ["sdsc:expanse", "comet-next"])
async def test_a_startup_pin_by_any_spelling_keys_its_facility_by_its_catalog_id(monkeypatch, spelling):
    """Review round 3 (N6): the pin's subject, or an alias, is the machine its catalog id names. Keyed by its spelling,
    two servers on one state dir pinned to one machine were two facilities: the envelope ceiling split. And it moved
    the key of an SSH pin, whose facility's name already is that id, which stranded the envelopes recorded under it."""
    from hpc_bridge import binding, context
    from tests.fakes import FakeCatalog
    from tests.test_spend_terms import _ssh_entry

    entry = _ssh_entry()                                         # expanse, of sdsc
    monkeypatch.setenv("HPC_BRIDGE_MACHINE", spelling)
    monkeypatch.setenv("HPC_BRIDGE_ACCOUNT", "abc123")
    monkeypatch.setenv("HPC_BRIDGE_SSH_USER", "u")
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([entry], aliases={"expanse": ["comet-next"]}))
    async with server.lifespan(server.mcp) as app:
        assert app.machine is None and app.facility.name == "expanse"   # the key an SSH pin had before round 2
        assert context.facility_key(app) == "expanse"


async def test_a_startup_pin_of_a_facility_endpoint_is_keyed_by_its_catalog_id_not_its_endpoint_name(monkeypatch):
    """N3's own case (review round 3's reading): a facility endpoint's entry can name its endpoint
    (`compute.endpoint_name`), and that is its facility's name; a connect to it keys it by its catalog id."""
    from hpc_bridge import binding, context
    from tests.fakes import FakeCatalog, fake_mep_entry

    entry = fake_mep_entry(id="globus1", facility_key="globus")
    entry = entry.model_copy(update={"compute": entry.compute.model_copy(update={"endpoint_name": "glabs-gc"})})
    monkeypatch.setenv("HPC_BRIDGE_MACHINE", "globus:globus1")
    monkeypatch.delenv("HPC_BRIDGE_ENDPOINT_ID", raising=False)
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([entry]))
    async with server.lifespan(server.mcp) as app:
        assert app.machine is None and app.facility.name == "glabs-gc"
        assert context.facility_key(app) == "globus1"


@pytest.mark.slow
async def test_the_envelope_ceiling_holds_across_two_spellings_of_one_pin(world, monkeypatch):  # noqa: F811
    """Review round 3 (N6): HPC_BRIDGE_ENVELOPE_MAX caps the caps of every open envelope per facility. A server pinned by
    the machine's id holds one of 6 under a ceiling of 10; one pinned by its subject asked for 8 and got it (14 open),
    and could not see the first one's envelope at all."""
    from hpc_bridge import context, jobs
    from tests.test_batch_phase2a import _confirmed, _new_session, _submit

    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "10")
    monkeypatch.setenv("HPC_BRIDGE_MACHINE", "anvil")
    first = world.app
    first.machine, first.facility.name, first.pinned_machine = None, "anvil", "anvil"   # an SSH pin, as lifespan sets
    await _confirmed(first, command="sleep 60", account="hpcb", envelope={"cap": 6})
    monkeypatch.setenv("HPC_BRIDGE_MACHINE", "access:anvil")    # a second server on the same state dir
    second = _new_session(world, owner_gone=False)
    second.machine, second.facility.name, second.pinned_machine = None, "anvil", "anvil"
    out = await _submit(second, command="sleep 61", account="hpcb", envelope={"cap": 8}, confirm_spend=True)
    assert out.phase not in ("queued", "running"), out
    assert sum(float(e["cap"]) for e in jobs._ledger(second).envelopes(states=("open",))) <= 10
    assert context.facility_key(second) == context.facility_key(first) == "anvil"


def _globus1_pin(monkeypatch):
    """HPC_BRIDGE_MACHINE pins globus1 by its subject: a facility endpoint whose entry names its endpoint glabs-gc."""
    from hpc_bridge import binding
    from tests.fakes import FakeCatalog, fake_mep_entry

    entry = fake_mep_entry(id="globus1", facility_key="globus")
    entry = entry.model_copy(update={"compute": entry.compute.model_copy(update={"endpoint_name": "glabs-gc"})})
    monkeypatch.setenv("HPC_BRIDGE_MACHINE", "globus:globus1")
    monkeypatch.delenv("HPC_BRIDGE_ENDPOINT_ID", raising=False)
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([entry]))


async def test_a_pin_rewrites_nothing_another_server_recorded(monkeypatch):
    """Review round 5 (F2): round 4 moved what the state dir held under a pin's older spelling (the facility endpoint's
    name, which 0.1.29 keyed it by) to the catalog id as the pin bound. A server still running that version, on the
    same state dir, then found its own envelope no more, and its ceiling summed past HPC_BRIDGE_ENVELOPE_MAX. Nothing is
    rewritten: new records are keyed by the catalog id, and read by it alone (the user's word: older records under
    another spelling are not this version's concern)."""
    from hpc_bridge import context, jobs, ledger

    led = ledger.Ledger.open()
    led.add_envelope("env-old", facility="glabs-gc", account="hpcb", unit="node-hours", cap=6.0,
                     deadline=time.time() + 3600, approved_by="user", owner=ledger.Owner.here())
    led.add_hand("tok-old", envelope_id="env-old", facility="glabs-gc", session="s", mark_path="/m")
    led.close()
    _globus1_pin(monkeypatch)
    async with server.lifespan(server.mcp) as app:
        led = jobs._ledger(app)
        assert context.facility_key(app) == "globus1"
        assert [e["id"] for e in led.envelopes(facility="glabs-gc")] == ["env-old"]        # still the older server's
        assert [h["token"] for h in led.hands(facility="glabs-gc")] == ["tok-old"]
        assert not led.envelopes(facility="globus1")


async def test_a_pinned_server_whose_ledger_is_locked_still_boots(monkeypatch):
    """Review round 5 (F3): the rewrite opened the ledger at boot, outside any try: a ledger locked by another server
    (sqlite's `database is locked`) crashed the startup, and an agent sees no tools at all. Booting opens no ledger."""
    import sqlite3

    from hpc_bridge import batch, context, ledger

    ledger.Ledger.open().close()                                   # a ledger exists in the state dir

    def locked(_app):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(batch, "ledger_of", locked)
    _globus1_pin(monkeypatch)
    async with server.lifespan(server.mcp) as app:
        assert context.facility_key(app) == "globus1"


@pytest.mark.parametrize("spelling", ["access:anvil", "purdue-anvil"])
async def test_a_connect_by_any_spelling_is_keyed_by_its_catalog_id(spelling, monkeypatch):
    """Review round 4 (N6's root, for a connect): connect_facility keyed the binding by the name as typed, so a connect
    by its subject or an alias split HPC_BRIDGE_ENVELOPE_MAX from one by its id. Keyed by the entry it resolved to.
    Review round 5 (F2, F3): round 4 also moved what the state dir held under the typed spelling to that key, in the
    middle of the binding — a locked ledger there raised and left the facility half bound, and the move stranded
    another live server's records. A connect rewrites nothing, and opens no ledger."""
    import sqlite3

    from hpc_bridge import batch, context, ledger
    from tests.fakes import fake_entry

    app = AppCtx(facility=FakeFacility(), profile=Profile())
    led = ledger.Ledger.open()
    led.add_envelope("env-typed", facility=spelling, account="hpcb", unit="node-hours", cap=6.0,
                     deadline=time.time() + 3600, approved_by="user", owner=ledger.Owner.here())

    def locked(_app):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(batch, "ledger_of", locked)
    async with app.lock:
        await connect._rebind(app, spelling, fake_entry(id="anvil", facility_key="access"), FakeFacility())
    assert context.facility_key(app) == "anvil" and app.terms_origin is not None   # bound whole
    assert [e["id"] for e in led.envelopes(facility=spelling)] == ["env-typed"]       # left where it was
    led.close()


def test_a_charge_factor_of_0_is_the_users_word_that_it_is_free(monkeypatch):
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=0.0)
    _billed(monkeypatch, app)
    said = _filled(app)
    assert said["session_spend"] == 0.0 and said["session_spend_unit"] == "billing units"


def test_the_free_login_shape_reads_0_node_hours(monkeypatch):
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=None)
    login = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"})
    app.shapes["login"] = login
    cost._settle_billing(login, app, "warm")                     # the free login shape never starts the clock
    said = _filled(app)
    assert said["session_spend"] == 0.0 and said["session_spend_unit"] == "node-hours"


@pytest.mark.parametrize("factor", [None, 1.0])
def test_a_billed_block_never_reads_0_not_even_at_its_first_instant(monkeypatch, factor):
    """A 0 read as free (code review 2026-12, #1). A clock read in the same tick it started (a coarse clock, or a
    stop at once) said 0: once a billed block's clock has started, the session's figure is at least one second of one
    node — a block a worker answered on has run at least that long."""
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=factor)
    rt, _clock = _billed(monkeypatch, app, nodes=2, hours=0.0)   # warm, and read in the same instant
    running = cost._total_session_spend(app)
    assert running is not None and running >= 1 / 3600 - 1e-12  # it said 0.0 (factor 1) or null
    cost._bank_warm_interval(rt, app)                            # banked in that same instant
    assert cost._total_session_spend(app) >= 1 / 3600 - 1e-12
    warmth._drop_all_shapes(app, bank=True)                      # …and after the binding has gone
    assert cost._total_session_spend(app) >= 1 / 3600 - 1e-12


def test_the_figure_in_words_names_its_unit_and_is_never_rounded_to_0():
    assert cost.spend_words(1.234, "node-hours") == "≈ 1.24 node-hours"     # rounded up, never below
    assert cost.spend_words(2.0, "billing units") == "≈ 2.00 billing units"
    assert cost.spend_words(1 / 3600, "node-hours") == "≈ 0.0003 node-hours"   # never "0.00"
    assert cost.spend_words(0.0, "node-hours") == "0 node-hours"


@pytest.mark.slow
async def test_every_early_answer_names_the_unit_beside_the_figure(monkeypatch, tmp_path):
    """Every answer that returns before (or instead of) any work says the session's figure with its unit."""
    wrong = []
    for factor, billed in ((None, 1.0), (1.0, 1.0), (None, 0.0)):
        for i, path in enumerate(_EARLY):
            with monkeypatch.context() as mp:
                mp.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path / f"state-{factor}-{billed}-{i}"))
                app = _app(_FakeRunner("fake-eid", _Res(0, "ok", "")), factor=factor, billed=billed)
                reads = _read_at_the_boundary(mp)
                out = await path(app, mp)
                real, unit = cost._total_session_spend(app), cost.spend_unit(app)
            said = json.loads(out.model_dump_json())
            if (not _same(said.get("session_spend"), real, _filled_read(reads, out))
                    or said.get("session_spend_unit") != unit):
                wrong.append(f"{path.__name__} (factor {factor}, billed {billed}): said "
                             f"{said.get('session_spend')} {said.get('session_spend_unit')}, the session's is {real} "
                             f"{unit}")
            if billed and not said.get("session_spend"):
                wrong.append(f"{path.__name__} (factor {factor}): a billed session read {said.get('session_spend')}")
    assert not wrong, "\n".join(wrong)


async def test_the_unit_reaches_the_agent_through_fastmcps_own_tool_run():
    app = _app(_FakeRunner("fake-eid", _Res(0, "ok", ""), pending=True), factor=None)
    ctx = _Ctx(app)
    tm = server.mcp._tool_manager
    assert (await tm.get_tool("ensure_endpoint_up").run({"confirm_spend": True}, context=ctx)).status == "up"
    app.shapes["compute"].warm_since -= 3600
    before = cost._total_session_spend(app)
    st = await tm.get_tool("status").run({}, context=ctx, convert_result=True)
    after = cost._total_session_spend(app)
    # the session's total as the call read it: its clock runs (an equality with a read after the call failed when a
    # loaded machine took more than the few ms pytest.approx allows), so it lies between a read before and one after
    assert before <= st[1]["session_spend"] <= after and st[1]["session_spend"] >= 1.0, (before, st[1], after)
    assert st[1]["session_spend_unit"] == "node-hours"


def test_the_fields_say_the_unit_and_that_null_is_never_free():
    for model in (ShellOutcome, EndpointStatus, BatchStatus):
        figure = model.model_fields["session_spend"].description or ""
        unit = model.model_fields["session_spend_unit"].description or ""
        assert "session_spend_unit" in figure and "node-hours" in figure and "NOT free" in figure, model.__name__
        assert "every facility" in figure, model.__name__        # it survives a re-bind
        assert "node-hours" in unit and "billing units" in unit and "HPC_BRIDGE_CHARGE_FACTOR" in unit, model.__name__
        assert model(**_required(model)).session_spend_unit is None   # a missed fill: no unit claimed


def test_the_figure_never_says_a_0_means_nothing_billed():
    """Review round 1 (Z1): the clock starts at a block's first proof (a worker answering), so a pilot of ours already
    RUNNING, its worker still starting, reads 0 — while the field said "0 = nothing billed ran" and "an upper bound"."""
    for model in (ShellOutcome, EndpointStatus, BatchStatus):
        figure = model.model_fields["session_spend"].description or ""
        assert "upper bound" not in figure, model.__name__
        assert "0 = no block of ours has been seen up yet" in figure and "may already bill" in figure, model.__name__
        unit = model.model_fields["session_spend_unit"].description or ""
        assert "one facility" in unit, model.__name__            # the factor prices one facility's node-hours


def test_every_cost_and_warmth_name_the_source_cites_exists():
    # review round 1 (7): a comment named cost._MIN_INTERVAL_S, which is cost._MIN_BILLED_S
    src = pathlib.Path(cost.__file__).parent
    stale = sorted({f"{p.name}: {m.group(0)}" for p in src.rglob("*.py")
                    for m in re.finditer(r"\b(cost|warmth)\.(_?[A-Za-z][A-Za-z0-9_]*)", p.read_text())
                    if not hasattr(importlib.import_module(f"hpc_bridge.{m.group(1)}"), m.group(2))})
    assert not stale, stale


def _required(model) -> dict:
    return {ShellOutcome: {"phase": "complete", "block_state": "warm"},
            EndpointStatus: {"status": "up", "block_state": "warm"}, BatchStatus: {"phase": "refused"}}[model]


async def test_a_warm_billed_block_says_its_figure_is_node_hours_not_the_allocations_units(monkeypatch):
    from tests.test_mep_server import _app as _mep_app
    from tests.test_mep_server import _connect, _ensure_endpoint_up

    app = _mep_app()
    await _connect(app, monkeypatch)
    res = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    assert res.status == "up" and res.session_spend is not None and res.session_spend > 0, res
    assert res.session_spend_unit == "node-hours"
    assert "session_spend counts node-hours" in (res.notice or "") and "null" not in (res.notice or ""), res.notice
    assert "upper bound" not in (res.notice or ""), res.notice   # counted from its first proof, not from its start


# ---- D2: the session's spend survives a re-bind ---------------------------------------------------------------------

def test_dropping_every_shape_keeps_the_bindings_blocks_in_the_sessions_total(monkeypatch):
    """What every re-bind runs (a connect, a teardown, a facility detach): the binding's blocks stay in the total."""
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=None)
    app.released_spend = 0.5                                     # a block this binding released earlier
    _billed(monkeypatch, app)                                    # 4 node-hours, still running
    warmth._drop_all_shapes(app, bank=True)
    assert not app.shapes
    assert cost._total_session_spend(app) == pytest.approx(4.5)  # it said 0.0: "a new binding starts from zero"


# (with a charge factor too: on main the figure was a number there, and the re-bind reset it to 0)
_FACTORS = pytest.mark.parametrize("factor, unit", [(None, "node-hours"), (1.0, "billing units")])


@_FACTORS
async def test_a_reconnect_keeps_the_earlier_bindings_hours_in_every_later_answer(monkeypatch, factor, unit):
    app, _runner = await _warm(monkeypatch, "100")
    app.charge_factor = factor
    _age(app.shapes["compute"], 300)                             # 300 s billed, inside its 600 s idle window
    res = await _reconnect(app)                                  # a re-bind to the same facility endpoint
    banked = cost._total_session_spend(app)                      # the block left, banked to its latest end
    assert banked is not None and banked >= 300 / 3600, banked   # it said 0.0
    up = await server._ensure_endpoint_up(app, shape="compute")  # the new binding's first answer
    assert up.session_spend is not None and up.session_spend >= banked - 1e-6, up.session_spend
    assert "session spend so far ≈ " in (res.notice or "") and f" {unit}" in (res.notice or ""), res.notice
    assert up.session_spend_unit == unit


async def test_an_ssh_re_bind_banks_the_block_it_leaves_to_its_release_bound():
    """Review round 1 (M2): an SSH re-bind cancels nothing, so the block it leaves idles on until its idle window is out
    — it was banked to the re-bind's instant, and every later answer carried that figure as the session's."""
    from tests.fakes import fake_entry
    from tests.test_spend_gate_holes import _warm as _ssh_warm

    app = await _ssh_warm()
    rt = app.shapes["compute"]
    _age(rt, 300)                                                # 300 s billed, inside its 600 s idle window
    started, bound = rt.warm_since, warmth._release_bound(app, "compute", rt)
    assert started is not None and bound is not None and bound > time.monotonic()
    async with app.lock:
        await connect._rebind(app, "polaris", fake_entry(id="polaris", facility_key="alcf"), FakeFacility())
    banked = cost._total_session_spend(app) * 3600 / warmth._block_nodes(rt, app)
    assert banked >= bound - started - 1, banked                 # it said ≈ 300 s


@pytest.mark.parametrize("confirmed", [False, True], ids=["unconfirmed", "confirmed"])
async def test_an_ssh_stop_whose_release_is_not_confirmed_banks_the_block_to_its_release_bound(monkeypatch, confirmed):
    """Review round 6: an SSH stop whose release is not confirmed (`draining`: a cold channel, a refused cancel, out of
    time) may leave the block idling on to its idle bound — it was banked to the stop's instant, so every later answer
    carried less than the block can bill. Banked to its latest end, as a re-bind banks the block it leaves; a confirmed
    release still banks to the stop."""
    from tests.test_spend_gate_holes import _warm as _ssh_warm

    async def release(_app, _eid, *_rest, **_kw):
        return (True, "released 1 block") if confirmed else (False, "login channel cold")

    monkeypatch.setattr(scheduler_ops, "_release_blocks_over_login", release)
    app = await _ssh_warm()
    rt = app.shapes["compute"]
    _age(rt, 300)                                                # 300 s billed, inside its 600 s idle window
    started, bound = rt.warm_since, warmth._release_bound(app, "compute", rt)
    assert started is not None and bound is not None and bound > time.monotonic()
    st = await server._stop_endpoint(app)
    assert (st.status == "draining") is not confirmed, st.notice
    banked = cost._total_session_spend(app) * 3600 / warmth._block_nodes(rt, app)
    if confirmed:
        assert banked == pytest.approx(time.monotonic() - started, abs=2), banked   # the block is gone: to the stop
    else:
        assert banked >= bound - started - 1, banked             # it said ≈ 300 s
    before = cost._total_session_spend(app)
    said = (await server._status(app)).session_spend
    assert before <= said <= cost._total_session_spend(app), (before, said)   # read during the call (a running clock)


# ---- review round 6 (written failing first on 4666bee) ---------------------------------------------------------------

@pytest.mark.parametrize("walltime", [None, "00:10:00"], ids=["idle_bound", "walltime_cap"])
async def test_a_block_a_late_check_answer_shows_up_during_a_stop_is_banked_from_that_answer(monkeypatch, walltime):
    """N2 (R6D): a check that answered after its caller stopped waiting (`canary_answer`) during a stop's release shows a
    block up then (`came_up`). It was banked from the old block's last activity, and capped at the old block's
    walltime: counted short by up to the gap to that answer. Its answer is proof of life: the bound runs from it, and
    another job's walltime from it too."""
    from hpc_bridge.runner import CanaryResult
    from tests.test_spend_gate_holes import _warm as _ssh_warm

    app = await _ssh_warm()
    rt = app.shapes["compute"]
    if walltime is not None:
        rt.user_endpoint_config["walltime"] = walltime
    _age(rt, 300)                                                # 300 s billed, 300 s of a 600 s walltime left
    started, idle = rt.warm_since, warmth._idle_window(app)
    seen = {}

    async def release(_app, _eid, *_rest, **_kw):
        seen["at"] = at = time.monotonic() + 0.05
        rt.runner.canary_answer = lambda: CanaryResult(ok=True, worker_job="113", worker_host="b9", answered_at=at)
        await asyncio.sleep(0.1)
        return True, "released 1 block"

    monkeypatch.setattr(scheduler_ops, "_release_blocks_over_login", release)
    st = await server._stop_endpoint(app)
    assert st.status == "draining" and "came up" in (st.notice or ""), st.notice
    wall = warmth._parse_hhmmss(rt.user_endpoint_config.get("walltime"))
    assert idle and started is not None
    bound = seen["at"] + idle + warmth._RELEASE_BOUND_S
    need = (min(bound, seen["at"] + wall) if wall else bound) - started
    banked = cost._total_session_spend(app) * 3600 / warmth._block_nodes(rt, app)
    assert banked >= need - 1, (banked, need)


@pytest.mark.parametrize("confirmed", [False, True], ids=["unconfirmed", "confirmed"])
async def test_a_teardown_whose_release_is_not_confirmed_banks_the_block_to_its_release_bound(monkeypatch, confirmed):
    """Round 6: a teardown's release that is not confirmed may leave the block to its idle-release or its walltime (its
    own words say so), and it was banked to the teardown's instant. Banked to its latest end, as the stop's is; a
    confirmed release still banks to the teardown."""
    from tests.test_spend_gate_holes import _warm as _ssh_warm

    async def release(_app, _eid, *_rest, **_kw):
        return (True, "released 1 block") if confirmed else (False, "login channel cold")

    monkeypatch.setattr(scheduler_ops, "_release_blocks_over_login", release)
    app = await _ssh_warm()
    rt = app.shapes["compute"]
    _age(rt, 300)
    started, bound = rt.warm_since, warmth._release_bound(app, "compute", rt)
    assert started is not None and bound is not None and bound > time.monotonic()
    st = await server._teardown_endpoint(app)
    assert st.status == "down", st.notice
    banked = cost._total_session_spend(app) * 3600 / warmth._block_nodes(rt, app)
    if confirmed:
        assert banked == pytest.approx(time.monotonic() - started, abs=2), banked
    else:
        assert banked >= bound - started - 1, banked             # it said ≈ 300 s


@pytest.mark.parametrize("spelling", ["access:anvil"])
async def test_a_cold_stop_reaches_this_versions_records_by_the_catalog_id(monkeypatch, spelling):
    """N3 (R6F, R6F2): the block record named the pin's spelling (`app.machine or pin`) and the cold stop's context was
    keyed by it, while envelopes, hand submits and jobs are keyed by the catalog id: that stop missed the session's
    open hand submits, told the agent to connect to the facility it was reaching, and jobs="cancel" cancelled none."""
    from hpc_bridge import binding, context, earlier, jobs
    from hpc_bridge.ledger import Owner
    from tests.fakes import fake_entry

    monkeypatch.setitem(binding._PINNED_ENTRY, spelling, fake_entry(id="anvil", facility_key="access"))
    app = await _pinned_warm(monkeypatch, spelling)
    eid = app.state.endpoint_id
    assert eid is not None
    led = earlier._ledger(app)
    recs = led.open_blocks(eid)
    assert recs and {r.get("facility") for r in recs} == {"anvil"}, [r.get("facility") for r in recs]
    monkeypatch.setattr(binding, "_facility_from_entry", lambda entry, *, account: app.facility)
    t = await earlier._target(app, earlier._Target(eid=eid, recs=recs), {(eid, r["request"]): "earlier" for r in recs},
                              None)
    try:
        assert t.scratch is not None and context.facility_key(t.scratch) == context.facility_key(app) == "anvil"
        env = led.add_envelope("env-n3", facility=context.facility_key(app), account="hpcb", unit="node-hours",
                               cap=10.0, deadline=time.time() + 3600, approved_by="user", owner=Owner.here())
        led.reserve_job(env, "job-n3", session=app.session_token, worst_case=1.0, native_id="777", state="running",
                        ignore_owner=True)
        words = jobs._jobs_words(t.scratch, [led.job("job-n3")])
        assert "777" in words and "connect_facility to it" not in words, words
    finally:
        if t.scratch is not None:
            await earlier._close(t.scratch)


@pytest.mark.parametrize("how", ["pin", "connect"])
async def test_a_batch_is_recorded_under_the_facilitys_catalog_id(monkeypatch, how):
    """N3's sibling writers: a batch row recorded `app.machine` — None under a pin, the typed spelling under a connect —
    so `status(facility=…)`, which lists envelopes by the catalog id, split one facility's records."""
    from hpc_bridge import batch
    from tests.fakes import fake_entry
    from tests.test_batch_phase1 import _batch_app, _start

    app, _rt, _runner = await _batch_app()
    if how == "pin":
        monkeypatch.setenv("HPC_BRIDGE_MACHINE", "access:anvil")
        app.pinned_machine = "anvil"
    else:
        app.machine, app.bound_entry = "access:anvil", fake_entry(id="anvil", facility_key="access")
    out = await _start(app)
    assert batch.ledger_of(app).batch(out.batch_id)["facility"] == "anvil"


@pytest.mark.slow
async def test_a_campaigns_batch_is_recorded_under_the_facilitys_catalog_id(tmp_path):
    from hpc_bridge import batch
    from tests.fakes import fake_entry
    from tests.test_campaign_phase3a import _opened, _rows, _world

    w = _world(tmp_path)
    w.app.machine, w.app.bound_entry = "access:anvil", fake_entry(id="anvil", facility_key="access")
    c = (await _opened(w.app)).campaign
    assert c is not None
    b = await _rows(w.app, c.campaign_id, 4)
    assert b.batch_id and batch.ledger_of(w.app).batch(b.batch_id)["facility"] == "anvil"


def test_a_handoffs_key_is_one_under_any_spelling_of_one_facility():
    """N3's sibling: a handoff is collected by its key (on disk too, by another life of the server), which hashed the
    facility as typed: a server pinned by its subject never collected one a connect by its id sent."""
    from hpc_bridge import handoff
    from tests.fakes import fake_entry

    pinned = AppCtx(facility=FakeFacility(), profile=Profile(), pinned_machine="anvil")
    connected = AppCtx(facility=FakeFacility(), profile=Profile(), machine="access:anvil",
                       bound_entry=fake_entry(id="anvil", facility_key="access"))
    caller = {"partition": "debug", "account": "hpcb"}
    assert handoff._key(pinned, "eid-1", caller) == handoff._key(connected, "eid-1", caller)


@_FACTORS
async def test_a_detach_says_the_sessions_total_and_so_does_every_answer_after_it(monkeypatch, factor, unit):
    app, _runner = await _warm(monkeypatch, "100")
    app.charge_factor = factor
    _age(app.shapes["compute"], 300)
    detach = await server._teardown_endpoint(app)                # a facility endpoint: a detach
    assert detach.status in ("down", "draining") and detach.session_spend is not None
    assert detach.session_spend >= 300 / 3600
    after = await server._status(app)                            # the next answer, on no binding at all
    assert after.session_spend == pytest.approx(detach.session_spend, abs=1e-6)   # it said 0.0
    assert after.session_spend_unit == unit


@_FACTORS
async def test_a_teardown_says_the_sessions_total_and_so_does_the_next_answer(monkeypatch, tmp_path, factor, unit):
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("HPC_BRIDGE_RELEASE_BACKOFF_S", "0")  # no real sleeps in the retry loop
    app = _app(_FakeRunner("fake-eid", _Res(0, "ok", "")), factor=factor)
    assert (await server._ensure_endpoint_up(app, confirm_spend=True)).status == "up"
    app.shapes["compute"].warm_since -= 3600
    st = await server._teardown_endpoint(app)
    assert st.session_spend is not None and st.session_spend >= 1.0 - 1e-3
    nxt = await server._status(app)
    assert nxt.session_spend == pytest.approx(st.session_spend, abs=1e-3)   # it said 0.0
    assert nxt.session_spend_unit == unit
