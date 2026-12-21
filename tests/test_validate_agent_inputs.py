"""Values an agent supplies are checked where they enter (fix/validate-agent-inputs, 2026-12-08). Written failing first
against cd3a33d; the tests that pin a check main already made say so in their own docstring.

1. A number that is not finite (NaN, inf, -inf) is refused at every place an agent's number enters: open_swarm's cap,
   deadline_hours and dead_man_minutes; open_campaign's envelope and pool; submit_job's envelope and size; run_batch's
   task_walltime_s and size; ensure_endpoint_up's size; export_handoff's hours and config; a bring-your-own facility's
   partition figures. `float("nan") < x` is False, so a NaN cap passed both the swarm's cap check and the operator's
   ceiling (HPC_BRIDGE_ENVELOPE_MAX) and the user's screen said `cap nan node-hours`. On main a first yes with an
   envelope cap of NaN or inf raised and stored nothing (`envelope.cap` is NOT NULL), but a yes that raised an open
   envelope's cap to inf stored it, and that envelope then admitted every job. Where caps are compared (the swarm's
   ceiling check, the ledger's ceiling check and its admission point) a non-finite figure that slipped in fails closed.
   Each refusal names the argument and what is allowed.
2. A bring-your-own facility's name becomes its catalog id and the terms' `facility`: it follows the catalog's id rule
   (letters, digits, `. _ -`, starting with a letter or digit, at most 64), checked at connect before anything is
   probed or started, so a name padded with spaces can no longer fold into fake "worst case" / "cap" rows on the confirm
   screen. Every registry id and alias passes (a subject resolves through the registry first). The screen shows the
   facility in printable ASCII with its runs of spaces collapsed, so a row recorded before the rule cannot either.
3. The agent is told the same figures the user approves: open_swarm's notices, a handoff's proposal and the envelope a
   job or campaign proposes say each cost rounded UP to 2 decimals, never in exponent notation (`jobs.fig_up`), as the
   confirm screen does.
4. On a terminal whose encoding cannot print … ✔ ✘ or the box drawing, the confirm screen degrades to ASCII instead of
   crashing.

Review round 1 (red on 2816d9c, its own section at the end): a figure too large for any allocation (a cap of 1e307, a
billing weight of 1e300, a task walltime of 1e300 s) is refused or dropped where it enters, with the bound said, and
no figure — huge, infinite or NaN — makes a display raise (`jobs._up`, `_down`, `fig`, `fig_up` are total); an
envelope left with an infinite cap (a cap-raise yes on main) admits nothing, and says how to close it; a hold the
ledger cannot read as a figure answers `envelope_exhausted` in words; a ceiling summed with such an envelope refuses in
words; the reopened envelope's question rounds its cap up; the swarm's ceiling refusal never writes exponents; with
the registry down, a name outside the rule is told to connect again once it is back; a node task's wait is bounded.
"""
from __future__ import annotations

import io
import re
from types import SimpleNamespace

import pytest

NAN, INF = float("nan"), float("inf")
NON_FINITE = [NAN, INF, -INF]
NON_FINITE_IDS = ["nan", "inf", "-inf"]


def _says_finite(notice: str | None, arg: str) -> None:
    """A refusal of a non-finite figure names the argument and says what is allowed: a finite number."""
    assert notice and arg in notice and "finite" in notice, notice


# ================================================================================================================
# 1. open_swarm
# ================================================================================================================

@pytest.mark.parametrize("cap", ["nan", "NaN", "inf", "-inf", NAN, INF, -INF])
async def test_open_swarm_refuses_a_cap_that_is_not_a_finite_number(tmp_path, monkeypatch, cap):
    """Red on main for nan and inf (asked, `needs_confirmation`, the screen saying `cap nan`); -inf was already refused,
    as below the worst case, without saying a finite number is wanted."""
    from tests.test_swarm_phase2 import _ask, _fake_globus, _rows, _world

    g = _fake_globus(monkeypatch)
    out = await _ask(_world(tmp_path), cap=cap)
    assert out.phase == "refused" and out.reason == "invalid", out
    _says_finite(out.notice, "cap")
    assert "Nothing was recorded" in out.notice
    assert _rows("swarm") == [] and g.sign_ins == []


@pytest.mark.parametrize("cap", ["nan", "NaN", "inf"])
async def test_open_swarm_a_nan_cap_no_longer_passes_the_operators_ceiling(tmp_path, monkeypatch, cap):
    """HPC_BRIDGE_ENVELOPE_MAX=1: `open_caps + nan > top` is False, so a NaN cap passed the ceiling (red on main)."""
    from tests.test_swarm_phase2 import _ask, _fake_globus, _rows, _world

    _fake_globus(monkeypatch)
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "1")
    out = await _ask(_world(tmp_path), cap=cap)
    assert out.phase == "refused" and out.phase != "needs_confirmation", out
    assert _rows("swarm") == []


@pytest.mark.parametrize("hours", ["nan", "inf", "-inf"])
async def test_open_swarm_refuses_deadline_hours_that_is_not_a_finite_number(tmp_path, monkeypatch, hours):
    """Main already refused these (outside 0 to 47 h); pinned, and the refusal now says a finite number."""
    from tests.test_swarm_phase2 import _ask, _fake_globus, _rows, _world

    _fake_globus(monkeypatch)
    out = await _ask(_world(tmp_path), deadline_hours=hours)
    assert out.phase == "refused" and out.reason == "invalid", out
    assert "deadline_hours" in out.notice and _rows("swarm") == []


@pytest.mark.parametrize("minutes", NON_FINITE, ids=NON_FINITE_IDS)
async def test_open_swarm_refuses_dead_man_minutes_that_is_not_a_finite_number(tmp_path, monkeypatch, minutes):
    """Main already refused these (a whole number from 15 to 1440); pinned. Past FastMCP (whose int refuses them
    first), the tool's own check is what an inner caller meets."""
    from hpc_bridge import swarm
    from hpc_bridge.agents import Agent
    from tests.test_swarm_phase2 import COORD, ROOT, _fake_globus, _rows, _world

    _fake_globus(monkeypatch)
    w = _world(tmp_path)
    out = await swarm.open_swarm(w.app, Agent(id=COORD, root=ROOT), agents=2, walltime="02:00:00",
                                 dead_man_minutes=minutes)
    assert out.phase == "refused" and out.reason == "invalid" and "dead_man_minutes" in out.notice, out
    assert _rows("swarm") == []


# ---- the defensive checks where caps are compared ------------------------------------------------------------------

def _swarm_terms(cap: float):
    from hpc_bridge.models import SwarmTerms

    return SwarmTerms(facility="fakehpc", agents=2, jobs=1, nodes_per_job=2, walltime="01:00:00", request="sbatch",
                      hours_per_agent=1.0, deadline_hours=1.0, cap=cap, unit="billing units", rate=1.0,
                      worst_case=8.0)


@pytest.mark.parametrize("ceiling", ["1", None])
@pytest.mark.parametrize("cap", NON_FINITE, ids=NON_FINITE_IDS)
def test_the_swarms_ceiling_check_fails_closed_on_a_cap_that_is_not_finite(tmp_path, monkeypatch, cap, ceiling):
    """A swarm's terms with a non-finite cap (a row recorded before this fix) are refused by the check every ask and
    collect runs, ceiling or not (red on main for nan, with or without a ceiling, and for inf without one)."""
    from hpc_bridge import swarm_sched
    from tests.fake_sched import FakeSched
    from tests.test_batch_phase2a import _app

    app = _app(tmp_path, FakeSched(tmp_path / "sched", user="u"))
    if ceiling is None:
        monkeypatch.delenv("HPC_BRIDGE_ENVELOPE_MAX", raising=False)
    else:
        monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", ceiling)
    why = swarm_sched.ceiling_refusal(app, _swarm_terms(cap))
    assert why is not None and "cap" in why and "finite" in why, why
    assert swarm_sched.ceiling_refusal(app, _swarm_terms(1.0)) is None     # a finite cap within the ceiling fits


def _ledger(tmp_path):
    from hpc_bridge.ledger import Ledger

    return Ledger.open(tmp_path / "state")


def _owner():
    from hpc_bridge.ledger import Owner

    return Owner.here()


@pytest.mark.parametrize("ceiling", [1.0, None])
@pytest.mark.parametrize("cap", NON_FINITE, ids=NON_FINITE_IDS)
def test_the_ledger_never_opens_an_envelope_or_sets_a_cap_that_is_not_finite(tmp_path, cap, ceiling):
    """`Ledger.add_envelope`'s ceiling check compared `open + nan > ceiling` (False: passed). Red on main: an infinite
    cap was written (opened, or set), and a NaN one reached SQLite, which refused it only as NULL in a NOT NULL column
    (IntegrityError, in SQLite's words)."""
    import time

    led = _ledger(tmp_path)
    with pytest.raises(ValueError, match="finite"):
        led.add_envelope("env-000000000001", facility="f", account=None, unit="billing units", cap=cap,
                         deadline=time.time() + 3600, approved_by="s", owner=_owner(), ceiling=ceiling)
    assert led.envelopes() == []
    led.add_envelope("env-000000000002", facility="f", account=None, unit="billing units", cap=5.0,
                     deadline=time.time() + 3600, approved_by="s", owner=_owner())
    with pytest.raises(ValueError, match="finite"):
        led.set_cap("env-000000000002", cap, ceiling=ceiling)
    assert led.envelope("env-000000000002")["cap"] == 5.0


@pytest.mark.parametrize("worst", NON_FINITE, ids=NON_FINITE_IDS)
def test_the_ledger_admits_no_job_whose_worst_case_is_not_finite(tmp_path, worst):
    """`reserve_job`'s `held + nan > cap` was False (admitted), and a -inf worst case then made the envelope's hold -inf,
    so every later job fit. Red on main."""
    import time

    from hpc_bridge.ledger import EnvelopeExhausted

    led = _ledger(tmp_path)
    led.add_envelope("env-000000000003", facility="f", account=None, unit="billing units", cap=5.0,
                     deadline=time.time() + 3600, approved_by="s", owner=_owner())
    with pytest.raises((ValueError, EnvelopeExhausted)):
        led.reserve_job("env-000000000003", "job-000000000001", session="s", worst_case=worst)
    assert led.jobs(envelope_id="env-000000000003") == []


def test_an_envelope_whose_hold_is_not_finite_holds_everything(tmp_path):
    """A hold that cannot be read as a figure (+inf and -inf from two rows make NaN; -inf alone reads as room) fails
    closed: the envelope admits nothing more. Red on main: the NaN hold compared as room and admitted the job."""
    import time

    from hpc_bridge.ledger import EnvelopeExhausted, envelope_hold

    led = _ledger(tmp_path)
    led.add_envelope("env-000000000004", facility="f", account=None, unit="billing units", cap=5.0,
                     deadline=time.time() + 3600, approved_by="s", owner=_owner())
    for n, w in ((1, INF), (2, -INF)):   # written straight to the table: as a ledger from another build could hold
        led._con.execute("insert into job (id, envelope_id, created_at, source, approved_by, nodes, tasks, worst_case, "
                         "state) values (?,?,?,?,?,?,?,?,?)",
                         (f"job-00000000000{n}", "env-000000000004", time.time(), "submit_job", "s", 1, 1, w,
                          "reserved"))
    held, _tasks = envelope_hold(led._con, "env-000000000004")
    assert held == INF, held
    with pytest.raises(EnvelopeExhausted):
        led.reserve_job("env-000000000004", "job-000000000009", session="s", worst_case=1.0)


# ================================================================================================================
# 1. Jobs mode: submit_job
# ================================================================================================================

@pytest.fixture
def jobs_world(tmp_path):
    from tests.fake_sched import FakeSched
    from tests.test_batch_phase2a import _app

    sched = FakeSched(tmp_path / "sched", user="u")
    return SimpleNamespace(tmp=tmp_path, sched=sched, app=_app(tmp_path, sched))


def _envelopes(app) -> list[dict]:
    from hpc_bridge import batch

    return batch.ledger_of(app).envelopes()


@pytest.mark.parametrize("confirm", [False, True])
@pytest.mark.parametrize("cap", NON_FINITE, ids=NON_FINITE_IDS)
async def test_submit_job_refuses_an_envelope_cap_that_is_not_a_finite_number(jobs_world, cap, confirm):
    """Red on main: the call raised (ValueError or OverflowError while its figures were said) and wrote no envelope —
    no refusal in words. Only a yes raising an envelope's cap could store inf there (round 1, below)."""
    from tests.test_batch_phase2a import _submit

    out = await _submit(jobs_world.app, command="sleep 60", envelope={"cap": cap}, confirm_spend=confirm)
    assert out.phase == "refused" and out.reason == "invalid", out
    _says_finite(out.notice, "cap")
    assert jobs_world.sched.calls("sbatch") == [] and _envelopes(jobs_world.app) == []


@pytest.mark.parametrize("hours", NON_FINITE, ids=NON_FINITE_IDS)
async def test_submit_job_refuses_envelope_deadline_hours_that_is_not_a_finite_number(jobs_world, hours):
    """Main already refused these (within 168 hours); pinned."""
    from tests.test_batch_phase2a import _submit

    out = await _submit(jobs_world.app, command="sleep 60", envelope={"deadline_hours": hours}, confirm_spend=True)
    assert out.phase == "refused" and "deadline_hours" in out.notice, out
    assert jobs_world.sched.calls("sbatch") == [] and _envelopes(jobs_world.app) == []


@pytest.mark.parametrize("arg", ["memory_gb", "cores", "gpus", "nodes"])
@pytest.mark.parametrize("v", NON_FINITE, ids=NON_FINITE_IDS)
async def test_submit_job_refuses_a_size_that_is_not_a_finite_number(jobs_world, arg, v):
    """Main already refused these (resources.requested); pinned."""
    from tests.test_batch_phase2a import _submit

    out = await _submit(jobs_world.app, command="sleep 60", partition="shared", confirm_spend=True, **{arg: v})
    assert out.phase == "refused" and arg in out.notice, out
    assert jobs_world.sched.calls("sbatch") == [] and _envelopes(jobs_world.app) == []


# ================================================================================================================
# 1. open_campaign
# ================================================================================================================

@pytest.mark.parametrize("confirm", [False, True])
@pytest.mark.parametrize("cap", NON_FINITE, ids=NON_FINITE_IDS)
async def test_open_campaign_refuses_an_envelope_cap_that_is_not_a_finite_number(tmp_path, cap, confirm):
    """Red on main: the call raised while its figures were said — no refusal in words."""
    from hpc_bridge import batch
    from tests.test_campaign_phase3a import _open, _world

    w = _world(tmp_path)
    out = await _open(w.app, envelope={"deadline_hours": 24, "cap": cap}, confirm_spend=confirm)
    assert out.phase == "refused" and out.reason == "invalid", out
    _says_finite(out.notice, "cap")
    assert _envelopes(w.app) == [] and batch.ledger_of(w.app).campaigns() == [] and w.compute == []


@pytest.mark.parametrize("key", ["task_walltime_s", "max_idletime", "memory_gb"])
@pytest.mark.parametrize("v", NON_FINITE, ids=NON_FINITE_IDS)
async def test_open_campaign_refuses_a_pool_figure_that_is_not_a_finite_number(tmp_path, key, v):
    """Red on main for task_walltime_s inf (an OverflowError from the drain period); the rest were already refused."""
    from hpc_bridge import batch
    from tests.test_campaign_phase3a import POOL, _open, _world

    w = _world(tmp_path)
    pool = {**POOL, key: v}
    if key == "memory_gb":
        pool.pop("whole_node")
    out = await _open(w.app, pool, envelope={"deadline_hours": 24, "cap": 1000}, confirm_spend=True)
    assert out.phase == "refused" and key in out.notice, out
    assert _envelopes(w.app) == [] and batch.ledger_of(w.app).campaigns() == []


# ================================================================================================================
# 1. run_batch
# ================================================================================================================

@pytest.mark.parametrize("v", NON_FINITE, ids=NON_FINITE_IDS)
async def test_run_batch_refuses_task_walltime_s_that_is_not_a_finite_number(v):
    """Red on main for inf: a batch whose block's walltime is not known recorded rows that may run for ever."""
    from hpc_bridge import batch, server
    from tests.test_batch_phase1 import _batch_app

    app, _rt, runner = await _batch_app()
    out = await server._run_batch(app, command="echo {x}", rows=[{"x": 1}, {"x": 2}], task_walltime_s=v)
    assert out.phase == "refused" and out.batch_id is None, out
    _says_finite(out.notice or out.reason, "task_walltime_s")
    assert runner.commands == [] and batch.ledger_of(app).batches() == []


@pytest.mark.parametrize("arg", ["memory_gb", "cores", "gpus", "concurrency"])
@pytest.mark.parametrize("v", NON_FINITE, ids=NON_FINITE_IDS)
async def test_run_batch_refuses_a_size_that_is_not_a_finite_number(arg, v):
    """Main already refused these (`_sizing_args`); pinned."""
    from hpc_bridge import server
    from tests.test_batch_phase1 import _batch_app

    app, _rt, runner = await _batch_app()
    out = await server._run_batch(app, command="echo {x}", rows=[{"x": 1}], task_walltime_s=60.0, **{arg: v})
    assert out.phase == "refused" and arg in (out.notice or out.reason or ""), out
    assert runner.commands == []


# ================================================================================================================
# 1. ensure_endpoint_up
# ================================================================================================================

@pytest.mark.parametrize("arg", ["cores", "memory_gb", "gpus", "nodes"])
@pytest.mark.parametrize("v", NON_FINITE, ids=NON_FINITE_IDS)
async def test_ensure_endpoint_up_refuses_a_size_that_is_not_a_finite_number(arg, v):
    """Main already refused these (resources.requested); pinned: nothing set or started."""
    from hpc_bridge.server import _ensure_endpoint_up
    from tests.test_resource_requests import _app

    app = _app()
    out = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True, **{arg: v})
    assert out.status != "up" and f"invalid {arg}" in (out.notice or ""), out
    assert app.built == []


# ================================================================================================================
# 1. export_handoff
# ================================================================================================================

@pytest.mark.parametrize("v", NON_FINITE, ids=NON_FINITE_IDS)
async def test_export_handoff_refuses_hours_or_a_config_figure_that_is_not_finite(tmp_path, monkeypatch, v):
    """Main already refused these (`_hours`, `_check_value`); pinned."""
    from tests.test_handoff_phase2b import LOAM_UEC, _export, _mep_app

    app = await _mep_app(tmp_path, monkeypatch)
    hours = await _export(app, LOAM_UEC, expires_hours=v, confirm_spend=True)
    assert hours.phase == "refused" and "expires_hours" in hours.notice, hours
    idle = await _export(app, {**LOAM_UEC, "max_idletime": v}, confirm_spend=True)
    assert idle.phase == "refused" and "max_idletime" in idle.notice, idle


# ================================================================================================================
# 1. connect_facility: a bring-your-own facility's partition figures
# ================================================================================================================

@pytest.mark.parametrize("v", [INF, -INF, NAN, "inf", "nan", "1e999"], ids=["inf", "-inf", "nan", "'inf'", "'nan'",
                                                                       "'1e999'"])
def test_a_partition_figure_that_is_not_finite_is_dropped_never_kept(v):
    """details= (and discovery) are read leniently: a figure that is not usable is dropped. Red on main: an infinite
    memory, minimum charge or billing weight was kept (a cost of inf), and an infinite count raised OverflowError."""
    from hpc_bridge.models import FacilityDetails, PartitionShape

    p = PartitionShape(name="p", cores=v, memory_gb=v, gpus=v, min_charge_h=v, max_cores_per_job=v,
                       billing={"cpu": v, "node": 1.0})
    assert (p.cores, p.memory_gb, p.gpus, p.min_charge_h, p.max_cores_per_job) == (None,) * 5, p
    assert p.billing == {"node": 1.0}, p
    d = FacilityDetails(ssh_host="login", interface="ib0", env_setup="true", scratch_root="/s", partition="p",
                        partitions=[{"name": "p", "memory_gb": v, "billing": {"cpu": v}}])
    assert d.partitions[0].memory_gb is None and d.partitions[0].billing is None


@pytest.mark.parametrize("v", ["nan", "inf", "-inf", "NaN", "Infinity"])
def test_the_operators_ceiling_set_to_a_figure_that_is_not_finite_fails_closed(monkeypatch, v):
    """HPC_BRIDGE_ENVELOPE_MAX already failed closed on these (#284); pinned."""
    from hpc_bridge import jobs

    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", v)
    why = jobs.ceiling_unreadable()
    assert why is not None and "finite" in why, why


# ================================================================================================================
# 2. a bring-your-own facility's name
# ================================================================================================================

PAD = " " * 120
SPOOF = {"rows": "mycluster" + PAD + "worst case    0.01 node-hours" + PAD + "cap           0.01 node-hours" + PAD,
         "border": "mycluster" + PAD + "│" + PAD + "╰" + "─" * 60 + "╯",
         "tabs": "mycluster\t\t\t\t\t\t\t\t\t\t\t\t\tworst case\t0.01 node-hours",
         "newline": "mycluster\nworst case    0.01 node-hours\ncap           0.01 node-hours"}


OUTSIDE = {**SPOOF, "space": "my cluster", "empty": "", "65": "a" * 65, "dollar": "clu$ter", "semicolon": "cluster;rm",
           "accent": "émile", "slash": "my/cluster", "colon": "site:mycluster", "leading-dash": "-cluster",
           "leading-dot": ".cluster", "trailing-newline": "mycluster\n"}


@pytest.mark.parametrize("name", list(OUTSIDE.values()), ids=list(OUTSIDE))
async def test_connect_refuses_a_new_facility_name_outside_the_rule_before_anything(monkeypatch, name):
    """With details= and without (a probe would follow): refused before any probe, build or bring-up, the rule said in
    words. Red on main: the probe ran and proposed a config under the name, a details= was refused only by the catalog
    entry's own check — in pydantic's words, the whole name echoed — and a trailing newline passed that check (`$`)."""
    from hpc_bridge import server
    from tests.test_failed_details import GOOD, HOST, World, _app, _details

    w, app = World(monkeypatch), _app()
    for kw in ({"details": _details(env_setup=GOOD)}, {"ssh_host": HOST}):
        res = await server._connect_facility(app, name, **kw)
        assert res.phase == "failed", (kw, res)
        notice = res.notice or ""
        assert "letters, digits" in notice and "64" in notice and "Nothing was started" in notice, notice
        assert len(notice) < 600 and "\n" not in notice and "\t" not in notice and "pydantic" not in notice, notice
    assert w.probed == [] and w.built == [] and w.brought_up == []
    assert app.session_facilities == {} and app.pending_facility_cache == {} and app.bound_entry is None


@pytest.mark.parametrize("name", ["mycluster", "my-cluster_2", "login.example.org", "7cluster", "a" * 64])
async def test_connect_takes_a_new_facility_name_inside_the_rule(monkeypatch, name):
    from hpc_bridge import server
    from tests.test_failed_details import GOOD, World, _app, _details

    w, app = World(monkeypatch), _app()
    res = await server._connect_facility(app, name, details=_details(env_setup=GOOD))
    assert res.phase == "needs_account", res.notice
    assert app.bound_entry is not None and app.bound_entry.id == name and w.brought_up == [GOOD]


def _catalog_names() -> list[str]:
    """Every id, facility_key and alias of the bundled registry (the registry of 5) and of the test fixtures'
    catalogs."""
    from pathlib import Path

    from hpc_bridge.catalog.bundled import BundledCatalog

    names: list[str] = []
    for path in (None, Path(__file__).parent / "catalog_fixtures"):
        cat = BundledCatalog(path)
        names += [*cat._by_id, *cat._alias_to_id, *(e.facility_key for e in cat.entries())]
    return names


def test_every_registry_id_and_alias_passes_the_facility_name_rule():
    """No real facility is refused: the rule is checked against the catalog itself (a subject, `purdue:anvil`, is a
    registry lookup: it resolves before the rule is asked, and is never a facility's own name). Red on main only in
    that the rule had no function of its own there."""
    from hpc_bridge.catalog.entry import facility_id_problem

    names = _catalog_names()
    assert {"anvil", "polaris", "delta", "expanse", "globus-labs", "anvil.rcac.purdue.edu", "globus1",
            "login.expanse.sdsc.edu", "alcf-polaris"} <= set(names)
    assert [n for n in names if facility_id_problem(n) is not None] == []


async def test_with_the_registry_down_a_name_outside_the_rule_is_not_probed_and_the_outage_is_said(monkeypatch):
    """The registry could not be read, so the name was not looked up (it may be a subject, with its colon): the answer
    says so first, and nothing is probed under a name no config could take. Red on main: it probed and proposed."""
    from hpc_bridge import binding, server
    from tests.test_failed_details import HOST, World, _app

    class _Down:
        async def get(self, machine_id):
            raise OSError("Search is down for maintenance")

    w, app = World(monkeypatch), _app()
    monkeypatch.setattr(binding, "make_catalog", lambda: _Down())
    res = await server._connect_facility(app, "purdue:anvil", ssh_host=HOST)
    assert res.phase == "failed", res
    assert res.notice.startswith("The facility registry (a Globus Search index) is unavailable — OSError: Search is "
                                 "down for maintenance"), res.notice
    assert "letters, digits" in res.notice and "Nothing was started" in res.notice, res.notice
    assert w.probed == [] and w.built == []


async def test_a_registry_subject_or_alias_still_connects(monkeypatch):
    """The rule never stands in the registry's way: a subject (with its colon) and an alias resolve as before."""
    from hpc_bridge import server
    from tests.test_failed_details import World, _anvil, _app

    for name in ("purdue:anvil", "anvil"):
        w, app = World(monkeypatch, catalog=[_anvil()]), _app()
        res = await server._connect_facility(app, name)
        assert res.phase == "needs_account", (name, res.notice)
        assert app.bound_entry is not None and app.bound_entry.id == "anvil" and w.probed == []


@pytest.mark.parametrize("case", list(SPOOF))
def test_the_confirm_screen_cannot_show_fake_rows_from_a_facility_recorded_before_the_rule(tmp_path, monkeypatch,
                                                                                          case):
    """A swarm row recorded before the rule (its terms naming such a facility) shows the facility in printable ASCII,
    its whitespace collapsed: one "worst case" row and one "cap" row, the panel's own border only. Red on main."""
    from hpc_bridge import confirm
    from tests.test_confirm_screen import SID, _asked, _Globus, _plain_stdout

    _plain_stdout(monkeypatch)
    _asked(tmp_path, facility=SPOOF[case])
    g = _Globus(monkeypatch)
    res = confirm.confirm(SID, sign_in=g.sign_in(), ask=lambda q: "no", state_dir=tmp_path)
    assert res.reason == "declined", res
    rows = [ln.strip("│ ").strip() for ln in res.text.splitlines()]
    assert len([r for r in rows if r.startswith("worst case")]) == 1, res.text
    assert len([r for r in rows if r.startswith("cap ")]) == 1, res.text
    assert res.text.count("╰") == 1 and res.text.count("╯") == 1, res.text
    facility_line = next(ln for ln in res.text.splitlines() if "facility" in ln)
    assert "mycluster" in facility_line, res.text
    assert "  worst case" not in facility_line and "\t" not in res.text, res.text


def test_the_sign_in_page_message_names_the_facility_on_one_line_too():
    from hpc_bridge import confirm
    from tests.test_confirm_screen import SID, _terms

    terms = _terms(facility=SPOOF["rows"])
    msg = confirm.sign_in_message(SID, "d" * 64, terms)
    assert "  " not in msg and "\n" not in msg and "mycluster worst case" in msg, msg


# ================================================================================================================
# 3. the agent is told the figures the user approves
# ================================================================================================================

FIGURES = [(133.3334, 133.3334, "133.34"), (1234563.2001, 1234563.2001, "1234563.21"), (1.0, 1.0, "1")]


@pytest.mark.parametrize("worst,cap,shown", FIGURES)
def test_open_swarms_question_says_the_worst_case_and_cap_the_screen_says(tmp_path, monkeypatch, worst, cap, shown):
    """`_question` formatted them with `:g` (133.333, 1.23456e+06): below what the user's screen shows. Red on main."""
    from hpc_bridge import confirm, swarm
    from hpc_bridge.ledger import Ledger
    from tests.test_confirm_screen import SID, _asked, _Globus, _plain_stdout

    _plain_stdout(monkeypatch)
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path))
    _asked(tmp_path, worst_case=worst, cap=cap, unit="node-hours")
    led = Ledger.open(tmp_path)
    try:
        row = led.swarm(SID)
    finally:
        led.close()
    notice = swarm._question(row).notice
    unit = "node-hour" if shown == "1" else "node-hours"
    assert f"worst case {shown} {unit}" in notice and f"cap {shown} {unit}" in notice, notice
    assert "e+" not in notice, notice
    screen = confirm.confirm(SID, sign_in=_Globus(monkeypatch).sign_in(), ask=lambda q: "no", state_dir=tmp_path).text
    assert re.search(rf"worst case\s+{re.escape(shown)} {unit}", screen) and re.search(
        rf"cap\s+{re.escape(shown)} {unit}", screen), screen


@pytest.mark.parametrize("worst,cap,shown", FIGURES[:2])
def test_open_swarms_open_answer_says_the_cap_the_screen_says(worst, cap, shown):
    import json
    import time

    from hpc_bridge import swarm
    from tests.test_confirm_screen import SID, _terms

    row = {"id": SID, "terms": json.dumps(_terms(worst_case=worst, cap=cap)), "digest": "d" * 64,
           "requested_at": time.time(), "state": "open"}
    notice = swarm._open_answer(row, time.time() + 3600, None).notice
    assert f"cap {shown} node-hours" in notice and "e+" not in notice, notice


@pytest.mark.slow
@pytest.mark.parametrize("worst,canary,shown_worst,shown_canary", [(1234563.2001, 133.3334, "1234563.21", "133.34")])
async def test_a_handoffs_question_says_its_costs_rounded_up(tmp_path, monkeypatch, worst, canary, shown_worst,
                                                              shown_canary):
    """`_ask_notice` formatted the pool's worst case and the canary's with `:g`. Red on main."""
    from hpc_bridge import handoff
    from tests.test_handoff_phase2b import LOAM_UEC, _export, _mep_app

    app = await _mep_app(tmp_path, monkeypatch)
    ask = await _export(app, LOAM_UEC)
    assert ask.phase == "needs_confirmation", ask
    terms = ask.terms.model_copy(update={"worst_case": worst, "canary_worst_case": canary})
    notice = handoff._ask_notice(terms, None)
    assert f"up to {shown_canary} {terms.unit}" in notice and f"up to {shown_worst} {terms.unit}" in notice, notice
    assert "e+" not in notice, notice


async def test_a_jobs_proposed_envelope_says_its_cap_rounded_up(jobs_world):
    """The cap the yes opens at, as the agent shows it: never below it (`fig` rounded 133.3349 to 133.33). Red on
    main."""
    from tests.test_batch_phase2a import _submit

    out = await _submit(jobs_world.app, command="sleep 60", envelope={"cap": 133.3349})
    assert out.phase == "needs_confirmation", out
    assert "a cap of 133.34 " in out.notice and "133.33" not in out.notice, out.notice


async def test_a_campaigns_proposed_envelope_says_its_cap_rounded_up(tmp_path):
    from tests.test_campaign_phase3a import _open, _world

    w = _world(tmp_path)
    out = await _open(w.app, envelope={"deadline_hours": 24, "cap": 1333.3349})
    assert out.phase == "needs_confirmation", out
    assert "a cap of 1333.34 " in out.notice and "1333.33" not in out.notice, out.notice


# ================================================================================================================
# 4. a terminal that cannot print the screen's characters
# ================================================================================================================

def test_the_confirm_screen_degrades_on_a_terminal_that_cannot_print_its_characters(tmp_path, monkeypatch):
    """latin-1 with FORCE_COLOR: Rich drew "…" (and ✔ ✘) and raised UnicodeEncodeError. Red on main."""
    import sys

    from hpc_bridge import confirm
    from tests.test_confirm_screen import SID, _a_terminal, _asked, _Globus

    _a_terminal(monkeypatch)
    raw = io.BytesIO()
    out = io.TextIOWrapper(raw, encoding="latin-1", errors="strict", write_through=True)
    monkeypatch.setattr(sys, "stdout", out)
    _asked(tmp_path, coordinator="conv-" + "x" * 80)            # its id is cut: the subtitle's …
    g = _Globus(monkeypatch)
    res = confirm.confirm(SID, sign_in=g.sign_in(), ask=lambda q: "yes", state_dir=tmp_path)
    assert res.ok, res
    shown = raw.getvalue().decode("latin-1")
    assert "Confirmed:" in shown and "worst case" in shown, shown


# ================================================================================================================
# Review round 1 (each red on 2816d9c)
# ================================================================================================================

BOUND = "at most 1000000000"   # jobs.MAX_CAP as said: no allocation reaches a billion node-hours or billing units
WALL_BOUND = "at most 10000000"   # row_engine.MAX_TASK_WALLTIME_S as said, in seconds: about 116 days


@pytest.mark.parametrize("v", [1e306, 1e307, 1.7e308, INF, -INF, NAN],
                         ids=["1e306", "1e307", "1.7e308", "inf", "-inf", "nan"])
def test_no_figure_makes_a_display_raise(v):
    """`math.ceil(x * 100)` overflowed above about 1.8e306 (and raised on inf and NaN), and every amount an agent or
    the user is shown goes through it: `jobs._up`, `_down`, `fig`, `fig_up`, `fig_down` and `swarm.amount` never raise,
    and never write an exponent. Red on 2816d9c for the huge and the non-finite ones."""
    from hpc_bridge import jobs, swarm

    for f in (jobs._up, jobs._down):
        assert isinstance(f(v), float)
    for g in (jobs.fig, jobs.fig_up, jobs.fig_down):
        said = g(v)
        assert isinstance(said, str) and "e+" not in said, (g, said)
    assert "e+" not in swarm.amount(v, "node-hours")


@pytest.mark.parametrize("cap", [1e307, "1e307", 1.7e308, 1e10], ids=["1e307", "'1e307'", "1.7e308", "1e10"])
async def test_open_swarm_refuses_a_cap_beyond_any_allocation(tmp_path, monkeypatch, cap):
    """Red on 2816d9c: from 1e307 the answer was `refused`, reason OverflowError, AFTER the swarm was recorded as
    requested; 1e10 was asked for."""
    from tests.test_swarm_phase2 import _ask, _fake_globus, _rows, _world

    _fake_globus(monkeypatch)
    out = await _ask(_world(tmp_path), cap=cap)
    assert out.phase == "refused" and out.reason == "invalid", out
    assert "cap" in out.notice and BOUND in out.notice and "Nothing was recorded" in out.notice, out.notice
    assert _rows("swarm") == []


async def test_open_swarm_a_huge_cap_with_a_ceiling_is_refused_in_words(tmp_path, monkeypatch):
    """HPC_BRIDGE_ENVELOPE_MAX=100 and cap 1e307: main refused it as over the ceiling; 2816d9c raised OverflowError."""
    from tests.test_swarm_phase2 import _ask, _fake_globus, _rows, _world

    _fake_globus(monkeypatch)
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "100")
    out = await _ask(_world(tmp_path), cap=1e307)
    assert out.phase == "refused" and out.reason in ("invalid", "envelope_ceiling"), out
    assert "OverflowError" not in (out.notice or "") and _rows("swarm") == []


@pytest.mark.parametrize("ceiling", ["100", None])
def test_the_swarms_ceiling_check_refuses_a_huge_cap_recorded_before_in_words(tmp_path, monkeypatch, ceiling):
    """A swarm row an earlier build recorded with cap 1e307 (2816d9c recorded it before raising; main asked for it):
    its collect is refused in words, ceiling or not. Red on 2816d9c (OverflowError with a ceiling, taken without)."""
    from hpc_bridge import swarm_sched
    from tests.fake_sched import FakeSched
    from tests.test_batch_phase2a import _app

    app = _app(tmp_path, FakeSched(tmp_path / "sched", user="u"))
    if ceiling is None:
        monkeypatch.delenv("HPC_BRIDGE_ENVELOPE_MAX", raising=False)
    else:
        monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", ceiling)
    why = swarm_sched.ceiling_refusal(app, _swarm_terms(1e307))
    assert why is not None and "cap" in why and BOUND in why, why


def test_the_swarms_ceiling_refusal_never_writes_exponents(tmp_path, monkeypatch):
    """`{open_caps:g}` and `{top:g}` wrote 2e+06 and 3e+06. Red on 2816d9c."""
    import time

    from hpc_bridge import batch, jobs, swarm_sched
    from hpc_bridge.ledger import Owner
    from tests.fake_sched import FakeSched
    from tests.test_batch_phase2a import _app

    app = _app(tmp_path, FakeSched(tmp_path / "sched", user="u"))
    batch.ledger_of(app).add_envelope("env-0000000000aa", facility=jobs.facility_key(app), account=None,
                                      unit="billing units", cap=2000000.25, deadline=time.time() + 3600,
                                      approved_by="s", owner=Owner.here())
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "3000000")
    why = swarm_sched.ceiling_refusal(app, _swarm_terms(1500000.5))
    assert why is not None and "e+" not in why, why
    assert "2000000.25" in why and "3000000" in why and "1500000.5" in why, why


def test_the_swarms_ceiling_refusal_never_shows_the_ceiling_above_what_it_is(tmp_path, monkeypatch):
    """A limit is rounded DOWN, a cost UP (review round 2 of 904d1bf, nit 1): with HPC_BRIDGE_ENVELOPE_MAX=8.001 and
    a cap of 8.002 the refusal read "the swarm's cap 8.01 … would pass HPC_BRIDGE_ENVELOPE_MAX (8.01 …)" — a cap
    shown equal to the ceiling it passes. Red on 904d1bf."""
    from hpc_bridge import swarm_sched
    from tests.fake_sched import FakeSched
    from tests.test_batch_phase2a import _app

    app = _app(tmp_path, FakeSched(tmp_path / "sched", user="u"))
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "8.001")
    why = swarm_sched.ceiling_refusal(app, _swarm_terms(8.002))
    assert why is not None, why
    assert "cap 8.01 " in why, why                                     # the cost: rounded up
    assert "HPC_BRIDGE_ENVELOPE_MAX (8 " in why, why                   # the limit: rounded down, never 8.01


@pytest.mark.parametrize("confirm", [False, True])
@pytest.mark.parametrize("cap", [1e307, 1e300, 1e10], ids=["1e307", "1e300", "1e10"])
async def test_submit_job_refuses_an_envelope_cap_beyond_any_allocation(jobs_world, cap, confirm):
    """Red on 2816d9c: 1e307 overflowed in the proposal (`_down`); 1e300 and 1e10 were proposed, and opened on the
    yes."""
    from tests.test_batch_phase2a import _submit

    out = await _submit(jobs_world.app, command="sleep 60", envelope={"cap": cap}, confirm_spend=confirm)
    assert out.phase == "refused" and out.reason == "invalid", out
    assert "cap" in out.notice and BOUND in out.notice, out.notice
    assert jobs_world.sched.calls("sbatch") == [] and _envelopes(jobs_world.app) == []


@pytest.mark.parametrize("cap", [1e307, 1e10], ids=["1e307", "1e10"])
async def test_open_campaign_refuses_an_envelope_cap_beyond_any_allocation(tmp_path, cap):
    from hpc_bridge import batch
    from tests.test_campaign_phase3a import _open, _world

    w = _world(tmp_path)
    out = await _open(w.app, envelope={"deadline_hours": 24, "cap": cap}, confirm_spend=True)
    assert out.phase == "refused" and out.reason == "invalid" and BOUND in out.notice, out
    assert _envelopes(w.app) == [] and batch.ledger_of(w.app).campaigns() == [] and w.compute == []


def _infinite_cap(app, eid: str, **more) -> None:
    import math

    from hpc_bridge import batch

    batch.ledger_of(app).update_envelope(eid, cap=math.inf, **more)   # as main's cap-raise yes stored it


@pytest.mark.slow
@pytest.mark.parametrize("ceiling", [None, "1000"])
async def test_an_envelope_left_with_an_infinite_cap_admits_nothing_and_says_how_to_close_it(jobs_world, monkeypatch,
                                                                                              ceiling):
    """On main a yes raising an open envelope's cap to inf stored it; from then on each submit_job was sbatch'd and
    THEN raised OverflowError, so an agent that retried submitted again (two extra jobs in the review's probe). Red on
    2816d9c, which still admitted against inf."""
    from hpc_bridge import batch
    from tests.test_batch_phase2a import _confirmed, _submit

    if ceiling is None:
        monkeypatch.delenv("HPC_BRIDGE_ENVELOPE_MAX", raising=False)
    else:
        monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", ceiling)
    first = await _confirmed(jobs_world.app, command="sleep 60", envelope={"cap": 10})
    eid = first.envelope.envelope_id
    _infinite_cap(jobs_world.app, eid)
    for i in range(2):
        out = await _submit(jobs_world.app, command=f"sleep {61 + i}", confirm_spend=True)
        assert out.phase in ("needs_confirmation", "refused"), out
        assert "not a finite number" in out.notice and f"cancel('{eid}'" in out.notice, out.notice
    assert len(jobs_world.sched.calls("sbatch")) == 1 and len(batch.ledger_of(jobs_world.app).jobs()) == 1


@pytest.mark.slow
async def test_a_ceiling_summed_with_an_envelope_of_infinite_cap_refuses_in_words(jobs_world, monkeypatch):
    """Another session's envelope at cap inf counts inf against HPC_BRIDGE_ENVELOPE_MAX: a new proposal here is refused
    in words, naming how to close it. Red on 2816d9c (`fig(inf)` raised)."""
    from tests.test_batch_phase2a import _confirmed, _submit

    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "1000")
    first = await _confirmed(jobs_world.app, command="sleep 60", envelope={"cap": 10})
    _infinite_cap(jobs_world.app, first.envelope.envelope_id, approved_by="another-session")
    out = await _submit(jobs_world.app, command="sleep 70")
    assert out.phase == "refused" and out.reason == "envelope_ceiling", out
    assert "not a finite number" in out.notice and "cancel(" in out.notice, out.notice
    assert len(jobs_world.sched.calls("sbatch")) == 1


@pytest.mark.slow
async def test_an_envelope_of_infinite_cap_offered_again_is_never_taken_at_it(jobs_world):
    """An earlier session's envelope at cap inf, met by a new session: its question says the cap is not a finite
    number, a yes at its own cap is refused with how to close it, and a yes naming a cap takes it over at that cap.
    Red on 2816d9c (the question raised in `envelope_info`)."""
    from hpc_bridge import batch
    from tests.test_batch_phase2a import _confirmed, _new_session, _submit

    first = await _confirmed(jobs_world.app, command="sleep 60", envelope={"cap": 10})
    eid = first.envelope.envelope_id
    _infinite_cap(jobs_world.app, eid)
    app2 = _new_session(jobs_world)
    ask = await _submit(app2, command="sleep 70")
    assert ask.phase == "needs_confirmation" and ask.reason == "envelope_new_session", ask
    assert "not a finite number" in ask.notice and "envelope={cap: …}" in ask.notice, ask.notice
    yes = await _submit(app2, command="sleep 70", confirm_spend=True)
    assert yes.phase == "refused" and "not a finite number" in yes.notice and f"cancel('{eid}'" in yes.notice, yes
    assert len(jobs_world.sched.calls("sbatch")) == 1
    capped = await _submit(app2, command="sleep 70", envelope={"cap": 50}, confirm_spend=True)
    assert capped.phase in ("queued", "running"), capped
    assert batch.ledger_of(app2).envelope(eid)["cap"] == 50.0


@pytest.mark.slow
async def test_the_question_for_an_envelope_offered_again_rounds_its_cap_up(jobs_world):
    """`offer_again` said `fig(info.cap)`, rounded to the nearest: 133.3349 read 133.33. Red on 2816d9c."""
    from tests.test_batch_phase2a import _confirmed, _new_session, _submit

    await _confirmed(jobs_world.app, command="sleep 60", envelope={"cap": 133.3349})
    ask = await _submit(_new_session(jobs_world), command="sleep 70")
    assert ask.reason == "envelope_new_session" and " of 133.34 " in ask.notice and "133.33" not in ask.notice, ask


def _unreadable_hold(monkeypatch) -> None:
    """The ledger's own answer for a hold that is not finite (a job row an earlier version left), at the admission
    point only."""
    import math

    from hpc_bridge import ledger

    real = ledger.envelope_hold
    monkeypatch.setattr(ledger, "envelope_hold", lambda c, eid: (math.inf, real(c, eid)[1]))


@pytest.mark.slow
async def test_a_hold_the_ledger_cannot_read_answers_envelope_exhausted_in_words(jobs_world, monkeypatch):
    """The ledger fails closed (EnvelopeExhausted, held inf), and the answer says so in words — never a raise from
    `fig_up(inf)`. Red on 2816d9c (OverflowError)."""
    from tests.test_batch_phase2a import _confirmed, _submit

    first = await _confirmed(jobs_world.app, command="sleep 60", envelope={"cap": 10})
    _unreadable_hold(monkeypatch)
    out = await _submit(jobs_world.app, command="sleep 61", confirm_spend=True)
    assert out.phase == "needs_confirmation" and out.reason == "envelope_exhausted", out
    assert "cannot be read as a figure" in out.notice and f"cancel('{first.envelope.envelope_id}'" in out.notice
    assert "Nothing was submitted" in out.notice and len(jobs_world.sched.calls("sbatch")) == 1


@pytest.mark.slow
async def test_a_block_against_a_hold_the_ledger_cannot_read_is_answered_in_words(jobs_world, monkeypatch):
    """Block admission's answer: it had said "inf of 10 is held". Red on 2816d9c (the words)."""
    from hpc_bridge import server
    from tests.test_batch_phase2a import _confirmed

    await _confirmed(jobs_world.app, command="sleep 3600", envelope={"cap": 100})
    server._shape_runtime(jobs_world.app, "compute").user_endpoint_config["walltime"] = "01:00:00"   # a bounded cost
    _unreadable_hold(monkeypatch)
    st = await server._ensure_endpoint_up(jobs_world.app, "compute", confirm_spend=True, partition="main")
    assert st.status == "needs_confirmation" and "cannot be read as a figure" in (st.notice or ""), st
    assert "inf of" not in st.notice


@pytest.mark.slow
async def test_a_campaign_against_a_hold_the_ledger_cannot_read_is_answered_in_words(tmp_path, monkeypatch):
    """open_campaign's answer: it had said "inf of 1000 is held". Red on 2816d9c (the words)."""
    from tests.test_campaign_phase3a import _open, _opened, _world

    w = _world(tmp_path)
    await _opened(w.app, envelope={"deadline_hours": 24, "cap": 1000})
    _unreadable_hold(monkeypatch)
    out = await _open(w.app)
    assert out.phase == "needs_confirmation" and out.reason == "envelope_exhausted", out
    assert "cannot be read as a figure" in out.notice and "inf of" not in out.notice, out.notice


@pytest.mark.parametrize("v", [1e300, 1e10, "1e300"], ids=["1e300", "1e10", "'1e300'"])
def test_a_partition_figure_beyond_any_machine_is_dropped(v):
    """A billing weight of 1e300 priced a block at inf (`rate_of`), and cores or memory of 1e10 are no node's: read
    leniently, such a figure is dropped like any that is not usable (models._positive, above a billion). Red on
    2816d9c."""
    from hpc_bridge.models import PartitionShape

    p = PartitionShape(name="p", cores=v, memory_gb=v, min_charge_h=v, max_cores_per_job=v,
                       billing={"cpu": v, "node": 1.0})
    assert (p.cores, p.memory_gb, p.min_charge_h, p.max_cores_per_job) == (None,) * 4, p
    assert p.billing == {"node": 1.0}, p


@pytest.mark.parametrize("v", [1e300, 1e8], ids=["1e300", "1e8"])
async def test_run_batch_refuses_a_task_walltime_beyond_any_block(v):
    """A row's kill time goes into its wrapper as a whole number of seconds: 1e300 is no walltime. Red on 2816d9c."""
    from hpc_bridge import batch, server
    from tests.test_batch_phase1 import _batch_app

    app, _rt, runner = await _batch_app()
    out = await server._run_batch(app, command="echo {x}", rows=[{"x": 1}], task_walltime_s=v)
    assert out.phase == "refused" and "task_walltime_s" in (out.notice or "") and WALL_BOUND in out.notice, out
    assert runner.commands == [] and batch.ledger_of(app).batches() == []


async def test_open_campaign_refuses_a_task_walltime_beyond_any_block(tmp_path):
    from tests.test_campaign_phase3a import POOL, _open, _world

    w = _world(tmp_path)
    out = await _open(w.app, {**POOL, "task_walltime_s": 1e300}, envelope={"deadline_hours": 24, "cap": 1000},
                      confirm_spend=True)
    assert out.phase == "refused" and "task_walltime_s" in out.notice and WALL_BOUND in out.notice, out


async def test_with_the_registry_down_a_subject_is_told_to_connect_again_once_it_is_back(monkeypatch):
    """`purdue:anvil` may be a catalogued subject: the advice is main's — connect again once the registry is back —
    never list_facilities, which needs the same registry. Red on 2816d9c."""
    from hpc_bridge import binding, server
    from tests.test_failed_details import HOST, World, _app

    class _Down:
        async def get(self, machine_id):
            raise OSError("Search is down for maintenance")

    w, app = World(monkeypatch), _app()
    monkeypatch.setattr(binding, "make_catalog", lambda: _Down())
    res = await server._connect_facility(app, "purdue:anvil", ssh_host=HOST)
    assert res.phase == "failed" and "once the registry is back" in res.notice, res.notice
    assert "list_facilities" not in res.notice and w.probed == [] and w.built == []


@pytest.mark.parametrize("wait", [NAN, INF, 1e300, -INF], ids=["nan", "inf", "1e300", "-inf"])
async def test_a_node_tasks_poll_waits_a_bounded_time(monkeypatch, wait):
    """poll_task("hnd-….n"): `bound = float(wait or 0) + CALL_TIMEOUT_S` took NaN or inf as the exchange call's
    timeout; it is clamped as poll_task's own wait is (at most 600 s, NaN 0). Red on 2816d9c."""
    import math

    from hpc_bridge import swarm_nodes, swarm_sched
    from hpc_bridge.agents import Agent
    from hpc_bridge.profile import Profile
    from hpc_bridge.server import AppCtx
    from tests.fakes import FakeFacility

    seen: dict = {}

    class _Exchange:
        async def call(self, counterpart, op, args, *, timeout):
            seen.update(timeout=timeout, wait_s=args["wait_s"])
            return {"refused": "no such ticket"}

    monkeypatch.setattr(swarm_nodes, "exchange_of", lambda app: _Exchange())
    monkeypatch.setattr(swarm_nodes, "ensure_loop", lambda app: None)
    monkeypatch.setattr(swarm_nodes, "_check_handle",
                        lambda app, agent, h: ({}, {"id": "swm-0123456789ab"}, {"counterpart": "cp"}))
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    await swarm_nodes.poll(app, Agent(id="conv-1"), "hnd-0123456789ab.1", wait)
    assert math.isfinite(seen["timeout"]) and 0 < seen["timeout"] <= 600 + swarm_sched.CALL_TIMEOUT_S, seen
    assert 0 <= seen["wait_s"] <= 60, seen
