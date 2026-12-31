"""HPC_BRIDGE_ENVELOPE_MAX fails closed (spend follow-ups, 2026-12), each test written failing first against 49f542b.

A value set but unreadable — another unit (`100 SU`, `100 core-hours`), not a number, not above 0 — meant NO ceiling, and
nothing warned (`jobs._ceiling_env`, `swarm_sched.ceiling_refusal`): a user who set a ceiling believed they had one.

Now, while it is set but unreadable, every admission the ceiling governs is refused before anything is submitted or
recorded: a job's, a campaign's or a swarm's budget opened (asked for, said yes to, collected, submitted), a cap
changed, an envelope rebound at a new cap. The refusal names the variable, the value as given (`repr`, capped), why it
cannot be read, the forms the parser accepts (from the parser's own table) and the fix: set one of them, or unset it
for no ceiling. Unset or empty is no ceiling, as before.

What the ceiling never governed is unchanged: it bounds the SUM of open budgets, so only what adds to that sum (or
changes a cap) is checked. A job admitted into an envelope already open, an envelope rebound at its own cap,
ensure_endpoint_up's own spend question and run_shell are not refused.
"""
from __future__ import annotations

import re

import pytest

from hpc_bridge.ledger import LedgerError, unit_clash
from tests.fake_sched import FakeSched
from tests.support import node_block
from tests.test_batch_phase2a import _app, _confirmed, _new_session, _submit
from tests.test_batch_phase2a import pytestmark as _phase2a_marks

pytestmark = _phase2a_marks

VAR = "HPC_BRIDGE_ENVELOPE_MAX"
# set, but not a form the parser reads: each meant no ceiling before — or, the unit text that reduced to nothing ("s",
# "-", "_", "--s"; fix round 1), was read as N billing units
UNREADABLE = ["100 SU", "100 core-hours", "abc", "0", "-5", "nan", "inf", "100node-hours", "100 node-hours extra",
              "100 s", "100 -", "100 _", "100 --s"]


def _forms_named(notice: str) -> list[str]:
    """The ceiling's forms a refusal names, as written there: "N", "N node-hours", …"""
    return re.findall(r'"(N(?: [^"]+)?)"', notice)


def _refused_for(out, value: str) -> str:
    """`out` is the unreadable ceiling's refusal of `value`: it names the variable, the value as given, the fix and the
    accepted forms."""
    notice = out.notice or ""
    assert out.phase == "refused" and out.reason == "envelope_ceiling", out
    assert VAR in notice and repr(value[:60]) in notice, notice
    assert "unset" in notice and _forms_named(notice), notice
    return notice


def _envelopes(app) -> list[dict]:
    from hpc_bridge import ledger_session

    return ledger_session.ledger_of(app).envelopes()


@pytest.fixture
def world(tmp_path, monkeypatch):
    """Phase 2a's world: a facility whose login shape is this machine's bash, a fake Slurm on its PATH, a block a job of
    its own."""
    node_block.quick(monkeypatch, tmp_path)
    return _app(tmp_path, FakeSched(tmp_path / "sched", user="u")).test_world


# ---- the parser: what reads, what does not -----------------------------------------------------------------------------

@pytest.mark.parametrize("value,figure,unit", [
    ("100", 100.0, "billing units"),
    (" 100 ", 100.0, "billing units"),
    ("100 billing units", 100.0, "billing units"),
    ("100 billing-unit", 100.0, "billing units"),
    ("2.5 node-hours", 2.5, "node-hours"),
    ("2.5 node-hour", 2.5, "node-hours"),
    ("2.5 Node_Hours", 2.5, "node-hours"),
    ("2.5  nodehours", 2.5, "node-hours"),
    ("100\tnode-hours", 100.0, "node-hours"),                  # any whitespace between the figure and its unit
    ("100\tbilling units", 100.0, "billing units"),
])
def test_a_valid_ceiling_still_reads(monkeypatch, value, figure, unit):
    from hpc_bridge import governance

    monkeypatch.setenv(VAR, value)
    assert governance.ceiling() == figure and governance.ceiling_unit() == unit


@pytest.mark.parametrize("value", [None, "", "   "])
async def test_unset_or_empty_is_no_ceiling(world, monkeypatch, value):
    from hpc_bridge import governance

    if value is None:
        monkeypatch.delenv(VAR, raising=False)
    else:
        monkeypatch.setenv(VAR, value)
    assert governance.ceiling() is None
    out = await _confirmed(world.app, command="sleep 60", envelope={"cap": 10_000})   # any cap: nothing bounds it
    assert out.envelope.cap == 10_000


async def test_a_valid_ceiling_still_bounds_the_proposal(world, monkeypatch):
    monkeypatch.setenv(VAR, "10")
    assert (await _submit(world.app, command="sleep 60")).phase == "needs_confirmation"      # 4 fits under 10
    monkeypatch.setenv(VAR, "2")
    over = await _submit(world.app, command="sleep 60")
    assert over.phase == "refused" and over.reason == "envelope_ceiling" and "is 2 billing units" in over.notice


SERVERS = "HPC_BRIDGE_DAEMON_ENVELOPE_MAX"


@pytest.mark.parametrize("its", [VAR, SERVERS])
async def test_a_client_of_a_server_is_held_to_the_lower_of_its_ceiling_and_the_servers(world, monkeypatch, its):
    """The server's is this process's variable, or the one for every client of a daemon, as it stands at the call. A
    client raises it by nothing it says; it lowers it. All of them count the same open envelopes."""
    from hpc_bridge import governance
    from hpc_bridge.core import Core

    core = Core(world.app)
    given = {value: world.app.for_client(core.new_client(envelope_max=value))
             for value in (None, "", "2", "10", "5 node-hours", "100 SU")}
    assert governance.ceiling(given[""]) is None and governance.ceiling(given["10"]) == 10.0
    assert governance.ceiling_unit(given["5 node-hours"]) == "node-hours" != governance.ceiling_unit(given["2"])
    monkeypatch.setenv(its, "9")                      # set after they connected: read when it is asked for
    assert {v: governance.ceiling(app) for v, app in given.items() if v not in ("100 SU", "5 node-hours")} == {
        None: 9.0, "": 9.0, "2": 2.0, "10": 9.0}
    assert governance.ceiling() == governance.ceiling(world.app) == 9.0
    assert governance.ceiling_unreadable(given["100 SU"]) and governance.ceiling_unreadable(given["2"]) is None

    _refused_for(await _submit(given["100 SU"], command="sleep 60"), "100 SU")
    clash = await _submit(given["5 node-hours"], command="sleep 60", confirm_spend=True)
    assert clash.phase == "refused" and "count different units" in clash.notice, clash
    assert f"this client's {VAR} is 5 node-hours and its server's {its} is 9 billing units" in clash.notice, clash
    for value, held_to in (("2", f"{VAR} is 2"), ("10", f"{its} is 9"), ("", f"{its} is 9"), (None, f"{its} is 9")):
        over = await _submit(given[value], command="sleep 60", envelope={"cap": 9.5}, confirm_spend=True)
        assert (over.phase, over.reason) == ("refused", "envelope_ceiling") and held_to in over.notice, over
    await _confirmed(given[""], command="sleep 60", envelope={"cap": 8})
    full = await _submit(given["10"], command="sleep 61", envelope={"cap": 6}, confirm_spend=True)     # 8 of 9 is open
    assert (full.phase, full.reason) == ("refused", "envelope_ceiling") and f"{its} is 9" in full.notice, full
    assert governance._ceiling_unheld(given["10"], LedgerError("it is locked")).startswith(f"{its} is set, and the ledger")
    clash = unit_clash([], accounts=[""], unit="node-hours", ceiling_unit="billing units", ceiling=9.0)
    assert clash and "the operator's ceiling counts billing units" in clash and VAR not in clash, clash
    assert len(world.sched.calls("sbatch")) == 1


# ---- Jobs mode ---------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("value", UNREADABLE)
async def test_jobs_an_unreadable_ceiling_refuses_the_proposal(world, monkeypatch, value):
    monkeypatch.setenv(VAR, value)
    out = await _submit(world.app, command="sleep 60")
    notice = _refused_for(out, value)
    assert "Nothing was submitted" in notice, notice
    assert world.sched.calls("sbatch") == [] and _envelopes(world.app) == []
    assert world.app.jobs_proposals == {}                                    # no proposal recorded either


async def test_jobs_an_unreadable_ceiling_refuses_the_yes(world, monkeypatch):
    monkeypatch.setenv(VAR, "100 SU")
    out = await _submit(world.app, command="sleep 60", envelope={"cap": 50}, confirm_spend=True)
    _refused_for(out, "100 SU")
    assert world.sched.calls("sbatch") == [] and _envelopes(world.app) == []


async def test_jobs_an_unreadable_ceiling_refuses_a_new_cap_and_admits_within_the_open_envelope(world, monkeypatch):
    first = await _confirmed(world.app, command="sleep 60", envelope={"cap": 10})    # opened with no ceiling set
    eid = first.envelope.envelope_id
    monkeypatch.setenv(VAR, "100 SU")
    raised = await _submit(world.app, command="sleep 61", envelope={"cap": 50}, confirm_spend=True)
    _refused_for(raised, "100 SU")
    assert world.app.ledger.envelope(eid)["cap"] == 10.0 and len(world.sched.calls("sbatch")) == 1
    # a job that fits the envelope already open adds nothing to the sum the ceiling bounds: admitted, as before
    inside = await _submit(world.app, command="sleep 62")
    assert inside.phase in ("queued", "running"), inside
    assert len(world.sched.calls("sbatch")) == 2


async def test_jobs_an_unreadable_ceiling_refuses_a_rebind_at_a_new_cap_not_at_its_own(world, monkeypatch):
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 60", partition="main", envelope={"cap": 10})
    eid = out.envelope.envelope_id
    monkeypatch.setenv(VAR, "100 SU")
    app2 = _new_session(world)
    j = await server._submit_job(app2, command="sleep 60", partition="main", walltime="01:00:00",
                                 envelope={"cap": 1000}, confirm_spend=True)
    _refused_for(j, "100 SU")
    row = app2.ledger.envelope(eid)
    assert row["cap"] == 10.0 and row["approved_by"] == world.app.session_token, row
    # rebound at its own cap: the sum the ceiling bounds does not change, so it is not asked (as with a valid one)
    again = await server._submit_job(app2, command="sleep 60", partition="main", walltime="01:00:00",
                                     confirm_spend=True)
    assert again.phase in ("queued", "running"), again
    assert app2.ledger.envelope(eid)["approved_by"] == app2.session_token


@pytest.mark.parametrize("value", ["100 SU", "5"])     # unreadable; and a valid ceiling below the envelope's own cap
async def test_jobs_a_rebind_naming_its_own_cap_is_its_own_cap(world, monkeypatch, value):
    """A yes that names the envelope's own figure is a rebind at its own cap, as one that names none: the sum the
    ceiling bounds does not change, so it is not asked — one rule with this session's own envelope (`_submit_spec`
    asks only of a cap that differs)."""
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 60", partition="main", envelope={"cap": 10})
    eid = out.envelope.envelope_id
    monkeypatch.setenv(VAR, value)
    app2 = _new_session(world)
    j = await server._submit_job(app2, command="sleep 60", partition="main", walltime="01:00:00",
                                 envelope={"cap": 10}, confirm_spend=True)
    assert j.phase in ("queued", "running"), j
    row = app2.ledger.envelope(eid)
    assert row["approved_by"] == app2.session_token and row["cap"] == 10.0, row


@pytest.mark.parametrize("value", ["100 SU", "20"])    # unreadable; and a valid ceiling the new cap would pass
async def test_jobs_a_refused_cap_change_records_nothing(world, monkeypatch, value):
    """The ceiling's refusal of a new cap comes before anything is written: neither the yes's exclude_jobs nor another
    agent's yes is recorded (both were, before the cap was checked)."""
    from hpc_bridge import sched_jobs

    first = await _confirmed(world.app, command="sleep 60", envelope={"cap": 10})    # opened with no ceiling set
    eid = first.envelope.envelope_id
    agents = world.app.ledger.envelope(eid)["agents"]
    monkeypatch.setenv(VAR, value)
    out = await _submit(world.app, command="sleep 61", envelope={"cap": 50}, confirm_spend=True,
                        exclude_jobs=["424242"])
    assert out.phase == "refused" and out.reason == "envelope_ceiling", out
    assert "Nothing was submitted" in (out.notice or ""), out
    other = await sched_jobs.submit_job(world.app, command="sleep 62", partition="main", walltime="01:00:00",
                                        envelope={"cap": 50}, confirm_spend=True, exclude_jobs=["434343"],
                                        agent_id="agent-b")
    assert other.phase == "refused" and other.reason == "envelope_ceiling", other
    row = world.app.ledger.envelope(eid)
    assert world.app.ledger.excluded_jobs(eid) == [] and row["agents"] == agents, row
    assert row["cap"] == 10.0 and len(world.sched.calls("sbatch")) == 1


# ---- the message -------------------------------------------------------------------------------------------------------

async def test_the_refusal_names_every_form_the_parser_reads_and_only_those(world, monkeypatch):
    from hpc_bridge import governance, sched_channel

    monkeypatch.setenv(VAR, "100 SU")
    notice = _refused_for(await _submit(world.app, command="sleep 60"), "100 SU")
    assert "'SU'" in notice, notice                                          # why: the unit it does not read
    forms = _forms_named(notice)
    units = set()
    for form in forms:                                                       # every form it names reads…
        monkeypatch.setenv(VAR, form.replace("N", "7", 1))
        assert governance.ceiling() == 7.0, form
        units.add(governance.ceiling_unit())
    assert units == {sched_channel.UNIT, sched_channel.NODE_HOURS}, forms
    for written, _unit in governance.CEILING_FORMS:                                # …and every form the parser reads is named
        assert f"N {written}".strip() in forms, (written, forms)


@pytest.mark.parametrize("value,why", [("abc", "not a number"), ("0", "above 0"), ("-5", "above 0"),
                                       ("100 core-hours", "'core-hours'"), ("100 s", "'s'"), ("100 --s", "'--s'")])
async def test_the_refusal_says_why_the_value_cannot_be_read(world, monkeypatch, value, why):
    monkeypatch.setenv(VAR, value)
    notice = _refused_for(await _submit(world.app, command="sleep 60"), value)
    assert why in notice, notice


@pytest.mark.parametrize("value", ["inf", "Infinity", "1e400"])
async def test_an_infinite_figure_is_refused_as_not_finite(world, monkeypatch, value):
    """Read as no limit before; refused now — and the forms say why: N is a FINITE number above 0."""
    monkeypatch.setenv(VAR, value)
    notice = _refused_for(await _submit(world.app, command="sleep 60"), value)
    assert "finite number above 0" in notice and "where N is a finite number above 0" in notice, notice


async def test_a_long_value_is_quoted_capped(world, monkeypatch):
    value = "9" * 500 + " SU"
    monkeypatch.setenv(VAR, value)
    notice = _refused_for(await _submit(world.app, command="sleep 60"), value)
    assert "9" * 61 not in notice and len(notice) < 1200, notice


# ---- campaigns ---------------------------------------------------------------------------------------------------------

async def test_campaign_an_unreadable_ceiling_refuses_the_proposal_and_the_yes(tmp_path, monkeypatch):
    from tests.test_campaign_phase3a import _open, _world

    w = _world(tmp_path)
    monkeypatch.setenv(VAR, "100 core-hours")
    ask = await _open(w.app)
    assert "Nothing was opened" in _refused_for(ask, "100 core-hours")
    yes = await _open(w.app, envelope={"deadline_hours": 24, "cap": 1000}, confirm_spend=True)
    _refused_for(yes, "100 core-hours")
    from hpc_bridge import ledger_session

    assert _envelopes(w.app) == [] and ledger_session.ledger_of(w.app).campaigns() == [] and w.compute == []


async def test_campaign_an_unreadable_ceiling_refuses_a_rebind_at_a_new_cap(tmp_path, monkeypatch):
    from tests.test_campaign_phase3a import _new_app, _open, _opened, _world

    w = _world(tmp_path)
    first = await _opened(w.app, envelope={"deadline_hours": 24, "cap": 1000})
    eid = first.envelope.envelope_id
    monkeypatch.setenv(VAR, "100 SU")
    w2 = _new_app(w)
    out = await _open(w2.app, envelope={"deadline_hours": 24, "cap": 2000}, confirm_spend=True)
    _refused_for(out, "100 SU")
    assert w2.app.ledger.envelope(eid)["cap"] == 1000.0


# ---- swarms ------------------------------------------------------------------------------------------------------------

async def test_swarm_an_unreadable_ceiling_refuses_the_ask(tmp_path, monkeypatch):
    from tests.swarm_world import pbs_world
    from tests.test_swarm_phase2 import _fake_globus, _rows
    from tests.test_swarm_phase3 import _ask

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    monkeypatch.setenv(VAR, "100 SU")
    got = await _ask(w)
    assert "Nothing was recorded" in _refused_for(got, "100 SU")
    assert _rows("swarm") == [] and g.sign_ins == []


async def test_swarm_an_unreadable_ceiling_refuses_the_collect(tmp_path, monkeypatch):
    from tests.swarm_world import pbs_world
    from tests.test_swarm_phase2 import COORD, _fake_globus, _user_confirms
    from tests.test_swarm_phase3 import _as, _ask, _qsubs

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    ask = await _ask(w)                                                      # no ceiling set when it was asked for
    assert ask.phase == "needs_confirmation", ask
    assert _user_confirms(g, ask.swarm.swarm_id).ok
    monkeypatch.setenv(VAR, "100 SU")
    out = await _as(w.app, COORD, "open_swarm", swarm_id=ask.swarm.swarm_id)
    _refused_for(out, "100 SU")
    assert _qsubs(w) == []


async def test_swarm_an_unreadable_ceiling_refuses_the_submit_of_a_swarm_already_open(tmp_path, monkeypatch):
    """Its submit retried after its counterpart's install outlived the first collect: the envelope is opened then, in
    the ledger's own transaction, where an unreadable ceiling had been read as none."""
    from tests.swarm_world import pbs_world
    from tests.test_swarm_laydown import _confirmed as _swarm_confirmed
    from tests.test_swarm_laydown import _install_runs_long
    from tests.test_swarm_phase2 import COORD, _fake_globus, _ledger
    from tests.test_swarm_phase3 import _as

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _swarm_confirmed(w, g)
    late = _install_runs_long(w, monkeypatch)
    first = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert first.phase == "open" and first.job is None, first               # open, its submit claimable again
    monkeypatch.setenv(VAR, "100 SU")
    late[0].answer()
    second = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    notice = _refused_for(second, "100 SU")
    assert w.sched.calls("qsub") == []
    assert [e for e in _ledger().envelopes() if e["state"] != "closed"] == []
    # not closed: the user's confirmation is not used up; collected again once the value reads (the restart)
    assert f'open_swarm(swarm_id="{sid}")' in notice, notice
    assert _ledger().swarm(sid)["state"] == "open"
    monkeypatch.delenv(VAR)
    third = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert third.phase == "open" and third.job is not None, third
    assert len(w.sched.calls("qsub")) == 1


async def test_swarm_an_unreadable_ceiling_lays_nothing_down_before_it_refuses(tmp_path, monkeypatch):
    """An open swarm whose submit has not begun (the collect that opened it ended there): the unreadable value is
    refused before the submit is claimed — nothing laid down on the login node, nothing submitted — and the swarm
    stays open, collected again after the restart."""
    from tests.swarm_world import pbs_world
    from tests.test_swarm_laydown import _confirmed as _swarm_confirmed
    from tests.test_swarm_laydown import _installs
    from tests.test_swarm_phase2 import COORD, _fake_globus, _ledger
    from tests.test_swarm_phase3 import _as

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _swarm_confirmed(w, g)
    _ledger().open_swarm(sid)                                                # opened; its submit never began
    monkeypatch.setenv(VAR, "100 SU")
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    notice = _refused_for(out, "100 SU")
    assert _installs(w) == 0 and w.sched.calls("qsub") == [], w.login.commands
    row = _ledger().swarm(sid)
    assert row["state"] == "open" and not row.get("job_id"), row
    assert f'open_swarm(swarm_id="{sid}")' in notice and "restart" in notice, notice
    monkeypatch.delenv(VAR)
    again = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert again.phase == "open" and again.job is not None, again
    assert _installs(w) == 1 and len(w.sched.calls("qsub")) == 1


# ---- the single agent's path: the free login shape is not governed, its billed block is ------------------------------------------------------------------------------------

async def test_a_compute_block_is_governed_by_the_ceiling_and_the_login_shape_is_not(world, monkeypatch):
    """One spend system, step 4: a compute block is a reservation like any other, so a ceiling that cannot be read
    refuses its yes (it had been passed by), and the question says so first."""
    from hpc_bridge import server

    monkeypatch.setenv(VAR, "100 SU")
    sh = await server._run_shell(world.app, "echo hi", shape="login", agent_call=True)
    assert sh.phase == "complete" and VAR not in (sh.notice or ""), sh
    ask = await server._ensure_endpoint_up(world.app, "compute", partition="main")
    assert ask.status == "needs_confirmation" and VAR in (ask.notice or ""), ask
    no = await server._ensure_endpoint_up(world.app, "compute", partition="main", confirm_spend=True)
    assert (no.status, no.reason) == ("refused", "envelope_ceiling") and VAR in (no.notice or ""), no
    rt = world.app.shapes.get("compute")
    assert rt is None or not rt.spend_confirmed
