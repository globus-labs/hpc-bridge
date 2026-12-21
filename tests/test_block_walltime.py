"""`walltime=` on ensure_endpoint_up (vault `Planned/Next priorities 2026-10.md`, item 4): the agent asks for a block of
the length the work needs, as it asks for a partition, an account or a size.

A user on ALCF Crux's personal route (2026-12-10) needed blocks longer than its `00:30:00` default and had no way to
ask: every block got the registry's (or the facility details') walltime. Now:

- `walltime="HH:MM:SS"` (hours may pass 24; `H:MM:SS` is taken and said as `HH:MM:SS`), more than zero; anything else
  is refused before anything is set, the format shown.
- It is a term like the partition: the terms show it and where it came from (`walltime_source`), the worst case counts
  it, it persists for the session (a stop included), and a change on a confirmed block is a different block — spend is
  asked again unless the call carries confirm_spend=True; refused while work of ours holds the block.
- The SSH (personal) route sends it in hpc-bridge's own provider config; a facility endpoint sends it under its
  template's own name for it (`key_map`), and where its template does not take one the request is refused, saying the
  facility's template fixes it — never silently dropped. A walltime the facility's own scheduler_options set stands
  over the config's, so walltime= is refused there too.
- hpc-bridge knows no queue's walltime limit: the scheduler refuses an over-long block, and the REJECTED answer names
  the walltime it was submitted with.
"""
from __future__ import annotations

import pytest

from hpc_bridge import connect, server
from hpc_bridge.config import TASK_CEILING_MARGIN_S
from hpc_bridge.server import _ensure_endpoint_up, _run_shell, _stop_endpoint
from tests.fakes import fake_mep_entry
from tests.test_batch_phase2a import _confirmed, world  # noqa: F401 - the envelope world: a pytest fixture, by name
from tests.test_batch_phase2a_r1 import _capture_provision
from tests.test_mep_server import DELTA_SCHEMA, _Meta, _Templated
from tests.test_rejected_words import _SLURM, _refusing, _ssh_app, _task_failure
from tests.test_remote_facility import _render
from tests.test_resource_requests import _app, _compute
from tests.test_server import _FakeRunner, _Res
from tests.test_spend_terms import _mep_app


def _ceilings(app) -> list:
    """The task ceiling (`walltime=`) every runner the server builds is given."""
    seen: list = []
    build = app.runner_factory

    def factory(eid, user_endpoint_config=None, **kw):
        seen.append(kw.get("walltime"))
        return build(eid, user_endpoint_config=user_endpoint_config, **kw)

    app.runner_factory = factory
    return seen


# ---- the personal (SSH) route: hpc-bridge's own provider config -------------------------------------------------------

async def test_walltime_is_the_ssh_blocks_walltime_in_its_terms_its_provider_config_and_its_task_ceiling():
    app = _app()
    ceilings = _ceilings(app)
    ask = await _ensure_endpoint_up(app, shape="compute", walltime="02:00:00")
    assert ask.status == "needs_confirmation" and app.built == []          # a term: nothing started by naming it
    assert (ask.block.walltime, ask.block.walltime_source) == ("02:00:00", "this_call")
    # the worst case counts the walltime and the 3 min a facility may bill past it (the charge allowance)
    assert ("for up to 02:00:00 (set by this call; at most 2.05 node-hours: the walltime and 3 min a facility may bill "
            "past it" in ask.notice)
    up = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    assert up.status == "up" and (up.block.walltime, up.block.walltime_source) == ("02:00:00", "earlier_call")
    sent = app.built[-1]
    assert sent["walltime"] == "02:00:00"
    # hpc-bridge's own template renders it into the block's provider (the endpoint manager's render, mirrored)
    template, _defaults = app.facility.config_template(app.profile)
    assert _render(template, sent)["engine"]["provider"]["walltime"] == "02:00:00"
    # the runner's per-task ceiling is the new block's walltime less the margin, not the profile's 00:30:00
    assert ceilings[-1] == 7200 - TASK_CEILING_MARGIN_S


@pytest.mark.parametrize(("walltime", "node_hours", "charge", "basis"), [
    (None, 0.55, 4.4, "8 cores × 0.55 h"),               # the route's default, 00:30:00, + the 3 min allowance
    ("02:00:00", 2.05, 16.4, "8 cores × 2.05 h"),
    ("48:00:00", 48.05, 384.4, "8 cores × 48.05 h"),     # hours past 24
])
async def test_the_worst_case_counts_the_chosen_walltime(walltime, node_hours, charge, basis):
    app = _app()
    b = (await _ensure_endpoint_up(app, shape="compute", walltime=walltime)).block
    assert (b.max_node_hours, b.max_charge, b.charge_basis) == (node_hours, charge, basis)
    assert b.walltime_source == ("default" if walltime is None else "this_call")


async def test_h_mm_ss_is_taken_as_hh_mm_ss_and_naming_the_same_walltime_again_is_no_switch():
    app = _app()
    up = await _ensure_endpoint_up(app, shape="compute", walltime="2:00:00", confirm_spend=True)
    assert up.status == "up" and up.block.walltime == "02:00:00" and app.built[-1]["walltime"] == "02:00:00"
    same = await _ensure_endpoint_up(app, shape="compute", walltime="02:00:00")
    assert same.status == "up" and app.shapes["compute"].spend_confirmed and len(app.built) == 1


async def test_the_same_walltime_spelled_otherwise_than_the_facilitys_default_is_no_switch():
    """Review of #319, item 2: a facility's default walltime is its own text (details=: "1:00:00", Slurm's
    "1-00:00:00"); naming the same length as HH:MM:SS on a confirmed block had dropped the confirmation and asked for
    a new block. The same length is the same block: no switch, and the session keeps the config's own spelling."""
    for default, named in (("1:00:00", "01:00:00"), ("1-00:00:00", "24:00:00")):
        app = _app(walltime=default)
        up = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
        assert up.status == "up" and app.shapes["compute"].spend_confirmed, up.notice
        same = await _ensure_endpoint_up(app, shape="compute", walltime=named)
        assert same.status == "up" and app.shapes["compute"].spend_confirmed and len(app.built) == 1, same.notice
        assert _compute(app)["walltime"] == default and app.compute_choice["walltime"] == default


@pytest.mark.parametrize("bad", ["2h", "120", "1:30", "00:60:00", "01:00:60", "1:2:3", "00:00:00", "-1:00:00",
                                 "1-00:00:00", " 01:00:00", "01:00:00\n", "01:00:00:00", "",
                                 # review of #319, item 1: parsl writes Slurm's --time in whole minutes, rounded
                                 # down — under a minute is --time=0, which Slurm reads as NO limit; seconds are lost
                                 "00:00:30", "00:00:59", "01:30:45"])
async def test_a_walltime_not_in_hh_mm_ss_is_refused_with_the_format_and_nothing_set(bad):
    app = _app()
    await _ensure_endpoint_up(app, shape="compute")
    before = (dict(_compute(app)), dict(app.compute_choice))
    res = await _ensure_endpoint_up(app, shape="compute", walltime=bad, confirm_spend=True)
    assert f"invalid walltime {bad!r}" in res.notice and "HH:MM:SS" in res.notice and "48:00:00" in res.notice
    assert res.status == "needs_confirmation"                               # the standing state, never a `down`
    assert (dict(_compute(app)), dict(app.compute_choice)) == before and app.built == []


async def test_the_login_shape_has_no_walltime_and_says_it_ignored_one():
    app = _app()
    res = await _ensure_endpoint_up(app, shape="login", walltime="02:00:00")
    assert "ignored walltime='02:00:00'" in res.notice and "walltime" not in app.compute_choice


async def test_a_walltime_the_facilitys_own_scheduler_options_set_refuses_walltime():
    # parsl writes its own --time before the template's scheduler_options lines: the facility's line stands
    app = _app(scheduler_options="#SBATCH --time=00:20:00")
    res = await _ensure_endpoint_up(app, shape="compute", walltime="02:00:00", confirm_spend=True)
    assert "this facility's own scheduler_options set the block's walltime (00:20:00)" in res.notice
    assert "Nothing in this call was set or started: leave walltime= out" in res.notice
    assert "walltime" not in app.compute_choice and app.built == []


# ---- a term switch ----------------------------------------------------------------------------------------------------

async def test_a_walltime_change_on_a_confirmed_block_is_a_new_block_asked_again():
    app = _app()
    await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    assert app.built[-1]["walltime"] == "00:30:00"
    switched = await _ensure_endpoint_up(app, shape="compute", walltime="01:00:00")
    assert switched.status == "needs_confirmation" and not app.shapes["compute"].spend_confirmed
    assert switched.block.walltime == "01:00:00" and len(app.built) == 1        # nothing built for it yet
    assert "the partition, account or walltime has changed since spend was confirmed" in switched.notice
    assert "(the earlier confirmation covered only the one on partition 'shared', walltime 00:30:00)" in switched.notice
    yes = await _ensure_endpoint_up(app, shape="compute", walltime="01:00:00", confirm_spend=True)
    assert yes.status == "up" and app.built[-1]["walltime"] == "01:00:00"
    # changed and confirmed in one call: the receipt says what the confirmation is for
    again = await _ensure_endpoint_up(app, shape="compute", walltime="03:00:00", confirm_spend=True)
    assert again.status == "up" and app.built[-1]["walltime"] == "03:00:00"
    assert ("This confirmation is for a new block: the partition, account or walltime changed from partition "
            "'shared', walltime 01:00:00.") in again.notice
    # away and back: the terms the confirmation covered, said as such
    await _ensure_endpoint_up(app, shape="compute", walltime="04:00:00")
    back = await _ensure_endpoint_up(app, shape="compute", walltime="03:00:00")
    assert ("a partition, account or walltime switch dropped the confirmation, and the terms are back to the ones it "
            "covered (partition 'shared', walltime 03:00:00)") in back.notice


async def test_a_walltime_change_is_refused_while_a_task_runs_on_the_block():
    app = _app()
    runner = _FakeRunner("fake-eid", _Res(0, "", ""), pending=True)
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    assert (await _run_shell(app, "sleep 999")).phase == "running"
    res = await _ensure_endpoint_up(app, shape="compute", walltime="02:00:00", confirm_spend=True)
    assert "can't change walltime to '02:00:00': a task is still running" in res.notice
    rt = app.shapes["compute"]
    assert rt.user_endpoint_config["walltime"] == "00:30:00" and "walltime" not in app.compute_choice
    assert rt.runner is runner and not runner.closed and rt.spend_confirmed


async def test_a_batch_derived_block_keeps_the_sessions_walltime():
    from tests.test_batch_sizing import _canary, _measure, _run, _sized_app

    app = _sized_app(_canary(_measure(cpus=9, cpu_ids=tuple(range(9)), workers=5, mem_limit_mb=8192)))
    await _ensure_endpoint_up(app, shape="compute", walltime="02:00:00")
    asked = await _run(app, n=10, cores=2, memory_gb=1.5, concurrency=4)
    assert asked.phase == "needs_confirmation" and asked.block.walltime == "02:00:00", asked
    await _run(app, n=10, cores=2, memory_gb=1.5, concurrency=4, confirm_spend=True)
    assert app.built and app.built[-1]["walltime"] == "02:00:00" and app.built[-1]["cores_per_node"] == 9


@pytest.mark.slow
async def test_a_block_confirmed_inside_an_envelope_is_reserved_for_the_walltime_this_call_names(world, monkeypatch):  # noqa: F811 - the fixture
    await _confirmed(world.app, command="sleep 60", envelope={"cap": 100})
    rt = server._shape_runtime(world.app, "compute")
    rt.user_endpoint_config["walltime"] = "01:00:00"
    seen = await _capture_provision(monkeypatch, world.app)
    await server._ensure_endpoint_up(world.app, "compute", confirm_spend=True, partition="main", walltime="03:00:00")
    # `main`: whole nodes of 4 cores at 1 billing unit each — 4 an hour, so 12 for the three hours asked (not 4)
    assert seen["pool"] and max(seen["pool"]) >= 12.0 - 1e-6, seen


# ---- persists for the session -----------------------------------------------------------------------------------------

async def test_the_walltime_persists_for_the_session_a_stop_included(monkeypatch):
    app, _ = await _mep_app(monkeypatch)
    await _ensure_endpoint_up(app, shape="compute", walltime="04:00:00", confirm_spend=True)
    assert app.built[-1]["walltime"] == "04:00:00"
    await _stop_endpoint(app)
    assert "compute" not in app.shapes
    res = await _ensure_endpoint_up(app, shape="compute")
    assert (res.block.walltime, res.block.walltime_source) == ("04:00:00", "earlier_call")
    assert "for up to 04:00:00 (chosen earlier this session" in res.notice
    # connect_facility's statement of the next block's terms reads the same seed
    assert connect._next_block_terms(app).walltime == "04:00:00"


# ---- a facility's own endpoint: its template's keys ------------------------------------------------------------------

async def test_a_facility_endpoint_takes_the_walltime_under_its_templates_name(monkeypatch):
    schema = {"type": "object", "additionalProperties": False,
              "properties": {k: {} for k in ("ACCOUNT_ID", "partition", "WALL_TIME", "worker_init", "nodes_per_block",
                                             "init_blocks", "max_blocks")}}
    monkeypatch.setattr("tests.test_spend_terms._Status", lambda: _Meta(schema))
    entry = fake_mep_entry(id="nesi", account_required=True,
                           compute={"scheduler": "slurm", "interface": "ib0", "env_setup": "true",
                                    "scratch_root": "$HOME/.hpc-bridge",
                                    "key_map": {"account": "ACCOUNT_ID", "walltime": "WALL_TIME"}},
                           defaults={"partition": "main", "walltime": "00:15:00", "init_blocks": 1})
    app, connected = await _mep_app(monkeypatch, entry)
    assert connected.block.walltime == "00:15:00"
    res = await _ensure_endpoint_up(app, shape="compute", account="nesi00001", walltime="01:30:00", confirm_spend=True)
    assert res.status == "up" and (res.block.walltime, res.block.walltime_source) == ("01:30:00", "this_call")
    assert res.block.max_node_hours == 1.55   # 1.5 h + the 3 min a facility may bill past it
    assert app.built[-1]["WALL_TIME"] == "01:30:00" and "walltime" not in app.built[-1]


@pytest.mark.parametrize("client", [
    # a permissive schema whose published template fixes its own walltime (renders no `walltime`)
    lambda: _Templated(DELTA_SCHEMA, 'provider:\n  partition: {{ partition }}\n  walltime: "00:15:00"\n'),
    # a strict schema with no walltime in it: dropped at the wire
    lambda: _Meta({"type": "object", "additionalProperties": False,
                   "properties": {k: {} for k in ("partition", "account", "worker_init", "init_blocks")}}),
], ids=["template-fixes-it", "strict-schema-lacks-it"])
async def test_a_facility_endpoint_whose_template_takes_no_walltime_refuses_walltime(monkeypatch, client):
    monkeypatch.setattr("tests.test_spend_terms._Status", client)
    app, _ = await _mep_app(monkeypatch)
    res = await _ensure_endpoint_up(app, shape="compute", walltime="04:00:00", confirm_spend=True)
    assert ("this facility's endpoint fixes the block's walltime: its published template has no `walltime` setting, "
            "so walltime='04:00:00' would be dropped on the way") in res.notice
    assert "Nothing in this call was set or started: leave walltime= out" in res.notice
    assert res.status == "needs_confirmation" and app.built == [] and "walltime" not in app.compute_choice


# ---- an over-long block: the scheduler refuses it -------------------------------------------------------------------

_TIME_LIMIT = ("sbatch: error: Batch job submission failed: Requested time limit is invalid (missing or exceeds some "
               "limit)")
TOO_LONG = _task_failure(f"{_SLURM}; recode=1, stdout=, stderr={_TIME_LIMIT}\n")


async def test_a_walltime_the_scheduler_refuses_is_named_in_the_rejection_and_its_re_ask(monkeypatch):
    monkeypatch.setenv("HPC_BRIDGE_RELEASE_BACKOFF_S", "0")
    app = _ssh_app()
    _refusing(app, TOO_LONG)
    res = await _ensure_endpoint_up(app, partition="debug", walltime="48:00:00", confirm_spend=True)
    assert res.status == "down" and res.notice.startswith(
        "the scheduler REJECTED the block submission (submitted on partition 'debug', no account named, walltime "
        "48:00:00). Its reply")
    assert "Requested time limit is invalid" in res.notice
    # the same terms again: the re-ask says the scheduler refuses them
    same = await _ensure_endpoint_up(app, walltime="48:00:00")
    assert "Confirming the same terms again repeats a request the scheduler refuses" in same.notice
    # a shorter walltime is other terms: never "the same terms"
    shorter = await _ensure_endpoint_up(app, walltime="01:00:00")
    assert shorter.status == "needs_confirmation" and "repeats a request the scheduler refuses" not in shorter.notice
    assert "The partition, account or walltime has changed since." in shorter.notice


async def test_back_on_a_rejected_walltime_spelled_otherwise_the_re_ask_says_it_repeats_the_refusal(monkeypatch):
    """Review of #319, round 2: whether the scheduler would refuse the same request again is a question of length, not
    spelling — a details= default "1:00:00", REJECTED, then 02:00:00 and back as 01:00:00, had said "changed since"."""
    monkeypatch.setenv("HPC_BRIDGE_RELEASE_BACKOFF_S", "0")
    app = _ssh_app()
    _refusing(app, TOO_LONG)
    server._shape_runtime(app, "compute").user_endpoint_config["walltime"] = "1:00:00"   # a details= default's text
    first = await _ensure_endpoint_up(app, partition="debug", confirm_spend=True)
    assert first.status == "down" and "REJECTED" in first.notice
    await _ensure_endpoint_up(app, walltime="02:00:00")
    back = await _ensure_endpoint_up(app, walltime="01:00:00")
    assert "Confirming the same terms again repeats a request the scheduler refuses" in back.notice, back.notice
    assert "has changed since" not in back.notice
