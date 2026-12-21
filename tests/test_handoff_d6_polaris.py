"""D6 lifted where proven (vault `Planned/Batch and swarm execution.md` §8, §12 D6; `Reference/Batch spikes Polaris
2026-11-30.md`).

The user's decision of 2026-11-30, after the Polaris spikes: on a facility multi-user endpoint a handoff pool with
min_blocks >= 1 is allowed ONLY where the endpoint's published template fixes its user endpoint's idle exit — a whole
`idle_heartbeats_soft` above 0, at a known heartbeat (the template's literal, or the engine's 30 s where it sets none).
Spike S3c showed such a pool's block ending with its user endpoint about 6 min after the last result (Polaris: 10
heartbeats × 30 s; observed 324–351 s). Everywhere else the pool is still refused (`mep_min_blocks`), and the refusal no
longer says "until S3". SSH is unchanged.

The bound (fix round 1): that idle exit is the USUAL end, not a sure one. In globus-compute-endpoint's interchange the
task and result counts are locals of `_main_loop`, which `start()` re-enters after any quiesce (one failed heartbeat
publish); after that the soft count never runs and only `idle_heartbeats_hard` (Polaris: 48 h) ends the user endpoint.
Parsl's strategy never starts a block to keep min_blocks without work (case 1a), so a held block ends at the latest at
its own walltime. The terms count each held block for a full walltime after the last result.

Written failing first: commit 1d2274a held the tail to (soft + 2) heartbeats and read the idle keys at any indentation
and in any branch, so the bound, the branch, the indentation, the heartbeat-floor and the refusal-reason tests here are
red there; the build makes them green. The world is test_handoff_phase2b's (a canary that runs under bash with a block's
environment), bound to the REAL Polaris template and schema (`tests/mep_fixtures/polaris-2026-11-30.json`: S3b's free
metadata read of 2026-11-30).
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from tests.test_handoff_phase2b import (
    FAKE_SCHEMA,
    FAKE_TEMPLATE,
    LOAM_UEC,
    _export,
    _mep_app,
    _pbs_entry,
    _sent,
    _ssh_app,
    _yes,
)

POLARIS = json.loads((Path(__file__).resolve().parent / "mep_fixtures" / "polaris-2026-11-30.json").read_text())
REAL_TEMPLATE: str = POLARIS["user_config_template"]
REAL_SCHEMA: dict = POLARIS["user_config_schema"]
SOFT_LINE = "idle_heartbeats_soft: 10\n"
ENGINE_LINE = "engine:\n"
WALL_H = 15 / 60   # LOAM_UEC's walltime


def test_the_fixture_is_the_polaris_template_s3b_read():
    """What the rest stands on: Polaris fixes its user endpoint's idle exit (a literal 10 heartbeats at the top level, no
    heartbeat_period: the engine's 30 s) and renders min_blocks with a default of 0; the schema lists IDLE_SOFT, which
    the template ignores."""
    assert POLARIS["uuid"] == "9a947ba5-f537-4681-acf3-cc66485aadec"
    assert REAL_TEMPLATE.count(SOFT_LINE) == 1 and f"\n{SOFT_LINE}" in REAL_TEMPLATE
    assert "heartbeat_period" not in REAL_TEMPLATE and REAL_TEMPLATE.count(ENGINE_LINE) == 1
    assert "min_blocks: {{ min_blocks | default(0) }}" in REAL_TEMPLATE
    assert "IDLE_SOFT" in REAL_SCHEMA["properties"] and "IDLE_SOFT" not in REAL_TEMPLATE


async def _polaris(tmp_path, monkeypatch, template: str = REAL_TEMPLATE, schema: dict | None = None, entry=None):
    return await _mep_app(tmp_path, monkeypatch, template=template, schema=REAL_SCHEMA if schema is None else schema,
                          entry=entry)


def _exit_step(rel) -> str:
    steps = [s for s in rel.steps if "user endpoint" in s and "exits" in s and "last result" in s]
    assert steps, rel.steps
    return steps[0]


# ---- lifted: the bound, modelled ---------------------------------------------------------------------------------------

@pytest.mark.slow
@pytest.mark.parametrize("held", [1, 2])
async def test_the_terms_cover_each_held_block_billing_to_its_walltime_after_the_last_result(tmp_path, monkeypatch,
                                                                                            held):
    """The model: the same pool with min_blocks 0 releases its blocks after the last result; with min_blocks `held`,
    each held block may outlive it — the user endpoint's idle exit lost (its soft count restarts with `_main_loop` after
    a quiesce, leaving only the 48 h hard limit) — and bills on until its own walltime ends; parsl starts none again
    without work. So the held pool's terms are at least the free pool's plus `held` blocks × a full walltime, and the
    canary (this very config) counts each of its blocks for a full walltime."""
    app = await _polaris(tmp_path, monkeypatch)
    free = await _export(app, LOAM_UEC)
    out = await _export(app, {**LOAM_UEC, "min_blocks": held})
    assert free.phase == out.phase == "needs_confirmation", (free, out)
    assert out.user_endpoint_config["min_blocks"] == held and out.terms.min_blocks == held, out
    t = out.terms
    held_after = held * t.rate * WALL_H
    assert t.worst_case >= free.terms.worst_case + held_after - 1e-4, (t.worst_case, free.terms.worst_case, held_after)
    assert t.canary_worst_case >= max(1, held) * t.rate * WALL_H - 1e-4, t
    # the idle exit is said as the usual end, the walltime as the sure one
    assert "usually" in t.basis and "6 min" in t.basis and "walltime" in t.basis and "last result" in t.basis, t.basis
    assert t.basis in (out.notice or ""), out.notice
    assert _sent(app) == [] and app.runners.built == [], "the ask sends nothing"


@pytest.mark.parametrize("minimum_h", [0.2, 1.0], ids=["below_walltime", "above_walltime"])
async def test_a_held_block_after_the_last_result_is_charged_at_least_the_queues_minimum(tmp_path, monkeypatch,
                                                                                       minimum_h):
    """With a minimum charge per block, a held block bills its full walltime or the minimum, whichever is more."""
    entry = _pbs_entry(defaults={"partition": "debug", "walltime": "00:15:00", "max_blocks": 1,
                                 "partitions": [{"name": "debug", "kind": "whole_node", "cores": 4,
                                                 "billing": {"node": 1.0}, "min_charge_h": minimum_h}]})
    app = await _polaris(tmp_path, monkeypatch, entry=entry)
    free = await _export(app, LOAM_UEC)
    out = await _export(app, {**LOAM_UEC, "min_blocks": 1})
    assert out.phase == "needs_confirmation" and out.terms.min_charge_h == minimum_h, out
    t = out.terms
    assert t.worst_case >= free.terms.worst_case + t.rate * max(WALL_H, minimum_h) - 1e-4, (t, free.terms)


# ---- lifted: reading the idle exit -------------------------------------------------------------------------------------

@pytest.mark.slow
async def test_the_templates_own_heartbeat_moves_the_usual_end_not_the_bound(tmp_path, monkeypatch):
    app30 = await _polaris(tmp_path / "a", monkeypatch)
    at30 = await _export(app30, {**LOAM_UEC, "min_blocks": 1})
    app60 = await _polaris(tmp_path / "b", monkeypatch,
                           template=REAL_TEMPLATE.replace(SOFT_LINE, SOFT_LINE + "heartbeat_period: 60\n"))
    at60 = await _export(app60, {**LOAM_UEC, "min_blocks": 1})
    assert at60.phase == "needs_confirmation", at60
    assert at60.terms.worst_case == at30.terms.worst_case, (at60.terms, at30.terms)
    assert "12 min" in at60.terms.basis and "6 min" in at30.terms.basis, (at60.terms.basis, at30.terms.basis)


@pytest.mark.slow
async def test_the_endpoint_heartbeat_has_the_engines_5_s_floor(tmp_path, monkeypatch):
    app = await _polaris(tmp_path, monkeypatch,
                         template=REAL_TEMPLATE.replace(SOFT_LINE, SOFT_LINE + "heartbeat_period: 1\n"))
    _ask, out = await _yes(app, {**LOAM_UEC, "min_blocks": 1})
    assert out.phase == "exported", out
    rel = out.record.release
    assert rel.uep_idle_exit_s == 50, rel                     # 10 heartbeats of 5 s, never of 1 s
    assert "about 1 min" in _exit_step(rel), rel.steps        # (10 + 2) × 5 s


@pytest.mark.slow
async def test_an_indented_heartbeat_period_is_the_executors_not_the_endpoints(tmp_path, monkeypatch):
    """`heartbeat_period: 5` under `engine:` is HTEX's own; the user endpoint keeps its 30 s."""
    app = await _polaris(tmp_path, monkeypatch,
                         template=REAL_TEMPLATE.replace(ENGINE_LINE, ENGINE_LINE + "  heartbeat_period: 5\n"))
    _ask, out = await _yes(app, {**LOAM_UEC, "min_blocks": 1})
    assert out.phase == "exported", out
    rel = out.record.release
    assert rel.uep_idle_exit_s == 300 and "about 6 min" in _exit_step(rel), rel


@pytest.mark.slow
async def test_an_idle_key_in_a_branch_the_config_is_known_to_take_is_read(tmp_path, monkeypatch):
    template = REAL_TEMPLATE.replace(SOFT_LINE, "{% if account is defined %}\n" + SOFT_LINE + "{% endif %}\n")
    app = await _polaris(tmp_path, monkeypatch, template=template)
    out = await _export(app, {**LOAM_UEC, "min_blocks": 1})
    assert out.phase == "needs_confirmation" and "6 min" in out.terms.basis, out


@pytest.mark.slow
async def test_a_rendered_idle_soft_is_read_from_the_config_and_a_0_is_refused(tmp_path, monkeypatch):
    template = REAL_TEMPLATE.replace(SOFT_LINE, "idle_heartbeats_soft: {{ IDLE_SOFT | default(10) }}\n")
    app = await _polaris(tmp_path, monkeypatch, template=template)
    dflt = await _export(app, {**LOAM_UEC, "min_blocks": 1})
    assert dflt.phase == "needs_confirmation", dflt
    assert "usually" in dflt.terms.basis and "about 6 min" in dflt.terms.basis, dflt.terms.basis
    twenty = await _export(app, {**LOAM_UEC, "min_blocks": 1, "IDLE_SOFT": 20})
    assert twenty.phase == "needs_confirmation" and "about 11 min" in twenty.terms.basis, twenty
    assert twenty.terms.worst_case == dflt.terms.worst_case, "the usual end never moves the bound"
    zero = await _export(app, {**LOAM_UEC, "min_blocks": 1, "IDLE_SOFT": 0}, confirm_spend=True)
    assert zero.phase == "refused" and zero.reason == "mep_min_blocks", zero
    assert app.runners.built == []


async def test_d6_lifted_refuses_min_blocks_above_max_blocks(tmp_path, monkeypatch):
    """A minimum above the maximum is a pool the terms' max_blocks would not describe — refused by name, as
    init_blocks above max_blocks is."""
    app = await _polaris(tmp_path, monkeypatch)
    for confirm in (False, True):
        out = await _export(app, {**LOAM_UEC, "min_blocks": 3, "max_blocks": 2}, confirm_spend=confirm)
        assert out.phase == "refused" and out.reason == "invalid", out
        assert "min_blocks 3" in (out.notice or "") and "max_blocks 2" in (out.notice or ""), out.notice
    assert app.runners.built == []


# ---- lifted: the record and its release -------------------------------------------------------------------------------

@pytest.mark.slow
async def test_d6_lifted_exports_a_release_that_names_the_usual_and_the_sure_end_never_daemon_pid(tmp_path,
                                                                                                 monkeypatch):
    app = await _polaris(tmp_path, monkeypatch)
    _ask, out = await _yes(app, {**LOAM_UEC, "min_blocks": 1})
    assert out.phase == "exported", out
    rec = out.record
    assert rec.user_endpoint_config["min_blocks"] == 1 and rec.terms.min_blocks == 1, rec
    assert [r.user_endpoint_config["min_blocks"] for r in app.runners.built] == [1], "the canary ran exactly this config"
    rel = rec.release
    assert rel.min_blocks == 1 and rel.ends_by_itself is True, rel
    assert rel.uep_idle_exit_s == 300 and rel.block_idle_release_s == 240, rel
    assert "stop" in rel.steps[0].lower() and "submit" in rel.steps[0].lower(), rel.steps
    step = _exit_step(rel)
    assert "usually" in step and "about 6 min" in step and "min_blocks 1" in step, step
    assert "walltime" in step and "00:15:00" in step, "at the latest at the block's walltime"
    cancel = [s for s in rel.steps if "qdel 12.fakepbs" in s]
    assert cancel and "min_blocks" in cancel[0] and "queued" in cancel[0], rel.steps   # only work starts a block again
    steps = " ".join(rel.steps)
    assert "daemon.pid" not in steps and "daemon.pid" not in (out.notice or ""), steps
    assert "6 min" in (out.notice or ""), out.notice


# ---- not proven: still refused, without "until S3" ----------------------------------------------------------------------

_NOT_PROVEN = {
    "soft_absent": REAL_TEMPLATE.replace(SOFT_LINE, ""),
    "soft_zero": REAL_TEMPLATE.replace(SOFT_LINE, "idle_heartbeats_soft: 0\n"),
    "soft_bool": REAL_TEMPLATE.replace(SOFT_LINE, "idle_heartbeats_soft: true\n"),
    # what only the endpoint knows when it renders (its environment): never guessed
    "soft_from_the_endpoint": REAL_TEMPLATE.replace(SOFT_LINE, "idle_heartbeats_soft: {{ _GC.env.SOFT }}\n"),
    # a branch the config does not take (the manager JSON-quotes strings: `queue == "debug"` is false): no idle exit
    "soft_in_a_branch_not_taken": REAL_TEMPLATE.replace(
        SOFT_LINE, '{% if queue == "debug" %}\n' + SOFT_LINE + "{% endif %}\n"),
    # indented under engine: it is the executor's, not the endpoint's
    "soft_indented": REAL_TEMPLATE.replace(SOFT_LINE, "").replace(ENGINE_LINE, ENGINE_LINE + "  " + SOFT_LINE),
    "min_blocks_from_the_endpoint": REAL_TEMPLATE.replace("min_blocks: {{ min_blocks | default(0) }}",
                                                          "min_blocks: {{ _GC.env.MIN_BLOCKS }}"),
}


@pytest.mark.slow
@pytest.mark.parametrize("case", [*_NOT_PROVEN, "fake_pbs_mep"])
async def test_d6_is_still_refused_where_the_template_fixes_no_idle_exit(tmp_path, monkeypatch, case):
    if case == "fake_pbs_mep":   # the fake facility endpoint's template sets no idle exit at all
        app = await _polaris(tmp_path, monkeypatch, template=FAKE_TEMPLATE, schema=FAKE_SCHEMA)
    else:
        app = await _polaris(tmp_path, monkeypatch, template=_NOT_PROVEN[case])
    uec = {**LOAM_UEC, "min_blocks": 1}
    if case == "min_blocks_from_the_endpoint":
        uec.pop("min_blocks")
    for confirm in (False, True):
        out = await _export(app, uec, confirm_spend=confirm)
        assert out.phase == "refused" and out.reason == "mep_min_blocks", (case, out)
        assert out.terms is None and out.record is None, out
        notice = out.notice or ""
        assert "min_blocks" in notice and "min_blocks: 0" in notice, notice
        assert "S3" not in notice, notice
        if case == "min_blocks_from_the_endpoint":   # Polaris's idle exit is fixed here: the reason is the count
            assert "only its endpoint knows" in notice and "fixes no idle exit" not in notice, notice
        else:
            assert "fixes no idle exit" in notice, notice
    assert app.runners.built == []


@pytest.mark.slow
@pytest.mark.parametrize("case, template, usual", [
    ("soft_with_a_boolean_default",
     REAL_TEMPLATE.replace(SOFT_LINE, "idle_heartbeats_soft: {{ IDLE_SOFT | default(10, true) }}\n"), "about 6 min"),
    ("heartbeat_computed",
     REAL_TEMPLATE.replace(SOFT_LINE, SOFT_LINE + "heartbeat_period: {{ hb_s | default(30) * 2 }}\n"), "about 12 min"),
    ("heartbeat_in_a_branch_not_taken",
     REAL_TEMPLATE.replace(SOFT_LINE, SOFT_LINE + '{% if queue == "debug" %}\nheartbeat_period: 60\n{% endif %}\n'),
     "about 6 min"),
], ids=["soft_with_a_boolean_default", "heartbeat_computed", "heartbeat_in_a_branch_not_taken"])
async def test_d6_reads_an_idle_exit_the_template_computes_as_it_renders(tmp_path, monkeypatch, case, template, usual):
    """The regex reader refused these (a value it could not read, a branch it could not judge); the render reads what
    the endpoint renders for this config: the exit is proven, said as the usual end, and the bound is unchanged."""
    app = await _polaris(tmp_path, monkeypatch, template=template)
    out = await _export(app, {**LOAM_UEC, "min_blocks": 1})
    assert out.phase == "needs_confirmation", (case, out)
    assert "usually" in out.terms.basis and usual in out.terms.basis, out.terms.basis


@pytest.mark.slow
async def test_d6_counts_a_min_blocks_the_template_computes_as_it_renders(tmp_path, monkeypatch):
    """`default(1, true)` turns the 0 hpc-bridge sends into 1: Polaris's idle exit is fixed, so the pool is allowed — its
    held block counted a full walltime after the last result, as a min_blocks the caller sends is."""
    template = REAL_TEMPLATE.replace("min_blocks: {{ min_blocks | default(0) }}",
                                     "min_blocks: {{ min_blocks | default(1, true) }}")
    app = await _polaris(tmp_path, monkeypatch, template=template)
    computed = await _export(app, LOAM_UEC)
    assert computed.phase == "needs_confirmation" and computed.terms.min_blocks == 1, computed
    assert computed.user_endpoint_config["min_blocks"] == 0, "sent as 0; the template renders 1"
    sent = await _export(await _polaris(tmp_path / "b", monkeypatch), {**LOAM_UEC, "min_blocks": 1})
    assert computed.terms.worst_case == sent.terms.worst_case, (computed.terms, sent.terms)


# ---- SSH: unchanged (a guard, green on main too) ----------------------------------------------------------------------

async def test_an_ssh_handoff_is_unchanged(tmp_path):
    """hpc-bridge's own template fixes min_blocks 0 (so min_blocks 1 is refused as not rendered) and its terms carry no
    held-block term, although that template does fix an idle exit (idle_heartbeats_soft on its compute branch)."""
    app = _ssh_app(tmp_path)
    refused = await _export(app, {"partition": "main", "walltime": "00:10:00", "min_blocks": 1})
    assert refused.phase == "refused" and refused.reason == "not_rendered", refused
    out = await _export(app, {"partition": "main", "walltime": "00:10:00", "max_blocks": 2})
    assert out.phase == "needs_confirmation" and out.terms.min_blocks == 0, out
    t = out.terms
    # each block may bill 3 min past its end: one that idles out after its 10 min bills 13, so the day bills at most
    # 1.3× its hours, and the last block its 10 min and 3
    assert t.worst_case == pytest.approx(2 * t.rate * (24 * 1.3 + 13 / 60), abs=1e-4), t
    assert "last result" not in t.basis, t.basis
