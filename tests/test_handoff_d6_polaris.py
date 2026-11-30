"""D6 lifted where proven (vault `Planned/Batch and swarm execution.md` §8, §12 D6; `Reference/Batch spikes Polaris
2026-11-30.md`).

The user's decision of 2026-11-30, after the Polaris spikes: on a facility multi-user endpoint a handoff pool with
min_blocks >= 1 is allowed ONLY where the endpoint's published template fixes its user endpoint's idle exit — a whole
`idle_heartbeats_soft` above 0, at a known heartbeat (the template's literal, or the engine's 30 s where it sets none).
Spike S3c showed such a pool's block stays while work moves and ends with its user endpoint, about 6 min after the last
result (Polaris: 10 heartbeats × 30 s; observed 324–351 s). The terms count that tail for every held block. Everywhere
else the pool is still refused (`mep_min_blocks`), and the refusal no longer says "until S3". SSH is unchanged.

Written failing first: on main (8c40246) every min_blocks >= 1 handoff on a facility endpoint is refused, with a notice
that says "until spike S3", so every test here but the SSH guard is red; the build makes them green. The world is
test_handoff_phase2b's (a canary that runs under bash with a block's environment), bound to the REAL Polaris template and
schema (`tests/mep_fixtures/polaris-2026-11-30.json`: S3b's free metadata read of 2026-11-30).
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
    _sent,
    _ssh_app,
    _yes,
)

POLARIS = json.loads((Path(__file__).resolve().parent / "mep_fixtures" / "polaris-2026-11-30.json").read_text())
REAL_TEMPLATE: str = POLARIS["user_config_template"]
REAL_SCHEMA: dict = POLARIS["user_config_schema"]
SOFT_LINE = "idle_heartbeats_soft: 10\n"
HOUR = 3600.0


def test_the_fixture_is_the_polaris_template_s3b_read():
    """What the rest stands on: Polaris fixes its user endpoint's idle exit (a literal 10 heartbeats, no heartbeat_period:
    the engine's 30 s) and renders min_blocks with a default of 0; the schema lists IDLE_SOFT, which the template
    ignores."""
    assert POLARIS["uuid"] == "9a947ba5-f537-4681-acf3-cc66485aadec"
    assert REAL_TEMPLATE.count(SOFT_LINE) == 1 and "heartbeat_period" not in REAL_TEMPLATE
    assert "min_blocks: {{ min_blocks | default(0) }}" in REAL_TEMPLATE
    assert "IDLE_SOFT" in REAL_SCHEMA["properties"] and "IDLE_SOFT" not in REAL_TEMPLATE


async def _polaris(tmp_path, monkeypatch, template: str = REAL_TEMPLATE, schema: dict | None = None):
    return await _mep_app(tmp_path, monkeypatch, template=template, schema=REAL_SCHEMA if schema is None else schema)


# ---- lifted: the terms ------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("held", [1, 2])
async def test_d6_is_lifted_on_polaris_and_the_terms_count_each_held_block_to_the_idle_exit(tmp_path, monkeypatch,
                                                                                         held):
    app = await _polaris(tmp_path, monkeypatch)
    base = await _export(app, LOAM_UEC)                       # min_blocks 0: the bound as it was
    assert base.phase == "needs_confirmation" and base.terms.min_blocks == 0, base
    out = await _export(app, {**LOAM_UEC, "min_blocks": held})
    assert out.phase == "needs_confirmation", out
    assert out.user_endpoint_config["min_blocks"] == held and out.terms.min_blocks == held, out
    t, rate = out.terms, base.terms.rate
    # each held block stays until the user endpoint exits: (10 + 2) heartbeats × 30 s = 6 min after the last result,
    # counting the heartbeat that starts the idle count and the one in which the exit ends the blocks
    tail_h = 12 * 30 / HOUR
    assert t.worst_case == pytest.approx(base.terms.worst_case + held * rate * tail_h, abs=1e-4), (t, base.terms)
    # the canary runs this very config: its min_blocks blocks are counted at once (one, with min_blocks 0 and
    # init_blocks 0), each to its walltime and then the same tail
    assert t.canary_worst_case == pytest.approx(held * base.terms.canary_worst_case + held * rate * tail_h,
                                                abs=1e-4), t
    assert "last result" in t.basis and "6 min" in t.basis and "min_blocks" in t.basis, t.basis
    assert t.basis in (out.notice or ""), out.notice
    assert _sent(app) == [] and app.runners.built == [], "the ask sends nothing"


async def test_d6_reads_the_templates_own_heartbeat_period(tmp_path, monkeypatch):
    template = REAL_TEMPLATE.replace(SOFT_LINE, SOFT_LINE + "heartbeat_period: 60\n")
    app = await _polaris(tmp_path, monkeypatch, template=template)
    base = await _export(app, LOAM_UEC)
    out = await _export(app, {**LOAM_UEC, "min_blocks": 1})
    assert out.phase == "needs_confirmation", out
    assert out.terms.worst_case == pytest.approx(base.terms.worst_case + base.terms.rate * 12 * 60 / HOUR, abs=1e-4)
    assert "12 min" in out.terms.basis, out.terms.basis


async def test_d6_lifted_refuses_min_blocks_above_max_blocks(tmp_path, monkeypatch):
    """Parsl starts blocks for load only up to max_blocks; a minimum above it is a pool the terms' max_blocks would not
    describe — refused by name, as init_blocks above max_blocks is."""
    app = await _polaris(tmp_path, monkeypatch)
    for confirm in (False, True):
        out = await _export(app, {**LOAM_UEC, "min_blocks": 3, "max_blocks": 2}, confirm_spend=confirm)
        assert out.phase == "refused" and out.reason == "invalid", out
        assert "min_blocks 3" in (out.notice or "") and "max_blocks 2" in (out.notice or ""), out.notice
    assert app.runners.built == []


# ---- lifted: the record and its release -------------------------------------------------------------------------------

async def test_d6_lifted_exports_a_release_that_ends_by_the_idle_exit_never_daemon_pid(tmp_path, monkeypatch):
    app = await _polaris(tmp_path, monkeypatch)
    _ask, out = await _yes(app, {**LOAM_UEC, "min_blocks": 1})
    assert out.phase == "exported", out
    rec = out.record
    assert rec.user_endpoint_config["min_blocks"] == 1 and rec.terms.min_blocks == 1, rec
    assert [r.user_endpoint_config["min_blocks"] for r in app.runners.built] == [1], "the canary ran exactly this config"
    rel = rec.release
    assert rel.min_blocks == 1 and rel.ends_by_itself is True, rel
    assert rel.uep_idle_exit_s == 300 and rel.block_idle_release_s == 240, rel
    steps = " ".join(rel.steps)
    assert "stop" in rel.steps[0].lower() and "submit" in rel.steps[0].lower(), rel.steps
    exit_steps = [s for s in rel.steps if "user endpoint" in s and "exits" in s and "last result" in s]
    assert exit_steps and "6 min" in exit_steps[0] and "min_blocks 1" in exit_steps[0], rel.steps
    assert "nothing replaces" not in steps, "with min_blocks 1 a cancel is not the end"
    assert "daemon.pid" not in steps and "daemon.pid" not in (out.notice or ""), steps
    assert "6 min" in (out.notice or ""), out.notice


# ---- not proven: still refused, without "until S3" ----------------------------------------------------------------------

_NOT_PROVEN = {
    "soft_absent": REAL_TEMPLATE.replace(SOFT_LINE, ""),
    "soft_zero": REAL_TEMPLATE.replace(SOFT_LINE, "idle_heartbeats_soft: 0\n"),
    "soft_bool": REAL_TEMPLATE.replace(SOFT_LINE, "idle_heartbeats_soft: true\n"),
    "soft_computed": REAL_TEMPLATE.replace(SOFT_LINE, "idle_heartbeats_soft: {{ IDLE_SOFT | default(10, true) }}\n"),
    "heartbeat_computed": REAL_TEMPLATE.replace(SOFT_LINE,
                                                SOFT_LINE + "heartbeat_period: {{ hb_s | default(30) * 2 }}\n"),
    "min_blocks_computed": REAL_TEMPLATE.replace("min_blocks: {{ min_blocks | default(0) }}",
                                                 "min_blocks: {{ min_blocks | default(1, true) }}"),
}


@pytest.mark.parametrize("case", [*_NOT_PROVEN, "fake_pbs_mep"])
async def test_d6_is_still_refused_where_the_template_fixes_no_idle_exit(tmp_path, monkeypatch, case):
    if case == "fake_pbs_mep":   # the fake facility endpoint's template sets no idle exit at all
        app = await _polaris(tmp_path, monkeypatch, template=FAKE_TEMPLATE, schema=FAKE_SCHEMA)
    else:
        app = await _polaris(tmp_path, monkeypatch, template=_NOT_PROVEN[case])
    uec = {**LOAM_UEC, "min_blocks": 1}
    if case == "min_blocks_computed":
        uec.pop("min_blocks")
    for confirm in (False, True):
        out = await _export(app, uec, confirm_spend=confirm)
        assert out.phase == "refused" and out.reason == "mep_min_blocks", (case, out)
        assert out.terms is None and out.record is None, out
        notice = out.notice or ""
        assert "min_blocks" in notice and "idle" in notice and "min_blocks: 0" in notice, notice
        assert "S3" not in notice and "until spike" not in notice, notice
    assert app.runners.built == []


# ---- SSH: unchanged (a guard, green on main too) ----------------------------------------------------------------------

async def test_an_ssh_handoff_is_unchanged(tmp_path):
    """hpc-bridge's own template fixes min_blocks 0 (so min_blocks 1 is refused as not rendered) and its terms carry no
    idle-exit tail, although that template does fix an idle exit (idle_heartbeats_soft on its compute branch)."""
    app = _ssh_app(tmp_path)
    refused = await _export(app, {"partition": "main", "walltime": "00:10:00", "min_blocks": 1})
    assert refused.phase == "refused" and refused.reason == "not_rendered", refused
    out = await _export(app, {"partition": "main", "walltime": "00:10:00", "max_blocks": 2})
    assert out.phase == "needs_confirmation" and out.terms.min_blocks == 0, out
    t = out.terms
    assert t.worst_case == pytest.approx(2 * t.rate * (24 + 10 / 60), abs=1e-4), t
    assert "last result" not in t.basis, t.basis
