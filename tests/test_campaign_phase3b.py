"""Batch phase 3b (vault `Planned/Batch and swarm execution.md` §3, §5, §6, §7, §9, §10 "Phase 3", §12 D3/D6;
`Reference/Batch spikes Polaris 2026-11-30.md` S3/S6; `Planned/Job stewards.md` A9): campaign pools on a FACILITY
multi-user endpoint (MEP) — drain-only, shaped by what the facility's template renders or fixes — Polaris's per-GPU
pinned pools, and the texts that presented `max_idletime` as a facility block's end. Written failing first (stage A, a
strict-xfail module: on main every test here is red, each for the reason its docstring names); the build makes them
green and takes the mark off.

The surface these tests are written against (the stage-A checkpoint fixes it):

- `open_campaign` on a facility endpoint (no login shape) is no longer refused `mep` as such. The pool's config is the
  facility's compute defaults plus the pool's keys, mapped to the wire (`dispatch_uec`: key_map, the schema filter),
  and it passes THE MEP GATE or is refused by name, nothing recorded or sent:
  - KNOWN (read from the template rendered for the pool's config, as its endpoint renders it —
    `template_render.render`, since the 2026-12 review): max_blocks = the pool's, min_blocks 0, init_blocks 0, walltime = the pool's,
    nodes_per_block 1, the idle release (max_idletime). A key the template renders at another value → `not_rendered`
    (naming it and the value); one built from what only the endpoint knows → `unbounded`. The schema's bounds →
    `schema`. The template not read → `mep` (3a's reason, kept).
  - RENDERED: `drain_period` (always: a pool's manager must drain before its block's walltime, the rule 3a's
    `takes_pools` keeps on SSH — a departure from §7's gate list, see the checkpoint); `max_blocks` for scale-out
    (> 1); `available_accelerators` AND `max_workers_per_node` for pinning (a pool's `gpus` on a facility endpoint is
    the node's GPU count to pin, one worker each: never a size key the template does not take).
  - THE TOKEN (the pool's own user endpoint, §6, S3a): on a permissive schema an UNRENDERED key `hpcb_pool: <token>`;
    on a strict one `endpoint_setup` (listed and rendered) as `true hpcb_pool=<token>`, else `worker_init` (listed
    and rendered) prefixed `true hpcb_pool=<token>; `, else refused (`not_rendered`).
  - `envelope.at_deadline="abort"` is refused (`invalid`): a facility endpoint's campaign can only drain.
  - `min_blocks` (and `init_blocks`, `drain_period`, `hpcb_pool`, `hpcb_block`, `max_workers_per_node`) in the pool is
    refused `invalid` on every facility, Polaris included where D6 is lifted for handoffs: a campaign holds no block.
- The terms on a facility endpoint: the rate is the partition's billing where its weights are known, else node-hours
  (1 per node-hour; the envelope in the same unit); the worst case is 3a's with TWO walltimes after the horizon (no
  --deadline reaches a facility's blocks: one straddling it, one more started for rows already out); its basis says
  a block is released after max_idletime, or — if that is skipped (as after an external cancel, S6) — when its user
  endpoint exits, usually about N min after the last result, and at the latest at its walltime, which the bound
  counts (#258). What else the user runs cannot be read there (no free channel): the cap covers this campaign alone,
  and the yes still opens it.
- Drain-only (§5, D3): `cancel(camp, "abort")` refused by name, nothing changed; `cancel(camp, "drain")` is ALWAYS
  `draining` (final: never `down`, never "call again"), `blocks_left` naming each block job its results reported, with
  `bill_until` (at the latest) and the user's own `qdel`/`scancel` — nothing here can cancel it. `stop_endpoint` on a
  facility endpoint drains (pauses) every live campaign of it and names them: no question, since nothing there can be
  ended.
- The wording (item 4 of the brief; S6): where a text names a block's idle release as its end for `min_blocks: 0`, it
  adds "— or, if that is skipped (as after an external cancel), when its user endpoint exits, about N min after the
  last result, and at the latest at its walltime" (N = the template's idle_heartbeats_soft + 2 heartbeats, as D6's
  texts count it: about 6 min on Polaris, about 11 min on hpc-bridge's own SSH template), or, where the template
  fixes no idle exit for the user endpoint, "— or, if that is skipped (as after an external cancel), at the latest at
  its walltime".

The world: test_handoff_phase2b's — a facility endpoint bound through the real connect path, its metadata the REAL
Polaris template and schema (`tests/mep_fixtures/polaris-2026-11-30.json`, S3b's free read) or the fake `pbs_mep`
profile's own files (strict schema); a campaign's chunk runs on a "block" that is this machine's bash with a PBS job's
environment. And test_campaign_phase3a's SSH world for the SSH texts.
"""
from __future__ import annotations

import json
import re
import time
from pathlib import Path

import pytest

from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from tests.fakes import MEP_UUID, FakeFacility
from tests.test_handoff_phase2b import (
    FAKE_SCHEMA,
    FAKE_TEMPLATE,
    LOAM_UEC,
    _Block,
    _export,
    _mep_app,
    _pbs_entry,
    _within,
    _yes,
)

POLARIS = json.loads((Path(__file__).resolve().parent / "mep_fixtures" / "polaris-2026-11-30.json").read_text())
REAL_TEMPLATE: str = POLARIS["user_config_template"]
REAL_SCHEMA: dict = POLARIS["user_config_schema"]
JOB = "7903119.polaris-pbs-01"
# a pool on Polaris's debug queue: up to 2 one-node blocks of 30 min, rows of at most 5 min
PPOOL = {"max_blocks": 2, "walltime": "00:30:00", "task_walltime_s": 300, "account": "hpcb"}
# a pool on the fake pbs_mep facility (its strict schema: max_blocks <= 2, 1-4 accelerators)
FPOOL = {"max_blocks": 1, "walltime": "00:15:00", "task_walltime_s": 60, "account": "hpcb"}
ENV = {"deadline_hours": 4}


def _polaris_entry(scheduler: str = "pbs", defaults: dict | None = None):
    """Polaris's registry entry (src/hpc_bridge/catalog/seed/alcf-polaris.yaml), in the fake's frame."""
    return _pbs_entry(id="polaris", facility_key="alcf", display_name="ALCF Polaris (MEP)",
                      compute={"scheduler": scheduler, "interface": "hsn0", "env_setup": "",
                               "key_map": {"partition": "queue"}, "scratch_root": "$HOME/.hpc-bridge",
                               "endpoint_name": "alcf-polaris-mep"},
                      defaults=defaults or {"partition": "debug", "walltime": "00:15:00", "max_workers_per_node": 4,
                                            "nodes_per_block": 1, "init_blocks": 1, "max_blocks": 1})


async def _polaris(tmp, monkeypatch, *, template: str = REAL_TEMPLATE, schema: dict | None = None, entry=None,
                   workers: int = 4, job: str = JOB) -> AppCtx:
    entry = entry or _polaris_entry()
    block = _Block(tmp, MEP_UUID, scheduler=entry.compute.scheduler, job=job, pin="0", workers=workers)
    app = await _mep_app(tmp, monkeypatch, template=template, schema=REAL_SCHEMA if schema is None else schema,
                         entry=entry, block=block)
    app.batch_autoloop = False
    return app


async def _fake(tmp, monkeypatch, *, template: str = FAKE_TEMPLATE, schema: dict | None = None) -> AppCtx:
    block = _Block(tmp, MEP_UUID, scheduler="pbs", job="12.fakepbs", pin="0", workers=2)
    app = await _mep_app(tmp, monkeypatch, template=template, schema=FAKE_SCHEMA if schema is None else schema,
                         block=block)
    app.batch_autoloop = False
    return app


async def _open(app, pool=None, *, envelope=None, confirm_spend=False, **kw):
    from hpc_bridge import server

    return await server._open_campaign(app, pool=dict(PPOOL if pool is None else pool),
                                       envelope=dict(ENV if envelope is None else envelope),
                                       confirm_spend=confirm_spend, **kw)


async def _opened(app, pool=None, **kw):
    """As an agent opens one: the call asks (the terms), the user's yes is the same call with confirm_spend=True."""
    ask = await _open(app, pool, **kw)
    assert ask.phase == "needs_confirmation", ask
    out = await _open(app, pool, confirm_spend=True, **kw)
    assert out.phase == "open" and out.campaign is not None, out
    return ask, out


def _sent(app) -> int:
    return sum(len(r.commands) for r in app.runners.built)


def _render(template: str, wire: dict) -> dict:
    """The template as the facility's manager renders it for `wire` (every string JSON-quoted first, as it does)."""
    import jinja2
    import yaml

    sanitized = {k: (json.dumps(v) if isinstance(v, str) else v) for k, v in wire.items()}
    text = jinja2.Environment(undefined=jinja2.StrictUndefined).from_string(template).render(**sanitized)
    return yaml.safe_load(text)


async def _rows(app, cid, n=3, *, walltime=60.0, command="echo row {x}"):
    from hpc_bridge import server

    return await server._run_batch(app, command=command, rows=[{"x": i} for i in range(n)],
                                   task_walltime_s=walltime, campaign_id=cid)


async def _until_done(app, bid, *, tries: int = 12):
    from hpc_bridge import server

    s = None
    for _ in range(tries):
        s = await server._status(app, bid, detail="page")
        if s.phase in ("done", "cancelled", "refused"):
            return s
    return s


def _ledger_ids(app) -> list[str]:
    from hpc_bridge import batch

    led = batch.ledger_of(app)
    return [c["id"] for c in led.campaigns()] + [e["id"] for e in led.envelopes()]


def _says_uep_exit(text: str, minutes: int) -> None:
    """The S6 clause, where the template fixes the user endpoint's idle exit."""
    for word in ("if that is skipped", "external cancel", "user endpoint exits",
                 f"about {minutes} min after the last result", "at the latest at", "walltime"):
        assert word in text, (word, text)


def _says_walltime_only(text: str) -> None:
    """The S6 clause, where nothing fixes the user endpoint's idle exit: the block's walltime is its sure end."""
    for word in ("if that is skipped", "external cancel", "at the latest at", "walltime"):
        assert word in text, (word, text)


# ---- 1. the MEP gate, on the REAL Polaris template ----------------------------------------------------------------------

@pytest.mark.slow
async def test_a_polaris_campaign_is_proposed_with_its_bounds_and_starts_nothing(tmp_path, monkeypatch):
    """Red on main: a facility endpoint is refused (`mep`). The first call states the terms in the facility's unit
    (Polaris has no billing weights in its entry: node-hours, 1 per one-node block-hour; the proposed envelope in the
    same unit), says what else the user runs cannot be read there, and opens or sends nothing."""
    app = await _polaris(tmp_path, monkeypatch)
    ask = await _open(app)
    assert ask.phase == "needs_confirmation" and ask.reason == "envelope_needed" and ask.campaign is None, ask
    t = ask.terms
    assert (t.init_blocks, t.min_blocks, t.max_blocks, t.nodes_per_block) == (0, 0, 2, 1), t
    assert t.scheduler == "pbs" and t.unit == "node-hours" and t.rate == pytest.approx(1.0), t
    assert ask.envelope is not None and ask.envelope.unit == t.unit, ask.envelope
    assert t.drain_period_s > 0 and t.max_idletime_s == 240, t          # the template's own idle release
    assert "could not be read" in (ask.notice or "") and "this campaign alone" in (ask.notice or ""), ask.notice
    assert _sent(app) == 0 and app.runners.built == [] and _ledger_ids(app) == []


async def test_the_yes_opens_a_polaris_pool_whose_config_renders_its_bounds(tmp_path, monkeypatch):
    """Red on main (refused `mep`). On the yes the campaign opens with NO block and nothing sent; its config — fixed at
    the open — fits Polaris's schema, carries the pool token as an UNRENDERED key (S3a: an open schema keys a user
    endpoint on the config sent), and Polaris's own template renders it to the pool's bounds: no block at the start,
    none held, at most max_blocks, one node, the pool's walltime and drain period, the template's idle release."""
    app = await _polaris(tmp_path, monkeypatch)
    _ask, out = await _opened(app)
    c = out.campaign
    wire = c.user_endpoint_config
    assert wire["queue"] == "debug" and wire["account"] == "hpcb" and "partition" not in wire, wire
    assert (wire["init_blocks"], wire["min_blocks"], wire["max_blocks"], wire["nodes_per_block"]) == (0, 0, 2, 1)
    assert wire["walltime"] == "00:30:00" and wire["drain_period"] == c.drain_period_s == out.terms.drain_period_s
    assert wire["hpcb_pool"] == c.token and isinstance(c.token, int) and c.token > 0, wire
    assert "hpcb_block" not in wire and "endpoint_setup" not in wire, wire
    assert _within(REAL_SCHEMA, {k: v for k, v in wire.items() if k in REAL_SCHEMA["properties"]}) == [], wire
    prov = _render(REAL_TEMPLATE, wire)["engine"]["provider"]
    eng = _render(REAL_TEMPLATE, wire)["engine"]
    assert (prov["init_blocks"], prov["min_blocks"], prov["max_blocks"], prov["nodes_per_block"]) == (0, 0, 2, 1)
    assert prov["walltime"] == "00:30:00" and eng["drain_period"] == c.drain_period_s
    assert eng["job_status_kwargs"]["max_idletime"] == 240 == c.max_idletime_s
    assert c.blocks_seen == [] and c.state == "open"
    assert _sent(app) == 0, "the open sends nothing: init_blocks 0, no canary (a canary would start a block)"
    assert out.envelope is not None and out.envelope.unit == out.terms.unit == "node-hours", out.envelope


@pytest.mark.slow
async def test_a_pinned_polaris_pool_gets_one_worker_per_gpu_and_the_window_counts_them(tmp_path, monkeypatch):
    """Red on main (refused `mep`). `gpus` on a facility endpoint is the node's GPUs to pin (Polaris: 4 A100s), sent as
    available_accelerators with max_workers_per_node to match — rendered by Polaris's template into one worker per GPU
    (A9: CUDA_VISIBLE_DEVICES 0–3, live) — and never as a size key Polaris does not take. The window is one worker per
    block until a block reports its workers, then max_blocks × 4."""
    app = await _polaris(tmp_path, monkeypatch, workers=4)
    _ask, out = await _opened(app, {**PPOOL, "gpus": 4})
    c, t = out.campaign, out.terms
    wire = c.user_endpoint_config
    assert wire["available_accelerators"] == 4 and wire["max_workers_per_node"] == 4, wire
    assert "gpus_per_node" not in wire, "Polaris's template sizes its own nodes: the pin is all `gpus` sends"
    eng = _render(REAL_TEMPLATE, wire)["engine"]
    assert eng["available_accelerators"] == 4 and eng["max_workers_per_node"] == 4, eng
    assert t.workers_per_node == 4 and t.gpus_per_node == 4, t
    assert c.window == 2, c                                             # unknown workers: one per block
    b = await _rows(app, c.campaign_id, n=3)
    assert b.batch_id, b
    await _until_done(app, b.batch_id)
    from hpc_bridge import server

    st = await server._status(app, c.campaign_id)
    assert st.campaign.workers_per_block == 4 and st.campaign.window == 8 == st.capacity, st.campaign


@pytest.mark.parametrize("drop,word", [
    ("  available_accelerators: {{ available_accelerators | default() }}\n", "available_accelerators"),
    ("  max_workers_per_node: {{ max_workers_per_node | default(100) }}\n", "max_workers_per_node"),
], ids=["no-accelerators", "no-workers"])
async def test_pinning_needs_both_keys_rendered_or_is_refused_by_name(tmp_path, monkeypatch, drop, word):
    """Red on main (refused `mep`, not `not_rendered`). A pinned pool needs available_accelerators AND
    max_workers_per_node rendered: with either missing, `gpus` is refused by name and nothing is recorded."""
    assert drop in REAL_TEMPLATE
    app = await _polaris(tmp_path, monkeypatch, template=REAL_TEMPLATE.replace(drop, ""))
    for confirm in (False, True):
        out = await _open(app, {**PPOOL, "gpus": 4}, confirm_spend=confirm)
        assert out.phase == "refused" and out.reason == "not_rendered" and word in (out.notice or ""), out
    assert _ledger_ids(app) == [] and _sent(app) == 0


@pytest.mark.slow
async def test_a_pinned_pool_runs_one_worker_per_gpu(tmp_path, monkeypatch):
    """Red on main (refused `mep`, not `invalid`). workers_per_node on a pinned pool other than its GPUs is refused by
    name: parsl gives each worker one accelerator, so fewer workers leave GPUs idle and more get none."""
    app = await _polaris(tmp_path, monkeypatch)
    out = await _open(app, {**PPOOL, "gpus": 4, "workers_per_node": 2}, confirm_spend=True)
    assert out.phase == "refused" and out.reason == "invalid" and "workers_per_node" in (out.notice or ""), out
    ok = await _open(app, {**PPOOL, "gpus": 4, "workers_per_node": 4})
    assert ok.phase == "needs_confirmation", ok


@pytest.mark.slow
async def test_scale_out_only_where_max_blocks_renders(tmp_path, monkeypatch):
    """Red on main (refused `mep`). A template that fixes max_blocks (Delta's one fixed block, S7) takes a pool of
    that many blocks, drain-only; more is refused by name, naming the fixed value."""
    line = "    max_blocks: {{ max_blocks | default(1) }}\n"
    assert line in REAL_TEMPLATE
    app = await _polaris(tmp_path, monkeypatch, template=REAL_TEMPLATE.replace(line, "    max_blocks: 1\n"))
    out = await _open(app, {**PPOOL, "max_blocks": 2}, confirm_spend=True)
    assert out.phase == "refused" and out.reason == "not_rendered", out
    assert "max_blocks" in (out.notice or "") and "1" in (out.notice or ""), out.notice
    _ask, one = await _opened(app, {**PPOOL, "max_blocks": 1})
    assert one.terms.max_blocks == 1 and one.campaign.window == 1, one
    assert "max_blocks" not in one.campaign.user_endpoint_config, "a key the template fixes is not sent"


@pytest.mark.parametrize("line,fixed,word", [
    ("    min_blocks: {{ min_blocks | default(0) }}\n", "    min_blocks: 1\n", "min_blocks"),
    ("    init_blocks: {{ init_blocks | default(0) }}\n", "    init_blocks: 1\n", "init_blocks"),
    ("    walltime: {{ walltime| default(\"1:00:00\") }}\n", "    walltime: \"1:00:00\"\n", "walltime"),
    ("    nodes_per_block: {{ nodes_per_block | default(1) }}\n", "    nodes_per_block: 2\n", "nodes_per_block"),
], ids=["min_blocks", "init_blocks", "walltime", "nodes"])
async def test_a_bound_the_template_fixes_otherwise_is_refused_by_name(tmp_path, monkeypatch, line, fixed, word):
    """Red on main (refused `mep`, not `not_rendered`). Every bound the terms stand on must be what the pool needs, as
    rendered or fixed: a template that holds a block (min_blocks), starts one at every user endpoint start
    (init_blocks), fixes another walltime, or several nodes, is refused by name, nothing recorded."""
    assert line in REAL_TEMPLATE
    app = await _polaris(tmp_path, monkeypatch, template=REAL_TEMPLATE.replace(line, fixed))
    out = await _open(app, confirm_spend=True)
    assert out.phase == "refused" and out.reason == "not_rendered" and word in (out.notice or ""), out
    assert _ledger_ids(app) == [] and _sent(app) == 0


@pytest.mark.slow
async def test_a_bound_the_template_computes_is_read_as_it_renders(tmp_path, monkeypatch):
    """A max_blocks the template computes from the pool's own renders twice it: refused by name, the rendered value
    said (the regex reader could not read it and refused `unbounded`). One built from what only the facility's
    endpoint knows cannot be read: refused `unbounded`."""
    line = "    max_blocks: {{ max_blocks | default(1) }}\n"
    app = await _polaris(tmp_path, monkeypatch,
                         template=REAL_TEMPLATE.replace(line, "    max_blocks: {{ max_blocks | default(1) * 2 }}\n"))
    out = await _open(app, confirm_spend=True)
    assert out.phase == "refused" and out.reason == "not_rendered" and "max_blocks as 4" in (out.notice or ""), out
    app = await _polaris(tmp_path / "b", monkeypatch,
                         template=REAL_TEMPLATE.replace(line, "    max_blocks: {{ _GC.env.BLOCKS }}\n"))
    out = await _open(app, confirm_spend=True)
    assert out.phase == "refused" and out.reason == "unbounded" and "max_blocks" in (out.notice or ""), out


async def test_an_idle_release_the_template_never_sets_is_the_engines_120_s_said_so(tmp_path, monkeypatch):
    """Red on main (refused `mep`). A template that sets no idle release (Delta's and Anvil's leave job_status_kwargs
    unset, S7) runs the engine's documented 120 s: the terms say so. (Stage A refused it; the checkpoint's ruling 2,
    2026-12-02, reversed that — the worst case is walltime-bounded, so the idle release never moves it.)"""
    template = REAL_TEMPLATE.replace("  job_status_kwargs:\n    max_idletime: {{ max_idletime | default(240) }}\n", "")
    assert "max_idletime" not in template
    app = await _polaris(tmp_path, monkeypatch, template=template)
    out = await _open(app)
    assert out.phase == "needs_confirmation" and out.terms.max_idletime_s == 120, out
    assert "120 s — the engine's default; the template doesn't set it" in out.terms.basis, out.terms.basis
    asked = await _open(app, {**PPOOL, "max_idletime": 90}, confirm_spend=True)
    assert asked.phase == "refused" and asked.reason == "not_rendered" and "max_idletime" in (asked.notice or "")


async def test_a_pool_max_idletime_is_sent_only_where_rendered_and_as_whole_seconds(tmp_path, monkeypatch):
    """Red on main (refused `mep`). The caller's max_idletime is sent where the template renders it, as an integer
    (Polaris's schema types it `integer`); the terms' idle release is what is sent."""
    app = await _polaris(tmp_path, monkeypatch)
    _ask, out = await _opened(app, {**PPOOL, "max_idletime": 90})
    wire = out.campaign.user_endpoint_config
    assert wire["max_idletime"] == 90 and isinstance(wire["max_idletime"], int), wire
    assert out.terms.max_idletime_s == 90 == out.campaign.max_idletime_s


@pytest.mark.slow
async def test_drain_period_is_optional_and_each_row_then_checks_its_blocks_walltime(tmp_path, monkeypatch):
    """Red on main (refused `mep`). Where the template renders no drain_period (Delta, Anvil) the pool opens without
    one, and the admission check moves into the block: no row starts unless its block has task_walltime_s plus the
    margin left (`SLURM_JOB_END_TIME`, as every row's wrapper reads it) — a row that does not fit goes back to the
    backlog unrun, and the pool waits before sending again. (Stage A refused such a template; the checkpoint's ruling 1,
    2026-12-02, made drain_period optional.)"""
    from hpc_bridge import batch, server

    line = "  drain_period: {{ drain_period | default() }}\n"
    assert line in REAL_TEMPLATE
    app = await _polaris(tmp_path, monkeypatch, template=REAL_TEMPLATE.replace(line, ""), entry=_polaris_entry("slurm"),
                         job="5150")
    ask, out = await _opened(app)
    assert ask.terms.drain_period_s == 0 and "no drain_period" in ask.terms.binds, ask.terms
    assert "drain_period" not in out.campaign.user_endpoint_config, out.campaign.user_endpoint_config
    cid = out.campaign.campaign_id
    b = await _rows(app, cid, n=2)
    done = await _until_done(app, b.batch_id)
    assert done.phase == "done" and done.counts.done == 2, done            # 900 s left: each row fits
    block = app.runners.block
    full = block.env
    block.env = lambda: {**full(), "SLURM_JOB_END_TIME": str(int(time.time()) + 30)}   # 30 s left: none fits
    late = await _rows(app, cid, n=2)
    st = await server._status(app, late.batch_id)
    assert st.counts.backlog == 2 and st.counts.done == 0 and not st.counts.lost, st.counts
    sent = _sent(app)
    st = await server._status(app, late.batch_id)
    assert _sent(app) == sent, "the pool waits before sending rows a block too near its end sent back"
    assert batch.ledger_of(app).campaign(cid)["state"] == "open"


async def test_an_unreadable_template_is_refused_mep(tmp_path, monkeypatch):
    """Red on main only by its wording: 3a's `mep` reason is kept for a facility endpoint whose template could not be
    read (nothing to gate on), and the notice now says that — not "not built yet"."""
    app = await _polaris(tmp_path, monkeypatch)
    app.facility.template_text, app.facility.schema = None, None
    app.facility.load_template = _noop
    out = await _open(app, confirm_spend=True)
    assert out.phase == "refused" and out.reason == "mep", out
    assert "template" in (out.notice or "") and "not built" not in (out.notice or ""), out.notice


async def _noop() -> None:
    return None


@pytest.mark.parametrize("key", ["min_blocks", "init_blocks", "drain_period", "hpcb_pool", "hpcb_block",
                                 "max_workers_per_node"])
async def test_the_servers_own_keys_are_refused_by_name_on_a_facility_endpoint(tmp_path, monkeypatch, key):
    """Red on main (refused `mep` before the pool is read). The keys hpc-bridge writes itself are the caller's on no
    facility; min_blocks's refusal no longer says "hpc-bridge's template" (a facility's is not ours)."""
    app = await _polaris(tmp_path, monkeypatch)
    out = await _open(app, {**PPOOL, key: 1}, confirm_spend=True)
    assert out.phase == "refused" and out.reason == "invalid" and key in (out.notice or ""), out
    assert _ledger_ids(app) == []


@pytest.mark.slow
async def test_min_blocks_is_refused_even_where_d6_is_lifted_for_handoffs(tmp_path, monkeypatch):
    """Red on main (refused `mep`, not `invalid`). Since #258 a handoff on Polaris may hold blocks (its template fixes
    the user endpoint's idle exit); a campaign never does — its pool keeps min_blocks 0 on every facility, so the
    refusal is the campaign's own (`invalid`), never D6's `mep_min_blocks`, and a yes does not lift it."""
    app = await _polaris(tmp_path, monkeypatch)
    held = await _export(app, {**LOAM_UEC, "min_blocks": 1})
    assert held.phase == "needs_confirmation", held                      # D6, lifted on Polaris (premise)
    for confirm in (False, True):
        out = await _open(app, {**PPOOL, "min_blocks": 1}, confirm_spend=confirm)
        assert out.phase == "refused" and out.reason == "invalid", out
        assert "min_blocks" in (out.notice or "") and "min_blocks 0" in (out.notice or ""), out.notice
        assert out.terms is None and out.campaign is None and out.envelope is None, out
    assert _ledger_ids(app) == []
    free = await _open(app)
    assert free.phase == "needs_confirmation" and free.terms.min_blocks == 0, free


async def test_at_deadline_abort_is_refused_on_a_facility_endpoint(tmp_path, monkeypatch):
    """Red on main (refused `mep`, not `invalid`). A facility endpoint's campaign can only drain: an envelope asking to
    abort at its deadline is refused by name."""
    app = await _polaris(tmp_path, monkeypatch)
    out = await _open(app, envelope={**ENV, "at_deadline": "abort"}, confirm_spend=True)
    assert out.phase == "refused" and out.reason == "invalid", out
    assert "at_deadline" in (out.notice or "") and "drain" in (out.notice or ""), out.notice


async def test_no_account_on_an_account_floor_facility_asks_for_one(tmp_path, monkeypatch):
    """Red on main (refused `mep`). Polaris requires an account: a pool naming none (and no session account) answers
    needs_account, nothing recorded."""
    app = await _polaris(tmp_path, monkeypatch)
    out = await _open(app, {k: v for k, v in PPOOL.items() if k != "account"}, confirm_spend=True)
    assert out.phase == "needs_account", out
    assert _ledger_ids(app) == []


@pytest.mark.slow
async def test_two_campaigns_get_two_user_endpoints_never_the_sessions(tmp_path, monkeypatch):
    """Red on main (refused `mep`). Each campaign's config differs from the other's and from the session's compute
    config by its token alone being its own (S3a): two pools, two user endpoints."""
    from hpc_bridge import warmth

    app = await _polaris(tmp_path, monkeypatch)
    _a, a = await _opened(app, envelope={**ENV, "cap": 1000})
    b = await _open(app, {**PPOOL, "max_blocks": 1}, envelope={**ENV, "cap": 1000})
    assert b.phase == "open", b
    wa, wb = a.campaign.user_endpoint_config, b.campaign.user_endpoint_config
    assert a.campaign.token != b.campaign.token and wa["hpcb_pool"] != wb["hpcb_pool"]
    session = app.facility.dispatch_uec(dict(warmth._shape_runtime(app, "compute").user_endpoint_config))
    assert "hpcb_pool" not in session and session != wa and session != wb


async def test_a_slurm_facility_campaign_needs_no_login_shape_and_no_deadline_line(tmp_path, monkeypatch):
    """Red on main (refused `mep`). On a facility endpoint nothing reads the cluster's local time (no login shape) and
    no `--deadline` is written into a facility's scheduler_options: the yes opens with neither, and the bound counts
    the blocks after the deadline as PBS does (two walltimes)."""
    entry = _polaris_entry("slurm")
    app = await _polaris(tmp_path, monkeypatch, entry=entry, job="5150")
    _ask, out = await _opened(app)
    wire = out.campaign.user_endpoint_config
    assert "--deadline" not in str(wire.get("scheduler_options") or ""), wire
    t = out.terms
    hours = 4.0
    assert t.worst_case >= 2 * t.rate * (hours + 2 * 0.5) - 1e-3, t


# ---- 2. the terms on a facility endpoint ---------------------------------------------------------------------------------

@pytest.mark.parametrize("hours", [1, 4, 24])
async def test_the_terms_never_understate_a_facility_pool(tmp_path, monkeypatch, hours):
    """Red on main (refused `mep`). Without a free meter the bound is the whole pool to the deadline plus two walltimes
    per slot (one block straddling the deadline, one more started for rows already out: no --deadline reaches a
    facility's blocks). A block S6 saw held past max_idletime — after an external cancel, to its user endpoint's exit —
    is inside it: the bound counts walltimes, never the idle release; the basis says the idle exit is the usual end and
    the walltime the sure one."""
    app = await _polaris(tmp_path, monkeypatch)
    ask = await _open(app, envelope={"deadline_hours": hours})
    assert ask.phase == "needs_confirmation", ask
    t = ask.terms
    assert t.worst_case >= 2 * t.rate * (hours + 2 * 0.5) - 1e-3, (t.worst_case, t.basis)
    _says_uep_exit(t.basis, 6)
    assert "drain" in t.binds and "cannot" in t.binds, t.binds   # drain-only: nothing here ends this pool's blocks


async def test_a_queue_minimum_charge_is_counted_per_block_on_a_facility_endpoint(tmp_path, monkeypatch):
    """Red on main (refused `mep`). With a minimum charge every block is charged at least it: the bound must cover a
    schedule that bills that way. Its floor is computed here, not by pool.worst_case (fix round 1: the test had restated
    it): each of the 2 slots runs busy blocks back to back, each draining at its drain_period (1305 s) — parsl then
    starts the next for the work still queued — so ⌈4 h ÷ 1305 s⌉ = 12 blocks a slot before the deadline, each charged
    the 1 h minimum (its 1305 s run is less)."""
    entry = _polaris_entry(defaults={"partition": "debug", "walltime": "00:15:00", "max_blocks": 1,
                                     "partitions": [{"name": "debug", "kind": "whole_node", "cores": 32,
                                                     "billing": {"node": 1.0}, "min_charge_h": 1.0}]})
    app = await _polaris(tmp_path, monkeypatch, entry=entry)
    ask = await _open(app)
    assert ask.phase == "needs_confirmation", ask
    t = ask.terms
    assert t.min_charge_h == 1.0 and t.drain_period_s == 1305 and t.rate == 1.0, t
    blocks_a_slot = -(-4 * 3600 // 1305)          # 12
    floor = 2 * blocks_a_slot * 1.0 * t.rate      # 2 slots × 12 blocks × the 1 h minimum
    assert t.worst_case >= floor - 1e-3, (t.worst_case, floor)


# ---- 3. drain-only ------------------------------------------------------------------------------------------------------

async def test_abort_is_refused_by_name_and_changes_nothing(tmp_path, monkeypatch):
    """Red on main (the campaign cannot be opened there). No channel can end a facility's pool: the abort is refused
    by name, pointing at drain; the campaign stays open and its config is not retired."""
    from hpc_bridge import batch, server

    app = await _polaris(tmp_path, monkeypatch)
    _ask, out = await _opened(app)
    cid = out.campaign.campaign_id
    r = await server._cancel(app, cid, "abort")
    assert r.status == "refused" and "drain" in (r.notice or "") and "facility" in (r.notice or ""), r
    led = batch.ledger_of(app)
    assert led.campaign(cid)["state"] == "open"
    assert led.retired(str(app.state.endpoint_id), led.campaign(cid)["uec_hash"]) is None


@pytest.mark.slow
async def test_drain_is_draining_never_down_and_names_each_block_seen(tmp_path, monkeypatch):
    """Red on main (the campaign cannot be opened there). After its rows came back, a drain on a facility endpoint is
    `draining` — final: never `down` (nothing reads its scheduler), never "call cancel again" — and names each block
    job the rows reported: at the latest until when it can bill, and the user's own qdel (nothing here cancels it). The
    notice says how the block ends: after max_idletime (240 s), or — if that is skipped, as after an external cancel —
    when its user endpoint exits, about 6 min after the last result, and at the latest at its walltime."""
    from hpc_bridge import server

    app = await _polaris(tmp_path, monkeypatch)
    _ask, out = await _opened(app)
    cid = out.campaign.campaign_id
    b = await _rows(app, cid, n=3)
    done = await _until_done(app, b.batch_id)
    assert done.phase == "done" and done.counts.done == 3, done
    before = time.time()
    for _ in range(2):
        r = await server._cancel(app, cid, "drain")
        assert r.status == "draining" and r.in_flight == 0, r
        assert [x.job_id for x in r.blocks_left] == [JOB], r.blocks_left
        left = r.blocks_left[0]
        assert f"qdel {JOB}" in left.how_to_end and "nothing here" in left.how_to_end, left
        assert left.bill_until is not None, left
        notice = r.notice or ""
        assert "240" in notice and f"call cancel('{cid}'" not in notice, notice      # final here: nothing to repeat
        _says_uep_exit(notice, 6)
    st = await server._status(app, cid)
    assert st.phase == "needs_confirmation" and st.campaign.state == "paused", st
    assert time.time() - before < 30


@pytest.mark.slow
async def test_nothing_is_admitted_after_a_drain_on_a_facility_endpoint(tmp_path, monkeypatch):
    """Red on main (the campaign cannot be opened there). A drained campaign sends nothing more: a batch into it asks
    again (the resume is the user's yes), and nothing is submitted."""
    from hpc_bridge import server

    app = await _polaris(tmp_path, monkeypatch)
    _ask, out = await _opened(app)
    cid = out.campaign.campaign_id
    r = await server._cancel(app, cid, "drain")
    assert r.status == "draining", r
    sent = _sent(app)
    b = await _rows(app, cid, n=4)
    assert b.phase == "needs_confirmation" and _sent(app) == sent, b


async def test_a_stop_on_a_facility_endpoint_drains_its_campaigns_and_names_them(tmp_path, monkeypatch):
    """Red on main (the campaign cannot be opened there; and a stop there never read campaigns). A stop pauses
    admission first (§5): every live campaign of the facility endpoint is drained — no question, since nothing there
    can be ended — and the `draining` answer names it. campaigns="cancel" is answered the same way, saying an abort
    cannot be done there."""
    from hpc_bridge import batch, server

    app = await _polaris(tmp_path, monkeypatch)
    _ask, out = await _opened(app)
    cid = out.campaign.campaign_id
    st = await server._stop_endpoint(app)
    assert st.status == "draining" and cid in (st.notice or ""), st
    assert batch.ledger_of(app).campaign(cid)["state"] == "paused"
    again = await server._stop_endpoint(app, campaigns="cancel")
    assert again.status == "draining" and cid in (again.notice or "") and "drain" in (again.notice or ""), again


async def test_a_drained_facility_campaign_holds_its_reservation_until_its_deadline(tmp_path, monkeypatch):
    """The checkpoint's ruling 4 (the user's choice, 2026-12-02): a drained campaign on a facility endpoint holds its
    reservation until its deadline, said plainly — "draining — reservation held until <deadline>" — and closes then,
    by the clock (nothing can read its blocks there), its reservation ended at its worst case."""
    from hpc_bridge import batch, pool, server

    app = await _polaris(tmp_path, monkeypatch)
    _ask, out = await _opened(app)
    cid = out.campaign.campaign_id
    r = await server._cancel(app, cid, "drain")
    deadline = out.campaign.deadline
    assert r.status == "draining" and f"reservation held until {deadline}" in (r.notice or ""), r.notice
    led = batch.ledger_of(app)
    job = led.job(led.campaign(cid)["job_id"])
    assert job["state"] == "reserved", job
    st = await server._status(app, cid)
    assert st.campaign.state == "paused" and "reservation held until" in (st.notice or ""), st
    later = led.campaign(cid)["deadline"] + 1
    monkeypatch.setattr(pool, "_now", lambda: later)
    st = await server._status(app, cid)
    assert st.campaign.state == "closed", st
    job = led.job(led.campaign(cid)["job_id"])
    assert job["state"] == "done" and job["charged"] == pytest.approx(job["worst_case"]), job
    again = await server._cancel(app, cid, "drain")
    assert again.status == "draining", again                                     # never `down` there


@pytest.mark.slow
async def test_the_ask_shows_the_template_keys_it_would_send(tmp_path, monkeypatch):
    """The checkpoint's ruling 6 (interpretable): before the yes, the ask shows the resolved request as the facility
    will receive it — the template keys, in its own names — and says the pool's own number comes with the yes."""
    app = await _polaris(tmp_path, monkeypatch)
    ask = await _open(app, {**PPOOL, "gpus": 4})
    shown = ask.user_endpoint_config
    assert ask.phase == "needs_confirmation" and shown is not None, ask
    assert shown["queue"] == "debug" and shown["account"] == "hpcb" and shown["max_blocks"] == 2, shown
    assert shown["available_accelerators"] == 4 and shown["min_blocks"] == 0 and "hpcb_pool" not in shown, shown
    assert "queue=debug" in (ask.notice or "") and "max_blocks=2" in (ask.notice or ""), ask.notice
    _a, out = await _opened(app, {**PPOOL, "gpus": 4})
    sent = out.campaign.user_endpoint_config
    assert {k: v for k, v in sent.items() if k != "hpcb_pool"} == shown, (sent, shown)


async def test_the_ask_shows_the_keys_on_hpc_bridges_own_ssh_endpoint_too(tmp_path):
    from tests.test_campaign_phase3a import _open as open3a
    from tests.test_campaign_phase3a import _world

    w = _world(tmp_path)
    ask = await open3a(w.app)
    shown = ask.user_endpoint_config or {}
    assert ask.phase == "needs_confirmation" and shown.get("max_blocks") == 2 and shown.get("init_blocks") == 0, ask
    assert "drain_period" in shown and "hpcb_block" not in shown, shown


# ---- 4. a strict schema: the fake pbs_mep facility (Anvil's contract) ----------------------------------------------------

@pytest.mark.slow
async def test_a_strict_schema_carries_the_token_in_worker_init_and_sends_only_its_keys(tmp_path, monkeypatch):
    """Red on main (refused `mep`). On a strict schema an unrendered key would be refused by the manager: the token
    rides `worker_init` (listed and rendered; prefixed to the facility's own), and every key sent is one the schema
    lists. The fake template renders the pin and the drain period; its idle release is its own 240 s."""
    app = await _fake(tmp_path, monkeypatch)
    _ask, out = await _opened(app, {**FPOOL, "gpus": 2})
    c = out.campaign
    wire = c.user_endpoint_config
    assert wire["worker_init"].startswith(f"true hpcb_pool={c.token}") and "hpcb_pool" not in wire, wire
    assert _within(FAKE_SCHEMA, wire) == [], wire
    assert not {"compute", "interface", "hpcb_block", "endpoint_setup", "partition"} & set(wire), wire
    assert (wire["init_blocks"], wire["min_blocks"], wire["max_blocks"]) == (0, 0, 1), wire
    assert wire["available_accelerators"] == 2 and wire["max_workers_per_node"] == 2, wire
    cfg = _render(FAKE_TEMPLATE, wire)
    assert f"hpcb_pool={c.token}" in cfg["engine"]["provider"]["worker_init"], cfg
    assert "/opt/hpcb-mep/gce/bin" in cfg["engine"]["provider"]["worker_init"], "the facility's own init still runs"
    assert cfg["engine"]["drain_period"] == c.drain_period_s and cfg["engine"]["available_accelerators"] == 2
    assert c.max_idletime_s == 240 and out.terms.max_idletime_s == 240


@pytest.mark.slow
async def test_a_strict_schema_carries_the_token_in_worker_init_even_where_endpoint_setup_renders(tmp_path,
                                                                                                  monkeypatch):
    """Red on main (refused `mep`). One place for the token on a strict schema — worker_init — even where the schema
    also lists a rendered endpoint_setup. (Stage A preferred endpoint_setup there; the checkpoint's ruling 6,
    2026-12-02, cut that path for simplicity: Polaris → an unrendered `hpcb_pool`, strict schemas → worker_init.)"""
    template = FAKE_TEMPLATE.rstrip("\n") + "\nendpoint_setup: {{ endpoint_setup | default() }}\n"
    schema = json.loads(json.dumps(FAKE_SCHEMA))
    schema["properties"]["endpoint_setup"] = {"type": "string"}
    app = await _fake(tmp_path, monkeypatch, template=template, schema=schema)
    _ask, out = await _opened(app, FPOOL)
    wire, tok = out.campaign.user_endpoint_config, out.campaign.token
    assert wire["worker_init"] == f"true hpcb_pool={tok}" and "endpoint_setup" not in wire, wire


async def test_a_strict_schema_with_no_place_for_the_token_is_refused(tmp_path, monkeypatch):
    """Red on main (refused `mep`, not `not_rendered`). With neither endpoint_setup nor worker_init in a strict schema,
    the pool's config could not be its own user endpoint's (it would be the session's): refused by name."""
    schema = json.loads(json.dumps(FAKE_SCHEMA))
    del schema["properties"]["worker_init"]
    app = await _fake(tmp_path, monkeypatch, schema=schema)
    out = await _open(app, FPOOL, confirm_spend=True)
    assert out.phase == "refused" and out.reason == "not_rendered" and "user endpoint" in (out.notice or ""), out
    assert _ledger_ids(app) == []


async def test_the_strict_schemas_bounds_are_refused_by_name(tmp_path, monkeypatch):
    """Red on main (refused `mep`, not `schema`). The fake's schema takes max_blocks up to 2 and accelerators up to 4:
    a pool above either is refused naming the key, nothing recorded."""
    app = await _fake(tmp_path, monkeypatch)
    for pool, words in (({**FPOOL, "max_blocks": 3}, ("max_blocks",)),
                        ({**FPOOL, "gpus": 8}, ("available_accelerators", "max_workers_per_node"))):
        out = await _open(app, pool, confirm_spend=True)
        assert out.phase == "refused" and out.reason == "schema", (pool, out)
        assert any(w in (out.notice or "") for w in words), (pool, out.notice)
    assert _ledger_ids(app) == []


# ---- 5. the texts: a block's idle release is not its sure end (S6) ------------------------------------------------------

@pytest.mark.slow
async def test_a_handoff_release_on_polaris_says_the_idle_release_or_the_user_endpoints_exit(tmp_path, monkeypatch):
    """Red on main: the min_blocks-0 release step says "idle-release after 240 s, and the user endpoint itself exits
    after 300 s idle" — S6 saw a relaunched block held past max_idletime to its user endpoint's exit."""
    app = await _polaris(tmp_path, monkeypatch, job="12.fakepbs")
    _ask, out = await _yes(app, {**LOAM_UEC, "available_accelerators": 4})
    assert out.phase == "exported", out
    step = next(s for s in out.record.release.steps if "idle-release" in s)
    assert "240 s" in step, step
    _says_uep_exit(step, 6)


@pytest.mark.slow
async def test_a_handoff_release_with_no_user_endpoint_exit_names_the_walltime(tmp_path, monkeypatch):
    """Red on main: on a template that fixes no idle exit for its user endpoints (the fake pbs_mep), the step said only
    "idle-release after 240 s; … which bills nothing once its blocks are gone" — a block held past its idle release
    then bills to its walltime."""
    app = await _fake(tmp_path, monkeypatch)
    _ask, out = await _yes(app, LOAM_UEC)
    assert out.phase == "exported", out
    step = next(s for s in out.record.release.steps if "idle-release" in s)
    assert "240 s" in step and "00:15:00" in step, step
    _says_walltime_only(step)


async def test_a_held_handoffs_extra_blocks_end_at_the_user_endpoints_exit_at_the_latest(tmp_path, monkeypatch):
    """Red on main: "any block above min_blocks idle-releases, usually 240 s after its last task" — or, if that is
    skipped, with the user endpoint's exit."""
    app = await _polaris(tmp_path, monkeypatch, job="12.fakepbs")
    _ask, out = await _yes(app, {**LOAM_UEC, "min_blocks": 1, "max_blocks": 2})
    assert out.phase == "exported", out
    step = next(s for s in out.record.release.steps if "above min_blocks" in s)
    assert "240 s" in step and "if that is skipped" in step and "external cancel" in step, step


async def test_the_d6_refusal_says_how_min_blocks_0_blocks_end(tmp_path, monkeypatch):
    """Red on main: "Send min_blocks: 0 — blocks then start on demand and idle-release." On the fake (no idle exit for
    its user endpoints) that end is after max_idletime, or at the latest at the block's walltime."""
    app = await _fake(tmp_path, monkeypatch)
    out = await _export(app, {**LOAM_UEC, "min_blocks": 1})
    assert out.phase == "refused" and out.reason == "mep_min_blocks", out
    _says_walltime_only(out.notice or "")


def _ssh_fake(*, fresh: bool = True) -> AppCtx:
    f = FakeFacility()
    f.workers = 1
    f.fresh_ueps = fresh
    return AppCtx(facility=f, profile=Profile())


def test_the_ssh_switch_fate_names_the_user_endpoints_exit():
    """Red on main: "it idle-releases ~600s after its last task (min_blocks=0)" — hpc-bridge's own template lets an idle
    compute user endpoint exit after 20 heartbeats of 30 s (about 11 min after the last result, counting the two
    heartbeats D6's texts count)."""
    from hpc_bridge.notices.spend import _ssh_block_fate

    fate, _held = _ssh_block_fate(_ssh_fake(), True, None)
    assert "idle-releases ~600s after its last task (min_blocks=0)" in fate, fate   # the words a test already pins
    _says_uep_exit(fate, 11)


def test_an_ssh_block_with_no_user_endpoint_exit_names_its_walltime():
    """Red on main: an endpoint of an earlier plugin keeps one compute user endpoint that never exits on its own."""
    from hpc_bridge.notices.spend import _ssh_block_fate

    fate, _held = _ssh_block_fate(_ssh_fake(fresh=False), True, None)
    _says_walltime_only(fate)


def test_an_earlier_servers_running_block_names_the_user_endpoints_exit():
    """Red on main: "still billing: it idle-releases ~600s after its last task, or ends at its walltime"."""
    from hpc_bridge.context import EarlierBlock
    from hpc_bridge.notices.earlier import _earlier_fate

    b = EarlierBlock(endpoint_id="eid-1", request="7", facility="fakehpc", partition="main", account=None,
                     uec_hash=None, scheduler="slurm", confirmed_at=time.time() - 300, job="40",
                     walltime_s=3600.0, jobs=(("40", "R", "None", "RUNNING"),))
    _says_uep_exit(_earlier_fate(_ssh_fake(), b), 11)


def test_the_billed_bounds_note_names_the_user_endpoints_exit():
    """Red on main: "The block idle-releases after ~600s once nothing runs or is queued"."""
    from hpc_bridge.context import ShapeRuntime
    from hpc_bridge.notices.block import _billed_bounds_note

    note = _billed_bounds_note(_ssh_fake(), ShapeRuntime(user_endpoint_config={"compute": True,
                                                                                "walltime": "00:30:00"}))
    assert "idle-releases after ~600s" in note, note
    _says_uep_exit(note, 11)


def test_an_old_endpoints_relaunched_block_may_bill_to_its_walltime():
    """Red on main: on an endpoint of an earlier plugin (one compute user endpoint, never exiting) "the block it starts
    runs it and then idles out (~10 min after its last task)" — the stop's own cancel is S6's external cancel, after
    which a relaunched block was held past max_idletime; with no user endpoint exit, to its walltime."""
    from hpc_bridge.context import SentCheck
    from hpc_bridge.notices.stop import _check_pending_notice

    app = _ssh_fake(fresh=False)
    check = SentCheck(future=None, task_id="check-1", sent_at=time.time() - 60)
    text = _check_pending_notice(app, [check], released=None, unknown=False, waited_s=0.0, fresh=False)
    assert "idles out (~10 min after its last task" in text, text
    _says_walltime_only(text)


async def test_the_ssh_stop_backstop_names_the_user_endpoints_exit(monkeypatch):
    """Red on main: "No task of hpc-bridge's is queued there, so idle-release (min_blocks=0) ends the block ~10 min after
    its last task." (the cold release channel's backstop)."""
    from hpc_bridge.context import Block, EndpointState, ShapeRuntime
    from hpc_bridge.server import _stop_endpoint
    from tests.test_server import _FakeRunner, _Res, _scripted_login

    monkeypatch.setenv("HPC_BRIDGE_RELEASE_BACKOFF_S", "0")
    app = _ssh_fake()
    app.state = EndpointState(endpoint_id="eid-1")
    now = time.monotonic()
    app.shapes["compute"] = ShapeRuntime(user_endpoint_config={"compute": True},
                                         runner=_FakeRunner("eid-1", _Res(0, "", "")), spend_confirmed=True,
                                         block=Block(warm_confirmed_at=now, since=now, job="112"))
    app.shapes["login"] = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"},
                                       block=Block(warm_confirmed_at=1.0))
    _scripted_login(monkeypatch, releases=[None] * 3)
    res = await _stop_endpoint(app)
    assert res.status == "draining", res
    assert "No task of hpc-bridge's is queued there, so idle-release (min_blocks=0) ends the block" in res.notice
    _says_uep_exit(res.notice, 11)


@pytest.mark.slow
async def test_an_ssh_campaigns_terms_and_drain_name_the_user_endpoints_exit(tmp_path):
    """Red on main: 3a's open and drain notices say a pool's blocks are "released after 120 s idle" / "idle-release
    after 120 s" — a pool's user endpoint is hpc-bridge's own template's (20 heartbeats: about 11 min)."""
    from hpc_bridge import server
    from tests.test_campaign_phase3a import _open as open3a
    from tests.test_campaign_phase3a import _opened as opened3a
    from tests.test_campaign_phase3a import _world

    w = _world(tmp_path)
    ask = await open3a(w.app, envelope={"deadline_hours": 24, "cap": 1000})
    assert ask.phase == "needs_confirmation", ask
    _says_uep_exit(ask.notice or "", 11)
    out = await opened3a(w.app)
    r = await server._cancel(w.app, out.campaign.campaign_id, "drain")
    _says_uep_exit(r.notice or "", 11)


def test_the_export_handoff_tool_doc_says_how_a_min_blocks_0_block_ends():
    """Red on main: the tool's doc says the pool's "blocks idle-release" with no word of S6's case."""
    import asyncio

    from hpc_bridge import server

    tools = {t.name: t for t in asyncio.run(server.mcp.list_tools())}
    doc = tools["export_handoff"].description or ""
    assert "max_idletime" in doc and "external cancel" in doc and "walltime" in doc, doc
    camp = tools["open_campaign"].description or ""
    assert "not built yet" not in camp and "drain" in camp and "facility" in camp, camp


_ = (re,)
