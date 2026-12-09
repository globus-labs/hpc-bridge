"""The cores a facility endpoint's block gives its worker (the Anvil field report of 2026-12-09, 0.1.30): a campaign with
`whole_node: true` on Anvil's `wholenode` partition billed exclusive 128-core nodes, but the `user_endpoint_config`
hpc-bridge sent carried no core count, so Anvil's template rendered its own `cores_per_node: {{ cores_per_node |
default(1) }}` — parsl's `--cpus-per-task=1` and `PARSL_CORES=1` — and srun bound the worker pool, and every row, to
CPU 0. The terms had said 128 cores and 128 workers; a pool `cores: 128` was accepted, echoed, and never sent.

Each test is red on 440fcd6 for the reason its docstring names, and green after:

1. a whole node — the partition hands out only whole nodes, or whole_node=True is asked — sends the node's cores under
   the template's core key where the template takes it (the session's block and a campaign's pool alike); the session's
   default block on Anvil's per-core `shared` keeps its 1-core slice;
2. a pool size the partition cannot give is refused by name, as the session's is (it had been dropped at the wire);
3. where the template gives the worker fewer CPUs than the block holds (its own core count, or one hpc-bridge cannot
   send), the terms say what a command or row can use (`usable_cpus`) and the workers parsl will run (PARSL_CORES caps
   them), never the node's count;
4. at run time, a block that reports fewer workers, or whose rows reach fewer CPUs (a row's `nproc` at its start × its
   block's workers: a worker pinned to its own CPUs gives a row only its share), than the terms said is named in the
   campaign's status and its batch's;
5. the skill and open_campaign's description say what a row's processes can use, and that `nproc` shows it.

The worlds: the REAL templates and schemas the facilities publish (tests/mep_fixtures/live-2026-12-05, identical to
the ones read again on 2026-12-09) and the REAL registry entries (src/hpc_bridge/catalog/seed)."""
from __future__ import annotations

import json
from pathlib import Path

from hpc_bridge import handoff, server, template_render
from hpc_bridge.catalog.bundled import BundledCatalog
from hpc_bridge.catalog.entry import CatalogEntry
from hpc_bridge.server import _ensure_endpoint_up
from tests.fakes import MEP_UUID
from tests.test_handoff_phase2b import _Block
from tests.test_handoff_phase2b import _mep_app as _world
from tests.test_mep_server import _Templated
from tests.test_spend_terms import _mep_app

LIVE = Path(__file__).resolve().parent / "mep_fixtures" / "live-2026-12-05"
ANVIL_TEMPLATE = (LIVE / "anvil.yaml.j2").read_text()
ANVIL_SCHEMA = json.loads((LIVE / "anvil.schema.json").read_text())
DELTA_TEMPLATE = (LIVE / "ncsa-delta.yaml.j2").read_text()
DELTA_SCHEMA = json.loads((LIVE / "ncsa-delta.schema.json").read_text())
# Anvil's template with its core count its own: the shape of a facility whose template does not render a core key
FIXED_TEMPLATE = ANVIL_TEMPLATE.replace("cores_per_node: {{ cores_per_node | default(1) }}", "cores_per_node: 1")
SEEDS = Path(server.__file__).resolve().parent / "catalog" / "seed"
ACCOUNT = "cis250223"
# the field report's pool
FIELD_POOL = {"max_blocks": 1, "walltime": "06:00:00", "task_walltime_s": 18000, "partition": "wholenode",
              "account": ACCOUNT, "whole_node": True}
ENV = {"deadline_hours": 8}


def _seed(eid: str) -> CatalogEntry:
    """The registry's own entry, its facility route."""
    entry = next(e for e in BundledCatalog(SEEDS).entries() if e.id == eid)
    return entry.route("facility")


def _render(wire: dict, template: str = ANVIL_TEMPLATE, version: str = "4.16.0") -> dict:
    """What the facility's endpoint renders for `wire`, sent by hpc-bridge (its SDK's runtime)."""
    return template_render.render(template, wire, runtime=template_render.client_runtime(), endpoint_version=version)


def _cpus_per_task(wire: dict, template: str = ANVIL_TEMPLATE, version: str = "4.16.0") -> object:
    """parsl's `cores_per_node` as the template renders it: the job's `--cpus-per-task`, the CPUs its worker gets."""
    return handoff.read(_render(wire, template, version), "cores_per_node", None)


async def _session(monkeypatch, template: str = ANVIL_TEMPLATE, schema: dict | None = None, eid: str = "anvil",
                   version: str = "4.16.0"):
    """connect_facility to the facility's endpoint through the real connect path, its published template read."""
    schema = ANVIL_SCHEMA if schema is None else schema
    monkeypatch.setattr("tests.test_spend_terms._Status", lambda: _Templated(schema, template, version=version))
    app, _res = await _mep_app(monkeypatch, _seed(eid))
    return app


# ---- 1. a whole node sends the node's cores: the session's block ------------------------------------------------------

async def test_a_whole_node_partition_sends_the_nodes_cores_and_its_worker_gets_them(monkeypatch):
    """Red on 440fcd6: Anvil's `wholenode` was sent `exclusive: true` and no core count, so its template rendered
    `cores_per_node: 1` — every command and row on CPU 0 of a 128-core node billed whole."""
    app = await _session(monkeypatch)
    up = await _ensure_endpoint_up(app, shape="compute", account=ACCOUNT, partition="wholenode", confirm_spend=True)
    sent = app.built[-1]
    assert sent["exclusive"] is True and sent["cores_per_node"] == 128, sent
    assert _cpus_per_task(sent) == 128
    assert (up.block.whole_node, up.block.cores_per_node, up.block.usable_cpus) == (True, 128, 128)


async def test_whole_node_true_on_a_per_core_partition_sends_the_nodes_cores(monkeypatch):
    """Red on 440fcd6: whole_node=True on `shared` cleared the entry's `cores_per_node: 1` and sent none: the
    template's default of 1 bound the worker of an exclusive node to one CPU."""
    app = await _session(monkeypatch)
    up = await _ensure_endpoint_up(app, shape="compute", account=ACCOUNT, whole_node=True, confirm_spend=True)
    sent = app.built[-1]
    assert sent["exclusive"] is True and sent["cores_per_node"] == 128, sent
    assert _cpus_per_task(sent) == 128 and up.block.usable_cpus == 128


async def test_the_default_session_block_on_shared_keeps_its_one_core_slice(monkeypatch):
    """Green before and after: the entry's `cores_per_node: 1` on the per-core `shared` is a 1-core slice, as said."""
    app = await _session(monkeypatch)
    up = await _ensure_endpoint_up(app, shape="compute", account=ACCOUNT, confirm_spend=True)
    sent = app.built[-1]
    assert sent["cores_per_node"] == 1 and "exclusive" not in sent, sent
    assert handoff.read(_render(sent), "exclusive", None) is False
    assert (up.block.whole_node, up.block.cores_per_node) == (False, 1)


# ---- 1. …and a campaign's pool ----------------------------------------------------------------------------------------

async def _campaign_world(tmp_path, monkeypatch, *, template: str = ANVIL_TEMPLATE, workers: int = 128, nproc=None):
    """Anvil's facility endpoint bound as a session finds it (zero SSH); a campaign's rows run on a "block" that is this
    machine's bash with a Slurm job's environment, reporting `workers` (PARSL_WORKER_COUNT) and, where given, an
    `nproc` of its own (the CPUs a row sees at its start)."""
    entry = _seed("anvil").model_copy(update={"compute_mep_uuid": MEP_UUID})
    block = _Block(tmp_path, MEP_UUID, scheduler="slurm", job="22614993", pin=None, workers=workers)
    if nproc is not None:
        (block.bin / "nproc").write_text(f"#!/bin/sh\necho {int(nproc)}\n")
        (block.bin / "nproc").chmod(0o755)
    app = await _world(tmp_path, monkeypatch, template=template, schema=ANVIL_SCHEMA, entry=entry, block=block)
    app.facility.endpoint_version = "4.16.0"
    app.batch_autoloop = False
    return app


async def _ask(app, pool, **kw):
    return await server._open_campaign(app, pool=dict(pool), envelope=dict(ENV), **kw)


async def test_the_field_reports_whole_node_pool_sends_the_nodes_cores(tmp_path, monkeypatch):
    """Red on 440fcd6: the pool's config had no core key (`cores_per_node: 1` rendered, `--cpus-per-task=1`) while the
    terms said 128 cores and 128 workers."""
    app = await _campaign_world(tmp_path, monkeypatch)
    ask = await _ask(app, FIELD_POOL)
    assert ask.phase == "needs_confirmation", ask
    sent = ask.user_endpoint_config
    assert sent["cores_per_node"] == 128 and sent["exclusive"] is True, sent
    assert _cpus_per_task(sent) == 128
    t = ask.terms
    assert (t.cores_per_node, t.workers_per_node, t.usable_cpus) == (128, 128, 128)


async def test_a_pools_cores_beside_whole_node_reach_the_endpoint(tmp_path, monkeypatch):
    """Red on 440fcd6: `cores: 128` with `whole_node: true` was accepted and echoed in the terms, then dropped at the
    wire without a word."""
    app = await _campaign_world(tmp_path, monkeypatch)
    ask = await _ask(app, {**FIELD_POOL, "cores": 128})
    assert ask.phase == "needs_confirmation", ask
    assert ask.user_endpoint_config["cores_per_node"] == 128 and ask.terms.cores_per_node == 128


async def test_a_whole_node_pool_on_a_per_core_partition_sends_the_nodes_cores(tmp_path, monkeypatch):
    """Red on 440fcd6: whole_node on `shared` sent `exclusive: true` and no core count (rendered 1)."""
    app = await _campaign_world(tmp_path, monkeypatch)
    ask = await _ask(app, {**FIELD_POOL, "partition": "shared"})
    assert ask.phase == "needs_confirmation", ask
    assert ask.user_endpoint_config["cores_per_node"] == 128 and ask.user_endpoint_config["exclusive"] is True


async def test_a_pool_slice_sends_its_cores(tmp_path, monkeypatch):
    """`cores: 8` on `shared` is sent as the template's cores_per_node, the worker gets 8 (sent so on 440fcd6 too; red
    there only for the terms' `usable_cpus`, which did not exist)."""
    app = await _campaign_world(tmp_path, monkeypatch)
    pool = {k: v for k, v in FIELD_POOL.items() if k != "whole_node"}
    ask = await _ask(app, {**pool, "partition": "shared", "cores": 8})
    assert ask.phase == "needs_confirmation", ask
    assert ask.user_endpoint_config["cores_per_node"] == 8
    assert _cpus_per_task(ask.user_endpoint_config) == 8
    assert ask.terms.usable_cpus == 8 and ask.terms.workers_per_node == 8


# ---- 2. a pool size the partition cannot give is refused by name ------------------------------------------------------

async def test_a_pool_slice_of_a_whole_node_partition_is_refused_by_name(tmp_path, monkeypatch):
    """Red on 440fcd6: `cores: 8` on `wholenode` was accepted — the terms said a whole node of 128 cores, and the 8
    were dropped at the wire. The session's ensure_endpoint_up refuses it (resources.refusal); so does the pool now."""
    app = await _campaign_world(tmp_path, monkeypatch)
    pool = {k: v for k, v in FIELD_POOL.items() if k != "whole_node"}
    ask = await _ask(app, {**pool, "cores": 8})
    assert ask.phase == "refused", ask
    assert "hands out whole nodes only" in (ask.notice or "") and "cores=8" in (ask.notice or ""), ask.notice


async def test_a_pool_with_more_cores_than_a_node_is_refused_by_name(tmp_path, monkeypatch):
    """Red on 440fcd6: `cores: 200` on `shared` (128-core nodes) went to the wire, where sbatch would refuse it."""
    app = await _campaign_world(tmp_path, monkeypatch)
    pool = {k: v for k, v in FIELD_POOL.items() if k != "whole_node"}
    ask = await _ask(app, {**pool, "partition": "shared", "cores": 200})
    assert ask.phase == "refused" and "more than a node" in (ask.notice or ""), ask


# ---- 3. a template that gives the worker fewer CPUs than the block holds: the terms say so ---------------------------

async def test_a_template_with_its_own_core_count_refuses_cores_by_name(tmp_path, monkeypatch):
    """Green before and after (the refusal workers_per_node has too): a key the template does not render is refused."""
    app = await _campaign_world(tmp_path, monkeypatch, template=FIXED_TEMPLATE)
    pool = {k: v for k, v in FIELD_POOL.items() if k != "whole_node"}
    ask = await _ask(app, {**pool, "partition": "shared", "cores": 8})
    assert ask.phase == "refused" and ask.reason == "not_rendered" and "cores_per_node" in (ask.notice or ""), ask


async def test_the_terms_say_the_cpus_a_row_can_use_where_the_template_fixes_them(tmp_path, monkeypatch):
    """Red on 440fcd6: a whole node whose template gives the worker 1 CPU had terms of 128 cores and the template's
    128 workers; parsl runs min(128, PARSL_CORES=1) = 1 worker, and every row shares that one CPU."""
    app = await _campaign_world(tmp_path, monkeypatch, template=FIXED_TEMPLATE)
    ask = await _ask(app, FIELD_POOL)
    assert ask.phase == "needs_confirmation", ask
    t = ask.terms
    assert "cores_per_node" not in ask.user_endpoint_config   # nothing hpc-bridge could send would reach it
    assert (t.cores_per_node, t.usable_cpus, t.workers_per_node) == (128, 1, 1)
    assert "1 CPU" in t.basis and "128" in t.basis, t.basis


async def test_a_session_whole_node_of_unknown_cores_says_its_worker_gets_one_cpu(monkeypatch):
    """Red on 440fcd6: whole_node=True on a partition the registry does not describe (Anvil's `wide`) sends no core
    count — hpc-bridge does not know the node's — and the template's default 1 binds the worker to one CPU; the terms
    said nothing of it."""
    app = await _session(monkeypatch)
    r = await _ensure_endpoint_up(app, shape="compute", account=ACCOUNT, partition="wide", whole_node=True)
    assert r.status == "needs_confirmation", r
    assert r.block.usable_cpus == 1
    assert "can use 1 CPU" in (r.notice or ""), r.notice


async def test_delta_a_whole_node_says_its_worker_gets_one_cpu(monkeypatch):
    """Red on 440fcd6. Delta's template renders `cores_per_node | default(1)` as Anvil's does, and its registry entry
    describes no partition, so hpc-bridge cannot send a node's cores there: the terms say what a row can use."""
    app = await _session(monkeypatch, template=DELTA_TEMPLATE, schema=DELTA_SCHEMA, eid="delta", version="4.19.0")
    r = await _ensure_endpoint_up(app, shape="compute", account="abcd-delta-gpu", whole_node=True)
    assert r.status == "needs_confirmation", r
    assert r.block.whole_node is True and r.block.usable_cpus == 1
    assert "can use 1 CPU" in (r.notice or ""), r.notice


# ---- 4. at run time: fewer workers or CPUs than the terms said ------------------------------------------------------

async def test_a_block_with_fewer_workers_and_cpus_than_the_terms_is_named(tmp_path, monkeypatch):
    """Red on 440fcd6: the field report's block reported 1 worker and its rows `nproc` 1 against terms of 128 and 128;
    status said nothing, and a block was lost to it."""
    app = await _campaign_world(tmp_path, monkeypatch, workers=1, nproc=1)
    pool = {**FIELD_POOL, "walltime": "00:15:00", "task_walltime_s": 60}
    ask = await _ask(app, pool)
    assert ask.phase == "needs_confirmation", ask
    out = await _ask(app, pool, confirm_spend=True)
    assert out.phase == "open", out
    cid = out.campaign.campaign_id
    b = await server._run_batch(app, command="echo row {x}", rows=[{"x": 0}], task_walltime_s=60.0, campaign_id=cid)
    s = None
    for _ in range(12):
        s = await server._status(app, b.batch_id, detail="page")
        if s.phase == "done":
            break
    assert s is not None and s.phase == "done", s
    assert s.results[0].nproc == 1
    for text in (s.notice or "", (await server._status(app, cid)).notice or ""):
        assert "1 worker" in text and "not the 128" in text, text
        assert "22614993" in text and "1 CPU" in text, text


async def test_rows_pinned_to_their_own_cpus_are_not_named(tmp_path, monkeypatch):
    """Green guard (new code only): a template that pins each worker to its own CPUs (Polaris's cpu_affinity) gives each
    row 1 CPU on a block of 128 workers — the block's rows reach all 128, as its terms said: nothing to name."""
    app = await _campaign_world(tmp_path, monkeypatch, workers=128, nproc=1)
    pool = {**FIELD_POOL, "walltime": "00:15:00", "task_walltime_s": 60}
    await _ask(app, pool)
    out = await _ask(app, pool, confirm_spend=True)
    cid = out.campaign.campaign_id
    b = await server._run_batch(app, command="echo row {x}", rows=[{"x": 0}], task_walltime_s=60.0, campaign_id=cid)
    s = None
    for _ in range(12):
        s = await server._status(app, b.batch_id, detail="page")
        if s.phase == "done":
            break
    assert s is not None and s.phase == "done" and s.results[0].nproc == 1, s
    for text in (s.notice or "", (await server._status(app, cid)).notice or ""):
        assert "fewer CPUs" not in text and "PARSL_WORKER_COUNT" not in text, text


# ---- 5. the docs --------------------------------------------------------------------------------------------------------

def test_the_skill_and_the_tool_say_what_a_rows_processes_can_use():
    """Red on 440fcd6: neither said what a row's processes can use on a block, nor that `nproc` at a row's start shows
    it."""
    import asyncio

    skill = (Path(server.__file__).resolve().parents[2] / "skills" / "driving-hpc" / "SKILL.md").read_text()
    tools = {t.name: t for t in asyncio.run(server.mcp.list_tools())}
    doc = tools["open_campaign"].description or ""
    for text in (skill, doc):
        assert "a row's processes" in text and "`nproc`" in text, text[-600:]
