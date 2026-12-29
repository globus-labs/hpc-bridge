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

import pytest

from hpc_bridge import server, template_render, uep_template
from hpc_bridge.catalog.bundled import BundledCatalog
from hpc_bridge.catalog.entry import CatalogEntry
from hpc_bridge.server import _ensure_endpoint_up
from tests.fakes import MEP_UUID
from tests.support.facility_world import _Block
from tests.support.facility_world import _mep_app as _world
from tests.support.node_block import node_jobs  # noqa: F401 - the fixture
from tests.test_mep_server import _Templated
from tests.test_spend_terms import _mep_app

LIVE = Path(__file__).resolve().parent / "mep_fixtures" / "live-2026-12-05"
ANVIL_TEMPLATE = (LIVE / "anvil.yaml.j2").read_text()
ANVIL_SCHEMA = json.loads((LIVE / "anvil.schema.json").read_text())
DELTA_TEMPLATE = (LIVE / "ncsa-delta.yaml.j2").read_text()
DELTA_SCHEMA = json.loads((LIVE / "ncsa-delta.schema.json").read_text())
POLARIS_TEMPLATE = (LIVE / "alcf-polaris.yaml.j2").read_text()
POLARIS_SCHEMA = json.loads((LIVE / "alcf-polaris.schema.json").read_text())
# Anvil's template with its core count its own: the shape of a facility whose template does not render a core key
FIXED_TEMPLATE = ANVIL_TEMPLATE.replace("cores_per_node: {{ cores_per_node | default(1) }}", "cores_per_node: 1")
SEEDS = Path(server.__file__).resolve().parent / "catalog" / "seed"
ACCOUNT = "abc123456"
# A partition the registry does not describe: its node's cores are not known, so a whole node there is sent none. (Anvil's
# `wide` and every Delta partition were such until the registry described them on 2026-12-09:
# tests/test_partition_shapes_delta_route.py.)
UNSIZED = "unsized"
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
    return uep_template.read(_render(wire, template, version), "cores_per_node", None)


async def _session(monkeypatch, template: str = ANVIL_TEMPLATE, schema: dict | None = None, eid: str = "anvil",
                   version: str = "4.16.0", entry: CatalogEntry | None = None):
    """connect_facility to the facility's endpoint through the real connect path, its published template read."""
    schema = ANVIL_SCHEMA if schema is None else schema
    monkeypatch.setattr("tests.test_spend_terms._Status", lambda: _Templated(schema, template, version=version))
    app, _res = await _mep_app(monkeypatch, entry or _seed(eid))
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
    assert uep_template.read(_render(sent), "exclusive", None) is False
    assert (up.block.whole_node, up.block.cores_per_node) == (False, 1)


# ---- 1. …and a campaign's pool ----------------------------------------------------------------------------------------

async def _campaign_world(tmp_path, monkeypatch, *, template: str = ANVIL_TEMPLATE, workers: int = 128, nproc=None,
                          eid: str = "anvil", schema: dict | None = None):
    """The facility endpoint of `eid`, Anvil's, bound as a session finds it (zero SSH); a campaign's rows run on a "block" that is this
    machine's bash with a Slurm job's environment, reporting `workers` (PARSL_WORKER_COUNT) and, where given, an
    `nproc` of its own (the CPUs a row sees at its start)."""
    entry = _seed(eid).model_copy(update={"compute_mep_uuid": MEP_UUID})
    block = _Block(tmp_path, MEP_UUID, scheduler="slurm", job="22614993", pin=None, workers=workers)
    if nproc is not None:
        (block.bin / "nproc").write_text(f"#!/bin/sh\necho {int(nproc)}\n")
        (block.bin / "nproc").chmod(0o755)
    app = await _world(tmp_path, monkeypatch, template=template, schema=schema or ANVIL_SCHEMA, entry=entry, block=block)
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


async def test_polariss_facility_route_asks_for_eagle_and_starts_nothing_on_prod(tmp_path, monkeypatch):
    """ALCF's published template takes `scheduler_options` whole: the value sent stands where its default (`home` alone)
    would, so the entry's names both filesystems. A block there is one node, and `prod` takes 10 or more: PBS would
    refuse it, so another queue is named, never nodes=, which a facility endpoint does not take."""
    def options(wire: dict) -> object:
        provider = _render(wire, POLARIS_TEMPLATE, "4.9.0")["engine"]["provider"]
        assert (provider["queue"], provider["select_options"]) == ("debug", "system=polaris")
        return provider["scheduler_options"]

    default = {"queue": "debug", "account": ACCOUNT}
    assert options(default) == "#PBS -l filesystems=home"
    app = await _session(monkeypatch, POLARIS_TEMPLATE, POLARIS_SCHEMA, "polaris", version="4.9.0")
    no = await _ensure_endpoint_up(app, shape="compute", account=ACCOUNT, partition="prod", confirm_spend=True)
    said = "takes no job of fewer than 10 nodes, and this one asks for 1: the scheduler refuses it. Ask for another queue ("
    assert said in no.notice and app.built == [], (no.notice, app.built)
    await _ensure_endpoint_up(app, shape="compute", account=ACCOUNT, confirm_spend=True)
    assert options(app.built[-1]) == "#PBS -l filesystems=home:eagle"
    camps = await _campaign_world(tmp_path, monkeypatch, template=POLARIS_TEMPLATE, workers=4, eid="polaris", schema=POLARIS_SCHEMA)
    pool = {k: v for k, v in FIELD_POOL.items() if k != "whole_node"}
    ask = await _ask(camps, {**pool, "partition": "debug"})
    assert ask.phase == "needs_confirmation", ask
    assert options(ask.user_endpoint_config) == "#PBS -l filesystems=home:eagle"
    no = await _ask(camps, {**pool, "partition": "prod"})                         # no size named
    assert no.phase == "refused" and said in no.notice, no


async def test_cruxs_facility_route_asks_for_eagle_as_well_as_home(monkeypatch):
    """Crux's published template is Polaris's with `system=crux` (read 2026-12-10)."""
    template = POLARIS_TEMPLATE.replace("system=polaris", "system=crux")
    app = await _session(monkeypatch, template, POLARIS_SCHEMA, "crux", version="4.20.0")
    await _ensure_endpoint_up(app, shape="compute", account=ACCOUNT, confirm_spend=True)
    provider = _render(app.built[-1], template, "4.20.0")["engine"]["provider"]
    assert (provider["queue"], provider["select_options"]) == ("debug", "system=crux")
    assert provider["scheduler_options"] == "#PBS -l filesystems=home:eagle"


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
    """Red on 440fcd6: whole_node=True on a partition the registry does not describe (then Anvil's `wide`; now a
    synthetic one, `UNSIZED`) sends no core count — hpc-bridge does not know the node's — and the template's default 1
    binds the worker to one CPU; the terms said nothing of it."""
    app = await _session(monkeypatch)
    r = await _ensure_endpoint_up(app, shape="compute", account=ACCOUNT, partition=UNSIZED, whole_node=True)
    assert r.status == "needs_confirmation", r
    assert r.block.usable_cpus == 1
    assert "can use 1 CPU" in (r.notice or ""), r.notice


async def test_delta_a_whole_node_says_its_worker_gets_one_cpu(monkeypatch):
    """Red on 440fcd6. Delta's template renders `cores_per_node | default(1)` as Anvil's does, so on a partition its
    registry entry does not describe (then every one; now a synthetic one) hpc-bridge cannot send a node's cores: the
    terms say what a row can use."""
    app = await _session(monkeypatch, template=DELTA_TEMPLATE, schema=DELTA_SCHEMA, eid="delta", version="4.19.0")
    r = await _ensure_endpoint_up(app, shape="compute", account="abcd-delta-gpu", partition=UNSIZED, whole_node=True)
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
    it. (The campaign guidance is the skill's reach.md, the part read with the reach tools on.)"""
    import asyncio

    skill = (Path(server.__file__).resolve().parents[2] / "skills" / "driving-hpc" / "reach.md").read_text()
    tools = {t.name: t for t in asyncio.run(server.mcp.list_tools())}
    doc = tools["open_campaign"].description or ""
    for text in (skill, doc):
        assert "a row's processes" in text and "`nproc`" in text, text[-600:]


# ==== review round 1 (on 6f41d67) =======================================================================================
# R1. an SSH pool's GPUs are its own size: checked whenever asked, and named as this call's;
# R2. the SSH pool's size refusal, proven (deleting it left every test green);
# R3. the run-time CPU rule: a row's nproc against its share, ⌊the terms' CPUs ÷ its block's workers⌋;
# R4. the run-time rule reads one aggregate, never the rows;
# R5. a whole node on a partition with a MaxCPUsPerNode below its cores sends the cap (the bill stays the whole node);
# R6. the wording: how to get more CPUs; a default block of unknown size says what a row can use; the docs narrowed to
#     facility templates that render a core count.

def _ssh(tmp_path, partitions=None):
    """A personal route over SSH, its pools hpc-bridge's own jobs (tests/test_campaign_phase3a's world: a 4-core, 16 GB whole-node `main`)."""
    from tests.test_campaign_phase3a import _world as _ssh_world

    return _ssh_world(tmp_path) if partitions is None else _ssh_world(tmp_path, partitions=partitions)


async def _ssh_ask(app, pool):
    from tests.test_campaign_phase3a import _open

    return await _open(app, pool)


SSH_POOL = {"max_blocks": 1, "walltime": "01:00:00", "task_walltime_s": 300, "partition": "main"}


@pytest.mark.usefixtures("node_jobs")
async def test_r2_an_ssh_pool_slice_of_a_whole_node_partition_is_refused(tmp_path):
    """Red on 440fcd6: `cores: 2` on the whole-node `main` was accepted (the whole node ran, the 2 unsaid)."""
    out = await _ssh_ask(_ssh(tmp_path).app, {**SSH_POOL, "cores": 2})
    assert out.phase == "refused" and "hands out whole nodes only" in (out.notice or ""), out
    assert "cores=2" in (out.notice or "") and "chosen earlier" not in (out.notice or "")


@pytest.mark.usefixtures("node_jobs")
async def test_r2_an_ssh_pool_memory_above_a_node_is_refused(tmp_path):
    """Red on 440fcd6: `memory_gb: 32` on 16 GB nodes was accepted."""
    out = await _ssh_ask(_ssh(tmp_path).app, {**SSH_POOL, "whole_node": True, "memory_gb": 32})
    assert out.phase == "refused" and "more than a node of partition 'main' has (16 GB)" in (out.notice or ""), out


@pytest.mark.usefixtures("node_jobs")
async def test_r1_an_ssh_pools_gpus_are_checked_and_named_as_its_own(tmp_path):
    """Red on 6f41d67: beside cores, gpus=8 on 4-GPU nodes was refused as "(chosen earlier this session)"; alone, it
    was accepted and would have sent `--gpus-per-node=8` (red on 440fcd6 too: both accepted)."""
    from hpc_bridge.models import PartitionShape

    gpu = PartitionShape(name="gpu", kind="per_core", cores=64, memory_gb=256.0, gpus=4, billing={"cpu": 1.0})
    for pool in ({**SSH_POOL, "partition": "gpu", "cores": 8, "gpus": 8}, {**SSH_POOL, "partition": "gpu", "gpus": 8}):
        out = await _ssh_ask(_ssh(tmp_path, partitions=(gpu,)).app, pool)
        assert out.phase == "refused", (pool, out)
        assert "gpus=8 is more than a node of partition 'gpu' has (4 GPUs)" in (out.notice or ""), out.notice
        assert "chosen earlier" not in (out.notice or ""), out.notice


async def _ran_one_row(app, pool):
    await _ask(app, pool)
    out = await _ask(app, pool, confirm_spend=True)
    cid = out.campaign.campaign_id
    b = await server._run_batch(app, command="echo row {x}", rows=[{"x": 0}], task_walltime_s=60.0, campaign_id=cid)
    s = None
    for _ in range(12):
        s = await server._status(app, b.batch_id, detail="page")
        if s.phase == "done":
            break
    assert s is not None and s.phase == "done", s
    return cid, s


async def test_r3_a_rows_share_of_cpus_under_block_affinity_is_no_shortfall(tmp_path, monkeypatch):
    """Red on 6f41d67 (green on 440fcd6, which named nothing): 3 workers pinned in blocks on 128 CPUs see ⌊128/3⌋ = 42
    each; nproc × workers (126 < 128) named a shortfall that is none."""
    app = await _campaign_world(tmp_path, monkeypatch, workers=3, nproc=42)
    cid, s = await _ran_one_row(app, {**FIELD_POOL, "walltime": "00:15:00", "task_walltime_s": 60})
    assert s.results[0].nproc == 42
    for text in (s.notice or "", (await server._status(app, cid)).notice or ""):
        assert "fewer CPUs" not in text, text


async def test_r3_a_shortfall_beside_several_workers_is_named(tmp_path, monkeypatch):
    """Green on 6f41d67 and after (the rule moved, the case holds; 440fcd6 named nothing): 4 workers each seeing 1 CPU
    of the terms' 128 — a share of 32 — is named."""
    app = await _campaign_world(tmp_path, monkeypatch, workers=4, nproc=1)
    cid, _s = await _ran_one_row(app, {**FIELD_POOL, "walltime": "00:15:00", "task_walltime_s": 60})
    text = (await server._status(app, cid)).notice or ""
    assert "fewer CPUs" in text and "22614993" in text, text


async def test_r4_the_run_time_rule_reads_one_aggregate_never_the_rows(tmp_path, monkeypatch):
    """Red on 6f41d67: `_short_words` loaded every row of every batch (`select *`, tails included) on each status call.
    Now one aggregate per call (`Ledger.nproc_by_block`): the field report's shortfall is still named with
    `Ledger.tasks` unusable."""
    from hpc_bridge import ledger_session, work_queue
    from hpc_bridge.ledger import Ledger

    app = await _campaign_world(tmp_path, monkeypatch, workers=1, nproc=1)
    cid, s = await _ran_one_row(app, {**FIELD_POOL, "walltime": "00:15:00", "task_walltime_s": 60})
    led = ledger_session.ledger_of(app)
    assert [g[:3] for g in led.nproc_by_block(campaign_id=cid)] == [("22614993", 1, 1)]
    assert [g[:3] for g in led.nproc_by_block(batch_id=s.batch_id)] == [("22614993", 1, 1)]

    def no_rows(*_a, **_k):
        raise AssertionError("loaded the rows")

    monkeypatch.setattr(Ledger, "tasks", no_rows)
    camp = led.campaign(cid)
    for text in (work_queue._short_words(app, camp), work_queue._short_words(app, camp, s.batch_id)):
        assert "fewer CPUs" in text and "1 worker" in text, text


CAPPED = {"name": "capped", "kind": "per_core", "why": "MaxCPUsPerNode=64", "cores": 128, "memory_gb": 251.4,
          "max_cores_per_node": 64, "billing": {"cpu": 1.0}}


async def test_r5_a_whole_node_under_max_cpus_per_node_sends_the_cap_and_bills_the_node(monkeypatch):
    """Red on 6f41d67: a whole node of a partition whose MaxCPUsPerNode (64) is below its cores (128) was sent
    cores_per_node 128 — a block that pends and never starts. Now the cap; the terms bill the whole node and say a row
    can use 64."""
    from hpc_bridge.models import PartitionShape

    entry = _seed("anvil")
    entry = entry.model_copy(update={"defaults": entry.defaults.model_copy(update={
        "partitions": [*(entry.defaults.partitions or []), PartitionShape(**CAPPED)]})})
    app = await _session(monkeypatch, entry=entry)
    r = await _ensure_endpoint_up(app, shape="compute", account=ACCOUNT, partition="capped", whole_node=True)
    assert r.status == "needs_confirmation", r
    assert "can use 64 CPUs of the 128 the block holds and bills" in (r.notice or ""), r.notice
    assert "Partition 'capped' lets a job use at most 64 CPUs of a node (MaxCPUsPerNode)" in (r.notice or "")
    up = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    sent = app.built[-1]
    assert sent["exclusive"] is True and sent["cores_per_node"] == 64, sent
    b = up.block
    assert (b.whole_node, b.cores_per_node, b.usable_cpus, b.max_charge) == (True, 128, 64, 38.4)


async def test_r6_a_whole_node_of_unknown_size_says_how_to_get_more(monkeypatch):
    """Red on 6f41d67: the sentence said what a row can use, not how to get more. (CPU work is offered the sized
    partitions without GPUs: Anvil's `gpu` is sized since 2026-12-09.)"""
    app = await _session(monkeypatch)
    r = await _ensure_endpoint_up(app, shape="compute", account=ACCOUNT, partition=UNSIZED, whole_node=True)
    text = r.notice or ""
    assert "can use 1 CPU of the whole node it bills" in text, text
    more = ("For more, ask for cores=N (the CPUs the work needs) without whole_node, or a partition the registry "
            "sizes (shared, debug, wholenode, wide, standard, highmem)")
    assert more in text, text


async def test_r6_a_default_block_of_unknown_size_says_what_a_row_can_use(monkeypatch):
    """Red on 6f41d67: Delta's default block (and Anvil's on `wide`) — then on partitions the registry did not
    describe; now a synthetic one — is sent 1 core and may bill the whole node, but usable 1 = cores 1, so the terms said
    nothing of it. (Delta's block asks a GPU: it is offered Delta's sized GPU partitions.)"""
    delta = await _session(monkeypatch, template=DELTA_TEMPLATE, schema=DELTA_SCHEMA, eid="delta", version="4.19.0")
    r = await _ensure_endpoint_up(delta, shape="compute", account="abcd-delta-gpu", partition=UNSIZED)
    text = r.notice or ""
    assert "can use 1 CPU, though the block may hold — and bill — the whole node" in text, text
    assert ("For more, ask for cores=N (the CPUs the work needs), or a partition the registry sizes (gpuA40x4, "
            "gpuA100x4, gpuA100x8, gpuH200x8, gpuA40x4-interactive).") in text, text
    anvil = await _session(monkeypatch)
    r = await _ensure_endpoint_up(anvil, shape="compute", account=ACCOUNT, partition=UNSIZED)
    assert "can use 1 CPU, though the block may hold — and bill — the whole node" in (r.notice or ""), r.notice


async def test_r6_a_template_with_its_own_count_says_so(tmp_path, monkeypatch):
    """Red on 6f41d67: where the template sets its own core count, no way to more was said (cores= is refused there)."""
    app = await _campaign_world(tmp_path, monkeypatch, template=FIXED_TEMPLATE)
    ask = await _ask(app, FIELD_POOL)
    assert "the facility's template sets that count itself, and hpc-bridge cannot send another" in ask.terms.basis


async def test_r6_a_slice_and_a_size_the_user_asked_say_nothing_more(monkeypatch):
    """Green on 6f41d67 and after (`usable_cpus` is new there): a slice (Anvil's `shared` default) and cores= asked on a
    partition that decides (its size_why says so) carry no usable-CPUs sentence."""
    app = await _session(monkeypatch)
    r = await _ensure_endpoint_up(app, shape="compute", account=ACCOUNT)
    assert r.block.whole_node is False and "A command or row on this block can use" not in (r.notice or ""), r
    r = await _ensure_endpoint_up(app, shape="compute", partition=UNSIZED, cores=64)
    assert r.block.usable_cpus == 64 and "A command or row on this block can use" not in (r.notice or ""), r


def test_r6_the_docs_say_a_whole_node_sends_cores_only_where_a_template_renders_them():
    """Red on 6f41d67: "a whole node sends the node's cores" read as true everywhere; hpc-bridge's own SSH template
    sends none, and its worker's step gets the job's CPUs. (The campaign guidance is the skill's reach.md.)"""
    import asyncio

    skill = (Path(server.__file__).resolve().parents[2] / "skills" / "driving-hpc" / "reach.md").read_text()
    doc = {t.name: t for t in asyncio.run(server.mcp.list_tools())}["open_campaign"].description or ""
    skill, doc = " ".join(skill.split()), " ".join(doc.split())
    assert "whose template renders a core count" in skill and "whose template renders a core count" in doc
    assert "On your own endpoint over SSH a whole node sets none" in skill, skill
    assert "hpc-bridge's own endpoint over SSH sends none" in doc, doc


# ==== review round 2 (on 5acd8b7 / 735cfa4) ==============================================================================
# S1. the campaign aggregate searches the campaign's rows by the task table's key, never scans the ledger's history;
# S2. a block named short stops being named once it has ended;
# S3. a pool's explicit whole_node: false says nothing more, as the session's does;
# S4. GPU work is offered only sized partitions with GPUs (none named where there are none).

class _SeenSql:
    """A ledger connection that records each statement it runs (the statement the code really sends)."""

    def __init__(self, con):
        self.con, self.seen = con, []

    def execute(self, sql, args=()):
        self.seen.append((sql, args))
        return self.con.execute(sql, args)

    def __getattr__(self, name):
        return getattr(self.con, name)


def test_s1_the_campaign_aggregate_searches_by_the_task_key(tmp_path):
    """Red on 735cfa4: the campaign scope joined on `batch.campaign_id`, which has no index, so SQLite ran `SCAN t`
    over every task row the ledger ever held on each status('camp-…') — 0.17 s at a 200k-row history, growing with it."""
    from hpc_bridge.ledger import Ledger

    led = Ledger.open(tmp_path / "state")
    con = led._con
    con.execute("begin")
    for b, camp in (("batch-old", None), ("batch-camp", "camp-x")):
        con.execute("insert into batch (id, created_at, command, task_walltime_s, state, campaign_id) "
                    "values (?,?,?,?,?,?)", (b, 1.0, "echo", 60.0, "done", camp))
        con.executemany("insert into task (batch_id, idx, row_json, state, job_id, workers, nproc) values (?,?,?,?,?,?,?)",
                        [(b, i, "{}", "done", "77", 1, 1) for i in range(5)])
    con.execute("commit")
    led._con = _SeenSql(con)
    try:
        assert [g[:3] for g in led.nproc_by_block(campaign_id="camp-x")] == [("77", 1, 1)]
        sql, args = led._con.seen[-1]
    finally:
        led._con = con
    plan = [str(r[3]) for r in con.execute("explain query plan " + sql, args)]
    assert not any(d.startswith(("SCAN t", "SCAN task")) for d in plan), plan
    assert any(d.startswith("SEARCH t") and "INDEX" in d for d in plan), plan


async def test_s2_a_block_named_short_stops_being_named_once_it_has_ended(tmp_path, monkeypatch):
    """Red on 735cfa4: the aggregate covers every row the campaign ever ran, so after one short block every later status
    repeated "Rows on block(s) X …" long after X had ended. Now named while it may still run (a row of it started less
    than the pool's walltime ago, as `_held_until` counts a healthy block)."""
    import time as _time

    from hpc_bridge import ledger_session, pool_terms, work_queue

    app = await _campaign_world(tmp_path, monkeypatch, workers=1, nproc=1)
    cid, s = await _ran_one_row(app, {**FIELD_POOL, "walltime": "00:15:00", "task_walltime_s": 60})
    camp = ledger_session.ledger_of(app).campaign(cid)
    assert "Rows on block(s) 22614993" in work_queue._short_words(app, camp)
    later = _time.time() + float(camp["walltime_s"]) + 1
    for clock in (work_queue, pool_terms):   # the queue's own, and what the pools' backends read
        monkeypatch.setattr(clock, "_now", lambda: later)
    for text in (work_queue._short_words(app, camp), work_queue._short_words(app, camp, s.batch_id)):
        assert "Rows on block(s)" not in text and "22614993" not in text, text


async def test_s3_a_pools_explicit_whole_node_false_says_nothing_more_as_the_sessions(tmp_path, monkeypatch):
    """Red on 735cfa4: on a partition the registry does not describe (then Anvil's `wide`), a pool's `whole_node:
    false` was told "a row's processes can use 1 CPU, though a block may hold — and bill — the whole node …", while
    ensure_endpoint_up(whole_node=False) said nothing."""
    base = {k: v for k, v in FIELD_POOL.items() if k != "whole_node"}
    app = await _campaign_world(tmp_path, monkeypatch)
    ask = await _ask(app, {**base, "partition": UNSIZED, "whole_node": False})
    assert ask.phase == "needs_confirmation", ask
    assert "a row's processes" not in ask.terms.basis, ask.terms.basis
    session = await _session(monkeypatch)
    r = await _ensure_endpoint_up(session, shape="compute", account=ACCOUNT, partition=UNSIZED, whole_node=False)
    assert "A command or row on this block can use" not in (r.notice or ""), r.notice


async def test_s4_gpu_work_is_offered_only_sized_partitions_with_gpus(monkeypatch):
    """Red on 735cfa4: on a GPU partition the way to more CPUs offered "a partition the registry sizes (shared, debug,
    wholenode)" — none with a GPU. Now only sized partitions with GPUs, and no list where there are none."""
    from hpc_bridge.models import PartitionShape

    unsized_gpu = {"name": "gpu-x", "kind": "per_core", "why": "x", "gpus": 4}    # its cores not known to the registry
    sized_gpu = {"name": "ai", "kind": "per_core", "why": "x", "cores": 96, "memory_gb": 512, "gpus": 4,
                 "billing": {"cpu": 1.0}}
    for extra, said in (([unsized_gpu, sized_gpu], ", or a partition the registry sizes (ai)."),
                        ([unsized_gpu], " without whole_node. ")):
        entry = _seed("anvil")
        # the seed's partitions without GPUs: its own sized `gpu` (described since 2026-12-09) would be offered too
        cpu_only = [p for p in entry.defaults.partitions or [] if not p.node_gpus]
        entry = entry.model_copy(update={"defaults": entry.defaults.model_copy(update={
            "partitions": [*cpu_only, *(PartitionShape(**p) for p in extra)]})})
        app = await _session(monkeypatch, entry=entry)
        r = await _ensure_endpoint_up(app, shape="compute", account=ACCOUNT, partition="gpu-x", whole_node=True)
        text = r.notice or ""
        assert "can use 1 CPU of the whole node it bills" in text, text
        assert said in text and "shared" not in text.split("For more", 1)[1], text


@pytest.mark.usefixtures("node_jobs")
async def test_a_queue_that_takes_no_small_job_refuses_a_campaign_and_a_job_before_the_ask(tmp_path):
    """A campaign's block is one node, so a queue of 10 nodes or more (ALCF Polaris's `prod`) never runs one, whether or
    not its size is named. A job there may ask for more nodes."""
    from hpc_bridge.models import PartitionShape
    from tests.test_batch_phase2a import _submit

    main = PartitionShape(name="main", kind="whole_node", cores=4, memory_gb=16, gpus=0)
    big = main.model_copy(update={"name": "prod", "min_nodes_per_job": 3})
    app = _ssh(tmp_path, (main, big)).app
    out = await _ssh_ask(app, {**SSH_POOL, "partition": "prod"})
    assert out.phase == "refused" and "fewer than 3 nodes" in (out.notice or ""), out
    assert "3 nodes or more" not in out.notice and "another partition (main)" in out.notice, out.notice
    assert (await _ssh_ask(app, SSH_POOL)).phase == "needs_confirmation"
    job = await _submit(app, partition="prod")
    assert job.phase == "refused" and "fewer than 3 nodes" in (job.notice or "") and "3 nodes or more" in job.notice, job
    assert (await _submit(app, partition="prod", nodes=3)).phase == "needs_confirmation"
