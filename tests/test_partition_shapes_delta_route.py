"""The registry describes the partitions Anvil and Delta lacked, and Delta offers a personal route (the partitions read
live on 2026-12-09, free and read-only; Delta's personal route proven by the free check of 2026-12-09).

#310 gives a whole node on a facility endpoint the node's cores (`cores_per_node`), but only where the registry
describes the partition: Anvil's `wide`, `standard`, `gpu` and `highmem`, and every Delta partition, had no shape, so
a whole node there still bound its worker to 1 CPU, and their blocks had no cost. Every test here is red on main
before this change (9c33c7e; the first 22, below, on b02e142 too), and the review rounds' sections say what each
fixed:

1. Anvil: `wide` and `standard` hand out whole nodes of 128 cores, so a block there sends the node's cores; `gpu`
   bills per GPU (GRES/gpu=1.0) and gives 3750 MB per core; `highmem` enforces 7950 MB per core and bills CPU=4.0.
2. Delta bills under Slurm's PriorityFlags=MAX_TRES — a node's billing is the LARGEST of its weighted TRES, not their
   sum — which the registry now says (`PartitionShape.max_tres`), so the terms read what Slurm bills: never less, and
   not the sum, which on a whole node is three times the bill. Its partitions are slices of a node (DefMemPerCPU=1000).
3. Delta's personal route: an endpoint hpc-bridge stands up over SSH on `login.delta.ncsa.illinois.edu`, an NCSA
   password plus Duo at every login (`mfa-otp`), and what such a route needs says a second factor — a passcode, or a
   push you approve — never only a passcode.
4. On a node the registry does not size, CPU work is pointed at sized partitions without GPUs (Anvil's `gpu` is sized
   now, and bills GPUs only).

The worlds: the REAL registry entries (src/hpc_bridge/catalog/seed) and the facilities' published templates
(tests/mep_fixtures/live-2026-12-05)."""
from __future__ import annotations

import pytest

from hpc_bridge import resources
from hpc_bridge.catalog.bundled import BundledCatalog
from hpc_bridge.catalog.entry import partitions_raw_problems
from hpc_bridge.models import PartitionShape
from hpc_bridge.server import _ensure_endpoint_up
from tests.support.node_block import asks, node_jobs, on_node, submitted, yes  # noqa: F401 - the fixture
from tests.test_facility_cores import (
    ACCOUNT,
    DELTA_SCHEMA,
    DELTA_TEMPLATE,
    SEEDS,
    _cpus_per_task,
    _seed,
    _session,
)

DELTA_ACCOUNT = "abcd-delta-gpu"


def _shape(eid: str, name: str) -> PartitionShape:
    """Partition `name` as the registry's entry `eid` describes it (both routes inherit it)."""
    entry = next(e for e in BundledCatalog(SEEDS).entries() if e.id == eid)
    shape = resources.shape_of(entry.defaults.partitions, name)
    assert shape is not None, f"the registry does not describe {eid}'s {name!r}"
    return shape


def _cost(uec: dict, shape: PartitionShape, hours: float = 1.0) -> tuple[float, str]:
    """The most a block of `uec` on `shape` can bill in `hours`, as hpc-bridge's own SSH template sends it."""
    got = resources.charge(resources.effective(uec, shape, channel="ssh"), shape, hours * 3600)
    assert got is not None, uec
    return got


# ---- 1. Anvil -----------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("partition", ["wide", "standard"])
async def test_anvil_a_block_on_a_whole_node_partition_sends_its_128_cores(monkeypatch, partition):
    """Red on b02e142: `wide` and `standard` had no shape, so a block there was sent no core count — Anvil's template
    rendered its default 1, binding the worker of a billed 128-core node to one CPU — and its cost was not known."""
    app = await _session(monkeypatch)
    up = await _ensure_endpoint_up(app, shape="compute", account=ACCOUNT, partition=partition, confirm_spend=True)
    sent = app.built[-1]
    assert sent["exclusive"] is True and sent["cores_per_node"] == 128, sent
    assert _cpus_per_task(sent) == 128
    b = up.block
    assert (b.whole_node, b.cores_per_node, b.usable_cpus) == (True, 128, 128), b
    # CPU=1.0, 15 minutes and the 3 min a facility may bill past them
    assert b.max_charge == 38.4 and b.charge_basis == "128 cores × 0.3 h", b


def test_anvil_gpu_bills_per_gpu_and_highmem_per_enforced_core():
    """Red on b02e142 (neither described). `gpu`: TRESBillingWeights GRES/gpu=1.0 alone — a block bills its GPUs, a
    whole node all four; DefMemPerCPU=3750 with no MaxMemPerCPU (memory adds no CPUs). `highmem`: CPU=4.0, and
    MaxMemPerCPU=7950 enforced, so 16 GB on one core holds — and bills — three."""
    gpu = _shape("anvil", "gpu")
    assert (gpu.kind, gpu.cores, gpu.memory_gb, gpu.gpus, gpu.billing) == ("per_core", 128, 503.3, 4, {"gpu": 1.0})
    assert gpu.mem_per_core_mb == 3750 and gpu.max_mem_per_core_mb is None and gpu.max_mem_per_core_known
    assert _cost({"partition": "gpu", "cores_per_node": 8, "gpus_per_node": 1}, gpu) == (1.0, "1 GPU × 1 h")
    assert _cost({"partition": "gpu", "exclusive": True}, gpu) == (4.0, "4 GPUs × 1 h")
    high = _shape("anvil", "highmem")
    assert (high.kind, high.cores, high.memory_gb, high.billing) == ("per_core", 128, 1007.2, {"cpu": 4.0})
    assert high.mem_per_core_mb == high.max_mem_per_core_mb == 7950
    cost, basis = _cost({"partition": "highmem", "cores_per_node": 1, "mem_per_node": 16}, high)
    assert cost == 12.0 and basis.startswith("3 cores × 4 × 1 h"), basis
    for name in ("wide", "standard"):
        s = _shape("anvil", name)
        assert (s.kind, s.cores, s.memory_gb, s.billing) == ("whole_node", 128, 251.4, {"cpu": 1.0}), s


# ---- 2. Delta: MAX_TRES -------------------------------------------------------------------------------------------

# Delta's partitions, read live 2026-12-09 (`scontrol show partition`, `sinfo`): cores, memory per node (GB), GPUs,
# TRESBillingWeights (CPU per core, Mem per GB, GRES/gpu per GPU).
DELTA = {
    "cpu": (128, 251.6, 0, {"cpu": 1000.0, "mem_gb": 512.0}),
    "gpuA40x4": (64, 251.6, 4, {"cpu": 31.25, "mem_gb": 8.0, "gpu": 500.0}),
    "gpuA100x4": (64, 251.6, 4, {"cpu": 62.5, "mem_gb": 16.0, "gpu": 1000.0}),
    "gpuA100x8": (128, 2015.6, 8, {"cpu": 93.75, "mem_gb": 6.0, "gpu": 1500.0}),
    "gpuH200x8": (96, 2015.5, 8, {"cpu": 250.0, "mem_gb": 12.0, "gpu": 3000.0}),
}


@pytest.mark.parametrize("name", sorted(DELTA))
def test_delta_describes_its_partitions_billed_by_max_tres(name):
    """Red on b02e142: Delta's entry described no partition. Each is a slice of a node (DefMemPerCPU=1000 under
    CR_CORE_MEMORY; no per-core cap), and bills the largest of its weighted TRES (PriorityFlags=MAX_TRES)."""
    s = _shape("delta", name)
    cores, mem, gpus, billing = DELTA[name]
    assert (s.kind, s.cores, s.memory_gb, s.gpus, s.billing) == ("per_core", cores, mem, gpus, billing), s
    assert s.mem_per_core_mb == 1000
    # no per-core memory cap (MaxMemPerNode=UNLIMITED, no MaxMemPerCPU: read live 2026-12-09), so memory adds no cores
    assert s.max_mem_per_core_mb is None and s.max_mem_per_core_known and not resources.share_unknown(s)
    assert s.max_tres is True
    assert s.max_nodes_per_job == (1 if name == "gpuH200x8" else None)   # MaxNodes=1 on the H200 partition


def _slurm_bill(cores: int, mem_mb: float, gpus: int, w: dict[str, float]) -> float:
    """What Slurm bills an hour for one node holding `cores`, `mem_mb` and `gpus` under PriorityFlags=MAX_TRES: the
    MAX of the node's weighted TRES (slurm.schedmd.com/tres.html; Delta weights no global TRES)."""
    return max(cores * w.get("cpu", 0.0), mem_mb / 1024 * w.get("mem_gb", 0.0), gpus * w.get("gpu", 0.0))


# (the request hpc-bridge's SSH template sends, what Slurm allocates: cores, MB, GPUs); a slice that asks no memory
# gets DefMemPerCPU (1000 MB) a core, a whole node (`--exclusive`) at most the node's RealMemory (257637 MB)
A40_BLOCKS = [
    ({"cores_per_node": 1, "gpus_per_node": 1}, (1, 1000, 1)),
    ({"cores_per_node": 8, "gpus_per_node": 1}, (8, 8000, 1)),
    ({"cores_per_node": 32, "gpus_per_node": 1}, (32, 32000, 1)),         # its cores dominate
    ({"cores_per_node": 4, "gpus_per_node": 1, "mem_per_node": 100}, (4, 102400, 1)),   # its memory dominates
    ({"cores_per_node": 4, "gpus_per_node": 2, "mem_per_node": 100}, (4, 102400, 2)),
    ({"exclusive": True}, (64, 257637, 4)),
]


@pytest.mark.parametrize(("uec", "alloc"), A40_BLOCKS)
def test_a_delta_block_is_costed_at_what_max_tres_bills_never_less(uec, alloc):
    """Red on b02e142 (no shape, no cost). Every block on `gpuA40x4` is costed at what Slurm bills under MAX_TRES or
    more — never less — and within a billing unit of it an hour: not the sum of the weights, which reads a whole node
    at three times its bill (6012.8 for 2012.8)."""
    s = _shape("delta", "gpuA40x4")
    cost, basis = _cost({"partition": "gpuA40x4", **uec}, s)
    bill = _slurm_bill(*alloc, s.billing or {})
    assert bill <= cost <= bill + 1, (uec, cost, bill, basis)
    assert basis.startswith("max(") and "MAX_TRES" in basis, basis


def test_a_one_gpu_slice_on_delta_bills_its_gpu_as_one_a40_gpu_hour():
    """Red on b02e142. Delta charges one A40 GPU-hour 500 billing units (one A100 GPU-hour 1000): a 1-GPU, 8-core slice
    for half an hour is 250 — the GPU dominates — where the sum would read 406.2."""
    s = _shape("delta", "gpuA40x4")
    cost, basis = _cost({"partition": "gpuA40x4", "cores_per_node": 8, "gpus_per_node": 1}, s, hours=0.5)
    assert cost == 250.0, basis
    assert basis == ("max(8 cores × 31.25, 7.8 GB × 8, 1 GPU × 500) × 0.5 h (Slurm's MAX_TRES: the largest of them "
                     "bills)"), basis
    a100 = _shape("delta", "gpuA100x4")
    assert _cost({"partition": "gpuA100x4", "cores_per_node": 8, "gpus_per_node": 1}, a100)[0] == 1000.0


@pytest.mark.parametrize(("stewards_env", "gb"), [("0", "0.9"), ("1", "2")])
async def test_delta_facility_default_block_is_a_one_gpu_slice_costed_by_max_tres(monkeypatch, stewards_env, gb):
    """Red on b02e142: Delta's default block (the entry's `cores_per_node: 1` and `--gpus-per-node=1`, on `gpuA40x4`,
    whose template renders `exclusive` false) had no shape, so it read as the facility's default size, at no known
    cost, and its worker "can use 1 CPU, though the block may hold — and bill — the whole node". It is a 1-core, 1-GPU
    slice of a per-core partition, billed by its GPU: 500 an hour, 150 for its 15 minutes and the 3 a facility may bill
    past them — quoted, since the registry states Delta's allocation unit (2026-12-13, tests/test_allocation_units.py),
    as 0.15 GPU-hours (billing ÷ 1000).
    Its memory: 2000 MB with stewards on (the default since #390; #383, D1), the template's 0.9 GB with them off."""
    monkeypatch.setenv("HPC_BRIDGE_STEWARDS", stewards_env)
    app = await _session(monkeypatch, template=DELTA_TEMPLATE, schema=DELTA_SCHEMA, eid="delta", version="4.19.0")
    r = await _ensure_endpoint_up(app, shape="compute", account=DELTA_ACCOUNT)
    assert r.status == "needs_confirmation", r
    b = r.block
    assert (b.queue, b.whole_node, b.cores_per_node, b.gpus_per_node) == ("gpuA40x4", False, 1, 1), b
    assert (b.max_charge, b.charge_unit) == (0.15, "GPU-hours"), b
    assert (b.charge_basis or "").startswith(f"max(1 core × 31.25, {gb} GB × 8, 1 GPU × 500) × 0.3 h"), b.charge_basis
    assert "may hold — and bill — the whole node" not in (r.notice or ""), r.notice


async def test_delta_a_whole_node_sends_its_64_cores_and_costs_the_node(monkeypatch):
    """Red on b02e142: whole_node=True on Delta sent no core count (the template's 1 bound the worker to one CPU) and
    its cost was not known. Now the node's 64 cores; the terms count all of it — 64 cores, 4 GPUs and its 251.6 GB,
    the largest of which (memory: 2012.8) bills — for 15 minutes and the 3 a facility may bill past them: 603.84 billing
    units, 0.61 GPU-hours."""
    app = await _session(monkeypatch, template=DELTA_TEMPLATE, schema=DELTA_SCHEMA, eid="delta", version="4.19.0")
    up = await _ensure_endpoint_up(app, shape="compute", account=DELTA_ACCOUNT, whole_node=True, confirm_spend=True)
    sent = app.built[-1]
    assert sent["exclusive"] is True and sent["cores_per_node"] == 64, sent
    assert _cpus_per_task(sent, DELTA_TEMPLATE, "4.19.0") == 64
    b = up.block
    assert (b.whole_node, b.cores_per_node, b.usable_cpus) == (True, 64, 64), b
    assert (b.max_charge, b.charge_unit) == (0.61, "GPU-hours"), b
    assert (b.charge_basis or "").endswith(" = 603.84 billing units, 1000 per GPU-hour"), b.charge_basis


def test_delta_h200_takes_one_node_a_job():
    """Red on b02e142: nodes=2 on `gpuH200x8` (MaxNodes=1) was not refused: a block that never starts."""
    s = _shape("delta", "gpuH200x8")
    why = resources.refusal({"partition": "gpuH200x8", "nodes_per_block": 2}, s, named=["nodes_per_block"])
    assert why == "nodes=2 is over the cap of partition 'gpuH200x8': at most 1 node per job.", why


# ---- the model: max_tres -------------------------------------------------------------------------------------------

def test_max_tres_is_a_partition_fact_the_curator_can_write():
    """Red on b02e142: the key did not exist — the curator's check refused it, the lenient read dropped it, and the
    terms summed the weights. A value that is not a plain true is no claim (the sum, never less than the bill)."""
    assert partitions_raw_problems({"defaults": {"partitions": [{"name": "p", "max_tres": True}]}}) == []
    assert partitions_raw_problems({"defaults": {"partitions": [{"name": "p", "max_tres": "true"}]}}) == [
        "defaults.partitions[0].max_tres = 'true' is not usable"]   # read as false: the curator is told
    assert PartitionShape(name="p", max_tres=True).max_tres is True
    assert PartitionShape(name="p", max_tres="yes").max_tres is False and PartitionShape(name="p").max_tres is False
    w = {"cpu": 10.0, "mem_gb": 1.0, "gpu": 100.0, "node": 5.0}
    size = resources.Size(nodes=2, whole_node=False, cores=4, memory_gb=20.0, gpus=1)
    summed = resources.charge(size, PartitionShape(name="p", kind="per_core", billing=w), 3600)
    largest = resources.charge(size, PartitionShape(name="p", kind="per_core", billing=w, max_tres=True), 3600)
    assert summed is not None and summed[0] == 2 * (40 + 20 + 100 + 5)
    # the node weight is added on top of the largest: Slurm counts node-tied TRES in its MAX, so adding never reads less
    assert largest is not None and largest[0] == 2 * (100 + 5), largest
    assert largest[1].startswith("2 nodes × (max(4 cores × 10, 20 GB, 1 GPU × 100) + 5 per node) × 1 h"), largest[1]


# ---- 3. Delta's personal route -------------------------------------------------------------------------------------

_SECOND_FACTOR_NEEDS = (
    "SSH bootstrap on {host}: you need an account there, and its SSH login asks for a second factor every time (a "
    "one-time passcode from an authenticator app or token, or a push you approve). You sign in from your own "
    "terminal, which opens a shared connection hpc-bridge then reuses (login name, and key if you use one, from "
    "~/.ssh/config, or HPC_BRIDGE_SSH_USER / HPC_BRIDGE_SSH_KEY); hpc-bridge stands up a personal endpoint once, then "
    "reconnects to it with no further SSH, though taking it down may ask for the second factor again")


async def test_the_delta_seed_offers_both_routes_its_personal_one_proven_live_on_2026_12_09():
    """Delta's personal route (red on b02e142: one route, its facility endpoint), from the free live check of
    2026-12-09: hpc-bridge's bring-your-own probe of the login node, its proposal as confirmed (a scratch on the shared
    home, /u/<user>; its interface corrected to `hsn0.561` by the routes read that day: R2 below), the bring-up on a
    login node, a login shell, a teardown to `down`; nothing billed. Every NCSA login takes a password and Duo: the
    curated interactive login (`mfa-otp`), handed to the user before any SSH. Its env_setup is hpc-bridge's own venv
    line, which the bring-up builds over SSH; its blocks default to the facility route's partition, `gpuA40x4`, and
    inherit the entry's partitions."""
    from hpc_bridge.catalog.ingest import ingest
    from hpc_bridge.facility import endpoint_venv
    from hpc_bridge.facility.remote import profile_from_catalog_entry
    from tests.test_facility_routes import SEED_DIR

    delta = await BundledCatalog().get("delta")
    assert delta is not None and delta.routes() == ("facility", "personal")
    assert delta.compute_mep_uuid == "4a266c83-3c68-4a75-99b3-9c7459f2f7ef" and delta.ssh_host is None
    p = delta.route("personal")
    assert p.id == "delta-personal" and p.subject == "ncsa:delta-personal" and p.compute_mep_uuid is None
    assert p.ssh_host == "login.delta.ncsa.illinois.edu" and p.auth_method == "mfa-otp" and p.allocation is None
    assert (p.compute.scheduler, p.compute.interface) == ("slurm", "hsn0.561")
    assert p.compute.scratch_root == "/u/{user}/.hpc-bridge"
    assert endpoint_venv.is_line(p.compute.env_setup), p.compute.env_setup      # hpc-bridge's own venv line
    assert (p.defaults.partition, p.defaults.walltime, p.defaults.nodes_per_block, p.defaults.max_blocks) == (
        "gpuA40x4", "00:30:00", 1, 1)
    a40 = resources.shape_of(p.defaults.partitions, "gpuA40x4")                 # the entry's, inherited
    assert a40 is not None and a40.kind == "per_core" and a40.max_tres and p.defaults.extra is None
    assert "abcd-delta-gpu" in (p.account_hint or "") and p.account_required     # the facility's placeholder hint
    prof = profile_from_catalog_entry(p, user="x-u", account="")
    assert prof.endpoint_name == "hpc-bridge-delta-personal" and prof.name == "delta-personal"
    assert prof.scratch_root == "/u/x-u/.hpc-bridge"
    assert endpoint_venv.managed_venv(prof.env_setup) is not None, prof.env_setup
    assert delta.personal is not None and str(delta.personal.verified_on) == "2026-12-09"
    assert {r.route: r.proven for r in delta.route_summaries()}["personal"] == "proven live on 2026-12-09"
    assert delta.route_summaries()[1].needs == _SECOND_FACTOR_NEEDS.format(host="login.delta.ncsa.illinois.edu")
    docs: list = []
    client = type("_Client", (), {"ingest": lambda self, index_id, doc: docs.append(doc)})()
    assert ingest("idx", SEED_DIR / "ncsa-delta.yaml", client) == 1
    assert docs[0]["ingest_data"]["gmeta"][0]["content"]["personal"]["ssh_host"] == "login.delta.ncsa.illinois.edu"


async def test_an_interactive_login_needs_a_second_factor_a_passcode_or_a_push():
    """Red on b02e142: a `mfa-otp` route said its login "asks for a one-time passcode (from an authenticator app or
    token)" and that the user types "the passcode" — wrong for Delta, whose Duo may be a push the user approves. Now a
    second factor, either way; Expanse (TOTP) and Polaris (MobilePASS+) read the same words."""
    cat = BundledCatalog()
    polaris, expanse = [await cat.get(fid) for fid in ("polaris", "expanse")]
    assert polaris is not None and expanse is not None
    assert polaris.route_summaries()[1].needs == _SECOND_FACTOR_NEEDS.format(host="polaris.alcf.anl.gov")
    assert expanse.route_summaries()[0].needs == _SECOND_FACTOR_NEEDS.format(host="login.expanse.sdsc.edu")


# ---- 4. the way to more CPUs: CPU work is not pointed at a GPU partition -------------------------------------------

async def test_cpu_work_on_an_unsized_node_is_offered_sized_partitions_without_gpus(monkeypatch):
    """Red on b02e142: a whole node of a CPU partition the registry does not size was told "or a partition the
    registry sizes (…)" with a GPU partition among them — one that, on Anvil, bills GPUs only and takes no CPU-only
    job. GPU work is offered GPU partitions (review round 2 of #310); CPU work now partitions without GPUs."""
    entry = _seed("anvil")
    extra = [PartitionShape(name="cpu-x", kind="per_core", why="x"),
             PartitionShape(name="ai", kind="per_core", why="x", cores=96, memory_gb=512, gpus=4, billing={"gpu": 1.0})]
    entry = entry.model_copy(update={"defaults": entry.defaults.model_copy(update={
        "partitions": [*(entry.defaults.partitions or []), *extra]})})
    app = await _session(monkeypatch, entry=entry)
    r = await _ensure_endpoint_up(app, shape="compute", account=ACCOUNT, partition="cpu-x", whole_node=True)
    text = r.notice or ""
    assert "can use 1 CPU of the whole node it bills" in text, text
    offered = text.split("or a partition the registry sizes (", 1)[1].split(")", 1)[0].split(", ")
    assert "ai" not in offered and "gpu" not in offered and "shared" in offered, offered


# ==== review round 1 (on the first cut) =================================================================================
# R1. Delta's personal route asks its block's GPU by default (`Defaults.gpus_per_node`, the job's own `--gres=gpu:N`):
#     sbatch refuses a GPU-partition job that asks none, and the terms never said one was needed;
#     gpus=0 clears it, and a refusal names it as the route's default, never as the session's choice;
# R2. Delta's personal route binds its workers to `hsn0.561`, the VLAN its compute nodes are routed through (read live
#     2026-12-09), not the probe's `hsn0`; a VLAN's name renders as written. (Delta's per-core memory cap: known, none —
#     MaxMemPerNode=UNLIMITED, no MaxMemPerCPU, read live the same day — kept as it was);
# R3. a quote rounds UP to the cent: never under Slurm's bill (17 cores on gpuA40x4 for 15 min bill 132.8125);
# R4. Delta's facility route refuses a partition with no GPUs while its entry asks every block for one;
# R5. the personal route's own account hint; "at most 1 node per job".

def _delta_personal(**profile):
    """Delta's personal route as the server sees it: hpc-bridge's own endpoint over SSH (a warm fake), with a REAL
    SlurmFacility's config, its sizes and the registry's partitions (tests/test_resource_review_r2's `_expanse`);
    `profile`: MachineProfile fields replaced."""
    import dataclasses

    from hpc_bridge.facility.remote import SlurmFacility, profile_from_catalog_entry
    from hpc_bridge.profile import Profile
    from hpc_bridge.server import AppCtx
    from tests.test_resource_requests import _Sized
    from tests.test_spend_terms import _runners

    entry = next(e for e in BundledCatalog(SEEDS).entries() if e.id == "delta").route("personal")
    prof = dataclasses.replace(profile_from_catalog_entry(entry, user="u", account=DELTA_ACCOUNT), **profile)
    app = AppCtx(facility=_Sized(SlurmFacility(prof, cli=None)), profile=Profile())
    _runners(app)
    return app


@pytest.mark.usefixtures("node_jobs")
async def test_r1_delta_personal_route_asks_its_gpu_by_default_and_gpus_0_clears_it(tmp_path):
    """Red on the first cut (and on main, 9c33c7e): the personal route's default block on `gpuA40x4` went out as `partition=gpuA40x4,
    cores_per_node=8` with no GPU request — sbatch refuses it — and its terms read 125 with no GPU. Now 1 GPU by
    default, asked as the job's `--gres=gpu:1`, costed at what MAX_TRES bills (the GPU: 500 an hour, 275 for its 30
    minutes and the 3 a facility may bill past them: 0.28 GPU-hours); gpus=0 clears it."""
    w = on_node(_delta_personal(), tmp_path)
    app = w.app
    r = await _ensure_endpoint_up(app, shape="compute", account=DELTA_ACCOUNT)
    assert r.status == "needs_confirmation", r
    b = r.block
    assert (b.queue, b.whole_node, b.cores_per_node, b.gpus_per_node) == ("gpuA40x4", False, 8, 1), b
    assert (b.max_charge, b.charge_unit) == (0.28, "GPU-hours"), b
    assert (b.charge_basis or "").startswith("max(8 cores × 31.25, 7.8 GB × 8, 1 GPU × 500) × 0.55 h"), b.charge_basis
    await yes(w)
    assert len(submitted(w)) == 1 and {"--partition=gpuA40x4", "--cpus-per-task=8", "--gres=gpu:1"} <= set(asks(w)), asks(w)
    cleared = await _ensure_endpoint_up(app, shape="compute", gpus=0)
    assert not cleared.block.gpus_per_node and cleared.block.max_charge == 0.14, cleared.block   # 137.5 billing units
    await yes(w)
    assert len(submitted(w)) == 2 and not any("gpu:" in a or "gpus" in a for a in asks(w)), asks(w)


@pytest.mark.usefixtures("node_jobs")
async def test_r1_a_refusal_names_the_routes_gpu_default_as_the_routes_not_the_sessions():
    """Red on the first cut (and on main, 9c33c7e) (no GPU default). A route default the partition cannot give (a synthetic 8 GPUs a node, on
    4-GPU nodes) is refused naming it as the route's default and how to clear it — never "(chosen earlier this
    session)", which a GPU the user asked still reads. (On `cpu`, which has no GPUs, the default does not apply at all:
    review round 2, Q1.)"""
    app = _delta_personal(gpus_per_node=8)
    r = await _ensure_endpoint_up(app, shape="compute", account=DELTA_ACCOUNT, partition="gpuA40x4")
    text = r.notice or ""
    assert ("gpus=8 (this route's default, not a choice made this session: gpus=0 clears it) is more than a node of "
            "partition 'gpuA40x4' has (4 GPUs).") in text, text
    assert "chosen earlier" not in text, text
    ok = await _ensure_endpoint_up(app, shape="compute", account=DELTA_ACCOUNT, partition="gpuA40x4", gpus=0)
    assert ok.status == "needs_confirmation" and not ok.block.gpus_per_node, ok
    mine = _delta_personal()
    await _ensure_endpoint_up(mine, shape="compute", account=DELTA_ACCOUNT, gpus=2)
    again = await _ensure_endpoint_up(mine, shape="compute", partition="cpu")
    assert "gpus=2 (chosen earlier this session)" in (again.notice or ""), again.notice


def test_r2_delta_personal_route_binds_its_login_worker_to_the_vlan_its_nodes_route_through():
    """Red on the first cut (and on main, 9c33c7e) (`hsn0`, the probe's proposal). Nodes route via hsn0.561, read live
    2026-12-09; a worker dialling back to `hsn0` would never register. A VLAN's name, with its dot, reaches parsl's
    `address_by_interface` as written — a string, not a number — from the session's config and from the template's own
    default. (A block's node job dials nothing back: it has no use for the interface.)"""
    from hpc_bridge.facility.remote import SlurmFacility, profile_from_catalog_entry
    from hpc_bridge.profile import Profile
    from hpc_bridge.shapes import shape_config
    from tests.test_remote_facility import _render

    entry = next(e for e in BundledCatalog(SEEDS).entries() if e.id == "delta").route("personal")
    assert entry.compute.interface == "hsn0.561"
    fac = SlurmFacility(profile_from_catalog_entry(entry, user="u", account=DELTA_ACCOUNT), cli=None)
    tmpl, defaults = fac.config_template(Profile(mode="batch"))
    wire = fac.dispatch_uec({**defaults, **shape_config("login")})
    for sent in (wire, {k: v for k, v in wire.items() if k != "interface"}):   # the template's default too
        engine = _render(tmpl, sent)["engine"]
        assert engine["address"] == {"type": "address_by_interface", "ifname": "hsn0.561"}, engine


def test_r3_a_quote_rounds_up_to_the_cent_never_under_the_bill():
    """Red on the first cut (and on main, 9c33c7e): 17 cores on `gpuA40x4` for 15 minutes bill 531.25 × 0.25 = 132.8125, and the quote rounded
    half-to-even to 132.81 — under the bill. Now up to the cent: 132.82; an exact figure stays as it is."""
    s = _shape("delta", "gpuA40x4")
    assert _cost({"partition": "gpuA40x4", "cores_per_node": 17}, s, hours=0.25)[0] == 132.82
    assert _cost({"partition": "gpuA40x4", "cores_per_node": 8, "gpus_per_node": 1}, s, hours=0.5)[0] == 250.0
    third = resources.Size(nodes=1, whole_node=False, cores=1)
    flat = PartitionShape(name="p", kind="per_core", billing={"cpu": 1.0})
    assert resources.charge(third, flat, 1200)[0] == 0.34   # 1/3 h: 0.333… is quoted 0.34, not 0.33


async def test_r4_delta_facility_route_refuses_a_partition_with_no_gpus_while_its_entry_asks_one(monkeypatch):
    """Red on the first cut (and on main, 9c33c7e): on Delta's facility route `partition='cpu'` kept the entry's `#SBATCH --gpus-per-node=1` (its
    template's own key, sent on every partition): the terms said 1 GPU on a partition with none, and sbatch would
    refuse the job. Now refused in words, naming the line, the GPU partitions and the personal route."""
    app = await _session(monkeypatch, template=DELTA_TEMPLATE, schema=DELTA_SCHEMA, eid="delta", version="4.19.0")
    r = await _ensure_endpoint_up(app, shape="compute", account=DELTA_ACCOUNT, partition="cpu")
    text = r.notice or ""
    assert r.block is None or r.block.queue != "cpu", r                # refused: nothing set
    assert "partition 'cpu' has no GPUs" in text and "#SBATCH --gpus-per-node=1" in text, text
    assert "Nothing in this call was set or started" in text and "gpuA40x4" in text, text
    gpu = await _ensure_endpoint_up(app, shape="compute", account=DELTA_ACCOUNT, partition="gpuA100x4")
    assert gpu.status == "needs_confirmation" and gpu.block.gpus_per_node == 1, gpu


def test_r6_a_second_factor_handoff_names_a_push_as_well_as_a_passcode():
    """Red on main (9c33c7e: #313's terminal-first handoff): an `mfa-otp` login's handoff said it "asks for a one-time
    passcode" and that the user types "the passcode" in their terminal — Delta's Duo may be a push the user approves
    there, as the route's `needs` says. Now a second factor, either way, before the command; the in-chat fallback is
    still a passcode's alone."""
    from hpc_bridge.facility.remote import SshTarget
    from hpc_bridge.notices.connect import _needs_preauth_result

    t = SshTarget(host="h", user="u", control_dir="/tmp/cm")
    notice = _needs_preauth_result("delta-personal", t, otp_ok=True).notice
    first = notice.index(t.preauth_command())
    assert "a push to approve" in notice[:first], notice
    assert notice.index("complete_preauth(code)") > first and "CURRENT passcode" in notice[first:], notice


async def test_r5_the_personal_route_has_its_own_account_hint():
    """Red on the first cut (and on main, 9c33c7e): the personal route inherited the facility route's hint, which sends the user to their own SSH
    session for `accounts`; on the personal route the login shape runs it."""
    delta = await BundledCatalog().get("delta")
    assert delta is not None
    fac, own = delta.route("facility"), delta.route("personal")
    assert "your own SSH session" in (fac.account_hint or "")
    hint = own.account_hint or ""
    assert "abcd-delta-gpu" in hint and "shape='login'" in hint and "your own SSH session" not in hint, hint


# ==== review round 2 (on round 1's fix) =================================================================================
# Q1. The route's GPU default reaches every block of the route — the session's, a campaign's, a Job's, a swarm's — where
#     the partition's nodes have GPUs (or are not known to have none), and none where they have none: a switch to `cpu`
#     needs no gpus=0 first; the login shape never carries it (`terms.default_gpus`);
# Q2. a Job's slice is costed with the partition's default memory per core, and a partition whose billing weights are
#     known is never costed at "its CPUs, the default billing" (Delta: 8 an hour, for a bill of 500 or 8000);
# Q3. every figure of a cost rounds up to the cent: sched_channel.fig (a pool's, a Job's, a swarm's worst case),
#     BlockTerms.max_node_hours, and charge's tolerance holds a float's noise (1.1 × 3 h is 3.30);
# Q4. a campaign on Delta's facility route refuses a partition with no GPUs, as the session does;
# Q5. a whole node's terms say the GPUs it holds; the curator refuses `defaults.gpus_per_node` where nothing reads it.

def _pool_spec(**kw):
    from hpc_bridge.pool_backend import PoolSpec

    base = {"max_blocks": 1, "walltime": "00:30:00", "walltime_s": 1800.0, "task_walltime_s": 60.0,
            "drain_period_s": 60, "account": DELTA_ACCOUNT}
    return PoolSpec(**{**base, **kw})


def _job(app, **kw):
    from hpc_bridge import sched_jobs

    return sched_jobs.spec_of(app, command="true", session_id="default", account=DELTA_ACCOUNT,
                              partition=kw.get("partition"), nodes=None, cores=kw.get("cores"),
                              memory_gb=kw.get("memory_gb"), gpus=kw.get("gpus"), whole_node=kw.get("whole_node"),
                              walltime="00:30:00", array=None, depends_on=None)


def test_q1_a_campaign_on_the_personal_route_gets_the_routes_gpu_where_its_partition_has_gpus():
    """Red on round 1's fix (and on main, 9c33c7e): `_pool_uec` popped every size key, the route's GPU included — a pool block on `gpuA40x4` went
    out with no GPU (sbatch refuses it) and was quoted 250 an hour, half what it bills with one. Now 1 GPU, sent and
    quoted (500); on `cpu`, none (8000: its 8 cores); a pool's own gpus= stands."""
    import json
    import time

    from hpc_bridge import counterpart_pool, sched_jobs

    app, pool = _delta_personal(), counterpart_pool.CounterpartPoolBackend()
    plan = pool.plan(app, _pool_spec(), time.time() + 3600, "none")
    assert plan.config.get("gpus_per_node") == 1 and plan.terms.gpus_per_node == 1, plan.config
    assert plan.rate == 500.0, plan.terms.basis
    rec = {"id": "camp-1", "uec": json.dumps(plan.config), "terms": plan.terms.model_dump_json()}
    block = sched_jobs.job_header(app, job_id="job-1", spec=counterpart_pool._spec(app, rec, 900.0))
    assert "#SBATCH --gres=gpu:1" in block, block
    cpu = pool.plan(app, _pool_spec(partition="cpu"), time.time() + 3600, "none")
    assert "gpus_per_node" not in cpu.config and not cpu.terms.gpus_per_node, cpu.config
    assert cpu.rate == 8000.0, cpu.terms.basis
    own = pool.plan(app, _pool_spec(gpus=2), time.time() + 3600, "none")
    assert own.config.get("gpus_per_node") == 2 and own.rate == 1000.0, own.terms.basis


def test_q1_a_job_on_the_personal_route_gets_the_routes_gpu_where_its_partition_has_gpus():
    """Red on round 1's fix (and on main, 9c33c7e): a Job (`spec_of`, gpus=None) on `gpuA40x4` asked no GPU — sbatch refuses it — and its quote
    was 8 an hour. Now `#SBATCH --gres=gpu:1` and 500 an hour; on `cpu` none; gpus=0 clears it."""
    from hpc_bridge import sched_jobs

    app = _delta_personal()
    s = _job(app)
    assert (s.partition, s.gpus, s.rate) == ("gpuA40x4", 1, 500.0), s.basis
    script = sched_jobs.job_script(app, job_id="job-000000000001", envelope_id="env-1", spec=s, deadline=0.0)
    assert "#SBATCH --gres=gpu:1" in script, script
    cpu = _job(app, partition="cpu")
    assert cpu.gpus is None and cpu.rate == 8000.0, cpu.basis
    assert _job(app, gpus=0).gpus is None


def test_q1_a_swarm_on_the_personal_route_asks_the_routes_gpu_where_its_partition_has_gpus():
    """Red on round 1's fix (and on main, 9c33c7e): a swarm's job (`spec_of(gpus=None)`, whole nodes) asked no GPU on `gpuA40x4`. Now its request
    line asks the route's GPU; on `cpu`, none. (Its quote is the whole node's either way: all its GPUs bill.)"""
    from hpc_bridge import swarm

    app = _delta_personal()
    t = swarm.terms_for(app, agents=1, walltime="00:30:00", account=DELTA_ACCOUNT)
    assert "--gpus-per-node=1" in t.request and "--partition=gpuA40x4" in t.request, t.request
    cpu = swarm.terms_for(app, agents=1, walltime="00:30:00", queue="cpu", account=DELTA_ACCOUNT)
    assert "--gpus-per-node" not in cpu.request, cpu.request


def test_a_swarm_that_cuts_its_nodes_asks_for_all_their_gpus(monkeypatch):
    """The route asks 1 GPU a node by itself. Four shares of a 4-GPU node, a GPU each, passed the check against what the
    node has, and the job got one: its node program refused the cut once it ran, and billed. Every job of the swarm asks
    for all of them, at the same cost: a whole node bills all its GPUs either way."""
    from hpc_bridge import swarm, swarm_sched

    app = _delta_personal()

    def terms(**kw):
        return swarm.terms_for(app, agents=4, walltime="00:30:00", queue="gpuA100x4", account=DELTA_ACCOUNT, **kw)

    whole = terms()
    for each in (1, None):
        t = terms(slices_per_node=4, gpus_per_slice=each, max_nodes=2)
        assert "--gpus-per-node=4" in t.request and "--gpus-per-node=1" in whole.request, t.request
        assert t.rate == whole.rate, (t.rate, whole.rate)
        for spec in (swarm_sched._spec(app, t), swarm_sched._spec(app, t, 1, "00:10:00")):
            assert (spec.gpus, spec.rate) == (4, t.rate * spec.nodes), spec
    with pytest.raises(swarm.SwarmRefusal, match="need 8, and its job has 4 on a node of gpuA100x4"):
        terms(slices_per_node=4, gpus_per_slice=2)
    cpu = swarm.terms_for(app, agents=4, walltime="00:30:00", queue="cpu", account=DELTA_ACCOUNT, slices_per_node=4)
    assert "--gpus-per-node" not in cpu.request, cpu.request
    # where the registry does not say what a node has, the job has what the route asks for
    monkeypatch.setattr(swarm_sched.sched_jobs, "node_gpus", lambda spec: None)
    with pytest.raises(swarm.SwarmRefusal, match="need 4, and its job has 1 on a node of gpuA100x4"):
        terms(slices_per_node=4, gpus_per_slice=1)


@pytest.mark.usefixtures("node_jobs")
async def test_q1_the_session_switches_to_cpu_with_no_gpus_0_and_back_to_its_gpu():
    """Red on round 1's fix (and on main, 9c33c7e): a switch to `cpu` was refused for the route's GPU until gpus=0 was sent; switched back, the GPU
    stayed cleared. Now the default follows the partition; a GPU the user cleared stays cleared; the login shape never
    carries it."""
    from hpc_bridge import warmth

    app = _delta_personal()
    assert "gpus_per_node" not in warmth._seed_uec(app, "login")
    cpu = await _ensure_endpoint_up(app, shape="compute", account=DELTA_ACCOUNT, partition="cpu")
    assert cpu.block.queue == "cpu" and not cpu.block.gpus_per_node, cpu
    back = await _ensure_endpoint_up(app, shape="compute", partition="gpuA40x4")
    assert back.block.gpus_per_node == 1 and back.block.max_charge == 0.28, back.block   # 275 billing units
    await _ensure_endpoint_up(app, shape="compute", gpus=0)
    await _ensure_endpoint_up(app, shape="compute", partition="cpu")
    again = await _ensure_endpoint_up(app, shape="compute", partition="gpuA40x4")
    assert not again.block.gpus_per_node, again.block


def test_q2_a_job_slice_is_costed_with_the_partitions_default_memory_never_its_cpus_alone():
    """Red on round 1's fix (and on main, 9c33c7e): a Job's slice that asked no memory had none to cost, and a partition billing memory fell back to
    "its CPUs, the default billing": 8 an hour on Delta's `cpu`, where Slurm bills 8 cores × 1000. Now the memory the
    job gets (DefMemPerCPU × its cores, not sent) is costed: 8000. The job asks no memory it did not ask."""
    from hpc_bridge import sched_jobs

    app = _delta_personal()
    s = _job(app, partition="cpu", cores=8)
    assert s.rate == 8000.0 and "default billing" not in s.basis and s.memory_gb is None, s.basis
    script = sched_jobs.job_script(app, job_id="job-000000000002", envelope_id="env-1", spec=s, deadline=0.0)
    assert "--mem" not in script, script
    big = _job(app, cores=32)
    assert big.rate == 1000.0, big.basis   # its 32 cores outweigh its GPU


def test_q2_known_weights_are_never_costed_as_the_default_billing():
    """Red on round 1's fix (and on main, 9c33c7e): a slice whose memory is not known, on a partition that bills memory, was costed at its CPUs
    (8). Its cost is now the most it can be, a whole node's; and nothing known at all still says not known."""
    shape = PartitionShape(name="p", kind="per_core", cores=64, memory_gb=256.0,
                           billing={"cpu": 10.0, "mem_gb": 4.0}, max_tres=True)
    got = resources.rate_of(resources.Size(nodes=1, whole_node=False, cores=8), shape, "slurm")
    assert got is not None and got[0] == 1024.0 and "whole node" in got[2], got
    bare = PartitionShape(name="q", kind="per_core", cores=64)
    assert resources.rate_of(resources.Size(nodes=1, whole_node=False, cores=8), bare, "slurm")[0] == 8.0


def test_q3_every_cost_figure_rounds_up_to_the_cent():
    """Red on round 1's fix (and on main, 9c33c7e): `sched_channel.fig` (a pool's, a Job's and a swarm's worst case) and `max_node_hours` rounded to the
    nearest cent: 132.8125 read 132.81, a 20-minute block 0.33 node-hours. Now up to the cent (0.39 for the 20 minutes and
    the 3 a facility may bill past them: 0.3833…); a float's own noise is not rounded up (1.1 × 3 h is 3.30, in
    `charge` too)."""
    from hpc_bridge import sched_channel, terms, warmth
    from hpc_bridge.context import ShapeRuntime

    assert sched_channel.fig(132.8125) == "132.82" and sched_channel.fig(3.3000000000000003) == "3.3" and sched_channel.fig(2.0) == "2"
    app = _delta_personal()
    uec = {**warmth._seed_uec(app, "compute"), "walltime": "00:20:00"}
    assert terms.block_terms(app, ShapeRuntime(user_endpoint_config=uec)).max_node_hours == 0.39
    flat = PartitionShape(name="p", kind="per_core", billing={"cpu": 1.1})
    assert resources.charge(resources.Size(nodes=1, whole_node=False, cores=1), flat, 3 * 3600)[0] == 3.3


async def test_q4_a_campaign_on_deltas_facility_route_refuses_a_partition_with_no_gpus(tmp_path, monkeypatch):
    """Red on round 1's fix (and on main, 9c33c7e): `_facility_plan` checked only the pool's own gpus=, so `partition: cpu` was taken with the
    entry's `#SBATCH --gpus-per-node=1` riding every block (sbatch would refuse it). Now refused up front, in the
    session's words. (Delta's published template pins `init_blocks: 1`, which refuses every campaign there; a template
    that renders it stands in, so the check is the one met.)"""
    from hpc_bridge import server
    from tests.fakes import MEP_UUID
    from tests.support.facility_world import _Block
    from tests.support.facility_world import _mep_app as _world

    assert DELTA_TEMPLATE.count("init_blocks: 1") == 1
    template = DELTA_TEMPLATE.replace("init_blocks: 1", "init_blocks: {{ init_blocks | default(1) }}")
    entry = _seed("delta").model_copy(update={"compute_mep_uuid": MEP_UUID})
    block = _Block(tmp_path, MEP_UUID, scheduler="slurm", job="7", pin=None, workers=1)
    app = await _world(tmp_path, monkeypatch, template=template, schema=DELTA_SCHEMA, entry=entry, block=block)
    app.facility.endpoint_version = "4.19.0"
    app.batch_autoloop = False
    pool = {"max_blocks": 1, "walltime": "00:30:00", "task_walltime_s": 60, "account": DELTA_ACCOUNT}
    ask = await server._open_campaign(app, pool={**pool, "partition": "cpu"}, envelope={"deadline_hours": 8})
    assert ask.phase == "refused", ask
    assert "partition 'cpu' has no GPUs" in (ask.notice or "") and "#SBATCH --gpus-per-node=1" in (ask.notice or "")
    ok = await server._open_campaign(app, pool=dict(pool), envelope={"deadline_hours": 8})
    assert ok.phase == "needs_confirmation", ok


@pytest.mark.usefixtures("node_jobs")
async def test_q5_a_whole_nodes_terms_say_the_gpus_it_holds():
    """Red on round 1's fix (and on main, 9c33c7e): whole_node=True on `gpuA40x4` read "1 whole node (64 cores), 1 GPU" (the route's default) while
    its cost counted all 4. Now the terms say the 4 it holds."""
    app = _delta_personal()
    r = await _ensure_endpoint_up(app, shape="compute", account=DELTA_ACCOUNT, whole_node=True)
    assert r.block.gpus_per_node == 4 and "1 whole node (64 cores), 4 GPUs" in (r.notice or ""), r.notice


def test_q5_the_curator_refuses_a_gpu_default_nothing_reads():
    """Red on round 1's fix (and on main, 9c33c7e): `defaults.gpus_per_node` on a facility entry or a PBS SSH route would be published only to be
    ignored (only hpc-bridge's own Slurm template sends it). A Slurm SSH route's is taken; so is the Delta seed."""
    import yaml

    from hpc_bridge.catalog.entry import defaults_extra_raw_problems, personal_raw_problems

    said = "defaults.gpus_per_node is for an SSH entry on Slurm"
    pbs = defaults_extra_raw_problems({"compute": {"scheduler": "pbs"}, "defaults": {"gpus_per_node": 1}})
    mep = defaults_extra_raw_problems({"compute_mep_uuid": "x", "compute": {"scheduler": "slurm"},
                                       "defaults": {"gpus_per_node": 1}})
    assert any(said in p for p in pbs) and any(said in p for p in mep), (pbs, mep)
    assert defaults_extra_raw_problems({"compute": {"scheduler": "slurm"}, "defaults": {"gpus_per_node": 1}}) == []
    row = yaml.safe_load((SEEDS / "ncsa-delta.yaml").read_text())[0]
    assert personal_raw_problems(row) == [] and defaults_extra_raw_problems(row) == []
