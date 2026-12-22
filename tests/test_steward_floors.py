"""The gaps the live stewards sweep's dry run found (PR #382, 2026-12-16) that kept a steward quietly absent from common
small jobs and blocks. Written failing first, against main at 892056b2:

1. The block's floor. A block's own steward process (~80 MB, A5) had to find 4 GB a node (§13 Q2's first build), so a
   one-core block was `small` everywhere: Anvil's facility route's default block (one core, 1896 MB) included. The rule
   now is the user's own bound for a job (1 GB, 2026-12-14), kept for what the user runs in a block beside the block's
   own worker pool (sizing.pool_mb): 1000 MB + a small block's pool of two workers = 1456 MB.
2. The unit. The floor is in the scheduler's MB, 1000 for "1 GB", and the check reads the exact MB a job holds — never
   the one-decimal GB the terms say (`tenth_down`: Delta's 1000 MB a core said 0.9 GB, under a 1.0 GB floor, so a
   one-core Delta job's steward had no process to carry it).
3. Expanse's memory per core, from SDSC's Expanse user guide ("Each standard node core will be allocated 1 GB of
   memory"), on `shared` and `debug`: a job's memory there was unknown, so it counted as small.
4. The ALCF routes (Polaris, Crux): their compute nodes reach the exchange only through ALCF's proxy (A8), so
   `node_exchange: proxy` with Aurora's `node_proxy` (the user's calls, 2026-12-16) — end to end in
   tests/test_steward_floors_r1.py, with review round 1's fixes.
"""
from __future__ import annotations

import dataclasses
from types import SimpleNamespace

import pytest

from hpc_bridge import resources, stewards
from hpc_bridge.catalog.bundled import BundledCatalog
from hpc_bridge.models import PartitionShape

ACCOUNT = "abc123456"


async def _shape(entry_id: str, partition: str) -> PartitionShape:
    entry = await BundledCatalog().get(entry_id)
    assert entry is not None
    [shape] = [s for s in entry.defaults.partitions or () if s.name == partition]
    return shape


# ---- 1 and 2: the floors, in the scheduler's MB ----------------------------------------------------------------------

def test_a_default_memory_is_read_exactly_never_as_the_words_say_it():
    """Delta's DefMemPerCPU=1000: the terms say 0.9 GB for one core (never more than it holds), the floor reads 1000."""
    delta = PartitionShape(name="gpuA40x4", kind="per_core", cores=64, memory_gb=251.6, gpus=4, mem_per_core_mb=1000,
                           max_mem_per_core_known=True)
    assert resources._slice_memory(1, delta)[0] == 0.9                      # the words: unchanged
    assert resources.default_memory_mb(1, delta) == 1000
    assert resources.default_memory_mb(3, delta) == 3000
    node_share = PartitionShape(name="main", cores=4, memory_gb=16.0)      # no DefMemPerCPU: the node's share, sent
    assert resources.default_memory_mb(1, node_share) == 4096 == resources.mem_mb(resources._slice_memory(1,
                                                                                                          node_share)[0])
    assert resources.default_memory_mb(1, PartitionShape(name="x")) is None
    assert resources.default_memory_mb(1, None) is None


@pytest.mark.parametrize(("kw", "mb"), [
    ({"whole_node": False, "memory_gb": None, "cores": 1}, 1000.0),         # Delta's one core, exactly
    ({"whole_node": False, "memory_gb": None, "cores": None}, 1000.0),      # no cores stated: at least one
    ({"whole_node": False, "memory_gb": 1.0, "cores": 1}, 1024.0),          # stated: the MB the scheduler is asked
    ({"whole_node": False, "memory_gb": 0.9, "cores": 1}, 922.0),
    ({"whole_node": True, "memory_gb": None, "cores": None}, 251.6 * 1024),
])
async def test_node_memory_mb(kw, mb):
    shape = await _shape("delta", "gpuA40x4")
    assert stewards.node_memory_mb(**kw, shape=shape) == pytest.approx(mb)


@pytest.mark.parametrize(("entry", "part", "kw", "ok"), [
    ("delta", "gpuA40x4", {"cores": 1}, True),                         # 1000 MB: the rounding bug, fixed
    ("delta", "cpu", {"cores": 1}, True),
    ("delta", "gpuA40x4", {"cores": 1, "memory_gb": 0.9}, False),      # 922 MB asked
    ("anvil", "shared", {"cores": 1}, True),                                # 1896 MB
    ("expanse", "shared", {"cores": 1}, True),                         # 1 GB a core (SDSC's guide)
    ("expanse", "debug", {"cores": 1}, True),
])
async def test_a_one_core_job_may_carry_its_nodes_steward_process(entry, part, kw, ok):
    shape = await _shape(entry, part)
    assert stewards.footprint_ok(whole_node=False, memory_gb=kw.get("memory_gb"), cores=kw["cores"],
                                 shape=shape) is ok


@pytest.mark.parametrize(("entry", "part", "kw", "ok"), [
    ("anvil", "shared", {"cores": 1}, True),                                # 1896 MB ≥ 1456: Anvil's 1-core block
    ("anvil", "debug", {"cores": None}, True),                              # a facility default: at least one core
    ("delta", "gpuA40x4", {"cores": 1}, False),                        # 1000 MB, ~544 MB beside the pool
    ("delta", "gpuA40x4", {"cores": 2}, True),                         # 2000 MB
    ("delta", "gpuA40x4", {"cores": 1, "memory_gb": 2}, True),         # 2048 MB asked
    ("expanse", "debug", {"cores": 1}, False),                         # 1000 MB
    ("expanse", "debug", {"cores": 1, "memory_gb": 2}, True),          # the same SU there: a core and 2 GB
    ("expanse", "shared", {"cores": 2}, True),
])
async def test_a_blocks_own_steward_process_keeps_a_jobs_floor_beside_its_worker_pool(entry, part, kw, ok):
    shape = await _shape(entry, part)
    assert stewards.footprint_ok(whole_node=False, memory_gb=kw.get("memory_gb"), cores=kw["cores"], shape=shape,
                                 block=True) is ok


def test_unknown_still_counts_as_small_and_whole_nodes_still_pass():
    for block in (False, True):
        assert stewards.footprint_ok(whole_node=False, memory_gb=None, cores=1, shape=None, block=block) is False
        assert stewards.footprint_ok(whole_node=True, memory_gb=None, cores=None, shape=None, block=block) is True


def test_the_host_floor_knob_counts_gb_as_the_floor_does(monkeypatch):
    """TEST ONLY (the fake shared-node cell): HPC_BRIDGE_STEWARD_TEST_HOST_GB in GB of 1000 MB, a job's floor only."""
    kw = {"whole_node": False, "memory_gb": None, "cores": 1,
          "shape": PartitionShape(name="s", kind="per_core", cores=4, memory_gb=4.0, mem_per_core_mb=500)}
    monkeypatch.delenv("HPC_BRIDGE_STEWARD_TEST_HOST_GB", raising=False)
    assert stewards.footprint_ok(**kw) is False                              # 500 MB
    monkeypatch.setenv("HPC_BRIDGE_STEWARD_TEST_HOST_GB", "0.5")
    assert stewards.footprint_ok(**kw) is True
    assert stewards.footprint_ok(**kw, block=True) is False                  # never a block's


def test_a_block_reads_the_memory_it_is_sent_or_its_default_exactly(monkeypatch):
    """block_footprint: a memory the wire sends is read as sent; a default (none sent) exactly, never its words."""
    from hpc_bridge import terms

    delta = PartitionShape(name="gpuA40x4", kind="per_core", cores=64, memory_gb=251.6, gpus=4, mem_per_core_mb=1000,
                           max_mem_per_core_known=True)
    sizes = {
        "default-2": resources.Size(whole_node=False, cores=2, memory_gb=1.9, memory_default=True),   # said 1.9
        "default-1": resources.Size(whole_node=False, cores=1, memory_gb=0.9, memory_default=True),
        "mep-default": resources.Size(whole_node=None, cores=2, memory_gb=1.9),       # a facility's, no flag set
        "sent-1.4": resources.Size(whole_node=False, cores=1, memory_gb=1.4, send_mem=1.4),
        "sent-2": resources.Size(whole_node=False, cores=1, memory_gb=2.0, send_mem=2.0),
    }
    monkeypatch.setattr(terms, "block_size", lambda app, uec: (sizes[uec["k"]], delta))
    app = SimpleNamespace()
    got = {k: stewards.block_footprint(app, {"k": k}) for k in sizes}
    assert got == {"default-2": True, "default-1": False, "mep-default": True, "sent-1.4": False, "sent-2": True}


# ---- 3: Expanse's memory per core, by its effect ---------------------------------------------------------------------

async def _expanse(monkeypatch, tmp_path, *, drop_memory: bool = False):
    """Expanse's personal route as hpc-bridge binds it (its real SlurmFacility from the seed), on an app; `drop_memory`:
    its partitions as the seed had them before this PR (no memory a core, no weights, no flags)."""
    from hpc_bridge.binding import _facility_from_entry
    from hpc_bridge.profile import Profile
    from hpc_bridge.server import AppCtx

    monkeypatch.setenv("HPC_BRIDGE_SSH_USER", "u")   # never reads the user's ssh config
    entry = await BundledCatalog().get("expanse")
    assert entry is not None
    fac = _facility_from_entry(entry, account=ACCOUNT)
    fac.takes_resources = True
    if drop_memory:
        fac.profile = dataclasses.replace(fac.profile, partitions=tuple(
            p.model_copy(update={"mem_per_core_mb": None, "block_memory_mb": None, "billing": None, "max_tres": False,
                                 "max_mem_per_core_known": False, "memory_gb": None})
            for p in fac.profile.partitions))
    app = AppCtx(facility=fac, profile=Profile())
    app.scratch_root = str(tmp_path / "scratch")
    return app


@pytest.mark.parametrize("partition", ["shared", "debug"])
async def test_expanse_a_one_core_job_may_carry_its_nodes_steward_process(monkeypatch, tmp_path, partition):
    """SDSC's Expanse user guide, Job Charge Considerations: "Each standard node core will be allocated 1 GB of
    memory" — 1000 MB in the seed. The job's own spec (sched_jobs.spec_of, as submit_job builds it) then holds a known
    memory, and its footprint passes the carrier floor; without it the memory was unknown, and counted as small."""
    from hpc_bridge import sched_jobs

    for drop, ok in ((False, True), (True, False)):
        app = await _expanse(monkeypatch, tmp_path, drop_memory=drop)
        spec = sched_jobs.spec_of(app, command="true", session_id="default", account=ACCOUNT, partition=partition,
                                  nodes=None, cores=1, memory_gb=None, gpus=None, whole_node=None, walltime="00:05:00",
                                  array=None, depends_on=None)
        assert stewards.footprint_ok(whole_node=spec.whole_node, memory_gb=spec.memory_gb, cores=spec.cores,
                                     shape=spec.shape) is ok, (drop, spec)


async def test_expanse_a_two_core_block_says_its_default_memory_and_gets_its_steward(monkeypatch, tmp_path):
    """The block's own sizing: two cores of `shared` hold 2000 MB by default — the terms say it, and its steward is
    placed; without the memory a core the block's memory was unknown (`small`)."""
    for drop, ok in ((False, True), (True, False)):
        app = await _expanse(monkeypatch, tmp_path, drop_memory=drop)
        uec = {"compute": True, "partition": "shared", "cores_per_node": 2, "exclusive": False,
               "walltime": "00:30:00"}
        size = app.facility.block_size(uec)
        assert (size.memory_default, size.memory_gb) == ((True, 1.9) if ok else (False, None)), size
        assert stewards.block_footprint(app, uec) is ok
    compute = await _shape("expanse", "compute")
    assert compute.kind == "whole_node" and compute.mem_per_core_mb is None    # whole nodes: no default per core


async def test_anvils_facility_route_default_block_of_one_core_gets_its_steward(monkeypatch):
    """End to end on the facility route, its published template read: the entry sends `cores_per_node: 1` on the
    per-core `shared` (a one-core slice, 1896 MB), which the 4 GB floor had made `small`."""
    from hpc_bridge import terms
    from hpc_bridge.server import _ensure_endpoint_up
    from tests.test_facility_cores import ACCOUNT, _session

    app = await _session(monkeypatch)
    up = await _ensure_endpoint_up(app, shape="compute", account=ACCOUNT, confirm_spend=True)
    assert up.block.cores_per_node == 1, up.block
    uec = dict(app.shapes["compute"].user_endpoint_config)
    size, shape = terms.block_size(app, uec)
    assert shape is not None and shape.name == "shared" and size.cores == 1 and size.send_mem is None, size
    assert stewards.block_footprint(app, uec) is True


async def test_expanse_a_size_the_partition_decides_on_shared_is_priced_not_unbounded(monkeypatch, tmp_path):
    """Review round 3, C2, by a size the partition decides (round 6: not submit_job(whole_node=True), which `shared`'s
    QOS cap keeps from ever starting — below). `shared` carries its billing weights; without its node's memory a size
    the partition decides (whole_node None, costed as a whole node) could not be priced at all. With the seed's
    243.3 GB it is 128 cores × 3600 an hour (MAX_TRES: the cores outweigh 243.3 GB × 1800), figured from the seed's
    weights and node alone."""
    app = await _expanse(monkeypatch, tmp_path)
    shape = resources.shape_of(app.facility.partitions, "shared")
    assert shape is not None and shape.billing is not None and shape.memory_gb
    decided = resources.Size(nodes=1, whole_node=None, cores=4, wire_slice=True)
    rate = resources.rate_of(decided, shape, "slurm")
    want = max(shape.cores * shape.billing["cpu"], shape.memory_gb * shape.billing["mem_gb"])
    assert rate is not None and rate[0] == want == 460800, rate
    assert resources.rate_of(decided, shape.model_copy(update={"memory_gb": None}), "slurm") is None   # before C2
    # priced is not startable: a whole node of `shared` is over its QOS cap (127 of 128 cores), which the block path
    # checks (resources.cores_cap) and jobs' whole_node path does not yet — a follow-up, on main too
    assert resources.cores_cap(shape.cores, 1, shape) == "over the QOS cap of 127 cores per job"
