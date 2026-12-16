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
4. The ALCF personal routes (Polaris, Crux): their compute nodes reach the exchange only through ALCF's proxy (A8), so
   `node_exchange: proxy` with Aurora's `node_proxy` (the user's call, 2026-12-16).
"""
from __future__ import annotations

import time
from types import SimpleNamespace

import pytest

from hpc_bridge import node_install, resources, sizing, stewards
from hpc_bridge.catalog.bundled import BundledCatalog
from hpc_bridge.facility.remote import profile_from_catalog_entry
from hpc_bridge.models import PartitionShape
from tests.test_stewards import HOUR, TOKEN, _world, no_login  # noqa: F401 - `no_login` is a fixture used below

ALCF_PROXY = "http://proxy.alcf.anl.gov:3128"


async def _shape(entry_id: str, partition: str) -> PartitionShape:
    entry = await BundledCatalog().get(entry_id)
    assert entry is not None
    [shape] = [s for s in entry.defaults.partitions or () if s.name == partition]
    return shape


# ---- 1 and 2: the floors, in the scheduler's MB ----------------------------------------------------------------------

def test_the_floors_are_megabytes_a_jobs_1000_and_a_blocks_its_worker_pool_beside():
    assert stewards.STEWARD_MIN_MEM_MB == 1000
    assert stewards.BLOCK_MIN_MEM_MB == stewards.STEWARD_MIN_MEM_MB + sizing.pool_mb(2) == 1456
    assert not hasattr(stewards, "STEWARD_MIN_MEM_GB") and not hasattr(stewards, "BLOCK_MIN_MEM_GB")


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
    ("delta", "gpuA40x4", {"cores": 1}, False),                        # 1000 MB, ~640 MB beside the pool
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


# ---- 3: Expanse's memory per core -----------------------------------------------------------------------------------

async def test_expanse_states_sdscs_default_memory_per_core_on_its_shared_nodes():
    """SDSC's Expanse user guide, Job Charge Considerations: "Each standard node core will be allocated 1 GB of
    memory" — written as 1000 MB, the reading never above what a core holds whether SDSC counts 1000 or 1024."""
    for part in ("shared", "debug"):
        shape = await _shape("expanse", part)
        assert shape.mem_per_core_mb == 1000, part
    compute = await _shape("expanse", "compute")
    assert compute.kind == "whole_node" and compute.mem_per_core_mb is None    # whole nodes: no default per core


# ---- 4: the ALCF personal routes reach the exchange through ALCF's proxy ---------------------------------------------

@pytest.mark.parametrize("entry_id", ["polaris", "crux"])
async def test_alcf_personal_routes_name_the_proxy_aurora_uses(entry_id):
    aurora = await BundledCatalog().get("aurora")
    entry = await BundledCatalog().get(entry_id)
    assert aurora is not None and entry is not None
    assert aurora.compute.node_proxy == ALCF_PROXY
    personal = entry.route("personal")
    assert personal.compute.node_exchange == "proxy"
    assert personal.compute.node_proxy == aurora.compute.node_proxy
    prof = profile_from_catalog_entry(personal, user="u", account="")
    assert (prof.node_exchange, prof.node_proxy) == ("proxy", ALCF_PROXY)


@pytest.mark.parametrize("entry_id", ["polaris", "crux"])
async def test_the_proxy_reaches_the_stewards_placement_and_its_node_config(tmp_path, monkeypatch, no_login,  # noqa: F811
                                                                            entry_id):
    entry = await BundledCatalog().get(entry_id)
    assert entry is not None
    prof = profile_from_catalog_entry(entry.route("personal"), user="u", account="")
    w = _world(tmp_path, on=True)
    w.app.facility.profile = SimpleNamespace(scheduler="slurm", scheduler_options=None, node_proxy=prof.node_proxy,
                                             node_exchange=prof.node_exchange)
    assert stewards._node_exchange(w.app) == "proxy"
    url = "https://exchange.example.org/v1"
    assert node_install.node_config(w.app, url) == {"exchange": url, "proxy": ALCF_PROXY}
    stewards.hand_token(w.app, TOKEN, time.time() + 48 * HOUR)
    got = await stewards.place(w.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    assert got.mailbox is not None and got.why_none is None, got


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
