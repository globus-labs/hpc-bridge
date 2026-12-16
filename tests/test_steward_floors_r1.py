"""PR #383, review round 1 and the user's decisions of 2026-12-16. Written failing first, against 11067884.

- Finding 1 (CONFIRMED): a block derived from a batch's rows held its defaulted memory to the cores' share in WHOLE GB
  rounded down: on Expanse (1000 MB a core, now in the registry) and on Delta one row's block was 2 cores and 1 GB, under
  the 2000 MB its cores get by default, so a row using its ~1 GB was OOM-killed. A derived block never asks less than its
  cores' own default; held to the share, in MB, where memory could add cores.
- D1: Delta's and Expanse's blocks that ask no memory ask 2000 MB where their cores' default is less, at the same rate
  (so a one-core block holds its steward) — the terms say it; no rate, partition or other facility moves.
- D2: the ALCF facility routes reach the exchange through ALCF's proxy too; both routes of one facility write one
  facility home's counterpart.json, so the proxy is a fact of the facility (the entry's compute), and both write the same.
- Finding 4: a facility block under the first build's 4 GB never builds the node program's venv in its own allocation:
  a steward there only where the facility home's venv is known ready (`small_install` otherwise).
"""
from __future__ import annotations

import base64
import json
import re
import time
from types import SimpleNamespace

import pytest

from hpc_bridge import node_install, resources, sizing, stewards
from hpc_bridge.catalog.bundled import BundledCatalog
from hpc_bridge.catalog.entry import CatalogEntry, personal_raw_problems
from hpc_bridge.models import PartitionShape

ALCF_PROXY = "http://proxy.alcf.anl.gov:3128"
URL = "https://exchange.example.org/v1"


async def _entry(entry_id: str) -> CatalogEntry:
    e = await BundledCatalog().get(entry_id)
    assert e is not None
    return e


async def _shape(entry_id: str, partition: str, route: str | None = None) -> PartitionShape:
    e = await _entry(entry_id)
    if route is not None:
        e = e.route(route)
    [shape] = [s for s in e.defaults.partitions or () if s.name == partition]
    return shape


# ---- finding 1: a derived block never asks less than its cores' own default ------------------------------------------

@pytest.mark.parametrize(("entry", "part"), [("expanse", "shared"), ("expanse", "debug"), ("delta", "gpuA40x4"),
                                             ("delta", "cpu")])
@pytest.mark.parametrize("rows", [1, 2, 4, 8])
async def test_a_derived_block_never_asks_less_than_its_cores_default(entry, part, rows):
    shape = await _shape(entry, part)
    b = sizing.derive_block(sizing.Sizing(cores=1, concurrency=rows), shape=shape)
    assert b.memory_gb is not None
    sent = resources.mem_mb(b.memory_gb)
    default = b.cores * shape.mem_per_core_mb
    assert sent >= default, (b, sent, default)
    # both say memory adds no cores there: the rows' need and the pool, whole GB (an enforced share's hold: below)
    assert shape.max_mem_per_core_known and shape.max_mem_per_core_mb is None
    assert sent >= rows * shape.mem_per_core_mb + sizing.pool_mb(rows + 1), (b, sent)


@pytest.mark.parametrize("rows", [1, 2, 4, 8])
def test_where_memory_may_add_cores_a_derived_block_is_exactly_its_cores_share(rows):
    """An enforced share, or none known: never above the cores' share (no core is added), never below their default —
    exactly the share, in MB (`--mem=<MB>M`)."""
    for shape in (PartitionShape(name="s", kind="per_core", cores=128, mem_per_core_mb=1000),
                  PartitionShape(name="a", kind="per_core", cores=128, memory_gb=251.4, mem_per_core_mb=1896,
                                 max_mem_per_core_mb=1896)):
        b = sizing.derive_block(sizing.Sizing(cores=1, concurrency=rows), shape=shape)
        assert resources.mem_mb(b.memory_gb) == b.cores * shape.mem_per_core_mb, (shape.name, b)
        assert resources.cores_for_memory(b.cores, b.memory_gb, shape) in (None, b.cores)


async def test_one_row_on_expanse_is_2_gb_not_1_gb():
    """The reviewer's repro: one row of one core on Expanse's `shared` had a block of 2 cores and 1 GB."""
    shape = await _shape("expanse", "shared")
    b = sizing.derive_block(sizing.Sizing(cores=1, concurrency=1), shape=shape)
    assert (b.cores, b.memory_gb) == (2, 2), b


def test_a_facility_templates_whole_gb_is_never_above_an_enforced_share():
    """A facility template takes whole GB: where memory could add cores (an enforced share, or one not known), the
    derived memory stays at or under the cores' share there (rounded down, as before) — never raised past it."""
    shared = PartitionShape(name="shared", kind="per_core", cores=128, memory_gb=251.4, mem_per_core_mb=1896,
                            max_mem_per_core_mb=1896, billing={"cpu": 1.0})
    b = sizing.derive_block(sizing.Sizing(cores=1, concurrency=1), shape=shared, whole_gb=True)
    assert float(b.memory_gb).is_integer() and resources.mem_mb(b.memory_gb) <= b.cores * 1896, b
    assert resources.cores_for_memory(b.cores, b.memory_gb, shared) == b.cores
    known_none = PartitionShape(name="cpu", kind="per_core", cores=128, memory_gb=251.6, mem_per_core_mb=1000,
                                max_mem_per_core_known=True)
    b = sizing.derive_block(sizing.Sizing(cores=1, concurrency=1), shape=known_none, whole_gb=True)
    assert b.memory_gb == 2 and resources.mem_mb(b.memory_gb) >= b.cores * 1000, b


def test_a_memory_the_rows_asked_for_is_still_never_held():
    shape = PartitionShape(name="shared", kind="per_core", cores=128, mem_per_core_mb=1000)
    b = sizing.derive_block(sizing.Sizing(cores=1, memory_mb=4096, concurrency=4), shape=shape)
    assert b.memory_gb == 17, b


def test_a_fraction_of_a_gb_past_hundredths_is_said_in_mb():
    """The terms say the real request: 2000 MB is 1.953125 GB, said as the MB it is; an asked 12.5 GB as asked."""
    assert resources._gb(2000 / 1024, False) == "2000 MB"
    assert resources._gb(12.5, False) == "12.5 GB" and resources._gb(2, False) == "2 GB"
    assert resources._gb(0.9765625, True).startswith("0.9 GB")    # a default per core: unchanged


# ---- D1: Delta's and Expanse's blocks that ask no memory ask 2000 MB, at the same rate -------------------------------

async def _ssh_facility(monkeypatch, entry_id: str):
    from hpc_bridge.binding import _facility_from_entry

    monkeypatch.setenv("HPC_BRIDGE_SSH_USER", "u")   # never reads the user's ssh config
    e = await _entry(entry_id)
    route = e.route("personal") if e.personal is not None else e
    fac = _facility_from_entry(route, account="")
    fac.takes_resources = True   # its endpoint configured by this hpc-bridge: its template renders a block's size
    return fac


def _uec(fac, **kw) -> dict:
    """A compute block's config as the route's defaults seed it (its `exclusive`), with `kw` asked."""
    base = {"compute": True, "walltime": "00:30:00"}
    if fac.profile.exclusive is not None:
        base["exclusive"] = fac.profile.exclusive
    return {**base, **kw}


@pytest.mark.parametrize(("entry_id", "part"), [("expanse", "debug"), ("expanse", "shared"), ("delta", "gpuA40x4"),
                                                ("delta", "cpu")])
async def test_a_one_core_block_asks_2000_mb_at_the_same_rate_and_the_wire_sends_it(monkeypatch, entry_id, part):
    fac = await _ssh_facility(monkeypatch, entry_id)
    shape = resources.shape_of(fac.profile.partitions, part)
    assert shape is not None and shape.block_memory_mb == 2000
    uec = _uec(fac, partition=part, cores_per_node=1, **({"gpus_per_node": 1} if shape.gpus else {}))
    size = fac.block_size(uec)
    assert (size.cores in (1, None)) and resources.mem_mb(size.send_mem) == 2000 and not size.memory_default, size
    bare = resources.Size(nodes=size.nodes, whole_node=size.whole_node, cores=size.cores,
                          memory_gb=resources.tenth_down((size.cores or 1) * shape.mem_per_core_mb / 1024),
                          memory_default=True, gpus=size.gpus, wire_slice=size.wire_slice)
    after, before = resources.rate_of(size, shape, "slurm"), resources.rate_of(bare, shape, "slurm")
    assert (after or (None, None))[:2] == (before or (None, None))[:2], (after, before)   # free (Expanse's debug: no
    # rate is known either way — its node's cores are not in the registry)
    wire = fac.dispatch_uec(dict(uec))
    assert "#SBATCH --mem=2000M" in (wire.get("scheduler_options") or ""), wire
    assert stewards.footprint_ok(whole_node=size.whole_node, memory_gb=size.send_mem, cores=size.cores, shape=shape,
                                 block=True) is True


async def test_a_block_of_more_cores_or_an_asked_memory_is_unchanged(monkeypatch):
    fac = await _ssh_facility(monkeypatch, "expanse")
    two = fac.block_size(_uec(fac, partition="shared", cores_per_node=2))
    assert two.send_mem is None and two.memory_default and resources.mem_mb(two.memory_gb) <= 2000, two
    asked = fac.block_size(_uec(fac, partition="shared", cores_per_node=1, mem_per_node=1))
    assert asked.send_mem == 1, asked


async def test_no_other_facility_states_a_block_memory():
    for e in BundledCatalog().entries():
        for route in e.routes():
            for s in e.route(route).defaults.partitions or ():
                if e.id not in ("delta", "expanse"):
                    assert s.block_memory_mb is None, (e.id, route, s.name)


async def test_an_export_handoff_sent_as_written_takes_no_block_memory(monkeypatch):
    fac = await _ssh_facility(monkeypatch, "expanse")
    size = fac.block_size(_uec(fac, partition="shared", cores_per_node=1), propose=False)
    assert size.send_mem is None, size


async def test_deltas_facility_route_asks_2_gb_where_it_is_free_and_nothing_on_cpu():
    """A facility template takes whole GB: 2 GB on a GPU partition bills the GPU either way; on `cpu`, 2 GB (1024
    billing) is above one core (1000), so nothing is added there."""
    from hpc_bridge.facility.mep import MEPFacility
    from tests.test_facility_cores import DELTA_SCHEMA, DELTA_TEMPLATE

    fac = MEPFacility.from_entry((await _entry("delta")).route("facility"), account=None)
    fac.template_text, fac.schema = DELTA_TEMPLATE, DELTA_SCHEMA
    fac.endpoint_version = "4.19.0"
    gpu = {"compute": True, "partition": "gpuA40x4", "cores_per_node": 1, "walltime": "00:15:00"}
    sent = fac.dispatch_uec(dict(gpu))
    assert sent.get("mem_per_node") == 2, sent
    assert fac.block_size(dict(gpu)).send_mem == 2
    cpu = {**gpu, "partition": "cpu"}
    assert "mem_per_node" not in fac.dispatch_uec(dict(cpu)) and fac.block_size(dict(cpu)).send_mem is None


# ---- D2: one facility home, one counterpart.json — the proxy is the facility's -------------------------------------

def _counterpart_json(fac) -> dict:
    """counterpart.json as the install writes it on the facility home (node_install.install_cmd's base64)."""
    app = SimpleNamespace(facility=fac)
    cmd = node_install.install_cmd(node_install.node_config(app, URL))
    m = re.search(r"printf %s '([A-Za-z0-9+/=]+)' \| base64 --decode > \"\$d/counterpart.json\"", cmd)
    assert m is not None
    return json.loads(base64.b64decode(m.group(1)))


@pytest.mark.parametrize("entry_id", ["polaris", "crux"])
async def test_both_alcf_routes_write_the_same_proxy_into_counterpart_json(monkeypatch, entry_id):
    from hpc_bridge.binding import _facility_from_entry
    from hpc_bridge.facility.mep import MEPFacility
    from hpc_bridge.facility.remote import SlurmFacility

    monkeypatch.setenv("HPC_BRIDGE_SSH_USER", "u")
    e = await _entry(entry_id)
    assert e.compute.node_exchange == "proxy" and e.compute.node_proxy == ALCF_PROXY
    facility = _facility_from_entry(e.route("facility"), account="")
    personal = _facility_from_entry(e.route("personal"), account="")
    assert isinstance(facility, MEPFacility) and isinstance(personal, SlurmFacility)
    assert personal.profile.scheduler == "pbs"
    assert _counterpart_json(facility) == _counterpart_json(personal) == {"exchange": URL, "proxy": ALCF_PROXY}
    for fac in (facility, personal):
        assert stewards._node_exchange(SimpleNamespace(facility=fac)) == "proxy"


async def test_aurora_names_the_same_proxy():
    assert (await _entry("aurora")).compute.node_proxy == ALCF_PROXY


async def test_a_personal_route_takes_the_facilitys_reach_and_may_not_say_another():
    e = await _entry("polaris")
    assert e.personal is not None and e.personal.compute.node_proxy is None   # one place: the entry's compute
    row = e.model_dump(mode="json")
    row["personal"]["compute"]["node_proxy"] = "http://other.example.org:3128"
    assert any("node_proxy" in p for p in personal_raw_problems(row)), personal_raw_problems(row)
    row["personal"]["compute"]["node_proxy"] = ALCF_PROXY                    # the same value: allowed
    assert not any("node_proxy" in p for p in personal_raw_problems(row))


# ---- finding 4: a small facility block never builds the venv -------------------------------------------------------

def _fac_app(memory_gb: float, *, landed: str | None = None):
    shape = PartitionShape(name="shared", kind="per_core", cores=128, memory_gb=251.4, mem_per_core_mb=1896)
    app = SimpleNamespace(state=SimpleNamespace(endpoint_id="eid-1"), facility=SimpleNamespace(endpoint_id="eid-1"),
                          steward_local=None)
    size = resources.Size(whole_node=False, cores=1, memory_gb=memory_gb, send_mem=memory_gb)
    if landed is not None:
        stewards.local(app).landed["eid-1"] = (time.time() + 48 * 3600, landed)
    return app, size, shape


@pytest.mark.parametrize(("memory_gb", "landed", "ok"), [
    (1.8, None, False),          # 1.8 GB, the home not known ready: never built in this block
    (1.8, "started", False),     # a build was started elsewhere, not known done
    (1.8, "ready", True),        # the home's venv was there: nothing is built
    (4.0, None, True),           # 4 GB: may build (the first build's floor)
])
def test_a_small_facility_block_builds_nothing(monkeypatch, memory_gb, landed, ok):
    from hpc_bridge import terms

    app, size, shape = _fac_app(memory_gb, landed=landed)
    monkeypatch.setattr(terms, "block_size", lambda a, uec: (size, shape))
    assert stewards.facility_builds_ok(app, {}) is ok
    assert stewards.BUILD_MIN_MEM_MB == 4096 and "small_install" in stewards.WHY_NONE


async def test_a_small_facility_blocks_placement_says_small_install(monkeypatch):
    from tests.swarm_world import FakeClock, FakeExchange
    from tests.test_facility_cores import ANVIL_SCHEMA, ANVIL_TEMPLATE
    from tests.test_stewards_mep import _mep

    hub = FakeExchange(FakeClock())
    monkeypatch.setattr("hpc_bridge.login.exchange_token", lambda app_factory=None: None)
    app = await _mep(monkeypatch, hub, on=True, footprint=False, template=ANVIL_TEMPLATE, schema=ANVIL_SCHEMA,
                     eid="anvil")
    from hpc_bridge import warmth

    uec = {**warmth._seed_uec(app, "compute"), "account": "abc"}          # the entry's default: one core on `shared`
    assert uec.get("cores_per_node") == 1 and uec.get("partition") == "shared", uec
    assert stewards.block_footprint(app, uec) is True                     # 1896 MB: a block's floor met
    got = await stewards._prepare_facility_block(app, uec, 900.0)
    assert got is not None and got.placement == stewards.Placement(None, "small_install"), got
    stewards.local(app).landed[app.state.endpoint_id] = (time.time() + 48 * 3600, "ready")
    got = await stewards._prepare_facility_block(app, uec, 900.0)
    assert got is not None and got.placement.mailbox is not None, got
