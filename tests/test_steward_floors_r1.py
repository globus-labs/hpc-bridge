"""PR #383, review rounds 1 and 2 and the user's decisions of 2026-12-16. Round 1 written failing first against
11067884, round 2 against 2bd56e6a.

- Finding 1 (round 1, CONFIRMED): a block derived from a batch's rows held its defaulted memory to the cores' share in
  WHOLE GB rounded down: on Expanse (1000 MB a core, now in the registry) and on Delta one row's block was 2 cores and
  1 GB, under the 2000 MB its cores get by default, so a row using its ~1 GB was OOM-killed. A derived block never asks
  less than its cores' own default; held to the share, in MB, where memory could add cores. Its quote moves nowhere in
  the registry: where memory bills by itself, summed (DeltaAI), it is held as before (round 2, F5) — the reviewer's
  sweep below.
- D1: with stewards on (round 2, F6), Delta's and Expanse's `shared` blocks that ask no memory ask 2000 MB where their
  cores' default is less, only where the rate is SHOWN the same (round 2: a rate not known adds nothing, F3; an
  enforced share adds nothing, F4). With stewards off, every block is what it was on main.
- Round 2, F1: Expanse `shared`'s billing weights are in the registry, so a memory there bills (16 GB on one core:
  8 SU an hour). Every expected bill here is figured from the seed's TRESBillingWeights alone.
- D2: the ALCF facility routes reach the exchange through ALCF's proxy too; both routes of one facility write one
  facility home's counterpart.json, so the proxy is a fact of the facility (the entry's compute), and both write the same.
- Finding 4 / round 2, F2: a facility block under the first build's 4 GB never builds the node program's venv in its own
  allocation: a steward there only where the facility home's venv is known ready — this process's lay-down said so, or
  the ledger does (`steward_home`, for this build) — else `small_install`, and that block sends a check-only lay-down,
  so a session of small blocks alone reaches ready once the home is built.
"""
from __future__ import annotations

import asyncio
import base64
import json
import math
import re
from types import SimpleNamespace

import pytest

from hpc_bridge import node_install, resources, sizing, stewards
from hpc_bridge.catalog.bundled import BundledCatalog
from hpc_bridge.catalog.entry import CatalogEntry, personal_raw_problems
from hpc_bridge.models import PartitionShape

ALCF_PROXY = "http://proxy.alcf.anl.gov:3128"
URL = "https://exchange.example.org/v1"

# The partitions' TRESBillingWeights as read live and written in the seeds' comments — the bills below are figured
# from these alone, never from hpc-bridge's own rate rule: (per core, per GB, per GPU, MAX_TRES).
WEIGHTS = {
    ("delta", "gpuA40x4"): (31.25, 8.0, 500.0, True),
    ("delta", "cpu"): (1000.0, 512.0, 0.0, True),
    ("expanse", "shared"): (3600.0, 1800.0, 0.0, True),
    ("deltaai", "ghx4"): (13.888888, 9.06195, 1000.0, False),
}


def _bill(key: tuple[str, str], cores: int, mem_mb: float, gpus: int = 0) -> float:
    """Slurm's billing an hour for one node of `key`'s partition holding `cores`, `mem_mb` and `gpus`."""
    cpu, mem, gpu, max_tres = WEIGHTS[key]
    terms = [cores * cpu, mem_mb / 1024 * mem, gpus * gpu]
    return max(terms) if max_tres else sum(terms)


async def _entry(entry_id: str) -> CatalogEntry:
    e = await BundledCatalog().get(entry_id)
    assert e is not None
    return e


async def _shape(entry_id: str, partition: str) -> PartitionShape:
    e = await _entry(entry_id)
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
    if resources.enforced_share_mb(shape) or resources.share_unknown(shape):   # memory could add cores: never over
        assert sent == default, (b, sent, default)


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
    rate = resources.rate_of(resources.Size(whole_node=False, cores=b.cores, memory_gb=b.memory_gb,
                                            send_mem=b.memory_gb), shape, "slurm")
    assert rate is not None and rate[0] == pytest.approx(_bill(("expanse", "shared"), 2, 2048)) == 7200


@pytest.mark.parametrize("gpus", [0, 1])
async def test_deltaais_derived_block_holds_its_memory_as_before_so_its_quote_does_not_move(gpus):
    """Round 2, F5: DeltaAI's weights are summed in the registry (its per-GPU default memory is not modelled, so
    `max_tres` stays false), so every GB a derived block asks bills. Its defaulted memory is held as before — the cores'
    share in whole GB rounded down: one row of one core is 2 cores and 1 GB, 36.84 an hour (+ 1000 a GPU), not 45.90."""
    shape = await _shape("deltaai", "ghx4")
    b = sizing.derive_block(sizing.Sizing(cores=1, gpus=gpus, concurrency=1), shape=shape)
    assert (b.cores, b.memory_gb, b.gpus) == (2, 1, gpus), b
    rate = resources.rate_of(resources.Size(whole_node=False, cores=2, memory_gb=1, send_mem=1, gpus=gpus or None),
                             shape, "slurm")
    want = _bill(("deltaai", "ghx4"), 2, 1024, gpus)
    assert rate is not None and rate[0] == pytest.approx(want) and round(want - 1000 * gpus, 2) == 36.84


def _old_gb(rows: int, k: int, shape: PartitionShape, workers_fixed: int | None = None) -> int:
    """`block_gb` before PR #383 (main at 892056b2), for a defaulted row memory: the need in whole GB, held to the
    cores' share rounded down."""
    m = sizing.row_memory_mb(sizing.Sizing(cores=k, concurrency=rows), shape)
    gb = max(1, math.ceil((rows * m + sizing.pool_mb(workers_fixed or rows + 1)) / 1024))
    share = resources.enforced_share_mb(shape) or shape.mem_per_core_mb
    if share:
        gb = min(gb, max((rows * k + 1) * share // 1024, math.ceil(rows * m / 1024), 1))
    return gb


def _held_rate(cores: int, memory_gb: float, gpus: int, shape: PartitionShape, sched: str) -> tuple[int, float | None]:
    held = resources.cores_for_memory(cores, memory_gb, shape) or cores
    r = resources.rate_of(resources.Size(whole_node=False, cores=held, memory_gb=memory_gb, send_mem=memory_gb,
                                         gpus=gpus or None), shape, sched)
    return held, (r[0] if r else None)


def test_the_reviewers_sweep_no_derived_block_holds_more_cores_or_quotes_more_than_before():
    """The reviewer's sweep (round 2, scratchpad/r1/compare.py), as a test: every partition of every seeded route,
    rows of 1–16 cores with and without a GPU, 1–32 at once, on hpc-bridge's own template and a facility's whole GB.
    Against main's hold: never more cores held, never a higher quote; and on hpc-bridge's own template never under the
    cores' default, but where memory bills by itself (DeltaAI, held as before)."""
    worse: list[tuple] = []
    for e in BundledCatalog().entries():
        for route in e.routes():
            r = e.route(route)
            sched = r.compute.scheduler or "slurm"
            for shape in r.defaults.partitions or ():
                if shape.kind == "whole_node":
                    continue
                summed = bool((shape.billing or {}).get("mem_gb")) and not shape.max_tres
                for k in (1, 2, 4, 16):
                    for g in (0, 1):
                        for n in (1, 2, 3, 4, 8, 16, 32):
                            for whole in (False, True):
                                try:
                                    b = sizing.derive_block(sizing.Sizing(cores=k, gpus=g, concurrency=n), shape=shape,
                                                            whole_gb=whole)
                                except sizing.SizingRefusal:
                                    continue
                                if b.whole_node or b.memory_gb is None:
                                    continue
                                c1, r1 = _held_rate(b.cores, b.memory_gb, b.gpus, shape, sched)
                                c0, r0 = _held_rate(b.cores, _old_gb(n, k, shape), b.gpus, shape, sched)
                                if c1 > c0 or (r0 is not None and r1 is not None and r1 > r0 + 1e-9):
                                    worse.append((r.id, shape.name, k, g, n, whole, (c0, r0), (c1, r1)))
                                if (not whole and not summed and shape.mem_per_core_mb
                                        and resources.mem_mb(b.memory_gb) < b.cores * shape.mem_per_core_mb):
                                    worse.append((r.id, shape.name, k, g, n, "under default", b))
    assert worse == [], worse[:8]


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


# ---- round 2, F1: Expanse `shared`'s memory bills --------------------------------------------------------------------

@pytest.mark.parametrize(("memory_gb", "su_h"), [(16, 8.0), (2000 / 1024, 1.0), (None, 1.0)])
async def test_expanse_shared_quotes_its_memory_as_sdsc_bills_it(memory_gb, su_h):
    """One core and 16 GB is 8 SU an hour (SDSC: the larger of the cores and the memory's share, 2 GB a core); 2000 MB
    and the default stay one core's."""
    shape = await _shape("expanse", "shared")
    size = resources.Size(whole_node=False, cores=1, memory_gb=memory_gb or 0.9, memory_default=memory_gb is None,
                          send_mem=memory_gb)
    rate = resources.rate_of(size, shape, "slurm")
    want = _bill(("expanse", "shared"), 1, (memory_gb or 1000 / 1024) * 1024)
    assert want / 3600 == pytest.approx(su_h)
    assert rate is not None and rate[0] == pytest.approx(want), rate


# ---- D1: with stewards on, a one-core block asks 2000 MB where that is shown free -----------------------------------

async def _ssh_facility(monkeypatch, entry_id: str, *, on: bool = True):
    from hpc_bridge.binding import _facility_from_entry

    monkeypatch.setenv("HPC_BRIDGE_SSH_USER", "u")   # never reads the user's ssh config
    e = await _entry(entry_id)
    route = e.route("personal") if e.personal is not None else e
    fac = stewards.bind_facility(_facility_from_entry(route, account=""), on)
    fac.takes_resources = True   # its endpoint configured by this hpc-bridge: its template renders a block's size
    return fac


def _uec(fac, **kw) -> dict:
    """A compute block's config as the route's defaults seed it (its `exclusive`), with `kw` asked."""
    base = {"compute": True, "walltime": "00:30:00"}
    if fac.profile.exclusive is not None:
        base["exclusive"] = fac.profile.exclusive
    return {**base, **kw}


@pytest.mark.parametrize(("entry_id", "part"), [("expanse", "shared"), ("delta", "gpuA40x4"), ("delta", "cpu")])
async def test_a_one_core_block_asks_2000_mb_at_the_same_bill_and_the_wire_sends_it(monkeypatch, entry_id, part):
    fac = await _ssh_facility(monkeypatch, entry_id)
    shape = resources.shape_of(fac.profile.partitions, part)
    assert shape is not None and shape.block_memory_mb == 2000
    gpus = 1 if shape.gpus else 0
    uec = _uec(fac, partition=part, cores_per_node=1, **({"gpus_per_node": 1} if gpus else {}))
    size = fac.block_size(uec)
    assert size.cores == 1 and resources.mem_mb(size.send_mem) == 2000 and not size.memory_default, size
    # the bill, from the weights alone: the same with 2000 MB as with the core's default 1000 MB — and the terms say it
    assert _bill((entry_id, part), 1, 2000, gpus) == _bill((entry_id, part), 1, 1000, gpus)
    rate = resources.rate_of(size, shape, "slurm")
    assert rate is not None and rate[0] == pytest.approx(_bill((entry_id, part), 1, 2000, gpus)), rate
    wire = fac.dispatch_uec(dict(uec))
    assert "#SBATCH --mem=2000M" in (wire.get("scheduler_options") or ""), wire
    assert stewards.footprint_ok(whole_node=size.whole_node, memory_gb=size.send_mem, cores=size.cores, shape=shape,
                                 block=True) is True


@pytest.mark.parametrize(("entry_id", "part"), [("expanse", "shared"), ("expanse", "debug"), ("delta", "gpuA40x4"),
                                                ("delta", "cpu")])
async def test_with_stewards_off_a_one_core_block_asks_no_block_memory(monkeypatch, entry_id, part):
    """Round 2, F6: the block memory exists so a steward fits; with stewards off a one-core block asks none — its size
    is `effective`'s own (the registry's partition as it is now: Expanse's terms changed on purpose, F1) and no memory
    is sent (review round 3's P3: named for what it checks)."""
    fac = await _ssh_facility(monkeypatch, entry_id, on=False)
    shape = resources.shape_of(fac.profile.partitions, part)
    uec = _uec(fac, partition=part, cores_per_node=1, **({"gpus_per_node": 1} if shape and shape.gpus else {}))
    size = fac.block_size(uec)
    assert size == resources.effective(uec, shape, channel="ssh", takes=True, scheduler="slurm"), size
    assert size.send_mem is None
    wire = fac.dispatch_uec(dict(uec))
    assert "mem_per_node" not in wire and "--mem" not in (wire.get("scheduler_options") or ""), wire


async def test_a_rate_not_known_adds_no_memory(monkeypatch):
    """Round 2, F3: Expanse's `debug` (its node not described: no rate either way) cannot show the memory is free."""
    fac = await _ssh_facility(monkeypatch, "expanse")
    shape = resources.shape_of(fac.profile.partitions, "debug")
    size = fac.block_size(_uec(fac, partition="debug", cores_per_node=1))
    assert size.send_mem is None, size
    probe = resources.Size(whole_node=None, wire_slice=True, cores=1, memory_gb=0.9, memory_default=True)
    floored = shape.model_copy(update={"block_memory_mb": 2000})
    assert resources.rate_of(probe, floored, "slurm") is None
    assert resources.with_block_memory(probe, floored, "slurm") is probe          # rate None: nothing added


def test_an_enforced_share_adds_no_memory():
    """Round 2, F4: where an enforced per-core share is known, a memory over it raises the cores — never added."""
    shape = PartitionShape(name="s", kind="per_core", cores=128, memory_gb=251.4, mem_per_core_mb=1000,
                           max_mem_per_core_mb=1000, block_memory_mb=2000, billing={"cpu": 1.0})
    size = resources.Size(whole_node=False, cores=1, memory_gb=0.9, memory_default=True)
    assert resources.with_block_memory(size, shape, "slurm") is size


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
                if (e.id, s.name) not in {("expanse", "shared")} and e.id != "delta":
                    assert s.block_memory_mb is None, (e.id, route, s.name)


async def test_an_export_handoff_sent_as_written_takes_no_block_memory(monkeypatch):
    fac = await _ssh_facility(monkeypatch, "expanse")
    size = fac.block_size(_uec(fac, partition="shared", cores_per_node=1), propose=False)
    assert size.send_mem is None, size


@pytest.mark.parametrize("on", [True, False])
async def test_deltas_facility_route_asks_2_gb_where_it_is_free_and_nothing_on_cpu(on):
    """A facility template takes whole GB: 2 GB on a GPU partition bills the GPU either way; on `cpu`, 2 GB (1024
    billing) is above one core (1000), so nothing is added there. With stewards off, nothing anywhere."""
    from hpc_bridge.facility.mep import MEPFacility
    from tests.test_facility_cores import DELTA_SCHEMA, DELTA_TEMPLATE

    fac = stewards.bind_facility(MEPFacility.from_entry((await _entry("delta")).route("facility"), account=None), on)
    fac.template_text, fac.schema = DELTA_TEMPLATE, DELTA_SCHEMA
    fac.endpoint_version = "4.19.0"
    gpu = {"compute": True, "partition": "gpuA40x4", "cores_per_node": 1, "walltime": "00:15:00"}
    assert _bill(("delta", "gpuA40x4"), 1, 2048, 1) == _bill(("delta", "gpuA40x4"), 1, 1000, 1)
    assert _bill(("delta", "cpu"), 1, 2048) > _bill(("delta", "cpu"), 1, 1000)
    sent = fac.dispatch_uec(dict(gpu))
    assert sent.get("mem_per_node") == (2 if on else None), sent
    assert fac.block_size(dict(gpu)).send_mem == (2 if on else None)
    if not on:
        assert sent == MEPFacility._wire(fac, dict(gpu), cover=True)   # main's config, byte for byte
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


# ---- finding 4 and round 2, F2: a small facility block builds nothing, and checks ----------------------------------

@pytest.mark.parametrize(("memory_gb", "ready", "ok"), [
    (1.8, False, False),         # 1.8 GB, the home not known ready: never built in this block
    (1.8, True, True),           # the home's venv known whole: nothing is built
    (4.0, False, True),          # 4 GB: may build (the first build's floor)
])
def test_a_small_facility_block_builds_nothing(monkeypatch, memory_gb, ready, ok):
    from hpc_bridge import terms

    shape = PartitionShape(name="shared", kind="per_core", cores=128, memory_gb=251.4, mem_per_core_mb=1896)
    size = resources.Size(whole_node=False, cores=1, memory_gb=memory_gb, send_mem=memory_gb)
    monkeypatch.setattr(terms, "block_size", lambda a, uec: (size, shape))
    monkeypatch.setattr(stewards, "home_ready", lambda a: ready)
    assert stewards.facility_builds_ok(SimpleNamespace(), {}) is ok
    assert stewards.BUILD_MIN_MEM_MB == 4096 and "small_install" in stewards.WHY_NONE


def test_home_ready_checks_and_writes_nothing(tmp_path, monkeypatch):
    """The check-only task's function: whether ~/<rel>/venv/.ready is there — nothing written, nothing built."""
    monkeypatch.setenv("HOME", str(tmp_path))
    rel = node_install.COUNTERPART_DIR
    assert node_install.home_ready(rel) == {"ready": False}
    assert not (tmp_path / rel).exists()
    (tmp_path / rel / "venv").mkdir(parents=True)
    (tmp_path / rel / "venv" / ".ready").touch()
    assert node_install.home_ready(rel) == {"ready": True}


async def _settled(app) -> None:
    loc = stewards.local(app)
    for fut in list(loc.laid.values()) + list(loc.checked.values()):
        await asyncio.wait_for(fut, 10)


async def test_a_session_of_small_blocks_alone_reaches_ready_once_the_home_is_built(monkeypatch):
    """Round 2, F2. Anvil's facility route: its default block is one core of `shared` (1896 MB, under 4 GB), so each
    is placed `small_install` and builds nothing — but sends a CHECK-ONLY lay-down. While the facility home has no venv
    the check says so; once it is built (here: by the personal route's login install, the same home), the next block's
    check finds it, the ledger says so for this build, and the next fresh placement — another block's terms — carries
    a steward. A new server (none of this process's memory) reads it from the ledger."""
    from hpc_bridge.ledger import Ledger
    from tests.swarm_world import FakeClock, FakeExchange
    from tests.test_facility_cores import ANVIL_SCHEMA, ANVIL_TEMPLATE
    from tests.test_server import _DoneFuture
    from tests.test_stewards_mep import _box, _mep, _ok, _stop_endpoint, _uec, _yes

    hub = FakeExchange(FakeClock())
    monkeypatch.setattr("hpc_bridge.login.exchange_token", lambda app_factory=None: None)
    app = await _mep(monkeypatch, hub, on=True, footprint=False, template=ANVIL_TEMPLATE, schema=ANVIL_SCHEMA,
                     eid="anvil")
    lay, home = app.lay, {"built": False}
    submitted = lay.submit_function

    def submit_function(fn, *args):
        if fn is node_install.home_ready:
            lay.functions.append((fn, args))
            return _DoneFuture({"ready": home["built"]})
        return submitted(fn, *args)

    lay.submit_function = submit_function
    eid, sha = app.state.endpoint_id, stewards.shipped_sha()
    names = lambda: [fn.__name__ for fn, _a in lay.functions]  # noqa: E731

    await _yes(app)                                                          # block 1: the home has no venv
    await _settled(app)
    assert stewards.KEY not in _uec(app) and _box(app)["why_none"] == "small_install"
    assert names() == ["home_ready"] and not Ledger.open().steward_home_ready(eid, sha)   # checked; nothing built

    home["built"] = True                                                      # the home is built (not by a block)
    await _stop_endpoint(app)
    lay._canary = _ok("42")                                                   # the next block is another job
    await _yes(app, walltime="00:20:00")                                      # block 2, other terms: still not known
    await _settled(app)
    assert _box(app)["why_none"] == "small_install" and names() == ["home_ready", "home_ready"]
    assert Ledger.open().steward_home_ready(eid, sha)                         # its check found it

    await _stop_endpoint(app)
    lay._canary = _ok("43")
    await _yes(app, walltime="00:25:00")                                      # block 3: a steward, nothing to build
    await _settled(app)
    box = _box(app)
    assert box["mailbox"] and box["why_none"] is None and isinstance(_uec(app).get(stewards.KEY), dict)
    assert names()[-1] == "lay_down"                                           # its lay-down finds the venv ready

    app.steward_local = None                                                  # a new server: no process memory
    assert stewards.home_ready(app) is True                                   # the ledger says so, for this build
    monkeypatch.setattr(stewards, "shipped_sha", lambda: "another-build")
    assert stewards.home_ready(app) is False                                  # another node program: checked again


async def test_a_small_facility_blocks_placement_says_small_install(monkeypatch):
    from hpc_bridge import warmth
    from tests.swarm_world import FakeClock, FakeExchange
    from tests.test_facility_cores import ANVIL_SCHEMA, ANVIL_TEMPLATE
    from tests.test_stewards_mep import _mep

    hub = FakeExchange(FakeClock())
    monkeypatch.setattr("hpc_bridge.login.exchange_token", lambda app_factory=None: None)
    app = await _mep(monkeypatch, hub, on=True, footprint=False, template=ANVIL_TEMPLATE, schema=ANVIL_SCHEMA,
                     eid="anvil")
    uec = {**warmth._seed_uec(app, "compute"), "account": "abc"}          # the entry's default: one core on `shared`
    assert uec.get("cores_per_node") == 1 and uec.get("partition") == "shared", uec
    assert stewards.block_footprint(app, uec) is True                     # 1896 MB: a block's floor met
    got = await stewards._prepare_facility_block(app, uec, 900.0)
    assert got is not None and got.placement == stewards.Placement(None, "small_install"), got


# ---- round 3, C1: the block memory never moves a block's config across a restart with the flag flipped ---------------

async def _delta_server(monkeypatch, hub, *, on: bool, dead: bool = False):
    """A server on Delta's facility route, bound by the flag it started with (`_mep` binds as lifespan and connect do)."""
    from tests.test_facility_cores import DELTA_SCHEMA, DELTA_TEMPLATE
    from tests.test_stewards_mep import _mep

    app = await _mep(monkeypatch, hub, on=on, dead=dead, template=DELTA_TEMPLATE, schema=DELTA_SCHEMA, eid="delta")
    assert app.facility.block_memory is on
    return app


@pytest.mark.parametrize(("first", "second"), [(True, False), (False, True)])
async def test_a_restart_with_the_flag_flipped_takes_its_block_over_byte_for_byte(monkeypatch, first, second):
    """Review round 3, C1, and round 4 (the facility route). Delta's default block asks 2 GB with stewards on and none
    off, so a server restarted with the flag flipped sent the same terms with the memory added or gone — another user
    endpoint, a second billed block. Now the record is taken over with the memory it was sent with (a pin), so the
    config sent is the record's, byte for byte, in either order (C1). The earlier server is gone BEFORE the second
    reads its view (round 4, T2: the view had been cached alive, so nothing was matched). Its spend question already
    quotes the record's memory (round 4, F2), the yes asks nothing more, and a switch of terms afterwards leaves the
    pin behind: the next question, its yes, the wire and the steward's placement read this server's own memory (F1)."""
    from hpc_bridge import earlier, terms, warmth
    from hpc_bridge.ledger import Ledger
    from hpc_bridge.server import _ensure_endpoint_up
    from tests.swarm_world import FakeClock, FakeExchange
    from tests.test_facility_cores import ACCOUNT
    from tests.test_stewards_mep import _uec

    hub = FakeExchange(FakeClock())
    monkeypatch.setattr("hpc_bridge.login.exchange_token", lambda app_factory=None: None)
    s1 = await _delta_server(monkeypatch, hub, on=first)
    assert (await _ensure_endpoint_up(s1, shape="compute", account=ACCOUNT, confirm_spend=True)).status == "up"
    eid = s1.state.endpoint_id
    [record] = Ledger.open().open_blocks(eid)
    sent1 = s1.built[-1]                                                  # the config the facility got
    assert sent1.get("mem_per_node") == (2 if first else None), sent1

    s2 = await _delta_server(monkeypatch, hub, on=second, dead=True)
    s2.earlier.clear()                                                    # read with s1 gone (T2)
    # must_ask's reading of the record on a config not yet resolved (a fresh seed): it reaches the record only with
    # the memory it was sent with put in (stewards.facility_reaches: round 4's T2)
    fresh = {**warmth._seed_uec(s2, "compute"), "account": ACCOUNT}
    assert stewards.MEM_KEY not in fresh
    assert stewards.facility_reaches(s2, fresh, record["uec_hash"]) == (True, None, first if first != second else None)
    question = await _ensure_endpoint_up(s2, shape="compute", account=ACCOUNT)
    assert question.status == "needs_confirmation" and question.block is not None
    assert question.block.memory_gb == (2 if first else 0.9), question.block   # the record's memory (F2)
    assert _uec(s2).get(stewards.MEM_KEY) is (first if first != second else None)
    yes = await _ensure_endpoint_up(s2, shape="compute", account=ACCOUNT, confirm_spend=True)
    assert yes.status == "up", yes                                        # no second question: it is the same block
    assert [r["request"] for r in Ledger.open().open_blocks(eid)] == [record["request"]]   # one record: its block
    assert s2.built == [sent1]                                            # byte for byte the record's config
    assert earlier.wire_hash(s2, dict(_uec(s2))) == record["uec_hash"]
    assert _uec(s2).get(stewards.MEM_KEY) is first                       # pinned as it was sent

    switch = await _ensure_endpoint_up(s2, shape="compute", account=ACCOUNT, walltime="00:45:00")
    assert switch.status == "needs_confirmation" and stewards.MEM_KEY not in _uec(s2)   # the pin left with its block
    own = 2 if second else 0.9
    assert switch.block is not None and switch.block.memory_gb == own, switch.block
    assert terms.block_size(s2, _uec(s2))[0].memory_gb == own
    again = await _ensure_endpoint_up(s2, shape="compute", account=ACCOUNT, walltime="00:45:00", confirm_spend=True)
    assert again.status == "up" and s2.built[-1].get("mem_per_node") == (2 if second else None), s2.built[-1]
    if second:                                                            # its steward placed by the config it sends
        box = Ledger.open().steward_box("block", stewards.facility_ref(s2, eid, _uec(s2)))
        assert box is not None and box["why_none"] == "small_install", box   # 2 GB: never built, never `small`


async def _ssh_server(monkeypatch, on: bool):
    from hpc_bridge.profile import Profile
    from hpc_bridge.server import AppCtx

    fac = await _ssh_facility(monkeypatch, "delta", on=on)
    fac.fresh_ueps = True
    app = AppCtx(facility=fac, profile=Profile(), stewards=on)
    app.state.endpoint_id = "eid-delta"
    return app


SSH_UEC = {"compute": True, "walltime": "00:30:00", "partition": "gpuA40x4", "cores_per_node": 1, "gpus_per_node": 1}


@pytest.mark.parametrize(("first", "second"), [(True, False), (False, True)])
async def test_an_ssh_blocks_record_is_adopted_across_the_flag_flip(monkeypatch, first, second):
    """Review round 3, C1, and round 4's T1 (an SSH route: `earlier._reuse` and `earlier.adopt`, as warmth calls them).
    Delta's personal route: a one-core block's config as a server with the flag `first` sent it is the record's; a
    server with the flag `second` adopts it, and its own config then carries the memory the record was sent with — so
    what it sends is the record's."""
    from hpc_bridge import earlier
    from hpc_bridge.context import EarlierBlock, ShapeRuntime

    s1 = await _ssh_server(monkeypatch, first)
    sent1 = {**SSH_UEC, "hpcb_block": 7}
    recorded = earlier.wire_hash(s1, sent1)
    assert ("--mem=2000M" in (s1.facility.dispatch_uec(dict(sent1)).get("scheduler_options") or "")) is first
    b = EarlierBlock(endpoint_id="eid-delta", request="7", facility="delta", partition="gpuA40x4", account=None,
                     uec_hash=recorded, scheduler="slurm", confirmed_at=0.0)
    s2 = await _ssh_server(monkeypatch, second)
    assert earlier.wire_hash(s2, sent1) != recorded                       # the raw config: another user endpoint
    rt = ShapeRuntime(user_endpoint_config=dict(SSH_UEC))
    reuse = earlier._reuse(s2, b, rt.user_endpoint_config)
    assert reuse is not None and reuse.memory is first
    earlier.adopt(s2, rt, reuse)
    uec = rt.user_endpoint_config
    assert uec["hpcb_block"] == 7 and uec.get(stewards.MEM_KEY) is first and rt.runner_stale
    assert earlier.wire_hash(s2, dict(uec)) == recorded
    assert s2.facility.dispatch_uec(dict(uec)) == s1.facility.dispatch_uec(dict(sent1))
    assert stewards.MEM_KEY not in s2.facility.dispatch_uec(dict(uec))   # a pin is never sent


@pytest.mark.parametrize("stale", [True, False])
async def test_a_pin_its_block_left_never_reaches_the_next_question(monkeypatch, stale):
    """Review round 4, F1 (an SSH route). A config still carrying the pin of a block it took over (here: with no such
    record any more) would quote — and send, and place a steward by — that block's memory. Before any question is
    asked the pin is resolved as the yes will (warmth._resolve_pin, stewards.pin_for): no record to take over, so none
    — the terms, the wire and the footprint read this server's own memory (stewards on: 2000 MB, a steward)."""
    from hpc_bridge import terms, warmth
    from hpc_bridge.context import ShapeRuntime

    app = await _ssh_server(monkeypatch, True)
    rt = ShapeRuntime(user_endpoint_config={**SSH_UEC, stewards.MEM_KEY: stale})
    app.shapes["compute"] = rt
    warmth._resolve_pin(app, "compute", rt)
    uec = rt.user_endpoint_config
    assert stewards.MEM_KEY not in uec
    size = terms.block_size(app, uec)[0]
    assert resources.mem_mb(size.send_mem) == 2000 and stewards.block_footprint(app, uec) is True
    assert "#SBATCH --mem=2000M" in (app.facility.dispatch_uec(dict(uec)).get("scheduler_options") or "")


# ---- round 3, C2: Expanse `shared`'s whole node is priced ------------------------------------------------------------

async def test_expanses_whole_node_is_priced_from_its_weights():
    """Review round 3, C2: with weights but no node memory, a whole node (or a size the partition decides) could not be
    priced at all. Its standard node's memory is in the seed now: a whole node bills max(128 × 3600, its memory × 1800)
    an hour under MAX_TRES — figured here from the weights and the seed's node alone."""
    shape = await _shape("expanse", "shared")
    assert shape.cores == 128 and shape.memory_gb
    want = max(shape.cores * WEIGHTS[("expanse", "shared")][0], shape.memory_gb * WEIGHTS[("expanse", "shared")][1])
    assert want == shape.cores * 3600                                      # the cores bill: never the memory
    for size in (resources._whole(1, shape, None), resources.Size(nodes=1, whole_node=None, cores=4, wire_slice=True)):
        rate = resources.rate_of(size, shape, "slurm")
        assert rate is not None and rate[0] == pytest.approx(want), (size, rate)
