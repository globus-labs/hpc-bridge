"""PR #383, review rounds 1–5 and the user's decisions of 2026-12-16. Round 1 written failing first against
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
- Round 5: a server restarted with the stewards flag flipped is honest, not seamless — it names the earlier open block,
  asks before a new one and does not take it over (the block memory differs); rounds 3–4's block memory pin is gone.
"""
from __future__ import annotations

import asyncio
import inspect
import json
import math
import re
import shlex
from types import SimpleNamespace

import pytest

from hpc_bridge import node_install, resources, sizing, stewards
from hpc_bridge.catalog.bundled import BundledCatalog
from hpc_bridge.catalog.entry import CatalogEntry, personal_raw_problems
from hpc_bridge.models import PartitionShape
from tests.support import node_home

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
    """counterpart.json as the install writes it on the facility home (read out of node_install.install_cmd's text)."""
    app = SimpleNamespace(facility=fac)
    cmd = node_install.install_cmd(node_install.node_config(app, URL))
    m = re.search(r"printf %s ('\{[^']*\}') \| put \"\$d/counterpart.json\"", cmd)
    assert m is not None
    return json.loads(shlex.split(m.group(1))[0])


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
    """The check-only task's function: whether this node's architecture's venv/.ready is there, built for this build
    (steward hardening: its marker holds node_install.venv_tag()) — nothing written, nothing built."""
    monkeypatch.setenv("HOME", str(tmp_path))
    rel, tag = node_install.COUNTERPART_DIR, node_install.venv_tag()
    assert node_install.home_ready(rel, tag) == {"ready": False}
    assert not (tmp_path / rel).exists()
    node_home.whole_venv(tmp_path)                                            # whole: its marker and its python
    assert node_install.home_ready(rel, tag) == {"ready": True}


def _builds(sent: tuple) -> bool:
    """Whether the lay-down task `sent` (its function, its arguments) may build the venv."""
    bound = inspect.signature(sent[0]).bind(*sent[1])
    bound.apply_defaults()
    return bound.arguments["build"]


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
    from tests.support.runners import _DoneFuture
    from tests.swarm_world import FakeClock, FakeExchange
    from tests.test_facility_cores import ANVIL_SCHEMA, ANVIL_TEMPLATE
    from tests.test_stewards_mep import _box, _mep, _ok, _stop_endpoint, _uec, _yes

    hub = FakeExchange(FakeClock())
    monkeypatch.setattr("hpc_bridge.login.exchange_token", lambda app_factory=None: None)
    app = await _mep(monkeypatch, hub, on=True, footprint=False, template=ANVIL_TEMPLATE, schema=ANVIL_SCHEMA,
                     eid="anvil")
    lay, home = app.lay, {"built": False}
    submitted = lay.submit_function

    def submit_function(fn, *args):
        if fn is node_install.home_ready:
            assert args == (node_install.COUNTERPART_DIR, node_install.venv_tag())   # this build's venv, checked
            lay.functions.append((fn, args))
            return _DoneFuture({"ready": home["built"]})
        return submitted(fn, *args)

    lay.submit_function = submit_function
    eid, sha = app.state.endpoint_id, stewards.home_build()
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
    assert _builds(lay.functions[-1]) is False   # …and builds none where this block's nodes are of an architecture the
    #                                              home has no venv for: the block is too small for it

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


# ---- round 5: a restart with the stewards flag flipped is honest, not seamless ----------------------------------------
# The block memory follows the server's stewards flag (D1), so a server restarted with the flag flipped sends another
# config on the same terms: another user endpoint. Rounds 3 and 4 pinned the earlier block's memory to take it over;
# round 5 removed the pin (its tail kept growing). Instead the restarted server takes nothing over: it asks before a new
# block, names the earlier open block (which idles out on its own), and its question, wire and steward placement read
# its own memory. The earlier server is gone BEFORE the second reads its view (round 4's T2: a view cached alive).

async def _delta_server(monkeypatch, hub, *, on: bool, dead: bool = False, job: str = "41"):
    """A server on Delta's facility route, bound by the flag it started with (`_mep` binds as lifespan and connect do),
    with the real footprint rule (`footprint=False`: `stewards.block_footprint` not stubbed), so its steward's placement
    reads the memory its config sends (round 6, T1)."""
    from tests.test_facility_cores import DELTA_SCHEMA, DELTA_TEMPLATE
    from tests.test_stewards_mep import _mep

    app = await _mep(monkeypatch, hub, on=on, dead=dead, job=job, template=DELTA_TEMPLATE, schema=DELTA_SCHEMA,
                     eid="delta", footprint=False)
    assert app.facility.block_memory is on
    return app


FLIPS = pytest.mark.parametrize(("first", "second"), [(True, False), (False, True)], ids=["on-then-off", "off-then-on"])
STARTS = pytest.mark.parametrize("start", ["question", "yes"])


@STARTS
@FLIPS
async def test_a_facility_restart_with_the_flag_flipped_names_the_earlier_block_and_asks(monkeypatch, first, second,
                                                                                        start):
    """Delta's facility route. (a) The restarted server's question names the earlier open block; (b) a direct yes
    (confirm_spend=True) asks first and sends nothing; (c) the yes that follows starts this server's own block — its
    question, its wire and its steward's placement all read this server's memory (2 GB with stewards on, none off)."""
    from hpc_bridge import earlier, terms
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
    assert s1.built[-1].get("mem_per_node") == (2 if first else None), s1.built[-1]

    s2 = await _delta_server(monkeypatch, hub, on=second, dead=True, job="42")
    own = 2 if second else 0.9
    asked = await _ensure_endpoint_up(s2, shape="compute", account=ACCOUNT, confirm_spend=start == "yes")
    assert asked.status == "needs_confirmation", asked
    assert "scheduler job 41" in asked.notice and "idle-release" in asked.notice, asked.notice   # (a) named
    if start == "yes":                                                    # (b) asked first, nothing sent
        assert "ask the user again" in asked.notice, asked.notice
    assert s2.built == [] and [r["request"] for r in Ledger.open().open_blocks(eid)] == [record["request"]]
    assert asked.block is not None and asked.block.memory_gb == own, asked.block   # (c) this server's memory
    assert earlier.wire_hash(s2, dict(_uec(s2))) != record["uec_hash"]   # another config: never taken over

    yes = await _ensure_endpoint_up(s2, shape="compute", account=ACCOUNT, confirm_spend=True)
    assert yes.status == "up", yes                                        # the yes given knowing
    assert len(Ledger.open().open_blocks(eid)) == 2                       # its own block beside the earlier one
    assert s2.built[-1].get("mem_per_node") == (2 if second else None), s2.built[-1]   # the wire: as quoted
    assert terms.block_size(s2, _uec(s2))[0].memory_gb == own
    box = Ledger.open().steward_box("block", stewards.facility_ref(s2, eid, _uec(s2)))
    if second:                                                            # placed by the config it sends: 2 GB
        assert stewards._block_memory(s2, _uec(s2)) == (False, 2048)
        assert box is not None and box["why_none"] == "small_install", box   # over the block floor, under the build's
        for on, mb, why in ((True, 2048, "small_install"), (False, 1000, "small")):   # the rule, at either memory
            stewards.bind_facility(s2.facility, on)                       # (off: the same config, no block memory)
            uec = _uec(s2)
            assert stewards._block_memory(s2, uec) == (False, mb)
            got = await stewards.prepare(s2, "block", walltime_s=1800, footprint_ok=stewards.block_footprint(s2, uec),
                                         facility=True, builds=stewards.facility_builds_ok(s2, uec))
            assert got.mailbox is None and got.why_none == why, (mb, got)
        stewards.bind_facility(s2.facility, True)
    else:
        assert box is None                                                # stewards off: nothing placed


async def _delta_personal(monkeypatch, real, *, job: str, earlier_dead: bool):
    """A server on Delta's personal route (SSH): the restart world of tests.test_restart_block_record (its endpoint
    reused over the web, its login channel and scheduler scripted), with Delta's real Slurm facility `real` deciding
    the block's size, its block memory (bound by the flag the server started with) and the wire — so its user
    endpoint's identity (`earlier.wire_hash`) is the real one. Every `real` is built before the first server: the
    world's `_server` points the binding at its own facility."""
    from tests.test_restart_block_record import _server, _Slurm

    class _DeltaWorld(_Slurm):
        def __init__(self) -> None:
            super().__init__()
            self.profile = real.profile
            self.takes_resources = True

        @property
        def block_memory(self):
            return real.block_memory

        @block_memory.setter
        def block_memory(self, on):
            real.block_memory = on

        @property
        def partitions(self):
            return real.partitions

        def block_size(self, uec):
            return real.block_size(uec)

        def dispatch_uec(self, uec):
            return real.dispatch_uec(uec)

    app = _server(monkeypatch, _DeltaWorld(), job=job, earlier_dead=earlier_dead)
    app.stewards = bool(real.block_memory)
    return app


@STARTS
@FLIPS
async def test_an_ssh_restart_with_the_flag_flipped_names_the_earlier_block_and_asks(monkeypatch, first, second, start):
    """Delta's personal route: (a), (b) and (c) as on the facility route. The earlier block runs on as job 40; the
    restarted server never reuses it (its config is another: `--mem=2000M` added or gone), names it, and asks; the yes
    then starts job 41 with this server's memory on the wire, in the terms and in the steward's placement."""
    from hpc_bridge import earlier, terms
    from hpc_bridge.ledger import Ledger
    from hpc_bridge.server import _ensure_endpoint_up
    from tests.support.sessions import _scripted_login
    from tests.test_restart_block_record import EID, _answer, _connect, _listing

    kw = dict(partition="gpuA40x4", cores=1, gpus=1)
    real1, real2 = (await _ssh_facility(monkeypatch, "delta", on=first)), (await _ssh_facility(monkeypatch, "delta", on=second))
    s1 = await _delta_personal(monkeypatch, real1, job="40", earlier_dead=False)
    await _connect(s1)
    assert (await _ensure_endpoint_up(s1, confirm_spend=True, **kw)).status == "up"
    uec1 = s1.shapes["compute"].user_endpoint_config
    n = int(uec1["hpcb_block"])
    wire1 = s1.facility.dispatch_uec(dict(uec1)).get("scheduler_options") or ""
    assert ("--mem=2000M" in wire1) is first, wire1
    [record] = Ledger.open().open_blocks(EID)

    s2 = await _delta_personal(monkeypatch, real2, job="41", earlier_dead=True)
    await _connect(s2, _listing(n=n))
    _scripted_login(monkeypatch, probes=[_listing(n=n)])
    asked = await _ensure_endpoint_up(s2, confirm_spend=start == "yes", **kw)
    assert asked.status == "needs_confirmation", asked
    assert "block job 40" in asked.notice and "Its terms differ" in asked.notice, asked.notice   # (a) named
    assert "idle-releases" in asked.notice, asked.notice                  # it ends on its own
    if start == "yes":                                                    # (b) asked first, nothing sent
        assert "ask the user again" in asked.notice, asked.notice
    assert s2.compute.canaries == 0 and [r["request"] for r in Ledger.open().open_blocks(EID)] == [record["request"]]
    rt = s2.shapes["compute"]
    assert earlier.reuse_for(s2, rt) is None                              # never taken over: another config
    own = terms.block_size(s2, rt.user_endpoint_config)[0]
    assert (resources.mem_mb(own.send_mem) if own.send_mem is not None else None) == (2000 if second else None), own
    assert asked.block is not None and asked.block.memory_gb == own.memory_gb, (asked.block, own)   # (c) as quoted

    s2.compute._canary = _answer("41")
    yes = await _ensure_endpoint_up(s2, confirm_spend=True, **kw)
    assert yes.status == "up" and yes.block_job_id == "41", yes
    uec2 = rt.user_endpoint_config
    assert int(uec2["hpcb_block"]) != n and len(Ledger.open().open_blocks(EID)) == 2   # its own block, asked for
    wire2 = s2.facility.dispatch_uec(dict(uec2)).get("scheduler_options") or ""
    assert ("--mem=2000M" in wire2) is second, wire2                      # the wire: as quoted
    assert [u for u in s2.built if u.get("compute")][-1] == s2.facility.dispatch_uec(dict(uec2))
    box = Ledger.open().steward_box("block", f"{EID}/{uec2['hpcb_block']}")
    if second:                                                            # placed by the config it sends: 2000 MB
        assert stewards.block_footprint(s2, uec2) is True
        assert box is not None and box["why_none"] != "small", box
    else:
        assert box is None                                                # stewards off: nothing placed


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
