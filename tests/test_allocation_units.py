"""A block's terms in the allocation's own unit (option A, 2026-12-13): the registry states, per facility, how many Slurm
billing units one unit of its allocation is (`defaults.allocation_units`), and the unit's name on a partition with GPUs
and on one without; the terms quote a block's cost in it, its billing beside it, and the live runner reads a bill by
the same number.

NCSA Delta charges an allocation Slurm's billing ÷ 1000 (docs.ncsa.illinois.edu/systems/delta, job accounting: a
`jobcharge` row of billing 1500 for 19 s charges 0.01; running jobs: charge factors gpuA40x4 0.5, gpuA40x4-interactive
1.0, gpuA100x4 1.0, gpuA100x8 1.5, gpuH200x8 3.0, cpu 1.0) — A100-normalised GPU-hours on its GPU partitions, core-hours
on `cpu` (delta.ncsa.illinois.edu/delta-allocations: "Delta CPU core hours", "Delta GPU A100 GPU hours"). The seed's
weights are those factors × 1000. Before this change:

- the terms on Delta quoted raw "billing units" (no allocation listing there): accurate and never understated, but not
  in the unit the user's balance counts;
- the live runner's GPU-hours price and bill divided the billing by the PARTITION's own GPU weight: right on a 1.0
  partition, twice the allocation's figure on gpuA40x4 (0.5), and UNDER it 1.5× on gpuA100x8 and 3× on gpuH200x8.

The worlds: the REAL registry entries (src/hpc_bridge/catalog/seed) and Delta's published facility template
(tests/mep_fixtures/live-2026-12-05). The billed sweeps' published figures (the facility-status branch) are pinned in
the last section: each still reconciles."""
from __future__ import annotations

import math
import sys
import time
from pathlib import Path

import pytest
from pydantic import ValidationError

from hpc_bridge import resources
from hpc_bridge.catalog.bundled import BundledCatalog
from hpc_bridge.catalog.entry import CatalogEntry, Defaults
from hpc_bridge.catalog.ingest import ingest
from hpc_bridge.facility.mep import MEPFacility
from hpc_bridge.facility.remote import SlurmFacility, profile_from_catalog_entry
from hpc_bridge.models import PartitionShape
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx, _ensure_endpoint_up
from tests.support import node_block
from tests.test_facility_cores import ANVIL_SCHEMA, ANVIL_TEMPLATE, DELTA_SCHEMA, DELTA_TEMPLATE, SEEDS, _session
from tests.test_resource_requests import _Sized
from tests.test_spend_terms import _runners

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:   # `live` is a top-level folder of the checkout, beside src/
    sys.path.insert(0, str(REPO))

DELTA_ACCOUNT = "abcd-delta-gpu"
ANVIL_ACCOUNT = "abc123456"


@pytest.fixture(autouse=True)
def _signed_in(monkeypatch, tmp_path):
    """The block of an SSH route is a node job: its terms are stated to a user who has signed in to the exchange."""
    node_block.quick(monkeypatch, tmp_path)


# The new model and check, imported where a test needs them, so the behaviour tests run (red) on a tree without them.
def _units_model():
    from hpc_bridge.models import AllocationUnits

    return AllocationUnits


def _units(**kw):
    return _units_model()(**kw)


def allocation_units_raw_problems(row):
    from hpc_bridge.catalog.entry import allocation_units_raw_problems as check

    return check(row)


def _gpu_hours():
    """Delta's: 1000 billing units to a GPU-hour on its GPU partitions, to a core-hour on `cpu`."""
    return _units(billing_per_unit=1000, gpu="GPU-hours", cpu="core-hours")


def _runs():
    from live import runs

    return runs


def _public():
    from live import public

    return public


def _entry(eid: str) -> CatalogEntry:
    return next(e for e in BundledCatalog(SEEDS).entries() if e.id == eid)


def _raw(eid: str) -> dict:
    return next(r for r in BundledCatalog._load_raw(SEEDS) if isinstance(r, dict) and r.get("id") == eid)


def _ssh_app(eid: str, account: str) -> AppCtx:
    """The registry entry `eid`'s SSH route as the server sees it: hpc-bridge's own endpoint (a warm fake) with a REAL
    SlurmFacility's config, its wire, and the registry's partitions and allocation units."""
    entry = _entry(eid).route("personal")
    real = SlurmFacility(profile_from_catalog_entry(entry, user="u", account=account), cli=None)
    app = AppCtx(facility=_Sized(real), profile=Profile())
    _runners(app)
    return app


async def _terms(app: AppCtx, **kw):
    r = await _ensure_endpoint_up(app, shape="compute", **kw)
    assert r.status == "needs_confirmation", r
    return r


def _price(app: AppCtx, terms, unit: str):
    """The runner's worst case for the block, as run_runs reads it (the factor from the terms, the GPU's own weight)."""
    r_ = _runs()
    billed = r_.Billed()
    return r_.price_of(terms, unit, billed.per_unit(app, terms, unit),
                       billed.gpu_weight(app, terms.queue) if unit == "GPU-hours" else None,
                       billed.shape(app, terms.queue))


def _ran(blk):
    """A provisional outcome of a block that ran its command, as run_runs leaves it for the reconciliation."""
    from live import connects

    return connects.Outcome("pass", _public().runs_unknown("no accounting"), "accounting", {"step": "accounting"},
                            later=blk)


def _bill(sacct: str, price):
    """The runner's reading of a scheduler record, as `settle` reads it, in the price's unit and by its factor."""
    r_ = _runs()
    return r_.bill_of(r_.parse_accounting("slurm", sacct.split("|", 1)[0], sacct), price)


def _billing_basis(partition: str, cores: int, gpus: int, hours: float) -> tuple[float, str]:
    """The block's billing and how, in Slurm's billing units (resources.charge, unchanged by this work)."""
    shape = resources.shape_of(_entry("delta").defaults.partitions, partition)
    size = resources.effective({"partition": partition, "cores_per_node": cores, "gpus_per_node": gpus}, shape,
                               channel="ssh")
    got = resources.charge(size, shape, hours * 3600)
    assert got is not None
    return got


# ---- 1. the registry states it ---------------------------------------------------------------------------------------

def test_the_registry_states_delta_deltaai_and_expanse_allocation_units_and_nothing_else():
    """Red on 6b385c5 (no such field). Delta: 1000 billing units to a GPU-hour on its GPU partitions, to a core-hour on
    `cpu`; DeltaAI: 1000 to a GH200 GPU-hour (its job accounting: an SU is one GH200 for an hour; running jobs: charge
    factor 1.0 on ghx4, 2.0 on ghx4-interactive, whose live weights are 1000 and 2000); Expanse: 3600 to an SU, a
    core-hour (its partitions' TRESBillingWeights cpu=3600, read live 2026-12-12). Every other facility states none."""
    delta = _entry("delta")
    assert delta.defaults.allocation_units == _gpu_hours()
    assert delta.route("personal").defaults.allocation_units == _gpu_hours()     # both routes: one facility's
    assert _entry("deltaai").defaults.allocation_units == _units(billing_per_unit=1000, gpu="GPU-hours")
    assert _entry("expanse").defaults.allocation_units == _units(billing_per_unit=3600, cpu="SU")
    others = {e.id: e.defaults.allocation_units for e in BundledCatalog(SEEDS).entries()
              if e.id not in ("delta", "deltaai", "expanse")}
    assert others and all(v is None for v in others.values()), others
    # the seeds pass the curator's check
    for eid in ("delta", "deltaai", "expanse", "anvil"):
        assert allocation_units_raw_problems(_raw(eid)) == [], eid


def test_both_routes_facility_objects_carry_it():
    """The facility endpoint (MEPFacility) and the SSH route (SlurmFacility, through its MachineProfile) both carry the
    entry's allocation units; a facility with none carries None."""
    delta = _entry("delta")
    assert MEPFacility.from_entry(delta.route("facility"), account=None).allocation_units == _gpu_hours()
    prof = profile_from_catalog_entry(delta.route("personal"), user="u", account="")
    assert prof.allocation_units == _gpu_hours() and SlurmFacility(prof, cli=None).allocation_units == _gpu_hours()
    anvil = _entry("anvil")
    assert MEPFacility.from_entry(anvil.route("facility"), account=None).allocation_units is None
    assert SlurmFacility(profile_from_catalog_entry(anvil.route("personal"), user="u", account=""),
                         cli=None).allocation_units is None


def test_the_unit_is_named_by_the_partitions_kind():
    """`gpu` on a partition known to have GPUs (its nodes', or a GPU billing weight), `cpu` on any other; None — billing
    units, as before — where the registry names no unit for that kind."""
    gpu = PartitionShape(name="g", gpus=4, billing={"cpu": 1.0, "gpu": 1000.0})
    weighs_gpus = PartitionShape(name="w", billing={"gpu": 1000.0})
    cpu = PartitionShape(name="c", gpus=0, billing={"cpu": 1000.0})
    unknown = PartitionShape(name="u", billing={"cpu": 1.0})
    assert [_gpu_hours().unit_for(s) for s in (gpu, weighs_gpus, cpu, unknown, None)] == [
        "GPU-hours", "GPU-hours", "core-hours", "core-hours", "core-hours"]
    gpu_only = _units(billing_per_unit=1000, gpu="GPU-hours")
    assert gpu_only.unit_for(gpu) == "GPU-hours" and gpu_only.unit_for(cpu) is None


def test_a_factor_or_name_that_cannot_be_used_is_refused_at_ingest_and_dropped_when_read():
    """The curator's check refuses what the client's lenient read would drop (the entry published as not meant); read
    leniently, an unusable block is dropped — billing units, as before — never the entry."""
    for bad in ({"billing_per_unit": 1000, "gpu": "GPU-hours", "colour": 1},
                {"billing_per_unit": 0, "gpu": "GPU-hours"},
                {"billing_per_unit": -1000, "gpu": "GPU-hours"},
                {"billing_per_unit": True, "gpu": "GPU-hours"},
                {"billing_per_unit": "1000", "gpu": "GPU-hours"},
                {"billing_per_unit": float("nan"), "gpu": "GPU-hours"},
                {"billing_per_unit": float("inf"), "gpu": "GPU-hours"},
                {"billing_per_unit": 1000},                                  # no unit named
                {"billing_per_unit": 1000, "gpu": ""},
                {"billing_per_unit": 1000, "gpu": "GPU-hours; rm -rf ~"},
                {"billing_per_unit": 1000, "gpu": "x" * 40},
                {"gpu": "GPU-hours"},
                [1000, "GPU-hours"]):
        row = _raw("delta")
        bad_row = {**row, "defaults": {**row["defaults"], "allocation_units": bad}}
        assert allocation_units_raw_problems(bad_row), bad
        entry = CatalogEntry.model_validate({k: v for k, v in bad_row.items() if k != "aliases"})
        assert entry.defaults.allocation_units is None, bad
        if isinstance(bad, dict) and set(bad) <= {"billing_per_unit", "gpu", "cpu"}:
            with pytest.raises(ValidationError):
                _units_model().model_validate(bad)
        personal = {**row, "personal": {**row["personal"], "defaults": {**row["personal"]["defaults"],
                                                                        "allocation_units": bad}}}
        assert any(p.startswith("personal.defaults.allocation_units") for p in allocation_units_raw_problems(
            personal)), bad
    assert Defaults(partition="p", allocation_units={"billing_per_unit": 1000, "cpu": "SU"}).allocation_units == \
        _units(billing_per_unit=1000, cpu="SU")


def test_the_ingest_refuses_a_seed_whose_allocation_units_cannot_be_used(tmp_path):
    seed = (SEEDS / "sdsc-expanse.yaml").read_text()
    assert "allocation_units: {billing_per_unit: 3600, cpu: SU}" in seed
    bad = tmp_path / "expanse.yaml"
    bad.write_text(seed.replace("allocation_units: {billing_per_unit: 3600, cpu: SU}",
                                "allocation_units: {billing_per_unit: 0, cpu: SU}"))
    client = type("_Client", (), {"ingest": lambda self, index_id, doc: None})()
    with pytest.raises(ValueError, match="allocation_units"):
        ingest("idx", bad, client)
    assert ingest("idx", SEEDS / "sdsc-expanse.yaml", client) == 1


# ---- 2. the terms on Delta: GPU-hours, its billing beside it ---------------------------------------------------------

@pytest.mark.parametrize(("partition", "factor"), [("gpuA40x4", 0.5), ("gpuA40x4-interactive", 1.0),
                                                   ("gpuA100x8", 1.5), ("gpuH200x8", 3.0)])
async def test_a_one_gpu_hour_on_each_delta_gpu_partition_is_its_charge_factor_in_gpu_hours(partition, factor):
    """Red on 6b385c5: the terms said 500 / 1000 / 1500 / 3000 "billing units". A 1-GPU, 4-core slice for an hour bills
    its GPU under MAX_TRES — NCSA's charge factor × 1000 — and the terms say it in GPU-hours, billing ÷ 1000, with the
    billing beside it so the user can check it against the scheduler's figure. The terms count the hour and the 3 min a
    facility may bill past it (1.05 h), rounded up to the cent."""
    app = _ssh_app("delta", DELTA_ACCOUNT)
    r = await _terms(app, account=DELTA_ACCOUNT, partition=partition, gpus=1, cores=4, walltime="01:00:00")
    b = r.block
    billing, basis = _billing_basis(partition, 4, 1, 1.05)
    assert billing == pytest.approx(factor * 1050)
    factor = math.ceil(factor * 1.05 * 100 - 1e-9) / 100
    assert (b.max_charge, b.charge_unit) == (factor, "GPU-hours"), b
    assert b.charge_basis == f"{basis} = {billing:g} billing units, 1000 per GPU-hour", b.charge_basis
    assert f"at most {factor:g} GPU-hours: {b.charge_basis}" in (r.notice or ""), r.notice


async def test_delta_cpu_bills_its_cpu_allocation_in_core_hours():
    """Red on 6b385c5 ("4000 billing units"). `cpu` charges Delta's CPU allocation, core-hours: a core-hour bills 1000
    (NCSA: 1 SU a core-hour; a 128-core node for an hour, 128): 4 cores for an hour are 4 core-hours — 4.2 with the 3
    min a facility may bill past the walltime."""
    app = _ssh_app("delta", DELTA_ACCOUNT)
    r = await _terms(app, account=DELTA_ACCOUNT, partition="cpu", cores=4, walltime="01:00:00")
    b = r.block
    assert (b.gpus_per_node or 0) == 0
    assert (b.max_charge, b.charge_unit) == (4.2, "core-hours"), b
    assert (b.charge_basis or "").endswith(" = 4200 billing units, 1000 per core-hour"), b.charge_basis


@pytest.mark.parametrize(("stewards_env", "gb"), [("0", "0.9"), ("1", "2")])
async def test_delta_facility_routes_default_block_reads_in_gpu_hours_rounded_up(monkeypatch, stewards_env, gb):
    """Red on 6b385c5 (125 billing units). The facility endpoint's default block — 1 core and 1 A40 GPU for 15 minutes,
    billed by its GPU: 125 billing units — is 0.125 GPU-hours, quoted up to the cent: 0.13, never under the bill (0.15
    since the terms count the 3 min a facility may bill past the walltime: 150 billing units). With stewards on (the
    default since #390) the block holds 2000 MB for its steward (#383, D1), stewards off the template's 0.9 GB: the GPU
    bills either way."""
    monkeypatch.setenv("HPC_BRIDGE_STEWARDS", stewards_env)
    app = await _session(monkeypatch, template=DELTA_TEMPLATE, schema=DELTA_SCHEMA, eid="delta", version="4.19.0")
    r = await _terms(app, account=DELTA_ACCOUNT)
    b = r.block
    assert (b.queue, b.cores_per_node, b.gpus_per_node) == ("gpuA40x4", 1, 1), b
    assert (b.max_charge, b.charge_unit) == (0.15, "GPU-hours"), b
    assert (b.charge_basis or "").startswith(f"max(1 core × 31.25, {gb} GB × 8, 1 GPU × 500) × 0.3 h"), b.charge_basis
    assert (b.charge_basis or "").endswith(" = 150 billing units, 1000 per GPU-hour"), b.charge_basis
    assert "at most 0.15 GPU-hours: " in (r.notice or ""), r.notice


async def test_a_quote_in_allocation_units_never_reads_under_the_bill():
    """17 cores on gpuA40x4 for 15 minutes and the 3 a facility may bill past them bill 159.375 billing units (cores
    dominate): 0.159375 GPU-hours, quoted 0.16 — up to the cent, never 0.15."""
    app = _ssh_app("delta", DELTA_ACCOUNT)
    r = await _terms(app, account=DELTA_ACCOUNT, partition="gpuA40x4", cores=17, gpus=1, walltime="00:15:00")
    assert (r.block.max_charge, r.block.charge_unit) == (0.16, "GPU-hours"), r.block
    assert r.block.max_charge * 1000 >= 159.375


async def test_a_large_billing_figure_beside_it_is_written_out_in_full():
    """A whole `cpu` node for 48 hours and the 3 min a facility may bill past them bills its memory, 251.6 GB × 512 ×
    48.05 = 6189762.56 billing units: written out in full beside the 6189.77 core-hours, never as `6.18976e+06` (six
    significant figures, which can read under it)."""
    app = _ssh_app("delta", DELTA_ACCOUNT)
    r = await _terms(app, account=DELTA_ACCOUNT, partition="cpu", whole_node=True, walltime="48:00:00")
    assert (r.block.max_charge, r.block.charge_unit) == (6189.77, "core-hours"), r.block
    assert (r.block.charge_basis or "").endswith(" = 6189762.56 billing units, 1000 per core-hour"), r.block
    assert "e+0" not in (r.notice or ""), r.notice


# ---- 3. a facility with no allocation units: exactly as before ---------------------------------------------------------

async def test_a_facility_with_no_allocation_units_keeps_billing_units_or_its_listings_unit(monkeypatch):
    """Anvil states none: its terms read Slurm's billing units (on Anvil, its SU), or the allocation listing's unit
    where one was read — as before this change."""
    app = await _session(monkeypatch, template=ANVIL_TEMPLATE, schema=ANVIL_SCHEMA)
    r = await _terms(app, account=ANVIL_ACCOUNT, partition="wide")
    b = r.block
    assert (b.max_charge, b.charge_unit, b.charge_basis) == (38.4, "billing units", "128 cores × 0.3 h"), b
    app.charge_unit = "SU"   # Anvil's `mybalance` listing (connect sets it)
    r = await _terms(app, partition="wide")
    assert (r.block.max_charge, r.block.charge_unit, r.block.charge_basis) == (38.4, "SU", "128 cores × 0.3 h")


async def test_a_partition_whose_kind_has_no_unit_named_keeps_billing_units():
    """A facility that names a unit for its GPU partitions only (DeltaAI's kind of entry) quotes a CPU partition's cost
    in billing units, as before: no unit is guessed."""
    app = _ssh_app("delta", DELTA_ACCOUNT)
    app.facility.allocation_units = _units(billing_per_unit=1000, gpu="GPU-hours")
    r = await _terms(app, account=DELTA_ACCOUNT, partition="cpu", cores=4, walltime="01:00:00")
    assert (r.block.max_charge, r.block.charge_unit) == (4200.0, "billing units"), r.block
    gpu = await _terms(app, partition="gpuA100x4", gpus=1, cores=4)
    assert (gpu.block.max_charge, gpu.block.charge_unit) == (1.05, "GPU-hours"), gpu.block


# SDSC Expanse's TRESBillingWeights on `shared` and `debug`, read live 2026-12-28 (the seed's comment): a core 3600, a GB
# 1800, under MAX_TRES — SDSC's "the number of cores or the fraction of the memory requested, whichever is larger"; an SU
# is 3600, and "the minimum charge for any job is 1 SU".
EXPANSE_CPU_W, EXPANSE_MEM_W, EXPANSE_SU = 3600.0, 1800.0, 3600.0


@pytest.mark.parametrize("partition", ["shared", "debug"])
@pytest.mark.parametrize(("kw", "walltime", "billing_h"), [
    ({"cores": 1}, "00:05:00", EXPANSE_CPU_W),                                         # its default memory: the core bills
    ({"cores": 2}, "00:10:00", 2 * EXPANSE_CPU_W),                                      # the live check's block
    ({"cores": 1, "memory_gb": 16}, "00:05:00", EXPANSE_MEM_W * 16),                    # 16 GB: 8 SU an hour, never 1
    ({"cores": 8}, "00:30:00", 8 * EXPANSE_CPU_W),                                      # past the minimum
])
async def test_expanse_states_its_charge_with_its_memory_and_never_under_one_su(partition, kw, walltime, billing_h):
    """The bill figured here from SDSC's own words and weights, never from hpc-bridge's rate rule (PR #383's review round
    2, F1). A 10-minute job on 2 cores was quoted 0.44 SU, its record said 0.0417, and the allocation lost 1."""
    app = _ssh_app("expanse", "abc123")
    b = (await _terms(app, account="abc123", partition=partition, walltime=walltime, **kw)).block
    hours = (int(walltime[3:5]) + 3) / 60                                               # and the 3 min past its walltime
    su = max(1.0, math.ceil(billing_h * hours / EXPANSE_SU * 100 - 1e-9) / 100)
    assert (b.max_charge, b.charge_unit) == (pytest.approx(su), "SU"), b
    assert b.max_node_hours == pytest.approx(math.ceil(max(hours, EXPANSE_SU / billing_h) * 100 - 1e-9) / 100), b


@pytest.mark.parametrize(("cores", "walltime"), [(3, "00:10:00"), (7, "00:04:00"), (12, "00:01:00")])
async def test_a_block_at_expanses_minimum_fits_a_cap_of_one_su(cores, walltime):
    """The live runner multiplied the cores by the terms' node-hours, which are rounded up to the cent: 3 cores for 10
    minutes read 1.02 SU where the terms say 1.00, so a cap of 1 SU refused them."""
    app = _ssh_app("expanse", "abc123")
    b = (await _terms(app, account="abc123", partition="debug", walltime=walltime, cores=cores)).block
    assert b.max_charge == 1.0, b
    price = _price(app, b, "SU")
    assert price.worst == pytest.approx(1.0) and price.from_node_hours(1.0) == pytest.approx(cores)
    b.max_node_hours = 1.0                                         # node-hours that say more are still believed
    assert _price(app, b, "SU").worst == pytest.approx(cores)
    # and its bill: a job over within a second is charged it too, one that never ran is not
    for state, bill in (("COMPLETED", 1.0), ("CANCELLED", 0.0)):
        assert _bill(f"7|{state}|0|1|billing={cores * 3600},cpu={cores},mem=2G,node=1\nHPCB_SACCT_RC=0\n", price) == bill


async def test_expanses_debug_memory_is_priced_not_unknown():
    """A block on `debug` that names its memory had no price (its size was not described), and a run's spend guard refuses
    what it cannot price."""
    b = (await _terms(_ssh_app("expanse", "abc123"), account="abc123", partition="debug", walltime="00:10:00", cores=2,
                      memory_gb=4)).block
    assert (b.whole_node, b.max_charge, b.memory_share_known) == (False, 1.0, True), b


# ---- 4. the live runner reads the bill by the product's own factor -----------------------------------------------------

@pytest.mark.parametrize(("partition", "factor"), [("gpuA40x4", 0.5), ("gpuA40x4-interactive", 1.0),
                                                   ("gpuA100x8", 1.5), ("gpuH200x8", 3.0)])
async def test_the_runners_gpu_hours_are_the_products_never_the_partitions_own_weight(partition, factor):
    """Red on 6b385c5: the runner priced a 1-GPU, 30-minute block at its GPUs × hours, 0.5 — over the allocation's
    figure on gpuA40x4 (0.25) and UNDER it on gpuA100x8 (0.75) and gpuH200x8 (1.5) — and read the bill as billing ÷ the
    partition's own GPU weight, which hid the under-read. Now the worst case is the terms' own figure in GPU-hours, and
    the bill is the scheduler's billing ÷ the same factor the terms used. The worst case counts the 3 min a facility may
    bill past the walltime (0.55 h), rounded up to the cent."""
    r_ = _runs()
    app = _ssh_app("delta", DELTA_ACCOUNT)
    r = await _terms(app, account=DELTA_ACCOUNT, partition=partition, gpus=1, cores=4, walltime="00:30:00")
    price = _price(app, r.block, "GPU-hours")
    assert price is not None and price.worst == pytest.approx(math.ceil(factor * 0.55 * 100 - 1e-9) / 100), price
    assert price.per_unit == 1000.0
    sacct = f"7|COMPLETED|1800|1|billing={factor * 1000:g},cpu=4,gres/gpu=1,mem=4000M,node=1\nHPCB_SACCT_RC=0\n"
    bill = _bill(sacct, price)
    assert bill == pytest.approx(factor * 0.5)                    # run to its walltime: under the worst case
    assert r_.covered(price.worst, bill, price.rate_s)


async def test_the_runners_factor_is_the_terms_own_else_none():
    """Billed.per_unit: the registry's billing units per unit exactly where the terms converted the block's cost (their
    `charge_unit` is the registry's name for it) — Delta's 1000 in GPU-hours and in core-hours — or, where the terms
    quote no cost at all, where the registry names the cap's own unit for the block's partition (Expanse's 3600 in SU
    on `compute`: no weights curated). Else None: no factor, and main's rules (Anvil; a kind the registry names no unit for)."""
    r_ = _runs()
    billed = r_.Billed()
    for partition, extra in (("gpuA40x4", {"gpus": 1}), ("gpuH200x8", {"gpus": 1}), ("cpu", {})):
        delta = _ssh_app("delta", DELTA_ACCOUNT)
        t = (await _terms(delta, account=DELTA_ACCOUNT, partition=partition, cores=4, **extra)).block
        assert t.charge_unit in ("GPU-hours", "core-hours") and billed.per_unit(delta, t, "GPU-hours") == 1000.0
    expanse = _ssh_app("expanse", "abc123")
    t = (await _terms(expanse, account="abc123", partition="compute", walltime="00:05:00")).block
    assert t.max_charge is None and billed.per_unit(expanse, t, "SU") == 3600.0
    assert billed.per_unit(expanse, t, "GPU-hours") is None              # the registry names no GPU unit there
    anvil = _ssh_app("anvil", ANVIL_ACCOUNT)
    t = (await _terms(anvil, account=ANVIL_ACCOUNT, partition="shared", cores=1)).block
    assert billed.per_unit(anvil, t, "SU") is None
    gpu_only = _ssh_app("delta", DELTA_ACCOUNT)
    gpu_only.facility.allocation_units = _units(billing_per_unit=1000, gpu="GPU-hours")
    t = (await _terms(gpu_only, account=DELTA_ACCOUNT, partition="cpu", cores=4)).block
    assert t.charge_unit == "billing units" and billed.per_unit(gpu_only, t, "SU") is None
    assert not hasattr(r_, "BILLING_UNITS_PER_SU")     # one source of truth: the registry


def test_with_no_billing_in_the_record_a_bill_read_by_a_factor_is_not_known():
    """Review round 1 (3): a GPU-hours bill read by the registry's factor with no `billing` in the record had fallen
    back to the physical GPUs × elapsed — another unit than the A100-normalised worst case (a false understatement on
    gpuA40x4, a hidden one on gpuH200x8). Not known now; with no factor, main's rule: its GPUs × elapsed."""
    r_ = _runs()
    acct = r_.parse_accounting("slurm", "7", "7|COMPLETED|900|1|cpu=1,gres/gpu=1,node=1\nHPCB_SACCT_RC=0\n")
    assert r_.charge(acct, "GPU-hours", 1000.0) is None
    assert r_.charge(acct, "SU", 3600.0) is None
    assert r_.charge(acct, "GPU-hours") == pytest.approx(0.25)
    assert r_.charge(acct, "SU") == pytest.approx(0.25)                      # its CPUs, Slurm's default billing


def test_a_price_reads_the_terms_figure_only_in_the_caps_own_unit():
    """With the registry's factor (the terms converted), the worst case is the terms' figure where it is in the cap's
    unit, else not known — never re-read, never a cores × hours fallback (review round 1, 1). With none, main's rule:
    a GPU-hours worst case is the larger of the GPUs × hours and the charge over one GPU's own weight (review round 1,
    2)."""
    r_ = _runs()
    from hpc_bridge.models import BlockTerms

    base = {"queue": "q", "queue_source": "this_call", "account": "a", "account_source": "this_call", "nodes": 1,
            "walltime": "00:15:00", "max_node_hours": 0.25, "whole_node": False, "cores_per_node": 1,
            "gpus_per_node": 1, "memory_default": True, "charge_basis": "x"}
    gpu_hours = BlockTerms(**base, max_charge=0.4, charge_unit="GPU-hours")
    assert r_.price_of(gpu_hours, "GPU-hours", 1000.0).worst == 0.4
    assert r_.price_of(gpu_hours, "SU", 1000.0) is None
    assert r_.price_of(BlockTerms(**base, max_charge=0.4, charge_unit="core-hours"), "GPU-hours", 1000.0) is None
    assert r_.price_of(BlockTerms(**base, max_charge=0.4, charge_unit="core-hours"), "SU", 1000.0) is None
    raw = BlockTerms(**base, max_charge=400.0, charge_unit="billing units")
    assert r_.price_of(raw, "GPU-hours").worst == 0.25                                  # no GPU weight: GPUs × hours
    assert r_.price_of(raw, "GPU-hours", gpu_weight=1000.0).worst == pytest.approx(0.4)  # the larger
    assert r_.price_of(BlockTerms(**base), "GPU-hours").worst == 0.25        # no charge: its GPUs × its hours


# ---- 5. the billed sweeps' figures still reconcile ---------------------------------------------------------------------
# Each route's published bill (facility-status branch, `spend`: rounded up to 4 decimals) from a scheduler record that
# gives exactly it, against the worst case the product's terms give for that runs block through the real registry.

def _sacct(elapsed: int, tres: str) -> str:
    return f"40000001|COMPLETED|{elapsed}|1|{tres}\nHPCB_SACCT_RC=0\n"


SWEEPS = [
    # (facility, route, cap unit, ensure_endpoint_up's runs block, worst case, sacct row, published bill)
    # (the worst cases count the 3 min a facility may bill past each walltime)
    ("anvil", "personal", "SU", {"partition": "shared", "cores": 1, "walltime": "00:15:00"}, 0.3,
     _sacct(45, "billing=1,cpu=1,mem=1896M,node=1"), 0.0125),                                    # 2026-12-12
    # 2026-12-13. The record says 0.0103 SU, and so did what was published; SDSC charges 1
    ("expanse", "personal", "SU", {"partition": "debug", "cores": 1, "walltime": "00:05:00"}, 1.0,
     _sacct(37, "billing=3600,cpu=1,mem=1G,node=1"), 1.0),
    ("delta", "personal", "GPU-hours", {"partition": "gpuA40x4-interactive", "gpus": 1, "walltime": "00:05:00"}, 0.14,
     _sacct(81, "billing=1000,cpu=8,gres/gpu=1,mem=8000M,node=1"), 0.0225),                      # 2026-12-13
    ("deltaai", "personal", "GPU-hours", {"partition": "ghx4", "gpus": 1, "walltime": "00:15:00"}, 0.36,
     _sacct(34, "billing=1000,cpu=8,gres/gpu=1,mem=113000M,node=1"), 0.0095),                    # 2026-12-12
]


@pytest.mark.parametrize(("eid", "route", "unit", "block", "worst", "sacct", "published"), SWEEPS,
                         ids=[f"{s[0]}-{s[1]}" for s in SWEEPS])
async def test_the_billed_sweeps_personal_routes_still_reconcile(eid, route, unit, block, worst, sacct, published):
    r_ = _runs()
    account = {"anvil": ANVIL_ACCOUNT, "delta": DELTA_ACCOUNT}.get(eid, "abc123")
    app = _ssh_app(eid, account)
    r = await _terms(app, account=account, **block)
    price = _price(app, r.block, unit)
    assert price is not None and price.worst == pytest.approx(worst), (r.block, price)
    bill = _bill(sacct, price)
    assert bill is not None and _public().spend_value(bill) == published
    assert r_.covered(price.worst, bill, price.rate_s)


@pytest.mark.parametrize(("eid", "template", "schema", "version", "unit", "block", "worst", "sacct", "published"), [
    ("anvil", ANVIL_TEMPLATE, ANVIL_SCHEMA, "4.16.0", "SU", {"account": ANVIL_ACCOUNT, "walltime": "00:15:00"}, 0.3,
     _sacct(138, "billing=1,cpu=1,mem=1896M,node=1"), 0.0384),                                   # 2026-12-12
    ("delta", DELTA_TEMPLATE, DELTA_SCHEMA, "4.19.0", "GPU-hours",
     {"account": DELTA_ACCOUNT, "partition": "gpuA40x4-interactive", "walltime": "00:05:00"}, 0.14,
     _sacct(136, "billing=1000,cpu=1,gres/gpu=1,mem=1000M,node=1"), 0.0378),                     # 2026-12-13
], ids=["anvil-facility", "delta-facility"])
async def test_the_billed_sweeps_facility_routes_still_reconcile(monkeypatch, eid, template, schema, version, unit,
                                                                 block, worst, sacct, published):
    r_ = _runs()
    app = await _session(monkeypatch, template=template, schema=schema, eid=eid, version=version)
    r = await _terms(app, **block)
    price = _price(app, r.block, unit)
    assert price is not None and price.worst == pytest.approx(worst), (r.block, price)
    bill = _bill(sacct, price)
    assert bill is not None and _public().spend_value(bill) == published
    assert r_.covered(price.worst, bill, price.rate_s)


def test_the_sweeps_gpu_partitions_weigh_a_gpu_at_the_factor_so_old_and_new_readings_agree_there():
    """Why the GPU-hours sweeps passed before this change: their partitions weigh one GPU-hour at exactly 1000 billing
    units, so dividing by the partition's own GPU weight and by the allocation's factor read the same there."""
    a40i = resources.shape_of(_entry("delta").defaults.partitions, "gpuA40x4-interactive")
    ghx4 = resources.shape_of(_entry("deltaai").defaults.partitions, "ghx4")
    for shape in (a40i, ghx4):
        assert shape is not None and (shape.billing or {}).get("gpu") == 1000.0, shape


# ==== review round 1 (5d84866) ===========================================================================================
# Each is red on 5d84866 (the reviewer's probes, scratchpad reviewunits/): 1. an SU cap on a Delta GPU block priced at
# the cores × hours while the bill read ÷ 1000; 2. a facility with no factor lost main's GPU-hours rule; 3. a bill with
# no `billing` read in physical GPUs against an A100-normalised worst case; 4. hpc-bridge's own unit words accepted as a
# registry unit's name; 5. a GPU weight overrode a known `gpus: 0`; 6. (plausible) the runner's factor came from the
# partition the terms NAME, not the one they priced — a template that drops the partition could read the bill ÷ the
# factor while the terms stayed in billing units.

async def test_r1_1_an_su_cap_on_a_delta_gpu_block_is_not_priced():
    """gpuH200x8, 1 core and 8 GPUs, 15 minutes, cap 2 SU: the terms say 7.2 GPU-hours (8 × 3000 × 0.3 h ÷ 1000, the
    15 minutes and the 3 a facility may bill past them). On
    5d84866 the runner dropped that figure (not SU) and priced the cores × hours, 0.25 SU — under the cap — for a block
    whose bill it reads at 6 SU. A figure in another of the allocation's units is never re-read: cost not known."""
    r_, p = _runs(), _public()
    from live.manifest import Cap, RunsConfig

    app = _ssh_app("delta", DELTA_ACCOUNT)
    t = (await _terms(app, account=DELTA_ACCOUNT, partition="gpuH200x8", gpus=8, cores=1, walltime="00:15:00")).block
    assert (t.max_charge, t.charge_unit) == (7.2, "GPU-hours"), t
    price = _price(app, t, "SU")
    assert price is None
    cfg = RunsConfig(cap=Cap(2.0, "SU"), partition="gpuH200x8", cores=1, gpus=8, walltime="00:15:00")
    assert r_.refusal(t, cfg, price, spent=0.0, gpu_ok=True) == p.COST_UNKNOWN
    assert _price(app, t, "GPU-hours").worst == 7.2                       # in its own unit it is priced


async def test_r1_2_a_facility_with_no_factor_keeps_mains_gpu_hours_rule():
    """A cluster brought as your own, its GPU partition weighing only CPUs (TRESBillingWeights CPU=1.0): 1 core and 4
    GPUs for 15 minutes hold 1.0 GPU-hours. On 5d84866 the terms' raw billing (0.25) was read as GPU-hours, worst and
    bill alike, and the block passed at a quarter of what it held. With no factor the runner reads as main did: the
    larger of the GPUs × hours and the charge over one GPU's weight; the bill likewise."""
    from tests.test_resource_requests import _app

    gpu = PartitionShape(name="gpu", kind="per_core", cores=64, memory_gb=256.0, gpus=4, mem_per_core_mb=1000,
                         max_mem_per_core_known=True, billing={"cpu": 1.0})
    app = _app(partitions=(gpu,), partition="gpu")
    assert getattr(app.facility, "allocation_units", None) is None
    t = (await _terms(app, partition="gpu", gpus=4, cores=1, walltime="00:15:00")).block
    assert (t.max_charge, t.charge_unit, t.gpus_per_node) == (0.3, "billing units", 4), t   # 15 + 3 min
    price = _price(app, t, "GPU-hours")
    assert price.per_unit is None and price.worst == 1.2, price
    bill = _bill("7|COMPLETED|900|1|billing=1,cpu=1,gres/gpu=4,mem=1000M,node=1\nHPCB_SACCT_RC=0\n", price)
    assert bill == pytest.approx(1.0)


async def test_r1_3_a_bill_with_no_billing_read_by_a_factor_is_unknown_never_a_false_understatement(tmp_path):
    """Delta gpuA40x4, 1 GPU for 30 minutes: the worst case is 0.28 GPU-hours (A100-normalised, with the 3 min a
    facility may bill past the walltime). A record with no `billing=` was read as the physical GPUs × elapsed, 0.5 — FAILED "spend understated" though the real charge was the
    worst case. Not known now: `reconciled: unknown`, the worst case kept."""
    r_, p = _runs(), _public()
    app = _ssh_app("delta", DELTA_ACCOUNT)
    t = (await _terms(app, account=DELTA_ACCOUNT, partition="gpuA40x4", gpus=1, cores=4, walltime="00:30:00")).block
    price = _price(app, t, "GPU-hours")
    assert (price.worst, price.per_unit) == (0.28, 1000.0)   # 0.55 h with the 3 min a facility may bill past it
    sacct = "7|COMPLETED|1800|1|cpu=4,gres/gpu=1,mem=4000M,node=1\nHPCB_SACCT_RC=0\n"
    assert _bill(sacct, price) is None
    led = r_.Ledger(tmp_path / "spend.json")
    entry = led.reserve(facility="delta", route="personal", sweep="s", month="2026-12", unit="GPU-hours",
                        worst=price.worst)
    blk = r_.Block(facility="delta", route="personal", scheduler="slurm", job="7", price=price, entry=entry, ran=True)
    o = r_.settle(_ran(blk), r_.parse_accounting("slurm", "7", sacct), "", led)
    assert (o.result, o.evidence["reconciled"]) == ("pass", "unknown"), (o.result, o.reason)
    assert o.reason == p.runs_unknown("no charge in the record") and o.spend == 0.28


@pytest.mark.parametrize("name", ["billing units", "Billing Units", "billing unit", "node-hours", "NODE-HOURS",
                                  "node-hour"])
def test_r1_4_hpc_bridges_own_unit_words_are_never_a_registry_units_name(name):
    """`gpu: billing units` had passed the curator's check and the model: the terms would quote billing ÷ 1000 under
    the raw unit's own name ("at most 0.13 billing units" for 125). Refused at ingest; dropped when read."""
    raw = {"billing_per_unit": 1000, "gpu": name, "cpu": "core-hours"}
    with pytest.raises(ValidationError):
        _units_model().model_validate(raw)
    row = _raw("delta")
    bad = {**row, "defaults": {**row["defaults"], "allocation_units": raw}}
    assert allocation_units_raw_problems(bad), name
    entry = CatalogEntry.model_validate({k: v for k, v in bad.items() if k != "aliases"})
    assert entry.defaults.allocation_units is None
    assert _units_model().model_validate({**raw, "gpu": "GPU-hours"}).gpu == "GPU-hours"


def test_r1_5_a_partition_known_to_have_no_gpus_is_a_cpu_partition_whatever_it_weighs():
    """A site's one weight string (a GPU weight on its CPU partitions too) named a CPU block in GPU-hours. The GPU
    weight decides only where the partition's GPUs are not known."""
    units = _gpu_hours()
    assert units.unit_for(PartitionShape(name="c", gpus=0, billing={"cpu": 1000.0, "gpu": 16000.0})) == "core-hours"
    assert units.unit_for(PartitionShape(name="u", billing={"cpu": 1.0, "gpu": 1000.0})) == "GPU-hours"
    assert units.unit_for(PartitionShape(name="g", gpus=4, billing={"cpu": 1.0})) == "GPU-hours"


def test_r1_6_the_runners_factor_is_the_terms_so_a_partition_the_terms_do_not_name_never_mixes_units():
    """A facility endpoint whose template drops the partition: the terms name none (queue None) but priced the
    config's — here a GPU partition whose kind the registry names no unit for, so they stay in billing units. On
    5d84866 the runner looked up the partition the terms NAME (none: the cpu kind, `SU`, 3600) and read the bill ÷ 3600
    against a worst case in raw billing units: every bill passed. The factor is the terms' own now: none here."""
    import types

    from hpc_bridge.models import BlockTerms

    r_ = _runs()
    gpu = PartitionShape(name="gpu", kind="per_core", cores=40, gpus=4, billing={"cpu": 3600.0, "gpu": 36000.0})
    app = types.SimpleNamespace(facility=types.SimpleNamespace(
        allocation_units=_units(billing_per_unit=3600, cpu="SU"), partitions=(gpu,)))
    t = BlockTerms(queue=None, queue_source="facility_template", account="a", account_source="this_call", nodes=1,
                   walltime="00:15:00", max_node_hours=0.25, whole_node=False, cores_per_node=1, gpus_per_node=1,
                   memory_default=True, max_charge=9900.0, charge_unit="billing units", charge_basis="x")
    assert r_.Billed().per_unit(app, t, "SU") is None
    price = r_.price_of(t, "SU", None)
    bill = r_.charge(r_.parse_accounting("slurm", "7", "7|COMPLETED|900|1|billing=39600,cpu=1,node=1\n"
                                                        "HPCB_SACCT_RC=0\n"), "SU", price.per_unit, price.gpu_weight)
    assert (price.worst, bill) == (9900.0, pytest.approx(9900.0))      # one unit on both sides: raw billing units


async def test_r1_terms_on_a_facility_with_allocation_units_never_label_a_raw_figure_with_a_listings_unit():
    """So that a registry name on a charge always means the terms converted it (the runner's factor reads it so): on a
    facility that states allocation units, a partition of a kind with no name keeps "billing units" even where an
    allocation listing named a unit ("SU"), which a registry unit may also be called."""
    app = _ssh_app("delta", DELTA_ACCOUNT)
    app.facility.allocation_units = _units(billing_per_unit=1000, gpu="GPU-hours")
    app.charge_unit = "SU"
    r = await _terms(app, account=DELTA_ACCOUNT, partition="cpu", cores=4, walltime="01:00:00")
    assert (r.block.max_charge, r.block.charge_unit) == (4200.0, "billing units"), r.block


# ==== review round 2 (777306d) ===========================================================================================
# The own-unit check compared only `.strip().lower()` against four exact spellings, and a name kept its whitespace as
# written (the reviewer's probe, scratchpad reviewunitsr2/test_probe_unit_names.py: 7 failures on 777306d).

@pytest.mark.parametrize("name", ["node hours", "Node Hours", "billing-units", "Billing  Units", "billing units.",
                                  "node-hours.", "billingunits", "Node.Hours", "node hour"])
def test_r2_any_spelling_of_hpc_bridges_own_units_is_refused(name):
    """Red on 777306d for the probe's six (and "billingunits", "Node.Hours"): they passed, and the terms would quote
    billing ÷ 1000 as "at most 0.13 node hours". Compared by letters and digits alone, case aside: refused at ingest,
    dropped when read."""
    raw = {"billing_per_unit": 1000, "gpu": name, "cpu": "core-hours"}
    with pytest.raises(ValidationError):
        _units_model().model_validate(raw)
    row = _raw("delta")
    bad = {**row, "defaults": {**row["defaults"], "allocation_units": raw}}
    assert allocation_units_raw_problems(bad), name
    assert CatalogEntry.model_validate({k: v for k, v in bad.items() if k != "aliases"}).defaults.allocation_units \
        is None


async def test_r2_a_units_name_is_kept_without_stray_whitespace_so_the_terms_and_the_runner_read_it():
    """Red on 777306d: "GPU-hours " was kept as written — the terms said 'GPU-hours ' and "1000 per GPU-hours " (the
    singular missed), and the runner, comparing it with its cap's "GPU-hours", refused every Delta GPU block as cost
    not known. The name is stripped, and a run of spaces inside it read as one."""
    units = _units_model().model_validate({"billing_per_unit": 1000, "gpu": "  GPU-hours ", "cpu": "core  hours"})
    assert (units.gpu, units.cpu) == ("GPU-hours", "core hours")
    app = _ssh_app("delta", DELTA_ACCOUNT)
    app.facility.allocation_units = units
    t = (await _terms(app, account=DELTA_ACCOUNT, partition="gpuA40x4", gpus=1, cores=4, walltime="00:15:00")).block
    assert (t.max_charge, t.charge_unit) == (0.15, "GPU-hours"), t
    assert (t.charge_basis or "").endswith(" = 150 billing units, 1000 per GPU-hour"), t.charge_basis
    price = _price(app, t, "GPU-hours")
    assert price is not None and (price.worst, price.per_unit) == (0.15, 1000.0), price


# ---- the one spend system, step 3: one cost-line writer for every terms model (vault `Planned/One spend system.md`) --

def _delta_job(app, partition: str, *, gpus: int | None):
    from hpc_bridge import sched_jobs

    return sched_jobs.spec_of(app, command="true", session_id="default", account=DELTA_ACCOUNT, partition=partition,
                              nodes=None, cores=4, memory_gb=None, gpus=gpus, whole_node=None, walltime="01:00:00",
                              array=None, depends_on=None)


def test_a_job_s_a_campaign_s_and_a_swarm_s_terms_say_their_worst_case_in_the_allocation_s_own_unit():
    """Step 3 (the user's D3): ONE cost-line writer (terms.cost_line) for BlockTerms, JobTerms, CampaignTerms and
    SwarmTerms — so a Job, a campaign's pool and a swarm on Delta state their worst case in its allocation's own unit
    (GPU-hours on a GPU partition, core-hours on `cpu`: billing ÷ 1000, rounded up to the cent, the billing in the
    basis), as a block's terms already did. Words only: the envelope still counts `worst_case` in billing units. Red on
    6e32375 (no such fields: only billing units)."""
    from hpc_bridge import counterpart_pool, pool_backend, sched_jobs, swarm
    from hpc_bridge.terms import cost_words

    app = _ssh_app("delta", DELTA_ACCOUNT)
    t = sched_jobs.terms_of(app, _delta_job(app, "gpuA100x4", gpus=1), time.time() + 3600, None)
    assert (t.worst_case, t.unit) == (1050.0, "billing units"), t                       # 1 A100 × 1.05 h, as before
    assert (t.max_charge, t.charge_unit) == (1.05, "GPU-hours"), t
    assert t.charge_basis == f"{t.basis} = 1050 billing units, 1000 per GPU-hour", t.charge_basis
    said = " (= 1.05 GPU-hours, the allocation's own unit: 1050 billing units, 1000 per GPU-hour)"
    assert cost_words(t, t.unit) == said, cost_words(t, t.unit)
    cpu = sched_jobs.terms_of(app, _delta_job(app, "cpu", gpus=None), time.time() + 3600, None)
    assert (cpu.worst_case, cpu.max_charge, cpu.charge_unit) == (4200.0, 4.2, "core-hours"), cpu
    spec = pool_backend.PoolSpec(max_blocks=1, walltime="00:30:00", walltime_s=1800.0, task_walltime_s=60.0,
                         drain_period_s=60, account=DELTA_ACCOUNT, partition="gpuA100x4")
    camp = counterpart_pool.CounterpartPoolBackend().plan(app, spec, time.time() + 3600, None).terms
    assert camp.unit == "billing units" and camp.charge_unit == "GPU-hours", camp
    assert camp.max_charge == math.ceil(camp.worst_case / 1000 * 100 - 1e-9) / 100, camp
    assert (camp.charge_basis or "").startswith(camp.basis), camp.charge_basis
    sw = swarm.terms_for(app, agents=1, walltime="01:00:00", queue="gpuA100x4", account=DELTA_ACCOUNT)
    assert sw.unit == "billing units" and sw.charge_unit == "GPU-hours", sw
    assert sw.max_charge == math.ceil(sw.worst_case / 1000 * 100 - 1e-9) / 100, sw
    assert (sw.charge_basis or "").endswith(f" = {sw.worst_case:g} billing units, 1000 per GPU-hour"), sw


def test_the_cost_line_is_empty_where_there_is_no_billing_to_convert_and_a_listing_s_unit_labels_the_figure():
    """Step 3, the rest of the one writer's rule (as a block's terms): a PBS queue with no charge weights counts
    node-hours — already the allocation's unit — so its line is empty; a facility stating no allocation units keeps
    billing units, or its allocation listing's unit (Anvil's SU) on the same figure. Red on 6e32375 (no such fields)."""
    from hpc_bridge import sched_jobs
    from hpc_bridge.terms import cost_words

    pa = _ssh_app("polaris", "MyProject")
    spec = sched_jobs.spec_of(pa, command="true", session_id="default", account="MyProject", partition="preemptable",
                              nodes=1, cores=None, memory_gb=None, gpus=None, whole_node=True, walltime="01:00:00",
                              array=None, depends_on=None)
    t = sched_jobs.terms_of(pa, spec, time.time() + 3600, None)
    assert (t.unit, t.max_charge, t.charge_unit, t.charge_basis) == ("node-hours", None, None, None), t
    assert cost_words(t, t.unit) == ""
    aa = _ssh_app("anvil", ANVIL_ACCOUNT)
    spec = sched_jobs.spec_of(aa, command="true", session_id="default", account=ANVIL_ACCOUNT, partition="wide", nodes=1,
                              cores=None, memory_gb=None, gpus=None, whole_node=True, walltime="01:00:00", array=None,
                              depends_on=None)
    t = sched_jobs.terms_of(aa, spec, time.time() + 3600, None)
    assert (t.max_charge, t.charge_unit) == (t.worst_case, "billing units") and cost_words(t, t.unit) == "", t
    aa.charge_unit = "SU"   # Anvil's `mybalance` listing (connect sets it)
    t = sched_jobs.terms_of(aa, spec, time.time() + 3600, None)
    assert (t.max_charge, t.charge_unit) == (t.worst_case, "SU"), t
    assert cost_words(t, t.unit) == f" (= {t.worst_case:g} SU, as the facility's allocation listing counts it)"


def test_the_cost_line_s_words_write_a_large_figure_out_in_full_never_rounded_to_six_figures():
    """Review of #426, m1: the cost line's words wrote `:g` — 123456.12 SU read "123456", 2345678.5 read
    "2.34568e+06". They write the figure rounded up to the cent, in full (resources.charge_fig)."""
    from types import SimpleNamespace

    from hpc_bridge.terms import cost_words

    assert cost_words(SimpleNamespace(max_charge=123456.12, charge_unit="SU", charge_basis="x"), "billing units") \
        == " (= 123456.12 SU, as the facility's allocation listing counts it)"
    big = SimpleNamespace(max_charge=2345678.5, charge_unit="GPU-hours",
                          charge_basis="x = 2345678500 billing units, 1000 per GPU-hour")
    assert cost_words(big, "billing units") == (" (= 2345678.5 GPU-hours, the allocation's own unit: 2345678500 billing "
                                                "units, 1000 per GPU-hour)")
