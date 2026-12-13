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

import sys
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
from tests.test_facility_cores import ANVIL_SCHEMA, ANVIL_TEMPLATE, DELTA_SCHEMA, DELTA_TEMPLATE, SEEDS, _session
from tests.test_resource_requests import _Sized
from tests.test_spend_terms import _runners

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:   # `live` is a top-level folder of the checkout, beside src/
    sys.path.insert(0, str(REPO))

DELTA_ACCOUNT = "abcd-delta-gpu"
ANVIL_ACCOUNT = "abc123456"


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
    real.takes_resources = True
    app = AppCtx(facility=_Sized(real), profile=Profile())
    _runners(app)
    return app


async def _terms(app: AppCtx, **kw):
    r = await _ensure_endpoint_up(app, shape="compute", **kw)
    assert r.status == "needs_confirmation", r
    return r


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
    billing beside it so the user can check it against the scheduler's figure."""
    app = _ssh_app("delta", DELTA_ACCOUNT)
    r = await _terms(app, account=DELTA_ACCOUNT, partition=partition, gpus=1, cores=4, walltime="01:00:00")
    b = r.block
    billing, basis = _billing_basis(partition, 4, 1, 1.0)
    assert billing == factor * 1000
    assert (b.max_charge, b.charge_unit) == (factor, "GPU-hours"), b
    assert b.charge_basis == f"{basis} = {billing:g} billing units, 1000 per GPU-hour", b.charge_basis
    assert f"at most {factor:g} GPU-hours: {b.charge_basis}" in (r.notice or ""), r.notice


async def test_delta_cpu_bills_its_cpu_allocation_in_core_hours():
    """Red on 6b385c5 ("4000 billing units"). `cpu` charges Delta's CPU allocation, core-hours: a core-hour bills 1000
    (NCSA: 1 SU a core-hour; a 128-core node for an hour, 128): 4 cores for an hour are 4 core-hours."""
    app = _ssh_app("delta", DELTA_ACCOUNT)
    r = await _terms(app, account=DELTA_ACCOUNT, partition="cpu", cores=4, walltime="01:00:00")
    b = r.block
    assert (b.gpus_per_node or 0) == 0
    assert (b.max_charge, b.charge_unit) == (4.0, "core-hours"), b
    assert (b.charge_basis or "").endswith(" = 4000 billing units, 1000 per core-hour"), b.charge_basis


async def test_delta_facility_routes_default_block_reads_in_gpu_hours_rounded_up(monkeypatch):
    """Red on 6b385c5 (125 billing units). The facility endpoint's default block — 1 core and 1 A40 GPU for 15 minutes,
    billed by its GPU: 125 billing units — is 0.125 GPU-hours, quoted up to the cent: 0.13, never under the bill."""
    app = await _session(monkeypatch, template=DELTA_TEMPLATE, schema=DELTA_SCHEMA, eid="delta", version="4.19.0")
    r = await _terms(app, account=DELTA_ACCOUNT)
    b = r.block
    assert (b.queue, b.cores_per_node, b.gpus_per_node) == ("gpuA40x4", 1, 1), b
    assert (b.max_charge, b.charge_unit) == (0.13, "GPU-hours"), b
    assert (b.charge_basis or "").startswith("max(1 core × 31.25, 0.9 GB × 8, 1 GPU × 500) × 0.25 h"), b.charge_basis
    assert (b.charge_basis or "").endswith(" = 125 billing units, 1000 per GPU-hour"), b.charge_basis
    assert "at most 0.13 GPU-hours: " in (r.notice or ""), r.notice


async def test_a_quote_in_allocation_units_never_reads_under_the_bill():
    """17 cores on gpuA40x4 for 15 minutes bill 132.8125 billing units (cores dominate): 0.1328125 GPU-hours, quoted
    0.14 — up to the cent, never 0.13."""
    app = _ssh_app("delta", DELTA_ACCOUNT)
    r = await _terms(app, account=DELTA_ACCOUNT, partition="gpuA40x4", cores=17, gpus=1, walltime="00:15:00")
    assert (r.block.max_charge, r.block.charge_unit) == (0.14, "GPU-hours"), r.block
    assert r.block.max_charge * 1000 >= 132.8125


async def test_a_large_billing_figure_beside_it_is_written_out_in_full():
    """A whole `cpu` node for 48 hours bills its memory, 251.6 GB × 512 × 48 = 6183321.6 billing units: written out in
    full beside the 6183.33 core-hours, never as `6.18332e+06` (six significant figures, which can read under it)."""
    app = _ssh_app("delta", DELTA_ACCOUNT)
    r = await _terms(app, account=DELTA_ACCOUNT, partition="cpu", whole_node=True, walltime="48:00:00")
    assert (r.block.max_charge, r.block.charge_unit) == (6183.33, "core-hours"), r.block
    assert (r.block.charge_basis or "").endswith(" = 6183321.6 billing units, 1000 per core-hour"), r.block
    assert "e+0" not in (r.notice or ""), r.notice


# ---- 3. a facility with no allocation units: exactly as before ---------------------------------------------------------

async def test_a_facility_with_no_allocation_units_keeps_billing_units_or_its_listings_unit(monkeypatch):
    """Anvil states none: its terms read Slurm's billing units (on Anvil, its SU), or the allocation listing's unit
    where one was read — as before this change."""
    app = await _session(monkeypatch, template=ANVIL_TEMPLATE, schema=ANVIL_SCHEMA)
    r = await _terms(app, account=ANVIL_ACCOUNT, partition="wide")
    b = r.block
    assert (b.max_charge, b.charge_unit, b.charge_basis) == (32.0, "billing units", "128 cores × 0.25 h"), b
    app.charge_unit = "SU"   # Anvil's `mybalance` listing (connect sets it)
    r = await _terms(app, partition="wide")
    assert (r.block.max_charge, r.block.charge_unit, r.block.charge_basis) == (32.0, "SU", "128 cores × 0.25 h")


async def test_a_partition_whose_kind_has_no_unit_named_keeps_billing_units():
    """A facility that names a unit for its GPU partitions only (DeltaAI's kind of entry) quotes a CPU partition's cost
    in billing units, as before: no unit is guessed."""
    app = _ssh_app("delta", DELTA_ACCOUNT)
    app.facility.allocation_units = _units(billing_per_unit=1000, gpu="GPU-hours")
    r = await _terms(app, account=DELTA_ACCOUNT, partition="cpu", cores=4, walltime="01:00:00")
    assert (r.block.max_charge, r.block.charge_unit) == (4000.0, "billing units"), r.block
    gpu = await _terms(app, partition="gpuA100x4", gpus=1, cores=4)
    assert (gpu.block.max_charge, gpu.block.charge_unit) == (1.0, "GPU-hours"), gpu.block


async def test_expanse_states_no_charge_so_its_terms_are_unchanged():
    """Expanse's partitions carry no billing weights in the registry, so its terms state no charge at all (node-hours
    and the cores held): its allocation units change nothing there. They are the live runner's factor for its bill."""
    app = _ssh_app("expanse", "abc123")
    r = await _terms(app, account="abc123", partition="shared", cores=1, walltime="00:05:00")
    assert (r.block.max_charge, r.block.charge_unit, r.block.charge_basis) == (None, None, None), r.block
    assert r.block.max_node_hours == 0.09


# ---- 4. the live runner reads the bill by the product's own factor -----------------------------------------------------

@pytest.mark.parametrize(("partition", "factor"), [("gpuA40x4", 0.5), ("gpuA40x4-interactive", 1.0),
                                                   ("gpuA100x8", 1.5), ("gpuH200x8", 3.0)])
async def test_the_runners_gpu_hours_are_the_products_never_the_partitions_own_weight(partition, factor):
    """Red on 6b385c5: the runner priced a 1-GPU, 30-minute block at its GPUs × hours, 0.5 — over the allocation's
    figure on gpuA40x4 (0.25) and UNDER it on gpuA100x8 (0.75) and gpuH200x8 (1.5) — and read the bill as billing ÷ the
    partition's own GPU weight, which hid the under-read. Now the worst case is the terms' own figure in GPU-hours, and
    the bill is the scheduler's billing ÷ the same factor the terms used."""
    r_ = _runs()
    app = _ssh_app("delta", DELTA_ACCOUNT)
    r = await _terms(app, account=DELTA_ACCOUNT, partition=partition, gpus=1, cores=4, walltime="00:30:00")
    price = r_.price_of(r.block, "GPU-hours")
    assert price is not None and price.worst == pytest.approx(factor * 0.5), price
    per = r_.Billed().per_unit(app, r.block.queue)
    assert per == 1000.0
    sacct = f"7|COMPLETED|1800|1|billing={factor * 1000:g},cpu=4,gres/gpu=1,mem=4000M,node=1\nHPCB_SACCT_RC=0\n"
    bill = r_.charge(r_.parse_accounting("slurm", "7", sacct), "GPU-hours", per)
    assert bill == pytest.approx(factor * 0.5)                    # run to its walltime: the bill is the worst case
    assert r_.covered(price.worst, bill, price.rate_s)


def test_the_runners_factor_is_the_registrys_for_the_blocks_partition_else_one():
    """Billed.per_unit: the billing units in one unit of the allocation the terms quote the block in — Delta's 1000 on
    a GPU partition and on `cpu`, Expanse's 3600 — else 1 (Anvil: a billing unit is its SU; a partition whose kind
    the registry names no unit for)."""
    r_ = _runs()
    billed = r_.Billed()
    delta = _ssh_app("delta", DELTA_ACCOUNT)
    assert [billed.per_unit(delta, p) for p in ("gpuA40x4", "gpuH200x8", "cpu")] == [1000.0, 1000.0, 1000.0]
    assert billed.per_unit(_ssh_app("expanse", "abc123"), "debug") == 3600.0
    assert billed.per_unit(_ssh_app("anvil", ANVIL_ACCOUNT), "shared") == 1.0
    delta.facility.allocation_units = _units(billing_per_unit=1000, gpu="GPU-hours")
    assert billed.per_unit(delta, "cpu") == 1.0
    assert not hasattr(r_, "BILLING_UNITS_PER_SU")     # one source of truth: the registry


def test_with_no_billing_in_the_record_a_gpu_bill_is_its_gpus_by_time():
    r_ = _runs()
    acct = r_.parse_accounting("slurm", "7", "7|COMPLETED|900|1|cpu=1,gres/gpu=1,node=1\nHPCB_SACCT_RC=0\n")
    assert r_.charge(acct, "GPU-hours", 1000.0) == pytest.approx(0.25)


def test_a_price_needs_the_terms_figure_in_the_caps_own_unit():
    """A charge in another unit than the cap's is never read as the cap's: a core-hours figure is no GPU-hours, and an
    allocation listing's SU no GPU-hours; raw billing units count as they are (a facility with no factor: one billing
    unit is one unit of its allocation)."""
    r_ = _runs()
    from hpc_bridge.models import BlockTerms

    base = {"queue": "q", "queue_source": "this_call", "account": "a", "account_source": "this_call", "nodes": 1,
            "walltime": "00:15:00", "max_node_hours": 0.25, "whole_node": False, "cores_per_node": 1,
            "gpus_per_node": 1, "memory_default": True, "charge_basis": "x"}
    for unit, charge, want in (("GPU-hours", 0.4, 0.4), ("billing units", 0.4, 0.4), ("core-hours", 0.4, 0.25),
                               ("SU", 0.4, 0.25)):
        t = BlockTerms(**base, max_charge=charge, charge_unit=unit)
        assert r_.price_of(t, "GPU-hours").worst == want, unit
    assert r_.price_of(BlockTerms(**base), "GPU-hours").worst == 0.25        # no charge: its GPUs × its hours


# ---- 5. the billed sweeps' figures still reconcile ---------------------------------------------------------------------
# Each route's published bill (facility-status branch, `spend`: rounded up to 4 decimals) from a scheduler record that
# gives exactly it, against the worst case the product's terms give for that runs block through the real registry.

def _sacct(elapsed: int, tres: str) -> str:
    return f"40000001|COMPLETED|{elapsed}|1|{tres}\nHPCB_SACCT_RC=0\n"


SWEEPS = [
    # (facility, route, cap unit, ensure_endpoint_up's runs block, worst case, sacct row, published bill)
    ("anvil", "personal", "SU", {"partition": "shared", "cores": 1, "walltime": "00:15:00"}, 0.25,
     _sacct(45, "billing=1,cpu=1,mem=1896M,node=1"), 0.0125),                                    # 2026-12-12
    ("expanse", "personal", "SU", {"partition": "debug", "cores": 1, "walltime": "00:05:00"}, 0.09,
     _sacct(37, "billing=3600,cpu=1,mem=1G,node=1"), 0.0103),                                    # 2026-12-13
    ("delta", "personal", "GPU-hours", {"partition": "gpuA40x4-interactive", "gpus": 1, "walltime": "00:05:00"}, 0.09,
     _sacct(81, "billing=1000,cpu=8,gres/gpu=1,mem=8000M,node=1"), 0.0225),                      # 2026-12-13
    ("deltaai", "personal", "GPU-hours", {"partition": "ghx4", "gpus": 1, "walltime": "00:15:00"}, 0.3,
     _sacct(34, "billing=1000,cpu=8,gres/gpu=1,mem=113000M,node=1"), 0.0095),                    # 2026-12-12
]


@pytest.mark.parametrize(("eid", "route", "unit", "block", "worst", "sacct", "published"), SWEEPS,
                         ids=[f"{s[0]}-{s[1]}" for s in SWEEPS])
async def test_the_billed_sweeps_personal_routes_still_reconcile(eid, route, unit, block, worst, sacct, published):
    r_ = _runs()
    account = {"anvil": ANVIL_ACCOUNT, "delta": DELTA_ACCOUNT}.get(eid, "abc123")
    app = _ssh_app(eid, account)
    r = await _terms(app, account=account, **block)
    price = r_.price_of(r.block, unit, r_.Billed().per_unit(app, r.block.queue))
    assert price is not None and price.worst == pytest.approx(worst), (r.block, price)
    bill = r_.charge(r_.parse_accounting("slurm", "40000001", sacct), unit, price.per_unit)
    assert bill is not None and _public().spend_value(bill) == published
    assert r_.covered(price.worst, bill, price.rate_s)


@pytest.mark.parametrize(("eid", "template", "schema", "version", "unit", "block", "worst", "sacct", "published"), [
    ("anvil", ANVIL_TEMPLATE, ANVIL_SCHEMA, "4.16.0", "SU", {"account": ANVIL_ACCOUNT, "walltime": "00:15:00"}, 0.25,
     _sacct(138, "billing=1,cpu=1,mem=1896M,node=1"), 0.0384),                                   # 2026-12-12
    ("delta", DELTA_TEMPLATE, DELTA_SCHEMA, "4.19.0", "GPU-hours",
     {"account": DELTA_ACCOUNT, "partition": "gpuA40x4-interactive", "walltime": "00:05:00"}, 0.09,
     _sacct(136, "billing=1000,cpu=1,gres/gpu=1,mem=1000M,node=1"), 0.0378),                     # 2026-12-13
], ids=["anvil-facility", "delta-facility"])
async def test_the_billed_sweeps_facility_routes_still_reconcile(monkeypatch, eid, template, schema, version, unit,
                                                                 block, worst, sacct, published):
    r_ = _runs()
    app = await _session(monkeypatch, template=template, schema=schema, eid=eid, version=version)
    r = await _terms(app, **block)
    price = r_.price_of(r.block, unit, r_.Billed().per_unit(app, r.block.queue))
    assert price is not None and price.worst == pytest.approx(worst), (r.block, price)
    bill = r_.charge(r_.parse_accounting("slurm", "40000001", sacct), unit, price.per_unit)
    assert bill is not None and _public().spend_value(bill) == published
    assert r_.covered(price.worst, bill, price.rate_s)


def test_the_sweeps_gpu_partitions_weigh_a_gpu_at_the_factor_so_old_and_new_readings_agree_there():
    """Why the GPU-hours sweeps passed before this change: their partitions weigh one GPU-hour at exactly 1000 billing
    units, so dividing by the partition's own GPU weight and by the allocation's factor read the same there."""
    a40i = resources.shape_of(_entry("delta").defaults.partitions, "gpuA40x4-interactive")
    ghx4 = resources.shape_of(_entry("deltaai").defaults.partitions, "ghx4")
    for shape in (a40i, ghx4):
        assert shape is not None and (shape.billing or {}).get("gpu") == 1000.0, shape
