"""Resource requests through ensure_endpoint_up (D1–D3, vault `Planned/Resource requests.md`): the spend question
proposes a slice on a per-core partition, a whole node on a whole-node one; cores=/memory_gb=/gpus=/nodes=/whole_node=
persist for the session and a change is a term switch (spend is asked again, the old block handled as a partition
switch handles it); a request the partition cannot give, or a facility endpoint's template does not take, is refused
before anything is submitted, saying why; the block's job asks the scheduler for that size. On a facility endpoint only
its own template's keys size a block."""
import dataclasses
import time

import pytest

from hpc_bridge import connect, warmth
from hpc_bridge.agents import Agent
from hpc_bridge.catalog.entry import CatalogEntry
from hpc_bridge.context import Rejection
from hpc_bridge.core import Core, ToolCall
from hpc_bridge.facility import remote
from hpc_bridge.facility.mep import MEPFacility
from hpc_bridge.facility.remote import SlurmFacility
from hpc_bridge.models import BlockTerms, FacilityDetails, PartitionShape, ShellOutcome
from hpc_bridge.notices.spend import _connect_terms_note
from hpc_bridge.profile import Profile
from hpc_bridge.resources import CORES, GPUS, MEM, WHOLE
from hpc_bridge.server import AppCtx, _ensure_endpoint_up
from hpc_bridge.terms import beyond, same_block, size_key
from tests.fakes import FakeFacility, fake_mep_entry
from tests.support.node_block import (  # noqa: F401 - the fixture
    asks,
    came_up,
    confirm,
    node_jobs,
    on_node,
    submitted,
    yes,
)
from tests.test_mep_server import ANVIL_SCHEMA, DELTA_SCHEMA, _Meta, _Templated
from tests.test_spend_terms import _mep_app, _runners

pytestmark = pytest.mark.usefixtures("node_jobs")

# Anvil's `shared`: DefMemPerCPU=1896 and — read live 2026-11-10 — MaxMemPerCPU=1896, the share Slurm enforces
SHARED = PartitionShape(name="shared", kind="per_core", why="SelectType=select/cons_tres, OverSubscribe=NO",
                        cores=128, memory_gb=251.4, mem_per_core_mb=1896, max_mem_per_core_mb=1896,
                        billing={"cpu": 1.0})
WHOLE_P = PartitionShape(name="wholenode", kind="whole_node", why="OverSubscribe=EXCLUSIVE", cores=128,
                         memory_gb=251.4, billing={"cpu": 1.0})
CAPPED = PartitionShape(name="capped", kind="per_core", cores=128, max_cores_per_job=127)


class _Sized(FakeFacility):
    """An SSH facility as the server sees one: its login endpoint comes up warm (a fake), with a REAL SlurmFacility's
    config, its size mapping (dispatch_uec, block_size) and what discovery saw of its partitions."""

    def __init__(self, real: SlurmFacility) -> None:
        super().__init__()
        self.workers = 1
        self._real = real
        self.profile = real.profile
        self.account_required = real.account_required
        self.partitions = real.partitions
        self.allocation_units = getattr(real, "allocation_units", None)
        self.scheduler = real.profile.scheduler

    def config_template(self, profile):
        return self._real.config_template(profile)

    def dispatch_uec(self, uec):
        return self._real.dispatch_uec(uec)

    def block_size(self, uec):
        return self._real.block_size(uec)


def _app(*, partitions=(SHARED, WHOLE_P, CAPPED), **kw) -> AppCtx:
    prof = remote.MachineProfile(name="anvil-byo", endpoint_name="hpc-bridge-anvil", env_setup="true",
                                 interface="ib0", partition="shared", account="", worker_init="true",
                                 partitions=tuple(partitions))
    real = SlurmFacility(dataclasses.replace(prof, **kw), cli=None)
    app = AppCtx(facility=_Sized(real), profile=Profile())
    _runners(app)
    return app


def _compute(app: AppCtx) -> dict:
    return app.shapes["compute"].user_endpoint_config


# ---- D3: the spend question proposes a slice ------------------------------------------------------------------------

async def test_the_spend_question_proposes_a_slice_on_a_per_core_partition(tmp_path):
    w = on_node(_app(), tmp_path)
    res = await _ensure_endpoint_up(w.app, shape="compute")
    b = res.block
    assert res.status == "needs_confirmation" and submitted(w) == []
    assert (b.whole_node, b.cores_per_node, b.memory_gb, b.memory_default, b.size_source) == (
        False, 8, 14.8, True, "proposed")
    assert (b.max_charge, b.charge_basis) == (4.4, "8 cores × 0.55 h")   # 30 min + the 3 min allowance
    # 8 × 1896 MB said to one decimal, never up: "15 GB" said back is over the share (the Anvil live test, 2026-11-10)
    assert ("1 node × 8 cores, 14.8 GB (the partition's default per core) for up to 00:30:00 (at most 0.55 node-hours: "
            "the walltime and 3 min a facility may bill past it; at most 4.4 billing units: 8 cores × 0.55 h)"
            ) in res.notice
    assert "hpc-bridge's proposal for this per-core partition, a slice and not the whole node" in res.notice
    assert "with cores=/memory_gb=/gpus=/nodes= in the same call" in res.notice
    # confirmed as proposed: the block's job asks for that slice — not exclusive, 8 cores, the partition's memory default
    answer = await yes(w)
    assert answer.block.size_source == "proposed" and (await came_up(w, answer)).status == "up"
    asked = asks(w)
    assert {"--nodes=1", "--ntasks-per-node=1", "--cpus-per-task=8"} <= set(asked) and "--exclusive" not in asked
    assert not [line for line in asked if line.startswith("--mem")]


async def test_a_whole_node_partition_is_a_whole_node_and_a_slice_there_is_refused(tmp_path):
    w = on_node(_app(), tmp_path)
    app = w.app
    res = await _ensure_endpoint_up(app, shape="compute", partition="wholenode")
    b = res.block
    assert res.status == "needs_confirmation"
    assert (b.whole_node, b.cores_per_node, b.size_source, b.max_charge) == (True, 128, "partition", 70.4)
    assert "1 whole node (128 cores)" in res.notice
    assert "Whole nodes: partition 'wholenode' hands out only whole nodes (OverSubscribe=EXCLUSIVE)" in res.notice
    # a slice there: refused, nothing set (the partition, the choice and the runner as they were)
    before = (dict(_compute(app)), dict(app.compute_choice))
    refused = await _ensure_endpoint_up(app, shape="compute", partition="wholenode", cores=8)
    assert "hands out whole nodes only" in refused.notice and "a per-core partition (shared, capped)" in refused.notice
    assert refused.status == "needs_confirmation"            # the standing state, never a `down`
    assert (dict(_compute(app)), dict(app.compute_choice)) == before and submitted(w) == []


# a partition of unlike nodes, as `sinfo` shows one: its smallest node has no GPU and its largest has 2
MIXED = PartitionShape(name="mixed", kind="whole_node", cores=4, memory_gb=3.9, gpus=0, max_gpus_per_node=2)
ALIKE = PartitionShape(name="alike", kind="whole_node", cores=4, memory_gb=3.9, gpus=2, max_gpus_per_node=2)
# PBS: most nodes have 4, a few have 8
ODD = PartitionShape(name="odd", kind="whole_node", cores=4, memory_gb=3.9, gpus=4, max_gpus_per_node=8, gpu_node_gpus=4)
NONE_OUT = "gpus=0 asks for none, but a whole node comes with the GPUs it has, so these terms still count them"


@pytest.mark.parametrize(("partition", "gpus", "words", "most", "says", "none_out"), [
    ("mixed", None, "up to 2 GPUs", True, "The nodes of partition 'mixed' are not alike, and this block may get one with none", False),
    ("mixed", 0, "up to 2 GPUs", True, "this block may get one with none", True),   # a free run of 2026-12-26
    ("mixed", 1, "up to 2 GPUs", True, "this block may get one with fewer", False),   # one was asked for: never none
    ("mixed", 2, ", 2 GPUs", False, "", False),         # asked for: no other node will do
    ("odd", None, "up to 8 GPUs", True, "this block may get one with fewer", False),
    ("alike", None, ", 2 GPUs", False, "", False),
    ("alike", 0, ", 2 GPUs", False, "", True),
    ("shared", 0, "8 cores", False, "", False)])        # a slice holds what it asks for
async def test_a_whole_nodes_gpus_are_said_as_sure_only_where_every_node_has_them(partition, gpus, words, most, says,
                                                                                none_out):
    app = _app(partitions=(SHARED, MIXED, ALIKE, ODD))
    res = await _ensure_endpoint_up(app, shape="compute", partition=partition, gpus=gpus)
    assert res.status == "needs_confirmation" and res.block.gpus_at_most is most, res
    assert words in res.notice and ("up to" in words or "up to 2 GPUs" not in res.notice), res.notice
    assert says in res.notice and ("are not alike" in res.notice) == bool(says), res.notice
    assert (NONE_OUT in res.notice) == none_out, res.notice
    assert res.block.gpus_per_node == {"mixed": 2, "odd": 8, "alike": 2, "shared": None}[partition]   # the most it holds


async def test_a_request_is_what_the_block_asks_for_and_it_persists_for_the_session(tmp_path):
    w = on_node(_app(), tmp_path)
    app = w.app
    res = await yes(w, cores=2, memory_gb=2)
    b = res.block
    assert (b.cores_per_node, b.memory_gb, b.memory_default, b.size_source) == (2, 2.0, False, "this_call")
    assert (await came_up(w, res)).status == "up"
    assert {"--cpus-per-task=2", "--mem=2G"} <= set(asks(w)) and "--exclusive" not in asks(w)
    # a stop drops the shape; the next block is seeded with the session's size (as its partition and account)
    warmth._drop_compute_shape_locked(app)
    again = await _ensure_endpoint_up(app, shape="compute")
    assert again.status == "needs_confirmation" and again.block.size_source == "earlier_call"
    assert (_compute(app)[CORES], _compute(app)[MEM]) == (2, 2) and again.block.cores_per_node == 2


@pytest.mark.slow
async def test_a_size_change_is_a_term_switch_and_the_terms_can_come_back(tmp_path):
    w = on_node(_app(), tmp_path / "a")
    app = w.app
    assert (await confirm(w, cores=2)).status == "up"
    switched = await _ensure_endpoint_up(app, shape="compute", cores=4)
    assert switched.status == "needs_confirmation" and not app.shapes["compute"].spend_confirmed
    assert "the partition, account or size has changed since spend was confirmed" in switched.notice
    assert "the one on partition 'shared', 1 node × 2 cores, 3.7 GB)" in switched.notice
    assert app.shapes["compute"].switch.terms == ("shared", "", (1, False, 2, 3.7, None), "00:30:00")   # what it held
    back = await _ensure_endpoint_up(app, shape="compute", cores=2)
    assert ("a partition, account or size switch dropped the confirmation, and the terms are back to the ones it "
            "covered (partition 'shared', 1 node × 2 cores, 3.7 GB)") in back.notice
    # changing and confirming in one call: its answer says what the confirmation is for (a receipt)
    moved = await yes(w, cores=6)
    assert moved.notice.startswith("This confirmation is for a new block: the partition, account or size changed "
                                   "from partition 'shared', 1 node × 2 cores, 3.7 GB.")
    assert (await came_up(w, moved)).status == "up" and "--cpus-per-task=6" in asks(w)
    # a partition switch alone keeps the old wording
    # a partition switch onto a partition whose block holds the same keeps the old wording; one whose block differs
    # (capped: no per-core memory default) says the size moved too
    app2 = _app(partitions=(SHARED, SHARED.model_copy(update={"name": "twin"}), CAPPED))
    assert (await confirm(on_node(app2, tmp_path / "b"))).status == "up"
    p = await _ensure_endpoint_up(app2, shape="compute", partition="twin")
    assert "the partition or account has changed since spend was confirmed" in p.notice
    p = await _ensure_endpoint_up(app2, shape="compute", partition="capped")
    assert "the partition, account or size has changed since spend was confirmed" in p.notice


async def test_whole_node_true_clears_a_slice_and_conflicts_with_fewer_cores():
    app = _app()
    await _ensure_endpoint_up(app, shape="compute", cores=8, memory_gb=16)
    whole = await _ensure_endpoint_up(app, shape="compute", whole_node=True)
    assert whole.block.whole_node is True and whole.block.cores_per_node == 128
    assert CORES not in _compute(app) and MEM not in _compute(app) and _compute(app)[WHOLE] is True
    assert app.compute_choice[CORES] is None                 # cleared for the session too: a stop does not bring it back
    clash = await _ensure_endpoint_up(app, shape="compute", whole_node=True, cores=8)
    assert "every core of a node (128" in clash.notice and _compute(app)[WHOLE] is True


async def test_a_request_over_a_qos_cap_or_a_node_is_refused_before_anything_is_submitted(tmp_path):
    w = on_node(_app(), tmp_path)
    app = w.app
    capped = await _ensure_endpoint_up(app, shape="compute", partition="capped", cores=128, confirm_spend=True)
    assert "over the QOS cap of partition 'capped': at most 127 cores per job" in capped.notice
    assert capped.status == "needs_confirmation" and submitted(w) == [] and app.compute_choice == {}
    big = await _ensure_endpoint_up(app, shape="compute", memory_gb=512)
    assert "more than a node of partition 'shared' has (251.4 GB)" in big.notice
    bad = await _ensure_endpoint_up(app, shape="compute", cores=0)
    assert "invalid cores 0" in bad.notice and bad.status == "needs_confirmation"


async def test_several_nodes_are_one_shell_on_the_first_node(tmp_path):
    w = on_node(_app(), tmp_path)
    res = await _ensure_endpoint_up(w.app, shape="compute", nodes=2, cores=4)
    assert "2 nodes × 4 cores, 7.4 GB (the partition's default per core)" in res.notice
    assert "2 nodes: one shell, on the first node — run work across them with srun from it" in res.notice
    assert "nodes you do not use still bill" in res.notice and res.block.max_charge == 4.4
    await yes(w)
    assert {"--nodes=2", "--ntasks-per-node=1", "--cpus-per-task=4"} <= set(asks(w))


async def test_the_login_shape_has_no_size_and_a_live_command_blocks_a_size_change(tmp_path):
    w = on_node(_app(), tmp_path)
    app = w.app
    login = await _ensure_endpoint_up(app, shape="login", cores=4)
    assert "with no block to size; ignored cores" in login.notice
    assert (await confirm(w)).status == "up"
    app.shapes["compute"].inflight = 1
    busy = await _ensure_endpoint_up(app, shape="compute", cores=4)
    assert "can't change the block's size (cores=4)" in busy.notice and CORES not in _compute(app)
    assert len(submitted(w)) == 1


async def test_a_rejected_block_then_a_new_size_is_not_the_same_terms_again():
    app = _app()
    await _ensure_endpoint_up(app, shape="compute", cores=2)
    rt = app.shapes["compute"]
    rt.rejection = Rejection("sbatch: error: QOSMaxCpuPerJobLimit", "shared", "", True,
                             size=size_key(app, _compute(app)))   # what the rejected block held
    same = await _ensure_endpoint_up(app, shape="compute")
    assert "Confirming the same terms again repeats a request the scheduler refuses" in same.notice
    changed = await _ensure_endpoint_up(app, shape="compute", cores=1)
    assert "The partition, account or size has changed since" in changed.notice


async def test_pbs_a_slice_of_a_queue_and_its_select(tmp_path):
    workq = PartitionShape(name="workq", kind="per_core", cores=64, memory_gb=256.0, gpus=4, place="free:shared")
    w = on_node(_app(partitions=(workq,), scheduler="pbs", partition="workq", cpus_per_node=64), tmp_path)
    res = await _ensure_endpoint_up(w.app, shape="compute", gpus=1)
    assert "queue 'workq'" in res.notice and "1 node × 8 cores, 32 GB, 1 GPU" in res.notice
    await yes(w)
    assert {"-l select=1:ncpus=8:mem=32gb:ngpus=1", "-l place=free:shared", "-q workq"} <= set(asks(w))


# ---- connect: the next block's terms ask about the slice --------------------------------------------------------------

async def test_connect_asks_whether_the_proposed_slice_is_enough(monkeypatch):
    app = _app()
    app.machine = "anvil-byo"
    terms = connect._next_block_terms(app)
    assert terms.size_source == "proposed" and terms.cores_per_node == 8
    note = _connect_terms_note(app, terms)
    assert "whether that slice is enough (or the cores, memory and GPUs the work needs)" in note
    assert "ensure_endpoint_up(account=…, partition=…, cores=…, confirm_spend=True)" in note


async def test_a_bring_your_own_proposal_carries_its_partitions_into_the_bound_facility(monkeypatch):
    # the probe's draft keeps what it saw of each partition server-side, as its env_setup: a details= that leaves it
    # out (as the proposal asks) still sizes the block by it
    from pathlib import Path

    from hpc_bridge import binding, discovery

    text = (Path(__file__).resolve().parent / "resource_fixtures" / "anvil-probe.txt").read_text()
    draft, _notes = discovery.parse_probe(text, ssh_host="anvil.example.edu")
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.proposed_drafts["anvil-byo"] = draft
    seen = {}

    def build(entry, *, account, **_):
        seen["entry"] = entry
        return FakeFacility()

    monkeypatch.setattr(binding, "_facility_from_entry", build)

    async def run_login(cmd):
        return ShellOutcome(phase="complete", block_state="warm", exit_code=0, stdout="")

    confirmed = FacilityDetails(**{k: v for k, v in draft.model_dump().items() if k not in ("env_setup", "partitions")})
    await connect._connect_facility(app, "anvil-byo", details=confirmed, run_login=run_login)
    parts = {p.name: p for p in seen["entry"].defaults.partitions}
    assert parts["shared"].kind == "per_core" and parts["wholenode"].kind == "whole_node"


# ---- a facility endpoint: only its own template's keys size a block ----------------------------------------------------

def _anvil_like(**over) -> CatalogEntry:
    return fake_mep_entry(id="anvil", account_required=True, defaults={
        "partition": "shared", "walltime": "00:15:00", "init_blocks": 1, "extra": {"cores_per_node": 1},
        "partitions": [SHARED.model_dump()]}, **over)


async def test_a_facility_endpoint_takes_the_size_its_strict_schema_lists(monkeypatch):
    schema = {**ANVIL_SCHEMA, "properties": {**ANVIL_SCHEMA["properties"], "mem_per_node": {"type": "integer"},
                                             "exclusive": {"type": "boolean"}}}
    monkeypatch.setattr("tests.test_spend_terms._Status", lambda: _Meta(schema))
    app, res = await _mep_app(monkeypatch, _anvil_like())
    # the entry sends cores_per_node: 1 and no exclusive: the template may keep parsl's whole node — costed as one
    assert (res.block.whole_node, res.block.cores_per_node, res.block.max_charge) == (None, 1, 38.4)
    ok = await _ensure_endpoint_up(app, shape="compute", account="abc123456", cores=8, memory_gb=16)
    # cores= sends exclusive: false where the schema lists it — but with no template read, nothing shows the template
    # renders it: the size is asked, and the terms still count the whole node it may be (review round 2). 16 GB is
    # over 8 cores' share of 1896 MB: 9 cores are sent (the Anvil live test of 2026-11-10)
    assert ok.block.cores_per_node == 9 and ok.block.cores_asked == 8, ok.block
    assert ok.block.whole_node is None and ok.block.size_source == "this_call"
    assert ok.block.max_charge == 38.4 and "a whole node's worth" in ok.notice
    gpus = await _ensure_endpoint_up(app, shape="compute", gpus=1)
    assert "this facility's endpoint sets the block size: its published template has no `gpus_per_node` setting" in (
        gpus.notice)
    await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    sent = app.built[-1]
    assert (sent["cores_per_node"], sent["mem_per_node"], sent["exclusive"]) == (9, 16, False)
    assert "gpus_per_node" not in sent
    whole = await _ensure_endpoint_up(app, shape="compute", whole_node=True)
    assert whole.block.whole_node is True and "cores_per_node" not in _compute(app)


async def test_a_permissive_schema_takes_what_its_template_renders(monkeypatch):
    monkeypatch.setattr("tests.test_spend_terms._Status", lambda: _Templated(
        DELTA_SCHEMA, "provider:\n  mem_per_node: {{ mem_per_node | default(none) }}\n"))
    app, _ = await _mep_app(monkeypatch, _anvil_like())
    assert (await _ensure_endpoint_up(app, shape="compute", account="x", memory_gb=8)).block.memory_gb == 8.0
    # the entry sends cores_per_node, but the template read renders none of it: dropped there, so refused here (review
    # round 2: the entry sending a key is no evidence against the template itself)
    assert "no `cores_per_node` setting" in (await _ensure_endpoint_up(app, shape="compute", cores=2)).notice
    refused = await _ensure_endpoint_up(app, shape="compute", whole_node=True)
    assert "no `exclusive` setting" in refused.notice


async def test_a_permissive_schema_with_no_template_read_takes_what_the_entry_sends(monkeypatch):
    monkeypatch.setattr("tests.test_spend_terms._Status", lambda: _Meta(DELTA_SCHEMA))
    app, _ = await _mep_app(monkeypatch, _anvil_like())
    two = await _ensure_endpoint_up(app, shape="compute", account="x", cores=2)
    assert (two.block.cores_per_node, two.block.whole_node) == (2, None)   # sent; the template's own sharing decides
    assert "no `mem_per_node` setting" in (await _ensure_endpoint_up(app, shape="compute", memory_gb=8)).notice


async def test_a_facility_key_map_renames_a_size_key_at_the_wire(monkeypatch):
    schema = {"type": "object", "additionalProperties": False,
              "properties": {k: {} for k in ("ACCOUNT_ID", "partition", "walltime", "GPUS_PER_NODE", "worker_init",
                                             "nodes_per_block", "init_blocks", "max_blocks")}}
    monkeypatch.setattr("tests.test_spend_terms._Status", lambda: _Meta(schema))
    entry = fake_mep_entry(id="nesi", account_required=True,
                           compute={"scheduler": "slurm", "interface": "ib0", "env_setup": "true",
                                    "scratch_root": "$HOME/.hpc-bridge",
                                    "key_map": {"account": "ACCOUNT_ID", "gpus_per_node": "GPUS_PER_NODE"}})
    app, _ = await _mep_app(monkeypatch, entry)
    res = await _ensure_endpoint_up(app, shape="compute", account="nesi00001", gpus=2, confirm_spend=True)
    assert res.status == "up" and res.block.gpus_per_node == 2
    assert app.built[-1]["GPUS_PER_NODE"] == 2 and "gpus_per_node" not in app.built[-1]
    assert "cores=" not in str(await _ensure_endpoint_up(app, shape="compute"))   # untouched by an unasked key
    refused = await _ensure_endpoint_up(app, shape="compute", cores=4)
    assert "no `cores_per_node` setting" in refused.notice


def test_a_facility_endpoint_reads_its_partitions_from_the_registry_entry():
    fac = MEPFacility.from_entry(_anvil_like())
    assert [p.name for p in fac.partitions] == ["shared"] and fac.partitions[0].mem_per_core_mb == 1896


async def test_the_expanse_entry_proposes_a_slice_on_shared_and_a_whole_node_on_compute(tmp_path):
    # the registry carries the classification (no probe for a curated facility): `shared` per core with its QOS's
    # 127-CPU cap, `compute` whole nodes — and the entry's `exclusive: false` for shared is no slice request on compute
    from pathlib import Path

    from hpc_bridge.catalog.bundled import BundledCatalog
    from hpc_bridge.facility.remote import profile_from_catalog_entry

    seeds = Path(remote.__file__).resolve().parents[1] / "catalog" / "seed"
    entry = next(e for e in BundledCatalog(seeds / "sdsc-expanse.yaml").entries() if e.id == "expanse")
    prof = profile_from_catalog_entry(entry, user="u", account="abc123")
    app = AppCtx(facility=_Sized(SlurmFacility(prof, cli=None)), profile=Profile())
    w = on_node(app, tmp_path)
    shared = await _ensure_endpoint_up(app, shape="compute")
    assert (shared.block.cores_per_node, shared.block.size_source, shared.block.whole_node) == (8, "proposed", False)
    over = await _ensure_endpoint_up(app, shape="compute", cores=128)
    assert "at most 127 cores per job" in over.notice and CORES not in _compute(app)
    compute = await _ensure_endpoint_up(app, shape="compute", partition="compute")
    assert compute.status == "needs_confirmation" and compute.block.whole_node is True
    assert compute.block.size_source == "partition" and "whole-node charging" in compute.notice
    await yes(w)
    assert {"--partition=compute", "--exclusive"} <= set(asks(w))
    assert not [line for line in asks(w) if line.startswith("--cpus-per-task")]


# ---- a yes covers a block no bigger than the terms last stated ------------------------------------------------------

@pytest.mark.parametrize(("names", "bigger"), [
    ({"nodes": 4}, "4 nodes (was 1)"),
    ({"walltime": "02:00:00"}, "a walltime of 02:00:00 (was 00:30:00)"),
    ({"cores": 32}, "32 cores per node (was 8); 59.2 GB per node (was 14.8); up to 17.6 billing units (was 4.4 billing units)"),
    ({"memory_gb": 100}, "100 GB per node (was 14.8)"),
    ({"partition": "wholenode"}, "a whole node (was a part of one)"),   # the queue alone, whose block holds more
    ({"partition": "dear"}, "up to 8.8 billing units (was 4.4 billing units)"),   # the same size at twice the rate
])
async def test_a_yes_to_a_bigger_block_than_the_stated_one_is_asked_again(tmp_path, names, bigger):
    dear = SHARED.model_copy(update={"name": "dear", "billing": {"cpu": 2.0}})
    w = on_node(_app(partitions=(SHARED, WHOLE_P, dear)), tmp_path)
    ensure = ToolCall(w.app, Agent()).ensure_endpoint_up
    stated = await ensure()
    assert stated.status == "needs_confirmation" and stated.block.max_charge == 4.4
    asked = await ensure(confirm_spend=True, **names)
    assert asked.status == "needs_confirmation" and submitted(w) == [], asked
    assert asked.notice.startswith("This call's confirm_spend started nothing") and bigger in asked.notice
    assert asked.block.max_charge > 4.4 and "Ask the user, naming these terms" in asked.notice
    # the user has now been told: their yes starts that block, once
    started = await ensure(confirm_spend=True)
    assert started.status == "provisioning" and len(submitted(w)) == 1, started
    assert started.block.model_dump(exclude={"size_source", "queue_source", "walltime_source"}) == asked.block.model_dump(
        exclude={"size_source", "queue_source", "walltime_source"})


@pytest.mark.parametrize("names", [
    {}, {"nodes": 1}, {"cores": 4}, {"memory_gb": 8}, {"walltime": "00:10:00"}, {"account": "other"}, {"partition": "twin"},
])
async def test_a_yes_to_the_stated_block_or_a_smaller_one_starts_it(tmp_path, names):
    twin = SHARED.model_copy(update={"name": "twin"})
    w = on_node(_app(partitions=(SHARED, twin)), tmp_path)
    ensure = ToolCall(w.app, Agent()).ensure_endpoint_up
    await ensure()
    started = await ensure(confirm_spend=True, **names)
    assert started.status == "provisioning" and len(submitted(w)) == 1, started


async def test_the_terms_and_the_yes_may_come_in_one_call_where_none_were_stated(tmp_path):
    w = on_node(_app(), tmp_path)
    ensure = ToolCall(w.app, Agent()).ensure_endpoint_up
    started = await ensure(nodes=2, confirm_spend=True)
    assert started.status == "provisioning" and started.block.nodes == 2 and len(submitted(w)) == 1
    # its receipt stated them: a yes to more is asked about, while the same yes again is a poll
    assert (await ensure(nodes=2, confirm_spend=True)).status == "provisioning"
    asked = await ensure(nodes=3, confirm_spend=True)
    assert "3 nodes (was 2)" in asked.notice and len(submitted(w)) == 1


async def test_a_bigger_yes_leaves_the_block_that_is_up_until_the_user_has_seen_its_terms(tmp_path):
    w = on_node(_app(), tmp_path)
    call = ToolCall(w.app, Agent())
    first = await call.ensure_endpoint_up(confirm_spend=True)
    before, rt = dict(_compute(w.app)), w.app.shapes["compute"]
    # work on it holds off any other block, and that is said before the user is asked about one
    rt.inflight = 1
    for state, status in (("provisioning", "provisioning"), ("warm", "up")):   # the block as it is: queued, then running
        rt.block.warm_confirmed_at = time.monotonic() if state == "warm" else None
        held = await call.ensure_endpoint_up(nodes=2, confirm_spend=True)
        assert (held.status, held.block_state, held.block) == (status, state, None), held
        assert "can't change the block: a command is still running" in held.notice
    rt.inflight, rt.block.warm_confirmed_at = 0, None
    asked = await call.ensure_endpoint_up(nodes=2, confirm_spend=True)
    assert asked.status == "needs_confirmation" and asked.block.nodes == 2 and "2 nodes (was 1)" in asked.notice
    assert "The block that is up now stays as it is until the yes to these terms" in asked.notice
    assert _compute(w.app) == before and rt.spend_confirmed and rt is w.app.shapes["compute"] and len(submitted(w)) == 1
    assert (await call.ensure_endpoint_up()).block_job_id == first.block_job_id   # a "no" leaves the user their node
    again = await call.ensure_endpoint_up(nodes=2, confirm_spend=True)
    assert again.block.nodes == 2 and again.block_job_id != first.block_job_id and len(submitted(w)) == 2
    # the same refusal, for terms the user has seen: the block is said as it is there too
    rt = w.app.shapes["compute"]
    rt.inflight = 1
    for state, status in (("provisioning", "provisioning"), ("warm", "up")):
        rt.block.warm_confirmed_at = time.monotonic() if state == "warm" else None
        held = await call.ensure_endpoint_up(nodes=1, confirm_spend=True)
        assert (held.status, held.block_state) == (status, state) and "can't change the block" in held.notice, held


async def test_a_size_another_conversation_chose_counts_where_the_terms_could_not_say_it(tmp_path):
    bare = PartitionShape(name="shared", kind="per_core", cores=128)   # no memory share, no weights
    w = on_node(_app(partitions=(bare,)), tmp_path)
    one, other = (ToolCall(w.app, Agent(id=f"{root}-agent", root=root)).ensure_endpoint_up for root in ("one", "other"))
    assert (await one()).block.memory_gb is None
    await other(memory_gb=200)
    asked = await one(confirm_spend=True)
    assert asked.status == "needs_confirmation" and "200 GB per node (was not known)" in asked.notice, asked
    assert submitted(w) == []


async def test_a_connects_terms_are_stated_too(monkeypatch):
    app, _res = await _mep_app(monkeypatch)
    call = ToolCall(app, Agent())
    res = await call.connect_facility("globus1", route="facility")
    assert res.block.walltime == "02:00:00"
    asked = await call.ensure_endpoint_up(walltime="04:00:00", confirm_spend=True)
    assert asked.status == "needs_confirmation" and "a walltime of 04:00:00 (was 02:00:00)" in asked.notice, asked
    assert app.built == [] and asked.block.walltime == "04:00:00"
    assert (await call.ensure_endpoint_up(walltime="04:00:00", confirm_spend=True)).status == "up"


async def test_run_shells_question_states_the_terms_too(tmp_path):
    w = on_node(_app(), tmp_path)
    call = ToolCall(w.app, Agent())
    assert (await call.run_shell("hostname")).phase == "needs_confirmation"
    assert "2 nodes (was 1)" in (await call.ensure_endpoint_up(nodes=2, confirm_spend=True)).notice
    assert submitted(w) == []


async def test_what_one_conversation_was_told_covers_no_others_yes(tmp_path):
    w = on_node(_app(), tmp_path)
    one, other = (ToolCall(w.app, Agent(id=f"{root}-agent", root=root)).ensure_endpoint_up for root in ("one", "other"))
    await one()
    assert (await other(nodes=4)).block.nodes == 4   # the session's terms now, which the first one's user never saw
    asked = await one(confirm_spend=True)
    assert asked.status == "needs_confirmation" and "4 nodes (was 1)" in asked.notice and submitted(w) == []
    assert (await other(confirm_spend=True)).status == "provisioning" and len(submitted(w)) == 1


@pytest.mark.parametrize(("size", "said"), [
    ({"nodes": 2}, "2 nodes (was 1)"),
    ({"memory_gb": 200}, "200 GB per node (was not known)"),   # nothing the terms of the block that is up could say
    ({"gpus": 4}, "4 GPUs per node (was 0)"),
])
async def test_a_bigger_yes_beside_another_conversations_block_leaves_it_and_asks_once(tmp_path, size, said):
    w = on_node(_app(partitions=(PartitionShape(name="shared", kind="per_core", cores=128, gpus=4),)), tmp_path)
    one, other = (ToolCall(w.app, Agent(id=f"{root}-agent", root=root)).ensure_endpoint_up for root in ("one", "other"))
    first = await one(confirm_spend=True)
    assert (await other()).status == "needs_confirmation"
    before = dict(_compute(w.app))
    asked = await other(**size, confirm_spend=True)
    assert asked.status == "needs_confirmation" and said in asked.notice, asked
    assert "stays as it is until the yes to these terms" in asked.notice and asked.block_state == "provisioning"
    assert _compute(w.app) == before and w.app.shapes["compute"].spend_confirmed and len(submitted(w)) == 1
    # a command of theirs meanwhile is answered with the terms of the block that is up, which take nothing back
    assert (await ToolCall(w.app, Agent(id="other-agent", root="other")).run_shell("hostname")).block.nodes == 1
    again = await other(**size, confirm_spend=True)   # the same call again, on that user's yes: the block they saw
    assert again.status == "provisioning" and same_block(again.block, asked.block) and again.block_job_id != first.block_job_id


async def test_a_yes_that_set_nothing_covers_no_block_and_says_its_env_was_not_looked_at(tmp_path):
    w = on_node(_app(), tmp_path)
    one, other = (ToolCall(w.app, Agent(id=f"{root}-agent", root=root)) for root in ("one", "other"))
    await one.ensure_endpoint_up(env={"activate": "export HPCB_TAG=one"}, confirm_spend=True)
    session, rt = w.app.env_spec, w.app.shapes["compute"]
    await other.ensure_endpoint_up()
    # asked about a bigger block, held off by a command that runs, and refused outright
    for inflight, size, status in ((0, {"nodes": 2}, "needs_confirmation"), (1, {"nodes": 3}, "provisioning"),
                                   (0, {"cores": 999}, "provisioning")):
        rt.inflight = inflight
        st = await other.ensure_endpoint_up(**size, env={"activate": "export HPCB_TAG=other"}, confirm_spend=True)
        assert st.status == status and "The env was not looked at: nothing in this call was set." in st.notice, st
        assert w.app.env_spec == session is not None and st.env is not None and st.env.kind == "activate", st.env
        assert st.block is None or st.block.env == st.env
        assert rt.confirmed_by == {one.agent.consent}, size
    rt.inflight = 0
    assert (await other.run_shell("hostname")).phase == "needs_confirmation"
    await other.ensure_endpoint_up(confirm_spend=True)   # …and their own yes to the block that is up does
    assert rt.confirmed_by == {one.agent.consent, other.agent.consent} and len(submitted(w)) == 1


async def test_a_yes_at_one_client_of_a_server_covers_no_block_at_another(tmp_path):
    """…where the calls of neither name an agent: the terms its user saw, and its yes, are one client's. An agent
    nobody names had been the same one at every client, so a block bigger than its user was told of started on their
    yes, and another client's commands ran on it unasked."""
    w = on_node(_app(), tmp_path)
    session = Core(w.app)
    a, b, c = (session.new_client() for _ in range(3))
    asked = await session.call(client=a).ensure_endpoint_up()
    bigger = await session.call(client=b).ensure_endpoint_up(walltime="02:00:00")
    assert (asked.block.walltime, bigger.block.walltime) == ("00:30:00", "02:00:00")
    again = await session.call(client=a).ensure_endpoint_up(confirm_spend=True)
    assert again.status == "needs_confirmation" and "02:00:00 (was 00:30:00)" in again.notice, again
    assert submitted(w) == []
    started = await session.call(client=a).ensure_endpoint_up(confirm_spend=True)      # told of it now
    assert started.status == "provisioning" and len(submitted(w)) == 1, started
    # the block is up for all of them, and each user is asked before a command of theirs runs on it
    for client in (b, session.app.client):
        assert (await session.call(client=client).run_shell("hostname")).phase == "needs_confirmation"
    session.release_client(a)
    assert (await session.call(client=c).ensure_endpoint_up()).status == "needs_confirmation"
    await session.call(client=b).ensure_endpoint_up(confirm_spend=True)
    assert w.app.shapes["compute"].confirmed_by == {a.client_key, b.client_key} and len(submitted(w)) == 1


async def test_a_new_binding_and_a_teardown_forget_the_stated_terms_and_a_stop_keeps_them(monkeypatch):
    app, _res = await _mep_app(monkeypatch)
    one, other = (ToolCall(app, Agent(id=f"{root}-agent", root=root)) for root in ("one", "other"))
    await one.ensure_endpoint_up()
    await one.ensure_endpoint_up(confirm_spend=True)
    await one.stop_endpoint()
    asked = await one.ensure_endpoint_up(walltime="04:00:00", confirm_spend=True)
    assert asked.status == "needs_confirmation" and "a walltime of 04:00:00 (was 02:00:00)" in asked.notice, asked
    res = await other.connect_facility("globus1", route="facility")
    assert app.stated_terms == {other.agent.consent: res.block} and res.block is not None   # the new binding's alone
    await other.teardown_endpoint()
    assert app.stated_terms == {}


async def test_another_conversations_bigger_block_counts_as_stated_once_a_command_was_answered_with_it(tmp_path):
    w = on_node(_app(), tmp_path)
    one, other = (ToolCall(w.app, Agent(id=f"{root}-agent", root=root)) for root in ("one", "other"))
    await one.ensure_endpoint_up()
    await other.ensure_endpoint_up(nodes=4)
    await other.ensure_endpoint_up(confirm_spend=True)
    assert (await one.run_shell("hostname")).block.nodes == 4
    started = await one.ensure_endpoint_up(nodes=3, confirm_spend=True)
    assert started.status == "provisioning" and started.block.nodes == 3, started


def _terms(**kw) -> BlockTerms:
    return BlockTerms(**{"queue": "q", "queue_source": "registry", "account_source": "none_needed", "nodes": 1,
                         "walltime": "01:00:00", **kw})


@pytest.mark.parametrize(("stated", "now", "named", "said"), [
    # what the terms could not say (a facility's own default) counts where the call names it, and only there
    ({"nodes": None, "walltime": None}, {"nodes": 1, "walltime": "02:00:00"}, {"walltime"},
     ["a walltime of 02:00:00 (was not known)"]),
    ({"nodes": None, "walltime": None}, {"nodes": 1, "walltime": "02:00:00"}, set(), []),
    ({}, {"cores_per_node": 16}, {CORES}, ["16 cores per node (was not known)"]),
    ({}, {"cores_per_node": 16}, set(), []),
    # a whole node holds every part of itself, its size known or not
    ({"whole_node": True}, {"whole_node": False, "cores_per_node": 16}, {CORES}, []),
    ({"whole_node": True}, {"whole_node": True, "cores_per_node": 128}, {CORES}, []),
    ({"whole_node": True, "cores_per_node": 128}, {"whole_node": True, "cores_per_node": 192}, set(),
     ["192 cores per node (was 128)"]),
    # …and of its own queue's nodes only: another's may be bigger, or hand out a whole one where a part was stated
    ({"whole_node": True}, {"queue": "big", "whole_node": False, "cores_per_node": 100, "memory_gb": 1500.0}, {CORES, MEM},
     ["100 cores per node (was not known)", "1500 GB per node (was not known)"]),
    ({"whole_node": True, "cores_per_node": 16}, {"queue": "big", "whole_node": False, "cores_per_node": 100}, set(),
     ["100 cores per node (was 16)"]),
    ({"whole_node": False, "cores_per_node": 8}, {"queue": "big", "whole_node": None}, set(),
     ["possibly a whole node (was a part of one)"]),
    ({"whole_node": True}, {"queue": "small", "whole_node": False, "cores_per_node": 8}, set(), []),   # its default slice
    # GPUs: asked for, or the other queue's own
    ({}, {"gpus_per_node": 1}, {GPUS}, ["1 GPU per node (was 0)"]),
    ({}, {"queue": "gpu", "gpus_per_node": 4}, set(), ["4 GPUs per node (was 0)"]),
    ({"gpus_per_node": 4}, {"gpus_per_node": 2}, {GPUS}, []),
    ({}, {"queue": "mixed", "gpus_per_node": 2, "gpus_at_most": True}, set(), ["up to 2 GPUs per node (was 0)"]),
    ({"gpus_per_node": 2, "gpus_at_most": True}, {"gpus_per_node": 2, "gpus_at_most": False}, {GPUS}, []),
    # a charge: compared in one unit; another unit is another queue's price, or the same one's named since
    ({"max_charge": 4.0, "charge_unit": "SU"}, {"queue": "gpu", "max_charge": 1.0, "charge_unit": "GPU-hours"}, set(),
     ["up to 1 GPU-hours (was 4 SU)"]),
    ({"max_charge": 4.0, "charge_unit": "billing units"}, {"max_charge": 4.0, "charge_unit": "SU"}, set(), []),
    ({"max_charge": 4.0, "charge_unit": "SU"}, {"queue": "gpu", "max_charge": None}, set(),
     ["a cost that is not known (was up to 4 SU)"]),
    ({}, {"queue": "gpu", "max_charge": 4.0, "charge_unit": "SU"}, set(), ["up to 4 SU (was not known)"]),
    ({}, {"max_charge": 4.0, "charge_unit": "SU"}, set(), []),   # the same queue's price, read since
    ({"walltime": "1:00:00"}, {}, {"walltime"}, []),   # one length, spelt twice
])
def test_what_makes_a_block_bigger_than_the_stated_one(stated, now, named, said):
    assert beyond(_terms(**{**stated, **now}), _terms(**stated), named) == said
