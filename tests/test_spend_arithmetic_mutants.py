"""The spend arithmetic a planted-bug (mutation) run found unpinned (2026-12, phase 2 of the test review): terms.py,
cost.py and the resources helpers they cost with. Every test here failed on at least one single-point mutant that the
rest of the suite let through — a comparison flipped, a rounding turned down, a guard dropped, a fallback lost — and
passes on the code as it is. Each one pins what the terms or the session's figure SAY: their numbers, their words and
their refusals."""
from __future__ import annotations

import pytest

from hpc_bridge import cost, resources, spend_view, terms
from hpc_bridge.context import AppCtx, LeftBehind, ShapeRuntime
from hpc_bridge.models import PartitionShape, ShellOutcome
from hpc_bridge.profile import Profile
from hpc_bridge.resources import Size
from hpc_bridge.server import _ensure_endpoint_up
from tests.fakes import FakeFacility
from tests.support import node_block
from tests.test_resource_requests import _app as _anvil_app


@pytest.fixture(autouse=True)
def _signed_in(monkeypatch, tmp_path):
    """The block of an SSH route is a node job: its terms are stated to a user who has signed in to the exchange."""
    node_block.quick(monkeypatch, tmp_path)


# ---- the session's figure: the spend clock ----------------------------------------------------------------------------


def _clocked(monkeypatch) -> dict:
    """The spend clock on a clock the test moves by hand."""
    clock = {"t": 1000.0}
    monkeypatch.setattr(cost.time, "monotonic", lambda: clock["t"])
    return clock


def _said(app: AppCtx) -> float | None:
    """The session's figure as an answer carries it."""
    return spend_view.with_session_spend(app, ShellOutcome(phase="complete", block_state="warm")).session_spend


@pytest.mark.parametrize(("config", "profile_nodes", "node_hours"), [
    ({"nodes_per_block": 4}, 1, 4.0),         # the block's own config, never the profile's default
    ({}, 4, 4.0),                             # no node count in the config: the profile's
    ({"nodes_per_block": "four"}, 4, 4.0),    # one that cannot be read: the profile's, not 1
    ({"nodes_per_block": -3}, 1, 1.0),        # never under one node
])
def test_an_hour_of_a_billed_block_counts_every_node_it_holds(monkeypatch, config, profile_nodes, node_hours):
    clock = _clocked(monkeypatch)
    app = AppCtx(facility=FakeFacility(), profile=Profile(nodes_per_block=profile_nodes), charge_factor=None)
    rt = ShapeRuntime(user_endpoint_config={"provider_type": "SlurmProvider", **config})
    app.shapes["compute"] = rt
    cost._settle_billing(rt, app, "warm")
    clock["t"] += 3600
    assert _said(app) == pytest.approx(node_hours)


def test_a_release_estimated_before_the_clock_started_banks_nothing(monkeypatch):
    """A block presumed released (its idle window or walltime ran out) before its current warm interval began banks no
    time for that interval — never a negative one, which would take hours off the next interval's bill."""
    clock = _clocked(monkeypatch)
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=None)
    rt = ShapeRuntime(user_endpoint_config={"provider_type": "SlurmProvider", "nodes_per_block": 1})
    app.shapes["compute"] = rt
    cost._settle_billing(rt, app, "warm")                  # the clock starts at t=1000
    cost._bank_warm_interval(rt, app, until=100.0)         # released, by the estimate, 900 s before that
    assert rt.spend_accrued == 0.0
    cost._settle_billing(rt, app, "warm")                  # it answers again: a full hour follows
    clock["t"] += 3600
    assert _said(app) == pytest.approx(1.0)


def test_a_clock_read_in_the_tick_it_started_reads_the_one_second_floor(monkeypatch):
    """The floor that keeps a billed block from reading 0 is one second of ONE node; a 4-node block whose clock has not
    yet moved holds nothing more of its own."""
    _clocked(monkeypatch)
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=None)
    rt = ShapeRuntime(user_endpoint_config={"provider_type": "SlurmProvider", "nodes_per_block": 4})
    app.shapes["compute"] = rt
    cost._settle_billing(rt, app, "warm")
    assert _said(app) == pytest.approx(1 / 3600, abs=1e-12)


def test_a_block_left_behind_counts_its_own_nodes_to_now(monkeypatch):
    """A block let go of while D9's clock ran on it, its work still out, is counted from its own start over its own
    nodes until that work ends: nothing of its own in the tick it was left, two node-hours an hour later on 2 nodes."""
    clock = _clocked(monkeypatch)
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=None)
    app.billed_block_seen = True
    app.left_behind.append(LeftBehind(since=clock["t"], nodes=2, work=[]))
    assert _said(app) == pytest.approx(1 / 3600, abs=1e-12)      # the one-second floor, no more
    clock["t"] += 3600
    assert _said(app) == pytest.approx(2.0)


def test_the_figure_in_words_keeps_four_decimals_only_below_a_hundredth():
    assert cost.spend_words(0.01, "node-hours") == "≈ 0.01 node-hours"        # a hundredth is two decimals
    assert cost.spend_words(0.5, "node-hours") == "≈ 0.50 node-hours"
    assert cost.spend_words(0.0099, "node-hours") == "≈ 0.0099 node-hours"


# ---- walltime= as the terms say it ------------------------------------------------------------------------------------

@pytest.mark.parametrize(("asked", "said"), [
    ("01:30:00", "01:30:00"),     # minutes count, at 60 s each
    ("0:01:00", "00:01:00"),      # one minute, the least a block may ask
    ("12:34:00", "12:34:00"),
    ("99:59:00", "99:59:00"),     # hours past 24, the last minute of the 99th hour
])
def test_walltime_is_read_in_hours_and_minutes_and_said_back_as_asked(asked, said):
    assert terms.walltime_arg(asked) == said


# ---- the cost: what a block can be charged ----------------------------------------------------------------------------

# a partition whose billing weighs cores, memory and GPUs (Slurm's TRESBillingWeights, summed)
GPU = PartitionShape(name="gpu", kind="per_core", cores=64, memory_gb=256.0, gpus=4, node_gpus=4,
                     billing={"cpu": 1.0, "mem_gb": 0.25, "gpu": 16.0})
# a per-core partition with an enforced per-core memory share (MaxMemPerCPU=1896, the Anvil `shared` shape)
SHARED = PartitionShape(name="shared", kind="per_core", cores=128, memory_gb=251.4, mem_per_core_mb=1896,
                        max_mem_per_core_mb=1896, billing={"cpu": 1.0})


def test_a_size_its_facility_decides_is_costed_as_a_whole_node_memory_and_gpus_included():
    assert resources.charge(Size(nodes=1), GPU, 3600) == (
        192.0, "a whole node's worth, the most it can be: (64 cores + 256 GB × 0.25 + 4 GPUs × 16) × 1 h")


def test_a_whole_node_bills_the_nodes_memory_when_none_was_asked():
    assert resources.charge(Size(nodes=1, whole_node=True, cores=64), GPU, 3600) == (
        192.0, "(64 cores + 256 GB × 0.25 + 4 GPUs × 16) × 1 h")


def test_a_whole_node_bills_the_gpus_it_asks_when_more_than_the_partition_lists():
    assert resources.charge(Size(nodes=1, whole_node=True, cores=64, gpus=8), GPU, 3600) == (
        256.0, "(64 cores + 256 GB × 0.25 + 8 GPUs × 16) × 1 h")


def test_a_cpu_slice_on_a_partition_that_weighs_gpus_names_no_gpu_term():
    cpu_and_gpu = GPU.model_copy(update={"billing": {"cpu": 1.0, "gpu": 16.0}})
    assert resources.charge(Size(nodes=1, whole_node=False, cores=8), cpu_and_gpu, 3600) == (8.0, "8 cores × 1 h")


def test_a_node_weight_bills_on_its_own_and_no_weight_that_applies_is_not_a_cost_of_0():
    per_node = GPU.model_copy(update={"billing": {"gpu": 16.0, "node": 10.0}})
    assert resources.charge(Size(nodes=1, whole_node=False, cores=8), per_node, 3600) == (10.0, "10 per node × 1 h")
    gpus_only = GPU.model_copy(update={"billing": {"gpu": 16.0}})
    assert resources.charge(Size(nodes=1, whole_node=False, cores=8), gpus_only, 3600) is None   # not known, never 0


def test_max_tres_with_one_weight_that_applies_says_no_max():
    one = SHARED.model_copy(update={"max_tres": True})
    assert resources.charge(Size(nodes=1, whole_node=False, cores=8), one, 3600) == (8.0, "8 cores × 1 h")


def _template_cores_slice(shape: PartitionShape, cpus: int) -> Size:
    """A facility endpoint's slice of 16 GB whose cores come from its template's own scheduler_options, not the config —
    so no wire raises them to the memory's share."""
    return resources.effective({"partition": shape.name, resources.WHOLE: False, resources.MEM: 16,
                                "scheduler_options": f"#SBATCH --cpus-per-task={cpus}"}, shape, channel="mep",
                               takes=True)


def test_memory_above_the_template_cores_share_bills_as_cores():
    # 16 GB at 1896 MB a core is 8.64 cores' share: Slurm raises the job to 9 CPUs and bills them
    two = _template_cores_slice(SHARED, 2)
    assert (two.cores, two.memory_gb) == (2, 16.0)
    assert resources.charge(two, SHARED, 3600) == (
        9.0, "9 cores × 1 h (16 GB at 1.85 GB per core counts as 9 cores, which bills when larger than the cores asked)")
    assert resources.charge(_template_cores_slice(SHARED, 12), SHARED, 3600) == (12.0, "12 cores × 1 h")


def test_memory_a_partition_weighs_itself_is_not_billed_again_as_cores():
    weighed = SHARED.model_copy(update={"billing": {"cpu": 1.0, "mem_gb": 0.25}})
    assert resources.charge(_template_cores_slice(weighed, 2), weighed, 3600) == (6.0, "(2 cores + 16 GB × 0.25) × 1 h")


@pytest.mark.parametrize(("memory_gb", "line"), [
    (0.3, "#SBATCH --mem=308M"),         # 307.2 MB asked: never less
    (1 / 1024, "#SBATCH --mem=1M"),      # the least a block may ask, as it is
])
def test_a_fractional_memory_is_asked_for_rounded_up_to_the_megabyte(memory_gb, line):
    from tests.test_resource_templates import _asks, _slurm

    asked = _asks(_slurm(partitions=(SHARED,)), **{resources.CORES: 2, resources.MEM: memory_gb})
    assert [ln for ln in asked if "--mem" in ln] == [line]


# ---- the block's terms --------------------------------------------------------------------------------------------------

async def test_a_longer_walltime_in_the_facilitys_own_options_is_the_terms_walltime():
    """parsl writes the config's --time first and the facility's scheduler_options after it: the facility's line
    stands, so the terms say its walltime, as the facility's default, and the worst case counts it."""
    app = _anvil_app(scheduler_options="#SBATCH --time=04:00:00")
    b = (await _ensure_endpoint_up(app, shape="compute")).block
    assert app.shapes["compute"].user_endpoint_config["walltime"] == "00:30:00"
    # 4 h + the 3 min a facility may bill past it
    assert (b.walltime, b.walltime_source, b.max_node_hours, b.max_charge) == ("04:00:00", "default", 4.05, 32.4)


async def test_the_same_walltime_in_the_facilitys_own_options_keeps_the_one_this_call_named():
    app = _anvil_app(scheduler_options="#SBATCH --time=02:00:00")
    b = (await _ensure_endpoint_up(app, shape="compute", walltime="02:00:00")).block
    assert (b.walltime, b.walltime_source, b.max_node_hours) == ("02:00:00", "this_call", 2.05)


async def test_a_block_with_no_walltime_sent_has_no_worst_case_rather_than_0():
    b = (await _ensure_endpoint_up(_anvil_app(walltime=None), shape="compute")).block
    assert (b.walltime, b.max_node_hours, b.max_charge) == (None, None, None)


async def test_a_local_endpoint_refuses_a_slice_and_sets_nothing():
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    res = await _ensure_endpoint_up(app, shape="compute", cores=4)
    assert res.notice.startswith("this facility runs no scheduler block (a local endpoint): there is no slice of a "
                                 "node to ask for. Nothing in this call was set or started.")
    assert resources.CORES not in app.shapes["compute"].user_endpoint_config
