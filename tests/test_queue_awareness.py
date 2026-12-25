"""Queue awareness (the maintainer's decisions of 2026-12-12): users, and hpc-bridge's own live runner, lose time to long
batch queues — a 15-minute test on a busy GPU partition can wait half an hour while the facility's debug or interactive
queue would start it at once. Discovery first: hpc-bridge gathers the facts, the agent decides; nothing here switches a
queue.

A. The registry names each route's quick-start queue (`defaults.quick_partition`, by the block's partition), each a
   described partition; the terms, connect_facility and list_facilities say it in one line — its limits and its rate
   against the block's queue, never understated — where the block is not on it.
B. hpc-bridge states the scheduler's estimated start: before a Slurm block is submitted (`sbatch --test-only` with
   exactly the block's directives), and while a pilot or a Job is queued (`squeue --start`; PBS's
   `estimated.start_time`). Always an estimate; none is made up; the reads are capped, ride a login shape that is
   already up, and never fail the answer.

The worlds: the REAL registry entries (src/hpc_bridge/catalog/seed), the facilities' published templates
(tests/mep_fixtures/live-2026-12-05), stub scheduler commands under a real shell, and the fake Slurm of batch phase 2a.
Every figure is a value read live on 2026-12-12 (free, read-only)."""
from __future__ import annotations

import asyncio
import calendar
import shutil
import subprocess
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from hpc_bridge import commands, login, queues, scheduler_ops, server, terms
from hpc_bridge.catalog.bundled import BundledCatalog
from hpc_bridge.catalog.entry import CatalogEntry, quick_partition_raw_problems
from hpc_bridge.facility import remote
from hpc_bridge.facility.remote import SlurmFacility
from hpc_bridge.models import PartitionShape, ShellOutcome
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx, _ensure_endpoint_up
from tests.fakes import FakeFacility
from tests.test_facility_cores import DELTA_SCHEMA, DELTA_TEMPLATE, _session
from tests.test_spend_terms import _runners, _ssh_connect

SEEDS = Path(server.__file__).resolve().parent / "catalog" / "seed"
_SH = shutil.which("sh")
DELTA_ACCOUNT = "abcd-delta-gpu"


def _entry(eid: str) -> CatalogEntry:
    return next(e for e in BundledCatalog(SEEDS).entries() if e.id == eid)


def _raw(eid: str) -> dict:
    return next(r for r in BundledCatalog._load_raw(SEEDS) if isinstance(r, dict) and r.get("id") == eid)


# ---- A. the registry names each route's quick-start queue ------------------------------------------------------------

def test_the_seeds_name_their_quick_start_queues_and_describe_each():
    """Expanse, Delta (both routes), DeltaAI and Anvil (both routes) name theirs; every quick-start queue is a row of
    the route's partitions, with what was read of its limits and billing; the PBS facilities and Perlmutter, whose
    defaults are already their debug queues, name none."""
    want = {"expanse": {"shared": "debug", "compute": "debug"},
            "delta": {"gpuA40x4": "gpuA40x4-interactive"},
            "deltaai": {"ghx4": "ghx4-interactive"},
            "anvil": {"shared": "debug", "wholenode": "debug", "wide": "debug", "standard": "debug",
                      "gpu": "gpu-debug"}}
    for e in BundledCatalog(SEEDS).entries():
        assert quick_partition_raw_problems(_raw(e.id)) == [], e.id
        for route in e.routes():
            r = e.route(route)
            assert r.defaults.quick_partition == want.get(e.id), (e.id, route)
            names = {p.name for p in r.defaults.partitions or ()}
            assert set((r.defaults.quick_partition or {}).values()) <= names, (e.id, route)


def test_the_quick_start_queues_carry_the_facts_read_live():
    """Expanse `debug`: 30 min, 2 nodes, billed as `shared` (only `shared` carries the weights: `debug`'s node is not
    described, so hpc-bridge counts its SU as cores × hours). Delta `gpuA40x4-interactive`: 1 h, 4 nodes, twice gpuA40x4's weights under MAX_TRES. DeltaAI
    `ghx4-interactive`: 2 h, 2 nodes, twice ghx4's, summed (the seed's max_tres: false reasoning stands). Anvil
    `gpu-debug`: its 16 GPU nodes, 30 min (its QOS), GRES/gpu=1.0."""
    def shape(eid: str, name: str) -> PartitionShape:
        return next(p for p in _entry(eid).defaults.partitions or () if p.name == name)

    debug = shape("expanse", "debug")
    assert (debug.max_walltime, debug.max_nodes_per_job, debug.billing, debug.kind) == ("00:30:00", 2, None, None)
    # `shared` carries its weights (PR #383's review round 2: a memory there bills); `debug` not yet (its node is not
    # described, so its weights could not price a block)
    assert (shape("expanse", "shared").billing, shape("expanse", "shared").max_tres) == ({"cpu": 3600, "mem_gb": 1800},
                                                                                       True)
    lane, base = shape("delta", "gpuA40x4-interactive"), shape("delta", "gpuA40x4")
    assert (lane.max_walltime, lane.max_nodes_per_job, lane.billing, lane.max_tres) == (
        "01:00:00", 4, {"cpu": 62.5, "mem_gb": 16.0, "gpu": 1000.0}, True)
    # gpuA40x4's own nodes (gpub[001-100]: CPUTot=64, RealMemory=257637 MB, 4 A40s), DefMemPerCPU=1000, no MaxMemPerCPU
    assert (lane.kind, lane.cores, lane.memory_gb, lane.gpus) == (base.kind, base.cores, base.memory_gb, base.gpus)
    assert (lane.mem_per_core_mb, lane.max_mem_per_core_known) == (1000, True)
    ai = shape("deltaai", "ghx4-interactive")
    assert (ai.max_walltime, ai.max_nodes_per_job, ai.max_tres) == ("02:00:00", 2, False)
    assert ai.billing == {"cpu": 27.777776, "mem_gb": 18.12389, "gpu": 2000.0}
    # g[000-015]: CPUTot=128, RealMemory=515400 MB, 4 GPUs; DefMemPerCPU=3750; QOS MaxWall 00:30:00; GRES/gpu=1.0 alone
    gpu_debug = shape("anvil", "gpu-debug")
    assert (gpu_debug.kind, gpu_debug.cores, gpu_debug.memory_gb, gpu_debug.gpus, gpu_debug.mem_per_core_mb) == (
        "per_core", 128, 503.3, 4, 3750)
    assert (gpu_debug.billing, gpu_debug.max_walltime, gpu_debug.max_nodes_per_job) == ({"gpu": 1.0}, "00:30:00", None)


def test_a_block_on_anvils_gpu_debug_is_priced_at_its_gpus_never_less():
    """GRES/gpu=1.0 alone: a slice bills its GPUs × hours, a whole node all four — whatever memory it asks (its
    default memory per GPU is not modelled, and memory carries no weight there)."""
    from hpc_bridge import resources

    lane = next(p for p in _entry("anvil").defaults.partitions or () if p.name == "gpu-debug")

    def cost(uec: dict) -> tuple[float, str] | None:
        return resources.charge(resources.effective(uec, lane, channel="ssh"), lane, 0.5 * 3600)

    assert cost({"partition": "gpu-debug", "cores_per_node": 8, "gpus_per_node": 1}) == (0.5, "1 GPU × 0.5 h")
    big = cost({"partition": "gpu-debug", "cores_per_node": 8, "gpus_per_node": 1, "mem_per_node": 400})
    assert big is not None and big[0] == 0.5, big
    assert cost({"partition": "gpu-debug", "exclusive": True}) == (2.0, "4 GPUs × 0.5 h")


def test_list_facilities_says_each_routes_quick_start_queue_in_one_line():
    lines = {(e.id, s.route): s.quick_start for e in BundledCatalog(SEEDS).entries() for s in e.summary().routes}
    assert lines[("expanse", "personal")] == ("For a short test, partition 'debug' usually starts sooner: ≤30 min, "
                                              "≤2 nodes, its rate not known here.")
    delta = ("For a short test, partition 'gpuA40x4-interactive' usually starts sooner: ≤1 h, ≤4 nodes, at twice the "
             "rate of 'gpuA40x4'.")
    assert lines[("delta", "facility")] == lines[("delta", "personal")] == delta
    assert lines[("deltaai", "personal")] == ("For a short test, partition 'ghx4-interactive' usually starts sooner: "
                                              "≤2 h, ≤2 nodes, at twice the rate of 'ghx4'.")
    assert lines[("anvil", "facility")] == ("For a short test, partition 'debug' usually starts sooner: at the same "
                                            "rate as 'shared'.")
    assert lines[("anvil", "personal")] is None   # its default IS `debug`
    for key in (("polaris", "facility"), ("aurora", "personal"), ("perlmutter", "personal"), ("sophia", "personal")):
        assert lines.get(key) is None, key


def test_the_rate_is_never_understated():
    """The largest ratio of any weight, rounded UP: a block bills at most that many times as much there. Not known
    where either queue's weights are not, where one bills by MAX_TRES and the other not, or where the lane bills a
    TRES the block's queue does not."""
    def rate(lane: dict | None, base: dict | None, *, lane_max: bool = False, base_max: bool = False) -> str:
        return queues._rate(PartitionShape(name="q", billing=lane, max_tres=lane_max),
                            PartitionShape(name="b", billing=base, max_tres=base_max), "b")

    assert rate({"cpu": 1.0}, {"cpu": 1.0}) == "at the same rate as 'b'"
    assert rate({"cpu": 2, "gpu": 1000}, {"cpu": 1, "gpu": 500}) == "at twice the rate of 'b'"
    assert rate({"cpu": 0.5}, {"cpu": 1}) == "at half the rate of 'b'"
    assert rate({"cpu": 3, "gpu": 500}, {"cpu": 1, "gpu": 500}) == "at up to 3× the rate of 'b'"
    assert rate({"cpu": 1.0, "gpu": 250}, {"cpu": 1.0, "gpu": 500}) == "at no more than the rate of 'b'"
    assert rate({"cpu": 1.234567}, {"cpu": 1}) == "at 1.24× the rate of 'b'"            # rounded up
    assert rate({"cpu": 27.777776, "mem_gb": 18.12389}, {"cpu": 13.888888, "mem_gb": 9.06195}) == (
        "at twice the rate of 'b'")                                                       # Slurm's six figures
    unknown = "its rate not known here"
    assert rate(None, {"cpu": 1}) == rate({"cpu": 1}, None) == rate(None, None) == unknown
    assert rate({"cpu": 1, "gpu": 1}, {"cpu": 1}) == unknown                              # a TRES the base does not bill
    assert rate({"cpu": 1}, {"cpu": 1}, lane_max=True) == unknown                         # billed otherwise
    assert queues._rate(PartitionShape(name="q", billing={"cpu": 1}), None, "b") == unknown


def test_max_walltime_reads_the_schedulers_form_and_nothing_else():
    assert PartitionShape(name="q", max_walltime="1:00:00").max_walltime == "01:00:00"
    assert PartitionShape(name="q", max_walltime="48:00:00").max_walltime == "48:00:00"
    for bad in ("00:00:00", "1-00:00:00", "60", "infinite", 30, None, "01:60:00"):
        assert PartitionShape(name="q", max_walltime=bad).max_walltime is None, bad
    assert queues._limits(PartitionShape(name="q", max_walltime="01:30:00", max_nodes_per_job=1)) == ["≤1 h 30 min",
                                                                                                         "≤1 node"]


def test_the_ingest_refuses_a_quick_start_queue_it_cannot_describe():
    row = _raw("expanse")
    for quick, why in (({"shared": "gpu-debug"}, "'gpu-debug', which is not a row of its partitions"),
                       ({"gpu": "debug"}, "'gpu', which is not a row of its partitions"),
                       ({"debug": "debug"}, "names itself"),
                       (["debug"], "must be a mapping"),
                       ({"shared": "a b"}, "is not two partition names")):
        bad = {**row, "defaults": {**row["defaults"], "quick_partition": quick}}
        assert any(why in p for p in quick_partition_raw_problems(bad)), (quick, quick_partition_raw_problems(bad))
    # read leniently: a pair that is not two partition names is dropped, never the entry
    lenient = CatalogEntry.model_validate({**{k: v for k, v in row.items() if k != "aliases"},
                                           "defaults": {**row["defaults"], "quick_partition": {"shared": "a b"}}})
    assert lenient.defaults.quick_partition is None
    # a personal route checks against the partitions it inherits
    delta = _raw("delta")
    bad = {**delta, "personal": {**delta["personal"], "defaults": {**delta["personal"]["defaults"],
                                                                   "quick_partition": {"gpuA40x4": "nope"}}}}
    assert quick_partition_raw_problems(bad) == [
        "personal.defaults.quick_partition names 'nope', which is not a row of its partitions"]


def test_a_personal_route_that_replaces_its_partitions_is_checked_with_the_mapping_it_inherits():
    """Review item 3: a personal route that replaces `partitions` but inherits `quick_partition` passed the ingest,
    and read a lane its own partitions do not describe. It is refused at ingest, and read leniently the pair is
    dropped (never the route)."""
    delta = _raw("delta")
    own = {**delta["personal"]["defaults"], "partitions": [{"name": "cpu", "kind": "per_core", "cores": 128}]}
    bad = {**delta, "personal": {**delta["personal"], "defaults": own}}
    label = "personal.defaults.quick_partition (inherited from defaults)"
    assert quick_partition_raw_problems(bad) == [
        f"{label} names 'gpuA40x4', which is not a row of its partitions",
        f"{label} names 'gpuA40x4-interactive', which is not a row of its partitions"]
    entry = CatalogEntry.model_validate({k: v for k, v in bad.items() if k != "aliases"})
    personal = entry.route("personal")
    assert [p.name for p in personal.defaults.partitions or ()] == ["cpu"]
    assert personal.defaults.quick_partition is None and entry.route("facility").defaults.quick_partition == {
        "gpuA40x4": "gpuA40x4-interactive"}
    # one that keeps a lane its own partitions describe passes
    keeps = {**own, "partitions": own["partitions"] + [{"name": "gpuA40x4"}, {"name": "gpuA40x4-interactive"}]}
    assert quick_partition_raw_problems({**delta, "personal": {**delta["personal"], "defaults": keeps}}) == []


async def test_the_terms_say_the_quick_start_queue_on_a_facility_endpoint(monkeypatch):
    """Delta's facility route: its published template takes a partition, so the spend question names the interactive
    lane beside gpuA40x4 — and not once the block is on it."""
    app = await _session(monkeypatch, template=DELTA_TEMPLATE, schema=DELTA_SCHEMA, eid="delta", version="4.19.0")
    res = await _ensure_endpoint_up(app, shape="compute", account=DELTA_ACCOUNT)
    assert res.status == "needs_confirmation" and res.block.quick_partition == "gpuA40x4-interactive", res.block
    assert ("For a short test, partition 'gpuA40x4-interactive' usually starts sooner: ≤1 h, ≤4 nodes, at twice the "
            "rate of 'gpuA40x4'.") in res.notice, res.notice
    assert "Slurm estimates" not in res.notice   # no login shell on a facility endpoint: never an estimate there
    on = await _ensure_endpoint_up(app, shape="compute", account=DELTA_ACCOUNT, partition="gpuA40x4-interactive")
    assert on.block.quick_partition is None and "For a short test" not in on.notice, on.notice
    # the block on the lane is priced: a slice of 1 core and its GPU bills its GPU at the lane's weight (MAX_TRES), 250
    # billing units an hour's quarter, quoted in Delta's allocation unit (2026-12-13) — over its 15 min walltime and the
    # 3 min a facility may bill past it: 0.3 GPU-hours
    assert (on.block.max_charge, on.block.charge_unit) == (0.3, "GPU-hours"), on.block
    assert "1 GPU × 1000" in (on.block.charge_basis or ""), on.block


async def test_no_quick_start_queue_where_the_facility_takes_no_partition(monkeypatch):
    """A facility endpoint whose template has no partition setting would drop the lane on the way: the terms never point
    at it."""
    app = await _session(monkeypatch, template=DELTA_TEMPLATE, schema=DELTA_SCHEMA, eid="delta", version="4.19.0")
    real = terms.wire_keys
    monkeypatch.setattr(terms, "wire_keys", lambda app, uec: real(app, uec) - {"partition"})
    assert terms.quick_partition(app, "gpuA40x4") is None
    res = await _ensure_endpoint_up(app, shape="compute", account=DELTA_ACCOUNT)
    assert res.block.queue is None and res.block.quick_partition is None and "For a short test" not in res.notice


async def test_connect_facility_states_the_quick_start_queue_with_the_next_blocks_terms(monkeypatch):
    """Expanse, connected over SSH: the next block's terms (on `shared`) name `debug`, with its limits; its rate is not
    known (no weights curated for either), so nothing claims it is the same."""
    monkeypatch.setattr("tests.test_spend_terms._SshLike", _Real)   # the real facility's partitions and quick queues
    _app, res = await _ssh_connect(monkeypatch, _entry("expanse"))
    assert res.block is not None and res.block.quick_partition == "debug", res
    assert ("For a short test, partition 'debug' usually starts sooner: ≤30 min, ≤2 nodes, its rate not known "
            "here.") in res.notice, res.notice


# ---- B. the estimated start: the commands, under a real shell --------------------------------------------------------

def _own(sched: str = "slurm", **profile) -> AppCtx:
    """A route whose blocks are jobs of hpc-bridge's own, with a constraint among the facility's own directives."""
    prof = remote.MachineProfile(name="t", endpoint_name="hpc-bridge-t", env_setup="true", interface="ib0",
                                 partition="gpuA40x4", account=DELTA_ACCOUNT, worker_init="true", scheduler=sched,
                                 **{"scheduler_options": "#SBATCH --constraint=a40", **profile})
    return AppCtx(facility=SlurmFacility(prof, cli=None), profile=Profile())


BLOCK = {"compute": True, "partition": "gpuA40x4", "account": DELTA_ACCOUNT, "walltime": "00:30:00",
         "nodes_per_block": 1, "exclusive": False, "cores_per_node": 8, "mem_per_node": 16, "gpus_per_node": 1}


def test_the_test_submission_asks_for_what_the_blocks_own_job_would():
    """The directives of the job hpc-bridge submits (`sched_jobs.job_header`): the facility's own first, then the
    block's size, walltime, queue and account. Output to /dev/null; `true` for a body; no `--deadline`, which is said
    only as the job is written."""
    assert queues.test_only_script(_own(), BLOCK) == [
        "#!/bin/bash", "#SBATCH --constraint=a40", "#SBATCH --job-name=hpcb-start-estimate", "#SBATCH --nodes=1",
        "#SBATCH --time=00:30:00", "#SBATCH --no-requeue", "#SBATCH --partition=gpuA40x4",
        f"#SBATCH --account={DELTA_ACCOUNT}", "#SBATCH --ntasks-per-node=1", "#SBATCH --cpus-per-task=8",
        "#SBATCH --mem=16G", "#SBATCH --gres=gpu:1", "#SBATCH --output=/dev/null", "#SBATCH --error=/dev/null", "true"]
    bare = _own(scheduler_options="")
    whole = queues.test_only_script(bare, {"walltime": "01:00:59", "nodes_per_block": 2, "partition": "", "account": ""})
    assert whole == ["#!/bin/bash", "#SBATCH --job-name=hpcb-start-estimate", "#SBATCH --nodes=2",
                     "#SBATCH --time=01:00:59", "#SBATCH --no-requeue", "#SBATCH --exclusive",
                     "#SBATCH --output=/dev/null", "#SBATCH --error=/dev/null", "true"]   # the default: whole nodes
    assert queues.test_only_script(bare, {"walltime": "00:00:30"}) is None   # under a minute: --time=0 is no limit
    assert queues.test_only_script(bare, {"walltime": None}) is None


def test_the_test_submission_weighs_the_walltime_the_facilitys_own_directives_set():
    # `block_wall_s`, the terms' figure: the longer of the block's walltime and the one in scheduler_options
    opts = "#SBATCH --time=02:00:00"
    lines = queues.test_only_script(_own(scheduler_options=opts), {**BLOCK, "scheduler_options": opts})
    assert [ln for ln in lines if "--time" in ln] == [opts, opts]   # the facility's own line, and the block's as long


def _stub(bin_dir: Path, name: str, body: str) -> None:
    bin_dir.mkdir(parents=True, exist_ok=True)
    p = bin_dir / name
    p.write_text("#!/bin/sh\n" + body)
    p.chmod(0o755)


def _run(cmd: str, bin_dir: Path) -> str:
    env = {"PATH": f"{bin_dir}:/usr/bin:/bin", "STUB": str(bin_dir)}
    return subprocess.run([_SH, "-c", cmd], capture_output=True, text=True, env=env, timeout=30).stdout


@pytest.mark.skipif(_SH is None, reason="needs sh")
def test_sbatch_test_only_gets_the_script_on_stdin_and_its_answer_is_read(tmp_path):
    bin_dir = tmp_path / "bin"
    _stub(bin_dir, "sbatch", 'cat > "$STUB/stdin"; echo "$*" > "$STUB/args"; echo "$SLURM_TIME_FORMAT" > "$STUB/fmt"\n'
                             'echo "sbatch: Job 4242 to start at $(( $(date +%s) + 720 )) using 8 processors on nodes '
                             'n001 in partition gpuA40x4" >&2\n')
    lines = queues.test_only_script(_own(), BLOCK)
    out = _run(queues.test_only_cmd(lines), bin_dir)
    assert (bin_dir / "stdin").read_text().splitlines() == lines
    assert (bin_dir / "args").read_text().strip() == "--test-only" and (bin_dir / "fmt").read_text().strip() == "%s"
    est = queues.read_estimate(out)
    assert est is not None and 715 <= est.start - est.now <= 725, out
    assert queues.when_words(est).endswith(" facility time (in ~12 min)"), queues.when_words(est)


@pytest.mark.skipif(_SH is None, reason="needs sh")
def test_a_refused_or_silent_test_submission_gives_no_estimate(tmp_path):
    bin_dir, cmd = tmp_path / "bin", queues.test_only_cmd(queues.test_only_script(_own(), BLOCK))
    _stub(bin_dir, "sbatch", 'cat >/dev/null; echo "sbatch: error: Batch job submission failed: Invalid account" >&2;'
                             " exit 1\n")
    assert queues.read_estimate(_run(cmd, bin_dir)) is None
    _stub(bin_dir, "sbatch", "cat >/dev/null\n")
    assert queues.read_estimate(_run(cmd, bin_dir)) is None


@pytest.mark.skipif(_SH is None, reason="needs sh")
def test_the_queued_reads_ask_the_scheduler_for_its_plan(tmp_path):
    bin_dir = tmp_path / "bin"
    _stub(bin_dir, "squeue", 'echo "$*" > "$STUB/args"; echo "$SLURM_TIME_FORMAT" > "$STUB/fmt"; '
                             'echo $(( $(date +%s) + 3000 ))\n')
    est = queues.read_estimate(_run(queues.queued_cmd("slurm", "123"), bin_dir), queued=True)
    assert (bin_dir / "args").read_text().strip() == "--start -h -o %S -j 123"
    assert (bin_dir / "fmt").read_text().strip() == "%s" and est is not None and 2995 <= est.start - est.now <= 3005
    _stub(bin_dir, "squeue", 'echo "N/A"\n')
    assert queues.read_estimate(_run(queues.queued_cmd("slurm", "123"), bin_dir), queued=True) is None
    _stub(bin_dir, "qstat", 'echo "$*" > "$STUB/args"; printf "Job Id: 77.pbs01\\n    job_state = Q\\n'
                            '    estimated.start_time = Sat Dec 12 14:05:00 2026\\n"\n')
    out = _run(queues.queued_cmd("pbs", "77.pbs01"), bin_dir)
    assert (bin_dir / "args").read_text().strip() == "-f 77.pbs01"
    assert "HPCB_START Sat Dec 12 14:05:00 2026" in out, out
    for bad in ("12;rm", "12[]", "1_[0-3]", "", "$(x)"):
        assert queues.queued_cmd("slurm", bad) is None and queues.queued_cmd("pbs", bad) is None, bad


# ---- B. the estimated start: what is said ----------------------------------------------------------------------------

NOW = calendar.timegm((2026, 12, 12, 19, 53, 0, 0, 0, 0))   # 13:53 at UTC-06:00


def _out(start: str, *, offset: str = "-0600") -> str:
    return f"HPCB_NOW {NOW} {offset}\nHPCB_START {start}\n"


def test_an_estimate_is_read_from_every_form_a_scheduler_prints_and_never_made_up():
    at = NOW + 12 * 60
    assert queues.read_estimate(_out(str(at))) == queues.Estimate(at, NOW, -6 * 3600)
    assert queues.read_estimate(_out("2026-12-12T14:05:00")).start == at        # Slurm's ISO, facility local time
    assert queues.read_estimate(_out("Sat Dec 12 14:05:00 2026")).start == at   # PBS's, facility local time
    for none in ("N/A", "Unknown", "", "soon", "2026-13-40T99:00:00", "Sat Foo 12 14:05:00 2026"):
        assert queues.read_estimate(_out(none)) is None, none
    assert queues.read_estimate(_out("2026-12-12T14:05:00", offset="")) is None   # local time, no offset to place it
    assert queues.read_estimate(_out(str(at), offset="")).offset_s is None        # epoch needs none
    assert queues.read_estimate(_out(str(NOW + 400 * 86400))) is None             # Slurm's "no plan"
    assert queues.read_estimate("HPCB_START 1\n") is None                          # no clock read
    past = str(NOW - 600)
    assert queues.read_estimate(_out(past)).start == NOW                         # before a submit: at once
    assert queues.read_estimate(_out(past), queued=True) is None                 # a queued job's stale plan


def test_when_is_said_in_the_users_terms():
    def said(delta_s: int, offset: int | None = -6 * 3600) -> str:
        return queues.when_words(queues.Estimate(NOW + delta_s, NOW, offset))

    assert said(0) == "at once (~13:53 facility time)"
    assert said(12 * 60) == "~14:05 facility time (in ~12 min)"
    assert said(3 * 3600) == "~16:53 facility time (in ~3 h)"
    assert said(30 * 3600) == "~Dec 13 19:53 facility time (in ~30 h)"
    assert said(3 * 86400) == "~Dec 15 13:53 facility time (in ~3 days)"
    assert said(12 * 60, None) == "in ~12 min"
    # rounded half up (review item 5: round() said 2.5 h as ~2 h)
    assert said(150 * 60, None) == "in ~3 h" and said(int(2.5 * 86400), None) == "in ~3 days"
    assert said(90, None) == "in ~2 min" and said(89, None) == "at once"


async def test_a_slurm_arrays_estimate_is_its_first_pending_tasks_and_pbs_arrays_get_none():
    """Review item 4: Jobs mode records an array's base id, and `squeue --start -j <base>` lists its pending tasks
    earliest first — the plan read is its first pending task's, and is said so. PBS arrays are not read."""
    sent: list[str] = []

    async def run(cmd: str) -> ShellOutcome:
        sent.append(cmd)
        return ShellOutcome(phase="complete", block_state="warm", exit_code=0,
                            stdout=f"HPCB_NOW {NOW} -0600\nHPCB_START {NOW + 20 * 60}\n")

    login = SimpleNamespace(runner=object(), block=SimpleNamespace(warm_confirmed_at=1.0))
    fac = FakeFacility()
    fac.profile = SimpleNamespace(scheduler="slurm")
    app = SimpleNamespace(facility=fac, state=SimpleNamespace(endpoint_id="e"), shapes={"login": login})
    said = await queues.while_queued(app, "1001", run, array=True)
    assert said.startswith("The scheduler estimates its first pending task will start ~14:13 facility time "
                           "(in ~20 min)"), said
    assert sent == [queues.queued_cmd("slurm", "1001")]
    fac.profile = SimpleNamespace(scheduler="pbs")
    assert await queues.while_queued(app, "1001.pbs01", run, array=True) == "" and len(sent) == 1


class _Real(FakeFacility):
    """An SSH facility as the server sees one: it comes up warm (a fake), with a REAL SlurmFacility built from a
    registry route — its config, its size mapping (block_size), its partitions and quick-start queues."""

    def __init__(self, real: SlurmFacility) -> None:
        super().__init__()
        self.workers = 1
        self._real = real
        self.profile = real.profile
        self.account_required = real.account_required
        self.partitions = real.partitions
        self.quick_partition = real.quick_partition
        self.scheduler = real.profile.scheduler

    def config_template(self, profile):
        return self._real.config_template(profile)

    def block_size(self, uec):
        return self._real.block_size(uec)


async def _delta_personal(monkeypatch, answer: str | None = None, *, delay: float = 0.0) -> tuple[AppCtx, list[str]]:
    """Delta's personal route bound, its login shape up and the exchange's consent given; every login command recorded,
    `sbatch --test-only` answered with `answer` (after `delay` s)."""
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: ("xchg-value-for-tests", time.time() + 86400))
    prof = remote.profile_from_catalog_entry(_entry("delta").route("personal"), user="u", account="")
    app = AppCtx(facility=_Real(SlurmFacility(prof, cli=None)), profile=Profile())
    _runners(app)
    up = await _ensure_endpoint_up(app, shape="login")
    assert up.status == "up", up
    sent: list[str] = []

    async def run_shell(app_, cmd, session_id="default", shape="compute", **_kw):
        sent.append(cmd)
        if "sbatch --test-only" in cmd:
            await asyncio.sleep(delay)
            if answer is None:
                raise RuntimeError("the login worker went away")
            return ShellOutcome(phase="complete", block_state="warm", exit_code=0, stdout=answer)
        return ShellOutcome(phase="complete", block_state="warm", exit_code=0, stdout="")

    monkeypatch.setattr("hpc_bridge.commands._run_shell", run_shell)
    return app, sent


async def test_the_spend_question_carries_slurms_estimate_for_exactly_this_block(monkeypatch):
    soon = int(time.time()) + 12 * 60
    app, sent = await _delta_personal(monkeypatch, f"HPCB_NOW {int(time.time())} +0000\nHPCB_START {soon}\n")
    res = await _ensure_endpoint_up(app, shape="compute", account=DELTA_ACCOUNT)
    assert res.status == "needs_confirmation", res
    tests = [c for c in sent if "sbatch --test-only" in c]
    assert tests == [queues.test_only_cmd(
        queues.test_only_script(app, app.shapes["compute"].user_endpoint_config))]
    for line in ("#SBATCH --partition=gpuA40x4", f"#SBATCH --account={DELTA_ACCOUNT}", "#SBATCH --gres=gpu:1"):
        assert line in tests[0], tests[0]
    assert ("Slurm estimates a block on these terms would start ~" in res.notice
            and " facility time (in ~12 min) — its answer to sbatch --test-only, which submits nothing: an estimate, "
                "never a promise." in res.notice), res.notice
    assert "For a short test, partition 'gpuA40x4-interactive' usually starts sooner" in res.notice
    assert app.shapes["compute"].spend_confirmed is False and not app.shapes["compute"].block.since


async def test_no_estimate_is_said_when_the_scheduler_gives_none_or_the_read_fails(monkeypatch):
    for answer in (f"HPCB_NOW {int(time.time())} +0000\nHPCB_START N/A\n", None):
        app, sent = await _delta_personal(monkeypatch, answer)
        res = await _ensure_endpoint_up(app, shape="compute", account=DELTA_ACCOUNT)
        assert res.status == "needs_confirmation" and "estimate" not in res.notice, res.notice
        assert any("sbatch --test-only" in c for c in sent)


async def test_a_hung_read_never_holds_the_spend_question(monkeypatch):
    monkeypatch.setattr(queues, "ESTIMATE_TIMEOUT_S", 0.2)
    app, _sent = await _delta_personal(monkeypatch, "HPCB_NOW 1 +0000\nHPCB_START 2\n", delay=30.0)
    t0 = time.monotonic()
    res = await _ensure_endpoint_up(app, shape="compute", account=DELTA_ACCOUNT)
    assert res.status == "needs_confirmation" and time.monotonic() - t0 < 10 and "Slurm estimates" not in res.notice


async def test_never_read_without_a_login_shell_that_is_already_up(monkeypatch):
    """A cold login shape is never warmed (or bootstrapped) for an estimate."""
    app, sent = await _delta_personal(monkeypatch, "HPCB_NOW 1 +0000\nHPCB_START 2\n")
    app.shapes["login"].block.warm_confirmed_at = None
    res = await _ensure_endpoint_up(app, shape="compute", account=DELTA_ACCOUNT)
    assert res.status == "needs_confirmation" and not [c for c in sent if "sbatch" in c]
    fake = SimpleNamespace(facility=FakeFacility(), state=SimpleNamespace(endpoint_id="e"), shapes={})
    fake.facility.supported_shapes = ("compute",)
    assert not queues._reachable(fake)


async def _delta_up() -> AppCtx:
    """Delta's personal route bound, its login shape up — the REAL `_run_shell` and its locked step, fake runners
    (each records the commands it is sent)."""
    prof = remote.profile_from_catalog_entry(_entry("delta").route("personal"), user="u", account="")
    app = AppCtx(facility=_Real(SlurmFacility(prof, cli=None)), profile=Profile())
    _runners(app)
    assert (await _ensure_endpoint_up(app, shape="login")).status == "up"
    return app


def _uec(app: AppCtx) -> dict:
    from hpc_bridge import warmth

    return {**warmth._seed_uec(app, "compute"), "account": DELTA_ACCOUNT}


@pytest.mark.parametrize("change", ["teardown", "rebind"])
async def test_a_teardown_or_rebind_during_the_read_never_brings_an_endpoint_up(monkeypatch, change):
    """Review of 850d201, item 1: `_reachable` is a look with no lock, and the read's first await (the submission
    reading) came before its locked step, where the runner used to provision: a teardown there made the estimate
    bootstrap the endpoint again over SSH, and a re-bind sent facility A's test submission to facility B's login node.
    The read is now an internal read that never provisions, bound to the endpoint it was made for and checked in the
    dispatch's own locked step: nothing goes out, nothing is brought up, and no estimate is said."""
    from hpc_bridge import warmth

    app = await _delta_up()
    calls: list[str] = []
    real = app.facility.provision

    async def provision(profile):
        calls.append("provision")
        return await real(profile)

    async def bootstrap(profile):
        calls.append("bootstrap (SSH)")
        return await real(profile)

    app.facility.provision, app.facility.bootstrap = provision, bootstrap
    login_runner = app.shapes["login"].runner
    before = len(login_runner.commands)
    real_detect = commands._detect_submission

    async def detect(command, shape):
        if "sbatch --test-only" in command:   # a teardown, or a connect to another facility, lands here
            async with app.lock:
                warmth._drop_all_shapes(app, bank=True)
                if change == "rebind":
                    app.state.endpoint_id = "another-facilitys-endpoint"
        return await real_detect(command, shape)

    monkeypatch.setattr("hpc_bridge.commands._detect_submission", detect)
    assert queues._reachable(app)
    said = await queues.before_submit(app, _uec(app), server._login_reader(app))
    assert said == "" and calls == [], (said, calls)
    assert len(login_runner.commands) == before and "login" not in app.shapes
    assert app.state.endpoint_id == (None if change == "teardown" else "another-facilitys-endpoint")


async def test_the_read_goes_out_on_the_warm_login_shape_it_was_bound_to(monkeypatch):
    """The same real path, nothing changing under it: the command is sent on the login shape's own runner, once, and
    nothing is provisioned (the fake runner answers no estimate, so none is said)."""
    app = await _delta_up()
    runner = app.shapes["login"].runner
    before = len(runner.commands)
    assert await queues.before_submit(app, _uec(app), server._login_reader(app)) == ""
    assert len(runner.commands) == before + 1   # the one read, wrapped in the internal session's shell
    # bound to another endpoint than the one bound now (a re-bind after it was made): nothing is sent
    assert await queues.before_submit(app, _uec(app), server._login_reader(app, "an-earlier-endpoint")) == ""
    assert len(runner.commands) == before + 1


@pytest.mark.parametrize("busy", ["inflight", "task"])
async def test_a_busy_login_worker_is_never_queued_behind(monkeypatch, busy):
    """Review item 2: with an agent's command on the login shape's one worker, the read had waited the whole 15 s and
    then queued behind it. It is now skipped at once, as run_shell's cold-answer probe is (`login.inflight` or a live
    task on the login shape), and nothing is sent."""
    app = await _delta_up()
    rt = app.shapes["login"]
    before = len(rt.runner.commands)
    if busy == "inflight":
        rt.inflight += 1
    else:
        monkeypatch.setattr("hpc_bridge.commands._live_task_handles", lambda app_, shape: [("login-9", object())])
    t0 = time.monotonic()
    assert await queues.before_submit(app, _uec(app), server._login_reader(app)) == ""
    assert time.monotonic() - t0 < 5 and len(rt.runner.commands) == before
    out = await server._login_reader(app)("true")
    assert out.phase == "failed" and out.notice == "not read: the login worker is busy", out


def _probe(state: str, job: str = "4242") -> scheduler_ops.PilotProbe:
    return scheduler_ops.PilotProbe("queued", "", frozenset({job}), (), live=((job, state, "Priority", "PENDING"),),
                                    subject=job)


def test_only_a_pilot_still_waiting_to_start_is_asked_about():
    assert server._queued_pilot(_probe("P")) == "4242"
    assert server._queued_pilot(_probe("Q")) == server._queued_pilot(_probe("W")) == "4242"
    for state in ("H", "N", "R"):
        assert server._queued_pilot(_probe(state)) is None, state
    assert server._queued_pilot(None) is None
    assert server._queued_pilot(scheduler_ops.PilotProbe("unknown", "", frozenset(), ())) is None


async def test_the_provisioning_answer_says_when_the_queued_pilot_is_planned_to_start(monkeypatch):
    app, sent = await _delta_personal(monkeypatch)
    rt = server._shape_runtime(app, "compute")
    rt.spend_confirmed = True

    async def probe(app_, shape, rt_, eid, elapsed):
        return "pilot 4242 is queued (Priority).", _probe("P")

    monkeypatch.setattr("hpc_bridge.bring_up._probe_cold_block", probe)
    planned = int(time.time()) + 45 * 60

    async def run_shell(app_, cmd, session_id="default", shape="compute", **_kw):
        sent.append(cmd)
        return ShellOutcome(phase="complete", block_state="warm", exit_code=0,
                            stdout=f"HPCB_NOW {int(time.time())} +0100\nHPCB_START {planned}\n")

    monkeypatch.setattr("hpc_bridge.commands._run_shell", run_shell)
    st = server.EndpointStatus(status="provisioning", block_state="provisioning", endpoint_id=app.state.endpoint_id,
                               notice="allocating nodes on 'gpuA40x4'…")
    applied = server._Applied(named=set(), partition="gpuA40x4", account=DELTA_ACCOUNT, receipt="",
                              switched_from=None, was_confirmed=True, ignored_partition=None, ignored_size=[])
    out = await server._finish_answer(app, "compute", rt, applied, server._Pending(st, 120.0, True))
    assert sent == [queues.queued_cmd("slurm", "4242")], sent
    assert "The scheduler estimates pilot 4242 will start ~" in out.notice, out.notice
    assert (" facility time (in ~45 min) — its backfill plan (squeue --start), an estimate that moves with the queue, "
            "never a promise.") in out.notice, out.notice
    assert out.block_job_id == "4242"


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
async def test_a_queued_jobs_status_says_when_the_scheduler_plans_to_start_it(tmp_path):
    """Jobs mode (the fake Slurm of batch phase 2a, under real bash): a PENDING job's status carries squeue's planned
    start (the fake prints it as Slurm does, in local time, ignoring SLURM_TIME_FORMAT); with none, nothing is said."""
    from tests.fake_sched import FakeSched
    from tests.test_batch_phase2a import _app as _world_app
    from tests.test_batch_phase2a import _confirmed

    sched = FakeSched(tmp_path / "sched", user="u")
    world = SimpleNamespace(sched=sched, app=_world_app(tmp_path, sched))
    out = await _confirmed(world.app, command="sleep 60")
    job, native = out.job.job_id, out.job.native_id
    st = await server._status(world.app, job)
    assert st.job.state == "PENDING" and "estimate" not in (st.notice or ""), st.notice
    world.sched.set(native, expected_start=time.time() + 20 * 60)
    st = await server._status(world.app, job)
    assert "The scheduler estimates it will start ~" in st.notice and "(in ~20 min)" in st.notice, st.notice
    # an array (its own world: its own envelope): its base id is recorded, and the plan read is its first pending task's
    # (review item 4)
    (tmp_path / "array").mkdir()
    sched = FakeSched(tmp_path / "sched-array", user="u")
    world = SimpleNamespace(sched=sched, app=_world_app(tmp_path / "array", sched))
    arr = await _confirmed(world.app, command="sleep {index}", array="0-3")
    world.sched.set(arr.job.native_id, expected_start=time.time() + 40 * 60)
    st = await server._status(world.app, arr.job.job_id)
    assert st.job.state == "PENDING" and "The scheduler estimates its first pending task will start ~" in st.notice
    assert "(in ~40 min)" in st.notice, st.notice


def test_every_estimate_read_is_free_read_only_and_capped():
    """The commands hold no submit, no cancel, no change: `sbatch --test-only` (a query), squeue, qstat, date — each
    scheduler command under `timeout` where the login node has it."""
    for cmd in (queues.test_only_cmd(queues.test_only_script(_own(), BLOCK)), queues.queued_cmd("slurm", "1"),
                queues.queued_cmd("pbs", "1.s")):
        assert cmd is not None and 'T="timeout 10"' in cmd and "$T " in cmd
        for verb in ("scancel", "qdel", "qsub", "scontrol", "qalter", "rm "):
            assert verb not in cmd, (verb, cmd)
        try:
            sub = scheduler_ops._submission(cmd, inside_job=False)
        except scheduler_ops.Unanalysable:   # read as no submit, as the server reads it
            sub = None
        assert sub is None, (cmd, sub)
    assert queues.ESTIMATE_TIMEOUT_S <= 15
