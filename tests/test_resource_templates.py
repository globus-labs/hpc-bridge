"""Resource requests in a block of hpc-bridge's own (a job it submits itself: counterpart_driver, sched_jobs): what the
job's directives ask of Slurm and PBS for a slice, whole nodes and N nodes, sized by SlurmFacility.block_size from the
facility's own defaults."""
import dataclasses

from hpc_bridge import counterpart_driver, sched_jobs
from hpc_bridge.context import AppCtx
from hpc_bridge.facility import remote
from hpc_bridge.facility.remote import SlurmFacility
from hpc_bridge.models import PartitionShape
from hpc_bridge.profile import Profile
from hpc_bridge.shapes import shape_config

SHARED = PartitionShape(name="shared", kind="per_core", cores=128, memory_gb=251.4, mem_per_core_mb=1896)
WORKQ = PartitionShape(name="workq", kind="per_core", cores=64, memory_gb=256.0, gpus=4, place="free:shared")


def _slurm(**kw) -> SlurmFacility:
    prof = remote.MachineProfile(name="t", endpoint_name="hpc-bridge-t", env_setup="true", interface="ib0",
                                 partition="shared", account="abc123456", worker_init="true", partitions=(SHARED,))
    return SlurmFacility(dataclasses.replace(prof, **kw), cli=None)


def _pbs(**kw) -> SlurmFacility:
    return _slurm(**{"scheduler": "pbs", "partition": "workq", "partitions": (WORKQ,), "cpus_per_node": 64,
                     "scheduler_options": "#PBS -l filesystems=home:eagle", **kw})


def _asks(f: SlurmFacility, **request) -> list[str]:
    """The directives of the job a compute block of this request is."""
    app = AppCtx(facility=f, profile=Profile(mode="batch"))
    _tmpl, defaults = f.config_template(app.profile)
    uec = {**defaults, **shape_config("compute"), **request}
    spec = counterpart_driver._spec(app, uec, {"walltime_s": 1800, "worst_case": 1.0})
    return sched_jobs.job_header(app, job_id="b1", spec=spec)[1:]


def _says(lines: list[str], *flags: str) -> set[str]:
    return {ln.split(" ", 1)[1] for ln in lines if any(ln.split(" ", 1)[1].startswith(f) for f in flags)}


SIZE = ("--nodes", "--ntasks", "--cpus", "--mem", "--exclusive", "--gres", "--gpus")


def test_a_slurm_slice_asks_for_its_cores_and_memory_and_not_the_node():
    assert _says(_asks(_slurm(), cores_per_node=2, mem_per_node=2), *SIZE) == {
        "--nodes=1", "--ntasks-per-node=1", "--cpus-per-task=2", "--mem=2G"}


def test_the_proposed_slice_asks_for_cores_and_leaves_memory_to_the_partitions_default():
    assert _says(_asks(_slurm()), *SIZE) == {"--nodes=1", "--ntasks-per-node=1", "--cpus-per-task=8"}


def test_whole_nodes_and_gpus_on_slurm():
    assert _says(_asks(_slurm(), exclusive=True, gpus_per_node=2), *SIZE) == {
        "--nodes=1", "--exclusive", "--gres=gpu:2"}


def test_several_nodes_are_asked_for_on_both_schedulers():
    assert _says(_asks(_slurm(), nodes_per_block=2, cores_per_node=2), "--nodes", "--cpus") == {
        "--nodes=2", "--cpus-per-task=2"}
    assert _says(_asks(_pbs(), nodes_per_block=2, exclusive=True), "-l select") == {"-l select=2:ncpus=64"}


def test_a_pbs_slice_asks_for_its_chunk_and_a_shared_place():
    # the request's GPUs replace the profile's own in the chunk (select_options: "ngpus=4")
    lines = _asks(_pbs(select_options="ngpus=4"), cores_per_node=4, mem_per_node=16, gpus_per_node=1)
    assert _says(lines, "-l select", "-l place") == {"-l select=1:ncpus=4:mem=16gb:ngpus=1", "-l place=free:shared"}
    assert "#PBS -l filesystems=home:eagle" in lines and "#PBS -q workq" in lines and "#PBS -A abc123456" in lines
    # N chunks on N distinct nodes
    assert _says(_asks(_pbs(), nodes_per_block=2, cores_per_node=4), "-l select", "-l place") == {
        "-l select=2:ncpus=4:mem=16gb", "-l place=scatter:shared"}   # the memory: its cores' share
    # scattered and exclusive whatever its ncpus (the user's report of 2026-12-14: they never decide the hosts held)
    assert _says(_asks(_pbs(), exclusive=True), "-l select", "-l place") == {
        "-l select=1:ncpus=64", "-l place=scatter:excl"}
    assert "-l place=scatter:excl" in _says(_asks(_pbs(partitions=()), exclusive=True), "-l place")   # its size not known


def test_nothing_asked_and_nothing_known_is_a_whole_node_unless_the_registry_says_not():
    assert "--exclusive" in _says(_asks(_slurm(partitions=())), *SIZE)
    assert "--exclusive" not in _says(_asks(_slurm(partitions=(), exclusive=False)), *SIZE)


def test_the_login_shape_is_untouched():
    f = _slurm()
    _tmpl, defaults = f.config_template(Profile(mode="batch"))
    uec = {**defaults, **shape_config("login"), "cores_per_node": 4}
    assert f.dispatch_uec(uec) == uec
