"""The batch scheduler, as one typed seam (consolidation Stage 5): what differs between Slurm and PBS Pro — the commands
hpc-bridge sends (submit, cancel, list a user's jobs, the meter's accounting read) and how it reads their answers, the
directive prefix a job script carries, whether a block can carry a deadline — said ONCE, here, instead of
`"qdel" if sched == "pbs" else "scancel"` at every reader.

`adapter_for(name)` is the reader's entry point: PBS for "pbs", Slurm for anything else (every reader's long-standing
default: an entry that names no scheduler, local dev and a test's double run Slurm's words). `scheduler_named(name)` is
the strict one: None for a name that is neither. Code that must do something structurally different per scheduler
dispatches on `adapter.name` exhaustively (`match` + `typing.assert_never`), never on the raw string.

A leaf: it imports nothing of hpc_bridge at import time (the meter's command and parser are read when called), so the
strict leaves (`uep_template`, `resources`) can read it too.

Not here: `counterpart.py`'s own scancel / qdel — it is uploaded to the nodes and runs where hpc_bridge cannot be
imported — and the scheduler-specific UEP templates (`facility.remote`), which hold Parsl's provider configuration.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal, Protocol, assert_never

if TYPE_CHECKING:
    from .meter import SchedView

SchedulerName = Literal["slurm", "pbs"]


class SchedulerAdapter(Protocol):
    """What hpc-bridge says to, and reads from, one batch scheduler."""

    @property
    def name(self) -> SchedulerName: ...
    @property
    def submit(self) -> str:
        """The submit command's word: sbatch | qsub."""
        ...
    @property
    def cancel(self) -> str:
        """The cancel command's word: scancel | qdel."""
        ...
    @property
    def accounting(self) -> str:
        """The command whose accounting the meter reads: sacct | qstat."""
        ...
    @property
    def directive(self) -> str:
        """A job script's directive prefix: #SBATCH | #PBS."""
        ...
    @property
    def queue_word(self) -> str:
        """What the scheduler calls the queue a block goes to: partition | queue."""
        ...
    @property
    def has_deadline(self) -> bool:
        """Whether a job can carry a deadline the scheduler enforces (Slurm's --deadline; PBS has none, so a job's own
        walltime is its only end)."""
        ...
    @property
    def pool_overrun_blocks(self) -> int:
        """How many blocks a campaign pool may still start past its horizon, each billing its walltime: one where every
        block carries the deadline, two where none can (PBS) — the worst case counts them."""
        ...
    @property
    def states_billing(self) -> bool:
        """Whether the scheduler states what a job bills (Slurm's billing TRES, read by sacct); PBS never does, so a
        job hpc-bridge did not cost is costed by the one rule (`sched_channel.held_rate`)."""
        ...
    @property
    def accounting_misses_queued(self) -> bool:
        """Whether its accounting read misses jobs only its queue lists (sacct has no row for an array's pending tasks:
        squeue fills them in); PBS's qstat lists both."""
        ...
    @property
    def arrays_must_rerun(self) -> bool:
        """Whether an array job must stay rerunnable (qsub refuses a non-rerunable array job)."""
        ...
    @property
    def has_select(self) -> bool:
        """Whether a block's chunk is sized by a select statement of its own (PBS's `select_options`)."""
        ...
    @property
    def bare_walltime_is_seconds(self) -> bool:
        """Whether a rendered config's bare number for walltime is read as seconds (PBS; parsl's SlurmProvider cannot
        read one)."""
        ...
    @property
    def binds_worker_cpus(self) -> bool:
        """Whether parsl's `cores_per_node` binds the worker to that many CPUs (Slurm's --cpus-per-task); on PBS whether
        a chunk's ncpus binds is the site's."""
        ...
    @property
    def lists_ended_jobs(self) -> bool:
        """Whether its listing still shows a job that ended, with how it ended (PBS's `qstat -x`: its exit status and
        obittime); Slurm's squeue lists only live jobs."""
        ...
    @property
    def suffixes_array_tasks(self) -> bool:
        """Whether an array task's own id is the array's with `_<task>` (Slurm); a PBS subjob's is `<job>[<task>]`."""
        ...
    @property
    def reads_foreign_directives(self) -> bool:
        """Whether its submit reads another scheduler's directive lines as its own (sbatch translates `#PBS` lines;
        qsub reads only `#PBS`)."""
        ...
    @property
    def default_block_walltime(self) -> str:
        """The walltime parsl's provider for it gives a block whose config sets none."""
        ...
    @property
    def tests_a_submit(self) -> bool:
        """Whether it can estimate a block's start without submitting it (Slurm's sbatch --test-only)."""
        ...
    @property
    def plans_array_starts(self) -> bool:
        """Whether it plans a start for an array's first pending task (Slurm's squeue --start; PBS plans none)."""
        ...
    @property
    def start_plan_words(self) -> str:
        """Where its planned start comes from, in its own words."""
        ...
    @property
    def route_gpus_per_node(self) -> bool:
        """Whether a route's default GPUs per node is an option of its own (Slurm's --gpus-per-node); PBS asks GPUs
        inside a select chunk."""
        ...
    @property
    def job_id_env(self) -> str:
        """The job's own id, as a shell expansion inside it ("" outside one)."""
        ...
    @property
    def meter_mark(self) -> str:
        """The meter's read's first line, printed before any scheduler command (`meter.SACCT_MARK` / `QSTAT_MARK`)."""
        ...
    @property
    def user_jobs_listing(self) -> str:
        """The user's own listing, as the user would type it in their terminal (`squeue -u $USER`)."""
        ...

    def meter_cmd(self, since: float, now: float) -> str:
        """The meter's accounting read: sacct from `since` (epoch seconds; `now` bounds its window), or qstat's
        listing of every job PBS still keeps."""
        ...

    def parse_meter(self, raw: str) -> SchedView:
        """What `meter_cmd`'s output says of the user's jobs."""
        ...

    def list_ids(self, user: str) -> str:
        """The command that lists the user's job ids, one a line (`user`: a shell word, quoted as the caller needs)."""
        ...

    def pick_waiting(self, marker: str) -> str:
        """The shell filter that picks, from a release's own listing (`scheduler_ops._release_cmd`'s query), the ids of
        the jobs that carry `marker` (a quoted shell word) and had not started."""
        ...

    def job_name_directive(self, name: str) -> str:
        """The directive line that names a job."""
        ...

    def end_command(self, ids: str) -> str:
        """The user's own command that ends the jobs `ids` (space-separated)."""
        ...


@dataclass(frozen=True)
class SlurmAdapter:
    name: Literal["slurm"] = "slurm"
    submit: str = "sbatch"
    cancel: str = "scancel"
    accounting: str = "sacct"
    directive: str = "#SBATCH"
    queue_word: str = "partition"
    has_deadline: bool = True
    pool_overrun_blocks: int = 1
    states_billing: bool = True
    accounting_misses_queued: bool = True
    arrays_must_rerun: bool = False
    has_select: bool = False
    bare_walltime_is_seconds: bool = False
    binds_worker_cpus: bool = True
    lists_ended_jobs: bool = False
    suffixes_array_tasks: bool = True
    reads_foreign_directives: bool = True
    default_block_walltime: str = "00:10:00"
    tests_a_submit: bool = True
    plans_array_starts: bool = True
    start_plan_words: str = "its backfill plan (squeue --start)"
    route_gpus_per_node: bool = True
    job_id_env: str = "${SLURM_JOB_ID:-}"
    user_jobs_listing: str = "squeue -u $USER"

    @property
    def meter_mark(self) -> str:
        from . import meter

        return meter.SACCT_MARK

    def meter_cmd(self, since: float, now: float) -> str:
        from . import meter

        return meter.slurm_cmd(meter.sacct_since(since, now))

    def parse_meter(self, raw: str) -> SchedView:
        from . import meter

        return meter.parse_slurm(raw)

    def list_ids(self, user: str) -> str:
        return f"squeue -h -u {user} -o %i"

    def pick_waiting(self, marker: str) -> str:
        return f"awk -v m={marker} 'index($0,m) && $2==\"PENDING\"{{print $1}}'"

    def job_name_directive(self, name: str) -> str:
        return f"#SBATCH --job-name={name}"

    def end_command(self, ids: str) -> str:
        return f"scancel {ids}"


@dataclass(frozen=True)
class PbsAdapter:
    name: Literal["pbs"] = "pbs"
    submit: str = "qsub"
    cancel: str = "qdel"
    accounting: str = "qstat"
    directive: str = "#PBS"
    queue_word: str = "queue"
    has_deadline: bool = False
    pool_overrun_blocks: int = 2
    states_billing: bool = False
    accounting_misses_queued: bool = False
    arrays_must_rerun: bool = True
    has_select: bool = True
    bare_walltime_is_seconds: bool = True
    binds_worker_cpus: bool = False
    lists_ended_jobs: bool = True
    suffixes_array_tasks: bool = False
    reads_foreign_directives: bool = False
    default_block_walltime: str = "00:20:00"
    tests_a_submit: bool = False
    plans_array_starts: bool = False
    start_plan_words: str = "its estimated.start_time (qstat -f)"
    route_gpus_per_node: bool = False
    job_id_env: str = "${PBS_JOBID:-}"
    user_jobs_listing: str = "qstat -u $USER"

    @property
    def meter_mark(self) -> str:
        from . import meter

        return meter.QSTAT_MARK

    def meter_cmd(self, since: float, now: float) -> str:
        from . import meter

        return meter.pbs_cmd()

    def parse_meter(self, raw: str) -> SchedView:
        from . import meter

        return meter.parse_pbs(raw)

    def list_ids(self, user: str) -> str:
        return f"qselect -u {user}"

    def pick_waiting(self, marker: str) -> str:
        # A record is a whole job, so each attribute is matched from its line's start (`\n *`): a comment or a variable
        # may hold the same words. The gsub joins the lines qstat -f broke. A job with a start time has started,
        # whatever its state is now (held or queued again).
        return (f"awk -v m={marker} 'BEGIN{{RS=\"Job Id: \"}} {{gsub(/\\n\\t/,\"\")}} index($0,m) "
                "&& /\\n *job_state = [QHW]/ && !/\\n *stime = /{print $1}'")

    def job_name_directive(self, name: str) -> str:
        return f"#PBS -N {name}"

    def end_command(self, ids: str) -> str:
        return f"qdel {ids}"


SLURM = SlurmAdapter()
PBS = PbsAdapter()


def of(name: SchedulerName) -> SchedulerAdapter:
    """The adapter of a scheduler known by name (exhaustive)."""
    match name:
        case "slurm":
            return SLURM
        case "pbs":
            return PBS
        case _:
            assert_never(name)


def scheduler_named(name: object) -> SchedulerAdapter | None:
    """The adapter of `name` when it names one ("slurm" | "pbs"), else None."""
    for known in (SLURM, PBS):
        if name == known.name:
            return known
    return None


def adapter_for(name: object) -> SchedulerAdapter:
    """The adapter a reader acts on for `name`: PBS's for "pbs", Slurm's for anything else (None, "" or an unknown
    name read as Slurm, as every reader did before this seam)."""
    return scheduler_named(name) or SLURM
