"""The batch scheduler, as one typed seam (consolidation Stage 5): what differs between Slurm and PBS Pro — the commands
hpc-bridge sends (submit, cancel, list a user's jobs, the meter's accounting read) and how it reads their answers, the
directive prefix a job script carries, whether a block can carry a deadline — said ONCE, here, instead of
`"qdel" if sched == "pbs" else "scancel"` at every reader.

`adapter_for(name)` is the reader's entry point: PBS for "pbs", Slurm for anything else (every reader's long-standing
default: an entry that names no scheduler, local dev and a test's double run Slurm's words). `scheduler_named(name)` is
the strict one: None for a name that is neither. Code that must do something structurally different per scheduler
dispatches on `adapter.name` exhaustively (`match` + `typing.assert_never`), never on the raw string.

Not here: `counterpart.py`'s own scancel / qdel — it is uploaded to the nodes and runs where hpc_bridge cannot be
imported — and the scheduler-specific UEP templates (`facility.remote`), which hold Parsl's provider configuration.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, Protocol, assert_never

from . import meter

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

    def parse_meter(self, raw: str) -> meter.SchedView:
        """What `meter_cmd`'s output says of the user's jobs."""
        ...

    def list_ids(self, user: str) -> str:
        """The command that lists the user's job ids, one a line (`user`: a shell word, quoted as the caller needs)."""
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
    route_gpus_per_node: bool = True
    job_id_env: str = "${SLURM_JOB_ID:-}"
    meter_mark: str = meter.SACCT_MARK
    user_jobs_listing: str = "squeue -u $USER"

    def meter_cmd(self, since: float, now: float) -> str:
        return meter.slurm_cmd(meter.sacct_since(since, now))

    def parse_meter(self, raw: str) -> meter.SchedView:
        return meter.parse_slurm(raw)

    def list_ids(self, user: str) -> str:
        return f"squeue -h -u {user} -o %i"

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
    route_gpus_per_node: bool = False
    job_id_env: str = "${PBS_JOBID:-}"
    meter_mark: str = meter.QSTAT_MARK
    user_jobs_listing: str = "qstat -u $USER"

    def meter_cmd(self, since: float, now: float) -> str:
        return meter.pbs_cmd()

    def parse_meter(self, raw: str) -> meter.SchedView:
        return meter.parse_pbs(raw)

    def list_ids(self, user: str) -> str:
        return f"qselect -u {user}"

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
