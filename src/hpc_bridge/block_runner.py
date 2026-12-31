"""What a session asks of its compute block, whatever runs it: two kinds, behind the same two interfaces.

A block is either a node job (hpc-bridge submits one scheduler job that runs the node program, `counterpart_driver`:
every block of an endpoint hpc-bridge stood up) or Globus Compute's (a facility's endpoint, or one the user runs,
submits the job; `runner.GlobusRunner` talks to it, and hpc-bridge learns of the job from the workers' answers alone:
it can neither read nor cancel it). The endpoint decides which (`context.serves`), and the block's own record says it:
`context.Block.driver`, None for Globus Compute's. No other code asks which kind it is by name: it calls what is here.

**The runner** (`BlockRunner`) is what the session's commands and checks go through. It is a view of the block: one
that is rebuilt (a new login, a host that slept) is built for the same block and submits no job of its own, and
`close` ends no job.

- `submit(command)` sends one command, already wrapped (`session_shell.wrap`: the session's directory and variables),
  and returns a `concurrent.futures.Future` at once. Its result has `returncode`, `stdout` and `stderr`, whole; its
  `task_id`, once it has one, finds the command again from another process (`task_polls`). A command still running
  when the caller stops waiting runs on, up to `walltime` seconds.
- `canary(timeout)` is the check: is a node of this block there to take a command? `ok` with the job's id, the host,
  the user and the time it answered; `error="timeout"` while the block is still on its way; the scheduler's own refusal
  as `submit`. One call at a time makes it: the one that has the shape's turn (`turns`).
- `pending_check` … `read_check` let a caller that waits off the lock watch the check that is out, and read its answer
  once, under the lock.

**The driver** (`BlockDriver`) is the rest of what is known of a node job, for the places where Parsl's blocks are
looked at through the user endpoint: why the block is not up yet (`cold`), whether it has ended (`gone`), an agent's
command with what a later look for it needs (`send`: the agent session it runs in, and the key its exit code is kept
under), and the end of one (`cancel`). The block's own end is the scheduler's cancel of its job
(`counterpart_driver.release`).

`advance` is the one step that does anything for a block still on its way: it submits the job, reads what the scheduler
and the node say, and keeps it for `canary`, `cold` and `gone`, which only read. It is a step of its own, and not the
check's first act, because the check runs in the shape's turn, and every scheduler command goes over the login shape,
which has one of its own. Callers run it before the check, outside the turn, and again once the answer is made.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from .runner import CanaryResult, Look


class BlockRunner(Protocol):
    """How commands and checks reach a shape's block. Both kinds have what is named here; what only one has (the stream
    of results Globus Compute keeps, its task groups) its callers ask for with `getattr`."""

    endpoint_id: str
    timeout: float                     # how long a caller waits for a command before it takes a handle
    walltime: float                    # the ceiling on one command, counted from its start
    kills_at_ceiling: bool             # a command past it is ended (always so on a billed block)

    def submit(self, command: str) -> Any: ...

    async def canary(self, timeout: float = ...) -> CanaryResult: ...

    def pending_check(self) -> Any | None:
        """The check still out, or None."""

    def holds_check(self, check: Any) -> bool:
        """`check` is this runner's current one, its answer not read yet."""

    def check_landed(self, check: Any) -> bool:
        """`check` has its answer (or can have none any more)."""

    async def look_check(self, check: Any) -> Look | None:
        """Ask whoever can say whether `check` has its answer: called by a wait, off the lock."""

    def read_check(self, check: Any) -> CanaryResult | None:
        """The answer of a check that landed, once; None when another call read it."""

    async def look_up(self, fut: Any, *, force: bool = False) -> Look | None:
        """What became of a command whose answer did not come back; None: not known."""

    def close(self) -> None: ...


class CommandLost(RuntimeError):
    """A command that will not answer any more, and why, in words for the user: its block ended with it, or it never
    started. Known from whoever can say, so nothing goes on looking for it."""


class NotTakenOver(RuntimeError):
    """A block an earlier session left was to be taken over, and why it was not, in words for the user. It may bill on,
    counted as it was before."""


@dataclass(frozen=True)
class Gone:
    """A block whose job has ended: `why`, in words for the user, and `at`, when (time.monotonic), as far as known.
    `idle`: it ended itself with nothing to do, so its end cut no command."""

    why: str
    at: float | None = None
    idle: bool = False


@dataclass(frozen=True)
class Cold:
    """Why a block is not up yet: `words` for the notice; its scheduler job, once it has one, in the scheduler's own
    `state` and `reason`. `queued`: the scheduler has it, and starts it in its turn. `stuck`: it does not move on by
    itself (it could not be submitted yet, or its job is held), so there is nothing to wait for."""

    words: str
    job: str | None = None
    state: str = ""
    reason: str = ""
    queued: bool = False
    stuck: bool = False


class BlockDriver(Protocol):
    """A block hpc-bridge submits as a scheduler job of its own. It belongs to one `context.Block` and outlives it: a
    command still out on a block that ended is looked for by the driver it was sent through."""

    row: str                  # its ledger row: the reservation its job is counted on
    native: str | None        # the scheduler's id of its job, from the submit's own answer on

    @property
    def name(self) -> str:
        """The scheduler's name of its job."""

    @property
    def asked(self) -> bool:
        """Its job was submitted, or may have been."""

    def runner(self, endpoint_id: str, *, walltime: float, timeout: float) -> BlockRunner:
        """A runner on this block, for commands that go out from `endpoint_id`'s session."""

    async def advance(self, *, force: bool = False, submit: bool = True) -> None:
        """Take the block as far as it goes now: submit its job, once; else read what the scheduler and the node say.
        Without `force` a reading still fresh is kept. Without `submit` it only reads: a job not submitted yet stays so.
        Never under app.lock. Raises nothing of the facility's."""

    def landed(self) -> bool:
        """There is something for a check to answer: the node is up, or the block is refused or gone."""

    def gone(self) -> Gone | None:
        """The block's job has ended, or could not run the node program."""

    def outlived(self) -> bool:
        """The clock alone says its job is over, whatever was last read of it: its walltime since it began, or its
        deadline, has passed. Raises LedgerError where its ledger row cannot be read."""

    def cold(self) -> Cold:
        """Why it is not up yet, from the last `advance`."""

    def send(self, payload: str, *, session: str, key: str | None, ceiling: float) -> Any:
        """`BlockRunner.submit` for an agent's command: `session`, the agent session it runs in (its commands run one
        at a time, two sessions' side by side); `key`, where the wrapped `payload` keeps its exit code and the end of
        its output (`session_shell.wrap`'s result_key); `ceiling`, the seconds it may run."""

    def cancel(self, fut: Any) -> None:
        """End the command of `fut` on the node. The block, and every other command on it, stays."""

    @property
    def releasing(self) -> bool:
        """The block's end was asked for (`counterpart_driver.release`): its job's cancel goes, or has gone."""

    @property
    def being_ended(self) -> bool:
        """A stop or a teardown is at work on the block, and has not answered yet (`counterpart_driver.ending`)."""

    def let_go(self) -> None:
        """The session is done with this block: no job is submitted for it from here on, and the reservation of one
        never submitted is given back. A job that was submitted is left as it is."""


@dataclass(frozen=True)
class Released:
    """What became of the node jobs a stop ended (`counterpart_driver.release`): none is listed by the scheduler any
    more (`ended`: their ledger rows), or `why` that is not known, and the jobs that may bill on."""

    ended: tuple[str, ...] = ()
    left: tuple[str, ...] = ()
    why: str = ""


class BlockDrivers(Protocol):
    """Makes the driver of a block whose request is being made (`warmth.DRIVERS`)."""

    def fresh(self, uec: Mapping[str, Any], row: str) -> BlockDriver | None:
        """The driver of a new block with the config `uec`, counted on the ledger row `row`; None: Globus Compute's."""

    def adopt(self, uec: Mapping[str, Any], row: str, earlier: str) -> BlockDriver | None:
        """The driver of a block an earlier server left up, counted on `row` from here on; `earlier`: its own row. None
        where that block is over. Raises NotTakenOver."""
