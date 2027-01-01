"""A session's compute block on a personal route: one scheduler job that runs the node program.

What it is: on an endpoint hpc-bridge stood up itself, whose facility names Slurm or PBS (`context.serves`), the block a
user approves is one job hpc-bridge submits: `node_job`'s script, which starts the node program (`counterpart.py`) on
each node. The job's first node, its lead, runs the session's commands, asked over the exchange;
the scheduler alone says whether the job is queued, running or over, and what it is billed.

How it fits: `block_runner` names what the session asks of a block, and this module is the node job's side of it.
`Drivers` makes it, once per yes (`warmth._fresh_block`), and `NodeBlock` is that block:

- its ledger row is the reservation the yes made (`governance.block_admission`), its job's name comes from the row
  (`hpcb-<row>`), and the scheduler's id is on the row from the submit's own answer on;
- `advance` submits the job, once, and reads the mailbox, the node and the scheduler; the checks only read what it kept;
- a command is a `Sent`: a future, answered by a task of its own (`_answer`) that asks the node, polls it, and reads
  long output from the job's directory. Asking twice is safe: each command has a name of its own (`request`).

A command is said lost only when the scheduler has said the job is over, and a look for its result that began after
that word found none (`_last_look`). A look that failed says nothing, and is made again.

The block ends by the scheduler's cancel, and is over once the scheduler lists the job no more (`release`), or by
itself: the lead ends the job after the session's idle window, and the scheduler at its walltime.
"""
from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import math
import posixpath
import re
import secrets
import shlex
import sqlite3
import sys
import time
import uuid
from collections.abc import Callable, Coroutine, Iterable, Iterator, Mapping
from dataclasses import dataclass, replace
from typing import Any, NamedTuple

from . import (
    earlier,
    exchange,
    governance,
    login_gate,
    node_install,
    node_job,
    resources,
    row_engine,
    sched_channel,
    sched_jobs,
    session_shell,
    sizing,
    stewards,
    terms,
    warmth,
)
from .block_runner import BlockDriver, Cold, CommandLost, Gone, NotTakenOver, Released
from .context import (
    DEFAULT_SHAPE,
    AppCtx,
    facility_meta,
    facility_ssh,
    is_ours,
    scheduler_of,
)
from .context import serves as serves
from .ledger import JOB_LIVE, Ledger, LedgerError
from .ledger_session import ledger_if_any, ledger_of
from .notices.block import _never_starts_notice
from .runner import (
    _CANARY_USER,
    ARG_MAX_BYTES,
    CANARY_READS_S,
    CEILING_CUT_MARKER,
    STREAM_UNKNOWN,
    CanaryResult,
    Look,
    SubmitAnswer,
    _parse_canary_user,
    _under_ceiling,
)
from .sched_adapter import adapter_for
from .sizing import MEASURE_SH, BlockMeasure, parse_measure

SOURCE = "pool_block"        # the ledger's source of a session's compute block, a node job or behind Globus Compute
READ_EVERY_S = 10.0          # the scheduler is asked about the job at most this often, unless a call asks for it now
HEAR_EVERY_S = 2.0           # the job's mailbox, while no node has started
HEAR_S = 2.0                 # one reading of it
PROOF_S = 45.0               # the node's last answer is proof that it is there for this long
POLL_WAIT_S = 20.0           # one poll of a command: the node answers as soon as the command is over
POLL_GAP_S = 0.2             # between two polls
QUIET_S = 2.0                # the first wait after a call nobody answered; it doubles
QUIET_MAX_S = 30.0
RECONNECT_EVERY_S = 60.0     # a silent node: the exchange's client is rebuilt at most this often
KILL_AFTER_S = 5.0           # a cancelled command that ignores TERM is killed after this
LOGIN_WAIT_S = 10.0          # a submit waits this long for the login channel, then for the next call
MEASURE_S = 10.0             # what a new node is asked about itself, at most
RETRY_EVERY_S = 5.0          # a submit that could not be made yet is tried again at most this often
UNLISTED_GRACE_S = 60.0      # a job just submitted may not be in the scheduler's listing yet
LAST_LOOKS = 5               # the looks for a result on a block the session let go of, when each failed; and for that
                             # of a command its node knows nothing of
ENDING_S = 45.0              # an ended command waits this long for its silent node, or the scheduler, to say whether
                             # the block was ending; its answer is here, and only a word on that is asked for
UNHEARD_S = 180.0            # a node program not on the exchange this long after its job began will not be on it
LEAST_S = 30.0               # no command is started with less than this left of the block's walltime
RELEASE_S = 45.0             # a stop waits this long for a cancelled job to leave the scheduler's listing
RELIST_EVERY_S = 2.0
SWITCH_S = 10.0              # …and a switch of terms this long: an old job still listed is looked at again later
LEAVING_EVERY_S = 10.0       # how often that is, while one is left: each look that ends none doubles the wait…
LEAVING_MAX_S = 60.0         # …up to this
CHECK_SESSION = "hpcb-check"   # the node session hpc-bridge's own questions run in
_OUR_END = "hpc-bridge was ending the block then"
# The exit codes of a command that was told to end. The block's end reaches a command's shell as a TERM or a HUP, and
# the shell leaves its exit code in its results directory as it goes (`session_shell.wrap`).
_SIGNALLED = session_shell.SIGNALLED
_CLOSING = "this server is closing"
UNREACHED = "never reached the Academy exchange"   # what is said of a node program nobody could give a command


# ---- which blocks ----------------------------------------------------------------------------------------------------

async def cannot_offer(app: AppCtx) -> str | None:
    """Why no node job can be offered here, in words for the user: the node program answers over the Academy exchange,
    and the registry says this facility's compute nodes cannot reach it, or hpc-bridge holds no consent of the user's to
    it. None: nothing stands in the way. Asked before the spend, so no block is approved that could not be used. Where
    the consent is missing it is asked for here, and waited for as a login is (`login_gate.ask_compute_consent`)."""
    if not serves(app):
        return None
    if facility_meta(app).node_exchange == "none":
        return ("The compute block's commands go to its node over the Academy exchange, and the registry says this "
                "facility's compute nodes cannot reach it, so a block here would bill and never answer. submit_job "
                "runs work here as a batch job of its own, and the login shape works. Nothing was submitted, and "
                "nothing bills.")
    if (no := await stewards.consent(app)) is None or no.state != "no_consent":
        return None
    return await login_gate.ask_compute_consent(app, "a compute block")


class Drivers:
    """Who drives the block being asked for, for `warmth._fresh_block`: a node job where one serves here."""

    def __init__(self, app: AppCtx) -> None:
        self._app = app
        self.wanted = serves(app)

    def fresh(self, uec: Mapping[str, Any], row: str) -> BlockDriver | None:
        return NodeBlock(self._app, row, uec) if self.wanted else None

    def adopt(self, uec: Mapping[str, Any], row: str, earlier: str) -> BlockDriver | None:
        """The node job an earlier server's block is, now counted on `row`, whole, and on that row alone. None where it
        is over; NotTakenOver where it may go on and could not be moved to `row`, which then changed nothing."""
        led = ledger_of(self._app)
        try:
            was = led.job(earlier)
            if was is None or not is_node_job(was):
                raise NotTakenOver(f"the ledger has no row {earlier} for it")
            moved = led.take_over_job(earlier, row, reason=f"its block went on in a later session: counted on {row}")
            now = was if moved else row_of(led, node_job.origin_of(was)) or was
        except (LedgerError, sqlite3.Error) as exc:
            raise NotTakenOver(str(exc)) from exc
        if moved:
            return NodeBlock(self._app, row, uec, origin=node_job.origin_of(was))
        if now["state"] not in JOB_LIVE:
            return None
        raise NotTakenOver("the ledger has no row for this confirmation to count it on" if now["id"] == earlier else
                           "another hpc-bridge session has just taken it over")


def rows_of(led: Ledger, origin: str) -> list[dict[str, Any]]:
    """Every row of the ledger that has counted the node job submitted for the row `origin`, oldest first. A server that
    takes a block over counts it on a row of its own, and ends the earlier one (`Drivers.adopt`)."""
    return [j for j in led.jobs() if is_node_job(j) and node_job.origin_of(j) == origin]


def row_of(led: Ledger, origin: str) -> dict[str, Any] | None:
    """The one of `rows_of` that counts the job now."""
    rows = rows_of(led, origin)
    return next((j for j in rows if j["state"] in JOB_LIVE), rows[-1] if rows else None)


def _may_have_gone(j: Mapping[str, Any]) -> bool:
    """A row whose submit went, or may have, with nothing on the row about its answer: the job's script is on it before
    a submit goes."""
    return j.get("state") == "reserved" and bool(j.get("script_path"))


def _never_a_job(j: Mapping[str, Any]) -> bool:
    """A row whose block got a mailbox and no job: its submit was refused, never went, or made none."""
    return is_node_job(j) and j.get("state") == "refused" and not j.get("native_id")


def _perhaps_a_job(j: Mapping[str, Any]) -> bool:
    """A row whose submit may have made a job that ran and is gone (`governance.maybe_made`): none is left to read its
    mailbox."""
    return is_node_job(j) and not j.get("native_id") and governance.maybe_made(j)


async def _end_unused(app: AppCtx, mailbox: str) -> None:
    """A mailbox no job was given: ended, so none is left open on the exchange."""
    try:
        await asyncio.wait_for(stewards._maybe(exchange.exchange_of(app).end_mailbox(mailbox)), stewards.DISCARD_S)
    except Exception:  # noqa: BLE001 - an empty registration left on the exchange: nothing depends on it
        pass


def is_node_job(j: Mapping[str, Any]) -> bool:
    """The ledger row of a session's block that is a node job: it has a mailbox."""
    return j.get("source") == SOURCE and bool(j.get("mailbox"))


# ---- a command -------------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Result:
    """What a command answered, as `run_shell` reads it. `notice`: words for the agent beside it."""
    returncode: int
    stdout: str
    stderr: str
    killed: bool = False   # the node program itself ended it: it was stopped, or its block was ending
    whole: bool = True     # all it printed is in `stdout`
    notice: str | None = None


class Sent(concurrent.futures.Future[Result]):
    """A command on its way to the node, running there, or over. `task_id` names it: on the node (the `request` it is
    asked under), in the job's directory (`out/<task_id>`), and to `poll_task`.

    What a batch's row sets, and `run_shell` leaves: `kept_as` is where in the job's directory its output is kept;
    `asked`, that an earlier send may have reached the node; `least_s`, how much of the walltime must be left for it to
    be started; and `stand_in`, what is asked for in its place, under its name, once less is left. A node that has the
    command answers for that one; one that never got it runs the stand-in, so the row never starts too late."""

    def __init__(self, payload: str, *, session: str, key: str | None, ceiling: float,
                 task_id: str | None = None, ticket: str | None = None, kept_as: str | None = None,
                 asked: bool = False, least_s: float | None = None, stand_in: str | None = None) -> None:
        super().__init__()
        self.payload, self.session, self.key, self.ceiling = payload, session, key, ceiling
        self.task_id = task_id or str(uuid.uuid4())
        self.ticket = ticket             # the node's name for it, once it has taken it
        self.noted = ticket is not None  # the ticket is on its record (`Ledger.itask`)
        self.record: Callable[..., bool] | None = None   # makes that record (a batch's row has one of its own)
        self.asked = asked or ticket is not None  # the node may have it
        self.kept_as = kept_as or (f"out/{self.task_id}" if key else None)
        self.least_s, self.stand_in = LEAST_S if least_s is None else least_s, stand_in
        self.stop_asked = False
        self.over = False                # the node said it ended
        self.signals = asyncio.Lock()    # held while a signal is out: the session's next command waits for it
        self.set_running_or_notify_cancel()

    def answer(self, got: Result) -> None:
        if not self.done():
            self.set_result(got)

    def fail(self, exc: BaseException) -> None:
        if not self.done():
            self.set_exception(exc)


def row_id(origin: str, key: str) -> str:
    """How the ledger names a batch's row sent to a node job: the job's ledger row, and the row's name there."""
    return f"{origin}:{key}"


def is_row_id(task_id: Any) -> bool:
    """A row a node job was given (`row_id`), and not a Globus Compute task's id."""
    return ":" in str(task_id or "")


def command_text(payload: str, ceiling: float) -> str:
    """`payload` with its ceiling (`runner._under_ceiling`). One too long to be an argument of `timeout`'s shell goes
    into a file on the node first, removed by the first line that is read of it."""
    if len(shlex.quote(payload).encode()) < ARG_MAX_BYTES - 1024:
        return _under_ceiling(payload, ceiling)
    end = f"HPCB_{secrets.token_hex(8)}"
    return ('__hb_f=$(mktemp) || exit 1\nexport __hb_f\n'
            f"cat > \"$__hb_f\" <<'{end}'\nrm -f -- \"$__hb_f\"; unset __hb_f\n{payload}\n{end}\n"
            + _under_ceiling('. "$__hb_f"', ceiling))


# ---- the block -------------------------------------------------------------------------------------------------------

def _spec(app: AppCtx, uec: Mapping[str, Any], j: Mapping[str, Any]) -> sched_jobs.Spec:
    """The block's size, as the user approved it: the config's (`terms.block_size`), with the row's own terms. Where
    those could not say whether the block has its nodes to itself (`whole_node` None: a PBS queue nobody described),
    the job asks for no placement, and the queue's own default decides, as they say; a slice stays a slice. A Slurm
    job asks for whole nodes unless told otherwise (`--exclusive`)."""
    size, shape = terms.block_size(app, dict(uec))
    whole = size.whole_node
    if whole is None and size.wire_slice:
        whole = False
    elif whole is None and not adapter_for(scheduler_of(app)).has_select:
        whole = True
    nodes = int(j.get("nodes") or size.nodes or 1)
    return sched_jobs.Spec(
        command="", session_id="", account=j.get("account") or uec.get("account"),
        partition=j.get("partition") or uec.get("partition"), nodes=nodes,
        whole_node=whole, cores=size.cores or resources._int(uec.get("cpus_per_node")),
        memory_gb=size.send_mem if whole is False else None, gpus=size.gpus,
        walltime_s=int(j["walltime_s"]), tasks=1, throttle=None, array=None, depends=[],
        rate=float(j.get("rate") or 0.0), per_task=float(j["worst_case"]), worst_case=float(j["worst_case"]), basis="",
        min_charge_h=j.get("min_charge_h"), shape=shape,
        place=resources.slice_place(nodes, shape) if whole is False else None,
        select=uec.get("select_options"))


def _ago(when: float | None) -> float | None:
    """A time of day as time.monotonic: how long ago it was, by the clock the ledger is written with."""
    return None if when is None else time.monotonic() - max(0.0, sched_channel._now() - float(when))


class NodeBlock:
    """One block (`block_runner.BlockDriver`). It holds a view of its own facility, so it goes on after the session
    has connected to another one."""

    def __init__(self, app: AppCtx, row: str, uec: Mapping[str, Any], *, origin: str | None = None) -> None:
        self._app = app.on(app.here)
        self.row = row
        self.origin = origin or row      # the row its job was submitted for: its name, and its directory
        self._uec = dict(uec)
        self.native: str | None = None
        self.mailbox: str | None = None
        self.agent: str | None = None    # the lead, on the exchange
        self.host: str | None = None
        self.began: float | None = None  # when it started, by its own clock
        self.user: str | None = None
        self.measure: BlockMeasure | None = None
        self._measures = 0
        self._proof: float | None = None   # its last answer (time.monotonic)
        self._was_up = False
        self._turn = asyncio.Lock()      # one advance at a time
        self._task: asyncio.Task[None] | None = None   # the submit
        self._unknown = False            # the submit's answer was lost
        self._refused: str | None = None   # the scheduler's words
        self._node_refused: str | None = None
        self._installing: str | None = None
        self._stuck: str | None = None
        self._waiting: str | None = None
        self._off = False                # its job has run for UNHEARD_S, and its node program is not on the exchange
        self._ended: Gone | None = None
        self._state = self._reason = ""
        self._unread = False             # the scheduler's last reading failed: its state is an older one's
        self._submitted: float | None = None
        self._heard = False              # the last reading of its mailbox worked
        self._tried_at = self._read_at = self._heard_at = self._reconnected_at = -math.inf
        self._let_go = False
        self.ends = 0                    # the stops at work on it now (`ending`)
        self.cancel_sent = False         # the scheduler took a cancel of its job, or may have
        self.stopping: str | None = None   # its node's word that the job is ending: it starts nothing more
        self.sent: list[Sent] = []       # its commands with no answer yet; once let go of, those that got one too
        self._turns: dict[str, asyncio.Lock] = {}
        self._load()

    # -- what is known of it --

    @property
    def _led(self) -> Ledger:
        return ledger_of(self._app)

    def _row(self) -> dict[str, Any]:
        """What the ledger says of the job now: on this block's row or, once a later server took the block over, on
        the row that counts it since."""
        j = self._led.job(self.row) or {}
        if j.get("state") == "refused" and j.get("native_id"):   # its job did not end: the row did
            return row_of(self._led, self.origin) or j
        return j

    def _load(self) -> None:
        """What the ledger says of the job: this server's own block, or one an earlier server submitted."""
        j = self._row()
        self.native = str(j["native_id"]) if j.get("native_id") else None
        self.mailbox = j.get("mailbox") or None
        self.agent = j.get("lead_agent") or None
        self.began = j.get("lead_started_at")
        self._unknown = j.get("state") == "submit_unknown" or _may_have_gone(j)
        self._state, self._reason = str(j.get("state") or ""), str(j.get("reason") or "")

    def _here(self) -> bool:
        """The facility's endpoint is still bound: a scheduler command can go."""
        return self._app.state.endpoint_id is not None

    @contextlib.contextmanager
    def _bound(self) -> Iterator[None]:
        """The login shape for what runs beside the calls, on the endpoint bound now. NoAnswer where none is (torn
        down, or a reconnect under way): a login command would stand one up."""
        if not self._here():
            raise node_job.NoAnswer("hpc-bridge is not connected to the block's facility now")
        with sched_channel.bound_call(self._app):
            yield

    @property
    def name(self) -> str:
        return f"hpcb-{self.origin}"

    @property
    def asked(self) -> bool:
        return self.native is not None or self._unknown or (self._task is not None and not self._task.done())

    def up(self) -> bool:
        """Its node answered lately, and nothing has said since that the block is over."""
        return (self.agent is not None and self._ended is None and self._proof is not None
                and time.monotonic() - self._proof < PROOF_S)

    def landed(self) -> bool:
        return self.up() or self._refused is not None or self._ended is not None

    def gone(self) -> Gone | None:
        return self._ended

    @property
    def releasing(self) -> bool:
        """Its end was asked for (`release`), and has not been given up since (`goes_on`)."""
        return self._let_go

    @property
    def being_ended(self) -> bool:
        return self.ends > 0

    def let_go(self) -> None:
        self._let_go = True
        self.sent = [s for s in self.sent if not s.done()]
        if not self.asked:
            self._give_back()

    def goes_on(self) -> None:
        """An end that was asked of this block did not come through, and the block is still the session's. Unless its
        job's cancel went (`cancel_sent`), a live job is not being ended any more, so nothing that ends on it is put
        down to that."""
        with contextlib.suppress(LedgerError):
            j = self._row()
            # (a submit with no answer may have made the job: found by its name, it is this block's)
            if j["state"] in JOB_LIVE and (j.get("native_id") or j["state"] == "submit_unknown"):
                self._let_go = False
                if not self.cancel_sent:
                    ledger_of(self._app).update_job(self.row, cancel_requested=0)

    def _give_back(self) -> None:
        """A block let go of before its job was submitted is over, and the next one needs a yes of its own: its
        reservation goes back, and no submit follows. One whose submit may have gone (`_may_have_gone`) stands."""
        j = self._row()
        if self.native is not None or self._unknown or _may_have_gone(j):
            return
        if self._ended is None and self._refused is None:
            self._ended = Gone("it was given up before its job was submitted; nothing was billed")
        if j.get("state") == "reserved":
            governance.drop_block_reservation(self._app, self.row, "given up before its job was submitted")

    def woke(self) -> None:
        """This machine slept: time.monotonic(), which dates what is known here, stood still, and the job did not. The
        node and the scheduler are asked before the next command. Commands already out go on being asked for."""
        self._proof = None
        self._tried_at = self._read_at = self._heard_at = self._reconnected_at = -math.inf

    # -- taking it further --

    async def advance(self, *, force: bool = False, submit: bool = True) -> None:
        async with self._turn:
            if self._ended is not None or self._refused is not None or not self._here():
                return
            with sched_channel.bound_call(self._app):
                try:
                    if self.native is None and not self._unknown:
                        if not submit or self._let_go or (
                                not force and time.monotonic() - self._tried_at < RETRY_EVERY_S):
                            return
                        await self._submit()
                        self._tried_at = time.monotonic()
                        if self.native is None and not self._unknown:
                            return
                        await self._scheduler(force=True)
                        return
                    await self._read(force=force)
                except Exception as exc:  # noqa: BLE001 - what is known stands; the next call reads again
                    self._waiting = f"its last reading failed ({stewards._why(exc)})"

    async def _submit(self) -> None:
        """The job's one submit. It is a task of its own, so a caller that is cancelled does not cancel it, and the
        next one waits for the same."""
        if self._task is None or self._task.done():
            self._task = self._background("session-block-submit", self._submitting(), self.row)
            if self._task is None:
                self._stuck = _CLOSING
                return
        await asyncio.shield(self._task)

    async def _submitting(self) -> None:
        try:
            await self._submit_once()
        finally:
            if self._let_go:
                self._give_back()

    async def _submit_once(self) -> None:
        self._stuck = self._installing = self._waiting = None
        with self._bound():
            j = self._row()
            if not j:   # a reservation nothing bounds (`governance.block_admission`): no row to count the job on
                self._ended = Gone("its job was not submitted: what it may cost could not be worked out here, and a "
                                   "job that is not counted is never submitted. Name a walltime and an account the "
                                   "facility's rates cover")
                return
            if _may_have_gone(j):   # never sent again
                self._unknown = True
                return
            if j["state"] != "reserved" or j.get("cancel_requested"):
                self._ended = Gone("its request was withdrawn before its job was submitted; nothing was billed")
                return
            ready = await stewards.make_ready(self._app, walltime_s=float(j["walltime_s"]))
            if ready.state == "installing":
                self._installing = ready.why or "the install is still running"
                return
            if ready.state != "ready" or not ready.mailbox:
                self._stuck = ready.why or "the node program could not be made ready"
                return
            kept = False
            try:
                kept = await self._submit_with(j, ready.mailbox)
            finally:
                if not kept and not _may_have_gone(self._row()):
                    await self._end_mailbox(ready.mailbox)

    async def _submit_with(self, j: Mapping[str, Any], mailbox: str) -> bool:
        """The submit itself; whether the job has the mailbox from now on."""
        app, led = self._app, self._led
        if self._let_go or not self._here():
            return False
        if (tid := await sched_channel._login_free(app, LOGIN_WAIT_S)) is not None:
            self._waiting = (f"the login channel is still running an earlier scheduler command (task_id={tid!r}), and "
                             "the submit goes after it")
            return False
        if self._let_go or not self._here():   # (given up during that wait)
            return False
        try:
            spec = _spec(app, self._uec, j)
            job = node_job.NodeJob(
                job_id=self.row, holder=self.row, spec=spec, mailbox=mailbox, deadline_at=float(j["deadline"]),
                idle_s=float(_idle_s(app)), lead_only=spec.nodes > 1, whole_node=spec.whole_node,
                setup=facility_ssh(app).block_setup)
        except ValueError as exc:
            led.drop_reservation(self.row, reason=f"not submitted: {exc}"[:300])
            self._ended = Gone(f"its job could not be written ({exc}); nothing was submitted, and nothing was billed")
            return False
        led.update_job(self.row, mailbox=mailbox, whole_node=int(bool(spec.whole_node)),
                       no_requeue=int(sched_jobs.asks_no_requeue(scheduler_of(app), spec)))
        self.mailbox = mailbox
        try:
            out = await node_job.submit(app, job)
        except Exception as exc:  # noqa: BLE001 - whether it went is not known: found by its name, never sent again
            now = self._row()
            if now.get("state") == "reserved" and not _may_have_gone(now):
                led.drop_reservation(self.row, reason=f"not submitted: {stewards._why(exc)}"[:300])
                self._ended = Gone(f"its job was not submitted ({stewards._why(exc)}); nothing was billed")
                return False
            self._unknown, self._submitted = True, time.monotonic()
            self._note_unknown(stewards._why(exc))
            return True
        self._submitted = time.monotonic()
        match out.fate:
            case "submitted":
                self.native = out.native
                return True
            case "unknown":
                self._unknown = True
                return True
            case "refused":
                self._refused = out.why
            case _:
                self._ended = Gone(f"its job was not submitted ({out.why or out.cause}); nothing was billed")
        self.mailbox = None
        return False

    def _note_unknown(self, why: str) -> None:
        """On the row: whether its submit went is not known, so a reading settles it. Where the ledger is busy the row
        says as much already (`_may_have_gone`), and the next reading writes it."""
        with contextlib.suppress(LedgerError):
            self._led.move_job(self.row, only_from=("reserved",), state="submit_unknown", reason=why[:300])

    async def _end_mailbox(self, mailbox: str) -> None:
        """A mailbox no job was given is ended."""
        if self.mailbox == mailbox:
            self.mailbox = None
        await _end_unused(self._app, mailbox)

    async def _read(self, *, force: bool) -> None:
        now = time.monotonic()
        self._waiting = None
        if self.agent is None and self.mailbox and (force or now - self._heard_at >= HEAR_EVERY_S):
            await self._hear()
        if self.agent is not None and (force or not self.up()):
            await self._ask(force=force)
        if self.up():
            return
        await self._scheduler(force=force)
        if self.agent is None and self._ended is None and self._state == "running":
            nothing = await self._look()
            self._off = nothing and self._heard and self._ran_s(self._row()) >= UNHEARD_S

    def _keep(self, got: node_job.Started) -> None:
        """The lead's own word that it started, in the ledger before it is used: the exchange gives it once."""
        if got.lead:
            self._led.update_job(self._row().get("id", self.row), lead_agent=got.agent, lead_started_at=got.began)
            self.agent, self.host, self.began, self._off = got.agent, got.host, got.began, False

    async def _hear(self) -> None:
        """The job's mailbox read; `_heard`: whether it could be. What a failed reading misses, `_look` finds."""
        self._heard_at, self._heard = time.monotonic(), False
        try:
            await node_job.hear(self._app, str(self.mailbox), job_id=self.origin, keep=self._keep, budget_s=HEAR_S)
            self._heard = True
        except (node_job.NoAnswer, node_job.MailboxGone):
            pass

    async def _look(self) -> bool:
        """What the lead left in the job's directory: that it started (its message was lost), or why it could not. True:
        the directory was read, and holds neither."""
        try:
            got = await node_job.look(self._app, self.origin)
        except node_job.NoAnswer:
            return False
        if isinstance(got, node_job.Refused):
            self._node_refused = f"{got.host} could not run the node program: {got.why}"
        elif got is not None and not got.ended:
            self._keep(got)
            await self._ask()
        return got is None

    @staticmethod
    def _ran_s(j: Mapping[str, Any]) -> float:
        """How long the scheduler has run the job; 0 where it has not said when it began."""
        began = j.get("run_started_at")
        return 0.0 if began is None else float(j.get("ended_at") or sched_channel._now()) - float(began)

    async def _ask(self, *, force: bool = False) -> None:
        """The node asked whether it is there. One that says it is ending is not up any more; the scheduler says when
        the job is over. What it has not said of itself it is asked too: a few times, then when a call forces it."""
        try:
            got = await node_job.status(self._app, str(self.agent))
        except (node_job.NoAnswer, node_job.MailboxGone):
            await self._silent()
            return
        if isinstance(got, node_job.Declined) or got.ending is not None or got.holder != self.origin:
            self._proof = None
            if isinstance(got, node_job.NodeStatus) and got.holder == self.origin:
                self.stopping = got.ending
            return
        self.host = got.host
        self._seen()
        if self.measure is None and (force or self._measures < 3):
            self._measures += 1
            await self._ask_about_itself()

    def _seen(self) -> None:
        self._proof = time.monotonic()
        self._was_up = True

    async def _silent(self) -> None:
        """No answer from the node: no proof any more, and perhaps this server's own listener is the dead one."""
        self._proof = None
        now = time.monotonic()
        if now - self._reconnected_at < RECONNECT_EVERY_S:
            return
        self._reconnected_at = now
        try:
            await stewards._maybe(exchange.exchange_of(self._app).reconnect(now))
        except Exception:  # noqa: BLE001 - the next call builds a client itself
            pass

    async def _ask_about_itself(self) -> None:
        """The node's cores, memory and GPUs, and who the job runs as: said with the block, and what a batch's rows
        are sized from. Without an answer the block is as usable."""
        cmd = (f'echo "{_CANARY_USER} $(id -un 2>/dev/null)"; '
               f"__hb_reads_until=$(( $(date +%s) + {CANARY_READS_S} )); {MEASURE_SH}")
        try:
            async with asyncio.timeout(MEASURE_S):
                got = await node_job.run(self._app, str(self.agent), cmd, job_id=self.origin, session=CHECK_SESSION,
                                         request=str(uuid.uuid4()), wrapped=True)
                if isinstance(got, node_job.Declined):
                    return
                while True:
                    ans = await node_job.poll(self._app, str(self.agent), got.ticket, min(POLL_WAIT_S, MEASURE_S))
                    if isinstance(ans, node_job.Declined):
                        return
                    if ans.state != "running":
                        break
                    await asyncio.sleep(POLL_GAP_S)
        except (TimeoutError, node_job.NoAnswer, node_job.MailboxGone):
            return
        self.user = _parse_canary_user(ans.stdout)
        m = parse_measure(ans.stdout)
        if m is not None:
            # two of its readings say nothing of the block: PARSL_WORKER_COUNT is the login shape's (its worker
            # submitted the job, which inherits it), and the memory in use may be that of rows that run
            m = replace(m, workers=None, idle_mb=sizing.NODE_PROGRAM_MB if m.mem_limit_mb is not None else m.idle_mb)
        self.measure = m

    async def _scheduler(self, *, force: bool = False) -> None:
        """The scheduler asked about the job: its state and reason, its bill (on the row), and whether it is over."""
        now = time.monotonic()
        if self._ended is not None or (not force and now - self._read_at < READ_EVERY_S):
            return
        self._read_at = now
        if self._unknown:
            self._note_unknown("the answer to its submit could not be written down")
        env = self._row().get("envelope_id")
        got = await governance.tick(self._app, envelope_ids=[env] if env else None, within_s=governance.READ_SOON_S)
        j, self._unread = self._row(), not got.ok
        if j.get("native_id"):
            self.native, self._unknown = str(j["native_id"]), False
        self._state, self._reason = str(j.get("state") or ""), str(j.get("reason") or "")
        if self._state not in JOB_LIVE:
            self._ended = await self._how_it_ended(j)
            return
        reading = got.readings.get(j["id"]) if got.ok else None
        if self.native is not None and reading is not None and reading.source == "missing" and self._settled(j):
            # the accounting does not know it (PBS without job history keeps nothing of an ended job): the listing says
            listed = await sched_jobs.listing(self._app, [self.native])
            if listed is not None:
                governance._end_unlisted(self._led, [j], listed)
                j = self._row()
                if j.get("state") not in JOB_LIVE:
                    self._ended = await self._how_it_ended(j)

    def _settled(self, j: Mapping[str, Any]) -> bool:
        """The job has been seen by the scheduler, or was submitted long enough ago to be in its listing."""
        return bool(j.get("live_seen_at")) or self._submitted is None \
            or time.monotonic() - self._submitted > UNLISTED_GRACE_S

    async def _how_it_ended(self, j: Mapping[str, Any]) -> Gone:
        """The block's end in words, from the scheduler's record and what the lead left."""
        if _never_a_job(j):   # a reading settled a submit that had no answer (`governance`)
            await self._end_mailbox(str(j["mailbox"]))
            why = j.get("reason") or "its submit made no job"
            return Gone(f"its job was not submitted ({why}); nothing was billed")
        if self.agent is None and _perhaps_a_job(j):
            await self._end_mailbox(str(j["mailbox"]))
            return Gone(f"the previous block is over: {j['reason']}")
        left: node_job.Started | node_job.Refused | None = None
        if self._node_refused is None:
            try:
                left = await node_job.look(self._app, self.origin)
            except node_job.NoAnswer:
                pass
            if isinstance(left, node_job.Refused):
                self._node_refused = f"{left.host} could not run the node program: {left.why}"
        at = _ago(j.get("ended_at"))
        job = f"job {called(j)}"
        word = str(j.get("sched_state") or j.get("state") or "").upper()
        if self._node_refused is not None:
            return Gone(f"{job} ended: {self._node_refused}", at)
        idle = _idle_s(self._app)
        gave_up = isinstance(left, node_job.Started) and left.ended   # (written whether it was ever reached or not)
        early = ""
        if self.agent is None and self.mailbox:
            await self._hear()
            if self.agent is None and self._heard and j.get("state") != "cancelled":
                if gave_up or self._ran_s(j) >= UNHEARD_S:
                    return Gone(f"the previous block's {job} ran, and its node program {UNREACHED}, so no command "
                                f"could go to it. {self._unreached_help(j)}", at)
                early = f" before its node program had started; what it wrote is in {self._dir(j)} on the facility"
            elif gave_up and self.agent is None and not self._heard:
                return Gone(f"the previous block's {job} ended itself after {idle} s without a command, and whether "
                            "its node program had reached the Academy exchange could not be read", at, idle=True)
        if gave_up:
            return Gone(f"the previous block idle-released (no command for {idle} s; {job})", at, idle=True)
        if word.startswith("TIMEOUT") or j.get("meter_source") == governance.RAN_OUT:
            return Gone(f"the previous block reached its walltime ({job})", at)
        if j.get("state") == "cancelled":
            return Gone(f"the previous block's {job} was cancelled", at)
        began = left.began if isinstance(left, node_job.Started) else self.began
        if (late := self._too_late(j, word, began)) is not None:
            return Gone(f"the previous block's {job} {late}", at)
        why = str(j.get("reason") or "")
        return Gone(f"the previous block's {job} ended ({word}{f': {why}' if why else ''}){early}", at)

    @staticmethod
    def _too_late(j: Mapping[str, Any], word: str, began: float | None) -> str | None:
        """That the block's deadline ended its job, in words, or None. Slurm takes a job out of the queue once it could
        not end by then; elsewhere the job starts, and its node program ends it at that time."""
        until = float(j.get("deadline") or math.inf)
        when = "its deadline" + (f" ({sched_channel.iso_utc(until)}, for the wait in the queue and its walltime)"
                                 if math.isfinite(until) else "")
        if word.startswith("DEADLINE"):
            return f"waited in the queue until it could not end by {when} any more, so it ended before it started"
        if began is None or j.get("state") != "done" or sched_channel._now() < until:
            return None
        if began >= until:
            return f"waited in the queue past {when}, so it ended as soon as it started"
        return f"ended at {when}, before its walltime was over" if began + float(j.get("walltime_s") or 0.0) > until \
            else None

    @staticmethod
    def _dir(j: Mapping[str, Any]) -> str:
        return posixpath.dirname(str(j.get("script_path") or "")) or "its job directory"

    def _unreached_help(self, j: Mapping[str, Any]) -> str:
        """What to make of a node program that is not on the exchange, for whoever approves the next block."""
        via = ("the facility's node_proxy or not" if facility_meta(self._app).node_proxy else
               "and the facility names no node_proxy (connect_facility takes one)")
        return (f"The compute nodes most likely cannot reach it, {via}. Another block would most likely do the "
                f"same, and bill the same: look at what the job wrote in {self._dir(j)} first")

    # -- what the session's checks read --

    def answer(self) -> CanaryResult:
        """The check's answer, from what the last `advance` kept."""
        if self._refused is not None:
            return CanaryResult(ok=False, error=f"batch job submission failed: {self._refused}",
                                submit=SubmitAnswer(recode="1", printed=True, words=self._refused))
        if self.up():
            return CanaryResult(ok=True, worker_host=self.host, worker_job=self.native, worker_user=self.user,
                                answered_at=self._proof, worker_remaining_s=self.remaining_s(),
                                worker_count=self.workers(), block_measure=self.measure)
        if self._was_up or self._ended is not None:
            return CanaryResult(ok=False, error=STREAM_UNKNOWN)
        return CanaryResult(ok=False, error="timeout")

    def workers(self) -> int | None:
        """How many workers a Globus Compute block of its size would have: a batch's window and its rows' share of the
        block are the same on both. None until it is known: the node's CPUs, where nothing said how many it has."""
        count = sizing.block_workers(self._uec, terms.block_size(self._app, self._uec)[0])
        if self.measure is not None:
            return min(count, self.measure.cpus)
        return count if count != sizing.WORKER_CEILING else None

    def remaining_s(self) -> float | None:
        """What is left of its walltime, from when the scheduler or the lead says it began."""
        j = self._row()
        began = j.get("run_started_at") or self.began
        if began is None or not j.get("walltime_s"):
            return None
        return max(0.0, float(began) + float(j["walltime_s"]) - sched_channel._now())

    def ends_in(self) -> tuple[str, float]:
        """What ends the block first, and in how many seconds: its walltime (once it is known when it began), or the
        deadline of one that waited long in the queue."""
        until = float(self._row().get("deadline") or math.inf)
        ends = [("deadline", max(0.0, until - sched_channel._now()))]
        if (left := self.remaining_s()) is not None:
            ends.append(("walltime", left))
        return min(ends, key=lambda e: e[1])

    def outlived(self) -> bool:
        return self.ends_in()[1] <= 0

    def _time_up(self, least_s: float | None = None) -> tuple[str, float] | None:
        """What ends the block within `least_s` (LEAST_S), and in how many seconds. None: it has longer."""
        what, left = self.ends_in()
        return (what, left) if left < (LEAST_S if least_s is None else least_s) else None

    def cold(self) -> Cold:
        job = self.native
        if self._refused is not None or self._ended is not None:   # another call read that, and may have gone on
            why = self._ended.why if self._ended is not None else f"the scheduler refused its job ({self._refused})"
            return Cold(f"The block this call was about is over: {why}. ensure_endpoint_up says where the session's "
                        "block stands now.")
        if self._stuck is not None:
            return Cold(f"The block's job has not been submitted: {self._stuck}. Nothing bills yet, and your approval "
                        "stands: call ensure_endpoint_up again to try again, or stop_endpoint to give it up.",
                        stuck=True)
        if self._installing is not None:
            return Cold(f"hpc-bridge's node program is still being installed on the facility ({self._installing}). The "
                        "block's job is submitted once it is there: nothing bills yet, and your approval stands.")
        if self._unknown:
            why = self._reason or "no job id came back"
            return Cold(f"The scheduler's answer to the block's submit was lost ({why}). "
                        f"hpc-bridge looks for the job by its name, {self.name}, and never submits it again: "
                        "it may be queued, and may bill. stop_endpoint cancels it by that name.")
        if job is None:
            return Cold(f"The block's job is not submitted yet: {self._waiting}. Nothing bills yet, and your approval "
                        "stands." if self._waiting else "The block's job is being submitted.")
        if self._node_refused is not None:
            return Cold(f"{self._node_refused}. The block's job {job} is ending.", job=job, state=self._state)
        if self._state in ("queued", "held", "reserved", ""):
            if (kind := earlier._state("PENDING", self._reason)) in ("H", "N"):
                return Cold(_never_starts_notice(self._app, job, self._reason, held=kind == "H"), job=job,
                            state=self._state, reason=self._reason, stuck=True)
            why = f" ({self._reason})" if self._reason else ""
            said = (f"was {self._state or 'queued'}{why} when the scheduler was last read. It could not be read just "
                    "now: the job may have started since, and bill" if self._unread else
                    f"is {self._state or 'queued'}{why}")
            return Cold(f"The block's job {job} {said}.", job=job, state=self._state, reason=self._reason, queued=True)
        if self._off:
            j = self._row()
            return Cold(f"The block's job {job} has run for {self._ran_s(j) / 60:.0f} min and bills, and its node "
                        f"program {UNREACHED}, so no command can go to it. {self._unreached_help(j)}. stop_endpoint "
                        "ends the job.", job=job, state=self._state, stuck=True)
        if self._was_up:
            return Cold(f"The node program of the block's job {job} did not answer. The scheduler says the job is "
                        f"{self._state}: it bills, and it is asked again on the next call.", job=job, state=self._state)
        return Cold(f"The block's job {job} is running, and its node program is starting.", job=job, state=self._state)

    def runner(self, endpoint_id: str, *, walltime: float, timeout: float) -> NodeRunner:
        return NodeRunner(self, endpoint_id, walltime=walltime, timeout=timeout)

    # -- its commands --

    def send(self, payload: str, *, session: str, key: str | None, ceiling: float, **named: Any) -> Sent:
        """A command on its way. `named`: what a batch's row says besides (`Sent`)."""
        return self._start(Sent(payload, session=session, key=key, ceiling=ceiling, **named))

    def _start(self, s: Sent) -> Sent:
        self.sent = [c for c in self.sent if self._let_go or not c.done()] + [s]
        if self._background("session-block-command", self._answer(s), s.task_id) is None:
            s.fail(CommandLost(f"the command was not sent: {_CLOSING}"))
        return s

    def _background(self, kind: str, work: Coroutine[Any, Any, None], key: str) -> asyncio.Task[None] | None:
        """`work` as a task of its own: it outlives the call it began in, and holds none of its locks. None where
        nothing can be started any more."""
        return self._app.reconciler.start_or_none(kind, work, key=key, context=sched_channel.detached_context())

    def cancel(self, fut: Any) -> None:
        if not isinstance(fut, Sent) or fut.stop_asked or fut.done():
            return
        fut.stop_asked = True
        if not fut.asked:
            fut.fail(CommandLost("it was cancelled before it started: nothing of it ran"))
        elif fut.ticket is not None:   # (while the server closes nothing starts: the command runs on, to its ceiling)
            self._background("session-block-cancel", self._stop(fut), fut.task_id)

    async def _answer(self, s: Sent) -> None:
        """One command from its first ask to its answer. A session's commands go one at a time, in order."""
        try:
            async with self._turns.setdefault(s.session, asyncio.Lock()):
                ans = await self._run(s)
                async with s.signals:   # no signal meant for this command may reach the session's next one
                    s.over = True
                if s.stop_asked:
                    await self._clear(s)
            s.answer(await self._cut_words(s, ans if isinstance(ans, Result) else await self._whole(ans)))
        except asyncio.CancelledError:   # the server is closing: the command runs on, and a later server may find it
            raise
        except Exception as exc:  # noqa: BLE001 - said to whoever waits for the command
            s.fail(exc)
        finally:
            s.over = True

    async def _run(self, s: Sent) -> node_job.Answer | Result:
        """The command taken by the node, once, then polled to its end."""
        text = command_text(s.payload, s.ceiling)
        quiet = QUIET_S
        while s.ticket is None:
            if s.done():
                raise CommandLost("it was cancelled")
            if (over := self.gone()) is not None:
                if not s.asked:
                    raise CommandLost(f"the block is gone before the command started: {over.why}")
                return await self._last_look(s, over)
            if s.stop_asked and s.asked:
                return await self._stopped_unseen(s)
            up = self._time_up(s.least_s)
            if up is not None and not (s.asked and s.stand_in is not None):
                if not s.asked:
                    raise CommandLost(f"it was not started: the block reaches its {up[0]} in {up[1]:.0f} s. "
                                      "ensure_endpoint_up says when it is over, and asks for the next one")
                await self._quiet(quiet)   # asked for again it could start now: the block's end says what became of it
                continue
            before, s.asked = s.asked, True
            try:
                got = await node_job.run(self._app, str(self.agent), text if up is None else str(s.stand_in),
                                         job_id=self.origin, session=s.session, request=s.task_id,
                                         result=s.kept_as if up is None else None, wrapped=True)
            except (node_job.NoAnswer, node_job.MailboxGone):
                await self._quiet(quiet)
                quiet = min(2 * quiet, QUIET_MAX_S)
                continue
            if isinstance(got, node_job.Taken):
                self._seen()
                s.ticket = got.ticket
                break
            if got.reason == "busy" and got.ticket is not None:   # an earlier server's, or one being cancelled
                s.asked = got.maybe_ran
                await self._until_over(s, got.ticket)
                continue
            if got.reason == "stopping":
                self.stopping = got.why
            if got.reason in ("stopping", "not_staged") and (before or got.maybe_ran):
                await self._quiet(quiet)   # said without a look for this command, which the node may have had before
                continue
            s.asked = False
            if got.reason == "stopping":
                await self._word()
                raise CommandLost(f"the block is ending ({got.why}): the command was not started")
            raise CommandLost(f"the block's node did not take the command: {got.why}")
        if s.stop_asked:
            self._background("session-block-cancel", self._stop(s), s.task_id)
        ans = await self._until_over(s, s.ticket)
        return await self._last_look(s, self.gone()) if ans is None else ans

    async def _until_over(self, s: Sent, ticket: str) -> node_job.Answer | None:
        """The command of `ticket` polled until its node says it is over; None: the block ended first, or the node
        does not know it."""
        quiet = QUIET_S
        while True:
            self._note_ticket(s)
            got: node_job.Answer | node_job.Declined | None = None
            try:
                got = await node_job.poll(self._app, str(self.agent), ticket, POLL_WAIT_S)
            except (node_job.NoAnswer, node_job.MailboxGone):
                pass
            if isinstance(got, node_job.Answer):
                self._seen()
                quiet = QUIET_S
                if got.state != "running":
                    return got
                await asyncio.sleep(POLL_GAP_S)
                continue
            if isinstance(got, node_job.Declined) and got.reason == "no_command":
                return None   # no command of this node's: over, as far as anyone can say
            if self.gone() is not None:
                return None
            await self._quiet(quiet)
            quiet = min(2 * quiet, QUIET_MAX_S)

    def _note_ticket(self, s: Sent) -> None:
        """The node's name for the command on its record, for a later server. The command runs whether that could be
        written or not: it is written at a later poll."""
        if s.ticket is not None and not s.noted:
            with contextlib.suppress(LedgerError):
                # (where it has no record though it should, the ledger was busy as it was sent: written now)
                s.noted = (self._led.itask_ticket(s.task_id, s.ticket) or s.record is None
                           or s.record(ticket=s.ticket))

    async def _quiet(self, wait_s: float) -> None:
        """The node gave no answer: the scheduler asked what became of the job, and a wait before the next ask."""
        await self._silent()
        if await self._word() is None:
            await asyncio.sleep(wait_s)

    async def _word(self) -> Gone | None:
        """The scheduler's word on the block, read now unless it was read just before."""
        async with self._turn:
            if self._ended is None:
                try:
                    with self._bound():
                        await self._scheduler()
                except Exception:  # noqa: BLE001 - not read: no word
                    pass
        return self._ended

    async def _stop(self, s: Sent) -> None:
        """The command ended on the node: its session told to stop what it runs, then killed if it does not."""
        for sig in ("TERM", "KILL"):
            async with s.signals:
                if s.over or s.done():
                    return
                try:
                    await node_job.signal(self._app, str(self.agent), s.session, sig)
                except (node_job.NoAnswer, node_job.MailboxGone):
                    pass
            end = time.monotonic() + KILL_AFTER_S
            while time.monotonic() < end and not (s.over or s.done()):
                await asyncio.sleep(min(POLL_GAP_S, KILL_AFTER_S))

    async def _clear(self, s: Sent) -> None:
        """Nothing of a cancelled command runs on: its shell ends at the first signal, whatever it started may not. That
        gets KILL_AFTER_S to end by itself and is then killed, before the session's next command starts. (CONT asks how
        many still run and disturbs none of them.)"""
        end = time.monotonic() + KILL_AFTER_S
        while self.gone() is None:
            last = time.monotonic() >= end
            try:
                left = await node_job.signal(self._app, str(self.agent), s.session, "KILL" if last else "CONT")
            except (node_job.NoAnswer, node_job.MailboxGone):
                left = 1   # not known
            if last or not isinstance(left, int) or not left:
                return
            await asyncio.sleep(KILL_AFTER_S / 5)

    async def _stopped_unseen(self, s: Sent) -> Result:
        """Cancelled while nobody knows whether the node took it: never asked again, which could start it. What the
        node runs in its session is told to stop."""
        try:
            got = await node_job.status(self._app, str(self.agent))
            if isinstance(got, node_job.NodeStatus) and got.sessions.get(s.session):
                await node_job.signal(self._app, str(self.agent), s.session, "KILL")
        except (node_job.NoAnswer, node_job.MailboxGone):
            pass
        raise CommandLost("it was cancelled while the node was not answering: it may have run for a while")

    async def _whole(self, ans: node_job.Answer) -> Result:
        """The answer of a command that is over, its long output read from the job's directory."""
        out = node_job.Stream(ans.stdout, whole=not ans.stdout_truncated, why="the login shape did not give the rest")
        err = node_job.Stream(ans.stderr, whole=not ans.stderr_truncated, why="the login shape did not give the rest")
        for n in range(LAST_LOOKS):
            try:
                with self._bound():
                    out, err = await node_job.output(self._app, ans)
                break
            except node_job.NoAnswer:
                await asyncio.sleep(min(QUIET_S * 2 ** n, QUIET_MAX_S))
        rc = ans.rc if ans.rc is not None else 137
        return Result(rc if rc >= 0 else 128 - rc, _said(out, ans.kept), _said(err, ans.stderr_kept),
                      killed=ans.state == "killed", whole=out.whole)

    async def _cut_words(self, s: Sent, got: Result) -> Result:
        """`got`, with a word on the block's end where that may be what ended the command: a signal ended it, no cancel
        and no ceiling of its own, and the block is over or ending."""
        if got.returncode not in _SIGNALLED or s.stop_asked or CEILING_CUT_MARKER in got.stderr:
            return got
        try:
            why = await self._ending()
        except node_job.NoAnswer:   # its exit code stands by itself
            return got
        if why is None:
            return got
        if got.returncode == 141:   # an ordinary status under `pipefail` too, and it may have ended long before
            return replace(got, notice="Exit 141 is a broken pipe. Either a pipeline whose reader stopped early "
                                       "(`... | head -1`) ended with it, and nothing is wrong, or its block's end "
                                       f"ended the reader of its output first ({why}), and its output may end part of "
                                       "the way.")
        return replace(got, notice=f"Its block's end stops every command on it, and {why}. This one was ended by a "
                                   f"signal then (exit {got.returncode}), so its output may end part of the way.")

    async def _ending(self) -> str | None:
        """What ends the block, or ended it, with whatever ran there, in words; None: it goes on, or it ends for want of
        work, with nothing running. A node that gives no answer is asked again: a program that is ending is soon gone,
        while its job is still listed. NoAnswer where neither the node nor the scheduler said it within ENDING_S, or no
        endpoint is bound any more, and hpc-bridge asked for no end."""
        ending, quiet, until = None, QUIET_S, time.monotonic() + ENDING_S
        while self.gone() is None:
            try:
                got = await node_job.status(self._app, str(self.agent))
                if isinstance(got, node_job.NodeStatus) and got.holder == self.origin:
                    ending = got.ending
                break
            except (node_job.NoAnswer, node_job.MailboxGone) as exc:
                if time.monotonic() >= until or not self._here():
                    if self._row().get("cancel_requested"):
                        return _OUR_END
                    raise node_job.NoAnswer("whether its block is ending is not known") from exc
                await self._quiet(quiet)
                quiet = min(2 * quiet, QUIET_MAX_S)
        if (over := self.gone()) is not None:
            return None if over.idle else over.why
        if ending == "idle":
            return None
        if ending == "deadline":
            return "the block has reached its deadline"
        if (up := self._time_up()) is not None:
            return f"the block has reached its {up[0]}"
        row = self._row()
        # (a node of a live job that names no end is believed, whatever was asked for: a cancel may never have come)
        if row.get("cancel_requested") and (ending is not None or row.get("state") not in JOB_LIVE):
            return _OUR_END
        return "the block's node program was ending then" if ending is not None else None

    async def _last_look(self, s: Sent, over: Gone | None) -> Result:
        """The result of a command whose block is over, or whose node does not know it: looked for from here on, first
        on the node (which may still answer), then in what the command left on the facility. Lost only when a look
        there that worked found nothing."""
        why = over.why if over is not None else "its node does not know the command any more"
        if over is not None and s.ticket is not None:
            try:
                ans = await node_job.poll(self._app, str(self.agent), s.ticket)
            except (node_job.NoAnswer, node_job.MailboxGone):
                ans = None
            if isinstance(ans, node_job.Answer) and ans.state != "running":
                return await self._whole(ans)
        if s.key is None:   # its session kept nothing of it: a batch's row is looked for by its batch
            raise CommandLost(f"the command did not finish: {why}. It may have run part of the way")
        failed = 0
        while True:
            try:
                with self._bound():
                    got = await self._left_behind(s)
            except node_job.NoAnswer as exc:
                failed += 1
                if self._let_go and failed >= LAST_LOOKS:
                    raise CommandLost(f"{why}, and what the command left could not be read ({exc})") from exc
                await asyncio.sleep(min(QUIET_S * 2 ** min(failed - 1, 8), QUIET_MAX_S))
                continue
            if isinstance(got, Result):
                return got
            raise CommandLost(f"the command did not finish: {why}. It may have run part of the way{got}")

    async def _left_behind(self, s: Sent) -> Result | str:
        """What the command left on the facility: its result, once its exit code is there; else words on what is."""
        if s.key is None:
            return ""
        path = str(self._row().get("script_path") or "")
        base = f"{posixpath.dirname(path)}/out/{s.task_id}" if path else ""
        where = session_shell.Session(s.session, self._app.scratch_root).quoted_state_dir()
        try:
            text = sched_channel._text(await sched_channel._login(self._app, _left_sh(where, s.key, base)))
        except Exception as exc:
            raise node_job.NoAnswer(stewards._why(exc)) from exc
        if "HPCB_LEFT_BEGIN" not in text or "HPCB_LEFT_END" not in text:
            raise node_job.NoAnswer("the login node did not answer the look for its result")
        files = {m[1]: {"path": base + (".err" if m[1] == "err" else ""), "size": int(m[2]), "sha256": m[3]}
                 for m in re.finditer(r"^HPCB_LEFT (out|err) (\d+) ([0-9a-f]{64})$", text, re.M)}
        rc = re.search(r"^HPCB_RC (\d+)$", text, re.M)
        if rc is None:
            return f": what it had printed is in {base} on the facility" if "out" in files else ""
        streams: dict[str, str] = {}
        for name, kept in files.items():
            try:
                streams[name] = await node_install.read_result(self._app, kept)
            except Exception as exc:
                raise node_job.NoAnswer(stewards._why(exc)) from exc
        if "out" not in streams:   # it ended, and the job was over before the node had copied its output
            tail = re.search(r"^HPCB_TAIL (\S+)$", text, re.M)
            streams["out"] = ("[hpc-bridge: only the end of this output was kept: the block ended with the command]\n"
                              + (row_engine.decode_b64(tail[1]) if tail else ""))
        return Result(int(rc[1]), streams["out"], streams.get("err", ""))

    # -- a command an earlier server sent --

    def find(self, *, session: str, key: str | None, task_id: str, ticket: str | None) -> Sent:
        """A command sent before this server started, looked for again: on its node, else in what it left."""
        s = Sent("", session=session, key=key, ceiling=0.0, task_id=task_id, ticket=ticket)
        s.asked = True
        if self._background("session-block-command", self._find(s), s.task_id) is None:
            s.fail(CommandLost(f"it was not looked for: {_CLOSING}"))
        return s

    async def _find(self, s: Sent) -> None:
        try:
            ans = await self._until_over(s, s.ticket) if s.ticket is not None and self.agent is not None else None
            if ans is not None:
                s.answer(await self._cut_words(s, await self._whole(ans)))
                return
            away = rests = 0
            while True:
                over = await self._word()
                # (asked before the look: a command that ends between the two has left its exit code)
                rests = rests + 1 if s.ticket is None and await self._rests(s.session) else 0
                try:
                    with self._bound():
                        got = await self._left_behind(s)
                    away = 0
                except node_job.NoAnswer as exc:
                    got, over, rests, away = "", None, 0, 0 if self._here() else away + 1
                    if away >= LAST_LOOKS:   # poll_task after a connect looks for it again
                        raise CommandLost(f"what the command left could not be read ({exc})") from exc
                if isinstance(got, Result):
                    s.answer(await self._cut_words(s, got))
                    return
                if over is not None:
                    raise CommandLost(f"the command did not finish: {over.why}. It may have run part of the way{got}")
                if rests >= LAST_LOOKS:   # its server ended before the node had it, or it was killed there
                    raise CommandLost("its node runs nothing in its session, and it left no exit code: it was never "
                                      f"started, or was stopped part of the way{got}")
                await asyncio.sleep(QUIET_MAX_S)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - said to whoever polls the command
            s.fail(exc)

    async def _rests(self, session: str) -> bool:
        """Whether the node says it runs nothing in `session` now. False where it did not say."""
        if self.agent is None or self.gone() is not None:
            return False
        try:
            got = await node_job.status(self._app, str(self.agent))
        except (node_job.NoAnswer, node_job.MailboxGone):
            return False
        return isinstance(got, node_job.NodeStatus) and got.holder == self.origin and not got.sessions.get(session)


def reached_late(app: AppCtx, driver: BlockDriver | None) -> str:
    """The commands that went to a block after its stop had looked at what runs there, in words for the stop's answer:
    its end may have cut them. "": none did."""
    names = []
    for s in driver.sent if isinstance(driver, NodeBlock) else ():
        if s.done() and (not s.asked if s.exception() is not None else s.result().returncode not in _SIGNALLED):
            continue   # it never started, or it ended by itself
        tid = next((t for t, h in app.tasks.items() if h.future is s), None)
        names.append(f"task {tid} (poll_task)" if tid is not None else
                     f"a command in session {s.session!r} (its own call answers for it)")
    if not names:
        return ""
    return (f" {' and '.join(names)} reached the block while it was being released, so the block's end may have cut "
            f"{'it' if len(names) == 1 else 'them'} part of the way.")


def _idle_s(app: AppCtx) -> int:
    """How long the lead waits without work before it ends the job: the session's idle window; 0: it never does."""
    return int(warmth._idle_window(app) or 0)


def _said(s: node_job.Stream, kept: Mapping[str, Any] | None) -> str:
    """One output as the agent is given it: marked where it is not all there is."""
    if s.whole:
        return s.text
    at = f"; the file is {kept['path']}" if kept and kept.get("path") else ""
    return f"[hpc-bridge: only the end of this output is here: {s.why}{at}]\n{s.text}"


def _left_sh(state_dir: str, key: str, base: str) -> str:
    """What a command left, in one login command: its exit code and the end of its output (`session_shell.wrap`), and
    the size and sha256 of its two output files. Each directory is listed first: a shared filesystem shows a file
    another node just wrote once its directory is read afresh."""
    d = f"{state_dir}/results/{key}"
    sha = "(sha256sum \"$f\" 2>/dev/null || shasum -a 256 \"$f\" 2>/dev/null) | cut -c1-64"
    out = "" if not base else (
        f"b={shlex.quote(base)}; ls \"$(dirname \"$b\")\" >/dev/null 2>&1; for w in out err; do "
        'f=$b; [ "$w" = err ] && f=$b.err; [ -f "$f" ] && '
        f"echo \"HPCB_LEFT $w $(wc -c < \"$f\" | tr -d ' ') $({sha})\"; done; ")
    return (f"echo HPCB_LEFT_BEGIN; ls {d} >/dev/null 2>&1; [ -f {d}/rc ] && echo \"HPCB_RC $(cat {d}/rc)\"; "
            f"[ -f {d}/tail ] && echo \"HPCB_TAIL $(base64 < {d}/tail | tr -d '\\n')\"; {out}echo HPCB_LEFT_END")


def earlier_command(app: AppCtx, task_id: str) -> tuple[Mapping[str, Any], NodeBlock, Sent] | str | None:
    """A command an earlier server sent to a node job, by its `poll_task` id: its record in the ledger
    (`Ledger.itask`), its block, and the command, looked for again (`NodeBlock.find`). Words, where this session is not
    on that block's endpoint: what to do first. None: it is no such command."""
    try:
        led = ledger_of(app)
    except LedgerError:
        return None
    t = led.itask(task_id)
    j = led.job(str(t["block_row"])) if t is not None and t.get("block_row") else None
    if t is None or j is None:
        return None
    if t.get("endpoint_id") != app.state.endpoint_id:
        e = led.envelope(str(j["envelope_id"])) or {}
        at = f"connect_facility({str(e['facility'])!r})" if e.get("facility") else "connect_facility"
        return (f"This command was sent to a block an earlier hpc-bridge session started, job "
                f"{j.get('native_id') or 'not known yet'}, on an endpoint this session has not reached yet: {at} "
                "first, then poll_task again.")
    now = app.shapes.get(DEFAULT_SHAPE)
    driver = now.block.driver if now is not None else None
    if not isinstance(driver, NodeBlock) or node_job.origin_of(driver._row()) != node_job.origin_of(j):
        driver = NodeBlock(app, str(j["id"]), {}, origin=node_job.origin_of(j))
        driver.let_go()
    return t, driver, driver.find(session=str(t["session_id"]), key=t.get("result_key"), task_id=task_id,
                                  ticket=t.get("ticket"))


# ---- the runner ------------------------------------------------------------------------------------------------------

class NodeRunner:
    """`block_runner.BlockRunner` on a node job: a view of its block, with no state but the check that is out."""

    kills_at_ceiling = True

    def __init__(self, block: NodeBlock, endpoint_id: str, *, walltime: float, timeout: float) -> None:
        self.block, self.endpoint_id, self.walltime, self.timeout = block, endpoint_id, walltime, timeout
        self._check: object | None = None

    def submit(self, command: str) -> Sent:
        """A command of hpc-bridge's own, in a node session of its own: it waits for no agent's command."""
        return self.block.send(command, session=f"one-{secrets.token_hex(6)}", key=None, ceiling=self.walltime)

    async def canary(self, timeout: float = 0.0) -> CanaryResult:
        got = self.block.answer()
        self._check = object() if got.error == "timeout" else None
        return got

    def pending_check(self) -> object | None:
        return self._check

    def holds_check(self, check: Any) -> bool:
        return check is not None and check is self._check

    def check_landed(self, check: Any) -> bool:
        return self.block.landed()

    async def look_check(self, check: Any) -> Look | None:
        await self.block.advance()
        return None

    def read_check(self, check: Any) -> CanaryResult | None:
        if not self.holds_check(check) or not self.block.landed():
            return None
        self._check = None
        return self.block.answer()

    async def look_up(self, fut: Any, *, force: bool = False) -> Look | None:
        """Nothing to add: each command's own task looks for its answer until there is one, or can be none."""
        return None

    def renew(self, why: str, fut: Any = None) -> None:
        """After a sleep of this machine (`warmth.note_wake`). For a command that failed (`fut`) there is nothing to do:
        the runner has no connection of its own, and the block's driver has asked the node and the scheduler."""
        if fut is None:
            self.block.woke()

    def close(self) -> None:
        """Nothing of its own to close, and the job is not its to end."""


# ---- the end ---------------------------------------------------------------------------------------------------------

class Standing(NamedTuple):
    """The session blocks on an endpoint that are node jobs and may still bill, as ledger rows."""

    ours: list[dict[str, Any]]     # this server's, whichever client's, and those of servers that are gone
    others: list[dict[str, Any]]   # another live server's: its own stop ends it


def standing(app: AppCtx, eid: str, drivers: Iterable[BlockDriver | None] = ()) -> Standing:
    """`drivers`: this session's blocks, whose rows count from the yes on, before their jobs have a mailbox."""
    led = ledger_if_any(app)
    got = Standing([], [])
    own = {d.row for d in drivers if isinstance(d, NodeBlock)}
    for j in led.jobs(states=JOB_LIVE) if led is not None else ():
        e = led.envelope(j["envelope_id"]) if led is not None and (is_node_job(j) or j["id"] in own) else None
        if e is None or (j.get("endpoint_id") or e.get("endpoint_id")) != eid:
            continue
        theirs = not is_ours(app, e.get("approved_by")) and governance._owner_alive(app, e)
        (got.others if theirs else got.ours).append(j)
    return got


async def read_others(app: AppCtx, eid: str) -> None:
    """The scheduler asked, once, about the blocks that other live sessions have on the endpoint: one whose job is over
    is none of `standing`'s any more. Its own session writes an end down only when it next reads, and the user may have
    ended the job by hand because that session cannot be reached. What could not be read stands as the ledger has it."""
    envs = sorted({str(j["envelope_id"]) for j in standing(app, eid).others})
    if not envs:
        return
    got = await governance.tick(app, envelope_ids=envs, within_s=governance.READ_SOON_S)

    def unknown(j: Mapping[str, Any]) -> bool:
        """The accounting read, and without this job (PBS without job history keeps nothing of an ended one), which the
        scheduler has shown before: one never seen may only just have been submitted."""
        r = got.readings.get(j["id"]) if got.ok else None
        return r is not None and r.source == "missing" and bool(j.get("metered_at") or j.get("live_seen_at"))

    if not (rows := [j for j in standing(app, eid).others if j.get("native_id") and unknown(j)]):
        return
    listed = None
    with contextlib.suppress(TimeoutError):
        async with asyncio.timeout(governance.READ_SOON_S):
            listed = await sched_jobs.listing(app, [str(j["native_id"]) for j in rows])
    if (led := ledger_if_any(app)) is not None:
        governance._end_unlisted(led, rows, listed)


async def running_on(app: AppCtx, j: Mapping[str, Any]) -> list[str] | None:
    """What the node of `j`'s job runs now, whoever sent it: the node's own name for each command, hpc-bridge's checks
    aside. None: the node did not say."""
    if not j.get("lead_agent"):   # it was never heard from, so it was never given anything
        return []
    try:
        got = await node_job.status(app, str(j["lead_agent"]))
    except node_job.MailboxGone:   # the node program is over, and it ends its commands first
        return []
    except node_job.NoAnswer:
        return None
    if not isinstance(got, node_job.NodeStatus) or got.holder != node_job.origin_of(j):
        return None
    return [t for name, tickets in got.sessions.items() if name != CHECK_SESSION for t in tickets]


async def still_running(app: AppCtx, rows: Iterable[Mapping[str, Any]]) -> list[tuple[str, str]]:
    """The commands the nodes of `rows` are running now, by their `poll_task` id, and the job each is on. A node that
    does not answer names none."""
    found: list[tuple[str, str]] = []
    for j in rows:
        if tickets := await running_on(app, j):
            led = ledger_of(app)
            block = [str(r["id"]) for r in rows_of(led, node_job.origin_of(j))]   # (each server recorded its own)
            found += [(str(t["task_id"]), str(j.get("native_id"))) for t in led.itasks_of(tickets, rows=block)]
    return found


@contextlib.contextmanager
def ending(app: AppCtx, driver: BlockDriver | None) -> Iterator[None]:
    """Around an end of the session's block, up to where the block is let go of. One that does not get there (its
    caller went, the cancel did not go) leaves the block in use (`NodeBlock.goes_on`)."""
    ours = [driver] if isinstance(driver, NodeBlock) else []
    for d in ours:
        d.ends += 1
    try:
        yield
    finally:
        for d in ours:
            d.ends -= 1
        rt = app.shapes.get(DEFAULT_SHAPE)
        if rt is not None and rt.block.driver is driver and isinstance(driver, NodeBlock):
            driver.goes_on()


async def release(app: AppCtx, rows: list[dict[str, Any]], drivers: Iterable[BlockDriver | None] = (), *,
                  within_s: float | None = None) -> Released:
    """End the node jobs of `rows`: one cancel, by their ids (by name where the submit's answer was lost), and the
    scheduler's listing until it has none of them, each asked in what is left of `within_s` (RELEASE_S unless told): a
    cancel with no answer by then may have gone. Their bills are read after it, in what is left too: one not read by
    then settles at a later reading. A submit that had no answer is over only
    where a reading found its job or settled that it made none (`governance.tick`): that a cancel by its name went, and
    that no such job is listed, does not say that none can come. Never under app.lock."""
    within_s = RELEASE_S if within_s is None else within_s
    led = ledger_of(app)
    ours = {j["id"] for j in rows}
    blocks = [d for d in drivers if isinstance(d, NodeBlock)]
    for j in rows:
        led.update_job(j["id"], cancel_requested=1)
    for d in blocks:
        d.let_go()
    if out := {d._task for d in blocks if d.row in ours and d._task is not None and not d._task.done()}:
        await asyncio.wait(out, timeout=within_s)

    def left() -> list[dict[str, Any]]:
        return [j for j in (led.job(i) for i in sorted(ours)) if j is not None and j["state"] in JOB_LIVE]

    end = time.monotonic() + within_s
    why = ""
    envs = sorted({str(j["envelope_id"]) for j in rows})

    async def read() -> None:
        await governance.tick(app, envelope_ids=envs, within_s=max(1.0, end - time.monotonic()))

    async def in_time(work: Coroutine[Any, Any, Any], otherwise: Any = None) -> Any:
        """`work` on the login channel, given up (it may have run) when the stop's own time is over. (Not `wait_for`:
        Python 3.11's drops a cancel that comes just as `work` ends, and a stop whose caller went then went on.)"""
        try:
            async with asyncio.timeout(max(0.1, end - time.monotonic())):
                return await work
        except TimeoutError:
            return otherwise

    for j in left():
        if j["state"] == "reserved" and j["id"] not in app.jobs_admitting:
            if j.get("script_path"):   # its server ended with the submit out: whether it went is not known
                led.update_job(j["id"], state="submit_unknown",
                               reason="its hpc-bridge session ended while the job was being submitted")
            else:   # its script is on its row before a submit goes, and none goes once its cancel is asked for
                led.drop_reservation(j["id"], reason="stopped before its job was submitted")
    if any(not j.get("native_id") and j["state"] == "submit_unknown" for j in left()):
        await read()   # found by its name, if the scheduler has it
    ids = [str(j["native_id"]) for j in left() if j.get("native_id")]
    names = [node_job.origin_of(j) for j in left() if not j.get("native_id")]
    said: sched_channel.Cancelled | None = None
    if ids or names:
        late = "the login node had not answered by the end of this stop's time"
        said = await in_time(sched_channel._scancel(app, ids, names=names, listing=True), sched_channel.Cancelled(
            text=late, error=late, unrun=late, maybe_sent=True))
        assert said is not None
        for d in blocks:
            if d.row in ours and (said.maybe_sent or (
                    said.error is None and d._row().get("native_id") not in said.failed)):
                d.cancel_sent = True
        if said.unrun is not None or said.error is not None:
            why = (f"the cancel may have gone ({said.unrun or said.error})" if said.maybe_sent else
                   f"the cancel did not go ({said.unrun or said.error})")
        else:
            listed = said.listed if ids else set()
            while True:
                if listed is not None:
                    governance._end_unlisted(led, left(), listed)
                if all(j.get("native_id") is None for j in left()) or time.monotonic() >= end:
                    break
                await asyncio.sleep(RELIST_EVERY_S)
                listed = await in_time(sched_jobs.listing(app, ids))
            if names:   # what the scheduler says of a job of that name after the cancel
                await read()
            if listed is None and ids:
                why = "the cancel went, and the scheduler's listing could not be read"
    still = left()
    if still and not why:
        why = "the cancel went, and the scheduler still lists the job"
        if said is not None and said.failed:
            why = f"the scheduler refused the cancel ({'; '.join(sorted(set(said.failed.values())))})"
        elif not any(j.get("native_id") for j in still):
            why = ("the job's submit had no answer: it was cancelled by its name, and whether there is, or still can "
                   "be, such a job is not known yet")
    await read()   # what they came to
    for i in ours:
        if (row := led.job(i)) is not None and (_never_a_job(row) or _perhaps_a_job(row)):
            await _end_unused(app, str(row["mailbox"]))
    return Released(ended=tuple(sorted(ours - {j["id"] for j in still})),
                    left=tuple(map(called, still)), why=why)


def called(j: Mapping[str, Any]) -> str:
    """The job as the scheduler knows it: its id, or its name where the submit's answer was lost."""
    return str(j.get("native_id") or f"hpcb-{node_job.origin_of(j)}")


async def end_switched(app: AppCtx) -> str:
    """End the jobs of the blocks that a switch of terms, or a batch's next block, let go of
    (`FacilityContext.leaving`), and say what became of them: "" when there is none.

    A job is cancelled only once its own node says that nothing runs there. Work may be on it that this session does not
    count: a command or a batch's row that an earlier server sent. Until then the job bills on, on its own row of the
    ledger; it stays in the list and is looked at again (`watch_leaving`). Never under app.lock."""
    if not app.leaving:
        return ""
    async with app.ending:
        return await _end_left(app)


async def _end_left(app: AppCtx) -> str:
    led, drivers, eid = ledger_of(app), list(app.leaving), app.state.endpoint_id

    def live() -> dict[str, dict[str, Any]]:   # (one that a later server counts now is that server's to end)
        return {d.row: j for d in drivers if (j := led.job(d.row)) is not None and j["state"] in JOB_LIVE}

    for d in drivers:
        d.let_go()
    asked = live()
    runs = dict(zip(asked, await asyncio.gather(*(running_on(app, j) for j in asked.values())), strict=True))
    for d in drivers:
        if d.row in runs and runs[d.row] is None and isinstance(d, NodeBlock):
            await d._word()   # a job that ran out answers nothing either
    idle = [d for d in drivers if runs.get(d.row) == []]
    freed = Released()
    if idle:
        freed = await release(app, [asked[d.row] for d in idle], idle, within_s=SWITCH_S)
    left = live()
    ended = {d.row for d in drivers} - set(left)
    if eid is not None:
        earlier.end_rows(app, eid, ended, "switch")
    app.leaving[:] = [d for d in app.leaving if d.row not in ended]   # (last: a call cut before it loses none)
    watch_leaving(app)

    def jobs(rows: Iterable[str]) -> str:
        return ", ".join(called(j) for i in rows if (j := led.job(i)) is not None)

    said = ""
    if gone := [i for i in freed.ended if asked[i].get("native_id") or (led.job(i) or {}).get("native_id")]:
        said += (f"The previous block was ended: its job {jobs(gone)} was cancelled, and the scheduler lists it no "
                 "more. ")
    elif freed.ended:
        said += "The previous block was given up before its job was submitted: nothing of it bills. "
    if freed.left:
        said += (f"The previous block may still bill: its job {', '.join(freed.left)} was to be cancelled, and "
                 f"{freed.why}. hpc-bridge tries again, and stop_endpoint ends it. ")
    if busy := [i for i in left if runs.get(i)]:
        said += (f"The previous block's job {jobs(busy)} still runs work that began before this session let go of it. "
                 "It bills until that is over; hpc-bridge ends it then. ")
    if silent := [i for i in left if runs.get(i) is None]:
        said += (f"The previous block may still bill: the node of its job {jobs(silent)} did not answer, so whether "
                 "work still runs there is not known. hpc-bridge asks again and ends the job once nothing does; "
                 "stop_endpoint ends it at once. ")
    return said


def leaving_note(app: AppCtx) -> str:
    """The blocks let go of whose jobs may still bill, for an answer that is not about them: "" when there is none."""
    if not app.leaving:
        return ""
    led = ledger_of(app)
    rows = [j for d in app.leaving if (j := led.job(d.row)) is not None and j["state"] in JOB_LIVE]
    if not rows:
        return ""
    jobs = ", ".join(map(called, rows))
    return (f" The previous block may still bill, job {jobs}: hpc-bridge ends it once its node says that nothing runs "
            "there.")


def watch_leaving(app: AppCtx) -> None:
    """The blocks let go of are looked at in the background until their jobs are over (`end_switched`): no call has to
    come for that. One such task for each facility. It has no end of its own where nobody can read the scheduler any
    more, so it is `standing`: `Core.obligations` counts the blocks themselves, for as long as they can run."""
    kind, here = "session-block-leaving", app.on(app.here)
    if app.leaving and not app.reconciler.running(kind, app.here.key):
        app.reconciler.start_or_none(kind, _watch_leaving(here), key=app.here.key,
                                     context=sched_channel.detached_context(), standing=True)


async def _watch_leaving(app: AppCtx) -> None:
    wait = LEAVING_EVERY_S
    while app.leaving:
        await asyncio.sleep(wait)
        before = len(app.leaving)
        try:
            with sched_channel.bound_call(app):
                await end_switched(app)
        except Exception as exc:  # noqa: BLE001 - a busy ledger, or no channel to the scheduler now: the next look
            print(f"hpc-bridge: the previous block was not looked at ({type(exc).__name__}: {exc})", file=sys.stderr)
        wait = LEAVING_EVERY_S if len(app.leaving) < before else min(2 * wait, LEAVING_MAX_S)
