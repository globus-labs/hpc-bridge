"""A swarm's nodes, over the exchange (swarm phase 3; vault `Planned/Agent swarms.md` §3–§9, §13 "Phase 3"): the
agents' calls on them and the owner's loop. The swarm's job on the scheduler is hpc_bridge.swarm_sched's.

What it is: the coordinator gives a node of the swarm's jobs to a worker with `assign_node` (a handle, `hnd-…`);
the worker runs commands there with `run_shell(node=…)`, polls long ones with `poll_task`, and gives the node back
with `cancel("hnd-…")`. A node given back stays in its job: free, still billed, given again later. The owner process
(one per swarm) renews the counterparts' leases on its tick; if renewals stop for the swarm's dead-man time, they end
the job themselves. `status("swm-…")` shows each node's billed node-hours as busy, held, free, starting or lost.
`cancel("swm-…")` drains or aborts its jobs (by swarm_sched's drain and `end_job`), `cancel("job-…")` one of them.

Two things are called a node. One is the machine: a node of one of the swarm's jobs, with one counterpart
(`Ledger.swarm_nodes`: its job, its index there), whose lease is renewed and whose silence is noticed. The other is
what an agent is given and told of: a slice of one (`Ledger.swarm_slices`), the whole of it unless its job cuts its
nodes. A slice has its holder's name at the counterpart, the handle's id: its holder's first command takes it over by
that name (`_take`), every call for it carries the name (`_named`), and the counterpart does nothing for a call that
names another holder than the slice has. So a give-back that comes late never reaches the next holder's commands.

Whatever is said here of the coordinator's calls holds for the lead that it named, too (`swarm.manages`): only the end
of the swarm itself is the coordinator's alone.

The pieces: the account (`accrue`); assignment and handles (`assign`, `node_shell`, `poll`, `release`);
`cancel_swarm`, `cancel_job`; `status`; the owner's `tick` (renewals — their answers are all it hears of the
counterparts —, the counterparts it has no id for, the account, takeover, the deadline, the coordinator-gone rule), on
any facility; `reconcile`; the loop that runs them (`ensure_loop`). The exchange is hpc_bridge.exchange's.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import math
import re
import secrets
import time
from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from typing import Any, Literal, NamedTuple
from weakref import WeakValueDictionary

from . import governance, ledger_session, live_work, meter, node_job, sched_channel, sched_jobs, scheduler_ops
from .agents import Agent
from .context import AppCtx
from .exchange import exchange_of
from .ledger import JOB_LIVE, Ledger, LedgerError
from .models import (
    BatchStatus,
    BlockLeft,
    CancelResult,
    NodeResult,
    ShellOutcome,
    SwarmNode,
    SwarmStatus,
    SwarmTerms,
    SwarmWorker,
)
from .notices.phrases import _wall_clock, unread_advice
from .swarm import manages
from .swarm_sched import (
    CALL_TIMEOUT_S,
    START_UP_WORDS,
    _add_nodes,
    _coordinator,
    _drain,
    _each,
    _finished,
    _grace,
    _job_info,
    _led,
    _login_run,
    _maybe,
    _native,
    _now,
    _owner_is_me,
    _past_its_life,
    _read_gone,
    _read_job,
    _record_task_id,
    _slice_said,
    _stop_step,
    _stop_steps,
    _submitting_here,
    _sweeping,
    _terms,
    _unconfirmed,
    _undecided_at_deadline,
    _work,
    call_node,
    deadline_of,
    end_job,
    end_mailboxes,
    first_job,
    look_at_drains,
    on_its_facility,
    reset_sessions,
    run_stops,
    settle_added,
    settle_claim,
    stopping,
    sweep,
    undecided_words,
    walltime_s,
)

RENEW_S = 60.0                    # the owner renews every counterpart's lease this often (its tick)
LOOP_S = RENEW_S                  # the owner's loop ticks this often (real time)
START_HEAR_S = 2.5                # …and between two ticks only listens this often for nodes that are starting: their
#                                   mailbox on the exchange, never a renewal nor the login node (`hear_starting`)
QUEUED_LONG_S = 600.0             # a swarm whose job has waited in the queue longer than this…
HEAR_SLOWLY_S = 30.0              # …is listened for only this often by the loop (`_queued_long`), until its job starts
HEAR_AGAIN_S = 2.0                # a swarm's mailbox read this recently is not read again for that, whoever asks
HEAR_WAIT_S = 4.0                 # what a `status` waits for such a read (which goes on after it)
READ_MAX_S = 60.0                 # one read of a swarm's mailbox, however long its messages keep coming
COORDINATOR_LAPSE_S = 900.0       # D14: the coordinator is gone after this long with no call…
ACTIVE_GRACE_S = 900.0            # …and a worker is active (D20) with a call this recent, or a command running
NODE_WAIT_S = 20.0                # a node command's sync-wait, well below a harness's 180 s per call
NODE_POLL_MAX_S = 60.0            # one poll_task of a node's command waits at most this (counterpart.POLL_MAX_S, the
#                                   node's own cap; a test keeps them equal): a longer wait is cut, and the answer says
#                                   so. Not imported from counterpart: the node program stays out of the server's
#                                   imports (its signal table names SIGUSR1, which Windows lacks).
SILENT_S = 3 * RENEW_S            # 3 missed renewals: a counterpart silent this long is `lost` (never `down`)
STALE_S = 3 * RENEW_S             # an owner whose heartbeat is this old, and whose process is gone, is taken over (at
#                                   once, where it is known to be gone: Ledger.take_swarm)
HANDLE = re.compile(r"^hnd-[0-9a-f]{12}$")
TASK = re.compile(r"^(hnd-[0-9a-f]{12})\.(\d+)$")


# ---- the account -----------------------------------------------------------------------------------------------------

def accrue(led: Ledger, sid: str, now: float) -> None:
    """Every billed node-second since the last look into exactly one bucket, by the node's state then: busy (a command
    running), held (assigned, nothing running), free, starting, lost (a refused node's too). From the scheduler's start
    of its job on. One transaction for the whole swarm (`Ledger.accrue_swarm`)."""
    led.accrue_swarm(sid, now)


def _hours(s: Any) -> float:
    return round(float(s or 0.0) / 3600.0, 6)


def silent_s(n: Mapping[str, Any]) -> float | None:
    """How long ago the counterpart of node `n` was last heard, in seconds, where it does not answer: a call to it — a
    renewal, or any agent's — got no answer, and none has since (`swarm_sched.call_node`), or it is `lost`. None for
    one that answers, and for one that is not up. Its age alone is no sign: a node that answers was heard over RENEW_S
    ago just before each renewal."""
    if n.get("state") != "lost" and (n.get("unanswered_at") is None
                                     or n.get("state") not in ("free", "assigned", "draining")):
        return None
    return round(max(0.0, _now() - float(n.get("last_seen") or n.get("unanswered_at") or _now())), 1)


def _node_info(n: dict[str, Any]) -> SwarmNode:
    return SwarmNode(node=int(n["slice_id"]), host=n.get("host"), job_id=n.get("job_id"),
                     slice=int(n["slice_idx"]) if int(n.get("slices") or 1) > 1 else None,
                     state=n["state"], reason=n.get("refused"), silent_s=silent_s(n),
                     worker=n.get("worker"), handle=n.get("handle"), busy_node_hours=_hours(n.get("busy_s")),
                     held_node_hours=_hours(n.get("held_s")), free_node_hours=_hours(n.get("free_s")),
                     starting_node_hours=_hours(n.get("starting_s")), lost_node_hours=_hours(n.get("lost_s")))


# ---- roles: who is calling -------------------------------------------------------------------------------------------

def touch(app: AppCtx, agent: Agent, row: dict[str, Any]) -> None:
    """The swarm's coordinator is there, or the lead that manages it for them: its nodes are not left for want of one
    (D14, `COORDINATOR_LAPSE_S`)."""
    if manages(agent, row):
        _led(app).update_swarm(row["id"], coordinator_call=_now())


def heard(app: AppCtx, agent: Agent, handle: str) -> None:
    """`agent` waits for a command on the node of `handle`. Its holder is there (`_active`), as a poll would say; the
    swarm's lead is there for the swarm (`touch`), and says nothing of the holder."""
    led = _led(app)
    h = led.swarm_handle(handle) or {}
    if agent.holds(h):
        led.update_swarm_handle(handle, last_call=_now())
    touch(app, agent, led.swarm(str(h.get("swarm_id"))) or {})


# ---- assignment ------------------------------------------------------------------------------------------------------

def _node_refusal(reason: str, notice: str, sid: str | None = None) -> NodeResult:
    return NodeResult(phase="refused", reason=reason, swarm_id=sid, notice=notice)


def _held_words(led: Ledger, sid: str) -> str:
    """Who has each node of the swarm, or its state; of a large one, how many are in each state."""
    of = led.swarm_slices(sid)
    if len(of) > INLINE:
        return _state_words(Counter(n["state"] for n in of))
    return "; ".join(f"node {n['slice_id']}: {n['worker'] or n['state']}" for n in of)


def _state_words(counts: Mapping[str, int]) -> str:
    """`12 busy, 3 ready, 1 lost`: how many nodes, or shares of nodes, are in each state that any is in."""
    return ", ".join(f"{counts[k]} {word}" for k, word in _STATE_WORDS.items() if counts.get(k))


# What a status calls each state (`SwarmStatus`'s counts)
_STATE_WORDS = {"assigned": "busy", "free": "ready", "starting": "starting", "draining": "draining", "lost": "lost",
                "refused": "refused", "ended": "ended"}


def _held_handles(led: Ledger, sid: str, held: list[dict[str, Any]]) -> tuple[str, str]:
    """The handles an agent holds, as a refusal for the per-agent max names them, and how to free the place of any
    whose node does not answer ("": they all do)."""
    said, gone = list[str](), list[str]()
    for h in held:
        n = led.swarm_slice(sid, int(h["idx"])) or {}
        if (s := silent_s(n)) is not None:
            gone.append(f"cancel(\"{h['handle']}\")")
        said.append(f"{h['handle']} (node {h['idx']}" + (
            "" if s is None else f": {'lost, ' if n['state'] == 'lost' else ''}not heard for {s:.0f} s") + ")")
    return ", ".join(said), "" if not gone else (
        " To free the place of one whose node does not answer, give it back: " + " or ".join(gone) + ".")


def _share_words(n: Mapping[str, Any]) -> str:
    """` (share 2 of the 4 of its node)`, where the swarm's nodes are cut."""
    of = int(n.get("slices") or 1)
    return f" (share {int(n['slice_idx']) + 1} of the {of} of its node)" if of > 1 else ""


async def assign(app: AppCtx, agent: Agent, swarm_id: str, worker: str) -> NodeResult:
    """assign_node: the coordinator, or the lead, gives any free node of the swarm's jobs to `worker` (a handle)."""
    ensure_loop(app)
    led = _led(app)
    row = led.swarm(swarm_id) if isinstance(swarm_id, str) else None
    if row is None:
        return _node_refusal("unknown_swarm", f"No swarm {swarm_id!r} in the ledger: open one with open_swarm.")
    if not manages(agent, row):
        return _node_refusal("swarm_worker", f"Refused: only the coordinator of {swarm_id} (the agent that asked for "
                                             "it), or the lead it named, gives its nodes out. Ask the coordinator.",
                             swarm_id)
    touch(app, agent, row)
    t = _terms(row)
    if row["state"] != "open":
        return _node_refusal("closed", f"Swarm {swarm_id} is {row['state']}: it gives out no node. Ask for a new one "
                                       "with open_swarm.", swarm_id)
    if not isinstance(worker, str) or not worker.strip() or len(worker) > 64:
        return _node_refusal("invalid", "worker is the worker's name (up to 64 characters).", swarm_id)
    if not row.get("job_id") or row["job_id"] == "submitting":
        return _node_refusal("closed", f"Swarm {swarm_id} has no job yet: collect it with open_swarm(swarm_id=…).",
                             swarm_id)
    accrue(led, swarm_id, _now())
    handle = f"hnd-{secrets.token_hex(6)}"
    got, data = led.assign_swarm_slice(swarm_id, worker.strip(), handle, per_agent=t.nodes_per_agent,
                                       agents=t.agents, now=_now())
    if got == "per_agent_max":   # every handle it holds, named (S2, 2026-12-18: with two a worker, it named one)
        held = list(data.get("held") or [data])
        named, free = _held_handles(led, swarm_id, held)
        n = led.swarm_slice(swarm_id, int(data["idx"]))
        return NodeResult(phase="refused", reason="per_agent_max", swarm_id=swarm_id, handle=data["handle"],
                          handles=[str(h["handle"]) for h in held], node=_node_info(n) if n else None,
                          notice=(f"{worker} already holds its {t.nodes_per_agent} node(s) (the per-agent max): "
                                  f"{named}. Nothing changed.{free}"))
    if got == "swarm_full":
        return NodeResult(phase="refused", reason="swarm_full", swarm_id=swarm_id, notice=(
            f"No node of {swarm_id} can be given to {worker} now ({t.agents} worker(s) at most, "
            f"{t.nodes_per_agent} node(s) each): {_held_words(led, swarm_id)}. Give one back with cancel(\"hnd-…\"), "
            "wait for a draining node, or "
            + (f"add nodes with open_swarm(swarm_id=\"{swarm_id}\", add_nodes=…)." if t.grows else
               "ask for a bigger swarm with open_swarm.")))
    return NodeResult(phase="assigned", swarm_id=swarm_id, handle=handle, node=_node_info(data), notice=(
        f"Node {data['slice_id']}{_share_words(data)} of {swarm_id} is {worker}'s: give {worker} its handle "
        f"{handle}. It runs commands there with run_shell(node=\"{handle}\", command=…) and gives it back with "
        f"cancel(\"{handle}\")."
        + (f" The swarm's job is not running yet: its commands answer cold_start until it does, and {START_UP_WORDS}."
           if data["state"] == "starting" else "")))


# ---- using a node ----------------------------------------------------------------------------------------------------

def _shell_refusal(reason: str, notice: str, *, block: str = "warm") -> ShellOutcome:
    return ShellOutcome(phase="refused", reason=reason, block_state=block, notice=notice)  # type: ignore[arg-type]


def _check_handle(app: AppCtx, agent: Agent, handle: str
                  ) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]] | ShellOutcome:
    """(the handle, its swarm, its node: `Ledger.swarm_slice`) when `agent` may use it now; else the refusal. One that
    is another agent's is refused as that first: what became of it, or of its swarm, is its own agent's to know."""
    led = _led(app)
    h = led.swarm_handle(handle) if HANDLE.match(str(handle or "")) else None
    if h is None:
        return _shell_refusal("unknown_node", f"No node handle {handle!r}: the coordinator gives one with "
                                              "assign_node.")
    if agent.grant is not None and not agent.grant.covers(h):
        return _shell_refusal("not_your_node", f"Node handle {handle} is none that this agent's token lets it use. Ask "
                                                "whoever started it.")
    if h.get("agent_id") not in (None, agent.name):
        return _anothers(handle, agent)
    row = led.swarm(h["swarm_id"]) or {}
    if row.get("state") in ("closing", "closed"):
        return _shell_refusal("swarm_closed", f"Swarm {h['swarm_id']} is {row.get('state')}: its nodes take no more "
                                              "commands.")
    if h.get("released_at") is not None:
        return _retired(h)
    if not agent.name:
        return _anothers(handle, agent)
    t = _terms(row)
    bound = led.bind_handle(handle, agent.name, per_agent=t.nodes_per_agent)
    if bound == "other":   # taken since it was read above
        return _anothers(handle, agent)
    if bound == "per_agent_max":
        named, free = _held_handles(led, h["swarm_id"], [x for x in led.swarm_handles(h["swarm_id"], live=True)
                                                         if x.get("agent_id") == agent.name])
        return _shell_refusal("per_agent_max", f"You already hold {t.nodes_per_agent} node(s) of {h['swarm_id']} "
                                                f"(the per-agent max): {named}. This handle stays free for another "
                                                f"worker.{free or ' Ask the coordinator.'}")
    if bound == "released":   # retired since it was read above
        return _retired(led.swarm_handle(handle) or h)
    led.update_swarm_handle(handle, last_call=_now())
    touch(app, agent, row)
    return h, row, led.swarm_slice(h["swarm_id"], int(h["idx"])) or {}


def _anothers(handle: str, agent: Agent) -> ShellOutcome:
    return _shell_refusal("not_your_node", f"Node handle {handle} is " + (
        "another agent's. Ask the coordinator for a node of your own (assign_node)." if agent.name else
        "a named agent's: this call names none. Ask the coordinator."))


def _retired(h: dict[str, Any]) -> ShellOutcome:
    """A retired handle's refusal, saying what retired it (`released_why`: given back by its worker or the coordinator,
    or drained or ended with the swarm)."""
    why = h.get("released_why") or "given back"
    return _shell_refusal("node_released", f"Node handle {h['handle']} is retired: {why}. It is no one's now. Ask the "
                                           "coordinator for a node (assign_node).")


def _cold(row: dict[str, Any], node: dict[str, Any], led: Ledger) -> ShellOutcome:
    j = led.job(str(node["job_id"])) if node else first_job(led, row)
    t = _terms(row)
    return ShellOutcome(phase="cold_start", block_state="cold", notice=(
        f"Nothing was sent: the swarm's job {_native(j) or '(being submitted)'} is not running yet "
        f"(queue {t.queue}), or this node's counterpart is not up: {START_UP_WORDS}. Call again shortly; "
        f"status(\"{row['id']}\") shows its nodes."))


def _outcome(got: dict[str, Any], handle: str) -> ShellOutcome:
    rc = got.get("rc")
    tail = str(got.get("tail") or "")
    if got.get("state") == "running":
        return ShellOutcome(phase="running", block_state="warm", task_id=f"{handle}.{got.get('ticket')}",
                            stdout=tail, notice=(f"Still running on the node: poll it with poll_task("
                                                 f"\"{handle}.{got.get('ticket')}\")."))
    note = "Its output is cut to its last part (cut at the start)." if got.get("truncated") else None
    return ShellOutcome(phase="complete", block_state="warm", exit_code=rc if rc is not None else -1, stdout=tail,
                        notice=note if got.get("state") != "killed" else "The command was killed (the node was "
                                                                          "given back or its swarm ended).")


def _no_answer(led: Ledger, row: dict[str, Any], node: dict[str, Any], handle: str, bound: float, exc: Exception, *,
               ticket: Any = None, sent: bool = True) -> ShellOutcome:
    """A node call that got no answer, saying only what is known: phase `no_answer` — the answer was missed and what
    the command did is unknown, never `failed` (the Aurora runs S1–S3: six polls under full CPU load went unanswered
    for 70 s, and the next poll found each command fine). With a ticket the command started there: poll it,
    never run it again. Without one it may or may not have run (a send can arrive while its answer is lost, a lost
    node's included): the same command again on this node is the same request, run once — anywhere else it could run
    twice. Its swarm closing or closed: nothing more runs there (a resend would be refused; a poll of a command that
    started there is still read while the swarm is closing, `_sent_while_closing`), and it says only that. Its
    counterpart unheard for SILENT_S: lost. The bound is the one waited; the exception is named even when it
    has no text (asyncio's TimeoutError has none). Not `sent`: the call was the node's hand-over (`_take`), and the
    command was never sent after it."""
    sid, idx = row["id"], int(node["slice_id"])
    now_row = led.swarm(sid) or row
    n = led.swarm_slice(sid, idx) or node
    why = str(exc) or type(exc).__name__
    said = (f"No answer from node {idx}'s counterpart within {bound:g} s ({why})." if sent else
            f"Node {idx} could not be made ready for its first command within {bound:g} s ({why}).")
    if now_row["state"] in ("closing", "closed"):
        return ShellOutcome(phase="no_answer", block_state="warm", notice=(
            f"{said} Its swarm is {now_row['state']} ({now_row.get('close_reason') or 'ending'}): its job has ended or "
            f"is ending, and nothing more runs there. status(\"{sid}\") shows the swarm."))
    if n.get("state") == "lost":
        known = (f" Its counterpart has not been heard for over {SILENT_S:g} s (lost): the node may be gone, or only "
                 "the way back from it.")
    else:
        known = ""
    if not sent:
        then = " Nothing was run: the command was not sent. " + ("Send it again." if not known else (
            f"Try again here later, or give the node back with cancel(\"{handle}\") and ask the coordinator for "
            "another: it can run there as well."))
    elif ticket is not None:
        then = (f" The command started there (ticket {ticket}): poll it with poll_task(\"{handle}.{ticket}\"); do not "
                "run it again.")
    else:
        then = (" The command may or may not have run: the same command sent again to this node is the same request "
                "and runs once; anywhere else it could run twice.")
    return ShellOutcome(phase="no_answer", block_state="warm",
                        notice=f"{said}{known}{then} status(\"{sid}\") shows the swarm.")


def _node_submit(command: str, *, inside_job: bool = True) -> str | None:
    """The scheduler submit (qsub, sbatch, salloc: by any path) a node's command runs, or None. Read only in command
    position, by run_shell's own lexer: past keywords, VAR=value and wrappers (`nohup`, `env`, `xargs`, …), inside
    command substitutions, `bash -c`, `eval`, `find -exec` and the bodies of the functions the command defines; never
    a name in an argument, a quoted string or a comment (`grep qsub log` runs). An `srun` step in the swarm's own job
    runs. A command named by a variable or a substitution (`$X a.sh`, `$(which qsub) a.sh`) is known only when it
    runs, so it is not seen here; nor is a submit inside a script the command runs. `inside_job=False`: read as on the
    login node, where an `srun` starts a job of its own."""
    sub = scheduler_ops._submission(command, inside_job=inside_job, bodies=True)
    return sub.command if sub is not None else None


class CommandUnread(Exception):
    """A command the swarm's guard could not read for a scheduler submit: refused at a swarm's door, never run unread
    (`hand_submit`). `advice`: what the agent can do — send it again after a reading that failed, or write it more
    simply when the reading cannot analyse it (sent again, it reads the same)."""

    def __init__(self, why: str, advice: str = "") -> None:
        super().__init__(why)
        self.advice = advice or unread_advice()


async def hand_submit(command: str, *, inside_job: bool) -> str | None:
    """The scheduler submit a command runs by hand, read as the node guard reads it (`_node_submit`): one reading for
    a node's command (`inside_job`) and for a login-node command at a billed call's door while a swarm is open
    (run_shell's login shape, login_shell: `calls._swarm_door`). Off the event loop. Only a swarm's doors read it, so
    a reading that fails — the executor shutting down, a lexer surprise — or cannot finish (`scheduler_ops.
    Unanalysable`: nested too deep to read, or commands a shell reads from a pipe) fails closed: it raises
    `CommandUnread`, and the door refuses the command, saying it could not be read (review round 2). Outside a swarm
    run_shell's own reading stands (`commands._detect_submission`, #176), where either reads as no submit."""
    try:
        return await asyncio.to_thread(_node_submit, command or "", inside_job=inside_job)
    except scheduler_ops.Unanalysable as exc:   # sent again it reads the same: the agent writes it more simply
        raise CommandUnread(str(exc), exc.advice) from exc
    except Exception as exc:   # whatever failed, the command was not read
        raise CommandUnread(f"{type(exc).__name__}: {exc}"[:200]) from exc


def _unread_words(exc: CommandUnread) -> str:
    return (f"hpc-bridge could not read the command to check it for a scheduler job submitted by hand ({exc}). A "
            f"swarm's node runs a command only once it is read. {exc.advice}")


# ---- whose a slice is, at its counterpart ----------------------------------------------------------------------------

class NotItsHolder(RuntimeError):
    """The counterpart has another holder for the slice than the caller's: nothing was done."""


def _named(n: Mapping[str, Any]) -> dict[str, Any]:
    """What a call for slice `n` says of it: which it is, and its holder's name as the ledger has it. No name for one
    that was never handed over by name (it was given out by 0.2.0 or earlier): the counterpart lets such a call in."""
    return {"slice": n["slice_idx"], **({"fence": n["fence"]} if n.get("fence") else {})}


async def _ask(app: AppCtx, n: Mapping[str, Any], action: str, **args: Any) -> dict[str, Any]:
    return await call_node(app, n, action, args)


def _done(got: dict[str, Any]) -> dict[str, Any]:
    """A counterpart's answer to what it did. One that refuses did not do it, and says nothing of what runs there:
    raised, as no answer is, so that nobody reads it as "nothing runs"."""
    if "refused" in got:
        raise RuntimeError(f"its counterpart refused: {got['refused']}")
    return got


async def _to_holder(app: AppCtx, n: Mapping[str, Any], action: str, still: Callable[[], bool],
                     **args: Any) -> dict[str, Any]:
    """`action` for slice `n`, by its holder's name (`_named`): done, or this raises. Where the counterpart has another
    name for it, the ledger missed a hand-over whose answer was lost: the name is read there and the call made once
    more, while `still` says that it is wanted. NotItsHolder: it is not, or the name changed again; nothing was done."""
    got = await _ask(app, n, action, **args, **_named(n))
    if got.get("refused") != "stale_fence":
        return _done(got)
    said = _slice_said(_done(await _ask(app, n, "status")), n["slice_idx"])
    if still():
        n = {**n, "fence": said.get("fence")}
        _led(app).update_swarm_slice(str(n["swarm_id"]), int(n["slice_id"]), fence=n["fence"])
        if n["fence"] and n["fence"] == args.get("next_fence"):   # the hand-over asked for is made already
            return dict(said)
        got = await _ask(app, n, action, **args, **_named(n))
        if got.get("refused") != "stale_fence":
            return _done(got)
    raise NotItsHolder("its counterpart has another holder for it")


_TAKING = "hand-over of a swarm's node"   # its kind among the server's background work (reconciler)


async def _take(app: AppCtx, h: dict[str, Any]) -> None:
    """The slice of handle `h` handed over to it at its counterpart, by the handle's name, before the first command it
    sends there: what an earlier holder left is killed and its files go (`reset` with `next_fence`), and the calls of
    that holder reach nothing any more. Once: the calls that come meanwhile wait for the same one, and a caller that is
    stopped does not stop it. Nothing to do for a handle that ran commands there under 0.2.0 or earlier: the slice is
    its own already, and a reset would end them. Raises where it is not known to be the handle's now."""
    led = _led(app)
    n = led.swarm_slice(str(h["swarm_id"]), int(h["idx"])) or {}
    if n.get("fence") == h["handle"] or led.ran_unnamed(h["handle"]):
        return
    on = next(iter(app.reconciler.running(_TAKING, h["handle"])), None)
    if on is None:
        async def take() -> Exception | None:
            try:
                await _to_holder(app, n, "reset", lambda: _holds(led, h), next_fence=h["handle"])
            except Exception as exc:  # noqa: BLE001 - not done, whatever the reason: each caller's to say
                return exc
            if _holds(led, h):
                led.update_swarm_slice(str(h["swarm_id"]), int(h["idx"]), fence=h["handle"])
            return None

        on = app.reconciler.start(_TAKING, take(), key=h["handle"], context=sched_channel.detached_context())
    if (failed := await asyncio.shield(on)) is not None:
        raise failed


async def node_shell(app: AppCtx, agent: Agent, handle: str, command: str, session_id: str, shape: str,
                     confirm_spend: bool, wait_s: float | None = None) -> ShellOutcome:
    """run_shell(node=…): the command on the node, through its counterpart (never a Compute task). `wait_s`: how long to
    wait for it before its task is handed back (None: NODE_WAIT_S), at most NODE_POLL_MAX_S: a longer wait is cut, and a
    `running` answer says so, as a poll's does."""
    from .context import DEFAULT_SHAPE
    from .counterpart import SESSION

    ensure_loop(app)
    if shape != DEFAULT_SHAPE or confirm_spend:
        return _shell_refusal("invalid", "A node command takes no shape and no confirm_spend: the node is the swarm's, "
                                         "its budget the one the user confirmed. Send node=… and command=… only.")
    if not SESSION.match(session_id or "default"):
        return _shell_refusal("invalid", f"session_id {session_id!r} is not a plain name (letters, digits, - and _; "
                                         "at most 64). Nothing was sent.")
    checked = _check_handle(app, agent, handle)
    if isinstance(checked, ShellOutcome):
        return checked
    h, row, node = checked
    led = _led(app)
    try:
        sub = await hand_submit(command, inside_job=True)
    except CommandUnread as exc:   # fails closed: a node runs a command only once it is read
        return _shell_refusal("node_submit", f"Refused, nothing was sent: {_unread_words(exc)}")
    if sub is not None:
        return _shell_refusal("node_submit", f"Refused, nothing was sent: the command runs `{sub}`, and a job "
                                             "submitted from a swarm's node is billed outside the swarm's budget. Ask "
                                             "the coordinator.")
    if node.get("state") == "refused":
        return _shell_refusal("node_refused", (
            f"Nothing was sent: node {node['slice_id']} could not start: {node.get('refused')}. It takes no command "
            f"for the rest of its job: give it back with cancel(\"{handle}\") and ask the coordinator for another."),
            block="cold")
    if node.get("state") in (None, "starting") or not node.get("counterpart"):
        return _cold(row, node, led)
    try:
        await _take(app, h)
    except Exception as exc:  # noqa: BLE001 - no answer, whatever the reason
        if not _holds(led, h):   # given back, or its job ended, meanwhile
            return _gone(led, h)
        return _no_answer(led, row, node, handle, CALL_TIMEOUT_S, exc, sent=False)
    if not _holds(led, h):
        return _gone(led, h)
    node = led.swarm_slice(row["id"], int(h["idx"])) or node
    session = session_id or "default"
    pending = led.pending_request(handle, session, command)
    request = pending["request"] if pending else secrets.token_hex(8)
    if pending is None:
        led.add_request(request, handle=handle, session=session, command=command, now=_now())
    asked = NODE_WAIT_S if wait_s is None else _bounded(wait_s)
    waited = asked if wait_s is None else min(asked, NODE_POLL_MAX_S)
    bound = CALL_TIMEOUT_S
    ticket = None
    try:
        got = await _run(app, node, {"session": session, "command": command, "request": request},
                         lambda: _holds(led, h))
        if got.get("refused") in _NOTHING_RAN:   # nothing ran, and nothing is pending
            led.update_request(request, returned=1)
            if got.get("ticket") is not None:   # of the command it is busy with, whose own answer may have been lost
                led.note_ticket(handle, session, str(got["ticket"]))
            return _nothing_ran(led, h, got, session)
        if "ticket" not in got:
            return _shell_refusal("swarm_closed" if "stopping" in str(got) else "invalid",
                                  f"The node refused the command: {got.get('refused')}")
        ticket = str(got["ticket"])
        led.update_request(request, ticket=ticket)
        led.update_swarm_nodes(row["id"], {(node["job_id"], node["node_idx"]): {"last_seen": _now()}})
        # it runs there from now on, whatever this call still waits for: a drain reads the count (`_at_work`)
        led.note_swarm_running(row["id"], int(node["slice_id"]), max(1, int(node.get("running") or 0)))
        bound = waited + CALL_TIMEOUT_S
        polled = await call_node(app, node, "poll", {"ticket": ticket, "wait_s": waited}, wait_s=waited)
    except Exception as exc:  # noqa: BLE001 - no answer, whatever the reason
        return _no_answer(led, row, node, handle, bound, exc, ticket=ticket)
    accrue(led, row["id"], _now())
    out = _outcome(polled, handle)
    if out.phase == "running" and asked > waited:
        out.notice = _cut_words(asked, waited, "one call for a swarm node's command") + f" {out.notice}"
    if pending is not None:
        out.notice = ("This is the same request as an earlier one whose outcome you have not had yet: it runs once, "
                      "and this answer is that run's (once you have its outcome, the same command again runs again)."
                      + (f" {out.notice}" if out.notice else ""))
    if out.phase == "complete":
        led.update_request(request, returned=1)
    _note_running(led, row, node, polled, out)
    return out


_CLEARING: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()   # by handle: held while `_run` clears


async def _run(app: AppCtx, node: dict[str, Any], args: dict[str, Any], still: Callable[[], bool]) -> dict[str, Any]:
    """`run` on slice `node`, by its holder's name. Where what the last holder left there is not gone yet
    (`not_cleared`), the slice is cleared again and the command sent once more: it ran nothing the first time. One
    command of the holder's does so at a time, and only where the slice is still not clear: the reset kills whatever
    runs there, and another of its commands may have started since. Nothing is sent once the handle was given back
    meanwhile (`still`), which is answered as the counterpart would for the next holder's slice."""
    async def run() -> dict[str, Any]:
        return await _ask(app, node, "run", **args, **_named(node)) if still() else {"refused": "stale_fence"}

    clearing = _CLEARING.setdefault(str(node["handle"]), asyncio.Lock())
    if not clearing.locked() and (got := await run()).get("refused") != "not_cleared":
        return got
    async with clearing:
        if (got := await run()).get("refused") == "not_cleared":
            await _ask(app, node, "reset", **_named(node))
            got = await run()
        return got


# a `run` that the counterpart refused with nothing run, which the same command sent again may find otherwise
_NOTHING_RAN = ("busy", "not_cleared", "stale_fence")


def _nothing_ran(led: Ledger, h: dict[str, Any], got: dict[str, Any], session: str) -> ShellOutcome:
    """What the agent is told of a command that `_NOTHING_RAN` says did not run."""
    if got["refused"] == "busy":   # as a block's session refuses it (#18)
        return _shell_refusal("busy_session", (
            f"Nothing was run: session {session!r} on this node still runs a command (poll_task(\"{h['handle']}."
            f"{got.get('ticket')}\")). Poll it, or run in another session_id: two commands can't share one "
            "session's cwd/env at once."))
    if not _holds(led, h):
        return _gone(led, h)
    return _shell_refusal("node_not_ready", (
        f"Nothing was run: node {h['idx']} still holds something of the agent that had it before, which is being ended "
        "(work there that cannot be read yet is never killed blind). Send the same command again in a few seconds; if "
        f"this goes on, give the node back with cancel(\"{h['handle']}\") and ask the coordinator for another."))


def _gone(led: Ledger, h: dict[str, Any]) -> ShellOutcome:
    """The refusal of a command whose handle was taken off its node while the call was on its way to it."""
    return _retired(led.swarm_handle(h["handle"]) or h)


def _bounded(wait: float | None) -> float:
    """A wait an agent asked for, as every poll bounds it: at most 600 s, NaN 0 (`max(0, min(nan, …))` is 0) — never a
    NaN or infinite timeout for the exchange call (review round 1 of 2816d9c)."""
    return max(0.0, min(float(wait or 0), 600.0))


def _cut_words(asked: float, waited: float, what: str) -> str:
    return f"Your wait of {asked:g} s was cut to {waited:g} s, the most {what} waits."


def _note_running(led: Ledger, row: dict[str, Any], node: dict[str, Any], got: dict[str, Any],
                  out: ShellOutcome) -> None:
    """The node's `running`: its counterpart's own count, every session's (one command ending never clears it while
    another runs: a drain reads it). A counterpart that sends no count (an earlier build's): at least 1 while this
    command runs; else the next renewal's count stands. Never on a node its swarm's end marked `ended`
    (`Ledger.note_swarm_running`)."""
    n = got.get("running", 1 if out.phase == "running" else None)
    if isinstance(n, int):
        led.note_swarm_running(row["id"], int(node["slice_id"]), n + int(got.get("unread") or 0))


async def poll(app: AppCtx, agent: Agent, task_id: str, wait: float) -> ShellOutcome:
    """poll_task("hnd-….n"): a node command's outcome, for the agent that holds the node alone, waiting at most
    NODE_POLL_MAX_S (the counterpart's own cap): a longer wait is cut, and a `running` answer says so (S0 and S1 of the
    Aurora scale scenarios: asked 90, back at 60.2, unsaid)."""
    ensure_loop(app)
    m = TASK.match(task_id or "")
    if m is None:
        return _shell_refusal("unknown_node", f"{task_id!r} is no node task.")
    handle, ticket, led = m.group(1), m.group(2), _led(app)
    if (agent.holds(led.swarm_handle(handle) or {})
            and (ended := _ended_with_its_job(led, handle, ticket, task_id)) is not None):
        return ended
    checked = _sent_while_closing(led, agent, handle, ticket) or _check_handle(app, agent, handle)
    if isinstance(checked, ShellOutcome):
        return checked
    _h, row, node = checked
    if (req := led.request_by_ticket(handle, ticket)) is None:   # the node's numbers go on from holder to holder
        return _shell_refusal("unknown_node", f"There is no task {task_id}: no command sent with {handle} has that "
                                              "number.")
    if not node.get("counterpart"):
        return _cold(row, node, led)
    asked = _bounded(wait)
    waited = min(asked, NODE_POLL_MAX_S)
    bound = waited + CALL_TIMEOUT_S
    try:
        got = await call_node(app, node, "poll", {"ticket": ticket, "wait_s": waited}, wait_s=waited)
    except Exception as exc:  # noqa: BLE001 - no answer, whatever the reason
        return _no_answer(led, row, node, handle, bound, exc, ticket=ticket)
    if "refused" in got:
        return _shell_refusal("unknown_node", f"The node does not know task {task_id}: {got['refused']}")
    accrue(led, row["id"], _now())
    out = _outcome(got, handle)
    if out.phase == "running" and asked > waited:
        out.notice = _cut_words(asked, waited, "one poll of a swarm node's command") + f" {out.notice}"
    if out.phase == "complete":
        led.update_request(req["request"], returned=1)
    _note_running(led, row, node, got, out)
    return out


async def look_at(app: AppCtx, node: dict[str, Any], ticket: str, wait: float) -> dict[str, Any]:
    """What `node`'s counterpart says of a command, waiting up to `wait` for its end: only looked at — its outcome is
    not taken as read by its agent, which `poll` does. Raises when it does not answer."""
    return await call_node(app, node, "poll", {"ticket": ticket, "wait_s": wait}, wait_s=wait)


def _sent_while_closing(led: Ledger, agent: Agent, handle: str, ticket: str
                        ) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]] | None:
    """A poll of the caller's own command, already sent, whose outcome has not reached it yet, while its swarm is
    closing, or its job is being ended (draining: it may still run): (the handle, its swarm, its node) — read, as a
    poll is no new command and D15's drain is "checkpoint, then end" (review of 2026-12-08: every poll was refused
    `swarm_closed`, so a command that ended in the grace could not be read while its node was up). None for anything
    else, which `_check_handle` decides: a new command on a closing swarm stays refused, and once its job has ended the
    command is `_ended_with_its_job`'s."""
    h = led.swarm_handle(handle)
    row = led.swarm(str(h["swarm_id"])) if h else None
    req = led.request_by_ticket(handle, ticket) if h else None
    ending = row is not None and (row["state"] == "closing" or (
        row["state"] == "open" and h is not None and stopping(led.job(str(h["job_id"])) or {})))
    if (h is None or row is None or not ending or req is None or req.get("returned")
            or not agent.holds(h)):
        return None
    return h, row, led.swarm_slice(row["id"], int(h["idx"])) or {}


def _ended_with_its_job(led: Ledger, handle: str, ticket: str, task_id: str) -> ShellOutcome | None:
    """A command whose swarm's job ended before its outcome reached its agent (settled with the job:
    `Ledger._end_nodes`): its poll says so — failed, no result, and none to come (its node went with the job). Nothing
    is asked of the node. None for any other command — one whose result reached its agent too, even as the job ended
    (a poll's `complete` answer racing the close): it was never lost."""
    req = led.request_by_ticket(handle, ticket)
    if req is None or req.get("ended_at") is None or req.get("returned"):
        return None
    h = led.swarm_handle(handle) or {}
    row = led.swarm(str(h.get("swarm_id") or "")) or {}
    native = _native(led.job(str(h.get("job_id") or "")))
    job = f"job {native}" if native else "job"
    return ShellOutcome(phase="failed", block_state="cold", notice=(
        f"Task {task_id} ended with swarm {row.get('id') or '?'}'s {job}: the job ended "
        f"({row.get('close_reason') or 'it is listed no more'}) before this command's outcome was read, so there is "
        "no result, and none can be read now (its node went with the job). What the command wrote to files is where "
        "it wrote it."))


# ---- giving a node back, and ending the swarm ------------------------------------------------------------------------

def _left(led: Ledger, row: dict[str, Any]) -> list[BlockLeft]:
    """The swarm's jobs that can still bill."""
    if first_job(led, row) is None:
        return []
    jobs = [j for j in led.swarm_jobs(row["id"], left=True) if _native(j)]
    how = f"cancel(\"{row['id']}\") ends the swarm's job"
    return [_job_left(j, how if len(jobs) == 1 else f"cancel(\"{j['id']}\") ends this job of the swarm, "
                                                    f"cancel(\"{row['id']}\") all of them") for j in jobs]


def _job_left(j: Mapping[str, Any], how: str) -> BlockLeft:
    return BlockLeft(job_id=str(j["native_id"]), bill_until=sched_jobs.job_bill_until(j.get("deadline")),
                     how_to_end=f"{how}; its walltime ends it at the latest")


async def release(app: AppCtx, agent: Agent, handle: str, mode: str) -> CancelResult:
    """cancel("hnd-…"): a node given back — its commands ended (drain: TERM, the grace, kill; abort: kill now), its
    handle retired, the node draining until nothing of it runs, then free (still billed: a node cannot leave its job;
    `_work`). The node is read again just before it
    is signalled, and nothing is sent once another give-back has taken the handle off it (`_end_its_commands`; the
    reviews of 2026-12-08: a slow give-back's TERM hit the command of the worker the node went to next). A give-back
    that finds its handle retired — before it starts, or on its way: another give-back, a close, the job's end —
    answers by the swarm's state (`_retired_answer`). A lead whose role was taken back while the node was asked, or
    whose token ended, sends nothing either, and is refused."""
    ensure_loop(app)
    led = _led(app)
    h = led.swarm_handle(handle) if HANDLE.match(handle or "") else None
    if h is None:
        return CancelResult(id=str(handle), status="refused", notice=(
            f"{handle!r} is not a node handle (hnd- and 12 hex digits; a task id hnd-….n is not one)."))
    row = led.swarm(h["swarm_id"]) or {}
    mine = agent.may_hold(h)
    if not manages(agent, row) and not mine:
        return CancelResult(id=handle, status="refused", notice=(
            f"Refused: node handle {handle} is another agent's; only its holder, the coordinator or its lead gives it "
            "back."))
    m: Literal["drain", "abort"] = "abort" if mode == "abort" else "drain"
    if h.get("released_at") is not None:
        return _retired_answer(led, handle, m)
    touch(app, agent, row)
    accrue(led, h["swarm_id"], _now())
    by = _manager_words(agent, row) if manages(agent, row) and h.get("agent_id") != agent.name else "its worker"
    node = led.swarm_slice(h["swarm_id"], int(h["idx"])) or {}

    def may() -> bool:   # (asked again once the node has answered)
        return _holds(led, h) and (mine or manages(agent, led.swarm(h["swarm_id"]) or {}))

    how, unsent = await _end_its_commands(app, led, h, node, m, may)
    if unsent and _holds(led, h):
        why = ("the lead's token was revoked or expired" if agent.grant is not None and agent.grant.over() else
               f"the coordinator of swarm {h['swarm_id']} took the lead's role back")
        return CancelResult(id=handle, status="refused", notice=(
            f"Refused, nothing was ended: {why} while node {h['idx']} was asked. {handle} stays with its worker."))
    draining = bool(how)
    if unsent or not led.release_swarm_handle(handle, why=f"given back by {by}", now=_now(),
                                              slice_state="draining" if draining else "free",
                                              running=1 if draining else 0):
        out = _retired_answer(led, handle, m)
        if unsent:
            out.notice = (f"Nothing was sent to node {h['idx']}: its handle was taken off it while this give-back "
                          f"waited, and it may be another worker's now. {out.notice}")
        return out
    left = _left(led, row)
    # worded as a node given back, never as the swarm `down` (S0–S2, 2026-12-18): the status is the handle's
    # a draining node is never said free: assign_node gives only a free node (review round 1 of #405)
    now = (f"draining in swarm {h['swarm_id']}: {_DRAINING_WHY[how].format(grace=int(_grace()))}. It is free to be "
           "given again once nothing of it runs" if draining else
           f"in swarm {h['swarm_id']}, never given again: it could not start" if node.get("state") == "refused" else
           f"free in swarm {h['swarm_id']}, and it can be given again with assign_node")
    return CancelResult(id=handle, status="draining" if draining else "down", mode=m, blocks_left=left,
                        node=int(h["idx"]), swarm_id=str(h["swarm_id"]), swarm_state="open", notice=(
        f"Node {h['idx']} given back ({handle}): {now}. It is {_still_billed(led, h)}. "
        f"`{'draining' if draining else 'down'}` is this node's handle, never the swarm: the swarm stays open."))


async def _end_its_commands(app: AppCtx, led: Ledger, h: dict[str, Any], node: dict[str, Any],
                            mode: Literal["drain", "abort"], may: Callable[[], bool]) -> tuple[str, bool]:
    """A give-back's one signal to its node: abort — `reset` (its commands killed now); drain — TERM when something
    runs (killed after the grace), else `reset`. `may` is asked again just before it is sent, and nothing is sent
    once it says no: another give-back took the handle off the node, which may be the next worker's (the reviews of
    2026-12-08), or the caller may give it back no more. What is sent names its holder (`_to_holder`), so one that
    arrives after the node was handed on does nothing there. (Why the node is left draining, "" when it is not:
    "term" — TERM sent; "left" — a reset left work the node could not read in time, which it never kills blind
    (`_work`); "silent" — no answer, or one that it could not be done. Unsent: the node left this give-back
    meanwhile, and nothing was done to it.)"""
    if not node.get("counterpart") or node.get("state") in ("starting", "ended"):
        return "", False
    if node.get("fence") != h["handle"] and not led.ran_unnamed(h["handle"]):
        return "", False   # it ran nothing there: the slice was never handed over to it (`_take`)
    at, sent = int(node["slice_idx"]), False
    try:
        running = 0 if mode == "abort" else _work(_done(await _ask(app, node, "status")), at)
        if not may():
            return "", True
        sent = True
        if running > 0:
            await _to_holder(app, node, "signal", may, sig="TERM")
            return "term", False
        return ("left" if _work(await _to_holder(app, node, "reset", may), at) else ""), False
    except Exception as exc:  # noqa: BLE001 - not known to be done, whatever the reason
        return "silent", (not sent or isinstance(exc, NotItsHolder)) and not may()


# Why a node given back is left draining, as its answer says it: from what was actually sent (review round 2 of #405)
_DRAINING_WHY = {
    "term": "its commands got TERM, and what still runs after the grace ({grace} s) is killed",
    "left": "its commands were killed, but work the node could not read in time is left, never killed blind: it is "
            "ended once it can be read, or with the swarm",
    "silent": "its node did not say that they ended, so its commands may still run; hpc-bridge tries again to end them "
              "after the grace ({grace} s)",
}


def _holds(led: Ledger, h: dict[str, Any]) -> bool:
    """Whether handle `h` is still its node's (a give-back, a close and its job's end take it off, and retire it)."""
    now = led.swarm_handle(h["handle"])
    return now is not None and now.get("released_at") is None


def _still_billed(led: Ledger, h: dict[str, Any]) -> str:
    """The job that handle `h`'s node bills with, as an answer says it."""
    native = _native(led.job(str(h.get("job_id") or "")))
    return f"still billed with its job{f' {native}' if native else ''} until that job ends"


def _retired_answer(led: Ledger, handle: str, mode: Literal["drain", "abort"]) -> CancelResult:
    """A give-back's answer when its handle is already retired — by another give-back, a close, the job's end; before
    it started, or while the node was asked. One switch on the swarm's state (the reviews of 2026-12-08: a give-back
    in a closing swarm answered `down` with nothing left while its job billed).
    Nothing more is recorded here. open: already given back, the node still billed as part of the job — as a fresh
    give-back says —, and never that the swarm's job is being ended (review round 2); closing: `draining`, the job in
    `blocks_left`, being ended; closed: `down`, nothing of it bills. Never that the node can be given again."""
    h = led.swarm_handle(handle) or {}
    row = led.swarm(str(h.get("swarm_id") or "")) or {}
    sid, state, why = row.get("id") or "?", row.get("state") or "closed", h.get("released_why") or "retired"
    reason = row.get("close_reason") or "ending"
    which: dict[str, Any] = {"node": int(h["idx"]) if h.get("idx") is not None else None,
                             "swarm_id": row.get("id"), "swarm_state": state if state != "requested" else None}
    if state == "closed":
        return CancelResult(id=handle, status="down", mode=mode, **which, notice=(
            f"Node handle {handle} is retired ({why}): swarm {sid} is closed ({reason}), and nothing of it bills."))
    left = _left(led, row)
    if state == "open":
        # never "free": since, the node may be draining or another worker's (review round 1 of #405)
        return CancelResult(id=handle, status="down", mode=mode, blocks_left=left, **which, notice=(
            f"Node {h.get('idx')} was already given back ({handle}: {why}). It stays in swarm {sid}, "
            f"{_still_billed(led, h)}; status(\"{sid}\") shows what it is doing now. `down` is this node's handle, "
            "never the swarm: the swarm stays open."))
    return CancelResult(id=handle, status="draining", mode=mode, blocks_left=left, **which, notice=(
        f"Node handle {handle} is retired ({why}): swarm {sid} is {state} ({reason}), and its job is being ended; "
        f"status(\"{sid}\") shows it."))


def _drain_ends() -> str:
    return f"as soon as none of them runs any more, after the grace ({int(_grace())} s) at the latest"


async def cancel_swarm(app: AppCtx, agent: Agent, swarm_id: str, mode: str) -> CancelResult:
    """cancel("swm-…"): the coordinator ends its swarm. abort: `qdel` each of its jobs now; drain: TERM every command,
    then each job's lead exits once none of them runs any more, or after the grace. `down` once the scheduler lists none
    of them."""
    from . import swarm as swarm_mod

    ensure_loop(app)
    led = _led(app)
    row = led.swarm(swarm_id) if swarm_mod.SWARM_ID.match(swarm_id or "") else None
    if row is None:
        return CancelResult(id=str(swarm_id), status="refused", notice=f"No swarm {swarm_id!r} in the ledger.")
    if _coordinator(row) != agent.name:
        return CancelResult(id=swarm_id, status="refused", notice=(
            f"Refused: only the coordinator of {swarm_id} (the agent that asked for it) ends it with cancel. The user "
            f"can, with `hpc-bridge close {swarm_id}` in their own terminal."))
    touch(app, agent, row)
    app.swarms.pop(swarm_id, None)
    m: Literal["drain", "abort"] = "abort" if mode == "abort" else "drain"
    if row["state"] == "closed":   # (one whose submit is undecided: its job may be out there, its worst case held)
        tail = undecided_words(led, row) or "nothing of it bills"
        return CancelResult(id=swarm_id, status="down", mode=m, notice=f"Swarm {swarm_id} is closed; {tail}.")
    if not row.get("job_id"):
        led.close_swarm(swarm_id, reason="closed by its coordinator (cancel)")
        return CancelResult(id=swarm_id, status="down", mode=m, notice=(
            f"Swarm {swarm_id} is closed: nothing of it was submitted, and the other agents are no longer refused."))
    if row["job_id"] == "submitting":
        led.close_swarm(swarm_id, reason="cancelled by its coordinator while its job was submitted",   # qdel_due
                        now=_now())
        return CancelResult(id=swarm_id, status="draining", mode=m, notice=(
            f"Swarm {swarm_id}'s job is being submitted right now: it is cancelled as soon as its id is known. Call "
            f"cancel(\"{swarm_id}\") again: `down` once the scheduler lists nothing of it."))
    if row["state"] == "open" and m == "drain":
        lost = " but those that are lost" if led.swarm_slice_states(swarm_id).get("lost") else ""
        await _drain(app, row, "drained by its coordinator (cancel)")
        now_row = led.swarm(swarm_id) or row
        if now_row["state"] == "closed":
            return CancelResult(id=swarm_id, status="down", mode=m, notice=(
                f"Swarm {swarm_id} is closed: nothing was running on its nodes{lost}, so its job ended at once, and "
                "the scheduler lists it no more. Nothing of it bills."))
        if not any(j.get("stop") == "draining" for j in led.swarm_jobs(swarm_id, left=True)):
            return CancelResult(id=swarm_id, status="draining", mode=m, blocks_left=_left(led, row), notice=(
                f"Swarm {swarm_id} admits nothing more; nothing was running on its nodes{lost}, so its job is being "
                f"ended at once (by its id). Call cancel(\"{swarm_id}\") again: `down` once the scheduler lists it no "
                "more."))
        return CancelResult(id=swarm_id, status="draining", mode=m, blocks_left=_left(led, row), notice=(
            f"Swarm {swarm_id} admits nothing more; its nodes' commands got TERM, and its job ends {_drain_ends()}. "
            f"Call cancel(\"{swarm_id}\") again: `down` once the scheduler lists it no more."))
    line = ""
    if m == "abort":       # the qdel goes until it was sent with evidence (end_job knows), then each call reads
        line = await end_job(app, swarm_id, "aborted by its coordinator (cancel)")
    else:
        await _stop_steps(app, row, led.swarm_jobs(swarm_id, left=True))
        await _read_gone(app, led.swarm(swarm_id) or row)
    row = led.swarm(swarm_id) or row
    if row["state"] == "closed":
        return CancelResult(id=swarm_id, status="down", mode=m, notice=(
            f"Swarm {swarm_id} is closed: {(line + ', and ') if line else ''}the scheduler lists its job no more. "
            "Nothing of it bills."))
    return CancelResult(id=swarm_id, status="draining", mode=m, blocks_left=_left(led, row), notice=(
        f"Swarm {swarm_id} is closing{(': ' + line) if line else ''}. Call cancel(\"{swarm_id}\") again: `down` "
        "once the scheduler lists its job no more."))


def _manager_words(agent: Agent, row: dict[str, Any]) -> str:
    return "the coordinator" if agent.name == _coordinator(row) else "the coordinator's lead"


def of_its_swarm(app: AppCtx, agent: Agent, job_id: str) -> bool:
    """Whether `job_id` is a job of a swarm that `agent` manages: its to end (`cancel_job`)."""
    led = ledger_session.ledger_if_any(app)
    row = led.swarm_of_job(job_id) if led is not None else None
    return row is not None and manages(agent, row)


async def cancel_job(app: AppCtx, agent: Agent, job_id: str, mode: str) -> CancelResult:
    """cancel("job-…"), a job of a swarm, by the swarm's coordinator or lead (`of_its_swarm`): that job is ended as a
    swarm is — drain: TERM, then its first node's program exits, once nothing runs or after the grace; abort: `qdel`
    now — and the handles on its nodes are retired. The swarm stays open with its other jobs, whose nodes and handles
    nothing touches. Its last job is the swarm's end (`cancel_swarm`), which is the coordinator's alone: a lead is
    refused where no other job that the scheduler has goes on (`Ledger.stop_swarm_job` decides, in the transaction that
    ends the job)."""
    ensure_loop(app)
    led = _led(app)
    row, j = led.swarm_of_job(job_id), led.job(job_id)
    assert row is not None and j is not None, "a job of the caller's swarm"
    sid = str(row["id"])
    m: Literal["drain", "abort"] = "abort" if mode == "abort" else "drain"
    left = led.swarm_jobs(sid, left=True)
    if job_id not in {x["id"] for x in left}:
        return CancelResult(id=job_id, status="down", mode=m, notice=(
            f"Job {job_id} of swarm {sid} has ended ({j.get('sched_state') or j.get('state')}): nothing of it runs."))
    by_lead = agent.name != _coordinator(row)

    async def with_the_swarm() -> CancelResult:
        if by_lead:
            return CancelResult(id=job_id, status="refused", mode=m, notice=(
                f"Refused, nothing was ended: no other job of swarm {sid} that the scheduler has goes on, so the swarm "
                f"would end with job {job_id}, and only its coordinator ends it. Ask the coordinator for "
                f"cancel(\"{sid}\"), or add a job first."))
        out = await cancel_swarm(app, agent, sid, m)
        out.id, out.notice = job_id, f"Job {job_id} is what is left of swarm {sid}, which ends with it. {out.notice}"
        return out

    if row["state"] != "open" or (not by_lead and not any(x["id"] != job_id and not stopping(x) for x in left)):
        return await with_the_swarm()
    touch(app, agent, row)
    accrue(led, sid, _now())
    held = [h["handle"] for h in led.swarm_handles(sid, live=True) if h["job_id"] == job_id]
    if (not stopping(j) or (m == "abort" and j.get("stop") not in ("qdel_due", "qdel_sent"))) and (   # (once)
            not led.stop_swarm_job(sid, job_id, why=f"its job was cancelled by {_manager_words(agent, row)}",
                                   drain=m == "drain", now=_now(), submitted=by_lead)):
        return await with_the_swarm()
    line = await _stop_step(app, row, led.job(job_id) or j)
    if not line:   # (else its listing was read just now, with its qdel)
        await _read_gone(app, row, only=job_id)
    over = job_id not in {x["id"] for x in led.swarm_jobs(sid, left=True)}
    now = led.job(job_id) or j
    what = (f"Job {job_id} of swarm {sid} ({_native(now) or 'its submit not answered yet'}) "
            + ("has ended: the scheduler lists it no more" if over else
               f"is being ended{(': ' + line) if line else ''}") + (
                f". Its nodes' commands got TERM, and it ends {_drain_ends()}"
                if now.get("stop") == "draining" and not over else ""))
    return CancelResult(
        id=job_id, status="down" if over else "draining", mode=m,
        blocks_left=[_job_left(now, f"cancel(\"{job_id}\") is ending it")] if _native(now) and not over else [],
        notice=(f"{what}. " + (f"The handles on its nodes are retired ({', '.join(held)}). " if held else "")
                + f"Swarm {sid} stays open, its other jobs and their nodes as they were."
                + ("" if over else f" Call cancel(\"{job_id}\") again: `down` once the scheduler lists it no more.")))


# ---- status ----------------------------------------------------------------------------------------------------------

PHASES = {"requested": "waiting", "open": "open", "closing": "draining", "closed": "closed"}   # by its record's state


DETAILS = ("summary", "nodes")   # (and "services": hpc_bridge.services answers that one)
INLINE = 16   # a swarm's nodes and workers are listed whole in its summary up to so many, as are those in trouble
PAGE_MAX = 200


async def status(app: AppCtx, agent: Agent, swarm_id: str, detail: str = "summary", offset: int = 0,
                 limit: int = 50) -> BatchStatus:
    """What a swarm is doing, from the ledger: how many of its nodes are in each state, its jobs, and what is wrong. Its
    nodes and workers one by one only where they are few, or a page of them (`detail="nodes"`). A worker sees its own
    nodes, always, and none of the others', nor the swarm's budget. While nodes of it are starting their mailbox is read
    first, for at most HEAR_WAIT_S (`hear_starting`), so one that came up just now is there."""
    ensure_loop(app)
    led = _led(app)
    row = led.swarm(swarm_id)
    if detail not in DETAILS:
        return BatchStatus(kind="swarm", phase="refused", reason="bad_detail", notice=(
            "Nothing was read: a swarm's detail is \"summary\", \"nodes\" (its nodes and workers one by one, a page "
            f"at a time) or \"services\", not {str(detail)[:40]!r}."))
    if row is None:
        return BatchStatus(kind="swarm", phase="refused", reason="unknown_swarm",
                           notice=f"No swarm {swarm_id!r} in the ledger.")
    touch(app, agent, row)
    await hear_starting(app, swarm_id, wait_s=HEAR_WAIT_S)
    accrue(led, swarm_id, _now())
    row = led.swarm(swarm_id) or row
    t = _terms(row)
    coord = manages(agent, row)
    every = nodes = led.swarm_slices(swarm_id)
    handles = led.swarm_handles(swarm_id)
    if not coord:
        mine = {h["handle"] for h in handles if agent.holds(h)}
        nodes = [n for n in nodes if n.get("handle") in mine]
    jobs = led.swarm_jobs(swarm_id) if first_job(led, row) is not None else []
    now = _now()   # one instant for its bill, its jobs' and its envelope's (one figure: governance.row_billed)
    bill = _bill(jobs, now)
    billed = bill.total
    workers: dict[str, SwarmWorker] = {}
    for h in handles:
        if not coord and not agent.holds(h):
            continue
        w = workers.setdefault(h["worker"], SwarmWorker(worker=h["worker"]))
        if h.get("released_at") is None:
            w.nodes.append(int(h["idx"]))
        w.busy_node_hours = round(w.busy_node_hours + _hours(h.get("busy_s")), 6)
        w.held_node_hours = round(w.held_node_hours + _hours(h.get("held_s")), 6)
    env = led.envelope(row["envelope_id"]) if row.get("envelope_id") else None
    deadline = deadline_of(led, row)
    offset, limit = (max(0, int(offset)), max(1, min(int(limit), PAGE_MAX))) if detail == "nodes" else (0, INLINE)
    whole = len(every) <= INLINE or not coord   # its summary lists the nodes; and the workers, where those are few too
    ends = [offset + limit if detail == "nodes" else None if listed else 0
            for listed in (whole, whole and (len(workers) <= INLINE or not coord))]
    shown, them = nodes[offset:ends[0]], list(workers.values())[offset:ends[1]]
    states = Counter(n["state"] for n in every)
    bad = [n for n in nodes if n["state"] in ("lost", "refused")]
    silent = [n for n in nodes if n["state"] != "lost" and silent_s(n) is not None]
    sw = SwarmStatus(swarm_id=swarm_id, state=row["state"], job=_job_info(led, row, now),
                     jobs=[governance.job_info(j, now=now) for j in _jobs_shown(jobs)],
                     nodes_total=len({(n["job_id"], n["node_idx"]) for n in every}), slices_total=len(every),
                     ready=states["free"], busy=states["assigned"], starting=states["starting"],
                     draining=states["draining"], silent=len(silent), lost=states["lost"], refused=states["refused"],
                     ended=states["ended"], lead=row.get("lead_label"),
                     anomalies=[_node_info(n) for n in [*bad, *silent][:INLINE]],
                     nodes=[_node_info(n) for n in shown], nodes_omitted=len(every) - len(shown),
                     workers=them, workers_omitted=len(workers) - len(them),
                     billed_node_hours=(round(billed, 6) if billed is not None else None) if coord else round(sum(
                         _node_info(n).busy_node_hours + _node_info(n).held_node_hours for n in nodes), 6),
                     clock_node_hours=_r6(bill.clock) if coord else None,
                     accounting_node_hours=_r6(bill.reading) if coord else None,
                     accounting_read_at=bill.read_at if coord else None,
                     dead_man_minutes=t.dead_man_minutes, deadline_at=deadline,
                     billed_basis=bill.basis if coord else None)  # type: ignore[arg-type]
    queued = _queued_words(row, jobs, deadline)
    page: dict[str, Any] = {} if detail != "nodes" else {
        "offset": offset, "total": len(nodes),
        "next_offset": offset + limit if offset + limit < max(len(nodes), len(workers)) else None}
    return BatchStatus(kind="swarm", phase=PHASES[row["state"]], swarm=sw, **page,  # type: ignore[arg-type]
                       envelope=governance.envelope_info(app, env, now=now) if env and coord else None, notice=(
                           f"Swarm {swarm_id}: {row['state']}; {_size_words(sw, detail == 'nodes')}"
                           + _bill_words(bill, jobs, env)
                           + _jobs_words(jobs)
                           + queued
                           + (f" Closed: {row.get('close_reason')}." if row["state"] == "closed" else "")
                           + (f" Its mailbox on the exchange ({row['mailbox']}) is not removed yet: it holds nothing "
                              "that bills." if row["state"] == "closed" and row.get("mailbox") else "")
                           + _refused_words(bad)
                           + _silent_words(silent)
                           + _unheard_words(row, _renewed(led, swarm_id)[1], t) if coord else
                           f"Swarm {swarm_id}: your node(s) only.{queued}{_silent_words(silent)}"))


def _size_words(sw: SwarmStatus, a_page: bool) -> str:
    """What the swarm has: `40 nodes, 160 shares of them: 150 busy, 10 ready; `, and where what a summary leaves out is
    listed."""
    if not sw.slices_total:
        return "no nodes yet; "
    cut = f", {sw.slices_total} shares of them" if sw.slices_total != sw.nodes_total else ""
    states = _state_words({k: getattr(sw, word) for k, word in _STATE_WORDS.items()})
    where = "" if a_page or not (sw.nodes_omitted or sw.workers_omitted) else (
        f"{'' if sw.nodes_omitted else f', {sw.workers_omitted} workers'} "
        f"(listed by status(\"{sw.swarm_id}\", detail=\"nodes\"))")
    return f"{sw.nodes_total} node{'' if sw.nodes_total == 1 else 's'}{cut}: {states}{where}; "


def _jobs_shown(jobs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The jobs of a swarm that its status names: those that are not over, and the last INLINE that are."""
    over = [j["id"] for j in jobs if j.get("ended_at")]
    left_out = set(over[:-INLINE])
    return [j for j in jobs if j["id"] not in left_out]


def _r6(v: float | None) -> float | None:
    return round(v, 6) if v is not None else None


class Bill(NamedTuple):
    """What a swarm's jobs have billed, in node-hours (`_bill`): `total` (never below what they have run; None: not
    known yet), and the two figures it comes from, each with its source — `clock` (their nodes × the time since the
    scheduler's start, to their walltime, at least the queue's minimum: None before a start was read, or once they
    ended) and `reading` (the scheduler's accounting as the meter last read it, `read_at`: None before it was read) —
    and `basis`, which of them `total` is (meter.billed's: scheduler, clock or worst_case), and `units`: `total` in
    their own unit, the figure its envelope's `spent` counts (None: not known, or what the job was `charged`)."""

    total: float | None
    clock: float | None = None
    reading: float | None = None
    read_at: float | None = None
    basis: str = meter.SCHEDULER
    units: float | None = None


def _bill(jobs: list[dict[str, Any]], now: float) -> Bill:
    """What the swarm's jobs have billed together: each by its own figure (`_job_bill`). One that is not known yet
    leaves the total so; of several, the figures' read time is the oldest, and the basis the least certain."""
    bills = [_job_bill(j, now) for j in jobs]
    if len(bills) < 2:
        return bills[0] if bills else Bill(0.0)

    def of(known: list[float | None], *, every: bool = False) -> float | None:
        got = [v for v in known if v is not None]
        return sum(got) if got and (len(got) == len(known) or not every) else None

    sure = (meter.WORST_CASE, meter.CLOCK, meter.SCHEDULER)
    return Bill(of([b.total for b in bills], every=True), of([b.clock for b in bills]), of([b.reading for b in bills]),
                min((b.read_at for b in bills if b.read_at is not None), default=None),
                min((b.basis for b in bills), key=sure.index), of([b.units for b in bills], every=True))


def _job_bill(job: dict[str, Any], now: float) -> Bill:
    """What one job of a swarm has billed, in node-hours: its envelope's ONE figure for it (`governance.row_billed`, the
    figure its envelope's `spent` counts in its unit), at its nodes over its rate. Ended: its meter's
    reading — None ("not known yet", never 0) until its end is read (`_unknown_why`). Live: the larger of the meter's
    last reading (`_meter`, each of the loop's looks: a look behind, and PBS's own count lags) and its nodes × the time
    since its start — to its walltime (it is never requeued), at least the queue's minimum (`meter.billed_s`). 0 while
    nothing of it can have run; None when it may have run and nothing says how long. Both figures are kept, so the
    answer can name each with its source (S2 of the Aurora scale scenarios: 0.371 by the clock beside the envelope's
    0.1489, unexplained)."""
    rate, nodes = float(job.get("rate") or 0.0), int(job.get("nodes") or 1)
    b = governance.row_billed(job, now)

    def nh(v: float | None) -> float | None:   # the job's unit at its rate, to node-hours on its nodes
        return nodes * v / rate if v is not None and rate > 0 else None

    reading = nh(b.reading)
    read_at = b.read_at if reading is not None else None
    if job.get("state") not in JOB_LIVE:   # its end read (nothing more committed), or not known
        return Bill(nh(b.amount) if b.final else None, None, reading, read_at, b.basis, b.amount)
    if b.amount == 0.0 and b.reading is None:   # nothing of it can have run
        return Bill(0.0, None, None, None, b.basis, 0.0)
    return Bill(nh(b.amount), nh(b.clock), reading, read_at, b.basis, b.amount)


def _bill_words(bill: Bill, jobs: list[dict[str, Any]], env: dict[str, Any] | None) -> str:
    """The bill as the notice says it: one figure and its source, or both with theirs — never two unexplained
    numbers. The billed figure (the larger, while the job runs) is the one its envelope's `spent` counts, in its own
    unit (`governance.row_billed`: one figure for both)."""
    if bill.total is None:
        return f"node-hours billed: not known yet ({_unknown_why(jobs)})."
    unit = str((env or {}).get("unit") or sched_channel.NODE_HOURS)
    units = bill.units if bill.units is not None else sum(float(j.get("charged") or 0.0) for j in jobs)
    spent = "its envelope's `spent`" + ("" if unit == sched_channel.NODE_HOURS
                                        else f": {sched_channel.fig(units)} {unit}")
    at = _wall_clock(bill.read_at) if bill.read_at is not None else None
    when = f", read {at}," if at else ""
    if len(jobs) > 1:
        return f"{bill.total:.3g} node-hours billed by its {len(jobs)} jobs together ({spent})."
    if bill.clock is None:
        if bill.reading is None:
            return "nothing billed yet: its job has not started."
        return (f"{bill.reading:.3g} node-hours billed, by the scheduler's accounting ({f'read {at}: ' if at else ''}"
                f"{spent}).")
    clock = (f"{bill.clock:.3g} node-hours billed by its own clock since the job started (its nodes × the time since "
             "the scheduler's start)")
    if bill.reading is None:
        return f"{clock}, {spent}; the scheduler's accounting has not read it yet."
    if abs(bill.clock - bill.reading) < 0.0005:
        return f"{clock}; the scheduler's accounting{when} says the same ({spent})."
    return (f"{clock}; the scheduler's accounting{when} says {bill.reading:.3g} so far: it updates later, the two "
            f"agree once the job ends, and the billed figure is the larger ({spent}).")


def _jobs_words(jobs: list[dict[str, Any]]) -> str:
    """The jobs of a swarm that has several, each with its state (its answer's `job` is the first)."""
    if len(jobs) < 2:
        return ""
    shown = _jobs_shown(jobs)
    earlier = f", and {len(jobs) - len(shown)} earlier ones that are over" if len(shown) < len(jobs) else ""
    return " Its jobs: " + ", ".join(f"{j['id']} ({_native(j) or 'no id yet'}, {j.get('nodes') or 1} node(s), "
                                     f"{'being ended' if stopping(j) and not j.get('ended_at') else j['state']})"
                                     for j in shown) + f"{earlier}."


def _queued_words(row: dict[str, Any], jobs: list[dict[str, Any]], deadline: float | None) -> str:
    """While a job of the swarm is still queued: once the time left to its deadline is below its walltime, what the job
    would get if it started now (S2 of the Aurora scale scenarios, 2026-12-18: a 16-minute wait left 2.5 of 20 minutes,
    unsaid). The deadline counts from the user's sign-in, queue wait included."""
    from .swarm import span
    from .terms import _hhmmss

    waiting = [j for j in jobs if not j.get("started_at") and not j.get("ended_at") and not stopping(j)
               and j.get("state") in ("queued", "reserved")]
    if row["state"] != "open" or not waiting or deadline is None:
        return ""
    left = deadline - _now()
    cut = next((j for j in waiting if left < walltime_s(row, j)), None)
    if cut is None:
        return ""
    job = "job" if len(jobs) < 2 else f"job {cut['id']}"
    if left <= 0:
        return (f" Its deadline has passed with its {job} still queued: hpc-bridge ends the swarm and its job on its "
                "next look.")
    return (f" Its {job} is still queued and its deadline is {_wall_clock(deadline)} (it counts from the user's "
            f"sign-in, queue wait included): if it starts now it gets {span(left)} of its "
            f"{_hhmmss(int(walltime_s(row, cut)))} walltime, less "
            "its counterparts' start-up.")


def _unknown_why(jobs: list[dict[str, Any]]) -> str:
    """What a bill that is not known yet is missing."""
    if any(j.get("ended_at") for j in jobs):
        return "its end was not read; the rest of its worst case stays held in its envelope"
    return "the scheduler has not been read since its job may have started, and no start time was read"


def _refused_words(bad: list[dict[str, Any]]) -> str:
    """The nodes that could not start and why: the first few, each a paragraph's worth."""
    refused = [n for n in bad if n["state"] == "refused"]
    more = f" {len(refused) - 4} more could not start either." if len(refused) > 4 else ""
    return "".join(f" Node {n['slice_id']} could not start: {n.get('refused')}. No worker gets it, and it is billed "
                   "with its job until that ends." for n in refused[:4]) + more


def _silent_words(silent: list[dict[str, Any]]) -> str:
    """The nodes that are up and do not answer: the first few by number, and for how long."""
    if not silent:
        return ""
    one = len(silent) == 1
    named = ", ".join(str(n["slice_id"]) for n in silent[:4]) + (f" and {len(silent) - 4} more" if silent[4:] else "")
    return (f" Node{'' if one else 's'} {named} {'has' if one else 'have'} not answered for "
            f"{max(silent_s(n) or 0.0 for n in silent):.0f} s: gone, or only slow to answer. A node is called lost "
            f"after {SILENT_S:.0f} s.")


def _unheard(row: dict[str, Any], nodes: list[dict[str, Any]], now: float) -> bool:
    """No counterpart of the swarm has been heard (an answer) for its dead-man time: hpc-bridge cannot hear
    its job (its own listener dead), or none of its counterparts lives. Renewing then would only keep alive a job it
    cannot hear — a renewal is a send, and reaches them all the same — so it stops (`_renew`), and they end the job
    themselves within their dead-man time."""
    live = [n for n in nodes if n.get("counterpart") and n["state"] != "ended"]
    dead_man_s = float(_terms(row).dead_man_minutes) * 60.0
    return bool(live) and all(now - float(n.get("last_seen") or now) > dead_man_s for n in live)


def _unheard_words(row: dict[str, Any], nodes: list[dict[str, Any]], t: SwarmTerms) -> str:
    if row["state"] == "closed" or not _unheard(row, nodes, _now()):
        return ""
    return (f" hpc-bridge has heard none of its counterparts for over {t.dead_man_minutes} min (its dead-man time), "
            "so it no longer renews their leases: they end its job themselves within that time.")


# ---- the owner's tick, takeover, reconcile ---------------------------------------------------------------------------

REBUILT: set[str] = set()   # swarms unheard for their dead-man time whose exchange client was rebuilt once (`_renew`)
CONFIRM_GRACE_S = 2 * RENEW_S   # a job run this long with no counterpart confirmed: this process may be deaf


_RENEWED = (None, "none", "drain_due", "draining")   # a job's `stop` while its counterparts' leases are renewed


def _renewed(led: Ledger, sid: str) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    """The swarm's jobs whose counterparts' leases are renewed, by their ids, and the nodes of those jobs. None that is
    over, whose nodes say nothing of whether this process hears the others'; and none whose qdel is owed or sent."""
    jobs = {j["id"]: j for j in led.swarm_jobs(sid, left=True) if j.get("stop") in _RENEWED}
    return jobs, [n for n in led.swarm_nodes(sid) if n["job_id"] in jobs and n["state"] != "ended"]


def _none_confirmed(nodes: list[dict[str, Any]], jobs: Iterable[Mapping[str, Any]], now: float) -> bool:
    """A job of the swarm has run CONFIRM_GRACE_S — its start read, or a "started" message kept (`_hear_started`) — and
    none of the swarm's counterparts is confirmed: every confirm's answer may be lost to this process's dead listener. A
    refused node has none to confirm (`_missing`): a swarm of those alone says nothing of the listener."""
    if any(n.get("counterpart") for n in nodes) or all(n["state"] == "refused" for n in nodes):
        return False
    seen = [float(j["started_at"]) for j in jobs if j.get("started_at")]
    seen += [float(s.get("read_at") or now) for n in nodes for s in _kept(n)]
    return bool(seen) and now - min(seen) > CONFIRM_GRACE_S


async def _renew(app: AppCtx, row: dict[str, Any], now: float) -> None:
    """Every counterpart's lease, renewed: one call a node, whose answer says what runs on each of its slices. A swarm
    none of whose counterparts has been heard for its dead-man time
    (`_unheard`), or none confirmed though its job has run a while (`_none_confirmed`), first gets this process's
    exchange client rebuilt, once — a listener dead of a refused reopen, or hung on a half-open stream, is otherwise
    rebuilt only for a new token — and is renewed no more if that brings no answer: its counterparts then end its job
    themselves. So do those of a job whose qdel is owed or sent, which are not renewed: were the scheduler never to take
    it, the job would else go on for as long as its swarm does."""
    led, sid = _led(app), row["id"]
    ex = exchange_of(app)
    jobs, every = _renewed(led, sid)
    nodes = [n for n in every if n.get("counterpart")]
    if not (_unheard(row, nodes, now) or _none_confirmed(every, jobs.values(), now)):
        REBUILT.discard(sid)
    elif sid in REBUILT:
        return
    else:
        REBUILT.add(sid)
        if (rebuild := getattr(ex, "reconnect", None)) is not None:
            await _maybe(rebuild(now))   # `now`: this look's time — k unheard swarms in one look rebuild once

    asked = {s["slice_id"]: s for s in led.swarm_slices(sid)}
    answers = await _each(nodes, lambda n: ex.call(str(n["counterpart"]), "renew", {}, timeout=CALL_TIMEOUT_S))
    ending = {j["id"] for j in led.swarm_jobs(sid, left=True) if stopping(j)}
    said = {(n["job_id"], n["node_idx"]): got for n, got in zip(nodes, answers, strict=True)
            if isinstance(got, dict) and "lease_until" in got}
    # (all of them in the one write: a node that gave no answer is silent from now on, `silent_s`)
    heard: dict[tuple[str, int], dict[str, Any]] = {
        (n["job_id"], n["node_idx"]): {"unanswered_at": _now()} for n, got in zip(nodes, answers, strict=True)
        if isinstance(got, BaseException) and n.get("unanswered_at") is None}
    slices: dict[int, dict[str, Any]] = {}
    for n in led.swarm_slices(sid):
        at = (n["job_id"], n["node_idx"])
        if at not in said or n["state"] == "ended":   # (an ended node's slices all show it)
            continue
        heard[at] = {"last_seen": now, "state": "up", "unanswered_at": None}
        was = asked.get(n["slice_id"], n)
        if any(n.get(k) != was.get(k) for k in ("state", "handle", "running")):
            continue   # a worker ran something, or gave it back, since: this answer may be from before. The next says
        running = _work(said[at], n["slice_idx"])   # what may run: never freed with it
        fields: dict[str, Any] = {} if running == n["running"] else {"running": running}   # written where it changed
        if n["state"] in ("lost", "draining"):   # heard (again): one with no holder is free only with nothing running
            fields["state"] = ("assigned" if n.get("handle") else
                               "draining" if running or n["job_id"] in ending else "free")
        slices[n["slice_id"]] = fields
    led.update_swarm_nodes(sid, heard, slices)


def _lost(led: Ledger, row: dict[str, Any], now: float) -> None:
    led.update_swarm_nodes(row["id"], {
        (n["job_id"], n["node_idx"]): {"state": "lost"} for n in led.swarm_nodes(row["id"])
        if n.get("counterpart") and n["state"] == "up" and now - float(n.get("last_seen") or now) > SILENT_S})


def _active(led: Ledger, row: dict[str, Any], now: float) -> bool:
    """D20: a worker with a call within the grace, or a command (or its detached work) still running on a node — of a
    job that goes on: one that is being ended may be renewed no more, and what its nodes said last stays."""
    ending = {j["id"] for j in led.swarm_jobs(row["id"]) if stopping(j)}
    if any(int(n.get("running") or 0) > 0 for n in led.swarm_slices(row["id"]) if n["job_id"] not in ending):
        return True
    return any(h.get("last_call") and now - float(h["last_call"]) <= ACTIVE_GRACE_S
               for h in led.swarm_handles(row["id"], live=True))


async def tick(app: AppCtx) -> None:
    """One look by this process at every swarm, on ANY facility (each through its own endpoint's login shape): take
    over a dead owner's; for the swarms it owns, read each job, find counterparts it has no id for, renew the
    leases, keep the account, and apply the deadline and the coordinator-gone rule; end what is owed."""
    led = _led(app)
    now = _now()
    me = ledger_session.owner_of(app)
    for row in led.swarms(states=("open", "closing")):
        if not row.get("job_id"):
            continue
        if not led.take_swarm(row["id"], me, now=now, stale_s=STALE_S):
            continue
        row = led.swarm(row["id"]) or row
        its = on_its_facility(app, row)
        try:
            if row["job_id"] == "submitting":
                row = _record_task_id(its, row)
                try:
                    if not _submitting_here(its, row["id"]):
                        await settle_claim(its, row)
                finally:   # its deadline is the clock's, though its task cannot be asked for any more
                    _undecided_at_deadline(led, row["id"], now)
                continue
            await _tick_one(its, row, now)
        except Exception:  # noqa: BLE001 - one swarm's failed look never skips the others'; its next tick tries again
            pass
    await sweep(app)
    await run_stops(app)
    await reset_sessions(app)
    await end_mailboxes(app)


async def _tick_one(app: AppCtx, row: dict[str, Any], now: float) -> None:
    """One owned swarm's look. The leases come first: a read over the login shape that fails (the endpoint offline)
    never skips a renewal, so the swarm lives to its deadline, not its dead-man time. Its jobs are read one after
    another: they share one login session."""
    led = _led(app)
    sid = row["id"]
    try:   # through the exchange: no login shape needed (nor a wait for what listens already: `hear_starting`)
        if not app.reconciler.running(_HEARING, sid):
            await _hear_started(app, row, now)
    except Exception:  # noqa: BLE001 - not heard this look: the next one, or the job's directory
        pass
    if row["state"] == "open" or any(j.get("stop") in ("drain_due", "draining")
                                     for j in led.swarm_jobs(sid, left=True)):
        await _renew(app, row, now)
    for j in led.swarm_jobs(sid, left=True):
        await _look_at_job(app, row, j, now)
    row = led.swarm(sid) or row
    if row["state"] == "closed":   # with its last job
        return
    accrue(led, sid, _now())
    await _discover(app, row, now)
    _lost(led, row, now)
    await _drained_nodes(app, row, now)
    if row["state"] == "open":
        dl = deadline_of(led, row)
        last = max(float(row.get("coordinator_call") or 0.0), float(row.get("opened_at") or 0.0))
        if dl is not None and now >= dl:
            await _drain(app, row, "its deadline passed", at=dl)
        elif now - last > COORDINATOR_LAPSE_S and not _active(led, row, now):
            await _drain(app, row, "its coordinator has been gone (no call) and no worker is active (D14)")


async def _look_at_job(app: AppCtx, row: dict[str, Any], j: dict[str, Any], now: float) -> None:
    """One job of the swarm read from the scheduler: one with no id yet looked for (`settle_added`), its nodes made
    known, its start, its bill (`_read_job`'s own meter) and its end."""
    led = _led(app)
    sid = row["id"]
    if not _native(j):
        if j["id"] != row["job_id"]:   # (the first job's submit is `settle_claim`'s and the sweeper's)
            with contextlib.suppress(Exception):   # not read this look
                await settle_added(app, row, j)
            j = led.job(j["id"]) or j
            if not _native(j) and row["state"] == "closing" and _past_its_life(led, row, now):
                _unconfirmed(led, row, j)
        if not _native(j):
            return
    if led.swarm_node(j["id"], 0) is None and not stopping(j):   # (one that is being ended gives out none)
        _add_nodes(led, sid, j)
    try:
        got = await _read_job(app, _terms(row).scheduler, _native(j), row, j)
    except Exception:  # noqa: BLE001 - not read this look
        got = None
    if got is None and row["state"] == "closing" and _past_its_life(led, row, now):
        accrue(led, sid, _now())   # (never `now`, here and below: a call may have accounted for the nodes since)
        _unconfirmed(led, row, j)
    elif got is not None and got.state == "GONE":
        accrue(led, sid, _now())
        _finished(led, row, j, got, await _refusal(app, row, j))
    elif got is not None and got.start is not None and got.state in ("R", "RUNNING", "B"):
        # once it runs (never an expected start), never after now
        led.start_swarm_job(j["id"], min(float(got.start), now))


async def _hear_started(app: AppCtx, row: dict[str, Any], now: float, *, wait_s: float | None = None) -> None:
    """The counterparts this owner has no id for, from their one "started" message in the swarm's mailbox on the
    exchange — any process reads it, a restarted or a taking-over one too, and no login shape is needed: so renewals
    begin even while the login node is out (`_discover`, the job's directory, is the second path). A read takes a
    message off the exchange, so each is kept on its node's row the moment it is read (`said`) and confirmed from
    there, on this look and the later ones (`_adopt`): a lost answer, a read cut short, a restart lose nothing.
    `wait_s`: how long this look waits for the read, which may go on after it (`_read_mailbox`)."""
    if not _led(app).swarm_unknown_nodes(row["id"]):
        return
    if row.get("mailbox") and (reading := _read_mailbox(app, row)) is not None:
        # (by default a little longer than a read that hangs lasts: the next look then makes a new one)
        await asyncio.wait({reading}, timeout=CALL_TIMEOUT_S + 1.0 if wait_s is None else wait_s)
    await _adopt(app, row, [], now)


_READING = "read of a swarm's mailbox"        # their kinds among the server's background work (reconciler)
_HEARING = "listening for a swarm's nodes"


def _read_mailbox(app: AppCtx, row: dict[str, Any]) -> asyncio.Task[None] | None:
    """The read of the swarm's mailbox for its nodes' "started": the one that is on, else a new one. The tick and
    `hear_starting` share it, and nobody who waits for it cuts it off.

    It ends once the mailbox is empty, never between two messages: the exchange takes the next message out before it is
    asked for, so a read that stops while they come can lose one, and a node says only once that it started. The nodes
    of a large job can so keep a read going, for READ_MAX_S at most. One that has brought nothing for CALL_TIMEOUT_S
    hangs, and is given up."""
    sid = str(row["id"])
    if (on := next(iter(app.reconciler.running(_READING, sid)), None)) is not None:
        return on

    async def read() -> None:
        led, clock = _led(app), asyncio.get_running_loop().time
        samples: _Samples = {}
        take, end = _box_keep(app, led, row, _now(), samples), clock() + READ_MAX_S
        try:
            async with asyncio.timeout(CALL_TIMEOUT_S) as limit:
                def keep(m: Any) -> None:
                    take(m)
                    limit.reschedule(min(end, clock() + CALL_TIMEOUT_S))

                await _maybe(exchange_of(app).read_started(str(row["mailbox"]), keep))
        except Exception:  # noqa: BLE001 - what it read is kept; the rest waits on the exchange for the next look
            pass
        finally:   # its counterparts' samples it took off the exchange: kept (telemetry on), never lost to this read
            _keep_samples(led, samples)
            app.swarm_heard[sid] = time.monotonic()

    return app.reconciler.start_or_none(_READING, read(), key=sid, context=sched_channel.detached_context())


def _starting(app: AppCtx, led: Ledger, row: dict[str, Any] | None) -> bool:
    """Whether this process may hear of a node of swarm `row` soon: it owns the swarm, which is open with a job
    submitted, and a node's counterpart is not known yet. A look at the record: it takes nothing over (`tick` does)."""
    return (row is not None and row["state"] == "open" and row.get("job_id") not in (None, "", "submitting")
            and _owner_is_me(app, row) and bool(led.swarm_unknown_nodes(str(row["id"]))))


async def hear_starting(app: AppCtx, sid: str, *, wait_s: float | None = None) -> None:
    """The nodes of swarm `sid` that started since the last look, without waiting for the tick: `_hear_started` alone,
    so no lease, bill or login node is touched. Nothing to do where none is starting (`_starting`).

    The loop, a `status` and every wait share it, and none reads again within HEAR_AGAIN_S of the last read. It is a
    task of the server's own, and `wait_s` bounds the caller only: it goes on after one that has waited long enough, or
    was stopped, and what it finds is on the ledger for the next. While messages keep coming it takes the nodes it has
    heard of every START_HEAR_S."""
    led = _led(app)
    row = led.swarm(sid)
    if row is None or not _starting(app, led, row):
        return
    hearing = next(iter(app.reconciler.running(_HEARING, sid)), None)
    if hearing is None:
        if (not app.reconciler.running(_READING, sid)
                and time.monotonic() - app.swarm_heard.get(sid, -math.inf) < HEAR_AGAIN_S):
            return

        async def hear() -> None:
            with contextlib.suppress(Exception):   # not heard this look, as in the tick: the next one
                while _starting(app, led, led.swarm(sid)):
                    await _hear_started(on_its_facility(app, row), row, _now(), wait_s=START_HEAR_S)
                    if not app.reconciler.running(_READING, sid):
                        return

        hearing = app.reconciler.start_or_none(_HEARING, hear(), key=sid, context=sched_channel.detached_context())
    if hearing is not None:
        await asyncio.wait({hearing}, timeout=wait_s)


_Samples = dict[str, list[tuple[dict[str, Any], float]]]   # a read's samples, by the job record they are of


def _box_keep(app: AppCtx, led: Ledger, row: dict[str, Any], now: float, samples: _Samples) -> Any:
    """What a read of the swarm's mailbox does with each message, whoever reads it (the tick's `_hear_started`, the
    telemetry pass's `read_box`): a counterpart's "started" kept on its node's row at once (`say_swarm_node`: confirmed
    later by `_adopt`); a `sample` of a job of this swarm (telemetry on: `telemetry.sample_of`) collected, to be kept
    with the read's others in one write (`_keep_samples`); what its programs advertise (`services.take`) kept at once,
    whatever telemetry says — anything else dropped. Two readers of one mailbox take each message once between them,
    and either keeps every kind: nothing one reads is lost to the other."""
    from . import services, telemetry

    sid = row["id"]
    its: set[str] = set()

    def mine(job: Any) -> bool:
        """Whether it names a job of the swarm: one may have been added since the read began."""
        if job not in its:
            its.update(j["id"] for j in led.swarm_jobs(sid))
        return job in its

    def keep(m: Any) -> None:
        if not isinstance(m, dict) or m.get("swarm") != sid:
            return
        if m.get("kind") == "started":
            if (up := node_job.started(m)) is not None and mine(m.get("job")):
                led.say_swarm_node(str(m["job"]), up.node, {
                    "counterpart": up.agent, "host": up.host, "lead": up.lead, "began": up.began,
                    "timings": dict(up.timings or {}), "read_at": now})
        elif isinstance(m.get("record"), str) and mine(m["record"]):
            if (s := telemetry.sample_of(app, m)) is not None:
                samples.setdefault(m["record"], []).append((s, _now()))
            else:
                services.take(led, "job", m["record"], m, _now())

    return keep


def _keep_samples(led: Ledger, samples: _Samples) -> None:
    """A read's samples kept in ONE ledger write for each job, keyed to its record (kind `job`, its job id) and each
    counterpart (its agent id: `swarm_node.counterpart`, which the page joins its node by)."""
    from . import telemetry

    for job, rows in samples.items():
        telemetry.keep_samples(led, "job", job, rows)


async def read_box(app: AppCtx, row: dict[str, Any], *, budget_s: float) -> str:
    """The swarm's mailbox read once for the telemetry pass (hpc_bridge.telemetry.read_once): every message waiting
    (`read_events`, bounded by `budget_s`), each kept as `_box_keep` says — its counterparts' samples, and any
    "started" the tick has not read yet. How it went, as stewards.read_how says it: "read" (`swarm.read_at` set),
    "failed", "gone" (the mailbox is terminated: the swarm closed), or "cut" (out of the pass's time: proves nothing).
    What it took is kept, however it ended."""
    from . import stewards

    led = _led(app)
    if not row.get("mailbox"):
        return "none"
    samples: _Samples = {}
    spend = max(0.1, budget_s)
    try:
        try:
            async with asyncio.timeout(spend):
                await _maybe(exchange_of(app).read_events(
                    str(row["mailbox"]), _box_keep(app, led, row, _now(), samples), budget_s=max(0.1, spend - 1.0)))
        finally:
            _keep_samples(led, samples)
    except Exception as exc:  # noqa: BLE001 - a read that failed: tried again, backed off by the pass
        if isinstance(exc, TimeoutError) and spend < stewards.READ_FAIR_S:
            return "cut"
        return "gone" if stewards._gone(exc) else "failed"
    led.update_swarm(str(row["id"]), read_at=_now())   # its nodes' silence counts only after a read that succeeded
    return "read"


async def _discover(app: AppCtx, row: dict[str, Any], now: float) -> None:
    """The counterparts this owner has no id for, read from each running job's directory (`node_job.look_nodes`: each
    writes counterparts/node<i>.json at its start): the second path, over the login shape, should a "started" message
    be lost (`_hear_started`). In the same read, the nodes whose launch refused (`_mark_refused`): no counterpart comes
    up there, so they are looked for no more."""
    led, sid = _led(app), row["id"]
    for j in led.swarm_jobs(sid, left=True):
        if j.get("started_at") and any(job == j["id"] for job, _ in led.swarm_unknown_nodes(sid)):
            try:
                said = await _looked(app, row, j["id"])
            except node_job.NoAnswer:   # not read this look
                continue
            await _adopt(app, row, [(j["id"], up) for up in said.values() if isinstance(up, node_job.Started)], now)
            _mark_refused(led, sid, j["id"], said)


async def _looked(app: AppCtx, row: dict[str, Any], job_id: str) -> dict[int, node_job.Started | node_job.Refused]:
    """What the nodes of one of the swarm's jobs left in its directory, read through the swarm's own endpoint."""
    return await node_job.look_nodes(app, job_id, read=lambda cmd: _login_run(app, cmd, row),
                                     endpoint_id=row.get("endpoint_id"))


def _mark_refused(led: Ledger, sid: str, job_id: str, said: Mapping[int, node_job.Started | node_job.Refused]) -> None:
    """The nodes whose launch left a record of why it started nothing (node_install.refusal): `refused` from now on,
    with why, and the host it names (an issue report takes a host out only where it knows it: `swarm_node.host`)."""
    missing = led.swarm_unknown_nodes(sid)
    led.update_swarm_nodes(sid, {(job_id, i): {"state": "refused", "refused": got.why, "host": got.host}
                                 for i, got in said.items()
                                 if isinstance(got, node_job.Refused) and (job_id, i) in missing})


async def _refusal(app: AppCtx, row: dict[str, Any], j: dict[str, Any]) -> str | None:
    """Why a job of an open swarm ended, where its nodes say it themselves (`_mark_refused`): its lead node, whose end
    is the job's, could not start; or, with none of its counterparts ever heard of, another could not. None: no such
    word, or not read (its end then reads as any other's)."""
    led, sid = _led(app), row["id"]
    if row["state"] != "open" or stopping(j) or (led.swarm_node(j["id"], 0) or {"counterpart": "?"}).get("counterpart"):
        return None
    try:
        _mark_refused(led, sid, j["id"], await _looked(app, row, j["id"]))
    except Exception:  # noqa: BLE001 - not read: the job is over all the same
        pass
    nodes = [n for n in led.swarm_nodes(sid) if n["job_id"] == j["id"]]
    why = {n["node_idx"]: n["refused"] for n in nodes if n.get("refused")}
    if 0 in why:
        return f"its lead node could not start, and the job ended with it: {why[0]}"
    if why and not any(n.get("counterpart") for n in nodes):
        return f"its nodes could not start: {next(iter(why.values()))}"
    return None


def _kept(n: dict[str, Any]) -> list[dict[str, Any]]:
    """What was read for node `n` as a counterpart of its started, and is not confirmed yet (`_hear_started`)."""
    try:
        got = json.loads(n.get("said") or "[]")
    except ValueError:
        return []
    return [s for s in got if isinstance(s, dict) and s.get("counterpart")] if isinstance(got, list) else []


async def _adopt(app: AppCtx, row: dict[str, Any], said: list[tuple[str, node_job.Started]], now: float) -> None:
    """Take a counterpart id for each node with none yet — from `said` (a job's directory: the job, what its node left
    there) or kept on its row (the mailbox's) — only once that counterpart answers, itself, that it is this node of
    this job of this swarm (a worker's command can write the job's directory, or send to the mailbox, too; and every
    job of the swarm has a node 0); that answer is its first sign of life, and proof its job started
    (`Ledger.start_swarm_job`: from when it came up, never after now). One that answers it is not is dropped; one that
    does not answer stays kept, for the next look. A counterpart of 0.2.0 names no job: its swarm has one."""
    led = _led(app)
    sid = row["id"]
    open_ = {(n["job_id"], n["node_idx"]): n for n in led.swarm_nodes(sid)
             if not n.get("counterpart") and n["state"] != "ended"}
    recs = {(job, i, up.agent): up for (job, i), n in open_.items() for s in _kept(n)
            if (up := node_job.started({"lead": i == 0, **s, "node": i})) is not None}
    recs.update({(job, up.node, up.agent): up for job, up in said if (job, up.node) in open_})
    alone = len(led.swarm_jobs(sid)) == 1
    ex = exchange_of(app)   # (`call_node` is for a node's own counterpart: these are none's yet)
    answers = await _each([{"counterpart": cp} for _, _, cp in recs],
                          lambda n: ex.call(n["counterpart"], "status", {}, timeout=CALL_TIMEOUT_S))
    took: dict[tuple[str, int], dict[str, Any]] = {}
    began: dict[str, float] = {}
    for ((job, i, cp), up), st in zip(recs.items(), answers, strict=True):
        if isinstance(st, BaseException):   # no answer: kept for the next look
            continue
        if not (st.get("node") == i and st.get("swarm") == sid
                and (st.get("job") == job or ("job" not in st and alone))):
            led.unsay_swarm_node(job, i, cp)   # it answered: not this node of this job
            continue
        n = led.swarm_node(job, i)
        if n is None or n.get("counterpart") or n["state"] == "ended" or (job, i) in took:
            continue
        took[job, i] = {"counterpart": cp, "host": up.host, "lead": up.lead, "began": up.began, "last_seen": now,
                        "state": "up", "said": None, "refused": None,
                        "timings": json.dumps(dict(up.timings)) if up.timings else None}
        began[job] = min(up.began, now, began.get(job, now))
    led.update_swarm_nodes(sid, took)
    for job, at in began.items():
        led.start_swarm_job(job, at)


async def _drained_nodes(app: AppCtx, row: dict[str, Any], now: float) -> None:
    """A node given back with its commands running (TERM sent): after the grace, its commands killed, the node
    free — only while it is still draining (`Ledger.free_swarm_slices`: a close that ended it while it was reset
    stands), and only once the reset's own count says nothing may run there (`_work`). Work it could not read in time
    keeps the node draining, reset again each look: once its read returns the reset kills it — never a kill blind
    (review round 1 of #405) — and its job's end ends it at the latest. One whose job is being ended is left to that."""
    led, sid = _led(app), row["id"]
    ending = {j["id"] for j in led.swarm_jobs(sid, left=True) if stopping(j)}
    given_back = {h["idx"]: float(h["released_at"]) for h in led.swarm_handles(sid) if h.get("released_at")}
    due = [n for n in led.swarm_slices(sid) if n["state"] == "draining" and n["job_id"] not in ending
           and n["slice_id"] in given_back and now - given_back[n["slice_id"]] >= _grace()]

    def still(n: dict[str, Any]) -> bool:
        return (led.swarm_slice(sid, n["slice_id"]) or {}).get("state") == "draining"

    free = []
    for n, got in zip(due, await _each(due, lambda n: _to_holder(app, n, "reset", lambda: still(n))), strict=True):
        if isinstance(got, BaseException):   # no answer, or refused: the next tick tries again
            continue
        if left := _work(got, n["slice_idx"]):
            led.note_swarm_running(sid, n["slice_id"], left)
        else:
            free.append(n["slice_id"])
    led.free_swarm_slices(sid, free)


async def reconcile(app: AppCtx) -> None:
    """When the loop starts (any swarm call, a bind): every swarm on any facility whose owner is gone is taken over —
    one past its deadline drained from then (D15: its job ends by the drain's steps), a live one's counterparts asked
    at once (bounded) and adopted. No ledger: nothing to take over."""
    led = ledger_session.ledger_if_any(app)
    if led is None:
        return
    now = _now()
    me = ledger_session.owner_of(app)
    for row in led.swarms(states=("open", "closing")):
        if not row.get("job_id") or not led.take_swarm(row["id"], me, now=now, stale_s=STALE_S):
            continue
        row = led.swarm(row["id"]) or row
        its = on_its_facility(app, row)
        if row["job_id"] == "submitting":
            if not _submitting_here(its, row["id"]):   # never this process's own submit in flight (live, Aurora)
                await settle_claim(its, row)
            _undecided_at_deadline(led, row["id"], now)
            continue
        dl = deadline_of(led, row)
        if dl is not None and now >= dl and row["state"] == "open":
            led.close_swarm(row["id"], reason="its deadline passed while no hpc-bridge was there (reconcile)",
                            drain_at=dl)
            continue
        await _renew(its, row, now)
    await sweep(app)
    await run_stops(app)
    await reset_sessions(app)
    await end_mailboxes(app)


def _looping(app: AppCtx) -> bool:
    """Whether the loop has a swarm left to look after. A ledger that could not be read now ends nothing: it looks
    again."""
    try:
        return bool(live_work.read(app).swarms) or _sweeping(app)
    except LedgerError:
        return True


def _queued_long(led: Ledger, row: dict[str, Any]) -> bool:
    """Whether every job of swarm `row` that has not started has waited in the queue for more than QUEUED_LONG_S: it
    may wait for hours yet."""
    waiting = [j for j in led.swarm_jobs(row["id"], left=True) if not j.get("started_at")]
    return bool(waiting) and all(j["state"] != "running" and _now() - float(j["created_at"]) > QUEUED_LONG_S
                                 for j in waiting)


def _listen_now(app: AppCtx, led: Ledger, row: dict[str, Any]) -> bool:
    """Whether the loop's look listens for the nodes of swarm `row`: they are starting, and it is not one queued for
    long whose mailbox was read in the last HEAR_SLOWLY_S."""
    if not _starting(app, led, row):
        return False
    unheard_s = time.monotonic() - app.swarm_heard.get(str(row["id"]), -math.inf)
    return unheard_s >= HEAR_SLOWLY_S or not _queued_long(led, row)


async def _until_next_tick(app: AppCtx) -> None:
    """The loop's LOOP_S between two ticks. Every START_HEAR_S of it the ledger is looked at: a job that is draining is
    looked at again (`look_at_drains`), and where a swarm's nodes are starting they are listened for; neither holds up
    the tick. A swarm whose job has been queued for long is listened for every HEAR_SLOWLY_S only, and holds back no
    other: the look at the ledger comes as often as ever. That is the loop's own pace. A `status` or a wait asks
    `hear_starting` itself, and hears at once."""
    end = time.monotonic() + LOOP_S
    while (left := end - time.monotonic()) > 0:
        await asyncio.sleep(min(START_HEAR_S, left))
        if (left := end - time.monotonic()) <= 0:
            return
        try:
            led = _led(app)
            look_at_drains(app)
            starting = [str(row["id"]) for row in led.swarms(states=("open",)) if _listen_now(app, led, row)]
            # (one that takes long holds up the others' next look by START_HEAR_S at most)
            await asyncio.gather(*(hear_starting(app, sid, wait_s=min(START_HEAR_S, left)) for sid in starting))
        except Exception:  # noqa: BLE001 - not heard now: a later look, or the tick
            pass


def ensure_loop(app: AppCtx) -> None:
    """This process's background loop — started by any swarm call and at bind (`batch_autoloop`): reconcile once,
    then a tick every LOOP_S while a swarm on any facility can bill, its name is swept, or its own login session is
    still to reset (`_sweeping`); between two ticks it listens for nodes that are starting (`_until_next_tick`). The
    telemetry's reads start with it (`telemetry.ensure_reads`, with telemetry on: its counterparts' samples are read
    from the swarm's mailbox once a minute)."""
    from . import telemetry

    if app.batch_autoloop:
        telemetry.ensure_reads(app)
    if not app.batch_autoloop or (app.swarm_loop is not None and not app.swarm_loop.done()):
        return

    async def run() -> None:
        try:
            await reconcile(app)
        except Exception:  # noqa: BLE001 - a failed look is the next one's
            pass
        while _looping(app):
            try:
                await tick(app)
            except Exception:  # noqa: BLE001 - a failed tick is the next one's; the dead-man switch is the backstop
                pass
            app.swarm_ticks += 1
            await _until_next_tick(app)

    # (None from a synchronous caller: the next async call starts it)
    app.swarm_loop = app.reconciler.start_or_none("swarm loop", run(), context=sched_channel.detached_context(),
                                                  standing=True)
