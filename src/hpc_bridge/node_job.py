"""One scheduler job that runs the node program (hpc_bridge.counterpart), and the calls to the program in it.

A swarm's job (hpc_bridge.swarm_sched) and a block of one's own are the same script below the scheduler's directives:
`body` writes it, for both. It lists the job's nodes, starts the program on each other node (`launch_line`, the one
line a facility chooses) and runs node 0's, the lead, in the foreground: when that exits, the job ends.

A block of one's own (`NodeJob`) is a row of the ledger reserved by its owner, who is a campaign's pool or a session:
this module knows neither, only the row's id and the name the program is given for whose it is.
- `script`, `submit`: its script, written and submitted once (sched_jobs.submit_reserved: `JobSubmit`, its fate).
- `hear`: its nodes' `started` events, from the job's mailbox; `look_nodes`: the same from its directory, over the login
  shape, for when the exchange is silent — or why a node never started; `look`: its lead alone.
- `read_box`: that mailbox once its lead is known, for the samples its nodes send into it (hpc_bridge.telemetry).
- `run`, `poll`, `status`, `end`: the program's actions, by the id `hear` or `look` gave, typed. `output`: a command's
  whole output. NoAnswer is silence (the block may be running all the same); MailboxGone is the exchange's own word
  that there is nobody at that id.

The node program's install, its credential and the job's mailbox come before it: `stewards.make_ready`."""
from __future__ import annotations

import asyncio
import base64
import gzip
import hashlib
import json
import math
import posixpath
import re
import shlex
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal, assert_never, cast

from . import (
    exchange,
    node_install,
    resources,
    row_engine,
    sched_channel,
    sched_jobs,
    services,
    session_shell,
    stewards,
    telemetry,
)
from .context import AppCtx, facility_meta
from .ledger_session import ledger_of
from .sched_adapter import adapter_for

# How the job's head node starts another host's program (O3, settled live on Aurora, 2026-12-02): over ssh, detached and
# off the ssh's stdio; the agent's own mpiexec then worked. Never mpiexec (a nested one put both its runs on the first
# node); Aurora's pbsdsh has no -u. `$__hpcb_h`: the host, `$__hpcb_i`: its node index, `$__hpcb_cmd`: the program's
# command line (job.sh's own).
# The ssh line's remote part goes through `sh -c '…'` (quoted by job.sh's __hpcb_q): the user's login shell on the node
# parses it first, and a csh would read `2>&1` as an error.
LAUNCHERS = {
    "ssh": 'ssh -n -o BatchMode=yes -o StrictHostKeyChecking=accept-new "$__hpcb_h" '
           '"sh -c $(__hpcb_q "nohup $__hpcb_cmd --node $__hpcb_i >/dev/null 2>&1 &")"',
    "srun": 'srun --nodes=1 --ntasks=1 --overlap --nodelist="$__hpcb_h" /bin/sh -c '
            '"$__hpcb_cmd --node $__hpcb_i" </dev/null >/dev/null 2>&1 &',
}
DEFAULT_LAUNCH = {"pbs": "ssh", "slurm": "srun"}


def launch_line(how: str) -> str:
    """The one line of a job's script that starts the node program on another node."""
    if how not in LAUNCHERS:
        raise ValueError(f"no launcher {how!r}: one of {sorted(LAUNCHERS)} (never mpiexec)")
    return LAUNCHERS[how]


# ---- the script ------------------------------------------------------------------------------------------------------

def is_whole(head: Sequence[str], said: bool | None) -> bool:
    """Whether the job has its nodes to itself: what the caller said, else what the script's own directives ask for (a
    `--exclusive`, a `place=excl`)."""
    return said if said is not None else resources.options_size("\n".join(head)).whole


def check_idle(idle_s: float, nodes: int, lead_only: bool) -> None:
    """Idleness is the whole job's, and the lead sees its own node's commands only: refused (ValueError) for a job whose
    other nodes run commands of their own."""
    if idle_s and nodes > 1 and not lead_only:
        raise ValueError(f"idle_s: the lead of a job of {nodes} nodes cannot tell that the others are idle")


# what the job's script greps the facility home's counterpart.py for before it says when the job began (`--t0`): the
# node program there may be an earlier build's by the time the job starts (the file is the home's, and another
# hpc-bridge may have installed its own meanwhile), and that one refuses a flag it does not know: the job would end
T0_MARK = '"scratch": a.scratch, "t0": a.t0'
MIN_LIFE_MARK = '"min_life_s": a.min_life_s'   # …and before it says how long the job lives at least (`--min-life-s`)


def body(app: AppCtx, *, sched: str, holder: str, job_id: str, mailbox: str, deadline_at: float, dead_man_s: int,
         whole_node: bool, idle_s: float, lead_only: bool, results_in_scratch: bool, comment: str,
         setup: str = "", min_life_s: float = 0.0, slices_per_node: int = 1, gpus_per_slice: int | None = None
         ) -> list[str]:
    """The lines of a job's script below its scheduler directives: when it began, the setup, if any (`_setup_lines`),
    the job's hosts in order, its scheduler variables for the commands on every node, one node program per other host
    (the launch line), and the lead's in the foreground. `holder` is whose the job is (the program's `--swarm`)."""
    ad = adapter_for(sched)
    how = facility_meta(app).swarm_launch or DEFAULT_LAUNCH.get(sched, "ssh")
    # the job's hosts in order, and its own scheduler variables for the commands on EVERY node (one reached over ssh
    # has a login's environment): the agent's own mpiexec then finds its job from any node
    match ad.name:
        case "pbs":
            hosts = 'awk \'!seen[$0]++\' "$PBS_NODEFILE" > nodes'
            job_env = ['cp "$PBS_NODEFILE" nodefile',
                       "printf 'PBS_JOBID=%s\\nPBS_NODEFILE=%s\\n' \"$PBS_JOBID\" \"$__hpcb_dir/nodefile\" > job.env"]
        case "slurm":
            hosts = 'scontrol show hostnames "$SLURM_JOB_NODELIST" > nodes'
            job_env = ["printf 'SLURM_JOB_ID=%s\\nSLURM_JOBID=%s\\nSLURM_JOB_NODELIST=%s\\nSLURM_NODELIST=%s\\n"
                       "SLURM_JOB_NUM_NODES=%s\\nSLURM_NNODES=%s\\n' \"$SLURM_JOB_ID\" "
                       "\"${SLURM_JOBID:-$SLURM_JOB_ID}\" \"$SLURM_JOB_NODELIST\" "
                       "\"${SLURM_NODELIST:-$SLURM_JOB_NODELIST}\" \"${SLURM_JOB_NUM_NODES:-}\" \"${SLURM_NNODES:-}\" "
                       "> job.env"]
        case _:
            assert_never(ad.name)
    # -E: a PYTHONHOME or PYTHONPATH the setup exports is for the commands, not for the program's own interpreter
    flags = "-E " if setup else ""
    meta = facility_meta(app)   # its own facility's way to the exchange, and the network its nodes reach each other by
    way = f"{node_install.proxy_word(meta.node_proxy)} {node_install.interface_word(meta.interface)}"
    cmd = (f"env {way} '$__hpcb_cp/{node_install.NODE_PYTHON}' {flags}'$__hpcb_cp/counterpart.py' "
           f"--swarm {holder} --job {job_id} "
           f"--dir '$__hpcb_dir' --dead-man-s {dead_man_s} --deadline {int(deadline_at)} --mailbox {mailbox} "
           f"--native $__hpcb_job --scheduler {sched}")
    # said only where the job is not as every swarm's (whole nodes, a shell on each, held until its end), so a
    # swarm's job.sh is the one an earlier node program reads too
    kept = bool(idle_s) and min_life_s > idle_s   # (a job idle for `idle_s` has lived that long)
    cmd += f" --idle-s {max(idle_s, min_life_s):g}" if idle_s else ""
    cmd += "" if whole_node else " --no-whole-node"
    cmd += " --lead-only" if lead_only else ""
    cmd += " --scratch '$__hpcb_scratch'" if results_in_scratch else ""
    # (said whatever program is there: an earlier build's does not start with it, and must not run as a whole node)
    cmd += f" --slices {slices_per_node}" if slices_per_node > 1 else ""
    cmd += f" --gpus-per-slice {gpus_per_slice}" if gpus_per_slice is not None else ""
    scratch = [f"__hpcb_scratch={row_engine.quoted_dir(app.scratch_root)}"] if results_in_scratch else []
    scrub = session_shell.ENDPOINT_VENV_SCRUB.rstrip("\n").split("\n")
    return [
        f"# {comment}: frozen when it was written; its sha256 is on the ledger",
        "__hpcb_t0=$(date +%s.%N)",
        *(_setup_lines(setup) if setup else []),
        f"__hpcb_dir={row_engine.quoted_dir(sched_jobs.job_dir(app, job_id))}",
        *scratch,
        'cd "$__hpcb_dir" || exit 1',
        *scrub,
        f'__hpcb_cp="$HOME/{node_install.COUNTERPART_DIR}"',
        f"__hpcb_job={ad.job_id_env}",
        "# the job's nodes, in order: node i is line i+1",
        hosts,
        *job_env,
        f'__hpcb_cmd="{cmd}"',
        "# when the job began, for its programs' start-up timings: not for an earlier build's, which has no --t0",
        f"""if grep -qF '{T0_MARK}' "$__hpcb_cp/counterpart.py" 2>/dev/null; then""",
        '  __hpcb_cmd="$__hpcb_cmd --t0=$__hpcb_t0"',
        "fi",
        *([
            "# its idle time, and apart from it how long the job lives at least (its queue's minimum charge): an",
            "# earlier build's program has no --min-life-s, and stays idle for the longer of the two, as said above",
            f"""if grep -qF '{MIN_LIFE_MARK}' "$__hpcb_cp/counterpart.py" 2>/dev/null; then""",
            f'  __hpcb_cmd="$__hpcb_cmd --idle-s {idle_s:g} --min-life-s {min_life_s:g}"',   # the last --idle-s counts
            "fi",
        ] if kept else []),
        "# a word single-quoted for another shell (the ssh line's remote part goes through sh -c)",
        r"""__hpcb_q() { printf "'%s'" "$(printf '%s' "$1" | sed "s/'/'\\\\''/g")"; }""",
        "# one counterpart per other node (how a process reaches another node: ONE line, chosen per facility)",
        "__hpcb_i=0",
        "while read -r __hpcb_h; do",
        '  if [ "$__hpcb_i" -gt 0 ]; then',
        f"    {launch_line(how)}",        # on its own line: a launcher ending in `&` (srun's) cannot take a `;`
        "  fi",
        "  __hpcb_i=$((__hpcb_i + 1))",
        "done < nodes",
        "# node 0's counterpart, the lead, in the foreground: when it exits, the job ends",
        'eval "$__hpcb_cmd --node 0 --lead"',
        "__hpcb_rc=$?",
        'echo "$__hpcb_rc" > "$__hpcb_dir/exit_code"',
        'exit "$__hpcb_rc"',
    ]


def _setup_lines(setup: str) -> list[str]:
    """`setup` run in the job's own shell, so that its commands inherit what it exports (a module, a conda environment,
    an `export -f`). What fails in it, or does not parse, is said in the job's log and the job goes on; an `exit` in it,
    or a failure after a `set -e` of its own, can end the job, as it does an endpoint's block. It comes before the
    script's own lines: they set their directory and variables after it, with the shell options that would end them
    off."""
    return [
        "# the user's own endpoint setup, for the commands",
        f"eval {shlex.quote(setup)} < /dev/null || echo \"hpc-bridge: the endpoint's setup ended with status $?\" >&2",
        "set +eu +o pipefail",
    ]


@dataclass(frozen=True)
class NodeJob:
    """One job that runs the node program, its row `job_id` reserved in the ledger by the caller.

    `holder`: whose it is, a plain name (the program's `--swarm`, repeated in its events and its `status`). `spec`: its
    size, queue, account and walltime; its `command` and session are not used. `mailbox`: where its nodes say they
    started. `deadline_at`: when it ends at the latest, whatever its walltime. `idle_s`: the lead ends the job once
    nothing has run for this long (0: never); in a job of several nodes only with `lead_only`, which gives the lead's
    node the job's one shell. `min_life_s`: but not before the job is this old, from its start. `whole_node`: whether
    it has its nodes to itself, for a partition that gives whole nodes unasked (None: as its directives ask).
    `results_in_scratch`: a command's `result` file may be anywhere in the scratch root, not only in the job's
    directory. `setup`: shell text the job runs first, for its commands (`_setup_lines`; the facility's `block_setup`).
    A node of a job of several that is reached over ssh does not have what it exported.

    A swarm's jobs say more. `dead_man_s`: its nodes' lease, which the swarm's owner renews (None: the job's walltime,
    with nobody to renew it). `slices_per_node`: each node cut into so many shares, `gpus_per_slice` GPUs in each (None:
    as many as divide evenly). `scheduler`: the one its script is for, which the terms the user confirmed name (None:
    the bound facility's). `request`: the lines the scheduler reads, below the facility's own, where the user confirmed
    them word for word (empty: written from `spec`). `comment`: what the script says it is.

    ValueError where one of them could not go into a script."""
    job_id: str
    holder: str
    spec: sched_jobs.Spec
    mailbox: str
    deadline_at: float
    idle_s: float = 0.0
    min_life_s: float = 0.0
    lead_only: bool = False
    whole_node: bool | None = None
    results_in_scratch: bool = False
    setup: str = ""
    dead_man_s: int | None = None
    slices_per_node: int = 1
    gpus_per_slice: int | None = None
    scheduler: str | None = None
    request: tuple[str, ...] = ()
    comment: str = ""

    def __post_init__(self) -> None:
        if not sched_channel.JOB_ID.match(self.job_id):
            raise ValueError(f"{self.job_id!r} is no job id (job-<12 hex>)")
        if not _HOLDER.match(self.holder):
            raise ValueError(f"holder {self.holder!r}: a plain name (letters, digits, . - and _; at most 64)")
        uuid.UUID(self.mailbox)
        if self.spec.array:
            raise ValueError("an array runs no node program: a job of its own for each")
        check_idle(self.idle_s, self.spec.nodes, self.lead_only)
        if self.slices_per_node < 1 or (self.gpus_per_slice is not None and self.gpus_per_slice < 0):
            raise ValueError(f"{self.slices_per_node} slices a node, {self.gpus_per_slice} GPUs each: not a cut")
        if self.lead_only and self.slices_per_node > 1:
            raise ValueError("lead_only gives the job one shell, and a node cut into slices has one for each")


_HOLDER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}\Z")


def script(app: AppCtx, job: NodeJob) -> str:
    """The job's frozen script. Its lease is its walltime, unless its owner renews one (`dead_man_s`): a job whose
    server is gone then finishes what it runs. Its walltime, its deadline and `idle_s` end it."""
    sched = sched_jobs.scheduler_of(app) if job.scheduler is None else job.scheduler
    head = (["#!/bin/bash", *sched_channel.facility_directives(app, sched), *job.request] if job.request else
            sched_jobs.job_header(app, job_id=job.job_id, spec=job.spec, scheduler=sched))
    return "\n".join([*head, *body(
        app, sched=sched, holder=job.holder, job_id=job.job_id, mailbox=job.mailbox, deadline_at=job.deadline_at,
        dead_man_s=math.ceil(job.spec.walltime_s) if job.dead_man_s is None else job.dead_man_s,
        whole_node=is_whole(head, job.whole_node), idle_s=job.idle_s, min_life_s=job.min_life_s,
        lead_only=job.lead_only, results_in_scratch=job.results_in_scratch,
        comment=job.comment or f"hpc-bridge {job.job_id} (for {job.holder})", setup=job.setup,
        slices_per_node=job.slices_per_node, gpus_per_slice=job.gpus_per_slice)]) + "\n"


async def submit(app: AppCtx, job: NodeJob, *, stands: Callable[[], str | None] | None = None) -> sched_jobs.JobSubmit:
    """The job's script written and submitted, once: its fate, on its row at once. An `unknown` one keeps its
    reservation, is found by its name at the meter's next reading, and must not be submitted again. A stop or cancel
    that came first wins; one that came meanwhile is sent at once. `stands`: asked right before the submit is sent; it
    is not where that answers why not."""
    led = ledger_of(app)
    try:
        text = script(app, job)
    except ValueError as exc:   # a launcher the facility names and hpc-bridge has not, a directive it refuses
        led.drop_reservation(job.job_id, reason=str(exc)[:300])
        return sched_jobs.JobSubmit("not_sent", "script_refused", why=str(exc), error=exc)
    ours = job.job_id not in app.jobs_admitting   # a stop meanwhile counts it as one that can still bill
    app.jobs_admitting.add(job.job_id)
    try:
        out = await sched_jobs.submit_reserved(app, job.job_id, text, job.spec, session_id=None,
                                               deadline=job.deadline_at, stands=stands)
    finally:
        if ours:
            app.jobs_admitting.discard(job.job_id)
    if out.cancelled is not None and out.native is not None:
        led.update_job(job.job_id, reason="a stop or cancel came while it was submitted: cancelled at once")
    if out.fate in ("submitted", "unknown"):
        stewards.ensure_rotation(app)   # its nodes use the facility home's credential from now on
    return out


# ---- hearing that it started -----------------------------------------------------------------------------------------

HEAR_S = 5.0      # one reading of a job's mailbox
LATE_S = 5.0      # …and what the exchange's client may take beside a call's own time (its first call builds it)
_LOOKED = re.compile(r"HPCB_NODE_BEGIN\n(.*?)HPCB_NODE_END", re.S)


class NoAnswer(RuntimeError):
    """Nothing was heard, and it proves nothing: a node that is starting, busy or cut off, the exchange or the login
    node out of reach, an answer that makes no sense. The job may be running, and so may what was asked of it. Where
    every agent this process asks is silent, its own listener may be the dead one: `exchange_of(app).reconnect(now)`
    has the next call build another."""


class MailboxGone(RuntimeError):
    """The exchange's own word that the mailbox is closed, or that it never had it. A node program that stops closes its
    own, its commands stopped first; whether its job ended is the scheduler's to say."""


@dataclass(frozen=True)
class Started:
    """A node program that runs, as it said itself: `agent`, its id on the exchange (what `run` and the others are
    given), its node's index and host, whether it is the lead, and when it began (its own clock). `ended`: it has
    ended since, for want of work (`idle_s`); only `look` can tell. `timings`: how long each step of its start took."""
    agent: str
    node: int
    host: str
    lead: bool
    began: float
    ended: bool = False
    timings: Mapping[str, Any] | None = field(default=None, compare=False)


@dataclass(frozen=True)
class Refused:
    """The job's node could not run the program: nothing was started there, and the job ends. `why`: what is missing and
    what to do, in words."""
    why: str
    host: str


def _is_index(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def started(rec: Mapping[str, Any]) -> Started | None:
    """What a node program said as it started. None for anything else: a record is data, whoever wrote it."""
    if not _is_index(rec.get("node")):
        return None
    try:
        timings = rec.get("timings") if isinstance(rec.get("timings"), dict) else None
        return Started(str(uuid.UUID(str(rec["counterpart"]))), int(rec["node"]), str(rec["host"]), rec["lead"] is True,
                       float(rec["began"]), ended="ended" in rec, timings=timings)
    except (KeyError, TypeError, ValueError):
        return None


def _unheard(exc: Exception) -> NoAnswer | MailboxGone:
    return (MailboxGone if stewards._gone(exc) else NoAnswer)(stewards._why(exc))


async def hear(app: AppCtx, mailbox: str, *, job_id: str, keep: Callable[[Started], None],
               budget_s: float = HEAR_S) -> None:
    """The events waiting in the job's mailbox: each of its nodes' `started` goes to `keep`. A read takes an event off
    the exchange, so each is handed over the moment it is read, and `keep` must have it in the ledger when it returns.
    What `keep` raises comes out as it is, and that event is not on the exchange any more: `look` finds the same. Its
    nodes' samples are kept here, however the read ended (telemetry on, else none), and what they advertise at once
    (telemetry on or not): as those of the job named `job_id`, whichever row counts it.

    NoAnswer or MailboxGone where the read itself failed. An empty mailbox is no failure: nothing is kept."""
    broke: list[Exception] = []
    samples: list[tuple[dict[str, Any], float]] = []

    def take(ev: dict[str, Any]) -> None:
        try:
            if ev.get("kind") == "started":
                if ev.get("job") == job_id and (got := started(ev)) is not None:
                    keep(got)
            elif ev.get("record") == job_id:
                if (sample := telemetry.sample_of(app, ev)) is not None:
                    samples.append((sample, sched_channel._now()))
                else:
                    services.take(ledger_of(app), "job", job_id, ev, sched_channel._now())
        except Exception as exc:
            broke.append(exc)
            raise

    failed: Exception | None = None
    try:
        async with asyncio.timeout(budget_s + LATE_S):   # (as in `_call`)
            await stewards._maybe(exchange.exchange_of(app).read_events(mailbox, take, budget_s=budget_s))
    except Exception as exc:  # noqa: BLE001 - whose failure it is, is said below
        failed = exc
    finally:
        if samples:
            telemetry.keep_samples(ledger_of(app), "job", job_id, samples)
    if broke:
        raise broke[0]
    if failed is not None:
        raise _unheard(failed) from failed


def origin_of(j: Mapping[str, Any]) -> str:
    """The row whose name the job of `j` carries: its own, or the one it was submitted for, where a later server took
    the block over (its script is in that row's directory)."""
    path = str(j.get("script_path") or "")
    name = posixpath.basename(posixpath.dirname(path)) if path else ""
    return name if sched_channel.JOB_ID.match(name) else str(j["id"])


async def read_box(app: AppCtx, row: Mapping[str, Any], *, budget_s: float) -> str:
    """The mailbox of the job that the ledger's row `row` counts, read once for the telemetry pass
    (`telemetry.read_once`), its samples kept as `hear` does. How it went, in the words of stewards.read_how: "read"
    (`box_read_at` set), "failed", "gone", "no_token", or "cut" (out of the pass's time: proves nothing).

    It is read once the job's lead is known: until then its first word is its owner's to read. Where that came from the
    job's directory (`look`), the event still waits here, and that the exchange gave it goes on the row (`heard_at`)."""
    if await stewards._no_token(app, budget_s / 2) is not None:
        return "no_token"
    led = ledger_of(app)

    def heard(said: Started) -> None:
        if said.lead and row.get("heard_at") is None:
            led.update_job(str(row["id"]), heard_at=sched_channel._now())
    try:
        await asyncio.wait_for(hear(app, str(row["mailbox"]), job_id=origin_of(row), keep=heard,
                                    budget_s=max(0.1, budget_s - 1.0)), budget_s)
    except MailboxGone:
        return "gone"
    except TimeoutError:
        return "cut" if budget_s < stewards.READ_FAIR_S else "failed"
    except NoAnswer:
        return "failed"
    led.update_job(str(row["id"]), box_read_at=sched_channel._now())
    return "read"


def _directory(app: AppCtx, job_id: str) -> str | None:
    """The job's directory on the facility, as the write of its script answered it. None: no script is written yet."""
    path = (ledger_of(app).job(job_id) or {}).get("script_path")
    return posixpath.dirname(str(path)) if path else None


async def look(app: AppCtx, job_id: str) -> Started | Refused | None:
    """What the job's lead left in the job's directory (`look_nodes`): that it started, or why it could not. None:
    neither yet."""
    return (await look_nodes(app, job_id, only=0)).get(0)


async def look_nodes(app: AppCtx, job_id: str, *, only: int | None = None,
                     read: Callable[[str], Awaitable[str]] | None = None, endpoint_id: str | None = None
                     ) -> dict[int, Started | Refused]:
    """What each node of the job left in the job's directory, by its index: that its program started, or why it could
    not. A node that said neither yet is not there. `only`: that node alone. Read over the login shape, by `read` where
    the caller has a way of its own to the job's facility (a swarm's, connected here or not), through the endpoint
    `endpoint_id` (None: the bound one). NoAnswer where the directory could not be read. After a refusal the next job's
    install there runs again (stewards.make_ready): the user may have put in place what was missing."""
    where = _directory(app, job_id)
    if where is None:
        return {}
    d, i = shlex.quote(where), "*" if only is None else str(only)
    cmd = (f"echo HPCB_NODE_BEGIN; for f in {d}/counterparts/node{i}.json {d}/refused.*.{i}.json; do "
           'cat "$f" 2>/dev/null; echo; done; echo HPCB_NODE_END')
    try:
        text = await read(cmd) if read is not None else sched_channel._text(await sched_channel._login(app, cmd))
    except Exception as exc:
        raise NoAnswer(stewards._why(exc)) from exc
    said = _LOOKED.search(text)
    if said is None:
        raise NoAnswer(f"{job_id}'s directory could not be read over the login shape")
    out: dict[int, Started | Refused] = {}
    for line in said.group(1).splitlines():
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        if not isinstance(rec, dict):
            continue
        if (up := started(rec)) is not None:
            out[up.node] = up
        elif (why := node_install.refusal(rec)) is not None and _is_index(rec.get("node")):
            stewards.local(app).ready.discard(endpoint_id or app.state.endpoint_id or "")
            out.setdefault(rec["node"], Refused(why, str(rec.get("host"))))
    return {n: got for n, got in out.items() if only in (None, n)}


# ---- the program's actions -------------------------------------------------------------------------------------------

CALL_TIMEOUT_S = 10.0         # a call's answer, a poll's own wait aside
INLINE_BYTES = 256 * 1024     # a command longer than this on the exchange goes to the job's directory first: the
                              # exchange takes no message over 1 MiB, whatever is in it


@dataclass(frozen=True)
class Taken:
    """The node has the command: `poll` its `ticket`."""
    ticket: str


@dataclass(frozen=True)
class Declined:
    """The program's own no, in its words (`why`).

    Of a `run`, nothing was started: `busy` (its session runs another command, `ticket`), `result_path` (its output
    cannot be kept there), `lead_only` (this node has no shell), `stopping` (the job is ending), `not_staged` (a long
    command could not be written to the job's directory). `maybe_ran`: except that the first ask went unanswered, and
    a job that is stopping does not say whether it had taken it. `no_command`: a `poll` for a ticket this node never
    gave. `other`: anything else."""
    reason: Literal["busy", "result_path", "lead_only", "stopping", "not_staged", "no_command", "other"]
    why: str
    ticket: str | None = None
    maybe_ran: bool = False


@dataclass(frozen=True)
class Answer:
    """A command as its node sees it. `rc`: its exit status once it is over (killed: hpc-bridge stopped it). `stdout`
    and `stderr`: each its last 8000 characters, `…_truncated` where there was more; `output` has the rest. `kept` and
    `stderr_kept`: the files a `run` with a `result` had them written to, once it is over. `running`: processes of any
    command on that node; `unread`: those it could not look at."""
    ticket: str
    state: Literal["running", "exited", "killed"]
    rc: int | None
    stdout: str
    stderr: str
    stdout_truncated: bool
    stderr_truncated: bool
    kept: Mapping[str, Any] | None
    stderr_kept: Mapping[str, Any] | None
    running: int
    unread: int


@dataclass(frozen=True)
class NodeStatus:
    """A node program as it describes itself: whose it is (`holder`), its node, and the tickets running in each session
    it has had. `ending`: why it is stopping ("idle", "deadline", …), `stopped` where it has."""
    holder: str
    node: int
    host: str
    lead: bool
    sessions: Mapping[str, Sequence[str]]
    running: int
    unread: int
    ending: str | None


async def _call(app: AppCtx, agent: str, action: str, args: dict[str, Any], timeout_s: float) -> dict[str, Any]:
    try:
        async with asyncio.timeout(timeout_s + LATE_S):   # 3.11's wait_for drops a cancel that meets the answer
            got = await exchange.exchange_of(app).call(agent, action, args, timeout=timeout_s)
    except Exception as exc:
        raise _unheard(exc) from exc
    return cast("dict[str, Any]", got)


def _declined(got: Mapping[str, Any], *, asked_before: bool = False) -> Declined | None:
    said = got.get("refused")
    if said is None:
        return None
    match str(said):
        case "busy":
            return Declined("busy", "its session runs another command", ticket=str(got.get("ticket")))
        case "result_path":
            return Declined("result_path", f"its output cannot be kept at {got.get('path')}: {got.get('why')}")
        case "lead_only":
            return Declined("lead_only", "commands run on the job's first node only")
        case text if text.startswith("this counterpart is stopping"):
            return Declined("stopping", text, maybe_ran=asked_before)
        case text if text.startswith("no command "):
            return Declined("no_command", text)
        case text:
            return Declined("other", text)


def _wire(command: str) -> int:
    """How long the command is on the exchange, which carries it as JSON in JSON in JSON."""
    return len(json.dumps(json.dumps(json.dumps(command))))


async def run(app: AppCtx, agent: str, command: str, *, job_id: str, session: str, request: str,
              result: str | None = None, wrapped: bool = False) -> Taken | Declined:
    """`command` started in `session` on the node of `agent`, its stdout and its stderr apart. `request` names this ask:
    a node that has it already answers the ticket it gave, so a `run` nobody answered is safe to ask again — once here,
    and by the caller after a NoAnswer, with the same `request`. `result`: a file on the facility for its whole output,
    its stderr beside it (`<result>.err`). `wrapped`: the command is composed as node_install.shell_command does.

    A command over INLINE_BYTES is written to the directory of the job (`job_id`) first, and sourced from there."""
    if _wire(command) > INLINE_BYTES:
        staged = await stage(app, job_id, command)
        if isinstance(staged, Declined):
            return staged
        command = f". {shlex.quote(staged)}"
    args = {"session": session, "command": command, "request": request, "wrapped": wrapped, "separate": True,
            **({"result": result} if result is not None else {})}
    asked_before = False
    try:
        got = await _call(app, agent, "run", args, CALL_TIMEOUT_S)
    except NoAnswer:
        asked_before = True
        got = await _call(app, agent, "run", args, CALL_TIMEOUT_S)
    if (no := _declined(got, asked_before=asked_before)) is not None:
        return no
    if not got.get("ticket"):
        raise NoAnswer(f"no ticket in the node's answer: {str(got)[:200]}")
    return Taken(str(got["ticket"]))


async def poll(app: AppCtx, agent: str, ticket: str, wait_s: float = 0.0) -> Answer | Declined:
    """The command of `ticket` as its node sees it, once it is over or `wait_s` has passed (a node waits 60 s at the
    most). A command with a `result` is over once its output is in the file."""
    got = await _call(app, agent, "poll", {"ticket": ticket, "wait_s": wait_s}, wait_s + CALL_TIMEOUT_S)
    if (no := _declined(got)) is not None:
        return no
    try:
        state = got["state"]
        if state not in ("running", "exited", "killed"):
            raise ValueError(state)
        return Answer(ticket=str(got["ticket"]), state=state, rc=None if got["rc"] is None else int(got["rc"]),
                      stdout=str(got["tail"]), stderr=str(got["stderr_tail"]),
                      stdout_truncated=got["truncated"] is True, stderr_truncated=got["stderr_truncated"] is True,
                      kept=got.get("result"), stderr_kept=got.get("stderr_result"), running=int(got["running"]),
                      unread=int(got["unread"]))
    except (KeyError, TypeError, ValueError) as exc:
        raise NoAnswer(f"no command's state in the node's answer ({stewards._why(exc)})") from exc


async def status(app: AppCtx, agent: str) -> NodeStatus | Declined:
    """The node program itself. A process that lost its place finds its commands here, by session; and an `agent` read
    from a file is this job's only where `holder` says so."""
    got = await _call(app, agent, "status", {}, CALL_TIMEOUT_S)
    if (no := _declined(got)) is not None:
        return no
    try:
        return NodeStatus(holder=str(got["swarm"]), node=int(got["node"]), host=str(got["host"]),
                          lead=got["lead"] is True,
                          sessions={str(k): [str(t) for t in v["running"]] for k, v in got["sessions"].items()},
                          running=int(got["running"]), unread=int(got["unread"]),
                          ending=str(got["winding"] or "stopped") if got["winding"] or got["stopped"] else None)
    except (AttributeError, KeyError, TypeError, ValueError) as exc:
        raise NoAnswer(f"no status in the node's answer ({stewards._why(exc)})") from exc


async def signal(app: AppCtx, agent: str, session: str, sig: str) -> Declined | int:
    """What the node runs in `session` told `sig` (TERM, INT, KILL …), its detached processes included: how many process
    groups had it. The session itself stays, with its other commands' answers."""
    got = await _call(app, agent, "signal", {"sig": sig, "session": session}, CALL_TIMEOUT_S)
    if (no := _declined(got)) is not None:
        return no
    try:
        return int(got["signalled"])
    except (KeyError, TypeError, ValueError) as exc:
        raise NoAnswer(f"no count of what was signalled in the node's answer ({stewards._why(exc)})") from exc


async def end(app: AppCtx, agent: str) -> Declined | None:
    """The job's lead told to stop its commands and end the job. None: it said it does. The scheduler's own cancel is
    what confirms an end, and what to use where the lead does not answer."""
    return _declined(await _call(app, agent, "end", {}, CALL_TIMEOUT_S))


# ---- a command's whole output ----------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Stream:
    """One of a command's two outputs. `whole`: `text` is all of it; else its end, and `why` there is no more. `open`:
    processes the command left behind could still write more, which is in no file."""
    text: str
    whole: bool = True
    why: str = ""
    open: bool = False


async def output(app: AppCtx, answer: Answer) -> tuple[Stream, Stream]:
    """A finished command's stdout and stderr, whole where they were kept: what the answer carries, else its file, read
    over the login shape and checked against what the node says it wrote. NoAnswer where the login shape gave none (the
    file is there for a later call)."""
    return (await _stream(app, answer.stdout, answer.stdout_truncated, answer.kept),
            await _stream(app, answer.stderr, answer.stderr_truncated, answer.stderr_kept))


async def _stream(app: AppCtx, tail: str, truncated: bool, kept: Mapping[str, Any] | None) -> Stream:
    if not truncated:
        return Stream(tail, open=bool(kept and kept.get("open")))
    if kept is None:
        return Stream(tail, whole=False, why="it was not kept in a file")
    try:
        text = await node_install.read_result(app, kept)
    except node_install.ResultUnread as exc:
        return Stream(tail, whole=False, why=str(exc))
    except Exception as exc:
        raise NoAnswer(stewards._why(exc)) from exc
    if kept.get("truncated"):
        return Stream(text, whole=False, why="its file holds the end only: it was longer than a node program keeps",
                      open=bool(kept.get("open")))
    return Stream(text, open=bool(kept.get("open")))


# ---- a command too long for the exchange -----------------------------------------------------------------------------

def command_file(directory: str, name: str, gz: str, sha256: str) -> dict[str, str]:
    """On the login node (a function task, sent as its source: self-contained): the command in `gz` (compressed,
    base64) as `<directory>/commands/<name>`, 0600, under its name only once it is whole. Its `path`, or its `error`."""
    import base64
    import gzip
    import hashlib
    import os
    import tempfile

    body = gzip.decompress(base64.b64decode(gz))
    if hashlib.sha256(body).hexdigest() != sha256:
        return {"error": "it did not arrive whole"}
    into = os.path.join(directory, "commands")
    try:
        try:
            os.mkdir(into, 0o700)   # never the job's directory itself: one that is gone is no place for a command
        except FileExistsError:
            pass
        fd, new = tempfile.mkstemp(dir=into)
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(body)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(new, os.path.join(into, name))
        except OSError:
            os.unlink(new)
            raise
    except OSError as exc:
        return {"error": exc.strerror or type(exc).__name__}
    return {"path": os.path.join(into, name)}


async def stage(app: AppCtx, job_id: str, command: str) -> str | Declined:
    """`command` in a file of the job's directory, over the login shape: its path there. Named for its content, so the
    same command asked again is the same file. NoAnswer where the login shape gave none."""
    from . import warmth

    where = _directory(app, job_id)
    if where is None:
        return Declined("not_staged", f"{job_id} has no directory on the facility yet")
    raw = command.encode()
    digest = hashlib.sha256(raw).hexdigest()
    try:
        fut = warmth._runner_for(app, "login").submit_function(
            command_file, where, f"{digest[:32]}.sh", base64.b64encode(gzip.compress(raw)).decode(), digest)
        got = await asyncio.to_thread(fut.result, node_install.UPLOAD_S)
    except Exception as exc:
        raise NoAnswer(stewards._why(exc)) from exc
    if "path" not in got:
        return Declined("not_staged", f"the command could not be written to {job_id}'s directory: {got.get('error')}")
    return str(got["path"])
