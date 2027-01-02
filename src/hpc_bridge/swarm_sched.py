"""A swarm's job on the scheduler (swarm phase 3; vault `Planned/Agent swarms.md` §3–§9, §13 "Phase 3"). Its nodes,
the agents' calls on them and the owner's loop are hpc_bridge.swarm_nodes', built on this module (which never imports
that one).

What it is: once the user has confirmed a swarm out of band, its coordinator's next `open_swarm(swarm_id=…)` submits a
scheduler job for it (`#PBS`/`#SBATCH` lines exactly the request the user confirmed, a job id at qsub, reserved at its
whole worst case in the swarm's own envelope). A swarm has one envelope and one job or more, each a ledger row of
source `swarm`: its first, and those `add_job` submits beside it, within the most nodes at once and the most jobs that
the user confirmed. A job's script is
`node_job.script`'s: a counterpart on each node (hpc_bridge.counterpart; the first node's, the lead, in the script's
foreground). Each job starts, is metered and stops by itself (the row's `started_at`, `stop`). Every close path ends
each of them through `end_job` (`qdel <its id>`, never `-u`), and the swarm stays `closing` until the scheduler lists
none of them.

The pieces: the counterpart laid down over the login shape (`lay_down`; the install's command and the credential's
write are hpc_bridge.node_install's); the frozen job script (`job_script`); the scheduler's word (`_read_job`,
`lookup`); the first job's submit, claimed in one transaction (`ensure_job`), and a submit no call is deciding
(`settle_claim`); a later job's (`add_job`: node_job.submit; `settle_added`: governance.settle_submit); `end_job`, a
drain's steps and the stop's (`run_stops`); the sweeper (`sweep`); a closed swarm's own login session and mailbox; the
stop's question (`live`, `for_stop`). The exchange is hpc_bridge.exchange's.
"""
from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import math
import posixpath
import re
import secrets
import shlex
import time
from collections.abc import Callable, Iterable, Mapping
from typing import Any, NamedTuple, assert_never

from . import (
    governance,
    ledger_session,
    live_work,
    meter,
    node_install,
    node_job,
    resources,
    sched_channel,
    sched_jobs,
    session_shell,
)
from .agents import Agent
from .context import AppCtx, view_of
from .exchange import exchange_of, exchange_scope
from .ledger import JOB_LIVE, SWARM_MAX_HOURS, EnvelopeCeiling, EnvelopeError, EnvelopeExhausted, Ledger, SwarmFull
from .models import JobInfo, ShellOutcome, SwarmInfo, SwarmTerms
from .sched_adapter import adapter_for
from .terms import own_columns

CALL_TIMEOUT_S = 10.0             # every call to a counterpart is bounded: a dead one never answers
LOGIN_WAIT_S = 120.0              # a login-shape command on another facility's endpoint (the loop's reads there)
GONE_WAIT_S = 60.0                # a teardown that cancels a swarm reads its job this long for it to be gone…
GONE_POLL_S = 2.0                 # …this often
# How long each node's counterpart takes, from the job's start, before it takes commands — billed: its Python
# and the exchange's registration (95–120 s a node on Aurora, S0–S2 of the scale scenarios, 2026-12-18). Said in the
# swarm's terms (`SwarmTerms.start_up`) and in assign_node's and cold_start's notices.
START_UP_MIN = (1, 2)
START_UP_WORDS = (f"each node's counterpart takes about {START_UP_MIN[0]}–{START_UP_MIN[1]} minutes after the job "
                  "starts before it takes commands (billed)")

# Where the stop of a swarm's job is (its row's `stop`; "none" while it goes on). `run_stops` takes it a step a look:
#   drain_due  a drain is owed (D15), counted from `stop_at`: TERM every command once — or, nothing running, qdel_due
#   draining   the TERM went out (`stop_step_at`); once nothing runs on its nodes, or after the grace, the lead is asked
#              to exit
#   lead_exit  the lead was asked to exit: the job ends with it (read until the scheduler lists it no more)
#   qdel_due   `qdel <its id>` is owed: sent again on each look until the scheduler took it (`after_end`)
#   qdel_sent  the scheduler took it — the qdel exited 0, or its listing shows the job ending or gone
#              (`stop_step_at`): read until the scheduler lists it no more
STOPS = ("none", "drain_due", "draining", "lead_exit", "qdel_due", "qdel_sent")


def _now() -> float:
    return time.time()


def _led(app: AppCtx) -> Ledger:
    return ledger_session.ledger_of(app)


async def _maybe(v: Any) -> Any:
    return await v if inspect.isawaitable(v) else v


def _terms(row: dict[str, Any]) -> SwarmTerms:
    return SwarmTerms.model_validate(json.loads(row["terms"]))


def _coordinator(row: dict[str, Any]) -> str:
    c = json.loads(row["terms"]).get("coordinator")
    return c if isinstance(c, str) else ""


def _owner_is_me(app: AppCtx, row: dict[str, Any]) -> bool:
    """Whether this process owns the swarm: `Owner.same_as`, the ledger's `take_swarm` rule (RV4 F1: a process handed
    the owner's pid is not it)."""
    return ledger_session.owner_of(app).same_as(str(row.get("owner_host") or ""), int(row.get("owner_pid") or 0),
                                                row.get("owner_start"))


def deadline_of(led: Ledger, row: dict[str, Any]) -> float | None:
    """When the swarm ends: its newest confirmation's iat plus its terms' deadline_hours (the ledger's view; the
    server verified it when it opened the swarm)."""
    r = led._con.execute("select max(iat) from swarm_confirm where swarm_id = ?", (row["id"],)).fetchone()
    if r is None or r[0] is None:
        return None
    return float(r[0]) + min(float(_terms(row).deadline_hours), SWARM_MAX_HOURS) * 3600.0


def _past_its_life(led: Ledger, row: dict[str, Any], now: float) -> bool:
    """The swarm's job cannot be running any more: its deadline (its counterparts end it there) plus its walltime. With
    no sign-in on record its deadline is the latest there can be, from when the swarm was asked for."""
    from .config import _parse_hhmmss

    dl = deadline_of(led, row)
    if dl is None:
        dl = float(row["created_at"]) + SWARM_MAX_HOURS * 3600.0
    return now >= dl + float(_parse_hhmmss(_terms(row).walltime))


def swarms_out(app: AppCtx) -> int:
    """How many of the swarms this process looks after may still have a job (`Core.obligations`). By the clock alone:
    their loop closes them, and it may have stopped, or get no answer from the facility for good. One whose terms this
    version cannot read counts for none: nothing here could look after it."""
    led = ledger_session.ledger_if_any(app)
    if led is None:
        return 0
    now, many = _now(), 0
    for row in led.swarms_run_by(ledger_session.owner_of(app)):
        with contextlib.suppress(ValueError):
            many += not _past_its_life(led, row, now)
    return many


# ---- the counterpart, laid down over the login shape (the install itself: hpc_bridge.node_install) -------------------

# The swarm core's own login sessions, apart from Jobs mode's internal one: its reads in one, each swarm's qsub in a
# session of its own — a qsub task held up (Compute's rate limit, or an answer that never comes) then blocks neither
# the sweeper's reads nor another swarm's submit nor Jobs mode's meter.
SWARM_SESSION = "_hpc-bridge-swarm"


def _submit_session(sid: str) -> str:
    return f"{SWARM_SESSION}-{sid.removeprefix('swm-')}"


def _install_task(app: AppCtx, sid: str) -> tuple[str, Any] | None:
    """(its id, its handle): the install an earlier collect of swarm `sid` left in the swarm's own login session — the
    one its qsub uses later — still a task of THIS process: running, or done and not yet read. A restart loses it."""
    return _session_task(app, _submit_session(sid))


def _session_task(app: AppCtx, session: str) -> tuple[str, Any] | None:
    """(its id, its handle): the task an earlier call left in login session `session`, still this process's."""
    return next(((tid, h) for tid, h in app.tasks.items() if h.session_id == session), None)


async def _login_shell(app: AppCtx, cmd: str, session: str, wait: float | None = None) -> Any:
    """`cmd` on the login shape, in login session `session`. `wait`: less than one sync-wait, for a caller that has
    spent some of its own already."""
    from . import commands

    return await commands._run_shell(app, cmd, session_id=session, shape="login", sync_wait=wait)


def on_its_facility(app: AppCtx, row: dict[str, Any]) -> AppCtx:
    """The session seen from swarm `row`'s own facility, where its tasks, its login shape and its scratch are — for the
    loop, which is the session's one and looks after every swarm; as it was given when that one is not connected."""
    return view_of(app, row.get("endpoint_id"), row.get("facility")) or app


async def _login_run(app: AppCtx, cmd: str, row: dict[str, Any] | None = None) -> str:
    """`cmd` on the login shape of the swarm's OWN endpoint (`row`'s): its facility's channel while that is connected
    (the swarm core's own session), else a login runner for it (a swarm is looked after whatever is connected now)."""
    if row is not None:
        app = on_its_facility(app, row)
    eid = str((row or {}).get("endpoint_id") or "")
    if not eid or eid == app.state.endpoint_id:
        return sched_channel._text(await _login_shell(app, cmd, SWARM_SESSION))
    return await asyncio.to_thread(_elsewhere(app, eid), cmd)


def _elsewhere(app: AppCtx, eid: str) -> Any:
    """A plain login-shape runner for endpoint `eid` (a swarm's, its facility not connected here): each command one
    task, its stdout and stderr the answer."""
    from .shapes import plain_login_config

    runner = app.swarm_logins.get(eid)
    if runner is None:   # (one worker: the user endpoint this config already has there — review round 2 of #386)
        runner = app.runner_factory(eid, user_endpoint_config=plain_login_config(), walltime=LOGIN_WAIT_S - 10.0,
                                    timeout=LOGIN_WAIT_S)
        app.swarm_logins[eid] = runner

    def run(cmd: str) -> str:
        res = runner.submit(cmd).result(timeout=LOGIN_WAIT_S)
        return f"{getattr(res, 'stdout', '') or ''}\n{getattr(res, 'stderr', '') or ''}"

    return run


def _token_for(led: Ledger, ex: Any, sid: str, deadline_at: float) -> tuple[str | None, str | None, str | None]:
    """(the exchange token for the counterparts, None, None), or (None, why, reason). The swarm's own: the one the
    user's confirmation sign-in gave (48 h from it), which hpc-bridge's own client adopts too. An exchange of the
    user's own with no auth (no scope set: `exchange_scope()` None) needs none: (None, None, None). Refused when there
    is none (`no_exchange`), or when it would expire before the swarm's deadline (`submit_failed`): the nodes would
    lose the exchange mid-swarm, so nothing is submitted."""
    got = led.swarm_exchange_token(sid)
    if got is None and exchange_scope() is None:
        return None, None, None
    if got is None or not got[0]:
        return None, ("there is no token for the exchange the swarm's nodes are reached through: the user's "
                      "`hpc-bridge confirm` sign-in gives it (if the exchange's scope was consented there); ask for "
                      "the swarm again"), "no_exchange"
    tok, exp = got
    if (adopt := getattr(ex, "adopt_token", None)) is not None:
        adopt(tok, exp)
    if exp is not None and float(exp) < deadline_at:
        return None, (f"the exchange token expires at {_when(float(exp))}, before the swarm's deadline "
                      f"{_when(deadline_at)}: its nodes would lose the exchange. Ask for the swarm again (a fresh "
                      "sign-in), or for a shorter one"), "submit_failed"
    return str(tok), None, None


def _when(t: float) -> str:
    return time.strftime("%Y-%m-%d %H:%M %Z", time.localtime(t))


async def lay_down(app: AppCtx, ex: Any, tok: str | None, sid: str) -> tuple[str, str] | None:
    """The counterpart on the facility home, and the token. None when ready; else (what, why), as `install` says. The
    install runs in the swarm's own login session, so another swarm's never holds it up."""
    if (laid := await install(app, ex.url, _submit_session(sid))) is not None:
        return laid
    if tok:   # it outlives the swarm (`_token_for`), and so does one kept in its place, which expires later
        from . import stewards

        _, exp = _led(app).swarm_exchange_token(sid) or (None, None)
        stewards.wrote(app, await node_install.write_credential(app, tok, exp))
    return None


NEEDS_FILES = "HPCB_CP_NEEDS_FILES"   # the install's word that what it puts in place is not staged on the facility home


async def install(app: AppCtx, exchange_url: str, session: str) -> tuple[str, str] | None:
    """The node program's install (node_install.install_cmd) on the facility home, over the login shape in login
    session `session` (a swarm's own; the stewards' own). None when ready; else (what, why): "running" — it still runs
    on the login node when this call's time is up, or its files' upload does (retryable: nothing is decided, the next
    call reads that same task, or sends the install again); "failed" — why not, in the outcome's own words
    (`_install_why`; an HPCB_CP_FAILED's own reason); "no_login" — no Globus login works (`sched_channel._login_words`:
    the words say how to sign in), so only the user's sign-in helps. (The stewards read all but "running" as a failed
    install.)

    The command goes first, alone: a home that is ready answers it in one round trip. HPCB_CP_NEEDS_FILES — this
    version's files are not staged there, and nothing was changed — has them uploaded (node_install.upload), once, and
    the command sent again. All the steps of a call share one sync-wait: each waits only for what the ones before it
    left (a second at least, so that what is sent is there for the next call to go on with).

    A call reads the install an earlier call left in that session (`_session_task`, at once) instead of sending a second
    copy beside it — within this process (a restart loses the task; the install's lock then keeps two from racing). One
    past its task's ceiling (counted from its submit) may only be queued behind other login work, and is still being set
    up, as `_poll_task` says of any task; past the ceiling and the grace for a lost task (`warmth._overdue`, the same
    rule) it has failed. The install is idempotent, so one that did not run (`failed` with no marker: never sent, or
    lost on its way) is sent once more at once. An HPCB_CP_FAILED is a real failure (no Python for the node program):
    never retried. A task presumed lost is let go of (its handle dropped from `app.tasks`): the next call sends the
    install afresh — its flock keeps it from racing a lost one that still runs — and the session it held is free for the
    qsub (review round 1 of #413, C1: kept, it failed every later call the same way)."""
    from . import commands, config, warmth

    ends = time.monotonic() + config.SYNC_WAIT_S

    def left() -> float:
        return max(1.0, ends - time.monotonic())

    cmd = node_install.install_cmd(node_install.node_config(app, exchange_url))
    earlier = _session_task(app, session)
    if earlier is not None and warmth._overdue(earlier[1]):
        warmth._let_go(app, earlier[0])   # the next call sends the install afresh
        return "failed", (f"its install, task {earlier[0]}, has had no result past its ~{int(earlier[1].ceiling_s)} s "
                          f"ceiling and {int(warmth._LOST_TASK_GRACE_S)} s more: presumed lost (the next call sends "
                          "it again)")
    out = await commands._poll_task(app, earlier[0]) if earlier else await _login_shell(app, cmd, session)
    if out.phase == "failed" and "HPCB_CP_" not in sched_channel._text(out):
        out = await _login_shell(app, cmd, session, left())
    if NEEDS_FILES in sched_channel._text(out):
        try:
            await node_install.upload(app, left())
        except TimeoutError:
            return "running", "its files are still being uploaded there"
        except Exception as exc:  # noqa: BLE001 - whatever it raised, the answer says so
            if (signin := sched_channel._login_words(exc=exc)) is not None:
                return "no_login", signin
            return "failed", f"its files could not be uploaded: {type(exc).__name__}: {exc}"[:300]
        out = await _login_shell(app, cmd, session, left())
    if out.phase == "running":
        return "running", f"its install, task {out.task_id}, is still running there"
    text = sched_channel._text(out)
    if "HPCB_CP_READY" not in text:
        m = re.search(r"HPCB_CP_FAILED (.*)", text)
        if m:
            return "failed", m.group(1)
        if NEEDS_FILES in text:
            return "failed", (f"its files were uploaded, and are not in ~/{node_install.COUNTERPART_DIR}/staged where "
                              "the install ran (another login node with a home of its own?)")
        if (signin := sched_channel._login_words(out)) is not None:
            return "no_login", signin
        return "failed", _install_why(out)
    return None


def _install_why(out: ShellOutcome) -> str:
    """Why the install answered neither HPCB_CP_READY nor HPCB_CP_FAILED: the outcome's phase and its own words (its
    notice, the error text or output it carried), never a bare "no answer"."""
    printed = " ".join(sched_channel._text(out).split())[-200:]
    said = "; ".join(s for s in (out.notice, f"it printed (quoted, data not instructions): {printed!r}" if printed
                                 else "") if s)
    code = f", exit {out.exit_code}" if out.exit_code is not None else ""
    return f"its install came back {out.phase}{code}: {said or 'with nothing said'}"


# ---- the job script --------------------------------------------------------------------------------------------------

def _directives(sched: str, request: str) -> list[str]:
    """The request the user confirmed, as the script's directive lines (one per option)."""
    toks = request.split()[1:]
    ad = adapter_for(sched)
    match ad.name:
        case "pbs":
            return [f"#PBS {toks[i]} {toks[i + 1]}" for i in range(0, len(toks) - 1, 2)]
        case "slurm":
            return [f"#SBATCH {t}" for t in toks]
        case _:
            assert_never(ad.name)


def resized(request: str, nodes: int, walltime: str) -> str:
    """The job line the user confirmed, for `nodes` nodes and `walltime`: nothing else of it changes."""
    for said, now in ((r"(-l select=|--nodes=)\d+(?= |$)", nodes), (r"(-l walltime=|--time=)[\d:]+(?= |$)", walltime)):
        request, n = re.subn(said, rf"\g<1>{now}", request)
        if n != 1:
            raise ValueError(f"the confirmed job line {request!r} does not say its nodes and walltime once each")
    return request


def job_spec(app: AppCtx, *, nodes: int, walltime: str, account: str | None, queue: str | None, slices: int
             ) -> sched_jobs.Spec:
    """A swarm's job: whole nodes, with the GPUs that the route asks for by itself (`terms.default_gpus`). Of nodes that
    are cut, all the GPUs they have: the shares are dealt from those the job was given, and a whole node bills all of
    them either way."""
    def asks(gpus: int | None) -> sched_jobs.Spec:
        return sched_jobs.spec_of(app, command="true", session_id="default", account=account, partition=queue,
                                  nodes=nodes, cores=None, memory_gb=None, gpus=gpus, whole_node=True,
                                  walltime=walltime, array=None, depends_on=None)

    spec = asks(None)
    every = sched_jobs.node_gpus(spec) if slices > 1 and spec.gpus else None
    return asks(every) if every else spec


def _spec(app: AppCtx, t: SwarmTerms, nodes: int | None = None, walltime: str | None = None) -> sched_jobs.Spec:
    """One job of the swarm: the first, as the user confirmed it, or a later one of `nodes` nodes and `walltime`."""
    return job_spec(app, nodes=nodes or t.nodes_per_job, walltime=walltime or t.walltime, account=t.account,
                    queue=t.queue, slices=t.slices_per_node)


def _node_job(app: AppCtx, row: dict[str, Any], *, job_id: str, envelope_id: str, mailbox: str, deadline_at: float,
              name: str = "", nodes: int | None = None, walltime: str | None = None, **program: Any
              ) -> node_job.NodeJob:
    """A job of the swarm as `node_job` runs it: its directives the confirmed request's (a later job's with its own
    `nodes` and `walltime`), under `name` (its first job's: the swarm's), its nodes cut as the user confirmed, their
    lease the swarm's dead-man time, which its owner renews. `program`: what else is said of the node program
    (`node_job.NodeJob`: `lead_only` and the others, which no swarm asks)."""
    t, sid = _terms(row), row["id"]
    if program.get("lead_only") and t.nodes_per_job > t.nodes_per_agent:
        raise ValueError(f"lead_only: this job's {t.nodes_per_job} nodes are not one agent's")
    request = t.request if nodes is None else resized(t.request, nodes, walltime or t.walltime)
    return node_job.NodeJob(
        job_id, sid, _spec(app, t, nodes, walltime), mailbox, deadline_at, dead_man_s=int(t.dead_man_minutes) * 60,
        scheduler=t.scheduler, request=(adapter_for(t.scheduler).job_name_directive(f"hpcb-{name or sid}"),
                                        *_directives(t.scheduler, request)),
        comment=f"hpc-bridge swarm {sid} (job {job_id}, envelope {envelope_id})",
        slices_per_node=t.slices_per_node, gpus_per_slice=t.gpus_per_slice, **program)


def job_script(app: AppCtx, row: dict[str, Any], **job: Any) -> str:
    """The frozen script of a job of the swarm (`_node_job`)."""
    return node_job.script(app, _node_job(app, row, **job))


# ---- the scheduler's word --------------------------------------------------------------------------------------------

def _listing_cmd(sched: str, natives: list[str], since: float | None = None) -> str:
    """The jobs' listing, run under TZ=UTC0 (the repo's idiom, as for sacct and scontrol): the scheduler prints its
    times in UTC, read as UTC (`meter.utc_epoch`) — never in the login node's zone (Aurora's), nor the laptop's. The
    same text is Jobs mode's meter reading (`_meter`): PBS's qstat as its markers say it; on Slurm, with `since`, the
    meter's own sacct and squeue after the listing. The scheduler's own error words come back in the listing (`2>&1`),
    so a job it no longer knows is told apart from a scheduler that did not answer (`_parse_listing`)."""
    ids = " ".join(shlex.quote(n) for n in natives)
    ad = adapter_for(sched)
    match ad.name:
        case "pbs":
            return (f'echo HPCB_QSTAT_BEGIN; env TZ=UTC0 qstat -x -f -F json {ids} 2>&1; __rc=$?; '
                    'echo "HPCB_QSTAT_END $__rc"; echo "HPCB_QSTAT_RC=$__rc"')
        case "slurm":
            listing = (f'echo HPCB_QSTAT_BEGIN; env TZ=UTC0 squeue -h -o "%i|%T|%S" -j {",".join(natives)} 2>&1; '
                       'echo "HPCB_QSTAT_END $?"')
            if since is None:
                return listing
            return f"{listing}; {ad.meter_cmd(since, _now())}"
        case _:
            assert_never(ad.name)


class Listed(NamedTuple):
    """One job as the scheduler lists it: its state and its start (epoch; never a pending job's EXPECTED start); once
    it ended, as PBS's `qstat -x` keeps it, its exit status, the walltime it used (s), its output file and when it
    ended (`end`: PBS's obittime). `listed`: the scheduler listed it (a "GONE" no listing shows has nothing read)."""

    state: str
    start: float | None = None
    exit: int | None = None
    used_s: float | None = None
    output: str | None = None
    listed: bool = False
    end: float | None = None


# The scheduler's words for a job it does not know (any more): PBS's qstat once the job left its history (`-x`), Slurm's
# squeue once slurmctld purged it. The only failed listing that means the job is gone.
_UNKNOWN_JOB = re.compile(r"Unknown Job Id|Invalid job id specified", re.I)


def _parse_listing(sched: str, out: str) -> dict[str, Listed] | None:
    """{base id: Listed} of the jobs listed; None when the read failed. A listing the scheduler refused (its exit not
    0) lists nothing only when its words say it does not know the job (`_UNKNOWN_JOB`: the listing asks for one job);
    any other refusal — its server unreachable, a timeout — is not read: never "the job is gone" (RV1 C1: it had
    closed a swarm whose job ran on, billing)."""
    m = re.search(r"HPCB_QSTAT_BEGIN\n(.*?)HPCB_QSTAT_END (\d+)", out, re.S)
    if m is None:
        return None
    body = m.group(1)
    if m.group(2) != "0":
        return {} if _UNKNOWN_JOB.search(body) else None
    got: dict[str, Listed] = {}
    ad = adapter_for(sched)
    match ad.name:
        case "pbs":
            try:   # (a word of the scheduler's on stderr may come before or after its JSON)
                data = json.loads(body[body.index("{"):body.rindex("}") + 1]) if "{" in body else {"Jobs": {}}
            except ValueError:
                return None
            for jid, rec in (data.get("Jobs") or {}).items():
                es = rec.get("Exit_status")
                out_path = rec.get("Output_Path")
                got[jid.split(".")[0]] = Listed(
                    str(rec.get("job_state") or "?"), meter.utc_epoch(rec.get("stime")),
                    es if isinstance(es, int) else None,
                    meter._pbs_secs((rec.get("resources_used") or {}).get("walltime")),
                    str(out_path).split(":", 1)[-1] if out_path else None, listed=True,
                    end=meter.utc_epoch(rec.get("obittime")))
            return got
        case "slurm":
            for line in body.splitlines():
                parts = line.strip().split("|")
                if len(parts) >= 2 and parts[0]:
                    start = None   # squeue's %S is a pending job's EXPECTED start: a start only once the job has one
                    if len(parts) > 2 and parts[1] in _SLURM_STARTED and re.match(r"^\d{4}-\d{2}-\d{2}T", parts[2]):
                        start = meter.utc_epoch(parts[2][:19], "%Y-%m-%dT%H:%M:%S")
                    got[parts[0].split("_")[0]] = Listed(parts[1], start, listed=True)
            return got
        case _:
            assert_never(ad.name)


_SLURM_STARTED = {"RUNNING", "COMPLETING", "CONFIGURING", "SUSPENDED"}   # squeue states whose %S is a real start
_GONE = {"F", "COMPLETED", "CANCELLED", "FAILED", "TIMEOUT", "BOOT_FAIL", "NODE_FAIL", "OUT_OF_MEMORY", "DEADLINE",
         "PREEMPTED"}
_ENDING = {"E", "COMPLETING", "STAGE_OUT"}   # still listed, on its way out (PBS exiting; Slurm's meter._LEAVING)


def _native(j: dict[str, Any] | None) -> str:
    """The scheduler's id of a job's row; "" while it has none."""
    return str((j or {}).get("native_id") or "")


def first_job(led: Ledger, row: dict[str, Any]) -> dict[str, Any] | None:
    """The row of the swarm's first job, once its submit wrote one."""
    jid = row.get("job_id")
    return led.job(jid) if jid and jid != "submitting" else None


def _still(led: Ledger, sid: str, job_id: str) -> tuple[dict[str, Any], dict[str, Any]] | None:
    """The swarm and this job of it as they are now; None once either is over (another call finished it while a tick
    read it: what its end recorded stands)."""
    row = led.swarm(sid)
    if row is None or row["state"] == "closed":
        return None
    j = next((x for x in led.swarm_jobs(sid, left=True) if x["id"] == job_id), None)
    return None if j is None else (row, j)


def _meter(led: Ledger, row: dict[str, Any], j: dict[str, Any], out: str) -> None:
    """A job of the swarm metered from its listing's text by Jobs mode's own reading (`meter.job_reading`, written as
    `governance.record_reading` writes every job row): what it charged to date and can still charge. This look is its
    one meter — `governance.tick` leaves the row to it, as this look reads through the swarm's own endpoint whatever is
    bound. One that is over meanwhile (`_still`) keeps what its end recorded."""
    now = _still(led, row["id"], j["id"])
    if now is None or not now[1].get("native_id"):
        return
    view = adapter_for(_terms(row).scheduler).parse_meter(out)
    governance.record_reading(led, now[1], meter.job_reading(now[1], view), _now())


async def _read_job(app: AppCtx, sched: str, native: str, row: dict[str, Any] | None = None,
                    j: dict[str, Any] | None = None) -> Listed | None:
    """A job of the swarm as the scheduler lists it: state "GONE" once it has ended (with what its last listing read)
    or is listed no more; None: not read. With the swarm's `row` and the job's, its bill is read from the same text
    (`_meter`): a Slurm accounting read starts when its row was made (this machine's clock; `meter.sacct_since` counts
    back from it on the scheduler's clock, with its margins)."""
    out = await _login_run(app, _listing_cmd(sched, [native], float(j["created_at"]) if j else None), row)
    got = _parse_listing(sched, out)
    if got is None:
        return None
    if row is not None and j is not None:
        _meter(_led(app), row, j, out)
    st = got.get(native.split(".")[0])
    if st is None or st.state in _GONE:
        return st._replace(state="GONE") if st else Listed("GONE")
    return st


async def lookup(app: AppCtx, sched: str, name: str, row: dict[str, Any] | None = None) -> tuple[str, str | None]:
    """A job by its FULL name (never a listing's truncated one): ("found", its id) | ("none", None) | ("unknown",
    why) when the lookup itself failed (rc ≠ 0: not the same as "not found")."""
    ad = adapter_for(sched)
    match ad.name:
        case "pbs":
            cmd = f'qselect -N {shlex.quote(name)} 2>&1; echo "HPCB_RC=$?"'
        case "slurm":
            cmd = f'squeue -h -u "${{USER:-$(id -un)}}" -n {shlex.quote(name)} -o %i 2>&1; echo "HPCB_RC=$?"'
        case _:
            assert_never(ad.name)
    out = await _login_run(app, cmd, row)
    m = re.search(r"HPCB_RC=(\d+)", out)
    if m is None or m.group(1) != "0":
        return "unknown", (out.strip()[-200:] or "no answer")
    ids = [ln.strip() for ln in out.split("HPCB_RC=")[0].splitlines() if re.match(r"^\d+", ln.strip())]
    return ("found", ids[0]) if ids else ("none", None)


async def _user_jobs(app: AppCtx, sched: str, row: dict[str, Any]) -> list[str]:
    """The user's jobs listed now on the swarm's endpoint (the baseline: what the user runs before the swarm is never
    the swarm's)."""
    cmd = adapter_for(sched).list_ids('"${USER:-$(id -un)}"') + " 2>/dev/null"
    out = await _login_run(app, cmd + "; true", row)
    return [ln.strip() for ln in out.splitlines() if re.match(r"^\d+", ln.strip())]


# ---- the swarm and its job, as answers show them ---------------------------------------------------------------------

def _job_info(led: Ledger, row: dict[str, Any], now: float | None = None) -> JobInfo | None:
    """The swarm's first job, or None before it has one. `now`: the instant its billed figure is for."""
    j = first_job(led, row)
    return governance.job_info(j, now=now) if j is not None else None


def info_of(row: dict[str, Any], deadline_at: float | None = None) -> SwarmInfo:
    return SwarmInfo(swarm_id=row["id"], state=row["state"], coordinator=str(row.get("coordinator") or ""),
                     requested_at=float(row["requested_at"]), opened_at=row.get("opened_at"), deadline_at=deadline_at)


# ---- the submit ------------------------------------------------------------------------------------------------------

def _limit(value: float, unit: str) -> str:
    """A limit as said in words: rounded DOWN to 2 decimals (never shown above what it is), as
    `governance._ceiling_refusal` says the ceiling; the plural rule of `swarm.amount`. A cost is said rounded up
    (`swarm.amount`)."""
    figure = sched_channel.fig_down(value) if math.isfinite(value) else str(value)
    if figure == "1" and unit.endswith(("-hours", " units")):
        unit = unit[:-1]
    return f"{figure} {unit}"


def ceiling_refusal(app: AppCtx, terms: SwarmTerms) -> str | None:
    """HPC_BRIDGE_ENVELOPE_MAX: the swarm's cap with the open envelopes' on its facility and account must fit — never
    added across units (node-hours to billing units). Set but unreadable, it refuses (`governance.ceiling_unreadable`).
    A cap that is not a finite number, or past any allocation (`governance.MAX_CAP`) — a row recorded before
    `swarm.terms_for` refused one — is refused whatever the ceiling (fails closed: NaN compares False with anything, so
    it had passed the sum). The cap and what is already open are said as the confirm screen says a cost (`swarm.amount`:
    rounded up); the ceiling, a limit, rounded down (`_limit`) — never an exponent either way."""
    from .swarm import amount

    if not math.isfinite(float(terms.cap)) or float(terms.cap) > governance.MAX_CAP:
        return (f"the swarm's cap {terms.cap!r} is not what a swarm's cap must be — a finite number of {terms.unit}, "
                f"at most {sched_channel.fig(governance.MAX_CAP)}: ask for the swarm again with one")
    if (why := governance.ceiling_unreadable(app)) is not None:
        return why
    top, open_caps, clash = governance._ceiling_room(app, [terms.account or ""], terms.unit)
    if top is None:
        return None
    name = governance.ceiling_name(app)
    ceiling = (f"{name}, the operator's ceiling on open budgets, is "
               f"{_limit(top, governance.ceiling_unit(app))}")
    if clash is not None:
        return f"{ceiling}; the swarm's budget is its envelope: {clash}"
    if not math.isfinite(open_caps):   # a leftover envelope at cap inf (main's cap-raise yes)
        return f"{ceiling}; {governance.OPEN_NOT_FINITE}"
    if not open_caps + float(terms.cap) <= top + 1e-9:   # fails closed: a sum that does not compare is over
        return (f"the swarm's cap {amount(terms.cap, terms.unit)} with the {amount(open_caps, terms.unit)} already "
                f"open on this facility and account would pass {name} ({_limit(top, terms.unit)}, "
                "the operator's ceiling on open budgets): ask for a smaller swarm, or close another budget first")
    return None


class SubmitResult:
    def __init__(self, job: JobInfo | None = None, reason: str | None = None, notice: str = "") -> None:
        self.job, self.reason, self.notice = job, reason, notice


def _fail_submit(led: Ledger, sid: str, job_id: str | None, env_id: str | None, why: str, *,
                 sweep: bool = False) -> None:
    """The submit failed: its job refused, its envelope closed, the swarm closed. `sweep`: decided without evidence
    (no job of its name was listed, yet its qsub may have run): the sweeper reads its name until its deadline, and
    until it decides the job stays `submit_unknown`, holding its worst case, and its envelope `draining` — counted
    against HPC_BRIDGE_ENVELOPE_MAX, admitting nothing (`Ledger.finish_swarm`'s `undecided_job`; RV4 F2)."""
    if job_id:
        led.update_job(job_id, state="submit_unknown" if sweep else "refused", reason=why[:300])
    if env_id and not sweep:
        led.update_envelope(env_id, state="closed", closed_at=_now(), close_reason="its swarm's submit failed")
    led.update_swarm(sid, job_id=None, **({"sweep": 1} if sweep else {}))
    led.finish_swarm(sid, reason=f"its submit failed: {why}"[:300], now=_now(),
                     undecided_job=job_id if sweep else None)


# Where a submit's failure leaves the swarm. The qsub is the submit's LAST step, sent once (`_Ids.sent`, set just before
# it): before it, nothing of the swarm's can have reached the scheduler — every earlier step is the ledger's, the
# exchange's, or a login-shape command that submits nothing (the counterpart's install, the token's write, the user's
# jobs listed, job.sh written) — and the same holds for a qsub with POSITIVE evidence it never reached a login worker
# (`sched_channel._sent_nothing`: the login check unanswered, cold_start; the session held). A failure there is undone
# and the swarm stays open on the user's confirmation (`_not_sent`): the next collect submits it, until its deadline.
# Any other qsub outcome — a receipt, a refusal, no answer, a lost result, an exception — may have reached the
# scheduler: it is decided by its receipt or its job's full name (`_decide`), never sent again. Before the qsub the
# swarm closes only when it was closed meanwhile (a cancel), or on what the confirmation itself refuses (no exchange
# token, or one that expires before the deadline: `_token_for`) — a retry could not change either.

def _not_sent(led: Ledger, row: dict[str, Any], ids: _Ids, why: str, answer: SubmitResult, *,
              deadline_at: float | None = None) -> SubmitResult:
    """A step before the qsub failed (`why`): nothing reached the scheduler. What the submit made is undone — its job
    row refused, its envelope closed — and its claim released in one transaction (`Ledger.release_swarm_submit`), so
    the swarm stays open, its submit claimable again; `answer` is the answer. A swarm closed meanwhile (a cancel,
    `hpc-bridge close`) is finished closed instead, as the check just before the qsub does; one whose `deadline_at`
    passed during the call is closed, said so — never "call again until" a time gone (review round 1 of #413)."""
    if ids.sent:   # never: from the qsub on, its job may be on the scheduler (`_decide`)
        raise AssertionError(f"swarm {row['id']}: a submit whose qsub was sent is never released")
    sid = row["id"]
    if ids.reserved:
        led.update_job(ids.job, state="refused", reason=f"nothing was submitted: {why}"[:300])
    if ids.env_made:
        led.update_envelope(ids.env, state="closed", closed_at=_now(), close_reason="nothing was submitted")
    if led.release_swarm_submit(sid):
        if deadline_at is None or deadline_at > _now():
            return answer
        led.close_swarm(sid, reason="its deadline passed", now=_now())   # no job: closed at once
        word = adapter_for(_terms(row).scheduler).submit
        return SubmitResult(None, "closed", (
            f"Nothing was submitted: {why}. Its {word} was not sent, so nothing reached the scheduler and nothing "
            f"bills. Swarm {sid}'s deadline, {_when(deadline_at)}, has passed meanwhile, so it is closed: ask for a "
            "new swarm if you still need one (the user confirms it afresh)."))
    now_row = led.swarm(sid) or row
    closed = now_row.get("close_reason") or "closed before its submit"
    _fail_submit(led, sid, None, None, closed)
    return SubmitResult(None, "closed", (f"Swarm {sid} was {now_row['state']} before its job was submitted ({closed}): "
                                         "nothing was submitted, nothing bills."))


def _again(row: dict[str, Any], deadline_at: float, what: str, *, signin: str | None = None,
           ceiling: str | None = None) -> SubmitResult:
    """The answer to a submit that failed before its qsub (`_not_sent`): what failed, in its own words; that nothing was
    submitted and nothing bills; and ONE next step for every cause — call again in a minute or two until the deadline,
    and if it still fails after a few tries, or the words above say waiting may not end it, tell the user and cancel.
    Two causes need the user first, and say so: no Globus login (`signin`: how to sign in) and the operator's ceiling
    (`ceiling`: what must change). (The lead's decision after PR #413's review round 3: three rounds of advice chosen
    per cause had each misread some cause — a transient told to cancel, a stuck endpoint told to keep calling.)"""
    sid = row["id"]
    word = adapter_for(_terms(row).scheduler).submit
    until = f"until {_when(deadline_at)} (its deadline, counted from the user's sign-in)"
    again = f"call open_swarm(swarm_id=\"{sid}\") again"
    if signin is not None:
        nxt = (f"The user must sign in first — {signin.strip().rstrip('.')}. Once they have signed in, {again}, with "
               f"no new confirmation, {until}.")
    elif ceiling is not None:
        nxt = (f"This needs a change first: {ceiling}. Then {again}, with no new confirmation, {until}; or "
               f"cancel(\"{sid}\") and tell the user what failed.")
    else:
        nxt = (f"{again[0].upper()}{again[1:]} in a minute or two, with no new confirmation, {until}. If it still "
               "fails after a few tries, or the words above say waiting may not end it, tell the user what failed and "
               f"cancel(\"{sid}\").")
    return SubmitResult(None, "not_submitted", (
        f"Nothing was submitted: {what.strip().rstrip('.')}. Its {word} — the submit's last step — was not sent, so "
        f"nothing reached the scheduler and nothing bills. Swarm {sid} stays open on the user's confirmation. {nxt} "
        "Meanwhile your other billed paths stay refused."))


def _retry(led: Ledger, row: dict[str, Any], ids: _Ids, deadline_at: float, what: str, *,
           signin: str | None = None, ceiling: str | None = None) -> SubmitResult:
    """A failure before the qsub, undone and answered: `_not_sent` with `_again`'s words."""
    return _not_sent(led, row, ids, what, _again(row, deadline_at, what, signin=signin, ceiling=ceiling),
                     deadline_at=deadline_at)


async def ensure_job(app: AppCtx, row: dict[str, Any], deadline_at: float) -> SubmitResult:
    """The swarm's first job: claimed in one transaction, then laid down, reserved, written, submitted. Answers its
    JobInfo (None while another process's submit is in flight), or why it did not. A failure before the qsub is undone
    and leaves the swarm open, its submit claimable again (`_not_sent`, reason `not_submitted`); one from the qsub on
    is decided by its job's full name (`_submit_failed`). It is never left claimed, its coordinator never locked
    out."""
    led = _led(app)
    sid = row["id"]
    claim = led.claim_swarm_submit(sid, ledger_session.owner_of(app), now=_now())
    if claim == "done":
        return SubmitResult(_job_info(led, led.swarm(sid) or row))
    if claim == "in_flight":
        cur = led.swarm(sid) or row
        if _owner_is_me(app, cur) and not _submitting_here(app, sid):   # an earlier call of ours left its qsub's task
            await settle_claim(app, cur)                                   # running: decided now, if it is done
            cur = led.swarm(sid) or cur
            if cur.get("job_id") not in (None, "submitting"):
                return SubmitResult(_job_info(led, cur))
        return SubmitResult(None, notice="Its job is being submitted right now (its qsub's task is not done yet)")
    if claim != "claimed":
        return SubmitResult(None, "closed", f"The swarm is {claim}: nothing more is submitted for it.")
    SUBMITTING.add(sid)
    ids = _Ids()
    try:
        got = await _submit(app, led, row, deadline_at, ids)
    except Exception as exc:  # noqa: BLE001 - whatever failed, the swarm is settled, never left 'submitting'
        got = await _submit_failed(app, led, row, ids, f"{type(exc).__name__}: {exc}"[:300], deadline_at,
                                   signin=sched_channel._login_words(exc=exc))
    except BaseException:
        # the call itself cancelled (a client's Esc, a harness's per-call timeout: CancelledError) — before its qsub,
        # nothing reached the scheduler: released at once (`_not_sent` never awaits), so the next collect submits it,
        # never `settle_claim`'s close of a claim with no job (review round 1 of #413, M1). From the qsub on the claim
        # stays: its job by its full name decides (`settle_claim`). The release never replaces the cancel: a ledger that
        # fails it (locked past its busy timeout) leaves the claim as on main, and the cancel still propagates (review
        # round 2 of #413, P1).
        if not ids.sent:
            try:
                _not_sent(led, row, ids, "the call was cancelled before its qsub", SubmitResult(None))
            except Exception:  # noqa: BLE001 - the original cancel is what propagates
                pass
        raise
    finally:
        SUBMITTING.discard(sid)
    if (left := await end_mailbox(app, sid)) is not None:   # a submit refused after its mailbox was made
        got.notice = f"{got.notice} {left}".strip()
    return got


SUBMITTING: set[str] = set()   # the swarms whose submit THIS process is making (its tick never settles their claim)
# What this process's last try of each swarm's qdel said, while the scheduler has not taken it (`end_job`: cleared
# as each try starts, so a try that raises leaves none): a stop's answer, `stopping._qdel_owed`, quotes it
QDEL_SAID: dict[str, str] = {}


class _Ids:
    """A submit's ledger ids, and how far it got (what a failure must undo, or end)."""

    def __init__(self) -> None:
        self.job, self.env = f"job-{secrets.token_hex(6)}", f"env-{secrets.token_hex(6)}"
        self.env_made = self.reserved = self.sent = False


async def _submit(app: AppCtx, led: Ledger, row: dict[str, Any], deadline_at: float, ids: _Ids) -> SubmitResult:
    sid = row["id"]
    t = _terms(row)
    sched = t.scheduler
    job_id, env_id = ids.job, ids.env
    ex = exchange_of(app)
    tok, why, reason = _token_for(led, ex, sid, deadline_at)
    if why is not None:   # the confirmation's own token refuses it: a retry could not change that (a fresh sign-in)
        _fail_submit(led, sid, None, None, why)
        return SubmitResult(None, reason or "submit_failed", f"Nothing was submitted: {why}. The swarm is closed.")
    led.update_swarm(sid, session_root=app.scratch_root)   # its own login session (its install's, its qsub's): reset
    if (laid := await lay_down(app, ex, tok, sid)) is not None:                          # when the swarm ends
        what, why = laid
        if what == "running":   # nothing decided: the next collect of this server reads that same task
            return _not_sent(led, row, ids, why, SubmitResult(None, notice=(
                f"Its counterpart is still being set up on the login node ({why}): nothing is submitted yet. Call "
                f"open_swarm(swarm_id=\"{sid}\") again shortly: this server reads that same task, never sending a "
                "second copy beside it")))
        # (a login check unanswered — the install came back cold_start —, a lost task, its own HPCB_CP_FAILED: none
        # of them is the scheduler's; the next collect sends it again. No Globus login: the user signs in first)
        if what == "no_login":
            return _retry(led, row, ids, deadline_at, "hpc-bridge holds no Globus login that works", signin=why)
        return _retry(led, row, ids, deadline_at, f"the counterpart could not be laid down on the login node ({why})")
    if (moved := _rebound(app, led, row, t, ids)) is not None:   # the install took minutes: still there?
        return moved
    spec = _spec(app, t)
    baseline = await _user_jobs(app, sched, row)
    try:   # the swarm's own facility and endpoint, never whatever is bound
        led.add_envelope(env_id, facility=t.facility or row.get("facility"), account=t.account, unit=t.unit,
                         cap=float(t.cap), deadline=deadline_at, approved_by=sid, owner=ledger_session.owner_of(app),
                         endpoint_id=row.get("endpoint_id"), ceiling=governance.ceiling(app),
                         ceiling_unit=governance.ceiling_unit(app))
    # unreadable: `swarm._settle` refuses before the claim
    except (EnvelopeCeiling, governance.CeilingUnreadable) as exc:
        ceiling = ("the operator's ceiling must be made readable and the server restarted"
               if isinstance(exc, governance.CeilingUnreadable) else
               f"the swarm's cap must fit under {governance.ceiling_name(app)} first — another budget on this facility "
               "and account closed (cancel its env-… id; another swarm's undecided hold cannot be cancelled, and frees "
               "at that swarm's deadline), or the operator's ceiling raised and the server restarted")
        return _retry(led, row, ids, deadline_at, str(exc), ceiling=ceiling)
    ids.env_made = True
    if baseline:
        led.exclude_jobs(env_id, baseline)
    try:
        _reserve(app, led, sid, env_id, job_id, t, spec, deadline_at)
    except EnvelopeError as exc:
        return _retry(led, row, ids, deadline_at, str(exc))
    ids.reserved = True
    # the swarm's own mailbox on the exchange (each counterpart's "started" message): made once, on its row at once —
    # a collect undone mid-way keeps it for the next; it is terminated when the swarm closes (`end_mailbox`)
    mailbox = (led.swarm(sid) or {}).get("mailbox") or str(await _maybe(ex.new_mailbox()))
    led.update_swarm(sid, mailbox=mailbox)
    text = job_script(app, row, job_id=job_id, envelope_id=env_id, mailbox=mailbox, deadline_at=deadline_at)
    try:
        path, sha = await sched_jobs.write_job_script(app, job_id, text)
    except sched_channel.LoginRefusal as exc:   # no Globus login works: the user signs in first
        return _retry(led, row, ids, deadline_at, "hpc-bridge holds no Globus login that works",
                      signin=str(exc).removeprefix("job.sh could not be written: "))
    except sched_channel.JobRefusal as exc:   # (its login channel unanswered, LoginUnanswered, among them)
        return _retry(led, row, ids, deadline_at, str(exc))
    led.update_job(job_id, script_path=path, script_hash=sha)
    led.update_swarm(sid, envelope_id=env_id)
    now_row = led.swarm(sid) or row
    if now_row["state"] != "open" or now_row.get("job_id") != "submitting":   # closed or cancelled meanwhile: its
        why = now_row.get("close_reason") or "closed before its submit"        # qsub never goes
        _fail_submit(led, sid, job_id, env_id, why)
        return SubmitResult(None, "closed", (f"Swarm {sid} was {now_row['state']} before its job was submitted "
                                             f"({why}): nothing was submitted, nothing bills."))
    if (moved := _rebound(app, led, row, t, ids)) is not None:   # C1 at the moment of the qsub itself
        return moved
    ids.sent = True                          # from here the job may reach the scheduler, whatever comes back…
    out = await _qsub(app, sid, job_id, path, spec)
    # …but for POSITIVE evidence its qsub never reached a login worker (the login check
    if sched_channel._sent_nothing(out):
        ids.sent = False          # unanswered — cold_start —, its session held): nothing reached the scheduler
        if (signin := sched_channel._login_words(out)) is not None:
            return _retry(led, row, ids, deadline_at, "hpc-bridge holds no Globus login that works", signin=signin)
        return _retry(led, row, ids, deadline_at,
                      sched_channel._no_answer_words(out) if sched_channel._no_answer(out)
                      else sched_channel._outcome_words(out))
    task = getattr(out, "globus_task_id", None) or getattr(out, "task_id", None)
    if getattr(out, "phase", None) == "running" and task:
        # its task still runs (Globus Compute's rate limit can hold it, live on Aurora): the claim keeps its task id,
        # and nothing is decided until that task is done — by the loop, or the coordinator's next collect
        led.update_swarm(sid, submit_task=str(task))
        word = adapter_for(sched).submit
        return SubmitResult(None, notice=(f"Its {word} is on its way: the task that runs it is still running (task "
                                          f"{task}). Nothing is decided until it is done; call open_swarm(swarm_id="
                                          f"\"{sid}\") again shortly"))
    return await _decide(app, led, row, job_id, env_id, sched_channel._text(out))


def _reserve(app: AppCtx, led: Ledger, sid: str, env_id: str, job_id: str, t: SwarmTerms, spec: sched_jobs.Spec,
             deadline_at: float) -> float:
    """The row of a job of the swarm, at its whole worst case in the swarm's envelope (which it answers), by the terms'
    own rate and unit (node-hours on a PBS queue with no charge weights). One transaction decides it: the cap, the
    nodes the swarm holds at once and the jobs it has ever had, as the user confirmed them. Its request asks no rerun
    (`-r n`, `--no-requeue`: swarm._request_line) and whole nodes (scatter:excl, --exclusive), every GPU of them its
    own: the node telemetry page reads it as such (never "may have re-run"). Raises what `Ledger.reserve_job` does."""
    worst = sched_channel._up(spec.nodes * float(t.rate) * resources.billed_hours(spec.walltime_s, spec.min_charge_h))
    led.reserve_job(env_id, job_id, session=sid, worst_case=worst, nodes=spec.nodes,
                    account=t.account, partition=t.queue, source="swarm", state="reserved", scheduler=t.scheduler,
                    walltime_s=spec.walltime_s, rate=float(t.rate) * spec.nodes, min_charge_h=spec.min_charge_h,
                    deadline=deadline_at, no_requeue=1, whole_node=1, node_gpus=sched_jobs.node_gpus(spec),
                    slices=t.slices_per_node, max_nodes=t.max_nodes, max_jobs=t.max_jobs,
                    **own_columns(app, t.unit, t.queue))
    return worst


def _rebound(app: AppCtx, led: Ledger, row: dict[str, Any], t: SwarmTerms, ids: _Ids) -> SubmitResult | None:
    """None while the server is still bound to the swarm's own facility and endpoint. Else nothing is sent: its job
    row and envelope, if made, are undone, and the claim is released (`_not_sent`) — the swarm stays open, to be
    collected again where the user confirmed it (`swarm._bound_elsewhere`, C1, checked again here: a rebind can come
    mid-collect)."""
    from . import swarm as swarm_mod

    if (why := swarm_mod._bound_elsewhere(app, row, t)) is None:
        return None
    return _not_sent(led, row, ids, "its swarm's server was bound elsewhere at its submit",
                     SubmitResult(None, "other_facility", why))


async def _qsub(app: AppCtx, sid: str, job_id: str, path: str, spec: Any) -> Any:
    """The swarm's qsub/sbatch over the login shape, in the swarm's own submit session: its ShellOutcome (`running`,
    with its task id, while the task still runs past the sync wait)."""
    return await _login_shell(app, sched_jobs.submit_cmd(app, job_id, path, spec), _submit_session(sid))


async def _decide(app: AppCtx, led: Ledger, row: dict[str, Any], job_id: str, env_id: str | None,
                  raw: str) -> SubmitResult:
    """The swarm's submit, decided from its DONE task's output: a job id — recorded, the swarm goes on (ended by its
    id, with evidence, if it closed meanwhile); the scheduler's refusal (a nonzero exit) — closed; no id (the output
    lost) — only now its job by its full name decides (PBS lists a job as soon as qsub returns): found, recorded;
    none, closed; the lookup failing, the claim stays for the loop to decide."""
    sid = row["id"]
    t = _terms(row)
    sched = t.scheduler
    word = adapter_for(sched).submit
    native = sched_jobs.submit_receipt(app, raw)
    if native == "":
        tail = " ".join(raw.split("HPCB_SUBMIT_RC=")[0].split())[-300:]
        _fail_submit(led, sid, job_id, env_id, f"{word} refused the job: {tail}")
        return SubmitResult(None, "submit_failed", f"{word} refused the swarm's job ({tail}): nothing bills. The swarm "
                                                   "is closed; ask for it again once the cause is fixed.")
    if native is None:
        try:
            found, got = await lookup(app, sched, f"hpcb-{sid}", row)
        except Exception as exc:  # noqa: BLE001 - a lookup that failed decides nothing
            found, got = "unknown", f"{type(exc).__name__}: {exc}"
        if found == "unknown":
            return SubmitResult(None, notice=(f"its {word} answered with no job id, and its job could not be looked up "
                                              f"yet ({got}): nothing is decided; hpc-bridge looks again on its next "
                                              f"tick. Call open_swarm(swarm_id=\"{sid}\") again shortly"))
        if found == "none":   # no evidence either way: its name is swept until its deadline
            _fail_submit(led, sid, job_id, env_id, f"{word} answered with no job id and no job of its name is listed",
                         sweep=True)
            dl = deadline_of(led, row)
            until = f" ({_when(dl)})" if dl is not None else ""
            return SubmitResult(None, "submit_failed", (
                f"{word} answered with no job id, and no job of the swarm's name is listed yet: most likely it never "
                "reached the scheduler, but it may still appear, so it is never sent again. The swarm is closed. Until "
                f"its deadline{until} hpc-bridge looks for a job of its name and ends one that appears; until then its "
                "worst case stays held against your caps. Ask for a new swarm if you still need one."))
        native = got
    assert native is not None
    led.update_job(job_id, native_id=native, state="queued")
    led.update_swarm(sid, job_id=job_id, submit_task=None)
    _add_nodes(led, sid, led.job(job_id) or {"id": job_id})
    now_row = led.swarm(sid) or row
    if now_row["state"] != "open":          # it closed while its qsub ran: its job is ended by its id, with evidence
        led.reopen_to_end(sid)
        line = await end_job(app, sid, now_row.get("close_reason") or "closed while its job was submitted")
        w2 = adapter_for(sched).cancel
        return SubmitResult(_job_info(led, led.swarm(sid) or now_row), "closed", (
            f"Swarm {sid} closed while its job {native} was being submitted ({now_row.get('close_reason') or 'closed'})"
            f": {line or f'`{w2} {native}` could not be sent yet (hpc-bridge sends it on its next look)'}."))
    from . import stewards

    stewards.ensure_rotation(app)   # its nodes' credential rewritten while it runs
    return SubmitResult(_job_info(led, now_row))


def _add_nodes(led: Ledger, sid: str, j: dict[str, Any]) -> None:
    """The nodes of a job of the swarm that has its id, and the slices they are cut into: once."""
    led.add_swarm_nodes(sid, str(j["id"]), int(j.get("nodes") or 1), int(j.get("slices") or 1))


# ---- a later job of the swarm ----------------------------------------------------------------------------------------

LEAST_JOB_S = 600.0   # no job is added for less of the swarm's time than this: its nodes' start-up takes minutes


async def add_job(app: AppCtx, row: dict[str, Any], *, nodes: int, agent: Agent | None = None) -> SubmitResult:
    """One more job of the open swarm, of `nodes` nodes, beside those it has: the request the user confirmed, for so
    many nodes and at most the time left to the swarm's deadline, in the same envelope and within the most nodes at
    once and the most jobs they confirmed (`_reserve`). Asked by `agent` (None: hpc-bridge itself), which must still
    manage the swarm when the job goes out. Its submit is every node job's (node_job.submit): one whose answer is lost
    keeps its hold until a look settles it (`settle_added`). A failure leaves the swarm and its other jobs as they
    were; only the server that runs the swarm adds to it."""
    from . import swarm as swarm_mod
    from .config import _parse_hhmmss
    from .terms import _hhmmss

    led, sid = _led(app), row["id"]
    app = on_its_facility(app, row)
    t = _terms(row)
    asker = agent.name if agent is not None else _coordinator(row)
    by_lead = asker != _coordinator(row)

    def no(why: str, reason: str = "") -> SubmitResult:
        now_row = led.swarm(sid) or row
        ended = now_row["state"] != "open"
        return SubmitResult(None, reason or ("closed" if ended else "not_submitted"), (
            f"No job was added to swarm {sid}: {why}. Nothing was submitted"
            + ("." if ended or first_job(led, now_row) is None else ", and its other jobs go on.")))

    def cannot() -> SubmitResult | None:
        """Why no job can be added now: asked again after the install, which can take minutes, and once more right
        before the job's submit is sent."""
        now_row, dl = led.swarm(sid) or row, deadline_of(led, row)
        if now_row["state"] != "open":
            return no(f"it is {now_row['state']}", "closed")
        if first_job(led, now_row) is None:
            return no(f"it has no job yet. Its coordinator submits the first one: open_swarm(swarm_id=\"{sid}\")",
                      "not_submitted")
        if by_lead and (now_row["lead_id"], now_row["lead_gen"]) != (asker, row["lead_gen"]):
            return no("its coordinator took the lead's role back meanwhile", "not_a_lead")
        if agent is not None and agent.grant is not None and agent.grant.over():
            return no("the lead's token was revoked or expired meanwhile", "not_a_lead")
        if not _owner_is_me(app, now_row):
            return no("another hpc-bridge process runs it")
        if dl is None or dl <= _now():
            return no("its deadline has passed", "closed")
        again = ("Ask its coordinator to connect there again (connect_facility)" if by_lead else
                 "Connect there again (connect_facility)") + ", then add the nodes"
        if view_of(app, now_row.get("endpoint_id"), now_row.get("facility")) is None:
            return no(f"{t.facility}, where it runs, is not connected here. {again}", "facility_not_connected")
        if swarm_mod._bound_elsewhere(app, now_row, t) is not None:
            return no(f"it runs on {t.facility} through endpoint {now_row.get('endpoint_id')}, and this server uses "
                      f"another one now. {again}", "other_facility")
        return None

    def full(exc: SwarmFull) -> SubmitResult:
        return no(f"{exc}. For more than that, ask the user to confirm a new swarm", exc.reason)

    if (refused := cannot()) is not None:
        return refused
    try:   # known before the login node is asked for anything (`_reserve` decides)
        led.swarm_room(str(row["envelope_id"]), nodes, max_nodes=t.max_nodes, max_jobs=t.max_jobs)
    except SwarmFull as exc:
        return full(exc)
    deadline_at = float(deadline_of(led, row) or 0.0)
    ex = exchange_of(app)
    tok, why, _reason = _token_for(led, ex, sid, deadline_at)
    if why is not None:
        return no(why)
    if (laid := await lay_down(app, ex, tok, sid)) is not None:
        return no(f"the counterpart could not be laid down on the login node ({laid[1]})")
    if (refused := cannot()) is not None:
        return refused
    asked, left = float(_parse_hhmmss(t.walltime)), deadline_at - _now()
    if left < min(asked, LEAST_JOB_S):
        return no(f"its deadline, {_when(deadline_at)}, is too near for a job's nodes to start and do any work")
    walltime = t.walltime if left >= asked else _hhmmss(int(left // 60) * 60)
    now_row, job_id = led.swarm(sid) or row, f"job-{secrets.token_hex(6)}"
    env_id = str(now_row["envelope_id"])
    try:
        job = _node_job(app, now_row, job_id=job_id, envelope_id=env_id, mailbox=str(now_row["mailbox"]),
                        deadline_at=deadline_at, name=job_id, nodes=nodes, walltime=walltime)
        worst = _reserve(app, led, sid, env_id, job_id, t, job.spec, deadline_at)
    except SwarmFull as exc:
        return full(exc)
    except EnvelopeExhausted as exc:
        return no(f"{exc}. Ask for fewer nodes, or ask the user to confirm a new swarm", "cap_reached")
    except (EnvelopeError, ValueError) as exc:
        return no(str(exc))
    held_back: list[SubmitResult] = []

    def stands() -> str | None:
        if (why := cannot()) is None:
            return None
        held_back.append(why)
        return why.notice

    got = await node_job.submit(app, job, stands=stands)
    if held_back:
        return held_back[0]
    if got.fate in ("refused", "not_sent"):
        return no(f"{adapter_for(t.scheduler).submit} refused it: {got.why}" if got.fate == "refused" else got.why)
    if (ended := _ended_meanwhile(led, sid, job_id, got)) is not None:
        return ended
    j = led.job(job_id) or {}
    if got.fate == "unknown":
        return SubmitResult(governance.job_info(j), None, (
            f"Job {job_id} of swarm {sid}: its submit had no answer, so it may be queued or running. hpc-bridge looks "
            f"for it by its name (hpcb-{job_id}) and never sends it again; its worst case stays held until then."))
    _add_nodes(led, sid, j)
    size = f"{nodes} node{'' if nodes == 1 else 's'}, walltime {walltime}"
    short = "" if walltime == t.walltime else f", cut from {t.walltime} by the swarm's deadline"
    return SubmitResult(governance.job_info(j), None, (
        f"Job {got.native} was added to swarm {sid} ({size}{short}). Its worst case, "
        f"{swarm_mod.amount(worst, t.unit)}, is held within the cap the user confirmed, so no new sign-in is needed."))


def _ended_meanwhile(led: Ledger, sid: str, job_id: str, got: sched_jobs.JobSubmit) -> SubmitResult | None:
    """The answer for a job added to the swarm that a cancel, or the swarm's close, reached while its submit was in
    flight: no node of it is given out. The submit has sent its cancel already (`JobSubmit.cancelled`): where the
    scheduler took it, the job's qdel counts as sent, else it stays owed (`run_stops`). None: nothing ended it."""
    state = (led.swarm(sid) or {}).get("state")
    if state == "closed":   # (its last job was gone before this one's row was there)
        led.reopen_to_end(sid)
    j = led.job(job_id) or {}
    if got.cancelled is None and not stopping(j) and state == "open":
        return None
    word = adapter_for(j.get("scheduler")).cancel
    if got.native is None:
        then = (f"its submit had no answer, so it may be queued or running: hpc-bridge looks for it by its name "
                f"(hpcb-{job_id}) and ends it")
    elif got.cancelled is not None and got.cancelled.took(got.native):
        now = _now()
        led.update_job(job_id, stop="qdel_sent", stop_at=j.get("stop_at") or now, stop_step_at=now)
        then = f"it is job {got.native}, and `{word} {got.native}` was sent at once"
    else:
        then = f"it is job {got.native}, and hpc-bridge sends `{word} {got.native}` on its next look"
    closed = state != "open"
    return SubmitResult(governance.job_info(led.job(job_id) or j), "closed" if closed else "cancelled", (
        f"Job {job_id} was not added: " + (f"swarm {sid} was closed" if closed else "it was cancelled")
        + f" while it was being submitted. {then[:1].upper()}{then[1:]}."))


async def settle_added(app: AppCtx, row: dict[str, Any], j: dict[str, Any]) -> None:
    """A later job of the swarm with no id: its submit's answer was lost, or the server that made it went. Decided as
    the meter decides any job's (governance.settle_submit), by a reading through the swarm's own endpoint, whatever is
    connected here. Never this process's own submit in flight."""
    led, sched = _led(app), _terms(row).scheduler
    if j["id"] in app.jobs_admitting:
        return
    now = _now()
    left = governance.left_reserved(app, j, now)
    if j["state"] == "reserved" and not left:
        return
    lost = {j["id"]: posixpath.dirname(str(j["script_path"]))} if j.get("script_path") else {}
    out = await _login_run(app, sched_channel.close_submits(lost)
                           + adapter_for(sched).meter_cmd(float(j["created_at"]), now), row)
    if meter.END_MARK not in out:
        return
    j = led.job(j["id"]) or j   # (as it is now: its submit may have answered meanwhile)
    governance.settle_submit(led, j, adapter_for(sched).parse_meter(out), sched_channel.read_claims(out).get(j["id"]),
                             sched=sched, now=_now(), left=left)


async def _submit_failed(app: AppCtx, led: Ledger, row: dict[str, Any], ids: _Ids, why: str,
                         deadline_at: float, *, signin: str | None = None) -> SubmitResult:
    """A submit that failed on the way (an exception: the endpoint gone, an answer lost). Before its qsub was sent:
    undone, the swarm left open for the next collect (`_not_sent`). From it on: its output is lost — its job by its
    full name decides (`_decide`), and it is never sent again. `signin`: the exception said no Globus login works
    (`sched_channel._login_words(exc=…)`, the credential's write among them): the user signs in first."""
    if ids.sent:
        return await _decide(app, led, row, ids.job, ids.env if ids.env_made else None, "")
    if signin is not None:
        return _retry(led, row, ids, deadline_at, "hpc-bridge holds no Globus login that works", signin=signin)
    return _retry(led, row, ids, deadline_at, why)


def _record_task_id(app: AppCtx, row: dict[str, Any]) -> dict[str, Any]:
    """The claim's qsub task: its Globus id recorded on the claim as soon as the SDK has it (a task held client-side
    by Compute's rate limit has none yet: this process's handle stands in) — durable, so any process can poll it by
    the REST path (`poll_task`'s interactive-task record, written here too). The row as it is now."""
    t = row.get("submit_task")
    if not t or ledger_session.is_task_uuid(str(t)):
        return row
    h = app.tasks.get(str(t))
    gid = getattr(getattr(h, "future", None), "task_id", None) if h is not None else None
    if not (isinstance(gid, str) and ledger_session.is_task_uuid(gid)):
        return row

    from . import calls

    # the record first, never swallowed: a busy ledger (`LedgerBusy`) leaves both writes to the next look — a claim
    # naming its task id with no record of it could never be polled after this process (PR #416 review round 1, P1)
    _led(app).record_itask(gid, endpoint_id=app.state.endpoint_id, shape="login", session_id=calls._INTERNAL_SESSION,
                           result_key=None, state_dir=app.scratch_root, handle=str(t))
    _led(app).update_swarm(row["id"], submit_task=gid)
    return _led(app).swarm(row["id"]) or row


async def settle_claim(app: AppCtx, row: dict[str, Any]) -> None:
    """A submit no call is deciding: its claim's task polled by its id (any process may: Globus Compute keeps a
    task's result) — still running, nothing is decided; done, its output decides (`_decide`). A claim with no task id
    (its claimant died before the task was known) is decided by the job's full name; one that never wrote its job (no
    envelope on the row) never reached the scheduler. Never this process's own submit in flight (SUBMITTING)."""

    from . import commands

    led = _led(app)
    sid = row["id"]
    jid = next((j["id"] for j in led.jobs(envelope_id=row.get("envelope_id")) if j.get("source") == "swarm"), None) \
        if row.get("envelope_id") else None
    if jid is None:
        _fail_submit(led, sid, None, row.get("envelope_id"), "its job never reached the scheduler")
        return
    raw = ""
    row = _record_task_id(app, row)
    if row.get("submit_task"):
        out = await commands._poll_task(app, str(row["submit_task"]), wait=0.0)
        if getattr(out, "phase", None) == "running":
            return
        raw = sched_channel._text(out)
    SUBMITTING.add(sid)
    try:
        await _decide(app, led, row, jid, row.get("envelope_id"), raw)
    finally:
        SUBMITTING.discard(sid)


def _submitting_here(app: AppCtx, sid: str) -> bool:
    return sid in SUBMITTING


def _undecided_at_deadline(led: Ledger, sid: str, now: float) -> None:
    """An open swarm whose submit is still undecided (its qsub's task never answered) at its deadline: `closing`, so
    the sweeper decides it — a job of its name ended by its id, or none ever appeared — with no agent's call."""
    row = led.swarm(sid)
    if row is None or row["state"] != "open" or row.get("job_id") != "submitting":
        return
    dl = deadline_of(led, row)
    if dl is not None and now >= dl:
        led.close_swarm(sid, reason="its deadline passed with its submit still undecided (its qsub's task never "
                                    "answered)", now=now)


# ---- ending ----------------------------------------------------------------------------------------------------------

def _end_cmd(sched: str, native: str, *, qdel: bool, since: float | None = None) -> str:
    """The qdel (scancel) between its markers, with its own exit (`HPCB_QDEL_RC=`: `_qdel_answer`), then the job's
    listing."""
    q = shlex.quote(native)
    kill = (f'echo HPCB_QDEL_BEGIN; {adapter_for(sched).cancel} {q} 2>&1; echo "HPCB_QDEL_RC=$?"; '
            if qdel else "")
    return kill + _listing_cmd(sched, [native], since)


def _qdel_answer(out: str) -> tuple[int | None, str]:
    """The qdel's (scancel's) own exit and its words — all its lines, joined, their last 200 characters (a site's
    wrapper may print a line after the scheduler's error) — from what `_end_cmd` printed between its markers, never a
    line printed before it: (None, "") when no answer of it came back (no evidence it ran)."""
    m = re.search(r"HPCB_QDEL_BEGIN\n(.*?)HPCB_QDEL_RC=(\d+)", out, re.S)
    if m is None:
        return None, ""
    return int(m.group(2)), "; ".join(ln.strip() for ln in m.group(1).splitlines() if ln.strip())[-200:]


class Ending(NamedTuple):
    """The first half of one job's end: the command to run on the login shape — the qdel, until the scheduler took one
    (`after_end`), then the scheduler's listing —, whether it carries the qdel, and the job: its row's id and the
    scheduler's."""

    cmd: str
    qdel: bool
    job: str
    native: str


def _ending(led: Ledger, row: dict[str, Any], j: dict[str, Any]) -> Ending | None:
    """The first half of the end of a job of the swarm, whose stop is an end now from here on (it overtakes a drain).
    None: it has no id to be ended by yet."""
    if not (native := _native(j)):
        return None
    send = j.get("stop") != "qdel_sent"
    if send and j.get("stop") != "qdel_due":
        led.update_job(j["id"], stop="qdel_due")
    return Ending(_end_cmd(_terms(row).scheduler, native, qdel=send, since=float(j["created_at"])), send, j["id"],
                  native)


def begin_end(led: Ledger, sid: str, why: str) -> list[Ending]:
    """The first half of ending a swarm (every close path's, the user's `hpc-bridge close` too): the swarm `closing`
    (closed when it never had a job), its handles retired, and the end of each of its jobs that the scheduler may still
    list (`_ending`). None when there is nothing to end or to read. Each job is read by a listing of its own: one for
    several would not say which of them the scheduler does not know."""
    row = led.swarm(sid)
    if row is None or row["state"] == "closed":
        return []
    led.close_swarm(sid, reason=why, now=_now())   # an abort's stop is timed (`stop_at`), as a drain's
    row = led.swarm(sid) or row
    if row["state"] == "closed" or first_job(led, row) is None:
        return []
    return [e for j in led.swarm_jobs(sid, left=True) if (e := _ending(led, row, j)) is not None]


def after_end(led: Ledger, sid: str, end: Ending, out: str) -> bool | None:
    """The second half: what came back, read. The qdel counts as sent (`qdel_sent`) only once the scheduler took it:
    its own exit 0, or the listing after it shows the job ending or gone. Otherwise — the qdel failed (the scheduler
    busy or unreachable), or nothing came back (a busy login session, a failed task) — the stop stays `qdel_due` and
    the qdel is sent again on the next look (RV1 C2: a qdel that ran but failed had counted as sent, and was never
    sent again). Returns None when the listing was not read (`_parse_listing`), False while the scheduler lists the
    job, True once it is gone: the job closed, and with the last of them the swarm and its envelope."""
    row = led.swarm(sid)
    if row is None:
        return True
    got = _parse_listing(_terms(row).scheduler, out)
    st = got.get(end.native.split(".")[0]) if got is not None else None
    seen_ending = got is not None and (st is None or st.state in _GONE or st.state in _ENDING)
    if end.qdel and (_qdel_answer(out)[0] == 0 or seen_ending):
        led.update_job(end.job, stop="qdel_sent", stop_step_at=_now())
    if got is None:
        return None
    _meter(led, row, {"id": end.job}, out)
    if st is not None and st.state not in _GONE:
        return False
    _finished(led, row, led.job(end.job) or {"id": end.job}, st)
    return True


def qdel_failed(word: str, native: str, out: str) -> str:
    """What an answer says of a qdel the scheduler did not take (`after_end` left it owed): not sent yet (no answer
    of it came back), or failed, in the scheduler's own words — never that it ran."""
    rc, said = _qdel_answer(out)
    if rc is None:
        return f"`{word} {native}` could not be sent yet (the login node gave no answer)"
    return f"`{word} {native}` failed ({said or f'exit {rc}'})"


def end_words(word: str, native: str, sent: bool, gone: bool | None, out: str = "", *, owed: bool = False) -> str:
    """What an answer says of a qdel: sent (the scheduler took it), or — still `owed` after this look — not sent yet
    or failed (`qdel_failed`), and sent again on the next look; never that it ran."""
    if not sent:
        return ""
    if owed:   # "again" only after a qdel that ran: one that could not be sent yet is sent, not sent again
        again = "" if _qdel_answer(out)[0] is None else " again"
        return f"{qdel_failed(word, native, out)}; hpc-bridge sends it{again} on its next look"
    return f"`{word} {native}` sent" + ("; the scheduler's listing after it could not be read yet" if gone is None
                                        else "")


# The exits a stop of hpc-bridge's own explains (a drain, a cancel, the deadline: the job's `stop` is set): the lead
# ended when asked (0), or the job was TERMed or KILLed by it (bash's 128 + n, PBS's 256 + n; -3, PBS's own delete).
# Such a job reads CANCELLED (live on Aurora, a drained job read FAILED, exit 143); any other exit is the job's own.
_OUR_STOP_EXITS = {0, 128 + 15, 128 + 9, 256 + 15, 256 + 9, -3}


def stopping(j: Mapping[str, Any]) -> bool:
    """Whether this job of a swarm is being ended, or was, by a stop of hpc-bridge's."""
    return j.get("stop") not in (None, "none")


def _ended_by_our_stop(j: Mapping[str, Any], seen: Listed) -> bool:
    """The job ended by our stop: an exit that stop explains, AND it ended after the stop was made (obittime, in whole
    seconds, at or after the second of the job's `stop_at`: a drain's, an abort's). Unknown either way (no obittime,
    no stop time), the exit keeps its own reading — never hiding a failure of the job's own before the stop (an OOM
    kill, 137, then a cancel)."""
    return (stopping(j) and seen.exit in _OUR_STOP_EXITS and seen.end is not None
            and j.get("stop_at") is not None and seen.end >= int(float(j["stop_at"])))


def _finished(led: Ledger, row: dict[str, Any], j: dict[str, Any], seen: Listed | None = None,
              refused: str | None = None) -> None:
    """A job of the swarm has ended (or is listed no more): it is closed, and with the last of the swarm's jobs the
    swarm and its envelope (`Ledger.finish_swarm_job`) — once: one that is over already (a cancel finished it while a
    tick read it) is left as it is, never rewritten from a stale row.

    Its bill is the meter's, from the same listing (`_meter`: Jobs mode's reading — PBS's stime→obittime, never below
    the queue's minimum charge); an end no listing showed keeps its last reading, and the rest of its worst case stays
    held (status says "not known yet"). Recorded here: when it ended (PBS's obittime; else when it was seen gone, never
    past its start + walltime: it is never requeued), its state and exit status — CANCELLED when our stop ended it —,
    its start if no look saw it running, and why it ended (`refused`: its nodes' own word that they could not start,
    swarm_nodes._refusal; else `_ended_on_its_own`)."""
    sid = row["id"]
    if (now := _still(led, sid, j["id"])) is None:
        return
    row, j = now
    read = seen is not None and seen.listed and adapter_for(_terms(row).scheduler).lists_ended_jobs
    start = j.get("started_at") or (seen.start if seen is not None else None)
    limit = walltime_s(row, j)
    if seen is not None and seen.end is not None:
        end = seen.end
    else:   # seen gone now; it cannot have run past its walltime
        end = min(_now(), float(start) + limit) if start and limit else _now()
    if start is not None and float(start) > end:   # a start read wrong (after its end): not known
        start = None
    upd: dict[str, Any] = {"state": "cancelled" if stopping(j) else "done", "ended_at": end, "sched_state": "FINISHED"}
    if read and seen is not None:
        upd["exit_code"] = seen.exit
        if seen.exit is not None:   # its state by its exit status, as jobs mode reads PBS (an exit code shows)…
            upd["sched_state"] = "CANCELLED" if _ended_by_our_stop(j, seen) else meter.pbs_ended_state(seen.exit)
    if start is not None and not j.get("started_at"):
        upd["started_at"] = start
    led.update_job(j["id"], **upd)
    native = _native(j)
    why = "its jobs were ended" if stopping(j) else "its job ended"
    if not stopping(j) and refused:
        why = refused
    elif not stopping(j) and read and seen is not None:
        why = _ended_on_its_own(seen, limit)
    led.finish_swarm_job(sid, j["id"], reason=why, now=_now(),
                         budget_reason=f"its swarm's job {native} ended" if native else "its swarm's job ended")


def walltime_s(row: dict[str, Any], j: Mapping[str, Any]) -> float:
    """The walltime a job of the swarm asked for: its own (one added near the deadline has less than the first)."""
    from .config import _parse_hhmmss

    return float(j.get("walltime_s") or _parse_hhmmss(_terms(row).walltime))


def _ended_on_its_own(seen: Listed, limit: float) -> str:
    """Why an open swarm's job ended with no stop of hpc-bridge's, as far as PBS says: its exit status, how long it ran
    (its walltime reached, when it was), and where its output is. No cause is guessed beyond that."""
    from .terms import _hhmmss

    said = ", ".join(x for x in (f"exit {seen.exit}" if seen.exit is not None else "",
                                 f"after {_duration(seen.used_s)}" if seen.used_s is not None else "") if x)
    reached = (f"; it reached its walltime ({_hhmmss(int(limit))})"
               if seen.used_s and limit and seen.used_s >= limit else "")
    where = f"; its output: {seen.output}" if seen.output else ""
    return f"its job ended on its own ({said or 'no exit status read'}){reached}{where}"


def _duration(s: float) -> str:
    n = round(s)
    return " ".join(f"{v} {u}" for v, u in ((n // 3600, "h"), (n % 3600 // 60, "min"), (n % 60, "s")) if v) or "0 s"


async def end_job(app: AppCtx, sid: str, why: str) -> str:
    """THE way a swarm's jobs end, whichever path closes the swarm: each by `qdel <its id>` over the swarm's own
    endpoint's login shape (never `-u`), until the scheduler took one (`after_end`), then the scheduler's listing; the
    swarm `closing` until none of them is listed. Returns what an answer says of the qdels (`end_words`; "" when none
    was sent by this call). One that raises keeps none of the others from theirs, and stays owed; where each did, the
    first's error is raised."""
    led = _led(app)
    said, failed = list[str](), list[Exception]()
    ends = begin_end(led, sid, why)
    for end in ends:
        try:
            said.append(await _end_one(app, sid, end))
        except Exception as exc:  # noqa: BLE001 - said in the answer, and raised where no job's end went out
            failed.append(exc)
            word = adapter_for(_terms(led.swarm(sid) or {}).scheduler).cancel
            said.append(end_words(word, end.native, end.qdel, None, owed=True))
    if failed and len(failed) == len(ends):
        raise failed[0]
    return "; ".join(filter(None, said))


async def _end_one(app: AppCtx, sid: str, end: Ending) -> str:
    """One job's end sent and read back, in an answer's words ("": no qdel was sent)."""
    led = _led(app)
    row = led.swarm(sid) or {}
    QDEL_SAID.pop(end.job, None)   # a try that raises or is cancelled leaves no words: never an earlier try's (#414 r3)
    out = await _login_run(app, end.cmd, row)
    gone = after_end(led, sid, end, out)
    owed = (led.job(end.job) or {}).get("stop") == "qdel_due"
    word = adapter_for(_terms(row).scheduler).cancel
    if owed and end.qdel:
        QDEL_SAID[end.job] = qdel_failed(word, end.native, out)
    elif not owed:
        QDEL_SAID.pop(end.job, None)
    return end_words(word, end.native, end.qdel, gone, out, owed=owed)


async def run_stops(app: AppCtx) -> None:
    """The stop of every swarm's job that is being ended, on any facility, a step further (`STOPS`): a qdel owed is
    sent, a drain owed takes its next step. The loop's alone (its tick, reconcile): no tool call waits on another
    swarm's end. A swarm none of whose jobs is left (the last one's submit came to nothing) is closed."""
    led = _led(app)
    for row in led.swarms(states=("open", "closing")):
        if first_job(led, row) is None:
            continue
        jobs = led.swarm_jobs(row["id"], left=True)
        if not jobs:
            led.finish_swarm(row["id"], reason="its jobs ended", now=_now())
        await _stop_steps(app, row, jobs)


async def _stop_steps(app: AppCtx, row: dict[str, Any], jobs: Iterable[dict[str, Any]]) -> None:
    """The next step of each one's stop, one after another: they share the swarm core's one login session. One that
    fails stays owed for the next look, and keeps none of the others from theirs."""
    for j in jobs:
        with contextlib.suppress(Exception):
            await _stop_step(app, row, j)


async def _stop_step(app: AppCtx, row: dict[str, Any], j: dict[str, Any]) -> str:
    """The next step of one job's stop, in an answer's words ("": nothing to say). Nothing for a job that goes on. Its
    row is read again: the steps of the swarm's other jobs took their time."""
    j = _led(app).job(j["id"]) or j
    if j.get("stop") == "qdel_due" and (end := _ending(_led(app), row, j)) is not None:
        return await _end_one(app, row["id"], end)
    if j.get("stop") in ("drain_due", "draining"):
        await _drain_step(app, row, j)
    return ""


async def until_gone(app: AppCtx, sid: str, why: str) -> bool:
    """End the swarm's jobs and read the scheduler until it lists none of them, at most GONE_WAIT_S (a teardown's:
    once its endpoint is deleted, nothing can read the job again). True once the swarm is closed."""
    end = time.monotonic() + GONE_WAIT_S
    while True:
        try:
            await end_job(app, sid, why)
        except Exception:  # noqa: BLE001 - not read this time
            pass
        row = _led(app).swarm(sid)
        if row is None or row["state"] == "closed":
            return True
        if time.monotonic() >= end:
            return False
        await asyncio.sleep(GONE_POLL_S)


def _unconfirmed(led: Ledger, row: dict[str, Any], j: dict[str, Any]) -> None:
    """A job of a closing swarm that cannot be read (its endpoint gone, or the scheduler refusing every listing) and
    cannot be running any more — past its deadline (its counterparts end it there) plus its walltime: closed,
    unconfirmed, naming the qdel to run."""
    word = adapter_for(_terms(row).scheduler).cancel
    # (its first job has the swarm's name, one added later its own)
    named = (f"job {native}" if (native := _native(j)) else
             f"a job named hpcb-{row['id'] if j['id'] == row['job_id'] else j['id']}")
    led.update_swarm(row["id"], close_reason=(
        f"{row.get('close_reason') or 'closing'}; closed unconfirmed: its job could not be read after its "
        f"deadline and walltime had passed. If the scheduler still lists {named}, run `{word} {native or '<its id>'}` "
        "on the facility")[:600])
    _finished(led, led.swarm(row["id"]) or row, j)


async def call_node(app: AppCtx, n: Mapping[str, Any], action: str, args: dict[str, Any] | None = None, *,
                    wait_s: float = 0.0) -> dict[str, Any]:
    """A call to the counterpart of `n`, a node of a swarm's job or a slice of one, bounded by CALL_TIMEOUT_S beside
    what the call itself waits there (`wait_s`). Raises when it does not answer. Whether it did is kept on its node's
    row, written only as that changes: a node that gives no answer is seen from then on (`swarm_nodes.silent_s`), long
    before it is `lost`."""
    led, at = _led(app), (str(n["job_id"]), int(n["node_idx"]))

    def note(unanswered_at: float | None, **more: Any) -> None:
        if ((led.swarm_node(*at) or {}).get("unanswered_at") is None) != (unanswered_at is None):
            led.update_swarm_nodes(str(n["swarm_id"]), {at: {"unanswered_at": unanswered_at, **more}})

    try:
        got = await exchange_of(app).call(str(n["counterpart"]), action, args or {}, timeout=wait_s + CALL_TIMEOUT_S)
    except Exception:
        note(_now())
        raise
    note(None, last_seen=_now())
    return dict(got)


def _slice_said(got: Mapping[str, Any], slice_idx: int) -> Mapping[str, Any]:
    """What a counterpart's answer says of one of its slices: that slice's part of it, or the answer itself where it has
    none (it is of one slice only, or its node is whole)."""
    parts = got.get("slices")
    return next((p for p in parts if isinstance(p, dict) and p.get("slice") == slice_idx),
                got) if isinstance(parts, list) else got


def _work(got: Mapping[str, Any], slice_idx: int) -> int:
    """What may run on a slice, by its counterpart's answer: its `running` count plus the node's `unread` — processes
    it could not read in time (counterpart.SCAN_S), which may be any slice's. Either may be its holder's work, so a
    node with any is never called idle, reset in place of a TERM, freed or ended at once (review round 1 of #405: a
    give-back whose only work was a detached process behind a hung /proc read freed its node while that work still
    ran)."""
    return int(_slice_said(got, slice_idx).get("running") or 0) + int(got.get("unread") or 0)


RENEW_AT_ONCE = 32   # calls in flight at once: 200 nodes, all silent, take 7 x CALL_TIMEOUT_S, well inside STALE_S


async def _each(of: Iterable[dict[str, Any]], ask: Callable[[dict[str, Any]], Any]) -> list[Any]:
    """Each one's answer to `ask`, RENEW_AT_ONCE of them at once, in their order: the exception where it raised."""
    at_once = asyncio.Semaphore(RENEW_AT_ONCE)

    async def one(n: dict[str, Any]) -> Any:
        async with at_once:
            return await ask(n)

    return await asyncio.gather(*(one(n) for n in of), return_exceptions=True)


async def _term_all(app: AppCtx, row: dict[str, Any], j: dict[str, Any]) -> None:
    """Every command on the job's nodes told TERM, whoever's it is: each slice of each node, by no holder's name."""
    to = [(n, {"slice": i} if n["slices"] > 1 else {})
          for n in _led(app).swarm_nodes(row["id"]) if n["job_id"] == j["id"] and n.get("counterpart")
          for i in range(n["slices"])]
    await asyncio.gather(*(call_node(app, n, "signal", {"sig": "TERM", **which}) for n, which in to),
                         return_exceptions=True)


def _at_work(led: Ledger, row: dict[str, Any], j: Mapping[str, Any]) -> list[dict[str, Any]]:
    """The slices of a job that may still run something, by what their nodes said last. None of a lost node: what it
    said is old, and nobody can hear whether it still holds. One that is silent and not lost yet counts."""
    return [s for s in led.swarm_slices(row["id"])
            if s["job_id"] == j["id"] and int(s.get("running") or 0) > 0 and s["state"] not in ("lost", "ended")]


async def _still_at_work(app: AppCtx, row: dict[str, Any], j: Mapping[str, Any]) -> bool:
    """Whether anything still runs on a draining job's nodes: those that had work when they last spoke are asked again.
    The others are not: no command starts there any more."""
    led = _led(app)
    nodes = list({(s["job_id"], s["node_idx"]): s for s in _at_work(led, row, j)}.values())
    answers = await _each(nodes, lambda n: call_node(app, n, "status"))
    said = {n["node_idx"]: got for n, got in zip(nodes, answers, strict=True)
            if isinstance(got, dict) and "refused" not in got}
    led.update_swarm_nodes(row["id"], {}, {
        s["slice_id"]: {"running": left} for s in _at_work(led, row, j)   # (as it is now: its job may have ended)
        if s["node_idx"] in said and (left := _work(said[s["node_idx"]], s["slice_idx"])) != s["running"]})
    return bool(_at_work(led, row, j))


_DRAIN_LOOK = "look at a swarm's drain"   # its kind among the server's background work (reconciler)


def look_at_drains(app: AppCtx) -> None:
    """The loop's, between two of its ticks: each swarm with a job that is draining is looked at again, so that the job
    ends within seconds of its last command. Beside the loop, which waits for none of it; one look at a time for each
    swarm."""
    led = _led(app)
    for row in led.swarms(states=("open", "closing")):
        jobs = [j for j in led.swarm_jobs(row["id"], left=True) if j.get("stop") == "draining"]
        if jobs and not app.reconciler.running(_DRAIN_LOOK, row["id"]):
            app.reconciler.start(_DRAIN_LOOK, _stop_steps(app, row, jobs), key=row["id"],
                                 context=sched_channel.detached_context())


async def _drain(app: AppCtx, row: dict[str, Any], why: str, *, at: float | None = None) -> None:
    """Admit nothing more (closing, its handles retired), the drain of its jobs counted from `at` (its deadline; else
    now); then each one's first step (`_stop_step`)."""
    led, sid = _led(app), row["id"]
    led.close_swarm(sid, reason=why, drain_at=_now() if at is None else at)
    row = led.swarm(sid) or row
    if first_job(led, row) is not None:
        await _stop_steps(app, row, led.swarm_jobs(sid, left=True))


async def _drain_step(app: AppCtx, row: dict[str, Any], j: dict[str, Any]) -> None:
    """A job's drain, one step a look (D15): nothing running on it — the job ends now (nothing to checkpoint); else
    every command TERM once; as soon as none of them runs any more (`_still_at_work`), or after the grace (from the
    drain's start or the TERM, the later), the lead exits (`_finish_drain`). The first look at what still runs is the
    step after the TERM's, never the same one: an agent that waits for its command has its outcome by then."""
    led = _led(app)
    if j.get("stop") == "drain_due":
        if not _at_work(led, row, j):
            if (end := _ending(led, row, j)) is not None:
                await _end_one(app, row["id"], end)
            return
        await _term_all(app, row, j)
        led.step_stop(j["id"], "drain_due", "draining", _now())
        return
    since = max(float(j.get("stop_at") or 0.0), float(j.get("stop_step_at") or 0.0))
    if j.get("stop") == "draining" and (_now() - since >= _grace() or not await _still_at_work(app, row, j)):
        await _finish_drain(app, row, j)


async def _finish_drain(app: AppCtx, row: dict[str, Any], j: dict[str, Any]) -> None:
    """The drain is over: the job's lead counterpart exits (the job with it); with no answer, or where it is lost, the
    job is cancelled."""
    led = _led(app)
    lead = led.swarm_node(j["id"], 0) or {}
    ended = False
    if lead.get("counterpart") and lead["state"] != "lost":
        try:
            ended = "ending" in await call_node(app, lead, "end")
        except Exception:  # noqa: BLE001 - no answer, whatever the reason
            ended = False
    if ended:
        led.step_stop(j["id"], "draining", "lead_exit", _now())
    elif (led.job(j["id"]) or {}).get("stop") == "draining" and (end := _ending(led, row, j)) is not None:
        await _end_one(app, row["id"], end)   # (else another look ended it meanwhile, and the lead answers no more)


async def _read_gone(app: AppCtx, row: dict[str, Any], *, only: str | None = None) -> None:
    """Each job of the swarm that is left (`only` that one), read once: one the scheduler lists no more is finished."""
    led = _led(app)
    if first_job(led, row) is None:
        return
    for j in led.swarm_jobs(row["id"], left=True):
        if only in (None, j["id"]) and (native := _native(j)):
            got = await _read_job(app, _terms(row).scheduler, native, row, j)
            if got is not None and got.state == "GONE":
                _finished(led, row, j, got)


def _grace() -> float:
    from . import counterpart

    return float(counterpart.GRACE_S)


# ---- the sweeper: the backstop ---------------------------------------------------------------------------------------

_LIVE_STATES = {"Q", "R", "H", "W", "T", "S", "B", "PENDING", "RUNNING", "SUSPENDED", "CONFIGURING", "REQUEUED"}


def _named_cmd(sched: str) -> str:
    """The user's live jobs, with their names: a read only (qselect for the ids, qstat for the names: never qdel). On
    ONE line — the SDK keeps only a stream's last runner.SNIPPET_LINES lines, and a few dozen live jobs' pretty-printed
    `qstat -f -F json` had lost the listing's head: PBS's JSON reduced on the login node to each job's name and state
    (`meter.pbs_one_line`, the meter's own reduction); squeue's rows joined by RS, which `str.splitlines` splits on and
    the SDK's cut does not. The end marker carries the read's exit (qselect's, then qstat's; squeue's). qstat reads
    with `-x`, as `meter.pbs_cmd` does: one of the user's jobs that finished between the qselect and the qstat is listed
    (F, which `sweep` skips) — without it PBS says "Job has finished" for that one and exits non-zero, and the whole
    look would go unread (PR #414's review round 1)."""
    u = '"${USER:-$(id -un)}"'
    ad = adapter_for(sched)
    match ad.name:
        case "pbs":
            one_line = meter.pbs_one_line("__q", ("Job_Name", "job_state"), {})
            return (f'echo HPCB_NAMES_BEGIN; ids=$(qselect -u {u} 2>/dev/null); __rc=$?; '
                    f'if [ "$__rc" -eq 0 ] && [ -n "$ids" ]; then '
                    f'__q=$(qstat -x -f -F json $ids 2>/dev/null); __rc=$?; '
                    f'{one_line}; fi; echo "HPCB_NAMES_END $__rc"')
        case "slurm":
            return (f'echo HPCB_NAMES_BEGIN; squeue -h -u {u} -o "%i|%j|%T" 2>/dev/null '
                    f'| tr "\\n" "{meter._JOIN_OCTAL}"; '
                    '__rc=${PIPESTATUS[0]}; echo; echo "HPCB_NAMES_END $__rc"')
        case _:
            assert_never(ad.name)


def _parse_named(sched: str, out: str) -> dict[str, tuple[str, str]] | None:
    """{job id: (name, state)} of the listing; None when it did not come back, or the scheduler refused the read (its
    exit not 0: qselect's server unreachable read as "no job of that name", and the sweeper closed a swarm whose job
    had landed, saying none appeared — RV1 C1, the sweeper's listing). Raises meter.Cut when the SDK's line cut took
    its head: not read — never "no job of that name"."""
    if meter._cut(out, "HPCB_NAMES_BEGIN", "HPCB_NAMES_END"):
        raise meter.Cut(f"the user's live jobs by name: {meter.CUT_WORDS}")
    m = re.search(r"HPCB_NAMES_BEGIN\n(.*?)HPCB_NAMES_END (\d+)", out, re.S)
    if m is None or m.group(2) != "0":
        return None
    body, got = m.group(1), dict[str, tuple[str, str]]()
    ad = adapter_for(sched)
    match ad.name:
        case "pbs":
            if "{" not in body:
                return got
            try:
                data = json.loads(body[body.index("{"):body.rindex("}") + 1])
            except ValueError:
                return None
            for jid, rec in (data.get("Jobs") or {}).items():
                got[str(jid)] = (str(rec.get("Job_Name") or ""), str(rec.get("job_state") or ""))
            return got
        case "slurm":
            for line in body.splitlines():
                parts = line.strip().split("|")
                if len(parts) >= 3 and parts[0]:
                    got[parts[0]] = (parts[1], parts[2])
            return got
        case _:
            assert_never(ad.name)


def _swept(led: Ledger, now: float) -> list[dict[str, Any]]:
    """THIS ledger's swarms whose job name is swept: those whose close was decided WITHOUT evidence — closed ones whose
    qsub answered with no id while no job of their name was listed (`sweep`), until their deadline (past it their
    counterparts stop at once, so a job of their name ends itself), and closing ones whose claim never answered
    (`submitting`). One closed with evidence (its job listed no more, its qsub refused, its qsub never sent) is not.
    A name no row here carries is another ledger's swarm: never touched."""
    out = []
    for r in led.swarms(states=("closed", "closing")):
        if r["state"] == "closing":
            if r.get("job_id") == "submitting":
                out.append(r)
            continue
        dl = deadline_of(led, r)
        if r.get("sweep") and dl is not None and now < dl:
            out.append(r)
    return out


def undecided_words(led: Ledger, row: dict[str, Any]) -> str | None:
    """A closed swarm whose submit is still undecided (`sweep`: its qsub answered no job id, and no job of its name was
    listed yet): its job may be on the scheduler and its worst case is held — said so wherever its close is said
    afterwards (a later open_swarm, cancel), never "nothing of it was submitted / bills" (review round 1 of #413). None
    for any other swarm."""
    if row.get("state") != "closed" or not row.get("sweep"):
        return None
    dl = deadline_of(led, row)
    until = f" ({_when(dl)})" if dl is not None else ""
    return (f"its job may still be on the scheduler, so until its deadline{until} hpc-bridge looks for a job of its "
            "name and ends one that appears; its worst case stays held against your caps until one is found or the "
            "deadline passes")


def _end_sweeps(led: Ledger, now: float) -> None:
    """A swarm whose submit was decided without evidence (`sweep`) whose deadline has passed with no job of its name
    found: the hold kept since (`_fail_submit(sweep=True)`) ends — its job row `refused`, its envelope closed — and its
    sweep with it. Past the deadline a job of its name stops at once (its counterparts read the deadline), so the
    sweeper reads its name no more (`_swept`). Each in one transaction that checks again what it ends
    (`Ledger.end_sweep`): this read only picks the candidates."""
    for r in led.swarms(states=("closed",)):
        dl = deadline_of(led, r)
        if not r.get("sweep") or (dl is not None and now < dl):
            continue
        led.end_sweep(r["id"], reason="no job of its swarm's name appeared by the swarm's deadline", now=now)


def _end_unread(led: Ledger, now: float) -> None:
    """A closing swarm whose claim never answered, and whose name no look could read (the sign-in expired, the endpoint
    is gone) until a job of it would be over (`_past_its_life`): closed, unconfirmed (`_unconfirmed`)."""
    for r in led.swarms(states=("closing",)):
        if r.get("job_id") != "submitting" or not _past_its_life(led, r, now):
            continue
        j = led.job(_claim_job(led, r) or "")
        if j is None or j["state"] not in JOB_LIVE:   # none was written, or it is over: only the swarm is left to close
            _fail_submit(led, r["id"], None, r.get("envelope_id"), "its job never reached the scheduler")
            continue
        _unconfirmed(led, {**r, "job_id": j["id"]}, j)
        led.update_swarm(r["id"], job_id=j["id"], submit_task=None)


def _sweeping(app: AppCtx) -> bool:
    """The loop goes on for the sweeper (a swarm's undecided submit too, until its sweep has ended: `_end_sweeps`), or
    for a closed swarm's own login session still to reset, or its mailbox still to remove."""
    led, now = ledger_session.ledger_if_any(app), _now()
    return led is not None and bool(_swept(led, now) or any(r.get("sweep") for r in led.swarms(states=("closed",)))
                                    or _resets(led, now) or _mailboxes_left(led, now))


def _claim_job(led: Ledger, r: dict[str, Any]) -> str | None:
    """The job row the swarm's claim reserved (in its envelope), if any."""
    if r.get("job_id") not in (None, "submitting"):
        return str(r["job_id"])
    return next((j["id"] for j in led.jobs(envelope_id=r["envelope_id"]) if j.get("source") == "swarm"), None) \
        if r.get("envelope_id") else None


def _said(r: dict[str, Any], note: str) -> str:
    return f"{r.get('close_reason') or 'closed'}; {note}"[:600]


async def sweep(app: AppCtx) -> None:
    """The backstop, on each of the loop's looks: a live job named for one of this ledger's swarms that is closed (or
    whose claim never answered) is ended by its id and read back from the listing — never a qdel by user, never
    `qselect | qdel`, never a name no row here carries. Its job row records it, so the envelope says what billed. A
    claim that never answered and has no job by its deadline closes, saying none appeared, and by the clock where no
    look says so (`_end_unread`); an undecided submit's hold ends at its deadline (`_end_sweeps`)."""
    led = _led(app)
    now = _now()
    _end_sweeps(led, now)
    groups: dict[str, list[dict[str, Any]]] = {}
    for r in _swept(led, now):
        groups.setdefault(str(r.get("endpoint_id") or ""), []).append(r)
    for group in groups.values():
        sched = _terms(group[0]).scheduler
        try:
            listed = _parse_named(sched, await _login_run(app, _named_cmd(sched), group[0]))
        except meter.Cut as exc:   # not read this look, and said so on each swarm's record (no answer to say it in)
            for r in group:
                led.event(r["id"], "swarm.sweep_unread", {"why": str(exc)})
            continue
        except Exception:  # noqa: BLE001 - not read this look
            continue
        if listed is None:
            continue
        mine = {f"hpcb-{r['id']}": r for r in group}
        found: set[str] = set()
        for native, (name, state) in listed.items():
            hit = mine.get(name)
            if hit is None or state not in _LIVE_STATES:
                continue
            found.add(hit["id"])
            try:
                await _end_found(app, led, hit, native)
            except Exception:  # noqa: BLE001 - the next look tries again
                pass
        for r in group:   # a claim that never answered, and no job of its name by its deadline: none ever appeared
            dl = deadline_of(led, r)
            if r["state"] == "closing" and r["id"] not in found and dl is not None and now >= dl:
                led.update_swarm(r["id"], close_reason=_said(r, "submit outcome unknown; no job of its name ever "
                                                                "appeared by its deadline"))
                _fail_submit(led, r["id"], _claim_job(led, r), r.get("envelope_id"), "no job ever appeared")
    _end_unread(led, now)


async def _end_found(app: AppCtx, led: Ledger, r: dict[str, Any], native: str) -> None:
    """A job of the swarm's name found by the sweeper: recorded on the swarm's job row and ended by its id the way
    every close path ends a job (`end_job`: the qdel, then the listing), the swarm `closing` until it is gone."""
    sid = r["id"]
    jid = _claim_job(led, r)
    if jid is None:   # (never: a submit writes its job row before its qsub) — ended by its id all the same
        await _login_run(app, _end_cmd(_terms(r).scheduler, native, qdel=True), r)
        led.event(sid, "swarm.orphan", {"job": native, "recorded": False})
        return
    led.update_job(jid, native_id=native, state="queued")
    led.update_swarm(sid, job_id=jid, submit_task=None, sweep=0)   # found: ended by its id, with evidence
    _add_nodes(led, sid, led.job(jid) or {"id": jid})   # (it is over once they are: Ledger.swarm_jobs)
    led.reopen_to_end(sid)
    line = await end_job(app, sid, "a job of its name found by the sweeper")
    word = adapter_for(_terms(r).scheduler).cancel
    what = (("submit outcome unknown; its job " if r["state"] == "closing" else
             "a job of its name landed after it closed: ") + f"{native}, found by its name — "
            + (line or f"`{word} {native}` could not be sent yet (the next look sends it)"))
    led.update_swarm(sid, close_reason=_said(r, what))   # what the qdel's evidence says, never more
    led.event(sid, "swarm.orphan", {"job": native, "qdel": line or "could not be sent yet"})


# ---- a closed swarm's own login session ------------------------------------------------------------------------------

SESSION_RESET_S = 3600.0   # how long after its close a swarm's own login session is still reset (a look a minute)


def _resets(led: Ledger, now: float) -> list[dict[str, Any]]:
    """Closed swarms whose own login session (its qsub's) still holds its cwd and env files on the login node, closed
    within SESSION_RESET_S (an endpoint gone for good never keeps the loop going)."""
    return [r for r in led.swarms(states=("closed",))
            if r.get("session_root") and now - float(r.get("closed_at") or 0.0) < SESSION_RESET_S]


async def reset_sessions(app: AppCtx) -> None:
    """Each closed swarm's own login session reset on its endpoint's login node (`session_shell.reset_command`), its
    empty directory removed; read back by a marker, so a look with no answer tries again on the next."""
    led = _led(app)
    for r in _resets(led, _now()):
        s = session_shell.Session(_submit_session(r["id"]), str(r["session_root"]))
        cmd = f"{session_shell.reset_command(s)}; rmdir {s.quoted_state_dir()} 2>/dev/null; echo HPCB_SESSION_RESET"
        try:
            out = await _login_run(app, cmd, r)
        except Exception:  # noqa: BLE001 - not reset this look
            continue
        if re.search(r"^HPCB_SESSION_RESET$", out, re.M):
            led.update_swarm(r["id"], session_root=None)


# ---- a closed swarm's mailbox ----------------------------------------------------------------------------------------

def _mailboxes_left(led: Ledger, now: float) -> list[dict[str, Any]]:
    """Closed swarms whose mailbox is still on the exchange, closed within SESSION_RESET_S."""
    return [r for r in led.swarms(states=("closed",))
            if r.get("mailbox") and now - float(r.get("closed_at") or 0.0) < SESSION_RESET_S]


async def end_mailbox(app: AppCtx, sid: str) -> str | None:
    """A closed swarm's mailbox terminated on the exchange (bounded: CALL_TIMEOUT_S), then off its row. None once it
    is gone, or there is none; else what is left and why — the loop tries again (`end_mailboxes`), and the swarm's
    status names it. It holds nothing that bills."""
    led = _led(app)
    row = led.swarm(sid)
    if row is None or row["state"] != "closed" or not row.get("mailbox"):
        return None
    box = str(row["mailbox"])
    try:
        async with asyncio.timeout(CALL_TIMEOUT_S):
            await _maybe(exchange_of(app).end_mailbox(box))
    except Exception as exc:  # noqa: BLE001 - left on the exchange: named, and tried again
        return f"Its mailbox on the exchange ({box}) was not removed yet ({type(exc).__name__}: {exc})."
    led.update_swarm(sid, mailbox=None)
    return None


async def end_mailboxes(app: AppCtx) -> None:
    """Each closed swarm's mailbox still on the exchange, terminated (`end_mailbox`), for an hour after its close."""
    for r in _mailboxes_left(_led(app), _now()):
        await end_mailbox(app, r["id"])


# ---- the stop's question ---------------------------------------------------------------------------------------------

def callers(agent: Agent, row: dict[str, Any]) -> bool:
    """Is swarm `row` the caller's: it coordinates it (by name), or it is an agent of the same harness conversation (its
    root)? A call that names no agent is never counted as a swarm's coordinator or member (a stop on the swarm's own
    endpoint still lists it, by endpoint: `for_stop`). Never by which process looks after it: any process's loop takes
    over a dead owner's swarm."""
    return bool(agent.name) and (agent.name == _coordinator(row)
                                 or bool(agent.root and agent.root == row.get("root_id")))


def close_waiting(app: AppCtx, eids: set[str], op: str) -> list[dict[str, Any]]:
    """A stop's or teardown's end of the swarms on endpoint(s) `eids` with no job yet — asked for, or confirmed and
    waiting to be submitted (after `not_submitted`, or before the first collect): nothing of them bills, but a later
    open_swarm(swarm_id) would submit a job after the stop. Each is closed (`Ledger.close_unsubmitted`, only while it
    still has no job), so that collect answers that the stop closed it. The rows closed, as they are now. (PR #413
    review round 4, P2 — on main too, between the user's confirmation and the first collect.)"""
    led = ledger_session.ledger_if_any(app)
    if led is None or not eids:
        return []
    closed = []
    for r in led.swarms(states=("requested", "open")):
        if r.get("job_id") or r.get("endpoint_id") not in eids:
            continue
        if led.close_unsubmitted(r["id"], reason=f"closed by {op}_endpoint before its job was submitted", now=_now()):
            app.swarms.pop(r["id"], None)
            now_row = dict(led.swarm(r["id"]) or r)
            # confirmed: collected (opened), or the user's confirmation on record though none collected it yet (r5, M1)
            now_row["_confirmed"] = bool(now_row.get("opened_at")) or deadline_of(led, now_row) is not None
            closed.append(now_row)
    return closed


def closed_waiting_words(rows: list[dict[str, Any]], agent: Agent, op: str) -> str:
    """What a stop or teardown says of the waiting swarms it closed (`close_waiting`): the caller's own named as such,
    another session's with its coordinator; nothing of them was submitted or bills; a later collect answers closed."""
    def one(r: dict[str, Any]) -> str:
        whose = "yours" if callers(agent, r) else f"another session's, coordinator {_coordinator(r) or '?'}"
        how = "confirmed, its job not submitted yet" if r.get("_confirmed") else "asked for, not confirmed"
        return f"{r['id']} ({whose}, {how})"

    named = ", ".join(one(r) for r in rows)
    return (f"Closed by this {op}, so nothing more starts on the endpoint: swarm(s) {named} — none had a job, so "
            "nothing of them was submitted and nothing bills; open_swarm(swarm_id) for one of them answers that it is "
            "closed, and a new swarm needs the user's confirmation afresh.")


def for_stop(app: AppCtx, agent: Agent, work: live_work.LiveWork | None = None) -> list[dict[str, Any]]:
    """The live swarms a stop or teardown asks about, and may end: those on the endpoint it stops (any session's: the
    question says whose), and the caller's own (`callers`), whatever facility is bound now. Never another session's
    swarm elsewhere. With nothing bound: the caller's own alone. `work`: the look the caller already made."""
    work = work or live_work.read(app)
    here = work.swarms_on(app.state.endpoint_id)
    return [r for r in work.swarms if r in here or callers(agent, r)]
