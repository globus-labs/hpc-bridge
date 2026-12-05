"""A swarm's job and its nodes (swarm phase 3; vault `Planned/Agent swarms.md` §3–§9, §13 "Phase 3").

What it is: once the user has confirmed a swarm out of band, its coordinator's next `open_swarm(swarm_id=…)` submits
ONE scheduler job for it through Jobs mode (`#PBS`/`#SBATCH` lines exactly the request the user confirmed, a job id at
qsub, reserved at its whole worst case in the swarm's own envelope). The job's script starts a counterpart on each node
(hpc_bridge.counterpart; the first node's, the lead, in the script's foreground). The coordinator gives a node to a
worker with `assign_node` (a handle, `hnd-…`); the worker runs commands there with `run_shell(node=…)`, polls long
ones with `poll_task`, and gives the node back with `cancel("hnd-…")`. A node given back stays in the job: free, still
billed, given again later. The owner process (one per swarm) renews the counterparts' leases on its tick; if renewals
stop for the swarm's dead-man time, they end the job themselves. `status("swm-…")` shows each node's billed
node-hours as busy, held, free, starting or lost. `cancel("swm-…")` drains or aborts the job; every close path ends
the job through `end_job` (`qdel <its id>`, never `-u`), and the swarm stays `closing` until the scheduler lists it no
more.

The pieces: the counterpart laid down over the login shape (`lay_down`); the frozen job script (`job_script`, with
`launch_line` the one pluggable line that starts a counterpart on another node); the submit, claimed in one
transaction (`ensure_job`); assignment and handles (`assign`, `node_shell`, `poll`, `release`); the owner's `tick`
(renewals — their answers are all it hears of the counterparts —, the account, takeover, the deadline, the
coordinator-gone rule), on any facility;
`reconcile`; `end_job`, `cancel_swarm`, the stop's question (`live`). The exchange is hpc_bridge.exchange's.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import inspect
import json
import posixpath
import re
import secrets
import shlex
import time
from pathlib import Path
from typing import Any, Literal, NamedTuple

from . import batch, jobs, meter, scheduler_ops, session_shell
from .agents import Agent
from .context import AppCtx
from .exchange import exchange_of, exchange_scope
from .ledger import SWARM_MAX_HOURS, EnvelopeCeiling, EnvelopeError, Ledger
from .models import (
    BatchStatus,
    BlockLeft,
    CancelResult,
    JobInfo,
    NodeResult,
    ShellOutcome,
    SwarmInfo,
    SwarmNode,
    SwarmStatus,
    SwarmTerms,
    SwarmWorker,
)

RENEW_S = 60.0                    # the owner renews every counterpart's lease this often (its tick)
LOOP_S = RENEW_S                  # the owner's loop ticks this often (real time)
CALL_TIMEOUT_S = 10.0             # every call to a counterpart is bounded: a dead one never answers
COORDINATOR_LAPSE_S = 900.0       # D14: the coordinator is gone after this long with no call…
ACTIVE_GRACE_S = 900.0            # …and a worker is active (D20) with a call this recent, or a command running
LOGIN_WAIT_S = 120.0              # a login-shape command on another facility's endpoint (the loop's reads there)
GONE_WAIT_S = 60.0                # a teardown that cancels a swarm reads its job this long for it to be gone…
GONE_POLL_S = 2.0                 # …this often
NODE_WAIT_S = 20.0                # a node command's sync-wait, well below a harness's 180 s per call
SILENT_S = 3 * RENEW_S            # 3 missed renewals: a counterpart silent this long is `lost` (never `down`)
STALE_S = 3 * RENEW_S             # an owner whose heartbeat is this old, and whose process is gone, is taken over
COUNTERPART_DIR = ".hpc-bridge/counterpart"   # in the facility home
ACADEMY = "academy-py==1.0.0"
HANDLE = re.compile(r"^hnd-[0-9a-f]{12}$")
TASK = re.compile(r"^(hnd-[0-9a-f]{12})\.(\d+)$")

# Where a closing swarm's stop is (the ledger's `stop`; "none" while it is open). `run_stops` takes it a step a look:
#   drain_due  a drain is owed (D15), counted from `stop_at`: TERM every command once — or, nothing running, qdel_due
#   draining   the TERM went out (`stop_step_at`); after the grace the lead is asked to exit
#   lead_exit  the lead was asked to exit: the job ends with it (read until the scheduler lists it no more)
#   qdel_due   `qdel <its id>` is owed: sent until the scheduler's listing comes back after it
#   qdel_sent  sent with that evidence (`stop_step_at`): read until the scheduler lists it no more
STOPS = ("none", "drain_due", "draining", "lead_exit", "qdel_due", "qdel_sent")

# O3, settled live on Aurora (job 9153546, 2026-12-02): the job's head node starts each other host's counterpart over
# ssh, detached and off the ssh's stdio; the agent's own mpiexec then worked. Never mpiexec (a nested one put both its
# runs on the first node); Aurora's pbsdsh has no -u. `$__hpcb_h`: the host, `$__hpcb_i`: its node index,
# `$__hpcb_cmd`: the counterpart's command line (job.sh's own).
# The ssh line's remote part goes through `sh -c '…'` (quoted by job.sh's __hpcb_q): the user's login shell on the node
# parses it first, and a csh would read `2>&1` as an error.
LAUNCHERS = {
    "ssh": 'ssh -n -o BatchMode=yes -o StrictHostKeyChecking=accept-new "$__hpcb_h" '
           '"sh -c $(__hpcb_q "nohup $__hpcb_cmd --node $__hpcb_i >/dev/null 2>&1 &")"',
    "srun": 'srun --nodes=1 --ntasks=1 --overlap --nodelist="$__hpcb_h" /bin/sh -c '
            '"$__hpcb_cmd --node $__hpcb_i" </dev/null >/dev/null 2>&1 &',
}
DEFAULT_LAUNCH = {"pbs": "ssh", "slurm": "srun"}


def _now() -> float:
    return time.time()


def launch_line(how: str) -> str:
    """The one line of a swarm's job script that starts a counterpart on another node (O3)."""
    if how not in LAUNCHERS:
        raise ValueError(f"no launcher {how!r}: one of {sorted(LAUNCHERS)} (never mpiexec)")
    return LAUNCHERS[how]


def _led(app: AppCtx) -> Ledger:
    return batch.ledger_of(app)


async def _maybe(v: Any) -> Any:
    return await v if inspect.isawaitable(v) else v


def _terms(row: dict[str, Any]) -> SwarmTerms:
    return SwarmTerms.model_validate(json.loads(row["terms"]))


def _owner_is_me(app: AppCtx, row: dict[str, Any]) -> bool:
    me = batch.owner_of(app)
    return row.get("owner_host") == me.host and int(row.get("owner_pid") or 0) == me.pid


def deadline_of(led: Ledger, row: dict[str, Any]) -> float | None:
    """When the swarm ends: its newest confirmation's iat plus its terms' deadline_hours (the ledger's view; the
    server verified it when it opened the swarm)."""
    r = led._con.execute("select max(iat) from swarm_confirm where swarm_id = ?", (row["id"],)).fetchone()
    if r is None or r[0] is None:
        return None
    return float(r[0]) + min(float(_terms(row).deadline_hours), SWARM_MAX_HOURS) * 3600.0


# ---- the counterpart, laid down over the login shape -----------------------------------------------------------------

def _shipped() -> bytes:
    from . import counterpart

    return Path(counterpart.__file__).read_bytes()


def _install_lock_s() -> int:
    """How long an install waits for another's lock: a login task's own ceiling (the first is killed by then)."""
    from .config import _task_ceiling_s
    from .shapes import shape_config

    return int(_task_ceiling_s(shape_config("login")))


def install_cmd(cfg: dict[str, Any]) -> str:
    """One POSIX command for the free login shape: the counterpart's directory (0700), counterpart.py (the shipped
    file, written again only when its sha256 differs), its venv with academy-py (built once, ON THE LOGIN NODE, with
    the user's `uv`, a Python >= 3.10; marked `.ready` when whole), counterpart.json. The venv build reaches PyPI
    directly, and when that fails and the facility names a `node_proxy`, once more through it (ALCF's login nodes may
    need it) — the proxy is set for that build alone."""
    src = _shipped()
    sha = hashlib.sha256(src).hexdigest()
    b64 = base64.b64encode(src).decode()
    cfg64 = base64.b64encode(json.dumps(cfg, sort_keys=True).encode()).decode()
    build = (f'rm -rf "$d/venv" && "$u" venv "$d/venv" --python ">=3.10" && "$u" pip install --python '
             f'"$d/venv/bin/python" "{ACADEMY}" && touch "$d/venv/.ready"')
    if cfg.get("proxy"):
        p = shlex.quote(str(cfg["proxy"]))
        build = (f"{{ {build}; }} || ( export https_proxy={p} http_proxy={p} HTTPS_PROXY={p} HTTP_PROXY={p}; "
                 f"{build} )")
    return (f'umask 077; d="$HOME/{COUNTERPART_DIR}"; mkdir -p "$d" && chmod 700 "$d" '
            '|| { echo "HPCB_CP_FAILED cannot create $d"; exit 0; }; '
            # one install at a time per facility home (two collects, or a restart's resend, never race on the venv's
            # rm -rf): where the login node has flock (util-linux), the second waits for the first — at most an install
            # task's own ceiling, as envs' builds wait (by then the first was killed) — then finds .ready
            f'exec 9>"$d/install.lock"; command -v flock >/dev/null 2>&1 && flock -w {_install_lock_s()} 9; '
            'h=$( (sha256sum "$d/counterpart.py" 2>/dev/null || shasum -a 256 "$d/counterpart.py" 2>/dev/null) '
            '| cut -c1-64); '
            f'if [ "$h" != "{sha}" ]; then printf %s \'{b64}\' | base64 --decode > "$d/counterpart.py.new" '
            '&& mv "$d/counterpart.py.new" "$d/counterpart.py"; fi; '
            'if [ ! -f "$d/venv/.ready" ]; then u=$(command -v uv 2>/dev/null || echo "$HOME/.local/bin/uv"); '
            f'{{ {build}; }} '
            '>"$d/venv.log" 2>&1 || { echo "HPCB_CP_FAILED the counterpart venv (see $d/venv.log)"; exit 0; }; fi; '
            f"printf %s '{cfg64}' | base64 --decode > \"$d/counterpart.json\"; "
            'echo HPCB_CP_READY')


# The swarm core's own login sessions, apart from Jobs mode's internal one: its reads in one, each swarm's qsub in a
# session of its own — a qsub task held up (Compute's rate limit, or an answer that never comes) then blocks neither
# the sweeper's reads nor another swarm's submit nor Jobs mode's meter.
SWARM_SESSION = "_hpc-bridge-swarm"


def _submit_session(sid: str) -> str:
    return f"{SWARM_SESSION}-{sid.removeprefix('swm-')}"


def _install_task(app: AppCtx, sid: str) -> tuple[str, Any] | None:
    """(its id, its handle): the install an earlier collect of swarm `sid` left in the swarm's own login session — the
    one its qsub uses later — still a task of THIS process: running, or done and not yet read. A restart loses it."""
    session = _submit_session(sid)
    return next(((tid, h) for tid, h in app.tasks.items() if h.session_id == session), None)


async def _login_shell(app: AppCtx, cmd: str, session: str) -> Any:
    from . import server

    return await server._run_shell(app, cmd, session_id=session, shape="login")


async def _login_run(app: AppCtx, cmd: str, row: dict[str, Any] | None = None) -> str:
    """`cmd` on the login shape of the swarm's OWN endpoint (`row`'s): the bound one's channel when it is that one (the
    swarm core's own session), else a login runner for it (a swarm is looked after whatever is bound now)."""
    eid = str((row or {}).get("endpoint_id") or "")
    if not eid or eid == app.state.endpoint_id:
        return jobs._text(await _login_shell(app, cmd, SWARM_SESSION))
    return await asyncio.to_thread(_elsewhere(app, eid), cmd)


def _elsewhere(app: AppCtx, eid: str) -> Any:
    """A plain login-shape runner for endpoint `eid` (a swarm's, this process bound elsewhere): each command one
    task, its stdout and stderr the answer."""
    from .shapes import shape_config

    runner = app.swarm_logins.get(eid)
    if runner is None:
        runner = app.runner_factory(eid, user_endpoint_config=shape_config("login"), walltime=LOGIN_WAIT_S - 10.0,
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


async def _write_token(app: AppCtx, tok: str) -> None:
    """The exchange token into the counterparts' 0600 file, by a FUNCTION task on the login shape: never in a
    shell's text (another user's `ps` on the login node would show it). The function goes as its source
    (`runner.submit_function`), the secret as its argument: the endpoint has no hpc_bridge, and Python 3.14's dill
    cannot pickle code. Written once: it outlives the swarm (`_token_for`)."""
    from . import counterpart, warmth

    runner = warmth._runner_for(app, "login")
    fut = runner.submit_function(counterpart.write_secret, f"{COUNTERPART_DIR}/credential", tok)
    await asyncio.to_thread(fut.result, 120)


async def lay_down(app: AppCtx, ex: Any, tok: str | None, sid: str) -> tuple[str, str] | None:
    """The counterpart on the facility home, and the token. None when ready; else (what, why): "running" — its install
    still runs on the login node past the sync-wait (retryable: nothing is decided, the next collect reads that same
    task); "failed" — why not, in the outcome's own words (`_install_why`).

    The install runs in the swarm's own login session, so another swarm's never holds it up. A collect reads the one an
    earlier collect of this swarm left there (`_install_task`, at once: a collect spends at most one sync-wait) instead
    of sending a second copy beside it — within this process (a restart loses the task; the install's lock then keeps
    two from racing). One past its task's ceiling (counted from its submit) may only be queued behind other login work,
    and is still being set up, as `_poll_task` says of any task; past the ceiling and the grace for a lost task
    (`warmth._overdue`, the same rule) it has failed. The install is idempotent, so one that did not run (`failed`
    with no marker: never sent, or lost on its way) is sent once more at once. An HPCB_CP_FAILED is a real failure
    (the venv build): never retried."""
    from . import server, warmth

    cfg: dict[str, Any] = {"exchange": ex.url}
    # the facility's `node_proxy` (its details or catalog entry: the one way in) is the counterpart's alone
    if (proxy := getattr(getattr(app.facility, "profile", None), "node_proxy", None)):
        cfg["proxy"] = str(proxy)
    cmd = install_cmd(cfg)
    session = _submit_session(sid)
    earlier = _install_task(app, sid)
    if earlier is not None and warmth._overdue(earlier[1]):
        return "failed", (f"its install, task {earlier[0]}, has had no result past its ~{int(earlier[1].ceiling_s)} s "
                          f"ceiling and {int(warmth._LOST_TASK_GRACE_S)} s more: presumed lost")
    out = await server._poll_task(app, earlier[0]) if earlier else await _login_shell(app, cmd, session)
    if out.phase == "failed" and "HPCB_CP_" not in jobs._text(out):
        out = await _login_shell(app, cmd, session)
    if out.phase == "running":
        return "running", f"its install, task {out.task_id}, is still running there"
    text = jobs._text(out)
    if "HPCB_CP_READY" not in text:
        m = re.search(r"HPCB_CP_FAILED (.*)", text)
        return "failed", m.group(1) if m else _install_why(out)
    if tok:
        await _write_token(app, tok)
    return None


def _install_why(out: ShellOutcome) -> str:
    """Why the install answered neither HPCB_CP_READY nor HPCB_CP_FAILED: the outcome's phase and its own words (its
    notice, the error text or output it carried), never a bare "no answer"."""
    said = "; ".join(s for s in (out.notice, " ".join(jobs._text(out).split())[-200:]) if s)
    code = f", exit {out.exit_code}" if out.exit_code is not None else ""
    return f"its install came back {out.phase}{code}: {said or 'with nothing said'}"


# ---- the job script --------------------------------------------------------------------------------------------------

def _directives(sched: str, request: str) -> list[str]:
    """The request the user confirmed, as the script's directive lines (one per option)."""
    toks = request.split()[1:]
    if sched == "pbs":
        return [f"#PBS {toks[i]} {toks[i + 1]}" for i in range(0, len(toks) - 1, 2)]
    return [f"#SBATCH {t}" for t in toks]


def job_script(app: AppCtx, row: dict[str, Any], *, job_id: str, envelope_id: str, mailbox: str,
               deadline_at: float) -> str:
    """The swarm's frozen job script: its directives exactly the confirmed request's (plus the facility's own
    scheduler_options lines), the job's hosts in order, one counterpart per other host (the launch line), the lead's in
    the foreground — when it exits, the job ends."""
    t = _terms(row)
    sched = t.scheduler
    sid = row["id"]
    prefix = "#PBS" if sched == "pbs" else "#SBATCH"
    head = [f"#PBS -N hpcb-{sid}"] if sched == "pbs" else [f"#SBATCH --job-name=hpcb-{sid}"]
    head += _directives(sched, t.request)
    opts = getattr(getattr(app.facility, "profile", None), "scheduler_options", None) or ""
    head += [ln.strip() for ln in str(opts).splitlines() if ln.strip().startswith(prefix + " ")]
    how = getattr(app.facility, "swarm_launch", None) or DEFAULT_LAUNCH.get(sched, "ssh")
    hosts = ('awk \'!seen[$0]++\' "$PBS_NODEFILE" > nodes' if sched == "pbs"
             else 'scontrol show hostnames "$SLURM_JOB_NODELIST" > nodes')
    # the job's own scheduler variables for the commands on EVERY node (one reached over ssh has a login's
    # environment): the agent's own mpiexec then finds its job from any node
    job_env = (['cp "$PBS_NODEFILE" nodefile',
                "printf 'PBS_JOBID=%s\\nPBS_NODEFILE=%s\\n' \"$PBS_JOBID\" \"$__hpcb_dir/nodefile\" > job.env"]
               if sched == "pbs" else
               ["printf 'SLURM_JOB_ID=%s\\nSLURM_JOBID=%s\\nSLURM_JOB_NODELIST=%s\\nSLURM_NODELIST=%s\\n"
                "SLURM_JOB_NUM_NODES=%s\\nSLURM_NNODES=%s\\n' \"$SLURM_JOB_ID\" \"${SLURM_JOBID:-$SLURM_JOB_ID}\" "
                "\"$SLURM_JOB_NODELIST\" \"${SLURM_NODELIST:-$SLURM_JOB_NODELIST}\" \"${SLURM_JOB_NUM_NODES:-}\" "
                "\"${SLURM_NNODES:-}\" > job.env"])
    native = '${PBS_JOBID:-}' if sched == "pbs" else '${SLURM_JOB_ID:-}'
    dm = int(t.dead_man_minutes) * 60
    cmd = (f"'$__hpcb_cp/venv/bin/python' '$__hpcb_cp/counterpart.py' --swarm {sid} --job {job_id} "
           f"--dir '$__hpcb_dir' --dead-man-s {dm} --deadline {int(deadline_at)} --mailbox {mailbox} "
           f"--native $__hpcb_job --scheduler {sched}")
    scrub = session_shell.ENDPOINT_VENV_SCRUB.rstrip("\n").split("\n")
    return "\n".join([
        "#!/bin/bash", *head,
        f"# hpc-bridge swarm {sid} (job {job_id}, envelope {envelope_id}): frozen when it was written; its sha256 is "
        "on the ledger",
        f"__hpcb_dir={batch.quoted_dir(jobs.job_dir(app, job_id))}",
        'cd "$__hpcb_dir" || exit 1',
        *scrub,
        f'__hpcb_cp="$HOME/{COUNTERPART_DIR}"',
        f"__hpcb_job={native}",
        "# the job's nodes, in order: node i is line i+1",
        hosts,
        *job_env,
        f'__hpcb_cmd="{cmd}"',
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
    ]) + "\n"


# ---- the scheduler's word --------------------------------------------------------------------------------------------

def _listing_cmd(sched: str, natives: list[str], since: float | None = None) -> str:
    """The jobs' listing, run under TZ=UTC0 (the repo's idiom, as for sacct and scontrol): the scheduler prints its
    times in UTC, read as UTC (`meter.utc_epoch`) — never in the login node's zone (Aurora's), nor the laptop's. The
    same text is Jobs mode's meter reading (`_meter`): PBS's qstat as its markers say it; on Slurm, with `since`, the
    meter's own sacct and squeue after the listing."""
    ids = " ".join(shlex.quote(n) for n in natives)
    if sched == "pbs":
        return (f'echo HPCB_QSTAT_BEGIN; env TZ=UTC0 qstat -x -f -F json {ids} 2>/dev/null; __rc=$?; '
                'echo "HPCB_QSTAT_END $__rc"; echo "HPCB_QSTAT_RC=$__rc"')
    listing = (f'echo HPCB_QSTAT_BEGIN; env TZ=UTC0 squeue -h -o "%i|%T|%S" -j {",".join(natives)} 2>/dev/null; '
               'echo "HPCB_QSTAT_END $?"')
    if since is None:
        return listing
    return f"{listing}; {meter.slurm_cmd(time.strftime('%Y-%m-%dT%H:%M:%S', time.gmtime(since)))}"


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


def _parse_listing(sched: str, out: str) -> dict[str, Listed] | None:
    """{base id: Listed} of the jobs listed; None when the read failed."""
    m = re.search(r"HPCB_QSTAT_BEGIN\n(.*?)HPCB_QSTAT_END (\d+)", out, re.S)
    if m is None:
        return None
    body = m.group(1)
    got: dict[str, Listed] = {}
    if sched == "pbs":
        try:
            data = json.loads(body[body.index("{"):]) if "{" in body else {"Jobs": {}}
        except ValueError:
            return None
        for jid, rec in (data.get("Jobs") or {}).items():
            es = rec.get("Exit_status")
            out_path = rec.get("Output_Path")
            got[jid.split(".")[0]] = Listed(
                str(rec.get("job_state") or "?"), meter.utc_epoch(rec.get("stime")),
                es if isinstance(es, int) else None, meter._pbs_secs((rec.get("resources_used") or {}).get("walltime")),
                str(out_path).split(":", 1)[-1] if out_path else None, listed=True,
                end=meter.utc_epoch(rec.get("obittime")))
        return got
    for line in body.splitlines():
        parts = line.strip().split("|")
        if len(parts) >= 2 and parts[0]:
            start = None   # squeue's %S is a pending job's EXPECTED start: a start only once the job has one
            if len(parts) > 2 and parts[1] in _SLURM_STARTED and re.match(r"^\d{4}-\d{2}-\d{2}T", parts[2]):
                start = meter.utc_epoch(parts[2][:19], "%Y-%m-%dT%H:%M:%S")
            got[parts[0].split("_")[0]] = Listed(parts[1], start, listed=True)
    return got


_SLURM_STARTED = {"RUNNING", "COMPLETING", "CONFIGURING", "SUSPENDED"}   # squeue states whose %S is a real start
_GONE = {"F", "COMPLETED", "CANCELLED", "FAILED", "TIMEOUT", "BOOT_FAIL", "NODE_FAIL", "OUT_OF_MEMORY", "DEADLINE",
         "PREEMPTED"}


def _job_row(led: Ledger, row: dict[str, Any]) -> dict[str, Any] | None:
    """The swarm's job row, once its submit wrote one."""
    jid = row.get("job_id")
    return led.job(jid) if jid and jid != "submitting" else None


def _since(led: Ledger, row: dict[str, Any]) -> float | None:
    """Where the meter's Slurm accounting read starts for the swarm's job: shortly before its row was made."""
    j = _job_row(led, row)
    return float(j["created_at"]) - 120 if j else None


def _meter(led: Ledger, row: dict[str, Any], out: str) -> None:
    """The swarm's job metered from its listing's text by Jobs mode's own reading (`meter.job_reading`, written as
    `jobs.record_reading` writes every job row): what it charged to date and can still charge. This look is its one
    meter — `jobs.tick` leaves the row to it, as this look reads through the swarm's own endpoint whatever is bound. A
    swarm closed meanwhile (a cancel finished it while a tick read it) keeps what its close recorded."""
    cur = led.swarm(row["id"])
    j = _job_row(led, cur) if cur is not None and cur["state"] != "closed" else None
    if j is None or not j.get("native_id"):
        return
    view = meter.parse_pbs(out) if _terms(row).scheduler == "pbs" else meter.parse_slurm(out)
    jobs.record_reading(led, j, meter.job_reading(j, view), _now())


async def _read_job(app: AppCtx, sched: str, native: str, row: dict[str, Any] | None = None) -> Listed | None:
    """The swarm's job as the scheduler lists it: state "GONE" once it has ended (with what its last listing read) or
    is listed no more; None: not read. With the swarm's `row`, its bill is read from the same text (`_meter`)."""
    led = _led(app)
    out = await _login_run(app, _listing_cmd(sched, [native], _since(led, row) if row else None), row)
    got = _parse_listing(sched, out)
    if got is None:
        return None
    if row is not None:
        _meter(led, row, out)
    st = got.get(native.split(".")[0])
    if st is None or st.state in _GONE:
        return st._replace(state="GONE") if st else Listed("GONE")
    return st


async def lookup(app: AppCtx, sched: str, name: str, row: dict[str, Any] | None = None) -> tuple[str, str | None]:
    """A job by its FULL name (never a listing's truncated one): ("found", its id) | ("none", None) | ("unknown",
    why) when the lookup itself failed (rc ≠ 0: not the same as "not found")."""
    if sched == "pbs":
        cmd = f'qselect -N {shlex.quote(name)} 2>&1; echo "HPCB_RC=$?"'
    else:
        cmd = f'squeue -h -u "${{USER:-$(id -un)}}" -n {shlex.quote(name)} -o %i 2>&1; echo "HPCB_RC=$?"'
    out = await _login_run(app, cmd, row)
    m = re.search(r"HPCB_RC=(\d+)", out)
    if m is None or m.group(1) != "0":
        return "unknown", (out.strip()[-200:] or "no answer")
    ids = [ln.strip() for ln in out.split("HPCB_RC=")[0].splitlines() if re.match(r"^\d+", ln.strip())]
    return ("found", ids[0]) if ids else ("none", None)


async def _user_jobs(app: AppCtx, sched: str, row: dict[str, Any]) -> list[str]:
    """The user's jobs listed now on the swarm's endpoint (the baseline: what the user runs before the swarm is never
    the swarm's)."""
    cmd = ('qselect -u "${USER:-$(id -un)}" 2>/dev/null' if sched == "pbs"
           else 'squeue -h -u "${USER:-$(id -un)}" -o %i 2>/dev/null')
    out = await _login_run(app, cmd + "; true", row)
    return [ln.strip() for ln in out.splitlines() if re.match(r"^\d+", ln.strip())]


# ---- the account -----------------------------------------------------------------------------------------------------

def accrue(led: Ledger, sid: str, now: float) -> None:
    """Every billed node-second since the last look into exactly one bucket, by the node's state then: busy (a command
    running), held (assigned, nothing running), free, starting, lost. From the scheduler's start time on."""
    for n in led.swarm_nodes(sid):
        at = n.get("acct_at")
        if at is None or n["state"] == "ended":
            continue
        dt = max(0.0, now - float(at))
        fields: dict[str, Any] = {"acct_at": now}
        st = n["state"]
        if st in ("assigned", "draining"):
            key = "busy_s" if int(n.get("running") or 0) > 0 else "held_s"
            fields[key] = float(n.get(key) or 0.0) + dt
            if n.get("handle"):
                h = led.swarm_handle(n["handle"]) or {}
                led.update_swarm_handle(n["handle"], **{key: float(h.get(key) or 0.0) + dt})
        else:
            other = {"free": "free_s", "starting": "starting_s", "lost": "lost_s"}.get(st)
            if other:
                fields[other] = float(n.get(other) or 0.0) + dt
        led.update_swarm_node(sid, int(n["idx"]), **fields)


def _hours(s: Any) -> float:
    return round(float(s or 0.0) / 3600.0, 6)


def _node_info(n: dict[str, Any]) -> SwarmNode:
    return SwarmNode(node=int(n["idx"]), host=n.get("host"), state=n["state"], worker=n.get("worker"),
                     handle=n.get("handle"), busy_node_hours=_hours(n.get("busy_s")),
                     held_node_hours=_hours(n.get("held_s")), free_node_hours=_hours(n.get("free_s")),
                     starting_node_hours=_hours(n.get("starting_s")), lost_node_hours=_hours(n.get("lost_s")))


def _job_info(led: Ledger, row: dict[str, Any]) -> JobInfo | None:
    jid = row.get("job_id")
    if not jid or jid == "submitting":
        return None
    j = led.job(jid)
    return jobs.job_info(j) if j is not None else None


def info_of(row: dict[str, Any], deadline_at: float | None = None) -> SwarmInfo:
    return SwarmInfo(swarm_id=row["id"], state=row["state"], coordinator=str(row.get("coordinator") or ""),
                     requested_at=float(row["requested_at"]), opened_at=row.get("opened_at"), deadline_at=deadline_at)


# ---- the submit ------------------------------------------------------------------------------------------------------

def ceiling_refusal(app: AppCtx, terms: SwarmTerms) -> str | None:
    """HPC_BRIDGE_ENVELOPE_MAX: the swarm's cap with the open envelopes' on its facility and account must fit — never
    added across units (node-hours to billing units)."""
    top, open_caps, clash = jobs._ceiling_room(app, [terms.account or ""], terms.unit)
    if top is None:
        return None
    if clash is not None:
        return (f"HPC_BRIDGE_ENVELOPE_MAX, the operator's ceiling on open budgets, is {top:g} {jobs.ceiling_unit()}; "
                f"the swarm's budget is its envelope: {clash}")
    if open_caps + float(terms.cap) > top + 1e-9:
        return (f"the swarm's cap {terms.cap:g} {terms.unit} with the {open_caps:g} already open on this facility and "
                f"account would pass HPC_BRIDGE_ENVELOPE_MAX ({top:g} {terms.unit}, the operator's ceiling on open "
                "budgets): ask for a smaller swarm, or close another budget first")
    return None


class SubmitResult:
    def __init__(self, job: JobInfo | None = None, reason: str | None = None, notice: str = "") -> None:
        self.job, self.reason, self.notice = job, reason, notice


def _fail_submit(led: Ledger, sid: str, job_id: str | None, env_id: str | None, why: str, *,
                 sweep: bool = False) -> None:
    """The submit failed: its job refused, its envelope closed, the swarm closed. `sweep`: decided without evidence
    (no job of its name was listed, yet its qsub may have run): the sweeper reads its name until its deadline."""
    if job_id:
        led.update_job(job_id, state="refused", reason=why[:300])
    if env_id:
        led.update_envelope(env_id, state="closed", closed_at=_now(), close_reason="its swarm's submit failed")
    led.update_swarm(sid, job_id=None, **({"sweep": 1} if sweep else {}))
    led.finish_swarm(sid, reason=f"its submit failed: {why}"[:300], now=_now())


async def ensure_job(app: AppCtx, row: dict[str, Any], deadline_at: float) -> SubmitResult:
    """The swarm's one job: claimed in one transaction, then laid down, reserved, written, submitted. Answers its
    JobInfo (None while another process's submit is in flight), or why it failed (the swarm then closed). ANY failure
    on the way closes the swarm (`_submit_failed`): it is never left claimed, its coordinator never locked out."""
    led = _led(app)
    sid = row["id"]
    claim = led.claim_swarm_submit(sid, batch.owner_of(app), now=_now())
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
        got = await _submit_failed(app, led, row, ids, f"{type(exc).__name__}: {exc}"[:300])
    finally:
        SUBMITTING.discard(sid)
    if (left := await end_mailbox(app, sid)) is not None:   # a submit refused after its mailbox was made
        got.notice = f"{got.notice} {left}".strip()
    return got


SUBMITTING: set[str] = set()   # the swarms whose submit THIS process is making (its tick never settles their claim)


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
    if why is not None:
        _fail_submit(led, sid, None, None, why)
        return SubmitResult(None, reason or "submit_failed", f"Nothing was submitted: {why}. The swarm is closed.")
    led.update_swarm(sid, session_root=app.scratch_root)   # its own login session (its install's, its qsub's): reset
    if (laid := await lay_down(app, ex, tok, sid)) is not None:                          # when the swarm ends
        what, why = laid
        if what == "running":   # retryable: nothing submitted; the swarm stays open, its submit claimable again
            led.update_swarm(sid, job_id=None)
            return SubmitResult(None, notice=(
                f"Its counterpart is still being set up on the login node ({why}): nothing is submitted yet. Call "
                f"open_swarm(swarm_id=\"{sid}\") again shortly: this server reads that same task, never sending a "
                "second copy beside it"))
        _fail_submit(led, sid, None, None, f"the counterpart could not be laid down on the login node: {why}")
        return SubmitResult(None, "submit_failed", f"Nothing was submitted: the counterpart could not be laid down "
                                                   f"on the login node ({why}). The swarm is closed.")
    if (moved := _rebound(app, led, row, t, None, None)) is not None:   # the install took minutes: still there?
        return moved
    spec = jobs.spec_of(app, command="true", session_id="default", account=t.account, partition=t.queue,
                        nodes=t.nodes_per_job, cores=None, memory_gb=None, gpus=None, whole_node=True,
                        walltime=t.walltime, array=None, depends_on=None)
    baseline = await _user_jobs(app, sched, row)
    try:   # the swarm's own facility and endpoint, never whatever is bound
        led.add_envelope(env_id, facility=t.facility or row.get("facility"), account=t.account, unit=t.unit,
                         cap=float(t.cap), deadline=deadline_at, approved_by=sid, owner=batch.owner_of(app),
                         endpoint_id=row.get("endpoint_id"), ceiling=jobs.ceiling(), ceiling_unit=jobs.ceiling_unit())
    except EnvelopeCeiling as exc:
        _fail_submit(led, sid, None, None, str(exc))
        return SubmitResult(None, "envelope_ceiling", f"Nothing was submitted: {exc}. The swarm is closed.")
    ids.env_made = True
    if baseline:
        led.exclude_jobs(env_id, baseline)
    try:
        # the terms' own figures (in the terms' unit: node-hours on a PBS queue with no charge weights)
        led.reserve_job(env_id, job_id, session=sid, worst_case=float(t.worst_case) / t.jobs, nodes=t.nodes_per_job,
                        account=t.account, partition=t.queue, source="swarm", state="reserved", scheduler=sched,
                        walltime_s=spec.walltime_s, rate=float(t.rate) * t.nodes_per_job,
                        min_charge_h=spec.min_charge_h, deadline=deadline_at)
    except EnvelopeError as exc:
        _fail_submit(led, sid, None, env_id, str(exc))
        return SubmitResult(None, "submit_failed", f"Nothing was submitted: {exc}. The swarm is closed.")
    ids.reserved = True
    # the swarm's own mailbox on the exchange (each counterpart's "started" message): made once, on its row at once —
    # a collect undone mid-way keeps it for the next; it is terminated when the swarm closes (`end_mailbox`)
    mailbox = (led.swarm(sid) or {}).get("mailbox") or str(await _maybe(ex.new_mailbox()))
    led.update_swarm(sid, mailbox=mailbox)
    text = job_script(app, row, job_id=job_id, envelope_id=env_id, mailbox=mailbox, deadline_at=deadline_at)
    try:
        path, sha = await jobs.write_job_script(app, job_id, text)
    except jobs.JobRefusal as exc:
        _fail_submit(led, sid, job_id, env_id, str(exc))
        return SubmitResult(None, "submit_failed", f"Nothing was submitted: {exc}. The swarm is closed.")
    led.update_job(job_id, script_path=path, script_hash=sha)
    led.update_swarm(sid, envelope_id=env_id)
    now_row = led.swarm(sid) or row
    if now_row["state"] != "open" or now_row.get("job_id") != "submitting":   # closed or cancelled meanwhile: its
        why = now_row.get("close_reason") or "closed before its submit"        # qsub never goes
        _fail_submit(led, sid, job_id, env_id, why)
        return SubmitResult(None, "closed", (f"Swarm {sid} was {now_row['state']} before its job was submitted "
                                             f"({why}): nothing was submitted, nothing bills."))
    if (moved := _rebound(app, led, row, t, job_id, env_id)) is not None:   # C1 at the moment of the qsub itself
        return moved
    ids.sent = True                          # from here the job may reach the scheduler, whatever comes back
    out = await _qsub(app, sid, job_id, path, spec)
    task = getattr(out, "globus_task_id", None) or getattr(out, "task_id", None)
    if getattr(out, "phase", None) == "running" and task:
        # its task still runs (Globus Compute's rate limit can hold it, live on Aurora): the claim keeps its task id,
        # and nothing is decided until that task is done — by the loop, or the coordinator's next collect
        led.update_swarm(sid, submit_task=str(task))
        word = "qsub" if sched == "pbs" else "sbatch"
        return SubmitResult(None, notice=(f"Its {word} is on its way: the task that runs it is still running (task "
                                          f"{task}). Nothing is decided until it is done; call open_swarm(swarm_id="
                                          f"\"{sid}\") again shortly"))
    return await _decide(app, led, row, job_id, env_id, jobs._text(out))


def _rebound(app: AppCtx, led: Ledger, row: dict[str, Any], t: SwarmTerms, job_id: str | None,
             env_id: str | None) -> SubmitResult | None:
    """None while the server is still bound to the swarm's own facility and endpoint. Else nothing is sent: its job
    row and envelope, if made, are undone, and the claim is released — the swarm stays open, to be collected again
    where the user confirmed it (`swarm._bound_elsewhere`, C1, checked again here: a rebind can come mid-collect)."""
    from . import swarm as swarm_mod

    if (why := swarm_mod._bound_elsewhere(app, row, t)) is None:
        return None
    if job_id:
        led.update_job(job_id, state="refused", reason="its swarm's server was bound elsewhere at its submit")
    if env_id:
        led.update_envelope(env_id, state="closed", closed_at=_now(), close_reason="nothing was submitted")
    led.update_swarm(row["id"], job_id=None)
    return SubmitResult(None, "other_facility", why)


async def _qsub(app: AppCtx, sid: str, job_id: str, path: str, spec: Any) -> Any:
    """The swarm's qsub/sbatch over the login shape, in the swarm's own submit session: its ShellOutcome (`running`,
    with its task id, while the task still runs past the sync wait)."""
    return await _login_shell(app, jobs.submit_cmd(app, job_id, path, spec), _submit_session(sid))


async def _decide(app: AppCtx, led: Ledger, row: dict[str, Any], job_id: str, env_id: str | None,
                  raw: str) -> SubmitResult:
    """The swarm's submit, decided from its DONE task's output: a job id — recorded, the swarm goes on (ended by its
    id, with evidence, if it closed meanwhile); the scheduler's refusal (a nonzero exit) — closed; no id (the output
    lost) — only now its job by its full name decides (PBS lists a job as soon as qsub returns): found, recorded;
    none, closed; the lookup failing, the claim stays for the loop to decide."""
    sid = row["id"]
    t = _terms(row)
    sched = t.scheduler
    word = "qsub" if sched == "pbs" else "sbatch"
    native = jobs.submit_receipt(app, raw)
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
            return SubmitResult(None, "submit_failed", f"{word} answered with no job id, and no job of the swarm's "
                                "name is listed: it never reached the scheduler, nothing bills. The swarm is closed; "
                                "ask for it again.")
        native = got
    assert native is not None
    led.update_job(job_id, native_id=native, state="queued")
    led.update_swarm(sid, job_id=job_id, submit_task=None)
    led.add_swarm_nodes(sid, job_id, t.nodes_per_job)
    now_row = led.swarm(sid) or row
    if now_row["state"] != "open":          # it closed while its qsub ran: its job is ended by its id, with evidence
        led.reopen_to_end(sid)
        line = await end_job(app, sid, now_row.get("close_reason") or "closed while its job was submitted")
        w2 = "qdel" if sched == "pbs" else "scancel"
        return SubmitResult(_job_info(led, led.swarm(sid) or now_row), "closed", (
            f"Swarm {sid} closed while its job {native} was being submitted ({now_row.get('close_reason') or 'closed'})"
            f": {line or f'`{w2} {native}` could not be sent yet (hpc-bridge sends it on its next look)'}."))
    return SubmitResult(_job_info(led, now_row))


async def _submit_failed(app: AppCtx, led: Ledger, row: dict[str, Any], ids: _Ids, why: str) -> SubmitResult:
    """A submit that failed on the way (an exception: the endpoint gone, an answer lost). Before its qsub was sent:
    undone, the swarm closed. After: its output is lost — its job by its full name decides (`_decide`)."""
    if ids.sent:
        return await _decide(app, led, row, ids.job, ids.env if ids.env_made else None, "")
    _fail_submit(led, row["id"], ids.job if ids.reserved else None, ids.env if ids.env_made else None, why)
    return SubmitResult(None, "submit_failed", f"Nothing was submitted: {why}. The swarm is closed; ask for it again "
                                               "once the cause is fixed.")


def _record_task_id(app: AppCtx, row: dict[str, Any]) -> dict[str, Any]:
    """The claim's qsub task: its Globus id recorded on the claim as soon as the SDK has it (a task held client-side
    by Compute's rate limit has none yet: this process's handle stands in) — durable, so any process can poll it by
    the REST path (`poll_task`'s interactive-task record, written here too). The row as it is now."""
    t = row.get("submit_task")
    if not t or batch.is_task_uuid(str(t)):
        return row
    h = app.tasks.get(str(t))
    gid = getattr(getattr(h, "future", None), "task_id", None) if h is not None else None
    if not (isinstance(gid, str) and batch.is_task_uuid(gid)):
        return row
    from . import server

    batch.record_interactive(app, gid, shape="login", session_id=server._INTERNAL_SESSION, result_key=None,
                             handle=str(t))
    _led(app).update_swarm(row["id"], submit_task=gid)
    return _led(app).swarm(row["id"]) or row


async def settle_claim(app: AppCtx, row: dict[str, Any]) -> None:
    """A submit no call is deciding: its claim's task polled by its id (any process may: Globus Compute keeps a
    task's result) — still running, nothing is decided; done, its output decides (`_decide`). A claim with no task id
    (its claimant died before the task was known) is decided by the job's full name; one that never wrote its job (no
    envelope on the row) never reached the scheduler. Never this process's own submit in flight (SUBMITTING)."""
    from . import server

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
        out = await server._poll_task(app, str(row["submit_task"]), wait=0.0)
        if getattr(out, "phase", None) == "running":
            return
        raw = jobs._text(out)
    SUBMITTING.add(sid)
    try:
        await _decide(app, led, row, jid, row.get("envelope_id"), raw)
    finally:
        SUBMITTING.discard(sid)


# ---- ending ----------------------------------------------------------------------------------------------------------

def _end_cmd(sched: str, native: str, *, qdel: bool, since: float | None = None) -> str:
    q = shlex.quote(native)
    kill = (f"qdel {q} 2>&1; " if sched == "pbs" else f"scancel {q} 2>&1; ") if qdel else ""
    return kill + _listing_cmd(sched, [native], since)


def begin_end(led: Ledger, sid: str, why: str) -> tuple[str | None, str | None, bool]:
    """The first half of ending a swarm's job (every close path's, the user's `hpc-bridge close` too): the swarm
    `closing` (closed when it never had a job), its handles retired. Returns (the command to run on the login shape —
    the qdel, until one was sent with evidence it ran, then the scheduler's listing —, the job's id, whether the
    command carries the qdel), or (None, None, False) when there is nothing to end or to read."""
    row = led.swarm(sid)
    if row is None or row["state"] == "closed":
        return None, None, False
    led.close_swarm(sid, reason=why, now=_now())   # an abort's stop is timed (`stop_at`), as a drain's
    row = led.swarm(sid) or row
    jid = row.get("job_id")
    if row["state"] == "closed" or not jid or jid == "submitting":
        return None, None, False
    native = (led.job(jid) or {}).get("native_id")
    if not native:
        return None, None, False
    send = row.get("stop") != "qdel_sent"
    if send and row.get("stop") != "qdel_due":      # an end now (abort, close, a stop) overtakes a drain
        led.update_swarm(sid, stop="qdel_due")
    return _end_cmd(_terms(row).scheduler, str(native), qdel=send, since=_since(led, row)), str(native), send


def after_end(led: Ledger, sid: str, out: str, *, sent: bool) -> bool | None:
    """The second half: the listing read. None when it did not come back — no evidence the command ran (a busy
    login session, a failed task, an empty answer): the stop stays `qdel_due` and the qdel is sent again. Else the
    qdel counts as sent (`qdel_sent`), and the swarm closes (its envelope and job too) once the scheduler lists the
    job no more: True when it is gone."""
    row = led.swarm(sid)
    if row is None:
        return True
    got = _parse_listing(_terms(row).scheduler, out)
    if got is None:
        return None
    if sent:
        led.update_swarm(sid, stop="qdel_sent", stop_step_at=_now())
    _meter(led, row, out)
    j = _job_row(led, row)
    native = str((j or {}).get("native_id") or "")
    if not native:
        return False
    st = got.get(native.split(".")[0])
    if st is not None and st[0] not in _GONE:
        return False
    _finished(led, row, j, st)
    return True


def end_words(word: str, native: str, sent: bool, gone: bool | None) -> str:
    """What an answer says of a qdel: sent (with evidence it ran), or not sent yet — never that it ran."""
    if not sent:
        return ""
    if gone is None:
        return (f"`{word} {native}` could not be sent yet (the login node gave no answer); hpc-bridge sends it again "
                "on its next look")
    return f"`{word} {native}` sent"


# The exits a stop of hpc-bridge's own explains (a drain, a cancel, the deadline: the swarm's `stop` is set): the lead
# ended when asked (0), or the job was TERMed or KILLed by it (bash's 128 + n, PBS's 256 + n; -3, PBS's own delete).
# Such a job reads CANCELLED (live on Aurora, a drained job read FAILED, exit 143); any other exit is the job's own.
_OUR_STOP_EXITS = {0, 128 + 15, 128 + 9, 256 + 15, 256 + 9, -3}


def _ended_by_our_stop(row: dict[str, Any], seen: Listed) -> bool:
    """The job ended by our stop: an exit that stop explains, AND it ended after the stop was made (obittime, in whole
    seconds, at or after the second of the swarm's `stop_at`: a drain's, an abort's). Unknown either way (no obittime,
    no stop time), the exit keeps its own reading — never hiding a failure of the job's own before the stop (an OOM
    kill, 137, then a cancel)."""
    return (row.get("stop") not in (None, "none") and seen.exit in _OUR_STOP_EXITS and seen.end is not None
            and row.get("stop_at") is not None and seen.end >= int(float(row["stop_at"])))


def _finished(led: Ledger, row: dict[str, Any], j: dict[str, Any] | None, seen: Listed | None = None) -> None:
    """The swarm's job has ended (or is listed no more): it, its envelope and the swarm closed — once: a swarm already
    closed (a cancel finished it while a tick read it) is left as it is, never rewritten from a stale row.

    Its bill is the meter's, from the same listing (`_meter`: Jobs mode's reading — PBS's stime→obittime, never below
    the queue's minimum charge); an end no listing showed keeps its last reading, and the rest of its worst case stays
    held (status says "not known yet"). Recorded here: when it ended (PBS's obittime; else when it was seen gone, never
    past its start + walltime: it is never requeued), its state and exit status — CANCELLED when our stop ended it —,
    its start if no look saw it running, and why it ended (`_ended_on_its_own`)."""
    from .config import _parse_hhmmss

    sid = row["id"]
    cur = led.swarm(sid)
    if cur is None or cur["state"] == "closed":
        return
    row = cur
    read = seen is not None and seen.listed and _terms(row).scheduler == "pbs"
    start = row.get("started_at") or (seen.start if seen is not None else None)
    limit = _parse_hhmmss(_terms(row).walltime)
    if seen is not None and seen.end is not None:
        end = seen.end
    else:   # seen gone now; it cannot have run past its walltime
        end = min(_now(), float(start) + limit) if start and limit else _now()
    if start is not None and float(start) > end:   # a start read wrong (after its end): not known
        start = None
    if j is not None:
        upd: dict[str, Any] = {"state": "cancelled" if row["state"] == "closing" else "done", "ended_at": end,
                               "sched_state": "FINISHED"}
        if read and seen is not None:
            upd["exit_code"] = seen.exit
            if seen.exit is not None:   # its state by its exit status, as jobs mode reads PBS (an exit code shows)…
                upd["sched_state"] = "CANCELLED" if _ended_by_our_stop(row, seen) else meter.pbs_ended_state(seen.exit)
        led.update_job(j["id"], **upd)
    if start is not None and not row.get("started_at"):
        led.update_swarm(sid, started_at=start)
    if row.get("envelope_id"):
        native = (j or {}).get("native_id")
        led.update_envelope(row["envelope_id"], state="closed", closed_at=_now(),
                            close_reason=f"its swarm's job {native} ended" if native else "its swarm's job ended")
    why = (_ended_on_its_own(seen, _terms(row).walltime) if read and seen is not None and row["state"] == "open"
           else "its job ended")
    led.finish_swarm(sid, reason=why, now=_now())


def _ended_on_its_own(seen: Listed, walltime: str) -> str:
    """Why an open swarm's job ended with no stop of hpc-bridge's, as far as PBS says: its exit status, how long it ran
    (its walltime reached, when it was), and where its output is. No cause is guessed beyond that."""
    from .config import _parse_hhmmss

    said = ", ".join(x for x in (f"exit {seen.exit}" if seen.exit is not None else "",
                                 f"after {_duration(seen.used_s)}" if seen.used_s is not None else "") if x)
    limit = _parse_hhmmss(walltime)
    reached = f"; it reached its walltime ({walltime})" if seen.used_s and limit and seen.used_s >= limit else ""
    where = f"; its output: {seen.output}" if seen.output else ""
    return f"its job ended on its own ({said or 'no exit status read'}){reached}{where}"


def _duration(s: float) -> str:
    n = round(s)
    return " ".join(f"{v} {u}" for v, u in ((n // 3600, "h"), (n % 3600 // 60, "min"), (n % 60, "s")) if v) or "0 s"


async def end_job(app: AppCtx, sid: str, why: str) -> str:
    """THE way a swarm's job ends, whichever path closes the swarm: `qdel <its id>` over the swarm's own endpoint's
    login shape (never `-u`), until it was sent with evidence it ran, then the scheduler's listing; the swarm
    `closing` until the job is listed no more. Returns what an answer says of the qdel (`end_words`; "" when none was
    sent by this call)."""
    led = _led(app)
    row = led.swarm(sid)
    if row is None:
        return ""
    cmd, native, sent = begin_end(led, sid, why)
    if cmd is None:
        return ""
    gone = after_end(led, sid, await _login_run(app, cmd, row), sent=sent)
    return end_words("qdel" if _terms(row).scheduler == "pbs" else "scancel", str(native), sent, gone)


async def run_stops(app: AppCtx) -> None:
    """Every closing swarm's stop, on any facility, a step further (`STOPS`): a qdel owed is sent, a drain owed takes
    its next step. The loop's alone (its tick, reconcile): no tool call waits on another swarm's end."""
    led = _led(app)
    for row in led.swarms(states=("closing",)):
        try:
            if row.get("stop") == "qdel_due":
                await end_job(app, row["id"], row.get("close_reason") or "its swarm closed")
            elif row.get("stop") in ("drain_due", "draining") and row.get("job_id") not in (None, "submitting"):
                await _drain_step(app, row)
        except Exception:  # noqa: BLE001 - it stays owed: the next look tries again
            pass


async def until_gone(app: AppCtx, sid: str, why: str) -> bool:
    """End the swarm's job and read the scheduler until it lists the job no more, at most GONE_WAIT_S (a teardown's:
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


def _unconfirmed(led: Ledger, row: dict[str, Any], j: dict[str, Any] | None, native: str) -> None:
    """A closing swarm whose job cannot be read (its endpoint gone) and that cannot be running any more — past its
    deadline (its counterparts end it there) plus its walltime: closed, unconfirmed, naming the qdel to run."""
    word = "qdel" if _terms(row).scheduler == "pbs" else "scancel"
    led.update_swarm(row["id"], close_reason=(
        f"{row.get('close_reason') or 'closing'}; closed unconfirmed: its endpoint could not be read after its "
        f"deadline and walltime had passed. If the scheduler still lists job {native}, run `{word} {native}` on the "
        "facility")[:600])
    _finished(led, led.swarm(row["id"]) or row, j)


# ---- roles: who is calling -------------------------------------------------------------------------------------------

def _coordinator(row: dict[str, Any]) -> str:
    c = json.loads(row["terms"]).get("coordinator")
    return c if isinstance(c, str) else ""


def touch(app: AppCtx, agent: Agent, row: dict[str, Any]) -> None:
    if agent.id and agent.id == _coordinator(row):
        _led(app).update_swarm(row["id"], coordinator_call=_now())


# ---- assignment ------------------------------------------------------------------------------------------------------

def _node_refusal(reason: str, notice: str, sid: str | None = None) -> NodeResult:
    return NodeResult(phase="refused", reason=reason, swarm_id=sid, notice=notice)


def _held_words(led: Ledger, sid: str) -> str:
    parts = []
    for n in led.swarm_nodes(sid):
        what = (f"{n['worker']}" if n.get("worker") else n["state"])
        parts.append(f"node {n['idx']}: {what}")
    return "; ".join(parts)


async def assign(app: AppCtx, agent: Agent, swarm_id: str, worker: str) -> NodeResult:
    """assign_node: the coordinator gives any free node of its swarm's job to `worker` (a handle)."""
    ensure_loop(app)
    led = _led(app)
    row = led.swarm(swarm_id) if isinstance(swarm_id, str) else None
    if row is None:
        return _node_refusal("unknown_swarm", f"No swarm {swarm_id!r} in the ledger: open one with open_swarm.")
    if _coordinator(row) != agent.id or agent.implicit:
        return _node_refusal("swarm_worker", f"Refused: only the coordinator of {swarm_id} (the agent that asked for "
                                             "it) gives its nodes out. Ask the coordinator.", swarm_id)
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
    got, data = led.assign_swarm_node(swarm_id, worker.strip(), handle, per_agent=t.nodes_per_agent,
                                      agents=t.agents, now=_now())
    if got == "per_agent_max":
        n = next((x for x in led.swarm_nodes(swarm_id) if x["idx"] == data["idx"]), None)
        return NodeResult(phase="refused", reason="per_agent_max", swarm_id=swarm_id, handle=data["handle"],
                          node=_node_info(n) if n else None,
                          notice=(f"{worker} already holds its {t.nodes_per_agent} node(s) (the per-agent max): "
                                  f"{data['handle']} (node {data['idx']}). Nothing changed."))
    if got == "swarm_full":
        return NodeResult(phase="refused", reason="swarm_full", swarm_id=swarm_id, notice=(
            f"No node of {swarm_id} can be given to {worker} now ({t.agents} worker(s) at most, "
            f"{t.nodes_per_agent} node(s) each): {_held_words(led, swarm_id)}. Give one back with cancel(\"hnd-…\"), "
            "wait for a draining node, or ask for a bigger swarm with open_swarm."))
    if data.get("acct_at") is None and row.get("started_at"):
        led.update_swarm_node(swarm_id, int(data["idx"]), acct_at=_now())
    return NodeResult(phase="assigned", swarm_id=swarm_id, handle=handle, node=_node_info(data), notice=(
        f"Node {data['idx']} of {swarm_id} is {worker}'s: give {worker} its handle {handle}. It runs commands there "
        f"with run_shell(node=\"{handle}\", command=…) and gives it back with cancel(\"{handle}\")."
        + (" The swarm's job is not running yet: its commands answer cold_start until it does."
           if data["state"] == "starting" else "")))


# ---- using a node ----------------------------------------------------------------------------------------------------

def _shell_refusal(reason: str, notice: str, *, block: str = "warm") -> ShellOutcome:
    return ShellOutcome(phase="refused", reason=reason, block_state=block, notice=notice)  # type: ignore[arg-type]


def _check_handle(app: AppCtx, agent: Agent, handle: str
                  ) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]] | ShellOutcome:
    """(the handle, its swarm, its node) when `agent` may use it now; else the refusal."""
    led = _led(app)
    h = led.swarm_handle(handle) if HANDLE.match(str(handle or "")) else None
    if h is None:
        return _shell_refusal("unknown_node", f"No node handle {handle!r}: the coordinator gives one with "
                                              "assign_node.")
    row = led.swarm(h["swarm_id"]) or {}
    if row.get("state") in ("closing", "closed"):
        return _shell_refusal("swarm_closed", f"Swarm {h['swarm_id']} is {row.get('state')}: its nodes take no more "
                                              "commands.")
    if h.get("released_at") is not None:
        return _shell_refusal("node_released", f"Node handle {handle} is retired: {h.get('released_why')}. It is "
                                                "no one's now. Ask the coordinator for a node (assign_node).")
    if agent.implicit:
        return _shell_refusal("not_your_node", f"Node handle {handle} is a named agent's: this call names none. Ask "
                                                "the coordinator.")
    t = _terms(row)
    bound = led.bind_handle(handle, agent.id, per_agent=t.nodes_per_agent)
    if bound == "other":
        return _shell_refusal("not_your_node", f"Node handle {handle} is another agent's. Ask the coordinator for a "
                                                "node of your own (assign_node).")
    if bound == "per_agent_max":
        return _shell_refusal("per_agent_max", f"You already hold {t.nodes_per_agent} node(s) of {h['swarm_id']} "
                                                "(the per-agent max): this handle stays free for another worker. Ask "
                                                "the coordinator.")
    if bound == "released":
        return _shell_refusal("node_released", f"Node handle {handle} was given back. Ask the coordinator.")
    led.update_swarm_handle(handle, last_call=_now())
    touch(app, agent, row)
    node = next((n for n in led.swarm_nodes(h["swarm_id"]) if n["idx"] == h["idx"]), {})
    return h, row, node


def _cold(row: dict[str, Any], led: Ledger) -> ShellOutcome:
    j = led.job(row["job_id"]) if row.get("job_id") and row["job_id"] != "submitting" else None
    t = _terms(row)
    return ShellOutcome(phase="cold_start", block_state="cold", notice=(
        f"Nothing was sent: the swarm's job {(j or {}).get('native_id') or '(being submitted)'} is not running yet "
        f"(queue {t.queue}), or this node's counterpart is not up. Call again shortly; status(\"{row['id']}\") shows "
        "its nodes."))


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
               ticket: Any = None) -> ShellOutcome:
    """A node call that got no answer, saying only what is known. With a ticket the command started there: poll it,
    never run it again. Without one it may or may not have run (a send can arrive while its answer is lost, a lost
    node's included): the same command again on this node is the same request, run once — anywhere else it could run
    twice. Its swarm closing or closed: nothing more runs there (a poll or a resend would be refused), and it says only
    that. Its counterpart unheard for SILENT_S: lost. The bound is the one waited; the exception is named even when it
    has no text (asyncio's TimeoutError has none)."""
    sid, idx = row["id"], int(node["idx"])
    now_row = led.swarm(sid) or row
    n = next((x for x in led.swarm_nodes(sid) if x["idx"] == idx), node)
    said = f"No answer from node {idx}'s counterpart within {bound:g} s ({str(exc) or type(exc).__name__})."
    if now_row["state"] in ("closing", "closed"):
        return ShellOutcome(phase="failed", block_state="warm", notice=(
            f"{said} Its swarm is {now_row['state']} ({now_row.get('close_reason') or 'ending'}): its job has ended or "
            f"is ending, and nothing more runs there. status(\"{sid}\") shows the swarm."))
    if n.get("state") == "lost":
        known = (f" Its counterpart has not been heard for over {SILENT_S:g} s (lost): the node may be gone, or only "
                 "the way back from it.")
    else:
        known = ""
    if ticket is not None:
        then = (f" The command started there (ticket {ticket}): poll it with poll_task(\"{handle}.{ticket}\"); do not "
                "run it again.")
    else:
        then = (" The command may or may not have run: the same command sent again to this node is the same request "
                "and runs once; anywhere else it could run twice.")
    return ShellOutcome(phase="failed", block_state="warm",
                        notice=f"{said}{known}{then} status(\"{sid}\") shows the swarm.")


def _node_submit(command: str) -> str | None:
    """The scheduler submit (qsub, sbatch, salloc: by any path) a node's command runs, or None. Read only in command
    position, by run_shell's own lexer: past keywords, VAR=value and wrappers (`nohup`, `env`, `xargs`, …), inside
    command substitutions, `bash -c`, `eval`, `find -exec` and the bodies of the functions the command defines; never
    a name in an argument, a quoted string or a comment (`grep qsub log` runs). An `srun` step in the swarm's own job
    runs. A command named by a variable or a substitution (`$X a.sh`, `$(which qsub) a.sh`) is known only when it
    runs, so it is not seen here; nor is a submit inside a script the command runs."""
    sub = scheduler_ops._submission(command, inside_job=True, bodies=True)
    return sub.command if sub is not None else None


async def node_shell(app: AppCtx, agent: Agent, handle: str, command: str, session_id: str, shape: str,
                     confirm_spend: bool) -> ShellOutcome:
    """run_shell(node=…): the command on the node, through its counterpart (never a Compute task)."""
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
    _h, row, node = checked
    led = _led(app)
    if (sub := _node_submit(command or "")) is not None:
        return _shell_refusal("node_submit", f"Refused, nothing was sent: the command runs `{sub}`, and a job "
                                             "submitted from a swarm's node is billed outside the swarm's budget. Ask "
                                             "the coordinator.")
    if node.get("state") in (None, "starting") or not node.get("counterpart"):
        return _cold(row, led)
    session = session_id or "default"
    pending = led.pending_request(handle, session, command)
    request = pending["request"] if pending else secrets.token_hex(8)
    if pending is None:
        led.add_request(request, handle=handle, session=session, command=command, now=_now())
    ex = exchange_of(app)
    cp = str(node["counterpart"])
    bound = CALL_TIMEOUT_S
    ticket = None
    try:
        got = await ex.call(cp, "run", {"session": session, "command": command, "request": request},
                            timeout=bound)
        if got.get("refused") == "busy":   # as a block's session refuses it (#18): nothing ran, nothing is pending
            led.update_request(request, returned=1)
            return _shell_refusal("busy_session", (
                f"Nothing was run: session {session!r} on this node still runs a command (poll_task(\"{handle}."
                f"{got.get('ticket')}\")). Poll it, or run in another session_id: two commands can't share one "
                "session's cwd/env at once."))
        if "ticket" not in got:
            return _shell_refusal("swarm_closed" if "stopping" in str(got) else "invalid",
                                  f"The node refused the command: {got.get('refused')}")
        ticket = str(got["ticket"])
        led.update_request(request, ticket=ticket)
        led.update_swarm_node(row["id"], int(node["idx"]), last_seen=_now())
        bound = NODE_WAIT_S + CALL_TIMEOUT_S
        polled = await ex.call(cp, "poll", {"ticket": got["ticket"], "wait_s": NODE_WAIT_S}, timeout=bound)
    except Exception as exc:  # noqa: BLE001 - no answer, whatever the reason
        return _no_answer(led, row, node, handle, bound, exc, ticket=ticket)
    accrue(led, row["id"], _now())
    out = _outcome(polled, handle)
    if pending is not None:
        out.notice = ("This is the same request as an earlier one whose outcome you have not had yet: it runs once, "
                      "and this answer is that run's (once you have its outcome, the same command again runs again)."
                      + (f" {out.notice}" if out.notice else ""))
    if out.phase == "complete":
        led.update_request(request, returned=1)
    _note_running(led, row, node, polled, out)
    return out


def _note_running(led: Ledger, row: dict[str, Any], node: dict[str, Any], got: dict[str, Any],
                  out: ShellOutcome) -> None:
    """The node's `running`: its counterpart's own count, every session's (one command ending never clears it while
    another runs: a drain reads it). A counterpart that sends no count (an earlier build's): at least 1 while this
    command runs; else the next renewal's count stands."""
    n = got.get("running", 1 if out.phase == "running" else None)
    if isinstance(n, int):
        led.update_swarm_node(row["id"], int(node["idx"]), running=n)


async def poll(app: AppCtx, agent: Agent, task_id: str, wait: float) -> ShellOutcome:
    """poll_task("hnd-….n"): a node command's outcome."""
    ensure_loop(app)
    m = TASK.match(task_id or "")
    if m is None:
        return _shell_refusal("unknown_node", f"{task_id!r} is no node task.")
    handle, ticket = m.group(1), m.group(2)
    checked = _check_handle(app, agent, handle)
    if isinstance(checked, ShellOutcome):
        return checked
    _h, row, node = checked
    if not node.get("counterpart"):
        return _cold(row, _led(app))
    led = _led(app)
    bound = float(wait or 0) + CALL_TIMEOUT_S
    try:
        got = await exchange_of(app).call(str(node["counterpart"]), "poll",
                                          {"ticket": ticket, "wait_s": max(0.0, min(float(wait or 0), 60.0))},
                                          timeout=bound)
    except Exception as exc:  # noqa: BLE001 - no answer, whatever the reason
        return _no_answer(led, row, node, handle, bound, exc, ticket=ticket)
    if "refused" in got:
        return _shell_refusal("unknown_node", f"The node does not know task {task_id}: {got['refused']}")
    accrue(led, row["id"], _now())
    out = _outcome(got, handle)
    if out.phase == "complete" and (req := led.request_by_ticket(handle, ticket)) is not None:
        led.update_request(req["request"], returned=1)
    _note_running(led, row, node, got, out)
    return out


# ---- giving a node back, and ending the swarm ------------------------------------------------------------------------

def _left(led: Ledger, row: dict[str, Any]) -> list[BlockLeft]:
    j = led.job(row["job_id"]) if row.get("job_id") and row["job_id"] != "submitting" else None
    if not j or not j.get("native_id"):
        return []
    return [BlockLeft(job_id=str(j["native_id"]), bill_until=jobs._iso(j.get("deadline")),
                      how_to_end=f"cancel(\"{row['id']}\") ends the swarm's job; its walltime ends it at the latest")]


async def release(app: AppCtx, agent: Agent, handle: str, mode: str) -> CancelResult:
    """cancel("hnd-…"): a node given back — its commands ended (drain: TERM, the grace, kill; abort: kill now), its
    handle retired, the node free (still billed: a node cannot leave its job)."""
    ensure_loop(app)
    led = _led(app)
    h = led.swarm_handle(handle) if HANDLE.match(handle or "") else None
    if h is None:
        return CancelResult(id=str(handle), status="refused", notice=(
            f"{handle!r} is not a node handle (hnd- and 12 hex digits; a task id hnd-….n is not one)."))
    row = led.swarm(h["swarm_id"]) or {}
    mine = agent.id and (h.get("agent_id") in (None, agent.id))
    if agent.id != _coordinator(row) and not mine:
        return CancelResult(id=handle, status="refused", notice=(
            f"Refused: node handle {handle} is another agent's; only its holder or the coordinator gives it back."))
    if h.get("released_at") is not None:
        return CancelResult(id=handle, status="down", mode="abort" if mode == "abort" else "drain",
                            notice=f"Node handle {handle} was already given back.")
    touch(app, agent, row)
    accrue(led, h["swarm_id"], _now())
    node = next((n for n in led.swarm_nodes(h["swarm_id"]) if n["idx"] == h["idx"]), {})
    draining = False
    if node.get("counterpart") and node.get("state") not in ("starting", "ended"):
        ex = exchange_of(app)
        try:
            if mode == "abort":
                await ex.call(str(node["counterpart"]), "reset", {}, timeout=CALL_TIMEOUT_S)
            else:
                st = await ex.call(str(node["counterpart"]), "status", {}, timeout=CALL_TIMEOUT_S)
                if int(st.get("running") or 0) > 0:
                    await ex.call(str(node["counterpart"]), "signal", {"sig": "TERM"}, timeout=CALL_TIMEOUT_S)
                    draining = True
                else:
                    await ex.call(str(node["counterpart"]), "reset", {}, timeout=CALL_TIMEOUT_S)
        except Exception:  # noqa: BLE001 - no answer, whatever the reason
            draining = True
    led.release_swarm_handle(handle, why=f"given back ({mode})", now=_now(),
                             node_state="draining" if draining else "free")
    if draining:
        led.update_swarm_node(h["swarm_id"], int(h["idx"]), running=1)
    left = _left(led, row)
    return CancelResult(id=handle, status="draining" if draining else "down", mode="abort" if mode == "abort" else
                        "drain", blocks_left=left, notice=(
        f"Node {h['idx']} is given back: its handle {handle} is retired"
        + (", and its commands got TERM: they are killed after the grace" if draining else "")
        + f". The node is free in swarm {h['swarm_id']} — still billed as part of its job "
          f"{left[0].job_id if left else ''} until the swarm ends — and can be given again with assign_node."))


async def _signal_all(app: AppCtx, row: dict[str, Any], action: str, args: dict[str, Any]) -> None:
    led = _led(app)
    ex = exchange_of(app)
    cps = [str(n["counterpart"]) for n in led.swarm_nodes(row["id"]) if n.get("counterpart")]
    await asyncio.gather(*(ex.call(cp, action, args, timeout=CALL_TIMEOUT_S) for cp in cps), return_exceptions=True)


async def _drain(app: AppCtx, row: dict[str, Any], why: str, *, at: float | None = None) -> None:
    """Admit nothing more (closing, its handles retired), the drain counted from `at` (its deadline; else now); then
    its first step (`_drain_step`)."""
    led = _led(app)
    led.close_swarm(row["id"], reason=why, drain_at=_now() if at is None else at)
    await _drain_step(app, led.swarm(row["id"]) or row)


async def _drain_step(app: AppCtx, row: dict[str, Any]) -> None:
    """A drain, one step a look (D15): nothing running — the job ends now (nothing to checkpoint); else every command
    TERM once; after the grace (from the drain's start or the TERM, the later), the lead exits (`_finish_drain`)."""
    led = _led(app)
    sid = row["id"]
    if row.get("stop") == "drain_due":
        if not any(int(n.get("running") or 0) > 0 for n in led.swarm_nodes(sid)):
            led.update_swarm(sid, stop="qdel_due")
            await end_job(app, sid, row.get("close_reason") or "drained")
            return
        await _signal_all(app, row, "signal", {"sig": "TERM"})
        led.update_swarm(sid, stop="draining", stop_step_at=_now())
        return
    since = max(float(row.get("stop_at") or 0.0), float(row.get("stop_step_at") or 0.0))
    if row.get("stop") == "draining" and _now() - since >= _grace():
        await _finish_drain(app, row)


async def _finish_drain(app: AppCtx, row: dict[str, Any]) -> None:
    """The grace is over: the lead counterpart exits (the job with it); with no answer, the job is cancelled."""
    led = _led(app)
    lead = next((n for n in led.swarm_nodes(row["id"]) if n["idx"] == 0 and n.get("counterpart")), None)
    ended = False
    if lead is not None:
        try:
            got = await exchange_of(app).call(str(lead["counterpart"]), "end", {}, timeout=CALL_TIMEOUT_S)
            ended = "ending" in got
        except Exception:  # noqa: BLE001 - no answer, whatever the reason
            ended = False
    led.update_swarm(row["id"], stop="lead_exit" if ended else "qdel_due")
    if not ended:
        await end_job(app, row["id"], row.get("close_reason") or "drained")


async def _read_gone(app: AppCtx, row: dict[str, Any]) -> bool:
    led = _led(app)
    j = led.job(row["job_id"]) if row.get("job_id") and row["job_id"] != "submitting" else None
    if not j or not j.get("native_id"):
        return not row.get("job_id")
    got = await _read_job(app, _terms(row).scheduler, str(j["native_id"]), row)
    if got is None:
        return False
    if got[0] == "GONE":
        _finished(led, row, j, got)
        return True
    return False


async def cancel_swarm(app: AppCtx, agent: Agent, swarm_id: str, mode: str) -> CancelResult:
    """cancel("swm-…"): the coordinator ends its swarm. abort: `qdel <its job>` now; drain: TERM every command, the
    grace, then the lead exits. `down` once the scheduler lists the job no more."""
    from . import swarm as swarm_mod

    ensure_loop(app)
    led = _led(app)
    row = led.swarm(swarm_id) if swarm_mod.SWARM_ID.match(swarm_id or "") else None
    if row is None:
        return CancelResult(id=str(swarm_id), status="refused", notice=f"No swarm {swarm_id!r} in the ledger.")
    if _coordinator(row) != agent.id:
        return CancelResult(id=swarm_id, status="refused", notice=(
            f"Refused: only the coordinator of {swarm_id} (the agent that asked for it) ends it with cancel. The user "
            f"can, with `hpc-bridge close {swarm_id}` in their own terminal."))
    touch(app, agent, row)
    app.swarms.pop(swarm_id, None)
    m: Literal["drain", "abort"] = "abort" if mode == "abort" else "drain"
    if row["state"] == "closed":
        return CancelResult(id=swarm_id, status="down", mode=m, notice=f"Swarm {swarm_id} is closed: nothing of it "
                                                                       "bills.")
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
        await _drain(app, row, "drained by its coordinator (cancel)")
        now_row = led.swarm(swarm_id) or row
        if now_row["state"] == "closed":
            return CancelResult(id=swarm_id, status="down", mode=m, notice=(
                f"Swarm {swarm_id} is closed: nothing was running on its nodes, so its job ended at once, and the "
                "scheduler lists it no more. Nothing of it bills."))
        if now_row.get("stop") != "draining":
            return CancelResult(id=swarm_id, status="draining", mode=m, blocks_left=_left(led, row), notice=(
                f"Swarm {swarm_id} admits nothing more; nothing was running on its nodes, so its job is being ended "
                f"at once (by its id). Call cancel(\"{swarm_id}\") again: `down` once the scheduler lists it no more."))
        return CancelResult(id=swarm_id, status="draining", mode=m, blocks_left=_left(led, row), notice=(
            f"Swarm {swarm_id} admits nothing more; its nodes' commands got TERM, and after the grace "
            f"({int(_grace())} s) its job ends. Call cancel(\"{swarm_id}\") again: `down` once the scheduler lists it "
            "no more."))
    line = ""
    if m == "abort":       # the qdel goes until it was sent with evidence (end_job knows), then each call reads
        line = await end_job(app, swarm_id, "aborted by its coordinator (cancel)")
    else:
        if row.get("stop") in ("drain_due", "draining"):
            await _drain_step(app, row)
        await _read_gone(app, led.swarm(swarm_id) or row)
    row = led.swarm(swarm_id) or row
    if row["state"] == "closed":
        return CancelResult(id=swarm_id, status="down", mode=m, notice=(
            f"Swarm {swarm_id} is closed: {(line + ', and ') if line else ''}the scheduler lists its job no more. "
            "Nothing of it bills."))
    return CancelResult(id=swarm_id, status="draining", mode=m, blocks_left=_left(led, row), notice=(
        f"Swarm {swarm_id} is closing{(': ' + line) if line else ''}. Call cancel(\"{swarm_id}\") again: `down` "
        "once the scheduler lists its job no more."))


def _grace() -> float:
    from . import counterpart

    return float(counterpart.GRACE_S)


# ---- status ----------------------------------------------------------------------------------------------------------

async def status(app: AppCtx, agent: Agent, swarm_id: str) -> BatchStatus:
    ensure_loop(app)
    led = _led(app)
    row = led.swarm(swarm_id)
    if row is None:
        return BatchStatus(kind="swarm", phase="refused", reason="unknown_swarm",
                           notice=f"No swarm {swarm_id!r} in the ledger.")
    touch(app, agent, row)
    accrue(led, swarm_id, _now())
    row = led.swarm(swarm_id) or row
    t = _terms(row)
    coord = agent.id == _coordinator(row)
    nodes = led.swarm_nodes(swarm_id)
    handles = led.swarm_handles(swarm_id)
    if not coord:
        mine = {h["handle"] for h in handles if h.get("agent_id") == agent.id and agent.id}
        nodes = [n for n in nodes if n.get("handle") in mine]
    job = led.job(row["job_id"]) if row.get("job_id") and row["job_id"] != "submitting" else None
    billed = _billed_node_hours(row, job, len(led.swarm_nodes(swarm_id)))
    workers: dict[str, SwarmWorker] = {}
    for h in handles:
        if not coord and h.get("agent_id") != agent.id:
            continue
        w = workers.setdefault(h["worker"], SwarmWorker(worker=h["worker"]))
        if h.get("released_at") is None:
            w.nodes.append(int(h["idx"]))
        w.busy_node_hours = round(w.busy_node_hours + _hours(h.get("busy_s")), 6)
        w.held_node_hours = round(w.held_node_hours + _hours(h.get("held_s")), 6)
    env = led.envelope(row["envelope_id"]) if row.get("envelope_id") else None
    sw = SwarmStatus(swarm_id=swarm_id, state=row["state"], job=_job_info(led, row),
                     nodes=[_node_info(n) for n in nodes], workers=list(workers.values()),
                     billed_node_hours=(round(billed, 6) if billed is not None else None) if coord else round(sum(
                         _node_info(n).busy_node_hours + _node_info(n).held_node_hours for n in nodes), 6),
                     dead_man_minutes=t.dead_man_minutes, deadline_at=deadline_of(led, row))
    phase = {"requested": "waiting", "open": "open", "closing": "draining", "closed": "closed"}[row["state"]]
    return BatchStatus(kind="swarm", phase=phase, swarm=sw,  # type: ignore[arg-type]
                       envelope=jobs.envelope_info(app, env) if env else None, notice=(
                           f"Swarm {swarm_id}: {row['state']}; {len(nodes)} node(s) shown, "
                           + (f"{billed:.3g} node-hours billed since its job started." if billed is not None else
                              f"node-hours billed: not known yet ({_unknown_why(job)}).")
                           + (f" Closed: {row.get('close_reason')}." if row["state"] == "closed" else "")
                           + (f" Its mailbox on the exchange ({row['mailbox']}) is not removed yet: it holds nothing "
                              "that bills." if row["state"] == "closed" and row.get("mailbox") else "")
                           + _unheard_words(row, led.swarm_nodes(swarm_id), t) if coord else
                           f"Swarm {swarm_id}: your node(s) only."))


def _billed_node_hours(row: dict[str, Any], job: dict[str, Any] | None, nodes: int) -> float | None:
    """What the swarm's job has billed, in node-hours, never below what it has run. Ended: its meter's reading (its
    charge at its rate, per node). Live: the larger of the meter's last reading (`_meter`, each of the loop's looks: a
    look behind, and PBS's own count lags) and its nodes × the time since its start — to its walltime (it is never
    requeued), at least the queue's minimum (`meter.billed_s`). 0 while nothing of it can have run. None ("not known
    yet", never 0) when it may have run and nothing says how long (`_unknown_why`)."""
    from .config import _parse_hhmmss

    if job is None:
        return 0.0
    rate = float(job.get("rate") or 0.0)
    reading = (nodes * float(job.get("charged") or 0.0) / rate
               if (job.get("meter_source") or "none") in ("qstat", "sacct") and rate > 0 else None)
    if job.get("ended_at"):   # its end read (nothing more committed), or not known
        return reading if reading is not None and float(job.get("committed") or 0.0) <= 1e-9 else None
    start, now = row.get("started_at"), _now()
    if start is not None and now >= float(start):
        ran = now - float(start)
        if limit := _parse_hhmmss(_terms(row).walltime):
            ran = min(ran, float(limit))
        return max(nodes * meter.billed_s(ran, job.get("min_charge_h")) / 3600.0, reading or 0.0)
    return reading if reading is not None else (None if start is not None else 0.0)


def _unknown_why(job: dict[str, Any] | None) -> str:
    """What a bill that is not known yet is missing."""
    if job is not None and job.get("ended_at"):
        return "its end was not read; the rest of its worst case stays held in its envelope"
    return "the scheduler has not been read since its job may have started, and no start time was read"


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


def _none_confirmed(row: dict[str, Any], nodes: list[dict[str, Any]], now: float) -> bool:
    """The swarm's job has run CONFIRM_GRACE_S — its start read, or a "started" message kept (`_hear_started`) — and
    none of its counterparts is confirmed: every confirm's answer may be lost to this process's dead listener."""
    if any(n.get("counterpart") for n in nodes):
        return False
    seen = [float(row["started_at"])] if row.get("started_at") else []
    seen += [float(s.get("read_at") or now) for n in nodes for s in _kept(n)]
    return bool(seen) and now - min(seen) > CONFIRM_GRACE_S


async def _renew(app: AppCtx, row: dict[str, Any], now: float) -> None:
    """Every counterpart's lease, renewed. A swarm none of whose counterparts has been heard for its dead-man time
    (`_unheard`), or none confirmed though its job has run a while (`_none_confirmed`), first gets this process's
    exchange client rebuilt, once — a listener dead of a refused reopen, or hung on a half-open stream, is otherwise
    rebuilt only for a new token — and is renewed no more if that brings no answer: its counterparts then end its job
    themselves."""
    led = _led(app)
    ex = exchange_of(app)
    every = led.swarm_nodes(row["id"])
    nodes = [n for n in every if n.get("counterpart") and n["state"] != "ended"]
    if not (_unheard(row, nodes, now) or _none_confirmed(row, every, now)):
        REBUILT.discard(row["id"])
    elif row["id"] in REBUILT:
        return
    else:
        REBUILT.add(row["id"])
        if (rebuild := getattr(ex, "reconnect", None)) is not None:
            await _maybe(rebuild(now))   # `now`: this look's time — k unheard swarms in one look rebuild once

    async def one(n: dict[str, Any]) -> tuple[dict[str, Any], Any]:
        try:
            return n, await ex.call(str(n["counterpart"]), "renew", {}, timeout=CALL_TIMEOUT_S)
        except Exception as exc:  # noqa: BLE001 - no answer, whatever the reason
            return n, exc

    for n, got in await asyncio.gather(*(one(n) for n in nodes)):
        if isinstance(got, dict) and "lease_until" in got:
            fields: dict[str, Any] = {"last_seen": now, "running": int(got.get("running") or 0)}
            if n["state"] == "lost":
                fields["state"] = "assigned" if n.get("handle") else "free"
            if n["state"] == "draining" and not fields["running"]:
                fields["state"] = "free"
            led.update_swarm_node(row["id"], int(n["idx"]), **fields)


def _lost(led: Ledger, row: dict[str, Any], now: float) -> None:
    for n in led.swarm_nodes(row["id"]):
        if n.get("counterpart") and n["state"] in ("free", "assigned", "draining") and \
                now - float(n.get("last_seen") or now) > SILENT_S:
            led.update_swarm_node(row["id"], int(n["idx"]), state="lost")


def _active(led: Ledger, row: dict[str, Any], now: float) -> bool:
    """D20: a worker with a call within the grace, or a command (or its detached work) still running on a node."""
    if any(int(n.get("running") or 0) > 0 for n in led.swarm_nodes(row["id"])):
        return True
    return any(h.get("last_call") and now - float(h["last_call"]) <= ACTIVE_GRACE_S
               for h in led.swarm_handles(row["id"], live=True))


async def tick(app: AppCtx) -> None:
    """One look by this process at every swarm, on ANY facility (each through its own endpoint's login shape): take
    over a dead owner's; for the swarms it owns, read the job, find counterparts it has no id for, renew the
    leases, keep the account, and apply the deadline and the coordinator-gone rule; end what is owed."""
    led = _led(app)
    now = _now()
    me = batch.owner_of(app)
    for row in led.swarms(states=("open", "closing")):
        if not row.get("job_id"):
            continue
        if not led.take_swarm(row["id"], me, now=now, stale_s=STALE_S):
            continue
        row = led.swarm(row["id"]) or row
        try:
            if row["job_id"] == "submitting":
                row = _record_task_id(app, row)
                if not _submitting_here(app, row["id"]):
                    await settle_claim(app, row)
                _undecided_at_deadline(led, row["id"], now)
                continue
            await _tick_one(app, row, now)
        except Exception:  # noqa: BLE001 - one swarm's failed look never skips the others'; its next tick tries again
            pass
    await sweep(app)
    await run_stops(app)
    await reset_sessions(app)
    await end_mailboxes(app)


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


async def _tick_one(app: AppCtx, row: dict[str, Any], now: float) -> None:
    """One owned swarm's look. The leases come first: a read over the login shape that fails (the endpoint offline)
    never skips a renewal, so the swarm lives to its deadline, not its dead-man time."""
    led = _led(app)
    sid = row["id"]
    t = _terms(row)
    try:
        await _hear_started(app, row, now)   # through the exchange: no login shape needed
    except Exception:  # noqa: BLE001 - not heard this look: the next one, or the job's directory
        pass
    if row["state"] == "open" or row.get("stop") in ("drain_due", "draining"):
        await _renew(app, row, now)
    j = led.job(row["job_id"]) or {}
    native = str(j.get("native_id") or "")
    if native:
        try:
            got = await _read_job(app, t.scheduler, native, row)
        except Exception:  # noqa: BLE001 - not read this look
            got = None
        if got is None and row["state"] == "closing" and _past_its_life(led, row, now):
            accrue(led, sid, now)
            _unconfirmed(led, row, j, native)
            return
        if got is not None and got[0] == "GONE":
            accrue(led, sid, now)
            _finished(led, row, j, got)
            return
        # (its state and bill: the meter's, read from the same listing by `_read_job`)
        if got is not None and got[1] is not None and got[0] in ("R", "RUNNING", "B"):
            _start_at(led, sid, min(float(got[1]), now))   # once it runs (never an expected start), never after now
            row = led.swarm(sid) or row
    accrue(led, sid, now)
    if row.get("started_at"):
        try:
            await _discover(app, row, now)
        except Exception:  # noqa: BLE001 - not read this look
            pass
    _lost(led, row, now)
    await _drained_nodes(app, row, now)
    if row["state"] == "open":
        dl = deadline_of(led, row)
        last = max(float(row.get("coordinator_call") or 0.0), float(row.get("opened_at") or 0.0))
        if dl is not None and now >= dl:
            await _drain(app, row, "its deadline passed", at=dl)
        elif now - last > COORDINATOR_LAPSE_S and not _active(led, row, now):
            await _drain(app, row, "its coordinator has been gone (no call) and no worker is active (D14)")


def _start_at(led: Ledger, sid: str, begun: float) -> None:
    """The job's start: the earliest word of it — the scheduler's stime (its listing), or a confirmed counterpart's own
    start (seconds into the job; all there is while no listing is read). A later word (a rerun's stime, which `-r n` /
    `--no-requeue` rule out) never moves it: the bill never counts from less. Each node's account runs from the first
    start known; time an earlier one adds counts as `starting`."""
    was = (led.swarm(sid) or {}).get("started_at")
    if was is not None and begun >= float(was):
        return
    led.update_swarm(sid, started_at=begun)
    for n in led.swarm_nodes(sid):
        if was is None:   # a renewal just now is the newer sign of life
            led.update_swarm_node(sid, int(n["idx"]), acct_at=begun,
                                  last_seen=max(float(n.get("last_seen") or 0.0), begun))
        elif n["state"] != "ended":
            led.update_swarm_node(sid, int(n["idx"]), starting_s=float(n.get("starting_s") or 0.0) + float(was) - begun)


def _past_its_life(led: Ledger, row: dict[str, Any], now: float) -> bool:
    """The swarm's job cannot be running any more: its deadline (its counterparts end it there) plus its walltime."""
    from .config import _parse_hhmmss

    dl = deadline_of(led, row)
    return dl is not None and now >= dl + float(_parse_hhmmss(_terms(row).walltime))


def _missing(led: Ledger, sid: str) -> set[int]:
    return {int(n["idx"]) for n in led.swarm_nodes(sid) if not n.get("counterpart")}


async def _hear_started(app: AppCtx, row: dict[str, Any], now: float) -> None:
    """The counterparts this owner has no id for, from their one "started" message in the swarm's mailbox on the
    exchange — any process reads it, a restarted or a taking-over one too, and no login shape is needed: so renewals
    begin even while the login node is out (`_discover`, the job's directory, is the second path). A read takes a
    message off the exchange, so each is kept on its node's row the moment it is read (`said`) and confirmed from
    there, on this look and the later ones (`_adopt`): a lost answer, a read cut short, a restart lose nothing."""
    led = _led(app)
    sid = row["id"]
    if not _missing(led, sid):
        return

    def keep(m: dict[str, Any]) -> None:
        if m.get("swarm") == sid and isinstance(m.get("node"), int) and m.get("counterpart"):
            led.say_swarm_node(sid, m["node"], {"counterpart": str(m["counterpart"]), "host": m.get("host"),
                                                "began": m.get("began"), "read_at": now})

    if row.get("mailbox"):
        try:
            await asyncio.wait_for(_maybe(exchange_of(app).read_started(str(row["mailbox"]), keep)), CALL_TIMEOUT_S)
        except Exception:  # noqa: BLE001 - what it read is kept; the rest waits on the exchange for the next look
            pass
    await _adopt(app, row, [], now)


async def _discover(app: AppCtx, row: dict[str, Any], now: float) -> None:
    """The counterparts this owner has no id for, read from the job's directory (each writes counterparts/node<i>.json
    at its start): the second path, over the login shape, should a "started" message be lost (`_hear_started`)."""
    led = _led(app)
    j = led.job(row["job_id"]) or {}
    if not j.get("script_path") or not _missing(led, row["id"]):
        return
    d = shlex.quote(posixpath.join(posixpath.dirname(str(j["script_path"])), "counterparts"))
    out = await _login_run(app, f"echo HPCB_CP_BEGIN; cat {d}/node*.json 2>/dev/null; echo; echo HPCB_CP_END", row)
    m = re.search(r"HPCB_CP_BEGIN\n(.*?)HPCB_CP_END", out, re.S)
    said = []
    for line in (m.group(1).splitlines() if m else []):
        try:
            said.append(json.loads(line))
        except ValueError:
            continue
    await _adopt(app, row, said, now)


def _kept(n: dict[str, Any]) -> list[dict[str, Any]]:
    """The counterpart ids read for node `n` and not yet confirmed (`_hear_started`)."""
    try:
        got = json.loads(n.get("said") or "[]")
    except ValueError:
        return []
    return [s for s in got if isinstance(s, dict) and s.get("counterpart")] if isinstance(got, list) else []


async def _adopt(app: AppCtx, row: dict[str, Any], said: list[Any], now: float) -> None:
    """Take a counterpart id for each node with none yet — from `said` (the job's directory) or kept on its row (the
    mailbox's) — only once that counterpart answers, itself, that it is this node of this swarm (a worker's command
    can write the job's directory, or send to the mailbox, too); that answer is its first sign of life, and proof its
    job started (`_start_at`: from when it came up, never after now). One that answers it is not is dropped; one
    that does not answer stays kept, for the next look."""
    led = _led(app)
    sid = row["id"]
    open_ = {int(n["idx"]): n for n in led.swarm_nodes(sid) if not n.get("counterpart")}
    recs = {(i, str(s["counterpart"])): s for i, n in open_.items() for s in _kept(n)}
    recs.update({(r["node"], str(r["counterpart"])): r for r in said
                 if isinstance(r, dict) and r.get("node") in open_ and r.get("counterpart")})
    ex = exchange_of(app)

    async def answer(cp: str) -> Any:
        try:
            return await ex.call(cp, "status", {}, timeout=CALL_TIMEOUT_S)
        except Exception:  # noqa: BLE001 - no answer: kept for the next look
            return None

    keys = list(recs)
    for (i, cp), st in zip(keys, await asyncio.gather(*(answer(cp) for _, cp in keys)), strict=True):
        if st is None:
            continue
        if not (isinstance(st, dict) and st.get("node") == i and st.get("swarm") == sid):
            led.unsay_swarm_node(sid, i, cp)   # it answered: not this node of this swarm
            continue
        n = next((x for x in led.swarm_nodes(sid) if x["idx"] == i), None)
        if n is None or n.get("counterpart"):
            continue
        state = ("assigned" if n.get("handle") else "free") if n["state"] in ("starting", "lost") else n["state"]
        led.update_swarm_node(sid, i, counterpart=cp, host=recs[(i, cp)].get("host"), last_seen=now, state=state,
                              said=None)
        try:   # (an earlier build's counterpart says nothing of it: from now)
            began = min(float(recs[(i, cp)].get("began") or now), now)
        except (TypeError, ValueError):
            began = now
        _start_at(led, sid, began)


async def _drained_nodes(app: AppCtx, row: dict[str, Any], now: float) -> None:
    """A node given back with its commands running (TERM sent): after the grace, its commands killed, the node
    free."""
    led = _led(app)
    for n in led.swarm_nodes(row["id"]):
        if n["state"] != "draining" or not n.get("counterpart"):
            continue
        gone = [h for h in led.swarm_handles(row["id"]) if h["idx"] == n["idx"] and h.get("released_at")]
        if gone and now - float(gone[-1]["released_at"]) >= _grace():
            try:
                await exchange_of(app).call(str(n["counterpart"]), "reset", {}, timeout=CALL_TIMEOUT_S)
                led.update_swarm_node(row["id"], int(n["idx"]), state="free", running=0)
            except Exception:  # noqa: BLE001 - the next tick tries again
                pass


async def reconcile(app: AppCtx) -> None:
    """When the loop starts (any swarm call, a bind): every swarm on any facility whose owner is gone is taken over —
    one past its deadline drained from then (D15: its job ends by the drain's steps), a live one's counterparts asked
    at once (bounded) and adopted. No ledger: nothing to take over."""
    led = batch.ledger_if_any(app)
    if led is None:
        return
    now = _now()
    me = batch.owner_of(app)
    for row in led.swarms(states=("open", "closing")):
        if not row.get("job_id") or not led.take_swarm(row["id"], me, now=now, stale_s=STALE_S):
            continue
        row = led.swarm(row["id"]) or row
        if row["job_id"] == "submitting":
            if not _submitting_here(app, row["id"]):   # never this process's own submit in flight (live, Aurora)
                await settle_claim(app, row)
            _undecided_at_deadline(led, row["id"], now)
            continue
        dl = deadline_of(led, row)
        if dl is not None and now >= dl and row["state"] == "open":
            led.close_swarm(row["id"], reason="its deadline passed while no hpc-bridge was there (reconcile)",
                            drain_at=dl)
            continue
        await _renew(app, row, now)
    await sweep(app)
    await run_stops(app)
    await reset_sessions(app)
    await end_mailboxes(app)


# ---- the sweeper: the backstop ---------------------------------------------------------------------------------------

_LIVE_STATES = {"Q", "R", "H", "W", "T", "S", "B", "PENDING", "RUNNING", "SUSPENDED", "CONFIGURING", "REQUEUED"}


def _named_cmd(sched: str) -> str:
    """The user's live jobs, with their names: a read only (qselect for the ids, qstat for the names: never qdel)."""
    u = '"${USER:-$(id -un)}"'
    if sched == "pbs":
        return (f'echo HPCB_NAMES_BEGIN; ids=$(qselect -u {u} 2>/dev/null); if [ -n "$ids" ]; then '
                'qstat -f -F json $ids 2>/dev/null; fi; echo "HPCB_NAMES_END"')
    return f'echo HPCB_NAMES_BEGIN; squeue -h -u {u} -o "%i|%j|%T" 2>/dev/null; echo "HPCB_NAMES_END"'


def _parse_named(sched: str, out: str) -> dict[str, tuple[str, str]] | None:
    """{job id: (name, state)} of the listing; None when it did not come back."""
    m = re.search(r"HPCB_NAMES_BEGIN\n(.*?)HPCB_NAMES_END", out, re.S)
    if m is None:
        return None
    body, got = m.group(1), dict[str, tuple[str, str]]()
    if sched == "pbs":
        if "{" not in body:
            return got
        try:
            data = json.loads(body[body.index("{"):body.rindex("}") + 1])
        except ValueError:
            return None
        for jid, rec in (data.get("Jobs") or {}).items():
            got[str(jid)] = (str(rec.get("Job_Name") or ""), str(rec.get("job_state") or ""))
        return got
    for line in body.splitlines():
        parts = line.strip().split("|")
        if len(parts) >= 3 and parts[0]:
            got[parts[0]] = (parts[1], parts[2])
    return got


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


def _sweeping(app: AppCtx) -> bool:
    """The loop goes on for the sweeper, or for a closed swarm's own login session still to reset, or its mailbox
    still to remove."""
    led, now = batch.ledger_if_any(app), _now()
    return led is not None and bool(_swept(led, now) or _resets(led, now) or _mailboxes_left(led, now))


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
    claim that never answered and has no job by its deadline closes, saying none appeared."""
    led = _led(app)
    now = _now()
    groups: dict[str, list[dict[str, Any]]] = {}
    for r in _swept(led, now):
        groups.setdefault(str(r.get("endpoint_id") or ""), []).append(r)
    for group in groups.values():
        sched = _terms(group[0]).scheduler
        try:
            listed = _parse_named(sched, await _login_run(app, _named_cmd(sched), group[0]))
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
    led.reopen_to_end(sid)
    line = await end_job(app, sid, "a job of its name found by the sweeper")
    word = "qdel" if _terms(r).scheduler == "pbs" else "scancel"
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
        await asyncio.wait_for(_maybe(exchange_of(app).end_mailbox(box)), CALL_TIMEOUT_S)
    except Exception as exc:  # noqa: BLE001 - left on the exchange: named, and tried again
        return f"Its mailbox on the exchange ({box}) was not removed yet ({type(exc).__name__}: {exc})."
    led.update_swarm(sid, mailbox=None)
    return None


async def end_mailboxes(app: AppCtx) -> None:
    """Each closed swarm's mailbox still on the exchange, terminated (`end_mailbox`), for an hour after its close."""
    for r in _mailboxes_left(_led(app), _now()):
        await end_mailbox(app, r["id"])



def ensure_loop(app: AppCtx) -> None:
    """This process's background loop — started by any swarm call and at bind (`batch_autoloop`): reconcile once,
    then a tick every LOOP_S while a swarm on any facility can bill, its name is swept, or its own login session is
    still to reset (`_sweeping`)."""
    if not app.batch_autoloop or (app.swarm_loop is not None and not app.swarm_loop.done()):
        return

    async def run() -> None:
        try:
            await reconcile(app)
        except Exception:  # noqa: BLE001 - a failed look is the next one's
            pass
        while live(app) or _sweeping(app):
            try:
                await tick(app)
            except Exception:  # noqa: BLE001 - a failed tick is the next one's; the dead-man switch is the backstop
                pass
            app.swarm_ticks += 1
            await asyncio.sleep(LOOP_S)

    try:
        app.swarm_loop = asyncio.get_running_loop().create_task(run())
    except RuntimeError:   # no running loop (a synchronous caller): the next async call starts it
        app.swarm_loop = None


# ---- the stop's question ---------------------------------------------------------------------------------------------

def live(app: AppCtx) -> list[dict[str, Any]]:
    """The swarms whose job can still bill, on ANY facility. No ledger (none yet, or one that cannot live on this
    state dir) means none: a single agent's stop never fails on a look for swarms."""
    led = batch.ledger_if_any(app)
    return [] if led is None else [r for r in led.swarms(states=("open", "closing")) if r.get("job_id")]


def callers(agent: Agent, row: dict[str, Any]) -> bool:
    """Is swarm `row` the caller's: it coordinates it, or it is an agent of the same harness conversation (its `_meta`
    root)? Never by which process looks after it: any process's loop takes over a dead owner's swarm."""
    return bool(agent.id) and (agent.id == _coordinator(row) or bool(agent.root and agent.root == row.get("root_id")))


def for_stop(app: AppCtx, agent: Agent) -> list[dict[str, Any]]:
    """The live swarms a stop or teardown asks about, and may end: those on the endpoint it stops (any session's: the
    question says whose), and the caller's own (`callers`), whatever facility is bound now. Never another session's
    swarm elsewhere."""
    return [r for r in live(app) if r.get("endpoint_id") == app.state.endpoint_id or callers(agent, r)]
