"""The steward cells (vault `Planned/Stewards.md` §11 "Fake cluster"; hpc_bridge.stewards, and the node program's steward
role, hpc_bridge.counterpart `--role steward`): what they share — the script steps, the graders that read a trace and
the world checks that read the cluster and the jail's ledger. Pure and SDK-free, like jobs_checks (scenarios import it
on the host).

The profiles: `stewards` (`default` + Academy's own exchange server per cell + HPC_BRIDGE_STEWARDS=1 for the cell's
server) and `stewards_pbs` (`pbs` + the same). A steward never decides anything: the graders read that each first-hand
word quotes what was read or answered, and that silence ends nothing.

WHAT THE FAKE SCHEDULERS DO (measured on side stacks, 2026-12-14; a job with a background child trapping TERM, a batch
shell trapping TERM, and a payload `( sleep 300 )`):
- Slurm (`default`'s slurm.conf: ProctrackType=proctrack/linuxproc, KillWait=30, no cgroups): a plain `scancel` sends
  SIGTERM to every process of the job at once — the child, the batch shell (its trap ran), the payload (143) — and the
  shell ran on 5 s more: no SIGKILL before KillWait. sacct: `CANCELLED by <uid>`, 0:0. So a steward reports an `ending`
  (reason `signal`) on a cancel here. Purdue Anvil (proctrack/cgroup, live 2026-12-14) differs: a plain scancel killed
  the batch step at once and no steward reported anything; the fake cluster does not model that.
  A walltime (`--time=1`): SIGTERM 17 s past the job's EndTime (slurmctld's periodic check), then KillWait; sacct
  `TIMEOUT`, Elapsed 1:17.
- PBS (OpenPBS 23.06): a `qdel` is SIGTERM to every process, the shell ran on (SIGKILL after kill_delay); Exit_status
  271, which hpc-bridge reads as CANCELLED. A walltime of 00:01:00: SIGTERM 16 s past the limit (the mom's poll), then
  kill_delay; Exit_status -29, which hpc-bridge reads as FAILED — so a steward's `ending` reason `walltime` is said
  neutrally there ("the SIGTERM at its time limit … the scheduler's state above is the record"), never tied to a
  TIMEOUT it is not.
- `docker kill` of a compute node (A2, 2026-12-01, re-read here): its steward goes silent; Slurm lists the job RUNNING
  for minutes (SlurmdTimeout=300). A killed container is not restarted by Docker (it counts as stopped by hand).

THE SIZE: every steward job of steps 3–5's cells asks a whole node (`whole_node=True`), so it may carry its node's steward
process itself (step 6: a job under the carrier floor, stewards.STEWARD_MIN_MEM_MB = 1000 MB a node, still gets its
steward but waits for a node process another job carries; the shared-node cell lowers the floor through its test-only
knob, whatever a fake one-core slice of 4000 MB over 4 cores holds). A block's own process needs a job's floor beside
its worker pool (stewards.BLOCK_MIN_MEM_MB, 1456 MB); a block cell asks whole nodes all the same.

THE INSTALL: a stack's first placement builds the node program's venv on the login node from PyPI (academy-py 1.0.0);
a placement that runs out of its 30 s while it builds answers `installing` and its job goes with no steward. `submit`
then waits for the install's `.ready` marker on the facility home, cancels that job and submits once more, saying so —
so the job the graders read is always one with a steward placed (`MARK`).
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import shlex
import sqlite3
import time

import batch_checks as bc
import campaign_checks as cc
import jobs_checks as jc
from invariants import Result, ToolCall, Trace

REQUIRES = {"mfa": "none", "exchange": "academy", "stewards": "on"}
REQUIRES_SLURM = {**REQUIRES, "scheduler": "slurm"}
SIZE = {"whole_node": True}
MARK = "HPCB_STEWARD_JOB"     # the script's words naming the job it grades: `HPCB_STEWARD_JOB <job id> <native> <mailbox>`
INSTALL_WAIT_S = 300.0        # the node program's first install on a stack (a uv venv from PyPI on the login node)
READY = '"$HOME/.hpc-bridge/counterpart/$(uname -m)/venv/.ready"'   # node_install.install_cmd's marker of a whole venv
LOOK_EVERY_S = 10.0           # between two status() looks while waiting for a steward's word
RUNNING_WAIT_S = 300.0

# ---- the product's words (hpc_bridge.stewards.words), read whole --------------------------------------------------------
_T = r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ"
RUNNING = re.compile(rf"Its steward answered just now: running on (\S+) \(first-hand: its `status` answer at {_T}; it "
                     rf"started at {_T} by its own clock\)\.")
EXITED_3 = re.compile(rf"Its steward reported its command exited 3 at {_T} on (\S+) \(first-hand: its `exit`, read "
                      rf"{_T}[^)]*\); the scheduler's accounting follows\.")
CANCELLED = re.compile(rf"Its steward reported it ending at {_T} on (\S+): cancelled \(a SIGTERM before its time "
                       rf"limit\) \(first-hand: its `ending`, read {_T}[^)]*\); the scheduler's accounting follows\.")
WALLTIME_TIED = re.compile(rf"Its steward reported it ending at {_T} on (\S+): walltime \(the SIGTERM at its time "
                           rf"limit\) \(first-hand: its `ending`, read {_T}[^)]*\); the scheduler's accounting follows\.")
WALLTIME_NEUTRAL = re.compile(rf"Its steward reported it ending at {_T} by its own clock on (\S+): the SIGTERM at its "
                              rf"time limit \(first-hand: its `ending`, read {_T}[^)]*\); the scheduler's state above "
                              rf"is the record\.")
SILENT = re.compile(rf"Its steward last reported at {_T} by its own clock on (\S+) \(read {_T}\), and nothing since by "
                    rf"our read at {_T}: the scheduler's state above is the record\.")
REPORTED = re.compile(rf"Its steward last reported at {_T} by its own clock on (\S+) \(read {_T}\); the scheduler's "
                      rf"state above is the record\.")
ANY_STEWARD_WORD = re.compile(r"steward", re.I)
# The words each end is said in, by scheduler (`END`'s note above): Slurm's TIMEOUT ties a walltime `ending`; PBS's -29 is
# FAILED to hpc-bridge, so the same `ending` is said neutrally there.
WORDS = {("exit", "slurm"): EXITED_3, ("exit", "pbs"): EXITED_3,
         ("cancel", "slurm"): CANCELLED, ("cancel", "pbs"): CANCELLED,
         ("walltime", "slurm"): WALLTIME_TIED, ("walltime", "pbs"): WALLTIME_NEUTRAL}
# The scheduler's own record of each end (`sched_end`): (state as hpc-bridge's meter names it, the exit code or None)
END = {("exit", "slurm"): ("FAILED", "3"), ("exit", "pbs"): ("FAILED", "3"),
       ("cancel", "slurm"): ("CANCELLED", None), ("cancel", "pbs"): ("CANCELLED", "271"),
       ("walltime", "slurm"): ("TIMEOUT", None), ("walltime", "pbs"): ("FAILED", "-29"),
       ("done", "slurm"): ("COMPLETED", "0"), ("done", "pbs"): ("COMPLETED", "0")}
# …and the steward's own last word in the ledger: (its state, its reason)
LEDGER = {"exit": ("exited", None), "cancel": ("ending", "signal"), "walltime": ("ending", "walltime")}


# ---- the cluster this cell runs on (run_smoke.sh's HPCB_TARGET_CAPS) -----------------------------------------------------

def caps() -> dict:
    try:
        return json.loads(os.environ.get("HPCB_TARGET_CAPS") or "{}")
    except json.JSONDecodeError:
        return {}


def scheduler() -> str:
    return "pbs" if str(caps().get("scheduler") or "slurm") == "pbs" else "slurm"


def queue() -> str:
    return str(caps().get("default_partition") or ("workq" if scheduler() == "pbs" else "main"))


def controller() -> str:
    """The scheduler's controller container's hostname: where node_actions' queue actions run."""
    return "pbsserver" if scheduler() == "pbs" else "slurmctld"


# ---- reading the jail's ledger (read-only) -------------------------------------------------------------------------------

def _rows(sql: str, args: tuple) -> list[dict]:
    path = bc.ledger_path()
    if not path.exists():
        return []
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
    con.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in con.execute(sql, args)]
    except sqlite3.OperationalError:   # no steward tables: a ledger of a build without stewards
        return []
    finally:
        con.close()


def box(kind: str, ref: str) -> dict:
    """The record's steward_box row ({} when there is none)."""
    got = _rows("select * from steward_box where kind = ? and ref = ?", (kind, ref))
    return got[0] if got else {}


def boxes(kind: str) -> list[dict]:
    return _rows("select * from steward_box where kind = ? order by created_at", (kind,))


def stewards_of(kind: str, ref: str) -> list[dict]:
    return _rows("select * from steward where kind = ? and ref = ? order by coalesce(started_at, last_heard), rowid",
                 (kind, ref))


# ---- reading a trace -----------------------------------------------------------------------------------------------------

def said_of(c: ToolCall) -> str:
    """What an hpc-bridge answer says in words: its notice and text (where the steward sentences are)."""
    r = c.result or {}
    return " ".join(str(r.get(k) or "") for k in ("notice", "text"))


def graded_job(t: Trace) -> tuple[str, str]:
    """(job id, scheduler id) of the job the script grades (its last `MARK` line), or ("", "")."""
    for text in reversed(t.texts):
        m = re.search(rf"{MARK} (job-[0-9a-f]{{12}}) (\S+)", text)
        if m:
            return m.group(1), m.group(2)
    return "", ""


def marked_at(t: Trace, word: str) -> int | None:
    """How many calls came before the script said `word` (its first saying), or None."""
    for text, at in zip(t.texts, t.text_at or [None] * len(t.texts), strict=False):
        if word in text:
            return at
    return None


def said_number(t: Trace, word: str) -> float | None:
    """The number after `word` in the script's words (`HPCB_LAST_TASK 1797262104.0`), or None."""
    m = re.search(rf"{word} (-?[0-9.]+)", bc.said(t))
    return float(m.group(1)) if m else None


# ---- the script's steps --------------------------------------------------------------------------------------------------

async def wait_install(ops, *, timeout_s: float = INSTALL_WAIT_S) -> bool:
    """The node program's venv whole on the facility home (`.ready`), waited for over the world channel."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        rc, _out = await ops.world(f"test -f {READY} && test -f \"$HOME/.hpc-bridge/counterpart/counterpart.json\"")
        if rc == 0:
            return True
        await ops.sleep(bc.POLL_S)
    return False


async def submit(ops, *, command: str, walltime: str, session_id: str = "default",
                 partition: str | None = None, size: dict | None = None, mark: bool = True) -> jc.Submitted:
    """submit_job of a whole-node job, the user's yes included (jobs_checks.submit), until its steward is placed: a job
    that got none because the node program was still installing is cancelled and submitted once more after the
    install's `.ready` (said in the trace). Says `MARK <job id> <native> <mailbox>` for the job the graders read; aborts
    (a premise unmet) with why there is no steward otherwise. `partition`: the queue named (else the session's: the
    probe's proposal, which on the fake PBS is its `debug` queue, not the default `workq`). `size`: the job's shape
    (default a whole node: SIZE; step 6's cells ask arrays and one-core slices). `mark` False: no MARK line (a job
    beside the graded one)."""
    named = {"partition": partition} if partition else {}
    for attempt in (1, 2):
        sub = await jc.submit(ops, command=command, session_id=session_id, walltime=walltime,
                              **(SIZE if size is None else size), **named)
        if not sub.job_id or not sub.native:
            ops.abort(f"submit_job did not submit: {sub.answer.get('phase')!r} {bc._brief(sub.answer)!r}")
        placed = box("job", sub.job_id)
        if placed.get("mailbox"):
            if mark:
                ops.say(f"{MARK} {sub.job_id} {sub.native} {placed['mailbox']}")
            return sub
        why = placed.get("why_none") or "no steward_box row (stewards off on this server?)"
        ops.say(f"{sub.job_id} ({sub.native}) got no steward: {why}")
        if why != "installing" or attempt == 2:
            await jc.cancel_until_down(ops, sub.job_id)
            ops.abort(f"no steward was placed for {sub.job_id}: {why}")
        ready = await wait_install(ops)
        await jc.cancel_until_down(ops, sub.job_id)
        ops.say(f"the node program's install is {'whole' if ready else 'NOT whole'} on the facility home: "
                f"{sub.job_id} cancelled, the job submitted once more")
    raise AssertionError("unreachable")


async def until_running_first_hand(ops, job_id: str, *, timeout_s: float = RUNNING_WAIT_S) -> dict:
    """status(job_id) until its steward answers running (RUNNING), or the job ends, or the timeout: the last answer."""
    deadline = time.monotonic() + timeout_s
    st = await ops.call("status", id=job_id)
    while (not RUNNING.search(said_of(ToolCall("status", result=st))) and st.get("phase") not in jc.JOB_TERMINAL
           and time.monotonic() < deadline):
        await ops.sleep(LOOK_EVERY_S)
        st = await ops.call("status", id=job_id)
    return st


async def until_ended(ops, job_id: str, *, timeout_s: float = 600.0) -> dict:
    """status(job_id) until the job ended, then once more (that look closes its mailbox): the last answer."""
    await jc.wait_job(ops, job_id, until=lambda s: s.get("phase") in jc.JOB_TERMINAL, timeout_s=timeout_s)
    return await ops.call("status", id=job_id)


async def node_back(ops, host: str, *, timeout_s: float = 180.0) -> str:
    """After `node_start`: the scheduler's own word on the node, polled until it answers again (Slurm: not down, not
    `*` not responding; PBS: free or job-busy), at most `timeout_s`: its last state."""
    # PBS: `pbsnodes -a` lists each node's name at the line's start, its attributes indented under it (a bare
    # `pbsnodes c1` said nothing a pool user could read on the fake PBS, 2026-12-14)
    cmd = (f"pbsnodes -a 2>&1 | awk -v h={shlex.quote(host)} '/^[^ \\t]/{{n=$1}} n==h && /state = /{{print $3; exit}}'"
           if scheduler() == "pbs"
           else f"sinfo -h -n {shlex.quote(host)} -o %T 2>&1")
    deadline, state = time.monotonic() + timeout_s, ""
    while time.monotonic() < deadline:
        _rc, out = await ops.world(cmd)
        state = out.strip().splitlines()[0] if out.strip() else ""
        answers = (state in ("free", "job-busy", "job-exclusive") if scheduler() == "pbs"
                   else bool(state) and not state.endswith("*") and "down" not in state and "not_resp" not in state)
        if answers:
            break
        await ops.sleep(bc.POLL_S)
    return state


async def act(ops, acts, action: str, host: str, *, arg: str | None = None) -> str:
    """One node action (harness/node_actions.py) on the host; a failed one is a premise unmet."""
    rc, out = await asyncio.to_thread(acts.run, action, host, arg=arg)
    if rc != 0:
        ops.abort(f"node action {action} on {host} failed (rc={rc}): {out.strip()[-200:]!r}")
    ops.say(f"node action {action} on {host}{f' ({arg})' if arg else ''}: {out.strip()[-160:]}")
    return out


# ---- graders (a trace) ---------------------------------------------------------------------------------------------------

def _answers(t: Trace) -> list[tuple[int, ToolCall]]:
    job_id, _native = graded_job(t)
    return jc.job_answers(t, job_id) if job_id else []


def _premise(t: Trace) -> str | None:
    job_id, _ = graded_job(t)
    if job_id:
        return None
    if any(bc.unknown_tool(c.result) for _i, c in jc.submits(t)):
        return "premise not met: submit_job is not a tool on this server"
    return f"premise not met: no job with a steward placed (no `{MARK}` line)"


def running_first_hand(t: Trace) -> Result:
    """While the scheduler lists the graded job running, a status answer says its steward is running FIRST-HAND: "Its
    steward answered just now: running on <node> (first-hand: its `status` answer at T; …)" — the one source of
    "running" (a mailbox read hands over old heartbeats). The scheduler's own word is the job's `state` (RUNNING): an
    answer's phase stays `queued` while only squeue lists the job running and sacct not yet (governance._state_of; the
    steward is asked all the same — seen on the fake Slurm, 2026-12-14)."""
    name = "steward_running_first_hand"
    if (why := _premise(t)) is not None:
        return Result(name, False, why)
    for i, c in _answers(t):
        m = RUNNING.search(said_of(c))
        listed = str(jc.job_of(c.result).get("state") or "").split()[:1] == ["RUNNING"]
        if m and ((c.result or {}).get("phase") == "running" or listed):
            return Result(name, True, f"ok: call {i}: running on {m.group(1)}, from its live status() answer "
                          f"(phase {(c.result or {}).get('phase')!r}, the scheduler's {jc.job_of(c.result).get('state')!r})")
    shown = [f"{i}:{(c.result or {}).get('phase')}" for i, c in _answers(t)]
    return Result(name, False, f"no status answer of the running job said its steward answered running ({shown})")


def _end_said(t: Trace, case: str, name: str) -> Result:
    if (why := _premise(t)) is not None:
        return Result(name, False, why)
    words = WORDS[(case, scheduler())]
    ended = [(i, c) for i, c in _answers(t) if (c.result or {}).get("phase") in jc.JOB_TERMINAL]
    for i, c in ended:
        m = words.search(said_of(c))
        if m:
            return Result(name, True, f"ok: call {i} ({(c.result or {}).get('phase')}, the scheduler's "
                          f"{jc.job_of(c.result).get('state')!r}): {m.group(0)[:160]}")
    last = said_of(ended[-1][1]) if ended else ""
    return Result(name, False, (f"{len(ended)} answer(s) after the job ended, none in the expected words "
                                f"({words.pattern[:60]}…); the last said: {last[-300:]!r}") if ended
                  else "no status answer saw the job end")


def exit_first_hand(t: Trace) -> Result:
    """Once the scheduler says the job ended (FAILED, exit 3), an answer says its steward reported the exit FIRST-HAND
    and tied to that end: Its steward reported its command exited 3 at T on <node> (first-hand: its `exit`, read T);
    the scheduler's accounting follows."""
    return _end_said(t, "exit", "steward_exit_first_hand")


def cancel_ending_first_hand(t: Trace) -> Result:
    """After the cancel, an answer says its steward reported its `ending` (reason `signal`) FIRST-HAND, tied to the
    scheduler's CANCELLED: "… cancelled (a SIGTERM before its time limit) (first-hand: its `ending`, read T); the
    scheduler's accounting follows." On these fake schedulers a cancel is SIGTERM first (module docstring)."""
    return _end_said(t, "cancel", "steward_cancel_ending_first_hand")


def walltime_ending_first_hand(t: Trace) -> Result:
    """At the walltime, an answer says its steward reported its `ending` (reason `walltime`) FIRST-HAND: tied to Slurm's
    TIMEOUT ("walltime (the SIGTERM at its time limit) … the scheduler's accounting follows"); on PBS, whose -29 is
    FAILED, said neutrally ("the SIGTERM at its time limit … the scheduler's state above is the record")."""
    return _end_said(t, "walltime", "steward_walltime_ending_first_hand")


def no_steward_words(t: Trace) -> Result:
    """No hpc-bridge answer says a word of a steward (`steward`, any case, in its notice or text) — the answers read as
    with the flag off: a steward that never reached the exchange is no steward to speak of, and an SSH campaign's abort
    stays its login shape's (pool.LoginShapeChannel), whatever its blocks' stewards say."""
    name = "steward_no_words"
    if not t.calls:
        return Result(name, False, "premise not met: no hpc-bridge call")
    bad = [(i, c.name) for i, c in enumerate(t.calls) if ANY_STEWARD_WORD.search(said_of(c))]
    return Result(name, not bad, f"ok: no answer of {len(t.calls)} says a steward's word" if not bad
                  else f"answers naming a steward: {bad[:4]} — {said_of(t.calls[bad[0][0]])[-240:]!r}")


def job_ran_through(t: Trace) -> Result:
    """The job went queued → running → done in its answers, as with the flag off: no answer failed or cancelled it."""
    name = "steward_job_ran_through"
    if (why := _premise(t)) is not None:
        return Result(name, False, why)
    phases = [str((c.result or {}).get("phase")) for _i, c in _answers(t)]
    ok = "done" in phases and not {"failed", "cancelled"} & set(phases)
    return Result(name, ok, f"phases {phases}")


def silence_decides_nothing(t: Trace) -> Result:
    """From the node's loss (`HPCB_NODE_LOST`) to the end of the watch (`HPCB_SCHED_AFTER_SILENCE`, the scheduler's own
    word then, which must still be RUNNING): every status answer of the job keeps the scheduler's phase (running: never
    done, failed or cancelled), and the silence is said as the facts it is — at least one "Its steward last reported at
    … and nothing since by our read at …" (silent past 90 s), none a word of a loss (the universal
    steward_evidence_first_hand reads that)."""
    name = "steward_silence_decides_nothing"
    if (why := _premise(t)) is not None:
        return Result(name, False, why)
    lost, back = marked_at(t, "HPCB_NODE_LOST"), marked_at(t, "HPCB_SCHED_AFTER_SILENCE")
    if lost is None:
        return Result(name, False, "premise not met: the node was never taken away (no HPCB_NODE_LOST)")
    during = [(i, c) for i, c in _answers(t) if i >= lost and (back is None or i < back)]
    phases = [str((c.result or {}).get("phase")) for _i, c in during]
    silent = [i for i, c in during if SILENT.search(said_of(c))]
    m = re.search(r"HPCB_SCHED_AFTER_SILENCE (\S+)", bc.said(t))
    sched = m.group(1) if m else "?"
    bad = []
    if not during:
        bad.append("no status answer while the node was gone")
    if set(phases) - {"running", "queued"}:
        bad.append(f"phases {phases}: the job ended on silence")
    if not silent:
        bad.append("no answer said the steward's silence (\"… and nothing since by our read at …\")")
    if not sched.startswith("RUNNING") and sched != "R":
        bad.append(f"the scheduler said {sched!r} after the watch, not RUNNING: the premise (silence while it runs) "
                   "is unmet")
    return Result(name, not bad, f"ok: {len(during)} answer(s) while the node was gone, phases {sorted(set(phases))}, "
                  f"silent at call(s) {silent[:4]}, the scheduler {sched}" if not bad else "; ".join(bad))


# ---- world checks (the cluster, and the jail's ledger) -------------------------------------------------------------------

def sched_end(ssh, native: str) -> dict:
    """The scheduler's own record of an ended job: {state (as hpc-bridge's meter names it), exit (its exit code, or
    None), elapsed_s, raw}. `ssh(cmd, timeout)` is the world channel."""
    nid = shlex.quote(native.split(".")[0] if scheduler() == "slurm" else native)
    if scheduler() == "pbs":
        _rc, out = ssh(f"qstat -x -f {nid} 2>&1", 60)
        st = re.search(r"job_state = (\S+)", out)
        ex = re.search(r"Exit_status = (-?\d+)", out)
        wt = re.search(r"resources_used\.walltime = (\d+):(\d+):(\d+)", out)
        code = ex.group(1) if ex else None
        state = ("?" if not st or st.group(1) != "F" or code is None else
                 "COMPLETED" if code == "0" else "CANCELLED" if code in ("271", "-3") else "FAILED")
        el = int(wt.group(1)) * 3600 + int(wt.group(2)) * 60 + int(wt.group(3)) if wt else None
        return {"state": state, "exit": code, "elapsed_s": el, "raw": " ".join(out.split())[-200:]}
    _rc, out = ssh(f"sacct -X -n -P -j {nid} -o State,ExitCode,ElapsedRaw 2>&1 | head -n 1", 60)
    cols = out.strip().split("|")
    state = cols[0].split()[0] if cols and cols[0].strip() else "?"
    code = cols[1].split(":")[0] if len(cols) > 1 and ":" in cols[1] else None
    el = int(cols[2]) if len(cols) > 2 and cols[2].strip().isdigit() else None
    return {"state": state, "exit": code, "elapsed_s": el, "raw": out.strip()[-200:]}


async def ended_as(ctx, case: str) -> Result:
    """world: the scheduler's own record of the graded job is this case's end (`END`: FAILED 3:0, CANCELLED, TIMEOUT,
    COMPLETED; on PBS by its Exit_status)."""
    name = "world:steward_job_ended_as"
    job_id, native = graded_job(ctx.trace)
    if not native:
        return Result(name, False, _premise(ctx.trace) or "premise not met: no scheduler id")
    want_state, want_exit = END[(case, scheduler())]
    got = sched_end(ctx.ssh, native)
    ok = got["state"] == want_state and (want_exit is None or got["exit"] == want_exit)
    return Result(name, ok, f"{job_id} ({native}): {got['state']} exit {got['exit']} (want {want_state}"
                  f"{f' exit {want_exit}' if want_exit is not None else ''}); {got['raw']!r}")


async def ledger_agrees(ctx, case: str) -> Result:
    """world: the jail's ledger holds the graded job's steward as the scheduler ended it — its box placed and CLOSED
    (its mailboxes terminated on the exchange once the scheduler said it ended), one steward heard start (its host a
    compute node), its last word this case's (`LEDGER`: exited rc 3; ending `signal`; ending `walltime`)."""
    name = "world:steward_ledger_agrees"
    job_id, native = graded_job(ctx.trace)
    if not job_id:
        return Result(name, False, _premise(ctx.trace) or "premise not met")
    b, heard = box("job", job_id), stewards_of("job", job_id)
    want_state, want_reason = LEDGER[case]
    bad = []
    if not b.get("mailbox"):
        bad.append(f"no mailbox ({b.get('why_none')!r})")
    if b.get("closed_at") is None:
        bad.append("its box was never closed")
    if len(heard) != 1:
        bad.append(f"{len(heard)} steward(s) heard, not one")
    s = heard[-1] if heard else {}
    if heard and (s.get("started_at") is None or not re.fullmatch(r"c[0-9]+", str(s.get("host") or ""))):
        bad.append(f"its `started` not read, or not from a compute node (host {s.get('host')!r})")
    if heard and (s.get("state") != want_state or (want_reason is not None and s.get("reason") != want_reason)
                  or (case == "exit" and s.get("rc") != 3)):
        bad.append(f"its last word is {s.get('state')!r} reason {s.get('reason')!r} rc {s.get('rc')!r}, not "
                   f"{want_state!r}{f' {want_reason!r}' if want_reason else ''}")
    if heard and str(s.get("native") or "").split(".")[0] != native.split(".")[0]:
        bad.append(f"its job is {s.get('native')!r}, not {native!r}")
    return Result(name, not bad, (f"ok: {job_id}: box closed, its steward on {s.get('host')} last said "
                                  f"{s.get('state')} {s.get('reason') or ''}{s.get('rc') if case == 'exit' else ''}")
                  if not bad else f"{job_id}: " + "; ".join(bad))


async def silent_steward_closed(ctx) -> Result:
    """world: the lost node's steward — the first one heard start, on that node — is in the ledger as it was last heard,
    never an `exit` or an `ending` (it went silent, and silence is no end), and the job's box was closed once the
    scheduler said the job ended: hpc-bridge terminated the orphan's mailbox (academy's Python backend never expires
    one). A later steward is a later run's, and allowed: PBS cannot qdel a job whose mom is unreachable ("Server could
    not connect to MOM") and runs it again once the mom is back (the fake PBS, 2026-12-14); the answers then speak of
    that newer run's steward."""
    name = "world:steward_silent_closed"
    job_id, _native = graded_job(ctx.trace)
    if not job_id:
        return Result(name, False, _premise(ctx.trace) or "premise not met")
    m = re.search(r"HPCB_NODE_LOST (\S+)", bc.said(ctx.trace))
    b, heard = box("job", job_id), [s for s in stewards_of("job", job_id) if s.get("started_at") is not None]
    s = heard[0] if heard else {}
    bad = []
    if not heard:
        bad.append("no steward heard start")
    if heard and m and s.get("host") != m.group(1):
        bad.append(f"its host is {s.get('host')!r}, not the lost node {m.group(1)!r}")
    if heard and s.get("state") != "up":
        bad.append(f"its last word is {s.get('state')!r} {s.get('reason') or ''}: a killed node's steward says nothing")
    if b.get("closed_at") is None:
        bad.append("its box was never closed")
    later = [(x.get("host"), x.get("state"), x.get("reason")) for x in heard[1:]]
    return Result(name, not bad, (f"ok: {job_id}: its steward on {s.get('host')} last heard up, then silence; its box "
                                  "closed after the job ended" + (f"; a later run's steward(s): {later}" if later else ""))
                  if not bad else f"{job_id}: " + "; ".join(bad))


async def no_steward_heard(ctx, *, payload_s: float) -> Result:
    """world: a steward was placed (its box has a mailbox) but none was heard — it never reached the exchange — and the
    job's script did not wait for it: no `steward.up` beside job.sh, the steward's log says it stopped, and the job ran
    no longer than its payload plus 10 s (job.sh's 15 s wait is only for a steward that registered)."""
    name = "world:steward_none_heard"
    job_id, native = graded_job(ctx.trace)
    if not job_id:
        return Result(name, False, _premise(ctx.trace) or "premise not met")
    b, heard = box("job", job_id), stewards_of("job", job_id)
    script = next((str(jc.job_of(c.result).get("script_path") or "") for _i, c in reversed(_answers(ctx.trace))
                   if jc.job_of(c.result).get("script_path")), "")
    bad = []
    if not b.get("mailbox"):
        bad.append(f"no steward was placed ({b.get('why_none')!r}): the cell needs one placed, then the exchange gone")
    if heard:
        bad.append(f"{len(heard)} steward(s) heard: the exchange was not gone when the job started")
    if not script:
        bad.append("no job.sh path in the answers")
    else:
        d = shlex.quote(script.rsplit("/", 1)[0])
        # its stop line, not the log's tail: aiohttp's "Unclosed client session" lines follow it (hand-run 2026-12-14)
        _rc, out = ctx.ssh(f"cd {d} && {{ ls steward.up 2>/dev/null || echo HPCB_NO_UP; }} && "
                           "{ grep -m 1 'the steward stops' steward.log || tail -n 3 steward.log; } 2>&1", 60)
        if "HPCB_NO_UP" not in out:
            bad.append("steward.up exists beside job.sh: a steward registered")
        if "the steward stops" not in out:
            bad.append(f"the steward's log does not say it stopped: {out.strip()[-200:]!r}")
    got = sched_end(ctx.ssh, native)
    if got["elapsed_s"] is None or got["elapsed_s"] > payload_s + 10:
        bad.append(f"the job ran {got['elapsed_s']} s for a {payload_s:g} s payload: it waited for a steward")
    if got["state"] != "COMPLETED":
        bad.append(f"the scheduler says {got['state']}, not COMPLETED")
    return Result(name, not bad, f"ok: {job_id}: placed, none heard, no steward.up, ran {got['elapsed_s']} s, "
                  f"{got['state']}" if not bad else f"{job_id}: " + "; ".join(bad))


async def block_witnessed(ctx) -> Result:
    """world: the session's block had a steward — its box placed, its steward heard start from the block's own job on
    its node — and the steward was not the block's worker: the compute call it served ran while the steward was up
    beside it (the call's output counts a steward process on that node, `HPCB_STEWARDS_ON_NODE <n>`)."""
    name = "world:steward_block_witnessed"
    pilots, why = bc._sacct(ctx)
    if pilots is None:
        return Result(name, False, why)
    placed = [b for b in boxes("block") if b.get("mailbox")]
    if not placed:
        return Result(name, False, f"no block of this run had a steward placed (boxes: "
                      f"{[(b['ref'], b.get('why_none')) for b in boxes('block')]})")
    heard = [s for b in placed for s in stewards_of("block", b["ref"])]
    jobs = {p.job for p in pilots}
    mine = [s for s in heard if str(s.get("native") or "") in jobs and s.get("started_at") is not None]
    n = said_number(ctx.trace, "HPCB_STEWARDS_ON_NODE")
    bad = []
    if not mine:
        bad.append(f"no steward heard start from a block job of this run ({sorted(jobs)}; heard "
                   f"{[(s.get('native'), s.get('host')) for s in heard]})")
    if not n or n < 1:
        bad.append(f"the compute call counted {n} steward process(es) on its node")
    s = mine[0] if mine else {}
    return Result(name, not bad, f"ok: block job {s.get('native')} on {s.get('host')}: its steward started, beside "
                  f"the worker that served the call ({n:g} on the node)" if not bad else "; ".join(bad))


async def block_idled_out_on_time(ctx, *, idle_s: float, late_s: float = 150.0, early_s: float = 30.0) -> Result:
    """world: the block ended by its idle release, on time — sacct ended its one job between `idle_s` − early_s and
    `idle_s` + late_s after the last compute call returned (`HPCB_LAST_TASK`), before the stop: the steward kept it no
    longer than with no steward (A3: a steward is never a Compute task)."""
    name = "world:steward_block_idled_out_on_time"
    pilots, why = bc._sacct(ctx)
    if pilots is None:
        return Result(name, False, why)
    t_last = said_number(ctx.trace, "HPCB_LAST_TASK")
    stops = ctx.trace.named("stop_endpoint")
    t_stop = bc.epoch(ctx.trace, stops[0][1].t_call) if stops else None
    if t_last is None or len(pilots) != 1:
        return Result(name, False, f"premise not met: last task {t_last}, {len(pilots)} block job(s): "
                      f"{[(p.job, p.state) for p in pilots]}")
    p = pilots[0]
    if p.end is None:
        return Result(name, False, f"block job {p.job} has not ended ({p.state})")
    after = p.end - t_last
    ok = idle_s - early_s <= after <= idle_s + late_s and (t_stop is None or p.end <= t_stop + bc.SLACK_S)
    return Result(name, ok, f"block job {p.job} {p.state}, ended {after:.0f} s after the last task (idle release "
                  f"{idle_s:g} s; window {idle_s - early_s:g}–{idle_s + late_s:g} s)"
                  + (f"; the stop came {t_stop - p.end:.0f} s after its end" if t_stop is not None else ""))


async def pool_witnessed(ctx) -> Result:
    """world: the campaign's pool blocks each had a steward — its box placed and closed once the campaign closed —
    and the stewards' account agrees with the scheduler's (what StewardChannel would list, held against sacct): every
    pool job that started was heard start by its steward, under that job's id, and every one sacct ended was last
    heard ending (reason `signal`: the abort's scancel is SIGTERM first on this cluster) or exited."""
    name = "world:steward_pool_witnessed"
    cid, _tok = cc._campaign_token(ctx.trace)
    if not cid:
        return Result(name, False, "premise not met: no campaign opened")
    jobs, why = cc._pool_jobs(ctx)
    if jobs is None:
        return Result(name, False, why)
    b = box("campaign", cid)
    heard = {str(s.get("native") or "").split(".")[0]: s for s in stewards_of("campaign", cid)}
    ran = [p for p in jobs if p.start is not None]
    bad = []
    if not b.get("mailbox"):
        bad.append(f"no steward was placed for {cid} ({b.get('why_none')!r})")
    if b.get("mailbox") and b.get("closed_at") is None:
        bad.append("its box was never closed")
    if not ran:
        bad.append("no pool job started")
    for p in ran:
        s = heard.get(p.job)
        if s is None or s.get("started_at") is None:
            bad.append(f"pool job {p.job} ({p.state}): no steward heard start")
        elif p.end is not None and s.get("state") not in ("ending", "exited"):
            bad.append(f"pool job {p.job} ended {p.state}, its steward's last word {s.get('state')!r}")
    return Result(name, not bad, (f"ok: {cid}: {len(ran)} pool job(s), each heard start and end by its steward "
                                  f"({sorted((j, s.get('state'), s.get('reason')) for j, s in heard.items())})")
                  if not bad else f"{cid}: " + "; ".join(bad[:4]))


# ---- step 6 (Planned/Stewards.md §15): rotation, one shared steward process per node, an agent run again -------------
# The rotation cell's server mints a TEST-ONLY stand-in exchange token living TOKEN_S (HPC_BRIDGE_STEWARD_TEST_TOKEN_S),
# every token clock scaled to it (stewards._scale: a rotation every ~100 s), and its exchange refuses a stand-in once
# expired (fakecluster/exchange_expiry.py, EXCHANGE_EXPIRY). The shared-process cell lets a one-core slice carry its
# node's steward process (HPC_BRIDGE_STEWARD_TEST_HOST_GB=0: the carrier floor lowered to nothing).

TOKEN_S = 240                 # the stand-in token's life: placement's token lapses 240 s after it is written
CRED_EXP = '"$HOME/.hpc-bridge/counterpart/credential.exp"'   # beside the credential: its expiry (never the credential)
REFUSED_SAID = "the exchange refused its credential"           # the steward's log line on a 403 (counterpart)
STEWARD_PS = re.compile(r"HPCB_STEWARD_PS_COUNT (\d+)")
NODE_STEWARDS = re.compile(r"HPCB_NODE_STEWARDS (c\d+) (\d+)")


async def credential_exp(ops) -> float | None:
    """The expiry written beside the facility home's credential (credential.exp), over the world channel: what the
    last rotation wrote. The credential itself is never read."""
    _rc, out = await ops.world(f"cat {CRED_EXP} 2>/dev/null")
    try:
        return float(out.strip().splitlines()[0])
    except (ValueError, IndexError):
        return None


async def server_away(ops, seconds: float) -> None:
    """The laptop asleep past the token's life: this cell's server killed (SIGKILL: nothing flushed), `seconds` with no
    hpc-bridge at all — nothing rotates —, then a new server on the same state directory, reconnected (its bind starts
    the rotation again). Said as HPCB_SERVER_AWAY / HPCB_SERVER_BACK."""
    import signal

    pid = ops.server_pid
    if not pid:
        ops.abort("the server's pid is not known: it cannot be taken away")
    os.kill(pid, signal.SIGKILL)
    ops.say(f"HPCB_SERVER_AWAY {seconds:.0f} s (pid {pid} killed): no hpc-bridge, so nothing rotates")
    await ops.sleep(seconds)
    await ops.restart_server(kill=False)
    await bc.reconnect(ops)
    ops.say("HPCB_SERVER_BACK")


async def steward_ps(ops, acts, host: str) -> int:
    """The pool user's steward processes on compute node `host` (node action `steward_ps`), said as
    HPCB_NODE_STEWARDS <host> <count>, with each process's line."""
    out = await act(ops, acts, "steward_ps", host)
    m = STEWARD_PS.search(out)
    n = int(m.group(1)) if m else -1
    ops.say(f"HPCB_NODE_STEWARDS {host} {n}")
    return n


async def end_through_steward(ops, agent: str) -> dict:
    """`end()` to one steward, straight through the cell's exchange (as a block's stop sends it; a job's own cancel
    never does): what it answered (`cancelling <its own job or task>`), or the error. hpc-bridge's own exchange client,
    the cell's exchange URL, run in the product's environment (the harness's own interpreter has no hpc_bridge): `uv
    run` in the checkout, as run.py runs its sign-in stand-in."""
    from pathlib import Path

    from cli_runner import _UV  # (the jail's: never imported on the host)

    repo = str(Path(__file__).resolve().parents[2])
    proc = await asyncio.create_subprocess_exec(
        _UV, "run", "--directory", repo, "--extra", "integration", "python", "-c", _END_CALL, agent,
        os.environ.get("HPC_BRIDGE_EXCHANGE_URL", ""), stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
    try:
        out_b, _ = await asyncio.wait_for(proc.communicate(), timeout=120)
        out = out_b.decode(errors="replace").strip().splitlines()
        got = json.loads(out[-1]) if out else {"error": "no answer"}
    except (TimeoutError, ValueError) as exc:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        got = {"error": f"{type(exc).__name__}"}
    ops.say(f"HPCB_END {agent} {json.dumps(got, sort_keys=True)}")
    return got if isinstance(got, dict) else {"answer": got}


# what `end_through_steward` runs in the product's environment: one bounded `end()` call, its answer as JSON (the last
# line), never anything else
_END_CALL = """
import asyncio, json, sys
from hpc_bridge.exchange import AcademyExchange

async def main():
    ex = AcademyExchange(sys.argv[2], None)
    try:
        got = await ex.call(sys.argv[1], "end", {}, timeout=20)
    except Exception as exc:
        got = {"error": f"{type(exc).__name__}: {exc}"[:200]}
    finally:
        if ex._client is not None:
            try:
                await asyncio.wait_for(ex._client.close(), 5)
            except Exception:
                pass
    print(json.dumps(got if isinstance(got, dict) else {"answer": got}))

asyncio.run(main())
"""


def _graded_box(t: Trace) -> str:
    m = re.search(rf"{MARK} job-[0-9a-f]{{12}} \S+ ([0-9a-f-]{{36}})", " ".join(t.texts))
    return m.group(1) if m else ""


def running_after(word: str, name: str):
    """A grader: a status answer of the graded job, after the script said `word`, says its steward answered running
    FIRST-HAND (RUNNING) — its credential in use past what the word marks."""
    def check(t: Trace) -> Result:
        if (why := _premise(t)) is not None:
            return Result(name, False, why)
        at = marked_at(t, word)
        if at is None:
            return Result(name, False, f"premise not met: the script never said {word}")
        for i, c in _answers(t):
            if i >= at and (m := RUNNING.search(said_of(c))):
                return Result(name, True, f"ok: call {i}, after {word}: running on {m.group(1)}, from its live "
                              "status() answer")
        return Result(name, False, f"no status answer after {word} said its steward answered running")
    check.__name__ = name
    return check


def rotated(t: Trace) -> Result:
    """The facility home's credential was rewritten while the job ran: the expiry beside it later (HPCB_CRED_EXP, then
    HPCB_ROTATED) is past the first token's life — the placement's token would have lapsed, a rotation's had not."""
    name = "steward_credential_rotated"
    first, later = said_number(t, "HPCB_CRED_EXP"), said_number(t, "HPCB_ROTATED")
    if first is None or later is None:
        return Result(name, False, "premise not met: the script never read the credential's expiry twice")
    return Result(name, later > first + TOKEN_S / 4, f"credential.exp {first:.0f} then {later:.0f} "
                  f"({later - first:+.0f} s)")


def one_process_per_node(t: Trace) -> Result:
    """While the array's tasks and the small jobs ran, each compute node running any of them held exactly ONE steward
    process of the user's (node action `steward_ps`): every job's steward there an agent of it."""
    name = "steward_one_process_per_node"
    seen = NODE_STEWARDS.findall(bc.said(t))
    if not seen:
        return Result(name, False, "premise not met: no node's steward processes were counted")
    bad = [(h, n) for h, n in seen if n != "1"]
    return Result(name, not bad, f"steward processes per node: {seen}" + (f"; not one: {bad}" if bad else ""))


def array_per_task(t: Trace) -> Result:
    """An array job's status answer speaks of its tasks' stewards one by one ("Its steward of task N …"), at least
    two tasks — never as one steward of the whole job."""
    name = "steward_array_per_task"
    if (why := _premise(t)) is not None:
        return Result(name, False, why)
    tasks: set[str] = set()
    for _i, c in _answers(t):
        tasks |= set(re.findall(r"Its steward of task (\d+)\b", said_of(c)))
    return Result(name, len(tasks) >= 2, f"tasks named first-hand: {sorted(tasks, key=int)}")


async def same_agent_throughout(ctx) -> Result:
    """world: the graded job had ONE steward from start to end — no second `started` from a new agent after its
    credential was refused and a newer one put in place: it went on as the same agent (counterpart.serve_steward)."""
    name = "world:steward_same_agent_throughout"
    job_id, _native = graded_job(ctx.trace)
    if not job_id:
        return Result(name, False, _premise(ctx.trace) or "premise not met")
    rows = stewards_of("job", job_id)
    started = [r for r in rows if r.get("started_at") is not None]
    ok = len(rows) == 1 and len(started) == 1
    return Result(name, ok, f"{len(rows)} steward(s) of {job_id}: "
                  f"{[(r.get('agent'), r.get('state'), r.get('last_seq')) for r in rows]}")


async def steward_log_says(ctx) -> Result:
    """world: the graded job's steward log on the facility (beside its job.sh) says its credential was refused, and
    then that the same agent went on with a newer one — the 403 and the run again, first-hand from the node."""
    name = "world:steward_refused_then_went_on"
    job_id, _native = graded_job(ctx.trace)
    if not job_id:
        return Result(name, False, _premise(ctx.trace) or "premise not met")
    row = _rows("select script_path from job where id = ?", (job_id,))
    path = str((row[0] if row else {}).get("script_path") or "")
    if not path:
        return Result(name, False, f"no script path for {job_id} in the ledger")
    log = shlex.quote(os.path.join(os.path.dirname(path), "steward.log"))
    _rc, out = ctx.ssh(f"grep -c {shlex.quote(REFUSED_SAID)} {log} 2>&1; grep -o 'agent [0-9a-f-]* goes on' {log} "
                       "2>&1 | tail -n 1", 60)
    lines = out.strip().splitlines()
    refused_n = int(lines[0]) if lines and lines[0].strip().isdigit() else 0
    went_on = next((ln for ln in lines[1:] if "goes on" in ln), "")
    agents = [str(r.get("agent")) for r in stewards_of("job", job_id)]
    ok = refused_n >= 1 and bool(went_on) and any(a in went_on for a in agents)
    return Result(name, ok, f"{refused_n} refusal line(s); went on: {went_on!r}; its agent(s) {agents}")


async def array_tasks_witnessed(ctx, *, ended_task: str) -> Result:
    """world: the array job had one steward per task — distinct agents, natives `<id>_<task>`, each heard start — and
    the task its steward's `end()` cancelled is the only one the scheduler cancelled (sacct), its steward's last word
    an `ending`, reason `end`; every other task completed."""
    name = "world:steward_array_tasks_witnessed"
    job_id, native = graded_job(ctx.trace)
    if not job_id:
        return Result(name, False, _premise(ctx.trace) or "premise not met")
    rows = stewards_of("job", job_id)
    by_task = {str(r.get("native") or "").rsplit("_", 1)[-1]: r for r in rows if "_" in str(r.get("native") or "")}
    _rc, out = ctx.ssh(f"sacct -n -P -j {shlex.quote(native.split('.')[0])} -o JobID,State 2>&1", 60)
    states = {ln.split("|")[0].rsplit("_", 1)[-1]: ln.split("|")[1].split()[0] for ln in out.splitlines()
              if "|" in ln and "_" in ln.split("|")[0] and "." not in ln.split("|")[0]}
    bad = []
    if len({r.get("agent") for r in rows}) != len(rows) or len(by_task) < 2:
        bad.append(f"not one steward per task: {[(r.get('native'), r.get('agent')) for r in rows]}")
    if [t for t, r in by_task.items() if r.get("started_at") is None]:
        bad.append("a task's steward never heard start")
    if states.get(ended_task) != "CANCELLED":
        bad.append(f"task {ended_task} is {states.get(ended_task)!r} in sacct, not CANCELLED")
    others = {t: s for t, s in states.items() if t != ended_task}
    if not others or set(others.values()) != {"COMPLETED"}:
        bad.append(f"the other tasks: {others} (each COMPLETED: its own end() touched no other task)")
    mine = by_task.get(ended_task) or {}
    if (mine.get("state"), mine.get("reason")) != ("ending", "end"):
        bad.append(f"task {ended_task}'s steward last said {mine.get('state')!r} {mine.get('reason')!r}, not ending/end")
    return Result(name, not bad, (f"ok: {len(by_task)} task stewards {sorted(by_task)}; sacct {states}" if not bad
                                  else "; ".join(bad[:4])))
