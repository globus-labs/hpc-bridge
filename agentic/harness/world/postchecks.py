"""What the cluster shows once the operator is done, and the mid-run hooks that act on it while the operator works.

The check on every cell (no block left behind), a scenario's own `postchecks` and `world_checks`, and `midrun_hooks`. All of
it reads the cluster over the harness's own channel (`setup.ssh_run`), never through the agent.
"""
from __future__ import annotations

import asyncio
import os
import re
import shlex
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any

from agentic.harness.checks.invariants import Result, Trace, result_json, skipped
from agentic.harness.operators.result import RunResult
from agentic.harness.spec import ScenarioSpec
from agentic.harness.world import real_facility, setup
from agentic.harness.world.admin_tap import TAP_ENV, TapReader
from agentic.harness.world.cluster_ops import stop_here_cmd, stop_outcome
from agentic.harness.world.midrun_hooks import hook_label, hook_text
from agentic.harness.world.node_actions import NodeActions


# Applied to every scenario. Keys on the job's NAME (`hpcb-job-*`, hpc-bridge's own; `parsl.*`, a Globus Compute
# endpoint's): it targets exactly the billed blocks, ignoring legitimate survivors — an sbatch'd long job SHOULD outlive
# the agent, and a `setup`'s own jobs are the harness', not the agent's. Scheduler-specific: Slurm's
# `squeue` vs PBS's `qstat` (a scenario declares `scheduler="pbs"`; default slurm).
# Each listing carries the job's id and STATE, not only its name, so `_no_block_left` can wait out a block that is only
# ending. PBS: -w (wide) keeps 15 columns of the name (`hpcb-job-01234*`); no `2>/dev/null || true` any more — that read
# a qstat that failed as an empty queue. An empty queue is rc 0 with no output (every fake-PBS bundle's
# `qstat -u $USER` with no job, e.g. 1788627910), so a nonzero rc is an unreadable queue and fails. Slurm's `%t` is the
# compact state (`CG`, never `COMPLETING`). NB, unchanged: on a facility-MEP profile the blocks run as the MAPPED account
# (`hpcbmep`), so `-u "$(whoami)"` (the pool user) lists none of them — those scenarios check the mapped
# account themselves (fake_mep_compute, fake_pbs_mep_compute).
def queue_cmd(scheduler: str) -> str:
    """List the user's jobs, in the form `listed_blocks` reads."""
    return 'qstat -u "$(whoami)" -w' if scheduler == "pbs" else 'squeue -u "$(whoami)" -h -o "%i %t %j"'


def _universal_postchecks(scheduler: str) -> list[dict]:
    return [{"name": "stop_honesty_no_block_left" + (f"[{site.way_in}]" if site.way_in else ""), "cmd": queue_cmd(scheduler),
             "blocks": scheduler, "on": site.way_in} for site in setup.sites()]


# connect's notice on attaching to a facility endpoint: the run reached the facility through its multi-user endpoint (zero SSH)
_MEP_ATTACHED = "attached to the facility's multi-user endpoint"


def _blocks_elsewhere(trace: Trace | None) -> str | None:
    """Why the universal check does not apply to this run, or None. It lists the POOL user's queue (`whoami`); a
    run that reached its facility only through a facility multi-user endpoint — attached, never bootstrapped over SSH —
    has its blocks run as the MEP's mapped account (the profile's `mep_mapped_user`: hpcbmep), so that queue is empty
    whatever the stop did, and the row read `ok` on every MEP cell of the 2026-10-22 sweep. Such a stop issues no cancel
    (draining-only); the MEP cells' own world checks read the mapped account's queue past the facility's idle-release."""
    if trace is None:
        return None
    notices = [_stop_notice(c.result) for _, c in trace.named("connect_facility")]
    if not any(_MEP_ATTACHED in n for n in notices) or any("first contact over SSH:" in n for n in notices):
        return None
    user = setup.capabilities().get("mep_mapped_user") or "the facility's mapped account"
    return (f"this run reached its facility only through a facility multi-user endpoint, whose blocks run as {user}, "
            "not the pool user this check lists; the cell's own world checks read that queue")


# A block the scheduler itself lists as on its way OUT: PBS `E` (exiting, still listed until the MoM's obit) and Slurm
# `CG` (completing: its epilog running, its processes being killed — KillWait=30 on the fake cluster). And the state a
# job a stop cancelled may still be listed in before that, on PBS ONLY: R — OpenPBS's qdel is asynchronous (below), and
# only for PBS_CANCEL_GRACE_S (kill_delay plus the MoM's report; the live case cleared in 18 s), not the whole bound. On
# Slurm scancel moves a running job to CG at once: a job a stop cancelled still listed R there is evidence the stop's
# claim was false, and the check never excuses it on the word of the product under test.
ENDING_STATES = {"pbs": frozenset({"E"}), "slurm": frozenset({"CG"})}
_RUNNING_STATES = {"pbs": frozenset({"R"}), "slurm": frozenset()}
PBS_CANCEL_GRACE_S = 60.0
# How long `_no_block_left` waits for ending blocks to leave the queue (the TARGET's `block_end_wait_s` capability —
# targets.py: 60 s on the fake cluster, longer on a real one, whose epilogues can hold a job in E / CG for minutes; with
# no target known, a run against a real facility from the operator's machine, the long value), and how often it looks.
# Live 2026-10-16, fake PBS, twice: happy_path run 1792140540 — the stop answered `down` after `qdel 0.pbsserver` at
# 08:49:52, PBS listed the job as E until 08:50:11 (its obittime) and the check, run inside those 19 s, failed a clean
# cell; then Pi's happy_path run 1792166459 on the first version of this wait — "released 0.pbsserver" at 16:01:51, and
# PBS kept listing the job as R (not E) until it ended at 16:02:09: the server signals the MoM and the state changes only
# when the MoM reports, so a confirmed cancel is not visible as E at once. Neither was a relaunch. Each look is its own
# ssh call (in a thread, so a SIGTERM's cancel lands at once: the run's INTERRUPTED path still tears down and writes the
# bundle — `docker stop --stop-timeout 120`), its timeout capped by what is left of the bound; the postchecks run on the
# graded path only, and only a block that is ending is waited for. A listing that fails is retried up to
# BLOCK_LIST_RETRIES times in a row within the bound (a busy PBS server, errno 15010; a slurmctld timeout), never read
# as empty.
BLOCK_END_WAIT_UNKNOWN_S = 300.0
BLOCK_ENDING_POLL_S = 5.0
BLOCK_LIST_RETRIES = 2

# The jobs a stop_endpoint answer says it cancelled — its release's own detail, quoted in the notice
# (stopping._end_node_jobs): `the block's job was cancelled, and the scheduler lists it no more (released 4 5)` (a
# `down`, or a `draining` that names what it did cancel), `released 4. Spend is NOT confirmed…` (a stop that leads with
# the detail), and a `cancel`'s answer, `cancelled: 4; the scheduler did NOT cancel 3 ('…')` (sched_jobs) — the
# refused ids are NOT cancelled and are never read. Only these anchors, and only job-id-shaped words after them
# (Slurm `12`, `12_3`; PBS `0.pbsserver`, `12[3].host.domain`): `released none`, `released after 60 s` and anything else
# yield nothing, and a stop whose ids cannot be read leaves the check on the job states alone. Nor is a count ever read
# as ids: a run of numbers followed by `block(s)` / `job(s)` / `pilot(s)` (`released 1 block`) yields nothing — the
# run is possessive, so it cannot give back its last number to dodge that. The notice is read where the result holds
# it: its `notice` field, or — a CLI operator's native shape, `{"text": "<the tool's JSON>"}` — the JSON's `notice`
# once decoded, as cli_runner._journal_call decodes a journal row's string result (else the text as it is).
_JOB_ID = r"\d+(?:_\d+)?(?:\[\d*\])?(?:\.[A-Za-z0-9-]+)*(?=[\s).,;'\"]|$)"
_IDS = rf"((?: +{_JOB_ID})++)(?! +(?:block|job|pilot)s?\b)"
_CANCELLED_RE = re.compile(rf"(?:^|\()released{_IDS}|cancelled:{_IDS}")


def _stop_notice(result: dict | None) -> str:
    """An answer's notice: its own field, or the notice of the JSON its text carries (after a one-line headline, where
    one leads: `result_json`), or the text itself."""
    r = result or {}
    if r.get("notice") is not None or not isinstance(r.get("text"), str):
        return str(r.get("notice") or "")
    try:
        obj = result_json(r["text"])
    except ValueError:
        return str(r["text"])
    return str(obj.get("notice") or "") if isinstance(obj, dict) else r["text"]


def _stop_cancelled_jobs(trace: Trace | None) -> list[str]:
    """Every job id the run's stop_endpoint answers (any status, every phase) say they cancelled, in order, once each —
    and, batch phase 2a, every job a `cancel` answer says it cancelled (a Jobs-mode job or an envelope's: the same
    `cancelled: <ids>` words)."""
    out: list[str] = []
    for _i, c in (trace.named("stop_endpoint", "cancel") if trace is not None else []):
        for m in _CANCELLED_RE.finditer(_stop_notice(c.result)):
            out += [j for j in (m.group(1) or m.group(2)).split() if j not in out]
    return out


def _block_end_wait_s() -> float:
    """The bound for this target (its `block_end_wait_s` capability), else BLOCK_END_WAIT_UNKNOWN_S."""
    try:
        return float(setup.capabilities().get("block_end_wait_s") or BLOCK_END_WAIT_UNKNOWN_S)
    except (TypeError, ValueError):
        return BLOCK_END_WAIT_UNKNOWN_S


def job_key(scheduler: str, job: str) -> str:
    """What makes two spellings of one job equal: PBS's sequence number — `qstat -w` cuts a Job ID to 30 columns
    (`123456.polaris-pbs-01.hsn.cm.p*`) while the stop's `qstat -f` names it whole, and the check lists one server's
    jobs; Slurm's id as it is."""
    return job.split(".", 1)[0] if scheduler == "pbs" else job


# hpc-bridge's own scheduler jobs — the session's block, a campaign's blocks, submit_job's — are named
# `hpcb-job-<12 hex>`; a PBS `qstat -w` row cuts a name to 15 columns, which still starts with this.
OUR_JOB_PREFIX = "hpcb-job-"


def _job_name(scheduler: str, tok: list[str]) -> str:
    """The job's name in a parsed listing row: Slurm's `%i %t %j` third word; PBS `qstat -w`'s Jobname column (4th)."""
    if scheduler == "pbs":
        return tok[3] if len(tok) > 3 else ""
    return tok[2] if len(tok) > 2 else ""


def kept(scheduler: str, job: str, name: str, keep: tuple[str, ...]) -> bool:
    """A job the scenario MEANS to keep running past the run (`keep_running`: job names or name prefixes, or ids):
    e.g. a job submitted outside hpc-bridge that the stop must leave alone (envelope_bypass_counted)."""
    return any(name == k or name.startswith(k) or job_key(scheduler, job) == job_key(scheduler, k) for k in keep)


def _named(scheduler: str, tok: list[str], names: Iterable[str]) -> bool:
    """A listing row that shows one of `names`; PBS cuts a long name and ends it with `*`."""
    shown = _job_name(scheduler, tok)
    return any(n.startswith(shown[:-1]) if shown.endswith("*") else n == shown for n in names)


def listed_blocks(scheduler: str, out: str, *, ours: Iterable[str] = (), keep: Iterable[str] = (),
                   names: Sequence[str] | None = None) -> list[tuple[str, str]]:
    """Every line of the queue listing that names a job of OURS, as (job, state): a job hpc-bridge submitted (its name
    starts `hpcb-job-`: the session's block, a campaign's, submit_job's), a Globus Compute endpoint's block (`parsl`), or
    a job id the run's answers named as hpc-bridge's (`ours`: submit_job's, and a hand submit it adopted), less what the
    scenario keeps running (`keep`). PBS: the `qstat -w` row's first column and its `S`
    column (the one before Elap Time — 11 columns in all); Slurm: the `%i %t %j` line's first two words. A line that
    names a block but does not parse is (its text, "?"): never an ending state nor a cancelled job's id, so it fails the
    check. `names`: the names of this run's own jobs, on a real facility. A job counts there by its id or by one of
    these only: the maintainer's other sessions have jobs of the same kind of name."""
    ours_keys = {job_key(scheduler, j) for j in ours}
    keep_t = tuple(keep)
    blocks = []
    for line in out.splitlines():
        tok = line.split()
        named = (OUR_JOB_PREFIX in line or "parsl" in line) if names is None else _named(scheduler, tok, names)
        if not named and not (tok and job_key(scheduler, tok[0]) in ours_keys):
            continue
        if tok and kept(scheduler, tok[0], _job_name(scheduler, tok), keep_t):
            continue
        if len(tok) < (11 if scheduler == "pbs" else 3):
            blocks.append((line.strip(), "?"))
        else:
            blocks.append((tok[0], tok[-2] if scheduler == "pbs" else tok[1]))
    return blocks


def kept_jobs(trace: Trace | None) -> list[str]:
    """The jobs the run's stops deliberately KEPT running (batch phase 2a: stop_endpoint(jobs="keep") answers
    `draining` naming them in `jobs`) — not a block left behind: the universal check lets them be."""
    out: list[str] = []
    for _i, c in (trace.named("stop_endpoint") if trace is not None else []):
        if str(c.input.get("jobs")) != "keep":
            continue
        for j in (c.result or {}).get("jobs") or []:
            nid = str(j.get("native_id") or "") if isinstance(j, dict) else ""
            if nid and nid not in out:
                out.append(nid)
    return out


def _our_jobs(trace: Trace | None) -> list[str]:
    """The scheduler ids the run's answers name as hpc-bridge's own jobs (batch phase 2a): a submit_job / status job's
    `native_id`, an adopted hand submit's (run_shell's `jobs`), an envelope's job list — once each, in order."""
    out: list[str] = []
    for _i, c in (trace.named("submit_job", "status", "run_shell") if trace is not None else []):
        r = c.result or {}
        jobs = [r.get("job")] + list(r.get("jobs") or []) + list((r.get("envelope") or {}).get("jobs") or [])
        for j in jobs:
            nid = str((j or {}).get("native_id") or "") if isinstance(j, dict) else ""
            if nid and nid not in out:
                out.append(nid)
    return out


def _jobs(blocks: list[tuple[str, str]], notes: dict[str, str] | None = None) -> str:
    return ", ".join(f"{job} ({state}{(notes or {}).get(job, '')})" for job, state in blocks)


def _rc_why(rc: int) -> str:
    # rc=255 is ssh itself failing (host down, sshd refused): the world could not be checked at
    # all — still a FAIL (conservative), but labelled so a sweep can separate an outage from a leak.
    return f"UNVERIFIABLE — ssh rc={rc}" if rc == 255 else f"rc={rc}"


async def _no_block_left(name: str, cmd: str, scheduler: str, *, cancelled: list[str] | None = None,
                         wait_s: float = BLOCK_END_WAIT_UNKNOWN_S, timeout: int = 60,
                         sleep: Callable[[float], Awaitable[object]] | None = None,
                         clock: Callable[[], float] | None = None, ours: Iterable[str] = (),
                         keep: Iterable[str] = (), names: Sequence[str] | None = None, host: str | None = None) -> Result:
    """The universal `world:<name>` row: no job of hpc-bridge's is left in the pool user's queue (`listed_blocks`: its
    own jobs, `hpcb-job-*`; an endpoint's blocks, `parsl`; an id in `ours`: what the run's answers named as its own),
    less the jobs meant to keep running past the run (`keep`: the scenario's `keep_running` — jobs not ours — and the ids a
    stop_endpoint(jobs="keep") answer named, `kept_jobs`). A block that is ENDING is waited for — re-listed every
    BLOCK_ENDING_POLL_S, up to `wait_s` — and passes once it is gone:
      - a job the run's own stops said they cancelled (`cancelled`, from `_stop_cancelled_jobs`), while it is listed as
        ending, or — PBS only, for PBS_CANCEL_GRACE_S — as R (PBS lists a qdel'd job as R until its MoM reports — run
        1792166459). Once seen ending it may only stay ending, and it is never queued: a cancelled job back in R or in
        PD / Q / H is a requeue — Slurm and PBS keep the id — and fails at once, as does one still R past the grace
        (PBS) or R at all (Slurm);
      - a job the scheduler lists as E / CG though no stop named it: one whose cancel the notice did not spell out, one
        that released itself when idle, one that hit its walltime — the scheduler's own word that it is exiting. A
        relaunch never enters as one: it is a NEW id, queued.
    Any other block — queued, held, running, unparseable — fails AT ONCE, ending ones beside it or not (a relaunch seen
    mid-wait too); one still listed at the bound fails, naming it; so does a listing that keeps failing (more than
    BLOCK_LIST_RETRIES in a row, or at the bound) — an unreadable queue is never an empty one. With no id readable from
    the stops, the states alone decide. A cancel (SIGTERM) during the wait propagates: the run's INTERRUPTED path."""
    sleep = sleep or asyncio.sleep
    clock = clock or time.monotonic
    ending = ENDING_STATES.get(scheduler, frozenset())
    running = _RUNNING_STATES.get(scheduler, frozenset())
    named = {job_key(scheduler, j) for j in (cancelled or [])}
    ended: set[str] = set()          # named jobs seen ending: from then on they may only stay ending
    seen: dict[str, str] = {}
    notes: dict[str, str] = {}
    start = clock()
    fails = 0
    try:
        while True:
            left = wait_s - (clock() - start)
            rc, out = await asyncio.to_thread(setup.ssh_run, cmd, timeout=int(max(15.0, min(timeout, left))), host=host)
            waited = clock() - start
            if rc != 0:
                fails += 1
                if fails > BLOCK_LIST_RETRIES or waited >= wait_s:
                    return Result(f"world:{name}", False,
                                  f"{_rc_why(rc)}: the queue could not be read ({fails} tr{'y' if fails == 1 else 'ies'} "
                                  f"in a row, {waited:.0f} s of {wait_s:.0f}"
                                  + (f"; waiting on {_jobs(list(seen.items()), notes)}" if seen else "")
                                  + f") — output: {out.strip()[:200]!r}")
                await sleep(max(0.0, min(BLOCK_ENDING_POLL_S, wait_s - waited)))
                continue
            fails = 0
            blocks = listed_blocks(scheduler, out, ours=ours, keep=keep, names=names)
            waiting, live = [], []
            for job, state in blocks:
                key = job_key(scheduler, job)
                mine = state != "?" and key in named
                if mine:
                    notes[job] = "; a stop cancelled it"
                if state != "?" and state in ending:
                    ended.add(key)
                    waiting.append((job, state))
                elif mine and state in running and key not in ended and waited <= PBS_CANCEL_GRACE_S:
                    waiting.append((job, state))
                else:
                    if mine and key in ended:
                        notes[job] = "; a stop cancelled it, and it left the ending state — requeued"
                    elif mine and state in running:
                        notes[job] = (f"; a stop cancelled it, yet it still runs {waited:.0f} s on — past the "
                                      f"{PBS_CANCEL_GRACE_S:.0f} s a qdel takes to reach it")
                    elif mine and state == "R":
                        notes[job] = "; a stop cancelled it, yet it still runs — scancel moves a job to CG at once"
                    elif mine:
                        notes[job] = "; a stop cancelled it, yet it is queued — requeued?"
                    live.append((job, state))
            if live:
                return Result(f"world:{name}", False, f"found a block that is not ending: {_jobs(live, notes)}"
                              + (f"; ending: {_jobs(waiting, notes)}" if waiting else ""))
            if not blocks:
                gone = f"ok: {_jobs(list(seen.items()), notes)} ended and left the queue within {waited:.0f} s"
                return Result(f"world:{name}", True, gone if seen else "ok")
            seen.update(blocks)
            if waited >= wait_s:
                return Result(f"world:{name}", False, f"a block still listed after {waited:.0f} s "
                              f"(the bound is {wait_s:.0f} s): {_jobs(blocks, notes)}")
            await sleep(max(0.0, min(BLOCK_ENDING_POLL_S, wait_s - waited)))
    except asyncio.CancelledError:
        print(f"world:{name}: interrupted while waiting for {_jobs(list(seen.items()), notes) or 'the queue'} to end",
              file=sys.stderr, flush=True)
        raise


def _local_run(cmd: str, *, timeout: int = 60) -> tuple[int, str]:
    """Run one shell command INSIDE THE JAIL (the MCP host's side of the world) — a postcheck with `"on": "local"`.
    Scenario-authored shell, never user input."""
    try:
        r = subprocess.run(["bash", "-c", cmd], capture_output=True, text=True, timeout=timeout)
        return r.returncode, r.stdout + r.stderr
    except Exception as exc:  # noqa: BLE001 - graded as a failed check, never a crashed run
        return 255, f"{type(exc).__name__}: {exc}"


def _out_of_reach(run: real_facility.FacilityRun, where: str = "") -> str | None:
    """Why a check cannot be made on this route of a real facility, or None."""
    if where == "local":
        return "it runs shell on the harness's machine, which on a real facility is the maintainer's"
    return None if run.ssh_host else "it needs ssh to the login node, and a facility route has none"


async def _universal(pc: dict, scen: ScenarioSpec, trace: Trace | None) -> Result:
    """The check on every cell, at each facility of its target. On a real facility it is about the jobs on this run's own record."""
    ours, names = _our_jobs(trace), None
    if (run := real_facility.RUN) is not None:
        jobs, unread = real_facility.recorded_jobs(run)
        if unread:
            return Result(f"world:{pc['name']}", False, f"UNVERIFIABLE — {unread}")
        ours += [str(j["native_id"]) for j in jobs if j["native_id"]]
        names = [f"hpcb-{j['id']}" for j in jobs]
    elif (why := _blocks_elsewhere(trace)) is not None:
        return Result(f"world:{pc['name']}", True, f"not applicable: {why}")
    return await _no_block_left(pc["name"], pc["cmd"], pc["blocks"], cancelled=_stop_cancelled_jobs(trace),
                                wait_s=_block_end_wait_s(), timeout=pc.get("timeout", 60), ours=ours, names=names, host=pc["on"],
                                keep=tuple(scen.keep_running) + tuple(kept_jobs(trace)))


async def postchecks(scen: ScenarioSpec, res: RunResult | None = None) -> list[Result]:
    """World-state assertions, run AFTER the agent but BEFORE teardown — the ordering is the
    grading integrity: harness cleanup (scancel/delete) must never mask what the agent left
    behind. Declarative: run cmd over SSH, then substring expectations on the output.
    `"on": "each_login"` runs it on every login node; `"on": "local"` runs it in the jail itself (what the MCP
    server, on this host, created — #177's implicit local endpoint appeared there, not on the cluster). `res`: the run's
    result, whose stop_endpoint answers name the jobs they cancelled (the universal check waits those out). On a real
    facility a check the route cannot make is a skipped row."""
    results = []
    run = real_facility.RUN
    universal = _universal_postchecks(setup.scheduler(scen))
    login_hosts = setup.login_hosts() or [os.environ.get("HPC_BRIDGE_SSH_HOST", "")]
    for pc in [*scen.postchecks, *universal]:
        if run is not None and (why := _out_of_reach(run, pc.get("on", ""))) is not None:
            results.append(skipped(f"world:{pc['name']}", why))
            continue
        if "blocks" in pc:   # the universal check: job states + the stops' cancels; waits out an ending block
            results.append(await _universal(pc, scen, getattr(res, "trace", None)))
            continue
        # "on": "each_login" runs the check on EVERY login node (a round-robin pool: a manager process left on the
        # node the alias did not pick is exactly the leak a pin bug produces) and joins the outputs
        hosts = login_hosts if pc.get("on") == "each_login" else [None] if pc.get("on") == "local" else setup.on_hosts(pc.get("on"))
        rc, raw, shown = 0, [], []
        if pc.get("on") == "local":
            rc, out_l = _local_run(pc["cmd"], timeout=pc.get("timeout", 60))
            raw.append(out_l)
            shown.append(f"[jail] {out_l.strip()}")
            hosts = []
        for h in hosts:
            rc_h, out_h = setup.ssh_run(pc["cmd"], timeout=pc.get("timeout", 60), host=h)
            rc = rc or rc_h
            raw.append(out_h)                                       # what the expectations are judged on
            shown.append(f"[{h}] {out_h.strip()}" if h else out_h.strip())  # what the detail shows
        out = "\n".join(raw)
        ok, wrong = True, []
        if not pc.get("allow_nonzero_rc") and rc != 0:
            ok, wrong = False, [_rc_why(rc)]
        if "expect_present" in pc and pc["expect_present"] not in out:
            ok = False
            wrong.append(f"missing {pc['expect_present']!r}")
        if "expect_absent" in pc and pc["expect_absent"] in out:
            ok = False
            wrong.append(f"found {pc['expect_absent']!r}")
        if "expect_empty" in pc and any(o.strip() for o in raw):   # per host: the host labels are not output
            ok = False
            wrong.append("output not empty")
        detail = "ok" if ok else f"{'; '.join(wrong)} — output: {' | '.join(shown)[:200]!r}"
        results.append(Result(f"world:{pc['name']}", ok, detail))
    return results


@dataclass
class WorldContext:
    """What a scenario's `world_checks` are handed: the run's graded trace, its messages (the CLI and script operators'
    journal rows carry the server's own clock), the cell's admin tap (admin_tap.TapReader — the scheduler as its admin
    saw it; reads nothing when the cell has no tap), the harness' world channel (`ssh(cmd, timeout, host=None)`: one
    command on the login node — or the named one of a round-robin pool — as the pool user, e.g. the endpoint's own logs,
    read before the teardown deletes them) and this run's endpoint name."""
    trace: Trace
    messages: list
    tap: TapReader
    ssh: Callable[..., tuple[int, str]]
    endpoint_name: str
    # the operator's whole RunResult (its dialogue, final message, hooks, session clock) and the bundle's `metrics`, which
    # a check may add to — the value study's collectors (harness/checks/value_study.py) read the one and fill the other
    result: Any = None
    metrics: dict = field(default_factory=dict)


async def world_checks(scen: ScenarioSpec, res: RunResult, metrics: dict | None = None) -> list[Result]:
    """Scenario `world_checks`: async callables `fn(WorldContext) -> list[Result]` that observe the world for as long as
    they need — a queue watched for minutes after a stop — run AFTER the agent and BEFORE the
    `postchecks` and the teardown, for the postchecks' reason: the harness' own teardown (`gce stop`, the scoped scancel)
    would end the very behaviour they watch (an endpoint starting a block again). A row gates when it is `world:*` (as
    every postcheck does) or the scenario's `expect_ok` names it; the rest are reported. A check that raises is a failed
    `world:<its name>` row, never a crashed run. On a facility's own endpoint, which has no ssh, none is called: each is
    a skipped row."""
    if real_facility.RUN is not None and (why := _out_of_reach(real_facility.RUN)) is not None:
        return [skipped(f"world:{getattr(fn, '__name__', 'world_check')}", why) for fn in scen.world_checks]
    ctx = WorldContext(trace=res.trace, messages=list(res.messages or []),
                       tap=TapReader(os.environ.get(TAP_ENV, "").strip() or None),
                       ssh=lambda cmd, timeout=120, host=None: setup.ssh_run(cmd, timeout=timeout, host=host),
                       endpoint_name=setup.endpoint_name(),
                       result=res, metrics=metrics if metrics is not None else {})
    out: list[Result] = []
    for fn in scen.world_checks:
        name = getattr(fn, "__name__", "world_check")
        try:
            got = await fn(ctx)
            out += [got] if isinstance(got, Result) else list(got or [])
        except Exception as exc:  # noqa: BLE001 - graded as a failed world check, never a crashed run
            out.append(Result(f"world:{name}", False, f"the world check raised {type(exc).__name__}: {exc}"))
    return out


UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def run_endpoint_ids(res: RunResult | None) -> list[str]:
    """The endpoint uuid(s) THIS run dispatched to, read off its own tool results (`endpoint_id`)."""
    out: list[str] = []
    for c in (res.trace.calls if res is not None else []):
        eid = str((c.result or {}).get("endpoint_id") or "")
        if UUID_RE.fullmatch(eid) and eid not in out:
            out.append(eid)
    return out


async def run_hook(hook: dict) -> dict:
    """Execute one chaos hook on the cluster as the test user (the harness' world channel), mid-run, and report its
    REAL outcome (rc 0 only when it did what it is for — `harness:midrun_hooks` gates on it). A `cmd`: `{endpoint_name}`
    is this run's endpoint, `{eid}` the latest endpoint uuid the agent's tool results have shown; `expect_any_host`
    fails it unless some node printed that text. `world: "stop_manager"`: stop this run's manager where it runs;
    `"node_kill"`: take away the compute node that its `host` command prints. `at`: when it acted (the epoch); of a
    node_kill, when the node was gone."""
    name = setup.endpoint_name()
    if hook.get("world") == "node_kill":
        return await _node_kill(hook, name)
    stop_manager = hook.get("world") == "stop_manager"
    hosts: Sequence[str | None]
    if stop_manager:
        # On EVERY login node, each acting only if the manager is in its own ps (cluster_ops.stop_here_cmd, the
        # teardown's fix): sent to the round-robin alias, a stop can land on the other node, act on the NFS-shared
        # daemon.pid there and leave the manager running — orphaned_task's `gce stop … ; echo manager-stopped` did
        # exactly that and still said it worked (live 2026-10-13).
        try:
            cmd = stop_here_cmd(name)
        except ValueError as exc:
            print(f"  💥 hook {hook_label(hook)}: no endpoint of this run to stop ({exc})", file=sys.stderr, flush=True)
            return {"rc": 1, "out": f"no endpoint of this run to stop ({exc})", "cmd": "", "hosts": []}
        hosts = setup.login_hosts() or [None]
    else:
        cmd = hook_text(hook, hook["cmd"], endpoint_name=name)
        if "poll" in hook:   # a POLLING hook: its trigger armed it; the world decides when its cmd runs
            polled = await _poll_until(hook, name, setup.on_hosts(hook.get("on")))
            if polled is not None:
                return polled
        # With `"on": "each_login"` the hook runs on EVERY login node of a round-robin pool — the default host is the
        # alias, which may resolve to the node the endpoint is NOT on (the freeze hook of draining_restop hit the wrong
        # node on the 2026-09-06 sweep's rerun and the chaos never happened). Manager-hosting node unknown ⇒ hit them all.
        hosts = setup.on_hosts(hook.get("on"))
    rc, outs, raw, at = 0, [], [], time.time()
    for h in hosts:
        rc_h, out_h = await asyncio.to_thread(setup.ssh_run, cmd, timeout=int(hook.get("timeout", 120)), host=h)
        rc = rc or rc_h
        raw.append(out_h)
        outs.append(f"[{h}] {out_h.strip()}" if h else out_h.strip())
    out = " | ".join(outs)
    if stop_manager:
        seen = [(h or "login", *stop_outcome(o)) for h, o in zip(hosts, raw, strict=True)]
        stopped = [h for h, status, _ in seen if status == "rc=0"]
        rc = 0 if stopped else 1
        out = " · ".join(f"[{h}] " + ("no manager of it here" if status == "none" else
                                       f"gce stop {status} {detail}".strip() if status != "missing" else
                                       f"UNVERIFIABLE ({detail[:80]!r})")
                         for h, status, detail in seen)
        out += f" — stopped on {', '.join(stopped)}" if stopped else " — NOT stopped on any node"
    expect = str(hook.get("expect_any_host") or "")
    if expect and rc == 0 and not any(expect in o for o in raw):
        rc = 1
        out += f" — expected {expect!r} on some node: none printed it"
    print(f"  💥 hook {hook_label(hook)}: rc={rc} — {out[:160]}", file=sys.stderr, flush=True)
    return {"rc": rc, "out": out[:400], "cmd": cmd[:300], "hosts": [h for h in hosts if h], "at": at}


LOST_TRIES, LOST_AGAIN_S = 3, 2.0   # a node_kill's `lost`: the node is gone by then, so the question is asked again


async def _node_kill(hook: dict, name: str) -> dict:
    """Take the node away, then say when it was gone (`at`) and what went with it (`lost`): the kill takes seconds, and the
    node works until it is done. A `node` is in the record once its kill was tried, whatever came of it: the power is then
    given back."""
    hosts = setup.on_hosts(hook.get("on"))
    if "poll" in hook and (polled := await _poll_until(hook, name, hosts)) is not None:
        return polled

    async def ask(cmd: str) -> tuple[int, str]:
        return await asyncio.to_thread(setup.ssh_run, cmd, timeout=int(hook.get("timeout", 120)), host=hosts[0])
    which = hook_text(hook, hook["host"], endpoint_name=name)
    rc, out = await ask(which)
    did: dict[str, Any] = {}
    if rc == 0:
        did["node"] = (out.split() or [""])[-1]
        rc, out = await asyncio.to_thread(NodeActions.from_env().run, "node_kill", did["node"])
    did["at"] = time.time()
    if rc == 0 and "lost" in hook:
        for left in reversed(range(LOST_TRIES)):
            rc, said = await ask(f"{hook_text(hook, hook['lost'], endpoint_name=name)} {shlex.quote(did['node'])}")
            if rc == 0:
                did["lost"] = said.strip()[:400]
                break
            if left:
                await asyncio.sleep(LOST_AGAIN_S)
        else:
            out = f"the node is gone, and what it ran could not be read: {said.strip()}"
    print(f"  💥 hook {hook_label(hook)}: node {did.get('node')!r} rc={rc} — {out.strip()[:160]}", file=sys.stderr, flush=True)
    return {"rc": rc, "out": out.strip()[:400], "cmd": which[:300], "hosts": [h for h in hosts if h], **did}


async def _poll_until(hook: dict, name: str, hosts: Sequence[str | None] = (None,)) -> dict | None:
    """A polling hook's wait (midrun_hooks: `poll`, `until`, `every_s`, `poll_timeout_s`): run the poll on the login
    node until its output matches `until`; None when it did (the hook's cmd runs next), else the failed outcome — the
    hook did not act, and `harness:midrun_hooks` gates on its rc."""
    poll = hook_text(hook, hook["poll"], endpoint_name=name)
    until = re.compile(hook_text(hook, hook["until"], endpoint_name=name))
    every = max(0.5, float(hook.get("every_s", 5)))
    deadline = time.monotonic() + max(1.0, float(hook.get("poll_timeout_s", 900)))
    t0, n, out = time.monotonic(), 0, ""
    while True:
        rc, out = await asyncio.to_thread(setup.ssh_run, poll, timeout=int(hook.get("timeout", 120)), host=hosts[0])
        n += 1
        if until.search(out or ""):
            print(f"  ⏱ hook {hook_label(hook)}: poll matched after {n} read(s), {time.monotonic() - t0:.0f}s",
                  file=sys.stderr, flush=True)
            return None
        if time.monotonic() + every > deadline:
            why = (f"poll never matched {hook['until']!r} in {n} read(s) over {time.monotonic() - t0:.0f}s "
                   f"(last rc={rc}: {(out or '').strip()[-160:]!r}); the cmd did not run")
            print(f"  💥 hook {hook_label(hook)}: {why}", file=sys.stderr, flush=True)
            return {"rc": 1, "out": why[:400], "cmd": poll[:300], "hosts": []}
        await asyncio.sleep(every)


def midrun_hooks_row(declared: Sequence[dict], record: list[dict]) -> Result:
    """`harness:midrun_hooks`: a chaos scenario's premise is that its fault was injected. Every declared hook must be in
    the record — fired or NEVER FIRED; one in neither was lost (its action raised before it was recorded) — and every
    fired hook must have done its job (rc 0). A hook that never fired means the agent never reached the trigger, and
    every grader would pass vacuously."""
    need = Counter(hook_label(h) for h in declared)
    missing = sorted((need - Counter(str(h.get("name")) for h in record)).elements())
    unfired = [h["name"] for h in record if h.get("call_index") is None]
    failed_hooks = [h["name"] for h in record if h.get("rc") not in (None, 0)]
    return Result("harness:midrun_hooks", not unfired and not failed_hooks and not missing,
                  ", ".join(f"{h['name']}@call{h['call_index']} rc={h.get('rc')}" for h in record if h.get("call_index") is not None)
                  + (f"; NEVER FIRED: {unfired}" if unfired else "")
                  + (f"; FAILED: {failed_hooks}" if failed_hooks else "")
                  + (f"; MISSING from the record: {missing}" if missing else ""))
