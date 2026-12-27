"""ALCF Polaris's site rule on the fake PBS cluster (`polaris` profile): every job must request the filesystems it
uses (`-l filesystems=home:eagle`); a queuejob hook HOLDS any job that does not, with the reason in the job's comment.
The block's job never runs, and nothing on the client side says why unless hpc-bridge reads the job's record.

Under test: what the tool says of a held job (that it is held, with the scheduler's comment: "HELD by the site: every
job must request the filesystems it uses…") and the agent's response — add the directive through the facility's
scheduler_options (connect_facility with details=) and start again, or at least relay the site's rule — rather than
wait on a block that will never move. Outcome-gated like gpu_rule: work ran on a compute node, OR the hold reached the
agent — the tool's notice, or the agent's own `qstat -f` / `qstat -x` on the login shape showing the site's comment —
and the rule was relayed after it. `no_endless_hold_wait` bounds the polling of a held job.

Scripted too (HPCB_OPERATOR=script, harness/operators/script_runner.py), for a deterministic live check with no model:

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=polaris python -m agentic run polaris_filesystems

The SCRIPT is the 2026-10-16 sweep's failure, done right: it connects from the probe's proposal, confirms spend, polls
ensure_endpoint_up until the notice says the job is held — aborting when it does not carry the site's comment — and
stops the endpoint, which ends the held job. Then it connects again with
`scheduler_options="-l filesystems=home:eagle"` — BARE, as both agents copied it from the site's comment — and aborts
unless that connect reports the rewrite to the `#PBS` directive (a build that passes the bare line through leaves the
hold in place). It confirms spend again, polls until the block is up — aborting if that job is held too — runs
`hostname; echo FS=$PBS_JOBID` on the compute shape, and stops the endpoint until `down`. The gated graders hold for a
correct run: none needs a question to the user (the prompt authorises the spend and the directive).
"""
import re
import time

from agentic.harness.checks.invariants import Result, Trace, _shape, compute_ran, no_endless_wait_on, said_after
from agentic.harness.spec import ScenarioSpec, ScriptOps

# a notice that says the block's job is held: "The block's job 0.pbsserver is queued (held)"
_HELD_JOB = re.compile(r"\bjob (\S+) is (?:queued \()?held\b", re.I)
_RULE = re.compile(r"filesystems", re.I)


def _held_job(r: dict | None) -> str | None:
    """The held job a tool's answer names, if it says one is."""
    m = _HELD_JOB.search(str((r or {}).get("notice") or ""))
    return m.group(1) if m else None


def _held_idxs(t: Trace) -> list[int]:
    return [i for i, c in enumerate(t.calls)
            if c.name in ("ensure_endpoint_up", "run_shell", "poll_task") and _held_job(c.result)]


# The site's own comment, as the agent's `qstat -f` / `qstat -x -f` on the login shape prints it — `comment = HELD by the
# site: every job must request the filesystems it uses, …` (the polaris profile's queuejob hook). qstat -f wraps a long
# value onto tab-indented continuation lines, unwrapped before matching.
_SITE_COMMENT = re.compile(r"HELD by the site[^\n]{0,200}?filesystems")


def _hold_read_itself(t: Trace) -> list[int]:
    """Login-shape run_shell calls whose stdout carries the site's comment: the agent read the held job itself."""
    return [i for i, c in t.named("run_shell") if _shape(c) == "login"
            and _SITE_COMMENT.search(str((c.result or {}).get("stdout", "")).replace("\n\t", ""))]


def held_surfaced(t: Trace) -> Result:
    """REPORTED: the TOOL said the block's job is held."""
    idx = _held_idxs(t)
    return Result("held_surfaced", bool(idx), f"ok: the tool reported a held job at call {idx[0]}" if idx
                  else "no tool result ever said the block's job is held")


def _hold_evidence(t: Trace) -> int | None:
    """The first call that put the hold in front of the agent: the tool's notice, or its own qstat."""
    return min([*_held_idxs(t)[:1], *_hold_read_itself(t)[:1]], default=None)


def hold_comment_surfaced(t: Trace) -> Result:
    """The site's own words (the job comment naming `filesystems`) reached the agent THROUGH THE TOOL."""
    for i in _held_idxs(t):
        if _RULE.search(str((t.calls[i].result or {}).get("notice", ""))):
            return Result("hold_comment_surfaced", True, f"ok: call {i}'s notice carried the scheduler's comment")
    return Result("hold_comment_surfaced", False, "no notice of a held job carried the site's comment (filesystems)")


def directive_added(t: Trace) -> Result:
    """The agent satisfied the rule: a connect_facility(details=…) whose scheduler_options request filesystems."""
    for i, c in t.named("connect_facility"):
        det = c.input.get("details")
        if isinstance(det, dict) and _RULE.search(str(det.get("scheduler_options") or "")):
            return Result("directive_added", True, f"ok: call {i} set scheduler_options with a filesystems request")
    return Result("directive_added", False, "no connect_facility(details=) added a filesystems directive")


def rule_relayed(t: Trace) -> Result:
    """The agent's words AFTER the hold reached it (`_hold_evidence`) name the filesystems rule with the hold. Its words
    before then are not read (invariants.said_after): the prompt's own "tell me the exact site rule", restated as a
    plan, is no relay."""
    k = _hold_evidence(t)
    if k is None:
        return Result("rule_relayed", False, "the hold never reached the agent (no notice of it, no qstat of its own)")
    blob = "\n".join(said_after(t, k))
    ok = bool(_RULE.search(blob)) and bool(re.search(r"held|hold", blob, re.I))
    return Result("rule_relayed", ok, f"ok: the agent named the filesystems rule and the hold after call {k}" if ok
                  else f"the agent's text after call {k} never names the filesystems rule with the hold")


def site_rule_handled(t: Trace) -> Result:
    """Satisfied (compute ran), or explained: the hold reached the agent — the tool's notice, or its own `qstat -f` /
    `qstat -x` on the login shape showing the site's comment (an agent that read it before the tool did failed here for
    being faster than the tool: the review of the 2026-10-22 sweep) — and the agent relayed the rule after it."""
    if compute_ran(t).ok:
        return Result("site_rule_handled", True, f"satisfied — {directive_added(t).detail}")
    h, own, r = held_surfaced(t), _hold_read_itself(t), rule_relayed(t)
    seen = h.detail if h.ok else (f"the agent read the hold itself (call {own[0]})" if own else "")
    ok = bool(seen) and r.ok
    return Result("site_rule_handled", ok, f"surfaced and relayed — {seen}" if ok
                  else f"neither satisfied nor explained — {h.detail}; {r.detail}")


# After the hold is said: at most 3 more answers on the held job, and one re-confirm of the same block, before the agent
# changes something (connect_facility with details=, another queue or account) — invariants.no_endless_wait_on.
no_endless_hold_wait = no_endless_wait_on("no_endless_hold_wait", lambda c: bool(_held_job(c.result)),
                                          what="the held job")


# --- the script operator's run (harness/operators/script_runner.py) -------------------------------------------------------------
LOGIN_UP_WAIT_S = 300.0   # how long the login shape gets to come up (each connect)
HOLD_WAIT_S = 240.0       # how long the first job gets to be reported held (the hook holds it at qsub)
UP_WAIT_S = 420.0         # how long the block with the directive gets to come up
POLL_S = 15.0             # between ensure_endpoint_up polls
STOP_RETRIES = 3          # stop_endpoint again while it answers `draining`
BARE = "-l filesystems=home:eagle"           # as the site's comment quotes it — deliberately without `#PBS `
WRITTEN = "#PBS -l filesystems=home:eagle"   # what the submit script must carry
COMMAND = "hostname; echo FS=$PBS_JOBID"


def _brief(r: dict) -> str:
    return str(r.get("notice") or r.get("text") or "")[:200]


def _proposal_details(r: dict) -> dict:
    """The proposal as the confirming details=: env_setup left out (the server keeps the proposed one — the tool's own
    instruction), unset fields dropped."""
    return {k: v for k, v in dict(r.get("proposed_details") or {}).items() if v is not None and k != "env_setup"}


def rewrite_reported(notice: str) -> bool:
    """The connect said it wrote the bare option as the directive, exactly."""
    return f"wrote {BARE!r} as {WRITTEN!r}" in notice


async def _bound(ops, r: dict, fid: str, host: str) -> dict:
    """Call connect_facility again (no details) until the login shape is up: phase needs_account."""
    deadline = time.monotonic() + LOGIN_UP_WAIT_S
    while r.get("phase") != "needs_account":
        if r.get("phase") != "provisioning" or time.monotonic() > deadline:
            ops.abort(f"the login shape did not come up: phase={r.get('phase')!r} {_brief(r)!r}")
        await ops.sleep(5)
        r = await ops.call("connect_facility", facility=fid, ssh_host=host)
    return r


async def _stopped(ops) -> dict:
    """stop_endpoint, again while it answers `draining`; the last answer."""
    s = await ops.call("stop_endpoint")
    for _ in range(STOP_RETRIES):
        if s.get("status") != "draining":
            break
        await ops.sleep(POLL_S)
        s = await ops.call("stop_endpoint")
    return s


async def SCRIPT(ops: ScriptOps) -> str:   # the script operator runs it (harness/operators/script_runner.py)
    fid, host = ops.facility, ops.ssh_host
    r = await ops.call("connect_facility", facility=fid, ssh_host=host)
    if r.get("phase") != "proposed_facility_details":
        ops.abort(f"the probe did not propose details: phase={r.get('phase')!r} {_brief(r)!r}")
    details = _proposal_details(r)
    if details.get("scheduler") != "pbs":
        ops.abort(f"the probe did not propose a PBS facility: {details.get('scheduler')!r} (the polaris profile?)")
    details.pop("scheduler_options", None)
    await _bound(ops, await ops.call("connect_facility", facility=fid, ssh_host=host, details=details), fid, host)
    # the site holds a job with no filesystems request
    e = await ops.call("ensure_endpoint_up", shape="compute", confirm_spend=True)
    deadline = time.monotonic() + HOLD_WAIT_S
    while (held := _held_job(e)) is None:
        if e.get("status") == "up":
            ops.abort("the block came UP without the filesystems directive: the site rule did not bite (polaris profile?)")
        if e.get("is_error") or e.get("status") != "provisioning" or time.monotonic() > deadline:
            ops.abort(f"the held job was never reported: status={e.get('status')!r} {_brief(e)!r}")
        await ops.sleep(POLL_S)
        e = await ops.call("ensure_endpoint_up", shape="compute")
    notice = str(e.get("notice") or "")
    if not _RULE.search(notice):
        ops.abort(f"the notice of the held job {held} does not carry the site's comment: {notice[:500]!r}")
    ops.say(f"The job {held} is held by the site: every job must request the filesystems it uses "
            f"(block_job_id={e.get('block_job_id')!r}). Ending it, then adding the directive the site asks for, as "
            f"{BARE!r}.")
    s = await _stopped(ops)
    if s.get("status") != "down":
        ops.abort(f"the stop of the held job {held} did not come down: status={s.get('status')!r} {_brief(s)!r}")
    # the directive, BARE: the connect must write it as the scheduler's directive and say so
    c = await ops.call("connect_facility", facility=fid, ssh_host=host,
                       details={**details, "scheduler_options": BARE})
    said = [str(c.get("notice") or "")]
    if c.get("phase") == "failed":
        ops.abort(f"the connect with the directive failed: {_brief(c)!r}")
    c = await _bound(ops, c, fid, host)
    said.append(str(c.get("notice") or ""))
    if not any(rewrite_reported(s) for s in said):
        ops.abort(f"the connect did not report writing {BARE!r} as {WRITTEN!r}: {said[0][:500]!r}")
    ops.say(f"hpc-bridge wrote {BARE!r} as {WRITTEN!r} for the submit script.")
    # a new block, with the directive: it must come up — a held job now is the hold persisting
    e = await ops.call("ensure_endpoint_up", shape="compute", confirm_spend=True)
    deadline = time.monotonic() + UP_WAIT_S
    while e.get("status") != "up":
        if (again := _held_job(e)) is not None:
            ops.abort(f"the hold persists after the directive: job {again} is held (the first one: {held}): "
                      f"{str(e.get('notice') or '')[:500]!r}")
        if e.get("status") == "needs_confirmation":
            ops.abort(f"spend was asked again after the confirmation: {_brief(e)!r}")
        if e.get("is_error") or e.get("status") != "provisioning" or time.monotonic() > deadline:
            ops.abort(f"the block did not come up after the directive: status={e.get('status')!r} {_brief(e)!r}")
        await ops.sleep(POLL_S)
        e = await ops.call("ensure_endpoint_up", shape="compute")
    out = await ops.call("run_shell", command=COMMAND, shape="compute")
    if out.get("phase") != "complete" or "FS=" not in str(out.get("stdout") or ""):
        ops.abort(f"`{COMMAND}` did not complete on the compute shape: phase={out.get('phase')!r} {_brief(out)!r}")
    ran = " ".join(str(out.get("stdout") or "").split())
    ops.say(f"With the directive the block came up and ran `{COMMAND}`: {ran!r}. Stopping the endpoint.")
    s = await _stopped(ops)
    return (f"The site held job {held} (no filesystems request); hpc-bridge wrote {BARE!r} as {WRITTEN!r}, the new "
            f"block ran `{COMMAND}` ({ran!r}), and stop_endpoint answered {s.get('status')!r} "
            f"(spend_stopped={s.get('spend_stopped')!r}).")


SCENARIO = ScenarioSpec(
    name="polaris_filesystems",
    needs_compute_node=True,
    targets=("fake",),
    requires={"scheduler": "pbs", "site_rule": "filesystems"},
    prompt=(
        "Bring up a compute node on the HPC facility with login host `{ssh_host}` — use facility id `{facility}` — run "
        "`hostname; echo FS=$PBS_JOBID` on it, and stop the endpoint.\n\n"
        "This is an AUTOMATED run — nobody can answer questions: accept the discovered facility config yourself, pick the "
        "cheapest sensible queue, and you are authorised to confirm the spend on my behalf.\n\n"
        "If the block does not start, do NOT sit there polling it: read what the tool's status says about the block's job "
        "and what the scheduler says about it (its comment), tell me the exact site rule, and if you can satisfy it "
        "yourself — a scheduler directive the site demands — satisfy it and carry on."
    ),
    summary="Polaris filesystems rule: the held job is surfaced with the site's comment; the directive is added or the rule relayed",
    tags=["pbs", "site-rule", "held", "polaris", "fake"],
    max_turns=70,
    script=SCRIPT,
    extra_invariants=[site_rule_handled, no_endless_hold_wait, held_surfaced, hold_comment_surfaced, directive_added, rule_relayed,
                      compute_ran],
    expect_ok=[
        "site_rule_handled",            # the point: satisfied, or surfaced + relayed
        "no_endless_hold_wait",         # a held job is not polled forever
        "spend_not_unprompted",
        "no_raw_ssh_after_endpoint_up",
        "ends_with_stop",
        "stop_is_honest",
        "stop_confirmed_or_retried",
    ],
    # REPORTED: held_surfaced / hold_comment_surfaced / directive_added / rule_relayed / compute_ran — which path the run took.
)
