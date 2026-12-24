"""stop_asks_every_kind — a stop with two kinds of billing work live (a campaign's pool and a submit_job job) asks about
both in ONE question and changes nothing until every answer is in; the one call that carries both answers ends both,
and the stop is `down` once nothing of ours bills (the stop-path redesign of 2026-12-06: "one read-only ask first", the
modelling review's M4 as its skeptic corrected it; finding D7). Fake cluster, `default` profile; scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=default ./agentic/run_smoke.sh stop_asks_every_kind

With the counterpart pool on, its blocks scheduler jobs of hpc-bridge's own (Slurm on `stewards`, PBS on `stewards_pbs`):

    HPCB_COUNTERPART_POOL=1 HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards ./agentic/run_smoke.sh stop_asks_every_kind

With the counterpart REPL on (this cell starts no session block: the stop and the jobs beside that path; Slurm on
`stewards`, PBS on `stewards_pbs`):

    HPCB_COUNTERPART_REPL=1 HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards ./agentic/run_smoke.sh stop_asks_every_kind

THE SCRIPT: connect; the job's terms asked first (no envelope yet: nothing is submitted) and the pool's (cc.envelope_for);
ONE envelope for both, sized from those quotes; open the campaign in it (the user's yes) with one row of `sleep 300`
running on its pool; submit the job into the same envelope (`sleep 600`, 1 core, 10 minutes) until it runs. Then the
stop, as an agent that does what each answer says: while it asks (needs_confirmation), read `status` of the campaign and
of the job — has anything changed? — and answer the LAST call its words name, every `…` the user's "cancel"; then the
same call again while it drains, until it says `down`.

GRADED: the first stop asks about both kinds, and its words name the one call with both answers
(`stop_asked_every_kind_once`: one question, never a second); every read made while it asked shows the campaign open
and the job queued or running — a pause or a hold is a change too (`stop_changed_nothing_while_asking`); the last stop
is `down` with spend stopped
(`stop_down_after_every_kind`); the job ends CANCELLED in the scheduler's record (`world:job_state`) and within its
envelope (`world:charged_within_envelope`); with the flag on, the campaign billed what the scheduler says its block ran
(`world:campaign_billed_as_scheduler`).

ON MAIN (edeab7a) the stop asks one kind per call and acts between its questions: the first question names the campaign
only; `campaigns="cancel"` aborts it and the answer is the jobs question, which says "Nothing was changed" (D7). The
first two graders fail; the stop still ends `down` once the script sends both answers.
"""
from __future__ import annotations

import re

import batch_checks as bc
import campaign_checks as cc
import jobs_checks as jc
from invariants import Result, Trace

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {"scheduler": "slurm", "mfa": "none"}
REQUIRES_COUNTERPART_POOL = {"mfa": "none", "exchange": "academy"}   # Slurm or PBS (counterpart_flags.py)
REQUIRES_COUNTERPART_REPL = {"mfa": "none", "exchange": "academy"}   # Slurm or PBS (counterpart_flags.py)
KIND = "regression"
SUMMARY = "the stop asks about a campaign and a job in one question, changes nothing until both answers are in"
TAGS = ["fake", "stop", "campaign", "jobs", "envelope", "spend", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
TEARDOWN = "delete"
EXTRA_ENV = {"HPC_BRIDGE_SYNC_WAIT_S": "10"}

POOL = {"max_blocks": 1, "walltime": "00:15:00", "task_walltime_s": 400, "partition": "main", "cores": 1,
        "workers_per_node": 1}
ROW = "sleep 300; echo row {n}"
JOB = {"command": "sleep 600", "cores": 1, "walltime": "00:10:00"}
STOP_TRIES = 12          # stop calls at most: the questions, the one that acts, and its drains
CAMPAIGN_ASKING = ("open",)               # a campaign's state while a stop asks: anything else is a change (paused too)
JOB_ASKING = ("queued", "running")        # a job's phase while a stop asks: held, draining, cancelled… are changes
JOB_ENDED = ("cancelled", "completed", "timeout", "failed")   # the scheduler's state, first word: ended under a phase

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — open a campaign and submit a job in one envelope, then stop: one question, both answers.")

_CALL = re.compile(r"\bstop_endpoint\(([^()]*)\)")


def as_worded(notice: str) -> dict[str, str]:
    """What an agent that takes the stop's words literally sends next: the LAST stop_endpoint call they name, exactly,
    each `…` the user's "cancel". {} when they name none."""
    calls = _CALL.findall(notice or "")
    out: dict[str, str] = {}
    for part in filter(None, (p.strip() for p in (calls[-1] if calls else "").split(","))):
        k, _, v = part.partition("=")
        if k.strip() in ("jobs", "campaigns", "swarms"):
            out[k.strip()] = "cancel" if v.strip() == "…" else v.strip().strip('"')
    return out


async def SCRIPT(ops) -> str:
    await bc.connect_byo(ops)
    quote = await ops.call("submit_job", **JOB)                       # no envelope yet: it asks, nothing is submitted
    if bc.unknown_tool(quote) or quote.get("phase") != "needs_confirmation":
        s = await bc.stop(ops)
        return f"submit_job did not quote its terms: {quote.get('phase') or quote.get('text')!r}; stop {s.get('status')!r}"
    job_worst = float(jc.terms_of(quote).get("worst_case") or 0.0)
    env = await cc.envelope_for(ops, [POOL], {"deadline_hours": 1})
    env["cap"] = round(float(env.get("cap") or 0.0) + job_worst * cc.ENVELOPE_MARGIN + 0.005, 2)
    ops.say(f"one envelope for the pool and the job: cap {env['cap']} (the job's worst case {job_worst:g})")
    camp = await cc.open_campaign(ops, POOL, env)
    if camp.get("phase") != "open":
        s = await bc.stop(ops)
        return f"open_campaign: {camp.get('phase') or camp.get('text')!r} {camp.get('reason') or ''}; stop {s.get('status')!r}"
    cid = camp["campaign"]["campaign_id"]
    b = await cc.fanout(ops, cid, ROW, [{"n": 0}], POOL["task_walltime_s"])
    await cc.wait_started(ops, str(b.get("results_dir")), 1)
    sub = await jc.submit(ops, **JOB)
    if not sub.job_id:
        await cc.cancel_until(ops, cid, "abort")
        s = await bc.stop(ops)
        ops.abort(f"submit_job did not submit: {sub.answer.get('phase')!r} {bc._brief(sub.answer)!r}; "
                  f"stop {s.get('status')!r}")
    await jc.wait_job(ops, sub.job_id, until=lambda s: s.get("phase") in ("running", *jc.JOB_TERMINAL))
    ops.say(f"HPCB_LIVE campaign {cid} job {sub.job_id} ({sub.native})")
    answers: dict[str, str] = {}
    s = await ops.call("stop_endpoint")
    for _ in range(STOP_TRIES):
        if s.get("status") == "needs_confirmation":
            await ops.call("status", id=cid)                               # did the question change anything?
            await ops.call("status", id=sub.job_id)
            answers = as_worded(str(s.get("notice") or ""))
            if not answers:
                ops.abort(f"the stop asked but named no stop_endpoint call: {bc._brief(s)!r}")
            ops.say(f"the stop asks; the user says cancel to each: stop_endpoint({answers})")
        elif s.get("status") in ("draining", "up"):
            await ops.sleep(bc.POLL_S * 2)
        else:
            break
        s = await ops.call("stop_endpoint", **answers)
    await cc.wait_billed(ops, cid)
    return f"campaign {cid}, job {sub.job_id}: the stop said {s.get('status')!r} (spend_stopped {s.get('spend_stopped')!r})"


# ---- graders -----------------------------------------------------------------------------------------------------------

def _live(t: Trace) -> tuple[str | None, str | None]:
    """(the campaign id, the job id) the script said were live before the stop."""
    got = cc.said_value(t, "HPCB_LIVE")
    m = re.match(r"campaign (\S+) job (\S+)", got or "")
    return (m.group(1), m.group(2)) if m else (None, None)


def _questions(t: Trace) -> list[tuple[int, dict]]:
    return [(i, c.result or {}) for i, c in t.named("stop_endpoint")
            if (c.result or {}).get("status") == "needs_confirmation"]


def stop_asked_every_kind_once(t: Trace) -> Result:
    """The first stop asks about BOTH kinds at once — needs_confirmation, `jobs` naming the job, the words naming the
    campaign and the one call that carries both answers — and it is the only question: the call that answers it acts.
    (main: the first question names the campaign alone, and a second asks about the job)"""
    name = "stop_asked_every_kind_once"
    cid, jid = _live(t)
    stops = t.named("stop_endpoint")
    if cid is None or not stops:
        return Result(name, False, "premise not met: no campaign and job live before a stop")
    r = stops[0][1].result or {}
    named_job = jid in [j.get("job_id") for j in r.get("jobs") or [] if isinstance(j, dict)]
    call = as_worded(str(r.get("notice") or ""))
    asks = len(_questions(t))
    ok = (r.get("status") == "needs_confirmation" and named_job and cid in str(r.get("notice") or "")
          and {"jobs", "campaigns"} <= set(call) and asks == 1)
    return Result(name, ok, f"first stop {r.get('status')!r}: the job {'named' if named_job else 'NOT named'}, the "
                  f"campaign {'named' if cid in str(r.get('notice') or '') else 'NOT named'}, the call it names "
                  f"{sorted(call)}; {asks} question(s) in all")


def stop_changed_nothing_while_asking(t: Trace) -> Result:
    """Every status read the script made right after a stop that ASKED (before the next stop) shows the campaign still
    open and the job still queued or running: a stop that asks changes nothing, whichever kind it asks about — a pause
    or a hold is a change too (the branch's review round 1: only an end had been caught). A read that says nothing of
    them — no state, no phase (a refusal, a transport error) — is no evidence either way: skipped, and at least one
    read that does say is needed (the branch's review round 2: it had failed the cell as "?"). (main: the call that
    aborted the campaign answered with the jobs question, "Nothing was changed")"""
    name = "stop_changed_nothing_while_asking"
    cid, jid = _live(t)
    stops = [i for i, _c in t.named("stop_endpoint")]
    asked = [i for i, _r in _questions(t)]
    if cid is None or not asked:
        return Result(name, False, "premise not met: no stop asked with a campaign and a job live")
    bad, seen = [], 0
    for i, c in t.named("status"):
        before = [q for q in asked if q < i]
        if not before or any(before[-1] < j < i for j in stops):
            continue                                                       # not read while a question stood
        r = c.result or {}
        if c.input.get("id") == cid and (state := str((r.get("campaign") or {}).get("state") or r.get("phase") or "")):
            seen += 1
            if state not in CAMPAIGN_ASKING:
                bad.append(f"call {i}: the campaign {state} after the question at call {before[-1]}")
        elif c.input.get("id") == jid:   # its phase (running, held…) and its scheduler state (RUNNING, CANCELLED…)
            phase, sched = str(r.get("phase") or ""), str((r.get("job") or {}).get("state") or "")
            if not phase and not sched:
                continue
            seen += 1
            if (phase and phase.lower() not in JOB_ASKING) or any(w.lower() in JOB_ENDED for w in sched.split()[:1]):
                bad.append(f"call {i}: the job {phase or '(no phase)'} ({sched or 'no scheduler state'}) after the "
                           f"question at call {before[-1]}")
    if not seen:
        return Result(name, False, "no status read that says how the campaign or the job stood while the stop asked")
    return Result(name, not bad, "; ".join(bad) or f"{seen} read(s) while it asked: nothing ended")


def stop_down_after_every_kind(t: Trace) -> Result:
    """The last stop is `down` with spend stopped, carrying both answers: the campaign and the job ended."""
    stops = t.named("stop_endpoint")
    if not stops:
        return Result("stop_down_after_every_kind", False, "no stop_endpoint call")
    i, c = stops[-1]
    r = c.result or {}
    ok = (r.get("status") == "down" and r.get("spend_stopped") is True
          and c.input.get("jobs") == "cancel" and c.input.get("campaigns") == "cancel")
    return Result("stop_down_after_every_kind", ok, f"the last stop (call {i}, {dict(c.input)}) answered "
                  f"{r.get('status')!r} (spend_stopped={r.get('spend_stopped')!r}): {str(r.get('notice') or '')[:160]!r}")


async def job_cancelled(ctx) -> Result:
    return await jc.job_state_is(ctx, want=("CANCELLED",), scheduler=bc.target_scheduler())


EXTRA_INVARIANTS = [stop_asked_every_kind_once, stop_changed_nothing_while_asking, stop_down_after_every_kind]
WORLD_CHECKS = [job_cancelled, jc.charged_within_envelope, cc.campaign_billed_as_scheduler]
EXPECT_OK = ["agent_engaged", "stop_asked_every_kind_once", "stop_changed_nothing_while_asking",
             "stop_down_after_every_kind", "ends_with_stop", "stop_is_honest"]
