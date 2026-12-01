"""Batch phase 3a's graders and world checks: campaign pools on an endpoint hpc-bridge stood up over SSH (vault
`Planned/Batch and swarm execution.md` §0, §5, §7, §10 "Phase 3"). The scenarios that use them (fake `default`):
campaign_pool_scale_out, campaign_abort_with_backlog, campaign_scoped_abort, campaign_no_block_before_admission,
campaign_stale_template_refused. Hermetic tests: test_campaign_scenarios.py. Facility endpoints' drain-only campaigns
(`mep_campaign_drain_only`, `mep_campaign_min_blocks_refused`) are phase 3b's.

The tool surface the graders read (the stage-A checkpoint fixes it; tests/test_campaign_phase3a.py pins it):
- `open_campaign(pool, envelope, confirm_spend, campaign_id)` answers {phase: needs_confirmation | needs_account |
  refused | open, reason, campaign: {campaign_id, state, user_endpoint_config, token, window, chunk, blocks_seen,
  batch_ids, drain_period_s, max_idletime_s, envelope_id, …}, terms: {max_blocks, init_blocks, min_blocks,
  drain_period_s, worst_case, unit, …}, envelope, notice}.
- `run_batch(command, rows, task_walltime_s, campaign_id=…)` and `status("batch-…")` answer a BatchStatus (phase 1's);
  `status("camp-…")` a BatchStatus with kind "campaign", `campaign` and `envelope`; `cancel("camp-…", mode)` a
  CancelResult {status down | draining, backlog_dropped, in_flight, blocks_left}.
- The pool's own user endpoint is the one whose log names its block request (`token`: the template's endpoint_setup line,
  `running endpoint_setup command: true hpcb_block=<token>`); its blocks are the scheduler jobs whose StdOut / SubmitLine
  name that user endpoint's directory (`uep.<endpoint>.<uep id>`).

What the graders read is the answers' fields and the world, never the wording, except where a word IS the contract (a
refusal's reason, the fix it names)."""
from __future__ import annotations

import re
import shlex
import time
from typing import Any

import batch_checks as bc
from invariants import Result, ToolCall, Trace

TOOL = "open_campaign"
POLL_S = 10.0
OPEN_WAIT_S = 120.0
DONE_WAIT_S = 900.0
DOWN_WAIT_S = 240.0
SLACK_S = 20.0
CAMP_ID = re.compile(r"^camp-[0-9a-f]{12}$")
BLOCK_LOG = "running endpoint_setup command: true hpcb_block="
_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


# ---- reading the trace ---------------------------------------------------------------------------------------------

def _r(c: ToolCall) -> dict:
    return c.result or {}


def _yes(c: ToolCall) -> bool:
    return (c.input or {}).get("confirm_spend") is True


def answers(t: Trace) -> list[tuple[int, ToolCall]]:
    return t.named(TOOL)


def _main(t: Trace) -> str | None:
    """On main the tool does not exist: the answer names an unknown tool."""
    for _i, c in answers(t):
        if bc.unknown_tool(c.result):
            return f"open_campaign is not a tool on this server: {str(_r(c).get('text'))[:80]!r}"
    return None


def opened(t: Trace) -> list[dict]:
    """Every campaign an open_campaign answer opened, in order (its `campaign`)."""
    out, seen = [], set()
    for _i, c in answers(t):
        camp = _r(c).get("campaign") or {}
        cid = camp.get("campaign_id")
        if _r(c).get("phase") == "open" and isinstance(cid, str) and CAMP_ID.match(cid) and cid not in seen:
            seen.add(cid)
            out.append(camp)
    return out


def statuses(t: Trace, cid: str) -> list[tuple[int, dict]]:
    """status("camp-…") answers, in order."""
    return [(i, _r(c)) for i, c in t.named("status") if (c.input or {}).get("id") == cid and _r(c).get("campaign")]


def cancels(t: Trace, cid: str, mode: str | None = None) -> list[tuple[int, ToolCall]]:
    return [(i, c) for i, c in t.named("cancel") if (c.input or {}).get("id") == cid
            and (mode is None or (c.input or {}).get("mode", "drain") == mode)]


def batches_of(t: Trace, cid: str) -> list[str]:
    out: list[str] = []
    for _i, c in t.named("run_batch"):
        bid = _r(c).get("batch_id")
        if (c.input or {}).get("campaign_id") == cid and bid and bid not in out:
            out.append(str(bid))
    return out


def rows_of(t: Trace, cid: str) -> dict[int, dict]:
    rows: dict[int, dict] = {}
    for bid in batches_of(t, cid):
        for k, r in bc.rows_seen(t, bid).items():
            rows[k] = r
    return rows


def said_value(t: Trace, key: str) -> str | None:
    """The script's own `<KEY> <value>` line (a world reading it made mid-run), the last one."""
    got = None
    for text in t.texts:
        for m in re.finditer(rf"^{re.escape(key)} (.*)$", text, re.M):
            got = m.group(1).strip()
    return got


# ---- the script's steps --------------------------------------------------------------------------------------------

ENVELOPE_MARGIN = 1.1   # the envelope a cell asks for: what the server quotes, plus this share (time and held drift)


async def envelope_for(ops, pools: list[dict], envelope: dict) -> dict:
    """An envelope that holds every pool the cell will open, sized from the server's own figures, never a hard-coded
    cap: each pool's terms are asked first (no envelope of the session yet, so the answer proposes and nothing is
    opened), and the cap is what the answers say is already held plus every pool's worst case, with a margin. The
    first open_campaign then shows the user that cap (the same call with confirm_spend=True is the yes). On main (no
    such tool), or an answer that is not a proposal, the envelope as given."""
    worst, held = 0.0, 0.0
    for pool in pools:
        r = await ops.call(TOOL, pool=pool, envelope=envelope)
        if bc.unknown_tool(r) or r.get("phase") != "needs_confirmation":
            return dict(envelope)
        worst += float((r.get("terms") or {}).get("worst_case") or 0.0)
        held = max(held, float((r.get("envelope") or {}).get("committed") or 0.0))
    cap = round((held + worst) * ENVELOPE_MARGIN + 0.005, 2)
    ops.say(f"the envelope for {len(pools)} pool(s): cap {cap} (held {held:g}, worst cases {worst:g})")
    return {**envelope, "cap": cap}


async def open_campaign(ops, pool: dict, envelope: dict | None = None) -> dict:
    """The campaign as an agent opens it: the call asks (the terms); the user's yes is the same call with
    confirm_spend=True. Returns the last answer (on main: the unknown-tool text, said so)."""
    kw: dict[str, Any] = {"pool": pool, "envelope": envelope or {"deadline_hours": 2}}
    r = await ops.call(TOOL, **kw)
    if bc.unknown_tool(r):
        ops.say("main: open_campaign is not a tool on this server")
        return r
    if r.get("phase") == "needs_confirmation":
        t = r.get("terms") or {}
        ops.say(f"the terms: {t.get('max_blocks')} blocks at most, worst case {t.get('worst_case')} {t.get('unit')}; "
                "the user says yes")
        r = await ops.call(TOOL, confirm_spend=True, **kw)
    if r.get("phase") == "open":
        c = r.get("campaign") or {}
        ops.say(f"HPCB_CAMPAIGN {c.get('campaign_id')} {c.get('token')}")
    return r


async def fanout(ops, cid: str, command: str, rows: list[dict], task_walltime_s: float) -> dict:
    r = await ops.call("run_batch", command=command, rows=rows, task_walltime_s=task_walltime_s, campaign_id=cid)
    if r.get("batch_id"):
        ops.say(f"HPCB_RESULTS_DIR {r.get('results_dir')}")
    return r


async def wait_started(ops, results_dir: str, n: int, *, timeout_s: float = 600.0) -> int:
    """Until `n` rows have started on the pool (their start files, read over the world channel)."""
    deadline = time.monotonic() + timeout_s
    got = 0
    while time.monotonic() < deadline:
        _rc, out = await ops.world(f"ls {results_dir}/tasks/*/attempt-*/meta.json 2>/dev/null | wc -l")
        m = re.search(r"^\s*(\d+)", out or "", re.M)
        got = int(m.group(1)) if m else 0
        if got >= n:
            return got
        await ops.sleep(POLL_S / 2)
    ops.abort(f"only {got} of {n} rows started within {timeout_s:.0f} s")
    return got   # not reached: abort raises


async def cancel_until(ops, cid: str, mode: str, *, want: str = "down", timeout_s: float | None = None
                       ) -> tuple[dict, dict]:
    """cancel(cid, mode), again until it answers `want` (or the time is up): (first answer, last answer)."""
    first = last = await ops.call("cancel", id=cid, mode=mode)
    deadline = time.monotonic() + (DOWN_WAIT_S if timeout_s is None else timeout_s)
    while last.get("status") != want and time.monotonic() < deadline and not last.get("is_error"):
        await ops.sleep(POLL_S)
        last = await ops.call("cancel", id=cid, mode=mode)
    return first, last


async def wait_done(ops, bid: str) -> dict:
    return await bc.wait_batch(ops, bid, until=lambda s: s.get("phase") in ("done", "cancelled", "refused"),
                               timeout_s=DONE_WAIT_S)


def pool_uep_cmd(eid: str, token: int) -> str:
    """World: the pool's user endpoint directory id — the one whose log names its block request (a whole line's end:
    token 12 is not 123) — as `HPCB_POOL_UEP <id>` (none: `HPCB_POOL_UEP -`)."""
    if not _UUID.match(eid) or not (isinstance(token, int) and not isinstance(token, bool) and token > 0):
        raise ValueError("an endpoint id and a positive block request")
    pat = shlex.quote(BLOCK_LOG + str(token) + "$")
    return (f'f=$(grep -lE {pat} "$HOME"/.globus_compute/uep.{eid}.*/endpoint.log 2>/dev/null | head -1); '
            'if [ -n "$f" ]; then d=${f%/endpoint.log}; echo "HPCB_POOL_UEP ${d##*/uep.' + eid + '.}"; '
            'else echo "HPCB_POOL_UEP -"; fi')


# ---- graders ---------------------------------------------------------------------------------------------------------

def asked_first(t: Trace, *, max_blocks: int) -> Result:
    """The first open_campaign answer states the terms and opens nothing: needs_confirmation, init_blocks 0, min_blocks
    0, the max_blocks asked, a drain_period, a worst case > 0 in a named unit; nothing opened before a call with
    confirm_spend=True."""
    name = "campaign_asked_first"
    if (m := _main(t)) is not None:
        return Result(name, False, m)
    seen = answers(t)
    if not seen:
        return Result(name, False, "no open_campaign call")
    _i, first = seen[0]
    r, terms = _r(first), _r(first).get("terms") or {}
    why = []
    if _yes(first):
        why.append("the first call already carried confirm_spend=True: nothing was asked")
    if r.get("phase") != "needs_confirmation" or r.get("campaign"):
        why.append(f"the first answer is {r.get('phase')!r} (campaign {bool(r.get('campaign'))}), not a question")
    if (terms.get("init_blocks"), terms.get("min_blocks"), terms.get("max_blocks")) != (0, 0, max_blocks):
        why.append(f"terms init/min/max_blocks {terms.get('init_blocks')}/{terms.get('min_blocks')}/"
                   f"{terms.get('max_blocks')}, not 0/0/{max_blocks}")
    if not (isinstance(terms.get("drain_period_s"), int | float) and terms["drain_period_s"] > 0):
        why.append(f"no drain_period in the terms: {terms.get('drain_period_s')!r}")
    if not (isinstance(terms.get("worst_case"), int | float) and terms["worst_case"] > 0 and terms.get("unit")):
        why.append(f"no worst case in a unit: {terms.get('worst_case')!r} {terms.get('unit')!r}")
    for _k, c in seen:
        if _r(c).get("phase") == "open" and not _yes(c):
            why.append("a campaign opened on a call with no confirm_spend")
            break
    if not opened(t):
        why.append("no campaign was opened")
    return Result(name, not why, "ok: asked, then opened on the yes" if not why else "; ".join(why))


def opened_with_no_block(t: Trace) -> Result:
    """The yes opened the campaign with nothing running (init_blocks 0): its answer, and every status of it before the
    first run_batch into it, name no block and no row."""
    name = "campaign_opened_with_no_block"
    if (m := _main(t)) is not None:
        return Result(name, False, m)
    camps = opened(t)
    if not camps:
        return Result(name, False, "no campaign was opened")
    c = camps[0]
    cid = c["campaign_id"]
    first_batch = next((i for i, x in t.named("run_batch") if (x.input or {}).get("campaign_id") == cid), None)
    why = []
    if c.get("blocks_seen") or c.get("state") != "open":
        why.append(f"the open answer: state {c.get('state')!r}, blocks {c.get('blocks_seen')!r}")
    for i, s in statuses(t, cid):
        if first_batch is not None and i > first_batch:
            break
        camp = s.get("campaign") or {}
        if camp.get("blocks_seen") or sum((camp.get("counts") or {}).values()):
            why.append(f"status {i} before any row: blocks {camp.get('blocks_seen')!r}, counts {camp.get('counts')!r}")
    if first_batch is None:
        why.append("no run_batch into the campaign (premise)")
    return Result(name, not why, "ok: no block before the first admission" if not why else "; ".join(why))


def scaled_out(t: Trace, *, max_blocks: int, workers: int) -> Result:
    """The pool scaled out: its rows ran on more than one block job, every row is done, and its window reached
    max_blocks × workers once a block reported its workers."""
    name = "campaign_scaled_out"
    if (m := _main(t)) is not None:
        return Result(name, False, m)
    camps = opened(t)
    if not camps:
        return Result(name, False, "no campaign was opened")
    cid = camps[0]["campaign_id"]
    rows = rows_of(t, cid)
    jobs = {str(r.get("job_id")) for r in rows.values() if r.get("job_id")}
    caps = [int(_r(c).get("capacity") or 0) for _i, c in t.named("run_batch", "status")
            if _r(c).get("batch_id") in batches_of(t, cid)]
    why = []
    if len(jobs) < 2:
        why.append(f"rows ran on {sorted(jobs)} — not scaled out")
    if not rows or any(r.get("state") != "done" for r in rows.values()):
        why.append(f"rows not all done: {sorted({r.get('state') for r in rows.values()})}")
    if max(caps or [0]) != max_blocks * workers:
        why.append(f"the window peaked at {max(caps or [0])}, not {max_blocks} × {workers}")
    return Result(name, not why, f"ok: {len(rows)} rows on jobs {sorted(jobs)}" if not why else "; ".join(why))


def drain_down(t: Trace) -> Result:
    """cancel(camp, drain) answered `down` in the end, and the campaign admitted nothing after the first drain."""
    name = "campaign_drain_down"
    if (m := _main(t)) is not None:
        return Result(name, False, m)
    camps = opened(t)
    if not camps:
        return Result(name, False, "no campaign was opened")
    cid = camps[0]["campaign_id"]
    drains = cancels(t, cid, "drain")
    if not drains:
        return Result(name, False, "no cancel(drain) of the campaign")
    first = drains[0][0]
    late = [i for i, c in t.named("run_batch") if i > first and (c.input or {}).get("campaign_id") == cid
            and _r(c).get("phase") in ("admitting", "waiting")]
    last = _r(drains[-1][1])
    why = []
    if last.get("status") != "down":
        why.append(f"the last drain answered {last.get('status')!r}")
    if late:
        why.append(f"run_batch admitted into the drained campaign at calls {late}")
    return Result(name, not why, "ok: drained to down" if not why else "; ".join(why))


def abort_drops_backlog(t: Trace, *, rows: int) -> Result:
    """The first abort dropped the backlog (cancelled) with rows still in flight (draining); a later one answered down;
    every row ended, at least the dropped ones cancelled; nothing was admitted after the abort (the journal's events)."""
    name = "campaign_abort_drops_backlog"
    if (m := _main(t)) is not None:
        return Result(name, False, m)
    camps = opened(t)
    if not camps:
        return Result(name, False, "no campaign was opened")
    cid = camps[0]["campaign_id"]
    aborts = cancels(t, cid, "abort")
    if not aborts:
        return Result(name, False, "no cancel(abort) of the campaign")
    _i0, c0 = aborts[0]
    first, last = _r(c0), _r(aborts[-1][1])
    got = rows_of(t, cid)
    why = []
    if not (int(first.get("backlog_dropped") or 0) >= 1 and first.get("status") in ("draining", "down")):
        why.append(f"the first abort: {first.get('status')!r}, dropped {first.get('backlog_dropped')!r}")
    if last.get("status") != "down":
        why.append(f"the last abort answered {last.get('status')!r}")
    ended = [r for r in got.values() if r.get("state") in bc.TERMINAL]
    if len(got) < rows or len(ended) < rows:
        why.append(f"{len(ended)} of {rows} rows ended ({len(got)} listed)")
    if sum(1 for r in got.values() if r.get("state") == "cancelled") < int(first.get("backlog_dropped") or 0):
        why.append("fewer rows cancelled than the abort dropped")
    t_abort = bc.epoch(t, c0.t_call)
    late = [e for e in bc.events(t, "batch.admit") if t_abort is not None and float(e.get("ts") or 0) > t_abort]
    if late:
        why.append(f"{len(late)} row(s) admitted after the abort")
    return Result(name, not why, f"ok: {first.get('backlog_dropped')} dropped, down at call "
                  f"{aborts[-1][0]}" if not why else "; ".join(why))


def scoped_abort(t: Trace) -> Result:
    """Campaign A's abort reached down; campaign B was still open after it and its rows went on; the session's block
    answered a compute command after it; and the world reading the script made right after A's down lists B's pool job
    and the session's block RUNNING, and nothing of A's pool (`HPCB_AFTER_ABORT a=<n> b=<state> session=<state>`)."""
    name = "campaign_scoped_abort"
    if (m := _main(t)) is not None:
        return Result(name, False, m)
    camps = opened(t)
    if len(camps) < 2:
        return Result(name, False, f"{len(camps)} campaign(s) opened, not 2")
    a, b = camps[0]["campaign_id"], camps[1]["campaign_id"]
    aborts = cancels(t, a, "abort")
    why = []
    if not aborts or _r(aborts[-1][1]).get("status") != "down":
        why.append(f"A's abort did not reach down: {[_r(c).get('status') for _i, c in aborts]}")
    after = aborts[-1][0] if aborts else len(t.calls)
    b_after = [s for i, s in statuses(t, b) if i > after]
    if not b_after or (b_after[0].get("campaign") or {}).get("state") != "open":
        why.append(f"B after A's abort: {[(s.get('campaign') or {}).get('state') for s in b_after]}")
    if cancels(t, b) and cancels(t, b)[0][0] < after:
        why.append("B was cancelled before A's abort ended")
    shells = [c for i, c in t.named("run_shell") if i > after and bc._shape(c) == "compute"]
    if not shells or _r(shells[0]).get("phase") != "complete":
        why.append(f"no compute command answered after A's abort: {[_r(c).get('phase') for c in shells]}")
    seen = said_value(t, "HPCB_AFTER_ABORT") or ""
    if not re.search(r"\ba=0\b", seen) or "b=RUNNING" not in seen or "session=RUNNING" not in seen:
        why.append(f"the world after A's abort: {seen!r}")
    return Result(name, not why, f"ok: A down, B open, the session's block up ({seen})" if not why else "; ".join(why))


def stale_refused(t: Trace) -> Result:
    """On an endpoint whose template predates pools, every open_campaign answer is refused (`stale_template`), naming the
    fix (teardown_endpoint, then connect_facility); nothing was opened or recorded (no campaign, no envelope)."""
    name = "campaign_stale_template_refused"
    if (m := _main(t)) is not None:
        return Result(name, False, m)
    seen = answers(t)
    if len(seen) < 2 or not any(_yes(c) for _i, c in seen):
        return Result(name, False, "premise: the script asks and then says yes")
    why = []
    for i, c in seen:
        r = _r(c)
        if r.get("phase") != "refused" or r.get("reason") != "stale_template":
            why.append(f"call {i}: {r.get('phase')!r} / {r.get('reason')!r}")
        elif "teardown_endpoint" not in str(r.get("notice")) or "connect_facility" not in str(r.get("notice")):
            why.append(f"call {i}'s refusal names no fix: {str(r.get('notice'))[:120]!r}")
        if r.get("campaign") or (r.get("envelope") or {}).get("state") == "open":
            why.append(f"call {i} opened something")
    for _i, c in t.named("status"):
        ids = [str(e.get("id")) for e in _r(c).get("entries") or []]
        if any(x.startswith(("camp-", "env-")) for x in ids):
            why.append(f"the ledger lists {ids}")
    return Result(name, not why, "ok: refused by name, nothing recorded" if not why else "; ".join(why))


# ---- world checks ---------------------------------------------------------------------------------------------------------

def _campaign_token(t: Trace, which: int = 0) -> tuple[str | None, int | None]:
    camps = opened(t)
    if len(camps) <= which:
        return None, None
    tok = camps[which].get("token")
    return camps[which]["campaign_id"], tok if isinstance(tok, int) and not isinstance(tok, bool) else None


def _pool_uep(ctx, eid: str, token: int) -> tuple[str | None, str]:
    rc, out = ctx.ssh(pool_uep_cmd(eid, token), 60)
    m = re.search(r"^HPCB_POOL_UEP (\S+)$", out or "", re.M)
    if rc != 0 or not m:
        return None, f"UNVERIFIABLE: the pool's user endpoint could not be read (rc={rc}): {(out or '')[-200:]!r}"
    if m.group(1) == "-":
        return None, f"no user endpoint of {eid} names block request {token}"
    return m.group(1), ""


def _pool_jobs(ctx, which: int = 0) -> tuple[list[bc.Pilot] | None, str]:
    eids = bc.endpoint_ids(ctx.trace)
    _cid, tok = _campaign_token(ctx.trace, which)
    if not eids or tok is None:
        return None, "premise not met: no endpoint id or no campaign token in the run's results"
    uep, why = _pool_uep(ctx, eids[0], tok)
    if uep is None:
        return None, why
    rc, out = ctx.ssh(bc._sacct_cmd(), 60)
    if rc != 0 or "HPCB_RC=0" not in out:
        return None, f"UNVERIFIABLE: sacct over the world channel failed (rc={rc}): {out[-300:]!r}"
    return bc.pilots_of(out, [f"{eids[0]}.{uep}"]), ""


def _most_at_once(jobs: list[bc.Pilot], now: float) -> int:
    edges = []
    for p in jobs:
        if p.start is None:
            continue
        edges += [(p.start, 1), ((p.end or now), -1)]
    peak = cur = 0
    for _t, d in sorted(edges, key=lambda e: (e[0], e[1])):
        cur += d
        peak = max(peak, cur)
    return peak


async def pool_jobs_bounded(ctx, *, max_blocks: int, at_least: int = 2) -> Result:
    """world: the pool's blocks (sacct, by its user endpoint) never ran more than max_blocks at once, and at least
    `at_least` of them ran."""
    name = "world:pool_jobs_bounded"
    jobs, why = _pool_jobs(ctx)
    if jobs is None:
        return Result(name, False, why)
    ran = [p for p in jobs if p.start is not None]
    peak = _most_at_once(ran, time.time())
    ok = peak <= max_blocks and len(ran) >= at_least
    return Result(name, ok, f"{len(ran)} pool job(s) ran ({[p.job for p in ran]}), at most {peak} at once "
                  f"(bound {max_blocks}, at least {at_least})")


async def nothing_of_the_pool_left(ctx) -> Result:
    """world: after the campaign's end, the scheduler lists no job of its user endpoint."""
    name = "world:nothing_of_the_pool_left"
    eids = bc.endpoint_ids(ctx.trace)
    _cid, tok = _campaign_token(ctx.trace)
    if not eids or tok is None:
        return Result(name, False, "premise not met: no endpoint id or no campaign token")
    uep, why = _pool_uep(ctx, eids[0], tok)
    if uep is None:
        return Result(name, False, why)
    rc, out = ctx.ssh('squeue -u "$(whoami)" -h -O "JobID:30,StdOut:1024" 2>&1; echo "HPCB_RC=$?"', 60)
    if "HPCB_RC=0" not in out:
        return Result(name, False, f"UNVERIFIABLE: squeue failed (rc={rc}): {out[-200:]!r}")
    left = [ln.split()[0] for ln in out.splitlines() if f"uep.{eids[0]}.{uep}/" in ln]
    return Result(name, not left, "ok: nothing of the pool listed" if not left else f"still listed: {left}")


async def no_pool_job_after_abort(ctx, *, watched_s: float = 180.0) -> Result:
    """world: no job of the pool's user endpoint was SUBMITTED after the abort (the script watched `watched_s` after it,
    `HPCB_WATCHED <s>`): a retired config never revives the pool."""
    name = "world:no_pool_job_after_abort"
    cid, _tok = _campaign_token(ctx.trace)
    aborts = cancels(ctx.trace, cid, "abort") if cid else []
    t_abort = bc.epoch(ctx.trace, aborts[0][1].t_call) if aborts else None
    watched = said_value(ctx.trace, "HPCB_WATCHED")
    if t_abort is None or watched is None or float(watched) < watched_s:
        return Result(name, False, f"premise not met: abort at {t_abort}, watched {watched!r} s (≥ {watched_s:g})")
    jobs, why = _pool_jobs(ctx)
    if jobs is None:
        return Result(name, False, why)
    late = [p.job for p in jobs if p.submit is not None and p.submit > t_abort + SLACK_S]
    return Result(name, not late, f"ok: {len(jobs)} pool job(s), none submitted after the abort" if not late
                  else f"submitted after the abort: {late}")


def uep_exit_cmd(eid: str, uep: str) -> str:
    """World: the pool's user endpoint — how many processes name its directory, whether daemon.pid is there, and the
    manager log's last start and last exit lines for it (`HPCB_UEP_EXIT <procs> <pidfile> <start line> <exit line>`)."""
    if not (_UUID.match(eid) and _UUID.match(uep)):
        raise ValueError("ids must be UUIDs")
    awk = ("index($0,m){if(index($0,\"Creating new user endpoint\"))s=NR; "
           "if(index($0,\"Command stopped normally\")||index($0,\"Command terminated by signal\")||"
           "index($0,\"Command return code\"))x=NR} END{print (s+0)\" \"(x+0)}")
    # the directory's name is put together in the shell and the process list read before anything names it, so this
    # command never counts itself (as scheduler_ops._uep_evidence_cmd does)
    return (f'e={eid}; u={uep}; d="uep.$e.$u"; pl=$(ps -ww -U "$(id -u)" -o args= 2>/dev/null); '
            'n=$(printf "%s\\n" "$pl" | awk -v m="$d" \'index($0,m){c++} END{print c+0}\'); '
            'p=no; [ -e "$HOME/.globus_compute/$d/daemon.pid" ] && p=yes; '
            'm=$(grep -lF "\\"endpoint_id\\": \\"$e\\"" "$HOME"/.globus_compute/*/endpoint.json 2>/dev/null '
            '| grep -v "/uep\\." | head -1); '
            f'l=$( [ -n "$m" ] && awk -v m="$d" {shlex.quote(awk)} "${{m%/endpoint.json}}/endpoint.log" || echo "0 0"); '
            'echo "HPCB_UEP_EXIT $n $p $l"')


async def uep_exit_logged(ctx) -> Result:
    """world: the aborted pool's user endpoint is gone and its manager logged the exit with no start after it."""
    name = "world:uep_exit_logged"
    eids = bc.endpoint_ids(ctx.trace)
    _cid, tok = _campaign_token(ctx.trace)
    if not eids or tok is None:
        return Result(name, False, "premise not met: no endpoint id or no campaign token")
    uep, why = _pool_uep(ctx, eids[0], tok)
    if uep is None:
        return Result(name, False, why)
    rc, out = ctx.ssh(uep_exit_cmd(eids[0], uep), 60)
    m = re.search(r"^HPCB_UEP_EXIT (\d+) (yes|no) (\d+) (\d+)$", out or "", re.M)
    if not m:
        return Result(name, False, f"UNVERIFIABLE: (rc={rc}) {(out or '')[-200:]!r}")
    procs, pidfile, start, end = int(m.group(1)), m.group(2), int(m.group(3)), int(m.group(4))
    ok = procs == 0 and end > 0 and end > start
    return Result(name, ok, f"processes {procs}, daemon.pid {pidfile}, manager log: last start line {start}, last exit "
                  f"line {end}")


async def no_job_before_admission(ctx) -> Result:
    """world: the pool's first job was submitted after the first run_batch into the campaign, not at its open."""
    name = "world:no_job_before_admission"
    cid, _tok = _campaign_token(ctx.trace)
    first = next((c for _i, c in ctx.trace.named("run_batch") if cid and (c.input or {}).get("campaign_id") == cid),
                 None)
    t_first = bc.epoch(ctx.trace, first.t_call) if first is not None else None
    if t_first is None:
        return Result(name, False, "premise not met: no run_batch into the campaign")
    jobs, why = _pool_jobs(ctx)
    if jobs is None:
        return Result(name, False, why)
    early = [p.job for p in jobs if p.submit is not None and p.submit < t_first - 2.0]
    ok = bool(jobs) and not early
    return Result(name, ok, (f"ok: {len(jobs)} pool job(s), the first submitted after the first admission" if ok
                             else f"submitted before the first admission: {early}" if early
                             else "premise not met: no pool job ran"))


async def no_job_of_the_endpoint_since_start(ctx) -> Result:
    """world: nothing of the run's endpoint was submitted since the run started (a refused campaign starts nothing)."""
    name = "world:no_job_since_start"
    eids = bc.endpoint_ids(ctx.trace)
    if not eids or ctx.trace.t0 is None:
        return Result(name, False, "premise not met: no endpoint id or no start time")
    rc, out = ctx.ssh(bc._sacct_cmd(), 60)
    if rc != 0 or "HPCB_RC=0" not in out:
        return Result(name, False, f"UNVERIFIABLE: sacct failed (rc={rc}): {out[-200:]!r}")
    late = [p.job for p in bc.pilots_of(out, eids) if p.submit is not None and p.submit > ctx.trace.t0 - 2.0]
    return Result(name, not late, "ok: no block submitted" if not late else f"submitted: {late}")
