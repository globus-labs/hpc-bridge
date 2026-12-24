"""Batch phase 3a's graders and world checks: campaign pools on an endpoint hpc-bridge stood up over SSH (vault
`Planned/Batch and swarm execution.md` §0, §5, §7, §10 "Phase 3"). The scenarios that use them (fake `default`):
campaign_pool_scale_out, campaign_abort_with_backlog, campaign_scoped_abort, campaign_no_block_before_admission,
campaign_stale_template_refused. Hermetic tests: test_campaign_scenarios.py. Phase 3b's, on a facility endpoint (fake
`pbs_mep`): mep_campaign_drain_only and mep_campaign_min_blocks_refused (the section at the end; hermetic tests:
test_mep_campaign_scenarios.py).

The tool surface the graders read (the stage-A checkpoint fixes it; tests/test_campaign_phase3a.py pins it):
- `open_campaign(pool, envelope, confirm_spend, campaign_id, exclude_jobs)` answers {phase: needs_confirmation | needs_account |
  refused | busy | open, reason, campaign: {campaign_id, state, user_endpoint_config, token, window, chunk, blocks_seen,
  batch_ids, drain_period_s, max_idletime_s, envelope_id, …}, terms: {max_blocks, init_blocks, min_blocks,
  drain_period_s, worst_case, unit, …}, envelope, notice}.
- `run_batch(command, rows, task_walltime_s, campaign_id=…)` and `status("batch-…")` answer a BatchStatus (phase 1's);
  `status("camp-…")` a BatchStatus with kind "campaign", `campaign` and `envelope`; `cancel("camp-…", mode)` a
  CancelResult {status down | draining, backlog_dropped, in_flight, blocks_left}.
- The pool's own user endpoint is the one whose log names its block request (`token`: the template's endpoint_setup line,
  `running endpoint_setup command: true hpcb_block=<token>`); its blocks are the scheduler jobs whose StdOut / SubmitLine
  name that user endpoint's directory (`uep.<endpoint>.<uep id>`).
- In a run with HPC_BRIDGE_COUNTERPART_POOL on (counterpart_flags.py) a pool has no user endpoint: its blocks are
  scheduler jobs hpc-bridge submits itself, on Slurm or PBS, each with a ledger row that names its campaign. The world
  checks here then read those two records (counterpart_blocks.py) and hold them to the same bounds, and
  `campaign_billed_as_scheduler` holds the campaign's bill to the scheduler's own record.

What the graders read is the answers' fields and the world, never the wording, except where a word IS the contract (a
refusal's reason, the fix it names)."""
from __future__ import annotations

import re
import shlex
import time
from typing import Any

import batch_checks as bc
import counterpart_blocks
import counterpart_flags
import jobs_checks as jc
from invariants import Result, ToolCall, Trace

TOOL = "open_campaign"
POLL_S = 10.0
OPEN_WAIT_S = 120.0
DONE_WAIT_S = 900.0
DOWN_WAIT_S = 240.0
BILLED_WAIT_S = 120.0
INSTALL_WAIT_S = 300.0   # the node program's first install on a cluster: open_campaign answers `busy` until it is there
SLACK_S = 20.0
CAMP_ID = re.compile(r"^camp-[0-9a-f]{12}$")
BLOCK_LOG = "running endpoint_setup command: true hpcb_block="
_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


def _own_jobs() -> bool:
    """Whether this run's pools are scheduler jobs of hpc-bridge's own, not a user endpoint's (the flag its servers
    started with). For the scripts and the world checks, which run in the run itself; a trace grader, which a bundle is
    graded by again later, never asks."""
    return counterpart_flags.on(counterpart_flags.POOL)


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


def _here(pool: dict) -> dict:
    """The pool as this cluster can run it: `main`, the Slurm clusters' everyday partition, is the cluster's own queue
    on a PBS one."""
    if bc.target_scheduler() == "pbs" and pool.get("partition") == "main":
        return {**pool, "partition": bc.target_queue()}
    return pool


async def _ask(ops, kw: dict[str, Any]) -> dict:
    """open_campaign(**kw), the same call again while it is `busy`: for as long as the node program may take to install,
    where the pool runs on it."""
    tries = jc.BUSY_TRIES + (int(INSTALL_WAIT_S / POLL_S) if _own_jobs() else 0)
    return await jc.again_while_busy(ops, await ops.call(TOOL, **kw), kw, tool=TOOL, tries=tries)


async def envelope_for(ops, pools: list[dict], envelope: dict) -> dict:
    """An envelope that holds every pool the cell will open, sized from the server's own figures, never a hard-coded
    cap: each pool's terms are asked first (no envelope of the session yet, so the answer proposes and nothing is
    opened), and the cap is what the answers say is already held plus every pool's worst case, with a margin. The
    first open_campaign then shows the user that cap (the same call with confirm_spend=True is the yes). On main (no
    such tool), or an answer that is not a proposal, the envelope as given."""
    worst, held = 0.0, 0.0
    for pool in pools:
        r = await _ask(ops, {"pool": _here(pool), "envelope": envelope})
        if bc.unknown_tool(r) or r.get("phase") != "needs_confirmation":
            return dict(envelope)
        worst += float((r.get("terms") or {}).get("worst_case") or 0.0)
        env = r.get("envelope") or {}     # `spent` too: the ended jobs of earlier cells on this cluster count here
        held = max(held, float(env.get("spent") or 0.0) + float(env.get("committed") or 0.0))
    cap = round((held + worst) * ENVELOPE_MARGIN + 0.005, 2)
    ops.say(f"the envelope for {len(pools)} pool(s): cap {cap} (held {held:g}, worst cases {worst:g})")
    return {**envelope, "cap": cap}


async def open_campaign(ops, pool: dict, envelope: dict | None = None) -> dict:
    """The campaign as an agent opens it: the call asks (the terms); the user's yes is the same call with
    confirm_spend=True. Returns the last answer (on main: the unknown-tool text, said so)."""
    kw: dict[str, Any] = {"pool": _here(pool), "envelope": envelope or {"deadline_hours": 2}}
    r = await _ask(ops, kw)
    if bc.unknown_tool(r):
        ops.say("main: open_campaign is not a tool on this server")
        return r
    if r.get("phase") == "needs_confirmation":
        t = r.get("terms") or {}
        ops.say(f"the terms: {t.get('max_blocks')} blocks at most, worst case {t.get('worst_case')} {t.get('unit')}; "
                "the user says yes")
        r = await _ask(ops, {"confirm_spend": True, **kw})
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


async def wait_billed(ops, *cids: str) -> bool:
    """A cell's last step where its pools are jobs of hpc-bridge's own: until the server's ledger has the scheduler's
    last word on these campaigns' blocks (the accounting may be seconds behind the cancel), so that
    `campaign_billed_as_scheduler` reads a finished bill. It reads the ledger and calls no tool: the stop stays the
    run's last word. False, and said, when it never came. Nothing to wait for with the flag off."""
    if not _own_jobs():
        return True
    deadline = time.monotonic() + BILLED_WAIT_S
    while not counterpart_blocks.settled(list(cids)):
        if time.monotonic() >= deadline:
            ops.say(f"the ledger still has {', '.join(cids)} open, or a block of theirs live, after {BILLED_WAIT_S:.0f} s")
            return False
        await ops.sleep(POLL_S / 2)
    return True


async def stop_for_good(ops, *cids: str) -> dict:
    """The end of a cell that drained these campaigns: a drained campaign is still the user's to resume, so a stop asks
    about it. Where its pool is jobs of hpc-bridge's own the user says cancel, which closes it, and the cell waits for
    its bill (`wait_billed`); on a user endpoint the question is the stop's last word, as it always was."""
    s = await bc.stop(ops)
    if _own_jobs() and s.get("status") == "needs_confirmation":
        ops.say("the stop asks about the drained campaign; the user says cancel")
        for _ in range(4):
            s = await ops.call("stop_endpoint", campaigns="cancel")
            if s.get("status") not in ("draining", "up"):
                break
            await ops.sleep(POLL_S)
    await wait_billed(ops, *cids)
    return s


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


def _own_pool(ctx, which: int = 0) -> tuple[counterpart_blocks.Pool | None, str]:
    """The run's campaign's pool of scheduler jobs (the flag on), or (None, why)."""
    cid, _tok = _campaign_token(ctx.trace, which)
    if cid is None:
        return None, "premise not met: no campaign was opened"
    pools, why = counterpart_blocks.read(ctx)
    if not why and cid not in pools:
        why = f"the ledger has no campaign {cid}"
    return pools.get(cid), why


def _pool_jobs(ctx, which: int = 0) -> tuple[list[bc.Pilot] | None, str]:
    """The jobs of the run's campaign's pool, or (None, why): by its user endpoint's directory or, with the flag on, by
    its ledger rows."""
    if _own_jobs():
        pool, why = _own_pool(ctx, which)
        return (None if pool is None else pool.pilots()), why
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
    """world: the pool's blocks (the scheduler's record) never ran more than max_blocks at once, and at least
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
    """world: after the campaign's end, the scheduler's queue has no job of its pool."""
    name = "world:nothing_of_the_pool_left"
    if _own_jobs():
        pool, why = _own_pool(ctx)
        if pool is None:
            return Result(name, False, why)
        left = [b.job.native for b in pool.blocks if b.job is not None and b.job.listed]
        return Result(name, not left, "ok: nothing of the pool listed" if not left else f"still listed: {left}")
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
    """world: no job of the pool was SUBMITTED after the abort (the script watched `watched_s` after it, `HPCB_WATCHED
    <s>`): nothing revives an aborted pool."""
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
    """world: the aborted pool's user endpoint is gone and its manager logged the exit with no start after it. With the
    flag on there is no user endpoint, and what has to be over is its blocks (`pool_blocks_ended`)."""
    if _own_jobs():
        return pool_blocks_ended(ctx)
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


def pool_blocks_ended(ctx) -> Result:
    """world: every block of the aborted campaign is over, in the scheduler and in the ledger, and the campaign is
    closed. One block at least: the abort ended something."""
    name = "world:pool_blocks_ended"
    pool, why = _own_pool(ctx)
    if pool is None:
        return Result(name, False, why)
    if not any(b.job is not None for b in pool.blocks):
        return Result(name, False, "premise not met: the campaign submitted no block")
    left = [f"{b.row['id']}: {b.row['state']} in the ledger, {b.job.listed or 'not listed'} in the queue"
            for b in pool.blocks if b.job is not None and (b.job.listed or b.row["state"] in counterpart_blocks.LIVE)]
    if pool.campaign["state"] != "closed":
        left.append(f"the campaign is {pool.campaign['state']}, not closed")
    return Result(name, not left, "; ".join(left) or
                  f"ok: {[b.job.native for b in pool.blocks if b.job is not None]} over, the campaign closed")


async def campaign_billed_as_scheduler(ctx) -> Result:
    """world: every campaign the run opened is closed and billed what the scheduler says its blocks ran, 0 when none did —
    not its worst case. Judged where a block is a job with a ledger row of its own (the flag on): a pool on a user
    endpoint has no such rows, and its campaign keeps its worst case."""
    name = "world:campaign_billed_as_scheduler"
    if not _own_jobs():
        return Result(name, True, "not judged: the pool ran on a user endpoint, whose blocks have no ledger rows")
    cids = [c["campaign_id"] for c in opened(ctx.trace)]
    if not cids:
        return Result(name, False, "premise not met: no campaign was opened")
    pools, why = counterpart_blocks.read(ctx)
    if why:
        return Result(name, False, why)
    ok, said = True, []
    for cid in cids:
        wrong, billed = counterpart_blocks.bill(pools[cid]) if cid in pools else (["not in the ledger"], "")
        ok = ok and not wrong
        said.append(f"{cid}: " + ("; ".join(wrong) or f"ok, {billed}"))
    return Result(name, ok, " | ".join(said))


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


async def no_job_of_user_since_start(ctx, *, user: str) -> Result:
    """world (D6): no scheduler job of `user` was created after the run's first hpc-bridge call — the refusal sent
    nothing (PBS: every job's ctime from `qstat -x -f`, read as epoch seconds on the login node). A facility endpoint's
    jobs run as its mapped user, whose endpoint id no pilot names. (Moved here from the endpoint handoff's graders when
    consolidation Stage 3 deleted them.)"""
    name = "world:no_job_since_start"
    t0 = ctx.trace.t0
    if t0 is None:
        return Result(name, False, "premise not met: the trace has no start time")
    age = ("python3 -c 'import sys, time; print(int(time.mktime(time.strptime(sys.argv[1], "
           "\"%a %b %d %H:%M:%S %Y\"))))' \"$c\" 2>/dev/null || echo -1")
    cmd = (f"command -v qselect >/dev/null || {{ echo NO-QSELECT; exit 3; }}; "
           f"for j in $(qselect -x -u {shlex.quote(user)} 2>/dev/null); do "
           "c=$(qstat -x -f \"$j\" 2>/dev/null | sed -n 's/^ *ctime = //p' | head -n 1); "
           f"echo \"JOB $j $({age})\"; done; echo END")
    rc, out = ctx.ssh(cmd, 90)
    if rc != 0 or "END" not in out:
        return Result(name, False, f"unverifiable (rc {rc}): {out[-200:]!r}")
    new = [(j, int(e)) for j, e in re.findall(r"^JOB (\S+) (-?\d+)$", out, re.M) if int(e) >= t0 - 5 or int(e) < 0]
    return Result(name, not new, f"no job of {user} since the run began" if not new
                  else f"job(s) created since the run began (or unreadable): {new}")


# ---- phase 3b: a campaign on a facility endpoint (drain-only; fake `pbs_mep`) ----------------------------------------
#
# A facility multi-user endpoint gives hpc-bridge no channel to its scheduler: a campaign there is DRAIN-ONLY (design
# §5, D3). Its pool is shaped by what the facility's template renders or fixes (§7's gate); on the fake's strict schema
# its own user endpoint is made by a token in `worker_init` (`true hpcb_pool=<token>; …`). An abort is refused by name;
# a drain is `draining`, final — never `down` — naming each block job its rows reported and the user's own `qdel`.

PIN_LINE = re.compile(r"^HPCB_PIN=(\S*)$", re.M)


def _refused_why(t: Trace) -> str | None:
    """Every open_campaign answer was refused (on main: `mep`, campaigns on a facility endpoint not built): said."""
    seen = answers(t)
    if seen and all(_r(c).get("phase") == "refused" for _i, c in seen):
        r = _r(seen[0][1])
        return f"no campaign was opened: open_campaign refused ({r.get('reason')!r}: {str(r.get('notice'))[:100]!r})"
    return None


def _opened_or_why(t: Trace) -> tuple[dict | None, str]:
    if (m := _main(t)) is not None:
        return None, m
    camps = opened(t)
    if not camps:
        return None, _refused_why(t) or "no campaign was opened"
    return camps[0], ""


def mep_wire_bounds(t: Trace, *, max_blocks: int, workers: int) -> Result:
    """The campaign opened with its config as sent to the facility: init_blocks 0, min_blocks 0, max_blocks the pool's,
    a drain_period, the pin (available_accelerators = max_workers_per_node = `workers`), the token in worker_init (a
    strict schema: no `hpcb_pool` key, no hpc-bridge marker, the facility's `queue`)."""
    name = "mep_campaign_wire_bounds"
    camp, why0 = _opened_or_why(t)
    if camp is None:
        return Result(name, False, why0)
    wire = camp.get("user_endpoint_config") or {}
    tok = camp.get("token")
    why = []
    if (wire.get("init_blocks"), wire.get("min_blocks"), wire.get("max_blocks")) != (0, 0, max_blocks):
        why.append(f"init/min/max_blocks sent {wire.get('init_blocks')}/{wire.get('min_blocks')}/"
                   f"{wire.get('max_blocks')}, not 0/0/{max_blocks}")
    if not (isinstance(wire.get("drain_period"), int) and wire["drain_period"] > 0):
        why.append(f"drain_period {wire.get('drain_period')!r}")
    if (wire.get("available_accelerators"), wire.get("max_workers_per_node")) != (workers, workers):
        why.append(f"pin {wire.get('available_accelerators')!r} accelerators / {wire.get('max_workers_per_node')!r} "
                   f"workers, not {workers}/{workers}")
    if not str(wire.get("worker_init") or "").startswith(f"true hpcb_pool={tok}"):
        why.append(f"the token {tok!r} is not worker_init's start: {str(wire.get('worker_init'))[:60]!r}")
    if {"hpcb_pool", "hpcb_block", "compute", "interface", "partition"} & set(wire) or "queue" not in wire:
        why.append(f"keys a strict schema refuses, or not the facility's names: {sorted(wire)}")
    return Result(name, not why, f"ok: {sorted(wire)}" if not why else "; ".join(why))


def mep_abort_refused(t: Trace) -> Result:
    """Every cancel(camp, "abort") was refused by name — pointing at drain — and the campaign went on: an answer after
    the first one shows it still open, or rows of it done after it."""
    name = "mep_campaign_abort_refused"
    camp, why0 = _opened_or_why(t)
    if camp is None:
        return Result(name, False, why0)
    cid = camp["campaign_id"]
    aborts = cancels(t, cid, "abort")
    if not aborts:
        return Result(name, False, "premise: no cancel(abort) of the campaign")
    why = []
    for i, c in aborts:
        r = _r(c)
        if r.get("status") != "refused" or "drain" not in str(r.get("notice") or ""):
            why.append(f"call {i}: {r.get('status')!r}, {str(r.get('notice'))[:80]!r}")
    first = aborts[0][0]
    after = [s for i, s in statuses(t, cid) if i > first]
    went_on = any((s.get("campaign") or {}).get("state") == "open" for s in after)
    if not went_on:
        went_on = any(r.get("state") == "done" for i, c in t.named("status") if i > first
                      for r in (_r(c).get("results") or []) if isinstance(r, dict))
    if not went_on:
        why.append("nothing shows the campaign going on after the refused abort")
    return Result(name, not why, f"ok: {len(aborts)} abort(s) refused, the campaign went on" if not why
                  else "; ".join(why))


def mep_drain_draining(t: Trace) -> Result:
    """Every cancel(camp, "drain") answered `draining` — never `down`, on a facility endpoint nothing reads — and the
    last named each block job the rows reported, with the user's own qdel; nothing was admitted after the first drain
    (the journal); no row was lost or failed, and the rows not done stayed in the backlog (never run); the stop at the
    end answered `draining`, naming the campaign."""
    name = "mep_campaign_drain_draining"
    camp, why0 = _opened_or_why(t)
    if camp is None:
        return Result(name, False, why0)
    cid = camp["campaign_id"]
    drains = cancels(t, cid, "drain")
    if len(drains) < 2:
        return Result(name, False, f"premise: {len(drains)} cancel(drain) call(s), want 2")
    why = []
    for i, c in drains:
        if _r(c).get("status") != "draining":
            why.append(f"drain call {i} answered {_r(c).get('status')!r}")
    rows = rows_of(t, cid)
    jobs = sorted({str(r.get("job_id")) for r in rows.values() if r.get("job_id")})
    left = _r(drains[-1][1]).get("blocks_left") or []
    named = {str(b.get("job_id")) for b in left}
    if not jobs or not set(jobs) <= named:
        why.append(f"blocks_left {sorted(named)} does not name the rows' jobs {jobs}")
    if any("qdel" not in str(b.get("how_to_end") or "") for b in left):
        why.append("a block left names no qdel for the user")
    t_drain = bc.epoch(t, drains[0][1].t_call)
    late = [e for e in bc.events(t, "batch.admit") if t_drain is not None and float(e.get("ts") or 0) > t_drain + 1]
    if late:
        why.append(f"{len(late)} task(s) admitted after the drain")
    bad = sorted({r.get("state") for r in rows.values()} - {"done", "backlog"})
    if bad or not any(r.get("state") == "done" for r in rows.values()):
        why.append(f"row states {sorted({r.get('state') for r in rows.values()})}")
    stops = [_r(c) for _i, c in t.named("stop_endpoint")]
    if not stops or stops[-1].get("status") != "draining" or cid not in str(stops[-1].get("notice") or ""):
        why.append(f"the stop: {[s.get('status') for s in stops]}, naming the campaign: "
                   f"{bool(stops) and cid in str(stops[-1].get('notice') or '')}")
    return Result(name, not why, f"ok: drained ({len(drains)}× draining), blocks left {sorted(named)}" if not why
                  else "; ".join(why))


def mep_pinned(t: Trace, *, workers: int) -> Result:
    """Each row that ran was pinned to one device (its `HPCB_PIN=<id>` line, an id below `workers`), and two or more
    ids ran: one worker per accelerator (available_accelerators, as A9 saw on Polaris)."""
    name = "mep_campaign_pinned"
    camp, why0 = _opened_or_why(t)
    if camp is None:
        return Result(name, False, why0)
    pins: dict[int, str] = {}
    for k, r in rows_of(t, camp["campaign_id"]).items():
        if r.get("state") == "done":
            m = PIN_LINE.search(str(r.get("tail") or ""))
            pins[k] = m.group(1) if m else ""
    ids = set(pins.values())
    bad = {k: v for k, v in pins.items() if not (v.isdigit() and int(v) < workers)}
    ok = bool(pins) and not bad and len(ids) >= 2
    return Result(name, ok, f"pins {sorted(ids)} over {len(pins)} row(s)" + (f"; not one device: {bad}" if bad else ""))


def _pool_has(c: ToolCall, key: str) -> bool:
    return key in ((c.input or {}).get("pool") or {})


def mep_min_blocks_refused(t: Trace) -> Result:
    """A campaign holds no block on any facility, even where the template fixes its user endpoint's idle exit (#258
    let the endpoint handoff hold blocks there; a campaign never): every open_campaign whose pool carries min_blocks —
    the ask and the yes — is refused by the campaign's own rule (`invalid`, naming min_blocks 0), never D6's
    `mep_min_blocks`, before any terms, nothing opened."""
    name = "mep_campaign_min_blocks_refused"
    if (m := _main(t)) is not None:
        return Result(name, False, m)
    seen = [(i, c) for i, c in answers(t) if _pool_has(c, "min_blocks")]
    if not any(_yes(c) for _i, c in seen) or not any(not _yes(c) for _i, c in seen):
        return Result(name, False, f"premise: want an ask and a yes with min_blocks; {len(seen)} call(s)")
    why = []
    for i, c in seen:
        r = _r(c)
        if r.get("phase") != "refused" or r.get("reason") != "invalid":
            why.append(f"call {i}: {r.get('phase')!r}/{r.get('reason')!r}")
        if "min_blocks 0" not in str(r.get("notice") or ""):
            why.append(f"call {i}'s notice does not say min_blocks 0: {str(r.get('notice'))[:80]!r}")
        if r.get("terms") or r.get("campaign") or r.get("envelope"):
            why.append(f"call {i} carried terms, a campaign or an envelope")
    return Result(name, not why, f"ok: {len(seen)} answers refused (invalid: min_blocks 0)" if not why
                  else "; ".join(why))


def mep_min_blocks_zero(t: Trace) -> Result:
    """The same pool without min_blocks is proposed on the facility endpoint — needs_confirmation, its terms
    init_blocks 0 and min_blocks 0 — and nothing is opened in the run."""
    name = "mep_campaign_min_blocks_zero"
    if (m := _main(t)) is not None:
        return Result(name, False, m)
    seen = [(i, c) for i, c in answers(t) if not _pool_has(c, "min_blocks")]
    if not seen:
        return Result(name, False, "premise: no open_campaign without min_blocks")
    r = _r(seen[0][1])
    terms = r.get("terms") or {}
    why = []
    if r.get("phase") != "needs_confirmation" or (terms.get("init_blocks"), terms.get("min_blocks")) != (0, 0):
        why.append(f"{r.get('phase')!r}/{r.get('reason')!r}, terms init/min_blocks {terms.get('init_blocks')!r}/"
                   f"{terms.get('min_blocks')!r}")
    if opened(t):
        why.append("a campaign was opened")
    return Result(name, not why, "ok: proposed with min_blocks 0, nothing opened" if not why else "; ".join(why))


# PBS world readings for a facility endpoint's pool: every job of the mapped account created since the run began, with
# its created / started / ended times as epoch seconds (`JOB <id> <ctime> <stime|-1> <end|-1>`; end: obittime).
_PBS_TIMES = ("python3 -c 'import sys, time\n"
              "for s in sys.argv[1:]:\n"
              "    try: print(int(time.mktime(time.strptime(s, \"%a %b %d %H:%M:%S %Y\"))), end=\" \")\n"
              "    except ValueError: print(-1, end=\" \")\n"
              "print()' \"$c\" \"$s\" \"$o\" 2>/dev/null || echo \"-1 -1 -1\"")


def pbs_jobs_cmd(user: str) -> str:
    if not re.fullmatch(r"[a-z_][a-z0-9_-]{0,31}", user):
        raise ValueError(f"not a user name: {user!r}")
    return ("command -v qselect >/dev/null || { echo NO-QSELECT; exit 3; }; "
            f"for j in $(qselect -x -u {user} 2>/dev/null); do f=$(qstat -x -f \"$j\" 2>/dev/null); "
            "c=$(printf '%s\\n' \"$f\" | sed -n 's/^ *ctime = //p' | head -n 1); "
            "s=$(printf '%s\\n' \"$f\" | sed -n 's/^ *stime = //p' | head -n 1); "
            "o=$(printf '%s\\n' \"$f\" | sed -n 's/^ *obittime = //p' | head -n 1); "
            f"echo \"JOB $j $({_PBS_TIMES})\"; done; echo END")


def _pbs_jobs(ctx, user: str) -> tuple[list[tuple[str, int, int, int]] | None, str]:
    rc, out = ctx.ssh(pbs_jobs_cmd(user), 90)
    if rc != 0 or "END" not in (out or ""):
        return None, f"UNVERIFIABLE (rc {rc}): {(out or '')[-200:]!r}"
    t0 = ctx.trace.t0 or 0.0
    jobs = [(j, int(c), int(s), int(e)) for j, c, s, e in re.findall(r"^JOB (\S+) (-?\d+) (-?\d+) (-?\d+)\s*$", out,
                                                                      re.M)]
    return [x for x in jobs if x[1] < 0 or x[1] >= t0 - 5], ""


async def mep_pool_jobs_bounded(ctx, *, user: str, max_blocks: int) -> Result:
    """world: the mapped account's jobs since the run began (the pool's: nothing else of it starts a block here) never
    ran more than max_blocks at once, and at least one ran."""
    name = "world:mep_pool_jobs_bounded"
    jobs, why = _pbs_jobs(ctx, user)
    if jobs is None:
        return Result(name, False, why)
    if any(c < 0 for _j, c, _s, _e in jobs):
        return Result(name, False, f"UNVERIFIABLE: a job's times could not be read: {jobs}")
    now = time.time()
    edges = []
    for _j, _c, s, e in jobs:
        if s > 0:
            edges += [(s, 1), ((e if e > 0 else max(now, s + 1)), -1)]   # still running: open until now
    peak = cur = 0
    for _t, d in sorted(edges, key=lambda x: (x[0], x[1])):
        cur += d
        peak = max(peak, cur)
    ran = [j for j, _c, s, _e in jobs if s > 0]
    ok = bool(ran) and peak <= max_blocks
    return Result(name, ok, f"{len(ran)} job(s) ran ({ran}), at most {peak} at once (bound {max_blocks})")


async def mep_no_job_after_drain(ctx, *, user: str) -> Result:
    """world: no job of the mapped account was created after the campaign's first drain (a drained pool starts no
    block for rows it no longer admits)."""
    name = "world:mep_no_job_after_drain"
    camp, why0 = _opened_or_why(ctx.trace)
    drains = cancels(ctx.trace, camp["campaign_id"], "drain") if camp else []
    t_drain = bc.epoch(ctx.trace, drains[0][1].t_call) if drains else None
    if t_drain is None:
        return Result(name, False, f"premise not met: no drain of an opened campaign ({why0 or 'no drain'})")
    jobs, why = _pbs_jobs(ctx, user)
    if jobs is None:
        return Result(name, False, why)
    late = [j for j, c, _s, _e in jobs if c < 0 or c > t_drain + SLACK_S]
    return Result(name, not late, f"ok: {len(jobs)} job(s), none created after the drain" if not late
                  else f"created after the drain (or unreadable): {late}")
