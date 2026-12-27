"""status() with no id: one page of what the ledger holds — every batch, job, envelope, campaign and swarm, whichever
session recorded it. A READ: nothing is ticked, admitted, collected or leased, so a listing never starts work, and a
record that looks abandoned is said to be (`stale`), never changed. `reach` names the open work an earlier session
left with the same page."""
from __future__ import annotations

import json
import time
from typing import Any

from . import envs, ledger_session
from .context import AppCtx
from .governance import envelope_spend, is_block_budget
from .ledger import HOLDING, JOB_LIVE, Ledger, LedgerError, Owner
from .models import BatchStatus, LedgerEntry
from .sched_channel import iso_utc

LIST_MAX = 200                 # entries in one listing page
PREVIEW_CHARS = 60             # a command's preview
STALE_READING_S = 3600.0       # an active job or envelope whose meter reading is older than this is said to be stale
_ACTIVE_ENVELOPE = ("open", "exhausted", "draining")


def _ago(secs: float) -> str:
    s = max(0, int(secs))
    return (f"{s // 86400} d" if s >= 86400 else f"{s // 3600} h" if s >= 3600 else f"{s // 60} min" if s >= 60
            else f"{s} s")


def _preview(text: Any) -> str | None:
    line = " ".join(str(text or "").split())
    return (line if len(line) <= PREVIEW_CHARS else line[:PREVIEW_CHARS - 1] + "…") or None


def _batch_stale(app: AppCtx, led: Ledger, b: dict[str, Any], now: float) -> str | None:
    """Why an active batch looks abandoned, from the ledger alone: its server is gone (the lease's pid dead, its
    heartbeat stale), or its block's config was retired (a stop or a reap). Never acted on here."""
    if any(b["id"] in view.batches for view in app.views()):
        return None   # this server runs it
    why = []
    beat = float(b.get("heartbeat") or 0.0)
    holder = Owner(str(b.get("owner_host") or ""), int(b.get("owner_pid") or 0), b.get("owner_start"))
    if now - beat > led.lease_stale_s and not led.holder_alive(holder):
        why.append(f"its server ({holder}) is gone, last heard from {_ago(now - beat)} ago")
    if b.get("endpoint_id") and b.get("uec_hash") and (r := led.retired(str(b["endpoint_id"]), str(b["uec_hash"]))):
        why.append(f"the block it ran on is gone (its config was retired: {r})")
    return "; ".join(why) or None


def _reading_stale(read_at: Any, now: float) -> str | None:
    if read_at is None:
        return "never read by the meter"
    age = now - float(read_at)
    return f"the meter last read it {_ago(age)} ago" if age > STALE_READING_S else None


def unread(exc: LedgerError) -> BatchStatus:
    return BatchStatus(phase="refused", reason=str(exc), notice=f"Nothing was recorded or started: {exc}")


def listing(app: AppCtx, *, offset: int = 0, limit: int = 50, facility: str | None = None,
            active_only: bool = False, blocks: bool = True, swarms: frozenset[str] | None = None) -> BatchStatus:
    """status() with no id: every batch, Jobs-mode job, envelope, campaign and swarm (an open or closing one active,
    its nodes counted by state, its job and envelope named) in the ledger, active first, then newest first —
    one page of at most LIST_MAX. A READ of the ledger: nothing is ticked, admitted, collected or leased, so a listing
    never starts work, and a record that looks abandoned is said to be (`stale`), never changed. `blocks` False: without
    the compute blocks' reservations and the budgets their yeses opened (hpc_bridge.reach, which names the rest).
    `swarms`: a swarm's worker asks, and these are all it is shown, or told the number of (`waits._own`)."""
    try:
        led = ledger_session.ledger_of(app)
    except LedgerError as exc:
        return unread(exc)
    now = time.time()
    out: list[tuple[float, LedgerEntry]] = []
    for b in led.batches():
        c = led.counts(b["id"])
        held = sum(c.get(s, 0) for s in HOLDING)
        active = b["state"] not in ("done", "cancelled") or held > 0
        counts = {"done": c.get("done", 0), "failed": c.get("failed", 0), "cancelled": c.get("cancelled", 0),
                  "in_flight": held}
        if c.get("lost"):
            counts["lost"] = c["lost"]
        out.append((float(b["created_at"]), LedgerEntry(
            id=b["id"], kind="batch", facility=b.get("facility"), state=str(b["state"]), active=active,
            created_at=iso_utc(float(b["created_at"])) or "", tasks=sum(c.values()), counts=counts,
            command=_preview(b.get("command")), stale=_batch_stale(app, led, b, now) if active else None,
            env=envs.label(envs.record_of(b)))))
    envelopes = {e["id"]: e for e in led.envelopes()}
    for e in envelopes.values():
        if is_block_budget(e) and not blocks:
            continue
        active = e["state"] in _ACTIVE_ENVELOPE
        why = [w for w in (   # (a block budget is settled by its session's clock and the next stop or yes: never stale)
            f"its deadline passed {_ago(now - float(e['deadline']))} ago" if float(e["deadline"]) < now else None,
            _reading_stale(e.get("metered_at"), now)) if w] if active and not is_block_budget(e) else []
        # status(id)'s own figures, from its job rows — never the columns only an envelope tick writes (a swarm's
        # envelope is never ticked: its listing read "spent 0.0" after its job charged 2.6, the Aurora S3 run)
        spent, committed = envelope_spend(app, e)
        out.append((float(e["created_at"]), LedgerEntry(
            id=e["id"], kind="envelope", facility=e.get("facility"), state=str(e["state"]), active=active,
            created_at=iso_utc(float(e["created_at"])) or "", spent=spent, committed=committed, cap=float(e["cap"]),
            unit=e.get("unit"), stale="; ".join(why) or None,
            command=_preview("budget for a session's compute blocks only") if is_block_budget(e) else None)))
    # a closed campaign a block of whose can still bill is not over for the reader (`live_work.read`)
    up = {j["campaign_job"] for j in led.jobs(states=JOB_LIVE) if j.get("source") == "campaign_block"}
    for cp in led.campaigns():
        cc = led.campaign_counts(cp["id"])
        held_c = sum(cc.get(k, 0) for k in HOLDING)
        out.append((float(cp["created_at"]), LedgerEntry(
            id=cp["id"], kind="campaign", facility=cp.get("facility"), state=str(cp["state"]),
            active=cp["state"] != "closed" or cp.get("job_id") in up,
            created_at=iso_utc(float(cp["created_at"])) or "", tasks=sum(cc.values()),
            counts={"done": cc.get("done", 0), "failed": cc.get("failed", 0), "cancelled": cc.get("cancelled", 0),
                    "in_flight": held_c},
            command=_preview(f"up to {cp['max_blocks']} block(s), envelope {cp.get('envelope_id')}"))))
    for sw in led.swarms():   # a swarm beside its job and envelope: its nodes by state, its job and envelope named
        nodes = led.swarm_nodes(sw["id"])
        try:
            terms = json.loads(sw.get("terms") or "{}")
        except (TypeError, ValueError):
            terms = {}
        job = sw.get("job_id") if sw.get("job_id") not in (None, "submitting") else None
        out.append((float(sw["created_at"]), LedgerEntry(
            id=sw["id"], kind="swarm", facility=sw.get("facility"), state=str(sw["state"]),
            active=sw["state"] in ("open", "closing"), created_at=iso_utc(float(sw["created_at"])) or "",
            tasks=len(nodes) or terms.get("nodes_per_job"),
            counts={s: sum(1 for n in nodes if n["state"] == s) for s in sorted({str(n["state"]) for n in nodes})},
            command=_preview(", ".join(w for w in (
                f"job {job}" if job else None,
                f"envelope {sw['envelope_id']}" if sw.get("envelope_id") else None,
                f"{terms.get('agents')} agent(s)" if terms.get("agents") else None,
                f"queue {terms['queue']}" if terms.get("queue") else None) if w)))))
    for j in led.jobs():
        block = j.get("source") == "pool_block"
        # a campaign's reservation and its pool's blocks: listed as their campaign
        if j.get("source") in ("campaign", "campaign_block") or (block and not blocks):
            continue
        active = j["state"] in JOB_LIVE
        what = [str(j.get("source") or "submit_job")]   # the ledger keeps a job's script, not its command
        if j.get("array_spec"):
            what.append(f"array {j['array_spec']}")
        if j.get("partition"):
            what.append(f"partition {j['partition']}")
        out.append((float(j["created_at"]), LedgerEntry(
            id=j["id"], kind="job", facility=(envelopes.get(j["envelope_id"]) or {}).get("facility"),
            state=str(j.get("sched_state") or j["state"]), active=active,
            created_at=iso_utc(float(j["created_at"])) or "",
            tasks=int(j.get("tasks") or 1), counts=json.loads(j.get("array_counts") or "{}"),
            command=_preview(", ".join(what)),
            stale=_reading_stale(j.get("metered_at"), now) if active and not block else None,
            env=envs.label(envs.record_of(j)))))
    rows = [e for _at, e in sorted(out, key=lambda x: (not x[1].active, -x[0]))
            if (facility is None or e.facility == facility) and (e.active or not active_only)
            and (swarms is None or e.id in swarms)]
    limit = max(1, min(int(limit or 50), LIST_MAX))
    offset = max(0, int(offset or 0))
    page = rows[offset:offset + limit]
    nxt = offset + len(page) if offset + len(page) < len(rows) else None
    stale = [e for e in rows if e.stale]
    text = (f"The ledger holds {len(rows)} record(s)" + (f" on {facility}" if facility else "")
            + f", {sum(e.active for e in rows)} active (listed first, then newest first); this page shows "
            + (f"{offset + 1}–{offset + len(page)}" if page else "none") + "."
            + (f" More with status(offset={nxt})." if nxt is not None else ""))
    if swarms is not None:
        text = ("Until its swarm has closed, a worker is shown its own swarm and nothing else: "
                f"{len(rows)} record(s) here"
                + (f" on {facility}" if facility else "") + ". Ask its coordinator about the rest.")
    if stale:
        text += (" Active but stale (nothing was changed by listing them): "
                 + "; ".join(f"{e.id} — {e.stale}" for e in stale[:5]) + ("…" if len(stale) > 5 else "")
                 + ". status('<id>') reads one again (a batch whose server is gone is taken over: it collects what "
                   "finished and asks before sending anything more); cancel('<id>') ends it.")
    return BatchStatus(kind="list", phase="listed", entries=page, total=len(rows), offset=offset, next_offset=nxt,
                       notice=text)
