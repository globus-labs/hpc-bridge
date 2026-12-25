"""Billed blocks an EARLIER hpc-bridge server process started: recorded, checked, named, reused, released.

Each chat session typically runs a fresh server process against the same state directory, so a restart is the normal
case between sessions — and what a process knows of its blocks (its shape runtimes, `left_blocks`, `ssh_left`) ends
with it. A block it confirmed runs on and bills until it idle-releases or its walltime ends. Free agent chains on the
fake cluster (2026-11) showed what that cost: a new session's connect said "Nothing is started or billed yet" while
job 40 ran; its yes added a second block (40+41, 9+10, 25+26); its stop before any connect said `down`, "no endpoint
was up", and released nothing — only a stop after a connect released both, its release reading every block of the
endpoint by the `uep.<eid>` marker.

So every billed block request is RECORDED in the ledger (`Ledger.record_block`, the `block` table) when its spend is
confirmed, before its check is sent (`record_request`), with its scheduler job once a check reports it (`record_up`).
A later process:
- reads the records of the endpoint it binds and checks them against the scheduler (`verify`: the endpoint's own
  pilots by its marker, through the free login endpoint — at connect, and before a spend question or a billed start):
  a record whose job is gone is closed quietly; what is still there is named, never "Nothing is started or billed yet".
- finds a block that is a node job (hpc_bridge.counterpart_driver) by the ledger row of its job, on the record: the
  scheduler's word on that job is read with it, and a yes on its terms goes on with that job.
- reuses one on the same terms (`reuse_for` / `adopt`): a yes whose block config would be the recorded one (the hash of
  the config it would send) takes that block request, so its check lands on that block — no second block.
- asks before a second one (`must_ask`): a yes while such a block bills, on other terms or one it cannot reuse (held,
  unverified), and that no spend question of this process named, answers `needs_confirmation` naming it.
- with no endpoint bound, a stop reaches each recorded endpoint again (`stop_cold`: the facility from the recorded
  catalog entry, a scratch context, the stop every bound SSH endpoint gets) and is `down` only once that stop is. A
  facility multi-user endpoint is named from its record (no scheduler channel there), never claimed stopped.
Ownership: only this hpc-bridge's records (the ledger is this machine's local disk), and only a server that is gone —
or this one: a block of another server still running is that session's, never reused or released from a cold process
(its own stop releases it; a stop of a session bound to the same endpoint releases every block there, as it always
has). The release itself is every stop's: by the endpoint's own marker, never a job hpc-bridge did not start.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import math
import os
import re
import shutil
import subprocess
import sys
import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, NamedTuple

from . import binding, config, meter, resources, scheduler_ops
from .catalog.entry import CatalogEntry
from .context import (
    AppCtx,
    EarlierBlock,
    EarlierView,
    LeftBlock,
    ShapeRuntime,
    _no_facility_bound,
    facility_caps,
    facility_key,
    facility_meta,
    facility_uep,
)
from .facility.remote import block_number
from .ledger import JOB_LIVE, Ledger, NoLedgerHere, Owner
from .lifecycle import EndpointState
from .models import EndpointStatus, ShellOutcome
from .notices.earlier import (
    _EARLIER_ASK,
    ENDING,
    _earlier_beside_note,
    _earlier_cold_lead,
    _earlier_cold_leads,
    _earlier_job_words,
    _earlier_live_stop,
    _earlier_mep_note,
    _earlier_note,
    _earlier_record_off,
    _earlier_record_unread,
    _earlier_released_note,
    _earlier_reused_note,
    _earlier_unreachable,
    _earlier_unread_stop,
    _earlier_unrecorded,
    _earlier_user_cancel,
)
from .sched_adapter import adapter_for

# A read of the scheduler this recent stands for the spend question and the billed start that follow it.
VIEW_TTL_S = 60.0
# A request with no job seen and no pilot listed, this young, may still have its check queued: named, kept. Older: gone.
YOUNG_S = 600.0
# The scheduler read's own bound: the login worker may be cold, and a connect or a spend question must not hang on it.
VERIFY_WAIT_S = 30.0
# With no scheduler read to say otherwise (a facility endpoint's record, or an endpoint this process cannot reach), a
# record is closed only once its block cannot still run: past when it came up plus its walltime, or — never seen up —
# past when it was asked for plus this queue allowance plus its walltime (a block can wait days in a busy queue; three
# days is the most hpc-bridge presumes). A walltime not on the record is taken as UNKNOWN_WALLTIME_S. On an SSH endpoint
# it can read, a scheduler read closes a record whose block is gone long before (`verify`).
QUEUE_ALLOWANCE_S = 3 * 86400.0
UNKNOWN_WALLTIME_S = 2 * 86400.0
# A block past its walltime's end by this much cannot still run (the scheduler's kill grace, a requeue aside).
WALLTIME_GRACE_S = 120.0

LoginRunner = Callable[[str], Awaitable[ShellOutcome]]

_OWNER: Owner | None = None
_WARNED: set[str] = set()


def _warn(what: str, exc: BaseException) -> None:
    """A record that cannot be written is never a reason a call fails: said once per kind on stderr."""
    if what not in _WARNED:
        _WARNED.add(what)
        print(f"hpc-bridge: the record of billed blocks could not be {what} ({type(exc).__name__}: {exc})",
              file=sys.stderr)


def _me() -> Owner:
    """This process (cached: its start time is read once — `ps` on macOS)."""
    global _OWNER
    if _OWNER is None or _OWNER.pid != os.getpid():
        _OWNER = Owner.here()
    return _OWNER


_MACHINE: str | None = None   # this machine's identity, read once ("" once read and unknown)
_MACHINE_ID_FILES = ("/etc/machine-id", "/var/lib/dbus/machine-id")
_IOREG = "/usr/sbin/ioreg"


def _read_machine_id() -> str | None:
    """A STABLE identity of this machine — never its hostname, which a laptop's network changes (review round 2):
    Linux's /etc/machine-id (or D-Bus's copy), macOS's IOPlatformUUID (`ioreg` by its absolute path, else on PATH);
    None when there is none to read — a container without one, an ioreg that is missing, slow, or unreadable."""
    for path in _MACHINE_ID_FILES:
        try:
            value = Path(path).read_text().strip()
        except (OSError, ValueError):   # absent, unreadable, or not text
            continue
        if value and value != "uninitialized":   # (systemd's placeholder before the first boot completes)
            return value
    if sys.platform != "darwin":
        return None
    exe = shutil.which(_IOREG) or shutil.which("ioreg")
    if exe is None:
        return None
    try:
        out = subprocess.run([exe, "-rd1", "-c", "IOPlatformExpertDevice"], capture_output=True, text=True,
                             timeout=5, stdin=subprocess.DEVNULL).stdout
    except (OSError, ValueError, subprocess.SubprocessError):   # missing, undecodable, timed out
        return None
    m = re.search(r'"IOPlatformUUID"\s*=\s*"([^"]+)"', out or "")
    return m.group(1) if m else None


def _machine_id() -> str | None:
    """`_read_machine_id`, cached for the process (ioreg is a subprocess)."""
    global _MACHINE
    if _MACHINE is None:
        _MACHINE = _read_machine_id() or ""
    return _MACHINE or None


def _me_ns() -> str | None:
    """This process's pid namespace (Linux), so a pid of another namespace sharing the state dir (a container) is never
    read here as dead or alive; None where there is none to read (macOS)."""
    try:
        return os.readlink("/proc/self/ns/pid")
    except OSError:
        return None


def _ledger(app: AppCtx) -> Ledger:
    """The ledger, opened on first use (as batch's). Raises when it cannot be opened."""
    if app.ledger is None:
        app.ledger = Ledger.open()
    return app.ledger


def _scheduler(app: AppCtx) -> str | None:
    return facility_meta(app).scheduler


def wire_hash(app: AppCtx, uec: dict) -> str:
    """The identity of the user endpoint a block config asks for: the hash of the config as it is SENT
    (`dispatch_uec`) — the same config reaches the same user endpoint, and its block."""
    sent = facility_uep(app).dispatch_uec(dict(uec))
    return hashlib.sha256(json.dumps(sent, sort_keys=True, default=str).encode()).hexdigest()[:24]


def _request(app: AppCtx, uec: dict) -> str:
    """A block request's key: its `hpcb_block` (an endpoint this plugin stood up: one user endpoint per request), else
    the hash of its config (a facility endpoint, an endpoint of an earlier plugin: the config is the user endpoint)."""
    n = block_number(uec.get("hpcb_block"))
    return str(n) if n is not None else "cfg:" + wire_hash(app, uec)


def _wall(mono: float) -> float:
    return time.time() - (time.monotonic() - mono)


def _mono(wall: float) -> float:
    return time.monotonic() - (time.time() - wall)


# --- the record ------------------------------------------------------------------------------------------------------


def _nodes(app: AppCtx, uec: dict[str, Any]) -> int | None:
    """How many nodes a block of `uec` asks for (its nodes_per_block, else the profile's, as cost._block_nodes reads
    it): what it bills an hour while held. None when it cannot be read."""
    try:
        return max(1, int(uec.get("nodes_per_block") or app.profile.nodes_per_block or 1))
    except (TypeError, ValueError):
        return None


def record_request(app: AppCtx, rt: ShapeRuntime) -> None:
    """Spend was confirmed for a NEW block request on the bound endpoint (warmth._provision, once its block request is
    drawn and before its check is sent): recorded, with how to reach the endpoint again — the facility id and the
    catalog entry it was bound from — its terms and this server. A record that cannot be written (the state dir on a
    network filesystem, a write that failed) never fails the call: why is kept on the runtime (`rt.unrecorded`), and
    the answer that confirmed the block says it (`receipt`) — a later session will not know this block bills."""
    eid = app.state.endpoint_id
    if eid is None:
        return
    uec = rt.user_endpoint_config
    pin = config.machine() or ""
    # the entry the binding was built from: connect's, else a startup pin's (review round 1: a pinned session's records
    # carried none, so a later cold stop could not reach them)
    bound = app.bound_entry if app.bound_entry is not None else (
        _pinned_entry(app) if app.machine is None else None)
    entry = bound.model_dump_json() if bound is not None else None
    me, request = _me(), _request(app, uec)
    # the facility by its catalog id, as the envelopes, hand submits and jobs key it — never the spelling typed (review
    # round 6, N3: a cold stop keyed by a pin's subject missed this session's hand submits and jobs)
    named = app.bound_entry is not None or bool(app.machine) or bool(pin)
    try:
        _ledger(app).record_block(
            eid, request, facility=facility_key(app) if named else None, entry=entry,
            mep=facility_caps(app).facility_endpoint, scheduler=_scheduler(app), uec_hash=wire_hash(app, uec),
            partition=uec.get("partition"), account=uec.get("account"),
            walltime_s=config._parse_hhmmss(uec.get("walltime")) or None, session=app.session_token,
            owner_host=me.host, owner_pid=me.pid, owner_start=me.started, owner_ns=_me_ns(),
            owner_machine=_machine_id(), nodes=_nodes(app, uec),
            row=rt.block.reservation if rt.block.driver is not None else None)
        rt.unrecorded = None
    except NoLedgerHere as exc:
        rt.unrecorded = str(exc)   # the ledger cannot live there: nothing can be recorded
        return
    except Exception as exc:  # noqa: BLE001 - a record is never a reason a call fails
        rt.unrecorded = f"its write failed ({type(exc).__name__}: {str(exc)[:200]})."
        _warn("written", exc)
    _forget(app, eid, request)   # this server's request now: never named as an earlier one's again


def record_up(app: AppCtx, rt: ShapeRuntime, job: str | None, since: float) -> None:
    """The block first confirmed warm, as scheduler job `job`, up since `since` (time.monotonic()). A confirmation that
    asked for no new request (a replacement a check found) is recorded here too."""
    eid = app.state.endpoint_id
    if eid is None or not job:
        return
    try:
        led = _ledger(app)
        req = _request(app, rt.user_endpoint_config)
        if not any(r["request"] == req for r in led.open_blocks(eid)):
            record_request(app, rt)
        led.block_up(eid, req, job, at=_wall(since))
    except NoLedgerHere:
        return
    except Exception as exc:  # noqa: BLE001
        _warn("updated", exc)


def end_endpoint(app: AppCtx, eid: str, how: str) -> None:
    """Every block of the endpoint is gone (a stop's confirmed `down`: its release cancelled every block of the
    endpoint, by its marker; a teardown): its records close. A node job has no marker: one whose ledger row still
    stands (another session's that a stop left alone) keeps its record."""
    view = app.earlier.pop(eid, None)
    try:
        led = _ledger(app)
        opened = led.open_blocks(eid)
        kept = {str(r["request"]) for r in opened
                if r.get("row") and (led.job(str(r["row"])) or {}).get("state") in JOB_LIVE}
        led.end_blocks(eid, None if not kept else [r["request"] for r in opened if r["request"] not in kept], how=how)
    except NoLedgerHere:
        return
    except Exception as exc:  # noqa: BLE001
        _warn("closed", exc)
        return
    if view is not None and (left := tuple(b for b in view.blocks if b.request in kept)):
        app.earlier[eid] = replace(view, blocks=left)


def end_rows(app: AppCtx, eid: str, rows: Iterable[str], how: str) -> None:
    """The node jobs of these ledger rows are over, as the scheduler confirmed: their records close, and no answer names
    them again."""
    want = set(rows)
    try:
        led = _ledger(app)
        over = {str(r["request"]) for r in led.open_blocks(eid) if r.get("row") in want}
        led.end_blocks(eid, over, how=how)
    except NoLedgerHere:
        return
    except Exception as exc:  # noqa: BLE001
        _warn("closed", exc)
        return
    if (view := app.earlier.get(eid)) is not None:
        app.earlier[eid] = replace(view, blocks=tuple(b for b in view.blocks if b.request not in over))


def hold_request(app: AppCtx, rt: ShapeRuntime, why: str) -> None:
    """This block request's check failed on a submit that may have queued its job (`why`: runner.queued_cause; #212,
    warmth._provision): its record stays open and is marked held, so a later server names it as a job that may be
    queued and never reuses it (`_reusable`) — a check to it would start its user endpoint again and submit another
    job."""
    eid = app.state.endpoint_id
    if eid is None:
        return
    try:
        _ledger(app).hold_block(eid, _request(app, rt.user_endpoint_config), why)
    except NoLedgerHere:
        return
    except Exception as exc:  # noqa: BLE001
        _warn("updated", exc)


def end_request(app: AppCtx, rt: ShapeRuntime, how: str) -> None:
    """This block request created no block (the scheduler rejected its submission): its record closes."""
    eid = app.state.endpoint_id
    if eid is None:
        return
    try:
        _ledger(app).end_blocks(eid, [_request(app, rt.user_endpoint_config)], how=how)
    except NoLedgerHere:
        return
    except Exception as exc:  # noqa: BLE001
        _warn("closed", exc)


def _latest_end(r: dict) -> float:
    """The latest a record's block can still run until, with no scheduler read (wall clock): when it came up plus its
    walltime; never seen up, when it was asked for plus QUEUE_ALLOWANCE_S plus its walltime."""
    wall = float(r["walltime_s"] or UNKNOWN_WALLTIME_S)
    if r["up_at"]:
        return float(r["up_at"]) + wall
    return float(r["confirmed_at"]) + QUEUE_ALLOWANCE_S + wall


def _records(app: AppCtx, eid: str | None = None) -> tuple[list[dict], str | None]:
    """The open records (of `eid`, or every endpoint), those whose block cannot still run closed first (`_latest_end`;
    never on a guess shorter than that). (rows, problem): `problem` says why the record could not be read (fail
    closed)."""
    try:
        led = _ledger(app)
        rows = led.open_blocks(eid)
    except NoLedgerHere:
        return [], None   # no ledger can live there: nothing was ever recorded
    except Exception as exc:  # noqa: BLE001
        return [], f"{type(exc).__name__}: {exc}"[:300]
    now, keep = time.time(), []
    for r in rows:
        if r.get("row") and not r.get("job"):   # a node job: its row has the scheduler's id from the submit on
            r["job"] = (led.job(str(r["row"])) or {}).get("native_id")
        how = None
        if _latest_end(r) + WALLTIME_GRACE_S < now:
            how = "walltime" if r["up_at"] else "never up"
        if how is None:
            keep.append(r)
            continue
        try:
            led.end_blocks(r["endpoint_id"], [r["request"]], how=how)
        except Exception as exc:  # noqa: BLE001
            _warn("closed", exc)
    return keep, None


def left_by_older(app: AppCtx, eid: str) -> tuple[list[dict], str | None]:
    """The open records on a personal route's endpoint of blocks that are no job of hpc-bridge's own: an older version
    had the endpoint start them, and this one does not end them (a teardown does). (rows, problem), as `_records`."""
    rows, problem = _records(app, eid)
    return [r for r in rows if not r.get("row") and not r.get("mep")], problem


def _whose(app: AppCtx, r: dict) -> str:
    """"mine" (this server's session), "earlier" (a server of THIS machine that is gone: named, reused, released here;
    and a node job of this session's own that a stop or a re-connect let go of, `_let_go_here`), "live" (one of this
    machine that still runs: its own stop releases it), or "elsewhere" (whether it runs cannot be told from here: read
    through the scheduler where it can be — closed when gone, else named with the user's own cancel — never reused or
    released here). This machine is: both machine ids known and equal, or — either unknown —
    the same hostname; AND the same pid namespace, or none on either side. Anything else, one side's namespace alone
    included, is elsewhere (review round 3: "unknown is this machine" released a live block across a Mac and a Linux
    container sharing the state dir). The spec, as a table: tests/test_restart_block_record_r3.py,
    `test_b_the_liveness_spec`."""
    if r.get("session") == app.session_token:
        return "earlier" if _let_go_here(app, r) else "mine"
    theirs, ours = r.get("owner_machine"), _machine_id()
    here = theirs == ours if theirs and ours else str(r.get("owner_host") or "") == _me().host
    if not here or r.get("owner_ns") != _me_ns():
        return "elsewhere"
    holder = Owner(str(r.get("owner_host") or ""), int(r.get("owner_pid") or 0), r.get("owner_start"))
    try:
        return "live" if _ledger(app).holder_alive(holder) else "earlier"
    except Exception:  # noqa: BLE001 - unknown: never another session's block taken for gone
        return "live"


def _let_go_here(app: AppCtx, r: dict) -> bool:
    """A node job this session asked for that is the block of none of its shapes now, and that it is not ending either:
    a stop let go of it while the scheduler still listed it, or a re-connect did. The next question names it, and a
    yes on its terms takes it."""
    row = r.get("row") if r.get("session") == app.session_token else None
    return bool(row) and not any(any(rt.block.reservation == row for rt in c.shapes.values())
                                 or any(d.row == row for d in c.leaving)
                                 for c in (app, *app.facility_manager.contexts))


def _block(r: dict, *, jobs: tuple = (), verified: bool = True) -> EarlierBlock:
    return EarlierBlock(
        endpoint_id=str(r["endpoint_id"]), request=str(r["request"]), facility=r.get("facility"),
        partition=r.get("partition"), account=r.get("account"), uec_hash=r.get("uec_hash"),
        scheduler=r.get("scheduler"), confirmed_at=float(r["confirmed_at"]), job=r.get("job"), up_at=r.get("up_at"),
        walltime_s=r.get("walltime_s"), jobs=tuple(jobs), verified=verified, mep=bool(r.get("mep")),
        owner=f"pid {r.get('owner_pid')} on {r.get('owner_host')}", owner_host=str(r.get("owner_host") or ""),
        held=r.get("held") or None, row=r.get("row") or None)


# --- checked against the scheduler -----------------------------------------------------------------------------------


async def verify(app: AppCtx, eid: str, run_login: LoginRunner) -> EarlierView:
    """Read what earlier servers left on endpoint `eid`, check it against the scheduler and keep it
    (`app.earlier[eid]`). On an SSH endpoint ONE login-shape command lists the endpoint's pilots by its marker
    (scheduler_ops._pilot_status_cmd: live and finished, each with its user endpoint and the block request that user
    endpoint was started for); a record matches its job, or a pilot of its block request (a pilot the endpoint started
    again for it); the record of a node job is matched by its job's own row (`_read_node_jobs`). A record whose block is
    gone — its job no longer listed, a pilot of it finished, or no pilot of it long after it was asked for — is closed
    quietly. A facility endpoint is named from its records alone (no scheduler channel there). A listing that cannot be
    read names the records unverified. A record that cannot be read keeps what the last good read saw, unverified, and
    marks the view `record_unread` (review round 4: an empty view had wiped a verified block, and connect and the next
    yes went on as if nothing billed); a good read clears it."""
    rows, problem = _records(app, eid)
    now = time.monotonic()
    if problem is not None:
        prev = app.earlier.get(eid)
        view = EarlierView(at=now, blocks=tuple(replace(b, verified=False) for b in (prev.blocks if prev else ())),
                           unread=f"the record of billed blocks could not be read ({problem})", record_unread=True)
        app.earlier[eid] = view
        return view
    whose = {str(r["request"]): _whose(app, r) for r in rows}
    # an "elsewhere" record (another machine's) is read too, so one whose block is gone is closed — never named, reused
    # or released here (review round 2: they lingered for days and kept every cold stop draining)
    rows = [r for r in rows if whose[str(r["request"])] in ("earlier", "elsewhere")]
    named = {str(r["request"]) for r in rows if whose[str(r["request"])] == "earlier"}
    ours = {str(r["request"]) for r in rows if _let_go_here(app, r)}
    if not rows:
        view = EarlierView(at=now)
    elif not facility_caps(app).can_meter_scheduler:
        view = EarlierView(at=now, blocks=tuple(_block(r, verified=False) for r in rows
                                                if str(r["request"]) in named))
    else:
        pilots, jobs = [r for r in rows if not r.get("row")], [r for r in rows if r.get("row")]
        read = [await _read_scheduler(app, eid, pilots, now, run_login)] if pilots else []
        read += [await _read_node_jobs(app, eid, jobs, now, run_login)] if jobs else []
        view = EarlierView(at=now, blocks=tuple(replace(b, ours=b.request in ours) for v in read for b in v.blocks
                                                if b.request in named),
                           unread=next((v.unread for v in read if v.unread is not None), None))
    app.earlier[eid] = view
    return view


async def _read_login(run_login: LoginRunner, cmd: str) -> tuple[str, str | None]:
    """One read over the login endpoint: what it printed, and why it cannot be used (None: it can)."""
    try:
        out = await asyncio.wait_for(run_login(cmd), VERIFY_WAIT_S)
    except TimeoutError:
        return "", f"the login endpoint did not answer within {VERIFY_WAIT_S:.0f} s"
    except Exception as exc:  # noqa: BLE001 - a read that failed names the records unverified
        return "", f"{type(exc).__name__}: {str(exc)[:160]}"
    if out.phase != "complete" or out.exit_code != 0:
        return out.stdout or "", f"the login endpoint answered {out.phase}"
    return out.stdout or "", None


def _scheduler_of(app: AppCtx, rows: list[dict]) -> str:
    return _scheduler(app) or next((r["scheduler"] for r in rows if r.get("scheduler")), None) or "slurm"


async def _read_node_jobs(app: AppCtx, eid: str, rows: list[dict], now: float, run_login: LoginRunner) -> EarlierView:
    """The records whose block is a node job, each by its job's row in the ledger and what the scheduler's accounting
    and listing say of that job: found by its id, or by its name (`hpcb-<row>`) where its server ended before the
    submit's answer came. One the scheduler lists live is kept with its state; one that is over, or was never submitted,
    is closed; one just submitted that is not listed yet is kept with no job."""
    try:
        led = _ledger(app)
        gone, asked = [], []
        for r in rows:
            j = led.job(str(r["row"]))
            if (j is not None and j["state"] == "reserved" and not j.get("script_path")   # nothing was submitted…
                    and _whose(app, r) == "earlier"):                                     # …and its server is gone
                led.drop_reservation(j["id"], reason="its hpc-bridge session ended before its job was submitted")
                j = None
            if j is None or j["state"] not in JOB_LIVE:
                gone.append(str(r["request"]))
            else:
                asked.append((r, j))
        blocks = []
        if asked:
            adapter = adapter_for(_scheduler_of(app, rows))
            raw, why = await _read_login(run_login, adapter.meter_cmd(min(float(j["created_at"]) for _r, j in asked),
                                                                 time.time()))
            view = adapter.parse_meter(raw)
            if why is None and not (meter.END_MARK in raw and view.ok and view.live_read):
                why = "the scheduler's listing failed"
            if why is not None:
                return EarlierView(at=now, blocks=tuple(_block(r, verified=False) for r, _j in asked), unread=why)
            # by the names the queue shows too: the accounting can be late with a job
            named = {name: base for base, name in view.names.items()}
            named.update({found[0].name: base for base, found in view.rows.items() if found})
            for r, j in asked:
                if not j.get("native_id") and (base := named.get(f"hpcb-{j['id']}")) is not None:
                    j["native_id"] = r["job"] = base
                    if _whose(app, r) == "earlier":
                        led.update_job(j["id"], native_id=base, state="queued")
                got = meter.job_reading(j, view)
                if got.live and j.get("native_id"):
                    # the listing's own word: a reading counts a PBS job that is exiting (E) as running
                    ending = view.live.get(meter.base_id(j["native_id"])) in meter._LEAVING
                    row = [ENDING if ending else got.state, str(j["native_id"]), "", got.reason or ""]
                    blocks.append(replace(_block(r, jobs=scheduler_ops._live_pilots([row])),
                                          deadline=j.get("deadline")))
                elif got.source == "missing" and time.time() - float(r["confirmed_at"]) <= YOUNG_S:
                    blocks.append(_block(r))
                else:
                    gone.append(str(r["request"]))
        led.end_blocks(eid, gone, how="gone")
    except Exception as exc:  # noqa: BLE001 - the ledger could not be read or written: named, unverified
        _warn("checked", exc)
        return EarlierView(at=now, blocks=tuple(_block(r, verified=False) for r in rows),
                           unread=f"{type(exc).__name__}: {str(exc)[:160]}")
    return EarlierView(at=now, blocks=tuple(blocks))


async def _read_scheduler(app: AppCtx, eid: str, rows: list[dict], now: float, run_login: LoginRunner) -> EarlierView:
    sched = _scheduler_of(app, rows)
    n = next((int(r["request"]) for r in rows if str(r["request"]).isdigit()), None)
    cmd = scheduler_ops._pilot_status_cmd(sched, eid, request=n)
    stdout, why = await _read_login(run_login, cmd)
    meta = [ln.split() for ln in stdout.split("\n") if ln.startswith(("HPCB_FAIL ", "HPCB_DIR ", "HPCB_BREQ "))]
    if why is None and {w[1] for w in meta if w[0] == "HPCB_FAIL" and len(w) > 1} & {"squeue", "qstat"}:
        why = "the scheduler's listing failed"
    if why is not None:
        return EarlierView(at=now, blocks=tuple(_block(r, verified=False) for r in rows), unread=why)
    listed = scheduler_ops._pilot_rows(stdout)
    done = scheduler_ops._DONE_STATES
    live = scheduler_ops._live_pilots([r for r in listed if r and r[0][:1].upper() not in done])
    finished = [r[1] for r in listed if len(r) > 1 and r[0][:1].upper() in done]
    uep = {w[1]: w[2] for w in meta if w[0] == "HPCB_DIR" and len(w) > 2}
    asked = {w[1]: w[2] for w in meta if w[0] == "HPCB_BREQ" and len(w) > 2}

    def request_of(job: str) -> str | None:
        u = uep.get(job)
        return asked.get(u) if u is not None else None

    blocks, gone = [], []
    for r in rows:
        req = str(r["request"])
        jobs = tuple(p for p in live if (r["job"] and p[0] == r["job"]) or request_of(p[0]) == req)
        if jobs:
            blocks.append(_block(r, jobs=jobs))
        elif (r["job"] or any(request_of(j) == req for j in finished)
              or time.time() - float(r["confirmed_at"]) > YOUNG_S):
            gone.append(req)    # its block is gone: closed quietly
        else:
            blocks.append(_block(r))   # asked for recently, no pilot listed yet: its check may still be queued
    if gone:
        try:
            _ledger(app).end_blocks(eid, gone, how="gone")
        except Exception as exc:  # noqa: BLE001
            _warn("closed", exc)
    return EarlierView(at=now, blocks=tuple(blocks))


async def refresh(app: AppCtx, eid: str | None, run_login: LoginRunner | None, *,
                  force: bool = False) -> EarlierView | None:
    """Before a spend question or a billed start: the view of `eid`, read again when it is older than VIEW_TTL_S or
    was never read (`force`: a connect, which reads it afresh) — only when a record of an earlier server is open there
    (a ledger read; nothing else otherwise). No endpoint id yet (a startup pin, a connect whose login bring-up failed):
    the session's facility's records are only NAMED, unverified (`_name_unbound`) — nothing is brought up for them; the
    record is read once the bring-up knows the endpoint (`unread`, at warmth._provision's one choke point)."""
    if eid is None:
        _name_unbound(app)
        return None
    view = app.earlier.get(eid)
    if not force and view is not None and not view.record_unread and time.monotonic() - view.at < VIEW_TTL_S:
        return view
    rows, problem = _records(app, eid)
    if problem is None and not any(_whose(app, r) in ("earlier", "elsewhere") for r in rows):
        app.earlier[eid] = EarlierView(at=time.monotonic())
        return app.earlier[eid]
    if run_login is None and facility_caps(app).can_meter_scheduler:
        return view
    return await verify(app, eid, run_login or _no_runner)


def unread(app: AppCtx, eid: str | None) -> bool:
    """THE check before a billed block starts on `eid` (warmth._provision, once the bring-up knows the endpoint id,
    whatever path led to it — a connect, a startup pin, a connect whose login bring-up failed, a fresh session): a
    record of another server is open there that this process has not read since it knew the endpoint. Then nothing is
    started: the caller reads it (off the lock) and decides the yes again — reuse, ask, or a fresh block (review round
    3: the record had been read only for a pin whose facility string matched exactly) — and while the record itself
    could not be read, every time (review round 4: a stored unread view had passed for a read one). A ledger read
    only."""
    if eid is None:
        return False
    if (view := app.earlier.get(eid)) is not None:
        return view.record_unread
    rows, problem = _records(app, eid)
    return problem is not None or any(_whose(app, r) in ("earlier", "elsewhere") for r in rows)


def _name_unbound(app: AppCtx) -> None:
    """A session's spend question before its endpoint id is known: the records of its facility — by the recorded catalog
    entry's identity, never a facility string (review round 3: a pin of `example:mine` missed a record of `mine`) —
    named unverified."""
    if facility_caps(app).facility_endpoint or _no_facility_bound(app):
        return
    rows, _problem = _records(app)
    blocks = tuple(_block(r, verified=False) for r in rows if _whose(app, r) == "earlier" and _of_session(app, r))
    app.earlier[_unbound_key(app)] = EarlierView(at=time.monotonic(), blocks=blocks, unread=(
        "the endpoint is not up in this session yet: it is read once the user's yes brings it up") if blocks else None)


def _of_session(app: AppCtx, r: dict) -> bool:
    """A record of the facility route this session is bound to: its catalog entry is the one connect bound (same
    subject), or the startup pin's route entry (same subject: a facility's other route is another endpoint, and its
    personal route has a subject of its own — facility routes, 2026-12-08), or, with no pin recorded, one
    HPC_BRIDGE_MACHINE names (binding._names_machine)."""
    try:
        entry = CatalogEntry.model_validate_json(r["entry"]) if r.get("entry") else None
    except Exception:  # noqa: BLE001 - a record that cannot be read as an entry is named once the endpoint is known
        return False
    if entry is None:
        return False
    if app.bound_entry is not None:
        return entry.subject == app.bound_entry.subject
    if app.machine is not None:
        return False
    if (pinned := _pinned_entry(app)) is not None:
        return entry.subject == pinned.subject
    return binding._names_machine(entry)


def _pinned_entry(app: AppCtx) -> CatalogEntry | None:
    """The entry the startup pin's facility was built from (`FacilityManager.pin`)."""
    pin = binding._current(app.facility_manager.pin)
    return pin.entry if pin is not None else None


def _unbound_key(app: AppCtx) -> str:
    bound = app.bound_entry
    return f"unbound:{bound.subject if bound is not None else config.machine() or ''}"


async def _no_runner(cmd: str) -> ShellOutcome:   # a facility endpoint's verify reads no scheduler
    raise RuntimeError("no login endpoint")


def bound_eid(app: AppCtx) -> str | None:
    """The endpoint the session's blocks go to: the bound one, else — a facility endpoint pinned at startup, before its
    first block — the facility's own (known before any bring-up)."""
    if app.state.endpoint_id is not None:
        return app.state.endpoint_id
    eid = facility_meta(app).endpoint_id if facility_caps(app).facility_endpoint else None
    return eid if isinstance(eid, str) else None


def _view(app: AppCtx) -> EarlierView | None:
    """What this process last read of the bound endpoint's earlier blocks — or, no endpoint id yet, what its spend
    question named of its facility's records (`_name_unbound`)."""
    eid = bound_eid(app)
    return app.earlier.get(eid) if eid is not None else app.earlier.get(_unbound_key(app))


def _forget(app: AppCtx, eid: str, request: str) -> None:
    """That block request is this server's now (a confirmation reused it): no longer an earlier one."""
    view = app.earlier.get(eid)
    if view is not None:
        app.earlier[eid] = replace(view, blocks=tuple(b for b in view.blocks if b.request != request))


# --- reused on the same terms, else asked about ---------------------------------------------------------------------


class Reuse(NamedTuple):
    """An earlier block a new block request takes over (`reuse_for`), with the steward key its config matched with:
    `adopt` sets that very key, never one read again (a read that failed there would adopt the request under another
    config — a new user endpoint, a second block)."""

    block: EarlierBlock
    steward: dict[str, str] | None


def _matched(app: AppCtx, b: EarlierBlock, uec: dict) -> tuple[bool, dict[str, str] | None]:
    """(whether `uec` would ask for b's user endpoint, the steward key that comparison put in): the config it would
    send, with b's block request — and b's steward key as its record says, or none, WHATEVER this process's flag (a
    block's config is byte for byte the same for its life: hpc_bridge.stewards) — is b's. A record whose steward key
    cannot be read is never the same config: asked about, never reused under another one.

    A facility endpoint's record (`b.mep`): its key is one per session and terms, so the same terms are not the same
    user endpoint. The config it would send carries the key the block request will actually be sent with
    (`stewards.facility_send_key`, the one answer warmth._fresh_block also sets it by: the key a block still up keeps,
    else the record of this session taken over — its own first —, else a fresh one), and only the record that key
    makes it is b's (`stewards.facility_reaches`); any other block on the same terms is a second block, which must_ask
    names."""
    from . import stewards

    if not b.uec_hash:
        return False, None
    if b.mep:
        try:
            return stewards.facility_reaches(app, uec, b.uec_hash)
        except Exception:  # noqa: BLE001 - the key it would be sent with unread: never the same config
            return False, None
    try:
        key = stewards.recorded_key(_ledger(app), b.endpoint_id, b.request)
    except Exception:  # noqa: BLE001 - its key unread: never matched, so never adopted without it
        return False, None
    cand = dict(uec)
    n = block_number(int(b.request)) if b.request.isdigit() else None
    if n is not None:
        cand["hpcb_block"] = n
    stewards.set_key(cand, key)
    return wire_hash(app, cand) == b.uec_hash, key


def _same_config(app: AppCtx, b: EarlierBlock, uec: dict) -> bool:
    """`uec` would ask for b's user endpoint (`_matched`)."""
    return _matched(app, b, uec)[0]


def _too_late(b: EarlierBlock) -> bool:
    """A node job still in the queue that can no longer run for its whole walltime before its deadline: Slurm takes it
    out of the queue then, and on PBS it is cut short."""
    return (b.deadline is not None and bool(b.jobs) and all(state == "P" for _job, state, _r, _w in b.jobs)
            and b.deadline - time.time() < (b.walltime_s or 0.0))


def _reuse(app: AppCtx, b: EarlierBlock, uec: dict) -> Reuse | None:
    """A yes on `uec` can take b's block: read from the scheduler on an SSH endpoint, not a held request (`b.held`:
    its check failed on a submit that may have queued a job — a check to it would submit another, #212), no pilot of it
    held or refused as submitted (never starts), a node job only while the scheduler lists it, it is not ending and it
    can still run for the walltime the yes names (`_too_late`), and the same config (with b's block request in it: an
    endpoint of this plugin; an endpoint of an earlier plugin keys its user endpoints on the config alone, so the same
    config IS b's) — with the steward key that match was made with."""
    if b.mep or not b.verified or b.held or (b.row and not b.jobs):
        return None
    if _too_late(b) or any(state in ("H", "N") or word == ENDING for _job, state, _r, word in b.jobs):
        return None
    same, key = _matched(app, b, uec)
    return Reuse(b, key) if same else None


def _reusable(app: AppCtx, b: EarlierBlock, uec: dict) -> bool:
    """A yes on `uec` can take b's block (`_reuse`)."""
    return _reuse(app, b, uec) is not None


def _keys(b: EarlierBlock) -> set[str]:
    return {f"job:{j}" for j in b.job_ids} or {f"req:{b.request}"}


def _told(app: AppCtx, b: EarlierBlock) -> bool:
    return all((b.endpoint_id, k) in app.earlier_told for k in _keys(b))


def _billing(app: AppCtx) -> list[EarlierBlock]:
    view = _view(app)
    return list(view.blocks) if view is not None else []


def reuse_for(app: AppCtx, rt: ShapeRuntime) -> Reuse | None:
    """The earlier block a NEW block request on these terms takes over, if any, with the steward key its config matched
    with (warmth._provision, in place of a fresh block request)."""
    return next((r for b in _billing(app) if (r := _reuse(app, b, rt.user_endpoint_config)) is not None), None)


def adopt(app: AppCtx, rt: ShapeRuntime, reuse: Reuse) -> None:
    """Take block `reuse.block` over: its block request (so the check lands on its user endpoint, and its block) and
    the steward key its config matched with (`reuse.steward`, or none) — WHATEVER this process's flag, and never read
    again: the config `_matched` compared is the one sent, byte for byte; one sent without the block's key, or with
    another mailbox, would go to a NEW user endpoint and a new block (hpc_bridge.stewards) —, its age (a block dated by
    its scheduler job keeps its walltime: `AppCtx.job_seen_since`), and the record (this server's now: the caller
    records the request). Callers hold app.lock."""
    from . import stewards

    b = reuse.block
    eid = app.state.endpoint_id
    assert eid is not None
    if b.request.isdigit():   # (a config-keyed request is the same config already: nothing to set)
        rt.user_endpoint_config["hpcb_block"] = int(b.request)
        rt.runner_stale = True
    if reuse.steward != rt.user_endpoint_config.get(stewards.KEY):
        stewards.set_key(rt.user_endpoint_config, reuse.steward)
        rt.runner_stale = True
    job = b.jobs[0][0] if b.jobs else b.job
    if job and job == b.job and b.up_at is not None:
        app.job_seen_since.setdefault((eid, job), _mono(float(b.up_at)))
    rt.earlier_reused = b
    _forget(app, eid, b.request)


def not_taken_over(app: AppCtx, rt: ShapeRuntime, reuse: Reuse, why: str) -> None:
    """The confirmation could not take block `reuse.block` over (`why`), which goes on as it was: the next question
    says so, and is asked on a new read of the scheduler and the ledger."""
    rt.unstarted = (f"the block that is here already, {_earlier_job_words(reuse.block.jobs)}, could not be taken over: "
                    f"{why.rstrip('.')}")
    eid, view = bound_eid(app), _view(app)
    if eid is not None and view is not None:
        app.earlier[eid] = replace(view, at=-math.inf)


def _second(app: AppCtx, b: EarlierBlock, uec: dict) -> bool:
    """A yes on `uec` would start a block beside b: not one it reuses, nor — on a facility endpoint — one on the same
    config (the facility sends the check to that block itself), unless b is held (#212: its check would start that
    config's user endpoint again, which submits another job beside the one that may be queued)."""
    return not (_reusable(app, b, uec) or (b.mep and not b.held and _same_config(app, b, uec)))


def must_ask(app: AppCtx, rt: ShapeRuntime) -> bool:
    """A yes that would start a block while an earlier server's block bills on this endpoint, and no spend question of
    this process has named that block: ask first (never a second block unasked). No endpoint id yet: decided once the
    bring-up knows it and its record is read (`unread`)."""
    return bound_eid(app) is not None and any(_second(app, b, rt.user_endpoint_config) and not _told(app, b)
                                              for b in _billing(app))


def spend_lead(app: AppCtx, rt: ShapeRuntime, *, yes: bool = False) -> str:
    """What a spend question (needs_confirmation) says first about earlier blocks still billing here, marking them
    named. `yes`: the call carried confirm_spend=True, and a block it did not know of made it ask."""
    blocks = _billing(app)
    if not blocks:
        return unread_note(app)
    view = _view(app)
    asked = yes and must_ask(app, rt)
    note = _note(app, blocks, rt.user_endpoint_config, unread=view.unread if view is not None else None, ask=asked)
    for b in blocks:
        app.earlier_told.update((b.endpoint_id, k) for k in _keys(b))
    return note


def _why_not(app: AppCtx, b: EarlierBlock, uec: dict) -> str | None:
    """Why a yes on `uec` would not reuse b (None: it would): "unverified" (the scheduler could not be read), "held"
    (a held request, #212, a pilot of it that never starts as it is, or a job that is ending), "late" (`_too_late`, on
    the same config), "terms" (another config). A node job the scheduler does not list yet is "unverified" too."""
    if _reusable(app, b, uec):
        return None
    if not b.verified or (b.row and not b.jobs):
        return "unverified"
    if b.held or any(state in ("H", "N") or word == ENDING for _job, state, _r, word in b.jobs):
        return "held"
    return "late" if _too_late(b) and _same_config(app, b, uec) else "terms"


def _note(app: AppCtx, blocks: list[EarlierBlock], uec: dict, *, unread: str | None = None, ask: bool = False) -> str:
    ssh = [(b, _why_not(app, b, uec)) for b in blocks if not b.mep]
    mep = [b for b in blocks if b.mep]
    out = _earlier_note(app, ssh, unread=unread) if ssh else ""
    out += "".join(_earlier_mep_note(b, b.scheduler or _scheduler(app)) for b in mep)
    if ask and out:
        out += _EARLIER_ASK
    return out


def _unrecordable(app: AppCtx) -> str | None:
    """Why no record of billed blocks can be kept here at all — the state dir is on a network filesystem, or cannot be
    written (ledger.NoLedgerHere) — else None. (A ledger that opens but cannot be read is said as such:
    `unread_note`.)"""
    try:
        _ledger(app)
    except NoLedgerHere as exc:
        return str(exc)
    except Exception:  # noqa: BLE001 - not this note's to say
        return None
    return None


def _off_note(app: AppCtx) -> str:
    why = _unrecordable(app)
    return _earlier_record_off(why) if why is not None else ""


def connect_note(app: AppCtx) -> str:
    """connect_facility's words for what earlier servers left on the endpoint it bound (after `verify`), against the
    next block's terms (`warmth._seed_uec`: what a new compute runtime would get) — or, where no record can be kept,
    that it cannot (never "Nothing is started or billed yet" on a record that does not exist)."""
    from . import warmth  # warmth imports this module

    view = _view(app)
    if view is None or not view.blocks:
        return _off_note(app) + unread_note(app)
    return _note(app, list(view.blocks), warmth._seed_uec(app, "compute"), unread=view.unread)


def unread_note(app: AppCtx) -> str:
    """While the record itself could not be read: that it could not, and that an earlier block may still bill — never
    nothing (review round 4: connect said "Nothing is started or billed yet" while job 40 ran)."""
    view = _view(app)
    return _earlier_record_unread(view.unread) if view is not None and view.record_unread else ""


def unrecorded_note(rt: ShapeRuntime) -> str:
    """That this block's request could not be recorded for later sessions (`record_request`), said once: by the first
    answer after it, whichever that is (the confirming one, or an early one such as an expired login's)."""
    if rt.unrecorded is None:
        return ""
    why, rt.unrecorded = rt.unrecorded, None
    return _earlier_unrecorded(why)


def receipt(app: AppCtx, rt: ShapeRuntime) -> str:
    """The answer that newly confirmed a block: the earlier block it reused (said once), or the earlier ones still
    billing beside it."""
    if rt.earlier_reused is not None:
        b, rt.earlier_reused = rt.earlier_reused, None
        return _earlier_reused_note(b)
    # (not the block this confirmation landed on — a facility endpoint's same config is that block)
    beside = [b for b in _billing(app) if b.job_ids and rt.block.job not in b.job_ids
              and _second(app, b, rt.user_endpoint_config)]
    return _earlier_beside_note(beside) if beside else ""


def campaign_note(app: AppCtx) -> str:
    """open_campaign's words for an earlier server's block still billing on the endpoint: the campaign's pool starts
    blocks beside it (review round 1, as the spend question names it)."""
    blocks = [b for b in _billing(app) if b.job_ids]
    return _earlier_beside_note(blocks, pool=True) if blocks else ""


def released_note(app: AppCtx, eid: str, detail: str) -> str:
    """A stop's release cancelled jobs an earlier server left: which ones, for its answer."""
    view = app.earlier.get(eid)
    if view is None:
        return ""
    ids = set(scheduler_ops._released_jobs(detail))
    theirs = [j for b in view.blocks if not b.ours for j in b.job_ids if j in ids]
    return _earlier_released_note(theirs) if theirs else ""


# --- a facility endpoint: named from the record --------------------------------------------------------------------


def _left(b: EarlierBlock) -> LeftBlock:
    """An earlier server's facility-endpoint block as a block a stop left (`app.left_blocks`): named, never billed. Its
    `until` — the latest it can bill to — is its walltime's end and the charge allowance a facility may bill past it
    (resources.CHARGE_ALLOWANCE_S), as for the session's own blocks (warmth._bill_end); `ends_by`, when it can no
    longer run, its walltime's end."""
    end = b.walltime_end
    until = end + resources.CHARGE_ALLOWANCE_S if end is not None else None
    return LeftBlock(endpoint_id=b.endpoint_id, job=b.job, until=_mono(until) if until is not None else None,
                     left_at=_mono(float(b.up_at or b.confirmed_at)), how="session",
                     kind="block" if b.job else "check", bound="earlier" if end is not None else None,
                     ends_by=_mono(end) if end is not None else None, verified=bool(b.job),
                     partition=b.partition, account=b.account)


def mep_left(app: AppCtx, eid: str | None) -> str:
    """A bind of a facility endpoint: the blocks earlier servers left there, from their records (no scheduler channel to
    check them), named in its answer and kept in `app.left_blocks`, so a stop names them as well. Callers hold
    app.lock."""
    if eid is None:
        return ""
    if (off := _off_note(app)):   # no record can be kept here: none of an earlier session's blocks can be named
        return off
    rows, problem = _records(app, eid)
    if problem is not None:   # fail closed: said, and no billed block starts here until it reads (review round 4)
        why = f"the record of billed blocks could not be read ({problem})"
        app.earlier[eid] = EarlierView(at=time.monotonic(), unread=why, record_unread=True)
        return _earlier_record_unread(why)
    blocks = [_block(r, verified=False) for r in rows if r.get("mep") and _whose(app, r) == "earlier"]
    app.earlier[eid] = EarlierView(at=time.monotonic(), blocks=tuple(blocks))
    if not blocks:
        return ""
    have = {(b.endpoint_id, b.job) for b in app.left_blocks if b.job}
    app.left_blocks += [_left(b) for b in blocks if (b.endpoint_id, b.job) not in have or not b.job]
    return "".join(_earlier_mep_note(b, b.scheduler or _scheduler(app)) for b in blocks)


# --- a stop with no endpoint bound ------------------------------------------------------------------------------------


# an endpoint's stop and its ask: its scratch context, and when the stop's budget started (after its setup)
Stopper = Callable[[AppCtx, float], Awaitable[EndpointStatus]]
Asker = Callable[[AppCtx, float], Awaitable[EndpointStatus | None]]


@dataclass
class _Target:
    """One recorded endpoint a cold stop goes to: its records, and the scratch context bound to it (None: it cannot be
    reached from here, `part` saying why)."""

    eid: str
    recs: list[dict]
    scratch: AppCtx | None = None
    part: EndpointStatus | None = None
    failed: bool = False   # its stop raised: `part` says so
    done: bool = False     # a read closed every record there: nothing to stop


def _to_stop(app: AppCtx) -> tuple[list[dict], dict, str | None]:
    """The open records a stop with nothing bound goes to, and whose each is (`_whose`) — this server's own
    facility-endpoint blocks aside: they are its `left_blocks` (a detach keeps them; their walltime prunes them) —, and
    those on an endpoint the session is connected to as another facility: a stop there ends them, and this one's answer
    names them (hpc_bridge.elsewhere). A running server's there stay: no stop of this session's ends them, so this one
    names them. A call that names its facility goes to that one's records alone.
    (rows, whose, why the record could not be read)."""
    rows, problem = _records(app)
    connected = {c.state.endpoint_id for c in app.facility_manager.contexts if c is not app.here}
    whose = {(r["endpoint_id"], r["request"]): _whose(app, r) for r in rows
             if app.call.named is None or r.get("facility") == app.call.named}
    rows = [r for r in rows if (w := whose.get((r["endpoint_id"], r["request"]))) is not None
            and (w == "live" or r["endpoint_id"] not in connected)]
    return [r for r in rows if not (r.get("mep") and whose[(r["endpoint_id"], r["request"])] == "mine")], whose, problem


def left_here(app: AppCtx) -> list[str]:
    """The blocks other servers left on the SSH endpoint `app` is on that may still bill, by the record: each by its
    scheduler job, or its block request where no job is known. Not a running server's of this machine (its own stop
    releases it), nor a facility endpoint's (a connect puts those with its `left_blocks`: `mep_left`)."""
    if (eid := app.state.endpoint_id) is None:
        return []
    return [str(r["job"] or r["request"]) for r in _records(app, eid)[0]
            if not r.get("mep") and _whose(app, r) in ("earlier", "elsewhere")]


def stop_endpoints(app: AppCtx) -> set[str]:
    """The recorded endpoints a stop with nothing bound stops (`stop_cold`): none of whose records is held by a server
    that still runs or by another machine. Empty when the record cannot be read. (Records past their walltime close,
    as every read of them does.)"""
    rows, whose, problem = _to_stop(app)
    if problem is not None:
        return set()
    held = {r["endpoint_id"] for r in rows if whose[(r["endpoint_id"], r["request"])] in ("live", "elsewhere")}
    return {r["endpoint_id"] for r in rows} - held


def stop_facilities(app: AppCtx) -> frozenset[str] | None:
    """The facilities a stop with nothing bound is about: those of the records it goes to (`_to_stop`). None where it is
    about none — no record, one that names no facility, or a record that could not be read."""
    rows, _whose_each, problem = _to_stop(app)
    keys = {r.get("facility") for r in rows}
    return frozenset(str(k) for k in keys) if keys and None not in keys and problem is None else None


def on_record(app: AppCtx) -> tuple[list[EarlierBlock], list[EndpointStatus], str | None]:
    """Every block the record names that may still bill, any endpoint's and any session's, unverified — for a teardown
    with nothing bound, which reaches none of them and names them. (The blocks a stop_endpoint here goes to; what is
    said of each endpoint it leaves alone, where another server that runs holds one; why the record could not be
    read.)"""
    rows, whose, problem = _to_stop(app)
    held: dict[str, list[dict]] = {}
    for r in rows:
        if whose[(r["endpoint_id"], r["request"])] in ("live", "elsewhere"):
            held.setdefault(r["endpoint_id"], []).append(r)
    kept = [_held_part(eid, [r for r in rows if r["endpoint_id"] == eid], its, whose, op="teardown")
            for eid, its in held.items()]
    return [_block(r, verified=False) for r in rows if r["endpoint_id"] not in held], kept, problem


async def stop_cold(app: AppCtx, stop: Stopper, ask: Asker | None = None,
                    login_of: Callable[[AppCtx], LoginRunner] | None = None, *,
                    also: EndpointStatus | None = None, setup_s: float | None = None) -> EndpointStatus | None:
    """stop_endpoint with no endpoint bound (a fresh server's first call, a startup pin before its first block): the
    blocks the record names — this server's, and earlier servers' that are gone — are reached again, each endpoint on a
    scratch context bound to it for this call alone (nothing stays bound here), and get the WHOLE stop a bound endpoint
    gets (`stop`: stopping._stop_endpoint_rest with every answer the call carries — jobs=, campaigns= — its campaigns
    and their release scope, its Jobs-mode keep/cancel, its busy refusal; review round 1's blocker: the block release
    alone had cancelled a pool unasked). What any of them would ASK
    (`ask`: stopping._stop_question, read only, with the same answers: every kind of each in one question) is asked
    first, for all of them, as ONE question (`questions`), and then nothing is changed anywhere; an ask that fails still
    lets that endpoint's stop run (review round 2), and that stop's own reads decide, as a bound stop's do: `down` only
    when they read nothing of ours billing, what they find kept and named, never ended unasked (the branch's review
    round 1). A block of another server that still runs, or of another machine, is named and
    left alone — another machine's is first read against the scheduler (`login_of`: the scratch's login runner), and
    closed when gone. The session's lock is held throughout: a connect and a confirmation meanwhile cannot have their
    new block released under them. None: nothing on record, or an endpoint got bound meanwhile (the caller's bound
    stop). `down` with spend_stopped true only when every endpoint's stop said so.

    `also`: a question the caller asks itself, outside any one endpoint (its swarms: stopping._cold_swarms), asked with
    theirs — even when none can be reached — before anything is changed anywhere.

    `stop` and `ask` get the scratch and when this stop's budget starts: once its setup is done — the session's lock,
    then each endpoint's facility, login and read of another machine's records (`_target`), all of them side by side —
    which takes at most `setup_s` from the call's start (the branch's review round 4: the budget had started before it,
    so a slow setup left the ask's and the Jobs-mode step's reads no time, and nothing bounded the setup; round 5: one
    after another, one slow endpoint's setup had left every later one no time). An endpoint whose setup did not finish
    in it (or raised), or every one while the lock is held past it, is named as `_target` names it (`_not_reached`):
    another server's block as that server's, the rest as not reached — never stopped blind, never `down`."""
    until = None if setup_s is None else time.monotonic() + setup_s
    rows, whose, problem = _to_stop(app)
    if problem is not None:
        return EndpointStatus(status="draining", block_state="cold", notice=_earlier_unread_stop(problem))
    if not rows:
        return None
    by_eid = {e: [r for r in rows if r["endpoint_id"] == e] for e in dict.fromkeys(r["endpoint_id"] for r in rows)}
    try:   # (a free lock is taken at once, whatever is left: no wait to bound)
        await (asyncio.wait_for(app.lock.acquire(), _setup_left(until)) if app.lock.locked() else app.lock.acquire())
    except TimeoutError:
        return _combined([_not_reached(eid, recs, whose, _LOCK_HELD) for eid, recs in by_eid.items()])
    targets = [_Target(eid, recs) for eid, recs in by_eid.items()]
    try:
        if app.state.endpoint_id is not None:
            return None
        # side by side, each within what is left of the setup's time: one endpoint's slow setup never takes another's
        # (the branch's review round 5: one after another, a slow one had left every later one none, on every call)
        await asyncio.gather(*(_set_up(app, t, whose, login_of, until) for t in targets))
        t0 = time.monotonic()   # this stop's budget starts here
        reach = [t for t in targets if t.scratch is not None and t.part is None and not t.done]
        asked = [q for q in await asyncio.gather(*(_guarded(t, ask, t0, read=True) for t in reach))
                 if q is not None and q.status == "needs_confirmation"] if ask is not None else []
        if also is not None:   # alone, it is led by what the record names where the stop goes (review round 1)
            asked.append(also if asked or not reach else _led(reach, also))
        if asked:
            return questions(asked)
        reach = [t for t in reach if not t.failed]
        done = await asyncio.gather(*(_guarded(t, stop, t0) for t in reach))
        for t, st in zip(reach, done, strict=True):
            t.part = _cold_part(t, st)
        parts = [t.part for t in targets if t.part is not None]
        return _combined(parts) if parts else None   # every record closed by its read: nothing was on record
    finally:
        try:
            for t in targets:
                if t.scratch is not None:
                    await _close(t.scratch)
        finally:
            app.lock.release()


_LOCK_HELD = ("another hpc-bridge operation of this session (a connect, a bring-up) held it past the time this stop "
              "has to start — call stop_endpoint again in a little while")
_SETUP_OUT = ("this stop's time to reach it ran out (its facility, its Globus login or a read of the scheduler was "
              "slow) — call stop_endpoint again")


def _setup_left(until: float | None) -> float | None:
    """What is left of the setup's time (`stop_cold`), or None: no bound."""
    return None if until is None else max(0.0, until - time.monotonic())


async def _set_up(app: AppCtx, t: _Target, whose: dict, login_of: Callable[[AppCtx], LoginRunner] | None,
                  until: float | None) -> None:
    """One recorded endpoint's setup (`_target`) within what is left of the setup's time; past it, or raised, named as
    not reached (`_not_reached`) — never a tool error that leaves the others unsaid, as a stop that raises is not
    (`_guarded`). A scratch it had bound is closed with the others, once the stop is done."""
    try:
        await asyncio.wait_for(_target(app, t, whose, login_of), _setup_left(until))
        return
    except TimeoutError:
        why = _SETUP_OUT
    except Exception as exc:  # noqa: BLE001 - said: the endpoint is named
        why = f"reaching it failed ({type(exc).__name__}: {str(exc)[:160]})"
    if t.recs:
        t.part = _not_reached(t.eid, t.recs, whose, why)
    else:   # its read had closed every record there: nothing of it is left to stop
        t.done = True


def _not_reached(eid: str, recs: list[dict], whose: dict, why: str) -> EndpointStatus:
    """A recorded endpoint a cold stop's setup did not reach in its time (the session's lock held past it, or its own
    setup slow), named as `_target` names it: what another server holds — one of this machine that still runs, or
    another machine's — as that server's, left alone (`_held_part`); else not reachable from here, and why (the
    branch's review round 5: every record had been named an earlier session's, with how to release it)."""
    if held := [r for r in recs if whose[(eid, r["request"])] in ("live", "elsewhere")]:
        return _held_part(eid, recs, held, whose)
    return _unreachable([_block(r, verified=False) for r in recs], recs[-1].get("facility"), eid, _host(recs), why)


def _held_part(eid: str, recs: list[dict], held: list[dict], whose: dict, problem: str | None = None, *,
               op: str = "stop") -> EndpointStatus:
    """An endpoint's records that another server holds (`held`, of its records `recs`), named and left alone: one of
    this machine that still runs — its own stop releases them; another machine's — the user can end them by their id.
    `problem`: why the record could not be read again."""
    here = all(whose[(eid, r["request"])] == "live" for r in held)
    blocks = [_block(r, verified=False) for r in held]
    notice = _earlier_live_stop(blocks, here=here, op=op)
    if not here:   # another machine's: the user can still end it by its id
        notice += _earlier_user_cancel(blocks, recs[-1].get("scheduler"), _host(recs))
    if problem is not None:
        notice += f" The record of billed blocks could not be read again ({problem})."
    return EndpointStatus(status="draining", block_state="warm", endpoint_id=eid,
                          block_job_id=next((b.job for b in blocks if b.job), None), notice=notice)


async def _target(app: AppCtx, t: _Target, whose: dict,
                  login_of: Callable[[AppCtx], LoginRunner] | None) -> _Target:
    """A recorded endpoint (`t`, its records): reachable — a scratch context bound to it; held by a server that still
    runs, or of another machine (read first against the scheduler where it can be, and closed when gone) — named, left
    alone; else why it cannot be reached from here (`part`)."""
    eid, recs = t.eid, t.recs
    facility, host = recs[-1].get("facility"), _host(recs)
    entry: CatalogEntry | None = None
    try:
        fac, entry, why = await _facility(app, recs)
        if fac is not None and app.login_flow is not None and await asyncio.to_thread(app.login_flow.login_required):
            fac, why = None, "this session has no Globus login to reach it"
    except Exception as exc:  # noqa: BLE001 - said: the endpoint is named, never a tool error
        fac, why = None, f"checking how to reach it failed ({type(exc).__name__}: {str(exc)[:160]})"
    if fac is not None:
        mep_left = [_left(_block(r, verified=False)) for r in recs if r.get("mep")]
        t.scratch = _scratch(app, fac, eid, facility, bound_entry=entry, left_blocks=mep_left)
    held = [r for r in recs if whose[(eid, r["request"])] in ("live", "elsewhere")]
    problem: str | None = None
    if (held and t.scratch is not None and login_of is not None and facility_caps(t.scratch).can_meter_scheduler
            and not any(whose[(eid, r["request"])] == "live" for r in held)):
        # another machine's records: read against the scheduler, so one whose block is gone is closed, not left to
        # keep every cold stop draining (review round 2)
        try:
            await verify(t.scratch, eid, login_of(t.scratch))
        except Exception:  # noqa: BLE001 - unread: they stay named
            pass
        left, problem = _records(app, eid)
        if problem is None:   # a record that cannot be read again keeps every row: never `down` on a read that failed
            still = {r["request"] for r in left}
            held = [r for r in held if r["request"] in still]
            t.recs = [r for r in recs if r["request"] in still]
    if held:
        t.part = _held_part(eid, recs, held, whose, problem)
        return t
    if not t.recs:   # every record there was closed by the read: nothing of it is left to stop
        t.part = None
        if t.scratch is not None:
            await _close(t.scratch)
            t.scratch = None
        t.done = True
        return t
    if t.scratch is None:
        blocks = [_block(r, verified=False) for r in t.recs]
        t.part = _unreachable(blocks, facility, eid, host, why or "the record does not say how to reach it")
    return t


async def _guarded(t: _Target, call: Callable[[AppCtx, float], Awaitable[EndpointStatus | None]], t0: float, *,
                   read: bool = False) -> EndpointStatus | None:
    """One endpoint's ask or stop: what its stop raised is that endpoint's `draining`, with the reason — never a tool
    error that leaves the others unsaid (review round 1). An ask that failed asks nothing: that endpoint's stop runs all
    the same (review round 2: it had been left unreleased while the others were released), and its own reads decide —
    what they find is kept and named, what they cannot read is never `down` (`sched_jobs.unconfirmed`,
    `sched_jobs.ledger_unreadable`; a stop that raises is this endpoint's `draining`)."""
    assert t.scratch is not None
    try:
        return await call(t.scratch, t0)
    except Exception as exc:  # noqa: BLE001
        why = f"{type(exc).__name__}: {str(exc)[:160]}" if str(exc) else type(exc).__name__
        if read:
            print(f"hpc-bridge: the stop's ask could not read endpoint {t.eid} ({why}); its stop's own reads decide",
                  file=sys.stderr)
            return None
        blocks = [_block(r, verified=False) for r in t.recs]
        t.part = _unreachable(blocks, t.recs[-1].get("facility"), t.eid, _host(t.recs),
                              f"the stop there failed ({why})")
        t.failed = True
        return t.part


def _led(reach: list[_Target], q: EndpointStatus) -> EndpointStatus:
    """The caller's own question (`also`) asked alone, led by what the record names where this stop goes: the blocks
    its answer releases (as an endpoint's own question was when the swarms were asked there: review round 1)."""
    leads = [([_block(r, verified=False) for r in t.recs], t.recs[-1].get("facility"), t.eid) for t in reach]
    q.notice = _earlier_cold_leads(leads) + (q.notice or "")
    q.block_job_id = q.block_job_id or next((b.job for blocks, _f, _e in leads for b in blocks if b.job), None)
    return q


def _cold_part(t: _Target, st: EndpointStatus | None) -> EndpointStatus | None:
    """A reached endpoint's stop, led by what the record named there; `down` with spend_stopped true only on that stop's
    own — an offline endpoint's orphaned `down` is no confirmation, nor is an unconfirmed release: `draining`, with the
    user's own cancel of the job on record. A release that closed every record there was confirmed (`end_endpoint`):
    an answer `draining` for the work it kept (a job, a campaign) never says otherwise of the block (review
    round 1: it had added "NOT confirmed stopped for the block on record" right after "released 40"). Its
    `spend_stopped` is then unknown (None), unless the stop said false: a task of ours still pending there (an offline
    endpoint's `draining`, stopping._orphaned_stop) keeps it false."""
    if st is None or t.failed:
        return t.part
    blocks = [_block(r, verified=False) for r in t.recs]
    if any(b.mep for b in blocks):   # a facility endpoint: no cancel channel; its answer names what may still bill
        st.notice = _earlier_cold_lead(blocks, t.recs[-1].get("facility"), t.eid, reached=None) + (
            st.notice or "")
        return st
    out = st.model_copy()
    left, problem = _records(t.scratch, t.eid) if t.scratch is not None else ([], "not reached")
    released = problem is None and not left
    reached = (st.status == "down" and st.spend_stopped is True) or st.status in ("up", "needs_confirmation") \
        or released
    ok = out.status == "down" and out.spend_stopped is True
    out.notice = _earlier_cold_lead(blocks, t.recs[-1].get("facility"), t.eid, reached=reached
                                            ) + (out.notice or "")
    if not ok and st.status not in ("up", "needs_confirmation"):
        out.status = "draining"   # not reached, not confirmed, or work kept: never `down`
        if not released:
            if out.spend_stopped is not False:   # unknown — but a task of ours pending there keeps it false
                out.spend_stopped = None
            if "NOT confirmed" not in out.notice:
                out.notice += " Spend is NOT confirmed stopped for the block on record."
            out.notice += _earlier_user_cancel(blocks, t.recs[-1].get("scheduler"), _host(t.recs))
    out.block_job_id = st.block_job_id or next((b.job for b in blocks if b.job), None)
    return out


def questions(qs: list[EndpointStatus]) -> EndpointStatus:
    """Several stop questions as ONE, asked before anything is changed anywhere — several kinds'
    (stopping._stop_question) or several recorded endpoints' (`stop_cold`): every one's words, its jobs and swarms,
    and the answers each asks for (stopping._whole_call then names the one call that carries them all), and the
    endpoint and block job each names when they all name the same one. One question is returned as it is."""
    if len(qs) == 1:
        return qs[0]
    notices_ = list(dict.fromkeys((q.notice or "").strip() for q in qs))
    eids = {q.endpoint_id for q in qs}
    blocks = {q.block_job_id for q in qs if q.block_job_id}
    out = EndpointStatus(status="needs_confirmation", block_state="cold",
                         endpoint_id=next(iter(eids)) if len(eids) == 1 else None,
                         block_job_id=next(iter(blocks)) if len(blocks) == 1 else None,
                         notice=" Also: ".join(notices_))
    out.jobs, out.swarms = _lists(qs)
    out._asks = _asked(qs)
    return out


def _asked(parts: list[EndpointStatus]) -> tuple[str, ...]:
    """The answers every part asks for, each once (the whole call is named from them: stopping._whole_call)."""
    return tuple(dict.fromkeys(k for p in parts for k in p._asks))


def _lists(parts: list[EndpointStatus]) -> tuple[list[Any], list[Any]]:
    """Every part's Jobs-mode jobs and swarms. A job or a swarm once, by its id: the same jobs are every endpoint's
    answer, and so is a swarm of the caller's own (`swarm_sched.for_stop`)."""
    jobs: dict[str, Any] = {}
    swarms: dict[str, Any] = {}
    for p in parts:
        for j in p.jobs or []:
            jobs.setdefault(str(getattr(j, "job_id", None) or id(j)), j)
        for s in p.swarms or []:
            swarms.setdefault(str(getattr(s, "swarm_id", None) or id(s)), s)
    return list(jobs.values()), list(swarms.values())


def combined(parts: list[EndpointStatus]) -> EndpointStatus:
    """Several endpoints' stops as one answer."""
    return _combined(parts)


async def _facility(app: AppCtx, recs: list[dict]) -> tuple[Any, CatalogEntry | None, str | None]:
    """The facility to reach a recorded endpoint through: built from the catalog entry it was bound from (no SSH: an SSH
    facility's build reads ~/.ssh/config and the login-node pin), else the bound one when it is that facility (a
    startup pin; the record keys it as the session does, `facility_key`). (facility, the entry, why not)."""
    raw = next((r["entry"] for r in reversed(recs) if r.get("entry")), None)
    if raw:
        try:
            entry = CatalogEntry.model_validate_json(raw)
            return await asyncio.to_thread(binding._facility_from_entry, entry, account=""), entry, None
        except Exception as exc:  # noqa: BLE001 - said: the endpoint is then named, not reached
            return (None, None,
                    f"its facility could not be built from the record ({type(exc).__name__}: {str(exc)[:160]})")
    facility = recs[-1].get("facility")
    if not _no_facility_bound(app) and facility and facility_key(app) == facility:
        return app.facility, None, None
    return None, None, "the record does not say how to reach it"


def _scratch(app: AppCtx, fac: Any, eid: str | None, facility: str | None, **kw: Any) -> AppCtx:
    """A context bound to one recorded endpoint for this stop alone (the session stays as it was). Pass the recorded
    entry as `bound_entry`: the scratch is then keyed by its catalog id (`facility_key`), as the session's envelopes,
    hand submits and jobs are (review round 6, N3). The session's stewards flags go with it (AppCtx.stewards and
    .telemetry; the default is on): a session started with stewards off gets no steward call from such a stop either."""
    from . import stewards

    return AppCtx(facility=stewards.bind_facility(fac, app.stewards), profile=app.profile, machine=facility,
                  state=EndpointState(endpoint_id=eid, reused=eid is not None),
                  scratch_root=binding._resolve_scratch_root(fac), charge_factor=app.charge_factor,
                  runner_factory=app.runner_factory, login_flow=app.login_flow, ledger=app.ledger,
                  session_token=app.session_token, batch_owner=app.batch_owner, batch_autoloop=False,
                  stewards=app.stewards,
                  reconciler=app.reconciler,   # (a loop it starts ends with the server)
                  telemetry=app.telemetry, **kw)


async def _close(scratch: AppCtx) -> None:
    for rt in scratch.shapes.values():
        if rt.runner is not None:
            rt.runner.close()


def _host(recs: list[dict]) -> str | None:
    raw = next((r["entry"] for r in reversed(recs) if r.get("entry")), None)
    try:
        return json.loads(raw).get("ssh_host") if raw else None
    except (ValueError, AttributeError):
        return None


def _unreachable(blocks: list[EarlierBlock], facility: str | None, eid: str, host: str | None,
                 why: str) -> EndpointStatus:
    return EndpointStatus(status="draining", block_state="warm", endpoint_id=eid,
                          block_job_id=next((b.job for b in blocks if b.job), None),
                          notice=_earlier_unreachable(blocks, facility, eid, host, why))


def _combined(parts: list[EndpointStatus]) -> EndpointStatus:
    """Several stops as one answer: the worst status, spend_stopped true only when every part's was, and every part's
    Jobs-mode jobs and swarms (review round 2: jobs had been dropped; the 2026-12 modelling
    review: swarms too), and their jobs on other facilities (#368: `jobs_elsewhere`, less any a part names as its
    own)."""
    if len(parts) == 1:
        return parts[0]
    rank = {"up": 0, "draining": 1, "down": 2}
    worst = min(parts, key=lambda p: rank.get(p.status, 1))
    stopped = [p.spend_stopped for p in parts]
    out = EndpointStatus(
        status=worst.status, block_state=worst.block_state, endpoint_id=None,
        block_job_id=next((p.block_job_id for p in parts if p.block_job_id), None),
        spend_stopped=True if all(s is True for s in stopped) else (False if False in stopped else None),
        notice=" Also: ".join((p.notice or "").strip() for p in parts))
    out.jobs, out.swarms = _lists(parts)
    # another facility's jobs (#368): each once, and never one that a part names as its own
    mine = {j.job_id for j in out.jobs}
    away: dict[str, Any] = {}
    for p in parts:
        for j in p.jobs_elsewhere:
            if j.job_id not in mine:
                away.setdefault(j.job_id, j)
    out.jobs_elsewhere = list(away.values())
    out._asks = _asked(parts)
    return out
