"""The services that programs on our nodes advertise: a port another job can use (vault `Modules/services.md`).

A program on a node writes a name and a port to the services file of its job; the node program there checks whether
something listens and sends the node's whole list when it changes, and every 300 s (a `services` event). This module

- keeps such an event as a mailbox read hands it over (`clean_services`, `take`), whichever read that is and whether
  telemetry is on or not: it comes from a program on a node, so every field is checked again. A service is where the
  NODE is (`fabric_host`, as the node resolved its own address): an entry that says a host of its own is refused, so
  no program can send a client to another machine;
- says what is advertised now (`known`), by joining the ledger's rows with what it knows of the job, block, swarm or
  campaign that holds each node. The scheduler's word ends a service, not a goodbye from it;
- answers status(detail="services") (`answer`), and gives a job's, a swarm's and node_telemetry's answers and the
  user's page their short lists (`attach`, `of_record`).

A service is `stale` when we have not read its mailbox lately, or its own node went quiet (`_quiet`). A record whose
services file nothing reads is said to be one, never to advertise nothing. It starts, changes and bills nothing."""
from __future__ import annotations

import ipaddress
import math
import re
import shlex
import sqlite3
import time
import uuid
from collections import Counter
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

from . import config, ledger_session
from .agents import Agent
from .context import AppCtx, facility_caps, facility_key
from .ledger import JOB_LIVE, Ledger, LedgerError
from .models import BatchStatus, ServiceInfo

if TYPE_CHECKING:
    from .telemetry_view import _Look, _Scope

# what a node may advertise (the node program's own bounds, checked again here)
NAME = re.compile(r"[A-Za-z0-9_.-]{1,48}")   # a service's name, and a `meta` key
PROTOCOLS = ("tcp", "http", "grpc")
SERVICES_A_NODE = 8       # …or, of a node cut into slices, each slice
SERVICES_KEPT = 64        # …and one list, whoever's its entries are
META_KEYS = 8
_WHOLE_MAX = 2 ** 53      # an integer past this is not the same number in JSON's readers

READ_AGAIN_S = 2.0        # a mailbox read this lately is not read again for the next ask
QUIET_S = 900.0           # a node says its list again every 300 s: nothing of it in three of those is silence
RUN_SKEW_S = 60.0         # a node of a run starts at most this long before its lead does (two nodes' clocks)
FORWARD_S = 5.0           # the look for an SSH connection already open, in all
LIMIT_MAX = 50            # services in one answer, at most
SHOWN_MAX = 16            # …and of one record, in an answer that is about something else (`cut`)

_Key = tuple[str, str]    # a record: its kind and its ref (as steward_box and telemetry.by_holder key them)


# ---- what comes off the exchange -------------------------------------------------------------------------------------

def clean_services(ev: Any) -> dict[str, Any] | None:
    """A node program's `services` event as the ledger keeps it, or None when it is not one (schema v1: `agent` a
    UUID, `seq` an int >= 1, `services` a list). An entry that is no use is left out, and said to be (`unread`)."""
    if not isinstance(ev, dict) or ev.get("v") != 1 or ev.get("kind") != "services":
        return None
    seq, said = ev.get("seq"), ev.get("services")
    if not _whole(seq, 1, 2 ** 63 - 1) or not isinstance(said, list):
        return None
    if (agent := _uuid(ev.get("agent"))) is None:
        return None
    from .telemetry import NODES_MAX, _bounded

    unread = ev.get("unread") is True or len(said) > SERVICES_KEPT
    services = []
    of: Counter[int] = Counter()   # how many each slice has here (a whole node is its slice 0)
    for entry in said[:SERVICES_KEPT]:
        one, whole = _entry(entry)
        unread = unread or not whole
        if one is None:
            continue
        of[one.get("slice", 0)] += 1
        if of[one.get("slice", 0)] > SERVICES_A_NODE:
            unread = True
        else:
            services.append(one)
    host = _host(ev.get("host"))
    out: dict[str, Any] = {"agent": agent, "seq": seq, "t": _bounded(ev.get("t"), 1e12), "host": host,
                           "fabric_host": _address(ev.get("fabric_host")), "services": services}
    if unread:
        out["unread"] = True
    if _whole(ev.get("node"), 0, NODES_MAX):
        out["node"] = ev["node"]
    if (lead := _uuid(ev.get("lead"))) is not None:
        out["lead"] = lead
    return out


def _whole(v: Any, lo: int, hi: int) -> bool:
    return isinstance(v, int) and not isinstance(v, bool) and lo <= v <= hi


def _uuid(v: Any) -> str | None:
    try:
        return str(uuid.UUID(v)) if isinstance(v, str) else None
    except ValueError:
        return None


def _host(v: Any) -> str | None:
    """A node's name, or None for what does not look like one."""
    from .telemetry import _HOST

    return v if isinstance(v, str) and _HOST.fullmatch(v) else None


def _address(v: Any) -> str | None:
    """Where other nodes reach the node, as it resolved it: an address or a host name. None for anything else, and for
    one that would send a client to its own machine or to none (loopback, 0.0.0.0, link-local, multicast)."""
    if not isinstance(v, str) or "%" in v:
        return None
    try:
        ip = ipaddress.ip_address(v)
    except ValueError:
        last = v.lower().rstrip(".").rpartition(".")[2]
        # (a last label of digits alone is an address written short: 127.1 is 127.0.0.1)
        return None if _host(v) is None or last == "localhost" or last.isdigit() or last.startswith("0x") else v
    seen = getattr(ip, "ipv4_mapped", None) or ip
    nowhere = seen.is_loopback or seen.is_unspecified or seen.is_link_local or seen.is_multicast
    return None if nowhere else str(ip)


def _entry(raw: Any) -> tuple[dict[str, Any] | None, bool]:
    """One service, checked, and whether all of it was of use (`slice`: where it is, on a node cut into slices;
    `fence`: whose, on a swarm's node, by the handle that its slice's holder has). None: it is no service, or names a
    host."""
    from .counterpart import SESSION
    from .telemetry import SLICES_MAX

    if not isinstance(raw, dict) or "host" in raw:
        return None, False
    name, listening = raw.get("name"), raw.get("listening")
    of, fence = raw.get("slice"), raw.get("fence")
    if not (isinstance(name, str) and NAME.fullmatch(name) and _whole(raw.get("port"), 1, 65535)
            and (of is None or _whole(of, 0, SLICES_MAX - 1))
            and (fence is None or (isinstance(fence, str) and SESSION.fullmatch(fence)))
            and raw.get("protocol") in PROTOCOLS and isinstance(raw.get("ready"), bool)
            and (listening is None or isinstance(listening, bool)) and isinstance(raw.get("loopback_only"), bool)):
        return None, False
    meta, whole = _meta(raw.get("meta", {}))
    return {"name": name, "port": raw["port"], "protocol": raw["protocol"], "ready": raw["ready"],
            "listening": listening, "loopback_only": raw["loopback_only"], "meta": meta,
            **({} if of is None else {"slice": of}), **({} if fence is None else {"fence": fence})}, whole


def _meta(raw: Any) -> tuple[dict[str, bool | int | float], bool]:
    """A service's `meta`, checked, and whether all of it was of use: numbers and booleans under short names, never
    text (what a program writes there is read by an agent)."""
    if not isinstance(raw, dict) or len(raw) > META_KEYS:
        return {}, False
    kept: dict[str, bool | int | float] = {}
    for k, v in raw.items():
        if not isinstance(k, str) or not NAME.fullmatch(k):
            continue
        if isinstance(v, bool) or _whole(v, -_WHOLE_MAX, _WHOLE_MAX) or (isinstance(v, float) and math.isfinite(v)):
            kept[k] = v
    return kept, len(kept) == len(raw)


def take(led: Ledger, kind: str, ref: str, ev: Any, at: float) -> bool:
    """One message off the mailbox of record (`kind`, `ref`), read at `at` (our clock), kept where it is a `services`
    event newer than the one the ledger has of that node program. True when it was. It moves no steward row and is no
    evidence of a job's state. Never raises: it is no reason that a read of the evidence beside it fails."""
    got = clean_services(ev)
    if got is None:
        return False
    try:
        return led.keep_services(kind, ref, got, at)
    except (LedgerError, sqlite3.Error):
        return False


# ---- what is advertised now ------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Node:
    """A node that said what it advertises, and what the ledger says of the record that holds it: `key` (its kind and
    ref), its scheduler job's row (`job`) and, a swarm's, the swarm. `idx`: its index in its job. `ended`: its job or
    block is over, or the program there belongs to an earlier run of it."""

    key: _Key
    facility: str | None
    job: str | None
    swarm: str | None
    idx: int | None
    name: str | None
    address: str | None
    services: tuple[dict[str, Any], ...]
    unread: bool
    ended: bool
    stale: bool
    said_at: float   # when it said it (`_said_at`)…
    age_s: int       # …and how long ago that is, in whole seconds
    left_s: int | None


def known(led: Ledger, now: float, only: Collection[_Key] | None = None, *, sampled: bool = True) -> list[Node]:
    """The nodes that ever said what they advertise and whose record the ledger still has (`only`: those of these
    records), as the ledger has them now. `sampled`: telemetry is on, so a node's samples are a word of it too. Reads
    the ledger only."""
    from . import telemetry

    if not led.has_services():
        return []
    blocks = telemetry.node_job_records(led, now - telemetry.KEEP_S)
    rows = led.services_rows(None if only is None else [
        *only, *(("job", name) for name, (kind, ref, _j) in blocks.items() if (kind, ref) in only)])
    said: dict[_Key, list[dict[str, Any]]] = {}
    for r in rows:   # (oldest read first)
        said.setdefault((str(r["kind"]), str(r["ref"])), []).append(r)
    out: list[Node] = []
    for (kind, ref), theirs in said.items():
        if kind == "job" and ref in blocks:
            to, name, job = blocks[ref]
            if only is None or (to, name) in only:
                out += _of_node_job(led, (to, name), job, theirs, now, sampled)
        elif _recorded(led, kind, ref):
            rec = telemetry._record(led, kind, ref, now)
            if rec.get("swarm"):
                out += _of_swarm(led, ref, rec, theirs, now, sampled)
            else:
                out += _of_stewards(led, (kind, ref), rec, theirs, now, sampled)
    return sorted(out, key=lambda n: (n.ended, n.facility or "", n.key, n.idx or 0, n.name or ""))


def _recorded(led: Ledger, kind: str, ref: str) -> bool:
    return (led.job(ref) if kind == "job" else led.block_record(ref) if kind == "block" else led.campaign(ref)) \
        is not None


def _node(key: _Key, r: Mapping[str, Any], rec: Mapping[str, Any], now: float, **of: Any) -> Node:
    body, said_at = r.get("body") or {}, _said_at(r)
    return Node(**{"key": key, "facility": rec.get("facility"), "job": key[1] if key[0] == "job" else None,
                   "swarm": None, "idx": body.get("node"), "name": r.get("host"),
                   # (its own name stands in for an address it could not say, where that name leads to it)
                   "address": r.get("fabric_host") or _address(r.get("host")),
                   "services": tuple(body.get("services") or ()), "unread": bool(body.get("unread")),
                   "said_at": said_at, "age_s": max(0, round(now - said_at)), **of})


def _theirs(service: Mapping[str, Any], holder: str | None, ended: bool) -> bool:
    """Is it the service of its slice's `holder` (a handle; None: nobody holds the slice)? By the name the node says
    with it, never by a time: the node's clock is not ours. A node program of an earlier version names nobody, and its
    services are listed as they were; so are those of a node that ended, whose slices nobody holds."""
    return service.get("fence") in (None, holder) or (ended and holder is None)


def _said_at(r: Mapping[str, Any]) -> float:
    """When the node said it, by its own clock; never later than our read of it."""
    at, t = float(r["at"]), r.get("t")
    return min(at, float(t)) if isinstance(t, int | float) else at


def _left(began: Any, walltime: Any, now: float) -> int | None:
    """Seconds left of a walltime that began at `began`. None: not known."""
    ok = all(isinstance(v, int | float) and v > 0 for v in (began, walltime))
    return max(0, round(float(began) + float(walltime) - now)) if ok else None


def _over(rec: Mapping[str, Any], heard: float) -> bool:
    """The record is over: the scheduler's word, or its walltime ran out with no word of its end since — a guess, which
    what the node said after it beats."""
    bound = rec.get("ran_out")
    return heard <= float(bound) if bound is not None else bool(rec.get("ended"))


def _silent(read_at: float, heard: float, now: float, allowed_s: float) -> bool:
    """What we know of the node is old: no read of its mailbox succeeded lately, or it had sent nothing for `allowed_s`
    when the last one did (`heard`: its last word)."""
    from .stewards import SILENT_S

    return now - read_at > SILENT_S or read_at - heard > allowed_s


def _quiet(led: Ledger, r: Mapping[str, Any], read_at: Any, sampled: bool, now: float) -> bool:
    """`_silent`, of a node whose program has no heartbeat of its own, by its OWN last word and no other node's: its
    samples, or where there are none the list itself. `read_at`: its mailbox's last good read."""
    last = _last_sample(led, str(r["agent"]), sampled)
    heard, allowed_s = (max(_said_at(r), last[0]), last[1]) if last else (_said_at(r), QUIET_S)
    return _silent(max(float(r["at"]), float(read_at or 0.0)), heard, now, allowed_s)


def _last_sample(led: Ledger, agent: str, sampled: bool) -> tuple[float, float] | None:
    """When the node program's newest sample was read, and how long it may be silent: three of its periods."""
    from . import telemetry
    from .stewards import SILENT_S

    if not sampled or (s := led.last_sample(agent)) is None:
        return None
    every = telemetry._period([telemetry.point(float(s["at"]), s.get("t"), s.get("body") or {})])
    return float(s["at"]), max(SILENT_S, telemetry.SILENT_PERIODS * every)


def _of_stewards(led: Ledger, key: _Key, rec: Mapping[str, Any], rows: Iterable[dict[str, Any]], now: float,
                 sampled: bool) -> list[Node]:
    """A record watched by stewards (submit_job's jobs, a facility endpoint's blocks): each steward's own node, and the
    others of its job, whose node programs name the steward they stand beside (`lead`): its run is theirs and its end
    ends them, but its heartbeat says nothing of whether they are still there."""
    from .stewards import SILENT_S

    box = led.steward_box(*key) or {}
    runs = led.stewards_of(*key)
    # the current run's steward: the newest started of each scheduler job (an array's tasks have one each)
    newest = {str(s.get("native") or ""): s for s in runs if s.get("started_at") is not None}
    out = []
    for r in rows:
        lead, at = (r.get("body") or {}).get("lead"), float(r["at"])
        agent = str(lead or r["agent"])
        run = next((s for s in runs if s["agent"] == agent), {})
        rivals = [s for native, s in newest.items() if not run.get("native") or native == run["native"]]
        # (a steward whose `started` never came: of the current run unless another started since)
        current = any(s["agent"] == agent for s in rivals) if run.get("started_at") is not None else \
            all(float(s["started_at"]) <= at for s in rivals)
        heard = max(at, float(run.get("last_heard") or 0.0))
        ended = (not current or run.get("state") in ("exited", "ending") or box.get("closed_at") is not None
                 or _over(rec, heard))
        end = run.get("end_time")
        left = (max(0, round(float(end) - now)) if isinstance(end, int | float) else
                _left(run.get("t_started"), rec.get("walltime_s"), now))
        quiet = (_quiet(led, r, box.get("read_at"), sampled, now) if lead else
                 _silent(max(at, float(box.get("read_at") or 0.0)), heard, now, SILENT_S))
        out.append(_node(key, r, rec, now, ended=ended, stale=not ended and quiet, left_s=None if ended else left))
    return out


def _of_swarm(led: Ledger, ref: str, rec: Mapping[str, Any], rows: Iterable[dict[str, Any]], now: float,
              sampled: bool) -> list[Node]:
    """The nodes of a swarm's job `ref`: those whose node program is the one the swarm took for its node
    (`swarm_node.counterpart`), each with its slices' holders' services alone. A slice that is given back is reset at
    once, but the node's last list stands until it sends the next: what a last holder ran is over by then."""
    sw = rec["swarm"]
    holds = {(s["node_idx"], s["slice_idx"]): s["handle"] for s in led.swarm_slices(sw["id"]) if s["job_id"] == ref}
    nodes = {str(n["agent"]): n for n in sw["nodes"] if n.get("agent")}
    out = []
    for r in rows:
        if (n := nodes.get(str(r["agent"]))) is None:
            continue
        at, last = float(r["at"]), _last_sample(led, str(r["agent"]), sampled)
        ended = (sw["state"] not in ("open", "closing") or n["state"] in ("ended", "refused")
                 or _over(rec, max(at, last[0] if last else 0.0)))
        quiet = n["state"] == "not answering" or _quiet(led, r, sw.get("read_at"), sampled, now)
        node = _node(("job", ref), r, rec, now, swarm=sw["id"], idx=n["idx"], name=r.get("host") or n.get("host"),
                     ended=ended, stale=not ended and quiet,
                     left_s=None if ended else _left(sw.get("started_at"), rec.get("walltime_s"), now))
        out.append(replace(node, services=tuple(
            s for s in node.services if _theirs(s, holds.get((n["idx"], s.get("slice", 0))), ended))))
    return out


def _of_node_job(led: Ledger, key: _Key, job: Mapping[str, Any], rows: Iterable[dict[str, Any]], now: float,
                 sampled: bool) -> list[Node]:
    """The nodes of a block that hpc-bridge submitted itself (a session's, or one of a campaign's), on the record that
    stands for it: each node's newest word, and none of an earlier run of a job the scheduler started again."""
    from . import telemetry

    rec = telemetry._record(led, *key, now)
    newest = {(r.get("body") or {}).get("node") or 0: r for r in rows}
    began, over = job.get("lead_started_at"), job.get("state") not in JOB_LIVE or bool(rec.get("ended"))
    out = []
    for idx, r in newest.items():
        t = r.get("t")
        if idx == 0:
            earlier = job.get("lead_agent") not in (None, r["agent"])
        else:
            earlier = began is not None and t is not None and float(t) < float(began) - RUN_SKEW_S
        ended = over or earlier
        quiet = _quiet(led, r, job.get("box_read_at"), sampled, now)
        left = _left(job.get("run_started_at") or began, job.get("walltime_s"), now)
        out.append(_node(key, r, rec, now, job=str(job["id"]), idx=idx, ended=ended, stale=not ended and quiet,
                         left_s=None if ended else left))
    return out


def _info(node: Node, s: Mapping[str, Any], holder: str | None = None) -> ServiceInfo:
    """One service as an answer has it; `holder` None: in its own record's answer, which says the rest."""
    out = ServiceInfo(name=s["name"], host=node.address, port=s["port"], protocol=s["protocol"], ready=s["ready"],
                      listening=s["listening"], loopback_only=s["loopback_only"], meta=s["meta"], node=node.name,
                      stale=node.stale, ended=True if node.ended else None)
    if holder is None:
        return out
    return out.model_copy(update={"facility": node.facility, "holder": holder, "age_s": node.age_s,
                                  "walltime_left_s": node.left_s})


def compact(nodes: Iterable[Node]) -> list[ServiceInfo]:
    """The services up now on `nodes`, for the answer of the record that holds them."""
    return [_info(n, s) for n in nodes if not n.ended for s in n.services]


def of_record(nodes: Iterable[Node], key: _Key) -> list[ServiceInfo]:
    """`compact` of one record's nodes."""
    return compact(n for n in nodes if n.key == key)


def few(names: Sequence[str], most: int = 3) -> str:
    """Names in a sentence: the first `most`, and how many more."""
    more = f" and {len(names) - most} more" if len(names) > most else ""
    return ", ".join(names[:most]) + more


def cut(up: Sequence[ServiceInfo], ident: str) -> tuple[list[ServiceInfo], str]:
    """The services of a record (`ident`, as status takes it) that an answer about something else has: SHOWN_MAX at
    most, and what to say where there are more (a wide job's nodes can advertise eight each)."""
    return list(up[:SHOWN_MAX]), "" if len(up) <= SHOWN_MAX else (
        f"{SHOWN_MAX} of the {len(up)} services of {ident} are here: status(detail=\"services\", id=\"{ident}\") lists "
        "them all.")


# ---- who may see what ------------------------------------------------------------------------------------------------

def _look(app: AppCtx, led: Ledger, agent: Agent, ident: str | None, facility: str | None) -> _Look:
    from . import telemetry, telemetry_view

    return telemetry_view._Look(app, led, agent, telemetry_view._Ask(
        id=(ident or "").strip() or None, facility=(facility or "").strip() or None, hours=telemetry.KEEP_S / 3600.0,
        series=False, offset=0, limit=LIMIT_MAX))


def _scope(look: _Look) -> tuple[_Scope, bool]:
    """What the call may see, and whether its agent is a swarm's worker, or its lead. As node_telemetry decides it, but
    for two things: a worker sees the services on every node of ITS swarm, for that is what they are for (a model served
    on one node, its clients on the others), and both see those of a sibling of their swarm (`_sibling`), by its id. Any
    other id, of another worker's node or of nothing at all, gets one answer."""
    if (leads := look.leads()) is not None:
        return _sibling(look, [s for s in [look.led.swarm(leads)] if s]) or look.scope(), True
    held = look._held()
    if held is None:
        return look.scope(), False
    return _sibling(look, _its_swarms(look, held)) or _workers_scope(look, held), True


def _its_swarms(look: _Look, held: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    """The swarms a worker is one of: those it holds a node of, never those its role alone names. Every agent of this
    server but the coordinator has a worker's role while a swarm is open, one of another conversation too, and may learn
    nothing of that swarm. A token names the one swarm its agent is of, whether it holds a node yet or not."""
    if look.agent.grant is None:
        return [h["sw"] for h in held]
    row = look.led.swarm(look.agent.grant.swarm_id)
    return [] if row is None else [row]


def _sibling(look: _Look, own: Sequence[Mapping[str, Any]]) -> _Scope | None:
    """Every node of the open swarm that the call names, where it has the coordinator, or is of the conversation, of one
    of `own`: the caller's own swarms (`_its_swarms`), or the one it manages. A coordinator that splits its work over
    two swarms has one serve the other. Never by a name or a conversation that neither has."""
    from . import swarm, telemetry_view

    sid = look.ask.id or ""
    if any(s.get("id") == sid for s in own):
        return None   # (its own: as ever)
    row = look.led.swarm(sid) if swarm.SWARM_ID.match(sid) else None
    if row is None or row["state"] != "open" or not any(_related(row, s) for s in own):
        return None
    look._at(sid, row.get("facility"))
    return telemetry_view._Scope(
        only=frozenset(("job", str(j["id"])) for j in look.led.swarm_jobs(sid)), boxes=frozenset({("swarm", sid)}),
        empty=f"No service is up on the nodes of {sid}.")


def _related(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    from . import swarm

    coordinator = swarm._coordinator(dict(a))
    return bool((coordinator and coordinator == swarm._coordinator(dict(b)))
                or (a.get("root_id") and a.get("root_id") == b.get("root_id")))


def _workers_scope(look: _Look, held: Sequence[dict[str, Any]]) -> _Scope:
    from . import telemetry_view

    mine = {str(s["id"]): s for s in _its_swarms(look, held)}
    own = None
    nodes: dict[str, frozenset[int]] = {}
    slices: dict[tuple[str, int], frozenset[int]] = {}
    if (ident := look.ask.id) is not None:
        own = next((h for h in held if h["handle"] == ident.partition(".")[0]), None)
        if own is not None:
            mine = {str(own["sw"]["id"]): own["sw"]}
            nodes, slices = telemetry_view._nodes_of([own])
        elif ident in mine:
            mine = {ident: mine[ident]}
        else:
            raise telemetry_view._Refused("unknown_id", (
                f"No {telemetry_view._echo(ident)} that is yours. While its swarm is open, a worker sees the services "
                "on the nodes of the swarm it holds a node of, and of the same coordinator's other open swarms, and "
                f"nothing else: leave id out, or give such a swarm's id. {telemetry_view._BINDS}"))
    at = ""
    if look.ask.facility is not None:
        at = f" at {telemetry_view._echo(look.ask.facility)}"
        names = look._names(look.ask.facility)
        mine = {sid: sw for sid, sw in mine.items() if sw.get("facility") in names}
    jobs = {str(j["id"]) for sid in mine for j in look.led.swarm_jobs(sid)}   # (by a handle: its node's job alone)
    return telemetry_view._Scope(only=frozenset(("job", j) for j in jobs if own is None or j in nodes), nodes=nodes,
                                 slices=slices, boxes=frozenset(("swarm", sid) for sid in mine),
                                 empty=f"You hold no node{at} now. {telemetry_view._BINDS}")


def _seen(app: AppCtx, led: Ledger, scope: _Scope, now: float) -> list[Node]:
    """The nodes in `scope`."""
    from . import telemetry

    out = known(led, now, scope.only, sampled=telemetry.on(app))
    if scope.only is None:
        out = [n for n in out if n.facility in scope.facilities and n.swarm not in scope.hidden]
    return within(out, scope)


def within(nodes: Iterable[Node], scope: _Scope) -> list[Node]:
    """Of these nodes, what `scope` may see: its own, with their slices' own services."""
    def seen(n: Node, slice_idx: int) -> bool:
        return slice_idx in scope.slices.get((n.key[1], n.idx or 0), {slice_idx})

    return [replace(n, services=tuple(s for s in n.services if seen(n, s.get("slice", 0))))
            for n in nodes if n.key[1] not in scope.nodes or n.idx in scope.nodes[n.key[1]]]


# ---- status(detail="services") ---------------------------------------------------------------------------------------

async def answer(app: AppCtx, agent: Agent, ident: str | None = None, *, facility: str | None = None,
                 active_only: bool = False, offset: int = 0, limit: int = LIMIT_MAX) -> BatchStatus:
    """What the programs on our nodes advertise. With no `ident`: those up now, on all that this session's facilities
    (or `facility`) hold. With one: that job's, swarm's, campaign's or block's, the ended ones too unless `active_only`.
    The mailboxes they come through are read first (`telemetry.read_now`: a few seconds at most, one read lately not
    again), whether telemetry is on or not. Never under app.lock; never raises for what an agent sent."""
    from . import telemetry, telemetry_view

    try:
        led = ledger_session.ledger_if_any(app)
        if led is None:
            return BatchStatus(kind="services", phase="listed", total=0, notice=(
                "Nothing is recorded on this machine yet: no job, block or campaign was started here."))
        look = _look(app, led, agent, ident, facility)
        unread = await _read(app, led, _scope(look)[0])
        # what may be seen is decided again now: while it waited, a swarm may have closed or a node changed hands
        scope, worker = _scope(look)
        now = telemetry._now()
        nodes = [n for n in _seen(app, led, scope, now) if not (n.ended and (active_only or look.ask.id is None))]
        names = _names(look, {n.key: n for n in nodes})
        every = [(n, _info(n, s, names[n.key])) for n in nodes for s in n.services]
        offset, limit = max(0, offset), max(1, min(limit, LIMIT_MAX))
        page = every[offset:offset + limit]
        services, forward = await _with_forwards(app, page)
        more = offset + limit < len(every)
        unwatched = "" if worker else _unwatched(app, look, scope, now)
        return BatchStatus(
            kind="services", phase="listed", services=services, total=len(every), offset=offset,
            next_offset=offset + limit if more else None, notice=telemetry_view._said(
                *(() if worker else scope.notes), unread, unwatched,
                *(_no_use(n) for n in nodes if n.unread and not n.ended), forward,
                "" if every else _none_words(look, scope, worker, bool(unwatched))) or None)
    except telemetry_view._Refused as exc:
        return BatchStatus(kind="services", phase="refused", reason=exc.reason, notice=exc.notice)
    except (LedgerError, sqlite3.Error) as exc:
        return BatchStatus(kind="services", phase="refused", reason="ledger_unreadable", notice=(
            f"hpc-bridge's ledger, which keeps the services, could not be read ({type(exc).__name__}: "
            f"{str(exc).rstrip('.')[:200]}). Call again; if it still cannot be read, tell the user."))


def attach(app: AppCtx, agent: Agent, ident: str, out: BatchStatus) -> BatchStatus:
    """A job's or a swarm's own answer with what its nodes advertise now (`cut`), where they do and this agent may see
    it: from the ledger, with no read of its own. Any failure leaves the answer as it was."""
    from . import telemetry, telemetry_view

    try:
        led = ledger_session.ledger_if_any(app)
        if led is None or not led.has_services():
            return out
        nodes = _seen(app, led, _scope(_look(app, led, agent, ident, None))[0], telemetry._now())
    except (telemetry_view._Refused, LedgerError, sqlite3.Error):
        return out
    # (a campaign's block has its campaign's nodes in scope: here only its own)
    out.services, more = cut(compact(n for n in nodes if ident in (n.job, n.swarm)), ident)
    if more:
        out.notice = telemetry_view._said(out.notice or "", more)
    return out


async def _read(app: AppCtx, led: Ledger, scope: _Scope) -> str:
    """The mailboxes of what was asked for, read now; what to say where some were not."""
    from . import telemetry

    if scope.only is not None and not scope.only:
        return ""
    try:
        late = await telemetry.read_now(app, led, scope.boxes, fresh_s=READ_AGAIN_S)
    except Exception as exc:  # noqa: BLE001 - a read that fails never costs the answer: the ledger has what was kept
        return f"Nothing newer could be read now ({type(exc).__name__}): this is what was known before."
    return "" if not late else (f"{late} mailbox{'es' if late > 1 else ''} that services come through could not be "
                                "read now: of those, this is what was known before.")


def _unwatched(app: AppCtx, look: _Look, scope: _Scope, now: float) -> str:
    """What to say where a service may be up that this server cannot see: the record asked for, or with no id one that
    runs now, has no mailbox for its nodes to say it in, or runs and no steward was heard in its own, and why. A swarm's
    nodes and those of a block that is a node job need no steward: their own node programs say theirs."""
    from . import telemetry

    if not app.stewards and look.ask.id is None:
        return config.STEWARDS_ARE_OFF_WORDS
    names, why = [], []
    for key in (look.led.live_records() if scope.only is None else sorted(scope.only)):
        rec = telemetry._record(look.led, *key, now)
        if rec["ended"] or rec.get("swarm") or rec.get("unheard") or (
                scope.only is None and rec["facility"] not in scope.facilities):
            continue
        box = look.led.steward_box(*key)
        heard = rec["phase"] != "running" or look.led.stewards_of(*key)   # (none is to be heard before it runs)
        # (a block's is written once it is asked for: one still queued may have none yet)
        if (app.stewards and box and box.get("mailbox") and heard) or (
                box is None and key[0] == "block" and rec["phase"] == "queued"):
            continue
        if not app.stewards and key[0] != "campaign":
            return config.STEWARDS_ARE_OFF_WORDS
        names.append(_name(look, key, rec["facility"]))
        why.append(telemetry.no_steward(box) if app.stewards else "stewards are off in this server")
    return "" if not names else (
        f"Nothing reads the services file{'s' if len(names) > 1 else ''} of {few(names)}, so a service there is not "
        f"seen here; {'; '.join(dict.fromkeys(why))}.")


def _no_use(node: Node) -> str:
    return (f"Some of the services file on {node.name or 'a node'} was no use and is left out: each entry has a name, "
            f"a port, a protocol ({', '.join(PROTOCOLS)}) and ready, no host, and meta of numbers and booleans only.")


def _none_words(look: _Look, scope: _Scope, worker: bool, unwatched: bool) -> str:
    """Said where the answer has no service. `unwatched`: some may be up that are not seen (`_unwatched` said so), so
    it is never said that there is none."""
    from . import swarm, telemetry_view

    if scope.only is not None and not scope.only and scope.empty:
        return scope.empty   # (nothing is in scope: no facility is connected; a worker holds no node)
    if worker:
        of = f"the nodes of {look.ask.id}" if swarm.SWARM_ID.match(look.ask.id or "") else "your swarm's nodes"
        return f"No service is advertised on {of} now."
    if unwatched:
        return "" if look.ask.id is not None else "No service is seen here now."
    if look.ask.id is not None:
        return f"No service is advertised by {telemetry_view._echo(look.ask.id)}."
    return "No service is advertised now."


def _names(look: _Look, of: Mapping[_Key, Node]) -> dict[_Key, str]:
    return {key: node.swarm or _name(look, key, node.facility) for key, node in of.items()}


def _name(look: _Look, key: _Key, facility: str | None) -> str:
    """A record's id, as status takes it. A compute block has none of its own: "block" where that names it, else with
    its facility, else with its scheduler's id there (as node_telemetry names one)."""
    from .telemetry_view import _BLOCK_AT

    if key[0] != "block":
        return key[1]
    at, rec = f"{_BLOCK_AT}{facility}", look.led.block_record(key[1]) or {}
    return next((n for n in ("block", at) if look.named(n) == {key}),
                f"{at} ({rec.get('job') or key[1].rpartition('/')[2]})")


# ---- the way in from the user's own machine --------------------------------------------------------------------------

FORWARD_WORDS = ("`forward` is a line for the user to run on their own machine: it opens that service there, on "
                 "127.0.0.1 only, over the SSH connection that is open now. The site's own rules say whether "
                 "forwarding is allowed.")


async def _with_forwards(app: AppCtx, page: Sequence[tuple[Node, ServiceInfo]]) -> tuple[list[ServiceInfo], str]:
    """The page's services, each that another machine can reach with the line that forwards it to the user's, where an
    SSH connection to its facility is open now; and the words that go with such lines."""
    reach = [n.facility for n, s in page if _forwardable(s)]
    over = {f: got for f in dict.fromkeys(reach) if f and (got := await _open_master(app, f)) is not None}
    out, taken = [], set[int]()
    for node, s in page:
        if _forwardable(s) and (via := over.get(node.facility or "")) is not None:
            local = _local_port(s.port, taken)
            taken.add(local)
            s = s.model_copy(update={"forward": forward_line(*via, str(s.host), s.port, local)})
        out.append(s)
    return out, FORWARD_WORDS if taken else ""


def _forwardable(s: ServiceInfo) -> bool:
    return not s.ended and not s.loopback_only and s.host is not None


def _local_port(port: int, taken: Collection[int]) -> int:
    """The same port on the user's machine, or a free one of this answer's: below 1024 is not the user's to open."""
    local = port if port >= 1024 else port + 20000
    while local in taken:
        local = local + 1 if local < 65535 else 1024
    return local


def forward_line(destination: str, socket: str, host: str, port: int, local: int) -> str:
    """`ssh -O forward` through the master at `socket`: bound to 127.0.0.1, every part quoted for a shell. No config is
    read (-F /dev/null: the user's own LocalForward lines would be sent too); with that master gone it does nothing."""
    to = f"[{host}]" if ":" in host else host
    return shlex.join(["ssh", "-F", "/dev/null", "-O", "forward", "-L", f"127.0.0.1:{local}:{to}:{port}",
                       "-o", f"ControlPath={socket}", "--", destination])


async def _open_master(app: AppCtx, facility: str) -> tuple[str, str] | None:
    """The destination and the socket of an SSH connection already open to `facility`, on a route hpc-bridge set up
    over SSH; None where there is none, or no word of one in time. Nothing is sent to the login node."""
    from .facility.base import ssh_of

    view = next((v for v in app.views() if facility_key(v) == facility), None)
    if view is None or not facility_caps(view).personal_route or (find := ssh_of(view.facility).open_master) is None:
        return None
    try:
        got = await find(view.pinned_masters, deadline=time.monotonic() + FORWARD_S)
    except Exception:  # noqa: BLE001 - a hint only: without it the answer is whole
        return None
    return None if got is None else (got[0]._destination(), str(got[1]))
