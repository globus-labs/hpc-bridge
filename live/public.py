"""What may be published. The `facility-status` branch is public, so its files are built from an ALLOW-LIST, never from
scrubbed raw text (review round 1, 2026-12-11): a result's `reason` is a failure KIND from the fixed vocabulary below,
its evidence holds only the keys below with values that match each one's strict pattern (versions
`^\\d+(\\.\\d+){0,2}$`, counts as ints, phases and statuses from hpc-bridge's own literals), and nothing hpc-bridge or
a facility printed is ever copied in. What it said stays in the runner's local logs.

A runs level (stage 2) adds: the result's `spend` (a number, at most four decimals: `spend_ok`), and in its evidence
its `unit` (the route's cap's: SU, GPU-hours or node-hours), `reconciled` (true, false or "unknown": whether the
scheduler's bill stayed within the terms' worst case), `meter` (hpc-bridge's session meter for the block) and `gap`
(the meter less the bill, signed). No account, job id, hostname or accounting text is ever published: they stay in
the local log.

The text a facility document carries besides its results — its name, short name and `org`, and each route's needs
line (`NEEDS`: one line, no markup, address, path or link) — comes from the committed manifest, which a review reads;
given the manifest's lines, `check_tree` requires every needs line published to be the manifest's own.

`check_tree` is the gate before any commit: every file on the branch is checked (a facility document, and the tile,
STATUS.md and README.md drawn from them; nothing else, an old badge's JSON included); one that fails stops the commit.
Stdlib only.
"""
from __future__ import annotations

import datetime as dt
import json
import math
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from live import status

DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
SWEEP = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")
VERSION = status.VERSION   # three parts at most: a whole IPv4 is never a version
COMMIT = re.compile(r"^[0-9a-f]{7,40}$")
CLASSNAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
ID = re.compile(r"^[a-z0-9][a-z0-9-]{0,39}$")
NAME = status.NAME     # a facility's name, short name and org
NEEDS = status.NEEDS   # a route's needs line

OTHER = "other"   # what an answer outside the lists below is recorded as
# hpc-bridge's own literals (ConnectFacilityResult.phase, ShellOutcome.phase, EndpointStatus.status): a test holds
# these sets to the models, so a new answer is added here or refused
CONNECT_PHASES = frozenset({"needs_account", "provisioning", "needs_facility_details", "proposed_facility_details",
                            "needs_preauth", "needs_login", "choose_route", "busy", "unsupported", "failed", OTHER})
SHELL_PHASES = frozenset({"complete", "cold_start", "failed", "needs_confirmation", "needs_account", "running",
                          "env_building", "refused", "no_answer", OTHER})
STATUSES = frozenset({"up", "provisioning", "down", "needs_confirmation", "needs_account", "draining", "tearing_down",
                      "refused", "busy", "error", OTHER})
STEPS = frozenset({"plan", "sign-in", "connect", "login", "versions", "scheduler", "allocations", "teardown",
                   "detach", "interrupted",
                   # the runs level's (stage 2)
                   "terms", "budget", "block", "command", "release", "accounting"})
SCHEDULERS = frozenset({"slurm", "pbs"})
TAIL_WORDS = ("release", "teardown", "detach")   # what may follow a kind: the block's release, then the teardown
CHECK_STEPS = ("versions", "scheduler", "allocations")
UNITS = frozenset(status.UNITS)   # what a runs level's spend counts: the route's cap's unit
RECONCILED = (True, False, "unknown")

# the reasons: fixed kinds, or one of the patterns below with a bounded parameter
PASS_FACILITY = "attached; detached"
PASS_LOGIN = "login node up; login commands answered; torn down"
PAUSED = "plan: paused"
NO_HOST = "plan: no ssh_host in the local file"
NOT_SIGNED_IN = "sign-in: not open after the sign-in round"
NEEDS_SIGN_IN = "connect: needs sign-in"
NO_GLOBUS = "connect: no Globus login"
SSH_REFUSED = "ssh: refused (sign-in)"
INTERRUPTED = "interrupted"
NOT_UP = "connect: not up within 15 min"
UNREACHABLE = "ssh: cannot reach"
TIMED_OUT = "ssh: timed out"
OFFLINE = "connect: endpoint offline"
LOGIN_NO_ANSWER = "login: no answer in time"   # a login-node check that never returned (connects.LOGIN_CALL_S)
# the runs level (stage 2): a block that ran its command, and whether the scheduler's bill stayed within the worst case
# hpc-bridge's terms gave for it before it started (the product's promise: the terms never understate the bill)
PASS_RUNS = "runs: ran a command; spend reconciled"
UNKNOWN_WHY = frozenset({"no accounting", "accounting failed", "still in the queue", "no job id",
                         "no charge in the record", "no login route", "interrupted"})
UNDERSTATED = "runs: spend understated"   # the bill above the terms' worst case: a product bug (failed)
# refused before anything bills (skipped)
OVER_BUDGET = "runs: over budget"                 # the worst case over the route's cap
OVER_MONTH = "runs: over the monthly cap"         # ... or over what is left of the facility's month
NO_ACCOUNT = "runs: no account"
NOT_CONFIGURED = "runs: not configured"           # no runs block for the route in the local file
COST_UNKNOWN = "runs: cost not known"             # hpc-bridge's terms give no worst case in the cap's unit
NO_GPU = "runs: GPU not opted in"
TERMS_DIFFER = "runs: terms not as asked"         # hpc-bridge's terms are not the block the maintainer approved
CONNECTS_FIRST = "runs: connects did not pass"
QUEUED_TOO_LONG = "runs: queued too long"         # still queued past its queue budget: stopped (skipped)
RUNS_NO_ANSWER = "runs: no answer in time"
# a personal route's block takes its commands over the Academy exchange: its job ran and its node program never got
# there (failed), or the registry says the facility's nodes cannot (`node_exchange: none`: skipped, nothing started)
NODE_UNREACHED = "runs: its nodes do not reach the exchange"
FIXED = frozenset({PASS_FACILITY, PASS_LOGIN, PAUSED, NO_HOST, NOT_SIGNED_IN, NEEDS_SIGN_IN, NO_GLOBUS, SSH_REFUSED,
                   INTERRUPTED, NOT_UP, UNREACHABLE, TIMED_OUT, OFFLINE, LOGIN_NO_ANSWER,
                   PASS_RUNS, OVER_BUDGET, OVER_MONTH, NO_ACCOUNT, NOT_CONFIGURED,
                   COST_UNKNOWN, NO_GPU, TERMS_DIFFER, CONNECTS_FIRST, QUEUED_TOO_LONG, RUNS_NO_ANSWER,
                   NODE_UNREACHED})
_FIGURE = r"\d{1,4}(?:\.\d{1,4})?"   # a figure in a reason: at most four decimals (`figure`)
_ANSWERED = re.compile(r"^connect: answered (?P<p>[a-z_]+)$")
_CMD_FAILED = re.compile(r"^(versions|scheduler|allocations): command failed \(rc -?\d{1,5}\)$")
_CMD_ANSWERED = re.compile(r"^(versions|scheduler|allocations): answered (?P<p>[a-z_]+)$")
_NOT_CONFIRMED = re.compile(r"^(teardown|detach|release): not confirmed \((?P<s>[a-z_]+)\)$")
_TD_ERROR = re.compile(r"^(teardown|detach|release): error (?P<c>[A-Za-z_][A-Za-z0-9_]{0,63})$")
_ERROR = re.compile(r"^error: (?P<c>[A-Za-z_][A-Za-z0-9_]{0,63})$")
_RUNS_UNKNOWN = re.compile(r"^runs: ran a command; spend not reconciled \((?P<w>[a-z -]+)\)$")
_RUNS_ANSWERED = re.compile(r"^runs: answered (?P<p>[a-z_]+)$")
_RUNS_RC = re.compile(r"^runs: command failed \(rc -?\d{1,5}\)$")
_UNDERSTATED = re.compile(rf"^runs: spend understated \(worst {_FIGURE} < bill {_FIGURE} (?P<u>[A-Za-z-]+)\)$")
_BILL_NOT_READ = re.compile(r"^runs: bill not read \((?P<c>[A-Za-z_][A-Za-z0-9_]{0,63})\)$")
THEN = "; then "


def _one_of(v: Any, allowed: frozenset[str]) -> str:
    return v if isinstance(v, str) and v in allowed else OTHER


def answered(phase: Any) -> str:
    return f"connect: answered {_one_of(phase, CONNECT_PHASES)}"


def check_failed(step: str, phase: Any, rc: Any) -> str:
    """A login-shape command that did not answer as it should: its exit code when it ran, else hpc-bridge's phase."""
    if phase == "complete" and isinstance(rc, int) and not isinstance(rc, bool) and -99999 <= rc <= 99999:
        return f"{step}: command failed (rc {rc})"
    return f"{step}: answered {_one_of(phase, SHELL_PHASES)}"


def not_confirmed(word: str, st: Any) -> str:
    return f"{word}: not confirmed ({_one_of(st, STATUSES)})"


def class_name(exc: BaseException) -> str:
    name = type(exc).__name__
    return name if CLASSNAME.fullmatch(name) else "Exception"


def error(exc: BaseException) -> str:
    return f"error: {class_name(exc)}"


def teardown_error(word: str, exc: BaseException) -> str:
    return f"{word}: error {class_name(exc)}"


def then(first: str, second: str) -> str:
    return f"{first}{THEN}{second}"


def runs_unknown(why: str) -> str:
    """A block that ran its command whose cost could not be checked against the scheduler's own record, and why
    (one of UNKNOWN_WHY)."""
    return f"runs: ran a command; spend not reconciled ({why if why in UNKNOWN_WHY else 'no accounting'})"


def figure(x: float, *, up: bool) -> str:
    """A figure as a reason shows it: at most four decimals, rounded up (`up`) or down, trailing zeros dropped."""
    scaled = math.ceil(x * 10_000 - 1e-9) if up else math.floor(x * 10_000 + 1e-9)
    text = f"{min(max(scaled, 0), 99_990_000) / 10_000:.4f}".rstrip("0").rstrip(".")
    return text or "0"


def understated(worst: float, bill: float, unit: str) -> str:
    """The scheduler billed more than the worst case hpc-bridge's terms gave for the block (FAILED): both figures, the
    worst case rounded down and the bill up, so the reason never shows them equal."""
    return f"{UNDERSTATED} (worst {figure(worst, up=False)} < bill {figure(bill, up=True)} {_one_of(unit, UNITS)})"


def bill_not_read(exc: BaseException) -> str:
    """The scheduler's record of the block could not be read: an error, by its class (FAILED; the ledger keeps the
    block's worst case)."""
    return f"runs: bill not read ({class_name(exc)})"


def runs_answered(phase: Any) -> str:
    """The billed block or its command answered something other than up / complete (an EndpointStatus status or a
    ShellOutcome phase)."""
    return f"runs: answered {_one_of(phase, STATUSES | SHELL_PHASES)}"


def runs_failed(phase: Any, rc: Any) -> str:
    """The command on the block: its exit code when it ran, else hpc-bridge's phase."""
    if phase == "complete" and _int(rc) and -99999 <= rc <= 99999:
        return f"runs: command failed (rc {rc})"
    return runs_answered(phase)


def version(v: Any) -> str | None:
    """`v` when it is a strict version string, else None (not written)."""
    return v if isinstance(v, str) and VERSION.fullmatch(v) else None


def count(v: Any) -> int | None:
    return v if isinstance(v, int) and not isinstance(v, bool) and 0 <= v < 1_000_000 else None


SPEND_MAX = 9999.0


def spend_ok(v: Any) -> bool:
    """A published spend: a finite number, 0 to SPEND_MAX, at most four decimals (`spend_value` writes it so)."""
    return (isinstance(v, int | float) and not isinstance(v, bool) and math.isfinite(v) and 0 <= v <= SPEND_MAX
            and round(v, 4) == v)


def spend_value(x: float) -> float:
    """A spend as it is published: rounded UP to four decimals (never below what it was), at most SPEND_MAX."""
    return min(SPEND_MAX, math.ceil(max(0.0, x) * 10_000 - 1e-9) / 10_000)


def gap_ok(v: Any) -> bool:
    """A published gap (hpc-bridge's meter less the scheduler's bill): a finite signed number, at most four decimals,
    within ±SPEND_MAX."""
    return (isinstance(v, int | float) and not isinstance(v, bool) and math.isfinite(v) and abs(v) <= SPEND_MAX
            and round(v, 4) == v)


def gap_value(x: float) -> float:
    """A gap as it is published: rounded to four decimals, within ±SPEND_MAX."""
    return max(-SPEND_MAX, min(SPEND_MAX, round(x, 4))) + 0.0


def _kind_ok(s: str) -> bool:
    if s in FIXED:
        return True
    m = _ANSWERED.fullmatch(s)
    if m:
        return m["p"] in CONNECT_PHASES
    m = _CMD_ANSWERED.fullmatch(s)
    if m:
        return m["p"] in SHELL_PHASES
    m = _NOT_CONFIRMED.fullmatch(s)
    if m:
        return m["s"] in STATUSES
    m = _RUNS_UNKNOWN.fullmatch(s)
    if m:
        return m["w"] in UNKNOWN_WHY
    m = _RUNS_ANSWERED.fullmatch(s)
    if m:
        return m["p"] in STATUSES | SHELL_PHASES
    m = _UNDERSTATED.fullmatch(s)
    if m:
        return m["u"] in UNITS
    return bool(_CMD_FAILED.fullmatch(s) or _TD_ERROR.fullmatch(s) or _ERROR.fullmatch(s) or _RUNS_RC.fullmatch(s)
                or _BILL_NOT_READ.fullmatch(s))


def reason_ok(s: Any) -> bool:
    """A reason is one kind, or a kind then what the release of the block and the teardown said, in that order
    (`<kind>; then <release kind>; then <teardown kind>`, each optional)."""
    if not isinstance(s, str):
        return False
    parts = s.split(THEN)
    if not (1 <= len(parts) <= 3 and all(_kind_ok(p) for p in parts)):
        return False
    tail = [p.split(":", 1)[0] for p in parts[1:]]
    return (all(w in TAIL_WORDS for w in tail) and tail == sorted(tail, key=TAIL_WORDS.index)
            and len(set(tail)) == len(tail))


def _int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


EVIDENCE: dict[str, Any] = {
    "step": lambda v: v in STEPS,
    "phase": lambda v: v in CONNECT_PHASES,
    "python": lambda v: version(v) is not None,
    "endpoint": lambda v: version(v) is not None,
    "scheduler": lambda v: v in SCHEDULERS,
    "queues": lambda v: count(v) is not None,
    "allocations": lambda v: count(v) is not None,
    "teardown": lambda v: v in STATUSES,
    "detach": lambda v: v in STATUSES,
    "exit": lambda v: _int(v) and -99999 <= v <= 99999,
    "shell": lambda v: v in SHELL_PHASES,
    "error": lambda v: isinstance(v, str) and bool(CLASSNAME.fullmatch(v)),
    # the runs level's (stage 2): the spend's unit, whether the bill stayed within the terms' worst case, hpc-bridge's
    # session meter for the block and its gap to the bill (measured, never decisive), what the block showed of itself
    # (nproc), and what hpc-bridge answered for the block and its release
    "unit": lambda v: isinstance(v, str) and v in UNITS,
    "reconciled": lambda v: v is True or v is False or v == "unknown",
    "meter": spend_ok,
    "gap": gap_ok,
    "cpus": lambda v: count(v) is not None,
    "block": lambda v: isinstance(v, str) and v in STATUSES,
    "release": lambda v: isinstance(v, str) and v in STATUSES,
}
_RESULT_KEYS = {"result", "date", "sweep", "version", "commit", "spend", "reason", "evidence"}


def _note_problems(note: Any, where: str) -> list[str]:
    if not isinstance(note, dict) or set(note) != {"date", "sweep", "reason"}:
        return [f"{where}: a skip's note holds date, sweep and reason only"]
    out = []
    if not (isinstance(note["date"], str) and DATE.fullmatch(note["date"])):
        out.append(f"{where}: date")
    if not (isinstance(note["sweep"], str) and SWEEP.fullmatch(note["sweep"])):
        out.append(f"{where}: sweep")
    if not reason_ok(note["reason"]):
        out.append(f"{where}: reason is not in the vocabulary")
    return out


def entry_problems(e: Any, where: str) -> list[str]:
    """What is wrong with one level's entry (a decisive result, with or without a skip's note, or a note alone)."""
    if not isinstance(e, dict):
        return [f"{where}: not a mapping"]
    out = []
    if "skipped" in e:
        out += _note_problems(e["skipped"], f"{where} skipped")
    rest = {k: v for k, v in e.items() if k != "skipped"}
    if not rest:
        return out
    extra = set(rest) - _RESULT_KEYS
    if extra:
        out.append(f"{where}: key(s) not allowed {sorted(extra)}")
    if rest.get("result") not in ("pass", "failed"):
        out.append(f"{where}: result must be pass or failed")
    for key, pat in (("date", DATE), ("sweep", SWEEP)):
        if not (isinstance(rest.get(key), str) and pat.fullmatch(rest[key])):
            out.append(f"{where}: {key}")
    if "version" in rest and version(rest["version"]) is None:
        out.append(f"{where}: version")
    if "commit" in rest and not (isinstance(rest["commit"], str) and COMMIT.fullmatch(rest["commit"])):
        out.append(f"{where}: commit")
    if "spend" in rest and not spend_ok(rest["spend"]):
        out.append(f"{where}: spend (a number, 0 to {SPEND_MAX:g}, at most four decimals)")
    if not reason_ok(rest.get("reason")):
        out.append(f"{where}: reason is not in the vocabulary")
    ev = rest.get("evidence", {})
    if not isinstance(ev, dict):
        out.append(f"{where}: evidence")
    else:
        for k, v in ev.items():
            check = EVIDENCE.get(k)
            if check is None or not check(v):
                out.append(f"{where}: evidence {k!r} not allowed")
    return out


def record_problems(r: Any, where: str) -> list[str]:
    """One record of a sweep's kept results ({facility, route, level, result}): checked as what it will become."""
    if not isinstance(r, dict) or set(r) != {"facility", "route", "level", "result"}:
        return [f"{where}: a record holds facility, route, level and result only"]
    out = []
    if not (isinstance(r["facility"], str) and ID.fullmatch(r["facility"])):
        out.append(f"{where}: facility")
    if r["route"] not in status.ROUTES or r["level"] not in status.LEVELS:
        out.append(f"{where}: route or level")
    res = r["result"]
    if not isinstance(res, dict):
        return [*out, f"{where}: result"]
    if res.get("result") == "skipped":   # every field checked as a decisive result's; merge keeps its note alone
        return out + entry_problems({**res, "result": "failed"}, where)
    return out + entry_problems(res, where)


DOC_KEYS = frozenset({"schema", "id", "name", "short", "org", "order", "levels", "routes", "needs"})


def needs_problems(needs: Any, routes: Any, where: str, allowed: Mapping[str, str] | None = None) -> list[str]:
    """What is wrong with a document's needs lines (route -> one line, for routes it has): each must be a line the
    allow-list can publish and, given `allowed` (the manifest's lines for this facility), the manifest's own."""
    if not isinstance(needs, dict):
        return [f"{where}: a needs line per route (route -> line)"]
    out = []
    for route, line in needs.items():
        if not (isinstance(routes, dict) and route in routes):
            out.append(f"{where}: {route!r} is not a route of this facility")
        elif not (isinstance(line, str) and NEEDS.fullmatch(line)):
            out.append(f"{where} {route}: not a line the allow-list can publish ({NEEDS.pattern})")
        elif allowed is not None and allowed.get(route) != line:
            out.append(f"{where} {route}: not the manifest's line for this facility and route")
    return out


def doc_problems(doc: Any, where: str, needs: Mapping[str, str] | None = None) -> list[str]:
    """What is wrong with one facility document. `needs`: the manifest's needs lines for this facility, when the
    caller has the manifest (each line published must then be one of them); without, a line's shape alone is
    checked."""
    if not isinstance(doc, dict) or set(doc) != DOC_KEYS:
        return [f"{where}: a facility document holds {', '.join(sorted(DOC_KEYS))} only"]
    out = []
    if doc["schema"] != status.SCHEMA:
        out.append(f"{where}: schema")
    if not (isinstance(doc["id"], str) and ID.fullmatch(doc["id"])):
        out.append(f"{where}: id")
    for key in ("name", "short"):
        if not (isinstance(doc[key], str) and NAME.fullmatch(doc[key])):
            out.append(f"{where}: {key}")
    if doc["org"] is not None and not (isinstance(doc["org"], str) and NAME.fullmatch(doc["org"])):
        out.append(f"{where}: org")
    if not _int(doc["order"]):
        out.append(f"{where}: order")
    if not (isinstance(doc["levels"], list) and set(doc["levels"]) <= set(status.LEVELS)):
        out.append(f"{where}: levels")
    routes = doc["routes"]
    out += needs_problems(doc["needs"], routes, f"{where} needs", needs)
    if not isinstance(routes, dict) or set(routes) - set(status.ROUTES):
        return [*out, f"{where}: routes"]
    for route, levels in routes.items():
        if not isinstance(levels, dict) or set(levels) - set(status.LEVELS):
            out.append(f"{where} {route}: levels")
            continue
        for lv, e in levels.items():
            out += entry_problems(e, f"{where} {route} {lv}")
    return out


def within(doc: Any, origin: Any) -> bool:
    """Whether `doc` is `origin`'s document, or it with routes (and their needs lines) removed and nothing else:
    already public as it is (a newer checkout wrote and validated it), so it passes through unchecked — a removal
    cannot leak (review round 4; the needs lines: review of the tile)."""
    if not (isinstance(doc, dict) and isinstance(origin, dict) and set(doc) == set(origin)):
        return False
    if any(doc[k] != origin[k] for k in doc if k not in ("routes", "needs")):
        return False

    def subset(key: str) -> bool:
        mine, theirs = doc.get(key), origin.get(key)
        if mine is None and theirs is None:
            return True
        return (isinstance(mine, dict) and isinstance(theirs, dict)
                and all(k in theirs and mine[k] == theirs[k] for k in mine))

    return subset("routes") and subset("needs")


def check_tree(d: Path, origin: list[dict[str, Any]] | None = None, *, today: dt.date,
               needs: Mapping[str, Mapping[str, str]] | None = None) -> list[str]:
    """Every problem with the public files under `d` (a checkout of facility-status, or a results folder): any file
    that is not a valid facility document, or the tile (as seen `today`), STATUS.md or README.md drawn from them. A
    document that is `origin`'s as it is (or with routes removed: `within`) passes through unchecked; everything this
    checkout writes is checked. `needs`: the manifest's needs lines by facility id, when the caller has the manifest:
    every needs line a checked document holds must then be the manifest's own (a facility the manifest does not list
    has none). Empty when all of it may be published."""
    out: list[str] = []
    docs = []
    by = {o["id"]: o for o in origin or [] if isinstance(o, dict) and "id" in o}
    for p in sorted((d / status.FACILITIES_DIR).glob("*")) if (d / status.FACILITIES_DIR).is_dir() else []:
        try:
            doc = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            out.append(f"{p.name}: not JSON")
            continue
        fid = doc.get("id") if isinstance(doc, dict) else None
        trusted = isinstance(doc, dict) and within(doc, by.get(fid))
        allowed = None if needs is None else needs.get(fid, {}) if isinstance(fid, str) else {}
        probs = [] if trusted else doc_problems(doc, f"facilities/{p.name}", allowed)
        if not probs and p.name != f"{doc['id']}.json":
            probs = [f"facilities/{p.name}: named for another id"]
        out += probs
        if not probs:
            docs.append(doc)
    files = ({f"{status.FACILITIES_DIR}/{doc['id']}.json" for doc in docs}
             | {status.STATUS_FILE, status.TILE_FILE, "README.md"})
    for p in sorted(x for x in d.rglob("*") if x.is_file() and ".git" not in x.relative_to(d).parts):
        rel = p.relative_to(d).as_posix()
        if not rel.startswith(f"{status.FACILITIES_DIR}/") and rel not in files:
            out.append(f"{rel}: not a file the branch may hold")
    page, tile = d / status.STATUS_FILE, d / status.TILE_FILE
    if docs and (not page.is_file() or page.read_text(encoding="utf-8") != status.render_status(docs)):
        out.append(f"{status.STATUS_FILE}: not the status page drawn from the facility documents")
    if docs and (not tile.is_file() or tile.read_text(encoding="utf-8") != status.render_tile(docs, today)):
        out.append(f"{status.TILE_FILE}: not the tile drawn from the facility documents, as seen {today}")
    if (d / "README.md").is_file() and (d / "README.md").read_text(encoding="utf-8") != status.BRANCH_README:
        out.append("README.md: not the branch's own README")
    return out
