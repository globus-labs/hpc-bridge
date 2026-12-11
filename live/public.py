"""What may be published. The `facility-status` branch is public, so its files are built from an ALLOW-LIST, never from
scrubbed raw text (review round 1, 2026-12-11): a result's `reason` is a failure KIND from the fixed vocabulary below,
its evidence holds only the keys below with values that match each one's strict pattern (versions
`^\\d+(\\.\\d+){0,2}$`, counts as ints, phases and statuses from hpc-bridge's own literals), and nothing hpc-bridge or
a facility printed is ever copied in. What it said stays in the runner's local logs.

`check_tree` is the gate before any commit: every file on the branch is checked (a facility document, a badge, the
STATUS.md and README.md that are drawn from them and nothing else); one that fails stops the commit. Stdlib only.
"""
from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

from live import status

DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
SWEEP = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")
VERSION = re.compile(r"^\d+(\.\d+){0,2}$")   # three parts at most: a whole IPv4 is never a version
COMMIT = re.compile(r"^[0-9a-f]{7,40}$")
CLASSNAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
ID = re.compile(r"^[a-z0-9][a-z0-9-]{0,39}$")
NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9 .()+-]{0,59}$")

OTHER = "other"   # what an answer outside the lists below is recorded as
# hpc-bridge's own literals (ConnectFacilityResult.phase, ShellOutcome.phase, EndpointStatus.status): a test holds
# these sets to the models, so a new answer is added here or refused
CONNECT_PHASES = frozenset({"needs_account", "provisioning", "needs_facility_details", "proposed_facility_details",
                            "needs_preauth", "needs_login", "choose_route", "unsupported", "failed", OTHER})
SHELL_PHASES = frozenset({"complete", "cold_start", "failed", "needs_confirmation", "needs_account", "running",
                          "env_building", "refused", OTHER})
STATUSES = frozenset({"up", "provisioning", "down", "needs_confirmation", "needs_account", "draining", "tearing_down",
                      "refused", "error", OTHER})
STEPS = frozenset({"plan", "sign-in", "connect", "login", "versions", "scheduler", "allocations", "teardown",
                   "detach", "interrupted"})
SCHEDULERS = frozenset({"slurm", "pbs"})
TEARDOWN_WORDS = ("teardown", "detach")
CHECK_STEPS = ("versions", "scheduler", "allocations")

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
FIXED = frozenset({PASS_FACILITY, PASS_LOGIN, PAUSED, NO_HOST, NOT_SIGNED_IN, NEEDS_SIGN_IN, NO_GLOBUS, SSH_REFUSED,
                   INTERRUPTED, NOT_UP, UNREACHABLE, TIMED_OUT, OFFLINE, LOGIN_NO_ANSWER})
_ANSWERED = re.compile(r"^connect: answered (?P<p>[a-z_]+)$")
_CMD_FAILED = re.compile(r"^(versions|scheduler|allocations): command failed \(rc -?\d{1,5}\)$")
_CMD_ANSWERED = re.compile(r"^(versions|scheduler|allocations): answered (?P<p>[a-z_]+)$")
_NOT_CONFIRMED = re.compile(r"^(teardown|detach): not confirmed \((?P<s>[a-z_]+)\)$")
_TD_ERROR = re.compile(r"^(teardown|detach): error (?P<c>[A-Za-z_][A-Za-z0-9_]{0,63})$")
_ERROR = re.compile(r"^error: (?P<c>[A-Za-z_][A-Za-z0-9_]{0,63})$")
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


def version(v: Any) -> str | None:
    """`v` when it is a strict version string, else None (not written)."""
    return v if isinstance(v, str) and VERSION.fullmatch(v) else None


def count(v: Any) -> int | None:
    return v if isinstance(v, int) and not isinstance(v, bool) and 0 <= v < 1_000_000 else None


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
    return bool(_CMD_FAILED.fullmatch(s) or _TD_ERROR.fullmatch(s) or _ERROR.fullmatch(s))


def reason_ok(s: Any) -> bool:
    """A reason is one kind, or a kind then a teardown's (`<kind>; then <teardown kind>`)."""
    if not isinstance(s, str):
        return False
    parts = s.split(THEN)
    return 1 <= len(parts) <= 2 and all(_kind_ok(p) for p in parts) and (
        len(parts) == 1 or parts[1].startswith(TEARDOWN_WORDS))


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
    if "spend" in rest and not (isinstance(rest["spend"], int | float) and not isinstance(rest["spend"], bool)
                                and rest["spend"] >= 0):
        out.append(f"{where}: spend")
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


def doc_problems(doc: Any, where: str) -> list[str]:
    if not isinstance(doc, dict) or set(doc) != {"schema", "id", "name", "order", "levels", "routes"}:
        return [f"{where}: a facility document holds schema, id, name, order, levels and routes only"]
    out = []
    if doc["schema"] != status.SCHEMA:
        out.append(f"{where}: schema")
    if not (isinstance(doc["id"], str) and ID.fullmatch(doc["id"])):
        out.append(f"{where}: id")
    if not (isinstance(doc["name"], str) and NAME.fullmatch(doc["name"])):
        out.append(f"{where}: name")
    if not _int(doc["order"]):
        out.append(f"{where}: order")
    if not (isinstance(doc["levels"], list) and set(doc["levels"]) <= set(status.LEVELS)):
        out.append(f"{where}: levels")
    routes = doc["routes"]
    if not isinstance(routes, dict) or set(routes) - set(status.ROUTES):
        return [*out, f"{where}: routes"]
    for route, levels in routes.items():
        if not isinstance(levels, dict) or set(levels) - set(status.LEVELS):
            out.append(f"{where} {route}: levels")
            continue
        for lv, e in levels.items():
            out += entry_problems(e, f"{where} {route} {lv}")
    return out


_MESSAGE = re.compile(r"^((connects|runs|full) · \d{4}-\d{2}-\d{2}|failed · \d{4}-\d{2}-\d{2}|not yet run)$")


def badge_problems(b: Any, where: str) -> list[str]:
    if not isinstance(b, dict) or set(b) != {"schemaVersion", "label", "message", "color", "cacheSeconds"}:
        return [f"{where}: a badge holds schemaVersion, label, message, color and cacheSeconds only"]
    ok = (b["schemaVersion"] == 1 and b["label"] in status.ROUTES and isinstance(b["message"], str)
          and bool(_MESSAGE.fullmatch(b["message"])) and b["color"] in {"brightgreen", "yellow", "lightgrey", "red"}
          and b["cacheSeconds"] == status.CACHE_SECONDS)
    return [] if ok else [f"{where}: a field is outside the badge's schema"]


def within(doc: Any, origin: Any) -> bool:
    """Whether `doc` is `origin`'s document, or it with routes removed and nothing else: already public as it is (a
    newer checkout wrote and validated it), so it passes through unchecked — a removal cannot leak (review round 4)."""
    if not (isinstance(doc, dict) and isinstance(origin, dict) and set(doc) == set(origin)):
        return False
    if any(doc[k] != origin[k] for k in doc if k != "routes"):
        return False
    routes, theirs = doc.get("routes"), origin.get("routes")
    return (isinstance(routes, dict) and isinstance(theirs, dict)
            and all(r in theirs and routes[r] == theirs[r] for r in routes))


def check_tree(d: Path, origin: list[dict[str, Any]] | None = None) -> list[str]:
    """Every problem with the public files under `d` (a checkout of facility-status, or a results folder): any file
    that is not a valid facility document, a badge of one of their routes, or the STATUS.md / README.md drawn from
    them. A document that is `origin`'s as it is (or with routes removed: `within`) passes through unchecked, as does
    the badge of a route of it this checkout does not know (never written here); everything this checkout writes is
    checked. Empty when all of it may be published."""
    out: list[str] = []
    docs = []
    by = {o["id"]: o for o in origin or [] if isinstance(o, dict) and "id" in o}
    passed_through: set[str] = set()
    for p in sorted((d / status.FACILITIES_DIR).glob("*")) if (d / status.FACILITIES_DIR).is_dir() else []:
        try:
            doc = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            out.append(f"{p.name}: not JSON")
            continue
        trusted = isinstance(doc, dict) and within(doc, by.get(doc.get("id")))
        probs = [] if trusted else doc_problems(doc, f"facilities/{p.name}")
        if not probs and p.name != f"{doc['id']}.json":
            probs = [f"facilities/{p.name}: named for another id"]
        out += probs
        if not probs:
            docs.append(doc)
            if trusted:
                passed_through |= {f"{status.BADGES_DIR}/{status.badge_file(doc['id'], r)}" for r in doc["routes"]
                                   if r not in status.ROUTES}
    expected = {f"{status.BADGES_DIR}/{status.badge_file(doc['id'], r)}" for doc in docs for r in doc["routes"]
                if r in status.ROUTES}
    allowed = ({f"{status.FACILITIES_DIR}/{doc['id']}.json" for doc in docs} | expected | passed_through
               | {status.STATUS_FILE, "README.md"})
    for p in sorted(x for x in d.rglob("*") if x.is_file() and ".git" not in x.relative_to(d).parts):
        rel = p.relative_to(d).as_posix()
        if rel.startswith(f"{status.FACILITIES_DIR}/"):
            continue   # checked above
        if rel not in allowed:
            out.append(f"{rel}: not a file the branch may hold")
        elif rel in expected:
            try:
                out += badge_problems(json.loads(p.read_text(encoding="utf-8")), rel)
            except (OSError, ValueError):
                out.append(f"{rel}: not JSON")
    out += [f"{b}: missing" for b in sorted(expected) if not (d / b).is_file()]
    matrix = d / status.STATUS_FILE
    if docs and (not matrix.is_file() or matrix.read_text(encoding="utf-8") != status.render_status(docs)):
        out.append(f"{status.STATUS_FILE}: not the matrix drawn from the facility documents")
    if (d / "README.md").is_file() and (d / "README.md").read_text(encoding="utf-8") != status.BRANCH_README:
        out.append("README.md: not the branch's own README")
    return out
