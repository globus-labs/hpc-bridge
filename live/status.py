"""The results on the `facility-status` branch, and the badges and STATUS.md drawn from them. Stdlib only: the daily
re-colour (live/recolour.py, .github/workflows/facility-status.yml) runs this from a bare checkout of main.

The branch holds:
- `facilities/<id>.json`: one facility's results, per route and level (`facility_doc`, `merge`);
- `badges/<id>-<route>.json`: one shields.io endpoint badge per route (`route_badge`);
- `STATUS.md`: the matrix, facility × route × level, each cell with its date (`render_status`).

A level's entry is its standing result — `result` (`pass` or `failed`), `date`, `sweep` (the sweep's start, UTC),
`version`, `commit`, `spend`, `reason`, `evidence` — and, when the latest attempt was skipped, a `skipped` note beside
it ({date, sweep, reason}). A skipped run never replaces a result, so it never changes a badge.

A route's badge (decided 2026-12-08 and 2026-12-11):
- red, "failed · <date>", when the route's last run (its latest sweep that decided anything) failed a level;
- else the level it passed, "<level> · <date>", coloured by the pass's age: brightgreen within 30 days, yellow within
  90, lightgrey when older. Of several levels passed, the freshest colour wins, then the deepest level;
- lightgrey "not yet run" when nothing has been decided on it.
The colour depends on today's date, so the daily re-colour keeps it true without a sweep; STATUS.md does not, so a day
with nothing to re-colour changes nothing.
"""
from __future__ import annotations

import copy
import datetime as dt
import json
from pathlib import Path
from typing import Any

SCHEMA = 1
LEVELS = ("connects", "runs", "full")
ROUTES = ("facility", "personal")
RESULTS = ("pass", "failed", "skipped")
GREEN_DAYS = 30
YELLOW_DAYS = 90
# shields caches an endpoint badge at least 300 s; an hour shows a sweep's push soon enough and spares the raw host
CACHE_SECONDS = 3600
FACILITIES_DIR = "facilities"
BADGES_DIR = "badges"
STATUS_FILE = "STATUS.md"
_RANK = {"lightgrey": 0, "yellow": 1, "brightgreen": 2}
_RESULT_WORD = {"pass": "passed", "failed": "failed"}
BRANCH_README = """# facility-status

hpc-bridge's live facility results: written by `live/run.py` (a sweep the maintainer starts) and re-coloured daily by
`live/recolour.py` (`.github/workflows/facility-status.yml`), both on `main`. This branch has no code history and is
never merged. Every file here is built from an allow-list (`live/public.py`): no raw output is ever copied in.

- `STATUS.md`: what was last proved on each facility, per route and level.
- `facilities/<id>.json`: each facility's results, per route and level.
- `badges/<id>-<route>.json`: the README's badges (shields.io endpoint JSON).
"""


def age_colour(on: str | dt.date, today: dt.date) -> str:
    """The colour of a pass made `on` (YYYY-MM-DD), seen `today`."""
    days = (today - (on if isinstance(on, dt.date) else dt.date.fromisoformat(on))).days
    if days <= GREEN_DAYS:
        return "brightgreen"
    if days <= YELLOW_DAYS:
        return "yellow"
    return "lightgrey"


def badge_file(fid: str, route: str) -> str:
    return f"{fid}-{route}.json"


def _badge(route: str, message: str, colour: str) -> dict[str, Any]:
    return {"schemaVersion": 1, "label": route, "message": message, "color": colour, "cacheSeconds": CACHE_SECONDS}


def _decided(route_doc: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {lv: e for lv, e in route_doc.items() if lv in LEVELS and e.get("result") in ("pass", "failed")}


def route_badge(route_doc: dict[str, Any], route: str, today: dt.date) -> dict[str, Any]:
    """The shields.io endpoint badge of one route (`route_doc`: level -> entry)."""
    decided = _decided(route_doc)
    if not decided:
        return _badge(route, "not yet run", "lightgrey")
    last = max(e.get("sweep", "") for e in decided.values())
    failed = [e for e in decided.values() if e["result"] == "failed" and e.get("sweep", "") == last]
    passed = [(lv, e) for lv, e in decided.items() if e["result"] == "pass"]
    if failed or not passed:
        worst = max((e for e in decided.values() if e["result"] == "failed"), key=lambda e: e.get("sweep", ""))
        return _badge(route, f"failed · {worst['date']}", "red")
    lv, e = max(passed, key=lambda p: (_RANK[age_colour(p[1]["date"], today)], LEVELS.index(p[0])))
    return _badge(route, f"{lv} · {e['date']}", age_colour(e["date"], today))


def facility_doc(fid: str, name: str, routes: list[str] | tuple[str, ...], levels: list[str] | tuple[str, ...],
                 order: int, old: dict[str, Any] | None = None) -> dict[str, Any]:
    """A facility's document with the manifest's facts (its name, order, routes and levels, refreshed every sweep) and
    every result `old` holds — for a route this manifest no longer lists too (a sweep from an older checkout must not
    wipe a newer one's results; review round 3): a route leaves only by `--retire`."""
    old_routes = (old or {}).get("routes", {})
    kept = {r: copy.deepcopy(old_routes.get(r, {})) for r in routes}
    kept.update({r: copy.deepcopy(v) for r, v in old_routes.items() if r not in kept})
    return {"schema": SCHEMA, "id": fid, "name": name, "order": order, "levels": list(levels), "routes": kept}


def merge(doc: dict[str, Any], route: str, level: str, result: dict[str, Any]) -> dict[str, Any]:
    """`doc` with one more result (a new document; `doc` is not changed), the later sweep winning (`merge_entry`):
    `pass` / `failed` replaces an older standing result and clears an older skip's note; `skipped` is noted beside
    the standing result and never replaces it; anything older than what stands changes nothing — an --apply of an
    older sweep's kept results included."""
    if route not in ROUTES or level not in LEVELS or result.get("result") not in RESULTS:
        raise ValueError(f"unknown route/level/result: {route!r} {level!r} {result.get('result')!r}")
    out = copy.deepcopy(doc)
    routes = out.setdefault("routes", {})
    entry = routes.setdefault(route, {}).get(level, {})
    if result["result"] == "skipped":
        new = {"skipped": {k: result[k] for k in ("date", "sweep", "reason") if k in result}}
    else:
        new = {k: copy.deepcopy(v) for k, v in result.items() if k != "skipped"}
    routes[route][level] = merge_entry(entry, new)
    return out


def merge_entry(a: dict[str, Any], b: dict[str, Any]) -> dict[str, Any]:
    """One level's entry from two (the standing one and a new one): the later decisive result by sweep (a tie keeps
    the standing one), and the later skip's note only when it is later than that result."""
    decided = [e for e in (a, b) if e.get("result") in ("pass", "failed")]
    notes = [e["skipped"] for e in (a, b) if e.get("skipped")]
    out = copy.deepcopy(max(decided, key=lambda e: e.get("sweep", ""))) if decided else {}
    out.pop("skipped", None)
    note = max(notes, key=lambda n: n.get("sweep", ""), default=None)
    if note is not None and (not out or note.get("sweep", "") > out.get("sweep", "")):
        out["skipped"] = copy.deepcopy(note)
    return out


def _cell(entry: dict[str, Any] | None) -> str:
    if not entry:
        return "not yet run"
    said = f"{_RESULT_WORD[entry['result']]} {entry['date']}" if entry.get("result") in _RESULT_WORD else ""
    skip = f"skipped {entry['skipped']['date']}" if entry.get("skipped") else ""
    return "; ".join(x for x in (said, skip) if x) or "not yet run"


def _applies(doc: dict[str, Any], route: str, level: str) -> bool:
    return level in doc.get("levels", LEVELS) and not (level == "full" and route == "facility")


def _known_routes(doc: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    """A document's routes this checkout knows, in its order (a newer checkout's other routes are not rendered)."""
    routes = doc.get("routes", {})
    return [(r, routes[r]) for r in ROUTES if isinstance(routes.get(r), dict)]


def _md(text: str) -> str:
    """One line of a reason, safe in a Markdown table cell or list item."""
    return " ".join(str(text).split()).replace("|", "\\|")


def render_status(docs: list[dict[str, Any]]) -> str:
    """STATUS.md: the matrix, then each route's results with their reasons. Depends on the results alone (no date),
    so a re-colour with nothing new leaves it as it was."""
    docs = sorted(docs, key=lambda d: (d.get("order", 0), d["id"]))
    lines = [
        "# Facility status",
        "",
        "What hpc-bridge's live runner last proved on each facility it can reach, per route and level. Written by a "
        "sweep (`live/run.py` on `main`); the badges' colours follow each result's age, re-coloured daily "
        "(`live/recolour.py`).",
        "",
        "- **connects** (free): the sign-in, the endpoint coming up and, on a personal route, commands on the login "
        "node; then nothing is left running there.",
        "- **runs** (billed, small): one block runs a command, and its spend is checked against the scheduler's own "
        "record.",
        "- **full** (billed, personal route): Jobs, a campaign and a swarm.",
        "",
        "Routes: `facility` is the facility's own endpoint (zero SSH); `personal` is an endpoint hpc-bridge stands up "
        "over SSH. A badge is green for a pass within 30 days, yellow within 90 and grey when older; red when the "
        "route's last run failed. A skipped run (not signed in) leaves the result before it standing.",
        "",
        "| Facility | Route | " + " | ".join(LEVELS) + " |",
        "|---|---|" + "---|" * len(LEVELS),
    ]
    # only what this checkout knows is rendered — its routes, its levels, its fields of an entry — so a document a newer
    # checkout wrote never has an unknown key copied into the matrix (review round 4)
    for d in docs:
        for route, levels in _known_routes(d):
            cells = [_cell(levels.get(lv)) if _applies(d, route, lv) else "—" for lv in LEVELS]
            lines.append(f"| {_md(d['name'])} | {route} | " + " | ".join(cells) + " |")
    lines += ["", "## Details", ""]
    for d in docs:
        for route, levels in _known_routes(d):
            said = [(lv, levels[lv]) for lv in LEVELS if levels.get(lv)]
            if not said:
                continue
            lines.append(f"### {_md(d['name'])}, {route}")
            lines.append("")
            for lv, e in said:
                if e.get("result") in _RESULT_WORD:
                    lines.append(f"- {lv}: {_RESULT_WORD[e['result']]} {e['date']} (hpc-bridge {e.get('version', '?')}"
                                 f"{', ' + e['commit'] if e.get('commit') else ''}): {_md(e.get('reason', ''))}")
                if e.get("skipped"):
                    lines.append(f"- {lv}: skipped {e['skipped']['date']}: {_md(e['skipped'].get('reason', ''))}")
            lines.append("")
    return "\n".join(lines).rstrip("\n") + "\n"


def dumps(obj: Any) -> str:
    return json.dumps(obj, indent=2, sort_keys=True, ensure_ascii=False) + "\n"


def write_text(path: Path, text: str) -> bool:
    """Write `text` to `path` unless it already holds it. True when it changed."""
    if path.is_file() and path.read_text(encoding="utf-8") == text:
        return False
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return True


def load_docs(status_dir: Path) -> list[dict[str, Any]]:
    d = status_dir / FACILITIES_DIR
    if not d.is_dir():
        return []
    docs = [json.loads(p.read_text(encoding="utf-8")) for p in sorted(d.glob("*.json"))]
    return sorted(docs, key=lambda doc: (doc.get("order", 0), doc["id"]))


def rebuild(status_dir: Path, today: dt.date, docs: list[dict[str, Any]] | None = None,
            write: set[str] | None = None) -> list[str]:
    """Make the generated files under `status_dir` exactly what the facility documents imply, as seen `today` (round
    2: the file set derives from the documents): with `docs`, those documents (every other one under `facilities/`
    deleted; of `write`, when given, only those ids are written — the others pass through as they are on disk, byte
    for byte); without, the documents already there. Then one badge per route of each that this checkout knows (a
    route it does not know keeps the badge it has, untouched), every other badge deleted, and STATUS.md. Returns what
    changed (paths relative to `status_dir`); none when nothing did, or when there are no results yet."""
    changed: list[str] = []
    if docs is None:
        docs = load_docs(status_dir)
        if not docs:   # nothing on the branch yet (the daily workflow before the first sweep): nothing to do
            return changed
    else:
        keep = {f"{FACILITIES_DIR}/{d['id']}.json" for d in docs}
        for d in docs:
            if write is not None and d["id"] not in write:
                continue
            if write_text(status_dir / FACILITIES_DIR / f"{d['id']}.json", dumps(d)):
                changed.append(f"{FACILITIES_DIR}/{d['id']}.json")
        changed += _delete_others(status_dir, FACILITIES_DIR, keep)
    if not docs:   # every facility retired: no badge, no matrix
        changed += _delete_others(status_dir, BADGES_DIR, set())
        if (status_dir / STATUS_FILE).is_file():
            (status_dir / STATUS_FILE).unlink()
            changed.append(STATUS_FILE)
        return changed
    badges = set()
    for doc in docs:
        for route in doc.get("routes", {}):
            badges.add(f"{BADGES_DIR}/{badge_file(doc['id'], route)}")   # an unknown route's: kept as it is
        for route, levels in _known_routes(doc):
            rel = f"{BADGES_DIR}/{badge_file(doc['id'], route)}"
            if write_text(status_dir / rel, dumps(route_badge(levels, route, today))):
                changed.append(rel)
    changed += _delete_others(status_dir, BADGES_DIR, badges)
    if write_text(status_dir / STATUS_FILE, render_status(docs)):
        changed.append(STATUS_FILE)
    return changed


def _delete_others(status_dir: Path, sub: str, keep: set[str]) -> list[str]:
    d = status_dir / sub
    gone = []
    for p in sorted(d.iterdir()) if d.is_dir() else []:
        rel = f"{sub}/{p.name}"
        if p.is_file() and rel not in keep:
            p.unlink()
            gone.append(rel)
    return gone


def recolour(status_dir: Path, today: dt.date) -> list[str]:
    """Rewrite every badge and STATUS.md from the facility documents under `status_dir`, as seen `today` (`rebuild`
    with the documents as they are: a stale badge goes too)."""
    return rebuild(status_dir, today)
