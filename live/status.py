"""The results on the `facility-status` branch, and the tile and status page drawn from them. Stdlib only: the daily
redraw (live/recolour.py, .github/workflows/facility-status.yml) runs this from a bare checkout of main.

The branch holds:
- `facilities/<id>.json`: one facility's results, per route and level (`facility_doc`, `merge`), with the manifest's
  facts the page shows — its name and short name, the organisation that runs its own endpoint, and what each route
  needs — so the tile and the page are drawn from the branch's own files alone;
- `tile.svg`: the README's tile (`render_tile`, drawn by `live/tile.py`): one pill per facility known good;
- `STATUS.md`: the status page the tile links to (`render_status`): the tile, its key, one section per facility.
The tile replaced the shields badges (decision L33, 2026-12-12): a rebuild deletes their old `badges/` folder.

A level's entry is its standing result — `result` (`pass` or `failed`), `date`, `sweep` (the sweep's start, UTC),
`version`, `commit`, `spend`, `reason`, `evidence` — and, when the latest attempt was skipped, a `skipped` note beside
it ({date, sweep, reason}). A skipped run never replaces a result, so it never changes the tile. A runs result's
`spend` is in its evidence's `unit`, and its evidence's `reconciled` says how hpc-bridge's figure compared with the
scheduler's own record: STATUS.md's row says so.

A route's state (decided 2026-12-08 and 2026-12-11; drawn as the tile's marks since 2026-12-12):
- `failed` when the route's last run (its latest sweep that decided anything) failed a level;
- else, of a route that passed, its freshest pass's age: `fresh` within 30 days, `aging` within 90, `stale` older;
- `unchecked` when nothing has been decided on it.
The tile depends on today's date, so the daily redraw keeps it true without a sweep; STATUS.md does not (no date of
today is on it), so a day with nothing to redraw changes nothing.
"""
from __future__ import annotations

import copy
import datetime as dt
import json
import re
from pathlib import Path
from typing import Any

from live import tile

SCHEMA = 2   # 2 (2026-12-12): `short`, `org` and `needs` beside the results
LEVELS = ("connects", "runs", "full")
ROUTES = ("facility", "personal")
RESULTS = ("pass", "failed", "skipped")
FRESH_DAYS = 30
AGING_DAYS = 90
FACILITIES_DIR = "facilities"
STATUS_FILE = "STATUS.md"
TILE_FILE = "tile.svg"
OLD_BADGES_DIR = "badges"   # the shields badges' JSON, until the tile (L33): a rebuild deletes it
VAULT_DOC = ("https://github.com/globus-labs/hpc-bridge/blob/main/docs/hpc-bridge-vault/Planned/"
             "Live%20facility%20testing.md")
TILE_ALT = "hpc-bridge: the HPC facilities it has been tested on"

# what the page may show of a document's text (live/public.py checks a document against the same patterns)
NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9 .()+-]{0,59}$")
# one line, no markup or path characters (a public hostname such as a login host can pass: what keeps a needs line
# safe is that it must equal the reviewed manifest's own, public.check_tree)
NEEDS = re.compile(r"^[A-Za-z0-9][A-Za-z0-9 .,;:'()+-]{0,199}$")
VERSION = re.compile(r"^\d+(\.\d+){0,2}$")   # three parts at most: a whole IPv4 is never a version

FRESH, AGING, STALE, FAILED, UNCHECKED = tile.FRESH, tile.AGING, tile.STALE, tile.FAILED, tile.UNCHECKED
STATE_WORDS = {FRESH: "passed in the last 30 days", AGING: "passed in the last 90 days",
               STALE: "passed more than 90 days ago", FAILED: "the last check failed", UNCHECKED: "not checked yet"}
ROUTE_WORDS = {"facility": "the facility's own endpoint", "personal": "your own endpoint over SSH"}
KEY = ("Chevrons: how far the check went (connects, runs, full). Dot: the facility's own endpoint. Cursor: your own "
       "endpoint over SSH. Bright: passed in the last 30 days; dimmer: in the last 90; hollow: longer ago; ✕: the last "
       "check failed; dashed: not checked yet.")
PROVED = {("connects", "facility"): "attached to the facility's endpoint and let go",
          ("connects", "personal"): "set up on a login node, ran commands there, left nothing running",
          ("full", "personal"): "ran a job, a campaign and a swarm, and left nothing in the queue"}
# A runs pass (stage 2), by how hpc-bridge's figure for the block compared with the scheduler's own record
# (`evidence.reconciled`): what it proved says so when they did not match, or were not compared
UNITS = ("SU", "GPU-hours", "node-hours")
RAN = "started a small billed block"
RUNS_PROVED = {True: f"{RAN}, ran a command on a compute node, and its cost matched the scheduler's own record",
               False: f"{RAN} and ran a command on a compute node; hpc-bridge put its cost above the scheduler's own "
                      "record, by more than the tolerance",
               "unknown": f"{RAN} and ran a command on a compute node; its cost was not checked against the "
                          "scheduler's own record"}
UNDERSTATED = "runs: spend understated"
SPEND = re.compile(r"^\d{1,4}(\.\d{1,4})?$")
TO_CHECK = {"connects": "the free check (connects)", "runs": "a billed block (runs)",
            "full": "jobs, campaigns and swarms (full)"}
BRANCH_README = """# facility-status

hpc-bridge's live facility results: written by `live/run.py` (a sweep the maintainer starts) and redrawn daily by
`live/recolour.py` (`.github/workflows/facility-status.yml`), both on `main`. This branch has no code history and is
never merged. Every file here is built from an allow-list (`live/public.py`): no raw output is ever copied in.

- `STATUS.md`: the status page: what was last proved on each facility, per route and level, and how to try it.
- `tile.svg`: the README's tile, one pill per facility known good, redrawn daily as the results age.
- `facilities/<id>.json`: each facility's results, per route and level, with the facts the page shows.
"""


def age_state(on: str | dt.date, today: dt.date) -> str:
    """How a pass made `on` (YYYY-MM-DD) has aged, seen `today`: fresh, aging or stale."""
    days = (today - (on if isinstance(on, dt.date) else dt.date.fromisoformat(on))).days
    if days <= FRESH_DAYS:
        return FRESH
    if days <= AGING_DAYS:
        return AGING
    return STALE


def _decided(route_doc: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {lv: e for lv, e in route_doc.items()
            if lv in LEVELS and isinstance(e, dict) and e.get("result") in ("pass", "failed")}


def route_result(route_doc: dict[str, Any]) -> tuple[str, dict[str, Any] | None]:
    """A route's standing, without a date: ("failed", its latest failure) when its last run failed a level; else
    ("pass", its freshest pass); ("unchecked", None) when nothing has been decided on it."""
    decided = _decided(route_doc)
    if not decided:
        return UNCHECKED, None
    last = max(e.get("sweep", "") for e in decided.values())
    passed = [e for e in decided.values() if e["result"] == "pass"]
    if not passed or any(e["result"] == "failed" and e.get("sweep", "") == last for e in decided.values()):
        return FAILED, max((e for e in decided.values() if e["result"] == "failed"), key=lambda e: e.get("sweep", ""))
    return "pass", max(passed, key=lambda e: (e.get("date", ""), e.get("sweep", "")))


def route_state(route_doc: dict[str, Any], today: dt.date) -> str:
    """A route's state seen `today` (the tile's mark): fresh, aging, stale, failed or unchecked."""
    kind, e = route_result(route_doc)
    return age_state(e["date"], today) if kind == "pass" and e is not None else kind


def deepest_pass(doc: dict[str, Any]) -> str | None:
    """The deepest level any of a facility's routes (those this checkout knows) passed, or None."""
    passed = [lv for _r, levels in _known_routes(doc) for lv, e in _decided(levels).items() if e["result"] == "pass"]
    return max(passed, key=LEVELS.index, default=None)


def facility_doc(fid: str, name: str, routes: list[str] | tuple[str, ...], levels: list[str] | tuple[str, ...],
                 order: int, old: dict[str, Any] | None = None, *, short: str | None = None, org: str | None = None,
                 needs: dict[str, str] | None = None) -> dict[str, Any]:
    """A facility's document with the manifest's facts (its name and short name, the organisation that runs its own
    endpoint, its order, routes and levels, and each route's needs line: refreshed every sweep) and every result `old`
    holds — for a route this manifest no longer lists too (a sweep from an older checkout must not wipe a newer one's
    results; review round 3): a route leaves only by `--retire`."""
    old_routes = (old or {}).get("routes", {})
    kept = {r: copy.deepcopy(old_routes.get(r, {})) for r in routes}
    kept.update({r: copy.deepcopy(v) for r, v in old_routes.items() if r not in kept})
    lines = {r: (needs or {})[r] for r in routes if r in (needs or {})}
    return {"schema": SCHEMA, "id": fid, "name": name, "short": short or name, "org": org, "order": order,
            "levels": list(levels), "routes": kept, "needs": lines}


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


def _applies(doc: dict[str, Any], route: str, level: str) -> bool:
    return level in doc.get("levels", LEVELS) and not (level == "full" and route == "facility")


def _known_routes(doc: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    """A document's routes this checkout knows, in its order (a newer checkout's other routes are not drawn)."""
    routes = doc.get("routes", {})
    return [(r, routes[r]) for r in ROUTES if isinstance(routes, dict) and isinstance(routes.get(r), dict)]


def _order(doc: dict[str, Any]) -> tuple[Any, str]:
    return doc.get("order", 0), doc["id"]


def _text(v: Any, pattern: re.Pattern[str]) -> str | None:
    """`v` when it is text the page may show (it matches `pattern`), else None: only what this checkout knows the
    shape of is drawn (review round 4), whoever wrote the document."""
    return v if isinstance(v, str) and pattern.fullmatch(v) else None


def _name(doc: dict[str, Any]) -> str:
    return str(doc.get("name") or doc["id"])


def _short(doc: dict[str, Any]) -> str:
    """The facility's short name (the tile's pill, `connect to <short>`); its name in a document from before them."""
    return _text(doc.get("short"), NAME) or _name(doc)


def _md(text: str) -> str:
    """One line, safe in a Markdown table cell or list item."""
    return " ".join(str(text).split()).replace("|", "\\|")


def _way_in(doc: dict[str, Any], route: str) -> str:
    if route == "personal":
        return "your own endpoint over SSH"
    org = _text(doc.get("org"), NAME)
    return f"{org}'s own endpoint (no SSH)" if org else "the facility's own endpoint (no SSH)"


def _sentence(line: str) -> str:
    return line if line.endswith(".") else f"{line}."


def _cost(e: dict[str, Any]) -> str:
    """A runs result's spend and its unit, ` (0.0312 SU)`, when both are of the shapes this checkout knows; else
    nothing."""
    spend, ev = e.get("spend"), e.get("evidence")
    unit = ev.get("unit") if isinstance(ev, dict) else None
    if isinstance(spend, bool) or not isinstance(spend, int | float) or unit not in UNITS:
        return ""
    text = f"{spend:.4f}".rstrip("0").rstrip(".")
    return f" ({text} {unit})" if SPEND.fullmatch(text) else ""


def _proved(level: str, route: str, e: dict[str, Any]) -> str:
    """What a pass at `level` on `route` proved, in plain words; a runs pass by how its cost compared with the
    scheduler's own record (an unknown value is "not checked")."""
    if level != "runs":
        return PROVED[(level, route)]
    ev = e.get("evidence")
    raw = ev.get("reconciled") if isinstance(ev, dict) else None
    key: bool | str = raw if raw is True or raw is False else "unknown"
    return RUNS_PROVED[key] + _cost(e)


def _failed_words(e: dict[str, Any]) -> str:
    reason = _md(e.get("reason", ""))
    if str(e.get("reason", "")).startswith(UNDERSTATED):
        return f"the check failed: hpc-bridge put the block's cost below the scheduler's own record ({reason})"
    return f"the check failed ({reason})"


def render_tile(docs: list[dict[str, Any]], today: dt.date) -> str:
    """tile.svg: one pill per facility with at least one route in a pass state (the README's "known good" rule), in
    the manifest's order, each route's mark as seen `today`; its title says the same in words."""
    pills, said = [], []
    for d in sorted(docs, key=_order):
        known = _known_routes(d)
        deepest = deepest_pass(d)
        if deepest is None or not any(route_result(levels)[0] == "pass" for _r, levels in known):
            continue
        marks = tuple(tile.Mark(r, route_state(levels, today)) for r, levels in known)
        pills.append(tile.Pill(_short(d), LEVELS.index(deepest) + 1, marks))
        said.append(f"{_name(d)}, checked as far as {deepest}: "
                    + "; ".join(f"{ROUTE_WORDS[m.route]}, {STATE_WORDS[m.state]}" for m in marks))
    title = ("hpc-bridge, tested live on these HPC facilities. " + ". ".join(said) + "." if said
             else "hpc-bridge: no facility has passed a live check yet.")
    return tile.draw(pills, title)


def _section(d: dict[str, Any]) -> list[str]:
    """One facility's section of the status page: what each route proved, how to try it, what it needs, and the
    levels not checked yet."""
    known = _known_routes(d)
    out = [f"## {_md(_name(d))}", "", "| Way in | Checked | Result | What that proved |", "|---|---|---|---|"]
    for route, levels in known:
        decided = [(lv, levels[lv]) for lv in LEVELS if lv in _decided(levels) and _applies(d, route, lv)]
        way = _way_in(d, route)
        if not decided:
            out.append(f"| {way} | — | not checked yet | — |")
        for lv, e in decided:
            if e["result"] == "pass":
                out.append(f"| {way} | {_md(e.get('date', ''))} | ✓ {lv} | {_proved(lv, route, e)} |")
            else:
                out.append(f"| {way} | {_md(e.get('date', ''))} | ✕ {lv} failed | {_failed_words(e)} |")
    if not known:
        out.append("| — | — | not checked yet | — |")
    out += ["", "**Try it.** Ask your agent:", "", "```", f"connect to {_short(d)}", "```", ""]
    raw = d.get("needs")
    needs: dict[str, Any] = raw if isinstance(raw, dict) else {}
    lines = [(r, line) for r, _levels in known if (line := _text(needs.get(r), NEEDS))]
    if len(lines) == 1:
        out += [f"**You need:** {_sentence(lines[0][1])}", ""]
    elif lines:
        out += ["**You need:**", ""]
        for r, line in lines:
            way = _way_in(d, r)
            out.append(f"- {way[0].upper()}{way[1:]}: {_sentence(line)}")
        out.append("")
    deepest = deepest_pass(d)
    if known:
        takes = [lv for lv in LEVELS if any(_applies(d, r, lv) for r, _l in known)]
    else:
        takes = [lv for lv in LEVELS if lv in d.get("levels", LEVELS)]
    todo = [lv for lv in takes if deepest is None or LEVELS.index(lv) > LEVELS.index(deepest)]
    if todo:
        out += [f"**Not checked yet:** {' · '.join(TO_CHECK[lv] for lv in todo)}.", ""]
    return out


def render_status(docs: list[dict[str, Any]]) -> str:
    """STATUS.md, the status page (the 2026-12-12 design, board E): the tile and its key, one section per facility
    A to Z, and a footer with the hpc-bridge version of the latest results. Depends on the results alone (no date of
    today), so a redraw with nothing new leaves it as it was. Only what this checkout knows is drawn — its routes, its
    levels, its fields of an entry, text of the shapes it knows — so a document a newer checkout wrote never has an
    unknown key copied in (review round 4)."""
    out = [f'<p align="center"><img src="{TILE_FILE}" width="600" alt="{TILE_ALT}"></p>', "",
           f'<p align="center"><sub>{KEY}</sub></p>', ""]
    for d in sorted(docs, key=lambda d: (_name(d).casefold(), d["id"])):
        out += _section(d)
    latest = max((e for d in docs for _r, levels in _known_routes(d) for e in _decided(levels).values()),
                 key=lambda e: e.get("sweep", ""), default=None)
    version = _text((latest or {}).get("version"), VERSION)
    ran = f" with hpc-bridge {version}" if version else ""
    out += ["---", "", f"<sub>Checked by hpc-bridge's live runner{ran} · [How the checks work]({VAULT_DOC})</sub>"]
    return "\n".join(out).rstrip("\n") + "\n"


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
    return sorted(docs, key=_order)


def rebuild(status_dir: Path, today: dt.date, docs: list[dict[str, Any]] | None = None,
            write: set[str] | None = None) -> list[str]:
    """Make the generated files under `status_dir` exactly what the facility documents imply, as seen `today` (round
    2: the file set derives from the documents): with `docs`, those documents (every other one under `facilities/`
    deleted; of `write`, when given, only those ids are written — the others pass through as they are on disk, byte
    for byte); without, the documents already there. Then the tile and STATUS.md, and the old badges' JSON deleted
    (L33). Returns what changed (paths relative to `status_dir`); none when nothing did, or when there are no results
    yet."""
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
    changed += _delete_others(status_dir, OLD_BADGES_DIR, set())
    if (status_dir / OLD_BADGES_DIR).is_dir() and not any((status_dir / OLD_BADGES_DIR).iterdir()):
        (status_dir / OLD_BADGES_DIR).rmdir()
    if not docs:   # every facility retired: no tile, no page
        for name in (TILE_FILE, STATUS_FILE):
            if (status_dir / name).is_file():
                (status_dir / name).unlink()
                changed.append(name)
        return changed
    if write_text(status_dir / TILE_FILE, render_tile(docs, today)):
        changed.append(TILE_FILE)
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
    """Redraw the tile and STATUS.md from the facility documents under a checkout of the branch, as seen `today`
    (`rebuild` with the documents as they are: an old badge goes too), and keep the branch's README its own. Nothing
    when there are no results yet."""
    if not load_docs(status_dir):
        return []
    changed = ["README.md"] if write_text(status_dir / "README.md", BRANCH_README) else []
    return changed + rebuild(status_dir, today)
