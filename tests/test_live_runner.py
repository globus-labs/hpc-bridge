"""The live facility runner, stages 1 and 2 (`live/`; vault `Planned/Live facility testing.md`): hermetic.

Nothing here reaches a facility, Globus or GitHub: hpc-bridge's own functions are monkeypatched, `ssh -O check` and
`ssh -G` are answered by a fake `subprocess.run`, and the facility-status branch is a worktree of a throwaway repo
whose `origin` is a bare repo beside it.
"""
from __future__ import annotations

import ast
import asyncio
import datetime as dt
import inspect
import json
import os
import re
import subprocess
import sys
import time
import types
import xml.etree.ElementTree as ET
from itertools import pairwise
from pathlib import Path
from typing import ClassVar

import pytest
import yaml

REPO = Path(__file__).resolve().parents[1]
LIVE = REPO / "live"
if str(REPO) not in sys.path:   # `live` is a top-level folder of the checkout, beside src/
    sys.path.insert(0, str(REPO))

from live import branch, connects, manifest, recolour, run, scrub, signin, status, tile, workers  # noqa: E402

TODAY = dt.date(2026, 12, 11)
NOW = dt.datetime(2026, 12, 11, 9, 30, 0, tzinfo=dt.UTC)
LOGIN = "login node up; login commands answered; torn down"
SVG = "{http://www.w3.org/2000/svg}"
FONT = "ui-monospace, 'SF Mono', Menlo, Consolas, 'DejaVu Sans Mono', monospace"
VAULT_DOC = "https://github.com/globus-labs/hpc-bridge/blob/main/docs/hpc-bridge-vault/Planned/Live%20facility%20testing.md"


def _public():
    """live.public (the allow-list the public files are checked against), imported where a test needs it."""
    from live import public

    return public


def _res(result: str, on: str = "2026-12-11", sweep: str | None = None, reason: str = "attached; detached",
         **extra) -> dict:
    return {"result": result, "date": on, "sweep": sweep or f"{on}T09:00:00Z", "version": "0.1.35",
            "commit": "abc1234", "spend": 0, "reason": reason, "evidence": {}, **extra}


def _doc(routes: dict | None = None, *, fid: str = "anvil", order: int = 0) -> dict:
    return {"schema": 2, "id": fid, "name": "Purdue Anvil", "short": "Anvil", "org": None, "order": order,
            "levels": ["connects", "runs", "full"],
            "routes": routes if routes is not None else {"facility": {}, "personal": {}}, "needs": {}}


def _ago(days: int) -> str:
    return (TODAY - dt.timedelta(days=days)).isoformat()


def _fac(fid: str, name: str, short: str, routes: dict, *, order: int = 0,
         levels: tuple[str, ...] = ("connects", "runs", "full"), needs: dict | None = None,
         org: str | None = None) -> dict:
    """A facility's document with results: `routes` maps a route to {level: result}."""
    doc = status.facility_doc(fid, name, list(routes), list(levels), order, short=short, org=org, needs=needs or {})
    for route, results in routes.items():
        for level, res in results.items():
            doc = status.merge(doc, route, level, res)
    return doc


def _xs(el: ET.Element) -> tuple[float, float]:
    """The leftmost and rightmost x one mark of the tile covers (a circle, a rect or a path)."""
    tag = el.tag.removeprefix(SVG)
    if tag == "circle":
        cx, r = float(el.get("cx")), float(el.get("r"))
        return cx - r, cx + r
    if tag == "rect":
        return float(el.get("x")), float(el.get("x")) + float(el.get("width"))
    nums = [float(n) for n in re.findall(r"-?\d+(?:\.\d+)?", el.get("d"))]
    return min(nums[0::2]), max(nums[0::2])


def _pills(svg: str) -> list[dict]:
    """The tile's pills in drawing order: the name and its text run, the box, the depth chevrons (and how many are
    lit) and the marks as (route, state, element)."""
    out = []
    for g in ET.fromstring(svg).iter(f"{SVG}g"):
        if g.get("class") != "pill":
            continue
        box, text = g.find(f"{SVG}rect"), g.find(f"{SVG}text")
        depth = [el for el in g if el.get("class") == "depth"]
        marks = [tuple(el.get("class").split()[1:3]) + (el,) for el in g if (el.get("class") or "").startswith("mark ")]
        out.append({"name": text.text, "text": text, "depth": depth,
                    "lit": sum(el.get("stroke") == "#56d0d6" for el in depth), "marks": marks,
                    "box": {k: float(box.get(k)) for k in ("x", "y", "width", "height")}})
    return out


# --------------------------------------------------------------------------------------------- the package


def test_live_is_a_package_that_imports_cleanly():
    import live

    assert (LIVE / "__init__.py").is_file()
    assert live.__doc__   # what the folder is, said once
    for mod in (branch, connects, manifest, recolour, run, scrub, signin, status, tile, _public()):
        assert mod.__name__.startswith("live.")


def test_status_recolour_the_tile_and_the_public_schema_are_stdlib_only():
    """The daily workflow runs them from a bare checkout of main with the runner's own python: no third-party
    import (no yaml, no hpc_bridge)."""
    allowed = set(sys.stdlib_module_names) | {"live", "__future__"}
    for name in ("status.py", "recolour.py", "__init__.py", "public.py", "tile.py"):
        tree = ast.parse((LIVE / name).read_text())
        for node in ast.walk(tree):
            mods = ([a.name for a in node.names] if isinstance(node, ast.Import)
                    else [node.module or ""] if isinstance(node, ast.ImportFrom) and node.level == 0 else [])
            for m in mods:
                assert m.split(".")[0] in allowed, f"{name} imports {m}"


# --------------------------------------------------------------------------------------------- a route's state, by age


@pytest.mark.parametrize(("days", "state"), [(0, "fresh"), (30, "fresh"), (31, "aging"), (90, "aging"), (91, "stale"),
                                             (400, "stale")])
def test_a_pass_is_fresh_then_aging_then_stale(days, state):
    on = TODAY - dt.timedelta(days=days)
    assert status.age_state(on.isoformat(), TODAY) == state


def test_a_routes_state_follows_its_freshest_pass_as_it_ages():
    route = {"connects": _res("pass", "2026-12-01")}
    assert status.route_state(route, dt.date(2026, 12, 31)) == "fresh"   # 30 days
    assert status.route_state(route, dt.date(2027, 1, 1)) == "aging"     # 31
    assert status.route_state(route, dt.date(2027, 3, 1)) == "aging"     # 90
    assert status.route_state(route, dt.date(2027, 3, 2)) == "stale"     # 91
    # runs proven 40 days ago and connects yesterday: the fresher pass sets how bright the mark is
    route = {"connects": _res("pass", "2026-12-10", "2026-12-10T09:00:00Z"),
             "runs": _res("pass", "2026-11-01", "2026-11-01T09:05:00Z")}
    assert status.route_state(route, TODAY) == "fresh"


def test_a_failed_last_run_is_failed_whatever_its_age():
    route = {"connects": _res("pass", "2026-01-01", "2026-01-01T09:00:00Z"),
             "runs": _res("failed", "2026-01-01", "2026-01-01T09:05:00Z")}
    assert status.route_state(route, TODAY) == "failed"


def test_an_older_failure_does_not_fail_a_later_pass():
    """The last run (the latest sweep that decided anything on the route) passed connects only: runs' failure is an
    earlier run's."""
    route = {"connects": _res("pass", "2026-12-10", "2026-12-10T09:00:00Z"),
             "runs": _res("failed", "2026-12-05", "2026-12-05T09:05:00Z")}
    assert status.route_state(route, TODAY) == "fresh"


def test_a_skipped_run_never_changes_a_routes_state():
    doc = status.merge(_doc(), "personal", "connects", _res("pass", "2026-12-01"))
    before = status.route_state(doc["routes"]["personal"], TODAY)
    doc2 = status.merge(doc, "personal", "connects", _res("skipped", "2026-12-11", reason="connect: needs sign-in"))
    assert status.route_state(doc2["routes"]["personal"], TODAY) == before == "fresh"
    entry = doc2["routes"]["personal"]["connects"]
    assert entry["result"] == "pass" and entry["date"] == "2026-12-01"
    assert entry["skipped"]["date"] == "2026-12-11" and entry["skipped"]["reason"] == "connect: needs sign-in"
    # ...and a failed one is not forgiven by a skip either
    red = status.merge(_doc(), "personal", "connects", _res("failed", "2026-12-01"))
    red2 = status.merge(red, "personal", "connects", _res("skipped", "2026-12-11"))
    assert status.route_state(red2["routes"]["personal"], TODAY) == "failed"


def test_a_route_never_run_is_unchecked():
    for route in ({}, {"connects": {"skipped": {"date": "2026-12-11", "sweep": "s", "reason": "interrupted"}}}):
        assert status.route_state(route, TODAY) == "unchecked"


def test_the_deepest_level_any_route_passed_is_the_facilitys_depth():
    doc = status.merge(_doc(), "facility", "connects", _res("pass"))
    assert status.deepest_pass(doc) == "connects"
    doc = status.merge(doc, "personal", "runs", _res("pass", sweep="2026-12-11T09:05:00Z"))
    assert status.deepest_pass(doc) == "runs"
    assert status.deepest_pass(_doc()) is None
    assert status.deepest_pass(status.merge(_doc(), "personal", "connects", _res("failed"))) is None


# --------------------------------------------------------------------------------------------- the tile


def _three() -> list[dict]:
    """Three facilities whose five marks show every state: fresh, aging, stale, failed and unchecked."""
    return [
        _fac("anvil", "Purdue Anvil", "Anvil", {"facility": {"connects": _res("pass", _ago(1))},
                                                "personal": {"connects": _res("pass", _ago(45), reason=LOGIN)}}),
        _fac("crux", "ALCF Crux", "Crux",
             {"facility": {"connects": _res("failed", _ago(1), reason="connect: endpoint offline")},
              "personal": {"connects": _res("pass", _ago(120), reason=LOGIN)}}, order=1),
        _fac("polaris", "ALCF Polaris", "Polaris", {"facility": {}, "personal": {"connects": _res("pass", _ago(0),
                                                                                                  reason=LOGIN)}},
             order=2),
    ]


def test_the_tile_draws_each_routes_state_in_shape_as_well_as_colour():
    pills = {p["name"]: p for p in _pills(status.render_tile(_three(), TODAY))}
    assert list(pills) == ["Anvil", "Crux", "Polaris"]   # the manifest's order

    def mark(name: str, route: str) -> tuple[str, ET.Element]:
        return next((state, el) for r, state, el in pills[name]["marks"] if r == route)

    assert [r for r, _s, _e in pills["Anvil"]["marks"]] == ["facility", "personal"]   # the facility's endpoint first
    state, el = mark("Anvil", "facility")   # a dot for the facility route: solid accent within 30 days
    assert state == "fresh" and el.tag == f"{SVG}circle" and el.get("fill") == "#56d0d6" and el.get("stroke") is None
    state, el = mark("Polaris", "personal")   # a block cursor for the personal route
    assert state == "fresh" and el.tag == f"{SVG}rect" and el.get("fill") == "#56d0d6"
    state, el = mark("Anvil", "personal")   # within 90 days: solid, darker
    assert state == "aging" and el.tag == f"{SVG}rect" and el.get("fill") == "#2e7f86" and el.get("stroke") is None
    state, el = mark("Crux", "personal")   # older: hollow
    assert state == "stale" and el.tag == f"{SVG}rect" and el.get("fill") == "none"
    assert (el.get("stroke"), el.get("stroke-width"), el.get("stroke-dasharray")) == ("#7d8da0", "1.5", None)
    state, el = mark("Crux", "facility")   # the last check failed: a coral cross, never a dot
    assert state == "failed" and el.tag == f"{SVG}path" and el.get("stroke") == "#ff7b72" and el.get("fill") == "none"
    state, el = mark("Polaris", "facility")   # not checked yet: a dashed outline
    assert state == "unchecked" and el.tag == f"{SVG}circle" and el.get("fill") == "none"
    assert el.get("stroke") == "#5b6f86" and el.get("stroke-dasharray")


def test_the_depth_chevrons_light_the_deepest_level_any_route_passed():
    runs = {"connects": _res("pass"), "runs": _res("pass", sweep="2026-12-11T09:05:00Z")}
    docs = [_fac("one", "Org One", "One", {"personal": {"connects": _res("pass")}}),
            _fac("two", "Org Two", "Two", {"facility": {"connects": _res("pass")}, "personal": runs}, order=1),
            _fac("three", "Org Three", "Three",
                 {"personal": {**runs, "full": _res("pass", sweep="2026-12-11T09:10:00Z")}}, order=2)]
    pills = _pills(status.render_tile(docs, TODAY))
    assert [p["lit"] for p in pills] == [1, 2, 3]
    assert all(len(p["depth"]) == 3 for p in pills)
    assert [el.get("stroke") for el in pills[0]["depth"]] == ["#56d0d6", "#2b4560", "#2b4560"]   # the rest dim


def test_a_facility_with_no_passing_route_is_left_out_of_the_tile():
    docs = [_fac("anvil", "Purdue Anvil", "Anvil", {"personal": {"connects": _res("pass", reason=LOGIN)}}),
            _fac("bee", "Bee Cluster", "Bee", {"personal": {"connects": _res("failed", reason="error: RuntimeError")}},
                 order=1),
            _fac("mid", "Mid Cluster", "Mid", {"personal": {}}, order=2),
            _fac("old", "Old Cluster", "Old", {"personal": {"connects": _res("pass", _ago(400), reason=LOGIN)}},
                 order=3)]
    # a pass long ago is still a pass (hollow); a failure, or nothing yet, is not
    assert [p["name"] for p in _pills(status.render_tile(docs, TODAY))] == ["Anvil", "Old"]
    alone = status.render_tile(docs[1:3], TODAY)   # none passing: the wordmark alone
    assert _pills(alone) == [] and "hpc-bridge" in "".join(ET.fromstring(alone).itertext())


def test_the_pills_flow_in_centred_rows_that_fit_the_tile():
    names = ["Anvil", "Delta", "DeltaAI", "Expanse", "ACES", "Bridges-2", "Perlmutter", "Polaris", "Aurora", "Crux",
             "Sophia", "Midway3", "A" + "b" * 59]   # the longest name a manifest may give
    both = {"facility": {"connects": _res("pass")}, "personal": {"connects": _res("pass", reason=LOGIN)}}
    docs = [_fac(f"f{i}", f"Org {n}", n, both, order=i) for i, n in enumerate(names)]
    svg = status.render_tile(docs, TODAY)
    root = ET.fromstring(svg)
    width, height = float(root.get("width")), float(root.get("height"))
    assert root.get("viewBox") == f"0 0 {root.get('width')} {root.get('height')}"
    pills = _pills(svg)
    assert [p["name"] for p in pills] == names   # read left to right, top to bottom: the manifest's order
    rows: dict[float, list[dict]] = {}
    for p in pills:
        rows.setdefault(p["box"]["y"], []).append(p["box"])
    ys = sorted(rows)
    assert len(ys) >= 3
    assert all(b - a == pytest.approx(32 + 8) for a, b in pairwise(ys))   # 32 tall, 8 apart
    assert height == pytest.approx(ys[-1] + 32 + 26)
    for i, y in enumerate(ys):
        boxes = rows[y]
        left, right = boxes[0]["x"], width - (boxes[-1]["x"] + boxes[-1]["width"])
        assert left >= 32 - 0.01 and right >= 32 - 0.01, y          # inside the tile's padding
        assert left == pytest.approx(right, abs=0.02), y              # centred
        assert all(a["x"] + a["width"] + 8 == pytest.approx(b["x"], abs=0.02) for a, b in pairwise(boxes))
        if i + 1 < len(ys):   # a row is as full as the width allows: the next row's first pill would not fit
            used = boxes[-1]["x"] + boxes[-1]["width"] - boxes[0]["x"]
            assert used + 8 + rows[ys[i + 1]][0]["width"] > width - 64
    for p in pills:   # each text run's width is fixed (whatever the font), inside its pill, before its marks
        t, box = p["text"], p["box"]
        assert t.get("lengthAdjust") == "spacingAndGlyphs"
        tx, tl = float(t.get("x")), float(t.get("textLength"))
        assert tl == pytest.approx(len(p["name"]) * 0.6 * 14)
        spans = [_xs(el) for _r, _s, el in p["marks"]]
        assert box["x"] < tx and tx + tl < min(a for a, _b in spans)
        assert max(b for _a, b in spans) < box["x"] + box["width"]


def test_the_tile_is_one_self_contained_svg_that_says_what_it_shows():
    svg = status.render_tile(_three(), TODAY)
    root = ET.fromstring(svg)   # it parses
    assert root.tag == f"{SVG}svg" and root.get("role") == "img"
    title = root.find(f"{SVG}title").text
    assert root.get("aria-label") == title
    assert title.index("Purdue Anvil") < title.index("ALCF Crux") < title.index("ALCF Polaris")
    for words in ("the facility's own endpoint", "your own endpoint over SSH", "passed in the last 30 days",
                  "passed in the last 90 days", "passed more than 90 days ago", "the last check failed",
                  "not checked yet", "connects"):
        assert words in title, words
    for el in root.iter():   # nothing it could fetch or run
        tag = el.tag.removeprefix(SVG)
        assert tag not in ("script", "foreignObject", "image", "use", "a", "style", "iframe"), tag
        for k, v in el.attrib.items():
            assert "href" not in k and "url(" not in v and not k.startswith("on"), (tag, k)
    assert "http" not in svg.replace('xmlns="http://www.w3.org/2000/svg"', "")
    texts = list(root.iter(f"{SVG}text"))   # system fonts only; every text run of a fixed width
    assert texts and all(t.get("font-family") == FONT and t.get("font-weight") == "600" for t in texts)
    assert all(float(t.get("textLength")) > 0 and t.get("lengthAdjust") == "spacingAndGlyphs" for t in texts)
    assert texts[0].text == "hpc-bridge" and texts[0].get("fill") == "#e6edf3"   # the wordmark, then the pills
    edge = root.find(f"{SVG}rect")   # the tile: navy, radius 18, a faint edge
    assert (edge.get("fill"), edge.get("rx"), edge.get("stroke")) == ("#10233a", "18", "#ffffff")
    assert float(edge.get("stroke-opacity")) == pytest.approx(0.10)
    chevron = next(el for el in root.iter(f"{SVG}path") if el.get("class") == "chevron")
    assert (chevron.get("stroke"), chevron.get("stroke-linecap"), chevron.get("fill")) == ("#56d0d6", "round", "none")
    assert any(el.get("class") == "cursor" and el.get("fill") == "#56d0d6" for el in root.iter(f"{SVG}rect"))
    for p in _pills(svg):
        assert p["text"].get("fill") == "#e6edf3"
    assert all(g.get("class") != "pill" or g.find(f"{SVG}rect").get("fill") == "#18324f"
               for g in root.iter(f"{SVG}g"))


# --------------------------------------------------------------------------------------------- merge


def test_results_merge_per_facility_route_and_level():
    doc = _doc()
    doc = status.merge(doc, "facility", "connects", _res("pass", "2026-12-01"))
    doc = status.merge(doc, "personal", "connects", _res("failed", "2026-12-01"))
    doc = status.merge(doc, "personal", "connects", _res("pass", "2026-12-11", reason="attached; detached"))
    assert doc["routes"]["facility"]["connects"]["date"] == "2026-12-01"          # the other route untouched
    assert doc["routes"]["personal"]["connects"]["result"] == "pass"              # pass replaces failed
    assert "runs" not in doc["routes"]["personal"]                                 # other levels untouched
    # a decisive result clears the note of an earlier skip
    doc = status.merge(doc, "personal", "connects", _res("skipped", "2026-12-12"))
    doc = status.merge(doc, "personal", "connects", _res("pass", "2026-12-13"))
    assert "skipped" not in doc["routes"]["personal"]["connects"]


def test_merge_does_not_change_its_input_and_refuses_what_it_does_not_know():
    doc = _doc()
    status.merge(doc, "personal", "connects", _res("pass"))
    assert doc == _doc()
    for route, level, result in (("nope", "connects", "pass"), ("personal", "fly", "pass"),
                                 ("personal", "connects", "maybe")):
        with pytest.raises(ValueError):
            status.merge(doc, route, level, _res(result))


def test_an_older_result_never_replaces_a_newer_one():
    """Later sweep wins wherever results combine (round 2): an --apply of an older sweep's kept results, or a skip
    older than the standing result, changes nothing."""
    doc = status.merge(_doc(), "facility", "connects", _res("pass", "2026-12-12", "2026-12-12T09:00:00Z"))
    older = status.merge(doc, "facility", "connects", _res("failed", "2026-12-11", "2026-12-11T09:00:00Z",
                                                           reason="connect: endpoint offline"))
    assert older == doc
    assert status.merge(doc, "facility", "connects", _res("skipped", "2026-12-11", "2026-12-11T10:00:00Z")) == doc
    newer_skip = status.merge(doc, "facility", "connects", _res("skipped", "2026-12-13", "2026-12-13T09:00:00Z"))
    assert newer_skip["routes"]["facility"]["connects"]["skipped"]["date"] == "2026-12-13"
    assert status.merge(newer_skip, "facility", "connects", _res("pass", "2026-12-14", "2026-12-14T09:00:00Z")) \
        ["routes"]["facility"]["connects"].get("skipped") is None   # a later decisive result clears it
    # ...and the same through the runner's own rebuild (the review's probe, item 3)
    from live.manifest import Facility, Route

    fac = Facility("anvil", "Purdue Anvil", "anvil", (Route("facility", "globus"),), ("connects",), 0)
    record = {"facility": "anvil", "route": "facility", "level": "connects",
              "result": _res("failed", "2026-12-11", "2026-12-11T09:00:00Z", reason="connect: endpoint offline")}
    e = run.build_docs([fac], [doc], [record])[0]["routes"]["facility"]["connects"]
    assert (e["result"], e["sweep"]) == ("pass", "2026-12-12T09:00:00Z")


def test_a_facility_doc_keeps_its_results_and_takes_the_manifest_facts():
    old = status.merge(_doc(), "personal", "connects", _res("pass"))
    new = status.facility_doc("anvil", "Anvil (renamed)", ["facility", "personal"], ["connects"], 3, old=old,
                              short="Anvil", org="Purdue", needs={"personal": "SSH to Anvil with a key"})
    assert new["name"] == "Anvil (renamed)" and new["order"] == 3 and new["levels"] == ["connects"]
    assert (new["short"], new["org"], new["needs"]) == ("Anvil", "Purdue", {"personal": "SSH to Anvil with a key"})
    assert new["schema"] == status.SCHEMA == 2
    assert new["routes"]["personal"]["connects"]["result"] == "pass"
    assert new["routes"]["facility"] == {}
    bare = status.facility_doc("bee", "Bee Cluster", ["personal"], ["connects"], 0)   # no short name: the name
    assert (bare["short"], bare["org"], bare["needs"]) == ("Bee Cluster", None, {})
    # a route this checkout's manifest does not list stays, results and all (review round 3: --retire removes one)
    narrower = status.facility_doc("anvil", "Purdue Anvil", ["facility"], ["connects"], 0, old=old)
    assert list(narrower["routes"]) == ["facility", "personal"]
    assert narrower["routes"]["personal"]["connects"]["result"] == "pass"


def test_a_publish_from_a_checkout_that_lacks_a_facility_keeps_its_results():
    """Review round 3, item 2: an older checkout's manifest does not list a facility a newer one added; publishing
    from it keeps that facility's document as it is."""
    from live.manifest import Facility, Route

    fac = Facility("anvil", "Purdue Anvil", "anvil", (Route("facility", "globus"),), ("connects",), 0)
    newer = status.merge(status.facility_doc("stampede3", "TACC Stampede3", ["personal"], ["connects"], 9),
                         "personal", "connects", _res("pass", reason="login node up; login commands answered; "
                                                      "torn down"))
    docs = run.build_docs([fac], [newer], [])
    assert [d["id"] for d in docs] == ["anvil", "stampede3"]
    assert docs[1] == newer


# --------------------------------------------------------------------------------------------- STATUS.md


ALCF_SSH = "An ALCF account and a project to charge; your MobilePASS+ passcode, once, in your own terminal"
ALCF_GLOBUS = "An ALCF project to charge; your Globus login linked to your ALCF account"


def _page_docs() -> list[dict]:
    """Four facilities, given in the manifest's order (not A-Z): two routes, one, a deeper pass, nothing yet."""
    later = "2026-12-11T10:00:00Z"
    polaris = _fac("polaris", "ALCF Polaris", "Polaris",
                   {"facility": {"connects": _res("pass")}, "personal": {"connects": _res("pass", reason=LOGIN)}},
                   needs={"facility": ALCF_GLOBUS, "personal": ALCF_SSH}, org="ALCF")
    sophia =_fac("sophia", "ALCF Sophia", "Sophia",
                  {"personal": {"connects": _res("pass", sweep=later, reason=LOGIN, version="0.1.36"),
                                "runs": _res("pass", sweep=later, reason=LOGIN, version="0.1.36")}},
                  order=1, needs={"personal": ALCF_SSH})
    crux = _fac("crux", "ALCF Crux", "Crux",
                {"facility": {"connects": _res("failed", reason="connect: endpoint offline")},
                 "personal": {"connects": _res("pass", reason=LOGIN)}},
                order=2, needs={"facility": ALCF_GLOBUS, "personal": ALCF_SSH})
    crux = status.merge(crux, "personal", "connects", _res("skipped", "2026-12-12", reason="connect: needs sign-in"))
    bee = _fac("bee", "Bee Cluster", "Bee", {"facility": {}, "personal": {}}, order=3, levels=("connects",))
    return [polaris, sophia, crux, bee]


def test_the_status_page_opens_with_the_tile_and_its_key():
    md = status.render_status(_page_docs())
    first, key = md.split("\n\n")[:2]
    assert first == ('<p align="center"><img src="tile.svg" width="600" '
                     'alt="hpc-bridge: the HPC facilities it has been tested on"></p>')
    assert key.startswith('<p align="center"><sub>') and key.endswith("</sub></p>") and "\n" not in key
    for words in ("Chevrons: how far the check went (connects, runs, full)", "Dot: the facility's own endpoint",
                  "Cursor: your own endpoint over SSH", "Bright: passed in the last 30 days", "hollow", "✕",
                  "dashed: not checked yet"):
        assert words in key, words
    assert not any(ln.startswith("# ") for ln in md.splitlines())   # no h1: the tile heads the page (board E)
    assert md.endswith("\n")


def test_the_status_page_has_one_section_per_facility_a_to_z():
    md = status.render_status(_page_docs())
    heads = [ln for ln in md.splitlines() if ln.startswith("## ")]
    assert heads == ["## ALCF Crux", "## ALCF Polaris", "## ALCF Sophia", "## Bee Cluster"]
    polaris = md.split("## ALCF Polaris\n")[1].split("\n## ")[0]
    assert ("| Way in | Checked | Result | What that proved |\n|---|---|---|---|\n"
            "| ALCF's own endpoint (no SSH) | 2026-12-11 | ✓ connects | attached to the facility's endpoint and let go |\n"
            "| your own endpoint over SSH | 2026-12-11 | ✓ connects | set up on a login node, ran commands there, left "
            "nothing running |\n") in polaris
    assert "**Try it.** Ask your agent:\n\n```\nconnect to Polaris\n```\n" in polaris
    assert (f"**You need:**\n\n- ALCF's own endpoint (no SSH): {ALCF_GLOBUS}.\n"
            f"- Your own endpoint over SSH: {ALCF_SSH}.\n") in polaris
    assert "**Not checked yet:** a billed block (runs) · jobs, campaigns and swarms (full).\n" in polaris
    # one row per route and level decided; the deepest level passed leaves only `full` unchecked
    sophia = md.split("## ALCF Sophia\n")[1].split("\n## ")[0]
    assert ("| your own endpoint over SSH | 2026-12-11 | ✓ runs | started a small billed block and ran a command on a "
            "compute node; its cost was not checked against the scheduler's own record |") in sophia   # no evidence
    assert f"**You need:** {ALCF_SSH}.\n" in sophia   # one route: one line
    assert "**Not checked yet:** jobs, campaigns and swarms (full).\n" in sophia
    # a failure says why; a facility route of a facility with no `org` is the facility's own endpoint; skips unsaid
    crux = md.split("## ALCF Crux\n")[1].split("\n## ")[0]
    assert ("| the facility's own endpoint (no SSH) | 2026-12-11 | ✕ connects failed | the check failed "
            "(connect: endpoint offline) |") in crux
    assert "skipped" not in md and "2026-12-12" not in md
    # nothing decided yet: said, and every level it takes is still to check
    bee = md.split("## Bee Cluster\n")[1]
    assert "| your own endpoint over SSH | — | not checked yet | — |" in bee
    assert "**Not checked yet:** the free check (connects).\n" in bee and "You need" not in bee


def test_the_status_page_ends_with_the_version_of_the_latest_results_and_the_vault_doc():
    md = status.render_status(_page_docs())
    footer = md.rstrip("\n").split("\n---\n")[-1].strip()
    assert footer == (f"<sub>Checked by hpc-bridge's live runner with hpc-bridge 0.1.36 · [How the checks work]"
                      f"({VAULT_DOC})</sub>")   # Sophia's, the latest sweep
    assert "0.1.36" not in md.split("\n---\n")[0]


def test_the_status_page_draws_a_document_from_before_the_short_names_too():
    """A document of schema 1 (before short names and needs lines) still renders: its name, and no needs."""
    old = {"schema": 1, "id": "anvil", "name": "Purdue Anvil", "order": 0, "levels": ["connects"],
           "routes": {"personal": {"connects": _res("pass", reason=LOGIN)}}}
    md = status.render_status([old])
    assert "## Purdue Anvil" in md and "connect to Purdue Anvil" in md and "You need" not in md
    assert [p["name"] for p in _pills(status.render_tile([old], TODAY))] == ["Purdue Anvil"]


# --------------------------------------------------------------------------------------------- recolour


def _write_doc(d: Path, doc: dict) -> None:
    (d / "facilities").mkdir(parents=True, exist_ok=True)
    (d / "facilities" / f"{doc['id']}.json").write_text(json.dumps(doc))


def test_recolour_redraws_the_tile_by_date_and_is_idempotent(tmp_path):
    doc = status.merge(_doc(), "personal", "connects", _res("pass", "2026-12-01"))
    _write_doc(tmp_path, doc)
    changed = status.recolour(tmp_path, TODAY)
    assert sorted(changed) == ["README.md", "STATUS.md", "tile.svg"]
    assert (tmp_path / "README.md").read_text() == status.BRANCH_README
    snap = {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
    assert status.recolour(tmp_path, TODAY) == []                       # the same day: nothing to change
    assert {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()} == snap
    assert [s for _r, s, _e in _pills((tmp_path / "tile.svg").read_text())[0]["marks"]] == ["unchecked", "fresh"]
    later = dt.date(2027, 1, 15)                                         # 45 days on: the pass is aging
    assert status.recolour(tmp_path, later) == ["tile.svg"]              # STATUS.md has no date of today in it
    assert [s for _r, s, _e in _pills((tmp_path / "tile.svg").read_text())[0]["marks"]] == ["unchecked", "aging"]
    assert status.recolour(tmp_path, later) == []
    snap = {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
    assert recolour.main([str(tmp_path), "--today", "2027-01-15"]) == 0   # the workflow's call: no change either
    assert {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()} == snap
    assert _public().check_tree(tmp_path, today=later) == []


def test_the_branch_files_are_exactly_what_the_documents_imply(tmp_path):
    """A facility the manifest dropped leaves no stale file behind (round 2, item 2): a rebuild writes what the
    documents imply and deletes every other generated file, and check_tree, strict, then passes."""
    delta = status.facility_doc("delta", "NCSA Delta", ["personal"], ["connects"], 0)
    gone = status.facility_doc("gone", "Gone Cluster", ["personal"], ["connects"], 1)
    status.write_text(tmp_path / "facilities" / "delta.json", status.dumps(delta))
    status.write_text(tmp_path / "facilities" / "gone.json", status.dumps(gone))
    status.recolour(tmp_path, TODAY)
    assert _public().check_tree(tmp_path, today=TODAY) == []
    status.rebuild(tmp_path, TODAY, docs=[delta])    # `gone` left the manifest
    assert sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*") if p.is_file()) == [
        "README.md", "STATUS.md", "facilities/delta.json", "tile.svg"]
    assert _public().check_tree(tmp_path, today=TODAY) == []
    status.rebuild(tmp_path, TODAY, docs=[])         # every facility retired: no tile, no page
    assert sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*") if p.is_file()) == ["README.md"]


def test_no_badge_json_is_drawn_and_a_rebuild_removes_the_old_ones(tmp_path):
    """The tile replaces the shields badges (L33): no badge JSON is generated any more, a rebuild (a sweep's, or the
    daily redraw's) deletes the ones on the branch, and the allow-list refuses one."""
    doc = status.merge(_doc(), "personal", "connects", _res("pass", reason=LOGIN))
    _write_doc(tmp_path, doc)
    old = tmp_path / "badges" / "anvil-personal.json"
    status.write_text(old, json.dumps({"schemaVersion": 1, "label": "personal", "message": "connects · 2026-12-11",
                                       "color": "brightgreen", "cacheSeconds": 3600}))
    assert "badges/anvil-personal.json" in status.recolour(tmp_path, TODAY)
    assert not (tmp_path / "badges").exists()
    status.write_text(old, "{}")
    status.rebuild(tmp_path, TODAY, docs=[doc])
    assert not (tmp_path / "badges").exists()
    status.write_text(old, "{}")
    problems = _public().check_tree(tmp_path, today=TODAY)
    assert any("badges/anvil-personal.json" in x and "may hold" in x for x in problems), problems


def test_recolour_exits_zero_when_there_is_nothing_yet(tmp_path, capsys):
    assert recolour.main([str(tmp_path / "no-such-branch")]) == 0
    assert recolour.main([str(tmp_path)]) == 0
    assert not any(tmp_path.iterdir())
    assert "nothing to re-colour" in capsys.readouterr().out


# --------------------------------------------------------------------------------------------- the public allow-list


def test_the_vocabulary_covers_every_answer_hpc_bridge_can_give():
    """A new phase or status in hpc-bridge must be added to the allow-list, or a result naming it is refused."""
    from typing import get_args

    from hpc_bridge.models import ConnectFacilityResult, EndpointStatus, ShellOutcome

    p = _public()
    assert set(get_args(ConnectFacilityResult.model_fields["phase"].annotation)) <= p.CONNECT_PHASES
    assert set(get_args(EndpointStatus.model_fields["status"].annotation)) <= p.STATUSES
    assert set(get_args(ShellOutcome.model_fields["phase"].annotation)) <= p.SHELL_PHASES


def test_a_public_result_holds_only_allow_listed_text():
    p = _public()
    ok = _res("failed", reason="connect: answered unsupported", evidence={"step": "connect", "phase": "unsupported"})
    assert p.entry_problems(ok, "x") == []
    for kind in ("attached; detached", "connect: not up within 15 min", "ssh: cannot reach", "ssh: refused (sign-in)",
                 "versions: command failed (rc 2)", "scheduler: answered cold_start", "error: RuntimeError",
                 "teardown: not confirmed (up)", "interrupted; then teardown: not confirmed (tearing_down)",
                 "connect: needs sign-in; then teardown: error TimeoutError", "plan: paused"):
        assert p.reason_ok(kind), kind
    bad = {
        "raw notice": dict(ok, reason="connect answered failed: NO SSH ACCESS to crux as zqlocal"),
        "free kind": dict(ok, reason="connect: Connection closed by 10.201.3.4."),
        "unknown phase": dict(ok, reason="connect: answered zqlocal"),
        "unknown class": dict(ok, reason="error: Zq Local"),
        "loose version": dict(ok, version="0.1.35 (zqlocal)"),
        "python rc": dict(ok, evidence={"python": "3.11.5+local"}),
        "count as text": dict(ok, evidence={"queues": "12"}),
        "a bool count": dict(ok, evidence={"allocations": True}),
        "extra evidence": dict(ok, evidence={"notice": "hello"}),
        "extra key": dict(ok, detail="x"),
        "loose date": dict(ok, date="11 Dec 2026"),
        "commit": dict(ok, commit="HEAD~1"),
    }
    for what, entry in bad.items():
        assert p.entry_problems(entry, "x"), what


def test_a_version_has_three_parts_at_most_so_no_full_address_passes():
    """The shape alone cannot tell `10.201.3` from a version: what keeps an address out is where a version is read
    (the anchored lines, below). The cap keeps a whole IPv4 out of the gate."""
    p = _public()
    assert p.version("3.11.5") == "3.11.5" and p.version("0.1.35") == "0.1.35" and p.version("4") == "4"
    for v in ("198.51.100.12", "3.11.5.1", "3.11.5rc1", " 3.11.5", "3.11.5\n", "v3.11.5"):
        assert p.version(v) is None, v


def _login_shell(command: str):
    """The login shape as hpc-bridge's session wrapper really runs a command (review round 3): the endpoint venv
    scrubbed from PATH, so `python3` is the node's own, without the endpoint; the scheduler answers."""
    if "python" in command:
        return types.SimpleNamespace(phase="complete", exit_code=1, notice=None, stderr_snippet="",
                                     stdout="ModuleNotFoundError: No module named 'globus_compute_endpoint'\n")
    if "sinfo" in command:
        return types.SimpleNamespace(phase="complete", exit_code=0, notice=None, stderr_snippet="",
                                     stdout="debug up 1:00 0/1/0/1 a1\nWARNING: proxy 10.201.3.4 refused\n")
    return types.SimpleNamespace(phase="complete", exit_code=0, notice=None, stderr_snippet="", stdout="")


def _canary_api(canary):
    class Api(connects.HpcBridge):
        commands: list[str]

        def new_app(self):
            return types.SimpleNamespace(session_facilities={}, shapes={})

        async def connect(self, app, facility, **kw):
            return types.SimpleNamespace(phase="needs_account", notice="up")

        async def run_shell(self, app, command):
            self.commands.append(command)
            return _login_shell(command)

        async def teardown(self, app):
            return types.SimpleNamespace(status="down", notice="")

        def canary(self, app):
            return canary

    api = Api()
    api.commands = []
    return api


def test_the_versions_come_from_the_canary_not_the_login_shells_python():
    """Review round 3, item 1: hpc-bridge's session wrapper takes the endpoint venv off PATH for every run_shell, so a
    login-shape `python3` has no endpoint to ask. The versions are the canary's structured fields (the canary is never
    wrapped), each checked against the version pattern; no command asks for them."""
    from hpc_bridge.runner import CanaryResult

    t = connects.Target("anvil", "personal", "personal", connect_as="anvil-personal", entry=object(), host="h",
                        endpoint_name="hpc-bridge-live-anvil-personal", scheduler="slurm")
    api = _canary_api(CanaryResult(ok=True, worker_python="3.11.5", worker_gce="4.18.0"))
    o = asyncio.run(connects.run_connects(api, t, sleep=lambda s: asyncio.sleep(0), out=lambda s: None))
    assert (o.result, o.evidence["python"], o.evidence["endpoint"]) == ("pass", "3.11.5", "4.18.0")
    assert not any("python" in c for c in api.commands)
    assert o.evidence["queues"] == 2   # what the scheduler printed, counted; never read for a version
    for bad in (CanaryResult(ok=True, worker_python="3.11.5\n", worker_gce="10.201.3.4"),
                CanaryResult(ok=True, worker_python="3.11.5.1", worker_gce="4.18.0rc1"),
                CanaryResult(ok=False, worker_python="3.11.5", worker_gce="4.18.0"), None):
        o = asyncio.run(connects.run_connects(_canary_api(bad), t, sleep=lambda s: asyncio.sleep(0),
                                              out=lambda s: None))
        assert o.result == "pass" and "python" not in o.evidence and "endpoint" not in o.evidence, bad


def test_the_public_check_refuses_any_file_it_does_not_know(tmp_path):
    p = _public()
    doc = status.merge(_doc(), "personal", "connects", _res("pass", reason="login node up; login commands answered; "
                                                             "torn down"))
    _write_doc(tmp_path, doc)
    status.recolour(tmp_path, TODAY)
    assert p.check_tree(tmp_path, today=TODAY) == []
    (tmp_path / "notes.txt").write_text("hello\n")
    assert any("notes.txt" in x for x in p.check_tree(tmp_path, today=TODAY))
    (tmp_path / "notes.txt").unlink()
    (tmp_path / "STATUS.md").write_text(status.render_status([doc]) + "\nby zqlocal\n")
    assert any("STATUS.md" in x for x in p.check_tree(tmp_path, today=TODAY))
    status.recolour(tmp_path, TODAY)
    (tmp_path / "README.md").write_text(status.BRANCH_README + "by zqlocal\n")
    assert any("README.md" in x for x in p.check_tree(tmp_path, today=TODAY))


def test_the_public_check_refuses_a_tampered_or_stale_tile(tmp_path):
    """tile.svg is drawn from the documents alone, as seen today: anything else in its place is refused."""
    p = _public()
    doc = status.merge(_doc(), "personal", "connects", _res("pass", reason=LOGIN))
    _write_doc(tmp_path, doc)
    status.recolour(tmp_path, TODAY)
    assert p.check_tree(tmp_path, today=TODAY) == []
    drawn = (tmp_path / "tile.svg").read_text()
    for tampered in (drawn.replace(">Anvil<", ">zqlocal<"),
                     drawn.replace("</svg>", '<image href="https://example.org/x.png"/></svg>'),
                     drawn.replace("</svg>", "<script>alert(1)</script></svg>"), ""):
        (tmp_path / "tile.svg").write_text(tampered)
        assert any("tile.svg" in x for x in p.check_tree(tmp_path, today=TODAY)), tampered[-60:]
    (tmp_path / "tile.svg").unlink()
    assert any("tile.svg" in x for x in p.check_tree(tmp_path, today=TODAY))   # missing
    status.recolour(tmp_path, TODAY)
    assert p.check_tree(tmp_path, today=TODAY) == []
    assert any("tile.svg" in x for x in p.check_tree(tmp_path, today=dt.date(2027, 3, 1)))   # another day's tile


def test_a_published_needs_line_is_the_manifests_own(tmp_path):
    """A needs line is reviewed text: it reaches the branch only through the manifest. With the manifest's lines,
    each one published must be the manifest's own for that facility and route; without, its shape alone is checked
    (no markup, no address, no path, one line)."""
    p = _public()
    doc = _fac("sophia", "ALCF Sophia", "Sophia", {"personal": {"connects": _res("pass", reason=LOGIN)}},
               needs={"personal": ALCF_SSH})
    _write_doc(tmp_path, doc)
    status.recolour(tmp_path, TODAY)
    assert p.check_tree(tmp_path, today=TODAY) == []
    assert p.check_tree(tmp_path, today=TODAY, needs={"sophia": {"personal": ALCF_SSH}}) == []
    assert any("needs" in x for x in p.check_tree(tmp_path, today=TODAY,
                                                    needs={"sophia": {"personal": "Something else"}}))
    assert any("needs" in x for x in p.check_tree(tmp_path, today=TODAY, needs={}))   # not the manifest's facility
    for bad in ({"personal": "mail zqlocal@example.org"}, {"personal": "see /home/zqlocal"},
                {"personal": "[a link](https://example.org)"}, {"personal": "An account | a key"},
                {"personal": "<b>An account</b>"}, {"personal": "A" * 201}, {"personal": 3},
                {"facility": "A route it does not have"}, ["personal"]):
        _write_doc(tmp_path, dict(doc, needs=bad))
        status.recolour(tmp_path, TODAY)
        assert any("needs" in x for x in p.check_tree(tmp_path, today=TODAY)), bad
        assert "zqlocal" not in (tmp_path / "STATUS.md").read_text() and "<b>" not in (tmp_path / "STATUS.md").read_text()
    for field, bad in (("short", "Sophia <b>"), ("org", "ALCF [x](y)"), ("org", 3)):
        _write_doc(tmp_path, dict(doc, **{field: bad}))
        assert any(field in x for x in p.check_tree(tmp_path, today=TODAY)), field


# --------------------------------------------------------------------------------------------- the log scrub


def _scrubber() -> scrub.Scrubber:
    return scrub.Scrubber(logins={"zqlocal", "x-zqremote"}, accounts={"CIS999111", "pi-someone"},
                          aliases={"mycrux"}, other={"secretword"})


def test_scrub_removes_logins_accounts_aliases_and_home_paths():
    s = _scrubber()
    text = ("first contact over SSH: x-zqremote@login04.anvil.rcac.purdue.edu; ssh mycrux as zqlocal "
            "in /home/zqlocal/hpc-bridge and /Users/zqlocal/Library and /u/x-zqremote/x; "
            "account cis999111 (CIS999111-gpu), pi-someone; secretword; identity zqlocal@example.org")
    out = s.text(text)
    for leaked in ("zqlocal", "x-zqremote", "cis999111", "CIS999111", "pi-someone", "mycrux", "secretword"):
        assert leaked.lower() not in out.lower(), (leaked, out)
    assert "<user>@login04.anvil.rcac.purdue.edu" in out
    assert "/home/<user>/hpc-bridge" in out and "/Users/<user>/Library" in out
    assert "<account>-gpu" in out and "ssh <alias> as <user>" in out
    assert s.leaks(out) == []
    assert s.leaks(text)   # and it says what would have leaked


def test_scrub_catches_what_the_review_found():
    """Round 1 of the review: an address before a full stop, compressed IPv6, a login joined with `_` or digits."""
    s = scrub.Scrubber(logins={"zqlocal"}, accounts={"cis999111"}, aliases={"my-bastion.example.org"})
    for text, gone in (("Connection closed by 10.201.3.4.", "10.201.3.4"),
                       ("pinned login node 198.51.100.12.", "198.51.100.12"),
                       ("connect to host 2001:db8:0:1800::12 port 22: No route to host", "2001:db8"),
                       ("user zqlocal_lab in /scratch/zqlocal2", "zqlocal"),
                       ("account cis999111 used", "cis999111"),
                       ("via jump host my-bastion.example.org as zqlocal", "bastion")):
        assert gone not in s.text(text), text
    kept = "walltime 00:30:00, endpoint 4.18.0"
    assert s.text(kept) == kept


def test_scrub_catches_strangers_too_and_leaves_public_words():
    s = scrub.Scrubber()
    out = s.text("someone@host.example.org from 10.1.2.3 and 2001:db8:d803:51d5:c914:2ce2:841a:101f in /home/bob/x "
                 "walltime 00:30:00, endpoint v4.18.0, crux.alcf.anl.gov")
    assert "someone" not in out and "bob" not in out and "10.1.2.3" not in out and "2001:db8" not in out
    assert "00:30:00" in out and "4.18.0" in out and "crux.alcf.anl.gov" in out


def test_scrub_walks_nested_results_and_keeps_numbers():
    s = _scrubber()
    out = s.obj({"reason": "zqlocal failed", "evidence": {"notice": ["mycrux down", 3], "spend": 0.0}})
    assert out == {"reason": "<user> failed", "evidence": {"notice": ["<alias> down", 3], "spend": 0.0}}


def test_scrub_word_boundaries_spare_longer_words():
    s = scrub.Scrubber(logins={"gus"})
    assert s.text("gus ran augustus") == "<user> ran augustus"


# --------------------------------------------------------------------------------------------- manifest


def _registry() -> dict:
    return manifest.registry_routes()


def test_the_committed_manifest_is_valid_and_public_only():
    facilities = manifest.load_manifest(manifest.MANIFEST, registry=_registry())
    ids = [f.id for f in facilities]
    assert ids == ["anvil", "delta", "deltaai", "expanse", "aces", "bridges2", "perlmutter", "polaris", "aurora",
                   "crux", "sophia", "midway3"]   # the design's table, in its order
    by = {f.id: f for f in facilities}
    assert [r.name for r in by["crux"].routes] == ["facility", "personal"]   # both routes since 0.1.34
    assert by["bridges2"].levels == ("connects",)
    # in the registry since 2026-12-11, one personal route each; ACES, Bridges-2 and Midway3 are still brought clusters
    for fid in ("deltaai", "perlmutter", "aurora", "sophia"):
        assert by[fid].registry == fid and [r.name for r in by[fid].routes] == ["personal"], fid
    assert all(by[fid].registry is None for fid in ("aces", "bridges2", "midway3"))
    raw = yaml.safe_load(manifest.MANIFEST.read_text())

    def keys(o):
        if isinstance(o, dict):
            for k, v in o.items():
                yield k
                yield from keys(v)
        elif isinstance(o, list):
            for v in o:
                yield from keys(v)

    assert not set(keys(raw)) & manifest.PRIVATE_KEYS
    text = manifest.MANIFEST.read_text()
    assert "/home/" not in text and "/Users/" not in text and "@" not in text


def test_the_committed_manifest_says_what_each_route_needs_in_one_public_line():
    """STATUS.md's "You need", per facility and route: a short reviewed line of public facts in the manifest, the only
    way one reaches the branch; with the short name the tile and `connect to` use, and the organisation that runs a
    facility's own endpoint."""
    p = _public()
    facilities = manifest.load_manifest(manifest.MANIFEST, registry=_registry())
    for f in facilities:
        assert set(f.needs) == {r.name for r in f.routes}, f.id
        assert all(p.NEEDS.fullmatch(line) for line in f.needs.values()), f.id
        assert f.short and p.NAME.fullmatch(f.short) and f.short in f.name, f.id
        assert f.org is None or (p.NAME.fullmatch(f.org) and f.org in f.name), f.id
    by = {f.id: f for f in facilities}
    assert [by[i].short for i in ("anvil", "delta", "polaris", "midway3")] == ["Anvil", "Delta", "Polaris", "Midway3"]
    assert {i: by[i].org for i in ("anvil", "delta", "polaris", "crux")} == {
        "anvil": "Purdue", "delta": "NCSA", "polaris": "ALCF", "crux": "ALCF"}
    assert by["polaris"].needs["personal"] == ALCF_SSH and by["sophia"].needs["personal"] == ALCF_SSH
    assert by["polaris"].needs["facility"] == ALCF_GLOBUS   # a project to charge on both routes
    assert all("charge" in line for f in facilities for line in f.needs.values())
    for f in facilities:   # a second factor typed once, in your own terminal; a facility route's Globus login
        for r in f.routes:
            line = f.needs[r.name]
            assert ("Globus" in line) if r.sign_in == "globus" else ("Globus" not in line), (f.id, r.name)
            assert ("in your own terminal" in line) == (r.sign_in == "mfa"), (f.id, r.name)


def _one(**over) -> dict:
    fac = {"id": "anvil", "name": "Purdue Anvil", "registry": "anvil", "routes": {"facility": "globus",
           "personal": "key"}, "levels": ["connects"],
           "needs": {"facility": "Your Globus login linked to your ACCESS identity", "personal": "SSH with a key"}}
    fac.update(over)
    return {"facilities": [{k: v for k, v in fac.items() if v is not ...}]}


@pytest.mark.parametrize(("over", "match"), [
    ({"needs": ...}, "needs"),                                                               # none at all
    ({"needs": {"facility": "Your Globus login"}}, "needs"),                                 # a route without one
    ({"needs": {"facility": "x", "personal": "y", "other": "z"}}, "needs"),
    ({"needs": {"facility": "x", "personal": "mail zqlocal@example.org"}}, "needs"),
    ({"needs": {"facility": "x", "personal": "see /home/zqlocal"}}, "needs"),
    ({"needs": {"facility": "x", "personal": "<b>An account</b>"}}, "needs"),
    ({"needs": {"facility": "x", "personal": "An account | a key"}}, "needs"),
    ({"needs": {"facility": "x", "personal": "[a link](https://example.org)"}}, "needs"),
    ({"needs": {"facility": "x", "personal": "A" * 201}}, "needs"),
    ({"needs": {"facility": "x", "personal": 3}}, "needs"),
    ({"needs": "SSH with a key"}, "needs"),
    ({"short": "Anvil <b>"}, "short"),
    ({"org": "Purdue [x](y)"}, "org"),
])
def test_the_manifest_refuses_what_it_could_not_publish(over, match):
    with pytest.raises(manifest.ManifestError, match=match):
        manifest.parse_manifest(_one(**over), registry=_registry())


def test_the_manifest_takes_a_short_name_and_an_org_or_goes_without():
    f = manifest.parse_manifest(_one(short="Anvil", org="Purdue"), registry=_registry())[0]
    assert (f.short, f.org, dict(f.needs)) == ("Anvil", "Purdue", {
        "facility": "Your Globus login linked to your ACCESS identity", "personal": "SSH with a key"})
    f = manifest.parse_manifest(_one(needs={"facility": "  Spaces  around ", "personal": "x"}), registry=_registry())[0]
    assert (f.short, f.org, f.needs["facility"]) == (None, None, "Spaces  around")


def test_the_manifest_refuses_an_unknown_registry_id():
    with pytest.raises(manifest.ManifestError, match="nosuch"):
        manifest.parse_manifest(_one(registry="nosuch"), registry=_registry())


@pytest.mark.parametrize("key", ["account", "ssh_host", "alias", "user", "gpu", "project"])
def test_the_manifest_refuses_per_user_keys(key):
    with pytest.raises(manifest.ManifestError, match=r"facilities\.local\.yaml"):
        manifest.parse_manifest(_one(**{key: "x"}), registry=_registry())
    nested = _one(registry=None, id="bee", routes={"personal": "key"}, details={key: "x"})
    with pytest.raises(manifest.ManifestError, match=r"facilities\.local\.yaml"):
        manifest.parse_manifest(nested, registry=_registry())


def test_the_manifest_refuses_a_route_the_registry_does_not_offer_and_bad_shapes():
    reg = _registry()
    with pytest.raises(manifest.ManifestError, match="route"):
        manifest.parse_manifest(_one(registry="expanse", id="expanse", routes={"facility": "globus"}), registry=reg)
    with pytest.raises(manifest.ManifestError, match="sign-in"):
        manifest.parse_manifest(_one(routes={"facility": "key", "personal": "key"}), registry=reg)
    with pytest.raises(manifest.ManifestError, match="connects"):
        manifest.parse_manifest(_one(levels=["runs"]), registry=reg)
    with pytest.raises(manifest.ManifestError, match="personal"):
        manifest.parse_manifest(_one(registry=None, routes={"facility": "globus"}), registry=reg)
    with pytest.raises(manifest.ManifestError, match="twice"):
        manifest.parse_manifest({"facilities": _one()["facilities"] * 2}, registry=reg)
    with pytest.raises(manifest.ManifestError, match="unknown"):
        manifest.parse_manifest(_one(colour="green"), registry=reg)
    with pytest.raises(manifest.ManifestError, match="name"):   # a name the public schema would refuse later
        manifest.parse_manifest(_one(name="Anvil <by gus>"), registry=reg)


def test_the_local_file_is_gitignored_and_its_example_validates():
    assert "live/facilities.local.yaml" in (REPO / ".gitignore").read_text().splitlines()
    out = subprocess.run(["git", "check-ignore", "-q", "live/facilities.local.yaml"], cwd=REPO, check=False)
    assert out.returncode == 0
    facilities = manifest.load_manifest(manifest.MANIFEST, registry=_registry())
    local = manifest.load_local(LIVE / "facilities.local.example.yaml", facilities)
    assert local.get("midway3").ssh_host
    assert local.get("anvil").runs["personal"].cap == manifest.Cap(0.5, "SU")   # stage 2's placeholder rows
    # Delta's facility template sets the GPU itself and refuses gpus= (the stewards sweep, 2026-12-16): none asked there
    assert local.get("delta").gpu and local.get("delta").runs["personal"].gpus == 1
    assert local.get("delta").runs["facility"].gpus is None
    assert local.get("deltaai").runs["personal"].cap == manifest.Cap(0.3, "GPU-hours")   # the approved table's
    assert manifest.load_local(LIVE / "no-such-file.yaml", facilities).facilities == {}


def test_the_local_file_refuses_what_it_does_not_know():
    facilities = manifest.parse_manifest(_one(), registry=_registry())
    for data, match in (({"facilities": {"nosuch": {}}}, "nosuch"),
                        ({"facilities": {"anvil": {"ssh_host": "-oProxyCommand=x"}}}, "ssh_host"),
                        ({"facilities": {"anvil": {"colour": 1}}}, "unknown"),
                        ({"facilities": {"anvil": {"accounts": {"nope": "a"}}}}, "route"),
                        ({"nope": 1}, "unknown")):
        with pytest.raises(manifest.ManifestError, match=match):
            manifest.parse_local(data, facilities)


# --------------------------------------------------------------------------------------------- sign-in round


class _FakeSsh:
    """`subprocess.run` for `ssh -O check` (which masters are open, by host) and `ssh -G` (the login name, a ProxyJump,
    and per host the ControlMaster settings of the maintainer's ssh config, `conf`: values or callables); anything else
    runs for real (git)."""

    def __init__(self, open_hosts: set[str], user: str = "zqremote", conf: dict | None = None) -> None:
        self.open, self.user, self.calls, self.conf = set(open_hosts), user, [], conf or {}
        self._real = subprocess.run

    def __call__(self, argv, *a, **kw):
        if argv[:1] == ["ssh"]:
            self.calls.append(list(argv))
            if "-O" in argv:
                return subprocess.CompletedProcess(argv, 0 if argv[-1] in self.open else 255, "", "")
            if argv[1:2] == ["-G"]:
                extra = "".join(f"{k} {v() if callable(v) else v}\n" for k, v in self.conf.get(argv[-1], {}).items())
                return subprocess.CompletedProcess(argv, 0, f"user {self.user}\nhostname {argv[-1]}.example\n"
                                                   f"proxyjump {self.user}@jumpbox.example.org\n{extra}", "")
            raise AssertionError(f"a real ssh would have run: {argv}")
        return self._real(argv, *a, **kw)


def _hpcb_cm() -> str:
    """The SSH control dir hpc-bridge uses in this process (with HPC_BRIDGE_SSH_CONTROL_DIR, once PR #322 is in the
    code under test; before it, the state dir's `cm`): what the sign-in round must check, whichever it is."""
    from hpc_bridge import config

    return config._control_settings()[0]


def test_the_sign_in_round_checks_the_shared_masters_and_waits_for_go(tmp_path, monkeypatch, capsys):
    cd = str(tmp_path / "cm")
    os.makedirs(cd, mode=0o700)
    fake = _FakeSsh({"open-host"})
    monkeypatch.setattr(subprocess, "run", fake)
    asked = []

    def ask(prompt):
        asked.append(prompt)
        fake.open.add("late-host")   # the maintainer signs in to one of the two in their own terminal
        return ""

    hosts = {"open-host": ["a (personal)"], "late-host": ["b (personal)"], "closed-host": ["c (personal)"]}
    closed = signin.sign_in_round(hosts, control_dir=cd, ask=ask)
    assert closed == {"closed-host"}
    assert len(asked) == 1
    checks = [c for c in fake.calls if "-O" in c]
    assert all(c[1:3] == ["-O", "check"] and f"ControlPath={cd}/%C" in c for c in checks)
    printed = capsys.readouterr().out
    assert "late-host" in printed and "closed-host" in printed and "open-host" not in printed.split("Sign in")[-1]
    line = next(ln for ln in printed.splitlines() if "closed-host" in ln and "ssh" in ln)
    assert f"ControlPath={cd}/%C" in line and "ControlPersist=24h" in line and line.rstrip().endswith("true")
    assert "BatchMode" not in line   # the maintainer's terminal prompts; the runner never sees the secret


def test_the_sign_in_round_can_go_without_them_and_asks_nothing_when_all_are_open(tmp_path, monkeypatch):
    cd = str(tmp_path / "cm")
    monkeypatch.setattr(subprocess, "run", _FakeSsh({"a"}))
    assert signin.sign_in_round({"a": ["x"], "b": ["y"]}, control_dir=cd, ask=lambda p: "skip") == {"b"}
    assert signin.sign_in_round({"a": ["x"]}, control_dir=cd, ask=lambda p: pytest.fail("asked")) == set()


@pytest.mark.client_view
def test_the_line_to_run_is_the_maintainers_own_ssh_where_it_lands_in_the_shared_dir(tmp_path, monkeypatch, capsys):
    """The maintainer's ssh config keeps their MFA facilities' masters in the shared dir (`ControlPath <dir>/%C`,
    ControlMaster auto, ControlPersist): for such a host the line is their own plain `ssh <alias> true`. For any other
    it is hpc-bridge's pre-auth line, which lands there whatever their config says."""
    cd = str(tmp_path / "cm")
    here = {"controlmaster": "auto", "controlpath": f"{cd}/%C"}
    conf = {"cfg-host": {**here, "controlpersist": "28800"},          # 8 h: lasts a sweep
            "forever": {**here, "controlpersist": "yes"},
            "short": {**here, "controlpersist": "3600"},              # 1 h: could expire mid-sweep (round 3, item 5)
            "no-persist": {**here, "controlpersist": "no"},
            "elsewhere": {"controlmaster": "auto", "controlpath": str(tmp_path / "other" / "%C"),
                          "controlpersist": "28800"}}
    monkeypatch.setattr(subprocess, "run", _FakeSsh(set(), conf=conf))
    hosts = ("cfg-host", "forever", "short", "no-persist", "elsewhere", "plain-host")

    def lines(**kw):
        signin.sign_in_round({h: [h] for h in hosts}, control_dir=cd, ask=lambda p: "skip", **kw)
        return {ln.split(":")[0].strip(): ln.split(": ", 1)[1] for ln in capsys.readouterr().out.splitlines()
                if ": ssh " in ln}

    got = lines()
    assert got["cfg-host"] == "ssh cfg-host true" and got["forever"] == "ssh forever true"
    for h in ("short", "no-persist", "elsewhere", "plain-host"):
        assert f"ControlPath={cd}/%C" in got[h] and "ControlPersist=24h" in got[h], h
    assert lines(min_persist_h=1)["short"] == "ssh short true"   # the minimum is the maintainer's to lower


@pytest.mark.client_view
def test_an_open_sign_in_that_may_not_last_the_sweep_is_warned_about_not_blocked(tmp_path, monkeypatch, capsys):
    """Review round 4, item 2: a master already open from the maintainer's own config, kept less than the minimum,
    may close mid-sweep: the round names the host and its persist time, and how to open one kept 24 h. It asks
    nothing and skips nothing."""
    cd = str(tmp_path / "cm")
    here = {"controlmaster": "auto", "controlpath": f"{cd}/%C"}
    conf = {"short-open": {**here, "controlpersist": "3600"}, "long-open": {**here, "controlpersist": "28800"}}
    monkeypatch.setattr(subprocess, "run", _FakeSsh({"short-open", "long-open"}, conf=conf))
    closed = signin.sign_in_round({"short-open": ["a (personal)"], "long-open": ["b (personal)"]}, control_dir=cd,
                                  ask=lambda p: pytest.fail("asked"))
    assert closed == set()
    printed = capsys.readouterr().out
    warn = [ln for ln in printed.splitlines() if "short-open" in ln or "a (personal)" in ln]
    assert warn and "1h" in printed and "short-open" in printed
    assert f"ControlPath={cd}/%C" in printed and "ControlPersist=24h" in printed
    assert "long-open" not in printed and "b (personal)" not in printed


@pytest.mark.client_view
def test_the_shared_dir_is_the_maintainers_unless_told_and_a_bad_one_is_refused(tmp_path, monkeypatch, capsys):
    """The default is ~/.hpc-bridge/cm, expanded (its own --ssh-control-dir or HPC_BRIDGE_SSH_CONTROL_DIR otherwise),
    set for hpc-bridge as HPC_BRIDGE_SSH_CONTROL_DIR; a relative path, a symlink or a file there is refused before
    anything is done. A test never touches the real one: HOME is a scratch dir here."""
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    for k in ("HPC_BRIDGE_STATE_DIR", "CLAUDE_PLUGIN_DATA", "HPC_BRIDGE_SSH_CONTROL_DIR", "HPC_BRIDGE_STEWARDS"):
        monkeypatch.setenv(k, "")   # the runner sets them: restored after the test
    monkeypatch.setattr(subprocess, "run", _FakeSsh(set()))
    root = str(tmp_path / "root")
    assert run.main(["--dry-run", "--root", root], ask=lambda p: "") == 0
    assert os.environ["HPC_BRIDGE_SSH_CONTROL_DIR"] == str(home / ".hpc-bridge" / "cm")
    capsys.readouterr()
    (tmp_path / "a-file").write_text("x")
    (tmp_path / "a-link").symlink_to(tmp_path)
    for bad in ("relative/cm", str(tmp_path / "a-file"), str(tmp_path / "a-link")):
        assert run.main(["--dry-run", "--root", root, "--ssh-control-dir", bad], ask=lambda p: "") == 2, bad
        assert "--ssh-control-dir" in capsys.readouterr().out


def test_the_runner_refuses_a_root_inside_the_maintainers_own_state(tmp_path, monkeypatch, capsys):
    """Its state is its own: never ~/.hpc-bridge, nor anything under it."""
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    for k in ("HPC_BRIDGE_STATE_DIR", "CLAUDE_PLUGIN_DATA", "HPC_BRIDGE_SSH_CONTROL_DIR", "HPC_BRIDGE_STEWARDS"):
        monkeypatch.setenv(k, "")
    for root in (home / ".hpc-bridge", home / ".hpc-bridge" / "live"):
        assert run.main(["--dry-run", "--root", str(root), "--ssh-control-dir", str(tmp_path / "cm")],
                        ask=lambda p: "") == 2
        assert "~/.hpc-bridge" in capsys.readouterr().out
    assert not any(home.rglob("*"))


# --------------------------------------------------------------------------------------------- never bills (static)


BILLED_NAMES = {"submit_job", "_submit_job", "run_batch", "_run_batch", "open_campaign", "_open_campaign",
                "open_swarm", "_open_swarm", "ensure_endpoint_up", "_ensure_endpoint_up", "_batch_ensure_up"}


BLOCK_NAMES = {"ensure_endpoint_up", "_ensure_endpoint_up"}   # the runs level's one block, in live/runs.py alone
JOB_NAMES = {"_submit_job"}   # the stewards sweep's one job (live/steward_checks.py), through live/runs.py alone


def _guarded(fn: ast.AST, *, job: bool = False) -> bool:
    """Whether a function's first statement (after its docstring) is `_require_approval(app)`: the budget check
    passed for this app, or nothing below it runs. `job`: the job's own check, `_require_approval(app, job=True)`."""
    body = [s for s in getattr(fn, "body", []) if not (isinstance(s, ast.Expr) and isinstance(s.value, ast.Constant))]
    first = body[0] if body else None
    if not (isinstance(first, ast.Expr) and isinstance(first.value, ast.Call)
            and isinstance(first.value.func, ast.Name) and first.value.func.id == "_require_approval"):
        return False
    kw = {k.arg: k.value for k in first.value.keywords}
    said_job = isinstance(kw.get("job"), ast.Constant) and kw["job"].value is True
    return said_job if job else True


def test_the_runner_never_names_anything_that_bills():
    """The second line (the first is the runtime guard in the end-to-end sweeps): no Jobs, batches, campaigns or swarms
    anywhere in live/'s source; no compute shape and no spend confirmation outside live/runs.py; and in
    live/runs.py, every spend confirmation and every compute-shape command sits in a function that first checks the
    budget passed for that app (`_require_approval`). The one exception: the stewards sweep's job, `_submit_job` in
    live/runs.py alone — read for its terms with confirm_spend=False, or confirmed behind the JOB's own check
    (`_require_approval(app, job=True)`)."""
    for path in sorted(LIVE.glob("*.py")):
        tree = ast.parse(path.read_text())
        billed_here = path.name == "runs.py"
        parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}

        def fn_of(node: ast.AST, parents: dict = parents) -> ast.AST | None:
            while node in parents:
                node = parents[node]
                if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                    return node
            return None

        for node in ast.walk(tree):
            where = f"{path.name}:{getattr(node, 'lineno', '?')}"
            names = BILLED_NAMES - (BLOCK_NAMES | JOB_NAMES if billed_here else set())
            if isinstance(node, ast.Name):
                assert node.id not in names, where
            if isinstance(node, ast.Attribute):
                assert node.attr not in names, where
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                assert node.value not in names, where
            if not isinstance(node, ast.Call):
                continue
            kw = {k.arg: k.value for k in node.keywords}
            spend = kw.get("confirm_spend")
            shape = kw.get("shape")
            confirms = spend is not None and not (isinstance(spend, ast.Constant) and spend.value is False)
            off_login = shape is not None and not (isinstance(shape, ast.Constant) and shape.value == "login")
            reads_terms = spend is not None and not confirms   # confirm_spend=False: the terms, nothing provisioned
            if confirms or (off_login and not reads_terms):
                assert billed_here, f"{where}: a billed call outside live/runs.py"
                assert _guarded(fn_of(node)), f"{where}: a billed call before the budget check (_require_approval)"
            func = node.func
            called = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)
            if called in JOB_NAMES:   # the job: its terms read (confirm_spend=False), or its yes behind its own check
                assert billed_here, f"{where}: a job outside live/runs.py"
                assert reads_terms or (confirms and _guarded(fn_of(node), job=True)), \
                    f"{where}: a job's yes before its own budget check (_require_approval(app, job=True))"


def test_the_runner_cancels_only_by_job_id():
    """No `scancel -u`, no `qdel` without an id: a cancel command is only ever `runs.cancel_command`'s, of a job id
    it checked. (The runner itself never runs one: a personal route's block is cancelled by hpc-bridge's stop, by its
    job id; a facility route's is named, with that command, for the maintainer.)"""
    from live import runs

    for path in sorted(LIVE.glob("*.py")):
        tree = ast.parse(path.read_text())
        docs = {id(n.body[0].value) for n in ast.walk(tree)
                if isinstance(n, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef)
                and n.body and isinstance(n.body[0], ast.Expr) and isinstance(n.body[0].value, ast.Constant)}
        owner = {id(c): fn.name for fn in ast.walk(tree) if isinstance(fn, ast.FunctionDef | ast.AsyncFunctionDef)
                 for c in ast.walk(fn)}   # the innermost function wins: walked outer first, inner later
        for node in ast.walk(tree):
            if (isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docs
                    and re.search(r"\b(scancel|qdel)\b", node.value)):
                assert (path.name, owner.get(id(node))) == ("runs.py", "cancel_command"), f"{path.name}:{node.lineno}"
                assert "-u" not in node.value and "$USER" not in node.value
    assert runs.cancel_command("slurm", "4242") == "scancel 4242"
    assert runs.cancel_command("pbs", "8150.polaris-pbs-01.hsn.cm.polaris.alcf.anl.gov") == \
        "qdel 8150.polaris-pbs-01.hsn.cm.polaris.alcf.anl.gov"
    for bad in (None, "", "-u zqlocal", "4242; rm -rf ~", "$(id)", "42 43"):
        assert runs.cancel_command("slurm", bad) is None, bad
    assert runs.cancel_command(None, "4242") is None


# --------------------------------------------------------------------------------------------- a sweep, end to end


MANIFEST_TEXT = """
facilities:
  - {id: anvil, name: Purdue Anvil, short: Anvil, org: Purdue, registry: anvil,
     routes: {facility: globus, personal: key}, levels: [connects],
     needs: {facility: A project to charge and your Globus login, personal: A project to charge and an SSH key}}
  - {id: crux, name: ALCF Crux, short: Crux, org: ALCF, registry: crux, routes: {facility: globus, personal: mfa},
     levels: [connects], needs: {facility: Your Globus login, personal: Your passcode once in your own terminal}}
  - {id: bee, name: Bee Cluster, registry: null, routes: {personal: key}, levels: [connects],
     needs: {personal: An SSH key}}
  - {id: mid, name: Mid Cluster, registry: null, routes: {personal: mfa}, levels: [connects],
     needs: {personal: Your password once in your own terminal}}
  - {id: gone, name: Gone Cluster, registry: null, routes: {personal: key}, levels: [connects], paused: down for a move,
     needs: {personal: An SSH key}}
"""
ANVIL_NEEDS = {"facility": "A project to charge and your Globus login", "personal": "A project to charge and an SSH key"}
LOCAL_TEXT = """
facilities:
  anvil: {accounts: {personal: cis999111}}
  crux: {ssh_host: cruxalias, accounts: {facility: SECRETPROJ}}
  bee: {ssh_host: beealias}
  mid: {ssh_host: midalias}
scrub: [x-otherlogin]
"""
SECRETS = ("zqlocal", "zqremote", "x-otherlogin", "cruxalias", "beealias", "midalias", "cis999111", "secretproj",
           "zzproj42", "10.1.2.3", "10.201.3.4", "jumpbox", "/home/", "connection closed")
MYBALANCE = """Allocation     Type    SU Limit    SU Usage   SU Usage  SU Balance
Account                           (account)     (user)
=============  ====  ==========  ========== ==========  ==========
cis999111       CPU     10001.0      1014.9      214.4      8986.1
zzproj42        GPU       100.0         1.0        0.5        99.0
"""
# overrides the runner must drop: each would redirect what it connects, or where it keeps state
JUNK_ENV = {"HPC_BRIDGE_SSH_USER": "someone-else", "HPC_BRIDGE_SSH_KEY": "/tmp/k", "HPC_BRIDGE_SCRATCH": "/x",
            "HPC_BRIDGE_REMOTE_VENV": "/y", "HPC_BRIDGE_CATALOG_FILE": "/z.yaml", "HPC_BRIDGE_ENDPOINT_ID": "e",
            "HPC_BRIDGE_ENDPOINT_NAME": "the-maintainers-own", "HPC_BRIDGE_SSH_CONTROL_PERSIST": "0"}


class _Hpcb:
    """hpc-bridge's functions, answered as a facility would: every call recorded, with the env it ran under."""

    def __init__(self) -> None:
        self.calls: list[tuple] = []
        self.provisioning_left = 1

    async def connect(self, app, facility, ssh_host=None, details=None, route=None):
        from hpc_bridge import config
        from hpc_bridge.models import ConnectFacilityResult, FacilityDetails

        entry = app.session_facilities.get(facility)
        self.calls.append(("connect", facility, ssh_host, details, entry, dict(os.environ)))
        if facility == "anvil":
            return ConnectFacilityResult(phase="needs_account", facility=facility, reused=True,
                                         notice="Facility endpoint: anvil-mep (v4.20.0). attached.")
        if facility == "anvil-personal":
            if self.provisioning_left:
                self.provisioning_left -= 1
                return ConnectFacilityResult(phase="provisioning", facility=facility,
                                             notice="first contact over SSH: zqremote@login04.anvil.rcac.purdue.edu")
            from hpc_bridge.runner import CanaryResult

            # the login worker's canary, as hpc-bridge's warm-up leaves it on the login shape
            app.shapes["login"] = types.SimpleNamespace(last_canary=CanaryResult(
                ok=True, worker_python="3.11.5", worker_gce="4.18.0", worker_host="login04.example"))
            return ConnectFacilityResult(phase="needs_account", facility=facility, notice="login node is up")
        if facility == "crux":
            return ConnectFacilityResult(phase="failed", facility=facility, notice=(
                "the facility's multi-user endpoint fd8b reports offline (account SECRETPROJ, zqlocal@example.org; "
                "Connection closed by 10.201.3.4.)"))
        if facility == "crux-personal":
            return ConnectFacilityResult(phase="needs_preauth", facility=facility, preauth_command=(
                "ssh -fN -o ControlPath=/Users/zqlocal/x/%C -- zqremote@cruxalias"), notice="needs a sign-in")
        if facility == "bee-live" and details is None:
            # the probe reads the registry first: its cache goes where hpc-bridge keeps plugin data
            cache = config.plugin_data_dir() / "catalog-cache"
            cache.mkdir(parents=True, exist_ok=True)
            (cache / "index.json").write_text("{}")
            return ConnectFacilityResult(phase="proposed_facility_details", facility=facility, proposed_details=(
                FacilityDetails(ssh_host=ssh_host, interface="ib0", scratch_root="/home/{user}/.hpc-bridge",
                                partition="debug", scheduler="slurm", env_setup="source x")))
        if facility == "bee-live":
            raise RuntimeError("ssh beealias as zqremote via jumpbox.example.org failed in /home/zqremote/hpcb "
                               "(account cis999111) from 10.1.2.3")
        raise AssertionError(f"connect({facility!r}) was not expected")

    async def run_shell(self, app, command, session_id="default", shape="default", **kw):
        from hpc_bridge.models import ShellOutcome

        self.calls.append(("run_shell", command, shape, kw))
        if "python" in command:   # the session wrapper took the endpoint venv off PATH: no endpoint to ask
            return ShellOutcome(phase="complete", exit_code=1, stdout="ModuleNotFoundError\n", block_state="warm")
        if "sinfo" in command:
            out = "debug up 2:00:00 0/1/0/1 a[1]\nwholenode up 4-00:00:00 1/2/0/3 a[2-4]\nwide up 1:00 0/1/0/1 b1\n"
        elif "mybalance" in command:
            out = MYBALANCE
        else:
            raise AssertionError(command)
        return ShellOutcome(phase="complete", exit_code=0, stdout=out, block_state="warm")

    async def teardown(self, app, *a, **kw):
        from hpc_bridge.models import EndpointStatus

        self.calls.append(("teardown", app.state.endpoint_id, a, kw))
        return EndpointStatus(status="down", block_state="cold", notice=(
            "endpoint fully torn down (the shared SSH connection to the login node was closed too (zqremote@x))"))


def _guard(violations: list[str], name: str, original, fake=None, check=None):
    """`original` (a server entry point) as the runner may reach it: its arguments bound by its own signature, so a
    shape or a spend confirmation passed by position counts too. `check` names a violation; with no `fake`, any call
    is one."""
    sig = inspect.signature(original)

    async def wrapper(*a, **kw):
        try:
            bound = sig.bind(*a, **kw)
            bound.apply_defaults()
            why = check(bound.arguments) if check else (None if fake else f"{name} was reached")
        except TypeError as exc:
            why = f"{name} called off its signature: {exc}"
        if why:
            violations.append(f"{name}: {why}")
        if fake is None:
            raise AssertionError(f"billed: {name}")
        return await fake(*a, **kw)

    return wrapper


def _no_spend(args: dict) -> str | None:
    return "a spend confirmation" if args.get("confirm_spend") else None


def _login_only(args: dict) -> str | None:
    if args.get("shape") != "login":
        return f"shape={args.get('shape')!r}"
    return _no_spend(args)


def test_the_runtime_guard_sees_a_shape_by_position_a_spend_confirmation_and_a_billed_call():
    """The guard the sweep runs behind is no formality: it binds the real signature."""
    from hpc_bridge import server

    violations: list[str] = []

    async def fake(*a, **kw):
        return None

    shell = _guard(violations, "_run_shell", server._run_shell, fake, _login_only)
    asyncio.run(shell(object(), "hostname", "default", "compute"))           # shape by position
    asyncio.run(shell(object(), "hostname", shape="login", confirm_spend=True))
    asyncio.run(shell(object(), "hostname"))                                  # the default shape is not login
    asyncio.run(shell(object(), "hostname", shape="login"))                   # the one allowed
    assert len(violations) == 3
    billed = _guard(violations, "_ensure_endpoint_up", server._ensure_endpoint_up)
    with pytest.raises(AssertionError):
        asyncio.run(billed(object()))
    assert len(violations) == 4


@pytest.fixture
def sweep_world(tmp_path, monkeypatch):
    """The runner's world: a manifest and local file of its own, the maintainer's login names, ssh answered by a fake,
    hpc-bridge's functions answered by `_Hpcb` behind runtime guards, every billed entry point a recorded violation,
    a HOME of its own (nothing may be written there), and no real waiting."""
    from hpc_bridge import server, swarm, work_queue

    (tmp_path / "facilities.yaml").write_text(MANIFEST_TEXT)
    (tmp_path / "facilities.local.yaml").write_text(LOCAL_TEXT)
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr("getpass.getuser", lambda: "zqlocal")
    monkeypatch.setenv("USER", "zqlocal")
    monkeypatch.setenv("LOGNAME", "zqlocal")
    for k in ("HPC_BRIDGE_STATE_DIR", "CLAUDE_PLUGIN_DATA", "HPC_BRIDGE_SSH_CONTROL_DIR"):   # the runner sets them:
        monkeypatch.setenv(k, str(tmp_path / "unused"))                                    # restored after the test
    for k in run.OVERRIDES:   # the runner pops them (HPC_BRIDGE_STEWARDS among them): restored after the test
        monkeypatch.delenv(k, raising=False)
    for k, v in JUNK_ENV.items():
        monkeypatch.setenv(k, v)
    fake_ssh = _FakeSsh({"cruxalias"})
    monkeypatch.setattr(subprocess, "run", fake_ssh)
    hpcb = _Hpcb()
    violations: list[str] = []
    real = {name: getattr(server, name) for name in ("_connect_facility", "_run_shell", "_teardown_endpoint",
                                                     "_ensure_endpoint_up", "_stop_endpoint")}
    monkeypatch.setattr("hpc_bridge.core._connect_facility",
                        _guard(violations, "_connect_facility", server._connect_facility, hpcb.connect))
    monkeypatch.setattr("hpc_bridge.commands._run_shell", _guard(violations, "_run_shell", server._run_shell, hpcb.run_shell,
                                                     _login_only))
    monkeypatch.setattr("hpc_bridge.stopping._teardown_endpoint",
                        _guard(violations, "_teardown_endpoint", server._teardown_endpoint, hpcb.teardown,
                               lambda args: "an answer given unasked" if any(
                                   args.get(k) for k in ("jobs", "campaigns", "swarms")) else None))
    for name in ("_ensure_endpoint_up", "_run_batch", "_submit_job", "_open_campaign", "_batch_ensure_up",
                 "_stop_endpoint"):
        fn = getattr(server, name)   # patched in the module that defines it, where its callers look it up
        monkeypatch.setattr(f"{fn.__module__}.{name}", _guard(violations, name, fn))
    monkeypatch.setattr(swarm, "open_swarm", _guard(violations, "open_swarm", swarm.open_swarm))
    monkeypatch.setattr(work_queue, "open_campaign", _guard(violations, "open_campaign", work_queue.open_campaign))
    monkeypatch.setattr(run, "globus_state", lambda **kw: {"login": ("works", None)})   # never the real token store
    monkeypatch.setattr(run, "keep_awake", lambda: False)   # no real caffeinate from a test
    # each facility's worker runs here, where the fakes are (a worker process would reach the real hpc-bridge);
    # tests/live_fake_worker.py starts real worker processes with fakes of their own
    monkeypatch.setattr(workers, "START", workers.InThisProcess)
    for knob in ("POLL_S", "COLD_POLL_S", "TEARDOWN_POLL_S"):
        monkeypatch.setattr(connects, knob, 0)
    events: list[str] = []
    # the shared sign-ins: a scratch dir standing in for the maintainer's ~/.hpc-bridge/cm (never the real one)
    args = ["--manifest", str(tmp_path / "facilities.yaml"), "--local", str(tmp_path / "facilities.local.yaml"),
            "--root", str(tmp_path / "root"), "--ssh-control-dir", str(tmp_path / "cm"),
            "--results", str(tmp_path / "results")]
    return {"tmp": tmp_path, "hpcb": hpcb, "ssh": fake_ssh, "args": args, "violations": violations, "home": home,
            "events": events, "clock": lambda: events.append("clock") or NOW,
            "ask": lambda p: events.append("ask") or "", "real": real}


def _files(d: Path) -> dict[str, str]:
    return {str(p.relative_to(d)): p.read_text() for p in sorted(d.rglob("*")) if p.is_file()}


# `ssh -G` is the fake's (`_FakeSsh`): the unit tier's stub of the client's ssh config is lifted for these
SWEEP = pytest.mark.client_view


@SWEEP
def test_one_sweep_end_to_end(sweep_world, capsys):
    w = sweep_world
    rc = run.main(w["args"], ask=w["ask"], clock=w["clock"])
    assert rc == 1   # a failure among the results
    printed = capsys.readouterr().out
    hpcb = w["hpcb"]
    root = w["tmp"] / "root"
    assert w["violations"] == []   # nothing that bills was reached, by any means

    # the sign-in round: only `mid` (mfa) was closed; its line opens the runner's own master; asked once; then ONE
    # clock reading, after the round, for every result's date and the sweep's id
    assert w["events"] == ["ask", "clock"]
    line = next(ln for ln in printed.splitlines() if "midalias" in ln and "ControlPath" in ln)
    assert f"ControlPath={_hpcb_cm()}/%C" in line   # where hpc-bridge will look for it
    assert not any(c[0] == "connect" and c[1] == "mid-live" for c in hpcb.calls)   # still closed: never connected
    assert not any(c[0] == "connect" and c[1].startswith("gone") for c in hpcb.calls)   # paused

    # the runner's own state, always: hpc-bridge's state dir (each facility's worker its own) and plugin data under its
    # root, nothing under HOME, the overrides dropped; its own endpoint names and titles, never the maintainer's
    connects_ = [c for c in hpcb.calls if c[0] == "connect"]
    assert {(c[1].split("-")[0], c[5]["HPC_BRIDGE_STATE_DIR"]) for c in connects_} == {
        (fid, str(root / "state" / fid)) for fid in ("anvil", "crux", "bee")}
    assert os.environ["HPC_BRIDGE_STATE_DIR"] == str(root / "state")   # the parent's, set back after each worker
    assert {c[5]["CLAUDE_PLUGIN_DATA"] for c in connects_} == {str(root / "plugin-data")}
    assert {c[5]["HPC_BRIDGE_SSH_CONTROL_DIR"] for c in connects_} == {str(w["tmp"] / "cm")}   # the shared sign-ins
    assert (root / "plugin-data" / "catalog-cache" / "index.json").is_file()
    assert not any(w["home"].rglob("*")), sorted(w["home"].rglob("*"))
    for c in connects_:
        assert not (set(JUNK_ENV) - {"HPC_BRIDGE_ENDPOINT_NAME"}) & set(c[5]), c[1]
    personal = next(c for c in connects_ if c[1] == "anvil-personal")
    assert personal[4].compute.endpoint_name == "hpc-bridge-live-anvil-personal"
    assert personal[4].display_name == "hpc-bridge-live-anvil-personal"
    assert next(c for c in connects_ if c[1] == "crux-personal")[4].ssh_host == "cruxalias"
    bee = [c for c in connects_ if c[1] == "bee-live"]
    assert {c[5].get("HPC_BRIDGE_ENDPOINT_NAME") for c in bee} == {"hpc-bridge-live-bee"}
    assert bee[0][2] == "beealias" and bee[1][3].env_setup is None   # the proposal confirmed, env_setup the server's
    assert bee[1][3].display_name == "hpc-bridge-live-bee"
    assert next(c for c in connects_ if c[1] == "anvil")[5].get("HPC_BRIDGE_ENDPOINT_NAME") is None
    # every command on the login shape; a teardown (or detach) after every connect, asked nothing
    shells = [c for c in hpcb.calls if c[0] == "run_shell"]
    assert len(shells) == 2 and all(c[2] == "login" for c in shells)   # the scheduler's listing, the allocations'
    assert not any("python" in c[1] for c in shells)                    # the versions are the canary's
    assert sum(c[0] == "teardown" for c in hpcb.calls) == 5   # anvil ×2, crux ×2, bee

    out = w["tmp"] / "results"
    docs = {p.stem: json.loads(p.read_text()) for p in (out / "facilities").glob("*.json")}
    assert set(docs) == {"anvil", "crux", "bee", "mid", "gone"}
    a_fac = docs["anvil"]["routes"]["facility"]["connects"]
    a_per = docs["anvil"]["routes"]["personal"]["connects"]
    assert (a_fac["result"], a_fac["reason"]) == ("pass", "attached; detached")
    assert (a_per["result"], a_per["reason"]) == ("pass", "login node up; login commands answered; torn down")
    assert a_per["evidence"]["allocations"] == 2 and a_per["evidence"]["queues"] == 3
    assert a_per["evidence"]["python"] == "3.11.5" and a_per["evidence"]["endpoint"] == "4.18.0"
    assert a_per["spend"] == 0 and a_per["date"] == "2026-12-11" and a_per["sweep"] == "2026-12-11T09:30:00Z"
    c_fac = docs["crux"]["routes"]["facility"]["connects"]
    assert (c_fac["result"], c_fac["reason"]) == ("failed", "connect: endpoint offline")
    assert docs["crux"]["routes"]["personal"]["connects"]["skipped"]["reason"] == "connect: needs sign-in"
    b = docs["bee"]["routes"]["personal"]["connects"]
    assert (b["result"], b["reason"]) == ("failed", "error: RuntimeError")
    assert b["evidence"]["step"] == "connect" and b["evidence"]["error"] == "RuntimeError"
    assert docs["mid"]["routes"]["personal"]["connects"]["skipped"]["reason"] == \
        "sign-in: not open after the sign-in round"
    assert docs["gone"]["routes"]["personal"]["connects"]["skipped"]["reason"] == "plan: paused"

    # the manifest's facts travel in the documents, so STATUS.md and the tile need nothing else
    assert (docs["anvil"]["short"], docs["anvil"]["org"], docs["anvil"]["needs"]) == ("Anvil", "Purdue", ANVIL_NEEDS)
    assert (docs["bee"]["short"], docs["bee"]["org"]) == ("Bee Cluster", None)

    # the tile: only the facility with a passing route (crux failed one and skipped the other; bee failed; mid not
    # signed in; gone paused), both its marks fresh, one chevron lit; no badge JSON any more
    assert not (out / "badges").exists()
    pills = _pills((out / "tile.svg").read_text())
    assert [p["name"] for p in pills] == ["Anvil"] and pills[0]["lit"] == 1
    assert [(r, s) for r, s, _e in pills[0]["marks"]] == [("facility", "fresh"), ("personal", "fresh")]
    page = (out / "STATUS.md").read_text()
    assert [ln for ln in page.splitlines() if ln.startswith("## ")] == [
        "## ALCF Crux", "## Bee Cluster", "## Gone Cluster", "## Mid Cluster", "## Purdue Anvil"]
    assert "| Purdue's own endpoint (no SSH) | 2026-12-11 | ✓ connects |" in page
    assert ("| ALCF's own endpoint (no SSH) | 2026-12-11 | ✕ connects failed | the check failed (connect: endpoint "
            "offline) |") in page
    assert "connect to Anvil" in page and f"- Purdue's own endpoint (no SSH): {ANVIL_NEEDS['facility']}." in page

    # every public file passes the allow-list, and nothing of the maintainer's (nor any raw text) is in it
    needs = {fid: dict(f.needs) for fid, f in ((f.id, f) for f in manifest.load_manifest(
        w["tmp"] / "facilities.yaml", registry=_registry()))}
    assert _public().check_tree(out, today=TODAY, needs=needs) == []
    for name, text in _files(out).items():
        for secret in SECRETS:
            assert secret.lower() not in text.lower(), (name, secret)
    # the raw transcript stays local, in the runner's own dir: 0600, and scrubbed of what the runner learned
    logs = sorted((root / "logs").rglob("*.json"))
    assert logs and all(p.stat().st_mode & 0o777 == 0o600 for p in logs)
    log_text = "\n".join(p.read_text() for p in logs).lower()
    for secret in ("zqremote", "beealias", "cis999111", "zzproj42", "jumpbox", "10.1.2.3"):
        assert secret not in log_text, secret
    assert "runtimeerror" in log_text   # ...yet it still says what happened
    # the public results of the sweep are also kept in the runner's root, whatever git does
    saved = json.loads((root / "results" / "2026-12-11T09-30-00Z.json").read_text())
    assert {(r["facility"], r["route"]) for r in saved["records"]} >= {("anvil", "facility"), ("bee", "personal")}


@SWEEP
def test_a_second_sweep_that_is_skipped_leaves_the_tile_as_it_was(sweep_world, monkeypatch):
    w = sweep_world
    run.main(w["args"] + ["--only", "anvil"], ask=lambda p: "", clock=lambda: NOW)
    out = w["tmp"] / "results"
    before = (out / "tile.svg").read_text()
    # the next day the key login is refused: a sign-in problem, so `skipped`
    from hpc_bridge.models import ConnectFacilityResult

    async def refused(app, facility, ssh_host=None, details=None, route=None):
        if facility == "anvil":
            return ConnectFacilityResult(phase="needs_account", facility=facility)
        return ConnectFacilityResult(phase="failed", facility=facility, notice="NO SSH ACCESS to anvil as zqremote")

    monkeypatch.setattr("hpc_bridge.core._connect_facility", refused)
    run.main(w["args"] + ["--only", "anvil"], ask=lambda p: "", clock=lambda: NOW + dt.timedelta(days=1))
    assert (out / "tile.svg").read_text() == before
    assert "| your own endpoint over SSH | 2026-12-11 | ✓ connects |" in (out / "STATUS.md").read_text()
    doc = json.loads((out / "facilities" / "anvil.json").read_text())
    assert doc["routes"]["personal"]["connects"]["skipped"] == {"date": "2026-12-12", "sweep": "2026-12-12T09:30:00Z",
                                                                 "reason": "ssh: refused (sign-in)"}
    assert doc["routes"]["facility"]["connects"]["date"] == "2026-12-12"


@SWEEP
def test_a_dry_run_prints_the_plan_and_the_sign_in_list_and_touches_nothing_remote(sweep_world, capsys):
    w = sweep_world
    rc = run.main(w["args"] + ["--dry-run"], ask=lambda p: pytest.fail("a dry run asked"),
                  clock=lambda: pytest.fail("a dry run read the clock"))
    assert rc == 0
    printed = capsys.readouterr().out
    assert "anvil" in printed and "bee" in printed and "paused: down for a move" in printed
    assert "midalias" in printed and "not open" in printed
    assert not w["hpcb"].calls
    assert not (w["tmp"] / "results").exists()
    assert all(c[1:3] in (["-O", "check"], ["-G", "--"]) for c in w["ssh"].calls)   # local ssh only


@SWEEP
def test_only_and_levels_beyond_runs_are_checked(sweep_world, capsys):
    w = sweep_world
    assert run.main(w["args"] + ["--only", "nosuch"], ask=lambda p: "", clock=lambda: NOW) == 2
    assert run.main(w["args"] + ["--level", "full"], ask=lambda p: "", clock=lambda: NOW) == 2
    assert "`full`: not built yet" in capsys.readouterr().out
    assert not w["hpcb"].calls


@SWEEP
def test_no_globus_login_stops_before_anything(sweep_world, monkeypatch, capsys):
    w = sweep_world
    monkeypatch.setattr(run, "globus_state", lambda **kw: {"login": ("missing", None)})
    assert run.main(w["args"], ask=lambda p: "", clock=lambda: NOW) == 2
    out = capsys.readouterr().out
    assert "Globus" in out and "--globus-login" in out
    assert not w["hpcb"].calls and not (w["tmp"] / "results").exists()


@SWEEP
def test_a_kept_document_this_checkout_does_not_know_passes_through_unless_changed(sweep_world, capsys):
    """Review round 4, item 3: a document a newer checkout published (here, an evidence key `swarms` that a later
    stage may add) is already public. One this run does not change passes through as origin has it, and STATUS.md and
    the tile render only what this checkout knows; one this run would change must validate after the change, or the
    run refuses (this checkout is older); retiring one is allowed (a removal cannot leak)."""
    w = sweep_world
    out = w["tmp"] / "results"
    login = "login node up; login commands answered; torn down"
    aurora = status.merge(status.facility_doc("aurora", "ALCF Aurora", ["personal"], ["connects", "runs"], 8),
                          "personal", "runs", _res("pass", "2026-12-10", reason=login, evidence={"swarms": 1}))
    status.rebuild(out, TODAY, docs=[aurora])
    before = (out / "facilities" / "aurora.json").read_bytes()
    assert run.main(w["args"] + ["--only", "anvil"], ask=lambda p: "", clock=lambda: NOW) == 0
    assert (out / "facilities" / "aurora.json").read_bytes() == before        # as origin had it
    assert "swarms" not in (out / "STATUS.md").read_text() and "swarms" not in (out / "tile.svg").read_text()
    assert "| your own endpoint over SSH | 2026-12-10 | ✓ runs |" in (out / "STATUS.md").read_text()
    assert {p["name"]: p["lit"] for p in _pills((out / "tile.svg").read_text())}["ALCF Aurora"] == 2
    assert _public().check_tree(out, origin=[aurora], today=TODAY) == []
    assert _public().check_tree(out, today=TODAY)   # strict without the origin it came from
    # a newer document this run WOULD change: bee's personal route has a later stage's key on its `runs` result
    docs = status.load_docs(out)
    bee = next(d for d in docs if d["id"] == "bee")
    bee["routes"]["personal"]["runs"] = _res("pass", "2026-12-10", reason=login, evidence={"swarms": 1})
    status.rebuild(out, TODAY, docs=docs)
    kept = (out / "facilities" / "bee.json").read_bytes()
    capsys.readouterr()
    assert run.main(w["args"] + ["--only", "bee"], ask=lambda p: "", clock=lambda: NOW + dt.timedelta(days=1)) == 3
    assert "this checkout is older than the results on facility-status: update it" in capsys.readouterr().out
    assert (out / "facilities" / "bee.json").read_bytes() == kept
    # ...and retiring the newer one is allowed
    assert run.main(w["args"][:-2] + ["--results", str(out), "--retire", "aurora"], ask=lambda p: "",
                    clock=lambda: NOW) == 0
    assert not (out / "facilities" / "aurora.json").exists() and "ALCF Aurora" not in (out / "tile.svg").read_text()
    assert "## ALCF Aurora" not in (out / "STATUS.md").read_text()


@SWEEP
def test_an_apply_brings_results_from_before_the_tile_up_to_date(sweep_world, capsys):
    """What the branch holds before this change: schema-1 documents (no short name, org or needs) beside badge JSON
    and the old matrix. An --apply (or any sweep) refreshes every manifest facility's document with the manifest's
    facts, keeps its results, deletes the badges, and draws the tile and the new page; the allow-list passes it."""
    w = sweep_world
    out = w["tmp"] / "results"
    old = {"schema": 1, "id": "anvil", "name": "Purdue Anvil", "order": 0, "levels": ["connects"],
           "routes": {"facility": {"connects": _res("pass", "2026-12-10", "2026-12-10T09:00:00Z")}, "personal": {}}}
    status.write_text(out / "facilities" / "anvil.json", status.dumps(old))
    for b in ("anvil-facility", "anvil-personal"):
        status.write_text(out / "badges" / f"{b}.json", "{}\n")
    status.write_text(out / "STATUS.md", "# Facility status\n\n| Facility | Route | connects | runs | full |\n")
    kept = w["tmp"] / "kept.json"
    kept.write_text(json.dumps({"sweep": "2026-12-11T09:30:00Z", "records": []}))
    assert run.main(w["args"] + ["--apply", str(kept)], ask=lambda p: pytest.fail("asked"), clock=lambda: NOW) == 0
    anvil = json.loads((out / "facilities" / "anvil.json").read_text())
    assert (anvil["schema"], anvil["short"], anvil["org"], anvil["needs"]) == (2, "Anvil", "Purdue", ANVIL_NEEDS)
    assert anvil["routes"]["facility"]["connects"]["date"] == "2026-12-10"   # its result kept
    assert not (out / "badges").exists()
    assert [p["name"] for p in _pills((out / "tile.svg").read_text())] == ["Anvil"]
    assert (out / "STATUS.md").read_text().startswith('<p align="center"><img src="tile.svg"')
    assert _public().check_tree(out, today=TODAY, needs=run.manifest_needs(manifest.load_manifest(
        w["tmp"] / "facilities.yaml", registry=_registry()))) == []


@SWEEP
def test_a_result_the_allow_list_refuses_is_never_published_and_kept_locally(sweep_world, monkeypatch, capsys):
    """Whatever builds a result, the public check is the gate: a reason outside the vocabulary stops the commit
    (exit 3); the sweep's results stay in the runner's root."""
    w = sweep_world
    real = connects.run_connects

    async def leaky(api, t, **kw):
        o = await real(api, t, **kw)
        o.reason = "connect: answered failed by zqremote"
        return o

    monkeypatch.setattr(connects, "run_connects", leaky)
    rc = run.main(w["args"] + ["--only", "anvil"], ask=lambda p: "", clock=lambda: NOW)
    assert rc == 3
    assert "allow-list" in capsys.readouterr().out
    assert not (w["tmp"] / "results" / "facilities").exists()
    assert (w["tmp"] / "root" / "results" / "2026-12-11T09-30-00Z.json").is_file()


# --------------------------------------------------------------------------------------------- interrupted


def test_the_sweep_keeps_a_mac_awake_for_as_long_as_it_runs():
    """The second live sweep (2026-12-11) ran on battery: the Mac idle-slept, every SSH sign-in dropped, five routes came
    back "needs sign-in" and one teardown could not reach its login node. On macOS the runner holds `caffeinate -i -w
    <its pid>` (it ends with the runner) in a session of its own, so the terminal's Ctrl-C cannot end it while the
    releases and teardowns that Ctrl-C asked for still run; elsewhere, or if it cannot start, nothing changes."""
    spawned = []
    assert run.keep_awake("darwin", lambda argv, **kw: spawned.append((argv, kw))) is True
    assert [argv for argv, _kw in spawned] == [["caffeinate", "-i", "-w", str(os.getpid())]]
    assert spawned[0][1]["start_new_session"] is True
    assert run.keep_awake("linux", lambda argv, **kw: spawned.append((argv, kw))) is False and len(spawned) == 1

    def missing(argv, **kw):
        raise FileNotFoundError("caffeinate")

    assert run.keep_awake("darwin", missing) is False


def test_a_call_that_never_answers_fails_the_route_in_its_budget_and_still_tears_down(monkeypatch):
    """The first live sweep (2026-12-11): Midway3's probe hung over SSH for 16 minutes and the sweep with it — the
    15-minute wait was checked only BETWEEN calls, so a call that never returned was never timed. Every call into
    hpc-bridge now runs under the route's budget (`asyncio.wait_for`): a hung probe or bring-up is `not up within 15
    min`, a hung login check its own kind, and the teardown runs either way."""
    from live import public

    monkeypatch.setattr(connects, "CONNECT_WAIT_S", 0.2)
    monkeypatch.setattr(connects, "LOGIN_CALL_S", 0.2)
    calls = []

    def api(hang):
        class Api(connects.HpcBridge):
            def new_app(self):
                return types.SimpleNamespace(session_facilities={}, shapes={})

            def forget_config(self, host):
                pass

            async def connect(self, app, facility, **kw):
                calls.append("connect")
                if hang == "connect":
                    await asyncio.Event().wait()          # an SSH that never answers
                return types.SimpleNamespace(phase="needs_account", notice="up")

            async def run_shell(self, app, command):
                calls.append("run_shell")
                await asyncio.Event().wait()           # a login-node check that never answers

            async def teardown(self, app):
                calls.append("teardown")
                return types.SimpleNamespace(status="down", notice="")

            def canary(self, app):
                return None

        return Api()

    for kind in ("personal", "brought"):
        calls.clear()
        t = connects.Target("midway3", "personal", kind, connect_as="midway3", entry=object(), host="h",
                            endpoint_name="hpc-bridge-live-midway3-personal", scheduler="slurm")
        o = asyncio.run(asyncio.wait_for(connects.run_connects(api("connect"), t, out=lambda s: None), 5))
        assert (o.result, o.reason, o.step) == ("failed", public.NOT_UP, "connect"), (kind, o)
        assert calls[-1] == "teardown" and not o.interrupted
    calls.clear()
    t = connects.Target("midway3", "personal", "personal", connect_as="midway3", entry=object(), host="h",
                        endpoint_name="hpc-bridge-live-midway3-personal", scheduler="slurm")
    o = asyncio.run(asyncio.wait_for(connects.run_connects(api("login"), t, out=lambda s: None), 5))
    assert (o.result, o.reason, o.step) == ("failed", public.LOGIN_NO_ANSWER, "login"), o
    assert calls[-1] == "teardown" and public.reason_ok(o.reason)


def test_a_cancelled_check_still_tears_down_and_says_what_may_be_left(capsys):
    """The first Ctrl-C cancels the sweep's task: the route's teardown still runs, the result is `interrupted`
    (never a pass), and a teardown that does not finish names the endpoint and how to tear it down by hand."""
    calls = []

    class Api(connects.HpcBridge):
        def new_app(self):
            return types.SimpleNamespace(session_facilities={}, shapes={})

        async def connect(self, app, facility, **kw):
            calls.append("connect")
            await asyncio.sleep(10)

        async def teardown(self, app):
            calls.append("teardown")
            return types.SimpleNamespace(status="tearing_down", notice="manager still stopping on login04")

    async def go():
        t = connects.Target("anvil", "personal", "personal", connect_as="anvil-personal", entry=object(), host="h",
                            endpoint_name="hpc-bridge-live-anvil-personal")
        task = asyncio.create_task(connects.run_connects(Api(), t, sleep=lambda s: asyncio.sleep(0)))
        await asyncio.sleep(0.05)
        task.cancel()
        return await task

    o = asyncio.run(go())
    assert calls[0] == "connect" and calls.count("teardown") == connects.TEARDOWN_TRIES
    assert o.interrupted and o.result == "skipped"
    assert o.reason == "interrupted; then teardown: not confirmed (tearing_down)"
    assert any("hpc-bridge-live-anvil-personal" in w and "globus-compute-endpoint stop" in w for w in o.warnings)


def test_a_second_cancel_during_the_teardown_never_abandons_it():
    """Round 2, item 6: a cancel at the shielded teardown waits for it to finish, and its answer is the route's."""
    state = {"teardowns": 0}

    class Api(connects.HpcBridge):
        def new_app(self):
            return types.SimpleNamespace(session_facilities={}, shapes={})

        async def connect(self, app, facility, **kw):
            await asyncio.sleep(10)

        async def teardown(self, app):
            state["teardowns"] += 1
            await asyncio.sleep(0.2)   # the login-node ops
            state["finished"] = True
            return types.SimpleNamespace(status="down", notice="")

    async def go():
        t = connects.Target("anvil", "personal", "personal", connect_as="anvil-personal", entry=object(), host="h",
                            endpoint_name="hpc-bridge-live-anvil-personal")
        task = asyncio.create_task(connects.run_connects(Api(), t, sleep=lambda s: asyncio.sleep(0)))
        await asyncio.sleep(0.05)
        task.cancel()          # the first: during the connect
        await asyncio.sleep(0.05)
        task.cancel()          # the second: during the teardown
        return await task

    o = asyncio.run(go())
    assert state == {"teardowns": 1, "finished": True}
    assert (o.result, o.reason, o.evidence["teardown"]) == ("skipped", "interrupted", "down") and not o.warnings


def test_the_hold_turns_off_the_terminals_interrupt_key_and_restores_it(monkeypatch, capsys):
    """Round 2, item 5: Ctrl-C at the terminal signals the whole foreground process group, the teardown's ssh
    included, so during a hold the terminal's ISIG is off (restored after, an error included); with no terminal the
    hold says so and keeps the Python-level one."""
    import pty
    import termios

    leader, follower = pty.openpty()
    try:
        monkeypatch.setattr(connects, "_terminal_fd", lambda: follower)
        monkeypatch.setattr(connects, "_is_foreground", lambda fd: True)
        assert termios.tcgetattr(follower)[3] & termios.ISIG
        with connects.hold_interrupts("a teardown", out=lambda s: None):
            assert not termios.tcgetattr(follower)[3] & (termios.ISIG | termios.ICANON)
        assert termios.tcgetattr(follower)[3] & termios.ISIG and termios.tcgetattr(follower)[3] & termios.ICANON
        with pytest.raises(RuntimeError), connects.hold_interrupts("a teardown", out=lambda s: None):
            assert not termios.tcgetattr(follower)[3] & termios.ISIG
            raise RuntimeError("the teardown raised")
        assert termios.tcgetattr(follower)[3] & termios.ISIG
    finally:
        os.close(leader)
        os.close(follower)
    said = []
    monkeypatch.setattr(connects, "_terminal_fd", lambda: None)
    monkeypatch.setattr(connects, "_SAID_NO_TERMINAL", False)
    with connects.hold_interrupts("a teardown", out=said.append):
        pass
    assert said and "not a terminal" in said[0]


def _held_pty(monkeypatch):
    import pty

    leader, follower = pty.openpty()
    monkeypatch.setattr(connects, "_terminal_fd", lambda: follower)
    monkeypatch.setattr(connects, "_is_foreground", lambda fd: True)
    return leader, follower


def _wait_for(cond, timeout=3.0):
    import time

    end = time.monotonic() + timeout
    while not cond() and time.monotonic() < end:
        time.sleep(0.01)
    return cond()


def test_a_ctrl_c_typed_during_the_hold_is_a_press_said_once_and_no_c_reaches_the_shell(monkeypatch):
    """Review round 3, item 3: with ISIG off no SIGINT comes, so the hold reads the terminal itself (ICANON off too):
    a 0x03 byte is a press — said once, counted, the route then marked interrupted — and what was typed meanwhile is
    flushed when the terminal is restored, so no stray ^C reaches the shell."""
    import select
    import termios

    leader, follower = _held_pty(monkeypatch)
    flushed = []
    real_flush = termios.tcflush
    monkeypatch.setattr(termios, "tcflush", lambda fd, q: flushed.append((fd, q)) or real_flush(fd, q))
    said: list[str] = []
    try:
        with connects.hold_interrupts("the teardown of anvil (personal)", out=said.append) as pressed:
            os.write(leader, b"\x03")
            assert _wait_for(lambda: pressed)
            os.write(leader, b"\x03\x03")
            assert _wait_for(lambda: len(pressed) >= 2)
        assert len([s for s in said if "Ctrl-C" in s]) == 1
        assert (follower, termios.TCIFLUSH) in flushed
        assert not select.select([follower], [], [], 0.05)[0]   # nothing left for the shell to read
    finally:
        os.close(leader)
        os.close(follower)


def test_a_ctrl_backslash_during_the_hold_still_quits_hard(monkeypatch):
    import signal
    import termios

    leader, follower = _held_pty(monkeypatch)
    killed = []
    monkeypatch.setattr(os, "kill", lambda pid, sig: killed.append((pid, sig, termios.tcgetattr(follower)[3])))
    try:
        with connects.hold_interrupts("the teardown of anvil (personal)", out=lambda s: None):
            os.write(leader, b"\x1c")
            assert _wait_for(lambda: killed)
        pid, sig, lflag = killed[0]
        assert (pid, sig) == (os.getpid(), signal.SIGQUIT)
        assert lflag & termios.ISIG   # the terminal was given back before the quit
    finally:
        os.close(leader)
        os.close(follower)


def test_a_terminal_that_hangs_up_during_the_hold_stops_the_watcher(monkeypatch):
    """Review round 4, item 4: on a hangup the terminal reads empty for ever; the watcher returns instead of spinning,
    and the hold still ends cleanly."""
    import select
    import time

    leader, follower = _held_pty(monkeypatch)
    calls = {"n": 0}
    real_select = select.select

    def counting(*a, **kw):
        calls["n"] += 1
        return real_select(*a, **kw)

    monkeypatch.setattr(connects.select, "select", counting)
    try:
        with connects.hold_interrupts("a teardown", out=lambda s: None):
            os.close(leader)
            leader = -1
            time.sleep(0.3)
        assert calls["n"] < 50, calls["n"]   # a spin is hundreds of thousands
    finally:
        if leader >= 0:
            os.close(leader)
        os.close(follower)


def test_a_backgrounded_run_never_touches_the_terminal(monkeypatch):
    """Review round 3, item 4: tcsetattr from a background process group stops it (SIGTTOU): the terminal is touched
    only from the foreground, and otherwise the hold says so once and keeps its Python-level part."""
    import pty
    import termios

    leader, follower = pty.openpty()
    try:
        monkeypatch.setattr(connects, "_terminal_fd", lambda: follower)
        monkeypatch.setattr(connects, "_SAID_BACKGROUND", False)
        monkeypatch.setattr(os, "tcgetpgrp", lambda fd: os.getpgrp() + 1)
        monkeypatch.setattr(termios, "tcsetattr", lambda *a: pytest.fail("touched the terminal from the background"))
        said: list[str] = []
        for _ in range(2):
            with connects.hold_interrupts("a teardown", out=said.append):
                pass
        assert len(said) == 1 and "background" in said[0]
    finally:
        os.close(leader)
        os.close(follower)


def test_a_keyboard_interrupt_in_a_check_is_an_interruption_too():
    class Api(connects.HpcBridge):
        def new_app(self):
            return types.SimpleNamespace(session_facilities={}, shapes={})

        async def connect(self, app, facility, **kw):
            raise KeyboardInterrupt

        async def teardown(self, app):
            return types.SimpleNamespace(status="down", notice="")

    t = connects.Target("anvil", "personal", "personal", connect_as="anvil-personal", entry=object(), host="h",
                        endpoint_name="hpc-bridge-live-anvil-personal")
    o = _no_escape(lambda: asyncio.run(connects.run_connects(Api(), t)))
    assert (o.result, o.reason, o.interrupted) == ("skipped", "interrupted", True)


def _no_escape(fn):
    """`fn()`, a KeyboardInterrupt that escapes it a test failure (left alone, it would end the whole session)."""
    try:
        return fn()
    except KeyboardInterrupt:
        pytest.fail("a KeyboardInterrupt escaped the runner")


@SWEEP
def test_an_interrupted_sweep_still_writes_its_log_and_the_results_so_far(sweep_world, monkeypatch):
    """A Ctrl-C that escapes the sweep (a second one): what finished is recorded, the facility in flight is
    `interrupted`, the rest is not run, and the log is written. Exit 130."""
    w = sweep_world
    real = connects.run_connects
    seen = []

    async def interrupt_second(api, t, **kw):
        seen.append(t.facility)
        if len(seen) == 2:
            raise KeyboardInterrupt
        return await real(api, t, **kw)

    monkeypatch.setattr(connects, "run_connects", interrupt_second)
    rc = _no_escape(lambda: run.main(w["args"], ask=lambda p: "", clock=lambda: NOW))
    assert rc == 130
    assert seen == ["anvil", "anvil"]   # anvil's facility route, then its personal one: the sweep stopped there
    docs = {p.stem: json.loads(p.read_text()) for p in (w["tmp"] / "results" / "facilities").glob("*.json")}
    assert docs["anvil"]["routes"]["facility"]["connects"]["result"] == "pass"
    assert docs["anvil"]["routes"]["personal"]["connects"] == {"skipped": {
        "date": "2026-12-11", "sweep": "2026-12-11T09:30:00Z", "reason": "interrupted"}}
    assert docs["crux"]["routes"]["facility"] == {}   # not run
    assert any((w["tmp"] / "root" / "logs").rglob("anvil-personal-connects.json"))


# --------------------------------------------------------------------------------------------- a brought cluster


def test_a_brought_cluster_is_probed_afresh_each_sweep_and_its_bring_up_waited_for(tmp_path, monkeypatch):
    """A config a sweep before proved sits in hpc-bridge's cache (the runner's own facilities.json): it is forgotten
    first, so the probe runs again; a connect that answers `provisioning` is polled, not failed."""
    from hpc_bridge.models import ConnectFacilityResult, EndpointStatus, ShellOutcome
    from hpc_bridge.state import FacilityStore

    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path / "state"))
    FacilityStore().put("beealias", {"ssh_host": "beealias", "interface": "ib0"})
    monkeypatch.setattr(connects, "POLL_S", 0)
    answers = iter(["provisioning", "provisioning", "needs_account"])
    seen = []

    class Api(connects.HpcBridge):
        async def connect(self, app, facility, *, ssh_host=None, details=None):
            seen.append((facility, ssh_host, details, FacilityStore().get("beealias")))
            return ConnectFacilityResult(phase=next(answers), facility=facility)

        async def run_shell(self, app, command):
            return ShellOutcome(phase="complete", exit_code=0, stdout="", block_state="warm")

        async def teardown(self, app):
            return EndpointStatus(status="down", block_state="cold")

        def canary(self, app):
            from hpc_bridge.runner import CanaryResult

            return CanaryResult(ok=True, worker_python="3.12.1", worker_gce="4.18.0")

    t = connects.Target("bee", "personal", "brought", connect_as="bee-live", host="beealias",
                        endpoint_name="hpc-bridge-live-bee")
    o = asyncio.run(connects.run_connects(Api(), t))
    assert o.result == "pass", o.reason
    assert [s[:3] for s in seen] == [("bee-live", "beealias", None)] * 3
    assert all(s[3] is None for s in seen)   # forgotten before the first connect
    assert o.evidence["python"] == "3.12.1" and o.evidence["teardown"] == "down"


def test_the_registry_personal_routes_title_is_the_live_name_too():
    entries = manifest.seed_entries()
    for rid in ("anvil", "polaris", "crux", "delta", "expanse"):
        base = entries[rid].route("personal")
        name = connects.runner_endpoint_name(base.id)
        e = connects.route_entry(base, endpoint_name=name, host=None)
        assert e.compute.endpoint_name == name and e.display_name == name, rid


# --------------------------------------------------------------------------------------------- facility-status branch


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, check=True).stdout.strip()


@pytest.fixture
def git_repo(tmp_path, monkeypatch):
    """A throwaway checkout with a bare `origin` beside it."""
    cfg = tmp_path / "gitconfig"
    cfg.write_text("[user]\n\tname = t\n\temail = t@example.invalid\n[commit]\n\tgpgsign = false\n"
                   "[init]\n\tdefaultBranch = main\n")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(cfg))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "-q", "--bare", str(origin)], check=True)
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q")
    (repo / "code.py").write_text("print('code')\n")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "code")
    _git(repo, "remote", "add", "origin", str(origin))
    _git(repo, "push", "-q", "origin", "main")
    return repo


def test_the_status_branch_is_an_orphan_in_its_own_worktree(git_repo, tmp_path):
    wt = branch.prepare(git_repo, tmp_path / "wt", fetch=False)
    assert (wt / "README.md").read_text() == status.BRANCH_README and not (wt / "code.py").exists()
    (wt / "STATUS.md").write_text("x\n")
    assert branch.commit(wt, "sweep: 2026-12-11") is True
    assert branch.commit(wt, "sweep: again") is False   # nothing changed: no empty commit
    log = _git(git_repo, "log", "--format=%H %P", "facility-status").split("\n")[0].split()
    assert len(log) == 1   # no parent: an orphan, with no code history
    assert _git(git_repo, "ls-tree", "-r", "--name-only", "facility-status").split() == ["README.md", "STATUS.md"]
    assert _git(git_repo, "rev-parse", "--abbrev-ref", "HEAD") == "main"   # the runner's checkout is untouched
    again = branch.prepare(git_repo, tmp_path / "wt", fetch=False)   # the next sweep reuses it
    assert (again / "STATUS.md").read_text() == "x\n"


def test_a_worktree_whose_folder_was_removed_is_pruned_and_made_again(git_repo, tmp_path):
    """The review's probe: the maintainer resets the runner's dir; the branch's worktree is still registered."""
    import shutil

    root = tmp_path / "hpcb-live"
    wt = branch.prepare(git_repo, root / "facility-status", fetch=False)
    (wt / "STATUS.md").write_text("x\n")
    branch.commit(wt, "s1")
    shutil.rmtree(root)
    again = branch.prepare(git_repo, root / "facility-status", fetch=False)
    assert (again / "STATUS.md").read_text() == "x\n"


@pytest.fixture
def git_world(sweep_world, git_repo, monkeypatch):
    """The sweep's world, committing to a facility-status of `git_repo` (whose origin is a bare repo)."""
    monkeypatch.setattr(run, "REPO", git_repo)
    sweep_world["args"] = sweep_world["args"][:-2]   # no --results: the branch
    sweep_world["repo"] = git_repo
    return sweep_world


@SWEEP
def test_the_branch_is_prepared_before_any_connect(git_world, monkeypatch, capsys):
    w = git_world

    def broken(*a, **kw):
        raise branch.BranchError("git worktree add failed")

    monkeypatch.setattr(branch, "prepare", broken)
    assert run.main(w["args"], ask=lambda p: pytest.fail("asked before the branch was ready"),
                    clock=lambda: NOW) == 2
    assert "git worktree add failed" in capsys.readouterr().out
    assert not w["hpcb"].calls


@SWEEP
def test_a_commit_that_fails_keeps_the_results_and_apply_publishes_them_later(git_world, monkeypatch, capsys):
    w = git_world
    real_commit = branch.commit

    def refused(*a, **kw):
        raise branch.BranchError("git commit failed: hook said no")

    monkeypatch.setattr(branch, "commit", refused)
    assert run.main(w["args"] + ["--only", "anvil"], ask=lambda p: "", clock=lambda: NOW) == 4
    saved = w["tmp"] / "root" / "results" / "2026-12-11T09-30-00Z.json"
    assert saved.is_file() and str(saved) in capsys.readouterr().out
    monkeypatch.setattr(branch, "commit", real_commit)
    calls_before = len(w["hpcb"].calls)
    # the maintainer renamed it: a name of their own never reaches a commit message
    mine = w["tmp"] / "zqlocal-notes.json"
    mine.write_text(saved.read_text())
    later = NOW + dt.timedelta(days=45)   # published 45 days on: the tile is drawn as of TODAY, not the sweep's day
    assert run.main(w["args"] + ["--apply", str(mine), "--push"], ask=lambda p: pytest.fail("asked"),
                    clock=lambda: later) == 0
    assert len(w["hpcb"].calls) == calls_before   # nothing run: only published
    pushed = json.loads(_git(w["repo"], "show", "origin/facility-status:facilities/anvil.json"))
    assert pushed["routes"]["personal"]["connects"]["result"] == "pass"
    pills = _pills(_git(w["repo"], "show", "origin/facility-status:tile.svg"))
    assert [(r, s) for r, s, _e in pills[0]["marks"]] == [("facility", "aging"), ("personal", "aging")]
    files = _git(w["repo"], "ls-tree", "-r", "--name-only", "origin/facility-status").split()
    assert sorted(files) == ["README.md", "STATUS.md", "facilities/anvil.json", "facilities/bee.json",
                             "facilities/crux.json", "facilities/gone.json", "facilities/mid.json", "tile.svg"]
    subject = _git(w["repo"], "log", "-1", "--format=%s", "origin/facility-status")
    assert "2026-12-11T09:30:00Z" in subject and "zqlocal" not in subject and ".json" not in subject


@SWEEP
def test_apply_with_dry_run_prints_what_it_would_commit_and_touches_nothing(git_world, capsys):
    w = git_world
    assert run.main(w["args"] + ["--only", "anvil", "--results", str(w["tmp"] / "kept")], ask=lambda p: "",
                    clock=lambda: NOW) == 0
    saved = w["tmp"] / "root" / "results" / "2026-12-11T09-30-00Z.json"
    capsys.readouterr()
    assert run.main(w["args"] + ["--apply", str(saved), "--dry-run"], ask=lambda p: pytest.fail("asked"),
                    clock=lambda: NOW) == 0
    printed = capsys.readouterr().out
    assert "anvil" in printed and "pass" in printed and "nothing" in printed.lower()
    assert not (w["tmp"] / "root" / "facility-status").exists()
    assert subprocess.run(["git", "rev-parse", "--verify", "--quiet", "facility-status"], cwd=w["repo"]).returncode


@SWEEP
def test_git_never_runs_inside_the_terminal_watcher_and_never_prompts(git_world, monkeypatch):
    """Review round 4, item 1: a credential, passphrase, host-key or pinentry prompt could never be answered while the
    watcher reads the terminal. git runs with only the Python-level hold around it, the terminal as the maintainer has
    it, and GIT_TERMINAL_PROMPT=0."""
    import pty
    import termios
    import threading

    w = git_world
    leader, follower = pty.openpty()
    monkeypatch.setattr(connects, "_terminal_fd", lambda: follower)
    monkeypatch.setattr(connects, "_is_foreground", lambda fd: True)
    seen = []
    inner = subprocess.run

    def spy(argv, *a, **kw):
        if argv[:1] == ["git"] and str(w["tmp"]) in str(kw.get("cwd", "")):
            seen.append(((kw.get("env") or {}).get("GIT_TERMINAL_PROMPT"),
                         any(t.name == "hpcb-live-ctrl-c" for t in threading.enumerate()),
                         bool(termios.tcgetattr(follower)[3] & termios.ISIG)))
        return inner(argv, *a, **kw)

    monkeypatch.setattr(subprocess, "run", spy)
    try:
        assert run.main(w["args"] + ["--only", "anvil", "--push"], ask=lambda p: "", clock=lambda: NOW) == 0
    finally:
        os.close(leader)
        os.close(follower)
    assert seen and all(s == ("0", False, True) for s in seen), set(seen)


@SWEEP
def test_a_push_that_needs_authentication_fails_fast_and_says_how_to_publish_later(git_world, monkeypatch, capsys):
    w = git_world

    def needs_you(wt):
        raise branch.BranchError("git push --quiet origin facility-status:facility-status failed: fatal: could not "
                                 "read Username for 'https://github.com': terminal prompts disabled")

    monkeypatch.setattr(branch, "push", needs_you)
    assert run.main(w["args"] + ["--only", "anvil", "--push"], ask=lambda p: "", clock=lambda: NOW) == 4
    printed = capsys.readouterr().out
    saved = w["tmp"] / "root" / "results" / "2026-12-11T09-30-00Z.json"
    assert "git needs you to authenticate first" in printed
    assert f"python -m live.run --apply {saved} --push" in printed


@pytest.mark.slow
@SWEEP
def test_retire_removes_a_route_or_a_facility_on_purpose_and_dry_run_says_what(git_world, tmp_path, capsys):
    """The one way a route or a facility leaves the branch (review round 3, item 2): its results and its document go,
    the tile and STATUS.md are redrawn without it; nothing else changes; --dry-run only says what would. A badge
    JSON still on the branch from before the tile goes with the rebuild too."""
    w = git_world
    assert run.main(w["args"] + ["--only", "anvil,bee", "--push"], ask=lambda p: "", clock=lambda: NOW) == 1
    other = tmp_path / "other"   # a badge from before the tile, still on origin
    subprocess.run(["git", "clone", "-q", "-b", "facility-status", str(tmp_path / "origin.git"), str(other)],
                   check=True)
    status.write_text(other / "badges" / "anvil-facility.json", "{}\n")
    _git(other, "add", "-A")
    _git(other, "commit", "-qm", "an old badge")
    _git(other, "push", "-q", "origin", "facility-status")
    _git(w["repo"], "fetch", "-q", "origin")

    def files():
        return set(_git(w["repo"], "ls-tree", "-r", "--name-only", "origin/facility-status").split())

    before = files()
    capsys.readouterr()
    assert run.main(w["args"] + ["--retire", "anvil:facility", "--retire", "bee", "--push", "--dry-run"],
                    ask=lambda p: pytest.fail("asked"), clock=lambda: NOW) == 0
    printed = capsys.readouterr().out
    assert "anvil:facility" in printed and "bee" in printed and files() == before
    assert run.main(w["args"] + ["--retire", "anvil:facility", "--retire", "bee", "--push"],
                    ask=lambda p: pytest.fail("asked"), clock=lambda: NOW) == 0
    after = files()
    assert before - after == {"badges/anvil-facility.json", "facilities/bee.json"}
    assert after >= {"tile.svg", "STATUS.md", "README.md"}
    anvil = json.loads(_git(w["repo"], "show", "origin/facility-status:facilities/anvil.json"))
    assert list(anvil["routes"]) == ["personal"] and anvil["routes"]["personal"]["connects"]["result"] == "pass"
    # review of the tile: the retired route's needs line goes with it, so the branch passes its own check alone
    assert "facility" not in anvil.get("needs", {}), anvil.get("needs")
    fresh = tmp_path / "fresh"
    subprocess.run(["git", "clone", "-q", "-b", "facility-status", str(tmp_path / "origin.git"), str(fresh)],
                   check=True)
    assert _public().check_tree(fresh, today=NOW.date()) == [], _public().check_tree(fresh, today=NOW.date())
    pills = _pills(_git(w["repo"], "show", "origin/facility-status:tile.svg"))
    assert [(p["name"], [r for r, _s, _e in p["marks"]]) for p in pills] == [("Anvil", ["personal"])]
    assert "## Bee Cluster" not in _git(w["repo"], "show", "origin/facility-status:STATUS.md")
    assert "retire" in _git(w["repo"], "log", "-1", "--format=%s", "origin/facility-status")
    for unknown in ("nosuch", "anvil:nosuch", "anvil:facility"):   # the last: gone already
        assert run.main(w["args"] + ["--retire", unknown], ask=lambda p: "", clock=lambda: NOW) == 2, unknown


@pytest.mark.slow
@SWEEP
def test_every_run_lists_the_saved_sweeps_origin_does_not_have_with_the_command_for_each(git_world, capsys):
    """Review round 3, item 6: a sweep set aside (run without --push) is easy to lose. Every run ends by listing each
    saved sweep whose results origin does not have yet, with the exact --apply command; a --push run says it at its
    start too. Once applied, it is no longer listed."""
    w = git_world
    t1, t2 = NOW + dt.timedelta(hours=1), NOW + dt.timedelta(hours=2)
    assert run.main(w["args"] + ["--only", "anvil", "--push"], ask=lambda p: "", clock=lambda: NOW) == 0
    capsys.readouterr()
    kept = w["tmp"] / "root" / "results" / "2026-12-11T10-30-00Z.json"
    command = f"python -m live.run --apply {kept} --push"
    assert run.main(w["args"] + ["--only", "bee"], ask=lambda p: "", clock=lambda: t1) == 1   # not pushed
    assert command in capsys.readouterr().out
    assert run.main(w["args"] + ["--only", "anvil", "--push"], ask=lambda p: "", clock=lambda: t2) == 0
    start, end = capsys.readouterr().out.split("sweep 2026-12-11T11:30:00Z (UTC)")
    assert command in start and command in end   # set aside by the reset to origin: origin still lacks it
    assert "11-30-00Z.json" not in end.split("origin does not have")[-1]   # the pushed one is not listed
    assert run.main(w["args"] + ["--apply", str(kept), "--push"], ask=lambda p: "", clock=lambda: t2) == 0
    before, after = capsys.readouterr().out.split("committed, pushed")
    assert command in before and command not in after   # listed at the push's start; once applied, no longer


@SWEEP
def test_an_older_sweep_applied_after_a_newer_one_changes_nothing(git_world):
    w = git_world
    assert run.main(w["args"] + ["--only", "anvil", "--push"], ask=lambda p: "", clock=lambda: NOW) == 0
    older = w["tmp"] / "root" / "results" / "2026-12-11T09-30-00Z.json"
    newer = NOW + dt.timedelta(hours=2)
    assert run.main(w["args"] + ["--only", "anvil", "--push"], ask=lambda p: "", clock=lambda: newer) == 0
    assert run.main(w["args"] + ["--apply", str(older), "--push"], ask=lambda p: "", clock=lambda: newer) == 0
    pushed = json.loads(_git(w["repo"], "show", "origin/facility-status:facilities/anvil.json"))
    assert pushed["routes"]["facility"]["connects"]["sweep"] == "2026-12-11T11:30:00Z"


@pytest.mark.slow
@SWEEP
def test_a_sweep_commits_on_top_of_whatever_origin_has_and_never_forces(git_world, tmp_path, capsys):
    """Origin is the source of truth (round 2, item 3): the daily re-colour (or another sweep) pushed meanwhile, and
    this machine has a sweep it never pushed. The next sweep resets to origin's branch and puts only ITS results on
    top, a fast-forward; the unpushed sweep is set aside, said, and comes back only by an explicit --apply."""
    w = git_world
    t1, t2, t3 = NOW, NOW + dt.timedelta(hours=1), NOW + dt.timedelta(hours=2)
    assert run.main(w["args"] + ["--only", "anvil", "--push"], ask=lambda p: "", clock=lambda: t1) == 0
    # here: a sweep not pushed
    assert run.main(w["args"] + ["--only", "bee"], ask=lambda p: "", clock=lambda: t2) == 1
    # elsewhere, meanwhile: a sweep of crux's facility route lands on origin (diverged now)
    other = tmp_path / "other"
    subprocess.run(["git", "clone", "-q", "-b", "facility-status", str(tmp_path / "origin.git"), str(other)],
                   check=True)
    crux = json.loads((other / "facilities" / "crux.json").read_text())
    crux = status.merge(crux, "facility", "connects", _res("pass", "2026-12-11", "2026-12-11T10:00:00Z"))
    (other / "facilities" / "crux.json").write_text(status.dumps(crux))
    status.recolour(other, TODAY)
    _git(other, "commit", "-qam", "elsewhere")
    _git(other, "push", "-q", "origin", "facility-status")
    theirs = _git(other, "rev-parse", "HEAD")
    mine = _git(w["tmp"] / "root" / "facility-status", "rev-parse", "HEAD")
    _git(w["repo"], "fetch", "-q", "origin")
    assert subprocess.run(["git", "merge-base", "--is-ancestor", theirs, mine], cwd=w["repo"]).returncode == 1
    # here: the next sweep, pushed
    capsys.readouterr()
    assert run.main(w["args"] + ["--only", "anvil", "--push"], ask=lambda p: "", clock=lambda: t3) == 0
    assert "set aside" in capsys.readouterr().out
    head = _git(w["repo"], "rev-parse", "origin/facility-status")
    assert head == _git(w["tmp"] / "root" / "facility-status", "rev-parse", "HEAD")   # pushed
    subprocess.run(["git", "merge-base", "--is-ancestor", theirs, head], cwd=w["repo"], check=True)   # a fast-forward

    def show(f, at=None):
        return json.loads(_git(w["repo"], "show", f"{at or head}:facilities/{f}.json"))

    assert show("crux")["routes"]["facility"]["connects"]["sweep"] == "2026-12-11T10:00:00Z"   # origin's
    assert show("bee")["routes"]["personal"] == {}                                              # not pushed: aside
    assert show("anvil")["routes"]["personal"]["connects"]["sweep"] == "2026-12-11T11:30:00Z"  # this one
    assert _public().check_tree(w["tmp"] / "root" / "facility-status", today=TODAY) == []
    # the set-aside sweep, back by an explicit --apply of its kept results
    kept = w["tmp"] / "root" / "results" / "2026-12-11T10-30-00Z.json"
    assert run.main(w["args"] + ["--apply", str(kept), "--push"], ask=lambda p: "", clock=lambda: t3) == 0
    assert show("bee", "origin/facility-status")["routes"]["personal"]["connects"]["sweep"] == "2026-12-11T10:30:00Z"


@SWEEP
def test_a_result_removed_on_origin_stays_removed(git_world, tmp_path):
    """The maintainer clears a bogus red on origin by hand: the next sweep (of another facility) neither restores it
    from this worktree's copy nor from anywhere else."""
    w = git_world
    assert run.main(w["args"] + ["--only", "bee", "--push"], ask=lambda p: "", clock=lambda: NOW) == 1   # bee red
    other = tmp_path / "other"
    subprocess.run(["git", "clone", "-q", "-b", "facility-status", str(tmp_path / "origin.git"), str(other)],
                   check=True)
    bee = json.loads((other / "facilities" / "bee.json").read_text())
    bee["routes"]["personal"] = {}
    (other / "facilities" / "bee.json").write_text(status.dumps(bee))
    status.recolour(other, TODAY)
    _git(other, "commit", "-qam", "clear a bogus red by hand")
    _git(other, "push", "-q", "origin", "facility-status")
    assert run.main(w["args"] + ["--only", "anvil", "--push"], ask=lambda p: "",
                    clock=lambda: NOW + dt.timedelta(hours=1)) == 0
    pushed = json.loads(_git(w["repo"], "show", "origin/facility-status:facilities/bee.json"))
    assert pushed["routes"]["personal"] == {}
    page = _git(w["repo"], "show", "origin/facility-status:STATUS.md")
    assert "| your own endpoint over SSH | — | not checked yet | — |" in page.split("## Bee Cluster")[1]
    assert [p["name"] for p in _pills(_git(w["repo"], "show", "origin/facility-status:tile.svg"))] == ["Anvil"]


def test_only_the_runners_own_worktree_registration_is_touched(git_repo, tmp_path):
    """Round 2, item 8: no repo-wide `git worktree prune`. Another worktree whose folder is gone stays registered;
    the runner's own, registered but missing, is the one removed."""
    import shutil

    elsewhere = tmp_path / "someone-elses-worktree"
    _git(git_repo, "worktree", "add", "-q", "-b", "theirs", str(elsewhere))
    shutil.rmtree(elsewhere)
    wt = branch.prepare(git_repo, tmp_path / "root" / "facility-status", fetch=False)
    shutil.rmtree(tmp_path / "root")
    branch.prepare(git_repo, wt, fetch=False)
    listed = _git(git_repo, "worktree", "list", "--porcelain")
    assert str(elsewhere.resolve()) in listed or str(elsewhere) in listed   # left alone, even though it is prunable
    assert wt.is_dir()


# --------------------------------------------------------------------------------------------- workflow and README


def test_the_daily_recolour_workflow():
    wf = yaml.safe_load((REPO / ".github" / "workflows" / "facility-status.yml").read_text())
    on = wf.get("on", wf.get(True))   # yaml reads a bare `on:` as True
    assert on["schedule"][0]["cron"] and "workflow_dispatch" in on
    assert wf["permissions"] == {"contents": "write"}
    text = (REPO / ".github" / "workflows" / "facility-status.yml").read_text()
    assert "ls-remote" in text and "live.recolour" in text and "git push" in text
    assert "secrets." not in text and "--force" not in text and " -f " not in text   # the default token; no force


def test_the_readme_heads_with_the_tile_and_one_link_to_the_status_page():
    """The tile replaces the wordmark and the badges (L33): drawn by the runner on facility-status, it shows the
    facilities known good itself, so the README names none and needs no edit when one joins. One link, to the status
    page, from the tile alone: the small "what these mean" under it was taken out (the maintainer, 2026-12-12)."""
    readme = (REPO / "README.md").read_text()
    tile_url = "https://raw.githubusercontent.com/globus-labs/hpc-bridge/facility-status/tile.svg"
    page = "https://github.com/globus-labs/hpc-bridge/blob/facility-status/STATUS.md"
    head = readme.split("<p align=\"center\"><b>")[0]   # the top, before the tagline
    img = re.search(r'<a href="([^"]+)"><img src="([^"]+)"([^>]*)></a>', head)
    assert img and (img[1], img[2]) == (page, tile_url)
    assert 'alt="hpc-bridge: the HPC facilities it has been tested on — click for details"' in img[3]
    assert 600 <= int(re.search(r'width="(\d+)"', img[3])[1]) <= 680
    assert "hat these mean" not in readme and head.count(page) == 1   # the tile is the one link
    assert head.lstrip().startswith('<p align="center">')
    assert set(re.findall(r"https://[^\s\"')]*facility-status[^\s\"')]*", readme)) == {tile_url, page}
    assert "shields.io" not in readme and "/badges/" not in readme and "Where it runs" not in readme
    assert "docs/media/wordmark.png" not in readme


# ============================================================================================ stage 2: the runs level
#
# One small billed block per route, after connects passed: hpc-bridge's own terms checked against the route's cap and
# the facility's month (<root>/spend.json) BEFORE anything bills; the block up within its queue budget; `hostname;
# nproc` on it; released; its cost read from the scheduler's own record by job id and reconciled with hpc-bridge's
# figure (never understated); a facility route's pass writes its registry entry's verification block. Every billed
# call is reachable only behind a passed budget check (runs.approved), at run time and in the source.


def _runs():
    from live import runs

    return runs


def _terms(**over):
    from hpc_bridge.models import BlockTerms

    base = {"queue": "shared", "queue_source": "this_call", "account": "cis999111", "account_source": "this_call",
            "nodes": 1, "walltime": "00:15:00", "max_node_hours": 0.25, "whole_node": False, "cores_per_node": 1,
            "memory_default": True, "max_charge": 0.25, "charge_unit": "SU", "charge_basis": "1 core × 0.25 h"}
    base.update(over)
    return BlockTerms(**base)


def _cfg(cap: str = "0.5 SU", **over):
    """A 1-core, 15-minute runs block on `shared` (the terms of `_terms`)."""
    amount, unit = cap.split(" ", 1)
    return manifest.RunsConfig(cap=manifest.Cap(float(amount), unit),
                               **{"partition": "shared", "cores": 1, "walltime": "00:15:00", **over})


def test_the_local_file_takes_a_runs_block_per_route_and_refuses_what_the_budget_does_not_allow():
    facilities = manifest.parse_manifest(_one(), registry=_registry())
    local = manifest.parse_local({"facilities": {"anvil": {
        "accounts": {"facility": "cis999111", "personal": "cis999111"}, "gpu": True,
        "runs": {"facility": {"partition": "shared", "cores": 1, "cap": "0.5 SU"},
                 "personal": {"partition": "gpu", "gpus": 1, "walltime": "00:10:00", "cap": "0.25 GPU-h",
                              "queue_wait_min": 10}}}}}, facilities)
    fac, per = local.get("anvil").runs["facility"], local.get("anvil").runs["personal"]
    # the defaults: a 5-minute walltime (the check needs under one; a short job backfills), a 90-minute queue wait
    assert (fac.partition, fac.cores, fac.walltime, fac.cap) == ("shared", 1, "00:05:00", manifest.Cap(0.5, "SU"))
    assert fac.queue_wait_min == 90 and fac.gpus is None and fac.whole_node is None
    assert (per.gpus, per.walltime, per.cap, per.queue_wait_min) == (1, "00:10:00", manifest.Cap(0.25, "GPU-hours"),
                                                                      10)
    assert str(per.cap) == "0.25 GPU-hours"
    assert manifest.parse_local({"facilities": {"anvil": {"runs": {"personal": {
        "whole_node": True, "nodes": 1, "cap": "0.25 node-h"}}}}}, facilities).get("anvil").runs[
        "personal"].cap == manifest.Cap(0.25, "node-hours")
    for runs_block, match in (
            ({"facility": {"cap": "3 SU"}}, "at most 2"),                  # L5: 2 a run at most
            ({"facility": {"cap": "0 SU"}}, "cap"),
            ({"facility": {"cap": "0.5 dollars"}}, "cap"),
            ({"facility": {"cap": 0.5}}, "cap"),
            ({"facility": {"partition": "shared"}}, "cap"),                # a cap is required
            ({"facility": {"cap": "0.5 SU", "walltime": "15"}}, "walltime"),
            ({"facility": {"cap": "0.5 SU", "walltime": "00:15:30"}}, "walltime"),
            ({"facility": {"cap": "0.5 SU", "cores": "1"}}, "cores"),
            ({"facility": {"cap": "0.5 SU", "cores": True}}, "cores"),
            ({"facility": {"cap": "0.5 SU", "nodes": 0}}, "nodes"),
            ({"facility": {"cap": "0.5 SU", "whole_node": "yes"}}, "whole_node"),
            ({"facility": {"cap": "0.5 SU", "partition": "shared; rm"}}, "partition"),
            ({"facility": {"cap": "0.5 SU", "colour": 1}}, "unknown"),
            ({"facility": {"cap": "0.5 SU", "gpus": 1}}, "gpu: true"),      # GPU is opt-in (L5)
            ({"facility": {"cap": "0.5 GPU-hours"}}, "gpu: true"),
            ({"nope": {"cap": "0.5 SU"}}, "route"),
            ({"facility": "shared"}, "runs")):
        with pytest.raises(manifest.ManifestError, match=match):
            manifest.parse_local({"facilities": {"anvil": {"runs": runs_block}}}, facilities)


def test_the_worst_case_is_hpc_bridges_own_terms_in_the_caps_unit():
    r = _runs()
    assert r.price_of(_terms(), "node-hours").worst == 0.25
    assert r.price_of(_terms(), "SU").worst == 0.25
    assert r.price_of(_terms(charge_unit="billing units"), "SU").worst == 0.25   # Slurm's billing: Anvil's SU
    # no billing weights known (Expanse): the cores the block holds × its hours, when no memory can raise them
    assert r.price_of(_terms(max_charge=None, charge_unit=None, cores_per_node=2), "SU").worst == 0.5
    assert r.price_of(_terms(max_charge=None, charge_unit=None, memory_default=False, memory_gb=64.0,
                             memory_share_known=False), "SU") is None
    assert r.price_of(_terms(max_charge=0.1, cores_per_node=2), "SU").worst == 0.5   # the larger of the two
    assert r.price_of(_terms(max_charge=0.25, charge_unit="GPU hours"), "SU").worst == 0.25   # not a SU: cores
    # GPU-hours with no registry factor: the GPUs it holds × its hours, or its billing in GPU-hours where the GPU's
    # weight is known
    gpu = _terms(queue="ghx4", gpus_per_node=1, max_charge=295.5, charge_unit="billing units")
    assert r.price_of(gpu, "GPU-hours").worst == 0.25
    assert r.price_of(gpu, "GPU-hours", gpu_weight=1000.0).worst == pytest.approx(0.2955)
    # ... and where the terms converted the cost (the registry's factor: DeltaAI's 1000 to a GH200 hour), their figure
    converted = _terms(queue="ghx4", gpus_per_node=1, max_charge=0.3, charge_unit="GPU-hours")
    assert r.price_of(converted, "GPU-hours", 1000.0).worst == 0.3
    assert r.price_of(converted, "GPU-hours", 1000.0).per_unit == 1000.0       # the bill is read by it
    assert r.price_of(_terms(gpus_per_node=None), "GPU-hours") is None
    # a GPU-hours cap on a block that holds no GPU: never a worst case of 0 — not known, so refused
    assert r.price_of(_terms(gpus_per_node=0), "GPU-hours") is None
    assert r.price_of(_terms(gpus_per_node=0, max_charge=295.5, charge_unit="billing units"), "GPU-hours",
                      gpu_weight=1000.0) is None
    assert r.refusal(_terms(gpus_per_node=0), _cfg("0.3 GPU-hours"), None, spent=0.0, gpu_ok=True) == \
        _public().COST_UNKNOWN
    assert r.price_of(_terms(max_node_hours=None, nodes=None), "node-hours") is None   # the facility's own size


def test_the_budget_refuses_over_the_routes_cap_over_the_month_and_without_a_gpu_opt_in():
    r, p = _runs(), _public()
    t = _terms()
    price = r.price_of(t, "SU")
    assert r.refusal(t, _cfg("0.5 SU"), price, spent=0.0, gpu_ok=False) is None
    assert r.refusal(t, _cfg("0.25 SU"), price, spent=0.0, gpu_ok=False) is None             # at the cap: allowed
    assert r.refusal(t, _cfg("0.2 SU"), price, spent=0.0, gpu_ok=False) == p.OVER_BUDGET
    assert r.refusal(t, _cfg("0.5 SU"), price, spent=19.8, gpu_ok=False) == p.OVER_MONTH      # 19.8 + 0.25 > 20
    assert r.refusal(t, _cfg("0.5 SU"), price, spent=19.75, gpu_ok=False) is None
    assert r.refusal(t, _cfg("0.5 SU"), None, spent=0.0, gpu_ok=False) == p.COST_UNKNOWN
    g = _terms(gpus_per_node=1)
    assert r.refusal(g, _cfg("0.5 SU"), r.price_of(g, "SU"), spent=0.0, gpu_ok=False) == p.NO_GPU
    assert r.refusal(g, _cfg("0.5 SU"), r.price_of(g, "SU"), spent=0.0, gpu_ok=True) is None


def test_the_terms_must_be_the_block_the_maintainer_approved():
    r = _runs()
    ask = r.Ask(account="cis999111", cfg=_cfg(), partition="shared", send_walltime=False, gpu_ok=False)
    assert r.terms_differ(_terms(), ask) == []
    assert r.terms_differ(_terms(account="zzproj42"), ask) == ["account"]
    assert r.terms_differ(_terms(queue="debug"), ask) == ["partition"]
    assert r.terms_differ(_terms(walltime="00:30:00"), ask) == ["walltime"]
    assert r.terms_differ(_terms(cores_per_node=2), ask) == ["cores"]
    assert r.terms_differ(None, ask) == ["no terms"]
    # a walltime the facility's template keeps to itself (not sent, not in the terms): not a difference — its cost is
    # not known instead (price_of: no max_node_hours), and the route is refused as such
    unsent = _terms(walltime=None, max_node_hours=None)
    assert r.terms_differ(unsent, ask) == [] and r.price_of(unsent, "SU") is None
    sent = r.Ask(account="cis999111", cfg=_cfg(), partition="shared", send_walltime=True, gpu_ok=False)
    assert r.terms_differ(unsent, sent) == ["walltime"]
    assert ask.kwargs() == {"account": "cis999111", "partition": "shared", "cores": 1}
    sent = r.Ask(account="a", cfg=_cfg(walltime="00:10:00", gpus=1), partition=None, send_walltime=True, gpu_ok=True)
    assert sent.kwargs() == {"account": "a", "cores": 1, "gpus": 1, "walltime": "00:10:00"}


def test_the_monthly_ledger_counts_a_block_at_its_worst_until_its_spend_is_known(tmp_path):
    r = _runs()
    path = tmp_path / "root" / "spend.json"
    led = r.Ledger.load(path)
    assert led.month_total("anvil", "2026-12", "SU") == 0
    i = led.reserve(facility="anvil", route="personal", sweep="2026-12-11T09:30:00Z", month="2026-12", unit="SU",
                    worst=0.25)
    assert led.month_total("anvil", "2026-12", "SU") == 0.25 and path.stat().st_mode & 0o777 == 0o600
    led.settle(i, 0.0312)
    led.reserve(facility="anvil", route="facility", sweep="2026-12-11T09:30:00Z", month="2026-12", unit="SU",
                worst=0.25)
    led.reserve(facility="anvil", route="facility", sweep="2026-11-30T09:30:00Z", month="2026-11", unit="SU",
                worst=0.25)
    led.reserve(facility="delta", route="facility", sweep="2026-12-11T09:30:00Z", month="2026-12",
                unit="GPU-hours", worst=0.25)
    again = r.Ledger.load(path)
    assert again.month_total("anvil", "2026-12", "SU") == pytest.approx(0.2812)   # settled 0.0312 + one at its worst
    assert again.month_total("anvil", "2026-11", "SU") == 0.25
    assert again.month_total("delta", "2026-12", "SU") == 0                       # units never mixed
    assert "cis999111" not in path.read_text()                                    # no account in it
    path.write_text("{not json")
    with pytest.raises(r.LedgerError):
        r.Ledger.load(path)
    # a NaN, an infinity, a negative or a bool amount would switch the month's check off: refused like an unreadable
    # file (the sweep stops before anything remote)
    for worst, spend in (("NaN", "null"), ("-100", "null"), ("Infinity", "null"), ("true", "null"), ("0.25", "NaN"),
                         ("0.25", "-0.5"), ("0.25", "false")):
        path.write_text('{"schema": 1, "entries": [{"month": "2026-12", "facility": "anvil", "route": "facility", '
                        f'"sweep": "x", "unit": "SU", "worst": {worst}, "spend": {spend}}}]}}')
        with pytest.raises(r.LedgerError):
            r.Ledger.load(path)


SACCT_DONE = "77654321|COMPLETED|108|1|billing=1,cpu=1,mem=1896M,node=1\nHPCB_SACCT_RC=0\n"
# `scontrol show partition <p> -o`, as three facilities answer it (trimmed): Expanse bills by MAX_TRES with a core-hour
# worth 3600 billing units, Anvil one, and Midway3 sets no weights (Slurm then bills a job's CPUs)
PARTITION_EXPANSE = ("PartitionName=shared AllowGroups=ALL Default=NO MaxTime=2-00:00:00 State=UP TotalCPUs=12800 "
                     "PriorityTier=1 OverSubscribe=NO DefMemPerCPU=1024 MaxMemPerCPU=2048 "
                     "TRESBillingWeights=cpu=3600,mem=1800.00G,node=0\nHPCB_SCONTROL_RC=0\n")
PARTITION_ANVIL = ("PartitionName=shared AllowGroups=ALL Default=YES MaxTime=4-00:00:00 State=UP DefMemPerCPU=1896 "
                   "MaxMemPerCPU=1896 TRESBillingWeights=CPU=1.0\nHPCB_SCONTROL_RC=0\n")
PARTITION_NO_WEIGHTS = ("PartitionName=caslake AllowGroups=ALL Default=NO MaxTime=1-12:00:00 State=UP "
                        "OverSubscribe=NO DefMemPerCPU=4000\nHPCB_SCONTROL_RC=0\n")


def _qstat(state: str, used: str = "00:06:00", job: str = "8150.polaris-pbs-01") -> str:
    from hpc_bridge import meter

    j = {"job_state": state, "queue": "debug", "Resource_List": {"nodect": 1, "ncpus": 64, "walltime": "00:15:00"},
         "resources_used": {"walltime": used}, "Exit_status": 0 if state == "F" else None}
    return (f"{meter.QSTAT_MARK}\n" + json.dumps({"timestamp": 1765445400, "Jobs": {job: j}})
            + "\nHPCB_QSTAT_RC=0\nHPCB_METER_END\n")


def test_the_accounting_is_read_by_job_id_on_both_schedulers_and_counted_in_each_unit():
    r = _runs()
    cmd = r.accounting_cmd("slurm", "77654321")
    assert "sacct" in cmd and "-j 77654321" in cmd and " -u" not in cmd and "HPCB_SACCT_RC" in cmd
    pbs = r.accounting_cmd("pbs", "8150.polaris-pbs-01")
    assert "qstat -x -f -F json 8150.polaris-pbs-01" in pbs and "qselect" not in pbs
    for bad in ("77654321; rm -rf ~", "$(id)", "", "-u x"):
        with pytest.raises(ValueError):
            r.accounting_cmd("slurm", bad)
    with pytest.raises(ValueError):
        r.accounting_cmd("lsf", "1")
    a = r.parse_accounting("slurm", "77654321", SACCT_DONE)
    assert a.read and a.left
    assert r.charge(a, "SU") == pytest.approx(0.03) and r.charge(a, "node-hours") == pytest.approx(0.03)
    assert r.charge(a, "GPU-hours") is None                                       # no GPU in its record
    running = r.parse_accounting("slurm", "77654321", "77654321|RUNNING|30|1|billing=1,node=1\nHPCB_SACCT_RC=0\n")
    assert running.read and not running.left
    requeued = r.parse_accounting("slurm", "77654321", "77654321|REQUEUED|60|1|billing=2,node=1\n"
                                  "77654321|COMPLETED|120|1|billing=2,node=1\nOTHER|x\n99|COMPLETED|9|1|billing=9\n"
                                  "HPCB_SACCT_RC=0\n")
    assert requeued.left and r.charge(requeued, "SU") == pytest.approx(0.1)       # both runs, never another job
    gpu = r.parse_accounting("slurm", "1", "1|COMPLETED|900|1|billing=500,cpu=1,gres/gpu=1,node=1\nHPCB_SACCT_RC=0")
    assert r.charge(gpu, "GPU-hours") == pytest.approx(0.25)
    assert r.charge(gpu, "GPU-hours", gpu_weight=250.0) == pytest.approx(0.5)     # its billing, where larger
    assert r.charge(gpu, "GPU-hours", 1000.0) == pytest.approx(0.125)   # the registry's factor: an A40 hour on Delta
    bare = r.parse_accounting("slurm", "1", "1|COMPLETED|900|1|cpu=1,gres/gpu=1,node=1\nHPCB_SACCT_RC=0")
    assert r.charge(bare, "GPU-hours", 1000.0) is None                  # read by a factor, no billing: not known
    # cancelled in the queue: Slurm gives it no AllocTRES, and it cost nothing, whatever the unit and the least a job costs
    from hpc_bridge.models import PartitionShape
    floor = PartitionShape(name="shared", kind="per_core", billing={"cpu": 3600}, min_charge=3600.0)
    never = r.parse_accounting("slurm", "1", "1|CANCELLED by 1000|0|0|\nHPCB_SACCT_RC=0\n")
    assert never.left and [(x.started, x.billing, x.nodes) for x in never.runs] == [(False, None, None)]
    for unit, per in (("SU", 3600.0), ("SU", None), ("GPU-hours", 1000.0), ("GPU-hours", None), ("node-hours", None)):
        assert r.charge(never, unit, per, shape=floor) == 0.0, (unit, per)
    assert r.charge(never, "core-hours") is None                        # a unit it does not know
    again = r.parse_accounting("slurm", "1", "1|CANCELLED|0|0|\n1|COMPLETED|3600|1|billing=3600,cpu=1,node=1\nHPCB_SACCT_RC=0")
    assert r.charge(again, "SU", 3600.0) == pytest.approx(1.0)          # the run it did have
    cut = r.parse_accounting("slurm", "1", "1|CANCELLED by 1000|60|1|\n1|CANCELLED|0|0|\nHPCB_SACCT_RC=0")
    assert r.charge(cut, "SU", 3600.0) is None                          # it ran, and its billing is not said
    odd = r.parse_accounting("slurm", "1", "1|CANCELLED|Unknown|1|\nHPCB_SACCT_RC=0")
    assert not odd.read and r.charge(odd, "SU", 3600.0) is None           # how long it ran is not said: not read, never 0
    assert not r.parse_accounting("slurm", "1", "sacct: error: slurmdbd down\nHPCB_SACCT_RC=1\n").read
    assert not r.parse_accounting("slurm", "1", "HPCB_SACCT_RC=0\n").left        # not listed yet: still waiting
    done = r.parse_accounting("pbs", "8150.polaris-pbs-01", _qstat("F"))
    assert done.read and done.left and r.charge(done, "node-hours") == pytest.approx(0.1)
    assert not r.parse_accounting("pbs", "8150.polaris-pbs-01", _qstat("R")).left


def test_the_one_test_is_the_terms_worst_case_covering_the_schedulers_bill():
    """The user's decision (2026-12-12): a runs level passes or fails on one test, the product's promise — the terms'
    worst case is at least the scheduler's bill — with only the scheduler's rounding allowed (a few seconds of the
    block's walltime)."""
    r = _runs()
    rate = 0.25 / 900                     # a 1-core, 15-minute block's SU a second
    assert r.covered(0.25, 0.03, rate)                          # a short block: far within
    assert r.covered(0.25, 0.25, rate)                          # run to its walltime: equal
    assert r.covered(0.25, 0.25 + 4 * rate, rate)               # past it by the scheduler's rounding
    assert not r.covered(0.25, 0.25 + 6 * rate, rate)           # past it by more: the terms understated the bill
    assert not r.covered(0.25, 0.5, rate)
    assert r.ROUNDING_S <= 10                                    # a rounding margin, nothing more


def _ledger(tmp: Path):
    """A fresh month's ledger of its own, under the test's tmp dir."""
    import tempfile

    return _runs().Ledger(Path(tempfile.mkdtemp(dir=tmp)) / "spend.json")


def _blocked(r, tmp, *, hpcb, unit="SU", worst=0.25, tail=()):
    """A provisional outcome of a block that ran its command, as run_runs leaves it for the reconciliation."""
    led = _ledger(tmp)
    i = led.reserve(facility="anvil", route="personal", sweep="2026-12-11T09:30:00Z", month="2026-12", unit=unit,
                    worst=worst)
    price = r.Price(unit=unit, worst=worst, node_hours=0.25, nodes=1)
    blk = r.Block(facility="anvil", route="personal", scheduler="slurm", job="77654321", price=price, hpcb=hpcb,
                  entry=i, ran=True, tail=list(tail))
    return connects.Outcome("pass", _public().runs_unknown("no accounting"), "accounting", {"step": "accounting"},
                            later=blk), led


def test_the_reconciliation_fails_only_a_bill_above_the_worst_case_and_publishes_the_meter_as_evidence(tmp_path):
    r, p = _runs(), _public()
    acct = r.parse_accounting("slurm", "77654321", SACCT_DONE)     # the bill: 0.03 SU
    o, led = _blocked(r, tmp_path, hpcb=0.03)
    o = r.settle(o, acct, "", led)
    assert (o.result, o.reason, o.spend) == ("pass", p.PASS_RUNS, 0.03)
    assert o.evidence["unit"] == "SU" and o.evidence["reconciled"] is True
    assert (o.evidence["meter"], o.evidence["gap"]) == (0.03, 0.0)
    assert led.month_total("anvil", "2026-12", "SU") == pytest.approx(0.03)   # settled at the scheduler's figure
    # the meter far below or far above the bill: measured and published, never decisive
    for meter, gap in ((0.001, -0.029), (0.2, 0.17)):
        o, led = _blocked(r, tmp_path, hpcb=meter)
        o = r.settle(o, acct, "", led)
        assert (o.result, o.reason, o.evidence["reconciled"]) == ("pass", p.PASS_RUNS, True), meter
        assert o.evidence["meter"] == meter and o.evidence["gap"] == gap
    o, led = _blocked(r, tmp_path, hpcb=None)                       # no meter: still decided by the worst case
    o = r.settle(o, acct, "", led)
    assert (o.result, o.reason) == ("pass", p.PASS_RUNS) and "meter" not in o.evidence and "gap" not in o.evidence
    # a bill above the terms' worst case: FAILED, both figures in the reason
    o, led = _blocked(r, tmp_path, hpcb=0.03, worst=0.02)
    o = r.settle(o, acct, "", led)
    assert (o.result, o.evidence["reconciled"], o.spend) == ("failed", False, 0.03)
    assert o.reason == "runs: spend understated (worst 0.02 < bill 0.03 SU)" and p.reason_ok(o.reason)
    # not read: unknown, its worst case published and kept in the ledger
    o, led = _blocked(r, tmp_path, hpcb=0.03)
    o = r.settle(o, None, "still in the queue", led)
    assert (o.result, o.reason, o.evidence["reconciled"]) == ("pass", p.runs_unknown("still in the queue"), "unknown")
    assert o.spend == 0.25 and led.month_total("anvil", "2026-12", "SU") == 0.25 and "gap" not in o.evidence
    o, led = _blocked(r, tmp_path, hpcb=0.03, tail=["teardown: not confirmed (tearing_down)"])
    o = r.settle(o, acct, "", led)
    assert (o.result, o.reason) == ("failed", f"{p.PASS_RUNS}; then teardown: not confirmed (tearing_down)")
    for done in (p.PASS_RUNS, p.runs_unknown("still in the queue"), o.reason):
        assert p.reason_ok(done), done
    assert not hasattr(r, "verdict") and not hasattr(p, "PASS_RUNS_OVER")   # no meter-decided verdict any more


async def _facility_block(monkeypatch, clock: list[float], walltime: str):
    """A facility endpoint (a real MEPFacility through the real connect) whose idle window is unknown, one block on it
    confirmed at `walltime`, answered at `clock[0]` and run `hostname; nproc` — the facility routes of sweep 1
    (2026-12-12) and of 2026-12-13."""
    from hpc_bridge import binding, server
    from hpc_bridge.facility.mep import MEPFacility
    from hpc_bridge.profile import Profile
    from hpc_bridge.runner import CanaryResult
    from tests.fakes import MEP_UUID, FakeCatalog, fake_mep_entry
    from tests.support.runners import _FakeRunner, _Res
    from tests.test_mep_server import _Status

    entry = fake_mep_entry(defaults={"partition": "shared", "walltime": walltime, "init_blocks": 1})
    fac = MEPFacility.from_entry(entry, client_factory=lambda: _Status("online"))
    fac.max_idletime_s = None   # "the facility's idle window is unknown here": its stop bounds it by its walltime
    app = server.AppCtx(facility=fac, profile=Profile())
    answer = CanaryResult(ok=True, worker_host="c1", worker_python="3.13.12", worker_dill="0.3.9",
                          worker_job="22000001", worker_user="u1", answered_at=clock[0])
    runner = _FakeRunner(MEP_UUID, _Res(0, "c1\n1\n", ""), canary_result=answer)
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([entry]))
    monkeypatch.setattr(binding, "_facility_from_entry", lambda e, *, account, **_: app.facility)
    assert (await server._connect_facility(app, "globus1")).phase == "needs_account"
    assert (await server._ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    assert (await server._run_shell(app, "hostname; nproc")).phase == "complete"
    return app


# the worst cases count the 3 min a facility may bill past each walltime (the charge allowance)
@pytest.mark.parametrize(("unit", "worst", "walltime"), [("SU", 0.3, "00:15:00"),        # Anvil, 1 core: 13x
                                                         ("GPU-hours", 0.14, "00:05:00")])  # Delta, 1 GPU: 4.3x
async def test_a_facility_blocks_meter_counts_the_time_its_stop_left_once(monkeypatch, unit, worst, walltime):
    """Red on f0d38fd: the meter of a facility route read twice the block's walltime less the 11.5 s it had run —
    0.4968 SU on Anvil (bill 0.0383, worst case 0.25) and 0.1635 GPU-hours on Delta (bill 0.0378, worst case 0.09).
    The stop's session_spend already counts the block to the latest end the stop named (warmth._leave_block banks it),
    and the runner added that tail (its `left_bound_h`) a second time. Counted once, the figure is the block's walltime
    and the 3 min a facility may bill past it: an upper bound (the facility's idle window is unknown), never under the
    bill and never over the worst case."""
    from hpc_bridge import server

    clock = [100000.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    app = await _facility_block(monkeypatch, clock, walltime)
    clock[0] += 11.5                                     # the worker's first answer to the stop, as both sweeps read
    st = await server._stop_endpoint(app)
    assert st.status == "draining" and st.block_job_id == "22000001"
    r = _runs()
    wall_h = (int(walltime[3:5]) + 3) / 60               # its walltime and the charge allowance
    price = r.Price(unit=unit, worst=worst, node_hours=worst, nodes=1)   # 1 node × 1 core (or GPU): 1 unit an hour
    blk = r.Block(facility="anvil", route="facility", scheduler="slurm", job="22000001", price=price)
    meter = r._hpcb(r.Billed(), app, st, blk, True)
    assert meter == pytest.approx(wall_h, abs=1e-9), (meter, wall_h)
    assert meter <= worst


def test_the_reconciliation_says_where_the_meter_counted_the_block_from(tmp_path):
    """The meter starts at the block's job's start where hpc-bridge read it, else at its worker's first answer (the
    start-up before it then in the bill alone): the local detail and record say which (`Billed.meter_from`, read
    before a stop drops the shape)."""
    from hpc_bridge.context import Block as Held

    r = _runs()
    acct = r.parse_accounting("slurm", "77654321", SACCT_DONE)
    for held, said in ((Held(since=1.0, scheduler_start=1.0), "the job's start"),
                       (Held(since=1.0), "the worker's first answer"), (Held(), None)):
        app = types.SimpleNamespace(shapes={"compute": types.SimpleNamespace(block=held)})
        assert r.Billed().meter_from(app) == said
        o, led = _blocked(r, tmp_path, hpcb=0.03)
        o.later.meter_from = said
        o = r.settle(o, acct, "", led)
        assert o.raw["reconciliation"]["meter_from"] == said
        assert (f"hpc-bridge's meter 0.03 SU (counted from {said})" in o.detail) is (said is not None), o.detail
    assert r.Billed().meter_from(types.SimpleNamespace(shapes={})) is None


def test_the_allow_list_takes_the_runs_fields_strictly():
    p = _public()
    ok = _res("pass", reason=p.PASS_RUNS, spend=0.0312,
              evidence={"step": "accounting", "unit": "SU", "reconciled": True, "cpus": 1, "block": "up",
                        "release": "down", "teardown": "down", "meter": 0.0281, "gap": -0.0031})
    assert p.entry_problems(ok, "x") == []
    assert p.entry_problems(dict(ok, evidence=dict(ok["evidence"], reconciled="unknown")), "x") == []
    for kind in (p.OVER_BUDGET, p.OVER_MONTH, p.NO_ACCOUNT, p.NOT_CONFIGURED, p.COST_UNKNOWN, p.NO_GPU,
                 p.NODE_UNREACHED, f"{p.NODE_UNREACHED}; then release: not confirmed (draining)",
                 p.TERMS_DIFFER, p.QUEUED_TOO_LONG, p.CONNECTS_FIRST, p.RUNS_NO_ANSWER,
                 p.understated(0.25, 0.2511, "node-hours"), "runs: spend understated (worst 0.25 < bill 0.26 SU)",
                 p.bill_not_read(RuntimeError("x")), "runs: bill not read (TimeoutError)",
                 "runs: answered needs_account", "runs: command failed (rc 127)",
                 "runs: queued too long; then release: not confirmed (draining)",
                 f"{p.PASS_RUNS}; then release: error TimeoutError; then teardown: not confirmed (up)"):
        assert p.reason_ok(kind), kind
    assert p.understated(0.24999, 0.25001, "SU") == "runs: spend understated (worst 0.2499 < bill 0.2501 SU)"
    for bad_reason in ("runs: answered zqlocal", "runs: spend not reconciled (because zqlocal)",
                       "runs: ran a command; spend not reconciled (job 77654321 pending)",
                       "runs: spend understated", "runs: spend understated (worst 0.25 < bill 0.26 dollars)",
                       "runs: spend understated (worst 0.25 < bill 77654321 SU)",
                       "runs: bill not read (sacct: error on a123.anvil)",
                       "release: not confirmed (draining); then runs: over budget",
                       f"{p.PASS_RUNS}; then teardown: error X; then detach: error Y; then release: error Z"):
        assert not p.reason_ok(bad_reason), bad_reason
    bad = {
        "spend as text": dict(ok, spend="0.03"),
        "spend negative": dict(ok, spend=-0.01),
        "spend too precise": dict(ok, spend=0.031234),
        "spend huge": dict(ok, spend=123456.0),
        "spend a bool": dict(ok, spend=True),
        "spend nan": dict(ok, spend=float("nan")),
        "unit free": dict(ok, evidence={"unit": "SU (cis999111)"}),
        "reconciled int": dict(ok, evidence={"reconciled": 1}),
        "reconciled text": dict(ok, evidence={"reconciled": "yes"}),
        "a job id": dict(ok, evidence={"job": "77654321"}),
        "a hostname": dict(ok, evidence={"host": "a123.anvil.example"}),
        "cpus as text": dict(ok, evidence={"cpus": "1"}),
        "meter negative": dict(ok, evidence={"meter": -0.01}),
        "meter as text": dict(ok, evidence={"meter": "0.03"}),
        "gap too precise": dict(ok, evidence={"gap": -0.031234}),
        "gap nan": dict(ok, evidence={"gap": float("nan")}),
        "gap a bool": dict(ok, evidence={"gap": False}),
    }
    for what, entry in bad.items():
        assert p.entry_problems(entry, "x"), what


def test_the_status_page_says_what_a_runs_level_proved_and_when_the_cost_did_not_match():
    p = _public()
    ran = "started a small billed block, ran a command on a compute node"

    def page(evidence, reason=None, result="pass", spend=0.0312):
        doc = _fac("anvil", "Purdue Anvil", "Anvil", {"personal": {
            "connects": _res("pass", reason=LOGIN),
            "runs": _res(result, reason=reason or p.PASS_RUNS, spend=spend, evidence=evidence)}})
        return status.render_status([doc])

    assert (f"| your own endpoint over SSH | 2026-12-11 | ✓ runs | {ran}, and the scheduler's own record of its cost "
            "stayed within what hpc-bridge said it could cost (0.0312 SU) |") in page(
        {"unit": "SU", "reconciled": True, "meter": 0.0281, "gap": -0.0031})
    assert "its cost was not checked against the scheduler's own record (0.25 node-hours)" in page(
        {"unit": "node-hours", "reconciled": "unknown"}, p.runs_unknown("no accounting"), spend=0.25)
    failed = page({"unit": "SU", "reconciled": False}, p.understated(0.02, 0.03, "SU"), "failed")
    assert ("| ✕ runs failed | the check failed: the scheduler billed more than hpc-bridge said the block could cost "
            "(runs: spend understated (worst 0.02 < bill 0.03 SU)) |") in failed
    plain = page({"reconciled": 1, "unit": "zqlocal"})            # what this checkout does not know is never drawn
    assert "zqlocal" not in plain and "not checked against the scheduler's own record |" in plain
    # the tile lights two chevrons for a runs pass
    doc = _fac("anvil", "Purdue Anvil", "Anvil", {"personal": {"connects": _res("pass", reason=LOGIN),
                                                               "runs": _res("pass", reason=p.PASS_RUNS)}})
    assert _pills(status.render_tile([doc], TODAY))[0]["lit"] == 2


def test_the_seed_a_verification_goes_into_and_how_its_worker_is_named():
    from live import verification

    seed = verification.seed_file_for("anvil", REPO / "src" / "hpc_bridge" / "catalog" / "seed")
    assert seed.name == "anvil.yaml"
    from hpc_bridge.runner import CanaryResult

    label = verification.worker_label(CanaryResult(ok=True, worker_python="3.13.12", worker_dill="0.3.9",
                                                   worker_parsl="2026.11.30", worker_gce="4.18.0",
                                                   worker_host="a014"))
    assert label == "py3.13.12 dill0.3.9 parsl2026.11.30 gce4.18.0 on a014"
    assert verification.worker_label(None) is None


# -------------------------------------------------------------------- run_runs on one route, with hpc-bridge faked


class _App:
    """An app the fakes bind (weak-referenceable, unlike a SimpleNamespace)."""

    def __init__(self) -> None:
        self.session_facilities: dict = {}
        self.shapes: dict = {}
        self.left_blocks: list = []


EGRESS_DIRECT = "HPCB_EGRESS_ENV=unset\nHPCB_EGRESS_DIRECT_HTTP=404\nHPCB_EGRESS_DIRECT_RC=0\n"
EGRESS_PROXY = ("HPCB_EGRESS_ENV=unset\nHPCB_EGRESS_DIRECT_HTTP=000\nHPCB_EGRESS_DIRECT_RC=28\n"
                "HPCB_EGRESS_PROXY_HTTP=404\nHPCB_EGRESS_PROXY_RC=0\n")
STARTED = 1765445600.0   # when the scheduler started the block's job, in the looks below


def _node(*, up=False, **over):
    """One look at a personal route's block (runs.NodeSeen): up, its first answer came 14 s after its job began; else
    its job waits in the queue."""
    from live import runs

    base = {"up": up, "running": up, "stuck": False, "submitted": True, "words": "" if up else "The job is queued.",
            "job_began": STARTED if up else None, "answered": STARTED + 14 if up else None}
    return runs.NodeSeen(**{**base, **over})


class _FakeBilled:
    """runs.Billed's methods answered as a facility would: `up_after` polls before the block is up (None: never),
    `stop_status` the release's answer; every call recorded, and every billed one checked against the approval."""

    def __init__(self, *, kind="personal", up_after=0, stop_status=None, job="77654321", hang=None,
                 sacct=SACCT_DONE, hpcb=0.03, terms=None, partition=PARTITION_NO_WEIGHTS, per_unit=None,
                 looks=None, egress=EGRESS_DIRECT, proxy=None):
        self.kind, self.up_after, self.job, self.hang, self.sacct, self.hpcb = kind, up_after, job, hang, sacct, hpcb
        self.is_up = False
        self.looks = list(looks or [])   # what the block's driver says of it, a poll at a time (`_node`; the last stays)
        self.egress, self.proxy = egress, proxy
        self.partition = partition   # what `scontrol show partition <p> -o` answers
        self.per = per_unit          # the registry's billing units per allocation unit (Billed.per_unit; None: none)
        self.stop_status = stop_status or ("draining" if kind == "facility" else "down")
        self.calls: list[tuple] = []
        self.terms_answer = terms or _terms()
        self.unapproved: list[str] = []

    def new_app(self):
        return _App()

    def forget_config(self, host):
        pass

    def canary(self, app):
        return None

    def compute_canary(self, app):
        from hpc_bridge.runner import CanaryResult

        return CanaryResult(ok=True, worker_python="3.12.1", worker_gce="4.18.0", worker_host="a123.anvil.example")

    async def connect(self, app, facility, **kw):
        self.calls.append(("connect", facility))
        return types.SimpleNamespace(phase="needs_account", notice="up")

    async def terms(self, app, **kw):
        self.calls.append(("terms", kw))
        return types.SimpleNamespace(status="needs_confirmation", block=self.terms_answer, notice="confirm?",
                                     block_job_id=None)

    async def start_block(self, app, **kw):
        from live import runs

        if runs.approved(app) is None:
            self.unapproved.append("start_block")
        self.calls.append(("start_block", kw))
        if self.hang == "block":
            await asyncio.Event().wait()
        if self.up_after is None or self.up_after > 0:
            if self.up_after:
                self.up_after -= 1
            return types.SimpleNamespace(status="provisioning", block_job_id=self.job if self.kind == "personal"
                                         else None, notice="queued")
        self.is_up = True
        return types.SimpleNamespace(status="up", block_job_id=self.job, notice="up")

    def node_block(self, app):
        """A personal route's block is a job of hpc-bridge's own, with a driver; a facility endpoint's has none."""
        if self.kind == "facility":
            return None
        if self.looks:
            return self.looks.pop(0) if len(self.looks) > 1 else self.looks[0]
        return _node(up=self.is_up)

    def exchange_url(self, app):
        return "https://exchange.academy-agents.org/v1"

    def node_proxy(self, app):
        return self.proxy

    async def run_compute(self, app, command):
        from live import runs

        if runs.approved(app) is None:
            self.unapproved.append("run_compute")
        if "HPCB_EGRESS" in command:
            self.calls.append(("egress", command))
            return types.SimpleNamespace(phase="complete", exit_code=0, stdout=self.egress, stderr_snippet="",
                                         notice=None)
        self.calls.append(("run_compute", command))
        if self.hang == "command":
            raise KeyboardInterrupt
        return types.SimpleNamespace(phase="complete", exit_code=0, stdout="a123.anvil.example\n1\n",
                                     stderr_snippet="", notice=None)

    async def run_shell(self, app, command):
        self.calls.append(("login", command))
        out = self.partition if "scontrol show partition" in command else self.sacct
        return types.SimpleNamespace(phase="complete", exit_code=0, stdout=out, stderr_snippet="", notice=None)

    async def stop(self, app):
        self.calls.append(("stop",))
        return types.SimpleNamespace(status=self.stop_status, block_job_id=self.job, notice="released",
                                     spend_stopped=self.stop_status == "down")

    def session_spend(self, app, st):
        return self.hpcb, "node-hours"

    def left_end_named(self, app, job):
        return True

    def meter_from(self, app):
        return "the job's start"

    def per_unit(self, app, terms, unit):
        return self.per

    def gpu_weight(self, app, queue):
        return None

    def shape(self, app, queue):
        return None

    async def fingerprint(self, uuid):
        self.calls.append(("fingerprint", uuid))
        return {"endpoint_version": "4.21.0", "python_version": "3.13.15", "template_sha256": "a" * 64,
                "config_sha256": "b" * 64}

    async def teardown(self, app):
        self.calls.append(("teardown",))
        return types.SimpleNamespace(status="down", notice="")


def _target(kind="personal", facility="anvil"):
    if kind == "facility":
        return connects.Target(facility, "facility", "facility", connect_as=facility, entry=object(), scheduler="slurm")
    return connects.Target(facility, "personal", "personal", connect_as=f"{facility}-personal", entry=object(),
                           host="h", endpoint_name=f"hpc-bridge-live-{facility}-personal", scheduler="slurm")


def _go(api, kind="personal", *, tmp, cfg=None, ledger=None, later=False, quiet=True, cancel_after=None, now=None,
        facility="anvil", partition="shared", waits=None):
    """One route at the runs level. `waits` (a list) gives it a clock of its own: each wait is instant, is kept there,
    and moves the clock."""
    r = _runs()
    ask = r.Ask(account="cis999111", cfg=cfg or _cfg(), partition=partition, send_walltime=False, gpu_ok=False,
                later=later, registry="anvil" if kind == "facility" else None,
                mep_uuid="0e0e0e0e-0000-4000-8000-000000000000" if kind == "facility" else None)
    ctx = r.Ctx(ledger=ledger or _ledger(tmp), sweep="2026-12-11T09:30:00Z", now=now or (lambda: NOW))
    said: list[str] = []

    async def sleep(s):
        if waits is not None:
            waits.append(s)
        await asyncio.sleep(0)

    async def go():
        task = asyncio.create_task(r.run_runs(api, _target(kind, facility), ask, ctx, sleep=sleep, out=said.append,
                                              clock=time.monotonic if waits is None else lambda: sum(waits)))
        if cancel_after is not None:
            await asyncio.sleep(cancel_after)
            task.cancel()
        return await task

    o = _no_escape(lambda: asyncio.run(asyncio.wait_for(go(), 10)))
    return o, ctx, said


def test_a_personal_route_runs_one_block_releases_it_and_reconciles_over_its_login_node(tmp_path):
    r, p = _runs(), _public()
    api = _FakeBilled()
    o, ctx, _said = _go(api, tmp=tmp_path)
    names = [c[0] for c in api.calls]
    # its command, then the probe of the exchange's address from its node; the accounting, then (an SU bill on Slurm)
    # the partition's billing weights, both over its login node
    assert names == ["connect", "terms", "start_block", "run_compute", "egress", "stop", "login", "login", "teardown"]
    assert api.calls[3][1] == r.COMMAND == "hostname; nproc" and not api.unapproved
    assert "sacct" in api.calls[6][1] and "-j 77654321" in api.calls[6][1]
    assert api.calls[7][1].startswith("scontrol show partition shared -o")
    assert (o.result, o.reason, o.spend) == ("pass", p.PASS_RUNS, 0.03)
    assert o.evidence["reconciled"] is True and o.evidence["unit"] == "SU" and o.evidence["cpus"] == 1
    assert ctx.ledger.month_total("anvil", "2026-12", "SU") == pytest.approx(0.03)
    assert r.approved(api) is None and o.verify is None and o.later is None
    assert "a123.anvil.example" in json.dumps(o.raw)            # the raw output: the local log's alone


# -- a personal route's block is a job of hpc-bridge's own, reached over the Academy exchange


def test_a_personal_blocks_result_says_what_its_node_did(tmp_path):
    """Gate D's three questions, answered on every runs sweep of a personal route: did its node reach the exchange and
    by which path, how long from its job's start to its first answer, and did the stop end the job, by the
    scheduler's own record. Local only: the public result holds none of it."""
    p = _public()
    api = _FakeBilled()
    o, _ctx, _said = _go(api, tmp=tmp_path)
    assert (o.result, o.reason) == ("pass", p.PASS_RUNS)
    assert (o.node["reached"], o.node["path"], o.node["start_s"], o.node["start_from"]) == (
        True, "direct", 14.0, "the scheduler's start")
    assert (o.node["stopped"], o.node["confirmed"], o.node["why"]) == (True, True, "")
    [line] = [n for n in o.notes if "Academy exchange" in n]
    assert line.startswith("anvil (personal): ") and "directly" in line and "14 s after its job began" in line
    assert "77654321" not in line and "a123" not in line
    assert not {"node", "reached", "path", "start_s"} & set(o.evidence)
    record = {"result": o.result, "on": "2026-12-11", "sweep": "2026-12-11T09:30:00Z", "reason": o.reason,
              "spend": o.spend, "evidence": o.evidence}
    assert "exchange" not in json.dumps(record)
    # through the registry's node_proxy, where the node has no direct way out
    api = _FakeBilled(egress=EGRESS_PROXY, proxy="http://proxy.example:3128")
    o, _ctx, _said = _go(api, tmp=tmp_path)
    assert (o.node["reached"], o.node["path"], o.node["direct_ok"]) == (True, "node_proxy", False)
    assert any("node_proxy" in n for n in o.notes) and not any("proxy.example" in n for n in o.notes)
    # a proxy that the job's own environment sets comes before the registry's (counterpart._exchange_env)
    env = EGRESS_PROXY.replace("ENV=unset", "ENV=set") + "HPCB_EGRESS_AS_IS_RC=0\n"
    o, _ctx, _said = _go(_FakeBilled(egress=env, proxy="http://proxy.example:3128"), tmp=tmp_path)
    assert o.node["path"] == "environment"


def test_a_personal_blocks_start_is_read_from_the_accounting_where_the_scheduler_was_not_asked_in_time(tmp_path,
                                                                                                       monkeypatch):
    """hpc-bridge stops asking the scheduler once the node answers, so a quick start may leave no reading of when the
    job began. Its accounting then bounds it: the job ran 108 s, and ended no earlier than its stop was asked."""
    r = _runs()
    monkeypatch.setattr(r, "_wall", lambda: STARTED + 100)          # the stop is asked 80 s after the first answer
    looks = [_node(up=True, job_began=None, answered=STARTED + 20)]
    o, _ctx, _said = _go(_FakeBilled(looks=looks), tmp=tmp_path)
    assert (o.node["start_s"], o.node["start_from"]) == (28.0, "at most, by the accounting")
    assert any("at most 28 s after its job began" in n for n in o.notes)
    # and where the accounting was not read either, it is not known: never a guess
    o, _ctx, _said = _go(_FakeBilled(looks=looks, stop_status="draining"), tmp=tmp_path)
    assert o.node["start_s"] is None and (o.node["stopped"], o.node["confirmed"]) == (False, False)
    assert any("its stop was not confirmed" in n for n in o.notes)


def test_a_personal_node_that_never_reaches_the_exchange_is_stopped_at_once_and_fails(monkeypatch, tmp_path):
    """A job that runs and whose node program is not on the exchange bills, and can be given no command. hpc-bridge's
    status stays `provisioning`: the runner stops it on that word, never at the end of the queue budget, and never
    calls it a long queue."""
    r, p = _runs(), _public()
    words = "The block's job 77654321 has run for 3 min and bills, and its node program never reached the exchange."
    api = _FakeBilled(up_after=None, looks=[_node(), _node(running=True, job_began=STARTED),
                                            _node(running=True, stuck=True, job_began=STARTED, words=words)])
    waits: list[float] = []
    o, _ctx, _said = _go(api, tmp=tmp_path, waits=waits)
    names = [c[0] for c in api.calls]
    assert names.count("start_block") == 3 and "run_compute" not in names and "egress" not in names
    # the queue is asked now and then; a job that runs, often: its first answer is timed by the polls
    assert waits[:2] == [r.QUEUE_POLL_S, r.NODE_POLL_S] and r.NODE_POLL_S < r.QUEUE_POLL_S
    assert names[names.index("stop"):] == ["stop", "login", "login", "teardown"]     # stopped, and its bill read
    assert (o.result, o.reason, o.step) == ("failed", p.NODE_UNREACHED, "block") and p.reason_ok(o.reason)
    assert words in o.detail and "77654321" not in o.reason
    assert (o.node["reached"], o.node["path"], o.node["start_s"]) == (False, None, None)
    assert (o.node["stopped"], o.node["confirmed"]) == (True, True)
    assert any("did not reach the Academy exchange" in n for n in o.notes)


def test_a_personal_block_whose_job_cannot_be_submitted_is_given_up_after_a_few_looks(tmp_path):
    """Its job has not been submitted and nothing bills; each poll tries the submit again. A few, then it fails with
    hpc-bridge's words, where the queue budget would have been waited out."""
    r, p = _runs(), _public()
    words = "The block's job has not been submitted: the job directory could not be written. Nothing bills yet."
    api = _FakeBilled(up_after=None, job=None, looks=[_node(stuck=True, submitted=False, words=words)])
    waits: list[float] = []
    o, _ctx, _said = _go(api, tmp=tmp_path, waits=waits)
    assert [c[0] for c in api.calls].count("start_block") == r.UNSUBMITTED_LOOKS == 3
    assert (o.result, o.reason, o.step) == ("failed", p.runs_answered("provisioning"), "block")
    assert words in o.detail and o.node["reached"] is None
    # one that is submitted at the second look goes on
    api = _FakeBilled(up_after=2, looks=[_node(stuck=True, submitted=False), _node(), _node(up=True)])
    o, _ctx, _said = _go(api, tmp=tmp_path, waits=[])
    assert o.result == "pass" and o.node["reached"] is True


def test_a_personal_job_that_starts_at_the_end_of_the_queue_budget_is_waited_for(tmp_path):
    """The queue budget is for the queue: a job that runs has left it, and its node program gets NODE_START_S to
    answer. Stopped as `queued too long` it would have billed for nothing, and its reason would have been untrue."""
    r, p = _runs(), _public()
    running = _node(running=True, job_began=STARTED)
    api = _FakeBilled(up_after=3, looks=[_node(), running, running, _node(up=True)])
    waits: list[float] = []
    o, _ctx, _said = _go(api, tmp=tmp_path, cfg=_cfg(queue_wait_min=0.5), waits=waits)
    assert (o.result, o.reason) == ("pass", p.PASS_RUNS) and waits[:3] == [30, r.NODE_POLL_S, r.NODE_POLL_S]
    # it does not wait for ever: a node program that never answers, and that hpc-bridge says nothing of
    api = _FakeBilled(up_after=None, looks=[_node(), running])
    waits = []
    o, _ctx, _said = _go(api, tmp=tmp_path, cfg=_cfg(queue_wait_min=0.5), waits=waits)
    assert (o.result, o.reason, o.step) == ("failed", p.RUNS_NO_ANSWER, "block")
    assert r.NODE_START_S <= sum(waits) <= r.NODE_START_S + 60 and o.node["reached"] is None
    assert any("not known" in n for n in o.notes)


def test_a_facility_endpoints_block_has_no_node_of_ours_to_speak_of(tmp_path):
    """A facility endpoint's block is Globus Compute's: no probe on it, no word on the exchange, the queue polled as
    ever."""
    api = _FakeBilled(kind="facility", job="77123456", up_after=1)
    waits: list[float] = []
    o, _ctx, _said = _go(api, "facility", tmp=tmp_path, waits=waits)
    assert o.result == "pass" and o.node is None and waits == [_runs().QUEUE_POLL_S]
    assert "egress" not in [c[0] for c in api.calls] and not any("exchange" in n for n in o.notes)


def test_a_probe_that_fails_never_fails_a_personal_block(tmp_path):
    class NoCurl(_FakeBilled):
        async def run_compute(self, app, command):
            if "HPCB_EGRESS" in command:
                raise RuntimeError("the node said something odd")
            return await super().run_compute(app, command)

    o, _ctx, _said = _go(NoCurl(), tmp=tmp_path)
    assert (o.result, o.reason) == ("pass", _public().PASS_RUNS)
    assert o.node["reached"] is True and o.node["path"] is None and "RuntimeError" in json.dumps(o.raw)


def _real_block(tmp, monkeypatch, on_poll):
    """hpc-bridge's own block behind the runner: a personal route on a fake Slurm, its block the product's node job over
    a stand-in exchange. Only the connect and the teardown are answered here. `on_poll(world, job, n)`: what the facility
    does between the runner's polls. Returns the world, and a call that runs the route."""
    from hpc_bridge import bring_up
    from tests import test_batch_phase2a as phase2a
    from tests.fake_sched import FakeSched
    from tests.support import node_block

    r = _runs()
    node_block.quick(monkeypatch, tmp)
    node_block.own_home()
    w = phase2a._app(tmp, FakeSched(tmp / "sched", user="u")).test_world
    w.app.facility.config_template = lambda profile: ("", {
        "partition": "main", "walltime": "01:00:00", "nodes_per_block": 1, "max_workers_per_node": 1})
    curl = w.stubs / "curl"          # the node's probe of the exchange's address: any status is an answer
    curl.write_text("#!/bin/sh\nexit 0\n")
    curl.chmod(0o755)
    monkeypatch.setenv("PATH", f"{w.stubs}{os.pathsep}{os.environ['PATH']}")
    for name in ("https_proxy", "http_proxy", "all_proxy"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.upper(), raising=False)

    class Api(r.Billed):
        def new_app(self):
            return w.app

        async def connect(self, app, facility, **kw):
            await bring_up._ensure_endpoint_up(app, shape="login")
            return types.SimpleNamespace(phase="needs_account", notice="up")

        async def teardown(self, app):
            return types.SimpleNamespace(status="down", notice="")

    polls: list[float] = []

    async def sleep(s):
        polls.append(s)
        jobs = list(w.sched.load()["jobs"])
        on_poll(w, jobs[0] if jobs else None, len(polls))
        await asyncio.sleep(0.05)

    def go():
        ask = r.Ask(account="cis999111", cfg=_cfg("0.5 node-hours", partition="main", cores=None), partition="main",
                    send_walltime=True, gpu_ok=False)
        ctx = r.Ctx(ledger=_ledger(tmp), sweep="2026-12-11T09:30:00Z", now=lambda: NOW)
        said: list[str] = []
        o = _no_escape(lambda: asyncio.run(asyncio.wait_for(
            r.run_runs(Api(), _target(), ask, ctx, sleep=sleep, out=said.append), 60)))
        return o, said, polls

    return w, go


@pytest.mark.slow
def test_the_runner_on_hpc_bridges_own_block_from_the_yes_to_the_schedulers_bill(tmp_path, monkeypatch):
    """The whole route with nothing of the block faked: what the runner reads of it (`Billed.node_block`) is what the
    product's driver says. One job, one command and the probe on its node, one cancel by its id."""
    r, p = _runs(), _public()

    def facility(w, job, n):
        if job is not None and n >= 2 and w.sched.job(job)["state"] == "PENDING":
            w.exchange.start(w, hosts=("a001",), native=job)

    w, go = _real_block(tmp_path, monkeypatch, facility)
    o, said, polls = go()
    assert (o.result, o.reason) == ("pass", p.PASS_RUNS), (o.reason, o.detail, o.raw)
    [job] = w.sched.load()["jobs"]
    assert w.sched.job(job)["state"] == "CANCELLED"
    assert (o.node["reached"], o.node["path"], o.node["stopped"], o.node["confirmed"]) == (True, "direct", True, True)
    assert o.node["host"] and o.node["start_s"] is not None and o.node["start_s"] < 60
    assert polls[0] == r.QUEUE_POLL_S                                   # it was queued, and polled as a queued job
    assert any(f"{r.JOB_SAID} {job}" in line for line in said)          # said at once, with how to end it by hand
    assert o.evidence["reconciled"] is True and job not in json.dumps([o.reason, o.evidence])


@pytest.mark.slow
def test_the_runner_stops_hpc_bridges_own_block_when_its_node_never_reaches_the_exchange(tmp_path, monkeypatch):
    """The same with a node that has no way out: its job runs, and nothing of it reaches the exchange. The product's
    driver says so once the job has run UNHEARD_S, and the runner stops the job on that word."""
    from hpc_bridge import counterpart_driver

    r, p = _runs(), _public()

    def facility(w, job, n):
        if job is not None and w.sched.job(job)["state"] == "PENDING":
            w.sched.set(job, state="RUNNING", reason="", start_time=w.clock.t)
        elif job is not None:
            w.sched.set(job, elapsed=counterpart_driver.UNHEARD_S + 60, billing=1)

    w, go = _real_block(tmp_path, monkeypatch, facility)
    o, _said, polls = go()
    assert (o.result, o.reason, o.step) == ("failed", p.NODE_UNREACHED, "block"), (o.reason, o.detail, o.raw)
    [job] = w.sched.load()["jobs"]
    assert w.sched.job(job)["state"] == "CANCELLED" and r.NODE_POLL_S in polls
    assert (o.node["reached"], o.node["ran"], o.node["submitted"]) == (False, True, True)
    assert (o.node["stopped"], o.node["confirmed"]) == (True, True)


def test_a_route_refused_by_its_budget_never_starts_a_block(tmp_path):
    p = _public()
    for cfg, ledger, kind in ((_cfg("0.2 SU"), None, p.OVER_BUDGET),
                              (_cfg("0.5 SU"), "full", p.OVER_MONTH)):
        led = _ledger(tmp_path)
        if ledger:
            led.settle(led.reserve(facility="anvil", route="facility", sweep="2026-12-01T09:00:00Z", month="2026-12",
                                   unit="SU", worst=19.9), 19.9)
        api = _FakeBilled()
        o, ctx, _said = _go(api, tmp=tmp_path, cfg=cfg, ledger=led)
        assert (o.result, o.reason) == ("skipped", kind)
        assert [c[0] for c in api.calls] == ["connect", "terms", "teardown"]      # asked, refused, torn down
        assert len(ctx.ledger.entries()) == (1 if ledger else 0)              # nothing reserved
    api = _FakeBilled(terms=_terms(account="zzproj42"))
    o, _ctx, _said = _go(api, tmp=tmp_path)
    assert (o.result, o.reason) == ("skipped", p.TERMS_DIFFER) and "start_block" not in [c[0] for c in api.calls]


def test_a_block_queued_too_long_is_cancelled_by_its_job_id_where_hpc_bridge_can(monkeypatch, tmp_path):
    r, p = _runs(), _public()
    monkeypatch.setattr(r, "QUEUE_POLL_S", 0)
    # a personal route: hpc-bridge's stop cancels the queued job by its id (its release); the run is skipped
    api = _FakeBilled(up_after=None)
    o, ctx, _said = _go(api, tmp=tmp_path, cfg=_cfg(queue_wait_min=0))
    # queued past its budget: stopped (hpc-bridge's release cancels it by its job id), its record (and its partition's
    # billing weights) read, torn down
    assert [c[0] for c in api.calls] == ["connect", "terms", "start_block", "stop", "login", "login", "teardown"]
    assert (o.result, o.reason) == ("skipped", p.QUEUED_TOO_LONG) and not o.warnings
    assert "77654321" in o.detail                                     # the job, in the local detail
    assert ctx.ledger.month_total("anvil", "2026-12", "SU") == pytest.approx(0.03)   # what the scheduler recorded
    # a facility route: nothing here can cancel it; the maintainer is told the job and the command, by its id
    api = _FakeBilled(kind="facility", up_after=None, job="77123456")
    o, _ctx, _said = _go(api, "facility", tmp=tmp_path, cfg=_cfg(queue_wait_min=0))
    assert (o.result, o.reason) == ("skipped", p.QUEUED_TOO_LONG)
    assert any("77123456" in w and "scancel 77123456" in w for w in o.warnings), o.warnings


def test_a_block_queued_too_long_whose_release_is_not_confirmed_is_a_failure(monkeypatch, tmp_path):
    """Review finding 3: queued past its budget and its stop not confirmed, the block may still start and bill — a
    failure (the vault's Stage 2, step 6), never a skip; its job id and cancel command in the warning."""
    r, p = _runs(), _public()
    monkeypatch.setattr(r, "QUEUE_POLL_S", 0)
    api = _FakeBilled(up_after=None, stop_status="draining")
    o, ctx, _said = _go(api, tmp=tmp_path, cfg=_cfg(queue_wait_min=0))
    assert o.result == "failed" and o.reason == f"{p.QUEUED_TOO_LONG}; then release: not confirmed (draining)"
    assert p.reason_ok(o.reason) and not o.interrupted
    assert any("77654321" in w and "scancel 77654321" in w for w in o.warnings), o.warnings
    assert "login" not in [c[0] for c in api.calls] and api.calls[-1][0] == "teardown"
    assert ctx.ledger.month_total("anvil", "2026-12", "SU") == 0.25        # it may bill: its worst case stays


def test_each_block_is_checked_and_booked_in_the_month_it_starts_in(tmp_path):
    """Review finding 2: a sweep that crosses midnight UTC into a new month books the later block in that month, and
    checks it against that month — a full December never holds up a January block."""
    p = _public()
    led = _ledger(tmp_path)
    led.settle(led.reserve(facility="anvil", route="facility", sweep="2026-12-01T09:00:00Z", month="2026-12",
                           unit="SU", worst=19.9), 19.9)
    december = dt.datetime(2026, 12, 31, 23, 59, 30, tzinfo=dt.UTC)
    o, _ctx, _said = _go(_FakeBilled(), tmp=tmp_path, ledger=led, now=lambda: december)
    assert (o.result, o.reason) == ("skipped", p.OVER_MONTH)              # 19.9 + 0.25 over December's 20
    january = dt.datetime(2027, 1, 1, 0, 0, 30, tzinfo=dt.UTC)
    o, _ctx, _said = _go(_FakeBilled(), tmp=tmp_path, ledger=led, now=lambda: january)
    assert (o.result, o.reason) == ("pass", p.PASS_RUNS)
    assert [(e["month"], e["spend"]) for e in led.entries()] == [("2026-12", 19.9), ("2027-01", 0.03)]


def test_an_error_reading_the_bill_fails_the_route_and_its_teardown_still_runs(tmp_path):
    """Review finding 6: an error (not a Ctrl-C) in the personal route's accounting read fails the route, `runs: bill
    not read (<class>)`, the ledger keeping its worst case — and the teardown always runs."""
    p = _public()

    class Odd(_FakeBilled):
        async def run_shell(self, app, command):
            self.calls.append(("login", command))
            raise RuntimeError("the login worker said something odd on a123.anvil.example")

    api = Odd()
    o, ctx, _said = _go(api, tmp=tmp_path)
    assert [c[0] for c in api.calls][-2:] == ["login", "teardown"]
    assert (o.result, o.reason) == ("failed", "runs: bill not read (RuntimeError)") and p.reason_ok(o.reason)
    assert o.evidence["reconciled"] == "unknown" and o.spend == 0.25
    assert ctx.ledger.month_total("anvil", "2026-12", "SU") == 0.25        # its worst case kept
    assert "a123.anvil" not in o.reason and "RuntimeError" in json.dumps(o.raw)


def test_a_ledger_that_cannot_be_saved_at_settlement_is_said_and_stops_nothing(tmp_path):
    """Review finding 6: a failed save when a block is settled is reported, and the route's result and teardown (and
    the sweep's other routes) go on."""
    r, p = _runs(), _public()

    class Full(r.Ledger):
        def settle(self, entry, spend):
            raise OSError("no space left on device")

    api = _FakeBilled()
    o, _ctx, _said = _go(api, tmp=tmp_path, ledger=Full(tmp_path / "spend.json"))
    assert api.calls[-1][0] == "teardown"
    assert (o.result, o.reason, o.spend) == ("pass", p.PASS_RUNS, 0.03)
    assert any("spend ledger could not be saved" in w for w in o.warnings), o.warnings


def test_ctrl_c_mid_block_stops_it_and_says_what_may_still_bill(tmp_path):
    p = _public()
    # cancelled while the block waits in the queue (a personal route whose stop is not confirmed)
    api = _FakeBilled(hang="block", stop_status="draining")
    o, ctx, _said = _go(api, tmp=tmp_path, cancel_after=0.05)
    # the stop asked again while it is not confirmed (STOP_TRIES), never the accounting of a block that may still bill
    assert [c[0] for c in api.calls] == ["connect", "terms", "start_block"] + ["stop"] * _runs().STOP_TRIES + [
        "teardown"]
    assert o.interrupted and o.result == "skipped" and o.reason.startswith(p.INTERRUPTED)
    assert any("77654321" in w and "scancel 77654321" in w for w in o.warnings), o.warnings
    assert ctx.ledger.month_total("anvil", "2026-12", "SU") == 0.25        # counted at its worst: not known
    # a KeyboardInterrupt during the command on a facility route: stopped (drains), detached, and named
    api = _FakeBilled(kind="facility", hang="command", job="77123456")
    o, _ctx, _said = _go(api, "facility", tmp=tmp_path)
    assert [c[0] for c in api.calls][-2:] == ["stop", "teardown"] and o.interrupted
    assert any("77123456" in w and "scancel 77123456" in w for w in o.warnings), o.warnings


def test_a_facility_route_defers_its_reconciliation_and_records_a_verification_block_on_a_pass(tmp_path):
    r, p = _runs(), _public()
    api = _FakeBilled(kind="facility", job="77123456", hpcb=0.05)
    o, ctx, _said = _go(api, "facility", tmp=tmp_path, later=True)
    assert [c[0] for c in api.calls] == ["connect", "terms", "fingerprint", "start_block", "run_compute", "stop",
                                         "fingerprint", "teardown"]
    assert o.later is not None and o.later.job == "77123456"            # read later, over the personal route
    assert o.verify["endpoint_version"] == "4.21.0" and o.verify["worker"].endswith("on a123.anvil.example")
    assert any("77123456" in n for n in o.notes)                        # it drains: named, with its cancel
    # the facility's metadata moved during the run: no verification block
    moved = _FakeBilled(kind="facility", job="77123456")
    seen = iter(["4.21.0", "4.22.0"])

    async def fp(uuid):
        return {"endpoint_version": next(seen)}

    moved.fingerprint = fp
    o2, _ctx, _said = _go(moved, "facility", tmp=tmp_path, later=True)
    assert o2.verify is None and any("changed" in n for n in o2.notes)
    # read over the personal route: settled (its partition's billing weights read there too)
    sacct = "77123456|COMPLETED|180|1|billing=1,cpu=1,node=1\nHPCB_SACCT_RC=0\n"
    per = _FakeBilled(sacct=sacct, partition=PARTITION_ANVIL)
    done, warnings, interrupted = asyncio.run(r.reconcile_later(per, _target(), [o], ctx,
                                                                sleep=lambda s: asyncio.sleep(0), out=lambda s: None))
    assert [c[0] for c in per.calls] == ["connect", "login", "login", "teardown"]
    assert "-j 77123456" in per.calls[1][1] and "scontrol show partition shared" in per.calls[2][1]
    assert not warnings and not interrupted
    assert (done[0].result, done[0].reason, done[0].spend) == ("pass", p.PASS_RUNS, 0.05)


# -------------------------------------------------------------------- a runs sweep, end to end


RUNS_MANIFEST = """
facilities:
  - {id: anvil, name: Purdue Anvil, short: Anvil, org: Purdue, registry: anvil,
     routes: {facility: globus, personal: key}, levels: [connects, runs],
     needs: {facility: A project to charge and your Globus login, personal: A project to charge and an SSH key}}
"""
RUNS_LOCAL = """
facilities:
  anvil:
    accounts: {facility: cis999111, personal: cis999111}
    runs:
      facility: {partition: shared, cores: 1, cap: 0.5 SU}
      personal: {partition: shared, cores: 1, cap: 0.5 SU}
"""
RUNS_SECRETS = ("cis999111", "77123456", "77654321", "a123.anvil", "zqremote", "zqlocal")


class _RunsHpcb(_Hpcb):
    """hpc-bridge answered for a runs sweep on Anvil: a block that queues one poll, then runs; the facility's stop
    drains (its block bills until an idle release hpc-bridge names), the personal one cancels; sacct by job id."""

    def __init__(self) -> None:
        super().__init__()
        self.queued = {"anvil": 1, "anvil-personal": 1}
        self.jobs = {"anvil": "77123456", "anvil-personal": "77654321"}
        self.sacct = {"77123456": "77123456|COMPLETED|180|1|billing=1,cpu=1,mem=1896M,node=1",
                      "77654321": "77654321|COMPLETED|108|1|billing=1,cpu=1,mem=1896M,node=1"}
        self.running = {"77654321": 1}            # the personal block is still leaving the queue at the first read
        # the session's spend on each stop's answer: the facility's counts its block to the end the stop named (its
        # 2 minutes of idle release, banked by the stop: warmth._leave_block), as hpc-bridge's own does
        self.spend = {"anvil": 0.02 + 120 / 3600, "anvil-personal": 0.03}

    async def connect(self, app, facility, ssh_host=None, details=None, route=None):
        app._fake_route = facility
        return await super().connect(app, facility, ssh_host, details, route)

    async def ensure(self, app, shape="default", partition=None, confirm_spend=False, account=None, cores=None,
                     memory_gb=None, gpus=None, nodes=None, whole_node=None, *, walltime=None, **kw):
        from hpc_bridge.models import BlockTerms, EndpointStatus
        from hpc_bridge.runner import CanaryResult

        route = app._fake_route
        self.calls.append(("ensure", route, confirm_spend, {"partition": partition, "account": account,
                                                             "cores": cores, "walltime": walltime}))
        if not confirm_spend:
            unit = "SU" if route == "anvil-personal" else "billing units"
            return EndpointStatus(status="needs_confirmation", block_state="cold", block=BlockTerms(
                queue=partition, queue_source="this_call", account=account, account_source="this_call", nodes=1,
                walltime=walltime or "00:15:00", max_node_hours=0.25, whole_node=False, cores_per_node=cores,
                memory_default=True, max_charge=0.25 * (cores or 1), charge_unit=unit), notice="confirm the spend")
        if self.queued[route]:
            self.queued[route] -= 1
            return EndpointStatus(status="provisioning", block_state="provisioning", notice="queued (zqremote)",
                                  block_job_id=self.jobs[route] if route == "anvil-personal" else None)
        app.shapes["compute"] = types.SimpleNamespace(last_canary=CanaryResult(
            ok=True, worker_python="3.12.1", worker_dill="0.3.9", worker_parsl="2026.11.30", worker_gce="4.18.0",
            worker_host="a123.anvil.example"))
        return EndpointStatus(status="up", block_state="warm", block_job_id=self.jobs[route], notice="block up")

    async def run_shell(self, app, command, session_id="default", shape="default", **kw):
        from hpc_bridge.models import ShellOutcome

        if shape == "compute":
            self.calls.append(("run_shell", command, shape, kw))
            return ShellOutcome(phase="complete", exit_code=0, stdout="a123.anvil.example\n1\n", block_state="warm")
        if "scontrol show partition" in command:
            self.calls.append(("run_shell", command, shape, kw))
            return ShellOutcome(phase="complete", exit_code=0, stdout=PARTITION_ANVIL, block_state="warm")
        if "sacct" in command:
            self.calls.append(("run_shell", command, shape, kw))
            job = re.search(r"-j (\S+)", command)[1]
            if self.running.get(job):
                self.running[job] -= 1
                return ShellOutcome(phase="complete", exit_code=0, block_state="warm",
                                    stdout=f"{job}|RUNNING|60|1|billing=1,node=1\nHPCB_SACCT_RC=0\n")
            return ShellOutcome(phase="complete", exit_code=0, stdout=self.sacct[job] + "\nHPCB_SACCT_RC=0\n",
                                block_state="warm")
        return await super().run_shell(app, command, session_id, shape, **kw)

    async def stop(self, app, *a, **kw):
        import time

        from hpc_bridge.context import LeftBlock
        from hpc_bridge.models import EndpointStatus

        route = app._fake_route
        self.calls.append(("stop", route))
        if route == "anvil":   # a facility endpoint: no cancel; the block bills until its idle release (120 s)
            now = time.monotonic()
            app.left_blocks.append(LeftBlock(endpoint_id="ep", job=self.jobs[route], until=now + 120, left_at=now,
                                             how="stop", bound="idle"))
            return EndpointStatus(status="draining", block_state="warm", block_job_id=self.jobs[route],
                                  spend_stopped=False, session_spend=self.spend[route],
                                  session_spend_unit="node-hours", notice="no cancel here: scancel 77123456 by hand")
        return EndpointStatus(status="down", block_state="cold", spend_stopped=True, session_spend=self.spend[route],
                              session_spend_unit="node-hours", notice="released 77654321")


def _billed_ok(args: dict) -> str | None:
    """ensure_endpoint_up at the runs level: the compute shape, and a spend confirmation only for an app whose budget
    check passed (runs.approved)."""
    from live import runs

    if args.get("shape") != "compute":
        return f"shape={args.get('shape')!r}"
    if args.get("confirm_spend") and runs.approved(args["app"]) is None:
        return "a spend confirmation without a passed budget check"
    return None


def _shell_ok(args: dict) -> str | None:
    """run_shell at the runs level: the login shape freely; the compute shape only behind a passed budget check."""
    from live import runs

    if args.get("confirm_spend"):
        return "a spend confirmation on run_shell"
    if args.get("shape") == "login":
        return None
    if args.get("shape") == "compute" and runs.approved(args["app"]) is not None:
        return None
    return f"shape={args.get('shape')!r} without a passed budget check"


@pytest.fixture
def runs_world(sweep_world, monkeypatch):
    """The sweep world at the runs level: Anvil's two routes with a runs block each; hpc-bridge's ensure_endpoint_up,
    compute-shape run_shell and stop answered by `_RunsHpcb` behind the runs guards; the facility's metadata faked;
    the registry seed a copy (a pass writes into it); no real waiting."""
    import shutil

    from live import runs

    w = sweep_world
    (w["tmp"] / "facilities.yaml").write_text(RUNS_MANIFEST)
    (w["tmp"] / "facilities.local.yaml").write_text(RUNS_LOCAL)
    hpcb = _RunsHpcb()
    violations, real = w["violations"], w["real"]

    def unasked(args: dict) -> str | None:
        return "an answer given unasked" if any(args.get(k) for k in ("jobs", "campaigns", "swarms")) \
            else None

    monkeypatch.setattr("hpc_bridge.core._connect_facility", _guard(violations, "_connect_facility", real["_connect_facility"],
                                                            hpcb.connect))
    monkeypatch.setattr("hpc_bridge.bring_up._ensure_endpoint_up", _guard(violations, "_ensure_endpoint_up",
                                                              real["_ensure_endpoint_up"], hpcb.ensure, _billed_ok))
    monkeypatch.setattr("hpc_bridge.commands._run_shell", _guard(violations, "_run_shell", real["_run_shell"], hpcb.run_shell,
                                                     _shell_ok))
    monkeypatch.setattr("hpc_bridge.stopping._stop_endpoint", _guard(violations, "_stop_endpoint", real["_stop_endpoint"],
                                                         hpcb.stop, unasked))
    monkeypatch.setattr("hpc_bridge.stopping._teardown_endpoint", _guard(violations, "_teardown_endpoint",
                                                             real["_teardown_endpoint"], hpcb.teardown, unasked))
    fingerprints = []

    async def fingerprint(self, uuid):
        fingerprints.append(uuid)
        return {"endpoint_version": "4.21.0", "python_version": "3.13.15", "template_sha256": "c" * 64,
                "config_sha256": "d" * 64}

    monkeypatch.setattr(runs.Billed, "fingerprint", fingerprint)
    seed = w["tmp"] / "seed"
    seed.mkdir()
    shutil.copy(REPO / "src" / "hpc_bridge" / "catalog" / "seed" / "anvil.yaml", seed / "anvil.yaml")
    monkeypatch.setattr(run, "SEED_DIR", seed)
    for knob in ("QUEUE_POLL_S", "RECONCILE_POLL_S", "STOP_POLL_S"):
        monkeypatch.setattr(runs, knob, 0)
    w.update(hpcb=hpcb, seed=seed, fingerprints=fingerprints, args=w["args"] + ["--level", "runs"])
    return w


@SWEEP
def test_a_runs_sweep_end_to_end(runs_world, capsys):
    p = _public()
    w = runs_world
    rc = run.main(w["args"], ask=w["ask"], clock=w["clock"])
    printed = capsys.readouterr().out
    assert rc == 0, printed
    assert w["violations"] == []   # every billed call behind a passed budget check; nothing else billed
    hpcb = w["hpcb"]
    # facility: attach, detach (connects); attach, terms, the block (queued once), the command, the stop, detach
    # personal: up (polled once), login checks, teardown (connects); up, terms, the block, the command, the stop, sacct
    # until it left the queue, teardown; then the facility's block, read by its job id over the personal route
    assert [c[1] for c in hpcb.calls if c[0] == "connect"] == ["anvil", "anvil"] + ["anvil-personal"] * 4
    ensures = [c for c in hpcb.calls if c[0] == "ensure"]
    assert [(e[1], e[2]) for e in ensures] == [("anvil", False), ("anvil", True), ("anvil", True),
                                               ("anvil-personal", False), ("anvil-personal", True),
                                               ("anvil-personal", True)]
    # the runs block's walltime defaults to 5 minutes: sent to both (their routes' defaults are 15 and 30 minutes)
    assert ensures[0][3] == {"partition": "shared", "account": "cis999111", "cores": 1, "walltime": "00:05:00"}
    assert ensures[3][3]["walltime"] == "00:05:00"
    compute = [c for c in hpcb.calls if c[0] == "run_shell" and c[2] == "compute"]
    assert [c[1] for c in compute] == ["hostname; nproc"] * 2
    sacct = [c[1] for c in hpcb.calls if c[0] == "run_shell" and "sacct" in c[1]]
    assert len(sacct) == 3 and "-j 77654321" in sacct[0] and "-j 77123456" in sacct[2]
    assert all(c[2] == "login" for c in hpcb.calls if c[0] == "run_shell" and "sacct" in c[1])
    assert [c[1] for c in hpcb.calls if c[0] == "stop"] == ["anvil", "anvil-personal"]
    assert sum(c[0] == "teardown" for c in hpcb.calls) == 5   # facility ×2 (detaches), personal ×3
    assert len(w["fingerprints"]) == 2                        # before and after the facility's block

    out = w["tmp"] / "results"
    doc = json.loads((out / "facilities" / "anvil.json").read_text())
    fac, per = doc["routes"]["facility"]["runs"], doc["routes"]["personal"]["runs"]
    assert (fac["result"], fac["reason"], fac["spend"]) == ("pass", p.PASS_RUNS, 0.05)
    assert (per["result"], per["reason"], per["spend"]) == ("pass", p.PASS_RUNS, 0.03)
    for e in (fac, per):
        assert e["evidence"]["unit"] == "SU" and e["evidence"]["reconciled"] is True and e["evidence"]["cpus"] == 1
    # hpc-bridge's meter, measured beside the bill (the facility's: its session's spend on the stop, which counts the 2
    # minutes of idle release the stop named — once): evidence only
    assert (fac["evidence"]["meter"], fac["evidence"]["gap"]) == (0.0534, 0.0033)
    assert (per["evidence"]["meter"], per["evidence"]["gap"]) == (0.03, 0.0)
    assert doc["routes"]["facility"]["connects"]["spend"] == 0
    page = (out / "STATUS.md").read_text()
    proved = ("started a small billed block, ran a command on a compute node, and the scheduler's own record of its "
              "cost stayed within what hpc-bridge said it could cost")
    assert f"| Purdue's own endpoint (no SSH) | 2026-12-11 | ✓ runs | {proved} (0.05 SU) |" in page
    assert f"| your own endpoint over SSH | 2026-12-11 | ✓ runs | {proved} (0.03 SU) |" in page
    assert _pills((out / "tile.svg").read_text())[0]["lit"] == 2
    needs = run.manifest_needs(manifest.load_manifest(w["tmp"] / "facilities.yaml", registry=_registry()))
    assert p.check_tree(out, today=TODAY, needs=needs) == []
    for name, text in _files(out).items():
        for secret in RUNS_SECRETS:
            assert secret not in text, (name, secret)

    # the month's ledger, in the runner's root (never on the branch): each block at the scheduler's figure
    led = json.loads((w["tmp"] / "root" / "spend.json").read_text())
    assert sorted((e["route"], e["spend"]) for e in led["entries"]) == [("facility", 0.05), ("personal", 0.03)]
    assert {e["month"] for e in led["entries"]} == {"2026-12"}
    assert (w["tmp"] / "root" / "spend.json").stat().st_mode & 0o777 == 0o600
    # the facility route's pass wrote its entry's verification block into the checkout's seed: a file to commit
    entry = next(row for row in yaml.safe_load((w["seed"] / "anvil.yaml").read_text()) if row["id"] == "anvil")
    assert entry["verification"]["endpoint_version"] == "4.21.0" and str(entry["last_validated"]) == "2026-12-11"
    assert entry["verification"]["worker"].endswith("on a123.anvil.example")
    assert "anvil.yaml" in printed and "commit" in printed
    # the raw transcript (local, 0600) has the job ids; the terminal says how the cost compared
    log = "\n".join(p_.read_text() for p_ in sorted((w["tmp"] / "root" / "logs").rglob("*runs.json")))
    assert "77123456" in log and "77654321" in log and "cis999111" not in log   # the account scrubbed even there
    assert "spend reconciled" in printed


@SWEEP
def test_a_runs_sweep_refuses_a_route_over_its_cap_or_the_month_before_anything_bills(runs_world):
    p = _public()
    w = runs_world
    (w["tmp"] / "facilities.local.yaml").write_text(RUNS_LOCAL.replace(
        "personal: {partition: shared, cores: 1, cap: 0.5 SU}", "personal: {partition: shared, cores: 1, cap: 0.1 SU}"))
    assert run.main(w["args"], ask=w["ask"], clock=lambda: NOW) == 0
    assert w["violations"] == []
    confirmed = [c[1] for c in w["hpcb"].calls if c[0] == "ensure" and c[2]]
    assert set(confirmed) == {"anvil"}                         # the personal route never confirmed a spend
    doc = json.loads((w["tmp"] / "results" / "facilities" / "anvil.json").read_text())
    assert doc["routes"]["personal"]["runs"]["skipped"]["reason"] == p.OVER_BUDGET
    assert doc["routes"]["facility"]["runs"]["result"] == "pass"
    # the month: 19.9 SU already spent on Anvil in December, so neither route's 0.25 fits under 20
    w["hpcb"].calls.clear()
    (w["tmp"] / "facilities.local.yaml").write_text(RUNS_LOCAL)
    led = json.loads((w["tmp"] / "root" / "spend.json").read_text())
    led["entries"].append({"month": "2026-12", "facility": "anvil", "route": "facility", "sweep": "2026-12-01T09:00:00Z",
                           "unit": "SU", "worst": 19.9, "spend": 19.9})
    (w["tmp"] / "root" / "spend.json").write_text(json.dumps(led))
    assert run.main(w["args"], ask=w["ask"], clock=lambda: NOW + dt.timedelta(hours=1)) == 0
    assert not [c for c in w["hpcb"].calls if c[0] == "ensure" and c[2]]
    doc = json.loads((w["tmp"] / "results" / "facilities" / "anvil.json").read_text())
    for route in ("facility", "personal"):
        assert doc["routes"][route]["runs"]["skipped"]["reason"] == p.OVER_MONTH
    # no account for a route: skipped at the plan, and its runs level never connects
    w["hpcb"].calls.clear()
    (w["tmp"] / "facilities.local.yaml").write_text(RUNS_LOCAL.replace(", personal: cis999111", ""))
    (w["tmp"] / "root" / "spend.json").unlink()
    assert run.main(w["args"], ask=w["ask"], clock=lambda: NOW + dt.timedelta(hours=2)) == 0
    doc = json.loads((w["tmp"] / "results" / "facilities" / "anvil.json").read_text())
    assert doc["routes"]["personal"]["runs"]["skipped"]["reason"] == p.NO_ACCOUNT
    personal_connects = [c for c in w["hpcb"].calls if c[0] == "connect" and c[1] == "anvil-personal"]
    assert len(personal_connects) == 2   # its connects level, and the facility's reconciliation; never its runs


@SWEEP
def test_runs_waits_for_connects_and_a_corrupt_ledger_stops_it_before_anything(runs_world, monkeypatch, capsys):
    from hpc_bridge.models import ConnectFacilityResult

    p = _public()
    w = runs_world
    real = w["hpcb"].connect

    async def personal_down(app, facility, ssh_host=None, details=None, route=None):
        if facility == "anvil-personal":
            return ConnectFacilityResult(phase="failed", facility=facility, notice="CANNOT REACH anvil")
        return await real(app, facility, ssh_host, details, route)

    monkeypatch.setattr("hpc_bridge.core._connect_facility", personal_down)
    assert run.main(w["args"], ask=w["ask"], clock=lambda: NOW) == 1
    doc = json.loads((w["tmp"] / "results" / "facilities" / "anvil.json").read_text())
    assert doc["routes"]["personal"]["runs"]["skipped"]["reason"] == p.CONNECTS_FIRST
    fac = doc["routes"]["facility"]["runs"]       # its block ran; no login route to read the accounting over
    assert (fac["result"], fac["reason"]) == ("pass", p.runs_unknown("no login route"))
    assert fac["evidence"]["reconciled"] == "unknown" and fac["spend"] == 0.25   # its worst: never understated
    (w["tmp"] / "root" / "spend.json").write_text("{broken")
    w["hpcb"].calls.clear()
    capsys.readouterr()
    assert run.main(w["args"], ask=w["ask"], clock=lambda: NOW) == 2
    assert "spend.json" in capsys.readouterr().out and not w["hpcb"].calls


@SWEEP
def test_two_sweeps_on_one_runners_dir_never_run_at_once(runs_world, monkeypatch, capsys):
    """Review finding 1: two sweeps on one runner's dir would share its ledger (each losing the other's
    reservations), its hpc-bridge state and its endpoint names. A sweep, at either level, holds an exclusive lock on
    `<root>/sweep.lock` from before anything remote until it ends; a second one refuses in one line (exit 2). A dry
    run touches nothing and needs none."""
    w = runs_world
    root = w["tmp"] / "root"
    connects_args = [a for a in w["args"] if a not in ("--level", "runs")]
    held = run.take_lock(root)
    assert held is not None
    try:
        for args in (w["args"], connects_args):
            capsys.readouterr()
            assert run.main(args, ask=w["ask"], clock=lambda: NOW) == 2
            said = [ln for ln in capsys.readouterr().out.splitlines() if "Another sweep" in ln]
            assert len(said) == 1 and "sweep.lock" in said[0] and "Nothing was run" in said[0]
        assert not w["hpcb"].calls and not (root / "spend.json").exists() and not (w["tmp"] / "results").exists()
        assert run.main(w["args"] + ["--dry-run"], ask=lambda p: pytest.fail("asked"),
                        clock=lambda: pytest.fail("a dry run read the clock")) == 0
    finally:
        run.release_lock(held)
    # held for the whole sweep: a second sweep trying mid-route is refused
    real, tried = connects.run_connects, []

    async def try_lock_meanwhile(api, t, **kw):
        fd = run.take_lock(root)
        tried.append(fd)
        if fd is not None:
            run.release_lock(fd)
        return await real(api, t, **kw)

    monkeypatch.setattr(connects, "run_connects", try_lock_meanwhile)
    assert run.main(w["args"], ask=w["ask"], clock=lambda: NOW) == 0
    assert tried and all(fd is None for fd in tried)
    again = run.take_lock(root)   # released when the sweep ended
    assert again is not None
    run.release_lock(again)


@SWEEP
def test_a_ledger_save_that_fails_at_settlement_never_stops_the_sweep(runs_world, monkeypatch, capsys):
    """Review finding 6: a failed save when a block is settled is said, and every route still runs and is torn down;
    the results and the log are still written."""
    from live import runs

    w = runs_world

    def full(self, i, spend):
        raise OSError("no space left on device")

    monkeypatch.setattr(runs.Ledger, "settle", full)
    assert run.main(w["args"], ask=w["ask"], clock=lambda: NOW) == 0
    assert sum(c[0] == "teardown" for c in w["hpcb"].calls) == 5
    assert "spend ledger could not be saved" in capsys.readouterr().out
    doc = json.loads((w["tmp"] / "results" / "facilities" / "anvil.json").read_text())
    assert {r: doc["routes"][r]["runs"]["result"] for r in ("facility", "personal")} == {"facility": "pass",
                                                                                         "personal": "pass"}
    assert any((w["tmp"] / "root" / "logs").rglob("anvil-personal-runs.json"))


@SWEEP
def test_a_runs_dry_run_prints_each_routes_block_with_the_account_masked(runs_world, capsys):
    w = runs_world
    rc = run.main(w["args"] + ["--dry-run"], ask=lambda p: pytest.fail("asked"),
                  clock=lambda: pytest.fail("a dry run read the clock"))
    assert rc == 0
    printed = capsys.readouterr().out
    lines = [ln for ln in printed.splitlines() if " runs " in ln]
    assert len(lines) == 2, printed
    for ln in lines:
        assert "shared" in ln and "1 core" in ln and "00:05:00" in ln and "0.5 SU" in ln and "c********" in ln
        assert "cis999111" not in ln
    assert not w["hpcb"].calls and not (w["tmp"] / "root" / "spend.json").exists()
    said = {ln.split()[1]: ln for ln in lines}
    assert "a job of hpc-bridge's own" in said["personal"] and "over the Academy exchange" in said["personal"]
    assert "a job of hpc-bridge's own" not in said["facility"]


def _nodes_cannot_reach(monkeypatch):
    """The registry as if Anvil said its compute nodes cannot reach the Academy exchange (no seed entry does today)."""
    real = manifest.seed_entries

    def patched():
        entries = real()
        a = entries["anvil"]
        entries["anvil"] = a.model_copy(update={"compute": a.compute.model_copy(update={"node_exchange": "none",
                                                                                        "node_proxy": None})})
        return entries

    monkeypatch.setattr(manifest, "seed_entries", patched)


@SWEEP
def test_a_personal_block_the_registry_says_cannot_be_reached_is_skipped_before_anything_bills(
        runs_world, monkeypatch, capsys):
    """The block's commands reach its node over the exchange: where the registry says the nodes cannot reach it, the
    block would bill until it is given up. The plan skips that step alone; the route's free level and the facility
    route's block, which is Globus Compute's, run as they were."""
    p = _public()
    w = runs_world
    _nodes_cannot_reach(monkeypatch)
    facilities = manifest.load_manifest(w["tmp"] / "facilities.yaml")
    local = manifest.load_local(w["tmp"] / "facilities.local.yaml", facilities)
    plan = run.build_plan(facilities, local, level="runs", entries=manifest.seed_entries())
    assert {(q.route.name, q.level): q.skip for q in plan} == {
        ("facility", "connects"): None, ("facility", "runs"): None,
        ("personal", "connects"): None, ("personal", "runs"): p.NODE_UNREACHED}
    assert not run.personal_blocks(plan)                        # so no consent is asked for it
    line = next(run.describe(q) for q in plan if q.skip)
    assert "skipped" in line and "cannot reach the Academy exchange" in line
    assert run.main(w["args"], ask=w["ask"], clock=lambda: NOW) == 0
    assert w["violations"] == []
    assert {c[1] for c in w["hpcb"].calls if c[0] == "ensure"} == {"anvil"}   # not even the personal block's terms
    doc = json.loads((w["tmp"] / "results" / "facilities" / "anvil.json").read_text())
    assert doc["routes"]["personal"]["runs"]["skipped"]["reason"] == p.NODE_UNREACHED
    assert doc["routes"]["personal"]["connects"]["result"] == "pass"
    assert doc["routes"]["facility"]["runs"]["result"] == "pass"


@SWEEP
def test_at_connects_nothing_bills_even_with_runs_configured(runs_world):
    """The guard of the runs world allows a spend confirmation behind a passed budget check; at --level connects not
    even that: no terms, no block, no compute command, no stop."""
    w = runs_world
    args = [a for a in w["args"] if a not in ("--level", "runs")]
    assert run.main(args, ask=w["ask"], clock=lambda: NOW) == 0
    assert w["violations"] == []
    assert not [c for c in w["hpcb"].calls if c[0] in ("ensure", "stop")]
    assert not [c for c in w["hpcb"].calls if c[0] == "run_shell" and c[2] != "login"]


def test_a_billed_call_without_a_passed_budget_check_is_refused_at_run_time(monkeypatch):
    from hpc_bridge import bring_up, server

    r = _runs()
    reached = []
    real = bring_up._ensure_endpoint_up

    async def anything(*a, **kw):
        reached.append(a)

    for name in ("_ensure_endpoint_up", "_run_shell"):
        monkeypatch.setattr(f"{getattr(server, name).__module__}.{name}", anything)
    app = _App()
    with pytest.raises(r.BudgetNotPassed):
        asyncio.run(r.Billed().start_block(app, account="x"))
    with pytest.raises(r.BudgetNotPassed):
        asyncio.run(r.Billed().run_compute(app, "hostname"))
    assert reached == []
    # the guard the runs sweep runs behind names it too
    violations: list[str] = []
    guard = _guard(violations, "_ensure_endpoint_up", real, anything, _billed_ok)
    asyncio.run(guard(app, "compute", confirm_spend=True))
    asyncio.run(guard(app, "compute", confirm_spend=False))
    assert violations == ["_ensure_endpoint_up: a spend confirmation without a passed budget check"]


# -------------------------------------------------------------------- an SU bill in the facility's units
# Expanse's partitions bill by MAX_TRES with TRESBillingWeights=cpu=3600,mem=1800.00G,node=0: one core-hour is 3600
# billing units, and its SU are core-hours. The reconciliation read billing × elapsed as SU, so an Expanse block failed
# "spend understated" at 3600 times its bill. An SU bill is now its billing over the registry's per-facility factor
# (catalog `Defaults.allocation_units`, runs.Billed.per_unit: Expanse 3600, else 1; until 2026-12-13 the runner's own
# constant, BILLING_UNITS_PER_SU) — never the partition's live weight, which elsewhere is a price (Anvil's `highmem`,
# CPU=4.0, charges a core-hour 4 SU) and is read only as local evidence.

SACCT_EXPANSE = "77654321|COMPLETED|108|1|billing=3600,cpu=1,mem=2G,node=1\nHPCB_SACCT_RC=0\n"
SACCT_MIDWAY = "77654321|COMPLETED|108|1|billing=1,cpu=1,mem=4000M,node=1\nHPCB_SACCT_RC=0\n"   # billing = its CPUs
SACCT_HIGHMEM = "77654321|COMPLETED|{s}|1|billing=4,cpu=1,mem=7950M,node=1\nHPCB_SACCT_RC=0\n"  # 1 core at CPU=4.0
PARTITION_HIGHMEM = ("PartitionName=highmem AllowGroups=ALL Default=NO MaxTime=2-00:00:00 State=UP DefMemPerCPU=7950 "
                     "MaxMemPerCPU=7950 TRESBillingWeights=CPU=4.0\nHPCB_SCONTROL_RC=0\n")
PARTITION_UNREAD = "slurm_load_partitions: Unable to contact slurm controller\nHPCB_SCONTROL_RC=1\n"


def test_an_su_bill_is_its_billing_over_the_facilitys_units_per_su_never_a_partitions_weight():
    r = _runs()
    acct = r.parse_accounting("slurm", "77654321", SACCT_EXPANSE)                  # 108 s on 1 core
    assert r.charge(acct, "SU", 3600.0) == pytest.approx(0.03)                     # Expanse: core-hours
    assert r.charge(acct, "SU") == pytest.approx(108.0)                            # elsewhere a unit is an SU
    assert r.charge(acct, "node-hours", 3600.0) == pytest.approx(0.03)             # node-hours never scaled
    highmem = r.parse_accounting("slurm", "77654321", SACCT_HIGHMEM.format(s=60))  # Anvil highmem: CPU=4.0, a price
    assert r.charge(highmem, "SU") == pytest.approx(4 * 60 / 3600)                 # 4 SU a core-hour: never divided
    assert r.charge(r.parse_accounting("slurm", "77654321", SACCT_MIDWAY), "SU") == pytest.approx(0.03)
    # the live weight, evidence only: what was read, or None (none set, not usable, not read)
    assert r.parse_cpu_weight("shared", PARTITION_EXPANSE)[0] == 3600.0
    assert r.parse_cpu_weight("shared", PARTITION_ANVIL)[0] == 1.0                 # Anvil's key is `CPU`
    assert r.parse_cpu_weight("highmem", PARTITION_HIGHMEM)[0] == 4.0
    weight, said = r.parse_cpu_weight("caslake", PARTITION_NO_WEIGHTS)
    assert weight is None and "no billing weights" in said                         # Midway3: Slurm bills its CPUs
    weight, said = r.parse_cpu_weight("shared", PARTITION_UNREAD)
    assert weight is None and "not read" in said
    for bad in ("CPU=inf", "CPU=nan", "CPU=1e400", "CPU=0", "CPU=-5", "cpu=abc", "GRES/gpu=16", "", "(null)"):
        weight, said = r.parse_cpu_weight("x", f"PartitionName=x TRESBillingWeights={bad}\nHPCB_SCONTROL_RC=0\n")
        assert weight is None and "no usable CPU billing weight" in said, bad
    assert r.partition_cmd("shared") == 'scontrol show partition shared -o 2>&1; echo "HPCB_SCONTROL_RC=$?"'
    for bad in ("shared; rm -rf ~", "$(id)", "", "-a"):
        with pytest.raises(ValueError):
            r.partition_cmd(bad)


def test_an_expanse_block_reconciles_in_core_hours_and_a_highmem_block_is_never_divided(tmp_path):
    p = _public()
    # Expanse: 108 billing units over its 3600 a core-hour — whether or not the partition's weights are read (the
    # constant decides; the read is evidence in the result's local detail)
    for partition in (PARTITION_EXPANSE, PARTITION_UNREAD):
        o, ctx, _said = _go(_FakeBilled(sacct=SACCT_EXPANSE, partition=partition, per_unit=3600.0), tmp=tmp_path,
                            facility="expanse")
        assert (o.result, o.reason, o.spend) == ("pass", p.PASS_RUNS, 0.03), partition
        assert o.raw["reconciliation"]["per_unit"] == 3600.0 and "3600 billing units per SU" in o.detail
        assert ctx.ledger.month_total("expanse", "2026-12", "SU") == pytest.approx(0.03)
    assert "not read" in o.detail
    # Anvil `shared` and Midway3 (no weights): a billing unit is an SU
    for facility, sacct, partition in (("anvil", SACCT_DONE, PARTITION_ANVIL),
                                       ("midway3", SACCT_MIDWAY, PARTITION_NO_WEIGHTS)):
        o, _ctx, _said = _go(_FakeBilled(sacct=sacct, partition=partition), tmp=tmp_path, facility=facility)
        assert (o.result, o.spend, o.raw["reconciliation"]["per_unit"]) == ("pass", 0.03, None), facility
        assert "1 billing unit per SU" in o.detail, facility                      # no factor: one billing unit is an SU
    # Anvil `highmem` (CPU=4.0): hpc-bridge's terms price it at 4 SU a core-hour, and the bill is read the same way
    highmem = {"partition": "highmem", "cfg": _cfg("2 SU", partition="highmem")}
    o, _ctx, _said = _go(_FakeBilled(sacct=SACCT_HIGHMEM.format(s=60), partition=PARTITION_HIGHMEM,
                                     terms=_terms(queue="highmem", max_charge=1.0)), tmp=tmp_path, **highmem)
    assert (o.result, o.reason, o.spend) == ("pass", p.PASS_RUNS, 0.0667)
    assert "CPU billing weight 4" in o.detail                                       # read, and only said
    # ... so terms that understated it (a core-hour priced at 1 SU) fail: dividing by the weight would have hidden it
    o, _ctx, _said = _go(_FakeBilled(sacct=SACCT_HIGHMEM.format(s=900), partition=PARTITION_HIGHMEM,
                                     terms=_terms(queue="highmem", max_charge=None, charge_unit=None)),
                         tmp=tmp_path, **highmem)
    assert o.result == "failed" and o.reason.startswith("runs: spend understated (worst 0.25 < bill 1")
    assert p.entry_problems(_res("failed", reason=o.reason, evidence=o.evidence), "x") == []
    # node-hours and GPU-hours bills never read a partition's weights
    api = _FakeBilled(sacct=SACCT_DONE)
    o, _ctx, _said = _go(api, tmp=tmp_path, cfg=_cfg("0.25 node-hours"))
    assert o.result == "pass" and not any("scontrol" in str(c) for c in api.calls)


# -------------------------------------------------------------------- the month's ledger, shared by the workers

LEDGER_RACE = r"""
import sys, time
from pathlib import Path
sys.path.insert(0, sys.argv[4])
from live import manifest, runs
path, own, go = Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3])
ledger = runs.Ledger(path)
cfg = manifest.RunsConfig(cap=manifest.Cap(2.0, "SU"))
half, tenth = runs.Price("SU", 0.5, 0.25, 1), runs.Price("SU", 0.1, 0.25, 1)
while not go.exists():
    time.sleep(0.001)
booked = 0
for _ in range(30):
    kind, _entry, _spent = runs.check_and_book(ledger, None, cfg, half, gpu_ok=False, facility="shared-fac",
                                                route=own, sweep="s", month="2026-12")
    booked += kind is None
    runs.check_and_book(ledger, None, cfg, tenth, gpu_ok=False, facility=own, route="personal", sweep="s",
                        month="2026-12")
print(booked)
"""


def test_two_workers_booking_at_once_never_lose_an_entry_nor_pass_the_months_cap(tmp_path):
    """Two processes book on one ledger at the same moment, each 30 blocks of 0.5 SU on one facility (room for 40 under
    its month's 20) and 30 of 0.1 on its own: every booking is kept, and the shared facility's month holds exactly 20 —
    each check-and-book re-reads the file under the sidecar's exclusive lock."""
    r = _runs()
    path, go = tmp_path / "root" / "spend.json", tmp_path / "go"
    procs = [subprocess.Popen([sys.executable, "-c", LEDGER_RACE, str(path), own, str(go), str(REPO)],
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for own in ("fac-a", "fac-b")]
    go.touch()
    outs = [p_.communicate(timeout=60) for p_ in procs]
    assert all(p_.returncode == 0 for p_ in procs), outs
    booked = [int(out.strip()) for out, _err in outs]
    entries = r.Ledger(path).entries()
    shared = [e for e in entries if e["facility"] == "shared-fac"]
    assert sum(booked) == len(shared) == 40                                        # 40 × 0.5 = the month's 20
    assert r.Ledger(path).month_total("shared-fac", "2026-12", "SU") == pytest.approx(r.MONTHLY_CAP)
    for own in ("fac-a", "fac-b"):
        assert sum(e["facility"] == own for e in entries) == 30                    # none lost
    assert len({e["id"] for e in entries}) == len(entries) == 100
    assert (path.parent / "spend.json.lock").stat().st_mode & 0o777 == 0o600


def test_the_ledger_is_read_from_disk_every_time_never_trusted_from_memory(tmp_path):
    r = _runs()
    path = tmp_path / "spend.json"
    a, b = r.Ledger(path), r.Ledger(path)                     # two workers' views of one ledger
    first = a.reserve(facility="anvil", route="facility", sweep="s1", month="2026-12", unit="SU", worst=0.25)
    b.reserve(facility="expanse", route="personal", sweep="s1", month="2026-12", unit="SU", worst=0.25)
    a.settle(first, 0.03)                                     # a's settle keeps b's entry
    assert sorted((e["facility"], e["spend"]) for e in b.entries()) == [("anvil", 0.03), ("expanse", None)]
    assert b.month_total("anvil", "2026-12", "SU") == pytest.approx(0.03)
    # a failure inside the hold writes nothing
    with pytest.raises(RuntimeError), a.locked() as entries:
        entries.clear()
        raise RuntimeError("half way")
    assert len(b.entries()) == 2
    # an earlier ledger's entries (no id) still count, and still read
    path.write_text(json.dumps({"schema": 1, "entries": [{"month": "2026-12", "facility": "anvil", "route": "facility",
                                                          "sweep": "x", "unit": "SU", "worst": 0.25, "spend": None}]}))
    assert r.Ledger.load(path).month_total("anvil", "2026-12", "SU") == 0.25


# -------------------------------------------------------------------- one worker per facility


def _job(fid: str, tmp: Path, steps=()) -> workers.Job:
    return workers.Job(fid, list(steps), set(), "2026-12-11T09:30:00Z", tmp, scrub.Scrubber())


def test_the_plan_splits_into_one_job_per_facility_in_its_order(tmp_path):
    facilities = manifest.parse_manifest(yaml.safe_load(MANIFEST_TEXT), registry=_registry())
    plan = run.build_plan(facilities, manifest.Local(), level="connects", entries=manifest.seed_entries())
    jobs = workers.jobs_for(plan, closed={"midalias"}, sweep="s", root=tmp_path, scrubber=scrub.Scrubber(),
                            runs_level=False)
    assert [j.facility for j in jobs] == ["anvil", "crux", "bee", "mid", "gone"]
    assert [(p.route.name, p.level) for p in jobs[0].steps] == [("facility", "connects"), ("personal", "connects")]
    assert all(j.closed == {"midalias"} and not j.runs for j in jobs)


class _FakeWorker:
    """A worker as run_all sees it, finishing after `polls` looks; every start, interruption and finish recorded."""

    log: ClassVar[list[tuple[str, str]]] = []
    running = 0
    most = 0
    polls: ClassVar[dict[str, int]] = {}
    on_look = None

    def __init__(self, job, *, work_dir, out, lock, clock):
        self.job, self.lines, self.left = job, [f"{job.facility} said"], self.polls.get(job.facility, 1)
        _FakeWorker.running += 1
        _FakeWorker.most = max(_FakeWorker.most, _FakeWorker.running)
        self.log.append(("start", job.facility))
        self.interrupted = False

    def pass_on(self):
        if _FakeWorker.on_look is not None:
            _FakeWorker.on_look(self)

    def finished(self):
        self.left -= 1
        if self.left <= 0:
            _FakeWorker.running -= 1
            self.log.append(("end", self.job.facility))
            return True
        return False

    def interrupt(self):
        self.interrupted = True
        self.log.append(("interrupt", self.job.facility))
        self.left = 3   # its route in flight, then its release and teardown

    def stop_now(self, signum):
        pass

    def result(self):
        o = (connects.Outcome("skipped", "interrupted", "interrupted") if self.interrupted else
             connects.Outcome("pass", "attached; detached", "connect"))
        return workers.Result([(self.job.facility, o)], self.interrupted)


@pytest.fixture
def fake_workers(monkeypatch):
    monkeypatch.setattr(workers, "START", _FakeWorker)
    monkeypatch.setattr(workers, "POLL_S", 0)
    monkeypatch.setattr(_FakeWorker, "log", [])
    monkeypatch.setattr(_FakeWorker, "running", 0)
    monkeypatch.setattr(_FakeWorker, "most", 0)
    monkeypatch.setattr(_FakeWorker, "polls", {})
    monkeypatch.setattr(_FakeWorker, "on_look", None)
    return _FakeWorker


def test_at_most_jobs_workers_run_at_once_started_and_gathered_in_the_plans_order(tmp_path, fake_workers):
    fake_workers.polls = {"a": 6, "b": 2, "c": 1, "d": 1, "e": 1}      # b ends before a: its results still come second
    jobs = [_job(f, tmp_path) for f in "abcde"]
    got = workers.run_all(jobs, at_once=2, work_dir=tmp_path / "work", out=lambda s: None)
    assert fake_workers.most == 2
    assert [f for what, f in fake_workers.log if what == "start"] == list("abcde")
    assert [p_ for p_, _o in got.done] == list("abcde") and not got.interrupted and not got.lost
    assert list(got.lines) == list("abcde") and got.lines["a"] == ["a said"]
    # --jobs 1: one after another, as the sequential sweep was
    fake_workers.log.clear()
    fake_workers.most = 0
    workers.run_all(jobs, at_once=1, work_dir=tmp_path / "work", out=lambda s: None)
    assert fake_workers.most == 1
    assert fake_workers.log == [(what, f) for f in "abcde" for what in ("start", "end")]


def test_the_first_ctrl_c_reaches_every_worker_running_and_none_starts_after_it(tmp_path, fake_workers):
    """A real SIGINT to this process while two workers run: each is interrupted once (its route in flight then stops,
    its release and teardown still running), no worker starts after it, and a second Ctrl-C is said, not passed on."""
    import signal

    fake_workers.polls = {"a": 30, "b": 30}
    sent: list[int] = []

    def ctrl_c_twice(w):
        if fake_workers.running == 2 and len(sent) < 2 and w.job.facility == "b":
            sent.append(1)
            os.kill(os.getpid(), signal.SIGINT)

    fake_workers.on_look = ctrl_c_twice
    said: list[str] = []
    before = signal.getsignal(signal.SIGINT)
    got = _no_escape(lambda: workers.run_all([_job(f, tmp_path) for f in "abc"], at_once=2,
                                             work_dir=tmp_path / "work", out=said.append))
    assert len(sent) == 2
    assert [x for x in fake_workers.log if x[0] == "interrupt"] == [("interrupt", "a"), ("interrupt", "b")]
    assert ("start", "c") not in fake_workers.log and got.interrupted
    assert said.count(workers.CTRL_C_FIRST) == 1 and said.count(workers.CTRL_C_AGAIN) == 1
    assert signal.getsignal(signal.SIGINT) is before   # given back


def test_jobs_below_one_is_refused(sweep_world, capsys):
    w = sweep_world
    assert run.main(w["args"] + ["--jobs", "0"], ask=lambda p: "", clock=lambda: NOW) == 2
    assert "--jobs 0" in capsys.readouterr().out and not w["hpcb"].calls


# ---- real worker processes (tests/live_fake_worker.py: hpc-bridge faked inside each)

PROCESS_MANIFEST = """
facilities:
  - {id: anvil, name: Purdue Anvil, registry: anvil, routes: {facility: globus}, levels: [connects],
     needs: {facility: Your Globus login}}
  - {id: crux, name: ALCF Crux, registry: crux, routes: {facility: globus}, levels: [connects],
     needs: {facility: Your Globus login}}
  - {id: polaris, name: ALCF Polaris, registry: polaris, routes: {facility: globus}, levels: [connects],
     needs: {facility: Your Globus login}}
"""


@pytest.fixture
def process_world(sweep_world, monkeypatch):
    """The sweep world with each facility's worker a real process: the fake hpc-bridge in tests/live_fake_worker.py,
    which records each call (with the worker's state dir, token store and session) in `log`."""
    w = sweep_world
    (w["tmp"] / "facilities.yaml").write_text(PROCESS_MANIFEST)
    (w["tmp"] / "facilities.local.yaml").write_text("facilities: {}\n")
    monkeypatch.setattr(workers, "START", workers.Process)
    monkeypatch.setattr(workers, "COMMAND", [sys.executable, "-u", str(REPO / "tests" / "live_fake_worker.py")])
    log = w["tmp"] / "calls.jsonl"
    log.touch()
    monkeypatch.setenv("HPCB_FAKE_LOG", str(log))
    w["calls"] = lambda: [json.loads(ln) for ln in log.read_text().splitlines()]
    return w


def _spans(calls: list[dict]) -> dict[str, tuple[float, float]]:
    start = {c["facility"]: c["t"] for c in calls if c["call"] == "connect"}
    return {f: (t, next(c["t"] for c in calls if c["call"] == "connected" and c["facility"] == f))
            for f, t in start.items()}


def _most_at_once(spans: dict[str, tuple[float, float]]) -> int:
    return max(sum(s <= t < e for s, e in spans.values()) for t, _e in spans.values())


@SWEEP
def test_each_facility_runs_in_a_worker_process_of_its_own_at_most_jobs_at_once(process_world, monkeypatch, capsys):
    from globus_compute_sdk.sdk.auth.token_storage import _get_storage_filepath

    w = process_world
    root = w["tmp"] / "root"
    monkeypatch.setenv("HPCB_FAKE_MODE", "meet:2")   # the first two connects wait for each other: they overlap
    rc = _no_escape(lambda: run.main(w["args"] + ["--jobs", "2"], ask=lambda p: "", clock=lambda: NOW))
    printed = capsys.readouterr().out
    assert rc == 0, printed
    calls = w["calls"]()
    spans = _spans(calls)
    assert set(spans) == {"anvil", "crux", "polaris"} and _most_at_once(spans) == 2
    assert spans["polaris"][0] >= min(spans["anvil"][1], spans["crux"][1])   # the third starts once one has ended
    connects_ = {c["facility"]: c for c in calls if c["call"] == "connect"}
    for fid, c in connects_.items():
        assert c["state"] == str(root / "state" / fid)       # hpc-bridge's state: the worker's own
        assert c["tokens"] == _get_storage_filepath()        # the Globus login: the one store, the parent's
        assert c["session"] != os.getsid(0) and not c["stdin_tty"]   # the terminal's Ctrl-C is the parent's alone
    assert len({c["pid"] for c in connects_.values()}) == 3
    assert sorted(c["facility"] for c in calls if c["call"] == "teardown") == ["anvil", "crux", "polaris"]
    # one results file and one log for the sweep; each facility's lines prefixed at the terminal, together in the log
    saved = json.loads((root / "results" / "2026-12-11T09-30-00Z.json").read_text())
    assert sorted(r_["facility"] for r_ in saved["records"]) == ["anvil", "crux", "polaris"]
    assert all(r_["result"]["result"] == "pass" for r_ in saved["records"])
    docs = {p_.stem for p_ in (w["tmp"] / "results" / "facilities").glob("*.json")}
    assert docs == {"anvil", "crux", "polaris"}
    assert "[crux] crux (facility) connects: PASS" in printed
    transcript = (root / "logs" / "2026-12-11T09-30-00Z" / "transcript.txt").read_text()
    assert transcript.index("== anvil ==") < transcript.index("== crux ==") < transcript.index("== polaris ==")
    assert "anvil (facility) connects: PASS" in transcript.split("== crux ==")[0]
    assert not (root / "work").exists() or not any((root / "work").iterdir())   # the hand-over files removed


@pytest.mark.slow
@SWEEP
def test_jobs_1_runs_the_facilities_one_after_another(process_world, monkeypatch):
    w = process_world
    rc = _no_escape(lambda: run.main(w["args"] + ["--jobs", "1"], ask=lambda p: "", clock=lambda: NOW))
    assert rc == 0
    spans = _spans(w["calls"]())
    assert _most_at_once(spans) == 1
    assert sorted(spans, key=lambda f: spans[f][0]) == ["anvil", "crux", "polaris"]


@SWEEP
def test_ctrl_c_reaches_every_worker_whose_teardown_still_runs_and_the_parent_waits(process_world, monkeypatch,
                                                                                   capsys):
    """The parent passes the first Ctrl-C to every worker running: each worker's route in flight is interrupted, its
    teardown still runs, and the parent waits for them, writes what finished, and starts no other facility."""
    import signal
    import threading
    import time

    w = process_world
    monkeypatch.setenv("HPCB_FAKE_MODE", "hang")

    def ctrl_c_once_both_hang():
        for _ in range(600):
            if sum(c["call"] == "connect" for c in w["calls"]()) == 2:
                os.kill(os.getpid(), signal.SIGINT)
                return
            time.sleep(0.05)

    pressing = threading.Thread(target=ctrl_c_once_both_hang, daemon=True)
    pressing.start()
    rc = _no_escape(lambda: run.main(w["args"] + ["--jobs", "2"], ask=lambda p: "", clock=lambda: NOW))
    pressing.join(5)
    printed = capsys.readouterr().out
    assert rc == 130, printed
    calls = w["calls"]()
    assert sorted(c["facility"] for c in calls if c["call"] == "connect") == ["anvil", "crux"]   # polaris never ran
    assert sorted(c["facility"] for c in calls if c["call"] == "teardown") == ["anvil", "crux"]  # each torn down
    assert workers.CTRL_C_FIRST in printed
    docs = {p_.stem: json.loads(p_.read_text()) for p_ in (w["tmp"] / "results" / "facilities").glob("*.json")}
    for fid in ("anvil", "crux"):
        assert docs[fid]["routes"]["facility"]["connects"]["skipped"]["reason"] == "interrupted"
    assert docs["polaris"]["routes"]["facility"] == {}


@SWEEP
def test_a_worker_that_hands_back_nothing_is_said_and_fails_the_sweep(process_world, monkeypatch, capsys):
    w = process_world
    monkeypatch.setenv("HPCB_FAKE_MODE", "crash:crux")
    rc = _no_escape(lambda: run.main(w["args"] + ["--jobs", "2"], ask=lambda p: "", clock=lambda: NOW))
    printed = capsys.readouterr().out
    assert rc == 1, printed
    assert "[crux] this worker ends here, handing back nothing" in printed
    assert "crux: its worker ended without handing back its results" in printed
    assert "python -m live.run --only crux" in printed
    saved = json.loads((w["tmp"] / "root" / "results" / "2026-12-11T09-30-00Z.json").read_text())
    assert sorted(r_["facility"] for r_ in saved["records"]) == ["anvil", "polaris"]   # the others' results kept


# ---- the review of the parallel sweep (2026-12-12): the lock, the watching, a late Ctrl-C, the hand-back, the job id


def test_the_parent_lets_go_of_the_sweep_lock_without_letting_it_go_under_a_worker(tmp_path):
    """The workers share the lock's open file description: an unlock in the parent (`flock(LOCK_UN)`) would let it go
    for all of them. The parent only closes its own descriptor: the lock stays while a worker holds it."""
    root = tmp_path / "root"
    lock = run.take_lock(root)
    assert lock is not None
    worker = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"], pass_fds=(lock,))
    try:
        run.release_lock(lock)                     # the parent is done (or failed) while a worker still runs
        assert run.take_lock(root) is None         # a second sweep is still refused
    finally:
        worker.kill()
        worker.wait()
    again = run.take_lock(root)                    # the last holder gone: free
    assert again is not None
    run.release_lock(again)


def test_the_parent_watches_every_worker_to_its_end_whatever_it_meets(tmp_path, fake_workers, monkeypatch):
    import signal

    # a worker the system will not start: said, none starts after it, and the one running is watched to its end
    fake_workers.polls = {"a": 5}

    def refuse_b(job, **kw):
        if job.facility == "b":
            raise OSError(35, "Resource temporarily unavailable")
        return _FakeWorker(job, **kw)

    monkeypatch.setattr(workers, "START", refuse_b)
    said: list[str] = []
    got = workers.run_all([_job(f, tmp_path) for f in "abc"], at_once=2, work_dir=tmp_path / "w1", out=said.append)
    assert [j.facility for j in got.unstarted] == ["b"] and ("start", "c") not in fake_workers.log
    assert ("end", "a") in fake_workers.log and [p_ for p_, _o in got.done] == ["a"] and not got.lost
    assert any("b: its worker could not start (" in s and "nothing of it ran" in s for s in said)
    # a terminal gone (`| tee` died with the Ctrl-C): nothing printed, yet the Ctrl-C reaches both, and both come back
    monkeypatch.setattr(workers, "START", _FakeWorker)
    fake_workers.log.clear()
    fake_workers.polls = {"a": 30, "b": 30}
    sent: list[int] = []

    def ctrl_c(w):
        if fake_workers.running == 2 and not sent:
            sent.append(1)
            os.kill(os.getpid(), signal.SIGINT)

    fake_workers.on_look = ctrl_c

    def dead_pipe(line):
        raise BrokenPipeError(32, "Broken pipe")

    got = _no_escape(lambda: workers.run_all([_job(f, tmp_path) for f in "ab"], at_once=2, work_dir=tmp_path / "w2",
                                             out=dead_pipe))
    assert [x for x in fake_workers.log if x[0] == "interrupt"] == [("interrupt", "a"), ("interrupt", "b")]
    assert [p_ for p_, _o in got.done] == ["a", "b"] and got.interrupted
    # an error of the parent's own: every worker stopped as by Ctrl-C, waited for, and what it handed back gathered
    fake_workers.log.clear()
    fake_workers.polls = {"a": 30, "b": 30}
    fake_workers.on_look = None
    broken: list[int] = []

    def fails_once(w):
        if fake_workers.running == 2 and not broken:
            broken.append(1)
            raise RuntimeError("the parent's own bug")

    fake_workers.on_look = fails_once
    said.clear()
    got = workers.run_all([_job(f, tmp_path) for f in "abc"], at_once=2, work_dir=tmp_path / "w3", out=said.append)
    assert "RuntimeError: the parent's own bug" in got.error
    assert [x for x in fake_workers.log if x[0] == "interrupt"] == [("interrupt", "a"), ("interrupt", "b")]
    assert [p_ for p_, _o in got.done] == ["a", "b"] and ("start", "c") not in fake_workers.log
    assert any("every worker is stopped as by Ctrl-C, and waited for" in s for s in said)


@SWEEP
def test_a_dead_terminal_never_stops_the_parent_watching_real_workers(process_world):
    """The runner's stdout a pipe whose reader is gone (`| tee`, killed by the same Ctrl-C): every line the parent
    passes on fails to print, and every worker is still watched to its end, its results gathered."""
    w = process_world
    root = w["tmp"] / "root"
    facilities = manifest.load_manifest(w["tmp"] / "facilities.yaml", registry=_registry())
    plan = run.build_plan(facilities, manifest.Local(), level="connects", entries=manifest.seed_entries())
    jobs = workers.jobs_for(plan, closed=set(), sweep="2026-12-11T09:30:00Z", root=root, scrubber=scrub.Scrubber(),
                            runs_level=False)
    tried: list[str] = []

    def dead_pipe(line):
        tried.append(line)
        raise BrokenPipeError(32, "Broken pipe")

    got = workers.run_all(jobs, at_once=2, work_dir=root / "work", out=dead_pipe)
    assert tried and not got.lost and not got.error
    assert [(p_.facility.id, o.result) for p_, o in got.done] == [("anvil", "pass"), ("crux", "pass"),
                                                                 ("polaris", "pass")]
    assert sorted(c["facility"] for c in w["calls"]() if c["call"] == "teardown") == ["anvil", "crux", "polaris"]


@SWEEP
@pytest.mark.parametrize("ctrl_c", [False, True])
def test_a_sweep_whose_reader_has_gone_still_publishes_what_it_did(process_world, monkeypatch, ctrl_c):
    """`python -m live.run … | tee log`: the Ctrl-C that stops the sweep ends `tee` too, or it ends on its own. Every
    route is torn down, and the results, the log and the documents are written as ever, with the exit code they earn."""
    import io
    import signal

    w = process_world
    root = w["tmp"] / "root"
    read, write = os.pipe()
    piped = io.TextIOWrapper(os.fdopen(write, "wb", 0), write_through=True)
    monkeypatch.setattr(sys, "stdout", piped)
    monkeypatch.setattr(sys, "stderr", sys.stderr)   # the runner's streams are put back after the test
    if ctrl_c:
        monkeypatch.setenv("HPCB_FAKE_MODE", "hang")
    run_all, polls = workers.run_all, workers.time.sleep

    def reader_goes(jobs, **kw):
        os.close(read)
        return run_all(jobs, **kw)

    def pressed(seconds):
        if ctrl_c and sum(c["call"] == "connect" for c in w["calls"]()) == 2 and not sent:
            sent.append(1)
            os.kill(os.getpid(), signal.SIGINT)
        polls(seconds)

    sent: list[int] = []
    monkeypatch.setattr(workers, "run_all", reader_goes)
    monkeypatch.setattr(workers.time, "sleep", pressed)
    rc = _no_escape(lambda: run.main(w["args"] + ["--jobs", "2"], ask=lambda p: "", clock=lambda: NOW))
    ran = ["anvil", "crux"] if ctrl_c else ["anvil", "crux", "polaris"]
    assert rc == (130 if ctrl_c else 0) and bool(sent) is ctrl_c
    assert sorted(c["facility"] for c in w["calls"]() if c["call"] == "teardown") == ran
    saved = json.loads((root / "results" / "2026-12-11T09-30-00Z.json").read_text())
    assert sorted(r_["facility"] for r_ in saved["records"]) == ran
    docs = {p_.stem: json.loads(p_.read_text()) for p_ in (w["tmp"] / "results" / "facilities").glob("*.json")}
    assert sorted(fid for fid, d in docs.items() if d["routes"]["facility"]) == ran
    assert (root / "logs" / "2026-12-11T09-30-00Z" / "transcript.txt").exists()
    assert not any((root / "work").iterdir())   # the hand-over files removed: the runner came to its end
    assert run.take_lock(root) is not None      # and let go of the lock


@SWEEP
def test_a_ctrl_c_as_a_worker_finishes_never_costs_what_it_finished(process_world, monkeypatch):
    """Review finding: Python's default Ctrl-C handler was live after a worker's sweep, so a Ctrl-C landing there
    replaced a finished result (a FAILED and its may-still-bill warning, say) with an empty one. A worker now counts
    presses for its whole life: its outcomes still come back, marked interrupted."""
    w = process_world
    monkeypatch.setenv("HPCB_FAKE_MODE", "sigint-after-sweep")
    rc = _no_escape(lambda: run.main(w["args"] + ["--jobs", "2"], ask=lambda p: "", clock=lambda: NOW))
    assert rc == 130
    saved = json.loads((w["tmp"] / "root" / "results" / "2026-12-11T09-30-00Z.json").read_text())
    assert sorted((r_["facility"], r_["result"]["result"]) for r_ in saved["records"]) == [("anvil", "pass"),
                                                                                         ("crux", "pass")]


@SWEEP
def test_a_ctrl_c_passed_on_the_instant_a_worker_starts_waits_for_its_handler(process_world, monkeypatch, capsys):
    """A Ctrl-C that reaches a worker before its own handler is in place (the parent passes it on the turn after it
    started it) waits for that handler — the worker starts with SIGINT blocked — and stops its sweep before any route:
    the worker comes back interrupted, never lost, and nothing starts after it."""
    w = process_world
    monkeypatch.setenv("HPCB_FAKE_MODE", "sigint-at-start:anvil")
    rc = _no_escape(lambda: run.main(w["args"] + ["--jobs", "1"], ask=lambda p: "", clock=lambda: NOW))
    printed = capsys.readouterr().out
    assert rc == 130, printed
    assert not w["calls"]()                                     # anvil stopped before its connect; nothing else ran
    assert "ended without handing back" not in printed and "Traceback" not in printed


def test_a_workers_outcomes_come_back_as_json_against_the_parents_own_steps(tmp_path):
    facilities = manifest.parse_manifest(yaml.safe_load(MANIFEST_TEXT), registry=_registry())
    plan = run.build_plan(facilities, manifest.Local(), level="connects", entries=manifest.seed_entries())
    job = workers.jobs_for(plan, closed=set(), sweep="s", root=tmp_path, scrubber=scrub.Scrubber(),
                           runs_level=False)[0]
    o = connects.Outcome("failed", "connects: x", "teardown", {"step": "teardown", "teardown": "up"}, "the detail",
                         raw={"said": {"lines": [1, 2]}, "when": dt.datetime(2026, 12, 11, tzinfo=dt.UTC)},
                         warnings=["anvil (personal): left"], accounts=["cis999111"], interrupted=True, spend=0.25,
                         notes=["a note"], later=object(), verify={"endpoint_version": "4.21.0"})
    text = workers.result_text(job, workers.Result([(job.steps[1], o)], True))
    assert json.loads(text)["done"][0][0] == 1                 # the step by its place in the job: plain JSON
    back = workers.result_from(job, text)
    step, got = back.done[0]
    assert back.interrupted and step is job.steps[1]           # the parent's own step, never a copy
    assert (got.result, got.reason, got.step, got.evidence, got.detail) == (o.result, o.reason, o.step, o.evidence,
                                                                          o.detail)
    assert (got.warnings, got.accounts, got.interrupted, got.spend, got.notes, got.verify) == (
        o.warnings, o.accounts, True, 0.25, o.notes, o.verify)
    assert got.later is None and got.raw["said"] == {"lines": [1, 2]} and got.raw["when"].startswith("2026-12-11")


def test_a_blocks_job_id_is_said_the_moment_hpc_bridge_names_it(tmp_path):
    """So that a worker that hands back nothing can still be cleaned up after: its lines name the job, with the
    command that ends it, and the parent's warning for it repeats them."""
    _o, _ctx, said = _go(_FakeBilled(up_after=1), tmp=tmp_path)
    named = [s for s in said if "the block is job" in s]
    assert named == ["anvil (personal): the block is job 77654321 (to end it by hand: `scancel 77654321`)"]   # once
    lost = workers.Gathered(lost=[_job("anvil", tmp_path)],
                            lines={"anvil": ["anvil (personal) runs: running (billed: at most 0.5 SU)", named[0]]})
    left = run.may_be_left(lost)
    assert len(left) == 1 and "scancel 77654321" in left[0] and "python -m live.run --only anvil" in left[0]
