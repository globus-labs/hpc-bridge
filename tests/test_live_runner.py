"""The live facility runner, stage 1 (`live/`; vault `Planned/Live facility testing.md`): hermetic.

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
import subprocess
import sys
import types
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[1]
LIVE = REPO / "live"
if str(REPO) not in sys.path:   # `live` is a top-level folder of the checkout, beside src/
    sys.path.insert(0, str(REPO))

from live import branch, connects, manifest, recolour, run, scrub, signin, status  # noqa: E402

TODAY = dt.date(2026, 12, 11)
NOW = dt.datetime(2026, 12, 11, 9, 30, 0, tzinfo=dt.UTC)


def _public():
    """live.public (the allow-list the public files are checked against), imported where a test needs it."""
    from live import public

    return public


def _res(result: str, on: str = "2026-12-11", sweep: str | None = None, reason: str = "attached; detached",
         **extra) -> dict:
    return {"result": result, "date": on, "sweep": sweep or f"{on}T09:00:00Z", "version": "0.1.35",
            "commit": "abc1234", "spend": 0, "reason": reason, "evidence": {}, **extra}


def _doc(routes: dict | None = None, *, fid: str = "anvil", order: int = 0) -> dict:
    return {"schema": 1, "id": fid, "name": "Purdue Anvil", "order": order, "levels": ["connects", "runs", "full"],
            "routes": routes if routes is not None else {"facility": {}, "personal": {}}}


# --------------------------------------------------------------------------------------------- the package


def test_live_is_a_package_that_imports_cleanly():
    import live

    assert (LIVE / "__init__.py").is_file()
    assert live.__doc__   # what the folder is, said once
    for mod in (branch, connects, manifest, recolour, run, scrub, signin, status, _public()):
        assert mod.__name__.startswith("live.")


def test_status_recolour_and_the_public_schema_are_stdlib_only():
    """The daily workflow runs them from a bare checkout of main with the runner's own python: no third-party
    import (no yaml, no hpc_bridge)."""
    allowed = set(sys.stdlib_module_names) | {"live", "__future__"}
    for name in ("status.py", "recolour.py", "__init__.py", "public.py"):
        tree = ast.parse((LIVE / name).read_text())
        for node in ast.walk(tree):
            mods = ([a.name for a in node.names] if isinstance(node, ast.Import)
                    else [node.module or ""] if isinstance(node, ast.ImportFrom) and node.level == 0 else [])
            for m in mods:
                assert m.split(".")[0] in allowed, f"{name} imports {m}"


# --------------------------------------------------------------------------------------------- colour by age


@pytest.mark.parametrize(("days", "colour"), [(0, "brightgreen"), (30, "brightgreen"), (31, "yellow"),
                                              (90, "yellow"), (91, "lightgrey"), (400, "lightgrey")])
def test_colour_by_age_boundaries(days, colour):
    on = TODAY - dt.timedelta(days=days)
    assert status.age_colour(on.isoformat(), TODAY) == colour


def test_a_pass_is_green_then_yellow_then_grey_as_it_ages():
    route = {"connects": _res("pass", "2026-12-01")}
    assert status.route_badge(route, "personal", dt.date(2026, 12, 31))["color"] == "brightgreen"   # 30 days
    assert status.route_badge(route, "personal", dt.date(2027, 1, 1))["color"] == "yellow"          # 31
    assert status.route_badge(route, "personal", dt.date(2027, 3, 1))["color"] == "yellow"          # 90
    assert status.route_badge(route, "personal", dt.date(2027, 3, 2))["color"] == "lightgrey"       # 91
    assert status.route_badge(route, "personal", TODAY)["message"] == "connects · 2026-12-01"


def test_the_deepest_level_passed_names_the_badge():
    route = {"connects": _res("pass", "2026-12-10", "2026-12-10T09:00:00Z"),
             "runs": _res("pass", "2026-12-10", "2026-12-10T09:05:00Z")}
    badge = status.route_badge(route, "personal", TODAY)
    assert (badge["message"], badge["color"]) == ("runs · 2026-12-10", "brightgreen")


def test_a_fresh_shallow_pass_shows_before_a_stale_deep_one():
    """Freshness first, then depth: runs proven 40 days ago (yellow) and connects yesterday (green) show connects."""
    route = {"connects": _res("pass", "2026-12-10", "2026-12-10T09:00:00Z"),
             "runs": _res("pass", "2026-11-01", "2026-11-01T09:05:00Z")}
    assert status.route_badge(route, "personal", TODAY)["message"] == "connects · 2026-12-10"


def test_a_failed_last_run_is_red_whatever_its_age():
    route = {"connects": _res("pass", "2026-01-01", "2026-01-01T09:00:00Z"),
             "runs": _res("failed", "2026-01-01", "2026-01-01T09:05:00Z")}
    badge = status.route_badge(route, "personal", TODAY)
    assert (badge["message"], badge["color"]) == ("failed · 2026-01-01", "red")


def test_an_older_failure_does_not_redden_a_later_pass():
    """The last run (the latest sweep that decided anything on the route) passed connects only: runs' failure is an
    earlier run's."""
    route = {"connects": _res("pass", "2026-12-10", "2026-12-10T09:00:00Z"),
             "runs": _res("failed", "2026-12-05", "2026-12-05T09:05:00Z")}
    badge = status.route_badge(route, "personal", TODAY)
    assert (badge["message"], badge["color"]) == ("connects · 2026-12-10", "brightgreen")


def test_a_skipped_run_never_changes_the_badge():
    doc = status.merge(_doc(), "personal", "connects", _res("pass", "2026-12-01"))
    before = status.route_badge(doc["routes"]["personal"], "personal", TODAY)
    doc2 = status.merge(doc, "personal", "connects", _res("skipped", "2026-12-11", reason="connect: needs sign-in"))
    assert status.route_badge(doc2["routes"]["personal"], "personal", TODAY) == before
    entry = doc2["routes"]["personal"]["connects"]
    assert entry["result"] == "pass" and entry["date"] == "2026-12-01"
    assert entry["skipped"]["date"] == "2026-12-11" and entry["skipped"]["reason"] == "connect: needs sign-in"
    # ...and a failed one is not forgiven by a skip either
    red = status.merge(_doc(), "personal", "connects", _res("failed", "2026-12-01"))
    red2 = status.merge(red, "personal", "connects", _res("skipped", "2026-12-11"))
    assert status.route_badge(red2["routes"]["personal"], "personal", TODAY)["color"] == "red"


def test_a_route_never_run_is_grey_not_yet_run():
    for route in ({}, {"connects": {"skipped": {"date": "2026-12-11", "sweep": "s", "reason": "interrupted"}}}):
        badge = status.route_badge(route, "facility", TODAY)
        assert (badge["label"], badge["message"], badge["color"]) == ("facility", "not yet run", "lightgrey")


def test_badge_json_is_a_shields_endpoint_document():
    badge = status.route_badge({"connects": _res("pass")}, "personal", TODAY)
    assert set(badge) == {"schemaVersion", "label", "message", "color", "cacheSeconds"}
    assert badge["schemaVersion"] == 1 and badge["label"] == "personal"
    assert isinstance(badge["message"], str) and badge["message"]
    assert isinstance(badge["cacheSeconds"], int) and badge["cacheSeconds"] >= 300   # shields' own floor
    assert status.badge_file("anvil", "personal") == "anvil-personal.json"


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
    new = status.facility_doc("anvil", "Anvil (renamed)", ["facility", "personal"], ["connects"], 3, old=old)
    assert new["name"] == "Anvil (renamed)" and new["order"] == 3 and new["levels"] == ["connects"]
    assert new["routes"]["personal"]["connects"]["result"] == "pass"
    assert new["routes"]["facility"] == {}
    # a route this checkout's manifest does not list stays, results and all (review round 3: --retire removes one)
    narrower = status.facility_doc("anvil", "Purdue Anvil", ["facility"], ["connects"], 0, old=old)
    assert list(narrower["routes"]) == ["facility", "personal"]
    assert narrower["routes"]["personal"]["connects"]["result"] == "pass"


def test_a_publish_from_a_checkout_that_lacks_a_facility_keeps_its_results():
    """Review round 3, item 2: an older checkout's manifest does not list a facility a newer one added; publishing
    from it keeps that facility's document and badges as they are."""
    from live.manifest import Facility, Route

    fac = Facility("anvil", "Purdue Anvil", "anvil", (Route("facility", "globus"),), ("connects",), 0)
    newer = status.merge(status.facility_doc("stampede3", "TACC Stampede3", ["personal"], ["connects"], 9),
                         "personal", "connects", _res("pass", reason="login node up; login commands answered; "
                                                      "torn down"))
    docs = run.build_docs([fac], [newer], [])
    assert [d["id"] for d in docs] == ["anvil", "stampede3"]
    assert docs[1] == newer


# --------------------------------------------------------------------------------------------- STATUS.md


def test_status_md_renders_every_facility_route_and_level():
    anvil = _doc()
    anvil = status.merge(anvil, "facility", "connects", _res("pass", "2026-12-11"))
    anvil = status.merge(anvil, "personal", "connects", _res("failed", "2026-12-10", reason="connect: endpoint offline"))
    anvil = status.merge(anvil, "personal", "connects", _res("skipped", "2026-12-11", reason="connect: needs sign-in"))
    crux = _doc({"personal": {}}, fid="crux", order=1)
    crux["name"], crux["levels"] = "ALCF Crux", ["connects"]
    md = status.render_status([crux, anvil])   # sorted by the manifest's order
    assert md.index("Purdue Anvil") < md.index("ALCF Crux")
    assert "| Facility | Route | connects | runs | full |" in md
    assert "| Purdue Anvil | facility | passed 2026-12-11 | not yet run | — |" in md   # no `full` on a facility route
    assert "failed 2026-12-10; skipped 2026-12-11" in md
    assert "| ALCF Crux | personal | not yet run | — | — |" in md                      # levels it does not take: —
    assert "connect: endpoint offline" in md                                           # the failure's kind, said
    assert md.endswith("\n")


# --------------------------------------------------------------------------------------------- recolour


def _write_doc(d: Path, doc: dict) -> None:
    (d / "facilities").mkdir(parents=True, exist_ok=True)
    (d / "facilities" / f"{doc['id']}.json").write_text(json.dumps(doc))


def test_recolour_rewrites_badges_by_date_and_is_idempotent(tmp_path):
    doc = status.merge(_doc(), "personal", "connects", _res("pass", "2026-12-01"))
    _write_doc(tmp_path, doc)
    changed = status.recolour(tmp_path, TODAY)
    assert sorted(changed) == ["STATUS.md", "badges/anvil-facility.json", "badges/anvil-personal.json"]
    snap = {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
    assert status.recolour(tmp_path, TODAY) == []                       # the same day: nothing to change
    assert {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()} == snap
    later = dt.date(2027, 1, 15)                                         # 45 days on: the pass turns yellow
    assert status.recolour(tmp_path, later) == ["badges/anvil-personal.json"]
    badge = json.loads((tmp_path / "badges" / "anvil-personal.json").read_text())
    assert (badge["color"], badge["message"]) == ("yellow", "connects · 2026-12-01")
    assert status.recolour(tmp_path, later) == []
    snap = {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
    assert recolour.main([str(tmp_path), "--today", "2027-01-15"]) == 0   # the workflow's call: no change either
    assert {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()} == snap


def test_the_branch_files_are_exactly_what_the_documents_imply(tmp_path):
    """A route or a facility the manifest dropped leaves no stale file behind (round 2, item 2): a rebuild writes what
    the documents imply and deletes every other generated file, and check_tree, strict, then passes."""
    delta = status.facility_doc("delta", "NCSA Delta", ["personal"], ["connects"], 0)
    gone = status.facility_doc("gone", "Gone Cluster", ["personal"], ["connects"], 1)
    status.write_text(tmp_path / "facilities" / "delta.json", status.dumps(delta))
    status.write_text(tmp_path / "facilities" / "gone.json", status.dumps(gone))
    status.write_text(tmp_path / "badges" / "delta-facility.json", status.dumps(
        status.route_badge({}, "facility", TODAY)))   # the route the manifest dropped
    status.recolour(tmp_path, TODAY)
    assert not (tmp_path / "badges" / "delta-facility.json").exists()
    assert _public().check_tree(tmp_path) == []
    status.rebuild(tmp_path, TODAY, docs=[delta])    # `gone` left the manifest
    assert sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*") if p.is_file()) == [
        "STATUS.md", "badges/delta-personal.json", "facilities/delta.json"]
    assert _public().check_tree(tmp_path) == []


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
    assert not any("python" in c for c in api.commands) and not hasattr(connects, "VERSIONS_CMD")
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
    (tmp_path / "README.md").write_text(status.BRANCH_README)
    assert p.check_tree(tmp_path) == []
    (tmp_path / "notes.txt").write_text("hello\n")
    assert any("notes.txt" in x for x in p.check_tree(tmp_path))
    (tmp_path / "notes.txt").unlink()
    (tmp_path / "STATUS.md").write_text(status.render_status([doc]) + "\nby zqlocal\n")
    assert any("STATUS.md" in x for x in p.check_tree(tmp_path))
    status.recolour(tmp_path, TODAY)
    (tmp_path / "badges" / "anvil-personal.json").write_text(json.dumps({"schemaVersion": 1, "label": "personal",
                                                                         "message": "zqlocal", "color": "red",
                                                                         "cacheSeconds": 3600}))
    assert any("anvil-personal" in x for x in p.check_tree(tmp_path))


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


def _one(**over) -> dict:
    fac = {"id": "anvil", "name": "Purdue Anvil", "registry": "anvil", "routes": {"facility": "globus",
           "personal": "key"}, "levels": ["connects"]}
    fac.update(over)
    return {"facilities": [fac]}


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
    for k in ("HPC_BRIDGE_STATE_DIR", "CLAUDE_PLUGIN_DATA", "HPC_BRIDGE_SSH_CONTROL_DIR"):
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
    for k in ("HPC_BRIDGE_STATE_DIR", "CLAUDE_PLUGIN_DATA", "HPC_BRIDGE_SSH_CONTROL_DIR"):
        monkeypatch.setenv(k, "")
    for root in (home / ".hpc-bridge", home / ".hpc-bridge" / "live"):
        assert run.main(["--dry-run", "--root", str(root), "--ssh-control-dir", str(tmp_path / "cm")],
                        ask=lambda p: "") == 2
        assert "~/.hpc-bridge" in capsys.readouterr().out
    assert not any(home.rglob("*"))


# --------------------------------------------------------------------------------------------- never bills (static)


BILLED_NAMES = {"submit_job", "_submit_job", "run_batch", "_run_batch", "open_campaign", "_open_campaign",
                "open_swarm", "_open_swarm", "ensure_endpoint_up", "_ensure_endpoint_up", "_batch_ensure_up",
                "export_handoff", "_export_handoff"}


def test_the_runner_never_names_anything_that_bills():
    """The second line (the first is the runtime guard in the end-to-end sweep): no compute shape, no spend
    confirmation, no Jobs, batches, campaigns, swarms or handoffs anywhere in live/'s source."""
    for path in sorted(LIVE.glob("*.py")):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            where = f"{path.name}:{getattr(node, 'lineno', '?')}"
            if isinstance(node, ast.Name):
                assert node.id not in BILLED_NAMES, where
            if isinstance(node, ast.Attribute):
                assert node.attr not in BILLED_NAMES, where
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                assert node.value not in BILLED_NAMES, where
            if isinstance(node, ast.keyword):
                assert node.arg != "confirm_spend", where
                if node.arg == "shape":
                    assert isinstance(node.value, ast.Constant) and node.value.value == "login", where


# --------------------------------------------------------------------------------------------- a sweep, end to end


MANIFEST_TEXT = """
facilities:
  - {id: anvil, name: Purdue Anvil, registry: anvil, routes: {facility: globus, personal: key}, levels: [connects]}
  - {id: crux, name: ALCF Crux, registry: crux, routes: {facility: globus, personal: mfa}, levels: [connects]}
  - {id: bee, name: Bee Cluster, registry: null, routes: {personal: key}, levels: [connects]}
  - {id: mid, name: Mid Cluster, registry: null, routes: {personal: mfa}, levels: [connects]}
  - {id: gone, name: Gone Cluster, registry: null, routes: {personal: key}, levels: [connects], paused: down for a move}
"""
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
    from hpc_bridge import pool, server, swarm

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
    for k in run.OVERRIDES:   # the runner pops them: each is restored after the test
        monkeypatch.delenv(k, raising=False)
    for k, v in JUNK_ENV.items():
        monkeypatch.setenv(k, v)
    fake_ssh = _FakeSsh({"cruxalias"})
    monkeypatch.setattr(subprocess, "run", fake_ssh)
    hpcb = _Hpcb()
    violations: list[str] = []
    monkeypatch.setattr(server, "_connect_facility",
                        _guard(violations, "_connect_facility", server._connect_facility, hpcb.connect))
    monkeypatch.setattr(server, "_run_shell", _guard(violations, "_run_shell", server._run_shell, hpcb.run_shell,
                                                     _login_only))
    monkeypatch.setattr(server, "_teardown_endpoint",
                        _guard(violations, "_teardown_endpoint", server._teardown_endpoint, hpcb.teardown,
                               lambda args: "an answer given unasked" if any(
                                   args.get(k) for k in ("jobs", "handoffs", "campaigns", "swarms")) else None))
    for name in ("_ensure_endpoint_up", "_run_batch", "_submit_job", "_open_campaign", "_batch_ensure_up",
                 "_export_handoff", "_stop_endpoint"):
        monkeypatch.setattr(server, name, _guard(violations, name, getattr(server, name)))
    monkeypatch.setattr(swarm, "open_swarm", _guard(violations, "open_swarm", swarm.open_swarm))
    monkeypatch.setattr(pool, "open_campaign", _guard(violations, "open_campaign", pool.open_campaign))
    monkeypatch.setattr(run, "globus_login_required", lambda: False)
    monkeypatch.setattr(run, "keep_awake", lambda: False)   # no real caffeinate from a test
    for knob in ("POLL_S", "COLD_POLL_S", "TEARDOWN_POLL_S"):
        monkeypatch.setattr(connects, knob, 0)
    events: list[str] = []
    # the shared sign-ins: a scratch dir standing in for the maintainer's ~/.hpc-bridge/cm (never the real one)
    args = ["--manifest", str(tmp_path / "facilities.yaml"), "--local", str(tmp_path / "facilities.local.yaml"),
            "--root", str(tmp_path / "root"), "--ssh-control-dir", str(tmp_path / "cm"),
            "--results", str(tmp_path / "results")]
    return {"tmp": tmp_path, "hpcb": hpcb, "ssh": fake_ssh, "args": args, "violations": violations, "home": home,
            "events": events, "clock": lambda: events.append("clock") or NOW,
            "ask": lambda p: events.append("ask") or ""}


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

    # the runner's own state, always: hpc-bridge's state dir and plugin data under its root, nothing under HOME, the
    # overrides dropped; its own endpoint names and titles, never the maintainer's
    connects_ = [c for c in hpcb.calls if c[0] == "connect"]
    assert {c[5]["HPC_BRIDGE_STATE_DIR"] for c in connects_} == {str(root / "state")}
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

    badges = {p.stem: json.loads(p.read_text()) for p in (out / "badges").glob("*.json")}
    assert badges["anvil-facility"]["message"] == "connects · 2026-12-11"
    assert badges["anvil-personal"]["color"] == "brightgreen"
    assert (badges["crux-facility"]["message"], badges["crux-facility"]["color"]) == ("failed · 2026-12-11", "red")
    assert badges["crux-personal"]["message"] == "not yet run"
    assert badges["bee-personal"]["color"] == "red" and badges["mid-personal"]["message"] == "not yet run"

    # every public file passes the allow-list, and nothing of the maintainer's (nor any raw text) is in it
    assert _public().check_tree(out) == []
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
def test_a_second_sweep_that_is_skipped_leaves_the_badges_as_they_were(sweep_world, monkeypatch):
    w = sweep_world
    run.main(w["args"] + ["--only", "anvil"], ask=lambda p: "", clock=lambda: NOW)
    out = w["tmp"] / "results"
    before = (out / "badges" / "anvil-personal.json").read_text()
    # the next day the key login is refused: a sign-in problem, so `skipped`
    from hpc_bridge import server
    from hpc_bridge.models import ConnectFacilityResult

    async def refused(app, facility, ssh_host=None, details=None, route=None):
        if facility == "anvil":
            return ConnectFacilityResult(phase="needs_account", facility=facility)
        return ConnectFacilityResult(phase="failed", facility=facility, notice="NO SSH ACCESS to anvil as zqremote")

    monkeypatch.setattr(server, "_connect_facility", refused)
    run.main(w["args"] + ["--only", "anvil"], ask=lambda p: "", clock=lambda: NOW + dt.timedelta(days=1))
    assert (out / "badges" / "anvil-personal.json").read_text() == before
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
def test_only_and_levels_beyond_connects_are_checked(sweep_world, capsys):
    w = sweep_world
    assert run.main(w["args"] + ["--only", "nosuch"], ask=lambda p: "", clock=lambda: NOW) == 2
    assert run.main(w["args"] + ["--level", "runs"], ask=lambda p: "", clock=lambda: NOW) == 2
    assert "stage 1" in capsys.readouterr().out
    assert not w["hpcb"].calls


@SWEEP
def test_no_globus_login_stops_before_anything(sweep_world, monkeypatch, capsys):
    w = sweep_world
    monkeypatch.setattr(run, "globus_login_required", lambda: True)
    assert run.main(w["args"], ask=lambda p: "", clock=lambda: NOW) == 2
    assert "Globus" in capsys.readouterr().out
    assert not w["hpcb"].calls and not (w["tmp"] / "results").exists()


@SWEEP
def test_a_kept_document_this_checkout_does_not_know_passes_through_unless_changed(sweep_world, capsys):
    """Review round 4, item 3: a document a newer checkout published (here, stage 2's evidence key `reconciled`) is
    already public. One this run does not change passes through as origin has it, and STATUS.md and the badges render
    only what this checkout knows; one this run would change must validate after the change, or the run refuses
    (this checkout is older); retiring one is allowed (a removal cannot leak)."""
    w = sweep_world
    out = w["tmp"] / "results"
    login = "login node up; login commands answered; torn down"
    aurora = status.merge(status.facility_doc("aurora", "ALCF Aurora", ["personal"], ["connects", "runs"], 8),
                          "personal", "runs", _res("pass", "2026-12-10", reason=login, evidence={"reconciled": 1}))
    status.rebuild(out, TODAY, docs=[aurora])
    before = (out / "facilities" / "aurora.json").read_bytes()
    assert run.main(w["args"] + ["--only", "anvil"], ask=lambda p: "", clock=lambda: NOW) == 0
    assert (out / "facilities" / "aurora.json").read_bytes() == before        # as origin had it
    assert "reconciled" not in (out / "STATUS.md").read_text()
    assert not any("reconciled" in p.read_text() for p in (out / "badges").glob("*.json"))
    assert json.loads((out / "badges" / "aurora-personal.json").read_text())["message"] == "runs · 2026-12-10"
    assert _public().check_tree(out, origin=[aurora]) == []
    assert _public().check_tree(out)   # strict without the origin it came from
    # a newer document this run WOULD change: bee's personal route has stage 2's key on its `runs` result
    docs = status.load_docs(out)
    bee = next(d for d in docs if d["id"] == "bee")
    bee["routes"]["personal"]["runs"] = _res("pass", "2026-12-10", reason=login, evidence={"reconciled": 1})
    status.rebuild(out, TODAY, docs=docs)
    kept = (out / "facilities" / "bee.json").read_bytes()
    capsys.readouterr()
    assert run.main(w["args"] + ["--only", "bee"], ask=lambda p: "", clock=lambda: NOW + dt.timedelta(days=1)) == 3
    assert "this checkout is older than the results on facility-status: update it" in capsys.readouterr().out
    assert (out / "facilities" / "bee.json").read_bytes() == kept
    # ...and retiring the newer one is allowed
    assert run.main(w["args"][:-2] + ["--results", str(out), "--retire", "aurora"], ask=lambda p: "",
                    clock=lambda: NOW) == 0
    assert not (out / "facilities" / "aurora.json").exists() and not (out / "badges" / "aurora-personal.json").exists()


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
    <its pid>` (it ends with the runner); elsewhere, or if it cannot start, nothing changes."""
    spawned = []
    assert run.keep_awake("darwin", lambda argv, **kw: spawned.append(argv)) is True
    assert spawned == [["caffeinate", "-i", "-w", str(os.getpid())]]
    assert run.keep_awake("linux", lambda argv, **kw: spawned.append(argv)) is False and len(spawned) == 1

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
    later = NOW + dt.timedelta(days=45)   # published 45 days on: the badges are coloured by TODAY, not the sweep's day
    assert run.main(w["args"] + ["--apply", str(mine), "--push"], ask=lambda p: pytest.fail("asked"),
                    clock=lambda: later) == 0
    assert len(w["hpcb"].calls) == calls_before   # nothing run: only published
    pushed = json.loads(_git(w["repo"], "show", "origin/facility-status:facilities/anvil.json"))
    assert pushed["routes"]["personal"]["connects"]["result"] == "pass"
    badge = json.loads(_git(w["repo"], "show", "origin/facility-status:badges/anvil-personal.json"))
    assert (badge["message"], badge["color"]) == ("connects · 2026-12-11", "yellow")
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


@SWEEP
def test_retire_removes_a_route_or_a_facility_on_purpose_and_dry_run_says_what(git_world, capsys):
    """The one way a route or a facility leaves the branch (review round 3, item 2): its results, its document and
    its badges go; nothing else changes; --dry-run only says what would."""
    w = git_world
    assert run.main(w["args"] + ["--only", "anvil,bee", "--push"], ask=lambda p: "", clock=lambda: NOW) == 1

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
    assert before - after == {"badges/anvil-facility.json", "badges/bee-personal.json", "facilities/bee.json"}
    anvil = json.loads(_git(w["repo"], "show", "origin/facility-status:facilities/anvil.json"))
    assert list(anvil["routes"]) == ["personal"] and anvil["routes"]["personal"]["connects"]["result"] == "pass"
    assert "retire" in _git(w["repo"], "log", "-1", "--format=%s", "origin/facility-status")
    for unknown in ("nosuch", "anvil:nosuch", "anvil:facility"):   # the last: gone already
        assert run.main(w["args"] + ["--retire", unknown], ask=lambda p: "", clock=lambda: NOW) == 2, unknown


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
    assert _public().check_tree(w["tmp"] / "root" / "facility-status") == []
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
    badge = json.loads(_git(w["repo"], "show", "origin/facility-status:badges/bee-personal.json"))
    assert badge["message"] == "not yet run"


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


def test_every_readme_badge_is_a_manifest_route():
    """The README lists only the routes whose check has passed (the maintainer, 2026-12-11: "the badges for facilities
    that are known good"); a route joins once a sweep passes it. So every badge it shows is a manifest route — never a
    typo or a retired one — and the table is not empty; the manifest may hold more than it shows."""
    import re

    readme = (REPO / "README.md").read_text()
    shown = re.findall(r"facility-status/badges/([a-z0-9-]+)\.json", readme)
    facilities = manifest.load_manifest(manifest.MANIFEST, registry=_registry())
    routes = {f"{f.id}-{r.name}" for f in facilities for r in f.routes}
    assert shown and len(shown) == len(set(shown)), shown          # each route once
    assert set(shown) <= routes, set(shown) - routes
    assert "facility-status/STATUS.md" in readme
