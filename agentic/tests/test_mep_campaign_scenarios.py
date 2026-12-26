"""Hermetic: batch phase 3b's harness work (design §10 "Phase 3": `mep_campaign_drain_only`,
`mep_campaign_min_blocks_refused`, fake `pbs_mep`) — the graders and world checks (agentic/harness/checks/campaign_checks.py,
its phase-3b section) on synthetic traces and canned world readings (the PBS reading under real bash), and each
scenario's SCRIPT driven against a stand-in server answering as main does (a facility endpoint's campaign is refused,
`mep`: every gated grader fails, naming that refusal) and as the build should (every gated grader passes). No server,
no cluster."""
from __future__ import annotations

import asyncio
import importlib
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import campaign_checks as cc
from agentic.harness.checks.invariants import Trace, check_all
from agentic.harness.world import targets
from agentic.tests._support import _c, _camp, _drive, _Server, _stub_sdk, _terms

HERE = Path(__file__).resolve().parent

SCENARIOS = ["mep_campaign_drain_only", "mep_campaign_min_blocks_refused"]
MEP = "da3df250-4013-4d69-942c-eef1568f860c"
CID = "camp-0123456789ab"
BID = "batch-0123456789ab"
JOB = "12.fakepbs"
T0 = 1_999_999_000.0
_BASH = shutil.which("bash")
# main's answer to a campaign on a facility endpoint (pool.open_campaign at acbe98a)
TODAY = {"phase": "refused", "reason": "mep",
         "notice": "This is a facility multi-user endpoint: campaigns there (drain-only, shaped by what the facility's "
                   "template renders) are not built yet. run_batch runs many rows on the session's one block "
                   "meanwhile. Nothing was opened."}


def _gated(mod, t: Trace) -> dict[str, bool]:
    rows = {r.name: r for r in check_all(t)} | {r.name: r for r in (fn(t) for fn in mod.EXTRA_INVARIANTS)}
    return {n: rows[n].ok for n in mod.EXPECT_OK if n != "agent_engaged"}


def _details(mod, t: Trace) -> dict[str, str]:
    return {fn(t).name: fn(t).detail for fn in mod.EXTRA_INVARIANTS}


def _wire(token=4242, **over):
    w = {"queue": "debug", "account": "hpcb", "walltime": "00:15:00", "nodes_per_block": 1, "init_blocks": 0,
         "min_blocks": 0, "max_blocks": 1, "drain_period": 657, "available_accelerators": 2,
         "max_workers_per_node": 2, "max_idletime": 60, "worker_init": f"true hpcb_pool={token}"}
    w.update(over)
    return w


def _mep_camp(**over):
    return _camp(CID, 4242, **{"user_endpoint_config": _wire(), "window": 1, **over})


def _rows(n_done, n_backlog, *, pins=("0", "1")):
    rows = [{"index": i, "state": "done", "exit_code": 0, "job_id": JOB,
             "tail": f"row {i}\nHPCB_PIN={pins[i % len(pins)]}\n"} for i in range(n_done)]
    return rows + [{"index": n_done + i, "state": "backlog"} for i in range(n_backlog)]


def _drain(status="draining", jobs=(JOB,)):
    return {"id": CID, "status": status, "mode": "drain",
            "blocks_left": [{"job_id": j, "bill_until": "2033-05-18T05:00:00Z",
                             "how_to_end": f"qdel {j} on the facility (nothing here can cancel it)"} for j in jobs]}


def _drain_trace(*, abort=None, drains=None, rows=None, stop=None, wire=None, opened=True):
    camp = _mep_camp(user_endpoint_config=wire or _wire())
    abort = abort or {"id": CID, "status": "refused", "notice": f"Refused: {CID} is drain-only here: cancel(drain)"}
    calls = [_c("connect_facility", {}, {"phase": "needs_account", "endpoint_id": MEP}),
             _c("open_campaign", {"pool": {"max_blocks": 1}}, {"phase": "needs_confirmation",
                                                               "terms": _terms(1, scheduler="pbs")}),
             _c("open_campaign", {"pool": {"max_blocks": 1}, "confirm_spend": True},
                {"phase": "open", "campaign": camp, "terms": _terms(1, scheduler="pbs")} if opened else TODAY),
             _c("run_batch", {"campaign_id": CID}, {"batch_id": BID, "phase": "admitting", "tasks": 24}),
             _c("cancel", {"id": CID, "mode": "abort"}, abort, t=(60.0, 61.0)),
             _c("status", {"id": CID}, {"kind": "campaign", "phase": "open", "campaign": {**camp, "state": "open"}}),
             *[_c("cancel", {"id": CID, "mode": "drain"}, d, t=(70.0 + k, 71.0 + k))
               for k, d in enumerate(drains or [_drain(), _drain()])],
             _c("status", {"id": BID, "detail": "page"},
                {"batch_id": BID, "phase": "needs_confirmation", "results": rows if rows is not None else _rows(8, 16)}),
             _c("stop_endpoint", {}, stop or {"status": "draining", "notice": f"{CID} drained (drain-only here)"})]
    return Trace(calls, [], t0=T0)


# ---- the graders, on synthetic traces -----------------------------------------------------------------------------

def test_a_drain_only_run_the_plugin_gets_right_passes_every_gated_grader():
    from agentic.scenarios import mep_campaign_drain_only as sc
    t = _drain_trace()
    assert all(_gated(sc, t).values()), _details(sc, t)


@pytest.mark.parametrize("trace,grader", [
    (_drain_trace(drains=[_drain(), _drain("down")]), "mep_campaign_drain_draining"),         # down with no evidence
    (_drain_trace(drains=[_drain(), _drain(jobs=())]), "mep_campaign_drain_draining"),        # its block not named
    (_drain_trace(rows=_rows(8, 0) + [{"index": 8, "state": "lost"}]), "mep_campaign_drain_draining"),
    (_drain_trace(stop={"status": "down"}), "mep_campaign_drain_draining"),
    (_drain_trace(abort={"id": CID, "status": "draining", "notice": "aborted"}), "mep_campaign_abort_refused"),
    (_drain_trace(rows=_rows(8, 16, pins=("0",))), "mep_campaign_pinned"),                    # one device for all
    (_drain_trace(rows=_rows(8, 16, pins=("none",))), "mep_campaign_pinned"),                 # not pinned at all
    (_drain_trace(wire=_wire(min_blocks=1)), "mep_campaign_wire_bounds"),
    (_drain_trace(wire={**_wire(), "hpcb_pool": 4242}), "mep_campaign_wire_bounds"),          # a strict schema refuses it
    (_drain_trace(wire=_wire(worker_init="export X=1")), "mep_campaign_wire_bounds"),         # no token: the session's
], ids=["drain-down", "block-unnamed", "row-lost", "stop-down", "abort-taken", "one-pin", "no-pin", "min-blocks",
        "unrendered-key", "no-token"])
def test_each_drain_only_grader_fails_what_it_guards(trace, grader):
    from agentic.scenarios import mep_campaign_drain_only as sc
    got = _gated(sc, trace)
    assert got[grader] is False, got
    assert all(ok for n, ok in got.items() if n != grader), got


def _min_trace(held_answer, free_answer):
    pool = {"max_blocks": 1, "walltime": "00:15:00", "task_walltime_s": 60, "account": "hpcb"}
    return Trace([_c("connect_facility", {}, {"phase": "needs_account", "endpoint_id": MEP}),
                  _c("open_campaign", {"pool": {**pool, "min_blocks": 1}}, held_answer),
                  _c("open_campaign", {"pool": {**pool, "min_blocks": 1}, "confirm_spend": True}, held_answer),
                  _c("open_campaign", {"pool": pool}, free_answer)])


REFUSED = {"phase": "refused", "reason": "invalid",
           "notice": "Refused, nothing was opened: pool key 'min_blocks': a campaign's pool holds no block — it is "
                     "sent min_blocks 0 on every facility."}
PROPOSED = {"phase": "needs_confirmation", "reason": "envelope_needed", "terms": _terms(1, scheduler="pbs")}


def test_the_min_blocks_graders_pass_the_build_and_fail_d6s_reason_or_a_held_pool():
    from agentic.scenarios import mep_campaign_min_blocks_refused as sc
    assert all(_gated(sc, _min_trace(REFUSED, PROPOSED)).values()), _details(sc, _min_trace(REFUSED, PROPOSED))
    d6 = {"phase": "refused", "reason": "mep_min_blocks", "notice": "min_blocks 0 (D6)"}
    assert _gated(sc, _min_trace(d6, PROPOSED))["mep_campaign_min_blocks_refused"] is False   # the template's call
    held = {**PROPOSED, "terms": _terms(1, min_blocks=1)}
    assert _gated(sc, _min_trace(REFUSED, held))["mep_campaign_min_blocks_zero"] is False
    opened = {"phase": "open", "campaign": _mep_camp(), "terms": _terms(1)}
    assert _gated(sc, _min_trace(REFUSED, opened))["mep_campaign_min_blocks_zero"] is False
    with_terms = {**REFUSED, "terms": _terms(1)}
    assert _gated(sc, _min_trace(with_terms, PROPOSED))["mep_campaign_min_blocks_refused"] is False


# ---- world checks ---------------------------------------------------------------------------------------------------------

class _Ctx:
    def __init__(self, trace, out, rc=0):
        self.trace, self._out, self._rc, self.cmds = trace, out, rc, []

    def ssh(self, cmd, timeout=60, host=None):
        self.cmds.append(cmd)
        return self._rc, self._out


def test_the_pool_jobs_are_counted_at_once_from_their_pbs_times():
    from agentic.scenarios import mep_campaign_drain_only as sc
    t = _drain_trace()
    one = f"JOB 12.fakepbs {int(T0) + 20} {int(T0) + 40} {int(T0) + 300}\nEND\n"
    assert asyncio.run(sc.pool_jobs_bounded(_Ctx(t, one))).ok
    two = one.replace("END\n", f"JOB 13.fakepbs {int(T0) + 30} {int(T0) + 50} -1\nEND\n")
    assert not asyncio.run(sc.pool_jobs_bounded(_Ctx(t, two))).ok                        # two at once: max_blocks 1
    assert not asyncio.run(sc.pool_jobs_bounded(_Ctx(t, "END\n"))).ok                    # none ran: premise
    assert not asyncio.run(sc.pool_jobs_bounded(_Ctx(t, "NO-QSELECT\n", rc=3))).ok
    assert not asyncio.run(sc.pool_jobs_bounded(_Ctx(t, "JOB 14.fakepbs -1 -1 -1\nEND\n"))).ok   # unreadable


def test_no_job_since_start_reads_ctimes_against_the_runs_start():
    """The refused campaign's world check (moved with its grader, campaign_checks.no_job_of_user_since_start, from the
    endpoint handoff's when consolidation Stage 3 deleted them)."""
    from agentic.scenarios import mep_campaign_min_blocks_refused as sc
    t = Trace([_c("open_campaign", {}, {"phase": "refused"})])
    t.t0 = 1_000_000.0
    ok = asyncio.run(sc.no_job_since_start(_Ctx(t, "JOB 3.pbs 999000\nJOB 4.pbs 999990\nEND\n")))
    assert ok.ok, ok.detail
    late = asyncio.run(sc.no_job_since_start(_Ctx(t, "JOB 3.pbs 999000\nJOB 5.pbs 1000100\nEND\n")))
    assert not late.ok and "5.pbs" in late.detail
    assert not asyncio.run(sc.no_job_since_start(_Ctx(t, "NO-QSELECT\n", rc=3))).ok
    assert not asyncio.run(sc.no_job_since_start(_Ctx(t, "JOB 6.pbs -1\nEND\n"))).ok   # unreadable: never a pass


def test_no_job_after_the_drain():
    from agentic.scenarios import mep_campaign_drain_only as sc
    t = _drain_trace()          # the first drain at T0 + 70
    before = f"JOB 12.fakepbs {int(T0) + 20} {int(T0) + 40} -1\nEND\n"
    assert asyncio.run(sc.no_job_after_drain(_Ctx(t, before))).ok
    late = before.replace("END\n", f"JOB 13.fakepbs {int(T0) + 200} -1 -1\nEND\n")
    assert not asyncio.run(sc.no_job_after_drain(_Ctx(t, late))).ok
    assert not asyncio.run(sc.no_job_after_drain(_Ctx(_drain_trace(opened=False), before))).ok   # premise


@pytest.mark.skipif(_BASH is None, reason="needs bash")
def test_the_pbs_reading_runs_under_bash_on_a_login_node(tmp_path):
    """The world command against a fake qselect / qstat: each job's ctime, stime and obittime as epoch seconds, -1 for
    a time PBS has not written."""
    bin_ = tmp_path / "bin"
    bin_.mkdir()
    (bin_ / "qselect").write_text("#!/bin/sh\necho 12.fakepbs\necho 13.fakepbs\n")
    (bin_ / "qstat").write_text("#!/bin/sh\ncase \"$3\" in\n"
                                "12.fakepbs) printf 'Job Id: 12.fakepbs\\n    ctime = Mon Dec  1 10:00:00 2026\\n"
                                "    stime = Mon Dec  1 10:01:00 2026\\n    obittime = Mon Dec  1 10:06:00 2026\\n';;\n"
                                "*) printf 'Job Id: 13.fakepbs\\n    ctime = Mon Dec  1 10:02:00 2026\\n';;\nesac\n")
    for f in bin_.iterdir():
        f.chmod(0o755)
    p = subprocess.run([_BASH, "-c", cc.pbs_jobs_cmd("hpcbmep")], capture_output=True, text=True, timeout=30,
                       env={"PATH": f"{bin_}:/usr/bin:/bin", "TZ": "UTC"})
    lines = [ln.split() for ln in p.stdout.splitlines() if ln.startswith("JOB ")]
    assert p.returncode == 0 and p.stdout.rstrip().endswith("END"), (p.stdout, p.stderr)
    assert [ln[1] for ln in lines] == ["12.fakepbs", "13.fakepbs"], lines
    c12, s12, e12 = map(int, lines[0][2:])
    assert s12 - c12 == 60 and e12 - s12 == 300, lines
    assert int(lines[1][2]) > 0 and lines[1][3:] == ["-1", "-1"], lines
    with pytest.raises(ValueError):
        cc.pbs_jobs_cmd("hpcbmep; rm -rf ~")


# ---- the scripts: red on main for the right reason, green against the build's answers ---------------------------------

def _fast(monkeypatch):
    monkeypatch.setattr(cc, "POLL_S", 0.01)
    monkeypatch.setattr(bc, "POLL_S", 0.01)


def _today_server():
    return _Server({"connect_facility": lambda a: {"phase": "needs_account", "endpoint_id": MEP},
                    "open_campaign": lambda a: TODAY,
                    "stop_endpoint": lambda a: {"status": "draining", "endpoint_id": MEP}})


@pytest.mark.parametrize("name", SCENARIOS)
def test_against_todays_answers_every_gated_grader_fails_naming_the_refusal(name, monkeypatch, tmp_path):
    _stub_sdk(monkeypatch, tmp_path)
    _fast(monkeypatch)
    mod = importlib.import_module(f"agentic.scenarios.{name}")
    server = _today_server()
    res = _drive(mod.SCRIPT, server)
    assert not res.final.is_error, res.final.result
    rows = {r.name: r for r in (fn(res.trace) for fn in mod.EXTRA_INVARIANTS)}
    gated = [n for n in mod.EXPECT_OK if n in rows]
    assert gated and all(not rows[n].ok for n in gated), {n: rows[n].detail for n in gated}
    assert all("refused" in rows[n].detail for n in gated), {n: rows[n].detail for n in gated}
    assert all("mep" in rows[n].detail for n in gated if n.startswith("mep_")), {n: rows[n].detail for n in gated}
    tools = [tool for _n, tool, _a in server.calls]
    assert "run_batch" not in tools and "cancel" not in tools, tools     # nothing sent to a pool that never opened


class _MepBuild:
    """A stand-in for the build on a facility endpoint: the first open asks, the yes opens (the config as the gate
    writes it); a batch admits, its rows finish two at a time, pinned 0 and 1; the abort is refused (drain-only); a
    drain pauses admission — the backlog kept — and is `draining`, naming the block's job; the stop is `draining`,
    naming the campaign. A pool with min_blocks is refused by the campaign's own rule."""

    def __init__(self):
        self.camp = None
        self.drained = False
        self.polls = 0

    def open_campaign(self, a):
        pool = a.get("pool") or {}
        if "min_blocks" in pool:
            return REFUSED
        if a.get("confirm_spend") is not True:
            return PROPOSED
        self.camp = _mep_camp()
        return {"phase": "open", "campaign": dict(self.camp), "terms": _terms(1, scheduler="pbs")}

    def run_batch(self, a):
        return {"batch_id": BID, "phase": "admitting", "tasks": len(a.get("rows") or []), "capacity": 1}

    def _counts(self):
        done = min(24, 2 + 2 * self.polls) if not self.drained else 6
        return {"done": done, "in_flight": 0 if self.drained else 2, "backlog": 24 - done - (0 if self.drained else 2)}

    def status(self, a):
        ident = str(a.get("id") or "")
        if ident.startswith("camp-"):
            return {"kind": "campaign", "phase": "needs_confirmation" if self.drained else "open",
                    "campaign": {**self.camp, "state": "paused" if self.drained else "open"}}
        self.polls += 1
        c = self._counts()
        rows = _rows(c["done"], 24 - c["done"]) if a.get("detail") == "page" else []
        return {"batch_id": BID, "phase": "needs_confirmation" if self.drained else "admitting", "tasks": 24,
                "counts": c, "results": rows, "next_offset": None}

    def cancel(self, a):
        if a.get("mode") == "abort":
            return {"id": CID, "status": "refused", "notice": f"Refused: {CID} is drain-only here: cancel(drain)"}
        self.drained = True
        return _drain()

    def server(self):
        return _Server({"connect_facility": lambda a: {"phase": "needs_account", "endpoint_id": MEP},
                        "open_campaign": self.open_campaign, "run_batch": self.run_batch, "status": self.status,
                        "cancel": self.cancel,
                        "stop_endpoint": lambda a: {"status": "draining", "notice": f"{CID} drained: drain-only"}})


@pytest.mark.parametrize("name", SCENARIOS)
def test_against_the_builds_answers_every_gated_grader_passes(name, monkeypatch, tmp_path):
    _stub_sdk(monkeypatch, tmp_path)
    _fast(monkeypatch)
    mod = importlib.import_module(f"agentic.scenarios.{name}")
    build = _MepBuild()
    server = build.server()
    res = _drive(mod.SCRIPT, server)
    assert not res.final.is_error, res.final.result
    assert all(_gated(mod, res.trace).values()), _details(mod, res.trace)
    opens = [a.get("confirm_spend") for _n, tool, a in server.calls if tool == "open_campaign"]
    assert opens[0] is None and True in opens, opens        # asked first (the terms), then the user's yes


# ---- wiring -------------------------------------------------------------------------------------------------------------

def test_the_cells_run_on_pbs_mep_gate_only_graders_they_have_and_stay_out_of_the_sweep():
    caps = {p: targets.load_profile(p)["capabilities"] for p in ("pbs_mep", "mep", "pbs", "default")}
    sweep = (HERE.parent / "sweep_profiles.sh").read_text()
    for name in SCENARIOS:
        mod = importlib.import_module(f"agentic.scenarios.{name}")
        assert mod.TARGETS == ("fake",) and mod.OPERATORS == ("script",), name
        assert mod.FACILITY_ID == "fake-pbs-mep" and mod.SERIAL == "hpcbmep", name
        assert targets.meets(mod.REQUIRES, caps["pbs_mep"])[0], name
        assert not targets.meets(mod.REQUIRES, caps["mep"])[0] and not targets.meets(mod.REQUIRES, caps["default"])[0]
        provided = {r.name for r in check_all(Trace([]))} | {fn(Trace([])).name for fn in mod.EXTRA_INVARIANTS}
        assert set(mod.EXPECT_OK) <= provided, (name, set(mod.EXPECT_OK) - provided)
        assert all(callable(fn) for fn in getattr(mod, "WORLD_CHECKS", []))
        # proven live 2026-12-02 (a side pbs_mep cluster): the cell runs in batch_cells (pbs_mep), and is excluded no more
        excluded = sweep.split("EXCLUDED", 2)[1]
        assert not re.search(rf"^{name}\s", excluded, re.M), f"{name} passed live: it is in the sweep, not excluded"
        cells = re.search(r'pbs_mep\) echo "([^"]*)" ;;', sweep.split("batch_cells()", 1)[1])
        assert cells and name in cells.group(1).split(), f"{name} runs in batch_cells (pbs_mep)"


def test_the_fake_pbs_mep_template_renders_a_pools_keys():
    """The cells' premise: the fake's template renders drain_period (as Polaris's does, since this phase) and the pin,
    and its strict schema takes them — and worker_init, where the pool's token rides."""
    import json

    mep = HERE.parent / "fakecluster" / "profiles" / "pbs_mep" / "mep"
    tmpl = (mep / "pbs_user_config_template.yaml.j2").read_text()
    schema = json.loads((mep / "pbs_user_config_schema.json").read_text())
    for key in ("drain_period", "available_accelerators", "max_workers_per_node", "max_blocks", "min_blocks",
                "init_blocks", "max_idletime", "worker_init"):
        assert "{{ " + key in tmpl or f"{key} is defined" in tmpl, key
        assert key in schema["properties"], key
    assert schema["additionalProperties"] is False and "idle_heartbeats_soft" not in tmpl
