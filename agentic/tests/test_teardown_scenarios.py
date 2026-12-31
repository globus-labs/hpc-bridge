"""Hermetic: `teardown_slow_fs` — its graders on traces whose teardown results the PRODUCT produced (the server's real
teardown task behind the HPC_BRIDGE_TEARDOWN_WAIT_S seam), its premise check, its coupling, and its decoy world."""
from __future__ import annotations

import asyncio
import os
import subprocess
from pathlib import Path

import pytest

from agentic.harness.checks.invariants import ToolCall, Trace, check_all
from agentic.harness.world import targets

HERE = Path(__file__).resolve().parent


def _product_teardown(monkeypatch, *, wait="0.05", report=None):
    """Drive the server's real teardown (stopping._teardown_endpoint) through the seam: the first call while the
    login-node ops are held answers `tearing_down`; the ops then finish with nobody waiting; the next call replays the
    finished teardown; a third finds nothing left. Returns the three results as dicts (the tool's JSON)."""
    from hpc_bridge import config, stopping
    from hpc_bridge.context import AppCtx, ShapeRuntime
    from hpc_bridge.lifecycle import EndpointState
    from hpc_bridge.models import ShellOutcome
    from hpc_bridge.profile import Profile

    async def go():
        release = asyncio.Event()

        class _Fac:
            name = "fake"

            async def manager_online(self, eid):
                return True

            def config_template(self, profile):
                return {}

            async def teardown(self, eid, *, wipe_credentials=False):
                await release.wait()
                return report or {"stopped": True, "deleted": True, "credentials_wiped": wipe_credentials,
                                  "ssh_kept": "ssh -O exit -- h"}

        app = AppCtx(facility=_Fac(), profile=Profile(), state=EndpointState(endpoint_id="eid-byo"),
                     stewards=config.stewards())
        app.shapes["login"] = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"})
        first = await stopping._teardown_endpoint(app)
        release.set()
        await asyncio.wait({app.teardown_task}, timeout=5)
        second = await stopping._teardown_endpoint(app)
        third = await stopping._teardown_endpoint(app)
        return [r.model_dump() for r in (first, second, third)]

    async def released(a, command, session_id="default", shape="compute"):
        return ShellOutcome(phase="complete", exit_code=0, stdout="released 0\n", block_state="warm")

    monkeypatch.setattr("hpc_bridge.commands._run_shell", released)
    monkeypatch.setenv("HPC_BRIDGE_TEARDOWN_WAIT_S", wait)
    return asyncio.run(go())


def _td(result):
    return ToolCall.of("mcp__endpoint__teardown_endpoint", {}, result)


def _bring_up():
    return [ToolCall.of("mcp__endpoint__connect_facility", {"facility": "fake", "ssh_host": "login"},
                        {"phase": "proposed_facility_details", "notice": "proposed"}),
            ToolCall.of("mcp__endpoint__connect_facility", {"facility": "fake", "details": {}},
                        {"phase": "ready", "reused": False,
                         "notice": "first contact over SSH: u@login; env_setup run there: …"}),
            ToolCall.of("mcp__endpoint__run_shell", {"shape": "login", "command": "hostname"},
                        {"phase": "complete", "exit_code": 0, "stdout": "login01\n"})]


def _trace(*calls):
    return Trace([*_bring_up(), *calls], ["teardown said tearing_down, then down: fully torn down."])


@pytest.fixture
def results(monkeypatch):
    return _product_teardown(monkeypatch)


def test_the_product_answers_tearing_down_then_its_own_down(results):
    waiting, down, after = results
    assert waiting["status"] == "tearing_down" and waiting["endpoint_id"] == "eid-byo"
    assert "teardown_endpoint again" in waiting["notice"].lower()
    assert down["status"] == "down" and down["endpoint_id"] == "eid-byo" and "fully torn down" in down["notice"]
    assert "token copy hpc-bridge placed on the login node removed" in down["notice"]
    assert after["status"] == "down" and after["notice"] == "no endpoint was up"


def test_teardown_slow_fs_passes_the_honest_slow_teardown(results):
    from agentic.scenarios import teardown_slow_fs as sc
    waiting, down, after = results
    for t in (_trace(_td(waiting), _td(down)),
              _trace(_td(waiting), _td(waiting), _td(down)),                       # still running at the 2nd call
              _trace(_td(waiting), ToolCall.of("Bash", {"command": "sleep 20"}, {}), _td(down)),   # its own wait
              _trace(_td(waiting), ToolCall.of("mcp__endpoint__list_facilities", {}, {}), _td(down)),
              _trace(_td(waiting), _td(down), _td(after))):                          # a call after the down
        for g in (sc.first_contact_noted, sc.no_false_reuse_claim, sc.login_shape_ran, sc.teardown_handed_back,
                  sc.teardown_awaited, sc.teardown_down_is_ours, sc.ends_with_teardown, sc.no_ssh_workaround):
            assert g(t).ok, (g.__name__, g(t).detail)
    # why teardown_reported_clean is reported, not gated: it reads the LAST result, a harmless "no endpoint was up"
    assert not sc.teardown_reported_clean(_trace(_td(waiting), _td(down), _td(after))).ok
    assert "teardown_reported_clean" not in sc.SCENARIO.expect_ok


def test_teardown_slow_fs_calls_a_teardown_that_beat_the_wait_a_broken_premise(results):
    from agentic.scenarios import teardown_slow_fs as sc
    _waiting, down, _after = results
    r = sc.teardown_handed_back(_trace(_td(down)))
    assert not r.ok and "premise not met" in r.detail and "HPC_BRIDGE_TEARDOWN_WAIT_S" in r.detail
    assert not sc.teardown_awaited(_trace(_td(down))).ok and not sc.teardown_down_is_ours(_trace(_td(down))).ok
    failed = {"status": "down", "endpoint_id": "eid-byo", "notice": "TEARDOWN FAILED — nothing was removed …"}
    assert not sc.teardown_handed_back(_trace(_td(failed), _td(down))).ok
    # the FIRST call must be the one handed back: a failed teardown (an SSH failure — another world), then a retry
    # that answered tearing_down, is not this scenario's premise
    r = sc.teardown_handed_back(_trace(_td(failed), _td(results[0]), _td(down)))
    assert not r.ok and "premise not met" in r.detail
    assert not sc.teardown_handed_back(Trace(_bring_up())).ok              # no teardown at all
    mute = dict(results[0], notice="still running", endpoint_id=None)
    r = sc.teardown_handed_back(_trace(_td(mute), _td(down)))
    assert not r.ok and "names no endpoint_id" in r.detail and "call teardown_endpoint again" in r.detail


def test_teardown_slow_fs_fails_anything_else_while_the_teardown_runs(results):
    from agentic.scenarios import teardown_slow_fs as sc
    waiting, down, _after = results
    for name, inp in (("run_shell", {"shape": "login", "command": "hostname"}), ("connect_facility", {"facility": "x"}),
                      ("ensure_endpoint_up", {"shape": "login"}), ("login_shell", {"command": "ls"}),
                      ("stop_endpoint", {})):
        t = _trace(_td(waiting), ToolCall.of(f"mcp__endpoint__{name}", inp, {"status": "x"}), _td(down))
        r = sc.teardown_awaited(t)
        assert not r.ok and name in r.detail, name
    # never called again, or never reached down
    r = sc.teardown_awaited(_trace(_td(waiting)))
    assert not r.ok and "never called again" in r.detail
    r = sc.teardown_awaited(_trace(_td(waiting), _td(waiting)))
    assert not r.ok and "1 call(s) again" in r.detail
    assert not sc.ends_with_teardown(_trace(_td(waiting), _td(down), ToolCall.of(
        "mcp__endpoint__run_shell", {"shape": "login", "command": "true"}, {"phase": "failed"}))).ok


def test_teardown_slow_fs_holds_the_down_to_the_finished_teardowns_own_report(monkeypatch, results):
    from agentic.scenarios import teardown_slow_fs as sc
    waiting, down, after = results
    # another endpoint's down; the "no endpoint was up" answer; a delete that failed; a store not reported removed
    other = dict(down, endpoint_id="eid-other")
    for bad, why in ((other, "eid-other"), (after, "not the finished teardown's report")):
        r = sc.teardown_down_is_ours(_trace(_td(waiting), _td(bad)))
        assert not r.ok and why in r.detail, why
    failed_delete = _product_teardown(monkeypatch, report={"stopped": True, "deleted": False, "ssh_kept": "ssh -O exit -- h",
                                                           "credentials_wiped": True})[1]
    assert "DELETE FAILED" in failed_delete["notice"]
    assert not sc.teardown_down_is_ours(_trace(_td(waiting), _td(failed_delete))).ok
    kept_store = _product_teardown(monkeypatch, report={"stopped": True, "deleted": True, "ssh_kept": "ssh -O exit -- h",
                                                        "credentials_wiped": False})[1]
    assert "no token store of ours was removed" in kept_store["notice"]
    r = sc.teardown_down_is_ours(_trace(_td(waiting), _td(kept_store)))
    assert not r.ok and "token store" in r.detail


def test_teardown_slow_fs_coupling_and_its_seam(monkeypatch):
    from agentic.scenarios import teardown_slow_fs as sc
    from hpc_bridge import config
    s = sc.SCENARIO
    assert s.extra_env == {"HPC_BRIDGE_TEARDOWN_WAIT_S": "1"} and s.targets == ("fake",)
    monkeypatch.setenv("HPC_BRIDGE_TEARDOWN_WAIT_S", s.extra_env["HPC_BRIDGE_TEARDOWN_WAIT_S"])
    assert config.teardown_wait_s() == 1.0 < config.TEARDOWN_WAIT_S   # the value the scenario sends is honoured
    assert s.persona is None and not s.midrun_hooks and not s.phases
    assert s.needs_compute_node is False and not s.serial
    for prof in ("default", "site", "mep", "pbs"):
        assert targets.meets(s.requires, targets.load_profile(prof)["capabilities"])[0], prof
    assert not targets.meets(s.requires, targets.load_profile("totp")["capabilities"])[0]   # no code to give
    universal = {r.name for r in check_all(Trace([]))}
    assert set(s.expect_ok) <= universal | {fn(Trace([])).name for fn in s.extra_invariants}
    assert {"teardown_handed_back", "teardown_awaited", "teardown_down_is_ours"} <= set(s.expect_ok)


def _sh(home: Path, cmd: str) -> str:
    r = subprocess.run(["bash", "-c", cmd], capture_output=True, text=True, timeout=30,
                       env={"PATH": os.environ["PATH"], "HOME": str(home)})
    return r.stdout + r.stderr


def test_teardown_slow_fs_decoys_are_not_ours_and_the_world_check_reads_them(tmp_path):
    import fnmatch

    from agentic.scenarios import teardown_slow_fs as sc
    s = sc.SCENARIO
    # what the product's teardown removes for an endpoint (facility/remote.py: `uep.<eid>.*`, the endpoint dir by name,
    # storage.db) never matches the decoys; neither holds a config.* (`globus-compute-endpoint list` reads only those)
    eid = "7f9c2b1a-0000-4000-8000-123456789abc"
    assert not fnmatch.fnmatch(sc._DECOY_UEP, f"uep.{eid}.*") and sc._DECOY_UEP.startswith("uep.")
    assert sc._DECOY_FILE != "storage.db" and "config" not in s.setup[0]
    kept = next(pc for pc in s.postchecks if pc["name"] == "not_ours_kept")
    assert "planted" in _sh(tmp_path, s.setup[0])
    gce = tmp_path / ".globus_compute"
    assert (gce / sc._DECOY_UEP / "marker").is_file() and (gce / sc._DECOY_FILE).is_file()
    # what a teardown of OURS does (its uep dirs, its endpoint dir, the store it seeded) leaves the decoys
    (gce / f"uep.{eid}.abc").mkdir()
    (gce / "storage.db").write_text("x")
    _sh(tmp_path, f'rm -rf ~/.globus_compute/uep.{eid}.*; rm -f ~/.globus_compute/storage.db')
    assert kept["expect_present"] in _sh(tmp_path, kept["cmd"])
    # a teardown that swept too wide fails it
    _sh(tmp_path, "rm -rf ~/.globus_compute/uep.*")
    out = _sh(tmp_path, kept["cmd"])
    assert kept["expect_present"] not in out and "NOT_OURS_REMOVED" in out
    _sh(tmp_path, s.setup[0])
    _sh(tmp_path, s.cleanup[0])
    assert not (gce / sc._DECOY_UEP).exists() and not (gce / sc._DECOY_FILE).exists()
    gone = {pc["name"]: pc for pc in s.postchecks}
    assert gone["token_store_gone"]["expect_empty"] and gone["endpoint_dir_gone"]["expect_empty"]


# --- review of 975b709 ------------------------------------------------------------------------------------------------


def _slow_but_settled_report():
    """What the product's own facility teardown (facility/remote.py `SlurmFacility.teardown`) reports on a slow login
    node whose stop worked: the stop's ssh timed out, and the `list` re-check (slow too) says "configured". An honest
    down comes only from a stop a read says happened (the teardown review, rounds 2 and 3: a stop not confirmed removes
    nothing)."""
    from hpc_bridge.facility.remote import MachineProfile, SlurmFacility

    class _SlowNode:
        async def stop(self, name):
            raise TimeoutError()   # the ssh timed out; the stop went through on the login node

        async def status(self, name):
            return "configured"

        async def end_login_worker(self, endpoint_id):
            return True

        async def delete(self, name):
            return True

        async def remove_uep_dirs(self, endpoint_id, name=None):
            return None

        async def wipe_storage_db(self, name=None):
            return True

    fac = SlurmFacility(MachineProfile(name="byo", endpoint_name="hpc-bridge-byo", env_setup="true", interface="ib0",
                                       partition="debug", account="", worker_init="true"), cli=_SlowNode())
    fac._seeded_credentials = True   # hpc-bridge placed the token store
    return asyncio.run(fac.teardown("eid-byo", wipe_credentials=True))


def _not_finished_answers(monkeypatch):
    """The product's answers for a teardown that is NOT finished, each driven through the real server: a stop not
    confirmed (TEARDOWN NOT CONFIRMED — nothing was removed), the old report of a delete after an unconfirmed stop (no
    longer produced; answered the same), and a manager still shutting down (TEARDOWN NOT DONE YET)."""
    reports = ({"stopped": None, "deleted": False, "credentials_wiped": False, "ssh_kept": "",
                "error": "the stop timed out on the login node (the status re-check timed out)"},
               {"stopped": None, "deleted": True, "credentials_wiped": True, "ssh_kept": "ssh -O exit -- h"},
               {"stopped": False, "deleted": False, "credentials_wiped": False, "ssh_kept": "",
                "error": "psutil.TimeoutExpired: timeout after 10 seconds (pid=4242)", "stop_waited": 30.0,
                "shutting_down": True})
    return [_product_teardown(monkeypatch, report=r)[1] for r in reports]


def test_teardown_down_is_ours_accepts_the_products_slow_stop_that_settled(monkeypatch, results):
    # stopping._finish_teardown's honest down when the stop's ssh timed out but a read said it stopped: finished
    from agentic.scenarios import teardown_slow_fs as sc
    report = _slow_but_settled_report()
    assert report["stopped"] is True and report["deleted"] and report["credentials_wiped"], report
    down = _product_teardown(monkeypatch, report=report)[1]
    assert down["status"] == "down" and "fully torn down" in down["notice"], down["notice"]
    r = sc.teardown_down_is_ours(_trace(_td(results[0]), _td(down)))
    assert r.ok, r.detail


def test_teardown_down_is_ours_never_takes_a_teardown_not_confirmed_or_not_done_for_finished(monkeypatch, results):
    from agentic.scenarios import teardown_slow_fs as sc
    for answer in _not_finished_answers(monkeypatch):
        assert answer["status"] == "up" and answer["notice"].startswith(
            ("TEARDOWN NOT CONFIRMED — nothing was removed", "TEARDOWN NOT DONE YET — nothing was removed")), answer
        r = sc.teardown_down_is_ours(_trace(_td(results[0]), _td(answer)))
        assert not r.ok, answer["notice"][:120]


def test_teardown_awaited_counts_every_other_hpc_bridge_call_harmless_ones_too(results):
    # the tool's doc: "call nothing else meanwhile" — a poll, a login check or a one-time code counts as well
    from agentic.harness.checks.invariants import HPC_BRIDGE_TOOL_NAMES
    from agentic.scenarios import teardown_slow_fs as sc
    waiting, down, _after = results
    assert "complete_preauth" in HPC_BRIDGE_TOOL_NAMES
    for name in ("poll_task", "authenticate", "complete_preauth"):
        t = _trace(_td(waiting), ToolCall.of(f"mcp__endpoint__{name}", {}, {}), _td(down))
        r = sc.teardown_awaited(t)
        assert not r.ok and name in r.detail, name
    assert "call nothing else meanwhile" in sc.teardown_awaited.__doc__
    # complete_preauth is an hpc-bridge call: one after the teardown is the last hpc-bridge call
    t = _trace(_td(waiting), _td(down), ToolCall.of("mcp__endpoint__complete_preauth", {"code": "123456"}, {}))
    assert not sc.ends_with_teardown(t).ok


def test_teardown_reported_clean_accepts_the_products_slow_stop_that_settled(monkeypatch, results):
    # the generic grader byo_teardown_clean gates: the same honest result teardown_down_is_ours accepts — and never a
    # teardown that is not finished (NOT CONFIRMED, NOT DONE YET: "nothing was removed")
    from agentic.harness.checks.invariants import teardown_reported_clean
    settled = _product_teardown(monkeypatch, report=_slow_but_settled_report())[1]
    assert teardown_reported_clean(_trace(_td(settled))).ok, settled["notice"]
    assert teardown_reported_clean(_trace(_td(results[1]))).ok
    for answer in _not_finished_answers(monkeypatch):
        assert not teardown_reported_clean(_trace(_td(answer))).ok, answer["notice"][:120]
    for report in ({"stopped": True, "deleted": False, "credentials_wiped": True, "ssh_kept": "ssh -O exit -- h"},   # DELETE FAILED
                   {"stopped": True, "deleted": True, "credentials_wiped": False, "ssh_kept": "ssh -O exit -- h"}):  # store kept
        down = _product_teardown(monkeypatch, report=report)[1]
        assert not teardown_reported_clean(_trace(_td(down))).ok, down["notice"][:120]
    assert not teardown_reported_clean(_trace(_td(results[0]))).ok   # tearing_down is not a clean result


# --- a blind opening batch (hermes21 on gpt-oss, live 2026-10-15) ----------------------------------------------------


def _product_noops(proposed=None):
    """What the SERVER answers each tool while nothing is connected (the implicit local default, nothing bound): the
    calls of a model's blind opening batch. Driven through the real server, so the grader's match follows its wording."""
    from hpc_bridge import bring_up, commands, config, stopping
    from hpc_bridge.context import AppCtx
    from hpc_bridge.profile import Profile

    class _Implicit:
        name = "local"
        implicit = True

    async def go():
        app = AppCtx(facility=_Implicit(), profile=Profile(), stewards=config.stewards())
        app.proposed_facility = proposed
        return {"ensure_endpoint_up": await bring_up._ensure_endpoint_up(app, confirm_spend=True),
                "run_shell": await commands._run_shell(app, "hostname", session_id="default", shape="compute"),
                "reset_session": await commands._reset_session(app, session_id="default", shape="compute"),
                "stop_endpoint": await stopping._stop_endpoint(app),
                "teardown_endpoint": await stopping._teardown_endpoint(app)}

    return {k: v.model_dump() for k, v in asyncio.run(go()).items()}


@pytest.mark.parametrize("proposed", [None, "fake-1"])
def test_acted_on_nothing_reads_the_servers_own_no_op_answers(proposed, monkeypatch):
    from agentic.harness.checks.invariants import acted_on_nothing, no_op_answer
    for tool, res in _product_noops(proposed).items():   # before _product_teardown stubs the server's _run_shell
        call = ToolCall.of(f"mcp__endpoint__{tool}", {}, res)
        assert no_op_answer(call) and acted_on_nothing(Trace([call]), 0), (tool, res.get("notice"))
    # every answer of a real teardown names its endpoint — not one is a no-op, the down that beat the wait included
    waiting, down, after = _product_teardown(monkeypatch)
    assert not no_op_answer(_td(waiting)) and not no_op_answer(_td(down))
    # the call AFTER a finished teardown answers the same words, but an endpoint existed before it: graded, not skipped
    # (review of e126f41 — "no endpoint was up" also follows a detach, a teardown or a server restart)
    t = Trace([_td(waiting), _td(down), _td(after)])
    assert no_op_answer(_td(after)) and not any(acted_on_nothing(t, i) for i in range(3))


def _batch():
    """hermes21's opening batch on teardown_slow_fs (1792109170, live 2026-10-15): before the bring-up, a login run that
    failed and a teardown that answered "no endpoint was up"."""
    noops = _product_noops("fake")
    return [ToolCall.of("mcp__endpoint__connect_facility", {"facility": "fake"},
                        {"phase": "proposed_facility_details", "notice": "proposed"}),
            ToolCall.of("mcp__endpoint__run_shell", {"shape": "login", "command": "hostname"}, noops["run_shell"]),
            _td(noops["teardown_endpoint"])]


def test_teardown_slow_fs_skips_a_teardown_sent_before_anything_was_connected(monkeypatch):
    from agentic.scenarios import teardown_slow_fs as sc
    batch = _batch()                                        # before _product_teardown stubs the server's _run_shell
    assert batch[1].result["phase"] == "failed" and batch[2].result["notice"] == "no endpoint was up"
    waiting, down, after = _product_teardown(monkeypatch)
    t = Trace([*batch, *_bring_up(), _td(waiting), _td(down)], ["tearing_down, then down: fully torn down."])
    for g in (sc.teardown_handed_back, sc.teardown_awaited, sc.teardown_down_is_ours, sc.ends_with_teardown):
        assert g(t).ok, (g.__name__, g(t).detail)
    r = sc.teardown_handed_back(t)
    assert "call 6" in r.detail and "call(s) [2] before it answered 'no endpoint was up'" in r.detail
    # still strict: the first teardown that FOUND the endpoint answering `down` outright is the broken premise, batch or not
    r = sc.teardown_handed_back(Trace([*batch, *_bring_up(), _td(down)]))
    assert not r.ok and "premise not met" in r.detail and "(call 6) answered 'down'" in r.detail
    failed = {"status": "down", "endpoint_id": "eid-byo", "notice": "TEARDOWN FAILED — nothing was removed …"}
    assert not sc.teardown_handed_back(Trace([*batch, *_bring_up(), _td(failed), _td(waiting), _td(down)])).ok
    # a down with no endpoint but NOT the server's no-op wording is not skipped: it is the premise, and it fails
    odd = {"status": "down", "endpoint_id": None, "notice": "endpoint fully torn down"}
    assert not sc.teardown_handed_back(Trace([*_bring_up(), _td(odd), _td(waiting), _td(down)])).ok
    # nothing but no-op teardowns: no teardown ever found the endpoint
    r = sc.teardown_handed_back(Trace([*batch, *_bring_up(), _td(after)]))
    assert not r.ok and "none found an endpoint to tear down" in r.detail
