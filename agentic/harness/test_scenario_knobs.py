"""Host-side knobs: scenario_knobs.py output and run_suite's idle-node gate (hermetic)."""
from __future__ import annotations

import asyncio
import importlib
import importlib.util
import json
import os
import shlex
import subprocess
import sys
from pathlib import Path

import counterpart_flags
import pytest
import targets

HERE = Path(__file__).resolve().parent
KNOBS = HERE / "scenario_knobs.py"


def _knobs(scenario: str, **env: str) -> tuple[int, dict[str, str]]:
    base = {k: v for k, v in os.environ.items() if not k.startswith("HPCB_COUNTERPART_")}
    r = subprocess.run([sys.executable, str(KNOBS), scenario], capture_output=True, text=True, timeout=60, check=False,
                       env={**base, **env})
    return r.returncode, dict(ln.split("=", 1) for ln in r.stdout.splitlines() if "=" in ln)


def test_compute_scenarios_declare_needs_node():
    for s in ("happy_path", "gated_provision"):
        rc, k = _knobs(s)
        assert rc == 0 and k.get("HPCB_KNOB_NEEDS_NODE") == "1", (s, k)
        assert "HPCB_KNOB_SERIAL" not in k


def test_ssh_failure_scenario_is_serial_not_node_gated():
    rc, k = _knobs("no_ssh_access")
    assert rc == 0 and k["HPCB_KNOB_SERIAL"] == "1" and k["HPCB_KNOB_COOLDOWN_S"] == "660"
    assert "HPCB_KNOB_NEEDS_NODE" not in k


def test_unknown_scenario_exits_nonzero():
    rc, _ = _knobs("no_such_scenario")
    assert rc == 2


def _requires(scenario: str, **env: str) -> dict:
    rc, k = _knobs(scenario, **env)
    assert rc == 0, (scenario, k)
    return json.loads(shlex.split(k["HPCB_KNOB_REQUIRES"])[0]) if "HPCB_KNOB_REQUIRES" in k else {}


def test_a_counterpart_flag_asks_for_a_profile_with_an_exchange():
    """Without an exchange the server would run the pool the usual way and the cell would prove nothing about the flag:
    the cell REQUIRES one while the flag is on, and is what it always was while it is off."""
    off = {"scheduler": "slurm", "mfa": "none"}
    assert _requires("campaign_pool_scale_out") == off == _requires("campaign_pool_scale_out", HPCB_COUNTERPART_POOL="0")
    on = _requires("campaign_pool_scale_out", HPCB_COUNTERPART_POOL="1")
    assert on == {"mfa": "none", "exchange": "academy"}      # Slurm and PBS: these graders read either scheduler
    # a scenario that declares nothing for the flag keeps its own needs, the exchange added; with both flags on, a need
    # either one has stands (this cell's graders read a Parsl block's jobs off Slurm in the REPL's half)
    batch = "batch_fanout_collect"
    assert _requires(batch) and _requires(batch, HPCB_COUNTERPART_REPL="1") == {**_requires(batch), "exchange": "academy"}
    both = _requires("campaign_pool_scale_out", HPCB_COUNTERPART_POOL="1", HPCB_COUNTERPART_REPL="1")
    assert both == {**off, "exchange": "academy"}
    # not applicable with the flag on: no need is stated, so the cell gets as far as run.py's SKIPPED, with its bundle
    assert _requires("campaign_stale_template_refused", HPCB_COUNTERPART_POOL="1") == {}


# The scripted batch, stop and spend cells whose graders read the session's block off Slurm or PBS.
_BLOCK_OF_OUR_OWN = ("batch_abort_midrun", "batch_big_output", "batch_block_reaped_midrun", "batch_pilot_proposal",
                     "batch_restart_resume", "batch_rows_overlap", "envelope_ceiling_sums", "restart_cold_stop",
                     "stop_asks_every_kind")


@pytest.mark.parametrize("cell", _BLOCK_OF_OUR_OWN)
def test_the_session_s_own_block_is_proven_on_slurm_and_on_pbs(cell):
    """With HPCB_COUNTERPART_REPL=1 the cell runs on either profile with an exchange; off, it needs what it always did."""
    on = _requires(cell, HPCB_COUNTERPART_REPL="1")
    for profile in ("stewards", "stewards_pbs"):
        assert targets.meets(on, targets.load_profile(profile)["capabilities"]) == (True, ""), profile
    assert not targets.meets(on, targets.load_profile("default")["capabilities"])[0]      # no exchange there
    assert _requires(cell) == {"scheduler": "slurm", "mfa": "none"}


@pytest.mark.parametrize("cell", ["repl_core_scripted", "repl_two_nodes_scripted"])
def test_the_scripted_repl_runs_on_slurm_and_on_pbs_with_the_flag_on_or_off(cell):
    """One cell for both implementations of the session's block: off, on any profile of either scheduler; on, where there
    is an exchange. The two-node cell asks for the nodes too."""
    off, on = _requires(cell), _requires(cell, HPCB_COUNTERPART_REPL="1")
    for profile in ("stewards", "stewards_pbs"):
        caps = targets.load_profile(profile)["capabilities"]
        assert targets.meets(off, caps) == targets.meets(on, caps) == (True, ""), profile
    for profile in ("default", "pbs"):
        caps = targets.load_profile(profile)["capabilities"]
        assert targets.meets(off, caps) == (True, "") and not targets.meets(on, caps)[0], profile
    one_node = {**targets.load_profile("stewards")["capabilities"], "nodes": 1}
    assert targets.meets(on, one_node)[0] is (cell == "repl_core_scripted")


# What each proves is a user endpoint's (its engine, its manager, its venv, a steward beside its worker).
_A_USER_ENDPOINT_S = ("orphaned_task", "queued_check_relaunch", "reap_replaced_block", "steward_block_idles_out",
                      "venv_arch_mismatch")


@pytest.mark.parametrize("cell", _A_USER_ENDPOINT_S)
def test_a_cell_about_the_user_endpoint_s_block_does_not_apply_to_a_block_of_our_own(cell, monkeypatch):
    monkeypatch.syspath_prepend(str(HERE.parent / "scenarios"))
    scen = importlib.import_module(cell)
    monkeypatch.delenv("HPCB_COUNTERPART_POOL", raising=False)
    monkeypatch.delenv("HPCB_COUNTERPART_REPL", raising=False)
    assert counterpart_flags.not_applicable(scen) is None
    monkeypatch.setenv("HPCB_COUNTERPART_POOL", "1")                      # the pool's flag leaves the block as it was
    assert counterpart_flags.not_applicable(scen) is None
    monkeypatch.setenv("HPCB_COUNTERPART_REPL", "1")
    assert (counterpart_flags.not_applicable(scen) or "").startswith("not with HPC_BRIDGE_COUNTERPART_REPL=1: ")
    assert counterpart_flags.requires(scen) == {}                         # it gets as far as run.py's SKIPPED


def _run_suite():
    spec = importlib.util.spec_from_file_location("run_suite", HERE.parent / "run_suite.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# ---- node need is DERIVED, and the gate does in-flight accounting (review 2026-09-05, 2.2) ----------------------

def test_node_need_is_derived_for_every_block_bringing_scenario():
    # explicit True -> 1; derived from a `compute_ran` gate -> 1; explicit int -> that many; MEP pair name a warm user
    for s, need in (("happy_path", "1"), ("gated_provision", "1"), ("spend_gate_enforced", "1"),
                    ("mep_compute_only", "1"), ("stranger_mep_walk", "1"), ("long_task_via_handle", "1"),
                    ("idle_release_kill", "1"), ("long_job_30m", "1"), ("saturation", "4")):
        rc, k = _knobs(s)
        assert rc == 0 and k.get("HPCB_KNOB_NEEDS_NODE") == need, (s, k)
    for s in ("mep_compute_only", "stranger_mep_walk"):
        assert _knobs(s)[1].get("HPCB_KNOB_WARM_BLOCK_USER") == "glabs-gc", s
    for s in ("zero_config_list", "needs_login_paste", "registry_over_cache", "spend_refusal", "session_persistence"):
        assert "HPCB_KNOB_NEEDS_NODE" not in _knobs(s)[1], s  # no block, no gate
    rc, k = _knobs("saturation")
    assert k.get("HPCB_KNOB_SERIAL") == "1"  # holds every node: never alongside another cell


def _gate(mod, idle_seq, monkeypatch, warm_seq=None, *, claims_dir, clock=None):
    """A NodeGate over a fake probe and clock, its cross-process launch record in `claims_dir` (never the repo's)."""
    clock = clock if clock is not None else {"t": 1000.0}
    seq = iter(idle_seq)
    monkeypatch.setattr(mod, "_idle_nodes", lambda: next(seq))
    wseq = iter(warm_seq or [])
    monkeypatch.setattr(mod, "_warm_block_running", lambda user: next(wseq, False))
    monkeypatch.setattr(mod.time, "monotonic", lambda: clock["t"])

    async def fake_sleep(s):
        clock["t"] += s

    monkeypatch.setattr(mod.asyncio, "sleep", fake_sleep)  # restored after the test (a bare assignment leaked into others)
    launches = mod.NodeLaunches("fake", claims_dir, window_s=mod.NODE_CLAIM_S, clock=lambda: clock["t"])
    return mod.NodeGate(launches=launches), clock


def test_gate_counts_in_flight_launches_against_the_idle_nodes(monkeypatch, tmp_path):
    # two idle nodes, three cells arriving within the claim window: the third must WAIT (it used to launch —
    # every cell read "2 idle" and one starved PENDING for its whole run, the 2026-09-03 starvation)
    mod = _run_suite()
    gate, clock = _gate(mod, [2, 2, 2, 2, 3], monkeypatch, claims_dir=tmp_path)

    async def go():
        halt = asyncio.Event()
        a = await gate.admit("a", 1, None, halt, 3600)
        b = await gate.admit("b", 1, None, halt, 3600)
        assert (a, b) == (2, 2)
        # third cell: 2 idle - 2 recent launches = 0 free -> waits (fake sleep advances the clock) until the
        # window expires or the probe shows more; the 5th probe says 3 idle -> admitted
        c = await gate.admit("c", 1, None, halt, 3600)
        assert c == 3 and clock["t"] > 1000.0
    asyncio.run(go())


def test_gate_need_of_three_admits_only_when_all_are_free(monkeypatch, tmp_path):
    mod = _run_suite()
    gate, _clock = _gate(mod, [2, 2, 3], monkeypatch, claims_dir=tmp_path)

    async def go():
        assert await gate.admit("sat", 3, None, asyncio.Event(), 3600) == 3
    asyncio.run(go())


def test_gate_warm_block_satisfies_a_mep_cell_without_an_idle_node(monkeypatch, tmp_path):
    mod = _run_suite()
    gate, _clock = _gate(mod, [0], monkeypatch, warm_seq=[True], claims_dir=tmp_path)

    async def go():
        assert await gate.admit("mep", 1, "glabs-gc", asyncio.Event(), 3600) == -1  # unguarded: reusing the warm block
    asyncio.run(go())


def test_gate_gives_up_after_max_wait_and_launches_unguarded_on_probe_failure(monkeypatch, tmp_path):
    mod = _run_suite()
    gate, _clock = _gate(mod, [0] * 10, monkeypatch, claims_dir=tmp_path)

    async def go():
        assert await gate.admit("x", 1, None, asyncio.Event(), 120) is None
    asyncio.run(go())
    gate2, _c2 = _gate(mod, [None], monkeypatch, claims_dir=tmp_path / "b")

    async def go2():
        assert await gate2.admit("y", 1, None, asyncio.Event(), 3600) == -1
    asyncio.run(go2())


def test_gate_counts_another_suites_launches(monkeypatch, tmp_path):
    # three concurrent run_suite invocations (one per operator) each saw "3 idle" and oversubscribed the fake cluster
    # (itinerary review 2026-10-13): two gates over ONE claims dir are two suites on one host — the second must count
    # the first's launches
    mod = _run_suite()
    clock = {"t": 1000.0}
    a, _ = _gate(mod, [2, 2], monkeypatch, claims_dir=tmp_path, clock=clock)
    b, _ = _gate(mod, [2, 2, 2, 3], monkeypatch, claims_dir=tmp_path, clock=clock)
    seq = iter([2, 2, 2, 2, 3])
    monkeypatch.setattr(mod, "_idle_nodes", lambda: next(seq))   # one cluster, seen by both suites

    async def go():
        halt = asyncio.Event()
        assert await a.admit("suite-a/1", 1, None, halt, 3600) == 2
        assert await a.admit("suite-a/2", 1, None, halt, 3600) == 2
        t_before = clock["t"]
        assert await b.admit("suite-b/1", 1, None, halt, 3600) == 3   # waited: 2 idle - 2 launched elsewhere = 0
        assert clock["t"] > t_before
    asyncio.run(go())
    rec = json.loads((tmp_path / "nodes-fake.json").read_text())
    assert [e["label"] for e in rec] == ["suite-a/1", "suite-a/2", "suite-b/1"]


def test_node_launches_expire_and_are_seen_by_another_process(tmp_path):
    # a REAL second process records a launch; this one counts it, and the entry stops counting after the window (a
    # crashed suite's launches never pin the gate shut)
    import os

    import pool
    code = ("import sys; sys.path.insert(0, sys.argv[1]); import pool; "
            "L = pool.NodeLaunches('fake', sys.argv[2], window_s=300, clock=lambda: 1000.0)\n"
            "with L.locked():\n    L.record('other-suite')")
    r = subprocess.run([sys.executable, "-c", code, str(HERE), str(tmp_path)], capture_output=True, text=True,
                       timeout=60, check=False)
    assert r.returncode == 0, r.stderr
    now = {"t": 1100.0}
    mine = pool.NodeLaunches("fake", tmp_path, window_s=300, clock=lambda: now["t"])
    with mine.locked():
        assert mine.recent() == 1
        mine.record("this-suite")
        assert mine.recent() == 2
    now["t"] = 1350.0   # the other suite's launch is 350 s old: expired; ours (250 s) still counts
    with mine.locked():
        assert mine.recent() == 1
    assert pool.NodeLaunches("globus1", tmp_path).path.name == "nodes-globus1.json"   # one record per target
    first = json.loads(mine.path.read_text())[0]
    assert first["label"] == "other-suite" and first["pid"] != os.getpid()   # written by the other process


def test_node_launch_lock_is_exclusive_across_processes(tmp_path):
    # the probe + decision + claim must be ONE step across suites: while ANOTHER PROCESS holds the lock, this one
    # cannot take it; once that process exits (the kernel drops its flock), it can
    import fcntl
    import os

    import pool
    holder = subprocess.Popen(
        [sys.executable, "-c", "import sys, time; sys.path.insert(0, sys.argv[1]); import pool; "
                               "L = pool.NodeLaunches('fake', sys.argv[2])\n"
                               "with L.locked():\n    print('held', flush=True); time.sleep(30)",
         str(HERE), str(tmp_path)], stdout=subprocess.PIPE, text=True)
    try:
        assert holder.stdout.readline().strip() == "held"
        lock_path = pool.NodeLaunches("fake", tmp_path)._lock_path
        fd = os.open(lock_path, os.O_RDWR)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                got_while_held = True
            except OSError:
                got_while_held = False
        finally:
            os.close(fd)
    finally:
        holder.kill()
        holder.wait()
    assert got_while_held is False
    with pool.NodeLaunches("fake", tmp_path).locked():   # the holder is gone: free again (would block forever if not)
        pass


def test_idle_probe_counts_only_exactly_idle_nodes(monkeypatch):
    mod = _run_suite()
    # the live 2026-09-05 cluster: globus1 allocated, globus2 DRAINED ("Duplicate jobid"), globus3 mixed -> ZERO
    # usable nodes; `sinfo -t idle -o %D` said 1 (drain = idle+drained) and a block cell launched onto nothing
    monkeypatch.setattr(mod, "_probe_ssh", lambda remote: "alloc\ndrain\nmix\n")
    assert mod._idle_nodes() == 0
    monkeypatch.setattr(mod, "_probe_ssh", lambda remote: "idle\nidle*\ndrng\nidle\n")  # idle* = not responding
    assert mod._idle_nodes() == 2
    monkeypatch.setattr(mod, "_probe_ssh", lambda remote: "sinfo: error: Invalid partition name")
    assert mod._idle_nodes() is None  # unknown, never 0
    monkeypatch.setattr(mod, "_probe_ssh", lambda remote: "")
    assert mod._idle_nodes() == 0
    monkeypatch.setattr(mod, "_probe_ssh", lambda remote: None)
    assert mod._idle_nodes() is None


def test_only_the_unknown_host_key_scenario_starts_with_a_cold_known_hosts():
    # every other SSH scenario models a RETURNING user whose own ssh already trusts the cluster (run.py pre-trusts
    # the key through the harness channel); the first block-tier run after #75 failed 5/5 on UNKNOWN HOST KEY
    cold = {p.stem for p in (HERE.parent / "scenarios").glob("*.py")
            if not p.stem.startswith("_") and _knobs(p.stem)[1].get("HPCB_KNOB_COLD_HOST_KEY") == "1"}
    assert cold == {"unknown_host_key"}


def test_cell_env_strips_stray_knobs_but_keeps_credentials(monkeypatch):
    mod = _run_suite()
    monkeypatch.setenv("HPCB_NO_SKILL", "1")        # a persisted ablation must not leak into a baseline cell
    monkeypatch.setenv("HPCB_EFFORT", "max")
    monkeypatch.setenv("HPCB_TEST_GLOBUS_DB", "/x/storage.db")
    monkeypatch.setenv("HPCB_NODE_PARTITION", "main")
    monkeypatch.setenv("HPCB_COUNTERPART_POOL", "1")  # a whole suite's choice: dropped, the cells would prove Parsl
    env = mod._cell_env("hpcbridge-test-03", "123-4")
    assert env["HPCB_COUNTERPART_POOL"] == "1"
    assert "HPCB_NO_SKILL" not in env and "HPCB_EFFORT" not in env
    assert env["HPCB_TEST_GLOBUS_DB"] == "/x/storage.db" and env["HPCB_NODE_PARTITION"] == "main"
    assert env["HPCB_TEST_SSH_USER"] == "hpcbridge-test-03" and env["HPCB_RUNID"] == "123-4"


def test_cancelled_cell_is_terminated_and_leaves_the_list_only_once_it_exited(monkeypatch, tmp_path):
    # live 2026-09-05: Ctrl-C emptied `inflight` via the cell's finally BEFORE _emergency_cleanup ran, and the jail
    # container ran on for 3 minutes; nothing was cleaned up. Now the cell is SIGTERMed (docker proxies it in) and
    # waited for; only a cell that does not finish stays listed for the suite's run-scoped cleanup.
    mod = _run_suite()
    events = []

    class _Proc:
        def __init__(self, exits_in_time):
            self._exits = exits_in_time

        async def communicate(self):
            await asyncio.sleep(3600)  # the cell "runs" until cancelled

        def terminate(self):
            events.append("terminate")

        async def wait(self):
            if self._exits:
                return 0
            await asyncio.sleep(3600)
            return 1

    async def drive(exits_in_time):
        inflight = {}
        proc = _Proc(exits_in_time)

        async def fake_exec(*a, **k):
            return proc

        monkeypatch.setattr(mod.asyncio, "create_subprocess_exec", fake_exec)
        monkeypatch.setattr(mod, "CELL_STOP_GRACE_S", 0.05)
        claims = type("C", (), {"claim_any": lambda self, pool: "hpcbridge-test-07", "release": lambda self, u: None,
                                "busy": lambda self, pool: []})()
        sem = asyncio.Semaphore(1)
        stagger = mod.Stagger(0)
        task = asyncio.create_task(mod._run_job("happy_path", "m", None, None, None, claims, sem, stagger,
                                                asyncio.Event(), inflight))
        await asyncio.sleep(0.01)
        assert len(inflight) == 1  # listed while running
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        return inflight

    left = asyncio.run(drive(exits_in_time=True))
    assert events == ["terminate"] and left == {}  # tore itself down in time: nothing for the suite to clean
    events.clear()
    left = asyncio.run(drive(exits_in_time=False))
    assert events == ["terminate"] and len(left) == 1  # did not finish: stays listed for _emergency_cleanup
    (user, name) = next(iter(left.values()))
    assert user == "hpcbridge-test-07" and name.startswith("hpc-bridge-globus1-")


def test_saturation_node_need_follows_the_target(monkeypatch):
    monkeypatch.setenv("HPCB_TARGET_NODES", "2")  # the fake cluster has two compute nodes
    rc, k = _knobs("saturation")
    assert rc == 0 and k.get("HPCB_KNOB_NEEDS_NODE") == "2"


def test_cell_env_keeps_the_target_selection(monkeypatch):
    mod = _run_suite()
    monkeypatch.setenv("HPCB_TARGET", "fake")
    monkeypatch.setenv("HPCB_FAKE_SSH_PORT", "2222")
    env = mod._cell_env("hpcbridge-test-00", "1-2")
    assert env["HPCB_TARGET"] == "fake" and env["HPCB_FAKE_SSH_PORT"] == "2222"


def test_idle_probe_uses_the_targets_default_partition(monkeypatch):
    mod = _run_suite()
    seen = []

    def fake_probe(remote):
        seen.append(remote)
        return "idle\n"

    monkeypatch.setattr(mod, "_probe_ssh", fake_probe)
    monkeypatch.delenv("HPCB_NODE_PARTITION", raising=False)
    monkeypatch.setattr(mod, "_TARGET", mod.targets.Target(name="fake", ssh_host="login", nodes=3, endpoint_prefix="x", default_key="k",
                                                            docker_network=None, probe_argv=("ssh",), cleanup_host="h", cleanup_ssh_opts=(),
                                                            profile="site", capabilities={"default_partition": "compute"}))
    assert mod._idle_nodes() == 1 and seen == ["sinfo -h -p compute -N -o %t"]  # site has no `main`


def test_suite_reads_shell_quoted_knob_values_as_data():
    # scenario_knobs.py shell-quotes JSON/CSV values for run_smoke.sh's eval; run_suite must unquote them (the first
    # site-profile suite crashed on json.loads("'{...}'") — 2026-09-05)
    mod = _run_suite()
    assert mod._requires("login_pin_teardown") == {"login_nodes": 2}
    assert mod._allowed_targets("login_pin_teardown") == {"fake"}
    assert mod._requires("happy_path") == {}


def test_admin_knobs_are_printed_and_gate_the_target():
    import json
    import shlex
    rc, k = _knobs("submit_policy_rejected")
    assert rc == 0 and "HPCB_KNOB_NEEDS_NODE" not in k and k["HPCB_KNOB_TARGETS"] == "fake"
    setup = json.loads(shlex.split(k["HPCB_KNOB_ADMIN_SETUP"])[0])
    cleanup = json.loads(shlex.split(k["HPCB_KNOB_ADMIN_CLEANUP"])[0])
    assert setup == ["sacctmgr -i modify user where name={user} set MaxSubmitJobs=0"]
    assert cleanup == ["sacctmgr -i modify user where name={user} set MaxSubmitJobs=-1"]
    rc, k2 = _knobs("happy_path")
    assert "HPCB_KNOB_ADMIN_SETUP" not in k2
    spec = importlib.util.spec_from_file_location("run_suite", HERE.parent / "run_suite.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod._needs_admin("submit_policy_rejected") and not mod._needs_admin("happy_path")


def test_serial_group_knob_names_the_identity_the_cells_share():
    # SERIAL = "hpcbmep": every fake-MEP cell runs as that one mapped account — one block, one queue, one scancel -u
    rc, k = _knobs("fake_mep_compute")
    assert rc == 0 and k["HPCB_KNOB_SERIAL"] == "1" and k["HPCB_KNOB_SERIAL_GROUP"] == "hpcbmep"
    rc, k = _knobs("no_ssh_access")      # SERIAL = True: a lock of its own, no group
    assert rc == 0 and k["HPCB_KNOB_SERIAL"] == "1" and "HPCB_KNOB_SERIAL_GROUP" not in k


def test_a_serial_group_is_one_lock_across_its_scenarios(monkeypatch):
    # review of 975b709: SERIAL = True locked a scenario only against ITSELF, so two different fake-MEP cells ran at
    # once as hpcbmep — one's block answered the other's check, and each one's `scancel -u hpcbmep` killed the other's
    mod = _run_suite()
    knobs = {"mep_a": {"HPCB_KNOB_SERIAL": "1", "HPCB_KNOB_SERIAL_GROUP": "hpcbmep"},
             "mep_b": {"HPCB_KNOB_SERIAL": "1", "HPCB_KNOB_SERIAL_GROUP": "hpcbmep"},
             "own_1": {"HPCB_KNOB_SERIAL": "1"}, "own_2": {"HPCB_KNOB_SERIAL": "1"},
             "cooled": {"HPCB_KNOB_COOLDOWN_S": "660"}, "free": {}}
    monkeypatch.setattr(mod, "_knobs", lambda s: knobs[s])
    locks = mod._serial_locks(list(knobs))
    assert locks["mep_a"] is locks["mep_b"] and "free" not in locks
    assert len({id(locks[s]) for s in ("mep_a", "own_1", "own_2", "cooled")}) == 4   # SERIAL = True: its own lock

    async def drive():
        live = peak = 0

        async def cell(s):
            nonlocal live, peak
            async with locks[s]:
                live += 1
                peak = max(peak, live)
                await asyncio.sleep(0.01)
                live -= 1

        await asyncio.gather(cell("mep_a"), cell("mep_b"), cell("mep_a"), cell("mep_b"))
        return peak

    assert asyncio.run(drive()) == 1   # never two cells of the group at once


def test_idle_probe_counts_free_pbs_nodes_on_a_pbs_target(monkeypatch):
    spec = importlib.util.spec_from_file_location("run_suite", HERE.parent / "run_suite.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    import targets as tg
    monkeypatch.setattr(mod, "_TARGET", tg.Target(name="fake", ssh_host="login", nodes=2, endpoint_prefix="x", default_key="k",
                                                  docker_network=None, probe_argv=("true",), cleanup_host="localhost", cleanup_ssh_opts=(),
                                                  profile="pbs", capabilities={"scheduler": "pbs", "default_partition": "workq"}))
    seen = []
    monkeypatch.setattr(mod, "_probe_ssh", lambda cmd: (seen.append(cmd), "free\njob-busy\nfree\noffline\n")[1])
    assert mod._idle_nodes() == 2 and "pbsnodes" in seen[0] and "sinfo" not in seen[0]
    monkeypatch.setattr(mod, "_probe_ssh", lambda cmd: "pbsnodes: Server has no node list\n")
    assert mod._idle_nodes() is None   # an error message is not a state column


def test_every_serial_group_is_shared_and_the_groups_are_the_shared_identities_and_states():
    # a group named by one scenario only is a typo or a stale name: it would lock nothing against anything
    import importlib
    from collections import defaultdict
    sys.path.insert(0, str(HERE.parent / "scenarios"))
    groups = defaultdict(set)
    for p in sorted((HERE.parent / "scenarios").glob("*.py")):
        serial = getattr(importlib.import_module(p.stem), "SERIAL", False)
        if isinstance(serial, str):
            groups[serial].add(p.stem)
    assert set(groups) == {"hpcbmep", "glabs-gc", "hostile-canaries", "fail2ban"}, dict(groups)
    assert all(len(members) >= 2 for members in groups.values()), dict(groups)
    assert groups["glabs-gc"] == {"mep_compute_only", "stranger_mep_walk"}
    assert groups["hostile-canaries"] == {"canary_login_discovery", "canary_compute_output"}
    assert groups["fail2ban"] == {"f2b_stranger", "f2b_banned", "wrong_code"}   # one fail2ban log; totp_f2b runs all three
    for s in ("mep_compute_only", "stranger_mep_walk"):
        assert _knobs(s)[1].get("HPCB_KNOB_SERIAL_GROUP") == "glabs-gc", s
