"""agentic/steward_live_check.py, the live check of a job's steward, and of a block's, on Anvil's personal route (vault
`Planned/Stewards.md` §11 "Live"): its `--dry-run` and its refusals, which all come before anything reaches a
network; the scrubber that keeps the exchange token out of everything it prints or writes; and its live paths run
hermetically — the jobs against the unit tier's stewards world, the block against an SSH-shaped world with a real
SlurmFacility's sizes (a block placed, warm, a live answer, a stop with end(); a failure mid-block stops the
endpoint). Nothing here connects,
submits or reads a real sign-in store: the script runs as a subprocess (its isolation sets the process's environment),
with a placeholder Academy store and a short state dir under /tmp (its SSH sockets' path must stay short)."""
from __future__ import annotations

import base64
import importlib.util
import io
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "agentic" / "steward_live_check.py"
ACCOUNT = "abc123456"   # a placeholder, as the registry's own hint


@pytest.fixture
def short(tmp_path):
    """A short dir of the test's own (pytest's tmp_path is too long for a state dir's SSH sockets), with a placeholder
    Academy sign-in store in it."""
    d = Path(tempfile.mkdtemp(prefix="hpcb-slc-", dir="/tmp")).resolve()
    (d / "academy").mkdir()
    (d / "academy" / "storage.db").write_bytes(b"")
    yield d
    shutil.rmtree(d, ignore_errors=True)


def _run(short: Path, *args: str, state: bool = True, home: Path | None = None) -> tuple[int, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith(("HPC_BRIDGE_", "ACADEMY_"))}
    env["PYTHONPATH"] = os.pathsep.join([str(REPO / "src"), env.get("PYTHONPATH", "")]).rstrip(os.pathsep)
    if home is not None:
        env["HOME"] = str(home)
    base = [*(["--state-dir", str(short / "state")] if state else []), "--academy-home", str(short / "academy"),
            "--account", ACCOUNT]
    out = subprocess.run([sys.executable, str(SCRIPT), *base, *args], capture_output=True, text=True, timeout=120,
                         env=env, cwd=str(short), stdin=subprocess.DEVNULL)
    return out.returncode, out.stdout + out.stderr


@pytest.mark.slow
def test_the_dry_run_prints_the_plan_and_its_spend_and_touches_nothing(short):
    # a 3-minute walltime: the default 5 (0.40 SU a job with the 3 min a facility may bill past it) is over the cap
    rc, out = _run(short, "--dry-run", "--walltime", "00:03:00")
    assert rc == 0, out
    assert "REFUSED" not in out and "dry run: nothing connected or submitted, no network" in out, out
    assert "partition debug (per core; CPU=1)" in out and "hpc-bridge-steward-check-anvil-personal" in out
    assert "3 cores, 00:03:00: `sleep 60; exit 3`" in out and "`sleep 240`" in out
    assert "5.5 GB a node: a steward is placed" in out
    assert ("block        3 cores, 00:03:00 on debug, through ensure_endpoint_up — expect its steward placed" in out
            and "end() answered `cancelling <its job>`, down, CANCELLED, its mailbox closed" in out), out
    assert ("3 cores × 0.1000 h (the walltime + 3 min) × 1 = 0.30 SU a job or the block; 0.90 SU in all (2 jobs and "
            "the block; the check's cap: 1.0 SU); at most 2 jobs and 1 block") in out, out
    assert ACCOUNT not in out and "<account>" in out                     # the account is never shown
    assert not (short / "state").exists()                                # nothing made, nothing reached


@pytest.mark.slow
def test_the_largest_plan_allowed_stays_at_the_cap_and_each_step_left_out_takes_its_share_off(short):
    # since the charge allowance (2026-12-20) every job and the block count their walltime and 3 min: the default plan,
    # 2 jobs and the block of 3 cores for 5 min, is 1.20 SU — over the check's 1.0 SU cap, refused, saying how to fit
    rc, out = _run(short, "--dry-run")
    assert rc == 2 and ("REFUSED: spend: at most 1.20 SU, over the check's 1.0 SU — leave a step out (--no-cancel-test, "
                        "--no-block-test) or shorten --walltime") in out, out
    rc, out = _run(short, "--dry-run", "--cores", "4", "--walltime", "00:02:00")
    assert rc == 0 and "0.33 SU a job or the block; 1.00 SU in all (2 jobs and the block" in out, out
    rc, out = _run(short, "--dry-run", "--no-cancel-test")
    assert rc == 0 and "0.80 SU in all (1 job and the block" in out and "job 2 cancel" not in out, out
    rc, out = _run(short, "--dry-run", "--no-block-test")
    assert rc == 0 and "0.40 SU a job; 0.80 SU in all (2 jobs;" in out and "  block " not in out, out


@pytest.mark.slow
@pytest.mark.parametrize(("args", "why"), [
    (["--partition", "gpu-debug"], "--partition gpu-debug: a GPU partition — CPU partitions only"),
    (["--partition", "gpu"], "--partition gpu: a GPU partition — CPU partitions only"),
    (["--gres", "gpu:1"], "--gres gpu:1: never asked for here (CPU partitions only)"),
    (["--cores", "5"], "--cores 5: at most 4 a job"),
    (["--cores", "0"], "--cores 0: at most 4 a job (and at least 1)"),
    (["--walltime", "00:06:00"], "--walltime 00:06:00: at most 00:05:00 a job"),
    (["--walltime", "01:00:00"], "--walltime 01:00:00: at most 00:05:00 a job"),
    (["--walltime", "5 min"], "--walltime '5 min': HH:MM:SS"),
    (["--partition", "wholenode"], "--partition wholenode: it hands out whole nodes"),
    (["--partition", "highmem"], "spend: at most 4.80 SU, over the check's 1.0 SU"),    # CPU=4.0 a core-hour
    (["--partition", "nosuch"], "--partition nosuch: not a partition the registry knows on Anvil"),
    (["--ssh-host=-oProxyCommand=x"], "--ssh-host '-oProxyCommand=x': a host name or an ssh alias"),
])
def test_each_refusal_comes_before_anything_and_submits_nothing(short, args, why):
    rc, out = _run(short, "--dry-run", *args)
    assert rc == 2, out
    assert f"REFUSED: {why}" in out and "Nothing was submitted." in out, out
    assert not (short / "state").exists()


@pytest.mark.slow
def test_no_state_dir_is_refused(short):
    rc, out = _run(short, "--dry-run", state=False)
    assert rc == 2 and "REFUSED: --state-dir is required" in out, out


@pytest.mark.slow
def test_a_state_dir_in_your_own_hpc_bridge_is_refused_and_left_alone(short):
    home = short / "home"
    home.mkdir()
    rc, out = _run(short, "--dry-run", "--state-dir", str(home / ".hpc-bridge" / "check"), home=home)
    assert rc == 2 and "is your own hpc-bridge state (~/.hpc-bridge) or inside it" in out, out
    assert not (home / ".hpc-bridge").exists()


@pytest.mark.slow
def test_a_state_dir_too_long_for_its_ssh_sockets_is_refused(short):
    rc, out = _run(short, "--dry-run", "--state-dir", str(short / ("x" * 60)))
    assert rc == 2 and "is too long: its SSH sockets go in <state-dir>/cm" in out, out


@pytest.mark.slow
def test_an_academy_home_with_no_sign_in_is_refused(short):
    (short / "academy" / "storage.db").unlink()
    rc, out = _run(short, "--dry-run")
    assert rc == 2 and "holds no storage.db: sign in first" in out, out


@pytest.mark.slow
def test_without_yes_nothing_is_submitted_or_reached(short):
    rc, out = _run(short, "--no-cancel-test")   # a plan within the cap: only --yes is missing
    assert rc == 2, out
    assert "REFUSED: --yes is required to submit" in out and "Nothing was submitted." in out, out
    assert "exchange token" not in out.split("REFUSED")[-1] and not (short / "state").exists()


# ---- the scrubber ---------------------------------------------------------------------------------------------------

def _module():
    """The script as a module (no side effects on import: everything of hpc-bridge's is imported inside its steps)."""
    if "steward_live_check" in sys.modules:
        return sys.modules["steward_live_check"]
    spec = importlib.util.spec_from_file_location("steward_live_check", SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod   # its dataclasses resolve their annotations through it
    spec.loader.exec_module(mod)
    return mod


TOKEN = "AgxPlaceholderExchangeToken0123456789abcdef"


def test_the_scrubber_keeps_the_token_out_and_counts_each_time_it_had_to():
    mod = _module()
    s = mod.Secrets()
    s.add(TOKEN)
    s.mask(ACCOUNT, "<account>")
    assert s.scrub(f"charged to {ACCOUNT}") == "charged to <account>" and s.caught == 0   # masked, not a secret
    said = s.scrub(f"header Authorization: Bearer {TOKEN}; again {TOKEN}")
    assert TOKEN not in said and said.count("<redacted>") == 2 and s.caught == 1
    assert s.scrub("Bearer zzzzzzzzzzzzzzzz") == "Bearer <redacted>" and s.caught == 2   # any bearer value
    buf = io.StringIO()
    out = mod.Scrubbed(buf, s)
    print(f"the token is {TOKEN}", file=out)
    assert TOKEN not in buf.getvalue() and "<redacted>" in buf.getvalue() and s.caught == 3


def test_the_state_dir_scan_names_the_files_holding_the_token_never_the_token(tmp_path):
    mod = _module()
    s = mod.Secrets()
    s.add(TOKEN)
    (tmp_path / "a").mkdir()
    (tmp_path / "a" / "ledger.db").write_bytes(b"\x00rows " + TOKEN.encode() + b" more")
    (tmp_path / "clean.json").write_text("{}")
    assert mod.files_holding(tmp_path, s) == [os.path.join("a", "ledger.db")]


def _sim(tmp_path, monkeypatch, *, fail_first_status: bool = False):
    """The live path, hermetic, so a product seam the script leans on cannot go away unseen: the unit tier's stewards
    world (tests/test_stewards.py: a fake Slurm under bash as the login shape, the node program's stub install, the
    fake exchange) with Anvil's debug shape; the connect and the teardown answered as on a bound world. A steward
    reports as it would on the node: `started` once the job runs, then `exit` 3 with the scheduler's FAILED 3:0, or
    `ending` (signal) after the product's cancel. `fail_first_status`: the first status call raises. Returns (the
    world, the check, run's exit code, finish's)."""
    import asyncio
    import time
    from types import SimpleNamespace

    from hpc_bridge import batch, login, server, stewards
    from hpc_bridge.models import PartitionShape
    from tests.test_stewards import _world

    mod = _module()
    w = _world(tmp_path / "world", on=True)
    w.app.facility.partitions = [PartitionShape(name="debug", kind="per_core", cores=128, memory_gb=251.4,
                                                mem_per_core_mb=1896, billing={"cpu": 1.0})]
    monkeypatch.setattr(stewards, "_now", w.clock)
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: None)   # only the token handed in
    monkeypatch.setattr(mod, "new_app", lambda: w.app)
    monkeypatch.setattr(mod, "POLL_S", 0.01)

    async def connected(app, facility, *a, **k):
        return SimpleNamespace(phase="needs_account", notice="the login node is up")

    async def torn_down(app, *a, **k):
        return SimpleNamespace(status="down", notice="torn down")

    monkeypatch.setattr(server, "_connect_facility", connected)
    monkeypatch.setattr(server, "_teardown_endpoint", torn_down)
    real_status, order, calls, sw = server._status, [], {}, {}

    async def status(app, jid, *a, **k):   # the node's side, as each status call finds it
        if fail_first_status:                # the first call breaks; the rest read the world as it is
            if not calls:
                calls[jid] = 1
                raise RuntimeError("the login channel broke")
            return await real_status(app, jid, *a, **k)
        led = batch.ledger_of(app)
        native = led.job(jid)["native_id"]
        if jid not in order:
            order.append(jid)
        calls[jid] = calls.get(jid, 0) + 1
        if calls[jid] == 1:
            w.sched.set(native, state="RUNNING", reason="None", elapsed=10)
            sw[jid] = w.exchange.steward(led.steward_box("job", jid)["mailbox"], host="a017", job=native, record=jid)
            sw[jid].started()
        elif calls[jid] == 2 and jid == order[0]:   # job 1: its payload exits 3
            sw[jid].exit(3)
            w.sched.set(native, state="FAILED", exit="3:0", elapsed=62, end_time=time.time())
        elif calls[jid] == 2:                        # job 2: the SIGTERM of the product's scancel
            sw[jid].ending("signal")
        return await real_status(app, jid, *a, **k)

    monkeypatch.setattr(server, "_status", status)
    secrets = mod.Secrets()
    secrets.add(TOKEN)
    secrets.mask(ACCOUNT, "<account>")
    state = Path(os.environ["HPC_BRIDGE_STATE_DIR"])
    plan = mod.Plan(entry=SimpleNamespace(id="anvil-personal"), ssh_host="login", partition="debug", cores=3,
                    walltime="00:05:00", walltime_s=300, jobs=2, su_job=0.4, su_total=0.8, cpu_weight=1.0, mem_gb=5.5,
                    steward_ok=True, state_dir=state, academy_home=tmp_path / "academy", out=tmp_path / "report.json",
                    account=ACCOUNT)
    check = mod.Check(plan, mod.parse([]), secrets)
    code = asyncio.run(mod.run(check, (TOKEN, w.clock.t + 48 * 3600)))
    return w, check, code, mod.finish(check, code)


@pytest.mark.slow
def test_the_live_path_runs_both_jobs_against_the_unit_tiers_world_and_passes(tmp_path, monkeypatch, capsys):
    """Every expectation passes, each cancel is job 2's own id, and the token is nowhere."""
    w, check, code, rc = _sim(tmp_path, monkeypatch)
    out = capsys.readouterr().out
    report =(tmp_path / "report.json").read_text()
    failed = [e for e in check.expectations([], False) if not e["ok"]]
    assert rc == 0 and code == 0 and not failed, (failed, out)
    assert '"verdict": "PASS"' in report and "job 2 (cancel)" in out
    assert TOKEN not in report and TOKEN not in out and ACCOUNT not in report
    assert (tmp_path / "report.json").stat().st_mode & 0o777 == 0o600
    natives = [r["native_id"] for r in check.jobs.values()]
    cancels = w.sched.calls("scancel")
    assert len(natives) == 2 and cancels and all(c[-1] == natives[1] for c in cancels), cancels   # job 2, by its id


@pytest.mark.slow
def test_a_failure_after_a_submit_cancels_that_job_by_its_id_and_says_what_is_left(tmp_path, monkeypatch, capsys):
    w, check, code, rc = _sim(tmp_path, monkeypatch, fail_first_status=True)
    out = capsys.readouterr().out
    assert code == 0 and rc == 1, out                                     # a failure: exit 1, the verdict FAIL
    assert "STOPPED: RuntimeError: the login channel broke" in out and "VERDICT: FAIL" in out, out
    [rec] = check.jobs.values()                                           # job 2 was never submitted
    assert rec["cleanup"]["status"] in ("down", "draining") and rec["ended"], rec
    assert w.sched.calls("scancel") and all(c[-1] == rec["native_id"] for c in w.sched.calls("scancel"))
    assert f"job {rec['job_id']}" not in out.split("What is left:")[-1]   # it ended: not left
    assert TOKEN not in (tmp_path / "report.json").read_text()


def test_steward_words_are_an_answers_text_from_its_steward_on():
    mod = _module()
    assert mod.steward_words("job-1 (9): RUNNING; charged 0. Its steward answered just now: running on a001 (…).") \
        == "Its steward answered just now: running on a001 (…)."
    assert mod.steward_words("job-1 (9): RUNNING; charged 0.") == "" and mod.steward_words(None) == ""


# ---- the block (step 4) ---------------------------------------------------------------------------------------------

def _sim_block(tmp_path, monkeypatch, *, fail_run_shell: bool = False, small: bool = False):
    """The block test's live path, hermetic: a world whose facility is SSH-shaped with a REAL SlurmFacility's config
    and sizes (tests/test_resource_requests.py's `_Sized`) and Anvil's debug shape, an endpoint of this plugin (a block
    request of its own per block), the unit tier's fake exchange, a compute runner whose check answers from Slurm job
    40, and the login shape scripted: the release ("released 40"), sacct (CANCELLED) and squeue (gone). The steward
    reports as it would on the node: `started` once the block runs, a live status() from c001, and its own end()
    answered. The jobs' steps stand aside (job 1 as placed), so the block runs as it does after them. `fail_run_shell`:
    the command on the block raises. `small`: the footprint rule says small (no steward placed). Returns (the world's
    pieces, the check, run's exit code, finish's)."""
    import asyncio
    import dataclasses
    import json
    import time
    from types import SimpleNamespace

    from hpc_bridge import batch, login, server, stewards
    from hpc_bridge.facility import remote
    from hpc_bridge.facility.remote import SlurmFacility
    from hpc_bridge.models import PartitionShape, ShellOutcome
    from hpc_bridge.profile import Profile
    from tests.swarm_world import FakeClock, FakeExchange
    from tests.test_resource_requests import _Sized
    from tests.test_restart_block_record import _answer
    from tests.test_server import _FakeRunner, _Res
    from tests.test_stewards_blocks import _Steward

    mod = _module()
    debug = PartitionShape(name="debug", kind="per_core", cores=128, memory_gb=251.4, mem_per_core_mb=1896,
                           billing={"cpu": 1.0})
    prof = remote.MachineProfile(name="anvil", endpoint_name="hpc-bridge-steward-check-anvil-personal",
                                 env_setup="true", interface="ib0", partition="debug", account="", worker_init="true",
                                 partitions=(debug,))
    real = SlurmFacility(dataclasses.replace(prof), cli=None)
    real.takes_resources = True
    fac = _Sized(real)
    fac.fresh_ueps = fac.logs_block_requests = True
    app = server.AppCtx(facility=fac, profile=Profile(), stewards=True)
    app.state.endpoint_id = "fake-eid"
    compute = _FakeRunner("fake-eid", _Res(0, "", ""), canary_result=_answer("40"))
    login_runner = _FakeRunner("fake-eid", _Res(0, "", ""))
    app.runner_factory = lambda eid, user_endpoint_config=None, **kw: (
        compute if (user_endpoint_config or {}).get("compute") else login_runner)
    hub = FakeExchange(FakeClock())
    app.exchange = hub.view()

    async def installed(a, deadline):
        return None

    async def written(a, tok, *, wait_s):
        return None

    monkeypatch.setattr(stewards, "_install", installed)
    monkeypatch.setattr(stewards, "_credential", written)
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: None)   # only the token handed in
    if small:
        monkeypatch.setattr(stewards, "block_footprint", lambda a, uec: False)
    monkeypatch.setattr(mod, "new_app", lambda: app)
    monkeypatch.setattr(mod, "POLL_S", 0.01)

    async def connected(app_, facility, *a, **k):
        return SimpleNamespace(phase="needs_account", notice="the login node is up")

    async def torn_down(app_, *a, **k):
        return SimpleNamespace(status="down", notice="torn down")

    async def no_prepare(self):
        return None

    async def job_placed(self, which, command, *, cancel_when_running):   # the jobs' steps stand aside
        return {"placement": {"mailbox": "job-1's"}}

    monkeypatch.setattr(server, "_connect_facility", connected)
    monkeypatch.setattr(server, "_teardown_endpoint", torn_down)
    monkeypatch.setattr(mod.Check, "prepare", no_prepare)
    monkeypatch.setattr(mod.Check, "run_job", job_placed)
    log: list = []
    world = SimpleNamespace(app=app, hub=hub, log=log, steward=None)

    async def run_shell(a, command, session_id="default", shape="compute"):   # the node's and the scheduler's side
        log.append((shape, session_id, command))
        if shape == "compute" and command == mod.BLOCK_CMD:
            if fail_run_shell:
                raise RuntimeError("the block's channel broke")
            uec = a.shapes["compute"].user_endpoint_config
            box = batch.ledger_of(a).steward_box("block", f"fake-eid/{uec['hpcb_block']}")["mailbox"]
            world.steward = _Steward(hub, box, job="40", host="c001", record=f"blk-{uec['hpcb_block']}", log=log)
            world.steward.started()
            up = json.dumps({"agent": world.steward.agent, "t": time.time()})
            return ShellOutcome(phase="complete", exit_code=0, stdout=f"c001\n{up}\n", block_state="warm")
        if "sacct" in command:
            row = f"40|CANCELLED by 1000|0:15|00:00:31|cpu=3,mem=5688M,node=1|{int(time.time())}"
            return ShellOutcome(phase="complete", exit_code=0, stdout=row + "\n", block_state="warm")
        if "squeue -h -j" in command:
            return ShellOutcome(phase="complete", exit_code=0, stdout="", block_state="warm")
        if "HPCB_ERR" in command:                                       # a pilot probe: nothing listed
            return ShellOutcome(phase="complete", exit_code=0, stdout="", block_state="warm")
        log.append(("release", command))
        return ShellOutcome(phase="complete", exit_code=0, stdout="released 40\n", block_state="warm")

    monkeypatch.setattr(server, "_run_shell", run_shell)
    secrets = mod.Secrets()
    secrets.add(TOKEN)
    secrets.mask(ACCOUNT, "<account>")
    state = Path(os.environ["HPC_BRIDGE_STATE_DIR"])
    plan = mod.Plan(entry=SimpleNamespace(id="anvil-personal"), ssh_host="login", partition="debug", cores=3,
                    walltime="00:05:00", walltime_s=300, jobs=1, su_job=0.4, su_total=0.8, cpu_weight=1.0, mem_gb=5.5,
                    steward_ok=True, state_dir=state, academy_home=tmp_path / "academy", out=tmp_path / "report.json",
                    account=ACCOUNT, block=True, su_block=0.4)
    check = mod.Check(plan, mod.parse([]), secrets)
    code = asyncio.run(mod.run(check, (TOKEN, time.time() + 48 * 3600)))
    return world, check, code, mod.finish(check, code)


@pytest.mark.parametrize("block, max_jobs", [(True, 3), (False, 2)])
def test_the_jobs_envelope_leaves_room_for_the_block(tmp_path, monkeypatch, block, max_jobs):
    """Live on Anvil (2026-12-14): the jobs' envelope said max_jobs 2, and the block — a task that envelope admits —
    was refused ("1 task(s) would make 3, over the envelope's max_jobs 2"): no block, no steward. With the block
    test on, the envelope admits the jobs and the block."""
    import asyncio
    from types import SimpleNamespace

    from hpc_bridge import server

    mod = _module()
    sent: dict = {}

    async def submit_job(app, **kw):
        sent.update(kw)
        raise RuntimeError("captured")

    monkeypatch.setattr(server, "_submit_job", submit_job)
    plan = mod.Plan(entry=SimpleNamespace(id="anvil-personal"), ssh_host="login", partition="debug", cores=3,
                    walltime="00:05:00", walltime_s=300, jobs=2, su_job=0.4, su_total=1.2, cpu_weight=1.0,
                    mem_gb=5.5, steward_ok=True, state_dir=tmp_path, academy_home=tmp_path / "academy",
                    out=tmp_path / "report.json", account=ACCOUNT, block=block, su_block=0.4 if block else 0.0)
    check = mod.Check(plan, mod.parse([]), mod.Secrets())
    with pytest.raises(RuntimeError, match="captured"):
        asyncio.run(check.submit("exit", "true"))
    assert sent["envelope"]["max_jobs"] == max_jobs, sent["envelope"]


def test_the_block_path_runs_against_the_unit_tiers_world_and_passes(tmp_path, monkeypatch, capsys):
    """A block placed with its steward, warm, one command on it, its steward heard and answering live from its host,
    then stop_endpoint: the steward's end() answered `cancelling 40` before the release, `down`, CANCELLED, its
    mailbox closed — and the token nowhere."""
    w, check, code, rc = _sim_block(tmp_path, monkeypatch)
    out = capsys.readouterr().out
    b = check.block
    exps = [e for e in check.expectations([], False) if e["name"].startswith("block.")]
    failed = [e for e in exps if not e["ok"] and not e.get("info")]
    assert rc == 0 and code == 0 and not failed, (failed, out)
    assert {e["name"] for e in exps} >= {"block.terms_within_the_plan", "block.steward_placed", "block.warm",
                                        "block.steward_up_on_its_job", "block.started_heard",
                                        "block.running_from_a_live_status_answer", "block.end_accepted",
                                        "block.stop_down", "block.sacct_cancelled", "block.mailbox_closed"}
    assert b["terms_problem"] is None and b["terms"]["max_charge"] == 0.4 and b["job"] == "40"
    assert b["placement"]["key"] and b["placement"]["mailbox"] and b["ref"].startswith("fake-eid/")
    assert b["run_shell"]["hostname"] == "c001" and b["run_shell"]["steward_up"]["agent"] == w.steward.agent
    assert [e["answer"]["cancelling"] for e in b["end_answers"]] == ["40"]
    kinds = [c[0] for c in w.log]
    assert kinds.index("end") < kinds.index("release")                     # the steward's end(), then the release
    assert "compute" not in w.app.shapes                                  # down: the block's shape dropped
    assert b["stop"]["status"] == "down" and b["stop"]["spend_stopped"] is True and b["closed_by"] == "the stop"
    assert b["end_to_job_end_s"] is not None and "5. the block" in out
    names = {e["name"]: e for e in exps}
    assert names["block.ending"]["info"] and not names["block.ending"]["ok"]   # none expected: INFO, never a FAIL
    report = (tmp_path / "report.json").read_text()
    assert '"verdict": "PASS"' in report and '"cancelling": "40"' in report
    assert TOKEN not in report and TOKEN not in out and ACCOUNT not in report


def test_a_failure_mid_block_stops_the_endpoint_and_says_so(tmp_path, monkeypatch, capsys):
    w, check, code, rc = _sim_block(tmp_path, monkeypatch, fail_run_shell=True)
    out = capsys.readouterr().out
    assert code == 0 and rc == 1, out
    assert [c for c in w.log if c[0] == "release"], w.log                 # the release ran, after the failure
    assert "STOPPED: RuntimeError: the block's channel broke" in out and "VERDICT: FAIL" in out, out
    b = check.block
    assert b["stop"]["status"] == "down" and b["stopped_down"], b           # the cleanup's stop_endpoint
    assert "stop_endpoint: down" in out.split("STOPPED")[-1]
    assert "the block (Slurm job" not in out.split("What is left:")[-1]     # it ended: not left
    assert TOKEN not in (tmp_path / "report.json").read_text()


def test_a_block_with_no_steward_placed_says_why_and_stops_the_endpoint(tmp_path, monkeypatch, capsys):
    w, check, code, rc = _sim_block(tmp_path, monkeypatch, small=True)
    out = capsys.readouterr().out
    b = check.block
    assert code == 0 and rc == 1 and b["placement"]["why_none"] == "small" and "NO steward placed (small)" in out, out
    assert b["stop"]["status"] == "down" and not any(c[0] == "compute" for c in w.log)   # nothing run on it
    names = {e["name"]: e for e in check.expectations([], False)}
    assert not names["block.steward_placed"]["ok"] and names["block.stop_down"]["ok"]
    assert "block.warm" not in names


# ---- the facility route (step 5): Anvil's facility endpoint, zero SSH -------------------------------------------------

@pytest.mark.slow
def test_the_facility_dry_run_prints_its_plan_bound_and_envelope_count(short):
    rc, out = _run(short, "--route", "facility", "--dry-run")
    assert rc == 0 and "REFUSED" not in out, out
    assert "facility route (its multi-user endpoint, zero SSH; Slurm)" in out and "5aafb4c1-" in out
    assert "block 2      the same terms in the same session, once block 1's ending grace has passed" in out
    assert "expect the SAME steward key and config" in out and "block 1's job CANCELLED in the scheduler's" in out
    assert "with its End within 30 s of its steward's end() answer" in out
    assert ("0.40 SU a block × 2; 0.80 SU in all (the check's cap: 1.0 SU); at most 2 session blocks; the envelope's "
            "max_jobs counts every block (2)") in out, out
    assert "  pool " not in out and ACCOUNT not in out and not (short / "state").exists()
    # the pool: a run of its own, beside one session block — its worst case alone was 0.73 SU at 3 cores; since the
    # charge allowance each of its blocks (as short as the engine's 120 s idle release) may bill 3 min more: 1.40 SU,
    # over the cap beside a block, refused
    rc, out = _run(short, "--route", "facility", "--dry-run", "--no-second-block", "--pool-test")
    assert rc == 2 and "block 2 " not in out and "pool         1 block of 3 cores, 00:04:45, deadline 5 min" in out, out
    assert ("0.40 SU a block × 1 + the pool's worst case 1.40 SU (one block back to back to its deadline, plus two "
            "walltimes past it); 1.80 SU in all") in out and "max_jobs counts every block (2)" in out, out
    assert "REFUSED: spend: at most 1.80 SU, over the check's 1.0 SU — shorten" in out, out


@pytest.mark.slow
@pytest.mark.parametrize(("args", "why"), [
    (["--pool-test"], "spend: at most 2.20 SU, over the check's 1.0 SU — shorten --walltime, --pool-walltime or "
                      "--pool-deadline-min"),
    (["--no-second-block", "--pool-test", "--cores", "4"], "spend: at most 2.40 SU, over the check's 1.0 SU — shorten"),
    (["--no-second-block", "--pool-test", "--pool-walltime", "00:06:00"],
     "--pool-walltime '00:06:00': HH:MM:SS, at most 00:05:00"),
    (["--no-second-block", "--pool-test", "--pool-deadline-min", "0"],
     "--pool-deadline-min 0: more than 0 and at most 60"),
    (["--ssh-host", "anvil"], "--ssh-host anvil: the facility route reaches Anvil with zero SSH"),
    (["--partition", "gpu"], "--partition gpu: a GPU partition — CPU partitions only"),
    (["--partition", "wholenode"], "--partition wholenode: it hands out whole nodes"),
    (["--walltime", "00:06:00"], "--walltime 00:06:00: at most 00:05:00 a job"),
])
def test_each_facility_refusal_comes_before_anything(short, args, why):
    rc, out = _run(short, "--route", "facility", "--dry-run", *args)
    assert rc == 2 and f"REFUSED: {why}" in out and "Nothing was submitted." in out, out
    assert not (short / "state").exists()


@pytest.mark.parametrize("route", ["personal", "facility"])
def test_the_blocks_footprint_floor_is_checked_in_mb_before_anything(monkeypatch, route):
    """One core of Anvil's debug (1896 MB) clears a block's floor (stewards.BLOCK_MIN_MEM_MB, 1456 MB): on the
    personal route no refusal. On the facility route it is under the venv's build floor (stewards.BUILD_MIN_MEM_MB:
    the product places `small_install` there unless the facility home is known ready, which a plan cannot know), so
    the plan refuses it as the product would place it — review round 3's P2; 3 cores (5688 MB) clear both. Over a
    floor it would not clear, the plan refuses, naming both in MB."""
    from hpc_bridge import stewards

    mod = _module()
    a = mod.parse(["--route", route, "--cores", "1", "--state-dir", "/tmp/x", "--academy-home", "/tmp/y",
                   "--account", ACCOUNT])
    _plan, no = mod.plan_of(a, None)
    refused = [r for r in no if r.startswith("--cores")]
    if route == "facility":
        assert refused == ["--cores 1: 1896 MB a node is under 4096 MB, where a facility block builds the node "
                           "program's venv: it gets a steward only where the facility home's venv is known ready, "
                           "else none (`small_install`) — ask at least 3 cores on Anvil"], no
        three = mod.parse(["--route", route, "--cores", "3", "--state-dir", "/tmp/x", "--academy-home", "/tmp/y",
                           "--account", ACCOUNT])
        plan, no3 = mod.plan_of(three, None)
        assert not [r for r in no3 if r.startswith("--cores")] and plan is not None and plan.steward_ok, no3
    else:
        assert refused == [], no
    monkeypatch.setattr(stewards, "BLOCK_MIN_MEM_MB", 2000)
    _plan, no = mod.plan_of(a, None)
    assert ("--cores 1: 1896 MB a node is under the footprint rule's 2000 MB for a block, so no steward would be "
            "placed") in no, no


def test_the_earlier_jobs_sacct_passes_only_cancelled_at_its_stewards_end_is_info_with_no_end_and_fails_otherwise():
    """Review round 2, fix F: the scheduler's truth, held against the steward's own word — CANCELLED with its End within
    END_WINDOW_S of the `end()` answer passes; CANCELLED at another time fails (parsl's idle release also scancels as
    the same user); no End yet is INFO; another end fails."""
    mod = _module()
    assert mod.END_WINDOW_S == 30.0
    assert mod.sacct_cmd("41") == "SLURM_TIME_FORMAT=%s sacct -j 41 -n -X -P -o State,End"
    assert mod.sacct_read("CANCELLED by 7012|1797278432\n", "41") == ("CANCELLED", 1797278432.0)
    assert mod.sacct_read("a070.anvil\nsacct 41: CANCELLED by 7012|1797278432\n", "41") == ("CANCELLED", 1797278432.0)
    assert mod.sacct_read("a070\nsacct 41: none\n", "41") == (None, None) and mod.sacct_read("", "41") == (None, None)
    assert mod.sacct_read("RUNNING|Unknown\n", "41") == ("RUNNING", None)
    assert mod.sacct_read("OUT_OF_MEMORY|1797278432\n", "41") == ("OUT_OF_MEMORY", 1797278432.0)
    at = 1797278430.0
    got: list[dict] = []

    def ex(name, ok, detail, *, info=False):
        got.append({"name": name, "ok": bool(ok), "info": info, "detail": detail})

    for state, end in (("CANCELLED", at + 2), ("CANCELLED", at - 25), ("CANCELLED", at + 31), ("CANCELLED", at - 90),
                       ("CANCELLED", None), ("RUNNING", None), (None, None), ("COMPLETED", at + 1)):
        mod._sacct_expectation(ex, "e", {"job": "41", "state": state, "end": end, "end_at": at, "via": "run_shell"})
    assert [(g["ok"], g["info"]) for g in got] == [(True, False), (True, False), (False, False), (False, False),
                                                   (False, True), (False, True), (False, True), (False, False)]
    assert "another cancel" in got[2]["detail"] and "parsl's idle release" in got[3]["detail"]
    # review round 3: still live long after the answer is no lagging accounting — the cancel did not happen
    assert mod.SACCT_LAG_S == 300.0
    got.clear()
    for state, read_at in (("RUNNING", at + 301), ("RUNNING", at + 120), (None, at + 400), ("CANCELLED", at + 400)):
        mod._sacct_expectation(ex, "e", {"job": "41", "state": state, "end": at + 2 if state == "CANCELLED" else None,
                                         "end_at": at, "via": "the pool's row", "read_at": read_at})
    assert [(g["ok"], g["info"]) for g in got] == [(False, False), (False, True), (False, True), (True, False)]
    assert "did not happen" in got[0]["detail"] and "301 s after" in got[0]["detail"]


def test_the_pool_rows_command_reads_the_earlier_job_within_its_task_walltime():
    mod = _module()
    cmd = mod.pool_cmd("41")
    assert "env SLURM_TIME_FORMAT=%s sacct -j 41 -n -X -P -o State,End" in cmd and cmd.count("timeout 4 ") == 1
    assert 'echo "sacct 41: ' in cmd
    # at its worst: 3 reads of at most 4 s, 4 s apart: 24 s, within POOL_TASK_S with a margin; else 20 s, as before
    assert mod.POOL_TASK_S - 5 >= 3 * (4 + 4) and "r=$((t0 + 20 - $(date +%s)))" in cmd
    assert mod.pool_cmd(None) == mod.pool_cmd("41; rm -rf ~") == "hostname; sleep 20"   # never an unchecked id
    bash = shutil.which("bash")
    if bash is not None:
        assert subprocess.run([bash, "-n", "-c", cmd], capture_output=True).returncode == 0


@pytest.mark.slow
async def test_the_facility_path_runs_both_blocks_and_the_pool_against_the_unit_tiers_world(monkeypatch):
    """Both session blocks and the pool through the check's own steps, against the unit tier's facility world (the
    REAL MEPFacility with Anvil's published template, a FakeExchange, a runner whose check answers from Slurm job 41
    then 42): each block placed with its steward, its lay-down landed, its steward heard and answering from its host,
    stopped through its end(); the second with the first's key and config; the pool's envelope counting EVERY block
    of the run, its abort through its stewards, never down."""
    import dataclasses
    import json

    from hpc_bridge import pool, stewards
    from tests.swarm_world import FakeClock, FakeExchange
    from tests.test_facility_cores import ANVIL_SCHEMA, ANVIL_TEMPLATE
    from tests.test_server import _DoneFuture, _Res
    from tests.test_stewards_blocks import _Steward
    from tests.test_stewards_mep import _mep

    mod = _module()
    a = mod.parse(["--route", "facility", "--pool-test", "--state-dir", "/tmp/x", "--academy-home", "/tmp/y",
                   "--account", ACCOUNT])
    plan, no = mod.plan_of(a, None)   # (both at once is over the bound: the live runs split them; the steps are the same)
    assert plan is not None and plan.blocks == 2 and plan.pool and [r for r in no if "academy" not in r] == [
        "spend: at most 2.20 SU, over the check's 1.0 SU — shorten --walltime, --pool-walltime or "
        "--pool-deadline-min"], no
    hub = FakeExchange(FakeClock())
    monkeypatch.setattr("hpc_bridge.login.exchange_token", lambda app_factory=None: None)
    app = await _mep(monkeypatch, hub, on=True, footprint=False, template=ANVIL_TEMPLATE, schema=ANVIL_SCHEMA,
                     eid="anvil")
    check = mod.FacilityCheck(plan, a, mod.Secrets())
    check.app = app
    check.say = lambda line: None
    monkeypatch.setattr(mod, "POLL_S", 0)
    monkeypatch.setattr(mod, "ABORT_AGAIN_S", 0)
    monkeypatch.setattr(stewards, "ENDING_GRACE_S", 0.0)                     # block 2 need not wait out block 1's
    monkeypatch.setattr(mod, "SACCT_WAIT_S", 10)
    sacct_reads: list[str] = []
    real_submit = app.lay.submit

    def sent(command) -> str:                                                 # the session shell sends it encoded
        return " ".join(base64.b64decode(m).decode(errors="replace")
                        for m in re.findall(r"printf %s '?([A-Za-z0-9+/=]{8,})'? \| base64 -d", str(command)))

    def submit(command):                                                      # block 1's job, read from block 2
        if "SLURM_TIME_FORMAT=%s sacct -j 41 -n -X -P -o State,End" in sent(command):
            sacct_reads.append(command)
            if len(sacct_reads) > 1:                                          # the accounting catches up on read 2
                end = int(check.blocks[0]["end_at"]) + 2                      # 2 s after its steward's end() answer
                return _DoneFuture(_Res(0, f"CANCELLED by 7012|{end}\n", ""))
            return _DoneFuture(_Res(0, "RUNNING|Unknown\n", ""))
        return real_submit(command)

    app.lay.submit = submit
    real_read = stewards.read
    started: dict[tuple, object] = {}

    async def read(a_, kind, ref, *, budget_s=stewards.READ_S):   # a steward starts on the node once its block runs
        box = app.ledger.steward_box(kind, ref) or {}
        job = "501" if kind == "campaign" else app.lay._canary.worker_job
        if box.get("mailbox") and (kind, job) not in started:
            s = _Steward(hub, box["mailbox"], job=job, host="ok")
            s.started()
            started[(kind, job)] = s
        return await real_read(a_, kind, ref, budget_s=budget_s)

    monkeypatch.setattr(stewards, "read", read)
    envelopes: list[dict] = []
    real_open = pool.open_campaign

    async def open_campaign(app_, **kw):
        envelopes.append(dict(kw.get("envelope") or {}))
        return await real_open(app_, **kw)

    monkeypatch.setattr(pool, "open_campaign", open_campaign)
    b1 = await check.run_facility_block(1)
    app.lay._canary = dataclasses.replace(app.lay._canary, worker_job="42")   # the next block: another job
    b2 = await check.run_facility_block(2)
    monkeypatch.setattr(pool, "SEND_GRACE_S", 0.0)                           # drained at once once its row is back
    await check.run_pool()
    names = {e["name"]: e for e in check.expectations([], False)}
    failed = {n: e["detail"] for n, e in names.items() if not e["ok"] and not e.get("info")}
    assert not failed, failed
    assert {"block1.end_accepted", "block2.same_key_and_user_endpoint", "block2.a_new_job",
            "pool.end_accepted_once_drained", "pool.never_down"} <= set(names)
    assert b1["job"] == "41" and b2["job"] == "42" and b1["key"] == b2["key"] and b1["lay_down"] == "ready"
    assert b1["stop"]["notice"].startswith("END ACCEPTED BY ITS STEWARD") and b2["stop"]["status"] == "draining"
    assert "`scancel 41`" in b1["stop"]["notice"]                             # the user's own, if it is still listed
    read_at = b2["earlier_sacct"].pop("read_at")                              # the last read's, sent after the answer
    assert isinstance(read_at, float) and read_at >= b1["end_at"]
    assert b2["earlier_sacct"] == {"job": "41", "state": "CANCELLED", "end": float(int(b1["end_at"]) + 2),
                                   "end_at": b1["end_at"], "reads": ["RUNNING", "CANCELLED"],
                                   "via": "run_shell"}                        # the scheduler's truth, read again
    assert names["block2.earlier_job_cancelled_at_its_steward_end"]["ok"]
    assert "41" in check.pool["command"] and "sacct -j 41 -n -X -P -o State,End" in check.pool["command"]
    assert [e["max_jobs"] for e in envelopes] == [3, 3]                       # every block of the run counted
    assert TOKEN not in json.dumps(check.report([]), default=str)
