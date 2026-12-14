"""agentic/steward_live_check.py, the live check of a job's steward on Anvil's personal route (vault
`Planned/Stewards.md` §11 "Live"): its `--dry-run` and its refusals, which all come before anything reaches a
network, and the scrubber that keeps the exchange token out of everything it prints or writes. Nothing here connects,
submits or reads a real sign-in store: the script runs as a subprocess (its isolation sets the process's environment),
with a placeholder Academy store and a short state dir under /tmp (its SSH sockets' path must stay short)."""
from __future__ import annotations

import importlib.util
import io
import os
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


def test_the_dry_run_prints_the_plan_and_its_spend_and_touches_nothing(short):
    rc, out = _run(short, "--dry-run")
    assert rc == 0, out
    assert "REFUSED" not in out and "dry run: nothing connected or submitted, no network" in out, out
    assert "partition debug (per core; CPU=1)" in out and "hpc-bridge-steward-check-anvil-personal" in out
    assert "3 cores, 00:05:00: `sleep 60; exit 3`" in out and "`sleep 240`" in out
    assert "5.5 GB a node: a steward is placed" in out
    assert "0.25 SU a job; 0.50 SU in all (the check's cap: 1.0 SU); at most 2 jobs" in out
    assert ACCOUNT not in out and "<account>" in out                     # the account is never shown
    assert not (short / "state").exists()                                # nothing made, nothing reached


def test_the_largest_plan_allowed_stays_under_the_cap_and_one_job_halves_it(short):
    rc, out = _run(short, "--dry-run", "--cores", "4")
    assert rc == 0 and "0.33 SU a job; 0.67 SU in all" in out, out
    rc, out = _run(short, "--dry-run", "--no-cancel-test")
    assert rc == 0 and "0.25 SU in all" in out and "job 2 cancel" not in out, out


@pytest.mark.parametrize(("args", "why"), [
    (["--partition", "gpu-debug"], "--partition gpu-debug: a GPU partition — CPU partitions only"),
    (["--partition", "gpu"], "--partition gpu: a GPU partition — CPU partitions only"),
    (["--gres", "gpu:1"], "--gres gpu:1: never asked for here (CPU partitions only)"),
    (["--cores", "5"], "--cores 5: at most 4 a job"),
    (["--cores", "0"], "--cores 0: at most 4 a job (and at least 1)"),
    (["--cores", "2"], "--cores 2: 3.7 GB a node is under the footprint rule's 4 GB, so no steward would be placed"),
    (["--walltime", "00:06:00"], "--walltime 00:06:00: at most 00:05:00 a job"),
    (["--walltime", "01:00:00"], "--walltime 01:00:00: at most 00:05:00 a job"),
    (["--walltime", "5 min"], "--walltime '5 min': HH:MM:SS"),
    (["--partition", "wholenode"], "--partition wholenode: it hands out whole nodes"),
    (["--partition", "highmem"], "spend: at most 2.00 SU, over the check's 1.0 SU"),    # CPU=4.0 a core-hour
    (["--partition", "nosuch"], "--partition nosuch: not a partition the registry knows on Anvil"),
    (["--ssh-host=-oProxyCommand=x"], "--ssh-host '-oProxyCommand=x': a host name or an ssh alias"),
])
def test_each_refusal_comes_before_anything_and_submits_nothing(short, args, why):
    rc, out = _run(short, "--dry-run", *args)
    assert rc == 2, out
    assert f"REFUSED: {why}" in out and "Nothing was submitted." in out, out
    assert not (short / "state").exists()


def test_no_state_dir_is_refused(short):
    rc, out = _run(short, "--dry-run", state=False)
    assert rc == 2 and "REFUSED: --state-dir is required" in out, out


def test_a_state_dir_in_your_own_hpc_bridge_is_refused_and_left_alone(short):
    home = short / "home"
    home.mkdir()
    rc, out = _run(short, "--dry-run", "--state-dir", str(home / ".hpc-bridge" / "check"), home=home)
    assert rc == 2 and "is your own hpc-bridge state (~/.hpc-bridge) or inside it" in out, out
    assert not (home / ".hpc-bridge").exists()


def test_a_state_dir_too_long_for_its_ssh_sockets_is_refused(short):
    rc, out = _run(short, "--dry-run", "--state-dir", str(short / ("x" * 60)))
    assert rc == 2 and "is too long: its SSH sockets go in <state-dir>/cm" in out, out


def test_an_academy_home_with_no_sign_in_is_refused(short):
    (short / "academy" / "storage.db").unlink()
    rc, out = _run(short, "--dry-run")
    assert rc == 2 and "holds no storage.db: sign in first" in out, out


def test_without_yes_nothing_is_submitted_or_reached(short):
    rc, out = _run(short)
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
                    walltime="00:05:00", walltime_s=300, jobs=2, su_job=0.25, su_total=0.5, cpu_weight=1.0, mem_gb=5.5,
                    steward_ok=True, state_dir=state, academy_home=tmp_path / "academy", out=tmp_path / "report.json",
                    account=ACCOUNT)
    check = mod.Check(plan, mod.parse([]), secrets)
    code = asyncio.run(mod.run(check, (TOKEN, w.clock.t + 48 * 3600)))
    return w, check, code, mod.finish(check, code)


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
