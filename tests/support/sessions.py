"""Server sessions built on a fake facility, and the scripts and clocks their tests drive them with.
(Moved out of tests/test_server.py, consolidation Stage 7.)"""
import time

from hpc_bridge.binding import _default_local_facility
from hpc_bridge.context import AppCtx
from hpc_bridge.core import Core
from hpc_bridge.facility_manager import FacilityContext
from hpc_bridge.lifecycle import EndpointState
from hpc_bridge.profile import Profile
from hpc_bridge.runner import CanaryResult
from hpc_bridge.warmth import _shape_runtime
from tests.fakes import FakeFacility
from tests.support.runners import _FakeRunner, _Res


def _confirm_slurm(app):
    """Acknowledge spend for the default billed (slurm) shape, as the budget gate would — so
    run_shell/reset tests exercise dispatch rather than tripping the deterministic spend floor."""
    _shape_runtime(app, "compute").spend_confirmed = True


class _Ctx:  # the slice of an MCP Context a tool wrapper reads: the session the lifespan started
    def __init__(self, app):
        self.request_context = type("_Req", (), {"lifespan_context": Core(app)})()

    async def report_progress(self, *a, **k):
        pass


def _unbound_app():
    """A session with no facility bound yet, as a server with no HPC_BRIDGE_MACHINE starts one."""
    return AppCtx(facility=_default_local_facility(unbound=True), profile=Profile())


def _facilities(*machines: str) -> tuple[Core, dict[str, FacilityContext]]:
    """A session bound to `machines`, in that order (the last is the default): each on its own endpoint `ep-<name>`,
    where every worker answers and a command prints that name."""
    app = AppCtx(facility=FakeFacility(), profile=Profile(), machine=machines[0])
    bound = {machines[0]: app.here}
    for name in machines[1:]:
        bound[name] = app.facility_manager.bind(FacilityContext(facility=FakeFacility(), machine=name))
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(
        eid, _Res(0, f"{eid.removeprefix('ep-')}\n", ""))
    for name, context in bound.items():
        context.facility.workers, context.state.endpoint_id = 1, f"ep-{name}"
        _confirm_slurm(app.on(context))
        assert context.key == name
    return Core(app), bound


def _warm_app(stdout, stderr="", rc=0):
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(rc, stdout, stderr))
    _confirm_slurm(app)
    return app


_SBATCH_REFUSED = ("Failed to start block 1: Cannot launch job parsl.slurm.1: Could not read job ID from submit command "
                   "standard output; recode=1, stderr='sbatch: error: Batch job submission failed: Invalid account or "
                   "account/partition combination specified'")


def _scripted_login(monkeypatch, releases=(), probes=()):
    """Script the login channel the release and the pilot probe ride (server._run_shell): each release attempt answers
    the next of `releases` (its stdout; None: a cold channel; when they run out, `released none`), each pilot probe the
    next of `probes` (its stdout; None: unreadable; when they run out, nothing listed). Returns the log of calls."""
    from hpc_bridge.models import ShellOutcome

    releases, probes, log = list(releases), list(probes), []

    async def run(a, command, session_id="default", shape="compute"):
        kind = "probe" if "HPCB_ERR" in command else "release"
        log.append((kind, command))
        queue = probes if kind == "probe" else releases
        out = queue.pop(0) if queue else ("released none\n" if kind == "release" else "")
        if out is None:
            return ShellOutcome(phase="cold_start", block_state="cold", notice="allocating nodes…")
        return ShellOutcome(phase="complete", exit_code=0, stdout=out, block_state="warm")

    monkeypatch.setattr("hpc_bridge.commands._run_shell", run)
    return log


class _PbsFacility(FakeFacility):
    def __init__(self):
        from types import SimpleNamespace

        super().__init__()
        self.profile = SimpleNamespace(scheduler="pbs")


def _ssh_app(pbs=False):
    f = _PbsFacility() if pbs else FakeFacility()
    f.workers = 1
    return AppCtx(facility=f, profile=Profile())


def _job_answer(job):
    return CanaryResult(ok=True, worker_host="b002", worker_python="3.11.7", worker_dill="0.3.9", worker_job=job)


def _skew(monkeypatch):
    """time.monotonic, shifted by skew[0] seconds — to let time pass between calls."""
    real, skew = time.monotonic, [0.0]
    monkeypatch.setattr(time, "monotonic", lambda: real() + skew[0])
    return skew


def _queued_app(monkeypatch, *, pbs=False, fresh=False):
    """An SSH endpoint whose confirmed block never came up: its check (canary) timed out, so it is still queued on the
    compute user endpoint — task "check-1" (the fake runner's). `fresh`: the endpoint's template gives each block
    request its own user endpoint (this plugin's), so a stop waits for that check to be given up."""
    monkeypatch.setenv("HPC_BRIDGE_RELEASE_BACKOFF_S", "0")
    app = _ssh_app(pbs)
    app.facility.fresh_ueps = fresh
    runner = _FakeRunner("fake-eid", _Res(0, "", ""), canary_result=CanaryResult(ok=False, error="timeout"))
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    return app, runner


def _settle_clock(monkeypatch, skew):
    """The stop's settle loop sleeps on this: advance the fake clock instead of waiting."""

    async def sleep(s):
        skew[0] += s

    monkeypatch.setattr("hpc_bridge.stopping._sleep", sleep, raising=False)


async def _none():
    return None


def _restarted_app(monkeypatch, eid, client):
    """A server just restarted onto endpoint `eid` (no runner of its own yet): its login runner's client is `client`."""
    from hpc_bridge.context import ShapeRuntime

    monkeypatch.setenv("HPC_BRIDGE_RELEASE_BACKOFF_S", "0")
    app = _ssh_app()
    app.state = EndpointState(endpoint_id=eid)
    login = _FakeRunner(eid, _Res(0, "", ""))
    login.task_client = lambda: client
    app.shapes["login"] = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"}, runner=login)
    return app


def _stub_scheduler(tmp_path, **cmds):
    """A PATH whose scheduler commands are stand-ins: each name maps to (stdout, exit code); `date` answers `+%s` with
    1000000 and `-d '<qstat time>' +%s` like GNU date (macOS's cannot). Returns an env for `bash -c`."""
    import os
    import sys

    d = tmp_path / "bin"
    d.mkdir(parents=True, exist_ok=True)
    for name, (out, rc) in cmds.items():
        (d / name).write_text(f"#!{sys.executable}\nimport sys\nsys.stdout.write({out!r})\n"
                              f"open({str(tmp_path / 'calls')!r}, 'a').write({name!r} + ' ' + ' '.join(sys.argv[1:]) + '\\n')\n"
                              f"sys.exit({rc})\n")
    (d / "date").write_text(f"#!{sys.executable}\nimport sys, datetime\na = sys.argv[1:]\n"
                            "if '-d' in a:\n"
                            "    t = datetime.datetime.strptime(a[a.index('-d') + 1], '%a %b %d %H:%M:%S %Y')\n"
                            "    print(int(t.replace(tzinfo=datetime.timezone.utc).timestamp()))\n"
                            "else:\n    print(1000000)\n")
    for f in d.iterdir():
        f.chmod(0o755)
    return {**os.environ, "PATH": f"{d}:/usr/bin:/bin", "USER": "u", "HOME": str(tmp_path)}


def _bash(cmd, env):
    import subprocess

    return subprocess.run(["bash", "-c", cmd], env=env, capture_output=True, text=True, timeout=30).stdout


def _wait_for_the_ops(monkeypatch) -> None:
    """The next teardown_endpoint call waits for the ops' own end: the seam is unset, so the 60 s default is only a
    ceiling. A call that must see the finish never gets 0.05 s: after `release` the task still writes the record on
    its thread, which a slow runner took past that wait (`tearing_down` where `down` was due: CI, 2026-11-11). The
    calls before `release` keep 0.05 s — the ops are held, so they cannot finish whatever the machine's speed."""
    monkeypatch.delenv("HPC_BRIDGE_TEARDOWN_WAIT_S")


def _login_through(monkeypatch, runner_for):
    """Every session's login channel (context.LoginChannel) runs hpc-bridge's own commands through `runner_for(app)`."""
    from hpc_bridge import commands

    monkeypatch.setattr(commands.LoginWorker, "runner", lambda self, app: runner_for(app))
