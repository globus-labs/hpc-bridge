"""The REPL loop (code review 2026-12, fix PR E: #18, #19, #20, #23, #24; ShellFunction registered once; wrap_future).

Each test is one of the review's hermetic probes (`_live/code-review-2026-12/slice-2.md`, `slice-1.md`, `slice-4.md`,
`slice-5.md`, `slice-6.md`), made a test:
- #20 (slice 6 C4): four of a campaign's diagnostics printed to stdout, which is the MCP JSON-RPC stream; the pass failure
  repeats every few seconds while Compute is unreachable.
- #24 (slice 4 C3): any parsl "Failed to start block" read as "the scheduler REJECTED these terms", a submit script
  parsl could not write to a full home included; the re-ask and the stop repeated it.
- #19 (slice 2 C2): a partition, account or size switch while the old block was queued kept the old block's cold-start
  clock, so the new block's first probe was already past the grace: "likely REJECTED" seconds after the request (#32).
- #23 (slice 1 C3, C4): `find_online_endpoint` let a status error escape, so a bring-up failed instead of falling back
  to SSH; and the SDK Client, whose constructor makes an HTTPS call, was built on the event loop.
- #18 (slice 2 C1): two commands sent at once on one session both ran, and raced on its cwd and env.
- The shell function registered once (slice 5 R1, E2; slice 2): a new ShellFunction per task made a synchronous
  registration of the whole script on every submit, and left one function per command in the user's account.
- asyncio.wrap_future (slice 2 C5): each wait on an SDK future held a thread that a client's cancel never freed, and a
  future the SDK cancelled mid-poll made poll_task raise CancelledError.
"""
from __future__ import annotations

import asyncio
import sys
import time
from pathlib import Path

import pytest

from hpc_bridge import scheduler_ops, work_queue
from hpc_bridge.profile import Profile
from hpc_bridge.runner import CanaryResult
from hpc_bridge.server import AppCtx, _ensure_endpoint_up, _shape_runtime
from tests.fake_sched import FakeSched
from tests.fakes import FakeFacility
from tests.support.runners import _FakeRunner, _Res
from tests.test_batch_phase2a import _app as _batch_app

# ---- #20: nothing the server prints goes to stdout (the MCP protocol stream) -----------------------------------------


async def test_20_a_failed_campaign_pass_is_reported_on_stderr_never_stdout(tmp_path: Path, monkeypatch, capsys):
    app = _batch_app(tmp_path, FakeSched(tmp_path / "sched", user="u"))

    async def unreachable(app, cid):
        raise RuntimeError("service unreachable")

    monkeypatch.setattr(work_queue, "tick_campaign", unreachable)
    await asyncio.wait_for(work_queue._campaign_loop(app, "camp-0123456789ab"), 10)   # one failed pass; the campaign is not recorded
    out, err = capsys.readouterr()
    assert out == "", out
    assert "campaign camp-0123456789ab pass failed (RuntimeError: service unreachable)" in err, err


def test_20_every_print_in_the_server_names_its_stream():
    """The other three (a chunk not sent, a REST pull, no client) and any later one: a `print` in a module the server
    runs says `file=`. The two command-line tools print their answer to stdout on purpose."""
    import ast

    import hpc_bridge

    src = Path(hpc_bridge.__file__).parent
    clis = {src / "confirm.py", src / "catalog" / "health.py"}
    bare = [f"{p.relative_to(src)}:{n.lineno}" for p in sorted(src.rglob("*.py")) if p not in clis
            for n in ast.walk(ast.parse(p.read_text())) if isinstance(n, ast.Call)
            and getattr(n.func, "id", None) == "print" and not any(k.arg == "file" for k in n.keywords)]
    assert bare == [], bare


# ---- #24: only the scheduler's own answer reads as "the scheduler REJECTED these terms" ------------------------------

_FULL_HOME = ("Unable to create script /scratch/u/.hpc-bridge/submit_scripts/parsl.htex.block-0.submit due to [Errno 28] "
              "No space left on device")


def test_24_a_block_parsl_could_not_write_is_not_called_a_scheduler_rejection():
    """The review's probe (slice 4 C3): parsl writes "Failed to start block N: <exception>" for ANY exception in its
    provider's submit, a submit script it could not write to a full home included."""
    from hpc_bridge.notices.block import _submit_rejected_notice
    from hpc_bridge.runner import _submit_rejected, submit_answer

    err = f"TaskExecutionFailed: Error 1: Failed to start block 0: {_FULL_HOME}"
    assert _submit_rejected(err)                          # still the block's failed submission: terminal
    said = _submit_rejected_notice(err, submit=submit_answer(err))
    assert "REJECTED" not in said and "refused these terms" not in said and "Do not retry unchanged" not in said, said
    assert "No space left on device" in said and "filesystem" in said, said


async def test_24_the_answer_the_reask_and_the_stop_name_a_full_home_not_the_scheduler(monkeypatch):
    from hpc_bridge import server
    from hpc_bridge.runner import _failed_canary
    from tests.test_rejected_words import _JOB, _UEP_DIR, _refusing, _released_none, _ssh_app, _task_failure

    monkeypatch.setenv("HPC_BRIDGE_RELEASE_BACKOFF_S", "0")
    # as the endpoint writes it: the script's path in the user endpoint's dir puts the cause past the 600-char diagnosis
    full = _task_failure(f"Unable to create script {_UEP_DIR}/submit_scripts/{_JOB}.submit due to [Errno 28] No space "
                         "left on device")
    check = _failed_canary(full)
    assert "No space left" not in check.error and check.block_error.endswith("No space left on device"), check
    app = _ssh_app()
    _refusing(app, full)
    res = await server._ensure_endpoint_up(app, partition="debug", confirm_spend=True)
    assert res.status == "down" and res.block_state == "cold", res
    assert "REJECTED" not in res.notice and "No space left on device" in res.notice, res.notice
    assert "REMOTE FILESYSTEM" in res.notice and "nothing was submitted and nothing bills" in res.notice, res.notice
    assert "the same terms can be confirmed again" in res.notice, res.notice
    again = await server._run_shell(app, "hostname", shape="compute")
    assert again.phase == "needs_confirmation", again
    assert "REJECTED" not in again.notice and "not because the scheduler refused these terms" in again.notice, (
        again.notice)
    assert "repeats a request the scheduler refuses" not in again.notice, again.notice
    monkeypatch.setattr("hpc_bridge.commands._run_shell", _released_none)
    stop = await server._stop_endpoint(app)
    assert stop.status == "down", stop
    assert stop.notice.startswith("nothing to cancel: the block's submission failed ("), stop.notice
    assert "REJECTED" not in stop.notice, stop.notice


# Review round 2 (probe p_rejected.py): a SubmitException is the scheduler's refusal only with a non-zero exit of the
# scheduler's own — not exit 0 (sbatch took the job, parsl read no id: it may be queued) nor 126/127 (no sbatch to run)
_J = "parsl.htex.block-0.1733300000.123"
_RECODE0 = (f"Error 1: Failed to start block 0: Cannot launch job {_J}: Could not read job ID from submit command "
            "standard output; recode=0, stdout=12345\n, stderr=")
_NOT_FOUND = (f"Error 1: Failed to start block 0: Cannot launch job {_J}: Could not read job ID from submit command "
              "standard output; recode=127, stdout=, stderr=/bin/sh: sbatch: command not found\n")
_TIMED_OUT = (f"Error 1: Failed to start block 0: Command 'sbatch /home/u/.globus_compute/uep.x/submit_scripts/{_J}.submit'"
              " timed out after 10 seconds")


def _rejected_words(err: str) -> tuple[bool, str]:
    from hpc_bridge.notices.block import _submit_rejected_notice
    from hpc_bridge.runner import _scheduler_refused, block_error, submit_answer

    sub = submit_answer(err)
    return _scheduler_refused(err, sub), _submit_rejected_notice(err, submit=sub, whole=block_error(err))


def test_24_a_submit_that_exited_0_may_have_queued_a_job_and_says_so():
    refused, said = _rejected_words(_RECODE0)
    assert not refused and "REJECTED" not in said, said
    assert "nothing is queued" not in said and "bills nothing" not in said, said
    assert "may" in said and "queued" in said and "squeue" in said and "qstat" in said, said
    assert "12345" not in said, said   # what parsl could not read is never quoted as a job id


def test_24_a_submit_command_that_could_not_run_is_named_not_called_a_refusal():
    refused, said = _rejected_words(_NOT_FOUND)
    assert not refused and "REJECTED" not in said and "sbatch: command not found" in said, said


def test_24_a_submit_command_that_timed_out_may_have_queued_a_job():
    """parsl does not kill a submit command that timed out: the scheduler may still have queued the job."""
    refused, said = _rejected_words(_TIMED_OUT)
    assert not refused and "REJECTED" not in said and "timed out after 10 seconds" in said, said
    assert "may" in said and "queued" in said and "squeue" in said and "qstat" in said, said


@pytest.mark.skipif(sys.platform == "win32", reason="the login node's shell: sh, awk")
def test_24_the_cold_probe_names_a_logged_failure_that_is_no_refusal(tmp_path):
    """scheduler_ops._REFUSAL_AWK read only parsl's SubmitException (`; recode=`): a block error logged for any other
    cause — a full home — left the cold probe's plain "likely REJECTED (e.g. inactive allocation, wrong account, or
    bad queue)"."""
    from hpc_bridge import scheduler_ops
    from hpc_bridge.scheduler_ops import _pilot_status_cmd
    from tests.test_rejected_words import _PID, _T, EID, REJECTED, _probe, _write_log

    error = f"\tFailed to start block 0: {_FULL_HOME}"
    log = (f"{_T}10,000001 INFO {_PID} globus_compute_endpoint.endpoint.endpoint:920 _run_command running "
           "endpoint_setup command: true hpcb_block=8\n"
           f"========== Endpoint begins: {REJECTED.uuid}\n"
           f"{_T}22,455661 ERROR {_PID} parsl.executors.status_handling:145 set_bad_state_and_fail_all Setting bad "
           f"state due to exception\nparsl.jobs.errors.TooManyJobFailuresError: Error 1:\n{error}\n\n"
           f"{_T}22,515000 INFO {_PID} globus_compute_endpoint.endpoint.endpoint:626 start_interchange \n"
           f"---------- Endpoint shutdown: {REJECTED.uuid}\n")
    root = tmp_path / "gc"
    _write_log(root, log)
    out = _probe(_pilot_status_cmd("slurm", EID, 8), root, tmp_path)
    _cat, notice = scheduler_ops._summarize_pilot(out, 58.0)
    assert "REJECTED" not in notice and "No space left on device" in notice, notice


# ---- #19: a new block's cold-start grace starts with its own request ---------------------------------------------------


def _cold_app(monkeypatch) -> tuple[AppCtx, list[float]]:
    """A billed shape whose block never answers (a check that times out: queued), and the elapsed time each pilot probe
    is handed."""
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, **kw: _FakeRunner(eid, _Res(0, "", ""),
                                                       canary_result=CanaryResult(ok=False, error="timeout"))
    seen: list[float] = []

    async def probe(app, eid, notice, elapsed, run_login, **kw):
        seen.append(elapsed)
        return "", None
    monkeypatch.setattr(scheduler_ops, "_augment_provisioning", probe)
    return app, seen


@pytest.mark.parametrize("switch", [{"partition": "B"}, {"account": "other"}])
async def test_19_a_switch_while_the_old_block_is_queued_starts_the_new_blocks_grace(monkeypatch, switch):
    """The review's probe (slice 2 C2): block A queued for ten minutes, then the user moves to new terms."""
    app, seen = _cold_app(monkeypatch)
    st = await _ensure_endpoint_up(app, partition="A", confirm_spend=True)
    assert st.status == "provisioning", st
    _shape_runtime(app, "compute").block.cold_since = time.monotonic() - 600
    st = await _ensure_endpoint_up(app, confirm_spend=True, **switch)   # a NEW block request
    assert st.status == "provisioning", st
    assert seen[-1] < 5, seen   # its own clock, not the old block's 600 s


async def test_19_the_same_terms_polled_again_keep_their_clock(monkeypatch):
    """No new request: the block still queued keeps its cold-start clock (the grace is spent once, #32)."""
    app, seen = _cold_app(monkeypatch)
    await _ensure_endpoint_up(app, partition="A", confirm_spend=True)
    _shape_runtime(app, "compute").block.cold_since = time.monotonic() - 600
    await _ensure_endpoint_up(app, partition="A", confirm_spend=True)
    assert seen[-1] > 590, seen


# ---- #23: the reuse check falls back to SSH on any web error, and builds the SDK Client off the event loop ------------

_NAME = "hpc-bridge-x"


def _slurm(client_factory):
    from hpc_bridge.facility.remote import MachineProfile, RemoteEndpointCLI, SlurmFacility, SshTarget

    prof = MachineProfile(name="m", endpoint_name=_NAME, env_setup="true", interface="eth0", partition="debug",
                          account="", worker_init="true")
    return SlurmFacility(prof, RemoteEndpointCLI(SshTarget("h"), "true"), client_factory=client_factory)


class _TwoNamed:
    """Two registrations of the name: the first one's status read fails (a 503), the second is online."""

    def get_endpoints(self, role):
        return [{"name": _NAME, "uuid": "11111111-1111-1111-1111-111111111111"},
                {"name": _NAME, "uuid": "22222222-2222-2222-2222-222222222222"}]

    def get_endpoint_status(self, eid):
        if eid.startswith("1"):
            raise RuntimeError("503 Service Unavailable")
        return {"status": "online"}


async def test_23_one_unreadable_registration_does_not_hide_the_online_one():
    """The review's probe P1 (slice 1 C3): the 503 escaped, so bootstrap failed instead of reusing or using SSH."""
    assert await _slurm(_TwoNamed).find_online_endpoint(_NAME) == "22222222-2222-2222-2222-222222222222"


async def test_23_a_status_or_client_that_fails_falls_back_to_ssh_with_its_cause_said(capsys):
    def no_client():
        raise ConnectionError("version check: api.globus.org unreachable")

    class OnlyBroken(_TwoNamed):
        def get_endpoints(self, role):
            return super().get_endpoints(role)[:1]

    assert await _slurm(no_client).find_online_endpoint(_NAME) is None
    assert await _slurm(OnlyBroken).find_online_endpoint(_NAME) is None
    err = capsys.readouterr().err
    assert "ConnectionError: version check: api.globus.org unreachable" in err, err
    assert "RuntimeError: 503 Service Unavailable" in err and "SSH" in err, err


async def test_23_a_ghost_is_skipped_for_the_next_online_registration():
    class BothOnline(_TwoNamed):
        def get_endpoint_status(self, eid):
            return {"status": "online"}

    fac = _slurm(BothOnline)
    fac.ghosts = {"11111111-1111-1111-1111-111111111111"}
    assert await fac.find_online_endpoint(_NAME) == "22222222-2222-2222-2222-222222222222"


async def test_23_the_sdk_client_is_built_off_the_event_loop(monkeypatch):
    """The review's probe P3 (slice 1 C4): Client() runs a version check over HTTPS and opens the token store; built on
    the loop, a slow network froze every tool call. Each place a facility builds one now does it in a worker thread."""
    import threading

    import globus_compute_sdk

    from hpc_bridge.facility import remote
    from hpc_bridge.facility.local import LocalFacility

    loop_thread = threading.get_ident()
    built_on: list[int] = []

    class Client(_TwoNamed):
        def __init__(self):
            built_on.append(threading.get_ident())

        def get_endpoint_status(self, eid):
            return {"status": "online"}

    from hpc_bridge import login

    checked_on: list[int] = []   # the stored-login check before the SDK's Client (a token-store read): off the loop too
    fac = _slurm(Client)
    await fac.manager_online("eid")
    await fac.find_online_endpoint(_NAME)
    await remote.online_endpoint_named(_NAME, Client)
    monkeypatch.setattr(globus_compute_sdk, "Client", Client)
    monkeypatch.setattr(login, "require_stored_login", lambda: checked_on.append(threading.get_ident()))
    await LocalFacility(cli=None).manager_online("eid")
    assert len(built_on) == 4 and loop_thread not in built_on, built_on
    assert len(checked_on) == 1 and loop_thread not in checked_on, checked_on


# ---- #18: one command at a time per session, counting a call still in its sync-wait ----------------------------------


class _SlowRunner:
    """A warm runner whose tasks stay running through the sync-wait (real futures, resolved by the test)."""

    def __init__(self, eid, timeout=0.3):
        self.endpoint_id, self.walltime, self.timeout = eid, 1780.0, timeout
        self.commands: list[str] = []
        self.futures: list = []

    def submit(self, command):
        from concurrent.futures import Future

        f: Future = Future()
        self.commands.append(command)
        self.futures.append(f)
        return f

    async def canary(self, timeout=8.0):
        return CanaryResult(ok=True, worker_host="n1")

    def sent_checks(self):
        return []

    def task_client(self):
        return None

    def close(self):
        pass


def _slow_app(timeout=0.3) -> tuple[AppCtx, list[_SlowRunner]]:
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    runners: list[_SlowRunner] = []
    app.runner_factory = lambda eid, **kw: runners.append(_SlowRunner(eid, timeout)) or runners[-1]
    _shape_runtime(app, "compute").spend_confirmed = True
    return app, runners


async def test_18_two_commands_sent_together_on_one_session_run_one_at_a_time():
    """The review's probe (slice 2 C1): parallel tool calls on session 'default' both dispatched, and raced on its cwd
    and env. The busy check saw only poll handles, not a call still inside its sync-wait."""
    from hpc_bridge.server import _run_shell

    app, runners = _slow_app()
    outs = await asyncio.gather(_run_shell(app, "cd /a && make", "default", agent_call=True),
                                _run_shell(app, "cd /b && make", "default", agent_call=True))
    assert len(runners[0].commands) == 1, runners[0].commands
    ran, refused = sorted(outs, key=lambda o: o.phase != "running")
    assert ran.phase == "running" and ran.task_id, ran
    assert refused.phase == "failed" and refused.exit_code is None, refused
    assert "session 'default'" in refused.notice and "Nothing was run" in refused.notice, refused.notice
    assert "task_id=None" not in refused.notice, refused.notice
    # once the first is a poll handle, the session is still its own: refused by the handle, as before
    later = await _run_shell(app, "pwd", "default", agent_call=True)
    assert later.phase == "failed" and ran.task_id in later.notice and len(runners[0].commands) == 1, later


async def test_18_a_reset_beside_a_running_command_is_refused_and_other_sessions_still_run():
    from hpc_bridge.server import _reset_session, _run_shell

    app, runners = _slow_app()
    cmd, reset, other = await asyncio.gather(_run_shell(app, "make", "default", agent_call=True),
                                             _reset_session(app, "default", agent_call=True),
                                             _run_shell(app, "make", "s2", agent_call=True))
    assert len(runners[0].commands) == 2, runners[0].commands   # the command, and the other session's
    assert {cmd.phase, reset.phase} == {"running", "failed"} and other.phase == "running", (cmd, reset, other)


async def test_18_the_session_is_free_again_once_the_call_returns():
    from hpc_bridge.server import _run_shell

    app, runners = _slow_app(timeout=5.0)
    first = asyncio.create_task(_run_shell(app, "true", "default", agent_call=True))
    while not runners or not runners[0].futures:
        await asyncio.sleep(0.01)
    from tests.support.runners import _Res as Done

    runners[0].futures[0].set_result(Done(0, "", ""))
    assert (await first).phase == "complete"
    runners[0].timeout = 0.05
    second = await asyncio.wait_for(_run_shell(app, "true", "default", agent_call=True), 5)   # not refused
    assert second.phase == "running" and len(runners[0].commands) == 2, second


async def test_18_hpc_bridges_own_shared_sessions_still_queue_their_reads():
    """Review round 2 (probe test_p1): the swarm's own login session (`_hpc-bridge-swarm`) is hpc-bridge's, shared on
    purpose. A second read during the first's sync-wait was refused, and `_user_jobs` read the empty refusal as "the
    user runs no jobs" — so the envelope's baseline excluded nothing. Only an agent's call is refused."""
    from hpc_bridge import swarm_sched

    app, runners = _slow_app(timeout=5.0)
    first = asyncio.create_task(swarm_sched._login_run(app, "squeue -h -o '%i|%T' # the loop's read"))
    while not runners or not runners[0].futures:
        await asyncio.sleep(0.01)
    baseline = asyncio.create_task(swarm_sched._user_jobs(app, "slurm", {"endpoint_id": app.state.endpoint_id}))
    for _ in range(100):
        if len(runners[0].futures) > 1:
            break
        await asyncio.sleep(0.01)
    assert len(runners[0].commands) == 2, "hpc-bridge's own second read was refused, not sent"
    runners[0].futures[1].set_result(_Res(0, "777\n888\n", ""))
    runners[0].futures[0].set_result(_Res(0, "", ""))
    await first
    assert await baseline == ["777", "888"]


@pytest.mark.parametrize("where", ["shared_worker_note", "activation_sh"])
async def test_18_a_raise_between_the_count_and_the_dispatch_never_wedges_the_session(monkeypatch, where):
    """Review round 2 (probe test_p2): the session was marked in _ready_session and cleared only in _dispatch_counted's
    finally, so anything raising in between left it "still waiting for its result" for good, with no task to poll; and
    the shape's in-flight count leaked."""
    from hpc_bridge import envs, live_work
    from hpc_bridge.server import _reset_session, _run_shell

    app, _runners = _slow_app(timeout=0.05)

    def boom(*a, **kw):
        raise RuntimeError("a one-off failure in the window")
    if where == "shared_worker_note":
        monkeypatch.setattr(live_work, "shared_worker_note", boom)
    else:
        monkeypatch.setattr(envs, "for_command", lambda app: envs.ForCommand(act=object()))
        monkeypatch.setattr(envs, "activation_sh", boom)
    with pytest.raises(RuntimeError):
        await _run_shell(app, "true", "default", agent_call=True)
    monkeypatch.undo()
    assert _shape_runtime(app, "compute").inflight == 0 and not app.sessions_waiting
    later = await _run_shell(app, "pwd", "default", agent_call=True)
    assert later.phase == "running", later
    reset = await _reset_session(app, "s2", agent_call=True)
    assert reset.phase in ("running", "complete"), reset


async def test_18_a_locked_ledger_in_a_held_submit_never_wedges_the_session(monkeypatch):
    """Probe test_p2b: the realistic trigger — _run_held writes its hand's ledger row after the count."""
    import sqlite3

    from hpc_bridge import sched_jobs
    from hpc_bridge.server import _run_held, _run_shell

    app, _runners = _slow_app(timeout=0.05)

    def locked(app, e, session):
        raise sqlite3.OperationalError("database is locked")
    monkeypatch.setattr(sched_jobs, "open_hand", locked)
    with pytest.raises(sqlite3.OperationalError):
        await _run_held(app, "sbatch job.sh", "default", "compute", {"id": "env-x"})
    monkeypatch.undo()
    later = await _run_shell(app, "pwd", "default", agent_call=True)
    assert later.phase == "running" and "still waiting for its result" not in (later.notice or ""), later


async def test_18_one_session_on_two_shapes_still_runs_one_command_at_a_time():
    """Probe test_p3: a session's files (<scratch_root>/sessions/<id>) are the same for every shape, so the login and
    compute shapes' commands on session "default" raced on one .cwd/.env."""
    from hpc_bridge.server import _run_shell

    app, _runners = _slow_app(timeout=0.3)
    a, b = await asyncio.gather(_run_shell(app, "cd /a && make", "default", shape="login", agent_call=True),
                                _run_shell(app, "cd /b && make", "default", shape="compute", agent_call=True))
    assert sorted([a.phase, b.phase]) == ["failed", "running"], (a, b)


# ---- the shell function is registered once per runner; the script is its argument ------------------------------------


def _counting_executor():
    """The SDK's real Executor on a mock web client that counts function registrations (POST /v3/functions); each task
    it would send comes back as a done future holding a worker's empty answer. No network."""
    import uuid
    from concurrent.futures import Future
    from unittest import mock

    from globus_compute_sdk import Executor

    client = mock.MagicMock()
    client.register_function.side_effect = lambda fn, **kw: str(uuid.uuid4())
    ex = Executor(endpoint_id=str(uuid.uuid4()), client=client)
    sent: list[dict] = []

    def send(function_id, args=(), kwargs=None):
        sent.append({"function_id": function_id, **(kwargs or {})})
        f: Future = Future()
        f.set_result(_Res(0, "HPCB_CANARY\n", ""))
        return f
    ex.submit_to_registered_function = send
    return ex, client, sent


async def test_the_shell_function_is_registered_once_and_each_script_goes_as_its_argument():
    """slice 5 R1 / E2 (probe p_register.py): a new ShellFunction per submit made the SDK register it again — a
    synchronous POST /v3/functions with the whole script, on the event loop under app.lock, one function left in the
    user's account per command or batch row, and a transient failure there shut the Executor down. 5 submits made 5."""
    from hpc_bridge.runner import GlobusRunner

    ex, client, sent = _counting_executor()
    runner = GlobusRunner("eid", executor_factory=lambda: ex, walltime=60.0)
    for i in range(5):
        runner.submit(f"echo row {i} {{x}} ${{HOME}}")
    for _ in range(3):
        assert (await runner.canary(timeout=2.0)).ok
    try:
        # one for commands, one for the canary (its own walltime): never one per task
        assert client.register_function.call_count == 2, client.register_function.call_args_list
        assert len({s["function_id"] for s in sent}) == 2 and len(sent) == 8
        # the script travels as the task's argument, whole and unescaped: ShellFunction formats only "{script}"
        assert sent[0]["script"].startswith("__hb_cmd=") and "echo row 0 {x} ${HOME}" in sent[0]["script"]
        (fn,), _kw = client.register_function.call_args_list[0]
        assert fn.cmd == "{script}" and fn.cmd.format(script=sent[0]["script"]) == sent[0]["script"]
    finally:
        ex.shutdown(wait=False, cancel_futures=True)


async def test_a_canary_near_a_deadline_reuses_its_shell_function():
    """Review round 2: the shell functions were cached by a float walltime, and connect's reattach canary waits
    `min(_REATTACH_CANARY_S, left)`, so each one near its deadline registered a function of its own."""
    from hpc_bridge.runner import GlobusRunner

    ex, client, _sent = _counting_executor()
    runner = GlobusRunner("eid", executor_factory=lambda: ex, walltime=60.0)
    try:
        for timeout in (7.3, 7.31, 7.9):
            await runner.canary(timeout=timeout)
        assert client.register_function.call_count == 1, client.register_function.call_args_list
    finally:
        ex.shutdown(wait=False, cancel_futures=True)


# ---- waits on an SDK future hold no thread (asyncio.wrap_future) -------------------------------------------------------


async def _a_poll_handle() -> tuple[AppCtx, str, object]:
    """A command still running past its sync-wait: its poll handle, and the SDK future behind it (a real one)."""
    from hpc_bridge.server import _run_shell

    app, runners = _slow_app(timeout=0.05)
    out = await _run_shell(app, "sleep 999", "default", agent_call=True)
    assert out.phase == "running" and out.task_id, out
    return app, out.task_id, runners[0].futures[0]


async def test_cancelled_polls_hold_no_thread_the_rest_of_the_server_needs():
    """slice 2 C5, probe p3: each poll_task(wait=W) waited in a default-executor thread, which a client's cancel never
    freed; that pool is min(32, cpus+4) threads, so enough cancelled polls stalled every other to_thread (the sync-wait,
    the login check, lookups) for W seconds — 4.7 s in the probe."""
    import os

    from hpc_bridge.server import _poll_task

    app, tid, _fut = await _a_poll_handle()
    polls = [asyncio.create_task(_poll_task(app, tid, wait=5.0)) for _ in range(min(32, (os.cpu_count() or 1) + 4))]
    await asyncio.sleep(0.2)
    for p in polls:
        p.cancel()   # the client gives up on each
    await asyncio.gather(*polls, return_exceptions=True)
    started = time.monotonic()
    await asyncio.to_thread(lambda: None)   # any later off-loop step
    assert time.monotonic() - started < 2.0


async def test_a_future_the_sdk_cancels_mid_poll_is_answered_not_raised():
    """slice 2 C5, probe p5: the runner closed under a poll (Executor.shutdown(cancel_futures=True)) cancels the SDK
    future; fut.result in a thread came back as asyncio.CancelledError, which `except Exception` misses, so poll_task
    died as if the client had cancelled it."""
    from hpc_bridge.server import _poll_task

    app, tid, fut = await _a_poll_handle()
    poll = asyncio.create_task(_poll_task(app, tid, wait=5.0))
    await asyncio.sleep(0.1)
    fut.cancel()
    out = await asyncio.wait_for(poll, 3)
    assert out.phase == "failed" and "cancelled" in (out.notice or ""), out


async def test_polls_of_a_long_task_leave_no_pile_of_callbacks_on_its_future():
    """Review round 2 (probe test_probe_e_wait.py::test_w2): each timed-out wait chained a new asyncio future onto the
    SDK future (about 1.4 KB each, released only when it resolves): an agent polling a day-long task every few
    seconds piled them up. One waiter per SDK future, reused; the SDK future is never cancelled."""
    import concurrent.futures

    from hpc_bridge.runner import wait_result

    f: concurrent.futures.Future = concurrent.futures.Future()
    for _ in range(200):
        with pytest.raises(TimeoutError):
            await wait_result(f, 0.0001)
    assert len(f._done_callbacks) <= 2, len(f._done_callbacks)
    assert not f.cancelled()
    f.set_result("done")
    assert await wait_result(f, 1) == "done"


async def test_a_clock_a_test_freezes_by_hand_never_freezes_the_event_loops(monkeypatch):
    """The sync-wait is now an asyncio timer (runner.wait_result). Tests that freeze time.monotonic by hand (a `clock`
    fixture) froze the event loop's clock with it — asyncio's BaseEventLoop.time reads the same function — so that
    timer never fired, and the full suite hung in test_mep_stop_names_block's reconnect test (a run_shell whose task
    outlives its sync-wait). The thread-based wait never asked the loop's clock. The loop keeps the real one
    (conftest). Checked first, so a frozen loop clock fails here at once instead of hanging."""
    from hpc_bridge.server import _run_shell

    frozen = 100000.0
    monkeypatch.setattr(time, "monotonic", lambda: frozen)
    assert asyncio.get_running_loop().time() != frozen
    app, _runners = _slow_app(timeout=0.05)
    out = await asyncio.wait_for(_run_shell(app, "sleep 999", "default", agent_call=True), 10)
    assert out.phase == "running" and out.task_id, out


# ---- the block's end, cached where only this user can write it ----------------------------------------------------------


def _pbs_block(tmp_path: Path, left_s: int) -> int:
    """A PBS block that started 10 minutes ago with `left_s` of its walltime still to run, as `qstat -f` says it; the
    real end (epoch)."""
    from tests.test_remaining_walltime_portable import _gnu_like_date, _qstat

    started = int(time.time()) - 600
    _gnu_like_date(tmp_path / "bin", stime_epoch=started)
    w = 600 + left_s
    _qstat(tmp_path / "bin", f"    stime = Fri Dec  4 10:00:00 2026\n    Resource_List.walltime = "
                             f"{w // 3600:02d}:{w % 3600 // 60:02d}:{w % 60:02d}")
    return started + w


def _left(tmp_path: Path) -> int:
    from tests.test_remaining_walltime_portable import _remaining

    return int(_remaining(tmp_path).strip("[]"))


@pytest.mark.skipif(sys.platform == "win32", reason="a POSIX worker's TMPDIR")
def test_a_block_end_planted_in_the_shared_tmpdir_is_never_believed(tmp_path):
    """REMAINING_SH cached the block's end at a predictable path in the node's shared TMPDIR (`hpcb-end-<job>`) and read
    it whenever SLURM_JOB_END_TIME is unset (PBS, older Slurm): another user's planted file made the walltime gate
    overstate the time left, and a row was admitted into a block about to end. The cache lives in this user's own 0700
    directory, trusted only when this user owns it and nobody else can write it."""
    import os

    _pbs_block(tmp_path, left_s=1200)
    lie = str(int(time.time()) + 999_999)
    (tmp_path / "hpcb-end-12.fakepbs").write_text(lie)                    # the old path, planted
    assert 1190 <= _left(tmp_path) <= 1200
    mine = tmp_path / f"hpcb-{os.getuid()}"
    assert mine.is_dir() and (mine.stat().st_mode & 0o777) == 0o700, mine
    (mine / "end-12.fakepbs").write_text(lie)
    mine.chmod(0o777)                                                      # a directory anyone could write into
    assert 1190 <= _left(tmp_path) <= 1200


@pytest.mark.skipif(sys.platform == "win32", reason="a POSIX worker's TMPDIR")
def test_the_block_end_this_user_cached_is_still_read(tmp_path):
    """The cache's point: the first row's wrapper reads qstat; later ones read the end it cached (no qstat each row)."""
    _pbs_block(tmp_path, left_s=1200)
    assert 1190 <= _left(tmp_path) <= 1200
    (tmp_path / "bin" / "qstat").write_text("#!/bin/sh\nexit 1\n")         # the scheduler no longer answers
    assert 1190 <= _left(tmp_path) <= 1200
