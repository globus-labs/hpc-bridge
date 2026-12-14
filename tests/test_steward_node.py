"""The steward role of the node program (vault `Planned/Stewards.md` §2, §3; `Modules/counterpart.md`): the hermetic
tier. The steward build's step 3a, written failing first.

A steward is the node program run as `--role steward`: one line of a job script hpc-bridge writes starts it beside the
payload, as a direct child of the batch shell, never as a Globus Compute task. It witnesses its job: it pushes events
into the record's mailbox on the exchange (`started`, `heartbeat`, `exit`, `ending`) and answers three actions through
the one `call` action the swarm role answers too: `status()`, `checkpoint(sig)` and `end()` (its own job's cancel,
and only its own). It has no command shell and no dead-man switch.

`counterpart.Steward` is the role's whole behaviour, driven here as `counterpart.Node` is: a fake clock, a fake
environment, a stub `scancel`/`qdel` on PATH. What it pins:
(a) its job's identity from the environment: Slurm, PBS, an array task (Slurm's own cancel id `<array>_<task>`), and
    none (no job to witness);
(b) its job's end time: `SLURM_JOB_END_TIME`, else the job script's start (`--t0`) or its own, plus `--walltime-s`;
(c) the §3 events, field for field, with one `seq` per steward: 1 for `started`, then +1 for each event;
(d) the four reasons for `ending` (`end`, `walltime`, `signal`, `script_exited`), and one terminal event only;
(e) the payload's `exit_code` watch (an array task's own file; an unreadable code is null; a file already there at
    its start is a requeued run's, not its payload's);
(f) `checkpoint`'s fixed signal set, and its targets: the batch shell's other children, never itself or its parent;
(g) `end()` answers first, then runs `scancel <its cancel id>` or `qdel <its PBS_JOBID>` 0.2 s later, nothing else;
(h) no dead-man switch: an hour without a call and it is still up; every swarm action is refused;
(i) the credential: one others can read is refused, a rewrite is read again into the very headers dict the exchange
    client holds (A7), and a 403 on the hosted exchange never starts a Globus login on the node;
(j) the #347 log filter; PR_SET_PDEATHSIG fails soft off Linux; the shipped file with no job exits at once;
(k) the steward is a role of `role_of`, with its own arguments (Stewards.md §7's job.sh line).
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[1] / "src" / "hpc_bridge"
MAILBOX = "0b7c9a52-1d3e-4f60-8a71-92b3c4d5e6f7"
SLURM = {"SLURM_JOB_ID": "4242", "SLURM_JOB_END_TIME": "1800003600"}
PBS = {"PBS_JOBID": "99.pbs01"}
NO_PARENT = 4_194_305   # past Linux's largest pid_max (and a Mac's 99999): a "job script" with no children, ever —
#                         a test steward's real parent is pytest's (under xdist, the controller: every worker its child)


class Clock:
    def __init__(self, t: float = 1_800_000_000.0) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t


def _steward(tmp_path: Path, env: dict[str, str] | None = None, *, payload: bool = True, clock: Clock | None = None,
             **kw):
    from hpc_bridge import counterpart

    d = tmp_path / "job"
    d.mkdir(exist_ok=True)
    later: list = []
    kw.setdefault("parent", NO_PARENT)
    st = counterpart.Steward(mailbox=MAILBOX, record="job-0123456789ab", dir=str(d), walltime_s=3600.0,
                             payload=payload, env=SLURM if env is None else env, host="node7",
                             clock=clock or Clock(), later=kw.pop("later", lambda s, fn: later.append((s, fn))),
                             **kw)
    st.later_calls = later   # what end() scheduled (its delay, its function)
    return st


# ---- (a) identity ------------------------------------------------------------------------------------------------------

def test_its_job_is_read_from_the_environment_slurm_pbs_an_array_task_or_none():
    from hpc_bridge import counterpart

    ident = counterpart.job_identity
    assert ident({"SLURM_JOB_ID": "4242"}) == {"scheduler": "slurm", "job": "4242", "task": None, "cancel_id": "4242",
                                               "end_time": None}
    assert ident(SLURM)["end_time"] == 1800003600.0
    assert ident(PBS) == {"scheduler": "pbs", "job": "99.pbs01", "task": None, "cancel_id": "99.pbs01",
                          "end_time": None}
    # a Slurm array task: its own SLURM_JOB_ID is a number of its own; the job is the array's, its cancel id <array>_<t>
    assert ident({"SLURM_JOB_ID": "1005", "SLURM_ARRAY_JOB_ID": "1001", "SLURM_ARRAY_TASK_ID": "3"}) == {
        "scheduler": "slurm", "job": "1001", "task": "3", "cancel_id": "1001_3", "end_time": None}
    # a PBS subjob: the job is the array's (PBS_ARRAY_ID), its own cancel id is its PBS_JOBID
    assert ident({"PBS_JOBID": "77[3].pbs01", "PBS_ARRAY_ID": "77[].pbs01", "PBS_ARRAY_INDEX": "3"}) == {
        "scheduler": "pbs", "job": "77[].pbs01", "task": "3", "cancel_id": "77[3].pbs01", "end_time": None}
    assert ident({}) is None and ident({"HOME": "/home/u", "PBS_JOBID": ""}) is None   # no job to witness
    assert ident({"SLURM_JOB_ID": "4242", "SLURM_JOB_END_TIME": "soon"})["end_time"] is None


# ---- (b) the end time --------------------------------------------------------------------------------------------------

def test_its_end_time_is_slurms_else_the_job_scripts_start_plus_the_walltime(tmp_path):
    clock = Clock(1_800_000_000.0)
    assert _steward(tmp_path, SLURM, clock=clock).end_time == 1800003600.0             # SLURM_JOB_END_TIME
    assert _steward(tmp_path, PBS, clock=clock, t0=1_799_999_990.5).end_time == 1_799_999_990.5 + 3600
    assert _steward(tmp_path, PBS, clock=clock).end_time == 1_800_000_000.0 + 3600     # no t0 (a block): its own start
    st = _steward(tmp_path, PBS, clock=clock)
    clock.t += 600
    got = st.act("status", {})
    assert got["remaining_s"] == 3000.0 and got["uptime_s"] == 600.0 and got["t"] == clock.t, got


# ---- (c) the events ----------------------------------------------------------------------------------------------------

COMMON = {"v", "kind", "agent", "seq", "t", "record", "scheduler", "job", "task", "host"}


def test_the_events_carry_the_schema_and_one_seq_per_steward(tmp_path):
    clock = Clock()
    st = _steward(tmp_path, SLURM, clock=clock, t0=clock.t - 0.25)
    st.registered("agent-uuid-1")
    first = st.started()
    assert set(first) == COMMON | {"end_time", "timings"}, first
    assert first["v"] == 1 and first["kind"] == "started" and first["seq"] == 1 and first["agent"] == "agent-uuid-1"
    assert (first["record"], first["scheduler"], first["job"], first["task"], first["host"]) == (
        "job-0123456789ab", "slurm", "4242", None, "node7")
    assert first["end_time"] == 1800003600.0 and first["t"] == clock.t
    assert set(first["timings"]) == {"t0", "t_proc", "t_imported", "t_registered", "t_running"}
    assert first["timings"]["t0"] == clock.t - 0.25 and first["timings"]["t_registered"] == clock.t
    clock.t += 30
    hb = st.heartbeat()
    assert set(hb) == COMMON and (hb["kind"], hb["seq"], hb["t"]) == ("heartbeat", 2, clock.t), hb
    assert st.heartbeat()["seq"] == 3
    assert st.claim_exit(3)
    ex = st.exit_event()
    assert set(ex) == COMMON | {"rc"} and (ex["kind"], ex["seq"], ex["rc"]) == ("exit", 4, 3), ex
    assert all(json.loads(json.dumps(e)) == e for e in (first, hb, ex))                  # JSON as it is sent
    assert st.act("status", {})["seq"] == 4


def test_an_ending_carries_its_reason_the_signal_and_when(tmp_path):
    clock = Clock()
    st = _steward(tmp_path, SLURM, clock=clock)
    st.registered("agent-uuid-1")
    st.started()
    assert st.claim_ending("TERM", clock.t) == "signal"
    ev = st.ending_event()
    assert set(ev) == COMMON | {"reason", "signal", "t_signal"}, ev
    assert (ev["kind"], ev["seq"], ev["reason"], ev["signal"], ev["t_signal"]) == ("ending", 2, "signal", "TERM",
                                                                                    clock.t)


# ---- (d) the four reasons ----------------------------------------------------------------------------------------------

def test_the_four_reasons_for_ending(tmp_path):
    end = 1800003600.0
    # walltime: a SIGTERM at or after the end time less 5 s
    assert _steward(tmp_path).claim_ending("TERM", end - 5) == "walltime"
    assert _steward(tmp_path).claim_ending("TERM", end + 30) == "walltime"
    # signal: any other SIGTERM (the user's scancel, hpc-bridge's, a block's idle release)
    assert _steward(tmp_path).claim_ending("TERM", end - 5.01) == "signal"
    # end: its own end() cancelled the job, so the SIGTERM that follows is its own, whenever it comes
    st = _steward(tmp_path)
    assert "cancelling" in st.act("end", {})
    assert st.claim_ending("TERM", end + 60) == "end"
    # script_exited: the kernel's SIGUSR2 (PR_SET_PDEATHSIG) once the job script is gone — its parent is not its own
    assert _steward(tmp_path, parent=NO_PARENT).claim_ending("USR2", end - 600) == "script_exited"
    # a SIGUSR2 while the job script lives is someone else's (a user's signal): no ending
    alive = _steward(tmp_path, parent=os.getppid())
    assert alive.claim_ending("USR2", end - 600) is None and alive.reason is None


def test_one_terminal_event_only_an_exit_or_an_ending(tmp_path):
    st = _steward(tmp_path)
    assert st.claim_ending("TERM", 1.0) == "signal"
    assert st.claim_ending("TERM", 2.0) is None                     # a second SIGTERM: nothing more to say
    assert not st.claim_exit(0)                                       # an ending said: its exit is not reported
    st2 = _steward(tmp_path)
    assert st2.claim_exit(3) and not st2.claim_exit(3)
    assert st2.claim_ending("TERM", 1.0) is None                    # the exit was reported: no ending after it
    assert st2.claim_ending("USR2", 1.0) is None


# ---- (e) the exit_code watch -------------------------------------------------------------------------------------------

def test_the_exit_code_watch(tmp_path):
    clock = Clock()
    st = _steward(tmp_path, clock=clock)
    f = tmp_path / "job" / "exit_code"
    assert st.payload_exit() == (False, None)
    f.write_text("3\n")
    assert st.payload_exit() == (True, 3)
    f.write_text("garbage\n")
    assert st.payload_exit() == (True, None)                        # unreadable as a number: null
    # an array task's own file
    task = _steward(tmp_path, {"SLURM_JOB_ID": "1005", "SLURM_ARRAY_JOB_ID": "1001", "SLURM_ARRAY_TASK_ID": "7"})
    assert task.payload_exit() == (False, None)                     # exit_code (another's) is not its own
    (tmp_path / "job" / "exit_code.7").write_text("0\n")
    assert task.payload_exit() == (True, 0)
    # an empty file is a write in progress, for up to 2 s; then null
    (tmp_path / "job" / "exit_code.7").unlink()
    f.unlink()
    empty = _steward(tmp_path, clock=clock)
    f.write_text("")
    assert empty.payload_exit() == (False, None)
    clock.t += 1.0
    assert empty.payload_exit() == (False, None)
    clock.t += 1.5
    assert empty.payload_exit() == (True, None)
    # no payload (a block): nothing to watch
    assert _steward(tmp_path, payload=False).payload_exit() == (False, None)


def test_an_exit_code_already_there_at_its_start_is_a_requeued_runs_not_its_payloads(tmp_path):
    (tmp_path / "job").mkdir()
    f = tmp_path / "job" / "exit_code"
    f.write_text("0\n")
    os.utime(f, (time.time() - 100, time.time() - 100))
    st = _steward(tmp_path)
    assert st.payload_exit() == (False, None)
    f.write_text("2\n")                                               # this run's payload exits
    assert st.payload_exit() == (True, 2)


# ---- (f) checkpoint ----------------------------------------------------------------------------------------------------

def test_checkpoint_takes_only_the_fixed_signal_set(tmp_path):
    st = _steward(tmp_path)                                           # a parent with no children: nothing signalled
    for sig in ("USR1", "USR2", "TERM", "INT", "CONT", "STOP", "SIGUSR1", "usr2"):
        got = st.act("checkpoint", {"sig": sig})
        assert "refused" not in got and got["signalled"] == [], (sig, got)
        assert got["signal"] == sig.upper().removeprefix("SIG")
    for sig in ("KILL", "HUP", "9", "", None, 10):
        assert "refused" in st.act("checkpoint", {"sig": sig}), sig
    assert "refused" in st.act("checkpoint", {})                     # it names its signal
    block = _steward(tmp_path, payload=False)
    got = block.act("checkpoint", {"sig": "USR1"})
    assert "refused" in got and "no payload" in got["refused"], got   # a block has no payload of its own


@pytest.mark.skipif(not os.path.exists("/bin/bash") and not os.path.exists("/usr/bin/bash"), reason="needs bash")
def test_checkpoint_signals_the_batch_shells_other_children_never_itself_or_its_parent(tmp_path):
    marks = tmp_path / "marks"
    marks.mkdir()
    # the "job script": a shell with two children, the payload's, each trapping USR1
    child = f'trap "echo got >> {marks}/$$; exit 0" USR1; echo up > {marks}/up.$$; while :; do sleep 0.1; done'
    script = f"bash -c '{child}' & bash -c '{child}' & trap 'echo parent >> {marks}/parent' USR1; wait; wait"
    shell = subprocess.Popen(["bash", "-c", script])
    try:
        end = time.monotonic() + 10
        while len(list(marks.glob("up.*"))) < 2:
            assert time.monotonic() < end, "the payload never started"
            time.sleep(0.05)
        st = _steward(tmp_path, parent=shell.pid)
        got = st.act("checkpoint", {"sig": "USR1"})
        kids = sorted(int(p.name.split(".")[1]) for p in marks.glob("up.*"))
        assert sorted(got["signalled"]) == kids and os.getpid() not in got["signalled"], (got, kids)
        assert shell.pid not in got["signalled"]
        end = time.monotonic() + 10
        while sorted(int(p.name) for p in marks.iterdir() if p.name.isdigit()) != kids:
            assert time.monotonic() < end, list(marks.iterdir())
            time.sleep(0.05)
        assert not (marks / "parent").exists()                       # never its parent (the batch shell)
        shell.wait(timeout=10)
    finally:
        from hpc_bridge import counterpart

        for pid in counterpart.children_of(shell.pid):   # a payload left looping by a failure
            os.kill(pid, signal.SIGKILL)
        if shell.poll() is None:
            shell.kill()


# ---- (g) end() ---------------------------------------------------------------------------------------------------------

def _stub(tmp_path: Path, name: str) -> Path:
    """A stub scheduler command on PATH: it writes its arguments, one per line, to <name>.args."""
    bin_ = tmp_path / "bin"
    bin_.mkdir(exist_ok=True)
    p = bin_ / name
    p.write_text(f'#!/bin/sh\nfor a in "$@"; do echo "$a"; done > "{tmp_path}/{name}.args"\n')
    p.chmod(0o755)
    return tmp_path / f"{name}.args"


@pytest.mark.parametrize(("env", "cmd", "own"), [
    (SLURM, "scancel", "4242"),
    (PBS, "qdel", "99.pbs01"),
    ({"SLURM_JOB_ID": "1005", "SLURM_ARRAY_JOB_ID": "1001", "SLURM_ARRAY_TASK_ID": "3"}, "scancel", "1001_3"),
    ({"PBS_JOBID": "77[3].pbs01", "PBS_ARRAY_ID": "77[].pbs01", "PBS_ARRAY_INDEX": "3"}, "qdel", "77[3].pbs01"),
])
def test_end_answers_first_then_cancels_its_own_job_only(tmp_path, monkeypatch, env, cmd, own):
    args = _stub(tmp_path, cmd)
    monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}")
    st = _steward(tmp_path, env)
    got = st.act("end", {})
    assert got["cancelling"] == own and got["command"] == cmd, got
    assert not args.exists()                                          # the answer first: nothing has run yet
    assert [s for s, _ in st.later_calls] == [0.2]                    # its cancel: 0.2 s after the answer
    st.later_calls[0][1]()
    assert args.read_text().split("\n")[:-1] == [own]                 # its own id, and nothing else (never -u)
    assert st.end_command() == [cmd, own]
    again = st.act("end", {})                                         # a second end(): the same answer, no second run
    assert again["cancelling"] == own and len(st.later_calls) == 1, again


def test_end_runs_the_stub_on_its_own_timer(tmp_path, monkeypatch):
    from hpc_bridge import counterpart

    args = _stub(tmp_path, "scancel")
    monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}")
    d = tmp_path / "job"
    d.mkdir()
    st = counterpart.Steward(mailbox=MAILBOX, record="job-0123456789ab", dir=str(d), walltime_s=600.0,
                             payload=True, env=SLURM, parent=NO_PARENT)
    t = time.monotonic()
    assert st.act("end", {})["cancelling"] == "4242"
    end = t + 10
    while not args.exists():
        assert time.monotonic() < end, "end() never ran its cancel"
        time.sleep(0.02)
    assert time.monotonic() - t >= 0.19 and args.read_text() == "4242\n"


def test_end_is_refused_with_no_job_or_once_the_job_ends_on_its_own(tmp_path):
    none = _steward(tmp_path, {})
    assert "refused" in none.act("end", {}) and none.later_calls == []
    exited = _steward(tmp_path)
    exited.claim_exit(0)
    got = exited.act("end", {})                 # a cancel now would turn its COMPLETED or FAILED into CANCELLED
    assert "refused" in got and exited.later_calls == [], got
    ending = _steward(tmp_path)
    ending.claim_ending("TERM", 1.0)
    assert "refused" in ending.act("end", {}) and ending.later_calls == []
    written = _steward(tmp_path)                 # its payload's exit_code is written, and not yet seen by its watch
    (tmp_path / "job" / "exit_code").write_text("0\n")
    assert "refused" in written.act("end", {}) and written.later_calls == []


def test_a_cancel_that_failed_is_not_its_own_so_the_sigterm_after_it_reads_as_what_it_is(tmp_path, monkeypatch):
    bin_ = tmp_path / "bin"
    bin_.mkdir()
    (bin_ / "scancel").write_text("#!/bin/sh\necho 'scancel: error: Kill job error on job id 4242' >&2\nexit 1\n")
    (bin_ / "scancel").chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_}{os.pathsep}{os.environ['PATH']}")
    st = _steward(tmp_path)
    assert "cancelling" in st.act("end", {})
    st.later_calls[0][1]()
    assert not st.by_end
    assert st.claim_ending("TERM", 1800003600.0) == "walltime"      # its walltime, not its own end()


# ---- (h) no dead-man switch; no shell ----------------------------------------------------------------------------------

def test_no_dead_man_switch_an_hour_without_a_call_and_it_is_still_up(tmp_path):
    clock = Clock()
    st = _steward(tmp_path, PBS, clock=clock)
    st.registered("agent-uuid-1")
    clock.t += 3600 + 1
    got = st.act("status", {})
    assert got["ending"] is None and got["rc"] is None and got["remaining_s"] < 0, got   # past its walltime: still up
    assert not hasattr(st, "tick") and st.reason is None and not st.exited


def test_every_swarm_action_is_refused_and_every_answer_is_json(tmp_path):
    st = _steward(tmp_path)
    for action, args in (("run", {"session": "a", "command": "echo x"}), ("poll", {"ticket": "1"}),
                         ("signal", {"sig": "TERM"}), ("reset", {}), ("renew", {}), ("nope", {})):
        got = st.act(action, args)
        assert "refused" in got and "no action" in got["refused"], (action, got)
    assert "refused" in st.act("status", ["not", "an", "object"])
    for action, args in (("status", {}), ("checkpoint", {"sig": "USR1"}), ("checkpoint", {"sig": "KILL"}),
                         ("end", {}), ("run", {})):
        got = st.act(action, args)
        assert isinstance(got, dict) and json.loads(json.dumps(got)) == got, (action, got)


def test_status_states_its_identity_clock_and_progress(tmp_path):
    clock = Clock()
    st = _steward(tmp_path, SLURM, clock=clock)
    st.registered("agent-uuid-1")
    st.started()
    got = st.act("status", {})
    assert {"agent", "record", "scheduler", "job", "task", "cancel_id", "host", "t", "uptime_s", "end_time",
            "remaining_s", "rc", "ending", "seq"} <= set(got), got
    assert (got["agent"], got["job"], got["cancel_id"], got["seq"], got["ending"]) == ("agent-uuid-1", "4242", "4242",
                                                                                       1, None)
    st.claim_exit(3)
    assert st.act("status", {})["rc"] == 3


def test_registered_writes_the_marker_job_sh_waits_on(tmp_path):
    clock = Clock()
    st = _steward(tmp_path, {"SLURM_JOB_ID": "1005", "SLURM_ARRAY_JOB_ID": "1001", "SLURM_ARRAY_TASK_ID": "7"},
                  clock=clock)
    st.registered("agent-uuid-1")
    assert json.loads((tmp_path / "job" / "steward.up.7").read_text()) == {"agent": "agent-uuid-1", "t": clock.t}
    plain = _steward(tmp_path, SLURM, clock=clock)
    plain.registered("agent-uuid-2")
    assert json.loads((tmp_path / "job" / "steward.up").read_text())["agent"] == "agent-uuid-2"


# ---- (i) the credential ------------------------------------------------------------------------------------------------

def test_the_credential_is_refused_when_loose_and_read_again_when_rewritten(tmp_path, monkeypatch):
    from hpc_bridge import counterpart

    monkeypatch.setenv("HOME", str(tmp_path))
    p = tmp_path / ".hpc-bridge" / "counterpart" / "credential"
    counterpart.write_secret(".hpc-bridge/counterpart/credential", "tok-1")
    p.chmod(0o644)
    headers: dict[str, str] = {}
    watch = counterpart.CredentialWatch(str(p), headers)
    assert headers == {}                                              # others could read it: refused, never sent
    counterpart.write_secret(".hpc-bridge/counterpart/credential", "tok-2")   # rewritten 0600
    assert watch.check() and headers == {"Authorization": "Bearer tok-2"}
    same = headers
    assert not watch.check()                                          # unchanged: nothing read again
    os.utime(p, (time.time() + 5, time.time() + 5))
    counterpart.write_secret(".hpc-bridge/counterpart/credential", "tok-3-longer")
    assert watch.check() and same is headers and headers["Authorization"] == "Bearer tok-3-longer"   # the SAME dict
    p.chmod(0o644)                                                    # loose again: refused, the last token kept
    os.utime(p, (time.time() + 10, time.time() + 10))
    assert not watch.check() and headers["Authorization"] == "Bearer tok-3-longer"


def test_the_credential_path_is_the_facility_homes_or_the_named_file(monkeypatch, tmp_path):
    from hpc_bridge import counterpart

    monkeypatch.delenv("HPCB_COUNTERPART_CRED", raising=False)
    assert counterpart.credential_path() == os.path.join(counterpart.HOME, "credential")
    monkeypatch.setenv("HPCB_COUNTERPART_CRED", str(tmp_path / "c"))
    assert counterpart.credential_path() == str(tmp_path / "c")


def test_the_stewards_client_holds_the_watched_headers_and_never_starts_a_globus_login():
    """The rewrite reaches the exchange only through the factory's own dict (A7), and on the hosted exchange a 403
    must not start Academy's Globus login on a compute node: its retry then opens a session from that dict."""
    from academy.exchange.cloud.client import DEFAULT_EXCHANGE_URL

    from hpc_bridge import counterpart

    headers = {"Authorization": "Bearer tok-1"}
    f = counterpart.steward_factory({"exchange": DEFAULT_EXCHANGE_URL}, headers)
    assert f._info.additional_headers is headers                     # the SAME dict: a re-read reaches every session
    assert f._auth_method is None                                     # Academy's own choice for this URL: "globus"
    assert f._info.retries == counterpart.RETRIES and f.config.heartbeat_interval == counterpart.EXCHANGE_HB_S


# ---- (j) the #347 filter, PDEATHSIG off Linux, no job ------------------------------------------------------------------

def test_the_cancelled_error_record_of_academys_client_is_dropped_and_nothing_else():
    from hpc_bridge import counterpart

    def rec(exc: BaseException | None) -> logging.LogRecord:
        info = (type(exc), exc, None) if exc is not None else None
        return logging.LogRecord("academy.exchange.cloud.client", logging.ERROR, __file__, 1, "x", None, info)

    assert counterpart.quiet_cancelled(rec(asyncio.CancelledError())) is False
    assert counterpart.quiet_cancelled(rec(ConnectionResetError("reset"))) is True
    assert counterpart.quiet_cancelled(rec(None)) is True


@pytest.mark.skipif(sys.platform.startswith("linux"), reason="off Linux only: on Linux it is the real thing")
def test_pdeathsig_fails_soft_off_linux():
    from hpc_bridge import counterpart

    before = signal.getsignal(signal.SIGUSR2)
    assert counterpart.die_with_parent() is False
    assert signal.getsignal(signal.SIGUSR2) == before                # nothing changed in this process


def test_the_shipped_steward_with_no_job_to_witness_exits_at_once_reading_nothing(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    env = {"HOME": str(home), "PATH": os.environ.get("PATH", "/usr/bin:/bin")}
    proc = subprocess.run([sys.executable, "-I", str(SRC / "counterpart.py"), "--role", "steward",
                           "--mailbox", MAILBOX, "--record", "job-0123456789ab", "--walltime-s", "600",
                           "--dir", str(tmp_path)], env=env, capture_output=True, text=True, timeout=60)
    assert proc.returncode == 0, (proc.stdout, proc.stderr)
    assert "no job to witness" in proc.stderr and "Traceback" not in proc.stderr, proc.stderr
    assert not any(home.iterdir()) and not (tmp_path / "steward.up").exists()


# ---- (k) the role and its arguments ------------------------------------------------------------------------------------

def test_steward_is_a_role_with_its_own_arguments():
    from hpc_bridge import counterpart

    assert list(counterpart.ROLES) == ["swarm", "steward"]
    argv = ["--role", "steward", "--mailbox", MAILBOX, "--record", "job-0123456789ab", "--payload",
            "--walltime-s", "300", "--t0", "1800000000.123456789", "--dir", "/x/jobs/job-0123456789ab"]
    role, rest = counterpart.role_of(argv)
    assert role == "steward" and counterpart.ROLES[role] is counterpart.run_steward
    assert counterpart.parse_steward_args(rest) == {
        "mailbox": MAILBOX, "record": "job-0123456789ab", "dir": "/x/jobs/job-0123456789ab", "walltime_s": 300.0,
        "payload": True, "t0": 1800000000.123456789, "hb_s": 30.0}
    block = counterpart.parse_steward_args(["--mailbox", MAILBOX, "--record", "blk-0123", "--walltime-s", "7200",
                                            "--dir", "/h/.hpc-bridge/counterpart/jobs/4242", "--hb-s", "10"])
    assert block["payload"] is False and block["t0"] is None and block["hb_s"] == 10.0
    # a BSD date leaves %N as it is: the start still reads, to the second; nonsense reads as none
    assert counterpart.parse_steward_args([*rest, "--t0", "1800000000.N"])["t0"] == 1800000000.0
    assert counterpart.parse_steward_args([*rest, "--t0", "soon"])["t0"] is None
    for bad in (["--mailbox", "not-a-uuid"], ["--hb-s", "0"], ["--walltime-s", "-1"]):
        with pytest.raises(SystemExit):
            counterpart.parse_steward_args([*rest, *bad])
