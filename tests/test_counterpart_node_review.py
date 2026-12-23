"""The swarm role's `Node` and its start, against RV2's review of the node counterpart (overnight 2026-12-20; vault
`Modules/counterpart.md`). Each test was written failing first, against bfab500a (RV2's probes, kept):

(3) a command's `set -x` never buries its output under the wrapper's trace of every exported variable (names and
    values), `set -a` never puts the wrapper's own variables in the session's env, and the command's status stands;
(4) a counterpart started with HUP, INT and QUIT ignored (PBS's ssh launch line: `nohup … &` under sh) starts its
    commands with the defaults (`catch_hangups`);
(5) a reset's answer never counts what it has just killed as work left (Linux: what was detached is read in /proc);
(6) a run the node cannot start is refused with the reason, never raised out of `act`;
(7) the tail is the output's last TAIL_CHARS characters, not bytes;
(8) a command that asks for it (`separate`) keeps its stdout and stderr apart; one that does not has one stream, and
    `poll` the fields it always had;
(9) a node told to (`idle_s`) gives the job's allocation back once no command has run for that long, and cancels its
    own job if the job is still there a short while later.

Only the standard library and the node program are imported, so the file also runs in the fake node container
(`--noconftest`). Synthetic ids and values only.
"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

import pytest

from hpc_bridge import counterpart as cp

LINUX = sys.platform.startswith("linux") and os.path.isdir("/proc/self")


def _node(tmp_path: Path, **kw) -> cp.Node:
    d = tmp_path / "job"
    d.mkdir(exist_ok=True)
    n = cp.Node(swarm_id="swm-0123456789ab", job_id="job-00000000aa01", node=1, dir=str(d), dead_man_s=3600.0,
                deadline=time.time() + 86400, native="9000001.made-up", host="node-made-up", **kw)
    n.id = str(uuid.uuid4())
    return n


def _done(n: cp.Node, ticket: str, s: float = 20.0) -> dict:
    got = n.act("poll", {"ticket": ticket, "wait_s": s})
    assert got["state"] != "running", got
    return got


def _run(n: cp.Node, command: str, session: str = "s1") -> dict:
    got = n.act("run", {"session": session, "command": command, "request": uuid.uuid4().hex})
    assert "ticket" in got, got
    return _done(n, got["ticket"])


# ---- (3) the wrapper's persist step runs in a known shell state ------------------------------------------------------

def test_a_commands_set_x_never_buries_its_output_under_the_wrappers_trace(tmp_path, monkeypatch):
    """run_shell's own wrapper runs its persist loops with `set +x +a` (session_shell, review NS8); the swarm node's
    set `+eu` and IFS only, so a command that turned xtrace on had the wrapper's env-saving loop traced into its
    output — every exported variable's name AND value — and the tail returned was that trace, not its output. (A
    login-shaped environment holds 100+ variables; 80 synthetic here.)"""
    for i in range(80):
        monkeypatch.setenv(f"SYNTH_MODULE_VAR_{i:02d}", f"/opt/made-up/software/pkg-{i:02d}/lib:/opt/made-up/lib64")
    n = _node(tmp_path)
    got = _run(n, "set -x; echo THE-REAL-OUTPUT")
    assert got["rc"] == 0
    assert "THE-REAL-OUTPUT" in got["tail"], (got["truncated"], got["tail"][-300:])
    assert "SYNTH_MODULE_VAR_" not in got["tail"], "the wrapper's env dump (names and values) is in the command's tail"


def test_set_euxo_pipefail_leaves_the_commands_own_output_last_and_no_export_line(tmp_path, monkeypatch):
    """The common `set -euxo pipefail` prologue: the tail ends with the command's own output, the wrapper adds no line
    (its rc's capture and its own `set +x` are not traced either), and the status is the command's."""
    monkeypatch.setenv("SYNTH_SECRETISH_VALUE", "made-up-value-0123")
    n = _node(tmp_path)
    got = _run(n, "set -euxo pipefail; echo X")
    assert got["rc"] == 0 and got["tail"].endswith("X\n"), got["tail"][-300:]
    assert "export" not in got["tail"] and "made-up-value-0123" not in got["tail"], got["tail"]
    assert "__hpcb" not in got["tail"], got["tail"]
    got = _run(n, "set -x; (exit 3)")
    assert got["rc"] == 3 and "__hpcb" not in got["tail"], got


def test_set_a_never_puts_the_wrappers_own_variables_in_the_sessions_env_and_the_session_still_keeps_its_own(
        tmp_path):
    """With `set -a` left on, the wrapper's `__hpcb_rc` was exported and saved into the session's env file; a variable
    the command exported is still kept for the next command of its session, and `set -C` (noclobber) never stops the
    wrapper's writes."""
    n = _node(tmp_path)
    assert _run(n, "set -aC; SYNTH_KEPT=made-up-kept; cd /")["rc"] == 0
    env = (Path(n.dir) / "node1" / "s1" / "env").read_text()
    assert "__hpcb" not in env, env
    assert "SYNTH_KEPT=made-up-kept" in env, env
    got = _run(n, 'echo "$SYNTH_KEPT in $(pwd)"')
    assert got["tail"].strip() == "made-up-kept in /", got


# ---- (4) commands start with HUP, INT and QUIT at their defaults ----------------------------------------------------

_DISPOSITIONS = ("import signal as s; "
                 "print(*[s.getsignal(x) == s.SIG_IGN for x in (s.SIGHUP, s.SIGINT, s.SIGQUIT)])")


def test_a_counterpart_started_with_hangups_ignored_starts_its_commands_with_the_defaults(tmp_path):
    """PBS's ssh launch line starts nodes 1..N's counterparts as `nohup … &` under sh: HUP, INT and QUIT ignored, and an
    ignored signal stays ignored across exec, so every command there started with all three ignored (`kill -INT` did
    nothing; a `trap … INT` could not be set). `catch_hangups` catches the three with a handler that does nothing: a
    caught signal is reset to the default in an exec'd child. Run as the node runs it: a process started with the three
    ignored, its `Node` running a command that reports its own dispositions."""
    script = (f"import sys, time, uuid; sys.path.insert(0, {str(Path(cp.__file__).parent.parent)!r})\n"
              "from hpc_bridge import counterpart as cp\n"
              "if sys.argv[1] == 'caught': cp.catch_hangups()\n"
              f"n = cp.Node(swarm_id='swm-0123456789ab', job_id='job-00000000aa01', node=1, dir={str(tmp_path)!r},\n"
              "            dead_man_s=3600.0, deadline=time.time() + 86400, native='9000001.made-up')\n"
              "n.id = str(uuid.uuid4())\n"
              f"t = n.act('run', {{'session': sys.argv[1], 'command': {_DISPOSITIONS!r}.join(['python3 -c \"', '\"'])}})"
              "['ticket']\n"
              "print(n.act('poll', {'ticket': t, 'wait_s': 20})['tail'].strip())\n")

    def child(how: str) -> str:   # started as `nohup … &` under a non-interactive sh leaves it: the three ignored
        out = subprocess.run(["sh", "-c", 'trap "" HUP INT QUIT; exec "$@"', "sh", sys.executable, "-c", script, how],
                             capture_output=True, text=True, timeout=60)
        assert out.returncode == 0, out.stderr[-2000:]
        return out.stdout.strip()

    assert child("ignored") == "True True True"    # what the ssh line's nodes did (the probe: the three inherited)
    assert child("caught") == "False False False"


def test_catch_hangups_keeps_the_counterpart_alive_through_a_stray_hup():
    """Caught, not defaulted: the counterpart itself still outlives a HUP (as nohup's ignore made it)."""
    code = ("import os, signal, sys; sys.path.insert(0, sys.argv[1]); from hpc_bridge import counterpart as cp; "
            "cp.catch_hangups(); [os.kill(os.getpid(), s) for s in (signal.SIGHUP, signal.SIGINT, signal.SIGQUIT)]; "
            "print('alive')")
    out = subprocess.run([sys.executable, "-c", code, str(Path(cp.__file__).parent.parent)], capture_output=True,
                         text=True, timeout=60)
    assert (out.returncode, out.stdout.strip()) == (0, "alive"), out.stderr[-2000:]


# ---- (5) a reset's count settles -------------------------------------------------------------------------------------

@pytest.mark.skipif(not LINUX, reason="detached work is found through /proc (Linux)")
def test_a_reset_never_counts_what_it_just_killed_as_work_left(tmp_path):
    """A reset SIGKILLs the commands' groups and what they detached, then counted the node's work at once — before the
    kernel had torn the killed processes down and init reaped them: 2 to 12 of 40 were counted `running`, so a
    give-back's abort read `left` and the node stayed draining. The count now settles (`settled_work`)."""
    n = _node(tmp_path)
    n.act("run", {"session": "det", "request": "d",
                  "command": "for i in $(seq 40); do setsid python3 -c 'while True: pass' >/dev/null 2>&1 & done"})
    end = time.monotonic() + 20
    while n.work()[0] < 40 and time.monotonic() < end:
        time.sleep(0.2)
    assert n.work()[0] >= 40
    got = n.act("reset", {})
    assert got["killed"] >= 40, got
    assert (got["running"], got["unread"]) == (0, 0), f"the reset's answer counts killed processes as running: {got}"
    assert n.work() == (0, 0)


def test_a_reset_with_work_left_still_counts_it_after_settling(tmp_path, monkeypatch):
    """The settle is bounded: a reset of one session leaves another session's command running, and its answer still
    counts it — after SETTLE_S at most."""
    monkeypatch.setattr(cp, "SETTLE_S", 0.5, raising=False)   # a guard: green before the settle too
    n = _node(tmp_path)
    n.act("run", {"session": "keep", "request": "k", "command": "sleep 300"})
    n.act("run", {"session": "gone", "request": "g", "command": "sleep 300"})
    t0 = time.monotonic()
    got = n.act("reset", {"session": "gone"})
    took = time.monotonic() - t0
    try:
        assert got["running"] == 1 and got["killed"] >= 1, got
        assert took < 0.5 + cp.SCAN_S + 5.0, took
    finally:
        n.act("reset", {})


# ---- (6) a run the node cannot start is refused ----------------------------------------------------------------------

@pytest.mark.skipif(os.geteuid() == 0, reason="root writes through any mode")
def test_a_run_the_node_cannot_start_is_refused_with_a_reason_never_raised(tmp_path):
    """`act` caught only TypeError, ValueError and KeyError. A run the node cannot start (its home full: EDQUOT or ENOSPC
    writing the command file; fork failing under load: EAGAIN or ENOMEM) raised out of it; Academy sent it back as an
    error, and hpc-bridge said "No answer from node N's counterpart ... The command may or may not have run" — when it
    certainly did not. Its same request, sent again once the cause is gone, runs."""
    n = _node(tmp_path)
    sdir = Path(n.dir) / "node1"
    sdir.mkdir()
    os.chmod(sdir, 0o500)          # stands for a full quota: nothing can be written there
    try:
        got = n.act("run", {"session": "s1", "command": "echo hi", "request": "r1"})
    except OSError as exc:
        pytest.fail(f"act raised {type(exc).__name__} instead of refusing: {exc}")
    finally:
        os.chmod(sdir, 0o700)
    assert "ticket" not in got and got["refused"].startswith("PermissionError: "), got
    assert got["refused"].endswith("(nothing was started)") and str(tmp_path) not in got["refused"], got
    again = n.act("run", {"session": "s1", "command": "echo hi", "request": "r1"})
    assert _done(n, again["ticket"])["tail"] == "hi\n"


def test_a_fork_that_fails_is_refused_too(tmp_path, monkeypatch):
    n = _node(tmp_path)

    def no_fork(*_a, **_kw):
        raise BlockingIOError(11, "Resource temporarily unavailable")

    monkeypatch.setattr(cp.subprocess, "Popen", no_fork)
    got = n.act("run", {"session": "s1", "command": "echo hi", "request": "r1"})
    assert got == {"refused": "BlockingIOError: Resource temporarily unavailable (nothing was started)"}, got
    assert n.act("status", {})["sessions"] == {}


# ---- (7) the tail is characters --------------------------------------------------------------------------------------

def test_the_tail_is_the_last_tail_chars_characters_not_bytes(tmp_path):
    """`poll` answers "the output's last TAIL_CHARS characters"; `_tail` read the last TAIL_CHARS BYTES and decoded
    them: multi-byte output came back a third (or a quarter) as long, its first character cut into U+FFFD."""
    n = _node(tmp_path)
    got = _run(n, "python3 -c \"print('中' * 10000, end='')\"")
    assert got["truncated"] is True
    assert "�" not in got["tail"], repr(got["tail"][:3])
    assert got["tail"] == "中" * cp.TAIL_CHARS


@pytest.mark.parametrize("ch", ["é", "€", "😀"])   # 2, 3 and 4 bytes
def test_a_cut_through_any_multibyte_character_never_shows_a_replacement(tmp_path, ch):
    """Whatever byte of a character the read starts at (the `extra` bytes after the run move it through each)."""
    n = _node(tmp_path)
    for extra in range(4):
        got = _run(n, f"python3 -c \"print('{ch}' * 20000 + 'b' * {extra}, end='')\"", session=f"s{extra}")
        assert got["truncated"] is True, extra
        assert got["tail"] == (ch * 20000 + "b" * extra)[-cp.TAIL_CHARS:], (extra, got["tail"][:3])


def test_a_short_output_is_whole_and_an_ascii_one_cut_at_tail_chars(tmp_path):
    n = _node(tmp_path)
    got = _run(n, "printf 'héllo\\n'")
    assert (got["tail"], got["truncated"]) == ("héllo\n", False)
    got = _run(n, f"python3 -c \"print('x' * {cp.TAIL_CHARS}, end='')\"")
    assert (len(got["tail"]), got["truncated"]) == (cp.TAIL_CHARS, False)
    got = _run(n, f"python3 -c \"print('x' * {cp.TAIL_CHARS} + 'END', end='')\"")
    assert got["tail"].endswith("END") and len(got["tail"]) == cp.TAIL_CHARS and got["truncated"] is True


# ---- (8) stdout and stderr apart --------------------------------------------------------------------------------------

POLL_FIELDS = {"ticket", "session", "request", "state", "rc", "tail", "truncated", "running", "unread"}


@pytest.mark.parametrize("wrapped", [False, True])
def test_a_command_that_asks_for_it_has_its_stdout_and_stderr_apart(tmp_path, wrapped):
    n = _node(tmp_path)
    big = cp.TAIL_CHARS + 5
    for command, want in (
        ("echo out; echo err >&2; echo out2; (exit 3)", ("out\nout2\n", False, "err\n", False, 3)),
        (f"echo out; printf 'e%.0s' $(seq {big}) >&2", ("out\n", False, "e" * cp.TAIL_CHARS, True, 0)),
        (f"echo err >&2; printf 'o%.0s' $(seq {big})", ("o" * cp.TAIL_CHARS, True, "err\n", False, 0)),
        ("true", ("", False, "", False, 0)),
    ):
        got = n.act("run", {"session": "s1", "command": command, "separate": True, "wrapped": wrapped})
        got = _done(n, got["ticket"])
        assert set(got) == POLL_FIELDS | {"stderr_tail", "stderr_truncated"}
        assert (got["tail"], got["truncated"], got["stderr_tail"], got["stderr_truncated"], got["rc"]) == want


def test_a_command_that_does_not_ask_has_one_stream_and_todays_fields(tmp_path):
    n = _node(tmp_path)
    got = _run(n, "echo one; echo two >&2; echo three")
    assert (got["tail"], got["truncated"]) == ("one\ntwo\nthree\n", False)
    assert set(got) == POLL_FIELDS


# ---- (9) an idle job gives its allocation back ------------------------------------------------------------------------

class Clock:
    def __init__(self) -> None:
        self.t = time.time()

    def __call__(self) -> float:
        return self.t


def _later(n: cp.Node, clock: Clock, s: float, step: float = 1.0) -> bool:
    """`s` seconds pass, the node's clock ticking every `step`: whether it is still up."""
    for _ in range(int(s / step)):
        clock.t += step
        n.tick()
    return not n.stopped


def _idle_node(tmp_path: Path, **kw) -> tuple[cp.Node, Clock]:
    """The lead of a job told to stop after 600 s with no command, over a /proc of its own under tmp."""
    clock = Clock()
    n = _node(tmp_path, **{"clock": clock, "lead": True, "idle_s": 600.0, **kw})
    n.proc = str(tmp_path / "proc")
    os.makedirs(n.proc, exist_ok=True)
    n.dead_man_s = 86400.0                      # hpc-bridge renews it: its dead-man switch is not what ends it here
    return n, clock


def _detached(n: cp.Node, pid: int = 4_100_001) -> Path:
    """A process one of its commands detached, in the /proc under tmp (a made-up pid: read, never signalled)."""
    d = Path(n.proc) / str(pid)
    d.mkdir()
    (d / "stat").write_text(f"{pid} (sleep) S 1 {pid} {pid} 0 -1 4194304 0 0 0 0 0 0 0 0 20 0 1 0 1 0 0\n")
    (d / "environ").write_bytes(f"{cp.WORK_MARKER}={n.id}/s1".encode() + b"\0")
    return d


def test_a_node_no_command_ever_came_to_is_idle_from_its_start(tmp_path):
    n, clock = _idle_node(tmp_path)
    assert _later(n, clock, 599) and n.status()["winding"] is None
    assert not _later(n, clock, 1)
    st = n.act("status", {})
    assert (st["winding"], st["stopped"]) == ("idle", True)      # at once: nothing runs that needs a grace
    assert "refused" in n.act("run", {"session": "s1", "command": "echo late"})


def test_a_node_is_idle_from_its_last_commands_end_and_never_while_one_runs(tmp_path):
    n, clock = _idle_node(tmp_path)
    _later(n, clock, 500)
    go = tmp_path / "go"
    t = n.act("run", {"session": "s1", "command": f"while [ ! -e {go} ]; do sleep 0.05; done"})["ticket"]
    assert _later(n, clock, 3000, step=100)
    go.touch()
    _done(n, t)
    n.tick()
    assert _later(n, clock, 599)
    _run(n, "echo short")                       # over before the next tick
    assert _later(n, clock, 599)
    assert not _later(n, clock, 2) and n.status()["winding"] == "idle"


def test_what_a_command_detached_keeps_the_node_until_it_ends(tmp_path):
    n, clock = _idle_node(tmp_path)
    _run(n, "echo started it")
    d = _detached(n)
    assert _later(n, clock, 3000, step=5)
    shutil.rmtree(d)
    assert _later(n, clock, 595, step=5)
    assert not _later(n, clock, cp.IDLE_SCAN_S + 10, step=5)


def test_a_process_that_cannot_be_read_is_no_sign_of_idleness(tmp_path, monkeypatch):
    monkeypatch.setattr(cp, "SCAN_S", 0.1)
    n, clock = _idle_node(tmp_path)
    d, release = _detached(n), threading.Event()

    def hangs(path: str) -> bytes:              # as a read behind a process in D state
        release.wait(60)
        return b""

    n.read_environ = hangs
    assert _later(n, clock, 3000, step=100)
    assert n.act("status", {})["unread"] == 1
    release.set()
    shutil.rmtree(d)
    assert _later(n, clock, 500, step=100)
    assert not _later(n, clock, 300, step=100)


def test_a_command_that_comes_as_the_node_looks_is_run_and_the_node_stays(tmp_path):
    n, clock = _idle_node(tmp_path)
    work, came = n.work, []

    def look() -> tuple[int, int]:
        got = work()
        came.append(n.act("run", {"session": "s1", "command": "echo just in time"}))
        return got

    clock.t += 600
    n.work = look                               # type: ignore[method-assign]
    n.tick()
    n.work = work                               # type: ignore[method-assign]
    assert not n.stopped and _done(n, came[0]["ticket"])["tail"] == "just in time\n"


@pytest.mark.parametrize("kw", [{"idle_s": 0.0}, {"lead": False}], ids=["not-asked", "not-the-lead"])
def test_a_node_not_told_to_or_with_no_right_to_end_the_job_never_stops_for_idleness(tmp_path, kw):
    n, clock = _idle_node(tmp_path, **kw)
    assert _later(n, clock, 3500, step=100) and n.winding is None


def test_a_node_winding_down_keeps_its_own_reason_and_grace(tmp_path):
    n, clock = _idle_node(tmp_path)
    n.deadline = clock.t + 300
    assert _later(n, clock, 400) and n.status()["winding"] == "deadline"      # its grace runs, idle or not
    assert not _later(n, clock, 300, step=10) and n.status()["winding"] == "deadline"


@pytest.mark.parametrize(("scheduler", "native", "want"), [
    ("pbs", "1001.pbsserver", ["qdel", "1001.pbsserver"]),
    ("pbs", "1001[3].pbsserver", ["qdel", "1001[3].pbsserver"]),
    ("slurm", "1001", ["scancel", "1001"]),
    ("slurm", "1001_3", ["scancel", "1001_3"]),
    ("slurm", "", None), ("slurm", "-u", None), ("pbs", "1001 1002", None), ("pbs", "all", None),
    ("slurm", "1001;id", None), ("slurm", "1001\n", None),
])
def test_the_cancel_is_the_nodes_own_job_and_a_malformed_id_cancels_nothing(scheduler, native, want):
    assert cp.cancel_command(scheduler, native) == want


@pytest.mark.slow
@pytest.mark.parametrize(("why", "left", "calls"), [
    ("idle", True, ["1001.made-up"]),           # the job is still there: its own cancel, once
    ("idle", False, []),                        # it ended in time, its processes with it
    ("deadline", True, []), (None, True, []),   # any other end: the lead's exit is all there is
])
def test_an_idle_job_still_there_a_short_while_later_is_cancelled_by_its_own_id(tmp_path, monkeypatch, why, left,
                                                                                 calls):
    said = tmp_path / "said"
    (tmp_path / "bin").mkdir()
    for name in ("qdel", "scancel"):
        exe = tmp_path / "bin" / name
        exe.write_text(f"#!/bin/sh\necho {name} \"$@\" >> {said}\n")
        exe.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}:{os.environ['PATH']}")
    monkeypatch.setattr(cp, "IDLE_CANCEL_S", 1.0)
    monkeypatch.setattr(cp, "exit_within", lambda s: None)
    n = _node(tmp_path, lead=True)
    n.native, n.stopped, n.winding = "1001.made-up", True, (why, 0.0) if why else None
    pids: list[int] = []
    popen = cp.subprocess.Popen

    def started(*a, **kw):
        p = popen(*a, **kw)
        pids.append(p.pid)
        return p

    monkeypatch.setattr(cp.subprocess, "Popen", started)
    cp.keep_time(n)
    assert len(pids) == (why == "idle")
    if not left:
        os.killpg(pids[0], 9)                   # as the scheduler does when the job ends
    time.sleep(2.5)
    assert (said.read_text().splitlines() if said.exists() else []) == [f"qdel {i}" for i in calls]
