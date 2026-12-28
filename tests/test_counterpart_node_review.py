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
    own job if the job is still there a short while later. Work it may not read is no sign of idleness, and why it
    ended stays in the job's directory;
(10) a command that asks for it (`result`) has its full output in a file on the shared filesystem by the time `poll`
    says it ended: whole or marked cut, 0600, its size and sha256 said, and `open` where its own background processes
    may still write; a path outside the job's directory and the scratch root is refused, a file that could not be
    written is said and leaves nothing there, and one path holds one command's output, whichever nodes write it;
(11) a cancelled job's commands end with it, whether or not the scheduler signals them itself (`cancelled`).

Only the standard library and the node program are imported, so the file also runs in the fake node container
(`--noconftest`). Synthetic ids and values only.
"""
from __future__ import annotations

import ctypes
import errno
import hashlib
import json
import os
import shutil
import signal
import stat
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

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


# ---- (11) a cancelled job's commands end with it ----------------------------------------------------------------------

_CANCELLED = """
import asyncio, sys, time
sys.path.insert(0, sys.argv[1])
from hpc_bridge import counterpart as cp

async def agent(cfg, node, *_a, **_k):      # what its agent does with a call, and at the node's end
    for i, cmd in enumerate(sys.argv[3:]):
        got = await asyncio.to_thread(node.act, "run", {"command": cmd, "session": f"s{i}"})
        assert "ticket" in got, got
    print("ready", flush=True)
    while not node.stopped:
        await asyncio.sleep(0.05)

cp._swarm_main, cp.read_config = agent, dict
cp.run_swarm(["--swarm", "swm-0123456789ab", "--job", "job-00000000aa01", "--node", "0", "--dir", sys.argv[2],
              "--dead-man-s", "900", "--deadline", str(time.time() + 900), "--native", "9000001.made-up", "--lead"])
"""


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


@pytest.mark.slow
def test_a_cancelled_jobs_commands_end_with_it(tmp_path):
    """A qdel is a SIGTERM to the processes of the job script's own session (PBS without cgroups), and a command has a
    session of its own: the node program died of the signal, and what it ran went on on the node after the job was over
    (the simulated PBS, 2026-12-24: a batch's row ran its last 14 s there, and its result came back `done`). The
    commands are told first, then killed, all within the 10 s that PBS gives before its SIGKILL."""
    pids = [tmp_path / "ends", tmp_path / "ignores"]
    said = tmp_path / "said"
    p = subprocess.Popen(
        [sys.executable, "-c", _CANCELLED, str(Path(cp.__file__).parent.parent), str(tmp_path),
         f"trap 'echo told > {said}; exit 143' TERM; echo $$ > {pids[0]}; while :; do sleep 0.1; done",
         f"trap '' TERM; echo $$ > {pids[1]}; while :; do sleep 0.1; done"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    ran: list[int] = []
    try:
        assert p.stdout is not None and p.stdout.readline().strip() == "ready", p.communicate(timeout=20)[1][-2000:]
        end = time.monotonic() + 20
        while time.monotonic() < end and not all(f.exists() and f.read_text().strip() for f in pids):
            time.sleep(0.05)
        ran = [int(f.read_text()) for f in pids]
        assert all(map(_alive, ran))
        t0 = time.monotonic()
        p.send_signal(signal.SIGTERM)
        p.wait(timeout=30)
        took = time.monotonic() - t0
        time.sleep(0.3)
        assert [_alive(x) for x in ran] == [False, False]
        assert said.read_text().strip() == "told"
        assert took < 9.5, took
    finally:
        p.kill()
        p.communicate()
        for x in ran:
            if _alive(x):
                os.killpg(os.getpgid(x), signal.SIGKILL)


@pytest.mark.slow
@pytest.mark.skipif(not LINUX, reason="what a command started beside its own group is found through /proc (Linux)")
def test_a_cancelled_command_that_ceiling_or_row_wraps_has_its_seconds_too(tmp_path):
    """`run_shell` runs a command under `timeout`, and a batch's row under `set -m`: each in a process group of its own,
    not the one of the shell the node started, which dies of the TERM at once. The node took that for the end of its
    work and killed the program in the middle of its checkpoint, 1 s after the cancel."""
    save = ("trap 'sleep 2.5; echo saved > {f}; exit 143' TERM; echo $$ > {f}.pid; while :; do sleep 0.1; done")
    files = [tmp_path / name for name in ("ceiling", "row")]
    for f in files:
        f.with_suffix(".sh").write_text(save.format(f=f))
    p = subprocess.Popen(
        [sys.executable, "-c", _CANCELLED, str(Path(cp.__file__).parent.parent), str(tmp_path),
         f"timeout -k 10 600 bash {files[0]}.sh; :", f"set -m; bash {files[1]}.sh & wait $!; :"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    pids = [f.with_suffix(".pid") for f in files]
    ran: list[int] = []
    try:
        assert p.stdout is not None and p.stdout.readline().strip() == "ready", p.communicate(timeout=20)[1][-2000:]
        end = time.monotonic() + 20
        while time.monotonic() < end and not all(f.exists() and f.read_text().strip() for f in pids):
            time.sleep(0.05)
        ran = [int(f.read_text()) for f in pids]
        t0 = time.monotonic()
        p.send_signal(signal.SIGTERM)
        p.wait(timeout=30)
        assert [f.exists() and f.read_text().strip() for f in files] == ["saved", "saved"]
        assert time.monotonic() - t0 < 9.5
    finally:
        p.kill()
        p.communicate()
        for x in ran:
            if _alive(x):
                os.kill(x, signal.SIGKILL)


def test_a_second_signal_never_meets_the_first_ones_hold_on_the_event():
    """`Event.set()` takes a lock that its own thread cannot take again: a SIGTERM handled inside the first one's
    `set()` would hold this thread, and the node's clock with it, for ever."""
    sets: list[int] = []

    class Cancelled:
        def set(self) -> None:
            sets.append(1)
            if len(sets) == 1:
                os.kill(os.getpid(), signal.SIGTERM)
                time.sleep(0.05)

    was = signal.getsignal(signal.SIGTERM)
    try:
        cp.end_when_cancelled(SimpleNamespace(cancelled=Cancelled()))
        os.kill(os.getpid(), signal.SIGTERM)
        time.sleep(0.05)
        assert sets == [1]
    finally:
        signal.signal(signal.SIGTERM, was)


def test_a_node_says_that_its_job_was_cancelled_from_the_signal_on(tmp_path):
    """The scheduler's signal may end a command before the node's clock has read it: whoever asks then what ended the
    command is told of the cancel."""
    n = _node(tmp_path)
    n.cancelled.set()
    assert n.act("status", {})["winding"] == "cancelled"


def test_a_cancel_takes_the_place_of_a_longer_wind_down(tmp_path):
    """Cancelled while it winds down for its deadline (two minutes of grace), a node ends in the cancel's few seconds;
    with nothing running, at its next tick."""
    t = [time.time()]
    n = _node(tmp_path, clock=lambda: t[0])
    set_ = tmp_path / "set"
    got = n.act("run", {"command": f"trap '' TERM; : > {set_}; while :; do sleep 0.1; done", "session": "s"})
    end = time.monotonic() + 20
    while time.monotonic() < end and not set_.exists():
        time.sleep(0.02)
    n.deadline = t[0]
    n.tick()
    assert n.winding == ("deadline", t[0]) and not n.stopped
    t[0] += 3
    n.cancelled.set()
    n.tick()
    assert n.winding == ("cancelled", t[0])
    assert "stopping" in n.act("run", {"command": "true", "session": "s"})["refused"]
    t[0] += cp.CANCEL_GRACE_S - 0.5
    n.tick()
    assert not n.stopped and n.act("poll", {"ticket": got["ticket"]})["state"] == "running"
    t[0] += 1
    n.tick()
    assert n.stopped and _done(n, got["ticket"])["state"] == "killed"
    idle = _node(tmp_path)
    idle.cancelled.set()
    idle.tick()
    idle.tick()
    assert idle.stopped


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


def _detached(n: cp.Node, pid: int = 4_100_001, start: int = 1, state: str = "S") -> Path:
    """A process one of its commands detached, in the /proc under tmp (a made-up pid: read, never signalled)."""
    d = Path(n.proc) / str(pid)
    d.mkdir()
    (d / "stat").write_text(f"{pid} (sleep) {state} 1 {pid} {pid} 0 -1 4194304 0 0 0 0 0 0 0 0 20 0 1 0 {start} 0 0\n")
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


@pytest.mark.parametrize(("ran_s", "up_s"), [(0, 3600), (1000, 3600), (3400, 4000), (5000, 5600)],
                         ids=["no-command", "over-early", "over-late", "over-after-it"])
def test_a_node_with_a_least_life_is_given_back_once_it_is_idle_and_that_life_is_over(tmp_path, ran_s, up_s):
    """`idle_s` runs from the last command's end, `min_life_s` from the job's start: a block that has used what its queue
    charges in any case goes when it has been idle, and one that has not stays for what is paid already."""
    n, clock = _idle_node(tmp_path, min_life_s=3600.0)
    began = clock.t
    if ran_s:
        go = tmp_path / "go"
        t = n.act("run", {"session": "s1", "command": f"while [ ! -e {go} ]; do sleep 0.05; done"})["ticket"]
        assert _later(n, clock, ran_s, step=100)
        go.touch()
        _done(n, t)
        n.tick()
    assert _later(n, clock, began + up_s - clock.t - 1) and n.status()["winding"] is None
    assert not _later(n, clock, 2) and n.status()["winding"] == "idle"


@pytest.mark.parametrize(("t0", "up_s"), [(-300.0, 3300), (None, 3600), (50.0, 3600)],
                         ids=["the-jobs-start", "not-told", "a-clock-ahead"])
def test_the_least_life_runs_from_the_jobs_start(tmp_path, t0, up_s):
    """The scheduler bills from there, and a setup may take minutes before the node program is up."""
    clock = Clock()
    n, _ = _idle_node(tmp_path, clock=clock, min_life_s=3600.0, t0=None if t0 is None else clock.t + t0)
    assert _later(n, clock, up_s - 1)
    assert not _later(n, clock, 2)


def test_a_node_kept_for_its_least_life_looks_at_its_processes_no_more_often(tmp_path):
    """Idle long since, and not to go yet: a look at every process of the machine each second would serve nothing."""
    n, clock = _idle_node(tmp_path, min_life_s=3600.0)
    looks, marked = [], n._marked

    def look(*a) -> cp.Scan:
        looks.append(clock.t)
        return marked(*a)

    n._marked = look                            # type: ignore[method-assign]
    assert _later(n, clock, 1200)
    assert len(looks) <= 1200 / cp.IDLE_SCAN_S


def test_what_a_command_detached_keeps_the_node_until_it_ends(tmp_path):
    n, clock = _idle_node(tmp_path)
    _run(n, "echo started it")
    d = _detached(n)
    assert _later(n, clock, 3000, step=5)
    shutil.rmtree(d)
    assert _later(n, clock, 595, step=5)
    assert not _later(n, clock, cp.IDLE_SCAN_S + 10, step=5)


def _left_in_its_group(n: cp.Node, tmp_path: Path) -> tuple[int, int]:
    """A command that is over and left a process in its own group: (the group, that process)."""
    pidfile = tmp_path / "left"
    _run(n, f"sleep 300 >/dev/null 2>&1 & echo $! > {pidfile}")
    return next(iter(n.commands.values())).proc.pid, int(pidfile.read_text())


@pytest.mark.parametrize(("state", "threads", "holds"), [
    ("S", 1, True),
    ("Z", 1, False),                            # over: whoever took it over does not collect it
    ("Z", 3, True)])                            # its first thread is over, two others run
def test_a_process_left_in_a_commands_group_is_work_only_while_it_runs(tmp_path, monkeypatch, state, threads, holds):
    """The simulated Slurm node, whose first process collects nothing: a chunk's `sleep` stayed there as a dead entry
    of its command's group, and the idle block billed on to its walltime."""
    monkeypatch.setattr(cp, "GROUP_LOOK_S", 0.0)
    n, clock = _idle_node(tmp_path)
    group, pid = _left_in_its_group(n, tmp_path)
    d = Path(n.proc) / str(pid)
    d.mkdir()
    (d / "stat").write_text(f"{pid} (sleep) {state} 1 {group} {group} 0 -1 0 0 0 0 0 0 0 0 0 20 0 {threads} 0 1 0 0\n")
    try:
        assert _later(n, clock, 3000, step=100) is holds
        assert n.running() == int(holds and not n.stopped)
    finally:
        os.kill(pid, signal.SIGKILL)


def test_a_group_whose_processes_cannot_be_read_is_still_work(tmp_path, monkeypatch):
    monkeypatch.setattr(cp, "GROUP_LOOK_S", 0.0)
    n, clock = _idle_node(tmp_path)
    _, pid = _left_in_its_group(n, tmp_path)
    try:
        assert n.running() == 1                 # listed nowhere under its /proc: not known to be over
        (d := Path(n.proc) / str(pid)).mkdir()
        (d / "stat").write_text("")
        assert n.running() == 1 and _later(n, clock, 3000, step=100)
    finally:
        os.kill(pid, signal.SIGKILL)


@pytest.mark.skipif(not LINUX, reason="an orphan's new parent is chosen by prctl (Linux)")
def test_a_real_orphan_nobody_collects_is_no_work(tmp_path):
    """This process takes the command's orphan over, as a job's supervisor does, and does not collect it."""
    n, _ = _idle_node(tmp_path)
    n.proc = "/proc"
    libc = ctypes.CDLL(None)
    assert libc.prctl(36, 1, 0, 0, 0) == 0      # PR_SET_CHILD_SUBREAPER
    pid = 0
    try:
        group, pid = _left_in_its_group(n, tmp_path)
        assert n.running() == 1
        os.kill(pid, signal.SIGKILL)
        until = time.monotonic() + 20
        while n.running() and time.monotonic() < until:
            time.sleep(0.05)
        assert cp._stat("/proc", pid)[:3] == ["Z", str(os.getpid()), str(group)]      # there still, in its group
        assert n.running() == 0
    finally:
        libc.prctl(36, 0, 0, 0, 0)
        if pid:
            os.waitpid(pid, 0)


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


@pytest.mark.parametrize(("err", "start", "state", "holds"), [
    (errno.EACCES, 101, "S", True),             # a program that may be run but not read, started by a command
    (errno.EIO, 101, "S", True),
    (errno.EACCES, 99, "S", False),             # from before the node program: the user's own login helper, `(sd-pam)`
    (errno.EACCES, 101, "Z", False),            # over, and not reaped: its environment is no longer its user's to read
    (errno.ENOENT, 101, "S", False), (errno.ESRCH, 101, "S", False)])     # gone since the listing
def test_only_a_process_that_is_gone_or_older_than_the_node_is_no_work_of_its_commands(tmp_path, err, start, state,
                                                                                        holds):
    """What refuses to be read may be a command's detached work, so the job does not end over it."""
    n, clock = _idle_node(tmp_path)
    _detached(n, os.getpid(), start=100)        # the node program itself
    _detached(n, start=start, state=state)

    def refused(path: str) -> bytes:
        raise OSError(err, os.strerror(err), path)

    n.read_environ = refused
    assert _later(n, clock, 3000, step=100) is holds
    st = n.act("status", {})                    # what hpc-bridge counts as a node's work is only what it always was
    assert (st["running"], st["unread"]) == (0, 0)


def test_a_node_with_no_descriptor_or_thread_left_to_look_with_is_not_idle(tmp_path, monkeypatch):
    def out(what):
        def fails(*a, **kw):
            raise what
        return fails

    no_descriptor = OSError(errno.EMFILE, os.strerror(errno.EMFILE))
    n, clock = _idle_node(tmp_path)
    _detached(n)
    for target, name, exc in ((cp, "open", no_descriptor), (cp.os, "listdir", no_descriptor),
                              (cp.threading.Thread, "start", RuntimeError("can't start new thread"))):
        with monkeypatch.context() as m:
            m.setattr(target, name, out(exc), raising=False)
            assert _later(n, clock, 3000, step=100), name
    n.proc = str(tmp_path / "no-proc")          # a system that has none: nothing detached is ever seen there
    assert not _later(n, clock, 700, step=100)


@pytest.mark.skipif(not LINUX or os.geteuid() == 0, reason="the kernel refuses a /proc read (Linux; never to root)")
def test_a_real_process_that_may_not_be_read_is_counted_until_it_is_over(tmp_path):
    n, _ = _idle_node(tmp_path)
    n.proc = "/proc"
    p = subprocess.Popen([sys.executable, "-c", "import ctypes, time; ctypes.CDLL(None).prctl(4, 0, 0, 0, 0); "
                          "print('up', flush=True); time.sleep(60)"], stdout=subprocess.PIPE, start_new_session=True)
    try:                                        # (4: PR_SET_DUMPABLE, off: as for a program its user may not read)
        assert p.stdout is not None and p.stdout.readline() == b"up\n"
        with pytest.raises(PermissionError):
            cp.read_environ(f"/proc/{p.pid}/environ")
        assert n._carries(p.pid, set(), lambda e: True) is None and n._marked().refused >= 1
    finally:
        p.kill()
    until = time.monotonic() + 20
    while cp._stat("/proc", p.pid)[0] != "Z" and time.monotonic() < until:       # killed, not reaped yet
        time.sleep(0.02)
    assert n._carries(p.pid, set(), lambda e: True) is False
    p.wait()


def test_a_command_that_comes_as_the_node_looks_is_run_and_the_node_stays(tmp_path):
    n, clock = _idle_node(tmp_path)
    marked, came = n._marked, []

    def look(*a) -> cp.Scan:
        got = marked(*a)
        came.append(n.act("run", {"session": "s1", "command": "echo just in time"}))
        return got

    clock.t += 600
    n._marked = look                            # type: ignore[method-assign]
    n.tick()
    n._marked = marked                          # type: ignore[method-assign]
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


@pytest.mark.parametrize("why", ["idle", "deadline"])
def test_a_job_that_ended_for_idleness_says_so_in_its_directory(tmp_path, monkeypatch, why):
    """`winding` is `idle` only as the node stops, so hardly any call can read it; any other end is said as before."""
    monkeypatch.setattr(cp, "exit_within", lambda s: None)
    monkeypatch.setattr(cp, "cancel_if_left", lambda *a: None)
    n, clock = _idle_node(tmp_path, grace_s=0.0)
    n.announce()
    record = tmp_path / "job" / "counterparts" / "node1.json"
    was = json.loads(record.read_text())
    if why == "deadline":
        n.deadline = clock.t + 1
    clock.t += 600
    cp.keep_time(n)
    assert n.stopped and n.winding is not None and n.winding[0] == why
    assert json.loads(record.read_text()) == {**was, **({"ended": "idle"} if why == "idle" else {})}


# ---- (10) a command's full output in a file --------------------------------------------------------------------------

PAST = cp.TAIL_CHARS * 5   # characters: far past what `poll` answers


def _asked(n: cp.Node, command: str, result: object, session: str = "s1", **kw) -> dict:
    return n.act("run", {"session": session, "command": command, "result": result, **kw})


def _says(path: Path) -> dict:
    """What a poll says of the file at `path`, whole."""
    body = path.read_bytes()
    return {"path": str(path), "size": len(body), "sha256": hashlib.sha256(body).hexdigest(),
            "truncated": False}


def _left(d: Path) -> list[str]:
    return sorted(str(p.relative_to(d)) for p in d.rglob("*") if p.is_file())


@pytest.mark.parametrize("wrapped", [False, True])
def test_a_commands_full_output_is_in_the_file_it_asked_for_once_it_ended(tmp_path, wrapped):
    n = _node(tmp_path)
    got = _done(n, _asked(n, f"echo first; seq {PAST // 4}; echo last >&2; (exit 3)", "out/chunk-1",
                          wrapped=wrapped)["ticket"])
    kept = tmp_path / "job" / "out" / "chunk-1"
    assert got["rc"] == 3 and got["truncated"] and got["result"] == _says(kept)
    text = kept.read_text()
    assert text == "first\n" + "".join(f"{i}\n" for i in range(1, PAST // 4 + 1)) + "last\n" and len(text) > PAST
    assert kept.stat().st_mode & 0o777 == 0o600 and kept.parent.stat().st_mode & 0o777 == 0o700
    assert _left(kept.parent) == ["chunk-1"]                  # nothing half-written beside it
    assert "stderr_result" not in got


def test_each_stream_has_a_file_of_its_own_where_they_are_apart(tmp_path):
    n = _node(tmp_path)
    got = _done(n, _asked(n, f"seq {PAST // 5}; seq 7 {PAST // 5} >&2", "r1", separate=True)["ticket"])
    job = tmp_path / "job"
    assert got["result"] == _says(job / "r1") and got["stderr_result"] == _says(job / "r1.err")
    assert (job / "r1").read_text().startswith("1\n2\n") and (job / "r1.err").read_text().startswith("7\n8\n")
    quiet = _done(n, _asked(n, "true", "r2", separate=True)["ticket"])     # an empty stream is a file too
    assert (quiet["result"]["size"], quiet["stderr_result"]["size"]) == (0, 0) and (job / "r2.err").read_bytes() == b""


def test_a_file_may_be_anywhere_under_the_scratch_root_the_server_named(tmp_path):
    root = tmp_path / "scratch"
    root.mkdir()
    n = _node(tmp_path, scratch=str(root))
    got = _done(n, _asked(n, "echo here", str(root / "batches" / "b1" / "chunk"))["ticket"])
    assert got["result"] == _says(root / "batches" / "b1" / "chunk")
    got = _done(n, _asked(n, "echo there", str(tmp_path / "job" / "x"))["ticket"])      # the job's directory still
    assert got["result"] == _says(tmp_path / "job" / "x")


def test_a_file_is_named_as_the_job_knows_its_directory_not_by_where_a_link_there_leads(tmp_path):
    """A home that is a link on the node may be reached by that name alone from the login node."""
    n = _node(tmp_path)
    (tmp_path / "home").symlink_to(tmp_path / "job")
    n.dir = str(tmp_path / "home")
    got = _done(n, _asked(n, "echo here", "out/r")["ticket"])
    assert got["result"] == _says(tmp_path / "home" / "out" / "r") and (tmp_path / "job" / "out" / "r").exists()


@pytest.mark.parametrize(("asked", "why"), [
    ("../elsewhere", "invalid"), ("out/../../elsewhere", "invalid"), ("", "invalid"), ("out/", "invalid"),
    ("a\0b", "invalid"), ("~/x", "invalid"), ("$HOME/x", "invalid"), (7, "invalid"), (["x"], "invalid"),
    ("n" * 300, "invalid"), ("/tmp/elsewhere", "outside"), ("{job}-other/x", "outside"), ("link/x", "outside"),
    ("link/new/x", "outside"), ("dangling/x", "outside"), ("there", "exists"), ("to-file", "exists"),
    ("dir", "exists"), ("there/x", "unwritable"), ("ro/x", "unwritable"), ("ro/new/x", "unwritable"),
    ("unlisted/x", "unwritable"), pytest.param("d/" * 65 + "x", "invalid", id="deep"),
    pytest.param("d/" * 3000 + "x", "invalid", id="very-deep")])
def test_a_path_the_node_may_not_write_is_refused_and_nothing_runs(tmp_path, asked, why):
    n = _node(tmp_path)
    job, away = tmp_path / "job", tmp_path / "away"
    away.mkdir()
    (job / "link").symlink_to(away)
    (job / "dangling").symlink_to(tmp_path / "not-there")
    (job / "there").write_text("mine")
    (job / "to-file").symlink_to(away / "f")                  # a link where the file would go, its target not there
    (job / "dir").mkdir()
    (job / "ro").mkdir(mode=0o500)
    (job / "unlisted").mkdir(mode=0o300)                      # the file could not be made durable there
    if why == "unwritable" and os.getuid() == 0:
        pytest.skip("root writes anywhere")
    if isinstance(asked, str):
        asked = asked.replace("{job}", str(job))
    got = _asked(n, "echo RAN > ran", asked)
    (job / "unlisted").chmod(0o700)                           # (pytest is to remove it)
    assert (got.pop("refused"), got.pop("why"), got.pop("path")) == ("result_path", why, str(asked)[:300]) and not got
    assert not n.commands and not (job / "ran").exists()
    assert not list(away.iterdir()) and not (tmp_path / "not-there").exists() and (job / "there").read_text() == "mine"


def _wound_down(n: cp.Node) -> None:
    n.deadline = time.time() - 1
    n.tick()
    assert n.winding is not None and not n.stopped


@pytest.mark.parametrize(("kw", "then"), [({"lead_only": True}, lambda n: None), ({}, cp.Node.stop_now),
                                          ({}, _wound_down)], ids=["no-shell", "stopped", "winding-down"])
def test_a_run_the_node_takes_no_more_of_makes_no_directory_for_its_file(tmp_path, kw, then):
    root = tmp_path / "scratch"
    root.mkdir()
    n = _node(tmp_path, scratch=str(root), **kw)
    then(n)
    got = _asked(n, "echo x", str(root / "batches" / "b1" / "chunk"))
    assert got == _asked(n, "echo x", None) and got["refused"] and got["refused"] != "result_path"
    assert not list(root.iterdir()) and not n.commands


@pytest.mark.parametrize("then", [cp.Node.stop_now, _wound_down], ids=["stopped", "winding-down"])
def test_a_node_that_stops_as_a_runs_path_is_looked_at_still_refuses_it(tmp_path, monkeypatch, then):
    n = _node(tmp_path)
    real = n._place
    monkeypatch.setattr(n, "_place", lambda *a: (real(*a), then(n))[0])
    assert "refused" in _asked(n, "echo x", "out/r") and not n.commands


def test_a_file_is_one_commands(tmp_path):
    """A path another command is to write is taken, its stderr's too; the same request again is the same command."""
    n = _node(tmp_path)
    try:
        first = _asked(n, "sleep 30", "r", separate=True, request="q1")
        assert _asked(n, "sleep 30", "r", separate=True, request="q1") == first
        for path in ("r", "r.err", "./r"):
            got = _asked(n, "echo x", path, session="s2")
            assert (got["refused"], got["why"]) == ("result_path", "exists"), (path, got)
    finally:
        n.stop_now()


def test_a_repeated_request_whose_file_is_there_is_its_command_not_a_refusal(tmp_path):
    n = _node(tmp_path)
    first = _asked(n, "echo once >> ran; cat ran", "r", request="q1")
    assert _done(n, first["ticket"])["result"]["size"] == 5
    assert _asked(n, "echo once >> ran; cat ran", "r", request="q1") == first
    assert (tmp_path / "job" / "ran").read_text() == "once\n"


def test_poll_says_a_command_runs_until_its_file_is_there(tmp_path, monkeypatch):
    n = _node(tmp_path)
    slow = threading.Event()
    real = cp.keep_output
    monkeypatch.setattr(cp, "keep_output", lambda *a: slow.wait(20) and real(*a))
    ticket = _asked(n, "echo out", "r")["ticket"]
    n.commands[ticket].proc.wait(20)
    got = n.act("poll", {"ticket": ticket, "wait_s": 0.2})
    assert (got["state"], got["rc"], got["tail"]) == ("running", None, "out\n") and "result" not in got
    assert not (tmp_path / "job" / "r").exists()
    slow.set()
    assert _done(n, ticket)["result"] == _says(tmp_path / "job" / "r")


@pytest.mark.parametrize("err", [errno.ENOSPC, errno.EIO])
def test_a_file_that_could_not_be_written_is_said_and_leaves_nothing_at_its_path(tmp_path, monkeypatch, err):
    n = _node(tmp_path)

    def full(fd):
        raise OSError(err, os.strerror(err), "/a/path/never/said")

    monkeypatch.setattr(cp.os, "fsync", full)
    got = _done(n, _asked(n, "echo out; echo err >&2", "out/r", separate=True)["ticket"])
    job = tmp_path / "job"
    assert (got["state"], got["rc"], got["tail"]) == ("exited", 0, "out\n")          # the command's own end stands
    assert got["result"] == {"path": f"{job}/out/r", "error": errno.errorcode[err]}
    assert got["stderr_result"] == {"path": f"{job}/out/r.err", "error": errno.errorcode[err]}
    assert _left(tmp_path / "job" / "out") == []


@pytest.mark.parametrize("err", [errno.EIO, errno.EINVAL])
def test_a_directory_that_cannot_be_synced_leaves_no_file_unless_none_there_can_be(tmp_path, monkeypatch, err):
    """An error says nothing was kept, so nothing is there. EINVAL: a filesystem that syncs no directory."""
    n = _node(tmp_path)
    fsync = os.fsync

    def no_directory(fd):
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            raise OSError(err, os.strerror(err))
        fsync(fd)

    monkeypatch.setattr(cp.os, "fsync", no_directory)
    got = _done(n, _asked(n, "echo out", "out/r")["ticket"])
    kept = tmp_path / "job" / "out" / "r"
    if err == errno.EIO:
        assert got["result"] == {"path": str(kept), "error": "EIO"} and _left(kept.parent) == []
    else:
        assert got["result"] == _says(kept)


@pytest.mark.skipif(os.geteuid() == 0, reason="root opens any directory")
def test_a_directory_that_can_no_longer_be_opened_has_no_file_put_in_it(tmp_path):
    n = _node(tmp_path)
    out = tmp_path / "job" / "out"
    got = _done(n, _asked(n, "chmod 300 out", "out/r")["ticket"])
    out.chmod(0o700)
    assert got["result"] == {"path": f"{out}/r", "error": "EACCES"} and _left(out) == []


def _output(tmp_path: Path, name: str) -> str:
    (tmp_path / name).write_text(f"{name}\n")
    return str(tmp_path / name)


def test_of_two_nodes_that_write_one_path_the_second_is_told_and_the_first_ones_file_stands(tmp_path, monkeypatch):
    dest = tmp_path / "r"
    first: list[dict] = []

    def after_the_other(put):
        def puts(new, at, **kw):                # the other node's file is put there just before this one's
            monkeypatch.undo()
            first.append(cp.keep_output(_output(tmp_path, "first"), str(dest)))
            return put(new, at, **kw)
        return puts

    for name in ("link", "replace"):
        monkeypatch.setattr(cp.os, name, after_the_other(getattr(os, name)))
    second = cp.keep_output(_output(tmp_path, "second"), str(dest))
    assert "error" not in first[0] and second == {"error": "exists"}
    assert dest.read_text() == "first\n" and _left(tmp_path) == ["first", "r", "second"]


@pytest.mark.parametrize("err", [errno.EPERM, errno.EOPNOTSUPP])
def test_a_filesystem_with_no_hard_links_keeps_a_file_all_the_same(tmp_path, monkeypatch, err):
    def none(*a, **kw):
        raise OSError(err, os.strerror(err))

    monkeypatch.setattr(cp.os, "link", none)
    dest = tmp_path / "r"
    assert "error" not in cp.keep_output(_output(tmp_path, "first"), str(dest))
    assert cp.keep_output(_output(tmp_path, "second"), str(dest)) == {"error": "exists"}
    assert dest.read_text() == "first\n" and _left(tmp_path) == ["first", "r", "second"]


def test_a_link_that_was_made_though_it_says_the_file_exists_is_the_nodes_own(tmp_path, monkeypatch):
    """An NFS client that lost the answer asks again, and hears of the link it made itself."""
    link = os.link

    def twice(new, dest):
        link(new, dest)
        link(new, dest)

    monkeypatch.setattr(cp.os, "link", twice)
    got = cp.keep_output(_output(tmp_path, "first"), str(tmp_path / "r"))
    assert "error" not in got and (tmp_path / "r").read_text() == "first\n" and _left(tmp_path) == ["first", "r"]


def test_a_file_whose_commands_background_processes_may_still_write_says_so(tmp_path):
    n = _node(tmp_path)
    try:
        got = _done(n, _asked(n, "(sleep 30; echo late) & echo now", "r", separate=True)["ticket"])
        assert (got["state"], got["rc"]) == ("exited", 0)
        for field, name in (("result", "r"), ("stderr_result", "r.err")):
            assert got[field] == {**_says(tmp_path / "job" / name), "open": True}
        assert (tmp_path / "job" / "r").read_text() == "now\n"
    finally:
        n.stop_now()


def test_a_filter_of_the_output_that_ends_just_after_its_command_is_waited_for(tmp_path, monkeypatch):
    monkeypatch.setattr(cp, "RESULT_SETTLE_S", 20.0, raising=False)
    n = _node(tmp_path)
    got = _done(n, _asked(n, "exec > >(sleep 0.5; tr a-z A-Z); echo words", "r")["ticket"])
    assert (tmp_path / "job" / "r").read_text() == "WORDS\n" and got["result"] == _says(tmp_path / "job" / "r")


def test_an_answer_has_what_a_filter_was_still_writing_when_its_command_ended(tmp_path, monkeypatch):
    """A session's output passes a `tee` that bash does not wait for where the command calls `exit` itself: the answer
    came with the exit code and none of the output."""
    monkeypatch.setattr(cp, "RESULT_SETTLE_S", 20.0)
    n = _node(tmp_path)
    got = _done(n, n.act("run", {"session": "s1", "command": "exec > >(sleep 0.5; tr a-z A-Z); echo words; exit 137"})
                ["ticket"])
    assert (got["state"], got["rc"], got["tail"]) == ("exited", 137, "WORDS\n")


@pytest.mark.skipif(not shutil.which("timeout"), reason="no `timeout` here")
@pytest.mark.parametrize("result", [None, "r"])
def test_an_answer_has_what_a_filter_in_a_group_of_its_own_was_still_writing(tmp_path, monkeypatch, result):
    """A billed command runs under `timeout`, which takes a process group of its own: nothing was left in the
    command's, and the output its `tee` still held was not in the answer, nor in the file kept of it."""
    monkeypatch.setattr(cp, "RESULT_SETTLE_S", 20.0)
    n = _node(tmp_path)
    command = "timeout 60 bash -c 'exec > >(sleep 0.5; tr a-z A-Z); echo words; exit 137'"
    got = _done(n, _asked(n, command, result)["ticket"])
    assert (got["state"], got["rc"], got["tail"]) == ("exited", 137, "WORDS\n")
    assert result is None or (tmp_path / "job" / "r").read_text() == "WORDS\n"


def test_what_a_command_left_running_holds_its_answer_once_and_not_for_long(tmp_path, monkeypatch):
    """What it left has RESULT_SETTLE_S from the command's end, not from each question about it."""
    monkeypatch.setattr(cp, "RESULT_SETTLE_S", 3.0)
    n = _node(tmp_path)
    try:
        ticket = n.act("run", {"session": "s1", "command": "sleep 60 & echo now"})["ticket"]
        began = time.monotonic()
        first = _done(n, ticket)
        assert (first["rc"], first["tail"]) == (0, "now\n") and 3.0 <= time.monotonic() - began < 30
        began = time.monotonic()
        assert _done(n, ticket)["tail"] == "now\n" and time.monotonic() - began < 2.5
    finally:
        n.stop_now()


@pytest.mark.parametrize(("command", "error"), [
    ("rm -rf out", "ENOENT"), ("rm -rf out; ln -s ../away out", "outside"), ("echo mine > out/r", "exists")])
def test_what_the_command_did_to_its_files_place_is_seen(tmp_path, command, error):
    """The place is looked at again when the file is written: never through a link the command left there, never over
    a file it wrote."""
    n = _node(tmp_path)
    (tmp_path / "away").mkdir()
    got = _done(n, _asked(n, command, "out/r")["ticket"])
    assert got["rc"] == 0 and got["result"] == {"path": f"{tmp_path}/job/out/r", "error": error}
    assert not list((tmp_path / "away").iterdir())
    if error == "exists":
        assert _left(tmp_path / "job" / "out") == ["r"] and (tmp_path / "job/out/r").read_text() == "mine\n"


def test_a_file_keeps_the_last_of_an_output_past_its_bound_and_says_so(tmp_path, monkeypatch):
    monkeypatch.setattr(cp, "RESULT_MAX_BYTES", 1000)
    n = _node(tmp_path)
    got = _done(n, _asked(n, "seq 1 2000", "r")["ticket"])
    kept = tmp_path / "job" / "r"
    assert got["result"] == {**_says(kept), "truncated": True} and got["result"]["size"] == 1000
    assert kept.read_text().endswith("\n1999\n2000\n")
    whole = _done(n, _asked(n, "printf 'x%.0s' $(seq 1000)", "r2")["ticket"])
    assert whole["result"]["size"] == 1000 and whole["result"]["truncated"] is False


def test_a_killed_commands_output_so_far_is_kept(tmp_path):
    n = _node(tmp_path)
    ticket = _asked(n, "echo row 1; sleep 30; echo row 2", "r")["ticket"]
    until = time.time() + 20
    while "row 1" not in n.act("poll", {"ticket": ticket})["tail"] and time.time() < until:
        time.sleep(0.05)
    n.act("reset", {"session": "s1"})
    got = _done(n, ticket)
    assert got["state"] == "killed" and got["result"] == _says(tmp_path / "job" / "r")
    assert (tmp_path / "job" / "r").read_text() == "row 1\n"


def test_a_node_whose_command_ended_is_not_idle_until_its_file_is_there(tmp_path, monkeypatch):
    n, clock = _idle_node(tmp_path)
    slow = threading.Event()
    real = cp.keep_output
    monkeypatch.setattr(cp, "keep_output", lambda *a: slow.wait(30) and real(*a))
    ticket = _asked(n, "echo out", "r")["ticket"]
    n.commands[ticket].proc.wait(20)
    assert _later(n, clock, 1200, step=60)                    # twice idle_s, the file not written yet
    slow.set()
    assert _done(n, ticket)["result"]["size"] == 4
    assert _later(n, clock, 540, step=60) and not _later(n, clock, 120, step=60)      # idle from then on


def test_a_command_whose_file_no_thread_can_write_runs_and_says_so(tmp_path, monkeypatch):
    n = _node(tmp_path)

    def none(self):
        raise RuntimeError("can't start new thread")

    monkeypatch.setattr(cp.threading.Thread, "start", none)
    got = _asked(n, "echo out", "r")
    monkeypatch.undo()
    got = _done(n, got["ticket"])
    assert got["rc"] == 0 and got["result"] == {"path": f"{tmp_path}/job/r", "error": "EAGAIN"}


def test_a_command_that_asks_for_no_file_has_none_and_todays_fields(tmp_path):
    n = _node(tmp_path)
    assert set(_run(n, "echo one")) == POLL_FIELDS
    assert _left(tmp_path / "job") == ["node1/s1/1.out", "node1/s1/1.sh", "node1/s1/cwd", "node1/s1/env"]


# ---- what `status` says of the sessions ------------------------------------------------------------------------------

def test_status_says_every_session_that_runs_and_only_the_last_of_the_others(tmp_path, monkeypatch):
    """The answer is one message of the exchange, however many sessions a node has had."""
    monkeypatch.setattr(cp, "SESSIONS_SAID", 2)
    n = _node(tmp_path)
    held = _asked(n, f"until [ -e {tmp_path}/go ]; do sleep 0.05; done", None, "held")["ticket"]
    for s in ("a", "b", "c", "a"):
        _run(n, "true", s)
    said = n.act("status", {})
    assert said["sessions"] == {"held": {"running": [held]}, "c": {"running": []}, "a": {"running": []}}
    assert said["sessions_left_out"] == 1
    (tmp_path / "go").touch()
    _done(n, held)
    said = n.act("status", {})
    assert (set(said["sessions"]), said["sessions_left_out"]) == ({"c", "a"}, 2)


def test_status_says_all_sessions_of_a_usual_number(tmp_path):
    n = _node(tmp_path)
    for i in range(6):
        _run(n, "true", f"s{i}")
    said = n.act("status", {})
    assert said["sessions"] == {f"s{i}": {"running": []} for i in range(6)} and "sessions_left_out" not in said
