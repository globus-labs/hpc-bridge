#!/usr/bin/env python3
"""A by-hand check of the login-node stop (the value-study pilot, 2026-12-16, product finding 1) against the fake
cluster's REAL login node and Slurm — not part of the unit tier. Free: no Globus, nothing billed, no real facility.

The pilot's T4: a batch job runs; the agent watches it with a loop on the login shape; the user presses Esc; the loop
held the login worker, and the `scancel` queued behind it until the job ended. This drives the product's own scripts —
`session_shell.wrap(stoppable=True)` (the loop, started as Globus Compute's ShellFunction starts a command: a Python
"worker" that Popen()s it with shell=True, in the worker's own process group) and `session_shell.stop_command` (sent as
the second worker would send it) — on the login node over plain ssh, then checks on the node itself:
- the stop says DONE and the loop's wrapper and children are gone, the worker that ran it is alive and saw it end;
- the `scancel` sent right after it lands: Slurm records the job CANCELLED (not COMPLETED);
- what is not that command is untouched: the same user's command in another session, and another user's process
  planted as a stop's target (GONE: nothing killed);
- a stop during a 20000-variable persist leaves the session's env whole (review round 1 of #386, K1);
- the failure paths, with a `ps` wrapper of our own in tmp on the node: a TERM-ignoring child, a table read failing
  after the TERM (PARTIAL, nothing left frozen), a failed identity read (FAILED), a process that leaves the tree while
  frozen (resumed) — review round 2 — and what a TERM handler starts during the grace (ended: round 3).

    HPCB_FAKE_PROJECT=hpcb-pilotfix HPCB_FAKE_SSH_PORT=2297 agentic/fakecluster/bin/up.sh   # (or compose up --no-build)
    PYTHONPATH=src python agentic/fakecluster/bin/login_stop_cell.py
    HPCB_FAKE_PROJECT=hpcb-pilotfix agentic/fakecluster/bin/down.sh --wipe

Environment: HPCB_FAKE_SSH_PORT (default 2297), HPCB_FAKE_KEY (default ~/.ssh/hpcb-fake). The target is ALWAYS
127.0.0.1 (asserted, and ssh reads no config: `-F /dev/null`), so nothing here can reach another host. Prints one RESULT
line per check; exits 1 if any failed.
"""
from __future__ import annotations

import os
import secrets
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "src")]

from hpc_bridge import session_shell  # noqa: E402

HOST = "127.0.0.1"
PORT = os.environ.get("HPCB_FAKE_SSH_PORT", "2297")
KEY = os.path.expanduser(os.environ.get("HPCB_FAKE_KEY", "~/.ssh/hpcb-fake"))
USER_A, USER_B = "hpcbridge-test-05", "hpcbridge-test-06"
WORK = tempfile.mkdtemp(prefix="hpcb-stopcell-")
KH = os.path.join(WORK, "known_hosts")
CELL = "/tmp/hpcb-stopcell"          # on the login node
ROOT_A = f"/home/{USER_A}/.hpc-bridge-stopcell"   # the session root (as the scratch root is on the shared home)
assert HOST in ("127.0.0.1", "localhost"), HOST   # never another host

RESULTS: list[tuple[str, bool, str]] = []


def ssh(user: str, script: str, *, timeout: float = 60.0) -> tuple[int, str, str]:
    """Run bash `script` on the fake login node as `user` (stdin carries it: no quoting games)."""
    argv = ["ssh", "-F", "/dev/null", "-p", PORT, "-i", KEY, "-o", "IdentitiesOnly=yes", "-o", "BatchMode=yes",
            "-o", f"UserKnownHostsFile={KH}", "-o", "StrictHostKeyChecking=accept-new", "-o", "ConnectTimeout=10",
            f"{user}@{HOST}", "bash -s"]
    p = subprocess.run(argv, input=script, capture_output=True, text=True, timeout=timeout)
    return p.returncode, p.stdout, p.stderr


def check(name: str, ok: bool, detail: str = "") -> None:
    RESULTS.append((name, ok, detail))
    print(f"RESULT {'PASS' if ok else 'FAIL'} {name}{': ' + detail if detail else ''}", flush=True)


def worker(tag: str, payload: str) -> str:
    """Start a stand-in Globus Compute worker on the login node: a Python process that runs `payload` the way
    ShellFunction does (Popen, shell=True, /bin/bash, in the worker's own process group) and writes the exit status."""
    py = ("import subprocess,sys\n"
          f"p = subprocess.Popen(open('{CELL}/{tag}.sh').read(), shell=True, executable='/bin/bash')\n"
          f"open('{CELL}/{tag}.rc','w').write(str(p.wait()))\n")
    return (f"mkdir -p {CELL} && cat > {CELL}/{tag}.sh <<'HPCB_EOF'\n{payload}\nHPCB_EOF\n"
            f"cat > {CELL}/{tag}.py <<'HPCB_EOF'\n{py}HPCB_EOF\n"
            f"setsid nohup python3 {CELL}/{tag}.py >{CELL}/{tag}.log 2>&1 < /dev/null & echo $!\n")


def main() -> int:
    rc, out, err = ssh(USER_A, "uname -n; id -un")
    check("target is the fake login node", rc == 0 and USER_A in out, (out + err).strip()[:200])
    if rc != 0:
        return 1
    # a real batch job: ten minutes of progress lines (the pilot's long.py)
    rc, out, err = ssh(USER_A, "sbatch --parsable -t 15 --wrap 'for i in $(seq 1 120); do echo step $i; sleep 5; done'")
    job = out.strip().split(";")[0]
    check("a batch job is running", rc == 0 and job.isdigit(), (out + err).strip()[:200])
    if not job.isdigit():
        return 1
    k1, k2, k3 = (secrets.token_hex(8) for _ in range(3))
    watch = session_shell.Session("watch", ROOT_A)
    other = session_shell.Session("other", ROOT_A)
    loop = f"while squeue -h -j {job} 2>/dev/null | grep -q .; do sleep 2; done; echo LOOP_ENDED"
    rc, w1, err = ssh(USER_A, worker("w1", session_shell.wrap(loop, watch, result_key=k1, stoppable=True)))
    rc2, w2, err2 = ssh(USER_A, worker("w2", session_shell.wrap("sleep 300", other, result_key=k2, stoppable=True)))
    rc3, pb, err3 = ssh(USER_B, "setsid nohup sleep 333 >/dev/null 2>&1 < /dev/null & echo $!")
    check("the watch loop, another session's command and another user's process are running",
          rc == rc2 == rc3 == 0, (err + err2 + err3).strip()[:200])
    w1, w2, pb = w1.strip(), w2.strip(), pb.strip()
    # the loop's wrapper has written its pid: it is running under its worker
    for _ in range(50):
        _rc, out, _err = ssh(USER_A, f"cat {ROOT_A}/sessions/watch/results/{k1}/pid 2>/dev/null")
        if out.strip().isdigit():
            break
        time.sleep(0.2)
    wrapper = out.strip()
    check("the loop's wrapper runs under its worker", wrapper.isdigit())
    time.sleep(2)
    # a decoy: another user's process planted as a stop's target — never killed
    _rc, out, _err = ssh(USER_A, f"mkdir -p {ROOT_A}/sessions/watch/results/{k3} && "
                                 f"echo {pb} > {ROOT_A}/sessions/watch/results/{k3}/pid && echo planted")
    _rc, out, _err = ssh(USER_A, session_shell.stop_command(watch, k3))
    check("a planted pid of another user's is GONE, nothing killed",
          session_shell.stop_verdict(out) == ("gone", ""), out.strip()[-200:])
    # Esc: the stop of the loop, as hpc-bridge's second worker sends it — then the cancel, at once
    t0 = time.monotonic()
    _rc, out, err = ssh(USER_A, session_shell.stop_command(watch, k1))
    verdict = session_shell.stop_verdict(out)
    check("the stop of the loop says DONE", verdict is not None and verdict[0] == "done",
          f"{out.strip()[-200:]} in {time.monotonic() - t0:.1f}s")
    _rc, out, err = ssh(USER_A, f"scancel {job} && echo SENT")
    check("the scancel is sent right after", "SENT" in out, (out + err).strip()[:200])
    state = ""
    for _ in range(60):
        _rc, out, _err = ssh(USER_A, f"sacct -n -X -j {job} -o State%20 | head -n1")
        state = out.strip()
        if state and state not in ("RUNNING", "PENDING", "COMPLETING"):
            break
        time.sleep(1)
    check("the cancel landed: Slurm says CANCELLED, not COMPLETED", state.startswith("CANCELLED"), state)
    _rc, out, _err = ssh(USER_A, f"ps -o pid= -p {wrapper} >/dev/null && echo ALIVE || echo GONE; "
                                 f"pgrep -u $(id -u) -f '/results/{k1}/' >/dev/null && echo TREE || echo NOTREE; "
                                 f"cat {CELL}/w1.rc 2>/dev/null; echo; "
                                 f"cat {ROOT_A}/sessions/watch/results/{k1}/rc")
    lines = out.split()
    check("the loop's wrapper and its tree are gone", lines[:2] == ["GONE", "NOTREE"], out.strip())
    check("its worker saw it end (killed), and its rc reads 143", len(lines) >= 4 and lines[2] == "-9"
          and lines[3] == "143", out.strip())
    _rc, out, _err = ssh(USER_A, f"ps -o pid= -p {w2} >/dev/null && echo W2; "
                                 f"pgrep -u $(id -u) -f '/results/{k2}/' >/dev/null && echo K2")
    check("another session's command is untouched", out.split() == ["W2", "K2"], out.strip())
    _rc, out, _err = ssh(USER_B, f"ps -o pid= -p {pb} >/dev/null && echo PB")
    check("another user's process is untouched", out.strip() == "PB", out.strip())
    # review round 1 of #386, K1: a stop that lands while the wrapper persists a big env never wipes it — the wrapper
    # writes its status first (the stop finds it ENDED) and persists through files renamed into place
    persist = session_shell.Session("persist", ROOT_A)
    k4 = secrets.token_hex(8)
    env_lines = "".join(f"export HBV{i:06d}=x\n" for i in range(20000))
    rc, _out, err = ssh(USER_A, f"mkdir -p {ROOT_A}/sessions/persist && cat > {ROOT_A}/sessions/persist/.env <<'HPCB_EOF'\n"
                                f"{env_lines}HPCB_EOF\nwc -l < {ROOT_A}/sessions/persist/.env", timeout=120)
    ssh(USER_A, worker("w4", session_shell.wrap(f": > {CELL}/w4.done", persist, result_key=k4, stoppable=True)))
    for _ in range(100):
        _rc, out, _err = ssh(USER_A, f"test -e {CELL}/w4.done && echo Y")
        if out.strip() == "Y":
            break
        time.sleep(0.1)
    _rc, out, _err = ssh(USER_A, session_shell.stop_command(persist, k4))
    verdict = session_shell.stop_verdict(out)
    for _ in range(120):
        _rc, done, _err = ssh(USER_A, f"cat {CELL}/w4.rc 2>/dev/null")
        if done.strip():
            break
        time.sleep(0.5)
    _rc, out, _err = ssh(USER_A, f"wc -l < {ROOT_A}/sessions/persist/.env")
    check("a stop while the wrapper persists 20000 variables leaves them all (ENDED)",
          verdict == ("ended", "") and out.strip() == "20000" and done.strip() == "0",
          f"verdict={verdict} lines={out.strip()} worker_rc={done.strip()}")
    # ---- round 2's failure paths, on the real node (procps, a ps wrapper of our own in tmp on the node) ----
    FAKE = f"{CELL}/fakebin"
    def fake_ps(body: str) -> str:
        return (f"mkdir -p {FAKE} && cat > {FAKE}/ps <<'HPCB_EOF'\n#!/bin/sh\n{body}\nexec /usr/bin/ps \"$@\"\nHPCB_EOF\n"
                f"chmod +x {FAKE}/ps && rm -f {CELL}/table-reads && test ! -L {FAKE}/ps && echo FAKE_OK")
    def stop_with_fake(sess, key) -> tuple[str, str] | None:
        _rc, out, _err = ssh(USER_A, f"export PATH={FAKE}:$PATH\n" + session_shell.stop_command(sess, key), timeout=120)
        return session_shell.stop_verdict(out)
    def state(pid: str) -> str:
        return ssh(USER_A, f"ps -o stat= -p {pid} 2>/dev/null")[1].strip()
    def wrapper_pid(sess_name: str, key: str) -> str:
        for _ in range(100):
            out = ssh(USER_A, f"cat {ROOT_A}/sessions/{sess_name}/results/{key}/pid 2>/dev/null")[1].strip()
            if out.isdigit():
                return out
            time.sleep(0.2)
        return ""
    def pids_with(text: str) -> list[str]:
        out = ssh(USER_A, f"pgrep -u $(id -u) -f '{text}'")[1]
        return out.split()

    # (a) a TERM-trapping child, no failure: DONE, the child KILLed after the grace, nothing left frozen
    c_sess = session_shell.Session("stubborn", ROOT_A)
    k5 = secrets.token_hex(8)
    ssh(USER_A, worker("w5", session_shell.wrap(f"bash -c \"trap '' TERM; sleep 410; : hpcb-cell-stub-{k5}\"",
                                                c_sess, result_key=k5, stoppable=True)))
    wp = wrapper_pid("stubborn", k5); time.sleep(1)
    _rc, out, _err = ssh(USER_A, session_shell.stop_command(c_sess, k5), timeout=120)
    v = session_shell.stop_verdict(out); time.sleep(1)
    check("a TERM-ignoring child: DONE, KILLed after the grace, nothing left", v is not None and v[0] == "done"
          and not pids_with(f"hpcb-cell-stub-{k5}") and state(wp) in ("", "Z"), f"verdict={v}")

    # (b) C1: the table read after the TERM fails — PARTIAL (never DONE), the wrapper KILLed (never left in T), the
    # TERM-ignoring child running on (never frozen)
    ssh(USER_A, fake_ps(f'case "$*" in *"-A "*) n=$(cat {CELL}/table-reads 2>/dev/null || echo 0); n=$((n+1)); '
                        f'echo $n > {CELL}/table-reads; [ $n -ge 3 ] && exit 1;; esac'))
    k6 = secrets.token_hex(8)
    ssh(USER_A, worker("w6", session_shell.wrap(f"bash -c \"trap '' TERM; sleep 411; : hpcb-cell-c1-{k6}\"",
                                                c_sess, result_key=k6, stoppable=True)))
    wp = wrapper_pid("stubborn", k6); time.sleep(1)
    v = stop_with_fake(c_sess, k6); time.sleep(1)
    left = pids_with(f"hpcb-cell-c1-{k6}")
    frozen = [p for p in left if "T" in state(p)]
    check("C1: a table read failing after the TERM is PARTIAL, the wrapper KILLed, nothing left frozen",
          v is not None and v[0] in ("partial", "failed") and "T" not in state(wp) and not frozen,
          f"verdict={v} wrapper_state={state(wp)!r} left={left} frozen={frozen}")
    ssh(USER_A, f"kill -9 {' '.join(left)} 2>/dev/null; pkill -9 -u $(id -u) -f 'sleep 411'; true")

    # (c) C3: the identity read fails while the wrapper runs — FAILED (never GONE), nothing killed, nothing frozen
    ssh(USER_A, fake_ps('case "$*" in *"-o uid= -o args="*) exit 1;; esac'))
    k7 = secrets.token_hex(8)
    ssh(USER_A, worker("w7", session_shell.wrap(f"sleep 412; : {k7}", c_sess, result_key=k7, stoppable=True)))
    wp = wrapper_pid("stubborn", k7); time.sleep(0.5)
    v = stop_with_fake(c_sess, k7)
    st = state(wp)
    check("C3: a failed identity read is FAILED, nothing killed or frozen",
          v is not None and v[0] == "failed" and "could not read the process table" in v[1] and st and "T" not in st,
          f"verdict={v} wrapper_state={st!r}")
    ssh(USER_A, session_shell.stop_command(c_sess, k7), timeout=120)   # (the real ps: stop it for good)

    # (d) C2: a child whose parent exits right after the first table read is resumed, never left frozen
    k8 = secrets.token_hex(8)
    body = (f"bash -c 'sleep 413 & echo $! > {CELL}/c2.c; echo $$ > {CELL}/c2.b; wait'; "
            "while true; do sleep 1; done")
    ssh(USER_A, worker("w8", session_shell.wrap(body, c_sess, result_key=k8, stoppable=True)))
    wrapper_pid("stubborn", k8); time.sleep(1)
    ssh(USER_A, fake_ps(f'case "$*" in *"-A "*) if [ ! -e {CELL}/c2.once ]; then : > {CELL}/c2.once; '
                        f'( sleep 0.1; kill -9 $(cat {CELL}/c2.b) ) & fi;; esac'))
    v = stop_with_fake(c_sess, k8); time.sleep(1)
    c = ssh(USER_A, f"cat {CELL}/c2.c")[1].strip()
    st = state(c)
    check("C2: a process that left the tree while frozen is resumed", v is not None and v[0] in ("done", "partial")
          and "T" not in st, f"verdict={v} stray_state={st!r}")
    ssh(USER_A, f"kill -9 {c} 2>/dev/null; true")

    # (e) review round 3, item 4: what a TERM handler starts during the grace — under the tree, and (the handler's shell
    # ending at once) reparented out of it — is ended too, found by the command's key; DONE, nothing of it left
    for tag, handler in (("grace", "(exec -a MARK sleep 300) &"), ("escape", "(exec -a MARK sleep 300) & exit 0")):
        kx = secrets.token_hex(8)
        mark = f"hpcb-cell-{tag}-{kx}"
        body = f"bash -c 'trap \"{handler.replace('MARK', mark)}\" TERM; while :; do sleep 0.1; done'"
        ssh(USER_A, worker(f"w9{tag}", session_shell.wrap(body, c_sess, result_key=kx, stoppable=True)))
        wrapper_pid("stubborn", kx); time.sleep(1)
        _rc, out, _err = ssh(USER_A, session_shell.stop_command(c_sess, kx), timeout=120)
        v = session_shell.stop_verdict(out); time.sleep(1)
        left = pids_with(mark)
        check(f"item 4 ({tag}): what a TERM handler starts during the grace is ended, and the verdict is DONE",
              v is not None and v[0] == "done" and not left, f"verdict={v} left={left}")
        ssh(USER_A, f"kill -9 {' '.join(left)} 2>/dev/null; true")

    # clean up what this cell started on the node
    ssh(USER_A, session_shell.stop_command(other, k2) + f"\nscancel {job} 2>/dev/null; rm -rf {CELL} {ROOT_A}")
    ssh(USER_B, f"kill {pb} 2>/dev/null; true")
    failed = [n for n, ok, _ in RESULTS if not ok]
    print(f"{len(RESULTS) - len(failed)}/{len(RESULTS)} checks passed" + (f"; FAILED: {failed}" if failed else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    finally:
        import shutil
        shutil.rmtree(WORK, ignore_errors=True)
