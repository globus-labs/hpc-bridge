#!/usr/bin/env python3
"""Spike A7: the steward's exchange credential on the node: plumbing only, DUMMY credentials only.

The exchange is exchange_tap.py (auth OFF; its tap records a hash of each request's Authorization header and answers
403 to a hash listed in $OUT/tap/revoked: a dummy credential's expiry, simulated). Every credential here is a random
string made by this script; no Globus token is obtained or read.

  a7.py setup   # the tap exchange (published, hpcb-steward_ours), the collector, steward.json on both stacks
  a7.py run     # (a) 0644 refused; 0600 delivered and searched for everywhere; (b) rotation through a 403, and
                #  no rotation; PBS; controls: the same dummy as an env var and as an argument
Results: $OUT/a7.json (the dummies themselves are never written there: only whether each place held one).
"""
from __future__ import annotations

import hashlib
import json
import os
import secrets
import subprocess
import sys
import time
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import a2  # the shared helpers
import a6  # the PBS helpers

OUT = os.environ["OUT"]
HERE = os.path.dirname(os.path.abspath(__file__))
TAP = os.path.join(OUT, "tap")
OTHER = "hpcbridge-test-01"   # another user of the same facility
CRED = f"{a2.HOME}/.hpc-bridge/steward/credential"
PBS_SPOOL = 'find "${PBS_HOME:-/var/spool/pbs}" -type f -exec cat {} + 2>/dev/null' 


def dummy() -> str:
    return "hpcbdummy-" + secrets.token_hex(16)


def h(tok: str) -> str:
    return hashlib.sha256(f"Bearer {tok}".encode()).hexdigest()[:12]


def write_cred(login: str, tok: str, mode: str = "600") -> None:
    """Over the login channel (docker exec as the user stands in for SSH); the value goes by stdin, never argv."""
    a2.dx(login, f"umask 077; f={CRED}; cat > $f.new && chmod {mode} $f.new && mv -f $f.new $f", user=a2.USER,
          input_=tok)


def revoke(tok: str) -> float:
    with open(os.path.join(TAP, "revoked"), "a") as fh:
        fh.write(h(tok) + "\n")
    return float(a2.dx(a2.CTLD, "date +%s.%N"))


def tap_log(t_from: float = 0) -> list[dict[str, Any]]:
    with open(os.path.join(TAP, "requests.jsonl")) as fh:
        return [r for r in map(json.loads, fh) if r["t"] >= t_from]


def holds(tok: str, container: str, cmd: str, user: str | None = None) -> bool | str:
    """Does this place hold the dummy? (grep -F on the place's output; the value is passed by stdin)"""
    try:   # the pattern goes by stdin into a private temp file, so the place's command can read freely
        out = a2.dx(container, 'umask 077; P=$(mktemp); read -r T; printf "%s\\n" "$T" > "$P"; '
                    f'{{ {cmd} ; }} 2>&1 | grep -a -c -F -f "$P"; rm -f "$P"', user=user, input_=tok + "\n")
        return int(out.strip().splitlines()[-1] or 0) > 0
    except Exception as exc:  # noqa: BLE001
        return f"error: {exc!r}"[:120]


def host_holds(tok: str, path: str) -> bool:
    try:
        with open(path, errors="replace") as fh:
            return tok in fh.read()
    except FileNotFoundError:
        return False


def docker_logs_hold(tok: str, c: str) -> bool:
    r = subprocess.run(["docker", "logs", c], capture_output=True, text=True)
    return tok in r.stdout + r.stderr


def node_of(job: str) -> str:
    n = a2.dx(a2.CTLD, f"squeue -h -j {job} -o %N").strip()
    return f"hpcb-steward-{n}-1"


def setup() -> None:
    os.makedirs(TAP, exist_ok=True)
    env = {**os.environ, "EX_NET": "hpcb-steward_ours", "EX_TAP": "1"}
    for args in (("exchange", "publish"), ("collector",), ("conf", "slurm", "fake-slurm", a6.URL, "10", "30"),
                 ("conf", "pbs", "fake-pbs", a6.URL, "10", "30")):
        print(subprocess.run([os.path.join(HERE, "stack.sh"), *args], capture_output=True, text=True, env=env,
                             check=True).stdout.strip())


def run() -> dict[str, Any]:
    res: dict[str, Any] = {}
    t = int(time.time())
    # (a0) a credential file others can read is refused, and the steward runs without one
    t0 = dummy()
    write_cred(a2.LOGIN, t0, "644")
    led = f"a7-loose-{t}"
    job = a2.submit(led, a2.job_sh(led, "sleep 8", "00:05:00"))
    a2.wait_event(job, "exit", 90)
    res["a0_loose_file"] = {
        "steward_log_refusal": holds("refused", a2.LOGIN, f"cat ~/.hpc-bridge/jobs/{led}/steward.log", a2.USER),
        "tap_saw_it": any(r["auth"] == h(t0) for r in tap_log()),
        "exit_event": bool(a2.wait_event(job, "exit", 1))}
    # (a) 0600, delivered over the login channel; the steward runs with it; where does it appear?
    t1 = dummy()
    write_cred(a2.LOGIN, t1)
    led = f"a7-slurm-{t}"
    job = a2.submit(led, a2.job_sh(led, "sleep 900", "00:20:00"))
    st = a2.wait_event(job, "started", 60)
    assert st, "no started event"
    agent = st["agent"]
    time.sleep(12)
    node = node_of(job)
    pid = a2.dx(node, "pgrep -f '[s]teward.py --ledger-id a7-slurm' | head -1").strip()
    jdir = f"~/.hpc-bridge/jobs/{led}"
    res["a_file"] = {
        "mode_owner": a2.dx(a2.LOGIN, f"stat -c '%a %U' {CRED}; stat -c '%a' ~/.hpc-bridge/steward",
                            user=a2.USER).split(),
        "other_user_can_read": not a2.dx(a2.LOGIN, f"cat {CRED} >/dev/null 2>&1 && echo READ || echo denied",
                                         user=OTHER).strip().endswith("denied"),
        "tap_requests_with_it": sum(1 for r in tap_log() if r["auth"] == h(t1))}
    res["a_slurm_places"] = {
        "job.sh": holds(t1, a2.LOGIN, f"cat {jdir}/job.sh", a2.USER),
        "scontrol show job -dd (user)": holds(t1, a2.LOGIN, f"scontrol show job -dd {job}", a2.USER),
        "scontrol show job -dd (other user)": holds(t1, a2.LOGIN, f"scontrol show job -dd {job}", OTHER),
        "scontrol write batch_script": holds(t1, a2.LOGIN, f"scontrol write batch_script {job} -", a2.USER),
        "sacct --env-vars": holds(t1, a2.LOGIN, f"sacct -j {job} --env-vars", a2.USER),
        "slurmctld state dir (root)": holds(t1, a2.CTLD, "find /var/spool/slurmctld -type f -exec cat {} +"),
        "slurmd spool on the node (root)": holds(t1, node, "find /var/spool/slurmd -type f -exec cat {} +"),
        "steward /proc cmdline": holds(t1, node, f"tr '\\0' ' ' < /proc/{pid}/cmdline"),
        # environ: read as its owner (root in the container lacks ptrace rights over another uid's environ)
        "steward /proc environ": holds(t1, node, f"tr '\\0' '\\n' < /proc/{pid}/environ", a2.USER),
        "ps -eo args (other user)": holds(t1, node, "ps -eo args", OTHER),
        "steward.log": holds(t1, a2.LOGIN, f"cat {jdir}/steward.log", a2.USER),
        "slurm-*.out": holds(t1, a2.LOGIN, f"cat {jdir}/slurm-*.out", a2.USER),
        "collector events.jsonl": host_holds(t1, os.path.join(OUT, "events.jsonl")),
        "exchange container log": docker_logs_hold(t1, "hpcb-steward-ex"),
        "collector container log": docker_logs_hold(t1, "hpcb-steward-col"),
        "tap log (hashes only)": host_holds(t1, os.path.join(TAP, "requests.jsonl")),
        "the steward line (job.sh and worker_init)": t1 in a2.STEWARD_LINE}
    # (b) rotation: a new token in the file, then the old one expires; the steward carries on through the 403
    t2 = dummy()
    write_cred(a2.LOGIN, t2)
    time.sleep(5)
    tr = revoke(t1)
    time.sleep(35)
    after = tap_log(tr)
    evs = [e for e in a2.events() if e.get("agent") == agent and e["t_recv"] >= tr]
    res["b_rotation"] = {
        "refused_old_after_revoke": sum(1 for r in after if r["auth"] == h(t1) and r["refused"]),
        "requests_new_after_revoke": sum(1 for r in after if r["auth"] == h(t2) and not r["refused"]),
        "first_new_after_revoke_s": round(min((r["t"] for r in after if r["auth"] == h(t2)), default=tr) - tr, 2),
        "events_after_revoke": len(evs), "mbox": a2.ctl("mbox", agent)[agent]["status"]}
    # (b') no rotation: the token expires and nothing replaces it
    tr2 = revoke(t2)
    time.sleep(100)
    evs2 = [e for e in a2.events() if e.get("agent") == agent and e["t_recv"] >= tr2]
    res["b_no_rotation"] = {
        "events_after_revoke": [e["kind"] for e in evs2],
        "refused_after_revoke": sum(1 for r in tap_log(tr2) if r["refused"]),
        "steward_alive": a2.dx(node, "pgrep -f '[s]teward.py --ledger-id a7-slurm' | wc -l").strip(),
        "steward_log_tail": a2.dx(a2.LOGIN, f"grep -E 'WARNING|ERROR' {jdir}/steward.log | tail -4",
                                  user=a2.USER)[-800:],
        "mbox": a2.ctl("mbox", agent)[agent], "job_state": a2.dx(a2.CTLD, f"squeue -h -j {job} -o %T").strip()}
    a2.dx(a2.LOGIN, f"scancel {job}", user=a2.USER)
    # (a) on PBS
    t3 = dummy()
    write_cred(a6.PLOGIN, t3)
    led = f"a7-pbs-{t}"
    pjob = a6.qsub(led, a6.pbs_job_sh(led, "sleep 600", "00:20:00"))
    pst = a2.wait_event(pjob, "started", 90)
    time.sleep(5)
    res["a_pbs_places"] = {
        "started": bool(pst), "tap_requests_with_it": sum(1 for r in tap_log() if r["auth"] == h(t3)),
        "job.sh": holds(t3, a6.PLOGIN, f"cat ~/.hpc-bridge/jobs/{led}/job.sh", a2.USER),
        "qstat -f (user)": holds(t3, a6.PLOGIN, f"qstat -f {pjob}", a2.USER),
        "qstat -f (other user)": holds(t3, a6.PLOGIN, f"qstat -f {pjob}", OTHER),
        "pbs server spool (root)": holds(t3, a6.PSERVER, PBS_SPOOL),
        "mom spool (root)": any(holds(t3, m, PBS_SPOOL) is True for m in a6.PMOMS),
        "other user's ps on the moms": any(holds(t3, m, "ps -eo args", OTHER) is True for m in a6.PMOMS)}
    a2.dx(a6.PLOGIN, f"qdel {pjob} || true", user=a2.USER)
    # controls: the same kind of dummy carried the ways the file avoids
    t4, t5, t6 = dummy(), dummy(), dummy()
    cj = a2.dx(a2.LOGIN, "read -r T; HPCB_EXCHANGE_CREDENTIAL=$T sbatch --parsable --wrap 'sleep 60' -o /dev/null",
               user=a2.USER, input_=t4 + "\n").strip()
    time.sleep(4)
    cnode = node_of(cj)
    res["control_env_var_slurm"] = {
        "scontrol show job -dd (other user)": holds(t4, a2.LOGIN, f"scontrol show job -dd {cj}", OTHER),
        "slurmctld state dir (root)": holds(t4, a2.CTLD, "find /var/spool/slurmctld -type f -exec cat {} +"),
        "job processes' environ (its owner)": holds(t4, cnode, "for p in $(pgrep -u hpcbridge-test-00 sleep); do "
                                                               "tr '\\0' '\\n' < /proc/$p/environ; done", a2.USER),
        "sacct --env-vars": holds(t4, a2.LOGIN, f"sacct -j {cj} --env-vars", a2.USER)}
    a2.dx(a2.LOGIN, f"scancel {cj}", user=a2.USER)
    pc = a2.dx(a6.PLOGIN, "read -r T; qsub -v HPCB_EXCHANGE_CREDENTIAL=$T -o /dev/null -j oe -- /bin/sleep 60",
               user=a2.USER, input_=t5 + "\n").strip()
    time.sleep(3)
    res["control_env_var_pbs"] = {
        "qstat -f (other user)": holds(t5, a6.PLOGIN, f"qstat -f {pc}", OTHER),
        "query_other_jobs": a2.dx(a6.PSERVER, "/opt/pbs/bin/qmgr -c 'list server query_other_jobs' 2>/dev/null || "
                                              "qmgr -c 'list server query_other_jobs'").strip()[-200:]}
    a2.dx(a6.PLOGIN, f"qdel {pc} || true", user=a2.USER)
    a2.dx("hpcb-steward-c1-1",
          "read -r T; nohup bash -c \"exec -a 'steward --credential $T' sleep 20\" >/dev/null 2>&1 &",
          user=a2.USER, input_=t6 + "\n")
    time.sleep(1)
    res["control_argv"] = {"other user's ps on the node": holds(t6, "hpcb-steward-c1-1", "ps -eo args", OTHER)}
    return res


def main() -> None:
    if sys.argv[1] == "setup":
        setup()
        return
    res = run()
    with open(os.path.join(OUT, "a7.json"), "w") as fh:
        json.dump(res, fh, indent=1, default=str)
    print(json.dumps(res, indent=1, default=str))


if __name__ == "__main__":
    main()
