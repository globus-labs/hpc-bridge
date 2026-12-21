#!/usr/bin/env python3
"""The node samplers' lifetime on the fake cluster (#395; vault `Planned/Node telemetry.md` §7): the invariant "the job
ends — normally, cancelled, or at its walltime — and no sampler is left on any node", on a REAL Slurm (profile
`stewards`) and a REAL OpenPBS (profile `stewards_pbs`), and — on Slurm — the user's own step starting at once beside
the samplers (`srun --overlap`). Free: no Globus, no facility, no hpc-bridge server.

What it drives, as the product does but without a server: the node program's install exactly as hpc-bridge writes it
(`node_install.install_cmd`, run as a pool user on the login node: the shipped counterpart.py, its venv, counterpart.json
with `telemetry_s`); Academy's own exchange server (no auth), run on the login node from that venv; the record's mailbox;
and a 2-node whole-node job whose script is `jobs.job_script`'s, its steward placed (`steward=<the mailbox>`), submitted
with sbatch / qsub as that user. Each case reads every node's processes (`ps`, never `pgrep -f`, which matches itself)
until each node has its sampler, checks the job's other node samples into the mailbox naming the job's steward, ends the
job its way, and then reads every node again: no `--role sampler` process may be left.

Not part of the unit tier (it needs Docker and a stack up). From the repo root:

    HPCB_FAKE_PROJECT=hpcb-b7 HPCB_FAKE_SSH_PORT=2272 agentic/fakecluster/bin/up.sh --profile stewards
    PYTHONPATH=src python3 agentic/fakecluster/bin/node_samplers_cell.py --project hpcb-b7 --scheduler slurm [--control]
    HPCB_FAKE_PROJECT=hpcb-b7 agentic/fakecluster/bin/down.sh --profile stewards --wipe
    HPCB_FAKE_PROJECT=hpcb-b7 HPCB_FAKE_SSH_PORT=2272 agentic/fakecluster/bin/up.sh --profile stewards_pbs
    PYTHONPATH=src python3 agentic/fakecluster/bin/node_samplers_cell.py --project hpcb-b7 --scheduler pbs

`--control` (Slurm): one more job whose sampler line has `--overlap` taken out — its user step must NOT start at once,
which shows the at-once check can fail. Exit status 0 only when every check held; a JSON summary is the last line.
"""
from __future__ import annotations

import argparse
import base64
import json
import re
import subprocess
import sys
import time
import uuid
from types import SimpleNamespace

from hpc_bridge import jobs, node_install

USER = "hpcbridge-test-07"
HOME = f"/home/{USER}"
CELL = f"{HOME}/hpcb-cell"
NH = f"{HOME}/{node_install.COUNTERPART_DIR}"
EXCHANGE = "http://login:8700"
SAMPLER = "--role sampler"

# run on the login node with the node venv's Python (academy-py): a record's mailbox, and the events waiting in one
HELPER = r'''
import asyncio, contextlib, json, sys, time, uuid
from academy.agent import Agent
from academy.exchange.cloud.client import HttpExchangeFactory
from academy.identifier import AgentId
from academy.message import ActionRequest

URL = sys.argv[2]

class StewardMailbox(Agent):
    pass

async def new():
    uc = await HttpExchangeFactory(URL).create_user_client(start_listener=False)
    reg = await uc.register_agent(StewardMailbox, name=f"hpcb-job-{uuid.uuid4().hex[:8]}")
    print(reg.agent_id.uid)
    await uc.close()

async def read(box, secs):
    f = HttpExchangeFactory(URL)
    uc = await f.create_user_client(start_listener=False)
    t = await f._create_transport(mailbox_id=AgentId(uid=uuid.UUID(box), name=None, role="agent"))
    end = time.monotonic() + secs
    try:
        async with contextlib.aclosing(t.listen(timeout=1.0)) as stream:
            async for m in stream:
                body = getattr(m, "body", None)
                if isinstance(body, dict) and body.get("kind") == "action-request":
                    body = ActionRequest.model_validate(body)
                if isinstance(body, ActionRequest) and body.action == "event":
                    for a in body.get_args():
                        if isinstance(a, dict):
                            print(json.dumps(a), flush=True)
                if time.monotonic() > end:
                    break
    except (TimeoutError, asyncio.TimeoutError):
        pass
    finally:
        await t.close()
        await uc.close()

if sys.argv[1] == "new":
    asyncio.run(new())
else:
    asyncio.run(read(sys.argv[3], float(sys.argv[4])))
'''


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


class Cell:
    def __init__(self, project: str, sched: str) -> None:
        self.sched = sched
        self.login = f"{project}-login-1"
        self.nodes = {"c1": f"{project}-c1-1", "c2": f"{project}-c2-1"}
        self.results: list[dict] = []
        self.box = ""

    # ---- the channel: docker exec, as root or the pool user -------------------------------------------------------
    def sh(self, cmd: str, *, user: bool = True, container: str | None = None, timeout: float = 900,
           check: bool = True) -> str:
        argv = ["docker", "exec"]
        if user:
            argv += ["-u", USER, "-e", f"HOME={HOME}", "-w", HOME]
        argv += [container or self.login, "bash", "-lc", cmd]
        p = subprocess.run(argv, capture_output=True, text=True, timeout=timeout)
        if check and p.returncode != 0:
            raise RuntimeError(f"{cmd[:200]!r} exited {p.returncode}: {(p.stdout + p.stderr)[-2000:]}")
        return p.stdout

    def put(self, path: str, text: str, mode: str = "644") -> None:
        b64 = base64.b64encode(text.encode()).decode()
        self.sh(f"mkdir -p \"$(dirname {path})\" && printf %s {b64} | base64 --decode > {path} && chmod {mode} {path}")

    def procs(self, node: str) -> list[str]:
        """Every process on `node` (ps, run directly: no shell whose own command line could match)."""
        p = subprocess.run(["docker", "exec", self.nodes[node], "ps", "-eo", "pid,user,args"], capture_output=True,
                           text=True, timeout=60)
        return p.stdout.splitlines()[1:]

    def samplers(self, node: str) -> list[str]:
        """The sampler processes on `node` (the node program's Python, never the launcher whose arguments name it)."""
        return [ln for ln in self.procs(node) if SAMPLER in ln and len(ln.split()) > 2
                and ln.split()[2].endswith("/python")]

    def launchers(self, node: str) -> list[str]:
        """What launched them, still on `node` (srun, mpiexec, pbsdsh: a process whose arguments name a sampler)."""
        return [ln for ln in self.procs(node) if SAMPLER in ln and ln not in self.samplers(node)]

    def stewards(self, node: str) -> list[str]:
        return [ln for ln in self.procs(node) if "--role steward" in ln and "counterpart.py" in ln]

    # ---- the world: the node program, the exchange, the mailbox --------------------------------------------------
    def setup(self) -> None:
        log(f"{self.sched}: installing the node program as {USER} (node_install.install_cmd, telemetry_s 30)")
        out = self.sh(node_install.install_cmd({"exchange": EXCHANGE, "telemetry_s": 30}))
        if "HPCB_CP_READY" not in out:
            raise RuntimeError(f"install: {out[-2000:]}")
        self.put(f"{CELL}/exchange.toml", 'host = "0.0.0.0"\nport = 8700\n\n[backend]\nkind = "python"\n')
        self.put(f"{CELL}/helper.py", HELPER)
        self.sh(f"pkill -u {USER} -f academy.exchange.cloud || true", check=False)
        subprocess.run(["docker", "exec", "-d", "-u", USER, "-e", f"HOME={HOME}", self.login, "bash", "-lc",
                        f"exec {NH}/venv/bin/python -m academy.exchange.cloud --config {CELL}/exchange.toml "
                        f">{CELL}/exchange.log 2>&1"], check=True)
        for _ in range(60):
            if self.sh("curl -s -o /dev/null -w '%{http_code}' http://localhost:8700/ || true", check=False).strip() \
                    not in ("", "000"):
                break
            time.sleep(1)
        else:
            raise RuntimeError("the exchange never answered: " + self.sh(f"tail -5 {CELL}/exchange.log", check=False))
        self.box = self.sh(f"{NH}/venv/bin/python {CELL}/helper.py new {EXCHANGE}").strip().splitlines()[-1]
        uuid.UUID(self.box)
        log(f"{self.sched}: exchange up on the login node; the record's mailbox {self.box}")

    def read(self, secs: float = 4.0) -> list[dict]:
        out = self.sh(f"{NH}/venv/bin/python {CELL}/helper.py read {EXCHANGE} {self.box} {secs}", check=False)
        return [json.loads(ln) for ln in out.splitlines() if ln.startswith("{")]

    # ---- a job: job.sh as the product writes it, submitted as the user -------------------------------------------
    def script(self, job_id: str, command: str, walltime_s: int) -> str:
        app = SimpleNamespace(facility=SimpleNamespace(profile=SimpleNamespace(scheduler=self.sched,
                                                                               scheduler_options=None)),
                              scratch_root=CELL)
        spec = jobs.Spec(command=command, session_id="default", account=None,
                         partition="workq" if self.sched == "pbs" else "main", nodes=2, whole_node=True, cores=4,
                         memory_gb=None, gpus=None, walltime_s=walltime_s, tasks=1, throttle=None, array=None,
                         depends=[], rate=2.0, per_task=2.0, worst_case=2.0, basis="", min_charge_h=None, shape=None)
        text = jobs.job_script(app, job_id=job_id, envelope_id="env-0123456789ab", spec=spec,
                               deadline=time.time() + 86400, steward=self.box, steward_host=True)
        # the deadline, in the cluster's local time (UTC here), as write_job_script says it
        return text.replace(jobs.DEADLINE_MARK, time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() + 86400)))

    def submit(self, job_id: str, text: str) -> str:
        d = f"{CELL}/jobs/{job_id}"
        self.put(f"{d}/job.sh", text, "755")
        out = self.sh(f"cd {d} && " + ("qsub job.sh" if self.sched == "pbs" else "sbatch job.sh")).strip()
        native = out.split()[-1] if self.sched == "slurm" else out.splitlines()[-1].strip()
        log(f"  submitted {job_id}: {native}")
        return native

    def state(self, native: str) -> str:
        if self.sched == "pbs":
            out = self.sh(f"qstat -x -f -F json {native} 2>/dev/null || true", check=False)
            try:
                return str(next(iter(json.loads(out)["Jobs"].values()))["job_state"])
            except (ValueError, KeyError, StopIteration):
                return "?"
        out = self.sh(f"squeue -h -j {native} -o %T 2>/dev/null || true", check=False).strip()
        if out:
            return out
        acct = self.sh(f"sacct -n -X -j {native} -o State 2>/dev/null || true", check=False).split()
        return acct[0] if acct else "GONE"

    def running(self, st: str) -> bool:
        return st in ("R", "RUNNING")

    def ended(self, st: str) -> bool:
        return st in ("F", "E", "X", "GONE") or st.startswith(("COMPLETED", "CANCELLED", "TIMEOUT", "FAILED"))

    def wait(self, what: str, pred, timeout: float, every: float = 1.0):
        end = time.time() + timeout
        while time.time() < end:
            got = pred()
            if got:
                return got
            time.sleep(every)
        raise RuntimeError(f"timed out waiting for {what}")

    def lead(self, job_id: str) -> tuple[str, str]:
        """(the steward's agent id, its host): `steward.up` beside job.sh, and the node whose sampler idles."""
        up = self.sh(f"cat {CELL}/jobs/{job_id}/steward.up 2>/dev/null || true", check=False).strip()
        agent = json.loads(up)["agent"] if up else ""
        idle = [n for n in self.nodes if "idles" in self.sh(
            f"cat {CELL}/jobs/{job_id}/sampler.{n}.log 2>/dev/null || true", check=False)]
        return agent, idle[0] if idle else ""

    # ---- one case ------------------------------------------------------------------------------------------------
    def case(self, name: str, how: str, *, walltime_s: int = 600, control: bool = False) -> dict:
        job_id = f"job-{uuid.uuid4().hex[:12]}"
        # the payload: on Slurm, the user's own step over every core of both nodes once the samplers sample, with
        # --immediate (it fails at once rather than queue behind a step holding a core); then it waits for `go`
        # (normal: the cell writes it once it read samples) or for ever (cancel, walltime)
        step = ('for i in $(seq 240); do grep -qs "samples its node" "$__hpcb_dir"/sampler.*.log && break; sleep 1; '
                'done; s=$(date +%s.%N); srun --immediate=10 -N2 --ntasks-per-node=4 true '
                '>"$__hpcb_dir/user_step.out" 2>&1; rc=$?; e=$(date +%s.%N); echo "$rc $s $e" >"$__hpcb_dir/user_step"; '
                if self.sched == "slurm" else "")
        wait = ('for i in $(seq 600); do [ -e "$__hpcb_dir/go" ] && exit 0; sleep 1; done; exit 3' if how == "normal"
                else "sleep 3600")
        text = self.script(job_id, step + wait, walltime_s)
        if control:   # the control: the same job with the sampler step NOT overlapping (what --overlap prevents)
            assert "srun --overlap " in text
            text = text.replace("srun --overlap ", "srun ")
        log(f"{self.sched} · {name}: {job_id} ({how}{', control' if control else ''})")
        native = self.submit(job_id, text)
        r: dict = {"case": name, "scheduler": self.sched, "how": how, "job": job_id, "native": native,
                   "checks": {}}
        try:
            self.wait("the job to run", lambda: self.running(self.state(native)), 240)
            per = self.wait("a sampler on each node", lambda: {n: self.samplers(n) for n in self.nodes}
                            if all(self.samplers(n) for n in self.nodes) else None, 180)
            r["samplers_running"] = {n: len(v) for n, v in per.items()}
            r["checks"]["a sampler on every node"] = all(len(v) == 1 for v in per.values())
            agent, lead_host = self.wait("the steward and the idle sampler on its node",
                                         lambda: (lambda a, h: (a, h) if a and h else None)(*self.lead(job_id)), 240)
            other = next(n for n in self.nodes if n != lead_host)
            r["lead"], r["lead_host"], r["sampled_host"] = agent, lead_host, other
            if not control:
                got: list[dict] = []

                def heard() -> bool:
                    got.extend(self.read())
                    return any(e.get("kind") == "sample" and e.get("host") == other and e.get("lead") == agent
                               for e in got)

                self.wait(f"a sample from {other} naming the steward", heard, 240, every=2.0)
                r["checks"]["the other node samples into the mailbox, naming its steward"] = True
                r["samples_heard"] = {h: sum(1 for e in got if e.get("kind") == "sample" and e.get("host") == h)
                                      for h in self.nodes}
            if self.sched == "slurm":
                us = self.wait("the user's step", lambda: self.sh(
                    f"cat {CELL}/jobs/{job_id}/user_step 2>/dev/null || true", check=False).strip(), 300)
                rc, s, e = us.split()
                r["user_step"] = {"rc": int(rc), "seconds": round(float(e) - float(s), 2),
                                  "out": self.sh(f"cat {CELL}/jobs/{job_id}/user_step.out", check=False)[-300:]}
                at_once = int(rc) == 0 and float(e) - float(s) < 8.0
                r["checks"]["the user's step started at once" if not control
                            else "control: without --overlap the user's step did NOT start at once"] = (
                    at_once if not control else not at_once)
            # ---- the end, its way ----
            t_end0 = time.time()
            if how == "normal":
                self.sh(f"touch {CELL}/jobs/{job_id}/go")
            elif how == "cancel":
                self.sh(f"{'qdel' if self.sched == 'pbs' else 'scancel'} {native}")
            st = self.wait("the job to end", lambda: (lambda s: s if self.ended(s) else None)(self.state(native)),
                           walltime_s + 600, every=2.0)
            r["scheduler_end"] = {"state": st, "after_s": round(time.time() - t_end0, 1)}
            t0 = time.time()
            left: dict[str, list[str]] = {}
            while time.time() - t0 < 30:   # the scheduler's teardown: its kill, then KillWait / kill_delay at most
                left = {n: self.samplers(n) + self.launchers(n) for n in self.nodes}
                if not any(left.values()):
                    break
                time.sleep(1)
            r["samplers_left"] = {n: v for n, v in left.items() if v}
            r["seconds_to_none_left"] = round(time.time() - t0, 1) if not any(left.values()) else None
            r["checks"]["no sampler (nor its launcher) left on any node once the job ended"] = not any(left.values())
            r["stewards_left"] = {n: v for n in self.nodes if (v := self.stewards(n))}
            r["sampler_logs"] = {n: self.sh(f"tail -3 {CELL}/jobs/{job_id}/sampler.{n}.log 2>/dev/null || true",
                                            check=False).strip().splitlines() for n in self.nodes}
            r["samplers_log"] = self.sh(f"cat {CELL}/jobs/{job_id}/samplers.log 2>/dev/null || true",
                                        check=False).strip()[-500:]
        except Exception as exc:  # noqa: BLE001 - said in the summary, the job ended either way
            r["error"] = str(exc)[:1500]
            self.sh(f"{'qdel -W force' if self.sched == 'pbs' else 'scancel'} {native} || true", check=False)
        r["ok"] = bool(r["checks"]) and all(r["checks"].values()) and "error" not in r
        log(f"  {'OK' if r['ok'] else 'FAILED'}: " + json.dumps({k: r.get(k) for k in (
            "checks", "scheduler_end", "seconds_to_none_left", "samplers_left", "user_step", "error")}))
        self.results.append(r)
        return r


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n", 1)[0])
    p.add_argument("--project", default="hpcb-fake")
    p.add_argument("--scheduler", choices=("slurm", "pbs"), required=True)
    p.add_argument("--control", action="store_true")
    p.add_argument("--cases", default="normal,cancel,walltime")
    a = p.parse_args(argv)
    cell = Cell(a.project, a.scheduler)
    cell.setup()
    for how in a.cases.split(","):
        cell.case(how, how, walltime_s=120 if how == "walltime" else 900)
    if a.control and a.scheduler == "slurm":
        cell.case("control", "normal", control=True)
    ok = all(r["ok"] for r in cell.results)
    print(json.dumps({"ok": ok, "scheduler": a.scheduler, "results": cell.results}))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
