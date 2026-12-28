#!/usr/bin/env python3
"""The node samplers' lifetime on the fake cluster (#395; vault `Planned/Node telemetry.md` §7): the invariant "the job
ends — normally, cancelled, or at its walltime — and no sampler is left on any node", on a REAL Slurm (profile
`stewards`) and a REAL OpenPBS (profile `stewards_pbs`), and — on Slurm — the user's own step starting at once beside
the samplers (`srun --overlap`). Free: no Globus, no facility, no hpc-bridge server.

What it drives, as the product does but without a server: the node program's install exactly as hpc-bridge does it, as
a pool user on the login node (the files staged by `counterpart.lay_down`, sent as its source; then
`node_install.install_cmd`: the shipped counterpart.py, `node-python`, counterpart.json with `telemetry_s`, and
another machine's proxy, as one that shares the home leaves there); Academy's own exchange server (no auth), run on the
login node from a venv of the cell's own; the record's mailbox; and a 2-node whole-node job whose
script is `sched_jobs.job_script`'s, its steward placed (`steward=<the mailbox>`), submitted with sbatch / qsub as that
user. Each case reads every node's processes (`ps`, never `pgrep -f`, which matches itself) until each node has its
sampler, checks the job's other node samples into the mailbox naming the job's steward and that every one of them was
told the job's own facility's proxy (read from the running processes: the exchange here is http://, which no proxy is
used for, so being heard says nothing about it), ends the job its way, and then
reads every node again: no `--role sampler` process may be left.

Not part of the unit tier (it needs Docker and a stack up). From the repo root:

    HPCB_FAKE_PROJECT=hpcb-b7 HPCB_FAKE_SSH_PORT=2272 agentic/fakecluster/bin/up.sh --profile stewards
    PYTHONPATH=src python3 agentic/fakecluster/bin/node_samplers_cell.py --project hpcb-b7 --scheduler slurm [--control]
    HPCB_FAKE_PROJECT=hpcb-b7 agentic/fakecluster/bin/down.sh --profile stewards --wipe
    HPCB_FAKE_PROJECT=hpcb-b7 HPCB_FAKE_SSH_PORT=2272 agentic/fakecluster/bin/up.sh --profile stewards_pbs
    PYTHONPATH=src python3 agentic/fakecluster/bin/node_samplers_cell.py --project hpcb-b7 --scheduler pbs

`--cases` (default normal,cancel,walltime,checkpoint,telemetry_off): `checkpoint` asks the job's steward for a USR1
through the exchange, as hpc-bridge does, and checks it reached the payload (which traps it) and never the launcher, and
that every sampler and the launcher run on after it; `telemetry_off` rewrites counterpart.json without the period and
checks the samplers start, sample nothing and wait without a connection, and that the job's other node says a service
its job names there, and none of them is left. Every case also reads the user's own output
files (PBS's .o/.e, Slurm's slurm-<id>.out) for any line of hpc-bridge's. `--control` (Slurm): one more job whose
sampler line has `--overlap` taken out — its user step must NOT start at once, which shows the at-once check can fail.
Exit status 0 only when every check held; a JSON summary is the last line.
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
from pathlib import Path
from types import SimpleNamespace

from hpc_bridge import counterpart, node_install, sched_jobs
from hpc_bridge.runner import function_source

USER = "hpcbridge-test-07"
PROXY = "http://this-facility.invalid:3128"            # the job's own facility's: its script says it
ANOTHERS_PROXY = "http://another-machine.invalid:3128"   # what another machine's install left in the home they share
HOME = f"/home/{USER}"
CELL = f"{HOME}/hpcb-cell"
NH = f"{HOME}/{node_install.COUNTERPART_DIR}"
PY = f"{CELL}/venv/bin/python"   # the cell's own, with academy-py: its exchange server and helper.py (never a node's)
ACADEMY = re.search(r'"(academy-py==[^"]+)"', (Path(__file__).parents[3] / "pyproject.toml").read_text()).group(1)
EXCHANGE = "http://login:8700"
SAMPLER = "--role sampler"

# run on the login node with the cell's own Python (academy-py): a record's mailbox, and the events waiting in one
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

async def call(agent, action, args):
    from academy.handle import Handle
    from academy.serialize import SerializationStrategy
    uc = await HttpExchangeFactory(URL).create_user_client(start_listener=True)
    try:
        h = Handle(AgentId(uid=uuid.UUID(agent), name=None, role="agent"), exchange=uc,
                   request_serializer=SerializationStrategy.JSON)
        print(json.dumps(await asyncio.wait_for(h.action("call", action, json.loads(args)), 30)))
    finally:
        await uc.close()

if sys.argv[1] == "new":
    asyncio.run(new())
elif sys.argv[1] == "call":
    asyncio.run(call(sys.argv[3], sys.argv[4], sys.argv[5]))
else:
    asyncio.run(read(sys.argv[3], float(sys.argv[4])))
'''


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def upload_program() -> str:
    """The install's upload as a Python program: the product's own writer, as its source, called with the shipped files.
    Run from stdin, as a function task's arguments are data: no argument limit bounds the node program's size."""
    return (f"from __future__ import annotations\n{function_source(counterpart.lay_down)}\n"
            f"lay_down({node_install.COUNTERPART_DIR!r}, {node_install.shipped_files()!r})\n")


class Cell:
    def __init__(self, project: str, sched: str) -> None:
        self.sched = sched
        self.login = f"{project}-login-1"
        self.nodes = {"c1": f"{project}-c1-1", "c2": f"{project}-c2-1"}
        self.results: list[dict] = []
        self.box = ""

    # ---- the channel: docker exec, as root or the pool user -------------------------------------------------------
    def sh(self, cmd: str, *, user: bool = True, container: str | None = None, timeout: float = 900,
           check: bool = True, stdin: str | None = None) -> str:
        argv = ["docker", "exec", *(["-i"] if stdin is not None else [])]
        if user:
            argv += ["-u", USER, "-e", f"HOME={HOME}", "-w", HOME]
        argv += [container or self.login, "bash", "-lc", cmd]
        p = subprocess.run(argv, input=stdin, capture_output=True, text=True, timeout=timeout)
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

    @staticmethod
    def python(ln: str) -> bool:
        """Whether this line of ps is a Python's (/usr/bin/python3, or the facility home's <uname -m>/python): the node
        program itself, never the shell or launcher whose arguments name it."""
        return len(ln.split()) > 2 and Path(ln.split()[2]).name.startswith("python")

    def samplers(self, node: str) -> list[str]:
        """The sampler processes on `node`."""
        return [ln for ln in self.procs(node) if SAMPLER in ln and self.python(ln)]

    def told(self, node: str) -> list[str]:
        """The way to the exchange each sampler and steward on `node` was started with, from the running process itself
        (as its own user: another's environment is not readable). "unset": it goes by the home's counterpart.json."""
        pids = [ln.split()[0] for ln in self.samplers(node) + self.stewards(node) if self.python(ln)]
        return self.sh(f"for p in {' '.join(pids)}; do tr '\\0' '\\n' </proc/$p/environ | "
                       "grep ^HPCB_COUNTERPART_PROXY= | cut -d= -f2- | grep . || echo unset; done",
                       container=self.nodes[node], check=False).split()

    def launchers(self, node: str) -> list[str]:
        """What launched them, still on `node` (srun, mpiexec, pbsdsh: a process whose arguments name a sampler)."""
        return [ln for ln in self.procs(node) if SAMPLER in ln and ln not in self.samplers(node)]

    def stewards(self, node: str) -> list[str]:
        return [ln for ln in self.procs(node) if "--role steward" in ln and "counterpart.py" in ln]

    # ---- the world: the node program, the exchange, the mailbox --------------------------------------------------
    def setup(self) -> None:
        log(f"{self.sched}: installing the node program as {USER} (node_install.install_cmd, telemetry_s 30)")
        self.sh("python3 -", stdin=upload_program())
        out = self.sh(node_install.install_cmd({"exchange": EXCHANGE, "proxy": ANOTHERS_PROXY, "telemetry_s": 30}))
        if "HPCB_CP_READY" not in out:
            raise RuntimeError(f"install: {out[-2000:]}")
        self.put(f"{CELL}/exchange.toml", 'host = "0.0.0.0"\nport = 8700\n\n[backend]\nkind = "python"\n')
        self.put(f"{CELL}/helper.py", HELPER)
        self.sh(f"[ -x {PY} ] || {{ uv venv -q {CELL}/venv && uv pip install -q --python {PY} '{ACADEMY}'; }}")
        self.sh(f"pkill -u {USER} -f academy.exchange.cloud || true", check=False)
        subprocess.run(["docker", "exec", "-d", "-u", USER, "-e", f"HOME={HOME}", self.login, "bash", "-lc",
                        f"exec {PY} -m academy.exchange.cloud --config {CELL}/exchange.toml "
                        f">{CELL}/exchange.log 2>&1"], check=True)
        for _ in range(60):
            if self.sh("curl -s -o /dev/null -w '%{http_code}' http://localhost:8700/ || true", check=False).strip() \
                    not in ("", "000"):
                break
            time.sleep(1)
        else:
            raise RuntimeError("the exchange never answered: " + self.sh(f"tail -5 {CELL}/exchange.log", check=False))
        self.box = self.sh(f"{PY} {CELL}/helper.py new {EXCHANGE}").strip().splitlines()[-1]
        uuid.UUID(self.box)
        log(f"{self.sched}: exchange up on the login node; the record's mailbox {self.box}")

    def read(self, secs: float = 4.0) -> list[dict]:
        out = self.sh(f"{PY} {CELL}/helper.py read {EXCHANGE} {self.box} {secs}", check=False)
        return [json.loads(ln) for ln in out.splitlines() if ln.startswith("{")]

    # ---- a job: job.sh as the product writes it, submitted as the user -------------------------------------------
    def script(self, job_id: str, command: str, walltime_s: int) -> str:
        app = SimpleNamespace(facility=SimpleNamespace(profile=SimpleNamespace(scheduler=self.sched,
                                                                               scheduler_options=None,
                                                                               node_proxy=PROXY)),
                              scratch_root=CELL)
        spec = sched_jobs.Spec(command=command, session_id="default", account=None,
                               partition="workq" if self.sched == "pbs" else "main", nodes=2, whole_node=True, cores=4,
                               memory_gb=None, gpus=None, walltime_s=walltime_s, tasks=1, throttle=None, array=None,
                               depends=[], rate=2.0, per_task=2.0, worst_case=2.0, basis="", min_charge_h=None, shape=None)
        text = sched_jobs.job_script(app, job_id=job_id, envelope_id="env-0123456789ab", spec=spec,
                                     deadline=time.time() + 86400, steward=self.box, steward_host=True)
        # the deadline, in the cluster's local time (UTC here), as write_job_script says it
        return text.replace(sched_jobs.DEADLINE_MARK, time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() + 86400)))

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

    def user_output(self, job_id: str) -> str:
        """The job's own output files (what the user reads: PBS's .o/.e, Slurm's slurm-<id>.out), whole."""
        return self.sh(f"cd {CELL}/jobs/{job_id}; for f in *.o[0-9]* *.e[0-9]* slurm-*.out; do [ -f \"$f\" ] && "
                       f"{{ echo \"== $f\"; cat \"$f\"; }}; done 2>/dev/null; true", check=False)

    @staticmethod
    def ours_in(text: str) -> list[str]:
        """Lines of the user's output that are hpc-bridge's own: naming a sampler, its launcher or the node program — a
        launcher's job-status line too ("… User defined signal 1  pbsdsh -- … --role sampler"). (A bare "User defined
        signal 1" is bash's word for the payload's own command a checkpoint ended: the user's, as without stewards.)"""
        return [ln for ln in text.splitlines() if not ln.startswith("== ") and re.search(
            r"sampler|pbsdsh|srun --overlap|counterpart", ln)]

    def telemetry(self, on: bool) -> None:
        """counterpart.json with or without the sampling period, as an install with telemetry on or off writes it."""
        cfg = {"exchange": EXCHANGE, "proxy": ANOTHERS_PROXY, **({"telemetry_s": 30} if on else {})}
        self.put(f"{NH}/counterpart.json", json.dumps(cfg, sort_keys=True), "600")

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
        wait = ('for i in $(seq 600); do [ -e "$__hpcb_dir/go" ] && exit 0; sleep 1; done; exit 3'
                if how in ("normal", "checkpoint") else "sleep 3600")
        if how == "checkpoint":   # the user's payload handles USR1 itself, as a checkpointing code does
            wait = "trap 'echo USR1 >>\"$__hpcb_dir/payload.sig\"' USR1; " + wait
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
            r["told"] = {n: self.told(n) for n in self.nodes}   # a sampler on each node, the steward on the lead's
            r["checks"]["every monitor was told its own facility's proxy"] = r["told"] == {
                n: [PROXY] * (2 if n == lead_host else 1) for n in self.nodes}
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
            if how == "checkpoint":   # the steward's own checkpoint, through the exchange, as hpc-bridge asks it
                launcher = self.sh(f"cat {CELL}/jobs/{job_id}/samplers.pid", check=False).strip()
                ans = self.sh(f"{PY} {CELL}/helper.py call {EXCHANGE} {agent} checkpoint "
                              "'{\"sig\": \"USR1\"}'", check=False).strip().splitlines()
                got = json.loads(ans[-1]) if ans and ans[-1].startswith("{") else {"error": ans[-3:]}
                time.sleep(10)
                r["checkpoint"] = {"answer": got, "launcher_pid": launcher}
                r["checks"]["the checkpoint reached the payload"] = "USR1" in self.sh(
                    f"cat {CELL}/jobs/{job_id}/payload.sig 2>/dev/null || true", check=False)
                r["checks"]["the checkpoint never signalled the launcher"] = (
                    launcher.isdigit() and int(launcher) not in (got.get("signalled") or []))
                r["checks"]["every sampler and the launcher still run after it"] = (
                    all(len(self.samplers(n)) == 1 for n in self.nodes)
                    and any(self.launchers(n) for n in self.nodes))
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
            if how in ("normal", "checkpoint"):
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
            time.sleep(3)   # the job's output files, copied back at its end
            r["user_output_ours"] = self.ours_in(self.user_output(job_id))
            r["checks"]["nothing of hpc-bridge's in the user's own output"] = not r["user_output_ours"]
        except Exception as exc:  # noqa: BLE001 - said in the summary, the job ended either way
            r["error"] = str(exc)[:1500]
            self.sh(f"{'qdel -W force' if self.sched == 'pbs' else 'scancel'} {native} || true", check=False)
        r["ok"] = bool(r["checks"]) and all(r["checks"].values()) and "error" not in r
        log(f"  {'OK' if r['ok'] else 'FAILED'}: " + json.dumps({k: r.get(k) for k in (
            "checks", "scheduler_end", "seconds_to_none_left", "samplers_left", "told", "user_step", "error")}))
        self.results.append(r)
        return r


def telemetry_off(cell: Cell) -> dict:
    """counterpart.json with no period (telemetry off): a sampler on each node all the same, for it is also what says
    the services its job names there. None samples; the other node's waits without a connection until its services file
    is there, and then says it, with that node's own address; none is left once the job ended."""
    cell.telemetry(False)
    job_id = f"job-{uuid.uuid4().hex[:12]}"
    d = f"{CELL}/jobs/{job_id}"
    log(f"{cell.sched} · telemetry off: {job_id}")
    cell.read()   # what an earlier case left in the mailbox
    native = cell.submit(job_id, cell.script(job_id, 'for i in $(seq 600); do [ -e "$__hpcb_dir/go" ] && exit 0; '
                                                     'sleep 1; done; exit 3', 600))
    r: dict = {"case": "telemetry off", "scheduler": cell.sched, "job": job_id, "native": native, "checks": {}}
    try:
        cell.wait("the job to run", lambda: cell.running(cell.state(native)), 240)
        cell.wait("a sampler on each node", lambda: all(cell.samplers(n) for n in cell.nodes), 180)
        r["checks"]["a sampler on every node"] = True
        lead, lead_host = cell.wait("the steward and the idle sampler on its node",
                                    lambda: (lambda a, h: (a, h) if a and h else None)(*cell.lead(job_id)), 240)
        other = next(n for n in cell.nodes if n != lead_host)
        time.sleep(45)   # past a period of the other cases' samples (30 s)
        got = cell.read()
        r["checks"]["no node samples"] = not any(e.get("kind") == "sample" and e.get("record") == job_id for e in got)
        r["waiting"] = cell.sh(f"cat {d}/sampler.{other}.log", check=False).strip()[-300:]
        r["checks"]["the other node's sampler waits, unconnected"] = (
            "waits until its job names a service" in r["waiting"] and "samples its node" not in r["waiting"])
        cell.put(f"{d}/services/{other}.json", json.dumps([{"name": "store", "port": 9, "ready": False}]), "600")

        def said() -> dict | None:
            got.extend(cell.read())
            return next((e for e in got if e.get("kind") == "services" and e.get("host") == other
                         and e.get("lead") == lead and e.get("record") == job_id), None)

        r["services"] = cell.wait(f"the services of {other}", said, 120, every=2.0)
        r["checks"]["the other node says the service named there"] = [
            (s["name"], s["port"], s["ready"], s["listening"]) for s in r["services"]["services"]] == [
            ("store", 9, False, False)]
        cell.sh(f"touch {d}/go")
        r["end"] = cell.wait("the job to end", lambda: (lambda s: s if cell.ended(s) else None)(cell.state(native)),
                             600, every=2.0)
        # (its command's own exit code: a scheduler's word for a job that ends, PBS's E then F, does not say how it did)
        r["exit_code"] = cell.sh(f"cat {d}/exit_code", check=False).strip()
        r["checks"]["the job ended normally"] = r["exit_code"] == "0"
        cell.wait("no sampler nor launcher left on any node",
                  lambda: not any(cell.samplers(n) + cell.launchers(n) for n in cell.nodes), 30)
        r["checks"]["no sampler (nor its launcher) left on any node once the job ended"] = True
        time.sleep(3)   # the job's output files, copied back at its end
        r["user_output_ours"] = cell.ours_in(cell.user_output(job_id))
        r["checks"]["nothing of hpc-bridge's in the user's own output"] = not r["user_output_ours"]
    except Exception as exc:  # noqa: BLE001 - said in the summary
        r["error"] = str(exc)[:1500]
        cell.sh(f"{'qdel -W force' if cell.sched == 'pbs' else 'scancel'} {native} || true", check=False)
    finally:
        cell.telemetry(True)
    r["ok"] = bool(r["checks"]) and all(r["checks"].values()) and "error" not in r
    log(f"  {'OK' if r['ok'] else 'FAILED'}: " + json.dumps({k: r.get(k) for k in ("checks", "waiting", "error")}))
    cell.results.append(r)
    return r


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n", 1)[0])
    p.add_argument("--project", default="hpcb-fake")
    p.add_argument("--scheduler", choices=("slurm", "pbs"), required=True)
    p.add_argument("--control", action="store_true")
    p.add_argument("--cases", default="normal,cancel,walltime,checkpoint,telemetry_off")
    a = p.parse_args(argv)
    cell = Cell(a.project, a.scheduler)
    cell.setup()
    for how in a.cases.split(","):
        if how == "telemetry_off":
            telemetry_off(cell)
            continue
        cell.case(how, how, walltime_s=120 if how == "walltime" else 900)
    if a.control and a.scheduler == "slurm":
        cell.case("control", "normal", control=True)
    ok = all(r["ok"] for r in cell.results)
    print(json.dumps({"ok": ok, "scheduler": a.scheduler, "results": cell.results}))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
