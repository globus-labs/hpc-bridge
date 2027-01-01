"""What a laptop with no facility cannot reach, stood in for inside the REAL local daemon (`install`, called by
site/sitecustomize.py), and the user's sign-in for a swarm (`python -m agentic.harness.stress.standin swm-…`).

Stood in for, and nothing else:
- the login node: this machine's bash, in a home of its own, with the fake PBS and a stub `ssh` and `uv` on its PATH. A
  command runs on a thread, as one sent to Globus Compute runs elsewhere: the daemon's event loop never waits for it;
- the facility: whole nodes behind PBS, as tests/fakes.py's;
- Globus: who is signed in, and what a fresh sign-in proves.

What is real: the daemon, its sockets, its tokens and its ledger; `job.sh`, which the fake PBS runs; one
`counterpart.py` process for each node; and Academy's own exchange server between them.

Nothing here can leave the machine: a connection to any address but this machine's own is refused (`_stay_here`).

It also measures from the inside what no client can see (`Probe`)."""
from __future__ import annotations

import asyncio
import base64
import concurrent.futures
import ipaddress
import json
import os
import pickle
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import psutil

WORLD_ENV = "HPCB_STRESS_WORLD"   # the file that says where the world is (world.World)
ENDPOINT = "5a1e7c2d-3b4f-4a6e-9c8d-7e6f5a4b3c2d"
FACILITY = "stress-cluster"
USER = "b6f1c2d4-1111-4a2b-8c3d-000000000001"   # the Globus identity that is signed in
TIMER_S = 0.005       # the loop's lag is taken from a timer of this length, over and over
FLUSH_S = 0.5         # what was measured goes to the disk this often: a killed daemon loses no more than that

# a function task as Globus Compute runs one on the login node: in a process of its own there, by what it is given
_FUNCTION = ("import pickle, sys; fn, args, kwargs = pickle.load(sys.stdin.buffer); "
             "sys.stdout.buffer.write(pickle.dumps(fn(*args, **kwargs)))")


def world() -> dict[str, Any]:
    got: dict[str, Any] = json.loads(Path(os.environ[WORLD_ENV]).read_text())
    return got


def _login(env: dict[str, str]) -> Any:
    """The login shape: each command under bash on the "login node", on a thread of its own."""
    from tests.support import runners as the_tests

    runners: Any = the_tests
    threads = concurrent.futures.ThreadPoolExecutor(max_workers=16, thread_name_prefix="login")

    def shell(command: str) -> Any:
        p = subprocess.run(["bash", "-c", command], env=env, cwd=env["HOME"], stdin=subprocess.DEVNULL,
                           capture_output=True, text=True, check=False)
        return runners._Res(p.returncode, p.stdout, p.stderr)

    def function(sent: bytes) -> Any:
        python = {**env, "PYTHONPATH": os.environ["PYTHONPATH"]}
        p = subprocess.run([sys.executable, "-c", _FUNCTION], input=sent, env=python, capture_output=True, check=True)
        return pickle.loads(p.stdout)

    login = runners._FakeRunner(ENDPOINT, runners._Res(0, "", ""), timeout=120.0)
    login.submit = lambda command: threads.submit(shell, command)
    login.submit_function = lambda fn, *args, **kw: threads.submit(function, pickle.dumps((fn, args, kw)))
    return login


def install() -> None:
    """The stand-ins put in place in this process, the daemon. It is measured from the moment it has its core."""
    from hpc_bridge import config, core, swarm
    from hpc_bridge.context import AppCtx
    from hpc_bridge.lifecycle import EndpointState
    from hpc_bridge.models import PartitionShape
    from hpc_bridge.profile import Profile
    from hpc_bridge.stewards import bind_facility
    from tests.fakes import FakeFacility

    _stay_here()
    at = world()
    login, probe = _login(at["login_env"]), Probe(Path(at["probe"]))

    class Measured(core.Core):
        async def close(self) -> None:
            try:
                await super().close()
            finally:
                probe.write()   # (the process ends right after this, and waits for no thread)

    async def start(*, reach: bool, stewards: bool, telemetry: bool) -> core.Core:
        f: Any = FakeFacility()
        f.workers = 1
        f.profile = SimpleNamespace(scheduler="pbs", scheduler_options=None, node_proxy=None)
        f.partitions = [PartitionShape(name="capacity", kind="whole_node", cores=at["cores"], memory_gb=16.0,
                                       billing={"cpu": 1.0 / at["cores"]})]
        f.account_required = False
        f.config_template = lambda profile: ("", {"partition": "capacity"})
        app = AppCtx(facility=bind_facility(f, stewards), profile=Profile(), state=EndpointState(endpoint_id=ENDPOINT),
                     scratch_root=at["scratch"], reach=reach, stewards=config.stewards(), telemetry=telemetry,
                     machine=FACILITY)
        app.runner_factory = lambda eid, user_endpoint_config=None, **kw: login
        probe.begin()   # (from here on: what the daemon imports as it starts holds its loop up, and serves nobody yet)
        return Measured(app)

    the_core: Any = core.Core
    the_core.start = start
    globus: Any = swarm
    globus.login_identity = lambda app: USER
    globus.verify_id_token = _claims


def _stay_here() -> None:
    """A connection from this process to any address but the machine's own fails, and `daemon.log` says so."""
    def look(event: str, args: tuple[Any, ...]) -> None:
        if event == "socket.connect" and isinstance(args[1], tuple):
            host = str(args[1][0])
        elif event == "socket.getaddrinfo" and args[0]:
            host = args[0].decode() if isinstance(args[0], bytes) else str(args[0])
        else:
            return
        try:
            here = ipaddress.ip_address(host).is_loopback
        except ValueError:
            here = host == "localhost"
        if not here:
            print(f"stress: refused a connection to {host}: this run stays on the machine", file=sys.stderr)
            raise OSError(f"the stress run stays on this machine: no connection to {host}")

    sys.addaudithook(look)


# ---- the sign-in -----------------------------------------------------------------------------------------------------

def _claims(token: str) -> dict[str, Any]:
    got: dict[str, Any] = json.loads(base64.urlsafe_b64decode(token))
    return got


def confirm(swarm_id: str) -> int:
    """`hpc-bridge confirm <swarm_id>` as the user runs it, their sign-in stood in for. A process of its own."""
    from hpc_bridge import confirm as command
    from hpc_bridge import swarm

    def sign_in(*, nonce: str, **_said: Any) -> command.SignedIn:
        now = int(time.time())
        claims = {"sub": USER, "nonce": nonce, "iat": now, "exp": now + 172800, "last_authentication": now}
        return command.SignedIn(id_token=base64.urlsafe_b64encode(json.dumps(claims).encode()).decode())

    globus: Any = swarm
    globus.verify_id_token = _claims
    got = command.confirm(swarm_id, sign_in=sign_in, ask=lambda _question: "yes", say=lambda _text: None)
    if not got.ok:
        print(got.text, file=sys.stderr)
    return 0 if got.ok else 1


# ---- what the daemon's own process can measure -----------------------------------------------------------------------

class Probe:
    """Measures the daemon from the inside, and appends what it has to `<folder>/<pid>.jsonl` every FLUSH_S, one JSON
    line each time:
    - `lag_ms`: how late the event loop ran each timer of TIMER_S;
    - `write_ms`: how long each of the ledger's transactions waited to begin;
    - `locked`: the ledger's reads and writes that gave up on SQLite's lock ("database is locked");
    - `calls`: each call over the exchange: its action, the node program it went to, its length in ms, and how it
      failed ("": it did not);
    - `began` (once): when that was;
    - `took`: the swarms this process took over from one that is gone, and when;
    - `cpu_s`, `rss_mb`: the processor time it used so far, and the memory it holds."""

    def __init__(self, folder: Path) -> None:
        self._out = folder / f"{os.getpid()}.jsonl"
        self._now = self._nothing()
        self._writing = threading.Lock()

    @staticmethod
    def _nothing() -> dict[str, Any]:
        return {"lag_ms": [], "write_ms": [], "locked": 0, "calls": [], "took": []}

    def begin(self) -> None:
        from hpc_bridge import exchange, ledger

        tx: Any = ledger._Tx
        book: Any = ledger.Ledger
        client: Any = exchange.AcademyExchange
        enter, busy, call, take = tx.__enter__, ledger._busy, client.call, book.take_swarm

        def entered(self_: Any) -> Any:
            began = time.perf_counter()
            try:
                return enter(self_)
            finally:
                self._now["write_ms"].append(_ms(began))

        def is_busy(exc: BaseException) -> Any:
            if (got := busy(exc)) is not None:
                self._now["locked"] += 1
            return got

        async def called(self_: Any, counterpart: str, action: str, args: dict[str, Any], *, timeout: float) -> Any:
            began, how = time.perf_counter(), ""
            try:
                return await call(self_, counterpart, action, args, timeout=timeout)
            except BaseException as exc:   # (a CancelledError: its caller went, which is no fault of the exchange's)
                how = type(exc).__name__
                raise
            finally:
                self._now["calls"].append((action, counterpart, _ms(began), how))

        def took(self_: Any, swarm_id: str, *args: Any, **kw: Any) -> Any:
            if got := take(self_, swarm_id, *args, **kw):
                self._now["took"].append((swarm_id, time.time()))
            return got

        tx.__enter__, client.call, book.take_swarm = entered, called, took
        for name, module in list(sys.modules.items()):   # (a module that imported `_busy` by its name has its own)
            if name.startswith("hpc_bridge."):
                for its in [its for its, value in vars(module).items() if value is busy]:
                    setattr(module, its, is_busy)
        self._now["began"] = time.time()
        threading.Thread(target=self._keep, name="stress-probe", daemon=True).start()
        self._task = asyncio.get_running_loop().create_task(self._time())

    async def _time(self) -> None:
        while True:
            due = time.perf_counter() + TIMER_S
            await asyncio.sleep(TIMER_S)
            self._now["lag_ms"].append(_ms(due))

    def _keep(self) -> None:
        while True:
            time.sleep(FLUSH_S)
            self.write()

    def write(self) -> None:
        """What was measured since the last time, to the disk."""
        me = psutil.Process()
        with self._writing:
            had, self._now = self._now, self._nothing()
            time.sleep(0.01)   # (a thread that read the old one just before still adds to it)
            with open(self._out, "a") as f:
                f.write(json.dumps({"at": time.time(), **had, "cpu_s": sum(me.cpu_times()[:2]),
                                    "rss_mb": round(me.memory_info().rss / 2**20, 1)}) + "\n")


def _ms(since: float) -> float:
    return round((time.perf_counter() - since) * 1000, 3)


if __name__ == "__main__":
    raise SystemExit(confirm(sys.argv[1]))
