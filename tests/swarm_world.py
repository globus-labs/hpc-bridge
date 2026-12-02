"""The world swarm phase 3's hermetic tests run in (tests/test_swarm_phase3.py, and the harness's in-process cells).

What it is: a facility whose login shape is this machine's bash with a fake PBS (tests/fake_sched.py) on its PATH —
Aurora in small: whole-node queues billed per node-hour, one with a minimum charge — plus three stand-ins for what a
laptop cannot reach:
- `FakeExchange`: the Academy exchange. It hosts REAL counterparts (`hpc_bridge.counterpart.Node`, the shipped file's
  own core) in this process and routes the core's bounded calls to them; their pushed events land in our mailbox. A
  counterpart in `dead` never answers (a call to it times out).
- the job's start (`FakeExchange.start`): what PBS does when the swarm's job runs — the fake scheduler marks it running
  and the FROZEN job.sh hpc-bridge submitted runs under bash, with a nodefile, `$PBS_JOBID` and stub launchers
  (`ssh`, `srun`, `pbsdsh`; an `mpiexec` that fails) on PATH. Each counterpart it starts is the venv's stub `python` (laid down by the stub
  `uv`), which records its argv; each recorded argv becomes a `Node` (`counterpart.parse_args`). So the job script's
  launch is exercised for real every time a job starts.
- a fake clock (`FakeClock`), shared by the counterparts and the core (`swarm_nodes._now`, patched by the tests).

The login runner also runs a Python function task (`submit_function`), as a Globus Compute task would on the login
node: with HOME pointed at the world's facility home, never the real one. Nothing here reaches a network, Globus,
SSH or a real scheduler.
"""
from __future__ import annotations

import json
import os
import shlex
import shutil
import subprocess
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from hpc_bridge.models import PartitionShape
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from tests.fake_sched import FakeSched
from tests.fakes import FakeFacility
from tests.test_server import _DoneFuture, _FakeRunner, _Res

BASH = shutil.which("bash")
EID = "5a1e7c2d-3b4f-4a6e-9c8d-7e6f5a4b3c2d"
# Aurora's `capacity`, in small: whole 4-core nodes billed 1 per node-hour (0.25 per core-hour)
CAPACITY = PartitionShape(name="capacity", kind="whole_node", cores=4, memory_gb=16.0, billing={"cpu": 0.25})
# a queue with a 2-hour minimum charge per job (a catalog fact: PartitionShape.min_charge_h)
MINQ = PartitionShape(name="minq", kind="whole_node", cores=4, memory_gb=16.0, billing={"cpu": 0.25},
                      min_charge_h=2.0)
HOSTS = ("x4102c0s0b0n0", "x4102c0s1b0n0", "x4102c0s2b0n0", "x4102c0s3b0n0")


class FakeClock:
    """One clock for the counterparts and the core: `t` seconds (epoch-like), moved only by the test."""

    def __init__(self, t: float | None = None) -> None:
        self.t = float(t if t is not None else time.time())

    def __call__(self) -> float:
        return self.t

    def advance(self, s: float) -> float:
        self.t += float(s)
        return self.t


class LoginRunner(_FakeRunner):
    """The free login shape: every command runs under bash with the fake PBS and the stub commands first on PATH and
    the world's facility HOME. `submit_function(fn, *args)` runs a Python function task the same way a Globus Compute
    function task would run on the login node (its result, not a shell's output); `functions` records each one's
    name and arguments (so a test can see what was sent, and that a secret went this way and no other)."""

    def __init__(self, world: SimpleNamespace) -> None:
        super().__init__(EID, _Res(0, "", ""))
        self.world = world
        self.functions: list[tuple[str, tuple, dict]] = []

    def env(self) -> dict[str, str]:
        w = self.world
        env = w.sched.env()
        env["PATH"] = f"{w.stubs}:{env['PATH']}"
        env.update({"HOME": str(w.home), "TMPDIR": str(w.home)})
        return env

    def submit(self, command):
        from hpc_bridge.runner import _escape_for_shellfunction

        self.commands.append(command)
        p = subprocess.run([BASH, "-c", _escape_for_shellfunction(command).format()], capture_output=True, text=True,
                           env=self.env(), timeout=60)
        fut = _DoneFuture(_Res(p.returncode, p.stdout, p.stderr))
        self.futures.append(fut)
        return fut

    def submit_function(self, fn, *args, **kwargs):
        self.functions.append((getattr(fn, "__name__", str(fn)), args, kwargs))
        home = str(self.world.home)
        old = os.environ.get("HOME")
        os.environ["HOME"] = home
        try:
            assert os.path.expanduser("~") == home     # never the real home
            try:
                fut = _DoneFuture(fn(*args, **kwargs))
            except Exception as exc:  # noqa: BLE001 - a function task's failure is its future's
                fut = _DoneFuture(exc=exc)
        finally:
            if old is None:
                os.environ.pop("HOME", None)
            else:
                os.environ["HOME"] = old
        self.futures.append(fut)
        return fut


# ---- the stub commands on the facility's PATH ------------------------------------------------------------------------

_UV = r"""#!/bin/sh
# a stub uv: `uv venv <dir> …` makes <dir>/bin/python a recording stub; `uv pip install …` records and succeeds
printf '%s\n' "uv $*" >> "$HOME/uv.calls"
if [ "$1" = venv ]; then
  shift; d=""
  for a in "$@"; do case "$a" in -*) ;; *) [ -z "$d" ] && d="$a";; esac; done
  mkdir -p "$d/bin"
  cat > "$d/bin/python" <<'EOF'
#!/bin/sh
# the venv's python, as the swarm's job starts a counterpart with it: record which node, on which host, with what
printf '%s\t%s\n' "${HPCB_TEST_HOST:-}" "$*" >> "${HPCB_TEST_STARTED:-/dev/null}"
exit 0
EOF
  chmod 755 "$d/bin/python"
fi
exit 0
"""

_PBSDSH = r"""#!/bin/sh
# a stub pbsdsh: `pbsdsh -n <index> -- <program> <args>` runs the program "on" the index-th host of the job's nodefile
printf '%s\n' "pbsdsh $*" >> "$HOME/launch.calls"
i=""; while [ $# -gt 0 ]; do case "$1" in -n) i="$2"; shift 2;; --) shift; break;; *) shift;; esac; done
HPCB_TEST_HOST=$(awk '!seen[$0]++' "$PBS_NODEFILE" | sed -n "$((i + 1))p"); export HPCB_TEST_HOST
exec "$@"
"""

_SSH = r"""#!/bin/sh
# a stub ssh: `ssh [-o opt]… <host> <command…>` runs the command "on" that host (this machine, under sh). Like the
# real one it reads its stdin to the end unless given -n (in a `while read` loop that eats the loop's input)
printf '%s\n' "ssh $*" >> "$HOME/launch.calls"
case " $* " in *" -n "*) ;; *) cat > /dev/null;; esac
while [ $# -gt 0 ]; do case "$1" in -o) shift 2;; -*) shift;; *) break;; esac; done
HPCB_TEST_HOST="$1"; export HPCB_TEST_HOST; shift
exec sh -c "$*"
"""

_SRUN = r"""#!/bin/sh
# a stub srun: `srun … --nodelist=<host> … <program> <args>` runs the program "on" that host
printf '%s\n' "srun $*" >> "$HOME/launch.calls"
h=""; while [ $# -gt 0 ]; do case "$1" in --nodelist=*|-w*) h="${1#*=}"; h="${h#-w}"; shift;; -*) shift;; *) break;; esac
done
HPCB_TEST_HOST="$h"; export HPCB_TEST_HOST
exec "$@"
"""

_MPIEXEC = r"""#!/bin/sh
printf '%s\n' "mpiexec $*" >> "$HOME/launch.calls"
exit 99
"""


def _stubs(root: Path) -> Path:
    d = root / "stubs"
    d.mkdir(parents=True, exist_ok=True)
    for name, text in (("uv", _UV), ("pbsdsh", _PBSDSH), ("ssh", _SSH), ("srun", _SRUN), ("mpiexec", _MPIEXEC)):
        p = d / name
        p.write_text(text)
        p.chmod(0o755)
    return d


# ---- the exchange --------------------------------------------------------------------------------------------------

class FakeExchange:
    """The Academy exchange, as the core uses it (hpc_bridge.exchange.Exchange): `url`, `mailbox` (our collector's id,
    written into counterpart.json), `token()` (the bearer token the counterparts' 0600 file holds; a new one after
    `rotate()`), `call(counterpart, action, args, timeout=…)` (bounded: a counterpart in `dead`, or none, raises
    TimeoutError), `drain()` (the events pushed to our mailbox since the last drain). `calls` records every call."""

    url = "https://exchange.example.invalid/v1"
    mailbox = "0b7c9a52-1d3e-4f60-8a71-92b3c4d5e6f7"

    def __init__(self, clock: FakeClock) -> None:
        self.clock = clock
        self.nodes: dict[str, Any] = {}
        self.events: list[dict] = []
        self.dead: set[str] = set()
        self.calls: list[tuple[str, str, dict]] = []
        self._token = "xtok-0001-not-a-real-token"
        self.n_tokens = 1
        self.started: list[list[str]] = []

    def token(self) -> str:
        return self._token

    def rotate(self) -> str:
        self.n_tokens += 1
        self._token = f"xtok-{self.n_tokens:04d}-not-a-real-token"
        return self._token

    async def call(self, counterpart: str, action: str, args: dict, *, timeout: float = 10.0) -> dict:
        self.calls.append((counterpart, action, dict(args)))
        if counterpart in self.dead or counterpart not in self.nodes:
            raise TimeoutError(f"no answer from {counterpart} within {timeout:g} s")
        return self.nodes[counterpart].act(action, dict(args))

    async def drain(self) -> list[dict]:
        out, self.events = self.events, []
        return out

    def deliver(self, ev: dict) -> None:
        """A counterpart's push: it reaches our mailbox unless that counterpart is cut off (`dead`)."""
        if ev.get("counterpart") not in self.dead:
            self.events.append(ev)

    def by_node(self, i: int) -> Any:
        return next(n for n in self.nodes.values() if n.node == i)

    def tick(self) -> None:
        """Each counterpart's own timer runs (heartbeats, command exits, the dead-man switch)."""
        for n in list(self.nodes.values()):
            n.tick()

    def start(self, w: SimpleNamespace, *, hosts: tuple[str, ...] = HOSTS, native: str | None = None,
              timeout_s: float = 10.0) -> list[Any]:
        """PBS runs the swarm's job: marks it running, runs its frozen job.sh under bash (the job's nodefile, its
        $PBS_JOBID, the stub launchers), waits for one counterpart per host, and makes each a live `Node` here."""
        from hpc_bridge import counterpart

        job = swarm_job(w) if native is None else w.sched.job(native)
        jid = str(job["id"])
        w.sched.set(jid, state="RUNNING", reason="")
        nodefile = w.tmp / f"nodefile.{jid}"
        nodefile.write_text("".join(f"{h}\n" for h in hosts) + f"{hosts[0]}\n")   # PBS may list a host twice
        started = w.tmp / f"started.{jid}"
        started.write_text("")
        env = {**w.login.env(), "PBS_JOBID": f"{jid}.pbsserver", "PBS_NODEFILE": str(nodefile),
               "HPCB_TEST_STARTED": str(started)}
        script = Path(job["script_path"])
        subprocess.run([BASH, str(script)], cwd=str(script.parent), env=env, capture_output=True, text=True,
                       timeout=60)
        deadline = time.time() + timeout_s
        lines: list[str] = []
        while time.time() < deadline:
            lines = [ln for ln in started.read_text().splitlines() if ln.strip()]
            if len(lines) >= len(hosts):
                break
            time.sleep(0.05)
        made = []
        for ln in lines:
            host, _, argv = ln.partition("\t")
            args = shlex.split(argv)
            self.started.append(args)
            kw = counterpart.parse_args(args[1:])      # args[0]: the shipped counterpart.py
            node = counterpart.Node(**kw, host=host or hosts[0], clock=self.clock, push=self.deliver)
            self.nodes[node.id] = node
            made.append(node)
        for node in made:
            node.announce()
        return made


def swarm_job(w: SimpleNamespace) -> dict:
    """The swarm's job in the fake scheduler (the one qsub of a script named hpcb-swm-…)."""
    got = [j for j in w.sched.submitted() if str(j.get("name") or "").startswith("hpcb-swm-")]
    assert len(got) == 1, [j.get("name") for j in w.sched.submitted()]
    return got[0]


def pbs_world(tmp: Path, *, partitions: tuple[PartitionShape, ...] = (CAPACITY, MINQ),
              scheduler_options: str | None = None, launch: str | None = None,
              node_proxy: str | None = None) -> SimpleNamespace:
    """hpc-bridge's own endpoint on a PBS facility (Aurora in small): the login shape real bash, the fake PBS, the
    stubs, a FakeExchange on the app (`app.exchange`) and a FakeClock (`w.clock`). `launch` sets the facility's
    counterpart launcher (O3: "ssh", "srun"; None: the scheduler's default); `node_proxy` the entry's proxy for
    compute-node egress (A8)."""
    sched = FakeSched(tmp / "sched", scheduler="pbs", user="u")
    home = tmp / "home"
    home.mkdir(parents=True, exist_ok=True)
    f = FakeFacility()
    f.workers = 1
    f.profile = SimpleNamespace(scheduler="pbs", scheduler_options=scheduler_options)
    f.partitions = list(partitions)
    f.account_required = False
    f.config_template = lambda profile: ("", {"partition": "capacity"})   # the facility's default queue
    if launch is not None:
        f.swarm_launch = launch
    if node_proxy is not None:
        f.node_proxy = node_proxy
    app = AppCtx(facility=f, profile=Profile())
    app.state.endpoint_id = EID
    app.machine = "aurora-small"
    app.scratch_root = str(tmp / "scratch")
    app.batch_autoloop = False
    w = SimpleNamespace(tmp=tmp, sched=sched, home=home, app=app, stubs=_stubs(tmp), clock=FakeClock())
    w.login = LoginRunner(w)
    w.compute = []

    def factory(eid, user_endpoint_config=None, **_kw):
        if (user_endpoint_config or {}).get("compute"):
            r = _FakeRunner(eid, _Res(0, "", ""))
            w.compute.append(r)
            return r
        return w.login

    app.runner_factory = factory
    w.exchange = FakeExchange(w.clock)
    app.exchange = w.exchange
    return w


def new_server(w: SimpleNamespace) -> SimpleNamespace:
    """Another hpc-bridge server on the same state dir and facility (a later chat, or this one restarted): its own
    session, nothing of the first one's memory; the first server's process is gone. The facility (the scheduler, the
    home, the exchange and its counterparts, the clock) is the same."""
    from hpc_bridge.ledger import Ledger, Owner

    if w.app.ledger is not None:
        w.app.ledger.close()
    f = w.app.facility
    w2 = pbs_world(w.tmp, partitions=tuple(f.partitions), scheduler_options=f.profile.scheduler_options,
                   launch=getattr(f, "swarm_launch", None), node_proxy=getattr(f, "node_proxy", None))
    w2.clock, w2.exchange, w2.compute = w.clock, w.exchange, w.compute
    w2.exchange.clock = w.clock
    w2.app.exchange = w.exchange
    app2 = w2.app
    app2.batch_owner = Owner(host=Owner.here().host, pid=os.getpid() + 100_000)
    app2.ledger = Ledger.open()
    app2.ledger.pid_alive = lambda pid: pid != os.getpid()
    return w2


def counterpart_dir(w: SimpleNamespace) -> Path:
    return w.home / ".hpc-bridge" / "counterpart"


def read_json(p: Path) -> Any:
    return json.loads(p.read_text())

