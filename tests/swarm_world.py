"""The world swarm phase 3's hermetic tests run in (tests/test_swarm_phase3.py, and the harness's in-process cells).

What it is: a facility whose login shape is this machine's bash with a fake PBS (tests/fake_sched.py) on its PATH —
Aurora in small: whole-node queues billed per node-hour, one with a minimum charge — plus three stand-ins for what a
laptop cannot reach:
- `FakeExchange`: the Academy exchange. It hosts REAL counterparts (`hpc_bridge.counterpart.Node`, the shipped file's
  own core) in this process and routes the core's bounded calls to them. Each counterpart pushes one "started" message
  at its start, into the swarm's mailbox its job script names (`new_mailbox()`); the mailboxes live on the exchange,
  so any server's view reads them (`read_started(mailbox, keep)`, each message once, handed to `keep`). A counterpart in `dead` never answers (nor
  sends): a call to it waits out its timeout, then raises TimeoutError. One in `lose_answer` runs the call and the
  answer is lost on the way back (the same wait, then TimeoutError), once. With `deaf` set, hpc-bridge's own listener
  is dead: every call still reaches its counterpart and runs; every answer is lost. A mailbox's read still takes its
  messages (the real one listens on a transport of its own).
  `reconnect()` (hpc-bridge rebuilding its client) is counted in `reconnects`; with `heals_on_reconnect` it ends `deaf`.
  A record's mailbox (a job's, for its steward: hpc_bridge.stewards) holds every event kind a steward sends —
  `started`, `heartbeat`, `exit`, `ending` — posted by a `FakeSteward` (`steward(mailbox, …)`), and `read_events`
  takes them all; `read_fails` makes a read fail (the exchange unreachable), `mailbox_fails` a new mailbox.
- the job's start (`FakeExchange.start`): what PBS does when the swarm's job runs — the fake scheduler marks it running
  (its `stime` the world's clock) and the FROZEN job.sh hpc-bridge submitted runs under bash, with a nodefile,
  `$PBS_JOBID` and the stub launchers on PATH. The stub `ssh` is faithful where it matters on Aurora: the remote
  command runs under `env -i` (a login's environment, none of the job's: no `$PBS_JOBID`), in the home directory, and
  ssh returns only once the remote stdout and stderr close. Each counterpart is a stub `python` (one the stub
  `uv` keeps in the home), which records its host and argv in `~/counterparts.started` and, unless it is the lead, lingers like a
  daemon. So a launch line that single-quotes `$PBS_JOBID`, uses a path relative to the job directory, or leaves the
  counterpart's stdio on the ssh fails here as it would on Aurora. Each recorded argv becomes a `Node`
  (`counterpart.parse_args`, plus counterpart.json's `proxy`).
- a fake clock (`FakeClock`), shared by the counterparts and the core (`_now` of swarm_sched and swarm_nodes, patched
  by the tests).

The login runner also runs a Python function task (`submit_function`), as a Globus Compute task would on the login
node: with HOME pointed at the world's facility home, never the real one. Nothing here reaches a network, Globus,
SSH or a real scheduler.
"""
from __future__ import annotations

import asyncio
import base64
import json
import os
import re
import shlex
import shutil
import subprocess
import time
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from hpc_bridge import counterpart
from hpc_bridge.models import PartitionShape
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from tests.fake_sched import FakeSched
from tests.fakes import FakeFacility
from tests.support import node_home
from tests.support.runners import _DoneFuture, _FakeRunner, _Res

BASH = shutil.which("bash")
EID = "5a1e7c2d-3b4f-4a6e-9c8d-7e6f5a4b3c2d"
# Aurora's `capacity`, in small: whole 4-core nodes billed 1 per node-hour (0.25 per core-hour)
CAPACITY = PartitionShape(name="capacity", kind="whole_node", cores=4, memory_gb=16.0, billing={"cpu": 0.25})
# a queue with a 2-hour minimum charge per job (a catalog fact: PartitionShape.min_charge_h)
MINQ = PartitionShape(name="minq", kind="whole_node", cores=4, memory_gb=16.0, billing={"cpu": 0.25},
                      min_charge_h=2.0)
HOSTS = ("x4102c0s0b0n0", "x4102c0s1b0n0", "x4102c0s2b0n0", "x4102c0s3b0n0")
LINGER_S = 8          # how long a non-lead stub counterpart stays up (a daemon would stay for the job)
START_TIMEOUT_S = 20  # how long the job script may take to start its counterparts (3 × LINGER_S would not fit)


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
        self.sent: list[tuple[Any, tuple]] = []   # each function task's function object and arguments, as sent

    def env(self) -> dict[str, str]:
        w = self.world
        env = w.sched.env()
        env["PATH"] = f"{w.stubs}:{env['PATH']}"
        env.update({"HOME": str(w.home), "TMPDIR": str(w.home), "HPCB_TEST_NOW": str(w.clock.t)})
        return env

    def submit(self, command):
        # what is recorded: the command as sent AND what it decodes to (the session shell sends the agent's command
        # base64-encoded), so a test reads the command that ran — a qdel's id, a lookup's name, a secret it must lack
        inner = [base64.b64decode(m).decode("utf-8", "replace")
                 for m in re.findall(r"printf %s '?([A-Za-z0-9+/=]{8,})'? \| base64", command)]
        self.commands.append("\n".join([command, *inner]))
        p = subprocess.run([BASH, "-c", command], capture_output=True, text=True, env=self.env(), timeout=60)
        fut = _DoneFuture(_Res(p.returncode, p.stdout, p.stderr))
        self.futures.append(fut)
        return fut

    def submit_function(self, fn, *args, **kwargs):
        self.functions.append((getattr(fn, "__name__", str(fn)), args, kwargs))
        self.sent.append((fn, args))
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
# a stub uv: `uv python install …` puts a stub counterpart in the home as a Python uv keeps, and `uv python find …`
# names it — unless ~/.github_needs_proxy exists (a login node with no direct route to where uv gets a Python) and no
# https_proxy is set
@UV_VERSION@printf '%s\n' "uv $*" >> "$HOME/uv.calls"
printf 'https_proxy=%s\n' "${https_proxy:-}" >> "$HOME/uv.env"
kept="$HOME/.local/share/uv/python/bin/python3"
if [ "$1 $2" = "python find" ]; then
  [ -x "$kept" ] && echo "$kept" && exit 0
  echo "error: No interpreter found" >&2; exit 2
fi
if [ "$1 $2" = "python install" ]; then
  if [ -f "$HOME/.github_needs_proxy" ] && [ -z "${https_proxy:-}" ]; then
    echo "error: no route to github.com" >&2; exit 2
  fi
  mkdir -p "${kept%/*}"
  cat > "$kept.new" <<EOF
#!/bin/sh
@CAN_RUN@# the Python the swarm's job starts a counterpart with: record on which host, with what; a counterpart other than
# the lead then stays up, as the real one does for the job's life
shift 2   # node-python's own -I -S
printf '%s\n' "\${HPCB_COUNTERPART_PROXY-not said}" >> "\$HOME/counterparts.way"
printf '%s\n' "\${HPCB_COUNTERPART_IFACE-not said}" >> "\$HOME/counterparts.iface"
printf '%s\t%s\n' "\${HPCB_TEST_HOST:-}" "\$*" >> "\$HOME/counterparts.started"
case " \$* " in *" --lead "*) exit 0;; esac
sleep $LINGER_S
EOF
  chmod 755 "$kept.new" && mv -f "$kept.new" "$kept"
fi
exit 0
"""

_SSH = r"""#!/bin/sh
# a stub ssh: `ssh [-n] [-o opt]… <host> <command…>` runs the command "on" that host as ssh does: in a login's
# environment (env -i: none of the job's variables), in the home directory, under the user's login shell
# ($HPCB_TEST_LOGIN_SHELL: sh unless a test says csh), reading stdin to the end unless given -n, and returning only once
# the remote stdout and stderr close (so a counterpart left on them holds the job script)
printf '%s\n' "ssh $*" >> "$HOME/launch.calls"
case " $* " in *" -n "*) ;; *) cat > /dev/null;; esac
while [ $# -gt 0 ]; do case "$1" in -o) shift 2;; -*) shift;; *) break;; esac; done
h="$1"; shift
cd "$HOME" && env -i HOME="$HOME" USER="${USER:-u}" PATH=/usr/bin:/bin HPCB_TEST_HOST="$h" \
  "${HPCB_TEST_LOGIN_SHELL:-sh}" -c "$*" 2>&1 | cat
"""

_SRUN = r"""#!/bin/sh
# a stub srun: `srun … --nodelist=<host> … <program> <args>` runs the program "on" that host (srun passes the job's
# environment on, as --export=ALL does)
printf '%s\n' "srun $*" >> "$HOME/launch.calls"
h=""; while [ $# -gt 0 ]; do case "$1" in --nodelist=*|-w*) h="${1#*=}"; h="${h#-w}"; shift;; -*) shift;; *) break;; esac
done
HPCB_TEST_HOST="$h"; export HPCB_TEST_HOST
exec "$@"
"""

_FLOCK = r"""#!/bin/sh
# a stub flock (util-linux's, on a Linux login node): records that it was asked for the lock, and holds it at once
printf '%s\n' "flock $*" >> "$HOME/flock.calls"
exit 0
"""

_SCONTROL = r"""#!/bin/sh
# `scontrol show hostnames <list>` for a list with no brackets, one host a line; anything else is the fake Slurm's own
[ "$1 $2" = "show hostnames" ] || exec "@SCHED_BIN@/scontrol" "$@"
printf '%s\n' "$3" | tr , '\n'
"""

_MPIEXEC = r"""#!/bin/sh
printf '%s\n' "mpiexec $*" >> "$HOME/launch.calls"
exit 99
"""


def _stubs(root: Path) -> Path:
    d = root / "stubs"
    d.mkdir(parents=True, exist_ok=True)
    uv = _UV.replace("$LINGER_S", str(LINGER_S)).replace("@UV_VERSION@", node_home.UV_VERSION)
    uv = uv.replace("@CAN_RUN@", node_home.CAN_RUN.replace("$", "\\$"))   # (inside the here-document)
    for name, text in (("uv", uv), ("ssh", _SSH), ("srun", _SRUN), ("mpiexec", _MPIEXEC), ("flock", _FLOCK)):
        p = d / name
        p.write_text(text)
        p.chmod(0o755)
    return d


def blind_to_strangers(node: counterpart.Node) -> counterpart.Node:
    """A process of this machine that `node` may not read (one just starting, on Linux: another test's) is none of its
    job's. A node on its own keeps its job for such a one, as it may be a command's (`Node._idle`): here it would only
    make a test's idle time run again."""
    def read(path: str) -> bytes:
        try:
            return counterpart.read_environ(path)
        except PermissionError:
            return b""

    node.read_environ = read
    return node


# ---- the exchange --------------------------------------------------------------------------------------------------

class FakeExchange:
    """The Academy exchange, as the core uses it (hpc_bridge.exchange.Exchange): `url`; `adopt_token(tok, …)` (the
    swarm's token, from the user's sign-in, recorded in `adopted`: the counterparts' 0600 file holds the same);
    `call(counterpart, action, args, timeout=…)` (bounded: a counterpart in `dead`, or none, answers nothing — the call
    waits out `timeout` and raises TimeoutError; one in `lose_answer` runs the call, then the same). `calls` records
    every call. A server holds a `view()` of it, as a process holds its own exchange client."""

    url = "https://exchange.example.invalid/v1"

    def __init__(self, clock: FakeClock) -> None:
        self.clock = clock
        self.nodes: dict[str, Any] = {}
        self.dead: set[str] = set()
        self.lose_answer: set[str] = set()
        self.deaf = False
        self.heals_on_reconnect = False
        self.reconnects = 0
        self.calls: list[tuple[str, str, dict]] = []
        self.boxes: dict[str, list[dict]] = {}   # the swarms' mailboxes, on the exchange: what waits in each
        self.ended: list[str] = []               # the mailboxes hpc-bridge terminated (`end_mailbox`)
        self.end_fails: str | None = None        # set: `end_mailbox` fails with it (the exchange unreachable)
        self.adopted: list[str] = []    # the tokens hpc-bridge's own client was told to use (adopt_token)
        self.read_fails: str | None = None      # set: `read_events` fails with it (the exchange unreachable)
        self.mailbox_fails: str | None = None   # set: `new_mailbox` fails with it
        self.reads: list[str] = []              # each mailbox `read_events` read, in order
        self.box_kinds: dict[str, str] = {}     # each mailbox's kind, as `new_mailbox` was told it
        self.stewards: dict[str, Any] = {}      # the stewards up and answering calls (FakeSteward), by agent id
        self.hangs: set[str] = set()            # agents whose call never returns (whatever the timeout said)
        self.started: list[list[str]] = []
        self._sched: Any = None
        self._reaped: set[str] = set()

    def new_mailbox(self, kind: str = "swarm") -> str:
        if self.mailbox_fails:
            raise ConnectionError(self.mailbox_fails)
        box = str(uuid.uuid4())
        self.boxes[box] = []
        self.box_kinds[box] = kind   # the registration's name on the real exchange: hpcb-<kind>-…
        return box

    async def read_events(self, mailbox: str, keep, *, budget_s: float) -> None:
        """Every event waiting in `mailbox`, each taken off and handed to `keep` at once (as the real read: a transport
        of its own, so `deaf` does not stop it); `read_fails` makes the read fail before it takes anything. A mailbox
        `end_mailbox` terminated raises Academy's own AgentTerminatedError, as the hosted exchange does
        (tests/test_exchange_cut.py's server, probed in review round 2)."""
        self.reads.append(mailbox)
        if self.read_fails:
            raise ConnectionError(self.read_fails)
        if mailbox in self.ended:
            from academy.exception import AgentTerminatedError
            from academy.identifier import AgentId

            raise AgentTerminatedError(AgentId(uid=uuid.UUID(mailbox), name=None, role="agent"))
        while self.boxes.get(mailbox):
            keep(self.boxes[mailbox].pop(0))

    def post(self, mailbox: str, event: Any) -> None:
        """A message sent into `mailbox` (a steward's `push_event`; or anything else a sender put there): it waits
        there until read."""
        self.boxes.setdefault(mailbox, []).append(dict(event) if isinstance(event, dict) else event)

    def steward(self, mailbox: str, **identity: Any) -> FakeSteward:
        """A steward of the record whose mailbox is `mailbox` (its identity: `host`, `job`, `scheduler`, `record`,
        `end_time`), posting its events through this exchange."""
        return FakeSteward(self, mailbox, **identity)

    async def read_started(self, mailbox: str, keep) -> None:
        # deaf or not: the real read listens on a transport of its own, not hpc-bridge's dead listener
        # (tests/test_exchange_cut.py pins it against Academy's own server)
        while self.boxes.get(mailbox):
            keep(self.boxes[mailbox].pop(0))   # read: off the exchange, handed over at once

    async def end_mailbox(self, mailbox: str) -> None:
        if self.end_fails:
            raise ConnectionError(self.end_fails)
        self.boxes.pop(mailbox, None)
        self.ended.append(mailbox)

    async def call(self, counterpart: str, action: str, args: dict, *, timeout: float = 10.0) -> dict:
        self.calls.append((counterpart, action, dict(args)))
        if counterpart in self.hangs:
            await asyncio.sleep(3600)
        if counterpart in self.stewards and counterpart not in self.dead:
            return self.stewards[counterpart].act(action, dict(args))
        if counterpart in self.dead or counterpart not in self.nodes:
            await asyncio.sleep(timeout)
            raise TimeoutError(f"no answer from {counterpart} within {timeout:g} s")
        got = self.nodes[counterpart].act(action, dict(args))
        self._reap()
        if counterpart in self.lose_answer or self.deaf:
            self.lose_answer.discard(counterpart)
            await asyncio.sleep(timeout)
            raise TimeoutError(f"no answer from {counterpart} within {timeout:g} s (it ran; the answer was lost)")
        return got

    def reconnect(self, at: float | None = None) -> None:
        """hpc-bridge rebuilt its client (a new listener): counted once per look (`at`, as the real one); it hears again
        when `heals_on_reconnect`."""
        if at is not None and at == getattr(self, "_rebuilt_at", None):
            return
        self._rebuilt_at = at
        self.reconnects += 1
        if self.heals_on_reconnect:
            self.deaf = False

    def adopt_token(self, tok: str, expires_at: float | None = None, *, force: bool = False) -> None:
        """hpc-bridge's own calls switch to `tok` (a swarm's, from the user's confirmation): recorded."""
        self.adopted.append(tok)

    async def close(self) -> None:
        """hpc-bridge's server is going: the exchange itself stays."""

    def view(self) -> _ProcessClient:
        """One server process's client of this exchange."""
        return _ProcessClient(self)

    def by_node(self, i: int) -> Any:
        return next(n for n in self.nodes.values() if n.node == i)

    def tick(self) -> None:
        """Each counterpart's own timer runs (the deadline, the dead-man switch)."""
        for n in list(self.nodes.values()):
            n.tick()
        self._reap()

    def _reap(self) -> None:
        """A lead counterpart that stopped has exited: job.sh then exits, and PBS ends the job (COMPLETED)."""
        for n in list(self.nodes.values()):
            if n.lead and n.stopped and n.native not in self._reaped and self._sched is not None:
                self._reaped.add(n.native)
                try:
                    if self._sched.job(n.native)["state"] in ("RUNNING", "PENDING"):
                        self._sched.set(n.native, state="COMPLETED", end_time=self.clock.t)
                except KeyError:
                    pass

    def start(self, w: SimpleNamespace, *, hosts: tuple[str, ...] = HOSTS, native: str | None = None,
              skip: tuple[int, ...] = ()) -> list[Any]:
        """PBS (or Slurm) runs the swarm's job, or the scheduler's job `native`: marks it running (stime: the world's
        clock), runs its frozen job.sh under bash (the job's nodefile, its $PBS_JOBID, the stub launchers), waits for
        one counterpart per host, and makes each a live `Node` here — except the nodes in `skip`, whose counterparts
        never come up."""

        self._sched = w.sched
        job = swarm_job(w) if native is None else w.sched.job(native)
        jid = str(job["id"])
        w.sched.set(jid, state="RUNNING", reason="", start_time=self.clock.t)
        nodefile = w.tmp / f"nodefile.{jid}"
        nodefile.write_text("".join(f"{h}\n" for h in hosts) + f"{hosts[0]}\n")   # PBS may list a host twice
        started = w.home / "counterparts.started"
        before = len(started.read_text().splitlines()) if started.exists() else 0
        env = {**w.login.env(), **({"SLURM_JOB_ID": jid, "SLURM_JOB_NODELIST": ",".join(hosts)}
                                   if w.sched.load()["scheduler"] == "slurm" else
                                   {"PBS_JOBID": f"{jid}.pbsserver", "PBS_NODEFILE": str(nodefile)})}
        if getattr(w, "login_shell", None):
            env["HPCB_TEST_LOGIN_SHELL"] = w.login_shell
        script = Path(job["script_path"])
        subprocess.run([BASH, str(script)], cwd=str(script.parent), env=env, capture_output=True, text=True,
                       timeout=START_TIMEOUT_S)
        lines: list[str] = []
        end = time.time() + 10
        while time.time() < end:
            lines = [ln for ln in started.read_text().splitlines()[before:] if ln.strip()] if started.exists() else []
            if len(lines) >= len(hosts):
                break
            time.sleep(0.05)
        cfg = json.loads((w.home / ".hpc-bridge" / "counterpart" / "counterpart.json").read_text())
        made = []
        for ln in lines:
            host, _, argv = ln.partition("\t")
            args = [a for a in shlex.split(argv) if a != "-E"]   # the interpreter's own (`node_job.body`)
            self.started.append(args)
            kw = counterpart.parse_args(args[1:])      # args[0]: the shipped counterpart.py
            if kw["node"] in skip:
                continue
            node = blind_to_strangers(
                counterpart.Node(**kw, host=host or hosts[0], clock=self.clock, proxy=cfg.get("proxy")))
            self.nodes[node.id] = node
            made.append(node)
        for node in made:
            node.announce()
            if node.mailbox:   # its one message, through the exchange (main() sends it after announce)
                self.boxes.setdefault(node.mailbox, []).append(node.started())
        self._reap()
        return made


class FakeSteward:
    """A job's steward as the exchange sees it (vault `Planned/Stewards.md` §3): each event one v1 JSON object with its
    `agent`, a `seq` (1 for `started`, then +1 each), its own clock `t` (the world's clock unless given) and its job's
    identity, posted into the record's mailbox. `again(ev)` posts an event once more (a resend after a lost
    acknowledgement: the same seq). Once started it answers calls (`act`: its `status()` is a dict with its `host`)
    unless made `answers=False` — or put in the exchange's `dead` (no answer within the timeout) or `hangs` (none
    ever)."""

    def __init__(self, hub: FakeExchange, mailbox: str, *, host: str = "a001", job: str = "1001",
                 scheduler: str = "slurm", record: str = "job-000000000000", end_time: float | None = None,
                 answers: bool = True) -> None:
        self.hub, self.mailbox = hub, mailbox
        self.agent = str(uuid.uuid4())
        self.seq = 0
        self.identity = {"record": record, "scheduler": scheduler, "job": job, "task": None, "host": host}
        self.end_time = end_time
        self.sent: list[dict] = []
        self.answers = answers
        self.asked: list[tuple[str, dict]] = []

    def _send(self, kind: str, t: float | None, **fields: Any) -> dict:
        self.seq += 1
        ev = {"v": 1, "kind": kind, "agent": self.agent, "seq": self.seq,
              "t": self.hub.clock.t if t is None else t, **self.identity, **fields}
        self.hub.post(self.mailbox, ev)
        self.sent.append(ev)
        return ev

    def started(self, t: float | None = None) -> dict:
        if self.answers:
            self.hub.stewards[self.agent] = self
        return self._send("started", t, end_time=self.end_time,
                          timings={"t0": 0.0, "t_proc": 0.05, "t_imported": 0.1, "t_registered": 0.2, "t_running": 0.25})

    def act(self, action: str, args: dict) -> dict:
        """An action through its one `call`: `status()` answers its identity and clock; anything else is refused."""
        self.asked.append((action, args))
        if action != "status":
            return {"refused": "no action"}
        return {**self.identity, "seq": self.seq, "t": self.hub.clock.t}

    def heartbeat(self, t: float | None = None) -> dict:
        return self._send("heartbeat", t)

    def exit(self, rc: int | None, t: float | None = None) -> dict:
        return self._send("exit", t, rc=rc)

    def ending(self, reason: str, t: float | None = None) -> dict:
        return self._send("ending", t, reason=reason, signal="TERM", t_signal=self.hub.clock.t if t is None else t)

    def again(self, ev: dict) -> None:
        self.hub.post(self.mailbox, ev)


class _ProcessClient:
    """A server process's client of the FakeExchange: the calls are the exchange's; the token it was told to use is its
    own (`token_held`), and recorded on the exchange (`adopted`)."""

    def __init__(self, hub: FakeExchange) -> None:
        self.hub = hub
        self.url = hub.url
        self._held: tuple[bool, float | None] = (False, None)

    def adopt_token(self, tok: str, expires_at: float | None = None, *, force: bool = False) -> None:
        held, until = self._held
        if held and until is not None and expires_at is not None and not force \
                and until > time.time() and until >= expires_at:
            return   # the longer one stays, as the real one's does
        self._held = (bool(tok), expires_at)
        self.hub.adopt_token(tok, expires_at)

    async def close(self) -> None:
        pass

    def token_held(self) -> tuple[bool, float | None]:
        return self._held

    def reconnect(self, at: float | None = None) -> None:
        self.hub.reconnect(at)

    async def call(self, counterpart: str, action: str, args: dict, *, timeout: float = 10.0) -> dict:
        return await self.hub.call(counterpart, action, args, timeout=timeout)

    def new_mailbox(self, kind: str = "swarm") -> str:
        return self.hub.new_mailbox(kind)

    async def read_started(self, mailbox: str, keep) -> None:
        await self.hub.read_started(mailbox, keep)

    async def read_events(self, mailbox: str, keep, *, budget_s: float) -> None:
        await self.hub.read_events(mailbox, keep, budget_s=budget_s)

    async def end_mailbox(self, mailbox: str) -> None:
        await self.hub.end_mailbox(mailbox)


def swarm_job(w: SimpleNamespace) -> dict:
    """The swarm's job in the fake scheduler (the one qsub of a script named hpcb-swm-…)."""
    got = [j for j in w.sched.submitted() if str(j.get("name") or "").startswith("hpcb-swm-")]
    assert len(got) == 1, [j.get("name") for j in w.sched.submitted()]
    return got[0]


def pbs_world(tmp: Path, *, partitions: tuple[PartitionShape, ...] = (CAPACITY, MINQ),
              scheduler_options: str | None = None, launch: str | None = None,
              node_proxy: str | None = None, exchange: FakeExchange | None = None,
              clock: FakeClock | None = None) -> SimpleNamespace:
    """hpc-bridge's own endpoint on a PBS facility (Aurora in small): the login shape real bash, the fake PBS, the
    stubs, a FakeExchange on the app (`app.exchange`) and a FakeClock (`w.clock`). `launch` sets the facility's
    counterpart launcher (O3: "ssh", "srun"; None: the scheduler's default); `node_proxy` the entry's proxy for
    compute-node egress (A8)."""
    sched = FakeSched(tmp / "sched", scheduler="pbs", user="u")
    home = tmp / "home"
    home.mkdir(parents=True, exist_ok=True)
    f = FakeFacility()
    f.workers = 1
    # the machine profile, as a facility's details or its catalog entry make it (`node_proxy`: its one way in)
    f.profile = SimpleNamespace(scheduler="pbs", scheduler_options=scheduler_options, node_proxy=node_proxy)
    f.partitions = list(partitions)
    f.account_required = False
    f.config_template = lambda profile: ("", {"partition": "capacity"})   # the facility's default queue
    if launch is not None:
        f.swarm_launch = launch
    app = AppCtx(facility=f, profile=Profile())
    app.state.endpoint_id = EID
    app.machine = "aurora-small"
    app.scratch_root = str(tmp / "scratch")
    app.batch_autoloop = False
    clock = clock or FakeClock()
    w = SimpleNamespace(tmp=tmp, sched=sched, home=home, app=app, stubs=_stubs(tmp), clock=clock)
    w.login = LoginRunner(w)
    w.compute = []

    def factory(eid, user_endpoint_config=None, **_kw):
        if (user_endpoint_config or {}).get("compute"):
            r = _FakeRunner(eid, _Res(0, "", ""))
            w.compute.append(r)
            return r
        return w.login

    app.runner_factory = factory
    w.exchange = exchange or FakeExchange(clock)
    app.exchange = w.exchange.view()      # this server process's own client
    return w


def slurm_world(tmp: Path, **kw: Any) -> SimpleNamespace:
    """`pbs_world` on a Slurm facility: the same queues, home, exchange and clock, its own fake Slurm on the PATH."""
    w = pbs_world(tmp, **kw)
    w.sched = FakeSched(tmp / "slurm", scheduler="slurm", user="u")
    w.app.facility.profile.scheduler = "slurm"
    slurm_stub(w)
    return w


def slurm_stub(w: SimpleNamespace) -> None:
    """The one Slurm command the node program's start asks that the fake Slurm does not answer: `scontrol`."""
    p = w.stubs / "scontrol"
    p.write_text(_SCONTROL.replace("@SCHED_BIN@", str(w.sched.bin)))
    p.chmod(0o755)


def new_server(w: SimpleNamespace, *, first_gone: bool = True) -> SimpleNamespace:
    """Another hpc-bridge server on the same state dir and facility (a later chat, or another harness process): its
    own session, nothing of the first one's memory. The facility (the scheduler, the home, the exchange and its
    counterparts, the clock) is the same. `first_gone`: the first server's process is gone (its pid reads dead here);
    else it is alive."""
    from hpc_bridge.ledger import Ledger, Owner

    if w.app.ledger is not None:
        w.app.ledger.close()
        w.app.ledger = None
    f = w.app.facility
    w2 = pbs_world(w.tmp, partitions=tuple(f.partitions), scheduler_options=f.profile.scheduler_options,
                   launch=getattr(f, "swarm_launch", None), node_proxy=f.profile.node_proxy,
                   exchange=w.exchange, clock=w.clock)
    w2.compute = w.compute
    app2 = w2.app
    app2.batch_owner = Owner(host=Owner.here().host, pid=os.getpid() + 100_000)
    app2.ledger = Ledger.open()
    if first_gone:
        app2.ledger.pid_alive = lambda pid: pid != os.getpid()
    return w2


def counterpart_dir(w: SimpleNamespace) -> Path:
    return w.home / ".hpc-bridge" / "counterpart"


def read_json(p: Path) -> Any:
    return json.loads(p.read_text())
