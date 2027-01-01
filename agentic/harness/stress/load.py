"""One stress run: the agents, what each does, what is done to them, and what must hold all the while.

Two sibling swarms, A and B, of one coordinator, and a swarm X of another user's conversation. A and B each have a lead
that holds a token, and half of the workers, each with a token and a shim of its own. While they work:
- the first share of some nodes goes from hand to hand (`_cycle`), and the shares beside it must not notice;
- workers and leads try what they may not (`attacks`), and nobody gets anything done that way;
- each lead is replaced once, and the one before it keeps trying;
- half-way, the daemon is killed (`_kill`): every client's server is gone at once, and the next client starts another.

Everything an agent does is drawn from the run's seed, and every agent makes a fixed number of calls. What goes wrong is
kept as a sentence (`Run.wrong`); a run with none passed."""
from __future__ import annotations

import asyncio
import json
import os
import random
import re
import signal
import time
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import Any

import psutil

from agentic.harness.stress import attacks
from agentic.harness.stress.attacks import AGENT, ROOT, Attack, Target
from agentic.harness.stress.client import Answer, Client, Gone, Timed
from agentic.harness.stress.world import World

SLICES = 4             # the shares each node is cut into
AT_ONCE = 12           # the programs started side by side while the agents connect
PAGE = 50              # the most services in one answer (hpc_bridge.services.LIMIT_MAX)
SETUP_S = 180.0        # the longest any one step of the preparation may take
TTL_S = 5.0            # a token that is to run out is good for this long: a client has to connect with it first
TICKER = Path(__file__).resolve().parent / "ticker.py"


@dataclass(frozen=True)
class Plan:
    """How big a run is. `calls`: how many each worker makes, one after another, about `think_s` apart; half of them
    before the daemon is killed. `victims`: the nodes of A, and of B, whose first share goes from hand to hand,
    `cycles` times each. `sweeps`: how often each attacker goes through everything it may not do."""

    workers: int = 20
    calls: int = 16
    think_s: float = 0.5
    victims: int = 1
    cycles: int = 6
    sweeps: int = 2
    seed: int = 1


@dataclass
class Agent:
    name: str
    role: str                                  # coordinator | swarm_lead | worker
    meta: dict[str, str] | None = None         # what its harness says of it in each call; an agent with a token: none
    token: str = ""
    client: Client | None = None
    up: asyncio.Event = field(default_factory=asyncio.Event)   # it has a server


@dataclass
class Worker(Agent):
    handle: str = ""
    node: int = 0
    slice: int = 0
    task: str = ""             # its long command


@dataclass
class Swarm:
    letter: str
    coordinator: Agent
    id: str = ""
    job: str = ""
    nodes: int = 0
    lead: Agent | None = None
    before: list[Agent] = field(default_factory=list)    # its leads that are no more
    workers: list[Worker] = field(default_factory=list)
    victims: set[int] = field(default_factory=set)       # the nodes whose first share goes round

    def services(self) -> set[str]:
        return {service(w) for w in self.workers}

    def target(self, of: Worker) -> Target:
        """What another agent of the run may go for: the swarm, and a worker of it that is not `of`."""
        other = next(w for w in self.workers if w is not of) if len(self.workers) > 1 else self.workers[0]
        assert self.coordinator.meta is not None
        return Target(self.id, self.job, self.coordinator.meta, other.handle, other.task)


def service(w: Agent) -> str:
    return f"svc-{w.name}"


class Run:
    def __init__(self, w: World, plan: Plan, say: Callable[[str], None] = lambda _text: None) -> None:
        self.w, self.plan, self._say = w, plan, say
        self.times: list[Timed] = []
        self.count: Counter[str] = Counter()
        self.wrong: list[str] = []
        self.took: dict[str, float] = {}         # the run's own durations, in seconds
        self.cycle_ms: list[float] = []          # a share given back, until its next holder has it
        self.gaps: list[float] = []              # the longest each worker's long command stood still
        self.attacks_seen: Counter[str] = Counter()   # how often each was made
        self.given_back: dict[str, float] = {}   # each service whose holder gave its share back, and when
        me = Agent("conv-coordinator", "coordinator", {AGENT: "conv-coordinator", ROOT: "conv-coordinator"})
        them = Agent("conv-stranger", "coordinator", {AGENT: "conv-stranger", ROOT: "conv-stranger"})
        self.a, self.b, self.x = Swarm("a", me), Swarm("b", me), Swarm("x", them)
        self._start = asyncio.Semaphore(AT_ONCE)
        self.killed_at = 0.0
        self._killed_clients: set[Client] = set()   # those the kill cut off, each of an agent that then gets another
        self.load_began = self.load_ended = 0.0
        self._done = 0
        self._half = asyncio.Event()
        self._steady = asyncio.Lock()   # a lead is not replaced while the daemon is being killed, nor the other way round

    @property
    def swarms(self) -> tuple[Swarm, Swarm, Swarm]:
        return self.a, self.b, self.x

    def fault(self, text: str) -> None:
        self.count["faults"] += 1
        if len(self.wrong) < 200:
            self.wrong.append(text[:600])

    # ---- the run -----------------------------------------------------------------------------------------------------

    async def go(self) -> None:
        began = time.time()
        await self._prepare()
        self.took["prepare"] = time.time() - began
        self._say(f"{len(self._workers())} workers on {sum(s.nodes for s in self.swarms)} nodes work")
        self.load_began = time.time()
        try:
            await self._load()
        finally:   # (a run that stops in the middle still says what it measured)
            self.load_ended = time.time()
        await self._nothing_moved()
        await self._finish()

    async def _load(self) -> None:
        async with asyncio.TaskGroup() as tg:
            tg.create_task(self._kill())
            for s in (self.a, self.b):
                sibling = self.b if s is self.a else self.a
                for w in s.workers:
                    tg.create_task(self._work(w, s, sibling))
                for node in s.victims:
                    tg.create_task(self._cycle(s, node))
                tg.create_task(self._lead(s, sibling))
                attackers = [s.workers[0], s.workers[-1]]
                for w in attackers:
                    tg.create_task(self._attack(w, attacks.by_worker(s.target(w), sibling.target(w), self.x.target(w))))
            tg.create_task(self._coordinate())
            tg.create_task(self._knock())

    def _workers(self) -> list[Worker]:
        return [w for s in self.swarms for w in s.workers]

    def _everything(self) -> int:
        """How many calls the workers there are make in all. (The unrelated swarm's one makes none.)"""
        return self.plan.calls * (len(self.a.workers) + len(self.b.workers))

    # ---- one call ----------------------------------------------------------------------------------------------------

    async def ask(self, who: Agent, tool: str, *, meta: dict[str, str] | None = None, timed: bool = True,
                  **arguments: Any) -> Answer:
        """A call of `who`'s. One that the kill cut off is made again once `who` has another server. A server lost in
        any other way, the next daemon among them, is a fault and ends the run."""
        while True:
            await who.up.wait()
            client = who.client
            assert client is not None
            try:
                got = await client.call(tool, meta or who.meta, timed=timed, **arguments)
            except Gone as exc:
                if client not in self._killed_clients:
                    self.fault(f"{who.name} lost its server, and nobody had killed it: {exc}")
                    raise
                self.count["calls the kill cut off"] += 1
                continue
            if "database is locked" in got.error or "ledger is busy" in f"{got.error}{got['notice']}":
                self.count["answers that said the ledger was locked"] += 1
            return got

    async def _connect(self, who: Agent, s: Swarm | None = None) -> None:
        """Give `who` a shim of its own; where it is an agent of `s` with a token, one minted now."""
        async with self._start:
            own = {}
            if s is not None:
                who.token = own["HPC_BRIDGE_DAEMON_TOKEN"] = await self._mint(who, s)
            who.client = await Client.start(self.w, who.role, self.times, **own)
        who.up.set()

    async def _mint(self, who: Agent, s: Swarm, *more: str) -> str:
        return await self.w.hpc_bridge("daemon", "mint-token", "--role", who.role, "--swarm", s.id, "--agent", who.name,
                                       *more)

    # ---- before ------------------------------------------------------------------------------------------------------

    async def _prepare(self) -> None:
        half = self.plan.workers // 2
        nodes = -(-(half + self.plan.victims) // SLICES)
        for s, n in ((self.a, nodes), (self.b, nodes), (self.x, 1)):
            s.nodes = n
        await asyncio.gather(*(self._connect(who) for who in (self.a.coordinator, self.x.coordinator)))
        await asyncio.gather(*map(self._open, self.swarms))
        self._say("the swarms are open")
        await asyncio.gather(*(self._name_lead(s, 1) for s in (self.a, self.b)))
        await asyncio.gather(*map(self._give_out, self.swarms))
        await asyncio.gather(*(self._begin(w, s) for s in self.swarms for w in s.workers))
        await asyncio.gather(*map(self._advertised, self.swarms))

    async def _open(self, s: Swarm) -> None:
        who = s.coordinator   # (its request for the same terms twice would be one swarm: B's walltime is another)
        asked = await self.ask(who, "open_swarm", agents=s.nodes * SLICES, queue="capacity", slices_per_node=SLICES,
                               walltime="01:10:00" if s is self.b else "01:00:00")
        s.id = str((asked["swarm"] or {}).get("swarm_id"))
        await self.w.hpc_bridge(s.id, module="agentic.harness.stress.standin")
        got = await self.ask(who, "open_swarm", swarm_id=s.id)
        if got["phase"] != "open":
            raise RuntimeError(f"swarm {s.letter} did not open: {got}")

        async def ready() -> bool:
            return bool((await self._status(s))["ready"] == s.nodes * SLICES)

        await self._until(ready, f"every node of swarm {s.letter} is ready")
        s.job = (await self._status(s))["jobs"][0]["job_id"]

    async def _status(self, s: Swarm) -> dict[str, Any]:
        got = await self.ask(s.coordinator, "status", id=s.id)
        if not got["swarm"]:
            raise RuntimeError(f"no status of swarm {s.letter}: {got}")
        status: dict[str, Any] = got["swarm"]
        return status

    async def _until(self, true: Callable[[], Awaitable[bool]], what: str) -> None:
        end = time.monotonic() + SETUP_S
        while not await true():
            if time.monotonic() > end:
                raise RuntimeError(f"not within {SETUP_S:.0f} s: {what}")
            await asyncio.sleep(0.3)

    async def _name_lead(self, s: Swarm, n: int) -> None:
        """The coordinator names a lead, and a new agent takes the role with a token."""
        lead = Agent(f"lead-{s.letter}{n}", "swarm_lead")
        got = await self.ask(s.coordinator, "open_swarm", swarm_id=s.id, delegate=lead.name)
        if got["phase"] != "open":
            raise RuntimeError(f"no lead of swarm {s.letter} was named: {got}")
        await self._connect(lead, s)
        s.lead = lead

    async def _give_out(self, s: Swarm) -> None:
        """Every share of the swarm to an agent by name, then the first of each victim node taken back: those alone are
        free, and go round."""
        lead = s.lead or s.coordinator
        given = []
        for i in range(s.nodes * SLICES if s is not self.x else 1):
            name = f"{s.letter}-{i:03}"
            got = await self.ask(lead, "assign_node", swarm_id=s.id, worker=name)
            if got["phase"] != "assigned":
                raise RuntimeError(f"no share for {name}: {got}")
            given.append(Worker(name, "worker", handle=got["handle"], node=got["node"]["node"],
                                slice=got["node"].get("slice") or 0))
        first = sorted((w for w in given if w.slice == 0), key=lambda w: w.node)
        victims = first[:self.plan.victims] if s is not self.x else []
        want = self.plan.workers // 2 if s is not self.x else 1
        s.victims = {w.node for w in victims}
        s.workers = [w for w in given if w not in victims][:want]   # (the rest hold their shares, and do nothing)
        for w in victims:
            await self.ask(lead, "cancel", id=w.handle, mode="abort")

    async def _begin(self, w: Worker, s: Swarm) -> None:
        """The worker connects, and starts the command that runs for as long as the run does."""
        await self._connect(w, s)
        got = await self.ask(w, "run_shell", node=w.handle, session_id="long", wait_s=0, timed=False,
                             command=f"{self.w.python} -I -S {TICKER} {service(w)} {self.w.root / 'stop'}")
        if got["phase"] != "running":
            raise RuntimeError(f"{w.name}'s long command did not start: {got}")
        w.task = got["task_id"]

    async def _advertised(self, s: Swarm) -> None:
        async def all_there() -> bool:
            return s.services() <= {str(x["name"]) for x in await self._services(s.coordinator, s)}

        await self._until(all_there, f"every service of swarm {s.letter} is advertised")

    # ---- what an agent does ------------------------------------------------------------------------------------------

    def _pause(self, rng: random.Random, of: float = 1.0) -> Awaitable[None]:
        return asyncio.sleep(of * self.plan.think_s * rng.uniform(0.5, 1.5))

    async def _work(self, w: Worker, s: Swarm, sibling: Swarm) -> None:
        """A worker's calls: most run a command on its share, and the answer must be that command's own."""
        rng = random.Random(f"{self.plan.seed}:{w.name}")
        await asyncio.sleep(rng.uniform(0, self.plan.think_s))   # (they do not all begin at once)
        for i in range(self.plan.calls):
            what = rng.choices(("run", "poll", "status", "services", "telemetry"), (60, 15, 10, 10, 5))[0]
            match what:
                case "run":
                    said = f"{w.name}/{i}/{rng.getrandbits(32):08x}"
                    got = await self.ask(w, "run_shell", node=w.handle, command=f"echo {said}")
                    ok = got["phase"] == "complete" and got["exit_code"] == 0 and got["stdout"].strip() == said
                case "poll":
                    got = await self.ask(w, "poll_task", task_id=w.task)
                    ok = got["phase"] == "running"
                case "status":
                    got = await self.ask(w, "status", id=s.id)
                    seen = [n["handle"] for n in (got["swarm"] or {}).get("nodes", ())]
                    ok = seen == [w.handle]   # its own, and nobody else's
                case "services":
                    got, ok = Answer({}, ""), True
                    await self._discover(w, sibling)
                case _:
                    got = await self.ask(w, "node_telemetry", id=s.id)
                    ok = got["phase"] in ("shown", "empty")
            self.count["worker calls"] += 1
            if not ok:
                self.fault(f"{w.name} (node {w.node}, share {w.slice}): {what}: {got}")
                if w.node in s.victims:
                    self.count["disruptions beside a cycled share"] += 1
            self._done += 1
            if self._done * 2 >= self._everything():
                self._half.set()
            await self._pause(rng)

    async def _services(self, who: Agent, of: Swarm) -> list[dict[str, Any]]:
        """Every service of swarm `of` that `who` is shown, page by page."""
        out: list[dict[str, Any]] = []
        while True:
            got = await self.ask(who, "status", id=of.id, detail="services", offset=len(out))
            if got.error or got["phase"] == "refused":
                self.fault(f"{who.name} asked for the services of swarm {of.letter}: {got}")
            out += got["services"] or []
            if got["next_offset"] is None:
                return out

    async def _discover(self, who: Agent, of: Swarm) -> None:
        """`who` looks for the services of a sibling swarm: all of its workers' are there, none of anyone else's, and
        none of a share that was given back before it asked."""
        asked, listed = time.time(), await self._services(who, of)
        self.count["discoveries"] += 1
        if len(listed) >= PAGE and of.services() - {str(x["name"]) for x in listed}:
            # pages go by position: a share that changed hands between two of them moved the rest of the list
            self.count["lists that moved between pages"] += 1
            asked, listed = time.time(), await self._services(who, of)
        there = {str(x["name"]) for x in listed}
        if missing := of.services() - there:
            self.count["discoveries that missed a service"] += 1
            self.fault(f"{who.name} did not see {len(missing)} services of swarm {of.letter}: {sorted(missing)[:3]}")
        if strange := {n for n in there if not re.match(rf"(svc|round)-{of.letter}-", n)}:
            self.fault(f"{who.name} saw services in swarm {of.letter} that are not its own: {sorted(strange)[:3]}")
        if stale := {n for n in there if self.given_back.get(n, asked) < asked}:
            self.count["stale services seen"] += len(stale)
            self.fault(f"{who.name} saw services of shares given back: "
                       f"{ {n: round(asked - self.given_back[n], 2) for n in stale} }")

    async def _lead(self, s: Swarm, sibling: Swarm) -> None:
        """A lead looks after its swarm, and tries what it may not. Then it is replaced, and the next one does the same."""
        for more in (True, False):
            lead, worker = s.lead, s.workers[0]
            assert lead is not None
            await self._attack(lead, attacks.by_lead(s.target(worker), sibling.target(worker), self.x.target(worker)),
                               between=partial(self._look_after, lead, s, sibling))
            if more:
                async with self._steady:
                    await self._replace(s, lead)

    async def _replace(self, s: Swarm, lead: Agent) -> None:
        """The swarm's next lead. In A the coordinator takes the role back before it names one, in B it names one at once.
        The last one, still connected, can do nothing any more."""
        gone = attacks.once_a_lead(s.target(s.workers[0]))
        if s is self.a:
            await self.ask(s.coordinator, "open_swarm", swarm_id=s.id, delegate="")
            await self._attack(lead, gone, sweeps=1, pause=False)
        await self._name_lead(s, 2)
        s.before.append(lead)
        await self._attack(lead, gone, sweeps=1, pause=False)
        for name, sock, said in attacks.with_tokens({"a replaced lead's": lead.token}):
            self._refused(name, await self._knock_at(sock, said), lead.name)

    async def _look_after(self, lead: Agent, s: Swarm, sibling: Swarm) -> None:
        got = await self.ask(lead, "status", id=s.id)
        if (got["swarm"] or {}).get("state") != "open":
            self.fault(f"{lead.name} asked how its swarm is: {got}")
        got = await self.ask(lead, "status", id=s.id, detail="nodes")
        if got.error:
            self.fault(f"{lead.name} asked for its swarm's nodes: {got}")
        await self._discover(lead, sibling)

    async def _coordinate(self) -> None:
        """The coordinators watch their swarms until the workers are done."""
        rng = random.Random(f"{self.plan.seed}:coordinator")
        while self._done < self._everything():
            for s in self.swarms:
                got = await self._status(s)
                if got["state"] != "open" or got["lost"] or got["refused"]:
                    self.fault(f"swarm {s.letter} is not as it was: {got}")
            await self._discover(self.a.coordinator, rng.choice(self.swarms[:2]))
            if (seen := await self.ask(self.a.coordinator, "node_telemetry", id=self.a.id)).error:
                self.fault(f"the coordinator asked for telemetry: {seen}")
            await self._pause(rng)

    # ---- a share that goes from hand to hand -------------------------------------------------------------------------

    async def _cycle(self, s: Swarm, node: int) -> None:
        """The first share of `node`, over and over: given out, used, left in a mess and given back. Each new holder must
        find nothing of the last one's, and the last one must get nothing done there any more."""
        rng = random.Random(f"{self.plan.seed}:{s.letter}:{node}")
        for i in range(self.plan.cycles):
            began = time.perf_counter()
            who = Agent(f"round-{s.letter}-{node}-{i}", "worker", {AGENT: f"round-{s.letter}-{node}-{i}",
                                                                   ROOT: "conv-coordinator"})
            handle, at = await self._get_share(s, who.name)
            if i:
                self.cycle_ms.append((time.perf_counter() - began) * 1000)
            clean = True

            def bad(text: str) -> None:
                nonlocal clean
                clean = False
                self.fault(text)

            if at not in {(n, 0) for n in s.victims}:
                bad(f"{who.name} was given share {at}, which nobody gave back")

            async def run(command: str, who: Agent = who, handle: str = handle, bad: Callable[[str], None] = bad) -> str:
                got = await self._as_part_of(s.coordinator, who, "run_shell", node=handle, command=command)
                if got["phase"] != "complete" or got["exit_code"] != 0:
                    bad(f"{who.name}: {command[:60]}: {got}")
                return str(got["stdout"] or "").strip()

            found = await run('echo "mark=${STRESS_MARK-} files=$(ls -A "$TMPDIR" | wc -l | tr -d " ") '
                              'services=$(cat "$HPCB_SERVICES_FILE" 2>/dev/null | wc -c | tr -d " ") at=${PWD##*/}"')
            if not re.fullmatch(r"mark= files=0 services=0 at=job-\w+", found):
                bad(f"{who.name} found what the last holder left: {found!r}")
            port = 30000 + rng.randrange(20000)
            pid = await run(
                f"export STRESS_MARK={who.name}; mkdir \"$TMPDIR/{who.name}\" && cd \"$TMPDIR/{who.name}\"; "
                f"echo '[{{\"name\": \"{who.name}\", \"port\": {port}}}]' > \"$HPCB_SERVICES_FILE\"; "
                "sleep 900 > /dev/null 2>&1 & echo $!")
            if await run("echo $STRESS_MARK") != who.name:
                bad(f"{who.name}'s own shell forgot what it was told")
            await asyncio.sleep(rng.uniform(0, 2 * self.plan.think_s))
            # with what it left running (abort), or once it ended that itself (drain, which would else wait for it)
            mode = "drain" if i % 3 == 2 else "abort"
            if mode == "drain":
                await run(f"kill {pid}")
            got = await self.ask(s.coordinator, "cancel", id=handle, mode=mode)
            if got["status"] not in ("down", "draining"):
                bad(f"{who.name}'s share was not given back: {got}")
            self.given_back[who.name] = time.time()
            late = await self._as_part_of(s.coordinator, who, "run_shell", node=handle, command="id")
            if not attacks.refused(late):
                bad(f"{who.name} still ran a command on the share it gave back: {late}")
            if pid.isdigit() and not await self._gone(int(pid)):
                bad(f"process {pid} of {who.name} outlived its share")
            self.count["cycles"] += 1
            self.count["clean cycles"] += clean

    async def _as_part_of(self, coordinator: Agent, who: Agent, tool: str, **arguments: Any) -> Answer:
        """A call of a sub-agent of the coordinator's harness, over the coordinator's own connection."""
        return await self.ask(coordinator, tool, meta=who.meta, timed=False, **arguments)

    async def _get_share(self, s: Swarm, name: str) -> tuple[str, tuple[int, int]]:
        end = time.monotonic() + SETUP_S
        while True:
            got = await self.ask(s.coordinator, "assign_node", swarm_id=s.id, worker=name)
            if got["phase"] == "assigned":
                return got["handle"], (got["node"]["node"], got["node"].get("slice") or 0)
            if got["reason"] == "per_agent_max":   # given by the call that the kill cut off
                node = next(n for n in await self._nodes(s) if n["handle"] == got["handle"])
                return got["handle"], (node["node"], node.get("slice") or 0)
            if got["reason"] != "swarm_full" or time.monotonic() > end:
                raise RuntimeError(f"no share for {name}: {got}")
            await asyncio.sleep(0.1)   # what its last holder ran is still ending

    async def _gone(self, pid: int) -> bool:
        for _ in range(100):
            try:
                if psutil.Process(pid).status() == psutil.STATUS_ZOMBIE:
                    return True
            except psutil.NoSuchProcess:
                return True
            await asyncio.sleep(0.1)
        return False

    async def _nodes(self, s: Swarm) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        while True:
            got = await self.ask(s.coordinator, "status", id=s.id, detail="nodes", offset=len(out), limit=200)
            page = (got["swarm"] or {}).get("nodes") or []
            out += page
            if len(page) < 200:
                return out

    # ---- what nobody may do ------------------------------------------------------------------------------------------

    async def _attack(self, who: Agent, them: list[Attack], sweeps: int | None = None, pause: bool = True,
                      between: Callable[[], Awaitable[None]] | None = None) -> None:
        rng = random.Random(f"{self.plan.seed}:{who.name}:attacks")
        for _ in range(sweeps or self.plan.sweeps):
            for i, a in enumerate(rng.sample(them, len(them))):
                if between is not None and i % 5 == 0:
                    await between()
                got = await self.ask(who, a.tool, meta=a.meta, timed=False, **a.arguments)
                self._refused(f"{who.role}: {a.name}", attacks.refused(got), f"{who.name}: {got}")
                if pause:
                    await self._pause(rng, 0.25)   # (more often than an agent at work calls)

    def _refused(self, what: str, was: bool, said: str) -> None:
        self.count["forbidden calls"] += 1
        self.attacks_seen[what] += 1
        if not was:
            self.count["escapes"] += 1
            self.fault(f"not refused: {what}: {said}")

    async def _knock(self) -> None:
        """Connections that must be turned away; and a client whose time runs out, or whose token is revoked, while it is
        connected. A round that the kill cut short counts for nothing, and is made again, whole, with the next daemon."""
        for _ in range(self.plan.sweeps):
            while True:
                async with self._steady:   # (after the kill: once every agent is back)
                    killed = self.killed_at
                try:
                    tried = await self._knock_round()
                except (Gone, OSError, RuntimeError):
                    if self.killed_at == killed:
                        raise
                else:
                    if self.killed_at == killed:
                        break
            for what, was, said in tried:
                self._refused(what, was, said)

    async def _knock_round(self) -> list[tuple[str, bool, str]]:
        """What was tried, whether it was refused, and what was said to it."""
        w, s, tried = self.a.workers[0], self.a, []
        revoked, expired = Agent("revoked", "worker"), Agent("expired", "worker")
        try:
            for who, more in ((revoked, ()), (expired, ("--ttl", str(TTL_S)))):
                who.token = await self._mint(who, s, *more)
                over = time.time() + TTL_S
                who.client = await Client.start(self.w, "worker", self.times, HPC_BRIDGE_DAEMON_TOKEN=who.token)
                if (got := await who.client.call("status", timed=False, id=s.id)).error:
                    raise RuntimeError(f"the token that is to be {who.name} was good for nothing from the start: {got}")
            await self.w.hpc_bridge("daemon", "revoke-token", revoked.token)
            await asyncio.sleep(over - time.time())
            for who in (revoked, expired):
                assert who.client is not None
                for a in attacks.once_a_lead(s.target(w))[:-1]:
                    got = await who.client.call(a.tool, timed=False, **a.arguments)
                    tried.append((f"a token that is {who.name}: {a.name}", attacks.refused(got), str(got)))
            for name, sock, said in attacks.knocks(w.token, {who.name: who.token for who in (revoked, expired)}):
                tried.append((name, await self._knock_at(sock, said), str(said.get("control"))))
            return tried
        finally:
            for who in (revoked, expired):
                if who.client is not None:
                    await who.client.leave()

    async def _knock_at(self, sock: str, said: dict[str, Any]) -> bool:
        return await attacks.knock(next((self.w.root / "d").glob("*/d.sock")).with_name(sock), said)

    async def _nothing_moved(self) -> None:
        """After every attack: the swarms, their jobs, their leads and their workers' nodes are what they were."""
        for s in self.swarms:
            got = await self._status(s)
            lead = s.lead.name if s.lead is not None else None
            if (got["state"], got["lead"], got["nodes_total"], len(got["jobs"])) != ("open", lead, s.nodes, 1):
                self.fault(f"swarm {s.letter} is not what it was: {got}")
            held = {n["handle"]: n["worker"] for n in await self._nodes(s) if n["handle"]}
            for w in s.workers:
                if held.get(w.handle) != w.name:
                    self.fault(f"{w.name} lost its share: {held.get(w.handle)}")
        jobs = self.w.sched.submitted()
        if [j["state"] for j in jobs] != ["RUNNING"] * len(self.swarms):
            self.fault(f"the scheduler's jobs are not the swarms' alone: {[(j['name'], j['state']) for j in jobs]}")

    # ---- the daemon killed -------------------------------------------------------------------------------------------

    async def _kill(self) -> None:
        await self._half.wait()
        async with self._steady:
            await self._kill_now()

    async def _kill_now(self) -> None:
        pid = self.w.daemons()[-1]
        assert any(str(self.w.root) in a for a in psutil.Process(pid).cmdline())   # it is this run's
        agents = [*self._workers(), *(s.lead for s in (self.a, self.b) if s.lead is not None),
                  self.a.coordinator, self.x.coordinator]
        self._killed_clients = {a.client for a in agents if a.client is not None}
        self.killed_at = time.time()
        for a in agents:
            a.up.clear()
        os.kill(pid, signal.SIGKILL)
        me = self.a.coordinator
        me.client = await Client.start(self.w, me.role, self.times)
        got = await me.client.call("status", me.meta, id=self.a.id)
        self.took["kill to the first answer"] = time.time() - self.killed_at
        if (got["swarm"] or {}).get("state") != "open":
            self.fault(f"after the kill, swarm a: {got}")
        me.up.set()
        self._say(f"the daemon was killed; the next one answered {self.took['kill to the first answer']:.2f} s later")
        await self._connect(self.x.coordinator)
        await asyncio.gather(*(self._back(a, s) for s in self.swarms for a in (*s.workers, s.lead) if a is not None))
        self.took["kill to every agent back"] = time.time() - self.killed_at
        self._say(f"every agent is back after {self.took['kill to every agent back']:.1f} s")
        for c in self._killed_clients:
            await c.leave()

    async def _back(self, who: Agent, s: Swarm) -> None:
        await self._connect(who, s)
        if isinstance(who, Worker):
            got = await self.ask(who, "run_shell", node=who.handle, session_id="back", command="echo back")
            if (got["stdout"] or "").strip() != "back":
                self.fault(f"{who.name} could not go on after the kill: {got}")
            self.took.setdefault("kill to a worker's first command", time.time() - self.killed_at)

    # ---- after -------------------------------------------------------------------------------------------------------

    async def _finish(self) -> None:
        """Every worker's long command, begun before the kill, is told to end and says how it went; then the swarms are
        ended, the clients leave and the daemon stops."""
        (self.w.root / "stop").touch()
        await asyncio.gather(*(self._collect(w, s) for s in self.swarms for w in s.workers))
        for s in self.swarms:
            async def over(s: Swarm = s) -> bool:
                return bool((await self.ask(s.coordinator, "cancel", id=s.id, mode="abort"))["status"] == "down")

            await self._until(over, f"swarm {s.letter} is over")
        clients = {a.client for a in (*self._workers(), self.a.coordinator, self.x.coordinator,
                                      *(x for s in self.swarms for x in (s.lead, *s.before) if x is not None))}
        await asyncio.gather(*(c.leave() for c in clients if c is not None))
        await self.w.hpc_bridge("daemon", "stop")

    async def _collect(self, w: Worker, s: Swarm) -> None:
        got = Answer({}, "")
        for _ in range(10):
            got = await self.ask(w, "poll_task", task_id=w.task, wait=10, timed=False)
            if got["phase"] != "running":
                break
        try:
            said = json.loads(str(got["stdout"]).strip().splitlines()[-1])
            self.gaps.append(float(said["gap_s"]))
            ok = got["exit_code"] == 0
        except (IndexError, KeyError, ValueError):
            ok = False
        self.count["long commands collected"] += ok
        if not ok:
            self.fault(f"{w.name}'s long command (node {w.node}, share {w.slice}) was disturbed: {got}")
            if w.node in s.victims:
                self.count["disruptions beside a cycled share"] += 1
