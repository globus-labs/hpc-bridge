"""The suite: a matrix of cells (scenario × model × effort × persona × ablation × repeat) on the pool of test users.

Each cell is a process of its own, `python -m agentic run <scenario>`: a fresh container, its own pool user (so queues, homes
and token stores do not mix) and its own endpoint. At most `--concurrency` run at a time, started `--stagger` seconds
apart: SSH connections opened together from one host trip globus1's limit per source. The pass rates are per
`model @ effort [persona] ~ablation`.

From the repo root (agentic/.env has the logins):

    python -m agentic suite --scenarios happy_path --repeat 4
    python -m agentic suite --scenarios happy_path --models claude-opus-4-8,claude-sonnet-4-6 --efforts low,high,max --repeat 3
    python -m agentic suite --target fake --profile site --scenarios rich_gate,gpu_rule --concurrency 3

Exit code: 0 when every cell passed, 1 when one did not, 2 when no cell could run, 130 after an interrupt. Ctrl-C (or a
SIGTERM) gives the running cells CELL_STOP_GRACE_S to tear themselves down, then cleans up after the rest; a second one goes
straight to that clean-up."""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import itertools
import math
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from agentic.cli import ALCF_MODEL, BUILD_RETRY_WAITS_S, GEMINI_MODEL, OWN_CODE, REPO, RUNS, say
from agentic.cli.cell import build_argv
from agentic.harness import spec
from agentic.harness.infra import INFRA_RC
from agentic.harness.world import targets
from agentic.harness.world.admin_tap import pid_path, tap_files
from agentic.harness.world.cluster_ops import (
    cancel_own_since_cmd,
    delete_endpoint_cmd,
    endpoint_uuid_cmd,
    scoped_cancel_cmd,
    uep_dirs_cleanup_cmd,
)
from agentic.harness.world.midrun_hooks import FREE_OPERATORS
from agentic.harness.world.pool import NodeLaunches, PoolClaims
from agentic.harness.world.targets import Target

FAKE_BIN = REPO / "agentic" / "fakecluster" / "bin"
POOL = [f"hpcbridge-test-{i:02d}" for i in range(10)]
DEFAULT_MODEL = "claude-opus-5"
CELL_ARGV = [sys.executable, "-m", "agentic", "run"]   # + the scenario

# A block is submitted 115–196 s into its cell (endpoint logs, 2026-09-03), so a node it will take still reads `idle`
# that long. Launches within this window count against the idle nodes.
NODE_CLAIM_S = 300.0
NODE_POLL_S = 60.0
POOL_POLL_S = 20.0
# After an interrupt, how long a cell gets to tear itself down before the suite cleans up after it.
CELL_STOP_GRACE_S = 150.0

RATE_LIMITED_RC = 3   # the cell met the session or rate limit: no further cell starts
NOT_RUN_RC = 2        # the cell never ran: SKIPPED (its operator cannot drive it), or SETUP FAILED
NOT_STARTED_RC = 2    # the suite's own: no cell ran (the cluster did not boot, the image did not build, nothing fits here)

# The only HPCB_* variables of the shell that reach a cell. Any other would change every cell unseen: a leftover
# HPCB_NO_SKILL ablated a baseline, and HPCB_EFFORT relabelled a whole matrix (2026-09-05). HPCB_OPERATOR, HPCB_ALCF_* and
# HPCB_GEMINI_MODEL are choices for the whole suite, so comparing two operators or two models takes two suites.
_KEPT_PREFIXES = ("HPCB_TEST_", "HPCB_POOL_", "HPCB_NODE_", "HPCB_FAKE_", "HPCB_TARGET", "HPCB_OPERATOR", "HPCB_ALCF",
                  "HPCB_GEMINI_MODEL",
                  "HPCB_BENCHMARK",     # HPCB_BENCHMARK_MODE: the operator-preference graders only report
                  "HPCB_SIM_BACKEND",   # which model plays the simulated user
                  "HPCB_JAIL_IMAGE",    # a side run's own image tag
                  "HPCB_JAIL_CODE",     # `mount`: this checkout's code over that image
                  "HPCB_CLI_TURN_TIMEOUT_S")   # how long a CLI operator's turn may take


def dotenv() -> dict[str, str]:
    """agentic/.env's NAME=value lines; a name's first line counts."""
    file = REPO / "agentic" / ".env"
    found: dict[str, str] = {}
    for line in file.read_text().splitlines() if file.exists() else []:
        name, is_setting, value = line.partition("=")
        if is_setting and not line.startswith("#"):
            found.setdefault(name, value)
    return found


def setting(name: str) -> str:
    """A setting as a cell will read it: the shell's, else agentic/.env's; "" when neither has it."""
    return os.environ.get(name) or dotenv().get(name, "").strip()


# ---- the matrix ----------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Job:
    """One planned cell."""

    scenario: str
    model: str
    effort: str | None = None
    persona: str | None = None
    ablate: str | None = None

    @property
    def name(self) -> str:
        """`happy_path · opus/high/cooperative ~skill`"""
        persona = f"/{self.persona}" if self.persona else ""
        return f"{self.scenario} · {short_model(self.model)}/{self.effort or 'default'}{persona}{self._ablated}"

    @property
    def configuration(self) -> str:
        """`claude-opus-5 @ high [cooperative] ~skill`: what the pass rates are grouped by."""
        return f"{self.model_and_effort}{f' [{self.persona}]' if self.persona else ''}{self._ablated}"

    @property
    def model_and_effort(self) -> str:
        return f"{own_model() or self.model} @ {self.effort or 'default'}"

    @property
    def _ablated(self) -> str:
        return f" ~{self.ablate}" if self.ablate else ""


# How a cell can end. Only the first two are graded: in the others the run says nothing about hpc-bridge.
OK, FAILED = "ok", "failed"
RATE_LIMITED, INFRA, SETUP_FAILED, SKIPPED = "rate-limited", "infra", "setup failed", "skipped"
APART = (RATE_LIMITED, INFRA, SETUP_FAILED, SKIPPED)
MARKS = {OK: "✓", INFRA: "⚠", SKIPPED: "⏭"}   # any other: ✗


@dataclass(frozen=True)
class CellResult:
    """How one planned cell ended, with the RESULT line it printed."""

    job: Job
    user: str | None
    outcome: str
    result: str


def plan(args: argparse.Namespace, scenarios: Iterable[str]) -> list[Job]:
    """Every cell of the matrix; an option left empty is one unset value."""
    ablations = [None if a in ("", "none") else a for a in args.ablations.split(",")]
    efforts: list[str | None] = [*names(args.efforts)] or [None]
    personas: list[str | None] = [*names(args.personas)] or [None]
    return [Job(s, m, e, p, a) for s in scenarios for m in models(args) for e in efforts for p in personas
            for a in ablations for _ in range(args.repeat)]


def models(args: argparse.Namespace) -> list[str]:
    """The models the cells run: those --models names, or the one of an operator that brings its own."""
    own = own_model()
    return names(args.models) if own is None else [own]


def names(text: str) -> list[str]:
    """What a comma-separated option names."""
    return [name.strip() for name in text.split(",") if name.strip()]


def own_model() -> str | None:
    """The model the cells of an operator that brings its own really run (--models never reaches them); None for the others."""
    operator = setting("HPCB_OPERATOR")
    if operator == "agy":
        return setting("HPCB_GEMINI_MODEL") or GEMINI_MODEL
    return setting("HPCB_ALCF_MODEL") or ALCF_MODEL if operator in FREE_OPERATORS else None


def short_model(model: str) -> str:
    """A label's model: `opus` for claude-opus-5, `gpt-oss-120b` for openai/gpt-oss-120b."""
    own = own_model()
    if own is not None:
        return own.rsplit("/", 1)[-1]
    parts = model.split("-")
    return parts[1] if len(parts) > 1 else model


# ---- what each scenario needs ----------------------------------------------------------------------------------------

def load_spec(scenario: str) -> spec.ScenarioSpec:
    """The scenario's settings; the defaults when it cannot be read, since its own cell then fails and the others run."""
    try:
        return spec.load(scenario)
    except Exception as exc:  # noqa: BLE001 - a scenario's import can raise anything
        say(f"⚠ scenario {scenario}: its settings cannot be read ({type(exc).__name__}: {exc})")
        return spec.ScenarioSpec(name=scenario)


def why_not_here(s: spec.ScenarioSpec, target: Target) -> str | None:
    """Why the scenario cannot run on this target; None when it can."""
    if s.targets and target.name not in s.targets:
        return f"declares targets={sorted(s.targets)} — not runnable on --target {target.name}"
    ok, why = targets.meets(dict(s.requires), target.capabilities)
    if not ok:
        return f"requires {why} — not met by {_target_words(target)}"
    if (s.admin_setup or s.admin_cleanup or s.admin_tap) and target.admin_argv is None:
        return f"declares admin_setup/admin_cleanup/admin_tap — --target {target.name} has no admin channel"
    return None


def _target_words(target: Target) -> str:
    return f"{target.name} profile {target.profile}" if target.profile else target.name


def serial_locks(specs: Mapping[str, spec.ScenarioSpec]) -> dict[str, asyncio.Lock]:
    """The lock of each scenario whose cells run one at a time. serial=True, or a cooldown, locks a scenario against
    itself; serial="<group>" is one lock for every scenario of the group (the fake-MEP cells all run as hpcbmep, and two
    at once cancelled each other's blocks)."""
    by_key: dict[str, asyncio.Lock] = {}
    return {name: by_key.setdefault(f"group:{_group(s)}" if _group(s) else name, asyncio.Lock())
            for name, s in specs.items() if s.serial or s.cooldown_s > 0}


def _group(s: spec.ScenarioSpec) -> str | None:
    return s.serial if isinstance(s.serial, str) and s.serial else None


# ---- idle nodes ------------------------------------------------------------------------------------------------------

def probe(target: Target, command: str) -> str | None:
    """What one command prints on the cluster; None when it could not be asked."""
    try:
        r = subprocess.run([*target.probe_argv, command], capture_output=True, text=True, timeout=60)
    except (OSError, ValueError, subprocess.SubprocessError):
        return None
    return r.stdout if r.returncode == 0 else None


def idle_nodes(target: Target) -> int | None:
    """How many nodes can take a block now; None when that cannot be told (never 0). Slurm: the default partition's
    (HPCB_NODE_PARTITION overrides), by each node's own state (`%t`), which must be exactly `idle`: `sinfo -t idle` also
    counts a drained node. PBS: every node whose state is `free`."""
    if _is_pbs(target):   # a login shell: that is where /opt/pbs/bin is on PATH
        out = probe(target, "bash -lc 'pbsnodes -a 2>/dev/null' | awk '$1==\"state\"{print $3}'")
        usable, marks = "free", "-"
    else:
        partition = os.environ.get("HPCB_NODE_PARTITION") or target.capabilities.get("default_partition") or "main"
        out = probe(target, f"sinfo -h -p {partition} -N -o %t")
        usable, marks = "idle", "*~#"
    if out is None:
        return None
    states = [line.strip() for line in out.splitlines() if line.strip()]
    if not all(state.translate(str.maketrans("", "", marks)).isalpha() for state in states):
        return None   # an error message, not a column of states
    return states.count(usable)


def warm_block_running(target: Target, user: str) -> bool:
    """Does `user` have a running block (a facility endpoint's, which the cell will reuse)?"""
    return bool((probe(target, f"qselect -u {user} -s R" if _is_pbs(target) else f"squeue -u {user} -h -t R -o %j") or "").strip())


def _is_pbs(target: Target) -> bool:
    return target.capabilities.get("scheduler") == "pbs"


class NodeGate:
    """Lets a compute cell start only when the cluster can take its block now: the idle nodes, less one for each cell
    launched in the last NODE_CLAIM_S (its block is not submitted yet), must cover what it needs. A running block of its
    `warm_block_user` will do instead. When the nodes cannot be read, the cell starts anyway.

    The launches are shared by every suite on this host (pool.NodeLaunches), and one look, decision and claim is one step
    under their lock: two suites cannot both take the last node."""

    def __init__(self, target: Target, launches: NodeLaunches | None = None) -> None:
        self._target = target
        self._launches = launches or NodeLaunches(target.name, window_s=NODE_CLAIM_S)
        self._lock = asyncio.Lock()   # this suite's cells take the shared lock one at a time

    def _step(self, label: str, need: int, warm_user: str | None) -> tuple[str, int, int]:
        """One look, decision and claim: (launch | wait | warm | unguarded, idle nodes, recent launches)."""
        with self._launches.locked():
            if warm_user and warm_block_running(self._target, warm_user):
                return "warm", 0, 0
            idle = idle_nodes(self._target)
            if idle is None:
                return "unguarded", 0, 0
            recent = self._launches.recent()
            if idle - recent < need:
                return "wait", idle, recent
            self._launches.record(label)
            return "launch", idle, recent

    async def admit(self, label: str, need: int, warm_user: str | None, halt: asyncio.Event, max_wait_s: float) -> bool:
        """Wait until the cell may start; False when `max_wait_s` passed (math.inf: never), or the suite halted, first."""
        t0 = time.monotonic()
        noted = -600.0
        while not halt.is_set():
            async with self._lock:   # in a thread: the shared lock blocks
                outcome, idle, recent = await asyncio.to_thread(self._step, label, need, warm_user)
            if outcome == "warm":
                say(f"🖥 nodes  {label}: {warm_user}'s block is running — reusing it, no idle node needed")
                return True
            if outcome == "unguarded":
                say(f"⚠ nodes  {label}: node probe unavailable (ssh/sinfo) — launching unguarded")
                return True
            if outcome == "launch":
                say(f"🖥 nodes  {label}: {idle} idle, {recent} claimed by recent launches (any suite on this host), "
                    f"need {need} — launching")
                return True
            waited = time.monotonic() - t0
            if waited >= max_wait_s:
                return False
            if waited - noted >= 600:
                say(f"⏳ nodes  {label}: {idle} idle minus {recent} claimed < {need} needed — waiting "
                    f"({int(waited)}s so far, {_wait_words(max_wait_s)})")
                noted = waited
            await asyncio.sleep(NODE_POLL_S)
        return False


def _wait_words(max_wait_s: float) -> str:
    return "until they are free" if math.isinf(max_wait_s) else f"up to {max_wait_s:g}s"


class Stagger:
    """Keeps launches at least `seconds` apart."""

    def __init__(self, seconds: float) -> None:
        self.seconds = seconds
        self._next = 0.0

    async def wait(self) -> None:
        now = time.monotonic()
        mine = max(now, self._next)
        self._next = mine + self.seconds
        if mine > now:
            await asyncio.sleep(mine - now)


# ---- the cluster and the image, before the first cell ------------------------------------------------------------------

async def _output(*argv: str) -> tuple[int, str, str]:
    """Run a program the suite waits for: its exit code, stdout and stderr. An interrupt ends it with its children."""
    proc = await asyncio.create_subprocess_exec(*argv, stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE,
                                                stderr=asyncio.subprocess.PIPE, start_new_session=True)
    try:
        out, err = await proc.communicate()
    except asyncio.CancelledError:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(proc.pid, signal.SIGTERM)
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(proc.wait(), timeout=30)
        raise
    return proc.returncode or 0, out.decode(errors="replace"), err.decode(errors="replace")


async def fake_cluster_up(profile: str, *, reset: bool) -> bool:
    """Bring the fake cluster up on `profile` and wait until it takes jobs. `reset` wipes it first, which a change of
    profile needs; a wiped cluster has no endpoints, directories or processes left over."""
    if reset:
        say(f"fake cluster: wiping (down.sh --wipe --profile {profile})…")
        _, out, err = await _output(str(FAKE_BIN / "down.sh"), "--wipe", "--profile", profile)
        say((out + err).rstrip())
    say(f"fake cluster: up.sh --profile {profile} (build if needed, then wait until schedulable)…")
    rc, out, err = await _output(str(FAKE_BIN / "up.sh"), "--profile", profile)
    say("fake cluster: " + " | ".join(line.strip() for line in (out + err).strip().splitlines()[-3:]))
    return rc == 0


def export_previous_releases() -> str | None:
    """Put the older releases' trees where the image build copies them from (prev_release.py; a returning user's first
    session runs one). A failure is said on both streams and returned; the suite goes on, and only the cells that need
    an older release are refused."""
    try:
        r = subprocess.run([sys.executable, "-m", "agentic.harness.world.prev_release", "export", str(REPO)],
                           env={**os.environ, **OWN_CODE}, capture_output=True, text=True, timeout=300)
        why = None if r.returncode == 0 else f"rc={r.returncode}: {(r.stderr or r.stdout).strip()[-600:]}"
    except (OSError, subprocess.SubprocessError) as exc:
        why = f"{type(exc).__name__}: {exc}"
    if why:
        say(f"ERROR: the older hpc-bridge releases could not be exported ({why}) — every cell that runs one "
            "(origin=previous, the Perlmutter replay) will be SETUP FAILED")
        print(f"ERROR: prev_release export failed: {why}", file=sys.stderr, flush=True)
    return why


async def build_image(waits: Sequence[float] = BUILD_RETRY_WAITS_S) -> str | None:
    """Build the jail image once for every cell; None when it built, else why not, in one line."""
    say("building the jail image once (parallel jobs reuse it)…")
    argv = build_argv(setting("HPCB_JAIL_IMAGE") or "hpc-bridge-agentic", _git_describe(), setting("HPCB_CLAUDE_AGENT_SDK"))
    why = ""
    for attempt, wait in enumerate((0, *waits)):
        if wait:
            say(f"build failed ({why}); retrying in {wait}s (attempt {attempt + 1})")
            await asyncio.sleep(wait)
        rc, _, err = await _output(*argv)
        if rc == 0:
            return None
        print(f"build FAILED:\n{err[-1500:]}", file=sys.stderr)
        lines = [line.strip() for line in err.splitlines() if line.strip()] or ["no output"]
        why = ([line for line in lines if line.startswith(("ERROR", "error"))] or lines)[-1][:200]
    return why


def _git_describe() -> str:
    """The commit the image is built from (`-dirty` with local changes), so a bundle names the code it ran."""
    try:
        return subprocess.run(["git", "-C", str(REPO), "describe", "--always", "--dirty", "--abbrev=12"],
                              capture_output=True, text=True, timeout=20).stdout.strip() or "unknown"
    except (OSError, subprocess.SubprocessError):
        return "unknown"


# ---- the cells -------------------------------------------------------------------------------------------------------

def cell_env(job: Job, user: str, runid: str) -> dict[str, str]:
    """A cell's environment: the shell's without its stray HPCB_* settings, plus the cell's own."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("HPCB_") or k.startswith(_KEPT_PREFIXES)}
    env.update(OWN_CODE, HPCB_TEST_SSH_USER=user, HPCB_SKIP_BUILD="1", HPCB_RUNID=runid, HPCB_MODEL=job.model)
    if job.effort:
        env["HPCB_EFFORT"] = job.effort
    if job.persona:
        env["HPCB_PERSONA"] = job.persona
    if job.ablate == "skill":
        env["HPCB_NO_SKILL"] = "1"
    return env


def outcome_of(rc: int, result: str) -> str:
    """What a cell's exit code says, and its RESULT line where the code alone does not."""
    if rc == NOT_RUN_RC:
        return SKIPPED if result.startswith("RESULT: SKIPPED") else SETUP_FAILED
    return {0: OK, RATE_LIMITED_RC: RATE_LIMITED, INFRA_RC: INFRA}.get(rc, FAILED)


async def terminate_and_wait(proc: asyncio.subprocess.Process, grace_s: float) -> bool:
    """SIGTERM a cell and wait for it to tear itself down; False when it had not ended after `grace_s`."""
    try:
        proc.terminate()
    except ProcessLookupError:
        return True
    try:
        await asyncio.wait_for(proc.wait(), timeout=grace_s)
        return True
    except TimeoutError:
        return False


class Suite:
    """One run of the matrix, and what its cells share."""

    def __init__(self, args: argparse.Namespace, target: Target, specs: Mapping[str, spec.ScenarioSpec], jobs: list[Job]) -> None:
        self.target = target
        self.specs = specs
        self.jobs = jobs
        self.node_wait_s: float = args.node_wait_s or math.inf
        self.claims = PoolClaims()
        self.slots = asyncio.Semaphore(min(args.concurrency, len(POOL)))
        self.stagger = Stagger(args.stagger)
        self.halt = asyncio.Event()   # set by a cell that met the rate limit: nothing more starts
        self.locks = serial_locks(specs)
        self.left = {name: sum(job.scenario == name for job in jobs) for name in self.locks}   # cells still to run
        self.gate = NodeGate(target)
        self.gated = {name for name, s in specs.items() if s.needs_nodes > 0}
        self.numbers = itertools.count(1)   # of its cells: no two of them share a run id
        self.inflight: dict[str, str] = {}   # run id -> its pool user: the cells to clean up after, if it comes to that

    def announce(self) -> None:
        """Say what will hold cells back: users held elsewhere, scenarios that run one at a time, the node gate."""
        held = self.claims.busy(POOL)
        if held:
            say(f"pool: {len(held)} user(s) already claimed by another harness process — {held}; this suite uses the rest")
        if self.locks:
            say("serial scenarios (one cell at a time): " + ", ".join(self._serial_words(name) for name in sorted(self.locks)))
        if self.gated:
            say(f"compute-node scenarios (launch only when the partition has the nodes; wait {_wait_words(self.node_wait_s)}): "
                + ", ".join(self._gate_words(name) for name in sorted(self.gated)))

    def _serial_words(self, name: str) -> str:
        s = self.specs[name]
        return name + (f" [group {_group(s)}]" if _group(s) else "") + (f" (+{s.cooldown_s}s cooldown)" if s.cooldown_s else "")

    def _gate_words(self, name: str) -> str:
        s = self.specs[name]
        warm = f", or {s.warm_block_user}'s warm block" if s.warm_block_user else ""
        return f"{name} (needs {s.needs_nodes}{warm})"

    async def run(self) -> list[CellResult]:
        """Run every job. An interrupt cancels them: each cell tears itself down, and what is left is cleaned up here."""
        cells = [asyncio.create_task(self._gated(job)) for job in self.jobs]
        try:
            return await asyncio.gather(*cells)
        except asyncio.CancelledError:
            say("\n⛔ interrupted — waiting for the running cells to tear themselves down, then cleaning up leftovers")
            with contextlib.suppress(asyncio.CancelledError):   # a second interrupt does not wait
                await asyncio.wait(cells)   # gather() ended with the first cell that stopped
            emergency_cleanup(self.inflight, self.target)
            raise
        finally:
            self.claims.release_all()

    async def _gated(self, job: Job) -> CellResult:
        """The job, once the cluster has the nodes it needs."""
        s = self.specs[job.scenario]
        if job.scenario in self.gated and not await self.gate.admit(job.name, s.needs_nodes, s.warm_block_user, self.halt,
                                                                    self.node_wait_s):
            why = "rate-limit halt" if self.halt.is_set() else f"no idle compute node within {self.node_wait_s:g}s"
            say(f"⏭ skip   {job.name} — {why} (it needs {s.needs_nodes})")
            return CellResult(job, None, SKIPPED, f"SKIPPED ({why})")
        return await self._in_turn(job)

    async def _in_turn(self, job: Job) -> CellResult:
        """The job, one at a time with its serial scenario or group, and the cooldown before the next one."""
        lock = self.locks.get(job.scenario)
        if lock is None:
            return await self._in_a_slot(job)
        async with lock:
            result = await self._in_a_slot(job)
            self.left[job.scenario] -= 1
            cooldown = self.specs[job.scenario].cooldown_s
            if cooldown and self.left[job.scenario] and not self.halt.is_set():
                say(f"⏲ cooldown {job.scenario}: {cooldown}s before its next cell (fail2ban findtime)")
                await asyncio.sleep(cooldown)
            return result

    async def _in_a_slot(self, job: Job) -> CellResult:
        """The job, with one of this suite's slots and a pool user nobody else on this host has: two cells of one user
        would cancel each other's blocks."""
        async with self.slots:
            while (user := self.claims.claim_any(POOL)) is None:
                if self.halt.is_set():
                    return CellResult(job, None, SKIPPED, "SKIPPED (rate-limit halt)")
                say(f"⏳ wait   {job.scenario} — every pool user is claimed ({len(self.claims.busy(POOL))} held, some by "
                    f"another invocation); retrying in {POOL_POLL_S:g}s")
                await asyncio.sleep(POOL_POLL_S)
            try:
                return await self._cell(job, user)
            finally:
                if user not in self.inflight.values():   # an abandoned cell's user stays claimed until its clean-up is over
                    self.claims.release(user)

    @staticmethod
    async def _start(job: Job, user: str, runid: str) -> tuple[asyncio.subprocess.Process, asyncio.Task[tuple[bytes, bytes]]]:
        """The cell's process, and the task that reads what it prints (a full pipe would block its teardown). It has a
        session of its own: a Ctrl-C reaches the suite alone, which then stops each cell once."""
        proc = await asyncio.create_subprocess_exec(
            *CELL_ARGV, job.scenario, cwd=REPO, env=cell_env(job, user, runid), start_new_session=True,
            stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
        return proc, asyncio.create_task(proc.communicate())

    async def _cell(self, job: Job, user: str) -> CellResult:
        """Start the cell as `user`, wait for it, and read how it went."""
        label = f"{job.name} · {user}"
        if self.halt.is_set():
            say(f"⏭ skip   {label} — rate-limit halt")
            return CellResult(job, user, SKIPPED, "SKIPPED (rate-limit halt)")
        await self.stagger.wait()
        say(f"▶ start  {label}")
        runid = f"{int(time.time())}-{os.getpid()}-{next(self.numbers)}"
        self.inflight[runid] = user
        started = asyncio.create_task(self._start(job, user, runid))
        try:   # shielded: an interrupt stops the cell below, never its start or the reading of its output
            proc, reading = await asyncio.shield(started)
            out, _ = await asyncio.shield(reading)
        except asyncio.CancelledError:
            say(f"⏹ stop   {label} — terminating the cell so it tears itself down")
            proc, _ = await started
            if await terminate_and_wait(proc, CELL_STOP_GRACE_S):
                del self.inflight[runid]
            raise
        del self.inflight[runid]
        rc = proc.returncode or 0
        lines = out.decode(errors="replace").splitlines()
        result = next((line for line in lines if line.startswith("RESULT:")), f"(no RESULT line; rc={rc})")
        outcome = outcome_of(rc, result)
        if outcome == RATE_LIMITED:
            self.halt.set()
            say(f"⛔ halt   {label} hit the session/rate limit — skipping remaining jobs")
        say(f"{MARKS.get(outcome, '✗')} done   {label} — {result}")
        return CellResult(job, user, outcome, result)


# ---- after an interrupt ----------------------------------------------------------------------------------------------

def emergency_cleanup(inflight: Mapping[str, str], target: Target) -> None:
    """Clean up after the cells that did not end by themselves: cancel each one's jobs, and stop and delete its endpoint, as
    its pool user, at each facility of the target. Never anything else of the user's, and never an exception."""
    key = setting("HPCB_TEST_SSH_KEY") or target.default_key
    others = list(target.capabilities.get("facilities") or [])[1:]   # each by its login node (the `tandem` profile's second)
    for runid, user in inflight.items():
        stop_admin_tap(runid)
        for host in [None, *others]:
            name = f"{target.endpoint_prefix}-{runid}" + (f"-{host}" if host else "")   # as `setup.sites` names them
            say(f"🧹 cleanup {user}: endpoint {name} + its blocks (abandoned cell {runid})")
            try:
                ssh = target.cleanup_argv(user, key)
                if host:   # the port its login node has on this machine
                    ssh[ssh.index("-p") + 1] = os.environ.get("HPCB_FAKE_SSH_PORT2", "2223")
                clean_up_cell(ssh, name, started=int(runid.split("-")[0]),
                              scheduler=str(target.capabilities.get("scheduler", "slurm")))
            except Exception as exc:  # noqa: BLE001 - the other clean-ups must still run
                say(f"   cleanup failed: {type(exc).__name__}: {exc}")


def clean_up_cell(ssh: list[str], name: str, started: int, scheduler: str) -> None:
    """Cancel the blocks of the endpoint `name` and the jobs hpc-bridge submitted itself, then stop and delete the endpoint.
    The jobs go first, so that a slow delete cannot keep them running, and are looked for once more after it: until then
    the endpoint, or the cell itself, can submit another.

    hpc-bridge's own jobs do not say which cell they are of, but the user does (`run` holds the claim on it until this is
    over, so no other cell has it), and so does their time: an earlier cell may have left a job on purpose. The cell's
    start is `started` by this machine's clock; on the login node it is as long ago, by that node's."""
    def ask(command: str, timeout_s: int) -> tuple[list[str], str]:
        """The lines the command printed, without those of the user's login profile before it, and how it ended."""
        r = subprocess.run([*ssh, f"echo HPCB_SAID; {command}"], capture_output=True, text=True, timeout=timeout_s)
        return r.stdout.partition("HPCB_SAID\n")[2].splitlines(), f"rc={r.returncode}"

    said, ended = ask(f'echo "$(date +%s)"; {endpoint_uuid_cmd(name)}', 60)
    clock, *eids = said or [""]
    cancel = scoped_cancel_cmd(scheduler, eids)
    if clock.isdigit():
        began = time.strftime("%Y%m%d%H%M%S", time.gmtime(int(clock) - (int(time.time()) - started)))
        cancel = f"{cancel_own_since_cmd(scheduler, began)}; {cancel}"
    else:
        say(f"   hpc-bridge's own jobs — NOT KNOWN to be cancelled: the login node did not tell its time ({ended})")

    def on_login_node(command: str, timeout_s: int, what: str) -> list[str]:
        """The lines it printed. A step that does not answer is said, and does not stop the next."""
        try:
            lines, ended = ask(command, timeout_s)
        except subprocess.TimeoutExpired:
            lines, ended = [], f"no answer in {timeout_s} s"
        if not lines:
            say(f"   {what} ({ended})")
        return lines

    def tell(lines: list[str]) -> None:
        for line in lines:
            own = line.startswith("HPCB_OWN_JOBS ")
            say(f"   hpc-bridge's own jobs — {line.removeprefix('HPCB_OWN_JOBS ')}" if own else f"   its endpoint — {line[:240]}")

    before = on_login_node(cancel, 60, "its jobs — NOT KNOWN to be cancelled")
    tell(before)
    tell(on_login_node(delete_endpoint_cmd(name), 120, "its endpoint — NOT KNOWN to be stopped and deleted"))
    after = on_login_node(f"{cancel}; {uep_dirs_cleanup_cmd(eids)}", 60, "its jobs — NOT KNOWN to be cancelled since")
    tell([line for line in after if line not in before and not (before and line.endswith("cancelled: none"))])


def stop_admin_tap(runid: str, runs: Path = RUNS, kill: Callable[[int, int], None] = os.kill) -> str:
    """Stop an abandoned cell's admin tap (admin_tap.py) and remove its files; returns what it did. The tap is found by the
    pid it wrote, and stopped only if that process is still this cell's tap: its command line names the tap file."""
    out = runs / f".admin-tap-{runid}.jsonl"
    did = "no tap"
    try:
        pid = int(pid_path(out).read_text().split()[0])
    except (OSError, ValueError, IndexError):
        pid = 0
    if pid:
        try:
            command = subprocess.run(["ps", "-p", str(pid), "-o", "command="], capture_output=True, text=True, timeout=10).stdout
        except (OSError, subprocess.SubprocessError):
            command = ""
        if "admin_tap" in command and out.name in command:
            try:
                kill(pid, signal.SIGTERM)
                did = f"stopped tap pid {pid}"
            except ProcessLookupError:
                did = "tap already gone"
        else:
            did = f"pid {pid} is not this cell's tap (left alone)"
    for file in tap_files(out):
        with contextlib.suppress(OSError):
            file.unlink()
    return did


# ---- the report ------------------------------------------------------------------------------------------------------

def graded(results: Iterable[CellResult]) -> list[CellResult]:
    """The cells that count toward the pass rates."""
    return [r for r in results if r.outcome not in APART]


def summary_line(results: Sequence[CellResult]) -> str:
    """`3/4 passed · 1 infra · 1 setup failed · 2 skipped`: the graded cells, then those counted apart."""
    counts = [(sum(r.outcome == outcome for r in results), outcome) for outcome in APART]
    return f"{sum(r.outcome == OK for r in results)}/{len(graded(results))} passed" + "".join(f" · {n} {what}" for n, what in counts if n)


def report(results: Sequence[CellResult]) -> None:
    """The totals, the pass rate of each configuration, and every cell that did not pass, with its RESULT."""
    say(f"\n==== SUITE: {summary_line(results)} ====")
    rates: dict[str, list[bool]] = {}
    for r in graded(results):
        rates.setdefault(r.job.configuration, []).append(r.outcome == OK)
    for configuration, passed in sorted(rates.items()):
        say(f"  {configuration}: {sum(passed)}/{len(passed)} passed")
    for r in (r for r in results if r.outcome == SKIPPED):
        say(f"  ⏭ {r.job.scenario} · {r.job.model_and_effort} — {r.result}")
    for mark, outcome in (("⚠", INFRA), ("✗", SETUP_FAILED)):
        for r in (r for r in results if r.outcome == outcome):
            say(f"  {mark} {r.job.scenario} · {r.job.model_and_effort} · {r.user} — {r.result}")
    failures = [r for r in results if r.outcome == FAILED]
    if failures:
        say("\nfailures:")
        for r in failures:
            say(f"  ✗ {r.job.scenario} · {r.job.configuration} · {r.user} — {r.result}")


def report_not_run(jobs: Iterable[Job], why: str) -> None:
    """An INFRA row for every planned cell: a suite that stops before its first cell must not drop out of the totals."""
    for job in jobs:
        say(f"⚠ done   {job.name} · - — RESULT: INFRA: {why} — the cell was not run")


# ---- the command line --------------------------------------------------------------------------------------------------

async def run(args: argparse.Namespace) -> int:
    """The whole suite; its exit code: 0 when every cell passed, 1 when not, NOT_STARTED_RC when none could run."""
    _stop_on_signals()
    target = targets.get(args.target)
    specs: dict[str, spec.ScenarioSpec] = {}
    for name in names(args.scenarios):
        s = load_spec(name)
        why = why_not_here(s, target)
        if why:
            say(f"⏭ skip   {name}: {why}")
        else:
            specs[name] = s
    jobs = plan(args, specs)
    if not jobs:   # no scenario that can run here, or a list of models that names none
        say("nothing to run on this target")
        return NOT_STARTED_RC
    say(f"suite: {len(jobs)} jobs ({len(specs)} scenario × {_shape(args)}) | ≤{min(args.concurrency, len(POOL))} parallel | "
        f"{args.stagger}s stagger | target {_target_words(target)} ({target.ssh_host}, {target.nodes} nodes)")

    if target.name == "fake" and not args.no_cluster_up and not await fake_cluster_up(args.profile, reset=args.reset_cluster):
        print("fake cluster did not come up — see agentic/fakecluster/README.md", file=sys.stderr)
        report_not_run(jobs, "the fake cluster did not come up")
        return NOT_STARTED_RC
    if not args.no_build:
        export_previous_releases()
        why = await build_image()
        if why:
            report_not_run(jobs, f"the jail image did not build ({why})")
            return NOT_STARTED_RC

    suite = Suite(args, target, specs, jobs)
    suite.announce()
    results = await suite.run()
    report(results)
    return 0 if all(r.outcome == OK for r in results) else 1


def _shape(args: argparse.Namespace) -> str:
    return (f"{len(models(args))} model × {len(names(args.efforts)) or 1} effort × {len(names(args.personas)) or 1} persona × "
            f"{len(args.ablations.split(','))} ablation × {args.repeat}")


def _stop_on_signals() -> None:
    """A SIGTERM, or a closed terminal, stops the suite as Ctrl-C does (asyncio handles that one): the first lets the cells tear
    themselves down, a second does not wait for them. The sweep sends SIGTERM, which a shell's `&` does not make a program
    ignore."""
    task = asyncio.current_task()
    assert task is not None
    for signum in (signal.SIGTERM, signal.SIGHUP):
        if signal.getsignal(signum) is not signal.SIG_IGN:   # `nohup` ignores SIGHUP
            asyncio.get_running_loop().add_signal_handler(signum, task.cancel)


def _cluster(name: str) -> str:
    """The target, from the option or HPCB_TARGET: a cluster that several cells may share, so never a real facility."""
    if targets.is_facility(name):
        raise argparse.ArgumentTypeError(targets.ONE_RUN_AT_A_TIME)
    if name not in ("globus1", "fake"):
        raise argparse.ArgumentTypeError(f"{name!r} is not globus1 or fake")
    return name


def parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="python -m agentic suite", allow_abbrev=False,
                                 description="Run a scenario × model × effort matrix, staggered and capped.")
    ap.add_argument("--scenarios", default="happy_path", help="comma-separated scenario module names")
    ap.add_argument("--models", default=DEFAULT_MODEL, help="comma-separated Anthropic model ids")
    ap.add_argument("--efforts", default="",
                    help="comma reasoning levels: low,medium,high,xhigh,max (default: the model's default)")
    ap.add_argument("--personas", default="",
                    help="comma personas for interactive scenarios: cooperative,budget_hawk,declines_spend "
                         "(default: the scenario's own persona, or autonomous)")
    ap.add_argument("--ablations", default="",
                    help="comma ablation cells: none,skill — 'none,skill' runs baseline AND skill-ablated "
                         "(the pass-rate delta = the measured value of SKILL.md)")
    ap.add_argument("--repeat", type=int, default=1, help="runs per (scenario, model, effort, persona, ablation)")
    ap.add_argument("--concurrency", type=int, default=10, help="max parallel runs (capped at pool size 10)")
    # globus1 takes ~15 new SSH connections at once from one source. Each cell also opens some for its teardown, and an
    # office network or a CI runner shares the budget, so launches stay a little apart.
    ap.add_argument("--stagger", type=float, default=2.0, help="seconds between launches (rate-limit guard)")
    ap.add_argument("--no-build", action="store_true", help="skip the one-time image build")
    ap.add_argument("--target", default=os.environ.get("HPCB_TARGET") or targets.DEFAULT_TARGET, type=_cluster,
                    help="the cluster to run against: globus1 (the lab cluster) or fake (agentic/fakecluster, on local Docker)")
    ap.add_argument("--profile", default=os.environ.get("HPCB_FAKE_PROFILE", "default"),
                    help="fake: the cluster profile (agentic/fakecluster/profiles/<name>) — default | site | …")
    ap.add_argument("--no-cluster-up", action="store_true", help="fake: do not run fakecluster/bin/up.sh first")
    ap.add_argument("--reset-cluster", action="store_true", help="fake: wipe the cluster (down.sh --wipe) before up")
    ap.add_argument("--node-wait-s", type=int, default=0,
                    help="scenarios with needs_compute_node: skip a cell that found no idle node for this long (default 0: "
                         "wait until there is one). Probe: ssh $HPCB_NODE_PROBE_SSH sinfo -p $HPCB_NODE_PARTITION")
    return ap


def main(argv: list[str]) -> int:
    args = parser().parse_args(argv)
    os.environ["HPCB_TARGET"] = args.target   # the cells and every helper read the same target
    if args.target == "fake":
        os.environ["HPCB_FAKE_PROFILE"] = args.profile
    try:
        return asyncio.run(run(args))
    except (KeyboardInterrupt, asyncio.CancelledError):
        return 130
