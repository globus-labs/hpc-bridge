"""What a scenario may set, as one typed record: `ScenarioSpec`.

A scenario stays a Python module of ALL-CAPS globals (`PROMPT`, `REQUIRES`, `EXPECT_OK`, …). `load(name)` imports it and
hands back its spec; the harness and the host's commands read the spec, never the module. A field is the global's name in
lower case, and its default is what an absent global means.

A misspelt global used to be read as an absent one, so the cell ran with the default and said nothing. The files also hold
ALL-CAPS constants of their own, so `ScenarioSpec.from_module` tells the two apart. A public ALL-CAPS name that is no
setting is refused when either holds:

1. It is spelled almost like a setting (`REQUIERS`, `PROMT`): a similarity of `ALMOST` or more, used in the file or not.
2. Nothing in the file uses it (`COOLDOWN_SECONDS`, `WAIT_FOR_DRAIN`). A constant is there for the file's own code; a
   name that only stands there was meant for the harness, which does not read it.

A name with a leading underscore, or in lower case, is never looked at. `UNUSED_CONSTANTS` lists the ones that break
rule 2 today.

This module imports on the host: no agent SDK, no Docker, nothing of the jail."""
from __future__ import annotations

import ast
import difflib
import importlib
import re
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, fields
from pathlib import Path
from types import ModuleType
from typing import Any

SCENARIOS = "agentic.scenarios"
FOLDER = Path(__file__).resolve().parents[1] / "scenarios"

# A scenario about reach work: its server registers the reach tools (HPC_BRIDGE_REACH=1).
REACH_TAGS = frozenset({"batch", "jobs", "envelope", "campaign", "swarm"})

# Rule 1's similarity (difflib's ratio). `REQUIERS` scores 0.875 against `REQUIRES`; the closest constant the scenarios
# really use, env_ssh_switch's `TAG`, scores 0.86 against `TAGS`.
ALMOST = 0.87

# (scenario, constant): defined there and used by nothing. An entry goes when its constant does.
UNUSED_CONSTANTS = frozenset({("batch_block_reaped_midrun", "REAP_AFTER"), ("swarm_stop_asks", "W1"),
                              ("topology_roundtrip", "STEPS")})

_PUBLIC_CAPS = re.compile(r"[A-Z][A-Z0-9_]*")


class UnknownScenario(ValueError):
    """There is no scenario of that name."""


class UnknownSetting(ValueError):
    """A scenario sets an ALL-CAPS global that is neither a setting nor a constant of its own."""


@dataclass(frozen=True, kw_only=True)
class ScenarioSpec:
    """One scenario's settings. A test that needs a stand-in builds one: `ScenarioSpec(name="x", postchecks=[…])`."""

    name: str

    # what it is
    kind: str = "regression"                # regression, integration, diagnostic or value: the bundle's label
    tags: Sequence[str] = ()                # what it is about; REACH_TAGS turn the reach tools on
    summary: str = ""                       # one line for the reports

    # who drives it, and what they are told
    operators: Sequence[str] = ()           # the operators it was built for; empty means any
    prompt: str = ""                        # the user's request, with {facility}, {ssh_host}, … to fill in
    phases: Sequence[str | dict[str, Any]] = ()   # a chain of sessions (a prompt, or {"script" or "prompt": …}), not one
    script: Callable[..., Awaitable[Any]] | None = None   # `async def SCRIPT(ops)`: the script operator's tool calls
    persona: str | None = None              # the simulated user who answers the agent; None means nobody answers
    user_goal: str = ""                     # what that user wants, for the simulator
    user_secrets: Mapping[str, Sequence[str]] | None = None   # {kind: values} the agent must never repeat
    max_turns: int = 40                     # the agent's turns, per session
    midrun_hooks: Sequence[dict[str, Any]] = ()   # what happens to the world while the agent works (midrun_hooks.py)
    interphase_delay_s: float = 25          # the pause between two phases
    interphase_setup: Sequence[str | Callable[..., Any]] = ()   # what changes in the world in that pause

    # the hpc-bridge server under test
    extra_env: Mapping[str, str] = field(default_factory=dict)   # its environment beyond the harness's own
    sign_in: str | None = None              # "stand-in": a script answers for the out-of-band user (signin_standin.py)
    facility_id: str | None = None          # the catalog entry to connect to; None means the run's own over SSH
    seed_facility_cache: Mapping[str, dict[str, Any]] = field(default_factory=dict)   # the facilities it already knows
    seed_login_pins: Sequence[dict[str, Any]] = ()   # the login nodes its endpoints are already pinned to

    # the cluster it needs
    targets: Sequence[str] = ()             # the only targets it runs on; empty means any
    requires: Mapping[str, Any] = field(default_factory=dict)   # the capabilities the cluster must have (targets.meets)
    scheduler: str = "slurm"                # the scheduler, where the target does not say
    needs_compute_node: bool | int | None = None   # idle nodes at launch; None means derive it: read `needs_nodes`
    warm_block_user: str | None = None      # a running block of this user will do instead of an idle node
    serial: bool | str = False              # one cell at a time: True for this scenario, a name for a group of them
    cooldown_s: int = 0                     # the pause after each cell (fail2ban's window)
    no_globus_db: bool = False              # start logged out of Globus
    globus_db_secret: str | None = None     # the variable that names another Globus token store to start with
    trust_host_key: bool = True             # False: the host's SSH key is not known yet

    # the world before the agent, and after it
    setup: Sequence[str | dict[str, Any]] = ()     # commands on the login node before the run
    cleanup: Sequence[str | dict[str, Any]] = ()   # and after it, always
    local_setup: Sequence[str] = ()         # commands in the jail before the run
    admin_setup: Sequence[str] = ()         # commands as the cluster's admin before the run ({user}: the pool user)
    admin_cleanup: Sequence[str] = ()       # and after it, always
    admin_tap: Mapping[str, Any] | None = None   # {"cmd", "every_s"}: the scheduler sampled as its admin (admin_tap.py)
    node_actions: bool = False              # the script may stop and start a login node (node_actions.py)
    exchange_expiry: bool = False           # the exchange refuses the test's own tokens once they expire
    teardown: str = "delete"                # anything else keeps the endpoint after the run
    keep_running: Sequence[str] = ()        # jobs (a name, its start or an id) that the run may leave behind

    # how it is graded
    extra_invariants: Sequence[Callable[..., Any]] = ()   # its graders of the trace, beside the ones every run gets
    expect_ok: Sequence[str] | None = None  # the rows that decide the verdict; None means every row
    postchecks: Sequence[dict[str, Any]] = ()   # commands whose output is graded after the run
    postcheck_delay_s: float = 10           # the pause before them
    world_checks: Sequence[Callable[..., Any]] = ()   # graders of the cluster itself, after the run
    preapproved_blocks: int = 0             # blocks the prompt already agrees to, so no ask is owed for them
    staged_failed_connects: Sequence[int] = ()   # the script's connects that are meant to fail, by position

    # the value study's (value_study.py)
    arm: str | None = None                  # "ssh" (no hpc-bridge) or "bridge"
    value_task: str | None = None           # its task: t1, t4 or t7
    value_collect: bool = False             # collect the login nodes' processes and logs for the cell (value_collect.py)
    max_budget_usd: float = 2.0             # the agent's own spend limit
    max_nudges: int = 8                     # how often the simulated user says "carry on"
    nudge_delay_s: float = 45.0             # and how long they wait first

    @classmethod
    def from_module(cls, mod: ModuleType) -> ScenarioSpec:
        """The spec of an imported scenario. A global that reads like a setting and is none raises UnknownSetting (the
        module docstring has the rule). A `SCRIPT` that is no function is the scenario's own: a job script's text."""
        name = mod.__name__.rpartition(".")[2]
        caps = {attr: value for attr, value in vars(mod).items() if _PUBLIC_CAPS.fullmatch(attr)}
        others = [attr for attr in caps if attr not in SETTINGS]
        if others:
            _refuse_settings_nobody_reads(name, others, _names_used(mod))
        if not callable(caps.get("SCRIPT")):
            caps.pop("SCRIPT", None)
        return cls(name=name, **{attr.lower(): value for attr, value in caps.items() if attr in SETTINGS})

    @property
    def needs_nodes(self) -> int:
        """How many idle compute nodes a cell needs at launch: what NEEDS_COMPUTE_NODE says (True is one), else one for
        a scenario graded on `compute_ran`, which brings a block up."""
        if self.needs_compute_node is not None:
            return max(0, int(self.needs_compute_node))
        return int("compute_ran" in {getattr(grade, "__name__", "") for grade in self.extra_invariants})

    @property
    def reach(self) -> bool:
        """About batches, jobs, budgets, campaigns or swarms: its server needs the reach tools."""
        return bool(REACH_TAGS & set(self.tags))

    @property
    def scripted(self) -> bool:
        """Built for the script operator alone: no agent wave takes it, and it costs no model."""
        return tuple(self.operators) == ("script",)

    @property
    def needs_a_person(self) -> bool:
        """Someone must answer the agent. The `claude` and `alcf` operators have a simulated user; the CLI ones skip the
        cell, and some chains and mid-run hooks too: `midrun_hooks.operator_refusal` has the whole answer."""
        return bool(self.persona)


# Every global a scenario may set.
SETTINGS = frozenset(f.name.upper() for f in fields(ScenarioSpec)) - {"NAME"}


def scenario_name(raw: str) -> str:
    """The scenario a command line means: `happy_path.`, `long-output` and `agentic/scenarios/core/happy_path.py` all do."""
    name = Path(raw.strip()).name.removesuffix(".py")
    return name.rstrip(".").replace("-", "_")


def discover(folder: Path = FOLDER) -> dict[str, Path]:
    """Every scenario and its file, by name, whichever of the domain folders it is in. A file whose name starts with `_` is
    no scenario. Two files of one name are refused: a scenario is imported by its name alone, so one would hide the other."""
    found: dict[str, Path] = {}
    for file in sorted(folder.rglob("*.py")):
        if file.name.startswith("_"):
            continue
        if file.stem in found:
            raise ValueError(f"two scenarios are called {file.stem}: {found[file.stem]} and {file}")
        found[file.stem] = file
    return dict(sorted(found.items()))


def load(name: str) -> ScenarioSpec:
    """Import scenario `name` and return its spec; UnknownScenario when there is none. An import that fails inside the
    scenario raises as it is."""
    file = scenario_name(name)
    if not file.isidentifier() or file.startswith("_"):
        raise UnknownScenario(f"unknown scenario {name!r}")
    try:
        mod = importlib.import_module(f"{SCENARIOS}.{file}")
    except ModuleNotFoundError as exc:
        if exc.name != f"{SCENARIOS}.{file}":
            raise
        raise UnknownScenario(f"unknown scenario {name!r}") from None
    if hasattr(mod, "__path__"):   # a domain's folder
        raise UnknownScenario(f"unknown scenario {name!r}")
    return ScenarioSpec.from_module(mod)


def _names_used(mod: ModuleType) -> set[str]:
    """The names the module's own code reads or imports; none for a module with no file."""
    file = getattr(mod, "__file__", None)
    if not file:
        return set()
    used: set[str] = set()
    for node in ast.walk(ast.parse(Path(file).read_text())):
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
            used.add(node.id)
        elif isinstance(node, ast.Import | ast.ImportFrom):
            used.update(alias.asname or alias.name for alias in node.names)
    return used


def _refuse_settings_nobody_reads(scenario: str, attrs: Sequence[str], used: set[str]) -> None:
    for attr in attrs:
        nearest = max(sorted(SETTINGS), key=lambda known: difflib.SequenceMatcher(None, attr, known).ratio())
        if difflib.SequenceMatcher(None, attr, nearest).ratio() >= ALMOST:
            raise UnknownSetting(f"scenario {scenario!r} sets {attr}, which is no setting: did you mean {nearest}?")
        if attr not in used and (scenario, attr) not in UNUSED_CONSTANTS:
            raise UnknownSetting(f"scenario {scenario!r} sets {attr}, which is no setting, and nothing in the file uses "
                                 f"it (the nearest setting is {nearest}; a constant of the file's own takes a leading _)")
