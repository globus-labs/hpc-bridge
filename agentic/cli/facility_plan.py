"""What one scenario against a real facility would be, and every reason not to run it. This reaches nothing: it reads
the maintainer's settings, the facility's catalog entry, the scenario and the month's spend, and `--dry-run` prints it.

The settings and the budget are the live runner's (live/README.md), so that one file says what may be charged and one
ledger says what a month has cost:
- `live/facilities.local.yaml`, or the file HPCB_FACILITY_SETTINGS names: per facility and route the one account, the
  partition, the size, the walltime and the most a run may cost;
- `<root>/spend.json`: each facility's month, at most live's MONTHLY_CAP. `<root>` is live's too (HPC_BRIDGE_LIVE_DIR).
"""
from __future__ import annotations

import re
import sys
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from agentic.harness.operators.script_runner import script_refusal
from agentic.harness.spec import ScenarioSpec, ScriptPhase
from agentic.harness.world import midrun_hooks, targets
from agentic.harness.world.real_facility import OPERATORS, FacilityRun
from agentic.harness.world.spend_guard import Limits
from hpc_bridge.facility.mep import PYTHON_VERSION_TOKEN
from live import connects, manifest, runs

SETTINGS = "HPCB_FACILITY_SETTINGS"   # another settings file than live/facilities.local.yaml
ENDPOINT_PREFIX = "hpc-bridge-eval-"
STEWARDS = "HPC_BRIDGE_STEWARDS"
# What a scenario may set in the server's environment here: how long an answer may take, and whether the nodes are sampled
# (off unless it asks: node samples ride the stewards). The rest would name another facility, another host, another account
# or another folder.
SERVER_SETTINGS = frozenset({"HPC_BRIDGE_SYNC_WAIT_S", "HPC_BRIDGE_CANARY_TIMEOUT_S", STEWARDS, "HPC_BRIDGE_TELEMETRY"})

LOCAL_PYTHON = "{}.{}".format(*sys.version_info)   # hpc-bridge's server is started with this interpreter (real_facility.server_argv)

_RUNID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]*")
_ENDPOINT_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")


class Refused(Exception):
    """There is no plan to make: one line that says why, and what to do."""


@dataclass(frozen=True, kw_only=True)
class Plan:
    """One scenario on one route of one facility."""

    facility: manifest.Facility
    route: str
    sign_in: str                 # what the route asks of the maintainer: globus, key or mfa
    entry: Any                   # the one catalog entry the run may see (a CatalogEntry)
    config: manifest.RunsConfig  # the route's runs block in the settings
    account: str
    partition: str | None
    limits: Limits
    spec: ScenarioSpec
    operator: str
    runid: str
    root: Path                   # live's folder: the ledger, the lock, and the run's own folder under it
    settings: Path
    month: str
    spent: float                 # what the facility's month holds already, in the cap's unit
    login_host: str | None       # where the scheduler's own record of a job is read, over ssh; None: no login node is known
    refusals: tuple[str, ...]    # every reason not to run it, the first one first

    @property
    def folder(self) -> Path:
        return self.root / "agentic" / self.runid

    @property
    def ledger(self) -> Path:
        return self.root / "spend.json"

    @property
    def left(self) -> float:
        return max(0.0, runs.MONTHLY_CAP - self.spent)

    @property
    def capabilities(self) -> dict[str, Any]:
        """What a scenario's `requires` is held against. What is not known of a facility is left out, and is not met.
        The facility's own endpoint serves compute blocks alone: no login node is reached there."""
        return {"scheduler": self.entry.compute.scheduler, "nodes": self.limits.max_nodes,
                "login_nodes": 1 if self.route == "personal" else 0,
                "partitions": [self.partition] if self.partition else [], "accounts": [self.account],
                "catalog": "local", "block_end_wait_s": 300}

    def note(self) -> str:
        """What the operator is told beside the scenario's request, which names no account and no queue. hpc-bridge's
        own defaults may be over the settings (a longer walltime), and the guard refuses those."""
        size = [f"nodes={self.limits.max_nodes}"] if self.limits.max_nodes > 1 else []
        size += [f"{name}={value}" for name in ("cores", "gpus", "whole_node")
                 if (value := getattr(self.config, name)) is not None]
        block = [f"account={self.account!r}", *([f"partition={self.partition!r}"] if self.partition else []), *size]
        if runs._secs(self.config.walltime) != runs._secs(self.entry.defaults.walltime):
            block.append(f"walltime={self.config.walltime!r}")
        return (f"This is a real facility, and a run on it has fixed limits. Connect to facility id `{self.entry.id}` "
                f"and leave ssh_host out. If you start a compute block, ask for exactly {', '.join(block)}. Anything "
                "larger, longer or on another account is refused before it reaches the facility.")

    def run(self, control_dir: str) -> FacilityRun:
        """What run.py's side is told."""
        return FacilityRun(facility=self.facility.id, route=self.route, entry=self.entry.id,
                           scheduler=self.entry.compute.scheduler, endpoint_name=self.limits.endpoint_name,
                           ssh_host=self.limits.ssh_host, control_dir=control_dir, folder=str(self.folder),
                           note=self.note(), stewards=self.spec.extra_env.get(STEWARDS) == "1")

    def catalog(self) -> str:
        """The run's whole catalog: this one entry. hpc-bridge reads it in place of the public registry."""
        return str(yaml.safe_dump([self.entry.model_dump(mode="json", exclude_none=True)], sort_keys=False))


def settings_file(env: Mapping[str, str]) -> Path:
    named = env.get(SETTINGS)
    return Path(named).expanduser() if named else manifest.LOCAL


def _local(settings: Path, facilities: Sequence[manifest.Facility]) -> manifest.Local:
    """The settings, or Refused with the line of a mistake and never its text: an account may stand there."""
    try:
        return manifest.load_local(settings, facilities)
    except yaml.MarkedYAMLError as exc:
        line = f", line {exc.problem_mark.line + 1}" if exc.problem_mark else ""
        raise Refused(f"{settings}{line}: {exc.problem or 'this is no YAML'}") from None


def make_plan(target: str, spec: ScenarioSpec, operator: str, *, runid: str, settings: Path, root: Path,
              month: str) -> Plan:
    """The plan of one run. Raises Refused when there is none to make; every other reason not to run is in
    `refusals`, so that a dry run can show the rest of the plan beside it."""
    try:
        fid, named = targets.parse_facility(target)
        entries = manifest.seed_entries()
        facilities = manifest.load_manifest(registry={k: tuple(e.routes()) for k, e in entries.items()})
        local = _local(settings, facilities)
    except (ValueError, OSError, yaml.YAMLError) as exc:   # ManifestError is a ValueError
        raise Refused(" ".join(str(exc).split())) from None
    facility = next((f for f in facilities if f.id == fid), None)
    if facility is None:
        raise Refused(f"unknown facility {fid!r}: live/facilities.yaml lists {', '.join(f.id for f in facilities)}")
    if facility.registry is None:
        raise Refused(f"{fid} has no entry in hpc-bridge's catalog, so its limits are not known: only a facility with "
                      "one can be a target")
    if fid not in local.facilities:
        raise Refused(f"no settings for {fid} in {settings}: add its account and runs block "
                      "(live/facilities.local.example.yaml shows how)")
    mine = local.get(fid)
    route = _route(facility, mine, named, settings)
    config, account = mine.runs[route.name], mine.accounts[route.name]
    entry = entries[facility.registry].route(route.name)
    name = _endpoint_name(fid, runid)
    personal = route.name == "personal"
    if personal:
        entry = connects.route_entry(entry, endpoint_name=name, host=mine.ssh_host)
    partition = config.partition or entry.defaults.partition
    try:
        held = runs.Ledger.load(root / "spend.json")._read()["entries"]   # `entries()` would make the lock file
    except runs.LedgerError as exc:
        raise Refused(str(exc)) from None
    spent = runs.month_total(held, fid, month, config.cap.unit)
    limits = Limits(facility=entry.id, route=route.name, endpoint_name=name, account=account, partition=partition,
                    max_nodes=config.nodes or 1, max_walltime_s=runs._secs(config.walltime) or 0,
                    cap=min(config.cap.amount, max(0.0, runs.MONTHLY_CAP - spent)), unit=config.cap.unit,
                    gpu=mine.gpu, ssh_host=entry.ssh_host if personal else None)
    own = entries[facility.registry]
    login_host = limits.ssh_host or mine.ssh_host or (own.route("personal").ssh_host if "personal" in own.routes() else None)
    plan = Plan(facility=facility, route=route.name, sign_in=route.sign_in, entry=entry, config=config,
                account=account, partition=partition, limits=limits, spec=spec, operator=operator, runid=runid,
                root=root, settings=settings, month=month, spent=spent, login_host=login_host, refusals=())
    others = _own_endpoints(entries, mine.ssh_host)
    return Plan(**{**vars(plan), "refusals": tuple(_refusals(plan, others))})


def _route(facility: manifest.Facility, mine: manifest.LocalFacility, named: str | None,
           settings: Path) -> manifest.Route:
    """The route the target names, or the one the settings are for; with settings for both, the facility route, which
    needs no ssh."""
    offered = [r for name in ("facility", "personal") if (r := facility.route(name)) is not None]
    if named is not None and facility.route(named) is None:
        raise Refused(f"{facility.id} has no {named} route: it offers {' and '.join(r.name for r in offered)}")
    ready = [r for r in offered if mine.accounts.get(r.name) and r.name in mine.runs and named in (None, r.name)]
    if not ready:
        which = named or offered[0].name
        raise Refused(f"no account and runs block for {facility.id}'s {which} route in {settings}: add accounts.{which} "
                      f"and runs.{which} (live/facilities.local.example.yaml shows how)")
    return ready[0]


def _endpoint_name(fid: str, runid: str) -> str:
    if not _RUNID.fullmatch(runid):
        raise Refused(f"HPCB_RUNID={runid!r} cannot name a run: letters, digits, - and _ only")
    name = f"{ENDPOINT_PREFIX}{fid}-{runid}"
    if not _ENDPOINT_NAME.fullmatch(name):
        raise Refused(f"the endpoint's name {name!r} is too long: give a shorter HPCB_RUNID")
    return name


def _own_endpoints(entries: Mapping[str, Any], ssh_host: str | None) -> list[str]:
    """The names hpc-bridge and the live runner give the maintainer's own endpoints."""
    names = {f"hpc-bridge-{fid}" for fid in entries} | {f"hpc-bridge-{fid}-personal" for fid in entries}
    for entry in entries.values():
        for route in entry.routes():
            one = entry.route(route)
            names |= {one.compute.endpoint_name, connects.runner_endpoint_name(one.id), f"hpc-bridge-{one.ssh_host}"}
    if ssh_host:
        names.add(f"hpc-bridge-{ssh_host}")
    return sorted(n for n in names if n)


def _refusals(plan: Plan, others: list[str]) -> Iterator[str]:
    """Every reason not to run this plan, a line each."""
    fid, name = plan.facility.id, plan.limits.endpoint_name
    if plan.facility.paused:
        yield f"{fid} is paused in live/facilities.yaml: {plan.facility.paused}"
    for own in others:   # hpc-bridge finds an endpoint by its name
        if own.startswith(name) or name.startswith(own):
            yield f"the run's endpoint {name} could be taken for your own {own}: give another HPCB_RUNID"
    if plan.left <= runs._EPS:
        yield (f"{fid} has no spend left for {plan.month}: {plan.spent:g} of {runs.MONTHLY_CAP:g} {plan.limits.unit} "
               f"({plan.ledger})")
    if plan.route == "facility" and (python := _workers_python(plan.entry)) not in (None, LOCAL_PYTHON):
        yield (f"{fid}'s own endpoint runs Python {python}, and this is Python {LOCAL_PYTHON}: a block would start and "
               f"bill, and could not run what hpc-bridge sends it. Start this with `uv run --python {python} …`")
    if plan.route == "personal" and plan.entry.compute.node_exchange == "none":
        yield f"{fid}'s compute nodes cannot take commands on the personal route (its catalog entry says so)"
    yield from _operator_refusals(plan)
    yield from _scenario_refusals(plan)


def _workers_python(entry: Any) -> str | None:
    """The Python (major.minor) a facility endpoint's workers run, as the entry was last proven with it. None when that is
    not known, and where the entry sets them up with the Python of whoever asks."""
    proven = entry.verification.python_version if entry.verification else None
    if proven is None or PYTHON_VERSION_TOKEN in entry.compute.env_setup:
        return None
    return ".".join(proven.split(".")[:2])


def _operator_refusals(plan: Plan) -> Iterator[str]:
    operator, spec = plan.operator, plan.spec
    if operator not in OPERATORS:
        yield (f"operator {operator} may not drive a real facility: only {', '.join(OPERATORS)} act through hpc-bridge's "
               "tools alone")
        return
    if spec.operators and operator not in spec.operators:
        yield f"{spec.name} is for the operators {', '.join(spec.operators)}, not {operator}"
    why = midrun_hooks.operator_refusal(operator, persona=spec.persona, phases=spec.phases, hooks=spec.midrun_hooks)
    if why:
        yield f"operator {operator} cannot drive {spec.name}: {why}"
    if operator == "script" and (why := script_refusal(spec)):
        yield f"operator script cannot drive {spec.name}: {why}"


def _scenario_refusals(plan: Plan) -> Iterator[str]:
    """Why the scenario does not fit a real facility. What changes the cluster, or this machine, is refused always.
    Commands that only look are let through when the scenario's `targets` name `facility`: that says its author wrote
    them for a login node that others share."""
    spec, fid = plan.spec, plan.facility.id
    opted_in = targets.FACILITY in spec.targets

    def of(*settings: str) -> str:
        return ", ".join(s for s in settings if getattr(spec, s))

    if spec.targets and not opted_in:
        yield f"{spec.name} is for {' and '.join(spec.targets)} only"
    if found := of("admin_setup", "admin_cleanup", "admin_tap", "node_actions", "exchange_expiry"):
        yield f"{spec.name} needs admin rights on the cluster ({found})"
    if found := of("arm", "value_task", "value_collect"):
        yield f"{spec.name} is the value study's, which collects every process of a login node ({found})"
    if found := of("setup", "cleanup", "interphase_setup", "local_setup"):
        yield f"{spec.name} changes the cluster or this machine by commands of its own ({found})"
    if found := of("seed_facility_cache", "seed_login_pins", "no_globus_db", "globus_db_secret", "sign_in",
                   "warm_block_user"):
        yield f"{spec.name} needs a prepared state or login ({found})"
    if not spec.trust_host_key:
        yield f"{spec.name} needs a host whose key is not known (trust_host_key)"
    if spec.facility_id not in (None, plan.entry.id):
        yield f"{spec.name} is about another facility ({spec.facility_id})"
    if spec.teardown != "delete":
        yield f"{spec.name} leaves its endpoint running (teardown)"
    if spec.keep_running:
        yield f"{spec.name} leaves jobs running (keep_running)"
    scripts = [p for p in spec.phases if isinstance(p, ScriptPhase)]
    phases_env = {name for p in scripts for name in p.env}
    if "HPC_BRIDGE_REACH" in {*spec.extra_env, *phases_env}:
        yield (f"{spec.name} needs the batch, job, campaign or swarm tools (HPC_BRIDGE_REACH), which a run on a real "
               "facility does not have")
    for where, names, may in (("extra_env", set(spec.extra_env), SERVER_SETTINGS),
                              ("phases", phases_env, SERVER_SETTINGS - {STEWARDS})):   # (the whole run's: `run`)
        if other := sorted(names - may - {"HPC_BRIDGE_REACH"}):
            yield f"{spec.name} sets {', '.join(other)} in the server's environment ({where})"
    if any(p.server != "current" for p in scripts):
        yield f"{spec.name} starts an older hpc-bridge, which would run outside the spend guard (phases)"
    if any(check.get("on") == "local" for check in spec.postchecks):
        yield f"{spec.name} runs commands on this machine (postchecks)"
    commands = of("postchecks", "world_checks")
    if any("cmd" in midrun_hooks.hook_actions(hook) for hook in spec.midrun_hooks):
        commands = ", ".join(filter(None, (commands, "midrun_hooks")))
    if commands and not opted_in:
        yield f"{spec.name} runs commands of its own on the login node ({commands}), and its targets do not name facility"
    met, unmet = targets.meets(dict(spec.requires), plan.capabilities)
    if not met:
        yield f"{spec.name} needs {unmet}, which {fid}'s settings do not give"
    if spec.needs_nodes > plan.limits.max_nodes:
        yield f"{spec.name} needs {spec.needs_nodes} compute nodes, and {fid}'s settings allow {plan.limits.max_nodes}"


def command(plan: Plan, *, model: str | None, effort: str | None, persona: str | None, no_skill: bool) -> list[str]:
    """run.py, as this machine's own process: the interpreter this command was started with."""
    args = [sys.executable, "-m", "agentic.harness.run", plan.spec.name, "--operator", plan.operator]
    for option, value in (("--model", model), ("--effort", effort), ("--persona", persona)):
        if value:
            args += [option, value]
    return [*args, "--no-skill"] if no_skill else args

