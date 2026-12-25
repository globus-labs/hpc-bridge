"""The facility list (`live/facilities.yaml`, committed: public facts only) and the maintainer's own file beside it
(`live/facilities.local.yaml`, gitignored: SSH hosts, accounts, GPU opt-in, and each route's runs block — the small
billed block the runs level may start there and its cap, `RunsConfig`).

The committed manifest names each facility's registry id (or null for a cluster brought as your own), its routes with
how each signs in (`globus`, `key`, `mfa`), the levels that apply, and at most its public login host; and what the
status page shows of it: its short name (`short`), the organisation that runs its own endpoint (`org`), and per route
one reviewed line of what a reader needs to use it (`needs`), the only way such text reaches the public branch. Anything
per-user is refused there with a pointer to the local file: the repository is public (the maintainer's rule,
2026-12-09: no project id in the repo). A registry id is checked against the registry's seed in this checkout
(`src/hpc_bridge/catalog/seed`), whose routes it must offer.
"""
from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from live import public
from live.status import LEVELS, ROUTES

LIVE = Path(__file__).resolve().parent
MANIFEST = LIVE / "facilities.yaml"
LOCAL = LIVE / "facilities.local.yaml"
SIGN_IN = ("globus", "key", "mfa")
FACILITY_KEYS = {"id", "name", "short", "org", "registry", "routes", "levels", "login_host", "paused", "details",
                 "needs"}
# per-user: never in the committed manifest, at any depth
PRIVATE_KEYS = {"account", "accounts", "alias", "aliases", "ssh_alias", "ssh_host", "host", "user", "username",
                "login", "login_name", "project", "projects", "allocation", "allocations", "gpu", "charge", "email"}
LOCAL_KEYS = {"ssh_host", "accounts", "gpu", "runs"}
# a route's runs block (stage 2): the small billed block it may start, and the most it may cost; `job`: the one tiny
# submit_job job a `--stewards` sweep adds on an SSH route (live/steward_checks.py)
RUNS_KEYS = {"partition", "cores", "gpus", "whole_node", "nodes", "walltime", "cap", "queue_wait_min", "job"}
JOB_KEYS = {"partition", "cores", "gpus", "memory_gb", "walltime", "cap"}
# the stewards sweep's job, `sleep 60; hostname`: 3 minutes, and at most 5 (the maintainer, 2026-12-25), the shortest
# that ALCF's queues take (`resources_min.walltime`)
JOB_WALLTIME = "00:03:00"
JOB_WALLTIME_MAX = "00:05:00"
JOB_CORES_MAX = 4
JOB_GPUS_MAX = 1
JOB_MEMORY_MAX_GB = 8.0
_JOB_MAX_MIN = int(JOB_WALLTIME_MAX[:2]) * 60 + int(JOB_WALLTIME_MAX[3:5])
UNITS = ("SU", "GPU-hours", "node-hours")
_UNIT_WORDS = {"SU": "SU", "GPU-hours": "GPU-hours", "GPU-h": "GPU-hours", "node-hours": "node-hours",
               "node-h": "node-hours"}
RUN_CAP_MAX = 2.0          # the standing budget (L5): at most 2 SU or node-hours a run
# The block's check needs under a minute, and a short job backfills sooner; waiting in the queue is free, and the first
# billed sweep (2026-12-12) lost Delta and Expanse to queues longer than 30 minutes (the maintainer, 2026-12-12).
DEFAULT_WALLTIME = "00:05:00"
DEFAULT_QUEUE_WAIT_MIN = 90
_CAP = re.compile(r"^(?P<n>\d+(?:\.\d+)?)\s+(?P<u>[A-Za-z-]+)$")
_WALLTIME = re.compile(r"^(?P<h>\d{2}):(?P<m>[0-5]\d):00$")
PARTITION = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")   # a partition or queue name (runs.py's commands too)
# a brought cluster's manifest may correct the probe's proposal with public settings only
_NOT_DETAILS = {"ssh_host", "env_setup", "endpoint_name"}
_ID = re.compile(r"^[a-z0-9][a-z0-9-]{0,39}$")


class ManifestError(ValueError):
    pass


@dataclass(frozen=True)
class Route:
    name: str      # facility | personal
    sign_in: str   # globus | key | mfa


@dataclass(frozen=True)
class Facility:
    id: str
    name: str
    registry: str | None
    routes: tuple[Route, ...]
    levels: tuple[str, ...]
    order: int
    login_host: str | None = None
    paused: str | None = None
    details: Mapping[str, Any] = field(default_factory=dict)
    short: str | None = None                                  # the tile's pill and `connect to <short>` (else name)
    org: str | None = None                                    # "<org>'s own endpoint" on the status page
    needs: Mapping[str, str] = field(default_factory=dict)    # route -> what a reader needs to use it

    def route(self, name: str) -> Route | None:
        return next((r for r in self.routes if r.name == name), None)


@dataclass(frozen=True)
class Cap:
    """The most one route's runs block may cost, in the unit its facility charges in."""
    amount: float
    unit: str        # SU | GPU-hours | node-hours

    def __str__(self) -> str:
        return f"{self.amount:g} {self.unit}"


@dataclass(frozen=True)
class JobConfig:
    """The `--stewards` sweep's one tiny job on an SSH route (a runs block's `job: {…}`): `sleep 60; hostname` through
    submit_job, JOB_WALLTIME by default and at most JOB_WALLTIME_MAX, its own cap (default: the block's), booked in the
    month as a block is. The partition defaults to the block's; the size to one core. A size only where the steward rule needs it: a GPU where
    the partition refuses a job that asks none (Delta), more cores or memory where one core's share is under the
    1000 MB a job needs to carry its node's steward process (stewards.STEWARD_MIN_MEM_MB)."""
    cap: Cap | None = None
    partition: str | None = None
    cores: int = 1
    gpus: int | None = None
    memory_gb: float | None = None
    walltime: str = JOB_WALLTIME


@dataclass(frozen=True)
class RunsConfig:
    """One route's runs block (the local file's `runs: {route: …}`): what ensure_endpoint_up is asked for — a
    partition (default: the registry route's), a size (default: the route's), a walltime — and its cap. The queue
    budget: how long the block may wait to start before it is stopped. `job`: the stewards sweep's job (None: its
    defaults)."""
    cap: Cap
    partition: str | None = None
    cores: int | None = None
    gpus: int | None = None
    whole_node: bool | None = None
    nodes: int | None = None
    walltime: str = DEFAULT_WALLTIME
    queue_wait_min: int = DEFAULT_QUEUE_WAIT_MIN
    job: JobConfig | None = None

    def the_job(self) -> JobConfig:
        """The stewards sweep's job for this route: as configured, its cap the block's where none is given."""
        job = self.job or JobConfig()
        return job if job.cap is not None else JobConfig(cap=self.cap, partition=job.partition, cores=job.cores,
                                                         gpus=job.gpus, memory_gb=job.memory_gb,
                                                         walltime=job.walltime)


@dataclass(frozen=True)
class LocalFacility:
    ssh_host: str | None = None
    accounts: Mapping[str, str] = field(default_factory=dict)   # route -> account (stage 2: connects never charges)
    gpu: bool = False
    runs: Mapping[str, RunsConfig] = field(default_factory=dict)   # route -> its runs block (stage 2)


@dataclass(frozen=True)
class Local:
    facilities: Mapping[str, LocalFacility] = field(default_factory=dict)
    scrub: tuple[str, ...] = ()

    def get(self, fid: str) -> LocalFacility:
        return self.facilities.get(fid) or LocalFacility()

    def accounts(self) -> set[str]:
        return {a for f in self.facilities.values() for a in f.accounts.values()}

    def hosts(self) -> set[str]:
        return {f.ssh_host for f in self.facilities.values() if f.ssh_host}


def seed_entries() -> dict[str, Any]:
    """The registry's entries as this checkout's seed writes them (what the runner connects: the code under test),
    by id."""
    from hpc_bridge.catalog import entry as entry_mod
    from hpc_bridge.catalog.entry import CatalogEntry

    seed = Path(entry_mod.__file__).resolve().parent / "seed"
    out: dict[str, Any] = {}
    for f in sorted(seed.glob("*.yaml")):
        for row in yaml.safe_load(f.read_text()) or []:
            if isinstance(row, dict) and row.get("id"):
                out[row["id"]] = CatalogEntry.model_validate(row)
    return out


def registry_routes() -> dict[str, tuple[str, ...]]:
    return {eid: tuple(e.routes()) for eid, e in seed_entries().items()}


def _private_keys(o: Any, where: str) -> None:
    if isinstance(o, dict):
        for k, v in o.items():
            if str(k) in PRIVATE_KEYS:
                raise ManifestError(f"{where}: `{k}` is per-user: it belongs in live/facilities.local.yaml, never in "
                                    "the committed manifest (the repository is public)")
            _private_keys(v, where)
    elif isinstance(o, list):
        for v in o:
            _private_keys(v, where)


def _host(v: Any, what: str) -> str:
    from hpc_bridge.models import validate_host

    try:
        return validate_host(str(v))
    except ValueError as exc:
        raise ManifestError(f"{what}: {exc}") from None


def _facility(raw: Any, order: int, registry: Mapping[str, Sequence[str]]) -> Facility:
    if not isinstance(raw, dict):
        raise ManifestError(f"facility #{order + 1}: a mapping, not {type(raw).__name__}")
    fid = str(raw.get("id", ""))
    where = f"facility {fid or '#' + str(order + 1)}"
    _private_keys(raw, where)
    unknown = set(raw) - FACILITY_KEYS
    if unknown:
        raise ManifestError(f"{where}: unknown key(s) {sorted(unknown)} (known: {sorted(FACILITY_KEYS)})")
    if not _ID.fullmatch(fid):
        raise ManifestError(f"{where}: `id` must match {_ID.pattern}")
    name = raw.get("name")
    if not isinstance(name, str) or not public.NAME.fullmatch(name.strip()):
        raise ManifestError(f"{where}: `name` is required, and published: letters, digits, spaces and . ( ) + - "
                            f"only ({public.NAME.pattern})")
    reg = raw.get("registry")
    if reg is not None and str(reg) not in registry:
        raise ManifestError(f"{where}: registry id {reg!r} is not in the registry's seed (have: {sorted(registry)})")
    routes_raw = raw.get("routes")
    if not isinstance(routes_raw, dict) or not routes_raw:
        raise ManifestError(f"{where}: `routes` maps each route to its sign-in kind, e.g. {{personal: mfa}}")
    routes = []
    for r in ROUTES:   # the facility's own endpoint first: it needs no SSH, so a personal teardown comes last
        if r not in routes_raw:
            continue
        kind = routes_raw[r]
        if kind not in SIGN_IN or (r == "facility") != (kind == "globus"):
            raise ManifestError(f"{where}: route {r!r} has sign-in kind {kind!r}: a facility route signs in with "
                                "`globus`, a personal one with `key` or `mfa`")
        routes.append(Route(r, kind))
    if set(routes_raw) - set(ROUTES):
        raise ManifestError(f"{where}: unknown route(s) {sorted(set(routes_raw) - set(ROUTES))} (routes: {ROUTES})")
    offered = tuple(registry[str(reg)]) if reg is not None else ("personal",)
    missing = [r.name for r in routes if r.name not in offered]
    if missing:
        why = (f"the registry's {reg!r} offers {list(offered)}" if reg is not None
               else "a cluster brought as your own has the personal route only")
        raise ManifestError(f"{where}: route(s) {missing} not offered: {why}")
    levels = raw.get("levels")
    if (not isinstance(levels, list) or "connects" not in levels or set(levels) - set(LEVELS)
            or len(set(levels)) != len(levels)):
        raise ManifestError(f"{where}: `levels` lists the levels that apply, connects first (of {list(LEVELS)})")
    details = raw.get("details") or {}
    if details:
        from hpc_bridge.models import FacilityDetails

        if reg is not None:
            raise ManifestError(f"{where}: `details` corrects a brought cluster's proposal; a registry entry has none")
        bad = set(details) - (set(FacilityDetails.model_fields) - _NOT_DETAILS)
        if bad:
            raise ManifestError(f"{where}: `details` key(s) {sorted(bad)} are not public settings of a cluster")
    short = _published_name(raw.get("short"), f"{where}: `short`")
    org = _published_name(raw.get("org"), f"{where}: `org`")
    needs = _needs(raw.get("needs"), [r.name for r in routes], where)
    login_host = raw.get("login_host")
    paused = raw.get("paused")
    return Facility(id=fid, name=name.strip(), registry=None if reg is None else str(reg), routes=tuple(routes),
                    levels=tuple(lv for lv in LEVELS if lv in levels), order=order,
                    login_host=_host(login_host, f"{where} login_host") if login_host else None,
                    paused=str(paused).strip() if paused else None, details=dict(details), short=short, org=org,
                    needs=needs)


def _published_name(v: Any, what: str) -> str | None:
    """An optional name the status page and the tile show (`short`, `org`), checked as the public schema will."""
    if v is None:
        return None
    if not (isinstance(v, str) and public.NAME.fullmatch(v.strip())):
        raise ManifestError(f"{what} is published: letters, digits, spaces and . ( ) + - only ({public.NAME.pattern})")
    return v.strip()


def _needs(raw: Any, routes: Sequence[str], where: str) -> dict[str, str]:
    """Each route's needs line: what a reader needs to use it (an account, a project to charge, how it signs in),
    public facts only, reviewed here; STATUS.md shows it, and the allow-list publishes no other."""
    if not isinstance(raw, dict) or set(raw) != set(routes):
        raise ManifestError(f"{where}: `needs` gives each route ({', '.join(routes)}) one line: what a reader needs "
                            "to use it, public facts only")
    out = {}
    for r in routes:
        line = raw[r]
        if not (isinstance(line, str) and public.NEEDS.fullmatch(line.strip())):
            raise ManifestError(f"{where}: needs.{r} is published on the status page: one line of letters, digits, "
                                f"spaces and . , ; : ' ( ) + - only, at most 200 ({public.NEEDS.pattern})")
        out[r] = line.strip()
    return out


def parse_manifest(data: Any, *, registry: Mapping[str, Sequence[str]]) -> list[Facility]:
    """The facilities of a manifest document; ManifestError for anything it should not hold."""
    if not isinstance(data, dict) or set(data) != {"facilities"} or not isinstance(data["facilities"], list):
        raise ManifestError("the manifest holds one key, `facilities`: a list (unknown top-level keys refused)")
    out = [_facility(raw, i, registry) for i, raw in enumerate(data["facilities"])]
    seen: set[str] = set()
    for f in out:
        if f.id in seen:
            raise ManifestError(f"facility {f.id} is listed twice")
        seen.add(f.id)
    return out


def load_manifest(path: Path = MANIFEST, *, registry: Mapping[str, Sequence[str]] | None = None) -> list[Facility]:
    return parse_manifest(yaml.safe_load(path.read_text()), registry=registry_routes() if registry is None
                          else registry)


def parse_local(data: Any, facilities: Sequence[Facility]) -> Local:
    """The maintainer's local file; ManifestError for a facility the manifest lacks or a key it does not know."""
    if data is None:
        return Local()
    if not isinstance(data, dict) or set(data) - {"facilities", "scrub"}:
        raise ManifestError("the local file holds `facilities` (by id) and `scrub` (a list): unknown top-level keys "
                            "refused")
    by_id = {f.id: f for f in facilities}
    out: dict[str, LocalFacility] = {}
    for fid, raw in (data.get("facilities") or {}).items():
        where = f"live/facilities.local.yaml: {fid}"
        if fid not in by_id:
            raise ManifestError(f"{where}: no such facility in the manifest")
        raw = raw or {}
        if not isinstance(raw, dict) or set(raw) - LOCAL_KEYS:
            raise ManifestError(f"{where}: unknown key(s) (known: {sorted(LOCAL_KEYS)})")
        accounts = raw.get("accounts") or {}
        if not isinstance(accounts, dict):
            raise ManifestError(f"{where}: `accounts` maps a route to its account")
        names = {r.name for r in by_id[fid].routes}
        if set(accounts) - names:
            raise ManifestError(f"{where}: `accounts` names a route it does not have ({sorted(set(accounts) - names)})")
        host = raw.get("ssh_host")
        gpu = bool(raw.get("gpu"))
        out[fid] = LocalFacility(ssh_host=_host(host, f"{where} ssh_host") if host else None,
                                 accounts={str(k): str(v) for k, v in accounts.items()}, gpu=gpu,
                                 runs=_runs_blocks(raw.get("runs"), names, gpu, where))
    scrub = data.get("scrub") or []
    if not isinstance(scrub, list):
        raise ManifestError("live/facilities.local.yaml: `scrub` is a list of strings")
    return Local(facilities=out, scrub=tuple(str(s) for s in scrub))


def _runs_blocks(raw: Any, routes: set[str], gpu: bool, where: str) -> dict[str, RunsConfig]:
    """A facility's `runs` (route -> its block), each checked: a cap within the standing budget (L5: at most
    RUN_CAP_MAX a run, in SU, GPU-hours or node-hours), a GPU only where the facility is opted in (`gpu: true`), a
    walltime in whole minutes (HH:MM:00), positive whole sizes."""
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise ManifestError(f"{where}: `runs` maps a route to its block ({{partition, cores, …, cap}})")
    if set(raw) - routes:
        raise ManifestError(f"{where}: `runs` names a route it does not have ({sorted(set(raw) - routes)})")
    return {str(route): _runs_block(block, gpu, f"{where} runs.{route}") for route, block in raw.items()}


def _runs_block(raw: Any, gpu: bool, where: str) -> RunsConfig:
    if not isinstance(raw, dict):
        raise ManifestError(f"{where}: `runs` maps a route to its block ({{partition, cores, …, cap}})")
    if set(raw) - RUNS_KEYS:
        raise ManifestError(f"{where}: unknown key(s) {sorted(set(raw) - RUNS_KEYS)} (known: {sorted(RUNS_KEYS)})")
    cap = _cap(raw.get("cap"), where)
    unit = cap.unit
    sizes: dict[str, Any] = {}
    for key, least in (("cores", 1), ("gpus", 0), ("nodes", 1), ("queue_wait_min", 1)):
        v = raw.get(key)
        if v is not None and not (isinstance(v, int) and not isinstance(v, bool) and least <= v <= 10_000):
            raise ManifestError(f"{where}: `{key}` is a whole number, at least {least}")
        sizes[key] = v
    whole = raw.get("whole_node")
    if whole is not None and not isinstance(whole, bool):
        raise ManifestError(f"{where}: `whole_node` is true or false")
    part = raw.get("partition")
    if part is not None and not (isinstance(part, str) and PARTITION.fullmatch(part)):
        raise ManifestError(f"{where}: `partition` is a partition or queue name ({PARTITION.pattern})")
    wt = raw.get("walltime", DEFAULT_WALLTIME)
    w = _WALLTIME.fullmatch(wt) if isinstance(wt, str) else None
    if w is None or int(w["h"]) * 60 + int(w["m"]) < 1:
        raise ManifestError(f"{where}: `walltime` is HH:MM:00, in whole minutes (default {DEFAULT_WALLTIME})")
    if not gpu and (sizes["gpus"] or unit == "GPU-hours"):
        raise ManifestError(f"{where}: a GPU block is opt-in (decision L5): set `gpu: true` for this facility")
    job = _job_block(raw["job"], gpu, unit, f"{where}.job") if raw.get("job") is not None else None
    return RunsConfig(cap=cap, partition=part, cores=sizes["cores"], gpus=sizes["gpus"],
                      whole_node=whole, nodes=sizes["nodes"], walltime=wt,
                      queue_wait_min=sizes["queue_wait_min"] or DEFAULT_QUEUE_WAIT_MIN, job=job)


def _cap(raw: Any, where: str) -> Cap:
    m = _CAP.fullmatch(raw) if isinstance(raw, str) else None
    unit = _UNIT_WORDS.get(m["u"]) if m else None
    if m is None or unit is None or float(m["n"]) <= 0:
        raise ManifestError(f"{where}: `cap` is the most the block may cost, a number and a unit: e.g. `0.5 SU`, "
                            f"`0.25 GPU-hours`, `0.25 node-hours` (units: {', '.join(UNITS)})")
    amount = float(m["n"])
    if amount > RUN_CAP_MAX:
        raise ManifestError(f"{where}: `cap` {amount:g} {unit}: the standing budget allows at most {RUN_CAP_MAX:g} a "
                            "run (decision L5)")
    return Cap(amount, unit)


def _job_block(raw: Any, gpu: bool, block_unit: str, where: str) -> JobConfig:
    """A runs block's `job` (the stewards sweep's tiny job), checked: one node, at most JOB_CORES_MAX cores,
    JOB_GPUS_MAX GPU (opt-in, as a block's), JOB_MEMORY_MAX_GB, a walltime of at most JOB_WALLTIME_MAX; its cap in the
    block's unit (the month's ledger counts both in one)."""
    if not isinstance(raw, dict):
        raise ManifestError(f"{where}: `job` is the stewards sweep's job ({{partition, cores, gpus, memory_gb, "
                            "walltime, cap}})")
    if set(raw) - JOB_KEYS:
        raise ManifestError(f"{where}: unknown key(s) {sorted(set(raw) - JOB_KEYS)} (known: {sorted(JOB_KEYS)})")
    cap = _cap(raw["cap"], where) if raw.get("cap") is not None else None
    if cap is not None and cap.unit != block_unit:
        raise ManifestError(f"{where}: `cap` is in the block's unit ({block_unit}): the month counts both in it")
    cores, gpus, mem = raw.get("cores", 1), raw.get("gpus"), raw.get("memory_gb")
    if not (isinstance(cores, int) and not isinstance(cores, bool) and 1 <= cores <= JOB_CORES_MAX):
        raise ManifestError(f"{where}: `cores` is a whole number from 1 to {JOB_CORES_MAX}")
    if gpus is not None and not (isinstance(gpus, int) and not isinstance(gpus, bool) and 0 <= gpus <= JOB_GPUS_MAX):
        raise ManifestError(f"{where}: `gpus` is 0 or {JOB_GPUS_MAX}")
    if gpus and not gpu:
        raise ManifestError(f"{where}: a GPU job is opt-in (decision L5): set `gpu: true` for this facility")
    if mem is not None and not (isinstance(mem, int | float) and not isinstance(mem, bool)
                                and 0 < mem <= JOB_MEMORY_MAX_GB):
        raise ManifestError(f"{where}: `memory_gb` is a number above 0, at most {JOB_MEMORY_MAX_GB:g}")
    part = raw.get("partition")
    if part is not None and not (isinstance(part, str) and PARTITION.fullmatch(part)):
        raise ManifestError(f"{where}: `partition` is a partition or queue name ({PARTITION.pattern})")
    wt = raw.get("walltime", JOB_WALLTIME)
    w = _WALLTIME.fullmatch(wt) if isinstance(wt, str) else None
    minutes = int(w["h"]) * 60 + int(w["m"]) if w else 0
    if w is None or not 1 <= minutes <= _JOB_MAX_MIN:
        raise ManifestError(f"{where}: `walltime` is HH:MM:00, from 00:01:00 to {JOB_WALLTIME_MAX}")
    return JobConfig(cap=cap, partition=part, cores=cores, gpus=gpus,
                     memory_gb=float(mem) if mem is not None else None, walltime=wt)


def load_local(path: Path, facilities: Sequence[Facility]) -> Local:
    """The local file at `path`; an empty one when there is none (registry routes still run; brought clusters are
    skipped, having no host)."""
    if not path.is_file():
        return Local()
    return parse_local(yaml.safe_load(path.read_text()), facilities)
