"""A live facility sweep: the `connects` level (free) on every route of every facility the manifest lists, and, with
`--level runs`, then the `runs` level (billed, small: live/runs.py) on each route whose connects passed.

    python -m live.run [--only crux,anvil] [--level connects|runs] [--jobs N] [--push] [--dry-run]
    python -m live.run --apply <root>/results/<sweep>.json [--push]     # publish a sweep's kept results later

1. The plan, from `live/facilities.yaml` (public) and `live/facilities.local.yaml` (yours, gitignored).
2. The Globus login, checked once (every worker shares it: live/workers.py); the `facility-status` worktree made
   ready (a git problem stops here, before any connect); then the sign-in round, on your own open SSH sign-ins
   (shared: live/signin.py): each MFA facility's connection not yet open is listed with the line to run in your own
   terminal, and the runner waits for you. One still closed is `skipped`.
3. One clock reading (UTC): the sweep's id and every result's date.
4. Each facility in a worker process of its own (live/workers.py), at most `--jobs` at once (default 4), its routes
   one after another. Each route: `connects` through hpc-bridge's own functions (live/connects.py), ending in a
   teardown; at `--level runs`, then its runs level (live/runs.py): the budget checked against hpc-bridge's own terms,
   the route's cap and the facility's month (`<root>/spend.json`, shared by the workers under its lock) before anything
   bills, one small block, `hostname; nproc`, released, its cost reconciled with the scheduler's own record (a facility
   route's over its personal route, once that has run), torn down. Ctrl-C reaches every worker: each stops after its
   route in flight, whose block is stopped and whose teardown still runs (further Ctrl-C held off until they end), and
   no facility starts after it. A facility route's runs pass writes its registry entry's verification block into this
   checkout's seed: a file to commit (never committed here).
5. The results: built from an allow-list (live/public.py), kept in `<root>/results/` whatever happens next, put on
   top of origin's `facility-status` (the source of truth: the worktree is reset to it, so a result removed there stays
   removed and the commit fast-forwards whatever the daily re-colour pushed; the later sweep wins), every generated file
   rebuilt from the documents, checked file by file against the allow-list, committed, and pushed only with `--push`
   (never forced).

`--dry-run` prints the plan (at `--level runs`, each route's partition, size, walltime, account masked and cap) and
the sign-in list, and touches nothing remote. Everything the runner keeps is under
`<root>` (default: your user cache's `hpcb-live`; HPC_BRIDGE_LIVE_DIR or --root; never inside ~/.hpc-bridge):
hpc-bridge's state for each facility's worker (HPC_BRIDGE_STATE_DIR=<root>/state/<facility>) and plugin data
(CLAUDE_PLUGIN_DATA=<root>/plugin-data: the registry's cache), the branch's worktree, each sweep's results and its raw
log (local only, scrubbed, 0600: each route's record, and every worker's lines by facility), the workers' hand-over
files while they run (`<root>/work`), and the month's spend ledger (`spend.json`, 0600). Its SSH sockets alone are
yours: HPC_BRIDGE_SSH_CONTROL_DIR=~/.hpc-bridge/cm (--ssh-control-dir), the masters your ssh config keeps for your MFA
facilities, shared (hpc-bridge from before PR #322 ignores the setting). `connects` never bills; `full` is not built.

Exit: 0 all passed or skipped; 1 a failure among the results; 2 nothing run (a refusal); 3 the allow-list refused the
public files (nothing committed); 4 git failed after the sweep (the results kept in <root>/results); 130 interrupted.
"""
from __future__ import annotations

import argparse
import copy
import datetime as dt
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tomllib
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from live import branch, connects, manifest, public, runs, scrub, signin, status, verification, workers
from live.connects import Outcome, Target
from live.manifest import Facility, Local, LocalFacility, ManifestError, Route

CHECKOUT = Path(__file__).resolve().parents[1]   # the code under test: its version and commit
REPO = CHECKOUT                                  # the repository whose facility-status the runner writes
SEED_DIR = verification.SEED_DIR                 # the checkout's registry seed: a facility route's runs pass writes it
BUILT_LEVELS = ("connects", "runs")
# a process-wide binding, name, host, login, key, path or catalog would redirect what the runner connects or where
# it keeps things (registry_reprove.py pops the first five); a charge factor would price hpc-bridge's meter in another
# unit than the node-hours the runs level reconciles
OVERRIDES = ("HPC_BRIDGE_ENDPOINT_ID", "HPC_BRIDGE_ENDPOINT_NAME", "HPC_BRIDGE_MACHINE", "HPC_BRIDGE_ACCOUNT",
             "HPC_BRIDGE_SSH_HOST", "HPC_BRIDGE_ROUTE", "HPC_BRIDGE_PARTITION", "HPC_BRIDGE_SSH_CONTROL_PERSIST",
             "HPC_BRIDGE_SSH_USER", "HPC_BRIDGE_SSH_KEY", "HPC_BRIDGE_SCRATCH", "HPC_BRIDGE_REMOTE_VENV",
             "HPC_BRIDGE_CATALOG_FILE", "HPC_BRIDGE_CHARGE_FACTOR")
# Settings the runner pins, whatever the maintainer's environment says. Stewards and node telemetry are on by default
# since 2026-12-16; the runner's routes were proven with them off, and with them off its Globus login asks only the
# endpoint's scopes and no block's config carries a steward. A steward leg is a change of its own.
PINNED = {"HPC_BRIDGE_STEWARDS": "0"}
EXIT_OK, EXIT_FAILED, EXIT_REFUSED, EXIT_PUBLIC, EXIT_GIT, EXIT_INTERRUPTED = 0, 1, 2, 3, 4, 130


def default_root() -> Path:
    if os.environ.get("HPC_BRIDGE_LIVE_DIR"):
        return Path(os.environ["HPC_BRIDGE_LIVE_DIR"]).expanduser()
    base = (Path.home() / "Library" / "Caches" if sys.platform == "darwin"
            else Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache"))
    return base / "hpcb-live"


def isolate(root: Path, shared: str) -> None:
    """The runner's own hpc-bridge state and plugin data, always, under `root`: HPC_BRIDGE_STATE_DIR (with
    HPC_BRIDGE_TEST_GUARD=1 hpc-bridge refuses its default, ~/.hpc-bridge, outright should anything unset it) and
    CLAUDE_PLUGIN_DATA (the registry's cache: a brought cluster's probe reads the registry first) — but the
    maintainer's SSH sign-ins shared: HPC_BRIDGE_SSH_CONTROL_DIR=`shared` (PR #322; older code ignores it). The
    overrides go, and the PINNED settings are set."""
    state = root / "state"
    state.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.environ["HPC_BRIDGE_STATE_DIR"] = str(state)
    os.environ["CLAUDE_PLUGIN_DATA"] = str(root / "plugin-data")
    os.environ["HPC_BRIDGE_SSH_CONTROL_DIR"] = shared
    os.environ["HPC_BRIDGE_TEST_GUARD"] = "1"
    for k in OVERRIDES:
        os.environ.pop(k, None)
    os.environ.update(PINNED)


LOCK_FILE = "sweep.lock"


def take_lock(root: Path) -> int | None:
    """An exclusive lock on `<root>/sweep.lock` (flock, never waited for), held for the whole sweep: two sweeps on one
    runner's dir would share its hpc-bridge state and its endpoint names. The open file's descriptor, or None when
    another sweep holds it. The facilities' workers inherit it (live/workers.py), so it is held until the last of them
    ends. Released by `release_lock`, or once every process holding it has exited."""
    import fcntl

    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd = os.open(root / LOCK_FILE, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:   # held (EWOULDBLOCK) — by another sweep
        os.close(fd)
        return None
    os.ftruncate(fd, 0)
    os.write(fd, f"{os.getpid()}\n".encode())
    return fd


def release_lock(fd: int) -> None:
    """This process's hold on the sweep's lock let go by closing its descriptor, never by an unlock: the workers share
    the lock's open file description (they inherit it), so `flock(LOCK_UN)` would let the lock go under any still
    running. Closed, it goes once the last process holding it has exited."""
    os.close(fd)


def inside_own_state(root: Path) -> bool:
    """Whether `root` is the maintainer's own hpc-bridge state (~/.hpc-bridge) or inside it: never the runner's."""
    mine = (Path.home() / ".hpc-bridge").resolve()
    return root == mine or mine in root.parents


def keep_awake(platform: str = sys.platform, spawn: Callable[..., Any] = subprocess.Popen) -> bool:
    """Keep this Mac from idle-sleeping while the sweep runs (`caffeinate -i -w <this pid>`: it ends with the runner).
    The second live sweep (2026-12-11) ran on battery; the Mac idle-slept, the facilities dropped every SSH sign-in,
    five routes came back "needs sign-in" and one teardown could not reach its login node. Best effort: elsewhere, or
    when caffeinate cannot start, the sweep runs as before (said once)."""
    if platform != "darwin":
        return False
    try:   # in a session of its own: the terminal's Ctrl-C must not end it while the releases and teardowns run
        spawn(["caffeinate", "-i", "-w", str(os.getpid())], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
              stderr=subprocess.DEVNULL, start_new_session=True)
    except OSError as exc:
        print(f"Note: could not keep this Mac awake ({exc}); a sleep mid-sweep drops the SSH sign-ins.")
        return False
    print("Keeping this Mac awake while the sweep runs (caffeinate); on battery, plug in.")
    return True


def globus_login_required() -> bool:
    from hpc_bridge.login import LoginFlow

    return LoginFlow().login_required()


def ssh_view(host: str) -> tuple[set[str], set[str]]:
    """The login names ssh uses for `host` and its ProxyJump hops, and those hops' hosts, from `ssh -G`: local, no
    connection."""
    from hpc_bridge.facility.remote import _ssh_config

    conf = _ssh_config(host)
    names, hosts = {conf.get("user", "")}, set()
    for hop in conf.get("proxyjump", "").split(","):
        hop = hop.strip()
        if not hop or hop.lower() == "none":
            continue
        user, _, rest = hop.rpartition("@")
        names.add(user)
        hosts.add(rest.split(":", 1)[0])
    return {n for n in names if n and n.lower() != "none"}, {h for h in hosts if h}


@dataclass
class Planned:
    facility: Facility
    route: Route
    level: str
    target: Target            # one per route, shared by its levels (a brought cluster's scheduler, once probed)
    skip: str | None = None   # a public kind (public.PAUSED, public.NO_HOST, public.NO_ACCOUNT …) when it is not run
    ask: runs.Ask | None = None   # the runs level: the block the maintainer approved for this route

    @property
    def label(self) -> str:
        return f"{self.facility.id} ({self.route.name})"


@dataclass
class Progress:
    """What the sweep has done so far, kept outside it: a Ctrl-C that escapes it loses nothing that finished."""
    done: list[tuple[Planned, Outcome]] = field(default_factory=list)
    current: Planned | None = None
    interrupted: bool = False


def _ask(f: Facility, r: Route, mine: LocalFacility, entries: dict[str, Any]) -> tuple[runs.Ask | None, str | None]:
    """The runs block the maintainer approved for this route (the local file's account and runs block; the partition
    and the walltime's default from the registry route's defaults), or why there is none (a public kind)."""
    account, cfg = mine.accounts.get(r.name), mine.runs.get(r.name)
    if not account:
        return None, public.NO_ACCOUNT
    if cfg is None:
        return None, public.NOT_CONFIGURED
    partition, send_walltime, mep = cfg.partition, True, None
    if f.registry is not None:
        route = entries[f.registry].route(r.name)
        partition = cfg.partition or route.defaults.partition
        send_walltime = runs._secs(cfg.walltime) != runs._secs(route.defaults.walltime)
        mep = route.compute_mep_uuid if r.name == "facility" else None
    facility = r.name == "facility"
    return runs.Ask(account=account, cfg=cfg, partition=partition, send_walltime=send_walltime, gpu_ok=mine.gpu,
                    later=facility and f.route("personal") is not None,
                    registry=f.registry if facility else None, mep_uuid=mep), None


def build_plan(facilities: Sequence[Facility], local: Local, *, level: str,
               entries: dict[str, Any]) -> list[Planned]:
    """One step per facility, route and level up to `level` (each the facility applies), the facility route first (it
    needs no SSH), each route's connects before its runs."""
    from hpc_bridge.catalog.parsers import PARSERS

    levels = [lv for lv in BUILT_LEVELS if status.LEVELS.index(lv) <= status.LEVELS.index(level)]
    plan = []
    for f in facilities:
        mine = local.get(f.id)
        for r in f.routes:
            skip = public.PAUSED if f.paused else None
            if r.name == "facility":
                entry = entries[str(f.registry)].route("facility")
                t = Target(f.id, r.name, "facility", connect_as=entry.id, entry=entry,
                           scheduler=entry.compute.scheduler)
            elif f.registry is not None:
                base = entries[f.registry].route("personal")
                name = connects.runner_endpoint_name(base.id)
                entry = connects.route_entry(base, endpoint_name=name, host=mine.ssh_host)
                alloc = base.allocation
                t = Target(f.id, r.name, "personal", connect_as=entry.id, entry=entry, host=entry.ssh_host,
                           endpoint_name=name, scheduler=base.compute.scheduler,
                           allocation=(alloc.command, alloc.parser) if alloc and alloc.parser in PARSERS else None)
            else:
                t = Target(f.id, r.name, "brought", connect_as=f"{f.id}-live", host=mine.ssh_host,
                           endpoint_name=connects.runner_endpoint_name(f.id), details=dict(f.details))
                if not mine.ssh_host and not skip:
                    skip = public.NO_HOST
            for lv in levels:
                if lv not in f.levels:
                    continue
                if lv == "connects":
                    plan.append(Planned(f, r, lv, t, skip))
                    continue
                ask, why = _ask(f, r, mine, entries)
                plan.append(Planned(f, r, lv, t, skip or why, ask=ask))
    return plan


_SKIP_WORDS = {public.NO_HOST: "no ssh_host for it in live/facilities.local.yaml",
               public.NO_ACCOUNT: "no account for this route in live/facilities.local.yaml",
               public.NOT_CONFIGURED: "no runs block for this route in live/facilities.local.yaml"}


def describe(p: Planned) -> str:
    head = f"  {p.facility.id:<11} {p.route.name:<9} {p.level:<9}"
    if p.skip == public.PAUSED:
        return f"{head} skipped: paused: {p.facility.paused}"
    if p.skip:
        return f"{head} skipped: {_SKIP_WORDS.get(p.skip, p.skip)}"
    if p.level == "runs" and p.ask is not None:
        a = p.ask
        part = a.partition or "the probe's default partition"
        return (f"{head} {part}, {runs.size_words(a.cfg)}, {a.cfg.walltime}, account {runs.mask(a.account)}, cap "
                f"{a.cfg.cap}: one small billed block, `{runs.COMMAND}`, released, its cost reconciled")
    if p.target.kind == "facility":
        return f"{head} attach to the facility's endpoint, then detach (zero SSH)"
    how = "probe, confirm, " if p.target.kind == "brought" else ""
    return f"{head} {p.target.host} ({p.route.sign_in}): {how}login node up, login-node commands, teardown"


def mfa_hosts(plan: Sequence[Planned]) -> dict[str, list[str]]:
    hosts: dict[str, list[str]] = {}
    for p in plan:
        if not p.skip and p.route.sign_in == "mfa" and p.target.host:
            labels = hosts.setdefault(p.target.host, [])
            if p.label not in labels:
                labels.append(p.label)
    return hosts


def public_words(facilities: Sequence[Facility], entries: dict[str, Any]) -> set[str]:
    """What the logs may name anyway (ids, names, public hosts): an alias equal to one is no secret."""
    words: set[str] = set()
    for f in facilities:
        words |= {f.id, *(re.split(r"[^a-z0-9]+", f.name.lower()))}
        hosts = [f.login_host or ""]
        if f.registry:
            words.add(f.registry)
            e = entries[f.registry]
            if e.personal is not None:
                hosts.append(e.route("personal").ssh_host or "")
            hosts.append(e.ssh_host or "")
        for h in filter(None, hosts):
            words |= {h.lower(), h.lower().split(".")[0]}
    return {w for w in words if w}


def build_scrubber(facilities: Sequence[Facility], local: Local, plan: Sequence[Planned],
                   entries: dict[str, Any], *,
                   view: Callable[[str], tuple[set[str], set[str]]] = ssh_view) -> scrub.Scrubber:
    """The scrub of the local log and the terminal (nothing public depends on it)."""
    hosts = {p.target.host for p in plan if p.target.host} | local.hosts()
    logins, jumps = scrub.local_logins(), set()
    for h in sorted(hosts):
        names, hops = view(h)
        logins |= names
        jumps |= hops
    public_ = public_words(facilities, entries)
    return scrub.Scrubber(logins=logins, accounts=local.accounts(), other=local.scrub,
                          aliases={h for h in local.hosts() | jumps if h.lower() not in public_})


def version() -> str:
    return str(tomllib.loads((CHECKOUT / "pyproject.toml").read_text())["project"]["version"])


def commit_sha() -> str:
    out = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=CHECKOUT, capture_output=True, text=True,
                         check=False)
    return out.stdout.strip() if out.returncode == 0 else ""


def _say(p: Planned, o: Outcome, scrubber: scrub.Scrubber, out: Callable[[str], None], *, extras: bool = True) -> None:
    """One route and level's result at the terminal (scrubbed), with its notes and warnings (`extras`)."""
    if o.later is not None:
        out(f"{p.label} {p.level}: the block ran; its cost is read by its job id over {p.facility.id}'s personal "
            "route, once that has run")
    else:
        said = f" ({scrubber.text(o.detail)[:300]})" if o.detail else ""
        cost = f" [spend {o.spend:g} {o.evidence['unit']}]" if p.level == "runs" and "unit" in o.evidence else ""
        out(f"{p.label} {p.level}: {o.result.upper()}, {o.reason}{cost}{said}")
    for n in o.notes if extras else ():
        out(f"NOTE: {n}")
    for w in o.warnings if extras else ():
        out(f"WARNING: {w}")


async def sweep(plan: Sequence[Planned], api: Any, *, closed: set[str], progress: Progress,
                scrubber: scrub.Scrubber, out: Callable[[str], None] = print, ctx: runs.Ctx | None = None) -> None:
    """Each planned step in order: a route's runs level only after its connects passed in this sweep; once a
    facility's last step is done, its facility route's block (if one ran) is read over its personal route."""
    passed: set[tuple[str, str]] = set()
    for i, p in enumerate(plan):
        progress.current = p
        if p.skip:
            o = Outcome("skipped", p.skip, "plan")
        elif p.route.sign_in == "mfa" and p.target.host in closed:
            o = Outcome("skipped", public.NOT_SIGNED_IN, "sign-in")
        elif p.level == "runs" and (p.facility.id, p.route.name) not in passed:
            o = Outcome("skipped", public.CONNECTS_FIRST, "plan")
        elif p.level == "runs" and p.ask is not None and ctx is not None:
            out(f"{p.label} runs: running (billed: at most {p.ask.cfg.cap})")
            o = await runs.run_runs(api, p.target, p.ask, ctx, out=out)
        else:
            out(f"{p.label} {p.level}: running")
            o = await connects.run_connects(api, p.target, out=out)
        if p.level == "connects" and o.result == "pass":
            passed.add((p.facility.id, p.route.name))
        progress.done.append((p, o))
        progress.current = None
        _say(p, o, scrubber, out)
        if o.interrupted:
            progress.interrupted = True
            out("Interrupted: the sweep stops here; the rest is not run.")
            return
        last_of_facility = i + 1 == len(plan) or plan[i + 1].facility.id != p.facility.id
        if ctx is not None and last_of_facility and await _read_later(p.facility, plan, progress, passed, api, ctx,
                                                                      scrubber, out):
            progress.interrupted = True
            out("Interrupted: the sweep stops here; the rest is not run.")
            return


async def _read_later(f: Facility, plan: Sequence[Planned], progress: Progress, passed: set[tuple[str, str]],
                      api: Any, ctx: runs.Ctx, scrubber: scrub.Scrubber, out: Callable[[str], None]) -> bool:
    """A facility route's block whose accounting waits (`o.later`) read over the same facility's personal route, once
    that has run (its connects passed: SSH works); without one, settled as not read. True when interrupted."""
    pending = [i for i, (q, o) in enumerate(progress.done) if q.facility.id == f.id and o.later is not None]
    if not pending:
        return False
    per = next((q for q in plan if q.facility.id == f.id and q.route.name == "personal" and q.level == "connects"),
               None)
    said_before = {i: len(progress.done[i][1].warnings) for i in pending}   # what its block's run already said
    interrupted = False
    if per is None or (f.id, "personal") not in passed:
        settled = [runs.settle(progress.done[i][1], None, "no login route", ctx.ledger) for i in pending]
    else:
        out(f"{f.id}: reading the facility route's block's accounting over the personal route")
        settled, warnings, interrupted = await runs.reconcile_later(api, per.target, [progress.done[i][1]
                                                                                      for i in pending], ctx, out=out)
        for w in warnings:
            out(f"WARNING: {w}")
    for i, o in zip(pending, settled, strict=True):
        q = progress.done[i][0]
        progress.done[i] = (q, o)
        _say(q, o, scrubber, out, extras=False)   # its notes and warnings were said when its block ran
        for w in o.warnings[said_before[i]:]:      # ... but not what its settling said (a ledger not saved)
            out(f"WARNING: {w}")
    return interrupted


def record(p: Planned, o: Outcome, *, now: dt.datetime, sweep_id: str, ver: str, sha: str) -> dict[str, Any]:
    """One result as it is published: built from allow-listed fields alone (the reason a kind, the evidence strict,
    the spend a number: a runs level's, the connects level's 0)."""
    spend: float | int = public.spend_value(o.spend) if o.spend else 0
    res: dict[str, Any] = {"result": o.result, "date": now.date().isoformat(), "sweep": sweep_id, "spend": spend,
                           "reason": o.reason, "evidence": dict(o.evidence)}
    if public.version(ver):
        res["version"] = ver
    if public.COMMIT.fullmatch(sha or ""):
        res["commit"] = sha
    return {"facility": p.facility.id, "route": p.route.name, "level": p.level, "result": res}


def write_verifications(done: Sequence[tuple[Planned, Outcome]], on: dt.date,
                        out: Callable[[str], None] = print) -> list[Path]:
    """Each facility route's runs pass writes its registry entry's verification block into this checkout's seed
    (SEED_DIR), as agentic/registry_reprove.py does: a file to commit (and ingest), never committed here."""
    written = []
    for p, o in done:
        if p.level != "runs" or p.route.name != "facility" or o.result != "pass" or not o.verify:
            continue
        registry = p.facility.registry
        if registry is None:
            continue
        try:
            path = verification.write(registry, o.verify, on, SEED_DIR)
        except (OSError, ValueError, SystemExit) as exc:
            out(f"registry: {registry}'s verification block was not written ({exc}).")
            continue
        written.append(path)
        out(f"registry: {path} now holds {registry}'s verification block (its facility route passed runs): review and "
            "commit it, then ingest the seed. Nothing was committed.")
    return written


def _safe(sweep_id: str) -> str:
    return re.sub(r"[^0-9A-Za-z]+", "-", sweep_id).strip("-")


def _write_private(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    path.write_text(text, encoding="utf-8")
    path.chmod(0o600)


def save_records(root: Path, sweep_id: str, records: list[dict[str, Any]]) -> Path:
    """The sweep's public results, kept in the runner's root whatever git does next (`--apply` publishes them)."""
    path = root / "results" / f"{_safe(sweep_id)}.json"
    _write_private(path, json.dumps({"sweep": sweep_id, "records": records}, indent=2, sort_keys=True) + "\n")
    return path


def write_log(root: Path, sweep_id: str, done: Sequence[tuple[Planned, Outcome]], scrubber: scrub.Scrubber,
              lines: dict[str, list[str]] | None = None) -> Path:
    """The sweep's raw transcript, scrubbed, in the runner's own dir (0600): the maintainer's, never published. Each
    route's record, and what each facility's worker printed, its lines kept together (`transcript.txt`)."""
    d = root / "logs" / _safe(sweep_id)
    for p, o in done:
        _write_private(d / f"{p.facility.id}-{p.route.name}-{p.level}.json", json.dumps(scrubber.obj(
            {"result": o.result, "reason": o.reason, "step": o.step, "evidence": o.evidence, "detail": o.detail,
             "spend": o.spend, "raw": o.raw, "notes": o.notes, "warnings": o.warnings}), indent=2, default=str))
    if lines:
        text = "\n\n".join(f"== {fid} ==\n" + "\n".join(said) for fid, said in lines.items())
        _write_private(d / "transcript.txt", scrubber.text(text) + "\n")
    return d


def manifest_needs(facilities: Sequence[Facility]) -> dict[str, dict[str, str]]:
    """The manifest's needs lines by facility and route: the only ones the allow-list publishes."""
    return {f.id: dict(f.needs) for f in facilities}


def build_docs(facilities: Sequence[Facility], base: list[dict[str, Any]],
               records: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Every document `base` holds, known to this checkout's manifest or not (a sweep from an older checkout must not
    wipe a newer one's facilities; review round 3), each manifest facility's refreshed with the manifest's facts (and
    made when new), then the records merged in, the later sweep winning. A facility or route leaves only by
    `--retire` (`retire`)."""
    by = {d["id"]: d for d in base}
    for f in facilities:
        by[f.id] = status.facility_doc(f.id, f.name, [r.name for r in f.routes], f.levels, f.order, old=by.get(f.id),
                                       short=f.short, org=f.org, needs=dict(f.needs))
    for r in records:
        if r["facility"] in by:
            by[r["facility"]] = status.merge(by[r["facility"]], r["route"], r["level"], r["result"])
    return sorted(by.values(), key=lambda d: (d.get("order", 0), d["id"]))


def publish(out_dir: Path, *, worktree: bool, facilities: Sequence[Facility], records: Sequence[dict[str, Any]],
            today: dt.date, message: str, push: bool, saved: Path | None, results_dir: Path | None = None,
            out: Callable[[str], None] = print) -> int:
    """The records into `out_dir` — a plain folder, or the branch's worktree, reset to origin's branch first (origin
    is the source of truth: only these records go on top, the later sweep winning) — the generated files rebuilt to
    exactly what the documents imply (`status.rebuild`: the tile drawn as seen `today`), every public file checked
    against the allow-list (a needs line against the manifest's own), then (a worktree) committed and, with `push`,
    pushed."""
    kept = f" The results are kept in {saved}." if saved else ""
    needs = manifest_needs(facilities)
    try:
        if worktree:
            _synced(out_dir, results_dir, out)
        base = status.load_docs(out_dir)
        docs = build_docs(facilities, base, records)
        # Only what this run changes is checked here: a document it leaves as origin has it passes through (a newer
        # checkout wrote and checked it; review round 4). One it changes must validate after the change.
        theirs = {d["id"]: d for d in base}
        changed = [d for d in docs if d != theirs.get(d["id"])]
        problems = [x for d in changed
                    for x in public.doc_problems(d, f"facilities/{d['id']}.json", needs.get(d["id"], {}))]
        if problems:
            if any(d["id"] in theirs and public.doc_problems(theirs[d["id"]], d["id"]) for d in changed):
                out("this checkout is older than the results on facility-status: update it (they hold what its "
                    f"allow-list does not know: {'; '.join(problems[:3])}). Nothing was written.{kept}")
            else:
                out(f"The allow-list refused the results ({'; '.join(problems[:5])}). Nothing was written.{kept}")
            return EXIT_PUBLIC
        if worktree:
            status.write_text(out_dir / "README.md", status.BRANCH_README)
        status.rebuild(out_dir, today, docs=docs, write={d["id"] for d in changed})
        problems = public.check_tree(out_dir, origin=base, today=today, needs=needs)
        if problems:
            out(f"The allow-list refused the public files ({'; '.join(problems[:5])}). Nothing was committed.{kept}")
            return EXIT_PUBLIC
        if not worktree:
            out(f"results in {out_dir} (no git: nothing committed)")
            return EXIT_OK
        committed = branch.commit(out_dir, message)
        if push and committed:
            branch.push(out_dir)
        out(f"facility-status ({out_dir}): " + ("committed" if committed else "nothing changed")
            + (", pushed" if push and committed else "" if push else "; not pushed (--push pushes)"))
        return EXIT_OK
    except branch.BranchError as exc:
        how = (f"`python -m live.run --apply {shlex.quote(str(saved))} --push`" if saved else
               "`python -m live.run --apply <that file> --push`")
        if needs_auth(str(exc)):
            out(f"facility-status: git needs you to authenticate first ({exc}).{kept} Sign in to the remote in your "
                f"own terminal, then publish with {how}.")
        else:
            out(f"facility-status: {exc}.{kept} Publish them with {how} once git is sorted out.")
        return EXIT_GIT


_AUTH = re.compile(r"terminal prompts disabled|could not read (username|password)|authentication failed|"
                   r"permission denied \(publickey|host key verification failed|passphrase|"
                   r"invalid username or password|\berror: 40[13]\b|returned error: 40[13]\b", re.IGNORECASE)


def needs_auth(error: str) -> bool:
    """Whether a git failure is the remote wanting the maintainer (git runs with GIT_TERMINAL_PROMPT=0, so it fails
    fast rather than asks)."""
    return bool(_AUTH.search(error))


def _synced(out_dir: Path, results_dir: Path | None, out: Callable[[str], None] = print) -> None:
    """The worktree reset to origin's branch (the source of truth), saying what it set aside."""
    aside = branch.sync(REPO, out_dir)
    if aside:
        out(f"facility-status: {aside} local commit(s) origin does not have were set aside (origin is the source of "
            f"truth). Their results are kept in {results_dir or 'the runner’s results folder'}: the list below says "
            "how to publish each.")


def _changes(by: dict[str, dict[str, Any]], r: dict[str, Any]) -> bool:
    """Whether one kept record would change origin's documents `by` (the later sweep winning)."""
    doc = by.get(r["facility"])
    if doc is None:
        return True
    before = doc.get("routes", {}).get(r["route"], {}).get(r["level"], {})
    return status.merge(doc, r["route"], r["level"], r["result"])["routes"][r["route"]][r["level"]] != before


def pending_saved(root: Path, origin: list[dict[str, Any]] | None) -> list[tuple[str, Path]]:
    """Every sweep kept in `<root>/results` whose results origin does not have yet: one that would change origin's
    documents if applied (all of them while origin has no branch). Sorted by sweep."""
    by = {d["id"]: d for d in origin or []}
    out = []
    for p in sorted((root / "results").glob("*.json")) if (root / "results").is_dir() else []:
        try:
            sweep_id, records = load_records(p)
        except (OSError, ValueError):
            continue
        if origin is None or any(_changes(by, r) for r in records):
            out.append((sweep_id, p))
    return out


def print_pending(root: Path, out: Callable[[str], None] = print) -> None:
    """Review round 3: a sweep set aside is easy to lose. Each saved sweep origin does not have yet, with the exact
    command that publishes it (origin as last fetched; read-only)."""
    pending = pending_saved(root, branch.origin_docs(REPO))
    if not pending:
        return
    out(f"Saved sweeps origin does not have yet (kept in {root / 'results'}; one of a retired facility can be "
        "deleted there). Publish each with:")
    for sweep_id, path in pending:
        out(f"  {sweep_id}: python -m live.run --apply {shlex.quote(str(path))} --push")


def _then_pending(code: int, a: argparse.Namespace, root: Path) -> int:
    """`code`, after the list of saved sweeps origin does not have (every run on facility-status ends with it)."""
    if a.results is None:
        print_pending(root)
    return code


def _retire_targets(values: Sequence[str]) -> list[tuple[str, str | None]]:
    out = []
    for v in values:
        fid, _, route = v.partition(":")
        if not public.ID.fullmatch(fid) or (route and route not in status.ROUTES):
            raise ValueError(v)
        out.append((fid, route or None))
    return out


def _retire_in(docs: list[dict[str, Any]], targets: Sequence[tuple[str, str | None]],
               ) -> tuple[list[dict[str, Any]], list[str]]:
    """`docs` without the retired facilities and routes, and the targets that are not there."""
    by = {d["id"]: copy.deepcopy(d) for d in docs}
    missing = []
    for fid, route in targets:
        doc = by.get(fid)
        if doc is None or (route and route not in doc.get("routes", {})):
            missing.append(f"{fid}:{route}" if route else fid)
        elif route:
            del doc["routes"][route]
            if isinstance(doc.get("needs"), dict):   # its needs line goes with it (review of the tile)
                doc["needs"].pop(route, None)
        else:
            del by[fid]
    return sorted(by.values(), key=lambda d: (d.get("order", 0), d["id"])), missing


def retire(a: argparse.Namespace, root: Path, clock: Callable[[], dt.datetime],
           facilities: Sequence[Facility] = ()) -> int:
    """`--retire FACILITY[:ROUTE]`: the one way a facility or a route leaves facility-status (review round 3): its
    results and its document (or the route in it) go, on top of origin's branch, and the tile and STATUS.md are
    redrawn without it; nothing else changes. A sweep from any checkout keeps every document and route there.
    `--dry-run` says what would go (against origin as last fetched) and touches nothing."""
    try:
        targets = _retire_targets(a.retire)
    except ValueError as exc:
        print(f"--retire {exc}: give FACILITY or FACILITY:ROUTE (routes: {', '.join(status.ROUTES)})")
        return EXIT_REFUSED
    labels = ", ".join(f"{f}:{r}" if r else f for f, r in targets)
    if a.dry_run:
        base = status.load_docs(a.results) if a.results is not None else branch.origin_docs(REPO)
        _docs, missing = _retire_in(base or [], targets)
        if missing:
            print(f"--retire: not on facility-status (as last fetched): {', '.join(missing)}")
            return EXIT_REFUSED
        print(f"--retire --dry-run: would remove {labels} (results and documents; the tile and STATUS.md redrawn). "
              "Nothing was written, committed or pushed.")
        return EXIT_OK
    if a.results is None:
        try:
            out_dir = branch.prepare(REPO, root / "facility-status")
            _synced(out_dir, root / "results")
        except branch.BranchError as exc:
            print(f"facility-status: {exc}")
            return EXIT_GIT
    else:
        out_dir = a.results
    base = status.load_docs(out_dir)
    docs, missing = _retire_in(base, targets)
    if missing:
        print(f"--retire: not on facility-status: {', '.join(missing)}. Nothing was changed.")
        return EXIT_REFUSED
    if a.results is None:
        status.write_text(out_dir / "README.md", status.BRANCH_README)
    # a document losing a route is origin's minus that route: it passes through (a removal cannot leak), whatever
    # this checkout knows of the rest of it (review round 4)
    theirs = {d["id"]: d for d in base}
    today = clock().astimezone(dt.UTC).date()
    status.rebuild(out_dir, today, docs=docs, write={d["id"] for d in docs if d != theirs.get(d["id"])})
    problems = public.check_tree(out_dir, origin=base, today=today, needs=manifest_needs(facilities))
    if problems:
        print(f"The allow-list refused the public files ({'; '.join(problems[:5])}). Nothing was committed.")
        return EXIT_PUBLIC
    if a.results is not None:
        print(f"retired {labels} in {out_dir} (no git: nothing committed)")
        return EXIT_OK
    try:
        committed = branch.commit(out_dir, f"retire: {labels}")
        if a.push and committed:
            branch.push(out_dir)
    except branch.BranchError as exc:
        print(f"facility-status: {exc}")
        return EXIT_GIT
    print(f"facility-status: retired {labels}" + ("; pushed" if a.push and committed else
                                                  "; not pushed (--push pushes)" if committed else "; nothing changed"))
    return EXIT_OK


def load_records(path: Path) -> tuple[str, list[dict[str, Any]]]:
    """A kept results file, each record checked against the allow-list (ValueError otherwise)."""
    data = json.loads(path.read_text(encoding="utf-8"))
    sweep_id, records = data.get("sweep"), data.get("records")
    if not (isinstance(sweep_id, str) and public.SWEEP.fullmatch(sweep_id)) or not isinstance(records, list):
        raise ValueError(f"{path}: not a results file of the runner's")
    for i, r in enumerate(records):
        probs = public.record_problems(r, f"{path.name} #{i}")
        if probs:
            raise ValueError("; ".join(probs[:5]))
    return sweep_id, records


def _parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="python -m live.run", description=(__doc__ or "").split("\n\n")[0])
    ap.add_argument("--only", default="", help="facility ids, comma-separated (default: every facility)")
    ap.add_argument("--level", default="connects", choices=("connects", "runs", "full"),
                    help="the deepest level to run: connects (free), or runs (billed, small: each route's runs block "
                         "in live/facilities.local.yaml, within its cap); full is not built yet")
    where = ap.add_mutually_exclusive_group()
    where.add_argument("--push", action="store_true", help="push facility-status at the end (a fast-forward)")
    where.add_argument("--results", type=Path, default=None,
                       help="write the results into this folder instead (no git: nothing committed or pushed)")
    ap.add_argument("--dry-run", action="store_true", help="print the plan and the sign-in list; touch nothing remote")
    ap.add_argument("--jobs", type=int, default=workers.DEFAULT_JOBS, metavar="N",
                    help=f"facilities at once, each in a worker process of its own (default {workers.DEFAULT_JOBS}); "
                         "a facility's routes always run one after another")
    ap.add_argument("--apply", type=Path, default=None, metavar="RESULTS_JSON",
                    help="publish a sweep's kept results (<root>/results/<sweep>.json) instead of sweeping")
    ap.add_argument("--root", type=Path, default=None,
                    help="the runner's own dir (default: HPC_BRIDGE_LIVE_DIR, else hpcb-live in your user cache)")
    ap.add_argument("--ssh-control-dir", default=None, metavar="DIR",
                    help="the SSH sign-ins to share: where your ssh config keeps your MFA facilities' masters "
                         f"(default: HPC_BRIDGE_SSH_CONTROL_DIR, else {signin.DEFAULT_SHARED})")
    ap.add_argument("--retire", action="append", default=[], metavar="FACILITY[:ROUTE]",
                    help="remove a facility, or one route of it, from facility-status on purpose (repeatable; "
                         "instead of sweeping): the only way one leaves")
    ap.add_argument("--sign-in-min-hours", type=float, default=signin.MIN_PERSIST_H, metavar="H",
                    help="offer your own `ssh <alias> true` only where your ssh config keeps its master at least this "
                         f"long (default {signin.MIN_PERSIST_H:g}); else hpc-bridge's 24 h line")
    ap.add_argument("--manifest", type=Path, default=manifest.MANIFEST, help=argparse.SUPPRESS)
    ap.add_argument("--local", type=Path, default=manifest.LOCAL, help=argparse.SUPPRESS)
    return ap


def _utcnow() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def main(argv: list[str] | None = None, *, ask: Callable[[str], str] = input,
         clock: Callable[[], dt.datetime] = _utcnow) -> int:
    a = _parser().parse_args(argv)
    if a.level not in BUILT_LEVELS:
        print(f"--level `{a.level}`: not built yet: the runner runs `connects` (free) and `runs` (billed, small).")
        return EXIT_REFUSED
    if a.jobs < 1:
        print(f"--jobs {a.jobs}: at least 1 (the facilities run at once, each in a worker of its own).")
        return EXIT_REFUSED
    root = (a.root or default_root()).expanduser().resolve()
    if inside_own_state(root):
        print(f"--root {root} is inside ~/.hpc-bridge, your own hpc-bridge state: the runner's state is never yours. "
              "Name another dir (the default is hpcb-live in your user cache).")
        return EXIT_REFUSED
    try:
        shared = signin.shared_dir(a.ssh_control_dir or os.environ.get("HPC_BRIDGE_SSH_CONTROL_DIR", "").strip()
                                   or signin.DEFAULT_SHARED)
    except signin.ControlDirError as exc:
        print(exc)
        return EXIT_REFUSED
    isolate(root, shared)
    try:
        entries = manifest.seed_entries()
        facilities = manifest.load_manifest(a.manifest, registry={k: tuple(e.routes()) for k, e in entries.items()})
        local = manifest.load_local(a.local, facilities)
    except ManifestError as exc:
        print(f"manifest: {exc}")
        return EXIT_REFUSED
    if a.retire and a.apply is not None:
        print("--retire and --apply: one at a time.")
        return EXIT_REFUSED
    if a.retire:
        return _then_pending(retire(a, root, clock, facilities), a, root)
    if a.apply is not None:
        return _then_pending(apply_saved(a, root, facilities, clock), a, root)
    only = [x.strip() for x in a.only.split(",") if x.strip()]
    unknown = sorted(set(only) - {f.id for f in facilities})
    if unknown:
        print(f"--only: no such facility {unknown} (have: {', '.join(f.id for f in facilities)})")
        return EXIT_REFUSED
    chosen = [f for f in facilities if not only or f.id in only]
    plan = build_plan(chosen, local, level=a.level, entries=entries)
    ledger = None
    if a.level == "runs":   # before anything remote: a ledger that cannot be read stops the sweep
        try:
            ledger = runs.Ledger.load(root / "spend.json")
        except runs.LedgerError as exc:
            print(exc)
            return EXIT_REFUSED
    print(f"hpc-bridge live sweep: level {a.level}; the runner's dir {root}")
    for p in plan:
        print(describe(p))
    if ledger is not None:
        print(f"Each block's worst case comes from hpc-bridge's own terms when it runs: a route over its cap, or over "
              f"{runs.MONTHLY_CAP:g} in its facility's month (the ledger {root / 'spend.json'}), is skipped before "
              "anything bills.")
    try:
        cd = signin.hpcb_control_dir()
    except ValueError as exc:   # hpc-bridge's own check of HPC_BRIDGE_SSH_CONTROL_DIR (#322)
        print(f"--ssh-control-dir: hpc-bridge refused it: {exc}")
        return EXIT_REFUSED
    if os.path.realpath(cd) != os.path.realpath(shared):
        print(f"Note: this hpc-bridge predates HPC_BRIDGE_SSH_CONTROL_DIR (PR #322): it keeps its SSH sockets in {cd}, "
              f"not in {shared}, so it cannot share your open sign-ins. The sign-in lines below open masters where it "
              "looks.")
    hosts = mfa_hosts(plan)
    if a.dry_run:
        if hosts:
            print(f"Sign-in round (MFA), on the SSH sign-ins in {cd}:")
        for h, labels in hosts.items():
            print(f"  {', '.join(labels)}: open" if signin.is_open(h, cd) else
                  f"  {', '.join(labels)}: not open; to open it: "
                  f"{signin.open_line(h, cd, a.sign_in_min_hours)}")
        print("--dry-run: nothing remote was touched.")
        return EXIT_OK
    lock = take_lock(root)   # one sweep at a time on a runner's dir: its ledger, state and endpoint names are shared
    if lock is None:
        print(f"Another sweep is running on {root} (it holds {root / LOCK_FILE}): one sweep at a time on a runner's "
              "dir. Nothing was run.")
        return EXIT_REFUSED
    try:
        return _locked_sweep(a, root, plan, facilities, local, entries, hosts, cd, ledger, lock, ask=ask, clock=clock)
    finally:
        release_lock(lock)


def _locked_sweep(a: argparse.Namespace, root: Path, plan: list[Planned], facilities: Sequence[Facility],
                  local: Local, entries: dict[str, Any], hosts: dict[str, list[str]], cd: str,
                  ledger: runs.Ledger | None, lock: int, *, ask: Callable[[str], str],
                  clock: Callable[[], dt.datetime]) -> int:
    """The sweep itself, under the runner's dir's lock (`main`): the Globus login (once: every worker shares it), the
    branch's worktree, the sign-in round, the one clock reading, the facilities' workers (live/workers.py), then the
    results, written once."""
    if globus_login_required():
        print("No Globus login is stored (or it lacks a scope hpc-bridge needs): every route needs it. Log in once "
              "through hpc-bridge (the authenticate tool in a session), then run the sweep again. Nothing was run.")
        return EXIT_REFUSED
    keep_awake()
    wt = None
    if a.results is None:   # before any connect: a git problem stops the sweep here
        try:
            wt = branch.prepare(REPO, root / "facility-status")
        except branch.BranchError as exc:
            print(f"facility-status: {exc}. Nothing was run.")
            return EXIT_REFUSED
        if a.push:   # before a push: what earlier sweeps left unpublished (review round 3)
            print_pending(root)
    try:
        closed = signin.sign_in_round(hosts, control_dir=cd, ask=ask, min_persist_h=a.sign_in_min_hours)
    except (KeyboardInterrupt, EOFError):
        print("\nInterrupted before the sweep: nothing was run.")
        return EXIT_INTERRUPTED
    now = clock().astimezone(dt.UTC)   # the one reading, UTC: the sweep's id, every result's date, the tile's marks
    sweep_id = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"sweep {sweep_id} (UTC)")
    scrubber = build_scrubber(facilities, local, plan, entries)
    jobs = workers.jobs_for(plan, closed=closed, sweep=sweep_id, root=root, scrubber=scrubber,
                            runs_level=ledger is not None)
    if len(jobs) > 1:
        print(f"{min(a.jobs, len(jobs))} of {len(jobs)} facilities at a time, each in a worker of its own (its lines "
              "prefixed with its id); a facility's routes one after another.")
    work_dir = root / "work" / _safe(sweep_id)
    gathered = workers.run_all(jobs, at_once=a.jobs, work_dir=work_dir, lock=lock, clock=clock)
    if ledger is not None:
        write_verifications(gathered.done, now.date())
    # the runner's own SIGINT held while the results are written; the terminal left as the maintainer has it, since
    # git runs here and may need it (a passphrase, a host key, pinentry: review round 4)
    with connects.hold_interrupts("writing the sweep's results", terminal=False):
        for _p, o in gathered.done:
            scrubber.add(accounts=o.accounts)
        log = write_log(root, sweep_id, gathered.done, scrubber, gathered.lines)
        ver, sha = version(), commit_sha()
        records = [record(p, o, now=now, sweep_id=sweep_id, ver=ver, sha=sha) for p, o in gathered.done]
        saved = save_records(root, sweep_id, records)
        counts = {k: sum(o.result == k for _p, o in gathered.done) for k in ("pass", "failed", "skipped")}
        summary = ", ".join(f"{n} {k}" for k, n in counts.items() if n) or "nothing run"
        code = publish(a.results or wt or root, worktree=a.results is None, facilities=facilities, records=records,
                       today=now.date(), message=f"sweep {sweep_id}: {a.level}: {summary}",
                       push=a.push, saved=saved, results_dir=root / "results")
    shutil.rmtree(work_dir, ignore_errors=True)   # the hand-over files: what they held is in the results and the log
    troubles = [f"{len(gathered.lost)} worker(s) handed back no results" if gathered.lost else "",
                f"{len(gathered.unstarted)} could not start" if gathered.unstarted else "",
                f"the runner met an error ({gathered.error})" if gathered.error else ""]
    said = "".join(f"; {t}" for t in troubles if t)
    print(f"sweep {sweep_id}: {summary}{said}{' (interrupted)' if gathered.interrupted else ''}. Results kept in "
          f"{saved}; the raw log (local only) in {log}")
    left = may_be_left(gathered)
    if left:
        print("What may still be running or billing (each said above, by facility):")
        for w in left:
            print(f"  WARNING: {w}")
    if code:
        return _then_pending(code, a, root)
    if gathered.error:   # its workers were stopped by the runner, not by a Ctrl-C: a failure
        return _then_pending(EXIT_FAILED, a, root)
    if gathered.interrupted:
        return _then_pending(EXIT_INTERRUPTED, a, root)
    failed = counts["failed"] or gathered.lost or gathered.unstarted
    return _then_pending(EXIT_FAILED if failed else EXIT_OK, a, root)


def may_be_left(gathered: workers.Gathered) -> list[str]:
    """Every warning the workers' routes gave (an endpoint left on a login node, a block that may still bill), said
    again in one place at the end: the facilities' lines interleave while they run. And, for a worker that handed back
    no results, what its facility may have left, with every block job it named (its `runs.JOB_SAID` lines)."""
    left = [w for _p, o in gathered.done for w in o.warnings]
    for job in gathered.lost:
        billed = any(p.level == "runs" and not p.skip for p in job.steps)
        jobs = [ln for ln in gathered.lines.get(job.facility, []) if runs.JOB_SAID in ln]
        left.append(f"{job.facility}: its worker ended without handing back its results (what it printed is above, and "
                    "in the log): a route of it may have left its endpoint running on a login node"
                    + (f", and its runs block may still bill: list your jobs on a {job.facility} login node and cancel "
                       "the hpc-bridge one by its job id" if billed else "")
                    + (f" (it named: {'; '.join(jobs)})" if jobs else "")
                    + f". `python -m live.run --only {job.facility}` reconnects by name and tears down what it finds.")
    return left


def apply_saved(a: argparse.Namespace, root: Path, facilities: Sequence[Facility],
                clock: Callable[[], dt.datetime]) -> int:
    """`--apply`: publish a kept results file (a sweep set aside, or whose commit or push failed) — no sweep. Its
    results go on origin's as any sweep's do, the later sweep winning (an older one changes nothing), and the tile is
    drawn as of today (UTC). `--dry-run` prints what would be committed and touches nothing. The commit message
    names the sweep by the id the file holds (validated), never by the file's name."""
    try:
        sweep_id, records = load_records(a.apply)
    except (OSError, ValueError) as exc:
        print(f"--apply: {exc}")
        return EXIT_REFUSED
    if a.dry_run:
        print(f"--apply --dry-run: sweep {sweep_id} would publish {len(records)} result(s):")
        for r in records:
            res = r["result"]
            print(f"  {r['facility']:<11} {r['route']:<9} {r['level']:<9} {res['result']}: {res['reason']}")
        print("Nothing was written, committed or pushed.")
        return EXIT_OK
    if a.results is None:
        try:
            out_dir = branch.prepare(REPO, root / "facility-status")
        except branch.BranchError as exc:
            print(f"facility-status: {exc}")
            return EXIT_GIT
        if a.push:
            print_pending(root)
    else:
        out_dir = a.results
    today = clock().astimezone(dt.UTC).date()
    return publish(out_dir, worktree=a.results is None, facilities=facilities, records=records, today=today,
                   message=f"sweep {sweep_id}: applied", push=a.push, saved=a.apply, results_dir=root / "results")


if __name__ == "__main__":
    from live import run  # the module under its own name, not __main__: a worker unpickles the plan it is sent

    code = run.main()
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)   # the Globus Compute SDK can leave threads that hold the interpreter open (registry_reprove.py)
