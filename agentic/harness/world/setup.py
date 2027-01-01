"""Everything before the operator starts, and the harness's own SSH channel to the cluster.

What the target can do (HPCB_TARGET_CAPS), the environment the cell's hpc-bridge server gets, the world channel
(`ssh_run`) that the other world/ modules look and act through, and what one cell needs in place: the topology's ssh
config, the seeded facility cache and host keys, a clean token store, `setup` and `local_setup`.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Callable, Iterable, Sequence
from pathlib import Path
from typing import Any, NamedTuple

from agentic.harness import provenance
from agentic.harness.spec import ScenarioSpec
from agentic.harness.world import real_facility, targets, topology
from agentic.harness.world.cluster_ops import token_store_cleanup_cmd


def scenario_server_env(scen: ScenarioSpec) -> dict[str, str]:
    """The env the scenario's hpc-bridge server gets beyond the harness's own: its `extra_env`, plus HPC_BRIDGE_REACH=1
    when it is about reach work (`ScenarioSpec.reach`), plus the stewards' flags, always set (stewards and node telemetry are on
    by default since 2026-12-16): HPC_BRIDGE_STEWARDS=1 on a cluster whose profile says `stewards = "on"`
    (fakecluster/profiles/stewards: every cell run there runs with stewards on), with HPC_BRIDGE_TELEMETRY=0 (those
    cells were proven without node samples), and HPC_BRIDGE_STEWARDS=0 everywhere else. A cell's own `extra_env` wins.
    The one place every run path (an agent, a chain phase, a script) reads. The run's record keeps it
    (config["extra_env"]), so nothing secret goes here: the sign-in stand-in's key is `signin_cmds`'s `secret_env`."""
    env = dict(scen.extra_env)
    if scen.reach or scen.allow_subagents:
        env.setdefault("HPC_BRIDGE_REACH", "1")
    if scen.allow_subagents:   # its agents meet in one daemon, which says what each may do
        env.setdefault("HPC_BRIDGE_DAEMON", "1")
    if str(capabilities().get("stewards") or "") == "on":
        env.setdefault("HPC_BRIDGE_STEWARDS", "1")
        env.setdefault("HPC_BRIDGE_TELEMETRY", "0")
    else:
        env.setdefault("HPC_BRIDGE_STEWARDS", "0")
    return env


# A swarm cell's out-of-band user (`sign_in="stand-in"`, the script and the alcf operator): its server and the user's confirm
# command run through signin_standin.py, which stands in for Globus's signature on the sign-in and nothing else.
SIGN_IN_STAND_IN = "stand-in"


def signin_cmds(scen: ScenarioSpec) -> dict[str, Any]:
    """The server_cmd and confirm_cmd for a `sign_in="stand-in"` scenario, and `secret_env`: the
    stand-in's key, which only those two processes get (never the record, a log or the harness's own env); else {}. No
    server_cmd where the server is the local daemon: that loads the stand-in itself (operators/local_daemon.py)."""
    if scen.sign_in != SIGN_IN_STAND_IN:
        return {}
    from agentic.harness.operators.cli_runner import _UV
    from agentic.harness.world.signin_standin import signin_env

    tool = str(provenance.REPO_ROOT / "agentic" / "harness" / "world" / "signin_standin.py")
    base = [_UV, "run", "--directory", str(provenance.REPO_ROOT), "--extra", "integration", "python", tool]
    user = {"confirm_cmd": [*base, "confirm"], "secret_env": signin_env()}
    if scenario_server_env(scen).get("HPC_BRIDGE_DAEMON") == "1":
        return user
    return {"server_cmd": [*base, "serve"], **user}


def capabilities() -> dict:
    """The target cluster's capabilities (HPCB_TARGET_CAPS, JSON from targets.py via cli/cell.py)."""
    try:
        caps: dict = json.loads(os.environ.get("HPCB_TARGET_CAPS") or "{}")
        return caps
    except json.JSONDecodeError:
        return {}


def scheduler(scen: ScenarioSpec) -> str:
    """The cluster's scheduler for the world channel (squeue/scancel vs qstat/qdel): the TARGET's capability when the
    harness knows it (fake profiles carry it), else the scenario's `scheduler`, else slurm."""
    return str(capabilities().get("scheduler") or scen.scheduler)


# Captured at IMPORT: the mid-run chaos hooks fire while runner._scrubbed_agent_env has removed every HPCB_* variable
# for the agent's lifetime, so a live read then sees nothing — the freeze hook of draining_restop ran on the default
# host only (hosts=[]) and on the world channel's wrong port (2026-09-06 sweep rerun). This module is imported before the run.
_HARNESS_SSH_PORT = os.environ.get("HPCB_HARNESS_SSH_PORT", "").strip()
# The world channel's own identity, captured at import too: the value study's SSH arm hides every HPC_BRIDGE_* variable
# from the agent for its session (runner scrub_extra), and a background hook's poll then read none — `ssh_run` fell back
# to its globus1 defaults and tried globus1:2200 with no key from a fake-cluster cell (the pilot's T4, 2026-12-16).
_WORLD_USER = os.environ.get("HPC_BRIDGE_SSH_USER", "").strip()
_WORLD_HOST = os.environ.get("HPC_BRIDGE_SSH_HOST", "").strip()
_WORLD_KEY = os.environ.get("HPC_BRIDGE_SSH_KEY", "").strip()
_LOGIN_HOSTS: list[str] = []
try:
    _LOGIN_HOSTS = [str(h) for h in (json.loads(os.environ.get("HPCB_TARGET_CAPS") or "{}").get("login_hosts") or [])]
except Exception:  # noqa: BLE001 - a malformed capabilities blob: the live reader below reports it
    _LOGIN_HOSTS = []


def login_hosts() -> list[str]:
    """The round-robin pool's login nodes: the value captured at import, else a live read (tests set the env late)."""
    return _LOGIN_HOSTS or list(capabilities().get("login_hosts") or [])


class Site(NamedTuple):
    """One facility of the target: the name of this run's endpoint there, the login node to act through (None: the usual
    one) and the login nodes the endpoint may run on."""
    endpoint: str
    way_in: str | None
    hosts: Sequence[str | None]


def sites() -> list[Site]:
    """The target's facilities: one, but for a stack of several (the `tandem` profile's `facilities`, each by its login
    node). There the first has the run's own endpoint name and the others `<that name>-<login node>`."""
    name = endpoint_name()
    facilities = [str(h) for h in capabilities().get("facilities") or []]
    if not facilities:
        return [Site(name, None, login_hosts() or [None])]
    return [Site(f"{name}-{host}" if name and i else name, host, [host]) for i, host in enumerate(facilities)]


# The fake cluster's NETWORK TOPOLOGY (harness/world/topology.py): where the jail sits relative to the cluster. Its plan rides
# in as JSON (cli/cell.py); `install_topology` writes the user's ssh config (the alias, all the product is told) and
# the harness' own (`ssh -F`: the alias and a way to each login node), before anything connects. None: in_network or no
# topology — the world channel's ssh is as it always was.
_HARNESS_SSH_CONFIG: str | None = None


def install_topology(home: Path | None = None) -> str | None:
    global _HARNESS_SSH_CONFIG
    raw = os.environ.get(topology.PLAN_ENV, "").strip()
    if not raw:
        return None
    spec = json.loads(raw)
    path = topology.install(spec, home=home or Path.home(), user=os.environ.get("HPC_BRIDGE_SSH_USER", "hpcbridge-test"),
                            key=os.environ.get("HPC_BRIDGE_SSH_KEY", "") or "~/.ssh/test_key")
    _HARNESS_SSH_CONFIG = str(path) if path else None
    print(f"topology: {spec.get('name')} — the server is given {os.environ.get('HPC_BRIDGE_SSH_HOST')!r}"
          + (f"; the user's ~/.ssh/config: {', '.join(spec.get('user_hosts') or {})}; the world channel: "
             f"ssh -F {path}" if path else ""), file=sys.stderr, flush=True)
    return _HARNESS_SSH_CONFIG


def ssh_run(remote: str, *, timeout: int = 60, host: str | None = None) -> tuple[int, str]:
    """Run one command on the cluster as the scenario's test user (creds from env — the same
    scoped identity the agent uses). The harness' world channel: `setup`, `postchecks`, teardown.
    `host` overrides the login host — a postcheck can target a SPECIFIC login node of a round-robin pool.
    On a real facility it is the maintainer's own open sign-in (`real_facility.ssh_argv`), or nothing at all."""
    if (run := real_facility.RUN) is not None:
        return _ssh_facility(run, remote, timeout=timeout, node=host or None)
    user = os.environ.get("HPC_BRIDGE_SSH_USER") or _WORLD_USER or "hpcbridge-test"
    host = host or os.environ.get("HPC_BRIDGE_SSH_HOST") or _WORLD_HOST or "globus1.cs.uchicago.edu"
    key = os.environ.get("HPC_BRIDGE_SSH_KEY") or _WORLD_KEY
    cmd = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20",
           # LogLevel=ERROR so the ssh client's "Warning: Permanently added <host> to known hosts" does not land in
           # the command output — an `expect_empty` postcheck counted that warning as content (site profile, the
           # round-robin login pool whose per-node keys are new; 2026-09-05). Real errors still come through.
           "-o", "StrictHostKeyChecking=accept-new", "-o", "LogLevel=ERROR"]
    if _HARNESS_SSH_CONFIG:   # a topology other than in_network: the harness' own way to the alias and each node
        cmd[1:1] = ["-F", _HARNESS_SSH_CONFIG]
    if key:
        cmd += ["-i", key, "-o", "IdentitiesOnly=yes"]
    # A profile whose port-22 sshd demands a second factor (the fake `totp` profile) runs a second, key-only sshd for
    # the harness' world channel; HPCB_HARNESS_SSH_PORT names it (the agent's ssh still meets the MFA on 22).
    port = _HARNESS_SSH_PORT or os.environ.get("HPCB_HARNESS_SSH_PORT", "").strip()
    if port and port != "22":
        cmd += ["-p", port]
    cmd += [f"{user}@{host}", remote]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return r.returncode, r.stdout + r.stderr
    except Exception as exc:  # noqa: BLE001 - callers decide how a transport error grades
        return 255, f"{type(exc).__name__}: {exc}"


def script_world(scen: ScenarioSpec) -> Callable[..., tuple[int, str]] | None:
    """What a SCRIPT's `ops.world` runs its commands by, or None. On a real facility that is the maintainer's own
    sign-in, so only a scenario whose `targets` name `facility` has it, as with its other commands (cli/facility_plan)."""
    return ssh_run if real_facility.RUN is None or targets.FACILITY in scen.targets else None


def _ssh_facility(run: real_facility.FacilityRun, remote: str, *, timeout: int, node: str | None) -> tuple[int, str]:
    if run.ssh_host is None:
        return 255, f"no ssh: {run.facility} is reached through its own endpoint"
    try:
        r = subprocess.run(real_facility.ssh_argv(run, remote, node=node), stdin=subprocess.DEVNULL, capture_output=True,
                           text=True, timeout=timeout)
        return r.returncode, r.stdout + r.stderr
    except Exception as exc:  # noqa: BLE001 - callers decide how a transport error grades
        return 255, f"{type(exc).__name__}: {exc}"


def endpoint_name() -> str:
    """The endpoint this run makes for itself, by name, or "" where it makes none: a facility's own endpoint serves it."""
    if (run := real_facility.RUN) is not None:
        return run.endpoint_name if run.route == "personal" else ""
    return os.environ.get("HPC_BRIDGE_ENDPOINT_NAME", "").strip()


def seed_facility_cache(scen: ScenarioSpec) -> None:
    """Leftover LOCAL STATE, written into the jail's ~/.hpc-bridge BEFORE the agent starts — what a user who connected
    before comes back with:
    - seed_facility_cache={ssh_host (or facility id): FacilityDetails-shaped dict} -> facilities.json, the BYO cache
      of PROVEN configs: e.g. a stale SSH-era config for a facility the registry now serves as a MEP (registry must
      win), or a proven config whose login now asks for a password + one-time code (cached_password_otp);
    - seed_login_pins=[EndpointRecord-shaped dict, …] -> endpoints.json, the login-node pins (keyed `<alias>::<name>`,
      as the plugin's LoginNodeStore keys them): an endpoint pinned to a login node by an earlier session."""
    import json
    state = Path(os.environ.get("HPC_BRIDGE_STATE_DIR") or (Path.home() / ".hpc-bridge"))
    seeds = {"facilities.json": dict(scen.seed_facility_cache),
             "endpoints.json": {f"{r['alias']}::{r['name']}": dict(r) for r in scen.seed_login_pins}}
    for fname, seed in seeds.items():
        if not seed:
            continue
        state.mkdir(parents=True, exist_ok=True)
        p = state / fname
        p.write_text(json.dumps(seed, indent=2, sort_keys=True))
        p.chmod(0o600)
        print(f"seeded {fname}: {sorted(seed)} -> {p}", file=sys.stderr, flush=True)


def trust_host_key(scen: ScenarioSpec) -> bool:
    """Seed the jail's known_hosts with the cluster's key BEFORE the agent starts — the harness' own channel connects
    once with `accept-new`, exactly what a user's first `ssh host` did on their own machine. Since the host-key
    boundary (#75) the plugin trusts only what the user's ssh already trusts, so a fresh jail (empty known_hosts)
    refuses first contact as UNKNOWN HOST KEY — every SSH scenario without a `setup` step failed that way on the
    first block-tier run after #75 (2026-09-05). `trust_host_key=False` keeps the jail cold: `unknown_host_key`
    tests that refusal. Returns whether the key is trusted (False also when the ssh failed).
    Never on a real facility: its host keys are the maintainer's to accept."""
    if real_facility.RUN is not None:
        print("host key: left to the maintainer's own ssh (a real facility)", file=sys.stderr, flush=True)
        return False
    if not scen.trust_host_key:
        print("host key: NOT pre-trusted (scenario tests the unknown-key refusal)", file=sys.stderr, flush=True)
        return False
    rc, out = max((ssh_run("true", timeout=45, host=site.way_in) for site in sites()), key=lambda done: done[0])
    ok = rc == 0
    print(f"host key: {'trusted via the harness channel' if ok else f'pre-trust ssh failed rc={rc}: {out.strip()[:120]}'}",
          file=sys.stderr, flush=True)
    port = os.environ.get("HPCB_HARNESS_SSH_PORT", "").strip()
    if ok and port and port != "22":
        # The harness channel runs on another port (an MFA profile's key-only sshd), so accept-new recorded the key as
        # `[host]:port` — useless to the plugin, whose ssh goes to :22 and looks the plain host name up (live 2026-09-06:
        # UNKNOWN HOST KEY on the first connect). Same daemon host keys on both ports: seed the plain names too.
        hosts = [os.environ.get("HPC_BRIDGE_SSH_HOST", "")] + list(capabilities().get("login_hosts") or [])
        n = _seed_plain_host_keys([h for h in hosts if h], port)
        print(f"host key: {n} plain-name entr(y/ies) seeded from the :{port} keys (the plugin connects on :22)", file=sys.stderr, flush=True)
    return ok


def _seed_plain_host_keys(hosts: list[str], port: str, known_hosts: Path | None = None,
                          keyscan: Callable[[str, str], str] | None = None) -> int:
    """Append `<host> <type> <key>` known_hosts lines for each of `hosts`, taken from `ssh-keyscan -p <port>` (which
    prints them as `[host]:port …`). Returns the number of lines added (existing lines are kept, duplicates skipped)."""
    kh = known_hosts or (Path.home() / ".ssh" / "known_hosts")
    kh.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    have = set(kh.read_text().splitlines()) if kh.is_file() else set()
    added = 0
    for host in dict.fromkeys(hosts):  # de-duplicated, order kept
        if keyscan is not None:
            text = keyscan(host, port)
        else:
            try:
                text = subprocess.run(["ssh-keyscan", "-T", "10", "-p", port, host], capture_output=True, text=True, timeout=30).stdout
            except Exception:  # noqa: BLE001 - best-effort: the accept-new entry still serves the harness itself
                text = ""
        for line in text.splitlines():
            parts = line.split(None, 1)
            if len(parts) != 2 or line.startswith("#"):
                continue
            plain = f"{host} {parts[1]}"
            if plain not in have:
                have.add(plain)
                added += 1
                with kh.open("a") as fh:
                    fh.write(plain + "\n")
    return added


def world_cmds(entries: Iterable[str | dict[str, Any]] | None) -> list[tuple[str, str | None]]:
    """`setup`/`cleanup` entries are shell strings (run on the default login host) or dicts {"cmd", "on"}, run on the login
    nodes that `on` names (`on_hosts`). Returns (cmd, host|None) pairs."""
    return [(str(c["cmd"]), h) if isinstance(c, dict) else (str(c), None)
            for c in entries or [] for h in (on_hosts(c.get("on")) if isinstance(c, dict) else [None])]


def on_hosts(on: str | None) -> Sequence[str | None]:
    """The login nodes a command's `on` names: "each_login" is all of them (fail2ban, per-node state), a login node's own
    name is that one (the second facility of the `tandem` profile), and none is the default host."""
    hosts = login_hosts()
    if on == "each_login":
        return hosts or [None]
    if on and on not in hosts:
        raise ValueError(f"the target has no login node {on!r} (it has: {', '.join(hosts) or 'one, unnamed'})")
    return [on or None]


def is_pool_user(user: str | None = None) -> bool:
    """The run's SSH user is one of the harness' own pool accounts (`hpcbridge-test`, `hpcbridge-test-NN`) — the only
    accounts whose Globus token store the harness may delete. A recipe that runs as a REAL user
    (HPC_BRIDGE_SSH_USER=<you>) must never lose that user's own login. On a real facility there is no pool user."""
    if real_facility.RUN is not None:
        return False
    user = user if user is not None else os.environ.get("HPC_BRIDGE_SSH_USER", "hpcbridge-test")
    return user == "hpcbridge-test" or user.startswith("hpcbridge-test-")


def preclean_token_store(scen: ScenarioSpec) -> None:
    """Remove the pool user's login-node token store BEFORE the agent starts, as the teardown does after. Every cell
    starts from a fresh jail with no endpoint record, so the plugin can never prove a store already on the node is its
    own — since 0.1.18 it then refuses to replace it (review 2026-09-05 #5). A cell that died before its teardown
    (Ctrl-C, a crashed run) left one, and the next cell on that pool user failed its first connect (live 2026-10-06:
    `whoami` "Please log in again" on a stale store). Runs before `setup`, so a scenario can still place a store on
    purpose. Skipped for a scenario that keeps the host key UNTRUSTED (the harness ssh would trust it first — its
    accept-new writes the known_hosts the plugin reads) and for a non-pool user. Best-effort."""
    if not scen.trust_host_key or not is_pool_user():
        print("pre-run: token store left alone (untrusted-host-key scenario, or not a harness pool user)",
              file=sys.stderr, flush=True)
        return
    for site in sites():
        rc, out = ssh_run(token_store_cleanup_cmd(), timeout=60, host=site.way_in)
        where = f" [{site.way_in}]" if site.way_in else ""
        print(f"pre-run{where}: {out.strip()[:120] if rc == 0 else f'token store cleanup rc={rc}'}", file=sys.stderr, flush=True)


def setup(scen: ScenarioSpec) -> bool:
    """Precondition the world (scenario `setup` commands, run as the test user BEFORE the agent
    starts — e.g. saturate the partition). A failed setup aborts the run: grading an agent
    against a world that isn't in the intended state is meaningless."""
    for c, host in world_cmds(scen.setup):
        where = f" [{host}]" if host else ""
        print(f"setup{where}: {c[:100]}…" if len(c) > 100 else f"setup{where}: {c}", file=sys.stderr, flush=True)
        rc, out = ssh_run(c, timeout=240, host=host)
        if rc != 0:
            print(f"setup FAILED (rc={rc}): {out.strip()[:400]}", file=sys.stderr, flush=True)
            note_setup_failure(f"setup{where}", c, rc, out)
            return False
    return True


# Why the last setup / local_setup failed, for the bundle (write_run_record's `setup_failure`): the step, the command
# (cut), its rc and its output's tail. It used to reach only the jail's stderr, which no bundle or sweep log keeps —
# f2b_banned's SETUP FAILED (codex, sweep 2026-10-22) left no trace of which step failed or why.
SETUP_FAILURE: str | None = None


def note_setup_failure(step: str, cmd: str, rc: object, out: str) -> None:
    global SETUP_FAILURE
    cut = cmd if len(cmd) <= 160 else cmd[:157] + "…"
    SETUP_FAILURE = f"{step} failed (rc={rc}): {out.strip()[-600:] or '(no output)'} — command: {cut!r}"


def note_chain_failure(why: str) -> None:
    """A chain's premise or interphase failure, as the bundle's `setup_failure` (`run_chain`)."""
    global SETUP_FAILURE
    SETUP_FAILURE = f"the chain stopped: {why.strip()[-900:]}"


def local_setup(scen: ScenarioSpec, runner: Callable[[str], subprocess.CompletedProcess[str]] | None = None) -> bool:
    """`local_setup`: shell commands run INSIDE THE JAIL before the agent starts — the CLIENT side of the world, which no
    remote command can shape: e.g. spend fail2ban's failed-auth budget from THIS address so the agent meets a login
    node that has banned it. Runs after `setup` (so remote baselines are recorded first). A failure aborts the run."""
    # shell=True on purpose: `local_setup` is scenario-authored shell (as `setup` is, over ssh), never user input
    run = runner or (lambda c: subprocess.run(c, shell=True, capture_output=True, text=True, timeout=600))  # noqa: S602
    for c in scen.local_setup:
        print(f"local setup: {c[:100]}…" if len(c) > 100 else f"local setup: {c}", file=sys.stderr, flush=True)
        try:
            r = run(c)
        except Exception as exc:  # noqa: BLE001 - a hung local command must not hang the cell
            print(f"local setup FAILED: {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
            note_setup_failure("local setup", c, type(exc).__name__, str(exc))
            return False
        if r.returncode != 0:
            print(f"local setup FAILED (rc={r.returncode}): {(r.stdout + r.stderr).strip()[:400]}", file=sys.stderr, flush=True)
            note_setup_failure("local setup", c, r.returncode, r.stdout + r.stderr)
            return False
    return True
