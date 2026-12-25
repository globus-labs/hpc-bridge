"""Configuration: the accessors for most environment variables hpc-bridge reads, and the runtime tunables (split
step 2, 2026-09-03). One place to read them, one `or None` idiom — an empty HPC_BRIDGE_ACCOUNT used to reach a
Slurm template as `account: ""` because callers disagreed on that (code-quality review D7). A few are read where
they are used instead (the state directory, the journal, the envelope ceiling, …). The vault's
Reference/Configuration.md is the human-readable twin of the accessors below, and its note "Where these are read"
names every variable read elsewhere, and where (tests/test_spend_followups_leftovers.py holds it to that).
"""
from __future__ import annotations

import math
import os
import re
import stat
import sys
from pathlib import Path

from .catalog.search import PUBLIC_REGISTRY_INDEX


def env(name: str) -> str | None:
    """A stripped environment value, or None when unset/empty — the one idiom."""
    val = os.environ.get(name, "").strip()
    return val or None


def ssh_user() -> str | None: return env("HPC_BRIDGE_SSH_USER")
def ssh_key() -> str | None: return env("HPC_BRIDGE_SSH_KEY")
def ssh_host() -> str | None: return env("HPC_BRIDGE_SSH_HOST")
def account() -> str | None: return env("HPC_BRIDGE_ACCOUNT")
def partition() -> str | None: return env("HPC_BRIDGE_PARTITION")
def remote_venv() -> str | None: return env("HPC_BRIDGE_REMOTE_VENV")
def machine() -> str | None: return env("HPC_BRIDGE_MACHINE")
# Which route of HPC_BRIDGE_MACHINE the startup pin takes ("facility" | "personal"); unset: the facility route where the
# entry offers one, else its one route (binding._catalog_facility).
def route() -> str | None: return env("HPC_BRIDGE_ROUTE")
def endpoint_name() -> str | None: return env("HPC_BRIDGE_ENDPOINT_NAME")
def scratch() -> str | None: return env("HPC_BRIDGE_SCRATCH")


def names_machine(*names: str) -> bool:
    """Whether HPC_BRIDGE_MACHINE names the facility known by `names` (its catalog id and subject): the ONE facility
    the env presets HPC_BRIDGE_ACCOUNT and HPC_BRIDGE_PARTITION apply to (binding._names_machine adds an alias the
    startup pin resolved). Unset: no facility."""
    m = machine()
    return m is not None and m in names


def search_index() -> str:
    """The registry to read: the built-in public one unless HPC_BRIDGE_SEARCH_INDEX overrides it."""
    return env("HPC_BRIDGE_SEARCH_INDEX") or PUBLIC_REGISTRY_INDEX


def omit_instructions() -> bool:
    """Suppress the MCP `instructions` guidance pointer. A host that already delivers the driving-hpc guidance by
    another route sets HPC_BRIDGE_OMIT_INSTRUCTIONS=1 — Claude Code does, in .mcp.json, because it loads the skill —
    so it gets no pointer (no duplication, no extra tokens). Every other host leaves it unset and gets the pointer,
    then fetches the full guidance resource on demand (the lazy, Claude-Code-like path)."""
    v = env("HPC_BRIDGE_OMIT_INSTRUCTIONS")
    return v is not None and v.strip().lower() not in ("", "0", "false", "no", "off")


_ON = ("1", "true", "yes", "on")
_OFF = ("0", "false", "no", "off")


def reach() -> bool:
    """HPC_BRIDGE_REACH: whether the server registers the tools that START reach work — batches, jobs and their
    envelope, campaigns and swarms (run_batch, submit_job, open_campaign, open_swarm, assign_node) — and run_shell's
    confirm_spend and node. Off by default: one agent at its REPL needs none of them (the tools that manage reach
    work, status and cancel, are always there). Read once, when the server starts (server.REACH): a change needs a
    restart. 1/true/yes/on turns it on; unset, empty or 0/false/no/off leaves it off;
    anything else leaves it off and says so on stderr."""
    v = env("HPC_BRIDGE_REACH")
    if v is None or v.lower() in _OFF:
        return False
    if v.lower() in _ON:
        return True
    print(f"hpc-bridge: ignoring invalid HPC_BRIDGE_REACH={v!r}; the reach tools are off (set 1 to turn them on)",
          file=sys.stderr)
    return False


def counterpart_pool() -> bool:
    """HPC_BRIDGE_COUNTERPART_POOL: whether a campaign opened now, on an endpoint of the user's own, runs its blocks as
    scheduler jobs of its own, each with hpc-bridge's node program (hpc_bridge.counterpart_pool), instead of as Globus
    Compute's blocks. Off by default. Read when a campaign is opened: one that is open keeps the kind it was opened
    with, whatever this says later. 1/true/yes/on turns it on; unset, empty or 0/false/no/off leaves it off; anything
    else leaves it off and says so on stderr."""
    v = env("HPC_BRIDGE_COUNTERPART_POOL")
    if v is None or v.lower() in _OFF:
        return False
    if v.lower() in _ON:
        return True
    print(f"hpc-bridge: ignoring invalid HPC_BRIDGE_COUNTERPART_POOL={v!r}; campaigns run on Globus Compute's blocks "
          "(set 1 to run them on scheduler jobs of their own)", file=sys.stderr)
    return False


# Whether a job hpc-bridge writes starts a steward beside its payload (vault `Modules/stewards.md`). This constant is
# the default: on for every user since 2026-12-16 (the user's call; the consent note of `Planned/Stewards.md` §8, the
# disclosure in docs/user/stewards.md). HPC_BRIDGE_STEWARDS=0 still turns it off.
STEWARDS_DEFAULT = True


def stewards() -> bool:
    """HPC_BRIDGE_STEWARDS: whether the jobs hpc-bridge writes start a steward, a small agent beside the payload that
    reports to the exchange first-hand (hpc_bridge.stewards). Read once, when the server starts (server.STEWARDS,
    carried as AppCtx.stewards): a change needs a restart. The one reader of the variable. 1/true/yes/on turns it on
    and 0/false/no/off turns it off; unset or empty is STEWARDS_DEFAULT; anything else is STEWARDS_DEFAULT, said on
    stderr."""
    v = env("HPC_BRIDGE_STEWARDS")
    if v is None:
        return STEWARDS_DEFAULT
    if v.lower() in _ON:
        return True
    if v.lower() in _OFF:
        return False
    if v not in _SAID_INVALID:   # said once per process (an AppCtx built without `stewards=` reads it again)
        _SAID_INVALID.add(v)
        print(f"hpc-bridge: ignoring invalid HPC_BRIDGE_STEWARDS={v!r}; using the default ({int(STEWARDS_DEFAULT)})",
              file=sys.stderr)
    return STEWARDS_DEFAULT


_SAID_INVALID: set[str] = set()


def counterpart_repl() -> bool:
    """HPC_BRIDGE_COUNTERPART_REPL: whether a session's next compute block on a personal endpoint is one scheduler job
    that hpc-bridge submits itself and that runs the node program (hpc_bridge.counterpart_driver), rather than a pilot
    job of the Globus Compute user endpoint. Off by default. Read when a block's request is made, once per yes: a block
    that is up keeps its kind. The one reader of the variable. 1/true/yes/on turns it on; unset, empty or
    0/false/no/off leaves it off; anything else leaves it off and says so on stderr once."""
    v = env("HPC_BRIDGE_COUNTERPART_REPL")
    if v is None or v.lower() in _OFF:
        return False
    if v.lower() in _ON:
        return True
    if v not in _SAID_INVALID_REPL:
        _SAID_INVALID_REPL.add(v)
        print(f"hpc-bridge: ignoring invalid HPC_BRIDGE_COUNTERPART_REPL={v!r}; it stays off (set 1 to turn it on)",
              file=sys.stderr)
    return False


_SAID_INVALID_REPL: set[str] = set()


# Whether the stewards also sample their node — its CPU, memory and load, their job's cgroup, its GPUs — into their
# records' mailboxes once a minute, for the node telemetry page (vault `Planned/Node telemetry.md`). It rides the
# stewards: with stewards off it does nothing. This constant is the default: on since 2026-12-16, with the stewards
# (the user's call). HPC_BRIDGE_TELEMETRY=0 turns it off alone.
TELEMETRY_DEFAULT = True


def telemetry() -> bool:
    """HPC_BRIDGE_TELEMETRY: whether the stewards sample their node and job once a minute (hpc_bridge.telemetry). Read
    once, when the server starts (server.TELEMETRY, carried as AppCtx.telemetry): a change needs a restart. The one
    reader of the variable. 1/true/yes/on turns it on and 0/false/no/off turns it off; unset or empty is
    TELEMETRY_DEFAULT; anything else is TELEMETRY_DEFAULT, said on stderr once."""
    v = env("HPC_BRIDGE_TELEMETRY")
    if v is None:
        return TELEMETRY_DEFAULT
    if v.lower() in _ON:
        return True
    if v.lower() in _OFF:
        return False
    if v not in _SAID_INVALID_TELEMETRY:
        _SAID_INVALID_TELEMETRY.add(v)
        print(f"hpc-bridge: ignoring invalid HPC_BRIDGE_TELEMETRY={v!r}; using the default ({int(TELEMETRY_DEFAULT)})",
              file=sys.stderr)
    return TELEMETRY_DEFAULT


_SAID_INVALID_TELEMETRY: set[str] = set()


# How to turn node telemetry off, as the page and `hpc-bridge dashboard --help` say it (hpc_bridge.dashboard): here, so
# the variables are named in one module only. Its claims are the code's: each server reads the flag once at its start
# (`telemetry`); a server with it off keeps no sample (telemetry.sample_of), but one with it on, bound to the same
# endpoint, reads the same mailboxes (telemetry._to_read); the next install leaves `telemetry_s` out of the facility
# home's counterpart.json (node_install.node_config) — on an SSH route a steward placement's (stewards._install), on a
# facility endpoint its next session block's lay-down (stewards.lay_down_soon: a placement there installs nothing); a
# running node process reads that file again at each sampling tick (counterpart.TelemetrySwitch); samples kept expire
# after telemetry.KEEP_S (7 days).
TELEMETRY_OFF_WORDS = (
    "Node telemetry is on by default, with the stewards it rides. "
    "To turn node telemetry off, set HPC_BRIDGE_TELEMETRY=0 in the environment of every hpc-bridge server you run "
    "(each MCP server's) and restart them; HPC_BRIDGE_STEWARDS=0 turns it off with the stewards it rides. A server "
    "with it off keeps no sample (one still on, bound to the same endpoint, would). Stewards already running on "
    "compute nodes stop sampling within a minute of the next install on their facility, which rewrites its "
    "counterpart.json without the sampling period (an SSH route's next steward placement, or a facility endpoint's "
    "next session block that carries a steward), else when their jobs end; what they send meanwhile is never kept by "
    "a server with it off. Samples already kept expire after 7 days.")

# What one sample holds, as the page and `hpc-bridge dashboard --help` say it (the exact keys: vault
# `Planned/Node telemetry.md` §1a; counterpart.NodeSampler.sample, job_gpus).
TELEMETRY_SAMPLE_WORDS = (
    "Each steward, each other node of a multi-node job (its node sampler) and each node of a swarm samples once a "
    "minute: its job's CPU use, CPUs, memory use, memory limit and OOM kills (its cgroup); "
    "the node's CPU count and memory size; and the utilisation and memory of the job's own GPUs, never another job's "
    "(every GPU of a node the job holds whole; elsewhere none the scheduler does not name). The node's own CPU, load "
    "and memory use go only where the job's "
    "cgroup cannot be read. Numbers only: no path, user name, process name or command.")


# What the one ask for the stewards' exchange consent says (login_gate.ask_exchange_consent, and authenticate with
# stewards=True; vault `Planned/Stewards.md` §8, B since 2026-12-17). The consent is optional: hpc-bridge's own login
# never asks it (login.required_scopes), so declining it, or never answering, stores nothing and changes nothing else —
# the work placed meanwhile has no steward (stewards.NO_CONSENT). The way to give it later is EXCHANGE_CONSENT_LATER.
EXCHANGE_CONSENT_WHY = (
    "job stewards, on by default, report through the Academy exchange, which needs one more Globus consent — "
    "optional: docs/user/stewards.md says what they send. Declining or ignoring it changes nothing else: hpc-bridge "
    "works without stewards in this server, and work it places meanwhile has none")
EXCHANGE_CONSENT_LATER = "To turn stewards on later, call authenticate(stewards=True)."

def _test_number(name: str) -> float | None:
    """A TEST-ONLY knob's positive number, or None (unset, empty, or not a positive number)."""
    v = env(name)
    try:
        n = float(v) if v else None
    except ValueError:
        return None
    return n if n is not None and n > 0 else None


def steward_test_token_s() -> float | None:
    """HPC_BRIDGE_STEWARD_TEST_TOKEN_S — TEST ONLY (the fake cluster's rotation cell; vault `Planned/Stewards.md` §15):
    the stewards' exchange token is a stand-in minted by this process (hpc_bridge.stewards._stand_in), living this many
    seconds, and the token's margin and the rotation's period scale with it. Unset in every real use: None."""
    return _test_number("HPC_BRIDGE_STEWARD_TEST_TOKEN_S")


def steward_test_host_gb() -> float | None:
    """HPC_BRIDGE_STEWARD_TEST_HOST_GB — TEST ONLY (the fake cluster's shared-process cell, whose nodes hold 4000 MB):
    the memory a job needs to carry its node's shared steward process, in GB of 1000 MB (as the floor counts them), in
    place of stewards.STEWARD_MIN_MEM_MB. Unset in every real use: None."""
    v = env("HPC_BRIDGE_STEWARD_TEST_HOST_GB")
    try:
        n = float(v) if v else None
    except ValueError:
        return None
    return n if n is not None and n >= 0 else None


def catalog_file() -> str | None:
    """A LOCAL catalog (seed-format YAML file or directory) that replaces the registry entirely — a dev/test seam:
    the agentic fake cluster's facility MEPs get fresh UUIDs per cluster and cannot live in the public registry, and a
    curator can rehearse a seed entry before ingesting it. Never set in normal use (the registry is the catalog)."""
    return env("HPC_BRIDGE_CATALOG_FILE")


def user_dir() -> Path:
    """The local globus_compute dir for the endpoint CLI subprocess (NOT the SDK's token store, which
    follows GLOBUS_COMPUTE_USER_DIR / ~/.globus_compute — see Reference/Configuration)."""
    return Path(env("HPC_BRIDGE_USER_DIR") or str(Path.home() / ".globus_compute"))


def plugin_data_dir() -> Path:
    return Path(env("CLAUDE_PLUGIN_DATA") or str(Path.home() / ".hpc-bridge"))


def release_attempts() -> int:
    return max(1, _env_int("HPC_BRIDGE_RELEASE_ATTEMPTS", 3))


def release_backoff_s() -> float:
    backoff = _env_float("HPC_BRIDGE_RELEASE_BACKOFF_S", 6.0)
    return max(0.0, backoff) if math.isfinite(backoff) else 6.0


# How long a stop waits for our checks still queued on a FRESH compute user endpoint to resolve
# (stopping._stop_endpoint): once it has cancelled that endpoint's first pilot (or one died before it connected),
# parsl reads the job as MISSING at its next scheduler status poll (at most every 60 s for Slurm and PBS —
# `status_polling_interval`, parsl 2026.4.20 to 2026.10.12), on its JobStatusPoller tick (`strategy_period: 5` in
# hpc-bridge's templates), trips its block-error handler (bad state) and fails every task it holds — our check among
# them. 60 + 5 s, plus 25 s for the failure to reach the web service and for our task lookups: 90 s, so one stop
# usually ends `down` instead of a second call. It bounds the call; a check still queued at the end is said as such
# (`draining`), never presumed gone. Read at each stop; 0 turns the wait off.
STOP_CHECK_WAIT_S = 90.0
_STOP_CHECK_WAIT_MAX_S = 120.0
# The most one stop_endpoint call takes, its releases and task lookups included: under the 300 s a tool call may run in
# the clients that drive hpc-bridge (Hermes, Pi), with room for the heartbeat and the answer. Past it, a stop says what
# it could not confirm (`draining`) instead of running on.
STOP_CALL_BUDGET_S = 180.0


def stop_check_wait_s() -> float:
    """The stop's bounded wait for our queued checks: STOP_CHECK_WAIT_S, unless HPC_BRIDGE_STOP_CHECK_WAIT_S overrides
    it (within [0, 120] s, so the whole call — a release before it, and one more release and lookups after — fits in
    STOP_CALL_BUDGET_S)."""
    return min(max(0.0, _env_float("HPC_BRIDGE_STOP_CHECK_WAIT_S", STOP_CHECK_WAIT_S)), _STOP_CHECK_WAIT_MAX_S)


# Heartbeats (30 s each) an idle COMPUTE user endpoint stays up before it exits (Profile.uep_idle_heartbeats), written
# into the UEP template when hpc-bridge configures an endpoint — so a change applies to endpoints configured after it.
UEP_IDLE_HEARTBEATS = 20


def uep_idle_heartbeats() -> int:
    """HPC_BRIDGE_UEP_IDLE_HEARTBEATS, else UEP_IDLE_HEARTBEATS: a whole number >= 0, written into the template of an
    endpoint hpc-bridge configures from now on. 0 there keeps every compute user endpoint running once started, so such
    an endpoint gets no fresh one per block request. An endpoint configured earlier keeps what its own template says."""
    raw = _env_float("HPC_BRIDGE_UEP_IDLE_HEARTBEATS", UEP_IDLE_HEARTBEATS)
    return int(raw) if math.isfinite(raw) and raw >= 0 else UEP_IDLE_HEARTBEATS


def charge_factor() -> float | None:
    """HPC_BRIDGE_CHARGE_FACTOR: what one node-hour of a billed block costs, in the allocation's units — or None when
    it is not set (or not a number of 0 or more): the rate is then not known, and `session_spend` counts node-hours
    (`session_spend_unit` says so), never a 0 that reads as free. Set, it counts node-hours × this, in billing units. A
    local development endpoint's compute shape counts as billed too (nothing marks it free), so it reads its
    node-hours as well unless this is set to 0."""
    raw = os.environ.get("HPC_BRIDGE_CHARGE_FACTOR", "").strip()
    if not raw:
        return None
    try:
        value = float(raw)
    except ValueError:
        value = math.nan
    if not (math.isfinite(value) and value >= 0):
        print(f"hpc-bridge: ignoring invalid HPC_BRIDGE_CHARGE_FACTOR={raw!r}; the charge rate is not known",
              file=sys.stderr)
        return None
    return value


def max_task_s() -> float:
    return _env_float("HPC_BRIDGE_MAX_TASK_S", 0.0)


def login_wait_s() -> float:
    """How long a tool call waits for a browser login to land before returning needs_login. Long enough
    for a real IdP round-trip (password + Duo), short enough to stay well under the flow's TTL and any
    MCP tool timeout (run_shell already blocks far longer)."""
    return _env_float("HPC_BRIDGE_LOGIN_WAIT_S", 90.0)


def _require_env(name: str) -> str:
    val = os.environ.get(name, "").strip()
    if not val:
        raise RuntimeError(f"{name} is required for the selected HPC_BRIDGE_MACHINE")
    return val

def _control_settings() -> tuple[str | None, int]:
    """ControlMaster socket dir + persist for SSH multiplexing — one authentication for the whole
    bootstrap+discovery. Shared by _slurm_facility and the discovery probe so they reuse ONE master
    (same user@host ⇒ same %C socket). HPC_BRIDGE_SSH_CONTROL_PERSIST=0 disables it (control_dir=None)."""
    try:
        persist = int((os.environ.get("HPC_BRIDGE_SSH_CONTROL_PERSIST", "60") or "60").strip())
    except ValueError:
        persist = 60
    if persist <= 0:
        return None, 60
    named = os.environ.get("HPC_BRIDGE_SSH_CONTROL_DIR", "").strip()
    if named:
        cd = _named_control_dir(named)
    else:
        from .state import _state_dir

        cd = _short_control_dir(str(_state_dir() / "cm"))
    _private_makedirs(cd)
    if named:   # judged again once the dirs exist: one a neighbour made in the gap is not taken as ours (review)
        _named_control_dir(named)
    os.chmod(cd, 0o700)  # the socket lets commands run on the master without re-auth
    return cd, persist

def _private_makedirs(path: str) -> None:
    """`path` and every missing dir on the way, each made 0700 — never `os.makedirs`'s 0777 & ~umask for the parents
    (0775 under a umask of 002, Debian's default): the next call's parent check would refuse what this one made
    (review of #323). Dirs that already exist are left as they are."""
    missing = []
    p = os.path.abspath(path)
    while not os.path.lexists(p):
        missing.append(p)
        parent = os.path.dirname(p)
        if parent == p:
            break
        p = parent
    for d in reversed(missing):
        try:
            os.mkdir(d, 0o700)
        except FileExistsError:
            pass   # made meanwhile (another process): `_control_settings` judges the named dir again after this

def _named_control_dir(value: str) -> str:
    """HPC_BRIDGE_SSH_CONTROL_DIR: the socket dir a process with a state dir of its own shares with the user (the live
    facility runner, at `~/.hpc-bridge/cm`, where the user's ssh config keeps their MFA facilities' masters). A teardown
    never closes a shared connection (#321). A value that cannot serve is refused — never silently replaced by another
    dir, as the default's `_short_control_dir` may be: relative, too long for a socket path, or a symlink, a file or
    someone else's dir at that name; a path ssh cannot take as a ControlPath (whitespace splits it, `%` is expanded);
    or a dir under a parent someone else can write (they could rename ours away after this check and plant their own:
    an ssh mux client does not check who owns the master, and ours carries seeded credentials)."""
    cd = os.path.expanduser(value)
    why = ("is not an absolute path" if not os.path.isabs(cd) else
           "has whitespace, a quote or a `%`, which ssh cannot take in a ControlPath"
           if re.search(r"""[\s%"']""", cd) else
           f"is too long for an SSH socket path (at most {_CONTROL_PATH_BUDGET} bytes)"
           if len(os.fsencode(cd)) > _CONTROL_PATH_BUDGET else None)
    if why is None and os.path.lexists(cd):
        st = os.lstat(cd)   # lstat: a planted symlink must not pass as the dir
        why = ("is a symlink" if stat.S_ISLNK(st.st_mode) else "is not a directory" if not stat.S_ISDIR(st.st_mode)
               else "belongs to another user" if hasattr(os, "getuid") and st.st_uid != os.getuid() else None)
    if why is None:
        why = _unsafe_parent(cd)
    if why is not None:
        raise ValueError(f"HPC_BRIDGE_SSH_CONTROL_DIR={value!r} {why}: unset it, or name a short directory of yours")
    return cd

def _unsafe_parent(path: str) -> str | None:
    """Why someone else could replace `path`, or None. POSIX only. Every existing ancestor — of the path as written
    AND of where it really leads (review of #323: a symlinked ancestor, `~/proj -> /project/<group>/…`, had been judged
    by the link's own dir; a link in a dir others can write can be swapped, whoever owns it) — must belong to us or
    root and not be writable by group or others without the sticky bit (/tmp's kind is fine); and a symlink on the
    way as written must be ours or root's (its owner could re-point it)."""
    if not hasattr(os, "getuid"):
        return None
    uid = os.getuid()
    for p in _ancestors(path):
        if os.path.islink(p) and os.lstat(p).st_uid not in (uid, 0):
            return f"goes through {p}, a symlink another user owns"
    for p in (*_ancestors(path), *_ancestors(os.path.realpath(path))):
        if os.path.exists(p):
            st = os.stat(p)
            if st.st_uid not in (uid, 0):
                return f"is under {p}, which belongs to another user"
            if st.st_mode & (stat.S_IWGRP | stat.S_IWOTH) and not st.st_mode & stat.S_ISVTX:
                return f"is under {p}, which is writable by others"
    return None

def _ancestors(path: str) -> list[str]:
    """`path`'s ancestors, nearest first, up to the root."""
    out, p = [], os.path.dirname(path)
    while True:
        out.append(p)
        parent = os.path.dirname(p)
        if parent == p:
            return out
        p = parent

def _short_control_dir(preferred: str) -> str:
    if len(preferred) <= _CONTROL_PATH_BUDGET:
        return preferred
    for cand in (str(Path.home() / ".hpc-bridge" / "cm"), f"/tmp/hpcb-cm-{os.getuid()}"):
        if len(cand) <= _CONTROL_PATH_BUDGET:
            if os.path.lexists(cand):
                st = os.lstat(cand)  # lstat: a planted SYMLINK at our predictable name must not pass as ours (B-04)
                if stat.S_ISLNK(st.st_mode) or st.st_uid != os.getuid():
                    continue  # a shared-host squat on our predictable name: never put our socket in someone else's dir
            return cand
    return preferred  # nothing short exists; ssh will say so

def _env_float(name: str, default: float) -> float:
    """A number from the environment: the default when unset or empty, and — said on stderr — when not a number."""
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return float(raw)
    except ValueError:
        print(f"hpc-bridge: ignoring invalid {name}={raw!r}; using {default}", file=sys.stderr)
        return default

def _env_int(name: str, default: int) -> int:
    """A whole number from the environment: the default when unset or empty, and — said on stderr — when not one."""
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError:
        print(f"hpc-bridge: ignoring invalid {name}={raw!r}; using {default}", file=sys.stderr)
        return default

def _env_mode(default: str = "batch") -> str:
    mode = os.environ.get("HPC_BRIDGE_PROFILE", default)
    if mode not in ("interactive", "batch"):
        print(f"hpc-bridge: ignoring invalid HPC_BRIDGE_PROFILE={mode!r}; using {default}", file=sys.stderr)
        return default
    return mode

def _env_endpoint_id() -> str | None:
    """An existing endpoint UUID to dispatch to — the local-dev opt-in, on every OS.

    With no machine pinned, HPC_BRIDGE_ENDPOINT_ID is the ONLY local-dev path: the server
    dispatches to that endpoint (one you run yourself, e.g. in a Linux container) instead of
    provisioning one. Unset, the unpinned server is unbound: the tools that need a facility
    answer "No facility connected" until connect_facility binds one (binding._default_local_facility).
    A HPC_BRIDGE_MACHINE pin that fails at boot ignores it: that boot is unbound, endpoint included.
    """
    eid = os.environ.get("HPC_BRIDGE_ENDPOINT_ID", "").strip()
    return eid or None


# Unix socket paths are capped (104 bytes on macOS, 108 on Linux). ssh expands the `%C` in our
# ControlPath to a 40-hex hash and checks the WHOLE path, so a long state dir fails every SSH with
# "ControlPath too long" before authentication (found on the stranger's walk with a deep temp dir;
# a long username under the plugin data dir gets there too). Keep the socket dir short.
_CONTROL_PATH_BUDGET = 100 - 1 - 40  # dir + '/' + %C must stay under the cap with margin


CANARY_TTL_S = 45.0  # trust a confirmed worker this long before re-canarying. Safe: an idle
# block needs >= max_idletime (default 600s) of SILENCE to release, so a worker seen <45s ago
# cannot have idle-released out from under us — except that parsl only resets its idle timer for a
# task one of its scaling passes sees, so short commands may not keep a block alive (vault: Concepts/Cost control.md).
TRANSIENT_CONFLICT_LIMIT = 3  # consecutive RESOURCE_CONFLICT dispatch refusals before we stop saying 'call again'
CANARY_TIMEOUT_S = 8.0  # a live worker answers in ~1-2s; a cold block blows past this -> not warm
CANARY_TIMEOUT_MAX_S = 120.0  # the test seam's ceiling: the check holds app.lock, so a long one holds stop_endpoint
_CANARY_SEAM_NOTED: set[str] = set()   # out-of-range seam values already reported (once each, not at every check)


def canary_timeout_s() -> float:
    """How long a check's canary waits for a worker: CANARY_TIMEOUT_S, unless HPC_BRIDGE_CANARY_TIMEOUT_S overrides it.
    A TEST SEAM, never set in normal use: the agentic harness lengthens it so a block that replaced a cancelled one can
    answer INSIDE the check (scenario `reap_replaced_block` — the reap found by job id, #173). Read at each check.
    It only LENGTHENS the wait, within [CANARY_TIMEOUT_S, CANARY_TIMEOUT_MAX_S]: a shorter wait would read a live block
    as reaped, and the check holds app.lock (a stop waits behind it). A value below the range, invalid or not finite
    keeps the default; one above it is capped; either is said once on stderr."""
    raw = env("HPC_BRIDGE_CANARY_TIMEOUT_S")
    val = _env_float("HPC_BRIDGE_CANARY_TIMEOUT_S", CANARY_TIMEOUT_S)
    in_range = math.isfinite(val) and val >= CANARY_TIMEOUT_S
    use = min(val, CANARY_TIMEOUT_MAX_S) if in_range else CANARY_TIMEOUT_S
    if raw is not None and use != val and raw not in _CANARY_SEAM_NOTED:
        _CANARY_SEAM_NOTED.add(raw)
        print(f"hpc-bridge: HPC_BRIDGE_CANARY_TIMEOUT_S={raw!r} is outside [{CANARY_TIMEOUT_S:g}, "
              f"{CANARY_TIMEOUT_MAX_S:g}] s; using {use:g}", file=sys.stderr)
    return use


# How long ONE teardown_endpoint call waits for the login-node ops (gce stop + delete over SSH) before handing back
# `tearing_down`. Well inside any MCP client's tool window: Expanse's stop + delete take ~3 min on its filesystem (live
# 2026-09-04) and the call used to fall into the client's 120 s background rescue — a client without one would cancel
# the request and could interrupt the ops half-way. The ops run in a server-side task; a later call reports the result.
TEARDOWN_WAIT_S = 60.0
_TEARDOWN_SEAM_NOTED: set[str] = set()   # out-of-range seam values already reported (once each)


def teardown_wait_s() -> float:
    """How long one teardown_endpoint call waits for the login-node ops: TEARDOWN_WAIT_S, unless
    HPC_BRIDGE_TEARDOWN_WAIT_S overrides it. A TEST SEAM, never set in normal use: the agentic harness shortens it so
    the server-task path (`tearing_down`, then a call again) shows on a cluster whose whole teardown takes seconds
    (scenario `teardown_slow_fs`). Read at each teardown call. It only SHORTENS the wait, within [0, TEARDOWN_WAIT_S]:
    a longer one risks the MCP client's tool window, the reason the ops run in a server task. A value below the range,
    not a number or not finite keeps the default; one above it is capped; any of these is said once on stderr (once per
    value, not at every call)."""
    raw = env("HPC_BRIDGE_TEARDOWN_WAIT_S")
    try:
        val = float(raw) if raw is not None else TEARDOWN_WAIT_S
    except ValueError:
        val = math.nan   # not a number: the default, said below
    in_range = math.isfinite(val) and val >= 0
    use = min(val, TEARDOWN_WAIT_S) if in_range else TEARDOWN_WAIT_S
    if raw is not None and use != val and raw not in _TEARDOWN_SEAM_NOTED:
        _TEARDOWN_SEAM_NOTED.add(raw)
        print(f"hpc-bridge: HPC_BRIDGE_TEARDOWN_WAIT_S={raw!r} is not a number of seconds in [0, {TEARDOWN_WAIT_S:g}]; "
              f"using {use:g}", file=sys.stderr)
    return use


# --- long-task submit/poll bounds (#21) ---
# The client blocks up to SYNC_WAIT_S for a task's result; a task still running past it is NOT cut —
# the caller gets a poll handle (poll_task) and the task runs on up to its ceiling. _runner_for clamps
# the effective wait strictly below the ceiling so a task finishing near the boundary still returns.
SYNC_WAIT_S = _env_float("HPC_BRIDGE_SYNC_WAIT_S", 120.0)
# A task's ceiling = the block walltime − this margin, counted from the task's start: `timeout` on the worker kills it
# there (exit 124, its output kept: runner._under_ceiling). Only a task that starts within this margin of the block's
# start is cut before the scheduler ends the block; one started later meets the block's end first (a lost worker, not a
# 124). See _task_ceiling_s.
TASK_CEILING_MARGIN_S = 20.0

# A just-submitted pilot takes a beat to appear in squeue/qstat, so "no pilot" during the first ~45s
# of a block's cold-start is NORMAL, not a rejection. Only past this grace do we surface the rejection
# hint — else every healthy warm-up cries wolf (caught live on globus1, [#32]).
PROVISION_GRACE_S = 45.0


def _parse_hhmmss(s: str | None) -> int:
    """HH:MM:SS (also H:MM:SS / MM:SS / SS) -> seconds. Deterministic and total: returns 0 on anything
    missing or malformed so callers fall back rather than crash; never negative."""
    if not s:
        return 0
    text = str(s).strip()
    days = 0
    if "-" in text:  # Slurm's "days-hours[:minutes[:seconds]]" (a 2-day walltime parsed as 0 -> a 300 s ceiling)
        d, _, text = text.partition("-")
        if not d.isdigit() or not text:
            return 0
        days = int(d)
        parts = text.split(":")
        if not 1 <= len(parts) <= 3 or not all(p.strip().isdigit() for p in parts):
            return 0
        parts = parts + ["0"] * (3 - len(parts))  # after a day count the first field is HOURS
    else:
        parts = text.split(":")
        if not 1 <= len(parts) <= 3 or not all(p.strip().isdigit() for p in parts):
            return 0
        if len(parts) == 1:  # Slurm: a bare number is MINUTES (`--time=30`), not seconds (review 2)
            return int(parts[0]) * 60
    secs = 0
    for p in parts:
        secs = secs * 60 + int(p)
    return days * 86400 + secs

def _task_ceiling_s(uec: dict) -> float:
    """The per-task kill ceiling (seconds) given to the runner: the worker kills a task this long after it
    starts and returns 124 (runner._under_ceiling) — the block walltime minus a margin, so a task started with the block
    is cut just BEFORE the scheduler reclaims it — optionally capped by HPC_BRIDGE_MAX_TASK_S (unset = the full block
    walltime — the deterministic default). Falls back to a safe non-zero value when the block walltime is absent."""
    block_s = _parse_hhmmss(uec.get("walltime"))
    ceiling = block_s - TASK_CEILING_MARGIN_S
    if ceiling <= 0:  # missing/tiny walltime (e.g. LocalFacility has none) -> a safe default
        ceiling = max(SYNC_WAIT_S + TASK_CEILING_MARGIN_S, 300.0)
    cap = max_task_s()
    if cap > 0:
        ceiling = min(ceiling, cap)
    return float(ceiling)
