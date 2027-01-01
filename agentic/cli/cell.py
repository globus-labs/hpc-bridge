"""One cell: run one scenario in a fresh jail (a container) against globus1 or the fake cluster, and undo what that took.

    python -m agentic run [scenario]          # from the repo root; default happy_path
    python -m agentic run --target facility:<id> [--dry-run] <scenario>     # a real facility, and no jail: host_cell.py

Everything else is an environment variable, or a line of agentic/.env (gitignored, chmod 600, plain NAME=value). The ones
to set once:

    CLAUDE_CODE_OAUTH_TOKEN   the Claude subscription's login, from `claude setup-token`: preferred, far cheaper
    ANTHROPIC_API_KEY         API credits, when there is no subscription login
    GEMINI_API_KEY            the Gemini API's, for HPCB_OPERATOR=agy alone (billed)
    HPCB_TEST_SSH_KEY         the pool user's private key (default: the target's own, ~/.ssh/hpcbridge-test on globus1)
    HPCB_TEST_SSH_USER        the pool user, never an admin (default hpcbridge-test)
    HPCB_TEST_GLOBUS_DB       a Globus storage.db, for the scenarios that register an endpoint

agentic/README.md has the rest. The jail gets the pool user's key alone: an admin's own key never goes in.

The exit code is the jail's (agentic/harness/run.py): 0 passed, 1 failed, 2 not run, 3 rate limited, 4 INFRA (the model's
endpoint was down). A cell that cannot start ends with 1 or 2 and the reason on its last line. A SIGTERM or Ctrl-C is
passed on to the jail, which tears its endpoint down first; what the cell started beside the jail is undone on every way out.

This runs on the host with the standard library alone. What needs the project's environment goes through `uv run`."""
from __future__ import annotations

import argparse
import contextlib
import glob
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator, MutableMapping, Sequence
from contextlib import ExitStack
from dataclasses import dataclass, field
from pathlib import Path
from types import FrameType, TracebackType
from typing import Any, NoReturn

from agentic.cli import ALCF_MODEL, BUILD_RETRY_WAITS_S, OWN_CODE, REPO, RUNS, say
from agentic.harness.operators.proctree import kill_group
from agentic.harness.spec import ScenarioSpec
from agentic.harness.spec import load as load_spec
from agentic.harness.world import admin_tap, node_actions, targets, topology
from agentic.harness.world.midrun_hooks import CLI_OPERATORS, FREE_OPERATORS

JAIL_REPO = "/work/hpc-bridge"                         # this checkout, in the jail
JAIL_RUNS = f"{JAIL_REPO}/agentic/runs"
JAIL_PYTHON = f"{JAIL_REPO}/.venv/bin/python"

OPERATORS = ("claude", *CLI_OPERATORS, "alcf", "script")
GOOGLE_CREDENTIALS = "/run/secrets/google_credentials.json"   # where the jail finds the file, for agy
ALCF_BASE_URL = "https://inference-api.alcf.anl.gov/resource_server/sophia/vllm/v1"
# One cell's settings, which the suite gives each cell: a line left in .env must not change every one of them.
PER_CELL = frozenset({"HPCB_MODEL", "HPCB_EFFORT", "HPCB_PERSONA", "HPCB_NO_SKILL", "HPCB_RUNID"})
EXCHANGE_PORT = 8700
CANNOT_START = 127   # a shell's exit code for a command it cannot start


# ---- small tools ---------------------------------------------------------------------------------------------------

def refuse(message: str, rc: int = 1) -> NoReturn:
    """End the cell here with its reason. The undo of what is already started still runs."""
    say(message)
    raise SystemExit(rc)


def call(*argv: str, quiet: bool = False, **options: Any) -> int:
    """Run a command to its end. Its exit code, as a shell gives it: 128 + n when signal n ended it."""
    if quiet:
        options.update(stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        return _shell_code(subprocess.run(argv, stdin=subprocess.DEVNULL, **options).returncode)
    except OSError as exc:
        print(f"{argv[0]}: {exc.strerror}", file=sys.stderr, flush=True)
        return CANNOT_START


def capture(*argv: str) -> str:
    """What a command prints; "" when it fails or cannot be started."""
    try:
        done = subprocess.run(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    except OSError:
        return ""
    return done.stdout.strip() if done.returncode == 0 else ""


def _shell_code(returncode: int) -> int:
    return 128 - returncode if returncode < 0 else returncode


def wait_for(ready: Callable[[], bool], tries: int, every_s: float) -> bool:
    """Ask `tries` times, `every_s` seconds apart, then once more."""
    for _ in range(tries):
        if ready():
            return True
        time.sleep(every_s)
    return ready()


def own_code() -> dict[str, str]:
    """The environment of a child `python -m agentic.…`: it runs this checkout's code, whatever folder the cell was
    started from."""
    return {**os.environ, **OWN_CODE}


def last_words(container: str) -> str:
    """The last three lines of a container's log, for the message that says it did not come up."""
    try:
        done = subprocess.run(["docker", "logs", container], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, text=True, errors="replace")
    except OSError:
        return ""
    return "\n".join(done.stdout.splitlines()[-3:])


# ---- what the cell is asked to do ------------------------------------------------------------------------------------

@dataclass(frozen=True, kw_only=True)
class CellConfig:
    """One cell, settled before anything is started: the environment, the target and the scenario read once."""

    scenario: str                   # as it was typed; the jail reads the name as `load_spec` does
    spec: ScenarioSpec
    operator: str                   # who drives hpc-bridge: one of OPERATORS
    login: tuple[str, ...] = ()     # the `docker run` options that hand on the model logins

    target: targets.Target
    target_name: str                # HPCB_TARGET as it was written
    user: str                       # the pool user
    key: str                        # and the private key it logs in with
    globus_db: str = ""             # the Globus store to start with; "" for none

    runid: str
    image: str = "hpc-bridge-agentic"
    skip_build: bool = False
    agent_sdk: str = ""             # another Agent SDK release than the Dockerfile's, for a model the pinned one does not know
    mount_code: bool = False        # this checkout's code over the image's
    git_sha: str = "unknown"        # the checkout's commit at launch
    git_describe: str = "unknown"   # and the one the image is built from (`-dirty` with local changes)

    model: str = ""
    effort: str = ""
    persona: str = ""
    no_skill: bool = False          # the ablation: withhold SKILL.md
    probe_wait_s: str = "0"         # how long the cell waits for the ALCF endpoint to answer
    host_tunnel: bool = False       # the ALCF endpoint is a tunnel on this host
    passed_on: tuple[str, ...] = ()   # settings the jail gets under the same name, when they are set here

    cluster_network: str = ""       # the Docker network of the stack's nodes
    netns_image: str = "hpcb-fake:latest"

    @property
    def isolated(self) -> bool:
        """The jail runs where the cluster's internal addresses are out of reach (topology.py)."""
        return bool((self.target.topology_plan or {}).get("isolate"))

    @property
    def asks_alcf(self) -> bool:
        """A model on the ALCF endpoint has a part in this cell: it drives hpc-bridge, or plays the user."""
        return "HPCB_ALCF_MODEL" in self.login


def settle(scenario: str) -> CellConfig:
    """Read what this cell is, and refuse one that cannot run here. Nothing is started, or changed on the cluster."""
    env = os.environ
    load_env_file(REPO / "agentic" / ".env", env)
    operator = env.get("HPCB_OPERATOR") or "claude"
    if operator not in OPERATORS:   # the jail would run its default for a name it does not know: paid Claude
        refuse(f"RESULT: SETUP FAILED — unknown operator '{operator}' "
               f"(HPCB_OPERATOR is {', '.join(OPERATORS[:-1])} or {OPERATORS[-1]})", 2)
    login = sign_in(operator, env)
    target_name = env.get("HPCB_TARGET") or targets.DEFAULT_TARGET
    try:
        target = targets.get(target_name)
    except SystemExit as exc:
        refuse(f"ERROR: {exc}", 2 if targets.is_facility(target_name) else 1)   # agentic/.env names one: main() did not see it
    try:
        spec = load_spec(scenario)
    except Exception as exc:  # noqa: BLE001 - whatever stops the import, nothing is known about this scenario
        refuse(f"ERROR: scenario '{scenario}' could not be read ({type(exc).__name__}: {exc}) — refusing to guess what to mount")
    refuse_wrong_cluster(scenario, spec, target)
    globus_db = globus_store(scenario, spec, env)
    key = env.get("HPCB_TEST_SSH_KEY") or target.default_key
    if not Path(key).is_file():
        refuse(f"missing scoped test key: {key}  (globus1: generate one + register its .pub; "
               "fake: agentic/fakecluster/bin/up.sh creates it)")
    optional = ["HPCB_RETURNING_CELL", "HPCB_SIM_BACKEND", "HPC_BRIDGE_SEARCH_INDEX"]
    if operator in (*CLI_OPERATORS, "alcf"):
        optional += ["HPCB_CLI_TURN_TIMEOUT_S", "HPCB_BENCHMARK_MODE"]
    if operator == "agy":
        optional.append("HPCB_GEMINI_MODEL")
    if operator == "script":
        optional.append("HPCB_SCRIPT_TIMEOUT_S")
    # an isolated jail's own network is not the cluster's
    own_network = None if (target.topology_plan or {}).get("isolate") else target.docker_network
    return CellConfig(
        scenario=scenario, spec=spec, operator=operator, login=login,
        target=target, target_name=target_name, user=env.get("HPCB_TEST_SSH_USER") or "hpcbridge-test", key=key,
        globus_db=globus_db,
        runid=env.get("HPCB_RUNID") or f"{int(time.time())}-{os.getpid()}",   # the suite gives its own, to clean up after a cell
        image=env.get("HPCB_JAIL_IMAGE") or "hpc-bridge-agentic",   # a side run's own tag leaves a sweep's image alone
        skip_build=bool(env.get("HPCB_SKIP_BUILD")), agent_sdk=env.get("HPCB_CLAUDE_AGENT_SDK") or "",
        mount_code=env.get("HPCB_JAIL_CODE") == "mount",
        git_sha=capture("git", "-C", str(REPO), "rev-parse", "--short", "HEAD") or "unknown",
        git_describe=capture("git", "-C", str(REPO), "describe", "--always", "--dirty", "--abbrev=12") or "unknown",
        model=env.get("HPCB_MODEL") or "", effort=env.get("HPCB_EFFORT") or "", persona=env.get("HPCB_PERSONA") or "",
        no_skill=bool(env.get("HPCB_NO_SKILL")), probe_wait_s=env.get("HPCB_ALCF_WAIT_S") or "0",
        host_tunnel="HPCB_ALCF_BASE_URL" in login and "host.docker.internal" in env.get("HPCB_ALCF_BASE_URL", ""),
        passed_on=tuple(name for name in optional if env.get(name)),
        cluster_network=own_network or env.get("HPCB_FAKE_NETWORK") or f"{targets.fake_project()}_default",
        netns_image=env.get("HPCB_NETNS_IMAGE") or "hpcb-fake:latest",
    )


def load_env_file(file: Path, env: MutableMapping[str, str]) -> None:
    """Fill what `env` lacks from the file's NAME=value lines, each value as it stands. The caller's environment wins, a
    variable set to nothing included, and the PER_CELL names are never filled."""
    if not file.is_file():
        return
    for number, line in enumerate(file.read_text().splitlines(), start=1):
        if not line or line.startswith("#"):
            continue
        name, is_setting, value = line.partition("=")
        if not is_setting or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
            refuse(f"ERROR: {file}, line {number}: not NAME=value")   # never the line itself: it may be a login
        if name not in PER_CELL:
            env.setdefault(name, value)


def sign_in(operator: str, env: MutableMapping[str, str]) -> tuple[str, ...]:
    """The `docker run` options that hand on the cell's model logins: its operator's, and the simulated user's (human_sim.py
    says which model plays the user). Always by NAME, so `ps` shows no login. The ALCF settings are put into `env`, where
    the probe and `docker run` read them."""
    # ANTHROPIC_API_KEY silently wins over the subscription's login: it goes in EMPTY beside it.
    subscription: tuple[str, ...] = ("-e", "CLAUDE_CODE_OAUTH_TOKEN", "-e", "ANTHROPIC_API_KEY=")
    alcf = ("-e", "ALCF_INFERENCE_TOKEN", "-e", "HPCB_ALCF_BASE_URL", "-e", "HPCB_ALCF_MODEL")
    user = env.get("HPCB_SIM_BACKEND", "").strip()
    if user not in ("", "alcf", "claude"):   # (human_sim.py refuses it too, in a jail that has the logins by then)
        refuse(f"ERROR: HPCB_SIM_BACKEND={user!r} is no backend of the simulated user: set it to alcf or claude", 2)
    if operator == "script":
        say("operator: script (the scenario's own tool-call SCRIPT) — no model, no auth needed")
        return ()
    if operator == "agy":
        say("operator: agy (the Gemini API) — billed to the Google account that signs in")
        return sign_in_to_gemini(env)
    if operator in FREE_OPERATORS:
        say(f"operator: {operator} (ALCF-hosted model) — no Anthropic auth needed")
        sign_in_to_alcf(env)
        if not user and (operator == "alcf" or not env.get("CLAUDE_CODE_OAUTH_TOKEN")):
            user = "alcf"   # the `alcf` operator talks to a user: its cells are free only when that user is free too
        if user == "alcf":
            say("human-sim: the ALCF model (interactive personas)")
            return alcf
        if env.get("CLAUDE_CODE_OAUTH_TOKEN"):   # kept from the operator: only the simulated user has it
            say("human-sim: Claude subscription token forwarded (interactive personas)")
            return (*alcf, *subscription)
        say(f"note: HPCB_SIM_BACKEND={user} needs CLAUDE_CODE_OAUTH_TOKEN — interactive (persona) scenarios will fail; "
            "autonomous scenarios are fine")
        return alcf
    if env.get("CLAUDE_CODE_OAUTH_TOKEN"):
        say("auth: Claude subscription (CLAUDE_CODE_OAUTH_TOKEN)")
        login = subscription
    elif env.get("ANTHROPIC_API_KEY"):
        say("auth: API key (ANTHROPIC_API_KEY) — billed as API credits")
        login = ("-e", "ANTHROPIC_API_KEY")
    else:
        refuse("ERROR: set CLAUDE_CODE_OAUTH_TOKEN ('claude setup-token', needs Pro/Max) or ANTHROPIC_API_KEY")
    if user == "alcf":
        say("human-sim: the ALCF model (HPCB_SIM_BACKEND=alcf)")
        sign_in_to_alcf(env)
        return (*login, *alcf)
    return login


def sign_in_to_gemini(env: MutableMapping[str, str]) -> tuple[str, ...]:
    """The options for agy: the API key, or with AGY_ADC_AUTH=true (its own switch) a Google credentials file, read-only."""
    if env.get("AGY_ADC_AUTH") == "true":
        file = Path(env.get("GOOGLE_APPLICATION_CREDENTIALS", "")).resolve()   # what is checked is what is mounted
        if file.is_file():
            if file.is_relative_to(REPO):   # the image is built from the whole checkout
                refuse("RESULT: SETUP FAILED — GOOGLE_APPLICATION_CREDENTIALS names a file in the checkout, which would be "
                       "copied into the image: keep it outside", 2)
            project = [name for name in ("GOOGLE_CLOUD_QUOTA_PROJECT", "GOOGLE_CLOUD_LOCATION") if env.get(name)]
            return ("-e", "AGY_ADC_AUTH=true", "-e", f"GOOGLE_APPLICATION_CREDENTIALS={GOOGLE_CREDENTIALS}",
                    "-v", f"{file}:{GOOGLE_CREDENTIALS}:ro", *_by_name(project))
    elif key := env.get("GEMINI_API_KEY", "").strip():
        env["GEMINI_API_KEY"] = key   # without the line end it was pasted with
        return ("-e", "GEMINI_API_KEY")
    refuse("RESULT: SETUP FAILED — agy has no Gemini login: set GEMINI_API_KEY, or AGY_ADC_AUTH=true with "
           "GOOGLE_APPLICATION_CREDENTIALS naming a Google credentials file", 2)


def sign_in_to_alcf(env: MutableMapping[str, str]) -> None:
    """The ALCF model's endpoint: its address, the model and a bearer, into `env`. The bearer is minted here from the
    maintainer's Globus login; it is short-lived, and it alone goes into the jail."""
    if env.get("HPCB_ALCF_NO_AUTH") == "1":
        # a keyless endpoint of our own (a vLLM server, say): the ALCF bearer must not reach another host, and an OpenAI
        # client insists on some key
        if not env.get("HPCB_ALCF_BASE_URL"):
            refuse("ERROR: HPCB_ALCF_NO_AUTH=1 needs HPCB_ALCF_BASE_URL (the keyless endpoint)")
        say(f"model endpoint: {env['HPCB_ALCF_BASE_URL']} (keyless: no ALCF token minted)")
        env["ALCF_INFERENCE_TOKEN"] = "no-auth"
    helper = "agentic/harness/operators/inference_auth_token.py"
    if not env.get("ALCF_INFERENCE_TOKEN"):
        env["ALCF_INFERENCE_TOKEN"] = capture("uv", "run", "--directory", str(REPO), "--extra", "integration",
                                              "python", str(REPO / helper), "get_access_token")
    if not env["ALCF_INFERENCE_TOKEN"]:
        refuse("ERROR: could not mint an ALCF inference token — run once: "
               f"uv run --extra integration python {helper} authenticate")
    env["HPCB_ALCF_BASE_URL"] = env.get("HPCB_ALCF_BASE_URL") or ALCF_BASE_URL
    env["HPCB_ALCF_MODEL"] = env.get("HPCB_ALCF_MODEL") or ALCF_MODEL


def refuse_wrong_cluster(scenario: str, spec: ScenarioSpec, target: targets.Target) -> None:
    """Refuse a cell this target cannot run, as the suite skips one."""
    if spec.targets and target.name not in spec.targets:
        refuse(f"ERROR: scenario '{scenario}' runs only on target(s) {','.join(spec.targets)}, not '{target.name}'")
    if target.name == "fake":
        refuse_other_stack(target)
    met, unmet = targets.meets(dict(sorted(spec.requires.items())), target.capabilities)
    if not met:
        refuse(f"ERROR: scenario '{scenario}' requires {unmet} — not met by target '{target.name}'"
               + (f" profile {target.profile}" if target.profile else ""))
    if target.name != "fake":
        for setting, wanted in (("node_actions", spec.node_actions), ("value_collect", spec.value_collect)):
            if wanted:
                refuse(f"ERROR: scenario '{scenario}' declares {setting}: the fake target only", 2)
    if target.admin_argv is None:
        for setting, wanted in (("admin_tap", bool(spec.admin_tap)),
                                ("admin_setup/admin_cleanup", bool(spec.admin_setup or spec.admin_cleanup))):
            if wanted:
                refuse(f"ERROR: scenario '{scenario}' declares {setting} but target '{target.name}' has no admin channel "
                       "(fake only)", 2)


def refuse_other_stack(target: targets.Target) -> None:
    """The running fake cluster must be the one this run declares. A `mep` cell started with HPCB_FAKE_PROFILE unset ran
    against the default profile's one login host, so its teardown missed the manager on the other node (2026-10-14)."""
    project = targets.fake_project()
    running = running_fake_profile(project)
    if running and running != target.profile:
        refuse(f"ERROR: the fake cluster is up with profile '{running}', but this run declares '{target.profile}' — "
               f"set HPCB_FAKE_PROFILE={running}")
    # bastion and vip have a container of their own, without which the jail's network has no way in
    service = (target.topology_plan or {}).get("service")
    if service and not capture("docker", "ps", "-q", "--filter", f"label=com.docker.compose.project={project}",
                               "--filter", f"label=com.docker.compose.service={service}"):
        refuse(f"ERROR: topology '{target.topology}' needs the stack's '{service}' container — bring it up with: "
               f"agentic/fakecluster/bin/up.sh --profile {target.profile} --topology {target.topology}")


def running_fake_profile(project: str) -> str:
    """The profile the running stack was started with, off its /etc/hpcb/profile mount; "" when none is up. Only compose's
    own service containers count: a `docker run` of the image compose built carries the project's label too, and one listed
    first refused live cells with its own mount (2026-10-14). Compose alone sets `oneoff`."""
    mount = '{{range .Mounts}}{{if eq .Destination "/etc/hpcb/profile"}}{{.Source}}{{end}}{{end}}'
    for container in capture("docker", "ps", "-q", "--filter", f"label=com.docker.compose.project={project}",
                             "--filter", "label=com.docker.compose.oneoff=False").split():
        source = capture("docker", "inspect", "-f", mount, container)
        if source:
            return Path(source).name
    return ""


def globus_store(scenario: str, spec: ScenarioSpec, env: MutableMapping[str, str]) -> str:
    """The Globus store the jail starts with: the usual one, the scenario's other identity, or none at all."""
    store = env.get("HPCB_TEST_GLOBUS_DB") or ""
    if spec.globus_db_secret:
        store = env.get(spec.globus_db_secret) or ""
        if not store:
            refuse(f"ERROR: scenario '{scenario}' needs ${spec.globus_db_secret} (path to a storage.db) — set it in agentic/.env")
        say(f"globus store: from ${spec.globus_db_secret} (an alternate identity)")
    if spec.no_globus_db:
        say("globus store: NONE — the scenario runs logged out (expects needs_login)")
        return ""
    if not store:
        say("WARN: HPCB_TEST_GLOBUS_DB unset — endpoint registration/dispatch will fail without a Globus login.")
    return store


# ---- the model's endpoint, and the image -----------------------------------------------------------------------------

def probe(cfg: CellConfig) -> None:
    """Ask the model's endpoint one small question first, as the cell will ask it: only Pi and Hermes stream. An endpoint
    that is down ends the cell as INFRA (4), and a request it refuses as SETUP FAILED (2): the probe says which."""
    rc = call("uv", "run", "--directory", str(REPO), "--extra", "integration", "python",
              "-m", "agentic.harness.operators.alcf_probe", "--stream" if cfg.operator in ("pi", "hermes21") else "--no-stream",
              "--wait-s", cfg.probe_wait_s, "--runs-dir", str(RUNS), "--runid", cfg.runid, "--scenario", cfg.scenario,
              "--operator", cfg.operator, "--target", cfg.target_name, "--profile", cfg.target.profile or "",
              "--pool-user", cfg.user, "--git-sha", cfg.git_sha)
    if rc in (2, 4):
        raise SystemExit(rc)
    if rc:
        say(f"WARN: the ALCF probe could not run (rc={rc}) — launching the cell anyway")


def build_argv(image: str, git_describe: str, agent_sdk: str = "") -> list[str]:
    sdk = ["--build-arg", f"CLAUDE_AGENT_SDK_VERSION={agent_sdk}"] if agent_sdk else []
    return ["docker", "build", "--provenance=false", "-t", image, "--build-arg", f"GIT_DESCRIBE={git_describe}", *sdk,
            "-f", str(REPO / "agentic" / "Dockerfile"), str(REPO)]


def build_image(cfg: CellConfig) -> None:
    """Build the jail image, with the older hpc-bridge releases some cells start on (prev_release.py) beside this code."""
    if call(sys.executable, "-m", "agentic.harness.world.prev_release", "export", str(REPO), env=own_code()):
        print("ERROR: the older hpc-bridge releases could not be exported (the reason is above) — a cell that runs one is "
              "SETUP FAILED", file=sys.stderr, flush=True)
    say(f"building jail image ({cfg.image})…")
    argv = build_argv(cfg.image, cfg.git_describe, cfg.agent_sdk)
    rc = call(*argv, stdout=subprocess.DEVNULL)
    for attempt, wait_s in enumerate(BUILD_RETRY_WAITS_S, start=2):
        if rc in (0, CANNOT_START):
            break
        say(f"build failed (rc={rc}); retrying in {wait_s}s (attempt {attempt})")
        time.sleep(wait_s)
        rc = call(*argv, stdout=subprocess.DEVNULL)
    if rc:
        raise SystemExit(rc)


# ---- what runs beside the jail ---------------------------------------------------------------------------------------

@dataclass
class Helper:
    """A program of ours that runs beside the jail, and the files it keeps in the runs folder."""

    files: Sequence[Path] = ()
    process: subprocess.Popen[bytes] | None = None

    def start(self, module: str, *args: str) -> int:
        """Run `python -m agentic.harness.<module>` until `stop`; its pid. In a process group of its own: a Ctrl-C at the
        terminal is the jail's to act on first."""
        self.process = subprocess.Popen([sys.executable, "-m", f"agentic.harness.{module}", *args], env=own_code(),
                                        stdin=subprocess.DEVNULL, process_group=0)
        return self.process.pid

    def stop(self) -> None:
        """End it and wait: it gives back what it took on the cluster, or writes its last sample. Then remove its files."""
        if self.process is not None:
            self.process.terminate()
            self.process.wait()
        for file in self.files:
            file.unlink(missing_ok=True)


@dataclass
class Beside:
    """What this cell has beside its jail. A name is noted before the thing is started, so the undo covers a start that was
    interrupted. A container that Docker refused to start is not noted: Docker removes it itself (`--rm`), and the name may
    be in use by another cell that was given the same HPCB_RUNID."""

    image_id: str = "unknown"            # the code the cell ran
    exchange: str = ""                   # the exchange's container
    exchange_ip: str = ""                # its address on an isolated jail's network
    unreachable: str = ""                # the cluster's subnets the jail is not on
    netns: str = ""                      # the container that holds an isolated jail's network namespace
    catalog: Path | None = None          # the cluster's own catalog
    node_actions: Helper = field(default_factory=Helper)
    admin_tap: Helper = field(default_factory=Helper)
    collector: Helper = field(default_factory=Helper)
    value_dir: Path | None = None        # where the collector writes
    admin_cleanup_due: bool = False


def start_exchange(cfg: CellConfig, beside: Beside) -> None:
    """The cell's own Academy exchange. Compute on a personal route is a job of hpc-bridge's own, and the two talk only
    through an exchange: here Academy's own server, off the jail image, on the cluster's network with no auth
    (academy-exchange.toml says what differs from the hosted one). An isolated jail is not on that network, so the exchange
    joins the jail's too, and the jail finds it there under the same name."""
    if cfg.target.capabilities.get("exchange") != "academy":
        return
    name = beside.exchange = f"hpcb-exchange-{cfg.runid}"
    if call(*exchange_argv(cfg, name), stdout=subprocess.DEVNULL):
        beside.exchange = ""
        refuse(f"ERROR: could not start the exchange ({name})")
    ask = f'import socket; socket.create_connection(("127.0.0.1", {EXCHANGE_PORT}), 2).close()'
    if not wait_for(lambda: call("docker", "exec", name, JAIL_PYTHON, "-c", ask, quiet=True) == 0, 60, 0.5):
        refuse(f"ERROR: the exchange did not answer on port {EXCHANGE_PORT}: {last_words(name)}")
    networks = cfg.cluster_network
    if cfg.isolated:
        network = cfg.target.docker_network or "bridge"   # Docker's default
        if call("docker", "network", "connect", network, name) == 0:
            beside.exchange_ip = capture("docker", "inspect", "-f",
                                         f'{{{{(index .NetworkSettings.Networks "{network}").IPAddress}}}}', name)
        if not beside.exchange_ip:
            refuse(f"ERROR: the exchange could not join the jail's network ({network})")
        networks += f" and {network}"
    say(f"exchange: Academy's own exchange server, {name} on {networks} (no auth"
        + ("; stand-in tokens refused once expired)" if cfg.spec.exchange_expiry else ")"))


def exchange_argv(cfg: CellConfig, name: str) -> list[str]:
    fakecluster = REPO / "agentic" / "fakecluster"
    mounts = ["-v", f"{fakecluster}/academy-exchange.toml:/run/hpcb/exchange.toml:ro"]
    server = ["-m", "academy.exchange.cloud"]
    if cfg.spec.exchange_expiry:   # the same server, but it refuses hpc-bridge's test-only tokens once they expire
        mounts += ["-v", f"{fakecluster}/exchange_expiry.py:/run/hpcb/exchange_expiry.py:ro"]
        server = ["/run/hpcb/exchange_expiry.py"]
    return ["docker", "run", "-d", "--rm", "--name", name, "--network", cfg.cluster_network, *more_networks(cfg),
            "--label", f"hpcb.exchange-for={cfg.runid}", *mounts, "--entrypoint", JAIL_PYTHON, cfg.image,
            *server, "--config", "/run/hpcb/exchange.toml"]


def stop_exchange(cfg: CellConfig, beside: Beside) -> None:
    if beside.exchange:
        call("docker", "rm", "-f", beside.exchange, quiet=True)


def join_topology(cfg: CellConfig, beside: Beside) -> None:
    """Where the jail sits (topology.py, the fake cluster only). An isolated jail runs in the network namespace of a holder
    container whose routes to the cluster's other subnets are `unreachable`: Docker Desktop routes between its bridge
    networks, so the login node's internal address answered from a network that no client behind NAT, a bastion or a VIP
    could reach it from. A connect there fails with "No route to host", as a real client's does."""
    if not cfg.target.topology:
        return
    network = cfg.target.docker_network
    beside.unreachable = " ".join(topology.internal_subnets(targets.fake_project(), network))
    isolation = ""
    if cfg.isolated:
        name = beside.netns = f"hpcb-netns-{cfg.runid}"
        if call(*netns_argv(cfg, beside), stdout=subprocess.DEVNULL):
            beside.netns = ""
            refuse(f"ERROR: could not start the client's network namespace ({name})")
        if not wait_for(lambda: call("docker", "exec", name, "test", "-f", NETNS_READY, quiet=True) == 0, 40, 0.5):
            refuse(f"ERROR: the client's network namespace did not come up: {last_words(name)}")
        isolation = f" (isolated: {beside.unreachable or 'nothing'} unreachable)"
    say(f"topology: {cfg.target.topology} — the jail joins {network or 'no cluster network'}{isolation}; "
        f"the server is given {cfg.target.ssh_host}")


NETNS_READY = "/run/hpcb-netns-ready"
NETNS_SCRIPT = (f'for s in $1; do ip route add unreachable "$s" || exit 3; done; touch {NETNS_READY}; '
                "exec sleep infinity")


def netns_argv(cfg: CellConfig, beside: Beside) -> list[str]:
    return ["docker", "run", "-d", "--rm", "--name", beside.netns, *client_network(cfg, beside), "--cap-add", "NET_ADMIN",
            "--label", f"hpcb.netns-for={cfg.runid}", "--entrypoint", "bash", cfg.netns_image,
            "-c", NETNS_SCRIPT, "_", beside.unreachable]


def more_networks(cfg: CellConfig) -> list[str]:
    """The stack's other networks that the jail and the exchange join: each further facility's own (the `tandem` profile's
    `networks`)."""
    return [word for name in cfg.target.capabilities.get("networks") or []
            for word in ("--network", f"{targets.fake_project()}_{name}")]


def client_network(cfg: CellConfig, beside: Beside) -> list[str]:
    """The `docker run` options of the client's network. They are the jail's own, or an isolated jail's holder's: Docker
    refuses an --add-host beside `--network container:`."""
    options = ["--network", cfg.target.docker_network, *more_networks(cfg)] if cfg.target.docker_network else []
    if beside.exchange_ip:
        options.append(f"--add-host={beside.exchange}:{beside.exchange_ip}")
    options += (cfg.target.topology_plan or {}).get("docker_args") or []
    if cfg.host_tunnel:   # Docker Desktop knows this name already; Docker on Linux does not
        options.append("--add-host=host.docker.internal:host-gateway")
    return options


def remove_netns(cfg: CellConfig, beside: Beside) -> None:
    if beside.netns:
        call("docker", "rm", "-f", beside.netns, quiet=True)


def fetch_catalog(cfg: CellConfig, beside: Beside) -> None:
    """The cluster's own catalog, for a profile whose facility endpoints are made with the cluster. It replaces the public
    registry in this cell."""
    command = cfg.target.catalog_cmd
    if not command:
        return
    file = beside.catalog = RUNS / f".catalog-{cfg.runid}.yaml"

    def fetched() -> bool:
        with file.open("wb") as out:
            return call("bash", "-c", command, stdout=out, stderr=subprocess.DEVNULL) == 0 and file.stat().st_size > 0

    if not wait_for(fetched, 4, 3):
        refuse(f"ERROR: the cluster's catalog command failed ({command}) — is the MEP profile up and registered?")
    entries = sum(line.startswith("- id:") for line in file.read_text().splitlines())
    say(f"catalog: local ({entries} entr(y/ies) from the cluster) → HPC_BRIDGE_CATALOG_FILE")


def remove_catalog(cfg: CellConfig, beside: Beside) -> None:
    if beside.catalog:
        beside.catalog.unlink(missing_ok=True)


def start_node_actions(cfg: CellConfig, beside: Beside) -> None:
    """The scenario may take a login node away and give it back (node_actions.py). This side does it, as root in the node's
    container, for the requests the jail writes to a file; when stopped it gives back what is still away, so no later cell
    meets a node left off."""
    if not cfg.spec.node_actions:
        return
    requests = RUNS / f".node-actions-{cfg.runid}"
    beside.node_actions.files = [*node_actions.files(requests), Path(f"{requests}.done.new")]
    hosts = ",".join(cfg.target.capabilities.get("login_hosts") or ["login"])
    exchange = ["--exchange", beside.exchange] if beside.exchange else []
    pid = beside.node_actions.start("world.node_actions", "--req", str(requests), "--user", cfg.user, "--hosts", hosts,
                                    "--parent-pid", str(os.getpid()), *exchange)
    say(f"node actions: served on the host for login nodes {hosts} (pid {pid})")


def stop_node_actions(cfg: CellConfig, beside: Beside) -> None:
    beside.node_actions.stop()


def start_admin_tap(cfg: CellConfig, beside: Beside) -> None:
    """The scheduler as its admin sees it, sampled for the whole cell (admin_tap.py): the scenario's world checks count the
    cell's jobs from it."""
    if not cfg.spec.admin_tap:
        return
    samples = RUNS / f".admin-tap-{cfg.runid}.jsonl"
    beside.admin_tap.files = admin_tap.tap_files(samples)
    samples.write_text("")
    pid = beside.admin_tap.start("world.admin_tap", "--out", str(samples), "--user", cfg.user,
                                 "--knob", json.dumps(dict(cfg.spec.admin_tap), sort_keys=True),
                                 "--parent-pid", str(os.getpid()), "--", *(cfg.target.admin_argv or ()))
    say(f"admin tap: the scheduler as its admin, sampled into {samples} (pid {pid})")


def stop_admin_tap(cfg: CellConfig, beside: Beside) -> None:
    beside.admin_tap.stop()


def start_collector(cfg: CellConfig, beside: Beside) -> None:
    """What the facility sees of the run, for the value study (value_collect.py): the pool user's processes on the login
    nodes, sshd's log and every Slurm command, read as root in the fake cluster's own containers."""
    if not cfg.spec.value_collect:
        return
    folder = beside.value_dir = RUNS / f".value-{cfg.runid}"
    folder.mkdir(parents=True, exist_ok=True)
    pid = beside.collector.start("checks.value_collect", "collect", "--out", str(folder), "--user", cfg.user,
                                 "--project", targets.fake_project(), "--parent-pid", str(os.getpid()))
    if not wait_for((folder / "install.json").is_file, 60, 1):
        refuse("ERROR: the value collector did not start (no install report)")
    say(f"value collector: the login nodes, sshd's log and the scheduler's commands, sampled into {folder} (pid {pid})")


def stop_collector(cfg: CellConfig, beside: Beside) -> None:
    """Stop it and copy what it wrote into the run's bundle. The jail made a copy too, but a file appended on the host can
    be behind in the jail's view; this one is whole."""
    beside.collector.stop()
    folder = beside.value_dir
    if folder is None or not folder.is_dir():
        return
    try:
        bundle = next(iter(sorted(RUNS.glob(f"{glob.escape(cfg.runid)}-*"))), None)
        if bundle and bundle.is_dir() and not bundle.is_symlink():
            (bundle / "value").mkdir(exist_ok=True)
            for file in folder.iterdir():
                if file.is_file() and not file.is_symlink() and file.suffix != ".tmp":
                    shutil.copy(file, bundle / "value")
    finally:
        shutil.rmtree(folder)


def set_up_cluster(cfg: CellConfig, beside: Beside) -> None:
    """The scenario's `admin_setup`, as the cluster's admin: a change its own user could not make."""
    beside.admin_cleanup_due = True
    if not run_as_admin(cfg, "setup", cfg.spec.admin_setup):
        refuse("ERROR: admin setup failed — not launching the cell")


def clean_up_cluster(cfg: CellConfig, beside: Beside) -> None:
    """Its `admin_cleanup`, whatever became of the cell: a limit set for one cell must not meet the next on that user."""
    if beside.admin_cleanup_due and not run_as_admin(cfg, "cleanup", cfg.spec.admin_cleanup):
        say(f"WARN: admin cleanup incomplete — check the cluster's accounting for {cfg.user}")


def run_as_admin(cfg: CellConfig, label: str, commands: Sequence[str]) -> bool:
    """Run every command, also after one failed; True when none did."""
    failed = False
    for command in (c.replace("{user}", cfg.user) for c in commands):
        say(f"admin {label}: {command}")
        rc = call(*(cfg.target.admin_argv or ()), command)
        if rc:
            say(f"admin {label} FAILED (rc={rc}): {command}")
            failed = True
    return not failed


# ---- the jail --------------------------------------------------------------------------------------------------------

def jail_argv(cfg: CellConfig, beside: Beside) -> list[str]:
    """The whole `docker run` command line of the jail."""
    network = ["--network", f"container:{beside.netns}"] if beside.netns else client_network(cfg, beside)
    return ["docker", "run", "--rm",
            "--stop-timeout", "120",   # `docker stop` too gives run.py's teardown the time to finish
            *cfg.login, *_env(jail_env(cfg, beside)), *operator_options(cfg), *_by_name(cfg.passed_on),
            *mounts(cfg, beside), *network, cfg.image, *run_args(cfg)]


def jail_env(cfg: CellConfig, beside: Beside) -> dict[str, str]:
    target = cfg.target
    user_dir = f"/home/agent/run/{cfg.runid}"   # the agent may write there; the entrypoint puts the Globus store in it
    env = {
        "HPCB_RUNID": cfg.runid,
        "HPCB_RUNS_DIR": JAIL_RUNS,
        "HPCB_IMAGE_ID": beside.image_id,
        "HPCB_GIT_SHA": cfg.git_sha,
        "HPC_BRIDGE_SSH_USER": cfg.user,
        "HPC_BRIDGE_SSH_KEY": "/run/secrets/test_key",
        "HPC_BRIDGE_SSH_HOST": target.ssh_host,   # the login host as the jail reaches it
        # every run registers with the same Globus identity: a name of its own keeps its endpoint apart
        "HPC_BRIDGE_ENDPOINT_NAME": f"{target.endpoint_prefix}-{cfg.runid}",
        "HPC_BRIDGE_USER_DIR": user_dir,
        "GLOBUS_COMPUTE_USER_DIR": user_dir,
        "HPCB_TARGET": cfg.target_name,
        "HPCB_TARGET_NODES": str(target.nodes),
        "HPCB_TARGET_CAPS": _compact_json(target.capabilities),
        "HPCB_FAKE_PROFILE": target.profile or "",
        # a profile with one-time codes keeps a key-only sshd for the harness beside port 22
        "HPCB_HARNESS_SSH_PORT": str(target.capabilities.get("harness_ssh_port", 22)),
    }
    if cfg.mount_code:
        # the image's environment as it is: a sync would build the project again and fetch its build backend
        env |= {"HPCB_JAIL_CODE": "mount", "UV_OFFLINE": "1", "UV_NO_SYNC": "1", "PYTHONPATH": JAIL_REPO}
    if beside.exchange:
        env["HPC_BRIDGE_EXCHANGE_URL"] = f"http://{beside.exchange}:{EXCHANGE_PORT}"
    if target.topology:
        env |= {"HPCB_FAKE_TOPOLOGY": target.topology, topology.PLAN_ENV: _compact_json(target.topology_plan),
                topology.INTERNAL_ENV: beside.unreachable}
    if target.totp_secret:
        env["HPCB_SIM_TOTP_SECRET"] = target.totp_secret   # the simulated user's authenticator; the agent never sees it
    if beside.catalog:
        env["HPC_BRIDGE_CATALOG_FILE"] = "/run/hpcb/catalog.yaml"
    if cfg.spec.node_actions:
        env["HPCB_NODE_ACTIONS"] = f"{JAIL_RUNS}/.node-actions-{cfg.runid}"
    if cfg.spec.admin_tap:
        env["HPCB_ADMIN_TAP"] = f"{JAIL_RUNS}/.admin-tap-{cfg.runid}.jsonl"
    if cfg.spec.value_collect:
        env["HPCB_VALUE_DIR"] = f"{JAIL_RUNS}/.value-{cfg.runid}"
    return env


def operator_options(cfg: CellConfig) -> list[str]:
    if cfg.operator == "claude":   # the jail's default
        return []
    return ["-e", f"HPCB_OPERATOR={cfg.operator}"]


def mounts(cfg: CellConfig, beside: Beside) -> list[str]:
    volumes = [f"{RUNS}:{JAIL_RUNS}", f"{cfg.key}:/run/secrets/test_key:ro"]
    if cfg.mount_code:
        volumes += [f"{REPO / part}:{JAIL_REPO}/{part}:ro" for part in
                    ("src", "skills", "agentic/__init__.py", "agentic/entrypoint.sh", "agentic/harness", "agentic/scenarios")]
    if cfg.globus_db:
        volumes.append(f"{cfg.globus_db}:/run/secrets/storage.db:ro")   # the entrypoint copies it to where it can be written
    if beside.catalog:
        volumes.append(f"{beside.catalog}:/run/hpcb/catalog.yaml:ro")
    return [option for volume in volumes for option in ("-v", volume)]


def run_args(cfg: CellConfig) -> list[str]:
    """What run.py is told, after the image."""
    args = [cfg.scenario]
    if cfg.operator != "claude":
        args += ["--operator", cfg.operator]
    for option, value in (("--model", cfg.model), ("--effort", cfg.effort), ("--persona", cfg.persona)):
        if value:
            args += [option, value]
    return [*args, "--no-skill"] if cfg.no_skill else args


def _env(values: dict[str, str]) -> list[str]:
    return [option for name, value in values.items() for option in ("-e", f"{name}={value}")]


def _by_name(names: Sequence[str]) -> list[str]:
    """`-e NAME`, with no value: docker reads it from its own environment."""
    return [option for name in names for option in ("-e", name)]


def _compact_json(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"))


def announce(cfg: CellConfig) -> None:
    if cfg.mount_code:
        say(f"jail code: this checkout's src, skills, harness and scenarios mounted over image {cfg.image} (uv offline)")
    if cfg.target.totp_secret:
        say("mfa: the login sshd wants a one-time code; the human-sim has the authenticator")
    if "HPC_BRIDGE_SEARCH_INDEX" in cfg.passed_on:
        say(f"catalog: forwarding HPC_BRIDGE_SEARCH_INDEX={os.environ['HPC_BRIDGE_SEARCH_INDEX']} (storage.db needs the Search scope)")
    settings = "".join(f" {name}={value}" for name, value in
                       (("model", cfg.model), ("effort", cfg.effort), ("persona", cfg.persona)) if value)
    say(f"running '{cfg.scenario}'{settings}{' ABLATED:skill' if cfg.no_skill else ''}  "
        f"(target {cfg.target_name}, user {cfg.user}, facility {cfg.target_name}-{cfg.runid})…")


class Stopper:
    """SIGTERM, Ctrl-C and a closed terminal. While the jail runs they are passed on to it: run.py tears its endpoint down
    and writes its bundle, and the cell ends with its exit code. Before that they end the cell at once, through its undo.
    One that this process was started to ignore (under nohup) stays ignored."""

    def __init__(self) -> None:
        self._before: dict[int, Any] = {}
        self._jail: subprocess.Popen[bytes] | None = None
        self._starting = self._asked = False

    def __enter__(self) -> Stopper:
        for signum in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
            if signal.getsignal(signum) is not signal.SIG_IGN:
                self._before[signum] = signal.signal(signum, self._stop)
        return self

    def __exit__(self, kind: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None) -> None:
        for signum, handler in self._before.items():
            signal.signal(signum, handler)

    def _stop(self, signum: int, _frame: FrameType | None) -> None:
        self._asked = True
        if self._jail is not None:
            self._jail.terminate()
        elif not self._starting:
            self.ignore()   # before the undo starts: a second one on its heels would skip it
            raise SystemExit(128 + signum)

    def ignore(self) -> None:
        """From here on nothing interrupts the undo, nor the commands it runs."""
        for signum in self._before:
            signal.signal(signum, signal.SIG_IGN)

    @contextlib.contextmanager
    def waiting(self) -> Iterator[threading.Event]:
        """For a wait after the jail that nothing depends on: a signal only sets the event. Afterwards they are ignored."""
        ended = threading.Event()
        for signum in self._before:
            signal.signal(signum, lambda _signum, _frame: ended.set())
        try:
            yield ended
        finally:
            self.ignore()

    def end_group(self) -> None:
        """End what a killed jail left in its process group: on a real facility, the operator's own CLI."""
        if self._jail is not None:
            kill_group(self._jail.pid)

    def run_jail(self, argv: Sequence[str], **options: Any) -> int:
        """Run the jail (on a real facility, run.py itself) to its end; its exit code. `docker run` passes a SIGTERM on into
        the container. It has a process group of its own, so that a Ctrl-C at the terminal reaches it once, from here."""
        self._starting = True
        try:
            self._jail = subprocess.Popen(argv, stdin=subprocess.DEVNULL, process_group=0, **options)
        except OSError as exc:
            refuse(f"ERROR: {argv[0]} could not be started ({exc.strerror})", CANNOT_START)
        if self._asked:   # while it was being started
            self._jail.terminate()
        return _shell_code(self._jail.wait())


# ---- one cell, from start to end ---------------------------------------------------------------------------------------

Step = Callable[[CellConfig, Beside], None]
STARTS: tuple[Step, ...] = (start_exchange, join_topology, fetch_catalog, start_node_actions, start_admin_tap,
                            start_collector, set_up_cluster)
# In this order. The containers go first and the cluster's own state last, once nothing samples it any more.
UNDO: tuple[Step, ...] = (remove_netns, stop_exchange, stop_node_actions, stop_admin_tap, stop_collector, clean_up_cluster,
                          remove_catalog)


def undo_step(step: Step, cfg: CellConfig, beside: Beside) -> None:
    """One step of the undo. One that fails says so; the others still run, and the cell keeps its exit code."""
    try:
        step(cfg, beside)
    except Exception as exc:  # noqa: BLE001
        say(f"WARN: {step.__name__} failed ({type(exc).__name__}: {exc})")


def run(cfg: CellConfig, stopper: Stopper) -> int:
    """Build the image, start what the cell needs beside its jail, run the jail, and undo it all: its exit code."""
    RUNS.mkdir(parents=True, exist_ok=True)
    if cfg.asks_alcf:
        probe(cfg)
    if not cfg.skip_build:
        build_image(cfg)
    beside = Beside(image_id=capture("docker", "image", "inspect", "-f", "{{.Id}}", cfg.image) or "unknown")
    with ExitStack() as undo:
        for step in reversed(UNDO):   # the stack runs the last one first
            undo.callback(undo_step, step, cfg, beside)
        undo.callback(stopper.ignore)
        for start in STARTS:
            start(cfg, beside)
        announce(cfg)
        return stopper.run_jail(jail_argv(cfg, beside))


def run_on_facility(target: str, scenario: str, *, dry_run: bool, stopper: Stopper) -> int:
    """host_cell.py runs in the project's environment, which the rest of this module does without, and on this checkout's
    code (the environment of a worktree may hold another checkout's)."""
    sys.path[:0] = [str(REPO / "src"), str(REPO)]
    try:
        from agentic.cli import host_cell
    except ModuleNotFoundError as exc:
        refuse(f"RESULT: NOT RUN — a real facility needs the project's environment ({exc.name} is missing): start it with "
               f"`uv run python -m agentic run --target {target} {scenario}`", 2)
    return host_cell.main(target, scenario, dry_run=dry_run, stopper=stopper)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="python -m agentic run", allow_abbrev=False, description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("scenario", nargs="?", default="happy_path", help="a file of agentic/scenarios (default: happy_path)")
    parser.add_argument("--target", help="globus1, fake, or a real facility: facility:<id>, with :personal or :facility for "
                        "its route (default: HPCB_TARGET, else globus1)")
    parser.add_argument("--dry-run", action="store_true",
                        help="on a real facility: print what would run, and why it would not, and reach nothing")
    args = parser.parse_args(argv)
    scenario = args.scenario or "happy_path"
    if args.target:
        os.environ["HPCB_TARGET"] = args.target
    target = os.environ.get("HPCB_TARGET")
    with Stopper() as stopper:
        if targets.is_facility(target):
            return run_on_facility(str(target), scenario, dry_run=args.dry_run, stopper=stopper)
        if args.dry_run:
            refuse("ERROR: --dry-run is for a real facility: --target facility:<id>", 2)
        return run(settle(scenario), stopper)
