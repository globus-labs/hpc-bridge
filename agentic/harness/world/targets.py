#!/usr/bin/env python3
"""The cluster a run targets — `globus1` (the lab cluster) or `fake` (agentic/fakecluster, a compose Slurm cluster) —
and how a real facility is named, `facility:<id>[:personal|:facility]`. That one has no preset here: it runs on this
machine and not in the jail (cli/host_cell.py), and what a run of it needs is written for that run
(world/real_facility.py).

One preset carries every target-specific fact together (ssh host as the JAIL reaches it, node count, the endpoint
name prefix, the pool key, the docker network the jail must join, how the HOST reaches the cluster for probes and
cleanup), so the two targets can never be half-mixed. Selected by HPCB_TARGET (default globus1); the suite's
`--target` sets it for every cell. Importable on the host (no SDK) and in the jail. As a command it prints the pool key's
default for a shell (agentic/sweep_pool_user.sh):

    eval "$(python -m agentic.harness.world.targets fake)"   # HPCB_T_KEY_DEFAULT=…

Prompts name the login host as `{ssh_host}`; `fill_prompt` substitutes it (and `{facility}`) literally — never
str.format, a prompt may embed braces of its own.
"""
from __future__ import annotations

import json
import os
import re
import shlex
import sys
from dataclasses import dataclass, field
from pathlib import Path

DEFAULT_TARGET = "globus1"
REPO_ROOT = Path(__file__).resolve().parents[3]
PROFILES_DIR = REPO_ROOT / "agentic" / "fakecluster" / "profiles"

# What the lab cluster offers, in the same vocabulary as a fake-cluster profile's [capabilities]. Four compute nodes
# since the 2026-10 Spark rebuild (spark1-4 on main/backfill; spark5-6 sit in a `service` partition no cell may use).
# `catalog`: where `list_facilities` / a catalogued connect read the facilities from — the public registry here.
# `block_end_wait_s`: how long the universal check (postchecks._no_block_left) waits for a cancelled or exiting block to
# leave the queue — a real cluster's epilogue can hold a job in CG / E for minutes; the fake cluster's default is
# FAKE_BLOCK_END_WAIT_S (a profile may set its own).
GLOBUS1_CAPABILITIES = {
    "scheduler": "slurm", "nodes": 4, "login_nodes": 1, "login_hosts": ["globus1.cs.uchicago.edu"],
    "partitions": ["main", "backfill"], "default_partition": "main", "accounting": "none", "accounts": ["lab"],
    "balance_tool": "none", "nics": 1, "qos": [], "gres": "none", "module_system": "none", "mfa": "none",
    "catalog": "registry", "block_end_wait_s": 300,
}
# The fake cluster: KillWait=30 (Slurm, no epilog) and a qdel'd PBS job listed R/E for ~19 s (live 2026-10-16).
FAKE_BLOCK_END_WAIT_S = 60


@dataclass(frozen=True)
class Target:
    name: str
    ssh_host: str            # the login host as the JAIL (and the product inside it) reaches it
    nodes: int               # compute nodes in the `main` partition (what a cell that needs every node asks for)
    endpoint_prefix: str     # this target's endpoints in the shared Globus identity: <prefix>-<runid>
    default_key: str         # host path of the pool users' private key
    docker_network: str | None   # the jail joins this network (fake: reach `login:22` with no port mapping)
    probe_argv: tuple[str, ...]  # host-side: one shell command on the cluster (node probes) — argv prefix
    cleanup_host: str        # host-side ssh destination host for per-pool-user cleanup (sweep, abandoned cells)
    cleanup_ssh_opts: tuple[str, ...]
    profile: str | None = None                        # fake: the active cluster profile (profiles/<name>/)
    capabilities: dict = field(default_factory=dict)  # what this cluster offers (a scenario's `requires` is matched against it)
    # Host-side ADMIN channel: argv prefix that runs one shell command AS THE CLUSTER ADMIN (root on the controller).
    # A scenario's `admin_setup`/`admin_cleanup` run through it (cli/cell.py, `{user}` = the cell's pool user) — the
    # cluster-side world changes a pool user cannot make (an association submit limit, a drained node). Only the
    # fake cluster has one (docker exec into the scheduler's controller: slurmctld, or pbsserver on a PBS profile); on a
    # real facility we are not the admin → None, and the suite skips the cell.
    admin_argv: tuple[str, ...] | None = None
    # Host-side command printing this cluster's LOCAL CATALOG (seed-format YAML) — a profile with facility MEPs minted
    # per cluster declares it ([catalog] cmd); cli/cell.py mounts the output into the jail as HPC_BRIDGE_CATALOG_FILE.
    catalog_cmd: str | None = None
    # MFA profiles: the fixture TOTP secret every pool user is enrolled with ([totp] secret) — handed to the human-sim.
    totp_secret: str | None = None
    # fake: the NETWORK TOPOLOGY (topology.py, HPCB_FAKE_TOPOLOGY) — where the jail sits relative to the cluster. Its
    # plan fixes ssh_host and docker_network above; the rest of it (the extra docker args, the ssh configs the jail
    # writes, the topology's own container) rides along here. None on globus1.
    topology: str | None = None
    topology_plan: dict | None = None

    def cleanup_argv(self, user: str, key: str) -> list[str]:
        """Host-side ssh as the pool `user` with `key` (the run-scoped cleanup channel)."""
        return ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20", "-i", key, "-o", "IdentitiesOnly=yes",
                *self.cleanup_ssh_opts, f"{user}@{self.cleanup_host}"]


def load_profile(name: str) -> dict:
    """A fake-cluster profile's MERGED manifest (profiles/<name>/profile.toml layered on its `base` chain — see
    fakecluster/bin/profile.py) — its [capabilities] are the vocabulary a scenario's `requires` is matched against."""
    import importlib.util

    spec = importlib.util.spec_from_file_location("hpcb_profile", PROFILES_DIR.parent / "bin" / "profile.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    try:
        man: dict = mod.manifest(name)
    except SystemExit as exc:
        raise SystemExit(f"targets: {exc}") from None
    # DERIVED capability `catalog`: a profile with a [catalog] cmd mounts its own catalog into the jail
    # (HPC_BRIDGE_CATALOG_FILE), which REPLACES the public registry for that process — a scenario that needs the real
    # registry's entries (globus-labs, anvil, …) declares requires={"catalog": "registry"} and is skipped there.
    caps = man.setdefault("capabilities", {})
    caps.setdefault("catalog", "local" if (man.get("catalog") or {}).get("cmd") else "registry")
    # DERIVED capability `exchange`: compute on a personal route is a job of hpc-bridge's own, reached over an Academy
    # exchange, so cli/cell.py starts Academy's own exchange server beside every cell on the fake cluster. (globus1 has
    # none: personal compute there takes the hosted exchange and its Globus consent.)
    caps.setdefault("exchange", "academy")
    return man


def meets(requires: dict | None, caps: dict) -> tuple[bool, str]:
    """Does a cluster with `caps` satisfy a scenario's `requires`? Keys: scheduler (==), min_nodes (<= nodes),
    login_nodes (<= login_nodes), accounting (==), balance_tool (==), gres (==), module_system (==), mfa (==),
    catalog (==), exchange (==), stewards (==), min_partitions (<= len(partitions)), min_nics (<= nics). A LIST-valued capability (partitions,
    accounts, qos, modules, …) is a membership test: `{"partitions": ["debug"], "accounts": "hpcb"}` needs each named
    one to be on offer. Returns (ok, the first unmet requirement)."""
    for k, want in (requires or {}).items():
        if k == "min_nodes":
            ok = int(caps.get("nodes", 0)) >= int(want)
        elif k == "login_nodes":
            ok = int(caps.get("login_nodes", 1)) >= int(want)
        elif k == "min_partitions":
            ok = len(caps.get("partitions", [])) >= int(want)
        elif k == "min_nics":
            ok = int(caps.get("nics", 1)) >= int(want)
        elif isinstance(caps.get(k), list):
            ok = all(str(w) in [str(x) for x in caps[k]] for w in ([want] if isinstance(want, str) else want))
        else:
            ok = str(caps.get(k)) == str(want)
        if not ok:
            return False, f"{k}={want!r} (cluster has {caps.get(k.removeprefix('min_'), caps.get(k))!r})"
    return True, ""


def fake_project() -> str:
    """The fake cluster's compose project (HPCB_FAKE_PROJECT, default hpcb-fake): its network and container names."""
    return (os.environ.get("HPCB_FAKE_PROJECT") or "hpcb-fake").strip()


def _admin_container(caps: dict) -> str:
    """The fake cluster's ADMIN container — root on the scheduler's controller: `slurmctld` on the Slurm stack, the PBS
    server (`pbsserver`: qmgr, and qdel of any user's job) on the PBS stack. Each has its own override, read only on its
    own stack: HPCB_FAKE_CTLD (Slurm) and HPCB_FAKE_PBS_SERVER (PBS) — a Slurm controller's name would never run a qdel."""
    if str(caps.get("scheduler", "slurm")) == "pbs":
        return os.environ.get("HPCB_FAKE_PBS_SERVER") or f"{fake_project()}-pbsserver-1"
    return os.environ.get("HPCB_FAKE_CTLD") or f"{fake_project()}-slurmctld-1"


FACILITY = "facility"   # `facility:<id>`: a real facility, by its id in live/facilities.yaml
ONE_RUN_AT_A_TIME = ("one scenario at a time runs on a real facility, and only when its command names it: "
                     "python -m agentic run --target facility:<id> <scenario>")
ROUTES = ("facility", "personal")   # its own endpoint (no ssh), or one of the run's own over ssh


def is_facility(name: str | None) -> bool:
    """Whether `name` asks for a real facility, well formed or not (`facility`, `facility:`, `facility:x:y`)."""
    return (name or "").strip().lower().split(":", 1)[0] == FACILITY


def parse_facility(name: str) -> tuple[str, str | None]:
    """`facility:<id>[:personal|:facility]` -> (id, the route or None). ValueError says what is wrong with it."""
    parts = name.strip().lower().split(":")
    how = "facility:<id>, facility:<id>:personal or facility:<id>:facility"
    if len(parts) not in (2, 3) or parts[0] != FACILITY or not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", parts[1]):
        raise ValueError(f"{name!r} does not name a facility: write {how}")
    if len(parts) == 3 and parts[2] not in ROUTES:
        raise ValueError(f"{name!r} names no route: write {how}")
    return parts[1], (parts[2] if len(parts) == 3 else None)


def get(name: str | None = None) -> Target:
    name = (name or os.environ.get("HPCB_TARGET") or DEFAULT_TARGET).strip().lower()
    if is_facility(name):
        raise SystemExit(f"targets: {name!r} has no preset: {ONE_RUN_AT_A_TIME}")
    home = str(Path.home())
    if name == "globus1":
        return Target(
            name="globus1", ssh_host="globus1.cs.uchicago.edu", nodes=4, endpoint_prefix="hpc-bridge-globus1",
            default_key=f"{home}/.ssh/hpcbridge-test", docker_network=None,
            # the operator's own ssh alias (admin identity) — sinfo/squeue for the node gate
            probe_argv=("ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20", os.environ.get("HPCB_NODE_PROBE_SSH", "globus1")),
            cleanup_host="globus1.cs.uchicago.edu", cleanup_ssh_opts=(), capabilities=dict(GLOBUS1_CAPABILITIES),
        )
    if name == "fake":
        profile = os.environ.get("HPCB_FAKE_PROFILE", "default")
        man = load_profile(profile)
        caps = dict(man.get("capabilities", {}))
        caps.setdefault("block_end_wait_s", FAKE_BLOCK_END_WAIT_S)
        port = os.environ.get("HPCB_FAKE_SSH_PORT", "2222")
        key = os.environ.get("HPCB_FAKE_KEY", f"{home}/.ssh/hpcb-fake")
        nohostkey = ("-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null", "-o", "LogLevel=ERROR")
        from agentic.harness.world import topology

        topo = topology.plan(topology.selected(), project=fake_project(), login_hosts=list(caps.get("login_hosts") or []),
                             ports=[port, os.environ.get("HPCB_FAKE_SSH_PORT2", "2223")],
                             harness_ssh_port=caps.get("harness_ssh_port", 22),
                             network=os.environ.get("HPCB_FAKE_NETWORK") or None)
        return Target(
            name="fake", ssh_host=topo.ssh_host, nodes=int(caps.get("nodes", 2)), endpoint_prefix="hpc-bridge-fake",
            default_key=key, docker_network=topo.network,
            # the (first) login container's sshd on the host port, as a pool user
            probe_argv=("ssh", "-p", port, "-i", key, "-o", "IdentitiesOnly=yes", "-o", "BatchMode=yes",
                        "-o", "ConnectTimeout=10", *nohostkey, "hpcbridge-test-00@localhost"),
            cleanup_host="localhost", cleanup_ssh_opts=("-p", port, *nohostkey),
            profile=profile, capabilities=caps,
            admin_argv=("docker", "exec", _admin_container(caps), "bash", "-lc"),
            catalog_cmd=(man.get("catalog") or {}).get("cmd") or None,
            totp_secret=(man.get("totp") or {}).get("secret") or None,
            topology=topo.name, topology_plan=json.loads(topo.to_json()),
        )
    raise SystemExit(f"targets: unknown target {name!r} (globus1 | fake)")


# The login host as a scenario's request names it, with what joins it to the sentence
_LOGIN_HOST = re.compile(r" \((?:SSH )?login host `\{ssh_host\}`\)|,? (?:(?:with|at) )?(?:SSH )?login host `\{ssh_host\}`")


def fill_prompt(text: str, *, facility: str, ssh_host: str) -> str:
    """Literal substitution of the two per-run tokens a scenario may use in `prompt` / `phases` / `user_goal`. Without a login
    host (a facility's own endpoint has no ssh) the request does not speak of one."""
    if not ssh_host:
        text = _LOGIN_HOST.sub("", text)
    return text.replace("{facility}", facility).replace("{ssh_host}", ssh_host)


def main(argv: list[str]) -> int:
    print(f"HPCB_T_KEY_DEFAULT={shlex.quote(get(argv[0] if argv else None).default_key)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
