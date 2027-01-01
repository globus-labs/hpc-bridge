#!/usr/bin/env python3
"""Write a LOCAL CATALOG (seed-format YAML) naming the fake cluster's login node as a REGISTRY SSH entry — the shape of
Expanse's entry (an SSH host, no facility endpoint, no allocation listing, `account_required: true`), which the fake
cluster otherwise only meets as a bring-your-own facility. The plugin's HPC_BRIDGE_CATALOG_FILE seam makes it the
catalog for one cell; the `mep` profile's `hpcb-mep-catalog` does the same for its facility endpoints.

Run INSIDE the jail (a scenario's `local_setup`), so the entry carries what only this cell knows: the endpoint name is
this run's HPC_BRIDGE_ENDPOINT_NAME (the harness tears the endpoint down by that name — a catalog entry otherwise
names its own), the login host is HPC_BRIDGE_SSH_HOST as the jail reaches it, and env_setup is hpc-bridge's own line at
this client's endpoint version and Python (what discovery proposes; the venv is built over SSH at the bootstrap).

    cd <repo> && uv run --no-sync python -m agentic.harness.world.fake_ssh_catalog <out.yaml> [--id fake-ssh-site]

On a stack of several facilities (the `tandem` profile) `--id` is given once for each, in the order of the profile's
`facilities`: every entry then names its own login host and the endpoint name that the harness tears down there
(setup.sites).
"""
from __future__ import annotations

import argparse
import datetime
import json
import os
import sys

from agentic.harness.world import setup


def entry_yaml(*, facility_id: str, endpoint_name: str, ssh_host: str, account_required: bool = True,
               partition: str = "compute", interface: str = "eth0", facility_key: str = "fake",
               cores: int | None = None) -> str:
    from hpc_bridge.facility.endpoint_venv import short_env_setup

    def q(v: str) -> str:
        return json.dumps(v)  # a JSON string is a YAML double-quoted scalar

    host, env_setup, name, part = q(ssh_host), q(short_env_setup("{venv}")), q(endpoint_name), q(partition)
    required = "true" if account_required else "false"
    account = "accounting enforced, an allocation account required" if account_required else "no account needed"
    shape = f"""
    partitions:
      - {{name: {part}, kind: per_core, cores: {cores}, gpus: 0}}""" if cores else ""
    return f"""# hpc-bridge fake cluster — LOCAL catalog written by agentic/harness/world/fake_ssh_catalog.py for one cell
- id: {facility_id}
  facility_key: {facility_key}
  facility: "hpc-bridge fake cluster"
  description: "the fake cluster over SSH, as a registry SSH entry (Expanse's shape): {account}; no allocation listing"
  display_name: "fake cluster ({facility_id}, SSH)"
  compute_mep_uuid: null
  ssh_host: {host}
  auth_method: ssh-key
  allocation: null
  account_required: {required}
  compute:
    scheduler: slurm
    interface: {interface}
    env_setup: {env_setup}
    scratch_root: "/home/{{user}}/.hpc-bridge"
    endpoint_name: {name}
  defaults:
    partition: {part}
    walltime: "00:30:00"
    max_workers_per_node: 2
    nodes_per_block: 1
    max_blocks: 1{shape}
  provenance: curated
  last_validated: {datetime.date.today().isoformat()}
"""


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("out")
    ap.add_argument("--id", action="append", help="one for each facility of the stack (default: fake-ssh-site)")
    ap.add_argument("--partition", default="compute")
    ap.add_argument("--interface", default="eth0", help="the one that its compute nodes reach each other by")
    ap.add_argument("--no-account-required", action="store_true")
    ap.add_argument("--cores", type=int, action="append", help="of a node, one for each facility: what bounds a swarm's or "
                                                               "a job's cost (default: not said)")
    a = ap.parse_args(argv)
    ids, sites = a.id or ["fake-ssh-site"], setup.sites()
    cores = a.cores or [None] * len(ids)
    if not os.environ.get("HPC_BRIDGE_ENDPOINT_NAME", "").strip():
        print("fake_ssh_catalog: HPC_BRIDGE_ENDPOINT_NAME is unset — the harness could not tear the endpoint down",
              file=sys.stderr)
        return 2
    if not len(ids) == len(sites) == len(cores):
        print(f"fake_ssh_catalog: {len(ids)} ids and {len(cores)} node sizes for the {len(sites)} facilities of this stack",
              file=sys.stderr)
        return 2
    with open(a.out, "w") as fh:
        for facility_id, site, size in zip(ids, sites, cores, strict=True):
            host = site.way_in or os.environ.get("HPC_BRIDGE_SSH_HOST") or "login"
            fh.write(entry_yaml(
                facility_id=facility_id, endpoint_name=site.endpoint, ssh_host=host, partition=a.partition,
                interface=a.interface, account_required=not a.no_account_required,
                facility_key="fake" if len(ids) == 1 else facility_id, cores=size))
            print(f"fake_ssh_catalog: {facility_id} → {a.out} (endpoint {site.endpoint} by {host})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
