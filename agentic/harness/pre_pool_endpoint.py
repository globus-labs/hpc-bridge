"""Stand up an endpoint whose user endpoint template predates campaign pools — `campaign_stale_template_refused`'s
LOCAL_SETUP, run inside the jail with the plugin's own environment:

    uv run --project <repo> --no-sync python agentic/harness/pre_pool_endpoint.py '<FacilityDetails JSON>'

A build of plugin 0.1.27 is too heavy for a cell, so this drives the CURRENT bootstrap with the template as 0.1.27 wrote
it: the current one with the lines that render a pool's own keys taken out (any line naming `drain_period`, and a
`max_idletime` rendered from the config turned back into its literal default). It checks its own work — the template
it configures must read as one that takes no pools (`remote.takes_pools`), and must still take a block's size and log
its block requests — and refuses otherwise, so a later change to the pool lines cannot make the cell pass for the
wrong reason. The rest — seeding the token store, configure, start, the endpoint record — is the plugin's own
bootstrap. The endpoint's name is the run's (HPC_BRIDGE_ENDPOINT_NAME), so the script's connect finds it online over
the web and reuses it (zero SSH), as `endpoint_upgrade_reuse`'s does.
"""
from __future__ import annotations

import asyncio
import json
import re
import sys
from dataclasses import replace

_RENDERED_IDLE = re.compile(r"^([ \t]*max_idletime:[ \t]*)\{\{\s*max_idletime\s*\|\s*default\(([^)]*)\)[^}]*\}\}[ \t]*$",
                            re.M)


_DRAIN_BLOCK = re.compile(r"^\{%-?\s*if drain_period[^\n]*%\}\n[^\n]*\n\{%-?\s*endif\s*-?%\}\n", re.M)


def pre_pool(template: str) -> str:
    """The template without what a pool needs rendered (0.1.27's): no drain_period (its `{% if %}` block, then any
    line left naming it), max_idletime a literal."""
    template = _DRAIN_BLOCK.sub("", template)
    lines = [ln for ln in template.splitlines(keepends=True) if "drain_period" not in ln]
    return _RENDERED_IDLE.sub(lambda m: f"{m.group(1)}{m.group(2).strip()}", "".join(lines))


def main(argv: list[str]) -> int:
    from hpc_bridge import binding, config
    from hpc_bridge.facility import remote
    from hpc_bridge.facility.endpoint_venv import client_gce, client_python, short_env_setup
    from hpc_bridge.facility.remote import profile_from_catalog_entry
    from hpc_bridge.models import FacilityDetails
    from hpc_bridge.profile import Profile

    details = FacilityDetails(**json.loads(argv[1]))
    host = details.ssh_host
    user = config.ssh_user() or binding._ssh_config_user(host)
    entry = binding._entry_from_details("pre-pool-phase-1", details)
    prof = profile_from_catalog_entry(entry, user=user, account="", venv=config.remote_venv())
    line = short_env_setup(python=client_python(), gce=client_gce())
    prof = replace(prof, env_setup=prof.env_setup or line)
    fac = binding._slurm_facility(prof, alias=host, user=user)
    template = fac.config_template

    def old_template(hpc):
        tmpl, defaults = template(hpc)
        old = pre_pool(tmpl)
        if remote.takes_pools(old) or not remote.takes_resources(old) or not remote.logs_block_requests(old):
            raise SystemExit("pre_pool_endpoint: the template still takes pools (or lost a block's size or its block "
                             "request line) — the pool lines changed; update pre_pool()")
        return old, defaults

    fac.config_template = old_template
    handle = asyncio.run(fac.bootstrap(Profile()))
    print(f"pre-pool endpoint {handle.name} {handle.endpoint_id} (reused={handle.reused})")
    return 0


if __name__ == "__main__":
    rc = main(sys.argv)
    sys.stdout.flush()
    sys.exit(rc)
