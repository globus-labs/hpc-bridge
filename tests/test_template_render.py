"""What the handoff and the campaign pool read from a facility's user-endpoint template, for the templates the tests use:
ALCF's published Polaris template (`mep_fixtures/polaris-2026-11-30.json`), the Polaris-shaped one, the fake
`pbs_mep` and `mep` facility endpoints, an Anvil-shaped one, hpc-bridge's own SSH templates (today's and 0.1.27's) and
a template whose block size hangs on a boolean default.

`facts` is what `handoff._facts` gives a config (the figures the terms are built from); `UNSENT_IDLE` is the idle
release the pool reads when it sends none (whether to send the queue's minimum charge); `UEP_EXIT_ANY` is the user
endpoint's idle exit the notices read with no config; `RENDERED` is which config keys each template uses at all.

Characterization: pinned against the regex reader first, before it was replaced.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from hpc_bridge import handoff
from hpc_bridge.facility import remote
from hpc_bridge.profile import Profile

HERE = Path(__file__).resolve().parent
FAKES = HERE.parent / "agentic" / "fakecluster" / "profiles"


def _ssh(scheduler: str) -> tuple[str, dict[str, Any]]:
    prof = remote.MachineProfile(name="fakehpc", endpoint_name="hpc-bridge-fakehpc", env_setup="true",
                                 interface="eth0", partition="main", account="", worker_init="true",
                                 scheduler=scheduler)
    return remote.SlurmFacility(prof, cli=None).config_template(Profile())


def _templates() -> dict[str, str]:
    from tests.test_batch_demo_findings import FACILITY_TEMPLATE
    from tests.test_handoff_phase2b import POLARIS_TEMPLATE
    from tests.test_mep_server import ANVIL_TEMPLATE

    return {
        "polaris": json.loads((HERE / "mep_fixtures" / "polaris-2026-11-30.json").read_text())["user_config_template"],
        "polaris_shaped": POLARIS_TEMPLATE,
        "fake_pbs_mep": (FAKES / "pbs_mep" / "mep" / "pbs_user_config_template.yaml.j2").read_text(),
        "fake_mep": (FAKES / "mep" / "mep" / "user_config_template.yaml.j2").read_text().replace("@@VER@@", "4.18.0"),
        "anvil_shaped": ANVIL_TEMPLATE,
        "ssh_slurm": _ssh("slurm")[0],
        "ssh_pbs": _ssh("pbs")[0],
        "ssh_slurm_0127": (HERE / "pool_fixtures" / "slurm-template-0.1.27.yaml.j2").read_text(),
        "ssh_pbs_0127": (HERE / "pool_fixtures" / "pbs-template-0.1.27.yaml.j2").read_text(),
        "demo_branch": FACILITY_TEMPLATE,
    }


TEMPLATES = _templates()
UNSENT = list(TEMPLATES)

# loam's Polaris-shaped config (tests/test_handoff_phase2b.LOAM_UEC), the least a Polaris config sends, a campaign
# pool's config there (its own token unrendered), and a held pool
LOAM = {"queue": "debug", "account": "hpcb", "walltime": "00:15:00", "nodes_per_block": 1, "init_blocks": 0,
        "min_blocks": 0, "max_blocks": 2, "max_workers_per_node": 2, "available_accelerators": 2,
        "scheduler_options": "#PBS -l filesystems=home"}
LEAST = {"queue": "debug", "account": "hpcb", "init_blocks": 0, "min_blocks": 0}
POOL = {"queue": "debug", "account": "hpcb", "walltime": "00:20:00", "max_blocks": 2, "init_blocks": 0,
        "min_blocks": 0, "nodes_per_block": 1, "drain_period": 60, "max_idletime": 300, "hpcb_pool": 5}
HELD = {**LOAM, "min_blocks": 1}
# what a handoff on an endpoint hpc-bridge stood up sends: its template's defaults, init_blocks 0, a block request
SSH = {**_ssh("slurm")[1], "init_blocks": 0, "hpcb_block": 7}
SSH_PBS = {**_ssh("pbs")[1], "init_blocks": 0, "hpcb_block": 7}
SSH_POOL = {**SSH, "drain_period": 60, "max_idletime": 300, "max_blocks": 3}

CASES: dict[str, tuple[str, dict[str, Any], str, str]] = {
    "polaris-loam": ("polaris", LOAM, "pbs", "mep"),
    "polaris-least": ("polaris", LEAST, "pbs", "mep"),
    "polaris-pool": ("polaris", POOL, "pbs", "mep"),
    "polaris-held": ("polaris", HELD, "pbs", "mep"),
    "polaris_shaped-loam": ("polaris_shaped", LOAM, "pbs", "mep"),
    "polaris_shaped-least": ("polaris_shaped", LEAST, "pbs", "mep"),
    "fake_pbs_mep-loam": ("fake_pbs_mep", LOAM, "pbs", "mep"),
    "fake_pbs_mep-least": ("fake_pbs_mep", LEAST, "pbs", "mep"),
    "fake_pbs_mep-pool": ("fake_pbs_mep", POOL, "pbs", "mep"),
    "fake_mep-pool": ("fake_mep", {"partition": "compute", "account": "a", "walltime": "00:20:00", "max_blocks": 2,
                                   "init_blocks": 0}, "slurm", "mep"),
    "fake_mep-none": ("fake_mep", {"init_blocks": 0}, "slurm", "mep"),
    "anvil_shaped": ("anvil_shaped", {"partition": "shared", "account": "x", "walltime": "00:15:00",
                                      "init_blocks": 0, "min_blocks": 0}, "slurm", "mep"),
    "ssh_slurm": ("ssh_slurm", SSH, "slurm", "ssh"),
    "ssh_slurm-pool": ("ssh_slurm", SSH_POOL, "slurm", "ssh"),
    "ssh_pbs": ("ssh_pbs", SSH_PBS, "pbs", "ssh"),
    "ssh_slurm_0127": ("ssh_slurm_0127", SSH, "slurm", "ssh"),
    "ssh_pbs_0127": ("ssh_pbs_0127", SSH_PBS, "pbs", "ssh"),
    "demo_branch-false": ("demo_branch", {"queue": "debug", "account": "hpcb", "walltime": "01:00:00",
                                          "max_blocks": 1, "full_node": False, "init_blocks": 0, "min_blocks": 0},
                          "pbs", "mep"),
    "demo_branch-true": ("demo_branch", {"queue": "debug", "account": "hpcb", "walltime": "01:00:00",
                                         "max_blocks": 1, "full_node": True, "init_blocks": 0, "min_blocks": 0},
                         "pbs", "mep"),
}

FACT_KEYS = ("min_blocks", "max_blocks", "init_blocks", "nodes_per_block", "walltime", "max_idletime_s",
             "drain_period_s", "max_workers_per_node", "uep_exit")
PROBE_KEYS = ("queue", "partition", "account", "walltime", "nodes_per_block", "init_blocks", "min_blocks",
              "max_blocks", "max_workers_per_node", "available_accelerators", "max_idletime", "drain_period",
              "worker_init", "scheduler_options", "hpcb_block", "hpcb_pool", "compute", "full_node", "launcher_type")


def facts(name: str, wire: dict[str, Any], scheduler: str, access: str) -> dict[str, Any]:
    """`handoff._facts` for `wire` on template `name`: each figure, "unread" where the reader cannot tell it."""
    plan = handoff.Plan(wire=dict(wire), hb=dict(wire), template=TEMPLATES[name], access=access, scheduler=scheduler)
    try:
        handoff._facts(plan)
    except handoff.HandoffRefusal as e:
        return {"refused": e.reason}
    return {k: "unread" if plan.facts[k] is handoff._UNSET else plan.facts[k] for k in FACT_KEYS}


def unsent_idle(name: str) -> Any:
    """The template's idle release when the pool sends none (pool.fit_facility_pool, before its minimum-charge floor)."""
    got = handoff.effective(TEMPLATES[name], "max_idletime", {}, None, pick="one")
    return "unread" if got is handoff._UNSET else got


def uep_exit_any(name: str) -> Any:
    """The user endpoint's idle exit as the notices read it, with no config (notices._uep_exit_s)."""
    return handoff.uep_exit_of(TEMPLATES[name], {})


def _f(mn: Any, mx: Any, init: Any, nodes: Any, wall: Any, idle: Any, drain: Any, workers: Any,
       uep: Any = None) -> dict[str, Any]:
    return dict(zip(FACT_KEYS, (mn, mx, init, nodes, wall, idle, drain, workers, uep), strict=True))


POLARIS_EXIT = (10, 30.0, 360)   # Polaris's literal idle_heartbeats_soft 10, at the engine's 30 s
SSH_EXIT = (20, 30.0, 660)       # hpc-bridge's own compute branch: Profile.uep_idle_heartbeats 20
FACTS: dict[str, dict[str, Any]] = {
    "polaris-loam": _f(0, 2, 0, 1, "00:15:00", 240, None, 2, POLARIS_EXIT),
    "polaris-least": _f(0, 1, 0, 1, "1:00:00", 240, None, 100, POLARIS_EXIT),
    "polaris-pool": _f(0, 2, 0, 1, "00:20:00", 300, 60, 100, POLARIS_EXIT),
    "polaris-held": _f(1, 2, 0, 1, "00:15:00", 240, None, 2, POLARIS_EXIT),
    "polaris_shaped-loam": _f(0, 2, 0, 1, "00:15:00", 240, None, 2),
    "polaris_shaped-least": _f(0, 1, 0, 1, "01:00:00", 240, None, 4),
    "fake_pbs_mep-loam": _f(0, 2, 0, 1, "00:15:00", 240, "unread", 2),
    "fake_pbs_mep-least": _f(0, 1, 0, 1, "00:30:00", 240, "unread", 2),
    "fake_pbs_mep-pool": _f(0, 2, 0, 1, "00:20:00", 300, 60, 2),
    "fake_mep-pool": _f(0, 2, 0, 1, "00:20:00", 180, None, 2),
    "fake_mep-none": _f(0, 1, 0, 1, "00:30:00", 180, None, 2),
    "anvil_shaped": _f(0, 1, 1, 1, "00:15:00", None, None, None),
    "ssh_slurm": _f(0, 1, 0, 1, "00:30:00", 600, None, 2, SSH_EXIT),
    "ssh_slurm-pool": _f(0, 3, 0, 1, "00:30:00", 300, 60, 2, SSH_EXIT),
    "ssh_pbs": _f(0, 1, 0, 1, "00:30:00", 600, None, 2, SSH_EXIT),
    "ssh_slurm_0127": _f(0, 1, 0, 1, "00:30:00", 600, None, 2, SSH_EXIT),
    "ssh_pbs_0127": _f(0, 1, 0, 1, "00:30:00", 600, None, 2, SSH_EXIT),
    "demo_branch-false": _f(0, 1, 0, 4, "01:00:00", 240, None, 4),
    "demo_branch-true": _f(0, 1, 0, 4, "01:00:00", 240, None, 4),
}
UNSENT_IDLE: dict[str, Any] = {
    "polaris": 240, "polaris_shaped": 240, "fake_pbs_mep": 240, "fake_mep": 180, "anvil_shaped": None,
    "ssh_slurm": 600, "ssh_pbs": 600, "ssh_slurm_0127": 600, "ssh_pbs_0127": 600, "demo_branch": 240,
}
UEP_EXIT_ANY: dict[str, Any] = {name: POLARIS_EXIT if name == "polaris" else None for name in UNSENT}
_BLOCKS = ["walltime", "nodes_per_block", "init_blocks", "min_blocks", "max_blocks", "max_workers_per_node"]
_SSH_027 = ["partition", "account", "walltime", "nodes_per_block", "init_blocks", "max_blocks", "max_workers_per_node",
            "available_accelerators", "worker_init", "scheduler_options", "hpcb_block", "compute"]
RENDERED: dict[str, list[str]] = {
    "polaris": ["queue", "account", *_BLOCKS, "available_accelerators", "max_idletime", "drain_period", "worker_init",
                "scheduler_options", "compute", "launcher_type"],
    "polaris_shaped": ["queue", "account", *_BLOCKS, "available_accelerators", "max_idletime", "worker_init",
                       "scheduler_options"],
    "fake_pbs_mep": ["queue", "account", *_BLOCKS, "available_accelerators", "max_idletime", "drain_period",
                     "worker_init", "scheduler_options"],
    "fake_mep": ["partition", "account", "walltime", "nodes_per_block", "init_blocks", "max_blocks",
                 "max_workers_per_node", "worker_init", "compute"],
    "anvil_shaped": ["partition", "account", "walltime", "scheduler_options"],
    "ssh_slurm": [*_SSH_027[:8], "max_idletime", "drain_period", *_SSH_027[8:]],
    "ssh_pbs": [*_SSH_027[:8], "max_idletime", "drain_period", *_SSH_027[8:]],
    "ssh_slurm_0127": _SSH_027,
    "ssh_pbs_0127": _SSH_027,
    "demo_branch": ["queue", "account", "walltime", "init_blocks", "min_blocks", "max_blocks", "max_workers_per_node",
                    "max_idletime", "full_node"],
}


@pytest.mark.parametrize("cid", list(CASES))
def test_the_figures_a_config_gets(cid):
    assert facts(*CASES[cid]) == FACTS[cid]


@pytest.mark.parametrize("name", UNSENT)
def test_the_idle_release_when_the_pool_sends_none(name):
    assert unsent_idle(name) == UNSENT_IDLE[name]


@pytest.mark.parametrize("name", UNSENT)
def test_the_user_endpoints_idle_exit_with_no_config(name):
    assert uep_exit_any(name) == UEP_EXIT_ANY[name]


@pytest.mark.parametrize("name", UNSENT)
def test_the_keys_a_template_uses(name):
    assert [k for k in PROBE_KEYS if handoff.renders(TEMPLATES[name], k)] == RENDERED[name]
