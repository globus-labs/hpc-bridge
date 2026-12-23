# src/hpc_bridge/shapes.py
"""Resource shapes -> user_endpoint_config payloads.

One templatable endpoint serves many resource shapes: the manager renders the UEP
config template per task from the dict we pass as user_endpoint_config. A "shape" is
just a named base of template variables. ``login`` runs on the login node (LocalProvider);
``compute`` requests a scheduler block.
"""
from __future__ import annotations

from typing import Any

SHAPES = ("login", "compute")
# The login shape's workers (`shape_config`): one for a command of the agent's, one more so hpc-bridge's own short
# commands never wait behind it. Changing it gives the login shape a new user endpoint (the web service keys one on
# its config): an endpoint stood up before keeps its old one running until the endpoint restarts.
LOGIN_WORKERS = 2
# The shapes a facility's own multi-user endpoint serves (MEPFacility.supported_shapes): its schema refuses the login
# shape's LocalProvider block. What a facility route can do is read from these (catalog.entry.route_can).
FACILITY_ENDPOINT_SHAPES = ("compute",)


def shape_config(shape: str, **overrides: Any) -> dict[str, Any]:
    """Return the user_endpoint_config dict for `shape`, merging caller overrides.

    The keys here MUST match the Jinja variables in the UEP template (see
    SlurmFacility.config_template). Raises ValueError for an unknown shape.

    `compute` is a BOOLEAN discriminator the template branches on (scheduler block vs
    login node). It must be a bool, not a string compared in-template: the endpoint
    manager runs user_opts through `_sanitize_user_json`, which json.dumps's every
    string (so "PBSProProvider" becomes '"PBSProProvider"') — a template
    `{% if provider_type == 'PBSProProvider' %}` then silently drops the provider block.
    Bools pass through the sanitizer unchanged. The `compute` shape does NOT pin a
    provider_type: the per-scheduler template supplies it (SlurmProvider / PBSProProvider).

    The login shape runs LOGIN_WORKERS workers: one more than a command needs, so hpc-bridge's own short commands (a
    cancel's scancel/qdel, the stop's release, the meter's read, the stop of a command whose call was cancelled) do
    not wait behind an agent command still running there (the pilot of 2026-12-16: a watch loop held the one worker,
    and the scancel queued behind it until the job ended). Two workers cannot clobber one session: its cwd and env live
    in files, and the server never sends a second command to a session whose first still runs
    (commands._ready_session)."""
    if shape == "login":
        base: dict[str, Any] = {
            "provider_type": "LocalProvider",
            "max_workers_per_node": LOGIN_WORKERS,
            "compute": False,
        }
    elif shape == "compute":
        base = {"compute": True}
    else:
        raise ValueError(f"unknown shape {shape!r}: expected one of {SHAPES}")
    base.update({k: v for k, v in overrides.items() if v is not None})
    return base


def plain_login_config() -> dict[str, Any]:
    """The login shape's bare config — no facility defaults — for the runners that send it as it stands (a swarm's
    endpoint seen from elsewhere, a reattach's probe, the confirm screen): ONE worker, as before LOGIN_WORKERS, so it is
    still the config those endpoints already run a user endpoint for. A login user endpoint never exits by itself, so a
    changed one would leave the old running beside it for good (review round 2 of #386)."""
    return shape_config("login", max_workers_per_node=1)


# An env build's config: the login shape's plus this key (hpc_bridge.envs), so a build has a user endpoint of its own.
BUILD_UEC_KEY = "hpcb_env_build"


def billable(uec: dict[str, Any]) -> bool:
    """Whether a shape's blocks bill an allocation: every one but the login node's LocalProvider."""
    return uec.get("provider_type") != "LocalProvider"


def killed_at_ceiling(uec: dict[str, Any]) -> bool:
    """Whether a task's ceiling kills it (runner._under_ceiling): a billed shape's, which protects spend, and an env
    build's, bounded so a sweep never takes a build that still runs (envs.BUILD_S) — never the login shape's own
    commands (a long pip install there is never killed halfway)."""
    return billable(uec) or bool(uec.get(BUILD_UEC_KEY))
