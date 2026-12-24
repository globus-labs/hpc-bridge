"""What hpc-bridge reads from a facility's user-endpoint template, for the templates the tests use: ALCF's published
Polaris template (`mep_fixtures/polaris-2026-11-30.json`), the Polaris-shaped one, the fake `pbs_mep` and `mep` facility
endpoints, an Anvil-shaped one, hpc-bridge's own SSH templates (today's and 0.1.27's) and a template whose block size
hangs on a boolean default.

`facts` is what the template readers give a config rendered with no client runtime (`template_render.render`, then
`uep_template`'s readers: the figures a block's terms are built from — the endpoint handoff's `_facts` read them the
same way until consolidation Stage 3 deleted it); `UNSENT_IDLE` is the idle
release the pool reads when it sends none (whether to send the queue's minimum charge); `UEP_EXIT_ANY` is the user
endpoint's idle exit the notices read with no config; `RENDERED` is which config keys each template uses at all.

Characterization: pinned against the regex reader first (b9db58e), then re-pinned against the render that replaced it.
Every value that moved is marked `moved:` with why it is never lower than what the facility's endpoint renders.
"""
from __future__ import annotations

import dataclasses
import json
from pathlib import Path
from typing import Any

import pytest

from hpc_bridge import template_render, uep_template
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
    from tests.support.facility_world import POLARIS_TEMPLATE
    from tests.test_batch_demo_findings import FACILITY_TEMPLATE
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

# loam's Polaris-shaped config (tests/support/facility_world.LOAM_UEC), the least a Polaris config sends, a campaign
# pool's config there (its own token unrendered), and a held pool
LOAM = {"queue": "debug", "account": "hpcb", "walltime": "00:15:00", "nodes_per_block": 1, "init_blocks": 0,
        "min_blocks": 0, "max_blocks": 2, "max_workers_per_node": 2, "available_accelerators": 2,
        "scheduler_options": "#PBS -l filesystems=home"}
LEAST = {"queue": "debug", "account": "hpcb", "init_blocks": 0, "min_blocks": 0}
POOL = {"queue": "debug", "account": "hpcb", "walltime": "00:20:00", "max_blocks": 2, "init_blocks": 0,
        "min_blocks": 0, "nodes_per_block": 1, "drain_period": 60, "max_idletime": 300, "hpcb_pool": 5}
HELD = {**LOAM, "min_blocks": 1}
# what a config for an endpoint hpc-bridge stood up sends: its template's defaults, init_blocks 0, a block request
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


@dataclasses.dataclass
class Unread:
    """Why a template's figures cannot be read for a config, in the readers' own words: `client_runtime` where it
    decides on the client's runtime and `template_unknown` where it cannot be read otherwise (`notice`: the
    TemplateUnread's words), `unbounded` where its own scheduler_options would move the block (`notice`:
    uep_template.template_directive's clause)."""

    reason: str
    notice: str


def read_config(text: str, wire: dict[str, Any], scheduler: str = "pbs") -> dict[str, Any] | Unread:
    """The config the template renders for `wire` with no client runtime, or why it cannot be read for it."""
    try:
        cfg = template_render.render(text, wire)
    except template_render.TemplateUnread as e:
        return Unread("client_runtime" if e.name == template_render.RUNTIME else "template_unknown", str(e))
    if (directive := uep_template.template_directive(cfg, wire, scheduler)) is not None:
        return Unread("unbounded", directive)
    return cfg


def figures(cfg: dict[str, Any], scheduler: str) -> dict[str, Any]:
    """The figures a block's terms stand on, as the readers give them (uep_template._UNSET where they cannot tell)."""
    def positive(v: Any) -> Any:
        return int(v) if isinstance(v, int | float) and not isinstance(v, bool) and v > 0 else None

    drain = uep_template.read(cfg, "drain_period", None)
    workers = uep_template.read(cfg, "max_workers_per_node", None)
    return {
        "min_blocks": uep_template.read(cfg, "min_blocks", 0),
        "max_blocks": uep_template.read(cfg, "max_blocks", 1),
        "init_blocks": uep_template.read(cfg, "init_blocks", 1),
        "nodes_per_block": uep_template.read(cfg, "nodes_per_block", 1),
        # parsl's PBSPro / Slurm providers' default walltime
        "walltime": uep_template.walltime_of(cfg, scheduler, "00:20:00" if scheduler == "pbs" else "00:10:00"),
        "max_idletime_s": positive(uep_template.read(cfg, "max_idletime", None)),
        "drain_period_s": drain if drain is uep_template._UNSET else positive(drain),
        "max_workers_per_node": None if workers is uep_template._UNSET else workers,
        "available_accelerators": uep_template.read(cfg, "available_accelerators", None),
        "uep_exit": uep_template.uep_exit(cfg),
    }


def facts(name: str, wire: dict[str, Any], scheduler: str, _access: str) -> dict[str, Any]:
    """The figures for `wire` on template `name`: each one, "unread" where the reader cannot tell it."""
    return facts_of(TEMPLATES[name], wire, scheduler)


def facts_of(text: str, wire: dict[str, Any], scheduler: str = "pbs") -> dict[str, Any]:
    got = read_config(text, dict(wire), scheduler)
    if isinstance(got, Unread):
        return {"refused": got.reason}
    f = figures(got, scheduler)
    return {k: "unread" if f[k] is uep_template._UNSET else f[k] for k in FACT_KEYS}


def unsent_idle(name: str) -> Any:
    """The template's idle release when the pool sends none (mep_pool.fit_facility_pool, before its minimum-charge floor)."""
    return uep_template.unsent_value(TEMPLATES[name], "max_idletime")


def uep_exit_any(name: str) -> Any:
    """The user endpoint's idle exit as the notices read it, with no config (notices._uep_exit_s)."""
    return uep_template.uep_exit_of(TEMPLATES[name], {})


def _f(mn: Any, mx: Any, init: Any, nodes: Any, wall: Any, idle: Any, drain: Any, workers: Any,
       uep: Any = None) -> dict[str, Any]:
    return dict(zip(FACT_KEYS, (mn, mx, init, nodes, wall, idle, drain, workers, uep), strict=True))


POLARIS_EXIT = (10, 30.0, 360)   # Polaris's literal idle_heartbeats_soft 10, at the engine's 30 s
SSH_EXIT = (20, 30.0, 660)       # hpc-bridge's own compute branch: Profile.uep_idle_heartbeats 20
FACTS: dict[str, dict[str, Any]] = {
    "polaris-loam": _f(0, 2, 0, 1, "00:15:00", 240, None, 2, POLARIS_EXIT),
    # moved: "1:00:00" -> "01:00:00". The default renders unquoted, YAML reads it as 3600 (base 60) as the endpoint
    # does, and PBS takes a bare number as seconds: the same hour.
    "polaris-least": _f(0, 1, 0, 1, "01:00:00", 240, None, 100, POLARIS_EXIT),
    "polaris-pool": _f(0, 2, 0, 1, "00:20:00", 300, 60, 100, POLARIS_EXIT),
    "polaris-held": _f(1, 2, 0, 1, "00:15:00", 240, None, 2, POLARIS_EXIT),
    "polaris_shaped-loam": _f(0, 2, 0, 1, "00:15:00", 240, None, 2),
    "polaris_shaped-least": _f(0, 1, 0, 1, "01:00:00", 240, None, 4),
    # moved: drain_period "unread" -> None. `{% if drain_period is defined %}` is false for a config that sends none,
    # so the template renders no drain_period: parsl's default, no drain. (Unread refused the terms on a queue with a
    # minimum charge; nothing renders that a lower figure leaves out.)
    "fake_pbs_mep-loam": _f(0, 2, 0, 1, "00:15:00", 240, None, 2),
    "fake_pbs_mep-least": _f(0, 1, 0, 1, "00:30:00", 240, None, 2),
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
# moved: hpc-bridge's own templates None -> their exit. With no config, `compute | default(true)` takes the compute
# branch, which sets idle_heartbeats_soft. A notice's words only, and never asked for these: the notices read it for a
# facility endpoint alone (notices._uep_exit_s; an SSH endpoint's comes from its Profile).
UEP_EXIT_ANY: dict[str, Any] = {name: POLARIS_EXIT if name == "polaris" else SSH_EXIT if name.startswith("ssh")
                                else None for name in UNSENT}
_BLOCKS = ["walltime", "nodes_per_block", "init_blocks", "min_blocks", "max_blocks", "max_workers_per_node"]
_SSH_027 = ["partition", "account", "walltime", "nodes_per_block", "init_blocks", "max_blocks", "max_workers_per_node",
            "available_accelerators", "worker_init", "scheduler_options", "hpcb_block", "compute"]
# moved: "compute" is no longer "used" by Polaris's and the fake mep's templates — the regex matched it inside a string
# literal ("/opt/globus-compute-agent/…", "globus-compute-endpoint==…"). hpc-bridge never sends `compute` to a facility.
RENDERED: dict[str, list[str]] = {
    "polaris": ["queue", "account", *_BLOCKS, "available_accelerators", "max_idletime", "drain_period", "worker_init",
                "scheduler_options", "launcher_type"],
    "polaris_shaped": ["queue", "account", *_BLOCKS, "available_accelerators", "max_idletime", "worker_init",
                       "scheduler_options"],
    "fake_pbs_mep": ["queue", "account", *_BLOCKS, "available_accelerators", "max_idletime", "drain_period",
                     "worker_init", "scheduler_options"],
    "fake_mep": ["partition", "account", "walltime", "nodes_per_block", "init_blocks", "max_blocks",
                 "max_workers_per_node", "worker_init"],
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
    assert [k for k in PROBE_KEYS if template_render.renders(TEMPLATES[name], k)] == RENDERED[name]


# ---- the render: what a real Jinja render reads that the regex reader could not -----------------------------------------

def _tmpl(*, engine: str = "", provider: str = "", top: str = "") -> str:
    """A facility template in the shape parsl reads: the user endpoint's keys at the top, the engine's, its provider's."""
    return (f"{top}engine:\n  type: GlobusComputeEngine\n  job_status_kwargs:\n    max_idletime: 240\n{engine}"
            "  provider:\n    type: PBSProProvider\n    queue: {{ queue }}\n    account: {{ account }}\n"
            f"    walltime: {{{{ walltime | default(\"01:00:00\") }}}}\n    max_blocks: {{{{ max_blocks | default(1) }}}}\n"
            f"{provider}")


WIRE = {"queue": "debug", "account": "hpcb", "init_blocks": 0, "min_blocks": 0}


@pytest.mark.parametrize("text, wire, key, want", [
    # `and`, `or`, a boolean default, `{% set %}` and a comparison: the branch Jinja takes for THIS config
    (_tmpl(provider="{% if full_node | default(false) and big %}\n    nodes_per_block: 4\n{% else %}\n"
                    "    nodes_per_block: 1\n{% endif %}\n"), {"full_node": True, "big": False}, "nodes_per_block", 1),
    (_tmpl(provider="{% set n = nodes | default(2) * 2 %}\n    nodes_per_block: {{ n }}\n"), {"nodes": 3},
     "nodes_per_block", 6),
    (_tmpl(engine="  drain_period: {{ drain_period | default(30, true) }}\n"), {"drain_period": 60}, "drain_period_s",
     60),
    # the manager JSON-quotes every string, so `queue == "debug"` is false for the queue "debug"
    (_tmpl(provider='{% if queue == "debug" %}\n    nodes_per_block: 4\n{% else %}\n    nodes_per_block: 2\n'
                    "{% endif %}\n"), {}, "nodes_per_block", 2),
    # a branch on a name the config does not send: Jinja's `is defined` decides it
    (TEMPLATES["fake_pbs_mep"], {}, "drain_period_s", None),
], ids=["and", "set", "default_boolean", "json_quoted_string", "not_sent"])
def test_a_branch_is_read_as_jinja_renders_it_for_this_config(text, wire, key, want):
    """The regex reader kept both branches of a condition it could not judge (taking their max) or called the key
    unread (refusing the terms); a real render reads the branch the endpoint's manager takes for this config."""
    assert facts_of(text, {**WIRE, **wire})[key] == want


@pytest.mark.parametrize("text, cause", [
    (_tmpl(provider="    select_options: {{ project }}\n"), "needs `project`"),   # its words since review round 4
    (_tmpl(provider="{% if queue %}\n    nodes_per_block: 2\n"), "parse"),
    (_tmpl(top="{% include 'site.yaml' %}\n"), "include"),
    (_tmpl(provider="{% if user_runtime.python_version == '\"3.13\"' %}\n    nodes_per_block: 4\n{% endif %}\n"),
     "user_runtime"),
    (_tmpl(provider="    nodes_per_block: {{ _GC.env.NODES | int }}\n"), "_GC"),
], ids=["needs_a_name_not_sent", "does_not_parse", "include", "decides_on_user_runtime", "counts_on_GC_env"])
def test_a_template_that_does_not_render_for_its_config_is_refused_naming_why(text, cause):
    """The endpoint's manager would refuse it too (StrictUndefined, no loader for an include), or it decides on what only
    the endpoint knows when it renders (`_GC`), or on the client's runtime (`user_runtime`, with none given — its own
    reason, round 2): unread, the cause named."""
    got = read_config(text, {**WIRE, "walltime": "00:10:00"})
    want = "client_runtime" if cause == "user_runtime" else "template_unknown"
    assert isinstance(got, Unread) and got.reason == want and cause in got.notice, got


def test_a_value_built_from_what_only_the_endpoint_knows_is_unread_and_elsewhere_ignored():
    """A walltime from the endpoint's environment cannot be told here (the terms refuse it as unbounded); a worker_init
    built from the client's SDK version (Anvil's template does that) leaves every figure readable."""
    wall = _tmpl().replace('{{ walltime | default("01:00:00") }}', '"{{ _GC.env.WALL }}"')
    assert facts_of(wall, WIRE)["walltime"] == "unread"
    anvil = _tmpl(provider='    worker_init: "uv pip install globus-compute-endpoint=='
                           '{{ user_runtime.globus_compute_sdk_version[1:-1] }}"\n')
    assert facts_of(anvil, WIRE) == _f(0, 1, 1, 1, "01:00:00", 240, None, None)


def test_an_unquoted_h_mm_ss_walltime_is_read_as_parsl_gets_it():
    """YAML reads an unquoted `1:00:00` as the number 3600 (base 60), as the endpoint's manager does: PBS takes a bare
    number as seconds; parsl's SlurmProvider cannot read one (its blocks never start), so on Slurm it is unread."""
    text = _tmpl().replace('default("01:00:00")', 'default("1:00:00")')
    assert facts_of(text, WIRE, "pbs")["walltime"] == "01:00:00"
    assert facts_of(text, WIRE, "slurm")["walltime"] == "unread"


def test_a_key_is_read_where_parsl_reads_it():
    """The provider's max_blocks is the one parsl's provider gets; a max_blocks elsewhere is another object's."""
    assert facts_of(_tmpl(top="max_blocks: 10\n"), {**WIRE, "max_blocks": 2})["max_blocks"] == 2


async def test_a_campaign_pool_counts_the_drain_period_its_template_renders(tmp_path, monkeypatch):
    """A facility template that fixes its own drain_period (a literal it does not take from the config) drains every
    busy block that long after it starts: the pool's terms count it — on a queue with a minimum charge a shorter life
    means more blocks, each charged the minimum. The pool had counted the drain_period it sent: none."""
    from tests.test_campaign_phase3b import REAL_TEMPLATE, _open, _polaris
    from tests.test_campaign_phase3b_r1 import DRAIN_LINE

    app = await _polaris(tmp_path, monkeypatch, template=REAL_TEMPLATE.replace(DRAIN_LINE, "  drain_period: 120\n"))
    ask = await _open(app)
    assert ask.phase == "needs_confirmation" and ask.terms.drain_period_s == 120, ask
    halved = REAL_TEMPLATE.replace(DRAIN_LINE, "  drain_period: {{ (drain_period or 0) // 2 }}\n")
    app = await _polaris(tmp_path / "b", monkeypatch, template=halved)
    out = await _open(app)
    assert out.phase == "refused" and out.reason == "not_rendered" and "drain_period" in (out.notice or ""), out


@pytest.mark.parametrize("text, key, want", [
    ("x: {{ 'max_blocks' }}\n", "max_blocks", False),                                   # a string, not a name
    ("{% set walltime = '\"01:00:00\"' %}\nwalltime: {{ walltime }}\n", "walltime", False),   # shadowed: never read
    ("{% set lt = lt | default('Simple') %}\nlauncher: {{ lt }}\n", "lt", True),       # read, then shadowed
    ("{% if mem is defined %}\nmem: 1\n{% endif %}\n", "mem", True),
])
def test_renders_is_whether_jinja_looks_the_name_up(text, key, want):
    assert template_render.renders(text, key) is want
