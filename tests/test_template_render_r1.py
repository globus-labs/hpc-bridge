"""The template render, fix round 1 (an independent review of 0a8116f; its probes p1–p6). Each test is red on 8c61399
for the reason its docstring names, and green after.

1. A template could still decide on what only its endpoint knows without the render failing: Jinja's tests (`is
   defined`, `is none`, `is string`) and anything that made the stand-in a string first (`| string`, `| lower`, `~`)
   never reached its guards. `{% if _GC.env.TESTBED is defined %}` read 1 node where an endpoint without TESTBED
   renders 8. Such a name is now read only where the template prints it as it is (`{{ _GC.env.X }}`); any other use is
   refused, naming it.
2. A printed value only the endpoint knows that stands for a whole mapping (`provider: {{ _GC.env.PROVIDER }}`), or for
   a key, made `read` fall back to parsl's defaults; its keys could be anything there, so it is unread.
3. Nothing bounded a render. It runs in a child process now, bounded in time and memory, cached per config, and off
   the event loop where a tool asks for it.
4. An empty `min_blocks:` (YAML null) crashed the terms (`int(None)`); it is refused.
5. A pending canary read back from disk vanished from the listing once its template no longer rendered, and collecting
   it fell through to a new build. The figures the user approved are kept with it on disk now.
6. Facility text quoted in a refusal is capped; the rendered `available_accelerators` is the one the terms say.
7. The facility endpoint's idle window (the session meter's) was the first `max_idletime:` line of the template; it is
   what the template renders for the config sent. `MEPFacility.renders` read `{{ key` with a regex, comments included.
8. A literal `scheduler_options` directive that sets the walltime or node count was ignored; the terms are refused,
   naming it.
"""
from __future__ import annotations

import asyncio
import json
import threading
import time
from typing import Any

import pytest

from hpc_bridge import handoff, template_render
from tests.test_template_render import WIRE, _tmpl, facts_of


def _branch(cond: str, yes: int, no: int) -> str:
    return _tmpl(provider=f"{{% if {cond} %}}\n    nodes_per_block: {yes}\n{{% else %}}\n    nodes_per_block: {no}\n"
                          "{% endif %}\n")


def _refusal(text: str, wire: dict[str, Any] | None = None, scheduler: str = "pbs") -> handoff.HandoffRefusal:
    plan = handoff.Plan(wire={**WIRE, **(wire or {})}, hb={}, template=text, access="mep", scheduler=scheduler)
    with pytest.raises(handoff.HandoffRefusal) as e:
        handoff._facts(plan)
    return e.value


# ---- 1. a decision on what only the endpoint knows is refused, by name -----------------------------------------------

@pytest.mark.parametrize("text, name", [
    (_branch("_GC.env.SMALL_SITE is defined", 1, 8), "_GC"),
    (_branch("_GC.env.SMALL_SITE is not none", 1, 8), "_GC"),
    (_branch("_GC.env.SMALL_SITE is string", 8, 1), "_GC"),
    (_branch("_GC.env.SITE | lower == 'big'", 8, 1), "_GC"),
    (_branch("(_GC.env.SITE ~ '') == 'big'", 8, 1), "_GC"),
    (_branch("(user_runtime.python_version | string).startswith('3.13')", 8, 1), "user_runtime"),
    (_branch("'svc' in (mapped_identity.local.uname | string)", 8, 1), "mapped_identity"),
    (_tmpl().replace("{{ max_blocks | default(1) }}", "{{ _GC.env.MAXB | string | int }}"), "_GC"),
    (_tmpl().replace("{{ max_blocks | default(1) }}", "{{ _GC.env.MAXB | trim | int(4) }}"), "_GC"),
    (_tmpl(provider="{% set n = _GC.env.NODES %}\n    nodes_per_block: {{ n }}\n"), "_GC"),
    (_tmpl(provider="{% set n %}{{ _GC.env.NODES }}{% endset %}\n    nodes_per_block: {{ n | length }}\n"), "_GC"),
    (_tmpl(provider="{% macro m() %}{{ parent_config.n }}{% endmacro %}\n    nodes_per_block: {{ m() | length }}\n"),
     "parent_config"),
    (_tmpl(provider="    nodes_per_block: {% filter length %}{{ _GC.env.N }}{% endfilter %}\n"), "_GC"),
], ids=["is_defined", "is_not_none", "is_string", "lower_eq", "concat_eq", "string_startswith", "in_string",
        "string_int", "trim_int", "set", "set_block", "macro", "filter_block"])
def test_1_a_template_that_decides_on_what_only_its_endpoint_knows_is_refused_naming_it(text, name):
    """Red on 8c61399: each rendered with the stand-in's guards bypassed — 1 node read where the endpoint may render 8,
    max_blocks 0, a stored value printed as a marker. Refused now, the name and its line said; never "its endpoint
    renders it the same way", which the endpoint would not."""
    r = _refusal(text)
    want = "client_runtime" if name == "user_runtime" else "template_unknown"   # its own reason since round 2
    assert r.reason == want and f"`{name}`" in r.notice and "line" in r.notice, r.notice
    assert "same way" not in r.notice, r.notice


@pytest.mark.slow
def test_1_printing_what_only_the_endpoint_knows_as_it_is_still_reads_every_other_figure():
    """A worker_init built from the endpoint's environment or the client's SDK version (Anvil's slices it) changes no
    figure: the template is read; a figure printed from it is unread."""
    text = _tmpl(provider='    worker_init: "source {{ _GC.env.HOME }}/env; pip install gce=='
                          '{{ user_runtime.globus_compute_sdk_version[1:-1] }}"\n')
    got = facts_of(text, WIRE)
    assert got["max_blocks"] == 1 and got["walltime"] == "01:00:00", got
    assert facts_of(_tmpl().replace("{{ max_blocks | default(1) }}", "{{ _GC['env']['MAXB'] }}"),
                    WIRE)["max_blocks"] == "unread"


@pytest.mark.slow
async def test_1_export_handoff_refuses_a_branch_on_the_endpoints_environment(tmp_path, monkeypatch):
    """Red on 8c61399 (probe p3 A): `_GC.env.TESTBED is defined` read 1 node per block; an endpoint without TESTBED
    renders 8, eight times the worst case the user was asked to approve."""
    from tests.test_batch_demo_findings import FACILITY_TEMPLATE
    from tests.test_handoff_phase2b import POLARIS_SCHEMA, _export, _mep_app

    text = FACILITY_TEMPLATE.replace("full_node | default(true, true)", "_GC.env.TESTBED is defined")
    app = await _mep_app(tmp_path, monkeypatch, template=text, schema=POLARIS_SCHEMA)
    ask = await _export(app, {"queue": "debug", "account": "hpcb", "walltime": "01:00:00", "max_blocks": 1})
    assert ask.phase == "refused" and ask.reason == "template_unknown" and "_GC" in (ask.notice or ""), ask


# ---- 2. a printed value that stands for a mapping, or a key, is unread -----------------------------------------------

@pytest.mark.slow
def test_2_a_mapping_or_a_key_only_the_endpoint_knows_leaves_its_figures_unread():
    """Red on 8c61399 (probe p5 a): `provider: {{ _GC.env.PROVIDER }}` read parsl's defaults (1 block of 1 node for
    20 min) where the endpoint's variable can hold a provider of 50 blocks of 10 nodes; a key printed from it could be
    max_blocks there."""
    whole = ("engine:\n  type: GlobusComputeEngine\n  job_status_kwargs:\n    max_idletime: 240\n"
             "  provider: {{ _GC.env.PROVIDER }}\n")
    key = _tmpl(provider="    {{ _GC.env.KEY }}: 50\n")
    for text in (whole, key):
        cfg = template_render.render(text, WIRE)
        assert [handoff.read(cfg, k, 1) for k in ("max_blocks", "nodes_per_block", "walltime")] == [handoff._UNSET] * 3
        assert _refusal(text).reason == "unbounded"     # its scheduler_options could be anything there too


# ---- 3. a render is bounded, cached and off the event loop -----------------------------------------------------------

def _in_thread(fn, *args, wait: float = 30.0):
    got: list[Any] = []

    def run():
        try:
            got.append(fn(*args))
        except BaseException as e:  # noqa: BLE001 - handed back to the test
            got.append(e)

    t = threading.Thread(target=run, daemon=True)
    t.start()
    t.join(wait)
    assert got, f"still rendering after {wait} s"
    return got[0]


@pytest.mark.slow
def test_3_a_render_that_runs_too_long_is_refused_naming_the_bound(monkeypatch):
    """Red on 8c61399 (probe p2): nested range() loops rendered on, unbounded (still running after 15 s)."""
    monkeypatch.setattr(template_render, "RENDER_TIMEOUT_S", 1.0)
    text = "{% for i in range(100000) %}{% for j in range(100000) %}{% endfor %}{% endfor %}x: 1\n"
    t0 = time.monotonic()
    got = _in_thread(template_render.render, text, {})
    assert isinstance(got, template_render.TemplateUnread) and "more than 1 s" in str(got), got
    assert time.monotonic() - t0 < 10


@pytest.mark.slow
def test_3_a_render_that_takes_too_much_memory_is_refused_naming_the_bound():
    """Red on 8c61399 (probe p2): `'a' * 400000000` rendered 400 MB in hpc-bridge's own process."""
    got = _in_thread(template_render.render, "{% set s = 'a' * 400000000 %}x: 1\n", {})
    assert isinstance(got, template_render.TemplateUnread), got
    assert f"more than {template_render.RENDER_MEMORY_MB} MB" in str(got), got


@pytest.mark.slow
def test_3_a_config_too_large_to_be_a_real_one_is_refused():
    got = _in_thread(template_render.render, "x: {{ 'a' * 2000000 }}\n", {})
    assert isinstance(got, template_render.TemplateUnread) and "KB of config" in str(got), got


def test_3_the_same_template_and_config_are_rendered_once(monkeypatch):
    """Red on 8c61399: every call rendered again (the notices read the template on each one)."""
    import subprocess

    started: list[Any] = []
    real = subprocess.Popen

    def popen(*a, **kw):
        started.append(a)
        return real(*a, **kw)

    monkeypatch.setattr(template_render.subprocess, "Popen", popen)
    template_render._rendered.cache_clear()
    text = _tmpl(top="# rendered once\n")
    assert template_render.render(text, WIRE) == template_render.render(text, dict(WIRE))
    assert len(started) == 1, started


@pytest.mark.slow
async def test_3_export_handoff_and_open_campaign_render_off_the_event_loop(tmp_path, monkeypatch):
    """Red on 8c61399: the render ran on the event loop's thread, holding every other call while it ran. (A render the
    cache already holds starts no process; one that starts a process does it off the loop.)"""
    from tests.test_campaign_phase3b import _open, _polaris
    from tests.test_handoff_phase2b import LOAM_UEC, POLARIS_SCHEMA, POLARIS_TEMPLATE, _export, _mep_app

    threads: list[bool] = []
    real = template_render._child

    def child(request: str) -> str:
        threads.append(threading.current_thread() is threading.main_thread())
        return real(request)

    template_render._rendered.cache_clear()
    monkeypatch.setattr(template_render, "_child", child)
    app = await _mep_app(tmp_path, monkeypatch, template=POLARIS_TEMPLATE, schema=POLARIS_SCHEMA)
    ask = await _export(app, LOAM_UEC)
    assert ask.phase == "needs_confirmation", ask
    app2 = await _polaris(tmp_path / "c", monkeypatch)
    ask2 = await _open(app2)
    assert ask2.phase == "needs_confirmation", ask2
    assert threads and not any(threads), threads


# ---- 4. an empty min_blocks is refused, never a crash ----------------------------------------------------------------

@pytest.mark.slow
@pytest.mark.parametrize("value", ["", " ~", " null"], ids=["empty", "tilde", "null"])
async def test_4_a_min_blocks_the_template_leaves_empty_is_refused(tmp_path, monkeypatch, value):
    """Red on 8c61399 (probe p3 C): `min_blocks:` with no value passed the build's checks, then int(None) crashed the
    terms (TypeError)."""
    from tests.test_batch_demo_findings import FACILITY_TEMPLATE
    from tests.test_handoff_phase2b import POLARIS_SCHEMA, _export, _mep_app

    text = FACILITY_TEMPLATE.replace("min_blocks: {{ min_blocks|default(0) }}", f"min_blocks:{value}")
    app = await _mep_app(tmp_path, monkeypatch, template=text, schema=POLARIS_SCHEMA)
    ask = await _export(app, {"queue": "debug", "account": "hpcb", "walltime": "01:00:00", "max_blocks": 1})
    assert ask.phase == "refused" and ask.reason == "unbounded" and "min_blocks" in (ask.notice or ""), ask


# ---- 5. a pending canary on disk is listed and collected with the figures approved -----------------------------------

@pytest.mark.slow
async def test_5_a_restarted_server_lists_and_collects_a_canary_whose_template_no_longer_renders(tmp_path):
    """Red on 8c61399: the restarted server re-read the figures from the template; where it no longer rendered the
    canary (out, and able to start a billed block) dropped out of the listing and the collect fell through to a new
    build. The figures approved are kept with it on disk, so it is listed and collected as approved."""
    from tests.test_handoff_phase2b import _export, _sent, _ssh_app, _yes
    from tests.test_handoff_phase2b_r1 import SSH_UEC

    app = _ssh_app(tmp_path)
    app.runners.pending = True
    _ask, out = await _yes(app, SSH_UEC)
    assert out.phase == "validating" and out.task_id, out
    fresh = _ssh_app(tmp_path, block=app.runners.block)
    fresh.runners = app.runners
    fresh.runner_factory = app.runners
    fresh.meta.template = "{% include 'site.yaml' %}\n"          # the facility's template changed meanwhile
    again = await _export(fresh, SSH_UEC, confirm_spend=True)
    assert again.phase == "validating" and again.task_id == out.task_id, again
    assert out.task_id in [lv.ref.task_id for lv in handoff.live(fresh)]
    app.runners.run_pending()
    done = await _export(fresh, SSH_UEC)
    assert done.phase == "exported" and done.record.validation.task_id == out.task_id, done
    assert done.record.terms.max_blocks == out.terms.max_blocks and len(_sent(app)) == 1


# ---- 6. capped facility text; the rendered accelerators ---------------------------------------------------------------

def test_6_facility_text_quoted_in_a_refusal_is_capped():
    """Red on 8c61399: Jinja's own message carried the template's whole undefined name into the notice."""
    r = _refusal(_tmpl(provider=f"    select_options: {{{{ {'x' * 5000} }}}}\n"))
    assert r.reason == "template_unknown" and len(r.notice) < 800, len(r.notice)


def test_6_the_accelerators_the_terms_say_are_the_ones_the_template_renders():
    """Red on 8c61399: the terms took the accelerators sent (2), where the template renders its own (4)."""
    plan = handoff.Plan(wire={**WIRE, "available_accelerators": 2}, hb={}, access="mep", scheduler="pbs",
                        template=_tmpl(engine="  available_accelerators: 4\n"))
    handoff._facts(plan)
    assert plan.facts["available_accelerators"] == 4


# ---- 7. the facility endpoint's idle window, and the keys it renders --------------------------------------------------

_BY_QUEUE = ("engine:\n  type: GlobusComputeEngine\n  job_status_kwargs:\n"
             "{% if queue == '\"debug\"' %}\n    max_idletime: 60\n{% else %}\n    max_idletime: 900\n{% endif %}\n"
             "  provider:\n    type: PBSProProvider\n    queue: {{ queue }}\n")


@pytest.mark.slow
async def test_7_the_session_meters_idle_window_is_what_the_template_renders_for_the_config_sent():
    """Red on 8c61399 (probe p6): the window was the template's first `max_idletime:` line — 60 s — where it renders
    900 s for the queue sent: the meter presumed the block released 14 minutes early."""
    from hpc_bridge.context import AppCtx, _idle_release_s
    from hpc_bridge.facility.mep import MEPFacility
    from hpc_bridge.profile import Profile
    from hpc_bridge.warmth import _shape_runtime

    class _Client:
        def get_endpoint_metadata(self, eid):
            return {"user_config_template": _BY_QUEUE, "endpoint_version": "4.18.0"}

    fac = MEPFacility(endpoint_id="mep-eid", name="m", user_opts={}, client_factory=_Client, scheduler="pbs")
    await fac.load_template()
    app = AppCtx(facility=fac, profile=Profile())
    _shape_runtime(app, "compute").user_endpoint_config = {"compute": True, "partition": "prod", "account": "a"}
    fac.key_map = {"partition": "queue"}
    assert _idle_release_s(app) == 900
    _shape_runtime(app, "compute").user_endpoint_config = {"compute": True, "partition": "debug", "account": "a"}
    assert _idle_release_s(app) == 60


def test_7_the_size_keys_a_facility_takes_are_the_names_its_template_looks_up():
    """Red on 8c61399: `{{ exclusive` matched inside a Jinja comment, and a key used in `{% if %}` did not count."""
    from hpc_bridge import resources
    from hpc_bridge.facility.mep import MEPFacility

    fac = MEPFacility(endpoint_id="mep-eid", name="m", user_opts={})
    fac.template_text = "{# exclusive: {{ exclusive }} #}\nengine: {}\n"
    assert fac.renders(resources.WHOLE) is False
    fac.template_text = "engine:\n  provider:\n{% if exclusive %}\n    exclusive: true\n{% endif %}\n"
    assert fac.renders(resources.WHOLE) is True
    fac.template_text = "{% if %}\n"
    assert fac.renders(resources.WHOLE) is False


# ---- 8. a literal scheduler directive that sets the walltime or node count -------------------------------------------

@pytest.mark.slow
@pytest.mark.parametrize("options, scheduler", [
    ("#PBS -l walltime=24:00:00", "pbs"), ("#PBS -l select=8:ncpus=64", "pbs"), ("#SBATCH --nodes=8", "slurm"),
    ("#SBATCH -t 2-00:00:00", "slurm")], ids=["pbs_walltime", "pbs_select", "slurm_nodes", "slurm_t"])
def test_8_a_scheduler_directive_that_sets_the_walltime_or_node_count_is_refused_naming_it(options, scheduler):
    """Red on 8c61399 (probe p5 c): `#PBS -l walltime=24:00:00` was read as the provider's 01:00:00 — the scheduler
    takes the later directive, a 24 h block."""
    r = _refusal(_tmpl(provider=f'    scheduler_options: "{options}"\n'), scheduler=scheduler)
    assert r.reason == "unbounded" and options.split()[-1].split("=")[0] in r.notice, r.notice
    assert facts_of(_tmpl(provider='    scheduler_options: "#PBS -l filesystems=home"\n'), WIRE)["max_blocks"] == 1


@pytest.mark.slow
async def test_8_a_campaign_pool_refuses_a_template_directive_that_sets_the_walltime(tmp_path, monkeypatch):
    from tests.test_campaign_phase3b import REAL_TEMPLATE, _open, _polaris

    line = next(ln for ln in REAL_TEMPLATE.splitlines(keepends=True) if "scheduler_options" in ln)
    app = await _polaris(tmp_path, monkeypatch, template=REAL_TEMPLATE.replace(
        line, '    scheduler_options: "#PBS -l walltime=24:00:00"\n'))
    ask = await _open(app)
    assert ask.phase == "refused" and ask.reason == "unbounded" and "walltime" in (ask.notice or ""), ask


_ = (asyncio, json)
