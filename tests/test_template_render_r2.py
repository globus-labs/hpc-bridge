"""The template render, fix round 2: the user's decision on `user_runtime`, and a round-2 review of 0ff4260. Each test
that pins a change is red on 0ff4260 for the reason its docstring names, and green after.

A. `user_runtime` is not the endpoint's: the SDK builds it on the submitting machine and sends it with each batch.
   Where hpc-bridge itself submits (the session, a campaign), the template is rendered with exactly what its SDK sends
   (`template_render.client_runtime`), so the live Delta, Anvil and stock 4.18 templates render as their endpoints
   render them. A handoff is submitted by a consumer from its own runtime: there it stays unread, and a template that
   decides on it is refused in words of its own (`client_runtime`). Every other endpoint name stays as strict as before.
B1. A `{% block %}` printed a value only the endpoint knows as a marker, and `self.<block>()` read it back.
B2. A block's slice was decided from the names the template looks up; it is decided from what the template renders.
SF4. A template's own scheduler directives are checked against the allow-list a caller's are.
SF5. A render child whose server died spun on; it ends itself (RLIMIT_CPU).
SF7. The refusal for a template that decides on the endpoint's environment or the user's identity names its cause and
     the way on.
N8–N14. A literal Python cannot read; renders left on the event loop; failures kept for the server's life; facility text
     quoted uncapped; the idle-window words; memory counted over the child's own children.
"""
from __future__ import annotations

import dataclasses
import json
import os
import platform
import subprocess
import sys
import textwrap
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from hpc_bridge import handoff, template_render
from tests.test_template_render import WIRE, _tmpl, facts_of
from tests.test_template_render_r1 import _branch, _refusal

LIVE = Path(__file__).parent / "mep_fixtures" / "live-2026-12-05"
SLURM_WIRE = {"account": "acct", "partition": "shared", "walltime": "01:00:00"}
POLARIS_WIRE = {"queue": "debug", "account": "acct", "walltime": "01:00:00"}


def _live(name: str) -> str:
    return (LIVE / f"{name}.yaml.j2").read_text()


def _schema(name: str) -> dict[str, Any]:
    return json.loads((LIVE / f"{name}.schema.json").read_text())


def _rt() -> dict[str, Any]:
    return template_render.client_runtime()


class EndpointDeprecatedVar:
    """globus-compute-endpoint 4.15–4.18's DeprecatedTemplateVar (endpoint/config/utils.py), as it behaves: what the
    endpoint passes as the BARE `user_runtime`, `parent_config` and `mapped_identity` (its warning, a log line, left
    out: `warn` does nothing). Kept here, apart from hpc-bridge's own copy, so the reference render does not lean on
    the code it checks."""

    def __init__(self, name: str, data: Any) -> None:
        self.name, self.data = name, data

    def warn(self) -> None:
        pass

    def __getattr__(self, key: str) -> Any:
        d, val = self.data, None
        if d:
            try:
                val = d[key]
            except TypeError:
                val = getattr(d, key)
        return val

    def __bool__(self) -> bool:
        return bool(self.data)

    def __str__(self) -> str:
        return str(self.data)


def _endpoint(text: str, wire: dict[str, Any], runtime: dict[str, Any], version: str = "4.18.0") -> dict[str, Any]:
    """What globus-compute-endpoint renders (endpoint/config/utils.py, render_config_user_template) for `wire`, sent
    with `runtime`: every string JSON-quoted; from 4.14 `_GC` (its `user_runtime` the runtime, as a mapping; its `env`
    from 4.16) and the bare names as DeprecatedTemplateVar (fix round 3: the helper had passed the bare `user_runtime`
    as a plain dict); before 4.14 the bare `user_runtime` a mapping and no `_GC` (CHANGELOG v4.14.0)."""
    import jinja2
    import yaml
    from jinja2.sandbox import SandboxedEnvironment

    env = SandboxedEnvironment(undefined=jinja2.StrictUndefined)
    env.filters["shell_escape"] = template_render._shell_escape
    rt = template_render._quoted(runtime)
    release = tuple(int(p) for p in version.split(".")[:2])
    if release < (4, 14):
        out = env.from_string(text).render(**template_render._quoted(wire), user_runtime=rt, parent_config={},
                                           mapped_identity={})
    else:
        gc = {"parent_config": {}, "mapped_identity": {}, "user_runtime": rt} | ({"env": {}} if release >= (4, 16)
                                                                                 else {})
        out = env.from_string(text).render(**template_render._quoted(wire), _GC=gc,
                                           user_runtime=EndpointDeprecatedVar("user_runtime", rt),
                                           parent_config=EndpointDeprecatedVar("parent_config", {}),
                                           mapped_identity=EndpointDeprecatedVar("mapped_identity", {}))
    return yaml.safe_load(out) or {}


# the endpoint version each live fixture was read from (its line-1 header)
VERSION = {"ncsa-delta": "4.19.0", "anvil": "4.16.0", "stock-4.18": "4.18.0", "alcf-polaris": "4.9.0",
           "globus-cluster": "4.15.0"}


def _main_thread_renders(monkeypatch) -> list[bool]:
    """Every render that starts a process from now on: True where it ran on the event loop's (main) thread."""
    seen: list[bool] = []
    real = template_render._child

    def child(request: str, *a: Any) -> str:
        seen.append(threading.current_thread() is threading.main_thread())
        return real(request, *a)

    monkeypatch.setattr(template_render, "_child", child)
    return seen


# ---- A. the client's runtime -----------------------------------------------------------------------------------------

def test_a_the_runtime_rendered_with_is_what_the_sdk_sends_computed_once():
    """Red on 0ff4260: there was no runtime; every use of `user_runtime` other than a print was refused."""
    from globus_compute_sdk.sdk.batch import create_user_runtime

    rt = template_render.client_runtime()
    assert rt == json.loads(json.dumps(dataclasses.asdict(create_user_runtime())))
    assert template_render.client_runtime() is rt


@pytest.mark.parametrize("name, wire", [
    ("ncsa-delta", SLURM_WIRE), ("anvil", SLURM_WIRE), ("stock-4.18", {}), ("alcf-polaris", POLARIS_WIRE),
    ("globus-cluster", SLURM_WIRE)])
def test_a_where_hpc_bridge_submits_a_live_template_renders_as_its_endpoint_renders_it(name, wire):
    """Red on 0ff4260: Delta (line 57, `{% if _GC.user_runtime is defined %}`), Anvil (line 8, `{% set major, minor,
    micro = user_runtime.python.version_tuple %}`) and the stock 4.18 template were refused outright."""
    v = VERSION[name]   # round 3: the bare `user_runtime` is passed as the endpoint's version passes it
    assert template_render.render(_live(name), wire, runtime=_rt(), endpoint_version=v) == _endpoint(
        _live(name), wire, _rt(), v)


@pytest.mark.parametrize("name", ["ncsa-delta", "anvil", "stock-4.18"])
def test_a_the_idle_exit_the_notices_read_comes_from_delta_anvil_and_the_stock_template(name):
    """Red on 0ff4260: none of the three rendered, so the notices said nothing fixes their user endpoint's idle exit
    (each sets idle_heartbeats_soft: 10 at the engine's 30 s)."""
    assert handoff.uep_exit_of(_live(name), {}, runtime=_rt(), endpoint_version=VERSION[name]) == (10, 30.0, 360)


@pytest.mark.slow
async def test_a_a_facility_session_reads_delta_s_idle_exit(tmp_path, monkeypatch):
    from hpc_bridge.notices.phrases import _uep_exit_s
    from tests.test_handoff_phase2b import MEP_UUID, _mep_app
    from tests.test_resource_review_r2 import _seed

    entry = _seed("ncsa-delta.yaml", "delta").model_copy(update={"compute_mep_uuid": MEP_UUID})
    app = await _mep_app(tmp_path, monkeypatch, template=_live("ncsa-delta"), schema=_schema("ncsa-delta"), entry=entry)
    assert _uep_exit_s(app) == 360


@pytest.mark.slow
@pytest.mark.parametrize("name, phase, reason", [
    ("ncsa-delta", "refused", "not_rendered"), ("anvil", "needs_confirmation", "envelope_needed"),
    ("stock-4.18", "refused", "not_rendered")])
async def test_a_a_campaign_on_delta_anvil_or_the_stock_template_is_never_refused_for_the_clients_runtime(
        tmp_path, monkeypatch, name, phase, reason):
    """Red on 0ff4260: open_campaign answered `unbounded`, naming `_GC` or `user_runtime`, where the endpoint renders
    each template with the runtime hpc-bridge's own SDK sends. Now Anvil's pool is offered, and Delta's and the stock
    template's are refused for what they fix (a single block), named."""
    from tests.test_campaign_phase3b import _open, _polaris
    from tests.test_handoff_phase2b import MEP_UUID
    from tests.test_resource_review_r2 import _seed

    seeds = {"ncsa-delta": ("ncsa-delta.yaml", "delta"), "anvil": ("anvil.yaml", "anvil")}
    entry = (_seed(*seeds[name]).model_copy(update={"compute_mep_uuid": MEP_UUID}) if name in seeds else None)
    app = await _polaris(tmp_path, monkeypatch, template=_live(name), schema=_schema(name), entry=entry)
    ask = await _open(app)
    words = ask.notice or ""
    assert "user_runtime" not in words and "`_GC`" not in words, ask
    assert (ask.phase, ask.reason) == (phase, reason), ask
    if phase == "refused":
        assert "max_blocks as 1" in words, words


@pytest.mark.parametrize("name, wire, scheduler, line", [
    ("ncsa-delta", SLURM_WIRE, "slurm", 57), ("anvil", SLURM_WIRE, "slurm", 8), ("stock-4.18", {}, "slurm", 39)])
def test_a_a_handoff_on_a_template_that_decides_on_the_clients_runtime_is_refused_in_words_of_its_own(
        name, wire, scheduler, line):
    """Red on 0ff4260: the refusal was `template_unknown`, "does not render for this config … a value only the
    facility's endpoint knows", with no way on — neither is true of the client's runtime, which a consumer sends."""
    r = _refusal(_live(name), wire, scheduler=scheduler)
    assert r.reason == "client_runtime", r
    words = r.notice
    assert f"`user_runtime` (line {line})" in words, words
    assert "Python, Globus Compute SDK and platform" in words and "nothing was sent or asked" in words, words
    assert "run_shell" in words and "open_campaign" in words, words
    for never in ("its endpoint would refuse", "send "):
        assert never not in words, (never, words)


def test_a_polaris_and_globus_cluster_read_as_before():
    """Neither template uses the runtime: the figures a handoff reads are the same as on 0ff4260 (a pin)."""
    polaris = facts_of(_live("alcf-polaris"), POLARIS_WIRE, scheduler="pbs")
    assert (polaris["max_blocks"], polaris["min_blocks"], polaris["walltime"], polaris["max_idletime_s"],
            polaris["uep_exit"]) == (1, 0, "01:00:00", 240, (10, 30.0, 360)), polaris
    cluster = facts_of(_live("globus-cluster"), SLURM_WIRE, scheduler="slurm")
    assert (cluster["max_blocks"], cluster["min_blocks"], cluster["walltime"], cluster["max_idletime_s"],
            cluster["uep_exit"]) == (1, 0, "01:00:00", 600, None), cluster


@pytest.mark.parametrize("strict", [True, False], ids=["strict", "lenient"])
@pytest.mark.parametrize("text, name", [
    (_branch("_GC.env is defined", 64, 1), "_GC"),
    ("{% set g = _GC %}\n" + _tmpl(), "_GC"),
    ("{% set k = 'env' %}\n" + _tmpl(provider="    nodes_per_block: {{ _GC[k] }}\n"), "_GC"),
    (_tmpl(provider="    nodes_per_block: {{ _GC.get('env') }}\n"), "_GC"),
    ("{% for k in _GC %}{% endfor %}\n" + _tmpl(), "_GC"),
    (_tmpl(provider="    nodes_per_block: {{ (_GC | attr('env')).N }}\n"), "_GC"),
    (_branch("parent_config.display_name is defined", 8, 1), "parent_config"),
    (_branch("mapped_identity.local is defined", 8, 1), "mapped_identity"),
], ids=["env_is_defined", "set_alias", "computed_key", "get", "for", "attr", "parent_config", "mapped_identity"])
def test_a_with_the_runtime_given_every_other_endpoint_name_is_as_strict_as_before(text, name, strict):
    """Red on 0ff4260 (no runtime could be given). With it given, `_GC` is never handed over as a mapping that holds
    only the runtime: `{% if _GC.env is defined %}` would then pick the branch an endpoint without that variable takes."""
    with pytest.raises(template_render.TemplateUnread) as e:
        template_render.render(text, WIRE, strict=strict, runtime=_rt())
    assert f"`{name}`" in str(e.value) and "line" in str(e.value), e.value


@pytest.mark.slow
def test_a_with_the_runtime_given_the_template_may_decide_on_it_and_the_rest_stays_marked():
    """Red on 0ff4260: each was refused."""
    major = _rt()["python"]["version_tuple"][0]
    for text in ("{% set _rt = _GC.user_runtime %}\n" + _branch(f"_rt.python.version_tuple[0] == {major}", 4, 1),
                 _branch(f"_GC['user_runtime'].python.version_tuple[0] == {major}", 4, 1),
                 _branch("user_runtime.globus_compute_sdk_version | length > 2", 4, 1)):
        assert handoff.read(template_render.render(text, WIRE, runtime=_rt(), endpoint_version="4.18.0"),
                            "nodes_per_block", 1) == 4, text
    printed = _tmpl().replace("{{ max_blocks | default(1) }}", "{{ _GC.env.MAXB }}")
    assert handoff.read(template_render.render(printed, WIRE, runtime=_rt()), "max_blocks", 1) is handoff._UNSET


@pytest.mark.slow
async def test_a_what_the_session_reads_ahead_is_what_it_reads_later(tmp_path, monkeypatch):
    """Red on 0ff4260: the question's notice read the idle window on the event loop, a render the warm-up had not made.
    Now connect and the bring-up render ahead, off the loop, exactly what the terms and the meter read afterwards."""
    from hpc_bridge import server
    from tests.test_handoff_phase2b import POLARIS_SCHEMA, POLARIS_TEMPLATE, _mep_app

    template_render._rendered.cache_clear()
    seen = _main_thread_renders(monkeypatch)
    app = await _mep_app(tmp_path, monkeypatch, template=POLARIS_TEMPLATE, schema=POLARIS_SCHEMA)
    res = await server._ensure_endpoint_up(app, shape="compute", account="hpcb")
    assert res.status == "needs_confirmation", res
    assert seen and not any(seen), seen


@pytest.mark.slow
async def test_a_the_clients_host_name_is_never_quoted(tmp_path, monkeypatch):
    """A campaign's refusal quotes the value a template fixes; one printed from the runtime would carry this machine's
    name (the runtime is never put in a notice or a record)."""
    from tests.test_campaign_phase3b import REAL_TEMPLATE, _open, _polaris

    node = platform.node()
    if len(node) < 3:
        pytest.skip("no host name to look for")
    line = next(ln for ln in REAL_TEMPLATE.splitlines(keepends=True) if ln.strip().startswith("walltime:"))
    app = await _polaris(tmp_path, monkeypatch, template=REAL_TEMPLATE.replace(
        line, "    walltime: {{ user_runtime.platform.node }}\n"))
    ask = await _open(app)
    assert ask.phase == "refused" and node not in (ask.notice or ""), ask


# ---- B1. a block read back through self ------------------------------------------------------------------------------

_BLOCK = ("# {% block b %}{{ _GC.env.N }}{% endblock %}\n"
          + _tmpl().replace("{{ max_blocks | default(1) }}", "{{ [self.b() | int, 1] | max }}"))


@pytest.mark.slow
@pytest.mark.parametrize("given", [False, True], ids=["handoff", "session"])
def test_b1_a_block_read_back_through_self_is_refused(given):
    """Red on 0ff4260 (probe P1, "block+self"): the block's print became a marker, `self.b()` read it back and the
    template decided on it — `max_blocks` 1 here, where an endpoint with N=100 renders 100."""
    kw: dict[str, Any] = {"runtime": _rt()} if given else {}
    with pytest.raises(template_render.TemplateUnread) as e:
        template_render.render(_BLOCK, WIRE, **kw)
    assert "`_GC`" in str(e.value), e.value
    runtime_block = "# {% block b %}{{ user_runtime.python_version }}{% endblock %}\n" + _tmpl()
    assert _refusal(runtime_block).reason == "client_runtime"


# ---- B2. a block's slice, from what the template renders --------------------------------------------------------------

def _sized(template: str, uec: dict[str, Any]):
    from hpc_bridge.facility.mep import MEPFacility
    from hpc_bridge.models import PartitionShape

    fac = MEPFacility(endpoint_id="e", name="m", user_opts={}, scheduler="slurm")
    fac.template_text = template
    fac.partitions = (PartitionShape(name="shared", kind="per_core", cores=128, memory_gb=256, mem_per_core_mb=2000),)
    return fac.block_size(uec)


_SLURM_HEAD = "engine:\n  provider:\n    type: SlurmProvider\n    partition: {{ partition }}\n"
_SLICE = {"compute": True, "partition": "shared", "cores_per_node": 4, "exclusive": False}


def test_b2_a_template_that_names_exclusive_but_renders_the_whole_node_is_costed_as_one():
    """Red on 0ff4260 (probe P5b): the template looks `exclusive` up and still renders `exclusive: true`; a 4-core slice
    was costed where the block holds all 128 cores."""
    fixes = (_SLURM_HEAD + "    cores_per_node: {{ cores_per_node | default(1) }}\n"
             "{% if exclusive is defined and not exclusive %}\n    # this site bills whole nodes\n{% endif %}"
             "    exclusive: true\n")
    assert _sized(fixes, _SLICE).whole_node is True


@pytest.mark.slow
def test_b2_the_slice_and_its_cores_are_the_ones_the_template_renders():
    takes = _SLURM_HEAD + "    cores_per_node: {{ cores_per_node }}\n    exclusive: {{ exclusive }}\n"
    got = _sized(takes, _SLICE)
    assert got.whole_node is False and got.cores == 4, got
    own_cores = _SLURM_HEAD + "    cores_per_node: 32\n    exclusive: {{ exclusive }}\n"
    assert _sized(own_cores, _SLICE).cores == 32
    for unread in (_SLURM_HEAD + "    cores_per_node: 4\n    exclusive: {{ _GC.env.EXCLUSIVE }}\n",
                   _SLURM_HEAD + "    cores_per_node: 4\n    exclusive: {{ exclusive }}\n    x: {{ not_sent }}\n"):
        assert _sized(unread, _SLICE).whole_node is not False, unread


@pytest.mark.slow
async def test_b2_a_handoffs_block_size_is_read_with_no_client_runtime_and_off_the_loop(tmp_path, monkeypatch):
    """Red before this fix (the block size now renders): the handoff's terms read the block's size with hpc-bridge's
    own client runtime — the consumer submits from its own — and on the event loop's thread."""
    from tests.test_handoff_phase2b import LOAM_UEC, POLARIS_SCHEMA, POLARIS_TEMPLATE, _export, _mep_app

    app = await _mep_app(tmp_path, monkeypatch, template=POLARIS_TEMPLATE, schema=POLARIS_SCHEMA)
    template_render._rendered.cache_clear()
    main = _main_thread_renders(monkeypatch)
    runtimes: list[Any] = []
    real = template_render.render

    def spy(text: str, wire: dict[str, Any], **kw: Any) -> dict[str, Any]:
        runtimes.append(kw.get("runtime"))
        return real(text, wire, **kw)

    monkeypatch.setattr(template_render, "render", spy)
    ask = await _export(app, LOAM_UEC)
    assert ask.phase == "needs_confirmation", ask
    assert runtimes and all(r is None for r in runtimes), runtimes
    assert main and not any(main), main


# ---- SF4. a template's own scheduler directives -----------------------------------------------------------------------

@pytest.mark.parametrize("options, scheduler", [
    ("#SBATCH -t01:00:00", "slurm"), ("#SBATCH -N4", "slurm"), ("#SBATCH --ntasks=512", "slurm"),
    ("#SBATCH -n 512", "slurm"), ("#SBATCH --exclusive", "slurm"), ("#SBATCH --gpus-per-node=4", "slurm"),
    ("#SBATCH --mem=0", "slurm"), ("#SBATCH --job-name=x -t 3:00:00", "slurm"), ("#sbatch -t 1:00:00", "slurm"),
    ("#PBS -l WALLTIME=06:00:00", "pbs"), ("#PBS -lwalltime=06:00:00", "pbs"), ("#PBS -l place=excl", "pbs"),
    ("#PBS -l filesystems=home:eagle,walltime=6:00:00", "pbs")])
def test_sf4_a_template_directive_the_allow_list_does_not_take_is_refused_naming_its_line(options, scheduler):
    """Red on 0ff4260 (probe P4): `size_directive` missed attached values, `--ntasks`/`-n`, a second directive on one
    line, PBS in upper case, and the directives that move the bill (`--exclusive`, `--gpus-per-node`, `--mem=0`,
    `place=excl`)."""
    r = _refusal(_tmpl(provider=f'    scheduler_options: "{options}"\n'), scheduler=scheduler)
    assert r.reason == "unbounded" and options in r.notice, r.notice


@pytest.mark.parametrize("options, scheduler", [
    ("#PBS -l filesystems=home", "pbs"), ("# nodes=4 walltime=1:00:00 (a note)", "slurm"),
    ("##SBATCH --time=9:00:00", "slurm"), ("#SBATCH --job-name=my-t-job", "slurm")])
def test_sf4_a_comment_or_an_allowed_directive_moves_no_figure(options, scheduler):
    """Red on 0ff4260 for the comments: `nodes=` and `--time` in a comment the scheduler never reads were refused."""
    assert facts_of(_tmpl(provider=f'    scheduler_options: "{options}"\n'), WIRE, scheduler=scheduler)["max_blocks"] == 1


def test_sf4_a_directive_the_config_sends_itself_is_counted_by_the_terms_not_refused():
    """A line the config sends (hpc-bridge's own `--gpus-per-node`, a registry default) is in what the terms size the
    block from; only what the template adds is the template's."""
    text = _tmpl(provider="    scheduler_options: {{ scheduler_options | default() }}\n")
    plan = handoff.Plan(wire={**WIRE, "scheduler_options": "#SBATCH --gpus-per-node=1"}, hb={}, template=text,
                        access="mep", scheduler="slurm")
    handoff._facts(plan)
    assert plan.facts["max_blocks"] == 1


@pytest.mark.parametrize("name, wire, scheduler", [
    ("ncsa-delta", SLURM_WIRE, "slurm"), ("anvil", SLURM_WIRE, "slurm"), ("alcf-polaris", POLARIS_WIRE, "pbs"),
    ("globus-cluster", SLURM_WIRE, "slurm")])
def test_sf4_no_live_template_s_own_default_is_refused(name, wire, scheduler):
    cfg = template_render.render(_live(name), wire, runtime=_rt(), endpoint_version=VERSION[name])
    assert handoff.template_directive(cfg, wire, scheduler) is None


# ---- SF5. an orphaned render child ends itself -----------------------------------------------------------------------

@pytest.mark.slow
@pytest.mark.skipif(sys.platform == "win32", reason="RLIMIT_CPU is POSIX's")
def test_sf5_a_render_child_whose_server_died_ends_by_itself():
    """Red on 0ff4260 (probe P2a): the server SIGKILLed, its render child spun on past the bound, polled by no one."""
    import psutil

    src = str(Path(template_render.__file__).resolve().parents[1])
    # The server's own clock stands still, so it never kills its render child at its bound: only this test's kill of
    # the server ends it, and only the child's own CPU limit (3 s, from the 2 s bound) then ends the child. With the
    # server's clock running, a loaded machine let the server's 1 s bound end the child (or the server, with no child
    # left to find) before this test had found it (2026-12-08). The waits below are ceilings, never the pace.
    code = textwrap.dedent("""
        import time, types
        from hpc_bridge import template_render as t
        t.RENDER_TIMEOUT_S = 2.0
        t.time = types.SimpleNamespace(**{**vars(time), "monotonic": lambda: 0.0})
        t.render("{% for i in range(100000) %}{% for j in range(100000) %}{% endfor %}{% endfor %}x: 1\\n", {})
    """)
    parent = subprocess.Popen([sys.executable, "-c", code], env={**os.environ, "PYTHONPATH": src})
    child = None
    try:
        deadline = time.monotonic() + 120
        while child is None and time.monotonic() < deadline and parent.poll() is None:
            try:
                kids = psutil.Process(parent.pid).children()
            except RuntimeError:   # macOS: the process table changed under psutil's read of it (template_render._resident)
                kids = []
            child = kids[0] if kids else None
            time.sleep(0.05)
        assert child is not None, "no render child started"
        parent.kill()
        parent.wait()
        ended = False
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            try:
                ended = not child.is_running() or child.status() == psutil.STATUS_ZOMBIE
            except psutil.NoSuchProcess:   # gone between the two looks
                ended = True
            if ended:
                break
            time.sleep(0.1)
        assert ended, "the orphaned render child is still running"
    finally:
        parent.kill()
        if child is not None and child.is_running():
            try:
                child.kill()
            except psutil.NoSuchProcess:   # it ended between the look and the kill (CI, 2026-12-20): what we wanted
                pass


# ---- SF7. the endpoint's environment or the user's identity ------------------------------------------------------------

def test_sf7_a_handoff_on_a_template_that_decides_on_the_endpoints_environment_names_the_cause_and_the_way_on():
    """Red on 0ff4260: "does not render for this config", which is not why, and no way on."""
    r = _refusal(_branch("_GC.env.SMALL_SITE is defined", 1, 8))
    words = r.notice
    assert r.reason == "template_unknown" and "`_GC` (line" in words, words
    assert "environment" in words and "run_shell" in words, words


# ---- N8–N14 -------------------------------------------------------------------------------------------------------------

def test_n8_a_literal_python_will_not_read_is_unread_never_an_internal_error():
    """Red on 0ff4260 (probe P2c): a 5000-digit literal raised a bare ValueError out of names()."""
    big = _tmpl().replace("{{ max_blocks | default(1) }}", "{{ 1" + "0" * 5000 + " }}")
    with pytest.raises(template_render.TemplateUnread):
        template_render.names(big)
    assert _refusal(big).reason == "template_unknown"


@pytest.mark.slow
async def test_n9_listing_a_canary_kept_by_an_earlier_version_renders_nothing(tmp_path, monkeypatch):
    """Red on 0ff4260 (probe P3): `live()`, which a stop and status call on the event loop, rendered an earlier
    version's pending canary to list it."""
    from tests.test_handoff_phase2b import _ssh_app, _yes
    from tests.test_handoff_phase2b_r1 import SSH_UEC

    app = _ssh_app(tmp_path)
    app.runners.pending = True
    _ask, out = await _yes(app, SSH_UEC)
    assert out.phase == "validating" and out.task_id, out
    for p in handoff.handoffs_dir().glob("pending-*.json"):
        raw = json.loads(p.read_text())
        raw.pop("facts")
        p.write_text(json.dumps(raw))
    fresh = _ssh_app(tmp_path, block=app.runners.block)    # the server restarted: the canary is only on disk
    fresh.handoff_meta = dict(app.handoff_meta)
    template_render._rendered.cache_clear()
    seen = _main_thread_renders(monkeypatch)
    assert out.task_id in [lv.ref.task_id for lv in handoff.live(fresh)]
    assert seen == [], seen


def test_n10_a_process_that_could_not_be_started_is_never_kept(monkeypatch):
    """Red on 0ff4260 (probe P2b b): one EMFILE kept the template refused for the server's life."""
    real = subprocess.Popen

    def boom(*a: Any, **kw: Any) -> Any:
        raise OSError(24, "Too many open files")

    text = _tmpl(top="# n10 spawn\n")
    monkeypatch.setattr(template_render.subprocess, "Popen", boom)
    with pytest.raises(template_render.TemplateUnread):
        template_render.render(text, WIRE)
    monkeypatch.setattr(template_render.subprocess, "Popen", real)
    assert handoff.read(template_render.render(text, WIRE), "max_blocks", 1) == 1


@pytest.mark.slow
def test_n10_a_render_stopped_by_its_bound_is_tried_again_after_a_while(monkeypatch):
    """Red on 0ff4260 (probe P2b c): a slow moment kept the template refused for the server's life."""
    text = _tmpl(top="# n10 slow\n")
    monkeypatch.setattr(template_render, "RENDER_TIMEOUT_S", 0.001)
    # The bound is looked at after each poll that times out: with polls of 0 s none can end in an answer (the request is
    # not even sent in one), so the bound stops this render. With 0.02 s polls, a server paused between starting the
    # child and its first poll (a loaded machine) let the child answer in that poll: rendered past a 0.001 s bound
    # (review round 1, 1 run in 8).
    poll = template_render._POLL_S
    monkeypatch.setattr(template_render, "_POLL_S", 0.0)
    with pytest.raises(template_render.TemplateUnread):
        template_render.render(text, WIRE)
    monkeypatch.setattr(template_render, "_POLL_S", poll)
    monkeypatch.setattr(template_render, "RENDER_TIMEOUT_S", 10.0)
    with pytest.raises(template_render.TemplateUnread):    # within RETRY_S: not tried again yet
        template_render.render(text, WIRE)
    monkeypatch.setattr(template_render, "RETRY_S", 0.0)
    assert handoff.read(template_render.render(text, WIRE), "max_blocks", 1) == 1


@pytest.mark.slow
async def test_n12_facility_values_quoted_in_the_build_refusals_are_capped(tmp_path, monkeypatch):
    """Red on 0ff4260 (probe P5): the min_blocks refusal quoted the template's whole value."""
    from tests.test_batch_demo_findings import FACILITY_TEMPLATE
    from tests.test_handoff_phase2b import POLARIS_SCHEMA, _export, _mep_app

    text = FACILITY_TEMPLATE.replace("min_blocks: {{ min_blocks|default(0) }}", "min_blocks: " + "x" * 5000)
    app = await _mep_app(tmp_path, monkeypatch, template=text, schema=POLARIS_SCHEMA)
    ask = await _export(app, {"queue": "debug", "account": "hpcb", "walltime": "01:00:00", "max_blocks": 1})
    assert ask.phase == "refused" and len(ask.notice or "") < 800, len(ask.notice or "")


def test_n13_an_idle_window_not_read_is_never_said_to_be_one_the_template_does_not_set():
    """Red on 0ff4260: Polaris sets 240 s, but renders only once queue and account are known; before then the words
    said its template sets none."""
    from hpc_bridge.context import AppCtx
    from hpc_bridge.notices.phrases import _idle_window_text
    from hpc_bridge.profile import Profile
    from tests.fakes import FakeFacility

    fac = FakeFacility()
    fac.max_idletime_s = None
    words = _idle_window_text(AppCtx(facility=fac, profile=Profile()))
    assert "the facility's own idle window" in words and "sets none" not in words, words


def test_n14_the_memory_bound_counts_the_childs_own_children(monkeypatch):
    """Red on 0ff4260: only the child's own memory was read; on Windows a venv's python.exe is a launcher whose child
    does the work."""
    import psutil

    class _P:
        def __init__(self, rss: int, kids: tuple = ()) -> None:
            self.rss, self.kids = rss, list(kids)

        def memory_info(self) -> Any:
            return SimpleNamespace(rss=self.rss)

        def children(self, recursive: bool = False) -> list:
            return self.kids

    monkeypatch.setattr(psutil, "Process", lambda pid: _P(10, (_P(300 * 2 ** 20),)))
    assert template_render._resident(123) == 10 + 300 * 2 ** 20
