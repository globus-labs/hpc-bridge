"""The template render, fix round 3: a review of 1224641. Each test that pins a change is red on 1224641 for the reason
its docstring names, and green after.

B1. A template's own `user_runtime` (a `set`, a `for`, a `with`, a macro parameter) stood in for `_GC.user_runtime`,
    which the round-2 rewrite had turned into the bare name: hpc-bridge read 1 where the endpoint reads 100.
SF2. The bare `user_runtime` is what the endpoint passes: a DeprecatedTemplateVar from globus-compute-endpoint 4.14
    (no mapping, no length), the runtime itself before (and no `_GC`).
SF3. A REPL block's size counts the directives the template's own rendered scheduler_options carry.
N4–N10. The directive list's sent lines, the refusals' words and next steps, a scrub that ran after the cut, and the
    size a template that needs the account gives before one is set.
"""
from __future__ import annotations

import platform
import sys
from typing import Any

import pytest

from hpc_bridge import handoff, resources, template_render
from tests.test_template_render_r1 import _refusal
from tests.test_template_render_r2 import _SLICE, _SLURM_HEAD, _endpoint, _sized

P = "engine:\n  provider:\n"
MAJ = "_GC.user_runtime.python.version_tuple[0]"
DECIDES = f"    max_blocks: {{{{ 100 if {MAJ} == 3 else 1 }}}}\n"


def _rt() -> dict[str, Any]:
    return template_render.client_runtime()


def _ours(text: str, *, version: str | None = "4.18.0", strict: bool = True, wire: dict | None = None) -> Any:
    """hpc-bridge's max_blocks for `text`, submitted with its own runtime to an endpoint of `version`."""
    cfg = template_render.render(text, wire or {}, strict=strict, runtime=_rt(), endpoint_version=version)
    return handoff.read(cfg, "max_blocks", 1)


def _theirs(text: str, version: str = "4.18.0") -> Any:
    return handoff.read(_endpoint(text, {}, _rt(), version), "max_blocks", 1)


# ---- B1. a template's own user_runtime never stands for _GC.user_runtime --------------------------------------------

BINDS = {
    "set": "{% set user_runtime = {'python': {'version_tuple': [1]}} %}" + P + DECIDES,
    "for": P + "{% for user_runtime in [{'python': {'version_tuple': [1]}}] %}" + DECIDES + "{% endfor %}",
    "with": "{% with user_runtime = {'python': {'version_tuple': [1]}} %}" + P + DECIDES + "{% endwith %}",
    "macro_param": ("{% macro m(user_runtime) %}" + f"{{{{ 100 if {MAJ} == 3 else 1 }}}}" + "{% endmacro %}" + P
                    + "    max_blocks: {{ m({'python': {'version_tuple': [1]}}) }}\n"),
}


@pytest.mark.parametrize("strict", [True, False], ids=["strict", "lenient"])
@pytest.mark.parametrize("name", list(BINDS))
def test_b1_a_templates_own_user_runtime_never_stands_for_GC_user_runtime(name, strict):
    """Red on 1224641 (probe R3 r3_runtime_attacks): `_GC.user_runtime` had been rewritten to the bare name, so the
    template's own binding answered — hpc-bridge read 1, the endpoint 100."""
    assert _rt()["python"]["version_tuple"][0] == 3
    assert _ours(BINDS[name], strict=strict) == _theirs(BINDS[name]) == 100


def test_b1_a_template_binding_the_bare_name_reads_its_own_binding_as_the_endpoint_does():
    """The bare name is the template's to bind: the endpoint reads its binding too, and so does hpc-bridge (a pin)."""
    text = ("{% set user_runtime = {'python': {'version_tuple': [1]}} %}" + P
            + "    max_blocks: {{ 100 if user_runtime.python.version_tuple[0] == 3 else 1 }}\n")
    assert _ours(text) == _theirs(text) == 1


def test_b1_in_a_handoff_GC_user_runtime_is_still_the_consumers_and_refused():
    """A pin: with no runtime (a handoff), `_GC.user_runtime` is the consumer's, whatever the template binds."""
    r = _refusal(BINDS["set"])
    assert r.reason == "client_runtime" and "`user_runtime` (line 1)" in r.notice, r.notice


# ---- SF2. the bare user_runtime, as the endpoint passes it -----------------------------------------------------------

MAPPING = P + "    max_blocks: {{ 1 if user_runtime is mapping else 100 }}\n"


@pytest.mark.parametrize("version, want", [("4.16.0", 100), ("4.19.0", 100), ("4.15.0", 100), ("4.14.0", 100),
                                           ("4.13.0", 1), ("4.12.0", 1)])
def test_sf2_the_bare_user_runtime_is_what_the_endpoints_version_passes(version, want):
    """Red on 1224641: the bare name was the runtime as a mapping on every version — Anvil (4.16) and Delta (4.19)
    render 100 for this, hpc-bridge read 1."""
    assert _ours(MAPPING, version=version) == _theirs(MAPPING, version) == want


def test_sf2_what_the_wrapper_refuses_at_the_endpoint_is_refused_here():
    """Red on 1224641: a length of the bare name was read (1) where 4.14+ raises (it has no length)."""
    with pytest.raises(template_render.TemplateUnread):
        _ours(P + "    max_blocks: {{ 1 if (user_runtime | length) > 0 else 100 }}\n")
    with pytest.raises(Exception):   # noqa: B017 - the endpoint fails the render (a TypeError)
        _theirs(P + "    max_blocks: {{ 1 if (user_runtime | length) > 0 else 100 }}\n")


def test_sf2_before_4_14_there_is_no_GC():
    """Red on 1224641: `_GC.user_runtime` was read on an endpoint that has no `_GC` (it refuses the config). Since
    round 4 the refusal names the versions."""
    with pytest.raises(template_render.TemplateUnread) as e:
        _ours(P + DECIDES, version="4.13.0")
    assert "`_GC`" in str(e.value) and "from 4.14" in str(e.value), e.value


def test_sf2_where_the_endpoints_version_is_not_known_the_bare_name_is_only_printed():
    """Red on 1224641 (no version could be given): a test on the bare name is refused, naming why; a print of it is
    unread; `_GC.user_runtime` is read (it is the same mapping on every version that has `_GC`)."""
    with pytest.raises(template_render.TemplateUnread) as e:
        _ours(MAPPING, version=None)
    assert "`user_runtime` (line 3)" in str(e.value) and "version" in str(e.value), e.value
    printed = P + "    max_blocks: 1\n    worker_init: pip install gce=={{ user_runtime.globus_compute_sdk_version }}\n"
    cfg = template_render.render(printed, {}, runtime=_rt(), endpoint_version=None)
    assert handoff.read(cfg, "worker_init", None) is handoff._UNSET
    assert _ours(P + DECIDES, version=None) == 100


# ---- SF3. the template's own scheduler_options size a REPL block -----------------------------------------------------

_TAKES = _SLURM_HEAD + "    cores_per_node: {{ cores_per_node }}\n    exclusive: {{ exclusive }}\n"


@pytest.mark.parametrize("line, whole, gpus", [("#SBATCH --exclusive", True, None), ("#SBATCH --mem=0", True, None),
                                               ("#SBATCH --gpus-per-node=4", False, 4)])
def test_sf3_a_template_directive_sizes_the_block(line, whole, gpus):
    """Red on 1224641 (probe R3 r3_b2_size): the slice was costed at 4 cores and no GPUs; the block is the whole node,
    or carries 4 GPUs."""
    got = _sized(_TAKES + f'    scheduler_options: "{line}"\n', _SLICE)
    assert (got.whole_node is True) == whole and got.gpus == gpus, got


def test_sf3_a_scheduler_options_built_from_the_endpoints_own_values_costs_the_whole_node():
    """Red on 1224641: the slice was costed whatever the directives held."""
    got = _sized(_TAKES + "    scheduler_options: {{ _GC.env.OPTS }}\n", _SLICE)
    assert got.whole_node is not False, got


# ---- N4. the sent lines the directive check skips --------------------------------------------------------------------

def test_n4_every_line_a_registry_entry_or_hpc_bridge_sends_is_counted_or_harmless():
    """The check skips the lines a config sends (handoff.template_directive). A pin that keeps the gap visible:
    resources.options_size counts a whole node, GPUs and cores (since round 4 also a memory, a node count and a
    walltime, read for a template's own lines), never a task count or a memory per CPU or GPU — so every line sent
    today must be one it counts, one the size it was written from counts, or one that moves no figure. A new kind of
    line fails here first."""
    from hpc_bridge.catalog.bundled import BundledCatalog
    from tests.test_resource_review_r2 import SEEDS

    sent: list[tuple[str, str]] = []
    for path in sorted(SEEDS.glob("*.yaml")):
        for e in BundledCatalog(path).entries():
            opts = (e.defaults.extra or {}).get("scheduler_options")
            sent += [(ln.strip(), e.compute.scheduler) for ln in str(opts or "").splitlines() if ln.strip()]
    assert ("#SBATCH --gpus-per-node=1", "slurm") in sent   # Delta's
    # hpc-bridge's own (resources.slurm_wire / pbs_wire, a Slurm campaign's deadline)
    own = {"#SBATCH --gpus-per-node=2": "slurm", "#SBATCH --mem=1536M": "slurm", "#PBS -l place=excl": "pbs",
           "#PBS -l place=scatter:excl": "pbs", "#PBS -l place=scatter": "pbs", "#PBS -l place=scatter:shared": "pbs",
           "#PBS -l place=free:shared": "pbs", "#SBATCH --deadline=2026-12-06T10:00:00": "slurm"}
    sized_by_its_size = {"--mem"}                         # a slice's memory as MB: the size counts send_mem
    moves_nothing = {"--deadline", "-l place"}            # an earlier end; a placement the size already says
    for line, sched in [*sent, *own.items()]:
        o = resources.options_size(line)
        d = handoff._directive_problem(line, sched)
        counted = o.whole or o.gpus is not None or o.cores is not None
        assert d is None or counted or d in sized_by_its_size | moves_nothing, (line, d)


# ---- N6/N7. the refusals' words and their next steps -----------------------------------------------------------------

def test_n6_a_template_directive_refusal_says_what_it_moves_and_the_way_on():
    """Red on 1224641: an account line read "…over the provider's own walltime, node count, memory, GPUs or
    placement", with no next step; a value from the endpoint read "adds scheduler_options a value …"."""
    acct = _refusal(P + "    max_blocks: 1\n    scheduler_options: \"#SBATCH --account=other\"\n", scheduler="slurm")
    assert acct.reason == "unbounded" and "account or queue" in acct.notice, acct.notice
    assert "walltime, node count" not in acct.notice and "run_shell" in acct.notice, acct.notice
    env = _refusal(P + "    max_blocks: 1\n    scheduler_options: {{ _GC.env.OPTS }}\n", scheduler="slurm")
    assert "adds scheduler_options a value" not in env.notice and "fills in itself" in env.notice, env.notice


@pytest.mark.parametrize("text, gone", [
    ("{% include 'site.yaml' %}\n" + P + "    max_blocks: 1\n", "only the facility's endpoint can read"),
    (P + "    max_blocks: {{ " + "9" * 5000 + " }}\n", "set_int_max_str_digits"),
    (P + "    max_blocks: {{ project }}\n", "does not render for this config ("),
], ids=["include", "long_literal", "not_sent"])
def test_n7_a_template_a_handoff_cannot_read_is_refused_with_its_cause_and_the_way_on(text, gone):
    """Red on 1224641: "does not render for this config", "only the facility's endpoint can read" and Python's own
    hint (`use sys.set_int_max_str_digits()`), with no next step."""
    r = _refusal(text)
    assert r.reason == "template_unknown" and gone not in r.notice and "run_shell" in r.notice, r.notice


# ---- N8. this machine's name and Python build, scrubbed before the cut -----------------------------------------------

def _fragments() -> list[str]:
    build = " ".join(sys.version.split())
    words = [build, " ".join(platform.platform().split()), " ".join(platform.python_compiler().split())]
    return [w[i:i + 14] for w in words for i in range(0, max(1, len(w) - 14), 5) if len(w) >= 14]


@pytest.mark.parametrize("text", [
    "engine:\n  provider:\n    x: [{{ user_runtime.python_version }}\n",
    "a: {{ user_runtime.python.version_description }} b: c\n",
    "engine:\n  provider:\n    x: [{{ user_runtime.python.compiler }} {{ user_runtime.platform.platform }}\n",
], ids=["build", "description", "compiler_platform"])
def test_n8_no_piece_of_this_machines_python_build_or_platform_is_quoted(text):
    """Red on 1224641 (probe R3 r3_scrub): the child cut its message at 200 characters before the parent scrubbed it,
    so "3.13.12 | packaged by conda-fo…" survived; the compiler and platform were never scrubbed."""
    with pytest.raises(template_render.TemplateUnread) as e:
        template_render.render(text, {}, runtime=_rt(), endpoint_version="4.18.0")
    leaked = [f for f in _fragments() if f in str(e.value)]
    assert not leaked, (leaked, str(e.value))


# ---- N10. a template that needs the account, before one is set -------------------------------------------------------

async def test_n10_before_an_account_the_size_says_it_is_read_once_one_is_set(monkeypatch):
    """Red on 1224641: the connect terms said the size was "the facility template's own default"; it is the whole
    node because the template does not render without an account (the figure stays the whole node)."""
    from hpc_bridge.server import _ensure_endpoint_up
    from tests.fakes import fake_mep_entry
    from tests.test_mep_server import ANVIL_TEMPLATE, _Templated
    from tests.test_resource_review_r1 import _ANVIL, SHARED, WHOLE
    from tests.test_spend_terms import _mep_app

    entry = fake_mep_entry(id="anvil", account_required=True, defaults={
        "partition": "shared", "walltime": "00:15:00", "init_blocks": 1,
        "extra": {"cores_per_node": 1, "exclusive": False}, "partitions": [SHARED.model_dump(), WHOLE.model_dump()]})
    monkeypatch.setattr("tests.test_spend_terms._Status", lambda: _Templated(_ANVIL, ANVIL_TEMPLATE, version="4.16.0"))
    app, res = await _mep_app(monkeypatch, entry)
    assert res.block.max_charge == 32.0 and "account" in (res.block.size_why or ""), res.block
    assert "own default" not in (res.block.size_why or ""), res.block.size_why
    r = await _ensure_endpoint_up(app, shape="compute", account="abc123456")
    assert (r.block.whole_node, r.block.max_charge) == (False, 0.25), r.block
