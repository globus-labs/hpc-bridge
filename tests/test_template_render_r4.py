"""The template render, fix round 3b: a review of d834f1b (round 4). Each test that pins a change is red on d834f1b
for the reason its docstring names, and green after.

B1. A macro named `_GC` (jinja keeps a macro's name as a string, not a Name node) went unseen, so the rewritten
    `_GC.user_runtime` read the client's runtime where the endpoint reads the macro: hpc-bridge read 1, the endpoint 100.
SF1. globus-compute-endpoint passes `_GC`, and wraps the bare names, from 4.14 (its CHANGELOG, v4.14.0), not 4.15;
    `_GC.env` only from 4.16 (read from the 4.15 and 4.16 wheels).
SF2. A REPL block's terms count the memory, node count and walltime the template's own scheduler_options set: parsl
    writes its own `--nodes`, `--time` and `--ntasks-per-node` BEFORE them, and its `--mem` only where mem_per_node is
    set (parsl/providers/slurm/template.py, slurm.py) — so the template's line stands.
N1, N3–N6. The wrapper's `warn`; the memory-cores words; account_first only where the account is the name missing;
    "may take"; the handoff fallback's words.
"""
from __future__ import annotations

from typing import Any

import pytest

from hpc_bridge import resources, template_render
from hpc_bridge.facility.mep import MEPFacility
from hpc_bridge.models import PartitionShape
from tests.test_template_render_r1 import _refusal
from tests.test_template_render_r2 import _SLICE, _SLURM_HEAD
from tests.test_template_render_r3 import DECIDES, MAPPING, P, _ours, _theirs

# ---- B1. a macro named _GC ------------------------------------------------------------------------------------------

MACRO_GC = {
    "is_defined": ("{% macro _GC() %}{% endmacro %}" + P
                   + "    max_blocks: {{ 1 if _GC.user_runtime is defined else 100 }}\n"),
    "item": ("{% macro _GC() %}{% endmacro %}" + P
             + "    max_blocks: {{ 1 if _GC['user_runtime'] is defined else 100 }}\n"),
    "in_a_block": ("# {% block b %}{% macro _GC() %}{% endmacro %}{{ 1 if _GC.user_runtime is defined else 100 }}"
                   "{% endblock %}\n" + P + "    max_blocks: {{ self.b() | int }}\n"),
}


@pytest.mark.slow
@pytest.mark.parametrize("version", ["4.18.0", "4.15.0", None], ids=["4.18", "4.15", "unknown"])
@pytest.mark.parametrize("name", list(MACRO_GC))
def test_b1_a_macro_named_GC_is_refused(name, version):
    """Red on d834f1b (probe R4 r4_runtime_attacks): the macro's name is a string `_marked` never scanned, so
    `_GC.user_runtime` read the client's runtime (1) where the endpoint reads the macro, which has no such attribute
    (100)."""
    assert _theirs(MACRO_GC[name]) == 100
    with pytest.raises(template_render.TemplateUnread) as e:
        _ours(MACRO_GC[name], version=version)
    assert "`_GC` (line 1)" in str(e.value), e.value


BINDS_GC = {
    "set": "{% set _GC = {} %}",
    "set_block": "{% set _GC %}x{% endset %}",
    "for": "{% for _GC in [1] %}{% endfor %}",
    "with": "{% with _GC = 1 %}{% endwith %}",
    "macro": "{% macro _GC() %}{% endmacro %}",
    "macro_param": "{% macro m(_GC) %}{% endmacro %}",
    "call_param": "{% macro m() %}{{ caller(1) }}{% endmacro %}{% call(_GC) m() %}{% endcall %}",
    "namespace_attr": "{% set _GC.user_runtime = 1 %}",
}


@pytest.mark.parametrize("form", list(BINDS_GC))
def test_b1_every_way_a_template_names_GC_itself_is_refused_naming_it(form):
    """Each node that carries a name: a Name (set, for, with, a macro or call parameter), a macro's own name and a
    namespace assignment's (both strings). An import's target is a string too: refused before, as an import. Red on
    d834f1b for the macro (read) and the namespace assignment (refused, but in jinja's words, not by name)."""
    with pytest.raises(template_render.TemplateUnread) as e:
        _ours(BINDS_GC[form] + P + DECIDES)
    assert "`_GC` (line 1)" in str(e.value), e.value


def test_b1_an_import_named_GC_is_refused_as_an_import():
    """A pin: an import's target is a string too, refused before any of this (`names`)."""
    with pytest.raises(template_render.TemplateUnread, match="imports another template file"):
        _ours("{% import 'x' as _GC %}" + P + DECIDES)


def test_b1_a_macro_named_user_runtime_reads_as_the_endpoint_reads_it():
    """A pin: the bare name is the template's to bind, a macro's name too, where the endpoint's version is known."""
    text = "{% macro user_runtime() %}{% endmacro %}" + P + "    max_blocks: {{ 1 if user_runtime.python is defined else 100 }}\n"
    assert _ours(text) == _theirs(text) == 100


# ---- SF1 / N2. the versions: _GC from 4.14, _GC.env from 4.16 -------------------------------------------------------

@pytest.mark.slow
def test_sf1_from_4_14_the_bare_user_runtime_is_wrapped_and_GC_user_runtime_is_read():
    """Red on d834f1b: 4.14 was read as an endpoint before `_GC` — the bare name a mapping (1 where 4.14 renders 100)
    and `_GC.user_runtime` refused."""
    assert _ours(MAPPING, version="4.14.0") == _theirs(MAPPING, "4.14.0") == 100
    assert _ours(P + DECIDES, version="4.14.0") == _theirs(P + DECIDES, "4.14.0") == 100
    assert _ours(MAPPING, version="4.13.0") == _theirs(MAPPING, "4.13.0") == 1


ENV_PRINTED = P + "    max_blocks: 1\n    worker_init: source {{ _GC.env.HOME }}/env\n"


@pytest.mark.parametrize("version, since", [("4.15.0", "4.16"), ("4.14.2", "4.16"), ("4.13.0", "4.14")])
def test_n2_GC_env_on_an_endpoint_that_does_not_pass_it_is_refused_naming_the_version(version, since):
    """Red on d834f1b: a printed `_GC.env.HOME` rendered a marker on an endpoint that passes no `_GC.env` (or no `_GC`
    at all), which refuses the config (StrictUndefined)."""
    with pytest.raises(Exception):   # noqa: B017 - the endpoint fails the render (an UndefinedError)
        _theirs(ENV_PRINTED, version)
    with pytest.raises(template_render.TemplateUnread) as e:
        _ours(ENV_PRINTED, version=version)
    assert f"from {since}" in str(e.value) and version[:4] in str(e.value), e.value


@pytest.mark.slow
def test_n2_GC_env_printed_from_4_16_or_on_an_unknown_version_is_still_unread():
    """A pin: where the endpoint passes `_GC.env`, or its version is not known, a printed value is unread."""
    from hpc_bridge import handoff

    for version in ("4.16.0", None):
        cfg = template_render.render(ENV_PRINTED, {}, runtime=template_render.client_runtime(),
                                     endpoint_version=version)
        assert handoff.read(cfg, "worker_init", None) is handoff._UNSET and handoff.read(cfg, "max_blocks", 1) == 1


@pytest.mark.slow
def test_n1_the_wrapper_has_the_endpoints_warn():
    """Red on d834f1b: `user_runtime.warn` raised (KeyError) where 4.15–4.18's wrapper has the method (defined: 1)."""
    text = P + "    max_blocks: {{ 1 if user_runtime.warn is defined else 100 }}\n"
    for version in ("4.14.0", "4.15.0", "4.16.0", "4.18.0"):
        assert _ours(text, version=version) == _theirs(text, version) == 1, version


# ---- SF2. what the template's own scheduler_options set is counted -------------------------------------------------

_TAKES = _SLURM_HEAD + "    cores_per_node: {{ cores_per_node }}\n    exclusive: {{ exclusive }}\n"
_ANVIL_SHARE = PartitionShape(name="shared", kind="per_core", cores=128, memory_gb=256, mem_per_core_mb=1896,
                              max_mem_per_core_mb=1896, max_mem_per_core_known=True, billing={"cpu": 1.0})
_MEM_WEIGHT = PartitionShape(name="shared", kind="per_core", cores=128, memory_gb=256, mem_per_core_mb=2000,
                             billing={"cpu": 1.0, "mem_gb": 0.25})


def _block(extra: str, shape: PartitionShape = _ANVIL_SHARE) -> Any:
    fac = MEPFacility(endpoint_id="e", name="m", user_opts={}, scheduler="slurm")
    fac.template_text = _TAKES + extra
    fac.partitions = (shape,)
    return fac.block_size(_SLICE)


@pytest.mark.parametrize("shape, want", [(_ANVIL_SHARE, 109.0), (_MEM_WEIGHT, 54.0)], ids=["share", "mem_weight"])
@pytest.mark.parametrize("line", ["#SBATCH --mem=200G", "#SBATCH --mem 200G", "#SBATCH --mem=204800"])
def test_sf2_a_memory_line_of_the_templates_own_is_charged(line, shape, want):
    """Red on d834f1b (probe R4 r4_mem_charge): parsl writes no --mem where the template renders no mem_per_node, so
    the template's 200 GB stands: Slurm bills 109 cores on Anvil's shared (MaxMemPerCPU 1896), 4 + 200 × 0.25 with a
    Mem weight — the terms said 4, and 5.95."""
    got = resources.charge(_block(f'    scheduler_options: "{line}"\n', shape), shape, 3600)
    assert got is not None and got[0] == want, got


def test_sf2_where_the_template_renders_mem_per_node_parsls_own_line_wins():
    """A pin: parsl writes its `--mem=<n>g` after the template's lines, so the template's own --mem gives way."""
    got = _block('    mem_per_node: 8\n    scheduler_options: "#SBATCH --mem=200G"\n')
    assert got.memory_gb == 8 and got.cores == 5, got


@pytest.mark.parametrize("text, gb", [("--mem=200G", 200), ("--mem 200g", 200), ("--mem=1536", 1.5),
                                      ("--mem=1536M", 1.5), ("--mem=2097152K", 2), ("--mem=1T", 1024)])
def test_sf2_options_size_reads_a_memory_as_slurm_does(text, gb):
    """Red on d834f1b: options_size read no memory. Slurm's units: K, M, G, T; a bare number is MB."""
    assert resources.options_size(f"#SBATCH {text}").mem_gb == gb


@pytest.mark.parametrize("line", ["#SBATCH --mem-per-cpu=8G", "#SBATCH --mem-per-gpu=40G",
                                  "#SBATCH --ntasks-per-node=8"])
def test_sf2_a_size_line_hpc_bridge_does_not_read_costs_the_whole_node(line):
    """Red on d834f1b (probe R4 r4_mem_share): a 4-core slice was costed whatever these lines asked; a size not read
    is the whole node it may be, never the slice."""
    got = _block(f'    scheduler_options: "{line}"\n')
    assert got.whole_node is None and resources.charge(got, _ANVIL_SHARE, 3600)[0] == 128, got


def test_sf2_a_node_count_of_the_templates_own_multiplies_the_charge():
    """Red on d834f1b: parsl writes `--nodes=1` before the template's lines, so its `--nodes=4` stands — the block
    bills four nodes; the terms counted one."""
    got = _block('    scheduler_options: "#SBATCH --nodes=4"\n')
    assert got.nodes == 4 and resources.charge(got, _ANVIL_SHARE, 3600)[0] == 16, got
    assert _block('    scheduler_options: "#SBATCH -N 2-6"\n').nodes == 6


@pytest.mark.parametrize("line, want", [("#SBATCH --time=48:00:00", 172800), ("#SBATCH -t 2-00:00:00", 172800),
                                        ("#SBATCH --time=30", 1800), ("#SBATCH --time=UNLIMITED", 0)])
def test_sf2_options_size_reads_a_walltime(line, want):
    """Red on d834f1b: no walltime was read from a template's own line. 0: one is set that cannot be read."""
    assert resources.options_size(line).walltime_s == want
    assert resources.options_size("#PBS -l walltime=48:00:00").walltime_s == 172800


async def _anvil_terms(monkeypatch, line: str) -> Any:
    """The terms of a 1-core, 15-minute Anvil slice whose template adds `line` to scheduler_options."""
    from hpc_bridge.server import _ensure_endpoint_up
    from tests.fakes import fake_mep_entry
    from tests.test_mep_server import ANVIL_TEMPLATE, _Templated
    from tests.test_resource_review_r1 import _ANVIL, SHARED, WHOLE
    from tests.test_spend_terms import _mep_app

    template = ANVIL_TEMPLATE.replace('{{ scheduler_options|default("")|tojson }}', f'"{line}"')
    entry = fake_mep_entry(id="anvil", account_required=True, defaults={
        "partition": "shared", "walltime": "00:15:00", "init_blocks": 1,
        "extra": {"cores_per_node": 1, "exclusive": False}, "partitions": [SHARED.model_dump(), WHOLE.model_dump()]})
    monkeypatch.setattr("tests.test_spend_terms._Status", lambda: _Templated(_ANVIL, template, version="4.16.0"))
    app, _res = await _mep_app(monkeypatch, entry)
    return (await _ensure_endpoint_up(app, shape="compute", account="abc123456")).block


@pytest.mark.slow
async def test_sf2_the_session_terms_count_a_longer_walltime_of_the_templates_own(monkeypatch):
    """Red on d834f1b: parsl writes `--time=00:15:00` before the template's `--time=48:00:00`, which stands — the terms
    charged 0.25 core-hours for a block that may run 48 h."""
    t = await _anvil_terms(monkeypatch, "#SBATCH --time=48:00:00")
    assert (t.max_charge, t.walltime) == (48.05, "48:00:00"), t   # + the 3 min allowance


@pytest.mark.slow
async def test_sf2_the_session_terms_count_a_node_count_of_the_templates_own(monkeypatch):
    """Red on d834f1b: the template's `--nodes=4` stands; the terms counted one node."""
    t = await _anvil_terms(monkeypatch, "#SBATCH --nodes=4")
    assert (t.max_charge, t.nodes) == (1.2, 4), t   # 4 nodes × 1 core × (15 min + 3)


@pytest.mark.slow
async def test_sf2_a_walltime_line_that_cannot_be_read_leaves_the_charge_not_known(monkeypatch):
    """Red on d834f1b: `--time=UNLIMITED` stands over the config's 15 minutes; the terms charged 0.25."""
    t = await _anvil_terms(monkeypatch, "#SBATCH --time=UNLIMITED")
    assert t.max_charge is None, t


# ---- N3. the memory-cores words --------------------------------------------------------------------------------------

def test_n3_a_raise_for_memory_says_the_cores_are_billed_for_it():
    """Red on d834f1b: "the block asks for 109, not 4" — the wire sends 4 cores where the template fixes the memory; it
    is Slurm that raises them, and bills 109."""
    got = resources.charge(_block("    mem_per_node: 200\n"), _ANVIL_SHARE, 3600)
    assert got is not None and "asks for" not in got[1] and "109 cores are billed for that much memory" in got[1], got


# ---- N4. account_first, only where the account is the name the render needs ----------------------------------------

_NEEDS_ACCOUNT = _TAKES + "    account: {{ account }}\n"


@pytest.mark.parametrize("text, key_map, want", [
    (_NEEDS_ACCOUNT, {}, "account_first"),
    (_TAKES + "    account: {{ ACCOUNT_ID }}\n", {"account": "ACCOUNT_ID"}, "account_first"),
    ("{% if _GC.env.X is defined %}{% endif %}" + _TAKES, {}, None),
    (_TAKES + "    x: {{ 1/0 }}\n", {}, None),
    (_TAKES + "    qos: {{ qos }}\n", {}, None),
], ids=["account", "account_key_mapped", "GC_env", "zero_division", "another_key"])
def test_n4_account_first_only_where_the_account_is_what_the_render_needs(text, key_map, want):
    """Red on d834f1b (probe R4 r4_account_first): any failed render while no account was set read "account_first"."""
    fac = MEPFacility(endpoint_id="e", name="m", user_opts={}, scheduler="slurm")
    fac.template_text, fac.partitions, fac.account_required, fac.key_map = text, (_ANVIL_SHARE,), True, key_map
    assert fac.block_size(_SLICE).why_whole == want


async def test_n4_the_account_first_words_say_it_once_with_no_nested_brackets(monkeypatch):
    """Red on d834f1b: the terms read "(read from … once an account is set (it renders nothing without one))" and the
    next sentence said the same again."""
    t = await _account_first_terms(monkeypatch)
    assert "(" not in (t.size_why or ""), t.size_why


async def _account_first_terms(monkeypatch) -> Any:
    from tests.fakes import fake_mep_entry
    from tests.test_mep_server import ANVIL_TEMPLATE, _Templated
    from tests.test_resource_review_r1 import _ANVIL, SHARED, WHOLE
    from tests.test_spend_terms import _mep_app

    entry = fake_mep_entry(id="anvil", account_required=True, defaults={
        "partition": "shared", "walltime": "00:15:00", "init_blocks": 1,
        "extra": {"cores_per_node": 1, "exclusive": False}, "partitions": [SHARED.model_dump(), WHOLE.model_dump()]})
    monkeypatch.setattr("tests.test_spend_terms._Status", lambda: _Templated(_ANVIL, ANVIL_TEMPLATE, version="4.16.0"))
    _app, res = await _mep_app(monkeypatch, entry)
    assert res.notice.count("once an account is set") == 1, res.notice
    return res.block


# ---- N5 / N6. the handoff refusals' words ----------------------------------------------------------------------------

@pytest.mark.slow
def test_n5_a_directive_parsl_writes_after_the_templates_lines_may_take_over_the_configs():
    """Red on d834f1b: "sbatch takes `--account` over the config's own" — parsl writes its own `--account`,
    `--partition`, `--exclusive`, `--mem` and `--cpus-per-task` after the template's lines, so only where the config
    sends none does the template's stand. Exact for `--time`, `--nodes`, `--ntasks-per-node` (written before)."""
    head = P + "    max_blocks: 1\n    scheduler_options: "
    acct = _refusal(head + '"#SBATCH --account=other"\n', scheduler="slurm")
    assert "sbatch may take `--account` over the config's own account or queue" in acct.notice, acct.notice
    time = _refusal(head + '"#SBATCH --time=48:00:00"\n', scheduler="slurm")
    assert "sbatch takes `--time` over the config's own walltime" in time.notice, time.notice
    pbs = _refusal(head + '"#PBS -l walltime=48:00:00"\n', scheduler="pbs")
    assert "qsub may take `-l walltime`" in pbs.notice, pbs.notice
    ntasks = _refusal(head + '"#SBATCH -n 8"\n', scheduler="slurm")
    assert "cores or tasks" in ntasks.notice, ntasks.notice


@pytest.mark.slow
def test_n6_a_key_the_template_needs_is_refused_with_one_cause_and_the_way_on():
    """Red on d834f1b: "… for this config — 'qos' is undefined — its endpoint would refuse this config the same way —
    so …": three dashes, the cause in jinja's words, the way on hedged ("Where that names a key …")."""
    r = _refusal(P + "    max_blocks: 1\n    queue: {{ qos }}\n", scheduler="slurm")
    assert r.reason == "template_unknown" and "`qos`" in r.notice and "Send `qos`" in r.notice, r.notice
    assert "same way" not in r.notice and "is undefined" not in r.notice and r.notice.count("—") <= 1, r.notice
