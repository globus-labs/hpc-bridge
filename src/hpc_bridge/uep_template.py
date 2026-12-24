"""A facility's user endpoint (UEP) template, read where its endpoint and parsl read it ([[uep_template]]).

The template is rendered as its endpoint renders it (`template_render.render`); this module reads the figures a block's
terms stand on from what it renders, and checks a value against the facility's schema and a `scheduler_options` line
against the directives a config may carry. Its readers: [[mep_pool]] (a facility campaign's config), [[facility-mep]]
(the idle window, a block's size), [[stewards]] (the worker_init a steward rides on) and [[notices]] (a user endpoint's
idle exit). Pure: it renders through `template_render` and imports nothing else of hpc-bridge's.

- **`read(cfg, key, absent)`**: a figure where the endpoint and parsl read it (`_WHERE`); `absent` where it is not set;
  `_UNSET` where only the facility's endpoint knows it (a value printed as it is, `template_render.MARKER`).
- **`walltime_of`, `usable_cpus`, `workers_of`**: a block's walltime as HH:MM:SS, the CPUs its worker gets, the workers
  parsl runs on its node.
- **`unsent_value`, `uep_exit`, `uep_exit_of`, `skipped_end`**: what a template gives a key nobody sends, where it fixes
  its user endpoint's idle exit, and the words for the end of a block whose idle release is skipped.
- **`template_directive`, `_directive_problem`, `_schema_problem`**: a template's own scheduler_options line that would
  move the block the terms count, a config line outside the allow-list, and the facility schema's word on one value.

Moved out of the endpoint handoff's module unchanged (consolidation Stage 2, PR 0a), so these readers outlived it
(Stage 3 deleted it).
"""
from __future__ import annotations

import math
import re
import shlex
from typing import Any

from . import template_render
from .sched_adapter import adapter_for

HEARTBEAT_S = 30            # globus-compute-endpoint's heartbeat period, where the template sets none
MIN_HEARTBEAT_S = 5.0       # ... and its floor (endpoint config MINIMUM_HEARTBEAT): a shorter one runs at this


# ---- reading the facility's template's figures -----------------------------------------------------------------------
#
# The template is rendered as its endpoint renders it (`template_render.render`); these read the figures the terms
# stand on from what it renders, where parsl and the endpoint read them.

_UNSET = object()   # a figure built from what the facility's endpoint fills in itself (or a client runtime not given)


# Where the endpoint and parsl read each figure the terms stand on: the user endpoint's own keys at the top level (an
# indented `heartbeat_period` under `engine:` is the executor's), the engine's (parsl's HighThroughputExecutor), its
# job_status_kwargs (parsl's JobStatusPoller); every other key is the provider's.
_WHERE: dict[str, tuple[str, ...]] = {
    "idle_heartbeats_soft": (), "heartbeat_period": (),
    "max_workers_per_node": ("engine",), "drain_period": ("engine",), "available_accelerators": ("engine",),
    "cores_per_worker": ("engine",), "max_idletime": ("engine", "job_status_kwargs"),
}


def _knows(v: Any) -> bool:
    """Whether a rendered value holds anything the facility's endpoint fills in itself, or a client runtime the render
    was not given: a value printed as it is, which renders as `template_render.MARKER`."""
    if isinstance(v, str):
        return template_render.MARKER in v
    if isinstance(v, dict):
        return any(_knows(k) or _knows(x) for k, x in v.items())
    return isinstance(v, list) and any(_knows(x) for x in v)


def read(cfg: dict[str, Any], key: str, absent: Any) -> Any:
    """`key`'s value in a rendered config (`template_render.render`), where the endpoint and parsl read it; `absent`
    (their default) where it is not set; _UNSET where it, or a mapping or key on its way, is something only the
    facility's endpoint knows (a whole `provider: {{ _GC.env.P }}`, or `{{ _GC.env.K }}: 50`, could set it there)."""
    node: Any = cfg
    for part in (*_WHERE.get(key, ("engine", "provider")), key):
        if isinstance(node, str) and template_render.MARKER in node:
            return _UNSET
        if not isinstance(node, dict):
            return absent
        if any(isinstance(k, str) and template_render.MARKER in k for k in node):
            return _UNSET
        if part not in node:
            return absent
        node = node[part]
    return _UNSET if _knows(node) else node


# What a directive the list does not take sets over the config's own, in a refusal's words (template_directive).
_MOVES = (("walltime", ("--time", "-t", "-l walltime")),
          ("node count", ("--nodes", "-N", "-l select", "-l nodes", "-l nodect")),
          ("cores or tasks", ("--ntasks", "--ntasks-per-node", "-n", "--cpus-per-task", "-c", "--mincpus",
                              "-l ncpus")),
          ("memory", ("--mem", "--mem-per-cpu", "--mem-per-gpu", "-l mem")),
          ("GPUs", ("--gpus", "--gpus-per-node", "--gpus-per-task", "-G", "--gres", "-l ngpus")),
          ("node sharing", ("--exclusive", "--oversubscribe", "-s", "--core-spec", "-S", "-l place")),
          ("account or queue", ("--account", "-A", "--partition", "-p", "--qos", "-q")))
# parsl's Slurm job script writes these BEFORE the template's scheduler_options (parsl/providers/slurm/template.py), so
# sbatch takes the template's; the others parsl writes after them where the config sets one (`--account`,
# `--partition`, `--exclusive`, `--mem`, `--cpus-per-task`: slurm.py), and qsub's order is not read here — the
# template's "may take" over the config's
_WRITTEN_BEFORE = frozenset({"--time", "-t", "--nodes", "-N", "--ntasks-per-node"})


def template_directive(cfg: dict[str, Any], sent: dict[str, Any], scheduler: str) -> str | None:
    """Why a facility template's own `scheduler_options` (as rendered) would move the block the terms count, as a
    clause after "the facility's template …", or None. A line it ADDS whose directive the list a caller's own lines
    must pass does not take (`_directive_problem`) — the scheduler takes it over the provider's own; a value the
    endpoint fills in itself. Only the scheduler's own directive lines are read (`#SBATCH`, `#PBS`, in any case): a
    comment or a shell line sizes nothing.

    A line the config sent itself is skipped. Only three kinds are ever sent: a registry entry's curated lines (today
    Delta's `#SBATCH --gpus-per-node=1`), a caller's lines (which passed the same list) and hpc-bridge's own
    (`--gpus-per-node`, a slice's `--mem=<n>M`, `-l place=`, a campaign's `--deadline`). The terms count a whole node,
    GPUs, cores, a node count and a walltime from such lines (resources.options_size) and a memory from the size it
    was written from; none of them sets a task count or a memory per CPU or GPU, which nothing here counts
    (tests/test_template_render_r3.py pins the lines sent today). The list is the caller's and kept as it is, so a
    template line that moves no figure — `--constraint`, `--exclude`, `--time-min`, an `--account` or `--partition` of
    its own — is refused too: conservative, never widened here."""
    opts = read(cfg, "scheduler_options", None)
    if opts is _UNSET:
        return ("builds scheduler_options from a value its endpoint fills in itself (its environment, the user's "
                "identity mapping or its own config)")
    if not isinstance(opts, str):
        return None
    mine = sent.get("scheduler_options")
    own = {ln.strip() for ln in mine.split("\n")} if isinstance(mine, str) else set()
    prefix = adapter_for(scheduler).directive
    for line in opts.split("\n"):
        s = line.strip()
        if s.upper().startswith(prefix) and s not in own and (d := _directive_problem(s, scheduler)) is not None:
            what = next((w for w, names in _MOVES if d in names), None)   # as written: -N nodes, -n tasks
            added = f"adds `{template_render.said(s)}` to scheduler_options"
            if what is None:
                return f"{added}, a directive outside the list a config may carry"
            tool = adapter_for(scheduler).submit
            verb = "takes" if tool == "sbatch" and d in _WRITTEN_BEFORE else "may take"
            return f"{added}, and {tool} {verb} `{d}` over the config's own {what}"
    return None


def walltime_of(cfg: dict[str, Any], scheduler: str, absent: str) -> Any:
    """The block walltime parsl's provider gets, as HH:MM:SS. YAML reads an unquoted `1:00:00` as the number 3600 (base
    60), as the endpoint does: PBS takes a bare number as seconds; parsl's SlurmProvider cannot read one (its blocks
    never start), so there it is unread (_UNSET)."""
    v = read(cfg, "walltime", absent)
    if isinstance(v, bool) or not isinstance(v, int):
        return v
    if not adapter_for(scheduler).bare_walltime_is_seconds or v <= 0:
        return _UNSET
    return f"{v // 3600:02d}:{v % 3600 // 60:02d}:{v % 60:02d}"


def usable_cpus(cfg: dict[str, Any], scheduler: str) -> int | None:
    """The CPUs a block's worker gets — the CPUs every command and row on the block shares — where the rendered config
    sets them: on Slurm parsl's `cores_per_node` C is the job's `--cpus-per-task=C` (and PARSL_CORES), and
    SrunLauncher's step, the worker pool, is bound to those C CPUs however many the job holds — an exclusive whole node
    too (the Anvil field report of 2026-12-09: 128 cores billed, every row on CPU 0). None where nothing sets them: no
    cores_per_node (the worker gets the job's CPUs), or PBS (whether a chunk's ncpus binds is the site's)."""
    if not adapter_for(scheduler).binds_worker_cpus:
        return None
    c = read(cfg, "cores_per_node", None)
    return c if isinstance(c, int) and not isinstance(c, bool) and c >= 1 else None


def workers_of(cfg: dict[str, Any], scheduler: str) -> int | None:
    """The workers a block of the rendered config runs on its node, as parsl's worker pool counts them:
    max_workers_per_node, at most ⌊`usable_cpus` ÷ cores_per_worker⌋ where the config sets the CPUs (PARSL_CORES: a
    template's `cores_per_node: 1` runs ONE worker whatever max_workers_per_node says). None where it is not read."""
    w = read(cfg, "max_workers_per_node", None)
    if not isinstance(w, int) or isinstance(w, bool):
        return None
    cpus = usable_cpus(cfg, scheduler)
    per = read(cfg, "cores_per_worker", 1.0)
    if cpus is None or isinstance(per, bool) or not isinstance(per, int | float) or not per > 0:
        return w
    return min(w, math.floor(cpus / per))


def unsent_value(text: str, key: str, *, runtime: dict[str, Any] | None = None,
                 endpoint_version: object = None) -> Any:
    """What the template gives `key` for a config that sends nothing (`render(strict=False)`; `runtime`, the client's
    where hpc-bridge submits, to an endpoint of `endpoint_version`), or None where that cannot be read — for a choice
    (whether to send a value of hpc-bridge's own) or a refusal's words, never a figure."""
    try:
        v = read(template_render.render(text, {}, strict=False, runtime=runtime, endpoint_version=endpoint_version),
                 key, None)
    except template_render.TemplateUnread:
        return None
    return None if v is _UNSET else v


def uep_exit(cfg: dict[str, Any]) -> tuple[int, float, int] | None:
    """Where a rendered config FIXES its user endpoint's idle exit — a whole top-level `idle_heartbeats_soft` above 0,
    at a known heartbeat (its own top-level `heartbeat_period`, else the engine's 30 s; never below the engine's 5 s
    floor) — (soft, heartbeat s, the usual end in s after the last result: two heartbeats more, as S3c saw); else
    None. It is the USUAL end of an idle user endpoint and its blocks, never a sure one (the idle count can restart)."""
    hb = read(cfg, "idle_heartbeats_soft", 0)
    period = read(cfg, "heartbeat_period", HEARTBEAT_S)
    known = (isinstance(hb, int) and not isinstance(hb, bool) and hb > 0 and isinstance(period, int | float)
             and not isinstance(period, bool) and math.isfinite(period) and period > 0)
    if not known:
        return None
    beat = max(float(period), MIN_HEARTBEAT_S)
    return hb, beat, math.ceil((hb + 2) * beat)


def uep_exit_of(text: str | None, wire: dict[str, Any], *, runtime: dict[str, Any] | None = None,
                endpoint_version: object = None) -> tuple[int, float, int] | None:
    """`uep_exit` of what the template renders for `wire`, a name it does not send rendering as nothing
    (`render(strict=False)`; `runtime`, the client's where hpc-bridge submits, to an endpoint of `endpoint_version`):
    for the notices' words, which read it with no config. None where it cannot be read."""
    if not isinstance(text, str):
        return None
    try:
        return uep_exit(template_render.render(text, wire, strict=False, runtime=runtime,
                                               endpoint_version=endpoint_version))
    except template_render.TemplateUnread:
        return None


def skipped_end(usual_s: float | None, *, their: bool = False, end: str | None = None) -> str:
    """What ends a min_blocks-0 block when its idle release is skipped — S6 saw a block relaunched after an external
    cancel held past max_idletime to its user endpoint's exit: that exit where the template fixes it (`usual_s`, the
    usual end after the last result), and in any case the block's walltime (`end`: "at its walltime" and any detail).
    A clause to follow the text that names the idle release."""
    end = end or f"at {'their' if their else 'its'} walltime"
    its = "their" if their else "its"
    if usual_s:
        return (f" — or, if that is skipped (as after an external cancel), when {its} user endpoint exits, about "
                f"{max(1, round(usual_s / 60))} min after the last result, and at the latest {end}")
    return f" — or, if that is skipped (as after an external cancel), at the latest {end}"


# ---- the facility's schema, on one value -----------------------------------------------------------------------------

_TYPES: dict[str, Any] = {"string": str, "integer": int, "number": (int, float), "boolean": bool, "array": list,
                          "object": dict}


def _schema_problem(key: str, v: Any, prop: dict[str, Any]) -> str | None:
    """The facility's JSON schema's word on one value (the subset its manager's validator would refuse): type,
    bounds, length, pattern, enum."""
    kinds = prop.get("type")
    if kinds is not None:
        names = kinds if isinstance(kinds, list) else [kinds]
        ok = False
        for n in names:
            t = _TYPES.get(n)
            if t is None or (isinstance(v, t) and not (n in ("integer", "number") and isinstance(v, bool))):
                ok = True
        if not ok:
            return f"the facility's schema wants {kinds}"
    if isinstance(v, int | float) and not isinstance(v, bool):
        if "minimum" in prop and v < prop["minimum"]:
            return f"the facility's schema allows minimum {prop['minimum']}"
        if "maximum" in prop and v > prop["maximum"]:
            return f"the facility's schema allows maximum {prop['maximum']}"
    if isinstance(v, str):
        if "minLength" in prop and len(v) < prop["minLength"]:
            return f"the facility's schema wants at least {prop['minLength']} characters"
        if "maxLength" in prop and len(v) > prop["maxLength"]:
            return f"the facility's schema allows at most {prop['maxLength']} characters"
        if isinstance(prop.get("pattern"), str):
            try:
                if re.search(prop["pattern"], v) is None:
                    return f"the facility's schema wants the pattern {prop['pattern']!r}"
            except re.error:
                pass
    if isinstance(prop.get("enum"), list) and v not in prop["enum"]:
        return f"the facility's schema allows only {prop['enum']}"
    return None


# ---- the directives a config's scheduler_options may carry -----------------------------------------------------------
#
# Scheduler directives a caller's `scheduler_options` may carry (review round 1, item 1): sbatch and qsub take the LAST
# of a repeated option and parsl writes these after its own, so any directive that sets the block's size, time, queue,
# account, GPUs, an array, or its output path (by which a stop finds the consumer's blocks: `uep.<eid>`) would move the
# bounds the terms and the release are built on. Allow-listed: what changes none of them.
_SLURM_OK = frozenset({"--job-name", "-J", "--comment", "--mail-type", "--mail-user", "--begin", "--signal",
                       "--requeue", "--no-requeue", "--open-mode", "--export", "--get-user-env"})
_SLURM_FLAGS = frozenset({"--requeue", "--no-requeue", "--get-user-env"})   # take no value
_PBS_OK = frozenset({"-N", "-m", "-M", "-r"})
_PBS_RESOURCES = frozenset({"filesystems"})


def _directive_problem(text: str, scheduler: str) -> str | None:
    """The first directive of a caller's `scheduler_options` that is not allow-listed, as written, or None."""
    pbs = scheduler == "pbs"
    for line in text.split("\n"):
        rest = line.strip()
        if not rest:
            continue
        rest = rest[len("#PBS"):] if pbs else rest[len("#SBATCH"):]
        try:
            tokens = shlex.split(rest)
        except ValueError:
            return line.strip()[:60]
        i = 0
        while i < len(tokens):
            t = tokens[i]
            if pbs:
                if t == "-l" or (t.startswith("-l") and len(t) > 2):
                    value = t[2:] if len(t) > 2 else (tokens[i + 1] if i + 1 < len(tokens) else "")
                    i += 1 if len(t) > 2 else 2
                    for part in value.split(","):
                        name = part.split("=", 1)[0].strip()
                        if name not in _PBS_RESOURCES:
                            return f"-l {name}"
                    continue
                if t in _PBS_OK:
                    i += 2
                    continue
                return t
            if t.startswith("--"):
                name, eq, _v = t.partition("=")
                if name not in _SLURM_OK:
                    return name
                i += 1 if (eq or name in _SLURM_FLAGS) else 2
                continue
            if t.startswith("-") and len(t) >= 2 and t[:2] in _SLURM_OK:
                i += 1 if len(t) > 2 else 2
                continue
            return t[:2] if t.startswith("-") else t
    return None
