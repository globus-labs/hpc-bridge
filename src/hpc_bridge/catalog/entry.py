# src/hpc_bridge/catalog/entry.py
from __future__ import annotations

import datetime
import hashlib
import json
import re
import unicodedata
import uuid
from typing import Any, Literal, NamedTuple

from pydantic import BaseModel, Field, PrivateAttr, ValidationError, field_validator, model_validator

from .. import queues
from ..facility.endpoint_venv import venv_dir_problem, with_user
from ..models import (
    NAME,
    AllocationUnits,
    PartitionShape,
    RouteName,
    RouteSummary,
    node_proxy_problem,
    validate_host,
    validate_node_proxy,
)
from ..sched_adapter import adapter_for, scheduler_named
from ..shapes import FACILITY_ENDPOINT_SHAPES, SHAPES


class Allocation(BaseModel):
    """How to LIST a user's allocations on this machine — not the allocations themselves.

    `parser` names a deterministic, plugin-side parser (Plan 2). The command's stdout is
    parsed in code, never handed to the model — inference is exactly what the catalog removes.
    """

    command: str
    parser: Literal["sbank", "iris", "mybalance"]


SAFE_ENDPOINT_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")

# The hpc-bridge-fixed UEC keys a MEP facility's own template is allowed to rename via Compute.key_map
# (module-level, not a class attribute: pydantic v2 silently turns an underscore-prefixed class attribute
# into a ModelPrivateAttr wrapper, which broke `set(v) - cls._X` with a TypeError on every Compute
# validation, key_map present or not — found while validating this exact patch, 2026-09-07).
MEP_RENAMEABLE_KEYS = frozenset({
    "account", "partition", "walltime", "max_workers_per_node",
    "nodes_per_block", "init_blocks", "max_blocks", "interface",
    # a block's size (hpc_bridge.resources, 2026-10-24): parsl's names, which Anvil's and Delta's templates use as is
    "cores_per_node", "mem_per_node", "gpus_per_node", "exclusive",
})


_VERSION = re.compile(r"^v?[0-9][0-9A-Za-z.+-]{0,31}$")
WORKER_STRATEGIES = ("pin", "float", "match")

# The reader a `match` entry's env_setup starts with (`facility_parsl_reader`), as plain shell. It finds the block's
# OWN user endpoint: the one whose submit_scripts/ holds this job's script, which parsl names after the job
# (`#SBATCH --job-name` / `#PBS -N`: SLURM_JOB_NAME / PBS_JOBNAME). Two user endpoints of one facility can run
# different parsl (Anvil builds each one's venv at its start), so the newest log is not the answer. Then it reads the
# parsl that user endpoint's interchange logged at its last start (`Platform info: {'parsl_v': '…', …}`:
# globus-compute-endpoint's line and parsl's own) into $__hb_parsl — only digits, letters, '.', '+' and '-' — from the
# newest readable `*/interchange.log` there (a facility that relabels its engine between two lives of one user endpoint
# leaves two folders, both that endpoint's own). What it cannot find ends the job: one `hpc-bridge: …` line on stderr,
# then `exit 1`, printed before any command that could end the job first under `set -e -o pipefail` (sed runs only on a
# file it can read). `@EID@` is the facility endpoint's uuid.
_PARSL_READER = "; ".join((
    "__hb_gc=${GLOBUS_COMPUTE_USER_DIR:-$HOME/.globus_compute}",
    "__hb_job=${SLURM_JOB_NAME:-${PBS_JOBNAME:-}}",
    '[ -n "$__hb_job" ] || { echo "hpc-bridge: neither SLURM_JOB_NAME nor PBS_JOBNAME is set, so the user endpoint'
    ' of this block is unknown: this worker will not start" >&2; exit 1; }',
    "__hb_uep=",
    "__hb_n=0",
    'for __hb_f in "$__hb_gc"/uep.@EID@.*/submit_scripts/"$__hb_job"; do [ ! -e "$__hb_f" ] ||'
    ' { __hb_uep=${__hb_f%/submit_scripts/*}; __hb_n=$((__hb_n + 1)); }; done',
    '[ "$__hb_n" = 1 ] || { echo "hpc-bridge: $__hb_n user endpoints of facility endpoint @EID@ in $__hb_gc hold the'
    ' submit script of job $__hb_job, not one, so the parsl it runs is unknown: this worker will not start" >&2;'
    " exit 1; }",
    "__hb_log=",
    'for __hb_f in "$__hb_uep"/*/interchange.log; do [ -r "$__hb_f" ] || continue;'
    ' [ -z "$__hb_log" ] || [ "$__hb_f" -nt "$__hb_log" ] || continue; __hb_log=$__hb_f; done',
    '[ -n "$__hb_log" ] || { echo "hpc-bridge: user endpoint $__hb_uep holds no readable interchange.log, so the'
    ' parsl it runs is unknown: this worker will not start" >&2; exit 1; }',
    r"""__hb_parsl=$(sed -n "/Platform info/s/.*'parsl_v': '\([0-9][0-9A-Za-z.+-]*\)'.*/\1/p" "$__hb_log" """
    "| tail -n 1)",
    '[ -n "$__hb_parsl" ] || { echo "hpc-bridge: $__hb_log names no parsl version, so the parsl its user endpoint'
    ' runs is unknown: this worker will not start" >&2; exit 1; }',
))
# What follows the reader in a `match` env_setup: uv, a venv keyed by the parsl read (two blocks needing different
# parsl never reinstall one venv under a running worker), and the ONE install, last, of exactly that parsl beside the
# facility's globus-compute-endpoint — no upgrade, no other target, no other parsl — refusing the worker if it fails.
_MATCH_WORKER = "; ".join((
    'export PATH="$HOME/.local/bin:$PATH"',
    "command -v uv >/dev/null 2>&1 || curl -LsSf https://astral.sh/uv/install.sh | sh",
    "V=$HOME/hpc-bridge/gce-venv-{gce_version}-py{python_version}-parsl$__hb_parsl",
    "[ -d $V ] || uv venv $V --python {python_version}",
    ". $V/bin/activate",
    'uv pip install -q "globus-compute-endpoint=={gce_version}" "parsl==$__hb_parsl" || { echo "hpc-bridge: could not'
    ' install parsl==$__hb_parsl, the version this facility endpoint runs, with globus-compute-endpoint=={gce_version}:'
    ' this worker will not start" >&2; exit 1; }',
))


def facility_parsl_reader(mep_uuid: str) -> str:
    """The shell a `match` entry's env_setup starts with, for its facility endpoint `mep_uuid` (`_PARSL_READER`): it
    sets `$__hb_parsl` to the parsl the block's own user endpoint runs, or ends the job. The uuid is made canonical:
    only hex digits and dashes reach the shell (anything else raises ValueError)."""
    return _PARSL_READER.replace("@EID@", str(uuid.UUID(mep_uuid)))


def match_env_setup(mep_uuid: str) -> str:
    """A `match` entry's whole env_setup, for its facility endpoint `mep_uuid`: the reader, then `_MATCH_WORKER`.
    Written into the seed exactly (plain shell, which every plugin version passes through: no placeholder beyond
    `{gce_version}`/`{python_version}`), and checked against it at ingest (`worker_env_problems`), so nothing else in
    it can install or float parsl."""
    return facility_parsl_reader(mep_uuid) + "; " + _MATCH_WORKER


class WorkerEnv(BaseModel):
    """Facility-MEP entries: how the worker pool's Python packages are kept in step with the facility's USER
    endpoint process. parsl's interchange<->worker protocol changes between releases without compatibility, and
    globus-compute-endpoint only sets a parsl FLOOR (4.16.0: parsl>=2026.7.27) — so the same endpoint version can
    run different parsl, and a skew makes the block run (and bill) while every result is dropped (2026-10-06:
    Anvil's UEP floated to a newer parsl than our worker; Delta's fixed install sat on an older one than a fresh
    worker venv picks).

    The install itself stays in `env_setup` as plain shell (literal pins / `--upgrade` / `match`'s reader), so EVERY
    plugin version reading the registry gets a working worker — a new placeholder there would reach older plugins
    unresolved. This records the strategy and what the entry was proven against.

    Read LENIENTLY: every installed plugin parses registry entries, so a strategy a later curator adds must not
    make this version drop the facility. `worker_env_problems` is the strict check, run at ingest."""

    # "pin": the facility runs a FIXED install; env_setup pins the worker's packages to it (explicit parsl==…) — stale
    # as soon as the facility upgrades.
    # "float": the facility rebuilds the UEP's environment at the latest versions at every start; env_setup
    # installs with --upgrade so the worker resolves the same (racy across a parsl release while a UEP lives).
    # "match": env_setup is `match_env_setup(compute_mep_uuid)`, whose reader reads on the node the parsl the
    # block's own user endpoint runs, and installs exactly that (`"parsl==$__hb_parsl"`); a worker it cannot match does
    # not start (2026-12-09: Delta's, Anvil's).
    strategy: str
    # The facility endpoint version (`endpoint_version` in its metadata) the entry was last proven against. At
    # attach, a different live version means the facility upgraded since — its packages may have moved. Also the
    # `{gce_version}` fallback when the live version can't be read.
    verified_with: str | None = None

    @field_validator("verified_with")
    @classmethod
    def _version(cls, v: str | None) -> str | None:
        v = (v or "").strip()
        return v.lstrip("vV") if _VERSION.match(v) else None  # unusable -> no claim, never a broken entry


def _install_segments(env_setup: str) -> list[str]:
    """The `… pip install …` commands in an env_setup line that install globus-compute-endpoint."""
    parts = re.split(r";|&&|\|\||\n", env_setup)
    return [p for p in parts if "pip install" in p and "globus-compute-endpoint" in p]


def _upgrades(segment: str) -> bool:
    """Whether a pip/uv install command upgrades every package: `--upgrade`, or `-U` in a short-flag cluster
    (`-qU`). `-P`/`--upgrade-package X` upgrades only X — not a float."""
    for tok in segment.split():
        if tok == "--upgrade" or (tok.startswith("-") and not tok.startswith("--") and "U" in tok[1:]):
            return True
    return False


def verification_problems(entry: Any) -> list[str]:
    """A facility-endpoint entry's verification block, if present, must be COMPLETE: a field left out is a comparison
    the health check silently skips (review of 0.1.21)."""
    ver = getattr(entry, "verification", None)
    if ver is None or not getattr(entry, "compute_mep_uuid", None):
        return []
    # only what every facility endpoint publishes and the client relies on: a field a facility does not publish must
    # not block its entry for good (the health check reports the gap as "incomplete" instead)
    fields = ("verified_on", "endpoint_version")
    missing = [f for f in fields if getattr(ver, f) is None]
    if not missing:
        return []
    return [f"verification lacks {', '.join(missing)} (re-prove with agentic/registry_reprove.py --record)"]


def verification_raw_problems(raw: Any) -> list[str]:
    """The curator's check of a seed row's RAW `verification` block, before the lenient parse can forgive it: every
    field given must survive the parse (an unquoted version, a short digest, a bare `on:` key would be dropped)."""
    if raw is None:
        return []
    if not isinstance(raw, dict):
        return [f"verification must be a mapping, got {type(raw).__name__}"]
    known = set(Verification.model_fields)
    unknown = sorted(str(k) for k in set(raw) - known)
    problems = [f"verification has unknown key(s) {unknown}"] if unknown else []
    try:
        parsed = Verification.model_validate({k: v for k, v in raw.items() if k in known})
    except (ValueError, TypeError) as exc:
        return problems + [f"verification does not parse: {exc}"[:200]]
    for k in known & set(raw):
        if raw[k] is not None and getattr(parsed, k) is None:
            problems.append(f"verification.{k} = {raw[k]!r} is not usable (quote versions; 64-hex digests; a date)")
    return problems


def partitions_raw_problems(row: Any) -> list[str]:
    """The curator's check of a seed row's RAW `defaults.partitions` (what a block can be on each partition), before
    the lenient read can forgive it: every row must survive the read whole — a misspelt key, a kind or a number the
    client cannot use would be dropped there, and the entry published as it was not meant."""
    defaults = row.get("defaults") if isinstance(row, dict) else None
    raw = defaults.get("partitions") if isinstance(defaults, dict) else None
    if raw is None:
        return []
    if not isinstance(raw, list):
        return [f"defaults.partitions must be a list, got {type(raw).__name__}"]
    known = set(PartitionShape.model_fields)
    problems: list[str] = []
    for i, r in enumerate(raw):
        if not isinstance(r, dict):
            problems.append(f"defaults.partitions[{i}] must be a mapping, got {type(r).__name__}")
            continue
        unknown = sorted(str(k) for k in set(r) - known)
        if unknown:
            problems.append(f"defaults.partitions[{i}] has unknown key(s) {unknown}")
        try:
            parsed = PartitionShape.model_validate({k: v for k, v in r.items() if k in known})
        except (ValueError, TypeError) as exc:
            problems.append(f"defaults.partitions[{i}] does not parse: {exc}"[:200])
            continue
        for k in sorted(known & set(r)):
            # a flag (max_mem_per_core_known, max_tres) reads anything but a plain true as false: said otherwise, it
            # would be published as not meant
            flag = isinstance(PartitionShape.model_fields[k].default, bool)
            if r[k] is not None and (getattr(parsed, k) is None or (flag and not isinstance(r[k], bool))):
                problems.append(f"defaults.partitions[{i}].{k} = {r[k]!r} is not usable")
    return problems


def worker_env_raw_problems(raw: Any) -> list[str]:
    """The curator's check of a seed row's RAW `compute.worker_env`, before the lenient parse can forgive it: a block
    the client would silently drop (a list, a missing strategy, an unquoted `verified_with: 4.16` YAML float) must
    be refused at ingest, not published as null — that would quietly remove the entry's verified-version fallback."""
    if raw is None:
        return []
    if not isinstance(raw, dict):
        return [f"worker_env must be a mapping, got {type(raw).__name__}"]
    problems = []
    if not isinstance(raw.get("strategy"), str):
        problems.append("worker_env.strategy must be a string (pin | float | match)")
    vw = raw.get("verified_with")
    if not isinstance(vw, str) or not _VERSION.match(vw.strip()):
        problems.append(f"worker_env.verified_with must be a quoted version string like \"4.16.0\", got {vw!r}")
    unknown = sorted(set(raw) - {"strategy", "verified_with"})
    if unknown:
        problems.append(f"worker_env has unknown key(s) {unknown}")
    return problems


# Characters a hint may not carry: it is quoted (") in agent-facing text, and a tag-like `<…>` or markup could pass for
# something other than the registry's words. Read leniently: backticks and double quotes become ', angle brackets go.
_HINT_MARKUP = frozenset('"`<>')


def _hidden_char(ch: str) -> bool:
    """A character an agent-facing line must not carry: a control or format character (ESC/ANSI, NUL, bidi overrides,
    zero-width), or a line/paragraph separator."""
    return unicodedata.category(ch) in ("Cc", "Cf", "Zl", "Zp")


def account_hint_raw_problems(raw: Any) -> list[str]:
    """The curator's check of a seed row's RAW `account_hint`, before the lenient parse can forgive it: a hint the
    client would drop, cut or clean (not text, longer than one short line, a control/format character or a line break)
    is refused at ingest, not published altered."""
    if raw is None:
        return []
    if not isinstance(raw, str) or not raw.strip():
        return [f"account_hint must be a non-empty string, got {type(raw).__name__}"]
    if any(_hidden_char(ch) for ch in raw):
        return ["account_hint has a control/format character or a line break: one line of plain text only"]
    if any(ch in _HINT_MARKUP for ch in raw):
        return ["account_hint has a quote, a backtick or an angle bracket: plain text only (single quotes are fine)"]
    if len(" ".join(raw.split())) > ACCOUNT_HINT_MAX:
        return [f"account_hint is longer than {ACCOUNT_HINT_MAX} characters"]
    return []


# Slurm short options that take no argument: in a bundle ("-vA x") the scan goes on past them; any other letter takes
# the rest of the token as its argument, so the scan stops there.
_SLURM_NO_ARG = frozenset("hHIkOQsvVW")
# A directive line of any batch system sbatch or qsub reads, with or without a space after its word (`#SBATCH-A x`,
# `#PBS-Ax` are directives too): sbatch reads `#SLURM` as `#SBATCH`, and translates `#PBS` and `#BSUB` lines after its
# own pass — so `#BSUB -q gpu` would override the partition parsl writes.
_DIRECTIVE = re.compile(r"\s*#(SBATCH|SLURM|PBS|BSUB)(.*)")
# What a directive the block's terms (or hpc-bridge's own hold on its pilots) cannot take sets, in a refusal's words.
TERMS_WORDS = {"account": "the account or the partition/queue", "queue": "the account or the partition/queue",
               "walltime": "the walltime or the node count", "nodes": "the walltime or the node count",
               "select": "the node count (a select)", "output": "the pilot's output file",
               "error": "the pilot's error file", "array": "a job array",
               "size": "the block's size (its cores, memory, GPUs or whole node)"}
# Slurm short options for those, and their kinds: -o (the output file: parsl writes its own in the pilot's user
# endpoint directory, the path squeue's StdOut shows, which hpc-bridge's probe and stop find the pilot by), -e (the
# error file, beside it: where the probe reads why a pilot died) and -a (an array: several blocks behind one spend
# question) besides the terms.
_SLURM_SHORT = {"A": "account", "p": "queue", "N": "nodes", "t": "walltime", "o": "output", "e": "error",
                "a": "array"}


def _slurm_terms(toks: list[str]) -> str | None:
    """Slurm's options for the block's terms: -A/--account and -p/--partition (long options by any prefix sbatch
    accepts: --acco…, --part…; short ones bundled too, "-vA x"; its -q is the QOS), the size parsl writes before
    scheduler_options and a later directive overrides (-N/--nodes, -t/--time), the pilot's files (-o/--output: parsl's
    own carries the `uep.<eid>` marker squeue's StdOut shows — the stop cancels by it, the probe finds the pilot by it;
    -e/--error: parsl's own, beside it, is where the probe reads why a dead pilot exited) and an array (-a/--array:
    several blocks)."""
    for tok in toks:
        if m := re.match(r"--(acco|part)[a-z-]*(?:=|$)", tok):
            return "account" if m.group(1) == "acco" else "queue"
        if re.match(r"--nodes(?:=|$)", tok):
            return "nodes"
        if re.match(r"--time(?:=|$)", tok):
            return "walltime"
        if re.match(r"--ou[a-z]*(?:=|$)", tok):
            return "output"
        if re.match(r"--er[a-z]*(?:=|$)", tok):
            return "error"
        if re.match(r"--ar[a-z]*(?:=|$)", tok):
            return "array"
        if re.match(r"-[^-]", tok):
            for ch in tok[1:]:
                if ch in _SLURM_SHORT:
                    return _SLURM_SHORT[ch]
                if ch not in _SLURM_NO_ARG:
                    break
    return None


# Slurm's options for a block's SIZE (resource requests, 2026-10-24): hpc-bridge writes the size itself (parsl's
# cores_per_node / mem_per_node / exclusive, its own --gpus-per-node) so the spend question names it; a directive in
# scheduler_options would size the block behind the terms — `#SBATCH --exclusive` plus `--mem=0` on a per-core partition
# billed a whole node while the terms said 8 cores (review round 1). Long options by any prefix sbatch accepts; short
# ones -c (cpus per task), -n (tasks), -G (GPUs), -s (oversubscribe), -S (core-spec), bundled too.
# (review round 2: `--exclude=<nodes>` and `--mem-bind=` are not sizes — `--exclus…` and `--mem[=|-per-]` only; the
# core and thread specialisation, --mincpus and --tres-per-task are.)
_SLURM_SIZE_LONG = re.compile(r"--(?:exclus|cpus-per-|ntasks|mem(?:=|$|-per-)|gpus|overs|cores-per|sockets-per"
                              r"|threads-per|core-spec|thread-spec|mincpus|tres-per-task)")
_SLURM_SIZE_SHORT = frozenset("cnGsS")


def _slurm_size(toks: list[str]) -> bool:
    """Whether a Slurm directive's options set the block's size: --exclusive, -c/--cpus-per-task, -n/--ntasks*, --mem
    and --mem-per-* (not --mem-bind), --gres naming a GPU, -G/--gpus*, -s/--oversubscribe, -S/--core-spec and
    --thread-spec (each implies --exclusive), --mincpus, --tres-per-task (and the per-socket/core/thread shapes) — not
    --exclude=<nodes>."""
    for i, tok in enumerate(toks):
        if _SLURM_SIZE_LONG.match(tok):
            return True
        if tok.startswith("--gres"):
            value = tok.split("=", 1)[1] if "=" in tok else (toks[i + 1] if i + 1 < len(toks) else "")
            if "gpu" in value.lower():
                return True
        if re.match(r"-[^-]", tok):
            for ch in tok[1:]:
                if ch in _SLURM_SIZE_SHORT:
                    return True
                if ch not in _SLURM_NO_ARG:
                    break
    return False


def _pbs_size(toks: list[str]) -> bool:
    """Whether a PBS directive's `-l` lists set the block's size: place, ncpus, mem, ngpus (a select is the node count's
    own kind)."""
    return any(item.split("=", 1)[0].strip().lower() in ("place", "ncpus", "mem", "ngpus")
               for listed in _pbs_l_lists(toks) for item in listed.split(","))


def _pbs_select(listed: str) -> str | None:
    """The `select=` value in a PBS `-l` resource list, or None."""
    for item in listed.split(","):
        name, _eq, value = item.partition("=")
        if name.strip().lower() == "select":
            return value.strip()
    return None


def _pbs_l_lists(toks: list[str]) -> list[str]:
    """Every `-l` resource list of a PBS directive's options (`-l a=1,b=2` or `-la=1`)."""
    return [tok[2:] or (toks[i + 1] if i + 1 < len(toks) else "") for i, tok in enumerate(toks) if tok.startswith("-l")]


def _pbs_terms(toks: list[str]) -> str | None:
    """PBS's options for the block's terms: -A and -q, the time and size parsl writes as `-l walltime=…` and
    `-l select=…` before scheduler_options (a `-l` list naming walltime, nodes or nodect; select apart: its chunk
    resources go in `select_options`), and an array (-J). -o and -e stay: a PBS pilot keeps the `uep.<eid>` marker in
    its record's Submit_arguments (the script's path) whatever its output file."""
    for tok in toks:
        if tok.startswith("-A"):
            return "account"
        if tok.startswith("-q"):
            return "queue"
        if tok.startswith("-J"):
            return "array"
    for listed in _pbs_l_lists(toks):
        for item in listed.split(","):
            name = item.split("=", 1)[0].strip().lower()
            if name == "walltime":
                return "walltime"
            if name in ("nodes", "nodect"):
                return "nodes"
            if name == "select":
                return "select"
    return None


def _bsub_terms(toks: list[str]) -> str | None:
    """LSF's (#BSUB, which sbatch translates): -q the queue, -P the project (account), -W the run limit, -n/-nnodes."""
    for tok in toks:
        for flag, kind in (("-q", "queue"), ("-P", "account"), ("-W", "walltime"), ("-n", "nodes")):
            if tok.startswith(flag):
                return kind
    return None


# A chunk resource list for PBSProProvider's `select_options` (parsl writes `select=<nodes>:ncpus=<cpus_per_node>`
# and appends `:<select_options>`): `name=value` pairs joined by ":", e.g. `ngpus=4`, `system=polaris:ngpus=4`.
_SELECT_PAIR = re.compile(r"[A-Za-z_][A-Za-z0-9_]*=[A-Za-z0-9_.@/-]+")
# What the chunk may not name: hpc-bridge's own (the count is the block's nodes; ncpus is `cpus_per_node`) and what
# is no chunk resource at all.
_SELECT_NOT = {"select": "a select of its own", "ncpus": "ncpus (that is `cpus_per_node`)", "walltime": "the walltime",
               "nodes": "the node count", "nodect": "the node count", "place": "a placement (`-l place=` belongs in "
               "scheduler_options)", "account": "the account", "queue": "the queue"}


def select_options_problem(opts: str | None) -> str | None:
    """Why `opts` is not a chunk resource list for `select_options` (PBS), or None: one `name=value` pair or several
    joined by ":" (a leading ":" is fine: parsl adds one), with no chunk count of its own (`2:` or `+` — the count is
    the block's nodes, hpc-bridge's), no `select=`, and none of the block's terms or hpc-bridge's own (ncpus is
    `cpus_per_node`)."""
    if opts is None:
        return None
    text = opts[1:] if opts.startswith(":") else opts
    if not text:
        return "select_options is empty"
    if "+" in text:
        return "select_options has a second chunk ('+'): the block is one chunk per node, hpc-bridge's count"
    for part in text.split(":"):
        if part.isdigit():
            return (f"select_options starts a chunk count ({part!r}): the count is the block's nodes, which "
                    "hpc-bridge writes (select=<nodes>:…)")
        if not _SELECT_PAIR.fullmatch(part):
            return (f"select_options has {part[:60]!r}, not a chunk resource: write name=value pairs joined by ':' "
                    "(e.g. ngpus=4:system=polaris)")
        name = part.split("=", 1)[0].lower()
        if name in _SELECT_NOT:
            return f"select_options names {_SELECT_NOT[name]} ({part[:60]!r})"
    return None


class SelectAdvice(NamedTuple):
    """What a refused one-chunk `-l select=<n>:…` line becomes (`select_advice`): the chunk's other resources as
    `select_options`, its ncpus as `cpus_per_node`, and the line's OTHER resources and options (`-l filesystems=…`
    beside the select, or another `-l` list) as a directive line of their own — None for each that the line has not."""

    options: str | None
    cpus: int | None
    rest: str | None


def select_advice(line: str, nodes: int = 1) -> SelectAdvice | None:
    """For a PBS directive line with a one-chunk `-l select=<n>:…` (n the block's nodes) whose chunk resources are
    `select_options`' own: what it becomes (`SelectAdvice`) — the select taken out of its `-l` list, and whatever else
    the line names kept as `#PBS <the rest>`, so nothing beside the select (a Polaris `filesystems=`) is lost. None
    where it is no such line, or where the rest sets one of the block's terms too (a second select, a walltime)."""
    m = _DIRECTIVE.match(line)
    if m is None or m.group(1) != "PBS":
        return None
    toks = m.group(2).split()
    value: str | None = None
    kept: list[str] = []
    i = 0
    while i < len(toks):
        tok = toks[i]
        if not tok.startswith("-l"):
            kept.append(tok)
            i += 1
            continue
        listed = tok[2:] or (toks[i + 1] if i + 1 < len(toks) else "")
        i += 1 if tok[2:] else 2
        items = listed.split(",")
        at = next((k for k, it in enumerate(items) if it.partition("=")[0].strip().lower() == "select"), None)
        if at is not None and value is None:
            value = items[at].partition("=")[2].strip()
            items = items[:at] + items[at + 1:]
        # a `place=` beside the select is the block's size too, hpc-bridge's to write (a slice's share, N chunks'
        # scatter): taken out with the select, so the advice still stands (review round 2)
        if items := [it for it in items if it.strip() and it.partition("=")[0].strip().lower() != "place"]:
            kept += ["-l", ",".join(items)]
    if value is None:
        return None
    count, _sep, chunk = value.partition(":")
    if not count.isdigit() or int(count) != nodes or "+" in chunk:
        return None
    parts = [p for p in chunk.split(":") if p]
    cpus = next((p.split("=", 1)[1] for p in parts if p.lower().startswith("ncpus=")), None)
    others = ":".join(p for p in parts if not p.lower().startswith("ncpus="))
    if others and select_options_problem(others) is not None:
        return None
    rest = "#PBS " + " ".join(kept) if kept else None
    if rest is not None and scheduler_terms_kind(rest) is not None:
        return None
    return SelectAdvice(others or None, int(cpus) if cpus is not None and cpus.isdigit() else None, rest)


def read_as_directive(line: str, scheduler: str | None) -> bool:
    """Whether this scheduler's submit command reads `line` as one of its directives (`_DIRECTIVE`'s words, with or
    without a space): sbatch reads `#SBATCH` and `#SLURM` and translates `#PBS` and `#BSUB` lines; qsub reads `#PBS`
    alone — any other directive word is a comment to it."""
    m = _DIRECTIVE.match(line)
    return m is not None and (adapter_for(scheduler).reads_foreign_directives or m.group(1) == "PBS")


def scheduler_terms_kind(line: str, *, size: bool = True) -> str | None:
    """Which of the block's terms a directive line sets ("account", "queue", "walltime", "nodes", …, and with `size`
    the block's size: "size"), or None. Any batch system's directive word is read (`_DIRECTIVE`), with its own options.
    `size=False` for a facility endpoint's own scheduler_options (its template's, which hpc-bridge does not size:
    Delta's `--gpus-per-node=1` is read into the terms instead, resources.options_size)."""
    m = _DIRECTIVE.match(line)
    if m is None:
        return None
    word, rest = m.groups()
    toks = rest.split()
    if word in ("SBATCH", "SLURM"):
        return _slurm_terms(toks) or ("size" if size and _slurm_size(toks) else None)
    if word == "PBS":
        return _pbs_terms(toks) or ("size" if size and _pbs_size(toks) else None)
    return _bsub_terms(toks)


def scheduler_terms_directive(opts: str | None, *, size: bool = True) -> str | None:
    """The first directive line in `opts` that sets one of the block's terms (`scheduler_terms_kind`: the account, the
    partition/queue, the walltime, the node count, and with `size` the cores, memory, GPUs or whole node) behind the
    spend question, or None."""
    for line in (opts or "").splitlines():
        if scheduler_terms_kind(line, size=size) is not None:
            return line.strip()
    return None


def _without_terms_directives(opts: str | None, *, size: bool = True) -> str | None:
    """`opts` with every directive line that sets one of the block's terms dropped (None when nothing is left)."""
    kept = [ln for ln in (opts or "").splitlines() if scheduler_terms_directive(ln, size=size) is None]
    return "\n".join(kept) or None


# The prefix each scheduler reads a directive by, at the start of a line of a submit script's header.
DIRECTIVE_PREFIX = {"slurm": "#SBATCH", "pbs": "#PBS"}
# A bare option, as each scheduler's directive is shown in a refusal (sbatch has no -l).
_OPTION_EXAMPLE = {"slurm": "--<option>=…", "pbs": "-l <resource>=…"}
# A plain comment: "#" alone, or "#" and a space or a tab.
_PLAIN_COMMENT = re.compile(r"#(?:[ \t].*)?")


class SchedulerOptionsError(ValueError):
    """scheduler_options with a line that is neither a directive nor an option hpc-bridge writes as one."""


def directive_lines(opts: str | None, scheduler: str | None) -> tuple[str | None, list[tuple[str, str]], list[str]]:
    """`opts` as a submit script's header carries them, for `scheduler`'s directive prefix (`DIRECTIVE_PREFIX`).

    parsl writes scheduler_options into the header verbatim, so a line there must be a directive. A line that starts
    with "-" is an option written bare, as a scheduler's own message quotes one ("-l filesystems=…"): it gets the prefix
    ("#PBS -l filesystems=…"). A line of THIS scheduler's directive — its prefix and a space, at the line's start — is
    kept as given; one with whitespace before it (a comment to the scheduler) has it taken off. A plain comment (`# …`)
    is kept. A blank line carries nothing and is dropped. Any other line is refused (`other`): a shell command (in the
    script it runs, and the scheduler stops reading directives at it — on Slurm, parsl writes the partition and account
    directives AFTER scheduler_options, so they would be ignored), another batch system's directive word (sbatch reads
    `#SLURM` and translates `#PBS` and `#BSUB` lines — after its own, so they override; `#SBATCH` on PBS does nothing),
    or a directive with no space after its word (`#SBATCH-A x`). Returns (the text, None when nothing is left; each
    rewrite as (given, written); each refused line). Lines are split as Python splits them (`scheduler_terms_directive`
    reads them so) and joined with "\n", so every break that check reads is a line break in the script too. A scheduler
    with no prefix here (LSF, not supported) gets `opts` back unchanged."""
    prefix = DIRECTIVE_PREFIX.get(scheduler or "")
    if prefix is None or not opts:
        return opts or None, [], []
    own = re.compile(rf"{re.escape(prefix)}[ \t]")
    kept: list[str] = []
    rewrites: list[tuple[str, str]] = []
    other: list[str] = []
    for line in opts.splitlines():
        given = line.strip()
        if not given:
            continue
        if given.startswith("-"):
            kept.append(f"{prefix} {given}")
            rewrites.append((given, kept[-1]))
        elif own.match(given):
            if line[:1].isspace():  # indented: the scheduler would read it as a comment
                kept.append(given)
                rewrites.append((line.rstrip(), given))
            else:
                kept.append(line)
        elif _PLAIN_COMMENT.fullmatch(given):
            kept.append(line)
        else:
            other.append(given)
    return "\n".join(kept) or None, rewrites, other


def scheduler_options_problem(other: list[str], scheduler: str | None) -> str:
    """Why scheduler_options with `other` (lines `directive_lines` refuses) are refused, and what to write instead."""
    prefix = DIRECTIVE_PREFIX.get(scheduler or "", "#PBS")
    example = _OPTION_EXAMPLE.get(scheduler or "", "-l <resource>=…")
    # at most two lines, each cut to 80 characters: the remedy after them must survive the connect's cut
    shown = ", ".join(repr(ln[:80]) for ln in other[:2]) + (f" and {len(other) - 2} more" if len(other) > 2 else "")
    return (f"scheduler_options has a line that is not a {prefix} directive or a plain comment ({shown}): a shell "
            "command would run in the submit script and end the scheduler's reading of directives (on Slurm the "
            "partition and account directives come after it), another batch system's directive word may be read as "
            "this one's or ignored, and a directive needs a space after its word. Write each line as a directive "
            f"({prefix} …), as an option ({example}, written as {prefix} {example}), or as a comment (# …); a shell "
            "command belongs in env_setup")


def ssh_scheduler_options(opts: str | None, scheduler: str | None) -> str | None:
    """An SSH entry's `compute.scheduler_options` read leniently (the registry's, the local cache's): as
    `directive_lines` writes them, with any line that is not a directive dropped — it would end the header's directives
    in our submit script. The ingest refuses both a bare option and such a line (`defaults_extra_raw_problems`)."""
    return directive_lines(opts, scheduler)[0]


def _extra_terms_keys(extra: dict | None, key_map: dict | None) -> list[str]:
    """`defaults.extra` keys that would set the account or the partition behind hpc-bridge's own (and the block's
    terms): `account`/`partition` themselves, or the facility template's names for them (`compute.key_map`)."""
    names = {"account", "partition"} | {v for k, v in (key_map or {}).items() if k in ("account", "partition")}
    return sorted(k for k in (extra or {}) if k in names)


def _route_gpus(scheduler: object) -> bool:
    """Whether a route of `scheduler` sends its own default GPUs per node (hpc-bridge's Slurm template: the adapter's
    `route_gpus_per_node`); an unknown scheduler sends none."""
    ad = scheduler_named(scheduler)
    return ad is not None and ad.route_gpus_per_node


def defaults_extra_raw_problems(row: Any) -> list[str]:
    """The curator's check: a seed row's `defaults.extra` must not carry the account or the partition, and no
    `scheduler_options` (compute's, or extra's) may set them by directive (the client drops them on read, so they would
    be published only to be ignored)."""
    if not isinstance(row, dict):
        return []
    extra = (row.get("defaults") or {}).get("extra") if isinstance(row.get("defaults"), dict) else None
    compute: dict = row["compute"] if isinstance(row.get("compute"), dict) else {}
    key_map = compute.get("key_map")
    bad = _extra_terms_keys(extra if isinstance(extra, dict) else None, key_map if isinstance(key_map, dict) else None)
    problems = [f"defaults.extra sets {bad}: the account and the partition are ensure_endpoint_up's (account=, "
                "partition=) and defaults.partition, so the block's terms name them"] if bad else []
    sel = (row.get("defaults") or {}).get("select_options") if isinstance(row.get("defaults"), dict) else None
    if sel is not None and (why := select_options_problem(str(sel))):  # the client drops it on read: never publish it
        problems.append(f"defaults.{why}")
    elif sel is not None and (not adapter_for(compute.get("scheduler")).has_select or row.get("compute_mep_uuid")):
        # only hpc-bridge's own PBS template renders it: anywhere else it would be published only to be ignored
        problems.append("defaults.select_options is for an SSH entry on PBS (hpc-bridge's own PBS template writes it "
                        "into the block's select): a Slurm entry's resources are #SBATCH lines in "
                        "compute.scheduler_options, and a facility endpoint's template is its own")
    gpus = (row.get("defaults") or {}).get("gpus_per_node") if isinstance(row.get("defaults"), dict) else None
    if gpus is not None and (not _route_gpus(compute.get("scheduler")) or row.get("compute_mep_uuid")):
        # only hpc-bridge's own Slurm template sends it (terms.with_default_gpus): anywhere else, ignored
        problems.append("defaults.gpus_per_node is for an SSH entry on Slurm (hpc-bridge's own Slurm template asks it "
                        "as --gpus-per-node): a facility endpoint's template is its own (its GPU line goes in "
                        "defaults.extra's scheduler_options), and a PBS entry's GPUs are select_options' ngpus")
    extra_opts = extra.get("scheduler_options") if isinstance(extra, dict) else None
    opts = compute.get("scheduler_options")
    if isinstance(opts, str) and not row.get("compute_mep_uuid"):
        # an SSH entry's options reach hpc-bridge's own submit script: each line a directive, as the curator writes it
        # (the client prefixes a bare option and drops any other line; a facility endpoint's template is its own)
        written, rewrites, other = directive_lines(opts, compute.get("scheduler"))
        if rewrites:
            problems.append(f"compute.scheduler_options has a bare option ({rewrites[0][0][:120]!r}): write it as "
                            f"the directive {rewrites[0][1][:120]!r}")
        if other:
            problems.append("compute." + scheduler_options_problem(other, compute.get("scheduler")))
        # the terms check reads the lines as the script would carry them, and the refused ones the scheduler still
        # reads as directives (`#SLURM --account` on Slurm; an `#SBATCH` line is only a comment to qsub)
        sched = compute.get("scheduler")
        opts = "\n".join([*([written] if written else []),
                          *(ln for ln in other if read_as_directive(ln, sched if isinstance(sched, str) else None))]
                         ) or None
    ssh = not row.get("compute_mep_uuid")   # a facility endpoint's template sizes its own block: its size lines stay
    for where, o, size in (("compute.scheduler_options", opts, ssh),
                           ("defaults.extra.scheduler_options", extra_opts, False)):
        if isinstance(o, str) and (line := scheduler_terms_directive(o, size=size)):
            what = TERMS_WORDS[scheduler_terms_kind(line, size=size) or "account"]
            problems.append(f"{where} sets {what} ({line[:120]!r}): the block's terms must name them")
    return problems


def worker_env_problems(compute: Compute, mep_uuid: str | None = None) -> list[str]:
    """The curator's strict check of `worker_env` against env_setup (run at ingest; clients read leniently). `mep_uuid`:
    the entry's `compute_mep_uuid`: a `match` env_setup must be exactly `match_env_setup(mep_uuid)`."""
    we = compute.worker_env
    if we is None:
        return []
    problems = []
    if we.strategy not in WORKER_STRATEGIES:
        problems.append(f"worker_env.strategy {we.strategy!r} is not one of {list(WORKER_STRATEGIES)}")
    if we.verified_with is None:
        problems.append("worker_env.verified_with is missing (the facility endpoint version the entry was proven with)")
    segs = _install_segments(compute.env_setup)
    if not segs:
        problems.append("env_setup has no `pip install … globus-compute-endpoint…` command for worker_env to describe")
    elif we.strategy == "float" and not any(_upgrades(s) for s in segs):
        problems.append("worker_env.strategy 'float' needs `--upgrade` (or -U) on the globus-compute-endpoint install")
    elif we.strategy == "pin":
        if any(_upgrades(s) for s in segs):
            problems.append("worker_env.strategy 'pin' must not upgrade the install (it would float)")
        if not any(re.search(r"parsl==[0-9]", s) for s in segs):
            problems.append("worker_env.strategy 'pin' needs an explicit parsl==… on the install "
                            "(gce sets only a floor)")
    elif we.strategy == "match":
        if not mep_uuid:
            problems.append("worker_env.strategy 'match' reads a facility endpoint's user endpoints: the entry needs "
                            "its compute_mep_uuid")
        elif not compute.env_setup.startswith(facility_parsl_reader(mep_uuid) + "; "):
            problems.append("worker_env.strategy 'match' needs env_setup to start with the reader for its own "
                            f"facility endpoint, as facility_parsl_reader({mep_uuid!r}) writes it")
        elif compute.env_setup != match_env_setup(mep_uuid):
            problems.append("worker_env.strategy 'match' needs env_setup to be exactly "
                            f"match_env_setup({mep_uuid!r}): after the reader, its venv and its one install of "
                            '"parsl==$__hb_parsl", last, refusing the worker if it fails — nothing else may install, '
                            "upgrade or redirect parsl")
    return problems


def scratch_root_problem(scratch_root: str) -> str | None:
    """Why an SSH route's `scratch_root` would not land where it reads, or None. The session shell expands only a
    leading $HOME (or ${HOME}/, ~/), and the client puts the login name in for {user}/$USER/${USER}; any other `$VAR`
    (`$SCRATCH`, `$USERNAME`) is quoted literal — a directory named after the variable (review of #410, round 2).
    Checked where a configuration ENTERS (`binding._entry_from_written` for details= and the facilities.json rung;
    `scratch_root_raw_problems` at ingest), never on every read: a block an older plugin recorded in the ledger with
    such a root must stay reachable by a stop (round 3). A facility endpoint's top level is held to more
    (`_reachable`)."""
    rest = re.sub(r"^(?:\$HOME|\$\{HOME\}|~)(?=/|$)", "", with_user(scratch_root, "u"))
    if "$" not in rest:
        return None
    return (f"scratch_root {scratch_root!r} uses a variable the session shell would not expand: only a leading $HOME "
            "(or ${HOME}/, ~/) and the login name ({user}, $USER, ${USER}) are read — any other $VARIABLE would become "
            "a directory of that literal name; spell the path out")


def scratch_root_raw_problems(row: Any) -> list[str]:
    """The curator's check of a seed row's scratch_roots — its own compute's and its `personal:` block's
    (`scratch_root_problem`): a registry entry enters at ingest."""
    if not isinstance(row, dict):
        return []
    blocks = [("compute", row.get("compute"))]
    if isinstance(row.get("personal"), dict):
        blocks.append(("personal.compute", row["personal"].get("compute")))
    return [f"{where}.{why}" for where, block in blocks
            if isinstance(block, dict) and isinstance(block.get("scratch_root"), str)
            and (why := scratch_root_problem(block["scratch_root"]))]


class Compute(BaseModel):
    """Machine-invariant facts the plugin PINS — the user/agent cannot override these.

    Getting one wrong breaks the endpoint silently (e.g. the wrong `interface` means workers
    never phone home), so this is the same "look up, never infer" category as the UUIDs.
    """

    scheduler: Literal["slurm", "pbs", "lsf"]
    interface: str  # address_by_interface ifname (e.g. ib0)
    env_setup: str  # bash that puts globus-compute-endpoint on PATH (module + venv)
    scratch_root: str  # session-shell root on the shared filesystem; {user} templated
    endpoint_name: str | None = None  # None ⇒ derive hpc-bridge-<id> (never the bare collision name)
    # An SSH route's directory for hpc-bridge's own endpoint venv on the login node (`{venv}` is `<venv_dir>/gce-venv`,
    # the venvs `<venv_dir>/gce-venv-endpoint-<gce>-py<X.Y>`), on a filesystem the compute nodes also mount; {user}
    # templated, as scratch_root. None: `$HOME/hpc-bridge`. For a home too small for a venv (#324: TAMU ACES allows
    # 10,000 files in /home). HPC_BRIDGE_REMOTE_VENV still overrides it for a process.
    venv_dir: str | None = None

    @field_validator("venv_dir")
    @classmethod
    def _safe_venv_dir(cls, v: str | None) -> str | None:
        if v is None or not v.strip():
            return None
        if (why := venv_dir_problem(v)) is not None:
            raise ValueError(why)
        return v

    @field_validator("endpoint_name")
    @classmethod
    def _safe_endpoint_name(cls, v: str | None) -> str | None:
        # The name is spliced into a remote shell path (`cat > "$HOME/.globus_compute/<name>/…"`) where
        # `$(…)` and backticks EXECUTE — and the endpoint's own validator lets them through (found in
        # review). Same allowlist the harness/session naming uses.
        if v is not None and not SAFE_ENDPOINT_NAME.match(v):
            raise ValueError("endpoint_name must match [A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
        return v
    amqp_port: int = 443  # facilities firewall AMQPS 5671; 443 is the near-universal allowed port
    # Facility-MEP entries: what `{gce_version}` in env_setup resolves to — the version the facility's USER endpoint
    # process runs, which its template decides and which the metadata does not expose. "manager": the manager's
    # `endpoint_version` from metadata (Delta: the UEP runs the manager's code). "client": this client's SDK
    # version (Anvil: the template builds the UEP's environment at the client's SDK version — pinning the
    # manager's 4.12 there launched a 4.12 worker pool under a 4.16 UEP: `unrecognized arguments: --logconf`).
    # Or an explicit version string. Set from the live check that validates the entry.
    worker_version: str = "manager"
    # scheduler directives for the submit script's header (#SBATCH for Slurm, #PBS for PBS): on an SSH entry read as
    # directives (`ssh_scheduler_options`); a facility endpoint's are `defaults.extra`'s, for its own template
    scheduler_options: str | None = None
    # the compute nodes' proxy for outbound traffic (swarm phase 3, A8; ALCF Aurora/Polaris: http://proxy.alcf.anl.gov:
    # 3128): a swarm's counterparts and the login node's build of their venv use it — never a job script or a command
    node_proxy: str | None = None

    @field_validator("node_proxy")
    @classmethod
    def _safe_node_proxy(cls, v: str | None) -> str | None:
        return validate_node_proxy(v)
    # whether the compute nodes reach the exchange a job's steward reports to (hpc_bridge.stewards; vault
    # `Planned/Stewards.md` §10): `direct`; `proxy` (through `node_proxy`); `none` (never reached: no steward is ever
    # placed there). Unset is unknown, and unknown means try — through `node_proxy` if set, else direct: a steward that
    # cannot connect costs the payload nothing.
    node_exchange: Literal["direct", "proxy", "none"] | None = None
    # Facility-MEP entries only: renames for the user_endpoint_config keys hpc-bridge itself picks names for
    # (account/partition/walltime/max_workers_per_node/nodes_per_block/init_blocks/max_blocks/interface —
    # see MEPFacility.from_entry's `opts` dict). A facility's OWN template picks these names, case-sensitive,
    # and disagrees with ours and with each other: Delta/Anvil already match ours (empty map, no rename
    # needed). NeSI's reannz-slurm wants {"account": "ACCOUNT_ID", "walltime": "WALL_TIME"} — without the
    # first, EVERY submit fails outright (ACCOUNT_ID is schema-required); without the second, walltime is
    # silently dropped (additionalProperties: false) and every job silently runs at the facility's own
    # default. ALCF's Polaris/Crux reportedly want {"partition": "queue"}. A facility-specific key with NO
    # hpc-bridge equivalent (Anvil's qos, NeSI's MEM_PER_CPU/GPUS_PER_NODE) is not a rename — that's
    # `Defaults.extra`, passed through verbatim under the facility's own name already.
    # See docs/hpc-bridge-vault/Reference/MEP facilities survey.md and .../Planned/Endpoint reuse and MEP
    # integration.md (M3: "curate the allowed user_endpoint_config in the entry").
    key_map: dict[str, str] = Field(default_factory=dict)
    worker_env: WorkerEnv | None = None  # facility-MEP entries: see WorkerEnv

    @field_validator("worker_env", mode="wrap")
    @classmethod
    def _lenient_worker_env(cls, v: Any, handler: Any) -> WorkerEnv | None:
        # A malformed worker_env costs this facility its staleness check, never the whole entry.
        try:
            return handler(v)
        except (ValueError, TypeError):
            return None

    @field_validator("key_map")
    @classmethod
    def _known_rename_source(cls, v: dict[str, str]) -> dict[str, str]:
        bad = sorted(set(v) - MEP_RENAMEABLE_KEYS)
        if bad:
            raise ValueError(
                f"key_map can only rename hpc-bridge's own fixed UEC keys, got unknown source key(s) "
                f"{bad}: valid sources are {sorted(MEP_RENAMEABLE_KEYS)} (a facility-native key with no "
                "hpc-bridge equivalent belongs in defaults.extra, passed through verbatim, not key_map)"
            )
        return v


class Defaults(BaseModel):
    """Per-run tunables the agent/user MAY override at submit time via user_endpoint_config."""

    partition: str
    walltime: str = "00:30:00"
    max_workers_per_node: int = 2
    nodes_per_block: int = 1
    cpus_per_node: int | None = None  # PBSProProvider.cpus_per_node; Slurm ignores it
    # PBSProProvider.select_options: chunk resources parsl appends to its own `select=<nodes>:ncpus=<cpus_per_node>`
    # (`ngpus=4`, `system=polaris`), so the node count stays hpc-bridge's. Read leniently: one that would name the
    # count, the terms or ncpus is dropped (`select_options_problem`; the ingest refuses it). Slurm ignores it.
    select_options: str | None = None

    @field_validator("select_options")
    @classmethod
    def _chunk_only(cls, v: str | None) -> str | None:
        return None if v is None or select_options_problem(v) is not None else v
    # SlurmProvider.exclusive (Parsl defaults it to True: `#SBATCH --exclusive`, a WHOLE node). On a per-core
    # partition that is a node's worth of cores, which a per-job CPU cap can refuse forever — Expanse `shared`
    # (QOS max 127 CPUs/job, 128-core nodes): PENDING QOSMaxCpuPerJobLimit, 2026-10-06. None = Parsl's default.
    exclusive: bool | None = None
    # A Slurm SSH route's GPUs per node when the session asks none (hpc-bridge's own `#SBATCH --gpus-per-node`, as
    # gpus= sends it): a partition that refuses a job asking no GPU (Delta's GPU partitions) gets one by default, and
    # the terms count it. gpus=0 clears it; a refusal names it as the route's default. None: no GPU unless asked.
    gpus_per_node: int | None = Field(default=None, ge=1)
    init_blocks: int = 0  # blocks to pre-spawn; 0 = lazy (block on first task). A MEP entry sets 1 for a warm, low-latency block (its login-shape replacement)  # noqa: E501
    max_blocks: int = 1
    available_accelerators: int | list[str] | None = None
    # Facility-MEP entries only: extra `user_endpoint_config` keys the facility's own template consumes
    # (Anvil/Delta: qos, cores_per_node, exclusive, mem_per_node, scheduler_options, resource_specification…).
    # Passed through verbatim, then filtered against the facility's published schema at attach time.
    extra: dict[str, str | int | bool] | None = None
    # What the curator knows of each partition (PartitionShape: per-core or whole-node, the node's shape, per-job caps,
    # billing weights), so a curated facility needs no probe: the block's terms, its default slice on a per-core
    # partition and the validation of a resource request read it (hpc_bridge.resources). Read leniently: an unusable
    # row is dropped, never the entry.
    partitions: list[PartitionShape] | None = None

    @field_validator("partitions", mode="before")
    @classmethod
    def _lenient_partitions(cls, v: Any) -> list[PartitionShape] | None:
        if not isinstance(v, list):
            return None
        out: list[PartitionShape] = []
        for row in v:
            try:
                out.append(row if isinstance(row, PartitionShape) else PartitionShape.model_validate(row))
            except (ValueError, TypeError):
                continue
        return out or None

    # The queue the facility keeps for short tests (debug / interactive), by the partition a block is on:
    # {shared: debug, gpu: gpu-debug} — a lane for CPU blocks and one for GPU blocks, as a facility keeps them. Each
    # name is a row of `partitions` (the ingest refuses one that is not), so the terms can say the lane's limits and
    # its rate against the block's partition (hpc_bridge.queues). The terms only point at it: hpc-bridge never switches
    # a block's queue by itself. Read leniently: a pair that is not two partition names, or names one these defaults'
    # partitions do not describe (a personal route that replaces `partitions` but inherits this), is dropped, never the
    # entry.
    quick_partition: dict[str, str] | None = None

    @field_validator("quick_partition", mode="before")
    @classmethod
    def _lenient_quick(cls, v: Any) -> dict[str, str] | None:
        if not isinstance(v, dict):
            return None
        out = {k: q for k, q in v.items() if isinstance(k, str) and isinstance(q, str) and k != q
               and NAME.fullmatch(k) and NAME.fullmatch(q)}
        return out or None

    @model_validator(mode="after")
    def _quick_described(self) -> Defaults:
        if self.quick_partition:
            names = {p.name for p in self.partitions or ()}
            self.quick_partition = {k: q for k, q in self.quick_partition.items()
                                    if k in names and q in names} or None
        return self

    # The facility's allocation unit in Slurm's billing (models.AllocationUnits): how many billing units one unit of
    # its allocation is, and the unit's name on a partition with GPUs and on one without — NCSA Delta's
    # `{billing_per_unit: 1000, gpu: GPU-hours, cpu: core-hours}`. The terms quote a block's cost in it, its billing
    # beside it (hpc_bridge.terms), and the live runner reads a bill by it. None: billing units (or the allocation
    # listing's unit), as before. One number per facility: both routes inherit it. Read leniently: an unusable block is
    # dropped (billing units, never a wrong unit), never the entry; `allocation_units_raw_problems` is the strict check.
    allocation_units: AllocationUnits | None = None

    @field_validator("allocation_units", mode="before")
    @classmethod
    def _lenient_units(cls, v: Any) -> AllocationUnits | None:
        if isinstance(v, AllocationUnits):
            return v
        try:
            return AllocationUnits.model_validate(v)
        except (ValueError, TypeError):
            return None


def allocation_units_raw_problems(row: Any) -> list[str]:
    """The curator's check of a seed row's RAW `defaults.allocation_units` (and its personal route's), before the
    lenient read can forgive it: a mapping of `billing_per_unit` (a number above 0) and at least one of `gpu` / `cpu`
    (a unit's name, a few plain words). A block the client would drop — and quote billing units where the curator meant
    the allocation's unit — is refused at ingest."""
    def mapping(value: Any) -> dict[str, Any]:
        return value if isinstance(value, dict) else {}

    if not isinstance(row, dict):
        return []
    problems: list[str] = []
    for label, defaults in (("defaults", mapping(row.get("defaults"))),
                            ("personal.defaults", mapping(mapping(row.get("personal")).get("defaults")))):
        if "allocation_units" not in defaults:
            continue
        try:
            AllocationUnits.model_validate(defaults["allocation_units"])
        except (ValueError, TypeError) as exc:
            why = "; ".join(f"{'.'.join(map(str, e['loc'])) or 'it'}: {e['msg']}" for e in exc.errors()) \
                if isinstance(exc, ValidationError) else str(exc)
            problems.append(f"{label}.allocation_units = {shown(defaults['allocation_units'])} is not usable "
                            f"({why})"[:300])
    return problems


def node_proxy_raw_problems(row: Any) -> list[str]:
    """The curator's check of a seed row's node_proxy — its own compute's and its `personal:` block's
    (`models.node_proxy_problem`: http:// only): a registry entry enters at ingest; the client reads either form."""
    if not isinstance(row, dict):
        return []
    blocks = [("compute", row.get("compute"))]
    if isinstance(row.get("personal"), dict):
        blocks.append(("personal.compute", row["personal"].get("compute")))
    return [f"{where}.{why}" for where, block in blocks
            if isinstance(block, dict) and isinstance(block.get("node_proxy"), str)
            and (why := node_proxy_problem(block["node_proxy"]))]


def quick_partition_raw_problems(row: Any) -> list[str]:
    """The curator's check of a seed row's RAW `defaults.quick_partition` (and its personal route's), before the
    lenient read can forgive it: a mapping of partition names, each — the block's and its quick lane — a row of the
    route's `partitions`, so the terms can say the lane's limits and price it against the block's partition. A
    personal route is checked as it is read: its own mapping, or the entry's it inherits, against its own partitions,
    or the entry's it inherits (one that replaces `partitions` but inherits the mapping must still describe it)."""
    def mapping(value: Any) -> dict[str, Any]:
        return value if isinstance(value, dict) else {}

    if not isinstance(row, dict):
        return []
    top = mapping(row.get("defaults"))
    mine = mapping(mapping(row.get("personal")).get("defaults"))
    checks = [("defaults.quick_partition", top.get("quick_partition"), top.get("partitions"))]
    if "quick_partition" in mine or "partitions" in mine:   # else the personal route reads exactly the entry's
        label = "personal.defaults.quick_partition" + ("" if "quick_partition" in mine else
                                                       " (inherited from defaults)")
        checks.append((label, mine.get("quick_partition", top.get("quick_partition")),
                       mine.get("partitions", top.get("partitions"))))
    problems: list[str] = []
    for label, quick, rows in checks:
        if quick is None:
            continue
        if not isinstance(quick, dict) or not quick:
            problems.append(f"{label} must be a mapping of partition to quick-start partition")
            continue
        names = {r.get("name") for r in rows or () if isinstance(r, dict)}
        for k, q in quick.items():
            if not (isinstance(k, str) and isinstance(q, str) and NAME.fullmatch(k) and NAME.fullmatch(q)):
                problems.append(f"{label} {k!r}: {q!r} is not two partition names")
            elif k == q:
                problems.append(f"{label} {k!r} names itself")
            else:
                problems += [f"{label} names {n!r}, which is not a row of its partitions"
                             for n in (k, q) if n not in names]
    return problems


class PersonalRoute(BaseModel):
    """An entry's personal route (Planned/Facility routes, 2026-12-08): an endpoint hpc-bridge stands up over SSH,
    beside the facility's own multi-user endpoint that the entry's top-level fields describe.
    `CatalogEntry.route("personal")` puts these fields in place of the entry's: `compute` whole (client-side
    `{venv}`/`{user}` forms allowed, as on any SSH entry), `account_hint` where it sets one, `defaults` merged over the
    entry's (its `partitions` inherited; `extra`, the facility template's own keys, is not carried). `verified_on`:
    when a live free check (bootstrap, a scheduler read, teardown) last proved the route; None until one has."""

    ssh_host: str
    auth_method: Literal["ssh-key", "mfa-otp", "sfapi"] = "ssh-key"
    allocation: Allocation | None = None
    # where a user finds the account to charge on this route, when it differs from the facility route's (the login
    # shape can run a listing the facility route sends the user to their own SSH session for); None: the entry's
    account_hint: str | None = None
    compute: Compute
    defaults: dict[str, Any] = Field(default_factory=dict)
    verified_on: datetime.date | None = None


# A compute node's reach to the stewards' exchange: a fact of the facility, read by both routes from the entry's compute
# (`CatalogEntry.route`), since both write one facility home's counterpart.json.
NODE_REACH_KEYS = ("node_proxy", "node_exchange")


# What each route is, in the words a refusal names it by.
_ROUTE_WORDS = {"facility": "the facility's own multi-user endpoint",
                "personal": "your own endpoint, which hpc-bridge stands up over SSH"}


def route_can(shapes: tuple[str, ...]) -> str:
    """What a route can do, read from the shapes its endpoint serves (list_facilities' `can`): with a free login shape,
    everything hpc-bridge does; with the compute shape alone (a facility's multi-user endpoint: `MEPFacility`'s
    `supported_shapes`), compute only, and `route_limits`. Never a hand label (D2): a facility endpoint that ever serves
    a login shape reads as a full route. True whether the reach tools are on or off (HPC_BRIDGE_REACH, default off): the
    tools only they register — Jobs, campaigns, swarms — are named as theirs."""
    if "login" in shapes:
        return ("everything: free login-node commands (scheduler reads, balances), billed compute blocks, and a stop "
                "that cancels what hpc-bridge started; with the reach tools on (HPC_BRIDGE_REACH=1), also Jobs, "
                "campaigns that can abort, and swarms")
    return ("compute only: every command runs on a billed block, with no free login-node commands; "
            + route_limits(shapes))


def route_limits(shapes: tuple[str, ...]) -> str:
    """What a route with no login shape cannot do beyond running every command on a billed block — the limits a facility
    endpoint states up front (connect._connect_mep): its stop never cancels, and, with the reach tools on, campaigns
    only drain and Jobs and swarms are refused. "" where there is a login shape."""
    if "login" in shapes:
        return ""
    return ("a stop drains and never cancels; with the reach tools on (HPC_BRIDGE_REACH=1), campaigns run drain-only "
            "and Jobs and swarms are refused")


def shown(value: Any, cap: int = 40) -> str:
    """`value` as an agent-facing refusal quotes it: its repr, cut to `cap` characters and marked."""
    text = repr(value)
    return text if len(text) <= cap else text[:cap - 1] + "…"


class CatalogSummary(BaseModel):
    """The agent-safe view of an entry — identity only, no executable config or raw UUIDs."""

    subject: str
    id: str
    facility: str
    description: str
    display_name: str
    provenance: Literal["curated", "community", "scraped", "plugin-validated", "session"]
    # How a user gets in — the one thing a stranger must know before choosing (stranger's walk, 2026-09-03): each route
    # into the facility, with what it can do (from its shapes), what it needs, and whether it has been proven live
    # (`proven`, per route: the entry's own `last_validated` is not shown, since it does not cover a personal route).
    # Derived, never stored. `facility`: the facility runs the endpoint (zero SSH, but its identity mapping must
    # include you); `personal`: you need an account + SSH to the login host — key-based, or with a second factor at
    # every login (a passcode, or a push you approve) where the route's `auth_method` is `mfa-otp`.
    routes: list[RouteSummary]
    scheduler: str


# A catalog id (and facility_key): the derived endpoint name is hpc-bridge-<id>. Applied with `fullmatch` (`$` with
# `match` let a trailing newline through). A bring-your-own facility's name becomes its id, so connect_facility holds
# a new name to this rule before anything is probed or started (`facility_id_problem`).
_SAFE_SLUG = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
FACILITY_ID_WORDS = ("letters, digits, '.', '_' and '-', starting with a letter or a digit, at most 64 characters "
                     "(e.g. my-cluster)")
ACCOUNT_HINT_MAX = 200  # an account hint is one short line of agent-facing text
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


def facility_id_problem(name: Any) -> str | None:
    """Why `name` cannot be a facility's id (a bring-your-own facility's name, as connect_facility takes it), in plain
    words, or None. Every registry id and alias passes (tests/test_validate_agent_inputs.py reads the catalog)."""
    if isinstance(name, str) and _SAFE_SLUG.fullmatch(name):
        return None
    return f"{shown(name, 60)} cannot name a facility: a facility's name is {FACILITY_ID_WORDS}"


def facility_fingerprint(metadata: dict) -> dict[str, str | None]:
    """What a facility multi-user endpoint publishes about itself, reduced to what a registry entry is proven
    against: its endpoint and Python versions, and digests of its user template (+ schema) and its manager config.
    The manager's parsl is NOT published — a change there shows only in a live block (the re-prove), though a
    redeploy usually moves one of these too (2026-10-06: Delta's manager reports python 3.13.13, its UEP log the
    same)."""
    md = metadata or {}
    tmpl = str(md.get("user_config_template") or "")
    schema = json.dumps(md.get("user_config_schema") or {}, sort_keys=True, separators=(",", ":"))
    config = str(md.get("endpoint_config") or "")

    def digest(text: str) -> str | None:
        return hashlib.sha256(text.encode()).hexdigest() if text.strip() else None

    return {
        "endpoint_version": str(md.get("endpoint_version") or "").strip() or None,
        "python_version": str(md.get("python_version") or "").strip() or None,
        "template_sha256": digest(tmpl + "\n" + schema) if (tmpl.strip() or schema != "{}") else None,
        "config_sha256": digest(config),
    }


class Verification(BaseModel):
    """What the facility looked like when this entry was last proven live (a block ran and answered): the
    registry health check compares the facility's live metadata against it, and an attach warns when it moved.
    Facility-MEP entries; written by the re-prove tool, not by hand. An entry reached only over SSH (Perlmutter, Aurora,
    Sophia, DeltaAI) may carry `verified_on` alone, by hand: the date a free live check (bring-up on a login node, a
    scheduler read, teardown) proved its one route, as a `personal:` block's `verified_on` does (`_proven`). Read
    LENIENTLY, like WorkerEnv."""

    verified_on: datetime.date | None = None  # (not `on`: YAML 1.1 reads a bare `on:` key as boolean true)
    endpoint_version: str | None = None
    python_version: str | None = None
    template_sha256: str | None = None
    config_sha256: str | None = None
    # what the worker reported on that run (free text, for the record), e.g. "py3.13.12 dill0.3.9 on a000"
    worker: str | None = None

    @field_validator("endpoint_version", "python_version")
    @classmethod
    def _version(cls, v: str | None) -> str | None:
        v = (v or "").strip()
        return v.lstrip("vV") if _VERSION.match(v) else None

    @field_validator("template_sha256", "config_sha256")
    @classmethod
    def _sha(cls, v: str | None) -> str | None:
        v = (v or "").strip().lower()
        return v if _SHA256.match(v) else None

    @field_validator("worker")
    @classmethod
    def _short(cls, v: str | None) -> str | None:
        return (v or "").strip()[:200] or None


class CatalogEntry(BaseModel):
    """One machine. A superset of MachineProfile; `profile_kwargs()` is the binding seam."""

    # identity
    id: str
    facility_key: str  # short slug for the subject, e.g. "purdue" (distinct from display `facility`)
    facility: str  # display, e.g. "Purdue / ACCESS"
    description: str
    display_name: str

    # identifiers (look up, never infer)
    compute_mep_uuid: str | None = None
    transfer_endpoint_uuid: str | None = None  # Globus Transfer (not wired yet) — compute-only entries omit it

    # access
    ssh_host: str | None = None  # None ⇒ a MEP entry (dispatch-only, no SSH); an SSH-bootstrap entry MUST set it
    # ssh-key and mfa-otp are read (connect's code handoff, the teardown gate, what a route needs); sfapi is reserved
    auth_method: Literal["ssh-key", "mfa-otp", "sfapi"] = "ssh-key"

    allocation: Allocation | None = None  # a facility may have no auto-listable allocation tool
    # Whether a scheduler block needs an --account to charge. False for an unmetered machine whose
    # scheduler doesn't enforce accounting (e.g. the lab cluster) — then the agent must NOT be sent
    # hunting for an allocation; it may confirm spend and proceed without one.
    account_required: bool = True
    # Where a user finds the account to charge (the facility's own words or tool), e.g. "your ACCESS project id,
    # lowercased (e.g. abc123456)". Agent-facing: the spend question and connect_facility carry it. Optional, and read
    # LENIENTLY (a malformed one is dropped, never the entry); a plugin before it ignores the key.
    account_hint: str | None = None
    compute: Compute
    defaults: Defaults

    # trust / provenance
    provenance: Literal["curated", "community", "scraped", "plugin-validated", "session"] = "curated"
    last_validated: datetime.date
    verification: Verification | None = None  # facility-MEP entries, or an SSH entry's free check: see Verification
    # The personal route beside a facility endpoint (see PersonalRoute; `route`). Read LENIENTLY, like WorkerEnv: a
    # block this client cannot read, or whose route breaks a rule, costs the facility that route, never the entry — the
    # facility route stays (`_personal_route_holds`). `personal_raw_problems` is the strict check, run at ingest.
    personal: PersonalRoute | None = None
    # The facility a route derived by `route("personal")` belongs to — its registry (id, subject) — so the env presets
    # can name it by the machine's id (binding._names_machine). Private: never stored, published or recorded.
    _facility: tuple[str, str] | None = PrivateAttr(default=None)

    @field_validator("verification", mode="wrap")
    @classmethod
    def _lenient_verification(cls, v: Any, handler: Any) -> Verification | None:
        # A malformed block costs this facility its drift check, never the whole entry (every plugin reads these).
        try:
            return handler(v)
        except (ValueError, TypeError):
            return None

    @field_validator("personal", mode="wrap")
    @classmethod
    def _lenient_personal(cls, v: Any, handler: Any) -> PersonalRoute | None:
        try:
            return handler(v)
        except (ValueError, TypeError):
            return None

    @field_validator("account_hint", mode="before")
    @classmethod
    def _lenient_hint(cls, v: Any) -> str | None:
        # One line of plain text, bounded: control and format characters (ESC/ANSI, NUL, bidi, zero-width) are dropped
        # and line breaks become spaces; anything not text costs the facility its hint, never the entry.
        if not isinstance(v, str):
            return None
        text = " ".join("".join(" " if unicodedata.category(ch) in ("Zl", "Zp") else ch
                                for ch in v if unicodedata.category(ch) not in ("Cc", "Cf") or ch in "\t\n\r").split())
        text = text.replace('"', "'").replace("`", "'").replace("<", "").replace(">", "")
        return text[:ACCOUNT_HINT_MAX] or None

    @field_validator("ssh_host")
    @classmethod
    def _safe_host(cls, v: str | None) -> str | None:
        return None if v is None else validate_host(v)  # a registry entry's host reaches ssh's argv (review 2026-09-04)

    @field_validator("id", "facility_key")
    @classmethod
    def _safe_slug(cls, v: str) -> str:
        if not _SAFE_SLUG.fullmatch(v or ""):
            raise ValueError(f"invalid id/facility_key {v!r}: letters, digits, '.', '_', '-' only "
                             "(it names the endpoint)")
        return v

    @field_validator("compute_mep_uuid", "transfer_endpoint_uuid")
    @classmethod
    def _valid_uuid(cls, v: str | None) -> str | None:
        if v is None:
            return v
        return str(uuid.UUID(v))  # normalize to canonical lowercase hyphenated form

    @model_validator(mode="after")
    def _no_terms_in_extra(self) -> CatalogEntry:
        """Read leniently: an account or partition in `defaults.extra` (or the template's name for one), or a
        `scheduler_options` directive setting one (compute's or extra's), would reach the facility past
        ensure_endpoint_up's choice and the block's terms — drop it (the key, or the directive line), keep the entry.
        The ingest refuses them (`defaults_extra_raw_problems`).

        An SSH entry's `compute.scheduler_options` reach hpc-bridge's own submit script: they are read as directives
        first (`ssh_scheduler_options`: a bare option prefixed, any other non-directive line dropped), so the account
        and queue check reads the lines the script carries — a bare "-A x" is "#PBS -A x" there. A facility endpoint's
        options go to the facility's own template, which hpc-bridge does not rewrite."""
        if self.compute_mep_uuid is None and self.compute.scheduler_options is not None:
            self.compute.scheduler_options = ssh_scheduler_options(self.compute.scheduler_options,
                                                                   self.compute.scheduler)
        bad = _extra_terms_keys(self.defaults.extra, self.compute.key_map)
        if bad and self.defaults.extra is not None:
            self.defaults.extra = {k: v for k, v in self.defaults.extra.items() if k not in bad}
        # an SSH entry's size lines go too (hpc-bridge sizes its own blocks, so the terms name the size); a facility
        # endpoint's template sizes its own, and its lines are read into the terms (resources.options_size)
        ssh = self.compute_mep_uuid is None
        if scheduler_terms_directive(self.compute.scheduler_options, size=ssh):
            self.compute.scheduler_options = _without_terms_directives(self.compute.scheduler_options, size=ssh)
        extra_opts = (self.defaults.extra or {}).get("scheduler_options")
        if (isinstance(extra_opts, str) and scheduler_terms_directive(extra_opts, size=False)
                and self.defaults.extra is not None):
            kept = _without_terms_directives(extra_opts, size=False)
            self.defaults.extra = {k: v for k, v in self.defaults.extra.items() if k != "scheduler_options"}
            if kept:
                self.defaults.extra["scheduler_options"] = kept
        return self

    @model_validator(mode="after")
    def _reachable(self) -> CatalogEntry:
        """An entry must be reachable, by exactly one reach at its top level: a facility MEP to dispatch to, or an SSH
        host to bootstrap.

        `ssh_host` is optional (MEP entries have none), so this guards the failure mode that optionality opens — a
        non-MEP entry that silently omits `ssh_host` and only fails, opaquely, at connect time. A facility reached both
        ways keeps its facility endpoint at the top level and its SSH route in a `personal:` block (Planned/Facility
        routes, 2026-12-08): a top-level `ssh_host` beside `compute_mep_uuid` is refused — nothing ever reached it
        (`binding._facility_from_entry` builds the facility endpoint from such an entry) — and so is a `personal:` block
        on an entry reached only over SSH, whose top level already is its one personal route.
        """
        if self.compute_mep_uuid is None and self.ssh_host is None:
            raise ValueError(
                "a catalog entry needs a reach: set compute_mep_uuid (facility MEP) "
                "or ssh_host (SSH bootstrap)"
            )
        if self.compute_mep_uuid is not None and self.ssh_host is not None:
            raise ValueError(
                "a catalog entry with compute_mep_uuid (the facility's own endpoint) takes its SSH route in a "
                "`personal:` block (ssh_host, auth_method, allocation, compute, defaults), not a top-level ssh_host"
            )
        if self.compute_mep_uuid is None and self.personal is not None:
            raise ValueError(
                "a `personal:` block is the SSH route beside a facility endpoint (compute_mep_uuid): an entry reached "
                "only over SSH keeps its ssh_host at the top level, which is its one personal route"
            )
        if self.compute_mep_uuid is not None:
            # The top level of an entry with a MEP is its facility route, consumed with NO SSH (found in review: a
            # dual-reach entry shipped literal templates to the worker; its SSH side lives in `personal:` now).
            # A MEP entry is consumed with NO SSH, so there is no login name to resolve `{user}`
            # and no client-managed venv for `{venv}` — the facility maps our identity to a local
            # account we never learn. Those tokens would reach the worker LITERALLY. Such an entry
            # must use worker-side forms ($HOME, $USER) that the mapped user's shell expands.
            for field in ("env_setup", "scratch_root"):
                val = getattr(self.compute, field)
                if "{user}" in val or "{venv}" in val:
                    raise ValueError(
                        f"compute.{field} uses client-side templating ({{user}}/{{venv}}) but the top level is a "
                        "facility endpoint (compute_mep_uuid), reached with no SSH: nothing can resolve it — use "
                        "worker-side forms ($HOME for scratch_root; $HOME/$USER in env_setup); an SSH route's own "
                        "forms belong in its `personal:` block"
                    )
            if self.compute.venv_dir is not None:
                raise ValueError(
                    "compute.venv_dir is where hpc-bridge builds its own endpoint venv over SSH, but the top level "
                    "is a facility endpoint (compute_mep_uuid), which builds none: an SSH route's venv_dir belongs in "
                    "its `personal:` block's compute"
                )
            # scratch_root is spliced into the session-shell wrapper by `Session.quoted_state_dir`,
            # which expands ONLY a leading $HOME/ (or ${HOME}/, ~/); any other `$VAR` — `$USER`
            # included — is shell-quoted LITERAL, so `/scratch/$USER/…` would create a directory
            # literally named `$USER`. Catch it at validation, not at the first run_shell.
            sr = self.compute.scratch_root
            home_rel = any(sr.startswith(p) for p in ("$HOME/", "${HOME}/", "~/"))
            rest = sr.split("/", 1)[1] if home_rel and "/" in sr else sr
            if not ((home_rel and "$" not in rest) or (sr.startswith("/") and "$" not in sr)):
                raise ValueError(
                    f"compute.scratch_root {sr!r} on a MEP-only entry must be $HOME/… (or an absolute "
                    "path with no $VAR): only a leading $HOME expands on the worker — $USER or any "
                    "other variable would be quoted literal by the session shell"
                )
        return self

    @model_validator(mode="after")
    def _personal_route_holds(self) -> CatalogEntry:
        """Every rule of an SSH entry holds for the personal route: it is built (`route`) and validated as one. A block
        whose route breaks a rule is dropped here — read leniently, the facility route stays — and refused at ingest
        (`personal_raw_problems`)."""
        if self.personal is not None:
            try:
                self.route("personal")
            except (ValueError, TypeError):
                self.personal = None
        return self

    @property
    def subject(self) -> str:
        return f"{self.facility_key}:{self.id}"

    def route_name(self) -> RouteName:
        """The route this single-route entry is: a facility's own multi-user endpoint, or an endpoint over SSH."""
        return "facility" if self.compute_mep_uuid else "personal"

    def facility_names(self) -> tuple[str, str]:
        """The registry id and subject of the facility this route belongs to: for a personal route derived from a
        two-route entry, that entry's (`route`); else its own."""
        return self._facility or (self.id, self.subject)

    def routes(self) -> tuple[RouteName, ...]:
        """The routes into this facility, the facility's own endpoint first: ("facility", "personal") with a personal
        block, ("facility",) for its multi-user endpoint alone, ("personal",) for an entry reached only over SSH
        (Expanse, a cluster you bring)."""
        if self.compute_mep_uuid is None:
            return ("personal",)
        return ("facility", "personal") if self.personal is not None else ("facility",)

    def route_problem(self, name: Any) -> str | None:
        """Why `name` is not one of this facility's routes, naming the ones it has; None when it is."""
        routes = self.routes()
        if name in routes:
            return None
        offered = " and ".join(f"'{r}' ({_ROUTE_WORDS[r]})" for r in routes)
        return (f"{self.id!r} has no {shown(name)} route: its "
                + ("routes are " if len(routes) > 1 else "one route is ") + offered)

    def route(self, name: str) -> CatalogEntry:
        """One route into this facility, as a plain single-route entry that everything downstream reads as before
        (`binding._facility_from_entry`, `profile_from_catalog_entry`, the ledger's record of a block, the health
        check). An entry with one route is its own route. `facility`: the entry without its `personal` block.
        `personal`: the block's fields in place of the entry's, `compute_mep_uuid` empty, `defaults` merged over the
        entry's (`partitions` inherited; `extra`, the facility template's own keys, left behind), no `verification`
        (the facility endpoint's), and an id of its own — `<id>-personal` — so ledgers, envelopes, the session's spend
        and the endpoint name (`hpc-bridge-<id>-personal`) never mix the two routes. Raises ValueError (`route_problem`)
        for a route the facility does not offer; validated as any entry is, so every rule holds per route."""
        if (why := self.route_problem(name)) is not None:
            raise ValueError(why)
        if self.personal is None:
            return self
        if name == "facility":
            return self.model_copy(update={"personal": None}, deep=True)
        p = self.personal
        rid = f"{self.id}-personal"
        raw = self.model_dump(mode="json", exclude={"personal", "verification"})
        compute = p.compute.model_dump(mode="json")
        # how a compute node reaches the stewards' exchange is the FACILITY's: both routes write ONE facility home's
        # counterpart.json (node_install.node_config), so the entry's own value stands for both (PR #383, review round
        # 1: the last install had won); `personal_raw_problems` refuses a personal one that differs
        for key in NODE_REACH_KEYS:
            if getattr(self.compute, key) is not None:
                compute[key] = getattr(self.compute, key)
        raw.update(
            id=rid, compute_mep_uuid=None, ssh_host=p.ssh_host, auth_method=p.auth_method,
            allocation=p.allocation.model_dump(mode="json") if p.allocation is not None else None,
            account_hint=p.account_hint if p.account_hint is not None else self.account_hint,
            compute=compute,
            defaults={**self.defaults.model_dump(mode="json", exclude={"extra"}), **p.defaults},
            # the endpoint's own title, as a bring-your-own entry's: its name (the facility's is its endpoint's)
            display_name=p.compute.endpoint_name or f"hpc-bridge-{rid}",
        )
        derived = CatalogEntry.model_validate(raw)
        derived._facility = (self.id, self.subject)
        return derived

    def _needs(self) -> str:
        """What a user must have to use this (single-route) entry's route. Over SSH it follows `auth_method`: an
        interactive login (`mfa-otp`) needs a second factor at every login — a one-time passcode (Expanse's TOTP,
        ALCF's MobilePASS+) or a push the user approves (NCSA's Duo) — answered in the user's own terminal; a key login
        (`ssh-key`), key-based SSH. `sfapi` is reserved — nothing reads it, so such a route is bootstrapped over SSH as
        `ssh-key`'s is — and says what `ssh-key` says."""
        if self.compute_mep_uuid:
            return (
                "zero SSH — the facility runs the endpoint; you need an account there with your Globus "
                "identity mapped to it (no account ⇒ a terminal NO ACCOUNT on first use, nothing billed). "
                "connect_facility only attaches: hpc-bridge has no login shape through this channel (the facility's "
                "login nodes are outside it), so no allocation list — the first billed block is where your access is "
                "actually tested"
            )
        if self.auth_method == "mfa-otp":
            return (
                f"SSH bootstrap on {self.ssh_host}: you need an account there, and its SSH login asks for a second "
                "factor every time (a one-time passcode from an authenticator app or token, or a push you approve). "
                "You sign in from your own terminal, which opens a shared connection hpc-bridge then reuses (login "
                "name, and key if you use one, from ~/.ssh/config, or HPC_BRIDGE_SSH_USER / HPC_BRIDGE_SSH_KEY); "
                "hpc-bridge stands up a personal endpoint once, then reconnects to it with no further SSH, though "
                "taking it down may ask for the second factor again"
            )
        return (
            f"SSH bootstrap on {self.ssh_host}: you need an account and key-based SSH there (login name and "
            "key from ~/.ssh/config, or HPC_BRIDGE_SSH_USER / HPC_BRIDGE_SSH_KEY); hpc-bridge stands up a "
            "personal endpoint once, then reuses it with no further SSH"
        )

    def _proven(self, name: str) -> str:
        """Whether route `name` has been proven live (RouteSummary.proven): a personal route by its own `verified_on`
        alone — never by the entry's dates, which are the facility endpoint's — the entry's top level by its re-prove
        (`verification.verified_on`), else by the curator's `last_validated`."""
        if name == "personal" and self.personal is not None:
            on = self.personal.verified_on
            return f"proven live on {on.isoformat()}" if on else "not yet proven live"
        on = self.verification.verified_on if self.verification is not None else None
        return f"proven live on {on.isoformat()}" if on else f"last validated {self.last_validated.isoformat()}"

    def route_summaries(self) -> list[RouteSummary]:
        """Each route with what it can do (read from the shapes its endpoint serves: `route_can`), what it needs,
        whether it has been proven live (`_proven`), and — where the registry names one for its default partition — the
        queue it keeps for short tests, in one line (queues.quick_start)."""
        out = []
        for name in self.routes():
            r = self.route(name)
            shapes = FACILITY_ENDPOINT_SHAPES if r.compute_mep_uuid else SHAPES
            quick = queues.quick_start(r.defaults.partition, r.defaults.quick_partition, r.defaults.partitions,
                                       word=adapter_for(r.compute.scheduler).queue_word)
            out.append(RouteSummary(route=name, can=route_can(shapes), needs=r._needs(), proven=self._proven(name),
                                    quick_start=quick))
        return out

    def summary(self) -> CatalogSummary:
        return CatalogSummary(
            subject=self.subject,
            id=self.id,
            facility=self.facility,
            description=self.description,
            display_name=self.display_name,
            provenance=self.provenance,
            routes=self.route_summaries(),
            scheduler=self.compute.scheduler,
        )

    def profile_kwargs(self) -> dict[str, Any]:
        """Constructor kwargs for MachineProfile (Plan 2 builds the profile from these).

        `account` is intentionally absent — it is per-user, from allocation selection.
        `worker_init` is absent — in the code it is derived as `= env_setup`.
        `ssh_host` is also absent — consumed by the transport layer (SshTarget) / facility
        selection, not MachineProfile. `init_blocks` is likewise absent — the SSH path derives
        eager start from the run mode (`@@EAGER@@`), and the MEP UEC builder reads
        `defaults.init_blocks` directly. `scheduler` IS passed through to the profile (the
        template dispatches on it), and so is `account_required` (the server's account floor reads it
        on an SSH facility as on a MEP). `auth_method` is absent too — the facility reads it
        (`binding._slurm_facility`), not the profile.
        """
        return {
            "name": self.id,
            "endpoint_name": self.compute.endpoint_name,
            "display_name": self.display_name,
            "env_setup": self.compute.env_setup,
            "interface": self.compute.interface,
            "partition": self.defaults.partition,
            "walltime": self.defaults.walltime,
            "max_workers_per_node": self.defaults.max_workers_per_node,
            "nodes_per_block": self.defaults.nodes_per_block,
            "max_blocks": self.defaults.max_blocks,
            "available_accelerators": self.defaults.available_accelerators,
            "amqp_port": self.compute.amqp_port,
            "scheduler_options": self.compute.scheduler_options,
            "node_proxy": self.compute.node_proxy,
            "node_exchange": self.compute.node_exchange,
            "scratch_root": self.compute.scratch_root,
            "scheduler": self.compute.scheduler,
            "cpus_per_node": self.defaults.cpus_per_node,
            "select_options": self.defaults.select_options,
            "exclusive": self.defaults.exclusive,
            "gpus_per_node": self.defaults.gpus_per_node,
            "account_required": self.account_required,
            "partitions": tuple(self.defaults.partitions or ()),
            "quick_partition": tuple(sorted((self.defaults.quick_partition or {}).items())),
            "allocation_units": self.defaults.allocation_units,
        }


def personal_raw_problems(row: Any) -> list[str]:
    """The curator's check of a seed row's RAW `personal` block, before the lenient read can forgive it: a mapping of
    PersonalRoute's own keys, on an entry whose top level is a facility endpoint, that builds a route every rule of an
    SSH entry holds for — and the raw checks an SSH entry's own fields get (its scheduler_options written as directives,
    its select_options, its partitions) run on the block. A key its `defaults` or `compute` do not have is refused too:
    a misspelt `partiton` would otherwise be dropped and the route silently take the facility's value. So is
    `defaults.extra`: the facility template's own keys, which hpc-bridge's own template never reads. A block the client
    would drop, and the route with it, is refused at ingest rather than published."""
    raw = row.get("personal") if isinstance(row, dict) else None
    if raw is None:
        return []
    if not isinstance(raw, dict):
        return [f"personal must be a mapping, got {type(raw).__name__}"]
    unknown = sorted(str(k) for k in set(raw) - set(PersonalRoute.model_fields))
    problems = [f"personal has unknown key(s) {unknown}"] if unknown else []
    for part, model in (("defaults", Defaults), ("compute", Compute)):
        block = raw.get(part)
        if isinstance(block, dict) and (typos := sorted(str(k) for k in set(block) - set(model.model_fields))):
            problems.append(f"personal.{part} has unknown key(s) {typos}")
    got_entry, got_own = row.get("compute"), raw.get("compute")
    entry_compute: dict[str, Any] = got_entry if isinstance(got_entry, dict) else {}
    own: dict[str, Any] = got_own if isinstance(got_own, dict) else {}
    for key in NODE_REACH_KEYS:
        if own.get(key) is not None and own.get(key) != entry_compute.get(key):
            problems.append(f"personal.compute.{key} {own.get(key)!r} is not the entry's "
                            f"({entry_compute.get(key)!r}): both routes write one facility home's counterpart.json — "
                            "set it on the entry's compute, which the personal route takes")
    if isinstance(raw.get("defaults"), dict) and "extra" in raw["defaults"]:
        problems.append("personal.defaults.extra is the facility template's own keys: a personal route runs "
                        "hpc-bridge's own template, which never reads them — take it out")
    if not row.get("compute_mep_uuid"):
        return problems + ["personal is the SSH route beside a facility endpoint: this entry has no compute_mep_uuid "
                           "(an entry reached only over SSH keeps ssh_host at its top level)"]
    try:
        top = CatalogEntry.model_validate({k: v for k, v in row.items() if k not in ("personal", "aliases")})
        top.model_copy(update={"personal": PersonalRoute.model_validate(raw)}).route("personal")
    except (ValueError, TypeError) as exc:
        return problems + [f"personal does not make a route: {exc}"[:400]]
    own = {"compute": raw.get("compute"), "defaults": raw.get("defaults") or {}}   # an SSH entry's row: no MEP uuid
    return problems + [f"personal: {p}" for p in (defaults_extra_raw_problems(own) + partitions_raw_problems(own)
                                                  + account_hint_raw_problems(raw.get("account_hint")))]
