"""Resource requests: a block's slice of a node, and what N nodes means (vault `Planned/Resource requests.md`).

A block used to be whole nodes, always: parsl's SlurmProvider writes `#SBATCH --exclusive` unless told otherwise, and on
the live Anvil run of 2026-10-24 a bring-your-own block on the per-core `shared` partition asked for an exclusive node,
queued for more than a day waiting for an idle one, and would have billed all 128 cores. The maintainer's decisions:

- D1. Ask for what you need: cores, memory and GPUs per node, and the node count. A whole node only when asked, or when
  the partition hands out only whole nodes.
- D2. N nodes is one shell over the whole allocation, like `salloc`: hpc-bridge's worker runs on the first node only,
  and the user's commands use `srun` / `mpiexec` across the N nodes; nodes not used still bill.
- D3. On a per-core partition with nothing asked, the spend question proposes a modest slice (a few cores and their
  memory) for the user to confirm or change. On a whole-node partition, it is a whole node.

The request lives in the compute shape's runtime config under hpc-bridge's names (`SIZE_KEYS`), persisted for the
session in `AppCtx.compute_choice` like the partition and account; each facility maps it only AT THE WIRE (its
`dispatch_uec`): hpc-bridge's own Slurm and PBS templates (facility/remote.py), a facility endpoint's own keys
(facility/mep.py). What a partition hands out — `models.PartitionShape`, from the login-node probe (`classify_slurm`,
`classify_pbs`) or the registry — decides the default slice, the validation and the cost estimate. Pure: no I/O.

What parsl does with it (read from the locked parsl 2026.8.10 and the 2026.10.x the endpoint venv takes — the same in
both; globus-compute-endpoint 4.18 passes every provider key through to the class, None values dropped):
- SlurmProvider `cores_per_node=C` → `#SBATCH --cpus-per-task=C` (floor(C / tasks_per_node), and HTEX always submits
  with tasks_per_node=1, so `--ntasks-per-node=1` and C cpus on each node), exporting PARSL_CORES; `mem_per_node=M`
  (an int, GB) → `#SBATCH --mem=Mg`, exporting PARSL_MEMORY_GB; `exclusive` → `#SBATCH --exclusive` (True by
  default); its `gpus_per_node` exists only from parsl 2026.04, so the GPU request is hpc-bridge's own
  `#SBATCH --gpus-per-node=G` in scheduler_options (any parsl).
- PBSProProvider writes `#PBS -l select=<nodes>:ncpus=<cpus_per_node><:select_options>`; it has no placement
  setting, so `place` goes only through scheduler_options (its template writes them after the select): `pbs_wire`.
- Launchers: SrunLauncher runs `srun --ntasks <nodes>` — a worker pool on EVERY node of the block, as a job step that
  holds the CPUs it was given (a user's own `srun` from inside it waits for them); SingleNodeLauncher starts
  <nodes> × tasks_per_node pools, all on the FIRST node; SimpleLauncher runs the command as is, once, in the batch
  script on the first node (it only logs a warning when nodes_per_block > 1). So a block of N > 1 nodes takes
  SimpleLauncher on both schedulers: one worker on the first node, in the batch step, from which `srun -N<N>` /
  `mpiexec` reach every node as from an `salloc` shell. One node keeps the launcher it had (SrunLauncher on Slurm,
  SingleNodeLauncher on PBS).
"""
from __future__ import annotations

import dataclasses
import math
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any, Literal

from .models import PartitionShape
from .sched_adapter import adapter_for

# The runtime config's keys for a block's size (hpc-bridge's names; parsl's for Slurm); nodes_per_block was always
# there.
NODES, CORES, MEM, GPUS, WHOLE = "nodes_per_block", "cores_per_node", "mem_per_node", "gpus_per_node", "exclusive"
SIZE_KEYS = (NODES, CORES, MEM, GPUS, WHOLE)
SLICE_KEYS = (CORES, MEM, GPUS, WHOLE)
# Batch row sizing: a block derived from a batch's rows runs exactly its slots + 1 workers — carried under this
# hpc-bridge key in the runtime config (part of the block's identity) and mapped to max_workers_per_node at the wire
# (facility/remote.py dispatch_uec); never a size of the terms.
WORKERS = "hpcb_workers"
# ensure_endpoint_up's argument -> the runtime config key it sets
ARG_KEYS = {"cores": CORES, "memory_gb": MEM, "gpus": GPUS, "nodes": NODES, "whole_node": WHOLE}
KEY_ARGS = {v: k for k, v in ARG_KEYS.items()}

DEFAULT_SLICE_CORES = 8        # D3: "a few cores" — and never more than half a node, nor a per-job cap allows
UNKNOWN_NODE_SLICE_CORES = 4   # the same when the node's core count is not known
MAX_COUNT = 100_000            # a sanity bound on every count (cores, GB, GPUs, nodes)
MIN_MEMORY_GB = 1 / 1024       # a memory under a megabyte is refused (no scheduler gives less; the terms said "0 GB")

Channel = Literal["ssh", "mep", "other"]


# ---- the request -----------------------------------------------------------------------------------------------------

def requested(cores: Any = None, memory_gb: Any = None, gpus: Any = None, nodes: Any = None,
              whole_node: Any = None) -> tuple[dict[str, Any], str | None]:
    """ensure_endpoint_up's resource arguments as runtime-config updates (None: the key is cleared), or why they are
    refused (nothing applied). Only what the call named is in the updates.

    - `whole_node=True` asks for whole nodes: it clears a slice's cores and memory unless `cores` comes with it (the
      validation then wants it equal to the node's count).
    - `whole_node=False` asks for a slice (the partition must give one).
    - `cores` / `memory_gb` without `whole_node` ask for a slice too: an earlier whole_node=True is cleared, so the
      partition decides (a whole-node partition refuses a slice).
    - `gpus=0` clears a GPU request.
    - `memory_gb` is a number, a fraction included (1.5 GB: review G4), sent in MB where the scheduler takes MB
      (`slurm_wire`, `pbs_wire`); the other counts are whole."""
    named = {k: v for k, v in (("cores", cores), ("memory_gb", memory_gb), ("gpus", gpus), ("nodes", nodes),
                               ("whole_node", whole_node)) if v is not None}
    for arg, v in named.items():
        if arg == "whole_node":
            if not isinstance(v, bool):
                return {}, f"invalid whole_node {v!r}: true or false"
            continue
        if arg == "memory_gb":   # NaN fails the range too; under a megabyte is no amount (review round 1: "0 GB")
            if isinstance(v, bool) or not isinstance(v, int | float) or not MIN_MEMORY_GB <= v <= MAX_COUNT:
                return {}, (f"invalid memory_gb {v!r}: GB, a number above 0 (1.5 is fine; at least 1 MB) and at most "
                            f"{MAX_COUNT}")
            continue
        if isinstance(v, bool) or not isinstance(v, int):
            return {}, f"invalid {arg} {v!r}: a whole number"
        low = 0 if arg == "gpus" else 1
        if not low <= v <= MAX_COUNT:
            return {}, f"invalid {arg} {v!r}: from {low} to {MAX_COUNT}"
    out: dict[str, Any] = {}
    if nodes is not None:
        out[NODES] = nodes
    if gpus is not None:
        out[GPUS] = gpus or None
    if whole_node is True:
        out[WHOLE] = True
        out[CORES] = cores
        if cores is None:
            out[MEM] = memory_gb
    elif whole_node is False:
        out[WHOLE] = False
    elif cores is not None or memory_gb is not None:
        out[WHOLE] = None   # a slice: the partition decides (an earlier whole_node=True does not stand)
    if cores is not None:
        out[CORES] = cores
    if memory_gb is not None:
        out[MEM] = memory_gb
    return out, None


def needs_new_template(request: Mapping[str, Any]) -> list[str]:
    """The size keys of a request (or the session's choice) only a template of this plugin renders (facility/remote.py
    `takes_resources`): cores, memory, GPUs, a slice (whole_node=False), more than one node. Whole nodes are what an
    older template asks for anyway."""
    asked = [k for k in (CORES, MEM, GPUS) if request.get(k) is not None]
    if request.get(WHOLE) is False:
        asked.append(WHOLE)
    if (_int(request.get(NODES)) or 1) > 1:
        asked.append(NODES)
    return asked


# ---- what the block gets ---------------------------------------------------------------------------------------------
#
# The rule behind every reading here (review round 1, 2026-10-24): the terms must never UNDERSTATE what the block can
# bill. Where the evidence is weak, the block is a whole node — parsl's default `--exclusive`, or the facility's own
# default size — never a slice and its SU. A slice is claimed only on all of it (review round 2): no `--exclusive` sent,
# to a template that renders it, on a partition known to hand out slices (`kind == "per_core"`). Anywhere else a slice
# the wire asks for (`wire_slice`) is the partition's own sharing to decide, and costed as the whole node it may be.

@dataclass(frozen=True)
class Size:
    """The block a runtime config asks for, read with what the partition hands out (`effective`)."""

    nodes: int = 1
    whole_node: bool | None = None   # True: whole nodes; False: a slice; None: the facility template's own default
    cores: int | None = None         # per node; a whole node: the node's count, when known
    memory_gb: float | None = None   # per node
    memory_default: bool = False     # the partition's default memory per core (DefMemPerCPU): no --mem is sent
    gpus: int | None = None          # per node: asked, or what the facility's own scheduler_options ask
    proposed: bool = False           # D3: hpc-bridge's default slice of a per-core partition (nothing was asked)
    by_partition: bool = False       # whole nodes because the partition hands out only whole nodes
    # the memory the wire asks for (GB), when any: a whole number goes as GB (parsl's mem_per_node), a fraction as MB
    # where hpc-bridge's own template sends it (`slurm_wire`, `pbs_wire`) — a facility template's GB key gets whole GB
    send_mem: float | None = None
    # the wire asks for a slice (no --exclusive; the cores and memory above) that the terms cannot claim: the partition
    # is not known to hand out slices, so its own sharing decides (whole_node None, costed as a whole node)
    wire_slice: bool = False
    # why whole nodes — or maybe whole nodes (None) — when nothing here asked for them: "parsl" (no exclusive sent:
    # parsl's default --exclusive), "old_template" (the same, on an endpoint whose template predates block sizes, on a
    # per-core partition), "options" (the facility's own scheduler_options ask for it: --exclusive, place=excl,
    # --core-spec), "unshared" (a slice asked, or a registry's `exclusive: false` sent, where the partition is not known
    # to hand one out)
    why_whole: str | None = None
    # The memory sent is above the cores' per-core memory share (`cores_for_memory`, the Anvil live test of 2026-11-10):
    # `cores` is raised to what the memory needs — the count Slurm raises the job to, so the request and its CPUs
    # agree — and these say from what (the cores asked) and at what share (MB per core). None: not raised.
    cores_asked: int | None = None
    share_mb: int | None = None
    # the walltime the facility's own scheduler_options set (`#SBATCH --time`, `#PBS -l walltime`; `options_size`),
    # in seconds: parsl's job script writes the config's own before them, so the terms count the longer of the two; 0,
    # one is set that cannot be read (`UNLIMITED`), so the most the block can bill is not known
    walltime_s: int | None = None
    # the CPUs the block's worker gets — every command and row on the block shares them — where a facility's template
    # sets them (facility/mep.py `block_size`: parsl's cores_per_node, Slurm's --cpus-per-task for the worker's step);
    # fewer than `cores` where the template binds the worker to less than the block holds (the Anvil field report of
    # 2026-12-09). None: not set there — the worker gets the block's own CPUs.
    usable_cpus: int | None = None

    def key(self) -> tuple[Any, ...]:
        """What the block holds, comparable: the same key is the same block whatever the config says."""
        return (self.nodes, self.whole_node, self.cores, self.memory_gb, self.gpus)


def _int(v: Any) -> int | None:
    if isinstance(v, bool) or v is None:
        return None
    try:
        n = int(v)
    except (TypeError, ValueError):
        return None
    return n if n > 0 else None


def _mem(v: Any) -> float | None:
    """A block's memory (GB) as the runtime config holds it: a number above 0, a fraction included (review G4)."""
    if isinstance(v, bool) or v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if f > 0 and math.isfinite(f) else None


def mem_mb(gb: float) -> int:
    """GB as the scheduler's MB, never less than asked."""
    return max(1, math.ceil(gb * 1024))


def whole_gb(gb: float) -> int:
    """GB as a template's whole-GB memory key takes it (parsl's mem_per_node): rounded UP, at least 1 — the ONE rule
    the terms (`effective`, channel "mep") and the facility endpoint's wire (facility/mep.py) share (review round 1:
    two rules had the terms say 2 GB while 3 were sent)."""
    return max(1, math.ceil(gb))


def tenth_down(gb: float) -> float:
    """GB to one decimal, never up: a memory hpc-bridge proposes or says for a partition's default per core is never
    more than the cores' share (8 × 1896 MB is 14.8125 GB: "15 GB" said back is over it — the Anvil live test of
    2026-11-10)."""
    return math.floor(gb * 10 + 1e-9) / 10


# ---- the per-core memory share ---------------------------------------------------------------------------------------
#
# The Anvil live test of 2026-11-10 (`shared`: Slurm 23.11, per-core billing, DefMemPerCPU=1896 MaxMemPerCPU=1896): a
# block of 8 cores and 15.5 GB went out as `--cpus-per-task=8 --mem=15872M`. 15872 MB is more than 8 × 1896, so Slurm's
# MaxMemPerCPU enforcement raised the job to 9 CPUs, and parsl's launcher `srun` died at once ("cpus-per-task set by
# two different environment variables SLURM_CPUS_PER_TASK=9 != SLURM_TRES_PER_TASK=cpu=8"): the block FAILED in 5 s,
# while its terms said 8 cores. The rule, on every path that sends a block's cores and memory (the SSH template's
# wire, a facility template's, a Jobs-mode job, a batch's derived block): where the partition's ENFORCED per-core share
# is known (MaxMemPerCPU), a memory above the cores' share raises the cores to ceil(memory / share) — what Slurm raises
# the job to and bills. The request and Slurm's own CPU count then agree (srun's check passes), and the terms say it
# and bill it. The other choice — hold the memory to the share and refuse — would make the user ask again for what the
# scheduler gives anyway: raising never fails at start and never understates. Three cases (round 2, from Anvil's live
# `scontrol show partition`):
# - (a) MaxMemPerCPU known: raise, and the terms state the billed cores;
# - (b) known to have none (scontrol showed MaxMemPerNode, or MaxMemPerCPU=UNLIMITED: Anvil's `gpu`, DefMemPerCPU=3750
#   alone): Slurm adds no CPUs for memory — no raise, no line. DefMemPerCPU alone NEVER raises cores: it only caps the
#   default proposal's memory (`_slice_memory`: at most cores × DefMemPerCPU, which stays under any equal cap);
# - (c) not known (a registry entry stating no cap, a discovery capture without the field): no raise, and the terms say
#   the scheduler may give and bill more cores than asked (`notices.spend._memory_cores_sentence`).
# On PBS, which adds no ncpus for memory by itself, the raise happens only where a registry entry states an enforced
# share (`max_mem_per_core_mb`): its probe never reads one.

def enforced_share_mb(shape: PartitionShape | None) -> int | None:
    """The ENFORCED per-core memory share of a partition — Slurm's MaxMemPerCPU from discovery, or a registry entry's
    `max_mem_per_core_mb` — or None. The one share the raise and the bill read (`cores_for_memory`, `billed_cores`).
    DefMemPerCPU is no such share: Slurm adds no CPUs for memory above it (Anvil's `gpu`, 2026-11-10)."""
    return shape.max_mem_per_core_mb if shape is not None else None


def share_unknown(shape: PartitionShape | None) -> bool:
    """Case (c): whether the partition's enforced per-core share is not known — neither read by discovery nor stated by
    the registry (`PartitionShape.max_mem_per_core_known`) — so a memory above the cores' share may still add cores."""
    return shape is None or (shape.max_mem_per_core_mb is None and not shape.max_mem_per_core_known)


def cores_for_memory(cores: int | None, memory_gb: float | None, shape: PartitionShape | None) -> int | None:
    """The cores a request of `cores` with `memory_gb` SENT holds on `shape`: raised to ceil(memory MB / share) where
    the memory is above the cores' enforced per-core share (`enforced_share_mb`), else `cores` as asked (no enforced
    share, no memory sent, no cores sent). The memory is read as the scheduler gets it (`mem_mb`: whole GB as
    `--mem=<GB>g` is that many MB too)."""
    share = enforced_share_mb(shape)
    if not cores or not memory_gb or not share:
        return cores
    return max(cores, math.ceil(mem_mb(memory_gb) / share))


def cores_cap(cores: int, nodes: int, shape: PartitionShape | None) -> str | None:
    """The first cap `cores` per node on `nodes` nodes is over on `shape`, in words — a node's cores, MaxCPUsPerNode,
    the QOS per-job cap — or None. A raised count (`cores_for_memory`) is checked against every one of them on every
    path that sends a block (review round of #253: a raise past MaxCPUsPerNode built a block that pends forever)."""
    if shape is None:
        return None
    if shape.cores and cores > shape.cores:
        return f"more than a node has ({shape.cores} cores)"
    if shape.max_cores_per_node and cores > shape.max_cores_per_node:
        return f"more than a job may use on one node (MaxCPUsPerNode={shape.max_cores_per_node})"
    if shape.max_cores_per_job and cores * nodes > shape.max_cores_per_job:
        return f"over the QOS cap of {shape.max_cores_per_job} cores per job"
    return None


def less_memory(nodes: int, shape: PartitionShape | None, word: str = "partition") -> str:
    """What to change when a memory's cores are over a cap: "ask for less memory (at most 14.8 GB per node holds within
    its caps) or another partition" — the most the enforced share gives the most cores any cap allows."""
    if shape is None:
        return f"ask for less memory, or another {word}"
    caps = [c for c in (shape.cores, shape.max_cores_per_node,
                        shape.max_cores_per_job // max(1, nodes) if shape.max_cores_per_job else None) if c]
    share = enforced_share_mb(shape)
    if caps and share:
        return (f"ask for less memory (at most {tenth_down(min(caps) * share / 1024):g} GB per node holds within its "
                f"caps) or another {word}")
    return f"ask for less memory, or another {word}"


def _cover(size: Size, shape: PartitionShape | None) -> Size:
    """`size` with its cores raised to its memory's share (`cores_for_memory`), where the wire sends both cores and
    memory (`send_mem`)."""
    held = cores_for_memory(size.cores, size.send_mem, shape)
    if held is None or size.cores is None or held <= size.cores:
        return size
    return dataclasses.replace(size, cores=held, cores_asked=size.cores, share_mb=enforced_share_mb(shape))


def memory_cores_words(size: Size, shape: PartitionShape | None, word: str = "partition", *,
                       billed: bool = True) -> str:
    """The raise, in hpc-bridge's words: "15.5 GB needs 9 cores' memory share on partition 'shared' (1896 MB each): 9
    cores are billed for that much memory, not the 8 asked" (`billed` False: "… are held …", where the terms cost the
    block otherwise — as the whole node its partition may give). Whether hpc-bridge's wire sends the raised count or
    the scheduler raises it (a memory the facility's template fixes), those are the cores billed. Empty when nothing
    was raised."""
    if size.cores_asked is None or not size.share_mb or size.memory_gb is None:
        return ""
    where = f"{word} {shape.name!r}" if shape is not None else f"this {word}"
    held = "are billed" if billed else "are held"
    return (f"{size.memory_gb:g} GB needs {size.cores} cores' memory share on {where} ({size.share_mb} MB each): "
            f"{size.cores} cores {held} for that much memory, not the {size.cores_asked} asked")


@dataclass(frozen=True)
class OptionsSize:
    """What a facility's own scheduler_options (or a PBS chunk's select_options) already ask of a block's size."""

    whole: bool = False
    gpus: int | None = None
    cores: int | None = None
    line: str | None = None   # the first such directive, as written
    mem_gb: float | None = None      # `--mem=<n>[KMGT]`, per node (a bare number is MB, as Slurm reads it)
    nodes: int | None = None         # `--nodes` / `-N` (the largest of a range or list); PBS `-l select` / `-l nodes`
    walltime_s: int | None = None    # `--time` / `-t` / `-l walltime`; 0, one that cannot be read (`UNLIMITED`)
    # the first line that sets a size read nowhere here — a memory per CPU or GPU, a CPU or task count, a PBS chunk of
    # its own: the block is the whole node it may be, never a slice
    unsized: str | None = None


# Anchored at a directive's start (review round 2): `--exclude=gpu007` is no `--exclusive`, `--mincpus=16` and
# `--job-name=x-c2` no `-c`. `--gres=gpu` with no count is one GPU; `--gpus-per-task` is per node (one task per node).
_OPT_GPUS = re.compile(r"(?:^|\s)(?:--gpus(?:-per-node|-per-task)?[= ]|-G\s*)(?:[A-Za-z0-9_.-]+:)?(\d+)")
_OPT_GRES = re.compile(r"(?:^|\s)--gres[= ](\S+)")
_OPT_CORES = re.compile(r"(?:^|\s)(?:--cpus-per-task[= ]|-c\s*)(\d+)|(?:(?<![A-Za-z0-9_-])|(?<=-l))ncpus=(\d+)")
# whole nodes: --exclusive (any form), --mem=0 (all of a node's memory), place=excl, and the core / thread
# specialisation — Slurm: "explicitly setting a job's specialized core value implicitly sets its --exclusive option"
_OPT_WHOLE = re.compile(r"(?:^|\s)(?:--exclusive|--core-spec|--thread-spec|-S\s*\d)|(?:^|\s)--mem(?:=|\s+)0(?:\s|$)"
                        r"|place=[a-z:]*excl")
# what an `#SBATCH` line sets that parsl's own lines do not override (review round 4): a memory where the config sends
# none (parsl writes `--mem` only for mem_per_node), a node count and a walltime (parsl writes its own BEFORE the
# template's lines); and the sizes nothing here reads
_OPT_MEM = re.compile(r"(?:^|\s)--mem(?:=|\s+)(\d+(?:\.\d+)?)([KMGT]?)B?(?=\s|$)", re.I)
_MEM_GB = {"K": 1 / 1024 ** 2, "M": 1 / 1024, "": 1 / 1024, "G": 1.0, "T": 1024.0}   # a bare number is MB (Slurm)
_OPT_NODES = re.compile(r"(?:^|\s)(?:--nodes[= ]|-N\s*)(\d[\d,-]*)")   # a count, a range or a list: the largest
_OPT_TIME = re.compile(r"(?:^|\s)(?:--time[= ]|-t\s*)(\S+)")
_OPT_UNSIZED = re.compile(r"(?:^|\s)(?:--mem-per-cpu|--mem-per-gpu|--cpus-per-gpu|--ntasks-per-node|--ntasks|--mincpus)"
                          r"(?:[= ]|$)|(?:^|\s)-n\s*\d")
# a `#PBS -l` resource list (`-l walltime=…`, `-lwalltime=…`, `-l select=1,walltime=…`): its walltime, and its own
# chunks (`select=N:…`, `nodes=N`) — parsl's script writes its `-l select` before the template's lines
_PBS_L = re.compile(r"(?:^|\s)-l\s*(\S+)")


def _gres_count(spec: str) -> int | None:
    """The GPUs per node of a `--gres` list (`gpu:a100:2,tmpfs:10`): a bare `gpu` (or `gpu:<type>`) is one."""
    total = None
    for item in spec.split(","):
        fields = item.strip().split(":")
        if fields[0] != "gpu":
            continue
        last = fields[-1].split("(")[0]
        total = (total or 0) + (int(last) if len(fields) > 1 and last.isdigit() else 1)
    return total


def options_size(options: str | None, select: str | None = None) -> OptionsSize:
    """The size directives a facility's own scheduler_options carry — Delta's `#SBATCH --gpus-per-node=1`, an older
    configuration's `--gres=gpu:1` or `--exclusive`, a `--core-spec` (whole nodes), a PBS `-l place=excl` /
    `-l ngpus=4` — and a PBS chunk's select_options (`ngpus=4`), so the terms name what the block really asks for.
    Also what such a line sets that the config's own value does not override (parsl/providers/slurm: the template's
    lines come after parsl's `--nodes`, `--time` and `--ntasks-per-node`, before its `--mem`; PBSPro's after its
    `-l select` and `-l walltime`): a memory, a node count (the most of them), a walltime (the longest; 0 where one
    cannot be read), a size read nowhere here (`unsized`). A space or a tab may follow the directive."""
    from .config import _parse_hhmmss

    whole, gpus, cores, first = False, None, None, None
    mem_gb: float | None = None
    nodes: int | None = None
    walltime: int | None = None
    unsized: str | None = None
    for raw in (options or "").splitlines():
        line = raw.strip()
        if not line.startswith("#"):
            continue
        parts = line.split(None, 1)   # a space or a tab after the directive
        body = parts[1] if len(parts) > 1 else ""
        times: list[str] = []
        if line[:7].upper() == "#SBATCH":
            if (m := _OPT_MEM.search(body)) and float(m.group(1)) > 0:
                mem_gb = float(m.group(1)) * _MEM_GB[m.group(2).upper()]
            if m := _OPT_NODES.search(body):
                nodes = max(nodes or 0, *(int(n) for n in re.findall(r"\d+", m.group(1))))
            times = _OPT_TIME.findall(body)
            if unsized is None and _OPT_UNSIZED.search(body):
                unsized = line
        elif line[:4].upper() == "#PBS":
            for spec in _PBS_L.findall(body):
                for name, _eq, value in (p.partition("=") for p in spec.split(",")):
                    if name == "walltime":
                        times.append(value)
                    elif name in ("select", "nodes", "nodect"):   # each chunk a node (never fewer: place=pack
                        # could put them on one); the chunk's own size is not read: the whole node it may be
                        count = sum(_lead_int(c) or 1 for c in value.split("+"))
                        nodes, unsized = max(nodes or 0, count), unsized or line
        for t in times:   # never the shorter: one that cannot be read leaves the walltime not known (0)
            s = _parse_hhmmss(t)
            walltime = 0 if s == 0 or walltime == 0 else max(walltime or 0, s)
        hit = False
        if _OPT_WHOLE.search(body):
            whole, hit = True, True
        for m in _OPT_GPUS.finditer(body):
            gpus, hit = int(m.group(1)), True
        for m in _OPT_GRES.finditer(body):
            if (n := _gres_count(m.group(1))) is not None:
                gpus, hit = n, True
        if m2 := re.search(r"(?<![A-Za-z0-9_])ngpus=(\d+)", body):
            gpus, hit = int(m2.group(1)), True
        if m3 := _OPT_CORES.search(body):
            cores, hit = int(m3.group(1) or m3.group(2)), True
        if hit and first is None:
            first = line
    for pair in (select or "").split(":"):
        name, _eq, value = pair.partition("=")
        if name.strip() == "ngpus" and value.strip().isdigit():
            gpus = int(value)
    return OptionsSize(whole=whole, gpus=gpus, cores=cores, line=first, mem_gb=mem_gb, nodes=nodes,
                       walltime_s=walltime, unsized=unsized)


def default_slice_cores(shape: PartitionShape | None, nodes: int = 1) -> int:
    """D3's "a few cores": DEFAULT_SLICE_CORES, never more than half a node (so a slice is a slice) or than a per-job
    cap allows for `nodes` nodes; UNKNOWN_NODE_SLICE_CORES when the node's size is not known."""
    if shape is None or shape.cores is None:
        cores = UNKNOWN_NODE_SLICE_CORES
    else:
        cores = min(DEFAULT_SLICE_CORES, max(1, shape.cores // 2))
    if shape is not None and shape.max_cores_per_node:
        cores = min(cores, shape.max_cores_per_node)
    if shape is not None and shape.max_cores_per_job:
        cores = min(cores, max(1, shape.max_cores_per_job // max(1, nodes)))
    return max(1, cores)


def _slice_memory(cores: int, shape: PartitionShape | None) -> tuple[float | None, bool, float | None]:
    """A slice's memory when none was asked: (GB, from the partition's default per core, the GB to send). With
    DefMemPerCPU known the scheduler gives cores × that on its own (nothing is sent: a larger --mem could make a site
    with MaxMemPerCPU charge more cores); else the node's memory per core, sent (a partition with no default per core
    may give a job the whole node's memory). Never above cores × DefMemPerCPU (the Anvil live test of 2026-11-10): the
    default is said to one decimal rounded DOWN (`tenth_down`: 8 × 1896 MB read "15 GB", which said back is over
    Anvil's equal MaxMemPerCPU), and a node's memory per core above a MaxMemPerCPU is held to it, so a proposal never
    raises cores. DefMemPerCPU caps the default only: it never raises cores (`enforced_share_mb`)."""
    if shape is None:
        return None, False, None
    if shape.mem_per_core_mb:
        return tenth_down(cores * shape.mem_per_core_mb / 1024), True, None
    if shape.memory_gb and shape.cores:
        gb = float(max(1, math.floor(cores * shape.memory_gb / shape.cores)))
        share = enforced_share_mb(shape)
        if share and mem_mb(gb) > cores * share:
            gb = tenth_down(cores * share / 1024)
        return gb, False, gb
    return None, False, None


def default_memory_mb(cores: int, shape: PartitionShape | None) -> int | None:
    """The memory a slice of `cores` holds when it asks for none, in the scheduler's MB, EXACTLY: cores × DefMemPerCPU,
    else the node's memory per core as `_slice_memory` proposes and sends it. Never the one-decimal GB `_slice_memory`
    says (`tenth_down`, rounded down for words): a rule that compares a memory with a floor reads this (the stewards'
    footprint rule — Delta's 1000 MB a core said 0.9 GB, under a 1 GB floor: the live sweep's dry run, 2026-12-16).
    None: not known."""
    if shape is not None and shape.mem_per_core_mb:
        return cores * shape.mem_per_core_mb
    gb = _slice_memory(cores, shape)[0]
    return mem_mb(gb) if gb else None


def with_block_memory(size: Size, shape: PartitionShape | None, scheduler: str, *, whole: bool = False) -> Size:
    """`size` asking its partition's block memory (`PartitionShape.block_memory_mb`: Delta's and Expanse's 2000 MB, the
    user's call of 2026-12-16, with stewards on: the facility's `block_memory`) where it is a slice — or one the wire
    asks for — that asks no memory and whose cores' default (`default_memory_mb`; no cores stated: one) is less; else
    `size`, the very object. Only where it is shown free: the block's rate is known with and without it and the same
    (`rate_of`: on Delta's `cpu` 2000 MB bills exactly one core's 1000, where 2 GB would bill 1024; on Expanse's
    `shared` a core with up to 2 GB is one SU) — a rate not known (None: Expanse's `debug`, its node not described)
    cannot show that, so nothing is added (PR #383's review round 2, F3). Never where an ENFORCED per-core share is
    known (`enforced_share_mb`): a memory over it raises the cores, which this never re-covers (F4). The memory is
    MB-exact on hpc-bridge's own template (`--mem=2000M`); `whole`: a facility's template takes whole GB (`whole_gb`,
    as it is sent). A memory asked, whole nodes, a size the facility decides, and a partition stating none are never
    touched: the terms and the wire read the same Size."""
    floor = shape.block_memory_mb if shape is not None else None
    if not floor or size.send_mem is not None or not (size.whole_node is False or size.wire_slice):
        return size
    if enforced_share_mb(shape) is not None:
        return size
    default = default_memory_mb(size.cores or 1, shape)
    if default is not None and default >= floor:
        return size
    gb = float(whole_gb(floor / 1024)) if whole else floor / 1024
    out = dataclasses.replace(size, memory_gb=gb, memory_default=False, send_mem=gb)
    before, after = rate_of(size, shape, scheduler), rate_of(out, shape, scheduler)
    if before is None or after is None:
        return size
    same = before[1] == after[1] and math.isclose(before[0], after[0], abs_tol=1e-9)
    return out if same else size


def _whole(nodes: int, shape: PartitionShape | None, gpus: int | None, **kw: Any) -> Size:
    """Whole nodes: the node's cores and memory where the partition's shape says them — never the cores asked or a
    `-c` in the options, which a whole node holds more than (review round 2)."""
    return Size(nodes=nodes, whole_node=True, cores=shape.cores if shape is not None else None,
                memory_gb=shape.memory_gb if shape is not None else None, gpus=gpus, **kw)


def effective(uec: Mapping[str, Any], shape: PartitionShape | None, *, channel: Channel, takes: bool | None = True,
              profile_cpus: int | None = None, scheduler: str | None = "slurm") -> Size:
    """What the block `uec` asks for gets, with what is known of its partition (`shape`) — never less than it bills:
    - whole nodes when asked (`exclusive` True), when the partition hands out only whole nodes, or when the facility's
      own scheduler_options ask for them (`--exclusive`, `--mem=0`, `--core-spec`, `place=excl`);
    - a slice only on all the evidence (review round 2): a partition known to hand out slices (`per_core`), and —
      * a facility endpoint (`mep`, `uec` being the keys it RECEIVES): `exclusive: false` reaching a template known
        to render it (`takes`);
      * hpc-bridge's own template (`ssh`), where it takes a size (`takes`): a slice asked (cores, memory, `exclusive`
        False), or — D3 — the proposed slice of a per-core partition;
    - a slice the wire asks for anywhere else (a partition not known to share nodes — Anvil's `standard` and `wide`,
      whose OverSubscribe says NO and which bill whole nodes; one the registry does not describe; a template not read)
      is the partition's own sharing to decide: None (`wire_slice`: the wire still asks for it), costed as a whole node;
    - otherwise Slurm's block is parsl's default WHOLE node (no `exclusive` is sent: `--exclusive`), PBS's its
      profile's ncpus on the queue's default placement (None), a facility endpoint's its template's own default (None,
      parsl's being the whole node);
    - anything else (local dev): nodes only.
    A node count or a walltime the facility's own scheduler_options set (`options_size`) stands over the config's
    (parsl writes its own lines before them): the most nodes are counted, and the walltime is carried
    (`Size.walltime_s`) for the terms to count the longer."""
    size = _sized(uec, shape, channel=channel, takes=takes, profile_cpus=profile_cpus, scheduler=scheduler)
    opts = options_size(uec.get("scheduler_options"))
    if channel == "other" or ((opts.nodes or 0) <= size.nodes and opts.walltime_s is None):
        return size
    return dataclasses.replace(size, nodes=max(size.nodes, opts.nodes or 0), walltime_s=opts.walltime_s)


def _sized(uec: Mapping[str, Any], shape: PartitionShape | None, *, channel: Channel, takes: bool | None,
           profile_cpus: int | None, scheduler: str | None) -> Size:
    """`effective`'s size of one node's worth, and its node count as the config sends it."""
    nodes = _int(uec.get(NODES)) or 1
    cores, mem = _int(uec.get(CORES)), _mem(uec.get(MEM))
    whole = uec.get(WHOLE)
    if channel == "other":
        return Size(nodes=nodes)
    opts = options_size(uec.get("scheduler_options"),
                        uec.get("select_options") if adapter_for(scheduler).has_select else None)
    gpus = _int(uec.get(GPUS)) or opts.gpus
    kind = shape.kind if shape is not None else None
    if whole is True or kind == "whole_node" or opts.whole:
        why = "options" if opts.whole and whole is not True and kind != "whole_node" else None
        return _whole(nodes, shape, gpus, by_partition=kind == "whole_node", why_whole=why)
    per_core = kind == "per_core"
    gb: float | None
    send: float | None
    if channel == "mep":
        if mem is not None:
            # a facility template's memory key takes whole GB (parsl's mem_per_node): a fraction goes rounded UP, and
            # the terms say what is sent — never less than asked (review G4)
            send = float(whole_gb(mem))
            gb, mem_default = send, False
        elif whole is False and per_core and cores and shape is not None and shape.mem_per_core_mb:
            gb, mem_default, send = tenth_down(cores * shape.mem_per_core_mb / 1024), True, None
        else:
            gb, mem_default, send = None, False, None
        if whole is False and per_core and takes is True:   # a slice reaches a template that renders it
            out = Size(nodes=nodes, whole_node=False, cores=cores or opts.cores, memory_gb=gb,
                       memory_default=mem_default, gpus=gpus, send_mem=send)
        else:
            out = Size(nodes=nodes, whole_node=None, cores=cores or opts.cores, memory_gb=gb, gpus=gpus,
                       send_mem=send, why_whole="unshared" if whole is False and takes is True else None)
        # the cores the template receives (never a `-c` of its own options) are raised to the memory's share, as the
        # facility's wire raises them (facility/mep.py `dispatch_uec`: the same `cores_for_memory`)
        return _cover(out, shape) if cores else out
    asked = cores is not None or mem is not None or whole is False
    if asked or (per_core and takes is True):
        proposed = cores is None and per_core and takes is True
        if proposed:
            cores = default_slice_cores(shape, nodes)
        if mem is not None:
            gb, mem_default, send = mem, False, mem
        elif cores is not None:
            gb, mem_default, send = _slice_memory(cores, shape)
        else:
            gb, mem_default, send = None, False, None
        if cores is None and profile_cpus:  # PBS: the profile's ncpus stands
            cores = profile_cpus
        # the wire sends these cores and memory: a memory above the cores' share raises the cores (`cores_for_memory`)
        if per_core:
            return _cover(Size(nodes=nodes, whole_node=False, cores=cores, memory_gb=gb, memory_default=mem_default,
                               gpus=gpus, proposed=proposed, send_mem=send), shape)
        # not known to hand out slices: asked for all the same (the user's request, or the registry's exclusive:
        # false), and the partition's own sharing decides what the block holds (review round 2: Expanse's `gpu` read
        # "a slice of the scheduler's default size", Anvil's `standard` would bill 128 cores for "8 cores")
        return _cover(Size(nodes=nodes, whole_node=None, cores=cores, memory_gb=gb, memory_default=mem_default,
                           gpus=gpus, send_mem=send, wire_slice=True, why_whole="unshared"), shape)
    if scheduler == "pbs":   # ncpus of the profile, on the queue's default placement: the queue decides
        return Size(nodes=nodes, whole_node=None, cores=profile_cpus, gpus=gpus)
    # nothing asks for a slice: parsl's SlurmProvider writes `#SBATCH --exclusive` by default — a whole node
    why_whole = "old_template" if per_core and takes is False else "parsl"
    return _whole(nodes, shape, gpus, why_whole=why_whole)


def billed_cores(size: Size, shape: PartitionShape | None) -> tuple[int | None, str]:
    """The cores a slice is charged for, and why when more than it holds: Slurm raises a job's CPUs to cover memory
    above MaxMemPerCPU and bills them (Anvil's `shared`), so a slice is charged max(cores, ceil(memory / the enforced
    share)), the share being `enforced_share_mb`'s — DefMemPerCPU alone adds no CPUs and is never counted (round 2,
    2026-11-10). A slice whose wire sends its cores beside its memory already holds that many (`effective` raises them:
    `Size.cores_asked`); this still counts a memory whose cores the wire does not send (a facility template's own core
    count). A whole node bills every core. A partition whose billing weighs memory itself (Mem=…) counts it there, not
    as cores."""
    if size.whole_node is not False:   # every core of the node: known only from the partition (review round 2)
        return (shape.cores if shape is not None else None), ""
    cores = size.cores
    if shape is None or (shape.billing or {}).get("mem_gb"):
        return cores, ""
    share = enforced_share_mb(shape)
    if cores and size.memory_gb and share and not size.memory_default:
        by_mem = math.ceil(mem_mb(size.memory_gb) / share)
        if by_mem > cores:
            return by_mem, (f"{size.memory_gb:g} GB at {share / 1024:.2f} GB per core counts as {by_mem} cores, which "
                            "bills when larger than the cores asked")
    return cores, ""


# ---- the validation --------------------------------------------------------------------------------------------------

def _n(count: float, unit: str) -> str:
    c = int(count) if float(count).is_integer() else count
    return f"{c:g} {unit}" + ("" if c == 1 or unit == "GB" else "s")


def _per_core_names(partitions: Iterable[PartitionShape], exclude: str | None) -> str:
    names = [p.name for p in partitions if p.kind == "per_core" and p.name != exclude]
    return ", ".join(names[:6]) if names else ""


def refusal(uec: Mapping[str, Any], shape: PartitionShape | None, *, named: Iterable[str], word: str = "partition",
            partitions: Iterable[PartitionShape] = (), channel: Channel = "ssh",
            chosen: Iterable[str] | None = None, defaulted: Iterable[str] = ()) -> str | None:
    """Why the block `uec` asks for cannot be what the call means, or None — read against what discovery or the registry
    saw (`shape`): a slice on a partition that hands out whole nodes only (on every channel: a facility's template
    cannot slice it either), whole_node=True with fewer cores than a node, more cores, memory or GPUs than a node has
    (GPUs: than its largest node has), more cores than MaxCPUsPerNode, more nodes than the partition has or lets a job
    have, over a QOS per-job cap (Expanse's `shared`: 127 cores per job on 128-core nodes — such a block pends forever),
    memory that counts as more cores than a node has. `named`: the size keys (and "partition") this call passed, so
    the refusal names what to change; a value nothing named is the session's earlier choice, or — `defaulted` — the
    route's own default, which the session never chose (Delta's personal route asks 1 GPU: "gpus=1 (this route's
    default …: gpus=0 clears it)"). `chosen`: the size keys the session chose (this call or an earlier one; default
    `named`) — a registry's `exclusive: false` default is no request for a slice, so a whole-node partition is not
    refused for it (the partition decides: whole nodes)."""
    named = set(named)
    chosen = named | set(chosen or ())
    defaulted = set(defaulted) - named
    nodes = _int(uec.get(NODES)) or 1
    cores, mem, gpus, whole = _int(uec.get(CORES)), _mem(uec.get(MEM)), _int(uec.get(GPUS)), uec.get(WHOLE)
    where = f"{word} {shape.name!r}" if shape is not None else f"this {word}"

    def arg(key: str) -> str:
        said = f"{KEY_ARGS[key]}={uec.get(key)!r}"
        if key in named:
            return said
        if key in defaulted:
            return said + (" (this route's default, not a choice made this session: gpus=0 clears it)" if key == GPUS
                           else " (this route's default, not a choice made this session)")
        return said + " (chosen earlier this session)"

    if whole is True and cores is not None:
        if shape is None or shape.cores is None:
            return (f"whole_node=True and {arg(CORES)} at once, and the node's core count on {where} is not known: "
                    "give one of them — whole_node=True for whole nodes, or cores= for a slice.")
        if cores < shape.cores:
            return (f"whole_node=True asks for every core of a node ({shape.cores} on {where}), and {arg(CORES)} for "
                    f"{cores}: give one of them — whole_node=True for the whole node, or cores= (without whole_node) "
                    "for a slice.")
    if shape is None:
        return None
    if shape.kind == "whole_node":
        slice_asked = ((whole is False and WHOLE in chosen)
                       or (cores is not None and CORES in chosen and (shape.cores is None or cores < shape.cores)))
        if slice_asked:
            # the user's own words: cores= when this call named it (on a facility endpoint hpc-bridge adds the
            # exclusive: false that makes it a slice), else whole_node=False
            what = (arg(CORES) if cores is not None and CORES in named else
                    arg(WHOLE) if whole is False and WHOLE in chosen else arg(CORES))
            others = _per_core_names(partitions, shape.name)
            return (f"{where} hands out whole nodes only ({shape.why or 'its scheduler settings say so'}): {what} asks "
                    f"for a slice, which would hold and bill the whole node there. Ask for whole_node=True on it, or "
                    + (f"a per-core {word} ({others})" if others else f"a per-core {word}") + ".")
    if cores is not None and shape.cores and cores > shape.cores:
        return f"{arg(CORES)} is more than a node of {where} has ({shape.cores} cores)."
    if cores is not None and shape.max_cores_per_node and cores > shape.max_cores_per_node:
        return (f"{arg(CORES)} is more than {where} lets a job use on one node "
                f"(MaxCPUsPerNode={shape.max_cores_per_node}): such a block pends and never starts.")
    if mem is not None and shape.memory_gb and mem > shape.memory_gb:
        return f"{arg(MEM)} is more than a node of {where} has ({shape.memory_gb:g} GB)."
    most_gpus = shape.node_gpus
    if gpus is not None and most_gpus is not None and gpus > most_gpus:
        return (f"{arg(GPUS)}: the nodes of {where} have no GPUs." if most_gpus == 0
                else f"{arg(GPUS)} is more than a node of {where} has ({most_gpus} GPUs).")
    if shape.nodes and nodes > shape.nodes:
        return f"{arg(NODES)} is more nodes than {where} has ({shape.nodes})."
    if shape.max_nodes_per_job and nodes > shape.max_nodes_per_job:
        return f"{arg(NODES)} is over the cap of {where}: at most {_n(shape.max_nodes_per_job, 'node')} per job."
    # the cores the block asks for: a memory above their per-core share raises them (`cores_for_memory`, as `effective`
    # does), the memory read as the wire sends it (a facility template's whole GB) — a memory asked alone, the
    # proposed slice's cores raised (the Anvil live test of 2026-11-10)
    sent = float(whole_gb(mem)) if mem and channel == "mep" else mem
    base = cores if cores is not None else (default_slice_cores(shape, nodes) if mem and channel == "ssh"
                                            and shape.kind == "per_core" else None)
    by_mem = cores_for_memory(base, sent, shape) if base and sent and whole is not True else cores
    raised = by_mem is not None and base is not None and by_mem > base
    if raised and by_mem is not None and (over := cores_cap(by_mem, nodes, shape)) is not None:
        # every cap, on the RAISED count (review round of #253: past MaxCPUsPerNode it pended forever)
        return (f"{arg(MEM)} counts as {by_mem} cores on {where} (its per-core memory share, "
                f"{enforced_share_mb(shape)} MB each), {over}: such a block pends and never starts. "
                f"{less_memory(nodes, shape, word).capitalize()}.")
    job_cores = shape.cores if whole is True or shape.kind == "whole_node" else by_mem
    if shape.max_cores_per_job and job_cores and job_cores * nodes > shape.max_cores_per_job:
        asked = f"{nodes} node{'s' if nodes > 1 else ''} × {job_cores} cores" if nodes > 1 else f"{job_cores} cores"
        why = (f" ({sent:g} GB needs {by_mem} cores' memory share, {enforced_share_mb(shape)} MB each)" if raised
               and sent is not None else "")
        return (f"{asked}{why} is over the QOS cap of {where}: at most {shape.max_cores_per_job} cores per job (a "
                f"block over it pends and never starts). Ask for fewer cores, less memory or fewer nodes.")
    if shape.max_gpus_per_job and gpus and gpus * nodes > shape.max_gpus_per_job:
        return f"{gpus * nodes} GPUs is over the QOS cap of {where}: at most {shape.max_gpus_per_job} GPUs per job."
    return None


# ---- the wire: hpc-bridge's own templates ----------------------------------------------------------------------------

def merge_select(base: str | None, mem: float | None, gpus: int | None) -> str | None:
    """A PBS chunk's resources (`select_options`) with the request's memory (GB; a fraction as its MB) and GPUs in
    place of any the profile had."""
    pairs = [p for p in (base or "").split(":") if p]
    pairs = [p for p in pairs if not (mem is not None and p.startswith("mem=")) and
             not (gpus is not None and p.startswith("ngpus="))]
    if mem is not None:
        pairs.append(f"mem={int(mem)}gb" if float(mem).is_integer() else f"mem={mem_mb(mem)}mb")
    if gpus is not None:
        pairs.append(f"ngpus={gpus}")
    return ":".join(pairs) or None


def _with_line(options: str | None, line: str) -> str:
    return f"{options.rstrip()}\n{line}" if options and options.strip() else line


def slurm_wire(uec: Mapping[str, Any], size: Size) -> dict[str, Any]:
    """The Slurm config hpc-bridge's template renders for `size`: `exclusive`, `cores_per_node`, `mem_per_node` (parsl's
    names) and the GPUs ASKED as hpc-bridge's own `#SBATCH --gpus-per-node` in scheduler_options. A whole node by
    parsl's default (or the facility's options) sends what the config had; a slice the terms cannot claim
    (`wire_slice`) is asked for all the same."""
    out = {k: v for k, v in uec.items() if k not in (CORES, MEM, GPUS)}
    if size.whole_node is True and size.why_whole is None:
        out[WHOLE] = True
    elif size.whole_node is False or size.wire_slice:
        out[WHOLE] = False
        if size.cores:
            out[CORES] = size.cores
        if size.send_mem and float(size.send_mem).is_integer():
            out[MEM] = int(size.send_mem)
        elif size.send_mem:   # parsl's mem_per_node takes whole GB: a fraction is asked as the MB it is (review G4)
            out["scheduler_options"] = _with_line(out.get("scheduler_options"),
                                                  f"#SBATCH --mem={mem_mb(size.send_mem)}M")
    if asked := _int(uec.get(GPUS)):
        out["scheduler_options"] = _with_line(out.get("scheduler_options"), f"#SBATCH --gpus-per-node={asked}")
    return out


# A whole-node PBS request — a job's, a swarm's, a block's — asks this placement: each chunk on a host
# of its own (scatter), no other job on it (excl). PBS counts a node's CPUs as it sees them: Polaris's 64 (32 cores × 2
# threads), Crux's 256 for 128 cores. So a chunk of the catalog's cores is part of a node to it, and `place=excl` alone
# — or the queue's default placement — packs several chunks on one host: a 10-node job on Polaris's debug-scaling ran
# on 5 hosts while the meter charged 10 (a user's agent, 2026-12-14). With it, the nodes asked are the hosts held, and
# the catalog's cores stay the physical count: the chunk's ncpus no longer decides how many hosts the job gets.
WHOLE_NODE_PLACE = "scatter:excl"


def slice_place(nodes: int, shape: PartitionShape | None) -> str | None:
    """The `place` a block's slice asks PBS for, if any: where the default place is exclusive it asks to share
    (`shape.place`), or it would hold, and may bill, the whole node; several are scattered over distinct nodes, which a
    free placement may pack onto one. Never place=excl."""
    share = shape.place if shape is not None and shape.place else None
    if nodes > 1:
        return "scatter:shared" if share else "scatter"
    return share


def pbs_wire(uec: Mapping[str, Any], size: Size, shape: PartitionShape | None) -> dict[str, Any]:
    """The PBS config hpc-bridge's template renders for `size`: ncpus (`cpus_per_node`), the chunk's memory and GPUs in
    `select_options`, and a `place` as a `#PBS -l place=` line after scheduler_options' own (parsl's PBSProProvider has
    no placement setting) — whole nodes WHOLE_NODE_PLACE however many, whatever their ncpus (a node's cores as the
    catalog says them are fewer than PBS counts on an SMT node: they never fill it), a slice `slice_place`. (What a
    submit_job slice asks is a follow-up of its own: vault `Planned/Resource requests.md`.)"""
    out = {k: v for k, v in uec.items() if k not in (CORES, MEM, GPUS, WHOLE)}
    place = None
    if size.whole_node is True:
        if size.cores and size.why_whole is None:
            out["cpus_per_node"] = size.cores
        place = WHOLE_NODE_PLACE
    elif size.whole_node is False or size.wire_slice:
        if size.cores:
            out["cpus_per_node"] = size.cores
        place = slice_place(size.nodes, shape)
    select = merge_select(uec.get("select_options"), size.send_mem if size.whole_node is False or size.wire_slice
                          else None,
                          _int(uec.get(GPUS)))
    if select is not None:
        out["select_options"] = select
    if place is not None:
        out["scheduler_options"] = _with_line(uec.get("scheduler_options"), f"#PBS -l place={place}")
    return out


# ---- the terms and the cost ------------------------------------------------------------------------------------------

# A facility may bill a job past its walltime: ALCF bills a job from its start to its end, and the end can come after
# the walltime (an observed 20-minute job charged 21 min 13 s). So every worst case hpc-bridge states or enforces counts
# each billed job this much past its walltime — flat, at every facility, on every scheduler (the user's decision of
# 2026-12-20). What a job has billed (the meter's charged, the session's clock) is the time it ran, and does not change.
CHARGE_ALLOWANCE_MIN = 3
CHARGE_ALLOWANCE_S = CHARGE_ALLOWANCE_MIN * 60.0
ALLOWANCE_WORDS = f"{CHARGE_ALLOWANCE_MIN} min a facility may bill past it"


def bill_bound_s(walltime_s: float) -> float:
    """The most one job with `walltime_s` seconds of walltime can bill, in seconds: the walltime plus
    CHARGE_ALLOWANCE_S."""
    return float(walltime_s) + CHARGE_ALLOWANCE_S


def billed_hours(walltime_s: float, min_charge_h: float | None = None) -> float:
    """The most one job with `walltime_s` seconds of walltime can be charged for, in hours: its walltime plus the charge
    allowance (`bill_bound_s`), never below the queue's minimum charge."""
    return max(bill_bound_s(walltime_s) / 3600, float(min_charge_h or 0.0))


def span(seconds: float) -> str:
    """A duration as the terms say it: `1 h`, `1 h 30 min`, `20 min`, `45 s`."""
    s = max(0, round(float(seconds)))
    h, rest = divmod(s, 3600)
    m, sec = divmod(rest, 60)
    out = [f"{h} h"] * bool(h) + [f"{m} min"] * bool(m) + [f"{sec} s"] * bool(sec)
    return " ".join(out) or "0 s"


def hours_words(walltime_s: float, min_charge_h: float | None = None) -> str:
    """How `billed_hours` is reached, as a basis says it: "(1 h walltime + 3 min a facility may bill past it)" — or,
    where the queue's minimum charge is more, "2 h (the queue's minimum charge, more than 1 h walltime + 3 min a
    facility may bill past it)"."""
    said = f"{span(walltime_s)} walltime + {ALLOWANCE_WORDS}"
    if min_charge_h and float(min_charge_h) * 3600 > bill_bound_s(walltime_s):
        return f"{span(float(min_charge_h) * 3600)} (the queue's minimum charge, more than {said})"
    return f"({said})"


def _hours(walltime_s: float) -> str:
    h = walltime_s / 3600
    return f"{h:.2f}".rstrip("0").rstrip(".") + " h"


def charge(size: Size, shape: PartitionShape | None, walltime_s: float) -> tuple[float, str] | None:
    """The most the block can be charged and how (`8 cores × 0.5 h`), where the partition's billing weights are known
    (Slurm's TRESBillingWeights), else None: summed — Slurm's default, and what a partition not known to bill otherwise
    is costed at — or, where the partition bills by PriorityFlags=MAX_TRES (`max_tres`: NCSA Delta), the largest of
    them (`max(64 cores × 31.25, 251.6 GB × 8, 4 GPUs × 500) × 1 h`). A `node` weight is added on top either way: Slurm
    counts the node-tied TRES in its MAX, so adding it never reads less. Never less than it can bill: a whole node — or
    a size its facility decides (None), costed as a whole node — counts every core, the node's memory and all its GPUs;
    a slice counts memory beyond the per-core share as cores (`billed_cores`), and says when no share is known that
    memory may bill too. None too where a weight's amount is not known (review round 2): a whole node of unknown cores,
    memory or GPU count is never costed as the cores asked, nor without its GPUs. The figure is rounded UP to the cent
    (review round 1 of the Delta shapes: 17 cores on gpuA40x4 for 15 minutes bill 132.8125; half-to-even quoted
    132.81)."""
    if shape is None or not shape.billing or walltime_s <= 0:
        return None
    w = shape.billing
    whole = size.whole_node is not False
    cores, why_cores = billed_cores(size, shape)
    mem = shape.memory_gb if whole else size.memory_gb
    gpus = gpus_held(size, shape) if whole else (size.gpus or 0)
    terms: list[tuple[float, float, str]] = []   # (amount, weight, unit)
    if w.get("cpu"):
        if not cores:
            return None
        terms.append((cores, w["cpu"], "core"))
    if w.get("mem_gb"):
        if mem is None:
            return None
        terms.append((mem, w["mem_gb"], "GB"))
    if w.get("gpu"):
        if gpus is None:   # a whole node's GPUs bill, and their count is not known
            return None
        if gpus:
            terms.append((gpus, w["gpu"], "GPU"))
    node_w = w.get("node") or 0.0
    if not terms and not node_w:
        return None
    by_max = shape.max_tres and len(terms) > 1   # MAX_TRES: the largest of them bills (one term is its own largest)
    weighed = [a * x for a, x, _u in terms]
    per_node = (max(weighed) if by_max else sum(weighed)) + node_w
    total = per_node * size.nodes * walltime_s / 3600
    said = [_n(a, u) + ("" if x == 1 else f" × {x:g}") for a, x, u in terms]
    if by_max:
        said = [f"max({', '.join(said)})"]
    parts = said + ([f"{node_w:g} per node"] if node_w else [])
    inner = parts[0] if len(parts) == 1 else "(" + " + ".join(parts) + ")"
    nodes = f"{size.nodes} nodes × " if size.nodes > 1 else ""
    basis = f"{nodes}{inner} × {_hours(walltime_s)}"
    if by_max:
        basis += " (Slurm's MAX_TRES: the largest of them bills)"
    if size.whole_node is None:
        basis = f"a whole node's worth, the most it can be: {basis}"
    if why_cores:
        basis += f" ({why_cores})"
    elif size.cores_asked is not None and size.whole_node is False:
        basis += f" ({memory_cores_words(size, shape)})"
    elif (size.whole_node is False and size.memory_gb and not size.memory_default and not w.get("mem_gb")
          and share_unknown(shape)):   # case (c): a cap may add cores; (b), none, adds nothing to say
        basis += " (memory beyond the cores' share may bill too: no per-core memory share is known)"
    return cents_up(total), basis


def in_units(cost: tuple[float, str], name: str, per: float) -> tuple[float, str]:
    """A block's most in billing units (`charge`'s figure and how) in its allocation's own unit `name`, `per` billing
    units to one (models.AllocationUnits: NCSA Delta's 1000 to a GPU-hour): the figure over `per`, rounded UP to the
    cent — never under the bill — and how, its billing beside it so the user can check it against the scheduler's:
    "max(…) × 0.25 h (…) = 125 billing units, 1000 per GPU-hour"."""
    billing, basis = cost
    one = name[:-1] if name.endswith("hours") else name
    return cents_up(billing / per), f"{basis} = {_plain(billing)} billing units, {_plain(per, 6)} per {one}"


def _plain(x: float, places: int = 2) -> str:
    """A figure written out in full to `places` decimals, no trailing zeros — never in exponent notation, which keeps
    six significant figures (a whole Delta `cpu` node for 48 hours bills 6183321.6: `:g` writes 6.18332e+06)."""
    return f"{x:.{places}f}".rstrip("0").rstrip(".")


def charge_fig(x: float) -> str:
    """A charge as the terms' words say it (the cost line: `terms.cost_words`, the block's line): rounded UP to the cent
    (`cents_up`) and written out in full (`_plain`) — never `:g`'s six significant figures, which read 123456.12 as
    "123456" and 2345678.5 as "2.34568e+06" (review of #426, m1)."""
    return _plain(cents_up(x))


def cents_up(x: float) -> float:
    """`x` rounded UP to the cent — a cost, or node-hours, as the terms say it: never under the bill (review round 1 of
    the Delta shapes: half-to-even quoted 132.81 for 132.8125). A float's own noise, under 1e-9, is not rounded up
    (1.1 × 3 h is 3.30, not 3.31)."""
    return math.ceil(x * 100 - 1e-9) / 100


def gpus_held(size: Size, shape: PartitionShape | None) -> int | None:
    """The GPUs a whole node — or a size its facility decides, which may be one — holds and bills: all of the largest
    node's, never the typical one's (`node_gpus`: a block may land there), at least those asked; None where the
    partition's GPU count is not known. A slice holds what it asks."""
    if size.whole_node is False:
        return size.gpus
    most = None if shape is None else (shape.max_gpus_per_node if shape.max_gpus_per_node is not None else shape.gpus)
    return None if most is None else max(size.gpus or 0, most)


BILLING_UNITS = "billing units"
NODE_HOURS = "node-hours"


def node_hours(shape: PartitionShape | None, scheduler: str) -> bool:
    """Whether a queue is counted in node-hours: a PBS queue that states no charge weights (ALCF's allocations are
    node-hours, and its cores would be a made-up rate: 208 a node-hour on Aurora)."""
    return not adapter_for(scheduler).states_billing and not (shape is not None and shape.billing)


def rate_of(size: Size, shape: PartitionShape | None, scheduler: str) -> tuple[float, str, str] | None:
    """THE rate rule — a job's task and a pool's block are each costed by it, and the meter counts
    by it (node_hours): (the billing an hour, its unit, how it is reached).
    1. The partition's charge weights, where they are known (`charge`), in billing units — read exactly: `charge`
       rounds its own figure to cents, which on a rate could read below the bill. Where the weights are known but an
       amount one weighs is not (a slice's memory on a partition that bills memory), the most it can be: a whole
       node's (review round 2 of the Delta shapes: a Job's slice on Delta's `cpu` was costed 8 an hour, "its CPUs, the
       default billing", where Slurm bills 8000); None where even that is not known.
    2. Else, on PBS, its nodes in node-hours (`node_hours`).
    3. Else Slurm's default billing: the CPUs the job holds (`billed_cores`: a memory above the per-core share counts
       as cores) × its nodes, in billing units.
    None: none of these is known (a whole node of a partition whose cores are not known)."""
    per = charge(size, shape, 3600.0)
    exact = charge(size, shape, 3600.0 * 1_000_000)
    if per is not None and exact is not None:
        return exact[0] / 1_000_000, BILLING_UNITS, per[1]
    if shape is not None and shape.billing:   # the weights are known: never the default billing's CPUs
        whole = _whole(size.nodes, shape, size.gpus)
        per, exact = charge(whole, shape, 3600.0), charge(whole, shape, 3600.0 * 1_000_000)
        if per is None or exact is None:
            return None
        return exact[0] / 1_000_000, BILLING_UNITS, f"a whole node's worth, the most it can be: {per[1]}"
    nodes = f"{size.nodes} node{'s' if size.nodes > 1 else ''}"
    if node_hours(shape, scheduler):
        return float(size.nodes), NODE_HOURS, f"{nodes}, in node-hours (the queue states no charge weights)"
    billed, _why = billed_cores(size, shape)
    if not billed:
        return None
    words = f"{nodes} × {billed} cores (its CPUs, the default billing)"
    if raised := memory_cores_words(size, shape):
        words += f"; {raised}"
    return float(billed * size.nodes), BILLING_UNITS, words


def size_words(*, nodes: int | None, whole_node: bool | None, cores: int | None, memory_gb: float | None,
               memory_default: bool, gpus: int | None, why: str | None = None) -> str:
    """The block's size for a terms line: "1 node × 8 cores, 14.8 GB", "1 whole node (128 cores)", "2 nodes". `why`
    (BlockTerms.size_why) says where a size nothing here asked for comes from."""
    if nodes is None:
        return "the facility's default size"
    n = f"{nodes} node{'' if nodes == 1 else 's'}"
    gpu = f", {_n(gpus, 'GPU')}" + (" each" if nodes > 1 else "") if gpus else ""
    if whole_node is True:
        each = " each" if nodes > 1 else ""
        node = f"{nodes} whole node{'' if nodes == 1 else 's'}"
        inner = "; ".join(b for b in (why, f"{cores} cores{each}" if cores else "") if b)
        return node + (f" ({inner})" if inner else "") + gpu
    if whole_node is False:
        if cores is None and memory_gb is None:
            return f"{n}, a slice of the scheduler's default size (one core unless the site says otherwise)" + gpu
        bits = [_n(cores, "core")] if cores else []
        if memory_gb is not None:
            bits.append(_gb(memory_gb, memory_default))
        return f"{n} × " + ", ".join(bits) + gpu
    # the facility's (or the partition's) own size: what the wire asks of it, the memory too (review round 2: a
    # memory_gb=200 there was not said)
    asked = ([_n(cores, "core")] if cores else []) + ([_gb(memory_gb, memory_default)] if memory_gb is not None
                                                       else [])
    sent = f", {', '.join(asked)} asked" if asked else ""
    return n + sent + gpu + (f" ({why})" if why else "")


def memory_words(memory_gb: float) -> str:
    """A memory asked, in words: as GB where it is a whole number of hundredths (12.5 GB, 2 GB), else as the MB it is
    sent as (`mem_mb`): a block held to its cores' share, or a partition's block memory, is MB-exact — 2000 MB is
    1.953125 GB, which said as GB read "1.95312 GB" (PR #383, review round 1)."""
    if round(memory_gb, 2) == memory_gb:
        return f"{memory_gb:g} GB"
    return f"{mem_mb(memory_gb)} MB"


def _gb(memory_gb: float, memory_default: bool) -> str:
    # an asked size is said as asked (review G4: 12.5 GB had read "12 GB"), a fraction past hundredths as its MB
    # (`memory_words`); the partition's default per core, an estimate of what the scheduler gives, to one decimal and
    # never rounded up (the Anvil live test of 2026-11-10: 8 × 1896 MB read "15 GB", and 15 GB said back is over the
    # cores' share — Slurm raised the job to 9 CPUs)
    gb = f"{tenth_down(memory_gb):g} GB" if memory_default else memory_words(memory_gb)
    return gb + (" (the partition's default per core)" if memory_default else "")


def multinode_note(nodes: int | None, compute_only: bool) -> str:
    """D2: what N > 1 nodes means — one shell on the first node, work across them with srun / mpiexec, and nodes not
    used still bill. Slurm gives the job one task per node (`--ntasks-per-node=1`), so an MPI run asks for its ranks:
    `srun -n <ranks>` (with `--overlap` if it waits), or `mpiexec --oversubscribe` / `--map-by` (OpenMPI otherwise sees
    one slot per node). (A facility endpoint is never offered several nodes: its launcher is its own.)"""
    if not nodes or nodes <= 1 or compute_only:
        return ""
    return (f"{nodes} nodes: one shell, on the first node — run work across them with srun from it (as from an salloc "
            f"shell: `srun -N{nodes} -n <ranks> …`; the job has one task slot per node, so OpenMPI's mpiexec needs "
            "--oversubscribe or --map-by); nodes you do not use still bill. ")


# ---- discovery: what a partition hands out ---------------------------------------------------------------------------

_GRES_GPU = re.compile(r"gpu(?::[A-Za-z0-9_.-]+)?:(\d+)", re.I)
_LEAD = re.compile(r"^\s*(\d+)")
# whole/exclusive/fullnode as a word of its own in a name: `wholenode`, `gpu-exclusive`, `whole_node` — not
# `nonexclusive`
_WHOLE_BY_NAME = re.compile(r"(?<![a-z])(?:whole|exclusive|fullnode|full_node|full-node)", re.I)


def _lead_int(v: str | None) -> int | None:
    m = _LEAD.match(v or "")
    return int(m.group(1)) if m else None


def _gres_gpus(gres: str) -> int:
    return sum(int(m.group(1)) for m in _GRES_GPU.finditer(gres or ""))


def _tokens(line: str) -> dict[str, str]:
    """`scontrol show partition -o`'s key=value pairs (a value may itself hold '=': TRESBillingWeights=CPU=1.0,…)."""
    out: dict[str, str] = {}
    for tok in line.split():
        k, sep, v = tok.partition("=")
        if sep and k and k not in out:
            out[k] = v
    return out


def _tres(spec: str | None) -> dict[str, str]:
    """A TRES list (`cpu=127,gres/gpu=12,node=16`) as {name: value}."""
    out: dict[str, str] = {}
    for part in (spec or "").split(","):
        k, sep, v = part.strip().partition("=")
        if sep and k:
            out[k.strip().lower()] = v.strip()
    return out


def _mem_weight(v: str) -> float | None:
    """A TRESBillingWeights memory weight, per GB: `0.25G` per GB, `0.25` or `0.25M` per MB, `T` per TB."""
    m = re.match(r"^\s*([0-9.]+)\s*([KMGT]?)\s*$", v, re.I)
    if not m:
        return None
    try:
        x = float(m.group(1))
    except ValueError:
        return None
    unit = m.group(2).upper() or "M"
    return {"K": x * 1024 * 1024, "M": x * 1024, "G": x, "T": x / 1024}[unit]


def billing_weights(spec: str | None) -> dict[str, float] | None:
    """Slurm TRESBillingWeights (`CPU=1.0,Mem=0.25G,GRES/gpu=16`) as PartitionShape.billing, or None when unset."""
    out: dict[str, float] = {}
    for k, v in _tres(spec).items():
        try:
            if k == "cpu":
                out["cpu"] = float(v)
            elif k == "mem":
                if (w := _mem_weight(v)) is not None:
                    out["mem_gb"] = w
            elif k == "gres/gpu" or (k.startswith("gres/gpu:") and "gpu" not in out):
                out["gpu"] = float(v)  # the untyped weight wins over a typed one (gres/gpu:a100=…)
            elif k == "node":
                out["node"] = float(v)
        except ValueError:
            continue
    return out or None


def _cap(*specs: str | None, key: str) -> int | None:
    vals = [n for s in specs if (n := _lead_int(_tres(s).get(key))) is not None]
    return min(vals) if vals else None


def _least(*vals: int | None) -> int | None:
    got = [v for v in vals if v]
    return min(got) if got else None


def _enforced_share(t: Mapping[str, str], cluster_cpu: str | None, cluster_node: str | None) -> tuple[int | None, bool]:
    """A partition's enforced per-core memory share and whether it is known, from its `scontrol show partition` fields
    `t` and the cluster's `scontrol show config` values (review round of #253; Slurm 23.11 `job_mgr.c`
    `_valid_pn_min_mem`: a partition with no memory cap of its own uses the cluster's MaxMemPerCPU, and
    `partition_info.c` prints such a partition as `MaxMemPerNode=UNLIMITED`):
    - its own `MaxMemPerCPU=N` → N; its own `MaxMemPerCPU=UNLIMITED`, or a numeric `MaxMemPerNode=N` (a per-node cap) →
      known, none;
    - `MaxMemPerNode=UNLIMITED` (none of its own) → the cluster's: its MaxMemPerCPU=N → N; its MaxMemPerNode (any value)
      or MaxMemPerCPU=UNLIMITED → known, none; the cluster's not read → NOT known (the terms say more cores may bill);
    - neither field (a capture that asked for others) → not known."""
    if "MaxMemPerCPU" in t:
        return _lead_int(t.get("MaxMemPerCPU")), True
    node = (t.get("MaxMemPerNode") or "").strip()
    if not node:
        return None, False
    if _lead_int(node) is not None:
        return None, True
    if cluster_cpu is not None and cluster_cpu.strip():
        return _lead_int(cluster_cpu), True
    if cluster_node is not None and cluster_node.strip():
        return None, True
    return None, False


def classify_slurm(*, select_type: str | None, select_params: str | None, shapes: Iterable[str],
                   details: Iterable[str], qos: Iterable[str], cluster_max_mem_per_cpu: str | None = None,
                   cluster_max_mem_per_node: str | None = None) -> list[PartitionShape]:
    """Each Slurm partition the probe saw, as a PartitionShape:
    - `shapes`: `sinfo -h -o '%P|%c|%m|%G'` lines (cores and memory in MB per node, GRES), one per node config — the
      smallest node of a partition is its shape (its GPUs: the largest node's too, for the GPU check);
    - `details`: `scontrol show partition -o` lines (OverSubscribe, ExclusiveUser, DefMemPerCPU, MaxMemPerCPU,
      MaxNodes, MaxCPUsPerNode, TotalNodes, TRESBillingWeights, QoS);
    - `qos`: `sacctmgr -nP show qos format=Name,MaxTRES,MaxTRESPU` lines — the partition QOS's per-job and per-user caps
      (a job can exceed neither);
    - `cluster_max_mem_per_cpu` / `cluster_max_mem_per_node`: `scontrol show config`'s MaxMemPerCPU / MaxMemPerNode
      (slurm.conf; None: not read) — the cap a partition with none of its own falls back to (`_enforced_share`).
    Whole-node: SelectType=select/linear (the whole cluster: only whole nodes are ever allocated),
    OverSubscribe=EXCLUSIVE, ExclusiveUser=YES, or — named as such, the weakest evidence — a partition called
    whole/exclusive (Anvil's `wholenode`, whose OverSubscribe says NO: a submit plugin makes it whole). Per-core only on
    evidence that the site shares nodes by default (review round 1): a DefMemPerCPU (memory handed out per core) or
    OverSubscribe=YES/FORCE — cons_tres with OverSubscribe=NO alone is not enough (Anvil's `standard` says that and
    shares the QoS of its whole-node `wholenode`). Not known (so the terms say a whole node, parsl's default): a
    partition with neither, one under CR_Socket (Slurm allocates whole sockets), one whose QoS is a whole-node
    partition's."""
    linear = (select_type or "").strip().lower() == "select/linear"
    cons = bool(re.search(r"cons_(tres|res)", select_type or "", re.I))
    params = (select_params or "").strip()
    socket = "socket" in params.lower()
    by_name: dict[str, dict[str, Any]] = {}
    order: list[str] = []
    for line in shapes:
        cols = line.split("|")
        name = cols[0].strip().rstrip("*")
        if not name:
            continue
        cores = _lead_int(cols[1]) if len(cols) > 1 else None
        mem_mb = _lead_int(cols[2]) if len(cols) > 2 else None
        gpus = _gres_gpus(cols[3]) if len(cols) > 3 else None
        row = by_name.setdefault(name, {})
        if name not in order:
            order.append(name)
        for k, v in (("cores", cores), ("mem_mb", mem_mb), ("gpus", gpus)):
            if v is not None:
                row[k] = v if k not in row else min(row[k], v)
        if gpus is not None:
            row["max_gpus"] = max(row.get("max_gpus", 0), gpus)
    detail = {}
    for line in details:
        t = _tokens(line)
        name = t.get("PartitionName", "").strip()
        if name:
            detail[name] = t
            if name not in order:
                order.append(name)
    qos_rows: dict[str, tuple[str | None, str | None]] = {}
    for line in qos:
        cols = [c.strip() for c in line.split("|")]
        if cols and cols[0]:
            qos_rows[cols[0]] = (cols[1] if len(cols) > 1 else None, cols[2] if len(cols) > 2 else None)
    kinds: dict[str, tuple[Literal["per_core", "whole_node"] | None, str | None]] = {}
    for name in order:
        t = detail.get(name, {})
        over = t.get("OverSubscribe", "").upper()
        def_mem = _lead_int(t.get("DefMemPerCPU"))
        if linear:
            kinds[name] = ("whole_node", "SelectType=select/linear: only whole nodes are allocated")
        elif over.startswith("EXCLUSIVE"):
            kinds[name] = ("whole_node", "OverSubscribe=EXCLUSIVE")
        elif t.get("ExclusiveUser", "").upper() == "YES":
            kinds[name] = ("whole_node", "ExclusiveUser=YES")
        elif _WHOLE_BY_NAME.search(name):
            kinds[name] = ("whole_node", "its name; no scheduler setting showed it — confirm with the site")
        elif socket:
            kinds[name] = (None, f"SelectTypeParameters={params}: Slurm allocates whole sockets")
        elif t and (def_mem or over.startswith(("YES", "FORCE"))):
            ev = f"DefMemPerCPU={def_mem}" if def_mem else f"OverSubscribe={over}"
            sel = f"SelectType={select_type.strip()}, " if cons and select_type else ""
            kinds[name] = ("per_core", f"{sel}{ev}" + (f" ({params})" if params else ""))
        elif t:
            kinds[name] = (None, "nothing shows it shares nodes by default (no DefMemPerCPU, OverSubscribe="
                                 f"{over or '?'}): parsl's default, a whole node, is assumed")
        else:
            kinds[name] = (None, None)
    whole_qos = {detail[n].get("QoS") for n, (k, _w) in kinds.items()
                 if k == "whole_node" and n in detail and detail[n].get("QoS", "N/A").upper() != "N/A"}
    out: list[PartitionShape] = []
    for name in order:
        row, t = by_name.get(name, {}), detail.get(name, {})
        kind, why = kinds[name]
        share, share_known = _enforced_share(t, cluster_max_mem_per_cpu, cluster_max_mem_per_node)
        q = t.get("QoS", "")
        if kind == "per_core" and q in whole_qos:
            twin = next(n for n, (k, _w) in kinds.items() if k == "whole_node" and detail.get(n, {}).get("QoS") == q)
            kind, why = None, f"shares QoS {q!r} with whole-node partition {twin!r}: treated as whole nodes"
        caps = qos_rows.get(q, (None, None)) if q and q.upper() != "N/A" else (None, None)
        try:
            out.append(PartitionShape(
                name=name, kind=kind, why=why, cores=row.get("cores"),
                memory_gb=round(row["mem_mb"] / 1024, 1) if row.get("mem_mb") else None,
                gpus=row.get("gpus"), max_gpus_per_node=row.get("max_gpus"),
                mem_per_core_mb=_lead_int(t.get("DefMemPerCPU")), max_mem_per_core_mb=share,
                max_mem_per_core_known=share_known,
                max_cores_per_node=_lead_int(t.get("MaxCPUsPerNode")), nodes=_lead_int(t.get("TotalNodes")),
                max_cores_per_job=_cap(*caps, key="cpu"),
                max_nodes_per_job=_least(_cap(*caps, key="node"), _lead_int(t.get("MaxNodes"))),
                max_gpus_per_job=_cap(*caps, key="gres/gpu"),
                billing=billing_weights(t.get("TRESBillingWeights")),
            ))
        except ValueError:
            continue
    return out


def _pbs_mem_gb(v: str | None) -> float | None:
    m = re.match(r"^\s*(\d+(?:\.\d+)?)\s*([kmgtp]?)b?\s*$", (v or "").lower())
    if not m:
        return None
    x = float(m.group(1))
    return round(x * {"": 1 / 1024 ** 3, "k": 1 / 1024 ** 2, "m": 1 / 1024, "g": 1.0, "t": 1024.0,
                      "p": 1024.0 ** 2}[m.group(2)], 1)


def _most_nodes(pairs: Iterable[tuple[int, Any]]) -> Any:
    """The value the most nodes have, from (node count, value) pairs: a tie goes to the smaller value. None: no pair has
    a value."""
    tally: dict[Any, int] = {}
    for n, v in pairs:
        if v is not None:
            tally[v] = tally.get(v, 0) + n
    return max(tally, key=lambda v: (tally[v], -v)) if tally else None


def _pbs_node_rows(nodes: Iterable[str]) -> list[list[str]]:
    """The probe's `count|ncpus|mem|ngpus|sharing|queue|out` rows as columns, a missing one empty."""
    rows = []
    for line in nodes:
        cols = [c.strip() for c in line.split("|")]
        if len(cols) >= 5 and cols[0].isdigit() and int(cols[0]) > 0:
            rows.append(cols + [""] * (7 - len(cols)))
    return rows


def pbs_node_counts(nodes: Iterable[str]) -> tuple[int, int]:
    """Of the nodes `pbsnodes -a` listed (the probe's rows, as `classify_pbs` takes them): how many can run a job, and
    how many it listed."""
    rows = _pbs_node_rows(nodes)
    return sum(int(r[0]) for r in rows if not r[6]), sum(int(r[0]) for r in rows)


def classify_pbs(*, queues: Iterable[str], nodes: Iterable[str], queue_attrs: Iterable[str],
                 server_attrs: Iterable[str]) -> list[PartitionShape]:
    """Each PBS queue the probe saw, as a PartitionShape:
    - `nodes`: `pbsnodes -a` summarised as `count|ncpus|mem|ngpus|sharing|queue|out` rows, one per node shape
      (resources_available.*, the node's `sharing`, the queue it is tied to, if any, and `out`: the state that keeps
      those nodes from running a job — down, offline, `state-unknown,down`… — empty for nodes that can; the probe's
      awk decides it). Only the nodes serving the queue that can run a job shape it: a queue whose own nodes all can't
      borrows nothing from the untied ones (the live Polaris read of 2026-12-09: a login node PBS lists as down showed
      7 GPUs, and two offline compute nodes 3). The queue's node is its typical node: the cores, memory
      and GPUs most of those nodes have (a node with no ngpus has none), so a few odd nodes never set it (the live
      Polaris probe of 2026-12-08: every queue read 3 GPUs from the smallest of any node, on 4-GPU nodes, and a request
      was checked against 7, the largest); `gpu_node_gpus` is what most of its GPU nodes have — what a request is
      checked and rows are fitted against (a queue of CPU and GPU nodes still names its GPU nodes') — and
      `max_gpus_per_node` the largest of any of them, what a whole node may bill; their count is its size;
    - `queue_attrs`: `qstat -Qf` rows as `queue|attribute|value` (resources_default.place, resources_max.ncpus/nodect/
      ngpus); `server_attrs`: `qstat -Bf` rows as `attribute|value` (the server's resources_default.place).
    Whole-node: every node serving the queue is `force_excl` / `force_exclhost`. Per-core otherwise — and where the
    queue's (or server's) default place is exclusive, or the nodes are `default_excl`, a slice must ask to share
    (`place`: free:shared). Not known without a node that can run a job."""
    node_rows = _pbs_node_rows(nodes)
    qattrs: dict[str, dict[str, str]] = {}
    for line in queue_attrs:
        cols = [c.strip() for c in line.split("|", 2)]
        if len(cols) == 3 and cols[0]:
            qattrs.setdefault(cols[0], {})[cols[1]] = cols[2]
    sattrs = {}
    for line in server_attrs:
        cols = [c.strip() for c in line.split("|", 1)]
        if len(cols) == 2:
            sattrs[cols[0]] = cols[1]
    out: list[PartitionShape] = []
    for q in dict.fromkeys(x.strip() for x in queues if x.strip()):
        listed = [r for r in node_rows if r[5] == q] or [r for r in node_rows if not r[5]]   # tied to it, else untied
        serving = [r for r in listed if not r[6]]   # of those, the nodes that can run a job
        attrs = qattrs.get(q, {})
        place = (attrs.get("resources_default.place") or sattrs.get("resources_default.place") or "").lower()
        kind: Literal["per_core", "whole_node"] | None = None
        why: str | None = None
        need_place: str | None = None
        if serving:
            sharing = {r[4].lower() for r in serving if r[4]}
            if sharing and sharing <= {"force_excl", "force_exclhost"}:
                kind, why = "whole_node", f"node sharing={'/'.join(sorted(sharing))}"
            else:
                kind = "per_core"
                why = f"node sharing={'/'.join(sorted(sharing)) or 'default_shared'}"
                if "excl" in place or sharing & {"default_excl", "default_exclhost"}:
                    need_place = "free:shared"
                    why += f", default place={place or 'excl (by the nodes)'}: a slice asks place=shared"
        counted = [(int(r[0]), r) for r in serving]
        gpus = [(n, _lead_int(r[3]) or 0) for n, r in counted]
        try:
            out.append(PartitionShape(
                name=q, kind=kind, why=why, cores=_most_nodes((n, _lead_int(r[1])) for n, r in counted),
                memory_gb=_most_nodes((n, _pbs_mem_gb(r[2])) for n, r in counted), gpus=_most_nodes(gpus),
                max_gpus_per_node=max((g for _n, g in gpus), default=None),
                gpu_node_gpus=_most_nodes((n, g) for n, g in gpus if g) or _most_nodes(gpus),
                nodes=sum(n for n, _r in counted) or None,
                max_cores_per_job=_lead_int(attrs.get("resources_max.ncpus")),
                max_nodes_per_job=_lead_int(attrs.get("resources_max.nodect")),
                max_gpus_per_job=_lead_int(attrs.get("resources_max.ngpus")),
                place=need_place,
            ))
        except ValueError:
            continue
    return out


def summary(partitions: Iterable[PartitionShape]) -> str:
    """One line for a proposal's notes: which partitions give slices, which whole nodes."""
    per = [p for p in partitions if p.kind == "per_core"]
    whole = [p for p in partitions if p.kind == "whole_node"]
    unknown = [p for p in partitions if p.kind is None]

    def shape(p: PartitionShape) -> str:
        bits = [f"{p.cores} cores" if p.cores else "", f"{p.memory_gb:g} GB" if p.memory_gb else "",
                f"{p.gpus} GPUs" if p.gpus else ""]
        caps = f", ≤{p.max_cores_per_job} cores/job" if p.max_cores_per_job else ""
        inner = "/".join(b for b in bits if b)
        return p.name + (f" ({inner}{caps})" if inner or caps else "")

    parts = []
    if per:
        parts.append("per-core (a block is a slice): " + ", ".join(shape(p) for p in per[:8]))
    if whole:
        parts.append("whole-node: " + ", ".join(f"{p.name} ({p.why})" for p in whole[:6]))
    if unknown:
        parts.append("not known (a block is parsl's default whole node): " + ", ".join(p.name for p in unknown[:8]))
    return ("partitions: " + "; ".join(parts) + ". On a per-core partition the first block's terms propose a slice of "
            "a few cores; the user confirms or changes it (ensure_endpoint_up cores=/memory_gb=/gpus=/nodes=/"
            "whole_node=).") if parts else ""


def shape_of(partitions: Iterable[PartitionShape] | None, name: Any) -> PartitionShape | None:
    """The partition `name`'s shape, if discovery or the registry saw it."""
    if not partitions or not isinstance(name, str):
        return None
    return next((p for p in partitions if p.name == name), None)
