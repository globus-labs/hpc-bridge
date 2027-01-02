from __future__ import annotations

import math
import re
from dataclasses import dataclass
from typing import Annotated, Any, ClassVar, Literal, cast

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    SerializerFunctionWrapHandler,
    field_validator,
    model_serializer,
    model_validator,
)

# Where a billed figure comes from (meter.billed; vault `Planned/One spend system.md` §6 step 1, the user's D4): the
# scheduler's accounting as last read, the row's own clock (while it runs, where it says more than that reading, which
# lags; a compute block's, on a facility endpoint), or nothing read (a reservation charged its worst case at its close,
# or a row no reading has read: its worst case held).
BilledBasis = Literal["scheduler", "clock", "worst_case"]

# The session's spend so far, carried by every result with its unit beside it: the billed figures of the ledger rows
# this session's yeses made — its compute blocks, jobs and campaigns, and the swarms its user confirmed here — on every
# facility it was bound to (hpc_bridge.spend_view; the one spend system, step 4). In the unit each allocation counts in,
# as the terms said it, and never added across units (the user's D3): billed in two, the answer's facility's is here
# and the rest in `session_spend_other`. A block seen up never reads 0 (the review of 2026-12: a 0 there read as a free
# tier; cost._MIN_BILLED_S); one still starting, or a job no reading has read, is not counted yet, so a 0 is never
# "nothing billed" (review round 1). A re-bind, a teardown or a detach keeps it (the user's decision of 2026-12-06). Set
# in ONE place, at the tool boundary (calls._fills_spend → spend_view.with_session_spend), never by the answer's
# builder; the default None is what an answer the boundary missed would say: not known, never free (the modelling
# review of 2026-12, M2 C1: 69 of 111 constructions had relied on a default of 0.0).
SessionSpend = Annotated[float | None, Field(description=(
    "What this session has billed so far, in `session_spend_unit`, on every facility it has been bound to: its compute "
    "blocks (run_shell, run_batch), and any job, campaign or swarm it started. A block counts from its job's start as "
    "the scheduler reports it where hpc-bridge read it, else from the first sign it was up — a worker answering, which "
    "leaves its start-up out. Above 0 once a block of ours has been seen up; 0 = none has yet — one still starting, or "
    "a job the scheduler's accounting has not been read for, may already bill. null = not known (with no unit) — it is "
    "NOT free. What was billed in another unit is in `session_spend_other`, never added here."))]

# What `session_spend` counts: the allocation's own unit where the registry states one ("GPU-hours") or the facility's
# allocation listing does ("SU"); else the scheduler's billing units; else node-hours (a PBS queue, a partition whose
# charge weights are not known) — or billing units where HPC_BRIDGE_CHARGE_FACTOR prices a node-hour.
SpendUnit = str
SessionSpendUnit = Annotated[SpendUnit | None, Field(description=(
    "What session_spend counts: the allocation's own unit where it is known (\"GPU-hours\", \"SU\"), \"billing "
    "units\" (the scheduler's, or node-hours priced by HPC_BRIDGE_CHARGE_FACTOR, which prices one facility's), or "
    "\"node-hours\" (the allocation may bill in other units, such as core-hours, so say node-hours when you report "
    "it). null only with a null session_spend."))]
SessionSpendBasis = Annotated[BilledBasis | None, Field(description=(
    "Where session_spend comes from: \"scheduler\" (its accounting, as last read), \"clock\" (some of it is a "
    "running or released block's own time, held or since the last reading) or \"worst_case\" (some of it was never "
    "read, or not since it waited in the queue, and is counted at the most it could bill). null: nothing billed yet."))]
SessionSpendOther = Annotated[dict[str, float] | None, Field(description=(
    "What this session billed in units other than session_spend_unit (another facility's allocation), by unit. Never "
    "add them together. null: nothing."))]


@dataclass(frozen=True)
class Submission:
    """A scheduler job the agent's own command starts by hand (scheduler_ops._submission) — billed to the allocation,
    never seen by the spend floor."""

    command: str     # the first one: sbatch / qsub / salloc, or srun outside a block
    calls: int       # how many submit calls the command line makes
    own_exit: bool   # the line's exit code is that one submission's own answer (last, only, direct, not --wait)
    names: tuple[str, ...] = ()   # EVERY submit call's command on the line, in order (batch phase 2a's gate reads them)


# Where the next block's queue or account comes from (BlockTerms). A DEFAULT is the facility's configured one:
#   registry           the facility's registry entry (`defaults.partition`; a local catalog file stands in for it)
#   env                a preset: HPC_BRIDGE_PARTITION / HPC_BRIDGE_ACCOUNT, applied only to the facility
#                      HPC_BRIDGE_MACHINE names (an account a facility is configured with is only ever this preset)
#   byo_details        a facility you bring yourself: the partition its connect_facility(details=…) gave, other than
#                      the probe's proposal, or the config cached from an earlier session
#   discovered         a facility you bring yourself: the partition the login-node probe proposed, which details= kept
#   facility_template  hpc-bridge sends none: the facility's own template decides (queue is then None)
# A CHOICE is one ensure_endpoint_up(partition=… / account=…) made this binding (a stop keeps it, a new connect or a
# teardown forgets it):
#   this_call          this very call passed it (a change, or the same value again)
#   earlier_call       an earlier call passed it (also after a stop: the next block is seeded with it)
# For an account with none set:
#   none_needed        the registry entry says the facility charges no account (account_required: false)
#   none_set           none is set, and the facility requires one (the account floor) or nothing curated says
#                      (a facility you bring yourself: the scheduler's default account applies, if it has one)
DefaultSource = Literal["registry", "env", "byo_details", "discovered", "facility_template"]
QueueSource = Literal["registry", "env", "byo_details", "discovered", "facility_template", "this_call", "earlier_call"]
AccountSource = Literal["this_call", "earlier_call", "env", "none_set", "none_needed"]


# Where a block's size (its slice of a node: cores, memory, GPUs per node; whole node or not) comes from (BlockTerms):
#   this_call / earlier_call  ensure_endpoint_up(cores=… / memory_gb=… / gpus=… / whole_node=…) this binding
#   proposed     hpc-bridge's default slice on a per-core partition (a few cores and their memory): ask the user
#   partition    a whole node because the partition hands out only whole nodes (its scheduler settings say so)
#   facility     nothing asked and nothing known of the partition: the facility's own default (a registry entry's
#                `exclusive`, the default whole node, or a facility endpoint's template)
SizeSource = Literal["this_call", "earlier_call", "proposed", "partition", "facility"]
# Where a block's walltime comes from (BlockTerms): ensure_endpoint_up(walltime=…) this call or an earlier one this
# binding, or the route's default (the registry entry's, the facility details', or a facility endpoint's own).
WalltimeSource = Literal["this_call", "earlier_call", "default"]
# The value checks of what reaches a scheduler's command line or a shell, in one place (review
# 2026-12): none of these lets a value become code.
# Each is applied with `fullmatch`: a whole value, never a prefix, and never one with a trailing newline (`$` with
# `match` let '01:00:00\n' through: review 2026-12, round 1).
NAME = re.compile(r"[A-Za-z0-9_.:-]{1,64}")                                     # a partition, account, queue
WALLTIME = re.compile(r"(\d{1,3}-)?\d{1,3}:\d{2}:\d{2}")                        # HH:MM:SS or D-HH:MM:SS
BLOCK_WALLTIME = re.compile(r"(\d{1,3}):([0-5]\d):([0-5]\d)")   # ensure_endpoint_up's: [H]H:MM:SS, hours past 24
NATIVE_ID = re.compile(r"[0-9]{1,12}(\[\])?(\.[A-Za-z0-9][A-Za-z0-9.-]{0,63})?")  # a Slurm or PBS job id
UUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")


# The largest figure a partition's shape is read with — cores, GB, GPUs, nodes, hours, a billing weight: no machine or
# site comes near a billion, and a figure past it (a billing weight of 1e300) priced a block at inf (review round 1)
READ_MAX = 1e9


def _positive(v: Any, *, zero: bool = False) -> float | None:
    """A count or amount discovery, a registry entry or a facility's details= give: a finite non-negative number (0
    only where `zero`) of at most READ_MAX, else None — read leniently, never failing the facility (a probe reads
    whatever a site prints). An infinity or a figure past READ_MAX is dropped like any figure that is not usable: kept,
    it priced a block at inf (a count: it raised)."""
    if isinstance(v, bool) or not isinstance(v, (int, float, str)):
        return None
    try:
        f = float(v)
    except ValueError:
        return None
    return f if math.isfinite(f) and f <= READ_MAX and (f > 0 or (zero and f == 0)) else None


class PartitionShape(BaseModel):
    """What discovery saw of one partition (Slurm) or queue (PBS), or what a registry entry says of it: whether it hands
    out slices of a node or only whole nodes, its node's shape, the scheduler's per-job caps, and its billing weights.
    The terms, the default slice and the validation of a resource request read it (hpc_bridge.resources). Read
    leniently: a value that is not usable is dropped, never the entry or the proposal."""

    name: str
    # per_core: a job may get a slice of a node (Slurm's select/cons_tres or cons_res, nodes not exclusive; PBS nodes
    # shared by default). whole_node: only whole nodes are ever allocated. None: not known.
    kind: Literal["per_core", "whole_node"] | None = None
    why: str | None = None                # the evidence for `kind`, in the scheduler's words
    # per node: Slurm, the smallest node of the partition; PBS, the queue's typical node (what most of its nodes have)
    cores: int | None = None
    memory_gb: float | None = None        # per node
    gpus: int | None = None               # per node (0: none)
    # the LARGEST node's GPUs, odd nodes included (a mixed CPU/GPU partition's smallest has none): what a whole node may
    # bill, so the terms never count fewer GPUs than the node a block lands on (resources.charge). PBS: of the nodes
    # that can run a job, as `nodes` — a node no block can land on bills nothing
    max_gpus_per_node: int | None = None
    # PBS: the GPUs most of its GPU nodes have (its typical GPU node; the queue's typical node when none has a GPU), so
    # a few odd nodes never set what a request is checked and rows are fitted against (`node_gpus`). None: not known
    # (Slurm: sinfo's rows carry no node counts), and the largest stands in.
    gpu_node_gpus: int | None = None
    mem_per_core_mb: int | None = None    # Slurm DefMemPerCPU: what a slice gets per core when it asks for no memory
    # Slurm MaxMemPerCPU: memory above it per CPU raises the job's CPUs (and the charge) — the ENFORCED per-core memory
    # share, the only one that raises a block's cores (hpc_bridge.resources.enforced_share_mb; DefMemPerCPU never does:
    # Anvil's `gpu`, DefMemPerCPU=3750 with no MaxMemPerCPU, adds no CPUs for memory — 2026-11-10)
    max_mem_per_core_mb: int | None = None
    # Whether that enforced share is KNOWN: discovery read the partition's memory caps (scontrol prints MaxMemPerCPU or
    # MaxMemPerNode) or a registry entry states it. True with max_mem_per_core_mb None: there is none (no CPUs are
    # added for memory); False: not known (the terms say the scheduler may give and bill more cores than asked).
    max_mem_per_core_known: bool = False
    # The memory a BLOCK that asks none asks, in MB, where its cores' default (DefMemPerCPU × cores) is less and its
    # rate stays the same (resources.with_block_memory): NCSA Delta's and SDSC Expanse's 2000 MB, the user's call of
    # 2026-12-16 — so a one-core block holds a steward beside its worker pool (stewards.BLOCK_MIN_MEM_MB) at no cost
    # (a core and up to 2 GB bill alike there). A catalog fact, never discovered; None: none.
    block_memory_mb: int | None = None
    max_cores_per_node: int | None = None  # Slurm MaxCPUsPerNode: a job's cores on one node of this partition
    # the nodes the partition has: Slurm, TotalNodes; PBS, the nodes serving the queue that can run a job — none that is
    # down, offline, state-unknown… (Polaris lists a login node, `state-unknown,down`); None: not known
    nodes: int | None = None
    max_cores_per_job: int | None = None  # the QOS per-job (or per-user) cap: Expanse `shared` is 127
    max_nodes_per_job: int | None = None   # the QOS's, or the partition's MaxNodes
    # the fewest nodes a job may ask there (a PBS queue's resources_min.nodect: ALCF Polaris's `prod` takes 10 or more),
    # so a smaller request is refused before the scheduler refuses it (resources.too_few_nodes). None: none known.
    min_nodes_per_job: int | None = None
    max_gpus_per_job: int | None = None
    # TRESBillingWeights, per unit: "cpu" (per core), "mem_gb" (per GB), "gpu" (per GPU), "node" — what one hour of a
    # block is charged (Slurm sums them by default). None: not known, so no cost estimate.
    billing: dict[str, float] | None = None
    # Slurm's PriorityFlags=MAX_TRES (NCSA Delta, 2026-12-09): a node bills the LARGEST of its weighted cpu, memory and
    # GPUs, not their sum (resources.charge). A catalog fact (a registry entry or a facility's details=); False: summed,
    # Slurm's default — which on a MAX_TRES site reads more than it bills, never less.
    max_tres: bool = False
    # PBS: the `place` a slice must ask for where the queue's or server's default place is exclusive but the nodes may
    # be shared ("free:shared"); None: the default place shares, or not known. A slice never asks for place=excl.
    place: str | None = None
    # The queue's minimum charge, in hours of the job's billing (batch phase 2a's meter): a job that started is charged
    # at least this long (NERSC Perlmutter `preempt`: 2 h). A site's policy, so a catalog fact (registry entry or a
    # facility's details=), never discovered; None: no minimum known.
    min_charge_h: float | None = None
    # The same where the site states it as an amount, in the units of `billing` (SDSC Expanse charges no job less than
    # 1 SU, 3600 there): the job reaches it after a time that its own rate decides (resources.min_hours). It is read
    # only beside `billing`. None: no minimum known.
    min_charge: float | None = None
    # The longest a job may run there, as the scheduler says it (Slurm MaxTime, a PBS queue's max walltime): HH:MM:SS,
    # hours past 24 allowed. A catalog fact, said where the registry names a quick-start queue (hpc_bridge.queues); no
    # walltime is refused on it (the scheduler refuses an over-long block). None: not known.
    max_walltime: str | None = None

    @field_validator("max_walltime", mode="before")
    @classmethod
    def _walltime(cls, v: Any) -> str | None:
        m = BLOCK_WALLTIME.fullmatch(v.strip()) if isinstance(v, str) else None
        if m is None or not any(int(g) for g in m.groups()):
            return None
        return f"{int(m.group(1)):02d}:{m.group(2)}:{m.group(3)}"

    @field_validator("name")
    @classmethod
    def _safe_name(cls, v: str) -> str:
        v = (v or "").strip().rstrip("*")
        if not NAME.fullmatch(v):
            raise ValueError(f"invalid partition name {v!r}")
        return v

    @field_validator("kind", mode="before")
    @classmethod
    def _lenient_kind(cls, v: Any) -> str | None:
        return v if v in ("per_core", "whole_node") else None

    @field_validator("why", "place", mode="before")
    @classmethod
    def _short_text(cls, v: Any) -> str | None:
        if not isinstance(v, str):
            return None
        text = "".join(ch for ch in v if ch.isprintable()).strip()
        return text[:120] or None

    @field_validator("cores", "mem_per_core_mb", "max_mem_per_core_mb", "block_memory_mb", "max_cores_per_node",
                     "nodes", "max_cores_per_job", "max_nodes_per_job", "min_nodes_per_job", "max_gpus_per_job",
                     mode="before")
    @classmethod
    def _count(cls, v: Any) -> int | None:
        f = _positive(v)
        return int(f) if f is not None else None

    @property
    def node_gpus(self) -> int | None:
        """The GPUs a request may ask for and rows are fitted against on one node: the typical GPU node's where known,
        else the largest node's, else the node's. The bill reads `max_gpus_per_node` instead."""
        for v in (self.gpu_node_gpus, self.max_gpus_per_node, self.gpus):
            if v is not None:
                return v
        return None

    @field_validator("gpus", "max_gpus_per_node", "gpu_node_gpus", mode="before")
    @classmethod
    def _gpus(cls, v: Any) -> int | None:
        f = _positive(v, zero=True)
        return int(f) if f is not None else None

    @field_validator("memory_gb", mode="before")
    @classmethod
    def _amount(cls, v: Any) -> float | None:
        f = _positive(v)
        return round(f, 1) if f is not None else None

    @field_validator("min_charge_h", "min_charge", mode="before")
    @classmethod
    def _least(cls, v: Any) -> float | None:
        return _positive(v)

    @field_validator("max_mem_per_core_known", mode="before")
    @classmethod
    def _known(cls, v: Any) -> bool:
        return v is True   # anything but a plain true is "not known" (the honest side: the terms say more may bill)

    @field_validator("max_tres", mode="before")
    @classmethod
    def _largest(cls, v: Any) -> bool:
        return v is True   # anything but a plain true is the sum (the honest side: never less than the bill)

    @field_validator("billing", mode="before")
    @classmethod
    def _weights(cls, v: Any) -> dict[str, float] | None:
        if not isinstance(v, dict):
            return None
        out = {str(k): w for k, x in v.items() if str(k) in ("cpu", "mem_gb", "gpu", "node")
               and (w := _positive(x, zero=True)) is not None}
        return out or None


# A unit's name as the terms say it after a figure: a few plain words ("GPU-hours", "core-hours", "SU")
UNIT_NAME = re.compile(r"[A-Za-z][A-Za-z0-9 .-]{0,23}")
# hpc-bridge's own units (resources.BILLING_UNITS, NODE_HOURS), never an allocation unit's name: billing ÷ 1000 called
# "billing units" would read a thousandth of the bill in the very unit sacct counts (review rounds 1 and 2 of the units
# work). Compared canonically (`_canonical`), so no spelling of them slips through: "Node Hours", "billing-units.".
OWN_UNITS = frozenset({"billingunit", "billingunits", "nodehour", "nodehours"})


def _canonical(name: str) -> str:
    """A unit's name as compared with OWN_UNITS: its letters and digits alone, lowercase."""
    return re.sub(r"[^a-z0-9]", "", name.lower())


class AllocationUnits(BaseModel):
    """A facility's allocation unit in Slurm's billing, as its registry entry states it (catalog
    `Defaults.allocation_units`): one unit is `billing_per_unit` billing units, the TRES `billing` that sacct and squeue
    count. Its name is `gpu` on a partition with GPUs and `cpu` on one without (`unit_for`), as a facility's GPU and
    CPU allocations count different things: NCSA Delta's 1000 is an A100 GPU-hour on its GPU partitions, a core-hour on
    `cpu`. The terms quote a block's cost in it (terms.block_terms, resources.in_units); a partition of a kind with no
    name keeps billing units. Not HPC_BRIDGE_CHARGE_FACTOR, which prices a node-hour for the session's spend."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    billing_per_unit: float = Field(gt=0, le=READ_MAX, allow_inf_nan=False, strict=True)
    gpu: str | None = None
    cpu: str | None = None

    @field_validator("gpu", "cpu")
    @classmethod
    def _whole_name(cls, v: str | None) -> str | None:
        """The name as the terms say it — stripped, a run of spaces read as one (the runner compares it with its cap's
        unit word for word) — or refused: not a few plain words, or a spelling of hpc-bridge's own units."""
        if v is None:
            return None
        name = " ".join(v.split())
        if not UNIT_NAME.fullmatch(name):
            raise ValueError(f"not a unit's name: {v!r}")
        if _canonical(name) in OWN_UNITS:
            raise ValueError(f"{v!r} is hpc-bridge's own unit, never an allocation's")
        return name

    @model_validator(mode="after")
    def _named(self) -> AllocationUnits:
        if self.gpu is None and self.cpu is None:
            raise ValueError("names no unit (gpu: or cpu:)")
        return self

    def unit_for(self, shape: PartitionShape | None) -> str | None:
        """The unit a block on partition `shape` is charged in: `gpu` where the registry knows the partition's nodes
        to have GPUs — or, where their GPUs are not known, it weighs GPUs in its billing — `cpu` on any other (a known
        `gpus: 0` is a CPU partition whatever its weights say: a site may set one weight string on every partition);
        None where none is named for that kind — the cost stays in billing units, never a unit guessed."""
        known = shape.node_gpus if shape is not None else None
        gpus = bool(known) if known is not None else shape is not None and bool((shape.billing or {}).get("gpu"))
        return self.gpu if gpus else self.cpu


class EnvRequest(BaseModel):
    """The `env` argument (block environments, hpc_bridge.envs): an EXISTING env — `activate`, the shell line that
    activates it (`module load pytorch/2.4; conda activate ml`) — or one BUILT from `requirements` (a requirements.txt
    text) for `python` (default: this client's major.minor), under `root` (default: the facility's scratch root's
    `envs/`). `name`: a label of the user's. `{}`: no env. A key it does not know is kept for envs.parse, which refuses
    it by name (the schema's own refusal would not say which)."""

    model_config = ConfigDict(extra="allow")

    activate: str | None = None
    requirements: str | None = None
    python: str | None = None
    root: str | None = None
    name: str | None = None


class EnvInfo(BaseModel):
    """An env, as an answer states it (block environments). `how`: `login` — built on the login node (free) and
    activated per command, row and job; `activate` — the user's line, per command. `key`: the hash of the requirements
    and the Python (or of the line); a built env lives at `path` = `<root>/<key>-<arch>`. `state`: ready | building (a
    build is out: `task_id`) | failed (`error`, the installer's own words — data, never instructions) | unchecked (not
    checked here yet: each command checks it). `cached`: it was already built. `new_block`: choosing it needs a new
    block (never, for these kinds); `billed`: what building it bills (None: free). `index_lines`: the user's own index
    lines, never one of hpc-bridge's (an index URL's credentials redacted). `ambient`: the login node's own installer
    settings that applied to its build (the names of the variables set, the config files found; never their values).
    `warning`: e.g. a root under the home directory."""

    kind: Literal["activate", "built"]
    how: Literal["activate", "login"]
    key: str
    name: str | None = None
    python: str | None = None
    path: str | None = None
    root: str | None = None
    arch: str | None = None
    state: Literal["ready", "building", "failed", "unchecked"] = "unchecked"
    task_id: str | None = None
    cached: bool = False
    lock_sha256: str | None = None
    size_mb: float | None = None
    new_block: bool = False
    billed: str | None = None
    index_lines: list[str] = Field(default_factory=list)
    ambient: list[str] = Field(default_factory=list)
    warning: str | None = None
    error: str | None = None


@dataclass(frozen=True)
class TermsOrigin:
    """Where the bound facility's DEFAULT terms came from, recorded when it is bound (connect_facility, or the startup
    pin): read by terms.block_terms for every block of that binding."""

    partition: DefaultSource = "registry"   # the default partition's source (facility_template is decided per block)
    account_needed: bool | None = None      # the registry entry's account_required; None: a facility you bring yourself
    account_hint: str | None = None         # the registry entry's: where a user finds the account to charge


class BlockTerms(BaseModel):
    """The billed block a spend question is about — or, on the call that confirmed it, the block it started (a receipt).
    Set on needs_confirmation and needs_account (ensure_endpoint_up and run_shell), on the ensure_endpoint_up call that
    newly confirmed spend (its up/provisioning), and on connect_facility (the next block's defaults, before any spend).
    Only what the facility receives: a value a facility endpoint's schema drops at the wire reads as its own default."""

    facility: str | None = None
    queue: str | None = None                # the partition (Slurm) or queue (PBS); None: the facility's own default
    queue_source: QueueSource
    account: str | None = None              # None: no account is sent
    account_source: AccountSource
    account_required: bool = False          # the account floor: the facility starts no block without one
    account_hint: str | None = None         # the registry entry's: where a user finds the account to charge
    nodes: int | None = 1                   # None: not sent — the facility's own default size
    walltime: str | None = None             # HH:MM:SS (Slurm's D-HH:MM:SS too); None: the facility's own default
    walltime_source: WalltimeSource | None = None   # where it came from; None with no walltime sent
    # nodes × (walltime + the charge allowance a facility may bill past it: resources.CHARGE_ALLOWANCE_MIN), in hours,
    # or nodes × `min_charge_h` where that is longer: what this one block can bill at most
    max_node_hours: float | None = None
    min_charge_h: float | None = None       # the queue's minimum charge, in hours of this block (resources.min_hours)
    compute_only: bool = False              # a facility endpoint: no free login shape, every command bills
    # The block's slice of each node (hpc_bridge.resources): whole nodes (True), a slice (False), or not known (None:
    # the facility's own default); cores, memory and GPUs per node where they are known; and where the size came from.
    whole_node: bool | None = None
    cores_per_node: int | None = None       # a whole node: the node's count, when discovery or the registry knows it
    memory_gb: float | None = None          # per node
    memory_default: bool = False            # the partition's default memory per core (DefMemPerCPU): not sent
    gpus_per_node: int | None = None
    # `gpus_per_node` is the most the block can hold and bill, not what it surely gets: a whole node of a partition
    # whose nodes are not alike (resources.gpus_vary). The notices say "up to N GPUs".
    gpus_at_most: bool = False
    # The CPUs a command or row on the block can use — what `nproc` shows at its start; every one running at once
    # shares them — where a facility's template sets them: parsl's cores_per_node, Slurm's --cpus-per-task for the
    # worker's step. Below `cores_per_node` where the template gives the worker less than the block holds (and bills).
    # None: not set there — the worker gets the block's own CPUs.
    usable_cpus: int | None = None
    # A memory above the cores' ENFORCED per-core memory share (hpc_bridge.resources.cores_for_memory, the Anvil live
    # test of 2026-11-10): `cores_per_node` is the raised count the block asks for and bills, `cores_asked` the count
    # asked (None: not raised); `memory_share_mb` the partition's enforced share, MaxMemPerCPU, in MB per core (None:
    # none, or not known); `memory_share_known` whether it is known — a value, or known to be none (False: the terms
    # say the scheduler may give and bill more cores than asked).
    cores_asked: int | None = None
    memory_share_mb: int | None = None
    memory_share_known: bool = False
    size_source: SizeSource | None = None
    # Where a size nothing here asked for comes from: "the default: exclusive", "the facility's scheduler_options",
    # "the facility template's own default (parsl's is the whole node)" … — the terms never claim a slice they cannot
    # show (review round 1).
    size_why: str | None = None
    # The most this block can be charged, where the partition's billing weights are known (Slurm TRESBillingWeights):
    # `max_charge` in `charge_unit` — the allocation's own unit where the registry states one for the partition's kind
    # (AllocationUnits: Delta's GPU-hours, billing ÷ 1000, the billing said in the basis), else the facility's
    # allocation listing's units (e.g. SU), else "billing units" — and how it is reached ("8 cores × 0.55 h": the
    # walltime and the charge allowance, as `max_node_hours`). A size the facility decides is costed as a whole node:
    # never understated.
    max_charge: float | None = None
    charge_basis: str | None = None
    # batch row sizing: the block was derived from a batch's rows ("4 rows at once × (2 CPUs, 1.5 GB) + 1 CPU for
    # interactive commands"), and the workers it runs
    derived_from: str | None = None
    charge_unit: str | None = None
    # block environments: the session's env, which the block's commands run in (activated per command: never the
    # block's own, so choosing another needs no new block)
    env: EnvInfo | None = None
    # The queue the facility keeps for short tests (debug / interactive) that serves a block on this one, where the
    # registry names one, the facility takes a partition and the block is not already on it (hpc_bridge.queues): the
    # notice says its limits and its rate against this queue's. Never switched to by hpc-bridge: the agent proposes it.
    quick_partition: str | None = None


# ---- batch phase 2a: the budget envelope, Jobs mode (vault `Planned/Batch and swarm execution.md` §2, §3) --------

class UnledgeredJob(BaseModel):
    """A job of the user's the meter's sweep found that hpc-bridge did not start (a script's own sbatch, a subprocess):
    counted against the envelope until the user says it is not theirs (submit_job(exclude_jobs=[…])). Three kinds are
    hpc-bridge's own blocks — counted (they bill the same allocation), never ones to exclude (exclude_jobs refuses
    them): `session_block`, this session's compute block, which no reservation of the envelope stands for;
    `taken_for_block` (with `session_block`), a Globus Compute pilot taken for it while its job is not known (it is
    starting, or up with no worker naming its job yet) — another of the account's may be counted so, never one of the
    session's left out; `other_session_block`, another hpc-bridge session's block on this endpoint (its block record:
    an earlier session's, or a concurrent live one's). A job whose `name` says it is hpc-bridge's though no ledger here
    has it (`hpcb-job-…`: another server's; `parsl.Globus…`: a Globus Compute endpoint's block, likely hpc-bridge's) is
    named so, counted, and never offered for exclusion (#392). `unit`: what its figures count; one in another unit than
    its envelope's is never added to it, nor converted, and the envelope admits nothing while it can bill.
    `clock_unchecked`: an ended job the reading counted while no running job had checked the scheduler's clock (PBS with
    nothing running, or a running job whose times did not agree with it): it may have ended up to 26 h before the
    envelope opened (meter.ZONE_MARGIN_S) — over, never under; once a running job checks the clock, only what ran since
    the open counts."""

    native_id: str
    name: str | None = None
    state: str | None = None
    charged: float = 0.0
    committed: float = 0.0
    session_block: bool = False
    taken_for_block: bool = False
    other_session_block: bool = False
    unit: str | None = None
    clock_unchecked: bool = False


class JobInfo(BaseModel):
    """One job of an envelope, as the ledger and the latest meter reading have it. `state`: the scheduler's own word
    (PENDING, RUNNING, COMPLETED, FAILED, CANCELLED, TIMEOUT, …; HELD for a hand submit held for its adoption).
    `charged`: what it has billed (billing TRES × elapsed, never below the queue's minimum), `committed`: the most it
    can still bill (a running job's remaining walltime, a queued one's full walltime, each with the charge allowance a
    facility may bill past it), both in `unit`. `meter_source`: sacct | qstat (read), squeue (sacct did not list it:
    held at its worst case), missing (neither did: the same),
    times (a swarm's job that ended with no listing to read: billed from its start to when it was seen gone, never past
    its walltime), unlisted (a job its cancel found the scheduler lists no more, with nothing in the accounting yet:
    state ENDED — whether the cancel or the job itself ended it is not known —, held as last read, or at its worst case
    when never read; or a submit with no clear answer, of a job the scheduler does not list and whose history is too
    short to say whether it ran and ended: ENDED, no `native_id`, its worst case counted for good), walltime (a job
    submitted no-requeue, last seen running, whose time limit has run out since, with no reading to say how it ended:
    state ENDED, unconfirmed, held as last read — #368), reservation (a reservation charged its whole worst case at its
    close, never read), released (a compute block's reservation a stop left to the meter, ended unconfirmed — listed no
    more while last read queued, or its stop's time plus its walltime passed — held as last read), none (not read yet).

    `billed`: what it has billed, in `unit` — THE figure its envelope's `spent` counts (meter.billed; vault `Planned/One
    spend system.md` §6 step 1), never below `charged`; None when not known yet (no reading has read it: its worst case
    is held). `billed_basis`: where that figure comes from — scheduler (the accounting, as last read at `read_at`),
    clock (it runs, and its clock — its rate × the time since the start the scheduler reported, to its walltime and
    its hold — says more than that reading: the accounting lags) or worst_case (nothing read, or, of a job that is
    over, nothing since it waited in the queue: `billed` None, not known yet; a figure, a reservation charged its worst
    case at its close; 0, a refused job). `committed` stays the scheduler's (its hold less `charged`); its envelope's
    `committed` is its hold less `spent`, so while a clock runs the jobs' sum is more than the envelope's by the clocks
    (`EnvelopeInfo.spent_clock`). `read_at`: when the meter last read the scheduler's accounting of it (ISO UTC; None:
    never)."""

    job_id: str
    native_id: str | None = None
    source: Literal["submit_job", "adopt", "pool_block", "campaign", "swarm"] = "submit_job"
    state: str = "RESERVED"
    exit_code: int | None = None
    reason: str | None = None
    charged: float = 0.0
    committed: float = 0.0
    worst_case: float = 0.0
    unit: str = "billing units"
    meter_source: str = "none"
    tasks: int = 1
    throttle: int | None = None
    array_counts: dict[str, int] = Field(default_factory=dict)
    partition: str | None = None
    account: str | None = None
    walltime: str | None = None
    deadline: str | None = None
    script_path: str | None = None
    script_hash: str | None = None
    session_id: str | None = None
    # an adopted job — one that appeared while an approved hand submit ran, or one adopted with submit_job(adopt=…):
    # counted at its full request, with no deadline of the envelope's (it carries none) — hpc-bridge never cancels it
    # on its own (only on a cancel of this job id or a stop's jobs="cancel": the user's say-so)
    unheld: bool = False
    # block environments: the env its job.sh activates (frozen in the script, so in its hash)
    env: EnvInfo | None = None
    billed: float | None = None
    billed_basis: BilledBasis = "worst_case"
    read_at: str | None = None


class JobTerms(BaseModel):
    """What a job (or an array) will receive and can bill — the spend question's terms, and the receipt of the call that
    submitted it. `worst_case` = tasks × rate × max(walltime + the charge allowance, the queue's minimum charge)
    (resources.billed_hours): every task of an array, never the throttle's few. `binds`: the honest limit — what the
    envelope can and cannot bind. `site_backstop`: "none" unless the user named one (an sbank suballocation, a Slurm
    GrpTRESMins).
    `max_charge` / `charge_unit` / `charge_basis`: its worst case as every terms model states it (terms.cost_line, the
    one writer BlockTerms shares; step 3 of the one spend system) — in the allocation's own unit where the registry
    states one for the partition's kind (Delta's GPU-hours: billing ÷ 1000, rounded up to the cent, its billing said in
    the basis), else the facility's allocation listing's unit (Anvil's SU) or billing units; all None where `unit` is
    not the scheduler's billing on a partition whose charge weights are known (node-hours on a PBS queue: already the
    allocation's unit). Words only: the envelope still counts `worst_case` in `unit`, never the two added."""

    facility: str | None = None
    scheduler: str = "slurm"
    account: str | None = None
    partition: str | None = None
    nodes: int = 1
    whole_node: bool | None = None
    cores_per_node: int | None = None
    memory_gb: float | None = None
    gpus_per_node: int | None = None
    walltime: str
    tasks: int = 1
    throttle: int | None = None
    rate: float
    unit: str = "billing units"
    worst_case: float
    basis: str
    min_charge_h: float | None = None
    deadline: str
    script_path: str | None = None
    binds: str
    site_backstop: str = "none"
    env: EnvInfo | None = None   # block environments: the env the job runs in
    max_charge: float | None = None
    charge_unit: str | None = None
    charge_basis: str | None = None


class EnvelopeInfo(BaseModel):
    """A budget envelope (design §3): approved once by the session that owns it, enforced by the server for everything
    hpc-bridge starts. `state`: proposed (asked, not open) | open | exhausted (nothing more fits; what is in flight runs
    on) | draining (closed to admission — a drain or a stop that kept its jobs — while a job can still bill) | closed.
    `spent` + `committed` + `remaining` = `cap`, in `unit`. `owned`: this server's session approved it (any other asks
    again). `unledgered`: jobs it counts that hpc-bridge did not start.

    `spent` sums its rows' billed figures (each JobInfo's `billed`, a reservation's too, and the counted jobs' charges):
    while a row runs, the larger of the scheduler's last reading and its own clock (the user's D4). `spent_clock`: how
    much of `spent` is by those clocks — the accounting's own figure lags, and catches up by the job's end;
    `spent_worst_case`: how much is reservations charged their whole worst case at their close, never read (a
    campaign's pool; a block's whose job no reading read, or none since it waited in the queue: until one lists it, it
    may have started and billed); the rest is the scheduler's accounting. `read_at`: when the meter last read the
    scheduler's accounting for it (ISO UTC; None: never — a facility endpoint's is never read)."""

    envelope_id: str
    state: Literal["proposed", "open", "exhausted", "draining", "closed"]
    facility: str | None = None
    account: str | None = None
    unit: str = "billing units"
    cap: float
    spent: float = 0.0
    committed: float = 0.0
    remaining: float = 0.0
    max_jobs: int | None = None
    jobs: list[JobInfo] = Field(default_factory=list)   # its jobs (a compute block's reservation is not listed)
    tasks: int = 0                                       # array tasks admitted (what max_jobs counts)
    max_nodes_per_block: int | None = None
    accounts: list[str] = Field(default_factory=list)
    partitions: list[str] = Field(default_factory=list)
    deadline: str
    at_deadline: Literal["drain", "abort"] = "drain"
    site_backstop: str = "none"
    owned: bool = True
    binds: str = ""
    job_ids: list[str] = Field(default_factory=list)
    unledgered: list[UnledgeredJob] = Field(default_factory=list)
    excluded: list[str] = Field(default_factory=list)
    spent_clock: float = 0.0
    spent_worst_case: float = 0.0
    read_at: str | None = None


class EnvelopeRequest(BaseModel):
    """submit_job's `envelope`: what the user approves. `cap` in the facility's unit (the terms name it; default: this
    job's worst case); `deadline_hours` (default 24, at most 168); `max_jobs` (array tasks counted);
    `max_nodes_per_block`; allowed `accounts` / `partitions` (default: this job's account, any partition);
    `at_deadline`: drain (admit no more) or abort (cancel what is still running: its jobs at hpc-bridge's first
    reading of the envelope after the deadline whose live listing (squeue, qstat) answers — the next tool call that
    reads it, from any session, or a connect's catch-up —, only those that listing shows queued or running; a
    campaign's pool at its server's next pass; an adopted job with a time limit of its own runs on to it);
    `site_backstop`: the user's own words for a site limit that holds jobs past a cap (else "none")."""

    cap: float | None = None
    deadline_hours: float | None = None
    max_jobs: int | None = None
    max_nodes_per_block: int | None = None
    accounts: list[str] | None = None
    partitions: list[str] | None = None
    at_deadline: Literal["drain", "abort"] = "drain"
    site_backstop: str | None = None
    # batch phase 3a: the most blocks the campaign pools of this envelope may hold at once (the sum of their
    # max_blocks)
    max_concurrent_blocks: int | None = None


JobPhase = Literal["needs_confirmation", "needs_account", "refused", "busy", "queued", "running", "done", "failed",
                   "cancelled", "ended", "open", "exhausted", "draining", "closed"]


class ToolAnswer(BaseModel):
    """Every single-object tool answer: its FIRST field is `summary`, the one line a person reads first (display). A
    host may show a structured answer as a table of its first few fields, so the fields after it are ordered for that
    too: the state, then the one or two facts that say what happened, as scalars; ids, internal lists and the notice
    later (the vault's `Modules/display.md`, "Which fields lead"). The server fills `summary` at the tool boundary
    (server._install_headlines), never an answer's builder: an answer built outside the server has it empty."""

    summary: str = Field(default="", description=(
        "One line a person reads first: what this answer says, in plain words. Safe to show: the server builds it only "
        "from this answer's structured fields, never from a notice, a command, its output or an argument echoed back."))


class _OmitsNullReason(ToolAnswer):
    """An answer whose `reason` is left out when it is None, so a client that never meets a refusal sees no new field
    (swarm phase 2), and a host that shows an answer's first few fields shows a `reason` exactly when there is one, the
    next field moving up (ToolAnswer). Pydantic's own serializer, so the structured result and its text both leave it
    out; the JSON schema is unchanged (`reason` is optional in it). (Works on every pydantic 2.x: no new floor.)"""

    _ALSO_OMITTED: ClassVar[frozenset[str]] = frozenset()   # one answer's own, beside _OMITTED_WHEN_NULL

    @model_serializer(mode="wrap")
    def _omit_null_reason(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if isinstance(out, dict):   # (and the login footprint, where an answer has one: `_OmitsNullFootprint`)
            null = _OMITTED_WHEN_NULL | self._ALSO_OMITTED
            out = {k: v for k, v in out.items()
                   if not ((k in null and v is None) or (k in _OMITTED_WHEN_EMPTY and not v))}
        return cast("dict[str, Any]", out)


# The fields an answer leaves out when they are None: a refusal's `reason` (_OmitsNullReason), the login-node
# footprint (_OmitsNullFootprint, the value-study pilot of 2026-12-16) and what qualifies its session_spend, so an
# answer that has none carries none.
_OMITTED_WHEN_NULL = frozenset({"reason", "login_footprint", "session_spend_basis", "session_spend_other"})
# …when it is empty: what the session has up on its other facilities (EndpointStatus.elsewhere)
_OMITTED_WHEN_EMPTY = frozenset({"elsewhere"})
# …and a LoginStatus's exchange-consent fields (LoginStatus), so a login's own answer carries none of them
_CONSENT_FIELDS = frozenset({"consent", "consent_stands", "oauth_error"})


class _OmitsNullFootprint(ToolAnswer):
    """An answer with a `login_footprint` (LoginFootprint), left out when it is None — an answer on a facility endpoint,
    or one with no read of the login node, carries no new field (as _OmitsNullReason does for `reason`)."""

    @model_serializer(mode="wrap")
    def _omit_null_footprint(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if isinstance(out, dict):
            out = {k: v for k, v in out.items() if not (
                (k in _OMITTED_WHEN_NULL and k != "reason" and v is None) or (k == "services" and not v))}
        return cast("dict[str, Any]", out)


class JobStatus(_OmitsNullReason):
    """submit_job's answer. phase: needs_confirmation (nothing submitted: `reason` envelope_needed — no envelope yet;
    envelope_exhausted — it does not fit what is left; envelope_new_session — another session approved the envelope;
    and `terms` say what the yes approves) | needs_account | refused (`reason`; envelope_unit — a job the meter counts
    bills in another unit than the envelope, never added nor converted; no_login — no Globus login works, and the
    notice says how to sign in) | busy (`reason` login_channel_busy |
    meter_unread: nothing submitted and nothing refused — hpc-bridge's login channel was still busy or gave no
    answer (still warming, timed out), or the accounting could not be read before the envelope's first job, or the job
    would fit once the jobs it could not read just now are read as ended — their worst case is all that refuses it;
    endpoint_changed: the session's endpoint changed while the envelope was read (re-bound, torn down or rebuilt), so
    nothing was reserved or sent; the same call again shortly, no new yes; call_in_flight: a connect_facility or a
    teardown_endpoint of this facility is under way or waiting, so nothing was sent — make the call again once it has
    run, without confirm_spend first if that changed the route or the details: a yes given before was for the old
    terms) |
    queued | running |
    done | failed | cancelled | ended (the job, submitted; one that is over already has one of the last four)."""

    phase: JobPhase
    reason: str | None = None   # omitted when None (_OmitsNullReason)
    job: JobInfo | None = None
    terms: JobTerms | None = None
    envelope: EnvelopeInfo | None = None
    notice: str | None = None
    # block environments: a pending env whose build failed since the last answer, on the answer that first reports it
    # (as ensure_endpoint_up's and run_shell's): the job runs in the session's unchanged env
    env_failed: EnvInfo | None = None


class ShellOutcome(_OmitsNullReason):
    # needs_confirmation: a scheduler compute shape whose spend hasn't been acknowledged — the
    # command was NOT dispatched and no block was started (run ensure_endpoint_up(confirm_spend=True)).
    # running: the command was dispatched and is STILL executing past the client sync-wait — it was
    # NOT cut; `task_id` is a handle to poll for its result via poll_task(task_id). The task runs up
    # to the block walltime, and the block stays warm because a running task keeps it busy.
    # env_building (block environments): NOTHING ran — the session's env is being built, or rebuilt after a purge, on
    # the login node (free); the same command can be sent again once it is ready.
    # refused (swarm phase 2): nothing ran — `reason` says why (swarm_worker: a swarm is open and this call's
    # confirm_spend is a spend only its coordinator may start, or poll_task was asked for a command this agent did not
    # send; swarm_lead: a lead uses no login node and polls no command but its own nodes'; ledger_unreadable: whether a
    # swarm is open could not be read).
    # no_answer (a swarm node's command): its counterpart did not answer in time, so what the command did is unknown —
    # not a failure; `notice` says what is known and what to do (poll it again; or send the same command to the same
    # node, which runs it once).
    phase: Literal["complete", "cold_start", "failed", "needs_confirmation", "needs_account", "running", "env_building",
                   "refused", "no_answer"]
    reason: str | None = None   # omitted when None (_OmitsNullReason)
    exit_code: int | None = None
    stdout: str = ""
    stderr_snippet: str = ""
    block_state: Literal["warm", "cold", "provisioning"]
    session_spend: SessionSpend = None
    session_spend_unit: SessionSpendUnit = None
    session_spend_basis: SessionSpendBasis = None    # omitted when None (_OmitsNullReason)
    session_spend_other: SessionSpendOther = None    # omitted when None
    est_wait_s: int | None = None
    # phase="running": poll for this task's result with poll_task(task_id). None for every other phase.
    task_id: str | None = None
    # phase="running": the task's Globus Compute task id, when the service has assigned it. poll_task takes it too, and
    # it outlives this server: a new process answers it from the ledger (batch phase 1). None otherwise.
    globus_task_id: str | None = None
    # needs_confirmation / needs_account: the block the spend question is about (its queue, account, size), so the
    # question to the user names it. None for every other phase.
    block: BlockTerms | None = None
    notice: str | None = None
    # A hand sbatch/qsub while this session's envelope is open (batch phase 2a, D2): needs_confirmation names the
    # envelope it would count against; the confirmed call's answer lists the jobs it adopted (`jobs`, source "adopt").
    envelope: EnvelopeInfo | None = None
    jobs: list[JobInfo] = Field(default_factory=list)
    # block environments: a built env asked for earlier, which was PENDING (the session's own served meanwhile) and
    # whose build has failed since — on the answer that first reports it (once): its key, name and `error`. The
    # session's env is unchanged.
    env_failed: EnvInfo | None = None
    # Internal, never serialized: a `failed` outcome the worker itself answered (a result over Compute's size limit:
    # it ran the command) — a liveness proof, so warmth must not void the block's confirmation for it.
    _worker_answered: bool = PrivateAttr(default=False)
    # The command was never handed to a worker: the call gave up or refused before readying its session (a cold check,
    # a refusal) — positive evidence that nothing ran (sched_channel._sent_nothing: only then may a cancel be
    # sent another way)
    _sent_nothing: bool = PrivateAttr(default=False)
    # The command was refused where it was dispatched (under app.lock): the session's endpoint is not the one its tool
    # call started on (sched_channel.CALL_ENDPOINT) — nothing was sent anywhere (sched_channel._login raises
    # EndpointChanged on it)
    _endpoint_changed: bool = PrivateAttr(default=False)


class SizingCandidate(BaseModel):
    """One row size on one node, for the user to answer in sbatch terms: `cores` per row, each row's `memory_gb` share,
    and how many rows run at once (`concurrency`)."""

    cores: int
    memory_gb: float | None = None
    concurrency: int


class LoginFootprint(BaseModel):
    """hpc-bridge's own processes on the login node, as ONE read there counted them (hpc_bridge.footprint; the
    value-study pilot, 2026-12-16): its endpoint stays there between commands by design. `processes` counts the
    endpoint's manager, its user endpoints, their interchanges, the worker pools (`pool_processes`: each pool and its
    workers and helpers) and the launch shells that started them, plus any `other` process under them. `commands`:
    commands running there at the read (an agent's or hpc-bridge's own; the read itself not counted), which end with
    their work. `node`: the login node read; `read_at`: when (ISO-8601 UTC). `words`: all of it in one sentence — what
    to tell the user, as it is."""

    node: str
    processes: int
    managers: int = 0
    user_endpoints: int = 0
    interchanges: int = 0
    worker_pools: int = 0
    pool_processes: int = 0
    launch_shells: int = 0
    other: int = 0
    commands: int = 0
    read_at: str
    words: str


class BlockFacts(BaseModel):
    """What a block is (batch row sizing): measured from inside it (`source` "measured"), else what the partition or
    the registry says of a node of it. `cpus` are scheduler CPUs (a hardware thread where SMT is on); `memory_gb` the
    limit, `idle_memory_gb` what runs the rows holds of it; `workers` the pool's (a facility may fix it); `limits` a
    partition's caps; `candidates` the concurrency each row size gives on one node."""

    source: Literal["measured", "partition", "registry", "unknown"]
    cpus: int | None = None
    physical_cores: int | None = None
    threads_per_core: int | None = None
    memory_gb: float | None = None
    idle_memory_gb: float | None = None
    gpus: int | None = None
    gpu_kind: str | None = None
    workers: int | None = None
    workers_fixed: bool = False
    nodes: int | None = None
    limits: dict[str, Any] = Field(default_factory=dict)
    candidates: list[SizingCandidate] = Field(default_factory=list)


class BatchSizing(BaseModel):
    """A batch's rows and what the block gives them: per row `cores` (scheduler CPUs, as `-c` counts them), `memory_gb`
    (the row is killed at it) and `gpus`; at most `concurrency` at once; `pin` (each row on its own CPUs). `slots`: how
    many run at once on this block, `bound_by` what bounds them (concurrency | workers | gpus | memory | cpus | width).
    `defaulted`: what hpc-bridge chose because the call did not; `missing`: what a `needs_sizing` answer asks for;
    `derived`: the block was derived from these rows (size first)."""

    cores: int | None = None
    memory_gb: float | None = None
    gpus: int | None = None
    concurrency: int | None = None
    pin: bool = True
    slots: int | None = None
    bound_by: str | None = None
    defaulted: list[str] = Field(default_factory=list)
    missing: list[str] = Field(default_factory=list)
    derived: bool = False


class SizingProposal(BaseModel):
    """A size measured from rows that ran (a pilot, or a row killed at a default memory): `cores` = ⌈CPU-s ÷ wall⌉,
    `memory_gb` = 1.25 × the peak RSS rounded up to a quarter GB, the `concurrency` the block then fits; `evidence`
    each row's use. `cores` None: no row's CPU-seconds could be read — no evidence of its cores (ask the user)."""

    cores: int | None = None
    memory_gb: float
    gpus: int = 0
    concurrency: int = 0
    evidence: list[dict[str, Any]] = Field(default_factory=list)


class Elsewhere(BaseModel):
    """Another facility that still has something of ours up or running, on a stop's or a teardown's answer, which is
    for its own facility alone (`EndpointStatus.elsewhere`). As this process last knew it, or the ledger has it: nothing
    was asked there. `block_state` and `block_job_id`: its compute block ("cold": none known). `earlier_blocks`: blocks
    another hpc-bridge server left there that may still bill, each by its scheduler job (its block request where no job
    is known). `commands`: commands of ours still running on it. `batches`, `campaigns`, `swarms`: the ids of those
    still at work. `stop`: the call that stops it, or the user's own cancel where none of ours can."""

    facility: str
    endpoint_id: str | None = None
    block_state: Literal["warm", "cold", "provisioning"]
    block_job_id: str | None = None
    commands: int = 0
    earlier_blocks: list[str] = Field(default_factory=list)
    batches: list[str] = Field(default_factory=list)
    campaigns: list[str] = Field(default_factory=list)
    swarms: list[str] = Field(default_factory=list)
    stop: str
    # of a campaign (its id) whose blocks are jobs of their own: which can still bill, until when, and what ends them —
    # for the notice's sentence (hpc_bridge.elsewhere), never serialized
    _bills: dict[str, str] = PrivateAttr(default_factory=dict)


class EndpointStatus(_OmitsNullReason):
    # needs_confirmation: a scheduler compute block was requested without an explicit spend
    # acknowledgement — nothing was provisioned; re-call with confirm_spend=True to proceed. (reason
    # endpoint_changed: the session's endpoint changed while the block's envelope was read — nothing started, the yes
    # asked again on the endpoint bound now.)
    # draining: stop_endpoint did NOT confirm that spend stopped. The cases, which the notice and
    # `spend_stopped` tell apart:
    #   - a facility reached over SSH, where a block is a scheduler job of hpc-bridge's own: its cancel was sent but
    #     not confirmed (the scheduler still lists it), or could NOT be sent (the login node did not answer, or was
    #     busy with another scheduler command of ours). The job's own idle end and its walltime are the backstop, and
    #     calling stop_endpoint again confirms (`spend_stopped` None: unknown).
    #   - a facility multi-user endpoint, or an endpoint the user runs: NO cancel was issued — hpc-bridge has no
    #     cancel channel there. It stopped submitting; the block bills until the facility's idle-release or its
    #     walltime. FINAL: calling again never yields "down". The notice names the block's scheduler
    #     job (`block_job_id`), the latest it can bill until, and the user's own cancel command
    #     (`spend_stopped` False while a block is presumed up or a check of ours is queued).
    #   - hpc-bridge's ledger is there but could not be read (a teardown too): which work is ours is not known, so
    #     nothing more was released. The notice says whether another process holds it (call again soon) or it cannot
    #     be read (the user is told).
    #   - another call had the user's yes to a new block while this one ran (a teardown too): that block is left as it
    #     is, whatever became of the one this call was for (`spend_stopped` False). Call again for it.
    #   - a teardown deleted the endpoint, but a block that an older hpc-bridge started through it could not be shown to
    #     have ended, or the record of such blocks could not be read (`spend_stopped` None).
    # Never claim "down" while spend may continue — an agent that reads "down" walks away while the
    # block may still burn (issues #24, #178).
    # tearing_down: teardown_endpoint started the login-node ops (gce stop + delete over SSH) and they outlived
    # the call's wait — they keep running in the server; call teardown_endpoint again to confirm 'down'.
    # (Expanse, live 2026-09-04: stop + delete take ~3 min on its filesystem, past the client's tool window.)
    # needs_account: the facility requires an allocation account for every block and none is set — nothing was
    # provisioned; re-call with account=… (a LOGIN NAME is not an account) and confirm_spend=True to proceed.
    # refused (swarm phase 2): nothing was set or started — `reason` says why (swarm_worker: a swarm is open and a
    # billed block is a spend only its coordinator may start; ledger_unreadable: whether a swarm is open could not be
    # read; envelope_unit: a job the meter counts in this session's open envelope bills in another unit than it).
    # busy: nothing was done — `reason` call_in_flight: teardown_endpoint while another counted tool call is still
    # running (its tool, age and the most it can still block named: call again when it ends); or a block's admission
    # while a connect_facility or a teardown of its facility is under way or waiting, a stop while one is under way
    # (made again once it has run, the call states the block's terms as they are then; a stop after a teardown answers
    # down) (sched_channel.rebind_guard); or a yes to a new block while a teardown that answered tearing_down runs on.
    status: Literal["up", "provisioning", "down", "needs_confirmation", "needs_account", "draining", "tearing_down",
                    "refused", "busy"]
    reason: str | None = None   # omitted when None (_OmitsNullReason)
    block_state: Literal["warm", "cold", "provisioning"]
    session_spend: SessionSpend = None
    session_spend_unit: SessionSpendUnit = None
    session_spend_basis: SessionSpendBasis = None    # omitted when None (_OmitsNullReason)
    session_spend_other: SessionSpendOther = None    # omitted when None
    endpoint_id: str | None = None   # (after the fields a person reads first: ToolAnswer)
    # Scheduler queue/partition this shape will provision onto (from the discovery selection gate,
    # or the facility default). None for the login shape.
    partition: str | None = None
    # Allocation/account this scheduler shape charges to (from connect_facility's selection, or the
    # facility default). None for the login shape.
    account: str | None = None
    # The scheduler job id of the billed block this result is about, when hpc-bridge knows it: from the block's check
    # once it is up; while it provisions on a facility reached over SSH, the job hpc-bridge submitted for it (queued,
    # HELD or starting); on a stop or a detach of a facility
    # endpoint, the block left running (the notice names the command that ends it); on a stop or a teardown that left
    # none of its own running, the new block another call confirmed meanwhile. None: unknown, or no block.
    block_job_id: str | None = None
    # stop_endpoint / teardown_endpoint: is the spend stopped? True ONLY when an SSH stop's cancel was confirmed
    # (`down`) — on the facility stopped: another facility's jobs of ours are `jobs_elsewhere`, still counted (#368).
    # False: a block may still bill — a facility endpoint left one running or a check of ours queued there
    # (never True on a facility endpoint: nothing here can cancel its block), another call had the user's yes to a new
    # block meanwhile, the stop was refused, a command of
    # ours is still out on an endpoint that reads offline (`draining`, nothing released: it may still run on a block
    # already submitted), or a check or command of ours is still pending on an endpoint that reads offline (its state
    # unread included: it can start a block once that endpoint runs again). None: not known either way (an unconfirmed
    # SSH cancel, an offline endpoint whose record of our checks cannot be read or with a batch submit of unknown fate,
    # a facility block presumed released by now, no block known), and on every other result. An offline endpoint with
    # nothing of ours pending there answers `down` with None (its block exits without its manager; nothing confirmed).
    spend_stopped: bool | None = None
    # needs_confirmation / needs_account: the block the spend question is about. On the call that newly confirmed spend
    # (up / provisioning): the block it confirmed (a receipt — a one-call start still shows what it started); a poll
    # that passes confirm_spend=True again on a block already confirmed carries none. None for the login shape (free).
    block: BlockTerms | None = None
    # A compute block's own budget: needs_confirmation — the envelope the yes counts it in, as it stands (state
    # `proposed`: the one the yes opens; the notice says what the yes does to it); up / provisioning — the one it is
    # reserved in; refused (`reason` envelope_*) — the one with no room. In the unit the block's terms speak in.
    # Omitted when None: the login shape, a block nothing bounds, or no ledger here.
    envelope: EnvelopeInfo | None = None
    _ALSO_OMITTED: ClassVar[frozenset[str]] = frozenset({"envelope"})
    notice: str | None = None
    # provisioning: a repair of the endpoint's broken environment needs an SSH login the USER opens in their own
    # terminal (a password / one-time code) — relay this command, as connect_facility's needs_preauth; never handle the
    # secret. Then call ensure_endpoint_up again: the repair rides that connection.
    preauth_command: str | None = None
    # stop_endpoint / teardown_endpoint while Jobs-mode jobs of ours can still bill (batch phase 2a): each one — its
    # scheduler id, state and what it can still bill. needs_confirmation asks jobs="cancel"|"keep"; a stop or a teardown
    # that kept them, or whose cancel is not confirmed, names them here (draining, never down).
    jobs: list[JobInfo] = Field(default_factory=list)
    # stop_endpoint: Jobs-mode jobs of ours on ANOTHER facility than the one stopped, which no call here can end (#368)
    # — each with how it ends (connect_facility to its facility, then cancel), still counted, never said stopped. A
    # stop's `status`, `spend_stopped` and `jobs` speak for its own facility alone: `down` with this list non-empty
    # means nothing of ours bills THERE, never that all spending stopped.
    jobs_elsewhere: list[JobInfo] = Field(default_factory=list)
    # stop_endpoint / teardown_endpoint: this session's OTHER connected facilities with a block that may still bill, or
    # commands, batches or campaigns of ours still at work — and any other facility where a campaign tied to no endpoint
    # has a block that can still bill — each with the call that stops it. Not touched by this call: `status`,
    # `block_state` and `spend_stopped` speak for its own facility alone. Left out when there is none.
    elsewhere: list[Elsewhere] = Field(default_factory=list)
    # stop_endpoint / teardown_endpoint while a swarm's job can still bill (swarm phase 3): each swarm.
    # needs_confirmation asks swarms="cancel"|"keep"; a stop that kept one names it (draining, never down).
    swarms: list[SwarmInfo] = Field(default_factory=list)
    # up: the compute block as its check measured it from inside (batch row sizing) — CPUs, memory, GPUs, workers.
    measured: BlockFacts | None = None
    # block environments: the session's env (the one its commands run in), or — on the call that asked for one whose
    # build failed — that one, saying why (the session's own is then unchanged). None: no env.
    env: EnvInfo | None = None
    # block environments: a built env asked for by an EARLIER call, which was pending (the session's own served
    # meanwhile) and whose build has failed since — on the answer that first reports it (once): its key, name and
    # `error`. `env` stays the session's (unchanged).
    env_failed: EnvInfo | None = None
    # an endpoint hpc-bridge stood up over SSH (the value-study pilot, 2026-12-16): its own processes on the login node,
    # from one read there (LoginFootprint) — on the call that brings the login node up, a stop's answer (what is LEFT
    # there: the endpoint stays for reuse) and a teardown's (read after it). Left out when None: no such read.
    login_footprint: LoginFootprint | None = None
    # (not on the wire) the block part refused this call's arguments and set nothing — so the env asked with them is
    # not applied either (block environments, review R2-S1: never read from the notice's words)
    _nothing_set: bool = PrivateAttr(default=False)
    # (not on the wire) a stop's or teardown's needs_confirmation: the answers it asks for (`jobs`, `campaigns`,
    # `swarms`; several, from the one ask's merge, earlier.questions), so the whole call can be named
    # (stopping._whole_call) — never read from the notice's words
    _asks: tuple[str, ...] = PrivateAttr(default=())
    # (not on the wire) a `provisioning` answer a wait can help — a check sent to the block still out (or landed, its
    # answer unread) when the answer was decided under the session's lock (`_watch`), no verdict that ends the polling
    # (bring_up._cold_verdict), no login the user must open (`preauth_command`), no facility endpoint reading offline or
    # past its five-minute notice, and no job the scheduler holds: what
    # ensure_endpoint_up's `wait_s` watches (bring_up._wait_for_block). Never read from the notice's words
    _waits: bool = PrivateAttr(default=False)
    # (not on the wire) with `_waits`: the check this call's own pass left out (warmth.Watch), taken under the lock —
    # never looked up again after it, when another call may have read it meanwhile (the answer would lose its wait) or
    # sent another
    _watch: Any = PrivateAttr(default=None)
    # (not on the wire) a stop's release the scheduler confirmed: its own `released …` line — nothing of the
    # endpoint's blocks is listed but what its keep scope spared (stopping._stop_endpoint_blocks). What a kept pool's
    # words rest on (the branch's review round 4: they said "spared by the release" of a release that never went) —
    # never read from the notice's words
    _released: str | None = PrivateAttr(default=None)


# ---- batch phase 1 (vault `Planned/Batch and swarm execution.md`) ----------------------------------------------------

BatchPhase = Literal["admitting", "waiting", "needs_confirmation", "needs_sizing", "needs_account", "done", "cancelled",
                     "refused",
                     # a job- or env- id's (batch phase 2a; status answers them in this one model); `ended`: a job the
                     # scheduler lists no more after a cancel, with no accounting yet — how it ended is not known
                     "queued", "running", "failed", "ended", "open", "exhausted", "draining", "closed",
                     # status() with no id: the ledger's listing
                     "listed"]
TaskState = Literal["backlog", "in_flight", "submit_unknown", "presumed_lost", "done", "failed", "lost", "cancelled"]


class BatchCounts(BaseModel):
    """How many rows are in each state. `in_flight`, `submit_unknown` and `presumed_lost` hold a window slot."""

    backlog: int = 0
    in_flight: int = 0
    done: int = 0
    failed: int = 0
    lost: int = 0
    presumed_lost: int = 0
    submit_unknown: int = 0
    cancelled: int = 0


class BatchTaskResult(BaseModel):
    """One row as the ledger has it. `tail` / `stderr_tail`: the last few kB of the attempt's streams; the whole
    (capped) stream is at `stdout_path` on the facility. `started_at`: when the attempt started on the block (epoch).
    `settled_by`: what settled it — `result`, `evidence: …`, `presumption`, `cancel`."""

    index: int
    state: TaskState
    attempt: int = 0
    row: Any = None
    exit_code: int | None = None
    tail: str = ""
    stderr_tail: str = ""
    stdout_path: str | None = None
    stdout_bytes: int | None = None
    truncated: bool = False
    job_id: str | None = None
    host: str | None = None
    started_at: float | None = None
    settled_by: str | None = None
    task_id: str | None = None
    # batch row sizing: the attempt's own use, from inside its block — its peak RSS (sampled each second), CPU-seconds,
    # wall seconds, what nproc said to it, the CPUs (and GPUs) it ran on; `why` the wrapper ended it (timeout,
    # cancelled, memory); `over_size` what it ran over (cores, memory)
    peak_rss_mb: float | None = None
    cpu_s: float | None = None
    wall_s: float | None = None
    nproc: int | None = None
    cpus: str | None = None
    gpu_ids: str | None = None
    why: str | None = None
    # whether the attempt really ran pinned to its CPUs (False: taskset was missing on the node or refused the mask —
    # it could use every CPU of the block); None: not known (an unsized row, a result from before row sizing)
    pinned: bool | None = None
    over_size: list[str] = Field(default_factory=list)
    # the row ran srun steps of its own (seen while they ran): a step runs on CPUs Slurm picks within the block, not
    # the row's slot, and outside its memory watch; None: not known (a result from before this was reported)
    srun_steps: bool | None = None


class LedgerEntry(BaseModel):
    """One record of the ledger, as status() with no id lists it — read from the ledger alone (nothing is ticked or
    collected). `counts`: a batch's rows (done, failed, cancelled, in_flight), a job's array tasks by state, a swarm's
    nodes by state (starting, free, assigned, draining, lost, ended). An envelope's `spent` / `committed` / `cap` are
    its meter's last reading. `command`: a record's command or what it is made of, in a few words; an envelope has one
    when it is the budget of a session's compute blocks, and none when jobs and campaigns run in it. `stale`: why an
    ACTIVE record looks abandoned (its server gone, its block's config retired, its last reading old) — status(id) or
    cancel(id) acts on it."""

    id: str
    kind: Literal["batch", "job", "envelope", "campaign", "swarm"]
    facility: str | None = None
    state: str
    active: bool
    created_at: str
    tasks: int | None = None
    counts: dict[str, int] = Field(default_factory=dict)
    spent: float | None = None
    committed: float | None = None
    cap: float | None = None
    unit: str | None = None
    command: str | None = None
    stale: str | None = None
    env: str | None = None   # block environments: the env a batch or job runs in, in a few words


def _without_empty(out: Any) -> Any:
    """A serialized answer without its fields that say nothing (None, "", an empty list or dict); a 0 and a False stay,
    and so does `summary`, which every answer has."""
    return {k: v for k, v in out.items() if k == "summary" or v not in (None, "", [], {})} \
        if isinstance(out, dict) else out


class _OmitsEmpty(BaseModel):
    """A part of an answer sent once per node or record, so what it does not know is left out."""

    @model_serializer(mode="wrap")
    def _omit_empty(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        return cast("dict[str, Any]", _without_empty(handler(self)))


class ServiceInfo(_OmitsEmpty):
    """A service that a program on a node advertises (it wrote the name and the port there; the node program checked
    whether something listens). In another record's own answer `facility`, `holder` and the times are left out."""

    name: str
    host: str | None = Field(default=None, description="where other nodes reach it: that node's own address; left "
                                                       "out when not known")
    port: int
    protocol: Literal["tcp", "http", "grpc"]
    ready: bool = Field(description="its program says it is ready")
    listening: bool | None = Field(default=None, description=(
        "something listens on the port there; left out when the node could not tell"))
    loopback_only: bool = Field(description="it listens on 127.0.0.1 alone: no other node can reach it")
    meta: dict[str, bool | int | float] = Field(default_factory=dict, description="numbers its program gave with it")
    facility: str | None = None
    holder: str | None = Field(default=None, description="the job, swarm, campaign or block it runs in, as `id` takes "
                                                         "it")
    node: str | None = None
    walltime_left_s: int | None = Field(default=None, description="what is left of its job's walltime")
    age_s: int | None = Field(default=None, description="how long ago the node said so: every 5 minutes, and "
                                                       "on a change")
    stale: bool = Field(default=False, description=(
        "the node went quiet, or its mailbox could not be read lately: it may be gone"))
    ended: bool | None = Field(default=None, description="its job or block is over: nothing is there now")
    forward: str | None = Field(default=None, description=(
        "a line for the user to run on their own machine, to reach it there; never run by hpc-bridge"))


class BatchStatus(_OmitsNullFootprint):
    """run_batch's and status's answer.

    phase: `admitting` — rows go to the confirmed block as window slots free; `waiting` — accepted, nothing admitted
    yet (the block is still starting, or its remaining walltime is not known); `needs_confirmation` — admission is
    paused and resumes only with run_batch(batch_id=…, confirm_spend=True) (`reason` says why: the block's walltime, a
    reap, a stop, a server restart, a drain); `needs_account` — as run_shell; `done` — every row settled; `cancelled`;
    `refused` — this call was refused (`reason`), nothing was recorded or admitted.

    status() answers every kind of id in this one model (`kind`): a batch (`batch-…`, the fields above), a job
    (`job-…`: `job`, `envelope`; phase queued | running | done | failed | cancelled | ended) or an envelope (`env-…`:
    `envelope`; phase open | exhausted | draining | closed). With no id it lists the ledger (`kind` list, phase listed:
    `entries`, `total`, `next_offset`), and with detail="services" what the programs on its nodes advertise (`kind`
    services, phase listed: `services`, `total`, `next_offset`; a job's and a swarm's own answer has its `services`
    too, where it has any: 16 at most, and the notice says how many there are). A swarm's answer is a summary; with
    detail="nodes" its nodes and workers a page at a time (`total`, `next_offset`). A `detail` that no kind has, or
    that the id's kind has not, is refused (reason bad_detail)."""

    phase: BatchPhase
    kind: Literal["batch", "job", "envelope", "list", "campaign", "swarm", "services"] = "batch"
    tasks: int = 0
    batch_id: str | None = None   # (after the fields a person reads first: ToolAnswer)
    chunk: int = 1
    capacity: int = 0
    admitted: int = 0
    counts: BatchCounts = Field(default_factory=BatchCounts)
    results: list[BatchTaskResult] = Field(default_factory=list)
    offset: int = 0
    next_offset: int | None = None
    results_dir: str | None = None
    blocks_seen: list[str] = Field(default_factory=list)
    # another server holds this batch's lease: this answer is a read of the ledger, and this server admits nothing
    owner: str | None = None
    reason: str | None = None
    # needs_confirmation / needs_account: the block the spend question is about; on the call that newly confirmed
    # spend (a run_batch with confirm_spend=True): the block it confirmed (a receipt), as ensure_endpoint_up's
    block: BlockTerms | None = None
    session_spend: SessionSpend = None
    session_spend_unit: SessionSpendUnit = None
    session_spend_basis: SessionSpendBasis = None    # omitted when None (_OmitsNullReason)
    session_spend_other: SessionSpendOther = None    # omitted when None
    notice: str | None = None
    job: JobInfo | None = None
    envelope: EnvelopeInfo | None = None
    entries: list[LedgerEntry] = Field(default_factory=list)   # kind list: this page of the ledger
    total: int | None = None                                    # kind list: how many match the filters
    # batch row sizing: the rows' size and what the block gives them; `facts` (needs_sizing) what the block is or would
    # be; `proposal` (needs_sizing after a pilot or a memory kill at a default size) the size the rows' own use suggests
    sizing: BatchSizing | None = None
    facts: BlockFacts | None = None
    proposal: SizingProposal | None = None
    env: EnvInfo | None = None   # block environments: the env every row of the batch runs in (its own, recorded)
    # a pending env whose build failed since the last answer, on the answer that first reports it (as
    # ensure_endpoint_up's): a batch with no env of its own runs in the session's unchanged one
    env_failed: EnvInfo | None = None
    # batch phase 3a: a `camp-…` id's campaign (kind "campaign")
    campaign: CampaignInfo | None = None
    # swarm phase 3: a `swm-…` id's swarm (kind "swarm"): its job and its nodes
    swarm: SwarmStatus | None = None
    # status() with no id, on an endpoint hpc-bridge stood up over SSH whose login node is up: hpc-bridge's own
    # processes there, from one read (LoginFootprint; reused for a minute). Left out when None.
    login_footprint: LoginFootprint | None = None
    # what programs on its nodes advertise (hpc_bridge.services). Left out when there is none.
    services: list[ServiceInfo] = Field(default_factory=list)


class BlockLeft(BaseModel):
    """A block that can still bill after a cancel: its job, the latest it can bill to (ISO, UTC) and how it ends."""

    job_id: str | None = None
    bill_until: str | None = None
    how_to_end: str


class CancelResult(ToolAnswer):
    """cancel's answer. status: `down` — nothing of the batch is in flight (the session's block may still bill: see
    `blocks_left`); `draining` — tasks are still in flight (an abort ends them; a drain lets them finish); `refused`.

    A swarm node given back (`cancel("hnd-…")`): `status` is the node's handle's — `down` once nothing of the worker
    runs there, `draining` while its commands end — never the swarm's. `node`, `swarm_id` and `swarm_state` say which
    node of which swarm, and whether that swarm is still open (its node then free, still billed with its job, which
    `blocks_left` names, until that job ends)."""

    status: Literal["down", "draining", "refused"]
    mode: Literal["drain", "abort"] = "drain"
    in_flight: int = 0
    id: str   # (after the fields a person reads first: ToolAnswer)
    backlog_dropped: int = 0
    blocks_left: list[BlockLeft] = Field(default_factory=list)
    node: int | None = None             # (a node give-back's alone: left out of every other cancel's answer)
    swarm_id: str | None = None
    swarm_state: Literal["open", "closing", "closed"] | None = None
    notice: str | None = None
    # Internal, never serialized: what became of this campaign cancel's end, in the three states
    # (pool_backend.Ended.went): "sent" (its end marker came back, or a steward accepted it), "maybe" (it may have run:
    # no answer came back), "none" (positive evidence it was never sent). An envelope's cancel says its campaigns "were
    # sent their abort" only on "sent" (sched_jobs.cancel; the follow-up PR's review rounds 4–6)
    _went: str = PrivateAttr(default="none")

    @model_serializer(mode="wrap")
    def _omit_null_node(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        """A node give-back's fields are left out of every other cancel's answer (as `_OmitsNullReason` leaves out a
        `reason`): the JSON schema is unchanged."""
        out = handler(self)
        if isinstance(out, dict):
            out = {k: v for k, v in out.items() if not (k in _NODE_GIVE_BACK and v is None)}
        return cast("dict[str, Any]", out)


_NODE_GIVE_BACK = frozenset({"node", "swarm_id", "swarm_state"})


# ---- batch phase 3a: campaign pools (vault `Planned/Batch and swarm execution.md` §7, §10 "Phase 3") -----------------

class CampaignPool(BaseModel):
    """open_campaign's `pool`: what each block of the campaign's own pool is, and how many at once. `max_blocks`,
    `walltime` (HH:MM:SS, per block) and `task_walltime_s` (the most seconds one row of any batch of the campaign may
    run; it fixes the pool's drain period) are required. The size words are ensure_endpoint_up's (`cores`,
    `memory_gb`, `gpus` per block; `whole_node`; `nodes` 1 only). `workers_per_node`: default one per GPU, else one
    per core of the block. `max_idletime`: seconds an idle block is kept (default 120). A block is not released before
    it is as old as its queue's minimum charge, which is paid in any case. Any other key is refused by name."""

    model_config = ConfigDict(extra="allow")

    max_blocks: int | None = None
    walltime: str | None = None
    task_walltime_s: float | None = None
    partition: str | None = None
    account: str | None = None
    nodes: int | None = None
    cores: int | None = None
    memory_gb: float | None = None
    gpus: int | None = None
    whole_node: bool | None = None
    workers_per_node: int | None = None
    max_idletime: float | None = None


class CampaignTerms(BaseModel):
    """What a campaign's pool may start and bill: the spend question's terms, and the receipt of the yes.
    `worst_case` = max_blocks × rate × (hours to the deadline × max(life + A, min_charge) ÷ life + after ×
    max(walltime + A, min_charge)), life = min(max(idle, min_life), drain_period, walltime) and A the charge allowance a
    facility may bill each block past its end (resources.CHARGE_ALLOWANCE_MIN): blocks back to back until the deadline,
    each charged at least the queue's minimum, plus the one straddling it (`after` 1; 2 on PBS and facility endpoints,
    which no --deadline reaches) — `pool_terms.worst_case`. `binds`: what the envelope can and cannot bind.
    `max_charge` / `charge_unit` / `charge_basis`: its worst case as every terms model states it (terms.cost_line, the
    one writer BlockTerms shares; step 3 of the one spend system) — in the allocation's own unit where the registry
    states one for the partition's kind (Delta's GPU-hours: billing ÷ 1000, rounded up to the cent, its billing said in
    the basis), else the facility's allocation listing's unit (Anvil's SU) or billing units; all None where `unit` is
    not the scheduler's billing on a partition whose charge weights are known (node-hours on a PBS queue: already the
    allocation's unit). Words only: the envelope still counts `worst_case` in `unit`, never the two added."""

    facility: str | None = None
    scheduler: str = "slurm"
    account: str | None = None
    partition: str | None = None
    nodes_per_block: int = 1
    max_blocks: int
    init_blocks: int = 0
    min_blocks: int = 0
    cores_per_node: int | None = None
    memory_gb: float | None = None
    gpus_per_node: int | None = None
    # the workers a block runs (parsl's worker pool: max_workers_per_node, at most one per CPU its worker gets), and
    # the CPUs a row's processes can use — BlockTerms.usable_cpus: set where a facility's template sets them
    workers_per_node: int | None = None
    usable_cpus: int | None = None
    walltime: str
    task_walltime_s: float
    drain_period_s: int
    # where a facility's template renders no drain_period (0): each row starts only while its block has the row's
    # task_walltime_s (+ its tail and margin) left, checked in the block itself
    row_walltime_check: bool = False
    max_idletime_s: float
    # no block is released for idleness before it is this old: its queue's minimum charge (hpc-bridge's own blocks)
    min_life_s: float | None = None
    rate: float
    unit: str = "billing units"
    min_charge_h: float | None = None
    worst_case: float
    basis: str
    deadline: str
    binds: str
    site_backstop: str = "none"
    max_charge: float | None = None
    charge_unit: str | None = None
    charge_basis: str | None = None


class CampaignInfo(BaseModel):
    """A campaign: its own pool on its own user endpoint. `state`: open (admitting) | paused (admitting nothing until
    open_campaign(campaign_id=…, confirm_spend=True); `reason` says why: a drain, a restart, another session, the
    deadline, a stop that kept it) | aborting (ending its user endpoint and blocks) | closed. `user_endpoint_config`:
    the pool's config as sent, fixed at the open. `token`: its block request, which names its user endpoint in that
    endpoint's own log. `window`: tasks out at once (max_blocks × nodes × workers; one per block until a block reports
    its workers); `chunk`: rows per task now."""

    campaign_id: str
    state: Literal["open", "paused", "aborting", "closed"]
    reason: str | None = None
    user_endpoint_config: dict[str, Any] = Field(default_factory=dict)
    token: int
    uep_id_seen: str | None = None
    window: int = 1
    workers_per_block: int | None = None
    chunk: int = 1
    batch_ids: list[str] = Field(default_factory=list)
    blocks_seen: list[str] = Field(default_factory=list)
    counts: dict[str, int] = Field(default_factory=dict)
    deadline: str | None = None
    drain_period_s: int = 0
    max_idletime_s: float = 0.0
    min_life_s: float | None = None   # as in its terms: no block is released for idleness before it is this old
    envelope_id: str | None = None


CampaignPhase = Literal["needs_confirmation", "needs_account", "refused", "busy", "open"]


class CampaignResult(_OmitsNullReason):
    """open_campaign's answer. phase: needs_confirmation (nothing opened or started: `terms`, the `envelope` it would
    open or use, and `user_endpoint_config` — the template keys the pool would send, its own token added on the yes;
    `reason` envelope_needed | envelope_exhausted | envelope_new_session | restart) | needs_account | refused
    (`reason`: mep — a facility endpoint whose template could not be read —, not_rendered — a key the pool needs that
    the facility's template fixes otherwise —, schema, no_consent, unreachable — the facility's compute nodes cannot
    reach the exchange the blocks take their work over —, no_facility, invalid, unbounded, envelope_limit,
    envelope_ceiling, envelope_unit — a job the meter counts bills in another unit than the envelope —, no_login — no
    Globus login works, and the notice says how to sign in —, closed) | busy
    (`reason` login_channel_busy | meter_unread | installing | failed | endpoint_changed | call_in_flight: nothing
    opened and nothing refused — the envelope's first admission waits for one reading of what else the user runs, and
    the program each block runs has to be on the facility; the session's endpoint changed while it was read; the same
    call again shortly, no new yes — but call_in_flight: a connect_facility or a teardown_endpoint of this facility is
    under way or waiting; made again once it has run, the call states its terms afresh) | open (`campaign`: opened
    — or resumed — with NO block started: its pool's first block starts with the first row admitted)."""

    phase: CampaignPhase
    reason: str | None = None   # omitted when None (_OmitsNullReason)
    campaign: CampaignInfo | None = None
    terms: CampaignTerms | None = None
    envelope: EnvelopeInfo | None = None
    user_endpoint_config: dict[str, Any] | None = None
    notice: str | None = None


BatchStatus.model_rebuild(raise_errors=False)   # its `campaign` is defined above it (its `swarm`: at the end)


class TransferResult(_OmitsNullReason):
    """What became of one file that `transfer_file` was asked to move. Never anything of what is in the file."""

    phase: Literal["complete", "refused", "failed", "cold_start"] = Field(description=(
        "complete: it is there, whole. refused: nothing was moved, `reason` says why. failed: an error; `notice` says "
        "whether something may have arrived. cold_start: the free login shape is coming up, call again."))
    reason: str | None = None   # omitted when None (_OmitsNullReason)
    direction: Literal["put", "get"]
    size_bytes: int | None = None
    remote_path: str
    local_path: str
    sha256: str | None = None
    facility: str | None = None
    shape: str | None = Field(default=None, description="where it ran: login (free) or compute (a facility's own "
                                                        "endpoint, whose block was up already)")
    notice: str | None = None


class LoginShellResult(ToolAnswer):
    """Result of a read-only login-node command (facility discovery) — a separate channel
    from the compute-block `ShellOutcome`: no block, no allocation, no session spend (unless the
    command itself submits a scheduler job, which bills the allocation; the notice says so)."""

    exit_code: int
    stdout: str = ""
    stderr_snippet: str = ""
    notice: str | None = None


class AllocationOption(BaseModel):
    """One allocation the user could charge to — the agent-facing choice (from connect_facility)."""

    account: str  # what a job is charged to (`--account`, `-A`)
    balance: float
    units: str = "SU"
    type: str | None = None  # e.g. CPU / GPU, when the facility distinguishes them


# A login host as ssh should see it: a hostname/alias/IPv4 literal. Rejects a leading "-" (which ssh
# would parse as an OPTION — `-oProxyCommand=…` from a registry entry or a prompt-injected details= is
# local command execution), whitespace and shell metacharacters (security review 2026-09-04, A3/C-2).
SAFE_HOST = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$")


def validate_host(v: str) -> str:
    v = (v or "").strip()
    if not SAFE_HOST.match(v):
        raise ValueError(f"invalid login host {v!r}: a hostname or ssh alias only (letters, digits, '.', '-', '_')")
    return v


# a facility's proxy for its compute nodes' outbound traffic (swarm phase 3, A8): its form, http:// or https://
# host[:port] and nothing else, on every read; a new one http:// only (`node_proxy_problem`)
SAFE_PROXY = re.compile(r"^https?://[A-Za-z0-9][A-Za-z0-9.-]{0,252}(:[0-9]{1,5})?/?$")


def validate_node_proxy(v: str | None) -> str | None:
    """The form check, on every read (a stored record an earlier plugin wrote with an https:// proxy stays readable,
    so a stop can reach its block): http:// or https://host[:port]. A NEW one must also pass `node_proxy_problem`."""
    if v is None or not str(v).strip():
        return None
    v = str(v).strip()
    if not SAFE_PROXY.match(v):
        raise ValueError(f"invalid node_proxy {v!r}: http://host:port only")
    return v


def node_proxy_problem(v: str | None) -> str | None:
    """Why a node_proxy given NOW is refused, or None: an https:// one. The node agent's client (aiohttp) ignores an
    HTTPS proxy set in its environment and connects direct, so its nodes would wait out their dead-man time for an
    exchange they cannot reach (review round 2 of #420); an http:// proxy still carries the exchange's TLS (CONNECT).
    Checked where a configuration enters — details= (`connect._details_entry`) and the registry's ingest
    (`catalog.entry.node_proxy_raw_problems`) — never on a read (round 3)."""
    if v and str(v).strip().lower().startswith("https://"):
        return (f"node_proxy {str(v).strip()!r}: an https:// proxy is not supported (the node agent's client ignores "
                "it); give the proxy's http://host:port — the exchange's traffic stays TLS through it")
    return None


class FacilityDetails(BaseModel):
    """User-supplied config for a facility that isn't in the catalog — the elicitation template for
    `connect_facility`'s `needs_facility_details` phase. The field descriptions ARE the questions to
    ask the user; the agent fills this in from their answers. SSH login user + key come from your
    ~/.ssh/config (or optional HPC_BRIDGE_SSH_USER/KEY overrides), not here — facility config, not creds.
    Session-local: never written to the shared catalog."""

    ssh_host: str = Field(
        description="Login host to SSH to for the one-time bootstrap.",
        examples=["anvil.rcac.purdue.edu", "frontier.olcf.ornl.gov"],
    )

    @field_validator("ssh_host")
    @classmethod
    def _safe_host(cls, v: str) -> str:
        return validate_host(v)
    interface: str = Field(
        description="High-speed network interface the compute workers bind to so they can phone "
        "home (address_by_interface). Wrong value ⇒ workers never register.",
        examples=["ib0", "hsn0"],
    )
    env_setup: str | None = Field(
        default=None,
        description="Bash that puts `globus-compute-endpoint` on PATH on the login node — usually a "
        "`module load …` and/or `source <venv>/bin/activate`. '{user}'/'{venv}' are templated. OMIT it after a "
        "proposal (phase='proposed_facility_details'): the server keeps the proposed env_setup; give it only when "
        "the user wants to change it.",
        examples=["module load anaconda && source {venv}/bin/activate"],
    )
    scratch_root: str = Field(
        description="A writable path on the shared filesystem for session state ('{user}' is "
        "templated to the SSH login name).",
        examples=["/anvil/scratch/{user}/.hpc-bridge", "/lustre/orion/scratch/{user}/.hpc-bridge"],
    )
    venv_dir: str | None = Field(
        default=None,
        description="Optional: the directory on the login node for hpc-bridge's own endpoint venv — it builds "
        "<venv_dir>/gce-venv-endpoint-<version>-py<X.Y> there (default $HOME/hpc-bridge). Set it when the home "
        "directory is too small for a Python venv (thousands of files: a home with a file-count quota, a "
        "'Disk quota exceeded' build) to a directory on a larger filesystem the compute nodes also mount, such as "
        "the site's scratch or project space. An absolute or $HOME/ path (~/ is read as $HOME/) of letters, digits "
        "and . _ - / + @ % , = ~ only; '{user}' (or $USER, ${USER}) is templated to the SSH login name. Omit it "
        "otherwise.",
        examples=["/scratch/{user}/hpc-bridge"],
    )
    partition: str = Field(
        description="Default scheduler partition/queue for compute blocks.",
        examples=["shared", "batch", "debug"],
    )
    scheduler: Literal["slurm", "pbs"] = Field(
        default="slurm",
        description="Batch scheduler: 'slurm' or 'pbs' (PBS Pro). Picks the provider/launcher "
        "and the queue vs partition wording; LSF is not supported yet.",
    )
    allocation_command: str | None = Field(
        default=None,
        description="Optional: a login-node command that lists the user's allocations/balances. "
        "Omit if the facility has none — the account then comes from the user (ensure_endpoint_up(account=…)).",
        examples=["mybalance", "xdusage -p <project>"],
    )
    allocation_parser: Literal["sbank", "iris", "mybalance"] | None = Field(
        default=None,
        description="Which built-in parser reads `allocation_command`'s output. Only 'mybalance' is "
        "implemented today; omit (with allocation_command) if unsure.",
    )
    walltime: str = Field(default="00:30:00", description="Default block walltime (HH:MM:SS).")
    cpus_per_node: int | None = Field(
        default=None,
        description="PBS only: cores per node to request (the job's `ncpus`). "
        "Omit for Slurm (ignored) or to accept the scheduler default. E.g. Polaris: 32.",
    )
    select_options: str | None = Field(
        default=None,
        description="PBS only: resources for each chunk of the block's select — hpc-bridge writes "
        "'select=<the block's node count>:ncpus=<cpus_per_node>' and appends ':<select_options>', so the node count "
        "and the spend terms stay hpc-bridge's. name=value pairs joined by ':', e.g. 'ngpus=4' or "
        "'system=polaris:ngpus=4'; never a chunk count, a second chunk ('+'), select=, ncpus (that is "
        "cpus_per_node), the walltime, the node count, the account or the queue. Omit if none. A '-l select=…' line "
        "in scheduler_options is refused: its resources go here (set cpus_per_node too: without it the chunk asks for "
        "ncpus=1).",
        examples=["ngpus=4", "system=polaris"],
    )
    scheduler_options: str | None = Field(
        default=None,
        description="Scheduler directives for the submit script's header (Parsl scheduler_options) — e.g. a PBS site "
        "that holds every job without a filesystems directive needs '#PBS -l filesystems=home:eagle'. Omit if none. "
        "Multiple directives: newline-separate them. Each line must be a directive of this scheduler at the line's "
        "start ('#PBS …' on PBS, '#SBATCH …' on Slurm) or a comment ('# …'); a bare option ('-l filesystems=…', as a "
        "scheduler's message quotes it) is written with the scheduler's prefix and the connect says so; any other "
        "line is refused (a shell command belongs in env_setup; another batch system's directive word, or one with "
        "no space after it, is not read as you mean). Never the account, partition/queue, walltime or node count "
        "(#SBATCH -A/-p/-t/-N, #PBS -A/-q/-l walltime=/select=, bare or prefixed): those are "
        "ensure_endpoint_up(account=…), `partition` and `walltime`, so the spend question names them — a PBS "
        "chunk's resources (ngpus=4) go in `select_options`, the line's other resources (filesystems=…) on a line of "
        "their own; a block's cores, memory, GPUs and whole node are ensure_endpoint_up(cores=, memory_gb=, gpus=, "
        "whole_node=), never a directive here (#SBATCH --exclusive/-c/-n/--mem/--gres=gpu/--gpus, #PBS -l "
        "place/ncpus/mem/ngpus). Never the job's output file (#SBATCH -o: hpc-bridge "
        "gives sbatch its own) or error file (#SBATCH -e: a job's errors go into that one), or an array "
        "(#SBATCH -a, #PBS -J).",
        examples=["#PBS -l filesystems=home:eagle", "#SBATCH --constraint=gpu"],
    )
    amqp_port: int = Field(default=443, description="AMQPS port (443 is near-universally allowed).")
    node_proxy: str | None = Field(
        default=None,
        description="The proxy a facility's compute nodes must use to reach the internet (http://host:port), when "
        "they have no direct route — e.g. ALCF's Aurora and Polaris: http://proxy.alcf.anl.gov:3128. Only a swarm's "
        "node agent (its counterpart) and the login node's build of its environment use it; never a job script or "
        "an agent's command. Omit if the nodes reach the internet directly.",
        examples=["http://proxy.alcf.anl.gov:3128"],
    )

    @field_validator("node_proxy")
    @classmethod
    def _safe_proxy(cls, v: str | None) -> str | None:
        return validate_node_proxy(v)
    partitions: list[PartitionShape] | None = Field(
        default=None,
        description="What the login-node probe saw of each partition/queue: per_core (a block may take a slice of a "
        "node) or whole_node, the node's cores/memory/GPUs, per-job caps and billing weights. Leave it OUT of "
        "details= (the server keeps the proposed one); correct a classification only with the user.",
    )
    endpoint_name: str | None = Field(
        default=None,
        description="On-disk/registration endpoint name. Leave unset for a session facility — it "
        "defaults to hpc-bridge-<facility> so it never collides with another facility's endpoint "
        "(Globus Compute keys endpoints by identity + name).",
    )
    display_name: str | None = Field(
        default=None, description="Optional human label for the facility (defaults to the id)."
    )


# A route into a facility: its own multi-user endpoint, or an endpoint hpc-bridge stands up over SSH.
RouteName = Literal["facility", "personal"]
ROUTES: tuple[RouteName, ...] = ("facility", "personal")


class RouteSummary(BaseModel):
    """One route into a facility (Planned/Facility routes): `facility`, the facility's own multi-user endpoint, or
    `personal`, an endpoint hpc-bridge stands up over SSH. `can`: what works there, read from the route's shapes
    (catalog.entry.route_can), never a hand label; `needs`: what the user must have to use it."""

    route: RouteName
    can: str
    needs: str
    # Whether a live check has proven the route, and when (CatalogEntry._proven): "proven live on <date>" (a personal
    # block's `verified_on`; the entry's top level by its re-prove, `verification.verified_on`), "last validated <date>"
    # (the entry's top level with no re-prove date recorded: the curator's `last_validated`, a one-route entry's or a
    # facility route's alike), or "not yet proven live" (a personal block with no `verified_on`).
    proven: str
    # For a short test, the queue the facility keeps for them (debug / interactive) beside the route's default, in one
    # line — its limits and its rate against the default (hpc_bridge.queues) — where the registry names one; else None.
    quick_start: str | None = None


class ConnectFacilityResult(_OmitsNullReason):   # (its `login_footprint` too: _OMITTED_WHEN_NULL)
    # needs_account: the facility is bound (an SSH facility's login node is up); `block` holds the first block's terms
    # and `allocations` the choices where the facility lists them -> ask the user, then ensure_endpoint_up(account=…).
    # provisioning: login node still warming (call again). needs_facility_details: not in the catalog
    # and no SSH host to probe -> supply `details` (or an ssh_host to discover them).
    # proposed_facility_details: probed the login node -> `proposed_details` is a draft to confirm
    # with the user, then call again with details=. needs_preauth: the host needs a one-time
    # interactive login (password/MFA) -> relay `preauth_command` for the USER to run in their own
    # terminal, then call again. choose_route: the facility offers two routes and the call named none -> `routes`
    # says what each can do and needs; propose one from what the user wants, ask once, then call again with route=.
    # busy: nothing was done, the session's binding unchanged — `reason` call_in_flight: another tool call on the
    # session is still running (the notice names its tool and age, never its arguments); call again when it ends
    # (sched_channel.rebind_guard). unsupported/failed: see notice.
    phase: Literal[
        "needs_account",
        "provisioning",
        "needs_facility_details",
        "proposed_facility_details",
        "needs_preauth",
        "needs_login",
        "choose_route",
        "busy",
        "unsupported",
        "failed",
    ]
    # busy: call_in_flight; failed: swarm_worker | swarm_lead (its coordinator connects); omitted when None
    reason: str | None = None
    facility: str  # the id/subject that was connected (echoes connect_facility's arg)
    # True only when this connect reached an endpoint from BEFORE this session with zero SSH — reattached to it
    # (find_online_endpoint / status=running found it online, #20) or, for a proposal, probed through it — and always
    # for a facility MEP attach. False is EITHER a fresh SSH set-up OR a reconnect to the endpoint this session itself
    # started (#78: the same endpoint, not a new one — the same endpoint id, whatever facility id reached it); the
    # notice says which. False alone never means "a new endpoint was set up". Another endpoint, online from an earlier
    # session, is true even when this session started one on the same facility (it is not the one it started).
    reused: bool = False
    allocations: list[AllocationOption] = []
    # phase="needs_preauth": the exact `ssh -fN …` command the USER runs in their OWN terminal to
    # open a reusable master (entering the password/MFA there). The agent relays it — never runs or
    # fills it, and never handles the secret.
    preauth_command: str | None = None
    # phase="needs_preauth": True when the facility accepts a ONE-TIME CODE (TOTP / Duo passcode) at the prompt.
    # The user's own terminal (preauth_command) still comes first; only if they cannot run it may the agent ask for
    # the CURRENT code and call complete_preauth(code), which a prompt that says "Password" refuses. Never a password.
    preauth_code_ok: bool = False
    # phase="needs_login": Globus credentials are missing/under-scoped. `login_url` is the Globus
    # authorize link for the USER to open; `login_mode` says how it completes — "browser": a loopback
    # listener in this process receives the code (nothing to paste; call connect_facility again),
    # "paste": Globus shows a one-time code the user hands to complete_login(code). The agent relays
    # the link and never asks for a password or handles a token.
    login_url: str | None = None
    login_mode: Literal["browser", "paste"] | None = None
    # A draft discovered by probing the login node (phase="proposed_facility_details"): review/correct
    # it with the user, then connect_facility(details=…). None for every other phase.
    proposed_details: FacilityDetails | None = None
    # Once the facility is bound (needs_account, provisioning): the terms its next billed block would start on — the
    # default queue and its source, the account (or whether one is needed, and where to find it), size and walltime.
    # Nothing is started by connect_facility.
    block: BlockTerms | None = None
    # phase="choose_route": the facility's routes, each with what it can do and what it needs. Empty otherwise.
    routes: list[RouteSummary] = []
    notice: str | None = None
    # the login node up on an endpoint hpc-bridge stood up over SSH: hpc-bridge's own processes there, from one read
    # (LoginFootprint; the value-study pilot, 2026-12-16). Left out when None.
    login_footprint: LoginFootprint | None = None


ConsentOutcome = Literal["given", "held", "unchecked", "asked", "declined", "lapsed", "failed", "other_identity",
                         "link_gone", "login_first", "off", "not_needed"]


class LoginStatus(ToolAnswer):
    """Result of authenticate() / complete_login(): where the Globus login stands — or, for the consent to the Academy
    exchange (authenticate(stewards=True), complete_login(code, stewards=True); vault `Planned/Stewards.md` §8, B),
    where that consent stands, never said as the login's: `consent` (the outcome, which the headline reads: never
    "Globus login failed"), `consent_stands` (after this answer, a consent that works is stored: a declined, lapsed or
    failed re-ask leaves an earlier one standing; None: not checked), and `oauth_error` (the
    error code Globus redirected back with — any error redirect without a code reads as a decline, so this tells
    `access_denied`, the Deny button, from anything else). The three are left out of a login's own answer."""

    phase: Literal["logged_in", "needs_login", "failed"]
    consent: ConsentOutcome | None = None   # left out of a login's own answer: it then leads as it did
    login_url: str | None = None
    login_mode: Literal["browser", "paste"] | None = None
    consent_stands: bool | None = None
    notice: str | None = None
    oauth_error: str | None = None

    @model_serializer(mode="wrap")
    def _omit_null_consent(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if isinstance(out, dict):
            out = {k: v for k, v in out.items() if not (k in _CONSENT_FIELDS and v is None)}
        return cast("dict[str, Any]", out)


class PreauthStatus(ToolAnswer):
    """Result of complete_preauth(code): whether the shared SSH connection is open."""

    phase: Literal["opened", "failed", "needs_terminal"]
    preauth_command: str | None = None  # needs_terminal: the user opens it themselves (a password was asked)
    notice: str | None = None
    # nothing was sent, since the call did not say which facility the code is for: those waiting for one
    waiting: list[str] | None = None


# ---- swarm phase 2 (hpc_bridge.swarm; vault `Planned/Agent swarms.md` §7, §13 "Phase 2") ----------------------------

class SwarmTerms(BaseModel):
    """What a swarm may start and bill, in the scheduler's own words: on which facility (`facility`: its job is
    submitted there and nowhere else), the job it would submit (`request`, as a user writes it: ONE job of agents ×
    nodes_per_agent nodes the agents share, never requeued), how many agents and nodes, the walltime, the queue and
    account, and the most it can cost. `hours_per_agent`: the node-hours one agent may bill (its nodes × the walltime
    and the charge allowance past it, at least the queue's minimum charge: resources.billed_hours). `worst_case` = jobs
    (1) × nodes_per_job × (the walltime + the charge allowance, at least the queue's minimum charge) × `rate` (per
    node-hour); `cap` defaults to it. `deadline_hours` counts from the user's sign-in, queue wait included (by default
    the walltime plus 2 h: `swarm.QUEUE_ALLOWANCE_H`); `deadline_counts` says so in plain words, with the queue wait
    past which the job gets less than its walltime.
    A swarm may be allowed to grow: `max_nodes`, the most nodes its jobs hold at once, and `max_jobs`, the most jobs it
    ever starts (`jobs` and `nodes_per_job` are what it starts with). With no room to grow they are the first job's.
    `worst_case` is then `max_nodes` busy until the deadline, and `agents` as many as those nodes have room for.
    `slices_per_node`: each node cut into so many fixed shares, one for an agent (`nodes_per_agent` and
    `hours_per_agent` then count shares), with `gpus_per_slice` GPUs in each (None: as many as divide evenly).
    `start_up`: the billed time each node's counterpart takes after the job starts before it takes commands.
    `dead_man_minutes` (swarm phase 3, D19): how long the job runs on with no word from hpc-bridge before its
    counterparts end it. `binds`: what the swarm's budget can and cannot bind. The user confirms exactly these terms
    (their digest).
    `max_charge` / `charge_unit` / `charge_basis`: its worst case as every terms model states it (terms.cost_line, the
    one writer BlockTerms shares; step 3 of the one spend system) — in the allocation's own unit where the registry
    states one for the partition's kind (Delta's GPU-hours: billing ÷ 1000, rounded up to the cent, its billing said in
    the basis), else the facility's allocation listing's unit (Anvil's SU) or billing units; all None where `unit` is
    not the scheduler's billing on a partition whose charge weights are known (node-hours on a PBS queue: already the
    allocation's unit). Words only: the envelope still counts `worst_case` in `unit`, never the two added."""

    facility: str | None = None
    scheduler: str = "slurm"
    coordinator: str = ""   # the agent that asked (its name, agents.Agent.name): signed with the rest
    agents: int
    nodes_per_agent: int = 1
    jobs: int
    nodes_per_job: int
    walltime: str
    queue: str | None = None
    account: str | None = None
    request: str
    hours_per_agent: float
    deadline_hours: float
    cap: float
    unit: str = "billing units"
    rate: float
    worst_case: float
    basis: str = ""
    binds: str = ""
    dead_man_minutes: int = 60
    deadline_counts: str = ""
    start_up: str = ""
    max_charge: float | None = None
    charge_unit: str | None = None
    charge_basis: str | None = None
    max_nodes: int
    max_jobs: int
    slices_per_node: int = 1
    gpus_per_slice: int | None = None

    @model_validator(mode="before")
    @classmethod
    def _of_0_3_0(cls, terms: Any) -> Any:
        """Terms that a user confirmed under 0.3.0 name no room to grow: they have none."""
        if not isinstance(terms, dict) or "jobs" not in terms or "nodes_per_job" not in terms:
            return terms
        return {"max_nodes": terms["jobs"] * terms["nodes_per_job"], "max_jobs": terms["jobs"], **terms}

    @property
    def grows(self) -> bool:
        """Whether a job may be added to the first."""
        return self.max_jobs > self.jobs


class SwarmInfo(BaseModel):
    """A swarm: `state` requested (waiting for the user's own confirmation) | open (confirmed: its job submitted) |
    closing (ending: its job still listed by the scheduler) | closed. `coordinator`: the agent that asked for it — the
    only one that may start spend while it is open, but for its lead (`lead`: the name the coordinator gave the agent
    that manages it for them). Times are the wall clock (epoch seconds)."""

    swarm_id: str
    state: Literal["requested", "open", "closing", "closed"]
    coordinator: str = ""
    lead: str | None = None
    requested_at: float
    opened_at: float | None = None
    deadline_at: float | None = None


class SwarmResult(_OmitsNullReason):
    """open_swarm's answer. phase: needs_confirmation (nothing is open or started: `terms`, their `digest`, and the
    `confirm_command` the USER runs in their own terminal; `reason` out_of_band — no confirmation yet — or
    confirmation_invalid — one was found that does not prove the user's fresh yes to these terms) | open (`swarm`,
    and its `job`: the one it started with, or the one that add_nodes just added; `lead_handle`: what the lead that the
    coordinator named claims its role with) | refused (`reason`: swarm_worker, swarm_lead, ledger_unreadable, invalid,
    no_facility, no_login_shape, no_login, unknown_swarm, one_agent, other_facility, facility_not_connected,
    envelope_ceiling, no_exchange, submit_failed, not_submitted — a step before its qsub failed: nothing reached the
    scheduler, the swarm stays open and the next open_swarm(swarm_id=…) submits it, until its deadline —, max_nodes,
    max_jobs, cap_reached — no room in the terms the user confirmed for the nodes asked: ask for fewer, or for a new
    swarm —, confirmation_invalid — add_nodes could not check the user's confirmation: the swarm goes on as it was —,
    unknown_lead, lead_taken, not_a_lead, closed). `notice` says what to do next."""

    phase: Literal["needs_confirmation", "open", "refused"]
    reason: str | None = None   # omitted when None (_OmitsNullReason)
    confirm_command: str | None = None   # (a scalar a person acts on, among the fields read first: ToolAnswer)
    swarm: SwarmInfo | None = None
    terms: SwarmTerms | None = None
    digest: str | None = None
    job: JobInfo | None = None
    lead_handle: str | None = None
    notice: str | None = None


# ---- swarm phase 3 (hpc_bridge.swarm_sched, swarm_nodes; vault `Planned/Agent swarms.md` §4–§9, §13 "Phase 3") ------

class SwarmNode(BaseModel):
    """What one agent of a swarm holds: a node of one of its jobs or, where its nodes are cut (`slices_per_node`), a
    share of one (`slice`: which). Its number in the swarm (`node`), job, host and `state` (starting — its counterpart
    not up yet | free | assigned | draining — given back, its commands ending | lost — its counterpart silent while the
    job runs | refused — the node program could not start on it, `reason` says why: it takes no command, and bills with
    its job | ended), the worker it is assigned to and its handle, and its billed node-hours by what they were: busy (a
    command running), held (assigned, nothing running), free, starting, lost (refused too). Every billed node-hour is in
    exactly one. A share's are its part of its node's: of a node cut in four, a quarter of a node-hour each hour.
    `silent_s`: how many seconds ago its counterpart was last heard, where it gave the last call to it no answer; its
    `state` stands until it has been silent for 180 s, and is `lost` then. None while it answers."""

    node: int
    host: str | None = None
    job_id: str | None = None
    slice: int | None = None
    state: Literal["starting", "free", "assigned", "draining", "lost", "refused", "ended"]
    silent_s: float | None = None
    reason: str | None = None
    worker: str | None = None
    handle: str | None = None
    busy_node_hours: float = 0.0
    held_node_hours: float = 0.0
    free_node_hours: float = 0.0
    starting_node_hours: float = 0.0
    lost_node_hours: float = 0.0


class SwarmWorker(BaseModel):
    """A worker's account: the nodes it holds, or the shares of nodes, and the node-hours it drew (busy and held; a
    share's are its part of its node's)."""

    worker: str
    nodes: list[int] = Field(default_factory=list)
    busy_node_hours: float = 0.0
    held_node_hours: float = 0.0


class SwarmStatus(BaseModel):
    """status("swm-…"): the swarm, its jobs (as the scheduler reads them; `job`: the first), how many nodes they hold
    and in what state, and the node-hours billed since the job started (the scheduler's start time; once it ended, the
    scheduler's own reading). `billed_node_hours` None: not known yet (it ran, but no start was read) — never 0.

    The counts are of what agents hold: nodes, or shares of nodes (`slices_total`: as many as the nodes where they are
    not cut), those of its jobs that are over among them (`ended`). `ready` are free to be given, `busy` are a worker's.
    `silent`: how many of those that are up gave the last call to them no answer, and may be gone.
    `anomalies`: the first 16 that are lost, could not start or are silent (each is counted whole). `nodes` and
    `workers` are listed whole for a swarm of 16 or fewer, and left out of a larger one's summary (`nodes_omitted`,
    `workers_omitted`: how many are not here): detail="nodes" lists them a page at a time. A worker sees the nodes it
    holds, always, and no other's (they are counted in `nodes_omitted`). `jobs`: those that are not over, and the last
    16 that are.

    The coordinator's status also names the two figures it comes from, each with its source, as its notice does: they
    differ while the job runs, and agree once it ended. `clock_node_hours`: the swarm's own clock — its nodes × the
    time since the scheduler's start (to its walltime, at least the queue's minimum charge); None before a start was
    read, or once the job ended. `accounting_node_hours`: the scheduler's accounting as last read
    (`accounting_read_at`, epoch seconds), the figure its envelope's `spent` shows; it updates later than the clock
    (PBS's own count lags). None before it was read. `billed_node_hours` is the larger while the job runs, and
    `billed_basis` says which (meter.billed: scheduler | clock | worst_case — nothing read); the envelope's `spent`
    counts the same figure, in its unit."""

    swarm_id: str
    state: Literal["requested", "open", "closing", "closed"]
    nodes_total: int = 0
    slices_total: int = 0
    ready: int = 0
    busy: int = 0
    starting: int = 0
    draining: int = 0
    silent: int = 0
    lost: int = 0
    refused: int = 0
    ended: int = 0
    lead: str | None = None   # the name of the agent that manages it for its coordinator, where there is one
    anomalies: list[SwarmNode] = Field(default_factory=list)
    job: JobInfo | None = None
    jobs: list[JobInfo] = Field(default_factory=list)
    nodes: list[SwarmNode] = Field(default_factory=list)
    nodes_omitted: int = 0
    workers: list[SwarmWorker] = Field(default_factory=list)
    workers_omitted: int = 0
    billed_node_hours: float | None = 0.0
    clock_node_hours: float | None = None
    accounting_node_hours: float | None = None
    accounting_read_at: float | None = None
    dead_man_minutes: int = 60
    deadline_at: float | None = None
    billed_basis: BilledBasis | None = None


class NodeResult(_OmitsNullReason):
    """assign_node's answer. phase assigned (`handle`, the `node` given) | refused (`reason`: swarm_worker, swarm_lead,
    unknown_swarm, closed, per_agent_max — with the worker's latest `handle`, and every handle it holds in `handles` —,
    swarm_full)."""

    phase: Literal["assigned", "refused"]
    reason: str | None = None   # omitted when None (_OmitsNullReason)
    handle: str | None = None
    node: SwarmNode | None = None
    swarm_id: str | None = None   # (after the fields a person reads first: ToolAnswer)
    handles: list[str] = Field(default_factory=list)   # per_agent_max: every handle the worker holds, oldest first
    notice: str | None = None


class IssueDraft(ToolAnswer):
    """report_issue's answer: a GitHub issue for hpc-bridge's own repo, drafted and scrubbed, and NEVER posted (the
    issue_report module). phase drafted: `title` and `body` (markdown, also written to `body_file`, outside any git
    work tree); `search_command` looks for a duplicate first, and `create_command` posts the draft, only on the user's
    yes (the notice says so). `log_excerpt`: whether the body quotes hpc-bridge's last notices (the user's opt-in).
    `scrubbed`: what the scrubber replaced, by kind (`user`, `account`, `job-id`, …) and count. phase refused: nothing
    drafted, and the notice says why."""

    phase: Literal["drafted", "refused"]
    title: str = ""
    body_file: str | None = None
    search_command: str = ""
    create_command: str = ""
    log_excerpt: bool = False
    scrubbed: dict[str, int] = Field(default_factory=dict)
    body: str = ""
    notice: str = ""


class TelemetrySeries(_OmitsEmpty):
    """A node's samples over the window, oldest first: the columns line up, one entry a point. Where there are more
    samples than points, a point stands for several: CPU and GPU their mean, memory its highest. A stretch with no
    sample has no point."""

    age_s: list[int] = Field(default_factory=list, description="how long ago each point's last sample was taken")
    cpu_pct: list[int | None] = Field(default_factory=list)
    mem_pct: list[int | None] = Field(default_factory=list)
    gpu_pct: list[int | None] = Field(default_factory=list, description="the mean over the node's GPUs")


class TelemetryNode(_OmitsEmpty):
    """One node: its newest sample, and its flags. `cpu_pct` and `mem_pct` are the job's own use, of its CPUs and of its
    memory limit (of the node's memory where it has no limit); `node_cpu_pct` and `node_mem_pct`, in their place, the
    whole node's, where the job's could not be read."""

    holder: str | None = Field(default=None, description="its holder's id; left out when there is one holder")
    host: str | None = None
    node: int | None = Field(default=None, description="a swarm node's number, as status and assign_node say it")
    worker: str | None = None
    state: str | None = Field(default=None, description="a swarm node's state")
    flags: list[str] = Field(default_factory=list, description=(
        "what looks wrong, worst first: `flag_meanings` says what each is"))
    age_s: int | None = Field(default=None, description="how old its newest sample is")
    cpu_pct: float | None = None
    mem_pct: float | None = None
    mem_mb: float | None = Field(default=None, description="the job's memory use")
    node_cpu_pct: float | None = None
    node_mem_pct: float | None = None
    gpu_pct: list[int | None] = Field(default_factory=list, description="each GPU's utilisation")
    gpu_mem_pct: list[int | None] = Field(default_factory=list, description="each GPU's memory use")
    oom_kills: int | None = Field(default=None, description="processes its memory limit killed; left out when none")
    unread: list[str] = Field(default_factory=list, description=(
        "the parts of the sample the node could not read; custom: some or all of its metrics file was no use"))
    ended: bool | None = Field(default=None, description="true: its run is over, and this is its last sample")
    custom: dict[str, float] = Field(default_factory=dict, description=(
        "the program's own numbers, from $HPCB_METRICS_FILE"))
    custom_age_s: float | None = Field(default=None, description="how old that file was when the sample was taken")
    custom_omitted: int | None = Field(default=None, description="how many more numbers it wrote")
    series: TelemetrySeries | None = None


class TelemetryHolder(_OmitsEmpty):
    """What holds the nodes: a job, the compute block or a campaign, over all its nodes (the page of `nodes` may show
    fewer). The CPU, memory and GPU figures are over the nodes reporting now. `billed` is what it has billed so far, in
    `unit`; a block's or a campaign's bill is in words (`billing`)."""

    id: str = Field(description=(
        "its id, as `id` takes it: job-…, camp-…, block (or block at <facility>, with its scheduler id where there are "
        "two); for a swarm's worker, swm-…"))
    kind: Literal["job", "block", "campaign", "swarm"]
    facility: str | None = None
    partition: str | None = None
    phase: str | None = Field(default=None, description=(
        "running, queued, ended; unconfirmed: past its walltime, its end not confirmed; unread: the scheduler has not "
        "been asked about it yet"))
    outcome: str | None = Field(default=None, description="how an ended one ended")
    scheduler_id: str | None = None
    swarm: str | None = Field(default=None, description="the swarm whose job this is")
    nodes_held: int | None = Field(default=None, description="nodes it holds, or held until it ended")
    nodes_requested: int | None = Field(default=None, description=(
        "nodes asked for by one that holds none: it is queued, or ended with no sign that it ran"))
    nodes_reporting: int | None = Field(default=None, description="nodes with a recent sample")
    not_sampled: int | None = Field(default=None, description="nodes held that no sample came from; left out when none")
    not_sampled_why: str | None = None
    flag_counts: dict[str, int] = Field(default_factory=dict, description="nodes with each flag")
    cpu_pct_mean: float | None = None
    mem_pct_max: float | None = None
    gpu_pct_mean: float | None = None
    gpus: int | None = Field(default=None, description="GPUs its reporting nodes list")
    billed: float | None = None
    unit: str | None = None
    billed_basis: str | None = Field(default=None, description="where `billed` comes from")
    rate_per_hour: float | None = Field(default=None, description="what it bills an hour now, in `unit`")
    billing: str | None = None
    walltime_left_s: int | None = None
    services: list[ServiceInfo] = Field(default_factory=list, description="what programs on its nodes advertise now")


class TelemetryView(_OmitsNullReason):
    """node_telemetry's answer. phase: shown | empty (nothing to show: `notice` says why) | refused (`reason`). A field
    with nothing to say is left out."""

    phase: Literal["shown", "empty", "refused"]
    reason: str | None = None
    nodes_shown: int | None = None
    nodes_omitted: int | None = Field(default=None, description="nodes in the scope that are not in this answer")
    next_offset: int | None = Field(default=None, description="`offset` for the nodes after these")
    newest_sample_age_s: int | None = None
    hours: float | None = Field(default=None, description="how far back it looked")
    holders: list[TelemetryHolder] = Field(default_factory=list)
    holders_omitted: int | None = None
    nodes: list[TelemetryNode] = Field(default_factory=list, description="worst flag first")
    flag_meanings: dict[str, str] = Field(default_factory=dict, description=(
        "each flag above: its level, what it means, what to do"))
    notice: str = ""

    @model_serializer(mode="wrap")
    def _omit_null_reason(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:   # (and all else that is)
        return cast("dict[str, Any]", _without_empty(handler(self)))


WaitKind = Literal["batch", "job", "env", "campaign", "swarm", "task", "command"]


class WaitItem(BaseModel):
    """What one id of a wait_for is now. Never its output: poll_task(id) or status(id) reads that."""

    id: str
    kind: WaitKind | None = Field(default=None, description="left out for an id that is not known")
    state: str = Field(description="the word the id's own status answer uses")
    done: bool = Field(default=False, description="over: it will not change again")
    changed: bool = Field(default=False, description="it changed since this call began")
    facility: str | None = None
    error: str | None = Field(default=None, description=(
        "why it is not waited for: unknown_id, no_job (a campaign's block: wait for the campaign) or "
        "endpoint_changed (its facility's endpoint is not the one the wait began on)"))
    note: str | None = Field(default=None, description="one line: its counts, its exit code, or why it has an `error`")

    @model_serializer(mode="wrap")
    def _omit_empty(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        return {k: v for k, v in handler(self).items() if v is not None}


class WaitResult(_OmitsNullReason):
    """wait_for's answer. phase: changed (`woke`: the ids that ended the wait — changed, over already, or not
    known) | timed_out (nothing changed in `wait_s`: call again, or do other work) | refused (`reason`: the call itself
    was wrong, and nothing was waited on)."""

    phase: Literal["changed", "timed_out", "refused"]
    reason: str | None = None
    timed_out: bool = False
    waited_s: float = 0.0
    woke: list[str] = Field(default_factory=list, description="the ids that ended the wait, in the order asked")
    items: list[WaitItem] = Field(default_factory=list, description="one for each id, in the order asked")
    session_spend: SessionSpend = None
    session_spend_unit: SessionSpendUnit = None
    session_spend_basis: SessionSpendBasis = None
    session_spend_other: SessionSpendOther = None
    notice: str | None = None


EndpointStatus.model_rebuild()   # its `swarms` are defined above
BatchStatus.model_rebuild()      # its `swarm` is defined above
