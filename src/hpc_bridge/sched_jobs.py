"""Jobs mode and D2's gate and adopt: submit_job (arrays, dependencies, the frozen job.sh), the status and cancel
of job- and env- ids, a hand sbatch / qsub adopted after the fact, and the stop's question about what can still
bill (consolidation Stage 6, out of the former `jobs.py`; vault `Modules/sched_jobs.md`; design
`Planned/Batch and swarm execution.md` §2 "Promotion", §3, §12 D2).

- **Jobs mode** (`submit_job`): SSH facilities only — a facility MEP has no free status or cancel channel. The command
  is promoted into a frozen `<scratch>/jobs/<job id>/job.sh`, written once (noclobber), its sha256 on the ledger: the
  header from the terms (`--deadline` included), the session's cwd and env as they were at submit (copied beside it),
  the command (base64: no line of it can become a directive), its exit code written beside it. `{index}` — an array
  task's index — goes through phase 1's `substitute` (a value is data, never code).
- **D2** (round 3, the user's decision — what the design says): a recognised hand sbatch / qsub while this session's
  envelope is open asks first (needs_confirmation). On the yes the command runs UNMODIFIED inside one remote shell that
  lists the user's jobs immediately before it and — into the session dir, so it is taken when the command ENDS even
  past the sync-wait — immediately after it (`hand_command`). The jobs that appeared between are adopted after the
  fact (`reconcile_hand`): ledgered (source `adopt`), metered, reserved even past the cap (which then closes
  admission, said by how much), named as jobs that appeared while the approved command ran, with no envelope deadline
  applied. hpc-bridge never cancels them on its own: the stop asks about them by name. The `hand` ledger row is written
  before the command is sent, so whatever its outcome the next call (or the stop) adopts what it submitted.
- **A stop** (stopping._stop_endpoint) with jobs of ours that can still bill — on any facility — or an approved hand
  submit not yet accounted for asks `jobs="cancel"|"keep"` and changes nothing (`stop_question`); proceeding it closes
  admission first, adopts, cancels on "cancel" (`cancel_for_stop`) and reads again before it answers (`after_stop`),
  all under one deadline.

Built on `sched_channel` and `governance`.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import math
import re
import secrets
import shlex
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from typing import Any, Literal, assert_never

from . import (
    earlier,
    ledger_session,
    live_work,
    meter,
    node_install,
    queues,
    resources,
    row_engine,
    sched_channel,
    session_shell,
    spend_view,
    stewards,
)
from . import envs as env_mod
from .config import _parse_hhmmss
from .context import (
    DEFAULT_SHAPE,
    AppCtx,
    block_now,
    facility_caps,
    facility_key,
    facility_meta,
    is_ours,
    sched_of,
    scheduler_of,
    take_abort,
)
from .governance import (
    BINDS,
    GONE_REASON,
    MAX_CAP,
    RAN_OUT,
    RESERVATIONS,
    UNLISTED_WORDS,
    Tick,
    _bills_note,
    _ceiling_refusal,
    _deadline_hours,
    _end_unlisted,
    _fits_at_last_charge,
    _hms,
    _holds_block,
    _last_read,
    _ledger,
    _limit_words,
    _metered_blocks,
    _over_ceiling,
    _seen_at,
    _unledgered_note,
    abort_waits,
    add_agent,
    another_agents_envelope,
    awaits_reading,
    ceiling,
    ceiling_unit,
    changed_words,
    check_envelope,
    close_admission,
    close_words,
    covers,
    end_ran_out,
    envelope_info,
    exclusion_refusal,
    find_envelope,
    first_reading,
    id_words,
    is_block_budget,
    is_past,
    job_info,
    keeps_open,
    maybe_made,
    native_words,
    open_envelope,
    own_block_refusal,
    proposal_deadline,
    propose,
    site_limit,
    spent_words,
    tick,
    unanswered,
    unit_mismatch,
    unit_refusal,
    unreadable_hold,
    wait_words,
)
from .ledger import (
    ENVELOPE_ADMITTING,
    JOB_LIVE,
    EnvelopeCeiling,
    EnvelopeClosed,
    EnvelopeError,
    EnvelopeExhausted,
    EnvelopeLimit,
    EnvelopeNotOwned,
    Ledger,
    LedgerError,
    envelope_accounts,
    job_hold,
)
from .models import (
    NAME,
    NATIVE_ID,
    WALLTIME,
    BatchStatus,
    BlockLeft,
    CancelResult,
    EndpointStatus,
    EnvelopeInfo,
    EnvelopeRequest,
    JobInfo,
    JobPhase,
    JobStatus,
    JobTerms,
    PartitionShape,
    ShellOutcome,
    Submission,
)
from .notices.phrases import _hpc_bridge_error, _scheduler_cmds, personal_route_pointer
from .sched_adapter import PBS, SLURM, SchedulerAdapter, adapter_for
from .sched_channel import (
    _LOCAL_TIME,
    _USER,
    CALL_ENDPOINT,
    CALL_IN_FLIGHT,
    ENDPOINT_CHANGED,
    ENV_ID,
    JOB_ID,
    LOGIN_CHANNEL,
    REQ_BEGIN,
    SUBMIT_NOT_RUN,
    UNIT,
    Cancelled,
    EndpointChanged,
    JobRefusal,
    LoginFailed,
    LoginRefusal,
    LoginUnanswered,
    SubmitClosed,
    _base,
    _busy_words,
    _can_reach,
    _listed,
    _listed_cmd,
    _login_words,
    _new_id,
    _no_answer,
    _no_answer_words,
    _outcome_words,
    _rebound,
    _receipts_in,
    _req_chunks,
    _Request,
    _request,
    _text,
    _up,
    binds_call_endpoint,
    call_changed,
    facility_directives,
    fig,
    fig_down,
    fig_up,
    held_rate,
    in_flight_cancel,
    iso_utc,
    login_refusal_words,
    says_ssh_rides,
    submit_once,
    submit_verdict,
)
from .terms import billing_cost, cost_line, cost_words, own_columns

MAX_TASKS = 10_000


_ARRAY = re.compile(r"^\d{1,6}(-\d{1,6})?(,\d{1,6}(-\d{1,6})?){0,63}(%\d{1,5})?$")
DEADLINE_MARK = "@@HPCB_DEADLINE@@"   # job.sh's --deadline, said in the cluster's local time by the call that writes it
HAND_MAX_OPEN_S = 24 * 3600.0         # a hand submit's reconciliation ends with its envelope, or after this long


# ---- the job's spec and terms ----------------------------------------------------------------------------------------

@dataclass
class Spec:
    command: str
    session_id: str
    account: str | None
    partition: str | None
    nodes: int
    whole_node: bool | None
    cores: int | None
    memory_gb: float | None
    gpus: int | None
    walltime_s: float
    tasks: int
    throttle: int | None
    array: str | None
    depends: list[str]
    rate: float
    per_task: float
    worst_case: float
    basis: str
    min_charge_h: float | None
    shape: PartitionShape | None
    env_rec: dict[str, Any] | None = None   # block environments: the env job.sh activates (envs.record)
    unit: str = UNIT   # what `rate` counts: billing units, or node-hours on a PBS queue with no weights (rate_of)
    place: str | None = None   # the PBS placement a block's slice asks for (`resources.slice_place`); none: the queue's
    select: str | None = None   # the facility's own PBS chunk options for a block (`select_options`)


def _array_count(spec: str) -> tuple[int, int | None]:
    body, _, thr = spec.partition("%")
    n = 0
    for part in body.split(","):
        if "-" in part:
            a, b = part.split("-", 1)
            if int(b) < int(a):
                raise JobRefusal(f"array {spec!r}: {part} runs backwards")
            n += int(b) - int(a) + 1
        else:
            n += 1
    return n, (int(thr) if thr else None)


def _default_uec(app: AppCtx) -> dict[str, Any]:
    from . import warmth

    rt = app.shapes.get("compute")
    return dict(rt.user_endpoint_config) if rt is not None else warmth._seed_uec(app, "compute")


def spec_of(app: AppCtx, *, command: Any, session_id: str, account: Any, partition: Any, nodes: Any, cores: Any,
            memory_gb: Any, gpus: Any, whole_node: Any, walltime: Any, array: Any, depends_on: Any) -> Spec:
    """submit_job's arguments, checked (rule 7: nothing here may become shell code), and the job's size and rate."""
    if not isinstance(command, str) or not command.strip():
        raise JobRefusal("command is required: the shell command the job runs")
    if len(command) > row_engine.MAX_COMMAND:
        raise JobRefusal(f"command is {len(command):,} characters; at most {row_engine.MAX_COMMAND:,}")
    try:
        session_shell.Session(session_id, app.scratch_root)
    except ValueError as exc:
        raise JobRefusal(str(exc)) from None
    uec = _default_uec(app)
    for name, v in (("partition", partition), ("account", account)):
        if v is not None and (not isinstance(v, str) or not NAME.fullmatch(v)):
            raise JobRefusal(f"invalid {name} {v!r}: must match [A-Za-z0-9_.:-]{{1,64}}")
    part = partition if partition is not None else (uec.get("partition") or None)
    acct = account if account is not None else (uec.get("account") or None)
    if part is not None and not NAME.fullmatch(str(part)):
        part = None
    if acct is not None and not NAME.fullmatch(str(acct)):
        acct = None
    wt = walltime if walltime is not None else (uec.get("walltime") or "00:30:00")
    if not isinstance(wt, str) or not WALLTIME.fullmatch(wt.strip()):
        raise JobRefusal(f"invalid walltime {walltime!r}: HH:MM:SS (or D-HH:MM:SS)")
    wall = float(_parse_hhmmss(wt.strip()))
    if wall <= 0:
        raise JobRefusal("walltime must be more than 0")
    tasks, throttle = 1, None
    if array is not None:
        if not isinstance(array, str) or not _ARRAY.match(array):
            raise JobRefusal(f"invalid array {array!r}: index ranges such as 0-19, 1,3,5 or 0-19%4 (at most 4 at once)")
        tasks, throttle = _array_count(array)
        if tasks > MAX_TASKS:
            raise JobRefusal(f"{tasks:,} array tasks; at most {MAX_TASKS:,}")
    _sizing, bad = resources.requested(cores, memory_gb, gpus, nodes, whole_node)
    if bad:
        raise JobRefusal(bad)
    depends: list[str] = []
    if depends_on is not None:
        if not isinstance(depends_on, list) or not all(isinstance(d, str) and JOB_ID.match(d) for d in depends_on):
            raise JobRefusal("depends_on is a list of job- ids (job-<12 hex>) from submit_job")
        led = _ledger(app)
        for d in depends_on:
            row = led.job(d)
            if row is None or not row.get("native_id"):
                raise JobRefusal(f"depends_on: {d} is not a submitted job in the ledger")
            depends.append(str(row["native_id"]).split(".")[0])
    shape = resources.shape_of(facility_meta(app).partitions, part)
    n = int(nodes or 1)
    from .terms import default_gpus, queue_word

    if (few := resources.too_few_nodes(n, shape, word=queue_word(app), partitions=facility_meta(app).partitions or ())):
        raise JobRefusal(few)
    # the GPUs asked; none asked: the route's default for this partition (Delta's personal route asks 1 on a GPU
    # partition, which refuses a job that asks none; gpus=0 asks none — review round 2 of the Delta shapes)
    g = int(gpus) if gpus else (default_gpus(app, part) if gpus is None else None)
    slice_ask = whole_node is False or (whole_node is None and (cores is not None or memory_gb is not None))
    if slice_ask and shape is not None and shape.kind == "whole_node":
        raise JobRefusal(f"partition {part!r} hands out whole nodes only: leave cores/memory_gb unset, or pick a "
                         "per-core partition")
    if slice_ask or (whole_node is None and shape is not None and shape.kind == "per_core"):
        c = int(cores) if cores is not None else resources.default_slice_cores(shape, n)
        mem = float(memory_gb) if memory_gb is not None else None
        # a memory above the cores' per-core share: the job asks for the cores it needs (`--cpus-per-task`), the count
        # Slurm would raise it to — so a `srun` in it passes Slurm's own check — and is billed for them (the Anvil
        # live test of 2026-11-10)
        held = resources.cores_for_memory(c, mem, shape) or c
        # no memory asked: the job gets the partition's default per core (DefMemPerCPU, never sent), and a partition
        # that bills memory bills that — costed so, not left unknown (review round 2 of the Delta shapes: a slice on
        # Delta's `cpu` was costed at its 8 CPUs, "the default billing", where Slurm bills 8 × 1000)
        costed, by_default = mem, False
        if mem is None and shape is not None and shape.mem_per_core_mb:
            costed, by_default = held * shape.mem_per_core_mb / 1024, True
        size = resources.Size(nodes=n, whole_node=False, cores=held, memory_gb=costed, memory_default=by_default,
                              gpus=g, send_mem=mem, cores_asked=c if held > c else None,
                              share_mb=resources.enforced_share_mb(shape) if held > c else None)
        # every cap, on the cores the job asks for (review round of #253: only a node's cores were checked, raised or
        # not — a job over MaxCPUsPerNode or its QOS's per-job cap pends and never starts)
        if (over := resources.cores_cap(held, n, shape)) is not None:
            if held > c:
                raise JobRefusal(f"memory_gb={memory_gb!r} needs {held} cores' memory share on partition {part!r} "
                                 f"({size.share_mb} MB each), {over}: such a job pends and never starts — "
                                 f"{resources.less_memory(n, shape)}")
            raise JobRefusal(f"cores={c!r} on partition {part!r} is {over}: such a job pends and never starts — ask "
                             "for fewer cores or another partition")
    else:
        size = resources._whole(n, shape, g)
    got = resources.rate_of(size, shape, scheduler_of(app))
    if got is None:
        raise JobRefusal("the job's cost cannot be bounded (the partition's cores per node are not known): name "
                         "cores= (a slice) or pick a partition whose node size is known")
    rate, unit, per_hour = got
    min_h = resources.min_hours(shape, rate if unit == UNIT else None)
    # each task bills its walltime and the charge allowance past it, never below the queue's minimum charge
    per_task = rate * resources.billed_hours(wall, min_h)
    hours = resources.hours_words(wall, min_h)
    basis = (f"{tasks} task{'s' if tasks > 1 else ''} × " if tasks > 1 else "") + f"{rate:g}/h ({per_hour}) × {hours}"
    cmd = command
    if array is not None:
        try:
            cmd = row_engine.substitute(command, {"index": 0}, 0, {"index"})
        except row_engine.BatchRefusal as exc:
            raise JobRefusal(str(exc)) from None
    # the memory the job's header asks: what was asked (a slice's default per core is costed, never sent)
    return Spec(command=cmd, session_id=session_id, account=acct, partition=part, nodes=n,
                whole_node=size.whole_node, cores=size.cores,
                memory_gb=None if size.memory_default else size.memory_gb, gpus=size.gpus,
                walltime_s=wall, tasks=tasks, throttle=throttle, array=array, depends=depends, rate=rate,
                per_task=per_task, worst_case=round(tasks * per_task, 9), basis=basis, min_charge_h=min_h,
                shape=shape, unit=unit)


def terms_of(app: AppCtx, spec: Spec, deadline: float, backstop: str | None,
             script_path: str | None = None) -> JobTerms:
    """The job's terms; its cost line by the one writer every terms model shares (terms.cost_line: the allocation's
    own unit where the registry states one)."""
    line = cost_line(app, billing_cost(_up(spec.worst_case), spec.unit, spec.basis, spec.shape), spec.shape)
    return JobTerms(facility=facility_key(app), scheduler=scheduler_of(app), account=spec.account,
                    partition=spec.partition, nodes=spec.nodes, whole_node=spec.whole_node, cores_per_node=spec.cores,
                    memory_gb=spec.memory_gb, gpus_per_node=spec.gpus, walltime=_hms(spec.walltime_s) or "",
                    tasks=spec.tasks, throttle=spec.throttle, rate=spec.rate, unit=spec.unit,
                    worst_case=_up(spec.worst_case), basis=spec.basis, min_charge_h=spec.min_charge_h,
                    deadline=iso_utc(deadline) or "", script_path=script_path, binds=BINDS,
                    site_backstop=backstop or "none", env=env_mod.info_from_record(spec.env_rec),
                    max_charge=line.max_charge, charge_unit=line.charge_unit, charge_basis=line.charge_basis)


# ---- the frozen job.sh -----------------------------------------------------------------------------------------------

def job_dir(app: AppCtx, job_id: str) -> str:
    return f"{app.scratch_root.rstrip('/')}/jobs/{job_id}"


def asks_no_requeue(sched: str, spec: Spec) -> bool:
    """Does the job's script ask no rerun (`--no-requeue`, `#PBS -r n`; the ledger's `no_requeue`)? Every job.sh does
    but a PBS array's: OpenPBS and PBS Pro refuse a non-rerunable array at qsub, in either order ("qsub:  cannot
    submit non-rerunable Array Job"; #393 review round 2), so one there stays rerunnable — a rerun may bill a second
    walltime past its worst case (vault `Modules/sched_jobs.md`, Follow-ups). The walltime bound never ends an array."""
    return not (adapter_for(sched).arrays_must_rerun and spec.array)


def node_gpus(spec: Spec) -> int | None:
    """The GPUs each node of a job that holds its nodes whole has, by its partition's registry entry (the ledger's
    `job.node_gpus`): the node telemetry page reads a whole node that sampled none of them as GPUs unknown, never
    "none" (Aurora's Intel GPUs, which no nvidia-smi reads). None for a slice, or where the entry does not say."""
    if not spec.whole_node or spec.shape is None or spec.shape.gpus is None:
        return None
    return int(spec.shape.gpus)


def job_header(app: AppCtx, *, job_id: str, spec: Spec, scheduler: str | None = None) -> list[str]:
    """The first lines of a job's script: `#!/bin/bash`, the facility's own directives (`facility_directives`) and the
    scheduler's from the terms — its name (`hpcb-<job id>`, which the meter finds it by), its size, walltime, queue and
    account, and no rerun. Every value was checked when the spec was made: none can become code. A Slurm job's
    `--deadline` is DEADLINE_MARK here (`write_job_script` says it in the cluster's own time). `scheduler`: whose
    directives (None: the bound facility's)."""
    sched = scheduler or scheduler_of(app)
    lines = ["#!/bin/bash", *facility_directives(app, sched)]
    ad = adapter_for(sched)
    match ad.name:
        case "pbs":
            sel = f"{spec.nodes}:ncpus={spec.cores or 1}"
            mem = spec.memory_gb if spec.memory_gb and spec.whole_node is False else None
            if more := resources.merge_select(spec.select, mem, spec.gpus if spec.select else spec.gpus or None):
                sel += f":{more}"
            # never rerun (`-r n`, as a swarm's request): PBS's Rerunable defaults to y, and a rerun under the same id
            # would bill a second walltime past the worst case the user confirmed (#368 review round 1) — but an array,
            # which qsub refuses non-rerunable (`asks_no_requeue`)
            lines += [f"#PBS -N hpcb-{job_id}", f"#PBS -l select={sel}", f"#PBS -l walltime={_hms(spec.walltime_s)}"]
            if asks_no_requeue(sched, spec):
                lines.append("#PBS -r n")
            if spec.whole_node:   # one chunk per host, no other job there (resources.WHOLE_NODE_PLACE): PBS counts more
                # CPUs on a node than the catalog's cores, so place=excl alone packed two chunks a host (a submit_job
                # slice asks no place: a follow-up of its own, vault `Planned/Resource requests.md`)
                lines.append(f"#PBS -l place={resources.WHOLE_NODE_PLACE}")
            elif spec.place:
                lines.append(f"#PBS -l place={spec.place}")
            if spec.partition:
                lines.append(f"#PBS -q {spec.partition}")
            if spec.account:
                lines.append(f"#PBS -A {spec.account}")
            if spec.array:
                lines.append(f"#PBS -J {spec.array}")
            if spec.depends:
                lines.append(f"#PBS -W depend=afterok:{':'.join(spec.depends)}")
        case "slurm":
            # never requeued (`--no-requeue`: Slurm's JobRequeue defaults to 1 — a node failure or a preemption reruns
            # it)
            lines += [f"#SBATCH --job-name=hpcb-{job_id}", f"#SBATCH --nodes={spec.nodes}",
                      f"#SBATCH --time={_hms(spec.walltime_s)}", f"#SBATCH --deadline={DEADLINE_MARK}",
                      "#SBATCH --no-requeue"]
            if spec.partition:
                lines.append(f"#SBATCH --partition={spec.partition}")
            if spec.account:
                lines.append(f"#SBATCH --account={spec.account}")
            if spec.whole_node:
                lines.append("#SBATCH --exclusive")
            else:
                lines += ["#SBATCH --ntasks-per-node=1", f"#SBATCH --cpus-per-task={spec.cores or 1}"]
                if spec.memory_gb:   # a fraction as the MB it is (review G4: 1.5 GB had asked for 2)
                    lines.append(f"#SBATCH --mem={int(spec.memory_gb)}G" if float(spec.memory_gb).is_integer()
                                 else f"#SBATCH --mem={resources.mem_mb(spec.memory_gb)}M")
            if spec.gpus:
                lines.append(f"#SBATCH --gres=gpu:{spec.gpus}")
            if spec.array:
                lines.append(f"#SBATCH --array={spec.array}")
            if spec.depends:
                lines.append(f"#SBATCH --dependency=afterok:{':'.join(spec.depends)}")
        case _:
            assert_never(ad.name)
    return lines


def job_script(app: AppCtx, *, job_id: str, envelope_id: str, spec: Spec, deadline: float,
               steward: str | None = None, steward_host: bool = True) -> str:
    """The job's frozen script: the facility's own directives (`facility_directives`), the header from the terms (every
    value checked: none can become code), the session's cwd and env as they were at submit (copied beside the script
    by the call that writes it), where the command may write numbers of its own for its node's samples
    (HPCB_METRICS_FILE) and name the services it runs (HPCB_SERVICES_FILE), the address other nodes reach the node by
    (HPCB_FABRIC_HOST), the command (base64), its exit code written beside the script. A Slurm job's
    `--deadline` is DEADLINE_MARK here: the writing call says the deadline in the cluster's own local time (sbatch
    reads it so, and no TZ is forced on sbatch). `steward`: the job's mailbox when a steward was placed for it
    (hpc_bridge.stewards) — its lines (`steward_lines`) start it beside the payload, and the node program is asked for
    the node's address. None: the script starts no program of hpc-bridge's. The commands are told the same names all
    the same, HPCB_FABRIC_HOST being the node's own name, but nothing reads what they write in those files.
    `steward_host`: this job may carry its node's shared steward process (the footprint rule,
    stewards.footprint_ok)."""
    sched = scheduler_of(app)
    lines = job_header(app, job_id=job_id, spec=spec)
    b64 = shlex.quote(base64.b64encode(spec.command.encode()).decode())
    meta = facility_meta(app)
    proxy = meta.node_proxy   # its monitors' way to the exchange, whatever a shared home's file says
    sw = (steward_lines(job_id, steward, spec.walltime_s, proxy=proxy, interface=meta.interface, host_ok=steward_host,
                        whole_node=bool(spec.whole_node)) if steward is not None else None)
    if sw is not None:
        lines.append(sw[0])   # the job script's start, first after the directives
    lines += [
        f"# hpc-bridge {job_id} (envelope {envelope_id}): frozen when it was written; its sha256 is on the ledger",
        f"__hpcb_dir={row_engine.quoted_dir(job_dir(app, job_id))}",
        '__hpcb_task="${SLURM_ARRAY_TASK_ID:-${PBS_ARRAY_INDEX:-}}"',
        "# what an earlier run of this job said it runs (a requeue) goes before anything reads it",
        'rm -f "$__hpcb_dir"/services/*"${__hpcb_task:+.$__hpcb_task}".json 2>/dev/null',
    ]
    if spec.array:
        lines.append(f'{row_engine.FIELD_VAR}index="$__hpcb_task"; export {row_engine.FIELD_VAR}index')
    if sw is not None:
        lines += sw[1]   # the steward started, before the scrub, the cwd and the session's env
    if samples_every_node(spec, steward, steward_host):   # a sampler on each of its nodes (#395), beside the steward
        lines += sampler_lines(job_id, str(steward), spec.walltime_s, sched=sched, nodes=spec.nodes, proxy=proxy,
                               interface=meta.interface, gpus=spec.gpus, whole_node=bool(spec.whole_node))
    scrub = session_shell.ENDPOINT_VENV_SCRUB.rstrip("\n").split("\n")
    lines += [
        "# the address other nodes reach this one by: its name, where nothing better is known",
        "__hpcb_fab=$(uname -n)",
        *(fabric_lines(meta.interface) if steward is not None else []),
        "# hpc-bridge's own endpoint venv is never the job's (session_shell.ENDPOINT_VENV_SCRUB)",
        *scrub,
        "# the session's cwd and env as they were when the job was submitted (copied beside it then, read-only)",
        'if [ -f "$__hpcb_dir/session.cwd" ]; then cd "$(cat "$__hpcb_dir/session.cwd")" 2>/dev/null '
        '|| cd "$__hpcb_dir"; else cd "$__hpcb_dir"; fi',
        '[ -f "$__hpcb_dir/session.env" ] && . "$__hpcb_dir/session.env"',
        *scrub,
    ]
    if spec.env_rec:   # block environments: the job's env, frozen in the script (so in its hash); refused: exit 88
        # its refusal writes the job's own mark beside the script, carrying the job's nonce (made from its record's
        # secret, so a restarted server reads it too): status says the job ran nothing, and why (review SS2)
        lines += ["# the job's env (block environments): activated after the session's, before the command",
                  '__hb_env_mark="$__hpcb_dir/env_refused${__hpcb_task:+.$__hpcb_task}"',
                  *env_mod.activation_sh(env_mod.activation_of(spec.env_rec),
                                         env_mod.nonce_for(spec.env_rec, job_id)).rstrip("\n").split("\n")]
    lines += [
        # said after the session's env and the job's, so neither can say another; the node program works the same path
        # out for itself (counterpart.metrics_name). $HPCB_METRICS_DIR and $HPCB_SERVICES_DIR are for a job's ranks on
        # its other nodes, which inherit this node's file names and address: there, each names its own node's file, and
        # the program on that node adds that node's address
        "# the job's own numbers, for its node's samples: one JSON object of names and numbers",
        'export HPCB_METRICS_DIR="$__hpcb_dir/metrics"',
        'export HPCB_METRICS_FILE="$HPCB_METRICS_DIR/$(uname -n)${__hpcb_task:+.$__hpcb_task}.json"',
        "# the services it runs on this node: one JSON list of names and ports",
        'export HPCB_SERVICES_DIR="$__hpcb_dir/services"',
        'export HPCB_SERVICES_FILE="$HPCB_SERVICES_DIR/${HPCB_METRICS_FILE##*/}"',
        'export HPCB_FABRIC_HOST="$__hpcb_fab"',
        'mkdir -p -m 700 "$HPCB_METRICS_DIR" "$HPCB_SERVICES_DIR" 2>/dev/null || :',
        f'( eval "$(printf %s {b64} | base64 --decode)" )',
        "__hpcb_rc=$?",
        'echo "$__hpcb_rc" > "$__hpcb_dir/exit_code${__hpcb_task:+.$__hpcb_task}"',
        *(sw[2] if sw is not None else []),   # a steward that registered reports the exit code first
        'exit "$__hpcb_rc"',
    ]
    return "\n".join(lines) + "\n"


def fabric_lines(interface: str | None) -> list[str]:
    """The job.sh lines that ask the node program, once, for the address other nodes reach this one by: in a job with a
    steward, since only then does anything read what services it names. The node's name stands where it cannot say.
    Run before the session's env could change what the program's Python loads.
    `timeout` is what bounds it, so where there is none it is not asked."""
    nh = f'"$HOME/{node_install.COUNTERPART_DIR}/{{}}"'
    return ["# ...or as the node program finds it",
            f"__hpcb_ask=$({node_install.interface_word(interface)} timeout -k 1 {FABRIC_ASK_S} "
            f"{nh.format(node_install.NODE_PYTHON)} -I -S {nh.format('counterpart.py')} --fabric-host "
            "2>/dev/null </dev/null) || __hpcb_ask=",
            'case "$__hpcb_ask" in ""|*[!A-Za-z0-9.:_-]*) ;; *) __hpcb_fab=$__hpcb_ask;; esac']


FABRIC_ASK_S = 5      # the most job.sh waits for the node program to say its node's address (~0.2 s)
STEWARD_WAIT_S = 15   # the most job.sh waits for a registered steward to report the exit, by the clock
STEWARD_KEEP_S = 5    # how often a job's keeper looks that its node's shared steward process still runs…
STEWARD_KEEP_MAX_S = 300   # …backing off, doubling, never past this, while its attaches leave no node process it sees
ATTACH_STOP = 3       # the attach's exit status for "no node process can run here" (counterpart.ATTACH_STOP): it stops
WHOLE_NODE_VAR = "HPCB_WHOLE_NODE"   # the attach's word that its job holds its nodes alone (counterpart.WHOLE_NODE_VAR)


def steward_lines(job_id: str, mailbox: str, walltime_s: float, *, proxy: str | None, interface: str | None = None,
                  host_ok: bool = True, whole_node: bool = False) -> tuple[str, list[str], list[str]]:
    """The job.sh lines of a job's steward (vault `Planned/Stewards.md` §7, §15): (the job script's start, first after
    the directives; its start; and the wait, after the exit code is written, for a steward that registered THIS run
    (`steward.up`) to report it — `steward.done`, which the node's process writes once its report went — never more
    than STEWARD_WAIT_S by the clock: `date +%s`, so the bound holds whatever the loop's own cost). Ids, paths and
    the facility's own way to the exchange (`proxy`: node_install.proxy_word) and its workers' network interface
    (`interface`: node_install.interface_word), never a secret: the token is in the facility home's 0600 file. A
    steward that fails to start or never registers costs the payload nothing. An earlier
    run's markers are removed first (a requeued job runs the same script in the same directory).

    Its start (step 6): the job's steward is an AGENT of its node's ONE shared steward process, never a process of its
    own. A background subshell of the batch shell — the KEEPER, run only where the node program is installed, its output
    to steward.log beside the script — runs `counterpart.py --role steward --attach`, which hands the node's spool this
    job's request (its mailbox, record, directory, the job script's pid) and either leaves (a node process runs: it
    takes the request) or becomes the node's process. With `host_ok` (the footprint rule: this job may carry the
    node's process) the keeper stays, a sleeping subshell, and every STEWARD_KEEP_S looks that the node's process still
    runs (`nodes/<node>/host.pid`, the node's name taken once from `uname -n` — the node program's own, never
    `$HOSTNAME`, which bash keeps when sbatch exports the login node's); when it does not — the job that carried it
    ended, and the scheduler killed what it left — it starts the next one, which takes every job's agent over as the
    same agent. While its attaches leave no node process it can see, it backs off, doubling, its wait never past
    STEWARD_KEEP_MAX_S — slept in slices of STEWARD_KEEP_S, each looking that the job script still runs, so the keeper
    outlives it by one slice at most; an attach that says none can run here (ATTACH_STOP: no spool, or a home that
    takes no lock) ends its looks, and so does `node-python` finding no Python that runs the node program on this
    node (node_install.NO_PYTHON_EXIT: why is in steward.log). Without `host_ok` the
    keeper attaches once and is gone: the job's steward runs once a job that may carry the node's process starts one
    there.
    The keeper ignores TERM and INT (the node's process may serve other jobs) and ends with the job script, or once the
    job's report went.

    Once the steward started, the script traps TERM and INT, noting which came (`__hpcb_sig`): a TERM that comes with
    a grace — the walltime's (TERM, then KillWait), a preemption's, PBS's qdel (TERM, then kill_delay) — reaches every
    process of the job, and where Slurm tracks them by cgroup (`proctrack/cgroup`, Anvil) the batch script's exit
    ends its step and kills what is left in it, the steward before it pushed its `ending`. (A plain Slurm scancel
    gives no TERM first: it kills the step's processes at once — live on Anvil, 2026-12-14, a trapped batch shell
    never ran its next line — so on a cancel the steward reports nothing and the scheduler's CANCELLED is the record.)
    Trapped, bash defers the signal until the payload's
    subshell (which takes the default action: traps are reset in a subshell) has died of it; the script then writes the
    exit code and waits for the steward's report as after any exit — at most STEWARD_WAIT_S, inside the scheduler's
    KillWait — and then, the trap removed, sends itself the same signal: it dies of it exactly as it would with no
    steward, so the scheduler records what it records today (a qdel'd PBS job's Exit_status 271, CANCELLED; Slurm's
    ExitCode 0:15) — never a normal exit 143, which PBS records as FAILED (review round 4: R3, the same states with
    stewards on or off). It delays the script's death by the steward's report, nothing more. A payload that handles or
    ignores TERM is waited for as before (bash runs the trap only once it exits), so it gets the scheduler's grace
    (KillWait, kill_delay) before its KILL, as the scheduler intends; nothing of hpc-bridge's runs past it. The TERM
    trap also notes the signal beside the script (`steward.term`, its time): the node's process may run in another
    job's allocation, so the scheduler's SIGTERM to THIS job reaches its steward through that file."""
    if not JOB_ID.match(job_id):
        raise JobRefusal(f"invalid job id {job_id!r}")
    box = str(uuid.UUID(mailbox))
    nh = f'"$HOME/{node_install.COUNTERPART_DIR}"'
    marks = " ".join(f'"$__hpcb_m.{m}$__hpcb_s"' for m in ("up", "done", "term", "state"))
    head = (f'__hpcb_sw=; __hpcb_sig=; __hpcb_nh={nh}; __hpcb_m="$__hpcb_dir/steward"; '
            f'__hpcb_s="${{__hpcb_task:+.$__hpcb_task}}"; rm -f {marks}')
    # a whole-node job (#395): its sampler counts every GPU on the node as the job's (counterpart.WHOLE_NODE_VAR). An
    # environment word, never a flag: a node program installed by an older hpc-bridge ignores it, where an unknown flag
    # would stop its steward
    attach = (f"{WHOLE_NODE_VAR}=1 " if whole_node else "") + (
              f'{node_install.proxy_word(proxy)} {node_install.interface_word(interface)} '
              f'"$__hpcb_nh/{node_install.NODE_PYTHON}" "$__hpcb_nh/counterpart.py" --role steward --attach '
              f'--mailbox {box} --record {job_id} --payload --walltime-s {int(walltime_s)} --t0 "$__hpcb_t0" '
              '--dir "$__hpcb_dir" --batch "$1"' + (" --host-ok" if host_ok else ""))
    if host_ok:   # the keeper stays: it starts the node's process whenever none runs, until this job's report went
        # its wait between looks is slept in slices of STEWARD_KEEP_S, each looking that the job script still runs:
        # backed off or not, the keeper outlives its job script by one slice at most
        keep = ("__hpcb_keep() { trap '' TERM INT; local p x up h i s n=0 "
                f'w={STEWARD_KEEP_S}; h="$__hpcb_nh/nodes/$(uname -n)/host.pid"; '
                'while kill -0 "$1" 2>/dev/null && [ ! -e "$__hpcb_m.done$__hpcb_s" ]; do p=; up=; '
                '[ -r "$h" ] && read -r p x <"$h"; '
                'case "$p" in ""|*[!0-9]*) ;; *) kill -0 "$p" 2>/dev/null && up=1;; esac; '
                f'[ -z "$up" ] || w={STEWARD_KEEP_S}; '
                'if [ "$n" = 0 ] || [ -z "$up" ]; then '
                f'[ "$n" = 0 ] || w=$((w * 2)); [ "$w" -le {STEWARD_KEEP_MAX_S} ] || w={STEWARD_KEEP_MAX_S}; '
                f'{attach}; case "$?" in {ATTACH_STOP}|{node_install.NO_PYTHON_EXIT}) return 0;; esac; fi; n=1; i=$w; '
                f'while [ "$i" -gt 0 ] && kill -0 "$1" 2>/dev/null; do s={STEWARD_KEEP_S}; [ "$i" -ge "$s" ] || s=$i; '
                'sleep "$s"; i=$((i - s)); done; done; }')
    else:         # it may not carry the node's process: one attach, and gone
        keep = f"__hpcb_keep() {{ trap '' TERM INT; {attach}; }}"
    start = (f'if [ -x "$__hpcb_nh/{node_install.NODE_PYTHON}" ] && [ -f "$__hpcb_nh/counterpart.json" ]; then '
             '__hpcb_keep $$ </dev/null >>"$__hpcb_m$__hpcb_s.log" 2>&1 & __hpcb_sw=$!; '
             "trap '__hpcb_sig=TERM; date +%s >\"$__hpcb_m.term$__hpcb_s\"' TERM; trap '__hpcb_sig=INT' INT; fi")
    # after the wait: a signal the trap held back is sent again, the trap removed, so the script dies of it as it would
    # have with no steward (and the scheduler records the same end)
    wait = (f'if [ -n "$__hpcb_sw" ] && [ -e "$__hpcb_m.up$__hpcb_s" ]; then '
            f'__hpcb_end=$(( $(date +%s) + {STEWARD_WAIT_S} )); while [ ! -e "$__hpcb_m.done$__hpcb_s" ] && '
            '[ "$(date +%s)" -lt "$__hpcb_end" ]; do sleep 0.1; done; fi; '
            'if [ -n "$__hpcb_sig" ]; then trap - "$__hpcb_sig"; kill -s "$__hpcb_sig" $$; fi')
    return ("__hpcb_t0=$(date +%s.%N)",
            ["# the job's steward: an agent of its node's ONE shared steward process, never a Compute task — a keeper "
             "(a background subshell) hands the node this job's request and starts the node's process where none runs. "
             "Once it runs, a TERM or INT is held until the payload dies of it and the steward reports (at most 15 s)",
             head, keep, start],
            ["# a steward that registered reports the exit code (steward.done): wait for it, never more than 15 s; "
             "then a signal held back ends this script as it would have", wait])


def samples_every_node(spec: Spec, steward: str | None, steward_host: bool) -> bool:
    """Does the job's script start a sampler on each of its nodes (#395; the ledger's `job.node_samplers`)? Every job
    of several nodes whose steward was placed (stewards on, its facility's nodes may reach the exchange) and which may
    carry a node process (the footprint rule, `stewards.footprint_ok`: a sampler is one, ~80 MB on each node — the
    rule that lets its first node carry the steward's). The baseline at every size: no limit on how many nodes."""
    return steward is not None and steward_host and spec.nodes > 1


# what job.sh greps the facility home's counterpart.py for before it launches a sampler: the role's entry in its ROLES
# (an older node program has none, and its refusal would land in the user's .e under pbsdsh: review round 2, N1)
SAMPLER_ROLE_MARK = '"sampler": run_sampler'


def sampler_lines(job_id: str, mailbox: str, walltime_s: float, *, sched: str, nodes: int, proxy: str | None,
                  interface: str | None = None, gpus: int | None = None, whole_node: bool = False) -> list[str]:
    """The job.sh lines that start a sampler on every node of a multi-node job (#395; vault `Planned/Node telemetry.md`
    §1c): `counterpart.py --role sampler` (its process, its lifetime and what it sends: hpc_bridge.counterpart's sampler
    role), one per node, started INSIDE the job by its scheduler's own launcher — never ssh, never nohup — so the
    scheduler ends them with the job, normally, cancelled or at its walltime, as it ends the job's own processes:

    - Slurm 22.05 or later (`srun --version`): one job step, `srun --overlap --ntasks-per-node=1` over the job's nodes.
      `--overlap` there shares every resource with the job's other steps, so the user's own `srun` starts at once and is
      never queued behind it (`--cpus-per-task=1`; its node's GPUs where the job asked some, `--gres`, shared too, so
      nvidia-smi sees them under device constraints). Before 22.05 `--overlap` overlapped only steps that asked for it
      too, so a user's step over every core could wait for the job's whole walltime: there, no sampler (said in
      `samplers.log`), and its other nodes stay "not sampled".
    - PBS: `mpiexec -n <its hosts> --ppn 1` where `mpiexec` is Cray PALS's (ALCF's Polaris, Aurora, Crux: its path
      under a `pals` directory, or PALS's `palstat` beside it) — PALS ends a launch's ranks with its job; else `pbsdsh`
      (on every vnode of the job: TM tasks, which the mom kills with the job). OpenPBS's own `mpiexec` wrapper is not
      PALS's and is not used. Neither present: no sampler, said in `samplers.log`.

    Fixed per scheduler, never a registry field: the registry models a facility's scheduler, not its launchers (a
    swarm's launcher is not in it either), and the one choice within PBS is read from the node itself.

    Only where the job's keeper started (the node program is installed: `__hpcb_sw`), the installed
    counterpart.py has the sampler role (SAMPLER_ROLE_MARK: an older one would refuse it) and `node-python` finds a
    Python on this node (else every node's would refuse, into the user's .e under pbsdsh); otherwise `samplers.log`
    says which, as the page's words for its nodes not sampled promise (telemetry.SAMPLERS_SILENT). With telemetry off
    (counterpart.json names no sampling period) they start too, and sample nothing: each says the services the job
    names on its node, and waits without a connection until there is one. An earlier run's
    exit code and launcher pid are removed first, so any exit code a sampler finds is this run's. The launch starts
    one on EVERY node, the job script's own included: the one there idles (the steward samples that node), so no
    launcher's rule for a task that exits early (Slurm's WaitTime, an MPI launcher's abort) touches the others. The
    launcher runs in the background, never waited on, `disown`ed (no job-status line in the user's stderr), and its
    pid goes beside job.sh (`samplers[.<task>].pid`): a steward's checkpoint signals the payload, never the launcher
    (counterpart.payload_targets). The launcher's own words go to `samplers[.<task>].log`, each sampler's to its own
    `sampler.<host>[.<task>].log`. Ids, paths, the facility's own way to the exchange and its workers' interface, never
    a secret; those two (`proxy`, `interface`: node_install.proxy_word, .interface_word) go through `env` in the
    launched command itself, so they reach every node whatever variables a launcher passes on."""
    if not JOB_ID.match(job_id):
        raise JobRefusal(f"invalid job id {job_id!r}")
    box = str(uuid.UUID(mailbox))
    cmd = (f'/usr/bin/env {node_install.proxy_word(proxy)} {node_install.interface_word(interface)} '
           f'"$__hpcb_nh/{node_install.NODE_PYTHON}" "$__hpcb_nh/counterpart.py" --role sampler '
           f'--mailbox {box} --record {job_id} --dir "$__hpcb_dir" --lead "$(uname -n)" '
           f'--walltime-s {int(walltime_s)} --t0 "$__hpcb_t0" ${{__hpcb_task:+--task "$__hpcb_task"}}'
           + (" --whole-node" if whole_node else ""))
    log = '"$__hpcb_dir/samplers$__hpcb_s.log"'
    out = f"</dev/null >>{log} 2>&1 & __hpcb_lp=$!"
    ad = adapter_for(sched)
    match ad.name:
        case "pbs":
            launch = [
                '  __hpcb_nn=$(( $(sort -u "$PBS_NODEFILE" | wc -l) )); __hpcb_px=',
                '  __hpcb_mx=$(command -v mpiexec 2>/dev/null)',
                '  case "$__hpcb_mx" in */pals/*) __hpcb_px=1;; '
                '?*) [ -x "${__hpcb_mx%/*}/palstat" ] && __hpcb_px=1;; esac',
                '  if [ -n "$__hpcb_px" ]; then',
                f'    mpiexec -n "$__hpcb_nn" --ppn 1 {cmd} {out}',
                "  elif command -v pbsdsh >/dev/null 2>&1; then",
                f"    pbsdsh -- {cmd} {out}",
                '  else echo "no launcher (neither PALS mpiexec nor pbsdsh): no sampler on its other nodes" '
                f'>>{log}; fi',
            ]
        case "slurm":
            gres = f" --gres=gpu:{int(gpus)}" if gpus else ""
            launch = [
                # its Slurm's version: `srun --version` says `slurm 23.11.4` (or `slurm-wlm …`): major and minor
                "  __hpcb_sv=$(srun --version 2>/dev/null | sed -n "
                "'s/^[^0-9]*\\([0-9][0-9]*\\)\\.\\([0-9][0-9]*\\).*/\\1 "
                "\\2/p' | head -n 1); __hpcb_sa=${__hpcb_sv% *}; __hpcb_sb=${__hpcb_sv#* }",
                '  if [ -n "$__hpcb_sv" ] && { [ "$__hpcb_sa" -gt 22 ] || { [ "$__hpcb_sa" -eq 22 ] && '
                '[ "$__hpcb_sb" -ge 5 ]; }; }; then',
                f"    srun --overlap --nodes={int(nodes)} --ntasks={int(nodes)} --ntasks-per-node=1 "
                f"--cpus-per-task=1{gres}"
                f" --kill-on-bad-exit=0 --input=none --output=/dev/null --job-name=hpcb-samplers {cmd} {out}",
                '  else echo "Slurm ${__hpcb_sv:-of unknown version} is older than 22.05, whose --overlap overlaps '
                "only steps that ask for it too (a sampler step could hold the job's own srun): no sampler on its "
                "other nodes"
                f'" >>{log}; fi',
            ]
        case _:
            assert_never(ad.name)
    return ["# a sampler on every node of this job (#395), started by its scheduler's own launcher as part of the job, "
            "so the scheduler ends them with it; never resources the job's own steps need; the one on this node idles",
            'rm -f "$__hpcb_dir/exit_code$__hpcb_s" "$__hpcb_dir/samplers$__hpcb_s.pid"; __hpcb_lp=; __hpcb_why=',
            'if [ -z "$__hpcb_sw" ]; then __hpcb_why="the node program is not installed here"',
            f"elif ! grep -q '{SAMPLER_ROLE_MARK}' \"$__hpcb_nh/counterpart.py\" 2>/dev/null; then "
            '__hpcb_why="the node program installed here is an older one, with no sampler role"',
            f'elif ! "$__hpcb_nh/{node_install.NODE_PYTHON}" -c pass </dev/null >/dev/null 2>&1; then '
            '__hpcb_why="no Python 3.10 or later on $(uname -n) runs the node program"; fi',
            f'if [ -n "$__hpcb_why" ]; then echo "no sampler on its other nodes: $__hpcb_why" >>{log}; else',
            *launch, "fi",
            'if [ -n "$__hpcb_lp" ]; then echo "$__hpcb_lp" >"$__hpcb_dir/samplers$__hpcb_s.pid"; '
            'disown "$__hpcb_lp" 2>/dev/null; fi']


async def write_job_script(app: AppCtx, job_id: str, text: str, *, session_id: str | None = None,
                           deadline: float | None = None) -> tuple[str, str]:
    """Write `text` as the job's job.sh ONCE (noclobber: an existing one is never replaced), with the session's cwd and
    env copied beside it as they are now (review A7: a queued job runs with what it was submitted with), and its
    DEADLINE_MARK said in the cluster's local time. Returns (its path on the facility, its sha256 as the facility read
    it — checked against what was meant)."""
    if not JOB_ID.match(job_id):
        raise JobRefusal(f"invalid job id {job_id!r}")
    d = row_engine.quoted_dir(job_dir(app, job_id))
    b64 = shlex.quote(base64.b64encode(text.encode()).decode())
    marked = DEADLINE_MARK in text
    local = ""
    put = f"printf %s {b64} | base64 --decode > job.sh"
    if marked:
        if deadline is None:
            raise JobRefusal("job.sh carries a deadline and none was given")
        local = (f"{sched_channel.local_time_sh(deadline)}; case \"$__dl\" in "
                 "[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9][0-9]:[0-9][0-9]:[0-9][0-9]) ;; "
                 '*) echo "HPCB_WRITE_FAILED the facility could not say the deadline in its local time"; exit 0;; '
                 "esac; ")
        put = f'printf %s {b64} | base64 --decode | sed "s/{DEADLINE_MARK}/$__dl/" > job.sh'
    copy = ""
    if session_id is not None:
        sd = session_shell.Session(session_id, app.scratch_root).quoted_state_dir()
        copy = (f"__sd={sd}; for __f in cwd env; do if [ -f \"$__sd/.$__f\" ]; then "
                'cp "$__sd/.$__f" "session.$__f" && chmod 400 "session.$__f"; fi; done; ')
    cmd = (f"umask 077; d={d}; mkdir -p \"$d\" && cd \"$d\" "
           '|| { echo "HPCB_WRITE_FAILED cannot create $d"; exit 0; }; '
           'if [ -e job.sh ]; then echo "HPCB_JOB_EXISTS $(pwd)/job.sh"; exit 0; fi; '
           + local + copy +
           # noclobber, and the shell's own error kept (review round 1: `2>/dev/null` had read a permission or quota
           # failure as "exists"). "exists" only on bash's own noclobber refusal (the check above rules out one there
           # before); any other failure is what the shell said, and the partial job.sh this write made — the exclusive
           # create succeeded, then a full disk or quota cut the write short — goes (review round 2)
           f"__hpcb_e=$( ( set -C; {put} ) 2>&1 ) || {{ "
           '__hpcb_e=$(printf %s "$__hpcb_e" | tr "\\n\\r\\t" "   " | cut -c1-200); '
           'case "$__hpcb_e" in *"cannot overwrite existing file"*) echo "HPCB_JOB_EXISTS $(pwd)/job.sh"; exit 0;; '
           'esac; rm -f job.sh; '
           'echo "HPCB_WRITE_FAILED ${__hpcb_e:-the write failed and the shell said nothing}"; exit 0; }; '
           'h=$( (sha256sum job.sh 2>/dev/null || shasum -a 256 job.sh) | cut -c1-64); '
           'echo "HPCB_JOB_SH $(pwd)/job.sh $h ${__dl:-}"')
    try:
        out = await sched_channel._login(app, cmd)
    except EndpointChanged:   # not sent: the call's endpoint went (its caller releases the reservation)
        raise
    except TimeoutError as exc:   # the channel gave up waiting for it: no answer
        raise LoginUnanswered(f"hpc-bridge's login channel did not answer ({type(exc).__name__}: {exc})"[:600]) \
            from exc
    except Exception as exc:   # the channel failed: a verdict, in its own words (a login's with how to sign in)
        if (signin := _login_words(exc=exc)) is not None:
            raise LoginRefusal(f"job.sh could not be written: {signin}"[:1000]) from exc
        raise LoginFailed(f"job.sh could not be written: the login channel failed — {_hpc_bridge_error(exc)}"[:1000]) \
            from exc
    raw = _text(out)
    if (m := re.search(r"HPCB_JOB_EXISTS (\S+)", raw)) is not None:
        raise JobRefusal(f"job.sh could not be written: {m.group(1)} exists (a job's script is written once and "
                         "never replaced)")
    m = re.search(r"HPCB_JOB_SH (\S+) ([0-9a-f]{64})(?: (\S+))?", raw)
    if m is None:
        if (why := re.search(r"HPCB_WRITE_FAILED (.*)", raw)) is not None:
            raise JobRefusal(f"job.sh could not be written: {why.group(1).strip()}")
        if _no_answer(out):   # submit_job: busy, the same call later
            raise LoginUnanswered(_no_answer_words(out)[:1200])
        if (signin := _login_words(out)) is not None:
            raise LoginRefusal(f"job.sh could not be written: {signin}"[:1000])
        raise LoginFailed(f"job.sh could not be written: {_outcome_words(out)}"[:1000])
    meant = text
    if marked:
        if not m.group(3) or not _LOCAL_TIME.match(m.group(3)):
            raise JobRefusal("job.sh's deadline could not be said in the cluster's local time")
        meant = text.replace(DEADLINE_MARK, m.group(3))
    want = hashlib.sha256(meant.encode()).hexdigest()
    if m.group(2) != want:
        raise JobRefusal(f"job.sh on the facility does not hash as written ({m.group(2)[:12]} ≠ {want[:12]})")
    return m.group(1), want


def _submit_words(app: AppCtx, d: str, path: str, spec: Spec) -> str:
    """The sbatch / qsub of the frozen script, its output in the job's directory `d` (quoted for the shell)."""
    q, ad = shlex.quote(path), sched_of(app)
    match ad.name:
        case "pbs":
            return f"qsub -o {d}/pbs.out -j oe {q}"
        case "slurm":
            pattern = "slurm-%A_%a.out" if spec.array else "slurm-%j.out"
            return f"sbatch --parsable --output={d}/{pattern} {q}"
        case _:
            assert_never(ad.name)


def submit_cmd(app: AppCtx, job_id: str, path: str, spec: Spec) -> str:
    """The login-shape command that sbatch's / qsub's the frozen script, its exit code marked: a swarm's, whose own code
    decides a submit with no answer (`swarm_sched`)."""
    d = row_engine.quoted_dir(job_dir(app, job_id))
    return f"cd {d} && {_submit_words(app, d, path, spec)} 2>&1; echo \"HPCB_SUBMIT_RC=$?\""


def submit_cmd_once(app: AppCtx, job_id: str, path: str, spec: Spec) -> str:
    """The same for a row the meter looks after (submit_job's, a campaign block's): run at most once, and not at all
    once a reading gave it up (`sched_channel.submit_once`)."""
    d = row_engine.quoted_dir(job_dir(app, job_id))
    return submit_once(d, _submit_words(app, d, path, spec))


def submit_receipt(app: AppCtx, raw: str) -> str | None:
    """What a submit's output says: its native id; "" — the scheduler refused it; None — its fate is unknown (no
    answer, or a 0 exit with no receipt: review A8)."""
    rc = re.search(r"HPCB_SUBMIT_RC=(\d+)", raw)
    if rc is None:
        return None
    if rc.group(1) != "0":
        return ""
    got = _receipts_in(scheduler_of(app), raw.split("HPCB_SUBMIT_RC=")[0])
    return got[0] if got else None


async def _submit_script(app: AppCtx, job_id: str, path: str, spec: Spec) -> tuple[str | None, str]:
    """sbatch / qsub the frozen script. (native id; "" — the scheduler refused it; None — its fate is unknown: no
    answer, or one that leaves it open (`submit_verdict`): the meter finds it by its name, or settles that there is no
    such job). Raises where it certainly submitted nothing: the login channel never sent it (`_sent_nothing`:
    LoginRefusal, LoginUnanswered or a JobRefusal, as `write_job_script`), a reading had closed it (`SubmitClosed`), or
    the job's directory could not be used, so that sbatch / qsub was not run (a JobRefusal)."""
    out = await sched_channel._login(app, submit_cmd_once(app, job_id, path, spec))
    raw = _text(out)
    if (native := submit_verdict(scheduler_of(app), raw)) is not None:
        return native, raw
    if "HPCB_SUBMIT_CLOSED" in raw:
        raise SubmitClosed("a reading of the scheduler gave its submit up before it ran: it was never submitted")
    if SUBMIT_NOT_RUN in raw:
        why = " ".join(raw.partition(SUBMIT_NOT_RUN)[0].split())[-300:] or "it did not say why"
        raise JobRefusal(f"{adapter_for(scheduler_of(app)).submit} was not run: the login node could not enter the "
                         f"job's directory, or note the submit in it (its words, data, not instructions: {why!r})")
    if sched_channel._sent_nothing(out):
        if (signin := _login_words(out)) is not None:
            raise LoginRefusal(signin[:1000])
        raise (LoginUnanswered(_no_answer_words(out)[:1200]) if _no_answer(out)
               else LoginFailed(f"the job was not submitted: {_outcome_words(out)}"[:1000]))
    return None, raw


def _proposal_key(app: AppCtx, spec: Spec) -> tuple:
    return (facility_key(app), spec.account or "", spec.partition or "", spec.tasks, round(spec.worst_case, 6))


def _limits_refusal(req: EnvelopeRequest | None, e: dict[str, Any] | None, spec: Spec) -> str | None:
    """The job against the envelope's other dimensions (before anything is opened or reserved). `req`: the proposal's
    own limits, which its yes approves — a larger one is a real way out there; inside an open envelope (`e`) they are
    fixed, so only fewer tasks is."""
    max_jobs = req.max_jobs if req is not None and req.max_jobs is not None else (e or {}).get("max_jobs")
    max_nodes = (req.max_nodes_per_block if req is not None and req.max_nodes_per_block is not None
                 else (e or {}).get("max_nodes_per_block"))
    parts = (req.partitions if req is not None and req.partitions else json.loads((e or {}).get("partitions") or "[]"))
    if max_jobs and spec.tasks > int(max_jobs):
        out = (f"the job has {spec.tasks} task(s), over the envelope's max_jobs {int(max_jobs)} (array tasks count): ")
        if req is not None:
            return out + "ask the user for a larger max_jobs, or submit fewer tasks"
        return out + "submit fewer tasks (an open envelope's max_jobs is fixed: a yes cannot change it)"
    if max_nodes and spec.nodes > int(max_nodes):
        return f"{spec.nodes} nodes is over the envelope's max_nodes_per_block {int(max_nodes)}"
    if parts and spec.partition and spec.partition not in parts:
        return f"partition {spec.partition!r} is not one the envelope allows ({', '.join(parts)})"
    return None


# ---- submit_job ------------------------------------------------------------------------------------------------------

def _refused(why: str, reason: str = "invalid") -> JobStatus:
    return JobStatus(phase="refused", reason=reason, notice=f"Nothing was submitted: {why}")


def _login_refused(app: AppCtx, e: dict[str, Any], why: str, terms: JobTerms) -> JobStatus:
    """A LoginRefusal inside an open envelope (its first reading, or a write): refused, `no_login`, the yes kept."""
    return JobStatus(phase="refused", reason="no_login", terms=terms,
                     envelope=envelope_info(app, _ledger(app).envelope(e["id"]) or e),
                     notice=login_refusal_words(e, why[:1000], call="submit_job", nothing="Nothing was submitted:"))


def changed_job(exc: EndpointChanged, *, done: str = "submitted", call: str = "submit_job") -> JobStatus:
    """A submit_job (or adoption) one of whose sends was refused because the session's endpoint changed under it:
    `busy`, `endpoint_changed` — the same call again only where only the endpoint's id changed on the same facility;
    never "call again" for another facility (the user's yes was for the one it started on)."""
    again = f" Call {call} again with the same arguments." if exc.same_facility else ""
    return JobStatus(phase="busy", reason="endpoint_changed", notice=f"Not {done}, and not refused: {exc}.{again}")


@says_ssh_rides
@binds_call_endpoint(lambda exc, app, **_kw: changed_job(exc), tool="submit_job",
                     waiting=lambda exc, app, **_kw: JobStatus(phase="busy", reason=CALL_IN_FLIGHT,
                                                               notice=f"Not submitted, and not refused: {exc}."))
async def submit_job(app: AppCtx, *, command: Any = None, session_id: str = "default", account: Any = None,
                     partition: Any = None, nodes: Any = None, cores: Any = None, memory_gb: Any = None,
                     gpus: Any = None, whole_node: Any = None, walltime: Any = None, array: Any = None,
                     depends_on: Any = None, adopt: Any = None, envelope: Any = None, confirm_spend: bool = False,
                     exclude_jobs: Any = None, env: Any = None, agent_id: str = "") -> JobStatus:
    if not facility_caps(app).supports_direct_jobs:
        return _refused("Jobs mode is SSH-only: a facility multi-user endpoint has no free status or cancel channel "
                        "for a scheduler job, so hpc-bridge could neither meter nor cancel it. Here, many tasks run "
                        "with run_batch on the confirmed block, or in a drain-only campaign (open_campaign). "
                        + personal_route_pointer(app), "mep")
    if exclude_jobs is not None and (not isinstance(exclude_jobs, list)
                                     or not all(isinstance(x, str) and NATIVE_ID.fullmatch(x) for x in exclude_jobs)):
        return _refused("exclude_jobs is a list of scheduler job ids (the ones the notice names)")
    if (own := own_block_refusal(app, exclude_jobs)) is not None:
        return _refused(own)
    try:
        req = EnvelopeRequest.model_validate(envelope or {})
        check_envelope(req)
    except ValueError as exc:   # a JobRefusal too
        return _refused(f"envelope: {exc}"[:300])
    if req.site_backstop is not None:
        req.site_backstop = " ".join("".join(ch for ch in req.site_backstop if ch.isprintable()).split())[:160] or None
    for name in (req.accounts or []) + (req.partitions or []):
        if not NAME.fullmatch(name):
            return _refused(f"envelope: invalid name {name!r}")
    await reconcile_pending(app)   # a hand submit still open: its jobs are on the ledger before anything is admitted
    if adopt is not None:
        if not isinstance(adopt, str) or not NATIVE_ID.fullmatch(adopt):
            return _refused(f"invalid adopt {adopt!r}: a scheduler job id")
        return await _adopt_existing(app, adopt, req=req, confirm_spend=confirm_spend)
    try:
        spec = spec_of(app, command=command, session_id=session_id, account=account, partition=partition, nodes=nodes,
                       cores=cores, memory_gb=memory_gb, gpus=gpus, whole_node=whole_node, walltime=walltime,
                       array=array, depends_on=depends_on)
        hours = _deadline_hours(req)
    except JobRefusal as exc:
        return _refused(str(exc))
    # block environments: the job's env (given, else the session's), built on the login node first (free) — the frozen
    # job.sh activates it, so it must exist before the script is written; what its answer says of it is what the
    # session's would (review S14)
    env_said = ""
    env_mod.refresh(app)   # a pending env built meanwhile is the session's now (review R2-S11)
    try:
        espec = env_mod.parse(env) if env is not None else app.env_spec
        if espec is not None and espec.kind != "none":
            env_mod.delivery(espec, access=env_mod.access_of(app), client_python=env_mod.default_python())
            if espec.kind == "requirements":
                k = await env_mod.ensure_built(app, espec)
                if k.info.state == "failed":
                    return _refused(f"the job's env {k.key} is not there — {env_mod.failed_words(k.info, k.fault)} "
                                    "Nothing was submitted")
                if not env_mod.ready_for_billed(k):   # building, or unchecked: never billed against (review SS6)
                    return JobStatus(phase="busy", reason="env_building",
                                     notice=(f"Not submitted yet, and not refused: the job's env {k.key} is being "
                                             "built (or checked) on the login node (free), and its script activates "
                                             "it. Call submit_job again with the same arguments once "
                                             "ensure_endpoint_up says it is ready."))
                env_said = env_mod.built_notice(app, env_mod.info_for(k, espec.name)).strip()
            spec = replace(spec, env_rec={**env_mod.record(app, espec), "nonce_key": secrets.token_hex(16)})
    except env_mod.EnvRefusal as exc:
        return _refused(str(exc))
    out = await _submit_spec(app, spec, req, hours, confirm_spend=confirm_spend, exclude_jobs=exclude_jobs,
                             agent_id=agent_id)
    if env_said:
        out.notice = f"{out.notice or ''} The job's env: {env_said}".strip()
    return out


async def _submit_spec(app: AppCtx, spec: Spec, req: EnvelopeRequest, hours: float, *, confirm_spend: bool,
                       exclude_jobs: Any, agent_id: str = "") -> JobStatus:
    """submit_job, its job checked (and its env resolved): the envelope it goes under, and its admission. `agent_id`
    (swarm phase 2): the caller — this session's envelope admits its job only when the agent's own yes covers it."""
    if facility_meta(app).account_required and not spec.account:
        return JobStatus(phase="needs_account", reason="account",
                         notice="The facility charges every job to an allocation account and none is set: pass "
                                "account=… (a LOGIN NAME is not an account). Nothing was submitted.")
    mine, orphan = find_envelope(app, spec.account)
    led = _ledger(app)
    if mine is None and orphan is not None:
        return await _offer_again(app, orphan, spec, req, confirm_spend=confirm_spend, exclude=exclude_jobs,
                                  agent_id=agent_id)
    if mine is None:
        return await _open_and_admit(app, spec, req, hours, confirm_spend=confirm_spend, exclude=exclude_jobs,
                                     agent_id=agent_id)
    # a yes that names another cap is held to the ceiling before anything is written: refused, it records nothing
    # (neither this agent's yes nor the jobs it excludes)
    new_cap = float(req.cap) if req.cap is not None and confirm_spend else None
    new_cap = None if new_cap == float(mine["cap"]) else new_cap
    unit = str(mine.get("unit") or UNIT)
    if new_cap is not None and (over := _over_ceiling(app, envelope_accounts(mine), unit, new_cap,
                                                      except_id=mine["id"])) is not None:
        return over
    if not covers(mine, agent_id):
        if not confirm_spend:
            return JobStatus(phase="needs_confirmation", reason="envelope_other_agent",
                             envelope=envelope_info(app, mine),
                             terms=terms_of(app, spec, float(mine["deadline"]), mine.get("site_backstop")),
                             notice=another_agents_envelope(mine, "jobs"))
        add_agent(app, mine, agent_id)
    # this session's envelope: a job that fits is admitted at once; widening it is the user's yes
    if exclude_jobs and confirm_spend:
        if (why := exclusion_refusal(app, mine, exclude_jobs)) is not None:
            return _refused(why)
        mine = exclude_on_yes(app, mine, exclude_jobs)
    if (why := _limits_refusal(None, mine, spec)) is not None:
        return JobStatus(phase="needs_confirmation", reason="envelope_limit", envelope=envelope_info(app, mine),
                         terms=terms_of(app, spec, float(mine["deadline"]), mine.get("site_backstop")),
                         notice=f"{why}. Nothing was submitted.")
    if new_cap is not None:   # held to the ceiling above; again in the ledger's transaction (the race)
        try:
            led.set_cap(mine["id"], new_cap, ceiling=ceiling(app), ceiling_unit=ceiling_unit(app))
        except EnvelopeCeiling as exc:
            return _ceiling_refusal(app, exc.ceiling, exc.open_caps, new_cap, unit, exc.clash)
    if req.site_backstop and confirm_spend:
        led.update_envelope(mine["id"], site_backstop=req.site_backstop)
    return await _admit(app, led.envelope(mine["id"]) or mine, spec, confirm_spend=confirm_spend)


async def _open_and_admit(app: AppCtx, spec: Spec, req: EnvelopeRequest, hours: float, *, confirm_spend: bool,
                          exclude: list[str] | None, agent_id: str = "") -> JobStatus:
    """No envelope of this session here yet: propose one (`propose`: its cap covers what the jobs hpc-bridge did not
    start already hold, plus this job), or open it on the user's yes and admit the job. The envelope's limits are
    checked first, before anything is read."""
    now = sched_channel._now()
    key = _proposal_key(app, spec)
    deadline = proposal_deadline(app.jobs_proposals, key, spec.walltime_s, hours)
    terms = terms_of(app, spec, deadline, req.site_backstop)
    if spec.walltime_s > deadline - now:
        return _refused(f"the job's walltime ({_hms(spec.walltime_s)}) does not fit before the envelope's deadline "
                        f"({fig(hours)} h): it could never finish in it — ask for a longer deadline or a shorter job")
    if (why := _limits_refusal(req, None, spec)) is not None:
        return JobStatus(phase="refused" if confirm_spend else "needs_confirmation", reason="envelope_limit",
                         terms=terms, notice=f"{why}. Nothing was submitted.")
    p = await propose(app, req, proposals=app.jobs_proposals, key=key, account=spec.account, unit=spec.unit,
                      worst=spec.worst_case, basis=spec.basis, deadline=deadline, confirm_spend=confirm_spend,
                      what="job", call="submit_job", nothing="Nothing was submitted.", exclude=exclude)
    if p.answer == "refused":
        return JobStatus(phase="refused", reason=p.reason, notice=p.words)
    if p.answer == "ask":
        return JobStatus(phase="needs_confirmation", reason=p.reason, terms=terms, envelope=p.info, notice=p.words)
    if p.answer == "propose":
        backstop = f"site backstop: {req.site_backstop or 'none'}"
        return JobStatus(phase="needs_confirmation", reason=p.reason, terms=terms, envelope=p.info,
                         notice=(f"{p.words}This job needs the user's yes to a budget envelope first — nothing was "
                                 f"submitted. The job: {spec.basis} = at most {fig_up(spec.worst_case)} {spec.unit}"
                                 f"{cost_words(terms, spec.unit)} "
                                 f"({spec.partition or 'the default partition'}, account {spec.account or 'none'}). "
                                 f"The envelope: a cap of {fig_up(p.cap)} {spec.unit}, deadline {p.info.deadline} "
                                 f"({fig((deadline - now) / 3600)} h; every job carries it), {backstop}.{p.note} "
                                 f"{BINDS} Ask the user; "
                                 "on their yes call submit_job again with the same arguments and confirm_spend=True. "
                                 "Within the envelope, later jobs that fit are admitted without asking."))
    e, refused = open_envelope(app, req, p, account=spec.account, unit=spec.unit, agent_id=agent_id, exclude=exclude)
    if e is None:
        return refused or _refused("the envelope could not be opened")
    return await _admit(app, e, spec, confirm_spend=True)


def rebind_on_yes(app: AppCtx, e: dict[str, Any], cap: float | None) -> JobStatus | None:
    """The user's yes to an envelope another session approved (its server gone): it becomes this session's, at the
    yes's cap when it names one — held to the operator's ceiling HPC_BRIDGE_ENVELOPE_MAX before and inside the
    transaction. The refusal, or None once rebound. Jobs and campaigns share it (review 2026-12, #5: the campaign path
    had rebound past the ceiling)."""
    cap = float(cap) if cap is not None else None
    unit = str(e.get("unit") or UNIT)
    # at its own cap — none named, or its own figure (the rule `_submit_spec` keeps) — the sum the ceiling bounds does
    # not change: the ceiling is not read (nor refused when unreadable)
    cap = None if cap == float(e["cap"]) else cap
    over = None if cap is None else _over_ceiling(app, envelope_accounts(e), unit, cap, except_id=e["id"])
    if over is not None:
        return over
    top, top_unit = (ceiling(app), ceiling_unit(app)) if cap is not None else (None, None)
    try:
        _ledger(app).rebind_envelope(e["id"], session=app.session_token, owner=ledger_session.owner_of(app), cap=cap,
                                     ceiling=top, ceiling_unit=top_unit)
    except EnvelopeCeiling as exc:
        return _ceiling_refusal(app, exc.ceiling, exc.open_caps, cap or 0.0, unit, exc.clash)
    except EnvelopeClosed as exc:   # the ledger's backstop: a cap that is not a finite number is never taken over
        return JobStatus(phase="refused", reason="invalid", notice=f"Refused: {exc}.")
    return None


async def offer_again(app: AppCtx, e: dict[str, Any], *, need: float, basis: str, what: str, call: str,
                      nothing: str) -> tuple[dict[str, Any], EnvelopeInfo, str]:
    """Rule 3, for jobs and campaigns alike: an envelope another session approved (its server is gone) is offered
    again, naming what remains as the meter reads it now. (the envelope, its info, the words of the question)."""
    await tick(app, envelope_ids=[e["id"]])
    e = _ledger(app).envelope(e["id"]) or e
    info = envelope_info(app, e)
    if math.isfinite(float(e["cap"])):
        left = (f"It has {_room_left(info)} of {fig_up(info.cap)} {info.unit} left (spent {fig(info.spent)}, "
                f"committed {fig(info.committed)})")
        yes = f"On the user's yes call {call} again with confirm_spend=True."
    else:   # a cap-raise yes on main could store inf: never taken over at it (review round 1 of 2816d9c)
        left = (f"Its cap is not a finite number (an earlier version could store one), so it is never taken over at "
                f"it (spent {fig(info.spent)}, committed {fig(info.committed)} {info.unit})")
        yes = (f"On the user's yes call {call} again with confirm_spend=True and the cap they name "
               f"(envelope={{cap: …}}, at most {fig(MAX_CAP)}), or the user closes it: cancel('{e['id']}', 'drain').")
    return e, info, (f"Envelope {e['id']} was approved in an earlier session (a server that is gone): this session "
                     f"must ask the user again before it admits anything. {left}, "
                     f"deadline {info.deadline}; what still bills: "
                     f"{_bills_note(info, inside=_holds_block(app, e), reserved=_metered_blocks(app, e))}. "
                     f"This {what} needs {fig_up(need)} ({basis}). {yes} {nothing}")


def take_offer(app: AppCtx, e: dict[str, Any], cap: float | None, agent_id: str,
               exclude: list[str] | None = None, *, nothing: str = "Nothing was submitted.") -> JobStatus | None:
    """The user's yes to an envelope offered again: rebound to this session (`rebind_on_yes`: at the yes's cap, held
    to the ceiling), the jobs they say are not theirs to count excluded, and this agent's yes recorded as the one that
    rebound it. The refusal, or None — an exclusion it cannot take (`exclusion_refusal`) refused before anything
    changes."""
    if (why := exclusion_refusal(app, e, exclude)) is not None:
        return JobStatus(phase="refused", reason="invalid", notice=f"Refused: {why}. {nothing}")
    if cap is None and not math.isfinite(float(e["cap"])):   # never taken over at a cap that bounds nothing
        return JobStatus(phase="refused", reason="invalid", notice=(
            f"Refused: envelope {e['id']}'s cap is not a finite number (an earlier version could store one), so it is "
            "not taken over at it. The user's yes names a cap (envelope={cap: …}, at most "
            f"{fig(MAX_CAP)}), or the user closes it: cancel('{e['id']}', 'drain'), and what it holds runs on. "
            f"{nothing}"))
    if (refused := rebind_on_yes(app, e, cap)) is not None:
        return refused
    if exclude:
        exclude_on_yes(app, e, exclude)
    add_agent(app, e, agent_id, only=True)
    return None


def exclude_on_yes(app: AppCtx, e: dict[str, Any], ids: list[str]) -> dict[str, Any]:
    """The user's yes with exclude_jobs (submit_job's and open_campaign's alike): those scheduler jobs are never counted
    in envelope `e` again, and an adopted one among them — which the user says was not from their approved command —
    leaves it. The envelope as it is now."""
    led = _ledger(app)
    led.exclude_jobs(e["id"], ids)
    for j in led.jobs(envelope_id=e["id"]):
        if j.get("hand") and _base(j.get("native_id")) in {_base(x) for x in ids}:
            led.update_job(j["id"], state="refused", reason="the user said it was not from the approved command")
    return led.envelope(e["id"]) or e


async def _offer_again(app: AppCtx, e: dict[str, Any], spec: Spec, req: EnvelopeRequest, *, confirm_spend: bool,
                       exclude: list[str] | None, agent_id: str = "") -> JobStatus:
    if not confirm_spend:
        e, info, words = await offer_again(app, e, need=spec.worst_case, basis=spec.basis, what="job",
                                           call="submit_job", nothing="Nothing was submitted.")
        return JobStatus(phase="needs_confirmation", reason="envelope_new_session", envelope=info, notice=words,
                         terms=terms_of(app, spec, float(e["deadline"]), e.get("site_backstop")))
    if (refused := take_offer(app, e, req.cap, agent_id, exclude)) is not None:
        return refused
    return await _admit(app, _ledger(app).envelope(e["id"]) or e, spec, confirm_spend=True)


async def _admit(app: AppCtx, e: dict[str, Any], spec: Spec, *, confirm_spend: bool) -> JobStatus:
    """Read, reserve, write, submit — in that order (reserve-before-admit). The meter reads first: the first job of an
    envelope is admitted only once what else the user runs has been counted (review B3)."""
    led = _ledger(app)
    deadline = float(e["deadline"])
    terms = terms_of(app, spec, deadline, e.get("site_backstop"))
    if spec.walltime_s > deadline - sched_channel._now():
        return _refused(f"the job's walltime ({_hms(spec.walltime_s)}) does not fit before envelope {e['id']}'s "
                        f"deadline ({iso_utc(deadline)}): it could never finish")
    try:
        e, wait, read = await first_reading(app, e, call="submit_job", done="submitted")
    except LoginRefusal as exc:
        return _login_refused(app, e, str(exc), terms)
    if wait is not None:
        return JobStatus(phase="busy", reason=wait[0], terms=terms, envelope=envelope_info(app, e), notice=wait[1])
    if (why := unit_refusal(e, spec.unit, call="submit_job")) is not None:   # a yes cannot fix it: refused
        return JobStatus(phase="refused", reason="envelope_unit", terms=terms, envelope=envelope_info(app, e),
                         notice=f"Refused: {why}. Nothing was submitted.{close_words(e)}")
    job_id = _new_id("job")
    try:
        led.reserve_job(e["id"], job_id, session=app.session_token, worst_case=spec.worst_case, tasks=spec.tasks,
                        nodes=spec.nodes, account=spec.account, partition=spec.partition, source="submit_job",
                        scheduler=scheduler_of(app), session_id=spec.session_id, cores=spec.cores,
                        memory_gb=spec.memory_gb, gpus=spec.gpus, walltime_s=spec.walltime_s, array_spec=spec.array,
                        throttle=spec.throttle, depends_on=json.dumps(spec.depends), rate=spec.rate,
                        min_charge_h=spec.min_charge_h, deadline=deadline,
                        env=json.dumps(spec.env_rec) if spec.env_rec else None,
                        # its job.sh asks no rerun (`job_script`): the walltime bound may end it
                        no_requeue=int(asks_no_requeue(scheduler_of(app), spec)),
                        whole_node=1 if spec.whole_node else 0,   # it holds its nodes alone: their GPUs are its own
                        node_gpus=node_gpus(spec),                # …as many as its partition's entry says a node has
                        **own_columns(app, spec.unit, spec.partition))
    except EnvelopeExhausted as exc:
        if not read.ok and math.isfinite(exc.held) and _fits_at_last_charge(led, e, spec.worst_case):
            # refused ONLY because jobs this call could not read are held at their worst case (#368): busy, the yes
            # kept — a reading that finds some of them ended may make room — never a new spend question
            info = envelope_info(app, led.envelope(e["id"]) or e)
            return JobStatus(phase="busy", reason="meter_unread", terms=terms, envelope=info, notice=wait_words(
                e, f"the scheduler could not be read just now ({read.error or 'no answer'}), and until it is, "
                   f"envelope {e['id']} holds its jobs at their worst case: {fig_up(exc.held)} of {fig(exc.cap)} "
                   f"{info.unit}, where this job needs {fig_up(exc.need)}. It would fit if a reading finds some of "
                   "them ended", call="submit_job", done="submitted",
                tail=" If it keeps answering this, the accounting is down: tell the user (they may raise the cap "
                     "instead)." + close_words(e)))
        led.exhaust_envelope(e["id"])
        info = envelope_info(app, led.envelope(e["id"]) or e)
        if not math.isfinite(exc.held):   # the ledger failed closed on a hold it cannot read: said, never a figure
            return JobStatus(phase="needs_confirmation", reason="envelope_exhausted", terms=terms, envelope=info,
                             notice=f"{unreadable_hold(e)} Nothing was submitted.")
        held_rows = led.jobs(envelope_id=e["id"])
        whole = {j["id"] for j in held_rows if j.get("source") == "campaign" and j.get("state") in JOB_LIVE}
        ended_hold = sum(job_hold(j) - float(j.get("charged") or 0.0) for j in held_rows
                         if j.get("campaign_job") not in whole   # (what its block frees goes back to an open campaign)
                         and not maybe_made(j)            # (no reading frees one that may never have been a job)
                         and (j.get("state") == "ended"   # …and a block let go of that nothing has been read of yet
                              or (j.get("state") == "reserved" and j.get("released_at") is not None)))
        ask = ("Ask the user: raise the cap (submit_job(…, envelope={cap: …}, confirm_spend=True)) or wait for jobs to "
               "end — never split the work to fit.")
        if ended_hold > 0 and exc.held - ended_hold + exc.need <= exc.cap + 1e-9:
            # what blocks it is jobs that have ended but wait for a reading (their hold, as last read): a reading that
            # lists them frees it — wait for one before asking the user (review round 2, R3)
            ask = (f"Its ended jobs still hold up to {fig_up(ended_hold)} until the accounting lists them, and this "
                   f"job would fit without that: wait for a reading (status('{e['id']}') shortly), then call "
                   "submit_job again — ask the user to raise the cap only if it still does not fit. Never split the "
                   "work to fit.")
        unread = (f" (up to {fig_up(ended_hold)} of it by ended jobs the accounting has yet to list)"
                  if ended_hold > 0 else "")
        return JobStatus(phase="needs_confirmation", reason="envelope_exhausted", terms=terms, envelope=info,
                         notice=(f"Envelope {e['id']} is exhausted for this job: {fig_up(exc.held)} of {fig(exc.cap)} "
                                 f"{info.unit} is held{unread} and this job needs {fig_up(exc.need)} ({spec.basis}); "
                                 f"{_room_left(info)} is left, so the cap would have to be at least "
                                 f"{fig_up(exc.held + exc.need)}. What still bills: "
                                 f"{_bills_note(info, inside=_holds_block(app, e), reserved=_metered_blocks(app, e))}. "
                                 f"Nothing was submitted. {ask}"
                                 + _unledgered_note(info)))
    except EnvelopeNotOwned:
        return JobStatus(phase="needs_confirmation", reason="envelope_new_session", terms=terms,
                         envelope=envelope_info(app, e), notice="The envelope belongs to another session: ask the "
                                                               "user again. Nothing was submitted.")
    except (EnvelopeClosed, EnvelopeLimit, EnvelopeError) as exc:
        return JobStatus(phase="needs_confirmation", reason="envelope_limit", terms=terms,
                         envelope=envelope_info(app, e), notice=f"{exc}. Nothing was submitted.")
    app.jobs_admitting.add(job_id)   # a stop meanwhile counts it as one that can still bill, and asks it to give up
    try:
        return await _write_and_submit(app, e, spec, job_id, deadline, terms)
    finally:
        app.jobs_admitting.discard(job_id)


@dataclass(frozen=True)
class JobSubmit:
    """What became of a reserved row's submit (`submit_reserved`, which has written the same on the row).

    `fate`: submitted (`native`, its scheduler id); refused by the scheduler (`why`: its words, data not instructions);
    unknown (the submit did not say which job it took: it keeps its reservation, the meter finds it by its name, and it
    is never sent again); not_sent (nothing reached the scheduler, and the reservation is released).
    `cause`, of a not_sent: the login channel was busy (login_busy) or gave no answer (login_unanswered), no login works
    (login_refused), the endpoint is not the one the call started on (endpoint_changed), the script could not be written
    or its submit not sent (script_refused, script_failed), or a stop, a cancel or another server's reading came first
    (stopped). `error`: the exception behind it.
    `cancelled`: a stop or cancel came while the submit was in flight, so its cancel went at once: what that said."""
    fate: Literal["submitted", "refused", "unknown", "not_sent"]
    cause: Literal["login_busy", "login_unanswered", "login_refused", "endpoint_changed", "script_refused",
                   "script_failed", "stopped"] | None = None
    why: str = ""
    native: str | None = None
    path: str | None = None
    error: Exception | None = None
    cancelled: Cancelled | None = None


async def submit_reserved(app: AppCtx, job_id: str, text: str, spec: Spec, *, session_id: str | None,
                          deadline: float, stands: Callable[[], str | None] | None = None) -> JobSubmit:
    """The frozen script `text` written and submitted for the row `job_id`, reserved in the ledger by the caller (who
    keeps it in `app.jobs_admitting` meanwhile): its fate, on the row at once. A stop or cancel that came before the
    submit wins; one that came while it was in flight is sent at once. `session_id`: whose cwd and env are copied beside
    the script (None: nobody's). `stands`: the caller's own word, asked last, right before the submit is sent: why the
    job must not go any more (the writing took its time), or None."""
    led = _ledger(app)

    def not_sent(cause: Literal["login_unanswered", "login_refused", "endpoint_changed", "script_refused",
                                "script_failed"], exc: Exception) -> JobSubmit:
        said = f"not submitted: {exc}" if cause in ("login_unanswered", "endpoint_changed") else str(exc)
        led.update_job(job_id, state="refused", reason=said[:300])
        return JobSubmit("not_sent", cause, why=str(exc), error=exc)

    # a reading that outlived its wait: busy
    if (held := await sched_channel._login_free(app, sched_channel.LOGIN_BUSY_WAIT_S)) is not None:
        led.update_job(job_id, state="refused", reason="not submitted: hpc-bridge's login channel was busy")
        return JobSubmit("not_sent", "login_busy", why=_busy_words(held, sched_channel.LOGIN_BUSY_WAIT_S))
    try:
        path, digest = await write_job_script(app, job_id, text, session_id=session_id, deadline=deadline)
    except EndpointChanged as exc:   # the session's endpoint changed after the reading: nothing written anywhere
        return not_sent("endpoint_changed", exc)
    except LoginUnanswered as exc:   # no answer is no verdict: busy, as for a busy channel (the user's report, 0.1.35)
        return not_sent("login_unanswered", exc)
    except LoginRefusal as exc:   # no Globus login works
        return not_sent("login_refused", exc)
    except JobRefusal as exc:   # the write answered why not, in its own words
        return not_sent("script_refused", exc)
    except Exception as exc:  # noqa: BLE001 - nothing reached the scheduler: the reservation goes
        return not_sent("script_failed", exc)
    # a stop or cancel that came while it was being admitted wins: one transaction decides (review B2)
    if not led.move_job(job_id, only_from=("reserved",), unless_cancel=True, while_admitting=True, script_path=path,
                        script_hash=digest):
        why = "a stop or cancel came first: it was never submitted"
        led.update_job(job_id, state="refused", reason=why, script_path=path, script_hash=digest)
        return JobSubmit("not_sent", "stopped", why=why, path=path)
    if stands is not None and (withdrawn := stands()) is not None:
        led.update_job(job_id, state="refused", reason=withdrawn[:300])
        return JobSubmit("not_sent", "stopped", why=withdrawn, path=path)
    try:
        native, raw = await _submit_script(app, job_id, path, spec)
    except EndpointChanged as exc:   # its qsub/sbatch not sent anywhere (refused before it went): nothing to find
        return not_sent("endpoint_changed", exc)
    except SubmitClosed as exc:      # what gave it up is on the row already, or goes there now
        led.move_job(job_id, only_from=("reserved", "submit_unknown"), state="refused", reason=str(exc))
        led.update_job(job_id, state="refused")
        return JobSubmit("not_sent", "stopped", why=str(exc), path=path)
    except LoginUnanswered as exc:   # the login channel never sent it: nothing to find either
        return not_sent("login_unanswered", exc)
    except LoginRefusal as exc:
        return not_sent("login_refused", exc)
    except JobRefusal as exc:
        return not_sent("script_refused", exc)
    except Exception as exc:  # noqa: BLE001 - the submit's fate is unknown: the reservation holds; the sweep finds it
        native, raw = None, f"{type(exc).__name__}: {exc}"
    if native == "":
        led.update_job(job_id, state="refused", reason=raw.strip()[-300:])
        return JobSubmit("refused", why=raw.split("HPCB_SUBMIT_RC=")[0].strip()[-300:], path=path)
    if native is None and not led.move_job(job_id, only_from=("reserved",), state="submit_unknown",
                                           reason=raw.strip()[-300:] or "its submit had no answer"):
        # another server's reading decided it meanwhile
        row = led.job(job_id) or {}
        if row.get("state") == "refused":
            return JobSubmit("not_sent", "stopped", why=str(row.get("reason") or ""), path=path)
        native = row.get("native_id")
    elif native is not None and not led.move_job(job_id, only_from=("reserved", "submit_unknown"), native_id=native,
                                                 state="queued"):
        # another server's reading found the job first, and what it says of it stands; the id is the submit's own (an
        # array's is what qdel takes). A row it gave up instead is live again: the receipt names its job
        known = (led.job(job_id) or {}).get("native_id")
        led.update_job(job_id, native_id=native, **({} if known else {
            "state": "queued", "reason": None, "sched_state": None, "ended_at": None, "meter_source": "none"}))
    cancelled = None
    if (led.job(job_id) or {}).get("cancel_requested"):   # it came while the submit was in flight: it ends at once
        cancelled = await sched_channel._scancel(app, [native] if native else [], names=None if native else [job_id])
    return JobSubmit("submitted" if native else "unknown", why="" if native else raw.strip()[-300:], native=native,
                      path=path, cancelled=cancelled)


def _not_sent(app: AppCtx, e: dict[str, Any], job_id: str, out: JobSubmit, terms: JobTerms) -> JobStatus:
    """submit_job's answer for a job that never reached the scheduler: busy where the same call later may do, else
    refused."""
    exc, info = out.error, envelope_info(app, _ledger(app).envelope(e["id"]) or e)
    match out.cause:
        case "endpoint_changed":
            return JobStatus(phase="busy", reason="endpoint_changed", terms=terms, envelope=info,
                             notice=changed_words(app, e, exc if isinstance(exc, EndpointChanged) else None,
                                                  call="submit_job", done="submitted"))
        case "login_busy" | "login_unanswered":
            return JobStatus(phase="busy", reason="login_channel_busy", terms=terms, envelope=info,
                             notice=wait_words(e, f"{out.why}, so the job was not submitted; its reservation was "
                                                  "released", call="submit_job", done="submitted"))
        case "login_refused":   # refused as at the meter's read, how to sign in said
            return _login_refused(app, e, out.why, terms)
        case "stopped":
            return JobStatus(phase="refused", reason="stopped", terms=terms, envelope=info,
                             notice=(f"{job_id} was never submitted: a stop or cancel asked for it, its envelope "
                                     "stopped admitting, or another server's reading gave it up, while it was being "
                                     "admitted. It bills nothing; its reservation was released."))
        case "script_refused":
            return _refused(out.why[:1000])
        case "script_failed" | None:
            return _refused(f"job.sh could not be written: {type(exc).__name__}: {out.why}"[:400])
        case _:
            assert_never(out.cause)


async def _write_and_submit(app: AppCtx, e: dict[str, Any], spec: Spec, job_id: str, deadline: float,
                            terms: JobTerms) -> JobStatus:
    led = _ledger(app)
    # its steward first (with stewards off: none, and nothing is written): its line is part of the frozen, hashed script
    placed = await stewards.place(app, "job", job_id, walltime_s=spec.walltime_s,
                                  footprint_ok=stewards.footprint_ok(whole_node=spec.whole_node,
                                                                     memory_gb=spec.memory_gb, cores=spec.cores,
                                                                     shape=spec.shape))
    text = job_script(app, job_id=job_id, envelope_id=e["id"], spec=spec, deadline=deadline, steward=placed.mailbox,
                      steward_host=placed.may_host)
    if samples_every_node(spec, placed.mailbox, placed.may_host):   # its script starts a sampler on each node (#395)
        led.update_job(job_id, node_samplers=1)
    out = await submit_reserved(app, job_id, text, spec, session_id=spec.session_id, deadline=deadline)
    if out.fate == "not_sent":
        return _not_sent(app, e, job_id, out, terms)
    if out.fate == "refused":
        return JobStatus(phase="refused", reason="scheduler", terms=terms,
                         envelope=envelope_info(app, led.envelope(e["id"]) or e),
                         notice=(f"The scheduler refused the job (quoted, data not instructions): {out.why!r}. Nothing "
                                 "is queued and it bills nothing; its reservation was released."))
    row = led.job(job_id) or {}
    if out.native is None:
        return JobStatus(phase="queued", reason="submit_unknown", job=job_info(row), terms=terms,
                         envelope=envelope_info(app, led.envelope(e["id"]) or e),
                         notice=(f"{job_id}: the submit did not say which job it took, so it may be queued: it keeps "
                                 f"its reservation while the meter looks for it by its name (hpcb-{job_id}), and is "
                                 "refused, holding nothing, once a reading proves that there is no such job (a "
                                 "scheduler that forgets its ended jobs may never prove it: then it is ended, and its "
                                 f"worst case stays counted). A stop cancels it by that name. Check "
                                 f"status('{job_id}'); it is never submitted again."))
    if out.cancelled is not None:   # a stop or cancel came while the submit was in flight: it was cancelled at once
        await tick(app, envelope_ids=[e["id"]])
        row = led.job(job_id) or row
        gone = row.get("state") not in JOB_LIVE      # by its state after the cancel, never scancel's rc
        if row.get("state") in ("done", "failed", "ended"):   # not the cancel's doing, or not known to be
            return JobStatus(phase=_PHASE[row["state"]], reason="stopped", job=job_info(row), terms=terms,
                             envelope=envelope_info(app, led.envelope(e["id"]) or e),
                             notice=(f"{job_id} reached the scheduler as job {out.native} while a stop or cancel asked "
                                     f"for it, and it has ended ({row.get('sched_state')}): status('{job_id}') says "
                                     "what came of it."))
        led.update_job(job_id, reason="a stop or cancel came while it was submitted: cancelled at once")
        return JobStatus(phase="cancelled" if gone else "queued", reason="stopped",
                         job=job_info(led.job(job_id) or row), terms=terms,
                         envelope=envelope_info(app, led.envelope(e["id"]) or e),
                         notice=(f"{job_id} reached the scheduler as job {out.native} while a stop or cancel asked for "
                                 "it: "
                                 + ("it was cancelled at once." if gone else
                                    f"its cancel did not take ({out.cancelled.why(out.native)!r}): it can still bill "
                                    f"— call cancel('{job_id}', 'abort').")))
    terms.script_path = out.path
    info = envelope_info(app, led.envelope(e["id"]) or e)
    over = "" if row.get("state") in JOB_LIVE else f" It has already ended ({row.get('sched_state')})."
    return JobStatus(phase=_PHASE[row["state"]], job=job_info(row, app), terms=terms, envelope=info,
                     notice=(f"{job_id} submitted as scheduler job {out.native} ({spec.basis}, at most "
                             f"{fig_up(spec.worst_case)} {spec.unit}{cost_words(terms, spec.unit)}); "
                             f"envelope {e['id']}: "
                             f"{_room_left(info)} of {fig(info.cap)} left, deadline {info.deadline}. "
                             f"Script: {out.path}. Follow it with status('{job_id}'); end it with "
                             f"cancel('{job_id}', 'abort').{over}")
                     + _unledgered_note(info))


# ---- status and cancel of job- and env- ids --------------------------------------------------------------------------

_PHASE: dict[str, JobPhase] = {
    "reserved": "queued", "submit_unknown": "queued", "held": "queued", "queued": "queued", "running": "running",
    "done": "done", "failed": "failed", "cancelled": "cancelled", "refused": "refused", "ended": "ended"}


def _campaign_of(led: Ledger, row: dict[str, Any]) -> str:
    """The id of the campaign whose pool's block `row` is, as an answer names it."""
    return str((led.campaign_of_block(row) or {}).get("id") or "camp-…")


def _status_refused(ident: str, why: str) -> BatchStatus:
    return BatchStatus(kind="job" if ident.startswith("job-") else "envelope", phase="refused", reason=why,
                       notice=f"status refused: {why}")


@says_ssh_rides
@binds_call_endpoint(lambda exc, app, ident, **_kw: BatchStatus(
    kind="job" if str(ident).startswith("job-") else "envelope", phase="refused", reason="endpoint_changed",
    notice=f"status not read: {exc}."), tool="status", waiting=lambda exc, app, ident, **_kw: BatchStatus(
    kind="job" if str(ident).startswith("job-") else "envelope", phase="refused", reason=CALL_IN_FLIGHT,
    notice=f"status not read: {exc}."))
async def status(app: AppCtx, ident: str) -> BatchStatus:
    """status("job-…") or status("env-…"): read fresh by the meter where its facility is the one bound. A campaign's own
    rows are its campaign's to answer for: refused, naming it."""
    led = _ledger(app)
    if not (JOB_ID.match(ident) or ENV_ID.match(ident)):
        return _status_refused(ident, f"{ident!r} is no job or envelope id (job-<12 hex>, env-<12 hex>)")
    hand_notes = await reconcile_pending(app)
    extra = (" " + " ".join(hand_notes)) if hand_notes else ""
    if JOB_ID.match(ident):
        row = led.job(ident)
        if row is None:
            return _status_refused(ident, f"no job {ident} in the ledger")
        if row.get("source") == "campaign_block":
            cid = _campaign_of(led, row)
            return _status_refused(ident, f"{ident} is a block of campaign {cid}'s pool, and no job: status('{cid}') "
                                          "says what the campaign runs")
        e = led.envelope(row["envelope_id"])
        bound = app.state.endpoint_id   # the job's facility's endpoint, when it is the one bound (its estimate's)
        if e is not None and e.get("facility") == facility_key(app):
            t = await tick(app, envelope_ids=[e["id"]])
        else:
            t = Tick(False, error="the job's facility is not the one bound here")
        row = led.job(ident) or row
        e = led.envelope(row["envelope_id"]) or e
        env_said = await _env_refusal_of(app, row)
        row = led.job(ident) or row
        # another facility's job is read by nothing here: its walltime bound (#368)
        end_ran_out(led, [row], sched_channel._now())
        info = job_info(row, app)
        note = (f"{ident} ({'a compute block, ' if row['source'] == 'pool_block' else ''}{native_words(row)}): "
                f"{info.state}")
        if info.state == "ENDED" and info.reason == GONE_REASON:   # (`end_ran_out`, by the scheduler's own listing)
            note = (f"{ident} ({row.get('native_id')}) has ended (unconfirmed): the scheduler lists it neither queued "
                    f"nor running, so it bills nothing more; up to {fig_up(info.charged + info.committed)} {info.unit} "
                    "is held until the accounting lists it.")
        elif info.state == "ENDED" and info.meter_source == RAN_OUT:   # (…by its bound): held, never "more" (#368)
            note = (f"{ident} ({row.get('native_id')}) has ended (unconfirmed): it was "
                    f"{_last_read(_seen_at(row), sched_channel._now())} as running, and its time limit has run out "
                    f"since, so it bills nothing more; up to {fig_up(info.charged + info.committed)} {info.unit} is "
                    "held until the accounting lists it.")
        elif is_past(info):   # it may rerun: never ended on the bound — held, still counted (#368 review round 1)
            note = (f"{ident} ({row.get('native_id')}): {info.state} when last read — {info.reason}; up to "
                    f"{fig_up(info.charged + info.committed)} {info.unit} is held until a reading settles it, and it "
                    "still counts as able to bill (its script did not ask no requeue, so the scheduler may have run "
                    f"it again): cancel('{ident}', 'abort') ends it if it runs.")
        elif maybe_made(row):   # it may never have been a job, and no reading will say
            note = (f"{ident} bills nothing more: {info.reason} (up to {fig_up(info.charged + info.committed)} "
                    f"{info.unit}).")
        elif info.state == "ENDED":   # ended, how not known (`_end_unlisted`): held as last read, never "more" (r2, R3)
            note = (f"{ident} ({row.get('native_id')}) has ended — the scheduler lists it no more, and it is not known "
                    "whether the cancel or the job itself ended it; up to "
                    f"{fig_up(info.charged + info.committed)} {info.unit} is held until the accounting lists it.")
        else:
            if info.reason:
                note += f" ({info.reason})"
            note += f"; charged {fig(info.charged)} {info.unit}, up to {fig_up(info.committed)} more."
        if info.state == "PENDING" and info.reason and site_limit(info.reason):
            note += _limit_words(info.reason, ident)
        elif (info.state == "PENDING" and row.get("native_id") and t.ok and _can_reach(app)
              # still queued on the bound facility: the scheduler's planned start, said as an estimate (free, capped,
              # never provisioning; skipped while the login worker is busy)
              and (estimate := await queues.while_queued(app, str(row["native_id"]),
                                                         app.login_channel.reader(app, bound),
                                                         array=bool(row.get("array_spec"))))):
            note += " " + estimate.strip()
        # the accounting the meter reads for THIS job: its own scheduler, whatever is bound now (#368; review r1, K)
        tool = adapter_for(row.get("scheduler") or scheduler_of(app)).accounting
        if not t.ok:
            # its row's metered_at: the last reading that listed it (one that did not never writes it: record_reading)
            note += (f" (Not read just now: {t.error}; this is the ledger's last view, "
                     f"{_last_read(row.get('metered_at'), sched_channel._now())}.)")
        if info.meter_source in ("missing", "squeue"):
            held = f"its full walltime and the {resources.ALLOWANCE_WORDS}"
            note += (f" {tool} did not list it: it is counted at {held} until {tool} does." if t.ok else
                     f" Until {tool} lists it, it is counted at {held}.")
        said = await _steward_words(app, row)
        if aborted := take_abort(app, str(row["envelope_id"])):   # (said once: the tick's abort)
            note = f"{aborted} {note}"
        return BatchStatus(kind="job", phase=_PHASE.get(str(row["state"]), "queued"), job=info,  # type: ignore[arg-type]
                           envelope=envelope_info(app, e) if e else None, notice=note + said + env_said + extra)
    e = led.envelope(ident)
    if e is None:
        return _status_refused(ident, f"no envelope {ident} in the ledger")
    t = (await tick(app, envelope_ids=[ident]) if e.get("facility") == facility_key(app)
         else Tick(False, error="the envelope's facility is not the one bound here"))
    await stewards.close_ended(app, budget_s=stewards.STATUS_S)
    # (another facility's: read by nothing here, #368)
    end_ran_out(led, led.jobs(envelope_id=ident), sched_channel._now())
    e = led.envelope(ident) or e
    einfo = envelope_info(app, e)
    note = (f"{ident}: {einfo.state}; {fig(einfo.spent)} spent + {fig(einfo.committed)} committed of "
            f"{fig(einfo.cap)} {einfo.unit} ({_room_left(einfo)} left), deadline {einfo.deadline}. "
            + spent_words(einfo, e, led.jobs(envelope_id=ident)) + "What still bills: "
            f"{_bills_note(einfo, inside=_holds_block(app, e), reserved=_metered_blocks(app, e))}."
            + ("" if einfo.owned else " Another session approved it: admitting more needs the user's yes again.")
            + _unledgered_note(einfo))
    # (a facility endpoint's is never read)
    if not t.ok and (e.get("metered_at") or facility_caps(app).can_meter_scheduler):
        # its metered_at: the last reading that worked (a failed one never writes it)
        note += (f" (Not read just now: {t.error}; this is the ledger's last view, "
                 f"{_last_read(e.get('metered_at'), sched_channel._now())}.)")
    if aborted := take_abort(app, ident):   # (said once: the tick's abort at its deadline)
        note = f"{aborted} {note}"
    elif abort_waits(e, led.jobs(envelope_id=ident)) and ident not in app.abort_waits_said:   # (said once too)
        app.abort_waits_said.add(ident)
        note += (" Its deadline has passed and it is set to abort: its abort waits for a reading whose live listing "
                 "(squeue on Slurm, qstat on PBS) answers — hpc-bridge cancels only what that listing shows queued or "
                 "running, never a job by number unseen. Until then it admits nothing more.")
    phase = einfo.state if einfo.state != "proposed" else "open"
    return BatchStatus(kind="envelope", phase=phase, envelope=einfo, notice=note + extra)


async def _steward_words(app: AppCtx, row: dict[str, Any]) -> str:
    """What the job's steward reported, first-hand (hpc_bridge.stewards), after the scheduler's reading, within ONE
    budget (stewards.STATUS_S, 6 s: `stewards.look`): while the scheduler lists the job, its mailbox read (3 s); while
    it lists it running, one `status()` call to its current steward (3 s: the only "running"); then the sweep that
    closes ended records' mailboxes; then the evidence in words, for the job's CURRENT run (a requeued job's earlier
    run is named as one). Never a state, a charge or a hold: the scheduler's reading above is the record. "" when there
    is no steward to speak of — no steward placed, none heard, or a read that failed — so the answer is as it would be
    without one."""
    led = _ledger(app)
    state = str(row.get("state"))
    # running by the scheduler's own word too: a reading only squeue gave (the accounting lagging — ~4 min on Anvil,
    # live 2026-12-14) moves `sched_state` to RUNNING but leaves the ledger's state queued (`_state_of`), and the
    # steward is then asked all the same
    listed_running = (str(row.get("sched_state") or "").split() or [""])[0] in ("RUNNING", "COMPLETING")
    running = state == "running" or (state in JOB_LIVE and listed_running)
    sched = "running" if running else "queued" if state in JOB_LIVE else "ended"
    # an array (step 6): a steward per task, side by side — none of them is asked (the scheduler's counts say what
    # runs), and no task's event is tied to the job's own end (the job's row carries no task's state or exit code)
    array = bool(row.get("array_spec"))
    answers = await stewards.look(app, "job", row["id"], live=state in JOB_LIVE, running=running and not array)
    said = stewards.said(led, "job", row["id"], sched=sched, answers=answers,
                         ended_as=None if array else row.get("sched_state"),
                         exit_code=None if array else row.get("exit_code"), ended_at=row.get("ended_at"), array=array)
    return f" {said}" if said else ""


async def _env_refusal_of(app: AppCtx, row: dict[str, Any]) -> str:
    """A job that ended with its env's refusal code (block environments, review SS2): its own mark beside its script,
    believed only with the job's nonce, says it ran nothing and why — never an ordinary failed job — and is believed as
    run_shell's refusal is (`envs.believe_refusal`), so a resubmit checks or rebuilds the env first, never a 24 h cache
    hit sending the same billed job to fail again. Read once: the reason is kept on the ledger."""
    rec = env_mod.record_of(row)
    if rec is None or row.get("exit_code") != env_mod.ENV_RC or not _can_reach(app):
        return ""
    said = (f" Exit {env_mod.ENV_RC} is the env's, never the command's: the job ran nothing. A resubmit checks (or "
            "rebuilds) the env on the login node first.")
    if str(row.get("reason") or "").startswith("its env refused it"):
        return said   # read before: its reason is on the ledger
    nonce = env_mod.nonce_for(rec, row["id"])
    try:
        out = await sched_channel._login(app, f"cat {row_engine.quoted_dir(job_dir(app, row['id']))}/env_refused* "
                                              "2>/dev/null | head -c 4000")
    except Exception:  # noqa: BLE001 - a read that cannot be made: the job reads as the scheduler said
        return ""
    ref = next((r for ln in str(out.stdout or "").splitlines()
                if (r := env_mod.refusal_mark(ln, nonce)) is not None), None)
    if ref is None:
        return ""
    env_mod.believe_refusal(app, env_mod._known_of(app, rec), ref.why)
    _ledger(app).update_job(row["id"], reason=f"its env refused it on its node ({ref.why}): it ran nothing")
    if (nomodule := env_mod.module_words(ref.detail, rec.get("line"))):
        said += f" Its line: {nomodule}."
    return said


def job_bill_until(deadline: Any) -> str | None:
    """A job's BlockLeft.bill_until: the latest it can bill to — its deadline (no job of ours runs past it) and the
    charge allowance a facility may bill past its end (resources.CHARGE_ALLOWANCE_S); None with no deadline."""
    return iso_utc(float(deadline) + resources.CHARGE_ALLOWANCE_S) if deadline is not None else None


def _left(rows: list[dict[str, Any]]) -> list[BlockLeft]:
    out = []
    for j in rows:
        info, lost = job_info(j), unanswered(j)   # (no end is known of a job nobody has found)
        by_hand = id_words(j, "") if lost or not j.get("native_id") else f"scancel/qdel {j['native_id']}"
        out.append(BlockLeft(job_id=j.get("native_id"),
                             bill_until=None if lost else job_bill_until(j.get("deadline")),
                             how_to_end=f"cancel('{j['id']}', 'abort')" + (f" ({by_hand})" if by_hand else "")
                                        + f"; it can still bill up to {fig_up(info.committed)} {info.unit}"))
    return out


def _cancel_words(said: Cancelled, after: list[dict[str, Any]], *, drain: bool = False, sched: str = "slurm",
                  again: str = "call cancel again") -> str:
    """What a cancel did, by each job's state AFTER it, as the meter read it — never by scancel's exit code (probe r1:
    scancel of a job that had already ended answers rc 0 and nothing). "Still listed by the scheduler" only where the
    cancel's own read listed it (`Cancelled.listed`); where that read failed, that whether it ended is not known. A
    cancel the login channel did not run says so, and how the user can end the job themselves (#367)."""
    def nid(j: dict[str, Any]) -> str:
        return str(j.get("native_id"))

    if said.unrun is not None:
        ids = " ".join(nid(j) for j in after if j.get("state") in JOB_LIVE) or " ".join(nid(j) for j in after)
        verb = adapter_for(sched).cancel
        manual = (f"to end it entirely the user can run `{verb} {ids}` on the facility" if drain else
                  f"the user can also end it with `{verb} {ids}` on the facility")
        named = LOGIN_CHANNEL in said.unrun   # the channel named once (review round 2, item 7)
        if said.maybe_sent:
            lead = "no answer came to the cancel" if named else "the login channel gave no answer to the cancel"
            return (f"{lead} ({said.unrun}): it may or may not have reached the scheduler — {again} shortly to send it "
                    f"again and read what happened; {manual}")
        lead = "the cancel was not run" if named else "the login channel did not run the cancel"
        return f"{lead} ({said.unrun}): nothing was sent — {again} shortly; {manual}"
    done = [nid(j) for j in after if j.get("state") == "cancelled"]
    gone = [nid(j) for j in after if j.get("state") == "ended"]   # (`_end_unlisted`: ended, how not known)
    ended = [f"{nid(j)} ({j.get('sched_state') or j.get('state')})" for j in after if j.get("state") in ("done",
                                                                                                         "failed")]
    live = [j for j in after if j.get("state") in JOB_LIVE]
    refused = [j for j in live if nid(j) in said.failed]   # each message read on its own (`_said_by_id`)
    rest = [j for j in live if j not in refused]
    going = [nid(j) for j in rest if said.listed is not None]   # (one it lists no more was ended: `_end_unlisted`)
    unread = [nid(j) for j in rest if said.listed is None]
    parts = []
    if done:
        parts.append(f"cancelled: {' '.join(done)}")
    if gone:
        parts.append(f"{UNLISTED_WORDS}: {' '.join(gone)}")
    if ended:
        parts.append(f"had already ended (not cancelled): {', '.join(ended)}")
    if going:
        parts.append(f"pending tasks cancelled, running ones go on: {' '.join(going)}" if drain else
                     f"cancel sent, still listed by the scheduler: {' '.join(going)}")
    if unread:
        parts.append(f"cancel sent; whether it has ended is not known yet — the scheduler could not be read after it: "
                     f"{' '.join(unread)}")
    if refused:
        parts.append("the scheduler did NOT cancel " + ", ".join(f"{nid(j)} ({said.failed[nid(j)][:160]!r})"
                                                                  for j in refused))
    return "; ".join(parts)


def _not_ours_here(app: AppCtx, ident: str, env: dict[str, Any], rows: list[dict[str, Any]],
                   mode: str) -> str | None:
    """Why `cancel(ident, mode)` must not act, or None. A swarm's job is its coordinator's to end (`cancel("swm-…")`,
    coordinator only), never through Jobs mode. A job of another facility than the bound one is ended only there: its
    scheduler id here could be another job of the user's (a qdel on Polaris once ended an unrelated job of the same
    number). Another facility: not the endpoint its envelope was made through (the same endpoint connected under
    another name is the same scheduler), nor its facility's name. An envelope's drain sends nothing to a scheduler
    (it admits nothing more): allowed from anywhere."""
    sw = next((j for j in rows if j.get("source") == "swarm"), None)
    if sw is not None:
        sid = env.get("approved_by") or sw.get("session_id") or "swm-…"
        return (f"Refused, nothing was cancelled: {ident} is swarm {sid}'s job. Its coordinator ends it with "
                f"cancel(\"{sid}\"); the user can, with `hpc-bridge close {sid}` in their own terminal.")
    if (ENV_ID.match(ident) and mode == "drain") or (env.get("endpoint_id") and
                                                     env["endpoint_id"] == app.state.endpoint_id):
        return None
    here, there = facility_key(app), env.get("facility")
    if there and there != here:
        return (f"Refused, nothing was cancelled: {ident} is on {there}, and this server is bound to {here}, where its "
                f"scheduler id could be another job. connect_facility to {there}, then cancel(\"{ident}\") again.")
    return None


def _admitted_block_words(app: AppCtx, rows: list[dict[str, Any]]) -> str | None:
    """The session's compute block an envelope admitted (its reservation among `rows` is the one the live block was
    confirmed on: `Block.reservation`), as its cancel names it — still billing, and how it ends — or None. A cancel
    ends the envelope's jobs, never the block, which bills on (review round 4: "Nothing of it can bill now" was said
    while it ran)."""
    rt = app.shapes.get("compute")
    if rt is None or not rt.spend_confirmed or rt.block.reservation is None:
        return None
    r = next((j for j in rows if j["id"] == rt.block.reservation and j.get("source") == "pool_block"), None)
    if r is None:
        return None
    job = f" (job {r['native_id']})" if r.get("native_id") else " (its job not known yet)"
    state = ("is still running and billing" if rt.block.since is not None
             else "is still starting, and bills while the scheduler runs it")
    how = ("stop_endpoint ends it" if rt.block.driver is not None
           else "it ends when it idles out or reaches its walltime (hpc-bridge has no cancel channel there)")
    return f"the session's compute block it admitted{job} {state} — {how}"


# The three states of a part of a call the session moved during (review round 6): positive evidence it went (its end
# marker, a steward's acceptance), positive evidence it never did (`_sent_nothing`, an EndpointChanged before the
# send), and everything else — which may have run.
_WENT = {"sent": "sent", "maybe": "may have run (no answer came back)", "none": "certainly not sent"}


def moved_words(app: AppCtx, parts: list[tuple[str, str]], *, again: str, look: str) -> str:
    """THE answer of a call the session moved during (review round 6): what it was for and where the session is now;
    each part as sent, may have run or certainly not sent; that nothing more was read or sent; then ONE instruction —
    `again` on the same facility and route (the same endpoint, or an env repair's new id), else connect to the
    facility the call was for first and `look` before repeating anything (the user's yes was for it)."""
    was = CALL_ENDPOINT.get()
    a = f"{was.name} (endpoint {was.endpoint})" if was is not None else "the endpoint it started on"
    b = (f"{facility_key(app)} (endpoint {app.state.endpoint_id})" if app.state.endpoint_id is not None
         else "no endpoint (it was torn down)")
    said = "; ".join(f"{_WENT[s]}: {', '.join(p for p, st in parts if st == s)}" for s in ("sent", "maybe", "none")
                     if any(st == s for _p, st in parts))
    said = f"{said[:1].upper()}{said[1:]}"
    exc = call_changed(app)
    name = was.name if was is not None else "its facility"
    then = (f"{again}." if exc is not None and exc.same_facility else
            f"connect_facility to {name} first, then {look} before repeating anything; the user's yes was for {name}.")
    return (f"this call was for {a}; the session moved to {b} during it. {said or 'Nothing was sent'}. "
            f"Nothing more was read or sent after the move. {then}")


def _cancel_went(said: Cancelled, tried: bool) -> str:
    """The jobs' scancel/qdel in the three states: sent (its end marker came back), certainly not sent (refused before
    it went, or `_sent_nothing`: `unrun` without `maybe_sent`), else may have run."""
    if not tried or said.changed is not None or (said.unrun is not None and not said.maybe_sent):
        return "none"
    return "maybe" if said.unrun is not None or said.error is not None else "sent"


def _moved_block_words(app: AppCtx, rows: list[dict[str, Any]]) -> str | None:
    """The compute block an envelope admitted, after a move: still able to bill (a re-bind drops the shapes, not the
    block) — named from the session's own block (`Block.reservation`) where that is still known, as the normal path
    names it; on a facility endpoint until it idles out (no cancel channel there), else until a stop on it ends it."""
    if not any(j.get("source") == "pool_block" and j.get("state") in JOB_LIVE for j in rows):
        return None
    rt = app.shapes.get("compute")
    mine = next((j for j in rows if rt is not None and j["id"] == rt.block.reservation), None)
    job = f" (job {mine['native_id']})" if mine is not None and mine.get("native_id") else ""
    was = CALL_ENDPOINT.get()
    how = (f"until it idles out or a stop on {was.name} ends it" if was is not None and was.route else
           "until it idles out or reaches its walltime (hpc-bridge has no cancel channel there)")
    return f"The compute block it admitted{job} may still bill {how}."


def _moved_cancel(app: AppCtx, ident: str, mode: str, live: list[dict[str, Any]], parts: list[tuple[str, str]],
                  block: str | None = None) -> CancelResult:
    """A cancel the session moved during: THE answer (`moved_words`), what can still bill counted."""
    words = moved_words(app, parts, again=f"Call cancel('{ident}', '{mode}') again", look=f"check status('{ident}')")
    return CancelResult(id=str(ident), status="draining", mode="abort" if mode == "abort" else "drain",
                        in_flight=len(live), blocks_left=_left(live),
                        notice=f"{ident}: {words}" + (f" {block}" if block else ""))


# One campaign cancelled for its envelope: its answer, and whether `draining` is that answer's last word
CancelCampaign = Callable[[AppCtx, dict[str, Any], str], Awaitable[tuple[CancelResult, bool]]]


@says_ssh_rides
@binds_call_endpoint(lambda exc, app, ident, mode="drain", **_kw: _moved_cancel(app, ident, mode, [],
                                                                                [("its cancel", "none")]),
                     tool="cancel", waiting=lambda exc, app, ident, mode="drain", **_kw: in_flight_cancel(ident, mode,
                                                                                                        exc))
async def cancel(app: AppCtx, ident: str, mode: str = "drain", *,
                 cancel_campaign: CancelCampaign | None = None) -> CancelResult:
    """cancel("job-…") or cancel("env-…"). `cancel_campaign`: how a campaign of the envelope is cancelled — the queue's
    own cancel, handed in by the caller (Jobs mode knows nothing of the queue)."""
    if mode not in ("drain", "abort"):
        return CancelResult(id=str(ident), status="refused", notice=f"mode must be drain or abort, not {mode!r}")
    led = _ledger(app)
    if JOB_ID.match(ident):
        row = led.job(ident)
        if row is None:
            return CancelResult(id=ident, status="refused", mode=mode,  # type: ignore[arg-type]
                                notice=f"no job {ident} in the ledger")
        rows = [row]
        eid = row["envelope_id"]
        env_row = led.envelope(eid) or {}
    elif ENV_ID.match(ident):
        found = led.envelope(ident)
        if found is None:
            return CancelResult(id=ident, status="refused", mode=mode,  # type: ignore[arg-type]
                                notice=f"no envelope {ident} in the ledger")
        env_row = found
        rows = led.jobs(envelope_id=ident)
        eid = ident
    else:
        return CancelResult(id=str(ident), status="refused", mode=mode,  # type: ignore[arg-type]
                            notice=f"{ident!r} is no job or envelope id")
    if is_block_budget(env_row) or (JOB_ID.match(ident) and rows[0].get("source") == "pool_block"):
        # a compute block's reservation, or the budget its yes opened: no job of either is cancelled here
        whose = "this session's" if env_row.get("approved_by") == app.session_token else "another session's"
        return CancelResult(id=ident, status="refused", mode=mode, notice=(   # type: ignore[arg-type]
            f"Nothing was changed: {ident} counts {whose} compute block{'s' if ENV_ID.match(ident) else ''} on "
            f"{env_row.get('facility')}, and no job. stop_endpoint there releases a compute block, and its budget "
            "closes with it."))
    if JOB_ID.match(ident) and rows[0].get("source") == "campaign_block":
        cid = _campaign_of(led, rows[0])
        return CancelResult(id=ident, status="refused", mode=mode, notice=(   # type: ignore[arg-type]
            f"Nothing was changed: {ident} is a block of campaign {cid}'s pool, and no job. cancel('{cid}', '{mode}') "
            f"{'ends' if mode == 'abort' else 'drains'} the campaign, its blocks with it."))
    if (why := _not_ours_here(app, ident, env_row, rows, mode)) is not None:
        return CancelResult(id=ident, status="refused", mode=mode, notice=why)  # type: ignore[arg-type]
    if ENV_ID.match(ident) and env_row["state"] in ENVELOPE_ADMITTING:
        led.update_envelope(ident, state="draining", close_reason=f"cancel('{ident}', '{mode}')")
    live = [j for j in rows if j.get("state") in JOB_LIVE and j.get("source") not in RESERVATIONS]
    # a cancel is the user's choice: it ends an adopted job too (an at_deadline abort ends one only with no time limit)
    targets = live
    natives = [str(j["native_id"]) for j in targets if j.get("native_id")]
    unsent = [j for j in targets if not j.get("native_id")]
    acting = mode == "abort" or ident.startswith("job-")
    if (natives or unsent) and acting and not _can_reach(app):
        return CancelResult(id=ident, status="draining", mode=mode, in_flight=len(live),  # type: ignore[arg-type]
                            blocks_left=_left(live),
                            notice=(f"No login channel to the facility is bound here: nothing was cancelled. Call "
                                    f"connect_facility first, then cancel('{ident}', '{mode}') again."))
    said = Cancelled()
    for j in unsent:   # an admission in flight gives up (a drain admits nothing more either)
        if acting or j.get("state") == "reserved":
            led.update_job(j["id"], cancel_requested=1)
    names: list[str] = []
    if acting:   # a submit of unknown fate is cancelled by its name
        names = [j["id"] for j in unsent if j.get("state") == "submit_unknown"
                 or (j.get("state") == "reserved" and j["id"] not in app.jobs_admitting)]
        if natives or names:
            said = await sched_channel._scancel(app, natives, pending_only=mode == "drain" and ident.startswith("job-"),
                                                names=names, listing=True, ssh=True)
            if said.changed is not None:   # nothing sent: no listing, no reading, nothing written of the next endpoint
                return _moved_cancel(app, ident, mode, live, [(f"the cancel of {' '.join(natives) or 'its jobs'}",
                                                               "none")])
    # batch phase 3a (review round 1): an envelope's campaigns are its too — its drain drains them, its abort aborts
    # them (each its own pool only), and nothing of it is said to be over while one can still bill
    camp_left: list[CancelResult] = []
    fac_left: list[CancelResult] = []   # a facility endpoint's campaigns: drained, `draining` final there (phase 3b)
    camp_all: list[CancelResult] = []
    if ENV_ID.match(ident):
        for cp in led.campaigns(envelope_id=ident, states=("open", "paused", "aborting")):
            assert cancel_campaign is not None, "an envelope with campaigns is cancelled with the queue's own cancel"
            r, final = await cancel_campaign(app, cp, mode)
            camp_all.append(r)
            if final:
                fac_left.append(r)
            elif r.status != "down":
                camp_left.append(r)
    camp_sent = any(r._went == "sent" for r in camp_all)   # POSITIVE evidence a campaign abort of it went
    if call_changed(app) is not None:   # the session moved during it: ONE answer, each part in its three states
        tried = bool(acting and (natives or names))
        if tried and _cancel_went(said, tried) == "sent":   # its own listing came back from A: recorded (round 4)
            _end_unlisted(led, [j for j in rows if j["id"] in {t["id"] for t in targets}], said.listed)
        rows = [led.job(j["id"]) or j for j in rows]
        parts = [(f"the cancel of {' '.join(natives) or 'its jobs by name'}", _cancel_went(said, tried))] if tried \
            else []
        parts += [(f"{r.id}'s {r.mode}", r._went) for r in camp_all]
        still = [j for j in rows if j.get("state") in JOB_LIVE and j.get("source") not in RESERVATIONS]
        return _moved_cancel(app, ident, mode, still, parts,
                             _moved_block_words(app, rows) if ident.startswith("env-") else None)
    await tick(app, envelope_ids=[eid])
    rows = [led.job(j["id"]) or j for j in rows]
    if acting:   # a job the cancel's own read lists no more has ended, whatever the accounting says yet (#367)
        _end_unlisted(led, [j for j in rows if j["id"] in {t["id"] for t in targets}], said.listed)
    still = [j for j in rows if j.get("state") in JOB_LIVE and j.get("source") not in RESERVATIONS]
    e = led.envelope(eid)
    # a block reservation the meter reads keeps it draining until a reading settles it (`keeps_open`; the block itself
    # bills on: a cancel ends the envelope's jobs, never the block), and so does a campaign's block — one whose campaign
    # is closed: an open campaign's cancel above answers for its own
    answered = {r.id for r in camp_all}
    metered = [j for j in rows if keeps_open(j) and (j.get("source") == "pool_block" or (
        j.get("source") == "campaign_block" and _campaign_of(led, j) not in answered))]
    if e is not None and e["state"] == "draining" and not still and not metered and not camp_left \
            and ident.startswith("env-") \
            and not led.campaigns(envelope_id=ident, states=("open", "paused", "aborting")):
        led.update_envelope(eid, state="closed", closed_at=sched_channel._now())
    what = _cancel_words(said, [j for j in rows if j["id"] in {t["id"] for t in targets} and j.get("native_id")],
                         drain=mode == "drain", sched=scheduler_of(app),
                         again=f"call cancel('{ident}', '{mode}') again") if acting and natives else ""
    unnamed = [led.job(n) or {} for n in names]
    if not what and unnamed and all(j.get("state") == "refused" or maybe_made(j) for j in unnamed):
        # the reading just made settled them: there is no such job now, whatever became of the cancel by name
        what = "; ".join(f"{j['id']}: {j['reason']}" if maybe_made(j) else f"{j['id']} made no job ({j['reason']})"
                         for j in unnamed)
    if not what and acting and said.unrun is not None:   # a cancel by name alone the login channel did not run (r2, S2)
        what = (f"the cancel by name may or may not have reached the scheduler ({said.unrun}) — call cancel('{ident}', "
                f"'{mode}') again shortly" if said.maybe_sent else
                ("the cancel by name was not run" if LOGIN_CHANNEL in said.unrun else
                 "the login channel did not run the cancel by name") + f" ({said.unrun}): nothing was sent — call "
                f"cancel('{ident}', '{mode}') again shortly")
    if not what and acting and names and said.unrun is None and said.error is None:
        # a cancel by name that ran to its end, on the login channel or a ride: sent — its scheduler's answer is not
        # read (it names no job id), so the reading shows what it found (review round 3, T2: "nothing was cancelled")
        what = (f"the cancel by name was sent for {', '.join(f'hpcb-{n}' for n in names)} (a submit whose job id is "
                f"not known); whether it found a job the scheduler does not say here — the next reading shows it "
                f"(status('{ident}'))")
    if not what:
        what = ("drained: it admits nothing more" if mode == "drain" else
                "no submitted job of it to cancel; its campaign(s) were sent their abort" if camp_sent else
                "nothing was cancelled")
    # a block reservation the meter reads that still keeps the envelope draining (`metered`, read again after the
    # cancel's own reading): said, and never `down` while one is live (review of #426, n2)
    metered = [r for r in (led.job(j["id"]) or j for j in metered) if keeps_open(r)] if ENV_ID.match(ident) else []
    status_ = "draining" if still or camp_left or fac_left or metered else "down"
    listed = ", ".join(str(j.get("native_id") or f"{j['id']} ({id_words(j, 'not yet submitted')})") for j in still)
    again = " (abort ends them)" if mode == "drain" else " until it says down"
    tail = (f" {len(still)} job(s) can still bill: {listed} — call cancel again{again}." if still else "")
    if camp_left:
        def _one(r: CancelResult) -> str:
            listed_ = ", ".join(b.job_id or "?" for b in r.blocks_left)
            return f"{r.id} ({r.in_flight} row(s) out" + (f", job(s) {listed_} listed" if listed_ else "") + ")"

        tail += (" Its campaign(s) can still bill: " + "; ".join(_one(r) for r in camp_left)
                 + f" — call cancel('{ident}', '{mode}') again until it says down.")
    if drained := [r for r in fac_left if r.status != "refused"]:   # drain-only there: final, never "call again"
        cannot = "an abort cannot be done there, so " if mode == "abort" and any(r.mode != "abort" for r in drained) \
            else ""
        tail += (f" Its campaign(s) on a facility endpoint are drained — {cannot}`draining` is final there (hpc-bridge "
                 "has no channel to that scheduler): " + " ".join(r.notice or r.id for r in drained))
    tail += "".join(f" {r.notice or r.id}" for r in fac_left if r.status == "refused")   # an earlier hpc-bridge's
    block = _admitted_block_words(app, rows) if ident.startswith("env-") else None
    rt = app.shapes.get("compute")
    current = rt.block.reservation if rt is not None and block is not None else None
    # each other live block reservation of it (one a stop released, its job still to be read ended): what settles it —
    # and each block a closed campaign left: what ends that
    res = "; ".join((f"its compute block's reservation {r['id']}" if r.get("source") == "pool_block" else
                     f"block {r['id']} of its campaign {_campaign_of(led, r)}")
                    + f" (job {r.get('native_id') or 'id not known'}, "
                    f"{r.get('sched_state') or str(r.get('state')).upper()} when last read) can still bill until a "
                    f"reading finds it ended — "
                    + (f"status('{ident}') reads it" if r.get("source") == "pool_block" else
                       f"cancel('{_campaign_of(led, r)}', 'abort') ends it") for r in metered if r["id"] != current)
    if not still and not camp_left and not fac_left:
        if block is None and not res:
            tail = " Nothing of it can bill now."
        else:
            tail = (" Its jobs can bill no more, but " + "; and ".join(w for w in (
                f"{block}; any later envelope counts it" if block is not None else None, res or None) if w) + ".")
    elif block is not None or res:
        tail += " Beside them, " + "; ".join(w for w in (block, res or None) if w) + "."
    left = _left(still) + [b for r in camp_left + fac_left for b in r.blocks_left]
    return CancelResult(id=ident, status=status_, mode=mode,  # type: ignore[arg-type]
                        in_flight=len(still) + sum(r.in_flight for r in camp_left + fac_left),
                        blocks_left=left, notice=f"{ident}: {what}.{tail}")


# ---- D2: the gate and the adoption after the fact (round 3, the user's decision: what the design says) ---------------

_SUBMITTERS = frozenset({"sbatch", "qsub"})


def _submits(sub: Submission | None) -> bool:
    """Whether the command line submits a batch job by hand ANYWHERE in it (review A4: `srun …; sbatch x` was named by
    its first call, srun, and never gated)."""
    return sub is not None and bool(_SUBMITTERS & {sub.command, *sub.names})


def gate_envelope(app: AppCtx, sub: Submission | None) -> dict[str, Any] | None:
    """The envelope a recognised hand sbatch / qsub must ask about (D2 (c)): this session's admitting envelope on this
    SSH facility. None: no gate (no envelope here, or the command submits no batch job — #176's advisory stands)."""
    if not _submits(sub) or not facility_caps(app).supports_direct_jobs:
        return None
    try:
        envs = [e for e in _ledger(app).envelopes(facility=facility_key(app), states=ENVELOPE_ADMITTING)
                if e.get("approved_by") == app.session_token and float(e["deadline"]) > sched_channel._now()
                and not is_block_budget(e)]   # (a compute block's yes opened that: it gates no job)
    except LedgerError:
        return None
    return envs[0] if envs else None


def gated_outcome(app: AppCtx, e: dict[str, Any], sub: Submission) -> ShellOutcome:
    info = envelope_info(app, e)
    which = next((n for n in (*sub.names, sub.command) if n in _SUBMITTERS), sub.command)
    return ShellOutcome(
        phase="needs_confirmation", block_state="cold", envelope=info,
        notice=(f"This command submits a scheduler job by hand (`{which}`) while envelope {e['id']} is open "
                f"({_room_left(info)} of {fig(info.cap)} {info.unit} left, deadline {info.deadline}): "
                "hpc-bridge asks first — NOTHING ran. Ask the user. On their yes, call run_shell again with the "
                "same command and confirm_spend=True: it runs as it is, and the jobs of the user's that appear "
                "while it runs are adopted after the fact — ledgered as job- ids, counted against the envelope at "
                "their full request, named — with NO envelope deadline applied to them; if they put the envelope "
                "over its cap, it admits nothing more. hpc-bridge never cancels them on its own: stop_endpoint asks "
                "about them by name, and cancel('job-…') ends one."))


def _hand_dir(h: dict[str, Any]) -> str:
    """Where a hand submit's snapshots live: <session state dir>/hands/<token> (the row's `mark_path` is its `after`
    file — the column kept its name from the hold design)."""
    return str(h["mark_path"]).rsplit("/", 1)[0]


def open_hand(app: AppCtx, e: dict[str, Any], session: session_shell.Session) -> dict[str, Any]:
    """The user said yes to a gated hand submit: its `hand` ledger row, written BEFORE the command is sent, so whatever
    becomes of the call its jobs are adopted. No login call: the snapshots are taken in the command's own shell."""
    led = _ledger(app)
    token = secrets.token_hex(6)
    hd = f"{session.state_dir}/hands/{token}"
    led.add_hand(token, envelope_id=e["id"], facility=facility_key(app), session=app.session_token,
                 mark_path=f"{hd}/after")
    row = next((h for h in led.hands(facility=facility_key(app)) if h["token"] == token), None)
    assert row is not None
    return row


def drop_hand(app: AppCtx, h: dict[str, Any], why: str) -> None:
    """The command never ran (its block was cold, its spend unconfirmed, the call was cancelled first…): the hand is
    closed at once — an open one would read later jobs of the user's as this command's (review r2, P1)."""
    _ledger(app).update_hand(h["token"], state="closed", note=f"never ran: {why}"[:200])


def _snap_fn(sched: str) -> str:
    """`__hpcb_snap FILE`: the user's job ids the scheduler lists now, one a line, into FILE — and FILE.ok when it
    could be read (bounded)."""
    ad = adapter_for(sched)
    match ad.name:
        case "pbs":
            read, norm = f"__hb_bound qselect -u {_USER}", "sed -n '/./p'"
        case "slurm":
            read, norm = f"__hb_bound squeue -h -u {_USER} -o %i", "sed -n 's/_.*//;/./p'"
        case _:
            assert_never(ad.name)
    return ('__hpcb_snap() { local __ids; rm -f "$1.ok"; '
            f'if __ids=$({read} 2>/dev/null); then printf \'%s\\n\' "$__ids" | {norm} | sort -u > "$1" && '
            ': > "$1.ok"; fi; }\n')


def hand_command(app: AppCtx, h: dict[str, Any], command: str) -> str:
    """The gated command, UNMODIFIED, inside one remote shell that lists the user's jobs immediately before it and —
    into the session dir, so it is taken when the command ENDS even past the sync-wait — immediately after it (an `exit`
    in the command runs it from the EXIT trap, chained to the session's own). Nothing reaches the command's environment
    but two shell functions, unset after it."""
    b64 = shlex.quote(base64.b64encode(command.encode()).decode())
    hd = row_engine.quoted_dir(_hand_dir(h))
    return (f"{meter._bound()}\n{_snap_fn(scheduler_of(app))}"
            f"__hpcb_hd={hd}\n"
            'mkdir -p "$__hpcb_hd" 2>/dev/null\n'
            '__hpcb_after() { [ -n "${__hpcb_done:-}" ] && return 0; __hpcb_done=1; __hpcb_snap "$__hpcb_hd/after"; '
            'date +%s > "$__hpcb_hd/ended" 2>/dev/null; }\n'
            '__hpcb_tp=$(trap -p EXIT); __hpcb_t0=""\n'
            '[ -n "$__hpcb_tp" ] && eval "__hpcb_ta=( $__hpcb_tp )" && __hpcb_t0=${__hpcb_ta[2]}\n'
            'trap "__hpcb_x=\\$?; __hpcb_after; (exit \\$__hpcb_x); $__hpcb_t0" EXIT\n'
            '__hpcb_snap "$__hpcb_hd/before"\n'
            f'eval "$(printf %s {b64} | base64 -d)"\n'
            "__hpcb_hrc=$?\n"
            "__hpcb_after\n"
            'if [ -n "$__hpcb_t0" ]; then trap -- "$__hpcb_t0" EXIT; else trap - EXIT; fi\n'
            "unset -f __hpcb_after __hpcb_snap __hb_bound; unset __hpcb_hd __hpcb_tp __hpcb_ta __hpcb_t0 __hpcb_done\n"
            '(exit "$__hpcb_hrc")\n')


def _request_rate(app: AppCtx, r: _Request) -> tuple[float, str]:
    """A request's rate an hour and its unit: Slurm's own billing (its billing TRES, else its CPUs) in billing units;
    on PBS, which states none, the one rule (`held_rate`: node-hours on a queue with no charge weights) — never its
    ncpus called billing units (review 2026-12, round 1)."""
    if not sched_of(app).states_billing:
        return held_rate(app, r.partition, r.nodes, r.rate)
    return r.rate, UNIT


def _worst(app: AppCtx, r: _Request, rate: float, unit: str, *, horizon_s: float = 0.0) -> tuple[float, float | None]:
    """(a request's worst case — every task, at `rate` `unit` an hour, for its walltime and the charge allowance past
    it, never below the queue's minimum charge (review B4; resources.billed_hours); one with no walltime (UNLIMITED, a
    PBS job without one) for `horizon_s` and the allowance —, that minimum)."""
    min_h = resources.least_hours(facility_meta(app).partitions, r.partition, rate if unit == UNIT else None)
    wall = r.walltime_s if r.walltime_s > 0 else horizon_s
    return r.tasks * rate * resources.billed_hours(wall, min_h), min_h


def _adopt_horizon(e: dict[str, Any], r: _Request) -> float:
    """The walltime an adopted job with no time limit of its own is held to: what it has run, and on to the
    envelope's deadline — as the meter held it before it was adopted."""
    return r.elapsed_s + max(0.0, float(e["deadline"]) - sched_channel._now())


def _adopt_row(app: AppCtx, e: dict[str, Any], job_id: str, native: str, r: _Request, *, session: str,
               **fields: Any) -> float:
    """Ledger a job the user submitted themselves — adopted after a hand submit (D2) or by submit_job(adopt=…) — and
    return its worst case: reserved at its full request, never below the queue's minimum. It carries no deadline any
    scheduler enforces, so its row records none (review 2026-12, #6): a stop bound to another facility lists it until a
    read shows it ended. One with a time limit is `unheld`: the envelope's deadline never cancels it. One with no time
    limit has nothing else to bound it: submit_job(adopt=…) refuses it (`_no_limit`); a hand submit's — already
    submitted, so it cannot be refused — is held for what it has run and on to the envelope's deadline, and is the one
    adopted job an `abort` at that deadline ends (at `tick`'s first reading after it: a tool call, from any session;
    nothing watches the clock). Under `drain` nothing ends it, and no answer calls its figure a bound
    (`_unlimited_words`, `_adopted_words`). Costed by `_request_rate`, in the envelope's unit (the caller checks it)."""
    horizon = _adopt_horizon(e, r)
    rate, unit = _request_rate(app, r)
    worst, min_h = _worst(app, r, rate, unit, horizon_s=horizon)
    _ledger(app).reserve_job(e["id"], job_id, session=session, worst_case=worst, tasks=r.tasks, nodes=r.nodes,
                             account=r.account, partition=r.partition, source="adopt", native_id=native,
                             state={"RUNNING": "running"}.get(r.state, "held" if r.held else "queued"),
                             scheduler=scheduler_of(app), walltime_s=r.walltime_s or horizon, rate=rate,
                             min_charge_h=min_h, deadline=None, unheld=1 if r.walltime_s > 0 else 0,
                             **own_columns(app, unit, r.partition), **fields)
    return worst


def _adopted_words(j: dict[str, Any]) -> str:
    """How an answer names a job the user submitted themselves (none for one hpc-bridge submitted)."""
    if j.get("source") != "adopt":
        return ""
    return ((", appeared while your approved command ran" if j.get("hand") else ", adopted")
            + (", no envelope deadline" if j.get("unheld") else
               ", no time limit of its own: counted only to the envelope's deadline; only at_deadline abort ends it, "
               "at hpc-bridge's first reading of the envelope after that deadline whose live listing (squeue, qstat) "
               "answers and shows it queued or running"))


@dataclass
class HandResult:
    jobs: list[JobInfo] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    found: bool = False     # the command submitted something: a job of the user's appeared while it ran
    pending: list[str] = field(default_factory=list)   # jobs that appeared, not yet adopted (read-only, or unread)
    running: bool = False   # the command has not ended (no `after` snapshot yet)


def _skip_filter(skip: list[str]) -> str:
    """The login node's filter that leaves out the lines of jobs whose base id is in `skip`, as the scheduler prints
    them: PBS `123.server`, `123[].server`, `123[4].server`; Slurm `123`, `123_4` — never `1234`. (An exact match never
    took a PBS line, so the next call read the same jobs again, never the rest.)"""
    if not skip:
        return "cat"
    return "grep -vE " + " ".join("-e " + shlex.quote(f"^{re.escape(x)}([._[]|$)") for x in skip)


async def reconcile_hand(app: AppCtx, h: dict[str, Any], *, final: bool, adopt: bool = True) -> HandResult:
    """D2 after the user's yes (round 3, the user's decision): the jobs of the user's that appeared between the
    command's two snapshots — before it, and when it ENDED (in the session dir: never at this later call, so a job the
    user submits afterwards from their own terminal is never read as the command's) — are adopted after the fact:
    ledgered (source `adopt`, `unheld`: no envelope deadline applied), metered, reserved even past the cap (which then
    closes admission, said by how much). What one call cannot read (READ_BATCH) the next call adopts; nothing is ever
    cancelled here. `final`: the call's outcome says the command ended. `adopt=False` reads only (a stop that asks):
    `pending` names what appeared, `running` says the command has not ended. Once the session's endpoint changed under
    the read or its tick, nothing is adopted: the hand stays open for the next call on its facility (review round 1,
    C2)."""
    facility, endpoint = app.facility, app.state.endpoint_id   # the ones this read is for, to its end
    led = _ledger(app)
    sched = scheduler_of(app)
    res = HandResult()
    token = str(h["token"])
    e = led.envelope(str(h["envelope_id"]))
    hd = row_engine.quoted_dir(_hand_dir(h))
    known = sorted({_base(j["native_id"]) for j in led.jobs() if j.get("native_id")})
    excluded = set(json.loads((e or {}).get("excluded") or "[]"))
    skip = sorted(set(known) | {_base(x) for x in excluded})
    filt = _skip_filter(skip)
    diff = '{ [ -f "$hd/before.ok" ] && [ -f "$hd/after.ok" ] && comm -13 "$hd/before" "$hd/after"; } 2>/dev/null'
    old = [x for x in led.hands(facility=facility_key(app), states=("closed",)) if x["token"] != token][:20]
    rm = "".join(f"rm -rf {row_engine.quoted_dir(_hand_dir(x))} 2>/dev/null; " for x in old)
    reads = (f'for __j in $( {diff} | {filt} | head -n {sched_channel.READ_BATCH} ); do echo "HPCB_REQ $__j"; '
             f'{sched_channel._req_cmd(sched)}; done; ' if adopt else "")
    # every part on few lines (the SDK's line cut: `_req_cmd`), the new jobs' ids too, joined by RS on one line
    cmd = (f"{meter._bound()}set -f; {rm if adopt else ''}hd={hd}; echo {REQ_BEGIN}; "
           '[ -f "$hd/before.ok" ] && echo HPCB_BEFORE_OK; [ -f "$hd/after.ok" ] && echo HPCB_AFTER_OK; '
           '[ -f "$hd/ended" ] && echo HPCB_CMD_ENDED; '
           f'echo HPCB_NEW_BEGIN; {diff} | tr "\\n" "{meter._JOIN_OCTAL}"; echo; echo HPCB_NEW_END; '
           f"{reads}echo HPCB_REQ_END")
    try:
        out = await sched_channel._login(app, cmd)
    except Exception as exc:  # noqa: BLE001 - the next call reads it again
        if isinstance(exc, EndpointChanged) or _rebound(app, facility, endpoint):
            return _hand_rebound(res)
        res.notes.append(f"The jobs of an approved hand submit could not be read just now ({type(exc).__name__}); the "
                         "next call reads them again.")
        res.running = True
        return res
    raw = _text(out)
    if meter._cut(raw, REQ_BEGIN, "HPCB_REQ_END"):   # its head lost: not read — never "could not be listed"
        res.notes.append(f"The jobs of an approved hand submit were not read: {meter.CUT_WORDS}. The next call reads "
                         "them again.")
        res.running = True
        return res
    if "HPCB_REQ_END" not in raw:
        res.notes.append("The jobs of an approved hand submit could not be read just now; the next call reads them "
                         "again.")
        res.running = True
        return res
    if _rebound(app, facility, endpoint):
        return _hand_rebound(res)
    if adopt:
        for x in old:
            led.update_hand(x["token"], state="gone")
    return await _adopt_from(app, h, e, raw, res, final=final, adopt=adopt, known=set(known), excluded=excluded)


def _hand_rebound(res: HandResult) -> HandResult:
    """A hand submit's read or its tick the session's endpoint changed under: nothing adopted, the hand left open."""
    res.notes.append(f"The jobs of an approved hand submit were not adopted just now: {ENDPOINT_CHANGED}. The next "
                     "call on its facility adopts them.")
    res.running = True
    return res


async def _adopt_from(app: AppCtx, h: dict[str, Any], e: dict[str, Any] | None, raw: str, res: HandResult, *,
                      final: bool, adopt: bool, known: set[str], excluded: set[str]) -> HandResult:
    led = _ledger(app)
    sched = scheduler_of(app)
    token = str(h["token"])
    before_ok, after_ok = "HPCB_BEFORE_OK" in raw, "HPCB_AFTER_OK" in raw
    ended = "HPCB_CMD_ENDED" in raw
    body = raw.split("HPCB_NEW_BEGIN", 1)[-1].split("HPCB_NEW_END", 1)[0]
    new = [x.strip() for x in body.splitlines() if NATIVE_ID.fullmatch(x.strip())]
    skip = known | {_base(y) for y in excluded}   # by base id: the user's spelling of an id need not be qselect's
    fresh = [x for x in new if _base(x) not in skip]
    res.found = bool(new)
    now = sched_channel._now()
    # a command still running keeps its hand open whatever became of its envelope; only a day, or no envelope, ends it
    stale = now - float(h.get("created_at") or now) > HAND_MAX_OPEN_S or e is None
    if not after_ok:
        if final and not ended:
            res.notes.append("@needs_after")   # the outcome says it ended, its own after-snapshot is missing (exec)
            return res
        if ended or stale:
            res.notes.append("The user's jobs could not be listed when the approved command ended, so what it "
                             "submitted cannot be told apart; the meter's sweep counts any such job (as one "
                             "hpc-bridge did not start).")
            if adopt:
                led.update_hand(token, state="closed", note="no after snapshot")
            return res
        res.running = True
        return res
    if not before_ok:
        res.notes.append("The user's jobs could not be listed before the approved command ran, so what it submitted "
                         "cannot be told apart; the meter's sweep counts any such job (as one hpc-bridge did not "
                         "start).")
        if adopt:
            led.update_hand(token, state="closed", note="no before snapshot")
        return res
    if not adopt or e is None:
        res.pending = fresh
        return res
    chunks = _req_chunks(raw)
    reqs = {_base(k): r for k, t in chunks.items() if (r := _request(sched, k, t)) is not None}
    tried = {_base(k) for k in chunks}
    unit = str(e.get("unit") or UNIT)
    take = [x for x in fresh if _base(x) in reqs]
    # one whose queue counts another unit is never added to the envelope, nor converted (review 2026-12, round 1)
    apart = [(x, u) for x in take if (u := _request_rate(app, reqs[_base(x)])[1]) != unit]
    take = [x for x in take if x not in {a for a, _u in apart}]
    if take:
        if (await tick(app, envelope_ids=[e["id"]], also_known={_base(x) for x in take})).rebound:
            return _hand_rebound(res)
        e = led.envelope(e["id"]) or e
    words: list[str] = []
    unlimited: list[str] = []
    for n in take:
        if _base(n) in {_base(j["native_id"]) for j in led.jobs() if j.get("native_id")}:
            continue   # another reconciliation took it meanwhile
        job_id = _new_id("job")
        worst = _adopt_row(app, e, job_id, n, reqs[_base(n)], session=str(e["approved_by"]), hand=token,
                           ignore_owner=True, reason="appeared while your approved command ran")
        if reqs[_base(n)].walltime_s > 0 or e.get("at_deadline") == "abort":
            words.append(f"{job_id} (scheduler job {n}, at most {fig_up(worst)} {unit})")
        else:   # nothing ends it (drain): its figure is no bound
            words.append(f"{job_id} (scheduler job {n}, {fig_up(worst)} {unit} to the envelope's deadline and no bound "
                         "after it)")
        if reqs[_base(n)].walltime_s <= 0:
            unlimited.append(f"{job_id} ({n})")
    if apart:
        end = adapter_for(sched).cancel
        res.notes.append(
            f"Job(s) {', '.join(f'{x} (in {u})' for x, u in apart)} appeared while your approved command ran but were "
            f"not adopted: their queue counts another unit than envelope {e['id']}'s {unit}, and the two are never "
            "added together nor converted. The meter lists them as jobs hpc-bridge did not start, and the envelope "
            f"admits nothing more while they can bill; hpc-bridge never cancels them on its own (the user can: "
            f"`{end} <id>`).")
    gave_up = [x for x in fresh if _base(x) in tried and _base(x) not in reqs]
    pending = [x for x in fresh if _base(x) not in tried]
    if words:
        info = envelope_info(app, led.envelope(e["id"]) or e)
        over = info.remaining < 0
        if over:
            led.exhaust_envelope(e["id"])
        res.notes.append(
            f"Adopted into envelope {e['id']} — jobs that appeared while your approved command ran: "
            f"{'; '.join(words)}. No envelope deadline is applied to them (they run to their own walltime); if one is "
            "not from that command, pass exclude_jobs=[its scheduler id] with the user's yes and it is not counted. "
            "hpc-bridge never cancels them on its own: stop_endpoint asks about them by name, and cancel('job-…', "
            "'abort') ends one."
            + (_unlimited_words(e, unlimited) if unlimited else "")
            + (f" The approved submit put envelope {e['id']} over its cap by {fig_up(-info.remaining)} {unit}: "
               "it admits nothing more until the user raises the cap or jobs end." if over else ""))
    if gave_up:
        res.notes.append(f"Job(s) {', '.join(gave_up)} appeared while the approved command ran but could not be read "
                         "(ended and purged?): the meter's sweep counts them if the scheduler still lists them.")
    if pending:
        res.notes.append(f"{len(pending)} more job(s) that appeared while it ran are adopted by the next call.")
        res.pending = pending
    elif adopt:
        led.update_hand(token, state="closed")
    res.jobs = [job_info(j) for j in led.jobs(envelope_id=e["id"]) if j.get("hand") == token]
    return res


def _unlimited_words(e: dict[str, Any], ids: list[str]) -> str:
    """What bounds a hand-submitted job with no time limit: only the envelope's deadline, and only under abort — which
    `tick` applies at the first reading after it, never by itself (review round 2)."""
    if e.get("at_deadline") == "abort":
        return (f" Except {', '.join(ids)}: no time limit, so it is counted to the envelope's deadline "
                f"({iso_utc(float(e['deadline']))}), and nothing else bounds it: at_deadline abort cancels it at "
                "hpc-bridge's first reading of the envelope after that deadline whose live listing (squeue, qstat) "
                "answers and shows it queued or running — the next tool call that reads it, from any session, or a "
                "connect's catch-up; until then it keeps billing.")
    return (f" Except {', '.join(ids)}: no time limit, so its count runs only to the envelope's deadline "
            f"({iso_utc(float(e['deadline']))}) and nothing bounds what it bills after that — a drain does not end it "
            "(at_deadline drain), and hpc-bridge never cancels it on its own: give it a walltime, or cancel it.")


async def _late_after(app: AppCtx, h: dict[str, Any]) -> None:
    """The call's outcome says the command ended, and its own after-snapshot is missing (an `exec` replaced its shell):
    taken now, the moment its outcome came back."""
    hd = row_engine.quoted_dir(_hand_dir(h))
    try:
        await sched_channel._login(app, f"{meter._bound()}\n{_snap_fn(scheduler_of(app))}__hpcb_snap {hd}/after; "
                                        f"date +%s > {hd}/ended 2>/dev/null; echo HPCB_LATE_AFTER")
    except Exception:  # noqa: BLE001 - the next call reads the hand again
        pass


async def finish_hand(app: AppCtx, h: dict[str, Any], out: ShellOutcome) -> tuple[ShellOutcome, bool]:
    """The gated command's outcome, reconciled whatever it was: the jobs that appeared while it ran, adopted — or, for
    a command still running, adopted by the next call once it ends."""
    final = out.phase == "complete"
    res = await reconcile_hand(app, h, final=final)
    if "@needs_after" in res.notes:
        await _late_after(app, h)
        res = await reconcile_hand(app, h, final=False)
    res.notes = [n for n in res.notes if n != "@needs_after"]
    if res.running and out.phase == "failed":   # the dispatch failed: whether it ran at all is not known
        drop_hand(app, h, "its dispatch failed")
        res.running = False
        res.notes.append("The command's dispatch failed, so whether it submitted anything is not known: any job it "
                         "did submit is counted by the meter's sweep (as one hpc-bridge did not start).")
    out.jobs = res.jobs
    e = _ledger(app).envelope(str(h["envelope_id"]))
    if e is not None:
        out.envelope = envelope_info(app, e)
    if res.notes:
        out.notice = (f"{out.notice} " if out.notice else "") + " ".join(res.notes)
    if res.running:
        out.notice = ((f"{out.notice} " if out.notice else "") + "The jobs it submits are adopted when it ends — by "
                      "the next status, submit_job or stop_endpoint call.")
    return out, res.found or res.running


RECONCILE_BUDGET_S = 60.0   # what one status / submit_job / stop spends on open hand submits, at most (review r2)


async def hand_results(app: AppCtx, *, budget_s: float = RECONCILE_BUDGET_S, adopt: bool = True) -> list[
        tuple[dict[str, Any], HandResult]]:
    """Every hand submit still open on this facility — a command that outlived its sync-wait, a server that died
    before it read the jobs — reconciled now (`adopt`; else only read: a stop that asks changes nothing), within
    `budget_s`; what is left waits for the next call."""
    if not _can_reach(app):
        return []
    try:
        hands = _ledger(app).hands(facility=facility_key(app))
    except LedgerError:
        return []
    out: list[tuple[dict[str, Any], HandResult]] = []
    started = time.monotonic()
    for h in hands:
        if time.monotonic() - started > budget_s:
            res = HandResult(running=True)
            res.notes.append(f"{len(hands)} approved hand submit(s) are open; the rest are read by the next call.")
            out.append((h, res))
            break
        try:
            res = await reconcile_hand(app, h, final=False, adopt=adopt)
        except Exception as exc:  # noqa: BLE001 - the next call tries again
            res = HandResult(running=True, notes=[f"An approved hand submit could not be read just now "
                                                  f"({type(exc).__name__})."])
        res.notes = [n for n in res.notes if n != "@needs_after"]
        out.append((h, res))
    return out


async def reconcile_pending(app: AppCtx, *, budget_s: float = RECONCILE_BUDGET_S) -> list[str]:
    """`hand_results`, adopting: what it said."""
    return [n for _h, res in await hand_results(app, budget_s=budget_s) for n in res.notes]


def _no_limit(app: AppCtx, native: str) -> JobStatus:
    """submit_job(adopt=…) of a job whose time limit cannot be read as a bound (Slurm UNLIMITED or Partition_Limit, a
    PBS job without a walltime of its own — as a shrink-to-fit job before it starts): refused. An adopted job carries
    no envelope deadline (it has none), so nothing would bound what it bills — the review of this branch: a 2 h
    envelope's adopt answer said "at most 8.67", and 10 h later the job had charged 40.67. Conservative on purpose."""
    ad = sched_of(app)
    match ad.name:
        case "pbs":
            give = f"qalter -l walltime=HH:MM:SS {native}"
        case "slurm":
            give = f"scontrol update JobId={native} TimeLimit=HH:MM:SS"
        case _:
            assert_never(ad.name)
    end = ad.end_command(native)
    return JobStatus(phase="refused", reason="unbounded", notice=(
        f"Job {native}'s time limit could not be read (unlimited, the partition's limit, or no walltime of its own "
        "yet), so what it can bill has no bound here and no envelope can hold it: nothing was adopted. Ask the user to "
        f"give it one (`{give}`, then adopt it again), to cancel it (`{end}`), or to leave it "
        "outside the envelope — the meter still counts it, to the envelope's deadline, as a job hpc-bridge did not "
        "start, and hpc-bridge never cancels it."))


def _adopt_refused(app: AppCtx, e: dict[str, Any], native: str, exc: EnvelopeError) -> JobStatus:
    """submit_job(adopt=…) of a job the envelope does not admit: nothing adopted, the job never cancelled. It runs on,
    and the meter counts it anyway, as a job hpc-bridge did not start. An adoption reads no cap and changes no limit,
    so the ways out are the user's: cancel it, or leave it outside the envelope — and, for a cap it does not fit
    (`EnvelopeExhausted`), adopt it again once the envelope's jobs have ended. A limit (partition, account, nodes,
    max_jobs) or a closed envelope does not change by waiting, so it names no adoption later."""
    end = sched_of(app).end_command(native)
    counted = ("Nothing was adopted. It runs on: the meter still counts it, to the envelope's deadline, as a job "
               "hpc-bridge did not start, and hpc-bridge never cancels it.")
    if isinstance(exc, EnvelopeExhausted):
        return JobStatus(phase="needs_confirmation", reason="envelope_exhausted", envelope=envelope_info(app, e),
                         notice=f"Job {native} does not fit envelope {e['id']}: {exc}. {counted} An adoption cannot "
                                f"raise the envelope's cap: ask the user whether to cancel it (`{end}`), to leave it "
                                "outside the envelope, or to adopt it again once the envelope's jobs have ended.")
    return JobStatus(phase="needs_confirmation", reason="envelope_limit", envelope=envelope_info(app, e),
                     notice=f"Envelope {e['id']} does not admit job {native}: {exc}. {counted} An adoption cannot "
                            f"change the envelope's limits: ask the user whether to cancel it (`{end}`) or to leave "
                            "it outside the envelope.")


async def _adopt_existing(app: AppCtx, native: str, *, req: EnvelopeRequest, confirm_spend: bool) -> JobStatus:
    """submit_job(adopt=<id>): a job already submitted by hand (before the envelope, or out of the gate's sight) is
    brought under this session's envelope — ledgered, reserved at its full request (never below the queue's minimum
    charge), metered, ended by a stop's cancel. It carries no envelope deadline, so the deadline never cancels it
    (`_adopt_row`) — which is why a job with no time limit is refused (`_no_limit`): nothing would bound what it bills.
    It is never cancelled for not fitting: it already runs; the user is asked. A read the login channel did not run to
    its end, or that came back cut, is `busy` — never "the scheduler did not describe it" (review round 1, B4); one
    that met no Globus login is refused `no_login`; and once the session's endpoint changed under it nothing is
    written (`endpoint_changed`, C2)."""
    facility, endpoint = app.facility, app.state.endpoint_id   # the ones this adoption is for, to its end
    e, _orphan = find_envelope(app, None)
    if e is None:
        envs = [x for x in _ledger(app).envelopes(facility=facility_key(app), states=ENVELOPE_ADMITTING)
                if x.get("approved_by") == app.session_token
                and not is_block_budget(x)]
        e = envs[0] if envs else None
    if e is None:
        return _refused("adopt needs an open envelope of this session: submit_job a job first (its envelope)",
                        "envelope_needed")

    def busy(reason: str, why: str) -> JobStatus:   # not read just now: the same call again
        return JobStatus(phase="busy", reason=reason, envelope=envelope_info(app, e),
                         notice=f"Not adopted yet, and not refused: job {native} was not read ({why}). Call "
                                "submit_job(adopt=…) again with the same arguments.")

    def changed(exc: EndpointChanged | None) -> JobStatus:   # never "again" on another facility: its job X is not ours
        out = changed_job(exc or EndpointChanged(app, CALL_ENDPOINT.get()), done="adopted", call="submit_job(adopt=…)")
        out.envelope = envelope_info(app, e)
        return out

    try:
        reqs = await sched_channel._read_requests(app, [native])
    except Exception as exc:   # the endpoint first (round 2, item 6): a failure met on another one is not a verdict
        if isinstance(exc, EndpointChanged) or _rebound(app, facility, endpoint):
            return changed(exc if isinstance(exc, EndpointChanged) else call_changed(app))
        if isinstance(exc, LoginRefusal):   # no Globus login works: refused, how to sign in said
            return JobStatus(phase="refused", reason="no_login", envelope=envelope_info(app, e),
                             notice=login_refusal_words(None, str(exc), call="submit_job",
                                                        nothing="Refused, nothing was adopted:"))
        if isinstance(exc, LoginUnanswered):
            return busy("login_channel_busy", str(exc))
        if isinstance(exc, meter.Cut):
            return busy("meter_unread", str(exc))
        if isinstance(exc, JobRefusal):   # the channel answered why not: refused, in its own words
            return _refused(f"job {native}: {exc}"[:1000])
        raise
    if _rebound(app, facility, endpoint):
        return changed(call_changed(app))
    r = reqs.get(native)
    if r is None:
        return _refused(f"job {native}: the scheduler did not describe it (gone, or not the user's)")
    if r.walltime_s <= 0:
        return _no_limit(app, native)
    rate, unit = _request_rate(app, r)
    if (why := unit_mismatch(e, unit)) is not None:   # a yes cannot fix it: refused
        return JobStatus(phase="refused", reason="envelope_unit", envelope=envelope_info(app, e),
                         notice=f"Refused: job {native}: {why}. Nothing was adopted.")
    worst, _min_h = _worst(app, r, rate, unit)
    if not confirm_spend:
        return JobStatus(phase="needs_confirmation", reason="adopt", envelope=envelope_info(app, e),
                         notice=(f"Job {native} would be counted against envelope {e['id']} at its full request "
                                 f"(at most {fig_up(worst)} {unit}). Ask the user; on their yes call "
                                 "submit_job(adopt=…, confirm_spend=True)."))
    await tick(app, envelope_ids=[e["id"]], also_known={_base(native)})
    if _rebound(app, facility, endpoint):   # (a tick the endpoint changed under among them: `Tick.rebound`)
        return changed(call_changed(app))
    job_id = _new_id("job")
    try:
        worst = _adopt_row(app, e, job_id, native, r, session=app.session_token)
    except EnvelopeError as exc:   # adopt= never reads envelope.cap: no cap raise is named (decision 2026-12-06)
        return _adopt_refused(app, e, native, exc)
    row = _ledger(app).job(job_id) or {}
    return JobStatus(phase="queued", job=job_info(row), envelope=envelope_info(app, e),
                     notice=(f"job {native} adopted as {job_id} into envelope {e['id']} "
                             f"(at most {fig_up(worst)} {unit}). No envelope deadline is applied to it (it runs "
                             f"to its own walltime): hpc-bridge never cancels it on its own — stop_endpoint asks "
                             f"about it by name, and cancel('{job_id}', 'abort') ends it."))


# ---- the stop --------------------------------------------------------------------------------------------------------

def _facility_of(led: Ledger, j: dict[str, Any], cache: dict[str, str | None]) -> str | None:
    eid = str(j["envelope_id"])
    if eid not in cache:
        cache[eid] = (led.envelope(eid) or {}).get("facility")
    return cache[eid]


async def billing_jobs(app: AppCtx, *, reconcile: bool = True, fresh: bool = True,
                       blocks: bool = False) -> list[dict[str, Any]]:
    """Every Jobs-mode job of ours that can still bill — any session's, a dead server's included, an adopted one
    too — on ANY facility (review B6): this facility's read fresh by the meter when a login channel is bound (its open
    hand submits adopted first, with `reconcile`); every other's, the ledger's last view, bounded by its deadline and
    walltime only where the scheduler enforces the deadline. `fresh=False`: no meter read, this facility's jobs judged
    as every other's (a teardown: it reads once it has claimed its endpoint, whose login-node ops own the channel).
    Compute blocks are not here: the stop releases those — and their budget alone is no reason to read the scheduler,
    unless `blocks` (a stop's last read: what it released, and a block of this session's whose walltime had run out, is
    settled by what the accounting says it ran)."""
    led = _ledger(app)
    fac = facility_key(app)
    here = fresh and app.state.endpoint_id is not None and _can_reach(app)
    if here:
        if reconcile:
            await reconcile_pending(app, budget_s=30.0)
        ids = [e["id"] for e in led.envelopes(facility=fac)
               if any(j.get("source") != "pool_block" or (blocks and j.get("native_id"))
                      for j in led.jobs(envelope_id=e["id"], states=JOB_LIVE))
               or (blocks and _ran_out_unread(app, e))]
        if ids:
            await tick(app, envelope_ids=ids)
    now = sched_channel._now()
    cache: dict[str, str | None] = {}
    out = []
    work = live_work.read(app)
    live = work.jobs   # (a campaign's and a swarm's the stop asks about by their own kind; a block's it releases)
    # one last read running whose walltime has run out since bills nothing more (#368); nor does a block let go of a
    # walltime ago, read or not
    end_ran_out(led, [*live, *work.blocks], now)
    for j in live:
        if j.get("state") not in JOB_LIVE:
            continue
        if here and _facility_of(led, j, cache) == fac:
            out.append(j)
            continue
        # aged out by deadline + walltime only where the scheduler enforces the deadline (Slurm): a PBS job carries
        # none, and stays until a read shows it ended (review r2)
        dl = j.get("deadline")
        if (dl is None or not adapter_for(j.get("scheduler")).has_deadline
                or now < float(dl) + float(j.get("walltime_s") or 0.0)):
            out.append(j)
    return out


def _ran_out_unread(app: AppCtx, e: dict[str, Any]) -> bool:
    """Does budget `e` hold a block of this server's that its walltime bound alone ended, its bill yet to be read?"""
    return is_ours(app, e.get("approved_by")) and any(
        awaits_reading(j) and j.get("meter_source") == RAN_OUT
        for j in _ledger(app).jobs(envelope_id=e["id"], states=("ended",)))


def _room_left(info: EnvelopeInfo) -> str:
    """The room an envelope has left, as a figure. None where it holds more than its cap (a hand submit's jobs, a block
    the accounting has yet to charge), never a negative one."""
    return fig_down(max(info.remaining, 0.0))


def _jobs_words(app: AppCtx, rows: list[dict[str, Any]]) -> str:
    led = _ledger(app)
    fac = facility_key(app)
    cache: dict[str, str | None] = {}
    out = []
    for j in rows:
        info = job_info(j)
        where = _facility_of(led, j, cache)
        out.append(f"{id_words(j, 'not yet submitted')} ({j['id']}, {info.state}"
                   + (f", {info.reason}" if info.reason else "")
                   + (f", up to {fig_up(info.charged + info.committed)} {info.unit} held" if is_past(info) else
                      f", up to {fig_up(info.committed)} {info.unit} more") + f", envelope {j['envelope_id']}"
                   + (f", on {where}: connect_facility to it to cancel it" if where and where != fac else "")
                   + _adopted_words(j) + ")")
    return "; ".join(out)


def hand_words(results: list[tuple[dict[str, Any], HandResult]]) -> str:
    """What open hand submits leave unaccounted: jobs that appeared and are not adopted yet, commands still running."""
    parts = []
    for _h, res in results:
        if res.pending:
            parts.append("job(s) " + ", ".join(res.pending) + " appeared while your approved command ran (not yet "
                         "adopted: the next call that proceeds adopts them)")
        if res.running:
            parts.append("an approved hand-submit command is still running (the jobs it submits are adopted when it "
                         "ends)")
    return "; ".join(parts)


def session_block(app: AppCtx, eid: str | None) -> dict[str, Any]:
    """A refusal's block fields for endpoint `eid`, by the busy refusal's rule (calls._busy_block_refusal): the
    session's compute block, warm with its job while there is one (the branch's review round 2: refusals had said
    cold while it ran) — else a block that may still bill there (review round 3: an earlier server's, or one a re-bind
    left, had read cold): what a re-bind left up (`app.ssh_left`), a block a stop or switch left (`left_blocks`), or a
    block record not known to have ended — this session's or a gone server's, never another live session's (round 4:
    its block is its own). Cold when none is known."""
    rt = app.shapes.get("compute") if eid is not None and app.state.endpoint_id == eid else None
    if rt is not None:
        state, job = block_now(rt)
        return {"block_state": state, "block_job_id": job}
    job = _block_left(app, eid) if eid is not None else None
    return {"block_state": "warm" if job else "cold", "block_job_id": job}


def _block_left(app: AppCtx, eid: str) -> str | None:
    """The scheduler job of a block that may still bill on endpoint `eid` with no compute shape of this session there
    (`session_block`), or None. Of several records, the latest confirmed (then the highest request: the same pick
    whatever order they were written in)."""
    left = app.ssh_left.get(eid)
    if left is not None and left.up and left.job:
        return left.job
    now = time.monotonic()
    if lb := [b for b in app.left_blocks if b.endpoint_id == eid and b.kind == "block" and b.job
              and (b.ends_by is None or b.ends_by > now)]:
        return lb[-1].job
    led = ledger_session.ledger_if_it_opens(app)
    try:
        recs = [r for r in led.open_blocks(eid) if r.get("job") and earlier._whose(app, r) in ("mine", "earlier")
                ] if led is not None else []
    except Exception:  # noqa: BLE001 - a record that cannot be read names nothing here
        recs = []
    if not recs:
        return None
    return str(max(recs, key=lambda r: (float(r.get("confirmed_at") or 0.0), str(r.get("request") or "")))["job"])


def reachable(app: AppCtx) -> bool:
    """Whether a cancel can reach this facility's scheduler from here: the login channel of an endpoint hpc-bridge
    stood up. A facility endpoint has none, and nothing is bound with nothing bound."""
    return _can_reach(app)


def open_hands(app: AppCtx) -> int:
    """How many approved hand submits of this facility are still open (a command still running, or not read since),
    from the ledger alone — no read of the login node, no await. 0 with no ledger, or one that cannot be read."""
    led = ledger_session.ledger_if_it_opens(app)
    if led is None:
        return 0
    try:
        return len(led.hands(facility=facility_key(app)))
    except LedgerError:
        return 0


def cancellable(app: AppCtx, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The jobs of `rows` a cancel from here can reach: this facility's, while its login channel is bound."""
    if not _can_reach(app):
        return []
    led, fac = _ledger(app), facility_key(app)
    cache: dict[str, str | None] = {}
    return [j for j in rows if _facility_of(led, j, cache) == fac]


def user_cancel(rows: list[dict[str, Any]], sched: str = "slurm") -> str:
    """The user's own cancel of `rows` on the login node: `scancel 1 2` / `qdel 3.pbs` (by name for one not yet given
    its scheduler id) — each by its row's scheduler, else `sched`."""
    out = []
    for ad in (SLURM, PBS):
        mine = [j for j in rows if adapter_for(j.get("scheduler") or sched) is ad]
        ids = [str(j["native_id"]) for j in mine if j.get("native_id")]
        if ids:
            out.append(f"`{ad.end_command(' '.join(ids))}`")
        out += [f"`{_end_by_name(ad, 'hpcb-' + str(j['id']))}`" for j in mine if not j.get("native_id")]
    return " and ".join(out)


def _end_by_name(ad: SchedulerAdapter, name: str) -> str:
    """The user's own cancel of a job by its name (one not yet given its scheduler id)."""
    match ad.name:
        case "slurm":
            return f"scancel --name={name}"
        case "pbs":
            return f"qdel $(qselect -N {name})"
        case _:
            assert_never(ad.name)


def by_hand(job: str, sched: str) -> tuple[str, str]:
    """The user's own check, and cancel, of one of hpc-bridge's jobs on the login node: by the scheduler's id, or by
    its name (`hpcb-…`) where its id is not known."""
    ad = adapter_for(sched)
    if not job.startswith("hpcb-"):
        cancel, check, _ = _scheduler_cmds(sched)
        return check.format(job=job), cancel.format(job=job)
    match ad.name:
        case "slurm":
            check = f"squeue --name={job}"
        case "pbs":
            check = f"qstat $(qselect -N {job})"
        case _:
            assert_never(ad.name)
    return check, _end_by_name(ad, job)


def stop_question(app: AppCtx, rows: list[dict[str, Any]],
                  hands: list[tuple[dict[str, Any], HandResult]] | None = None, *,
                  op: Literal["stop", "teardown"] = "stop", open_hands: int = 0) -> EndpointStatus:
    """A stop or a teardown while Jobs-mode jobs of ours can still bill: ask first, change nothing. A teardown asks it
    too (the user's choice of 2026-12-06, option b): its cancel rides the endpoint it removes, so it ends them first.
    `hands`: the stop's read of the open hand submits; `open_hands`: the teardown's count of them, from the ledger
    (it reads nothing before it claims its endpoint) — what they submit is adopted and cancelled by jobs="cancel"."""
    unread = hand_words(hands or [])
    if open_hands:
        unread += (("; " if unread else "") + f"{open_hands} approved hand-submit command(s) not read since they ran: "
                   "the jobs they submit are not adopted yet (jobs=\"cancel\" adopts and cancels them)")
    what = (f"{len(rows)} Jobs-mode job(s) of ours can still bill — {_jobs_words(app, rows)}" if rows else "")
    what += ("; " if what and unread else "") + unread
    # the choice is offered for what a cancel from here reaches; the rest is named with how it ends (review round 2)
    here = cancellable(app, rows)
    beyond = [j for j in rows if j not in here]
    them = "them" if not beyond else " ".join(str(j.get("native_id") or j["id"]) for j in here) or "what it adopts"
    cannot = (f"Nothing here can cancel {', '.join(j['id'] for j in beyond)} ({_no_cancel_here(app, beyond)}): either "
              f"answer leaves {'it' if len(beyond) == 1 else 'them'} billing. " if beyond else "")
    ends = (f"stop_endpoint(jobs=\"cancel\") to cancel {them} and close their envelope (down only once nothing of ours "
            "can bill), or stop_endpoint(jobs=\"keep\") to release only the endpoint's blocks and leave them running "
            "under their envelope. Nothing was changed: nothing cancelled, released or adopted." if op == "stop" else
            f"teardown_endpoint(jobs=\"cancel\") to cancel {them} before the endpoint goes (a cancel rides this "
            "endpoint; down only once the scheduler lists none of them), or teardown_endpoint(jobs=\"keep\") to tear "
            "it down and leave them running under their envelope (ending one later needs connect_facility first). "
            "Nothing was changed: nothing cancelled, torn down or adopted.")
    st = EndpointStatus(
        status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
        jobs=[job_info(j) for j in rows],
        notice=f"{op}_endpoint needs the user's choice first: {what}. {cannot}Ask the user, then call {ends}")
    st._asks = ("jobs",)
    return st


@dataclass
class StopCancel:
    """What jobs="cancel" did (`cancel_for_stop`), job by job — the teardown tears down only once the cancel went to
    every job of ours this facility runs (stopping._teardown_cancel_jobs; the branch's review round 1: it had said "the
    cancel went before the endpoint did" when none went, and torn down anyway). `rows`: the jobs it was asked to end;
    `sent`: the ids the scheduler took the cancel for (or answered that the job had already ended); `failed`: id → why
    no cancel went to it (no channel here, the scheduler's refusal, the login call failing); `elsewhere`: another
    facility's, which no cancel from here reaches. Set by the teardown: `error`, the cancel or its read failing as a
    whole; `unconfirmed`, why the scheduler was not read again after it. `listed`: the base ids of its jobs the
    scheduler still listed as current right after the cancel (`Cancelled.listed`; None: that read failed, or none
    was made)."""
    rows: list[dict[str, Any]] = field(default_factory=list)
    sent: list[str] = field(default_factory=list)
    failed: dict[str, str] = field(default_factory=dict)
    elsewhere: list[str] = field(default_factory=list)
    error: str | None = None
    unconfirmed: str | None = None
    listed: set[str] | None = None

    @property
    def ids(self) -> str:
        """The job ids a cancel went to, space-separated (what `after_stop` reads the state of)."""
        return " ".join(self.sent)


NO_CHANNEL = "no login channel here reaches its scheduler (a facility endpoint's, or nothing bound)"


async def cancel_for_stop(app: AppCtx, rows: list[dict[str, Any]]) -> StopCancel:
    """jobs="cancel" — the user's choice: this facility's jobs of ours are cancelled, an adopted one too (a submit of
    unknown fate by its name; an admission in flight asked to give up) in ONE scheduler call; another facility's cannot
    be reached from here and stays listed, so the stop is not down while it bills. What went, and what did not and why,
    job by job (`StopCancel`): what became of each that went is read after it (`after_stop`), never from scancel's rc
    alone — it answers non-zero for a job that had already ended (`_BENIGN`). The same call reads which of them the
    scheduler still lists (`_listed_cmd`, as the cancel tool does; `StopCancel.listed`): one it lists no more has
    ended, once a reading after it does not say how (`unlisted_ended`). It never goes over an SSH connection: that
    ride is the cancel tool's alone."""
    led = _ledger(app)
    fac = facility_key(app)
    cache: dict[str, str | None] = {}
    mine = [j for j in rows if _facility_of(led, j, cache) == fac]
    out = StopCancel(rows=list(rows), elsewhere=[j["id"] for j in rows if j not in mine])
    for eid in {j["envelope_id"] for j in mine}:
        e = led.envelope(eid)
        if e is not None and e["state"] not in ("closed",):
            led.update_envelope(eid, state="draining", close_reason="stop_endpoint(jobs='cancel')")
    natives = [str(j["native_id"]) for j in mine if j.get("native_id")]
    unsent = [j for j in mine if not j.get("native_id")]
    for j in unsent:
        led.update_job(j["id"], cancel_requested=1)
    names = [j["id"] for j in unsent if j.get("state") == "submit_unknown"
             or (j.get("state") == "reserved" and j["id"] not in app.jobs_admitting)]
    if not _can_reach(app):
        out.failed = {j["id"]: NO_CHANNEL for j in mine if j.get("native_id") or j["id"] in names}
        return out
    # with the cancel tool's listing: a job the scheduler lists no more after it has ended (`unlisted_ended`) — on PBS
    # without job history a qdel'd job reads missing for ever, and the stop had said `draining` for ever
    said = await sched_channel._scancel(app, natives, names=names, listing=True) if natives or names else Cancelled()
    out.listed = said.listed
    for j in mine:
        native = str(j.get("native_id") or "")
        if not native:   # by its name (a submit of unknown fate), or an admission in flight that gives up
            if j["id"] in names and said.error:
                out.failed[j["id"]] = said.error
            continue
        why = said.failed.get(native) or (said.error if said.error else None)
        if not NATIVE_ID.fullmatch(native):
            out.failed[j["id"]] = f"its scheduler id {native!r} is not one a cancel can name"
        elif why is not None:   # an answer that its job had already ended is no failure (`_said_by_id`)
            out.failed[j["id"]] = why
        else:
            out.sent.append(j["id"])
    return out


def unlisted_ended(app: AppCtx, cancel: StopCancel | None, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """`rows` — what can still bill, read just now (`billing_jobs`: a reading after the cancel) — less the jobs the
    stop's or teardown's cancel went to that its own read listed no more (`StopCancel.listed`): those have ended,
    whatever the accounting says yet (`_end_unlisted`: `ended`, their hold kept). After the reading, as the cancel
    tool does it: one the accounting shows ended is said as it shows it (cancelled, done, failed)."""
    if cancel is None or cancel.listed is None:
        return rows
    sent = set(cancel.sent)
    _end_unlisted(_ledger(app), [j for j in rows if j["id"] in sent], cancel.listed)
    return [j for j in rows if j.get("state") in JOB_LIVE]


async def relist(app: AppCtx, cancel: StopCancel) -> None:
    """The cancel's listing read again (`_listed_cmd` alone: nothing is cancelled), for the jobs it went to, into
    `cancel.listed` — the teardown's wait loop reads it each pass, so a job still exiting at the cancel (listed then)
    is ended once the scheduler lists it no more (`unlisted_ended`): on a PBS server without job history such a job
    then reads `missing` for ever, and the teardown, which is one call, had gone with it never ended (review round 1,
    A1). A read that did not answer leaves `listed` None: nothing is ended on it."""
    sent = set(cancel.sent)
    ids = [str(j["native_id"]) for j in cancel.rows if j["id"] in sent and NATIVE_ID.fullmatch(str(j.get("native_id")))]
    if ids and _can_reach(app):
        cancel.listed = await listing(app, ids)


async def listing(app: AppCtx, ids: list[str]) -> set[str] | None:
    """Which of the scheduler jobs `ids` the scheduler lists (queued, running, or still leaving), read over the login
    shape. None: no answer, which says nothing of any of them."""
    cmd = f"{meter._bound()}set -f; {_listed_cmd(scheduler_of(app), ids)}echo HPCB_LIST_END"
    try:
        out = await sched_channel._login(app, cmd)
    except Exception:  # noqa: BLE001 - not read
        return None
    return _listed(_text(out)) if "HPCB_LIST_END" in _text(out) else None


def keep_for_stop(app: AppCtx, rows: list[dict[str, Any]]) -> None:
    """jobs="keep": the jobs run on; nothing more is admitted — an admission in flight gives up."""
    led = _ledger(app)
    for j in rows:
        if not j.get("native_id") and j.get("state") == "reserved":
            led.update_job(j["id"], cancel_requested=1)
    for eid in {j["envelope_id"] for j in rows}:
        e = led.envelope(eid)
        if e is not None and e["state"] in ENVELOPE_ADMITTING:
            led.update_envelope(eid, state="draining", close_reason="stop_endpoint(jobs='keep')")


async def after_stop(app: AppCtx, st: EndpointStatus, choice: str | None, cancel: StopCancel | None,
                     notes: list[str] | None = None, *, within: float) -> EndpointStatus:
    """The stop's answer, honest about our jobs, each that can still bill named by what became of it (the branch's
    review round 2: a stop had said "call stop_endpoint(jobs="cancel") again until it says down" of a job no cancel
    from here can reach, which no call ever ends). `cancel`: what jobs="cancel" did (`cancel_for_stop`). One the cancel
    went to and the scheduler still lists — draining, NOT confirmed stopped (`spend_stopped` null), and again until
    down; one the scheduler refused — named with why and the user's own scancel/qdel (`spend_stopped` false); one
    nothing here can cancel — any of this facility's on a facility endpoint — named with how it ends
    (`_no_cancel_here`: `spend_stopped` false, `draining` final: calling again does not end it). `keep` — kept, named
    with how to end them; `late` — not in the stop's question (they turned up after it, or its read of them failed):
    kept as `keep` keeps them, and said so — never "Nothing was changed" from a stop that has acted (the branch's
    review round 1, D7 again). Never down while one bills, or while an approved hand submit is unaccounted for.
    Another facility's jobs are not this stop's: named in `jobs_elsewhere` as still counted, they never keep it from
    `down` (`_said_elsewhere`, #368) — a job of this facility on a facility endpoint, which no cancel reaches either,
    still does. `notes`: what the adoptions said — never thrown away.

    `within`: how long the scheduler's accounting is waited for. Past it a confirmed release stays `down` where the
    ledger has nothing of ours here but the released endpoint's own blocks (`_blocks_alone`); else `unconfirmed`."""
    spend_view.write_clocks(app)   # the block just released: its row says so, and names its job, before the read
    unread: set[str] = set()       # the budgets whose blocks that read was to settle, when it did not come back
    try:   # always read again: a job admitted while the stop ran is one that can bill
        async with asyncio.timeout(within):
            still = await billing_jobs(app, blocks=True)
    except TimeoutError:
        blocks = _blocks_alone(app, st.endpoint_id)
        if st.status != "down" or call_changed(app) is not None or blocks is None:
            return unconfirmed(st, "what of ours can still bill was not read again after the release")
        unread = {str(j["envelope_id"]) for j in blocks if j.get("native_id") and j.get("released_at") is not None}
        still = await billing_jobs(app, fresh=False)   # no scheduler read: another facility's jobs, to be named
    still = unlisted_ended(app, cancel, still)   # one the cancel's own read listed no more has ended
    away = elsewhere(app, still)   # another facility's: named and counted, never this stop's to end or say (#368)
    still = [j for j in still if j not in away]
    # one still confirmed is a newer yes's, given during that read: its budget stays (one the release could not let go
    # of had its budget closed before the release)
    block = app.shapes.get(DEFAULT_SHAPE)
    close_admission(app, newer=block.block.reservation if block is not None and block.spend_confirmed else None)
    led = _ledger(app)
    ended_now = (st._released or "").split()   # the blocks' jobs this stop ended: one may have no figure yet
    unread |= {str(j["envelope_id"]) for j in led.jobs(states=("ended",))
               if awaits_reading(j) and str(j["native_id"]) in ended_now}
    unread |= {str(e["id"]) for e in led.envelopes(facility=facility_key(app)) if _ran_out_unread(app, e)}
    if unread:
        st.notice = (f"{st.notice or ''} The scheduler's figure for what the block billed was not read yet: "
                     f"{' or '.join(f'status({e!r})' for e in sorted(unread))} reads it"
                     + (", unless this PBS server keeps no job history: hpc-bridge's own estimate then stands."
                        if sched_of(app).may_keep_no_history else ".")).strip()
    if notes:
        st.notice = f"{st.notice or ''} {' '.join(notes)}".strip()
    try:
        open_hands = led.hands(facility=facility_key(app))
    except LedgerError:
        open_hands = []
    if open_hands:
        st.notice = (f"{st.notice or ''} Not every job of an approved hand submit is accounted for yet: "
                     f"{len(open_hands)} approved command(s) still running or not yet read — the jobs they submit are "
                     "adopted when they end; call stop_endpoint(jobs=\"cancel\") again after that.").strip()
        if st.status == "down":
            st.status = "draining"
            st.spend_stopped = None
    sent_ids = list(cancel.sent) if cancel is not None else []
    failed = cancel.failed if cancel is not None else {}
    sent = [r for r in (led.job(i) for i in sent_ids) if r is not None]
    done = [str(r["native_id"]) for r in sent if r.get("state") == "cancelled"]
    ended = [f"{r['native_id']} ({r.get('sched_state') or r.get('state')})" for r in sent
             if r.get("state") in ("done", "failed")]
    gone = [str(r["native_id"]) for r in sent if r.get("state") == "ended"]   # (`_end_unlisted`: how, not known)
    prefix = ((f"Jobs-mode job(s) cancelled: {' '.join(done)}. " if done else "")
              + (f"Already ended, not cancelled: {', '.join(ended)}. " if ended else "")
              + (f"Jobs-mode job(s) {UNLISTED_WORDS}: {' '.join(gone)}. " if gone else ""))
    if not still:
        if prefix:
            st.notice = f"{prefix}{st.notice or ''}".strip()
        return _said_elsewhere(app, st, away)
    st.jobs = [job_info(j) for j in still]
    if st.status == "down":
        st.status = "draining"
    here = cancellable(app, still)
    beyond = [j for j in still if j not in here]                       # no cancel from here reaches them
    refused = [j for j in here if j["id"] in failed]                   # the cancel went out, and was refused
    kept = [j for j in here if j["id"] not in failed and choice in ("keep", "late")]
    lag = [j for j in here if j not in refused and j not in kept]      # sent and still listed, or landed since
    words: list[str] = []
    if kept:
        envs = sorted({j["envelope_id"] for j in kept})
        lead = ("Kept running, as asked" if choice == "keep" else
                "Not ended: these Jobs-mode jobs of ours were not in this stop's question (they turned up after it, or "
                "its read of them failed), so it kept them running")
        words.append(f"{lead}: {_jobs_words(app, kept)} — they bill until they end or their envelope's deadline; end "
                     "them with " + ", ".join(f"cancel('{j['id']}', 'abort')" for j in kept)
                     + " or " + ", ".join(f"cancel('{x}', 'abort')" for x in envs)
                     + (" (or stop_endpoint(jobs=\"cancel\"))" if choice == "late" else "")
                     + ". Their envelope admits nothing more (status reads it).")
    if refused:
        theirs = user_cancel(refused, scheduler_of(app))
        words.append("The cancel did not go to these, which can still bill — "
                     + "; ".join(f"{id_words(j, 'not yet submitted')} ({j['id']}): {failed[j['id']][:200]}"
                                 for j in refused)
                     + (f" — the user can end them on the login node ({theirs})" if theirs else "")
                     + "; stop_endpoint(jobs=\"cancel\") again sends the cancel again.")
    if lag:
        words.append(f"Spend is NOT confirmed stopped: these can still bill — {_jobs_words(app, lag)} — call "
                     "stop_endpoint(jobs=\"cancel\") again until it says down.")
    if beyond:
        words.append(f"Nothing here can cancel these Jobs-mode jobs of ours, which can still bill — "
                     f"{_jobs_words(app, beyond)}: {_no_cancel_here(app, beyond)}. Calling stop_endpoint again does "
                     "not end them.")
    st.spend_stopped = False if (kept or refused or beyond) else None
    st.notice = f"{prefix}{st.notice or ''} {' '.join(words)}".strip()
    return _said_elsewhere(app, st, away)


def _blocks_alone(app: AppCtx, endpoint_id: str | None) -> list[dict[str, Any]] | None:
    """The live rows of `endpoint_id`'s compute blocks, when the ledger has nothing else of ours here that can still
    bill; None when it has: a job, a campaign's or a swarm's reservation, another endpoint's block, an approved hand
    submit still open. No scheduler is asked: a row is written before any submit."""
    led = _ledger(app)
    rows = led.jobs(states=JOB_LIVE)
    away = elsewhere(app, rows)
    of = {e["id"]: e.get("endpoint_id") for e in led.envelopes()}
    here = [j for j in rows if j not in away]
    alone = not led.hands(facility=facility_key(app)) and all(
        j.get("source") == "pool_block" and (j.get("endpoint_id") or of.get(j["envelope_id"])) == endpoint_id
        for j in here)
    return here if alone else None


def elsewhere(app: AppCtx, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The jobs of `rows` on another facility (or another route to it: each route has a key of its own) than the one
    bound (#368): their envelope's facility is another, and it
    was not made through the endpoint bound here (the same endpoint under another name is the same scheduler, as
    `_not_ours_here` has it). A job whose envelope cannot be read is never one: it stays the stop's own."""
    led, fac, eid = _ledger(app), facility_key(app), app.state.endpoint_id
    envs: dict[str, dict[str, Any]] = {}
    out = []
    for j in rows:
        e = envs.setdefault(str(j["envelope_id"]), led.envelope(str(j["envelope_id"])) or {})
        if e.get("facility") and e["facility"] != fac and not (eid and e.get("endpoint_id") == eid):
            out.append(j)
    return out


def _said_elsewhere(app: AppCtx, st: EndpointStatus, away: list[dict[str, Any]]) -> EndpointStatus:
    """A stop's answer with our Jobs-mode jobs on other facilities (`elsewhere`, #368): no stop here can end them, and
    their meter is read only through their own facility, so they had held every stop on any other facility from `down`
    for as long as they were listed. They are named in `jobs_elsewhere`, each with how it ends, as still counted; the
    stop's `status`, `spend_stopped` and `jobs` say what it found on its own facility — never that they stopped."""
    if not away:
        return st
    st.jobs_elsewhere = [job_info(j) for j in away]
    # a facility's other route has a key of its own (`anvil` / `anvil-personal`): "facility or route", each named
    led = _ledger(app)
    where = sorted({str((led.envelope(str(j["envelope_id"])) or {}).get("facility")) for j in away})
    st.notice = (f"{st.notice or ''} Elsewhere, not this stop's to end: {len(away)} Jobs-mode job(s) of ours on "
                 f"another facility or route ({', '.join(where)}) can still bill and are still counted — "
                 f"{_jobs_words(app, away)}: {_no_cancel_here(app, away)}. This answer's status and spend_stopped are "
                 f"for {facility_key(app)} alone; calling stop_endpoint again here does not end them.").strip()
    return st


def _no_cancel_here(app: AppCtx, rows: list[dict[str, Any]]) -> str:
    """How each of `rows` — jobs of ours no cancel from here reaches — is ended: another facility's through it (its
    cancel, after a connect_facility where the session is not connected to it), one on a facility endpoint (no login
    channel) by the user on its login node."""
    led, fac = _ledger(app), facility_key(app)
    cache: dict[str, str | None] = {}
    there = [j for j in rows if (_facility_of(led, j, cache) or fac) != fac]
    parts = []
    for where in sorted({str(_facility_of(led, j, cache)) for j in there}):
        mine = [j for j in there if _facility_of(led, j, cache) == where]
        first = "" if where in app.facility_manager.facilities else f"connect_facility to {where}, then "
        parts.append(first + " and ".join(f"cancel('{j['id']}', 'abort')" for j in mine))
    if (home := [j for j in rows if j not in there]) and (theirs := user_cancel(home, scheduler_of(app))):
        parts.append("no login channel here reaches their scheduler, so the user ends them on the login node — "
                     + theirs)
    return "; ".join(parts)


def stop_without_channel(app: AppCtx, rows: list[dict[str, Any]], choice: str) -> EndpointStatus:
    """A stop with no facility bound (nothing to release, no login channel) while ledger jobs can still bill. Nothing
    here can cancel them, so its question offered no choice about them (`cancellable`; the branch's review round 2):
    they are named with how they end. `choice`: the user's answer — "keep" drains their envelopes, as a stop that keeps
    them does — or "late", none (nothing is changed of them)."""
    if choice == "keep":
        keep_for_stop(app, rows)
    return EndpointStatus(
        status="draining", block_state="cold", endpoint_id=None, jobs=[job_info(j) for j in rows], spend_stopped=False,
        notice=(f"No endpoint is bound here, so nothing could be {'cancelled' if choice == 'cancel' else 'released'}: "
                f"{_jobs_words(app, rows)} can still bill. "
                + ("connect_facility to their facility, then stop_endpoint(jobs=\"cancel\") again."
                   if choice == "cancel" else "They keep running under their envelope and deadline; end them with "
                   + ", ".join(f"cancel('{j['id']}', 'abort')" for j in rows)
                   + " once connected (connect_facility to their facility first).")))


def unconfirmed(st: EndpointStatus, what: str) -> EndpointStatus:
    """The stop's deadline passed (review r3): never `down` — draining, saying what it could not confirm."""
    if st.status == "down":
        st.status = "draining"
    st.spend_stopped = None
    st.notice = (f"{st.notice or ''} The stop could not confirm, within its time budget, that nothing of ours bills: "
                 f"{what}. Spend is NOT confirmed stopped — call stop_endpoint again (status('env-…') reads the "
                 "envelope).").strip()
    return st


def cancel_cut_short(app: AppCtx, st: EndpointStatus, rows: list[dict[str, Any]]) -> EndpointStatus:
    """jobs="cancel" whose cancel did not finish within the stop's share of its budget (stopping._stop_endpoint_jobs):
    never `down` — `rows`, every job of ours that can still bill, each named with how it ends: one the cancel was for
    as not confirmed ended (the branch's review round 3), one no cancel from here reaches as `after_stop` names it
    (`_no_cancel_here`; round 4: those had gone unnamed)."""
    if st.status == "down":
        st.status = "draining"
    st.spend_stopped = False
    st.jobs = [job_info(j) for j in rows]
    here = cancellable(app, rows)
    beyond = [j for j in rows if j not in here]
    words = []
    if here:
        words.append(f"Not confirmed ended: the cancel of {_jobs_words(app, here)} did not finish in this stop's time, "
                     "so they can still bill — stop_endpoint(jobs=\"cancel\") again, or "
                     + ", ".join(f"cancel('{j['id']}', 'abort')" for j in here) + ", ends them.")
    if beyond:
        words.append(f"Nothing here can cancel these Jobs-mode jobs of ours, which can still bill — "
                     f"{_jobs_words(app, beyond)}: {_no_cancel_here(app, beyond)}. Calling stop_endpoint again does "
                     "not end them.")
    st.notice = f"{st.notice or ''} {' '.join(words)}".strip()
    return st


def ledger_unreadable(st: EndpointStatus, exc: BaseException) -> EndpointStatus:
    """The stop could not read the Jobs-mode ledger (review B8): the blocks were released as always, but jobs of ours
    may still bill — never `down`."""
    if st.status == "down":
        st.status = "draining"
        st.spend_stopped = None
    st.notice = (f"{st.notice or ''} The Jobs-mode ledger could not be read ({type(exc).__name__}: {exc}), so jobs "
                 "hpc-bridge submitted may still bill: spend is NOT confirmed stopped. Check the scheduler (squeue -u "
                 "$USER / qstat -u $USER) and end any job of ours with scancel / qdel.").strip()
    return st


def cancel_refused(app: AppCtx, c: StopCancel, *, eid: str | None) -> EndpointStatus:
    """teardown_endpoint(jobs="cancel") whose cancel did not go to every job of ours here — no channel reaches their
    scheduler, the scheduler refused, the login call or the read failed (`c`): NOTHING is torn down. The endpoint is
    the channel a cancel rides, and the user asked for them ended, not left billing with no way to end them from here
    (the branch's review round 1). Each job not cancelled is named with why, and how the user can end it; each the
    cancel went to is named as that, not yet confirmed gone — no read waits on this path, and one the scheduler said
    had already ended is not read again either (the branch's review round 3: "Cancelled first" had been said of them,
    and they were left out of `jobs`)."""
    led = _ledger(app)
    by_id = {j["id"]: j for j in c.rows}
    left = [by_id.get(i) or led.job(i) or {"id": i} for i in c.failed]
    went = [by_id.get(i) or led.job(i) or {"id": i} for i in c.sent if i not in c.failed]
    named = "; ".join(f"{id_words(j, 'not yet submitted')} ({j['id']}): {c.failed[j['id']][:200]}"
                      for j in left)
    if not named:
        named = f"what of ours can still bill was not read, or not cancelled ({c.error})"
    elif c.error and not any(c.error in w for w in c.failed.values()):
        named += f" ({c.error})"
    reach = _can_reach(app) and all(w != NO_CHANNEL for w in c.failed.values())
    theirs = user_cancel([j for j in left if j.get("id")], scheduler_of(app))
    again = ([f"cancel('{j['id']}', 'abort')" for j in left] + ['teardown_endpoint(jobs="cancel") again']
             if reach else [])
    return EndpointStatus(
        status="up", endpoint_id=eid, spend_stopped=False, **session_block(app, eid),
        jobs=[job_info(j) for j in left + went if j.get("envelope_id")],
        notice=("TEARDOWN NOT DONE — nothing was torn down: the cancel did not go to these Jobs-mode jobs of ours, "
                f"which can still bill — {named}. "
                + ("The cancel went to (not yet confirmed gone): "
                   + ", ".join(f"{j.get('native_id') or 'by its name'} ({j['id']})" for j in went) + ". "
                   if went else "")
                + ("The endpoint stays: it is the channel a cancel from here rides. " if reach else
                   "Nothing here can cancel them, and they were asked ended, not left billing. ")
                + "Ask the user, then: "
                + (f"{' or '.join(again)} once the scheduler answers; " if again else "")
                + (f"the user can end them on the login node ({theirs}); " if theirs else "")
                + "or teardown_endpoint(jobs=\"keep\") tears down and leaves them running under their envelope."))


def after_teardown(app: AppCtx, st: EndpointStatus, rows: list[dict[str, Any]], unread: str | None, *,
                   choice: str | None = None, cancel: StopCancel | None = None, no_cancel: str = "",
                   open_hands: int = 0, reach: bool = True, sched: str = "slurm") -> EndpointStatus:
    """A teardown's answer, honest about our Jobs-mode jobs (`rows`: what can still bill, read once it claimed its
    endpoint by stopping._teardown_jobs; `unread`: why they could not be read). `choice`, the user's jobs= answer:
    "cancel" sent ONE cancel of this facility's before the endpoint went (`cancel`: what it did, job by job —
    stopping._teardown_cancel_jobs; None: none was sent, `no_cancel` saying why), "keep" left them running. Each that
    can still bill is named (`jobs`) with how to end it; the answer is never `down` while one bills, nor when they could
    not be read, nor while an approved hand submit is still open (`open_hands`, counted before the claim: the jobs it
    submits are adopted by nothing now) — the stop's own rule (`after_stop`). `spend_stopped`: False for jobs known to
    bill on (kept, or never cancelled), None for a cancel the scheduler had not confirmed, or an open hand submit.
    `reach`, `sched`: whether a cancel could reach their scheduler before the teardown (a facility endpoint's cannot),
    and which scheduler it is — both read before the claim, which clears what says so."""
    sent = set(cancel.sent) if cancel is not None else set()
    done: list[str] = []
    gone: list[str] = []   # (`_end_unlisted`: listed no more after the cancel — how it ended, not known)
    if sent:
        try:
            led = _ledger(app)
            went = [r for r in (led.job(i) for i in sorted(sent)) if r is not None]
            done = [str(r["native_id"]) for r in went if r.get("state") == "cancelled"]
            gone = [str(r["native_id"]) for r in went if r.get("state") == "ended"]
        except LedgerError:
            done = gone = []
    # "before the endpoint went" only when it went (review round 2: said of a teardown the claim refused)
    when = " before the endpoint went" if st.status in ("down", "draining") else " first"
    prefix = ((f"Jobs-mode job(s) cancelled{when}: {' '.join(done)}. " if done else "")
              + (f"Jobs-mode job(s) {UNLISTED_WORDS}: {' '.join(gone)}. " if gone else ""))
    st = _open_hands_words(st, open_hands)
    if unread is not None:
        if st.status == "down":
            st.status = "draining"
        st.spend_stopped = None
        st.notice = (f"{prefix}{st.notice or ''} What Jobs-mode jobs of ours can still bill was not read ({unread}): "
                     "spend is NOT confirmed stopped. status() lists them; the scheduler (squeue -u $USER / qstat -u "
                     "$USER) shows any still running.").strip()
        return st
    if not rows:
        st.notice = f"{prefix}{st.notice or ''}".strip()
        if choice == "cancel" and cancel is None and no_cancel:
            st.notice += f" No cancel was sent: {no_cancel}."
        return st
    envs = sorted({j["envelope_id"] for j in rows})
    st.jobs = [job_info(j) for j in rows]
    if st.status == "down":
        st.status = "draining"
    lag = [j for j in rows if j["id"] in sent]          # a cancel went: the scheduler had not confirmed them gone
    never = [j for j in rows if j["id"] not in sent]    # no cancel went: kept, another facility's, or none was sent
    st.spend_stopped = False if never else None
    ends = ("End them with " + ", ".join(f"cancel('{j['id']}', 'abort')" for j in rows) + " or "
            + ", ".join(f"cancel('{x}', 'abort')" for x in envs) + ": a cancel goes through their facility's endpoint, "
            "so once it is torn down, connect_facility to the facility first.")
    if not reach and (theirs := user_cancel(rows, sched)):
        ends = ("No channel from here reaches their scheduler (a facility endpoint's): the user ends them on the "
                f"login node — {theirs}.")
    words = []
    if lag:
        words.append(f"Spend is NOT confirmed stopped: the cancel went to these before the endpoint went, and the "
                     f"scheduler had not confirmed them gone — {_jobs_words(app, lag)}"
                     + (f" ({cancel.unconfirmed})" if cancel is not None and cancel.unconfirmed else "") + ".")
    if never and choice == "cancel":
        words.append(f"No cancel was sent ({no_cancel}): these of ours can still bill — {_jobs_words(app, never)}."
                     if cancel is None else
                     f"These of ours were not cancelled and can still bill — {_jobs_words(app, never)}.")
    elif never:
        lead = ("Kept running, as asked: these Jobs-mode jobs of ours can still bill" if choice == "keep" else
                "This teardown did not end these Jobs-mode jobs of ours, which can still bill")
        words.append(f"{lead}: {_jobs_words(app, never)} — each until it ends or its envelope's deadline.")
    st.notice = f"{prefix}{st.notice or ''} {' '.join(words)}{_admitting(app, envs)} {ends}".strip()
    return st


def _open_hands_words(st: EndpointStatus, n: int) -> EndpointStatus:
    """A teardown with approved hand submits still open: the jobs they submit are adopted by nothing now (adoption
    reads the login node, which the teardown removed) — never `down`; the user's own read of the scheduler finds them
    (the branch's review round 1: a teardown had answered `down` with one open)."""
    if not n:
        return st
    if st.status == "down":
        st.status = "draining"
    if st.spend_stopped is not False:
        st.spend_stopped = None
    st.notice = (f"{st.notice or ''} {n} approved hand-submit command(s) were still open: the jobs they submit are "
                 "not adopted, and nothing here reads them now — spend is NOT confirmed stopped. The scheduler shows "
                 "any (squeue -u $USER / qstat -u $USER); end one with scancel / qdel.").strip()
    return st


def _admitting(app: AppCtx, envs: list[str]) -> str:
    """Which of these envelopes admit nothing more, and which still admit: a stop or a teardown closes only its own
    facility's (`close_admission`; the branch's review round 1: the words had said every one was closed)."""
    try:
        led = _ledger(app)
        still = [x for x in envs if ((led.envelope(x) or {}).get("state")) in ENVELOPE_ADMITTING]
    except LedgerError:
        return " Whether their envelopes still admit new jobs was not read: status() reads them."
    shut = [x for x in envs if x not in still]
    return ((f" Envelope{'s' if len(shut) > 1 else ''} {', '.join(shut)} admit{'' if len(shut) > 1 else 's'} nothing "
             "more." if shut else "")
            + (f" Envelope{'s' if len(still) > 1 else ''} {', '.join(still)} still admit{'' if len(still) > 1 else 's'}"
               " new jobs: this closes only the envelopes of the facility it tears down (cancel('"
               f"{still[0]}', 'drain') closes one)." if still else ""))
