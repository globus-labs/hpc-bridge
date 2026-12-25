"""The `--stewards` sweep: the runs level with hpc-bridge's stewards on, each route watched through them (vault
`Planned/Stewards.md`; what a sweep found: `Planned/Stewards - live sweep 2026-12.md`). Its first question — can
stewards become the default? — is answered (0.1.36); every runner sweep now has them on, as the product ships them.

With `--stewards` the runner sets HPC_BRIDGE_STEWARDS=1 for every hpc-bridge call it makes in-process (without it, the
product's default: on, unless `--no-stewards`), the way the product reads it: once, at server start
(`server.STEWARDS`; the runner's session, `HpcBridge.new_app`, reads `config.stewards`); the exchange's consent,
optional and asked apart from the login (`LoginFlow(exchange=True)`, Stewards.md §8, B), is what lets them be heard
(`run.globus_state`: each checked current by a real refresh). Each route that passes `runs` is then also watched
(`Witness`):

1. **The block's steward.** On an SSH route the block is a job of hpc-bridge's own, and the node program that runs its
   commands is its steward: nothing is placed beside it, and nothing more is read here. What the runs level itself saw
   judges it (`node`, runs.NodeRecord: its node reached the exchange, the stop ended its job, the scheduler's
   accounting has the end). On a facility route the block is Globus Compute's, with a steward beside its worker
   (`watch_block`, once the block ran its command): its placement as the ledger records it (`steward_box`: a mailbox,
   or why none — `small`, `unreachable`, `not_rendered`, `installing` …); where placed, its mailbox read until its
   `started` (its host), then until a `heartbeat`, then one live `status()`; and an egress probe from the block itself
   (`egress_cmd`: the exchange's address, directly, as the job's environment has it, and through the registry's
   `node_proxy`), so a steward never heard is judged against whether the node can reach the exchange at all.
2. **The end** (a facility route): the route's stop is recorded (`recording`: every `end()` a steward is sent, its
   answer and our clock), then the steward's rows read again (an `ending`?), and the scheduler's own record of the
   block's job read by its id (`end_cmd`: sacct's End, PBS's obittime) over the same facility's personal route, as its
   bill is (runs.reconcile_later). `end()` accepted and the scheduler's End within END_WINDOW_S of its answer is the
   end gone through the steward, confirmed.
3. **The job** (an SSH route only: Jobs mode is SSH-only): one tiny `submit_job` job (`JOB_COMMAND`, the route's runs
   block's `job`: one core, 3 minutes, at most 5), its terms checked against its own cap and booked in the month before
   the one yes (`runs.Billed.submit_job_yes`, behind its own approval), followed by `status` until it ends; its steward
   must report `started`, then its `exit` (rc 0), and the scheduler says COMPLETED. A job still listed when the runner
   is done with it (or interrupted) is cancelled through hpc-bridge, by its own id, shielded.

"No steward" is a first-class path: one the product says honestly (a `why_none` the facts bear out, or a steward
never heard on a node that cannot reach the exchange) is a pass (`verdicts`). Everything here is LOCAL: a sweep with
`--stewards` publishes nothing (the public allow-list knows no steward vocabulary); its results go to
`<root>/stewards/<sweep>.json` and its log. Nothing here bills on its own: the egress probe is a command on the block
already confirmed (`run_compute`, behind the block's approval), the job's yes is runs.py's.
"""
from __future__ import annotations

import asyncio
import calendar
import contextlib
import json
import math
import re
import shlex
import time
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlsplit

from live import connects, runs
from live.connects import NoAnswer, Target, _within
from live.manifest import JobConfig, RunsConfig

STARTED_WAIT_S = 420.0        # a facility block's steward: its home's first lay-down is minutes
HEARD_POLL_S = 10.0
HEARTBEAT_WAIT_S = 75.0       # a steward's heartbeat comes every 30 s
INSTALL_WAIT_S = 600.0        # the node program's install on an SSH route's facility home (a first venv build)
INSTALL_POLL_S = 10.0
END_WINDOW_S = 30.0           # the scheduler's End this close to the steward's `end()` answer: the cancel was its own
END_READ_WAIT_S = 300.0       # the End read polled this long for a job that has not left the queue
END_POLL_S = 30.0
JOB_COMMAND = "sleep 60; hostname"
JOB_POLL_S = 15.0
JOB_RUN_WAIT_S = 8 * 60.0     # the job, from when it is listed running to its end
JOB_CANCEL_WAIT_S = 120.0
CALL_S = 300.0
EGRESS_S = 10                 # each egress probe's curl, at most
TOTAL_MAX = 2.0               # the whole sweep's caps, summed per unit, at most (the maintainer, 2026-12-16)
_LOG_TAIL = 30
_JOB_ENDED = ("done", "failed", "cancelled")
_STILL = ("PENDING", "RUNNING", "COMPLETING", "CONFIGURING", "SUSPENDED", "REQUEUED", "RESIZING", "STAGE_OUT")


# ------------------------------------------------------------------------------------------- what the dry run says

@dataclass(frozen=True)
class Expect:
    """What the product should do with a route's block and job, read off the registry (the dry run's, and the verdict's
    yardstick), in the scheduler's MB as the product's footprint rule reads them (`stewards.footprint_ok`): the
    block's memory against a block's floor (stewards.BLOCK_MIN_MEM_MB: a job's 1000 MB beside the block's worker
    pool; an SSH route's block has neither, its node program being both: `node_program`), the job's against the
    1000 MB a job needs to carry its node's steward process (stewards.STEWARD_MIN_MEM_MB), the registry's
    `node_exchange` and whether it names a proxy. And what the stewards do to the block's bill: its
    memory without them (`block_default_mb`) and, where they raise it to the partition's block memory, the rate it
    bills at with and without (`block_rate`, the product's rate rule; `block_rate_same`: they agree)."""
    block_footprint: bool | None
    block_memory_mb: float | None
    job_carries: bool | None
    job_memory_mb: float | None
    node_exchange: str | None
    node_proxy: bool
    block_default_mb: float | None = None
    block_rate: str | None = None
    block_rate_same: bool | None = None
    node_program: bool = False


def _shape(entry: Any, partition: str | None) -> Any:
    from hpc_bridge import resources

    return resources.shape_of(getattr(getattr(entry, "defaults", None), "partitions", None), partition)


def _memory_mb(shape: Any, *, whole: bool | None, cores: int | None, memory_gb: float | None) -> float | None:
    """A node's memory in the scheduler's MB, as the footprint rule reads it (`stewards.node_memory_mb`'s rule): whole
    nodes, the partition's node; a memory stated, the MB it is asked as; else its cores' default, exactly. None: not
    known."""
    from hpc_bridge import resources

    if whole:
        node = getattr(shape, "memory_gb", None)
        return float(node) * 1024 if node else None
    if memory_gb:
        return float(resources.mem_mb(float(memory_gb)))
    mb = resources.default_memory_mb(int(cores or 1), shape)
    return float(mb) if mb is not None else None


def _block_memory(entry: Any, shape: Any, *, cores: int | None,
                  ssh: bool) -> tuple[float | None, float | None, str | None, bool | None]:
    """A slice block's memory in MB as the product asks it with stewards on, and without; and, where the two differ,
    the rate each bills at (`resources.rate_of`) and whether they agree. With stewards on, a block that states no
    memory asks its partition's block memory (`resources.with_block_memory`: Delta's and Expanse's 2000 MB on one
    core; a facility template's in whole GB) — only where that rule shows the rate the same, so a steward never moves
    the bill. (with, without, the rate, the same)."""
    from hpc_bridge import resources

    n = int(cores or 1)
    without = _memory_mb(shape, whole=False, cores=n, memory_gb=None)
    if shape is None or not shape.block_memory_mb:
        return without, without, None, None
    scheduler = getattr(getattr(entry, "compute", None), "scheduler", None) or "slurm"
    size = resources.effective({resources.CORES: n, resources.WHOLE: False}, shape, channel="ssh",
                               scheduler=scheduler)
    raised = resources.with_block_memory(size, shape, scheduler, whole=not ssh)
    if raised is size or not raised.send_mem:
        return without, without, None, None
    before, after = resources.rate_of(size, shape, scheduler), resources.rate_of(raised, shape, scheduler)
    same = (before is not None and after is not None and before[1] == after[1]
            and math.isclose(before[0], after[0], abs_tol=1e-9))
    rate = (f"{after[0]:g} {after[1]} an hour" if same and after is not None else
            f"{before[0] if before else '?'} → {after[0] if after else '?'} an hour")
    return float(resources.mem_mb(float(raised.send_mem))), without, rate, same


def expect(entry: Any, cfg: RunsConfig, partition: str | None, *, ssh: bool) -> Expect:
    """`Expect` for one route (`entry`: the registry route's entry, as the runner connects it)."""
    from hpc_bridge import stewards

    shape = _shape(entry, partition)
    whole = cfg.whole_node if cfg.whole_node is not None else (getattr(shape, "kind", None) == "whole_node" or None)
    rate: str | None = None
    same: bool | None = None
    if whole:
        bmem = bdef = _memory_mb(shape, whole=True, cores=cfg.cores, memory_gb=None)
    else:
        bmem, bdef, rate, same = _block_memory(entry, shape, cores=cfg.cores, ssh=ssh)
    block = True if whole or ssh else (None if bmem is None else bmem >= stewards.floor_mb(block=True))
    job = cfg.the_job()
    jshape = _shape(entry, job.partition or partition)
    jwhole = getattr(jshape, "kind", None) == "whole_node" or None
    jmem = _memory_mb(jshape, whole=jwhole, cores=job.cores, memory_gb=job.memory_gb) if ssh else None
    carries = (True if jwhole else (None if jmem is None else jmem >= stewards.STEWARD_MIN_MEM_MB)) if ssh else None
    compute = getattr(entry, "compute", None)
    return Expect(block, bmem, carries, jmem, getattr(compute, "node_exchange", None),
                  bool(getattr(compute, "node_proxy", None)), bdef, rate, same, ssh)


def bill_words(e: Expect) -> str:
    """The dry run's line of what the stewards do to the block's bill: nothing, but for the block memory a one-core
    block asks where the product's rule shows its rate the same (`_block_memory`). A job is asked as it would be
    without them: a steward never changes a job's request."""
    if e.block_rate is not None:
        if e.block_rate_same:
            return (f"block memory {e.block_default_mb:g} → {e.block_memory_mb:g} MB with stewards (the partition's "
                    f"block memory), at the same rate, {e.block_rate}: the bill unchanged")
        return (f"block memory {e.block_default_mb:g} → {e.block_memory_mb:g} MB with stewards, and the rate MOVES "
                f"({e.block_rate}): look before running")
    if e.block_memory_mb is None:
        return "no memory added by the stewards (the block's memory not known): the bill as without them"
    return f"no memory added by the stewards (the block holds {e.block_memory_mb:g} MB): the bill as without them"


def expect_words(e: Expect, *, ssh: bool) -> str:
    """The dry run's line of what the product should do (`ssh`: the job's part too)."""
    from hpc_bridge import stewards

    if e.node_program:
        block = "its own node program (the block is a job of hpc-bridge's own)"
    elif e.block_footprint is False:
        block = (f"none expected (`small`: {e.block_memory_mb:g} MB a node, under a block's "
                 f"{stewards.BLOCK_MIN_MEM_MB} MB)")
    elif e.block_footprint is None:
        block = "`small` likely (the partition's memory a core is not in the registry)"
    else:
        block = "one expected"
    reach = {"none": "`unreachable` (the registry says its compute nodes cannot reach the exchange)",
             "direct": "direct", "proxy": "through the facility's proxy"}.get(e.node_exchange or "",
                                                                            "not known: tried "
                                                                            + ("through the registry's proxy"
                                                                               if e.node_proxy else "directly"))
    out = f"block steward: {block}; the exchange: {reach}"
    if ssh:
        if e.job_carries is False:
            out += (f"; the job's steward: an agent with no process to carry it ({e.job_memory_mb:g} MB, under "
                    f"{stewards.STEWARD_MIN_MEM_MB} MB): it will not be heard")
        elif e.job_carries is None:
            out += "; the job's steward: its memory is not known (unknown counts as small): it may not be heard"
        else:
            out += "; the job's steward: one expected"
    return out


def estimate(entry: Any, unit: str, *, partition: str | None, nodes: int | None, cores: int | None,
             gpus: int | None, whole: bool | None, walltime: str) -> float | None:
    """A block's or a job's cost in `unit`, estimated from the registry's partition (the dry run's; the runner's
    budget check reads hpc-bridge's own terms when it runs): node-hours its nodes × hours; SU its cores × hours × the
    partition's CPU weight (one SU a core-hour where the registry converts billing to SU: Expanse); GPU-hours its GPUs
    × hours × one GPU's weight over the registry's billing per GPU-hour (Delta), else one — the hours its walltime and
    the 3 min a facility may bill past it (resources.billed_hours), as the terms count them. None when not known."""
    from hpc_bridge import resources as res

    secs = runs._secs(walltime)
    if secs is None:
        return None
    h, n = res.billed_hours(secs), nodes or 1
    shape = _shape(entry, partition)
    whole = whole if whole is not None else getattr(shape, "kind", None) == "whole_node"
    units = getattr(getattr(entry, "defaults", None), "allocation_units", None)
    billing = dict(getattr(shape, "billing", None) or {})
    if unit == "node-hours":
        return n * h
    if unit == "SU":
        c = (getattr(shape, "cores", None) if whole else cores) or (None if whole else 1)
        if c is None:
            return None
        weight = 1.0 if units is not None else float(billing.get("cpu") or 1.0)
        return n * c * h * weight
    if unit == "GPU-hours":
        g = (getattr(shape, "gpus", None) if whole else gpus) or 0
        if not g:
            return None
        per = float(billing["gpu"]) / float(units.billing_per_unit) if units is not None and billing.get("gpu") else 1.0
        return n * g * h * per
    return None


@dataclass(frozen=True)
class Planned:
    """One route's billed parts in a stewards sweep (the dry run's table and the sweep's guard): its block, and on an
    SSH route its job, each with its cap and an estimate."""
    label: str
    unit: str
    block_cap: float
    block_estimate: float | None
    job_cap: float | None
    job_estimate: float | None
    expect: Expect
    ssh: bool


def totals(rows: Sequence[Planned]) -> dict[str, tuple[float, float]]:
    """Per unit (never across units): (the caps summed — the most the sweep can bill, each block and job refused over
    its cap — and the estimates summed, a cap standing in where an estimate is not known)."""
    out: dict[str, tuple[float, float]] = {}
    for r in rows:
        caps, est = out.get(r.unit, (0.0, 0.0))
        caps += r.block_cap + (r.job_cap or 0.0)
        est += (r.block_estimate if r.block_estimate is not None else r.block_cap) + (
            (r.job_estimate if r.job_estimate is not None else r.job_cap or 0.0) if r.ssh else 0.0)
        out[r.unit] = (caps, est)
    return out


def over_total(rows: Sequence[Planned], most: float = TOTAL_MAX) -> list[str]:
    """Each unit whose caps sum past `most`: the sweep stops and says the estimate instead of running."""
    return [f"{caps:g} {unit} (estimate {est:.3g})" for unit, (caps, est) in totals(rows).items() if caps > most + 1e-9]


# ------------------------------------------------------------------------------------------- the commands it reads

def egress_cmd(url: str, proxy: str | None) -> str:
    """The block's egress probe (run on the compute block, already confirmed): the exchange's address with no proxy
    (`direct`), as the job's own environment has it where that sets a proxy (`as_is`), and through the registry's
    `node_proxy` where it names one (`proxy`, the steward's own path then) — each one curl, EGRESS_S at most. Its
    marks only; never the proxy's value (the environment's is said set or not)."""
    u = shlex.quote(url)
    drop = "env -u https_proxy -u HTTPS_PROXY -u http_proxy -u HTTP_PROXY -u all_proxy -u ALL_PROXY"
    curl = f"curl -sS -o /dev/null --max-time {EGRESS_S} -w"
    parts = [
        'if [ -n "${https_proxy:-}${HTTPS_PROXY:-}${all_proxy:-}${ALL_PROXY:-}" ]; then echo HPCB_EGRESS_ENV=set; '
        "else echo HPCB_EGRESS_ENV=unset; fi",
        f"{drop} {curl} 'HPCB_EGRESS_DIRECT_HTTP=%{{http_code}}\\n' {u} 2>/dev/null; echo \"HPCB_EGRESS_DIRECT_RC=$?\"",
        'if [ -n "${https_proxy:-}${HTTPS_PROXY:-}${all_proxy:-}${ALL_PROXY:-}" ]; then '
        f"{curl} 'HPCB_EGRESS_AS_IS_HTTP=%{{http_code}}\\n' {u} 2>/dev/null; echo \"HPCB_EGRESS_AS_IS_RC=$?\"; fi",
    ]
    if proxy:
        parts.append(f"{drop} {curl} 'HPCB_EGRESS_PROXY_HTTP=%{{http_code}}\\n' --proxy {shlex.quote(proxy)} {u} "
                     "2>/dev/null; echo \"HPCB_EGRESS_PROXY_RC=$?\"")
    return "; ".join(parts)


def parse_egress(stdout: str) -> dict[str, Any]:
    """`egress_cmd`'s marks: each path's curl exit code and HTTP status (any status is a reach: the exchange answered),
    whether the environment sets a proxy, and `reaches` — the steward's own path (the registry's proxy where named,
    else the environment's where set, else direct) — and `direct`, the facility's own egress: True, False, or None when
    not read."""
    marks = dict(re.findall(r"^HPCB_EGRESS_([A-Z_]+)=(\S*)\s*$", stdout or "", re.MULTILINE))
    out: dict[str, Any] = {"env_proxy": {"set": True, "unset": False}.get(marks.get("ENV", ""))}
    for path in ("DIRECT", "AS_IS", "PROXY"):
        rc = marks.get(f"{path}_RC")
        if rc is not None and rc.isdigit():
            out[path.lower()] = {"rc": int(rc), "http": marks.get(f"{path}_HTTP")}
    ok: dict[str, bool] = {p: out[p]["rc"] == 0 for p in ("direct", "as_is", "proxy") if p in out}
    steward_path = "proxy" if "proxy" in ok else "as_is" if "as_is" in ok else "direct"
    out["path"] = steward_path
    out["reaches"] = ok.get(steward_path)
    out["direct_ok"] = ok.get("direct")
    return out


def end_cmd(scheduler: str | None, job: Any) -> str:
    """The login-shape command that reads the scheduler's record of ONE job's end, by its id: Slurm's State, ExitCode
    and End (epoch seconds), PBS's job_state, Exit_status and obittime (UTC)."""
    j = shlex.quote(runs._job(job))
    if scheduler == "slurm":
        return (f'env TZ=UTC0 SLURM_TIME_FORMAT=%s sacct -X -n -P -j {j} -o JobID,State,ExitCode,End 2>&1; '
                'echo "HPCB_END_RC=$?"')
    if scheduler == "pbs":
        return f'env TZ=UTC0 qstat -x -f -F json {j} 2>/dev/null; echo "HPCB_END_RC=$?"'
    raise ValueError(f"no end read for scheduler {scheduler!r}")


def parse_end(scheduler: str | None, job: str, stdout: str) -> dict[str, Any]:
    """`end_cmd`'s answer: {read, left (the job has left the queue), state, exit, end (epoch seconds or None)}."""
    from hpc_bridge import meter

    m = re.search(r"HPCB_END_RC=(\d+)", stdout or "")
    none: dict[str, Any] = {"read": False, "left": False, "state": None, "exit": None, "end": None}
    if m is None or (m.group(1) != "0" and scheduler == "slurm"):
        return none
    base = meter.base_id(job)
    if scheduler == "pbs":
        text = stdout or ""
        try:
            data = json.loads(text[text.find("{"): text.rfind("}") + 1])
        except ValueError:
            return none
        rec = next((v for k, v in (data.get("Jobs") or {}).items() if meter.base_id(k) == base), None)
        if not isinstance(rec, dict):
            return {**none, "read": True}
        end = None
        with contextlib.suppress(TypeError, ValueError):
            end = float(calendar.timegm(time.strptime(str(rec.get("obittime")), "%a %b %d %H:%M:%S %Y")))
        state = str(rec.get("job_state") or "") or None
        return {"read": True, "left": state == "F", "state": state, "exit": rec.get("Exit_status"), "end": end}
    for line in (stdout or "").splitlines():
        cols = line.strip().split("|")
        if len(cols) >= 4 and cols[0] == base:
            state = (cols[1].split() or [""])[0] or None
            end = float(cols[3]) if cols[3].strip().isdigit() else None
            return {"read": True, "left": state is not None and state not in _STILL, "state": state,
                    "exit": cols[2] or None, "end": end}
    return {**none, "read": True}


# a facility block's own view of its steward (no login node there): its job directory, its log, the install's log
ON_BLOCK_LOG_CMD = ('d="$HOME/.hpc-bridge/counterpart"; j="$d/jobs/${SLURM_JOB_ID:-}${PBS_JOBID:-}"; '
                    f'ls -la "$j" 2>&1 | tail -n 8; tail -n {_LOG_TAIL} "$j/steward.log" 2>&1; '
                    'tail -n 10 "$d/install.log" 2>&1; true')


# ------------------------------------------------------------------------------------------- hpc-bridge's side

class EndRecorder:
    """The app's exchange client as it is, with each steward `end()` call kept as it went — its answer (or the error's
    class) and our clock when it came (as agentic/steward_live_check.py's). Set for the stop's call only."""

    def __init__(self, inner: Any, log: list[dict[str, Any]]) -> None:
        self._inner, self._log = inner, log

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def call(self, counterpart: str, action: str, args: dict[str, Any], *, timeout: float) -> Any:
        try:
            got = self._inner.call(counterpart, action, args, timeout=timeout)
            if asyncio.iscoroutine(got):
                got = await got
        except BaseException as exc:
            if action == "end":
                self._log.append({"agent": counterpart, "error": type(exc).__name__, "at": time.time()})
            raise
        if action == "end":
            self._log.append({"agent": counterpart, "answer": got, "at": time.time()})
        return got


class StewardApi(runs.Billed):
    """runs.Billed with what a stewards sweep reads of hpc-bridge's stewards (none of it bills): the node program's
    install, a facility block's steward record, its mailbox read and its `status()`, the stop's `end()` calls
    recorded, a job's status and cancel by its own id."""

    async def install(self, app: Any, deadline: float) -> str | None:
        from hpc_bridge import stewards

        return await stewards._install(app, deadline)

    def block_ref(self, app: Any) -> tuple[str | None, bool]:
        """A facility block's steward record (`<endpoint>/cfg:<hash>`) and whether its config carries the steward key;
        read while the block is up (a facility stop drops the shape)."""
        from hpc_bridge import stewards

        rt = getattr(app, "shapes", {}).get("compute")
        uec = dict(getattr(rt, "user_endpoint_config", None) or {})
        eid = getattr(getattr(app, "state", None), "endpoint_id", None)
        return stewards.facility_ref(app, eid, uec) if eid else None, stewards.KEY in uec

    def box(self, app: Any, kind: str, ref: str) -> dict[str, Any] | None:
        from hpc_bridge import ledger_session

        return ledger_session.ledger_of(app).steward_box(kind, ref)

    def rows(self, app: Any, kind: str, ref: str) -> list[dict[str, Any]]:
        from hpc_bridge import ledger_session

        return [dict(r) for r in ledger_session.ledger_of(app).stewards_of(kind, ref)]

    async def read(self, app: Any, kind: str, ref: str) -> Any:
        from hpc_bridge import stewards

        return await stewards.read(app, kind, ref, budget_s=stewards.READ_S)

    async def ask(self, app: Any, kind: str, ref: str) -> dict[str, Any]:
        from hpc_bridge import stewards

        return {agent: {"answer": answer, "at": at} for agent, (answer, at) in
                (await stewards.ask(app, kind, ref)).items()}

    @contextlib.contextmanager
    def recording(self, app: Any, log: list[dict[str, Any]]) -> Iterator[None]:
        from hpc_bridge import exchange

        inner = exchange.exchange_of(app)
        app.exchange = EndRecorder(inner, log)
        try:
            yield
        finally:
            app.exchange = inner

    async def job_status(self, app: Any, job_id: str) -> Any:
        from hpc_bridge import core

        return await core._status(app, job_id)

    async def cancel_job(self, app: Any, job_id: str) -> Any:
        from hpc_bridge import core

        return await core._cancel(app, job_id, "abort")

    async def close_ended(self, app: Any) -> None:
        from hpc_bridge import stewards

        await stewards.close_ended(app, budget_s=10.0)

    def written(self, app: Any) -> tuple[float, float | None] | None:
        """This process's last write of the bound facility home's credential (stewards.Local.written: when, its
        expiry) — a placement's, or a rotation's: the rotation check counts a rewrite only where it was this
        process's."""
        from hpc_bridge import stewards

        eid = getattr(getattr(app, "state", None), "endpoint_id", None)
        return stewards.local(app).written.get(eid) if eid else None


def origin(url: str) -> str:
    """The exchange's address as the probe asks it: its scheme and host (any answer is a reach)."""
    u = urlsplit(url)
    return f"{u.scheme}://{u.netloc}/" if u.scheme and u.netloc else url


async def ask_egress(api: Any, app: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    """The egress probe, run on the block already confirmed (`run_compute`): what it says, and the answer as said."""
    proxy = api.node_proxy(app)
    sh = await _within(api.run_compute(app, egress_cmd(origin(api.exchange_url(app)), proxy)),
                       time.monotonic() + CALL_S)
    found = parse_egress(sh.stdout or "") if sh.phase == "complete" else {"reaches": None, "direct_ok": None}
    return {**found, "proxy_named": bool(proxy)}, connects._said(sh)


# ------------------------------------------------------------------------------------------- one route, watched

def _host(row: Mapping[str, Any]) -> str | None:
    h = row.get("host")
    return str(h) if h else None


def _heartbeats(row: Mapping[str, Any]) -> int:
    """A steward's heartbeats read, from its seq: `started` is 1, every later event one more; an `exit` or `ending`
    is not a heartbeat."""
    seq = int(row.get("last_seq") or 0)
    return max(0, seq - 1 - (1 if row.get("state") in ("exited", "ending") else 0))


def _newest(rows: Sequence[Mapping[str, Any]]) -> Mapping[str, Any] | None:
    heard = [r for r in rows if r.get("started_at") is not None]
    return max(heard, key=lambda r: float(r.get("started_at") or 0)) if heard else None


@dataclass
class Witness:
    """One route's steward evidence in a stewards sweep (the module doc). Every step catches its own errors (kept in
    `errors`): the runs level's own result is never changed by what a steward did or did not do. A Ctrl-C passes
    through, after the job (if one was submitted) is cancelled by its id."""
    t: Target
    ask: runs.Ask
    expect: Expect | None = None
    install: dict[str, Any] = field(default_factory=dict)
    block: dict[str, Any] = field(default_factory=dict)
    egress: dict[str, Any] = field(default_factory=dict)
    job: dict[str, Any] | None = None
    errors: list[str] = field(default_factory=list)
    raw: dict[str, Any] = field(default_factory=dict)
    ends: list[dict[str, Any]] = field(default_factory=list)
    ref: str | None = None
    node: dict[str, Any] | None = None   # an SSH route's: the runs level's own (`Outcome.node`), set at its end

    @property
    def ssh(self) -> bool:
        return self.t.kind != "facility"

    def _err(self, where: str, exc: BaseException) -> None:
        self.errors.append(f"{where}: {type(exc).__name__}: {connects._short(exc, 200)}")

    # -- 0. the install, before the block (SSH): a first venv build is minutes, a placement waits 30 s

    async def prepare(self, api: Any, app: Any, sleep: Callable[[float], Awaitable[Any]],
                      clock: Callable[[], float], out: Callable[[str], None]) -> None:
        """The node program's install on the facility home, waited for before the block is asked (as every placement
        runs it, but with time to finish): how long it took is the evidence a first block there would have met
        (`installing`: no steward)."""
        if not self.ssh:
            return
        t0 = clock()
        why: str | None = "installing"
        try:
            while True:
                why = await _within(api.install(app, time.monotonic() + 30), time.monotonic() + CALL_S)
                if why != "installing" or clock() - t0 > INSTALL_WAIT_S:
                    break
                await sleep(INSTALL_POLL_S)
        except NoAnswer:
            why = "no answer"
        except (asyncio.CancelledError, KeyboardInterrupt):
            raise
        except Exception as exc:  # noqa: BLE001 - kept: the block's own placement says what it meets
            self._err("install", exc)
            why = "error"
        self.install = {"ready": why is None, "why": why, "took_s": round(clock() - t0, 1)}
        out(f"{self.t.facility} ({self.t.route}): the node program on the facility home: "
            + ("in place" if why is None else f"not ready ({why})") + f" after {self.install['took_s']:g} s")

    # -- 1. a facility block's steward, once the block ran its command

    async def watch_block(self, api: Any, app: Any, sleep: Callable[[float], Awaitable[Any]],
                          clock: Callable[[], float], out: Callable[[str], None]) -> None:
        """Its placement, the egress probe, then (placed) its `started`, a heartbeat and a live `status()`. Nothing on
        an SSH route: its block's node program is its steward, and the runs level reads it (runs.NodeRecord)."""
        if self.ssh:
            return
        try:
            await self._watch_block(api, app, sleep, clock, out)
        except (asyncio.CancelledError, KeyboardInterrupt):
            raise
        except Exception as exc:  # noqa: BLE001 - kept; the route goes on to its release
            self._err("block", exc)

    async def _watch_block(self, api: Any, app: Any, sleep: Callable[[float], Awaitable[Any]],
                           clock: Callable[[], float], out: Callable[[str], None]) -> None:
        t0 = clock()
        ref, key = api.block_ref(app)
        self.ref = ref
        box = (api.box(app, "block", ref) if ref else None) or {}
        b = self.block
        b.update(ref=ref, key=key, mailbox=bool(box.get("mailbox")), why_none=box.get("why_none"),
                 recorded=bool(box))
        if not (ref and box.get("mailbox")):
            await self._egress(api, app)
            out(f"{self.t.facility} ({self.t.route}): the block's steward: none placed "
                f"({box.get('why_none') or 'no record of one'}); the exchange from the node: {_reach(self.egress)}")
            return
        # reads only until it is heard: a command of ours would hold its lay-down (sent only at an idle moment) back;
        # within the block's walltime, less a margin for the stop
        walltime = runs._secs(self.ask.cfg.walltime) or 300
        until = t0 + min(STARTED_WAIT_S, max(60.0, walltime - 90.0))
        heard: Mapping[str, Any] | None = None
        while True:
            await _within(api.read(app, "block", ref), time.monotonic() + CALL_S)
            heard = _newest(api.rows(app, "block", ref))
            if heard is not None or clock() >= until:
                break
            await sleep(HEARD_POLL_S)
        if heard is None:
            b.update(heard=False, waited_s=round(clock() - t0, 1))
            await self._egress(api, app)
            await self._why_silent(api, app)
            out(f"{self.t.facility} ({self.t.route}): the block's steward: placed, NOT heard within "
                f"{b['waited_s']:g} s; the exchange from the node: {_reach(self.egress)}")
            return
        b.update(heard=True, host=_host(heard), started_after_s=round(clock() - t0, 1))
        hb_until = clock() + HEARTBEAT_WAIT_S
        while _heartbeats(heard) < 1 and clock() < hb_until:
            await sleep(HEARD_POLL_S)
            await _within(api.read(app, "block", ref), time.monotonic() + CALL_S)
            heard = _newest(api.rows(app, "block", ref)) or heard
        b["heartbeats"] = _heartbeats(heard)
        answers = await _within(api.ask(app, "block", ref), time.monotonic() + CALL_S)
        got = answers.get(str(heard.get("agent"))) or (next(iter(answers.values())) if answers else None)
        ans = got.get("answer") if isinstance(got, dict) else None
        b["status_host"] = ans.get("host") if isinstance(ans, dict) else None
        b["status_answered"] = isinstance(ans, dict)
        await self._egress(api, app)
        self.raw["block_rows"] = api.rows(app, "block", ref)
        out(f"{self.t.facility} ({self.t.route}): the block's steward: started on {b['host']} "
            f"(+{b['started_after_s']:g} s), {b['heartbeats']} heartbeat(s), status() "
            + ("answered" if b["status_answered"] else "not answered"))

    async def _egress(self, api: Any, app: Any) -> None:
        self.egress, self.raw["egress"] = await ask_egress(api, app)

    async def _why_silent(self, api: Any, app: Any) -> None:
        """A steward placed and never heard: its log's tail and the install's (local evidence), read from the block
        itself (a facility route has no login node)."""
        sh = await _within(api.run_compute(app, ON_BLOCK_LOG_CMD), time.monotonic() + CALL_S)
        self.raw["steward_log"] = connects._said(sh)

    # -- 2. the end: the stop recorded, the rows read again, the scheduler's End

    def recording(self, api: Any, app: Any) -> contextlib.AbstractContextManager[None]:
        """The stop's `end()` calls kept (`ends`) while it runs; nothing where no steward was placed."""
        if not self.block.get("mailbox"):
            return contextlib.nullcontext()
        try:
            return api.recording(app, self.ends)
        except Exception as exc:  # noqa: BLE001 - not recorded: the stop runs as ever
            self._err("recording", exc)
            return contextlib.nullcontext()

    def after_stop(self, api: Any, app: Any) -> None:
        """What the stop did through a facility block's steward: its `end()` answers, and the steward's row after (an
        `ending`?)."""
        if self.ssh:
            return
        b = self.block
        accepted = [e for e in self.ends if isinstance(e.get("answer"), dict) and e["answer"].get("cancelling")]
        b["end_calls"] = [{k: v for k, v in e.items() if k != "agent"} for e in self.ends]
        b["end_accepted"] = bool(accepted)
        b["end_at"] = accepted[0]["at"] if accepted else None
        if not self.ref or not b.get("mailbox"):
            return
        try:
            heard = _newest(api.rows(app, "block", self.ref))
            if heard is not None:
                b.update(state_after=heard.get("state"), reason=heard.get("reason"),
                         heartbeats=max(int(b.get("heartbeats") or 0), _heartbeats(heard)))
            b["closed"] = (api.box(app, "block", self.ref) or {}).get("closed_at") is not None
        except Exception as exc:  # noqa: BLE001 - kept
            self._err("after the stop", exc)

    async def read_end(self, api: Any, app: Any, blk: Any, sleep: Callable[[float], Awaitable[Any]],
                       clock: Callable[[], float]) -> None:
        """The scheduler's own record of a facility block's end (over `app`'s login node: its facility's personal
        route), polled while the job is still listed; its End against the steward's `end()` answer."""
        try:
            got = await self._read_end(api, app, blk.scheduler, blk.job, sleep, clock)
        except (asyncio.CancelledError, KeyboardInterrupt):
            raise
        except Exception as exc:  # noqa: BLE001 - kept
            self._err("the scheduler's end", exc)
            return
        if got is None:
            return
        end_at = self.block.get("end_at")
        if got.get("end") is not None and end_at is not None:
            got["delta_s"] = round(float(got["end"]) - float(end_at), 1)
        self.block["scheduler"] = got

    async def _read_end(self, api: Any, app: Any, scheduler: str | None, job: Any,
                        sleep: Callable[[float], Awaitable[Any]], clock: Callable[[], float],
                        wait_s: float = END_READ_WAIT_S) -> dict[str, Any] | None:
        if not isinstance(job, str) or not runs.JOB_ID.fullmatch(job) or scheduler not in ("slurm", "pbs"):
            return None
        t0 = clock()
        while True:
            sh = await connects._login(api, app, end_cmd(scheduler, job), sleep, clock)
            self.raw.setdefault("end_reads", []).append(connects._said(sh))
            got = parse_end(scheduler, job, sh.stdout or "") if sh.phase == "complete" else {"read": False}
            if (got.get("read") and got.get("left")) or clock() - t0 >= wait_s:
                return got
            await sleep(END_POLL_S)

    # -- 3. the job (SSH routes)

    async def run_job(self, api: Any, app: Any, ctx: runs.Ctx, sleep: Callable[[float], Awaitable[Any]],
                      clock: Callable[[], float], out: Callable[[str], None]) -> None:
        """The tiny job end to end: its terms, its budget, the one yes, followed to its end, its steward's events,
        the scheduler's record, its cost settled in the month. A job still listed when this ends (an error, a time
        limit, a Ctrl-C) is cancelled through hpc-bridge by its own id, shielded."""
        if not self.ssh:
            return
        job = self.ask.cfg.the_job()
        self.job = {"config": {"partition": job.partition or self.ask.partition, "cores": job.cores,
                               "gpus": job.gpus, "memory_gb": job.memory_gb, "walltime": job.walltime,
                               "cap": str(job.cap)}}
        jid: list[str] = []
        try:
            await self._run_job(api, app, ctx, job, jid, sleep, clock, out)
        except (asyncio.CancelledError, KeyboardInterrupt):
            await self._cancel_left(api, app, jid, out)
            raise
        except NoAnswer:
            self.job["error"] = "no answer from hpc-bridge in time"
        except Exception as exc:  # noqa: BLE001 - kept; the job is cancelled below if it is still listed
            self._err("job", exc)
        finally:
            runs.revoke_job(app)
        if jid and not self.job.get("ended"):
            await self._cancel_left(api, app, jid, out)

    def _job_kwargs(self, job: JobConfig) -> dict[str, Any]:
        part = job.partition or self.ask.partition
        # a partition that hands out whole nodes takes no cores or memory (hpc-bridge refuses them: the live sweep
        # of 2026-12-16 on Polaris's `debug`): the job asks the whole node
        whole = getattr(_shape(self.t.entry, part), "kind", None) == "whole_node"
        kw: dict[str, Any] = {"command": JOB_COMMAND, "account": self.ask.account, "partition": part,
                              "cores": None if whole else job.cores, "whole_node": True if whole else None,
                              "gpus": None if whole else job.gpus, "memory_gb": None if whole else job.memory_gb,
                              "walltime": job.walltime,
                              "envelope": {"max_jobs": 1, "deadline_hours": 1, "accounts": [self.ask.account],
                                           **({"partitions": [part]} if part else {})}}
        return {k: v for k, v in kw.items() if v is not None}

    async def _run_job(self, api: Any, app: Any, ctx: runs.Ctx, job: JobConfig, jid: list[str],
                       sleep: Callable[[float], Awaitable[Any]], clock: Callable[[], float],
                       out: Callable[[str], None]) -> None:
        j = self.job
        assert j is not None and job.cap is not None
        kw = self._job_kwargs(job)
        st = await _within(api.job_terms(app, **kw), time.monotonic() + CALL_S)
        if getattr(st, "job", None) is not None and getattr(st.job, "job_id", None):   # never expected: kept to end
            jid.append(st.job.job_id)
        terms: Any = getattr(st, "terms", None)
        j["terms"] = terms.model_dump(mode="json") if terms is not None and hasattr(terms, "model_dump") else None
        if st.phase != "needs_confirmation" or terms is None:
            j.update(skipped=f"submit_job answered {st.phase} before any yes ({getattr(st, 'reason', None)})")
            self.raw["job_terms"] = connects._short(getattr(st, "notice", ""), 600)
            return
        diff = job_terms_differ(terms, job, kw)
        if diff:
            j["skipped"] = f"hpc-bridge's terms differ from the job asked: {', '.join(diff)}"
            return
        price = job_price(terms, job.cap.unit, getattr(app, "facility", None))
        if price is None:
            j["skipped"] = "the job's worst case is not known in its cap's unit"
            return
        kind, entry, spent = runs.check_and_book(ctx.ledger, terms_for_budget(terms), _cfg_of(job), price,
                                                 gpu_ok=self.ask.gpu_ok, facility=self.t.facility,
                                                 route=f"{self.t.route}-job", sweep=ctx.sweep, month=ctx.month())
        j["budget"] = {"worst": price.worst, "cap": str(job.cap), "month_so_far": spent}
        if kind is not None:
            j["skipped"] = f"budget: {kind}"
            return
        j["entry"] = entry
        runs.approve_job(app, runs.Approval(self.t.facility, f"{self.t.route}-job", price.unit, price.worst,
                                            job.cap.amount))
        st = await _within(api.submit_job_yes(app, **kw), time.monotonic() + CALL_S)
        if getattr(st, "job", None) is not None and getattr(st.job, "job_id", None):
            jid.append(st.job.job_id)
            j.update(job_id=st.job.job_id, native=getattr(st.job, "native_id", None))
            if j["native"]:
                cancel = runs.cancel_command(self.t.scheduler, j["native"])
                out(f"{self.t.facility} ({self.t.route}): the stewards sweep's job is {j['native']}"
                    + (f" (to end it by hand: `{cancel}`)" if cancel else ""))
        j["submit"] = {"phase": st.phase, "reason": getattr(st, "reason", None)}
        if st.phase not in ("queued", "running") or not jid:
            self.raw["job_submit"] = connects._short(getattr(st, "notice", ""), 600)
            return
        box = api.box(app, "job", jid[0]) or {}
        j.update(mailbox=bool(box.get("mailbox")), why_none=box.get("why_none"))
        await self._follow(api, app, jid[0], sleep, clock)
        rows = api.rows(app, "job", jid[0])
        heard = _newest(rows)
        self.raw["job_rows"] = rows
        if heard is not None:
            j.update(heard=True, host=_host(heard), state_after=heard.get("state"), rc=heard.get("rc"),
                     reason=heard.get("reason"), heartbeats=_heartbeats(heard))
        else:
            j["heard"] = False
        j["closed"] = (api.box(app, "job", jid[0]) or {}).get("closed_at") is not None
        native = j.get("native")
        if native and j.get("ended"):
            got = await self._read_end(api, app, self.t.scheduler, native, sleep, clock)
            j["scheduler"] = got
            acct, why = await self._job_bill(api, app, native, price, sleep, clock)
            sched = runs.charge(acct, price.unit, price.per_unit, price.gpu_weight) if acct is not None else None
            j["bill"] = {"worst": price.worst, "scheduler": sched, "unit": price.unit, "why": why or None}
            try:
                ctx.ledger.settle(entry, sched)
            except (OSError, runs.LedgerError) as exc:
                self._err("the job's ledger entry", exc)
        out(f"{self.t.facility} ({self.t.route}): the job's steward: "
            + (f"started on {j.get('host')}, then {j.get('state_after')} (rc {j.get('rc')})" if j.get("heard") else
               "placed, NOT heard" if j.get("mailbox") else f"none placed ({j.get('why_none') or 'no record'})")
            + f"; the job {j.get('final_state') or j.get('final_phase')}")

    async def _follow(self, api: Any, app: Any, job_id: str, sleep: Callable[[float], Awaitable[Any]],
                      clock: Callable[[], float]) -> None:
        """status(job) every JOB_POLL_S until it ends: at most the route's queue budget queued, then JOB_RUN_WAIT_S
        running. Each answer's steward words kept (the product's own first-hand sentences)."""
        j = self.job
        assert j is not None
        t0, running_at = clock(), None
        said: list[str] = []
        while True:
            st = await _within(api.job_status(app, job_id), time.monotonic() + CALL_S)
            info = getattr(st, "job", None)
            state = (str(getattr(info, "state", "") or "").split() or [""])[0]
            words = steward_words(getattr(st, "notice", None))
            if words and (not said or said[-1] != words):
                said.append(words)
            j.update(final_phase=st.phase, final_state=state or None, exit_code=getattr(info, "exit_code", None))
            if st.phase in _JOB_ENDED:
                j["ended"] = True
                break
            if st.phase not in ("queued", "running"):   # an answer that is no job's state: said, never polled on
                j["timed_out"] = f"status answered {st.phase}"
                break
            if state == "RUNNING" and running_at is None:
                running_at = clock()
            if running_at is None and clock() - t0 > self.ask.cfg.queue_wait_min * 60:
                j["timed_out"] = "queued"
                break
            if running_at is not None and clock() - running_at > JOB_RUN_WAIT_S:
                j["timed_out"] = "running"
                break
            await sleep(JOB_POLL_S)
        j["said"] = said[-4:]

    async def _job_bill(self, api: Any, app: Any, native: str, price: runs.Price,
                        sleep: Callable[[float], Awaitable[Any]], clock: Callable[[], float]
                        ) -> tuple[runs.Acct | None, str]:
        blk = runs.Block(self.t.facility, self.t.route, self.t.scheduler, native, price)
        return await runs.read_accounting(api, app, blk, self.raw.setdefault("job_bill", {}), sleep, clock,
                                          wait_s=END_READ_WAIT_S)

    async def _cancel_left(self, api: Any, app: Any, jid: list[str], out: Callable[[str], None]) -> None:
        """The job cancelled through hpc-bridge by its own id (shielded: a Ctrl-C waits for it)."""
        j = self.job if self.job is not None else {}
        st, why, _held = await connects.shielded(lambda: _within(api.cancel_job(app, jid[0]),
                                                                 time.monotonic() + JOB_CANCEL_WAIT_S),
                                                 f"the cancel of the stewards sweep's job on {self.t.facility}", out)
        j["cancelled_by_runner"] = {"status": getattr(st, "status", None), "why": why or None}
        if isinstance(st, BaseException) or getattr(st, "status", None) not in ("cancelled", "done", "closed",
                                                                                 "draining"):
            cancel = runs.cancel_command(self.t.scheduler, j.get("native"))
            out(f"WARNING: {self.t.facility} ({self.t.route}): the stewards sweep's job may still be listed"
                + (f": `{cancel}` on a login node ends it" if cancel else ""))

    # -- the result

    def result(self) -> dict[str, Any]:
        """Everything this route's steward evidence holds (local only), with its verdicts."""
        out: dict[str, Any] = {"facility": self.t.facility, "route": self.t.route, "kind": self.t.kind,
                               "install": dict(self.install), "block": dict(self.block),
                               "egress": dict(self.egress), "job": dict(self.job) if self.job is not None else None,
                               "node": dict(self.node) if self.node is not None else None,
                               "errors": list(self.errors)}
        if self.expect is not None:
            out["expect"] = {k: getattr(self.expect, k) for k in self.expect.__dataclass_fields__}
        out["verdict"] = verdicts(out)
        out["raw"] = self.raw
        return out


def _reach(eg: Mapping[str, Any]) -> str:
    r = eg.get("reaches")
    return "reached" if r else "NOT reached" if r is False else "not probed"


def steward_words(notice: Any) -> str:
    """What an answer said of a job's steward: its text from the first "Its steward" (hpc_bridge.stewards.words)."""
    text = " ".join(str(notice or "").split())
    i = text.find("Its steward")
    return text[i:][:600] if i >= 0 else ""


def job_terms_differ(terms: Any, job: JobConfig, kw: Mapping[str, Any]) -> list[str]:
    """What of hpc-bridge's job terms is not the job asked: the account, the partition, one node, the walltime (never
    past JOB_WALLTIME_MAX), one task, the GPUs."""
    from live.manifest import JOB_WALLTIME_MAX

    diff = []
    if terms.account != kw.get("account"):
        diff.append("account")
    if kw.get("partition") and terms.partition != kw["partition"]:
        diff.append("partition")
    if (terms.nodes or 1) != 1 or (terms.tasks or 1) != 1:
        diff.append("one node, one task")
    secs, most = runs._secs(terms.walltime), runs._secs(JOB_WALLTIME_MAX)
    if secs is None or most is None or secs != runs._secs(job.walltime) or secs > most:
        diff.append("walltime")
    if (terms.gpus_per_node or 0) != (job.gpus or 0) and not terms.whole_node:
        diff.append("gpus")
    return diff


def job_price(terms: Any, unit: str, facility: Any) -> runs.Price | None:
    """The job's worst case in its cap's unit, never under what it can bill: node-hours its nodes × hours (and the
    terms' own node-hours where they quote them); SU its cores × hours × the partition's CPU weight (one SU a
    core-hour where the registry converts billing to SU), or the terms' billing units where no factor applies, the
    larger; GPU-hours its GPUs × hours × one GPU's weight over the registry's billing per GPU-hour, or the terms'
    billing over the same factor, the larger. The hours are the walltime and the 3 min a facility may bill past it
    (resources.billed_hours), as the product's own worst case counts them. None when it cannot be said."""
    from hpc_bridge import resources as res

    secs = runs._secs(terms.walltime)
    if not secs:
        return None
    h, n = res.billed_hours(secs), int(terms.nodes or 1)
    shape = None
    with contextlib.suppress(Exception):
        from hpc_bridge import resources

        shape = resources.shape_of(getattr(facility, "partitions", None), terms.partition)
    billing = dict(getattr(shape, "billing", None) or {})
    units = getattr(facility, "allocation_units", None)
    per = float(units.billing_per_unit) if units is not None else None
    worst = float(terms.worst_case)
    cand: list[float] = []
    if unit == "node-hours":
        cand = [n * h] + ([worst] if terms.unit == "node-hours" else [])
    elif unit == "SU":
        cores = int(terms.cores_per_node or (getattr(shape, "cores", None) if terms.whole_node else 1) or 0)
        if not cores:
            return None
        cand = [n * cores * h * (1.0 if units is not None else float(billing.get("cpu") or 1.0))]
        if terms.unit == "billing units":
            cand.append(worst / per if per else worst)
    elif unit == "GPU-hours":
        gpus = int(terms.gpus_per_node or 0)
        if not gpus:
            return None
        cand = [n * gpus * h * (float(billing["gpu"]) / per if per and billing.get("gpu") else 1.0)]
        if terms.unit == "billing units" and per:
            cand.append(worst / per)
    if not cand:
        return None
    return runs.Price(unit, max(cand), n * h, n, per if unit != "node-hours" else None,
                      float(billing["gpu"]) if unit == "GPU-hours" and billing.get("gpu") else None)


def terms_for_budget(terms: Any) -> Any:
    """The job's terms as runs.refusal reads a block's (its GPUs, for the opt-in check)."""
    from types import SimpleNamespace

    return SimpleNamespace(gpus_per_node=terms.gpus_per_node)


def _cfg_of(job: JobConfig) -> RunsConfig:
    assert job.cap is not None
    return RunsConfig(cap=job.cap, partition=job.partition, cores=job.cores, gpus=job.gpus, walltime=job.walltime)


# ------------------------------------------------------------------------------------------- the verdicts

def verdicts(r: Mapping[str, Any]) -> dict[str, Any]:
    """Each part's verdict — pass, fail or info — and why, from a route's evidence (`Witness.result`): no steward is
    a pass when it is honest (a `why_none` the facts bear out, or a steward never heard on a node that cannot reach
    the exchange); a steward heard must report `started` and a heartbeat (a job: then its `exit`), and its end must go
    through it, the scheduler confirming the time. An SSH route's block is judged by its own node (`_node_verdict`)."""
    b, eg, job = r.get("block") or {}, r.get("egress") or {}, r.get("job")
    exp = r.get("expect") or {}
    out: dict[str, Any] = {}
    out["block"], out["block_why"] = (_block_verdict(b, eg, exp) if r.get("kind") in (None, "facility") else
                                      _node_verdict(r.get("node")))
    if job is not None:
        out["job"], out["job_why"] = _job_verdict(job, eg, exp)
    out["egress"] = ("no direct egress" if eg.get("direct_ok") is False else
                     "direct egress" if eg.get("direct_ok") else "not probed")
    return out


def _block_floor_mb() -> int:
    from hpc_bridge import stewards

    return int(stewards.floor_mb(block=True))


def _honest_none(why: str | None, eg: Mapping[str, Any], exp: Mapping[str, Any], *, block: bool) -> tuple[str, str]:
    if why == "small":
        if block and exp.get("block_footprint") is False:
            return "pass", (f"no steward, honestly: `small` ({exp.get('block_memory_mb')} MB a node, under "
                            f"{_block_floor_mb()} MB)")
        if block and exp.get("block_footprint") is None:
            return "pass", "no steward: `small` (the partition's memory a core is not known: unknown counts as small)"
        return "fail", f"no steward: `small`, yet the block holds {_block_floor_mb()} MB or more"
    if why == "unreachable":
        if eg.get("reaches") is False or eg.get("direct_ok") is False:
            return "pass", "no steward, honestly: `unreachable`, and the node did not reach the exchange"
        if eg.get("reaches"):
            return "info", "no steward: `unreachable` by the registry, yet the node reached the exchange"
        return "pass", "no steward: `unreachable` (the registry's word; the node not probed)"
    # `small_install`: a facility block under stewards.BUILD_MIN_MEM_MB whose facility home's venv is not known ready
    # (#383): none, honestly, until a check-only lay-down finds the home built
    if why in ("installing", "not_rendered", "small_install"):
        return "info", f"no steward: `{why}`"
    return "fail", f"no steward: `{why or 'no record of a placement'}`"


def _node_verdict(n: Mapping[str, Any] | None) -> tuple[str, str]:
    """An SSH route's block, by what the runs level saw of its node (`runs.NodeRecord.result`): it answered over the
    exchange, and the stop ended its job by the scheduler's own accounting."""
    if n is None:
        return "info", "not watched (its block was not asked for, or what its node did could not be read)"
    if n.get("reached") is False:
        return "fail", "its node program did not reach the exchange while its job ran"
    if n.get("reached") is None:
        return "info", ("its job ran, and its node program gave no answer" if n.get("ran") else
                        "its job did not run: its node program was not heard")
    if not n.get("stopped"):
        return "fail", "its node program answered; its stop was not confirmed"
    if not n.get("confirmed"):
        return "info", ("its node program answered, and the stop ended the job; the scheduler's accounting was not "
                        f"read ({n.get('why') or 'no accounting'})")
    timed = f", {n['start_s']:g} s after its job began ({n['start_from']})" if n.get("start_s") is not None else ""
    return "pass", (f"its node program answered{timed}; the stop ended the job, and the scheduler's accounting has "
                    "its end")


def _block_verdict(b: Mapping[str, Any], eg: Mapping[str, Any], exp: Mapping[str, Any]) -> tuple[str, str]:
    if not b:
        return "info", "not watched (the block did not run its command)"
    if not b.get("mailbox"):
        return _honest_none(b.get("why_none"), eg, exp, block=True)
    if not b.get("heard"):
        if eg.get("reaches") is False:
            return "pass", ("placed, never heard, and the node cannot reach the exchange by the steward's path: no "
                            "claim made (the registry should say so)")
        if eg.get("reaches"):
            return "fail", "placed and never heard, though the node reaches the exchange"
        return "info", "placed and never heard (the node's egress not probed)"
    if int(b.get("heartbeats") or 0) < 1:
        return "fail", "started, but no heartbeat was read"
    sched = b.get("scheduler") or {}
    if b.get("end_accepted"):
        delta = sched.get("delta_s")
        if delta is None:
            return "info", "started, heartbeats, end() accepted; the scheduler's End not read"
        if abs(float(delta)) <= END_WINDOW_S:
            return "pass", f"started, heartbeats, end() accepted; the scheduler's End {delta:+g} s from its answer"
        return "fail", f"end() accepted, but the scheduler's End is {delta:+g} s from its answer"
    if b.get("reason") in ("signal", "end", "walltime"):
        return "pass", f"started, heartbeats; it reported its `ending` ({b.get('reason')})"
    return "fail", "started and heartbeats, but its end did not go through it (no end() accepted, no `ending`)"


def _job_verdict(j: Mapping[str, Any], eg: Mapping[str, Any], exp: Mapping[str, Any]) -> tuple[str, str]:
    if j.get("skipped"):
        return "info", f"not run: {j['skipped']}"
    if not j.get("job_id"):
        return "fail", f"not submitted ({(j.get('submit') or {}).get('phase') or j.get('error') or 'no answer'})"
    if not j.get("mailbox"):
        return _honest_none(j.get("why_none"), eg, exp, block=False)
    if not j.get("heard"):
        if exp.get("job_carries") is False or exp.get("job_carries") is None:
            return "info", "placed as an agent with no process to carry it (under 1000 MB, or unknown): not heard"
        if eg.get("reaches") is False:
            return "pass", "placed, never heard, and the node cannot reach the exchange: no claim made"
        return "fail", "placed and never heard, though the node reaches the exchange"
    sched = (j.get("scheduler") or {}).get("state")
    if j.get("state_after") == "exited" and j.get("rc") == 0:
        return "pass", f"started, then its exit (rc 0); the scheduler: {sched or 'not read'}"
    return "fail", f"started, then {j.get('state_after')} (rc {j.get('rc')}, reason {j.get('reason')})"
