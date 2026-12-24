"""A campaign's pool on an endpoint hpc-bridge stood up over SSH: Globus Compute's own blocks (Parsl's engine), on a
user endpoint of its own (vault `Modules/parsl_pool.md`).

What makes the pool its own is a block request of its own, `hpcb_block`: the same line of hpc-bridge's template that
names the session's blocks in their user endpoints' logs. Its config: `init_blocks: 0` (nothing starts before a row is
admitted), `min_blocks: 0` (the template's literal), up to `max_blocks` one-node blocks, a `drain_period` that leaves
every task its whole bound before the block's walltime, and the pool's own `max_idletime`.
"""
from __future__ import annotations

import re
import shlex
from collections.abc import Sequence
from typing import Any, ClassVar, Literal, assert_never

from . import governance, pool_terms, resources, row_engine, sched_channel, stewards, warmth
from .context import AppCtx, facility_caps, facility_key, facility_uep, sched_of, scheduler_of
from .facility.remote import BLOCK_REQUEST_LOG, block_number
from .models import UUID, BlockLeft, CampaignTerms, CancelResult, EndpointStatus
from .notices.phrases import _skipped_end
from .pool_backend import (
    Ended,
    Listing,
    OpenPool,
    PoolBusy,
    PoolPlan,
    PoolRefusal,
    PoolSpec,
    Queue,
    Record,
)
from .pool_tasks import PoolTasks
from .pool_terms import (
    POOL_IDLE_S,
    drain_words,
    draw_token,
    shortest_life_s,
    size_refusal,
    slot_factor,
    slot_words,
    worst_case,
)
from .sched_adapter import adapter_for
from .sched_channel import fig, iso_utc
from .scheduler_ops import _GC_DIR, _release_cmd, _scope_sh
from .terms import billing_cost, block_size, cost_line, with_default_gpus


def _pool_uec(app: AppCtx, spec: PoolSpec, *, workers: int | None, idle_s: float) -> dict[str, Any]:
    """The pool's runtime config (hpc-bridge's names; `dispatch_uec` maps it to the wire): the facility's compute
    defaults with the session's partition and account, never the session's block size."""
    uec = warmth._seed_uec(app, "compute", session_size=False)
    if spec.partition:
        uec["partition"] = spec.partition
    if spec.account:
        uec["account"] = spec.account
    for k in (*resources.SIZE_KEYS, resources.WORKERS, "hpcb_block"):
        uec.pop(k, None)
    upd, _why = resources.requested(cores=spec.cores, memory_gb=spec.memory_gb, gpus=spec.gpus,
                                    whole_node=spec.whole_node)
    for k, v in upd.items():
        if v is None:
            uec.pop(k, None)
        else:
            uec[k] = v
    # the route's default GPUs, by the pool's partition, unless the pool asked its own (gpus: 0 included): a pool block
    # on Delta's personal `gpuA40x4` asked none, which sbatch refuses (review round 2 of the Delta shapes)
    with_default_gpus(app, uec, asked=spec.gpus is not None)
    uec.update({"compute": True, "nodes_per_block": 1, "max_blocks": spec.max_blocks, "init_blocks": 0,
                "walltime": spec.walltime, "drain_period": spec.drain_period_s, "max_idletime": float(idle_s)})
    if workers:
        uec[resources.WORKERS] = int(workers)
    if spec.gpus:   # one worker per GPU, each pinned to its own (parsl sets CUDA_VISIBLE_DEVICES and its kin)
        uec["available_accelerators"] = int(spec.gpus)
    return uec


async def _deadline_local(app: AppCtx, deadline: float) -> tuple[str | None, tuple[str, str] | None]:
    """The deadline in the cluster's own local time (Slurm's --deadline is read in it), said by the login node once
    hpc-bridge's login channel is free (waited for, as the meter's reads are). (it, None) — or, not said just now,
    (None, (reason, why)): transient — login_channel_busy, or deadline_unread (review 2026-12, round 1: never a
    refusal naming the wrong cause)."""
    if (held := await sched_channel._login_free(app, sched_channel.LOGIN_BUSY_WAIT_S)) is not None:
        return None, ("login_channel_busy", sched_channel._busy_words(held, sched_channel.LOGIN_BUSY_WAIT_S))
    cmd = f'{sched_channel.local_time_sh(deadline)}; echo "HPCB_DEADLINE ${{__dl:-}}"'
    try:
        out = await sched_channel._login(app, cmd)
    except sched_channel.EndpointChanged:   # not sent: the open's entry answers busy / endpoint_changed (round 2)
        raise
    except Exception as exc:  # noqa: BLE001 - not said: the caller answers busy
        return None, ("deadline_unread", f"the login node did not say the deadline in its own local time "
                                         f"({type(exc).__name__}: {exc})")
    m = re.search(r"HPCB_DEADLINE (\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})", sched_channel._text(out))
    if m is not None:
        return m.group(1), None
    return None, ("deadline_unread", "the login node did not say the deadline in its own local time just now")


# ---- the login-node commands (run over the free login shape, never a fresh SSH) --------------------------------------

def _checked(eid: str, token: Any) -> int:
    if not UUID.fullmatch(eid or ""):
        raise ValueError(f"not an endpoint id: {eid!r}")
    n = block_number(token)
    if n is None:
        raise ValueError(f"not a block request hpc-bridge draws: {token!r}")
    return n


def abort_cmd(scheduler: str, eid: str, token: Any) -> str:
    """Login-shape one-liner that ends a campaign's pool: SIGTERM the user endpoint whose own log names the pool's block
    request (a whole line's end: 12 is not 123) — only where the process daemon.pid names still has that user endpoint's
    directory in its arguments (a pid file outlives its process, and a pid is reused) — then cancel the jobs of that
    user endpoint's directory only (`scheduler_ops._release_cmd(only=…)`): never `uep.<endpoint>` alone, which is every
    user endpoint's. Prints `HPCB_POOL_UEP <id> <pid|-> term|stale|gone|refused` per user endpoint, then the release's
    own line. Built from a UUID and a whole number only."""
    n = _checked(eid, token)
    pat = shlex.quote(BLOCK_REQUEST_LOG + str(n) + "$")
    term = (f'e={eid}; r="{_GC_DIR}"; '
            f'grep -lE {pat} "$r"/uep."$e".*/endpoint.log 2>/dev/null | while IFS= read -r f; do '
            'd=${f%/endpoint.log}; i=${d##*/uep.$e.}; case "$i" in *[!0-9a-fA-F-]*|"") continue;; esac; '
            '[ ${#i} -eq 36 ] || continue; p=$(tr -cd 0-9 < "$d/daemon.pid" 2>/dev/null); '
            'if [ -z "$p" ]; then echo "HPCB_POOL_UEP $i - gone"; '
            'elif a=$(ps -ww -o args= -p "$p" 2>/dev/null) && [ -n "$a" ]; then '
            'case "$a" in *"uep.$e.$i"*) if kill -TERM "$p" 2>/dev/null; then echo "HPCB_POOL_UEP $i $p term"; '
            'else echo "HPCB_POOL_UEP $i $p refused"; fi;; *) echo "HPCB_POOL_UEP $i $p stale";; esac; '
            'else echo "HPCB_POOL_UEP $i $p gone"; fi; done; ')
    return term + _release_cmd(scheduler, eid, only=((), (n,))) + "\necho HPCB_POOL_ABORT_END"   # its end marker


def listing_cmd(scheduler: str, eid: str, token: Any) -> str:
    """Login-shape one-liner: what of a campaign's pool the login node still shows — the processes whose arguments
    name its user endpoint's directory (`HPCB_POOL_PROCS <n>`, the process list read before anything names one) and
    the scheduler's jobs of that directory (`HPCB_POOL_JOBS <ids…>`; `HPCB_POOL_JOBS_FAILED` when the scheduler
    could not be read; `HPCB_POOL_NOUEP` when no user endpoint of it was ever started)."""
    n = _checked(eid, token)
    m = shlex.quote(f"uep.{eid}")
    ad = adapter_for(scheduler)
    match ad.name:
        case "pbs":
            query = "qstat -f"
            prog = ('BEGIN{RS="Job Id: "; k=split(x,X," ")} index($0,m){h=0; for(i=1;i<=k;i++) '
                    'if(index($0, X[i] "/")) h=1; if(h) print $1}')
            pick = f"sed ':a;N;$!ba;s/\\n\\t//g' | awk -v m={m} -v x=\"$x\" {shlex.quote(prog)}"
        case "slurm":
            query = 'squeue -u "$USER" -h -O "JobID:30,StdOut:1024"'
            prog = ('BEGIN{k=split(x,X," ")} index($0,m){h=0; for(i=1;i<=k;i++) if(index($0, X[i] "/")) h=1; '
                    'if(h) print $1}')
            pick = f"awk -v m={m} -v x=\"$x\" {shlex.quote(prog)}"
        case _:
            assert_never(ad.name)
    core = shlex.quote(f"========== Core Endpoint begins: {eid}")
    js = shlex.quote(f'"endpoint_id": "{eid}"')
    return ('pl=$(ps -ww -U "$(id -u)" -o args= 2>/dev/null); '
            + _scope_sh(eid, ((), (n,)))
            + 'c=0; for u in $x; do k=$(printf "%s\\n" "$pl" | awk -v m="$u" \'index($0,m){c++} END{print c+0}\'); '
              'c=$((c + k)); done; echo "HPCB_POOL_PROCS $c"; '
              # the manager's own log (the directory outside the user endpoints' that names this endpoint): each user
              # endpoint's last start and last exit, by line
              # — as the evidence command finds it (scheduler_ops._uep_evidence_cmd): exactly one such directory (else
              # nothing is read, and nothing is settled on it), its log read through the rotation, the older part first
            + f'r="{_GC_DIR}"; mg=""; m1=""; nm=0; for d in "$r"/*/; do d=${{d%/}}; '
              'case "$d" in "$r"/uep.*) continue;; esac; '
              f'if grep -qF {js} "$d/endpoint.json" 2>/dev/null || grep -qxF {core} "$d/endpoint.log" 2>/dev/null || '
              f'grep -qxF {core} "$d/endpoint.log.1" 2>/dev/null; then mg=$d; nm=$((nm + 1)); fi; done; '
              '[ "$nm" -eq 1 ] && [ -r "$mg/endpoint.log" ] || mg=""; '
              '[ -n "$mg" ] && [ -e "$mg/endpoint.log.1" ] && m1="$mg/endpoint.log.1"; '
              'for u in $x; do if [ -n "$mg" ] && g=$(awk -v m="$u" ' + shlex.quote(_MGR_EXIT_AWK)
            + ' ${m1:+"$m1"} "$mg/endpoint.log"); then echo "HPCB_POOL_MGR $u $g"; '
              'else echo "HPCB_POOL_MGR_FAILED $u"; fi; done; '
              'if [ -z "$(printf %s "$x" | tr -d " ")" ]; then echo "HPCB_POOL_NOUEP"; echo "HPCB_POOL_JOBS"; '
            f'elif q=$({query} 2>/dev/null); then echo "HPCB_POOL_JOBS $(printf \'%s\\n\' "$q" | {pick} | '
              "tr '\\n' ' ')\"; else echo HPCB_POOL_JOBS_FAILED; fi")


# The manager's log, for one user endpoint's directory `m`: the line of its last start and of its last exit (the
# manager's own words for a child that ended: scheduler_ops._MGR_AWK's phrases).
_MGR_EXIT_AWK = ("index($0,m){if(index($0,\"Creating new user endpoint\"))s=NR; "
                 "if(index($0,\"Command stopped normally\")||index($0,\"Command terminated by signal\")||"
                 "index($0,\"Command return code\")||index($0,\"Command unknown return code\"))x=NR} "
                 "END{print (s+0)\" \"(x+0)}")


def parse_listing(text: str) -> Listing:
    """What `listing_cmd` printed. The pool is quiet once no process of its user endpoint is left AND the manager's own
    log shows every one of them exit with no start after it (or none ever started): a pool whose jobs are gone and whose
    exit is not in that log, or whose log was not read, can still start a block."""
    procs = re.search(r"^HPCB_POOL_PROCS (\d+)\s*$", text or "", re.M)
    jobs_ = re.search(r"^HPCB_POOL_JOBS(?: (.*))?$", text or "", re.M)
    if procs is None or jobs_ is None or "HPCB_POOL_JOBS_FAILED" in (text or ""):
        return Listing(False, said=(text or "").strip()[-200:] or "the login shape did not answer")
    ids = [j for j in (jobs_.group(1) or "").split() if re.fullmatch(r"[0-9]+(?:\[\d*\])?(?:\.[\w.-]+)?", j)]
    mgr = re.findall(r"^HPCB_POOL_MGR \S+ (\d+) (\d+)\s*$", text or "", re.M)
    exited: bool | None   # None: the log unread
    if "HPCB_POOL_MGR_FAILED" in (text or ""):
        exited = None
    else:
        exited = all(int(x) > 0 and int(x) > int(st) for st, x in mgr) if mgr else None
    if int(procs.group(1)):
        return Listing(True, ids, busy="its user endpoint's process is still there")
    if "HPCB_POOL_NOUEP" in text or exited is True:
        return Listing(True, ids, quiet=True)
    return Listing(True, ids, unproven=("its user endpoint's exit is not in the manager's log" if exited is False else
                                        "the manager's log could not be read"))


async def _login(app: AppCtx, cmd: str) -> str:
    """One command over the free login shape (the product's own channel: run_shell(shape="login")), its output."""
    out = await sched_channel._login(app, cmd)
    return sched_channel._text(out)


class ParslPool(PoolTasks):
    """The SSH pool: planned by hpc-bridge's own template, which it wrote, and ended through the endpoint's own login
    shape (the product's channel, as run_shell(shape="login") runs any command — never a fresh SSH): SIGTERM the user
    endpoint whose log names the pool's block request and cancel the jobs of that user endpoint's directory
    (`abort_cmd`); read what is left (`listing_cmd`). Its blocks' stewards never stand in for that: their `end()` ends
    a block, not the user endpoint that would start the next."""

    name: ClassVar[str] = "parsl"
    proves_end: ClassVar[bool] = True

    def __init__(self, rec: Record | None = None) -> None:
        super().__init__(rec)
        self.listed: list[str] = []   # its jobs, as the last listing found them

    async def takes_pools(self, app: AppCtx) -> PoolRefusal | None:
        """Its template is hpc-bridge's own, and carries a pool's keys unless an older hpc-bridge wrote it."""
        takes = facility_uep(app).takes_pools
        adopt, eid = facility_uep(app).adopt_endpoint, app.state.endpoint_id
        if takes is None and adopt is not None and eid is not None:   # not read yet: read before anything is offered
            try:
                await adopt(eid)
            except Exception:  # noqa: BLE001 - not read: said below
                pass
            takes = facility_uep(app).takes_pools
        if takes is True:
            return None
        if takes is False:
            return PoolRefusal(
                "this endpoint was configured before hpc-bridge wrote a pool's keys "
                "(drain_period, max_idletime) into its template, so a pool's blocks would never drain before their "
                "walltime (a task taken as a block ends dies with it) and would idle-release at the endpoint's own "
                "window. To run campaigns here: teardown_endpoint, then connect_facility, to configure it again — or "
                "run_batch on the session's block.", reason="stale_template")
        return PoolRefusal(
            "the endpoint's template could not be read, so whether it renders a pool's "
            "keys (drain_period, max_idletime) is not known. Try again; if it persists, teardown_endpoint, then "
            "connect_facility, to configure it again.", reason="stale_template")

    def why_no_abort(self, app: AppCtx) -> str | None:
        return None

    def plan(self, app: AppCtx, spec: PoolSpec, deadline: float, backstop: str | None) -> PoolPlan:
        """The pool's config and terms: the block's size and rate as the facility gives them, the idle release raised
        to a queue's minimum charge, the worst case to `deadline`."""
        probe = _pool_uec(app, spec, workers=None, idle_s=POOL_IDLE_S)
        size_refusal(app, spec, probe, words=("cores", "memory_gb", "whole_node", "gpus"), channel="ssh")
        size, shape = block_size(app, probe)
        sched = scheduler_of(app)
        got = resources.rate_of(size, shape, sched)
        if got is None or not got[0]:
            raise PoolRefusal("the pool's cost cannot be bounded: its partition's node size (or billing) is not known "
                              "— name cores= (or the partition hpc-bridge discovered) so a block's rate can be read",
                              reason="unbounded")
        rate, unit, _per = got
        min_h = shape.min_charge_h if shape is not None else None
        idle = max(float(spec.max_idletime or POOL_IDLE_S), float(min_h or 0.0) * 3600)
        workers = spec.workers_per_node or spec.gpus or size.gpus or size.cores or None
        uec = _pool_uec(app, spec, workers=workers, idle_s=idle)
        horizon = max(0.0, deadline - pool_terms._now())
        worst = worst_case(max_blocks=spec.max_blocks, rate=float(rate), walltime_s=spec.walltime_s, idle_s=idle,
                           min_charge_h=min_h, horizon_s=horizon, drain_s=spec.drain_period_s, scheduler=sched)
        worst = sched_channel._up(worst, 2)
        after = "one more" if adapter_for(sched).has_deadline else "two more (PBS has no --deadline)"
        life = shortest_life_s(idle, spec.drain_period_s, spec.walltime_s)
        charged, last = slot_words(life, min_h, spec.walltime)
        basis = (f"{spec.max_blocks} block slot(s) × {fig(float(rate))} {unit}/h, each slot's blocks back to back: "
                 f"a block lives at least {life:g} s (the idle release or the drain period) and is charged {charged}, "
                 f"so the {horizon / 3600:.4g} h to the deadline bill at most {slot_factor(life, min_h):.4g}× their "
                 f"hours, plus {after}, each charged {last}")
        partition = uec.get("partition")
        account = uec.get("account") or None
        line = cost_line(app, billing_cost(worst, unit, basis, shape), shape)   # the one writer (terms.cost_line)
        terms = CampaignTerms(
            facility=facility_key(app), scheduler=sched, account=account, partition=partition, nodes_per_block=1,
            max_blocks=spec.max_blocks, init_blocks=0, min_blocks=0, cores_per_node=size.cores,
            memory_gb=size.memory_gb, gpus_per_node=size.gpus, workers_per_node=workers, walltime=spec.walltime,
            task_walltime_s=spec.task_walltime_s, drain_period_s=spec.drain_period_s, max_idletime_s=idle,
            rate=float(rate), unit=unit, min_charge_h=min_h, worst_case=worst, basis=basis,
            deadline=iso_utc(deadline) or "",
            binds=governance.BINDS + (" Every pool block carries the deadline (Slurm --deadline)."
                                      if adapter_for(sched).has_deadline else
                                      " PBS has no --deadline: a pool block's own walltime is its end."),
            site_backstop=backstop or "none", max_charge=line.max_charge, charge_unit=line.charge_unit,
            charge_basis=line.charge_basis)
        shown = facility_uep(app).dispatch_uec(dict(uec))
        return PoolPlan(spec, uec, terms, float(rate), min_h, idle, workers, account, partition, deadline, unit, shown,
                        life=(f"{drain_words(spec.drain_period_s)}; released after {idle:g} s idle"
                              + _skipped_end(app)),
                        binds=governance.BINDS, own="its own block request (`hpcb_block`)")

    async def prepare(self, app: AppCtx, plan: PoolPlan, campaign_id: str, taken: frozenset[int]) -> OpenPool:
        """Its own block request drawn; on Slurm, the deadline said in the cluster's local time (`_deadline_local`: not
        said just now is PoolBusy); its blocks' steward placed, off app.lock, its key in the config the campaign keeps
        whole."""
        local: str | None = None
        if sched_of(app).has_deadline:
            local, unsaid = await _deadline_local(app, plan.deadline)
            if unsaid is not None:
                raise PoolBusy(unsaid[0], f"{unsaid[1]}, and every pool block carries it as --deadline")
        token = draw_token(taken)
        runtime = dict(plan.config)
        runtime["hpcb_block"] = token
        if local:
            runtime["scheduler_options"] = resources._with_line(runtime.get("scheduler_options"),
                                                                f"#SBATCH --deadline={local}")
        # a steward in each pool block, a witness (the stop stays the login shape's): its key in the config the
        # campaign keeps whole (hpc_bridge.stewards; stewards off: nothing, and the config as it was)
        prep = await stewards.prepare_pool(app, runtime, walltime_s=plan.spec.walltime_s)
        if prep is not None and prep.placement.mailbox:
            stewards.set_key(runtime, stewards.key_of(prep.placement.mailbox, campaign_id))
        return OpenPool(facility_uep(app).dispatch_uec(runtime), token, prep)

    async def stop_rows(self, app: AppCtx, q: Queue, results_dir: str, deadline: float | None) -> str | None:
        if not facility_caps(app).has_login_channel:
            return "no login shape is bound here"
        d = row_engine.quoted_dir(results_dir)
        try:
            await _login(app, f"umask 077; mkdir -p {d} && : > {d}/{row_engine.CANCEL_MARKER}")
        except Exception as exc:  # noqa: BLE001 - its rows run to their own end then: the queue's answer says so
            return f"{type(exc).__name__}: {exc}"
        return None

    def why_no_end(self, app: AppCtx, rec: Record) -> str | None:
        """The login shape of the endpoint it runs on ends and reads it, when that endpoint is the bound one and has
        one."""
        if (facility_caps(app).has_login_channel and app.state.endpoint_id is not None
                and rec.get("endpoint_id") == app.state.endpoint_id):
            return None
        return pool_terms.NO_CHANNEL

    async def end(self, app: AppCtx, rec: Record) -> Ended:
        went: Literal["sent", "maybe", "none"]
        try:
            out = await sched_channel._login(app, abort_cmd(scheduler_of(app), str(rec["endpoint_id"]),
                                                            int(rec["token"])))
            said = sched_channel._text(out)
            # sent on its end marker; certainly not sent on positive evidence (`_sent_nothing`); else it may have run
            went = "sent" if "HPCB_POOL_ABORT_END" in said else "none" if sched_channel._sent_nothing(out) else "maybe"
        # not sent anywhere: the answer says so, never "SIGTERM sent" (round 3)
        except sched_channel.EndpointChanged as exc:
            return Ended(str(exc), changed=exc)
        except Exception as exc:  # noqa: BLE001 - the listing says what is left; whether it went is not known
            said, went = f"{type(exc).__name__}: {exc}", "maybe"
        m = re.search(r"^HPCB_POOL_UEP ([0-9a-fA-F-]{36}) ", said, re.M)
        found = {"uep_id": m.group(1)} if m and not rec.get("uep_id") else {}
        return Ended(said, found, bool(re.search(r"^HPCB_POOL_UEP \S+ \S+ stale$", said, re.M)),
                     went=went)

    def ended_words(self, ended: Ended) -> str:
        return ("its user endpoint sent SIGTERM and its jobs cancelled (the session's block, other campaigns and "
                "Jobs-mode jobs untouched)" + (
                    "; a daemon.pid named a process that is not its user endpoint, so nothing was signalled there"
                    if ended.stale else ""))

    async def listing(self, app: AppCtx, rec: Record) -> Listing:
        self.listed = []
        try:
            out = parse_listing(await _login(app, listing_cmd(scheduler_of(app), str(rec["endpoint_id"]),
                                                              int(rec["token"]))))
        except sched_channel.EndpointChanged as exc:   # not read: never `down`, and said as not sent
            return Listing(False, said=str(exc))
        except Exception as exc:  # noqa: BLE001 - not read: never `down`
            return Listing(False, said=f"{type(exc).__name__}: {exc}")
        self.listed = out.jobs
        return out

    def blocks_left(self, app: AppCtx, q: Queue, rec: Record) -> list[BlockLeft]:
        """Its jobs the last listing found: none where nothing here can list them."""
        if self.why_no_end(app, rec) is not None:
            return []
        cancel = sched_of(app).cancel
        return [BlockLeft(job_id=j, bill_until=None, how_to_end=(
            f"{cancel} {j} (it is cancelled with the campaign's pool; call cancel again to see it gone)"))
            for j in self.listed]

    def over_by_clock(self, app: AppCtx, rec: Record) -> bool:
        return False

    def spared(self, rec: Record) -> tuple[str | None, int | None]:
        return (str(rec["uep_id"]) if rec.get("uep_id") else None), int(rec["token"])

    def cancel_answer(self, app: AppCtx, rec: Record, mode: str, holding: int, dropped: int,
                      ended: Ended | None) -> CancelResult | None:
        return None

    def stop_answer(self, app: AppCtx, st: EndpointStatus, recs: Sequence[Record],
                    choice: str | None) -> EndpointStatus:
        return st
