"""Batch phase 2a (vault `Planned/Batch and swarm execution.md` §2, §3, §4, §10 "Phase 2", §12 D2): the budget envelope,
the billing meter, Jobs mode (`submit_job` with arrays, `--deadline` and promotion; SSH facilities only) and D2's gate
and adopt. Written failing first: strict xfails on main at cc9f856 (the surface does not exist there); the mark comes
off with the build.

One test (at least) per rule the maintainer set for this phase, plus the §3 meter cases. Everything runs through the
server's own seams (`server._submit_job`, `_status`, `_cancel`, `_run_shell`, `_stop_endpoint`) with the free login
shape as REAL bash on this machine and a fake Slurm / PBS on its PATH (tests/fake_sched.py): what hpc-bridge sends —
the frozen job.sh, its header, the meter's sacct / qstat, the hold and release of a gated hand submit — is what is
tested, never a stand-in for its own parsing.

The surface these tests are written against (the stage-A checkpoint fixes it):

- `submit_job(command=None, script=None, session_id="default", account=None, partition=None, nodes=None, cores=None,
  memory_gb=None, gpus=None, walltime=None, array=None, depends_on=None, adopt=None, envelope=None,
  confirm_spend=False)` → JobStatus {phase, reason, job: JobInfo, terms: JobTerms, envelope: EnvelopeInfo, notice}.
  `phase`: needs_confirmation | needs_account | refused | queued | running | done | failed | cancelled (a job) and
  open | exhausted | draining | closed (an envelope, from status). `reason` on needs_confirmation: envelope_needed |
  envelope_exhausted | envelope_new_session; on refused: envelope_ceiling, mep, invalid, …
- `envelope` (submit_job's argument): {cap, deadline_hours, max_jobs, max_nodes_per_block, accounts, partitions,
  at_deadline: drain|abort, site_backstop}. Opened by the confirming call; read by status("env-…"); closed by
  cancel("env-…", drain|abort), by its deadline, or by stop_endpoint.
- `status("job-…")` / `status("env-…")` → the one BatchStatus model (`kind` job | envelope, `job`, `envelope`: the
  coordinator's ruling, so structured output survives); `cancel("job-…"|"env-…", mode)` → CancelResult.
- `run_shell(…, confirm_spend=False)`: a recognised hand sbatch/qsub while this session's envelope is open answers
  needs_confirmation (nothing runs); with confirm_spend=True it runs HELD, is adopted (ledgered, reserved, given the
  envelope's deadline), then released — or cancelled while still held when it does not fit (D2 (c)).
- `stop_endpoint(jobs=None|"cancel"|"keep")` (the user's decision 1): with Jobs-mode jobs of ours that can still bill,
  a stop with no choice answers needs_confirmation naming them and changes nothing; cancel ends them (down only once
  none is listed); keep releases only the blocks (draining, never down).
- `submit_job(…, exclude_jobs=[native ids])` with confirm_spend=True: jobs the user says are not theirs to count.
- `Ledger.add_envelope(…)`, `Ledger.reserve_job(…)` (THE admission point: BEGIN IMMEDIATE), `EnvelopeExhausted`.
- `PartitionShape.min_charge_h`: a queue's minimum charge, in hours of the job's billing (a catalog fact).
- `HPC_BRIDGE_ENVELOPE_MAX`: the operator ceiling on the SUM of open envelopes' caps, per facility and account.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import shutil
import subprocess
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from hpc_bridge.models import PartitionShape
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from tests.fake_sched import FakeSched
from tests.fakes import FakeFacility
from tests.support import node_block
from tests.support.runners import _DoneFuture, _FakeRunner, _Res

_BASH = shutil.which("bash")
pytestmark = [pytest.mark.skipif(_BASH is None, reason="needs bash")]

WHOLE = PartitionShape(name="main", kind="whole_node", cores=4, billing={"cpu": 1.0})     # 4 billing units / hour
SLICED = PartitionShape(name="shared", kind="per_core", cores=4, billing={"cpu": 1.0})
PREEMPT = PartitionShape(name="preempt", kind="whole_node", cores=4, billing={"cpu": 1.0}, min_charge_h=2.0)
WORKQ = PartitionShape(name="workq", kind="whole_node", cores=4, billing={"cpu": 1.0})


# ---- the world: a facility whose login shape is this machine's bash, a fake scheduler on its PATH -------------------

class _ShellRunner(_FakeRunner):
    """Every shape's runner: runs what is submitted under bash, as ShellFunction would (the script as written), with the
    fake scheduler first on PATH and no TZ of the test's own."""

    def __init__(self, sched: FakeSched, home: Path, endpoint_id: str = "fake-eid") -> None:
        super().__init__(endpoint_id, _Res(0, "", ""))
        self.sched, self.home = sched, home

    def submit(self, command):
        self.commands.append(command)
        env = {**self.sched.env(), "HOME": str(self.home), "TMPDIR": str(self.home)}
        p = subprocess.run([_BASH, "-c", command], capture_output=True, text=True, env=env, timeout=60)
        fut = _DoneFuture(_Res(p.returncode, p.stdout, p.stderr))
        self.futures.append(fut)
        return fut


def _app(tmp: Path, sched: FakeSched, *, scheduler: str = "slurm", mep: bool = False, partitions=None,
         account_required: bool = False, exchange=None) -> AppCtx:
    f = FakeFacility()
    f.workers = 1
    if mep:
        f.supported_shapes = ("compute",)
    f.profile = SimpleNamespace(scheduler=scheduler)
    f.partitions = list(partitions or [WHOLE, SLICED, PREEMPT])
    f.account_required = account_required
    app = AppCtx(facility=f, profile=Profile())
    app.state.endpoint_id = "fake-eid"
    app.machine = "fakehpc"
    app.scratch_root = str(tmp / "scratch")
    app.batch_autoloop = False
    if mep:
        home = tmp / "home"
        home.mkdir(exist_ok=True)
        runner = _ShellRunner(sched, home)
        app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
        app.test_runner = runner
        return app
    # hpc-bridge's own endpoint: the login shape, and what a node job needs beyond the scheduler
    app.test_world = node_block.equip(app, tmp, sched, exchange=exchange)
    app.test_runner = app.test_world.login
    return app


@pytest.fixture
def world(tmp_path, monkeypatch):
    node_block.quick(monkeypatch, tmp_path)
    return _app(tmp_path, FakeSched(tmp_path / "sched", user="u")).test_world


@pytest.fixture
def pbs(tmp_path, monkeypatch):
    node_block.quick(monkeypatch, tmp_path)
    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u")
    return _app(tmp_path, sched, scheduler="pbs", partitions=[WORKQ]).test_world


async def _submit(app, **kw):
    from hpc_bridge import server

    kw.setdefault("command", "echo hello")
    kw.setdefault("partition", "main")
    kw.setdefault("walltime", "01:00:00")
    return await server._submit_job(app, **kw)


async def _confirmed(app, **kw):
    """A job admitted: the call as an agent makes it; when it asks (no envelope yet, or one that must be widened), the
    user's yes — the same call with confirm_spend=True. Inside an envelope this session holds, a job that fits is
    admitted on the first call (the envelope is the approval)."""
    out = await _submit(app, **kw)
    if out.phase == "needs_confirmation":
        out = await _submit(app, confirm_spend=True, **kw)
    assert out.phase in ("queued", "running"), out
    return out


def _envelope_of(out):
    assert out.envelope is not None and out.envelope.envelope_id.startswith("env-"), out
    return out.envelope.envelope_id


def _new_session(world, *, owner_gone: bool = True):
    """Another server (a later chat, or this one restarted) on the same state dir: its own session; the earlier one's
    process is gone (`owner_gone`) or still alive."""
    from hpc_bridge.ledger import Ledger, Owner

    if world.app.ledger is not None:
        world.app.ledger.close()
    app2 = _app(world.tmp, world.sched, exchange=world.exchange)
    app2.batch_owner = Owner(host=Owner.here().host, pid=os.getpid() + 100_000)
    app2.ledger = Ledger.open()
    app2.ledger.pid_alive = (lambda pid: pid != os.getpid()) if owner_gone else (lambda pid: True)
    return app2


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, UTC).strftime("%Y-%m-%dT%H:%M:%S")


def _epoch(iso: str) -> float:
    return datetime.strptime(iso.rstrip("Z")[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC).timestamp()


# ---- rule 1: nothing billed starts that the user did not confirm ------------------------------------------------------

async def test_a_first_submit_job_asks_and_submits_nothing(world):
    """The first submit_job proposes the envelope and the job's terms; NOTHING is written to the facility or submitted
    until the user's yes comes back as confirm_spend=True."""
    out = await _submit(world.app, command="sleep 60")
    assert out.phase == "needs_confirmation" and out.reason == "envelope_needed", out
    # 4 an hour × (1 h + the 3 min a facility may bill past it)
    assert out.terms is not None and out.terms.worst_case == pytest.approx(4.2) and out.terms.unit, out.terms
    assert out.envelope is not None and out.envelope.state == "proposed" and out.envelope.cap >= 4.2, out.envelope
    assert world.sched.calls("sbatch") == [] and world.sched.submitted() == []
    assert not list((world.tmp / "scratch").glob("jobs/*/job.sh"))


async def test_the_yes_submits_once_and_the_job_is_ledgered(world):
    out = await _confirmed(world.app, command="sleep 60")
    assert out.job is not None and out.job.job_id.startswith("job-") and out.job.source == "submit_job", out.job
    assert [j["id"] for j in world.sched.submitted()] == [out.job.native_id]
    assert len(world.sched.calls("sbatch")) == 1


async def test_a_restart_never_submits_again(world):
    """A new server reads the ledger: its status and cancel calls look and cancel, and never submit — not a job the old
    server submitted, nor one whose submission was refused."""
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 60", envelope={"cap": 20})
    world.sched.knob(refuse=True)
    refused = await _submit(world.app, command="sleep 61", confirm_spend=True)
    assert refused.phase == "refused" and "Invalid account" in (refused.notice or ""), refused
    app2 = _new_session(world)
    for _ in range(3):
        await server._status(app2, out.job.job_id)
        await server._status(app2, out.envelope.envelope_id)
    assert len(world.sched.calls("sbatch")) == 2                       # the first job's and the refused one: no others
    assert "compute" not in app2.shapes and "compute" not in world.app.shapes   # nothing was ever sent to a block


async def test_a_refused_submission_holds_nothing_against_the_envelope(world):
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 60", envelope={"cap": 10})
    world.sched.knob(refuse=True)
    refused = await _submit(world.app, command="sleep 61", confirm_spend=True)
    assert refused.phase == "refused"
    env = await server._status(world.app, out.envelope.envelope_id)
    assert env.envelope.spent + env.envelope.committed == pytest.approx(4.2), env.envelope   # only the first job


# ---- D2 (c): a recognised hand sbatch / qsub while an envelope is open — gate, then adopt ----------------------------

def _hand_script(world, text: str = "#!/bin/bash\n#SBATCH -t 01:00:00\n#SBATCH -p main\nsleep 300\n") -> Path:
    p = world.tmp / "home" / "hand.sh"
    p.write_text(text)
    return p


async def test_a_hand_sbatch_while_the_envelope_is_open_asks_first_and_runs_nothing(world):
    from hpc_bridge import server

    await _confirmed(world.app, command="sleep 60", envelope={"cap": 20})
    script = _hand_script(world)
    before = len(world.sched.calls("sbatch"))
    out = await server._run_shell(world.app, f"sbatch {script}", shape="login", agent_call=True)
    assert out.phase == "needs_confirmation", out
    assert "confirm_spend" in (out.notice or "") and out.envelope is not None, out
    assert len(world.sched.calls("sbatch")) == before                  # the command never ran


async def test_a_confirmed_hand_sbatch_runs_unmodified_and_its_job_is_adopted(world):
    """D2 as the design says (round 3, the user's decision): the yes runs the command as it is; the job that appeared
    while it ran is adopted after the fact — ledgered, reserved at its full request — with no envelope deadline."""
    from hpc_bridge import server

    first = await _confirmed(world.app, command="sleep 60", envelope={"cap": 20})
    script = _hand_script(world)
    out = await server._run_shell(world.app, f"sbatch {script}", shape="login", agent_call=True, confirm_spend=True)
    assert out.phase == "complete" and out.jobs and out.jobs[0].source == "adopt", out
    native = out.jobs[0].native_id
    job = world.sched.job(native)
    assert job["held_at_submit"] is False and job["deadline_epoch"] is None, job     # submitted as the command said
    assert out.jobs[0].worst_case == pytest.approx(4.2) and out.jobs[0].unheld, out.jobs   # 4 × 1.05 h, from scontrol
    env = await server._status(world.app, first.envelope.envelope_id)
    assert out.jobs[0].job_id in env.envelope.job_ids


async def test_a_hand_sbatch_that_does_not_fit_is_adopted_over_the_cap_and_never_cancelled(world):
    from hpc_bridge import server

    first = await _confirmed(world.app, command="sleep 60", envelope={"cap": 6})   # 4 of 6 held by the first job
    script = _hand_script(world)
    out = await server._run_shell(world.app, f"sbatch {script}", shape="login", agent_call=True, confirm_spend=True)
    assert "over its cap" in (out.notice or "").lower() and out.jobs, out
    hand = [j for j in world.sched.submitted() if j["id"] != first.job.native_id]
    assert len(hand) == 1 and hand[0]["state"] != "CANCELLED" and world.sched.calls("scancel") == [], hand


async def test_a_hand_sbatch_with_no_envelope_open_keeps_the_advisory(world):
    from hpc_bridge import server

    script = _hand_script(world)
    out = await server._run_shell(world.app, f"sbatch {script}", shape="login", agent_call=True)
    assert out.phase == "complete" and "Submitted batch job" in out.stdout, out
    assert "bills the user's allocation" in (out.notice or "")         # #176's advisory, as on main
    assert not out.jobs


async def test_a_hand_qsub_is_gated_and_adopted_on_pbs(pbs):
    from hpc_bridge import server

    await _confirmed(pbs.app, command="sleep 60", partition="workq", envelope={"cap": 20})
    script = pbs.tmp / "home" / "hand.pbs"
    script.write_text("#!/bin/bash\n#PBS -l select=1:ncpus=4\n#PBS -l walltime=01:00:00\nsleep 300\n")
    asked = await server._run_shell(pbs.app, f"qsub {script}", shape="login", agent_call=True)
    assert asked.phase == "needs_confirmation" and len(pbs.sched.calls("qsub")) == 1, asked
    out = await server._run_shell(pbs.app, f"qsub {script}", shape="login", agent_call=True, confirm_spend=True)
    assert out.jobs and out.jobs[0].source == "adopt", out
    job = pbs.sched.job(out.jobs[0].native_id.split(".")[0])
    assert job["held_at_submit"] is False and job["state"] != "CANCELLED", job     # run unmodified, adopted after


# ---- rule 2: the meter never understates -------------------------------------------------------------------------------

async def test_the_meter_charges_billing_tres_times_elapsed(world):
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 3600")
    world.sched.set(out.job.native_id, state="RUNNING", elapsed=1800, billing=4)
    st = await server._status(world.app, out.job.job_id)
    assert st.job.meter_source == "sacct" and st.job.charged == pytest.approx(2.0), st.job      # 4 × 0.5 h
    assert st.job.committed == pytest.approx(2.2)                       # its 0.5 h left, and the 3 min allowance


async def test_the_meter_never_charges_below_the_queues_minimum(world):
    """Perlmutter's `preempt` charges at least 2 h: a job that ran 10 minutes is charged 2 h of its billing."""
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 30", partition="preempt", walltime="03:00:00",
                           envelope={"cap": 50})
    assert out.terms.min_charge_h == pytest.approx(2.0) and out.terms.worst_case == pytest.approx(12.2), out.terms
    world.sched.set(out.job.native_id, state="RUNNING", elapsed=600, billing=4)
    st = await server._status(world.app, out.job.job_id)
    # charged its 2 h minimum; it can still bill to its 3 h walltime and the 3 min a facility may bill past it
    assert st.job.charged == pytest.approx(8.0) and st.job.committed == pytest.approx(4.2), st.job
    world.sched.set(out.job.native_id, state="COMPLETED", elapsed=600)
    st = await server._status(world.app, out.job.job_id)
    assert st.job.charged == pytest.approx(8.0) and st.job.committed == pytest.approx(0.0), st.job
    # a minimum is a catalog fact: a queue with none charges what ran
    plain = await _confirmed(world.app, command="sleep 30")
    world.sched.set(plain.job.native_id, state="COMPLETED", elapsed=600, billing=4)
    st = await server._status(world.app, plain.job.job_id)
    assert st.job.charged == pytest.approx(4 * 600 / 3600, abs=0.01)


async def test_committed_is_a_running_jobs_remaining_walltime_and_a_queued_jobs_full_one(world):
    from hpc_bridge import server

    a = await _confirmed(world.app, command="sleep 3600", envelope={"cap": 20})
    b = await _confirmed(world.app, command="sleep 3600")
    world.sched.set(a.job.native_id, state="RUNNING", elapsed=900, billing=4)
    st_a = await server._status(world.app, a.job.job_id)
    st_b = await server._status(world.app, b.job.job_id)
    # each with the 3 min a facility may bill past its walltime: 4 × (1.05 h − 0.25 h), and 4 × 1.05 h
    assert st_a.job.committed == pytest.approx(3.2) and st_b.job.committed == pytest.approx(4.2), (st_a.job, st_b.job)
    env = await server._status(world.app, a.envelope.envelope_id)
    assert env.envelope.spent == pytest.approx(1.0) and env.envelope.committed == pytest.approx(7.4), env.envelope
    assert env.envelope.remaining == pytest.approx(11.6)


@pytest.mark.parametrize("world_says", ["squeue_only", "neither", "sacct_down"])
async def test_a_ledger_job_missing_from_sacct_counts_at_its_full_walltime(world, world_says):
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 3600")
    jid = out.job.native_id
    if world_says == "squeue_only":
        world.sched.set(jid, state="RUNNING", elapsed=600)
        world.sched.knob(hide_sacct=[jid])
    elif world_says == "neither":
        world.sched.set(jid, state="COMPLETED", elapsed=600)
        world.sched.knob(hide_sacct=[jid])
    else:
        world.sched.set(jid, state="COMPLETED", elapsed=600)
        world.sched.knob(sacct_down=True)
    st = await server._status(world.app, out.job.job_id)
    assert st.job.charged + st.job.committed == pytest.approx(4.2), st.job       # its worst case, never its 10 minutes
    assert st.job.meter_source == ("squeue" if world_says == "squeue_only" else "missing"), st.job
    assert "full walltime" in (st.notice or ""), st.notice


async def test_with_no_billing_tres_a_slice_is_metered_at_its_own_rate_not_a_whole_nodes(world):
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 3600", partition="shared", cores=2)
    assert out.terms.rate == pytest.approx(2.0) and out.terms.whole_node is False, out.terms
    world.sched.set(out.job.native_id, state="RUNNING", elapsed=1800, no_billing=True, cpus=2)
    st = await server._status(world.app, out.job.job_id)
    assert st.job.charged == pytest.approx(1.0), st.job                 # 2 cores × 0.5 h, never 4 × 0.5 h


async def test_the_meter_counts_every_array_task(world):
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 3600", array="0-19%4")
    jid = out.job.native_id
    job = world.sched.job(jid)
    for i in range(4):
        job["tasks"]["state"][str(i)] = "RUNNING"
        job["tasks"]["elapsed"][str(i)] = 600
    world.sched.set(jid, tasks=job["tasks"], billing=4)
    st = await server._status(world.app, out.job.job_id)
    assert st.job.charged == pytest.approx(4 * 4 * 600 / 3600, abs=0.01), st.job
    assert st.job.charged + st.job.committed == pytest.approx(84.0, abs=0.01), st.job          # 20 tasks × 4 × 1.05 h
    assert st.job.array_counts.get("RUNNING") == 4 and st.job.array_counts.get("PENDING") == 16, st.job


def test_reserve_before_admit_is_atomic(tmp_path):
    """Room for one job: eight admitters at once, exactly one is reserved (the check and the reservation are one BEGIN
    IMMEDIATE transaction)."""
    from hpc_bridge.ledger import EnvelopeExhausted, Ledger, Owner

    led = Ledger.open(tmp_path / "state")
    me = Owner.here()
    led.add_envelope("env-000000000001", facility="fakehpc", account=None, unit="billing units", cap=5.0,
                     deadline=time.time() + 3600, approved_by="session-a", owner=me)
    got: list[str] = []
    lock = threading.Lock()

    def take(k: int) -> None:
        mine = Ledger.open(tmp_path / "state")
        try:
            mine.reserve_job("env-000000000001", f"job-{k:012x}", session="session-a", worst_case=4.0, tasks=1)
            with lock:
                got.append("ok")
        except EnvelopeExhausted:
            with lock:
                got.append("full")
        finally:
            mine.close()

    threads = [threading.Thread(target=take, args=(k,)) for k in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert got.count("ok") == 1 and got.count("full") == 7, got


async def test_unledgered_jobs_count_and_are_named(world):
    """The sweep (`sacct -u $USER -S <opened>`) finds a job hpc-bridge did not start (a script's own sbatch, a
    subprocess): it counts against the envelope, and the answer names it so the user can say it is not theirs."""
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 60", envelope={"cap": 20})
    stray = world.sched.add_job(name="bypass", state="RUNNING", elapsed=600, timelimit_min=60, billing=4)
    env = await server._status(world.app, out.envelope.envelope_id)
    assert [u.native_id for u in env.envelope.unledgered] == [stray], env.envelope
    assert env.envelope.spent + env.envelope.committed == pytest.approx(4.2 + 4.2), env.envelope
    assert stray in (env.notice or "")


async def test_jobs_the_user_says_are_not_theirs_are_never_counted_again(world):
    """One unrelated job of the user's must not exhaust an envelope: `exclude_jobs` on a confirming call records them
    as the user's own, and the meter never counts them again (the notice names what it does count)."""
    from hpc_bridge import ledger_session, server

    out = await _confirmed(world.app, command="sleep 60", envelope={"cap": 10})
    stray = world.sched.add_job(name="mine", state="RUNNING", elapsed=0, timelimit_min=60, billing=4)
    asked = await _submit(world.app, command="sleep 61", confirm_spend=True)
    assert asked.phase == "needs_confirmation" and asked.reason == "envelope_exhausted", asked
    assert stray in (asked.notice or "") and "exclude_jobs" in (asked.notice or ""), asked.notice
    yes = await _submit(world.app, command="sleep 61", confirm_spend=True, exclude_jobs=[stray])
    assert yes.phase in ("queued", "running"), yes
    env = await server._status(world.app, out.envelope.envelope_id)
    assert env.envelope.unledgered == [] and env.envelope.spent + env.envelope.committed == pytest.approx(8.4), env
    assert stray in ledger_session.ledger_of(world.app).excluded_jobs(out.envelope.envelope_id)


async def test_the_meter_is_one_sacct_call_per_tick(world):
    from hpc_bridge import server

    a = await _confirmed(world.app, command="sleep 60", envelope={"cap": 20})
    await _confirmed(world.app, command="sleep 61")
    before = len(world.sched.calls("sacct"))
    await server._status(world.app, a.envelope.envelope_id)
    assert len(world.sched.calls("sacct")) - before == 1
    before = len(world.sched.calls("sacct"))
    await server._status(world.app, a.job.job_id)
    assert len(world.sched.calls("sacct")) - before == 1


async def test_the_pbs_meter_reads_qstat_x_f_json(pbs):
    from hpc_bridge import server

    out = await _confirmed(pbs.app, command="sleep 3600", partition="workq")
    native = out.job.native_id.split(".")[0]
    pbs.sched.set(native, state="RUNNING", elapsed=1800)
    st = await server._status(pbs.app, out.job.job_id)
    assert st.job.meter_source == "qstat" and st.job.charged == pytest.approx(2.0), st.job
    assert st.job.committed == pytest.approx(2.2)
    assert any("-x" in c and "-f" in c and "json" in c for c in pbs.sched.calls("qstat")), pbs.sched.calls("qstat")


# ---- rule 3: the envelope belongs to its session; a deadline; the operator ceiling ------------------------------------

async def test_a_new_session_is_asked_again_naming_what_remains(world):
    out = await _confirmed(world.app, command="sleep 60", envelope={"cap": 10})
    app2 = _new_session(world)
    asked = await _submit(app2, command="sleep 61")
    assert asked.phase == "needs_confirmation" and asked.reason == "envelope_new_session", asked
    assert asked.envelope.envelope_id == out.envelope.envelope_id and asked.envelope.remaining == pytest.approx(5.8)
    assert "5.8" in (asked.notice or "") and len(world.sched.calls("sbatch")) == 1, asked.notice
    yes = await _submit(app2, command="sleep 61", confirm_spend=True)
    assert yes.phase in ("queued", "running") and yes.envelope.owned is True, yes
    assert len(world.sched.calls("sbatch")) == 2


async def test_a_yes_at_one_client_of_a_server_is_none_at_another(world):
    """Two clients of one server, one ledger: each proposes and opens its own envelope, whatever the other holds, and the
    ledger admits neither's job into the other's. A client that left is asked for as an earlier session is."""
    from hpc_bridge.core import Core
    from hpc_bridge.ledger import EnvelopeNotOwned

    core = Core(world.app)
    a, b = (world.app.for_client(core.new_client()) for _ in range(2))
    first = await _confirmed(a, command="sleep 60", envelope={"cap": 10})
    asked = await _submit(b, command="sleep 61", confirm_spend=False)
    assert (asked.phase, asked.reason) == ("needs_confirmation", "envelope_needed"), asked
    assert b.jobs_proposals and not world.app.jobs_proposals and len(world.sched.calls("sbatch")) == 1
    second = await _submit(b, command="sleep 61", confirm_spend=True)
    assert second.phase in ("queued", "running"), second
    assert second.envelope.envelope_id != first.envelope.envelope_id and second.envelope.owned is True
    with pytest.raises(EnvelopeNotOwned):
        a.ledger.reserve_job(first.envelope.envelope_id, "job-0123456789ab", session=b.session_token, worst_case=1.0)
    assert {e["id"]: e["approved_by"] for e in a.ledger.envelopes()} == {
        first.envelope.envelope_id: a.session_token, second.envelope.envelope_id: b.session_token}

    core.release_client(a.client)
    c = world.app.for_client(core.new_client())
    again = await _submit(c, command="sleep 62")
    assert (again.phase, again.reason) == ("needs_confirmation", "envelope_new_session"), again
    assert again.envelope.envelope_id == first.envelope.envelope_id, "the live client's is not offered"
    assert world.sched.job(first.job.native_id)["state"] in ("PENDING", "RUNNING"), "its job runs on"


async def test_the_deadline_defaults_within_24_hours_and_every_job_carries_it(world):
    now = time.time()
    out = await _confirmed(world.app, command="sleep 60")
    dl = _epoch(out.envelope.deadline)
    assert now < dl <= now + 24 * 3600 + 5, out.envelope.deadline
    job = world.sched.job(out.job.native_id)
    header = [ln for ln in job["script"].splitlines() if ln.startswith("#SBATCH")]
    assert any(ln.startswith("#SBATCH --deadline=") for ln in header), header
    # the header's deadline is in the cluster's own local time — no TZ is forced on sbatch (it would reach the job)
    assert abs(job["deadline_epoch"] - dl) < 2 and job["tz"] is None, job
    for hours in (0, -1, 24 * 8):   # none, or past the operator's longest: refused, nothing submitted
        bad = await _submit(world.app, command="sleep 60", envelope={"cap": 50, "deadline_hours": hours},
                            confirm_spend=True)
        assert bad.phase == "refused" and "deadline" in (bad.notice or ""), (hours, bad)
    assert len(world.sched.calls("sbatch")) == 1


async def test_the_operator_ceiling_bounds_the_sum_of_open_envelopes(world, monkeypatch):
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "10.5")
    await _confirmed(world.app, command="sleep 60", account="hpcb", envelope={"cap": 6})
    app2 = _new_session(world, owner_gone=False)                       # another live chat on the same facility
    over = await _submit(app2, command="sleep 61", account="hpcb", envelope={"cap": 6}, confirm_spend=True)
    assert over.phase == "refused" and over.reason == "envelope_ceiling", over
    assert "HPC_BRIDGE_ENVELOPE_MAX" in (over.notice or "") and "4" in (over.notice or ""), over.notice
    # 4.5 left: a job's worst case, 4.2 (1 h and the 3 min a facility may bill past it), fits it
    fits = await _submit(app2, command="sleep 61", account="hpcb", envelope={"cap": 4.5}, confirm_spend=True)
    assert fits.phase in ("queued", "running"), fits
    other = await _submit(app2, command="sleep 62", account="other", envelope={"cap": 6}, confirm_spend=True)
    assert other.phase in ("queued", "running"), other                  # per facility AND account
    assert len(world.sched.calls("sbatch")) == 3


# ---- rule 4: a stop or cancel is never `down` while something of ours can still bill; exhausted is not down -----------

async def test_cancel_of_a_job_is_draining_until_the_scheduler_has_ended_it(world):
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 3600")
    world.sched.set(out.job.native_id, state="RUNNING", elapsed=60)
    world.sched.knob(cancel_lag=3)
    first = await server._cancel(world.app, out.job.job_id, "abort")
    assert any(out.job.native_id in c for c in world.sched.calls("scancel")), world.sched.calls("scancel")
    assert first.status == "draining" and out.job.native_id in (first.notice or ""), first
    final = first
    for _ in range(6):
        final = await server._cancel(world.app, out.job.job_id, "abort")
        if final.status == "down":
            break
    assert final.status == "down", final


async def _two_billing_jobs(world):
    """A submit_job job and an adopted hand submit, both RUNNING."""
    from hpc_bridge import server

    job = await _confirmed(world.app, command="sleep 3600", envelope={"cap": 20})
    script = _hand_script(world)
    hand = await server._run_shell(world.app, f"sbatch {script}", shape="login", agent_call=True, confirm_spend=True)
    ids = [job.job.native_id, hand.jobs[0].native_id]
    for jid in ids:
        world.sched.set(jid, state="RUNNING", elapsed=60)
    return job, ids


async def test_a_stop_with_no_job_of_ours_billing_works_as_today(world):
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 30")
    world.sched.set(out.job.native_id, state="COMPLETED", elapsed=30)
    st = await server._stop_endpoint(world.app)
    assert st.status == "down" and st.spend_stopped is True, st
    assert world.sched.calls("scancel") == []


async def test_a_stop_while_our_jobs_can_bill_asks_first_and_changes_nothing(world):
    from hpc_bridge import server

    _job, ids = await _two_billing_jobs(world)
    st = await server._stop_endpoint(world.app)
    assert st.status == "needs_confirmation", st
    notice = st.notice or ""
    assert all(j in notice for j in ids) and "RUNNING" in notice and 'jobs="cancel"' in notice, notice
    assert {j.native_id for j in st.jobs} == set(ids) and all(j.committed > 0 for j in st.jobs), st.jobs
    assert world.sched.calls("scancel") == []                                  # nothing cancelled …
    assert not any("-O" in c for c in world.sched.calls("squeue"))             # … nor the blocks released


async def test_stop_jobs_cancel_ends_them_closes_the_envelope_and_is_down_only_once_none_is_listed(world):
    from hpc_bridge import server

    job, ids = await _two_billing_jobs(world)
    world.sched.knob(cancel_lag=3)   # squeue reads: the cancel's own listing, the release's, the reading after it
    first = await server._stop_endpoint(world.app, jobs="cancel")
    assert all(any(j in c for c in world.sched.calls("scancel")) for j in ids), world.sched.calls("scancel")
    assert first.status == "draining" and all(j in (first.notice or "") for j in ids), first
    final = first
    for _ in range(4):
        final = await server._stop_endpoint(world.app, jobs="cancel")
        if final.status == "down":
            break
    assert final.status == "down" and final.spend_stopped is True, final
    env = await server._status(world.app, job.envelope.envelope_id)
    assert env.phase == "closed", env
    again = await _submit(world.app, command="sleep 60")
    assert again.phase == "needs_confirmation" and again.envelope.envelope_id != job.envelope.envelope_id, again


@pytest.mark.slow
async def test_stop_jobs_keep_releases_the_blocks_leaves_the_jobs_and_is_never_down(world):
    from hpc_bridge import server

    job, ids = await _two_billing_jobs(world)
    block = (await node_block.up(world, partition="main", walltime="01:00:00")).block_job_id
    st = await server._stop_endpoint(world.app, jobs="keep")
    assert st.status == "draining" and st.spend_stopped is not True, st
    notice = st.notice or ""
    assert all(j in notice for j in ids) and job.job.job_id in notice and job.envelope.envelope_id in notice, notice
    cancelled = [c for c in world.sched.calls("scancel") if any(j in c for j in (*ids, block))]
    assert "cancel(" in notice and cancelled and not any(j in c for c in cancelled for j in ids)   # the jobs run on …
    assert all(block in c for c in cancelled), cancelled                       # … and the block is over
    env = await server._status(world.app, job.envelope.envelope_id)
    assert env.phase == "draining" and set(env.envelope.job_ids) >= {job.job.job_id}, env
    before = len(node_block.submitted(world))
    late = await _submit(world.app, command="sleep 60", confirm_spend=False)
    assert late.phase == "needs_confirmation", late                          # nothing new is admitted after a stop
    assert len(node_block.submitted(world)) == before
    ended = await server._cancel(world.app, job.envelope.envelope_id, "abort")
    assert all(any(j in c for c in world.sched.calls("scancel")) for j in ids), ended


async def test_a_later_sessions_stop_asks_about_an_earlier_servers_jobs(world):
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 3600")
    world.sched.set(out.job.native_id, state="RUNNING", elapsed=60)
    app2 = _new_session(world)
    st = await server._stop_endpoint(app2)
    assert st.status == "needs_confirmation" and out.job.native_id in (st.notice or ""), st
    unbound = _new_session(world)
    unbound.state.endpoint_id = None                                   # a chat that has not connected yet
    blind = await server._stop_endpoint(unbound)   # nothing here can cancel it: named with its way out, never a choice
    assert blind.status == "draining" and blind.spend_stopped is False, blind   # (the branch's review round 2)
    assert out.job.native_id in (blind.notice or "") and "connect_facility" in (blind.notice or ""), blind
    kept = await server._stop_endpoint(unbound, jobs="cancel")         # no channel: nothing can be cancelled from here
    assert kept.status == "draining" and "connect_facility" in (kept.notice or ""), kept
    done = await server._stop_endpoint(app2, jobs="cancel")
    assert any(out.job.native_id in c for c in world.sched.calls("scancel")) and done.status in ("draining", "down")


async def test_a_held_job_a_dead_server_never_released_is_ours_listed_and_cancelled(world):
    """D2: the server died between the hold and the release — the held job is ledgered (ours): a later session's stop
    lists it, and a cancel of it ends it."""
    from hpc_bridge import ledger_session, server

    first = await _confirmed(world.app, command="sleep 3600", envelope={"cap": 20})
    held = world.sched.add_job(name="hand", state="PENDING", held=True, reason="JobHeldUser", timelimit_min=60)
    ledger_session.ledger_of(world.app).reserve_job(first.envelope.envelope_id, "job-00000000beef", session="dead-session",
                                                    worst_case=4.0, source="adopt", native_id=held, state="held",
                                                    ignore_owner=True)
    app2 = _new_session(world)
    st = await server._stop_endpoint(app2)
    assert st.status == "needs_confirmation" and held in (st.notice or "") and "held" in (st.notice or "").lower(), st
    env = await server._status(app2, first.envelope.envelope_id)
    assert "job-00000000beef" in env.envelope.job_ids
    c = await server._cancel(app2, "job-00000000beef", "abort")
    assert any(held in x for x in world.sched.calls("scancel")) and c.status in ("draining", "down"), c


async def test_exhausted_is_not_down(world):
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 3600", envelope={"cap": 5})
    world.sched.set(out.job.native_id, state="RUNNING", elapsed=60)
    again = await _submit(world.app, command="sleep 3600", confirm_spend=True)
    assert again.phase == "needs_confirmation" and again.reason == "envelope_exhausted", again
    env = await server._status(world.app, out.envelope.envelope_id)
    assert env.phase == "exhausted" and out.job.job_id in (env.notice or ""), env     # it names what still bills
    drained = await server._cancel(world.app, out.envelope.envelope_id, "drain")
    assert drained.status == "draining" and drained.in_flight == 1, drained


# ---- rule 5: the terms state the honest limit --------------------------------------------------------------------------

async def test_the_terms_state_the_honest_limit_and_no_site_backstop_unless_named(world):
    out = await _submit(world.app, command="sleep 60")
    binds = (out.terms.binds or "").lower()
    assert "what hpc-bridge starts" in binds and "sbatch" in binds and "token" in binds, out.terms.binds
    assert out.terms.site_backstop == "none" and out.envelope.site_backstop == "none"
    named = await _submit(world.app, command="sleep 60", envelope={"site_backstop": "GrpTRESMins cpu=600 on hpcb"})
    assert named.terms.site_backstop == "GrpTRESMins cpu=600 on hpcb", named.terms
    assert "GrpTRESMins" in (named.notice or "")


# ---- rule 6: Jobs mode is SSH-only ------------------------------------------------------------------------------------

async def test_submit_job_on_a_facility_mep_is_refused_with_the_reason(tmp_path):
    sched = FakeSched(tmp_path / "sched")
    app = _app(tmp_path, sched, mep=True)
    out = await _submit(app, command="sleep 60", confirm_spend=True)
    assert out.phase == "refused" and out.reason == "mep", out
    words = (out.notice or "").lower()
    assert "status" in words and "cancel" in words and "campaign" in words, out.notice
    assert app.test_runner.commands == [] and sched.calls() == []


# ---- rule 7: no value becomes shell code; a frozen job.sh, its hash on the record --------------------------------------

@pytest.mark.parametrize("arg,value", [
    ("partition", "main\n#SBATCH --account=evil"),
    ("partition", "main; touch /tmp/hpcb-pwned"),
    ("account", "hpcb$(touch /tmp/hpcb-pwned)"),
    ("walltime", "01:00:00 --wrap=id"),
    ("array", "0-3; id"),
    ("array", "0-3%2\n#SBATCH -A evil"),
    ("depends_on", ["job-000000000001; id"]),
    ("adopt", "123; scancel -u $USER"),
    ("session_id", "../../etc"),
])
async def test_no_argument_value_becomes_shell_code(world, arg, value):
    out = await _submit(world.app, command="sleep 1", confirm_spend=True, **{arg: value})
    assert out.phase == "refused", (arg, value, out)
    assert world.sched.calls("sbatch") == [] and world.sched.calls("scancel") == []
    assert not Path("/tmp/hpcb-pwned").exists()


async def test_the_index_placeholder_follows_the_batch_template_rules(world):
    refused = await _submit(world.app, command='python3 run.py --seed "{index}"', array="0-3", confirm_spend=True)
    assert refused.phase == "refused" and "inside quotes" in (refused.notice or ""), refused
    out = await _confirmed(world.app, command="echo seed {index}", array="0-3")
    env = {"PATH": os.environ["PATH"], "HOME": str(world.tmp / "home"), "SLURM_JOB_ID": out.job.native_id,
           "SLURM_ARRAY_JOB_ID": out.job.native_id, "SLURM_ARRAY_TASK_ID": "2"}
    p = subprocess.run([_BASH, out.job.script_path], capture_output=True, text=True, env=env, timeout=30)
    assert "seed 2" in p.stdout.splitlines(), p.stdout + p.stderr     # the task's own index, as data
    assert (Path(out.job.script_path).parent / "exit_code.2").read_text().strip() == "0"


async def test_job_sh_is_written_once_and_its_hash_is_on_the_record(world):
    from hpc_bridge import ledger_session

    out = await _confirmed(world.app, command="echo frozen")
    path = Path(out.job.script_path)
    assert path.is_file() and path.parent.parent == Path(world.app.scratch_root) / "jobs", path
    assert hashlib.sha256(path.read_bytes()).hexdigest() == out.job.script_hash
    assert world.sched.job(out.job.native_id)["script_path"] == str(path)
    row = ledger_session.ledger_of(world.app).job(out.job.job_id)
    assert row["script_hash"] == out.job.script_hash
    from hpc_bridge import sched_channel, sched_jobs

    with pytest.raises(sched_channel.JobRefusal, match="exists"):
        await sched_jobs.write_job_script(world.app, out.job.job_id, "#!/bin/bash\necho tampered\n")
    assert hashlib.sha256(path.read_bytes()).hexdigest() == out.job.script_hash   # written once: never replaced


async def test_the_command_cannot_add_directives_to_the_header(world):
    out = await _confirmed(world.app, command="#SBATCH --account=evil\n#SBATCH -p other\necho hi")
    script = world.sched.job(out.job.native_id)["script"]
    from tests.fake_sched import _directives

    header = _directives(script, "#SBATCH")
    assert "--account=evil" not in header and "other" not in header, header
    assert world.sched.job(out.job.native_id)["account"] != "evil"


# ---- promotion, arrays, exhaustion -------------------------------------------------------------------------------------

async def test_promotion_carries_the_sessions_cwd_and_env(world):
    """submit_job(command, session_id=s): the job cd's to the session's cwd, sources its env and writes its exit code
    (PSI/J's rule) — run here under bash as the scheduler would."""
    work = world.tmp / "home" / "work"
    work.mkdir(parents=True)
    sd = Path(world.app.scratch_root) / "sessions" / "dev"
    sd.mkdir(parents=True)
    (sd / ".cwd").write_text(str(work) + "\n")
    (sd / ".env").write_text("export HPCB_PROMO=carried\n")
    out = await _confirmed(world.app, command="pwd; echo $HPCB_PROMO; exit 3", session_id="dev")
    env = {"PATH": os.environ["PATH"], "HOME": str(world.tmp / "home"), "SLURM_JOB_ID": out.job.native_id}
    p = subprocess.run([_BASH, out.job.script_path], capture_output=True, text=True, env=env, timeout=30)
    assert p.stdout.splitlines()[:2] == [str(work), "carried"], p.stdout + p.stderr
    rc = list(Path(out.job.script_path).parent.glob("exit_code*"))
    assert rc and rc[0].read_text().strip() == "3", rc


async def test_an_arrays_worst_case_is_every_task_not_the_throttle(world):
    out = await _submit(world.app, command="sleep 60", array="0-19%4")
    assert out.terms.tasks == 20 and out.terms.throttle == 4, out.terms
    assert out.terms.worst_case == pytest.approx(84.0), out.terms        # 20 × 4 units × 1.05 h, not 4 × …
    assert "20" in (out.terms.basis or "") and out.envelope.cap >= 84.0
    capped = await _submit(world.app, command="sleep 60", array="0-19%4", envelope={"cap": 100, "max_jobs": 10},
                           confirm_spend=True)
    assert capped.phase in ("needs_confirmation", "refused") and "max_jobs" in (capped.notice or ""), capped
    assert world.sched.calls("sbatch") == []


async def test_an_exhausted_envelope_asks_and_submits_nothing(world):
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 3600", envelope={"cap": 5})
    again = await _submit(world.app, command="sleep 3600", confirm_spend=True)
    assert again.phase == "needs_confirmation" and again.reason == "envelope_exhausted", again
    assert again.envelope.remaining == pytest.approx(0.8) and "4.2" in (again.notice or ""), again
    assert len(world.sched.calls("sbatch")) == 1
    raised = await _submit(world.app, command="sleep 3600", envelope={"cap": 9}, confirm_spend=True)
    assert raised.phase in ("queued", "running") and raised.envelope.cap == pytest.approx(9.0), raised
    st = await server._status(world.app, out.envelope.envelope_id)
    assert st.envelope.envelope_id == out.envelope.envelope_id      # the user's yes raised THIS envelope's cap


async def test_a_block_confirmed_under_an_open_envelope_is_reserved_against_it(world):
    """The envelope binds everything hpc-bridge starts: a compute block confirmed while it is open is admitted against
    it (its worst case reserved) — refused when it does not fit, asked as for a job."""
    from hpc_bridge import server

    await _confirmed(world.app, command="sleep 3600", envelope={"cap": 4.5})      # 4 of 4.5 held by the job
    st = await server._ensure_endpoint_up(world.app, "compute", confirm_spend=True, partition="main")
    assert st.status == "needs_confirmation" and "envelope" in (st.notice or "").lower(), st
    assert "compute" not in world.app.shapes or not world.app.shapes["compute"].spend_confirmed


# ---- the tool surface ----------------------------------------------------------------------------------------------

async def test_status_and_cancel_read_job_and_envelope_ids_and_refuse_others(world):
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 60")
    job = await server._status(world.app, out.job.job_id)
    env = await server._status(world.app, out.envelope.envelope_id)
    assert job.job.job_id == out.job.job_id and env.envelope.envelope_id == out.envelope.envelope_id
    assert (job.kind, env.kind) == ("job", "envelope") and job.batch_id is None, (job, env)
    from hpc_bridge.models import BatchStatus

    assert isinstance(job, BatchStatus) and isinstance(env, BatchStatus)    # one model: structured output survives
    from hpc_bridge import server as srv

    tool = next(t for t in await srv.mcp.list_tools() if t.name == "status")
    assert tool.outputSchema and "kind" in tool.outputSchema.get("properties", {}), tool.outputSchema
    bad = await server._status(world.app, "job-zzz")
    assert bad.phase == "refused", bad
    unknown = await server._cancel(world.app, "env-000000000000", "abort")
    assert unknown.status == "refused", unknown
    names = {t.name for t in await server.mcp.list_tools()}
    assert "submit_job" in names and len(names) == 23, sorted(names)   # swarm phase 3 adds assign_node; report_issue;
    # consolidation Stage 3 took the endpoint handoff's tool away; node_telemetry; wait_for; transfer_file


def test_minimum_charges_are_a_catalog_fact():
    from hpc_bridge.catalog.entry import partitions_raw_problems

    shape = PartitionShape.model_validate({"name": "preempt", "kind": "whole_node", "min_charge_h": 2})
    assert shape.min_charge_h == 2.0
    assert PartitionShape.model_validate({"name": "x", "min_charge_h": "soon"}).min_charge_h is None   # lenient
    assert partitions_raw_problems({"defaults": {"partitions": [{"name": "p", "min_charge_h": 2}]}}) == []


def test_the_journal_records_one_meter_tick_per_status(tmp_path, monkeypatch):
    """The harness grades 'one sacct call per tick' from the journal's `meter.tick` rows."""
    from hpc_bridge import meter

    path = tmp_path / "journal.jsonl"
    monkeypatch.setenv("HPC_BRIDGE_JOURNAL", str(path))
    meter.journal_tick(envelope_id="env-000000000001", jobs=2, sacct_calls=1, source="sacct")
    rows = [json.loads(x) for x in path.read_text().splitlines()]
    assert rows[-1]["event"] == "meter.tick" and rows[-1]["sacct_calls"] == 1, rows


# ---- the one spend system, steps 1 and 2 (vault `Planned/One spend system.md` §6; the user's D4 of 2026-12-21) -------

def test_one_billed_figure_per_row_says_where_it_comes_from():
    """Step 1: ONE function gives a row's billed figure and its basis (meter.billed). Once a row ended, the scheduler's
    reading; while it runs, the larger of that reading and its clock (D4), labelled — never past its walltime, never
    above what it holds; a row nothing has read: not known, its worst case held; a reservation charged its worst case at
    its close: that, labelled so. Red on 6e32375 (no meter.billed)."""
    from hpc_bridge import meter

    t0 = 1_800_000_000.0
    run = {"state": "running", "rate": 4.0, "tasks": 1, "walltime_s": 3600, "charged": 1.0, "committed": 3.2,
           "meter_source": "sacct", "metered_at": t0}
    b = meter.billed(run, t0 + 30)                       # within the reading's minute: the reading stands
    assert (b.amount, b.basis, b.read_at, b.reading) == (1.0, "scheduler", t0, 1.0), b
    b = meter.billed(run, t0 + 1800)                     # 30 min on, unread: its clock — 1.0 + 4/h × 0.5 h
    assert (b.amount, b.basis, b.reading) == (pytest.approx(3.0), "clock", 1.0), b
    b = meter.billed(run, t0 + 5 * 3600)                 # never past its walltime: 4/h × 1 h
    assert (b.amount, b.basis) == (pytest.approx(4.0), "clock"), b
    done = {**run, "state": "done", "charged": 2.5, "committed": 0.0}
    b = meter.billed(done, t0 + 5 * 3600)                # ended: the scheduler's word, final
    assert (b.amount, b.basis, b.final) == (2.5, "scheduler", True), b
    unread = {"state": "queued", "rate": 4.0, "worst_case": 4.2, "meter_source": "none"}
    b = meter.billed(unread, t0)
    assert (b.amount, b.basis) == (None, "worst_case"), b
    res = {"state": "done", "charged": 4.2, "committed": 0.0, "meter_source": "reservation"}
    b = meter.billed(res, t0)
    assert (b.amount, b.basis, b.final) == (4.2, "worst_case", True), b
    swarm = {"state": "running", "rate": 4.0, "walltime_s": 3600, "worst_case": 4.2, "meter_source": "none"}
    assert meter.billed(swarm, t0, start=None, start_read=True).amount == 0.0    # its own look: not started
    b = meter.billed(swarm, t0 + 900, start=t0, start_read=True)                 # 15 min since the start it read
    assert (b.amount, b.basis) == (pytest.approx(1.0), "clock"), b


@pytest.mark.parametrize("counts,charged,committed,ended_as,billed", [
    # its only reading found it waiting: what came after is not known, so up to what it holds, or no figure at all
    ({"PENDING": 1}, 0.0, 4.2, "ended", (4.2, "worst_case")),
    ({"PENDING": 10}, 0.0, 42.0, "ended", (42.0, "worst_case")),
    # read running with nothing billed yet (its first second), or one task of it: it had started, and the reading stands
    # for one that was over within the minute
    ({"RUNNING": 1}, 0.0, 4.2, "ended", (0.0, "scheduler")),
    ({"RUNNING": 1, "PENDING": 9}, 0.1, 41.9, "ended", (0.1, "scheduler")),
    # an earlier run of it was billed, and it waited to run again: it had started, the reading stands
    ({"PENDING": 1}, 0.5, 4.2, "ended", (0.5, "scheduler")),
    # the scheduler's last word: cancelled with no start, nothing billed and nothing more to bill
    ({"CANCELLED": 1}, 0.0, 0.0, "cancelled", (0.0, "scheduler")),
    # still in the queue: nothing billed so far
    ({"PENDING": 1}, 0.0, 4.2, "queued", (0.0, "scheduler")),
])
@pytest.mark.parametrize("source", ["pool_block", "campaign_block", "submit_job"])
def test_a_reading_made_while_the_job_waited_says_nothing_of_what_came_after(source, counts, charged, committed,
                                                                             ended_as, billed):
    """A job that is over, whose only reading found it in the queue, may have started since: that reading's 0 is not
    what it billed. A block's row then says at most what it holds, a job's that it is not known. The state the reading
    found decides (`array_counts`), never its 0: a job read running can have billed nothing yet."""
    from hpc_bridge import meter

    t0 = 1_800_000_000.0
    row = {"id": "job-1", "source": source, "state": ended_as, "native_id": "1001", "rate": 4.0, "tasks": 1,
           "walltime_s": 3600, "worst_case": 4.2, "charged": charged, "committed": committed, "metered_at": t0,
           "array_counts": json.dumps(counts), "meter_source": "unlisted" if ended_as == "ended" else "sacct",
           "ended_at": None if ended_as == "queued" else t0 + 30}
    amount, basis = billed
    if source == "submit_job" and basis == "worst_case":
        amount = None
    b = meter.billed(row, t0 + 3600)
    assert (b.amount, b.basis, b.final) == (amount, basis, ended_as == "cancelled"), b


@pytest.mark.parametrize("ended_after_h,billed", [(0.5, 2.1), (13.0, 4.1)])
def test_a_block_over_long_after_it_was_read_running_has_its_clock_to_its_end(ended_after_h, billed):
    """Not that reading's figure as the scheduler's word: at its rate from there to its end, at most its walltime."""
    from hpc_bridge import meter

    t0 = 1_800_000_000.0
    row = {"id": "job-1", "source": "pool_block", "state": "ended", "native_id": "1001", "rate": 4.0, "tasks": 1,
           "walltime_s": 3600, "worst_case": 4.2, "charged": 0.1, "committed": 4.1, "metered_at": t0,
           "run_started_at": t0, "run_counted_s": 0.0, "array_counts": '{"RUNNING": 1}', "meter_source": "walltime",
           "ended_at": t0 + ended_after_h * 3600}
    b = meter.billed(row, t0 + 20 * 3600)
    assert (b.amount, b.basis, b.final) == (pytest.approx(billed), "clock", False), b


@pytest.mark.parametrize("read,counts,billed", [
    (None, {}, (4.2, "worst_case")),                 # never read
    (-60, {"PENDING": 1}, (4.2, "worst_case")),      # read waiting, then let go of: it may run since
    (+60, {"PENDING": 1}, (0.0, "scheduler")),       # read waiting after that: nothing billed so far
    (-60, {"RUNNING": 1}, (0.0, "scheduler")),       # read in its first second: what it was read at
])
def test_a_block_let_go_of_that_may_still_run_is_never_said_to_be_free(read, counts, billed):
    """A stop could not cancel its job, or a switch let go of it: the row is live, and what it billed is as unknown as
    that of one that is over, until a reading made since says."""
    from hpc_bridge import meter

    t0 = 1_800_000_000.0
    row = {"id": "job-1", "source": "pool_block", "state": "queued", "native_id": "1001", "rate": 4.0, "tasks": 1,
           "walltime_s": 3600, "worst_case": 4.2, "charged": 0.0, "committed": 4.2, "released_at": t0,
           "metered_at": None if read is None else t0 + read, "array_counts": json.dumps(counts),
           "meter_source": "squeue"}
    b = meter.billed(row, t0 + 3600)
    assert (b.amount, b.basis, b.final) == (*billed, False), b


async def test_the_envelope_spends_its_rows_billed_figures_labelled_and_says_when_the_meter_read(world, monkeypatch):
    """Step 1: the envelope's `spent` sums its rows' ONE billed figures (each job's `billed`, with its basis) and says
    when the meter last read the accounting; a job running past that reading counts its clock (D4) — `spent_clock` says
    how much — and spent + committed + remaining stays the cap. Red on 6e32375 (spent was the accounting's alone, and
    nothing said when it was read or which figure it was)."""
    from hpc_bridge import governance, ledger_session, sched_channel, server

    out = await _confirmed(world.app, command="sleep 3600", envelope={"cap": 20})
    world.sched.set(out.job.native_id, state="RUNNING", elapsed=900, billing=4)
    e = (await server._status(world.app, out.envelope.envelope_id)).envelope
    assert e.read_at is not None and e.spent_clock == 0.0 and e.spent == pytest.approx(1.0), e   # 4/h × 0.25 h
    [j] = e.jobs
    assert (j.billed, j.billed_basis) == (pytest.approx(1.0), "scheduler") and j.read_at is not None, j
    later = time.time() + 1800                                   # 30 min on, and nothing has read it since
    monkeypatch.setattr(sched_channel, "_now", lambda: later)
    e = governance.envelope_info(world.app, ledger_session.ledger_of(world.app).envelope(out.envelope.envelope_id))
    [j] = e.jobs
    assert (j.billed, j.billed_basis, j.charged) == (pytest.approx(3.0), "clock", pytest.approx(1.0)), j
    assert e.spent == pytest.approx(3.0) and e.spent_clock == pytest.approx(2.0), e
    assert e.spent + e.committed + e.remaining == pytest.approx(e.cap), e
    # for an instant the caller names, its jobs' figures are for that instant too: they sum to its spent (red on
    # c6fdee72: each job's was for now)
    e = governance.envelope_info(world.app, ledger_session.ledger_of(world.app).envelope(out.envelope.envelope_id), now=later - 900)
    assert e.spent == pytest.approx(2.0) and [j.billed for j in e.jobs] == [pytest.approx(e.spent)], e


async def test_an_unread_tick_never_stops_a_running_array_s_clock(world, monkeypatch):
    """A tick the accounting did not answer (`missing`), or where only squeue lists the job (`squeue`), counts no
    task: it keeps the array's counts as last read, as it keeps what it charged and when it was read — so its clock
    (D4: the tasks running at the last reading) runs on. Red on c6fdee72: the counts were overwritten with none, the
    clock stopped, and `spent` fell back to the last reading's figure."""
    from hpc_bridge import governance, ledger_session, meter, sched_channel, server

    out = await _confirmed(world.app, command="sleep 3600", array="0-3", envelope={"cap": 100})
    native = out.job.native_id
    tasks = world.sched.job(native)["tasks"]
    for i in range(4):
        tasks["state"][str(i)], tasks["elapsed"][str(i)] = "RUNNING", 900
    world.sched.set(native, tasks=tasks, billing=4)
    first = (await server._status(world.app, out.job.job_id)).job
    assert first.billed == pytest.approx(4.0) and first.array_counts == {"RUNNING": 4}, first      # 4 × 4/h × 0.25 h
    led = ledger_session.ledger_of(world.app)
    at = time.time() + 1800
    monkeypatch.setattr(sched_channel, "_now", lambda: at)
    for view in (meter.SchedView(source="sacct", error="the accounting did not answer"),
                 meter.SchedView(source="sacct", ok=True, live_read=True, live={native: "RUNNING"})):
        row = led.job(out.job.job_id)
        r = meter.job_reading(row, view)
        assert governance.record_reading(led, row, r, at) and r.source in ("missing", "squeue"), r
        j = governance.job_info(led.job(out.job.job_id), world.app)
        assert j.meter_source == r.source and j.array_counts == {"RUNNING": 4}, j
        assert (j.billed, j.billed_basis) == (pytest.approx(12.0), "clock"), j       # 4.0 + 4 × 4/h × 0.5 h


async def _block_in_envelope(world, *, up: bool):
    """A job's envelope open, then the compute block confirmed inside it: its `pool_block` reservation (4.2: 4/h × 1 h
    and the 3 min a facility may bill past it) on the block's own job, which has run 15 minutes, its node `up` or never
    heard from."""
    out = await _confirmed(world.app, command="sleep 3600", envelope={"cap": 100})
    st = await node_block.yes(world, partition="main", walltime="01:00:00")
    if up:
        assert (await node_block.came_up(world, st)).status == "up"
    else:
        world.sched.set(st.block_job_id, state="RUNNING", start_time=time.time())
    node_block.ran(world, st.block_job_id, 900, billing=4)
    return out, st.block_job_id


def _reservation(world) -> dict:
    from hpc_bridge import ledger_session

    [r] = [j for j in ledger_session.ledger_of(world.app).jobs() if j.get("source") == "pool_block"]
    return r


async def test_a_linked_block_reservation_is_metered_and_a_stop_charges_what_it_billed(world):
    """Step 2: once a block's job is linked to its reservation, the meter reads it as it reads a job — the envelope
    says what the block billed — and a stop no longer charges its worst case: the stop's own last read, after the
    release, settles it at what the scheduler says it ran. Red on 6e32375 (never read; its worst case, 4.2, charged at
    the stop)."""
    from hpc_bridge import server

    out, blk = await _block_in_envelope(world, up=True)
    e = (await server._status(world.app, out.envelope.envelope_id)).envelope
    r = _reservation(world)
    assert (r["native_id"], r["meter_source"], r["state"]) == (blk, "sacct", "running"), r
    assert r["charged"] == pytest.approx(1.0) and e.spent == pytest.approx(1.0), (r, e)   # the block's 15 min; the
    world.sched.set(blk, state="COMPLETED", elapsed=1200)                                 # job is still queued
    st = await server._stop_endpoint(world.app, jobs="cancel")
    assert st.status in ("down", "draining"), st
    r = _reservation(world)
    assert r["meter_source"] == "sacct" and r["state"] == "done", r                 # the scheduler's, never "reservation"
    assert (r["charged"], r["committed"]) == (pytest.approx(4 * 1200 / 3600, abs=1e-4), 0.0), r
    e = (await server._status(world.app, out.envelope.envelope_id)).envelope
    assert e.spent == pytest.approx(4 * 1200 / 3600, abs=1e-3) and e.spent_worst_case == 0.0, e


async def test_a_block_whose_node_never_answered_is_charged_what_the_job_its_stop_cancelled_ran(world):
    """The stop's own cancel ends its job, and the stop's last read settles its reservation at what the scheduler says
    it ran (15 min at 4/h), never at its worst case (4.2)."""
    from hpc_bridge import server

    out, blk = await _block_in_envelope(world, up=False)
    await server._stop_endpoint(world.app, jobs="cancel")
    r = _reservation(world)
    assert (r["state"], r["meter_source"], r["native_id"]) == ("cancelled", "sacct", blk), r
    assert r["charged"] == pytest.approx(1.0, abs=0.01), r
    e = (await server._status(world.app, out.envelope.envelope_id)).envelope
    assert e.spent_worst_case == 0.0 and e.spent == pytest.approx(1.0, abs=0.01), e


async def test_a_block_that_never_ran_holds_nothing_after_its_stop_is_confirmed(world):
    """Its job was cancelled in the queue, by somebody else, before the stop looked: nothing is charged, and what the
    yes to it added to the budget goes with it."""
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 3600", envelope={"cap": 100})
    blk = (await node_block.yes(world, partition="main", walltime="01:00:00")).block_job_id
    assert _reservation(world)["committed"] == pytest.approx(4.2), _reservation(world)
    world.sched.set(blk, state="CANCELLED", elapsed=0)
    st = await server._stop_endpoint(world.app, jobs="cancel")
    assert st.status == "down", st
    r = _reservation(world)
    assert (r["native_id"], r["committed"], r["charged"] or 0.0) == (blk, 0.0, 0.0), r
    e = (await server._status(world.app, out.envelope.envelope_id)).envelope
    assert (e.committed, e.spent) == (0.0, 0.0), e


async def test_after_a_stop_a_metered_block_reservation_keeps_its_envelope_draining_until_a_reading_settles_it(world):
    """Review of #426, F2 (R2): the stop cancels the block's job, and its own last read still lists it on its way out
    (COMPLETING), so its reservation is still live: its envelope stays `draining` — never `closed` while it holds a live
    reservation (`governance.keeps_open`) — and what still bills names it. A later reading that finds it ended settles it at what it ran, and the envelope
    closes. Red on 6e32375 (its worst case charged at the stop, `closed`) and on 2c54d41 (`closed` while it ran)."""
    from hpc_bridge import ledger_session, server

    out, blk = await _block_in_envelope(world, up=True)
    await server._status(world.app, out.envelope.envelope_id)               # linked and read: running 15 min
    world.sched.set(out.job.native_id, state="COMPLETED", elapsed=60)       # its job is over: the block is left
    world.sched.knob(cancel_lag=1000)                                       # a scancel'd job stays listed a while
    await server._stop_endpoint(world.app, jobs="cancel")
    assert any(blk in call for call in world.sched.calls("scancel")), world.sched.calls("scancel")   # released
    led = ledger_session.ledger_of(world.app)
    r = _reservation(world)
    assert (r["state"], r["sched_state"], r["meter_source"]) == ("running", "COMPLETING", "sacct"), r
    assert led.envelope(out.envelope.envelope_id)["state"] == "draining"
    st = await server._status(world.app, out.envelope.envelope_id)          # still on its way out
    assert st.envelope.state == "draining" and r["id"] in (st.notice or "").split("What still bills: ")[-1], st
    # the user's own cancel agrees (review of #426, n2): `draining`, naming the reservation — never `down`
    c = await server._cancel(world.app, out.envelope.envelope_id, "drain")
    assert c.status == "draining" and r["id"] in (c.notice or ""), c
    assert "Nothing of it can bill now" not in (c.notice or ""), c.notice
    world.sched.set(blk, cancel_reads=0)                                    # it ended
    st = await server._status(world.app, out.envelope.envelope_id)
    r = _reservation(world)
    assert st.envelope.state == "closed" and (r["state"], r["committed"]) == ("cancelled", 0.0), (st.envelope, r)
    assert r["charged"] == pytest.approx(1.0) and st.envelope.spent_worst_case == 0.0, r     # what it ran: 15 min


def _pbs_block(app, sched, *, state: str, elapsed: int = 0):
    """An envelope (cap 20 node-hours) on the fake PBS world holding a compute block's reservation (4.2) linked to its
    block's job — PENDING (queued), or RUNNING `elapsed` seconds. (the ledger, the envelope's id, the job's, now)."""
    from hpc_bridge import governance, sched_channel
    from hpc_bridge.ledger import Owner

    led = governance._ledger(app)
    now = time.time()
    eid = "env-0000000000a1"
    led.add_envelope(eid, facility=sched_channel.facility_key(app), account=None, unit="node-hours", cap=20.0,
                     deadline=now + 3600, approved_by=app.session_token, owner=Owner.here(),
                     endpoint_id=app.state.endpoint_id, now=now - 60)
    blk = sched.add_job(name="parsl.pbs.1", state=state, timelimit_min=60, elapsed=elapsed,
                        **({"start_time": now - elapsed} if state == "RUNNING" else {}))
    led.reserve_job(eid, "job-0000000000b1", session=app.session_token, worst_case=4.2, source="pool_block",
                    native_id=blk, state="queued", walltime_s=3600, rate=4.0, now=now - 60)
    return led, eid, blk, now


async def test_a_queued_block_reservation_released_on_pbs_without_history_ends_and_its_envelope_closes(
        pbs, monkeypatch):
    """Review of #426, G1 (X1): a block linked while still queued, read queued, then released by a stop on a PBS server
    that keeps no job history: every later reading finds it missing, and nothing ended it — its envelope stayed
    `draining` for ever, every connect's catch-up read it again, and its whole cap counted against
    HPC_BRIDGE_ENVELOPE_MAX. Now an OK reading whose live listing answered and lists it no more, its envelope admitting
    no more, ends it (unconfirmed, `released`), its hold kept as last read (its worst case), and the envelope closes.
    Red on 1f84576."""
    from hpc_bridge import governance, sched_channel
    from hpc_bridge.ledger import job_hold

    led, eid, blk, now = _pbs_block(pbs.app, pbs.sched, state="PENDING")
    await governance.tick(pbs.app)
    r = led.job("job-0000000000b1")
    assert (r["state"], r["meter_source"]) == ("queued", "qstat") and r["metered_at"], r
    pbs.sched.knob(no_history=True)                       # the stop's release qdel's the queued pilot: gone for good
    pbs.sched.set(blk, state="CANCELLED")
    governance.close_admission(pbs.app)
    assert led.envelope(eid)["state"] == "draining"
    monkeypatch.setattr(sched_channel, "_now", lambda: now + 300)  # five minutes on: well inside its walltime
    assert (await governance.tick(pbs.app)).ok
    r = led.job("job-0000000000b1")
    assert (r["state"], led.envelope(eid)["state"]) == ("ended", "closed"), (r, led.envelope(eid))
    assert (r["meter_source"], r["reason"]) == ("released", governance.RELEASED_GONE_REASON), r
    assert job_hold(r) == pytest.approx(4.2), r           # its hold as last read: its worst case, never less
    assert governance._stale_envelopes(led, sched_channel.facility_key(pbs.app), now + 900) == []
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "25 node-hours")
    assert governance._ceiling_room(pbs.app, [""], "node-hours")[1] == 0.0


async def test_the_users_cancel_of_an_envelope_holding_such_a_reservation_closes_it_and_says_so(pbs, monkeypatch):
    """Review of #426, G1 (X1b) and n2: neither cancel(env, "drain") nor "abort" could close that envelope, and the
    cancel answered `down`, "Nothing of it can bill now", while status named the reservation. Its cancel's own reading
    now ends the reservation, the envelope closes, and the answer agrees. Red on 1f84576."""
    from hpc_bridge import governance, sched_channel, sched_jobs

    led, eid, blk, now = _pbs_block(pbs.app, pbs.sched, state="PENDING")
    await governance.tick(pbs.app)
    pbs.sched.knob(no_history=True)
    pbs.sched.set(blk, state="CANCELLED")
    governance.close_admission(pbs.app)
    monkeypatch.setattr(sched_channel, "_now", lambda: now + 3 * 86400)
    res = await sched_jobs.cancel(pbs.app, eid, "abort")
    assert led.envelope(eid)["state"] == "closed" and res.status == "down", (led.envelope(eid), res)
    assert led.job("job-0000000000b1")["state"] == "ended"


async def test_a_released_block_reservation_is_ended_by_its_stop_time_plus_walltime_whatever_is_read(
        pbs, monkeypatch):
    """Review of #426, G1, the bound: a reservation a stop left to the meter is ended (unconfirmed, `released`) at its
    stop's time plus its walltime and the grace at the latest, whether or not any reading lands — a block the stop
    released cannot run past that — so nothing keeps an envelope `draining`, nor its cap on the ceiling, for ever. Its
    hold stays as last read. Red on 1f84576 (held, `draining`, until a reading settled it)."""
    from hpc_bridge import governance, sched_channel, sched_jobs

    led, eid, _blk, now = _pbs_block(pbs.app, pbs.sched, state="RUNNING", elapsed=600)
    await governance.tick(pbs.app)
    assert led.job("job-0000000000b1")["state"] == "running"
    governance.close_admission(pbs.app)                          # the stop; from here no reading of the scheduler works
    pbs.sched.knob(qselect_fail=True)
    monkeypatch.setattr(sched_channel, "_now", lambda: now + 1800)  # inside its walltime: still held, still draining
    await sched_jobs.billing_jobs(pbs.app, reconcile=False)
    assert led.job("job-0000000000b1")["state"] == "running" and led.envelope(eid)["state"] == "draining"
    monkeypatch.setattr(sched_channel, "_now", lambda: now + 3600 + governance.RAN_OUT_GRACE_S + 120)
    await sched_jobs.billing_jobs(pbs.app, reconcile=False)
    r = led.job("job-0000000000b1")
    assert (r["state"], led.envelope(eid)["state"]) == ("ended", "closed"), (r, led.envelope(eid))
    assert (r["meter_source"], r["reason"]) == ("released", governance.RELEASED_PAST_REASON), r
    assert float(r["charged"]) + float(r["committed"]) >= 4.0, r   # its hold as last read, never less


def test_a_running_pbs_job_s_clock_counts_from_its_stime_not_its_lagging_used_walltime(tmp_path):
    """Review of #426, F1 (R1; the user's D4 as written: "nodes × the time since the start the scheduler reported"):
    PBS's used walltime lags its stime by minutes (the Aurora S2 gap). One qstat read — stime 22 min ago, used walltime
    9 min, 4/h — read through the meter's own parse and recorder: the row keeps the start (`run_started_at`, and the
    run time the reading charged), so its billed figure is its clock from that start, 4/h × 22 min, labelled — not the
    lagging 0.6 — as a swarm's job's is; capped at its walltime and its hold. Red on 6e32375 and 2c54d41 (0.6)."""
    from hpc_bridge import governance, meter
    from hpc_bridge.ledger import Ledger, Owner

    now = time.time()
    stime = time.strftime(meter.PBS_TIME, time.gmtime(now - 22 * 60))
    q = {"timestamp": int(now), "Jobs": {"5001.pbs": {
        "Job_Name": "hpcb-job-000000000001", "job_state": "R", "queue": "workq", "stime": stime,
        "Resource_List": {"walltime": "01:00:00", "nodect": 1, "ncpus": 4},
        "resources_used": {"walltime": "00:09:00"}}}}
    view = meter.parse_pbs(f"{meter.QSTAT_MARK}\n{json.dumps(q)}\nHPCB_QSTAT_RC=0\n{meter.END_MARK}\n")
    led = Ledger.open(tmp_path)
    led.add_envelope("env-00000000000d", facility="fac", account=None, unit="node-hours", cap=100.0,
                     deadline=now + 3600, approved_by="s1", owner=Owner.here(), now=now - 3600)
    led.reserve_job("env-00000000000d", "job-000000000001", session="s1", worst_case=4.2, rate=4.0, walltime_s=3600,
                    native_id="5001", state="queued", now=now - 3600)
    j = led.job("job-000000000001")
    assert governance.record_reading(led, j, meter.job_reading(j, view), now)
    j = led.job("job-000000000001")
    b = meter.billed(j, now + 30)
    assert (b.amount, b.basis, b.reading) == (pytest.approx(4 * 22 / 60, abs=0.01), "clock", pytest.approx(0.6)), b
    assert j["charged"] == pytest.approx(0.6) and j["run_started_at"] == pytest.approx(now - 22 * 60, abs=1.0), j
    swarm = meter.billed(j, now + 30, start=now - 22 * 60, start_read=True)   # a swarm's job: the same figure
    assert b.amount == pytest.approx(swarm.amount, abs=0.05), (b, swarm)
    assert meter.billed(j, now + 5 * 3600).amount == pytest.approx(4.0)       # never past its walltime: 4/h × 1 h
    # its walltime ran out with nobody looking, and no reading has said since what it came to: not its first minutes
    led.update_job("job-000000000001", state="ended", sched_state="ENDED", meter_source=governance.RAN_OUT,
                   ended_at=now + 2 * 3600)
    for source in ("submit_job", "adopt"):
        led.update_job("job-000000000001", source=source)
        b = meter.billed(led.job("job-000000000001"), now + 5 * 3600)
        assert (b.amount, b.basis, b.reading) == (pytest.approx(4.0), "clock", pytest.approx(0.6)), (source, b)
    led.update_job("job-000000000001", state="done", sched_state="COMPLETED", committed=0.0, charged=1.5)
    assert meter.billed(led.job("job-000000000001"), now + 60).amount == pytest.approx(1.5)   # ended: the reading


def test_a_metered_block_reservation_would_fit_at_what_it_charged_an_unlinked_one_at_its_worst_case(tmp_path):
    """Step 2: whether a reading could make room (`governance._fits_at_last_charge`: a transient `busy`, not
    envelope_exhausted) counts a block reservation the meter reads at what it charged, as it counts a job — and one with
    no job linked at its worst case. Red on 6e32375 (every block reservation at its worst case)."""
    from hpc_bridge import governance
    from hpc_bridge.ledger import Ledger, Owner

    now = time.time()
    led = Ledger.open(tmp_path)
    led.add_envelope("env-00000000000c", facility="fac", account=None, unit="billing units", cap=5.0,
                     deadline=now + 3600, approved_by="s1", owner=Owner.here(), now=now - 3600)
    led.reserve_job("env-00000000000c", "job-00000000000c", session="s1", worst_case=4.2, source="pool_block",
                    now=now - 3600)
    e = led.envelope("env-00000000000c")
    assert not governance._fits_at_last_charge(led, e, 3.5)                     # 4.2 + 3.5 over 5: no reading frees it
    led.update_job("job-00000000000c", native_id="5001", state="running", sched_state="RUNNING", charged=1.0,
                   committed=3.2, meter_source="sacct", metered_at=now)
    assert governance._fits_at_last_charge(led, e, 3.5)                         # 1.0 charged + 3.5: a reading may free it


_ = (asyncio, re)
