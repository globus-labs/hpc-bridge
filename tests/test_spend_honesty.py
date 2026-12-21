"""Fix PR A of the 2026-12 code review ("spend honesty"): a bill or spend figure must never understate, and "not known"
beats a wrong 0. One section per finding (the review's SUMMARY.md Tier 1, #1–#9 minus #7), each written from its
hermetic probe and run red on main at d10391c first.

- #1 (slice 3 C1): `session_spend` read 0.0 on every billed result unless HPC_BRIDGE_CHARGE_FACTOR was set, and no
  facility sets it. It read null ("not known") from here; since the user's decision of 2026-12-06, its node-hours,
  with `session_spend_unit` beside it (tests/test_session_spend_units.py) — never a 0 that reads as free.
- #2 (slice 6 C2): submit_job(adopt=…) of a job with no time limit reserved 0, freeing envelope room while it ran.
- #3 (slice 6 C3): the handoff's worst case ignored drain_period (the pool's formula had the fix).
- #4 (slice 6 C1): on PBS, cancel('job-…', 'drain') ran qdel and killed a running job.
- #5 (slice 6 C5): a campaign opened on a dead session's envelope skipped HPC_BRIDGE_ENVELOPE_MAX.
- #6 (slice 6 C6): an adopted job took the envelope's deadline, so the user's own earlier job was cancelled at it.
- #8 (slice 2 C3): the per-task ceiling returned 124 but never killed the command.
- #9 (slice 4 E2): the canary's nvidia-smi and qstat -f had no time limit, so a hung one made each fresh check take
  its whole walltime, past the client's wait.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from hpc_bridge import config, cost
from hpc_bridge.context import AppCtx, ShapeRuntime
from hpc_bridge.models import EndpointStatus, PartitionShape, ShellOutcome
from hpc_bridge.profile import Profile
from tests.fake_sched import FakeSched
from tests.fakes import FakeFacility
from tests.test_batch_phase2a import WORKQ, _app, _confirmed, _new_session

_BASH = shutil.which("bash")
pytestmark = [pytest.mark.skipif(_BASH is None, reason="needs bash")]


# ---- #1: session_spend says "not known", never a wrong 0 ------------------------------------------------------------

def _billed_hour(monkeypatch, app: AppCtx, nodes: int = 4) -> ShapeRuntime:
    """A billable block of `nodes` nodes, warm for one hour on the spend clock."""
    clock = {"t": 1000.0}
    monkeypatch.setattr(cost.time, "monotonic", lambda: clock["t"])
    rt = ShapeRuntime(user_endpoint_config={"nodes_per_block": nodes, "provider_type": "SlurmProvider"})
    app.shapes["compute"] = rt
    cost._settle_billing(rt, app, "warm")
    clock["t"] += 3600
    return rt


def test_1_charge_factor_is_not_known_unless_configured(monkeypatch):
    monkeypatch.delenv("HPC_BRIDGE_CHARGE_FACTOR", raising=False)
    assert config.charge_factor() is None
    monkeypatch.setenv("HPC_BRIDGE_CHARGE_FACTOR", "2.5")
    assert config.charge_factor() == 2.5
    monkeypatch.setenv("HPC_BRIDGE_CHARGE_FACTOR", "0")      # local dev, said explicitly: free
    assert config.charge_factor() == 0.0
    monkeypatch.setenv("HPC_BRIDGE_CHARGE_FACTOR", "lots")   # not a number: not known, never 0
    assert config.charge_factor() is None


def test_1_a_billed_block_with_no_charge_factor_reads_its_node_hours_never_0(monkeypatch):
    # (it read null — not known — from 0.1.28; node-hours since the user's decision of 2026-12-06: test_session_spend_units)
    monkeypatch.delenv("HPC_BRIDGE_CHARGE_FACTOR", raising=False)
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=config.charge_factor())
    _billed_hour(monkeypatch, app)                           # 4 nodes, warm 1 h
    assert cost._total_session_spend(app) == pytest.approx(4.0)
    said = json.loads(cost.with_session_spend(app, ShellOutcome(phase="complete", block_state="warm")).model_dump_json())
    assert said["session_spend"] == pytest.approx(4.0) and said["session_spend_unit"] == "node-hours"
    assert json.loads(EndpointStatus(status="up", block_state="warm").model_dump_json())["session_spend"] is None


def test_1_it_stays_its_node_hours_after_the_block_is_released(monkeypatch):
    monkeypatch.delenv("HPC_BRIDGE_CHARGE_FACTOR", raising=False)
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=config.charge_factor())
    rt = _billed_hour(monkeypatch, app)
    cost._settle_billing(rt, app, "cold")                    # banked: the clock stops, the hour stays held
    assert rt.warm_since is None and cost._total_session_spend(app) == pytest.approx(4.0)


def test_1_a_configured_factor_prices_the_node_hours(monkeypatch):
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=2.0)
    _billed_hour(monkeypatch, app)
    assert cost._total_session_spend(app) == pytest.approx(8.0)   # 4 nodes × 1 h × 2.0


def test_1_nothing_billed_is_a_known_zero(monkeypatch):
    monkeypatch.delenv("HPC_BRIDGE_CHARGE_FACTOR", raising=False)
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=config.charge_factor())
    login = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"})
    app.shapes["login"] = login
    cost._settle_billing(login, app, "warm")                 # the free login shape never starts the clock
    assert cost._total_session_spend(app) == 0.0


async def test_1_a_warm_billed_block_says_its_spend_is_node_hours_not_a_free_tier(monkeypatch):
    from tests.test_mep_server import _app as _mep_app
    from tests.test_mep_server import _connect, _ensure_endpoint_up

    app = _mep_app()
    await _connect(app, monkeypatch)
    res = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    assert res.status == "up" and res.session_spend and res.session_spend_unit == "node-hours", res
    assert "counts node-hours" in (res.notice or "") and "not a free tier" in (res.notice or ""), res.notice


# ---- #2 and #6: submit_job(adopt=…) — a job with no time limit, and no envelope deadline ----------------------------

@pytest.fixture
def world(tmp_path):
    sched = FakeSched(tmp_path / "sched", user="u")
    return SimpleNamespace(tmp=tmp_path, sched=sched, app=_app(tmp_path, sched))


def _unlimited(monkeypatch):
    """The fake prints TimeLimit as HH:MM:SS: rewritten to Slurm's UNLIMITED on the way back to jobs' own reader — on
    scontrol's own output, before `_req_cmd` joins its records onto one line (`| tr`)."""
    from hpc_bridge import jobs

    real = jobs._req_cmd
    sed = " | sed 's/TimeLimit=[^ ]*/TimeLimit=UNLIMITED/'"

    def cmd(sched: str) -> str:
        out = real(sched)
        assert sched == "pbs" or " | tr " in out, out   # never a silent no-op if the read's shape changes
        return out.replace(" | tr ", f"{sed} | tr ", 1)

    monkeypatch.setattr(jobs, "_req_cmd", cmd)


@pytest.mark.slow
async def test_2_adopting_a_job_with_no_time_limit_never_frees_envelope_room(world, monkeypatch):
    """Round 1 held it to the envelope's deadline; round 2 (item 1) refuses it — either way the room it holds as a job
    hpc-bridge did not start is never given back."""
    from hpc_bridge import jobs, server

    out = await _confirmed(world.app, command="sleep 60", partition="main", envelope={"cap": 400})
    eid = out.envelope.envelope_id
    # the user's own job, started outside hpc-bridge, no time limit, running 10 min at 4 billing units an hour
    nid = world.sched.add_job(name="mine", state="RUNNING", elapsed=600, billing=4, timelimit_raw="UNLIMITED",
                              partition="main", reason="None")
    before = await server._status(world.app, eid)
    _unlimited(monkeypatch)
    await jobs.submit_job(world.app, adopt=nid, confirm_spend=True)
    after = await server._status(world.app, eid)
    # (0.01: the fake's elapsed stands still while the real clock moves between the two reads; the bug freed 96)
    assert after.envelope.remaining <= before.envelope.remaining + 0.01, (before.envelope, after.envelope)


@pytest.mark.slow
async def test_6_an_adopted_job_carries_no_envelope_deadline_and_is_never_cancelled_by_it(world, monkeypatch):
    from hpc_bridge import jobs

    out = await _confirmed(world.app, command="sleep 60", partition="main",
                           envelope={"cap": 400, "deadline_hours": 2, "at_deadline": "abort"})
    eid = out.envelope.envelope_id
    nid = world.sched.add_job(name="mine", state="PENDING", reason="Priority", billing=4, timelimit_min=60,
                              partition="main")
    ad = await jobs.submit_job(world.app, adopt=nid, confirm_spend=True)
    row = next(j for j in world.app.ledger.jobs(envelope_id=eid) if j.get("native_id") == nid)
    assert row["deadline"] is None and row["unheld"], row            # the truth: it carries no --deadline
    assert "no envelope deadline" in (ad.notice or "").lower(), ad.notice
    real_now = jobs._now
    monkeypatch.setattr(jobs, "_now", lambda: real_now() + 2 * 3600 + 3700)   # past the deadline and its walltime
    world.app.machine = "otherhpc"                                   # (b) a stop bound to another facility
    listed = [j["native_id"] for j in await jobs.billing_jobs(world.app)]
    world.app.machine = "fakehpc"
    assert nid in listed, listed                                      # it can still bill: it is still listed
    await jobs.tick(world.app, envelope_ids=[eid])                    # (a) the deadline's abort
    assert world.sched.job(nid)["state"] == "PENDING", world.sched.calls("scancel")   # the user's job runs on
    assert [nid] not in [c[1:] for c in world.sched.calls("scancel")]


# ---- #3: the handoff's worst case counts drain_period ----------------------------------------------------------------

_DRAIN_TEMPLATE = """engine:
  type: GlobusComputeEngine
  max_workers_per_node: 1
  job_status_kwargs:
    max_idletime: {{ max_idletime|default(240) }}
@@DRAIN@@
  provider:
    type: SlurmProvider
    partition: {{ partition }}
    account: {{ account }}
    walltime: {{ walltime|default("01:00:00") }}
    nodes_per_block: {{ nodes_per_block|default(1) }}
    init_blocks: {{ init_blocks|default(0) }}
    min_blocks: {{ min_blocks|default(0) }}
    max_blocks: {{ max_blocks|default(1) }}
"""
_RENDERED_DRAIN = ("{% if drain_period is defined and drain_period %}\n  drain_period: {{ drain_period | int }}\n"
                   "{% endif %}")
_MC = PartitionShape(name="mc", kind="whole_node", cores=4, billing={"cpu": 1.0}, min_charge_h=2.0)


def _handoff_terms(tmp_path, wire, drain_line=_RENDERED_DRAIN, hours=24.0):
    from hpc_bridge import handoff

    app = _app(tmp_path, FakeSched(tmp_path / "sched", user="u"), partitions=[_MC])
    plan = handoff.Plan(wire=wire, hb=wire, template=_DRAIN_TEMPLATE.replace("@@DRAIN@@", drain_line), access="mep",
                        scheduler="slurm")
    handoff._facts(plan)
    return handoff.terms_of(app, plan, hours)


_WIRE = {"partition": "mc", "account": "a", "walltime": "12:00:00", "max_blocks": 1, "init_blocks": 0,
         "min_blocks": 0, "max_idletime": 7200}


def test_3_the_handoffs_worst_case_counts_the_drain_cycle(tmp_path):
    from hpc_bridge import pool

    t = _handoff_terms(tmp_path, {**_WIRE, "drain_period": 60})
    # each busy block drains 60 s after it starts and parsl starts the next for the queued work: each is charged the
    # queue's 2 h minimum — the pool's own bound for the same block
    want = pool.worst_case(max_blocks=1, rate=t.rate, walltime_s=12 * 3600, idle_s=7200, min_charge_h=2.0,
                           horizon_s=24 * 3600, drain_s=60, scheduler="slurm", after=1)
    assert t.worst_case >= want - 1e-6, (t.worst_case, want, t.basis)
    assert "drain" in t.basis, t.basis


def test_3_with_no_drain_period_the_figure_is_not_lowered(tmp_path):
    t = _handoff_terms(tmp_path, dict(_WIRE), drain_line="")    # a template that renders no drain_period
    # the bound the handoff stated before this fix: max_blocks × rate × (hours × min ÷ min(idle, walltime) + the last)
    old = 1 * t.rate * (24 * 2.0 / 2.0 + 12.0)
    assert t.worst_case >= old - 1e-6, (t.worst_case, old, t.basis)


def test_3_a_drain_period_the_template_hides_is_unbounded_under_a_minimum_charge(tmp_path):
    from hpc_bridge import handoff

    with pytest.raises(handoff.HandoffRefusal) as e:   # built from what only the facility's endpoint knows
        _handoff_terms(tmp_path, {**_WIRE, "drain_period": 60}, drain_line="  drain_period: {{ _GC.env.DRAIN }}")
    assert e.value.reason == "unbounded" and "drain_period" in str(e.value), e.value


def test_3_a_drain_period_the_template_computes_is_counted_as_it_renders(tmp_path):
    """Jinja's boolean default renders the config's 60 (a falsy one would be 30): counted as rendered. (The regex
    reader could not read `default(30, true)` and refused the terms as unbounded.)"""
    from hpc_bridge import pool

    t = _handoff_terms(tmp_path, {**_WIRE, "drain_period": 60},
                       drain_line="  drain_period: {{ drain_period | default(30, true) }}")
    want = pool.worst_case(max_blocks=1, rate=t.rate, walltime_s=12 * 3600, idle_s=7200, min_charge_h=2.0,
                           horizon_s=24 * 3600, drain_s=60, scheduler="slurm", after=1)
    assert "drain_period" in t.basis and t.worst_case >= want - 1e-6, (t.worst_case, want, t.basis)


def test_3_polaris_renders_the_configs_drain_period_or_none():
    """ALCF's published Polaris template writes `drain_period: {{ drain_period | default() }}`: Jinja's empty default
    renders nothing (YAML null: no drain) — so the config's value, or none."""
    from hpc_bridge import handoff, template_render

    text = json.loads((Path(__file__).parent / "mep_fixtures" / "polaris-2026-11-30.json").read_text())[
        "user_config_template"]
    wire = {"queue": "debug", "account": "a"}
    assert handoff.read(template_render.render(text, {**wire, "drain_period": 60}), "drain_period", None) == 60
    assert handoff.read(template_render.render(text, wire), "drain_period", None) is None


# ---- #4: on PBS, drain cancels only what has not started ------------------------------------------------------------

@pytest.fixture
def pbs(tmp_path):
    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u")
    return SimpleNamespace(tmp=tmp_path, sched=sched, app=_app(tmp_path, sched, scheduler="pbs", partitions=[WORKQ]))


@pytest.mark.slow
async def test_4_pbs_drain_leaves_a_running_job_running(pbs):
    from hpc_bridge import server

    out = await _confirmed(pbs.app, command="sleep 3600", partition="workq", envelope={"cap": 50})
    nid = out.job.native_id.split(".")[0]
    pbs.sched.set(nid, state="RUNNING", elapsed=60)
    res = await server._cancel(pbs.app, out.job.job_id, "drain")
    assert pbs.sched.job(nid)["state"] == "RUNNING", (pbs.sched.calls("qdel"), res.notice)
    assert res.status == "draining" and "abort" in (res.notice or ""), res


@pytest.mark.slow
async def test_4_pbs_drain_cancels_a_queued_job(pbs):
    from hpc_bridge import server

    out = await _confirmed(pbs.app, command="sleep 3600", partition="workq", envelope={"cap": 50})
    nid = out.job.native_id.split(".")[0]
    res = await server._cancel(pbs.app, out.job.job_id, "drain")
    assert pbs.sched.job(nid)["state"] == "CANCELLED", (pbs.sched.calls("qdel"), res.notice)


@pytest.mark.slow
async def test_4_pbs_drain_of_an_array_cancels_its_queued_subjobs_only(pbs):
    from hpc_bridge import server

    out = await _confirmed(pbs.app, command="sleep 3600", partition="workq", array="1-4", envelope={"cap": 50})
    nid = out.job.native_id.split(".")[0].split("[")[0]
    tasks = pbs.sched.job(nid)["tasks"]
    tasks["state"]["1"] = "RUNNING"
    pbs.sched.set(nid, tasks=tasks)
    await server._cancel(pbs.app, out.job.job_id, "drain")
    states = pbs.sched.job(nid)["tasks"]["state"]
    assert states["1"] == "RUNNING" and {states[k] for k in ("2", "3", "4")} == {"CANCELLED"}, (
        states, pbs.sched.calls("qdel"))


# ---- #5: a campaign's yes on a dead session's envelope is held to the operator's ceiling ----------------------------

@pytest.mark.slow
async def test_5_a_campaign_rebinding_a_dead_sessions_envelope_respects_the_ceiling(tmp_path, monkeypatch):
    from tests.test_campaign_phase3a import _new_app, _open, _opened, _world

    w = _world(tmp_path)
    first = await _opened(w.app, envelope={"deadline_hours": 24, "cap": 1000})
    eid = first.envelope.envelope_id
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "1500")
    w2 = _new_app(w)
    out = await _open(w2.app, envelope={"deadline_hours": 24, "cap": 2000}, confirm_spend=True)
    assert out.phase == "refused" and out.reason == "envelope_ceiling", out
    assert "HPC_BRIDGE_ENVELOPE_MAX" in (out.notice or ""), out.notice
    assert w2.app.ledger.envelope(eid)["cap"] == 1000.0


@pytest.mark.slow
async def test_5_the_jobs_path_refuses_the_same_yes(world, monkeypatch):
    from hpc_bridge import server

    out = await _confirmed(world.app, command="sleep 60", partition="main", envelope={"cap": 5})
    eid = out.envelope.envelope_id
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "10")
    app2 = _new_session(world)
    j = await server._submit_job(app2, command="sleep 60", partition="main", walltime="01:00:00",
                                 envelope={"cap": 1000}, confirm_spend=True)
    assert j.phase == "refused" and j.reason == "envelope_ceiling", j
    assert app2.ledger.envelope(eid)["cap"] == 5.0


# ---- #8: the per-task ceiling kills the command ----------------------------------------------------------------------

@pytest.mark.slow
def test_8_the_ceiling_kills_the_command_it_cuts(tmp_path, monkeypatch):
    pytest.importorskip("globus_compute_sdk")
    if shutil.which("timeout") is None:
        pytest.skip("needs coreutils timeout (the worker's kill)")
    from hpc_bridge.runner import GlobusRunner

    class _Capture:
        def __init__(self):
            self.fns = []

        def submit(self, fn, **kw):   # the task as the worker runs it: the function, called with its arguments
            self.fns.append(lambda: fn(**kw))

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("GC_TASK_SANDBOX_DIR", str(tmp_path))
    ex = _Capture()
    runner = GlobusRunner("eid", executor_factory=lambda: ex, walltime=1.0)
    marker = tmp_path / "survived"
    runner.submit(f"sleep 3; echo alive > {marker}")
    started = time.monotonic()
    res = ex.fns[-1]()
    assert res.returncode == 124, res
    assert time.monotonic() - started < 10
    time.sleep(3.5)
    assert not marker.exists(), "the command ran on after its 124"


def test_8_a_command_inside_its_ceiling_is_untouched(tmp_path, monkeypatch):
    pytest.importorskip("globus_compute_sdk")
    from hpc_bridge.runner import GlobusRunner

    class _Capture:
        def __init__(self):
            self.fns = []

        def submit(self, fn, **kw):   # the task as the worker runs it: the function, called with its arguments
            self.fns.append(lambda: fn(**kw))

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("GC_TASK_SANDBOX_DIR", str(tmp_path))
    ex = _Capture()
    GlobusRunner("eid", executor_factory=lambda: ex, walltime=30.0).submit(
        "printf '%s\\n' \"it's {x}\" \"${HOME:+set}\"; echo err >&2; exit 3")
    res = ex.fns[-1]()
    assert res.returncode == 3 and res.stdout == "it's {x}\nset\n" and res.stderr.endswith("err\n"), res


# ---- #9: the canary's slow reads are cut, so a hung one cannot hold the check past its wait --------------------------

def _hung(bin_dir: Path, name: str) -> None:
    p = bin_dir / name
    p.write_text("#!/bin/sh\nexec sleep 20\n")
    p.chmod(0o755)


def _canary_beside_a_control(tmp_path: Path, tools: Path, **env: str) -> tuple[float, str]:
    """The canary with `tools` first on PATH, and, started with it, a control: the same canary without them. Returns
    how much longer the first took than the control — what `tools` cost it, on the same machine at the same moment —
    and its output. Measured on a fixed wall instead, a loaded machine's own slowness had failed these tests (r2_3's
    7 s at a load of 60, 2026-12-08: a quick canary took 2.2 s there). Both take `python` from a stub that answers at
    once: the canary's interpreter reads are not what these tests are about, and on a loaded machine they were the
    slowest part of it."""
    import concurrent.futures

    from hpc_bridge import runner

    stub = tmp_path / "stub"
    stub.mkdir()
    (stub / "python").write_text("#!/bin/sh\nexit 0\n")
    (stub / "python").chmod(0o755)
    base = {k: v for k, v in os.environ.items() if not k.startswith(("CUDA_", "ROCR_", "ZE_", "SLURM_", "PBS_"))}

    def run(name: str, path: str) -> tuple[float, str]:
        (tmp_path / name).mkdir()
        started = time.monotonic()
        p = subprocess.run([_BASH, "-c", runner._CANARY_CMD], capture_output=True, text=True, timeout=60,
                           env={**base, **env, "PATH": f"{path}:{base['PATH']}", "TMPDIR": str(tmp_path / name),
                                "HOME": str(tmp_path / name)})
        assert "HPCB_M nproc" in p.stdout, p.stdout
        return time.monotonic() - started, p.stdout

    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        tried, control = pool.submit(run, "tried", f"{tools}:{stub}"), pool.submit(run, "control", str(stub))
        (took, out), (took_control, _) = tried.result(), control.result()
    return took - took_control, out


def _canary_with_hung(tmp_path: Path, *names: str) -> tuple[float, str]:
    """The canary as a PBS GPU worker runs it (no GPU variable set: nvidia-smi is asked), with `names` hanging: how
    much longer it took than the same canary with nothing hanging (`_canary_beside_a_control`)."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name in names:
        _hung(bin_dir, name)
    took, out = _canary_beside_a_control(tmp_path, bin_dir, PBS_JOBID="4242.pbsserver")
    assert "HPCB_JOB 4242.pbsserver" in out, out
    return took, out


@pytest.mark.slow
@pytest.mark.skipif(shutil.which("timeout") is None, reason="needs coreutils timeout (the reads' cap)")
def test_9_a_hung_nvidia_smi_cannot_hold_the_canary(tmp_path):
    from hpc_bridge import runner

    took, _out = _canary_with_hung(tmp_path, "nvidia-smi")
    # the canary's walltime is the client's 8 s wait less one, and its answer still has to travel back: its reads share
    # CANARY_READS_S (round 2: round 1 capped each read at 2 s) — the most a hung read adds to the canary's own time
    assert took < runner.CANARY_READS_S + 2.5, took


@pytest.mark.slow
@pytest.mark.skipif(shutil.which("timeout") is None, reason="needs coreutils timeout (the reads' cap)")
def test_9_a_hung_qstat_cannot_hold_the_canary(tmp_path):
    from hpc_bridge import runner

    took, out = _canary_with_hung(tmp_path, "qstat")
    assert took < runner.CANARY_READS_S + 2.5, took                   # the remaining walltime's read, and the memory's
    assert "HPCB_REMAINING \n" in out, out                            # not known: never a guess


# ======================================================================================================================
# Round 2: an independent review of this branch (its probes: scratchpad probes-a/)
# ======================================================================================================================

# ---- item 1: a job with no time limit is not adopted (the envelope cannot bound it) ----------------------------------

@pytest.mark.slow
async def test_r2_1_a_job_with_no_time_limit_is_refused_and_the_answer_says_how_to_bound_it(world, monkeypatch):
    from hpc_bridge import jobs

    out = await _confirmed(world.app, command="sleep 60", partition="main",
                           envelope={"cap": 400, "deadline_hours": 2, "at_deadline": "abort"})
    eid = out.envelope.envelope_id
    nid = world.sched.add_job(name="mine", state="RUNNING", elapsed=600, billing=4, timelimit_raw="UNLIMITED",
                              partition="main", reason="None")
    _unlimited(monkeypatch)
    for yes in (False, True):
        ad = await jobs.submit_job(world.app, adopt=nid, confirm_spend=yes)
        notice = ad.notice or ""
        assert ad.phase == "refused" and ad.reason == "unbounded", ad
        assert "could not be read" in notice and f"scontrol update JobId={nid} TimeLimit=" in notice, notice
        assert f"scancel {nid}" in notice and "outside the envelope" in notice, notice
    assert not [j for j in world.app.ledger.jobs(envelope_id=eid) if j.get("native_id") == nid]
    assert world.sched.job(nid)["state"] == "RUNNING"


@pytest.mark.slow
async def test_r2_1_on_pbs_the_answer_names_qalter(pbs, monkeypatch):
    from hpc_bridge import jobs

    await _confirmed(pbs.app, command="sleep 60", partition="workq", envelope={"cap": 50})

    async def _no_walltime(app, natives):
        return {n: jobs._Request(native=n, rate=4.0, walltime_s=0.0, tasks=1, nodes=1, partition="workq",
                                 account=None, held=False, name="mine", state="RUNNING", elapsed_s=600.0)
                for n in natives}

    monkeypatch.setattr(jobs, "_read_requests", _no_walltime)
    ad = await jobs.submit_job(pbs.app, adopt="4242", confirm_spend=True)
    assert ad.phase == "refused" and ad.reason == "unbounded", ad
    assert "qalter -l walltime=" in (ad.notice or "") and "qdel 4242" in (ad.notice or ""), ad.notice


# ---- item 2: a slow but healthy scheduler read still fits; the canary's reads share a budget inside its walltime ----

def _slow_qstat(bin_: Path, delay_s: int) -> None:
    """A healthy `qstat -f` that takes `delay_s` (a loaded PBS server): a block started 10 min ago, 1 h walltime."""
    bin_.mkdir(parents=True, exist_ok=True)
    (bin_ / "qstat").write_text(f"#!/bin/sh\nsleep {delay_s}\necho '    stime = Wed Dec  2 10:00:00 2026'\n"
                                "echo '    Resource_List.walltime = 01:00:00'\n")
    (bin_ / "qstat").chmod(0o755)


def _path(bin_: Path) -> str:
    """`bin_` first, then the system's own commands — and coreutils `timeout` where this machine has one."""
    to = shutil.which("timeout")
    return ":".join([str(bin_)] + ([os.path.dirname(to)] if to else []) + ["/usr/bin", "/bin"])


@pytest.mark.slow
def test_r2_2_a_slow_but_healthy_qstat_still_gives_the_time_left(tmp_path):
    from hpc_bridge import session_shell
    from tests.test_remaining_walltime_portable import _gnu_like_date

    bin_ = tmp_path / "bin"
    _gnu_like_date(bin_, stime_epoch=int(time.time()) - 600)
    _slow_qstat(bin_, 3)
    p = subprocess.run([_BASH, "-c", session_shell.REMAINING_SH + '; echo "REM=[$__hb_rem]"'], capture_output=True,
                       text=True, timeout=60, env={"PATH": _path(bin_), "PBS_JOBID": "12.fakepbs",
                                                   "TMPDIR": str(tmp_path), "HOME": str(tmp_path)})
    left = p.stdout.strip().rsplit("REM=", 1)[-1].strip("[]")
    assert left and 2985 <= int(left) <= 3001, (left, p.stderr)


@pytest.mark.slow
def test_r2_2_the_canary_reads_a_slow_but_healthy_qstat_inside_its_walltime(tmp_path):
    from hpc_bridge import runner
    from tests.test_remaining_walltime_portable import _gnu_like_date

    bin_ = tmp_path / "bin"
    _gnu_like_date(bin_, stime_epoch=int(time.time()) - 600)
    # The reads' budget counts whole seconds (`date +%s`): a second that ticks between the budget's start and the read's
    # takes one off, so one read is promised CANARY_READS_S - 1 s, not CANARY_READS_S. This one takes a second less
    # than that, for a loaded machine (a 3 s qstat was cut whenever the tick fell there: ~2-5% of runs).
    _slow_qstat(bin_, runner.CANARY_READS_S - 2)
    # inside the canary's own walltime: what the slow read adds to the canary's time beside one with none
    # (`_canary_beside_a_control`) is inside the reads' budget — a whole canary held to 7 s was the machine's speed
    took, out = _canary_beside_a_control(tmp_path, bin_, PBS_JOBID="12.fakepbs")
    assert took < runner.CANARY_READS_S, took
    line = next(ln for ln in out.splitlines() if ln.startswith("HPCB_REMAINING"))
    assert 2985 <= int(line.split()[1]) <= 3001, out


# ---- item 3: a reader that outlives its kill cannot hold the canary ---------------------------------------------------

@pytest.mark.slow
def test_r2_3_a_reader_whose_helper_keeps_its_output_open_cannot_hold_the_canary(tmp_path):
    """The review's probe: nvidia-smi's helper leaves the process group and keeps stdout open, so a kill of the group
    never closes it (as a reader stuck in the driver keeps it). What the hung reader adds to the canary's own time
    (`_canary_beside_a_control`) is its reads' budget at most, as test_9's: a whole canary's 7 s had counted the
    canary's own time too (review round 1: about 4.1 s added, idle or loaded)."""
    import sys

    from hpc_bridge import runner

    bin_ = tmp_path / "bin"
    bin_.mkdir()
    (bin_ / "nvidia-smi").write_text(
        f"#!/bin/sh\n{sys.executable} -c 'import os, time; os.setsid(); time.sleep(15)' &\nexec sleep 30\n")
    (bin_ / "nvidia-smi").chmod(0o755)
    took, _out = _canary_beside_a_control(tmp_path, bin_)
    assert took < runner.CANARY_READS_S + 2.5, took                       # was 15.3 s


@pytest.mark.slow
def test_r2_3_a_kill_that_never_returns_cannot_hold_the_canary(tmp_path):
    """A `timeout` that never returns: what it does while it waits on a reader stuck in the driver (D state), which
    even KILL cannot end. What it adds to the canary's own time is its reads' budget at most (about 4.8 s)."""
    from hpc_bridge import runner

    bin_ = tmp_path / "bin"
    bin_.mkdir()
    for name in ("nvidia-smi", "timeout"):
        _hung(bin_, name)
    took, _out = _canary_beside_a_control(tmp_path, bin_)
    assert took < runner.CANARY_READS_S + 2.5, took


# ---- item 4: the free login shape is never killed at its ceiling ------------------------------------------------------

@pytest.mark.slow
def test_r2_4_the_login_shapes_ceiling_does_not_kill_its_command(tmp_path, monkeypatch):
    pytest.importorskip("globus_compute_sdk")
    from hpc_bridge.runner import GlobusRunner
    from hpc_bridge.shapes import shape_config

    class _Capture:
        def __init__(self):
            self.fns = []

        def submit(self, fn, **kw):   # the task as the worker runs it: the function, called with its arguments
            self.fns.append(lambda: fn(**kw))

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("GC_TASK_SANDBOX_DIR", str(tmp_path))
    ex = _Capture()
    runner = GlobusRunner("eid", executor_factory=lambda: ex, walltime=1.0, user_endpoint_config=shape_config("login"))
    marker = tmp_path / "finished"
    runner.submit(f"sleep 3; echo done > {marker}")    # a long pip install on the login node
    res = ex.fns[-1]()
    assert res.returncode == 124, res                    # the worker stopped waiting, as before this branch
    time.sleep(3.5)
    assert marker.exists(), "the login shape's command was killed at its ceiling"


def test_r2_4_the_running_notice_says_what_each_shape_does_at_its_ceiling():
    from hpc_bridge.notices.outcomes import _running_outcome

    app = AppCtx(facility=FakeFacility(), profile=Profile())
    login = _running_outcome(app, "t1", 280.0, kills=False).notice or ""
    assert "block walltime" not in login and "not killed" in login, login
    billed = _running_outcome(app, "t2", 3580.0).notice or ""
    assert "killed" in billed and "block walltime" in billed, billed


# ---- item 7: a drain cancels by name only what has not started --------------------------------------------------------

async def _unknown_fate(app, sched, *, partition: str, running: bool = True):
    """A job whose submit's answer never came back (`submit_unknown`, no native id), and which in fact went out and
    runs under its name hpcb-<job id>."""
    from hpc_bridge import batch

    out = await _confirmed(app, command="sleep 3600", partition=partition, envelope={"cap": 50})
    nid = out.job.native_id.split(".")[0].split("[")[0]
    if running:
        sched.set(nid, state="RUNNING", elapsed=60)
    batch.ledger_of(app).update_job(out.job.job_id, native_id=None, state="submit_unknown")
    sched.knob(hide_sacct=[nid])
    return out.job.job_id, nid


@pytest.mark.slow
async def test_r2_7_a_drain_never_cancels_a_running_job_of_unknown_fate_on_slurm(world):
    from hpc_bridge import server

    job_id, nid = await _unknown_fate(world.app, world.sched, partition="main")
    await server._cancel(world.app, job_id, "drain")
    assert world.sched.job(nid)["state"] == "RUNNING", world.sched.calls("scancel")


@pytest.mark.slow
async def test_r2_7_a_drain_never_cancels_a_running_job_of_unknown_fate_on_pbs(pbs):
    from hpc_bridge import server

    job_id, nid = await _unknown_fate(pbs.app, pbs.sched, partition="workq")
    await server._cancel(pbs.app, job_id, "drain")
    assert pbs.sched.job(nid)["state"] == "RUNNING", pbs.sched.calls("qdel")


@pytest.mark.slow
async def test_r2_7_a_drain_still_cancels_a_queued_job_of_unknown_fate(world):
    from hpc_bridge import server

    job_id, nid = await _unknown_fate(world.app, world.sched, partition="main", running=False)
    await server._cancel(world.app, job_id, "drain")
    assert world.sched.job(nid)["state"] == "CANCELLED", world.sched.calls("scancel")


# ---- item 5: a cut command is said to be cut, whatever its exit code; and after the service's window it ends --------

def test_r2_5_a_billed_command_records_when_it_must_be_over(tmp_path):
    from hpc_bridge import session_shell

    s = session_shell.Session("default", str(tmp_path / "root"))
    before = int(time.time())
    p = subprocess.run([_BASH, "-c", session_shell.wrap("echo hi", s, result_key="k1", kill_after_s=60.0)],
                       capture_output=True, text=True, timeout=30)
    assert p.returncode == 0, p.stderr
    until = int((tmp_path / "root/sessions/default/results/k1/until").read_text())
    assert before + 60 <= until <= int(time.time()) + 60 + 30, until


@pytest.mark.skipif(_BASH is None, reason="needs bash")
async def test_r2_5_past_its_window_a_cut_command_ends_with_its_cause(tmp_path, monkeypatch):
    """The command was cut at its ceiling (its shell killed before it could write rc) and the service's window has
    passed: poll_task by its Globus id ends, saying so, instead of "still pending" forever."""
    import uuid

    from hpc_bridge import batch, server
    from tests.test_batch_phase1 import _batch_app, _local_login

    root = tmp_path / "root"
    d = root / "sessions/default/results/k1"
    d.mkdir(parents=True)
    (d / "tail").write_text("step 1\nstep 2\n")
    (d / "until").write_text(f"{int(time.time()) - 5}\n")             # it can no longer be running
    monkeypatch.setattr(batch, "login_runner", _local_login(tmp_path))
    app, _rt, _runner = await _batch_app()
    tid = str(uuid.uuid4())
    batch.ledger_of(app).record_itask(tid, endpoint_id="fake-eid", shape="compute", session_id="default",
                                      result_key="k1", state_dir=str(root), handle=None)
    got = await server._poll_task(app, tid, 0)
    assert got.phase == "failed" and got.exit_code is None, got
    assert "ceiling" in (got.notice or "") and "step 2" in (got.stdout or ""), got
    (d / "until").write_text(f"{int(time.time()) + 600}\n")           # …while it still may be: still running
    again = await server._poll_task(app, tid, 0)
    assert again.phase == "running", again


# ======================================================================================================================
# Round 3: a short review of round 2 (its probes: scratchpad probes-a2/)
# ======================================================================================================================

_HAS_TIMEOUT = shutil.which("timeout") is not None


def _capture_runner(tmp_path, monkeypatch, **kw):
    pytest.importorskip("globus_compute_sdk")
    from hpc_bridge.runner import GlobusRunner

    class _Capture:
        def __init__(self):
            self.fns = []

        def submit(self, fn, **kw):   # the task as the worker runs it: the function, called with its arguments
            self.fns.append(lambda: fn(**kw))

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("GC_TASK_SANDBOX_DIR", str(tmp_path))
    ex = _Capture()
    return GlobusRunner("eid", executor_factory=lambda: ex, **kw), ex


# ---- item 1: the facility says a command was cut, and every path that hands back a result says so -------------------

@pytest.mark.slow
@pytest.mark.skipif(not _HAS_TIMEOUT, reason="needs coreutils timeout (the worker's kill)")
def test_r3_1_the_worker_marks_a_command_it_cut_and_the_result_says_so(tmp_path, monkeypatch):
    from hpc_bridge import dispatch

    runner, ex = _capture_runner(tmp_path, monkeypatch, walltime=1.0)
    runner.submit("echo epoch 1; sleep 3")
    res = ex.fns[-1]()
    assert res.returncode == 124 and "HPCB_CEILING_CUT" in res.stderr, res
    out = dispatch.complete_outcome(res, "warm")
    assert "Cut at its" in (out.notice or "") and "HPCB_CEILING_CUT" not in out.stderr_snippet, out


@pytest.mark.slow
@pytest.mark.skipif(not _HAS_TIMEOUT, reason="needs coreutils timeout (the worker's kill)")
def test_r3_1_a_command_that_ignores_term_is_killed_and_marked(tmp_path, monkeypatch):
    runner, ex = _capture_runner(tmp_path, monkeypatch, walltime=1.0)
    runner.submit("trap '' TERM; sleep 30")
    res = ex.fns[-1]()
    assert res.returncode == 137 and "HPCB_CEILING_CUT" in res.stderr, res


def test_r3_1_a_command_that_exits_124_itself_is_not_called_cut(tmp_path, monkeypatch):
    from hpc_bridge import dispatch

    runner, ex = _capture_runner(tmp_path, monkeypatch, walltime=30.0)
    runner.submit("exit 124")
    res = ex.fns[-1]()
    assert res.returncode == 124 and "HPCB_CEILING_CUT" not in res.stderr, res
    assert dispatch.complete_outcome(res, "warm").notice is None


async def test_r3_1_a_polled_cut_reaches_the_agent_as_a_cut(monkeypatch):
    """The review's probe: the only way a cut reaches the agent in production is a poll (the sync wait is shorter
    than any ceiling); the result carries the worker's marker."""
    from hpc_bridge.server import _ensure_endpoint_up, _poll_task, _run_shell
    from tests.test_server import _FakeRunner, _job_answer, _PendingFuture, _Res, _skew, _ssh_app

    class _R(_FakeRunner):
        def submit(self, command):
            self.commands.append(command)
            fut = _PendingFuture()
            self.futures.append(fut)
            return fut

    skew = _skew(monkeypatch)
    app = _ssh_app()
    # a brief sync-wait: it is a real wait on the event loop (runner.wait_result), and the task stays pending through it
    runner = _R("fake-eid", _Res(0, "", ""), canary_result=_job_answer("112"), walltime=1780.0, timeout=0.05)
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    assert (await _ensure_endpoint_up(app, confirm_spend=True)).status == "up"
    out = await _run_shell(app, "python train.py", agent_call=True)
    assert out.phase == "running", out
    skew[0] += 1782.0 - 120.0
    runner.futures[-1].finish(_Res(124, "epoch 41\n", "HPCB_CEILING_CUT 1780\n"))
    got = await _poll_task(app, out.task_id)
    assert got.exit_code == 124 and "Cut at its" in (got.notice or ""), got
    assert "HPCB_CEILING_CUT" not in (got.stderr_snippet or ""), got


async def test_r3_1_a_cut_read_back_by_its_globus_id_says_so(monkeypatch):
    import uuid

    from hpc_bridge import batch, row_engine, server
    from tests.test_batch_phase1 import _batch_app

    app, _rt, _runner = await _batch_app()
    tid = str(uuid.uuid4())
    batch.ledger_of(app).record_itask(tid, endpoint_id="fake-eid", shape="compute", session_id="default",
                                      result_key="k1", state_dir="/nowhere", handle=None)
    monkeypatch.setattr(batch, "lookup_client", lambda app, run=None: object())
    monkeypatch.setattr(row_engine, "collect_rest", lambda client, ids: {tid: row_engine.RestResult("success", result={
        "returncode": 124, "stdout": "epoch 41\n", "stderr": "HPCB_CEILING_CUT 1780\n"})})
    got = await server._poll_task(app, tid, 0)
    assert got.phase == "complete" and got.exit_code == 124 and "Cut at its" in (got.notice or ""), got


# ---- item 2: the canary reads qstat -f once; a skipped or cut nvidia-smi is unknown, never 0 GPUs --------------------

def _gpu_pbs_bin(tmp_path: Path, *, qstat_s: int, nvsmi: str = "ok") -> Path:
    from tests.test_remaining_walltime_portable import _gnu_like_date

    bin_ = tmp_path / "bin"
    _gnu_like_date(bin_, stime_epoch=int(time.time()) - 600)
    count = tmp_path / "qstat.calls"
    (bin_ / "qstat").write_text(f"#!/bin/sh\necho x >> {count}\nsleep {qstat_s}\n"
                                "echo '    stime = Wed Dec  2 10:00:00 2026'\necho '    Resource_List.mem = 64gb'\n"
                                "echo '    Resource_List.walltime = 01:00:00'\n")
    body = ("echo 'GPU 0: A100 (UUID: x)'\necho 'GPU 1: A100 (UUID: y)'\n" if nvsmi == "ok" else "exec sleep 20\n")
    (bin_ / "nvidia-smi").write_text("#!/bin/sh\n" + body)
    for f in ("qstat", "nvidia-smi"):
        (bin_ / f).chmod(0o755)
    return bin_


def _pbs_canary(tmp_path: Path, bin_: Path) -> tuple[float, str]:
    from hpc_bridge import runner

    started = time.monotonic()
    p = subprocess.run([_BASH, "-c", runner._CANARY_CMD], capture_output=True,
                       text=True, timeout=60, env={"PATH": _path(bin_), "PBS_JOBID": "12.fakepbs",
                                                   "TMPDIR": str(tmp_path), "HOME": str(tmp_path)})
    return time.monotonic() - started, p.stdout


@pytest.mark.slow
def test_r3_2_the_canary_reads_qstat_once_and_keeps_every_fact_of_a_slow_one(tmp_path):
    from hpc_bridge import runner

    # what the slow qstat adds to the canary's own time, beside one with none (`_canary_beside_a_control`): inside the
    # reads' budget. A whole canary held to 7 s had been the machine's own speed under load (2026-12-08).
    took, out = _canary_beside_a_control(tmp_path, _gpu_pbs_bin(tmp_path, qstat_s=2), PBS_JOBID="12.fakepbs")
    assert took < runner.CANARY_READS_S, took
    assert len((tmp_path / "qstat.calls").read_text().split()) == 1, "qstat -f was read more than once"
    rem = next(ln for ln in out.splitlines() if ln.startswith("HPCB_REMAINING")).split()
    assert len(rem) == 2 and 2985 <= int(rem[1]) <= 3001, out
    assert "HPCB_M pbs Resource_List.mem 64gb" in out, out
    assert "HPCB_M nvsmi 0" not in out, out                             # never a fabricated 0


@pytest.mark.slow
def test_r3_2_a_cut_nvidia_smi_reads_as_unknown_not_zero_gpus(tmp_path):
    _took, out = _pbs_canary(tmp_path, _gpu_pbs_bin(tmp_path, qstat_s=0, nvsmi="hung"))
    assert "HPCB_M nvsmi" not in out, out


# ---- item 3: a read is never skipped because mktemp failed ------------------------------------------------------------

def test_r3_3_a_tmpdir_that_does_not_exist_never_loses_the_read(tmp_path):
    from hpc_bridge import session_shell

    bin_ = tmp_path / "bin"
    bin_.mkdir()
    (bin_ / "squeue").write_text("#!/bin/sh\necho 1-02:00:00\n")
    (bin_ / "squeue").chmod(0o755)
    p = subprocess.run([_BASH, "-c", session_shell.REMAINING_SH + '; echo "REM=[$__hb_rem]"'], capture_output=True,
                       text=True, timeout=60, env={"PATH": _path(bin_), "SLURM_JOB_ID": "77",
                                                   "TMPDIR": str(tmp_path / "gone"), "HOME": str(tmp_path)})
    left = p.stdout.strip().rsplit("REM=", 1)[-1].strip("[]")
    assert left and int(left) >= 93600, (left, p.stderr)


# ---- items 4 and 5: a cut read's whole process group dies, and nothing of it is used --------------------------------

def _capped(script: str, tmp_path: Path, bin_: Path | None = None) -> subprocess.CompletedProcess:
    from hpc_bridge import session_shell

    path = _path(bin_) if bin_ is not None else _path(tmp_path)
    return subprocess.run([_BASH, "-c", session_shell.CAPPED_SH + script], capture_output=True, text=True,
                          timeout=60, env={"PATH": path, "TMPDIR": str(tmp_path), "HOME": str(tmp_path)})


@pytest.mark.slow
@pytest.mark.skipif(not _HAS_TIMEOUT, reason="needs coreutils timeout (its process group)")
def test_r3_4_a_reader_that_ignores_term_is_killed_not_orphaned(tmp_path):
    pidf = tmp_path / "rpid"
    _capped(f"__hb_reads_until=$(( $(date +%s) + 2 )); "
            f"__hb_capped sh -c 'trap \"\" TERM; echo $$ > {pidf}; sleep 30' >/dev/null; sleep 0.5", tmp_path)
    pid = int(pidf.read_text())
    try:
        os.kill(pid, 0)
        alive = True
        os.kill(pid, 9)
    except ProcessLookupError:
        alive = False
    assert not alive, "the TERM-ignoring reader outlived its cut"


@pytest.mark.slow
def test_r3_5_a_cut_read_gives_nothing_and_is_never_cached(tmp_path):
    from hpc_bridge import session_shell
    from tests.test_remaining_walltime_portable import _gnu_like_date

    bin_ = tmp_path / "bin"
    _gnu_like_date(bin_, stime_epoch=int(time.time()) - 600)
    (bin_ / "qstat").write_text("#!/bin/sh\necho '    Resource_List.walltime = 01:00:00'\n"
                                "printf '    stime = Wed Dec  2 10:00:00 20'\nexec sleep 30\n")
    (bin_ / "qstat").chmod(0o755)
    p = subprocess.run([_BASH, "-c", "__hb_reads_until=$(( $(date +%s) + 2 )); " + session_shell.REMAINING_SH
                        + '; echo "REM=[$__hb_rem]"'], capture_output=True, text=True, timeout=60,
                       env={"PATH": _path(bin_), "PBS_JOBID": "12.fakepbs", "TMPDIR": str(tmp_path),
                            "HOME": str(tmp_path)})
    assert p.stdout.strip().endswith("REM=[]"), p.stdout
    assert not list(tmp_path.glob("hpcb-*/end-*")), "a cut read's partial answer was cached for the block"


# ---- item 6: an env build keeps its kill at BUILD_S -------------------------------------------------------------------

@pytest.mark.slow
@pytest.mark.skipif(not _HAS_TIMEOUT, reason="needs coreutils timeout (the worker's kill)")
def test_r3_6_an_env_build_is_still_killed_at_its_walltime(tmp_path, monkeypatch):
    from hpc_bridge.envs import BUILD_UEC_KEY
    from hpc_bridge.shapes import shape_config

    runner, ex = _capture_runner(tmp_path, monkeypatch, walltime=1.0,
                                 user_endpoint_config={**shape_config("login"), BUILD_UEC_KEY: True})
    marker = tmp_path / "built"
    runner.submit(f"sleep 3; echo done > {marker}")
    res = ex.fns[-1]()
    time.sleep(3.5)
    assert res.returncode == 124 and not marker.exists(), res


# ---- item 7: a hand-submitted job with no time limit keeps the envelope's deadline ----------------------------------

@pytest.mark.slow
async def test_r3_7_a_hand_submitted_job_with_no_time_limit_is_bounded_by_the_envelopes_deadline(world, monkeypatch):
    from hpc_bridge import jobs, server
    from tests.test_batch_phase2a import _hand_script

    first = await _confirmed(world.app, command="sleep 60", partition="main",
                             envelope={"cap": 400, "deadline_hours": 2, "at_deadline": "abort"})
    eid = first.envelope.envelope_id
    _unlimited(monkeypatch)
    out = await server._run_shell(world.app, f"sbatch {_hand_script(world)}", shape="login", agent_call=True,
                                  confirm_spend=True)
    row = next(j for j in world.app.ledger.jobs(envelope_id=eid) if j.get("source") == "adopt")
    deadline = float(world.app.ledger.envelope(eid)["deadline"])
    # held to the envelope's deadline, and the abort ends it (not `unheld`); no scheduler enforces that deadline on
    # it, so the row carries none (the 2026-12 merge, item 6: it had carried the envelope's)
    assert row["deadline"] is None and not row["unheld"], row
    assert row["walltime_s"] >= deadline - time.time() - 120 and row["worst_case"] > 0, row
    assert "no time limit" in (out.notice or "") and "deadline" in (out.notice or ""), out.notice
    real_now = jobs._now
    monkeypatch.setattr(jobs, "_now", lambda: real_now() + 2 * 3600 + 60)
    await jobs.tick(world.app, envelope_ids=[eid])
    assert world.sched.job(row["native_id"])["state"] == "CANCELLED", world.sched.calls("scancel")


# ---- item 8: `until` only where the kill is really in place -----------------------------------------------------------

def test_r3_8_without_timeout_no_until_is_written(tmp_path):
    from hpc_bridge import session_shell

    nto = tmp_path / "nto"
    nto.mkdir()
    for t in ("mkdir", "cat", "base64", "tee", "tail", "date", "rm"):
        if (w := shutil.which(t)) is not None:
            (nto / t).symlink_to(w)
    s = session_shell.Session("default", str(tmp_path / "root"))
    p = subprocess.run([_BASH, "-c", session_shell.wrap("echo hi", s, result_key="k1", kill_after_s=60.0)],
                       capture_output=True, text=True, timeout=30, env={"PATH": str(nto), "HOME": str(tmp_path)})
    assert p.returncode == 0, p.stderr
    assert (tmp_path / "root/sessions/default/results/k1/rc").exists()
    assert not (tmp_path / "root/sessions/default/results/k1/until").exists()
