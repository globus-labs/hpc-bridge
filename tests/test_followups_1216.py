"""Follow-ups to the loaded-login fix (#372) and the PBS placement fix (#369), logged by their reviewers (2026-12-15).

(a) A stop's cancel reads the listing the cancel tool reads: on a PBS server without job history a qdel'd job vanishes
    from every listing, read `missing` for ever — `stop_endpoint(jobs="cancel")` answered `draining`, "call again until
    down", for ever, while SKILL.md promises `down` once the scheduler lists none of them.
(b) Two more reads the SDK's 2,001-line cut could lose: an adoption's read of the jobs' requests (up to READ_BATCH
    pretty-printed `qstat -f -F json`) and the swarm sweeper's lookup of live jobs by name. Each comes back on one line
    per job (PBS: reduced on the login node, as the meter's read is) and a cut answer says it was cut, never "none".
(c) A tick carries the facility and endpoint it began with: a `connect_facility` during it sends nothing for the first
    facility to the second's login channel (an at_deadline abort's scancel — Slurm's numeric ids could end an unrelated
    job there) and writes none of the second's rates or marks into the first's envelopes; it says so.
(d) A job.sh write a cold login worker never answered says so in plain words, never the cold login shape's
    "allocating nodes…".
"""
from __future__ import annotations

import asyncio
import copy
import json
import shutil
import time

import pytest

from hpc_bridge import governance, meter, sched_channel, sched_jobs, swarm_sched
from hpc_bridge.ledger import job_hold
from hpc_bridge.models import ShellOutcome
from tests.fake_sched import FakeSched
from tests.test_batch_phase2a import _confirmed, _ShellRunner, _submit
from tests.test_loaded_login_node import (  # noqa: F401 - fixtures
    _fake_cmd,
    _polaris_job,
    _queued_pbs,
    _run_node,
    _sdk_cut,
    _write_in,
    pbs,
    slurm,
)

_COLD = ShellOutcome(phase="cold_start", block_state="cold", est_wait_s=60, notice="allocating nodes…")
_NEEDS_BASH = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")


# ---- (a) the stop's cancel reaches `down` once the scheduler lists none of its jobs -----------------------------------

async def test_a_stops_cancel_of_a_job_pbs_lists_no_more_is_down_and_the_job_keeps_its_hold(pbs):  # noqa: F811
    """BEFORE: the qdel went, the job vanished (no history), every reading found it `missing` and kept it queued — the
    stop answered `draining`, "call stop_endpoint(jobs="cancel") again until it says down", on every call."""
    from hpc_bridge import server

    job, native = await _queued_pbs(pbs)
    led = governance._ledger(pbs.app)
    before = job_hold(led.job(job))
    pbs.sched.knob(no_history=True)
    st = await server._stop_endpoint(pbs.app, jobs="cancel")
    words = st.notice or ""
    assert any(native in c for c in pbs.sched.calls("qdel")), pbs.sched.calls("qdel")
    assert st.status == "down", st
    assert native in words and "lists it no more" in words and "call stop_endpoint" not in words, words
    row = led.job(job)
    assert row["state"] == "ended" and row["meter_source"] == "unlisted", row
    assert before > 0 and job_hold(row) == pytest.approx(before), (before, job_hold(row))   # its hold is kept


async def test_a_stops_cancel_of_a_job_still_listed_stays_draining(pbs):  # noqa: F811
    """The listing ends only what it no longer lists: a job still exiting after the qdel is not ended."""
    from hpc_bridge import server

    job, native = await _queued_pbs(pbs)
    pbs.sched.set(native.split(".")[0], state="RUNNING", elapsed=60, start_time=time.time() - 60)
    pbs.sched.knob(cancel_lag=60, no_history=True)
    st = await server._stop_endpoint(pbs.app, jobs="cancel")
    assert st.status == "draining" and native in (st.notice or ""), st
    assert governance._ledger(pbs.app).job(job)["state"] in ("running", "queued"), governance._ledger(pbs.app).job(job)


async def test_a_stops_cancel_whose_listing_failed_ends_nothing(pbs):  # noqa: F811
    from hpc_bridge import server

    job, _native = await _queued_pbs(pbs)
    pbs.sched.knob(no_history=True, qselect_fail=True)        # the scheduler cannot be read after the qdel
    st = await server._stop_endpoint(pbs.app, jobs="cancel")
    assert st.status == "draining", st
    assert governance._ledger(pbs.app).job(job)["state"] != "ended"


# ---- (d) a job.sh write a cold login worker never answered: plain words ------------------------------------------------

async def test_d_a_write_the_cold_login_worker_never_answered_never_says_allocating_nodes(pbs, monkeypatch):  # noqa: F811
    """BEFORE: "hpc-bridge's login channel did not answer (it came back cold_start: allocating nodes…)" — it read as a
    compute block being allocated."""
    from hpc_bridge import server

    first = await server._submit_job(pbs.app, command="hostname", partition="workq", walltime="01:00:00",
                                     envelope={"cap": 20})
    assert first.phase == "needs_confirmation", first
    real = sched_channel._login

    async def login(app, cmd):
        return _COLD if "HPCB_JOB_SH" in cmd else await real(app, cmd)

    monkeypatch.setattr(sched_channel, "_login", login)
    yes = await server._submit_job(pbs.app, command="hostname", partition="workq", walltime="01:00:00",
                                   envelope={"cap": 20}, confirm_spend=True)
    words = yes.notice or ""
    assert yes.phase == "busy" and yes.reason == "login_channel_busy", yes
    assert "allocating" not in words and "cold_start" not in words, words
    assert "its login worker has not answered a check yet" in words, words
    assert pbs.sched.calls("qsub") == []


# ---- (b) reads the SDK's 2,001-line cut could lose -----------------------------------------------------------------------

_SERVER = "polaris-pbs-01.hsn.cm.polaris.alcf.anl.gov"
_N = 40   # live jobs: ~80 pretty-printed lines each, ~3,200 in all — past the SDK's 2,001-line cut


def _pbs_node_of(tmp_path, state: str = "Q"):
    """A login node's PATH: a PBS whose user has _N live jobs (qstat prints each pretty, ~80 lines; several at once as
    one document), `python3` this test's own interpreter (a wrapper script, never a link)."""
    tmp_path.mkdir(exist_ok=True)
    jobs_ = {f"{9000000 + i}.{_SERVER}": _polaris_job(i, state) for i in range(_N)}
    for key, j in jobs_.items():   # (qstat ends its document with a newline)
        _write_in(tmp_path, f"{key.split('.')[0]}.json", json.dumps({"timestamp": 1797000000, "Jobs": {key: j}},
                                                                  indent=4) + "\n")
    _write_in(tmp_path, "all.json", json.dumps({"timestamp": 1797000000, "Jobs": jobs_}, indent=4) + "\n")
    _fake_cmd(tmp_path, "qselect", "".join(f"echo {k}\n" for k in jobs_))
    # one id: that job's document; several: all of them (the flags before the ids are skipped)
    _fake_cmd(tmp_path, "qstat", f'n=0; for a; do case "$a" in -*|json) ;; *) n=$((n+1)); last=$a;; esac; done\n'
                                 f'if [ "$n" -eq 1 ]; then cat "{tmp_path}/${{last%%.*}}.json"; '
                                 f'else cat "{tmp_path}/all.json"; fi\n')
    _fake_cmd(tmp_path, "python3", f'exec "{__import__("sys").executable}" "$@"\n')
    return tmp_path, list(jobs_)


def test_b_the_fixture_is_past_the_cut(tmp_path):
    from hpc_bridge.runner import SNIPPET_LINES

    node, _ids = _pbs_node_of(tmp_path)
    assert len((node / "all.json").read_text().splitlines()) > SNIPPET_LINES
    assert not any(p.is_symlink() for p in node.iterdir())


@pytest.mark.slow
@_NEEDS_BASH
async def test_b_an_adoptions_read_of_many_pbs_jobs_comes_back_whole_through_the_cut(pbs, tmp_path, monkeypatch):  # noqa: F811
    """BEFORE: READ_BATCH pretty-printed `qstat -f -F json`, ~80 lines a job — past ~26 jobs the SDK's cut took the
    read's head, and the first jobs read as "not described". AFTER: one line a job (reduced on the login node)."""
    node, ids = _pbs_node_of(tmp_path / "node")

    async def login(app, cmd):
        return ShellOutcome(phase="complete", block_state="warm", stdout=_sdk_cut(_run_node(cmd, node)))

    monkeypatch.setattr(sched_channel, "_login", login)
    got = await sched_channel._read_requests(pbs.app, ids)
    assert len(got) == _N and set(got) == set(ids), sorted(set(ids) - set(got))[:3]
    first = got[ids[0]]
    assert first.rate == 640.0 and first.nodes == 10 and first.walltime_s == 75 * 60 and first.account == "Diaspora"
    assert first.name == "hpcb-job-000000000000" and first.partition == "preemptable"


@_NEEDS_BASH
async def test_b_on_slurm_an_arrays_many_records_come_back_on_one_line(slurm, tmp_path, monkeypatch):  # noqa: F811
    node = tmp_path / "node"
    node.mkdir()
    recs = "".join(f"JobId={7000 + t} ArrayJobId=7000 ArrayTaskId={t} JobName=big JobState=RUNNING Reason=None "
                   "TimeLimit=01:00:00 NumNodes=1 NumCPUs=4 Partition=main Account=acct RunTime=00:01:00 "
                   "ReqTRES=cpu=4,mem=8G,node=1,billing=4\n" for t in range(3000))
    _write_in(node, "scontrol.out", recs)
    _fake_cmd(node, "scontrol", f'cat "{node}/scontrol.out"\n')

    async def login(app, cmd):
        return ShellOutcome(phase="complete", block_state="warm", stdout=_sdk_cut(_run_node(cmd, node)))

    monkeypatch.setattr(sched_channel, "_login", login)
    got = await sched_channel._read_requests(slurm.app, ["7000"])
    assert got["7000"].tasks == 3000 and got["7000"].rate == 4.0, got


async def test_b_a_cut_read_of_requests_says_it_was_cut_never_none(pbs, monkeypatch):  # noqa: F811
    async def login(app, cmd):   # what the cut leaves: the tail, its start marker gone
        return ShellOutcome(phase="complete", block_state="warm", stdout='{"Jobs":{}}\nHPCB_REQ_END\n')

    monkeypatch.setattr(sched_channel, "_login", login)
    with pytest.raises(meter.Cut, match="came back cut"):
        await sched_channel._read_requests(pbs.app, ["9000001.pbs"])


@_NEEDS_BASH
def test_b_the_swarms_lookup_by_name_of_many_pbs_jobs_comes_back_whole_through_the_cut(tmp_path):
    """BEFORE: the listing's head was cut away and `_parse_named` read it as not read (None): nothing was found by name.
    AFTER: one line, each job's name and state."""
    node, ids = _pbs_node_of(tmp_path, state="R")
    got = swarm_sched._parse_named("pbs", _sdk_cut(_run_node(swarm_sched._named_cmd("pbs"), node)))
    assert got is not None and len(got) == _N, got
    assert got[ids[3]] == ("hpcb-job-000000000003", "R")


@_NEEDS_BASH
def test_b_on_slurm_the_lookup_of_thousands_of_rows_comes_back_whole(tmp_path):
    _write_in(tmp_path, "squeue.out", "".join(f"{5000 + i}|hpcb-swm-{i:012x}|RUNNING\n" for i in range(3000)))
    _fake_cmd(tmp_path, "squeue", f'cat "{tmp_path}/squeue.out"\n')
    got = swarm_sched._parse_named("slurm", _sdk_cut(_run_node(swarm_sched._named_cmd("slurm"), tmp_path)))
    assert got is not None and len(got) == 3000 and got["5000"] == ("hpcb-swm-000000000000", "RUNNING")


def test_b_a_cut_lookup_by_name_says_it_was_cut_never_none_found():
    with pytest.raises(meter.Cut, match="came back cut"):
        swarm_sched._parse_named("pbs", '"job_state": "R"\n    }\n}\nHPCB_NAMES_END\n')
    assert swarm_sched._parse_named("pbs", "HPCB_NAMES_BEGIN\nHPCB_NAMES_END 0\n") == {}   # truly none: empty


# ---- (c) a tick carries the facility and endpoint it began with ---------------------------------------------------------

async def _past_deadline_abort(world):
    """A RUNNING job in an envelope whose deadline has passed with at_deadline abort: the next tick cancels it."""
    out = await _confirmed(world.app, command="sleep 3600", envelope={"cap": 20, "at_deadline": "abort"})
    world.sched.set(out.job.native_id, state="RUNNING", elapsed=60, start_time=time.time() - 60)
    eid = out.envelope.envelope_id
    led = governance._ledger(world.app)
    led.update_envelope(eid, deadline=time.time() - 1)
    return eid, out.job.native_id, led.envelope(eid)


def _facility_b(world):
    """Facility B: another Slurm whose own job carries the SAME numeric id as A's (Slurm numbers each cluster's jobs
    from its own counter), and a rebind to it as connect_facility makes one (its login shape afresh)."""
    sched_b = FakeSched(world.tmp / "sched_b", user="u")
    theirs = sched_b.add_job(name="unrelated", state="RUNNING", timelimit_min=60, elapsed=60)
    fac_b = copy.copy(world.app.facility)
    runner_b = _ShellRunner(sched_b, world.tmp / "home", "other-eid")
    sched_b.runner_b = runner_b   # what reached B's login channel, for a test to read (`runner_b.commands`)

    def rebind():
        app = world.app
        app.facility, app.machine = fac_b, "otherhpc"
        app.state.endpoint_id = "other-eid"
        app.shapes.clear()
        app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner_b

    return sched_b, theirs, rebind


def _untouched(world, sched_b, theirs, eid, before):
    assert sched_b.calls("scancel") == [], sched_b.calls("scancel")             # nothing of A's on B's login node
    assert sched_b.job(theirs)["state"] == "RUNNING"
    after = governance._ledger(world.app).envelope(eid)
    assert {k: after[k] for k in ("state", "metered_at", "unledgered", "spent")} == \
        {k: before[k] for k in ("state", "metered_at", "unledgered", "spent")}, (before, after)   # nothing written


@_NEEDS_BASH
async def test_c_a_rebind_during_the_ticks_read_sends_and_writes_nothing_for_the_facility_read(slurm, monkeypatch):  # noqa: F811
    """BEFORE: the read came back, the session was on B, and the tick went on: B's marks and rates into A's envelope,
    and the deadline's abort `scancel <A's id>` on B's login node — where that number is an unrelated job of B's."""
    eid, native, before = await _past_deadline_abort(slurm)
    sched_b, theirs, rebind = _facility_b(slurm)
    assert theirs == native.split(".")[0]                                       # the same number on both
    real = sched_channel._login

    async def login(app, cmd):
        out = await real(app, cmd)
        if meter.END_MARK in cmd:   # connect_facility(B) lands while A's read is out
            rebind()
        return out

    monkeypatch.setattr(sched_channel, "_login", login)
    t = await governance.tick(slurm.app, envelope_ids=[eid])
    _untouched(slurm, sched_b, theirs, eid, before)
    assert not t.ok and "endpoint changed meanwhile" in t.error, t
    assert slurm.sched.calls("scancel") == []                                   # nor on A's: the next tick on A acts


@_NEEDS_BASH
async def test_c_a_rebind_while_the_aborts_scancel_waits_for_the_lock_sends_it_nowhere(slurm, monkeypatch):  # noqa: F811
    """connect_facility holds app.lock; a tick does not. BEFORE: the abort's scancel waited for the lock, and went out
    on whatever was bound once it was free — B. AFTER: it goes on the login channel bound to A's endpoint, checked
    under the lock where it is dispatched: nothing is sent, and nothing more is written."""
    eid, _native, before = await _past_deadline_abort(slurm)
    sched_b, theirs, rebind = _facility_b(slurm)
    app = slurm.app
    read, held = asyncio.Event(), asyncio.Event()

    async def connect_b():   # a connect_facility(B): it takes the lock as A's read comes back, and re-binds under it
        await read.wait()
        async with app.lock:
            held.set()
            await asyncio.sleep(0.2)
            rebind()

    real = sched_channel._login

    async def login(a, cmd):
        out = await real(a, cmd)
        if meter.END_MARK in cmd:
            read.set()
            await held.wait()
        return out

    monkeypatch.setattr(sched_channel, "_login", login)
    other = asyncio.create_task(connect_b())
    t = await governance.tick(app, envelope_ids=[eid])
    await other
    _untouched(slurm, sched_b, theirs, eid, before)
    assert not t.ok and "endpoint changed meanwhile" in t.error, t


@_NEEDS_BASH
async def test_c_without_a_rebind_the_aborts_scancel_goes_on_the_endpoint_read(slurm):  # noqa: F811
    eid, native, _before = await _past_deadline_abort(slurm)
    t = await governance.tick(slurm.app, envelope_ids=[eid])
    assert t.ok, t
    assert any(native.split(".")[0] in c for c in slurm.sched.calls("scancel")), slurm.sched.calls("scancel")
    # the abort reads its own cancel's listing (#398 review round 2, C1): the job listed no more has ended, so the
    # envelope closes at once (it drained to closed at the next reading before)
    assert governance._ledger(slurm.app).envelope(eid)["state"] == "closed"


@_NEEDS_BASH
async def test_c_a_rebind_while_it_waits_its_turn_reads_nothing(slurm, monkeypatch):  # noqa: F811
    eid, _native, before = await _past_deadline_abort(slurm)
    sched_b, theirs, rebind = _facility_b(slurm)

    async def busy_then_rebound(app, wait_s):
        rebind()

    monkeypatch.setattr(sched_channel, "_login_free", busy_then_rebound)
    t = await governance.tick(slurm.app, envelope_ids=[eid], wait_s=30.0)
    assert sched_b.calls("sacct") == [] and sched_b.calls("squeue") == []        # B's scheduler is never read for A
    _untouched(slurm, sched_b, theirs, eid, before)
    assert not t.ok and "endpoint changed meanwhile" in t.error, t


async def test_b_a_cut_read_of_a_hand_submits_jobs_says_it_was_cut_and_keeps_the_hand_open(pbs, monkeypatch):  # noqa: F811
    """The same reads (`_req_cmd`) ride a hand submit's adoption (`reconcile_hand`). BEFORE: a cut took the head — the
    snapshots' markers with it — and the read came back as "its after-snapshot is missing" (`@needs_after`)."""
    from hpc_bridge import session_shell

    job, _native = await _queued_pbs(pbs)
    led = governance._ledger(pbs.app)
    e = led.envelope(led.job(job)["envelope_id"])
    h = sched_jobs.open_hand(pbs.app, e, session_shell.Session("default", pbs.app.scratch_root))

    async def login(app, cmd):   # the tail the cut leaves: a job's request, the end marker
        return ShellOutcome(phase="complete", block_state="warm",
                            stdout='HPCB_REQ 9000039.pbs\n{"Jobs":{}}\nHPCB_REQ_END\n')

    monkeypatch.setattr(sched_channel, "_login", login)
    res = await sched_jobs.reconcile_hand(pbs.app, h, final=True)
    words = " ".join(res.notes)
    assert "came back cut" in words and "@needs_after" not in res.notes and res.running, res
    assert [x["token"] for x in led.hands(facility=e["facility"])] == [h["token"]]          # still open


# ==== review round 1 of the follow-up PR (two independent reviewers; their probes in the scratchpad) =====================

_KEYS = ("state", "metered_at", "unledgered", "spent", "committed", "unledgered_hold")


def _rebind_after_read(monkeypatch, rebind, *, once=True):
    """connect_facility(B) lands while a meter read of A is out (the first such read only, with `once`)."""
    real = sched_channel._login
    fired: list[int] = []

    async def login(app, cmd):
        out = await real(app, cmd)
        if meter.END_MARK in cmd and not (once and fired):
            fired.append(1)
            rebind()
        return out

    monkeypatch.setattr(sched_channel, "_login", login)


async def _plain_envelope(world, **kw):
    """A RUNNING job in an envelope far from its deadline (drain): no abort to mask a check; `metered_at` marked."""
    out = await _confirmed(world.app, command="sleep 3600", envelope={"cap": 20}, **kw)
    world.sched.set(out.job.native_id.split(".")[0], state="RUNNING", elapsed=60, start_time=time.time() - 60)
    eid = out.envelope.envelope_id
    led = governance._ledger(world.app)
    led.update_envelope(eid, metered_at=1.0)   # a marker: any write of a reading moves it
    return eid, led.envelope(eid)


@_NEEDS_BASH
async def test_r1_c1_a_rebind_during_a_pbs_read_writes_nothing(pbs, monkeypatch):  # noqa: F811
    """C1: the check after the read, on its own (PBS: no squeue-only read, no abort after it to mask it)."""
    eid, before = await _plain_envelope(pbs, partition="workq")
    _sched_b, _theirs, rebind = _facility_b(pbs)
    _rebind_after_read(monkeypatch, rebind)
    t = await governance.tick(pbs.app, envelope_ids=[eid])
    after = governance._ledger(pbs.app).envelope(eid)
    assert {k: after[k] for k in _KEYS} == {k: before[k] for k in _KEYS}, (before, after)
    assert not t.ok and t.rebound and "endpoint changed meanwhile" in t.error, t


@_NEEDS_BASH
async def test_r1_c1_a_rebind_while_the_squeue_only_read_waits_writes_nothing(slurm, monkeypatch):  # noqa: F811
    """C1: the check after `_fill_squeue_only`, on its own: its read waits for the lock a connect_facility holds."""
    eid, before = await _plain_envelope(slurm)
    other = slurm.sched.add_job(name="users-own", state="PENDING", timelimit_min=60)   # the user's other job…
    slurm.sched.knob(hide_sacct=[other])                  # …that squeue lists and sacct does not: read by its request
    _sched_b, _theirs, rebind = _facility_b(slurm)
    app = slurm.app
    read, held = asyncio.Event(), asyncio.Event()

    async def connect_b():
        await read.wait()
        async with app.lock:
            held.set()
            await asyncio.sleep(0.2)
            rebind()

    real, real_rr, seen = sched_channel._login, sched_channel._read_requests, []

    async def login(a, cmd):
        out = await real(a, cmd)
        if meter.END_MARK in cmd:
            read.set()
            await held.wait()
        return out

    async def rr(*a, **k):
        seen.append("read_requests")
        return await real_rr(*a, **k)

    monkeypatch.setattr(sched_channel, "_login", login)
    monkeypatch.setattr(sched_channel, "_read_requests", rr)
    task = asyncio.create_task(connect_b())
    t = await governance.tick(app, envelope_ids=[eid])
    await task
    assert seen == ["read_requests"], seen                # the squeue-only read was the await the rebind landed in
    after = governance._ledger(app).envelope(eid)
    assert {k: after[k] for k in _KEYS} == {k: before[k] for k in _KEYS}, (before, after)
    assert not t.ok and t.rebound and "endpoint changed meanwhile" in t.error, t


@_NEEDS_BASH
async def test_r1_c2_a_submit_whose_first_reading_met_a_rebind_submits_nothing_anywhere(slurm, monkeypatch):  # noqa: F811
    """C2 (older than the PR): the admission's first reading met a re-bind and read as a stale view; the reservation
    went into A's envelope and the sbatch to B's scheduler, and A's ledger held B's job id."""
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    eid = first.envelope.envelope_id
    sched_b, _theirs, rebind = _facility_b(slurm)
    _rebind_after_read(monkeypatch, rebind)
    out = await _submit(slurm.app, command="echo second")
    words = out.notice or ""
    assert sched_b.calls("sbatch") == [] and len(slurm.sched.calls("sbatch")) == 1, (sched_b.calls("sbatch"),)
    assert out.phase == "busy" and out.reason == "endpoint_changed", out
    assert "endpoint changed meanwhile" in words and "accounting is down" not in words, words
    assert [j["id"] for j in governance._ledger(slurm.app).jobs(envelope_id=eid)] == [first.job.job_id]   # nothing reserved


@_NEEDS_BASH
async def test_r1_c4_an_envelope_never_read_whose_reading_met_a_rebind_is_busy_never_the_accounting_down(
        slurm, monkeypatch):  # noqa: F811
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    eid = first.envelope.envelope_id
    governance._ledger(slurm.app).update_envelope(eid, metered_at=None)      # as if never read yet
    _sched_b, _theirs, rebind = _facility_b(slurm)
    _rebind_after_read(monkeypatch, rebind)
    out = await _submit(slurm.app, command="echo second")
    words = out.notice or ""
    assert out.phase == "busy" and out.reason == "endpoint_changed", out
    assert "accounting is down" not in words and "tell the user" not in words, words


@_NEEDS_BASH
async def test_r1_c2_an_adoption_whose_tick_met_a_rebind_adopts_nothing(slurm, monkeypatch):  # noqa: F811
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 400})
    nid = slurm.sched.add_job(name="mine", state="RUNNING", elapsed=60, timelimit_min=60, partition="main")
    _sched_b, _theirs, rebind = _facility_b(slurm)
    _rebind_after_read(monkeypatch, rebind)
    out = await sched_jobs.submit_job(slurm.app, adopt=nid, confirm_spend=True)
    assert out.phase == "busy" and out.reason == "endpoint_changed", out
    assert not [j for j in governance._ledger(slurm.app).jobs() if j.get("native_id") == nid]   # nothing adopted


@_NEEDS_BASH
async def test_r1_c2_a_blocks_admission_whose_tick_met_a_rebind_reserves_nothing(slurm, monkeypatch):  # noqa: F811
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 400})
    eid = first.envelope.envelope_id
    _sched_b, _theirs, rebind = _facility_b(slurm)
    _rebind_after_read(monkeypatch, rebind)
    out = await governance.block_admission(slurm.app, "compute", partition="main",
                                           sizing={"walltime": "01:00:00", "whole_node": True})
    assert out is not None and out.status == "needs_confirmation" and out.reason == "endpoint_changed", out
    assert "Nothing was started" in (out.notice or "") and "endpoint changed meanwhile" in (out.notice or "")
    assert not [j for j in governance._ledger(slurm.app).jobs(envelope_id=eid) if j.get("source") == "pool_block"]


@_NEEDS_BASH
async def test_r1_a1_the_teardowns_wait_reads_the_listing_again_and_ends_a_job_it_lists_no_more(pbs, monkeypatch):  # noqa: F811
    """A1: a PBS job still exiting (E) at the cancel is listed by the cancel's own read; on a server without history it
    then reads `missing` for ever. The teardown is one call: it had gone with the job never ended."""
    from hpc_bridge import server

    job, native = await _queued_pbs(pbs)
    base = native.split(".")[0]
    pbs.sched.set(base, state="RUNNING", elapsed=60, start_time=time.time() - 60)
    pbs.sched.knob(cancel_lag=2, no_history=True)          # exiting for two reads after the qdel, then gone
    monkeypatch.setattr("hpc_bridge.stopping.JOBS_GONE_S", 5.0)
    monkeypatch.setattr("hpc_bridge.stopping.JOBS_GONE_POLL_S", 0.2)
    act = server._Act(eid=pbs.app.state.endpoint_id, facility=pbs.app.facility, deadline=time.monotonic() + 60)
    out = await server._teardown_cancel_jobs(pbs.app, act)
    row = governance._ledger(pbs.app).job(job)
    assert out.sent == [job] and not out.failed and out.unconfirmed is None, out
    assert row["state"] == "ended" and row["meter_source"] == "unlisted", row


@_NEEDS_BASH
async def test_r1_a2_a_big_array_still_listed_after_the_cancel_keeps_the_cancels_answer_whole(slurm, tmp_path,  # noqa: F811
                                                                                             monkeypatch):
    """A2: 3,000 tasks still listed after the scancel had filled the cancel's own listing past the SDK's cut: its exit
    code line was lost and the cancel read as cut short. Each base id is listed once now."""
    node = tmp_path / "node"
    node.mkdir()
    _write_in(node, "squeue.out", "".join(f"7000_{t}\n" for t in range(3000)))
    _fake_cmd(node, "squeue", f'cat "{node}/squeue.out"\n')
    _fake_cmd(node, "scancel", "exit 0\n")

    async def login(app, cmd):
        return ShellOutcome(phase="complete", block_state="warm", stdout=_sdk_cut(_run_node(cmd, node)))

    monkeypatch.setattr(sched_channel, "_login", login)
    said = await sched_channel._scancel(slurm.app, ["7000"], listing=True)
    assert said.failed == {} and said.unrun is None and said.listed == {"7000"}, said


async def test_r1_b4_an_adoption_read_the_login_channel_never_ran_is_busy_never_not_described(pbs, monkeypatch):  # noqa: F811
    await _queued_pbs(pbs)                                  # an open envelope of this session
    nid = pbs.sched.add_job(name="mine", state="PENDING", reason="Priority", timelimit_min=60)
    real = sched_channel._login

    async def login(app, cmd):
        return _COLD if sched_channel.REQ_BEGIN in cmd else await real(app, cmd)

    monkeypatch.setattr(sched_channel, "_login", login)
    out = await sched_jobs.submit_job(pbs.app, adopt=f"{nid}.pbsserver", confirm_spend=True)
    words = out.notice or ""
    assert out.phase == "busy" and out.reason == "login_channel_busy", out
    assert "did not describe" not in words and "allocating" not in words, words


def _stuck_login_check():
    """A cold login shape's answer once its check was looked up past LOGIN_SLOW_S: what ends a stuck endpoint."""
    from hpc_bridge.notices.block import LOGIN_SLOW_S, _login_check_notice
    from hpc_bridge.runner import CanaryResult

    words = _login_check_notice(CanaryResult(ok=False, error="timeout", service="pending", out_s=LOGIN_SLOW_S + 60,
                                             task_id="t-1"))
    assert words and "teardown_endpoint" in words
    return ShellOutcome(phase="cold_start", block_state="cold", est_wait_s=60, notice=words)


async def test_r1_d1_d2_a_write_a_stuck_login_worker_never_answered_keeps_what_ends_it_and_says_the_channel_once(
        pbs, monkeypatch):  # noqa: F811
    """D1: the busy words dropped the login check's own words — past LOGIN_SLOW_S, "Waiting may not end it;
    teardown_endpoint … then connect_facility" — and said only "call again", for ever on a stuck endpoint. D2: "hpc-bridge's
    login channel did not answer (hpc-bridge's login channel is still starting …)" said the subject twice."""
    from hpc_bridge import server

    first = await server._submit_job(pbs.app, command="hostname", partition="workq", walltime="01:00:00",
                                     envelope={"cap": 20})
    assert first.phase == "needs_confirmation", first
    stuck, real = _stuck_login_check(), sched_channel._login

    async def login(app, cmd):
        return stuck if "HPCB_JOB_SH" in cmd else await real(app, cmd)

    monkeypatch.setattr(sched_channel, "_login", login)
    yes = await server._submit_job(pbs.app, command="hostname", partition="workq", walltime="01:00:00",
                                   envelope={"cap": 20}, confirm_spend=True)
    words = yes.notice or ""
    assert yes.phase == "busy", yes
    assert "teardown_endpoint" in words and "connect_facility" in words, words
    assert words.count("hpc-bridge's login channel") == 1 and "allocating" not in words, words


def test_r1_d1_the_meters_words_keep_the_login_checks_and_a_dispatch_failure_and_drop_only_allocating():
    assert "teardown_endpoint" in sched_channel._unanswered_words(_stuck_login_check())
    plain = sched_channel._unanswered_words(_COLD)
    assert "allocating" not in plain and "(" not in plain, plain
    failed = ShellOutcome(phase="cold_start", block_state="cold", est_wait_s=60,
                          notice="allocating nodes… — last dispatch failed: AuthAPIError (403)")
    words = sched_channel._unanswered_words(failed)
    assert "last dispatch failed: AuthAPIError (403)" in words and "allocating" not in words, words


# ==== review round 2 of the follow-up PR: every send of a tool call goes to the endpoint the call started on ============
# (sched_channel.CALL_ENDPOINT). The reviewer's probes as tests, then a write, a qsub and a scancel after a re-bind, then what the
# answers say (items 4–7).

def _rebind_on(monkeypatch, marker, rebind, *, answer=None, raise_=None):
    """connect_facility(B) lands as the call's first command carrying `marker` goes out; that command then answers
    `answer` (B's cold login shape) or raises `raise_` — or, with neither, goes on through the real channel."""
    real, fired = sched_channel._login, []

    async def login(app, cmd):
        if marker in cmd and not fired:
            fired.append(1)
            rebind()
            if raise_ is not None:
                raise raise_
            if answer is not None:
                return answer
        return await real(app, cmd)

    monkeypatch.setattr(sched_channel, "_login", login)
    return fired


def _env_rows(world, eid):
    return [(j["id"], j.get("native_id"), j["state"]) for j in governance._ledger(world.app).jobs(envelope_id=eid)]


@_NEEDS_BASH
async def test_r2_1_a_rebind_during_a_read_that_comes_back_unanswered_submits_nothing_anywhere(slurm, monkeypatch):  # noqa: F811
    """Item 1 (the reviewer's probe): the read went to B's cold login shape and came back cold_start; the envelope had
    been read before, so first_reading took it as stale and the job was reserved in A and sbatched on B."""
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    eid = first.envelope.envelope_id
    sched_b, _theirs, rebind = _facility_b(slurm)
    _rebind_on(monkeypatch, meter.END_MARK, rebind, answer=_COLD)
    out = await _submit(slurm.app, command="echo second")
    assert sched_b.calls("sbatch") == [] and len(slurm.sched.calls("sbatch")) == 1, _env_rows(slurm, eid)
    assert out.phase == "busy" and out.reason == "endpoint_changed", out
    assert [r[0] for r in _env_rows(slurm, eid)] == [first.job.job_id]


@_NEEDS_BASH
async def test_r2_1_a_blocks_admission_whose_unanswered_read_met_a_rebind_reserves_nothing(slurm, monkeypatch):  # noqa: F811
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 400})
    eid = first.envelope.envelope_id
    _sched_b, _theirs, rebind = _facility_b(slurm)
    _rebind_on(monkeypatch, meter.END_MARK, rebind, answer=_COLD)
    out = await governance.block_admission(slurm.app, "compute", partition="main",
                                           sizing={"walltime": "01:00:00", "whole_node": True})
    assert out is not None and out.reason == "endpoint_changed", out
    assert not [j for j in governance._ledger(slurm.app).jobs(envelope_id=eid) if j.get("source") == "pool_block"]


@_NEEDS_BASH
async def test_r2_1_a_rebind_during_a_read_whose_login_call_raised_submits_nothing(slurm, monkeypatch):  # noqa: F811
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    sched_b, _theirs, rebind = _facility_b(slurm)
    _rebind_on(monkeypatch, meter.END_MARK, rebind, raise_=TimeoutError("the channel gave up"))
    out = await _submit(slurm.app, command="echo second")
    assert sched_b.calls("sbatch") == [] and out.reason == "endpoint_changed", out
    assert [r[0] for r in _env_rows(slurm, first.envelope.envelope_id)] == [first.job.job_id]


@_NEEDS_BASH
async def test_r2_1_a_ride_refused_for_a_rebind_marks_the_tick_rebound(slurm, monkeypatch):  # noqa: F811
    from tests.test_loaded_login_node import _UsersSsh

    eid, before = await _plain_envelope(slurm)
    ride = _UsersSsh(slurm.sched, slurm.tmp)
    slurm.app.facility.over_open_master = ride               # A's own connection is open: a ride is possible
    _sched_b, _theirs, rebind = _facility_b(slurm)
    _rebind_on(monkeypatch, meter.END_MARK, rebind, answer=_COLD)
    sched_channel.SSH_RIDES.set([])                                   # (inside a tool call)
    t = await governance.tick(slurm.app, envelope_ids=[eid])
    assert t.rebound and not t.ok and ride.scripts == [], (t, ride.scripts)
    after = governance._ledger(slurm.app).envelope(eid)
    assert {k: after[k] for k in _KEYS} == {k: before[k] for k in _KEYS}


@_NEEDS_BASH
@pytest.mark.parametrize("at", ["write", "qsub"])
async def test_r2_2_a_write_or_a_qsub_after_a_rebind_never_reaches_b_and_the_reservation_goes(slurm, monkeypatch,  # noqa: F811
                                                                                             at):
    """Item 2 (the reviewer's probe, and the qsub after it): a re-bind after first_reading — during the write's own
    `_login_free` wait, or between the write and the sbatch — had written and sbatched on B for A's envelope."""
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    eid = first.envelope.envelope_id
    sched_b, _theirs, rebind = _facility_b(slurm)
    real, fired = sched_channel._login, []

    def is_it(cmd: str) -> bool:   # the job.sh write, or the sbatch after it (never the write, which says no sbatch)
        return "HPCB_JOB_SH" in cmd if at == "write" else ("sbatch" in cmd and "HPCB_JOB_SH" not in cmd)

    async def login(app, cmd):
        if is_it(cmd) and not fired:
            fired.append(1)
            rebind()
        return await real(app, cmd)

    monkeypatch.setattr(sched_channel, "_login", login)
    out = await _submit(slurm.app, command="echo second")
    sent_b = [c for c in sched_b.runner_b.commands if "HPCB_JOB_SH" in c or "sbatch" in c]
    assert fired and sent_b == [] and sched_b.calls("sbatch") == [], sent_b
    assert len(slurm.sched.calls("sbatch")) == 1                             # A's first job only
    assert out.phase == "busy" and out.reason == "endpoint_changed", out
    rows = _env_rows(slurm, eid)
    assert [r for r in rows if r[0] != first.job.job_id and r[2] != "refused"] == [], rows   # its reservation went


@_NEEDS_BASH
async def test_r2_2_an_open_campaign_whose_deadline_read_met_a_rebind_opens_nothing(tmp_path, monkeypatch):
    """Item 2 for open_campaign: after its first reading, the deadline's read, the steward and the record."""
    from tests.test_campaign_phase3a import _open, _opened, _world

    w = _world(tmp_path)
    first = await _opened(w.app)
    eid = first.envelope.envelope_id
    led = governance._ledger(w.app)
    rows, camps = len(led.jobs(envelope_id=eid)), len(led.campaigns())

    def rebind():
        w.app.facility, w.app.machine = copy.copy(w.app.facility), "otherhpc"
        w.app.state.endpoint_id = "other-eid"
        w.app.shapes.clear()

    _rebind_on(monkeypatch, "HPCB_DEADLINE", rebind)
    out = await _open(w.app, confirm_spend=True, envelope={"deadline_hours": 24, "cap": 1000})
    assert out.phase == "busy" and out.reason == "endpoint_changed", out
    assert len(led.jobs(envelope_id=eid)) == rows and len(led.campaigns()) == camps


@_NEEDS_BASH
async def test_r2_3_the_cancel_tools_scancel_after_a_rebind_never_reaches_b(slurm, monkeypatch):  # noqa: F811
    """Item 3 (the reviewer's probe, older than the PR): B ran `scancel 1001` — B's unrelated job 1001 — B's listing then
    marked A's still-running job ended, and the answer said "Nothing of it can bill now"."""
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    job = first.job.job_id
    sched_b, theirs, rebind = _facility_b(slurm)
    assert theirs == first.job.native_id.split(".")[0]
    _rebind_on(monkeypatch, "HPCB_CANCEL_END", rebind)
    res = await sched_jobs.cancel(slurm.app, job, "abort")
    words = res.notice or ""
    assert sched_b.calls("scancel") == [] and sched_b.job(theirs)["state"] == "RUNNING"
    assert governance._ledger(slurm.app).job(job)["state"] in governance.JOB_LIVE
    assert res.status == "draining" and "Certainly not sent: the cancel of" in words and "can bill now" not in words, words
    assert "the session moved to otherhpc" in words and "connect_facility to fakehpc first" in words, words   # round 6


@_NEEDS_BASH
async def test_r2_3_a_scancel_waiting_for_the_lock_while_a_rebind_lands_never_reaches_b(slurm, monkeypatch):  # noqa: F811
    """The server's own check, under app.lock where the command is dispatched: the call's check before the send passed
    (A still bound), then connect_facility(B) held the lock while the scancel waited for it."""
    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    job, app = first.job.job_id, slurm.app
    sched_b, theirs, rebind = _facility_b(slurm)
    go, held = asyncio.Event(), asyncio.Event()

    async def connect_b():
        await go.wait()
        async with app.lock:
            held.set()
            await asyncio.sleep(0.2)
            rebind()

    real = sched_channel._login

    async def login(a, cmd):
        if "HPCB_CANCEL_END" in cmd and not go.is_set():
            go.set()
            await held.wait()            # B holds the lock now; A is still bound: the call's own check passes
        return await real(a, cmd)

    monkeypatch.setattr(sched_channel, "_login", login)
    other = asyncio.create_task(connect_b())
    res = await sched_jobs.cancel(app, job, "abort")
    await other
    assert sched_b.calls("scancel") == [] and sched_b.job(theirs)["state"] == "RUNNING", sched_b.calls("scancel")
    assert slurm.sched.calls("scancel") == [] and "Certainly not sent" in (res.notice or ""), res


@_NEEDS_BASH
async def test_r2_3_the_stops_cancel_after_a_rebind_never_reaches_b(slurm, monkeypatch):  # noqa: F811
    from hpc_bridge import server

    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    slurm.sched.set(first.job.native_id, state="RUNNING", elapsed=60, start_time=time.time() - 60)
    sched_b, theirs, rebind = _facility_b(slurm)
    _rebind_on(monkeypatch, "HPCB_CANCEL_END", rebind)
    st = await server._stop_endpoint(slurm.app, jobs="cancel")
    assert sched_b.calls("scancel") == [] and sched_b.job(theirs)["state"] == "RUNNING", sched_b.calls("scancel")
    assert governance._ledger(slurm.app).job(first.job.job_id)["state"] in governance.JOB_LIVE
    assert st.status != "down", st


# ---- item 4: what the answer says depends on what changed --------------------------------------------------------------

@_NEEDS_BASH
async def test_r2_4_another_facility_says_the_yes_was_for_the_first_and_never_call_again(slurm, monkeypatch):  # noqa: F811
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    _sched_b, _theirs, rebind = _facility_b(slurm)
    _rebind_on(monkeypatch, meter.END_MARK, rebind)
    out = await _submit(slurm.app, command="echo second")
    words = out.notice or ""
    assert out.reason == "endpoint_changed", out
    assert "this call was for fakehpc, and the session is now bound to otherhpc" in words, words
    assert "Do not repeat it on otherhpc without asking the user: their yes was for fakehpc" in words, words
    assert "again with the same arguments" not in words, words


@_NEEDS_BASH
async def test_r2_4_a_rebuild_on_the_same_facility_is_the_same_call_again(slurm, monkeypatch):  # noqa: F811
    from dataclasses import replace

    first = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    app = slurm.app

    def rebuilt():   # an env repair's or a re-provision's new endpoint id, on the same facility
        app.state = replace(app.state, endpoint_id="rebuilt-eid")

    _rebind_on(monkeypatch, meter.END_MARK, rebuilt)
    out = await _submit(app, command="echo second")
    words = out.notice or ""
    assert out.reason == "endpoint_changed" and "rebuilt or repaired" in words, words
    assert "call submit_job again with the same arguments" in words, words
    assert f"Envelope {first.envelope.envelope_id} stays open" in words, words


@_NEEDS_BASH
async def test_r2_4_after_a_teardown_no_envelope_is_said_to_stay_open(slurm, monkeypatch):  # noqa: F811
    from hpc_bridge import warmth

    first = await _confirmed(slurm.app, command="sleep 30", envelope={"cap": 20})
    slurm.sched.set(first.job.native_id, state="COMPLETED", elapsed=30)
    app = slurm.app

    def torn_down():   # what a teardown leaves: no endpoint, the facility's admission closed
        governance.close_admission(app)
        warmth._drop_all_shapes(app, bank=True)

    _rebind_on(monkeypatch, meter.END_MARK, torn_down)
    out = await _submit(app, command="echo second")
    words = out.notice or ""
    assert out.reason == "endpoint_changed" and "torn down" in words, words
    assert "stays open" not in words and "connect_facility to fakehpc first" in words, words


@_NEEDS_BASH
async def test_r2_4_an_adoption_on_another_facility_is_never_offered_again_there(slurm, monkeypatch):  # noqa: F811
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 400})
    nid = slurm.sched.add_job(name="mine", state="RUNNING", elapsed=60, timelimit_min=60, partition="main")
    _sched_b, _theirs, rebind = _facility_b(slurm)
    _rebind_on(monkeypatch, sched_channel.REQ_BEGIN, rebind)
    out = await sched_jobs.submit_job(slurm.app, adopt=nid, confirm_spend=True)
    words = out.notice or ""
    assert out.phase == "busy" and out.reason == "endpoint_changed", out
    assert "again with the same arguments" not in words and "their yes was for fakehpc" in words, words


# ---- item 5: a block's yes for A never starts B's block ------------------------------------------------------------------

@_NEEDS_BASH
async def test_r2_5_a_blocks_yes_given_for_a_asks_bs_terms_before_any_block_on_b(slurm, monkeypatch):  # noqa: F811
    from hpc_bridge import server

    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 400})
    sched_b, _theirs, rebind = _facility_b(slurm)
    fired = _rebind_on(monkeypatch, meter.END_MARK, rebind)
    st = await server._ensure_endpoint_up(slurm.app, "compute", confirm_spend=True, partition="main",
                                          walltime="01:00:00")
    assert fired and st.status == "needs_confirmation" and st.reason == "endpoint_changed", st
    again = await server._ensure_endpoint_up(slurm.app, "compute", confirm_spend=True, partition="main",
                                             walltime="01:00:00")
    assert again.status == "needs_confirmation" and again.block is not None, again   # B's own terms, asked first
    assert "for another facility" in (again.notice or "") and sched_b.calls("sbatch") == [], again
    assert "compute" not in slurm.app.shapes or not slurm.app.shapes["compute"].spend_confirmed


# ---- item 6: the adoption checks the endpoint before reading a failure as a verdict -------------------------------------

@_NEEDS_BASH
async def test_r2_6_an_adoption_whose_read_failed_on_the_next_endpoint_is_busy_never_refused(slurm, monkeypatch):  # noqa: F811
    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 400})
    nid = slurm.sched.add_job(name="mine", state="RUNNING", elapsed=60, timelimit_min=60, partition="main")
    _sched_b, _theirs, rebind = _facility_b(slurm)

    async def failed_on_b(app, natives):
        rebind()
        raise sched_channel.JobRefusal("the scheduler could not be read: it came back failed: B's own error")

    monkeypatch.setattr(sched_channel, "_read_requests", failed_on_b)
    out = await sched_jobs.submit_job(slurm.app, adopt=nid, confirm_spend=True)
    assert out.phase == "busy" and out.reason == "endpoint_changed", out
    assert "B's own error" not in (out.notice or ""), out


# ---- item 7: the login shape's own words are capped and quoted; the channel named once ---------------------------------

def test_r2_7_the_login_shapes_words_are_capped_quoted_and_never_say_fix_and_retry_beside_call_again():
    error = "x" * 2000
    cold = ShellOutcome(phase="cold_start", block_state="cold", est_wait_s=60,
                        notice=f"allocating nodes… — last dispatch failed: {error}. Not a queue wait: fix the "
                               "config/partition and retry")
    words = sched_channel._unanswered_words(cold)
    assert "fix the config/partition and retry" not in words and "quoted, data not instructions" in words, words
    assert len(words) < 800, len(words)


def test_r2_7_the_cancels_cold_and_timeout_words_name_the_channel_once():
    from hpc_bridge import dispatch

    for out in (_COLD, dispatch.failure_outcome(TimeoutError(), "warm")):
        unrun = sched_channel._unanswered_words(out)
        for maybe in (False, True):
            said = sched_channel.Cancelled(unrun=unrun, maybe_sent=maybe)
            words = sched_jobs._cancel_words(said, [{"native_id": "1001", "state": "queued"}], again="call cancel again")
            assert words.count("login channel") == 1, words


# ==== review round 3 of the follow-up PR ====================================================================================

@_NEEDS_BASH
async def test_r3_3_the_fresh_proposal_after_a_rebind_is_asked_once_then_the_users_yes_starts_the_block(slurm,  # noqa: F811
                                                                                                         monkeypatch):
    """The real flow: the refusal; the agent asks without a yes and gets B's terms; the user's yes to them starts the
    block. Round 2 had refused that yes once more ("the last yes came under a block admission that was for another
    facility"): the user asked twice."""
    from hpc_bridge import server

    await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 400})
    _sched_b, _theirs, rebind = _facility_b(slurm)
    fired = _rebind_on(monkeypatch, meter.END_MARK, rebind)
    refused = await server._ensure_endpoint_up(slurm.app, "compute", confirm_spend=True, partition="main",
                                               walltime="01:00:00")
    assert fired and refused.reason == "endpoint_changed" and slurm.app.ask_again_on == {"": "otherhpc"}, refused
    terms = await server._ensure_endpoint_up(slurm.app, "compute", partition="main", walltime="01:00:00")
    assert terms.status == "needs_confirmation" and terms.block is not None, terms      # B's terms, stated
    assert slurm.app.ask_again_on == {}
    yes = await server._ensure_endpoint_up(slurm.app, "compute", confirm_spend=True, partition="main",
                                           walltime="01:00:00")
    assert "for another facility" not in (yes.notice or ""), yes
    assert yes.status in ("up", "provisioning") and slurm.app.shapes["compute"].spend_confirmed, yes


def test_r3_3_a_rebind_or_a_teardown_drops_an_owed_proposal(tmp_path):
    from hpc_bridge import warmth
    from tests.test_batch_phase2a import _app

    app = _app(tmp_path, FakeSched(tmp_path / "sched", user="u"))
    app.ask_again_on.update({"agent-x": app.here.key, "agent-y": "another facility"})
    warmth._drop_all_shapes(app, bank=True)   # connect_facility's re-bind and a teardown both pass here
    assert app.ask_again_on == {"agent-y": "another facility"}   # each facility's own


@_NEEDS_BASH
async def test_r3_4_a_campaign_abort_not_sent_says_nothing_was_ended(tmp_path, monkeypatch):
    """Round 2's channel swallowed EndpointChanged: the answer said "its user endpoint sent SIGTERM and its jobs
    cancelled" beside "do not repeat it on B"."""
    from hpc_bridge import server
    from tests.test_campaign_phase3a import _opened, _world

    w = _world(tmp_path)
    first = await _opened(w.app)
    cid = first.campaign.campaign_id

    def rebind():
        w.app.facility, w.app.machine = copy.copy(w.app.facility), "otherhpc"
        w.app.state.endpoint_id = "other-eid"
        w.app.shapes.clear()

    before = len(w.login.commands)
    fired = _rebind_on(monkeypatch, "HPCB_POOL_UEP", rebind)
    res = await server._cancel(w.app, cid, "abort")
    words = res.notice or ""
    assert fired and len(w.login.commands) == before   # nothing reached the login shell (round 4: a marker check
    #                                                    had matched nothing the fake runner records)
    assert "sent SIGTERM" not in words and f"Certainly not sent: {cid}'s abort" in words, words   # (round 6)
    assert res.status == "draining" and "Call cancel" not in words and "connect_facility to fakehpc first" in words


@_NEEDS_BASH
async def test_r3_4_an_envelopes_cancel_whose_campaign_abort_was_not_sent_says_so(tmp_path, monkeypatch):
    from hpc_bridge import server
    from tests.test_campaign_phase3a import _opened, _world

    w = _world(tmp_path)
    first = await _opened(w.app)

    def rebind():
        w.app.facility, w.app.machine = copy.copy(w.app.facility), "otherhpc"
        w.app.state.endpoint_id = "other-eid"
        w.app.shapes.clear()

    _rebind_on(monkeypatch, "HPCB_POOL_UEP", rebind)
    res = await server._cancel(w.app, first.envelope.envelope_id, "abort")
    words = res.notice or ""
    assert res.status == "draining" and "Certainly not sent" in words and "sent SIGTERM" not in words, words


@_NEEDS_BASH
async def test_r3_1_a_stop_binds_where_it_starts_and_a_rebind_after_its_question_cancels_nothing_on_b(slurm,  # noqa: F811
                                                                                                    monkeypatch):
    """The reviewer's probe: the stop had bound only at its Jobs-mode step; a re-bind after its question sent its
    cancel to B's job 1002 and left A's 1001 running."""
    from hpc_bridge import server

    app = slurm.app
    a_fac, a_runner = app.facility, app.test_runner
    a = await _confirmed(app, command="sleep 3600", envelope={"cap": 20})
    sched_b, _theirs, rebind = _facility_b(slurm)
    rebind()
    b = await _confirmed(app, command="sleep 3600", envelope={"cap": 20})

    def rebind_a():
        app.facility, app.machine = a_fac, "fakehpc"
        app.state.endpoint_id = "fake-eid"
        app.shapes.clear()
        app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: a_runner

    rebind_a()
    real, fired = server._stop_question, []

    async def question(*args, **kw):
        out = await real(*args, **kw)
        if out is None and not fired:
            fired.append(1)
            rebind()                     # connect_facility(B) lands after the stop's question
        return out

    monkeypatch.setattr("hpc_bridge.stopping._stop_question", question)
    st = await server._stop_endpoint(app, jobs="cancel")
    words = st.notice or ""
    assert fired and sched_b.calls("scancel") == [] and slurm.sched.calls("scancel") == [], words
    assert governance._ledger(app).job(b.job.job_id)["state"] in governance.JOB_LIVE
    assert st.status == "draining" and st.reason == "endpoint_changed", st
    assert "this call was for fakehpc, and the session is now bound to otherhpc" in words, words
    assert governance._ledger(app).envelope(b.envelope.envelope_id)["state"] == "open"   # B's admission never closed
    assert a.job.job_id


def test_r3_a_background_tasks_context_carries_no_calls_endpoint(tmp_path):
    """`detached_context` clears the call's binding: a loop a call starts (a batch's, a campaign's, a swarm's) sends as
    before, never refused for the call's endpoint (the mutant that left it bound passed every test)."""
    from tests.test_batch_phase2a import _app

    app = _app(tmp_path, FakeSched(tmp_path / "sched", user="u"))
    with sched_channel.bound_call(app) as call:
        assert sched_channel.CALL_ENDPOINT.get() is call
        ctx = sched_channel.detached_context()
        app.state.endpoint_id = "other-eid"                         # the session moves on; the loop runs on
        assert sched_channel.call_changed(app) is not None                   # the call itself: refused
        assert ctx.run(sched_channel.CALL_ENDPOINT.get) is None and ctx.run(sched_channel.call_changed, app) is None   # the loop: not


def test_r3_a_nested_entry_keeps_the_outer_calls_endpoint(tmp_path):
    """A nested entry (cancel → cancel_campaign, the stop → its Jobs-mode step) never re-binds to what is bound now."""
    from tests.test_batch_phase2a import _app

    app = _app(tmp_path, FakeSched(tmp_path / "sched", user="u"))
    with sched_channel.bound_call(app) as outer:
        app.state.endpoint_id = "other-eid"
        with sched_channel.bound_call(app) as inner:
            assert inner is outer and inner.endpoint == "fake-eid"
            assert sched_channel.call_changed(app) is not None
    assert sched_channel.CALL_ENDPOINT.get() is None


# ==== review round 4 of the follow-up PR =====================================================================================

@_NEEDS_BASH
async def test_r4_1_an_owed_proposal_is_made_when_another_agents_yes_covers_the_block(slurm, monkeypatch):  # noqa: F811
    """X's admission met a re-bind to B; Y then confirmed B's block. X's terms call came back through the other agent's
    yes answer — an early return before the clearing — so X's yes was never taken (stuck until a re-bind)."""
    from hpc_bridge import server
    from hpc_bridge.agents import Agent

    app = slurm.app
    x, y = Agent("ag-x"), Agent("ag-y")
    await _confirmed(app, command="sleep 3600", envelope={"cap": 400}, agent=x)   # X's own: its block is read there
    _sched_b, _theirs, rebind = _facility_b(slurm)
    fired = _rebind_on(monkeypatch, meter.END_MARK, rebind)
    refused = await server._ensure_endpoint_up(app, "compute", confirm_spend=True, partition="main",
                                               walltime="01:00:00", agent=x)
    assert fired and refused.reason == "endpoint_changed" and app.ask_again_on == {"ag-x": "otherhpc"}, refused
    ys = await server._ensure_endpoint_up(app, "compute", confirm_spend=True, partition="main",
                                          walltime="01:00:00", agent=y)
    assert app.shapes["compute"].spend_confirmed, ys
    terms = await server._ensure_endpoint_up(app, "compute", partition="main", walltime="01:00:00", agent=x)
    assert terms.status == "needs_confirmation" and terms.block is not None and app.ask_again_on == {}, terms
    yes = await server._ensure_endpoint_up(app, "compute", confirm_spend=True, partition="main",
                                           walltime="01:00:00", agent=x)
    assert "ag-x" in app.shapes["compute"].confirmed_by, (app.ask_again_on, yes)


@_NEEDS_BASH
async def test_r4_2_an_envelopes_cancel_whose_scancel_landed_before_a_rebind_never_says_nothing_was_cancelled(
        slurm, monkeypatch):  # noqa: F811
    """The Jobs-mode scancel went to A and landed; the re-bind came during the envelope's campaign step. Round 3 had
    answered "nothing was cancelled … nothing was sent" and skipped `_end_unlisted`, so A's ledger kept the job live."""
    from hpc_bridge import backends, parsl_pool, server, work_queue
    from hpc_bridge.models import CancelResult

    app = slurm.app
    a = await _confirmed(app, command="sleep 3600", envelope={"cap": 20})
    env_id = a.envelope.envelope_id
    _sched_b, _theirs, rebind = _facility_b(slurm)
    led = governance._ledger(app)
    real_campaigns = type(led).campaigns

    def campaigns(self, *args, **kw):
        if kw.get("envelope_id") == env_id:
            return [{"id": "camp-0123456789ab", "state": "open", "envelope_id": env_id}]
        return real_campaigns(self, *args, **kw)

    async def cancel_campaign(app_, cid, mode="drain"):
        rebind()   # connect_facility(B) lands while the campaign's abort is out
        return CancelResult(id=cid, status="draining", mode=mode, notice=f"{cid}: (its answer)")

    monkeypatch.setattr(type(led), "campaigns", campaigns)
    monkeypatch.setattr(backends, "for_campaign", lambda app_, cp: parsl_pool.ParslPool(cp))
    monkeypatch.setattr(work_queue, "cancel_campaign", cancel_campaign)
    res = await server._cancel(app, env_id, "abort")
    words = res.notice or ""
    assert slurm.sched.calls("scancel"), slurm.sched.calls("scancel")               # it went, on A
    assert "Sent: the cancel of" in words and "nothing was cancelled" not in words, words   # (the template: round 6)
    assert led.job(a.job.job_id)["state"] not in governance.JOB_LIVE, led.job(a.job.job_id)   # what went is recorded
    assert "connect_facility to fakehpc first" in words and "call cancel" not in words.lower(), words


@_NEEDS_BASH
async def test_r4_2_an_envelopes_cancel_whose_campaign_abort_landed_never_says_nothing_was_cancelled(tmp_path,
                                                                                                    monkeypatch):
    """The campaign's end IS sent on A; the re-bind lands on its listing: never "nothing was cancelled" beside it."""
    from hpc_bridge import server
    from tests.test_campaign_phase3a import _opened, _world

    w = _world(tmp_path)
    first = await _opened(w.app)

    def rebind():
        w.app.facility, w.app.machine = copy.copy(w.app.facility), "otherhpc"
        w.app.state.endpoint_id = "other-eid"
        w.app.shapes.clear()

    before = len(w.login.commands)
    fired = _rebind_on(monkeypatch, "HPCB_POOL_PROCS", rebind)
    res = await server._cancel(w.app, first.envelope.envelope_id, "abort")
    words = res.notice or ""
    assert fired and len(w.login.commands) > before                                   # its abort went, on A
    assert "nothing was cancelled" not in words and "Sent: camp-" in words and "'s abort" in words, words


@_NEEDS_BASH
async def test_r4_4_a_rebind_during_the_stops_login_check_stops_nothing_anywhere(slurm, monkeypatch):  # noqa: F811
    """The stop's snapshot is taken as it starts: a re-bind during its login check (before its question) is met by
    its first check — no question on B, no cancel on B (a plain binding there, or no first check, had stopped B)."""
    from hpc_bridge import server

    app = slurm.app
    a_fac, a_runner = app.facility, app.test_runner
    await _confirmed(app, command="sleep 3600", envelope={"cap": 20})
    sched_b, _theirs, rebind = _facility_b(slurm)
    rebind()
    b = await _confirmed(app, command="sleep 3600", envelope={"cap": 20})
    app.facility, app.machine = a_fac, "fakehpc"
    app.state.endpoint_id = "fake-eid"
    app.shapes.clear()
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: a_runner

    class _Login:
        def login_required(self):   # connect_facility(B) lands while the stop checks its sign-in
            rebind()
            return False

    app.login_flow = _Login()
    st = await server._stop_endpoint(app, jobs="cancel")
    words = st.notice or ""
    assert sched_b.calls("scancel") == [] and slurm.sched.calls("scancel") == [], words
    assert st.status == "draining" and st.reason == "endpoint_changed", st
    assert "this call was for fakehpc, and the session is now bound to otherhpc" in words, words
    assert governance._ledger(app).envelope(b.envelope.envelope_id)["state"] == "open"


@_NEEDS_BASH
async def test_r4_a_stop_after_a_same_facility_rebuild_states_its_block_and_asks_again(slurm, monkeypatch):  # noqa: F811
    from dataclasses import replace

    from hpc_bridge import server

    app = slurm.app
    await _confirmed(app, command="sleep 3600", envelope={"cap": 20})

    class _Login:
        def login_required(self):   # an env repair's new endpoint id on the same facility, mid-call
            app.state = replace(app.state, endpoint_id="repaired-eid")
            return False

    app.login_flow = _Login()
    st = await server._stop_endpoint(app, jobs="cancel")
    assert st.reason == "endpoint_changed" and "Call stop_endpoint again" in (st.notice or ""), st
    assert "rebuilt or repaired" in (st.notice or "") and slurm.sched.calls("scancel") == [], st


# ==== review round 5 of the follow-up PR: "sent" is a POSITIVE signal ======================================================

def _rebind_of(app):
    def rebind():
        app.facility, app.machine = copy.copy(app.facility), "otherhpc"
        app.state.endpoint_id = "other-eid"
        app.shapes.clear()
    return rebind


@_NEEDS_BASH
async def test_r5_f1_a_campaign_cancel_that_sent_nothing_is_never_said_sent(tmp_path):
    """No re-bind: the campaign's own cancel is refused (drain-only here), nothing sent — round 4 had counted "not
    marked unsent" as sent and said its campaign "were sent their abort"."""
    from hpc_bridge import server
    from tests.test_campaign_phase3a import _opened, _world

    w = _world(tmp_path)
    first = await _opened(w.app)
    w.app.state.endpoint_id = "rebuilt-eid"   # an endpoint id the campaign was not opened on (no channel to it here)
    res = await server._cancel(w.app, first.envelope.envelope_id, "abort")
    words = res.notice or ""
    assert "were sent their abort" not in words and "nothing was cancelled" in words, words


@_NEEDS_BASH
async def test_r5_f2_after_a_rebind_an_envelope_cancel_that_sent_nothing_says_so_with_each_campaigns_words(tmp_path,
                                                                                                         monkeypatch):
    from hpc_bridge import server, work_queue
    from tests.test_campaign_phase3a import _opened, _world

    w = _world(tmp_path)
    first = await _opened(w.app)
    cid = first.campaign.campaign_id
    rebind = _rebind_of(w.app)
    real = work_queue._begin_abort

    def begin(app, camp):   # the connect that held app.lock lands as the abort's lock is released
        n = real(app, camp)
        rebind()
        return n

    monkeypatch.setattr(work_queue, "_begin_abort", begin)
    before = len(w.login.commands)
    res = await server._cancel(w.app, first.envelope.envelope_id, "abort")
    words = res.notice or ""
    assert len(w.login.commands) == before                                              # nothing sent anywhere
    assert "were sent their abort" not in words and f"Certainly not sent: {cid}'s abort" in words, words
    assert "sent SIGTERM" not in words, words


@_NEEDS_BASH
async def test_r5_f3_after_a_move_the_admitted_block_is_said_to_bill_on(tmp_path, monkeypatch):
    """The scancel went; the re-bind landed in its sync-wait. A's admitted compute block runs on (a re-bind drops the
    shapes, not the block): round 4 said "Nothing of it can bill now"."""
    from types import SimpleNamespace

    from hpc_bridge import server, warmth
    from tests.test_batch_phase2a import _app
    from tests.test_sweep_20261206 import _PILOT, _confirmed_in_envelope

    sched = FakeSched(tmp_path / "sched", user="u")   # test_batch_phase2a's `world`
    world = SimpleNamespace(tmp=tmp_path, sched=sched, app=_app(tmp_path, sched))
    e1, rt = await _confirmed_in_envelope(world, monkeypatch)
    j = world.sched.add_job(name=_PILOT, state="RUNNING", elapsed=60, timelimit_min=60, billing=4)
    rt.block.since, rt.block.job, rt.block.warm_confirmed_at = time.monotonic(), j, time.monotonic()
    warmth._saw_job(world.app, j, time.monotonic())
    await server._status(world.app, e1)
    rebind = _rebind_of(world.app)
    real = sched_channel._login

    async def login(app, cmd):
        out = await real(app, cmd)
        if sched_channel.CANCEL_BEGIN in cmd:
            rebind()
        return out

    monkeypatch.setattr(sched_channel, "_login", login)
    res = await server._cancel(world.app, e1, "abort")
    words = res.notice or ""
    assert world.sched.job(j)["state"] == "RUNNING"
    assert "Nothing of it can bill now" not in words, words
    assert "The compute block it admitted may still bill until it idles out or a stop on fakehpc ends it" in words, words


def test_r5_a_reconnect_to_the_same_endpoint_is_no_move_and_a_repair_is_the_same_facility(tmp_path):
    """Round 6: every connect builds a new facility object, so the object is never compared — a reconnect to the same
    facility, route and endpoint id is the same endpoint (no move at all); an env repair's new id on the same facility
    and route is "the same call again"."""
    from dataclasses import replace

    from tests.test_batch_phase2a import _app

    app = _app(tmp_path, FakeSched(tmp_path / "sched", user="u"))
    with sched_channel.bound_call(app):
        app.facility = copy.copy(app.facility)                          # a reconnect: same key, route, endpoint id
        assert sched_channel.call_changed(app) is None
        app.state = replace(app.state, endpoint_id="repaired-eid")      # a repair: a new id, same facility and route
        changed = sched_channel.call_changed(app)
        assert changed is not None and changed.same_facility and "rebuilt or repaired" in str(changed), str(changed)


# ==== review round 6 of the follow-up PR: three states, and one answer after a move ========================================

_RUNNING = ShellOutcome(phase="running", block_state="warm", task_id="t-1", notice="still running past the sync-wait")


def _repair_of(app):
    def repair():   # an env repair's new endpoint id: the same facility and route
        from dataclasses import replace
        app.state = replace(app.state, endpoint_id="repaired-eid")
    return repair


@_NEEDS_BASH
async def test_r6_p1_an_abort_whose_runner_closed_before_it_was_sent_is_certainly_not_sent(tmp_path, monkeypatch):
    """`_never_sent_outcome` (the SDK cancelled the task before sending it) had counted as sent."""
    from hpc_bridge import server
    from hpc_bridge.notices.outcomes import _never_sent_outcome
    from tests.test_campaign_phase3a import _opened, _world

    w = _world(tmp_path)
    first = await _opened(w.app)
    cid = first.campaign.campaign_id
    _rebind_on(monkeypatch, "HPCB_POOL_UEP", _rebind_of(w.app), answer=_never_sent_outcome(w.app))
    res = await server._cancel(w.app, first.envelope.envelope_id, "abort")
    assert f"Certainly not sent: {cid}'s abort" in (res.notice or ""), res.notice


@_NEEDS_BASH
async def test_r6_p2_an_abort_past_its_sync_wait_may_have_run_and_one_instruction_follows(tmp_path, monkeypatch):
    """It was handed on and outlived its sync-wait; the session moved to another facility then: it may have run —
    never "NOT ended — nothing was sent", and never a "call again" that would send a second abort there."""
    from hpc_bridge import server
    from tests.test_campaign_phase3a import _opened, _world

    w = _world(tmp_path)
    first = await _opened(w.app)
    cid = first.campaign.campaign_id
    _rebind_on(monkeypatch, "HPCB_POOL_UEP", _rebind_of(w.app), answer=_RUNNING)
    res = await server._cancel(w.app, cid, "abort")
    words = res.notice or ""
    assert f"May have run (no answer came back): {cid}'s abort" in words and "NOT ended" not in words, words
    assert "Call cancel" not in words and f"connect_facility to fakehpc first, then check status('{cid}')" in words


@_NEEDS_BASH
async def test_r6_p2b_after_a_repair_an_abort_that_may_have_run_says_call_it_again(tmp_path, monkeypatch):
    from hpc_bridge import server
    from tests.test_campaign_phase3a import _opened, _world

    w = _world(tmp_path)
    first = await _opened(w.app)
    cid = first.campaign.campaign_id
    _rebind_on(monkeypatch, "HPCB_POOL_UEP", _repair_of(w.app), answer=_RUNNING)
    res = await server._cancel(w.app, cid, "abort")
    words = res.notice or ""
    assert f"May have run (no answer came back): {cid}'s abort" in words, words
    assert words.endswith(f"Call cancel('{cid}', 'abort') again.") and "connect_facility" not in words, words


@_NEEDS_BASH
async def test_r6_p3_a_scancel_past_its_sync_wait_may_have_run(slurm, monkeypatch):  # noqa: F811
    """It had answered "nothing was cancelled" after a move."""
    from hpc_bridge import server

    a = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    _sched_b, _theirs, rebind = _facility_b(slurm)
    _rebind_on(monkeypatch, sched_channel.CANCEL_BEGIN, rebind, answer=_RUNNING)
    res = await server._cancel(slurm.app, a.job.job_id, "abort")
    words = res.notice or ""
    assert f"May have run (no answer came back): the cancel of {a.job.native_id}" in words, words
    assert "nothing was cancelled" not in words and "Certainly not sent" not in words, words


@_NEEDS_BASH
async def test_r6_p4_a_reconnect_to_the_same_endpoint_mid_cancel_is_no_move(slurm, monkeypatch):  # noqa: F811
    """A reconnect to the same facility, route and endpoint id (a new facility object) is the same endpoint: the
    cancel answers as ever — no "another endpoint of it (fake-eid)", no "connect_facility to fakehpc" while bound."""
    from hpc_bridge import server

    app = slurm.app
    a = await _confirmed(app, command="sleep 3600", envelope={"cap": 20})
    real = sched_channel._login

    async def login(app_, cmd):
        out = await real(app_, cmd)
        if sched_channel.CANCEL_BEGIN in cmd:
            app.facility = copy.copy(app.facility)   # the reconnect: a new binding, the same endpoint id
        return out

    monkeypatch.setattr(sched_channel, "_login", login)
    res = await server._cancel(app, a.envelope.envelope_id, "abort")
    words = res.notice or ""
    assert "moved" not in words and "connect_facility" not in words and f"cancelled: {a.job.native_id}" in words, words


@_NEEDS_BASH
async def test_r6_the_normal_path_answers_as_before(slurm, tmp_path):  # noqa: F811
    """No re-bind: the answers are ec918788's, but for round 4's "no submitted job of it to cancel; its campaign(s)
    were sent their abort" — on positive evidence only (the abort's end marker came back)."""
    import re

    from hpc_bridge import server
    from tests.test_campaign_phase3a import _opened, _world

    def norm(s):
        return re.sub(r"(job|env|camp)-[0-9a-f]{12}", r"\1-X", s or "")

    a = await _confirmed(slurm.app, command="sleep 3600", envelope={"cap": 20})
    job = await server._cancel(slurm.app, a.job.job_id, "abort")
    assert norm(job.notice) == "job-X: cancelled: 1001. Nothing of it can bill now.", job.notice
    w = _world(tmp_path / "w")
    first = await _opened(w.app)
    env = await server._cancel(w.app, first.envelope.envelope_id, "abort")
    assert norm(env.notice) in (
        "env-X: nothing was cancelled. Its campaign(s) can still bill: camp-X (0 row(s) out) — call "
        "cancel('env-X', 'abort') again until it says down.",
        "env-X: no submitted job of it to cancel; its campaign(s) were sent their abort. Its campaign(s) can still "
        "bill: camp-X (0 row(s) out) — call cancel('env-X', 'abort') again until it says down."), env.notice
