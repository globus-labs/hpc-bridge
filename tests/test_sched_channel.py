"""A job's submit over the login channel (`hpc_bridge.sched_channel`): it runs at most once, and one whose answer was lost
is settled by what is there — the job, found by its name, or the evidence that there is none and can be none.

The world is the swarm's (tests/swarm_world.py), on a fake PBS and a fake Slurm: the login shape is this machine's bash
on the world's clock. `Wire` is what becomes of a submit on its way there."""
from __future__ import annotations

import asyncio
import dataclasses
import random
import re
import subprocess
import time
from pathlib import Path

import pytest

from hpc_bridge import counterpart_pool, governance, meter, sched_channel, sched_jobs, server
from hpc_bridge.ledger import JOB_LIVE, Owner, job_hold
from hpc_bridge.ledger_session import ledger_of
from hpc_bridge.models import ShellOutcome
from tests.support.node_pool import HOUR, READS, another_server, quick
from tests.swarm_world import BASH, EID
from tests.test_counterpart_pool import WORLDS, Site

pytestmark = [pytest.mark.skipif(BASH is None, reason="needs bash")]

ENV, JOB = "env-0123456789ab", "job-0123456789ab"
NEVER, LOST, COLD = "never arrives", "answer lost", "cold"
MADE = ("PENDING", "RUNNING")


class Wire:
    """The login channel's wire: what happens to each of the next submits (`then`, in order; any other goes through).
    One that never arrives waits in `late` until `arrive` delivers it, as a task still queued at the service does."""

    def __init__(self, monkeypatch) -> None:
        self.then: list[str] = []
        self.late: list[tuple] = []
        self.sent = 0
        self.real = sched_channel._login
        monkeypatch.setattr(sched_channel, "_login", self.login)

    async def login(self, app, cmd):
        if "HPCB_SUBMIT_RC" not in cmd:
            return await self.real(app, cmd)
        self.sent += 1
        how = self.then.pop(0) if self.then else ""
        if how == COLD:
            return ShellOutcome(phase="cold_start", block_state="provisioning")
        if how == NEVER:
            self.late.append((app, cmd))
        elif how == LOST:
            await self.real(app, cmd)
        else:
            return await self.real(app, cmd)
        return ShellOutcome(phase="running", block_state="warm", task_id="task-1")

    async def arrive(self) -> str:
        """The submits that were still on their way run now, all of them; what they said."""
        said = [sched_channel._text(await self.real(app, cmd)) for app, cmd in self.late]
        self.late.clear()
        return "\n".join(said)


@pytest.fixture(params=["pbs", "slurm"])
def scheduler(request):
    return request.param


@pytest.fixture
def w(scheduler, tmp_path, monkeypatch):
    w = WORLDS[scheduler](tmp_path)
    w.world, w.scheduler, w.mp = WORLDS[scheduler], scheduler, monkeypatch
    quick(monkeypatch, w.clock)
    _stub(w, "date", '[ "$1" = +%s ] && { echo "${HPCB_TEST_NOW%.*}"; exit 0; }\nexec /bin/date "$@"')
    return w


@pytest.fixture
def wire(w, monkeypatch):
    return Wire(monkeypatch)


def _stub(w, name: str, body: str) -> None:
    p = w.stubs / name
    p.write_text(f"#!/bin/sh\n{body}\n")
    p.chmod(0o755)


def _submitter(w) -> str:
    return "qsub" if w.scheduler == "pbs" else "sbatch"


def _submitter_that(w, after: str) -> None:
    """The scheduler's submit command does its work, and then `after` in its own process ("$out": what it printed)."""
    _stub(w, _submitter(w), f'out=$("{w.sched.bin}/{_submitter(w)}" "$@")\n{after}')


def _spec() -> sched_jobs.Spec:
    return sched_jobs.Spec(command="true", session_id="", account=None, partition="capacity", nodes=1, whole_node=True,
                           cores=4, memory_gb=None, gpus=None, walltime_s=HOUR, tasks=1, throttle=None, array=None,
                           depends=[], rate=1.0, per_task=1.0, worst_case=1.0, basis="1 node x 1 h",
                           min_charge_h=None, shape=None)


def _reserve(w, job_id: str = JOB):
    led, now = ledger_of(w.app), w.clock.t
    if led.envelope(ENV) is None:
        led.add_envelope(ENV, facility=sched_channel.facility_key(w.app), account=None, unit="node-hours", cap=50.0,
                         deadline=now + 200 * HOUR, approved_by="session-a", owner=Owner.here(), endpoint_id=EID)
    led.reserve_job(ENV, job_id, session="session-a", worst_case=1.0, source="submit", walltime_s=HOUR, rate=1.0)
    return led


async def _submit(w, job_id: str = JOB, *, spec: sched_jobs.Spec | None = None) -> sched_jobs.JobSubmit:
    """The row's submit, as submit_job and a pool's block make it (`sched_jobs.submit_reserved`)."""
    _reserve(w, job_id)
    until, spec = w.clock.t + 100 * HOUR, spec or _spec()
    text = sched_jobs.job_script(w.app, job_id=job_id, envelope_id=ENV, spec=spec, deadline=until)
    w.app.jobs_admitting.add(job_id)
    try:
        return await sched_jobs.submit_reserved(w.app, job_id, text, spec, session_id=None, deadline=until)
    finally:
        w.app.jobs_admitting.discard(job_id)


async def _read(w, *, after_s: float = 60.0, n: int = 1) -> dict:
    """`n` readings of the scheduler, each `after_s` later: the row."""
    for _ in range(n):
        w.clock.advance(after_s)
        await governance.tick(w.app)
    return ledger_of(w.app).job(JOB)


def _restart(w) -> None:
    w.app = another_server(w.world, w).app


def _held(w) -> float:
    return float(ledger_of(w.app).envelope(ENV)["committed"] or 0)


def _is_settled(w, row) -> None:
    """It holds nothing, and says why it is over."""
    assert row["state"] == "refused" and row["native_id"] is None and row["reason"]
    assert job_hold(row) == 0 and _held(w) == 0


# ---- a submit whose answer was lost ----------------------------------------------------------------------------------

async def test_a_submit_that_made_no_job_ends_refused_and_holds_nothing(w, wire):
    wire.then = [NEVER]
    assert (await _submit(w)).fate == "unknown"
    assert ledger_of(w.app).job(JOB)["state"] == "submit_unknown"
    _is_settled(w, await _read(w))


async def test_a_job_whose_submits_answer_was_lost_is_found_by_its_name(w, wire):
    wire.then = [LOST]
    assert (await _submit(w)).fate == "unknown"
    row = await _read(w)
    (job,) = w.sched.submitted()
    assert (row["state"], str(row["native_id"]).split(".")[0]) == ("queued", str(job["id"]))
    assert wire.sent == 1 and _held(w) >= 1.0


async def test_a_submit_that_arrives_before_the_reading_is_found(w, wire):
    wire.then = [NEVER]
    await _submit(w)
    w.clock.advance(5 * HOUR)
    await wire.arrive()
    row = await _read(w)
    (job,) = w.sched.submitted()
    assert (row["state"], str(row["native_id"]).split(".")[0]) == ("queued", str(job["id"]))


async def test_a_submit_that_arrives_after_the_reading_that_gave_it_up_makes_no_job(w, wire):
    wire.then = [NEVER]
    await _submit(w)
    _is_settled(w, await _read(w, after_s=1))
    assert "HPCB_SUBMIT_CLOSED" in await wire.arrive()
    assert w.sched.submitted() == []
    _is_settled(w, await _read(w))


async def test_a_submit_delivered_twice_makes_one_job(w, wire):
    wire.then = [NEVER]
    await _submit(w)
    wire.late *= 2
    said = await wire.arrive()
    (job,) = w.sched.submitted()
    assert len(re.findall(rf"^{job['id']}\b", said, re.M)) == 2   # the second says what the first was told
    assert (await _read(w))["state"] == "queued"


@pytest.mark.slow
async def test_nothing_is_settled_while_the_scheduler_cannot_be_read(w, wire):
    wire.then = [NEVER]
    await _submit(w)
    for down in {"pbs": [["qselect"]], "slurm": [["sacct"], ["squeue"], ["sacct", "squeue"]]}[w.scheduler]:
        w.sched.knob(down=down)
        assert (await _read(w, after_s=6 * HOUR, n=3))["state"] == "submit_unknown", down
        assert _held(w) >= 1.0
    w.sched.knob(down=[])
    _is_settled(w, await _read(w))


async def test_nothing_is_settled_while_the_login_node_does_not_answer(w, wire, monkeypatch):
    wire.then = [NEVER]
    await _submit(w)

    async def silent(app, cmd):
        return ShellOutcome(phase="cold_start", block_state="provisioning")

    monkeypatch.setattr(sched_channel, "_login", silent)
    assert (await _read(w, after_s=6 * HOUR, n=3))["state"] == "submit_unknown"
    monkeypatch.setattr(sched_channel, "_login", wire.real)
    _is_settled(w, await _read(w))


@pytest.mark.parametrize("made", [False, True])
async def test_the_next_server_settles_it_too(w, wire, made):
    wire.then = [LOST if made else NEVER]
    await _submit(w)
    _restart(w)
    row = await _read(w)
    if made:
        assert row["state"] == "queued" and row["native_id"]
    else:
        _is_settled(w, row)


async def test_what_the_scheduler_said_to_it_is_read_where_the_submit_kept_it(w, wire):
    """The answer that was lost on its way is still on the login node: a refusal is one, and a receipt names the job
    also while the accounting does not list it yet."""
    w.sched.knob(refuse=True)
    wire.then = [LOST]
    await _submit(w)
    row = await _read(w)
    _is_settled(w, row)
    said = {"pbs": "qsub:", "slurm": "sbatch: error:"}[w.scheduler]
    assert said in row["reason"]


async def test_a_refusal_without_a_word_is_settled_with_a_reason_too(w, wire):
    _stub(w, _submitter(w), "exit 3")
    wire.then = [LOST]
    await _submit(w)
    _is_settled(w, await _read(w))


async def test_an_array_whose_answer_was_lost_is_known_by_the_id_qdel_takes(w, wire):
    """OpenPBS knows an array by `N[]` alone; its listing's rows are read by their number."""
    if w.scheduler != "pbs":
        pytest.skip("PBS's own")
    wire.then = [LOST]
    await _submit(w, spec=dataclasses.replace(_spec(), array="0-3", tasks=4))
    row = await _read(w)
    assert row["state"] == "queued" and "[]" in row["native_id"], row["native_id"]


async def test_a_receipt_names_the_job_the_scheduler_does_not_list_yet(w, wire):
    wire.then = [LOST]
    await _submit(w)
    w.sched.knob(down=list(READS))
    row = await _read(w)
    (job,) = w.sched.submitted()
    assert (row["state"], str(row["native_id"]).split(".")[0]) == ("queued", str(job["id"]))


CUT_OFF = "kill -9 $(ps -o ppid= -p $PPID) $PPID"   # the submit's shell dies before it notes what came of it


async def test_a_submit_that_began_and_was_cut_off_is_given_up_only_once_it_must_be_over(w):
    """Its process died before it could note what came of it: the scheduler's word counts only once a submit that began
    then has surely ended, on the login node's own clock."""
    _keeps_history(w)
    _stub(w, _submitter(w), CUT_OFF)
    assert (await _submit(w)).fate == "unknown"
    assert (await _read(w, after_s=sched_channel.SUBMIT_SETTLE_S - 5))["state"] == "submit_unknown"
    _is_settled(w, await _read(w, after_s=10))


def _keeps_history(w, *, since_s: float = 30 * HOUR, clock_shown: bool = False) -> None:
    """The scheduler still lists a job of the user's that ended `since_s` ago; `clock_shown`: and one that runs, so a
    PBS reading's times are known to read true."""
    end = w.clock.t - since_s
    w.sched.add_job(name="older", state="COMPLETED", start_time=end - 60, end_time=end, elapsed=60)
    if clock_shown:
        w.sched.add_job(name="other", state="RUNNING", start_time=w.clock.t - 60, elapsed=60)


@pytest.mark.parametrize(("older", "shown"), [
    ({}, False), ({"since_s": 2 * HOUR}, False), ({"since_s": 2 * HOUR, "clock_shown": True}, True),
    ({"since_s": -60, "clock_shown": True}, False), ({"since_s": 30 * HOUR}, True)])
async def test_a_job_that_may_have_come_and_gone_is_no_job_only_where_the_reading_would_show_it(w, older, shown):
    """The submit made a job that ran and ended, and nothing noted it. PBS drops ended jobs after a while, or keeps
    none: a listing without it proves there was none only where it still shows one that ended before the submit began."""
    if older:
        _keeps_history(w, **older)
    _submitter_that(w, CUT_OFF)
    assert (await _submit(w)).fate == "unknown"
    job = str(w.sched.submitted()[-1]["id"])
    w.sched.set(job, state="COMPLETED", start_time=w.clock.t, end_time=w.clock.t + 9, elapsed=9)
    w.sched.knob(hide_sacct=[job], hide_squeue=[job])
    row = await _read(w, after_s=sched_channel.SUBMIT_SETTLE_S + 10)
    if shown or w.scheduler == "slurm":   # (Slurm's accounting keeps what ended)
        assert (row["state"], job_hold(row)) == ("refused", 0)
        return
    assert (row["state"], row["native_id"], job_hold(row)) == ("ended", None, 1.0) and _held(w) >= 1.0
    assert (await _read(w, n=3))["state"] == "ended" and job_hold(ledger_of(w.app).job(JOB)) == 1.0


# ---- an answer that sent nothing -------------------------------------------------------------------------------------

async def test_a_submit_that_was_certainly_not_sent_is_released_at_once(w, wire):
    wire.then = [COLD]
    out = await _submit(w)
    assert (out.fate, out.cause) == ("not_sent", "login_unanswered")
    _is_settled(w, ledger_of(w.app).job(JOB))


async def test_a_submit_another_reading_gave_up_while_it_was_on_its_way_says_so(w, wire, monkeypatch):
    """Another server of the user closed it (a cancel, or a reservation it found old): its late submit made nothing."""
    led = ledger_of(w.app)
    other = another_server_beside(w)
    real = sched_jobs._submit_script

    async def meanwhile(app, *args):
        led.update_job(JOB, cancel_requested=1)
        await governance.tick(other)
        return await real(app, *args)

    monkeypatch.setattr(sched_jobs, "_submit_script", meanwhile)
    out = await _submit(w)
    assert (out.fate, out.cause) == ("not_sent", "stopped")
    assert w.sched.submitted() == []
    _is_settled(w, led.job(JOB))


def _read_meanwhile(w, *, asked: bool, before=lambda native: None) -> None:
    """Another server reads the scheduler after the submit ran and before its answer is on the row; `before`: what
    became of the job by then; `asked`: a cancel came too."""
    led, other, real = ledger_of(w.app), another_server_beside(w), sched_jobs._submit_script

    async def meanwhile(app, job_id, *args):
        got = await real(app, job_id, *args)
        w.clock.advance(30)
        before(str(w.sched.submitted()[-1]["id"]))
        if asked:
            led.update_job(job_id, cancel_requested=1)
        await governance.tick(other)
        return got

    w.mp.setattr(sched_jobs, "_submit_script", meanwhile)


def _over(w, state: str = "COMPLETED"):
    return lambda native: w.sched.set(native, state=state, start_time=w.clock.t - 20, end_time=w.clock.t, elapsed=20)


def _cancels(w) -> list[str]:
    return [a for call in w.sched.calls({"pbs": "qdel", "slurm": "scancel"}[w.scheduler]) for a in call[1:]]


@pytest.mark.parametrize("asked", [False, True])
async def test_what_a_reading_said_of_a_job_before_its_submits_answer_came_stands(w, asked):
    _read_meanwhile(w, asked=asked, before=_over(w))
    out = await _submit(w)
    (job,), row = w.sched.submitted(), ledger_of(w.app).job(JOB)
    assert (row["state"], str(row["native_id"]).split(".")[0]) == ("done", str(job["id"]))
    assert (out.fate, str(out.native).split(".")[0]) == ("submitted", str(job["id"]))
    assert job_hold(row) == pytest.approx(20 / HOUR, rel=0.01)   # what it billed, and nothing more
    # a cancel that came meanwhile goes to the scheduler all the same
    assert [a.split(".")[0] for a in _cancels(w)] == ([str(job["id"])] if asked else [])


async def test_a_receipt_brings_back_a_job_a_reading_gave_up_meanwhile(w):
    led, real = ledger_of(w.app), sched_jobs._submit_script

    async def meanwhile(app, *args):
        got = await real(app, *args)
        led.update_job(JOB, state="refused", reason=f"{governance.NO_JOB}: none is listed")
        return got

    w.mp.setattr(sched_jobs, "_submit_script", meanwhile)
    out = await _submit(w)
    row = led.job(JOB)
    assert out.fate == "submitted" and (row["state"], row["native_id"]) == ("queued", out.native)
    assert row["reason"] is None and job_hold(row) == 1.0
    assert (await _read(w))["state"] == "queued" and _held(w) >= 1.0


def another_server_beside(w):
    """A second server of the same user, at work at the same time."""
    from hpc_bridge.ledger import Ledger

    new = w.world(w.tmp, exchange=w.exchange, clock=w.clock)
    new.app.batch_owner = Owner(host=Owner.here().host, pid=10_000_000)
    new.app.ledger = Ledger.open()
    new.app.ledger.pid_alive = lambda pid: True
    return new.app


@pytest.mark.parametrize("sent", [False, True])
async def test_a_reservation_whose_server_is_gone_is_given_up_only_when_its_submit_cannot_run(w, wire, sent):
    """The server died in the middle of an admission: before its submit went, or while it was on its way."""
    async def died(*args, **kw):
        if sent:
            wire.late.append((w.app, sched_jobs.submit_cmd_once(w.app, JOB, str(args[2]), args[3])))
        raise asyncio.CancelledError

    w.mp.setattr(sched_jobs, "_submit_script" if sent else "write_job_script", died)
    with pytest.raises(asyncio.CancelledError):
        await _submit(w)
    _restart(w)
    assert (await _read(w))["state"] == "reserved"                          # its server may still be at it
    _is_settled(w, await _read(w, after_s=governance.STALE_RESERVATION_S))
    if sent:
        assert "HPCB_SUBMIT_CLOSED" in await wire.arrive()
    assert w.sched.submitted() == []


# ---- an exit code that is no refusal ---------------------------------------------------------------------------------

UNSURE = {
    "slurm": ["sbatch: error: Batch job submission failed: Socket timed out on send/recv operation",
              "sbatch: error: Batch job submission failed: Unable to contact slurm controller (connect failure)",
              "sbatch: error: Batch job submission failed: Zero Bytes were transmitted or received"],
    "pbs": ["Connection timed out\nqsub: cannot connect to server pbs-1 (errno=110)",
            "qsub: cannot connect to server pbs-1 (errno=15010)"],
}


@pytest.mark.parametrize("made", [False, True])
@pytest.mark.parametrize("nth", [0, 1, 2])
async def test_an_error_that_leaves_it_open_whether_there_is_a_job_is_no_refusal(w, nth, made):
    if nth >= len(UNSURE[w.scheduler]):
        pytest.skip("no such text")
    said = UNSURE[w.scheduler][nth].replace("\n", "\\n")
    _keeps_history(w)
    if made:
        _submitter_that(w, f"printf '{said}\\n' >&2; exit 1")
    else:
        _stub(w, _submitter(w), f"printf '{said}\\n' >&2; exit 1")
    out = await _submit(w)
    assert (out.fate, out.native) == ("unknown", None)
    row = ledger_of(w.app).job(JOB)
    assert row["state"] == "submit_unknown" and job_hold(row) == 1.0
    row = await _read(w)
    if made:
        assert row["state"] == "queued" and row["native_id"]
    else:   # the scheduler may be slow to list what it took
        assert row["state"] == "submit_unknown"
        _is_settled(w, await _read(w, after_s=sched_channel.SUBMIT_SETTLE_S))


async def test_a_receipt_beside_such_an_error_names_the_job(w):
    _submitter_that(w, f"echo \"$out\"; echo '{UNSURE[w.scheduler][0].splitlines()[0]}' >&2; exit 1")
    out = await _submit(w)
    (job,) = w.sched.submitted()
    assert (out.fate, str(out.native).split(".")[0]) == ("submitted", str(job["id"]))


@pytest.mark.parametrize("said", ["Requested node configuration is not available", "Unauthorized Request",
                                  "a filter of the site: this queue is closed"])
async def test_any_other_error_is_a_refusal(w, said):
    _stub(w, _submitter(w), f"echo '{_submitter(w)}: {said}' >&2; exit 1")
    out = await _submit(w)
    assert out.fate == "refused" and said in out.why
    _is_settled(w, ledger_of(w.app).job(JOB))


@pytest.mark.slow
async def test_a_submit_that_hangs_is_ended_and_looked_up(w, monkeypatch):
    monkeypatch.setattr(sched_channel, "SUBMIT_BOUND_S", 1)
    _keeps_history(w)
    _stub(w, _submitter(w), "exec sleep 30")
    began = time.monotonic()
    out = await _submit(w)
    assert out.fate == "unknown" and time.monotonic() - began < 20
    assert (await _read(w))["state"] == "submit_unknown"
    _is_settled(w, await _read(w, after_s=sched_channel.SUBMIT_SETTLE_S))


# ---- what is said of it, and its end ---------------------------------------------------------------------------------

async def _job_mode(w, wire, *then: str):
    """A submit_job whose submit's answer was lost: its answer."""
    if wire is not None:
        wire.then = list(then)
    said = dict(command="echo hi", partition="capacity", walltime="01:00:00", nodes=1)
    out = await server._submit_job(w.app, **said)
    if out.phase == "needs_confirmation":
        out = await server._submit_job(w.app, confirm_spend=True, **said)
    return out


async def test_submit_job_answers_busy_when_its_submit_was_not_sent(w, wire):
    out = await _job_mode(w, wire, COLD)
    assert (out.phase, out.reason) == ("busy", "login_channel_busy")
    assert not ledger_of(w.app).jobs(states=JOB_LIVE)


@pytest.mark.parametrize("asked", [False, True])
@pytest.mark.parametrize(("ended", "phase"), [("COMPLETED", "done"), ("FAILED", "failed")])
async def test_submit_job_says_of_a_job_that_is_over_already_what_came_of_it(w, wire, asked, ended, phase):
    _read_meanwhile(w, asked=asked, before=_over(w, ended))
    out = await _job_mode(w, wire)
    assert (out.phase, out.job.state) == (phase, ended)
    assert ledger_of(w.app).job(out.job.job_id)["state"] == phase


async def test_a_cancel_of_such_a_job_ends_it(w, wire):
    out = await _job_mode(w, wire, NEVER)
    assert (out.phase, out.reason) == ("queued", "submit_unknown")
    got = await server._cancel(w.app, out.job.job_id, "abort")
    assert got.status == "down" and not got.blocks_left
    row = ledger_of(w.app).job(out.job.job_id)
    assert row["state"] == "refused" and row["native_id"] is None
    await wire.arrive()
    assert w.sched.submitted() == []


async def test_a_cancel_of_such_a_job_that_is_there_cancels_it(w, wire):
    out = await _job_mode(w, wire, LOST)
    got = await server._cancel(w.app, out.job.job_id, "abort")
    for _ in range(3):
        if got.status == "down":
            break
        w.clock.advance(60)
        got = await server._cancel(w.app, out.job.job_id, "abort")
    assert got.status == "down"
    assert [j["state"] for j in w.sched.submitted() if j["state"] in MADE] == []


async def test_what_is_said_while_it_is_looked_for(w, wire):
    """With the scheduler unread it stays open: no bill end that may be past, no listing, and that it is looked for."""
    out = await _job_mode(w, wire, NEVER)
    jid = out.job.job_id
    w.sched.knob(down=list(READS))
    w.clock.advance(30 * HOUR)
    got = await server._cancel(w.app, jid, "abort")
    assert got.status == "draining" and [b.bill_until for b in got.blocks_left] == [None]
    assert f"hpcb-{jid}" in got.notice and "not yet submitted" not in got.notice and "None" not in got.notice
    st = await server._status(w.app, jid)
    assert st.job.state == "SUBMIT_UNKNOWN"
    assert f"hpcb-{jid}" in st.notice and "not submitted" not in st.notice


@pytest.mark.slow
@pytest.mark.parametrize("made", [False, True])
@pytest.mark.parametrize("end", ["stop", "teardown"])
async def test_a_stop_and_a_teardown_over_such_a_job_reach_down(w, wire, end, made):
    out = await _job_mode(w, wire, LOST if made else NEVER)
    ask = {"stop": server._stop_endpoint, "teardown": server._teardown_endpoint}[end]
    w.clock.advance(60)
    st = await ask(w.app, jobs="cancel")
    assert st.status == "down", st.notice
    row = ledger_of(w.app).job(out.job.job_id)
    assert row["state"] == ("cancelled" if made else "refused")
    await wire.arrive()
    assert [j for j in w.sched.submitted() if j["state"] in MADE] == []


forgets = pytest.mark.parametrize("scheduler", ["pbs"], indirect=True)   # a scheduler that keeps no ended job


@forgets
@pytest.mark.slow
@pytest.mark.parametrize("end", ["cancel", "stop", "teardown"])
async def test_a_job_that_may_have_come_and_gone_is_over_at_its_worst_case(w, end):
    """Nothing ever says whether its submit made a job: it ends all the same, and what it may have billed counts."""
    _stub(w, _submitter(w), CUT_OFF)
    out = await _job_mode(w, None)
    jid, led = out.job.job_id, ledger_of(w.app)
    assert (out.phase, out.reason) == ("queued", "submit_unknown")
    w.clock.advance(sched_channel.SUBMIT_SETTLE_S + 10)
    if end == "cancel":
        got = await server._cancel(w.app, jid, "abort")
        assert jid in got.notice and "None" not in got.notice
    else:
        got = await {"stop": server._stop_endpoint, "teardown": server._teardown_endpoint}[end](w.app, jobs="cancel")
    assert got.status == "down", got.notice
    row = led.job(jid)
    assert (row["state"], row["native_id"]) == ("ended", None) and job_hold(row) == row["worst_case"] > 0


@forgets
async def test_what_is_said_of_a_job_that_may_have_come_and_gone(w):
    """Its figure is not known, and no answer sends the caller to wait for a reading that would say it."""
    _stub(w, _submitter(w), CUT_OFF)
    jid = (await _job_mode(w, None)).job.job_id
    w.clock.advance(sched_channel.SUBMIT_SETTLE_S + 10)
    st = await server._status(w.app, jid)
    assert (st.job.state, st.job.billed, st.job.billed_basis) == ("ENDED", None, "worst_case")
    assert "None" not in st.notice and "until the accounting lists it" not in st.notice
    env = ledger_of(w.app).job(jid)["envelope_id"]
    st = await server._status(w.app, env)
    assert st.envelope.committed > 0
    assert "None" not in st.notice and "until the accounting lists it" not in st.notice
    out = await _job_mode(w, None)   # the same job again: its budget was one such job's
    assert out.reason == "envelope_exhausted" and "wait for a reading" not in out.notice


# ---- a campaign's block ----------------------------------------------------------------------------------------------

@pytest.fixture
def site(w, wire, monkeypatch):
    site = Site(lambda tmp: w, w.tmp, monkeypatch)
    site.world = w.world
    return site


def _no_answer_to_its_block(site, wire, how: str) -> None:
    """A campaign of one block, whose submit got no answer."""
    wire.then = [how]
    site.open({"max_blocks": 1})
    site.rows(2)
    site.until(lambda: wire.sent == 1, "a submit")


@pytest.mark.slow
def test_a_campaign_whose_blocks_submit_made_no_job_submits_another(site, wire):
    site.mp.setattr(counterpart_pool, "REST_S", 0.0)   # the wait after a block that came to nothing
    _no_answer_to_its_block(site, wire, NEVER)
    wire.then = [NEVER] * 3   # more than would stop the submits, had the scheduler refused them
    site.until(site.queued, "another block")
    asyncio.run(wire.arrive())
    assert sorted(site.states()) == ["queued"] + ["refused"] * 4 and len(site.sched.jobs()) == 1


@pytest.mark.slow
def test_a_campaigns_block_is_not_doubled_by_an_error_that_leaves_it_open(site, wire, w):
    _submitter_that(w, f"echo '{UNSURE[w.scheduler][0].splitlines()[0]}' >&2; exit 1")
    site.open({"max_blocks": 1})
    site.rows(2)
    site.until(site.queued, "a block")
    for _ in range(6):
        site.meter()
        site.tick()
    assert site.states() == ["queued"] and len(site.sched.jobs()) == 1


@pytest.mark.slow
@pytest.mark.parametrize("restart", [False, True])
def test_an_abort_over_a_block_that_never_was_reaches_down(site, wire, restart):
    _no_answer_to_its_block(site, wire, NEVER)
    if restart:
        site.restart()
    out = site.cancel("abort")
    for _ in range(8):
        if out.status == "down":
            break
        site.w.clock.advance(60)
        site.tick()
        out = site.cancel("abort")
    assert out.status == "down" and site.camp()["state"] == "closed"
    assert site.states() == ["refused"]
    asyncio.run(wire.arrive())
    assert site.sched.jobs() == {}


@forgets
@pytest.mark.slow
def test_an_abort_over_a_block_that_may_have_come_and_gone_reaches_down(site, wire, w):
    _stub(w, _submitter(w), CUT_OFF)
    site.open({"max_blocks": 1})
    site.rows(2)
    site.until(lambda: wire.sent == 1, "a submit")
    assert site.cancel("abort").status == "draining"   # its submit may be running yet
    w.clock.advance(sched_channel.SUBMIT_SETTLE_S + 10)
    out = site.cancel("abort")
    assert out.status == "down" and site.camp()["state"] == "closed", out.notice
    (row,) = site.blocks()
    assert (row["state"], row["native_id"]) == ("ended", None) and job_hold(row) == row["worst_case"] > 0
    spend = governance.campaign_spend(site.led, site.camp())
    assert spend.spent == spend.held == row["worst_case"]   # it may have billed that: never said to be nothing


@forgets
@pytest.mark.slow
def test_blocks_that_may_have_come_and_gone_stop_the_submits(site, wire, w):
    """Each may have billed its worst case, and none took a row: they count for the pause as any other such block."""
    site.mp.setattr(counterpart_pool, "REST_S", 0.0)
    _stub(w, _submitter(w), CUT_OFF)
    site.open({"max_blocks": 1})
    site.rows(2)

    def paused():
        w.clock.advance(60)
        return site.camp()["state"] != "open"

    site.until(paused, "paused")
    assert site.camp()["state"] == "paused" and site.states() == ["ended"] * 3 and wire.sent == 3
    assert all(governance.MAYBE_MADE in r["came_to_nothing"] for r in site.blocks())


def test_an_abort_does_not_say_such_a_block_is_listed(site, wire):
    _no_answer_to_its_block(site, wire, NEVER)
    site.sched.knob(down=list(READS))
    site.w.clock.advance(30 * HOUR)
    out = site.cancel("abort")
    assert out.status == "draining"
    assert "still listed" not in out.notice and "at the latest" not in out.notice
    assert [b.bill_until for b in out.blocks_left or []] in ([], [None])


@pytest.mark.slow
@pytest.mark.parametrize("end", ["stop", "teardown"])
def test_a_stop_and_a_teardown_over_such_a_campaign_reach_down(site, wire, end):
    _no_answer_to_its_block(site, wire, NEVER)
    ask = {"stop": server._stop_endpoint, "teardown": server._teardown_endpoint}[end]
    for _ in range(8):
        st = asyncio.run(ask(site.app, campaigns="cancel"))
        if st.status == "down":
            break
        site.w.clock.advance(60)
        site.tick()
    assert st.status == "down", st.notice
    assert site.states() == ["refused"] and site.camp()["state"] == "closed"


# ---- the shell of it -------------------------------------------------------------------------------------------------

def _run(w, cmd: str) -> str:
    return subprocess.run([str(BASH), "-c", cmd], capture_output=True, text=True, env=w.login.env(), timeout=60).stdout


def _not_run(w, said: str) -> None:
    """The submit's directory kept it from running the submit command, and the shell says why: that is no word of the
    scheduler's."""
    why, mark, _ = said.partition(sched_channel.SUBMIT_NOT_RUN)
    assert mark and why.strip() and "1234" not in said
    assert sched_channel.submit_verdict(w.scheduler, said) is None


def test_a_submit_that_cannot_claim_its_directory_sends_nothing(w):
    d = Path(w.home) / "job"
    d.mkdir()
    d.chmod(0o500)
    try:
        said = _run(w, sched_channel.submit_once(f"'{d}'", "echo 1234"))
    finally:
        d.chmod(0o700)
    _not_run(w, said)


def test_a_submit_in_a_directory_that_is_not_there_sends_nothing(w):
    _not_run(w, _run(w, sched_channel.submit_once(f"'{w.home}/gone'", "echo 1234")))


@pytest.mark.parametrize("broken", ["cd", "ln"])
async def test_a_submit_its_directory_kept_from_running_is_not_the_schedulers_refusal(w, wire, monkeypatch, broken):
    """Nothing reached the scheduler: the caller is told that, and the login node's own words for why."""
    real, d = wire.login, Path(sched_jobs.job_dir(w.app, JOB).replace("$HOME", str(w.home)))

    async def login(app, cmd):
        if "HPCB_SUBMIT_RC" in cmd:
            if broken == "cd":
                d.rename(d.with_name("elsewhere"))
            else:
                cmd = 'ln() { echo "ln: failed to create symbolic link: No space left on device" >&2; return 1; }; ' + cmd
        return await real(app, cmd)

    monkeypatch.setattr(sched_channel, "_login", login)
    got = await _submit(w)
    assert (got.fate, got.cause) == ("not_sent", "script_refused")
    assert {"cd": "No such file", "ln": "No space left"}[broken] in got.why and _submitter(w) in got.why
    assert w.sched.submitted() == []
    _is_settled(w, ledger_of(w.app).job(JOB))


@pytest.mark.parametrize("ln", ["", "File exists", "Already exists"])   # this machine's own, GNU's words, uutils'
def test_a_directory_whose_claim_cannot_be_read_settles_nothing(w, ln):
    d = Path(w.home) / "job"
    d.mkdir()
    (d / sched_channel.SUBMIT_CLAIM).write_text("not a link")
    theirs = f'ln() {{ echo "ln: failed to create symbolic link: {ln}" >&2; return 1; }}; ' if ln else ""
    said = _run(w, theirs + sched_channel.submit_once(f"'{d}'", "echo 1234"))
    assert sched_channel.submit_verdict(w.scheduler, said) is None and "1234" not in said
    said = _run(w, sched_channel.close_submits({JOB: str(d)}))
    claim = sched_channel.read_claims(said)[JOB]
    assert not claim.closed and claim.began_s is None


def test_the_claims_are_read_before_the_scheduler_is(w):
    """What is closed is closed before the listing that proves there is no such job."""
    d = Path(w.home) / "with space" / "job"
    said = _run(w, sched_channel.close_submits({JOB: str(d)}) + "echo THEN")
    assert said.index("HPCB_CLAIM") < said.index("THEN")
    assert sched_channel.read_claims(said)[JOB].closed


def test_a_command_that_ends_in_time_leaves_no_process_of_its_bound_behind(w):
    """A login node counts a user's processes: the bound's own `sleep` goes with the command it was for."""
    secs = random.randint(100_000, 999_999)   # its own: other tests run beside it
    bound = meter._bound(secs)
    # (many that end at once: the bound is told to go while its `sleep` is only starting)
    assert _run(w, bound + "__hb_bound sleep 0.2; for i in $(seq 40); do __hb_bound true; done; echo done").strip() == "done"
    left = subprocess.run(["ps", "-axo", "command="], capture_output=True, text=True).stdout.splitlines()
    assert [p for p in left if p.strip() == f"sleep {secs}"] == []
