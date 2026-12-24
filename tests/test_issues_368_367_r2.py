"""#393 review round 2 (at 028ef56d): two bugs of the branch, each test here red there.

1. A squeue that did not answer while sacct did dropped the jobs hpc-bridge did not start that sacct had just listed.
   Review round 1 made such a squeue "unread, never lists nothing", but the tick then kept the envelope's STORED list
   (`unledgered`) whole and read none of sacct's rows — where main had counted them. A new envelope's stored list is
   empty, so its first reading counted nothing the user runs and still read as good (`first_reading`). With a cap of
   330, 0.67 of ours held and the user's own 10 h x 32 job (320), the next submit_job (worst case 16) was queued at
   16.67 held; main refused it at 336.67. Now such a reading counts sacct's rows AND every stored one sacct does not
   list, a job both list at the larger of the two counts: never below either source.
2. Every PBS array was refused at qsub: `#PBS -r n` went into every job.sh, and OpenPBS / PBS Pro refuse a
   non-rerunable array in either order ("qsub:  cannot submit non-rerunable Array Job"; src/cmds/qsub.c,
   NO_RERUN_ARRAY). A PBS array asks no `-r n` and is recorded as one that may rerun (`no_requeue` 0); the fake PBS
   now refuses the pair as qsub does.

Expected figures come from the inputs: a job of billing 32 with a 10 h limit holds 32 x 10 = 320 billing units
(charged + committed, whatever its elapsed); the world's partition bills 4 cores, so a 10 min job holds 4 / 6 = 0.67
and a 4 h one 16.
"""
from __future__ import annotations

import re
import shutil
from types import SimpleNamespace

import pytest

from hpc_bridge import governance, ledger_session, meter, sched_channel
from hpc_bridge.ledger import envelope_hold
from tests.fake_sched import FakeSched
from tests.test_batch_phase2a import WORKQ, _app, _confirmed, _submit
from tests.test_campaign_phase3a import world  # noqa: F401 - `world` is the fixture (the bound facility, on Slurm)

pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")

USERS_JOB = 32 * 10.05   # billing 32 for its 10 h limit and the 3 min a facility may bill past it


def _squeue_timed_out(real):
    """The meter's read as it comes back when squeue times out (slurmctld busy: rc 1, nothing listed) and sacct
    answers."""
    async def login(a, cmd):
        out = await real(a, cmd)
        text = getattr(out, "stdout", "") or ""
        if meter.SQUEUE_MARK in text:
            text = re.sub(rf"{meter.SQUEUE_MARK}.*?HPCB_SQUEUE_RC=\d+",
                          f"{meter.SQUEUE_MARK}\nsqueue: error: Socket timed out on send/recv operation\n"
                          "HPCB_SQUEUE_RC=1", text, flags=re.S)
            out = out.model_copy(update={"stdout": text})
        return out
    return login


def _users_job(sched: FakeSched, name: str, **kw) -> str:
    """A job the user started OUTSIDE hpc-bridge: running a minute into its 10 h limit, billing 32."""
    return sched.add_job(**{"state": "RUNNING", "elapsed": 60, "timelimit_min": 600, "billing": 32, "name": name, **kw})


def _counted(led, env: str) -> tuple[set[str], float]:
    e = led.envelope(env)
    return {u["native_id"] for u in governance.unledgered_rows(e)}, float(e["unledgered_hold"] or 0.0)


# ==== 1. a squeue that did not answer never drops what sacct lists ==================================================


async def test_r2_a_squeue_timeout_never_drops_a_job_sacct_lists_from_the_envelope(world, monkeypatch):  # noqa: F811
    app, sched = world.app, world.sched
    out = await _confirmed(app, command="sleep 60", walltime="00:10:00", envelope={"cap": 1000})
    env = out.envelope.envelope_id
    led = ledger_session.ledger_of(app)
    first = _users_job(sched, "mine")
    await governance.tick(app, envelope_ids=[env])                      # squeue answers: counted
    assert _counted(led, env) == ({first}, pytest.approx(USERS_JOB))
    second = _users_job(sched, "mine2")                                # sacct lists it; this read's squeue times out
    monkeypatch.setattr(sched_channel, "_login", _squeue_timed_out(sched_channel._login))
    t = await governance.tick(app, envelope_ids=[env])
    assert t.ok                                                        # a good read: so it must count what sacct said
    assert _counted(led, env) == ({first, second}, pytest.approx(2 * USERS_JOB))


async def test_r2_a_new_envelopes_first_reading_with_squeue_timed_out_counts_what_sacct_lists(world,  # noqa: F811
                                                                                             monkeypatch):
    """The first reading of an envelope (the one a first admission waits for, review B3) with squeue timing out."""
    app, sched = world.app, world.sched
    mine = _users_job(sched, "mine")
    monkeypatch.setattr(sched_channel, "_login", _squeue_timed_out(sched_channel._login))
    out = await _confirmed(app, command="sleep 60", walltime="00:10:00", envelope={"cap": 400})
    assert _counted(ledger_session.ledger_of(app), out.envelope.envelope_id) == ({mine}, pytest.approx(USERS_JOB))


async def test_r2_so_a_later_job_that_does_not_fit_beside_the_users_job_is_refused(world, monkeypatch):  # noqa: F811
    """Cap 330; ours holds 0.67; the user starts their own job (320). The next submit_job (worst case 16) reads with
    squeue timing out: 0.67 + 320 + 16 = 336.67 > 330, so it is refused and nothing is submitted (the branch queued it
    at 16.67 held). With the 3 min a facility may bill past each walltime: 0.87 + 321.6 + 16.2 = 338.67."""
    app, sched = world.app, world.sched
    first = await _confirmed(app, command="sleep 60", walltime="00:10:00", envelope={"cap": 330})
    env = first.envelope.envelope_id
    assert first.job.worst_case == pytest.approx(4 * 13 / 60, abs=1e-3)   # 10 min + 3, at 4 an hour
    _users_job(sched, "mine")
    monkeypatch.setattr(sched_channel, "_login", _squeue_timed_out(sched_channel._login))
    submitted = len(sched.submitted())
    out = await _submit(app, command="sleep 60", walltime="04:00:00")
    assert (out.phase, out.reason) == ("needs_confirmation", "envelope_exhausted"), (out.phase, out.reason,
                                                                                     out.notice)
    assert len(sched.submitted()) == submitted                         # nothing reached the scheduler
    led = ledger_session.ledger_of(app)
    assert float(led.envelope(env)["unledgered_hold"]) == pytest.approx(USERS_JOB)
    assert envelope_hold(led._con, env)[0] == pytest.approx(4 * 13 / 60 + USERS_JOB, abs=1e-3)


async def test_r2_what_only_squeue_listed_stays_counted_beside_what_sacct_lists_now(world, monkeypatch):  # noqa: F811
    """Review round 1's point holds: a job only squeue listed (slurmdbd has not recorded it) is unread when squeue
    does not answer, never gone — counted from the last reading, beside the job sacct lists for the first time."""
    app, sched = world.app, world.sched
    out = await _confirmed(app, command="sleep 60", walltime="00:10:00", envelope={"cap": 1000})
    env = out.envelope.envelope_id
    led = ledger_session.ledger_of(app)
    unrecorded = _users_job(sched, "not-recorded-yet")
    sched.knob(hide_sacct=[unrecorded])                                # squeue lists it, sacct does not yet
    await governance.tick(app, envelope_ids=[env])
    ids, held = _counted(led, env)
    assert ids == {unrecorded} and held > 0, (ids, held)
    second = _users_job(sched, "mine2")
    monkeypatch.setattr(sched_channel, "_login", _squeue_timed_out(sched_channel._login))
    await governance.tick(app, envelope_ids=[env])
    assert _counted(led, env) == ({unrecorded, second}, pytest.approx(held + USERS_JOB))


async def test_r2_a_job_both_list_never_counts_below_its_last_reading_until_squeue_answers(world,  # noqa: F811
                                                                                          monkeypatch):
    """A job sacct now says ended while squeue could not be read may have a next run only squeue lists (a requeue):
    it keeps its last count — never below either source — and the next reading squeue answers settles it."""
    app, sched = world.app, world.sched
    out = await _confirmed(app, command="sleep 60", walltime="00:10:00", envelope={"cap": 1000})
    env = out.envelope.envelope_id
    led = ledger_session.ledger_of(app)
    mine = _users_job(sched, "mine")
    await governance.tick(app, envelope_ids=[env])
    assert _counted(led, env) == ({mine}, pytest.approx(USERS_JOB))
    sched.set(mine, state="COMPLETED", elapsed=3600, reason="")       # sacct: it ran 1 h and ended
    real = sched_channel._login
    monkeypatch.setattr(sched_channel, "_login", _squeue_timed_out(real))
    await governance.tick(app, envelope_ids=[env])
    assert _counted(led, env) == ({mine}, pytest.approx(USERS_JOB))  # squeue unread: its last count, never less
    monkeypatch.setattr(sched_channel, "_login", real)
    await governance.tick(app, envelope_ids=[env])
    assert _counted(led, env)[1] == pytest.approx(32 * 1.0)            # squeue answers: it ran 1 h, at billing 32


# ==== 2. a PBS array asks no `-r n`: qsub refuses a non-rerunable array =============================================


@pytest.fixture
def pbs(tmp_path):
    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u")
    return SimpleNamespace(tmp=tmp_path, sched=sched, app=_app(tmp_path, sched, scheduler="pbs", partitions=[WORKQ]))


async def test_r2_a_pbs_array_is_submitted_rerunnable_and_recorded_so(pbs):
    out = await _confirmed(pbs.app, command="echo seed {index}", partition=WORKQ.name, array="0-3",
                           walltime="00:10:00", envelope={"cap": 100})
    assert out.phase in ("queued", "running"), (out.phase, out.reason, out.notice)
    sub = pbs.sched.submitted()[-1]
    lines = sub["script"].splitlines()
    assert "#PBS -J 0-3" in lines and "#PBS -r n" not in lines, sub["script"]
    assert sub["rerunable"] is True
    assert governance._ledger(pbs.app).job(out.job.job_id)["no_requeue"] == 0   # it may rerun: the bound says so


async def test_r2_a_pbs_job_of_one_task_still_asks_r_n(pbs):
    out = await _confirmed(pbs.app, command="sleep 60", partition=WORKQ.name, walltime="00:10:00",
                           envelope={"cap": 100})
    sub = pbs.sched.submitted()[-1]
    assert "#PBS -r n" in sub["script"].splitlines() and sub["rerunable"] is False, sub["script"]
    assert governance._ledger(pbs.app).job(out.job.job_id)["no_requeue"] == 1


def test_r2_the_fake_pbs_refuses_a_non_rerunable_array_as_qsub_does(tmp_path):
    """OpenPBS's qsub.c: `-J` with `-r n`, either order, from the command line or `#PBS` lines, is refused."""
    import subprocess

    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u")
    env = {**sched.env(), "HOME": str(tmp_path)}
    for i, header in enumerate((["#PBS -r n", "#PBS -J 0-3"], ["#PBS -J 0-3", "#PBS -r n"])):
        script = tmp_path / f"job{i}.sh"
        script.write_text("\n".join(["#!/bin/bash", *header, "echo hi"]) + "\n")
        done = subprocess.run([str(sched.bin / "qsub"), str(script)], capture_output=True, text=True, env=env)
        assert done.returncode != 0 and "cannot submit non-rerunable Array Job" in done.stderr, done
    plain = tmp_path / "plain.sh"
    plain.write_text("#!/bin/bash\necho hi\n")
    done = subprocess.run([str(sched.bin / "qsub"), "-r", "n", "-J", "0-1", str(plain)], capture_output=True,
                          text=True, env=env)
    assert done.returncode != 0 and "cannot submit non-rerunable Array Job" in done.stderr, done
    assert sched.jobs() == {}                                          # nothing was made
    done = subprocess.run([str(sched.bin / "qsub"), "-J", "0-1", str(plain)], capture_output=True, text=True,
                          env=env)
    assert done.returncode == 0, done                                  # an array that may rerun is taken
