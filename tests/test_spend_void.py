"""When a failed block submission may clear the spend confirmation (#212).

Part 1 — a submit command that exited 0, or printed a job receipt on either stream, may have queued its job. #271 fixed
its words ("may have queued its job … it may be billing"), but every parsl block-start failure still voided the
confirmation: the answer was `down`, a `Rejection` was recorded, and the durable record of the block request was closed
(`earlier.end_request`) — so a restarted server would not name a job that may exist, and a yes after it could start a
second billed block while the first may be queued. Such a failure is held instead: the confirmation stands for that job,
the record stays open, the answer stays `provisioning` (run_shell's command fails, saying why), and no further check is
sent on it — on a fresh compute user endpoint another check would submit another job. The stop releases it and ends the
confirmation; a block after it needs the user's yes again. A submit command that timed out may have queued its job too
(parsl does not kill it): it is held the same way.
"""
import pytest

from hpc_bridge import commands
from hpc_bridge.runner import _failed_canary, _scheduler_refused, queued_cause, submit_answer
from hpc_bridge.server import _ensure_endpoint_up, _run_shell, _stop_endpoint
from tests.support.runners import _FakeRunner, _Res
from tests.test_rejected_words import (  # noqa: F401  (_short_gap: the autouse fixture its cells need)
    _QUOTED,
    _SLURM,
    RECEIPT,
    TIMED_OUT,
    _released_none,
    _short_gap,
    _ssh_app,
    _task_failure,
)

# sbatch printed its receipt and still exited 1 (a site's wrapper failing after the submit): the job may exist
RECEIPT_RC1 = _task_failure(f"{_SLURM}; recode=1, stdout=Submitted batch job 12345\n, stderr=sbatch: wrapper failed\n")
# a bare id (--parsable) on stderr, exit 1: a receipt in the other stream
RECEIPT_STDERR = _task_failure(f"{_SLURM}; recode=1, stdout=, stderr=12345;cluster\n")
# sbatch killed by a signal (Python's returncode -9: OOM-killed, say) after the controller may have taken the job
# (#212 Part 2, review round 1, item 2): it printed nothing, or only the shell's word for the signal
KILLED = _task_failure(f"{_SLURM}; recode=-9, stdout=, stderr=\n")
KILLED_SAID = _task_failure(f"{_SLURM}; recode=-15, stdout=, stderr=Terminated\n")

_HELD = ("The spend confirmation still stands for that job, so hpc-bridge sends no further check for it (on this "
         "endpoint another check would submit another job).")


def _compute_runners(app, exc) -> list[_FakeRunner]:
    """Every compute runner's check fails with `exc`; the runners built are returned (each one's `canaries` counts the
    checks it sent)."""
    built: list[_FakeRunner] = []

    def factory(eid, user_endpoint_config=None, **_kw):
        r = _FakeRunner(eid, _Res(0, "", ""), canary_result=_failed_canary(exc))
        if (user_endpoint_config or {}).get("compute"):
            built.append(r)
        return r

    app.runner_factory = factory
    return built


def _checks(built: list[_FakeRunner]) -> int:
    return sum(r.canaries for r in built)


def test_a_receipt_in_either_stream_or_an_exit_0_is_no_refusal_of_these_terms():
    # (and a submit command killed by a signal — RED on 742c5f5: any code but 0/126/127 read as a refusal)
    for exc in (RECEIPT, RECEIPT_RC1, RECEIPT_STDERR, KILLED, KILLED_SAID):
        c = _failed_canary(exc)
        assert c.submit.may_have_queued and not _scheduler_refused(c.error, c.submit), exc
    refused = submit_answer("Cannot launch job a: m; recode=1, stdout=, stderr=sbatch: error: Invalid account\n")
    assert not refused.may_have_queued and not refused.receipt and _scheduler_refused(None, refused)
    assert _failed_canary(RECEIPT_RC1).submit.phrase(160) == (
        "the submit command printed a job receipt and exited 1, and parsl read no job id from it")
    # a signal is no reply of the scheduler's: its words are never quoted as one
    said = _failed_canary(KILLED_SAID).submit
    assert said.words is None and said.phrase(160) == (
        "the submit command was killed by a signal (recode=-15), and parsl read no job id")
    assert queued_cause(_failed_canary(KILLED)) == "its submit command was killed by a signal"


_EXIT_0 = "the submit command exited 0, and parsl read no job id from what it printed. "
_TIMED_OUT = f"its submit command timed out, and parsl does not kill it ({_QUOTED}: \"Command 'sbatch "
_KILLED = "the submit command was killed by a signal (recode=-9), and parsl read no job id. "
_MAY_BE_QUEUED = "The scheduler may have queued its job, which nothing here tracks — it may be billing. " + _HELD


@pytest.mark.parametrize("exc, why", [(RECEIPT, _EXIT_0), (TIMED_OUT, _TIMED_OUT), (KILLED, _KILLED)],
                         ids=["exit_0", "timed_out", "killed"])
async def test_a_submit_that_may_have_queued_holds_its_confirmation_sends_no_second_check_and_is_never_down(
        monkeypatch, exc, why):
    monkeypatch.setenv("HPC_BRIDGE_RELEASE_BACKOFF_S", "0")
    app = _ssh_app()
    built = _compute_runners(app, exc)
    res = await _ensure_endpoint_up(app, partition="debug", confirm_spend=True)
    rt = app.shapes["compute"]
    request = rt.user_endpoint_config["hpcb_block"]
    assert res.status == "provisioning" and res.block_state == "provisioning", res
    assert "REJECTED" not in res.notice and "was not created" not in res.notice and "bills nothing" not in res.notice
    assert res.notice.startswith(
        "the block's submission failed (submitted on partition 'debug', no account named): " + why), res.notice
    assert _MAY_BE_QUEUED in res.notice and "Before confirming spend again" not in res.notice
    assert "call stop_endpoint" in res.notice and "Not a queue wait: polling changes nothing." in res.notice
    # never voided: the confirmation stands for the job that may exist, and no rejection is recorded
    assert rt.spend_confirmed is True and rt.rejection is None and _checks(built) == 1
    # a poll — with confirm_spend=True again too — sends no further check: no second job on the old yes
    for again in (await _ensure_endpoint_up(app), await _ensure_endpoint_up(app, confirm_spend=True)):
        assert again.status == "provisioning" and _HELD in again.notice, again
    assert _checks(built) == 1 and rt.user_endpoint_config["hpcb_block"] == request
    # run_shell's command is not sent; it fails, saying the same
    out = await _run_shell(app, "hostname", shape="compute")
    assert out.phase == "failed" and _HELD in out.notice and "REJECTED" not in out.notice
    assert _checks(built) == 1 and all(r.commands == [] for r in built)
    # the stop releases the endpoint's blocks: never "nothing to cancel … REJECTED … no block was created"
    real = commands._run_shell
    monkeypatch.setattr("hpc_bridge.commands._run_shell", _released_none)
    stop = await _stop_endpoint(app)
    assert stop.status == "down" and "REJECTED" not in stop.notice and "no block was created" not in stop.notice
    # …and ends the confirmation: a block after it is the user's yes again, a new block request
    monkeypatch.setattr("hpc_bridge.commands._run_shell", real)
    assert (await _ensure_endpoint_up(app)).status == "needs_confirmation"
    await _ensure_endpoint_up(app, confirm_spend=True)
    assert app.shapes["compute"].user_endpoint_config["hpcb_block"] != request and _checks(built) == 2


async def test_a_timed_out_submit_on_a_facility_endpoint_is_held_and_says_its_stop_cancels_nothing(monkeypatch):
    from tests.fakes import fake_mep_entry
    from tests.test_mep_server import _acct_app
    from tests.test_mep_server import _connect as _connect_mep

    app = _acct_app()
    await _connect_mep(app, monkeypatch, entry=fake_mep_entry(account_required=True))
    built = _compute_runners(app, TIMED_OUT)
    res = await _ensure_endpoint_up(app, shape="compute", partition="compute", account="hpcbmep", confirm_spend=True)
    assert res.status == "provisioning" and _MAY_BE_QUEUED in res.notice, res.notice
    assert "it cancels nothing on a facility endpoint" in res.notice and "shape='login'" not in res.notice
    assert app.shapes["compute"].spend_confirmed is True and app.shapes["compute"].rejection is None
    await _ensure_endpoint_up(app, shape="compute")
    assert _checks(built) == 1


async def test_a_receipt_with_a_nonzero_exit_is_held_too_and_never_called_rejected(monkeypatch):
    for exc in (RECEIPT_RC1, RECEIPT_STDERR):
        app = _ssh_app()
        built = _compute_runners(app, exc)
        res = await _ensure_endpoint_up(app, partition="debug", confirm_spend=True)
        assert res.status == "provisioning" and "REJECTED" not in res.notice and _HELD in res.notice, res.notice
        assert "printed a job receipt" in res.notice
        assert app.shapes["compute"].spend_confirmed is True and app.shapes["compute"].rejection is None
        await _ensure_endpoint_up(app)
        assert _checks(built) == 1


@pytest.mark.parametrize("exc", [RECEIPT, TIMED_OUT], ids=["exit_0", "timed_out"])
async def test_a_held_submit_keeps_its_block_request_on_the_record_for_a_later_server(monkeypatch, exc):
    from tests.test_restart_block_record import EID as REC_EID
    from tests.test_restart_block_record import _connect, _open, _server, _Slurm

    s1 = _server(monkeypatch, _Slurm(), canary=_failed_canary(exc), earlier_dead=False)
    await _connect(s1)
    st = await _ensure_endpoint_up(s1, confirm_spend=True)
    assert st.status == "provisioning" and _HELD in st.notice
    rows = _open(REC_EID)
    assert [r["request"] for r in rows] == [str(s1.shapes["compute"].user_endpoint_config["hpcb_block"])]
