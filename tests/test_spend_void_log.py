"""A refusal read from a block request's own user endpoint log voids the spend confirmation — per life, under the stop's
own conditions, and for good (#212, Part 2; the user's decision D1).

The lost-result race (upstream globus/globus-compute#2217): the user endpoint fails our check with bad state when the
scheduler refuses its block, and its report never leaves it, so the service lists the check as queued for good. The
pilot probe quotes the scheduler's reply from that user endpoint's log as "likely REJECTED" and kept the block
`provisioning` with the confirmation standing — and after `runner._CANARY_MAX_WAIT_S` the runner re-sent a check, the
manager restarted that user endpoint, and it submitted again on a yes the user was told was refused.

Now, where the probe quotes such a refusal, ensure_endpoint_up looks once more on the login node with the stop's own
evidence (scheduler_ops._uep_evidence_cmd, the refusal read again between its two samples) and voids the confirmation
only when the stop would settle that check `lost`: batch mode (`init_blocks` 0), every check of ours for that block
request taken before its user endpoint's bad state and at least 35 s ago, no process and no fresh pid file, the manager's
log showing that life's exit with nothing after it, two samples that agree — and the refusal is the one of exactly the
life the evidence judged (`HPCB_LIFE`), never an earlier life's. Such a void is FINAL: the check's `lost` verdict is
recorded once, as a stop records its own, and the answer, the re-ask and the stop all reuse it; nothing reads the log
again. Anywhere short of that the answer is as before: likely REJECTED, `provisioning`, the confirmation kept.
"""
import math
import os
import subprocess
import sys
import time

import pytest

from hpc_bridge import scheduler_ops, server, warmth
from hpc_bridge.context import Block
from hpc_bridge.ledger import Ledger
from hpc_bridge.lifecycle import EndpointState
from hpc_bridge.models import ShellOutcome
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx, ShapeRuntime, _ensure_endpoint_up, _run_shell, _stop_endpoint
from hpc_bridge.state import SentCheckStore
from tests.test_rejected_words import (  # noqa: F401  (_short_gap: the autouse fixture its cells need)
    _LIKELY,
    _QUOTED,
    WORDS,
    _new_life,
    _short_gap,
    _stub_path,
)
from tests.test_server import _FakeRunner, _Res, _settle_clock, _skew
from tests.test_uep_evidence import (
    REJECTED,
    _fixture,
    _lost_check_app,
    _put_cell,
    _run,
    _two_minutes_ago,
    _UuidFacility,
)

needs_posix_shell = pytest.mark.skipif(sys.platform == "win32", reason="the login node's shell: sh, awk, ps, find, date")

EID = REJECTED.eid
_UEP = f"uep.{EID}.{REJECTED.uuid}"
_VOIDED = ("The new block was not created: nothing is queued and it bills nothing (time an earlier block ran stays in "
           "session_spend). Not a queue wait, and nothing retries it.")
_LOST = (f"hpc-bridge's check for the block on the default partition (task check-1) cannot run: its user endpoint on the "
         f"login node ({_UEP}) received it and went into bad state (at 20")
_REASK = "Confirm spend again with the user: the scheduler REJECTED the last block submission"


def _login(monkeypatch, root, tmp_path, *, before_evidence=None, mangle=None):
    """The login channel: the pilot probe and the evidence command RUN against `root` as the login node's Globus Compute
    directory (`before_evidence`: called just before the evidence command runs; `mangle`: rewrites its stdout); a
    release finds nothing (after the facility reads the endpoint's template, as the login shape's provision does).
    Returns the commands run, in order, as (kind, command)."""
    path, log = _stub_path(tmp_path), []

    async def run(a, command, session_id="default", shape="compute"):
        kind = "evidence" if "HPCB_UEP" in command else "probe" if "HPCB_ERR" in command else "release"
        log.append((kind, command))
        if kind == "evidence":
            if before_evidence is not None:
                before_evidence()
            out = _run(command, root)
            return ShellOutcome(phase="complete", exit_code=0, stdout=mangle(out) if mangle else out,
                                block_state="warm")
        if kind == "probe":
            env = {**os.environ, "GLOBUS_COMPUTE_USER_DIR": str(root), "USER": "u", "PATH": path}
            res = subprocess.run(["bash", "-c", command], env=env, capture_output=True, text=True, timeout=60)
            return ShellOutcome(phase="complete", exit_code=res.returncode, stdout=res.stdout, block_state="warm")
        adopt = getattr(a.facility, "adopt_endpoint", None)
        if adopt is not None and a.state.endpoint_id:
            await adopt(a.state.endpoint_id)
        return ShellOutcome(phase="complete", exit_code=0, stdout="released none\n", block_state="warm")

    monkeypatch.setattr(server, "_run_shell", run)
    return log


def _kinds(log) -> list[str]:
    return [k for k, _ in log]


def _reads_the_log(log) -> list[str]:
    """The commands that read a user endpoint's refusal or its fate: the probe's refusal read, the evidence."""
    return [k for k, c in log if "HPCB_UEP" in c or "HPCB_REFUSED" in c]


async def _refused(monkeypatch, tmp_path, *, compute: str | None = None, **kw):
    """The REJECTED cell's state (submit_policy_rejected 1792136208): spend confirmed on a fresh user endpoint, its check
    queued for good at the service, taken two minutes ago (`taken_ago`), and the block cold past the grace; on the login
    node the block request's user endpoint log holds the scheduler's refusal in its current life, then its bad state
    and shutdown, and the manager's log that life's stop. `compute`: that log's text instead (before the shift)."""
    skew = _skew(monkeypatch)
    _settle_clock(monkeypatch, skew)
    app, runner, block = await _lost_check_app(monkeypatch, **kw)
    root = tmp_path / "gc"
    _md, ud, _shift = _put_cell(root, REJECTED, block, started=_two_minutes_ago(), compute=compute)
    app.shapes["compute"].block.cold_since = time.monotonic() - 60
    return app, runner, block, root, ud


def _still_as_before(app, res, log, runner):
    """Short of the conditions, nothing changed: likely REJECTED, `provisioning`, the confirmation and the check kept."""
    rt = app.shapes["compute"]
    assert res.status == "provisioning", res.notice
    assert rt.spend_confirmed is True and rt.rejection is None and rt.block.may_be_queued is None
    assert "check-1" not in app.resolved_checks and len(runner.checks) == 1
    assert len(Ledger.open().open_blocks(EID)) == 1          # the block request's record stays open


# --- the void, where every condition holds ------------------------------------------------------------------------

@needs_posix_shell
async def test_a_refusal_of_the_current_life_under_the_stops_conditions_voids_once_and_every_answer_agrees(
        monkeypatch, tmp_path):
    # RED on 6b385c5: the answer stayed `provisioning` "likely REJECTED", the confirmation stood, and after
    # _CANARY_MAX_WAIT_S the runner re-sent a check on it, which started that user endpoint again
    app, runner, _block, root, _ud = await _refused(monkeypatch, tmp_path)
    log = _login(monkeypatch, root, tmp_path)
    rt = app.shapes["compute"]
    assert len(Ledger.open().open_blocks(EID)) == 1
    res = await _ensure_endpoint_up(app)
    assert res.status == "down" and res.block_state == "cold", res.notice
    n = res.notice
    assert n.startswith("the scheduler REJECTED the block submission (submitted on the default partition"), n
    assert f"Its reply, {_QUOTED}: \"{WORDS}\". {_VOIDED}" in n and "likely" not in n and "not yet conclusive" not in n
    assert _LOST in n and n.endswith("which is why the Globus Compute service still lists it as queued.")
    assert _kinds(log) == ["probe", "evidence"]                 # one look, the refusal read again inside it
    # the check's verdict, recorded once as a stop records its own; the confirmation voided as a rejection voids it
    assert app.resolved_checks["check-1"] == "lost" and len(runner.checks) == 1
    assert rt.spend_confirmed is False and rt.rejection is not None and rt.rejection.by_scheduler is True
    cause = rt.rejection.cause
    assert cause.startswith("the scheduler replied ") and "Job violates accounting/QOS policy" in cause
    assert Ledger.open().open_blocks(EID) == []                 # the block request's record closed, as a void closes it
    # the re-ask and the stop reuse that one verdict: nothing reads the log again, and no check is sent
    del log[:]
    again = await _ensure_endpoint_up(app)
    assert again.status == "needs_confirmation" and _REASK in again.notice and cause in again.notice, again.notice
    shell = await _run_shell(app, "hostname")
    assert shell.phase == "needs_confirmation" and _REASK in shell.notice
    stop = await _stop_endpoint(app)
    assert stop.status == "down" and stop.spend_stopped is True, stop.notice
    assert stop.notice.startswith(f"nothing to cancel: the scheduler REJECTED the block's submission ({cause}), so no "
                                  "block was created and none bills (released none).")
    assert _reads_the_log(log) == [] and "evidence" not in _kinds(log) and len(runner.checks) == 1


@needs_posix_shell
async def test_a_block_after_the_void_is_a_new_request_and_never_answered_with_the_old_refusal(monkeypatch, tmp_path):
    # the trap a void could leave: the old check's answer still on the runtime, so a re-confirm that sends no check (the
    # manager offline) was answered with the refusal of the request before it
    app, runner, block, root, _ud = await _refused(monkeypatch, tmp_path)
    log = _login(monkeypatch, root, tmp_path)
    assert (await _ensure_endpoint_up(app)).status == "down"
    rt = app.shapes["compute"]
    app.facility.manager_up = False                              # nothing reaches a check now
    res = await _ensure_endpoint_up(app, confirm_spend=True)
    assert res.status == "provisioning" and "REJECTED" not in res.notice and "refused" not in res.notice, res.notice
    assert rt.spend_confirmed is True and rt.rejection is None
    new = rt.user_endpoint_config["hpcb_block"]
    assert new != block                                          # a new block request: a user endpoint of its own
    app.facility.manager_up = None
    del log[:]
    assert (await _ensure_endpoint_up(app)).status == "provisioning"
    assert rt.runner is not runner and rt.runner.sent_block(rt.runner.checks[-1]) == new
    assert len(runner.checks) == 1 and app.resolved_checks["check-1"] == "lost"
    assert [r["request"] for r in Ledger.open().open_blocks(EID)] == [str(new)]


@needs_posix_shell
async def test_a_restarted_server_finds_the_voided_check_settled_and_its_request_closed(monkeypatch, tmp_path):
    app, _runner, _block, root, _ud = await _refused(monkeypatch, tmp_path)
    _login(monkeypatch, root, tmp_path)
    assert (await _ensure_endpoint_up(app)).status == "down"
    await warmth._flush_all(app)
    assert SentCheckStore().load(EID) == [] and Ledger.open().open_blocks(EID) == []
    restarted = AppCtx(facility=_UuidFacility(), profile=Profile(), state=EndpointState(endpoint_id=EID))
    restarted.shapes["login"] = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"},
                                             runner=_FakeRunner(EID, _Res(0, "", "")),
                                             block=Block(warm_confirmed_at=time.monotonic()))
    log = _login(monkeypatch, root, tmp_path)
    res = await _stop_endpoint(restarted)
    assert res.status == "down" and res.spend_stopped is True, res.notice
    assert _reads_the_log(log) == []                             # nothing left on the record to look at


# --- short of the conditions: as before -----------------------------------------------------------------------------

@needs_posix_shell
async def test_a_new_life_starting_between_the_probe_and_the_void_keeps_the_confirmation(monkeypatch, tmp_path):
    # the blocker of the first attempt: the probe read an earlier life's refusal while a new life was submitting. The
    # look made to void reads the log again: that user endpoint is starting again, and the refusal is no longer its
    # current life's
    app, runner, block, root, ud = await _refused(monkeypatch, tmp_path)
    log_file = ud / "endpoint.log"
    log = _login(monkeypatch, root, tmp_path,
                 before_evidence=lambda: log_file.write_text(log_file.read_text() + _new_life(block)))
    res = await _ensure_endpoint_up(app)
    assert f"{_QUOTED}: \"{WORDS}\". {_LIKELY}" in res.notice    # what the probe read, as before
    assert _kinds(log) == ["probe", "evidence"]
    _still_as_before(app, res, log, runner)


@needs_posix_shell
@pytest.mark.parametrize("init_blocks", [1, None], ids=["interactive", "unknown"])
async def test_a_user_endpoint_that_starts_a_block_by_itself_is_never_voided_on_its_log(monkeypatch, tmp_path,
                                                                                       init_blocks):
    # with init_blocks 1 any new life of it bills, task or not: the stop's evidence is never read there, nor this
    app, runner, _block, root, _ud = await _refused(monkeypatch, tmp_path, init_blocks=init_blocks)
    log = _login(monkeypatch, root, tmp_path)
    res = await _ensure_endpoint_up(app)
    assert f"{_QUOTED}: \"{WORDS}\". {_LIKELY}" in res.notice and "evidence" not in _kinds(log)
    _still_as_before(app, res, log, runner)


@needs_posix_shell
async def test_a_check_under_35_s_old_is_never_voided_on_its_log(monkeypatch, tmp_path):
    # its start request may not have reached the manager yet (its 30 s grace for a cached one): nothing is looked at
    app, runner, _block, root, _ud = await _refused(monkeypatch, tmp_path, taken_ago=20.0)
    log = _login(monkeypatch, root, tmp_path)
    res = await _ensure_endpoint_up(app)
    assert _LIKELY in res.notice and "evidence" not in _kinds(log)
    _still_as_before(app, res, log, runner)


@needs_posix_shell
@pytest.mark.parametrize("alive", ["process", "pid_file"])
async def test_a_user_endpoint_still_running_or_refreshing_its_pid_file_is_never_voided(monkeypatch, tmp_path, alive):
    app, runner, _block, root, ud = await _refused(monkeypatch, tmp_path)
    log = _login(monkeypatch, root, tmp_path)
    proc = None
    if alive == "process":
        proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)", _UEP])
    else:
        (ud / "daemon.pid").write_text("886\n")                  # refreshed every 15 s while it lives
    try:
        res = await _ensure_endpoint_up(app)
    finally:
        if proc is not None:
            proc.kill()
            proc.wait()
    assert _LIKELY in res.notice and "evidence" in _kinds(log)
    _still_as_before(app, res, log, runner)


@needs_posix_shell
async def test_two_samples_that_disagree_never_void(monkeypatch, tmp_path):
    # a process of that user endpoint showed up between the samples: it changed while hpc-bridge looked
    app, runner, _block, root, _ud = await _refused(monkeypatch, tmp_path)
    log = _login(monkeypatch, root, tmp_path,
                 mangle=lambda out: out.replace(f"HPCB_PS 2 {REJECTED.uuid} 0", f"HPCB_PS 2 {REJECTED.uuid} 1"))
    res = await _ensure_endpoint_up(app)
    assert _LIKELY in res.notice and "evidence" in _kinds(log)
    _still_as_before(app, res, log, runner)


@needs_posix_shell
async def test_a_record_on_disk_that_cannot_be_read_never_voids(monkeypatch, tmp_path):
    # a check of that block request may be on it, unseen (as the stop rules: fail closed)
    app, runner, _block, root, _ud = await _refused(monkeypatch, tmp_path)
    log = _login(monkeypatch, root, tmp_path)

    async def unreadable(eid, timeout=5.0):
        return [], "it could not be read (EIO)"

    monkeypatch.setattr(warmth, "_read_checks", unreadable)
    res = await _ensure_endpoint_up(app)
    assert _LIKELY in res.notice and "evidence" not in _kinds(log)
    _still_as_before(app, res, log, runner)


@needs_posix_shell
@pytest.mark.parametrize("taken_ago", [10.0, 120.0], ids=["too_recent", "settled"])
async def test_another_processs_check_on_the_record_for_the_same_request_is_judged_too(monkeypatch, tmp_path,
                                                                                      taken_ago):
    # a check of that block request this process does not hold (another server's, or this one's before a restart):
    # every check of ours for it must be settled, as for the stop — too recent, nothing is voided; settled, it is
    # recorded `lost` with ours and leaves the record
    app, runner, block, root, _ud = await _refused(monkeypatch, tmp_path)
    log = _login(monkeypatch, root, tmp_path)
    await warmth._flush_all(app)
    rows = SentCheckStore().load(EID)
    rows.append({"task_id": "other-1", "no_id": False, "partition": None, "account": None,
                 "sent_at": time.time() - taken_ago, "what": "check", "ceiling_at": None, "block": block,
                 "taken_at": time.time() - taken_ago})
    SentCheckStore().save(EID, rows)
    res = await _ensure_endpoint_up(app)
    if taken_ago < 35:
        assert _LIKELY in res.notice and "evidence" not in _kinds(log)
        _still_as_before(app, res, log, runner)
        return
    assert res.status == "down" and "(task check-1, other-1) cannot run" in res.notice, res.notice
    assert app.resolved_checks["check-1"] == app.resolved_checks["other-1"] == "lost"
    await warmth._flush_all(app)
    assert SentCheckStore().load(EID) == []


def _odd_row(request: int, fields: dict) -> dict:
    """A check another process wrote for block request `request`, `fields` replacing what it holds."""
    return {"task_id": "other-odd", "no_id": False, "partition": None, "account": None, "sent_at": time.time() - 300,
            "what": "check", "ceiling_at": None, "block": request, "taken_at": time.time() - 300, **fields}


@needs_posix_shell
@pytest.mark.parametrize("whose, fields, voided", [
    ("another_request", {"sent_at": "soon"}, True),
    ("this_request", {"sent_at": "soon"}, False),
    ("this_request", {"taken_at": "a while ago"}, False),
    ("unreadable_block", {"block": "12345"}, False),
    # review round 2, R2-2 — RED on 69d9eba: json reads the NaN literal, `now - nan` is NaN, every age test is False,
    # and the check was judged lost on an age nobody knows
    ("this_request", {"taken_at": math.nan}, False),
    ("this_request", {"sent_at": math.inf}, False),
], ids=["another_requests_odd_row", "this_requests_odd_sent_at", "this_requests_odd_taken_at", "an_odd_block",
        "this_requests_nan_taken_at", "this_requests_infinite_sent_at"])
async def test_a_malformed_row_on_the_record_never_breaks_the_answer_and_never_voids_for_its_request(
        monkeypatch, tmp_path, whose, fields, voided):
    # review round 1, item 1 — RED on 742c5f5: every row not this process's was converted before any condition, so a
    # row whose `sent_at` is no number (the store checks only its task id) raised ValueError under app.lock out of
    # ensure_endpoint_up. A row of another block request is never read; one of this request that cannot be read, or
    # one whose block request cannot be read, fails closed: no void
    app, runner, block, root, _ud = await _refused(monkeypatch, tmp_path)
    log = _login(monkeypatch, root, tmp_path)
    await warmth._flush_all(app)
    rows = SentCheckStore().load(EID)
    rows.append(_odd_row(block + 1 if whose == "another_request" else block, fields))
    SentCheckStore().save(EID, rows)
    res = await _ensure_endpoint_up(app)
    if voided:
        assert res.status == "down" and "(task check-1) cannot run" in res.notice, res.notice
        return
    assert _LIKELY in res.notice and "evidence" not in _kinds(log)
    _still_as_before(app, res, log, runner)


def test_a_row_read_back_with_a_sent_at_that_is_no_number_is_read_as_unknown_never_raised():
    # (the conversion the stop shares: a stop over such a row raised the same way)
    c = warmth._row_check({"task_id": "t-1", "sent_at": "soon", "ceiling_at": "x", "taken_at": True, "block": 8})
    assert (c.tid, c.sent_at, c.ceiling_at, c.taken_at, c.block) == ("t-1", 0.0, None, None, 8)
    # a time that is no finite number is none either (review round 2, R2-2)
    odd = warmth._row_check({"task_id": "t-2", "sent_at": math.inf, "ceiling_at": -math.inf, "taken_at": math.nan})
    assert (odd.sent_at, odd.ceiling_at, odd.taken_at) == (0.0, None, None)
    assert warmth._unreadable_row({"task_id": "t-2", "taken_at": math.nan})


@pytest.mark.parametrize("row", [
    {"task_id": "no-id-otherproc-1", "no_id": True, "sent_at": "soon"},
    {"task_id": "no-id-otherproc-1", "no_id": True, "sent_at": "1765000000.5"},
    {"task_id": "check-9", "no_id": False, "sent_at": 1.0, "taken_at": math.nan, "block": 7},
], ids=["id_less_word", "id_less_numeric_string", "nan_taken_at"])
async def test_a_stop_over_a_row_it_cannot_read_fails_closed_call_after_call(monkeypatch, row):
    # review round 2, R2-1 — RED on 69d9eba: an id-less row (a submit written before the service answered with an id:
    # another process's, or this one's before a restart) whose `sent_at` is no number read as sent at the epoch, so on a
    # fresh-user-endpoint endpoint it was dropped as `unsent` and the stop said `down`, spend stopped, over a submit that
    # may be queued. Such a row is the record's problem now, as an unreadable record is: `draining`, and it stays on
    # the record, so the next stop says so too (until teardown_endpoint)
    from tests.test_server import _restarted_app, _scripted_login

    _settle_clock(monkeypatch, _skew(monkeypatch))
    full = {"partition": None, "account": None, "what": "check", "ceiling_at": None, "block": 7, "taken_at": None,
            **row}
    SentCheckStore().save("fake-eid", [full])
    app = _restarted_app(monkeypatch, "fake-eid", None)
    app.facility.fresh_ueps = True             # this plugin's endpoints: an id-less row is dropped past the bound
    _scripted_login(monkeypatch)
    for _ in range(2):
        res = await _stop_endpoint(app)
        assert res.status == "draining" and res.spend_stopped is not True, (res.status, res.notice)
        assert ("record of the checks it sent to this endpoint cannot be trusted — a row on it holds a time that is no "
                "finite number — so a check of an earlier session may still be queued there") in res.notice
        await warmth._flush_all(app)
        assert [r["task_id"] for r in SentCheckStore().load("fake-eid")] == [row["task_id"]]


_ANSWER = "recode=1, stdout=, stderr=sbatch: error: AssocMaxSubmitJobLimit"


def _logged(answer: str, *, drop_reply: bool = False) -> str:
    """The cell's log with the submit command's answer in its bad-state records replaced (`drop_reply`: the scheduler's
    second line dropped too)."""
    text = _fixture(REJECTED.compute).replace(_ANSWER, answer)
    if drop_reply:
        text = "\n".join(ln for ln in text.split("\n") if not ln.startswith("sbatch: error: Batch job")) + "\n"
    return text


@needs_posix_shell
@pytest.mark.parametrize("compute", [
    _logged("recode=0, stdout=, stderr=sbatch: error: AssocMaxSubmitJobLimit"),
    _logged("recode=1, stdout=Submitted batch job 4242, stderr=sbatch: error: AssocMaxSubmitJobLimit"),
    _fixture(REJECTED.compute).replace(
        "Could not read job ID from submit command standard output; " + _ANSWER,
        "Command 'sbatch /home/u/x.submit' timed out after 30 seconds"),
    _logged("recode=-9, stdout=, stderr=", drop_reply=True),
], ids=["exit_0", "receipt", "timed_out", "killed"])
async def test_an_exit_0_a_receipt_or_a_timeout_in_the_log_never_voids(monkeypatch, tmp_path, compute):
    # the job may exist (#212's Part 1): no refusal of these terms, so nothing is looked at and the confirmation stands.
    # A submit command killed by a signal (review round 1, item 2: sbatch OOM-killed after the controller took the job)
    # may have queued it too — RED on 742c5f5, where -9 read as a refusal and voided the yes
    app, runner, _block, root, _ud = await _refused(monkeypatch, tmp_path, compute=compute)
    log = _login(monkeypatch, root, tmp_path)
    res = await _ensure_endpoint_up(app)
    assert "REJECTED the block" not in res.notice and "evidence" not in _kinds(log), res.notice
    _still_as_before(app, res, log, runner)


# --- the pieces: the refusal read inside the evidence, tied to the life it judged ----------------------------------

def _evidence_out(root, block: int) -> str:
    return _run(scheduler_ops._uep_evidence_cmd(EID, [block], refusal=block), root)


def _judged(out: str, block: int):
    return scheduler_ops._read_uep_evidence(out, EID, [("k", block, 120.0)])["k"]


def _without_refusal(text: str) -> str:
    """A life whose bad state carries no submit command's answer (a pilot that died, say): its records' "Failed to start
    block" lines and the scheduler's lines gone."""
    return "\n".join(ln for ln in text.split("\n")
                     if "Failed to start block" not in ln and not ln.startswith("sbatch: error:")) + "\n"


@needs_posix_shell
def test_the_refusal_read_between_the_samples_names_the_life_the_evidence_judged(tmp_path):
    root = tmp_path / "gc"
    _md, ud, _ = _put_cell(root, REJECTED, 8, started=_two_minutes_ago())
    out = _evidence_out(root, 8)
    ev = _judged(out, 8)
    lines = (ud / "endpoint.log").read_text().split("\n")
    begins = next(i for i, ln in enumerate(lines, 1) if ln.startswith("========== Endpoint begins: "))
    assert ev.lost and ev.life == begins, ev
    assert f"HPCB_LIFE {REJECTED.uuid} {begins}" in out.split("\n")
    first, second = out.index("HPCB_NOW 1 "), out.index("HPCB_NOW 2 ")
    assert first < out.index("HPCB_LIFE ") < second              # read between the two samples, which agree
    answer = scheduler_ops._life_refusal(out, EID, ev)
    assert answer is not None and answer.words == WORDS and answer.recode == "1"
    # another life's line, two logs read, or a user endpoint not the one judged: no refusal of that life
    other = out.replace(f"HPCB_LIFE {REJECTED.uuid} {begins}", f"HPCB_LIFE {REJECTED.uuid} {begins + 1}")
    assert scheduler_ops._life_refusal(other, EID, ev) is None
    twice = out + f"HPCB_LIFE {REJECTED.uuid} {begins}\n"
    assert scheduler_ops._life_refusal(twice, EID, ev) is None
    stranger = out.replace(f"HPCB_LIFE {REJECTED.uuid}", f"HPCB_LIFE {REJECTED.login_uuid}")
    assert scheduler_ops._life_refusal(stranger, EID, ev) is None
    assert scheduler_ops._life_refusal(out, EID, ev._replace(lost=False)) is None


@needs_posix_shell
def test_an_earlier_lifes_refusal_is_never_the_judged_lifes(tmp_path):
    # its first life refused; its current life went into bad state for another reason, shut down, and stopped for good:
    # the evidence settles the check, but the refusal is no answer of the life it judged
    raw = _fixture(REJECTED.compute)
    lines = raw.split("\n")
    current = _without_refusal("\n".join(lines[2:]))            # the same life again, from its start_interchange
    root = tmp_path / "gc"
    _put_cell(root, REJECTED, 8, started=_two_minutes_ago(), compute=raw + current)
    out = _evidence_out(root, 8)
    ev = _judged(out, 8)
    assert ev.lost, ev
    assert "HPCB_LIFE" not in out and "HPCB_REFUSED" not in out
    assert scheduler_ops._life_refusal(out, EID, ev) is None


@needs_posix_shell
@pytest.mark.parametrize("answer", [
    "recode=0, stdout=, stderr=sbatch: error: AssocMaxSubmitJobLimit",
    "recode=1, stdout=Submitted batch job 4242, stderr=sbatch: error: AssocMaxSubmitJobLimit",
    "recode=127, stdout=, stderr=sbatch: command not found",
    "recode=-9, stdout=, stderr=",
    "recode=-15, stdout=, stderr=Terminated",
], ids=["exit_0", "receipt", "not_run", "killed", "killed_said"])
def test_the_judged_lifes_answer_must_be_a_refusal_of_these_terms(tmp_path, answer):
    root = tmp_path / "gc"
    _put_cell(root, REJECTED, 8, started=_two_minutes_ago(), compute=_logged(answer, drop_reply=True))
    out = _evidence_out(root, 8)
    ev = _judged(out, 8)
    assert ev.lost and "HPCB_LIFE" in out
    assert scheduler_ops._life_refusal(out, EID, ev) is None


@pytest.mark.parametrize("refusal", [9, 0, "8; rm -rf ~", True, 1.5])
def test_the_refusal_read_is_built_only_for_a_block_request_the_command_samples(refusal):
    with pytest.raises(ValueError):
        scheduler_ops._uep_evidence_cmd(EID, [8], refusal=refusal)


def test_the_stop_alone_never_reads_a_refusal():
    assert "HPCB_REFUSED" not in scheduler_ops._uep_evidence_cmd(EID, [8])
    assert "HPCB_REFUSED" in scheduler_ops._uep_evidence_cmd(EID, [8], refusal=8)


def test_the_probe_says_when_its_verdict_quoted_a_refusal_of_these_terms():
    refused = "HPCB_NOW 1\nHPCB_REFUSED ; recode=1, stdout=, stderr=sbatch: error: no\n"
    assert scheduler_ops._logged_refusal(refused) is not None
    for no in ("HPCB_NOW 1\nHPCB_REFUSED ; recode=0, stdout=, stderr=\n",
               "HPCB_NOW 1\nHPCB_REFUSED ; recode=1, stdout=Submitted batch job 1, stderr=\n",
               "HPCB_NOW 1\nHPCB_REFUSED ; recode=-9, stdout=, stderr=\n",
               "HPCB_NOW 1\nHPCB_REFUSED ; recode=-15, stdout=, stderr=Terminated\n",
               "HPCB_NOW 1\nHPCB_REFUSED Failed to start block 0: Command 'sbatch x' timed out after 30 seconds\n",
               "HPCB_NOW 1\n"):
        assert scheduler_ops._logged_refusal(no) is None, no
