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

run_shell and reset_session void by the same rule: their cold answer on the compute block hands its probe to the same
look and records the same verdict (the last section).
"""
import asyncio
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
from hpc_bridge.server import AppCtx, ShapeRuntime, _ensure_endpoint_up, _reset_session, _run_shell, _stop_endpoint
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

@pytest.mark.slow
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


@pytest.mark.slow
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


@pytest.mark.slow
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

@pytest.mark.slow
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


@pytest.mark.slow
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


@pytest.mark.slow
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


@pytest.mark.slow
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


# --- a row on the record of checks may hold anything JSON holds (the store checks only its task id) -----------------
# One rule (review rounds 1-3): a time that is no finite JSON number — a word, a numeric string, NaN, an infinity, a whole
# number too large for a float — reads as unknown, and nothing raises. A row with a task id is always adopted and looked
# up: a command with an unknown ceiling holds the stop, a finished task resolves and leaves the record, and a check
# whose taken time is unknown is never judged by the evidence — so neither the stop nor the void settles it. Only an
# id-less row with no usable `sent_at` (nothing can look it up, and no time can age it out) makes the record untrusted.

HUGE = 10 ** 400   # json reads any whole number; float() of it overflows


def _odd_row(request: int, fields: dict) -> dict:
    """A check another process wrote for block request `request`, `fields` replacing what it holds."""
    return {"task_id": "other-odd", "no_id": False, "partition": None, "account": None, "sent_at": time.time() - 300,
            "what": "check", "ceiling_at": None, "block": request, "taken_at": time.time() - 300, **fields}


@pytest.mark.slow
@needs_posix_shell
@pytest.mark.parametrize("whose, fields, voided", [
    ("another_request", {"sent_at": "soon"}, True),    # never read
    ("this_request", {"sent_at": "soon"}, True),       # a time the void does not use reads as unknown: judged with ours
    ("this_request", {"sent_at": HUGE}, True),         # (R3-1: no OverflowError)
    ("this_request", {"ceiling_at": HUGE}, True),
    ("this_request", {"partition": ["cpu"]}, True),    # (round 4: a term that is no string — its notice hashed it)
    ("this_request", {"account": {"a": 1}}, True),
    ("this_request", {"taken_at": "a while ago"}, False),   # its age unknown: nothing can judge it
    ("this_request", {"taken_at": math.nan}, False),        # (R2-2: `now - nan` failed every age test)
    ("this_request", {"taken_at": HUGE}, False),            # (R3-1)
    ("this_request", {"no_id": True}, False),               # an id-less submit: no task id to judge
    ("unreadable_block", {"block": "12345"}, False),        # a block request that cannot be read may be this one
], ids=["another_requests_odd_sent_at", "this_requests_odd_sent_at", "this_requests_huge_sent_at",
        "this_requests_huge_ceiling_at", "this_requests_list_partition", "this_requests_object_account",
        "this_requests_odd_taken_at", "this_requests_nan_taken_at",
        "this_requests_huge_taken_at", "this_requests_id_less_row", "an_odd_block"])
async def test_a_malformed_row_on_the_record_never_breaks_the_answer_and_voids_only_on_what_it_can_read(
        monkeypatch, tmp_path, whose, fields, voided):
    # review round 1 (RED on 742c5f5: a `sent_at` that was no number raised ValueError under app.lock out of
    # ensure_endpoint_up), round 2 (NaN), round 3 (a huge whole number raised OverflowError)
    app, runner, block, root, _ud = await _refused(monkeypatch, tmp_path)
    log = _login(monkeypatch, root, tmp_path)
    await warmth._flush_all(app)
    rows = SentCheckStore().load(EID)
    rows.append(_odd_row(block + 1 if whose == "another_request" else block, fields))
    SentCheckStore().save(EID, rows)
    res = await _ensure_endpoint_up(app)
    if voided:
        tasks = "check-1" if whose == "another_request" else "check-1, other-odd"
        assert res.status == "down" and f"(task {tasks}) cannot run" in res.notice, res.notice
        return
    assert _LIKELY in res.notice and "evidence" not in _kinds(log)
    _still_as_before(app, res, log, runner)


def test_a_time_on_the_record_is_a_finite_number_or_unknown_and_reading_it_never_raises():
    for odd in ("soon", "1765000000.5", True, None, math.nan, math.inf, -math.inf, HUGE, -HUGE, [1], {"t": 1}):
        assert warmth._row_number(odd) is None, odd
    assert warmth._row_number(1765000000) == 1765000000.0 and warmth._row_number(0.5) == 0.5
    c = warmth._row_check({"task_id": "t-1", "sent_at": "soon", "ceiling_at": HUGE, "taken_at": math.nan, "block": 8})
    assert (c.tid, c.sent_at, c.ceiling_at, c.taken_at, c.block) == ("t-1", 0.0, None, None, 8)
    # a partition or an account is read only as a string (round 4: a list or an object broke the notices, which hash it)
    terms = [warmth._row_check({"task_id": "t-3", "partition": p, "account": a}).terms
             for p, a in ((["cpu"], {"a": 1}), (7, True), ("cpu", "acct"))]
    assert terms == [(None, None), (None, None), ("cpu", "acct")]
    # only an id-less row with no usable `sent_at` is one nothing can place
    assert warmth._unplaced({"task_id": "n-1", "no_id": True}) and warmth._unplaced(
        {"task_id": "n-1", "no_id": True, "sent_at": "soon"})
    assert not warmth._unplaced({"task_id": "n-1", "no_id": True, "sent_at": 1765000000.0})
    assert not warmth._unplaced({"task_id": "t-1", "sent_at": "soon", "taken_at": math.nan})


def _restarted_on(monkeypatch, row: dict, client=None):
    """A server restarted onto endpoint "fake-eid" of this plugin (fresh user endpoints), whose record holds `row` alone
    (with the fields a row carries); `client`: what the service answers a lookup with."""
    from tests.test_server import _restarted_app, _scripted_login

    _settle_clock(monkeypatch, _skew(monkeypatch))
    full = {"partition": None, "account": None, "what": "check", "ceiling_at": None, "block": 7, "taken_at": None,
            **row}
    SentCheckStore().save("fake-eid", [full])
    app = _restarted_app(monkeypatch, "fake-eid", client)
    app.facility.fresh_ueps = True             # this plugin's endpoints: an id-less row is dropped past the bound
    _scripted_login(monkeypatch)
    return app


def _on_record() -> list[str]:
    return [r["task_id"] for r in SentCheckStore().load("fake-eid")]


@pytest.mark.parametrize("row", [
    {"task_id": "no-id-otherproc-1", "no_id": True, "sent_at": "soon"},
    {"task_id": "no-id-otherproc-1", "no_id": True, "sent_at": "1765000000.5"},
    {"task_id": "no-id-otherproc-1", "no_id": True, "sent_at": HUGE},
    {"task_id": "no-id-otherproc-1", "no_id": True},
    {"task_id": "no-id-otherproc-1", "no_id": True, "sent_at": None},
], ids=["word", "numeric_string", "huge", "absent", "null"])
async def test_a_stop_over_an_id_less_row_with_no_usable_sent_at_fails_closed_call_after_call(monkeypatch, row):
    # review round 2, R2-1 — RED on 69d9eba: such a row (a submit written before the service answered with an id:
    # another process's, or this one's before a restart) read as sent at the epoch, so on a fresh-user-endpoint
    # endpoint it was dropped as `unsent` and the stop said `down`, spend stopped, over a submit that may be queued; an
    # absent or null `sent_at` did the same on main (round 3, R3-2). Nothing can look it up and no time can age it out:
    # the record is untrusted — `draining`, and the row stays, so every stop says so until teardown_endpoint
    app = _restarted_on(monkeypatch, row)
    for _ in range(2):
        res = await _stop_endpoint(app)
        assert res.status == "draining" and res.spend_stopped is not True, (res.status, res.notice)
        assert ("record of the checks it sent to this endpoint cannot be trusted — a submit on it has no time it was "
                "sent that hpc-bridge can read — so a check of an earlier session may still be queued there"
                ) in res.notice
        await warmth._flush_all(app)
        assert _on_record() == [row["task_id"]]


@pytest.mark.parametrize("field", ["taken_at", "ceiling_at", "sent_at"])
async def test_a_finished_task_whose_row_holds_an_odd_time_is_looked_up_and_lets_the_stop_say_down(monkeypatch,
                                                                                                    field):
    # review round 3, R3-3 — RED on 928033a: a row with a task id and one odd time was never adopted, never looked up,
    # and every stop said `draining` until teardown. It is adopted (the time unknown), the service says it finished,
    # and it leaves the record
    from types import SimpleNamespace

    row = {"task_id": "11111111-2222-3333-4444-555555555555", "sent_at": time.time() - 600,
           "taken_at": time.time() - 600, field: "x"}
    app = _restarted_on(monkeypatch, row, SimpleNamespace(get_task=lambda tid: {"pending": False, "status": "success"}))
    res = await _stop_endpoint(app)
    assert res.status == "down" and res.spend_stopped is True, (res.status, res.notice)
    await warmth._flush_all(app)
    assert _on_record() == []


async def test_a_running_lost_command_whose_ceiling_cannot_be_read_still_holds_the_stop(monkeypatch):
    # review round 3, R3-3b — RED on 928033a: the row was never adopted, so the stop released the block under a command
    # the service says still runs, and blamed "a check of an earlier session". Its ceiling unknown, it holds the stop
    # with no end, as on main: releasing would not end it (the endpoint starts another block to run it)
    from types import SimpleNamespace

    row = {"task_id": "11111111-2222-3333-4444-555555555555", "sent_at": time.time() - 60, "what": "command",
           "ceiling_at": "x", "block": None}
    app = _restarted_on(monkeypatch, row, SimpleNamespace(get_task=lambda tid: {"pending": True, "status": "running"}))
    res = await _stop_endpoint(app)
    assert res.status == "up" and res.spend_stopped is False, (res.status, res.notice)
    assert "can't stop yet" in res.notice and "cannot be trusted" not in res.notice


@pytest.mark.parametrize("field", ["taken_at", "sent_at", "ceiling_at"])
async def test_a_huge_whole_number_on_a_row_never_breaks_the_stop(monkeypatch, field):
    # review round 3, R3-1: float() of it overflowed (OverflowError, on main too); a check still queued keeps `draining`
    row = {"task_id": "otherproc-huge", "sent_at": time.time() - 5, "taken_at": time.time() - 5, field: HUGE}
    res = await _stop_endpoint(_restarted_on(monkeypatch, row))
    assert res.status == "draining" and res.spend_stopped is not True, (res.status, res.notice)


@pytest.mark.parametrize("terms", [{"partition": ["cpu"]}, {"account": {"a": 1}}], ids=["list", "object"])
async def test_a_queued_check_whose_terms_are_no_strings_never_breaks_the_stop(monkeypatch, terms):
    # review round 4 (pre-existing at the stop): its `draining` notice hashed the terms (stop._check_words) and raised
    # TypeError; a term that is no string reads as none
    from types import SimpleNamespace

    row = {"task_id": "check-9", "sent_at": time.time() - 60, "taken_at": time.time() - 60, **terms}
    queued = SimpleNamespace(get_task=lambda tid: {"pending": True, "status": "waiting-for-nodes"})
    res = await _stop_endpoint(_restarted_on(monkeypatch, row, queued))
    assert res.status == "draining" and "(task check-9) is still queued on the endpoint" in res.notice, res.notice


async def test_a_queued_check_whose_taken_time_is_nan_is_looked_up_never_judged_lost(monkeypatch):
    # (round 2's NaN, at the stop: the row is adopted and looked up — still queued — and with no time it was taken the
    # evidence is never run for it, so the stop stays `draining` on the queued check, never `down`; round 2 had made the
    # whole record untrusted instead)
    from types import SimpleNamespace

    row = {"task_id": "check-9", "sent_at": 1.0, "taken_at": math.nan, "block": 7}
    queued = SimpleNamespace(get_task=lambda tid: {"pending": True, "status": "waiting-for-nodes"})
    res = await _stop_endpoint(_restarted_on(monkeypatch, row, queued))
    assert res.status == "draining" and "(task check-9) is still queued on the endpoint" in res.notice, res.notice
    assert "cannot be trusted" not in res.notice


_ANSWER = "recode=1, stdout=, stderr=sbatch: error: AssocMaxSubmitJobLimit"


def _logged(answer: str, *, drop_reply: bool = False) -> str:
    """The cell's log with the submit command's answer in its bad-state records replaced (`drop_reply`: the scheduler's
    second line dropped too)."""
    text = _fixture(REJECTED.compute).replace(_ANSWER, answer)
    if drop_reply:
        text = "\n".join(ln for ln in text.split("\n") if not ln.startswith("sbatch: error: Batch job")) + "\n"
    return text


# a submit command's answer whose job may exist (#212's Part 1): no refusal of these terms
_MAY_HAVE_QUEUED = pytest.mark.parametrize("compute", [
    _logged("recode=0, stdout=, stderr=sbatch: error: AssocMaxSubmitJobLimit"),
    _logged("recode=1, stdout=Submitted batch job 4242, stderr=sbatch: error: AssocMaxSubmitJobLimit"),
    _fixture(REJECTED.compute).replace(
        "Could not read job ID from submit command standard output; " + _ANSWER,
        "Command 'sbatch /home/u/x.submit' timed out after 30 seconds"),
    _logged("recode=-9, stdout=, stderr=", drop_reply=True),
], ids=["exit_0", "receipt", "timed_out", "killed"])


@needs_posix_shell
@_MAY_HAVE_QUEUED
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


@pytest.mark.slow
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


@pytest.mark.slow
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


@pytest.mark.slow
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


# --- run_shell and reset_session: the same void, by the same rule -------------------------------------------------
# An agent that waits by polling run_shell (or reset_session) on the compute block never calls ensure_endpoint_up. Its
# cold answer quoted the same refusal as "likely REJECTED" and kept the yes, so after runner._CANARY_MAX_WAIT_S the
# runner sent a check again on it, the manager started that user endpoint again, and it submitted again. The cold
# answer now hands its probe — its own, or the recent one it reuses — to the same look (server._void_logged_refusal),
# and the void it records is the one ensure_endpoint_up records.

_SHELL_VOIDED = ("scheduler compute shape: the scheduler REJECTED the block submission (submitted on the default "
                 "partition")


async def _poll(app, call: str = "run_shell"):
    """The agent's poll on the compute block."""
    if call == "run_shell":
        return await _run_shell(app, "hostname", agent_call=True)
    return await _reset_session(app, agent_call=True)


class _Samples:
    """`mangle` for `_login`: while `disagree` is set, a look's two samples disagree (a process of that user endpoint
    showed up between them), so it settles nothing."""

    def __init__(self, disagree: bool = True):
        self.disagree = disagree

    def __call__(self, out: str) -> str:
        return out.replace(f"HPCB_PS 2 {REJECTED.uuid} 0", f"HPCB_PS 2 {REJECTED.uuid} 1") if self.disagree else out


def _yes_kept(app):
    rt = app.shapes["compute"]
    assert rt.spend_confirmed is True and rt.rejection is None and "check-1" not in app.resolved_checks
    assert len(Ledger.open().open_blocks(EID)) == 1


@pytest.mark.slow
@needs_posix_shell
@pytest.mark.parametrize("call", ["run_shell", "reset_session"])
async def test_a_poll_alone_voids_a_qualifying_refusal_once_and_every_answer_after_agrees(monkeypatch, tmp_path, call):
    # RED on adc9bff: the cold answer quoted the refusal as "likely REJECTED", phase cold_start, and kept the yes
    app, runner, _block, root, _ud = await _refused(monkeypatch, tmp_path)
    log = _login(monkeypatch, root, tmp_path)
    rt = app.shapes["compute"]
    out = await _poll(app, call)
    assert out.phase == "failed" and out.block_state == "cold", (out.phase, out.notice)
    n = out.notice
    assert n.startswith(_SHELL_VOIDED), n                       # as run_shell says a REJECTED check (_cold_outcome)
    assert f"Its reply, {_QUOTED}: \"{WORDS}\". {_VOIDED}" in n and "likely" not in n and "not yet conclusive" not in n
    assert _LOST in n and n.endswith("which is why the Globus Compute service still lists it as queued.")
    assert _kinds(log) == ["probe", "evidence"]                 # its own probe, then the one look
    # the same verdict ensure_endpoint_up records: the check `lost` once, the confirmation voided, the record closed
    assert app.resolved_checks["check-1"] == "lost" and len(runner.checks) == 1
    assert rt.spend_confirmed is False and rt.rejection is not None and rt.rejection.by_scheduler is True
    cause = rt.rejection.cause
    assert Ledger.open().open_blocks(EID) == []
    # the next poll, the re-ask and the stop reuse it: nothing reads the log again, and no check is sent
    del log[:]
    again = await _poll(app, call)
    assert again.phase == "needs_confirmation" and _REASK in again.notice, again.notice
    ask = await _ensure_endpoint_up(app)
    assert ask.status == "needs_confirmation" and _REASK in ask.notice and cause in ask.notice, ask.notice
    stop = await _stop_endpoint(app)
    assert stop.status == "down" and stop.spend_stopped is True, stop.notice
    assert stop.notice.startswith(f"nothing to cancel: the scheduler REJECTED the block's submission ({cause}), so no "
                                  "block was created and none bills (released none).")
    assert _reads_the_log(log) == [] and len(runner.checks) == 1


@pytest.mark.slow
@needs_posix_shell
@pytest.mark.parametrize("first", ["run_shell", "ensure_endpoint_up"])
async def test_a_probe_gets_one_look_and_a_probe_after_the_window_gets_its_own(monkeypatch, tmp_path, first):
    # review round 1 — RED on a33478a: every poll reusing a refused probe whose look fell short took another look (the
    # record's flush and read, an evidence command of up to 25 s), back to back on the login shape's one worker, which
    # the reuse window exists to spare. At most one look per probe: the polls inside the window send nothing, and the
    # first poll after it probes and looks again — and voids, once the evidence settles (RED on adc9bff there)
    app, runner, _block, root, _ud = await _refused(monkeypatch, tmp_path)
    samples = _Samples(disagree=True)                            # every look falls short until told otherwise
    log = _login(monkeypatch, root, tmp_path, mangle=samples)
    if first == "run_shell":
        assert (await _poll(app)).phase == "cold_start"
    else:
        _still_as_before(app, await _ensure_endpoint_up(app), log, runner)
    for _ in range(3):
        out = await _poll(app)
        assert out.phase == "cold_start" and _LIKELY in out.notice, (out.phase, out.notice)
    assert _kinds(log) == ["probe", "evidence"]                  # four answers, one probe, one look
    _yes_kept(app)
    rt = app.shapes["compute"]
    block, at, words, owed = rt.probe_said
    assert owed is False                                         # its one look was taken
    rt.probe_said = (block, at - server._COLD_PROBE_REUSE_S, words, owed)   # a minute on
    samples.disagree = False
    out = await _poll(app)
    assert _kinds(log) == ["probe", "evidence", "probe", "evidence"]
    assert out.phase == "failed" and out.notice.startswith(_SHELL_VOIDED), (out.phase, out.notice)
    assert app.resolved_checks["check-1"] == "lost" and rt.spend_confirmed is False


@pytest.mark.slow
@needs_posix_shell
async def test_a_look_is_skipped_while_the_login_shape_is_busy_as_it_would_start(monkeypatch, tmp_path):
    # its one worker runs the agent's command: a probe or a look sent then waits behind it. Busy before the probe: no
    # probe, no look. Busy by the time the look would start — the agent started a login command during the probe —
    # (review round 1, RED on a33478a: the busy state read before the probe sent the look anyway): no look, and the
    # probe's look stays owed, so the first poll with the worker free takes it (RED on adc9bff there)
    app, _runner, _block, root, _ud = await _refused(monkeypatch, tmp_path)
    log = _login(monkeypatch, root, tmp_path)
    login = app.shapes["login"]
    login.inflight = 1
    out = await _poll(app)                                       # nothing recent to reuse: no probe, no look
    assert out.phase == "cold_start" and log == [], (out.phase, out.notice)
    login.inflight = 0
    inner = server._run_shell

    async def busy_after_the_probe(a, command, **kw):
        out = await inner(a, command, **kw)
        if "HPCB_ERR" in command:
            login.inflight = 1                                   # the agent's login command, started meanwhile
        return out

    monkeypatch.setattr(server, "_run_shell", busy_after_the_probe)
    out = await _poll(app)
    assert out.phase == "cold_start" and _LIKELY in out.notice and _kinds(log) == ["probe"], (out.phase, out.notice)
    out = await _poll(app)                                       # still busy: its words reused, and no look
    assert out.phase == "cold_start" and _kinds(log) == ["probe"], (out.phase, out.notice)
    _yes_kept(app)
    login.inflight = 0
    out = await _poll(app)                                       # free: the owed look, no second probe
    assert out.phase == "failed" and _kinds(log) == ["probe", "evidence"], (out.phase, out.notice)
    assert app.resolved_checks["check-1"] == "lost"


@pytest.mark.slow
@needs_posix_shell
async def test_a_poll_on_a_check_under_35_s_old_never_looks_and_keeps_the_look_owed(monkeypatch, tmp_path):
    # a cheap condition touches no login node, so it spends nothing (review round 2 — RED on 4abae26: the look was
    # marked taken before it ran): once the check is old enough, a poll reusing that probe takes the look
    app, runner, _block, root, _ud = await _refused(monkeypatch, tmp_path, taken_ago=20.0)
    log = _login(monkeypatch, root, tmp_path)
    out = await _poll(app)
    assert out.phase == "cold_start" and _LIKELY in out.notice and _kinds(log) == ["probe"], (out.phase, out.notice)
    _yes_kept(app)
    assert app.shapes["compute"].probe_said[3] is True
    runner.taken = {k: time.time() - 120.0 for k in runner.taken}   # (taken before the bad state, as the cell's log has)
    out = await _poll(app)
    assert out.phase == "failed" and _kinds(log) == ["probe", "evidence"], (out.phase, out.notice)


@pytest.mark.slow
@needs_posix_shell
async def test_a_poll_cancelled_mid_look_leaves_the_look_owed(monkeypatch, tmp_path):
    # review round 2 (R3) — RED on 4abae26: the look was marked taken before it ran, so a poll the client cancelled
    # mid-look (Esc, during a call of up to 35 s) spent it with no verdict, and the next poll inside the window sent
    # nothing. A probe's look is spent only once its evidence command comes back or is cut off; a cancelled one may be
    # sent again
    app, _runner, _block, root, _ud = await _refused(monkeypatch, tmp_path)
    log = _login(monkeypatch, root, tmp_path)
    inner = server._run_shell
    arrived = asyncio.Event()

    async def slow_once(a, command, **kw):
        if "HPCB_UEP" in command and not arrived.is_set():
            arrived.set()
            await asyncio.sleep(30)
        return await inner(a, command, **kw)

    monkeypatch.setattr(server, "_run_shell", slow_once)
    task = asyncio.ensure_future(_poll(app))
    await asyncio.wait_for(arrived.wait(), 10)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert app.shapes["compute"].probe_said[3] is True and not app.lock.locked()
    _yes_kept(app)
    del log[:]
    out = await _poll(app)                                       # inside the window: the owed look, no second probe
    assert out.phase == "failed" and out.notice.startswith(_SHELL_VOIDED), (out.phase, out.notice)
    assert _kinds(log) == ["evidence"] and app.resolved_checks["check-1"] == "lost"


@pytest.mark.slow
@needs_posix_shell
async def test_a_look_cut_off_behind_a_login_command_is_spent_and_the_next_probe_looks_again(monkeypatch, tmp_path):
    # the agent's login command started between the busy re-read and the look (the record's flush and read take up to
    # 10 s), so the look waited behind it until _EVIDENCE_TIMEOUT_S. Cut off, it is spent (review round 3: its command
    # may still be queued there, unseen): the polls inside the window send nothing, and the next probe looks and voids
    app, _runner, _block, root, _ud = await _refused(monkeypatch, tmp_path)
    log = _login(monkeypatch, root, tmp_path)
    login = app.shapes["login"]
    real_read = warmth._read_checks

    async def read(eid, timeout=5.0):
        login.inflight = 1                                       # the agent's login command starts meanwhile
        return await real_read(eid, timeout)

    inner = server._run_shell

    async def behind_the_command(a, command, **kw):
        if "HPCB_UEP" in command and login.inflight:
            await asyncio.sleep(30)                              # the login worker's one slot is taken
        return await inner(a, command, **kw)

    timeout = server._EVIDENCE_TIMEOUT_S
    monkeypatch.setattr(warmth, "_read_checks", read)
    monkeypatch.setattr(server, "_run_shell", behind_the_command)
    monkeypatch.setattr(server, "_EVIDENCE_TIMEOUT_S", 0.2)
    out = await _poll(app)
    assert out.phase == "cold_start" and _LIKELY in out.notice and _kinds(log) == ["probe"], (out.phase, out.notice)
    rt = app.shapes["compute"]
    assert rt.probe_said[3] is False
    _yes_kept(app)
    login.inflight = 0
    monkeypatch.setattr(warmth, "_read_checks", real_read)
    monkeypatch.setattr(server, "_EVIDENCE_TIMEOUT_S", timeout)
    out = await _poll(app)                                       # the worker free, inside the window: nothing sent
    assert out.phase == "cold_start" and _kinds(log) == ["probe"], (out.phase, out.notice)
    block, at, words, owed = rt.probe_said
    rt.probe_said = (block, at - server._COLD_PROBE_REUSE_S, words, owed)   # a minute on
    out = await _poll(app)
    assert out.phase == "failed" and _kinds(log) == ["probe", "probe", "evidence"], (out.phase, out.notice)


@pytest.mark.slow
@needs_posix_shell
async def test_polls_on_a_login_worker_that_never_answers_send_one_look_per_probe(monkeypatch, tmp_path):
    # review round 3 (R7) — RED on 8c444b2: a look cut off at _EVIDENCE_TIMEOUT_S cancels the internal dispatch, whose
    # count is handed back and which registers no handle, so its command stays queued on the login worker where
    # _login_busy cannot see it; the look stayed owed, and every poll inside the window queued another 25 s look behind
    # it. Cut off, the look is spent: one evidence command per probe, the next only with the next window's probe
    app, _runner, _block, root, _ud = await _refused(monkeypatch, tmp_path)
    log = _login(monkeypatch, root, tmp_path)
    fake = server._run_shell
    login = app.shapes["login"]
    login.runner.pending = True                                  # the evidence command never comes back in time...
    login.runner.timeout = 120.0                                 # ...and the login runner's sync-wait is the real one
    looks: list[str] = []

    async def route(a, command, **kw):
        if "HPCB_UEP" in command:
            looks.append(command)
            return await _run_shell(a, command, **kw)            # the real internal dispatch on the login shape
        return await fake(a, command, **kw)

    monkeypatch.setattr(server, "_run_shell", route)
    monkeypatch.setattr(server, "_EVIDENCE_TIMEOUT_S", 0.3)
    for _ in range(4):
        out = await _poll(app)
        assert out.phase == "cold_start" and _LIKELY in out.notice, (out.phase, out.notice)
    assert len(looks) == 1 and _kinds(log) == ["probe"], (len(looks), _kinds(log))
    assert len([f for f in login.runner.futures if not f.done()]) == 1   # one command left on the worker, not four
    rt = app.shapes["compute"]
    block, at, words, owed = rt.probe_said
    assert owed is False
    rt.probe_said = (block, at - server._COLD_PROBE_REUSE_S, words, owed)   # a minute on: the next probe looks again
    assert (await _poll(app)).phase == "cold_start"
    assert len(looks) == 2 and _kinds(log) == ["probe", "probe"], (len(looks), _kinds(log))
    _yes_kept(app)


@pytest.mark.slow
@needs_posix_shell
async def test_ensure_endpoint_up_looks_on_its_own_refused_probe_whatever_a_concurrent_poll_does(monkeypatch,
                                                                                                tmp_path):
    # review round 2 (R6) — RED on 4abae26: two probes in flight land while a third call holds app.lock; the poll's look
    # check, queued on the lock, took the look ensure_endpoint_up's own fresh probe had just recorded, so
    # ensure_endpoint_up answered "likely REJECTED" without looking, as it never did before. It looks whenever its own
    # probe quoted a refusal of these terms (as on adc9bff); concurrent calls may each look
    app, _runner, _block, root, _ud = await _refused(monkeypatch, tmp_path)
    log = _login(monkeypatch, root, tmp_path, mangle=_Samples(disagree=True))
    inner = server._run_shell
    held, both = [], asyncio.Event()

    async def hold_probes(a, command, **kw):
        if "HPCB_ERR" in command:
            ev = asyncio.Event()
            held.append(ev)
            if len(held) == 2:
                both.set()
            await ev.wait()
        return await inner(a, command, **kw)

    monkeypatch.setattr(server, "_run_shell", hold_probes)
    poll = asyncio.ensure_future(_poll(app))
    await asyncio.sleep(0.05)                                    # the poll's probe goes out first
    ensure = asyncio.ensure_future(_ensure_endpoint_up(app))
    await asyncio.wait_for(both.wait(), 10)
    has, go = asyncio.Event(), asyncio.Event()

    async def holder():                                          # any call that holds app.lock across an await
        async with app.lock:
            has.set()
            await go.wait()

    other = asyncio.ensure_future(holder())
    await has.wait()
    held[0].set()
    await asyncio.sleep(0.05)                                    # the poll's probe lands and queues to record
    held[1].set()
    await asyncio.sleep(0.05)                                    # ensure_endpoint_up's lands and queues behind it
    go.set()
    await other
    res, out = await ensure, await poll
    assert sorted(_kinds(log)) == ["evidence", "evidence", "probe", "probe"], _kinds(log)
    assert res.status == "provisioning" and _LIKELY in res.notice and out.phase == "cold_start", (res.status, out.phase)
    _yes_kept(app)
    assert app.shapes["compute"].probe_said[3] is False          # both looks ran to completion: the look is spent


@needs_posix_shell
@_MAY_HAVE_QUEUED
async def test_a_poll_on_an_exit_0_a_receipt_a_timeout_or_a_kill_in_the_log_never_looks(monkeypatch, tmp_path, compute):
    # its own probe, then a poll reusing it: neither quoted a refusal of these terms, so neither looks
    app, _runner, _block, root, _ud = await _refused(monkeypatch, tmp_path, compute=compute)
    log = _login(monkeypatch, root, tmp_path)
    for _ in range(2):
        out = await _poll(app)
        assert out.phase == "cold_start" and "REJECTED the block" not in out.notice, out.notice
    assert _kinds(log) == ["probe"] and app.shapes["compute"].probe_said[3] is False
    _yes_kept(app)


@needs_posix_shell
async def test_a_slow_look_is_cut_off_and_the_poll_answers_the_cold_start(monkeypatch, tmp_path):
    # bounded as ensure_endpoint_up's look is (_EVIDENCE_TIMEOUT_S); the command is read-only, so cutting it off leaves
    # nothing behind, and nothing is voided
    app, _runner, _block, root, _ud = await _refused(monkeypatch, tmp_path)
    _login(monkeypatch, root, tmp_path)
    inner = server._run_shell

    async def slow(a, command, **kw):
        if "HPCB_UEP" in command:
            await asyncio.sleep(30)
        return await inner(a, command, **kw)

    monkeypatch.setattr(server, "_run_shell", slow)
    monkeypatch.setattr(server, "_EVIDENCE_TIMEOUT_S", 0.2)
    t0 = time.monotonic()
    out = await _poll(app)
    assert time.monotonic() - t0 < 5
    assert out.phase == "cold_start" and _LIKELY in out.notice, (out.phase, out.notice)
    _yes_kept(app)


@pytest.mark.slow
@needs_posix_shell
async def test_ensure_endpoint_up_and_a_poll_racing_void_once(monkeypatch, tmp_path):
    # Concurrent calls may each look: two probes in flight at once (a poll that found no recent probe to reuse, and
    # ensure_endpoint_up's), the second landing once the first has sent its look, and both looks reach the login node
    # before either voids. The lock's second reading (the same block, still confirmed, the same checks unresolved)
    # stands the later void down — one verdict, recorded once. (Sequential polls inside the window send at most one
    # evidence command per probe: test_a_probe_gets_one_look_and_a_probe_after_the_window_gets_its_own.)
    app, _runner, _block, root, _ud = await _refused(monkeypatch, tmp_path)
    log = _login(monkeypatch, root, tmp_path)
    inner = server._run_shell
    probes, looks = [], []
    both_probing, first_looked, both_looking = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def meet(a, command, **kw):
        if "HPCB_ERR" in command:                                # both read the record before either probe lands;
            probes.append(command)                               # the second lands once the first has looked
            if len(probes) == 2:
                both_probing.set()
                await asyncio.wait_for(first_looked.wait(), 10)
            await asyncio.wait_for(both_probing.wait(), 10)
        if "HPCB_UEP" in command:
            looks.append(command)
            first_looked.set()
            if len(looks) == 2:
                both_looking.set()
            await asyncio.wait_for(both_looking.wait(), 10)
        return await inner(a, command, **kw)

    monkeypatch.setattr(server, "_run_shell", meet)
    voids = []
    real = warmth._void_lost_refusal

    def counted(*a):
        voids.append(a)
        return real(*a)

    monkeypatch.setattr(warmth, "_void_lost_refusal", counted)
    res, out = await asyncio.gather(_ensure_endpoint_up(app), _poll(app))
    assert sorted(_kinds(log)) == ["evidence", "evidence", "probe", "probe"] and len(voids) == 1, (_kinds(log), voids)
    assert (res.status == "down") != (out.phase == "failed"), (res.status, out.phase)   # one answer carries the void
    assert app.resolved_checks["check-1"] == "lost" and Ledger.open().open_blocks(EID) == []
    cause = app.shapes["compute"].rejection.cause
    stop = await _stop_endpoint(app)
    assert stop.notice.startswith(f"nothing to cancel: the scheduler REJECTED the block's submission ({cause})")
