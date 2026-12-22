"""The envelope merge, review round 2 (2026-12-05): each finding as a failing test first, then its fix.

S1. An `envelope_unit` refusal names only a way out that exists for THAT call, and a campaign has one: open_campaign
    takes `exclude_jobs`, as submit_job does, applied with the user's yes and stored on the envelope.
S2. A refusal never rests on a job the same call excluded (a busy tick keeps the last reading, which still lists it).
S3. `at_deadline: abort` acts at hpc-bridge's first reading of the envelope after its deadline — the next tool call that
    reads it, from any session — never by itself; the words say so.
N1. A PBS job hpc-bridge did not start is costed at the most of its whole nodes and its own ncpus.
N2. `envelope_unit` is in the answers' reason lists; an envelope a yes opened that is then refused (or whose deadline
    is never said) names how to close it.
"""
from __future__ import annotations

import inspect
import shutil
from pathlib import Path
from types import SimpleNamespace

import pytest

from hpc_bridge.models import PartitionShape
from tests.fake_sched import FakeSched
from tests.support.runners import _Res
from tests.test_batch_phase2a import _app, _confirmed, _submit
from tests.test_sweep_20261102 import _internal_command_still_running

_BASH = shutil.which("bash")
pytestmark = [pytest.mark.skipif(_BASH is None, reason="needs bash")]

WEIGHTED = PartitionShape(name="workq", kind="whole_node", cores=64, billing={"cpu": 1.0})   # 64 billing units an hour
PLAINQ = PartitionShape(name="plainq", kind="whole_node", cores=64)                          # PBS, no weights: node-hours
POOL = {"max_blocks": 1, "walltime": "01:00:00", "task_walltime_s": 300, "partition": "plainq", "whole_node": True,
        "workers_per_node": 4}


@pytest.fixture
def mixed(tmp_path):
    """A PBS site with a weighted queue (billing units) and one with no weights (node-hours): Jobs mode."""
    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u")
    return SimpleNamespace(tmp=tmp_path, sched=sched,
                           app=_app(tmp_path, sched, scheduler="pbs", partitions=[WEIGHTED, PLAINQ]))


def _pbs_campaign_world(tmp: Path) -> SimpleNamespace:
    """test_campaign_phase3a's world on PBS: a campaign on `plainq` counts node-hours; a job on `workq` billing units."""
    from hpc_bridge.facility import remote
    from hpc_bridge.profile import Profile
    from hpc_bridge.server import AppCtx
    from tests.test_campaign_phase3a import EID, _BlockRunner, _Login, _Meta

    sched = FakeSched(tmp / "sched", scheduler="pbs", user="u")
    home = tmp / "home"
    (home / ".globus_compute").mkdir(parents=True, exist_ok=True)
    prof = remote.MachineProfile(name="fakehpc", endpoint_name="hpc-bridge-fakehpc", env_setup="true",
                                 interface="eth0", partition="plainq", account="", worker_init="true",
                                 scheduler="pbs", partitions=(WEIGHTED, PLAINQ))
    tmpl = remote.SlurmFacility(prof, cli=None).config_template(Profile())[0]
    fac = remote.SlurmFacility(prof, cli=None, client_factory=lambda: _Meta(tmpl))
    fac.takes_resources, fac.fresh_ueps, fac.logs_block_requests, fac.takes_pools = True, True, True, True
    app = AppCtx(facility=fac, profile=Profile())
    app.state.endpoint_id = EID
    app.machine = "fakehpc"
    app.scratch_root = str(tmp / "scratch")
    app.batch_autoloop = False
    w = SimpleNamespace(tmp=tmp, sched=sched, home=home, app=app, compute=[], fac=fac)
    w.login = _Login(w)

    def factory(eid, user_endpoint_config=None, **_kw):
        uec = dict(user_endpoint_config or {})
        if not uec.get("compute"):
            return w.login
        r = _BlockRunner()
        r.endpoint_id, r.user_endpoint_config = eid, uec
        w.compute.append(r)
        return r

    app.runner_factory = factory
    return w


@pytest.fixture
def pbs_camp(tmp_path):
    return _pbs_campaign_world(tmp_path)


def _other_job(sched, name="mine", queue="workq"):
    """The user's own job on a queue counted in the other unit, with a long time limit of its own."""
    return sched.add_job(name=name, state="RUNNING", elapsed=0, timelimit_min=600, queue=queue, partition=queue,
                         ncpus=64, nodes=1)


async def _open(app, **kw):
    from tests.test_campaign_phase3a import _open as open_

    kw.setdefault("envelope", {"deadline_hours": 24, "cap": 1000})
    return await open_(app, dict(POOL), **kw)


# ---- S1. a campaign has a way out, and every refusal names only what that call can do --------------------------------

def test_open_campaign_takes_exclude_jobs_as_submit_job_does():
    """BEFORE: only submit_job took exclude_jobs, while the campaign and block refusals told the agent to pass it."""
    from hpc_bridge import server

    for tool in ("open_campaign", "submit_job"):
        fn = getattr(server, tool)
        assert "exclude_jobs" in inspect.signature(getattr(fn, "fn", fn)).parameters, tool
    assert "exclude_jobs" in (server.open_campaign.__doc__ or "")


async def test_a_campaigns_proposal_excludes_a_job_in_another_unit_on_the_users_yes(pbs_camp):
    """BEFORE: a campaign's first open offered only "wait or cancel", so the user's own unrelated job in the other unit
    wedged campaigns on that account for good. AFTER: the refusal names exclude_jobs, and the yes that carries it opens
    the envelope with the job excluded."""
    native = _other_job(pbs_camp.sched)
    ask = await _open(pbs_camp.app)
    assert ask.phase == "refused" and ask.reason == "envelope_unit", ask
    assert "open_campaign again with exclude_jobs" in (ask.notice or ""), ask.notice
    asked = await _open(pbs_camp.app, exclude_jobs=[native])
    assert asked.phase == "needs_confirmation" and asked.reason == "envelope_needed", asked
    yes = await _open(pbs_camp.app, exclude_jobs=[native], confirm_spend=True)
    assert yes.phase == "open", yes
    (e,) = pbs_camp.app.ledger.envelopes()
    assert native in e["excluded"], e["excluded"]


async def test_a_campaign_in_an_open_envelope_excludes_with_the_yes(pbs_camp):
    """The refusal at the open (`_open_in`) names exclude_jobs on open_campaign — the call that takes it now — and
    how to close the envelope the yes opened; the next yes with it opens."""
    first = await _open(pbs_camp.app)
    first = await _open(pbs_camp.app, confirm_spend=True)
    assert first.phase == "open", first
    eid = first.envelope.envelope_id
    native = _other_job(pbs_camp.sched)
    out = await _open(pbs_camp.app)
    assert out.phase == "refused" and out.reason == "envelope_unit", out
    assert "open_campaign again with exclude_jobs" in (out.notice or ""), out.notice
    assert f"cancel('{eid}', 'drain')" in (out.notice or ""), out.notice
    again = await _open(pbs_camp.app, exclude_jobs=[native], confirm_spend=True)
    assert again.phase == "open", again
    assert native in (pbs_camp.app.ledger.envelope(eid) or {})["excluded"]


async def test_open_campaign_refuses_a_malformed_exclude_list(pbs_camp):
    out = await _open(pbs_camp.app, exclude_jobs="1001", confirm_spend=True)
    assert out.phase == "refused" and out.reason == "invalid" and "exclude_jobs" in (out.notice or ""), out
    assert pbs_camp.app.ledger.envelopes() == []


async def test_a_blocks_unit_refusal_names_only_what_is_true(mixed):
    """BEFORE: ensure_endpoint_up's refusal said "call again with exclude_jobs", which it does not take. AFTER: wait,
    cancel, or exclude it on the next submit_job / open_campaign yes; and how to close the envelope."""
    from hpc_bridge import governance

    first = await _confirmed(mixed.app, command="sleep 60", partition="workq", envelope={"cap": 500})
    eid = first.envelope.envelope_id
    _other_job(mixed.sched, queue="plainq")
    out = await governance.block_admission(mixed.app, "compute", partition="workq",
                                           sizing={"walltime": "01:00:00", "whole_node": True})
    assert out is not None and out.status == "refused" and out.reason == "envelope_unit", out
    words = out.notice or ""
    assert "next submit_job or open_campaign" in words, words
    assert "cancel them" in words and f"cancel('{eid}', 'drain')" in words, words


async def test_a_jobs_unit_refusal_names_exclude_jobs_and_how_to_close(mixed):
    first = await _confirmed(mixed.app, command="sleep 60", partition="workq", envelope={"cap": 500})
    eid = first.envelope.envelope_id
    _other_job(mixed.sched, queue="plainq")
    out = await _submit(mixed.app, command="sleep 61", partition="workq")
    assert out.phase == "refused" and out.reason == "envelope_unit", out
    words = out.notice or ""
    assert "submit_job again with exclude_jobs" in words and "cancel them" in words, words
    assert f"cancel('{eid}', 'drain')" in words, words


# ---- S2. a refusal never rests on a job the same call excluded -------------------------------------------------------

async def test_an_exclude_yes_during_a_busy_tick_never_refuses_on_the_job_it_excluded(mixed, monkeypatch):
    """BEFORE: the busy tick kept the last reading, which still listed the job, and `_other_unit` never read
    `excluded`: refused / envelope_unit naming the very job just excluded. AFTER: it is not judged; the write waits
    for the channel (busy), and the same call goes on once it frees."""
    from hpc_bridge import sched_channel

    await _confirmed(mixed.app, command="sleep 60", partition="workq", envelope={"cap": 500})
    native = _other_job(mixed.sched, name="notmine", queue="plainq")
    first = await _submit(mixed.app, command="sleep 61", partition="workq")
    assert first.phase == "refused" and first.reason == "envelope_unit", first
    monkeypatch.setattr(sched_channel, "LOGIN_BUSY_WAIT_S", 0.3, raising=False)
    fut = _internal_command_still_running(mixed.app)
    out = await _submit(mixed.app, command="sleep 61", partition="workq", exclude_jobs=[native], confirm_spend=True)
    assert out.reason != "envelope_unit", out
    assert out.phase == "busy" and out.reason == "login_channel_busy", out
    assert native in out.envelope.excluded and native not in [u.native_id for u in out.envelope.unledgered], out
    fut.finish(_Res(0, "", ""))
    again = await _submit(mixed.app, command="sleep 61", partition="workq")
    assert again.phase in ("queued", "running"), again


def test_unit_refusal_skips_the_jobs_the_envelope_excludes():
    from hpc_bridge import governance, sched_channel

    row = {"native_id": "1002", "name": "x", "unit": "node-hours", "state": "RUNNING", "charged": 0, "committed": 1}
    e = {"id": "env-000000000001", "unit": "billing units", "unledgered": sched_channel.json.dumps([row]), "excluded": "[]"}
    assert governance.unit_refusal(e, "billing units", call="submit_job") is not None
    assert governance.unit_refusal({**e, "excluded": '["1002"]'}, "billing units", call="submit_job") is None


# ---- S3. abort acts at the first reading after the deadline, and the words say so ------------------------------------

async def test_the_abort_words_say_it_acts_at_the_first_reading_after_the_deadline(monkeypatch, tmp_path):
    """BEFORE: "when hpc-bridge cancels it" — as if something watched the deadline. Only `governance.tick` applies abort:
    at hpc-bridge's first reading of the envelope after its deadline (the next tool call that reads it, from any
    session); with no call, nothing is cancelled."""
    from hpc_bridge import sched_jobs
    from tests.test_envelope_merge import _hand_unlimited

    sched = FakeSched(tmp_path / "sched", user="u")
    world = SimpleNamespace(tmp=tmp_path, sched=sched, app=_app(tmp_path, sched))
    _eid, _row, out = await _hand_unlimited(world, monkeypatch, "abort")
    words = out.notice or ""
    assert "first reading" in words and "any session" in words and "until then it keeps billing" in words, words
    adopted = sched_jobs._adopted_words({"source": "adopt", "hand": 1, "unheld": 0})
    assert "first reading" in adopted, adopted


# ---- N1. a PBS job is costed at the most of its whole nodes and its own ncpus ----------------------------------------

def test_a_pbs_job_hpc_bridge_did_not_start_is_never_costed_below_its_own_ncpus(mixed):
    """BEFORE round 2: whole nodes only — a 1-node job asking ncpus=128 on a 64-core node was 64 an hour, below its own
    request (128 before round 1). AFTER: the larger of its whole nodes and its ncpus × the cpu weight."""
    from hpc_bridge import sched_channel

    assert sched_channel.held_rate(mixed.app, "workq", 1, 8) == (64.0, "billing units")
    assert sched_channel.held_rate(mixed.app, "workq", 1, 128) == (128.0, "billing units")
    assert sched_channel.held_rate(mixed.app, "workq", 2, 64) == (128.0, "billing units")
    assert sched_channel.held_rate(mixed.app, "plainq", 1, 128) == (1.0, "node-hours")


# ---- N2. the reason lists, and how to close an envelope the yes opened -----------------------------------------------

def test_envelope_unit_is_in_the_answers_reason_lists():
    from hpc_bridge import models, server

    for doc in (models.JobStatus.__doc__, models.CampaignResult.__doc__, server.submit_job.__doc__,
                server.open_campaign.__doc__, server.ensure_endpoint_up.__doc__):
        assert "envelope_unit" in (doc or ""), (doc or "")[:120]


async def test_a_deadline_never_said_names_how_to_close_the_envelope(monkeypatch, tmp_path):
    from hpc_bridge import sched_channel
    from tests.test_campaign_phase3a import _open as open_
    from tests.test_campaign_phase3a import _world

    w = _world(tmp_path)
    monkeypatch.setattr(sched_channel, "local_time_sh", lambda t: "__dl=")
    await open_(w.app)
    yes = await open_(w.app, confirm_spend=True)
    assert yes.phase == "busy" and yes.reason == "deadline_unread", yes
    (e,) = w.app.ledger.envelopes()
    assert f"cancel('{e['id']}', 'drain')" in (yes.notice or ""), yes.notice
