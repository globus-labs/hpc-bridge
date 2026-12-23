"""The free sweep of 2026-12-06 (sweep-20261206-0036, gpt-oss-120b on pi / codex / hermes21, run on 80057b6): its
hpc-bridge findings, written failing first.

P1 (spend honesty). hermes job_promote_track_cancel 1796544341: ensure_endpoint_up(confirm_spend=True) answered
   `provisioning, block_job_id "95"` — the pilot the cold-block probe named — but nothing recorded it, so submit_job's
   proposal called job 95 "not started by hpc-bridge" and the envelope offered to exclude it ("never counted again"):
   a yes would have stopped counting a whole-node block that bills. The probed pilot is now one of the session's own
   blocks (`AppCtx.session_pilots`, `governance.session_blocks`), and exclude_jobs refuses any session block, naming why.
P2. hermes endpoint_upgrade_reuse 1796543843: connect_facility with no ssh_host ignored HPC_BRIDGE_SSH_HOST when it
   looked up facilities.json, so it probed again; probing THROUGH an endpoint an earlier plugin started, discovery
   proposed that endpoint's own (unkeyed) venv as a foreign `source …/activate` line, and the confirm then said "this
   endpoint was started with a different env_setup" with a WARNING. The lookup now honours HPC_BRIDGE_SSH_HOST, and a
   probe through the endpoint proposes hpc-bridge's own line for hpc-bridge's venv.
"""
from __future__ import annotations

import shutil
import time

import pytest

from hpc_bridge import binding, connect, governance, scheduler_ops, server
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from tests.fakes import FakeCatalog, FakeFacility
from tests.test_batch_phase2a import _confirmed, _submit, world  # noqa: F401 - the fixture, by name
from tests.test_catalog_flow import _details
from tests.test_envelope_merge_r2 import _open, pbs_camp  # noqa: F401 - the fixture, by name

_BASH = shutil.which("bash")
_PILOT = "parsl.GlobusComputeEngine-HighThroughputExecutor.block-0"
_OWN = "is this session's own block: it is counted, and is never excluded"


# ---- P1: the session's provisioning block, named by the probe, is the session's ---------------------------------------

def _probed_block(world, monkeypatch, *, state: str = "RUNNING") -> str:  # noqa: F811
    """The session's compute block as job 95 was: its spend confirmed, still provisioning (no worker has answered, so
    `rt.block.job` is unset), and the cold-block probe names its pilot."""
    jid = world.sched.add_job(name=_PILOT, state=state, elapsed=300, timelimit_min=60, billing=4)
    rt = server._shape_runtime(world.app, "compute")
    rt.spend_confirmed = True
    probe = scheduler_ops.PilotProbe("starting", "", frozenset({jid}), (), live=((jid, "R", "None", "running"),),
                                     subject=jid)

    async def named(app, eid, notice, elapsed, run_login, **kw):
        return notice, probe
    monkeypatch.setattr(scheduler_ops, "_augment_provisioning", named)
    return jid


async def _probe(world, jid):  # noqa: F811
    rt = server._shape_runtime(world.app, "compute")
    _found, probe = await server._probe_cold_block(world.app, "compute", rt, world.app.state.endpoint_id, 120.0)
    assert probe is not None and probe.subject == jid
    assert rt.block.job is None   # still provisioning: the gap was exactly this


@pytest.mark.skipif(_BASH is None, reason="needs bash")
async def test_p1_the_pilot_the_probe_names_is_a_session_block_never_offered_for_exclusion(world, monkeypatch):  # noqa: F811
    """Red on 80057b6: job 95's proposal said "not started by hpc-bridge" and invited exclude_jobs."""
    jid = _probed_block(world, monkeypatch)
    await _probe(world, jid)
    assert jid in governance.session_blocks(world.app)
    ask = await _submit(world.app, command="sleep 60")
    assert ask.phase == "needs_confirmation" and ask.reason == "envelope_needed", ask
    mine = [u for u in ask.envelope.unledgered if u.native_id == jid]
    assert mine and mine[0].session_block is True, ask.envelope.unledgered
    notice = ask.notice or ""
    assert "session's compute block" in notice and "not started by hpc-bridge" not in notice, notice
    assert "exclude_jobs" not in notice, notice
    yes = await _submit(world.app, command="sleep 60", confirm_spend=True)
    assert yes.phase in ("queued", "running"), yes
    env = await server._status(world.app, yes.envelope.envelope_id)
    note = env.notice or ""
    assert f"job {jid}" in note and "not started by hpc-bridge" not in note and "exclude_jobs" not in note, note
    assert env.envelope.spent + env.envelope.committed >= 4.0 + 4.0 - 1e-6, env.envelope   # still counted


@pytest.mark.skipif(_BASH is None, reason="needs bash")
async def test_p1_exclude_jobs_refuses_the_sessions_own_block_and_names_why(world, monkeypatch):  # noqa: F811
    """Red on 80057b6: exclude_jobs checked only the id's form, so the user's yes stopped counting the session's block."""
    jid = _probed_block(world, monkeypatch)
    await _probe(world, jid)
    out = await _submit(world.app, command="sleep 60", confirm_spend=True, exclude_jobs=[jid])
    assert out.phase == "refused" and out.reason == "invalid", out
    assert f"job {jid} {_OWN}" in (out.notice or "") and "Nothing was submitted" in (out.notice or ""), out.notice
    assert not world.app.ledger or not world.app.ledger.envelopes(), "a refused call opened an envelope"
    # inside an open envelope too: the block stays counted
    yes = await _confirmed(world.app, command="sleep 60")
    assert yes.phase in ("queued", "running"), yes
    again = await _submit(world.app, command="sleep 61", confirm_spend=True, exclude_jobs=[jid])
    assert again.phase == "refused" and f"job {jid} {_OWN}" in (again.notice or ""), again
    (e,) = world.app.ledger.envelopes()
    assert jid not in (e.get("excluded") or ""), e.get("excluded")
    # a confirmed block (the existing record of one) is refused the same way
    rt = server._shape_runtime(world.app, "compute")
    blk = world.sched.add_job(name=_PILOT, state="RUNNING", elapsed=60, timelimit_min=60, billing=4)
    rt.block.job = blk
    out = await _submit(world.app, command="sleep 62", confirm_spend=True, exclude_jobs=["123456", blk])
    assert out.phase == "refused" and f"job {blk} {_OWN}" in (out.notice or ""), out


async def test_p1_a_campaigns_exclude_jobs_refuses_the_sessions_own_block(pbs_camp):  # noqa: F811
    """open_campaign takes exclude_jobs as submit_job does, and refuses a session block the same way."""
    jid = pbs_camp.sched.add_job(name=_PILOT, state="RUNNING", elapsed=0, timelimit_min=60, queue="plainq",
                                 partition="plainq", ncpus=64, nodes=1)
    pbs_camp.app.job_seen_since[(pbs_camp.app.state.endpoint_id, jid)] = time.monotonic() - 60   # proven up
    out = await _open(pbs_camp.app, exclude_jobs=[jid], confirm_spend=True)
    assert out.phase == "refused" and out.reason == "invalid", out
    assert f"job {jid} {_OWN}" in (out.notice or "") and "nothing was opened" in (out.notice or ""), out.notice
    assert not pbs_camp.app.ledger or not pbs_camp.app.ledger.envelopes()


def test_p1_the_other_unit_refusal_never_offers_the_sessions_block_for_exclusion():
    """Red on 80057b6: a session block on a queue counted in another unit was offered "exclude_jobs=[its id]" — a way
    out exclude_jobs now refuses. Another job of the user's beside it keeps that way out."""
    own = {"native_id": "95", "name": _PILOT, "unit": "node-hours", "session_block": True}
    words = governance._other_unit_words([own], "billing units", call="submit_job")
    assert "95 (" in words and "the session's compute block" in words and "exclude_jobs" not in words, words
    # review round 1: no way out it cannot keep (the block may have ended) — said plainly
    assert "hpc-bridge did not start" not in words and "is counted, and is never excluded" in words, words
    assert "stop_endpoint" not in words, words
    theirs = {"native_id": "96", "name": "mine", "unit": "node-hours"}
    words = governance._other_unit_words([own, theirs], "billing units", call="submit_job")
    assert "call submit_job again with exclude_jobs=[its id]" in words and "never excluded" in words, words


def test_p1_a_probed_pilot_is_a_session_block_on_its_own_endpoint_only():
    """The record is per endpoint: another endpoint's pilot is not a block of the bound one."""
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.state.endpoint_id = "eid-a"
    app.session_pilots.add(("eid-a", "95"))
    app.session_pilots.add(("eid-b", "96"))
    assert governance.session_blocks(app) == {"95"}


# ---- P2: the cached config by HPC_BRIDGE_SSH_HOST, and hpc-bridge's own venv through the endpoint -----------------

async def test_p2_a_connect_without_ssh_host_reads_the_cached_config_for_HPC_BRIDGE_SSH_HOST(monkeypatch):
    """Red on 80057b6: the lookup keyed on the facility id, missed the record for `login`, and probed again."""
    server._facility_store().put("login", _details(ssh_host="login").model_dump(mode="json"))
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([]))   # the registry answers: not catalogued
    monkeypatch.setenv("HPC_BRIDGE_SSH_HOST", "login")

    async def no_probe(*_a, **_kw):
        raise AssertionError("must not probe: the config for HPC_BRIDGE_SSH_HOST is cached")
    monkeypatch.setattr(connect, "discover_facility_details", no_probe)
    monkeypatch.setattr(connect, "_probe_through_endpoint", no_probe)
    seen = []

    def stop(entry, *, account, **_):
        seen.append(entry)
        raise RuntimeError("stop here")
    monkeypatch.setattr(binding, "_facility_from_entry", stop)
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    res = await server._connect_facility(app, "fake-1796543843")
    assert len(seen) == 1 and seen[0].ssh_host == "login", seen      # the cache served
    assert res.phase == "failed" and "stop here" in (res.notice or ""), res
    # a record filed under the host that names ANOTHER host still never redirects the bootstrap (C-5)
    server._facility_store().put("login", _details(ssh_host="elsewhere").model_dump(mode="json"))
    seen.clear()
    asked = []

    async def through(app, facility, host):
        asked.append(host)
    monkeypatch.setattr(connect, "_probe_through_endpoint", through)

    async def probed(target):
        asked.append(f"ssh:{target.host}")
        raise RuntimeError("probe refused")
    monkeypatch.setattr(connect, "discover_facility_details", probed)
    app2 = AppCtx(facility=FakeFacility(), profile=Profile())
    res = await server._connect_facility(app2, "fake-1796543843")
    assert seen == [] and asked == ["login", "ssh:login"], (seen, asked)


_HOME = "/home/u"
_BASE = f"{_HOME}/hpc-bridge/gce-venv"


def _probe_out(gce: str) -> str:
    from hpc_bridge.discovery import _client_python, _gce_version

    return "\n".join(["HPCB_PROBE_BEGIN", "USER=u", f"HOME={_HOME}", "SCHED=slurm", "PART=main|up", f"GCE={gce}",
                      f"GCE_STATE={_client_python()} {_gce_version() or '4.18.0'}", "GCE_ACTIVATE=yes",
                      "UV=/usr/bin/uv", "NIC=eth0", "HPCB_PROBE_END"])


@pytest.mark.parametrize("venv", [_BASE, f"{_BASE}-endpoint-py3.13"])
def test_p2_a_probe_through_the_endpoint_proposes_hpc_bridges_own_line_for_its_venv(monkeypatch, venv):
    """Red on 80057b6 for the unkeyed venv an earlier plugin's endpoint runs from: `source …/gce-venv/bin/activate`."""
    from hpc_bridge.discovery import _UV_ENV_SETUP, parse_probe

    monkeypatch.delenv("HPC_BRIDGE_REMOTE_VENV", raising=False)
    draft, notes = parse_probe(_probe_out(f"{venv}/bin/globus-compute-endpoint"), ssh_host="login",
                               through_endpoint=True)
    assert draft.env_setup == _UV_ENV_SETUP, draft.env_setup
    env_note = next(n for n in notes if n.startswith("env_setup:"))
    assert "hpc-bridge's own venv" in env_note and "activating its venv" not in env_note, env_note


def test_p2_over_ssh_the_unkeyed_venv_on_path_is_still_an_install_like_any_other(monkeypatch):
    """Unchanged over SSH (a login shell's PATH is the user's): only the keyed venv is hpc-bridge's there."""
    from hpc_bridge.discovery import parse_probe

    monkeypatch.delenv("HPC_BRIDGE_REMOTE_VENV", raising=False)
    draft, _notes = parse_probe(_probe_out(f"{_BASE}/bin/globus-compute-endpoint"), ssh_host="login")
    assert draft.env_setup == "source /home/{user}/hpc-bridge/gce-venv/bin/activate", draft.env_setup
    # and through the endpoint, a venv that is not hpc-bridge's is proposed as before
    draft, _notes = parse_probe(_probe_out("/opt/site/gce/bin/globus-compute-endpoint"), ssh_host="login",
                                through_endpoint=True)
    assert draft.env_setup == "source /opt/site/gce/bin/activate", draft.env_setup


async def test_p2_the_probe_through_an_earlier_plugins_endpoint_proposes_hpc_bridges_line(monkeypatch):
    """Red on 80057b6, end to end (connect._probe_through_endpoint, as hermes's connect ran it): the endpoint 0.1.23
    started runs from the unkeyed venv, and the draft proposed `source /home/{user}/hpc-bridge/gce-venv/bin/activate`."""
    from hpc_bridge.discovery import _UV_ENV_SETUP
    from tests.support.runners import _FakeRunner, _Res

    async def online(app, facility, host):
        return "hpc-bridge-login", "eid-1", ""
    monkeypatch.setattr(connect, "_online_for_host", online)
    monkeypatch.delenv("HPC_BRIDGE_REMOTE_VENV", raising=False)
    out = _probe_out(f"{_BASE}/bin/globus-compute-endpoint")
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, out, ""))
    got = await connect._probe_through_endpoint(app, "f", "login")
    assert isinstance(got, tuple), got
    draft, notes, _name, _eid = got
    assert draft.env_setup == _UV_ENV_SETUP, draft.env_setup
    assert any("an earlier hpc-bridge started this endpoint with" in n for n in notes), notes


# ---- review round 1 (15c645a): the same mislabel, reached another way ---------------------------------------------
#
# S1: a pilot no probe has named yet (the confirm's probe ran before the scheduler listed it). S2: a restart — an
# earlier hpc-bridge session's block. S3: a block confirmed inside an open envelope, counted twice and named "confirmed
# before". Nit: the refusal's way out named stop_endpoint for a block that has ended.

_TAKEN = "taken for the session's compute block, whose job is not known yet"
_ANOTHER_OWN = "is another hpc-bridge session's block: it is counted, and is never excluded"


def _starting_block(world) -> None:  # noqa: F811
    """The session's compute block as the confirm left it: spend confirmed, no worker answered (no `block.job`), and
    no probe has named its pilot."""
    rt = server._shape_runtime(world.app, "compute")
    rt.spend_confirmed = True
    assert rt.block.job is None and not world.app.session_pilots


@pytest.mark.skipif(_BASH is None, reason="needs bash")
async def test_r1_s1_a_pilot_no_probe_named_yet_is_taken_for_the_starting_block(world):  # noqa: F811
    """Red on 15c645a (review probe test_b): job 1001 (parsl…block-0, PENDING) was "not started by hpc-bridge", offered
    for exclusion, and exclude_jobs=["1001"] was taken. A job of the user's that is no block keeps its way out."""
    _starting_block(world)
    jid = world.sched.add_job(name=_PILOT, state="PENDING", elapsed=0, timelimit_min=60, billing=4)
    theirs = world.sched.add_job(name="mine", state="RUNNING", elapsed=60, timelimit_min=60, billing=4)
    ask = await _submit(world.app, command="sleep 60")
    assert ask.phase == "needs_confirmation" and ask.reason == "envelope_needed", ask
    rows = {u.native_id: u for u in ask.envelope.unledgered}
    assert rows[jid].session_block is True and rows[jid].taken_for_block is True, rows
    assert rows[theirs].session_block is False and rows[theirs].taken_for_block is False, rows
    notice = ask.notice or ""
    assert f"job {jid} ({_PILOT}, PENDING, {_TAKEN}" in notice, notice
    assert f"job {theirs} (mine, RUNNING, not started by hpc-bridge" in notice and "exclude_jobs" in notice, notice
    out = await _submit(world.app, command="sleep 60", confirm_spend=True, exclude_jobs=[jid])
    assert out.phase == "refused" and out.reason == "invalid", out
    assert f"job {jid} is {_TAKEN.replace('the session', 'this session')}" in (out.notice or ""), out.notice
    assert "it is counted, and is never excluded" in (out.notice or "") and "Nothing was submitted" in out.notice
    assert not world.app.ledger or not world.app.ledger.envelopes(), "a refused call opened an envelope"
    yes = await _submit(world.app, command="sleep 60", confirm_spend=True, exclude_jobs=[theirs])
    assert yes.phase in ("queued", "running"), yes   # the user's own job keeps its way out
    env = await server._status(world.app, yes.envelope.envelope_id)
    assert jid in {u.native_id for u in env.envelope.unledgered}, env.envelope.unledgered   # still counted
    assert f"job {jid} ({_PILOT}, PENDING: {_TAKEN}" in (env.notice or ""), env.notice
    # a stored exclusion never stops counting it either (a yes no reading came before: the read keeps it)
    governance._ledger(world.app).exclude_jobs(yes.envelope.envelope_id, [jid])
    env = await server._status(world.app, yes.envelope.envelope_id)
    assert jid in {u.native_id for u in env.envelope.unledgered}, env.envelope.unledgered
    again = await _submit(world.app, command="sleep 61", confirm_spend=True, exclude_jobs=[jid])
    assert again.phase == "refused" and "it is counted, and is never excluded" in (again.notice or ""), again


def test_r1_s1_once_the_blocks_job_is_known_another_parsl_job_is_not_taken_for_it(world):  # noqa: F811
    """The guess lasts while the block's job is unknown: once a worker answered (`block.job`), every other parsl pilot
    is a job hpc-bridge did not start, as before (review B1)."""
    _starting_block(world)
    rows = [{"native_id": "7", "name": _PILOT, "state": "PENDING"}]
    assert governance._mark_session_blocks(world.app, [dict(r) for r in rows])[0].get("taken_for_block") is True
    server._shape_runtime(world.app, "compute").block.job = "6"
    got = governance._mark_session_blocks(world.app, [dict(r) for r in rows])[0]
    assert not got.get("session_block") and not got.get("taken_for_block"), got


@pytest.mark.skipif(_BASH is None, reason="needs bash")
async def test_r1_s2_an_earlier_sessions_block_survives_a_restart_as_hpc_bridges_own(world):  # noqa: F811
    """Red on 15c645a (review probe test_a): after a restart the block an earlier server confirmed was "not started by
    hpc-bridge" and excludable — session_blocks read neither the ledger's block record nor `app.earlier`."""
    from hpc_bridge import earlier
    from tests.test_batch_phase2a import _new_session

    rt = server._shape_runtime(world.app, "compute")
    rt.spend_confirmed = True
    out = f"{world.tmp}/home/.globus_compute/uep.fake-eid.0a1b2c3d-0000-4000-8000-000000000001/x.submit.stdout"
    jid = world.sched.add_job(name=_PILOT, state="RUNNING", elapsed=300, timelimit_min=60, billing=4, stdout=out)
    earlier.record_request(world.app, rt)          # as warmth._provision records the confirmed request
    earlier.record_up(world.app, rt, jid, time.monotonic() - 300)
    app2 = _new_session(world)
    assert jid not in governance.session_blocks(app2)
    ask = await _submit(app2, command="sleep 60")
    assert ask.phase == "needs_confirmation", ask
    mine = [u for u in ask.envelope.unledgered if u.native_id == jid]
    assert mine and mine[0].other_session_block is True and mine[0].session_block is False, ask.envelope.unledgered
    notice = ask.notice or ""
    assert f"job {jid} ({_PILOT}, RUNNING, another hpc-bridge session's block" in notice, notice
    assert "not started by hpc-bridge" not in notice and "exclude_jobs" not in notice, notice
    refused = await _submit(app2, command="sleep 60", confirm_spend=True, exclude_jobs=[jid])
    assert refused.phase == "refused" and f"job {jid} {_ANOTHER_OWN}" in (refused.notice or ""), refused


def test_r1_s2_a_pilot_the_earlier_read_found_is_an_earlier_sessions_block(world):  # noqa: F811
    """A block an earlier server asked for and never saw up (no job on its record): its pilot, as this process read it
    from the scheduler (`earlier.verify`, `app.earlier`), is that session's block."""
    from hpc_bridge.context import EarlierBlock, EarlierView

    eid = world.app.state.endpoint_id
    b = EarlierBlock(endpoint_id=eid, request="3", facility="fakehpc", partition="main", account=None, uec_hash=None,
                     scheduler="slurm", confirmed_at=time.time() - 60, jobs=(("41", "W", "Priority", "PENDING"),))
    world.app.earlier[eid] = EarlierView(at=time.monotonic(), blocks=(b,))
    row = governance._mark_session_blocks(world.app, [{"native_id": "41", "name": _PILOT, "state": "PENDING"}])[0]
    assert row.get("other_session_block") is True and not row.get("session_block"), row
    assert f"job 41 {_ANOTHER_OWN}" in (governance.own_block_refusal(world.app, ["41"]) or "")


@pytest.mark.skipif(_BASH is None, reason="needs bash")
async def test_r1_s3_a_block_confirmed_inside_an_envelope_is_its_reservation_counted_once(world, monkeypatch):  # noqa: F811
    """Red on 15c645a (review probe test_c): the probed pilot of a block confirmed inside the envelope was counted twice
    (its pool_block reservation AND an unledgered row: 12 committed where 8 is right) and named "confirmed before this
    envelope opened". It is linked to its reservation now; another of the session's blocks beside it is named as
    counted in this envelope."""
    from tests.test_batch_phase2a_r1 import _capture_provision

    out = await _confirmed(world.app, command="sleep 60", envelope={"cap": 100})   # holds 4
    rt = server._shape_runtime(world.app, "compute")
    rt.user_endpoint_config["walltime"] = "01:00:00"
    await _capture_provision(monkeypatch, world.app)
    await server._ensure_endpoint_up(world.app, "compute", confirm_spend=True, partition="main")   # reserves 4
    rt.spend_confirmed = True
    jid = world.sched.add_job(name=_PILOT, state="RUNNING", elapsed=0, timelimit_min=60, billing=4)
    _probed_block_named(monkeypatch, jid, exact=True)   # told by its user endpoint (review round 2, B1)
    await _probe(world, jid)
    env = await server._status(world.app, out.envelope.envelope_id)
    e = env.envelope
    assert jid not in {u.native_id for u in e.unledgered}, e.unledgered   # it is the reservation
    assert abs(e.spent + e.committed - 8.4) < 1e-6, (e.spent, e.committed)   # 2 × 4 × (1 h + 3 min)
    assert "confirmed before this envelope opened" not in (env.notice or ""), env.notice
    other = world.sched.add_job(name=_PILOT, state="RUNNING", elapsed=0, timelimit_min=60, billing=4)
    world.app.session_pilots.add((world.app.state.endpoint_id, other))   # another of this session's, unreserved
    env = await server._status(world.app, out.envelope.envelope_id)
    note = env.notice or ""
    assert f"job {other} ({_PILOT}, RUNNING: the session's compute block, counted in this envelope" in note, note
    assert "confirmed before this envelope opened" not in note, note


def _probed_block_named(monkeypatch, jid: str, **kw) -> None:
    probe = scheduler_ops.PilotProbe("starting", "", frozenset({jid}), (), live=((jid, "R", "None", "running"),),
                                     subject=jid, **kw)

    async def named(app, eid, notice, elapsed, run_login, **kw):
        return notice, probe
    monkeypatch.setattr(scheduler_ops, "_augment_provisioning", named)


@pytest.mark.skipif(_BASH is None, reason="needs bash")
async def test_r1_the_refusal_names_stop_endpoint_only_for_a_block_it_releases(world):  # noqa: F811
    """Red on 15c645a (review probe test_d): an ended session block (proven up earlier, COMPLETED now) was refused with
    "stop_endpoint releases the block" — there is nothing to release. The live block of the bound endpoint keeps it."""
    ended = world.sched.add_job(name=_PILOT, state="COMPLETED", elapsed=600, timelimit_min=60, billing=4)
    world.app.job_seen_since[(world.app.state.endpoint_id, ended)] = time.monotonic() - 900
    out = await _submit(world.app, command="sleep 60", confirm_spend=True, exclude_jobs=[ended])
    assert out.phase == "refused" and f"job {ended} {_OWN}" in (out.notice or ""), out
    assert "stop_endpoint" not in (out.notice or ""), out.notice
    rt = server._shape_runtime(world.app, "compute")
    rt.spend_confirmed = True
    live = world.sched.add_job(name=_PILOT, state="RUNNING", elapsed=60, timelimit_min=60, billing=4)
    rt.block.job = live
    out = await _submit(world.app, command="sleep 60", confirm_spend=True, exclude_jobs=[live])
    assert f"job {live} {_OWN} (stop_endpoint releases it)" in (out.notice or ""), out.notice


# ---- review round 2 (5eafe04) ----------------------------------------------------------------------------------------
#
# B1: a block's reservation linked for good to a pilot the probe only GUESSED was its block (understated). S-a: a block
# that came up with no known job stayed "starting", and its job was never learnt. False statement 1: inside an open
# envelope, an exclusion no reading had listed was taken — listed as excluded while the meter counted it. False
# statement 2: a concurrent live session's block was called "an earlier" session's.

def _pools(world) -> list:  # noqa: F811
    return [j.get("native_id") for j in world.app.ledger.jobs() if j.get("source") == "pool_block"]


async def _confirmed_in_envelope(world, monkeypatch):  # noqa: F811
    """A job's envelope open (it holds 4), then the compute block confirmed inside it (its reservation: 4)."""
    from tests.test_batch_phase2a_r1 import _capture_provision

    out = await _confirmed(world.app, command="sleep 60", envelope={"cap": 100})
    rt = server._shape_runtime(world.app, "compute")
    rt.user_endpoint_config["walltime"] = "01:00:00"
    await _capture_provision(monkeypatch, world.app)
    await server._ensure_endpoint_up(world.app, "compute", confirm_spend=True, partition="main")
    rt.spend_confirmed = True
    return out.envelope.envelope_id, rt


@pytest.mark.skipif(_BASH is None, reason="needs bash")
async def test_r2_b1_a_pilot_the_probe_only_guessed_is_never_linked(world, monkeypatch):  # noqa: F811
    """Red on 5eafe04 (review probe test_link_block_to_a_wrong_subject_understates): where the probe cannot tell this
    block request's pilots apart, its subject is the endpoint's newest live pilot — here an earlier request's 4-node
    block (16/h, 8 spent). The new block's reservation (worst 4) was linked to it for good: 8 spent and 8 more hidden
    behind a reservation of 4. A guess is never linked; the worker's job is."""
    from hpc_bridge.context import SeenPilots

    big = world.sched.add_job(name=_PILOT, state="RUNNING", elapsed=1800, timelimit_min=60, billing=16)
    eid, rt = await _confirmed_in_envelope(world, monkeypatch)
    rt.pilots = SeenPilots(jobs=((big, "R", "None", "RUNNING"),), at=time.monotonic(), subject=big)   # a guess
    e = (await server._status(world.app, eid)).envelope
    assert _pools(world) == [None]
    assert e.spent + e.committed >= 4 + 16 + 4 - 1e-6, (e.spent, e.committed)   # the job, the 16/h block, the block
    new = world.sched.add_job(name=_PILOT, state="RUNNING", elapsed=0, timelimit_min=60, billing=4)
    rt.block.since, rt.block.job, rt.block.warm_confirmed_at = time.monotonic(), new, time.monotonic()
    e = (await server._status(world.app, eid)).envelope
    assert _pools(world) == [new]
    assert big in {u.native_id for u in e.unledgered}, e.unledgered
    assert e.spent + e.committed >= 4 + 16 + 4 - 1e-6, (e.spent, e.committed)


@pytest.mark.skipif(_BASH is None, reason="needs bash")
async def test_r2_b1_a_pilot_told_by_its_user_endpoint_is_linked_and_stays_linked(world, monkeypatch):  # noqa: F811
    """A probe that told the pilot by its user endpoint links it while the block starts (counted once). A worker that
    answers on another job of the request leaves the link where it is (review round 3: a re-link by a worker's job
    moved a stale reservation onto a later block): that job is counted as a row beside it — an overstatement."""
    eid, rt = await _confirmed_in_envelope(world, monkeypatch)
    jid = world.sched.add_job(name=_PILOT, state="PENDING", elapsed=0, timelimit_min=60, billing=4)
    _probed_block_named(monkeypatch, jid, exact=True)
    await _probe(world, jid)
    assert rt.pilots is not None and rt.pilots.exact is True
    e = (await server._status(world.app, eid)).envelope
    assert _pools(world) == [jid] and jid not in {u.native_id for u in e.unledgered}, e.unledgered
    assert abs(e.spent + e.committed - 8.4) < 1e-6, (e.spent, e.committed)   # 2 × 4 × (1 h + 3 min)
    other = world.sched.add_job(name=_PILOT, state="RUNNING", elapsed=0, timelimit_min=60, billing=4)
    rt.block.since, rt.block.job, rt.block.warm_confirmed_at = time.monotonic(), other, time.monotonic()
    e = (await server._status(world.app, eid)).envelope
    assert _pools(world) == [jid]
    rows = {u.native_id: u for u in e.unledgered}
    assert other in rows and rows[other].session_block is True, rows    # the block's job: counted, never excluded
    assert e.spent + e.committed >= 12.0 - 1e-6, (e.spent, e.committed)


async def test_r2_b1_the_probe_is_exact_only_for_a_pilot_told_by_its_user_endpoint():
    from tests.test_scheduler_directives import UEP_A, UEP_B, _probe_of, _uep_app

    told = f"HPCB_NOW 1\nPENDING 57 - Priority\nHPCB_DIR 57 {UEP_A}\nHPCB_BREQ {UEP_A} 12\n"
    p = await _probe_of(told, app=_uep_app(), elapsed=60.0, block=12)
    assert p is not None and p.subject == "57" and p.exact is True
    p = await _probe_of(told, app=_uep_app(logs=False), elapsed=60.0, block=12)   # a template that logs no requests
    assert p is not None and p.subject == "57" and p.exact is False
    cut = f"HPCB_NOW 1\nPENDING 57 - Priority\nHPCB_DIR 57 {UEP_A[:20]}\nHPCB_BREQ {UEP_A} 12\n"   # its path cut
    p = await _probe_of(cut, app=_uep_app(), elapsed=60.0, block=12)
    assert p is not None and p.subject == "57" and p.exact is False
    unread = f"HPCB_NOW 1\nH 2.pbsserver - held by the site\nHPCB_DIR 2.pbsserver {UEP_B}\n"   # no request log read
    p = await _probe_of(unread, app=_uep_app(), elapsed=60.0, block=12)
    assert p is not None and p.subject == "2.pbsserver" and p.exact is False


@pytest.mark.skipif(_BASH is None, reason="needs bash")
async def test_r2_sa_a_block_up_without_a_known_job_says_so_and_a_later_check_names_it(world):  # noqa: F811
    """Red on 5eafe04 (review probe test_warm_by_a_live_task_leaves_block_job_unknown): a block first found warm by a
    live task (no check ran) came up with no job; every Globus Compute pilot of the account was then "taken for the
    session's compute block, which is starting" for the block's life — a later check naming its job never filled it
    in. The words hold while the job is unknown, starting or up; a later check's answer names it."""
    from concurrent.futures import Future

    from hpc_bridge.context import TaskHandle
    from hpc_bridge.runner import CanaryResult

    app = world.app
    rt = server._shape_runtime(app, "compute")
    rt.user_endpoint_config.update({"partition": "main", "walltime": "01:00:00"})
    rt.spend_confirmed = True
    fut: Future = Future()
    app.tasks["t1"] = TaskHandle(future=fut, shape="compute", session_id="default", command="sleep 600",
                                 submitted_at=time.monotonic(), ceiling_s=60.0)
    st = await server._ensure_endpoint_up(app, "compute")
    assert st.status == "up" and rt.block.since is not None and rt.block.job is None
    jid = world.sched.add_job(name=_PILOT, state="RUNNING", elapsed=600, timelimit_min=60, billing=4)
    ask = await _submit(app, command="sleep 60")
    assert f"job {jid} ({_PILOT}, RUNNING, {_TAKEN}" in (ask.notice or ""), ask.notice
    assert "starting" not in (ask.notice or ""), ask.notice
    out = await _submit(app, command="sleep 60", confirm_spend=True, exclude_jobs=[jid])   # still never excluded
    assert out.phase == "refused" and f"job {jid} is {_TAKEN.replace('the session', 'this session')}" in out.notice
    fut.set_result(None)
    app.tasks.pop("t1", None)
    rt.block.warm_confirmed_at -= 50   # past the check's freshness window, inside the idle window
    app.test_runner._canary = CanaryResult(ok=True, worker_host="c1", worker_python="3.11.7", worker_dill="0.3.9",
                                           worker_job=jid)
    st = await server._ensure_endpoint_up(app, "compute")
    assert st.status == "up" and rt.block.job == jid
    assert any(r.get("job") == jid for r in app.ledger.open_blocks(app.state.endpoint_id))   # on its record
    row = governance._mark_session_blocks(app, [{"native_id": "77", "name": _PILOT, "state": "PENDING"}])[0]
    assert not row.get("session_block") and not row.get("taken_for_block"), row   # no longer a guess


@pytest.mark.skipif(_BASH is None, reason="needs bash")
async def test_r2_fs1_an_exclusion_no_reading_listed_is_refused_while_the_blocks_job_is_unknown(world):  # noqa: F811
    """Red on 5eafe04 (review probe test_exclusion_inside_an_envelope_while_starting): inside an open envelope, while
    the session's block starts, its pilot appeared after the envelope's last reading and a yes excluded it — taken, and
    listed in `excluded` while the meter counted it. Refused now (the guess applied before the read); once a reading
    lists a job of the user's, the same yes takes it."""
    out = await _confirmed(world.app, command="sleep 60", envelope={"cap": 100})
    eid = out.envelope.envelope_id
    server._shape_runtime(world.app, "compute").spend_confirmed = True
    jid = world.sched.add_job(name=_PILOT, state="PENDING", elapsed=0, timelimit_min=60, billing=4)
    theirs = world.sched.add_job(name="mine", state="RUNNING", elapsed=60, timelimit_min=60, billing=4)
    yes = await _submit(world.app, command="sleep 61", confirm_spend=True, exclude_jobs=[jid])
    assert yes.phase == "refused" and "Nothing was submitted" in (yes.notice or ""), yes
    assert f"job {jid}" in yes.notice and "not known yet" in yes.notice and f"status('{eid}')" in yes.notice, yes
    env = await server._status(world.app, eid)
    assert env.envelope.excluded == [] and jid in {u.native_id for u in env.envelope.unledgered}, env.envelope
    yes = await _submit(world.app, command="sleep 62", confirm_spend=True, exclude_jobs=[theirs])
    assert yes.phase in ("queued", "running"), yes
    assert (await server._status(world.app, eid)).envelope.excluded == [theirs]
    no = await _submit(world.app, command="sleep 63", confirm_spend=True, exclude_jobs=[jid])
    assert no.phase == "refused" and "it is counted, and is never excluded" in (no.notice or ""), no


def test_r2_fs2_a_live_sessions_block_is_another_sessions_never_an_earlier_ones(world):  # noqa: F811
    """Red on 5eafe04: `earlier_blocks` takes a concurrent live session's open block record too, and named it "an
    earlier hpc-bridge session's block"."""
    import os

    from tests.test_batch_phase2a import _new_session

    eid = world.app.state.endpoint_id
    led = governance._ledger(world.app)
    led.record_block(eid, "7", facility="fakehpc", entry=None, mep=False, scheduler="slurm", uec_hash=None,
                     partition="main", account=None, walltime_s=3600, session=world.app.session_token,
                     owner_host="h", owner_pid=os.getpid(), owner_start=None)
    led.block_up(eid, "7", "88")
    app2 = _new_session(world, owner_gone=False)   # the first server is still running
    row = governance._mark_session_blocks(app2, [{"native_id": "88", "name": _PILOT, "state": "RUNNING"}])[0]
    assert row.get("other_session_block") is True and not row.get("session_block"), row
    assert governance._block_words(row) == "another hpc-bridge session's block"
    assert "job 88 is another hpc-bridge session's block: it is counted, and is never excluded" in (
        governance.own_block_refusal(app2, ["88"]) or "")


# ---- review round 3 (0333b2a) ----------------------------------------------------------------------------------------
#
# R3-B1: a reservation stands only for the block it was made for. The worker re-link of round 2 moved a stale one (a
# closed envelope's, an earlier block's) onto the current block; and an unlinked one could be taken by a later block.
# R3-S1: the way out of the unread-exclusion refusal ended only when a reading listed the job.


@pytest.mark.skipif(_BASH is None, reason="needs bash")
async def test_r3_b1_a_closed_envelopes_reservation_never_hides_a_later_block(world, monkeypatch):  # noqa: F811
    """Red on 0333b2a (review probe test_relink_to_a_closed_envelopes_reservation_hides_the_block): E1's block (its
    reservation linked to job 1) ended with E1 (cancel abort) and an idle release; block 2 (16/h) came up with no
    envelope admitting it, and E2's first reading moved E1's reservation onto it — E2 counted nothing of it. Its own
    yes reserves it now (the one spend system, step 4), in a budget of its own: it is that reservation's, once."""
    from hpc_bridge import warmth

    e1, rt = await _confirmed_in_envelope(world, monkeypatch)
    j1 = world.sched.add_job(name=_PILOT, state="RUNNING", elapsed=60, timelimit_min=60, billing=4)
    rt.block.since, rt.block.job, rt.block.warm_confirmed_at = time.monotonic(), j1, time.monotonic()
    warmth._saw_job(world.app, j1, time.monotonic())
    await server._status(world.app, e1)
    assert _pools(world) == [j1]
    await server._cancel(world.app, e1, "abort")
    world.sched.set(j1, state="COMPLETED")
    warmth._mark_reaped(world.app, rt, "idle-released", None)
    await server._ensure_endpoint_up(world.app, "compute", confirm_spend=True, partition="main", nodes=4)
    j2 = world.sched.add_job(name=_PILOT, state="RUNNING", elapsed=600, timelimit_min=60, billing=16)
    rt.spend_confirmed = True
    rt.block.since, rt.block.job, rt.block.warm_confirmed_at = time.monotonic(), j2, time.monotonic()
    await _submit(world.app, command="sleep 60")
    yes = await _submit(world.app, command="sleep 60", confirm_spend=True)
    st = await server._status(world.app, yes.envelope.envelope_id)
    assert _pools(world) == [j1, j2]
    assert j2 not in {u.native_id for u in st.envelope.unledgered}, st.envelope.unledgered


@pytest.mark.skipif(_BASH is None, reason="needs bash")
@pytest.mark.parametrize("linked", [True, False], ids=["linked", "never-linked"])
async def test_r3_b1_a_reservation_never_stands_for_a_block_it_was_not_made_for(world, monkeypatch, linked):  # noqa: F811
    """Red on 0333b2a (review probe test_relink_moves_an_old_reservation_to_a_block_without_its_own, and its unlinked
    form): block 1's reservation (worst 4) — linked to its job, or never linked because no worker answered on it before
    it went — was taken by block 2, confirmed on an account the envelope does not hold (16/h). Every reservation is
    bound to the block it was made for (`Block.reservation`): block 2's is its own, in a budget of that account's (the
    one spend system, step 4)."""
    from hpc_bridge import ledger_session, warmth
    from tests.test_batch_phase2a_r1 import _pool_rows

    eid, rt = await _confirmed_in_envelope(world, monkeypatch)   # R1: 4
    if linked:
        j1 = world.sched.add_job(name=_PILOT, state="COMPLETED", elapsed=600, timelimit_min=60, billing=4)
        rt.block.since, rt.block.job, rt.block.warm_confirmed_at = time.monotonic(), j1, time.monotonic()
        warmth._saw_job(world.app, j1, time.monotonic())
        await server._status(world.app, eid)
    warmth._mark_reaped(world.app, rt, "idle-released", None)
    await server._ensure_endpoint_up(world.app, "compute", confirm_spend=True, partition="main", account="other",
                                     nodes=4)   # the envelope does not hold "other"
    j2 = world.sched.add_job(name=_PILOT, state="RUNNING", elapsed=1800, timelimit_min=60, billing=16,
                             account="other")
    rt.spend_confirmed = True
    rt.block.since, rt.block.job, rt.block.warm_confirmed_at = time.monotonic(), j2, time.monotonic()
    await server._status(world.app, eid)
    first, second = _pool_rows(world.app)
    assert first["native_id"] != j2 and first["envelope_id"] == eid, first
    own = (await server._status(world.app, second["envelope_id"])).envelope
    assert second["envelope_id"] != eid and own.account == "other", own
    assert ledger_session.ledger_of(world.app).job(second["id"])["native_id"] == j2
    assert own.spent == pytest.approx(8.0, abs=0.05) and own.spent + own.committed >= 16, own   # 30 min at 16/h


@pytest.mark.skipif(_BASH is None, reason="needs bash")
async def test_r3_s1_an_exclusion_no_reading_will_list_has_a_way_out(world):  # noqa: F811
    """Red on 0333b2a (review probe test_exclusion_refusal_loop_for_a_job_no_reading_lists): a job no reading of the
    envelope will list (another account's, an ended one, a typo) stayed refused for as long as the block's job was
    unknown. The refusal says so: when status does not list it, this envelope does not count it — call again
    without it."""
    out = await _confirmed(world.app, command="sleep 60", envelope={"cap": 100, "accounts": ["hpcb"]}, account="hpcb")
    eid = out.envelope.envelope_id
    server._shape_runtime(world.app, "compute").spend_confirmed = True   # its job unknown
    theirs = world.sched.add_job(name="analysis", state="RUNNING", elapsed=60, timelimit_min=60, billing=2,
                                 account="elsewhere")   # never in this envelope's reading
    no = await _submit(world.app, command="sleep 61", account="hpcb", confirm_spend=True, exclude_jobs=[theirs])
    assert no.phase == "refused", no
    assert (f"if it does not list job {theirs}, this envelope does not count it — call again without it"
            in (no.notice or "")), no.notice
    st = await server._status(world.app, eid)
    assert theirs not in {u.native_id for u in st.envelope.unledgered}
    yes = await _submit(world.app, command="sleep 61", account="hpcb", confirm_spend=True)
    assert yes.phase in ("queued", "running"), yes


# ---- review round 4 (871fe74) ----------------------------------------------------------------------------------------
#
# R4-B1 (its root on main): a block confirmed inside an envelope stood for that envelope's reservation for good. Once
# the envelope admitted no more (cancelled, its deadline passed) while the block kept running, its job stayed "known"
# to every envelope on the facility, so no later envelope counted it; cancel said "Nothing of it can bill now".


async def _ended_with_its_block_up(world, monkeypatch, how: str, *, state: str = "RUNNING", warm: bool = True):  # noqa: F811
    """E1 open, the compute block confirmed inside it (its reservation R1), its job j linked to R1 — by a worker's
    answer (`warm`), or while it starts by the pilot a probe told — then E1 ends (`how`: cancel abort, or its deadline)
    while the block keeps running. (E1's id, j, the cancel's answer or None)."""
    from hpc_bridge import warmth
    from hpc_bridge.context import SeenPilots

    e1, rt = await _confirmed_in_envelope(world, monkeypatch)
    j = world.sched.add_job(name=_PILOT, state=state, elapsed=60 if state == "RUNNING" else 0, timelimit_min=60,
                            billing=4)
    if warm:
        rt.block.since, rt.block.job, rt.block.warm_confirmed_at = time.monotonic(), j, time.monotonic()
        warmth._saw_job(world.app, j, time.monotonic())
    else:
        rt.pilots = SeenPilots(jobs=((j, "R" if state == "RUNNING" else "Q", "None", state),), at=time.monotonic(),
                               subject=j, exact=True)
        world.app.session_pilots.add((world.app.state.endpoint_id, j))   # as _probe_cold_block records it
    await server._status(world.app, e1)
    assert _pools(world) == [j]
    c = None
    if how == "cancel":
        c = await server._cancel(world.app, e1, "abort")
    else:
        governance._ledger(world.app).update_envelope(e1, deadline=time.time() - 1)
        await server._status(world.app, e1)
    assert world.app.ledger.envelope(e1)["state"] in ("closed", "draining")   # it admits no more
    return e1, j, c


@pytest.mark.slow
@pytest.mark.skipif(_BASH is None, reason="needs bash")
@pytest.mark.parametrize("how", ["cancel", "deadline"])
async def test_r4_a_block_left_running_after_its_envelope_ends_is_counted_by_the_next(world, monkeypatch, how):  # noqa: F811
    """Red on 871fe74 and on main (review probe test_linked_block_left_running_after_its_envelope_closes): E2's
    proposal capped at 4 and named nothing of job j, which billed on. The ended envelope keeps its own figures and
    counts j once, by its reservation; every later envelope counts j once, as the session's block, never excluded."""
    e1, j, c = await _ended_with_its_block_up(world, monkeypatch, how)
    if c is not None:
        assert "Nothing of it can bill now" not in (c.notice or ""), c.notice
        assert f"the session's compute block it admitted (job {j}) is still running and billing" in c.notice, c.notice
        assert "stop_endpoint releases it" in c.notice, c.notice
    before = governance._ledger(world.app).envelope(e1)
    world.sched.set(j, elapsed=1800)   # the block keeps billing
    ask = await _submit(world.app, command="sleep 60")
    assert ask.phase == "needs_confirmation" and f"job {j} ({_PILOT}, RUNNING, the session's compute block" in (
        ask.notice or ""), ask.notice
    assert ask.envelope.cap >= 4 + 4 - 1e-6, ask.envelope   # the job, and j (2 spent + 2 more)
    yes = await _submit(world.app, command="sleep 60", confirm_spend=True)
    e2 = (await server._status(world.app, yes.envelope.envelope_id)).envelope
    rows = [u for u in e2.unledgered if u.native_id == j]
    assert len(rows) == 1 and rows[0].session_block is True, e2.unledgered   # counted once, never excluded
    assert e2.spent + e2.committed >= 4 + 4 - 1e-6, (e2.spent, e2.committed)
    out = await _submit(world.app, command="sleep 61", confirm_spend=True, exclude_jobs=[j])
    assert out.phase == "refused" and "it is counted, and is never excluded" in (out.notice or ""), out
    after = governance._ledger(world.app).envelope(e1)
    assert after["state"] == before["state"] and j not in after["unledgered"], after   # E1 counts j by R1 only
    assert (after["spent"], after["committed"]) == (before["spent"], before["committed"]), (before, after)


@pytest.mark.slow
@pytest.mark.skipif(_BASH is None, reason="needs bash")
@pytest.mark.parametrize("state", ["RUNNING", "PENDING"])
async def test_r4_a_starting_block_whose_envelope_ends_is_counted_by_the_next(world, monkeypatch, state):  # noqa: F811
    """Red on 871fe74 (review probe test_starting_block_told_pilot_then_envelope_closes; on main only once a worker
    answers): the exact pilot's link, made while the block queued, kept it out of E2 — capped at 4, counting 4. E2
    counts it at its proposal, at its first reading, and after a worker answers on it."""
    from hpc_bridge import warmth

    _e1, j, _c = await _ended_with_its_block_up(world, monkeypatch, "cancel", state=state, warm=False)
    ask = await _submit(world.app, command="sleep 60")
    assert f"job {j} ({_PILOT}, {state}, the session's compute block" in (ask.notice or ""), ask.notice
    yes = await _submit(world.app, command="sleep 60", confirm_spend=True)
    e2 = yes.envelope.envelope_id
    st = (await server._status(world.app, e2)).envelope
    assert [u.native_id for u in st.unledgered].count(j) == 1, st.unledgered
    rt = server._shape_runtime(world.app, "compute")
    rt.block.since, rt.block.job, rt.block.warm_confirmed_at = time.monotonic(), j, time.monotonic()
    warmth._saw_job(world.app, j, time.monotonic())
    st = (await server._status(world.app, e2)).envelope
    assert [u.native_id for u in st.unledgered].count(j) == 1, st.unledgered
    assert st.spent + st.committed >= 4 + 4 - 1e-6, (st.spent, st.committed)
