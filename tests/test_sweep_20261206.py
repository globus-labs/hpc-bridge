"""The free sweep of 2026-12-06 (sweep-20261206-0036, gpt-oss-120b on pi / codex / hermes21, run on 80057b6): its
hpc-bridge findings, written failing first.

P1 (spend honesty). hermes job_promote_track_cancel 1796544341: ensure_endpoint_up(confirm_spend=True) answered
   `provisioning, block_job_id "95"` — the pilot the cold-block probe named — but nothing recorded it, so submit_job's
   proposal called job 95 "not started by hpc-bridge" and the envelope offered to exclude it ("never counted again"):
   a yes would have stopped counting a whole-node block that bills. The probed pilot is now one of the session's own
   blocks (`AppCtx.session_pilots`, `jobs.session_blocks`), and exclude_jobs refuses any session block, naming why.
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

from hpc_bridge import binding, connect, jobs, scheduler_ops, server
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
    assert jid in jobs.session_blocks(world.app)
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
    words = jobs._other_unit_words([own], "billing units", call="submit_job")
    assert "95 (" in words and "the session's compute block" in words and "exclude_jobs" not in words, words
    assert "hpc-bridge did not start" not in words and "stop_endpoint releases it" in words, words
    theirs = {"native_id": "96", "name": "mine", "unit": "node-hours"}
    words = jobs._other_unit_words([own, theirs], "billing units", call="submit_job")
    assert "call submit_job again with exclude_jobs=[its id]" in words and "never excluded" in words, words


def test_p1_a_probed_pilot_is_a_session_block_on_its_own_endpoint_only():
    """The record is per endpoint: another endpoint's pilot is not a block of the bound one."""
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.state.endpoint_id = "eid-a"
    app.session_pilots.add(("eid-a", "95"))
    app.session_pilots.add(("eid-b", "96"))
    assert jobs.session_blocks(app) == {"95"}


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

    def stop(entry, *, account):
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
    from tests.test_server import _FakeRunner, _Res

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
