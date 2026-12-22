"""A swarm's envelope is the swarm's own budget, never an orphan to offer (review round 1 of the words commit,
2026-12-06), written failing first.

A swarm's envelope is approved by its swarm id and owned by the server process that opened it. Once that server
restarts, the owner is gone, and `governance.find_envelope` — shared by submit_job and open_campaign — offered the envelope
to the next session as an orphan (`envelope_new_session`). The user's yes rebound it to that session (`approved_by`
the session), so the swarm's close no longer closed it. And a server that took the swarm over (`Ledger.take_swarm`)
moved the swarm row's owner, never its envelope's, so the envelope still read as an orphan. Spend was never
understated: the swarm's job stayed reserved in the envelope, and the meter counted it.
"""
from __future__ import annotations

import os
import time

from hpc_bridge import sched_channel
from hpc_bridge.ledger import Ledger, Owner
from tests.test_batch_phase2a import _submit, world  # noqa: F401 - the fixture, by name
from tests.test_campaign_phase3a import POOL, _open
from tests.test_campaign_phase3a import world as camp_world  # noqa: F401 - the fixture, by name

SID = "swm-abcdef123456"
ENV = "env-5a5a5a5a5a5a"


def _swarm_envelope(app, *, approved_by: str = SID) -> tuple[Ledger, Owner]:
    """What swarm_sched._submit records: the swarm's row, its envelope approved by the swarm id and owned by the
    swarm's server, the swarm's job reserved in it. That server is gone (a restart), its heartbeat an hour old.
    `approved_by`: a session id instead — an envelope an older server already rebound to a session that is gone."""
    led = Ledger.open()
    gone = Owner(host=Owner.here().host, pid=os.getpid() + 300_000)
    led.pid_alive = lambda pid: pid != gone.pid
    now = time.time()
    led.ask_swarm(SID, facility=sched_channel.facility_key(app), endpoint_id=app.state.endpoint_id, root_id=None,
                  coordinator="coord", identity="user@example.org", terms={"coordinator": "coord"}, digest="d",
                  owner=gone)
    led.add_envelope(ENV, facility=sched_channel.facility_key(app), account=None, unit="billing units", cap=8.0,
                     deadline=now + 3 * 3600, approved_by=approved_by, owner=gone, endpoint_id=app.state.endpoint_id)
    led.reserve_job(ENV, "job-5b5b5b5b5b5b", session=approved_by, worst_case=8.0, nodes=2, source="swarm",
                    state="running",
                    native_id="999", walltime_s=3600, rate=8.0, deadline=now + 3 * 3600)
    led.update_swarm(SID, state="open", job_id="job-5b5b5b5b5b5b", envelope_id=ENV, opened_at=now,
                     heartbeat=now - 3600)
    app.ledger = led
    return led, gone


async def test_a_later_sessions_job_is_never_offered_a_swarms_envelope(world):  # noqa: F811
    led, _gone = _swarm_envelope(world.app)
    ask = await _submit(world.app, command="sleep 60")
    assert ask.reason != "envelope_new_session", ask.notice           # it had offered the swarm's budget
    assert ask.envelope is None or ask.envelope.envelope_id != ENV, ask
    yes = await _submit(world.app, command="sleep 60", envelope={"cap": 20}, confirm_spend=True)
    assert yes.phase in ("queued", "running") and yes.envelope.envelope_id != ENV, yes   # an envelope of its own
    assert led.envelope(ENV)["approved_by"] == SID                    # the swarm's, still: its close closes it
    led.finish_swarm(SID, reason="its coordinator cancelled it")
    assert led.envelope(ENV)["state"] == "closed"
    assert led.envelope(yes.envelope.envelope_id)["state"] != "closed"   # and nothing of the session's


async def test_a_later_sessions_campaign_is_never_offered_a_swarms_envelope(camp_world):  # noqa: F811
    led, _gone = _swarm_envelope(camp_world.app)
    ask = await _open(camp_world.app, POOL)
    assert ask.reason != "envelope_new_session", ask.notice
    assert ask.envelope is None or ask.envelope.envelope_id != ENV, ask
    assert led.envelope(ENV)["approved_by"] == SID


def test_a_swarm_taken_over_moves_its_envelope_with_it(world):  # noqa: F811
    """The swarm's envelope is owned by the server that owns the swarm: a takeover moves both."""
    led, gone = _swarm_envelope(world.app)
    me = Owner.here()
    assert led.envelope_owner(led.envelope(ENV)) == gone
    assert led.take_swarm(SID, me, now=time.time(), stale_s=60.0)
    assert led.envelope_owner(led.envelope(ENV)) == me, led.envelope(ENV)
    assert led.envelope(ENV)["approved_by"] == SID and led.envelope(ENV)["state"] == "open"


async def test_a_swarms_envelope_an_older_server_rebound_is_never_offered_either(world):  # noqa: F811
    """Review round 2: a ledger where a server from before the fix already rebound the swarm's envelope to its session
    (now gone): `approved_by` is no swarm id, but the envelope still holds the swarm's job — never an orphan to offer."""
    led, _gone = _swarm_envelope(world.app, approved_by="0123456789abcdef")
    ask = await _submit(world.app, command="sleep 60")
    assert ask.reason != "envelope_new_session", ask.notice
    assert ask.envelope is None or ask.envelope.envelope_id != ENV, ask
    assert led.envelope(ENV)["approved_by"] == "0123456789abcdef"
