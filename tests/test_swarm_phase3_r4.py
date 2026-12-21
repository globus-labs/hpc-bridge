"""Swarm phase 3, stage B round 4: the live Aurora bug of 2026-12-02 (attempt 1; evidence in
`.claude/worktrees/_live/aurora-swarm/evidence/attempt1/`), each written failing first against 9f6e49c.

What happened there: `open_swarm` starts the owner's loop, whose first step, `reconcile`, settled THIS process's own
claim while its submit was still on its way (Globus Compute's rate-limit delays made it seconds): the lookup by full name
ran before the qsub, found nothing, and closed the swarm (`its job never reached the scheduler`). The submit went on
regardless, qsub'd the job, found the swarm closed, sent no qdel, and answered "the job is cancelled" — the job sat
queued until the coordinator qdel'd it by hand. The envelope it made after the close stayed open.

What it pins:
1. A process never settles its own claim in flight (`reconcile` as `tick`); the submit checks its claim before the
   qsub and submits nothing for a swarm no longer open.
2. The qsub's outcome is its Compute task's: its task id is on the claim, and nothing is decided while that task runs
   (no timer turns "no answer yet" into "failed"); a done task's receipt decides, else its job's full name. The loop
   sweeps: a job named for a closed or unknown swarm is qdel'd by its id, read back from the listing.
3. A job that exists for a swarm that is no longer open is ended by its id with evidence (the listing after the qdel),
   never said to be cancelled without it.
4. Every way a swarm closes closes its envelope (the budget it opened), recorded on its row or not.
"""
from __future__ import annotations

import asyncio
import base64
import concurrent.futures
import re
import subprocess

import pytest

from tests.swarm_world import BASH, pbs_world, swarm_job
from tests.test_server import _Res
from tests.test_swarm_phase2 import COORD, _fake_globus, _ledger, _user_confirms
from tests.test_swarm_phase3 import _as, _ask
from tests.test_swarm_phase3 import pytestmark as _phase3_marks
from tests.test_swarm_phase3_r1 import _loop, _stop_loop

pytestmark = _phase3_marks
_RAN = re.compile(r"the job is cancelled|`(qdel|scancel) \S+` ran\b")


def _envelopes_of(sid: str) -> list[dict]:
    led = _ledger()
    return [dict(r) for r in led._con.execute("select * from envelope where approved_by = ?", (sid,))]


# ---- 1. the loop never settles this process's own claim in flight ----------------------------------------------------

@pytest.mark.slow
async def test_the_owners_own_loop_never_settles_its_submit_in_flight(tmp_path, monkeypatch):
    from hpc_bridge import jobs

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _loop(w.app, monkeypatch)                                                  # the loop runs, as it does live
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    real = jobs.write_job_script

    async def slow(*a, **kw):                                                  # the rate-limited login tasks of Aurora
        await asyncio.sleep(1.0)
        return await real(*a, **kw)

    monkeypatch.setattr(jobs, "write_job_script", slow)
    try:
        out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
        assert out.phase == "open" and out.job is not None, out
        row = _ledger().swarm(sid)
        assert row["state"] == "open" and row["close_reason"] is None, row
        assert len(w.sched.calls("qsub")) == 1 and w.sched.calls("qdel") == []
    finally:
        await _stop_loop(w.app)


# ---- 2. a qsub task in flight is waited on; no receipt is never "never reached" --------------------------------------

class _LateFuture(concurrent.futures.Future):
    """A login task held up — the qsub queued behind Globus Compute's rate limit — until the test `release()`s it:
    then it runs (the qsub reaches PBS) and its result is there, as a real task's comes back on its own."""

    def __init__(self, run) -> None:
        super().__init__()
        self._run = run

    def release(self) -> None:
        self.set_result(self._run())

    def result(self, timeout=None):
        if not self.done():
            raise concurrent.futures.TimeoutError()
        return super().result(0)


@pytest.mark.slow
async def test_a_qsub_task_that_completes_after_a_lookup_found_nothing_is_decided_by_its_own_outcome(tmp_path,
                                                                                                      monkeypatch):
    # attempt 1's order: the qsub's task is still on its way while its job's name is listed nowhere yet — and then it
    # completes. Nothing is decided until that task is done (its id on the claim); its own receipt decides.
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    real = w.login.submit
    late: list[_LateFuture] = []

    def submit(command):
        inner = " ".join(base64.b64decode(m).decode("utf-8", "replace")      # the session shell's encoded command
                         for m in re.findall(r"printf %s '?([A-Za-z0-9+/=]{8,})'? \| base64", command))
        if "qsub -o" not in inner:
            return real(command)
        w.login.commands.append(command)

        def run():
            p = subprocess.run([BASH, "-c", command], capture_output=True,
                               text=True, env=w.login.env(), timeout=60)
            return _Res(p.returncode, p.stdout, p.stderr)

        fut = _LateFuture(run)
        late.append(fut)
        w.login.futures.append(fut)
        return fut

    w.login.submit = submit
    first = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert first.job is None and "on its way" in (first.notice or ""), first   # its task still runs
    row = _ledger().swarm(sid)
    assert row["state"] == "open" and row["job_id"] == "submitting" and row["submit_task"], row
    assert not [j for j in w.sched.submitted() if j.get("name") == f"hpcb-{sid}"]   # PBS lists nothing of it yet…
    await swarm_nodes.tick(w.app)                                              # …and decides nothing: the task runs
    assert _ledger().swarm(sid)["job_id"] == "submitting" and w.sched.calls("qsub") == []
    late[0].release()                                                          # the qsub's task completes now
    again = await _as(w.app, COORD, "open_swarm", swarm_id=sid)                # its own receipt decides
    assert again.phase == "open" and again.job is not None, again
    assert len(w.sched.calls("qsub")) == 1 and w.sched.calls("qdel") == []
    assert _ledger().swarm(sid)["state"] == "open"


@pytest.mark.slow
async def test_the_sweeper_ends_a_job_named_for_a_closed_swarm_by_its_id_and_leaves_an_unknown_one(tmp_path,
                                                                                                     monkeypatch):
    # stage B round 5: a name no row of this ledger carries is another ledger's swarm — never touched
    from hpc_bridge import swarm_nodes
    from tests.test_swarm_phase3 import _scoped

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    w.sched.knob(lost_submit=True)                                             # qsub exits 0: no id, no job
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert out.reason == "submit_failed" and _ledger().swarm(sid)["state"] == "closed", out
    late = w.sched.add_job(name=f"hpcb-{sid}", state="PENDING", nodes=4)       # a job of its name after all
    stray = w.sched.add_job(name="hpcb-swm-0123456789ab", state="RUNNING", nodes=1)   # another ledger's swarm
    mine = w.sched.add_job(name="hpcb-swm-mine-not-a-swarm", state="RUNNING")   # the user's own: untouched
    await swarm_nodes.tick(w.app)                                              # one look
    qdeled = sorted(c[1].split(".")[0] for c in w.sched.calls("qdel"))
    assert qdeled == [str(late)], qdeled                                       # by its id; never another ledger's
    assert w.sched.job(stray)["state"] == "RUNNING" and w.sched.job(mine)["state"] == "RUNNING"
    assert "qdel" in (_ledger().swarm(sid)["close_reason"] or "")              # said, with what the listing showed
    _scoped(w.login.commands)                                                  # never by user, never qselect | qdel


# ---- 3. a job for a swarm no longer open is ended with evidence ------------------------------------------------------

@pytest.mark.slow
async def test_a_job_for_a_swarm_closed_meanwhile_is_ended_by_its_id_with_evidence(tmp_path, monkeypatch):
    from hpc_bridge.ledger import Ledger

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    real = Ledger.add_swarm_nodes

    def closed_meanwhile(self, swarm_id, job_id, n):                          # another path closed it just as the
        real(self, swarm_id, job_id, n)                                        # qsub returned
        self.finish_swarm(swarm_id, reason="closed elsewhere while its job was being submitted")

    monkeypatch.setattr(Ledger, "add_swarm_nodes", closed_meanwhile)
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    native = swarm_job(w)["id"]
    assert [c[1].split(".")[0] for c in w.sched.calls("qdel")] == [str(native)], w.sched.calls("qdel")
    assert not _RAN.search(out.notice or "") and f"qdel {native}" in (out.notice or ""), out.notice
    assert "sent" in (out.notice or "") and w.sched.job(native)["state"] in ("CANCELLED", "COMPLETED")


# ---- 4. a swarm's envelope closes with it ----------------------------------------------------------------------------

async def test_every_way_a_swarm_closes_closes_its_envelope_on_its_row_or_not(tmp_path, monkeypatch):
    import time

    from hpc_bridge import batch

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    led = _ledger()
    led.add_envelope("env-0e0e0e0e0e0e", facility="aurora-small", account=None, unit="billing units", cap=8.0,
                     deadline=time.time() + 3600, approved_by=sid, owner=batch.owner_of(w.app))   # not on its row
    led.close_swarm(sid, reason="the user closed it")
    assert [e["state"] for e in _envelopes_of(sid)] == ["closed"], _envelopes_of(sid)


# ---- C. a PBS queue with no charge weights: node-hours -------------------------------------------------------------------

async def test_a_pbs_queue_with_no_charge_weights_is_counted_in_node_hours(tmp_path, monkeypatch):
    from hpc_bridge.models import PartitionShape

    _fake_globus(monkeypatch)
    debug = PartitionShape(name="debug", kind="whole_node", cores=208, memory_gb=1024.0)   # Aurora's: no weights
    w = pbs_world(tmp_path, partitions=(debug,))
    t = (await _ask(w, agents=2, walltime="00:20:00", queue="debug")).terms
    assert (t.unit, t.rate) == ("node-hours", 1.0), t                          # not 208 "billing units" a node-hour
    assert abs(t.worst_case - 2 * 23 / 60) < 1e-3 and "1 per node-hour" in t.basis, t   # 20 min + 3
