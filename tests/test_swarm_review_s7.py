"""Swarms: the 2026-12 code review's slice 7 (its probes p1–p9, made tests; each written failing first against 8497de8).

1. (C3) No ledger means no swarm: on a state dir the ledger cannot live on (a network filesystem) a single agent's
   stop and billed bring-up still answer (the bring-up: that a yes would start nothing, and what to set), and a
   single agent's look for swarms never creates the ledger.
2. (C1) A swarm is bound to the facility and endpoint it was asked on: the terms the user confirms (and the sign-in
   page) name the machine, and a collect while another facility or endpoint is bound is refused, naming both —
   nothing is laid down or submitted anywhere.
3. (C4) One command at a time in a node's session, as in a block's (#18): a second command while the first still
   runs is refused (`busy_session`), naming the first's poll handle; the same request again is still that request, and
   another session runs at once.
4. (C5) A node's `running` is its counterpart's own count (every session's), never cleared by one session's command
   ending: a drain with a command still running in another session TERMs it and waits the grace.
5. (C6) The swarm's job is never requeued (`-r n`, `--no-requeue`): in the request the user confirms and in its
   job.sh, so it can never run (and bill) a second walltime past its confirmed worst case.
6. (C7) A node refuses a scheduler submit by its command word (run_shell's own lexer: a qsub or sbatch by any path,
   salloc), never a command that only names one (a grep of a log, `echo qsub`).
7. (C10) A swarm is refused at ask on an endpoint with no free login shape (a facility's multi-user endpoint): its
   counterpart could never be laid down nor its job submitted, so the user is never sent to a sign-in for it.
8. (C9) An exchange of the user's own with no auth (`HPC_BRIDGE_EXCHANGE_URL` set, no scope) needs no token: a swarm
   through it opens, and no credential is written.
9. (C8) A stop asks about, and cancels, only the swarms on the endpoint it stops and its own session's: a single
   agent's stop on another facility never names or ends another session's swarm; on the same endpoint the question
   says whose it is.
10. (C2, p8) One meter for the swarm's job: Jobs mode's reading (`meter.job_reading`), taken by the swarm's own look
    through its endpoint; `governance.tick` leaves the row to it. A status after Jobs mode read the job's envelope still
    counts on (the live bill froze at that reading).
"""
from __future__ import annotations

import pytest

from tests.swarm_world import pbs_world
from tests.test_swarm_phase2 import COORD, W1, _fake_globus
from tests.test_swarm_phase3 import SHARED, _as, _assign, _on, _running
from tests.test_swarm_phase3 import pytestmark as _phase3_marks

pytestmark = _phase3_marks
EID_B = "0b0b0b0b-1111-4222-8333-444455556666"


def _swarm_qsubs(w) -> list:
    return [j for j in w.sched.submitted() if str(j.get("name") or "").startswith("hpcb-swm-")]


# ---- 1. (C3) no ledger means no swarm ------------------------------------------------------------------------------------

async def test_on_a_network_filesystem_the_single_agents_stop_and_bring_up_still_answer(tmp_path, monkeypatch):
    from hpc_bridge import ledger, server
    from tests.support import node_block

    node_block.quick(monkeypatch, tmp_path)                   # signed in to the exchange, as a node job needs
    w = pbs_world(tmp_path)
    w.app.ledger = None                                       # a single agent: nothing opened the ledger yet
    monkeypatch.setattr(ledger, "fs_type", lambda p: "nfs")  # its state dir is on NFS (a lab workstation's home)
    st = await server._stop_endpoint(w.app)                  # the spend-stopping path: never an exception
    assert st.status in ("down", "draining"), st
    w.app.ledger = None
    out = await _as(w.app, None, "ensure_endpoint_up")       # the billed shape, asked with no yes
    assert out.status == "needs_confirmation", out
    assert "A yes would start nothing" in out.notice and "HPC_BRIDGE_STATE_DIR" in out.notice, out.notice
    w.app.ledger = None                                       # no job goes out that no ledger counts
    out = await _as(w.app, None, "ensure_endpoint_up", confirm_spend=True)
    assert out.status == "down" and "HPC_BRIDGE_STATE_DIR" in out.notice and not w.sched.submitted(), out


async def test_a_single_agents_look_for_swarms_never_creates_the_ledger(tmp_path, monkeypatch):
    import os

    from hpc_bridge import live_work, swarm
    from hpc_bridge.agents import resolve

    w = pbs_world(tmp_path)
    w.app.ledger = None
    path = os.path.join(os.environ["HPC_BRIDGE_STATE_DIR"], "ledger.sqlite3")
    if os.path.exists(path):
        os.remove(path)
    assert swarm.spend_refusal(w.app, resolve(None)) is None
    assert live_work.seen(w.app).swarms == []
    assert not os.path.exists(path) and w.app.ledger is None


# ---- 2. (C1) the swarm is bound to the facility and endpoint it was asked on ----------------------------------------------

async def test_a_swarm_is_collected_only_on_the_facility_and_endpoint_the_user_confirmed(tmp_path, monkeypatch):
    from hpc_bridge import confirm
    from hpc_bridge.ledger import Ledger

    g = _fake_globus(monkeypatch)
    wa = pbs_world(tmp_path / "a")                            # Aurora, in small: the coordinator asks here
    ask = await _as(wa.app, COORD, "open_swarm", **SHARED)
    assert ask.phase == "needs_confirmation", ask
    assert "aurora-small" in (ask.notice or ""), ask.notice   # the terms the agent shows name the machine
    sid = ask.swarm.swarm_id
    said: list[str] = []
    assert confirm.confirm(sid, sign_in=g.sign_in(), ask=lambda q: "yes", say=said.append).ok
    assert "aurora-small" in "\n".join(said)                  # the terms the user confirms name it
    row = Ledger.open().swarm(sid)
    import json

    assert "aurora-small" in confirm.sign_in_message(sid, row["digest"], json.loads(row["terms"]))   # and the page

    wb = pbs_world(tmp_path / "b")                            # the coordinator meanwhile connected to Polaris
    wb.app.machine, wb.app.state.endpoint_id = "polaris-small", EID_B
    wb.app.ledger = Ledger.open()
    out = await _as(wb.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "refused" and out.reason == "other_facility", out
    assert "aurora-small" in out.notice and "polaris-small" in out.notice, out.notice
    wa.app.state.endpoint_id = EID_B                          # Aurora again, through another endpoint
    wa.app.ledger = Ledger.open()
    out = await _as(wa.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "refused" and out.reason == "other_facility", out
    assert not _swarm_qsubs(wa) and not _swarm_qsubs(wb)      # nothing submitted anywhere
    assert Ledger.open().swarm(sid)["state"] == "requested"   # nothing changed: it can still be collected there

    wa.app.state.endpoint_id = row["endpoint_id"]             # back on the machine and endpoint it was asked on
    out = await _as(wa.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "open", out
    assert len(_swarm_qsubs(wa)) == 1 and not _swarm_qsubs(wb)


# ---- 3. (C4) one command at a time in a node's session ---------------------------------------------------------------------

async def test_a_node_session_runs_one_command_at_a_time(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    monkeypatch.setattr(swarm_nodes, "NODE_WAIT_S", 0.5)
    h = (await _assign(w, sid, "w1")).handle
    d1 = tmp_path / "d1"
    d1.mkdir()
    # The first command runs until the test lets it end (`go`), not for 2 s of wall: a loaded machine could have ended
    # it before the next call. What must finish is waited for (NODE_WAIT_S, poll_task's wait: ceilings, never the
    # pace): an `echo` had not answered inside a 0.5 s wait on a loaded machine (2026-12-08).
    go = tmp_path / "go"   # (60 s of sleeps at most: a test that fails before letting it end leaves no poller behind)
    slow = f"cd {d1}; export HPCB_A=1; i=0; while [ ! -e {go} ] && [ $i -lt 1200 ]; do sleep 0.05; i=$((i + 1)); done"
    first = await _on(w, W1, h, slow)                                       # configure, say: still running
    assert first.phase == "running", first
    second = await _on(w, W1, h, "pwd; export HPCB_B=2")                    # the agent's next step, same session
    assert second.phase == "refused" and second.reason == "busy_session", second
    assert first.task_id in (second.notice or ""), second.notice            # the poll handle of the one running
    again = await _on(w, W1, h, slow)                                       # a retry of the first: the same request
    assert again.phase == "running" and again.task_id == first.task_id, again
    monkeypatch.setattr(swarm_nodes, "NODE_WAIT_S", 60.0)
    other = await _on(w, W1, h, "echo other", session_id="b")               # another session runs at once
    assert other.phase == "complete" and "other" in other.stdout, other
    go.touch()
    done = await _as(w.app, W1, "poll_task", task_id=first.task_id, wait=60)
    assert done.phase == "complete", done
    after = await _on(w, W1, h, "pwd; echo A=${HPCB_A:-unset} B=${HPCB_B:-unset}")
    assert str(d1) in after.stdout and "A=1 B=unset" in after.stdout, after   # the refused one never ran
    third = await _on(w, W1, h, "pwd; export HPCB_B=2")                     # sent again once free: it runs
    assert third.phase == "complete" and "same request" not in (third.notice or ""), third


# ---- 4. (C5) a node's `running` is its counterpart's own count -------------------------------------------------------------

async def test_one_sessions_quick_look_never_reads_its_node_as_idle_and_a_drain_terms(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes
    from hpc_bridge.ledger import Ledger

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch, agents=1)).swarm.swarm_id
    monkeypatch.setattr(swarm_nodes, "NODE_WAIT_S", 0.3)
    h = (await _assign(w, sid, "w1")).handle
    long = await _on(w, W1, h, "sleep 30", session_id="sim")                 # the simulation: still running
    assert long.phase == "running", long
    # the quick look is waited for until it ends (a ceiling, never its pace): an `echo` had not answered inside a 0.3 s
    # wait on a loaded machine (2026-12-08)
    monkeypatch.setattr(swarm_nodes, "NODE_WAIT_S", 60.0)
    quick = await _on(w, W1, h, "echo checked", session_id="watch")          # a quick look in another session
    assert quick.phase == "complete", quick
    led = Ledger.open()
    assert led.swarm_nodes(sid)[0]["running"] >= 1                           # the node still runs the simulation
    before = len(w.exchange.calls)
    res = await _as(w.app, COORD, "cancel", id=sid)                           # drain, the default
    assert [c for c in w.exchange.calls[before:] if c[1] == "signal"], w.exchange.calls[before:]   # TERM went out
    assert not [c for c in w.login.commands if "qdel" in c]                  # no qdel before the grace
    assert res.status == "draining" and "nothing was running" not in (res.notice or ""), res


# ---- 5. (C6) never requeued ----------------------------------------------------------------------------------------------

async def test_the_swarms_job_is_never_requeued_past_its_confirmed_worst_case(tmp_path, monkeypatch):
    from hpc_bridge import swarm
    from tests.swarm_world import swarm_job
    from tests.test_swarm_phase3 import _open

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _open(w, g)
    assert " -r n" in out.terms.request, out.terms.request                  # what the user confirmed
    assert "#PBS -r n" in swarm_job(w)["script"].splitlines()               # what PBS was given
    slurm = swarm._request_line("slurm", 2, "01:00:00", "q", "a")
    assert "--no-requeue" in slurm.split(), slurm


# ---- 6. (C7) a submit by its command word ------------------------------------------------------------------------------

async def test_a_node_refuses_a_submit_by_its_command_word_never_a_mention(tmp_path, monkeypatch):
    import shutil

    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch, agents=1)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    qsub = shutil.which("qsub", path=w.sched.env()["PATH"])                 # the facility's qsub, by its full path
    before = len(w.sched.submitted())
    for cmd in (f"printf 'true\\n' > j.sh; {qsub} j.sh", "cd /tmp && /usr/bin/sbatch a.sh", "salloc -N 1"):
        out = await _on(w, W1, h, cmd)
        assert out.phase == "refused" and out.reason == "node_submit", (cmd, out)
    assert len(w.sched.submitted()) == before                               # nothing reached the scheduler
    # each runs, waited for until it ends (a ceiling, never its pace: `man qsub` had not answered inside the tests'
    # 1 s wait on a loaded machine, 2026-12-08)
    monkeypatch.setattr(swarm_nodes, "NODE_WAIT_S", 60.0)
    for cmd in ("grep -c sbatch run.log || true", "echo qsub", "man qsub 2>/dev/null | head -1; true"):
        out = await _on(w, W1, h, cmd)
        assert out.phase == "complete", (cmd, out)


# ---- 7. (C10) no login shape, no swarm -----------------------------------------------------------------------------------

async def test_a_swarm_is_refused_at_ask_where_there_is_no_login_shape(tmp_path, monkeypatch):
    from hpc_bridge.ledger import Ledger

    _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    w.app.facility.supported_shapes = ("compute",)                          # a facility's multi-user endpoint
    out = await _as(w.app, COORD, "open_swarm", **SHARED)
    assert out.phase == "refused" and out.reason == "no_login_shape", out
    assert "login" in (out.notice or "") and "Nothing was recorded" in (out.notice or ""), out.notice
    assert Ledger.open().swarms(states=("requested", "open", "closing", "closed")) == []


# ---- 8. (C9) an exchange with no auth needs no token ------------------------------------------------------------------------

async def test_an_exchange_of_the_users_own_with_no_auth_needs_no_token(tmp_path, monkeypatch):
    import time

    from hpc_bridge import exchange, swarm_sched
    from hpc_bridge.ledger import Ledger
    from tests.swarm_world import counterpart_dir
    from tests.test_swarm_phase3 import _open

    monkeypatch.setenv("HPC_BRIDGE_EXCHANGE_URL", "http://exchange.lab.invalid:8700")
    monkeypatch.delenv("HPC_BRIDGE_EXCHANGE_SCOPE", raising=False)
    assert exchange.exchange_scope() is None                                # "no auth", by the module's own words
    tok, why, reason = swarm_sched._token_for(Ledger.open(), exchange.AcademyExchange.connect(),
                                              "swm-000000000000", time.time() + 3600)
    assert (tok, why, reason) == (None, None, None)                         # no token needed: nothing refused
    g = _fake_globus(monkeypatch)
    g.exchange_tokens = False                                               # no scope asked: the sign-in gives none
    w = pbs_world(tmp_path)
    out = await _open(w, g)
    assert out.phase == "open" and out.job is not None, out
    assert not (counterpart_dir(w) / "credential").exists()                 # nothing to write


# ---- 9. (C8) a stop's swarms are its endpoint's --------------------------------------------------------------------------

async def test_a_stop_asks_about_and_cancels_only_its_own_endpoints_swarms(tmp_path, monkeypatch):
    from hpc_bridge import server
    from hpc_bridge.ledger import Ledger
    from tests.swarm_world import new_server

    g = _fake_globus(monkeypatch)
    wa = pbs_world(tmp_path / "a")
    sid = (await _running(wa, g, monkeypatch, agents=1)).swarm.swarm_id     # a swarm on Aurora, this session's
    import os

    from hpc_bridge.ledger import Owner

    wb = pbs_world(tmp_path / "b")                                          # another session: a single agent on Anvil
    wb.app.machine, wb.app.state.endpoint_id = "anvil-small", EID_B
    wb.app.batch_owner = Owner(host=Owner.here().host, pid=os.getpid() + 200_000)   # its own process
    wb.app.ledger = Ledger.open()
    st = await server._stop_endpoint(wb.app)
    assert st.status != "needs_confirmation" and not st.swarms, st         # nothing of Aurora's swarm is asked
    await server._stop_endpoint(wb.app, swarms="cancel")
    from tests.swarm_world import swarm_job

    assert Ledger.open().swarm(sid)["state"] == "open"                      # never ended from Anvil
    assert swarm_job(wa)["state"] == "RUNNING"                              # its job untouched

    w2 = new_server(wa, first_gone=False)                                   # another live session on Aurora's endpoint
    q = await server._stop_endpoint(w2.app)
    assert q.status == "needs_confirmation" and [s.swarm_id for s in q.swarms] == [sid], q
    assert "another hpc-bridge session" in (q.notice or ""), q.notice


# ---- 10. (C2, p8) one meter for the swarm's job ---------------------------------------------------------------------------

async def _minutes(w, sid, n: int) -> float:
    """`n` minutes pass, the owner's loop and the coordinator both active every 10 minutes; the coordinator's view."""
    from hpc_bridge import swarm_nodes

    for _ in range(n // 10):
        w.clock.advance(600)
        await swarm_nodes.tick(w.app)
        st = await _as(w.app, COORD, "status", id=sid)
    return st.swarm.billed_node_hours


async def test_the_live_bill_counts_on_after_jobs_mode_reads_the_swarms_job(tmp_path, monkeypatch):
    from hpc_bridge.ledger import Ledger
    from tests.swarm_world import swarm_job

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch, agents=2)).swarm.swarm_id     # 2 nodes, 2 h walltime
    assert await _minutes(w, sid, 30) == pytest.approx(1.0, abs=0.01)      # 2 nodes × 0.5 h
    jid = Ledger.open().swarm(sid)["job_id"]
    via = await _as(w.app, COORD, "status", id=jid)                         # the agent looks at the swarm's job
    assert via.kind == "job", via
    assert await _minutes(w, sid, 60) == pytest.approx(3.0, abs=0.01)      # 1.5 h in: 3, never frozen at 1
    assert swarm_job(w)["state"] == "RUNNING"


async def test_jobs_mode_leaves_the_swarms_job_to_its_own_look_which_meters_it(tmp_path, monkeypatch):
    from hpc_bridge import governance, swarm_nodes
    from hpc_bridge.ledger import Ledger

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch, agents=2)).swarm.swarm_id
    led = Ledger.open()
    jid = led.swarm(sid)["job_id"]
    t = await governance.tick(w.app)
    assert jid not in t.readings                                            # one writer of the row's bill
    w.clock.advance(1800)
    await swarm_nodes.tick(w.app)                                           # the swarm's look: Jobs mode's reading
    j = led.job(jid)
    assert j["meter_source"] == "qstat" and j["charged"] == pytest.approx(float(j["rate"]) * 0.5, abs=1e-3), j
