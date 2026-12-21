"""Swarms: round 2 of the slice-7 fix (an independent review of `fix/swarm-review`; its probes q1–q11, made tests, each
written failing first against the branch's c098806).

1. (S5) A job that never started bills nothing: PBS lists it ended with no `stime` and no used walltime; Slurm with
   no elapsed time, cancelled (or past its deadline) before it ran. The queue's minimum charge applies only to a job
   that started.
2. (B1) A live swarm's "billed so far" is never below the time it has run: the larger of the meter's last reading and
   its nodes × its time since its start (to its walltime, at least the queue's minimum) — after a laptop's sleep, and
   between two of the loop's looks.
3. (S2) C1 holds through the whole collect: a rebind while the counterpart installs (minutes) leaves the job unsent,
   nothing reserved, and the swarm collectable where it was confirmed; the envelope always names the swarm's own
   facility and endpoint.
4. (S3) A stop's own swarms are its caller's — the swarm's coordinator, or an agent of the same harness conversation
   — never the ones its process took over: a single agent whose loop adopted a dead coordinator's swarm on another
   facility is neither asked about it nor able to end it; the coordinator's own stop still names it from anywhere.
5. (S4) Jobs mode's `cancel` ends only what is its own, where it is: a swarm's job (by its `job-` or its envelope's
   `env-` id) is refused, pointing to `cancel("swm-…")`; and a job of another facility than the bound one is refused,
   naming both — its id there could be another job of the user's (it was: a qdel on Polaris ended an unrelated job).
6. (S1, M3; the user's decision) Each counterpart sends ONE "started" message — its id — through the exchange to the
   swarm's own mailbox, so renewals begin without the login shape: a login outage from before the job starts let the
   dead-man end it with hpc-bridge and the exchange up. The mailbox lives on the exchange, so a new process (a restart,
   a takeover) reads it too; the job's directory stays the second path. The job script passes `--mailbox` again: an
   earlier build's counterpart (one file per facility home) requires it, and this one accepts an earlier job's.
7. (M1) The same request through a new endpoint on the same facility (one stood up again) is a new swarm: the old
   one could only be collected through its old endpoint, so returning it again made "ask for a new swarm here" loop.
8. (M2) A node refuses a submit run inside a command substitution or a shell function's body; a substitution or a
   function that only reads still runs. (Round 3: by command position only — a command named by a substitution or a
   variable, `$(which qsub) j.sh`, is not seen.)
9. (M6) The confirm and the submit agree on the exchange: the server's exchange settings (`HPC_BRIDGE_EXCHANGE_URL`,
   `HPC_BRIDGE_EXCHANGE_SCOPE`) ride in the `hpc-bridge confirm` command it gives, so the sign-in in the user's
   terminal asks for the scope the submit will use, whatever that terminal's own environment says.
10. (coverage the review asked for) End to end through the fake PBS, a job listed ended with no used walltime bills
    its stime→obittime in status; on a state dir that is a network filesystem with a ledger file already there, the
    look for swarms finds none and the stop answers (`batch.ledger_if_any`'s refusal branch); and Jobs mode's tick does
    read the facility's other jobs while it leaves the swarm's to the swarm's look (the round-1 test could pass with a
    tick that read nothing).
"""
from __future__ import annotations

import json
import time

import pytest

from tests.swarm_world import pbs_world, swarm_job
from tests.test_swarm_phase2 import COORD, _fake_globus
from tests.test_swarm_phase3 import _as, _clocked, _node_env, _open
from tests.test_swarm_phase3 import pytestmark as _phase3_marks

pytestmark = _phase3_marks
EID_B = "0b0b0b0b-1111-4222-8333-444455556666"


# ---- 1. (S5) a job that never started bills nothing ----------------------------------------------------------------------

@pytest.mark.slow
async def test_a_swarm_cancelled_while_queued_on_a_minimum_charge_queue_bills_nothing(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes
    from hpc_bridge.ledger import Ledger

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g, agents=4, walltime="01:00:00", queue="minq")).swarm.swarm_id   # minq: 2 h minimum
    for _ in range(4):                                                         # still queued: it never starts
        await _as(w.app, COORD, "cancel", id=sid, mode="abort")
        w.clock.advance(60)
        await swarm_nodes.tick(w.app)
    assert swarm_job(w)["state"] == "CANCELLED" and not swarm_job(w).get("start_time")
    st = await _as(w.app, COORD, "status", id=sid)
    led = Ledger.open()
    j = led.job(led.swarm(sid)["job_id"])
    assert st.swarm.state == "closed" and j["charged"] == 0.0, j               # no scheduler bills a job that never ran
    assert st.swarm.billed_node_hours == 0.0 and st.envelope.spent == 0.0, st


def _sacct(line: str, squeue: str = "") -> str:
    return (f"HPCB_SACCT_BEGIN\n{line}\nHPCB_SACCT_RC=0\nHPCB_SQUEUE_BEGIN\n{squeue}\nHPCB_SQUEUE_RC=0\n"
            "HPCB_METER_END\n")


def _row(**over) -> dict:
    return {"native_id": "77", "rate": 4.0, "worst_case": 8.0, "walltime_s": 3600.0, "min_charge_h": 2.0, **over}


def test_the_meter_bills_a_slurm_job_cancelled_before_it_ran_nothing_and_one_that_ran_its_minimum():
    from hpc_bridge import meter

    fields = "77|hpcb-x|{state}|{elapsed}|60|billing=4,cpu=4,node=1|billing=4|minq|acct|0:0|None|Unknown"
    never = meter.job_reading(_row(), meter.parse_slurm(_sacct(fields.format(state="CANCELLED", elapsed=0))))
    assert never.charged == 0.0 and never.committed == 0.0, never
    ran = meter.job_reading(_row(), meter.parse_slurm(_sacct(fields.format(state="CANCELLED", elapsed=30))))
    assert ran.charged == pytest.approx(4.0 * 2.0), ran                       # it ran 30 s: the 2 h minimum
    running = meter.job_reading(_row(), meter.parse_slurm(_sacct(fields.format(state="RUNNING", elapsed=0))))
    assert running.charged == pytest.approx(4.0 * 2.0), running               # it started: the minimum stands


def test_the_meter_bills_a_pbs_job_that_started_its_minimum_and_one_that_never_did_nothing():
    from hpc_bridge import meter

    def reading(job: dict):
        out = f"HPCB_QSTAT_BEGIN\n{json.dumps({'Jobs': {'77.pbs': job}})}\nHPCB_QSTAT_RC=0\n"
        return meter.job_reading(_row(native_id="77.pbs"), meter.parse_pbs(out))

    never = reading({"job_state": "F", "Exit_status": 271, "Resource_List": {"walltime": "01:00:00"}})
    assert never.charged == 0.0, never
    stime = time.strftime("%a %b %e %H:%M:%S %Y", time.gmtime(1_800_000_000))
    started = reading({"job_state": "F", "Exit_status": 271, "stime": stime,
                       "Resource_List": {"walltime": "01:00:00"}})                # started, ended in under a second
    assert started.charged == pytest.approx(4.0 * 2.0), started


# ---- 2. (B1) the live bill is never below the time run -----------------------------------------------------------------

@pytest.mark.slow
async def test_the_first_status_after_a_laptops_sleep_counts_the_hours_slept(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes
    from tests.swarm_world import new_server
    from tests.test_swarm_phase3 import _running

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch, agents=2, walltime="08:00:00", dead_man_minutes=1440)).swarm.swarm_id
    for _ in range(3):                                                        # 30 min of looks, the coordinator active
        w.clock.advance(600)
        await swarm_nodes.tick(w.app)
        await _as(w.app, COORD, "status", id=sid)
    w.clock.advance(5 * 3600)                                                 # asleep 5 h; the job runs on
    w2 = new_server(w)                                                        # it wakes: a new hpc-bridge process
    st = await _as(w2.app, COORD, "status", id=sid)
    assert swarm_job(w)["state"] == "RUNNING"
    assert st.swarm.billed_node_hours == pytest.approx(2 * 5.5, abs=0.01), st.swarm   # 2 nodes × 5.5 h, never 1


@pytest.mark.slow
async def test_between_two_looks_the_live_bill_counts_to_now(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes
    from tests.test_swarm_phase3 import _running

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch, agents=4)).swarm.swarm_id        # 4 nodes, 2 h walltime
    for _ in range(3):
        w.clock.advance(600)
        await swarm_nodes.tick(w.app)
        await _as(w.app, COORD, "status", id=sid)
    w.clock.advance(59)                                                       # before the next look
    st = await _as(w.app, COORD, "status", id=sid)
    true_nh = 4 * (1800 + 59) / 3600                                          # (stime is whole seconds: up to 1 s more)
    assert true_nh <= st.swarm.billed_node_hours <= true_nh + 4 * 1.0 / 3600 + 1e-6, st.swarm
    assert st.envelope.spent + st.envelope.committed == pytest.approx(8.2), st.envelope   # the worst case stays held


# ---- 3. (S2) C1 through the whole collect ------------------------------------------------------------------------------

@pytest.mark.slow
async def test_a_rebind_while_the_counterpart_installs_sends_nothing_anywhere(tmp_path, monkeypatch):
    from hpc_bridge import swarm_sched
    from hpc_bridge.ledger import Ledger
    from tests.test_swarm_phase2 import _user_confirms
    from tests.test_swarm_phase3 import SHARED

    g = _fake_globus(monkeypatch)
    wa = pbs_world(tmp_path / "a")
    wb = pbs_world(tmp_path / "b")
    sid = (await _as(wa.app, COORD, "open_swarm", **SHARED)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    eid_a, real = wa.app.state.endpoint_id, swarm_sched.lay_down

    async def install_then_rebind(app, ex, tok, s):                           # connect_facility("polaris") meanwhile
        got = await real(app, ex, tok, s)
        app.machine, app.state.endpoint_id = "polaris-small", EID_B
        wa.login.world = wb                                                   # the bound login channel is now B's
        return got

    monkeypatch.setattr(swarm_sched, "lay_down", install_then_rebind)
    out = await _as(wa.app, COORD, "open_swarm", swarm_id=sid)
    led = Ledger.open()
    qsubs = [j for w in (wa, wb) for j in w.sched.submitted() if str(j.get("name")).startswith("hpcb-swm-")]
    assert out.phase == "refused" and out.reason == "other_facility" and not qsubs, (out, qsubs)
    row = led.swarm(sid)
    assert row["state"] == "open" and not row.get("job_id"), row             # collectable again where confirmed
    assert all(e["state"] == "closed" for e in led.envelopes() if e.get("approved_by") == sid)
    monkeypatch.setattr(swarm_sched, "lay_down", real)
    wa.login.world, wa.app.machine, wa.app.state.endpoint_id = wa, "aurora-small", eid_a   # back where confirmed
    out = await _as(wa.app, COORD, "open_swarm", swarm_id=sid)
    env = led.envelope(led.swarm(sid)["envelope_id"])
    assert out.phase == "open" and (env["facility"], env["endpoint_id"]) == ("aurora-small", eid_a), (out, env)
    assert len([j for j in wa.sched.submitted() if str(j.get("name")).startswith("hpcb-swm-")]) == 1


# ---- 4. (S3) a stop's own swarms are its caller's ------------------------------------------------------------------------

@pytest.mark.slow
async def test_a_single_agent_whose_loop_took_a_swarm_over_neither_asks_about_it_nor_ends_it(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes, swarm_sched
    from hpc_bridge.ledger import Ledger
    from tests.swarm_world import new_server
    from tests.test_swarm_phase3 import _running

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch, agents=2)).swarm.swarm_id
    w.clock.advance(swarm_nodes.STALE_S + 1)                                  # the coordinator's process is gone
    w2 = new_server(w)                                                        # a single agent's session, on Anvil
    w2.app.machine, w2.app.state.endpoint_id = "anvil-small", EID_B
    await swarm_nodes.reconcile(w2.app)                                       # its loop takes the swarm over
    assert swarm_sched._owner_is_me(w2.app, Ledger.open().swarm(sid))
    st = await _as(w2.app, None, "stop_endpoint")                              # it stops ITS endpoint
    assert st.status != "needs_confirmation" and not st.swarms, st
    await _as(w2.app, None, "stop_endpoint", swarms="cancel")
    assert Ledger.open().swarm(sid)["state"] == "open" and swarm_job(w)["state"] == "RUNNING"
    q = await _as(w2.app, COORD, "stop_endpoint")                              # the coordinator's own stop: its swarm
    assert q.status == "needs_confirmation" and [s.swarm_id for s in q.swarms] == [sid], q
    assert "another hpc-bridge session" not in (q.notice or ""), q.notice


# ---- 5. (S4) Jobs mode's cancel: only its own, where it is -------------------------------------------------------------

@pytest.mark.slow
async def test_a_swarms_job_is_never_cancelled_through_jobs_mode(tmp_path, monkeypatch):
    from hpc_bridge.ledger import Ledger
    from tests.test_swarm_phase2 import W1
    from tests.test_swarm_phase3 import _running

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch, agents=2)).swarm.swarm_id
    row = Ledger.open().swarm(sid)
    for who, ident in ((W1, row["job_id"]), (COORD, row["job_id"]), (W1, row["envelope_id"])):
        res = await _as(w.app, who, "cancel", id=ident, mode="abort")
        assert res.status == "refused" and f'cancel("{sid}")' in (res.notice or ""), (who, ident, res)
    assert swarm_job(w)["state"] == "RUNNING" and w.sched.calls("qdel") == []
    assert Ledger.open().envelope(row["envelope_id"])["state"] == "open"      # nothing of it changed


async def test_a_job_of_another_facility_is_never_cancelled_through_the_bound_one(tmp_path, monkeypatch):
    from hpc_bridge import batch
    from hpc_bridge.ledger import Ledger

    wb = pbs_world(tmp_path / "b")                                            # bound to Polaris
    wb.app.machine, wb.app.state.endpoint_id = "polaris-small", EID_B
    led = Ledger.open()
    wb.app.ledger = led
    led.add_envelope("env-0000000000aa", facility="aurora-small", account=None, unit="node-hours", cap=4.0,
                     deadline=time.time() + 3600, approved_by="s", owner=batch.owner_of(wb.app))
    led.reserve_job("env-0000000000aa", "job-0000000000aa", session="s", worst_case=1.0, native_id="1001.pbsserver",
                    state="running", ignore_owner=True)                       # a job of Aurora's, id 1001 there
    other = wb.sched.add_job(name="users-own-sim", state="RUNNING", nodes=8, start_time=wb.clock.t)   # 1001 here
    res = await _as(wb.app, None, "cancel", id="job-0000000000aa", mode="abort")
    assert res.status == "refused", res
    assert "aurora-small" in (res.notice or "") and "polaris-small" in (res.notice or ""), res.notice
    assert wb.sched.job(other)["state"] == "RUNNING" and wb.sched.calls("qdel") == []


# ---- 6. (S1, M3) one "started" message through the exchange ---------------------------------------------------------------

def _login_out(monkeypatch) -> None:
    """The swarm endpoint's login shape cannot be reached (a login node's reboot, the endpoint offline). `_login_run`
    is swarm_sched's, and swarm_nodes imports it (`_discover`): it is patched in both."""
    from hpc_bridge import swarm_nodes, swarm_sched

    async def offline(app, cmd, row=None):
        raise RuntimeError("endpoint offline")

    for mod in (swarm_sched, swarm_nodes):
        monkeypatch.setattr(mod, "_login_run", offline)


async def _twenty_minutes(w, app, sid) -> list:
    from hpc_bridge import swarm_nodes

    for _ in range(20):                                                       # the owner's looks, a minute apart
        w.clock.advance(60)
        w.exchange.tick()
        await swarm_nodes.tick(app)
        await _as(app, COORD, "status", id=sid)                               # the coordinator active (no D14 drain)
    return [c for c in w.exchange.calls if c[1] == "renew"]


@pytest.mark.slow
async def test_a_login_outage_from_before_the_start_never_lets_the_dead_man_end_the_job(tmp_path, monkeypatch):
    from tests.swarm_world import HOSTS

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g, agents=2, dead_man_minutes=15)).swarm.swarm_id
    _login_out(monkeypatch)
    w.exchange.start(w, hosts=HOSTS[:2])                                      # PBS starts it; the exchange works
    renews = await _twenty_minutes(w, w.app, sid)
    assert renews and not [n for n in w.exchange.nodes.values() if n.winding or n.stopped], renews
    assert swarm_job(w)["state"] == "RUNNING"


@pytest.mark.slow
async def test_a_new_process_hears_the_started_messages_its_dead_predecessor_never_read(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes
    from tests.swarm_world import HOSTS, new_server

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g, agents=2, dead_man_minutes=15)).swarm.swarm_id   # server A submits, then dies
    w.clock.advance(swarm_nodes.STALE_S + 1)
    w2 = new_server(w)                                                         # server B: a restart
    _login_out(monkeypatch)
    w.exchange.start(w, hosts=HOSTS[:2])                                      # the job starts while A is gone
    renews = await _twenty_minutes(w, w2.app, sid)
    assert renews and not [n for n in w.exchange.nodes.values() if n.winding or n.stopped], renews


# what 0.1.28's counterpart.py requires (its parse_args): a newer job.sh must still pass them all — the file is shared
# per facility home, and an earlier build's collect rewrites it while this build's job is queued
REQUIRED_0128 = ("--swarm", "--job", "--node", "--dir", "--dead-man-s", "--deadline", "--mailbox", "--native")


@pytest.mark.slow
async def test_the_job_script_and_the_counterpart_work_with_an_earlier_build_both_ways(tmp_path, monkeypatch):
    import re
    import shlex
    import uuid
    from pathlib import Path

    from hpc_bridge import counterpart

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await _open(w, g, agents=2)
    text = Path(swarm_job(w)["script_path"]).read_text()
    cmd = re.search(r'^__hpcb_cmd="(.*)"$', text, re.M).group(1)
    argv = [*shlex.split(cmd), "--node", "1"]
    assert all(a in argv for a in REQUIRED_0128), argv                         # an earlier counterpart can start
    box = argv[argv.index("--mailbox") + 1]
    assert str(uuid.UUID(box)) == box                                         # a real mailbox, never a placeholder
    old = ["--swarm", "swm-0123456789ab", "--job", "job-0123456789ab", "--node", "1", "--dir", "/x", "--dead-man-s",
           "3600", "--deadline", "1796260000", "--mailbox", str(uuid.uuid4()), "--native", "1001.pbsserver"]
    assert counterpart.parse_args(old)["mailbox"] == old[13]                   # and this one starts an earlier job


# ---- 7. (M1) a re-ask through a new endpoint is a new swarm -------------------------------------------------------------

@pytest.mark.slow
async def test_the_same_request_through_a_new_endpoint_on_the_same_facility_is_a_new_swarm(tmp_path, monkeypatch):
    from tests.test_swarm_phase2 import _user_confirms
    from tests.test_swarm_phase3 import SHARED

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    first = await _as(w.app, COORD, "open_swarm", **SHARED)
    assert (await _as(w.app, COORD, "open_swarm", **SHARED)).swarm.swarm_id == first.swarm.swarm_id   # same: same
    w.app.state.endpoint_id = EID_B                                           # the endpoint stood up again
    again = await _as(w.app, COORD, "open_swarm", **SHARED)
    assert again.swarm.swarm_id != first.swarm.swarm_id, again
    assert _user_confirms(g, again.swarm.swarm_id).ok
    out = await _as(w.app, COORD, "open_swarm", swarm_id=again.swarm.swarm_id)
    assert out.phase == "open", out


# ---- 8. (M2) a submit through a substitution or a function --------------------------------------------------------------

@pytest.mark.slow
async def test_a_node_refuses_a_submit_through_a_substitution_or_a_function(tmp_path, monkeypatch):
    from tests.test_swarm_phase2 import W1
    from tests.test_swarm_phase3 import _assign, _on, _running

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch, agents=1)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    # (round 3: by command position only — a command named by a substitution or a variable, `$(which qsub) j.sh`,
    # is known only when it runs; tests/test_swarm_review_s7_r3.py pins that it is not seen, and the docs say so)
    for cmd in ("echo \"$(qsub j.sh)\"", "id=`sbatch --parsable a.sh`", "f() { qsub j.sh; }; f",
                "function g { sbatch a.sh; }; g"):
        out = await _on(w, W1, h, cmd)
        assert out.phase == "refused" and out.reason == "node_submit", (cmd, out)
    for cmd in ("grep -c sbatch $(ls *.log 2>/dev/null) || true", "f() { grep -c qsub log || true; }; f",
                'echo "$(date)"; echo qsub'):
        out = await _on(w, W1, h, cmd)
        assert out.phase == "complete", (cmd, out)


# ---- 9. (M6) the confirm and the submit agree on the exchange -------------------------------------------------------------

async def test_the_confirm_command_carries_the_servers_exchange_settings(tmp_path, monkeypatch):
    import os
    import shlex

    from hpc_bridge import confirm, exchange
    from tests.test_swarm_phase3 import SHARED

    url, scope = "https://exchange.lab.invalid/v1", "https://auth.globus.org/scopes/0f0f0f0f-aaaa/lab_exchange"
    monkeypatch.setenv("HPC_BRIDGE_EXCHANGE_URL", url)                       # the server's environment
    monkeypatch.setenv("HPC_BRIDGE_EXCHANGE_SCOPE", scope)
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    ask = await _as(w.app, COORD, "open_swarm", **SHARED)
    argv = shlex.split(ask.confirm_command)[2:] if " -m " not in ask.confirm_command else \
        shlex.split(ask.confirm_command)[3:]
    assert ["--exchange-url", url] == argv[argv.index("--exchange-url"):][:2], argv
    assert ["--exchange-scope", scope] == argv[argv.index("--exchange-scope"):][:2], argv
    monkeypatch.setenv("HPC_BRIDGE_EXCHANGE_URL", "")                        # the user's terminal: none of it
    monkeypatch.setenv("HPC_BRIDGE_EXCHANGE_SCOPE", "")
    seen: list = []
    real = g.sign_in()

    def sign_in(**kw):
        seen.append(exchange.exchange_scope())
        return real(**kw)

    monkeypatch.setattr(confirm, "sign_in", sign_in)
    monkeypatch.setattr("builtins.input", lambda q="": "yes")
    assert confirm.main(argv) == 0
    assert seen == [(scope.rstrip("/").split("/")[-2], scope)], seen        # the scope the submit will use
    assert os.environ["HPC_BRIDGE_EXCHANGE_URL"] == url


# ---- 10. coverage --------------------------------------------------------------------------------------------------------

@pytest.mark.slow
async def test_status_bills_a_job_listed_ended_with_no_used_walltime_its_start_to_end(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes
    from tests.test_swarm_phase3 import _running

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch, agents=2)
    sid, nodes = out.swarm.swarm_id, out.terms.nodes_per_job
    w.clock.advance(3600)
    w.exchange.dead.update(w.exchange.nodes)
    w.sched.set(str(swarm_job(w)["id"]), state="FAILED", end_time=w.clock.t, no_used=True)   # e.g. force-deleted
    await swarm_nodes.tick(w.app)
    st = await _as(w.app, COORD, "status", id=sid)
    assert st.swarm.state == "closed", st.swarm
    assert st.swarm.billed_node_hours == pytest.approx(nodes * 1.0, abs=0.01), st.swarm   # its stime→obittime


async def test_on_a_network_filesystem_with_a_ledger_already_there_the_stop_still_answers(tmp_path, monkeypatch):
    from hpc_bridge import ledger, server, swarm_sched

    w = pbs_world(tmp_path)
    ledger.Ledger.open().close()                                              # written while on a local disk
    w.app.ledger = None
    monkeypatch.setattr(ledger, "fs_type", lambda p: "nfs")                  # the state dir is NFS now
    assert swarm_sched.live(w.app) == [] and w.app.ledger is None             # the refusal branch: no swarm
    st = await server._stop_endpoint(w.app)
    assert st.status in ("down", "draining"), st


@pytest.mark.slow
async def test_jobs_modes_tick_reads_the_facilitys_other_jobs_and_leaves_the_swarms(tmp_path, monkeypatch):
    from hpc_bridge import batch, jobs
    from hpc_bridge.ledger import Ledger
    from tests.test_swarm_phase3 import _running

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch, agents=2)).swarm.swarm_id
    led = Ledger.open()
    other = w.sched.add_job(name="hpcb-job-0000000000bb", state="RUNNING", nodes=1, start_time=w.clock.t)
    led.add_envelope("env-0000000000bb", facility="aurora-small", account=None, unit="node-hours", cap=4.0,
                     deadline=time.time() + 3600, approved_by="s", owner=batch.owner_of(w.app))
    led.reserve_job("env-0000000000bb", "job-0000000000bb", session="s", worst_case=1.0, native_id=f"{other}.pbsserver",
                    state="running", ignore_owner=True)
    t = await jobs.tick(w.app)
    assert t.ok and "job-0000000000bb" in t.readings, (t.ok, t.error, list(t.readings))   # it does read…
    assert led.swarm(sid)["job_id"] not in t.readings                         # …and leaves the swarm's job alone
