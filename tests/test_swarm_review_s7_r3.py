"""Swarm review, slice 7, round 3: the adversarial review of round 2, each probe as a test that failed first.

1. (S1, the blocker) A counterpart's "started" message is read once: the read consumes it. What is read is kept at
   once, on its node's row (`said`: unconfirmed), and confirmed on each later look until that counterpart answers
   that it is this node of this swarm, or answers that it is not. A lost confirm answer, a read cut short by its
   timeout, or a restart never loses it: with the login shape out, renewals still begin.
2. (B1 × S1) A swarm heard only through the exchange (the login shape out: no listing) billed 0 while it ran. A
   confirmed counterpart proves its job started: the start is the earliest word of it — the counterpart's own start
   (it reports when it came up), until the scheduler's earlier stime is read; a later stime (a rerun) never moves it.
3. (M2) A node refuses a scheduler submit by its command position — run_shell's own lexer, which reads command
   substitutions, here with the bodies of the functions a command defines too — never by a submit command's name
   anywhere in it (a regex refused `echo "$(grep -c qsub log)"`, and missed a function whose body held a `${…}`).
   A command named by a variable (`$X a.sh`) is not seen; the refusal and the docs say what is read.
4. (M2) The refusal says what the command runs, never that a read "would bill".
5. (S4) Jobs mode's cancel knows another facility's job by the endpoint its envelope was made through, then by its
   facility's name: the same endpoint connected under another name is the same scheduler. An envelope's drain sends
   nothing to a scheduler (it admits nothing more), so it is allowed from anywhere.
6. A swarm's mailbox on the exchange is terminated when the swarm closes — at once when its submit is refused, else by
   the loop for an hour after the close — bounded and best-effort; one left is named in the swarm's status. A submit
   undone mid-collect keeps its one mailbox for the next collect (it made another each time).
7. (verified, no change) A swarm's job is never requeued: `-r n` / `--no-requeue` is in the request the user confirms
   and in the job script's directives — the walltime cap on the live bill rests on it; a later stime never moves the
   bill's start (item 2).
8. The fake's `deaf` read kept the messages, but the real read has a transport of its own and takes them while
   hpc-bridge's listener is dead (pinned against Academy's server in tests/test_exchange_cut.py); now the fake does
   too. Then every confirm fails, and the client was rebuilt only once an ADOPTED node went unheard: never, here, so
   the dead-man ended a job a rebuild would have saved. A job that has run past a grace with nothing confirmed (its
   start read, or a "started" message kept) gets the client rebuilt once too.
9. (M6) The `hpc-bridge confirm` command always names the exchange — the server's URL and scope, or `default` — so
   the terminal's own `HPC_BRIDGE_EXCHANGE_URL`/`_SCOPE` never decides the scope the sign-in asks for.
"""
from __future__ import annotations

import asyncio
import json

import pytest

from tests.swarm_world import HOSTS, FakeExchange, new_server, pbs_world, swarm_job
from tests.test_swarm_phase2 import COORD, _fake_globus
from tests.test_swarm_phase3 import _as, _clocked, _node_env, _open
from tests.test_swarm_phase3 import pytestmark as _phase3_marks
from tests.test_swarm_review_s7_r2 import _login_out, _twenty_minutes

pytestmark = _phase3_marks


def _nodes(sid: str) -> list[dict]:
    from hpc_bridge.ledger import Ledger

    return Ledger.open().swarm_nodes(sid)


def _said(n: dict) -> list[dict]:
    return json.loads(n.get("said") or "[]")


async def _look(w, app=None) -> None:
    from hpc_bridge import swarm_nodes

    w.clock.advance(60)
    w.exchange.tick()
    await swarm_nodes.tick(app or w.app)


# ---- 1. (S1) nothing read is lost ------------------------------------------------------------------------------------

@pytest.mark.slow
async def test_a_started_message_whose_confirm_answer_is_lost_is_kept_and_confirmed_later(tmp_path, monkeypatch):
    from hpc_bridge.ledger import Ledger

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g, agents=2, dead_man_minutes=15)).swarm.swarm_id
    _login_out(monkeypatch)                                      # no job directory, no listing: the mailbox only
    made = w.exchange.start(w, hosts=HOSTS[:2])
    box = Ledger.open().swarm(sid)["mailbox"]
    w.exchange.lose_answer.update(n.id for n in made)            # each one's first answer (its confirm) is lost
    await _look(w)
    assert w.exchange.boxes[box] == []                           # read: gone from the exchange…
    rows = _nodes(sid)
    assert [n.get("counterpart") for n in rows] == [None, None]
    assert sorted(s["counterpart"] for n in rows for s in _said(n)) == sorted(n.id for n in made)   # …kept here
    renews = await _twenty_minutes(w, w.app, sid)
    assert renews, "no lease renewed: the dead-man would end a healthy job"
    assert sorted(n["counterpart"] for n in _nodes(sid)) == sorted(n.id for n in made)
    assert all(not _said(n) for n in _nodes(sid))                # confirmed: nothing left unconfirmed
    assert swarm_job(w)["state"] == "RUNNING"


@pytest.mark.slow
async def test_a_read_cut_short_by_its_timeout_keeps_what_it_had_read(tmp_path, monkeypatch):
    from hpc_bridge import swarm_sched

    async def one_then_hang(self, mailbox, keep):              # one message read, then the stream stalls
        if self.boxes.get(mailbox):
            keep(self.boxes[mailbox].pop(0))
        await asyncio.sleep(60)

    monkeypatch.setattr(FakeExchange, "read_started", one_then_hang)
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)                                     # CALL_TIMEOUT_S 0.5: the read is cut short
    _node_env(w, monkeypatch)
    sid = (await _open(w, g, agents=2, dead_man_minutes=15)).swarm.swarm_id
    _login_out(monkeypatch)
    made = w.exchange.start(w, hosts=HOSTS[:2])
    for _ in range(2):
        await _look(w)
    assert swarm_sched.CALL_TIMEOUT_S == 0.5
    assert sorted(n["counterpart"] for n in _nodes(sid)) == sorted(n.id for n in made)


@pytest.mark.slow
async def test_a_restarted_server_confirms_what_the_last_one_read(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes
    from hpc_bridge.ledger import Ledger

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g, agents=2, dead_man_minutes=15)).swarm.swarm_id
    _login_out(monkeypatch)
    made = w.exchange.start(w, hosts=HOSTS[:2])
    box = Ledger.open().swarm(sid)["mailbox"]
    w.exchange.lose_answer.update(n.id for n in made)
    await _look(w)                                               # read and kept; the confirms lost
    assert w.exchange.boxes[box] == [] and all(n.get("counterpart") is None for n in _nodes(sid))
    w2 = new_server(w)                                           # the first server's process is gone
    w.clock.advance(swarm_nodes.STALE_S + 1)
    await _look(w2, w2.app)
    assert sorted(n["counterpart"] for n in _nodes(sid)) == sorted(n.id for n in made)


@pytest.mark.slow
async def test_a_candidate_its_counterpart_disowns_is_dropped_and_the_real_one_taken(tmp_path, monkeypatch):
    from hpc_bridge.ledger import Ledger

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g, agents=2, dead_man_minutes=15)).swarm.swarm_id
    _login_out(monkeypatch)
    w.exchange.start(w, hosts=HOSTS[:2])
    n0, n1 = w.exchange.by_node(0), w.exchange.by_node(1)
    box = Ledger.open().swarm(sid)["mailbox"]
    w.exchange.boxes[box].insert(0, {**n1.started(), "node": 0})   # a message naming node 1's counterpart for node 0
    await _look(w)
    rows = _nodes(sid)
    assert [n["counterpart"] for n in rows] == [n0.id, n1.id]
    assert all(not _said(n) for n in rows)


# ---- 2. (B1 × S1) a swarm heard only through the exchange bills from its start ------------------------------------------

@pytest.mark.slow
async def test_a_swarm_heard_only_through_the_exchange_bills_from_its_counterparts_start(tmp_path, monkeypatch):
    from hpc_bridge.ledger import Ledger

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g, agents=4, walltime="02:00:00", dead_man_minutes=15)).swarm.swarm_id
    _login_out(monkeypatch)                                      # never a listing: no start time from the scheduler
    up = w.clock.t
    w.exchange.start(w, hosts=HOSTS[:4])
    await _look(w)
    first = await _as(w.app, COORD, "status", id=sid)
    assert Ledger.open().swarm(sid)["started_at"] == up          # the counterparts' own start, not the adoption's
    assert first.swarm.billed_node_hours > 0, first.notice       # never 0 with a node adopted
    for _ in range(89):                                          # 90 min of looks, the coordinator active
        await _look(w)
        st = await _as(w.app, COORD, "status", id=sid)
    assert swarm_job(w)["state"] == "RUNNING"
    assert st.swarm.billed_node_hours >= 4 * 1.5 - 0.01, st.swarm.billed_node_hours


@pytest.mark.slow
async def test_the_schedulers_earlier_start_replaces_the_counterparts_and_a_later_one_never_does(tmp_path,
                                                                                                  monkeypatch):
    from hpc_bridge import swarm_nodes, swarm_sched
    from hpc_bridge.ledger import Ledger

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g, agents=2, dead_man_minutes=15)).swarm.swarm_id
    real = swarm_sched._login_run
    _login_out(monkeypatch)
    up = w.clock.t
    w.exchange.start(w, hosts=HOSTS[:2])
    await _look(w)
    assert Ledger.open().swarm(sid)["started_at"] == up
    jid, early = str(swarm_job(w)["id"]), float(int(up) - 300)  # (qstat prints whole seconds)
    w.sched.set(jid, start_time=early)                           # PBS's stime: before the counterparts came up
    for mod in (swarm_sched, swarm_nodes):                       # the login node is back
        monkeypatch.setattr(mod, "_login_run", real)
    await _look(w)
    assert Ledger.open().swarm(sid)["started_at"] == early
    w.sched.set(jid, start_time=w.clock.t)                       # a rerun's start (`-r n` rules one out): later
    await _look(w)
    assert Ledger.open().swarm(sid)["started_at"] == early       # the bill never counts from the later one


# ---- 3, 4. (M2) a submit by its command position, never a mention -------------------------------------------------------

READS = [   # a submit command's name that is no command here: these run
    'echo "$(grep -c qsub log)"',
    'n=$(grep -c "salloc: Granted" slurm-*.out); echo $n',
    'ls -l $(find . -name "qsub*.log")',
    'du -sh $(ls -d ~/logs/qsub/)',
    'tail -n 5 $(ls -t logs/sbatch/*.out | head -1)',
    'echo "$(module show slurm 2>&1 | grep sbatch)"',
    'X=$(type -t qsub); echo "qsub is a $X"',
    'f() { grep -c qsub log; }; f',
    'report() { echo "${HOSTNAME}"; grep qsub log; }; report',
    'awk \'function f() { print "sbatch" } BEGIN { f() }\'',
    'echo "main() { qsub x; }" > notes.txt',
    'grep -n "sbatch" $(ls *.py)',
    'for f in $(ls jobs/); do echo $f; done',
    'command -v sbatch || echo none',
    'qsub --version; sbatch --help',
]
SUBMITS = [   # a submit command in command position — in a function's body, a substitution, a loop: refused
    'run() { cd ${DIR}; qsub job.sh; }; run',
    'go() { local d=${1:-.}; sbatch "$d/a.sh"; }; go',
    'f() {\n  for i in {1..3}; do sbatch a.sh; done\n}; f',
    'function g { sbatch a.sh; }; g',
    'echo "$(qsub j.sh)"',
    'id=`sbatch --parsable a.sh`',
    'if qsub j.sh; then echo ok; fi',
    'nohup nice -n 5 /opt/pbs/bin/qsub j.sh &',
    'xargs -n 1 sbatch < list.txt',
    '( cd x && salloc -N 1 )',
    'env A=1 qsub j.sh',
    'bash -lc "module load pbs; qsub j.sh"',
]


@pytest.mark.parametrize("cmd", READS)
def test_a_node_command_that_only_names_a_submit_command_runs(cmd):
    from hpc_bridge.swarm_nodes import _node_submit

    assert _node_submit(cmd) is None, cmd


@pytest.mark.parametrize("cmd", SUBMITS)
def test_a_node_command_with_a_submit_in_command_position_is_refused(cmd):
    from hpc_bridge.swarm_nodes import _node_submit

    assert _node_submit(cmd) is not None, cmd


def test_a_submit_named_by_a_variable_is_not_seen_and_the_docs_say_so():
    from hpc_bridge import swarm_nodes

    for cmd in ('X=$(command -v sbatch); $X a.sh', '$(which qsub) j.sh'):   # its command word is known only when it runs
        assert swarm_nodes._node_submit(cmd) is None, cmd
    doc = " ".join((swarm_nodes._node_submit.__doc__ or "").split())
    assert "named by a variable" in doc and "command position" in doc, doc


@pytest.mark.slow
async def test_a_function_with_a_parameter_expansion_never_submits_from_the_node(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes
    from tests.test_swarm_phase2 import W1
    from tests.test_swarm_phase3 import _assign, _on, _running

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch, agents=1)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    (tmp_path / "j.sh").write_text("#!/bin/bash\n#PBS -l walltime=00:10:00\ntrue\n")
    before = len(w.sched.calls("qsub"))
    out = await _on(w, W1, h, f'run() {{ cd ${{TMPDIR:-{tmp_path}}}; qsub {tmp_path}/j.sh; }}; run')
    assert out.phase == "refused" and out.reason == "node_submit", out
    assert w.sched.calls("qsub")[before:] == []
    assert "would bill" not in (out.notice or "") and "qsub" in (out.notice or ""), out.notice
    # waited for until it ends (a ceiling, never its pace): it had not answered inside the tests' 1 s wait on a loaded
    # machine (2026-12-08)
    monkeypatch.setattr(swarm_nodes, "NODE_WAIT_S", 60.0)
    read = await _on(w, W1, h, 'echo "$(grep -c qsub /dev/null)"')
    assert read.phase == "complete", read


# ---- 5. (S4) another facility's job: known by its endpoint, and a drain sends nothing ----------------------------------

def _envelope_with_a_running_job(w, *, facility: str, endpoint_id: str, hexid: str) -> str:
    import time

    from hpc_bridge import batch
    from hpc_bridge.ledger import Ledger

    led = w.app.ledger or Ledger.open()
    w.app.ledger = led
    led.add_envelope(f"env-{hexid}", facility=facility, account=None, unit="node-hours", cap=4.0,
                     deadline=time.time() + 3600, approved_by="s", owner=batch.owner_of(w.app), endpoint_id=endpoint_id)
    native = w.sched.add_job(name=f"hpcb-job-{hexid}", state="RUNNING", nodes=1, start_time=w.clock.t)
    led.reserve_job(f"env-{hexid}", f"job-{hexid}", session="s", worst_case=1.0, native_id=f"{native}.pbsserver",
                    state="running", ignore_owner=True)
    return str(native)


async def test_a_cancel_through_the_same_endpoint_under_another_name_is_not_refused(tmp_path, monkeypatch):
    w = pbs_world(tmp_path)
    native = _envelope_with_a_running_job(w, facility="aurora-small", endpoint_id=w.app.state.endpoint_id,
                                          hexid="0000000000aa")
    w.app.machine = "aurora"                                     # the same endpoint, connected under an alias
    res = await _as(w.app, None, "cancel", id="job-0000000000aa", mode="abort")
    assert res.status != "refused", res.notice
    assert any(native in " ".join(c) for c in w.sched.calls("qdel")), w.sched.calls("qdel")


async def test_another_endpoints_job_is_refused_and_its_envelopes_drain_sends_nothing(tmp_path, monkeypatch):
    from hpc_bridge.ledger import Ledger

    w = pbs_world(tmp_path)
    _envelope_with_a_running_job(w, facility="polaris", endpoint_id="0be1f2a3-0000-4000-8000-000000000001",
                                 hexid="0000000000bb")
    for ident, mode in (("job-0000000000bb", "drain"), ("job-0000000000bb", "abort"), ("env-0000000000bb", "abort")):
        res = await _as(w.app, None, "cancel", id=ident, mode=mode)
        assert res.status == "refused" and "polaris" in (res.notice or ""), (ident, mode, res)
    res = await _as(w.app, None, "cancel", id="env-0000000000bb", mode="drain")   # admits nothing more: no qdel
    assert res.status != "refused", res.notice
    assert w.sched.calls("qdel") == []
    assert Ledger.open().envelope("env-0000000000bb")["state"] == "draining"


# ---- 6. the swarm's mailbox ends with the swarm -------------------------------------------------------------------------

@pytest.mark.slow
async def test_a_refused_submit_removes_the_mailbox_it_made(tmp_path, monkeypatch):
    from hpc_bridge.ledger import Ledger
    from tests.test_swarm_phase3 import _ask, _user_confirms

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    ask = await _ask(w)
    assert _user_confirms(g, ask.swarm.swarm_id).ok
    w.sched.knob(refuse=True)                                    # the scheduler refuses the swarm's qsub
    out = await _as(w.app, COORD, "open_swarm", swarm_id=ask.swarm.swarm_id)
    assert out.reason == "submit_failed", out
    assert w.exchange.boxes == {} and len(w.exchange.ended) == 1, (w.exchange.boxes, w.exchange.ended)
    assert Ledger.open().swarm(ask.swarm.swarm_id)["mailbox"] is None


@pytest.mark.slow
async def test_a_closed_swarms_mailbox_is_removed_and_one_that_cannot_be_is_named(tmp_path, monkeypatch):
    from hpc_bridge import swarm_sched
    from hpc_bridge.ledger import Ledger
    from tests.test_swarm_phase3 import _running

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch, agents=2)).swarm.swarm_id
    box = Ledger.open().swarm(sid)["mailbox"]
    w.exchange.end_fails = "exchange unreachable"                # the first tries fail
    await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    for _ in range(3):
        await _look(w)
    assert Ledger.open().swarm(sid)["state"] == "closed"
    assert swarm_sched._sweeping(w.app)                          # the loop goes on to try again
    st = await _as(w.app, COORD, "status", id=sid)
    assert box in (st.notice or "") and "mailbox" in (st.notice or ""), st.notice   # named while it is left
    w.exchange.end_fails = None
    await _look(w)
    assert Ledger.open().swarm(sid)["mailbox"] is None and w.exchange.ended == [box]


@pytest.mark.slow
async def test_a_submit_moved_elsewhere_mid_collect_keeps_its_one_mailbox(tmp_path, monkeypatch):
    from hpc_bridge import swarm as swarm_mod
    from hpc_bridge.ledger import Ledger
    from tests.test_swarm_phase3 import _ask, _user_confirms

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    ask = await _ask(w)
    sid = ask.swarm.swarm_id
    assert _user_confirms(g, sid).ok
    real, looks = swarm_mod._bound_elsewhere, []

    def once_moved(app, row, t):                                 # the check right before the qsub finds a rebind
        looks.append(1)
        return "bound elsewhere for a moment" if len(looks) == 3 else real(app, row, t)

    monkeypatch.setattr(swarm_mod, "_bound_elsewhere", once_moved)
    first = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert first.phase != "open" and len(looks) == 3, (first, looks)
    box = Ledger.open().swarm(sid)["mailbox"]
    assert box and list(w.exchange.boxes) == [box]
    again = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert again.phase == "open", again
    assert list(w.exchange.boxes) == [box] and Ledger.open().swarm(sid)["mailbox"] == box


# ---- 7. never requeued: in the request the user confirms AND in the script's directives ----------------------------------

@pytest.mark.slow
async def test_the_confirmed_request_and_the_job_script_both_say_never_requeue(tmp_path, monkeypatch):
    from pathlib import Path

    from hpc_bridge import swarm, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    out = await _open(w, g, agents=2)
    assert "-r n" in out.terms.request, out.terms.request                       # what the user confirmed
    script = Path(swarm_job(w)["script_path"]).read_text()
    assert "#PBS -r n" in script.splitlines(), script                           # what PBS reads
    req = swarm._request_line("slurm", 2, "01:00:00", "debug", "lab")
    assert "--no-requeue" in req.split() and "#SBATCH --no-requeue" in swarm_sched._directives("slurm", req)


# ---- 8. a listener deaf before anything is adopted: rebuilt; and the fake reads as the real one does ---------------------

async def test_the_fakes_read_takes_the_messages_even_while_hpc_bridges_listener_is_deaf():
    from tests.swarm_world import FakeClock

    ex = FakeExchange(FakeClock())
    box = ex.new_mailbox()
    ex.boxes[box].append({"kind": "started", "node": 0})
    ex.deaf = True               # the real read has a transport of its own (tests/test_exchange_cut.py pins it)
    got: list = []
    await ex.read_started(box, got.append)
    assert got == [{"kind": "started", "node": 0}] and ex.boxes[box] == []


@pytest.mark.slow
async def test_a_listener_deaf_from_before_the_start_is_rebuilt_and_its_job_lives(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g, agents=2, dead_man_minutes=15)).swarm.swarm_id
    w.exchange.deaf = True                                       # hpc-bridge's listener died before the job started…
    w.exchange.heals_on_reconnect = True                         # …and one rebuild of its client heals it
    made = w.exchange.start(w, hosts=HOSTS[:2])
    for _ in range(25):
        await _look(w)
        await _as(w.app, COORD, "status", id=sid)
    assert w.exchange.reconnects == 1, w.exchange.reconnects
    assert sorted(n["counterpart"] for n in _nodes(sid)) == sorted(n.id for n in made)
    assert swarm_job(w)["state"] == "RUNNING"


# ---- 9. the confirm command always names the exchange ------------------------------------------------------------------

async def test_the_confirm_command_says_default_and_the_terminals_own_exchange_never_wins(tmp_path, monkeypatch):
    import shlex

    from hpc_bridge import confirm, exchange
    from tests.test_swarm_phase3 import SHARED

    monkeypatch.delenv("HPC_BRIDGE_EXCHANGE_URL", raising=False)    # the server: the hosted exchange, nothing set
    monkeypatch.delenv("HPC_BRIDGE_EXCHANGE_SCOPE", raising=False)
    hosted = exchange.exchange_scope()
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    ask = await _as(w.app, COORD, "open_swarm", **SHARED)
    words = shlex.split(ask.confirm_command)
    argv = words[words.index(ask.swarm.swarm_id):]
    assert argv[argv.index("--exchange-url") + 1] == "default", argv
    assert argv[argv.index("--exchange-scope") + 1] == "default", argv
    monkeypatch.setenv("HPC_BRIDGE_EXCHANGE_URL", "https://exchange.lab.invalid/v1")   # the user's terminal's own
    monkeypatch.setenv("HPC_BRIDGE_EXCHANGE_SCOPE", "https://auth.globus.org/scopes/0f0f0f0f-aaaa/lab_exchange")
    seen: list = []
    real = g.sign_in()

    def sign_in(**kw):
        seen.append(exchange.exchange_scope())
        return real(**kw)

    monkeypatch.setattr(confirm, "sign_in", sign_in)
    monkeypatch.setattr("builtins.input", lambda q="": "yes")
    assert confirm.main(argv) == 0
    assert seen == [hosted], seen                                     # the scope the submit uses, not the terminal's
