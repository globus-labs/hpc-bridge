"""Stewards in a facility endpoint's blocks (vault `Planned/Stewards.md`; `Modules/stewards.md`), below the server's
own path (which tests/test_stewards_mep.py holds): the worker_init snippet and the batch shell it runs in, whom an
`end()` goes to, and a facility pool's blocks, reads and end (`mep_pool.MepPool`).

What is pinned (the design's §1, §7, §9 and the step's must-holds):
- the worker_init snippet: the facility templates' rules (A9's `snippet_problems`, ported here), `snippet; <own>`, no
  value from outside ever in it;
- the batch shell under bash, shaped as parsl's submit script: a SIGTERM to every process of the step (Slurm's cancel
  with proctrack/cgroup) lets the steward's `ending` out before the step's leftovers are killed, bounded by
  BLOCK_WAIT_S, with no wait on a normal end or for a steward that never registered (live on Anvil, 2026-12-14);
- `end()` goes to a record's current steward only, within its budget, and a silent one costs a stop nothing;
- a facility pool never makes a campaign `down` on silence or on `ending` alone; its `end()` waits for the drain;
- A3 as a unit property: the steward is no worker and no task (the wire differs in worker_init only).

Nothing reaches a network, Globus or a real scheduler: the exchange is tests/swarm_world.py's FakeExchange.
"""
from __future__ import annotations

import asyncio
import json
import os
import shutil
import signal
import subprocess
import time
import uuid
from pathlib import Path

import pytest

from hpc_bridge import (
    backends,
    ledger_session,
    login,
    mep_pool,
    node_install,
    stewards,
    work_queue,
)
from hpc_bridge.context import AppCtx
from hpc_bridge.core import Core
from hpc_bridge.ledger import EnvelopeError, Ledger
from hpc_bridge.profile import Profile
from tests.fakes import FakeFacility
from tests.support import node_home
from tests.support.facility_pool import _open, _opened, facility_world
from tests.swarm_world import FakeClock, FakeExchange, FakeSteward

BASH = shutil.which("bash")
MAILBOX = "0b5c3b8e-6a3e-4c55-9d0e-2f6d9a1c7e11"
EID = "0b5c3b8e-0000-4000-8000-000000000001"   # the endpoint of a block's record
TOKEN = "xchg-access-token-for-the-tests-0123456789abcdef"   # never in a config, a script or an answer


# ---- A9's checker, ported (spikes/steward/tier2/a9.py `snippet_problems`) ---------------------------------------------

def snippet_problems(s: str) -> list[str]:
    """What would break this worker_init on a facility's template. A facility endpoint json.dumps()es a user string,
    and a template may write `worker_init: {{ worker_init[1:-1] }}; <the facility's init>` as a YAML PLAIN scalar, so
    the snippet must be the same after JSON escaping (no `"`, `\\`, control or non-ASCII characters) and a valid plain
    scalar in the middle of a line (no `: `, no ` #`, no leading indicator); braces are kept out for Jinja's sake. And
    it must end with `& :`, so the `; ` that follows parses (A4)."""
    bad = []
    if json.dumps(s)[1:-1] != s:
        bad.append("changes under JSON escaping")
    if not s.isascii() or any(not c.isprintable() for c in s):
        bad.append("non-ASCII or control characters")
    for tok, why in (("'", "single quote"), ("{", "brace"), ("}", "brace"), ("#", "hash"), (": ", "colon-space"),
                     ("`", "backtick"), ("\\", "backslash")):
        if tok in s:
            bad.append(f"contains {why} {tok!r}")
    if s[:1] in "-?:,[]{}#&*!|>'\"%@` ":
        bad.append("starts with a YAML indicator")
    if not s.endswith("& :"):
        bad.append("does not end with '& :'")
    return bad


def test_the_ported_checker_still_catches_what_a9_caught():
    assert snippet_problems('a "b" & :') and snippet_problems("a: b & :") and snippet_problems("{x} & :")
    assert snippet_problems("cmd &") == ["does not end with '& :'"]
    assert snippet_problems("- cmd & :") == ["starts with a YAML indicator"]


# ---- the snippet --------------------------------------------------------------------------------------------------

def test_the_snippet_survives_its_concatenation_and_parses_under_bash():
    if BASH is None:
        pytest.skip("needs bash")
    s = stewards.snippet(MAILBOX, "camp-0123456789ab", 7200, proxy="http://proxy.example.invalid:3128")
    for own in ("module load x && source /home/u/gce/bin/activate", "true", ""):
        text = f"{s}; {own}" if own else s
        assert subprocess.run([BASH, "-n", "-c", text], capture_output=True).returncode == 0, text


@pytest.mark.parametrize("bad", [dict(mailbox="not-a-uuid"), dict(record="blk 7"), dict(record="x;rm -rf ~"),
                                 dict(record="$(id)"), dict(record=""), dict(walltime_s=0), dict(proxy="x y")])
def test_a_bad_value_never_becomes_text(bad):
    kw = dict(mailbox=MAILBOX, record="blk-7", walltime_s=60, proxy=None) | bad
    with pytest.raises(ValueError):
        stewards.snippet(**kw)


# ---- the snippet in a config ------------------------------------------------------------------------------------------

@pytest.mark.parametrize("odd", [{"mailbox": "nope", "record": "blk-7"}, {"mailbox": MAILBOX, "record": "a b"}, "text",
                                 ["x"], None])
def test_a_value_that_is_no_steward_key_adds_nothing_to_a_config(tmp_path, odd):
    wire = {"walltime": "00:30:00", "worker_init": "module load y"}
    fac = facility_world(tmp_path).app.facility
    assert stewards.into_facility_wire(fac, dict(wire), stewards.key_of(MAILBOX, "blk-7"), walltime=None) != wire
    assert stewards.into_facility_wire(fac, dict(wire), odd, walltime=None) == wire   # dropped: no text from outside


# ---- the parsl batch shell under bash ------------------------------------------------------------------------------

# parsl's submit script, its shape as parsl 2026.10.26 writes it (the reviewer read it from a local venv; the test venv
# has no parsl, so the shape is encoded here): the provider's template — the directives, `${worker_init}`, `export
# JOBNAME`, then `${user_script}`, with no `exit $?` after it — and the launcher's user script (SingleNodeLauncher's
# shape: `set -e`, each worker started in the background, then a `wait` for each, then its own exit).
_PARSL_SCRIPT = """#!/bin/bash
#SBATCH --job-name=parsl.test.block-0
#SBATCH --nodes=1
#SBATCH --time=00:30:00

{worker_init}

export JOBNAME="parsl.test.block-0"

set -e
export CORES=$(getconf _NPROCESSORS_ONLN)
WORKERCOUNT=1
FAILONANY=0
PIDS=""

CMD() {{
"{worker}"
}}
for COUNT in $(seq 1 1 $WORKERCOUNT); do
    CMD $COUNT &
    PIDS="$PIDS $!"
done

ALLFAILED=1
ANYFAILED=0
for PID in $PIDS ; do
    wait $PID
    if [ "$?" != "0" ]; then
        ANYFAILED=1
    else
        ALLFAILED=0
    fi
done

if [ "$FAILONANY" == "1" ]; then
    exit $ANYFAILED
else
    exit $ALLFAILED
fi
"""

# The steward, stood in for: it registers (steward.up), and on SIGTERM takes {send} s to send its `ending` (an `events`
# line), then exits. HPCB_TEST_IGNORE_TERM: it never ends on a SIGTERM. It gives up on its own after 60 s.
_STUB_STEWARD = """#!/bin/bash
d=; for a in "$@"; do [ "$p" = --dir ] && d=$a; p=$a; done
echo $$ > "$d/steward.pid"; echo $PPID > "$d/steward.ppid"
if [ -n "$HPCB_TEST_IGNORE_TERM" ]; then trap '' TERM; else
  trap 'sleep {send}; echo ending >> "$d/events"; exit 0' TERM; fi
[ -n "$HPCB_TEST_NO_REGISTER" ] || touch "$d/steward.up"
for i in $(seq 600); do sleep 0.1; done
"""

# A worker, stood in for: ends on SIGTERM (the default action), or after HPCB_TEST_WORK_S on its own (exit 0).
_STUB_WORKER = """#!/bin/bash
echo $$ > "$HPCB_TEST_DIR/worker.pid"
end=$(( $(date +%s) + ${HPCB_TEST_WORK_S:-60} ))
while [ "$(date +%s)" -lt "$end" ]; do sleep 0.1; done
echo done > "$HPCB_TEST_DIR/worker.done"
"""


class _Block:
    """One block's batch script run under bash: its own process group (the job's processes, for the test), the
    stand-ins above, SLURM_JOB_ID set. `term()` is a SIGTERM with a grace — Slurm's at the walltime or a preemption,
    PBS's qdel or walltime — to every process of the job; `kill_now()` is a plain Slurm scancel, which kills the step's
    processes at once; `reap()` is the scheduler once the batch shell has exited (slurmstepd killing the step's
    leftovers, or the grace's end): SIGKILL to whatever is left."""

    def __init__(self, tmp: Path, *, own: str = "true", send_s: float = 0.5, **env: str) -> None:
        self.tmp = tmp
        home = tmp / "home"
        nh = home / ".hpc-bridge" / "counterpart"
        node_home.program(nh / node_install.NODE_PYTHON, _STUB_STEWARD.replace("{send}", str(send_s)))
        (nh / "counterpart.py").write_text("# the node program\n")
        (nh / stewards.LAID).touch()                                  # the home's lay-down landed: no wait for it
        worker = tmp / "worker.sh"
        worker.write_text(_STUB_WORKER)
        worker.chmod(0o755)
        self.dir = nh / "jobs" / "4242"
        wi = f"{stewards.snippet(MAILBOX, 'blk-7', 1800, proxy=None)}; {own}"
        script = tmp / "parsl.submit"
        script.write_text(_PARSL_SCRIPT.format(worker_init=wi, worker=worker))
        e = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(home), "SLURM_JOB_ID": "4242",
             "HPCB_TEST_DIR": str(tmp), **env}
        self.proc = subprocess.Popen([BASH, str(script)], env=e, start_new_session=True,
                                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def pid(self, name: str, within: float = 10.0) -> int:
        path = self.tmp / name if name == "worker.pid" else self.dir / name
        end = time.monotonic() + within
        while time.monotonic() < end:
            if path.exists() and path.read_text().strip():
                return int(path.read_text())
            time.sleep(0.05)
        raise AssertionError(f"{name} never appeared")

    def term(self) -> None:
        for p in (self.proc.pid, self.pid("worker.pid"), self.pid("steward.pid")):
            try:
                os.kill(p, signal.SIGTERM)
            except ProcessLookupError:
                pass

    def kill_now(self) -> None:
        self.reap()

    def ended_within(self, s: float) -> float:
        t0 = time.monotonic()
        self.proc.wait(timeout=s)
        return time.monotonic() - t0

    def reap(self) -> None:
        try:
            os.killpg(self.proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass

    def events(self) -> str:
        p = self.dir / "events"
        return p.read_text() if p.exists() else ""

    def close(self) -> None:
        self.reap()
        if self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=5)


@pytest.fixture
def block(tmp_path):
    made: list[_Block] = []

    def make(**kw) -> _Block:
        where = tmp_path / f"b{len(made)}"
        where.mkdir()
        made.append(_Block(where, **kw))
        return made[-1]

    yield make
    for b in made:
        b.close()


def _up(b: _Block, within: float = 10.0) -> int:
    """The stand-in steward registered and the worker started; the worker's pid."""
    b.pid("steward.pid")
    end = time.monotonic() + within
    while not (b.dir / "steward.up").exists():
        assert time.monotonic() < end, "the stand-in steward never registered"
        time.sleep(0.05)
    return b.pid("worker.pid")


@pytest.mark.skipif(BASH is None, reason="needs bash")
def test_a_term_with_a_grace_lets_the_steward_send_its_ending_before_the_job_is_reaped(block):
    """The walltime's SIGTERM (or a preemption's, or PBS's qdel): the shell holds it until its launcher has ended,
    waits for the steward's report, then dies of the same signal, as it would with no steward."""
    b = block()
    worker = _up(b)
    assert b.pid("steward.ppid") == b.proc.pid                       # a direct child of the batch shell
    b.term()
    took = b.ended_within(stewards.BLOCK_WAIT_S + 5)
    b.reap()                                                          # the step's leftovers, killed
    assert b.events() == "ending\n"                                   # it got out first
    assert took < stewards.BLOCK_WAIT_S                               # the steward's report, not the bound
    assert b.proc.returncode == -signal.SIGTERM                       # it died of the signal, never exit 143
    assert not (b.tmp / "worker.done").exists()                       # the worker ended on the scheduler's TERM
    with pytest.raises(ProcessLookupError):
        os.kill(worker, 0)


@pytest.mark.skipif(BASH is None, reason="needs bash")
def test_a_plain_scancel_kills_at_once_so_the_steward_reports_nothing_and_nothing_waits(block):
    """Slurm's plain scancel (an idle release, a stop's release, a steward's own end()) gives no TERM first: the step's
    processes die at once. The steward reports nothing — the scheduler's CANCELLED, and on a stop the end() answer, are
    the record — and nothing of hpc-bridge's keeps the job a moment longer."""
    b = block()
    _up(b)
    b.kill_now()
    assert b.ended_within(5) < 1.0
    assert b.proc.returncode == -signal.SIGKILL
    time.sleep(0.8)                                                   # (longer than the stand-in's send)
    assert b.events() == ""


@pytest.mark.skipif(BASH is None, reason="needs bash")
def test_without_the_traps_a_term_with_a_grace_loses_the_ending(block):
    """The control (the live finding, 2026-12-14): a batch shell that dies at once on the SIGTERM ends the job, and the
    steward is killed before its `ending` goes."""
    b = block(own="trap - TERM EXIT", send_s=2.0)   # (2 s to send: the reap comes long before)
    _up(b)
    b.term()
    b.ended_within(5)
    b.reap()
    assert b.events() == ""


@pytest.mark.skipif(BASH is None, reason="needs bash")
def test_the_wait_is_bounded_when_the_steward_never_ends(block, monkeypatch):
    monkeypatch.setattr(stewards, "BLOCK_WAIT_S", 2)
    b = block(HPCB_TEST_IGNORE_TERM="1")
    _up(b)
    b.term()
    took = b.ended_within(10)
    # BLOCK_WAIT_S by `date +%s` (whole seconds: it ends within its last second), then the shell dies of the signal
    assert stewards.BLOCK_WAIT_S - 1 <= took < stewards.BLOCK_WAIT_S + 3
    assert b.proc.returncode == -signal.SIGTERM
    b.reap()


@pytest.mark.skipif(BASH is None, reason="needs bash")
def test_a_normal_end_and_an_unregistered_steward_wait_for_nothing(block, monkeypatch):
    monkeypatch.setattr(stewards, "BLOCK_WAIT_S", 12)
    ended = block(HPCB_TEST_WORK_S="1")                               # the launcher ends on its own: no SIGTERM
    ended.pid("steward.pid")
    assert ended.ended_within(15) < 8                                 # no wait (it would be ≥ 11 s)
    assert ended.proc.returncode == 0                                 # parsl's own exit, unchanged
    ended.reap()
    silent = block(HPCB_TEST_IGNORE_TERM="1", HPCB_TEST_NO_REGISTER="1")   # never registered: no wait for it
    silent.pid("steward.pid")
    silent.pid("worker.pid")
    silent.term()
    assert silent.ended_within(15) < 8
    silent.reap()


# ---- the stewards, and a server with them on -------------------------------------------------------------------------

class _Steward(FakeSteward):
    """A block's steward as the exchange sees it: it answers `status` and `end()` (its own job's cancel)."""

    def __init__(self, *a, log: list | None = None, **k) -> None:
        super().__init__(*a, **k)
        self.log = log

    def act(self, action: str, args: dict) -> dict:
        if action == "end":
            self.asked.append((action, args))
            if self.log is not None:
                self.log.append(("end", self.agent))
            return {"cancelling": self.identity["job"], "command": "scancel", "t": self.hub.clock.t}
        return super().act(action, args)


def _on(app, hub: FakeExchange) -> AppCtx:
    """Stewards on for this server: the exchange is the world's, its credential good for the longest block."""
    app.stewards = True
    app.exchange = hub.view()
    stewards.hand_token(app, TOKEN, time.time() + 96 * 3600)
    return app


@pytest.fixture
def hub():
    return FakeExchange(FakeClock())


@pytest.fixture
def no_login(monkeypatch):
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: None)


# ---- whom an `end()` goes to -------------------------------------------------------------------------------------------

def _server(hub: FakeExchange) -> AppCtx:
    return _on(AppCtx(facility=FakeFacility(), profile=Profile()), hub)


def _boxed(app, hub: FakeExchange, ref: str, *, kind: str = "block", job: str = "900", **kw) -> _Steward:
    """The steward of record (`kind`, `ref`), its mailbox in the ledger; not started yet."""
    m = hub.new_mailbox(kind)
    ledger_session.ledger_of(app).add_steward_box(kind, ref, mailbox=m, why_none=None, exchange=hub.url)
    return _Steward(hub, m, job=job, **kw)


async def test_an_end_reaches_only_the_records_named_within_its_budget(hub):
    app = _server(hub)
    mine, other = _boxed(app, hub, f"{EID}/cfg:11", job="11"), _boxed(app, hub, f"{EID}/cfg:22")
    camp, over = _boxed(app, hub, "camp-0123456789ab", kind="campaign"), _boxed(app, hub, f"{EID}/cfg:44")
    for s in (mine, other, camp, over):
        s.started()
    over.ending("signal")
    got = await stewards.end_facility(app, [f"{EID}/cfg:11", f"{EID}/cfg:44"])
    assert {job: agent for job, (agent, _at) in got.items()} == {"11": mine.agent}
    assert mine.asked == [("end", {})] and other.asked == camp.asked == over.asked == []
    # asked again: the job is being cancelled, and its steward is never called twice
    assert await stewards.end_facility(app, [f"{EID}/cfg:11"]) == {} and mine.asked == [("end", {})]
    # a gone steward answers nothing: the call is bounded by the budget, and nothing is concluded
    gone, live = _boxed(app, hub, f"{EID}/cfg:55", answers=False), _boxed(app, hub, f"{EID}/cfg:56", job="56")
    for s in (gone, live):
        s.started()
    hub.dead.add(gone.agent)
    t0 = time.monotonic()
    assert set(await stewards.end_facility(app, [f"{EID}/cfg:55", f"{EID}/cfg:56"], budget_s=1.5)) == {"56"}
    assert time.monotonic() - t0 < 3.0
    # a record whose mailbox is closed, or that has none: nobody to call
    ledger_session.ledger_of(app).close_box("block", f"{EID}/cfg:22")
    assert await stewards.end_facility(app, [f"{EID}/cfg:22", f"{EID}/cfg:none"]) == {} and other.asked == []


async def test_end_goes_only_to_current_stewards_a_silent_one_costs_the_stop_nothing(hub):
    """On Slurm a plain scancel kills a block's steward with no `ending`, so every ended block leaves one `up`. A stop
    calls only the stewards its read shows current — heard within SILENT_S before that read — so the dead ones cost it
    nothing (review round 1, P2): one read long ago, and one whose backlog of old heartbeats is read only now."""
    app = _server(hub)
    led = ledger_session.ledger_of(app)
    long_ago = _boxed(app, hub, f"{EID}/cfg:77")
    long_ago.started()
    await stewards.read(app, "block", f"{EID}/cfg:77")
    led._con.execute("update steward set last_heard = last_heard - 3600, started_at = started_at - 3600")
    backlog = _boxed(app, hub, f"{EID}/cfg:78")
    old = time.time() - 3600
    backlog.started(t=old)
    backlog.heartbeat(t=old + 30)                                     # its last words, an hour ago, unread till now
    for s in (long_ago, backlog):
        hub.dead.add(s.agent)
    refs = [f"{EID}/cfg:77", f"{EID}/cfg:78"]
    t0 = time.monotonic()
    assert await stewards.end_facility(app, refs, budget_s=4.0) == {}
    assert time.monotonic() - t0 < 1.0                                # not the budget: nobody was called
    assert [c for c in hub.calls if c[1] == "end"] == []
    assert stewards.current(led, "block", f"{EID}/cfg:78") == []      # read now, but its own clock says an hour ago
    live = _boxed(app, hub, f"{EID}/cfg:79", job="79")
    live.started()
    assert set(await stewards.end_facility(app, [*refs, f"{EID}/cfg:79"], budget_s=4.0)) == {"79"}
    hub.read_fails = "the exchange is unreachable"                    # a read that failed: nobody is current
    assert stewards.current(led, "block", f"{EID}/cfg:79") == [live.agent]
    await stewards.read(app, "block", f"{EID}/cfg:79")
    assert stewards.current(led, "block", f"{EID}/cfg:79") == []


async def test_a_live_steward_on_a_node_whose_clock_runs_behind_is_still_current(hub):
    """Review round 2: `current` skips a dead steward's backlog by its own clock; at 120 s allowed, a live steward on
    a node ~3 min behind ours lost its `end()`. 15 min (HEARD_SKEW_S) of skew still counts it; an hour-old backlog
    does not."""
    app = _server(hub)
    for n, behind in ((90, 300), (91, 600)):                          # the node's clock 5 and 10 min behind ours
        sw = _boxed(app, hub, f"{EID}/cfg:{n}", job="901")
        sw.started(t=time.time() - behind)
        sw.heartbeat(t=time.time() - behind + 1)
        await stewards.read(app, "block", f"{EID}/cfg:{n}")
        assert stewards.current(ledger_session.ledger_of(app), "block", f"{EID}/cfg:{n}") == [sw.agent], behind


# ---- a facility pool: its steward at open, its reads, its end ----------------------------------------------------------

def _pool_world(monkeypatch, tmp_path, hub: FakeExchange):
    """A server on a facility's own endpoint, stewards on, its session's block's lay-down landed (a pool's stewards use
    what that one put on the facility home)."""
    w = facility_world(tmp_path)
    _on(w.app, hub)
    stewards.local(w.app).landed[w.app.state.endpoint_id] = time.time() + 96 * 3600
    monkeypatch.setattr(stewards, "block_footprint", lambda a, uec: True)
    return w


async def test_a_campaigns_pool_blocks_carry_its_steward_and_flag_off_its_config_as_before(tmp_path, monkeypatch,
                                                                                           hub, no_login):
    wires = {}
    for on in (False, True):
        w = _pool_world(monkeypatch, tmp_path / f"w{on}", hub)
        w.app.stewards = on   # off, explicitly: the default is on (2026-12-16)
        cid = (await _opened(w.app)).campaign.campaign_id
        led = ledger_session.ledger_of(w.app)
        wires[on], box = json.loads(led.campaign(cid)["uec"]), led.steward_box("campaign", cid)
        if not on:
            assert box is None and "--role steward" not in json.dumps(wires[on]) and hub.box_kinds == {}
            continue
        assert box is not None and box["mailbox"] and hub.box_kinds == {box["mailbox"]: "campaign"}
        assert wires[on]["worker_init"].startswith(stewards.snippet(box["mailbox"], cid, 3600, proxy=None))
        assert hub.ended == []                                        # its placement was used

    def strip(d: dict) -> dict:   # (each open's own pool, too)
        return {k: v for k, v in d.items() if k not in ("worker_init", "hpcb_pool")}

    assert strip(wires[True]) == strip(wires[False])                  # A3: only worker_init differs


async def test_a_campaign_not_recorded_discards_its_stewards_mailbox(tmp_path, monkeypatch, hub, no_login):
    w = _pool_world(monkeypatch, tmp_path, hub)
    ask = await _open(w.app, envelope={"deadline_hours": 24, "cap": 1000})
    assert ask.phase == "needs_confirmation"

    def refused(*a, **k):
        raise EnvelopeError("no room")

    monkeypatch.setattr(Ledger, "reserve_job", refused)
    out = await _open(w.app, envelope={"deadline_hours": 24, "cap": 1000}, confirm_spend=True)
    assert out.phase != "open"
    made = [b for b, kind in hub.box_kinds.items() if kind == "campaign"]
    assert made and hub.ended == made


def _campaign_row(app, *, state="aborting", abort_at=0.0, blocks_seen=()) -> dict:
    led = ledger_session.ledger_of(app)
    cid = "camp-" + uuid.uuid4().hex[:12]
    led.add_campaign(cid, facility="fakehpc", endpoint_id=app.state.endpoint_id, scheduler="slurm", session=app.session_token,
                     owner=ledger_session.owner_of(app), uec={"compute": True}, uec_hash="h", pool={}, terms={},
                     task_walltime_s=60.0, walltime_s=600.0, max_blocks=2, nodes=1, workers_per_node=1,
                     drain_period_s=300.0, max_idletime_s=120.0, deadline=time.time() + 3600, at_deadline="drain",
                     envelope_id=None, job_id=None, block_request=7)
    led.update_campaign(cid, state=state, abort_at=abort_at, blocks_seen=json.dumps(list(blocks_seen)))
    return led.campaign(cid)


async def test_a_facility_pool_is_ended_only_once_drained(monkeypatch, hub, tmp_path, no_login):
    w = _pool_world(monkeypatch, tmp_path, hub)
    camp = _campaign_row(w.app, abort_at=time.time())                 # the abort just now: not drained
    m = hub.new_mailbox("campaign")
    ledger_session.ledger_of(w.app).add_steward_box("campaign", camp["id"], mailbox=m, why_none=None, exchange=hub.url)
    s = _Steward(hub, m, job="501")
    s.started()
    ch = mep_pool.MepPool()
    young = await ch.end(w.app, camp)
    assert "not drained" in young.said and s.asked == []
    camp = _campaign_row(w.app, abort_at=time.time() - 2 * mep_pool.MepPool.SEND_GRACE_S)
    ledger_session.ledger_of(w.app).add_steward_box("campaign", camp["id"], mailbox=m, why_none=None, exchange=hub.url)
    monkeypatch.setattr(Ledger, "campaign_holding", lambda self, cid: [{"batch_id": "b", "idx": 0}])
    held = await ch.end(w.app, camp)
    assert "not drained" in held.said and "hold a slot" in held.said and s.asked == []
    monkeypatch.setattr(Ledger, "campaign_holding", lambda self, cid: [])
    done = await ch.end(w.app, camp)
    assert s.asked == [("end", {})] and "accepted by 1" in done.said


@pytest.mark.parametrize("heard", ["nothing", "ending", "silent"])
async def test_a_facility_pool_never_closes_a_campaign_on_silence_or_ending_alone(monkeypatch, hub, tmp_path, heard,
                                                                                no_login):
    w = _pool_world(monkeypatch, tmp_path, hub)
    camp = _campaign_row(w.app, abort_at=time.time() - 2 * mep_pool.MepPool.SEND_GRACE_S)
    m = hub.new_mailbox("campaign")
    ledger_session.ledger_of(w.app).add_steward_box("campaign", camp["id"], mailbox=m, why_none=None, exchange=hub.url)
    if heard != "nothing":
        s = _Steward(hub, m, job="501")
        s.started()
        if heard == "ending":
            s.ending("end")                                           # ended first-hand, by its own end()
    monkeypatch.setattr(backends, "for_campaign", lambda app, c: mep_pool.MepPool(c))
    lst = await mep_pool.MepPool().listing(w.app, camp)
    assert not lst.quiet
    if heard == "ending":
        assert lst.ok and lst.jobs == []
    after, _lst, _ended = await work_queue._abort_step(w.app, camp)
    assert after["state"] == "aborting"                               # never settled, never closed, never `down`


async def test_a_campaigns_stewards_are_read_by_its_own_server_at_most_every_ten_seconds(monkeypatch, hub, tmp_path,
                                                                                        no_login):
    w = _pool_world(monkeypatch, tmp_path, hub)
    camp = _campaign_row(w.app, state="open")
    m = hub.new_mailbox("campaign")
    ledger_session.ledger_of(w.app).add_steward_box("campaign", camp["id"], mailbox=m, why_none=None, exchange=hub.url)
    live = mep_pool.MepPool(camp)
    await live._read_stewards(w.app, camp)
    await live._read_stewards(w.app, camp)
    assert hub.reads == [m]
    live.steward_read -= mep_pool.STEWARD_READ_EVERY_S
    await live._read_stewards(w.app, camp)
    assert hub.reads == [m, m]
    w.app.stewards = False
    live.steward_read = 0.0
    await live._read_stewards(w.app, camp)
    assert hub.reads == [m, m]                                        # stewards off: no read
    w.app.stewards = True
    await live._read_stewards(w.app, {**camp, "session": "another"})
    assert hub.reads == [m, m]                                        # another session's campaign: not read here
    other = w.app.for_client(Core(w.app).new_client())
    await live._read_stewards(other, camp)
    assert hub.reads == [m, m, m]                                     # a pass that another client's call makes: read


class _RealTimingRead:
    """The world's exchange, its read_events timed as AcademyExchange.read_events is: a transport made (a round trip,
    0.2 s here), then an idle listen of 1 s before an empty mailbox is known to be empty."""

    def __init__(self, inner) -> None:
        self.inner = inner

    def __getattr__(self, name):
        return getattr(self.inner, name)

    async def read_events(self, mailbox, keep, *, budget_s):
        async with asyncio.timeout(budget_s + 2.0):
            await asyncio.sleep(0.2)
            await self.inner.read_events(mailbox, keep, budget_s=budget_s)
            await asyncio.sleep(1.0)


async def test_a_campaigns_periodic_read_succeeds_on_an_empty_mailbox_within_its_bound(monkeypatch, hub, tmp_path,
                                                                                     no_login):
    w = _pool_world(monkeypatch, tmp_path, hub)
    w.app.exchange = _RealTimingRead(w.app.exchange)
    camp = _campaign_row(w.app, state="open")
    m = hub.new_mailbox("campaign")
    led = ledger_session.ledger_of(w.app)
    led.add_steward_box("campaign", camp["id"], mailbox=m, why_none=None, exchange=hub.url)
    t0 = time.monotonic()
    await mep_pool.MepPool(camp)._read_stewards(w.app, camp)
    took = time.monotonic() - t0
    box = led.steward_box("campaign", camp["id"])
    assert box["read_at"] is not None and box["read_error"] is None   # (at 1 s it could never succeed: review P1)
    assert took <= mep_pool.STEWARD_READ_S + 0.5                    # what a tick spends on it, at most


def test_the_install_prunes_what_block_stewards_leave():
    cmd = node_install.install_cmd({"exchange": "https://exchange.example.invalid"})
    assert node_install.PRUNE in cmd and cmd.endswith("echo HPCB_CP_READY")
    assert '"$d/jobs" -mindepth 1 -maxdepth 1 -mtime +7' in node_install.PRUNE
