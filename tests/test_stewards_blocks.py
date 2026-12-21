"""Stewards in SSH compute blocks (vault `Planned/Stewards.md`, step 4; `Modules/stewards.md`): the session's block —
which `run_batch` rows ride — and SSH campaign pools, plus `pool.StewardChannel`.

What is pinned (the design's §1, §7, §9 and the step's must-holds):
- the worker_init snippet: its text, the facility templates' rules (A9's `snippet_problems`, ported here), its render
  through the real `_SLURM_TEMPLATE` and `_PBS_TEMPLATE`, `snippet; <own>`, ids and a path only, a direct child;
- the batch shell under bash, shaped as parsl's submit script: a SIGTERM to every process of the step (Slurm's cancel
  with proctrack/cgroup) lets the steward's `ending` out before the step's leftovers are killed, bounded by
  BLOCK_WAIT_S, with no wait on a normal end or for a steward that never registered (live on Anvil, 2026-12-14);
- THE WARNING BOX: a block's config is byte for byte the same for the record's life — the wire hash is stable across a
  restart with the flag on in the first server and off in the second, and the other way round;
- flag off: every user-endpoint config and wire hash is byte-identical to the base (a frozen copy of `dispatch_uec`
  before stewards), and no row is written;
- the placement is prepared before the lock and the exchange is never called under it; an unused one's mailbox goes;
- stop and teardown answers are identical to flag-off for the same scheduler listing; `end()` goes before the release,
  and only after a drain;
- `StewardChannel` never makes a campaign `down` on silence or on `ending` alone; its `end()` waits for the drain;
- A3 as a unit property: the steward is no worker and no task (the wire differs in worker_init only; no task more);
- "no steward" stays first-class: a placement that answered none leaves the config as with the flag off.

Nothing reaches a network, Globus or a real scheduler: the exchange is tests/swarm_world.py's FakeExchange.
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import shutil
import signal
import subprocess
import time
import uuid
from pathlib import Path

import pytest

from hpc_bridge import batch, earlier, login, pool, server, stewards, warmth
from hpc_bridge.config import _parse_hhmmss
from hpc_bridge.context import SentCheck
from hpc_bridge.facility import remote
from hpc_bridge.facility.remote import SlurmFacility
from hpc_bridge.ledger import Ledger
from hpc_bridge.profile import Profile
from hpc_bridge.server import _ensure_endpoint_up, _stop_endpoint, _teardown_endpoint
from hpc_bridge.shapes import shape_config
from tests.swarm_world import FakeClock, FakeExchange, FakeSteward
from tests.test_remote_facility import _pbs_profile, _profile, _render
from tests.test_restart_block_record import EID, _connect, _listing, _server, _Slurm
from tests.test_server import _none, _scripted_login

BASH = shutil.which("bash")
MAILBOX = "0b5c3b8e-6a3e-4c55-9d0e-2f6d9a1c7e11"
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

def test_the_snippet_passes_the_templates_rules_and_names_ids_and_a_path_only():
    s = stewards.snippet(MAILBOX, "blk-7", 3600)
    assert snippet_problems(s) == []
    assert s.endswith("& :") and "\n" not in s
    for part in (f"--mailbox {MAILBOX}", "--record blk-7", "--walltime-s 3600", "--dir $__hpcb_sd", "--role steward",
                 "$HOME/.hpc-bridge/counterpart", "jobs/$SLURM_JOB_ID$PBS_JOBID"):
        assert part in s
    assert "--payload" not in s and "--t0" not in s                 # a block has no payload of its own
    for never in ("token", "credential", "proxy", "Bearer", "export "):
        assert never not in s                                         # a path and ids, never a value; no proxy here
    # the steward: ONE simple command before the last `&` (a direct child of the batch shell, so PDEATHSIG holds)
    last = s.rsplit("; ", 1)[1]
    assert last.endswith(" & :") and last.startswith("$__hpcb_nh/venv/bin/python $__hpcb_nh/counterpart.py ")
    assert not any(t in last[:-4] for t in ("&&", "|", "(", ";"))


def test_the_snippet_survives_its_concatenation_and_parses_under_bash():
    if BASH is None:
        pytest.skip("needs bash")
    s = stewards.snippet(MAILBOX, "camp-0123456789ab", 7200)
    for own in ("module load x && source /home/u/gce/bin/activate", "true", ""):
        text = f"{s}; {own}" if own else s
        assert subprocess.run([BASH, "-n", "-c", text], capture_output=True).returncode == 0, text


@pytest.mark.parametrize("bad", [dict(mailbox="not-a-uuid"), dict(record="blk 7"), dict(record="x;rm -rf ~"),
                                 dict(record="$(id)"), dict(record=""), dict(walltime_s=0)])
def test_a_bad_value_never_becomes_text(bad):
    kw = dict(mailbox=MAILBOX, record="blk-7", walltime_s=60) | bad
    with pytest.raises(ValueError):
        stewards.snippet(**kw)


# ---- the snippet through the real templates -------------------------------------------------------------------------

def _wire(f: SlurmFacility, key: dict | None, **over) -> tuple[str, dict, dict]:
    tmpl, defaults = f.config_template(Profile(mode="interactive"))
    uec = {**defaults, **shape_config("compute"), **over}
    if key is not None:
        uec[stewards.KEY] = key
    return tmpl, uec, f.dispatch_uec(dict(uec))


@pytest.mark.parametrize("prof", [_profile, _pbs_profile], ids=["slurm", "pbs"])
def test_the_snippet_renders_through_the_real_template_before_the_own_worker_init(prof):
    f = SlurmFacility(prof(), cli=None)
    tmpl, uec, wire = _wire(f, stewards.key_of(MAILBOX, "blk-7"))
    _t, _u, base = _wire(f, None)
    assert stewards.KEY not in wire                                   # popped there, never sent as it is
    text = stewards.snippet(MAILBOX, "blk-7", _parse_hhmmss(uec["walltime"]))
    assert wire["worker_init"] == f"{text}; {base['worker_init']}" == f"{text}; {prof().worker_init}"
    prov = _render(tmpl, wire)["engine"]["provider"]
    assert prov["worker_init"] == wire["worker_init"]                 # through the manager's sanitizer, unchanged
    # A3, as a unit property: the steward is no worker and starts no block — only worker_init differs
    assert {k: v for k, v in wire.items() if k != "worker_init"} == {k: v for k, v in base.items() if k != "worker_init"}
    rendered_base = _render(tmpl, base)
    rendered = _render(tmpl, wire)
    rendered["engine"]["provider"].pop("worker_init")
    rendered_base["engine"]["provider"].pop("worker_init")
    assert rendered == rendered_base


def test_the_own_worker_init_is_the_endpoints_once_adopted_and_none_leaves_the_snippet_alone():
    f = SlurmFacility(_profile(), cli=None)
    f.endpoint_worker_init = "module load y"
    _t, uec, wire = _wire(f, stewards.key_of(MAILBOX, "blk-7"))
    text = stewards.snippet(MAILBOX, "blk-7", _parse_hhmmss(uec["walltime"]))
    assert wire["worker_init"] == f"{text}; module load y"
    f.endpoint_worker_init = ""
    assert _wire(f, stewards.key_of(MAILBOX, "blk-7"))[2]["worker_init"] == text


def test_the_login_shape_and_a_foreign_key_add_nothing():
    f = SlurmFacility(_profile(), cli=None)
    login_uec = {**shape_config("login"), stewards.KEY: stewards.key_of(MAILBOX, "blk-7")}
    assert f.dispatch_uec(dict(login_uec)) == shape_config("login")
    _t, _u, base = _wire(f, None)
    for odd in ({"mailbox": "nope", "record": "blk-7"}, {"mailbox": MAILBOX, "record": "a b"}, "text", ["x"]):
        assert _wire(f, odd)[2] == base                               # dropped: no text from outside


# ---- flag off: byte-identical to the base ------------------------------------------------------------------------------

def _base_dispatch_uec(self, uec: dict) -> dict:
    """SlurmFacility.dispatch_uec as it was before stewards (58449c1), frozen."""
    if self.endpoint_worker_init is not None and "worker_init" in uec:
        uec = {**uec, "worker_init": self.endpoint_worker_init}
    if not uec.get("compute"):
        return uec
    from hpc_bridge import resources, sizing

    size = self.block_size(uec)
    derived = uec.get(resources.WORKERS)
    workers = derived if isinstance(derived, int) and not isinstance(derived, bool) and derived > 0 else (
        size.cores or sizing.WORKER_CEILING)
    uec = {**{k: v for k, v in uec.items() if k != resources.WORKERS}, "max_workers_per_node": workers}
    if self.profile.scheduler == "pbs":
        return resources.pbs_wire(uec, size, resources.shape_of(self.profile.partitions, uec.get("partition")))
    return resources.slurm_wire(uec, size)


@pytest.mark.parametrize("prof", [_profile, _pbs_profile], ids=["slurm", "pbs"])
@pytest.mark.parametrize("over", [{}, {"cores": 3}, {"cores": 2, "memory_gb": 5.5}, {"whole_node": True},
                                  {"hpcb_block": 12345}, {"_hpcb_workers": 4}, {"compute": False}])
def test_a_config_with_no_steward_key_is_sent_byte_for_byte_as_before(prof, over):
    from hpc_bridge import resources

    over = {resources.WORKERS if k == "_hpcb_workers" else k: v for k, v in over.items()}
    for adopted in (None, "module load z"):
        f = SlurmFacility(prof(), cli=None)
        f.endpoint_worker_init = adopted
        _tmpl, defaults = f.config_template(Profile(mode="interactive"))
        uec = {**defaults, **shape_config("compute"), **over}
        assert json.dumps(f.dispatch_uec(dict(uec)), sort_keys=True) == json.dumps(
            _base_dispatch_uec(f, dict(uec)), sort_keys=True)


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
        (nh / "venv" / "bin").mkdir(parents=True)
        py = nh / "venv" / "bin" / "python"
        py.write_text(_STUB_STEWARD.replace("{send}", str(send_s)))
        py.chmod(0o755)
        (nh / "counterpart.py").write_text("# the node program\n")
        worker = tmp / "worker.sh"
        worker.write_text(_STUB_WORKER)
        worker.chmod(0o755)
        self.dir = nh / "jobs" / "4242"
        wi = f"{stewards.snippet(MAILBOX, 'blk-7', 1800)}; {own}"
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


@pytest.mark.slow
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


@pytest.mark.slow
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


@pytest.mark.slow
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


@pytest.mark.slow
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


# ---- the server's world: the session's block --------------------------------------------------------------------------

class _SlurmWire(_Slurm):
    """The world's facility, with the steward key turned into worker_init text at the wire as SlurmFacility's own
    dispatch_uec does (so the wire hash covers the snippet)."""

    def dispatch_uec(self, uec: dict) -> dict:
        steward = uec.get(stewards.KEY)
        uec = {k: v for k, v in uec.items() if k != stewards.KEY}
        if not uec.get("compute") or steward is None:
            return uec
        return stewards.into_wire({**uec, "walltime": uec.get("walltime", "00:30:00")}, steward, own_default="true")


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


def _on(monkeypatch, app, hub: FakeExchange, *, token: bool = True, locked: list | None = None) -> None:
    """Stewards on for this server: the exchange is the world's, the node program installed, the credential written —
    each recording whether app.lock was held when it was reached (`locked`)."""
    app.stewards = True
    app.exchange = hub.view()
    if token:
        # (the fake facility's config names no walltime: a block's is then taken as 48 h, which a 48 h token
        # does not cover with its hour to spare — `token_short`)
        stewards.hand_token(app, TOKEN, time.time() + 96 * 3600)

    async def installed(a, deadline):
        if locked is not None:
            locked.append(("install", a.lock.locked()))

    async def written(a, tok, *, wait_s):
        if locked is not None:
            locked.append(("credential", a.lock.locked()))

    monkeypatch.setattr(stewards, "_install", installed)
    monkeypatch.setattr(stewards, "_credential", written)
    monkeypatch.setattr(stewards, "block_footprint", lambda a, uec: True)
    if locked is not None:
        made = hub.new_mailbox

        def new_mailbox(kind="swarm"):
            locked.append(("mailbox", app.lock.locked()))
            return made(kind)

        hub.new_mailbox = new_mailbox


@pytest.fixture
def hub():
    return FakeExchange(FakeClock())


@pytest.fixture
def no_login(monkeypatch):
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: None)


async def _confirmed(monkeypatch, fac, *, on: bool, hub: FakeExchange, earlier_dead=False, listing="", **kw):
    app = _server(monkeypatch, fac, earlier_dead=earlier_dead)
    if on:
        _on(monkeypatch, app, hub, **kw)
    else:
        app.stewards = False   # off, explicitly: the default is on (2026-12-16)
    await _connect(app, listing)
    st = await _ensure_endpoint_up(app, confirm_spend=True)
    assert st.status == "up", st
    return app


def _uec(app) -> dict:
    return app.shapes["compute"].user_endpoint_config


def _built(app) -> list[dict]:
    return [u for u in app.built if u.get("compute")]


def _record(eid=EID) -> dict:
    rows = Ledger.open().open_blocks(eid)
    assert len(rows) == 1, rows
    return rows[0]


async def test_a_new_blocks_steward_is_placed_before_the_lock_and_rides_its_config(monkeypatch, hub, no_login):
    locked: list = []
    app = await _confirmed(monkeypatch, _SlurmWire(), on=True, hub=hub, locked=locked)
    uec = _uec(app)
    n = uec["hpcb_block"]
    box = Ledger.open().steward_box("block", f"{EID}/{n}")
    assert box is not None and box["mailbox"] and box["why_none"] is None
    assert uec[stewards.KEY] == {"mailbox": box["mailbox"], "record": f"blk-{n}"}
    assert hub.box_kinds[box["mailbox"]] == "block"
    assert locked and all(held is False for _what, held in locked)    # never the exchange or the login shape under it
    wire = _built(app)[-1]
    assert stewards.KEY not in wire and f"--mailbox {box['mailbox']} --record blk-{n}" in wire["worker_init"]
    assert _record()["uec_hash"] == earlier.wire_hash(app, uec)       # the record's hash covers the snippet
    assert hub.ended == []                                            # used: not discarded


async def test_flag_off_leaves_the_config_byte_identical_and_writes_nothing(monkeypatch, hub):
    app = await _confirmed(monkeypatch, _SlurmWire(), on=False, hub=hub)
    uec = _uec(app)
    assert stewards.KEY not in uec and "worker_init" not in _built(app)[-1]
    led = Ledger.open()
    assert led._con.execute("select count(*) from steward_box").fetchone()[0] == 0
    assert _record()["uec_hash"] == earlier.wire_hash(app, uec)
    assert hub.calls == [] and hub.boxes == {}


async def test_no_steward_is_first_class_the_config_is_the_flag_off_one(monkeypatch, hub, no_login):
    off = await _confirmed(monkeypatch, _SlurmWire(), on=False, hub=hub)
    off_uec, off_built = dict(_uec(off)), _built(off)
    Ledger.open()._con.execute("delete from block")
    on = await _confirmed(monkeypatch, _SlurmWire(), on=True, hub=hub, token=False)   # no exchange token
    on_uec = _uec(on)
    n = on_uec["hpcb_block"]
    assert Ledger.open().steward_box("block", f"{EID}/{n}")["why_none"] == "no_exchange_consent"
    assert stewards.KEY not in on_uec
    same = {k: v for k, v in on_uec.items() if k != "hpcb_block"}
    assert same == {k: v for k, v in off_uec.items() if k != "hpcb_block"}
    assert [{k: v for k, v in u.items() if k != "hpcb_block"} for u in _built(on)] == \
        [{k: v for k, v in u.items() if k != "hpcb_block"} for u in off_built]
    assert on.compute.canaries == off.compute.canaries                # A3: no task more for a steward


async def test_a_yes_the_account_floor_stops_places_nothing(monkeypatch, hub, no_login):
    fac = _SlurmWire()
    app = _server(monkeypatch, fac, earlier_dead=False)
    _on(monkeypatch, app, hub)
    await _connect(app)
    fac.account_required = True                                       # the yes stops at the account floor
    st = await _ensure_endpoint_up(app, confirm_spend=True)
    assert st.status == "needs_account"
    assert hub.box_kinds == {} and hub.ended == []                    # read off the lock first: nothing placed
    assert Ledger.open()._con.execute("select count(*) from steward_box").fetchone()[0] == 0
    assert stewards.KEY not in _uec(app)


async def test_an_unused_placement_has_its_mailbox_terminated(monkeypatch, hub, no_login):
    """A yes on other terms while an earlier server's block bills: it prepares (the terms the lock applies decide
    whether it asks), asks first, starts nothing — and its mailbox goes."""
    fac = _SlurmWire()
    s1 = await _confirmed(monkeypatch, fac, on=False, hub=hub)
    n = _uec(s1)["hpcb_block"]
    s2 = _server(monkeypatch, fac)
    _on(monkeypatch, s2, hub)
    await _connect(s2, _listing(n=n))
    _scripted_login(monkeypatch, probes=[_listing(n=n)])
    st = await _ensure_endpoint_up(s2, partition="other", confirm_spend=True)
    assert st.status == "needs_confirmation" and "block job 40" in st.notice
    made = [b for b, kind in hub.box_kinds.items() if kind == "block"]
    assert len(made) == 1 and hub.ended == made                       # prepared, unused: terminated
    assert stewards.KEY not in _uec(s2)


async def test_a_yes_on_a_confirmed_block_prepares_nothing(monkeypatch, hub, no_login):
    app = await _confirmed(monkeypatch, _SlurmWire(), on=True, hub=hub)
    before = len(hub.box_kinds)
    st = await _ensure_endpoint_up(app, confirm_spend=True)
    assert st.status == "up" and len(hub.box_kinds) == before and hub.ended == []


# ---- THE WARNING BOX: a block's config is the same for the record's life ----------------------------------------------

async def test_the_wire_hash_is_stable_across_a_restart_flag_on_then_off(monkeypatch, hub, no_login):
    fac = _SlurmWire()
    s1 = await _confirmed(monkeypatch, fac, on=True, hub=hub)
    uec1, n = dict(_uec(s1)), _uec(s1)["hpcb_block"]
    recorded = _record()["uec_hash"]
    s2 = await _confirmed(monkeypatch, fac, on=False, hub=hub, earlier_dead=True, listing=_listing(n=n))
    uec2 = _uec(s2)
    assert uec2["hpcb_block"] == n and uec2[stewards.KEY] == uec1[stewards.KEY]   # restored, flag off or not
    assert earlier.wire_hash(s2, uec2) == earlier.wire_hash(s1, uec1) == recorded
    assert _built(s2)[-1] == _built(s1)[-1]                           # the same user endpoint: no second block
    assert len(Ledger.open().open_blocks(EID)) == 1


async def test_the_wire_hash_is_stable_across_a_restart_flag_off_then_on(monkeypatch, hub, no_login):
    fac = _SlurmWire()
    s1 = await _confirmed(monkeypatch, fac, on=False, hub=hub)
    uec1, n = dict(_uec(s1)), _uec(s1)["hpcb_block"]
    recorded = _record()["uec_hash"]
    s2 = await _confirmed(monkeypatch, fac, on=True, hub=hub, earlier_dead=True, listing=_listing(n=n))
    uec2 = _uec(s2)
    assert uec2["hpcb_block"] == n and stewards.KEY not in uec2      # none recorded: none added
    assert earlier.wire_hash(s2, uec2) == earlier.wire_hash(s1, uec1) == recorded
    assert _built(s2)[-1] == _built(s1)[-1]
    prepared = [b for b, kind in hub.box_kinds.items() if kind == "block"]
    assert prepared and hub.ended == prepared                         # its own placement, unused: terminated


async def test_adopt_never_reads_the_key_again_a_failed_read_there_cannot_drop_it(monkeypatch, hub, no_login):
    """`reuse_for` matched the earlier block WITH its recorded key; adopt sets that very key. A read of the record that
    would fail inside adopt (injected: every read from adopt on raises) changes nothing: the same config, the same
    user endpoint, no second block (review round 1, P3)."""
    fac = _SlurmWire()
    s1 = await _confirmed(monkeypatch, fac, on=True, hub=hub)
    uec1, n = dict(_uec(s1)), _uec(s1)["hpcb_block"]
    recorded = _record()["uec_hash"]
    real, real_adopt, in_adopt = stewards.recorded_key, earlier.adopt, []

    def flaky(led, eid, request):
        if in_adopt:
            raise RuntimeError("database is locked")
        return real(led, eid, request)

    def adopt(app, rt, reuse):
        in_adopt.append(1)
        try:
            return real_adopt(app, rt, reuse)
        finally:
            in_adopt.clear()

    monkeypatch.setattr(stewards, "recorded_key", flaky)
    monkeypatch.setattr(earlier, "adopt", adopt)
    s2 = await _confirmed(monkeypatch, fac, on=True, hub=hub, earlier_dead=True, listing=_listing(n=n))
    uec2 = _uec(s2)
    assert uec2["hpcb_block"] == n and uec2[stewards.KEY] == uec1[stewards.KEY]
    assert earlier.wire_hash(s2, uec2) == recorded and _built(s2)[-1] == _built(s1)[-1]


async def test_a_record_whose_key_cannot_be_read_is_asked_about_never_reused(monkeypatch, hub, no_login):
    fac = _SlurmWire()
    s1 = await _confirmed(monkeypatch, fac, on=True, hub=hub)
    n = _uec(s1)["hpcb_block"]

    def unreadable(led, eid, request):
        raise RuntimeError("database is locked")

    monkeypatch.setattr(stewards, "recorded_key", unreadable)
    s2 = _server(monkeypatch, fac)
    await _connect(s2, _listing(n=n))
    _scripted_login(monkeypatch, probes=[_listing(n=n)])
    st = await _ensure_endpoint_up(s2, confirm_spend=True)
    assert st.status == "needs_confirmation" and "second block beside it" in st.notice   # asked, nothing started
    assert s2.compute.canaries == 0


async def test_same_config_compares_with_the_recorded_key(monkeypatch, hub, no_login):
    fac = _SlurmWire()
    s1 = await _confirmed(monkeypatch, fac, on=True, hub=hub)
    uec1, n = dict(_uec(s1)), _uec(s1)["hpcb_block"]
    from hpc_bridge.context import EarlierBlock

    row = _record()
    eb = EarlierBlock(endpoint_id=EID, request=str(n), facility=None, partition=None, account=None,
                      uec_hash=row["uec_hash"], scheduler="slurm", confirmed_at=time.time())
    bare = {k: v for k, v in uec1.items() if k != stewards.KEY}
    assert earlier.wire_hash(s1, bare) != row["uec_hash"]            # the key is part of the block's identity
    assert earlier._same_config(s1, eb, bare)                         # …and restored from its record to compare
    Ledger.open()._con.execute("delete from steward_box")
    assert not earlier._same_config(s1, eb, bare)                     # no record of it: other terms, asked about
    assert stewards.recorded_key(Ledger.open(), EID, "cfg:abc") is None


# ---- stop and teardown: end() before the release, answers as with no steward -------------------------------------------

async def _stop_world(monkeypatch, hub, *, on: bool, log: list) -> tuple:
    fac = _SlurmWire()
    app = await _confirmed(monkeypatch, fac, on=on, hub=hub)
    steward = None
    if on:
        box = Ledger.open().steward_box("block", f"{EID}/{_uec(app)['hpcb_block']}")["mailbox"]
        steward = _Steward(hub, box, job="40", record=f"blk-{_uec(app)['hpcb_block']}", log=log)
        steward.started()
        steward.heartbeat()
    return app, steward


def _answer(st) -> dict:
    return st.model_dump()


async def test_a_stop_sends_end_first_and_answers_as_with_no_steward(monkeypatch, hub, no_login):
    answers, logs = {}, {}
    for on in (False, True):
        Ledger.open()._con.execute("delete from block")
        log = _scripted_login(monkeypatch, releases=["released 40\n"])
        app, steward = await _stop_world(monkeypatch, hub, on=on, log=log)
        answers[on] = _answer(await _stop_endpoint(app))
        logs[on] = list(log)
        if on:
            assert steward.asked == [("end", {})]
            kinds = [entry[0] for entry in log]
            assert kinds.index("end") < kinds.index("release")        # end() first, then the release as ever
            ref = f"{EID}/{steward.identity['record'].removeprefix('blk-')}"
            assert Ledger.open().steward_box("block", ref)["closed_at"] is not None   # down: its box closed with it
    assert answers[True] == answers[False]                            # the same listing: the same answer
    assert answers[True]["status"] == "down" and answers[True]["spend_stopped"] is True


async def test_a_teardown_sends_end_first_and_answers_as_with_no_steward(monkeypatch, hub, no_login):
    monkeypatch.setattr(server, "_teardown_preauth_gate", lambda *a, **k: _none())
    answers = {}
    for on in (False, True):
        Ledger.open()._con.execute("delete from block")
        log = _scripted_login(monkeypatch, releases=["released 40\n"])
        app, steward = await _stop_world(monkeypatch, hub, on=on, log=log)
        answers[on] = _answer(await _teardown_endpoint(app))
        if on:
            kinds = [entry[0] for entry in log]
            assert steward.asked == [("end", {})] and kinds.index("end") < kinds.index("release")
    assert answers[True] == answers[False] and answers[True]["status"] == "down"


async def test_a_stop_sends_no_end_while_a_task_of_ours_may_be_queued(monkeypatch, hub, no_login):
    log = _scripted_login(monkeypatch, releases=["released 40\n"])
    app, steward = await _stop_world(monkeypatch, hub, on=True, log=log)
    queued = asyncio.get_running_loop().create_future()   # a check no worker has answered: the service may hold it
    pending = SentCheck(future=queued, task_id=str(uuid.uuid4()), sent_at=time.time())
    real = warmth._our_checks
    monkeypatch.setattr(warmth, "_our_checks", lambda a, e, rt, disk: (real(a, e, rt, disk)[0] + [pending], None))
    released: list = []

    async def settle(a, eid, checks, wait_s, deadline, *, fresh=False):
        released.append(len(steward.asked))
        return server._Settled(True, "released 40", ["pending" for _c in checks], False, time.monotonic())

    monkeypatch.setattr(server, "_release_until_settled", settle)
    st = await _stop_endpoint(app)
    assert released == [0] and steward.asked == []                    # no end(): a queued task makes a new block (A4)
    assert st.status != "down"
    queued.cancel()


def test_drained_reads_every_check_and_the_batch_record(monkeypatch):
    loop = asyncio.new_event_loop()
    try:
        from hpc_bridge.context import AppCtx
        from tests.fakes import FakeFacility

        app = AppCtx(facility=FakeFacility(), profile=Profile())
        monkeypatch.setattr(batch, "unknown_note", lambda a: None)
        done = loop.create_future()
        done.set_result({"ok": True})
        open_ = loop.create_future()
        ok, waiting = SentCheck(future=done, task_id="t1"), SentCheck(future=open_, task_id="t2")
        assert server._drained(app, [], None) and server._drained(app, [ok], None)
        assert not server._drained(app, [ok, waiting], None)
        app.resolved_checks["t2"] = "ok"                              # a lookup of this session found it ended
        assert server._drained(app, [ok, waiting], None)
        assert not server._drained(app, [ok], "the record cannot be read")
        monkeypatch.setattr(batch, "unknown_note", lambda a: "a batch submit of unknown fate")
        assert not server._drained(app, [ok], None)
    finally:
        loop.close()


@pytest.mark.slow
async def test_end_blocks_reaches_only_this_endpoints_session_blocks_within_its_budget(monkeypatch, hub, no_login):
    from hpc_bridge.context import AppCtx
    from tests.fakes import FakeFacility

    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.state.endpoint_id = EID
    _on(monkeypatch, app, hub)
    led = batch.ledger_of(app)

    def box(kind, ref, *, answers=True, job="1"):
        m = hub.new_mailbox(kind)
        led.add_steward_box(kind, ref, mailbox=m, why_none=None, exchange=hub.url)
        s = _Steward(hub, m, job=job, answers=answers)
        s.started()
        return s

    mine, kept, other, camp = box("block", f"{EID}/11"), box("block", f"{EID}/22"), box("block", "eid-2/33"), \
        box("campaign", "camp-0123456789ab")
    ended = box("block", f"{EID}/44")
    ended.ending("signal")
    got = await stewards.end_blocks(app, EID, keep=(22,))
    assert got == [mine.agent]
    assert mine.asked == [("end", {})] and kept.asked == other.asked == camp.asked == ended.asked == []
    # a gone steward answers nothing: the call is bounded by the budget, and nothing is concluded
    gone = box("block", f"{EID}/55", answers=False)
    hub.dead.add(gone.agent)
    t0 = time.monotonic()
    assert await stewards.end_blocks(app, EID, keep=(22,), budget_s=1.5) == [mine.agent]
    assert time.monotonic() - t0 < 3.0
    app.stewards = False
    monkeypatch.setattr(batch, "ledger_if_any", lambda a: (_ for _ in ()).throw(AssertionError("read")))
    assert await stewards.end_blocks(app, EID) == []                  # stewards off: not even the ledger is read


async def test_end_goes_only_to_current_stewards_a_silent_one_costs_the_stop_nothing(monkeypatch, hub, no_login):
    """On Slurm a plain scancel kills a block's steward with no `ending`, so every ended block leaves one `up`. A stop
    calls only the stewards its read shows current — heard within SILENT_S before that read — so the dead ones cost it
    nothing (review round 1, P2): one read long ago, and one whose backlog of old heartbeats is read only now."""
    from hpc_bridge.context import AppCtx
    from tests.fakes import FakeFacility

    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.state.endpoint_id = EID
    _on(monkeypatch, app, hub)
    led = batch.ledger_of(app)

    def box(ref: str) -> _Steward:
        m = hub.new_mailbox("block")
        led.add_steward_box("block", ref, mailbox=m, why_none=None, exchange=hub.url)
        return _Steward(hub, m, job="900")

    long_ago = box(f"{EID}/77")
    long_ago.started()
    await stewards.read(app, "block", f"{EID}/77")
    led._con.execute("update steward set last_heard = last_heard - 3600, started_at = started_at - 3600")
    backlog = box(f"{EID}/78")
    old = time.time() - 3600
    backlog.started(t=old)
    backlog.heartbeat(t=old + 30)                                     # its last words, an hour ago, unread till now
    for s in (long_ago, backlog):
        hub.dead.add(s.agent)
    t0 = time.monotonic()
    assert await stewards.end_blocks(app, EID, budget_s=4.0) == []
    assert time.monotonic() - t0 < 1.0                                # not the budget: nobody was called
    assert [c for c in hub.calls if c[1] == "end"] == []
    assert stewards.current(led, "block", f"{EID}/78") == []          # read now, but its own clock says an hour ago
    live = box(f"{EID}/79")
    live.started()
    assert await stewards.end_blocks(app, EID, budget_s=4.0) == [live.agent]
    hub.read_fails = "the exchange is unreachable"                    # a read that failed: nobody is current
    assert stewards.current(led, "block", f"{EID}/79") == [live.agent]
    await stewards.read(app, "block", f"{EID}/79")
    assert stewards.current(led, "block", f"{EID}/79") == []


async def test_a_live_steward_on_a_node_whose_clock_runs_behind_is_still_current(monkeypatch, hub, no_login):
    """Review round 2: `current` skips a dead steward's backlog by its own clock; at 120 s allowed, a live steward on
    a node ~3 min behind ours lost its `end()`. 15 min (HEARD_SKEW_S) of skew still counts it; an hour-old backlog
    does not."""
    from hpc_bridge.context import AppCtx
    from tests.fakes import FakeFacility

    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.state.endpoint_id = EID
    _on(monkeypatch, app, hub)
    led = batch.ledger_of(app)
    for n, behind in ((90, 300), (91, 600)):                          # the node's clock 5 and 10 min behind ours
        m = hub.new_mailbox("block")
        led.add_steward_box("block", f"{EID}/{n}", mailbox=m, why_none=None, exchange=hub.url)
        sw = _Steward(hub, m, job="901")
        sw.started(t=time.time() - behind)
        sw.heartbeat(t=time.time() - behind + 1)
        await stewards.read(app, "block", f"{EID}/{n}")
        assert stewards.current(led, "block", f"{EID}/{n}") == [sw.agent], behind


# ---- campaigns: the key at open, the reads, StewardChannel -------------------------------------------------------------

def _campaign_world(tmp_path):
    from tests.test_campaign_phase3a import _world

    return _world(tmp_path)


@pytest.mark.slow
async def test_a_campaigns_pool_blocks_carry_its_steward_and_flag_off_its_config_as_before(tmp_path, monkeypatch,
                                                                                           hub, no_login):
    from tests.test_campaign_phase3a import _opened

    wires = {}
    for on in (False, True):
        w = _campaign_world(tmp_path / f"w{on}")
        if on:
            _on(monkeypatch, w.app, hub)
        else:
            w.app.stewards = False   # off, explicitly: the default is on (2026-12-16)
        out = await _opened(w.app)
        cid = out.campaign.campaign_id
        camp = batch.ledger_of(w.app).campaign(cid)
        wires[on] = json.loads(camp["uec"])
        box = batch.ledger_of(w.app).steward_box("campaign", cid)
        if not on:
            assert box is None and stewards.KEY not in wires[on]
            continue
        assert box is not None and box["mailbox"] and hub.box_kinds[box["mailbox"]] == "campaign"
        text = stewards.snippet(box["mailbox"], cid, _parse_hhmmss(wires[on]["walltime"]))
        assert wires[on]["worker_init"].startswith(text + "; ")
        assert hub.ended == []
    def strip(d: dict) -> dict:   # (each open's own block request, and its envelope's deadline in --deadline)
        out = {k: v for k, v in d.items() if k not in ("worker_init", "hpcb_block")}
        out["scheduler_options"] = re.sub(r"--deadline=\S+", "--deadline=<its own>", out.get("scheduler_options", ""))
        return out

    assert strip(wires[True]) == strip(wires[False])                  # A3: only worker_init differs


@pytest.mark.slow
async def test_a_campaign_not_recorded_discards_its_stewards_mailbox(tmp_path, monkeypatch, hub, no_login):
    from hpc_bridge.ledger import EnvelopeError
    from tests.test_campaign_phase3a import _open

    w = _campaign_world(tmp_path)
    _on(monkeypatch, w.app, hub)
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
    led = batch.ledger_of(app)
    cid = "camp-" + uuid.uuid4().hex[:12]
    led.add_campaign(cid, facility="fakehpc", endpoint_id=EID, scheduler="slurm", session=app.session_token,
                     owner=batch.owner_of(app), uec={"compute": True}, uec_hash="h", pool={}, terms={},
                     task_walltime_s=60.0, walltime_s=600.0, max_blocks=2, nodes=1, workers_per_node=1,
                     drain_period_s=300.0, max_idletime_s=120.0, deadline=time.time() + 3600, at_deadline="drain",
                     envelope_id=None, job_id=None, block_request=7)
    led.update_campaign(cid, state=state, abort_at=abort_at, blocks_seen=json.dumps(list(blocks_seen)))
    return led.campaign(cid)


async def test_steward_channel_ends_only_once_drained(monkeypatch, hub, tmp_path, no_login):
    w = _campaign_world(tmp_path)
    _on(monkeypatch, w.app, hub)
    camp = _campaign_row(w.app, abort_at=time.time())                 # the abort just now: not drained
    m = hub.new_mailbox("campaign")
    batch.ledger_of(w.app).add_steward_box("campaign", camp["id"], mailbox=m, why_none=None, exchange=hub.url)
    s = _Steward(hub, m, job="501")
    s.started()
    ch = pool.StewardChannel()
    young = await ch.end(w.app, camp)
    assert "not drained" in young.said and s.asked == []
    camp = _campaign_row(w.app, abort_at=time.time() - 2 * pool.SEND_GRACE_S)
    batch.ledger_of(w.app).add_steward_box("campaign", camp["id"], mailbox=m, why_none=None, exchange=hub.url)
    monkeypatch.setattr(Ledger, "campaign_holding", lambda self, cid: [{"batch_id": "b", "idx": 0}])
    held = await ch.end(w.app, camp)
    assert "not drained" in held.said and "hold a slot" in held.said and s.asked == []
    monkeypatch.setattr(Ledger, "campaign_holding", lambda self, cid: [])
    done = await ch.end(w.app, camp)
    assert s.asked == [("end", {})] and "accepted by 1" in done.said


@pytest.mark.parametrize("heard", ["nothing", "ending", "silent"])
async def test_steward_channel_never_closes_a_campaign_on_silence_or_ending_alone(monkeypatch, hub, tmp_path, heard,
                                                                                no_login):
    w = _campaign_world(tmp_path)
    _on(monkeypatch, w.app, hub)
    camp = _campaign_row(w.app, abort_at=time.time() - 2 * pool.SEND_GRACE_S)
    m = hub.new_mailbox("campaign")
    batch.ledger_of(w.app).add_steward_box("campaign", camp["id"], mailbox=m, why_none=None, exchange=hub.url)
    if heard != "nothing":
        s = _Steward(hub, m, job="501")
        s.started()
        if heard == "ending":
            s.ending("end")                                           # ended first-hand, by its own end()
    monkeypatch.setattr(pool, "channel_for", lambda app, c: pool.StewardChannel())
    lst = await pool.StewardChannel().listing(w.app, camp)
    assert lst.exited is None and lst.procs == 0
    if heard == "ending":
        assert lst.ok and lst.jobs == []
    after, _lst, _ended = await pool._abort_step(w.app, camp)
    assert after["state"] == "aborting"                               # never settled, never closed, never `down`


async def test_a_campaigns_stewards_are_read_by_its_own_server_at_most_every_ten_seconds(monkeypatch, hub, tmp_path,
                                                                                        no_login):
    w = _campaign_world(tmp_path)
    _on(monkeypatch, w.app, hub)
    camp = _campaign_row(w.app, state="open")
    m = hub.new_mailbox("campaign")
    batch.ledger_of(w.app).add_steward_box("campaign", camp["id"], mailbox=m, why_none=None, exchange=hub.url)
    live = pool._Live(camp["id"], None, "h")
    await pool._read_stewards(w.app, camp, live)
    await pool._read_stewards(w.app, camp, live)
    assert hub.reads == [m]
    live.steward_read -= pool.STEWARD_READ_EVERY_S
    await pool._read_stewards(w.app, camp, live)
    assert hub.reads == [m, m]
    w.app.stewards = False
    live.steward_read = 0.0
    await pool._read_stewards(w.app, camp, live)
    assert hub.reads == [m, m]                                        # stewards off: no read
    w.app.stewards = True
    await pool._read_stewards(w.app, {**camp, "session": "another"}, live)
    assert hub.reads == [m, m]                                        # another session's campaign: not read here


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


@pytest.mark.slow
async def test_a_campaigns_periodic_read_succeeds_on_an_empty_mailbox_within_its_bound(monkeypatch, hub, tmp_path,
                                                                                     no_login):
    w = _campaign_world(tmp_path)
    _on(monkeypatch, w.app, hub)
    w.app.exchange = _RealTimingRead(w.app.exchange)
    camp = _campaign_row(w.app, state="open")
    m = hub.new_mailbox("campaign")
    led = batch.ledger_of(w.app)
    led.add_steward_box("campaign", camp["id"], mailbox=m, why_none=None, exchange=hub.url)
    t0 = time.monotonic()
    await pool._read_stewards(w.app, camp, pool._Live(camp["id"], None, "h"))
    took = time.monotonic() - t0
    box = led.steward_box("campaign", camp["id"])
    assert box["read_at"] is not None and box["read_error"] is None   # (at 1 s it could never succeed: review P1)
    assert took <= pool.STEWARD_READ_S + 0.5                          # what a tick spends on it, at most


def test_the_install_prunes_what_block_stewards_leave():
    from hpc_bridge import node_install

    cmd = node_install.install_cmd({"exchange": "https://exchange.example.invalid"})
    assert node_install.PRUNE_JOBS in cmd and cmd.endswith("echo HPCB_CP_READY")
    assert '"$d/jobs" -mindepth 1 -maxdepth 1 -mtime +7' in node_install.PRUNE_JOBS


def test_a_handoff_never_takes_a_steward_key_from_its_caller():
    from hpc_bridge import handoff

    assert stewards.KEY in handoff.RESERVED


def test_the_templates_are_the_ones_the_snippet_was_checked_against():
    assert "worker_init: {{ worker_init | default(@@WORKER_INIT@@) }}" in remote._SLURM_TEMPLATE
    assert "worker_init: {{ worker_init | default(@@WORKER_INIT@@) }}" in remote._PBS_TEMPLATE
