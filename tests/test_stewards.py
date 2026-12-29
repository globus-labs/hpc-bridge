"""Stewards, hpc-bridge's side, for `submit_job` jobs on SSH routes (vault `Planned/Stewards.md`, step 3;
`Modules/stewards.md`). Written failing first: the module and its seams did not exist on refactor/node-roles (4d673e7).

What is pinned, per the design's rules (§1) and its unit items for jobs (§11):
- R1: one flag, read only by `config.stewards()`, default `config.STEWARDS_DEFAULT` (on, since 2026-12-16; 0 turns it
  off), carried as AppCtx.stewards;
- R2/R3: "no steward" is first-class — with the flag off no row is written and job.sh is byte for byte what it was;
  with it on, every placement can answer none (each `why_none`); steward evidence never moves a job or envelope row;
- R4: the affected tests run under both settings (`flag`);
- R5: no product wording says "opt-in" or "experimental", and no answer names the flag;
- §4/§5: one mailbox per record; `read_events` with the dedup by (agent, seq); `close_ended` idempotent and after a
  restart;
- §6: each evidence value and its words — first-hand "running"/"exited"/"ending", silence only after a read that
  succeeded, and never `down`, ended or lost on silence;
- §7: placement's order and bound; the footprint rule; the job.sh lines (bash -n, no token; under bash: the 15 s wait
  only after `steward.up`, the payload runs when the steward fails);
- §8: the token from the login (scope with the flag on), or handed in (`stewards.hand_token`), only in the 0600 file.

The world: the free login shape is this machine's bash with a fake Slurm on its PATH (tests/fake_sched.py), the stub
`uv` of tests/swarm_world.py (the node program's install), and its FakeExchange (the record's mailbox, the stewards'
events, posted by a FakeSteward). Nothing reaches a network, Globus or a real scheduler.
"""
from __future__ import annotations

import asyncio
import os
import re
import shutil
import stat
import subprocess
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

from hpc_bridge import config, governance, login, node_install, sched_jobs, server, stewards, swarm_sched
from hpc_bridge.ledger import Ledger, Owner
from hpc_bridge.models import PartitionShape
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from tests.fake_sched import FakeSched
from tests.fakes import FakeFacility
from tests.support import node_home
from tests.swarm_world import EID, FakeClock, FakeExchange, LoginRunner, _stubs

BASH = shutil.which("bash")
pytestmark = [pytest.mark.skipif(BASH is None, reason="needs bash")]

WHOLE = PartitionShape(name="main", kind="whole_node", cores=4, memory_gb=16.0, billing={"cpu": 1.0})
SLICED = PartitionShape(name="shared", kind="per_core", cores=4, memory_gb=16.0, mem_per_core_mb=1024,
                        billing={"cpu": 1.0})
TOKEN = "xchg-access-token-for-the-tests-0123456789abcdef"   # never in a script, a command or an answer
HOUR = 3600.0
STEWARD_MARKS = ("__hpcb_sw", "__hpcb_t0", "--role steward", "steward.up", "steward.log")


# ---- the world ------------------------------------------------------------------------------------------------------

def _world(tmp: Path, *, on: bool, node_exchange: str | None = None, exchange: FakeExchange | None = None,
           clock: FakeClock | None = None) -> SimpleNamespace:
    sched = FakeSched(tmp / "sched", user="u")
    home = tmp / "home"
    home.mkdir(parents=True, exist_ok=True)
    f = FakeFacility()
    f.workers = 1
    f.profile = SimpleNamespace(scheduler="slurm", scheduler_options=None, node_proxy=None, node_exchange=node_exchange)
    f.partitions = [WHOLE, SLICED]
    f.account_required = False
    app = AppCtx(facility=f, profile=Profile(), stewards=on)
    app.state.endpoint_id = EID
    app.machine = "fakehpc"
    app.scratch_root = str(tmp / "scratch")
    app.batch_autoloop = False
    clock = clock or FakeClock()
    w = SimpleNamespace(tmp=tmp, sched=sched, home=home, app=app, stubs=_stubs(tmp), clock=clock)
    w.login = LoginRunner(w)
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: w.login
    w.exchange = exchange or FakeExchange(clock)
    app.exchange = w.exchange.view()
    return w


@pytest.fixture(params=[False, True], ids=["stewards-off", "stewards-on"])
def flag(request):
    """R4: the affected tests run with stewards off and on."""
    return request.param


@pytest.fixture
def no_login(monkeypatch):
    """No hpc-bridge login on this machine holds the exchange's scope: login.exchange_token gives none."""
    calls: list[int] = []

    def none(app_factory=None):   # no token
        calls.append(1)

    monkeypatch.setattr(login, "exchange_token", none)
    return calls


@pytest.fixture
def w(tmp_path, flag, monkeypatch, no_login):
    """Stewards per `flag`; with them on, a token handed in (the live seam), good for 48 h."""
    w = _world(tmp_path, on=flag)
    monkeypatch.setattr(stewards, "_now", w.clock)
    if flag:
        stewards.hand_token(w.app, TOKEN, w.clock.t + 48 * HOUR)
    return w


@pytest.fixture
def on(tmp_path, monkeypatch, no_login):
    """Stewards on, a token handed in."""
    w = _world(tmp_path, on=True)
    monkeypatch.setattr(stewards, "_now", w.clock)
    stewards.hand_token(w.app, TOKEN, w.clock.t + 48 * HOUR)
    return w


async def _submit(app, **kw):
    kw.setdefault("command", "echo hello")
    kw.setdefault("partition", "main")
    kw.setdefault("walltime", "01:00:00")
    out = await server._submit_job(app, **kw)
    if out.phase == "needs_confirmation":
        out = await server._submit_job(app, confirm_spend=True, **kw)
    assert out.phase in ("queued", "running"), out
    return out


def _script(w, job_id: str) -> str:
    return (Path(w.app.scratch_root) / "jobs" / job_id / "job.sh").read_text()


def _led(w) -> Ledger:
    from hpc_bridge import ledger_session

    return ledger_session.ledger_of(w.app)


def _box(w, job_id: str) -> dict | None:
    return _led(w).steward_box("job", job_id)


def _rows(w) -> int:
    return int(_led(w)._con.execute("select count(*) from steward_box").fetchone()[0])


# ---- R1: one flag, read once ---------------------------------------------------------------------------------------

@pytest.mark.parametrize("value", ["1", "true", "YES", "on"])
def test_a_truthy_flag_turns_stewards_on(monkeypatch, value):
    monkeypatch.setenv("HPC_BRIDGE_STEWARDS", value)
    assert config.stewards() is True


@pytest.mark.parametrize("value", [None, ""])
def test_unset_or_empty_is_the_default_and_the_default_is_on(monkeypatch, capsys, value):
    if value is None:
        monkeypatch.delenv("HPC_BRIDGE_STEWARDS", raising=False)
    else:
        monkeypatch.setenv("HPC_BRIDGE_STEWARDS", value)
    assert config.stewards() is config.STEWARDS_DEFAULT is True
    assert capsys.readouterr().err == ""


@pytest.mark.parametrize("value", ["0", "false", "No", "off"])
def test_a_falsy_flag_turns_stewards_off(monkeypatch, capsys, value):
    monkeypatch.setenv("HPC_BRIDGE_STEWARDS", value)
    assert config.stewards() is False
    assert capsys.readouterr().err == ""


def test_an_invalid_flag_is_the_default_said_on_stderr_once_per_process(monkeypatch, capsys):
    monkeypatch.setattr(config, "_SAID_INVALID", set())
    monkeypatch.setenv("HPC_BRIDGE_STEWARDS", "maybe")
    assert config.stewards() is config.STEWARDS_DEFAULT
    assert "'maybe'" in capsys.readouterr().err
    assert config.stewards() is config.STEWARDS_DEFAULT   # read again: said no more
    assert capsys.readouterr().err == ""


def test_the_default_is_the_one_constant_and_an_app_carries_it(monkeypatch):
    """An AppCtx built without `stewards=` (a test's, a tool's) reads the flag as the server would: unset is the
    constant (on), and 0 turns it off there too — so CI's leg with HPC_BRIDGE_STEWARDS=0 runs every test-built app off
    (the review of #390, 5)."""
    assert config.STEWARDS_DEFAULT is True
    monkeypatch.delenv("HPC_BRIDGE_STEWARDS", raising=False)
    assert AppCtx(facility=FakeFacility(), profile=Profile()).stewards is config.STEWARDS_DEFAULT
    monkeypatch.setenv("HPC_BRIDGE_STEWARDS", "0")
    assert AppCtx(facility=FakeFacility(), profile=Profile()).stewards is False
    monkeypatch.setenv("HPC_BRIDGE_STEWARDS", "1")
    assert AppCtx(facility=FakeFacility(), profile=Profile()).stewards is True


@pytest.mark.parametrize("on", [False, True])
def test_a_stop_of_an_earlier_endpoint_takes_the_sessions_flags(on):
    """The scratch context a stop of an earlier session's endpoint binds (earlier._scratch) is the session's, flags
    included: with the default on, a session started with HPC_BRIDGE_STEWARDS=0 must not get steward calls there."""
    from hpc_bridge import earlier

    app = AppCtx(facility=FakeFacility(), profile=Profile(), stewards=on, telemetry=on)
    scratch = earlier._scratch(app, FakeFacility(), EID, "fakehpc")
    assert (scratch.stewards, scratch.telemetry) == (on, on)


# ---- with stewards on by default, the unit tier still reaches no hosted service (R4; tests/conftest.py) --------------

def test_the_unit_tier_refuses_and_records_a_lookup_of_the_hosted_exchange_or_globus():
    import socket

    from tests import conftest

    before = len(conftest._HOSTED_LOOKED_UP)
    try:
        for host in ("exchange.academy-agents.org", "auth.globus.org", "AUTH.GLOBUS.ORG."):
            with pytest.raises(socket.gaierror, match="never reaches"):
                socket.getaddrinfo(host, 443)
        assert [h for h, _ in conftest._HOSTED_LOOKED_UP[before:]] == [
            "exchange.academy-agents.org", "auth.globus.org", "auth.globus.org"]
        assert all(t.endswith("test_the_unit_tier_refuses_and_records_a_lookup_of_the_hosted_exchange_or_globus")
                   for _, t in conftest._HOSTED_LOOKED_UP[before:])
        assert conftest._hosted("notglobus.org") is None and conftest._hosted("127.0.0.1") is None
        assert conftest._hosted(None) is None and conftest._hosted(b"search.api.globus.org") == "search.api.globus.org"
    finally:
        del conftest._HOSTED_LOOKED_UP[before:]   # this test's own: the session's check is for every other test


async def test_with_the_default_on_a_test_built_app_places_no_steward_and_reaches_no_network(monkeypatch):
    """An AppCtx a test builds takes the default — stewards and telemetry on — so it places stewards. With no token
    handed in, the real refresh from the login (login.exchange_token) reads the test's own scratch token store, which
    holds no exchange scope: `no_exchange_consent`, no mailbox, never a prompt (no consent flow: nothing asked) — and
    nothing looked up (the guard would fail the session)."""
    for k in ("HPC_BRIDGE_EXCHANGE_URL", "HPC_BRIDGE_EXCHANGE_SCOPE", "HPC_BRIDGE_STEWARD_TEST_TOKEN_S",
              "HPC_BRIDGE_STEWARDS", "HPC_BRIDGE_TELEMETRY"):
        monkeypatch.delenv(k, raising=False)   # the default, whatever leg of CI runs it
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    assert app.stewards and app.telemetry
    app.state.endpoint_id = EID
    got = await stewards.place(app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    assert got == stewards.Placement(None, "no_exchange_consent") and not app.exchange_note
    assert app.exchange is None   # never connected
    # ...and a mailbox an earlier session made, read with no token: one line of why, no call, no prompt (#378's B1)
    from hpc_bridge import exchange, ledger_session

    led = ledger_session.ledger_of(app)
    led.add_steward_box("job", "job-0123456789ac", mailbox=str(uuid.uuid4()), why_none=None, now=time.time(),
                        exchange=exchange.DEFAULT_URL)
    assert await stewards.read(app, "job", "job-0123456789ac") is False
    assert led.steward_box("job", "job-0123456789ac")["read_error"] == ("not read: no exchange token here "
                                                                       "(no_exchange_consent)")
    assert app.exchange is None


async def test_with_stewards_off_a_record_an_earlier_stewards_on_server_left_is_neither_read_nor_asked(tmp_path,
                                                                                                         no_login):
    """The review of #390, 4: a server started with stewards off reaches no steward — not even one an earlier,
    stewards-on server placed: status(job-…)'s look reads no mailbox and asks no `status()`. Its one exchange call is
    the close of a mailbox whose record the scheduler says ended (close_ended), as documented."""
    w = _world(tmp_path, on=False)
    stewards.hand_token(w.app, TOKEN, time.time() + 48 * HOUR)   # a token there: only the flag keeps it from reading
    box = w.exchange.new_mailbox("job")
    _led(w).add_steward_box("job", "job-0123456789ab", mailbox=box, why_none=None, now=time.time(),
                            exchange=w.exchange.url)
    w.exchange.steward(box, host="a001", job="4242", scheduler="slurm", record="job-0123456789ab").started()
    got = await stewards.look(w.app, "job", "job-0123456789ab", live=True, running=True)
    assert got == {} and w.exchange.reads == [] and w.exchange.calls == []
    assert w.exchange.boxes[box]                      # what the steward sent is still waiting, untouched


async def test_a_background_loop_whose_cancel_was_swallowed_ends_instead_of_waiting_out_its_tick(monkeypatch):
    """Python 3.11's `asyncio.wait_for` (and `shield` under it) swallows a cancel that lands just as its future
    finishes, and a shutdown — a server's, or a test's event loop — cancels each task once. Found when stewards went on
    by default: every test's loop teardown on 3.11 then waited out the telemetry reads' 60 s or the rotation's 15 min.
    Simulated on any Python: each loop's pass swallows the cancel as 3.11 does; both loops still end at once."""
    from hpc_bridge import ledger_session, telemetry

    async def swallowing(*_a, **_k):
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            return "rotated"   # 3.11's wait_for: the result its finished future had, the cancel lost

    monkeypatch.setattr(stewards, "rotate", swallowing)
    monkeypatch.setattr(telemetry, "read_once", swallowing)
    monkeypatch.setattr(ledger_session, "ledger_if_any", lambda a: SimpleNamespace(live_steward_boxes=lambda: [{"ref": "x"}]))
    app = AppCtx(facility=FakeFacility(), profile=Profile(), stewards=True, telemetry=True)
    stewards.ensure_rotation(app)                       # starts both: the rotation and the telemetry's reads
    loops = {stewards.local(app).rotation, stewards.local(app).telemetry}
    assert None not in loops and len(loops) == 2
    await asyncio.sleep(0.05)                           # each is inside its pass
    for t in loops:
        t.cancel()
    done, _ = await asyncio.wait(loops, timeout=2.0)
    assert done == loops                                # never asleep for its next tick


@pytest.mark.parametrize(("value", "want"), [(None, "True"), ("", "True"), ("1", "True"), ("0", "False"),
                                             ("off", "False")])
def test_the_server_reads_the_flag_once_when_it_starts(value, want):
    """The real start: a fresh interpreter imports the server and builds its app through the lifespan."""
    env = {k: v for k, v in os.environ.items() if k != "HPC_BRIDGE_STEWARDS"}
    if value is not None:
        env["HPC_BRIDGE_STEWARDS"] = value
    env["PYTHONPATH"] = str(Path(server.__file__).resolve().parents[1])
    code = ("import asyncio; from hpc_bridge import server\n"
            "async def main():\n"
            "    async with server.lifespan(server.mcp) as session:\n"
            "        app = session.app\n"
            "        print(server.STEWARDS, app.stewards)\n"
            "asyncio.run(main())")
    p = subprocess.run([sys_executable(), "-c", code], capture_output=True, text=True, env=env, timeout=120)
    assert p.returncode == 0, p.stderr[-2000:]
    assert p.stdout.strip().splitlines()[-1] == f"{want} {want}", p.stdout


@pytest.mark.parametrize(("set_", "want"), [
    ({}, "True True True False True"),                                                # the default: both on
    ({"HPC_BRIDGE_STEWARDS": "0"}, "False True False False True"),                    # turns both off
    ({"HPC_BRIDGE_TELEMETRY": "0"}, "True False False False True"),                   # turns telemetry off alone
    ({"HPC_BRIDGE_STEWARDS": "0", "HPC_BRIDGE_TELEMETRY": "0"}, "False False False False True"),
])
def test_stewards_and_telemetry_are_on_by_default_and_each_0_turns_them_off(set_, want):
    """The user's decision of 2026-12-16: both on for every user. The real start, in a fresh interpreter with neither
    variable inherited: the server's two flags, whether telemetry runs (it rides the stewards), whether the Globus
    login asks for the hosted exchange's scope — never, whatever the flags: that consent is optional, a login of its
    own (vault `Planned/Stewards.md` §8, B, 2026-12-17) — and whether that consent's flow asks it."""
    env = {k: v for k, v in os.environ.items() if k not in ("HPC_BRIDGE_STEWARDS", "HPC_BRIDGE_TELEMETRY",
                                                            "HPC_BRIDGE_EXCHANGE_URL", "HPC_BRIDGE_EXCHANGE_SCOPE")}
    env.update(set_, PYTHONPATH=str(Path(server.__file__).resolve().parents[1]))
    code = ("import asyncio; from hpc_bridge import exchange, login, server, telemetry\n"
            "async def main():\n"
            "    async with server.lifespan(server.mcp) as session:\n"
            "        app = session.app\n"
            "        asks = exchange.exchange_scope()[0] in login.required_scopes()\n"
            "        apart = app.exchange_flow.exchange and app.exchange_flow is not app.login_flow\n"
            "        print(server.STEWARDS, server.TELEMETRY, telemetry.on(app), asks, apart)\n"
            "asyncio.run(main())")
    p = subprocess.run([sys_executable(), "-c", code], capture_output=True, text=True, env=env, timeout=120)
    assert p.returncode == 0, p.stderr[-2000:]
    assert p.stdout.strip().splitlines()[-1] == want, p.stdout


def sys_executable() -> str:
    import sys

    return sys.executable


def test_only_config_reads_the_variable():
    """R1 and R5: the variable's name is in config.py alone among the product's files — nothing else reads it, and no
    answer can name it."""
    src = Path(server.__file__).resolve().parent
    named = sorted(str(p.relative_to(src)) for p in src.rglob("*") if p.is_file() and p.suffix in (".py", ".sh", ".md",
                                                                                                   ".yaml", ".json")
                   and "HPC_BRIDGE_STEWARDS" in p.read_text(errors="replace"))
    assert named == ["config.py"], named


# ---- R5: the words ---------------------------------------------------------------------------------------------------

_BANNED = re.compile(r"opt-in|opt in|experimental|HPC_BRIDGE_STEWARDS|lease|dead-man|heartbeat lost", re.I)


def test_no_steward_wording_says_opt_in_or_experimental_or_names_the_flag():
    text = Path(stewards.__file__).read_text()
    assert not re.search(r"opt-in|experimental|HPC_BRIDGE_STEWARDS", text, re.I)
    led_rows = [stewards.Evidence(v, host="a001", since=1.0, at=2.0, read_at=3.0, rc=3, reason=r, earlier=x,
                                  answered=a)
                for v in stewards.EVIDENCE for r in (None, *stewards.REASONS) for x in (False, True)
                for a in (False, True)]
    for e in led_rows:
        for sched in stewards.SCHED:
            said = stewards.words([e], sched=sched)
            assert not _BANNED.search(said), said


# ---- placement (§7) ---------------------------------------------------------------------------------------------------

async def test_with_stewards_off_placement_writes_nothing_and_reaches_nothing(tmp_path, monkeypatch, no_login):
    w = _world(tmp_path, on=False)
    got = await stewards.place(w.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    assert got == stewards.Placement()
    assert _rows(w) == 0 and w.login.commands == [] and w.login.functions == [] and w.exchange.boxes == {}
    assert no_login == []


async def test_a_placement_installs_writes_the_token_and_makes_the_records_mailbox(on):
    got = await stewards.place(on.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    assert got.why_none is None and str(uuid.UUID(got.mailbox)) == got.mailbox, got
    assert got.mailbox in on.exchange.boxes and on.exchange.box_kinds[got.mailbox] == "job"   # hpcb-job-…
    box = _box(on, "job-0123456789ab")
    assert box["mailbox"] == got.mailbox and box["why_none"] is None and box["exchange"] == on.exchange.url
    # the install, in the stewards' own login session (never Jobs mode's internal one)
    home = on.home / node_install.COUNTERPART_DIR
    assert node_home.recorded(on.home).exists() and (home / "counterpart.json").exists()
    sessions = {d.name for d in (Path(on.app.scratch_root) / "sessions").iterdir()}
    assert stewards.STEWARD_SESSION in sessions, sessions
    # the token: in the 0600 file, by a function task alone — never in a command's text
    cred = home / "credential"
    assert cred.read_text().strip() == TOKEN and stat.S_IMODE(cred.stat().st_mode) == 0o600
    # (the first install on a home uploads its files first: one more function task, the files its arguments)
    assert [f[0] for f in on.login.functions] == ["lay_down", "write_secret"]
    assert all(TOKEN not in c for c in on.login.commands)


async def test_a_second_placement_reuses_the_install_and_writes_the_credential_again(on):
    await stewards.place(on.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    n, sent = len(on.login.commands), len(on.login.functions)
    got = await stewards.place(on.app, "job", "job-0123456789ac", walltime_s=2 * HOUR, footprint_ok=True)
    assert got.mailbox is not None and got.mailbox != _box(on, "job-0123456789ab")["mailbox"]   # one per record
    assert len(on.login.commands) == n                                   # no second install
    assert [f[0] for f in on.login.functions[sent:]] == ["write_secret"]   # one function task: no upload again


async def test_a_swarms_credential_write_is_written_over_by_the_next_placement(on):
    """The credential is ONE file per facility home: a swarm's submit writes its own, shorter-lived token there
    (swarm_sched.lay_down), which a placement's memory cannot see — so every placement writes its own."""
    await stewards.place(on.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    cred = on.home / node_install.COUNTERPART_DIR / "credential"
    await node_install.write_credential(on.app, "swarm-credential-good-for-2-hours")
    got = await stewards.place(on.app, "job", "job-0123456789ac", walltime_s=20 * HOUR, footprint_ok=True)
    assert got.mailbox is not None and cred.read_text().strip() == TOKEN


async def _both_steps(on, monkeypatch, *, write=None, make=None, answer=None) -> None:
    """A warm placement (the node program installed), then `write` and `make` awaited before a placement's credential is
    written and its mailbox made, and `answer` before the exchange says that it made it."""
    await stewards.place(on.app, "job", "job-0000000000aa", walltime_s=HOUR, footprint_ok=True)
    real_write, real_make = node_install.write_credential, on.exchange.new_mailbox

    async def writes(app, tok, expires_at=None):
        if write is not None:
            await write()
        return await real_write(app, tok, expires_at)

    async def makes(kind: str = "swarm") -> str:
        if make is not None:
            await make()
        box = real_make(kind)
        if answer is not None:
            await answer()
        return box

    monkeypatch.setattr(node_install, "write_credential", writes)
    on.exchange.new_mailbox = makes


async def _hangs() -> None:
    await asyncio.sleep(3600)


async def _settled(app) -> None:
    """What the placement left to the server is done."""
    for _ in range(1000):
        if not app.reconciler.running("record's mailbox") and not app.reconciler.running("end of an unused mailbox"):
            return
        await asyncio.sleep(0.01)
    raise AssertionError(app.reconciler.running())


async def test_a_placement_writes_the_credential_and_makes_the_mailbox_side_by_side(on, monkeypatch):
    """Each is a round trip of a second or more, and neither needs the other."""
    writing, making = asyncio.Event(), asyncio.Event()

    async def write() -> None:   # (one after the other, the first of the two waits here for ever)
        writing.set()
        await making.wait()

    async def make() -> None:
        making.set()
        await writing.wait()

    await _both_steps(on, monkeypatch, write=write, make=make)
    cred = on.home / node_install.COUNTERPART_DIR / "credential"
    cred.unlink()
    got = await stewards.place(on.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    assert got.why_none is None and got.mailbox in on.exchange.boxes, got
    assert cred.read_text().strip() == TOKEN
    await _settled(on.app)
    assert on.exchange.ended == []


@pytest.mark.parametrize("first", ["credential", "mailbox"])   # which of the two is over first
@pytest.mark.parametrize(("fails", "why", "counted"), [
    ("credential", "install_failed", 0),   # the mailbox was made: the exchange works, and its breaker closes
    ("mailbox", "mailbox", 3),
    ("both", "install_failed", 2)])        # (a laptop with no network: said of the login node, not of the exchange)
async def test_a_placements_failure_is_said_and_counted_as_if_the_mailbox_came_second(
        on, monkeypatch, fails, why, counted, first):
    over = asyncio.Event()

    async def step(name: str) -> None:
        if name != first:
            await over.wait()
        else:   # (once this turn is over: the other then goes on)
            asyncio.get_running_loop().call_later(0.05, over.set)
        if fails in (name, "both"):
            raise ConnectionError(f"the {name} step failed")

    await _both_steps(on, monkeypatch, write=lambda: step("credential"), make=lambda: step("mailbox"))
    before, loc = dict(on.exchange.boxes), stewards.local(on.app)
    loc.exchange_failures, loc.exchange_failed_at = stewards.BREAKER_FAILURES - 1, on.clock.t   # one more opens it
    cred = on.home / node_install.COUNTERPART_DIR / "credential"
    cred.unlink()
    got = await stewards.place(on.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    assert got == stewards.Placement(None, why), got
    assert (_box(on, "job-0123456789ab")["mailbox"], _box(on, "job-0123456789ab")["why_none"]) == (None, why)
    await _settled(on.app)
    assert loc.exchange_failures == counted and stewards._breaker_open(on.app) is (counted == 3)
    assert cred.exists() is (fails == "mailbox")
    assert on.exchange.boxes == before and len(on.exchange.ended) == (fails == "credential")   # none left there


async def test_a_credential_that_was_not_written_is_said_at_once_though_the_exchange_hangs(on, monkeypatch):
    async def refused() -> None:
        raise ConnectionError("the login node is out")

    await _both_steps(on, monkeypatch, write=refused, make=_hangs)
    monkeypatch.setattr(stewards, "CALL_TIMEOUT_S", 1.0)
    got = await stewards.place(on.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    assert got == stewards.Placement(None, "install_failed") and on.app.reconciler.running("record's mailbox")
    await _settled(on.app)                                     # its whole call and no answer: still not the exchange's
    assert stewards.local(on.app).exchange_failures == 0


@pytest.mark.parametrize(("cut", "at"), [("budget", "credential"), ("cancel", "credential"), ("cancel", "mailbox")])
async def test_a_placement_that_is_cut_off_leaves_no_mailbox(on, monkeypatch, cut, at):
    """Cut off by its budget, or stopped while the exchange has made the mailbox and its answer is still on the way."""
    made, answered = asyncio.Event(), asyncio.Event()

    async def answer() -> None:
        made.set()
        await answered.wait()

    await _both_steps(on, monkeypatch, write=_hangs if at == "credential" else None, answer=answer)
    before = dict(on.exchange.boxes)
    if cut == "budget":
        monkeypatch.setattr(stewards, "PLACE_BUDGET_S", 2.0)
    placing = asyncio.ensure_future(
        stewards.place(on.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True))
    await asyncio.wait_for(made.wait(), 10)
    if cut == "budget":
        answered.set()
        assert await placing == stewards.Placement(None, "install_failed")
    else:
        if at == "mailbox":
            while on.app.reconciler.running("write of the nodes' credential"):
                await asyncio.sleep(0.01)
        placing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await placing
        assert on.exchange.boxes != before
        answered.set()
    await _settled(on.app)
    assert len(on.exchange.ended) == 1 and on.exchange.boxes == before
    assert stewards.local(on.app).exchange_failures == 0


@pytest.mark.parametrize("kind", ["block", "campaign"])
async def test_a_block_or_campaign_under_the_footprint_rule_is_small(on, kind):
    """A block's steward is a process of its own (its worker_init): under the rule, none (`small`)."""
    got = await stewards.place(on.app, kind, "ref-0123456789ab", walltime_s=HOUR, footprint_ok=False)
    assert got == stewards.Placement(None, "small")
    assert on.login.commands == [] and on.exchange.boxes == {}


async def test_a_job_under_the_footprint_rule_gets_a_steward_it_may_not_carry_the_nodes_process_for(on):
    """Step 6: a job's steward is an agent of its node's ONE shared process (~0.09 MB), so a job under the rule still
    gets one — its mailbox — but may not carry that process (~80 MB, charged to the job it runs in): `may_host`."""
    small = await stewards.place(on.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=False)
    big = await stewards.place(on.app, "job", "job-0123456789ac", walltime_s=HOUR, footprint_ok=True)
    assert small.mailbox is not None and small.why_none is None and small.may_host is False, small
    assert big.mailbox is not None and big.may_host is True, big
    assert _box(on, "job-0123456789ab")["mailbox"] == small.mailbox


async def test_nodes_that_cannot_reach_the_exchange_get_no_steward(tmp_path, monkeypatch, no_login):
    w = _world(tmp_path, on=True, node_exchange="none")
    stewards.hand_token(w.app, TOKEN, time.time() + 48 * HOUR)
    got = await stewards.place(w.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    assert got == stewards.Placement(None, "unreachable") and w.login.commands == []


@pytest.mark.parametrize("known", ["direct", "proxy", None])
async def test_known_or_unknown_reach_is_tried(tmp_path, monkeypatch, no_login, known):
    w = _world(tmp_path, on=True, node_exchange=known)
    stewards.hand_token(w.app, TOKEN, time.time() + 48 * HOUR)
    got = await stewards.place(w.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    assert got.mailbox is not None, got


async def test_no_exchange_token_is_no_exchange_consent(tmp_path, monkeypatch, no_login):
    w = _world(tmp_path, on=True)
    got = await stewards.place(w.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    assert got == stewards.Placement(None, "no_exchange_consent") and no_login == [1]
    assert w.login.commands == [] and w.exchange.boxes == {}


async def test_a_token_that_would_not_outlive_the_job_by_an_hour_is_token_short(on):
    stewards.hand_token(on.app, TOKEN, on.clock.t + 1.5 * HOUR)
    got = await stewards.place(on.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    assert got == stewards.Placement(None, "token_short")
    got = await stewards.place(on.app, "job", "job-0123456789ac", walltime_s=0.25 * HOUR, footprint_ok=True)
    assert got.mailbox is not None


async def test_the_login_gives_the_token_when_none_was_handed_in(tmp_path, monkeypatch):
    w = _world(tmp_path, on=True)
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: ("from-login-token-abc", time.time() + 48 * HOUR))
    got = await stewards.place(w.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    assert got.mailbox is not None
    assert (w.home / node_install.COUNTERPART_DIR / "credential").read_text().strip() == "from-login-token-abc"
    assert w.exchange.adopted[-1] == "from-login-token-abc"   # the server's own client takes it too


async def test_a_token_handed_to_place_is_used(tmp_path, monkeypatch, no_login):
    w = _world(tmp_path, on=True)
    got = await stewards.place(w.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True,
                               token=("handed-token-xyz", time.time() + 48 * HOUR))
    assert got.mailbox is not None and no_login == []
    assert (w.home / node_install.COUNTERPART_DIR / "credential").read_text().strip() == "handed-token-xyz"
    assert "handed-token-xyz" not in repr(w.app) and "handed-token-xyz" not in repr(stewards.local(w.app))


async def test_an_exchange_with_no_auth_needs_no_token(tmp_path, monkeypatch, no_login):
    monkeypatch.setenv("HPC_BRIDGE_EXCHANGE_URL", "http://127.0.0.1:9/v1")   # one of the user's own, no scope set
    monkeypatch.delenv("HPC_BRIDGE_EXCHANGE_SCOPE", raising=False)
    w = _world(tmp_path, on=True)
    got = await stewards.place(w.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    assert got.mailbox is not None and no_login == []
    assert [f[0] for f in w.login.functions] == ["lay_down"]     # its files alone: no credential is written
    assert not (node_home.root(w.home) / "credential").exists()


async def test_an_install_still_running_is_installing_and_the_next_placement_waits_on_the_same_call(on, monkeypatch):
    calls, gate = [], asyncio.Event()

    async def slow(app, url, session):
        calls.append(session)
        assert not app.lock.locked()   # never under app.lock
        await gate.wait()   # then installed (None)

    monkeypatch.setattr(swarm_sched, "install", slow)
    monkeypatch.setattr(stewards, "PLACE_BUDGET_S", 0.3)
    got = await stewards.place(on.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    assert got == stewards.Placement(None, "installing")
    got = await stewards.place(on.app, "job", "job-0123456789ac", walltime_s=HOUR, footprint_ok=True)
    assert got == stewards.Placement(None, "installing")
    gate.set()
    monkeypatch.setattr(stewards, "PLACE_BUDGET_S", 30.0)   # (this one goes on to write the credential, by a real shell)
    got = await stewards.place(on.app, "job", "job-0123456789ad", walltime_s=HOUR, footprint_ok=True)
    assert got.mailbox is not None
    assert calls == [stewards.STEWARD_SESSION]   # one install, never a second copy beside it


async def test_an_install_past_the_sync_wait_is_installing(on, monkeypatch):
    async def running(app, url, session):
        return "running", "its install, task t-1, is still running there"

    monkeypatch.setattr(swarm_sched, "install", running)
    got = await stewards.place(on.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    assert got == stewards.Placement(None, "installing")


async def test_a_failed_install_is_install_failed(on):
    (on.home / ".github_needs_proxy").write_text("")   # the stub uv can get no Python: HPCB_CP_FAILED
    got = await stewards.place(on.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    assert got == stewards.Placement(None, "install_failed")
    assert [f[0] for f in on.login.functions] == ["lay_down"] and on.exchange.boxes == {}   # no credential, no mailbox


async def test_a_credential_that_could_not_be_written_is_install_failed(on, monkeypatch):
    async def refused(app, tok):
        raise RuntimeError("the function task failed")

    monkeypatch.setattr(node_install, "write_credential", refused)
    got = await stewards.place(on.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    assert got == stewards.Placement(None, "install_failed")
    await _settled(on.app)
    assert on.exchange.boxes == {}


async def test_a_mailbox_that_could_not_be_made_is_mailbox(on):
    on.exchange.mailbox_fails = "the exchange is unreachable"
    got = await stewards.place(on.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    assert got == stewards.Placement(None, "mailbox")


async def test_the_whole_placement_is_bounded(on, monkeypatch):
    async def hangs(app, url, session):
        await asyncio.sleep(3600)

    monkeypatch.setattr(swarm_sched, "install", hangs)
    monkeypatch.setattr(stewards, "PLACE_BUDGET_S", 0.2)
    t0 = time.monotonic()
    got = await stewards.place(on.app, "job", "job-0123456789ab", walltime_s=HOUR, footprint_ok=True)
    assert time.monotonic() - t0 < 2.0 and got.why_none == "installing"
    for task in stewards.local(on.app).install.values():
        task.cancel()


@pytest.mark.parametrize(("kw", "ok"), [
    ({"whole_node": True, "memory_gb": None, "cores": None, "shape": None}, True),     # whole nodes
    ({"whole_node": False, "memory_gb": 1.5, "cores": 1, "shape": SLICED}, True),      # 1536 MB stated
    ({"whole_node": False, "memory_gb": 1.4, "cores": 1, "shape": SLICED}, False),     # 1434 MB
    ({"whole_node": False, "memory_gb": None, "cores": 2, "shape": SLICED}, True),     # 2 cores × 1024 MB a core
    ({"whole_node": False, "memory_gb": None, "cores": 1, "shape": SLICED}, False),    # 1024 MB
    ({"whole_node": False, "memory_gb": None, "cores": 2, "shape": None}, False),      # unknown: small
])
def test_the_footprint_rule_of_a_blocks_own_process(kw, ok):
    """A block's own steward process: a job's 1000 MB beside the block's worker pool (BLOCK_MIN_MEM_MB, 1456 MB)."""
    assert stewards.footprint_ok(**kw, block=True) is ok


@pytest.mark.parametrize(("kw", "ok"), [
    ({"whole_node": True, "memory_gb": None, "cores": None, "shape": None}, True),
    ({"whole_node": False, "memory_gb": 1.0, "cores": 1, "shape": SLICED}, True),      # 1 GB stated: 1024 MB
    ({"whole_node": False, "memory_gb": 0.9, "cores": 1, "shape": SLICED}, False),     # 922 MB
    ({"whole_node": False, "memory_gb": None, "cores": 1, "shape": SLICED}, True),     # one core × 1024 MB a core
    ({"whole_node": False, "memory_gb": None, "cores": 1, "shape": None}, False),      # unknown: small
])
def test_the_footprint_rule_for_carrying_a_nodes_shared_process(kw, ok):
    """A job may carry its node's shared steward process at 1000 MB a node (STEWARD_MIN_MEM_MB: the user's 1 GB,
    2026-12-14)."""
    assert stewards.STEWARD_MIN_MEM_MB == 1000 and stewards.BLOCK_MIN_MEM_MB == 1456
    assert stewards.footprint_ok(**kw) is ok


# ---- the job.sh lines (§7) -----------------------------------------------------------------------------------------

async def test_with_stewards_off_job_sh_has_no_steward_line_and_no_row(tmp_path, monkeypatch, no_login):
    w = _world(tmp_path, on=False)
    out = await _submit(w.app)
    text = _script(w, out.job.job_id)
    assert not any(m in text for m in STEWARD_MARKS), text
    assert _rows(w) == 0 and w.exchange.boxes == {}


async def test_job_sh_with_a_steward_is_the_same_script_plus_exactly_its_lines(tmp_path, monkeypatch, no_login):
    """R3: the flag-on script, its steward lines and its question of the node's address taken out, is byte for byte the
    flag-off script (the same job id and spec): stewards change nothing else."""
    w = _world(tmp_path, on=True)
    spec = sched_jobs.spec_of(w.app, command="sleep 30; exit 3", session_id="default", account=None, partition="main",
                              nodes=None, cores=None, memory_gb=None, gpus=None, whole_node=None, walltime="00:05:00",
                              array=None, depends_on=None)
    kw = {"job_id": "job-0123456789ab", "envelope_id": "env-0123456789ab", "spec": spec, "deadline": time.time()}
    off = sched_jobs.job_script(w.app, **kw)
    assert off == sched_jobs.job_script(w.app, **kw, steward=None)
    box = str(uuid.uuid4())
    with_sw = sched_jobs.job_script(w.app, **kw, steward=box)
    first, start, wait = sched_jobs.steward_lines("job-0123456789ab", box, spec.walltime_s,
                                                  whole_node=bool(spec.whole_node), proxy=None)
    added = [first, *start, *sched_jobs.fabric_lines(None), *wait]
    assert [ln for ln in with_sw.split("\n") if ln not in added] == off.split("\n")
    assert len(with_sw.split("\n")) == len(off.split("\n")) + len(added) == len(off.split("\n")) + 10
    lines = with_sw.split("\n")
    directives = [i for i, ln in enumerate(lines) if ln.startswith("#SBATCH")]
    assert lines.index(first) == directives[-1] + 1                          # first after the directives
    task_line = lines.index('__hpcb_task="${SLURM_ARRAY_TASK_ID:-${PBS_ARRAY_INDEX:-}}"')
    scrub = next(i for i, ln in enumerate(lines) if "ENDPOINT_VENV_SCRUB" in ln)
    assert all(task_line < lines.index(ln) < scrub for ln in start)          # after the task, before the scrub
    assert lines.index(wait[1]) == next(i for i, ln in enumerate(lines) if ln.startswith('echo "$__hpcb_rc"')) + 2
    assert lines[lines.index(wait[1]) + 1] == 'exit "$__hpcb_rc"'
    keeper = next(ln for ln in start if ln.startswith("__hpcb_keep()"))
    assert (f"--attach --mailbox {box} --record job-0123456789ab --payload --walltime-s 300" in keeper
            and '--batch "$1" --host-ok' in keeper)
    # a whole-node job (this partition's): its attach says so in its environment, so its sampler counts the node's
    # GPUs as its own (#395); never a flag, which an older node program would refuse
    assert spec.whole_node
    assert f"""{sched_jobs.WHOLE_NODE_VAR}=1 HPCB_COUNTERPART_PROXY='' HPCB_COUNTERPART_IFACE='' "$__hpcb_nh/node-python\"""" in keeper
    from hpc_bridge import counterpart

    assert sched_jobs.WHOLE_NODE_VAR == counterpart.WHOLE_NODE_VAR and "--whole-node" not in keeper
    sliced = sched_jobs.steward_lines("job-0123456789ab", box, 300.0, whole_node=False, proxy=None)
    assert sched_jobs.WHOLE_NODE_VAR not in "\n".join(sliced[1])


async def test_a_submitted_job_sh_with_a_steward_parses_and_holds_no_token(on):
    out = await _submit(on.app, command="sleep 30; exit 3", walltime="00:05:00")
    text = _script(on, out.job.job_id)
    box = _box(on, out.job.job_id)
    assert box["mailbox"] and f"--mailbox {box['mailbox']}" in text and f"--record {out.job.job_id}" in text
    assert TOKEN not in text
    p = subprocess.run([BASH, "-n", str(Path(on.app.scratch_root) / "jobs" / out.job.job_id / "job.sh")],
                       capture_output=True, text=True)
    assert p.returncode == 0, p.stderr
    assert all(TOKEN not in c for c in on.login.commands)                # nor any command sent


async def test_a_job_with_no_steward_placed_has_the_flag_off_script(tmp_path, monkeypatch, no_login):
    """A none (here `unreachable`) writes its row, and the job's script is exactly as with stewards off."""
    w = _world(tmp_path, on=True, node_exchange="none")
    stewards.hand_token(w.app, TOKEN, time.time() + 48 * HOUR)
    out = await _submit(w.app, partition="shared", cores=1)
    assert _box(w, out.job.job_id)["why_none"] == "unreachable"
    assert not any(m in _script(w, out.job.job_id) for m in STEWARD_MARKS)


async def test_a_small_jobs_script_attaches_its_steward_and_never_carries_the_nodes_process(tmp_path, monkeypatch,
                                                                                           no_login):
    """Step 6: a slice under the footprint rule (0.5 GB) gets its steward as an agent of its node's shared process:
    its keeper attaches ONCE (no `--host-ok`, no loop); a whole-node job's keeper may carry the process and stays."""
    w, v = _world(tmp_path / "a", on=True), _world(tmp_path / "b", on=True)
    for x in (w, v):
        stewards.hand_token(x.app, TOKEN, time.time() + 48 * HOUR)
    small = await _submit(w.app, partition="shared", cores=1, memory_gb=0.5)   # under the 1 GB carrier floor
    big = await _submit(v.app)
    assert _box(w, small.job.job_id)["mailbox"] and _box(v, big.job.job_id)["mailbox"]
    s_text, b_text = _script(w, small.job.job_id), _script(v, big.job.job_id)
    assert "--attach" in s_text and "--host-ok" not in s_text and 'sleep "$s"' not in s_text, s_text
    assert "--attach" in b_text and "--host-ok" in b_text and 'sleep "$s"' in b_text, b_text   # (its sliced wait)


# ---- job.sh under bash ------------------------------------------------------------------------------------------------

_STUB = r"""# a stand-in for the attach that becomes its node's steward process ($STEWARD_MODE): records its argv; `up` registers
# (steward.up) and reports 1 s after the payload's exit code appears (steward.reported, then steward.done, which job.sh
# waits for); `hang` registers and never reports; `fail` exits at once, never registered; `noreg` never registers and
# never ends (an exchange down this run: it keeps trying); `hang` and `noreg` give up after 60 s, so a test that dies
# early leaves no process behind. It runs under the keeper, whose TERM is ignored (it may serve other jobs): a SIGTERM
# to the job reaches it as job.sh's marker, steward.term, as it reaches the real node process
case "$*" in *--fabric-host) exit 2;; esac                # job.sh's question of the node's address: an older build's answer
dir=""; prev=""
for a in "$@"; do [ "$prev" = "--dir" ] && dir="$a"; prev="$a"; done
printf '%s\n' "$*" >> "$HOME/steward.argv"
case "${STEWARD_MODE:-up}" in
  fail) exit 1;;
  noreg) echo $$ > "$dir/steward.pid"; for _ in $(seq 60); do sleep 1; done;;
  hang) echo "agent t" > "$dir/steward.up"; echo $$ > "$dir/steward.pid"; for _ in $(seq 60); do sleep 1; done;;
  up) echo "agent t" > "$dir/steward.up"
      while [ ! -e "$dir/exit_code" ]; do sleep 0.05; done; sleep 1; echo reported >> "$dir/steward.reported"
      : > "$dir/steward.done";;
  term) echo "agent t" > "$dir/steward.up"
        for _ in $(seq 600); do [ -e "$dir/steward.term" ] || [ -e "$dir/exit_code" ] && break; sleep 0.1; done
        sleep 1; echo reported >> "$dir/steward.reported"; : > "$dir/steward.done";;
  termhang) echo $$ > "$dir/steward.pid"; echo "agent t" > "$dir/steward.up"; for _ in $(seq 60); do sleep 1; done;;
esac
"""
# `term`: it reports (1 s) once job.sh's trap noted the SIGTERM (steward.term) or the exit code appears, as the node's
# process pushes its `ending` or `exit`; `termhang`: it never reports (a push that never completes). On an INT job.sh
# notes no marker: it goes by the exit code, as the real steward does.


async def _frozen(on, command: str) -> tuple[Path, str]:
    out = await _submit(on.app, command=command, walltime="00:05:00")
    path = Path(on.app.scratch_root) / "jobs" / out.job.job_id / "job.sh"
    # `<uname -m>/python` is a link to the Python the stub uv keeps: what is written is that file, a plain one of this
    # test's home, never what a link names
    py = node_home.recorded(on.home).resolve()
    assert on.home.resolve() in py.parents, py
    node_home.python(py, _STUB)
    return path, out.job.job_id


def _uninstall(on) -> None:
    """No node program on the home: what every launch starts it with, removed."""
    (node_home.root(on.home) / node_install.NODE_PYTHON).unlink()


def _run(on, path: Path, mode: str, *, installed: bool = True) -> tuple[subprocess.CompletedProcess, float]:
    if not installed:
        _uninstall(on)
    env = {**on.login.env(), "SLURM_JOB_ID": "1001", "STEWARD_MODE": mode}
    t0 = time.monotonic()
    p = subprocess.run([BASH, str(path)], cwd=str(path.parent), env=env, capture_output=True, text=True, timeout=60)
    return p, time.monotonic() - t0


@pytest.mark.slow
async def test_job_sh_waits_for_a_registered_steward_to_report_the_exit(on):
    path, _ = await _frozen(on, "sleep 1; echo payload-ran > out.txt; exit 3")   # the steward is up by then
    p, took = _run(on, path, "up")
    d = path.parent
    assert p.returncode == 3 and (d / "exit_code").read_text().strip() == "3"
    assert (d / "steward.reported").exists() and 1.9 < took < 10, took   # it waited for the report, then ended
    argv = (on.home / "steward.argv").read_text()
    assert "--role steward" in argv and "--payload" in argv and f"--dir {d}" in argv and "--t0 " in argv


async def test_job_sh_runs_the_payload_when_the_steward_fails_and_never_waits(on):
    path, _ = await _frozen(on, "echo payload-ran; exit 0")
    p, took = _run(on, path, "fail")
    assert p.returncode == 0 and "payload-ran" in p.stdout and took < 5, (p.stdout, p.stderr, took)
    assert not (path.parent / "steward.up").exists()


async def test_job_sh_runs_the_payload_where_the_node_program_is_not_installed(on):
    path, _ = await _frozen(on, "echo payload-ran; exit 5")
    p, took = _run(on, path, "up", installed=False)
    assert p.returncode == 5 and "payload-ran" in p.stdout and took < 5
    assert not (on.home / "steward.argv").exists()


WAIT_S = 2   # the tests' bound for job.sh's wait for a steward's report (the product's: sched_jobs.STEWARD_WAIT_S, 15 s)


def _short_wait(monkeypatch) -> None:
    """job.sh's wait for a steward that never reports, bounded at WAIT_S instead of 15 s: the bound is written into the
    script when it is rendered (sched_jobs.steward_lines), so the script waits the same way, only shorter. It is read by
    `date +%s`, whole seconds: the wait ends between WAIT_S - 1 and WAIT_S seconds after it began."""
    assert sched_jobs.STEWARD_WAIT_S == 15                                      # the product's own bound, unchanged
    monkeypatch.setattr(sched_jobs, "STEWARD_WAIT_S", WAIT_S)


@pytest.mark.slow
async def test_job_sh_waits_at_most_15_s_for_a_steward_that_never_reports(on, monkeypatch):
    _short_wait(monkeypatch)
    path, _ = await _frozen(on, "sleep 1; exit 7")
    try:
        p, took = _run(on, path, "hang")
        waited = took - 1.0                                               # the payload's own second
        assert p.returncode == 7 and WAIT_S - 1.1 < waited < WAIT_S + 1.0, took   # the clock's bound
    finally:   # a real steward dies with its script (PDEATHSIG); the stand-in is ended here
        pid = path.parent / "steward.pid"
        if pid.exists():
            subprocess.run(["kill", pid.read_text().strip()], check=False)


def _cancelled(on, path: Path, mode: str, *, installed: bool = True, sig: int = 15) -> tuple[subprocess.Popen, float]:
    """job.sh run as the job's step (a process group of its own), then `sig` (SIGTERM) to every process of it — a
    scancel, as slurmstepd delivers it — once its payload (and, installed, its steward) is up. (the script, seconds to
    its end)"""
    if not installed:
        _uninstall(on)
    env = {**on.login.env(), "SLURM_JOB_ID": "1001", "STEWARD_MODE": mode}
    p = subprocess.Popen([BASH, str(path)], cwd=str(path.parent), env=env, stdout=subprocess.PIPE,
                         stderr=subprocess.PIPE, start_new_session=True)
    marks = [path.parent / "payload.started", *([path.parent / "steward.up"] if installed else [])]
    end = time.monotonic() + 15
    while not all(m.exists() for m in marks) and time.monotonic() < end and p.poll() is None:
        time.sleep(0.05)
    assert all(m.exists() for m in marks), (p.poll(), p.stderr.read() if p.poll() is not None else "")
    time.sleep(0.2)
    t0 = time.monotonic()
    os.killpg(p.pid, sig)
    p.wait(timeout=40)
    return p, time.monotonic() - t0


@pytest.mark.parametrize(("sig", "rc"), [(15, 143), (2, 130)], ids=["TERM", "INT"])
async def test_a_cancel_waits_for_the_stewards_report_then_job_sh_dies_of_the_signal(on, sig, rc):
    """Live on Anvil (proctrack/cgroup): job.sh died at the scancel's SIGTERM, its step ended, and slurmstepd killed
    the steward before it pushed its `ending`. With the steward started, job.sh holds the signal: the payload dies of
    it, job.sh writes its exit code and waits for the steward's report — and then dies of the same signal, exactly as
    with no steward, so the scheduler records the same end (review round 4: a normal exit 143 had read FAILED on
    PBS, whose qdel'd job is Exit_status 271, CANCELLED, when the script dies of the signal)."""
    path, _ = await _frozen(on, "echo $$ > payload.started; sleep 30")
    d = path.parent
    p, took = _cancelled(on, path, "term", sig=sig)
    assert p.returncode == -sig, (p.returncode, p.stderr.read())        # killed by the signal, as with no steward
    assert (d / "exit_code").read_text().strip() == str(rc)
    assert (d / "steward.term").exists() is (sig == 15)   # it saw a TERM itself; an INT it ignores (POSIX: a `&` child)
    assert (d / "steward.reported").exists() and 0.9 < took < 5, took    # …and job.sh outlived its report


@pytest.mark.slow
async def test_a_cancel_waits_at_most_15_s_for_a_steward_that_never_reports(on, monkeypatch):
    _short_wait(monkeypatch)
    path, _ = await _frozen(on, "echo $$ > payload.started; sleep 30")
    try:
        p, took = _cancelled(on, path, "termhang")
        assert p.returncode == -15 and (path.parent / "steward.term").exists()
        assert WAIT_S - 1.1 < took < WAIT_S + 1.5, took                   # inside Slurm's KillWait (30 s by default)
    finally:
        pid = path.parent / "steward.pid"
        if pid.exists():
            subprocess.run(["kill", pid.read_text().strip()], check=False)


async def test_with_no_steward_started_a_cancel_ends_job_sh_at_once(on):
    """The trap is set only once the steward started: where the node program is not installed, job.sh dies of the
    SIGTERM as it always did (and with stewards off, its script holds no trap at all)."""
    path, _ = await _frozen(on, "echo $$ > payload.started; sleep 30")
    p, took = _cancelled(on, path, "term", installed=False)
    assert p.returncode == -15 and took < 3, (p.returncode, took)       # killed by the signal, untrapped
    assert not (path.parent / "exit_code").exists()


async def test_flag_off_job_sh_holds_no_trap(tmp_path, monkeypatch, no_login):
    w = _world(tmp_path, on=False)
    out = await _submit(w.app)
    assert "trap" not in _script(w, out.job.job_id)


async def test_job_sh_never_waits_on_an_earlier_runs_marker(on):
    """A requeued job runs the same script in the same directory: an earlier run's steward.up is removed before this
    run's steward starts, so a steward that never registers this run costs nothing."""
    path, _ = await _frozen(on, "sleep 1; exit 0")
    (path.parent / "steward.up").write_text('{"agent": "first-run", "t": 0}\n')   # the earlier run's steward had
    try:
        p, took = _run(on, path, "noreg")
        assert p.returncode == 0 and took < 3.0, took
        assert not (path.parent / "steward.up").exists()
    finally:
        pid = path.parent / "steward.pid"
        if pid.exists():
            subprocess.run(["kill", pid.read_text().strip()], check=False)


# ---- reading (§4) ----------------------------------------------------------------------------------------------------

async def _placed(on, job_id: str = "job-0123456789ab") -> str:
    got = await stewards.place(on.app, "job", job_id, walltime_s=HOUR, footprint_ok=True)
    assert got.mailbox is not None
    return got.mailbox


async def test_a_read_keeps_every_kind_and_drops_duplicates_by_agent_and_seq(on):
    box = await _placed(on)
    sw = on.exchange.steward(box, host="a001", job="1001", record="job-0123456789ab", end_time=on.clock.t + 300)
    started = sw.started()
    hb = sw.heartbeat()
    sw.again(hb)                 # a resend after a lost acknowledgement: the same seq
    sw.again(started)
    assert await stewards.read(on.app, "job", "job-0123456789ab") is True
    [s] = _led(on).stewards_of("job", "job-0123456789ab")
    assert (s["agent"], s["host"], s["native"], s["state"], s["last_seq"]) == (sw.agent, "a001", "1001", "up", 2)
    assert s["started_at"] == on.clock.t and s["t_started"] == started["t"] and s["end_time"] == on.clock.t + 300
    assert on.exchange.boxes[box] == []                    # taken off the exchange
    sw.exit(3)
    sw.ending("signal")
    assert await stewards.read(on.app, "job", "job-0123456789ab") is True
    [s] = _led(on).stewards_of("job", "job-0123456789ab")
    assert (s["state"], s["rc"], s["reason"], s["last_seq"]) == ("ending", 3, "signal", 4)


async def test_an_older_seq_after_a_newer_one_is_dropped(on):
    box = await _placed(on)
    sw = on.exchange.steward(box)
    sw.started()
    hb = sw.heartbeat()
    ex = sw.exit(0)
    on.exchange.boxes[box] = [on.exchange.boxes[box][0], ex, hb]   # the exit read before the heartbeat
    await stewards.read(on.app, "job", "job-0123456789ab")
    [s] = _led(on).stewards_of("job", "job-0123456789ab")
    assert s["state"] == "exited" and s["last_seq"] == 3 and s["rc"] == 0


async def test_events_that_are_not_a_stewards_are_ignored(on):
    box = await _placed(on)
    sw = on.exchange.steward(box)
    good = sw.started()
    for bad in ({**good, "v": 2}, {**good, "agent": "not-a-uuid"}, {**good, "seq": True}, {**good, "seq": 0},
                {**good, "kind": "run"}, "a string", {**good, "host": "a001; rm -rf ~", "seq": 9}):
        on.exchange.post(box, bad)
    await stewards.read(on.app, "job", "job-0123456789ab")
    rows = _led(on).stewards_of("job", "job-0123456789ab")
    assert len(rows) == 1 and rows[0]["host"] == "a001"   # the bad host is dropped, never kept as said
    assert rows[0]["last_seq"] == 9


async def test_a_failed_read_says_why_and_keeps_the_last_success(on):
    box = await _placed(on)
    on.exchange.steward(box).started()
    assert await stewards.read(on.app, "job", "job-0123456789ab") is True
    ok_at = _box(on, "job-0123456789ab")["read_at"]
    on.clock.advance(30)
    on.exchange.read_fails = "the exchange is unreachable"
    assert await stewards.read(on.app, "job", "job-0123456789ab") is False
    b = _box(on, "job-0123456789ab")
    assert b["read_at"] == ok_at and "unreachable" in b["read_error"]
    on.exchange.read_fails = None
    assert await stewards.read(on.app, "job", "job-0123456789ab") is True
    assert _box(on, "job-0123456789ab")["read_error"] is None


async def test_a_record_with_no_mailbox_is_never_read(on):
    await stewards.place(on.app, "block", "job-0123456789ab", walltime_s=HOUR, footprint_ok=False)   # small
    assert await stewards.read(on.app, "block", "job-0123456789ab") is None
    assert await stewards.read(on.app, "job", "job-0000000000ff") is None
    assert on.exchange.reads == []


# ---- evidence and its words (§6) ---------------------------------------------------------------------------------

def _ev(on, job="job-0123456789ab", answers=None):
    return stewards.evidence(_led(on), "job", job, on.clock.t, answers)


async def test_no_steward_is_none_and_says_nothing(on):
    assert _ev(on, "job-0000000000ff") == [stewards.Evidence("none")]               # no row
    await stewards.place(on.app, "job", "job-0000000000fe", walltime_s=HOUR, footprint_ok=False)
    assert _ev(on, "job-0000000000fe") == [stewards.Evidence("none")]               # no mailbox
    await _placed(on)
    await stewards.read(on.app, "job", "job-0123456789ab")
    assert _ev(on) == [stewards.Evidence("none")]                                   # no `started` read
    assert stewards.words(_ev(on)) == ""


async def test_heartbeats_heard_lately_say_when_it_last_reported_never_running(on):
    """A mailbox read hands over what waited there at read time, so heartbeats alone never say "running"."""
    box = await _placed(on)
    sw = on.exchange.steward(box, host="a017")
    sw.started(t=on.clock.t - 5)
    await stewards.read(on.app, "job", "job-0123456789ab")
    on.clock.advance(60)
    hb = sw.heartbeat(t=on.clock.t - 2)
    await stewards.read(on.app, "job", "job-0123456789ab")
    [e] = _ev(on)
    assert e.value == "reported" and e.host == "a017" and e.at == hb["t"] and e.heard_at == on.clock.t
    said = stewards.words([e])
    assert said == (f"Its steward last reported at {stewards._when(hb['t'])} by its own clock on a017 (read "
                    f"{stewards._when(on.clock.t)}); the scheduler's state above is the record."), said
    assert "running" not in said
    assert stewards.words([e], sched="ended") == ""                       # the scheduler says it ended: nothing of now


async def test_a_steward_that_answers_its_status_call_now_is_running(on, monkeypatch):
    real = on.app.exchange.call

    async def call(*a, **kw):
        assert not on.app.lock.locked()                                   # never under app.lock
        return await real(*a, **kw)

    monkeypatch.setattr(on.app.exchange, "call", call)
    box = await _placed(on)
    sw = on.exchange.steward(box, host="a017")
    sw.started(t=on.clock.t - 5)
    await stewards.read(on.app, "job", "job-0123456789ab")
    on.clock.advance(60)
    answers = await stewards.ask(on.app, "job", "job-0123456789ab")
    assert list(answers) == [sw.agent] and sw.asked == [("status", {})]
    [e] = _ev(on, answers=answers)
    assert e.value == "running" and e.host == "a017" and e.read_at == on.clock.t
    said = stewards.words([e])
    assert said.startswith("Its steward answered just now: running on a017 (first-hand: its `status` answer at "
                           f"{stewards._when(on.clock.t)}; it started at {stewards._when(on.clock.t - 65)}"), said
    assert stewards.words([e], sched="ended") == ""


async def test_only_the_host_of_an_answer_is_read(on, monkeypatch):
    box = await _placed(on)
    sw = on.exchange.steward(box, host="a017")
    sw.started()
    await stewards.read(on.app, "job", "job-0123456789ab")
    for answer, host in (({"host": "b042"}, "b042"), ({}, "a017"), ({"host": "b042; rm -rf ~"}, "a017"),
                         ({"refused": "no action"}, "a017")):
        monkeypatch.setattr(sw, "act", lambda action, args, a=answer: a)
        [e] = _ev(on, answers=await stewards.ask(on.app, "job", "job-0123456789ab"))
        assert (e.value, e.host) == ("running", host), answer   # any dict back is an answer


async def test_a_backlog_from_a_steward_that_does_not_answer_never_reads_as_running(on, monkeypatch):
    """A dead steward's heartbeats waited in its mailbox: the read takes them all now, its status() gets no answer."""
    monkeypatch.setattr(stewards, "ASK_S", 0.2)
    box = await _placed(on)
    sw = on.exchange.steward(box, host="a017", answers=False)
    sw.started(t=on.clock.t - 600)
    for i in range(20):
        sw.heartbeat(t=on.clock.t - 600 + 30 * (i + 1))
    await stewards.read(on.app, "job", "job-0123456789ab")
    answers = await stewards.ask(on.app, "job", "job-0123456789ab")
    assert answers == {} and on.exchange.calls[-1][:2] == (sw.agent, "status")
    [e] = _ev(on, answers=answers)
    assert e.value == "reported" and e.at == on.clock.t - 600 + 30 * 20
    said = stewards.words([e])
    assert "running" not in said and "last reported at" in said
    assert not re.search(r"\b(down|lost|ended|dead|gone)\b", said, re.I), said


@pytest.mark.slow
async def test_a_status_call_that_hangs_is_cut_at_3_s(on):
    assert stewards.ASK_S == 3.0
    box = await _placed(on)
    sw = on.exchange.steward(box, host="a017")
    sw.started()
    await stewards.read(on.app, "job", "job-0123456789ab")
    on.exchange.hangs.add(sw.agent)                                    # its call never returns, whatever its timeout
    t0 = time.monotonic()
    answers = await stewards.ask(on.app, "job", "job-0123456789ab")
    took = time.monotonic() - t0
    assert answers == {} and 2.9 < took < 4.5, took
    assert [e.value for e in _ev(on, answers=answers)] == ["reported"]


async def test_only_up_stewards_heard_start_are_asked(on):
    box = await _placed(on)
    gone = on.exchange.steward(box)
    gone.started()
    gone.exit(0)
    await stewards.read(on.app, "job", "job-0123456789ab")
    assert await stewards.ask(on.app, "job", "job-0123456789ab") == {} and gone.asked == []
    assert await stewards.ask(on.app, "job", "job-0000000000ff") == {}           # no box: nothing asked


async def test_silence_counts_only_after_a_read_that_succeeded(on):
    box = await _placed(on)
    on.exchange.steward(box, host="a017").started()
    await stewards.read(on.app, "job", "job-0123456789ab")
    heard = on.clock.t
    on.clock.advance(120)
    on.exchange.read_fails = "the laptop slept"
    await stewards.read(on.app, "job", "job-0123456789ab")
    assert [e.value for e in _ev(on)] == ["unread"] and stewards.words(_ev(on)) == ""   # our silence, not its
    on.exchange.read_fails = None
    await stewards.read(on.app, "job", "job-0123456789ab")                               # nothing came
    [e] = _ev(on)
    assert e.value == "silent" and e.at == heard and e.heard_at == heard and e.read_at == on.clock.t
    said = stewards.words([e])
    assert f"last reported at {stewards._when(heard)} by its own clock" in said, said
    assert f"nothing since by our read at {stewards._when(on.clock.t)}" in said and "the scheduler" in said, said
    assert not re.search(r"\b(down|lost|ended|dead|gone|running)\b", said, re.I), said


async def test_a_read_older_than_silent_s_is_unread(on):
    box = await _placed(on)
    on.exchange.steward(box).started()
    await stewards.read(on.app, "job", "job-0123456789ab")
    on.clock.advance(stewards.SILENT_S + 1)
    assert [e.value for e in _ev(on)] == ["unread"]


@pytest.mark.parametrize(("send", "value", "ended_as", "code", "tied", "neutral"), [
    (lambda sw: sw.exit(3), "exited", "FAILED", 3, "exited 3", "exited 3"),
    (lambda sw: sw.exit(0), "exited", "COMPLETED", 0, "exited 0", "exited 0"),
    (lambda sw: sw.exit(None), "exited", "FAILED", None, None, "exit code it could not read"),
    (lambda sw: sw.ending("walltime"), "ending", "TIMEOUT", None, "walltime (", "the SIGTERM at its time limit"),
    (lambda sw: sw.ending("signal"), "ending", "CANCELLED", None, "cancelled (", "a SIGTERM before its time limit"),
    (lambda sw: sw.ending("end"), "ending", "CANCELLED", None, "cancelled (", "its own steward's cancel"),
    (lambda sw: sw.ending("script_exited"), "ending", "FAILED", None, "job script exited", "job script exited"),
])
async def test_an_exit_or_ending_read_is_said_first_hand_quoting_the_event(on, send, value, ended_as, code, tied,
                                                                           neutral):
    """The job's end ("exited 3 …; the scheduler's accounting follows", "cancelled", "walltime") only when the scheduler
    says the job ended AND the event is that run's end (its exit code, its end state); else — the scheduler still
    lists it, lags, or ended it otherwise — the steward's report, neutrally: never "an earlier run", never
    "cancelled"."""
    box = await _placed(on)
    sw = on.exchange.steward(box, host="a017")
    sw.started()
    ev = send(sw)
    await stewards.read(on.app, "job", "job-0123456789ab")
    [e] = _ev(on)
    assert e.value == value and e.at == ev["t"]
    text = stewards.words([e], sched="ended", ended_as=ended_as, exit_code=code, ended_at=e.at)
    if tied is not None:                                                  # tied to the run that ended: the job's end
        assert tied in text and text.endswith("the scheduler's accounting follows."), text
    other = [] if value == "ending" and ended_as == "FAILED" else [("ended", "PREEMPTED", 99)]  # script_exited: any end
    for sched, as_, c in (("running", None, None), ("queued", None, None), *other,
                          *([("ended", ended_as, code)] if tied is None else [])):
        said = stewards.words([e], sched=sched, ended_as=as_, exit_code=c, ended_at=e.at)
        assert neutral in said and said.endswith("the scheduler's state above is the record."), (sched, said)
        assert "cancelled" not in said and "earlier run" not in said and "by its own clock" in said, said
    for said in (text, stewards.words([e], sched="running")):
        assert f"`{ev['kind']}`" in said and "first-hand" in said and stewards._when(ev["t"]) in said
        assert "on a017" in said


# ---- status (§6: what an answer may say) -------------------------------------------------------------------------

async def test_a_job_the_scheduler_lists_running_is_asked_while_the_ledger_still_says_queued(on, monkeypatch):
    """Live on Anvil (2026-12-14): a reading only squeue gave — the accounting lagging ~4 min — moved `sched_state` to
    RUNNING and left the ledger's state `queued` (governance._state_of), so no `status()` was asked and no answer said the
    job runs. The steward is asked on the scheduler's own word too."""
    monkeypatch.setattr(stewards, "ASK_S", 0.3)
    out = await _submit(on.app, command="sleep 60")
    jid, native = out.job.job_id, out.job.native_id
    sw = on.exchange.steward(_box(on, jid)["mailbox"], host="a017", job=native, record=jid)
    sw.started()
    led = governance._ledger(on.app)
    led.update_job(jid, state="queued", sched_state="RUNNING")             # as an squeue-only reading leaves it
    said = await sched_jobs._steward_words(on.app, led.job(jid))
    assert "Its steward answered just now: running on a017" in said, said
    assert sw.asked == [("status", {})]
    led.update_job(jid, state="queued", sched_state="PENDING")             # listed queued: never asked
    sw.asked.clear()
    said = await sched_jobs._steward_words(on.app, led.job(jid))
    assert "running on" not in said and sw.asked == [], said


async def test_status_states_the_stewards_evidence_and_never_moves_a_state_on_it(w, monkeypatch):
    monkeypatch.setattr(stewards, "ASK_S", 0.3)
    out = await _submit(w.app, command="sleep 60")
    jid, native = out.job.job_id, out.job.native_id
    w.sched.set(native, state="RUNNING", reason="None", elapsed=10)
    box = _box(w, jid)
    if w.app.stewards:
        sw = w.exchange.steward(box["mailbox"], host="a017", job=native, record=jid)
        sw.started()
    st = await server._status(w.app, jid)
    assert st.phase == "running" and st.job.state == "RUNNING"
    if w.app.stewards:
        assert "Its steward answered just now: running on a017" in st.notice, st.notice   # its status() answered
        assert sw.asked == [("status", {})]
    else:
        assert box is None and "steward" not in st.notice
    w.clock.advance(stewards.SILENT_S + 30)
    if w.app.stewards:
        w.exchange.dead.add(sw.agent)                                      # it answers no more, and sends nothing
    st = await server._status(w.app, jid)
    assert st.phase == "running" and st.job.state == "RUNNING"            # silence never ends a job
    if w.app.stewards:
        assert "running on" not in st.notice, st.notice
        assert "last reported at" in st.notice and "nothing since" in st.notice and "the scheduler" in st.notice


async def test_status_quotes_the_exit_and_the_scheduler_decides_the_state(on):
    out = await _submit(on.app, command="sleep 30; exit 3")
    jid, native = out.job.job_id, out.job.native_id
    on.sched.set(native, state="RUNNING", reason="None", elapsed=10)
    sw = on.exchange.steward(_box(on, jid)["mailbox"], host="a017", job=native, record=jid)
    sw.started()
    sw.exit(3)
    st = await server._status(on.app, jid)
    assert st.phase == "running" and st.job.state == "RUNNING"            # first-hand exit: the scheduler's state stays
    assert "exited 3" in st.notice and "the scheduler's state above is the record" in st.notice, st.notice
    on.sched.set(native, state="FAILED", exit="3:0", elapsed=40, end_time=time.time())
    st = await server._status(on.app, jid)
    assert st.phase == "failed" and "exited 3" in st.notice and "the scheduler's accounting follows" in st.notice


async def test_one_run_that_ended_while_the_reading_still_says_pending_is_no_earlier_run(on):
    """A short job ran and exited between two looks; the scheduler's reading still says PENDING (sacct lags): there was
    ONE run, said neutrally (the reviewer's round-2 shape)."""
    out = await _submit(on.app, command="sleep 5; exit 3")
    jid, native = out.job.job_id, out.job.native_id
    sw = on.exchange.steward(_box(on, jid)["mailbox"], job=native, record=jid, host="a017")
    sw.started()
    sw.exit(3)
    st = await server._status(on.app, jid)
    assert st.job.state == "PENDING" and "earlier run" not in st.notice, st.notice
    assert "Its steward reported its command exited 3 at" in st.notice and "by its own clock on a017" in st.notice
    assert "the scheduler's state above is the record" in st.notice


async def test_a_requeued_job_whose_later_run_had_no_steward_never_reads_cancelled_when_it_completed(on):
    """Run 1 preempted (its steward's ending: a SIGTERM before its time limit); run 2 had no steward and COMPLETED:
    run 1's ending is not tied to the run that ended (the reviewer's round-2 shape)."""
    out = await _submit(on.app, command="sleep 30")
    jid, native = out.job.job_id, out.job.native_id
    first = on.exchange.steward(_box(on, jid)["mailbox"], job=native, record=jid, host="a001")
    first.started()
    first.ending("signal")
    on.sched.set(native, state="COMPLETED", exit="0:0", elapsed=40, end_time=time.time())
    st = await server._status(on.app, jid)
    assert st.phase == "done" and "cancelled" not in st.notice.lower(), st.notice
    assert "a SIGTERM before its time limit" in st.notice and "the scheduler's state above is the record" in st.notice


@pytest.mark.parametrize(("reason", "state", "said"), [("signal", "CANCELLED", "cancelled (a SIGTERM"),
                                                       ("walltime", "TIMEOUT", "walltime (the SIGTERM")])
async def test_an_ending_tied_to_the_end_the_scheduler_says_is_the_jobs_end(on, reason, state, said):
    out = await _submit(on.app, command="sleep 30")
    jid, native = out.job.job_id, out.job.native_id
    sw = on.exchange.steward(_box(on, jid)["mailbox"], job=native, record=jid, host="a017")
    sw.started()
    sw.ending(reason)
    on.sched.set(native, state=state, exit="0:15", elapsed=40, end_time=time.time())
    st = await server._status(on.app, jid)
    assert said in st.notice and "the scheduler's accounting follows" in st.notice, st.notice


@pytest.mark.parametrize(("send", "state", "exit_"), [(lambda sw, t: sw.ending("signal", t=t), "CANCELLED", "0:15"),
                                                      (lambda sw, t: sw.exit(0, t=t), "COMPLETED", "0:0")])
async def test_an_earlier_runs_end_hours_before_the_job_ended_never_ties(on, send, state, exit_):
    """Run 1 preempted (or exited 0) on a001 two hours ago; run 2, with no steward, cancelled (or completed) now: run
    1's event is outside the window before the job's end, so it is said neutrally — never "cancelled … on a001", never
    the job's end (review round 3's shape)."""
    out = await _submit(on.app, command="sleep 30")
    jid, native = out.job.job_id, out.job.native_id
    first = on.exchange.steward(_box(on, jid)["mailbox"], job=native, record=jid, host="a001")
    first.started(t=time.time() - 7200)
    send(first, time.time() - 7100)
    on.sched.set(native, state=state, exit=exit_, elapsed=600, end_time=time.time())
    st = await server._status(on.app, jid)
    steward = st.notice.split("Its steward", 1)[1]                      # the scheduler's own CANCELLED is before it
    assert st.job.state == state and "cancelled" not in steward.lower(), st.notice
    assert "the scheduler's accounting follows" not in steward and "by its own clock on a001" in steward
    assert "the scheduler's state above is the record" in steward


async def test_an_end_first_read_long_after_it_happened_reads_neutrally(on):
    """The job ended (its steward's ending: a SIGTERM) and no status read it for hours: the row's `ended_at` is when
    the end was first READ, so the tie cannot be made — said neutrally, the safe direction. Read on time, it ties."""
    box = await _placed(on)
    sw = on.exchange.steward(box, host="a017")
    sw.started()
    sw.ending("signal")
    await stewards.read(on.app, "job", "job-0123456789ab")
    [e] = _ev(on)
    on_time = stewards.words([e], sched="ended", ended_as="CANCELLED", ended_at=e.at + 30)
    late = stewards.words([e], sched="ended", ended_as="CANCELLED", ended_at=e.at + 3 * HOUR)
    skewed = stewards.words([e], sched="ended", ended_as="CANCELLED", ended_at=e.at - 60)   # its clock 1 min fast
    assert "cancelled (" in on_time and "cancelled (" in skewed, (on_time, skewed)
    assert "cancelled" not in late and "a SIGTERM before its time limit" in late, late
    assert late.endswith("the scheduler's state above is the record.")
    assert "cancelled" not in stewards.words([e], sched="ended", ended_as="CANCELLED", ended_at=e.at - 600)


async def test_an_exit_143_beside_a_cancelled_reads_neutrally(on):
    """A scancel's SIGTERM killed the payload; the steward's `exit` (rc 143) came before its `ending`, or alone: the
    scheduler says CANCELLED and states no exit code, so the exit is never worded as the job's end."""
    out = await _submit(on.app, command="sleep 30")
    jid, native = out.job.job_id, out.job.native_id
    sw = on.exchange.steward(_box(on, jid)["mailbox"], job=native, record=jid, host="a017")
    sw.started()
    sw.exit(143)
    on.sched.set(native, state="CANCELLED", exit="0:15", elapsed=40, end_time=time.time())
    st = await server._status(on.app, jid)
    assert "exited 143 at" in st.notice and "by its own clock on a017" in st.notice, st.notice
    assert "the scheduler's accounting follows" not in st.notice


async def test_with_no_steward_status_says_what_it_said_before(tmp_path, monkeypatch, no_login):
    """The same job and the same scheduler readings, stewards off and on with no steward heard: the same answer."""
    answers = []
    for i, flag in enumerate((False, True)):
        w = _world(tmp_path / str(i), on=flag)
        monkeypatch.setattr(stewards, "_now", w.clock)
        if flag:
            stewards.hand_token(w.app, TOKEN, time.time() + 48 * HOUR)
        out = await _submit(w.app, command="sleep 60")
        w.sched.set(out.job.native_id, state="RUNNING", reason="None", elapsed=10)
        st = await server._status(w.app, out.job.job_id)
        answers.append((st.phase, re.sub(r"job-[0-9a-f]{12}|env-[0-9a-f]{12}|\b\d{4,}\b", "#", st.notice or "")))
    assert answers[0] == answers[1], answers


# ---- a requeue: the evidence is the current run's ------------------------------------------------------------------

async def test_a_requeued_job_running_again_reads_its_current_run_and_names_the_earlier_one(on):
    """The first run's steward got the SIGTERM (a preemption, a node's loss); the scheduler runs the job again and the
    second run's steward answers: never "cancelled" for a running job."""
    out = await _submit(on.app, command="sleep 30")
    jid, native = out.job.job_id, out.job.native_id
    on.sched.set(native, state="RUNNING", reason="None", elapsed=10)
    box = _box(on, jid)["mailbox"]
    first = on.exchange.steward(box, job=native, record=jid, host="a001")
    first.started()
    first.ending("signal")
    second = on.exchange.steward(box, job=native, record=jid, host="a002")
    second.started()
    st = await server._status(on.app, jid)
    assert st.phase == "running" and "cancelled" not in st.notice, st.notice
    assert "Its steward answered just now: running on a002" in st.notice
    assert "Its steward of an earlier run of this job (a newer run's steward has started since)" in st.notice
    assert "a SIGTERM before its time limit" in st.notice and "on a001" in st.notice
    assert first.asked == [] and second.asked == [("status", {})]       # only the current run's steward is asked


async def test_a_requeued_job_pending_again_never_reads_as_ended(on):
    """Requeued and PENDING, no new steward yet: the terminal event cannot be tied to a run, and no newer run's
    steward proves a requeue — said neutrally, never "cancelled", never ended."""
    out = await _submit(on.app, command="sleep 30")
    jid, native = out.job.job_id, out.job.native_id
    on.sched.set(native, state="RUNNING", reason="None", elapsed=10)
    box = _box(on, jid)["mailbox"]
    first = on.exchange.steward(box, job=native, record=jid, host="a001")
    first.started()
    await server._status(on.app, jid)
    first.ending("signal")
    on.sched.set(native, state="PENDING", reason="BeginTime", elapsed=0)   # the scheduler requeued it
    st = await server._status(on.app, jid)
    assert st.phase == "queued", st
    notice = st.notice
    assert "cancelled" not in notice and "earlier run" not in notice, notice
    assert "Its steward reported it ending at" in notice and "a SIGTERM before its time limit" in notice, notice
    assert "the scheduler's state above is the record" in notice


# ---- what a live answer says --------------------------------------------------------------------------------------

@pytest.mark.parametrize(("answer", "value", "said"), [
    ({"host": "a017", "rc": 3, "ending": "walltime", "remaining_s": -2.0}, "exited",
     "Its steward answered just now: its command exited 3 on a017"),
    ({"host": "a017", "rc": None, "ending": "walltime"}, "ending",
     "Its steward answered just now: ending on a017: the SIGTERM at its time limit"),
    ({"host": "a017", "rc": 0, "ending": None}, "exited", "its command exited 0"),
    ({"host": "a017", "rc": None, "ending": None}, "running", "running on a017"),
    ({"host": "a017", "rc": "3", "ending": "TERM"}, "running", "running on a017"),      # malformed: ignored
    ({"host": "a017", "rc": True, "ending": 5}, "running", "running on a017"),
])
async def test_a_live_answer_that_says_the_payload_exited_or_is_ending_never_reads_as_running(on, answer, value, said):
    out = await _submit(on.app, command="sleep 30")
    jid, native = out.job.job_id, out.job.native_id
    on.sched.set(native, state="RUNNING", reason="None", elapsed=10)
    sw = on.exchange.steward(_box(on, jid)["mailbox"], job=native, record=jid, host="a017")
    sw.started()
    sw.act = lambda action, args: dict(answer)                           # what counterpart.Steward.status() answers
    st = await server._status(on.app, jid)
    [e] = _ev(on, jid, answers={sw.agent: (answer, on.clock.t)})
    assert e.value == value and e.answered
    assert said in st.notice, st.notice
    assert ("running on a017" in st.notice) is (value == "running")
    assert "cancelled" not in st.notice and st.phase == "running"


# ---- one budget per call ------------------------------------------------------------------------------------------

@pytest.mark.slow
async def test_close_ended_holds_its_budget_when_a_terminate_hangs(on, monkeypatch):
    from tests.swarm_world import _ProcessClient

    out = await _submit(on.app, command="sleep 30")
    _led(on).update_job(out.job.job_id, state="done")

    async def hang(self, mailbox):
        await asyncio.sleep(3600)

    monkeypatch.setattr(_ProcessClient, "end_mailbox", hang)
    t0 = time.monotonic()
    assert await stewards.close_ended(on.app, budget_s=2.0) == 0
    assert time.monotonic() - t0 < 2.5
    assert _box(on, out.job.job_id)["closed_at"] is None                # left for the next sweep


@pytest.mark.slow
async def test_close_ended_holds_its_budget_with_a_slow_login_refresh(on, monkeypatch):
    from tests.swarm_world import _ProcessClient

    out = await _submit(on.app, command="sleep 30")
    _led(on).update_job(out.job.job_id, state="done")
    stewards.local(on.app).token = None
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: time.sleep(3))

    async def hang(self, mailbox):
        await asyncio.sleep(3600)

    monkeypatch.setattr(_ProcessClient, "end_mailbox", hang)
    t0 = time.monotonic()
    await stewards.close_ended(on.app, budget_s=2.0)
    assert time.monotonic() - t0 < 2.5


@pytest.mark.slow
async def test_status_with_a_hanging_exchange_stays_within_the_stewards_budget(on, monkeypatch):
    """The read hangs and the steward's status() never answers: status spends STATUS_S (6 s) on its steward, at most."""
    from tests.swarm_world import _ProcessClient

    assert stewards.STATUS_S == 6.0
    out = await _submit(on.app, command="sleep 30")
    jid, native = out.job.job_id, out.job.native_id
    on.sched.set(native, state="RUNNING", reason="None", elapsed=10)
    sw = on.exchange.steward(_box(on, jid)["mailbox"], job=native, record=jid)
    sw.started()
    await stewards.read(on.app, "job", jid)

    async def hang_read(self, mailbox, keep, *, budget_s):
        await asyncio.sleep(3600)

    monkeypatch.setattr(_ProcessClient, "read_events", hang_read)
    on.exchange.hangs.add(sw.agent)
    t0 = time.monotonic()
    st = await server._status(on.app, jid)
    took = time.monotonic() - t0
    assert took < stewards.STATUS_S + 1.5, took
    assert st.phase == "running" and "running on" not in st.notice
    assert _box(on, jid)["read_error"]                                   # the cut read failed: no evidence of silence


async def test_a_stop_spends_at_most_its_close_budget_on_stewards(on, monkeypatch):
    from tests.swarm_world import _ProcessClient

    out = await _submit(on.app, command="sleep 30")
    _led(on).update_job(out.job.job_id, state="done")

    async def hang(self, mailbox):
        await asyncio.sleep(3600)

    monkeypatch.setattr(_ProcessClient, "end_mailbox", hang)
    monkeypatch.setattr("hpc_bridge.calls.STEWARD_CLOSE_S", 1.0)
    calls = []
    real = stewards.close_ended

    async def timed(app, *, budget_s=stewards.CLOSE_BUDGET_S):
        t0 = time.monotonic()
        n = await real(app, budget_s=budget_s)
        calls.append((budget_s, time.monotonic() - t0))
        return n

    monkeypatch.setattr(stewards, "close_ended", timed)
    await server._stop_endpoint(on.app)
    assert calls and all(b == 1.0 and took < 1.5 for b, took in calls), calls


# ---- R3: the same records with and without steward events --------------------------------------------------------

_JOB_COLS = ("state", "sched_state", "exit_code", "charged", "committed", "meter_source", "worst_case", "reason",
             "native_id", "ended_at", "cancel_requested")
_ENV_COLS = ("state", "spent", "committed", "cap", "unledgered_hold")


async def test_the_same_meter_readings_give_the_same_job_and_envelope_rows_with_and_without_steward_events(
        tmp_path, monkeypatch, no_login):
    got = []
    for i, flag in enumerate((False, True)):
        w = _world(tmp_path / str(i), on=flag)
        monkeypatch.setattr(stewards, "_now", w.clock)
        if flag:
            stewards.hand_token(w.app, TOKEN, time.time() + 48 * HOUR)
        out = await _submit(w.app, command="sleep 30; exit 3")
        jid, native = out.job.job_id, out.job.native_id
        sw = w.exchange.steward(_box(w, jid)["mailbox"], job=native, record=jid) if flag else None
        w.sched.set(native, state="RUNNING", reason="None", elapsed=20)
        if sw:
            sw.started()
            sw.heartbeat()
        await server._status(w.app, jid)
        if sw:
            sw.exit(3)
            sw.ending("signal")
        end = time.time()
        w.sched.set(native, state="FAILED", exit="3:0", elapsed=40, end_time=end)
        await server._status(w.app, jid)
        led = _led(w)
        j = led.job(jid)
        e = led.envelope(j["envelope_id"])
        row = {c: j[c] for c in _JOB_COLS}
        row["ended_at"] = row["ended_at"] is not None
        row["native_id"] = row["native_id"] is not None
        got.append((row, {c: e[c] for c in _ENV_COLS}))
    assert got[0] == got[1], got


# ---- closing (§4) ----------------------------------------------------------------------------------------------------

async def test_close_ended_closes_a_records_mailboxes_once_the_scheduler_says_it_ended(on):
    out = await _submit(on.app, command="sleep 30")
    jid, native = out.job.job_id, out.job.native_id
    box = _box(on, jid)["mailbox"]
    sw = on.exchange.steward(box, job=native, record=jid)
    sw.started()
    assert await stewards.close_ended(on.app) == 0                       # still live: nothing closed
    assert on.exchange.ended == []
    sw.exit(0)                                                          # waits for the last read
    _led(on).update_job(jid, state="done")
    assert await stewards.close_ended(on.app) == 1
    assert set(on.exchange.ended) == {sw.agent, box} and _box(on, jid)["closed_at"] is not None
    assert _led(on).stewards_of("job", jid)[0]["state"] == "exited"      # the last read took it first
    assert await stewards.close_ended(on.app) == 0                       # idempotent
    assert len(on.exchange.ended) == 2


async def test_a_close_cut_off_after_the_records_mailbox_was_terminated_finishes_next_time(on):
    """A close cut at its deadline after the record's mailbox was terminated and before `closed_at`: the next sweep's
    last read finds the mailbox terminated (Academy's AgentTerminatedError), counts it as read, terminates the
    stewards' mailboxes and closes the box — never failing every later sweep."""
    out = await _submit(on.app, command="sleep 30")
    jid = out.job.job_id
    box = _box(on, jid)["mailbox"]
    sw = on.exchange.steward(box, job=out.job.native_id, record=jid)
    sw.started()
    await stewards.read(on.app, "job", jid)
    _led(on).update_job(jid, state="done")
    await on.app.exchange.end_mailbox(box)                               # where the earlier close was cut off
    assert await stewards.read(on.app, "job", jid) is False               # a read of it raises now
    assert "AgentTerminatedError" in _box(on, jid)["read_error"]
    assert await stewards.close_ended(on.app) == 1
    assert _box(on, jid)["closed_at"] is not None and sw.agent in on.exchange.ended
    assert await stewards.close_ended(on.app) == 0


async def test_close_ended_waits_while_the_exchange_cannot_be_read(on):
    out = await _submit(on.app, command="sleep 30")
    jid = out.job.job_id
    _led(on).update_job(jid, state="cancelled")
    on.exchange.read_fails = "unreachable"
    assert await stewards.close_ended(on.app) == 0 and _box(on, jid)["closed_at"] is None
    on.exchange.read_fails = None
    assert await stewards.close_ended(on.app) == 1


async def test_close_ended_after_a_restart_closes_what_a_gone_server_left(on, tmp_path):
    out = await _submit(on.app, command="sleep 30")
    jid = out.job.job_id
    box = _box(on, jid)["mailbox"]
    on.app.ledger.close()
    on.app.ledger = None
    # another server process: its own app and session, nothing of the first one's memory; the same exchange
    w2 = _world(on.tmp, on=False, exchange=on.exchange, clock=on.clock)   # stewards off now: the records keep theirs
    w2.app.batch_owner = Owner(host=Owner.here().host, pid=os.getpid() + 100_000)
    w2.app.ledger = Ledger.open()
    stewards.hand_token(w2.app, TOKEN, time.time() + 48 * HOUR)
    w2.app.ledger.update_job(jid, state="failed")
    assert await stewards.close_ended(w2.app) == 1 and box in on.exchange.ended


async def test_a_stop_that_cancels_the_job_closes_its_mailbox(on):
    out = await _submit(on.app, command="sleep 60")
    jid, native = out.job.job_id, out.job.native_id
    on.sched.set(native, state="RUNNING", reason="None", elapsed=10)
    box = _box(on, jid)["mailbox"]
    on.exchange.steward(box, job=native, record=jid).started()
    for _ in range(4):
        st = await server._stop_endpoint(on.app, jobs="cancel")
        if st.status == "down":
            break
    assert st.status == "down", st
    assert _led(on).job(jid)["state"] == "cancelled" and _box(on, jid)["closed_at"] is not None
    assert box in on.exchange.ended


async def test_a_connect_closes_what_an_earlier_process_left(on, monkeypatch):
    from hpc_bridge import connect, swarm_nodes

    out = await _submit(on.app, command="sleep 60")
    _led(on).update_job(out.job.job_id, state="done")

    async def connected(app, *a, **kw):
        return "connected"

    monkeypatch.setattr(connect, "_connect_facility", connected)
    monkeypatch.setattr(swarm_nodes, "ensure_loop", lambda app: None)
    assert await server._connect_facility(on.app, "fakehpc") == "connected"
    assert _box(on, out.job.job_id)["closed_at"] is not None


async def test_a_refused_job_closes_the_mailbox_its_placement_made(on):
    on.sched.knob(refuse=True)
    out = await server._submit_job(on.app, command="echo x", partition="main", walltime="01:00:00")
    out = await server._submit_job(on.app, command="echo x", partition="main", walltime="01:00:00", confirm_spend=True)
    assert out.phase == "refused", out
    [b] = [dict(r) for r in _led(on)._con.execute("select * from steward_box")]
    assert b["mailbox"] and await stewards.close_ended(on.app) == 1 and b["mailbox"] in on.exchange.ended


# ---- the login's scope and token (§8) --------------------------------------------------------------------------------

def test_the_login_never_asks_the_exchanges_scope_its_own_optional_consent_does(monkeypatch):
    """§8, B (2026-12-17): hpc-bridge's own login is the endpoint's floor whatever the flag; the exchange's scope is
    asked only by its own consent (`exchange=True`: `openid` and that scope, never the floor), and an exchange of the
    user's own with no auth needs none. (tests/test_optional_exchange_consent*.py: the consent end to end.)"""
    from hpc_bridge.exchange import exchange_scope

    monkeypatch.delenv("HPC_BRIDGE_EXCHANGE_URL", raising=False)
    monkeypatch.delenv("HPC_BRIDGE_EXCHANGE_SCOPE", raising=False)
    rs, scope = exchange_scope()
    for flag in ("0", "1", None):
        if flag is None:
            monkeypatch.delenv("HPC_BRIDGE_STEWARDS", raising=False)   # unset: the default, on
        else:
            monkeypatch.setenv("HPC_BRIDGE_STEWARDS", flag)
        off = login.required_scopes()
        assert rs not in off and set(off) == {"auth.globus.org", "funcx_service"}, flag
    got = login.required_scopes(exchange=True)
    assert got == {"auth.globus.org": ["openid"], rs: [scope]}   # never the floor: a login of its own (#399 r1)
    monkeypatch.setenv("HPC_BRIDGE_EXCHANGE_URL", "http://127.0.0.1:9/v1")   # the user's own, no auth: no scope
    assert login.required_scopes(exchange=True) == {"auth.globus.org": ["openid"]}


async def test_the_consent_words_say_optional_what_declining_does_and_how_to_give_it_later(monkeypatch):
    """The one ask's words (config.EXCHANGE_CONSENT_WHY, EXCHANGE_CONSENT_LATER): the Academy exchange, the pointer to
    what stewards send, that it is optional and what declining does — nothing else changes — and how to turn stewards
    on later. Never the old all-or-nothing warning, and no answer names the flag (R5). A login that is missing says
    its own general words, never these."""
    from hpc_bridge import login_gate
    from hpc_bridge.login import LoginFlow, LoginStart

    why, later = config.EXCHANGE_CONSENT_WHY, config.EXCHANGE_CONSENT_LATER
    for words in ("Academy exchange", "docs/user/stewards.md", "optional", "Declining or ignoring it changes nothing "
                  "else", "without stewards"):
        assert words in why, words
    for words in ("all-or-nothing", "stores no login", "HPC_BRIDGE_STEWARDS", "restart"):
        assert words not in why + later, words
    assert "authenticate(stewards=True)" in later
    start = LoginStart(login_url="https://auth.globus.org/v2/oauth2/authorize?x=1", mode="browser", expires_at=0.0)

    async def armed(f, mode=None, **_kw):
        return start, "waiting"

    monkeypatch.setattr(login_gate, "_start_login_and_wait", armed)
    flow = LoginFlow(app_factory=lambda m: SimpleNamespace(login_required=lambda: True))
    got = await login_gate._authenticate(AppCtx(facility=FakeFacility(), profile=Profile(), login_flow=flow))
    assert got.phase == "needs_login" and why not in got.notice and "A Globus login is needed" in got.notice


def test_the_login_floor_shipped_to_a_login_node_never_holds_the_exchange(monkeypatch):
    """The exchange's refresh token stays on this machine: the credentials copied to a login node are the endpoint's
    floor (credentials._required_scopes), whatever the flag."""
    from hpc_bridge.credentials import _required_scopes
    from hpc_bridge.exchange import exchange_scope

    monkeypatch.setenv("HPC_BRIDGE_STEWARDS", "1")
    assert exchange_scope()[0] not in _required_scopes()


class _Authorizer:
    def __init__(self) -> None:
        self.access_token, self.expires_at, self.invalidated = "old-token", 1.0, False

    def handle_missing_authorization(self) -> bool:
        self.invalidated = True
        return True

    def ensure_valid_token(self) -> None:
        if self.invalidated:
            self.access_token, self.expires_at = "fresh-token", 2_000_000_000


class _App:
    def __init__(self, required: bool) -> None:
        self.required, self.added, self.authorizer = required, {}, _Authorizer()
        self.scope_requirements: dict = {}

    def add_scope_requirements(self, req) -> None:
        self.added.update(req)

    def login_required(self) -> bool:
        return self.required

    def get_authorizer(self, rs):
        assert rs in self.added
        return self.authorizer


def test_a_stewards_token_is_freshly_refreshed_from_the_stored_login(monkeypatch):
    monkeypatch.delenv("HPC_BRIDGE_EXCHANGE_URL", raising=False)
    monkeypatch.delenv("HPC_BRIDGE_EXCHANGE_SCOPE", raising=False)
    app = _App(required=False)
    assert login.exchange_token(lambda m: app) == ("fresh-token", 2_000_000_000.0)
    assert app.authorizer.invalidated                                   # refreshed, never the cached one
    assert login.exchange_token(lambda m: _App(required=True)) is None   # no consent to the exchange: none


def test_no_exchange_scope_means_no_token_is_asked(monkeypatch):
    monkeypatch.setenv("HPC_BRIDGE_EXCHANGE_URL", "http://127.0.0.1:9/v1")
    monkeypatch.delenv("HPC_BRIDGE_EXCHANGE_SCOPE", raising=False)
    assert login.exchange_token(lambda m: pytest.fail("no app is built")) is None


# ---- the registry field (§10) ----------------------------------------------------------------------------------------

def test_node_exchange_is_optional_and_reaches_the_profile():
    import yaml

    from hpc_bridge.catalog.entry import CatalogEntry, Compute

    assert Compute.model_fields["node_exchange"].default is None
    seed = Path(server.__file__).resolve().parent / "catalog" / "seed" / "anvil.yaml"
    [anvil] = [CatalogEntry.model_validate(r) for r in yaml.safe_load(seed.read_text()) if r["id"] == "anvil"]
    personal = anvil.route("personal")
    assert anvil.compute.node_exchange == personal.compute.node_exchange == "direct"
    assert personal.profile_kwargs()["node_exchange"] == "direct"
    with pytest.raises(ValueError):
        Compute.model_validate({**anvil.compute.model_dump(), "node_exchange": "sometimes"})


def test_exchange_of_takes_the_login_token_when_the_client_needs_one(on):
    from hpc_bridge import exchange

    on.exchange.adopted.clear()
    exchange.exchange_of(on.app)
    assert on.exchange.adopted == [TOKEN]
    exchange.exchange_of(on.app)                                       # it holds a good one now: not again
    assert on.exchange.adopted == [TOKEN]
    on.app.exchange.adopt_token("a-swarms-token", time.time() + 600)   # one that expires sooner: the longer one stays
    assert on.exchange.adopted == [TOKEN]
    on.app.exchange.adopt_token("a-swarms-token", time.time() + 600, force=True)   # one that expires within the hour
    exchange.exchange_of(on.app)
    assert on.exchange.adopted[-1] == TOKEN

