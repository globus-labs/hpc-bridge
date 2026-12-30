"""Node telemetry, hpc-bridge's side (vault `Planned/Node telemetry.md`; hpc_bridge.telemetry): a prototype's tests.

What is pinned:
- one flag, read only by `config.telemetry()`, default `config.TELEMETRY_DEFAULT` (on, since 2026-12-16; 0 turns it
  off), carried as AppCtx.telemetry; it rides the stewards; no product wording says "opt-in" or "experimental"; the
  page and `hpc-bridge dashboard --help` say how to turn it off (config.TELEMETRY_OFF_WORDS);
- both settings: counterpart.json gains `telemetry_s` only with telemetry AND stewards on; off, the file and the
  install's command are byte for byte what they were;
- the reads: a record's mailbox read (stewards.read, whoever calls it) keeps its samples apart, deduplicated, only with
  telemetry on — and the steward evidence, job, block and envelope rows are the same either way; `read_once` reads
  this process's bound endpoint's live records on its exchange (never an ended one, another server's, or one on
  another exchange) and nothing with telemetry off; failures back off, a gone mailbox is read no more, a read cut
  short by the pass writes no `read_error`, a read's samples go in one write; the loop is never started off and lives
  with the process; samples are pruned on a timer whatever is live (and by the page), the table bounded in rows;
- `clean_sample`: every value typed and bounded, junk dropped;
- the ledger: samples kept per steward up to SAMPLES_KEPT, pruned by age;
- `view` and `flags_of`: joined with the ledger (the demo's six scenarios: GPU idle while billed, memory near its
  limit, an OOM kill, CPU idle while billed on a session block, a quiet steward — unknown —, and a healthy job); each
  rule's edges; silence is unknown only after a read that succeeded, and nothing ever says a node is down.

The world is tests/test_stewards.py's (a FakeExchange; a token handed in); nothing reaches a network.
"""
from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import re
import shlex
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest

from hpc_bridge import config, counterpart, governance, node_install, server, stewards, telemetry
from hpc_bridge.core import Core
from hpc_bridge.ledger import Ledger, Owner
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from hpc_bridge.telemetry import Flag, Holding, Point
from tests.fakes import FakeFacility
from tests.support.swarm_rows import set_node
from tests.test_stewards import HOUR, TOKEN, _world, no_login  # noqa: F401 - no_login: a fixture
from tests.test_telemetry_node import METRICS

ROOT = Path(__file__).resolve().parents[1]
_DOWN = re.compile(r"\b(down|dead|lost|crashed)\b", re.I)


def _demo():
    spec = importlib.util.spec_from_file_location("dashboard_demo", ROOT / "scripts" / "dashboard_demo.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(params=[False, True], ids=["telemetry-off", "telemetry-on"])
def tflag(request):
    """Both settings."""
    return request.param


# ---- the flag ------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("value", ["1", "true", "YES", "on"])
def test_a_truthy_flag_turns_telemetry_on(monkeypatch, value):
    monkeypatch.setenv("HPC_BRIDGE_TELEMETRY", value)
    assert config.telemetry() is True


@pytest.mark.parametrize("value", [None, ""])
def test_unset_or_empty_is_the_default_and_the_default_is_on(monkeypatch, capsys, value):
    if value is None:
        monkeypatch.delenv("HPC_BRIDGE_TELEMETRY", raising=False)
    else:
        monkeypatch.setenv("HPC_BRIDGE_TELEMETRY", value)
    assert config.telemetry() is config.TELEMETRY_DEFAULT is True
    assert capsys.readouterr().err == ""


@pytest.mark.parametrize("value", ["0", "false", "No", "off"])
def test_a_falsy_flag_turns_telemetry_off(monkeypatch, capsys, value):
    monkeypatch.setenv("HPC_BRIDGE_TELEMETRY", value)
    assert config.telemetry() is False
    assert capsys.readouterr().err == ""


def test_an_invalid_flag_is_the_default_said_once(monkeypatch, capsys):
    monkeypatch.setattr(config, "_SAID_INVALID_TELEMETRY", set())
    monkeypatch.setenv("HPC_BRIDGE_TELEMETRY", "maybe")
    assert config.telemetry() is config.TELEMETRY_DEFAULT
    assert "'maybe'" in capsys.readouterr().err
    assert config.telemetry() is config.TELEMETRY_DEFAULT and capsys.readouterr().err == ""


def test_an_app_carries_the_default_and_telemetry_rides_the_stewards(monkeypatch):
    for k in ("HPC_BRIDGE_STEWARDS", "HPC_BRIDGE_TELEMETRY"):   # the default, whatever leg of CI runs it
        monkeypatch.delenv(k, raising=False)
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    assert app.telemetry is config.TELEMETRY_DEFAULT is True
    assert telemetry.on(app) is (config.STEWARDS_DEFAULT and config.TELEMETRY_DEFAULT) is True
    assert not telemetry.on(AppCtx(facility=FakeFacility(), profile=Profile(), telemetry=True, stewards=False))
    assert telemetry.on(AppCtx(facility=FakeFacility(), profile=Profile(), telemetry=True, stewards=True))


@pytest.mark.parametrize(("value", "want"), [(None, "True True"), ("1", "True True"), ("0", "False False")])
def test_the_server_reads_the_flag_once_when_it_starts(value, want):
    env = {k: v for k, v in os.environ.items() if k not in ("HPC_BRIDGE_TELEMETRY",)}
    if value is not None:
        env["HPC_BRIDGE_TELEMETRY"] = value
    env["PYTHONPATH"] = str(Path(server.__file__).resolve().parents[1])
    code = ("import asyncio; from hpc_bridge import server\n"
            "async def main():\n"
            "    async with server.lifespan(server.mcp) as session:\n"
            "        app = session.app\n"
            "        print(server.TELEMETRY, app.telemetry)\n"
            "asyncio.run(main())")
    p = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=env, timeout=120)
    assert p.returncode == 0, p.stderr[-2000:]
    assert p.stdout.strip().splitlines()[-1] == want, p.stdout


def test_only_config_reads_the_variable():
    src = Path(server.__file__).resolve().parent
    named = sorted(str(p.relative_to(src)) for p in src.rglob("*") if p.is_file()
                   and p.suffix in (".py", ".sh", ".md", ".yaml", ".json")
                   and "HPC_BRIDGE_TELEMETRY" in p.read_text(errors="replace"))
    assert named == ["config.py"], named


def test_no_telemetry_wording_says_opt_in_or_experimental():
    from hpc_bridge import dashboard

    banned = re.compile(r"opt-in|opt in|experimental", re.I)
    for mod in (telemetry, dashboard):
        assert not banned.search(Path(mod.__file__).read_text()), mod.__name__
    for name in os.listdir(dashboard.PAGE_DIR):
        assert not banned.search((dashboard.PAGE_DIR / name).read_text()), name
    section = Path(counterpart.__file__).read_text().split("# ---- the telemetry role: what", 1)[1]
    assert not banned.search(section.split("# =====", 1)[0])


def test_the_page_and_the_command_s_help_say_how_to_turn_telemetry_off(capsys):
    """The readiness review (B2): telemetry on by default must say, where it is seen, how to turn it off — the page and
    `hpc-bridge dashboard --help` (the words: config.TELEMETRY_OFF_WORDS, the one module that names the variables)."""
    from hpc_bridge import dashboard

    html = dashboard.render({"v": 1, "now": 0.0, "T": 180, "facilities": [], "kinds": [], "holders": [],
                             "rules": telemetry.timeline_rules()})
    assert config.TELEMETRY_OFF_WORDS in json.loads(html.split('id="hpcb-data">', 1)[1].split("</script>", 1)[0])[
        "optOut"]
    with pytest.raises(SystemExit):
        dashboard.main(["--help"])
    said = " ".join(capsys.readouterr().out.split())
    assert "HPC_BRIDGE_TELEMETRY=0" in said and "HPC_BRIDGE_STEWARDS=0" in said and "restart" in said
    assert "within a minute" in config.TELEMETRY_OFF_WORDS and "7 days" in config.TELEMETRY_OFF_WORDS
    # review round 2: the install that rewrites counterpart.json on a facility endpoint is its next session block's
    # (a placement there installs nothing), and a server bound to the same endpoint with telemetry on still keeps them
    assert "every hpc-bridge server" in config.TELEMETRY_OFF_WORDS
    assert "a facility endpoint's next session block that carries a steward" in config.TELEMETRY_OFF_WORDS
    assert "never another job's" in config.TELEMETRY_SAMPLE_WORDS
    assert " ".join(config.TELEMETRY_SAMPLE_WORDS.split()) in said                  # what a sample holds, in --help
    assert config.TELEMETRY_SAMPLE_WORDS in json.loads(html.split('id="hpcb-data">', 1)[1].split("</script>", 1)[0])[
        "sampleWords"]                                                              # …and on the page


def test_the_user_page_quotes_the_off_and_sample_words_exactly():
    """docs/user/stewards.md quotes config.TELEMETRY_OFF_WORDS and TELEMETRY_SAMPLE_WORDS word for word (the review of
    #390: never a paraphrase that drifts from what the page and `--help` say)."""
    page = (Path(server.__file__).resolve().parents[2] / "docs" / "user" / "stewards.md").read_text()
    flat = " ".join(line.removeprefix(">").strip() for line in page.splitlines())
    flat = " ".join(flat.split())
    for words in (config.TELEMETRY_OFF_WORDS, config.TELEMETRY_SAMPLE_WORDS):
        assert " ".join(words.split()) in flat, words[:60]


# ---- both settings: counterpart.json -------------------------------------------------------------------------------

@pytest.mark.parametrize("stewards_on", [False, True], ids=["stewards-off", "stewards-on"])
def test_counterpart_json_names_the_period_only_with_telemetry_and_stewards_on(tflag, stewards_on):
    app = AppCtx(facility=FakeFacility(), profile=Profile(), stewards=stewards_on, telemetry=tflag)
    cfg = node_install.node_config(app, "https://exchange.example.invalid/v1")
    if tflag and stewards_on:
        assert cfg == {"exchange": "https://exchange.example.invalid/v1", "telemetry_s": node_install.TELEMETRY_S}
    else:
        assert cfg == {"exchange": "https://exchange.example.invalid/v1"}   # what it was
    # the bytes the install writes as counterpart.json, read back out of its command: off, byte for byte main's file
    quoted = re.search(r"printf %s ('\{[^']*\}') \| put \"\$d/counterpart.json\"", node_install.install_cmd(cfg)).group(1)
    written = shlex.split(quoted)[0].encode()
    if tflag and stewards_on:
        assert written == b'{"exchange": "https://exchange.example.invalid/v1", "telemetry_s": 60.0}'
    else:
        assert written == b'{"exchange": "https://exchange.example.invalid/v1"}'


def test_the_node_program_takes_the_period_the_install_writes():
    assert counterpart.telemetry_period({"telemetry_s": node_install.TELEMETRY_S}) == 60.0


# ---- the reads -----------------------------------------------------------------------------------------------------

@pytest.fixture
def w(tmp_path, tflag, monkeypatch, no_login):  # noqa: F811 - the imported fixture
    w = _world(tmp_path, on=True)
    w.app.telemetry = tflag
    monkeypatch.setattr(stewards, "_now", w.clock)
    monkeypatch.setattr(telemetry, "_now", w.clock)
    stewards.hand_token(w.app, TOKEN, w.clock.t + 48 * HOUR)
    w.led = Ledger.open(tmp_path / "state")
    w.app.ledger = w.led
    return w


def _box(w, kind: str = "job", ref: str = "job-0123456789ab") -> str:
    box = w.exchange.new_mailbox(kind)
    w.led.add_steward_box(kind, ref, mailbox=box, why_none=None, exchange=w.exchange.url, now=w.clock.t)
    return box


def _sample(st, **numbers):
    st.seq += 1
    ev = {"v": 1, "kind": "sample", "agent": st.agent, "seq": st.seq, "t": st.hub.clock.t, **st.identity,
          "period_s": 60.0, "node_cpu_pct": 12.0, "ncpu": 64, "mem_total_mb": 1000.0, "mem_used_mb": 100.0,
          "job_cpu_used": 1.0, "job_cpus": 4, "job_mem_mb": 50.0, "job_mem_limit_mb": 100.0, "job_oom_kills": 0,
          "gpus": None, "unknown": [], **numbers}
    st.hub.post(st.mailbox, ev)
    st.sent.append(ev)
    return ev


async def test_a_mailbox_read_keeps_samples_apart_and_only_with_telemetry_on(w, tflag):
    box = _box(w)
    st = w.exchange.steward(box, host="c001", job="1001")
    st.started()
    s1 = _sample(st)
    st.again(s1)                                    # a copy read twice: kept once
    _sample(st, node_cpu_pct=50.0)
    hb = st.heartbeat()
    w.exchange.post(box, {"v": 1, "kind": "sample", "agent": "not-a-uuid", "seq": 9})   # junk: dropped
    assert await stewards.read(w.app, "job", "job-0123456789ab") is True
    rows = w.led.stewards_of("job", "job-0123456789ab")
    assert len(rows) == 1 and rows[0]["state"] == "up" and rows[0]["last_seq"] == hb["seq"]   # evidence: as without
    kept = w.led.samples_since(0)
    if tflag:
        assert [(s["seq"], s["body"]["node_cpu_pct"]) for s in kept] == [(2, 12.0), (3, 50.0)]
        assert {s["host"] for s in kept} == {"c001"} and all(s["kind"] == "job" for s in kept)
    else:
        assert kept == []                           # dropped, as any message that is not an event was
    assert w.exchange.boxes[box] == []              # read once, either way


async def test_samples_never_move_a_steward_job_or_envelope_row(w, tflag):
    box = _box(w)
    st = w.exchange.steward(box, host="c001")
    st.started()
    await stewards.read(w.app, "job", "job-0123456789ab")
    before = [dict(r) for r in w.led._con.execute("select * from steward")]
    for _ in range(3):
        _sample(st, job_oom_kills=4)
    await stewards.read(w.app, "job", "job-0123456789ab")
    after = [dict(r) for r in w.led._con.execute("select * from steward")]
    assert before == after
    assert stewards.evidence(w.led, "job", "job-0123456789ab", w.clock.t)[0].value in ("reported", "running",
                                                                                       "silent")


def _advertises(st, *ports: int) -> dict:
    """The steward's `services` event: what its node's programs advertise, whole, on its own counter."""
    st.seq += 1
    ev = {"v": 1, "kind": "services", "agent": st.agent, "seq": st.seq, "t": st.hub.clock.t, **st.identity,
          "fabric_host": "10.20.0.7", "services": [
              {"name": f"s{p}", "port": p, "protocol": "http", "ready": True, "listening": True, "loopback_only": False,
               "meta": {}} for p in ports]}
    st.hub.post(st.mailbox, ev)
    return ev


async def test_a_mailbox_read_keeps_what_a_node_advertises_whether_telemetry_is_on_or_not(w, tflag):
    box = _box(w)
    st = w.exchange.steward(box, host="c001", job="1001")
    st.started()
    await stewards.read(w.app, "job", "job-0123456789ab")
    before = [dict(r) for r in w.led._con.execute("select * from steward")]
    old = _advertises(st, 8000)
    _advertises(st, 8000, 9000)
    st.again(old)                                   # a copy that comes late is not the node's newest word
    w.exchange.post(box, {"v": 1, "kind": "services", "agent": "not-a-uuid", "seq": 9, "services": []})
    assert await stewards.read(w.app, "job", "job-0123456789ab") is True
    [row] = w.led.services_rows()
    assert (row["kind"], row["ref"], row["agent"], row["seq"]) == ("job", "job-0123456789ab", st.agent, st.seq)
    assert [x["port"] for x in row["body"]["services"]] == [8000, 9000] and w.exchange.boxes[box] == []
    assert w.led.samples_count() == 0
    # it is no evidence of the job: its steward's row did not move
    assert [dict(r) for r in w.led._con.execute("select * from steward")] == before


async def test_read_once_reads_this_endpoint_s_live_records_on_its_exchange_only(w, tflag, monkeypatch):
    """Review (L2): a pass reads the live records of THIS process's bound endpoint, on its exchange — never an ended
    one, another endpoint's (another server's), or one on another exchange, and writes no `read_error` for those."""
    read: list[tuple[str, str]] = []

    async def fake_read(app, kind, ref, *, budget_s):
        read.append((kind, ref))
        assert budget_s <= stewards.READ_S
        return "read"

    monkeypatch.setattr(stewards, "read_how", fake_read)
    from hpc_bridge.ledger import Owner

    for env, eid in (("env-0123456789ab", w.app.state.endpoint_id), ("env-ffffffffffff", str(uuid.uuid4()))):
        w.led.add_envelope(env, facility="f", account=None, unit="node-hours", cap=10.0, deadline=w.clock.t + HOUR,
                           approved_by="s1", owner=Owner.here(), now=w.clock.t, endpoint_id=eid)
    for jid, env, state in (("job-aaaaaaaaaaaa", "env-0123456789ab", "running"),
                            ("job-bbbbbbbbbbbb", "env-0123456789ab", "done"),
                            ("job-cccccccccccc", "env-ffffffffffff", "running"),
                            ("job-dddddddddddd", "env-0123456789ab", "running")):
        w.led.reserve_job(env, jid, session="s1", worst_case=1.0, state=state, now=w.clock.t)
        if jid == "job-dddddddddddd":   # its mailbox on another exchange
            w.led.add_steward_box("job", jid, mailbox=str(uuid.uuid4()), why_none=None,
                                  exchange="https://elsewhere.example.invalid/v1", now=w.clock.t)
        else:
            _box(w, "job", jid)
    got = await telemetry.read_once(w.app)
    if tflag:
        assert read == [("job", "job-aaaaaaaaaaaa")] and got == 1
    else:
        assert read == [] and got == 0
    assert w.led.steward_box("job", "job-dddddddddddd")["read_error"] is None
    w.app.state.endpoint_id = None   # no endpoint bound: nothing is read
    read.clear()
    assert await telemetry.read_once(w.app) == 0 and read == []


async def test_a_box_whose_reads_fail_waits_longer_and_a_gone_one_is_read_no_more(w, tflag, monkeypatch):
    """Review (L2): failures back off (READ_EVERY_S × 2^(n-1), at most READ_BACKOFF_MAX_S); a mailbox the exchange
    says is gone is never read again by the loop; a read cut short changes nothing."""
    if not tflag:
        return
    how = {"job-aaaaaaaaaaaa": "failed", "job-bbbbbbbbbbbb": "gone", "job-cccccccccccc": "cut"}
    read: list[str] = []

    async def fake_read(app, kind, ref, *, budget_s):
        read.append(ref)
        return how[ref]

    monkeypatch.setattr(stewards, "read_how", fake_read)
    from hpc_bridge.ledger import Owner

    w.led.add_envelope("env-0123456789ab", facility="f", account=None, unit="node-hours", cap=10.0,
                       deadline=w.clock.t + HOUR, approved_by="s1", owner=Owner.here(), now=w.clock.t,
                       endpoint_id=w.app.state.endpoint_id)
    for jid in how:
        w.led.reserve_job("env-0123456789ab", jid, session="s1", worst_case=1.0, state="running", now=w.clock.t)
        _box(w, "job", jid)
    await telemetry.read_once(w.app)
    assert sorted(read) == sorted(how)
    loc = stewards.local(w.app)
    fails, _until = loc.read_backoff[("job", "job-aaaaaaaaaaaa")]
    assert fails == 1 and ("job", "job-bbbbbbbbbbbb") in loc.read_gone and ("job", "job-cccccccccccc") not in (
        loc.read_backoff)
    read.clear()
    await telemetry.read_once(w.app)
    assert read == ["job-cccccccccccc"]                    # the failed one waits; the gone one is read no more
    loc.read_backoff[("job", "job-aaaaaaaaaaaa")] = (fails, 0.0)   # its wait is over
    read.clear()
    await telemetry.read_once(w.app)
    assert sorted(read) == ["job-aaaaaaaaaaaa", "job-cccccccccccc"]
    assert loc.read_backoff[("job", "job-aaaaaaaaaaaa")][0] == 2
    for n in range(2, 12):                                 # bounded: never past READ_BACKOFF_MAX_S
        loc.read_backoff[("job", "job-aaaaaaaaaaaa")] = (n, 0.0)
        await telemetry.read_once(w.app)
    left = loc.read_backoff[("job", "job-aaaaaaaaaaaa")][1] - time.monotonic()
    assert telemetry.READ_BACKOFF_MAX_S - 5 < left <= telemetry.READ_BACKOFF_MAX_S
    how["job-aaaaaaaaaaaa"] = "read"                       # a success clears it
    loc.read_backoff[("job", "job-aaaaaaaaaaaa")] = (11, 0.0)
    await telemetry.read_once(w.app)
    assert ("job", "job-aaaaaaaaaaaa") not in loc.read_backoff


async def test_a_read_cut_short_by_the_pass_s_limit_writes_no_read_error(w, tflag, monkeypatch):
    """Review (L2): a read that runs out of what its pass had left (under stewards.READ_FAIR_S) proves nothing of the
    mailbox: no `read_error`. One that hangs past a fair budget is said."""
    if not tflag:
        return
    from hpc_bridge.ledger import Owner

    async def hangs(mailbox, keep, *, budget_s):
        await asyncio.sleep(3600)

    monkeypatch.setattr(w.exchange, "read_events", hangs)
    w.led.add_envelope("env-0123456789ab", facility="f", account=None, unit="node-hours", cap=10.0,
                       deadline=w.clock.t + HOUR, approved_by="s1", owner=Owner.here(), now=w.clock.t,
                       endpoint_id=w.app.state.endpoint_id)
    w.led.reserve_job("env-0123456789ab", "job-aaaaaaaaaaaa", session="s1", worst_case=1.0, state="running",
                      now=w.clock.t)
    _box(w, "job", "job-aaaaaaaaaaaa")
    assert await telemetry.read_once(w.app, budget_s=1.0) == 0
    box = w.led.steward_box("job", "job-aaaaaaaaaaaa")
    assert box["read_error"] is None and box["read_at"] is None
    assert ("job", "job-aaaaaaaaaaaa") not in stewards.local(w.app).read_backoff
    monkeypatch.setattr(stewards, "READ_FAIR_S", 0.3)    # the same hang, given what counts as a fair read: said
    assert await stewards.read_how(w.app, "job", "job-aaaaaaaaaaaa", budget_s=0.6) == "failed"
    assert "TimeoutError" in w.led.steward_box("job", "job-aaaaaaaaaaaa")["read_error"]


async def test_a_read_keeps_its_samples_in_one_write_even_when_it_is_cut(w, tflag, monkeypatch):
    """Review (L5): a read's samples are kept together, in one ledger transaction after it — however it ended."""
    if not tflag:
        return
    box = _box(w)
    st = w.exchange.steward(box, host="c001")
    st.started()
    for _ in range(5):
        _sample(st)
    writes: list[int] = []
    real = w.led.add_samples
    monkeypatch.setattr(w.led, "add_samples", lambda kind, ref, rows: writes.append(len(rows)) or real(kind, ref,
                                                                                                         rows))
    monkeypatch.setattr(w.led, "add_sample", lambda *a, **k: pytest.fail("one sample, one write"))
    assert await stewards.read(w.app, "job", "job-0123456789ab") is True
    assert writes == [5] and len(w.led.samples_since(0)) == 5

    async def takes_then_hangs(mailbox, keep, *, budget_s):
        while w.exchange.boxes.get(mailbox):
            keep(w.exchange.boxes[mailbox].pop(0))
        await asyncio.sleep(3600)

    for _ in range(3):
        _sample(st)
    monkeypatch.setattr(w.exchange, "read_events", takes_then_hangs)
    task = asyncio.ensure_future(stewards.read(w.app, "job", "job-0123456789ab", budget_s=30.0))
    await asyncio.sleep(0.2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert writes == [5, 3] and len(w.led.samples_since(0)) == 8   # taken off the exchange: kept


# ---- the reads an agent's look makes (`refresh`) ------------------------------------------------------------------

ONLY_ON = pytest.mark.parametrize("tflag", [True], indirect=True, ids=["telemetry-on"])
A, B = ("job", "job-aaaaaaaaaaaa"), ("job", "job-bbbbbbbbbbbb")


def _two_live_jobs(w) -> None:
    from hpc_bridge.ledger import Owner

    w.led.add_envelope("env-0123456789ab", facility="f", account=None, unit="node-hours", cap=10.0,
                       deadline=w.clock.t + HOUR, approved_by="s1", owner=Owner.here(), now=w.clock.t,
                       endpoint_id=w.app.state.endpoint_id)
    for key in (A, B):
        w.led.reserve_job("env-0123456789ab", key[1], session="s1", worst_case=1.0, state="running", now=w.clock.t)
        _box(w, *key)


@pytest.fixture
def slow_reads(w, monkeypatch):
    """Two live jobs, and reads that end only when the test says (`go`): `read` lists those that began."""
    from types import SimpleNamespace

    _two_live_jobs(w)
    out = SimpleNamespace(read=[], go=asyncio.Event(), how="read")

    async def fake_read(app, kind, ref, *, budget_s):
        assert not app.lock.locked()
        out.read.append((kind, ref))
        await out.go.wait()
        if out.how == "read":
            w.led.read_result(kind, ref, ok=True, now=w.clock.t)
        return out.how

    monkeypatch.setattr(stewards, "read_how", fake_read)
    return out


async def _until(holds) -> None:
    for _ in range(500):
        if holds():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("it did not come to hold in 5 s")


@ONLY_ON
async def test_a_refresh_reads_only_what_is_asked_and_no_mailbox_just_read(w, slow_reads):
    slow_reads.go.set()
    assert await telemetry.refresh(w.app, w.led, {A}) == 0 and slow_reads.read == [A]
    assert await telemetry.refresh(w.app, w.led, {A}) == 0 and slow_reads.read == [A]      # read a moment ago
    assert await telemetry.refresh(w.app, w.led) == 0 and slow_reads.read == [A, B]        # all: the one not yet read
    w.clock.t += telemetry.FRESH_S
    assert await telemetry.refresh(w.app, w.led, {B}) == 0 and slow_reads.read == [A, B, B]
    assert await telemetry.refresh(w.app, w.led, {("job", "job-ffffffffffff")}) == 0       # nothing of ours to read
    assert len(slow_reads.read) == 3 and stewards.local(w.app).reading == {}


@ONLY_ON
async def test_two_looks_at_once_read_a_mailbox_once_and_neither_skips_the_other_s(w, slow_reads):
    one = asyncio.ensure_future(telemetry.refresh(w.app, w.led, {A}))
    two = asyncio.ensure_future(telemetry.refresh(w.app, w.led, {A}))
    other = asyncio.ensure_future(telemetry.refresh(w.app, w.led, {B}))
    await _until(lambda: len(slow_reads.read) == 2)
    assert sorted(slow_reads.read) == [A, B] and not any(t.done() for t in (one, two, other))
    slow_reads.go.set()
    assert await asyncio.gather(one, two, other) == [0, 0, 0]
    assert sorted(slow_reads.read) == [A, B] and stewards.local(w.app).reading == {}


@ONLY_ON
async def test_a_cancelled_look_ends_no_read_and_leaves_no_other_caller_stuck(w, slow_reads):
    first = asyncio.ensure_future(telemetry.refresh(w.app, w.led, {A}))
    await _until(lambda: slow_reads.read == [A])
    second = asyncio.ensure_future(telemetry.refresh(w.app, w.led, {A}))
    await asyncio.sleep(0)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    slow_reads.go.set()
    assert await second == 0 and slow_reads.read == [A]        # the read went on, and the second had its answer
    assert stewards.local(w.app).reading == {}
    # the pass itself cancelled before its first step (the server's shutdown): what it had claimed is free again
    w.clock.t += telemetry.FRESH_S
    third = asyncio.ensure_future(telemetry.refresh(w.app, w.led, {B}))
    await asyncio.sleep(0)
    [task] = w.app.reconciler.running("telemetry refresh")
    task.cancel()
    assert await asyncio.wait_for(third, 5) == 1 and slow_reads.read == [A]
    assert stewards.local(w.app).reading == {}
    assert await telemetry.refresh(w.app, w.led, {B}) == 0 and slow_reads.read == [A, B]


@ONLY_ON
async def test_a_refresh_is_bounded_and_says_how_many_it_did_not_read(w, slow_reads, monkeypatch):
    monkeypatch.setattr(telemetry, "REFRESH_S", 0.3)
    t0 = time.monotonic()
    assert await telemetry.refresh(w.app, w.led) == 2
    assert 0.25 <= time.monotonic() - t0 < 20.0
    assert sorted(slow_reads.read) == [A, B]
    assert await telemetry.refresh(w.app, w.led, {A}) == 1 and len(slow_reads.read) == 2   # still on its way: waited for
    slow_reads.how = "failed"
    slow_reads.go.set()
    await _until(lambda: not stewards.local(w.app).reading)
    assert await telemetry.refresh(w.app, w.led, {A}) == 1 and len(slow_reads.read) == 2   # it waits after a failure
    assert await telemetry.refresh(w.app, w.led) == 2


@ONLY_ON
async def test_a_whole_refresh_against_an_exchange_that_does_not_answer_is_over_in_its_time(w, monkeypatch):
    """The real read path (stewards.read_how), its exchange silent: REFRESH_S at most, at its own values."""
    _two_live_jobs(w)

    async def hangs(mailbox, keep, *, budget_s):
        await asyncio.sleep(3600)

    monkeypatch.setattr(w.exchange, "read_events", hangs)
    t0 = time.monotonic()
    assert await telemetry.refresh(w.app, w.led) == 2
    assert time.monotonic() - t0 < 20.0 and telemetry.REFRESH_S <= 2.5
    await _until(lambda: not stewards.local(w.app).reading)


@ONLY_ON
async def test_a_look_that_ends_leaves_its_read_the_time_of_any_other(w, monkeypatch):
    """The exchange has sent what a read takes before the read hands it on: one cut short by the look's own 2.5 s lost
    a job's `exit` for good. The call goes on without it; the read has the budget of the minute's pass."""
    _two_live_jobs(w)
    given: list[float] = []
    go = asyncio.Event()

    async def slow(app, kind, ref, *, budget_s):
        given.append(budget_s)
        await go.wait()
        w.led.read_result(kind, ref, ok=True, now=w.clock.t)
        return "read"

    monkeypatch.setattr(stewards, "read_how", slow)
    monkeypatch.setattr(telemetry, "REFRESH_S", 0.2)
    assert await telemetry.refresh(w.app, w.led, {A}) == 1
    assert given == [stewards.READ_S] and stewards.READ_S > 2.5       # as `read_once` gives it
    go.set()
    await _until(lambda: not stewards.local(w.app).reading)
    assert await telemetry.refresh(w.app, w.led, {A}) == 0 and len(given) == 1   # what it brought is there


def test_a_pass_reads_the_node_jobs_of_every_client_of_its_server(tmp_path):
    """…wherever they run: here at a facility nothing is bound to now. One client's view makes the pass for all of
    them, those that left too; another server's job there is its own to read."""
    app, led, now = AppCtx(facility=FakeFacility(), profile=Profile()), Ledger.open(tmp_path), time.time()
    session = Core(app)
    a, b, gone = (session.new_client() for _ in range(3))
    session.release_client(gone)
    for n, token in enumerate((a.session_token, b.session_token, gone.session_token, "another-server")):
        led.add_envelope(f"env-{n:012d}", facility="elsewhere", account=None, unit="node-hours", cap=4.0,
                         deadline=now + HOUR, approved_by=token, owner=Owner.here())
        led.reserve_job(f"env-{n:012d}", f"job-{n:012d}", session=token, worst_case=1.0, source="pool_block")
        led.update_job(f"job-{n:012d}", mailbox=f"box-{n}", lead_agent=f"agent-{n}")
    for view in (app, app.for_client(b)):
        assert {j["mailbox"] for j in telemetry._node_jobs_to_read(view, led, set())} == {"box-0", "box-1", "box-2"}


@ONLY_ON
async def test_the_minute_s_pass_and_a_look_never_read_one_mailbox_at_once(w, slow_reads):
    look = asyncio.ensure_future(telemetry.refresh(w.app, w.led, {A}))
    await _until(lambda: slow_reads.read == [A])
    minute = asyncio.ensure_future(telemetry.read_once(w.app))
    await _until(lambda: len(slow_reads.read) == 2)
    assert slow_reads.read == [A, B]                           # the pass leaves A to the look
    joined = asyncio.ensure_future(telemetry.refresh(w.app, w.led, {B}))
    await asyncio.sleep(0.05)
    slow_reads.go.set()
    assert await asyncio.gather(look, minute, joined) == [0, 1, 0] and slow_reads.read == [A, B]


@ONLY_ON
async def test_nothing_is_read_or_left_claimed_with_the_server_closing(w, slow_reads):
    await w.app.reconciler.close()
    assert await telemetry.refresh(w.app, w.led) == 2 and slow_reads.read == []
    assert stewards.local(w.app).reading == {}


@pytest.mark.parametrize("tflag", [False], indirect=True, ids=["telemetry-off"])
async def test_a_refresh_with_telemetry_off_reads_nothing(w, slow_reads):
    assert await telemetry.refresh(w.app, w.led) == 0 and slow_reads.read == []


async def test_a_read_for_the_services_happens_whatever_telemetry_says_and_soon_again(w, tflag, slow_reads):
    """`read_now`, what status(detail="services") asks: the same reads, claims and bounds as a look's, but not again
    only within the asker's own time (`fresh_s`)."""
    slow_reads.go.set()
    assert await telemetry.read_now(w.app, w.led, {A}, fresh_s=2.0) == 0 and slow_reads.read == [A]
    assert await telemetry.read_now(w.app, w.led, {A}, fresh_s=2.0) == 0 and slow_reads.read == [A]
    w.clock.t += 2.0
    assert telemetry.FRESH_S > 2.0
    assert await telemetry.read_now(w.app, w.led, {A}, fresh_s=2.0) == 0 and slow_reads.read == [A, A]
    assert await telemetry.read_now(w.app, w.led, fresh_s=2.0) == 0 and slow_reads.read == [A, A, B]
    assert stewards.local(w.app).reading == {}


async def test_two_asks_for_the_services_at_once_read_a_mailbox_once(w, tflag, slow_reads):
    one = asyncio.ensure_future(telemetry.read_now(w.app, w.led, {A}, fresh_s=2.0))
    two = asyncio.ensure_future(telemetry.read_now(w.app, w.led, {A}, fresh_s=2.0))
    await _until(lambda: slow_reads.read == [A])
    assert not one.done() and not two.done() and not w.app.lock.locked()
    slow_reads.go.set()
    assert await asyncio.gather(one, two) == [0, 0] and slow_reads.read == [A]


async def test_with_stewards_off_no_steward_s_mailbox_is_read_for_them(w, tflag, slow_reads):
    slow_reads.go.set()
    w.app.stewards = False
    assert await telemetry.read_now(w.app, w.led, {A}, fresh_s=2.0) == 0
    assert await telemetry.read_now(w.app, w.led, fresh_s=2.0) == 0 and slow_reads.read == []


async def test_a_services_answer_is_bounded_with_the_exchange_silent(w, tflag, monkeypatch):
    """The real read path: the ask is over in REFRESH_S and says what it could not read."""
    from hpc_bridge import services
    from hpc_bridge.agents import IMPLICIT

    _two_live_jobs(w)

    async def hangs(mailbox, keep, *, budget_s):
        await asyncio.sleep(3600)

    monkeypatch.setattr(w.exchange, "read_events", hangs)
    t0 = time.monotonic()
    out = await services.answer(w.app, IMPLICIT)
    assert time.monotonic() - t0 < 20.0 and out.phase == "listed"
    assert "2 mailboxes that services come through could not be read now" in out.notice
    await _until(lambda: not stewards.local(w.app).reading)


async def test_the_loop_is_never_started_off_and_lives_with_the_process(w, tflag):
    """Review (L1): the loop no longer ends when nothing is live — its prune runs on a timer whatever is live."""
    w.app.batch_autoloop = True
    telemetry.ensure_reads(w.app)
    task = stewards.local(w.app).telemetry
    if not tflag:
        assert task is None
        return
    await asyncio.sleep(0.2)
    assert not task.done()      # nothing live: it waits for the next pass (and the next prune), it does not end
    task.cancel()


def _old_samples(led, now: float, n: int = 100, age: float = 9 * 86400.0) -> None:
    a = str(uuid.uuid4())
    led.add_samples("job", "job-0123456789ab", [(telemetry.clean_sample({
        "v": 1, "kind": "sample", "agent": a, "seq": 2 + i, "t": now - age + 60 * i}), now - age + 60 * i)
        for i in range(n)])


async def test_the_loop_prunes_what_was_advertised_with_no_sample_kept_too(w, tflag):
    """With telemetry off nothing but the services is kept: the loop that prunes runs for them as well."""
    from hpc_bridge import services

    assert services.take(w.led, "job", "job-0123456789ab", {
        "v": 1, "kind": "services", "agent": str(uuid.uuid4()), "seq": 2, "t": 0.0, "services": []}, 0.0)
    w.app.batch_autoloop = True
    telemetry.ensure_reads(w.app)
    task = stewards.local(w.app).telemetry
    assert task is not None
    await _until(lambda: not w.led.has_services())
    if tflag:
        task.cancel()
    else:
        await asyncio.wait_for(task, 5)              # nothing left to expire


async def test_samples_past_their_week_are_pruned_with_nothing_live_and_telemetry_on_or_off(w, tflag, tmp_path):
    """Review (L1, the probe's (a)): with no record live the loop still prunes — with telemetry on it lives with the
    process; with it off it runs while samples are kept, prunes them and ends; and the page prunes on load."""
    from hpc_bridge import dashboard

    _old_samples(w.led, w.clock.t)
    assert w.led.samples_count() == 100
    w.app.batch_autoloop = True
    telemetry.ensure_reads(w.app)
    task = stewards.local(w.app).telemetry
    if tflag:
        for _ in range(100):
            if w.led.samples_count() == 0:
                break
            await asyncio.sleep(0.02)
        assert w.led.samples_count() == 0 and not task.done()    # pruned; the loop lives on
        task.cancel()
    else:
        await asyncio.wait_for(task, 5)                          # pruned, then ended: nothing left to expire
        assert w.led.samples_count() == 0 and task.exception() is None
    w.app.batch_autoloop = False
    _old_samples(w.led, time.time())
    stewards.local(w.app).pruned_at = time.monotonic()           # pruned a moment ago: not again for PRUNE_EVERY_S
    await telemetry.housekeep(w.app)
    assert w.led.samples_count() == 100
    dashboard.page(tmp_path / "state", hours=3.0)                # the page: pruned on load
    assert w.led.samples_count() == 0


async def test_a_prune_is_bounded_transactions_with_the_event_loop_free_between(w, tflag, monkeypatch):
    """Review round 2 (the reviewer's probe_prune and probe_prune_old): one prune transaction over 300,000 expired rows
    held the event loop and the ledger's write lock ~3 s. A prune is now transactions of at most PRUNE_CHUNK rows,
    the loop free between each."""
    monkeypatch.setattr(telemetry, "PRUNE_CHUNK", 1000)
    for _ in range(35):
        _old_samples(w.led, w.clock.t, n=100)
    assert w.led.samples_count() == 3500
    chunks: list[int] = []
    real = w.led.prune_samples_chunk
    monkeypatch.setattr(w.led, "prune_samples_chunk", lambda *a, **k: chunks.append(real(*a, **k)) or chunks[-1])
    ticks: list[int] = []

    async def ticker() -> None:
        while True:
            ticks.append(len(chunks))
            await asyncio.sleep(0)

    t = asyncio.ensure_future(ticker())
    await asyncio.sleep(0)
    assert await telemetry.prune_async(w.led) == 3500
    t.cancel()
    assert chunks == [1000, 1000, 1000, 500, 0] and w.led.samples_count() == 0
    assert {1, 2, 3} <= set(ticks)                                # the loop ran between the chunks


async def test_no_prune_at_a_placement_or_at_the_bind(w, tflag):
    """Review round 2: the prune ran synchronously from `ensure_rotation` — at the bind, and at a placement under
    app.lock. It runs only in the telemetry loop's own task now."""
    _old_samples(w.led, w.clock.t)
    stewards.ensure_rotation(w.app)              # (batch_autoloop off: no loop task either)
    telemetry.ensure_reads(w.app)
    assert w.led.samples_count() == 100


async def test_the_server_s_shutdown_ends_the_telemetry_loop_and_the_rotation(w, tflag):
    loc = stewards.local(w.app)
    loc.telemetry = w.app.reconciler.start("telemetry reads", asyncio.sleep(3600))
    loc.rotation = w.app.reconciler.start("steward rotation", asyncio.sleep(3600))
    await server.Core(w.app).close()
    await asyncio.sleep(0)
    assert loc.telemetry.cancelled() and loc.rotation.cancelled()


def test_the_table_is_bounded_whatever_the_number_of_stewards(tmp_path, monkeypatch):
    from hpc_bridge import ledger

    monkeypatch.setattr(ledger, "SAMPLES_MAX", 250)
    led = Ledger.open(tmp_path)
    now = time.time()
    for hours in (3, 2, 1):   # three stewards' 100 minutes each, the first the oldest
        _old_samples(led, now, n=100, age=hours * 3600.0)
    assert led.samples_count() == 300
    assert telemetry.prune(led, now) == 50 and led.samples_count() == 250
    assert min(s["at"] for s in led.samples_since(0)) == now - 3 * 3600.0 + 60 * 50   # the oldest 50 went


# ---- clean_sample ------------------------------------------------------------------------------------------------

AGENT = str(uuid.uuid4())


@pytest.mark.parametrize("ev", [None, [], {"v": 2, "kind": "sample", "agent": AGENT, "seq": 1},
                                {"v": 1, "kind": "heartbeat", "agent": AGENT, "seq": 1},
                                {"v": 1, "kind": "sample", "agent": "x", "seq": 1},
                                {"v": 1, "kind": "sample", "agent": AGENT, "seq": 0},
                                {"v": 1, "kind": "sample", "agent": AGENT, "seq": True}])
def test_what_is_not_a_sample_is_none(ev):
    assert telemetry.clean_sample(ev) is None


def test_every_value_is_typed_and_bounded():
    got = telemetry.clean_sample({
        "v": 1, "kind": "sample", "agent": AGENT, "seq": 3, "t": 5.0, "host": "<script>alert(1)</script>",
        "node_cpu_pct": 140.0, "load1": -1, "ncpu": True, "mem_total_mb": float("inf"), "mem_used_mb": float("nan"),
        "job_cpu_used": "7", "job_oom_kills": 2, "gpus": [{"util": 50, "mem": -3, "total": "x"}, "junk"] * 20,
        "unknown": ["gpu", "rm -rf", "node", "gpu"], "extra": "dropped"})
    assert got is not None and got["host"] is None and got["node_cpu_pct"] == 100.0
    assert (got["load1"], got["ncpu"], got["mem_total_mb"], got["mem_used_mb"], got["job_cpu_used"]) == (
        None, None, None, None, None)
    assert got["job_oom_kills"] == 2.0 and got["unknown"] == ["gpu", "node"] and "extra" not in got
    # at most 16 entries are looked at, and what is not a GPU among them dropped
    assert len(got["gpus"]) == 8 and got["gpus"][0] == {"util": 50.0, "mem": None, "total": None}
    assert "custom" not in got and "custom_age_s" not in got      # a job that writes no numbers itself: no key at all


def test_an_integer_past_a_float_s_range_is_no_number_either():
    """JSON has them, and math.isfinite raises for one: the sample would be lost, and the read of the evidence beside
    it failed."""
    huge = json.loads("1" + "0" * 400)
    got = telemetry.clean_sample({
        "v": 1, "kind": "sample", "agent": AGENT, "seq": 3, "t": huge, "node_cpu_pct": huge, "load1": huge,
        "ncpu": -huge, "mem_total_mb": 4000, "gpus": [{"util": huge, "mem": 5, "total": huge}]})
    assert got is not None and (got["t"], got["node_cpu_pct"], got["load1"], got["ncpu"]) == (None, None, None, None)
    assert got["mem_total_mb"] == 4000.0 and got["gpus"] == [{"util": None, "mem": 5.0, "total": None}]


@pytest.mark.parametrize(("raw", "kept", "dropped"), METRICS, ids=[str(i) for i in range(len(METRICS))])
def test_a_job_s_own_metrics_are_checked_again_here_by_the_node_s_rule(raw, kept, dropped):
    """What comes off the exchange is not trusted to be what the node program checked: the same rule, written twice
    (this module never imports the node's), over one table."""
    assert telemetry.clean_metrics(raw) == counterpart.clean_metrics(raw) == (kept, dropped)
    got = telemetry.clean_sample({"v": 1, "kind": "sample", "agent": AGENT, "seq": 1, "custom": raw,
                                  "custom_age_s": 12.5, "unknown": ["gpu"]})
    assert got is not None and got["unknown"] == (["custom", "gpu"] if dropped else ["gpu"])
    assert {k: got[k] for k in ("custom", "custom_age_s") if k in got} == (
        {"custom": kept, "custom_age_s": 12.5} if kept else {})
    json.dumps(got, allow_nan=False)


def test_the_node_s_word_that_a_metrics_file_was_no_use_is_kept():
    got = telemetry.clean_sample({"v": 1, "kind": "sample", "agent": AGENT, "seq": 1, "unknown": ["custom"]})
    assert got is not None and got["unknown"] == ["custom"] and "custom" not in got


def test_the_node_s_word_that_its_job_s_cpu_was_not_read_is_kept():
    got = telemetry.clean_sample({"v": 1, "kind": "sample", "agent": AGENT, "seq": 1, "job_mem_mb": 4096.0,
                                  "unknown": ["gpu", "cpu"]})
    assert got is not None and got["unknown"] == ["cpu", "gpu"] and got["job_mem_mb"] == 4096.0


@pytest.mark.parametrize("age", [None, "12", True, -1.0, float("nan"), float("inf")])
def test_metrics_with_no_age_are_not_kept(age):
    """Their age is what tells a running job's numbers from those an earlier run left: with none, they say nothing."""
    got = telemetry.clean_sample({"v": 1, "kind": "sample", "agent": AGENT, "seq": 1, "custom": {"loss": 0.5},
                                  "custom_age_s": age})
    assert got is not None and got["unknown"] == ["custom"] and "custom" not in got and "custom_age_s" not in got


# ---- the ledger ----------------------------------------------------------------------------------------------------

def test_samples_are_kept_per_steward_up_to_their_bound_and_pruned_by_age(tmp_path, monkeypatch):
    from hpc_bridge import ledger

    monkeypatch.setattr(ledger, "SAMPLES_KEPT", 3)
    led = Ledger.open(tmp_path)
    for seq in range(1, 7):
        s = telemetry.clean_sample({"v": 1, "kind": "sample", "agent": AGENT, "seq": seq, "t": float(seq)})
        assert led.add_sample("job", "job-0123456789ab", s, at=100.0 + seq)
        assert not led.add_sample("job", "job-0123456789ab", s, at=100.0 + seq)   # its copy
    assert [s["seq"] for s in led.samples_since(0)] == [4, 5, 6]
    assert led.prune_samples(105.5) == 2 and [s["seq"] for s in led.samples_since(0)] == [6]


@pytest.mark.parametrize("fleet", [pytest.param(False, id="demo"),
                                   pytest.param(True, id="fleet", marks=pytest.mark.slow)])
def test_each_steward_s_newest_samples_are_what_its_flags_need(tmp_path, fleet):
    """What the tool reads in place of a whole hour of every node: the newest IDLE_N of each, found by the index — and
    the flags they give are those the whole window gives."""
    demo, now = _demo(), time.time()
    (demo.build_fleet if fleet else demo.build)(tmp_path, now)
    led = Ledger.open(tmp_path)
    since, n = now - HOUR, telemetry.IDLE_N
    each: dict[str, list] = {}
    for s in led.samples_since(since):
        each.setdefault(s["agent"], []).append(s)
    newest = led.newest_samples(since, n)
    assert newest == [s for rows in each.values() for s in sorted(rows, key=lambda s: s["seq"])[-n:]]
    assert len(each) > (500 if fleet else 4)
    whole = {h.agent: _keys(h) for h in telemetry.view(led, now, hours=1.0)}
    assert {h.agent: _keys(h) for h in telemetry.view(led, now, hours=1.0, samples=newest)} == whole
    agent, rows = next(iter(each.items()))
    assert led.samples_of(agent, since) == rows and led.samples_of(agent, now + 1) == []
    plan = " ".join(str(r["detail"]) for r in led._con.execute(
        "explain query plan select * from node_sample where agent = ? and at >= ? order by seq", (agent, since)))
    assert "SEARCH" in plan and "agent=?" in plan, plan                         # not all the table's samples
    led.close()


def test_the_sample_before_a_time_is_by_its_node_s_clock_and_never_after_it_was_read(tmp_path):
    led = Ledger.open(tmp_path)
    for seq, (t, at) in enumerate([(100.0, 101.0), (160.0, 161.0), (None, 221.0), (900.0, 281.0)], 1):
        led.add_samples("job", "job-0123456789ab", [({"agent": AGENT, "seq": seq, "t": t, "host": "n1"}, at)])
    led.add_samples("job", "job-0123456789ab", [({"agent": str(uuid.uuid4()), "seq": 9, "t": 1.0, "host": "n2"}, 2.0)])

    def before(at):
        got = led.sample_before(AGENT, at)
        return got and got["seq"]

    assert [before(at) for at in (100.0, 100.5, 161.0, 222.0, 281.0, 281.5)] == [None, 1, 2, 3, 3, 4]
    led.close()


# ---- the view and the flags --------------------------------------------------------------------------------------

def test_the_demo_s_six_scenarios_are_flagged_as_their_rules_say(tmp_path):
    demo = _demo()
    now = time.time()
    refs = demo.build(tmp_path, now)
    led = Ledger.open(tmp_path)
    hs = telemetry.view(led, now, hours=6.0)
    by_ref = {h.ref: h for h in hs}
    keys = {name: sorted(f.key for f in by_ref[ref].flags) for name, ref in refs.items()}
    assert keys == {"gpu_idle": ["gpu_idle_billed"], "mem_near": ["mem_near_limit"],
                    "oom": ["mem_near_limit", "oom_kill"], "block": ["cpu_idle_billed"], "quiet": ["silent"],
                    "healthy": []}, keys
    assert hs[0].ref == refs["oom"]                     # the worst first
    gpu = by_ref[refs["gpu_idle"]]
    assert gpu.live and gpu.bills_gpu and gpu.host == "g001"
    assert gpu.billing.startswith("holds 32 GPU-hours: charged and committed by the scheduler's accounting")
    assert by_ref[refs["quiet"]].billing.startswith("holds 6.4 node-hours: its worst case")   # not metered yet
    block = by_ref[refs["block"]]
    assert block.holder.startswith("block blk-") and "held" in block.billing and not block.bills_gpu
    assert not by_ref[refs["oom"]].live                              # failed: it bills nothing now
    quiet = next(f for f in by_ref[refs["quiet"]].flags)
    assert quiet.level == "unknown" and "unknown" in quiet.detail
    assert telemetry.summary(hs) == {"shown": 6, "live": 5, "hosts": 5, "critical": 1, "serious": 1, "warning": 3,
                                     "unknown": 1}


def _h(pts: list[Point], *, live: bool = True, bills_gpu: bool = True, read_at: float | None = 0.0,
       now: float = 0.0) -> Holding:
    h = Holding(kind="job", ref="job-0123456789ab", agent=AGENT, holder="job job-0123456789ab", live=live,
                bills_gpu=bills_gpu, read_at=read_at if read_at is None else now - 5, points=pts)
    h.flags = telemetry.flags_of(h, now)
    return h


def _pt(t: float, *, gpu: float | None = None, cpu: float | None = 50.0, mem: float | None = None,
        oom: int = 0) -> Point:
    raw = {"job_oom_kills": oom, "job_mem_limit_mb": 1000.0, "period_s": 60.0}
    return Point(at=t, t=t, cpu_pct=cpu, mem_pct=mem, node_cpu_pct=None, node_mem_pct=None, gpu_mean=gpu,
                 gpu_max=gpu, gpus=0 if gpu is None else 4, raw=raw)


def _keys(h: Holding) -> list[str]:
    return sorted(f.key for f in h.flags)


def test_gpu_idle_needs_its_whole_run_of_samples_every_gpu_and_a_live_billed_record():
    now = 1000.0 * 60
    idle = [_pt(now - 60 * (5 - i), gpu=2.0) for i in range(5)]
    assert _keys(_h(idle, now=now)) == ["gpu_idle_billed"]
    assert _keys(_h(idle[1:], now=now)) == []                                   # four samples: not yet
    assert _keys(_h(idle[:4] + [_pt(now, gpu=60.0)], now=now)) == []            # a GPU busy: no
    assert _keys(_h(idle, live=False, now=now)) == []                           # not billing now: no
    assert _keys(_h(idle, bills_gpu=False, now=now)) == []                      # bills no GPU: no
    assert _keys(_h([_pt(now - 3000, gpu=1.0)] + idle[1:], now=now)) == []      # a gap in the five: no stretch
    stale = _h(idle, now=now + 3600)                                            # an hour on, nothing newer read
    assert _keys(stale) == ["silent"]                                           # it says nothing of now: unknown


def test_cpu_idle_oom_and_memory_near_the_limit():
    now = 1000.0 * 60
    assert _keys(_h([_pt(now - 60 * (5 - i), cpu=1.0) for i in range(5)], bills_gpu=False, now=now)) == [
        "cpu_idle_billed"]
    unread = [_pt(now - 60 * (5 - i), cpu=None) for i in range(5)]              # its CPU unread: not known, not idle
    assert _keys(_h(unread, bills_gpu=False, now=now)) == []
    assert _keys(_h([_pt(now, mem=95.0)], now=now)) == ["mem_near_limit"]
    assert _keys(_h([_pt(now, mem=80.0)], now=now)) == []
    h = _h([_pt(now, oom=2)], live=False, now=now)                               # an OOM kill: whatever its state
    assert _keys(h) == ["oom_kill"] and h.flags[0].level == "critical"


def test_silence_is_unknown_and_only_after_a_read_that_succeeded():
    now = 1000.0 * 60
    fresh = [_pt(now - 30)]
    assert _keys(_h(fresh, now=now)) == []
    assert _keys(_h([_pt(now - 600)], now=now)) == ["silent"]                   # nothing for 10 min, read 5 s ago
    h = Holding(kind="job", ref="r", agent=AGENT, holder="job r", live=True, read_at=now - 900, points=[_pt(now - 900)])
    assert _keys(Holding(**{**h.__dict__, "flags": telemetry.flags_of(h, now)})) == ["unread"]   # OUR reads are stale
    none = Holding(kind="job", ref="r", agent=AGENT, holder="job r", live=True, read_at=now - 5)
    assert [f.key for f in telemetry.flags_of(none, now)] == ["no_sample"]
    for f in telemetry.flags_of(h, now) + telemetry.flags_of(none, now) + _h([_pt(now - 600)], now=now).flags:
        assert f.level == "unknown" and not _DOWN.search(f.label + " " + f.detail), f


def test_no_flag_ever_says_a_node_is_down():
    flags: list[Flag] = []
    now = 1000.0 * 60
    for pts in ([_pt(now - 60 * (5 - i), gpu=1.0, cpu=1.0, mem=99.0, oom=1) for i in range(5)], []):
        for read_at in (None, now - 5):
            h = Holding(kind="job", ref="r", agent=AGENT, holder="h", live=True, bills_gpu=True, read_at=read_at,
                        points=pts)
            flags += telemetry.flags_of(h, now)
    assert {f.key for f in flags} >= {"oom_kill", "gpu_idle_billed", "cpu_idle_billed", "mem_near_limit", "unread",
                                      "no_sample"}
    for f in flags:
        assert f.level in telemetry.LEVELS and not _DOWN.search(f.label + " " + f.detail), f


def test_an_ended_record_s_steward_with_no_sample_is_not_shown(tmp_path):
    """Telemetry off on its node (or a steward that never sampled): an ended record's steward has nothing to show;
    a live one's is shown, said unknown."""
    from hpc_bridge.ledger import Owner

    led = Ledger.open(tmp_path)
    now = time.time()
    led.add_envelope("env-0123456789ab", facility="f", account=None, unit="node-hours", cap=10.0,
                     deadline=now + HOUR, approved_by="s1", owner=Owner.here(), now=now - 600)
    for jid, state in (("job-aaaaaaaaaaaa", "running"), ("job-bbbbbbbbbbbb", "done")):
        led.reserve_job("env-0123456789ab", jid, session="s1", worst_case=1.0, state=state, now=now - 600)
        led.add_steward_box("job", jid, mailbox=str(uuid.uuid4()), why_none=None, exchange="x", now=now - 500)
        led.hear("job", jid, {"v": 1, "kind": "started", "agent": str(uuid.uuid4()), "seq": 1, "t": now - 400,
                              "host": "c001", "job": "1001", "scheduler": "slurm"}, now - 399)
        led.read_result("job", jid, ok=True, now=now - 10)
    hs = telemetry.view(led, now)
    assert [(h.ref, [f.key for f in h.flags]) for h in hs] == [("job-aaaaaaaaaaaa", ["no_sample"])]


# ---- review round 1: billing never understated; a record whose steward samples bills ---------------------------------

def _env(led, now, unit="node-hours"):
    from hpc_bridge.ledger import Owner

    led.add_envelope("env-0123456789ab", facility="f", account=None, unit=unit, cap=50.0, deadline=now + HOUR,
                     approved_by="s1", owner=Owner.here(), now=now - 600)


def test_an_unmetered_job_shows_its_hold_its_worst_case(tmp_path):
    led = Ledger.open(tmp_path)
    now = time.time()
    _env(led, now)
    led.reserve_job("env-0123456789ab", "job-aaaaaaaaaaaa", session="s1", worst_case=12.0, state="running",
                    now=now - 600)
    rec = telemetry._record(led, "job", "job-aaaaaaaaaaaa", now)
    assert rec["billing"].startswith("holds 12 node-hours: its worst case")      # never "charged 0, committed 0"
    led.update_job("job-aaaaaaaaaaaa", meter_source="sacct", charged=2.0, committed=3.5)
    assert telemetry._record(led, "job", "job-aaaaaaaaaaaa", now)["billing"].startswith(
        "holds 5.5 node-hours: charged and committed by the scheduler's accounting")


def test_a_campaign_s_billing_is_read_from_its_envelope_s_job_rows(tmp_path):
    from hpc_bridge.ledger import Owner

    led = Ledger.open(tmp_path)
    now = time.time()
    _env(led, now)
    led.reserve_job("env-0123456789ab", "job-cccccccccccc", session="s1", worst_case=9.0, state="running",
                    source="campaign", now=now - 600)
    led.reserve_job("env-0123456789ab", "job-dddddddddddd", session="s1", worst_case=4.0, state="queued",
                    now=now - 600)
    led.add_campaign("cmp-0123456789ab", facility="f", endpoint_id="e", scheduler="slurm", session="s1",
                     owner=Owner.here(), uec={}, uec_hash="h", pool={}, terms={}, task_walltime_s=60.0,
                     walltime_s=HOUR, max_blocks=1, nodes=1, workers_per_node=None, drain_period_s=60.0,
                     max_idletime_s=60.0, deadline=now + HOUR, at_deadline="drain", envelope_id="env-0123456789ab",
                     job_id="job-cccccccccccc", block_request=1, now=now - 600)
    assert led.envelope("env-0123456789ab")["spent"] == 0                     # the tick-only columns: nothing yet
    rec = telemetry._record(led, "campaign", "cmp-0123456789ab", now)
    assert rec["billing"] == ("its reservation (job job-cccccccccccc) holds 9 node-hours; its envelope holds 13 "
                              "node-hours (its jobs: charged and committed, or the worst case until the meter reads "
                              "them)")


def _sampling(led, kind, ref, now, *, rows=6, cpu=0.01, gpus=None):
    agent = str(uuid.uuid4())
    led.add_steward_box(kind, ref, mailbox=str(uuid.uuid4()), why_none=None, exchange="x", now=now - 2990)
    led.hear(kind, ref, {"v": 1, "kind": "started", "agent": agent, "seq": 1, "t": now - 2900, "host": "c001",
                         "job": "2001", "scheduler": "slurm"}, now - 2899)
    for i in range(rows):
        s = telemetry.clean_sample({"v": 1, "kind": "sample", "agent": agent, "seq": 2 + i, "t": now - 360 + 60 * i,
                                    "host": "c001", "period_s": 60.0, "job_cpu_used": cpu, "job_cpus": 32,
                                    "gpus": gpus})
        led.add_sample(kind, ref, s, now - 358 + 60 * i)
    led.read_result(kind, ref, ok=True, now=now - 5)


def test_a_block_whose_steward_samples_before_its_up_at_bills(tmp_path):
    led = Ledger.open(tmp_path)
    now = time.time()
    eid = str(uuid.uuid4())
    led.record_block(eid, "blk-1", facility="f", entry=None, mep=False, scheduler="slurm", uec_hash="h",
                     partition="cpu", account=None, walltime_s=4 * HOUR, session="s1", owner_host="h", owner_pid=1,
                     owner_start=None, now=now - 3000)
    _sampling(led, "block", f"{eid}/blk-1", now)
    [h] = telemetry.view(led, now)
    assert h.live and "counted as running and billing" in h.state and [f.key for f in h.flags] == ["cpu_idle_billed"]
    led.end_blocks(eid, ["blk-1"], how="released", now=now - 1)              # the scheduler says it ended
    [h] = telemetry.view(led, now)
    assert not h.live and h.flags == []


def test_a_job_still_queued_in_the_ledger_whose_steward_samples_bills(tmp_path):
    led = Ledger.open(tmp_path)
    now = time.time()
    _env(led, now)
    led.reserve_job("env-0123456789ab", "job-aaaaaaaaaaaa", session="s1", worst_case=3.0, state="queued",
                    now=now - 600)
    _sampling(led, "job", "job-aaaaaaaaaaaa", now, cpu=20.0)
    [h] = telemetry.view(led, now)
    assert h.live and "counted as running and billing" in h.state


def test_gpu_idle_needs_requested_gpus_or_gpu_terms_never_a_listed_gpu(tmp_path):
    """Review round 1: a CPU block whose nodes nvidia-smi lists idle GPUs on bills no GPU by any evidence: no
    "GPU idle while billed"."""
    led = Ledger.open(tmp_path)
    now = time.time()
    eid = str(uuid.uuid4())
    led.record_block(eid, "blk-1", facility="f", entry=None, mep=False, scheduler="slurm", uec_hash="h",
                     partition="cpu", account=None, walltime_s=4 * HOUR, session="s1", owner_host="h", owner_pid=1,
                     owner_start=None, now=now - 3000)
    led.block_up(eid, "blk-1", "2001", at=now - 2900)
    _sampling(led, "block", f"{eid}/blk-1", now, cpu=20.0, gpus=[{"util": 0, "mem": 1, "total": 2}] * 4)
    [h] = telemetry.view(led, now)
    assert h.live and not h.bills_gpu and "gpu_idle_billed" not in [f.key for f in h.flags]


def test_cpu_idle_never_fires_on_a_job_with_busy_or_unseen_gpus():
    now = 1000.0 * 60
    busy = [Point(at=now - 60 * (4 - i), t=now - 60 * (4 - i), cpu_pct=1.6, mem_pct=None, node_cpu_pct=None,
                  node_mem_pct=None, gpu_mean=92.0, gpu_max=92.0, gpus=4, raw={"period_s": 60.0}) for i in range(5)]
    assert _keys(_h(busy, now=now)) == []                                      # one core feeding four busy GPUs
    unseen = [Point(at=p.at, t=p.t, cpu_pct=1.6, mem_pct=None, node_cpu_pct=None, node_mem_pct=None, gpu_mean=None,
                    gpu_max=None, gpus=0, raw={"period_s": 60.0, "unknown": ["gpu"]}) for p in busy]
    assert _keys(_h(unseen, bills_gpu=False, now=now)) == []                   # GPUs it cannot see: not idle
    assert _keys(_h([Point(**{**p.__dict__, "raw": {"period_s": 60.0}}) for p in unseen], bills_gpu=True,
                    now=now)) == []                                            # bills GPUs, none read: not idle


def test_the_view_reads_the_ledger_only(tmp_path):
    demo = _demo()
    now = time.time()
    demo.build(tmp_path, now)
    led = Ledger.open(tmp_path)
    tables = ("job", "envelope", "block", "steward", "steward_box", "node_sample")
    before = {t: [tuple(r) for r in led._con.execute(f"select * from {t} order by rowid")] for t in tables}
    telemetry.view(led, now)
    assert before == {t: [tuple(r) for r in led._con.execute(f"select * from {t} order by rowid")] for t in tables}
    assert json.dumps([h.holder for h in telemetry.view(led, now)])


# ---- one definition for the page and the tool ----------------------------------------------------------------------

_UNREAL = {"nan": float("nan"), "inf": float("inf"), "past-a-float": 10 ** 400, "a-bool": True, "text": "9"}


@pytest.mark.parametrize("bad", _UNREAL.values(), ids=_UNREAL)
def test_a_number_that_cannot_be_shown_never_reaches_the_page_or_a_flag(tmp_path, bad):
    """A sample's body is checked as it is read (`clean_sample`), but the ledger is a file, and Python's JSON writes and
    reads NaN and Infinity: one such row made the page's JSON refuse (`allow_nan=False`), so no page at all."""
    from hpc_bridge import dashboard
    from hpc_bridge.ledger import Owner

    now = time.time()
    led = Ledger.open(tmp_path / "state")
    led.add_envelope("env-0123456789ab", facility="f", account=None, unit="node-hours", cap=10.0,
                     deadline=now + HOUR, approved_by="s1", owner=Owner.here(), now=now - HOUR)
    led.reserve_job("env-0123456789ab", "job-0123456789ab", session="s1", worst_case=1.0, state="running",
                    now=now - HOUR)
    led.add_steward_box("job", "job-0123456789ab", mailbox=str(uuid.uuid4()), why_none=None, exchange="x",
                        now=now - HOUR)
    agent = str(uuid.uuid4())
    names = ("period_s", "node_cpu_pct", "load1", "ncpu", "mem_total_mb", "mem_used_mb", "job_cpu_used", "job_cpus",
             "job_mem_mb", "job_mem_limit_mb", "job_oom_kills")
    good = {"node_cpu_pct": 50.0, "ncpu": 8, "mem_total_mb": 1000.0, "mem_used_mb": 500.0, "gpus": [{"util": 5.0}]}
    bodies = [dict.fromkeys(names, bad) | {"gpus": [{"util": bad, "mem": bad, "total": bad}]}, good,
              {**good, "custom": {"loss": bad, "step": 3.0}, "custom_age_s": bad, "nested": {"a": [bad, 1.0]}}]
    led.add_samples("job", "job-0123456789ab", [
        ({"v": 1, "kind": "sample", "agent": agent, "seq": 2 + n, "t": now - 170 + 60 * n if n or bad == 10 ** 400 else bad,
          "host": "c0001", **body}, now - 165 + 60 * n) for n, body in enumerate(bodies)])
    led.read_result("job", "job-0123456789ab", ok=True, now=now - 5)
    payload = telemetry.timeline(led, now)
    json.loads(dashboard.script_json(payload), parse_constant=lambda c: pytest.fail(f"{c} in the page"))
    dashboard.render(payload)
    [node] = payload["holders"][0]["nodes"]
    if not isinstance(bad, bool | str):
        assert node["last"]["custom"] == {"step": 3.0} and "custom_age_s" not in node["last"]
        assert node["last"]["nested"] == {"a": [None, 1.0]}
    [h] = telemetry.view(led, now)
    assert _keys(h) == [] and h.points[0].gpu_max is None and h.points[0].node_cpu_pct is None
    led.close()


def test_a_look_at_some_records_is_the_page_s_of_them(tmp_path):
    """`only` narrows what is read, never what is said: each record's facts, holdings and flags are the whole view's —
    and a record asked for is there whatever its state, a finished or never sampled one too."""
    now = time.time()
    refs = _demo().build(tmp_path, now)
    led = Ledger.open(tmp_path)
    whole = {(h["kind"], h["ref"]): h for h in telemetry.by_holder(led, now, hours=3.0, start=now - 3 * HOUR)}
    assert {ref for _kind, ref in whole} >= set(refs.values())
    for key, all_of_it in whole.items():
        [one] = telemetry.by_holder(led, now, hours=3.0, start=now - 3 * HOUR, only={key})
        assert one == all_of_it, key
    _env(led, now)
    led.reserve_job("env-0123456789ab", "job-eeeeeeeeeeee", session="s1", worst_case=1.0, state="done", now=now)
    [ended] = telemetry.by_holder(led, now, hours=3.0, start=now - 3 * HOUR, only={("job", "job-eeeeeeeeeeee")})
    assert ended["holdings"] == [] and not ended["live"]
    assert telemetry.by_holder(led, now, hours=3.0, start=now - 3 * HOUR, only=set()) == []
    led.close()


# ---- the page's and the tool's one read: many records, few statements --------------------------------------------------

def _fleet(led: Ledger, now: float, n: int, nodes: int) -> None:
    """`n` records of each kind a look tells apart, and a swarm of `nodes` nodes: an array of two tasks whose GPUs could
    not be read, a job with no steward, one its walltime bound ended, one that was killed for memory and failed, a block
    with a steward, a block that is a job of its own with a program on each node, a campaign whose blocks are such jobs,
    and a closed swarm."""
    led._con.execute("pragma synchronous = off")
    owner, began, over = Owner.here(), now - 4 * HOUR, now - 90
    for unit in ("node-hours", "GPU-hours"):
        led.add_envelope(f"env-{unit}", facility="alpha", account=None, unit=unit, cap=1e6, deadline=now + HOUR,
                         approved_by="s1", owner=owner, now=began)

    def job(ref: str, unit: str = "node-hours", *, up: dict | None = None, envelope: str | None = None, **given) -> str:
        led.reserve_job(envelope or f"env-{unit}", ref, now=began, **{
            "session": "s1", "worst_case": 8.0, "state": "running", "scheduler": "slurm", "partition": "cpu",
            "walltime_s": 8 * HOUR, "native_id": ref[-3:], "rate": 1.0, **given})
        led.update_job(ref, **{"meter_source": "sacct", "charged": 2.0, "committed": 6.0, "metered_at": now - 60,
                               "sched_state": "RUNNING", **(up or {})})
        return ref

    def sampled(kind: str, ref: str, host: str, *, steward: bool = True, task: int | None = None, **body) -> str:
        agent = str(uuid.uuid5(uuid.NAMESPACE_DNS, ref + host))
        if steward:
            led.add_steward_box(kind, ref, mailbox=agent, why_none=None, exchange="x", now=began)
            led.hear(kind, ref, {"v": 1, "kind": "started", "agent": agent, "seq": 1, "t": began, "host": host,
                                 "job": ref[-3:], "task": task, "scheduler": "slurm"}, began)
            led.read_result(kind, ref, ok=True, now=now - 5)
        led.add_samples(kind, ref, [({
            "agent": agent, "seq": 2 + m, "t": now - 330 + 60 * m, "host": host, "period_s": 60.0, "job_cpus": 64,
            "job_cpu_used": 32.0, "job_mem_mb": 8000.0, "job_mem_limit_mb": 16000.0, "unknown": [], **body},
            now - 329 + 60 * m) for m in range(6)])
        return agent

    def swarm(sid: str, count: int, *, up: dict | None = None, **row) -> None:
        led.ask_swarm(sid, facility="alpha", endpoint_id="ep", root_id=None, coordinator="c", identity="i", terms={},
                      digest=sid, owner=owner, now=began)
        led.open_swarm(sid, now=began)
        env = led.add_envelope(f"env-{sid}", facility="alpha", account=None, unit="node-hours", cap=1e6,
                               deadline=now + HOUR, approved_by="s1", owner=owner, now=began)
        ref = job(f"job-{sid}", source="swarm", nodes=count, rate=float(count), envelope=env)
        led.add_swarm_nodes(sid, ref, count)
        for i in range(count):
            agent = sampled("job", ref, f"{sid}-n{i}", steward=False)
            set_node(led, sid, i, counterpart=agent, host=f"{sid}-n{i}", state="free")
        led.update_job(ref, started_at=began + HOUR, **(up or {}))
        led.update_swarm(sid, job_id=ref, envelope_id=env, read_at=now - 5, **row)

    swarm("open", nodes)
    for i in range(n):
        swarm(f"shut{i}", 1, up={"state": "done", "ended_at": over, "committed": 0.0}, state="closed", closed_at=over)
        array = job(f"job-array{i}", "GPU-hours", tasks=2, array_spec="0-1", gpus=2, partition="gpu",
                    up={"array_counts": '{"RUNNING": 1, "PENDING": 1}'})
        for task in (0, 1):
            sampled("job", array, f"g{task}", task=task, unknown=["gpu"])
        led.add_steward_box("job", job(f"job-alone{i}", nodes=2), mailbox=None, why_none="small", exchange=None,
                            now=began)
        job(f"job-bound{i}", up={"state": "ended", "meter_source": governance.RAN_OUT, "ended_at": over})
        sampled("job", job(f"job-failed{i}", nodes=2, up={"state": "failed", "ended_at": over, "committed": 0.0}), "c",
                job_oom_kills=1)
        for request in (f"shell{i}", f"own{i}"):
            led.record_block("ep", request, facility="alpha", entry=None, mep=False, scheduler="slurm", uec_hash="h",
                             partition="cpu", account=None, walltime_s=8 * HOUR, session="s1", owner_host="h",
                             owner_pid=1, owner_start=None, nodes=2, now=began)
            led.block_up("ep", request, f"9{i}", at=began)
        sampled("block", f"ep/shell{i}", "b0", job_cpu_used=0.0)
        own = job(f"job-own{i}", source="pool_block", nodes=2, up={"box_read_at": now - 5})
        led._con.execute("update block set row = ? where request = ?", (own, f"own{i}"))
        for k in (0, 1):
            sampled("job", own, f"o{k}", steward=False, node=k)
        pool = job(f"job-pool{i}", source="campaign", up={"meter_source": "none", "charged": 0.0, "committed": 0.0})
        led.add_campaign(f"camp-{i}", facility="alpha", endpoint_id="ep", scheduler="slurm", session="s1", owner=owner,
                         uec={}, uec_hash="h", pool={}, terms={}, task_walltime_s=60.0, walltime_s=HOUR, max_blocks=2,
                         nodes=1, workers_per_node=None, drain_period_s=60.0, max_idletime_s=60.0, deadline=now + HOUR,
                         at_deadline="drain", envelope_id="env-node-hours", job_id=pool, block_request=1, now=began)
        led._con.execute("update campaign set untied = 1 where id = ?", (f"camp-{i}",))
        block = job(f"job-block{i}", source="campaign_block", campaign_job=pool, up={"box_read_at": now - 5})
        sampled("job", block, "p", steward=False, node=0)


def _look(led: Ledger, now: float) -> list[dict]:
    """The tool's read of the last hour (hpc_bridge.telemetry_view): each node's newest samples, by what holds it."""
    since = now - HOUR
    return telemetry.by_holder(led, now, hours=1.0, start=since, samples=led.newest_samples(since, telemetry.IDLE_N))


def test_a_look_is_as_many_statements_for_two_hundred_nodes_as_for_three(tmp_path):
    """The server reads this on behalf of one client while it serves every other: a query for each record, or for each
    node, grows with the fleet (913 of them here, once)."""
    now, asked = 1_800_000_000.0, []
    for n, nodes in ((2, 3), (30, 200)):
        led = Ledger.open(tmp_path / str(nodes))
        _fleet(led, now, n, nodes)
        ran: list[str] = []
        led._con.set_trace_callback(ran.append)
        holders = _look(led, now)
        led._con.set_trace_callback(None)
        led.close()
        assert len(holders) == 1 + 8 * n and sum(len(h["holdings"]) for h in holders) == nodes + 8 * n
        asked.append(len(ran))
    assert asked[0] == asked[1] < 40, asked


def test_a_look_says_the_same_of_each_kind_of_record_read_together(tmp_path):
    """Each record's facts are its own, whichever others were read with it."""
    now = 1_800_000_000.0
    led = Ledger.open(tmp_path)
    _fleet(led, now, 2, 3)

    def told(h: dict) -> tuple:
        return (h["phase"], h["outcome"], h["unit"], h["rate"], h["billed"], h["held"], h["nodesHeld"], h["heard"],
                h["notSampled"], sorted({f.key for x in h["holdings"] for f in x.flags}))

    each = {
        "ep/own": ("running", "", "node-hours", 2.0, None, None, 2, 2, 0, []),
        "ep/shell": ("running", "", "node-hours", 2.0, None, None, 2, 1, 1, ["cpu_idle_billed"]),
        "camp-": ("running", "", "node-hours", None, None, None, 1, 1, 0, []),
        "job-array": ("running", "", "GPU-hours", 2.0, pytest.approx(2 + 1 / 60), 8.0, 2, 2, 0, []),
        "job-shut": ("ended", "done", "node-hours", 1.0, 2.0, 2.0, 1, 1, 0, []),
        "job-failed": ("ended", "failed", "node-hours", 1.0, 2.0, 2.0, 2, 1, 1, ["oom_kill"]),
        "job-alone": ("running", "", "node-hours", 1.0, pytest.approx(2 + 1 / 60), 8.0, 2, 0, 2, []),
        "job-bound": ("unconfirmed", "ended", "node-hours", 1.0, 2.0, 8.0, 1, 0, 0, [])}
    holders = _look(led, now)
    assert {h["ref"]: told(h) for h in holders} == {
        "job-open": ("running", "", "node-hours", 3.0, 8.0, 8.0, 3, 3, 0, []),
        **{f"{ref}{i}": said for ref, said in each.items() for i in (0, 1)}}
    assert [h["ref"] for h in holders][:3] == ["job-failed0", "job-failed1", "ep/shell0"]        # the worst first
    of = {h["ref"]: h for h in holders}
    assert [(n["idx"], n["host"], n["sampled"]) for n in of["job-open"]["swarm"]["nodes"]] == [
        (i, f"open-n{i}", True) for i in range(3)]
    assert (of["job-alone1"]["why"], of["job-bound1"]["held"]) == (telemetry.no_steward({"why_none": "small"}), 8.0)
    led.close()


def test_rows_read_together_are_those_read_one_by_one(tmp_path):
    led = Ledger.open(tmp_path)
    _fleet(led, 1_800_000_000.0, 2, 3)
    refs = ["job-alone1", "job-array0", "job-none", "job-alone1"]
    assert led.rows_among("job", "id", refs) == [led.job("job-array0"), led.job("job-alone1")]
    held = led.envelopes_held(["env-node-hours", "env-GPU-hours", "env-none"])
    assert held == {e: led.envelope_held(e) for e in ("env-node-hours", "env-GPU-hours")} and min(held.values()) > 0
    ran: list[str] = []
    led._con.set_trace_callback(ran.append)
    assert len(led.rows_among("job", "id", [*refs, *map(str, range(1200))])) == 2 and len(ran) == 3   # an older SQLite
    assert led.rows_among("job", "id", []) == [] and len(ran) == 3                          # takes 999 values, no more
    led.close()


@pytest.mark.parametrize(("index", "read"), [("job_by_state", lambda led: led.live_records()),
                                             ("job_by_approver", lambda led: led.session_rows("s1", ["swm-1"]))],
                         ids=["live_records", "session_rows"])
def test_a_ledger_made_before_an_index_has_it_once_it_is_opened(tmp_path, index, read):
    led = Ledger.open(tmp_path)
    led._con.execute(f"drop index if exists {index}")
    led.close()
    led, ran = Ledger.open(tmp_path), []
    led._con.set_trace_callback(ran.append)
    read(led)
    led._con.set_trace_callback(None)
    plan = " ".join(str(r["detail"]) for sql in ran for r in led._con.execute(f"explain query plan {sql}"))
    plan = plan.replace(" TABLE ", " ")                                                          # (an older SQLite's)
    assert f"SEARCH job USING INDEX {index}" in plan and "SCAN job" not in plan, plan    # not every job there ever was
    led.close()


def test_a_node_reports_while_its_newest_sample_is_recent_and_its_record_lives():
    """The page's word (ui.js): current, not ended, not silent."""
    now = 10_000.0
    fresh = _h([_pt(now - 60)], read_at=now)
    assert telemetry.reports(fresh, now)
    for quiet in (_h([_pt(now - 600)], read_at=now), _h([], read_at=now), _h([_pt(now - 60)], live=False, read_at=now)):
        assert not telemetry.reports(quiet, now)
    fresh.current = False
    assert not telemetry.reports(fresh, now)
