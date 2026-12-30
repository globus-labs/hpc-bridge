"""What programs on our nodes advertise (hpc_bridge.services; vault `Modules/services.md`): a port another job can use.

What is pinned:
- what comes off the exchange is checked again, field by field: a service is where its NODE is, so an entry that says a
  host of its own is refused, and an address that would send a client to its own machine is not kept;
- a node's newest word replaces the one before; its age is no sign that a service is gone (`stale` is: we have not read
  its mailbox lately, or its node, which says its list again every 300 s, went quiet by its own last word);
- its job's or block's end ends it, and so does the start of another run;
- status(detail="services"): what is up now, the ended ones too where an id is given, the mailboxes read first whether
  telemetry is on or not; the line that forwards one to the user's machine, only over an SSH connection open now;
- a job whose services file nothing reads is said to be one, never to advertise nothing;
- a job's own answer has them in short, sixteen at most, and is what it was before where there are none.

Who sees what of a swarm is tests/test_swarm_telemetry.py's; the reads that bring an event, tests/test_telemetry.py's,
test_node_job.py's and test_swarm_telemetry.py's. The event is the node program's (`counterpart.py`), written by hand.
"""
from __future__ import annotations

import ast
import inspect
import json
import math
import shlex
import sqlite3
import subprocess
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

from hpc_bridge import config, display, governance, services, stewards, telemetry, telemetry_view
from hpc_bridge.agents import IMPLICIT
from hpc_bridge.ledger import Ledger, LedgerError
from hpc_bridge.models import BatchStatus, ServiceInfo
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from tests.fakes import FakeFacility
from tests.support.sessions import _facilities
from tests.swarm_world import FakeClock
from tests.test_telemetry_view import BUSY, CAMP, HOUR, JOB, T0, _block, _campaign, _job, _sampled, _sent

IP = "10.20.0.7"
AGENT = "11111111-2222-4333-8444-555555555555"


def _svc(name: str = "infer", port: int = 8000, **over) -> dict:
    return {"name": name, "port": port, "protocol": "http", "ready": True, "listening": True, "loopback_only": False,
            "meta": {}, **over}


def _event(*said, agent: str = AGENT, seq: int = 2, t: float = T0 - 30, **over) -> dict:
    """The event as a node program sends it."""
    return {"v": 1, "kind": "services", "agent": agent, "seq": seq, "t": t, "record": JOB, "scheduler": "slurm",
            "job": "2001", "task": None, "host": "c000", "fabric_host": IP, "services": list(said), **over}


@pytest.fixture
def s(tmp_path, monkeypatch):
    """A session bound to the facilities alpha and beta (beta its current one), and this machine's ledger. `asked`: the
    mailboxes each call read first; `late`: how many of them were not read, or what the read raised."""
    core, bound = _facilities("alpha", "beta")
    s = SimpleNamespace(core=core, app=core.app, bound=bound, led=Ledger.open(tmp_path / "state"), clock=FakeClock(T0),
                        asked=[], late=0)
    s.app.ledger = s.led
    s.app.stewards = s.app.telemetry = True

    async def read_now(app, led, only=None, *, fresh_s=None):
        assert not app.lock.locked() and led is s.led and fresh_s == services.READ_AGAIN_S
        s.asked.append(only)
        if isinstance(s.late, Exception):
            raise s.late
        return s.late

    monkeypatch.setattr(telemetry, "read_now", read_now)
    monkeypatch.setattr(telemetry, "_now", s.clock)
    yield s
    s.led.close()


async def _ask(s, ident=None, **args) -> dict:
    return _sent(await services.answer(s.app, IMPLICIT, ident, **args))


def _steward(s, ref: str = JOB, *, kind: str = "job", native: str = "2001", ago: float = 1700, **said) -> str:
    """A steward that started on the record's node `ago` seconds ago, was heard 20 s ago, and whose mailbox was read
    5 s ago."""
    now, agent = s.clock.t, str(uuid.uuid4())
    if s.led.steward_box(kind, ref) is None:
        s.led.add_steward_box(kind, ref, mailbox=str(uuid.uuid4()), why_none=None, exchange="x", now=now - ago - 60)
    base = {"v": 1, "agent": agent, "host": "c000", "job": native, "task": None, "scheduler": "slurm"}
    s.led.hear(kind, ref, {**base, "kind": "started", "seq": 1, "t": now - ago, **said}, now - ago + 1)
    _heard(s, agent, ref, kind=kind)
    return agent


def _heard(s, agent: str, ref: str = JOB, *, kind: str = "job", seq: int = 500, ago: float = 20) -> None:
    s.led.hear(kind, ref, {"v": 1, "kind": "heartbeat", "agent": agent, "seq": seq, "t": s.clock.t - ago},
               s.clock.t - ago)
    s.led.read_result(kind, ref, ok=True, now=s.clock.t - 5)


def _says(s, agent: str, *said, ref: str = JOB, kind: str = "job", ago: float = 30, **over) -> bool:
    """The node's `services`, said and read `ago` seconds ago."""
    at = s.clock.t - ago
    return services.take(s.led, kind, ref, _event(*said, agent=agent, t=at - 1, record=ref, **over), at)


# ---- what comes off the exchange -------------------------------------------------------------------------------------

def test_an_event_is_kept_as_the_node_said_it():
    said = _svc(meta={"max_model_len": 32768, "gpu": True, "load": 0.25, "mode.x-1": -3})
    down = _svc("bare", 9000, protocol="tcp", ready=False, listening=None, loopback_only=True)
    got = services.clean_services(_event(said, down, node=3, lead=str(uuid.UUID(int=7)), swarm="swm-0123456789ab"))
    assert got == {"agent": AGENT, "seq": 2, "t": T0 - 30, "host": "c000", "fabric_host": IP, "services": [said, down],
                   "node": 3, "lead": str(uuid.UUID(int=7))}
    assert services.clean_services(_event())["services"] == []   # none now: a word of its own
    assert services.clean_services(_event(unread=True))["unread"] is True


@pytest.mark.parametrize("over", [
    {"host": "10.9.9.9"}, {"host": None}, {"host": IP},   # a program says a port of its own node, and no host at all
    {"name": ""}, {"name": "a" * 49}, {"name": "a b"}, {"name": "infer\n"}, {"name": "$(id)"}, {"name": None},
    {"port": 0}, {"port": 65536}, {"port": "8000"}, {"port": True}, {"port": 8000.0}, {"port": -1},
    {"protocol": "udp"}, {"protocol": None}, {"protocol": ["http"]}, {"protocol": {}},
    {"ready": 1}, {"ready": None}, {"listening": "yes"}, {"listening": 1}, {"loopback_only": None}])
def test_an_entry_that_is_no_service_is_left_out_and_said_to_be(over):
    got = services.clean_services(_event(_svc(**over), _svc("other", 9000)))
    assert [x["name"] for x in got["services"]] == ["other"] and got["unread"] is True


@pytest.mark.parametrize("junk", [None, "infer:8000", 8000, ["infer", 8000]])
def test_an_entry_that_is_no_object_is_left_out(junk):
    assert services.clean_services(_event(junk, _svc()))["services"] == [_svc()]


@pytest.mark.parametrize("meta, kept", [
    ({"a": 1, "b": "text", "c": None, "d": [1], "e": math.nan, "f": math.inf, "g": 2 ** 60, "h": False},
     {"a": 1, "h": False}),
    ({"a b": 1, "": 2, "ok": 3, "x" * 49: 4}, {"ok": 3}), ("text", {}), ([1], {}), (None, {}),
    ({f"k{i}": i for i in range(9)}, {})])
def test_a_service_s_numbers_are_numbers_and_never_text(meta, kept):
    got = services.clean_services(_event(_svc(meta=meta)))
    assert got["services"][0]["meta"] == kept and got["unread"] is True


def test_a_node_advertises_eight_services_at_most():
    got = services.clean_services(_event(*(_svc(f"s{i}", 8000 + i) for i in range(9))))
    assert [x["port"] for x in got["services"]] == list(range(8000, 8008)) and got["unread"] is True


@pytest.mark.parametrize("said", [
    "127.0.0.1", "127.8.8.8", "::1", "0.0.0.0", "::", "::ffff:127.0.0.1", "224.0.0.1", "localhost", "LOCALHOST.",
    "db.localhost", "127.1", "2130706433", "0x7f000001", "169.254.1.2", "fe80::1", "fe80::1%eth0", "a b",
    "$(id)", "c000\n", "", None, 7, ["x"]])
def test_an_address_that_leads_nowhere_or_to_the_client_itself_is_not_kept(said):
    assert services.clean_services(_event(_svc(), fabric_host=said))["fabric_host"] is None


@pytest.mark.parametrize("said, kept", [
    (IP, IP), ("fd00:0:0::7", "fd00::7"), ("c000-hsn0.example", "c000-hsn0.example"), ("x1000c0s0b0n0", "x1000c0s0b0n0")])
def test_a_node_s_address_is_kept(said, kept):
    assert services.clean_services(_event(_svc(), fabric_host=said))["fabric_host"] == kept


@pytest.mark.parametrize("over", [
    {"v": 2}, {"kind": "sample"}, {"agent": "me"}, {"agent": None}, {"seq": 0}, {"seq": True}, {"seq": 2 ** 63},
    {"seq": "2"}, {"services": None}, {"services": {"infer": 8000}}])
def test_what_is_no_services_event_is_dropped(over):
    assert services.clean_services({**_event(_svc()), **over}) is None


@pytest.mark.parametrize("t", [10 ** 400, -10 ** 400, math.inf, math.nan, "now", True],
                         ids=["huge", "-huge", "inf", "nan", "text", "bool"])
def test_a_clock_that_is_no_number_does_not_cost_the_event(s, t):
    """JSON has integers past a float's range, which math.isfinite raises for."""
    assert services.take(s.led, "job", JOB, _event(_svc(), t=t), T0) is True
    [row] = s.led.services_rows()
    assert row["t"] is None and row["body"]["services"] == [_svc()]


def test_what_is_no_message_at_all_is_dropped():
    assert [services.clean_services(x) for x in (None, [], "services", 7)] == [None] * 4


# ---- keeping it ------------------------------------------------------------------------------------------------------

def test_a_node_s_newest_word_replaces_the_one_before_and_a_copy_or_an_older_one_changes_nothing(s):
    take = lambda ev, ref=JOB: services.take(s.led, "job", ref, ev, T0)   # noqa: E731
    assert take(_event(_svc(), seq=5)) and not take(_event(_svc(), seq=5)) and not take(_event(seq=4))
    [row] = s.led.services_rows()
    assert (row["seq"], [x["name"] for x in row["body"]["services"]]) == (5, ["infer"])
    assert take(_event(seq=6)) and s.led.services_rows()[0]["body"]["services"] == []
    assert not take(_event(_svc(), seq=7), "job-ffffffffffff")   # from another record's mailbox: not this node's word
    assert len(s.led.services_rows()) == 1 and s.led.services_rows()[0]["ref"] == JOB


def test_keeping_one_moves_no_other_row_and_a_failure_is_no_reason_to_fail_the_read(s, monkeypatch):
    _job(s)
    agent = _steward(s)
    tables = ("job", "steward", "steward_box", "envelope", "block", "campaign", "node_sample")
    rows = lambda: {t: [tuple(r) for r in s.led._con.execute(f"select * from {t}")] for t in tables}   # noqa: E731
    before = rows()
    assert _says(s, agent, _svc(), seq=900) and rows() == before

    def full(*_a, **_k):
        raise sqlite3.OperationalError("database or disk is full")

    monkeypatch.setattr(s.led, "keep_services", full)
    assert services.take(s.led, "job", JOB, _event(_svc(), agent=agent, seq=901), T0) is False


def test_a_service_is_kept_as_long_as_its_job_is_live_and_dropped_with_it(s):
    old = s.clock.t - 30 * 24 * HOUR
    _job(s)
    _job(s, "job-dddddddddddd", state="done", native_id="2002")
    _campaign(s)
    up, over = _block(s, request="blk-1"), _block(s, request="blk-2", job="3002")
    s.led.end_blocks("ep-beta", ["blk-2"], how="released", now=s.clock.t)
    for kind, ref in (("job", JOB), ("job", "job-dddddddddddd"), ("job", "job-ffffffffffff"), ("campaign", CAMP),
                      ("block", up), ("block", over)):
        assert services.take(s.led, kind, ref, _event(_svc(), agent=str(uuid.uuid4())), old)
    telemetry.prune(s.led, s.clock.t)
    assert {r["ref"] for r in s.led.services_rows()} == {JOB, CAMP, up}
    s.led.update_job(JOB, state="done")
    telemetry.prune(s.led, old)   # not old enough yet
    assert len(s.led.services_rows()) == 3
    telemetry.prune(s.led, s.clock.t)
    assert {r["ref"] for r in s.led.services_rows()} == {CAMP, up}


def test_the_table_is_bounded_whatever_the_number_of_nodes(s, monkeypatch):
    _job(s)
    for i in range(5):
        services.take(s.led, "job", JOB, _event(_svc(port=9000 + i), agent=str(uuid.uuid4())), T0 + i)
    monkeypatch.setattr("hpc_bridge.ledger.SERVICES_MAX", 2)
    telemetry.prune(s.led, T0)
    assert [r["body"]["services"][0]["port"] for r in s.led.services_rows()] == [9003, 9004]


# ---- what is up now --------------------------------------------------------------------------------------------------

async def test_a_service_is_shown_where_its_node_is_with_its_job_and_the_time_left(s):
    agent = _steward(s, _job(s))
    _says(s, agent, _svc(meta={"max_model_len": 32768}))
    out = await _ask(s)
    assert (out["kind"], out["phase"], out["total"]) == ("services", "listed", 1)
    [got] = out["services"]
    assert got == {"name": "infer", "host": IP, "port": 8000, "protocol": "http", "ready": True, "listening": True,
                   "loopback_only": False, "meta": {"max_model_len": 32768}, "facility": "beta", "holder": JOB,
                   "node": "c000", "walltime_left_s": 2 * 3600 - 1700, "age_s": 31, "stale": False}
    assert out.get("notice") is None


async def test_what_the_node_could_not_tell_is_left_out_and_a_loopback_one_is_said_to_be(s):
    agent = _steward(s, _job(s))
    _says(s, agent, _svc(listening=None, loopback_only=True, ready=False), fabric_host=None)
    [got] = (await _ask(s))["services"]
    assert "listening" not in got and (got["loopback_only"], got["ready"], got["host"]) == (True, False, "c000")


@pytest.mark.parametrize("host", ["localhost", "127.0.0.1", "LOCALHOST.", "0.0.0.0", "169.254.1.2"])
async def test_a_node_s_own_name_is_no_address_either_where_it_leads_to_the_client_itself(s, host):
    """The name stands in for the address the node could not say, checked as that one is."""
    agent = _steward(s, _job(s))
    _says(s, agent, _svc(), fabric_host="127.0.0.1", host=host)
    [got] = (await _ask(s))["services"]
    assert "host" not in got and (got["port"], got["holder"]) == (8000, JOB)


async def test_an_unchanged_service_is_not_stale_however_long_ago_it_was_said(s):
    agent = _steward(s, _job(s))
    _says(s, agent, _svc(), ago=1500)
    [got] = (await _ask(s))["services"]
    assert (got["stale"], got["age_s"]) == (False, 1501)


async def test_it_is_stale_once_its_mailbox_is_not_read_or_its_node_went_quiet(s):
    agent = _steward(s, _job(s))
    _says(s, agent, _svc())
    s.clock.advance(stewards.SILENT_S)                      # nothing was read since
    assert [x["stale"] for x in (await _ask(s))["services"]] == [True]
    s.led.read_result("job", JOB, ok=True, now=s.clock.t)   # read now, and its node had said nothing
    assert [x["stale"] for x in (await _ask(s))["services"]] == [True]
    _heard(s, agent, seq=501)
    assert [x["stale"] for x in (await _ask(s))["services"]] == [False]


async def test_another_node_of_the_job_is_judged_by_its_own_last_word_not_by_its_lead_s(s):
    """A node beside the steward's names it as its `lead`, whose end is its end. But the lead's heartbeat says nothing
    of the other node: it says its list again every 300 s, so nothing in 900 s is silence."""
    lead = _steward(s, _job(s))
    beside = str(uuid.uuid4())
    other = lambda ago, seq: _says(s, beside, _svc(), ago=ago, seq=seq, host="c001", node=1, lead=lead)   # noqa: E731
    other(21 * 60, 2)
    _says(s, lead, _svc("own", 8001), ago=21 * 60)
    s.led.read_result("job", JOB, ok=True, now=s.clock.t - 5)
    assert s.led.stewards_of("job", JOB)[0]["last_heard"] == s.clock.t - 20   # the lead beats
    stale = lambda out: {x["name"]: x["stale"] for x in out["services"]}   # noqa: E731
    assert stale(await _ask(s)) == {"infer": True, "own": False}
    other(300, 3)
    assert stale(await _ask(s)) == {"infer": False, "own": False}
    s.clock.advance(services.QUIET_S - 300 + 30)             # its last word: longer before the read than is allowed
    _heard(s, lead, seq=501)
    assert stale(await _ask(s)) == {"infer": True, "own": False}


async def test_with_samples_another_node_may_be_silent_for_three_of_their_periods(s):
    lead, beside = _sampled(s, _job(s), [BUSY, BUSY])        # (the newest 30 s ago, the mailbox read 5 s ago)
    _says(s, beside, _svc(), ago=1500, seq=1, host="c001", node=1, lead=lead)
    assert [x["stale"] for x in (await _ask(s))["services"]] == [False]
    s.clock.advance(180)
    _heard(s, lead, seq=501)                                 # its lead beats on; its own samples stopped
    assert [x["stale"] for x in (await _ask(s))["services"]] == [True]
    s.app.telemetry = False                                  # …old ones are no evidence where none is read any more
    _says(s, beside, _svc(), ago=400, seq=2, host="c001", node=1, lead=lead)
    assert [x["stale"] for x in (await _ask(s))["services"]] == [False]


async def test_a_word_read_only_now_is_as_old_as_its_node_said_it(s):
    """With telemetry off a mailbox is read when someone asks: what waited there since may be of a node long gone."""
    lead = _steward(s, _job(s))
    s.app.telemetry = False
    old = _event(_svc(), agent=str(uuid.uuid4()), t=s.clock.t - 1800, record=JOB, host="c001", node=1, lead=lead)
    assert services.take(s.led, "job", JOB, old, s.clock.t - 1)
    [got] = (await _ask(s))["services"]
    assert (got["stale"], got["age_s"]) == (True, 1800)


@pytest.mark.parametrize("said_at, now, whose", [
    (99.7, 105.0, "the last holder's"),      # 5.3 s ago reads as 5
    (100.3, 104.9, "its own"),               # 4.6 s ago does too
    (100.0, 104.4, "its own"),
])
def test_what_a_slices_holder_may_see_goes_by_when_it_was_said_not_by_its_rounded_age(said_at, now, whose):
    node = services._node(("job", JOB), {"at": now, "t": said_at, "body": {"node": 0, "services": [_svc()]}}, {}, now,
                          ended=False, stale=False, left_s=None)
    scope = telemetry_view._Scope(nodes={JOB: frozenset({0})}, slices={(JOB, 0): frozenset({0})},
                                  used={(JOB, 0, 0): 100.0})
    [seen] = services.within([node], scope)
    assert bool(seen.services) == (whose == "its own")


async def test_its_job_s_end_ends_it(s):
    agent = _steward(s, _job(s))
    _says(s, agent, _svc())
    s.led.update_job(JOB, state="done", sched_state="COMPLETED")
    assert "services" not in (out := await _ask(s)) and out["notice"] == "No service is advertised now."
    [got] = (await _ask(s, JOB))["services"]                # asked for by its id: what it was, and that it ended
    assert (got["ended"], got["stale"], got["holder"]) == (True, False, JOB) and "walltime_left_s" not in got
    out = await _ask(s, JOB, active_only=True)
    assert "services" not in out and out["notice"] == f"No service is advertised by '{JOB}'."


async def test_a_node_that_takes_its_services_back_has_none(s):
    agent = _steward(s, _job(s))
    _says(s, agent, _svc())
    _says(s, agent, seq=3)
    assert (await _ask(s, JOB))["total"] == 0


@pytest.mark.parametrize("last", ["exit", "ending"])
async def test_the_node_program_s_own_end_ends_it(s, last):
    agent = _steward(s, _job(s))
    _says(s, agent, _svc())
    s.led.hear("job", JOB, {"v": 1, "kind": last, "agent": agent, "seq": 600, "t": T0, "rc": 0}, T0)
    assert s.led.stewards_of("job", JOB)[0]["state"] != "up"
    assert (await _ask(s))["total"] == 0


async def test_another_run_of_the_job_ends_what_the_run_before_advertised(s):
    first = _steward(s, _job(s))
    _says(s, first, _svc("old", 8001))
    second = _steward(s, ago=100)
    assert [x["name"] for x in (await _ask(s)).get("services", [])] == []
    _says(s, second, _svc("new", 8002), ago=10)
    assert [x["name"] for x in (await _ask(s))["services"]] == ["new"]
    assert [(x["name"], x.get("ended", False)) for x in (await _ask(s, JOB))["services"]] == [
        ("new", False), ("old", True)]


async def test_each_task_of_an_array_and_each_node_of_a_job_has_its_own(s):
    _job(s)
    one = _steward(s, native="2001_1", task=1)
    two = _steward(s, native="2001_2", task=2, host="c002")
    _says(s, one, _svc("a", 8001))
    _says(s, two, _svc("b", 8002), host="c002", fabric_host="10.20.0.8")
    beside = str(uuid.uuid4())                               # a node of the second task's job, beside its steward's
    _says(s, beside, _svc("c", 8003), host="c003", fabric_host="10.20.0.9", node=1, lead=two)
    got = {x["name"]: (x["host"], x["node"]) for x in (await _ask(s))["services"]}
    assert got == {"a": (IP, "c000"), "b": ("10.20.0.8", "c002"), "c": ("10.20.0.9", "c003")}
    s.led.hear("job", JOB, {"v": 1, "kind": "exit", "agent": two, "seq": 600, "t": T0, "rc": 0}, T0)
    assert [x["name"] for x in (await _ask(s))["services"]] == ["a"]   # its lead's end is the end of all its job's nodes


async def test_a_walltime_that_ran_out_ends_it_unless_the_node_spoke_after_that(s):
    """Past its walltime with no word from the scheduler, a job is taken for ended: a guess, which its node's later word
    beats."""
    agent = _steward(s, _job(s))
    _says(s, agent, _svc())
    s.clock.advance(2 * HOUR + governance.RAN_OUT_GRACE_S + 60)
    assert telemetry._record(s.led, "job", JOB, s.clock.t)["ran_out"] is not None
    assert (await _ask(s))["total"] == 0
    _heard(s, agent, seq=501)
    assert (await _ask(s))["total"] == 1


async def test_a_facility_endpoint_s_block_and_a_campaign_are_named_as_status_takes_them(s):
    key = _block(s)
    _says(s, _steward(s, key, kind="block", native="3001"), _svc("a", 8001), ref=key, kind="block")
    _campaign(s)
    _says(s, _steward(s, CAMP, kind="campaign", native="4001"), _svc("b", 8002), ref=CAMP, kind="campaign")
    assert {x["name"]: x["holder"] for x in (await _ask(s))["services"]} == {"a": "block", "b": CAMP}
    assert [x["name"] for x in (await _ask(s, "block"))["services"]] == ["a"]
    assert [x["name"] for x in (await _ask(s, CAMP))["services"]] == ["b"]
    other = _block(s, "alpha", job="3002")
    _says(s, _steward(s, other, kind="block", native="3002"), _svc("c", 8003), ref=other, kind="block")
    got = {x["name"]: x["holder"] for x in (await _ask(s))["services"]}
    assert got["c"] == "block at alpha"
    assert [x["name"] for x in (await _ask(s, got["c"]))["services"]] == ["c"]   # …and an id it gave is taken back
    s.led.end_blocks("ep-beta", ["blk-1"], how="released", now=s.clock.t)
    assert {x["name"] for x in (await _ask(s))["services"]} == {"b", "c"}


# ---- the call --------------------------------------------------------------------------------------------------------

async def test_with_nothing_recorded_it_says_so_and_makes_no_ledger(tmp_path, monkeypatch):
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path / "none"))
    out = await services.answer(AppCtx(facility=FakeFacility(), profile=Profile()), IMPLICIT)
    assert (out.phase, out.total) == ("listed", 0) and "Nothing is recorded on this machine yet" in out.notice
    assert not (tmp_path / "none" / "ledger.sqlite3").exists()


async def test_with_no_id_it_is_what_this_session_s_facilities_hold_and_an_id_names_its_own_mailbox(s):
    for i, fac in enumerate(("alpha", "beta", "gamma")):
        ref = _job(s, f"job-{i:012x}", fac, native_id=f"200{i}")
        _says(s, _steward(s, ref, native=f"200{i}"), _svc(fac, 8000 + i), ref=ref)
    assert [x["name"] for x in (await _ask(s))["services"]] == ["alpha", "beta"]
    assert [x["name"] for x in (await _ask(s, facility="alpha"))["services"]] == ["alpha"]
    assert [x["name"] for x in (await _ask(s, "job-000000000002"))["services"]] == ["gamma"]
    assert s.asked == [None, None, {("job", "job-000000000002")}]
    out = await _ask(s, "job-ffffffffffff")
    assert (out["phase"], out["reason"]) == ("refused", "unknown_id") and len(s.asked) == 3
    assert (await _ask(s, "infer"))["reason"] == "bad_id"
    assert (await _ask(s, "job-000000000000", facility="beta"))["reason"] == "other_facility"


async def test_the_mailboxes_are_read_first_with_telemetry_off_too(s):
    _says(s, _steward(s, _job(s)), _svc())
    s.app.telemetry = False
    out = await _ask(s)
    assert s.asked == [None] and out["total"] == 1 and out.get("notice") is None


async def test_with_stewards_off_it_says_once_what_nothing_watches(s):
    """A swarm's, a campaign's and a personal block's own node programs still say what they advertise."""
    _campaign(s)
    s.app.stewards = False
    assert (await _ask(s))["notice"].count(config.STEWARDS_ARE_OFF_WORDS) == 1 and s.asked == [None]
    of_job, of_camp = (await _ask(s, _job(s)))["notice"], (await _ask(s, CAMP))["notice"]
    assert config.STEWARDS_ARE_OFF_WORDS in of_job and "No service is advertised" not in of_job
    # (a campaign none of whose blocks is a node job of its own: its nodes too are read by its steward alone)
    assert of_camp.startswith(f"Nothing reads the services file of {CAMP}") and "stewards are off" in of_camp
    assert config.STEWARDS_ARE_OFF_WORDS not in of_camp and "No service is advertised" not in of_camp


def _no_box(s, ref: str = JOB, why: str = "no_exchange_consent", *, kind: str = "job") -> str:
    """The record has no steward, and why."""
    s.led.add_steward_box(kind, ref, mailbox=None, why_none=why, exchange=None, now=s.clock.t - 1800)
    return ref


@pytest.mark.parametrize("why, words", [
    ("no_exchange_consent", "the optional consent for it was not given"),
    ("unreachable", "its facility's compute nodes cannot reach the exchange"),
    ("small_install", "too small to install the node program there"), (None, "no steward was placed for it")])
async def test_a_job_whose_services_file_nothing_reads_is_said_to_be_one(s, why, words):
    """`No service is advertised` would have an agent wait for a server that is already up."""
    _job(s)
    if why:
        _no_box(s, why=why)
    for args in ({}, {"active_only": True}):
        out = await _ask(s, JOB, **args)
        assert out["total"] == 0 and out["notice"].startswith(f"Nothing reads the services file of {JOB}")
        assert words in out["notice"] and "No service is advertised" not in out["notice"]
        assert (why or "small") not in out["notice"]
    s.led.update_job(JOB, state="done", sched_state="COMPLETED")
    assert (await _ask(s, JOB))["notice"] == f"No service is advertised by '{JOB}'."   # over: nothing to wait for


async def test_a_job_whose_steward_was_never_heard_is_not_said_to_have_no_service(s):
    """Its mailbox is there, but no steward came up beside it: too small a job for one, or it could not register."""
    s.led.add_steward_box("job", _job(s), mailbox=str(uuid.uuid4()), why_none=None, exchange="x", now=s.clock.t - 900)
    for ident in (JOB, None):
        out = await _ask(s, ident)
        assert out["total"] == 0 and out["notice"].startswith(f"Nothing reads the services file of {JOB}")
        assert "no steward heard yet" in out["notice"] and "No service is advertised" not in out["notice"]
    s.led.update_job(JOB, sched_state="PENDING", state="submitted")        # queued: nothing of it runs yet
    assert "Nothing reads" not in (await _ask(s, JOB))["notice"]
    s.led.update_job(JOB, sched_state="RUNNING", state="running")
    _steward(s)
    assert (await _ask(s, JOB))["notice"] == f"No service is advertised by '{JOB}'."


async def test_with_no_id_it_says_once_which_live_jobs_nothing_watches(s):
    refs = [_no_box(s, _job(s, f"job-{i:012x}", native_id=f"200{i}")) for i in range(5)]
    _no_box(s, _job(s, "job-aaaaaaaaaaaa", "gamma", native_id="2010"))      # at a facility that is not this session's
    _no_box(s, _job(s, "job-bbbbbbbbbbbb", state="done", native_id="2011"))
    out = await _ask(s)
    assert out["total"] == 0 and out["notice"].count("Nothing reads") == 1 and out["notice"].count("consent") == 1
    assert ", ".join(refs[:3]) + " and 2 more" in out["notice"] and refs[4] not in out["notice"]
    assert "job-aaaaaaaaaaaa" not in out["notice"] and "job-bbbbbbbbbbbb" not in out["notice"]
    assert "No service is advertised" not in out["notice"]
    _says(s, _steward(s, _job(s)), _svc())                                  # beside one that is watched
    out = await _ask(s)
    assert [x["holder"] for x in out["services"]] == [JOB] and "Nothing reads" in out["notice"]
    assert (await _ask(s, JOB)).get("notice") is None                       # nothing of the others in its own answer


async def test_a_facility_endpoint_s_block_with_no_steward_is_said_and_a_node_job_s_own_is_not(s):
    block = _block(s)
    _no_box(s, block, "small", kind="block")
    for ident in (None, "block"):
        out = await _ask(s, ident)
        assert "the services file of block," in out["notice"] and "too small to carry one" in out["notice"]
    row = _job(s, "job-cccccccccccc", source="pool_block", native_id="3001")
    s.led._con.execute("update block set row = ?", (row,))                  # its own node program says what is there
    for ident in (None, "block"):
        assert "Nothing reads" not in (await _ask(s, ident))["notice"]


async def test_a_read_that_is_late_or_fails_still_answers_with_what_was_known(s):
    _says(s, _steward(s, _job(s)), _svc())
    s.late = 2
    out = await _ask(s)
    assert out["total"] == 1 and "2 mailboxes that services come through could not be read now" in out["notice"]
    s.late = RuntimeError("no route")
    out = await _ask(s)
    assert out["total"] == 1 and "Nothing newer could be read now (RuntimeError)" in out["notice"]


async def test_a_file_that_was_no_use_is_said_without_its_text(s):
    agent = _steward(s, _job(s))
    _says(s, agent, _svc(), _svc("bad name; rm -rf /", 9000))
    out = await _ask(s)
    assert out["total"] == 1 and "services file on c000 was no use" in out["notice"] and "rm -rf" not in json.dumps(out)
    _says(s, agent, seq=3, unread=True)                      # not one entry of it was of use
    out = await _ask(s, JOB)
    assert out["total"] == 0 and "services file on c000 was no use" in out["notice"]


async def test_a_long_list_comes_in_pages(s):
    _job(s)
    for i in range(3):
        agent = _steward(s, native=f"2001_{i}", task=i, host=f"c{i:03d}")
        _says(s, agent, *(_svc(f"s{i}{k}", 8000 + k) for k in range(8)), host=f"c{i:03d}")
    out = await _ask(s, limit=10)
    assert (len(out["services"]), out["total"], out["next_offset"]) == (10, 24, 10)
    out2 = await _ask(s, limit=10, offset=20)
    assert len(out2["services"]) == 4 and out2.get("next_offset") is None
    assert len((await _ask(s, limit=1000, offset=-4))["services"]) == 24
    assert len((await _ask(s, limit=0))["services"]) == 1


@pytest.mark.parametrize("fails", [LedgerError("the file is damaged"), sqlite3.OperationalError("database is locked")])
async def test_a_ledger_that_cannot_be_read_is_said_never_shown_as_nothing(s, monkeypatch, fails):
    def broken(*_a, **_k):
        raise fails

    _says(s, _steward(s, _job(s)), _svc())
    monkeypatch.setattr(s.led, "services_rows", broken)
    out = await _ask(s)
    assert (out["phase"], out["reason"]) == ("refused", "ledger_unreadable") and str(fails) in out["notice"]


async def test_a_look_changes_nothing_in_the_ledger(s):
    _says(s, _steward(s, _job(s)), _svc())
    before = s.led._con.total_changes
    for args in ({}, {"ident": JOB}, {"ident": "block"}, {"facility": "alpha"}, {"active_only": True}):
        await _ask(s, **args)
    services.attach(s.app, IMPLICIT, JOB, BatchStatus(kind="job", phase="running"))
    assert s.led._con.total_changes == before


# ---- status ----------------------------------------------------------------------------------------------------------

async def test_status_has_the_detail_and_starts_nothing_for_it(s):
    _says(s, _steward(s, _job(s)), _svc())
    out = _sent(await s.core.call().status(detail="services"))
    assert (out["kind"], [x["name"] for x in out["services"]]) == ("services", ["infer"])
    out = _sent(await s.core.call().status(id=JOB, detail="services", active_only=True))
    assert [x["holder"] for x in out["services"]] == [JOB]
    assert all(c.facility.provisioned == 0 for c in s.bound.values() if hasattr(c.facility, "provisioned"))


async def test_a_job_s_own_answer_has_its_services_in_short_and_is_what_it_was_with_none(s, monkeypatch):
    from hpc_bridge import sched_jobs

    async def status(_app, ident):
        return BatchStatus(kind="job", phase="running", batch_id=None, notice=f"{ident} runs.")

    monkeypatch.setattr(sched_jobs, "status", status)
    agent = _steward(s, _job(s))
    _job(s, "job-dddddddddddd", native_id="2002")
    bare = _sent(await s.core.call().status(id=JOB))
    assert "services" not in bare
    _says(s, agent, _svc(meta={"slots": 4}))
    out = _sent(await s.core.call().status(id=JOB))
    assert out.pop("services") == [{"name": "infer", "host": IP, "port": 8000, "protocol": "http", "ready": True,
                                    "listening": True, "loopback_only": False, "meta": {"slots": 4}, "node": "c000",
                                    "stale": False}]
    assert out == bare
    assert "services" not in _sent(await s.core.call().status(id="job-dddddddddddd"))   # another's is not its own
    s.led.update_job(JOB, state="done")
    assert _sent(await s.core.call().status(id=JOB)) == bare                            # ended: none up now
    assert s.asked == []                                                                  # no read of its own


async def test_a_job_s_own_answer_has_sixteen_services_at_most_and_says_how_many_there_are(s, monkeypatch):
    lead = _steward(s, _job(s))
    many = [_svc(f"s{i}", 8000 + i) for i in range(8)]
    _says(s, lead, *many, node=0)
    for node in (1, 2):
        out = services.attach(s.app, IMPLICIT, JOB, BatchStatus(kind="job", phase="running", notice="It runs."))
        assert (len(out.services), out.notice) == (8 * node, "It runs.")
        _says(s, str(uuid.uuid4()), *many, host=f"c00{node}", node=node, lead=lead)
    out = services.attach(s.app, IMPLICIT, JOB, BatchStatus(kind="job", phase="running", notice="It runs."))
    assert len(out.services) == services.SHOWN_MAX == 16
    assert out.notice.startswith("It runs. 16 of the 24 services") and (
        f'status(detail="services", id="{JOB}")' in out.notice)
    assert (await _ask(s, JOB))["total"] == 24


async def test_an_answer_whose_services_cannot_be_read_is_the_answer_it_was(s, monkeypatch):
    _says(s, _steward(s, _job(s)), _svc())
    monkeypatch.setattr(s.led, "services_rows", lambda *_a: (_ for _ in ()).throw(sqlite3.OperationalError("locked")))
    out = BatchStatus(kind="job", phase="running")
    assert services.attach(s.app, IMPLICIT, JOB, out) is out and out.services == []


# ---- the way in from the user's machine ------------------------------------------------------------------------------

def _connected(s, name: str = "beta", *, personal: bool = True, master=("me@login.example", "/tmp/a b/cm-1")) -> list:
    """`name` is a facility hpc-bridge reached over SSH, whose connection is open (`master`: its destination and socket;
    None: none is open). What each look for it was given."""
    asked = []

    async def open_master(kept=None, *, deadline):
        asked.append(deadline)
        if isinstance(master, Exception):
            raise master
        return None if master is None else (SimpleNamespace(_destination=lambda: master[0]), master[1])

    facility = s.bound[name].facility
    facility.open_master = open_master
    facility.capabilities = SimpleNamespace(personal_route=personal)
    return asked


async def test_an_open_ssh_connection_gives_the_line_that_forwards_a_service_and_it_is_for_the_user(s, monkeypatch):
    monkeypatch.setattr(services, "facility_caps", lambda v: v.facility.capabilities)
    _connected(s)
    _says(s, _steward(s, _job(s)), _svc(), _svc("low", 443), _svc("again"), _svc("own", 9000, loopback_only=True))
    out = await _ask(s)
    by = {x["name"]: x.get("forward") for x in out["services"]}
    assert shlex.split(by["infer"]) == ["ssh", "-F", "/dev/null", "-O", "forward", "-L", f"127.0.0.1:8000:{IP}:8000",
                                        "-o", "ControlPath=/tmp/a b/cm-1", "--", "me@login.example"]
    assert f"127.0.0.1:20443:{IP}:443" in by["low"] and f"127.0.0.1:8001:{IP}:8000" in by["again"]
    assert by["own"] is None                                  # it listens on its own node alone
    assert out["notice"] == services.FORWARD_WORDS and "site's own rules" in out["notice"]
    s.led.update_job(JOB, state="done")
    assert not any("forward" in x for x in (await _ask(s, JOB))["services"])


@pytest.mark.parametrize("how", [{"master": None}, {"personal": False}, {"master": OSError("no socket")}])
async def test_without_one_there_is_no_line_and_no_word_of_it(s, monkeypatch, how):
    monkeypatch.setattr(services, "facility_caps", lambda v: v.facility.capabilities)
    _connected(s, **how)
    _says(s, _steward(s, _job(s)), _svc())
    out = await _ask(s)
    assert out["total"] == 1 and "forward" not in json.dumps(out)


async def test_the_connection_is_looked_for_once_a_facility_and_only_for_what_can_use_it(s, monkeypatch):
    monkeypatch.setattr(services, "facility_caps", lambda v: v.facility.capabilities)
    asked = _connected(s)
    agent = _steward(s, _job(s))
    _says(s, agent, _svc(loopback_only=True))
    await _ask(s)
    assert asked == []
    _says(s, agent, _svc(), _svc("b", 8001), seq=3)
    await _ask(s)
    assert len(asked) == 1


def test_every_part_of_the_line_is_quoted():
    line = services.forward_line("a;b@h", "/x/$(id)/`id`", "fd00::7", 8000, 9001)
    got = subprocess.run(["bash", "-c", f"ssh() {{ printf '%s\\n' \"$@\"; }}; {line}"], capture_output=True, text=True,
                         timeout=60)
    assert got.stdout.splitlines() == ["-F", "/dev/null", "-O", "forward", "-L", "127.0.0.1:9001:[fd00::7]:8000", "-o",
                                       "ControlPath=/x/$(id)/`id`", "--", "a;b@h"]


# ---- the module and its models ---------------------------------------------------------------------------------------

def test_the_module_alone_can_be_imported_first():
    """It sits between the ledger and the modules that read the mailboxes, some of which import it: whichever is first,
    the import holds."""
    got = subprocess.run([sys.executable, "-c", "import hpc_bridge.services"], capture_output=True, text=True, timeout=120)
    assert got.returncode == 0, got.stderr


def test_it_runs_nothing():
    """The line is for the user: nothing here starts a program, and no byte of a service passes through the exchange."""
    tree = ast.parse(Path(inspect.getfile(services)).read_text())
    named = {a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names} | {
        n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom) and n.module}
    assert not named & {"subprocess", "socket", "asyncio", "os", "exchange"}


def test_the_one_line_a_client_shows():
    call = display.Call(tool="status")
    for n, line in ((0, "0 services"), (1, "1 service"), (12, "12 services")):
        assert display.headline(BatchStatus(kind="services", phase="listed", total=n), call) == line


def test_no_field_of_the_answer_is_sent_where_there_is_no_service():
    assert "services" not in json.loads(BatchStatus(phase="running").model_dump_json())
    one = ServiceInfo(name="a", host=IP, port=1, protocol="tcp", ready=False, loopback_only=False)
    assert json.loads(one.model_dump_json()) == {"name": "a", "host": IP, "port": 1, "protocol": "tcp", "ready": False,
                                                 "loopback_only": False, "stale": False}
