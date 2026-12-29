"""What may go out of a batch on a session's block, whatever runs that block (`block_terms`): the env and walltime gates,
the rows' size and slot, and when the next block is due — each asked on its own, with the batch as a plain record. What
the session's own block makes of them is tests/test_session_block.py's and the batch sizing files'."""
from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from hpc_bridge import block_terms, row_engine
from hpc_bridge import envs as env_mod
from hpc_bridge.pool_backend import NextYes, Pause, Queue, Room, Wait
from hpc_bridge.sizing import BlockMeasure, Sizing

WALL = 60.0
ENOUGH = WALL + row_engine.MARGIN_S


def _measure(**kw) -> BlockMeasure:
    base = {"cpus": 8, "cpu_ids": tuple(range(8)), "mem_limit_mb": 16_384, "mem_source": "cgroup", "idle_mb": 0,
            "workers": 9}
    return BlockMeasure(**{**base, **kw})


def _rec(**kw) -> dict:
    """A batch as its ledger row has it: two CPUs and 2 GB a row, unless `kw` says else."""
    return {"id": "batch-1", "state": "admitting", "task_walltime_s": WALL, "cores": 2, "memory_mb": 2048, "gpus": 0,
            "concurrency": None, "pin": 1, "pilot": 0, "pilot_saved": None, "proposal": None,
            "sizing_defaulted": None, "env": None, **kw}


def _tasks(*states: str, **use) -> list[dict]:
    """Rows in these states; one that is out or settled has had its first attempt."""
    return [{"idx": i, "state": s, "attempt": 0 if s == "backlog" else 1, **use} for i, s in enumerate(states)]


def _never(*_a):
    raise AssertionError("asked for what the answer did not need")


def _size(rec, record, measure=None, *, nodes=1, tasks=_never):
    return block_terms.sized_now(rec, record, measure=measure or _measure(), nodes=nodes, tasks=tasks)


# ---- the env ---------------------------------------------------------------------------------------------------------

ENV = {"key": "0123abcd", "kind": "build", "root": "/scratch/envs"}


@pytest.fixture
def env_state(monkeypatch):
    """What this server knows of the batch's env: `state`, and what it learnt of it (`learnt`)."""
    known = SimpleNamespace(state="ready", learnt={})
    monkeypatch.setattr(env_mod, "record_state", lambda _app, _env: known.state)
    monkeypatch.setattr(env_mod, "record_error", lambda _app, _env: "the solver found no set of versions.")
    monkeypatch.setattr(env_mod, "current_record", lambda _app, env: {**env, **known.learnt})
    return known


def test_a_batch_without_an_env_waits_for_none():
    record: dict = {}
    assert block_terms.env_gate(None, _rec(), record) is None and record == {}


def test_a_ready_env_lets_rows_go_and_what_was_learnt_of_it_goes_on_the_record(env_state):
    record: dict = {}
    assert block_terms.env_gate(None, _rec(env=json.dumps(ENV)), record) is None
    assert record == {}                                              # nothing new: nothing to write
    env_state.learnt = {"path": "/scratch/envs/0123abcd"}
    assert block_terms.env_gate(None, _rec(env=json.dumps(ENV)), record) is None
    assert json.loads(record["env"]) == {**ENV, "path": "/scratch/envs/0123abcd"}


def test_an_env_being_built_waits_and_asks_nothing_of_the_user(env_state):
    env_state.state = "building"
    record: dict = {}
    held = block_terms.env_gate(None, _rec(env=json.dumps(ENV)), record)
    assert isinstance(held, Wait) and held.why and record == {}


def test_a_failed_build_pauses_and_is_final_once_the_users_retry_failed_too(env_state):
    env_state.state = "failed"
    first = block_terms.env_gate(None, _rec(env=json.dumps(ENV)), {})
    assert isinstance(first, Pause) and not first.sizing and first.record == {}      # a yes tries it once more
    last = block_terms.env_gate(None, _rec(env=json.dumps({**ENV, "retried": True})), {})
    assert isinstance(last, Pause)
    env = json.loads(last.record["env"])
    assert env["unbuildable"] and env["key"] == ENV["key"]
    env_state.state = "ready"                                                        # and stays so, whatever is known
    again = block_terms.env_gate(None, _rec(env=last.record["env"]), {})
    assert isinstance(again, Pause) and again.record == {}


# ---- the walltime ----------------------------------------------------------------------------------------------------

def _time(left_s, record=None, **kw):
    args = {"job": "101", "next_block": False, "beside": True, **kw}
    return block_terms.time_gate(_rec(), {} if record is None else record, left_s=left_s, **args)


def test_rows_go_while_the_block_has_a_row_and_the_margin_left():
    assert _time(ENOUGH) is None
    assert _time(ENOUGH, next_block=True) is None


def test_an_unknown_end_waits_and_a_near_one_pauses_unless_the_next_block_is_covered():
    record = {"env": "{}"}
    unknown, near = _time(None, record), _time(ENOUGH - 1, record)
    covered = _time(ENOUGH - 1, record, next_block=True)
    assert isinstance(unknown, Wait) and isinstance(near, Pause) and isinstance(covered, Wait)
    assert unknown.record == near.record == covered.record == record                 # what the env gate learnt is kept
    assert not near.sizing and "batch-1" in near.why                                 # the call names the batch


def test_a_next_block_that_cannot_run_beside_this_one_is_said_to_come_after_it():
    beside, after = (_time(5.0, next_block=True, beside=b) for b in (True, False))
    assert after.why.startswith(beside.why) and after.why != beside.why


# ---- the next block --------------------------------------------------------------------------------------------------

def _due(counts=None, left_s=5.0, *, rec=None, **q_kw):
    """(whether it is due, whether the yes for it still stands)"""
    q = Queue(id="batch-1", backend=None, **{"next_block": NextYes(by=None, ensure_up=None), **q_kw})
    return block_terms.next_block_due(q, rec or _rec(), counts or {"backlog": 3}, left_s), q.next_block is not None


def test_the_next_block_is_due_once_the_one_in_front_is_short_and_empty():
    assert _due() == (True, True)
    assert _due(next_block=None) == (False, False)                     # no yes covers it
    assert _due(left_s=None) == (False, True)                          # its end is not known
    assert _due(left_s=ENOUGH) == (False, True)                        # a row still fits
    assert _due(sent={"k": None}) == (False, True)
    assert _due({"backlog": 3, "in_flight": 1}) == (False, True)       # a dead server's row
    assert _due({"backlog": 3, "submit_unknown": 1}) == (False, True)


def test_the_yes_for_the_next_block_goes_when_nothing_is_left_for_it():
    assert _due({"done": 6}) == (False, False)
    assert _due(rec=_rec(state="paused")) == (False, False)


# ---- the rows' size --------------------------------------------------------------------------------------------------

def test_a_size_the_user_gave_stands():
    record: dict = {}
    got = _size(_rec(gpus=1, concurrency=2, pin=0), record, _measure(gpu_ids=("0", "1")))
    assert got == Sizing(cores=2, memory_mb=2048, gpus=1, concurrency=2, pin=False) and record == {}


def test_a_memory_nobody_named_is_the_blocks_share_and_on_the_record():
    record: dict = {}
    got = _size(_rec(memory_mb=None), record)
    assert isinstance(got, Sizing) and got.memory_mb == 4096           # 16 GB over the 4 rows of 2 CPUs that fit
    assert record == {"memory_mb": 4096}


SHARE = '["memory_gb"]'


@pytest.mark.parametrize(("was", "limit", "idle", "share"), [
    (16_384 - 90, 16_000, 90, 16_000 - 90),       # one row at once, on a node with a little less
    (16_384 - 90, 16_384, 200, 16_384 - 200),     # the same block, read again: its programs hold more
    ((16_384 - 90) // 4, 16_000, 90, (16_000 - 90) // 4),
    ((16_384 - 90) // 4, 8_192, 100, (8_192 - 100) // 2),    # two at once: a row keeps what it had, but for a sliver
    ((16_384 - 90) // 4, 4_000, 90, (4_000 - 90)),
    (16_384 - 90, 8_192, 90, 8_192 - 90),
], ids=["one", "one, read again", "four", "four, on half the memory", "four, on a quarter", "one, on half"])
def test_a_share_is_taken_again_on_a_block_it_does_not_fit(was, limit, idle, share):
    """No row waits for want of a sliver, and the user is never asked for a size nobody gave."""
    n = 1 if was > 8_192 else 4
    record: dict = {}
    got = _size(_rec(memory_mb=was, concurrency=n, sizing_defaulted=SHARE), record,
                _measure(mem_limit_mb=limit, idle_mb=idle))
    assert isinstance(got, Sizing) and (got.memory_mb, record) == (share, {"memory_mb": share}), got


def test_a_share_stays_while_the_blocks_rows_fit_its_memory():
    """A reading taken while rows run counts what they hold: fewer go out, and none is cut to its part of what is
    left. A block with more memory, or one whose workers are not counted yet, changes nothing either."""
    was = (16_384 - 456) // 4
    for limit, idle, kw in ((16_384, 456, {}), (16_384, 6000, {}), (32_768, 456, {}), (16_384, 456, {"workers": None})):
        record: dict = {}
        m = _measure(mem_limit_mb=limit, idle_mb=idle, **kw)
        got = _size(_rec(memory_mb=was, sizing_defaulted=SHARE), record, m)
        assert isinstance(got, Sizing) and (got.memory_mb, record) == (was, {}), got


def test_a_memory_the_user_gave_is_never_taken_again():
    for defaulted in (None, "[]", '["cores"]'):
        record: dict = {}
        got = _size(_rec(memory_mb=16_300, sizing_defaulted=defaulted), record, _measure(idle_mb=90))
        assert isinstance(got, Pause) and got.sizing and record == {}, got
        got = _size(_rec(memory_mb=4080, sizing_defaulted=defaulted), record, _measure(mem_limit_mb=16_000))
        assert isinstance(got, Sizing) and got.memory_mb == 4080 and record == {}, got


@pytest.mark.parametrize(("nodes", "measured"), [(2, None), (2, 1), (1, 2)])
def test_a_block_of_several_nodes_takes_no_batch(nodes, measured):
    got = _size(_rec(), {}, _measure(nodes=measured), nodes=nodes)
    assert isinstance(got, Pause) and got.sizing and got.proposal is None


def test_a_row_too_large_for_the_block_asks_for_a_size():
    for kw in ({"cores": 9}, {"memory_mb": 32_768}, {"gpus": 1}):
        got = _size(_rec(**kw), {})
        assert isinstance(got, Pause) and got.sizing, kw


def test_a_defaulted_size_asks_on_a_block_with_gpus_only():
    rec = _rec(cores=1, sizing_defaulted='["cores", "memory_gb"]')
    assert isinstance(_size(rec, {}), Sizing)
    got = _size(rec, {}, _measure(gpu_ids=("0",)))
    assert isinstance(got, Pause) and got.sizing


# ---- a pilot ---------------------------------------------------------------------------------------------------------

OWN = {"cores": 2, "memory_mb": 2048, "gpus": 1, "concurrency": 3}                   # the user's own size
WHOLE = {"cores": 8, "memory_mb": 16_384, "gpus": 2, "concurrency": 1}               # the block's, to one pilot row
GPU_BLOCK = _measure(gpu_ids=("0", "1"))


def test_a_pilot_starts_with_the_whole_block_and_keeps_the_users_size_aside():
    record: dict = {}
    got = _size(_rec(pilot=1, **OWN), record, GPU_BLOCK, tasks=lambda: _tasks(*["backlog"] * 4))
    assert got == Sizing(**WHOLE, pin=True)
    assert json.loads(record.pop("pilot_saved")) == OWN and record == WHOLE


def test_a_pilot_under_way_lets_nothing_else_out_and_changes_no_record():
    rec = _rec(pilot=1, pilot_saved=json.dumps(OWN), **WHOLE)
    record: dict = {}
    got = _size(rec, record, GPU_BLOCK, tasks=lambda: _tasks("in_flight", "backlog", "backlog"))
    assert isinstance(got, Wait) and got.why is None and record == {}


def test_a_pilot_row_sent_back_unrun_goes_again():
    rec = _rec(pilot=1, pilot_saved=json.dumps(OWN), **WHOLE)
    back = [{**t, "attempt": 1} for t in _tasks("backlog", "backlog")]
    assert _size(rec, {}, GPU_BLOCK, tasks=lambda: back) == Sizing(**WHOLE, pin=True)


def test_a_pilot_that_ran_proposes_a_size_and_gives_the_users_back():
    rec = _rec(pilot=1, pilot_saved=json.dumps(OWN), **WHOLE)
    record: dict = {}
    ran = _tasks("done", "backlog", cpu_s=40.0, wall_s=10.0, peak_rss_kb=1024 * 1024)
    got = _size(rec, record, GPU_BLOCK, tasks=lambda: ran)
    assert isinstance(got, Pause) and got.sizing and got.proposal is not None
    p = got.proposal
    assert (p.cores, p.memory_gb, p.gpus, p.concurrency) == (4, 1.25, 1, 2)
    assert record == {**OWN, "pilot_saved": None} and got.record == record


def test_a_pilot_whose_batch_is_smaller_than_it_ends_with_the_batch():
    rec = _rec(pilot=2, pilot_saved=json.dumps(OWN), **{**WHOLE, "concurrency": 2})
    got = _size(rec, {}, GPU_BLOCK, tasks=lambda: _tasks("done", cpu_s=1.0, wall_s=1.0, peak_rss_kb=1024))
    assert isinstance(got, Pause) and got.proposal is not None


def test_a_pilot_whose_rows_never_fit_is_refused_before_it_runs():
    record: dict = {}
    got = _size(_rec(pilot=1, **{**OWN, "gpus": 3}), record, GPU_BLOCK)              # its tasks are never read
    assert isinstance(got, Pause) and got.sizing and got.proposal is None
    assert record == {**OWN, "gpus": 3, "pilot_saved": None}


def test_a_pilot_already_answered_with_a_proposal_is_a_batch_like_any():
    got = _size(_rec(pilot=1, proposal='{"cores": 2}', **OWN), {}, GPU_BLOCK)
    assert got == Sizing(**OWN, pin=True)


# ---- the window and the slot -----------------------------------------------------------------------------------------

def _room(rec, record, measure, *, tasks=_never, token=lambda: "slot-name"):
    return block_terms.sized_room(rec, record, measure=measure, nodes=1, tasks=tasks, token=token)


def test_the_window_is_the_rows_that_fit_each_in_a_slot_of_its_own():
    record = {"env": "{}"}
    m = _measure(gpu_ids=("0", "1"), gpu_kind="cuda")
    room = _room(_rec(gpus=1, memory_mb=None, pin=0), record, m)
    assert isinstance(room, Room) and room.window == 2 and room.check_left is False
    assert room.slot == row_engine.Slot(cores=2, cpu_ids=m.cpu_ids, gpus=1, gpu_ids=("0", "1"), gpu_kind="cuda",
                                        memory_mb=8192, pin=False, token="slot-name")
    assert room.record == {"env": "{}", "memory_mb": 8192}


def test_a_block_not_measured_yet_waits_and_one_no_row_fits_mints_no_name():
    """The slot's name is minted on the ledger: only for a block a row is about to run on."""
    record = {"env": "{}"}
    held = _room(_rec(), record, None, token=_never)
    assert isinstance(held, Wait) and held.why and held.record == record
    refused = _room(_rec(cores=9), record, _measure(), token=_never)
    assert isinstance(refused, Pause) and refused.sizing


# ---- the node count --------------------------------------------------------------------------------------------------

@pytest.mark.parametrize(("asked", "nodes"), [(None, 1), (1, 1), ("3", 3), ("all", 1)])
def test_the_nodes_a_block_was_asked_for_with(asked, nodes):
    rt = SimpleNamespace(user_endpoint_config={} if asked is None else {"nodes_per_block": asked})
    assert block_terms.nodes_of(rt) == nodes
    assert (block_terms.multi_node(rt, None) is None) == (nodes == 1)
