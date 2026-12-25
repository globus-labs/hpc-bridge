"""The two pools a campaign can run on (`counterpart_pool.CounterpartPoolBackend` on scheduler jobs of hpc-bridge's own,
`mep_pool.MepPool` on a facility's endpoint) behind the one protocol the work queue asks (`pool_backend.PoolBackend`):
where they sit, that each answers everything, and how one is chosen. What a campaign makes of the answers is
tests/test_counterpart_pool.py's, tests/test_campaign_phase3b.py's and their neighbours'."""
from __future__ import annotations

import ast
import inspect
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from globus_compute_sdk.errors import TaskExecutionFailed

from hpc_bridge import backends, pool_backend
from hpc_bridge.counterpart_block import CounterpartSessionBlock
from hpc_bridge.counterpart_pool import CounterpartPoolBackend
from hpc_bridge.mep_pool import MepPool
from hpc_bridge.pool_backend import Ended, PoolBackend
from hpc_bridge.session_block import SessionBlock
from tests.support.runners import _Res

SRC = Path(pool_backend.__file__).parent


def _imports(name: str) -> set[str]:
    """Every sibling module `name` imports anywhere in it, a lazy import too."""
    out: set[str] = set()
    for n in ast.walk(ast.parse((SRC / f"{name}.py").read_text())):
        if isinstance(n, ast.ImportFrom) and n.level:
            out |= {a.name for a in n.names} if n.module is None else {n.module.split(".")[0]}
        elif isinstance(n, ast.ImportFrom) and (n.module or "").startswith("hpc_bridge"):
            out |= {a.name for a in n.names} if n.module == "hpc_bridge" else {str(n.module).split(".")[1]}
        elif isinstance(n, ast.Import):
            out |= {a.name.split(".")[1] for a in n.names if a.name.startswith("hpc_bridge.")}
    return out


def _importers(name: str) -> set[str]:
    return {p.stem for p in SRC.glob("*.py") if name in _imports(p.stem)}


# ---- where they sit --------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("name", ["pool_backend", "pool_terms", "globus_tasks", "counterpart_pool", "mep_pool",
                                  "backends"])
def test_what_a_pool_runs_on_does_not_know_the_queue(name):
    """RATCHET. A pool answers the queue that asks: it imports neither the queue nor what sits above it, nor the other
    kind of pool."""
    above = {"work_queue", "stopping", "core", "server"}
    other = {"counterpart_pool": {"mep_pool"}, "mep_pool": {"counterpart_pool"}, "backends": set()}.get(
        name, {"counterpart_pool", "mep_pool", "backends"})
    assert not _imports(name) & (above | other), (name, _imports(name) & (above | other))


def test_one_module_names_the_kinds_of_pool():
    """RATCHET. A kind of pool is chosen in `backends` alone: whoever else holds one knows it as a PoolBackend. (The
    session's own block runs its rows as a campaign's blocks do: `counterpart_block` reads that module's marks.)"""
    assert _importers("mep_pool") == {"backends"} and _importers("counterpart_pool") == {"backends", "counterpart_block"}
    assert _importers("backends") == {"work_queue"}


# ---- the protocol ----------------------------------------------------------------------------------------------------

def _asked() -> dict[str, object]:
    return {n: f for proto in (pool_backend.RowBackend, PoolBackend) for n, f in vars(proto).items()
            if inspect.isfunction(f) and not n.startswith("_")}


@pytest.mark.parametrize("kind", [CounterpartPoolBackend, MepPool])
def test_each_pool_answers_everything_the_queue_asks(kind):
    pool: PoolBackend = kind()
    asked = _asked()
    assert {"room", "send", "look", "plan", "end", "listing"} <= set(asked)
    for name, want in asked.items():
        have = getattr(kind, name, None)
        assert have is not None, name
        assert list(inspect.signature(have).parameters) == list(inspect.signature(want).parameters), name
        assert (inspect.iscoroutinefunction(have), name) == (inspect.iscoroutinefunction(want), name)
    assert isinstance(pool.name, str) and isinstance(pool.own_jobs, bool)
    assert isinstance(pool.starter, str) and pool.starter
    # what a pool leaves to the protocol is only what the protocol answers itself
    left = {name for name, want in asked.items() if getattr(kind, name) is want}
    assert left - {"facts", "look", "never_starts"} == {
        "next_block", "measure", "shares_worker", "frees_unknown", "let_go"}
    assert ("facts" in left) is kind.own_jobs   # what is known of its own jobs is in the ledger, not in this process
    assert ("never_starts" in left) is not kind.own_jobs   # the scheduler's word on a held job is had for its own only


def test_the_one_difference_the_queue_asks_about_is_whose_jobs_the_blocks_are():
    """Its own jobs have rows, are metered, can be ended here and outlive the endpoint; a facility's have and are none
    of these. One word says all of it, and each slice says it itself, a batch's block too: the protocol has no
    default."""
    assert CounterpartPoolBackend.own_jobs is True and MepPool.own_jobs is backends.EarlierPool.own_jobs is False
    for slice_ in (CounterpartPoolBackend, MepPool, CounterpartSessionBlock, SessionBlock):
        assert vars(slice_)["own_jobs"] is (slice_ in (CounterpartPoolBackend, CounterpartSessionBlock)), slice_
    assert CounterpartPoolBackend.name != MepPool.name


def test_only_a_pool_whose_sends_go_out_later_waits_for_them():
    """The SDK sends after the submit returned, so a stray task can start a facility's pool again within ~18 s (S5); a
    backend that says nothing has no such send."""
    assert PoolBackend.SEND_GRACE_S == CounterpartPoolBackend.SEND_GRACE_S == 0.0 and MepPool.SEND_GRACE_S == 60.0


def test_what_an_end_did_is_the_pool_s_to_say():
    """RATCHET. The queue asks the pool what its end did (`ended_words`) and what frees a row of unknown fate: it names
    no user endpoint, signal, pid file or log itself, since a pool of another kind has none."""
    engine = (SRC / "work_queue.py").read_text().lower()
    for word in ("user endpoint", "sigterm", "daemon.pid", "pid file", "manager's log"):
        assert word not in engine, word
    assert "jobs cancelled" in CounterpartPoolBackend().ended_words(Ended("", went="sent"))


# ---- which one -------------------------------------------------------------------------------------------------------

def _rec(uec) -> dict:
    return {"id": "camp-0123456789ab", "uec_hash": "h1", "uec": uec if isinstance(uec, str) else json.dumps(uec)}


@pytest.mark.parametrize(("backend", "uec", "kind"), [
    ("counterpart", {"pool_token": 4711, "max_blocks": 2}, CounterpartPoolBackend),
    ("mep", {"hpcb_pool": 4711, "max_blocks": 2}, MepPool),
    (None, {"max_blocks": 2}, MepPool),            # recorded before a record named its pool
    (None, "not json", MepPool),
    ("parsl", {"hpcb_block": 4711, "max_blocks": 2}, backends.EarlierPool),
    (None, {"hpcb_block": 4711, "max_blocks": 2}, backends.EarlierPool),
])
def test_a_campaign_s_pool_is_the_kind_its_record_was_opened_with(backend, uec, kind):
    """By its record alone: no app, so nothing of what is bound now can be asked. One that an earlier hpc-bridge opened
    on blocks of a personal endpoint's Globus Compute is known by its own block request, and is not driven."""
    rec = {**_rec(uec), "state": "open", **({} if backend is None else {"backend": backend})}
    pool = backends.for_campaign(None, rec)
    assert type(pool) is kind and pool.rec["uec_hash"] == pool.config_hash() == "h1"
    why = backends.why_not_driven(rec)
    assert (why is not None) is (kind is backends.EarlierPool)
    if why is not None:
        assert rec["id"] in why and "teardown_endpoint" in why and pool.why_no_end(None, rec) == why


# ---- what an answer says ---------------------------------------------------------------------------------------------

def test_a_failed_task_is_answered_with_the_service_s_own_word():
    answer = MepPool(_rec({})).failure(TaskExecutionFailed("worker lost", "0"))
    assert answer.error.startswith("TaskExecutionFailed") and "worker lost" in answer.error
    assert not answer.reports and not answer.unstarted


def test_a_result_channel_that_failed_here_is_no_answer_and_the_next_task_gets_another():
    pool, closed = MepPool(_rec({})), []
    pool.runner = old = SimpleNamespace(close=lambda: closed.append("old"), task_group_id="g1")
    assert pool.failure(RuntimeError("SDK thread quit unexpectedly.")) is None
    assert pool.runner is None and pool.facts().groups == ("g1",)              # its tasks are still in its group
    pool.passed(None, SimpleNamespace(sent={"c1": object()}))
    assert pool.old_runners == [old] and not closed
    pool.passed(None, SimpleNamespace(sent={}))
    assert pool.old_runners == [] and closed == ["old"]


def test_a_chunk_a_block_near_its_end_sent_back_holds_that_block_alone():
    """The pool on a facility's endpoint learns which block is too near its end; the queue is told only to wait."""
    pool = MepPool({**_rec({"hpcb_pool": 4711}), "max_idletime_s": 60.0})
    answer = pool.read(None, None, None, _Res(0, "HPCB_CHUNK c1\nHPCB_UNSTARTED 3 walltime 20 4242\n", ""))
    assert answer.key == "c1" and answer.unstarted == [3] and answer.error is None
    assert answer.near_end == pool_backend.NearEnd("4242", 20.0)
    pool.learn(None, None, None, answer)
    assert set(pool.near_end) == {"4242"} and pool.near_end["4242"][1] == 20.0
