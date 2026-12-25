"""The two pools a campaign can run on (`parsl_pool.ParslPool` over SSH, `mep_pool.MepPool` on a facility's endpoint)
behind the one protocol the work queue asks (`pool_backend.PoolBackend`): where they sit, that each answers everything,
and how one is chosen. What a campaign makes of the answers is tests/test_campaign_phase3a.py's and its neighbours'."""
from __future__ import annotations

import ast
import inspect
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from globus_compute_sdk.errors import TaskExecutionFailed

from hpc_bridge import backends, parsl_pool, pool_backend
from hpc_bridge.mep_pool import MepPool
from hpc_bridge.parsl_pool import ParslPool
from hpc_bridge.pool_backend import Ended, PoolBackend
from tests.support.runners import _Res

SRC = Path(parsl_pool.__file__).parent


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

@pytest.mark.parametrize("name", ["pool_backend", "pool_terms", "globus_tasks", "pool_tasks", "parsl_pool", "mep_pool",
                                  "backends"])
def test_what_a_pool_runs_on_does_not_know_the_queue(name):
    """RATCHET. A pool answers the queue that asks: it imports neither the queue nor what sits above it, nor the other
    kind of pool."""
    above = {"work_queue", "stopping", "core", "server"}
    other = {"parsl_pool": {"mep_pool"}, "mep_pool": {"parsl_pool"}, "backends": set()}.get(
        name, {"parsl_pool", "mep_pool", "backends"})
    assert not _imports(name) & (above | other), (name, _imports(name) & (above | other))


def test_one_module_names_the_kinds_of_pool():
    """RATCHET. A kind of pool is chosen in `backends` alone: whoever else holds one knows it as a PoolBackend."""
    assert _importers("parsl_pool") == _importers("mep_pool") == {"backends"}
    assert _importers("backends") == {"work_queue"}


# ---- the protocol ----------------------------------------------------------------------------------------------------

def _asked() -> dict[str, object]:
    return {n: f for proto in (pool_backend.RowBackend, PoolBackend) for n, f in vars(proto).items()
            if inspect.isfunction(f) and not n.startswith("_")}


@pytest.mark.parametrize("kind", [ParslPool, MepPool])
def test_each_pool_answers_everything_the_queue_asks(kind):
    pool: PoolBackend = kind()
    asked = _asked()
    assert {"room", "send", "look", "plan", "end", "listing"} <= set(asked)
    for name, want in asked.items():
        have = getattr(kind, name, None)
        assert have is not None, name
        assert list(inspect.signature(have).parameters) == list(inspect.signature(want).parameters), name
        assert (inspect.iscoroutinefunction(have), name) == (inspect.iscoroutinefunction(want), name)
    assert isinstance(pool.name, str) and isinstance(pool.proves_end, bool)
    assert isinstance(pool.starter, str) and pool.starter
    # what a pool leaves to the protocol is only what the protocol answers itself
    left = {name for name, want in asked.items() if getattr(kind, name) is want}
    assert left == {"next_block", "measure", "shares_worker", "frees_unknown"}


def test_only_the_pool_over_ssh_proves_its_end():
    assert ParslPool.proves_end is True and MepPool.proves_end is False
    assert ParslPool.name != MepPool.name


def test_only_a_pool_whose_sends_go_out_later_waits_for_them():
    """The SDK sends after the submit returned, so a stray task can start either pool again within ~18 s (S5); a
    backend that says nothing has no such send."""
    assert PoolBackend.SEND_GRACE_S == 0.0 and ParslPool.SEND_GRACE_S == MepPool.SEND_GRACE_S == 60.0


def test_the_pools_a_user_endpoint_starts_end_with_the_endpoint_and_have_no_rows():
    """What a backend that says nothing is, too: its campaign is its endpoint's alone, charged its worst case."""
    for kind in (PoolBackend, ParslPool, MepPool):
        assert (kind.tied_to_endpoint, kind.meters_blocks) == (True, False), kind


def test_what_an_end_did_is_the_pool_s_to_say():
    """RATCHET. The queue asks the pool what its end did (`ended_words`) and what frees a row of unknown fate: it names
    no user endpoint, signal, pid file or log itself, since a pool of another kind has none."""
    engine = (SRC / "work_queue.py").read_text().lower()
    for word in ("user endpoint", "sigterm", "daemon.pid", "pid file", "manager's log"):
        assert word not in engine, word
    plain, stale = ParslPool().ended_words(Ended("")), ParslPool().ended_words(Ended("", stale=True))
    assert "SIGTERM" in plain and stale.startswith(plain) and "nothing was signalled" in stale[len(plain):]


# ---- which one -------------------------------------------------------------------------------------------------------

def _rec(uec) -> dict:
    return {"id": "camp-0123456789ab", "uec_hash": "h1", "uec": uec if isinstance(uec, str) else json.dumps(uec)}


@pytest.mark.parametrize(("uec", "kind"), [
    ({"hpcb_block": 4711, "max_blocks": 2}, ParslPool),
    ({"hpcb_pool": 4711, "max_blocks": 2}, MepPool),
    ({"max_blocks": 2}, MepPool),
    ("not json", MepPool),
])
def test_a_campaign_s_pool_is_the_kind_its_record_was_opened_with(uec, kind):
    """By its recorded config alone: no app, so nothing of what is bound now can be asked."""
    pool = backends.for_campaign(None, _rec(uec))
    assert type(pool) is kind and pool.rec["uec_hash"] == pool.config_hash() == "h1"


# ---- what an answer says ---------------------------------------------------------------------------------------------

@pytest.mark.parametrize("kind", [ParslPool, MepPool])
def test_a_failed_task_is_answered_with_the_service_s_own_word(kind):
    answer = kind(_rec({})).failure(TaskExecutionFailed("worker lost", "0"))
    assert answer.error.startswith("TaskExecutionFailed") and "worker lost" in answer.error
    assert not answer.reports and not answer.unstarted


@pytest.mark.parametrize("kind", [ParslPool, MepPool])
def test_a_result_channel_that_failed_here_is_no_answer_and_the_next_task_gets_another(kind):
    pool, closed = kind(_rec({})), []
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


# ---- a listing's evidence --------------------------------------------------------------------------------------------

@pytest.mark.parametrize(("procs", "manager", "quiet"), [
    (0, "HPCB_POOL_NOUEP", True),                      # no user endpoint of it ever ran
    (0, "HPCB_POOL_MGR u1 10 12", True),               # its last exit is after its last start
    (0, "HPCB_POOL_MGR u1 12 10", False),              # started again since
    (0, "HPCB_POOL_MGR u1 10 0", False),               # its exit is not in the log
    (0, "HPCB_POOL_MGR_FAILED", False),                # the log was not read
    (0, "", False),
    (1, "HPCB_POOL_MGR u1 10 12", False),              # a process of it is still there
])
def test_a_pool_is_quiet_only_on_proof_that_nothing_can_start_a_block(procs, manager, quiet):
    lst = parsl_pool.parse_listing(f"{manager}\nHPCB_POOL_PROCS {procs}\nHPCB_POOL_JOBS\n")
    assert lst.ok and lst.jobs == [] and lst.quiet is quiet
    assert quiet or lst.busy or lst.unproven           # and what is missing is said


@pytest.mark.parametrize("text", ["", "HPCB_POOL_PROCS 0\n", "HPCB_POOL_PROCS 0\nHPCB_POOL_JOBS_FAILED\n"])
def test_a_listing_that_was_not_read_proves_nothing(text):
    lst = parsl_pool.parse_listing(text)
    assert not lst.ok and not lst.quiet
