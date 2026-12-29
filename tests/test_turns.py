"""Who works on a facility's shapes (hpc_bridge.turns): one call at a time per shape, the facility's lock free while it
waits for something outside, and one check for every call that waited for it."""
from __future__ import annotations

import ast
import asyncio
import os
import random
import time
from pathlib import Path

import pytest

from hpc_bridge import binding, config, sched_channel, server, shapes, warmth
from hpc_bridge.context import AppCtx
from hpc_bridge.lifecycle import EndpointState
from hpc_bridge.models import FacilityDetails, ShellOutcome
from hpc_bridge.profile import Profile
from hpc_bridge.runner import CanaryResult
from hpc_bridge.turns import NotYet, Turns
from tests.fakes import FakeFacility
from tests.support.runners import _FakeRunner, _Res
from tests.support.sessions import _confirm_slurm
from tests.test_returning_user_fixes import LIVE_B, _VenvGoneFacility
from tests.test_spend_gate_holes import _mep_app

SRC = Path(__file__).resolve().parents[1] / "src" / "hpc_bridge"


async def _settled() -> None:
    """Every task that can go on has gone on."""
    for _ in range(20):
        await asyncio.sleep(0)


# ---- the turns themselves -------------------------------------------------------------------------------------------

async def test_a_shape_has_one_call_at_a_time_and_the_lock_is_free_while_it_waits():
    lock = asyncio.Lock()
    turns, log, go = Turns(lock), [], asyncio.Event()

    async def bring_up(shape: str, name: str) -> None:
        async with turns.one(shape):
            log.append(f"{name} in")
            async with turns.aside(shape):
                await go.wait()
            assert lock.locked()
            log.append(f"{name} out")

    calls = [asyncio.create_task(bring_up(*c)) for c in (("compute", "a"), ("compute", "b"), ("login", "c"))]
    await _settled()
    assert log == ["a in", "c in"] and not lock.locked()   # b waits for a's turn, c for nobody's
    assert turns.taken("compute") and not turns.free("compute")
    async with lock:   # whoever needs the lock alone waits for none of them
        pass
    go.set()
    await asyncio.gather(*calls)
    assert [x for x in log if x[0] != "c"] == ["a in", "a out", "b in", "b out"]
    assert turns.free("compute") and turns.free("login")


async def test_every_turn_waits_for_each_shape_and_keeps_both_out():
    lock = asyncio.Lock()
    turns, go, log = Turns(lock), asyncio.Event(), []

    async def bring_up(shape: str) -> None:
        async with turns.one(shape), turns.aside(shape):
            await go.wait()
        log.append(shape)

    async def connect() -> None:
        async with turns.every():
            log.append("connect")
            async with turns.aside("login"):
                await _settled()
            log.append("connected")

    first = [asyncio.create_task(bring_up(s)) for s in ("login", "compute")]
    await _settled()
    second = asyncio.create_task(connect())
    await _settled()
    later = asyncio.create_task(bring_up("compute"))
    await _settled()
    assert log == []
    go.set()
    await asyncio.gather(*first, second, later)
    assert set(log[:2]) == {"login", "compute"} or log[0] == "login"
    assert log.index("connected") == log.index("connect") + 1   # nobody had a turn in between


async def test_a_turn_that_does_not_come_in_time_leaves_nothing_held():
    lock = asyncio.Lock()
    turns = Turns(lock)
    async with turns.one("compute"):
        with pytest.raises(NotYet):
            async with turns.every(until=time.monotonic() + 0.05):
                raise AssertionError("not its turn")
        assert turns.free("login") is False and not turns.taken("login")   # (the lock is this call's own)
    async with lock:   # the turn came, the lock did not
        with pytest.raises(NotYet):
            async with turns.one("compute", until=time.monotonic() + 0.05):
                raise AssertionError("the lock is another's")
        assert not turns.taken("compute")
    async with turns.one("compute", until=time.monotonic() - 1):   # a free one is taken whatever the time
        pass
    assert turns.free("compute")


async def test_a_turn_let_go_of_a_moment_ago_is_the_next_callers_and_the_time_still_holds():
    """Between a stop's two turns, a bring-up that waited gets the first one's: the stop does not wait it out."""
    turns, go = Turns(asyncio.Lock()), asyncio.Event()

    async def bring_up() -> None:
        async with turns.one("compute"), turns.aside("compute"):
            await go.wait()

    async with turns.one("compute"):
        waiting = asyncio.create_task(bring_up())
        await _settled()
    async with asyncio.timeout(5):
        with pytest.raises(NotYet):
            async with turns.one("compute", until=time.monotonic() + 0.05):
                raise AssertionError("the bring-up was first")
    go.set()
    await waiting


async def test_a_call_with_every_turn_is_not_at_work_beside_itself():
    turns = Turns(asyncio.Lock())
    async with turns.every():
        assert turns.at_work_beside("login") == []
    async with turns.one("login"), turns.aside("login"), turns.one("compute"):
        assert turns.at_work_beside("compute") == ["login"]
    assert turns.at_work_beside("login") == []


async def test_a_call_cancelled_while_it_waits_outside_gives_everything_back():
    """It takes the lock again on its way out, because the block around it lets go of it: cancelled while another call
    has the lock, it waits for that call first."""
    lock = asyncio.Lock()
    turns = Turns(lock)

    async def bring_up() -> None:
        async with turns.one("compute"), turns.aside("compute"):
            await asyncio.Event().wait()

    call = asyncio.create_task(bring_up())
    await _settled()
    async with lock:
        call.cancel()
        await _settled()
        call.cancel()   # and again, at the lock
        await _settled()
        assert not call.done() and turns.taken("compute")
    with pytest.raises(asyncio.CancelledError):
        await call
    assert turns.free("compute")


async def test_a_call_cancelled_while_it_waits_for_its_turn_takes_none():
    turns = Turns(asyncio.Lock())
    async with turns.one("compute"):
        waiting = asyncio.create_task(turns.every().__aenter__())
        await _settled()
        assert turns.taken("login")   # it has that one already
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting
        assert not turns.taken("login")
    assert turns.free("compute")


async def test_the_endpoint_has_one_bring_up_at_a_time():
    lock = asyncio.Lock()
    turns, go, log = Turns(lock), asyncio.Event(), []

    async def start(shape: str) -> None:
        async with turns.one(shape):
            async with turns.endpoint(shape):
                log.append(f"{shape} in")
                async with turns.aside(shape):
                    await go.wait()
                log.append(f"{shape} out")
            assert lock.locked()

    calls = [asyncio.create_task(start(s)) for s in ("login", "compute")]
    await _settled()
    assert log == ["login in"] and turns.endpoint_taken and not lock.locked()
    calls[1].cancel()   # one that waits for it, cancelled, leaves it with the other
    await _settled()
    assert turns.endpoint_taken and turns.free("compute")
    go.set()
    await calls[0]
    assert log == ["login in", "login out"] and not turns.endpoint_taken


# ---- one check for every call that waited for it --------------------------------------------------------------------

class _SlowRunner(_FakeRunner):
    """A worker whose answer to a check comes when the test says so (`go`)."""

    def __init__(self, eid: str, *, ok: bool = True) -> None:
        super().__init__(eid, _Res(0, "ran", ""))
        self.go, self.ok, self.asked = asyncio.Event(), ok, asyncio.Event()

    async def canary(self, timeout: float = 8.0) -> CanaryResult:
        self.canaries += 1
        self.asked.set()
        await self.go.wait()
        return CanaryResult(ok=True, worker_host="n1") if self.ok else CanaryResult(ok=False, error="timeout")


def _slow_app(*, ok: bool = True) -> tuple[AppCtx, dict[str, _SlowRunner]]:
    fac = FakeFacility()
    fac.workers = 1
    app, runners = AppCtx(facility=fac, profile=Profile()), {}

    def factory(eid, user_endpoint_config=None, **_kw):
        shape = "compute" if (user_endpoint_config or {}).get("compute") else "login"
        runners[shape] = _SlowRunner(eid, ok=ok)
        return runners[shape]

    app.runner_factory = factory
    _confirm_slurm(app)
    return app, runners


@pytest.mark.parametrize("ok", [True, False], ids=["it answers", "it times out"])
async def test_fifty_calls_on_a_block_that_is_starting_send_one_check(ok):
    app, runners = _slow_app(ok=ok)
    calls = [asyncio.create_task(server._ensure_endpoint_up(app)) for _ in range(50)]
    while "compute" not in runners:
        await asyncio.sleep(0)
    await runners["compute"].asked.wait()
    await _settled()
    assert not app.lock.locked()
    async with asyncio.timeout(1):   # what needs the lock alone waits for none of them
        async with app.lock:
            pass
    runners["compute"].go.set()
    answers = await asyncio.gather(*calls)
    assert runners["compute"].canaries == 1
    assert {a.status for a in answers} == {"up" if ok else "provisioning"}


async def test_the_login_shape_does_not_wait_for_a_check_of_the_block():
    app, runners = _slow_app()
    block = asyncio.create_task(server._ensure_endpoint_up(app))
    while "compute" not in runners:
        await asyncio.sleep(0)
    await runners["compute"].asked.wait()
    login = asyncio.create_task(server._run_shell(app, "squeue", shape="login"))
    while "login" not in runners:
        await asyncio.sleep(0)
    runners["login"].go.set()
    async with asyncio.timeout(5):
        out = await login
    assert out.phase == "complete" and runners["login"].commands and not block.done()
    runners["compute"].go.set()
    assert (await block).status == "up"


async def test_a_users_login_command_does_not_wait_for_hpc_bridges_own_reads_of_the_scheduler():
    """A poll that is on, and one that waits for that one to end: neither has the turn or the lock meanwhile."""
    app, runners = _slow_app()
    first = asyncio.create_task(server._run_shell(app, "hostname", shape="login"))
    while "login" not in runners:
        await asyncio.sleep(0)
    login = runners["login"]
    login.go.set()
    await first
    login.pending = True   # the scheduler does not answer
    poll = await app.login_channel.runner(app)("sacct")
    assert poll.phase == "running" and app.login_channel.busy(app)
    next_poll = asyncio.create_task(sched_channel._login_free(app, 60.0))
    await _settled()
    login.pending = False
    async with asyncio.timeout(5):
        out = await server._run_shell(app, "squeue", shape="login")
    assert out.phase == "complete" and len(login.commands) == 3 and not next_poll.done()
    next_poll.cancel()


async def test_a_call_that_comes_after_the_check_sends_its_own():
    app, runners = _slow_app()
    first = asyncio.create_task(server._ensure_endpoint_up(app))
    while "compute" not in runners:
        await asyncio.sleep(0)
    runners["compute"].go.set()
    await first
    await server._ensure_endpoint_up(app)
    assert runners["compute"].canaries == 2


async def test_a_bring_up_that_failed_failed_for_the_calls_that_waited_for_it(monkeypatch):
    app, _runners = _slow_app()
    tries, go = [], asyncio.Event()

    async def ensure_warm(*_a):
        tries.append(1)
        await go.wait()
        raise RuntimeError("the login node does not answer")

    monkeypatch.setattr(warmth, "ensure_warm", ensure_warm)
    calls = [asyncio.create_task(server._ensure_endpoint_up(app)) for _ in range(10)]
    while not tries:
        await asyncio.sleep(0)
    await _settled()
    go.set()
    answers = await asyncio.gather(*calls)
    assert len(tries) == 1
    assert all(a.status == "down" and "the login node does not answer" in (a.notice or "") for a in answers)


async def test_a_yes_that_waited_behind_a_look_is_a_bring_up_of_its_own():
    """A look at a block nobody confirmed answers the terms: the yes that waited for it starts the block."""
    app, runners = _slow_app()
    app.shapes["compute"].spend_confirmed = False
    asked, said = await asyncio.gather(server._ensure_endpoint_up(app), _yes(app, runners))
    assert asked.status == "needs_confirmation" and said.status == "up" and runners["compute"].canaries == 1


async def _yes(app: AppCtx, runners: dict[str, _SlowRunner]):
    call = asyncio.create_task(server._ensure_endpoint_up(app, confirm_spend=True))
    while "compute" not in runners:
        await asyncio.sleep(0)
    runners["compute"].go.set()
    return await call


# ---- what changed while a call waited outside ------------------------------------------------------------------------

class _SlowStatus(FakeFacility):
    """The endpoint's status is read when the test says so: `hold()` holds the next read, until `go`."""

    def __init__(self) -> None:
        super().__init__()
        self.workers = 1
        self.held: asyncio.Event | None = None
        self.reading, self.go = asyncio.Event(), asyncio.Event()

    def hold(self) -> None:
        self.reading, self.go = asyncio.Event(), asyncio.Event()
        self.held = self.go

    async def manager_online(self, endpoint_id: str) -> bool:
        go, self.held = self.held, None
        if go is not None:
            self.reading.set()
            await go.wait()
        return await super().manager_online(endpoint_id)


def _app_with_slow_status(answer: CanaryResult | None = None) -> tuple[AppCtx, list[_FakeRunner]]:
    app, built = AppCtx(facility=_SlowStatus(), profile=Profile()), []

    def factory(eid, user_endpoint_config=None, **_kw):
        built.append(_FakeRunner(eid, _Res(0, "ran", ""),
                                 canary_result=answer or CanaryResult(ok=True, worker_host="n1")))
        return built[-1]

    app.runner_factory = factory
    _confirm_slurm(app)
    return app, built


async def test_no_check_is_sent_once_the_users_yes_is_void():
    """A check may start a billed block. A poll needs no turn, and finds the block of the yes gone while a bring-up
    reads the endpoint's status: the user is asked, and nothing goes out meanwhile."""
    app = _mep_app("100")
    assert (await server._ensure_endpoint_up(app, confirm_spend=True)).status == "up"
    rt = app.shapes["compute"]
    rt.runner.pending = True
    out = await server._run_shell(app, "python train.py")
    handle = app.tasks[out.task_id]
    handle.future.finish(_Res(86, "", f"HPCB_WRONG_BLOCK {handle.guard.nonce} 101\n"))   # it met another job
    reading, go, status, sent = asyncio.Event(), asyncio.Event(), app.facility.manager_online, rt.runner.canaries

    async def slow(eid):
        reading.set()
        await go.wait()
        return await status(eid)

    app.facility.manager_online = slow
    look = asyncio.create_task(server._ensure_endpoint_up(app))
    await reading.wait()
    polled = await server._poll_task(app, out.task_id)
    assert polled.phase == "needs_confirmation" and not look.done()
    go.set()
    assert (await look).status == "needs_confirmation"
    assert rt.runner.canaries == sent and not rt.spend_confirmed


async def test_a_yes_void_while_an_earlier_answer_is_read_sends_no_check_either():
    app = _mep_app("100")
    await server._ensure_endpoint_up(app, confirm_spend=True)
    rt = app.shapes["compute"]
    rt.block.warm_confirmed_at = None   # (its next use is checked)
    sent = rt.runner.canaries

    async def stale_answer(**_kw):
        warmth._mark_reaped(app, rt, "the block is gone", None)
        rt.reap.told = True   # another call said so

    rt.runner.stale_answer = stale_answer
    assert (await server._ensure_endpoint_up(app)).status == "needs_confirmation"
    assert rt.runner.canaries == sent


async def test_a_connect_repairs_the_endpoint_it_binds(monkeypatch):
    """Its login check meets a broken environment. It has every shape's turn itself, which is no work that the repair
    would end."""
    fac = _VenvGoneFacility()
    fac.reused = True
    app = AppCtx(facility=fac, profile=Profile(), machine="f-new")
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(
        eid, _Res(0, "", ""), canary_result=None if fac.fixed else CanaryResult(ok=False, error=LIVE_B))
    monkeypatch.setattr(binding, "_facility_from_entry", lambda entry, *, account, **_: fac)
    monkeypatch.setattr(config, "_control_settings", lambda: (None, 60))
    out = await server._connect_facility(app, "f-new", ssh_host="login", details=FacilityDetails(
        ssh_host="login", interface="eth0", env_setup="true", scratch_root="/s/{user}", partition="debug"))
    assert fac.repaired == 1 and not app.env_repair_deferred and out.phase != "provisioning", out


async def test_a_status_read_leaves_the_endpoint_a_repair_bound_meanwhile():
    app, built = _app_with_slow_status()
    app.state = EndpointState(endpoint_id="old", reused=True)

    async def repair(profile, eid, *, wanted=None):
        raise AssertionError("it has run already")

    app.facility.repair_endpoint_env = repair
    over = asyncio.get_running_loop().create_future()   # a repair that a cancelled call left running, over now
    over.set_result(("rebuilt it", "new"))
    app.env_repair_tasks["old"] = over
    app.facility.hold()
    block = asyncio.create_task(server._ensure_endpoint_up(app))
    await app.facility.reading.wait()
    await server._ensure_endpoint_up(app, shape="login")   # it reads how the repair ended
    app.facility.go.set()
    assert (await block).status == "up"
    assert app.state.endpoint_id == "new" and built[-1].endpoint_id == "new"


@pytest.mark.parametrize("since", ["the host slept", "a command was lost"])
async def test_a_look_from_before_the_block_was_doubted_is_no_answer(since, monkeypatch):
    """The first call found the block up, then something said that it may be gone. The call that waited checks it: it
    said `provisioning`, with no check sent."""
    app, runners = _slow_app()
    note = warmth._note_looked

    def noted(app, rt, state, failed=None):
        note(app, rt, state, failed)
        if rt.runner.canaries > 1:
            return
        if since == "the host slept":
            assert warmth._wake(app)
        else:
            warmth._note_dispatch(rt, ShellOutcome(phase="failed", block_state="cold"))

    monkeypatch.setattr(warmth, "_note_looked", noted)
    first = asyncio.create_task(server._ensure_endpoint_up(app))
    while "compute" not in runners:
        await asyncio.sleep(0)
    await runners["compute"].asked.wait()
    waited = asyncio.create_task(server._ensure_endpoint_up(app))
    await _settled()
    runners["compute"].go.set()
    await first
    assert (await waited).status == "up" and runners["compute"].canaries == 2


@pytest.mark.parametrize("billed", [True, False])
async def test_a_look_at_a_block_on_other_terms_is_no_answer(billed, monkeypatch):
    """The call that chose the other terms was cancelled before its check. The next one sends it, also where the block
    needs no yes, which the change of terms would have taken back."""
    if not billed:
        monkeypatch.setattr(shapes, "billable", lambda _uec: False)
    app, built = _app_with_slow_status(CanaryResult(ok=False, error="timeout"))
    app.facility.hold()
    first = asyncio.create_task(server._ensure_endpoint_up(app))
    await app.facility.reading.wait()
    switch = asyncio.create_task(server._ensure_endpoint_up(app, partition="other", confirm_spend=True))
    await _settled()
    last = asyncio.create_task(server._ensure_endpoint_up(app))
    await _settled()
    go = app.facility.go
    app.facility.hold()   # (the switch's read)
    go.set()
    await asyncio.wait_for(app.facility.reading.wait(), 10)   # (it takes no earlier look either)
    await first
    sent = sum(r.canaries for r in built)
    switch.cancel()
    assert (await last).status == "provisioning"
    assert sum(r.canaries for r in built) == sent + 1
    assert app.shapes["compute"].user_endpoint_config["partition"] == "other"


async def test_a_command_that_waited_goes_out_under_the_new_globus_login():
    app, built = _app_with_slow_status()
    await server._ensure_endpoint_up(app)
    old = built[-1]
    app.facility.hold()
    look = asyncio.create_task(server._ensure_endpoint_up(app))
    await app.facility.reading.wait()
    command = asyncio.create_task(server._run_shell(app, "whoami"))
    await _settled()
    check = old.canary

    async def canary(*args, **kw):
        warmth._forget_identity_verdicts(app)   # the user logs in while the check is out
        return await check(*args, **kw)

    old.canary = canary
    app.facility.go.set()
    await look
    assert (await command).phase == "complete"
    assert not old.commands and built[-1].commands


# ---- in any order ----------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("seed", range(int(os.environ.get("TURNS_SEEDS", "30"))))
async def test_calls_that_meet_in_any_order_keep_to_one_block_and_leave_nothing_held(seed):
    """Bring-ups, commands, stops and teardowns that begin, and are cancelled, at any step of one another, where every
    answer from outside takes its time. No command goes out on a block that was let go of, a shape's worker is checked
    by one call at a time, everyone is answered, and at the end nobody has a turn or the lock."""
    dice, bad = random.Random(seed), []

    async def some_time() -> None:
        for _ in range(dice.randrange(12)):
            await asyncio.sleep(0)

    class Worker(_FakeRunner):
        checking = 0

        async def canary(self, timeout: float = 8.0) -> CanaryResult:
            self.checking += 1
            if self.checking > 1:
                bad.append("two checks of one worker at once")
            try:
                await some_time()
                return (CanaryResult(ok=True, worker_host="n1") if dice.random() < 0.7
                        else CanaryResult(ok=False, error="timeout"))
            finally:
                self.checking -= 1

        def submit(self, command):
            if self.closed:
                bad.append(f"{command!r} went out on a block that was let go of")
            return super().submit(command)

    class Slow(FakeFacility):
        starting = 0

        async def provision(self, profile):
            self.starting += 1
            if self.starting > 1:
                bad.append("two starts of one endpoint at once")
            try:
                await some_time()
            finally:
                self.starting -= 1
            return await super().provision(profile)

        async def manager_online(self, endpoint_id):
            await some_time()
            return await super().manager_online(endpoint_id)

    app = AppCtx(facility=Slow(), profile=Profile())
    app.facility.workers = 1
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: Worker(eid, _Res(0, "ran", ""))
    _confirm_slurm(app)
    ops = [lambda: server._ensure_endpoint_up(app, confirm_spend=True),
           lambda: server._ensure_endpoint_up(app, shape="login"),
           lambda: server._run_shell(app, "a command", session_id=f"s{dice.getrandbits(40)}"),
           lambda: server._run_shell(app, "a login command", shape="login", session_id=f"s{dice.getrandbits(40)}"),
           lambda: server._stop_endpoint(app), lambda: server._teardown_endpoint(app)]
    calls = []
    for _ in range(25):
        calls.append(asyncio.create_task(dice.choices(ops, (5, 2, 5, 3, 2, 1))[0]()))
        await some_time()
        if dice.random() < 0.15:
            dice.choice(calls).cancel()
    async with asyncio.timeout(30):
        out = await asyncio.gather(*calls, return_exceptions=True)
    assert not bad and not [x for x in out if isinstance(x, Exception)], (bad, out)
    assert app.turns.free("compute") and app.turns.free("login") and not app.turns.endpoint_taken
    await server._stop_endpoint(app)
    left = app.shapes.get("compute")
    assert left is None or (left.runner, left.spend_confirmed) == (None, False)


# ---- nothing outside is waited for under the lock -------------------------------------------------------------------

# what these await is this machine's: files, and a template rendered
_LOCAL = {"warm_template_reads", "_require_login"}


def _called(call: ast.expr) -> tuple[str | None, str]:
    """The function of ours an awaited expression calls: (its module, None where it is not named, its name). A method,
    or anything else: ("", "")."""
    match call:
        case ast.Call(func=ast.Name(id=name)):
            return None, name
        case ast.Call(func=ast.Attribute(value=ast.Name(id=module), attr=name)):
            return module, name
    return "", ""


def _opens(node: ast.AsyncWith) -> str:
    return " ".join(ast.unparse(i.context_expr) for i in node.items)


def _awaited(body: list[ast.stmt]) -> list[ast.Await]:
    """The awaits of `body` made with the lock held: not those of a block that lets go of it, nor of a function defined
    there."""
    out: list[ast.Await] = []
    todo: list[ast.AST] = list(body)
    while todo:
        node = todo.pop()
        if isinstance(node, ast.AsyncWith) and ".aside(" in _opens(node):
            continue
        if isinstance(node, ast.AsyncFunctionDef | ast.FunctionDef | ast.Lambda):
            continue
        if isinstance(node, ast.Await):
            out.append(node)
        todo += ast.iter_child_nodes(node)
    return out


def test_nothing_outside_is_awaited_while_a_facilitys_lock_is_held():
    """Every block that takes the lock, a turn or both, and every function awaited in one: what is awaited there is
    another of them, or waits with the lock let go of (`aside`)."""
    trees = {path: ast.parse(path.read_text()) for path in sorted(SRC.rglob("*.py"))}
    functions = {(path, node.name): node for path, tree in trees.items() for node in tree.body
                 if isinstance(node, ast.AsyncFunctionDef)}
    bad: list[str] = []
    seen: set[tuple[Path, str]] = set()
    blocks = 0

    def check(where: Path, body: list[ast.stmt]) -> None:
        for node in _awaited(body):
            module, name = _called(node.value)
            if name in _LOCAL:
                continue
            ours = {k for k in functions if k[1] == name and module in (None, k[0].stem)}
            if not ours:
                bad.append(f"{where.name}:{node.lineno}: await {ast.unparse(node.value)[:80]}")
            for key in ours - seen:
                seen.add(key)
                check(key[0], functions[key].body)

    takes = ("app.lock", "turns.one(", "turns.every(", "rebind_lock(", "_block_turn(", "_admitting(")
    for path, tree in trees.items():
        if path.stem in ("turns", "sched_channel"):   # (what these open is the caller's block)
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.AsyncWith) and any(t in _opens(node) for t in takes):
                blocks += 1
                check(path, node.body)
    assert not bad, "\n".join(bad)
    assert blocks > 30 and {"warmth", "connect"} <= {path.stem for path, _ in seen}   # it looked at what it is about
