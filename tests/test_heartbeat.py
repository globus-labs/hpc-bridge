"""Long tool calls report MCP progress while they run (Pi restarts its 60 s per-request timer on each one)."""
import asyncio
import time
from types import SimpleNamespace

import pytest

from hpc_bridge import server
from hpc_bridge.core import Core
from hpc_bridge.warmth import _shape_runtime
from tests.support.sessions import _facilities, _unbound_app, _warm_app


class _Ctx:
    def __init__(self, boom=False, enough: int | None = None):
        self.reports, self.boom = [], boom
        self.enough, self.seen_enough, self.tried = enough, asyncio.Event(), asyncio.Event()

    async def report_progress(self, progress, total=None, message=None):
        self.tried.set()
        if self.boom:
            raise RuntimeError("transport closed")
        self.reports.append((progress, message))
        if self.enough is not None and len(self.reports) >= self.enough:
            self.seen_enough.set()


@pytest.fixture(autouse=True)
def _fast(monkeypatch):
    monkeypatch.setattr(server, "_HEARTBEAT_S", 0.02)


async def test_a_slow_call_reports_progress_and_returns_its_result():
    # The call is slow until its third report has arrived, so a loaded machine (one timer tick in a fixed 0.11 s,
    # 2026-12-08) stretches the call instead of thinning the reports; 30 s is a ceiling only, never waited out.
    ctx = _Ctx(enough=3)

    async def slow():
        await asyncio.wait_for(ctx.seen_enough.wait(), timeout=30)
        return "done"

    assert await server._heartbeat(ctx, slow(), "run_shell") == "done"
    assert len(ctx.reports) >= 3 and all("run_shell: still working" in m for _, m in ctx.reports)
    assert [p for p, _ in ctx.reports] == list(range(1, len(ctx.reports) + 1))  # monotonic, as the spec requires


async def test_a_fast_call_reports_nothing():
    async def fast():
        return 7

    ctx = _Ctx()
    assert await server._heartbeat(ctx, fast(), "x") == 7 and ctx.reports == []


async def test_errors_pass_through_and_a_failing_progress_send_is_ignored():
    ctx = _Ctx(boom=True)

    async def fails():
        # fails only once a progress send has failed (a fixed sleep could end before a loaded machine's first tick)
        await asyncio.wait_for(ctx.tried.wait(), timeout=30)
        raise ValueError("bad partition")

    with pytest.raises(ValueError, match="bad partition"):
        await server._heartbeat(ctx, fails(), "x")


async def test_cancelling_the_call_cancels_the_work():
    started, cancelled = asyncio.Event(), asyncio.Event()

    async def work():
        started.set()
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    call = asyncio.ensure_future(server._heartbeat(_Ctx(), work(), "x"))
    await started.wait()
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    assert cancelled.is_set()


async def test_run_shell_goes_through_the_heartbeat(monkeypatch):
    seen = []

    async def fake_heartbeat(ctx, work, label, state=None):
        seen.append(label)
        return await work

    async def fake_run_shell(app, command, session_id, shape, *, agent_call=False, confirm_spend=False, agent=None,
                             sync_wait=None):
        assert agent_call and sync_wait is None  # the tool's own call: a client cancel keeps its command tracked
        return server.ShellOutcome(phase="complete", block_state="warm", exit_code=0, stdout=command)

    class _Req:
        lifespan_context = Core(_unbound_app())

    class _C:
        request_context = _Req()

    monkeypatch.setattr(server, "_heartbeat", fake_heartbeat)
    monkeypatch.setattr("hpc_bridge.commands._run_shell", fake_run_shell)
    out = await server.run_shell("hostname", _C())
    assert out.stdout == "hostname" and seen == ["run_shell"]


# ---- progress that says what the call is doing -------------------------------------------------------------------


async def test_a_heartbeat_says_what_the_call_knows_it_is_doing():
    ctx = _Ctx(enough=2)
    told = []

    async def slow():
        await asyncio.wait_for(ctx.seen_enough.wait(), timeout=30)
        return "done"

    def state(elapsed):
        told.append(elapsed)
        return "allocating nodes on 'debug' — 3 min"

    assert await server._heartbeat(ctx, slow(), "ensure_endpoint_up", state=state) == "done"
    assert all(m == "ensure_endpoint_up: allocating nodes on 'debug' — 3 min" for _, m in ctx.reports), ctx.reports
    assert told == sorted(told) and told[0] > 0   # given the call's seconds so far


@pytest.mark.parametrize("state", [lambda t: None, lambda t: "", lambda t: 1 / 0])
async def test_a_state_with_nothing_to_say_or_that_fails_is_the_plain_words(state):
    ctx = _Ctx(enough=1)

    async def slow():
        await asyncio.wait_for(ctx.seen_enough.wait(), timeout=30)
        return "done"

    assert await server._heartbeat(ctx, slow(), "x", state=state) == "done"   # never fails the call
    assert ctx.reports and all(m.startswith("x: still working (") for _, m in ctx.reports)


def _warm(shape="compute"):

    app = _warm_app("ok")
    app.state.endpoint_id = "eid"
    return app, server._shape_runtime(app, shape)


def test_block_words_say_where_a_block_stands():
    app, rt = _warm()
    rt.block.warm_confirmed_at = None
    rt.user_endpoint_config["partition"] = "debug"
    rt.block.cold_since = time.monotonic() - 185
    assert server._block_words(app, "compute", 200.0) == "allocating nodes on 'debug' — 3 min"
    rt.block.cold_since = None   # confirmed, its first poll not answered yet
    assert server._block_words(app, "compute", 20.0) == "starting the compute block — 20 s"
    rt.block.warm_confirmed_at = time.monotonic()   # up: nothing better than the plain words
    assert server._block_words(app, "compute", 20.0) is None


def test_block_words_name_the_login_node_the_endpoint_set_up_and_a_browser_sign_in():
    app, rt = _warm("login")
    rt.block.warm_confirmed_at = None
    assert server._block_words(app, "login", 30.0) == "bringing up the login node — 30 s"
    app.state.endpoint_id = None   # the first bring-up, over SSH
    assert server._block_words(app, "login", 30.0) == "setting up the endpoint — 30 s"
    app.login_flow = SimpleNamespace(status=lambda: "waiting")
    assert server._block_words(app, "login", 30.0) == "waiting for the Globus sign-in in the browser — 30 s"


def test_a_second_connects_words_are_never_the_first_facilitys():
    session, bound = _facilities("anvil", "delta")
    bound["anvil"].state.endpoint_id = None
    app = session.call().app.on(bound["anvil"])                          # where the session is as the connect starts
    assert server._connect_words(app, 30.0) is None                      # not yet binding: "still working"
    app.call.bound = bound["delta"]                                      # its own, from here on
    _shape_runtime(app.on(bound["delta"]), "login").block.warm_confirmed_at = None
    assert server._connect_words(app, 30.0) == "bringing up the login node — 30 s"
    first = _unbound_app().for_call()
    assert server._connect_words(first, 30.0) == "setting up the endpoint — 30 s"
    first.login_flow = SimpleNamespace(status=lambda: "waiting")
    assert server._connect_words(first, 30.0) == "waiting for the Globus sign-in in the browser — 30 s"


def test_a_facility_endpoint_has_no_login_node_to_name(monkeypatch):
    app, _rt = _warm()
    monkeypatch.setattr(app.facility, "supported_shapes", ("compute",), raising=False)   # a facility endpoint
    assert server._block_words(app, "login", 30.0) is None


def test_command_words_say_a_command_runs_once_the_block_is_up():
    app, rt = _warm()
    rt.block.warm_confirmed_at = time.monotonic()
    assert server._command_words(app, "compute", 45.0) is None   # nothing out: the plain words
    rt.inflight = 1
    assert server._command_words(app, "compute", 45.0) == "command running — 45 s"
    rt.block.warm_confirmed_at, rt.block.cold_since = None, time.monotonic() - 70
    assert server._command_words(app, "compute", 80.0).startswith("allocating nodes")


def test_a_call_that_does_one_thing_says_it():
    assert server._doing("releasing the block")(75.0) == "releasing the block — 1 min"


def test_the_skill_frontmatter_is_strict_yaml():
    # Pi parses SKILL.md frontmatter strictly and SILENTLY drops a skill whose YAML fails (an unquoted description
    # holding "bootstrap: stand up" did); Codex and Hermes only tolerated it. Agent Skills caps description at 1024.
    from pathlib import Path

    import yaml

    text = (Path(server.__file__).resolve().parents[2] / "skills" / "driving-hpc" / "SKILL.md").read_text()
    assert text.startswith("---\n")
    meta = yaml.safe_load(text.split("---")[1])
    assert meta["name"] == "driving-hpc" and 0 < len(meta["description"]) <= 1024


async def test_the_journal_records_each_call_and_redacts_codes(tmp_path, monkeypatch):
    import json

    journal = tmp_path / "journal.jsonl"
    monkeypatch.setenv("HPC_BRIDGE_JOURNAL", str(journal))

    async def no_facilities(query=""):
        return []

    monkeypatch.setattr("hpc_bridge.core._list_facilities", no_facilities)
    await server.mcp.call_tool("list_facilities", {"query": "delta"})
    with pytest.raises(Exception):  # noqa: B017 - no request context here; the point is what was recorded
        await server.mcp.call_tool("complete_preauth", {"code": "123456"})
    rows = [json.loads(line) for line in journal.read_text().splitlines()]
    assert [r["tool"] for r in rows] == ["list_facilities", "complete_preauth"]
    assert rows[0]["args"] == {"query": "delta"} and rows[0]["result"] == [] and rows[0]["ms"] >= 0
    assert rows[1]["args"] == {"code": "<redacted>"} and "error" in rows[1] and "123456" not in journal.read_text()
    assert oct(journal.stat().st_mode & 0o777) == "0o600"
    assert rows[0]["seq"] < rows[1]["seq"]  # start order, whatever order the calls end in


async def test_no_journal_unless_asked(tmp_path, monkeypatch):
    monkeypatch.delenv("HPC_BRIDGE_JOURNAL", raising=False)

    async def no_facilities(query=""):
        return []

    monkeypatch.setattr("hpc_bridge.core._list_facilities", no_facilities)
    assert await server.mcp.call_tool("list_facilities", {}) is not None
    assert list(tmp_path.iterdir()) == []


async def test_a_command_on_a_swarms_node_is_never_said_to_wait_for_the_sessions_block(monkeypatch):
    """That block is another matter, and the coordinator's own where a worker calls."""
    async def nothing(*_a):
        return None

    async def says(_ctx, work, _label, state=None):
        await work
        return state

    monkeypatch.setattr(server, "_call", lambda *_: SimpleNamespace(run_shell=nothing, app=None))
    monkeypatch.setattr(server, "_heartbeat", says)
    for node in ("hnd-000000000000", ""):   # (an empty one is no node's, and no block's either)
        assert await server.run_shell_reach("id", None, node=node) is None
    assert await server.run_shell_reach("id", None) is not None
