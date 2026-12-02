"""Hermetic tests for the Antigravity probe: the server over stdio and HTTP, its exit handlers, the hook, analyze.py.

No Antigravity here: the MCP client is the one in the same `mcp` SDK. Every process logs to a tmp PROBE_LOG.
"""
from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import anyio
import pytest
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from mcp.client.streamable_http import streamable_http_client

HERE = Path(__file__).resolve().parent
PLUGIN = HERE / "plugin"
PROBE = PLUGIN / "scripts" / "probe.py"
PY = sys.executable
ROOT_KEY = "antigravity.google/root_conversation_id"
CFG = {"a": [1, 2], "b": {"c": 1}}


@pytest.fixture
def log(tmp_path: Path) -> Path:
    return tmp_path / "agprobe" / "probe.jsonl"


def _env(log: Path, **extra: str) -> dict[str, str]:
    return {"PATH": os.environ["PATH"], "HOME": os.environ.get("HOME", ""), "PROBE_LOG": str(log), **extra}


def events(log: Path, ev: str | None = None) -> list[dict]:
    if not log.exists():
        return []
    out = [json.loads(line) for line in log.read_text().splitlines()]
    return [e for e in out if ev is None or e["ev"] == ev]


def wait_for(pred, timeout: float = 15.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        got = pred()
        if got:
            return got
        time.sleep(0.05)
    raise AssertionError("timed out waiting")


def test_stdio_every_tool_meta_and_stdin_eof(log: Path):
    params = StdioServerParameters(command=PY, args=[str(PROBE)],
                                   env=_env(log, PROBE_RUN="t1", PROBE_SERVER_KEY="probe", ANTIGRAVITY_X="1"))
    meta = {ROOT_KEY: "root-123", "other": {"k": [1]}}

    async def go() -> dict:
        async with stdio_client(params) as (r, w), ClientSession(r, w) as s:
            await s.initialize()
            names = [t.name for t in (await s.list_tools()).tools]
            out = {"names": names}
            out["whoami"] = await s.call_tool("whoami", {"agent_name": "w1", "agent_tag": "conv-1"}, meta=meta)
            out["nested"] = await s.call_tool("nested", {"cfg": CFG}, meta=meta)
            out["nested_str"] = await s.call_tool("nested", {"cfg": json.dumps(CFG)})  # the lazy-path corruption
            out["sleep"] = await s.call_tool("sleep", {"seconds": 0.1}, meta=meta)
            out["sleep_bg"] = await s.call_tool("sleep_bg", {"seconds": 0}, meta=meta)
            out["envelope"] = await s.call_tool("open_envelope", {"n": 3}, meta=meta)
            out["bogus"] = await s.call_tool("bogus", {})
            return out

    out = anyio.run(go)
    assert out["names"] == ["whoami", "nested", "sleep", "sleep_bg", "open_envelope"]
    who = out["whoami"].structuredContent
    assert who["agent_name"] == "w1" and who["agent_tag"] == "conv-1" and who["root_conversation_id"] == "root-123"
    assert out["nested"].structuredContent["exact"] is True
    ns = out["nested_str"].structuredContent
    assert (ns["type"], ns["exact"], ns["parsed_exact"]) == ("str", False, True)
    assert out["sleep"].structuredContent["slept"] == 0.1 and out["envelope"].structuredContent["opened"] == 3
    assert out["bogus"].isError

    # stdin closed by the client: the probe records the EOF and exits on its own
    wait_for(lambda: events(log, "atexit"))
    evs = events(log)
    start = events(log, "start")[0]
    assert start["ppid"] == os.getpid() and start["mode"] == "stdio" and start["argv"] == [str(PROBE)]
    assert start["env"]["ANTIGRAVITY_X"] == "1" and start["env"]["PROBE_SERVER_KEY"] == "probe"
    assert all(e["run"] == "t1" and e["pid"] == start["pid"] for e in evs)
    calls = events(log, "call")
    assert [c["tool"] for c in calls] == ["whoami", "nested", "nested", "sleep", "sleep_bg", "open_envelope", "bogus"]
    assert calls[0]["meta"][ROOT_KEY] == "root-123" and calls[0]["meta"]["other"] == {"k": [1]}
    assert calls[2]["meta"] is None and calls[2]["nested"]["type"] == "str"
    assert calls[0]["args"] == {"agent_name": "w1", "agent_tag": "conv-1"}
    assert calls[0]["client"]["name"]  # clientInfo from initialize
    rx = events(log, "rx")
    assert rx[0]["method"] == "initialize" and "clientInfo" in rx[0]["params"]
    assert any(e["method"] == "tools/call" and e["params"]["_meta"][ROOT_KEY] == "root-123" for e in rx)
    assert [e["ev"] for e in evs if e["ev"].startswith("sleep_")] == ["sleep_start", "sleep_done"] * 2
    tail = [(e["ev"], e.get("reason")) for e in evs if e["ev"] in ("transport_eof", "session_close", "exit", "atexit")]
    assert tail == [("transport_eof", None), ("session_close", None), ("exit", "stdin_eof"), ("atexit", None)]


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGHUP, signal.SIGINT])
def test_signal_is_logged_then_exits(log: Path, sig: signal.Signals):
    p = subprocess.Popen([PY, str(PROBE)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, env=_env(log))
    try:
        wait_for(lambda: events(log, "start"))
        p.send_signal(sig)
        assert p.wait(10) == 128 + sig
    finally:
        p.kill()
    assert [(e["ev"], e.get("sig") or e.get("reason")) for e in events(log) if e["ev"] in ("signal", "exit")] == [
        ("signal", sig.name), ("exit", f"signal:{sig.name}")]


def test_linger_mode_keeps_running_until_stdin_eof(log: Path):
    p = subprocess.Popen([PY, str(PROBE)], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                         env=_env(log, PROBE_ON_SIGNAL="linger"))
    try:
        wait_for(lambda: events(log, "start"))
        p.send_signal(signal.SIGTERM)
        wait_for(lambda: events(log, "signal"))
        assert p.poll() is None  # still alive: a host that escalates to SIGKILL would show as no exit record
        p.stdin.close()
        assert p.wait(10) == 0
    finally:
        p.kill()
    assert [e.get("reason") for e in events(log, "exit")] == ["stdin_eof"]


def test_http_mode_logs_session_id_header(log: Path):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    p = subprocess.Popen([PY, str(PROBE), "--http", str(port)], stdin=subprocess.DEVNULL,
                         stdout=subprocess.DEVNULL, env=_env(log, PROBE_SERVER_KEY="http"))
    try:
        wait_for(lambda: events(log, "http_listen"))

        async def go():
            async with streamable_http_client(f"http://127.0.0.1:{port}/mcp") as (r, w, sid), ClientSession(r, w) as s:
                await s.initialize()
                res = await s.call_tool("whoami", {"agent_name": "h1"}, meta={ROOT_KEY: "root-h"})
                return res.structuredContent, sid()

        who, sid = anyio.run(go)
        assert sid and who["root_conversation_id"] == "root-h"
        wait_for(lambda: [e for e in events(log, "http") if e["method"] == "DELETE"])  # this client says goodbye
    finally:
        p.send_signal(signal.SIGTERM)
        p.wait(10)
    call = events(log, "call")[0]
    assert call["mcp_session_id"] == sid and call["server"] == "http"
    http = events(log, "http")
    assert http[0]["method"] == "POST" and http[0]["mcp_session_id"] is None  # initialize: no session yet
    assert {e["mcp_session_id"] for e in http[1:]} == {sid}
    assert events(log, "signal")[0]["sig"] == "SIGTERM"


def run_hook(log: Path, payload: object) -> tuple[dict, dict]:
    """Run the hook the way Antigravity does (cwd = plugin root, JSON on stdin); return (reply, its log line)."""
    raw = payload if isinstance(payload, str) else json.dumps(payload)
    done = subprocess.run([PY, "./scripts/hook.py"], cwd=PLUGIN, input=raw, capture_output=True, text=True,
                          env=_env(log, PROBE_RUN="hooks"), timeout=30)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout), events(log, "hook")[-1]


def _pre(name: str, args: dict, conv: str = "conv-A", call_id: str = "toolu_1") -> dict:
    return {"hookEventName": "PreToolUse", "conversationId": conv, "stepIdx": 3,
            "toolCall": {"id": call_id, "name": name, "args": args}}


def test_hook_stamps_eager_probe_call(log: Path):
    reply, line = run_hook(log, _pre("mcp_agprobe_eager_whoami", {"agent_name": "w1"}))
    assert reply == {"decision": "allow", "overwrite": {"agent_tag": "conv-A", "hook_call_id": "toolu_1"}}
    assert line["conversation_id"] == "conv-A" and line["probe_call"] and line["payload"]["stepIdx"] == 3


def test_hook_stamps_lazy_call_inside_arguments(log: Path):
    args = {"ServerName": "agprobe_probe", "ToolName": "nested", "Arguments": {"cfg": CFG}}
    reply, line = run_hook(log, _pre("call_mcp_tool", args))
    assert reply["overwrite"] == {"Arguments": {"cfg": CFG, "agent_tag": "conv-A", "hook_call_id": "toolu_1"}}
    assert line["arguments_type"] == "dict"
    # Arguments that arrive as a JSON string stay a string, with the stamp inside
    reply, line = run_hook(log, _pre("call_mcp_tool", {**args, "Arguments": json.dumps({"cfg": CFG})}))
    assert json.loads(reply["overwrite"]["Arguments"]) == {"cfg": CFG, "agent_tag": "conv-A", "hook_call_id": "toolu_1"}
    assert line["arguments_type"] == "str"


def test_hook_leaves_other_tools_and_events_alone(log: Path):
    assert run_hook(log, _pre("run_command", {"CommandLine": "ls"}))[0] == {"decision": "allow"}
    other = {"ServerName": "github", "ToolName": "x", "Arguments": {}}
    assert run_hook(log, _pre("call_mcp_tool", other))[0] == {"decision": "allow"}
    reply, line = run_hook(log, {"hookEventName": "Stop", "conversationId": "conv-B", "fullyIdle": True})
    assert reply == {} and line["hook_event"] == "Stop" and line["conversation_id"] == "conv-B"
    reply, line = run_hook(log, "not json")  # fail open, on the record
    assert reply == {"decision": "allow"} and "error" in line


def test_analyze_joins_hook_stamps_to_calls(log: Path):
    stamp = run_hook(log, _pre("mcp_agprobe_eager_whoami", {"agent_name": "w1"}, conv="conv-W1"))[0]["overwrite"]
    params = StdioServerParameters(command=PY, args=[str(PROBE)], env=_env(log, PROBE_RUN="hooks"))

    async def go() -> None:
        async with stdio_client(params) as (r, w), ClientSession(r, w) as s:
            await s.initialize()
            await s.call_tool("whoami", {"agent_name": "w1", **stamp}, meta={ROOT_KEY: "root-1"})
            await s.call_tool("whoami", {"agent_name": "w2", "agent_tag": "made-up"}, meta={ROOT_KEY: "root-1"})
            await s.call_tool("nested", {"cfg": CFG})

    anyio.run(go)
    wait_for(lambda: events(log, "atexit"))
    done = subprocess.run([PY, str(HERE / "analyze.py"), "report", "--log", str(log)], capture_output=True, text=True,
                          env=_env(log), timeout=30)
    assert done.returncode == 0, done.stderr
    out = done.stdout
    assert "=== run hooks" in out and "U1 [probe] 1 pid(s), 1 connection(s) served 3 call(s)" in out
    assert "tag=conv-W1(hook)" in out and "tag=made-up(MODEL-SET?)" in out
    assert "'root-1': 2" in out and "'exact': True" in out and "stdin_eof" in out


FAKE_AGY = '''
import json, sys
def send(m): sys.stdout.write(json.dumps({"jsonrpc": "2.0", **m}) + "\\n"); sys.stdout.flush()
pending = None
for line in sys.stdin:
    m = json.loads(line)
    if m.get("method") == "initialize":
        send({"id": m["id"], "result": {"protocolVersion": 1, "argv": sys.argv[1:]}})
    elif m.get("method") == "session/new":
        assert m["params"]["mcpServers"][0]["name"] == "acpprobe"
        send({"id": m["id"], "result": {"sessionId": "sess-%d" % m["id"]}})
    elif m.get("method") == "session/prompt":
        pending = m["id"]
        send({"method": "session/update", "params": {"sessionId": "s", "update": {"sessionUpdate": "x"}}})
        send({"id": 900 + m["id"], "method": "session/request_permission", "params": {"toolCall": {"title": "acpprobe"},
              "options": [{"optionId": "no", "kind": "reject_once"}, {"optionId": "yes", "kind": "allow_once"}]}})
    elif m.get("id", 0) >= 900:
        assert m["result"]["outcome"] == {"outcome": "selected", "optionId": "yes"}, m
        send({"id": pending, "result": {"stopReason": "end_turn"}})
'''


def test_acp_drive_speaks_the_protocol_to_a_fake_agy(log: Path, tmp_path: Path):
    fake = tmp_path / "fake_agy.py"
    fake.write_text(FAKE_AGY)
    agy = tmp_path / "agy"
    agy.write_text(f"#!/bin/sh\nexec {PY} {fake} \"$@\"\n")
    agy.chmod(0o755)
    done = subprocess.run([PY, str(HERE / "acp_drive.py"), "--ws", str(tmp_path), "--agy", str(agy),
                           "--process-per-session"], capture_output=True, text=True, env=_env(log), timeout=60)
    assert done.returncode == 0, done.stderr
    assert "permission ALLOW" in done.stdout and '"argv": ["acp", "--process-per-session"]' in done.stdout
    notes = [e["note"] for e in events(log, "mark")]
    assert any("acp-s2 sess-" in n for n in notes) and any("prompt done: end_turn" in n for n in notes)
    assert notes[-1] == "agy acp exited rc=0 after stdin close"


def test_newhome_installs_the_plugin_into_a_throwaway_home(tmp_path: Path):
    env = {"PATH": os.environ["PATH"], "HOME": str(tmp_path / "realhome"), "TMPDIR": str(tmp_path)}
    done = subprocess.run(["sh", str(HERE / "newhome.sh"), "t"], capture_output=True, text=True, env=env, timeout=60)
    assert done.returncode == 0, done.stderr
    exports = dict(kv.split("=", 1) for kv in done.stdout.split()[1:])
    home, ws = Path(exports["AGPROBE_HOME"].strip("'")), Path(exports["AGPROBE_WS"].strip("'"))
    plugin = home / ".gemini" / "config" / "plugins" / "agprobe"
    assert json.loads((plugin / "plugin.json").read_text())["name"] == "agprobe"
    assert (plugin / "scripts" / "probe.py").exists() and (plugin / "agents" / "probe-worker.md").exists()
    assert (ws / "probe_workflow.py").exists() and (ws / ".git").is_dir()
    assert not (tmp_path / "realhome" / ".gemini").exists()


def test_plugin_files_match_the_documented_shapes():
    """The shapes from antigravity.google/docs (build-plugins, hooks, mcp): a regression guard, not a validator."""
    manifest = json.loads((PLUGIN / "plugin.json").read_text())
    assert manifest["name"] == "agprobe" and set(manifest) <= {"$schema", "name", "displayName", "version",
                                                                "description", "license"}
    servers = json.loads((PLUGIN / "mcp_config.json").read_text())["mcpServers"]
    for key, s in servers.items():
        assert s["args"] == ["${PLUGIN_ROOT}/scripts/probe.py"] and s["env"]["PROBE_SERVER_KEY"] == key
        assert len(f"mcp_agprobe_{key}_open_envelope") <= 64
    hooks = json.loads((PLUGIN / "hooks.json").read_text())["agprobe-stamp"]
    assert hooks["PreToolUse"][0]["matcher"] == "call_mcp_tool|mcp_.*"
    for event in ("SessionStart", "Stop"):  # flat handler arrays
        assert hooks[event][0]["command"].endswith(" ./scripts/hook.py")


def test_analyze_run_label_reaches_later_lines(log: Path):
    env = _env(log)
    subprocess.run([PY, str(HERE / "analyze.py"), "run", "run7"], env=env, check=True, capture_output=True)
    subprocess.run([PY, str(HERE / "analyze.py"), "mark", "quit", "agy"], env=env, check=True, capture_output=True)
    assert (log.parent / "current-run").read_text() == "run7\n"
    assert [(e["run"], e["note"]) for e in events(log, "mark")] == [("run7", "run run7 starts"), ("run7", "quit agy")]
