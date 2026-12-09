"""Run 9 (optional): drive `agy acp` like an editor would, with N sessions that each bring their own stdio probe.

    HOME=$AGPROBE_HOME python acp_drive.py --ws "$AGPROBE_WS" [--sessions 2] [--process-per-session] [--delay 12]

ACP v1 over stdio, newline-delimited JSON-RPC (https://antigravity.google/docs/ide/extensions/acp). Each session's
`mcpServers` launches the probe with PROBE_SERVER_KEY=acp and PROBE_START_DELAY=--delay (a slow start, against the
reported 10 s session-server preload limit). Permission requests are answered here: allow if the request mentions
the probe, reject anything else. Run it from your own terminal, never from inside an agent's shell.
"""
from __future__ import annotations

import argparse
import itertools
import json
import queue
import subprocess
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "plugin" / "scripts"))
import probelog

PY = str(Path(__file__).resolve().parents[2] / ".venv" / "bin" / "python")   # the repo's venv
PROBE = str(Path(__file__).resolve().parent / "plugin" / "scripts" / "probe.py")


class Acp:
    def __init__(self, cmd: list[str], cwd: str):
        self.p = subprocess.Popen(cmd, cwd=cwd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)
        self.ids = itertools.count(1)
        self.inbox: queue.Queue = queue.Queue()
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self) -> None:
        for line in self.p.stdout:
            if line.strip():
                self.inbox.put(json.loads(line))
        self.inbox.put(None)

    def _send(self, msg: dict) -> None:
        self.p.stdin.write(json.dumps({"jsonrpc": "2.0", **msg}) + "\n")
        self.p.stdin.flush()

    def request(self, method: str, params: dict, timeout: float = 600) -> dict:
        rid = next(self.ids)
        self._send({"id": rid, "method": method, "params": params})
        end = time.monotonic() + timeout
        while True:
            msg = self.inbox.get(timeout=max(0.1, end - time.monotonic()))
            if msg is None:
                raise RuntimeError("agy acp closed its stdout")
            if msg.get("id") == rid and "method" not in msg:
                if "error" in msg:
                    raise RuntimeError(f"{method}: {msg['error']}")
                return msg["result"]
            self._incoming(msg)

    def _incoming(self, msg: dict) -> None:
        method, params = msg.get("method"), msg.get("params") or {}
        if method == "session/update":
            upd = params.get("update", {})
            kind = upd.get("sessionUpdate")
            text = (upd.get("content") or {}).get("text") if isinstance(upd.get("content"), dict) else None
            print(f"  [{params.get('sessionId', '')[:8]}] {kind} {text or upd.get('title') or ''}"[:160])
        elif method == "session/request_permission":
            probe = "probe" in json.dumps(params).lower()
            want = ("allow_once", "allow_always") if probe else ("reject_once", "reject_always")
            opt = next((o for o in params.get("options", []) if o.get("kind") in want), None)
            print(f"  permission {'ALLOW' if probe else 'REJECT'}: {json.dumps(params.get('toolCall'))[:120]}")
            outcome = {"outcome": "selected", "optionId": opt["optionId"]} if opt else {"outcome": "cancelled"}
            self._send({"id": msg["id"], "result": {"outcome": outcome}})
        elif "id" in msg and method:
            self._send({"id": msg["id"], "error": {"code": -32601, "message": f"{method} not supported by acp_drive"}})


def main(argv: list[str]) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ws", required=True, help="the throwaway workspace (newhome.sh's AGPROBE_WS)")
    ap.add_argument("--sessions", type=int, default=2)
    ap.add_argument("--process-per-session", action="store_true")
    ap.add_argument("--delay", type=float, default=0.0, help="PROBE_START_DELAY for each session's probe")
    ap.add_argument("--agy", default="agy")
    a = ap.parse_args(argv)
    cmd = [a.agy, "acp", *(["--process-per-session"] if a.process_per_session else [])]
    probelog.log("mark", server="acp_drive", note=f"start {' '.join(cmd)} sessions={a.sessions} delay={a.delay}")
    acp = Acp(cmd, a.ws)
    init = acp.request("initialize", {"protocolVersion": 1, "clientCapabilities": {
        "fs": {"readTextFile": False, "writeTextFile": False}, "terminal": False}})
    print("initialize:", json.dumps(init)[:300])
    env = [{"name": "PROBE_SERVER_KEY", "value": "acp"}, {"name": "PROBE_START_DELAY", "value": str(a.delay)}]
    sessions = []
    for i in range(1, a.sessions + 1):
        t0 = time.monotonic()
        sid = acp.request("session/new", {"cwd": a.ws, "mcpServers": [
            {"name": "acpprobe", "command": PY, "args": [PROBE], "env": env}]})["sessionId"]
        took = round(time.monotonic() - t0, 2)
        probelog.log("mark", server="acp_drive", note=f"session acp-s{i} {sid} created in {took}s")
        print(f"session acp-s{i}: {sid} ({took}s)")
        sessions.append((f"acp-s{i}", sid))
    for name, sid in sessions:
        res = acp.request("session/prompt", {"sessionId": sid, "prompt": [{"type": "text", "text":
              f"Call the acpprobe MCP server's whoami tool with agent_name='{name}'. Reply with one line: its pid."}]})
        probelog.log("mark", server="acp_drive", note=f"session {name} prompt done: {res.get('stopReason')}")
    acp.p.stdin.close()  # the editor goes away: what reaches the probes?
    try:
        rc = acp.p.wait(15)
    except subprocess.TimeoutExpired:
        acp.p.terminate()
        rc = acp.p.wait(15)
    probelog.log("mark", server="acp_drive", note=f"agy acp exited rc={rc} after stdin close")
    print(f"agy acp exited rc={rc}; now: analyze.py ps, then analyze.py report --run <label>")


if __name__ == "__main__":
    main(sys.argv[1:])
