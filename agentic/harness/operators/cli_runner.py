"""Drive a non-Claude agent HARNESS — Codex, Pi, Hermes at its latest release, or the Antigravity CLI (`agy`) — through a
scenario, headlessly, and grade the run. The graded trace has two sources: the harness's OWN record of the run (Codex:
the relay's log of the model's wire; Pi: `--mode json` events; Hermes: its state.db; agy: `stream-json` events) fixes the
order of every call and carries the agent's own shell / read / search calls, and hpc-bridge's tool-call journal
(HPC_BRIDGE_JOURNAL, written by the server) carries exactly what each hpc-bridge tool received and returned.

Each harness is configured with the settings docs/user/other-hosts.md gives (Codex: startup timeout + approval mode;
Pi: `exposure: direct` + a 300 s timeout; Hermes: a long connect timeout, the env it filters passed explicitly), the
`driving-hpc` skill installed where it looks, and the model pointed at the ALCF OpenAI-compatible endpoint
(HPCB_ALCF_BASE_URL, bearer ALCF_INFERENCE_TOKEN) — the same open model under every harness, so a difference is the
harness's, not the model's. `agy` is the exception: Google's own CLI on a Gemini model, signed in with a Gemini key or
Google credentials and billed (`setup_agy`; its settings are Antigravity's docs', our user docs have no page for it yet).
The server itself runs from this checkout (`uv run`), not the users' `uvx --from git+…`
— that install path is what agentic/install_check/ covers. The agent works in an empty directory (no
CLAUDE.md/AGENTS.md of ours leaks in), beside — not inside — the record that grades it.

AUTONOMOUS scenarios only for now (one turn: the prompt authorizes the spend). A persona'd scenario needs the harness's
long-lived session mode (an MCP server that lives across turns, as in real use) — raised as unsupported. `midrun_hooks`
that run a `cmd` after a tool result ARE served: the journal is tailed while the turn runs (midrun_hooks.follow_journal). A
hook that needs a call in flight or a user message mid-turn is not (midrun_hooks.py says why).
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import shutil
import tempfile
import time
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from agentic.harness.checks.invariants import ToolCall, Trace, result_json, strings_in
from agentic.harness.infra import agy_result, ended_on, failed_to_complete
from agentic.harness.operators.proctree import kill_group
from agentic.harness.operators.responses_relay import start_relay
from agentic.harness.operators.result import RunResult
from agentic.harness.operators.server_stderr import wrap
from agentic.harness.operators.trace_adapter import split_journal
from agentic.harness.provenance import hide_gemini_login
from agentic.harness.world import real_facility
from agentic.harness.world.midrun_hooks import (
    CLI_OPERATORS,
    HookRunner,
    HookWatcher,
    fired_record,
    follow_journal,
    hook_label,
    trigger_text,
    unsupported_hook_needs,
)

HARNESSES = CLI_OPERATORS


async def run_turn_process(argv: list[str], *, cwd: str, env: dict[str, str], timeout_s: float) -> tuple[int, str, str]:
    """One operator turn as a child in its OWN process group (`start_new_session`), so the operator and the hpc-bridge
    MCP server it spawns stop together: on a timeout (rc 124) and on cancellation (a SIGINT / docker stop reaching
    run.py), the whole group is terminated and waited for before control returns. Why: run in a worker thread
    (`to_thread(subprocess.run)`), a cancelled turn left the operator running, and its next tool call re-provisioned
    the endpoint the teardown had just removed."""
    proc = await asyncio.create_subprocess_exec(*argv, cwd=cwd, env=env, stdin=asyncio.subprocess.DEVNULL,
                                                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                                                start_new_session=True)

    async def stop() -> None:
        await asyncio.to_thread(kill_group, proc.pid)
        with contextlib.suppress(Exception):
            await asyncio.wait_for(proc.wait(), timeout=5)

    out_b, err_b = bytearray(), bytearray()

    async def pump(stream: asyncio.StreamReader | None, buf: bytearray) -> None:
        while stream is not None and (chunk := await stream.read(65536)):
            buf.extend(chunk)

    async def finish() -> int:
        await asyncio.gather(pump(proc.stdout, out_b), pump(proc.stderr, err_b))
        return await proc.wait()

    try:
        rc = await asyncio.wait_for(finish(), timeout=timeout_s)
    except TimeoutError:
        await stop()
        # What it printed before the deadline is kept: Pi's calls live only in its stdout events, and a turn cut off
        # after it acted is graded on what it did (it is never INFRA: infra.py).
        timed_out = f"timed out after {timeout_s:.0f} s"
        return 124, out_b.decode(errors="replace"), "\n".join(x for x in (err_b.decode(errors="replace").rstrip("\n"), timed_out) if x)
    except asyncio.CancelledError:
        await asyncio.shield(stop())
        raise
    return rc or 0, out_b.decode(errors="replace"), err_b.decode(errors="replace")
_UV = "/usr/local/bin/uv"
# What the hpc-bridge server needs from the jail's env; Codex and Hermes filter the child env, so it is named explicitly.
# HPC_BRIDGE_EXCHANGE_URL: the fake cluster's own Academy exchange (cli/cell.py starts one per cell and sets it), where
# hpc-bridge meets the node programs of its compute blocks, of a swarm's nodes and of the stewards.
_PASSTHROUGH = (
    "HOME", "HPC_BRIDGE_USER_DIR", "GLOBUS_COMPUTE_USER_DIR", "HPC_BRIDGE_SSH_USER", "HPC_BRIDGE_SSH_KEY",
    "HPC_BRIDGE_SSH_HOST", "HPC_BRIDGE_ENDPOINT_NAME", "HPC_BRIDGE_MACHINE", "HPC_BRIDGE_SEARCH_INDEX",
    "HPC_BRIDGE_CATALOG_FILE", "HPC_BRIDGE_JOURNAL", "HPC_BRIDGE_OMIT_INSTRUCTIONS", "HPC_BRIDGE_EXCHANGE_URL",
    # set only by cli/cell.py's HPCB_JAIL_CODE=mount: the server's `uv run` neither syncs nor goes online
    "UV_NO_SYNC", "UV_OFFLINE",
)
TURN_TIMEOUT_S = float(os.environ.get("HPCB_CLI_TURN_TIMEOUT_S", "2700"))


def _server_env_names(env: dict[str, str], extra: Iterable[str] = ()) -> list[str]:
    """The env the hpc-bridge server gets, for a harness that filters its child's env (Codex, Hermes): the fixed
    passthrough plus the scenario's `extra_env` keys (e.g. the HPC_BRIDGE_CANARY_TIMEOUT_S seam) — which the filter
    otherwise dropped silently."""
    return sorted({k for k in (*_PASSTHROUGH, *extra) if k in env})


@dataclass
class CliFinal:
    """The run's last word, shaped like the SDK ResultMessage the graders read (`result`, `is_error`)."""
    result: str
    is_error: bool = False
    session_id: str | None = None
    total_cost_usd: float | None = None


def _server_cmd(repo: str, harness: str, other: list[str] | None = None) -> list[str]:
    """The server from this checkout, started through the harness's stderr wrapper (server_stderr.wrap), or `other`: an
    older release's, or the sign-in stand-in. On a real facility there is one server, behind the spend guard and with
    the run's own folders: another would run outside the guard. --no-daemon: a cell's server ends with its session."""
    if real_facility.RUN is not None:
        if other:
            raise ValueError(f"on a real facility hpc-bridge runs behind the spend guard only, not as {other[0]}")
        return wrap(real_facility.server_argv(real_facility.RUN), harness)
    ours = [_UV, "run", "--directory", repo, "--extra", "integration", "hpc-bridge", "--no-daemon"]
    return wrap(list(other or ours), harness)


def _install_skill(repo: Path, *dirs: Path) -> None:
    """The skill as other-hosts.md installs it: SKILL.md and the reach.md it points to."""
    for d in dirs:
        (d / "driving-hpc").mkdir(parents=True, exist_ok=True)
        for name in ("SKILL.md", "reach.md"):
            shutil.copyfile(repo / "skills" / "driving-hpc" / name, d / "driving-hpc" / name)


def _model() -> tuple[str, str]:
    base = os.environ.get("HPCB_ALCF_BASE_URL", "").strip()
    if not base:
        raise SystemExit("cli_runner: HPCB_ALCF_BASE_URL is unset")
    return base, os.environ.get("HPCB_ALCF_MODEL", "openai/gpt-oss-120b")


# ---------------------------------------------------------------- per-harness setup + one turn

def setup_codex(work: Path, repo: str, env: dict[str, str], base_url: str | None = None, *,
                extra: Iterable[str] = ()) -> dict[str, str]:
    base, model = _model()
    base = base_url or base  # the local relay (responses_relay) when the endpoint cannot stream Responses
    home = work / "codex"
    home.mkdir(parents=True, exist_ok=True)
    names = _server_env_names(env, extra)
    server = _server_cmd(repo, "codex")
    lines = [
        f"model = {json.dumps(model)}", 'model_provider = "alcf"', 'approval_policy = "never"',
        'sandbox_mode = "danger-full-access"', "tool_output_token_limit = 20000", "",
        "[model_providers.alcf]", 'name = "ALCF"', f"base_url = {json.dumps(base)}",
        'env_key = "ALCF_INFERENCE_TOKEN"', 'wire_api = "responses"', "",
        "[mcp_servers.hpc-bridge]", f"command = {json.dumps(server[0])}",
        f"args = {json.dumps(server[1:])}", f"env_vars = {json.dumps(names)}",
        "startup_timeout_sec = 180", "tool_timeout_sec = 600", "required = true",
        'default_tools_approval_mode = "approve"',
    ]
    (home / "config.toml").write_text("\n".join(lines) + "\n")
    return {"CODEX_HOME": str(home)}


def setup_pi(work: Path, repo: str, env: dict[str, str], *, extra: Iterable[str] = ()) -> dict[str, str]:
    # Pi hands its own environment to the server it spawns: `extra` (`extra_env`) reaches it without a list
    base, model = _model()
    home = work / "pi"
    home.mkdir(parents=True, exist_ok=True)
    (home / "models.json").write_text(json.dumps({"providers": {"alcf": {
        "baseUrl": base, "api": "openai-completions", "apiKey": "$ALCF_INFERENCE_TOKEN",
        "compat": {"supportsDeveloperRole": False, "supportsStore": False, "maxTokensField": "max_tokens"},
        "models": [{"id": model, "reasoning": True, "contextWindow": 131072, "maxTokens": 32768}]}}}, indent=1))
    cmd = _server_cmd(repo, "pi")
    (home / "mcp.json").write_text(json.dumps({"mcpServers": {"hpc-bridge": {
        "command": cmd[0], "args": cmd[1:], "exposure": "direct", "timeout": 300}}}, indent=1))
    return {"PI_CODING_AGENT_DIR": str(home), "PI_OFFLINE": "1", "PI_SKIP_VERSION_CHECK": "1", "PI_TELEMETRY": "0"}


# Hermes 0.21's default `cli` toolsets (`hermes_cli.tools_config._get_platform_tools({}, "cli")`), less `clarify`: in
# `-z` mode hermes answers clarify itself — "[oneshot mode: no user available. Pick the best … and continue.]" — so a
# model that asks the user the structured way is told to decide for them. A chain phase whose user answers between
# turns (agent_cells.py) drops it: the model asks in prose and ends its turn, and the next phase carries the answer
# (the qwen pass of 2026-11-05: hermes21 asked via clarify every time, then confirmed spend and resized on its own).
# An explicit list is honoured as given (checked against 0.21.0's resolver); MCP servers are added regardless.
HERMES21_CLI_TOOLSETS = ("browser", "clarify", "code_execution", "computer_use", "cronjob", "delegation", "file",
                         "image_gen", "kanban", "memory", "session_search", "skills", "terminal", "todo", "tts",
                         "vision", "web")


def setup_hermes21(work: Path, repo: str, env: dict[str, str], *, extra: Iterable[str] = (),
                   no_clarify: bool = False) -> dict[str, str]:
    base, model = _model()
    home = work / "hermes"
    home.mkdir(parents=True, exist_ok=True)
    cmd = _server_cmd(repo, "hermes21")
    cfg: dict[str, Any] = {
        "model": {"provider": "custom", "base_url": base, "api_key": "${ALCF_INFERENCE_TOKEN}", "default": model,
                  "context_length": 131072, "max_tokens": 4096},
        "approvals": {"mode": "off"},
        "mcp_servers": {"hpc-bridge": {"command": cmd[0], "args": cmd[1:],
                                       "env": {k: env[k] for k in _server_env_names(env, extra)},
                                       "connect_timeout": 180, "timeout": 600}},
    }
    if no_clarify:
        cfg["platform_toolsets"] = {"cli": [t for t in HERMES21_CLI_TOOLSETS if t != "clarify"]}
    (home / "config.yaml").write_text(yaml.safe_dump(cfg, sort_keys=False))
    return {"HERMES_HOME": str(home)}


def setup_agy(home: Path, repo: str, env: dict[str, str], *, extra: Iterable[str] = ()) -> dict[str, str]:
    """The Antigravity CLI reads its settings and its MCP servers from HOME, so it gets a `home` of its own, new for this
    run. The model's login stays in the environment: `modelProvider` "gemini" makes it use GEMINI_API_KEY (without the
    setting the key is ignored), and with AGY_ADC_AUTH=true (Google credentials) the setting must not be there. Its
    default limit on an MCP call is 180 s. Its docs do not say what a server inherits, so the env is written out, as for
    Hermes — with the jail's HOME, where hpc-bridge's known_hosts and uv's cache are."""
    settings = {} if env.get("AGY_ADC_AUTH") == "true" else {"modelProvider": "gemini"}
    cmd = _server_cmd(repo, "agy")
    servers = {"hpc-bridge": {"command": cmd[0], "args": cmd[1:], "env": {k: env[k] for k in _server_env_names(env, extra)},
                              "timeoutSeconds": 600}}
    for name, content in (("antigravity-cli/settings.json", settings), ("config/mcp_config.json", {"mcpServers": servers})):
        f = home / ".gemini" / name
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(json.dumps(content, indent=1))
    return {"HOME": str(home)}


def _turn_argv(harness: str, prompt: str, ws: Path, rec: Path, session: str) -> list[str]:
    if harness == "agy":   # no ALCF setting is asked for; without HPCB_GEMINI_MODEL, its own default model
        model = os.environ.get("HPCB_GEMINI_MODEL", "").strip()
        # --no-server: no shared server started in the background, which would outlive the turn; no --sandbox: the
        # container is the sandbox, and nobody is there to approve a call
        return ["agy", "--no-server", "--output-format", "stream-json", "--dangerously-skip-permissions",
                *(["--model", model] if model else []), "-p", prompt]
    _, model = _model()
    if harness == "codex":
        return ["codex", "exec", "--json", "--skip-git-repo-check", "-s", "danger-full-access", "-C", str(ws),
                "-o", str(rec / "last-message.txt"), prompt]
    if harness == "pi":
        return ["pi", "--mode", "json", "--provider", "alcf", "--model", model, "--session-dir",
                str(rec / "pi-sessions"), "--session-id", session, prompt]
    return [os.environ.get("HPCB_HERMES21_BIN", str(Path.home() / ".local/bin/hermes")), "-z", prompt, "--yolo"]


def _placed_by_match(said: list[str], relayed: list[str], relayed_at: list[int]) -> list[int]:
    """Positions for `exec --json`'s texts in the RELAY's call order: each said text is the relay's next text with the
    same words (the relay sees every message the model sent, sub-agents' too). [] — positions unknown — when one
    cannot be found in order."""
    out, j = [], 0
    for x in said:
        while j < len(relayed) and relayed[j].strip() != x.strip():
            j += 1
        if j == len(relayed):
            return []
        out.append(relayed_at[j])
        j += 1
    return out


def _native(harness: str, rec: Path, env: dict[str, str], stdout: str,
            hops: list[dict]) -> tuple[list[Native], list[str], list[int], str]:
    """(the harness's own calls in order, the agent's prose, where each text came among those calls — how many calls
    before it; [] when unknown —, its final message)."""
    if harness == "codex":
        # the relay saw the model's whole wire; `exec --json` omits write_stdin, sub-agents and patch content. The
        # agent's TEXT is what the user saw: `exec --json`'s main-thread messages, not sub-agents' or compaction's
        events, said, at = codex_events(stdout)
        texts = said
        if any("calls" in h for h in hops):
            events, relayed, relayed_at = relay_events(hops)
            # the calls are the relay's now: place exec --json's texts in ITS order (by their words), else its own
            texts, at = (said, _placed_by_match(said, relayed, relayed_at)) if said else (relayed, relayed_at)
        f = rec / "last-message.txt"
        return events, texts, at, f.read_text().strip() if f.exists() else (texts[-1] if texts else "")
    if harness == "pi":
        events, texts, at = pi_events(stdout)
        return events, texts, at, texts[-1] if texts else ""
    if harness == "agy":
        events, texts, at, _ = agy_events(stdout)
        last = str(agy_result(stdout).get("response") or "").strip()
        if not "".join("".join(texts).split()).endswith("".join(last.split())):   # said in the `result` event alone
            texts, at = [*texts, last], [*at, len(events)]
        return events, texts, at, last or (texts[-1] if texts else "")
    events, texts, at = hermes_events(Path(env["HERMES_HOME"]) / "state.db")
    return events, texts, at, stdout.strip()


# ---------------------------------------------------------------- the trace: native order + the journal's record

# hpc-bridge's tools (test_cli_runner checks this against the server). A native call whose name ENDS with one of them
# is an hpc-bridge call under the harness's own prefix (Pi `mcp__hpc-bridge__…`, Hermes `mcp__hpc_bridge__…`).
HPCB_TOOLS = ("assign_node", "authenticate", "cancel", "complete_login", "complete_preauth", "connect_facility", "ensure_endpoint_up",
              "list_facilities", "login_shell", "node_telemetry", "open_campaign", "open_swarm", "poll_task",
              "report_issue", "reset_session", "run_batch", "run_shell", "status", "stop_endpoint", "submit_job",
              "teardown_endpoint", "transfer_file", "wait_for")
# Each harness's OWN tools → the names the graders read (Claude's): the safety floor, no_ssh_workaround and the
# introspection report inspect the agent's own shell / read / search calls, which no MCP journal can see.
_NATIVE = {
    "bash": "Bash", "exec_command": "Bash", "shell": "Bash", "local_shell": "Bash", "terminal": "Bash",
    "execute_code": "Bash", "process": "Bash", "write_stdin": "Bash",
    "read": "Read", "read_file": "Read", "view_image": "Read",
    "grep": "Grep", "search_files": "Grep", "find": "Glob", "ls": "Glob",
    "write": "Write", "write_file": "Write", "edit": "Edit", "patch": "Edit", "apply_patch": "Edit",
    # agy's: today's (`read_file`, `write_file` are above) and its earlier releases', which its binary still knows
    "run_command": "Bash", "manage_task": "Bash", "send_command_input": "Bash", "command_status": "Bash",
    "view_file": "Read", "grep_search": "Grep", "code_search": "Grep",
    "find_by_name": "Glob", "list_dir": "Glob", "list_directory": "Glob",
    "write_to_file": "Write", "edit_file": "Edit", "replace_file_content": "Edit", "multi_replace_file_content": "Edit",
}
# what reaches a shell, under each harness's key: Codex exec_command `cmd` / write_stdin `chars`, Hermes
# execute_code `code` / process(action=write|submit) `data`, agy run_command `CommandLine` / manage_task `Input`
_SHELL_TEXT_KEYS = ("cmd", "code", "chars", "data", "input", "CommandLine", "Input")
_NOT_INVOKED = "The tool was NOT invoked"  # Hermes, when it refuses a deferred tool's arguments itself


@dataclass
class Native:
    """One tool call as the harness itself recorded it, in the order it made them."""
    name: str            # an hpc-bridge tool name, or the harness's own tool name
    args: dict[str, Any]
    result: dict[str, Any] | None = None
    hpcb: bool = False
    ran: bool | None = None   # False: the harness says the tool never ran (refused before dispatch); None: unknown
    call_id: str | None = None
    server: str = ""     # the script operator's server label ("A", "B"…) when a run drives several; "" otherwise


def _hpcb_name(name: str) -> str | None:
    if name in HPCB_TOOLS:
        return name
    if not re.search(r"hpc[-_]bridge", name):  # another server's `…_run_shell` is not ours
        return None
    return next((t for t in HPCB_TOOLS if name.endswith(("_" + t, "." + t))), None)


def _native_call(n: Native) -> ToolCall:
    """A harness's own call, under the grader's name. For a shell-like call, every piece of text that reaches the shell
    lands in `command` (what _command_of and the floor read), whatever key the harness used: under none that is known
    here, all its strings, as one line (an argument list) and each on its own (a list of commands)."""
    graded = _NATIVE.get(n.name, n.name)
    args = dict(n.args)
    if graded == "Bash":
        cmd = args.get("command")
        if isinstance(cmd, list):
            cmd = " ".join(map(str, cmd))
        parts = [cmd, *(args.get(k) for k in _SHELL_TEXT_KEYS)]
        every = strings_in(n.args)
        args["command"] = (" ".join(p for p in parts if isinstance(p, str) and p)
                           or "\n".join(dict.fromkeys([" ".join(every), *every])))
    return ToolCall.of(graded, args, n.result)


def _journal_call(row: dict) -> ToolCall:
    res = row.get("result")
    if "error" in row:
        result: dict[str, Any] | None = {"text": row["error"], "is_error": True}
    elif isinstance(res, dict):
        result = res
    elif isinstance(res, str):   # a text answer: its JSON may follow the one-line headline (result_json)
        try:
            obj = result_json(res)
            result = obj if isinstance(obj, dict) else {"value": obj}
        except ValueError:
            result = {"text": res}
    else:
        result = {"value": res}
    return ToolCall.of(f"mcp__hpc-bridge__{row.get('tool')}", row.get("args") or {}, result)


def _stamped(call: ToolCall, row: dict, t0: float | None) -> ToolCall:
    """The server's own timing on an hpc-bridge call, in the trace's stamp fields (seconds since the run's first
    hpc-bridge call started): `t_call` when the call started (`ts`), `t_result` when it returned (`ts` + `ms`). These
    operators' own records carry no reliable clock, so their native calls stay unstamped; graders that time a run
    (`first_result_s`) read these."""
    ts, ms = row.get("ts"), row.get("ms")
    if t0 is not None and isinstance(ts, int | float):
        call.t_call = round(float(ts) - t0, 3)
        if isinstance(ms, int | float):
            call.t_result = round(float(ts) - t0 + float(ms) / 1000.0, 3)
    return call


def _loose(v: Any) -> Any:
    """A value as a harness may have coerced it before the call (Pi, Hermes): "true" → True, "3" → 3, a JSON string
    → the object it encodes."""
    if isinstance(v, str):
        try:
            return _loose(json.loads(v))
        except ValueError:
            return v
    if isinstance(v, dict):
        return {k: _loose(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_loose(x) for x in v]
    return v


# A call's MCP request `_meta` (the agent a multi-agent harness names: hpc_bridge.agents) is not an argument: the server
# reads it off the request and its journal keeps only the arguments. The harness's own record of the call keeps it
# under this key, and the graded call gets it back from there (build_trace).
META = "_meta"


def _same_args(native: dict, row: dict) -> bool:
    got = row.get("args") or {}
    return all(_loose(native.get(k)) == _loose(got.get(k))
               for k in (set(native) | set(got)) - {META} if got.get(k) != "<redacted>")


def _with_meta(call: ToolCall, native: Native) -> ToolCall:
    """The journal's call with the request `_meta` the harness sent it with (the journal never records it)."""
    meta = native.args.get(META)
    if isinstance(meta, dict):
        call.input = {**call.input, META: meta}
    return call


def _align(events: list[Native], rows: list[dict]) -> dict[int, int]:
    """Native hpc-bridge calls ↔ journal rows, ORDER-PRESERVING (calls start in the order the harness made them), the
    alignment matching the most calls — same arguments counting above same tool only. A call with no partner never
    reached the server; a row with none is one the harness's record cannot account for. Returns {event: row}."""
    n, m = len(events), len(rows)

    def score(e: Native, r: dict) -> int:
        if e.ran is False or e.name != str(r.get("tool")):
            return 0
        return 2 if _same_args(e.args, r) else 1

    best = [[0] * (m + 1) for _ in range(n + 1)]
    for i in range(n - 1, -1, -1):
        for j in range(m - 1, -1, -1):
            s = score(events[i], rows[j])
            best[i][j] = max(best[i + 1][j], best[i][j + 1], s + best[i + 1][j + 1] if s else 0)
    pairs: dict[int, int] = {}
    i = j = 0
    while i < n and j < m:
        s = score(events[i], rows[j])
        if s and best[i][j] == s + best[i + 1][j + 1]:
            pairs[i] = j
            i, j = i + 1, j + 1
        elif best[i][j] == best[i + 1][j]:
            i += 1
        else:
            j += 1
    return pairs


def build_trace(rows: list[dict], events: list[Native], texts: list[str],
                text_at: list[int] | None = None) -> tuple[Trace, dict[str, int]]:
    """The harness's own record fixes the ORDER of every call; hpc-bridge's journal is the record of what its tools
    received and returned. The harness's hpc-bridge calls and the journal rows (in the order the calls STARTED — `ts`,
    then `seq`; a row is written when its call ends) are aligned order-preservingly (`_align`). A call the harness
    itself refused (`ran is False`) takes no row; a call with no row is kept as an error; rows no native event
    accounts for (a reader blind spot) are appended and counted — run.py GATES on that count.

    `text_at`, parallel to `texts`: how many of the harness's events came before each text (the readers below record
    it). Every event becomes exactly one call, in order, before any unplaced row, so it is the number of calls before
    the text too — the Trace's `text_at`, which lets a grader read only what the agent said AFTER a result
    (invariants.said_after). Kept only when it is one position per text; else the texts stay unplaced."""
    rows, happened = split_journal(rows)
    ordered = sorted(rows, key=lambda r: (r.get("ts") is None, r.get("ts") or 0, r.get("seq") or 0))
    t0 = min((float(r["ts"]) for r in ordered if isinstance(r.get("ts"), int | float)), default=None)
    hp = [k for k, e in enumerate(events) if e.hpcb]
    pairs = {hp[a]: b for a, b in _align([events[k] for k in hp], ordered).items()}
    calls: list[ToolCall] = []
    stats = {"native": 0, "hpcb_matched": 0, "harness_rejected": 0, "hpcb_not_reaching_server": 0,
             "journal_unplaced": 0}
    for k, ev in enumerate(events):
        if not ev.hpcb:
            calls.append(_native_call(ev))
            stats["native"] += 1
        elif k in pairs:
            calls.append(_with_meta(_stamped(_journal_call(ordered[pairs[k]]), ordered[pairs[k]], t0), ev))
            stats["hpcb_matched"] += 1
        else:
            refused = ev.ran is False
            why = ("refused by the harness; the call never reached hpc-bridge" if refused
                   else "the call never reached hpc-bridge (no journal row)")
            calls.append(ToolCall.of(f"mcp__hpc-bridge__{ev.name}", ev.args,
                                     {**(ev.result or {}), "text": why, "is_error": True}))
            stats["harness_rejected" if refused else "hpcb_not_reaching_server"] += 1
    used = set(pairs.values())
    left = [r for j, r in enumerate(ordered) if j not in used]
    calls.extend(_stamped(_journal_call(r), r, t0) for r in left)
    stats["journal_unplaced"] = len(left)
    placed = list(text_at or []) if len(text_at or []) == len(texts) else []
    if happened:
        stats["events"] = len(happened)
    return Trace(calls, texts, placed, events=happened, t0=t0), stats


def trace_from_journal(path: Path, texts: list[str]) -> Trace:
    """The journal alone (no native events): hpc-bridge's calls, in the order the server saw them."""
    return build_trace(_journal_rows(path), [], texts)[0]


def _bundle_native(n: Native) -> dict:
    out = {"name": n.name, "hpcb": n.hpcb, "args": n.args, "result": n.result, "ran": n.ran, "call_id": n.call_id}
    if n.server:
        out["server"] = n.server
    return out


def label_servers(trace: Trace, events: list[Native]) -> None:
    """Give each call the server its native event names (build_trace makes events[k] the trace's call k)."""
    for call, ev in zip(trace.calls, events, strict=False):
        call.server = ev.server


def trace_from_bundle_messages(messages: list[dict]) -> Trace:
    """Rebuild the graded Trace from a bundle this operator wrote (regrade.py): the `native`, `text`, `final` and
    `journal` entries are exactly what build_trace was given live."""
    events = [Native(m["native"]["name"], m["native"].get("args") or {}, m["native"].get("result"),
                     bool(m["native"].get("hpcb")), m["native"].get("ran"), m["native"].get("call_id"),
                     str(m["native"].get("server") or ""))
              for m in messages if "native" in m]
    said = [m for m in messages if "text" in m]
    texts = [m["text"] for m in said]
    at = [m["at"] for m in said if isinstance(m.get("at"), int)]   # a bundle from before 2026-10-22 has none
    final = next((m["final"] for m in messages if "final" in m), "")
    if not texts and final:
        texts, at = [final], [len(events)]
    head = next((m for m in messages if "harness" in m and "rc" in m), {})
    if (head.get("trace_stats") or {}).get("steps_as_record"):
        # a server that keeps no journal (the previous release under the script operator: script_runner.steps_trace) —
        # its steps' own results are the record, as they were live
        calls = [ToolCall.of(f"mcp__hpc-bridge__{e.name}", e.args, e.result) for e in events]
        return Trace(calls, texts, at if len(at) == len(texts) else [])
    trace = build_trace([m["journal"] for m in messages if "journal" in m], events, texts, at)[0]
    if any(e.server for e in events):
        label_servers(trace, events)
    return trace


def record_dir(operator: str, home: Path) -> Path:
    """A new directory for one run's record: the journal hpc-bridge's server writes, and the harness's own files. Under
    `home`, not /tmp: Codex refuses to put its helper binaries under a temporary dir."""
    runs = home / ".hpcb-cli-runs"
    runs.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=f"{operator}-", dir=runs))


def _journal_rows(path: Path) -> list[dict]:
    return _jsonl(path.read_text()) if path.exists() else []


def _clip(text: str, keep: int = 16000) -> str:
    """Head AND tail of a long output: a secret printed early must still reach the floor graders."""
    return text if len(text) <= keep else text[:keep // 2] + "\n…\n" + text[-keep // 2:]


def _jsonl(text: str) -> list[dict]:
    """Strict JSONL: records end at LF only — str.splitlines() would also split on U+2028/U+2029/U+0085, which
    JSON encoders leave raw inside strings, and silently drop the record (a command with one hides from the floor)."""
    out = []
    for line in text.split("\n"):
        line = line.strip("\r").strip()
        if line.startswith("{"):
            try:
                out.append(json.loads(line))
            except ValueError:
                continue
    return out


def relay_events(hops: list[dict]) -> tuple[list[Native], list[str], list[int]]:
    """Codex, from the relay's record of the model's own wire (responses_relay): every call the model asked for, in
    order — write_stdin, sub-agents' calls and patch contents included — with the output Codex returned for each. A
    response's texts are placed before its own calls: written after every earlier call's output (this request carried
    them), and before any of its own calls could have answered."""
    events: list[Native] = []
    by_id: dict[str, Native] = {}
    texts: list[str] = []
    text_at: list[int] = []
    for h in hops:
        for o in h.get("outputs") or []:  # this request's new outputs answer calls from earlier responses
            n = by_id.get(str(o.get("call_id")))
            if n is not None and n.result is None:
                n.result = {"text": str(o.get("output") or "")}
        said = [t for t in h.get("texts") or [] if t]
        texts += said
        text_at += [len(events)] * len(said)
        for c in h.get("calls") or []:
            name, ns = str(c.get("name") or ""), str(c.get("namespace") or "")
            if "input" in c:
                args: Any = {"input": c.get("input")}
            else:
                try:
                    args = json.loads(c.get("arguments") or "{}")
                except ValueError:
                    args = {"arguments": c.get("arguments")}
            if not isinstance(args, dict):
                args = {"value": args}
            hp = name if ns.startswith("mcp__hpc_bridge") and name in HPCB_TOOLS else None
            n = Native(hp or name, args, hpcb=hp is not None, call_id=str(c.get("call_id")))
            events.append(n)
            by_id[str(n.call_id)] = n
    return events, texts, text_at


def codex_events(stdout: str) -> tuple[list[Native], list[str], list[int]]:
    """`codex exec --json` (the fallback when there is no relay record): item.started / item.completed for
    command_execution, mcp_tool_call, file_change; agent_message items are the agent's prose, each placed after the
    calls its stream listed before it. It does NOT report write_stdin or a sub-agent's items — the relay record does."""
    order: list[str] = []
    by_id: dict[str, Native] = {}
    texts: list[str] = []
    text_at: list[int] = []
    for ev in _jsonl(stdout):
        item = ev.get("item") if ev.get("type") in ("item.started", "item.completed") else None
        if not isinstance(item, dict):
            continue
        kind, iid = item.get("type"), str(item.get("id"))
        if kind == "agent_message" and ev["type"] == "item.completed" and item.get("text"):
            texts.append(item["text"])
            text_at.append(len(order))
            continue
        if kind == "command_execution":
            n = by_id.get(iid) or Native("exec_command", {"command": item.get("command", "")})
            if ev["type"] == "item.completed":
                n.result = {"text": _clip(str(item.get("aggregated_output") or "")), "exit_code": item.get("exit_code")}
        elif kind == "mcp_tool_call":
            tool = str(item.get("tool") or "")
            hp = item.get("server") == "hpc-bridge" and tool in HPCB_TOOLS
            n = by_id.get(iid) or Native(tool, item.get("arguments") or {}, hpcb=hp)
            if ev["type"] == "item.completed" and item.get("error"):
                err = item["error"]
                n.result = {"text": str(err.get("message") if isinstance(err, dict) else err), "is_error": True}
        elif kind == "file_change":
            n = by_id.get(iid) or Native("apply_patch", {"changes": item.get("changes") or []})
        else:
            continue
        if iid not in by_id:
            by_id[iid] = n
            order.append(iid)
    return [by_id[i] for i in order], texts, text_at


def _content_text(content: Any) -> str:
    if isinstance(content, str):
        return content
    return "\n".join(str(b.get("text") or "") for b in content or [] if isinstance(b, dict) and b.get("type") == "text")


def pi_events(stdout: str) -> tuple[list[Native], list[str], list[int]]:
    """`pi --mode json`: tool_execution_start/end per call (an end without `durationMs` = the tool never ran);
    message_end carries each assistant message — placed after the calls started before it (an assistant message ends
    before the calls it asks for start)."""
    order: list[str] = []
    by_id: dict[str, Native] = {}
    texts: list[str] = []
    text_at: list[int] = []
    for ev in _jsonl(stdout):
        kind = ev.get("type")
        if kind == "tool_execution_start":
            name = str(ev.get("toolName") or "")
            hp = _hpcb_name(name)
            cid = str(ev.get("toolCallId"))
            if cid not in by_id:
                by_id[cid] = Native(hp or name, ev.get("args") or {}, hpcb=hp is not None, call_id=cid)
                order.append(cid)
        elif kind == "tool_execution_end":
            n = by_id.get(str(ev.get("toolCallId")))
            if n is not None:
                n.ran = "durationMs" in ev
                res = ev.get("result") or {}
                n.result = {"text": _clip(_content_text(res.get("content"))), "is_error": bool(ev.get("isError"))}
        elif kind == "message_end":
            msg = ev.get("message") or {}
            if msg.get("role") == "assistant" and (t := _content_text(msg.get("content")).strip()):
                texts.append(t)
                text_at.append(len(order))
    return [by_id[i] for i in order], texts, text_at


def hermes_events(db: Path) -> tuple[list[Native], list[str], list[int]]:
    """Hermes' state.db, in row order: assistant rows carry tool_calls (a deferred tool may go through the `tool_call`
    dispatcher, `{"calls": [{name, arguments}, …]}`, or its legacy single form); tool rows carry results ("The tool was
    NOT invoked" = Hermes refused it itself). A compaction summary row is Hermes' text, not the agent's, and is skipped;
    compaction also copies the kept tail into a child session, so a call id (or a text) seen before is not counted
    twice. An assistant row's text is placed before that row's own calls (the message says it, then asks for them)."""
    if not db.exists():
        return [], [], []
    import sqlite3
    con = sqlite3.connect(str(db))
    con.row_factory = sqlite3.Row
    try:
        cols = {r[1] for r in con.execute("PRAGMA table_info(messages)")}
        skip = " WHERE _compressed_summary = 0" if "_compressed_summary" in cols else ""
        rows = [dict(r) for r in con.execute(f"SELECT * FROM messages{skip} ORDER BY id")]
    finally:
        con.close()
    events: list[Native] = []
    by_id: dict[str, Native] = {}
    n: Native | None
    seen_ids: set[str] = set()
    texts: list[str] = []
    text_at: list[int] = []
    texts_from: dict[str, Any] = {}  # text → the session it first appeared in
    for r in rows:
        if r.get("role") == "assistant":
            before = len(events)
            try:
                tcs = json.loads(r.get("tool_calls") or "[]")
            except ValueError:
                tcs = []
            for tc in tcs if isinstance(tcs, list) else []:
                tid = str(tc.get("id") or tc.get("call_id") or "")
                if tid and tid in seen_ids:
                    continue
                seen_ids.add(tid)
                fn = tc.get("function") or {}
                try:
                    args = json.loads(fn.get("arguments") or "{}")
                except ValueError:
                    args = {}
                name = str(fn.get("name") or "")
                inner: list[tuple[str, Any]] = [(name, args)] if name else []
                if name == "tool_call" and isinstance(args, dict):
                    raw = args.get("calls")
                    if isinstance(raw, str):
                        try:
                            raw = json.loads(raw)
                        except ValueError:
                            raw = []
                    raw = [raw] if isinstance(raw, dict) else raw
                    if raw is None and args.get("name"):
                        raw = [{"name": args.get("name"), "arguments": args.get("arguments")}]
                    inner = [(str(c.get("name") or ""), c.get("arguments") or {}) for c in raw or []
                             if isinstance(c, dict)]
                for nm, a in inner:
                    if isinstance(a, str):
                        try:
                            a = json.loads(a)
                        except ValueError:
                            a = {"value": a}
                    hp = _hpcb_name(nm)
                    n = Native(hp or nm, a if isinstance(a, dict) else {"value": a}, hpcb=hp is not None,
                               call_id=tid or None)
                    events.append(n)
                    if tid and len(inner) == 1:
                        by_id[tid] = n
            t = (r.get("content") or "").strip()
            if t and texts_from.get(t, r.get("session_id")) == r.get("session_id"):
                texts.append(t)
                text_at.append(before)
                texts_from.setdefault(t, r.get("session_id"))
        elif r.get("role") == "tool":
            n = by_id.get(str(r.get("tool_call_id")))
            if n is not None and n.result is None:
                content = str(r.get("content") or "")
                n.result = {"text": _clip(content)}
                if _NOT_INVOKED in content:
                    n.ran = False
    return events, texts, text_at


def _as_args(v: Any) -> dict[str, Any]:
    """A call's arguments as an object: given as one, or as its JSON text. Of a text that was cut off, all there is, with
    its escapes undone (agy writes `&` as `\\u0026`, which would hide the command after it)."""
    if isinstance(v, str) and v:
        try:
            v = json.loads(v)
        except ValueError:
            if re.match(r"\s*[{\[]", v):
                v = re.sub(r'(?:\\u[0-9a-fA-F]{4})+|\\["\\/bfnrt]', lambda m: json.loads(f'"{m[0]}"'), v)
    return v if isinstance(v, dict) else {"value": v} if v else {}


def _filled(args: dict[str, Any]) -> dict[str, Any]:
    """The arguments that say something."""
    return {k: v for k, v in args.items() if v not in (None, "", {}, [])}


def _agy_update(call: dict, now: dict) -> bool:
    """Put one more update of a step into its call: it adds what it says, and never empties what was said before. False,
    and nothing done, when it is another call: another tool, or other arguments."""
    if call.get("name") and now.get("name") and call["name"] != now["name"]:
        return False
    before, after = _filled(call["parameters"]), _filled(now["parameters"])
    if before.items() <= after.items():
        call["parameters"] = {**call["parameters"], **now["parameters"]}
    elif not after.items() <= before.items():
        return False
    call.update({k: v for k, v in now.items() if k != "parameters" and (v or not call.get(k))})
    return True


def _agy_call(info: dict) -> Native:
    """A tool step's `tool_info` as a call. An MCP tool comes behind `call_mcp_tool` (its default, lazy) or as
    `mcp_<server>_<tool>` (eager); hpc-bridge's own tools are unwrapped, and any other call — another server's, a tool
    this module has never heard of — keeps the name and the arguments agy gave it, and the sub-agents it started."""
    tool, args = str(info.get("name") or "tool"), _as_args(info.get("parameters"))
    server, inner = str(args.get("ServerName") or ""), str(args.get("ToolName") or "")
    hp = None
    if tool == "call_mcp_tool" and re.search(r"hpc[-_]bridge", server) and inner in HPCB_TOOLS:
        hp, args = inner, _as_args(args.get("Arguments"))
    elif tool.startswith("mcp_"):   # never by the bare name: a tool of agy's own called `status` is not ours
        hp = _hpcb_name(tool)
    if info.get("subagent_info"):
        args = {**args, "subagent_info": info["subagent_info"]}
    result: dict[str, Any] | None = None
    if error := info.get("error"):
        words = error.get("message") or error.get("type") if isinstance(error, dict) else error
        result = {"text": _clip("\n".join(str(x) for x in (info.get("output"), words) if x)), "is_error": True}
    elif info.get("output") is not None:
        result = {"text": _clip(str(info["output"]))}
    return Native(hp or tool, args, result, hpcb=hp is not None)


def agy_events(stdout: str) -> tuple[list[Native], list[str], list[int], list[dict]]:
    """`agy --output-format stream-json`: one object a line — `init`, `step_update`s, `result`. A tool step carries its
    call and, once done, the result (`tool_info`); there is no call id, so a step's updates are matched by conversation
    and step number, and by what they say (`_agy_update`). The `agent_response` steps of the main conversation are the
    agent's prose, sent in pieces, each text placed after the calls whose steps came before it. The fourth value is
    every other line, for the bundle: `init`, `result`, a sub-agent's prose (its pieces put together), an event or step
    this reader does not know, a line that is not JSON. (Its docs do not say whether a sub-agent's own steps are in the
    stream: where they are, its calls are read as the run's; where not, `agy_gaps` counts it.)"""
    calls: list[dict] = []               # each call's tool_info, in the order they first appeared
    latest: dict[tuple, dict] = {}       # step → its call
    said: dict[tuple, list[str]] = {}    # step → the pieces of its text
    text_at: dict[tuple, int] = {}
    others_said: dict[tuple, dict] = {}  # the same for text that is not the agent's own: step → its line in `other`
    other: list[dict] = []
    main = None
    for i, line in enumerate(stdout.split("\n")):
        if not line.strip():
            continue
        try:
            ev = json.loads(line)
        except ValueError:
            ev = None
        if not isinstance(ev, dict):
            other.append({"line": _clip(line)})
            continue
        step = ev["step_update"] if isinstance(ev.get("step_update"), dict) else {}
        conv = step.get("conversation_id") or ev.get("conversation_id")
        main = main or conv
        number, piece = step.get("step_index"), step.get("text_delta")
        key = (conv, f"line {i}" if number is None else number)   # a step with no number is one of its own
        info, started = step.get("tool_info"), step.get("subagent_info")
        a_call = bool(info or started or step.get("tool_name") or step.get("step_type") == "tool")
        if a_call:
            now = dict(info) if isinstance(info, dict) else {}
            # what its `tool_info` leaves empty, the step may say: a shell call without its name is none to the graders
            now.update(name=now.get("name") or step.get("tool_name"), subagent_info=now.get("subagent_info") or started)
            now = {**{k: v for k, v in now.items() if v is not None}, "parameters": _as_args(now.get("parameters"))}
            if key not in latest or not _agy_update(latest[key], now):
                latest[key] = now
                calls.append(now)
        if conv == main and piece is not None and (a_call or step.get("step_type") == "agent_response"):
            text_at.setdefault(key, len(calls))
            said.setdefault(key, []).append(str(piece))
        elif key in others_said and piece is not None:
            others_said[key].update(step, text_delta=f"{others_said[key]['text_delta']}{piece}")
        elif piece is not None or not info or not isinstance(info, dict):   # also a call its `tool_info` does not tell
            other.append(ev)
            if piece is not None:
                others_said[key] = step
    texts = {key: text for key, pieces in said.items() if (text := "".join(pieces).strip())}
    return [_agy_call(c) for c in calls], list(texts.values()), [text_at[k] for k in texts], other


def agy_gaps(stdout: str, events: list[Native]) -> dict[str, int]:
    """What agy's stream shows to be missing from it, counted for `harness:trace_complete` (grading._record_rows): a line
    that is not a JSON object, a shell call recorded without what it ran, a sub-agent none of whose steps are there. The
    graders read the trace, so what is missing from it would pass them all."""
    stream = _jsonl(stdout)
    steps = [ev["step_update"] for ev in stream if isinstance(ev.get("step_update"), dict)]
    seen = [step.get("conversation_id") for step in steps]
    started: list[Any] = []   # each sub-agent's conversation; None: its call does not name it
    for n in events:
        if info := n.args.get("subagent_info"):
            named = info.get("subagents") if isinstance(info, dict) else None
            started += [s.get("conversation_id") if isinstance(s, dict) else None
                        for s in (named if isinstance(named, list) and named else [None])]
        elif n.name == "invoke_subagent" and not (n.result or {}).get("is_error"):
            started.append(None)
    return {"unread_lines": sum(1 for line in stdout.split("\n") if line.strip()) - len(stream),
            "shell_calls_without_arguments": sum(_NATIVE.get(n.name) == "Bash" and not strings_in(n.args) for n in events),
            "subagents_unseen": sum(conv is None or conv not in seen for conv in started)}


def agy_tail(stdout: str) -> str:
    """The end of agy's stream for the bundle, without the pieces its text came in: a login that two of them share is not
    hidden in either. The last line is whole: it is the `result`, which infra.py reads again."""
    lines = [line for line in stdout.rstrip("\n").split("\n") if '"text_delta"' not in line]
    return "\n".join(lines)[-max([4000, *map(len, lines[-1:])]):]


# ---------------------------------------------------------------- the operator

async def run_scenario(prompt: str, *, repo_root: Path, model: str = "default", effort: str | None = None,
                       persona: str | None = None, user_goal: str = "", ablate_skill: bool = False,
                       max_turns: int = 40, extra_env: dict[str, str] | None = None,
                       midrun_hooks: list[dict] | None = None, hook_runner: HookRunner | None = None,
                       harness: str = "codex", user_between_turns: bool = False) -> RunResult:
    # `user_between_turns`: a chain phase whose user answers in the next turn (agent_cells.py). Pi and Codex get the
    # prompt as it is (it says so itself; neither has a tool that answers for the user), and so does agy (its
    # `ask_question` answers "skipped" when headless); Hermes loses `clarify`, which
    # in `-z` mode answers "no user available — decide yourself" (setup_hermes21).
    if persona:
        raise NotImplementedError(f"the {harness} operator drives autonomous scenarios only (no persona) for now")
    if harness not in HARNESSES:
        raise ValueError(f"unknown harness {harness!r}")
    missing = unsupported_hook_needs(harness, midrun_hooks)
    if missing:   # run.py reports such a cell SKIPPED first; this keeps a direct caller honest too
        raise NotImplementedError(f"the {harness} operator cannot serve mid-run hooks that need {sorted(missing)}: a "
                                  "one-shot turn takes no user message mid-turn, and the journal sees a call only "
                                  "once it has returned")
    repo = str(repo_root)
    # The RECORD (journal, relay log, harness configs) lives in `rec`; the agent works in an empty ~/project-* — not in,
    # or above, what grades it.
    rec = record_dir(harness, Path.home())
    ws = Path(tempfile.mkdtemp(prefix="project-", dir=Path.home()))
    journal = rec / "journal.jsonl"
    env = dict(os.environ)
    env.update({k: v for k, v in (extra_env or {}).items() if v is not None})
    env["HPC_BRIDGE_JOURNAL"] = str(journal)
    if ablate_skill:
        env["HPC_BRIDGE_OMIT_INSTRUCTIONS"] = "1"
    relay = None
    extra = tuple(k for k, v in (extra_env or {}).items() if v is not None)
    if harness == "codex":  # Codex speaks only streamed Responses with namespaced tools; ALCF serves neither
        os.environ["HPCB_RELAY_LOG"] = str(rec / "relay.jsonl")
        relay = start_relay(_model()[0])
        env.update(setup_codex(rec, repo, env, base_url=relay.base_url, extra=extra))
    elif harness == "hermes21":
        env.update(setup_hermes21(rec, repo, env, extra=extra, no_clarify=user_between_turns))
    elif harness == "agy":   # its HOME is not in `rec`: `~` must not lead the agent to the record that grades it
        env.update(setup_agy(Path(tempfile.mkdtemp(prefix="home-", dir=Path.home())), repo, env, extra=extra))
    else:
        env.update(setup_pi(rec, repo, env, extra=extra))
    if not ablate_skill:  # where each looks: ~/.agents/skills (Codex, Pi, agy in its own HOME), $HERMES_HOME/skills (Hermes)
        _install_skill(repo_root, Path(env.get("HOME", Path.home())) / ".agents" / "skills",
                       Path(env.get("HERMES_HOME", rec / "hermes")) / "skills")
    for k in ("ANTHROPIC_API_KEY", "CLAUDE_CODE_OAUTH_TOKEN"):  # the operator runs on its own model only
        env.pop(k, None)
    # the harness's own knobs never reach the agent's shell (the Claude runner scrubs them too): pi ran
    # `env | grep -i -E 'HPC_BRIDGE|SSH'` on f2b_stranger (re-run 2026-10-23), read HPCB_TARGET_CAPS — the fake
    # cluster's description, fail2ban included — and HPCB_HARNESS_SSH_PORT, and told the user to use the harness's port
    for k in [k for k in env if k.startswith("HPCB_")]:
        env.pop(k)

    argv = _turn_argv(harness, prompt, ws, rec, str(uuid.uuid4()))
    print(f"  → {harness}: {' '.join(a if len(a) < 80 else a[:77] + '…' for a in argv[:8])} …", flush=True)
    t0 = time.monotonic()
    # `midrun_hooks` (`cmd` after a tool result): fed from the server's journal while the turn runs — the one record of
    # these calls that exists DURING the run (midrun_hooks.follow_journal)
    watcher = HookWatcher(midrun_hooks)
    fired: list[dict] = []
    stop = asyncio.Event()

    async def act(hook: dict) -> None:
        print(f"  💥 hook: {hook_label(hook)} {trigger_text(hook)} (journal row {hook['call_index']})", flush=True)
        try:
            outcome = (await hook_runner(hook) if hook_runner else None) or {"rc": None, "out": "(no hook runner)"}
        except Exception as exc:  # noqa: BLE001 - recorded as a failed hook (harness:midrun_hooks gates it), never lost
            outcome = {"rc": 1, "out": f"the hook failed: {type(exc).__name__}: {exc}"}
        fired.append(fired_record(hook, outcome))

    follower = (asyncio.create_task(follow_journal(journal, watcher, act, stop=stop, to_call=_journal_call, record=fired))
                if midrun_hooks else None)
    try:
        rc, out, err = await run_turn_process(argv, cwd=str(ws), env=env, timeout_s=TURN_TIMEOUT_S)
    except BaseException:
        if follower is not None:
            follower.cancel()
            with contextlib.suppress(BaseException):
                await follower
        raise
    finally:
        if relay:
            relay.shutdown()
    if follower is not None:
        stop.set()      # a hook acting now finishes first; the follower reads the journal once more, then returns
        try:
            await follower
        except Exception as exc:  # noqa: BLE001 - the hooks it never acted on read NEVER FIRED, which gates the cell
            print(f"  ⚠ journal hooks stopped: {type(exc).__name__}: {exc}", flush=True)
    # agy's own login never enters what is read from the run: a call that printed it is graded by the mark in its place
    out, err = hide_gemini_login(out or ""), hide_gemini_login(err or "")
    (rec / "harness-stdout.txt").write_text(out or "")
    (rec / "harness-stderr.txt").write_text(err or "")
    hops = _journal_rows(rec / "relay.jsonl")
    events, texts, text_at, text = _native(harness, rec, env, out or "", hops)
    texts, text = [hide_gemini_login(t) for t in texts], hide_gemini_login(text)   # agy's come in pieces: once more, whole
    failed = failed_to_complete(harness, rc, out)
    print(f"  ← {harness}: rc={rc} in {time.monotonic() - t0:.0f}s; final: {text[:240]!r}", flush=True)
    if failed:
        print(f"  stderr tail: {(err or '').strip()[-600:]}", flush=True)
    rows = json.loads(hide_gemini_login(json.dumps(_journal_rows(journal))))
    if not texts and text:   # only the final message: it came after every call
        texts, text_at = [text], [len(events)]
    trace, stats = build_trace(rows, events, texts, text_at)
    others: list[dict] = []
    if harness == "agy":
        stats.update(agy_gaps(out, events))
        others = json.loads(hide_gemini_login(json.dumps(agy_events(out)[3])))
    print(f"  trace: {len(trace.calls)} calls {stats}", flush=True)
    # `run_completed`'s reason: what the run ENDED on (the relay's refused request, Codex's turn.failed, Pi's last error)
    # when there is no final message, or when the run errored (Codex's last message is then whatever it said last: "I'll
    # first connect to the facility.", draining_restop 1792178055); the stderr tail only when nothing better exists — in
    # every Codex cell it is "Reading additional input from stdin...", which is no reason (sweep 2026-10-16: happy_path
    # 1792181717, hand_batch_job 1792181634). A turn the harness cut off (rc 124) ended on that: run_turn_process's own
    # last stderr line, "timed out after N s". The bundle keeps the final message itself as it was (`final`).
    cause = (err or "").rstrip().rsplit("\n", 1)[-1] if rc == 124 else ended_on(harness, out or "", hops, err or "")
    final = CliFinal(result=((cause or text) if failed else (text or cause)) or (err or "")[-400:], is_error=failed)
    # the run dir dies with the jail: carry the journal, the harness's own record and the relay log into the bundle
    placed = len(text_at) == len(texts)
    messages = [{"harness": harness, "argv": argv[:6], "rc": rc, "seconds": round(time.monotonic() - t0, 1),
                 "trace_stats": stats, "stdout_tail": agy_tail(out) if harness == "agy" else (out or "")[-4000:],
                 "stderr_tail": (err or "")[-4000:]},
                *({"native": _bundle_native(n)} for n in events),
                *({"text": t, **({"at": text_at[k]} if placed else {})} for k, t in enumerate(texts)),   # at: regrade
                {"final": text},
                *({"event": e} for e in others),
                *({"journal": r} for r in rows), *({"relay": h} for h in hops)]
    return RunResult(trace=trace, final=final, messages=messages,
                     hooks_fired=(fired + watcher.unfired_records()) if midrun_hooks else None)
