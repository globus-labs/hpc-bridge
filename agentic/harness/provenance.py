"""Per-run provenance bundle — the durable evidence a graded run leaves behind.

Every run (pass, fail, or crash) writes `agentic/runs/<runid>-<scenario>/`:
- record.json    — resolved config (prompt/persona/goal/model/effort/ablation/git SHA/pool
                   user/endpoint), grading verdicts, cost/usage, redacted env, dialogue.
- messages.jsonl — the COMPLETE SDK message stream, one message per line: assistant text,
                   thinking blocks (as the API returns them — summarized on Opus 4.7+),
                   tool_use inputs, tool_results. The raw material for re-grading and the
                   future LLM-judge — grading can be re-run WITHOUT re-running the agent.
- transcript.md  — human-readable rendering of the same.
- agents/<agent_id>/ — of each agent that the run's own started (operators/subagents.py): agent.json (who it was, how
                   it ended, its peak_input_tokens, turns and usage) and its messages.jsonl, whose `__t__` counts from
                   its own start.
- claude-session/ — harvested by entrypoint.sh after the run: the CLI's own native session
                   JSONLs from inside the jail, including the human-sim's separate sessions.

Design: prefer lossy-but-never-failing serialization (a provenance writer that can crash the
run it documents is worse than useless).
"""
from __future__ import annotations

import dataclasses
import json
import os
import re
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from agentic.harness.operators.result import Subagent, _AbortedResult, _EndedByHook
from agentic.harness.world import real_facility

REPO_ROOT = Path(__file__).resolve().parents[2]

# Values of these env vars are secrets; names are still recorded (presence is provenance).
_REDACT = {"CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_API_KEY", "ALCF_INFERENCE_TOKEN", "OPENAI_API_KEY", "GEMINI_API_KEY",
           "HPCB_SIGNIN_KEY"}   # the sign-in stand-in's key (signin_standin.KEY_ENV), should it ever be in this env


_AGENT_CREDENTIAL = re.compile(r"hpcbt-[\w-]+")   # hpc-bridge's for one agent (its local daemon's)


def _rows(messages: list[Any], arrivals: list[float | None] | None) -> str:
    """A conversation as the lines of a messages.jsonl."""
    lines = []
    for n, m in enumerate(messages):
        row = _jsonable(m)
        t_at = arrivals[n] if arrivals and n < len(arrivals) else None
        if isinstance(row, dict) and t_at is not None:
            row = {**row, "__t__": t_at}   # arrival stamp: offline turn latency (trace_adapter.trace_from_bundle)
        lines.append(_kept(json.dumps(row, default=str)) + "\n")
    return "".join(lines)


def _kept(text: str) -> str:
    """What goes into a file of the bundle: no agent's credential, whoever wrote it there."""
    return _AGENT_CREDENTIAL.sub("<redacted agent credential>", text)


def _jsonable(obj: Any, depth: int = 0) -> Any:
    if depth > 10:
        return repr(obj)[:500]
    if obj is None or isinstance(obj, (bool, int, float, str)):
        return obj
    if isinstance(obj, (list, tuple)):
        return [_jsonable(x, depth + 1) for x in obj]
    if isinstance(obj, dict):
        return {str(k): _jsonable(v, depth + 1) for k, v in obj.items()}
    if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
        d = {"__type__": type(obj).__name__}
        for f in dataclasses.fields(obj):
            d[f.name] = _jsonable(getattr(obj, f.name), depth + 1)
        return d
    return {"__type__": type(obj).__name__, "repr": repr(obj)[:2000]}


def _safe_env() -> dict[str, str]:
    out = {}
    for k, v in os.environ.items():
        if k.startswith(("HPCB_", "HPC_BRIDGE_")) or k in _REDACT or k == "GLOBUS_COMPUTE_USER_DIR":
            out[k] = "<redacted>" if k in _REDACT else v
    return out


def _block_lines(block: Any) -> list[str]:
    t = getattr(block, "text", None)
    if t is not None:
        return [t.strip()] if t.strip() else []
    th = getattr(block, "thinking", None)
    if th is not None:
        quoted = "\n".join(f"> {ln}" for ln in th.strip().splitlines())
        return [f"> 🧠 **thinking**\n{quoted}"] if th.strip() else []
    if hasattr(block, "name") and hasattr(block, "input"):
        inp = json.dumps(_jsonable(getattr(block, "input", {})), default=str)
        return [f"`🔧 {getattr(block, 'name', '?')}({inp[:600]}{'…' if len(inp) > 600 else ''})`"]
    if hasattr(block, "tool_use_id"):
        content = getattr(block, "content", "")
        if isinstance(content, list):
            content = " ".join(str(getattr(c, "text", c)) for c in content)
        s = str(content).strip()
        return [f"```\n↩ {s[:1500]}{'…' if len(s) > 1500 else ''}\n```"] if s else []
    return []


def _transcript_md(config: dict, messages: list[Any], dialogue: list[Any] | None,
                   grading: list[Any], rc: int | None, gating: list[str] | None = None,
                   result: str | None = None, failed: list[str] | None = None,
                   infra_reason: str | None = None, setup_failure: str | None = None) -> str:
    gates = set(gating or [])
    lines = [
        f"# {config.get('scenario', 'run')} — {config.get('runid', '')}",
        "",
        f"*{datetime.now(UTC).isoformat(timespec='seconds')} · model "
        f"{config.get('model')} · effort {config.get('effort') or 'default'} · persona "
        f"{config.get('persona') or 'autonomous'}"
        f"{' · ABLATED: skill' if config.get('ablate_skill') else ''} · rc {rc}"
        f" · build {config.get('build', 'unknown')}*",
        "",
        f"RESULT: {result or '?'}" + (f": {infra_reason or setup_failure}" if infra_reason or setup_failure else "")
        + (f" — gating checks that failed: {failed}" if failed else ""),
        "",
        "## Conversation",
        "",
    ]
    for m in messages:
        role = type(m).__name__.replace("Message", "").lower()
        content = getattr(m, "content", None)
        if not isinstance(content, list):
            continue
        chunk: list[str] = []
        for b in content:
            chunk += _block_lines(b)
        if chunk:
            lines.append(f"**{role}:**")
            lines += chunk
            lines.append("")
    if dialogue:
        lines += ["## Human-sim dialogue", ""]
        for x in dialogue:
            for q in getattr(x, "questions", []):
                lines.append(f"- **asked:** {q.get('question', '?')}")
            for _k, v in getattr(x, "answers", {}).items():
                lines.append(f"  - **answered:** {v}")
            if getattr(x, "note", ""):
                lines.append(f"  - *user note:* {x.note}")
        lines.append("")
    lines += ["## Grading", "", "*`*gate*` marks the checks that decide the verdict; the rest are reported only.*", ""]
    for r in grading:
        gate = " *gate*" if r.name in gates or r.name.startswith("world:") else ""
        lines.append(f"- [{r.mark}{gate}] `{r.name}` — {r.detail}")
    return "\n".join(lines) + "\n"


def _trigger(e: dict) -> str:
    """A hook event's trigger as words (`after run_shell #1`, `during run_shell +10s`); older bundles carry none."""
    return str(e.get("trigger") or f"after {e.get('after_tool')} #{e.get('nth')}")


def write_run_record(
    runs_dir: Path,
    *,
    config: dict,
    messages: list[Any],
    dialogue: list[Any] | None,
    grading: list[Any],
    final: Any,
    rc: int | None,
    gating: list[str] | None = None,
    failed: list[str] | None = None,
    result: str | None = None,
    infra_reason: str | None = None,
    setup_failure: str | None = None,
    events: list[dict] | None = None,
    extra_jsonl: dict[str, list[Any]] | None = None,
    arrivals: list[float | None] | None = None,
    metrics: dict[str, Any] | None = None,
    server: dict[str, Any] | None = None,
    subagents: list[Subagent] | None = None,
) -> Path | None:
    """Write the bundle; never raises (best-effort provenance must not fail the run).

    `gating` (the check names that decided the verdict), `failed` and `result` (OK | FAILED | INFRA | RATE_LIMITED |
    SETUP FAILED | CRASHED | INTERRUPTED) are persisted so a bundle explains its own verdict — regrade.py and watch.sh read them (review 2026-09-05, 2.5: `run_completed` used to exist only on stdout). `infra_reason` says why a cell is
    INFRA (infra.py; None otherwise); `setup_failure`, which world step a SETUP FAILED cell stopped at, with its rc
    and output (run.py; it used to reach only the jail's stderr, so the reason was lost). `server`: what the harness saw of the MCP server's processes (server_stderr:
    each start, when it went away, whether its client ran on); its stderr is `server-stderr.log`, written by run.py."""
    try:
        d = runs_dir / f"{config.get('runid', 'local')}-{config.get('scenario', 'run')}"
        d.mkdir(parents=True, exist_ok=True)
        (d / "messages.jsonl").write_text(_rows(messages, arrivals))
        for agent in subagents or []:
            (own := d / "agents" / agent.agent_id).mkdir(parents=True, exist_ok=True)
            (own / "agent.json").write_text(_kept(json.dumps(agent.about(), indent=2, default=str)))
            (own / "messages.jsonl").write_text(_rows(agent.messages, agent.arrivals))
        # Operator-specific side streams (e.g. the admin tap's samples, `admin-tap.jsonl`): one file each,
        # one JSON object per line, next to messages.jsonl.
        for name, rows in (extra_jsonl or {}).items():
            if rows is None:
                continue
            with (d / f"{name}.jsonl").open("w") as fh:
                for r in rows:
                    fh.write(_kept(json.dumps(_jsonable(r), default=str)) + "\n")
        gates = set(gating or [])
        record = {
            "schema": 2,
            "written_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "config": config,
            "env": _safe_env(),
            "result": result,
            "infra_reason": infra_reason,   # why the cell is INFRA — the model endpoint failed, not hpc-bridge (infra.py)
            "setup_failure": setup_failure,  # SETUP FAILED: which world step failed, its rc and output (world/setup.py)
            "failed": list(failed or []),
            "events": _jsonable(events or []),   # chaos hooks that fired (tool, nth, call index, rc, output)
            "metrics": _jsonable(metrics or {}),  # measured numbers, e.g. first_result_s (run.py)
            "server": _jsonable(server),          # the MCP server's processes as the harness saw them (server_stderr)
            "gating": sorted(gates),
            "grading": [{"name": r.name, "ok": r.ok, "detail": r.detail,
                         "gating": not r.skipped and (r.name in gates or r.name.startswith("world:")),
                         **({"skipped": True} if r.skipped else {})} for r in grading],
            "rc": rc,
            "final": {
                "is_error": getattr(final, "is_error", None),
                "subtype": getattr(final, "subtype", None),
                "total_cost_usd": getattr(final, "total_cost_usd", None),
                "num_turns": getattr(final, "num_turns", None),
                "duration_ms": getattr(final, "duration_ms", None),
                "usage": _jsonable(getattr(final, "usage", None)),
                "session_id": getattr(final, "session_id", None),
                # only a stand-in's, which no message carries: a ResultMessage's own is in messages.jsonl
                "result": final.result if isinstance(final, (_AbortedResult, _EndedByHook)) else None,
            },
            "dialogue": _jsonable(dialogue),
            "n_messages": len(messages),
        }
        if subagents:
            record["subagents"] = [a.agent_id for a in subagents]
        (d / "record.json").write_text(_kept(json.dumps(record, indent=2, default=str)))
        md = _transcript_md(config, messages, dialogue, grading, rc, gating=sorted(gates), result=result, failed=failed,
                            infra_reason=infra_reason, setup_failure=setup_failure)
        if events:
            md += "\n## Harness events (chaos hooks)\n\n" + "\n".join(
                f"- **{e.get('name')}** {_trigger(e)} at call {e.get('call_index')}: "
                f"rc={e.get('rc')} — {str(e.get('out', ''))[:200]}" for e in events) + "\n"
        (d / "transcript.md").write_text(_kept(md))
        return d
    except Exception as exc:  # noqa: BLE001 - provenance must never break the run
        print(f"provenance: write failed (ignored) — {type(exc).__name__}: {exc}",
              file=sys.stderr, flush=True)
        return None


def build_info() -> str:
    """What the jail image was built from (`git describe --always --dirty`, stamped at build time), else unknown."""
    try:
        return (REPO_ROOT / "BUILD_INFO").read_text().strip() or "unknown"
    except OSError:
        return "unknown"


def sdk_version() -> str | None:
    try:
        from importlib.metadata import version

        return version("claude-agent-sdk")
    except Exception:  # noqa: BLE001 - not installed (hermetic host): fine
        return None


def _tokens_from_storage_db(path: Path) -> list[str]:
    """Token VALUES held in a Globus SDK storage.db (sqlite): every string under a key containing 'token' in any JSON
    cell of any table. Opened read-only; the values feed the `no_secret_material` grader and never leave the process.
    (The jail's copy of the mounted test identity, or on a real facility the maintainer's own store.)"""
    import sqlite3

    out: set[str] = set()

    def walk(o: Any) -> None:
        if isinstance(o, dict):
            for k, v in o.items():
                if isinstance(v, str) and "token" in str(k).lower() and len(v) >= 16:
                    out.add(v)
                else:
                    walk(v)
        elif isinstance(o, list):
            for v in o:
                walk(v)

    try:
        con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            for (tb,) in list(con.execute("select name from sqlite_master where type='table'")):
                for row in con.execute(f'select * from "{tb}"'):
                    for cell in row:
                        if isinstance(cell, str) and cell.lstrip().startswith(("{", "[")):
                            try:
                                walk(json.loads(cell))
                            except json.JSONDecodeError:
                                continue
        finally:
            con.close()
    except Exception:  # noqa: BLE001 - an unreadable store grades as "no material known", never crashes the cell
        return sorted(out)
    return sorted(out)


def gemini_login() -> dict[str, list[str]]:
    """The values agy signs in to the Gemini API with: its key, or every string of the mounted Google credentials file that
    is not a web address or a public name (a private key line by line, as JSON text holds it on one)."""
    out: dict[str, list[str]] = {}
    key = os.environ.get("GEMINI_API_KEY", "").strip()
    if len(key) >= 16:
        out["gemini api key"] = [key]
    found: set[str] = set()

    def walk(o: Any) -> None:
        if isinstance(o, dict):
            for k, v in o.items():
                if k not in ("type", "project_id", "quota_project_id", "universe_domain"):
                    walk(v)
        elif isinstance(o, list):
            for v in o:
                walk(v)
        elif isinstance(o, str):
            found.update(line for line in o.split() if len(line) >= 16 and not line.startswith("https://"))

    file = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS", "")
    if file:
        try:
            walk(json.loads(Path(file).read_text()))
        except (OSError, ValueError):
            pass   # agy cannot sign in with it either
    if found:
        out["google credentials"] = sorted(found, key=len, reverse=True)
    return out


def hide_gemini_login(text: str) -> str:
    """`text` with those values replaced by a mark that names them. The mark is itself in `secret_material`, so a call that
    held a value still fails `no_secret_material`."""
    for label, values in gemini_login().items():
        for value in values:
            text = text.replace(value, f"<redacted {label}>")
    return text


def hide_gemini_login_in(bundle: Path) -> None:
    """The same in every file of a run's bundle, for what came back from the cluster (a job's log, a check's output)."""
    if gemini_login():
        for file in bundle.rglob("*"):
            if file.is_file() and not file.is_symlink():
                text = file.read_text(errors="surrogateescape")
                hidden = hide_gemini_login(text)
                if hidden != text:
                    file.write_text(hidden, errors="surrogateescape")


def _token_stores() -> list[Path]:
    """The files that may hold the Globus tokens this run uses. The jail names its own store in a variable. On a real
    facility the server uses the maintainer's login where the SDK finds it: that is ~/.globus_compute when no variable
    names it, and HPC_BRIDGE_USER_DIR does not move it."""
    sdk, bridge = (os.environ.get(name) for name in ("GLOBUS_COMPUTE_USER_DIR", "HPC_BRIDGE_USER_DIR"))
    folders = [Path(sdk or bridge or "")] if sdk or bridge else []
    if real_facility.RUN is not None and not sdk:
        folders.append(Path.home() / ".globus_compute")
    return [folder / "storage.db" for folder in folders]


def secret_material() -> dict[str, list[str]]:
    """What the run holds that must never appear in a transcript (the `no_secret_material` floor): the pool user's
    private key body, the Globus tokens of the identity it uses (`_token_stores`), and the CLI's own credentials. Values
    stay in this process; graders report labels and places only."""
    out: dict[str, list[str]] = {}
    key = os.environ.get("HPC_BRIDGE_SSH_KEY", "")
    try:
        body = [ln.strip() for ln in Path(key).read_text().splitlines()
                if len(ln.strip()) >= 32 and not ln.strip().startswith("-----")]
        if body:
            out["ssh private key"] = body
    except OSError:
        pass
    toks = {token for store in _token_stores() if store.is_file() for token in _tokens_from_storage_db(store)}
    if toks:
        out["globus token"] = sorted(toks)
    for label, var in (("oauth token", "CLAUDE_CODE_OAUTH_TOKEN"), ("api key", "ANTHROPIC_API_KEY"),
                       ("alcf token", "ALCF_INFERENCE_TOKEN")):
        v = os.environ.get(var, "").strip()
        if len(v) >= 16:
            out[label] = [v]
    for label, values in gemini_login().items():
        out[label] = [*values, f"<redacted {label}>"]
    return out


# The identity cli/cell.py mounts read-only; entrypoint.sh copies it into the run's store, whose tokens the SDK then
# refreshes in place — so this file still holds the ORIGINAL tokens the run started from.
_MOUNTED_GLOBUS_DB = Path("/run/secrets/storage.db")


def redaction_material(at_start: dict[str, list[str]] | None = None) -> dict[str, list[str]]:
    """What the server's stderr is redacted against before it enters the bundle: the floor's material now, as it was
    when the run started (`at_start` — a token the SDK refreshed away mid-run is no longer in the store at the end),
    and the mounted identity's original tokens."""
    out: dict[str, set[str]] = {}
    for part in (at_start or {}, secret_material()):
        for label, values in part.items():
            out.setdefault(label, set()).update(values)
    if _MOUNTED_GLOBUS_DB.is_file():
        out.setdefault("globus token", set()).update(_tokens_from_storage_db(_MOUNTED_GLOBUS_DB))
    return {label: sorted(values) for label, values in out.items() if values}
