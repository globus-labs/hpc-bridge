from __future__ import annotations

import asyncio
import contextlib
import functools
import gc
import inspect
import itertools
import json
import os
import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from pathlib import Path
from typing import Annotated, Any, Literal, TypeVar

from mcp.server.fastmcp import Context, FastMCP
from mcp.server.fastmcp.exceptions import ToolError
from mcp.server.fastmcp.tools import Tool
from mcp.types import CallToolResult, TextContent, ToolAnnotations
from pydantic import Field, ValidationError

from . import (
    config,
    core,
    display,
    envs,
    grants,
    issue_report,
)
from .agents import IMPLICIT, bearing, take_stamp
from .agents import resolve as resolve_agent
from .agents import stamped as agent_stamped
from .binding import (  # noqa: F401 - re-exported for imports; PATCH binding.<name>, not server.<name>
    SESSION_KEY,
    _catalog_facility,
    _entry_from_details,
    _facility_from_entry,
    _facility_store,
    _make_search_client,
    _resolve_scratch_root,
    _session_endpoint_name,
    _slurm_facility,
    _ssh_config_user,
    _unsupported_entry_reason,
    make_catalog,
    make_facility,
)
from .bring_up import (  # noqa: F401 - re-exported for imports; PATCH bring_up.<name>, not server.<name>
    _Applied,
    _block_answer,
    _cold_verdict,
    _ensure_endpoint_up,
    _ensure_up_once,
    _ensure_up_pass,
    _ensure_up_steps,
    _finish_answer,
    _Pending,
    _template_refusal,
    _wait_for_block,
    _wait_limit,
    _wait_sleep,
)
from .calls import (  # noqa: F401 - re-exported for imports; PATCH calls.<name>, not server.<name>
    _CONTROL_SESSION,
    _INTERNAL_SESSION,
    _agent_not_covered,
    _block_work,
    _busy_block_refusal,
    _fills_spend,
    _swarm_door,
)
from .catalog.entry import CatalogSummary
from .commands import (  # noqa: F401 - re-exported for imports; PATCH commands.<name>, not server.<name>
    _cold_answer,
    _detect_submission,
    _dispatch_counted,
    _footprint_soon,
    _login_footprint,
    _login_idle,
    _login_reader,
    _login_runner,
    _login_shell,
    _not_up_for_read,
    _poll_task,
    _Read,
    _ready_locked,
    _ready_session,
    _reset_session,
    _run_held,
    _run_shell,
    _start_stop,
    _stop_cancelled,
    _stop_verdict_first,
    _uncount,
    _with_footprint,
)
from .config import (  # noqa: F401 - re-exported: tests patch/import these on server
    CANARY_TIMEOUT_S,
    CANARY_TTL_S,
    SYNC_WAIT_S,
    TASK_CEILING_MARGIN_S,
    TRANSIENT_CONFLICT_LIMIT,
    _control_settings,
    _env_endpoint_id,
    _env_float,
    _env_mode,
    _parse_hhmmss,
    _require_env,
    _short_control_dir,
    _task_ceiling_s,
)
from .connect import (  # noqa: F401 - re-exported for imports; PATCH connect.discover_facility_details / connect._propose_or_ask
    _commit_proven_facility,
    _connect_mep,
    _drop_dead_pin,
    _propose_or_ask,
)
from .context import (  # noqa: F401 - re-exported: tools + tests import them from here
    DEFAULT_SHAPE,
    AppCtx,
    Block,
    LeftBlock,
    ShapeRuntime,
    TaskHandle,
    _idle_release_s,
    _no_facility_bound,
    _supported_shapes,
    facility_caps,
    facility_key,
    facility_meta,
    facility_ssh,
    facility_uep,
    scheduler_of,
)
from .core import (  # noqa: F401 - re-exported for imports; PATCH core.<name>, not server.<name>
    Core,
    RegistryUnavailable,
    _batch_ensure_up,
    _cancel,
    _complete_preauth,
    _connect_facility,
    _list_facilities,
    _open_campaign,
    _report_setting,
    _run_batch,
    _say_env,
    _status,
    _submit_job,
)
from .cost import (  # noqa: F401 - re-exported
    _bank_warm_interval,
    _billable,
    _session_spend,
    _settle_billing,
    _total_session_spend,
    spend_unit,
)
from .login import LoginMode
from .login_gate import (  # noqa: F401 - re-exported for imports
    _authenticate,
    _complete_login,
    _start_login_and_wait,
)
from .models import (
    BatchStatus,
    CampaignPool,
    CampaignResult,
    CancelResult,
    ConnectFacilityResult,
    EndpointStatus,
    EnvelopeRequest,
    EnvRequest,
    FacilityDetails,
    IssueDraft,
    JobStatus,
    LoginShellResult,
    LoginStatus,
    NodeResult,
    PreauthStatus,
    ShellOutcome,
    SwarmResult,
    TelemetryView,
    ToolAnswer,
    TransferResult,
    WaitResult,
)
from .shapes import SHAPES
from .spend_view import with_session_spend  # noqa: F401 - re-exported
from .stopping import (  # noqa: F401 - re-exported for imports; PATCH stopping.<name>, not server.<name>
    _ANSWERS,
    _KIND_WORDS,
    _UNCONFIRMED,
    STOP_AFTER_S,
    STOP_AFTER_SHARE_S,
    STOP_BUDGET_S,
    STOP_COLD_SETUP_S,
    STOP_JOBS_SHARE_S,
    STOP_PRE_S,
    STOP_RELEASE_SHARE_S,
    _Act,
    _after_swarms,
    _cold_swarms,
    _facility_drained,
    _finish_teardown,
    _left_blocks_status,
    _lock_busy_status,
    _login_gate,
    _qdel_owed,
    _replayable_teardown,
    _stop_endpoint,
    _stop_endpoint_blocks,
    _stop_endpoint_jobs,
    _stop_endpoint_rest,
    _stop_mep,
    _stop_once,
    _stop_question,
    _submit_undecided,
    _swarm_question,
    _swarms_for_stop,
    _teardown_admission,
    _teardown_cancel_jobs,
    _teardown_endpoint,
    _teardown_endpoint_blocks,
    _teardown_endpoint_rest,
    _teardown_jobs,
    _teardown_once,
    _teardown_unbound,
    _torn_down,
    _whole_call,
)
from .tool_titles import TOOL_TITLES
from .warmth import (  # noqa: F401 - re-exported for imports; PATCH warmth._provision / warmth._drop_compute_shape
    _apply_account,
    _apply_partition,
    _busy_session,
    _confirm_worker,
    _drain_shape_tasks,
    _drop_all_shapes,
    _drop_compute_shape,
    _endpoint_gone,
    _ensure_warm_runner,
    _forget_identity_verdicts,
    _left_block_state,
    _left_job,
    _left_spend_stopped,
    _live_task_handles,
    _note_dispatch,
    _provision,
    _register_task,
    _resolve_task,
    _runner_for,
    _shape_reject,
    _shape_runtime,
)


@asynccontextmanager
async def lifespan(server: FastMCP) -> AsyncIterator[Core]:
    """The session behind the MCP server: started when a host connects, closed when it goes."""
    session = await Core.start(reach=REACH, stewards=STEWARDS, telemetry=TELEMETRY)
    try:
        yield session
    finally:
        await session.close()


def _connection_to(shared: Core, *, reach: bool, envelope_max: str | None
                   ) -> Callable[[FastMCP], AbstractAsyncContextManager[Core]]:
    """The lifespan of a server whose session is `shared`, which others own: each connection is a client of it
    (`Core.new_client`), let go of when the host goes. The session is neither started nor closed here."""
    @asynccontextmanager
    async def connection(server: FastMCP) -> AsyncIterator[Core]:
        client = shared.new_client(reach=reach, envelope_max=envelope_max)
        try:
            yield shared.for_client(client)
        finally:
            shared.release_client(client)

    return connection


def _core(ctx: Any) -> Core | None:
    """The session an MCP request belongs to, as its connection's client calls it; None for a Context outside a
    request."""
    try:
        found = ctx.request_context.lifespan_context
    except (AttributeError, ValueError):
        return None
    return found if isinstance(found, Core) else None


# `facility=` of every tool that acts on one connected facility (status's filters its listing, report_issue's is said).
_OnFacility = Annotated[str | None, Field(description=(
    "The connected facility this call is for. Default: the one an id given here is on, else the one you connected "
    "last."))]


def _call(ctx: Context, facility: str | None = None) -> core.ToolCall:
    """The tool call this request makes: by the agent its harness names, on `facility` (default: the session's)."""
    session: Core = ctx.request_context.lifespan_context
    return session.call(resolve_agent(ctx), facility)


# --- operational guidance over MCP (cross-harness) --------------------------------------------------------------
# hpc-bridge's operating guidance lives in the driving-hpc SKILL.md. Claude Code auto-loads it via its skill system;
# other MCP hosts (hermes-agent, …) have no skill system, so we surface the same guidance over MCP itself:
#   • a small always-on POINTER in `instructions=` (hosts that surface serverInfo.instructions inject it) telling the
#     model to read the guidance RESOURCE before consequential actions — the lazy, Claude-Code-like path (a host loads
#     the full text only when it's relevant), proven on hermes-on-ALCF and Claude Code (2026-09-05);
#   • the full SKILL.md served VERBATIM as an @mcp.resource (one source, zero drift, paid for only when fetched);
#   • with the reach tools on, the skill's reach.md (their guidance, which SKILL.md points to) as a second resource,
#     registered by `_register_tools` — a server without those tools offers none of it.
# Claude Code sets HPC_BRIDGE_OMIT_INSTRUCTIONS=1 in .mcp.json → no pointer for it (it has the skill; no duplication).
_GUIDANCE_URI = "hpcbridge://guidance/operations"
_REACH_GUIDANCE_URI = "hpcbridge://guidance/reach"
# SKILL.md is found in either of two layouts: bundled into the wheel at hpc_bridge/_guidance/ (an installed uvx/pip
# server — see the pyproject force-include), or the source tree's skills/driving-hpc/ when running from the repo
# (`uv run --directory <repo>`, which both Claude Code's .mcp.json and the hermes config use today).
_SKILL_CANDIDATES = (
    Path(__file__).resolve().parent / "_guidance" / "SKILL.md",                     # installed wheel
    Path(__file__).resolve().parents[2] / "skills" / "driving-hpc" / "SKILL.md",    # source tree
)
_INSTRUCTIONS_POINTER = (
    "These tools drive real HPC: stand up (or reuse) a Globus Compute endpoint on a login node, then run shell work "
    "over it. Before you provision a billed compute block, present a spend gate, or handle a Globus/MFA login, READ "
    f"the resource {_GUIDANCE_URI} and follow it — it carries the operating rules (select → discover → gate → "
    "provision → wait; compute-only facilities; stop = draining vs down; never detach long jobs). If you cannot read "
    "the resource, each tool's own description is the fallback. To wait on several commands or jobs at once: wait_for."
)


@functools.cache
def _guidance_file(layouts: tuple[Path, ...], name: str) -> str | None:
    """The skill's file `name`, from the first of the `layouts` (each its SKILL.md) that has it, as it was when it was
    first read: a daemon may outlive the files it was installed with. None: no layout has it."""
    for skill in layouts:
        with contextlib.suppress(OSError):
            return skill.with_name(name).read_text()
    return None


def _guidance_text() -> str:
    """The full driving-hpc guidance (SKILL.md) served verbatim as an MCP resource, for hosts without a skill system.
    Found whether the server is installed (wheel) or run from the source tree; a graceful note if neither exists."""
    return _guidance_file(_SKILL_CANDIDATES, "SKILL.md") or (
            "hpc-bridge operational guidance is unavailable in this installation — rely on each tool's own "
            "description. (The driving-hpc SKILL.md could not be located.)")


def _reach_guidance_text() -> str:
    """The reach tools' guidance (the skill's reach.md, beside SKILL.md in either layout) served verbatim as an MCP
    resource while those tools are registered; a graceful note if it is missing."""
    return _guidance_file(_SKILL_CANDIDATES, "reach.md") or (
            "hpc-bridge's reach guidance is unavailable in this installation — rely on each reach tool's own "
            "description. (The driving-hpc reach.md could not be located.)")


def _server_instructions(wanted: bool | None = None) -> str | None:
    """The pointer, unless the host opts out (Claude Code, which loads the skill itself). `wanted`: what the host said
    (default: as HPC_BRIDGE_OMIT_INSTRUCTIONS says here)."""
    return _INSTRUCTIONS_POINTER if (not config.omit_instructions() if wanted is None else wanted) else None


# The tools that START reach work (batches, jobs and their envelope, campaigns and swarms) are
# opt-in, read ONCE here as the server starts (HPC_BRIDGE_REACH, config.reach): a change needs a restart. Off, the
# default, the server registers the REPL tools and those that manage reach work (`_register_tools`, at the end).
REACH = config.reach()
# Whether the jobs hpc-bridge writes start a steward (hpc_bridge.stewards), read ONCE here as the server starts
# (config.stewards, its one reader): a change needs a restart. Carried as AppCtx.stewards.
STEWARDS = config.stewards()
# Whether the stewards also sample their node and job (hpc_bridge.telemetry), read ONCE here (config.telemetry, its one
# reader). Carried as AppCtx.telemetry.
TELEMETRY = config.telemetry()


# The tool-call journal (opt-in: HPC_BRIDGE_JOURNAL=<path>). One JSON line per call — tool, arguments, the result the
# host received, duration — written by the SERVER, so it is the same record whatever MCP host drives it (Codex, Pi,
# Hermes, Claude Code…). Grading a host from its own session format meant one fragile reader per host; this is also
# what to ask a user for when a session went wrong. One-time codes are redacted; the file is created 0600.
_JOURNAL_REDACT = {"complete_preauth": ("code",), "complete_login": ("code",)}


def _journal_args(name: str, arguments: dict | None) -> dict:
    """A call's arguments as the journal keeps them: one-time codes redacted, and an `env`'s text — its requirements,
    its activate line — with every URL's credentials redacted (block environments, review R2-S8)."""
    safe = {k: ("<redacted>" if k in _JOURNAL_REDACT.get(name, ()) else v) for k, v in (arguments or {}).items()}
    env = safe.get("env")
    if isinstance(env, dict):
        safe["env"] = {k: (envs.redact(v) if k in ("requirements", "activate") and isinstance(v, str) else v)
                       for k, v in env.items()}
    return safe


def _journal_result(res: Any) -> Any:
    if isinstance(res, tuple) and len(res) == 2 and isinstance(res[1], dict):
        res = res[1]  # (content, structured): the structured payload is the tool's own model
    if isinstance(res, dict):
        return res.get("result", res) if set(res) == {"result"} else res
    texts = [getattr(b, "text", None) for b in (res or [])]
    return "\n".join(t for t in texts if t)


def _journal_write(path: str, record: dict) -> None:
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, "a") as fh:
            fh.write(json.dumps(record, default=str) + "\n")
    except OSError as exc:  # the journal is a record, never a reason a call fails
        print(f"hpc-bridge: journal write failed ({exc})", file=sys.stderr)


_JOURNAL_SEQ = itertools.count(1)


def _call_through(server: FastMCP, call_tool: Callable[..., Awaitable[Any]]) -> None:
    """Every tool call of `server` goes through `call_tool` from now on, which passes on what it lets through."""
    server._tool_manager.call_tool = call_tool  # type: ignore[method-assign,assignment]


def _install_journal(server: FastMCP) -> None:
    tm = server._tool_manager
    inner = tm.call_tool

    async def call_tool(name: str, arguments: dict, *args: Any, **kwargs: Any) -> Any:
        path = os.environ.get("HPC_BRIDGE_JOURNAL", "").strip()
        if not path:
            return await inner(name, arguments, *args, **kwargs)
        safe = _journal_args(name, arguments)
        t0 = time.monotonic()
        # `ts` / `seq` order calls by when they STARTED (the line is written when the call ends, and concurrent calls
        # finish out of order); `ts` also orders rows from several server processes sharing one journal
        record: dict[str, Any] = {"t": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "ts": round(time.time(), 6),
                                  "seq": next(_JOURNAL_SEQ), "pid": os.getpid(), "tool": name, "args": safe}
        who = resolve_agent(kwargs.get("context", args[0] if args else None))
        if who != IMPLICIT:   # a call that named its agent (hpc_bridge.agents): which one, as the server took it
            record["agent"] = {"id": who.id, "root": who.root, "name": who.name}
        try:
            res = await inner(name, arguments, *args, **kwargs)
        except BaseException as exc:
            record.update(error=f"{type(exc).__name__}: {exc}"[:1000], ms=int((time.monotonic() - t0) * 1000))
            _journal_write(path, record)
            raise
        record.update(result=_journal_result(res), ms=int((time.monotonic() - t0) * 1000))
        _journal_write(path, record)
        return res

    _call_through(server, call_tool)


def _install_headlines(server: FastMCP) -> None:
    """Every successful tool answer leads with ONE human-readable line (display.headline), once. An answer with a
    `summary` field (models.ToolAnswer: every single-object answer) carries it there, its first field: its content is
    the answer's JSON alone, which opens with it — the same answer as its `structuredContent`, as MCP recommends — so a
    host that renders either shows the line first. An answer without one (`list_facilities`' list) gets it as a text
    block before its content. Nothing else in the answer changes. A tool call that raises (an error result, `isError`)
    is left alone, as is a CallToolResult a tool builds itself and a call that asks for the raw answer
    (`convert_result` false: tests, and nothing else).

    Done here, in one place, as the journal is: the tool runs unconverted, its headline is built from the model it
    returned, a copy of that model gets it as its `summary` (never the tool's own object, which a session may hold),
    and FastMCP's own conversion (`fn_metadata.convert_result`, what Tool.run applies) makes the content and the
    structured payload. The journal, installed after this, records the structured payload, `summary` included
    (`_journal_result`)."""
    tm = server._tool_manager
    inner = tm.call_tool

    async def call_tool(name: str, arguments: dict, context: Any = None, convert_result: bool = False) -> Any:
        if not convert_result:
            return await inner(name, arguments, context=context, convert_result=False)
        t0 = time.monotonic()
        core.new_request()
        raw = await inner(name, arguments, context=context, convert_result=False)
        tool = tm.get_tool(name)
        if tool is None:   # (inner found it: it ran)
            raise ToolError(f"Unknown tool: {name}")
        try:
            call = _call_of(name, tool, arguments, context, time.monotonic() - t0)
        except Exception:  # noqa: BLE001 - a headline is a courtesy: it never fails the call
            call = display.Call(tool=name)
        line = display.headline(raw, call)
        summarized = isinstance(raw, ToolAnswer)
        if summarized:
            raw = raw.model_copy(update={"summary": line})
        try:
            out = tool.fn_metadata.convert_result(raw)
        except Exception as exc:   # as Tool.run words a failed conversion
            raise ToolError(f"Error executing tool {name}: {exc}") from exc
        if summarized or not (isinstance(out, tuple) and len(out) == 2):
            return out   # the line is the answer's first field; or a CallToolResult a tool built itself, as it is
        return [TextContent(type="text", text=line), *out[0]], out[1]   # a list answer: the line before its blocks

    _call_through(server, call_tool)


def _install_recent(server: FastMCP) -> None:
    """Every call's outcome is kept for a bug report by the client that made it, never another's of the same session
    (issue_report.remember, `ClientCtx.recent_calls`; `_core`): the tool (one of ours, else `<unknown tool>`), the
    answer's summary and its notice; for a call that raised, its error's type only (its words can quote the call's
    arguments). A record only: the answer, or the error, goes on unchanged."""
    tm = server._tool_manager
    inner = tm.call_tool

    async def call_tool(name: str, arguments: dict, *args: Any, **kwargs: Any) -> Any:
        context = kwargs.get("context", args[0] if args else None)
        try:
            out = await inner(name, arguments, *args, **kwargs)
        except Exception as exc:
            if (session := _core(context)) is not None:
                issue_report.remember(session.app, name, error=exc, ours=TOOL_TITLES)
            raise
        if (session := _core(context)) is not None:
            issue_report.remember(session.app, name, out, ours=TOOL_TITLES)
        return out

    _call_through(server, call_tool)


def _install_agent_stamp(server: FastMCP, grant: grants.Grant | None = None) -> None:
    """The reserved keys a harness's hook stamps into a call's arguments to say which agent calls (`_hpcb_agent`,
    `_hpcb_root`: hpc_bridge.agents) are taken off here, outermost — installed last, so the journal, a headline, the
    refusals and FastMCP's argument validation never see them, and no tool receives them (FastMCP would drop them
    unsaid: no schema has them) — and carried to `agents.resolve` for the call. A call without them runs as before.

    With `grant`, every call is its bearer's: what the call says of its agent, here or in `_meta`, goes no further."""
    tm = server._tool_manager
    inner = tm.call_tool

    async def call_tool(name: str, arguments: dict, *args: Any, **kwargs: Any) -> Any:
        clean, stamp = take_stamp(arguments)
        with agent_stamped(stamp) if grant is None else bearing(grant.bearer):
            return await inner(name, clean, *args, **kwargs)

    _call_through(server, call_tool)


def _install_grant(server: FastMCP, grant: grants.Grant) -> None:
    """The gate of a client that connected with a token (hpc_bridge.grants): its server has the tools of its role alone,
    and each call is held to what the token lets it do now, before the tool, on the arguments as the tool would get
    them. One that is not covered fails, saying its role and why; nothing ran."""
    tm = server._tool_manager
    inner = tm.call_tool
    tm._tools = {name: tool for name, tool in tm._tools.items() if name in grants.TOOLS[grant.role]}

    async def call_tool(name: str, arguments: dict, *args: Any, **kwargs: Any) -> Any:
        session = _core(kwargs.get("context", args[0] if args else None))
        try:
            if session is None:
                raise grants.NotGranted("the call is of no session")
            if (tool := tm.get_tool(name)) is None:
                raise grants.no_tool(grant)
            made = tool.fn_metadata.arg_model
            given = made.model_validate(tool.fn_metadata.pre_parse_json(arguments or {})).model_dump_one_level()
            more = grants.covered(session.app, grant, name, given, {
                field.alias or key: field.get_default() for key, field in made.model_fields.items()})
        except grants.NotGranted as exc:
            raise ToolError(f"Refused ({grant.reason}). Nothing ran: {exc}.") from None
        except ValidationError as exc:   # as Tool.run words it
            raise ToolError(f"Error executing tool {name}: {exc}") from exc
        return await inner(name, {**(arguments or {}), **more}, *args, **kwargs)

    _call_through(server, call_tool)


def _install_answers(server: FastMCP) -> None:
    """Every tool's answer goes to MCP's handler as the finished result, which it sends as it is. Given the parts, it
    checks the answer against the tool's output schema, and first that schema against JSON Schema's own: 26 to 62 ms
    for run_shell, poll_task or status, all of it on the event loop that a daemon's clients share. The answer was made
    from the same model that the schema was (`fn_metadata.convert_result`), so there is nothing left to check."""
    async def call_tool(name: str, arguments: dict[str, Any]) -> CallToolResult:
        out: Any = await server.call_tool(name, arguments)
        if isinstance(out, CallToolResult):   # one that a tool built itself
            return out
        content, structured = out if isinstance(out, tuple) else (out, None)
        return CallToolResult(content=list(content), structuredContent=structured)

    server._mcp_server.call_tool(validate_input=False)(call_tool)   # (as FastMCP does: each tool checks its arguments)


def _call_of(name: str, tool: Any, arguments: dict, context: Any, elapsed_s: float) -> display.Call:
    """What a headline may say of the call beside its answer, none of it agent text: the facility it was on, by its key
    (none with nothing bound), the shape it ran on (only one of the server's own), how long it took."""
    call, session = core.current_call(), _core(context)
    app = call.app if call is not None else session.app if session is not None else None
    facility = facility_key(app) if app is not None and not _no_facility_bound(app) else None
    shape = None
    if "shape" in (getattr(tool, "parameters", None) or {}).get("properties", {}):
        asked = (arguments or {}).get("shape", DEFAULT_SHAPE)
        shape = asked if asked in SHAPES else None
    return display.Call(tool=name, facility=facility, shape=shape, elapsed_s=elapsed_s)


def _operations_guidance() -> str:
    """The full hpc-bridge operating guidance (the driving-hpc skill) — how to select → discover → gate → provision →
    wait, compute-only facilities, stop semantics, and the long-job rule. Read it before consequential actions."""
    return _guidance_text()


def _reach_guidance() -> str:
    """The reach tools' guidance — sizing, spend and ending batches, scheduler jobs and their budget envelope,
    and campaigns. Read it with the operations guidance before starting any of that work."""
    return _reach_guidance_text()


_T = TypeVar("_T")
# How often a long tool call reports progress. Pi's MCP client gives EVERY request 60 s and restarts that timer on a
# progress notification for it (pi-mcp client.js handleProgress); without one, a 120 s run_shell sync-wait or a
# first SSH bootstrap was cut off by default. Other clients (Codex, Hermes) send no progress token or only log it —
# for them `report_progress` is a no-op.
_HEARTBEAT_S = 15.0


async def _heartbeat(ctx: Context, work: Awaitable[_T], label: str,
                     state: Callable[[float], str | None] | None = None) -> _T:
    """Await `work`, sending an MCP progress notification every `_HEARTBEAT_S` while it runs. Its message says what the
    call is doing where it knows (`state`, given the call's seconds so far: "allocating nodes on 'debug' — 3 min", from
    `_block_words` and its kin), else "still working (N s)". A cancelled call cancels the work coroutine (the semantics
    of awaiting it directly) — which does not cancel a command it already sent to the endpoint: an agent's run_shell /
    reset_session keeps tracking that command (`_dispatch_counted`)."""
    task = asyncio.ensure_future(work)
    t0 = time.monotonic()
    beats = 0
    try:
        while True:
            done, _ = await asyncio.wait({task}, timeout=_HEARTBEAT_S)
            if done:
                return task.result()
            beats += 1
            try:
                await ctx.report_progress(beats, None, f"{label}: {_beat_words(state, time.monotonic() - t0)}")
            except Exception:  # noqa: BLE001 - progress is a courtesy; it must never fail the call
                pass
    except asyncio.CancelledError:
        task.cancel()
        raise


def _beat_words(state: Callable[[float], str | None] | None, elapsed_s: float) -> str:
    """A heartbeat's words: what `state` says the call is doing, else "still working (N s)". `state` reads what this
    process holds (never a network call); a failure in it is the plain words, never a failed heartbeat."""
    try:
        words = state(elapsed_s) if state is not None else None
    except Exception:  # noqa: BLE001 - a heartbeat's words are a courtesy
        words = None
    return words if isinstance(words, str) and words else f"still working ({int(elapsed_s)} s)"


def _block_words(app: AppCtx, shape: str, elapsed_s: float) -> str | None:
    """What a long call waiting on `shape` is waiting for, as this process knows it, for its heartbeat: a Globus sign-in
    in the browser, the endpoint being set up over SSH, the login node coming up, the compute block's nodes being
    allocated (since its first cold poll, `Block.cold_since`) or its start. None once the block is up, or when nothing
    better than "still working" is known."""
    took = display.ago(elapsed_s)
    if (signing_in := _sign_in_words(app, elapsed_s)) is not None:
        return signing_in
    if facility_caps(app).facility_endpoint:
        if shape == "login":
            return None
    elif app.state.endpoint_id is None:
        return f"setting up the endpoint — {took}"
    rt = app.shapes.get(shape)
    up = rt is not None and rt.block.warm_confirmed_at is not None
    if shape == "login":
        return None if up else f"bringing up the login node — {took}"
    if rt is None or up:
        return None
    if rt.block.cold_since is not None:
        queue = rt.user_endpoint_config.get("partition")
        where = f" on {queue!r}" if isinstance(queue, str) and queue else ""
        return f"allocating nodes{where} — {display.ago(time.monotonic() - rt.block.cold_since)}"
    return f"starting the compute block — {took}" if rt.spend_confirmed else None


def _sign_in_words(app: AppCtx, elapsed_s: float) -> str | None:
    if app.login_flow is not None and app.login_flow.status() == "waiting":
        return f"waiting for the Globus sign-in in the browser — {display.ago(elapsed_s)}"
    return None


def _connect_words(app: AppCtx, elapsed_s: float) -> str | None:
    """A connect_facility's heartbeat words: the login shape (`_block_words`) of the facility it binds, once it has one
    — before that nothing of the facility the session was on, which it leaves as it is."""
    bound = app.call.bound or (app.here if app.here.implicit else None)   # (nothing connected yet: the first bring-up)
    return _block_words(app.on(bound), "login", elapsed_s) if bound is not None else _sign_in_words(app, elapsed_s)


def _command_words(app: AppCtx, shape: str, elapsed_s: float) -> str | None:
    """A run_shell's or reset_session's heartbeat words: the block it waits on (`_block_words`), else, with the block up
    and a command of the shape's out, that the command is running — for the call's seconds so far."""
    if (words := _block_words(app, shape, elapsed_s)) is not None:
        return words
    rt = app.shapes.get(shape)
    return f"command running — {display.ago(elapsed_s)}" if rt is not None and rt.inflight else None


def _doing(words: str) -> Callable[[float], str]:
    """A heartbeat's words for a call that does one thing the whole time: `words — <its seconds so far>`."""
    return lambda elapsed_s: f"{words} — {display.ago(elapsed_s)}"


async def ensure_endpoint_up(
    ctx: Context,
    shape: str = DEFAULT_SHAPE,
    partition: str | None = None,
    confirm_spend: bool = False,
    account: str | None = None,
    cores: int | None = None,
    memory_gb: float | None = None,
    gpus: int | None = None,
    nodes: int | None = None,
    whole_node: bool | None = None,
    walltime: str | None = None,
    env: EnvRequest | None = None,
    wait_s: float = 0.0,
    facility: _OnFacility = None,
) -> EndpointStatus:
    """Ensure the personal HPC endpoint is up; report whether its compute block is warm.

    `wait_s` (at most 90; default 0 answers at once): where the answer would be `provisioning` with a check sent to the
    block still out (its notice then offers the wait), wait up to that many seconds for that check, and answer once —
    up, the check's failure, or still coming up — instead of calling again and again. Waiting only watches: it never
    sends a check, starts, holds or confirms a block; this call's own arguments (terms, confirm_spend) apply once, as
    without it.

    Pass `partition` (from the discovery selection gate) to provision the scheduler block onto that
    partition; the choice persists for the session until changed (stop_endpoint keeps it; a new
    connect_facility or a teardown forgets it). Omit it to keep the facility default. Ignored for
    shape="login" (a login-node LocalProvider has no partition).

    Pass `account` (the allocation the user named, or chose from connect_facility's listing where it had one)
    to charge the scheduler block to it; like `partition`, it persists for the session and is ignored for
    shape="login".

    `confirm_spend` is the deterministic budget floor: a scheduler compute block will not start until
    you pass confirm_spend=True (once the user has agreed to the block's terms — see the
    driving-hpc skill). Without it the call returns status="needs_confirmation" and provisions
    nothing. Every spend answer carries `block`: the block's queue and account (each with where it came from),
    nodes and walltime — name them to the user; a confirming call's result carries it too, as a receipt.
    The acknowledgement covers the block it starts: it holds while that block lives, and once the
    block is gone (idle-released, past its walltime, or cancelled) the next call returns needs_confirmation
    with the reason — even one that passes confirm_spend=True — so the user is asked again for the new block.
    A different partition or account is a different block too: the call that changes them answers
    needs_confirmation (saying what becomes of the old block) unless it passes confirm_spend=True itself.
    A yes covers a block no bigger than the terms last stated to you: one that names more (nodes, cores, memory, GPUs,
    walltime) or can cost more starts nothing and returns needs_confirmation with that block's own terms; a block that
    is up stays as it is until the yes to them. Before the first block, send a bigger size without confirm_spend, ask
    the user with the terms it returns, then repeat the call with it.
    Not needed for shape="login" (free). The yes is the session's budget on that facility and account too: it opens one
    at the block's worst case, or adds the block's to it where it has no room (`envelope`: its cap, spent and remaining;
    the question says which). status="refused": reason "envelope_ceiling" where the operator's limit
    (HPC_BRIDGE_ENVELOPE_MAX) has no room for the block — a shorter or smaller one may fit, a yes changes nothing — and
    "envelope_unit" while a job counted there bills in another unit than the budget (the notice names the ways out).

    The block's size, per node — `cores`, `memory_gb` (GB), `gpus` — and `nodes` ask for what the work needs: a slice of
    a node, not a whole one, unless `whole_node=True` or the partition hands out only whole nodes. With none of them on
    a per-core partition the terms PROPOSE a modest slice (a few cores and their memory) for the user to confirm or
    change. `nodes` > 1 is one shell over the whole allocation, on the first node, like salloc: run work across the
    nodes with srun from it; nodes not used still bill. Like `partition`, the size persists for the session, and a
    change is a different block (spend is asked again). The terms never claim a slice they cannot show: where nothing
    shows a partition shares nodes they say a whole node (the default), and its cost. A size the partition cannot
    give (more than a node has, over a QOS per-job cap, a slice of a whole-node partition — on a facility's endpoint
    too) or that the facility's template does not take, and several nodes on a facility's endpoint, are refused before
    anything is submitted, saying why. Ignored for shape="login".

    `walltime` ("HH:MM:SS", whole minutes; hours may pass 24, "48:00:00") is how long the block may run — the
    terms' default is the facility's. Like `partition`, it persists for the session, and a change is a different
    block (spend is asked again). A facility endpoint whose template fixes the walltime refuses it. hpc-bridge does not
    know a queue's limit: the scheduler refuses an over-long block (`down`, REJECTED). Ignored for shape="login".

    `env` points the session's commands (both shapes), batch rows and jobs at a software environment, from now on:
    {"activate": "<shell line>"} for an existing one (`module load pytorch/2.4; conda activate ml`: run before each
    command, on any facility), or {"requirements": "<requirements.txt text>", "python": "3.12"?, "root": "<dir>"?}
    for one hpc-bridge builds — on an endpoint it stood up over SSH, on the login node (free), then activated per
    command. Neither changes the block: no new spend question. {} drops it. The answer's `env` says its state: a new
    built env still "building" takes over once it is ready — commands run in the session's current env (or none)
    meanwhile; a failed one leaves the session's env as it was. A built env is read-only: to add a package, change the
    requirements (another env). A built env on a facility's multi-user endpoint is not supported yet (refused): use
    "activate" there. The session's shell never keeps the env — only what a command itself changes (a PATH a command
    edits keeps the env's bin until it is set again)."""
    call = _call(ctx, facility)
    return await _heartbeat(ctx, call.ensure_endpoint_up(
        shape, partition, confirm_spend, account, cores, memory_gb, gpus, nodes, whole_node, walltime, env, wait_s,
    ), "ensure_endpoint_up", state=lambda t: _block_words(call.app, shape, t))


async def authenticate(ctx: Context, force: bool = False, mode: LoginMode | None = None,
                       stewards: bool = False) -> LoginStatus:
    """Log in to Globus from the terminal — the ONE credential hpc-bridge needs (it covers computing,
    starting an endpoint, and reading the facility registry). Normally you don't call this: a
    connect_facility that needs it returns phase="needs_login" with the same link. Call it to log in
    proactively, to get a FRESH link after one expired (~10 min), or with force=True to re-login.

    Returns `login_url` for the USER to open. `login_mode="browser"`: their browser completes it and
    this process receives the result — nothing to paste; just call connect_facility again afterwards.
    `login_mode="paste"` (remote/headless sessions): Globus shows a one-time code — ask the user to
    paste it and call complete_login(code). `mode="paste"` forces paste mode (e.g. no browser on this
    machine). Never ask for a Globus password.

    stewards=True asks instead the consent to the Academy exchange, one Globus consent page: compute blocks and
    campaigns on an endpoint hpc-bridge set up need it, and job stewards report through it (on a facility's own endpoint
    only they do, and it is optional). Call it when a notice says to."""
    return await _heartbeat(ctx, _call(ctx).authenticate(force, mode, stewards),
                            "authenticate (waiting for the Globus login)")


async def complete_login(code: str, ctx: Context, stewards: bool | None = None) -> LoginStatus:
    """Finish a paste-mode Globus login with the one-time authorization code the user pasted (from
    the page Globus showed after they approved). Single-use and short-lived — not a password, not a
    token. Only needed when authenticate()/connect_facility reported login_mode="paste".

    stewards=True: the code came from the page of the Academy exchange's consent (its notice says so); stewards=False:
    from hpc-bridge's login page. Unset, the link that is waiting decides."""
    return await _call(ctx).complete_login(code, stewards)


async def complete_preauth(
    code: str, ctx: Context,
    facility: Annotated[str | None, Field(description=(
        "The facility the code is for. Default: the one waiting for a code; name it when several are."))] = None,
) -> PreauthStatus:
    """Open the shared SSH connection to a facility that asked for a ONE-TIME CODE (TOTP / Duo passcode) — the
    FALLBACK after connect_facility returned needs_preauth with preauth_code_ok=true: the user's own terminal comes
    first (the preauth_command); use this only if they cannot run it. Ask the USER for the current code from their
    authenticator and pass it here; it is single-use and expires in seconds. NEVER pass a password: this tool
    refuses any login prompt that says "Password" (some passcode prompts do, ALCF's among them), and then the user
    opens the session in their own terminal with the preauth_command. On success, call connect_facility again."""
    return await _heartbeat(ctx, _call(ctx).complete_preauth(code, facility), "complete_preauth")


# MCP tool annotations. Codex lets a tool skip its approval prompt only when it is read-only (or non-destructive AND
# closed-world). Only the four that just read say so, and report_issue, the one closed-world tool: it writes a draft
# to a file of its own and reaches nothing else (posting is the agent's `gh`, on the user's yes). Every other tool
# reaches a remote facility. The spend gate is enforced by the server regardless of a host's approvals.
_READ_ONLY = ToolAnnotations(readOnlyHint=True, openWorldHint=True)
_DESTRUCTIVE = ToolAnnotations(readOnlyHint=False, destructiveHint=True, openWorldHint=True)
_LOCAL_DRAFT = ToolAnnotations(readOnlyHint=False, destructiveHint=False, openWorldHint=False)
_HINTS = {"list_facilities": _READ_ONLY, "poll_task": _READ_ONLY, "node_telemetry": _READ_ONLY,
          "wait_for": _READ_ONLY, "teardown_endpoint": _DESTRUCTIVE, "report_issue": _LOCAL_DRAFT}


def _shown(name: str) -> dict[str, Any]:
    """A tool's title and annotations as `add_tool` takes them: its title on the tool and in its annotations, with the
    read-only or destructive hint it has (`_HINTS`) and no other."""
    title = TOOL_TITLES[name]
    hints = _HINTS.get(name)
    extra = hints.model_dump(exclude_none=True, exclude={"title"}) if hints is not None else {}
    return {"title": title, "annotations": ToolAnnotations(title=title, **extra)}


async def list_facilities(query: str = "") -> list[CatalogSummary]:
    """List the HPC machines hpc-bridge can stand up, from the public facility registry (a Globus
    Search index, read anonymously — works with no login). Empty query lists all; a query filters by
    name/description.

    When the registry cannot be read (the network, or a Globus Search outage), it fails with the service's reason
    rather than an empty list — an outage is not "no facilities".

    Returns agent-safe summaries (no executable config or raw UUIDs). Pick one and call
    connect_facility(facility=…) to bind it and see the terms its first block would start on. No SSH, no
    provisioning, no spend."""
    return await core._list_facilities(query)


async def connect_facility(
    facility: str, ctx: Context, ssh_host: str | None = None, details: FacilityDetails | None = None,
    route: Literal["facility", "personal"] | None = None,
) -> ConnectFacilityResult:
    """Select an HPC facility and bring up its (free) login node, and state the terms its first billed block would
    start on (`block`: the default queue and its source, whether an account is needed and where to find it, size and
    walltime) — nothing is billed here.

    **A facility may offer two routes** (list_facilities' `routes`): `route="facility"`, its own multi-user endpoint
    (zero SSH, compute only: every command on a billed block, no free login-node commands, a stop drains and never
    cancels; with the reach tools on, campaigns drain-only and no Jobs or swarms), or `route="personal"`, an endpoint
    hpc-bridge stands up over SSH (free login-node commands, a stop that cancels; with the reach tools on, Jobs,
    campaigns and swarms too). With two routes and no `route`, it answers phase="choose_route" and does nothing else:
    propose one from what the user wants (login-node commands or a stop that cancels — and, with the reach tools on,
    campaigns, Jobs or swarms → personal; quick compute → facility), ask once, then call again with route=. The session
    keeps the answer (a startup pin's route too). A facility with one route needs none.

    **This is the ENTRY POINT for reaching any facility — ALWAYS call it first** (before login_shell,
    and before reasoning about SSH/Duo yourself): it decides whether SSH is even needed. Don't
    pre-check for an SSH master or assume a password/Duo is required — call this and let it tell you.

    **A session can hold several facilities at once.** Connecting another adds it: the ones connected before keep their
    blocks, commands and jobs, and the notice names them. Your calls that name no `facility` are for the one you
    connected last; give any other its name (`facility=`).

    **Reconnecting to a facility you've used before? Pass its `ssh_host`.** connect_facility resolves
    the config from the LOCAL cache (a previously-confirmed BYO facility) with **no SSH probe**, then
    reuses the still-online endpoint over the web (`reused: true`) — a **fully zero-SSH reconnect, no
    re-auth**. So a known MFA facility reconnects with NO Duo prompt while its endpoint is up.

    `facility` is an id/subject/alias from list_facilities() (e.g. "anvil"). This binds the facility,
    stands up the login shape (SSH cold-bootstrap once, or reuse an online endpoint — no scheduler
    account needed), lists your allocations where the facility has a listing it can read (otherwise the
    account is the user's to name), and returns phase="needs_account". Before the first block ask the
    user, in one question, for what they have not said (the account, whether the queue is OK): their yes
    is the spend confirmation, sent with their answer in one ensure_endpoint_up call.
    phase="provisioning" ⇒ login node still warming — call again shortly (where its check is out, the notice offers
    ensure_endpoint_up(shape='login', wait_s=60), which waits for it in one call).

    NOT in the catalog and not cached → discover, don't interrogate. Pass `ssh_host` (login
    host/alias; SSH user+key come from the environment) and the tool PROBES the login node →
    phase="proposed_facility_details" with a draft — review/correct it with the user (above all
    `interface`), then call again with details=… (leave env_setup out: the server keeps the proposed one) to
    register the session facility (then CACHED for
    zero-SSH reconnects; the canary validates). phase="needs_preauth" ⇒ the host needs a one-time
    interactive login (password/MFA) — relay its `preauth_command` for the user to run in THEIR OWN
    terminal; never handle the secret. neither ssh_host nor details ⇒ needs_facility_details."""
    call = _call(ctx)
    return await _heartbeat(ctx, call.connect_facility(facility, ssh_host, details, route), "connect_facility",
                            state=lambda t: _connect_words(call.app, t))


async def stop_endpoint(ctx: Context, jobs: core.Ending = None, campaigns: core.Ending = None,
                        swarms: core.Ending = None, facility: _OnFacility = None) -> EndpointStatus:
    """Stop spending on the HPC compute block. On an endpoint hpc-bridge stood up over SSH it cancels the billed
    scheduler block over the login endpoint (no SSH) and **leaves the login-node endpoint online** so a later
    reconnect reuses it with zero SSH — "stop" means stop spending, not tear the endpoint down; `down` (with
    `spend_stopped` true) means nothing of ours is left to bill there: the scheduler no longer lists the block, or there
    was none to cancel. `draining` means this is not confirmed yet: call it again when its notice says. On a facility
    multi-user endpoint NO cancel is issued (hpc-bridge has no cancel channel there): it stops submitting and answers
    `draining`, which is final, naming the block's scheduler job (`block_job_id`), the latest it can bill until, and
    the command the user runs to end it now — relay those; do not check from here afterwards. Call when you're done
    with a compute block. In a new session with nothing connected yet it still works: it releases the blocks an earlier
    session of hpc-bridge left running (from hpc-bridge's own record, checked against the scheduler), with the same
    `down` / `draining` meaning. It stops one facility's spend: what the session still has up on its others is in
    `elsewhere`, each with the call that stops it.

    Jobs (submit_job's, or hand submits it adopted) that can still bill make a stop ASK first: it answers
    `needs_confirmation`, names each job (`jobs`) and does nothing. Ask the user, then call stop_endpoint(jobs="cancel")
    — cancel them too (`down` only once the scheduler lists none) — or stop_endpoint(jobs="keep") — release only the
    endpoint's blocks and leave the jobs running under their envelope and deadline (`draining`, naming how to end
    them). Either way nothing new is admitted afterwards.

    A campaign of this endpoint (open_campaign) that can still bill makes a stop ASK first too, naming each:
    stop_endpoint(campaigns="cancel") aborts each campaign (its own pool's user endpoint and blocks) and stops;
    stop_endpoint(campaigns="keep") releases only the session's block and leaves each campaign's pool running what it
    has out — it admits nothing more (`draining`, naming it). A swarm (open_swarm) whose job can still bill makes it
    ask too: swarms="cancel" ends its job; swarms="keep" leaves it running to its deadline (`draining`).

    With more than one kind live it asks about every one in ONE question and does nothing until every answer is in:
    send them all in one call, as its notice names it (stop_endpoint(jobs=…, campaigns=…))."""
    return await _heartbeat(ctx, _call(ctx, facility).stop_endpoint(jobs, campaigns, swarms), "stop_endpoint",
                            state=_doing("releasing the block"))


async def teardown_endpoint(ctx: Context, jobs: core.Ending = None, campaigns: core.Ending = None,
                            swarms: core.Ending = None, facility: _OnFacility = None) -> EndpointStatus:
    """FULLY tear down the login-node endpoint (gce stop + delete over SSH) — the rare 'destroy it'
    operation. **Normally do NOT call this.** The login endpoint is DESIGNED to stay online for
    zero-SSH reuse and costs nothing (a free login-node process, no allocation); `stop_endpoint`
    already halts ALL spend by releasing the billed block. Only call this when the user EXPLICITLY
    insists on removing the endpoint entirely. It is refused, with nothing changed, while another running hpc-bridge
    session of theirs has a block on that endpoint: stop_endpoint in that session comes first. Afterwards, do not call
    run_shell (it re-provisions).
    The login-node ops can take a few minutes on a slow filesystem: a `tearing_down` status means they are
    still running — call teardown_endpoint again in about a minute to confirm `down`; call nothing else
    meanwhile. Where the login node's SSH asks for the user's own login (a one-time code, a password) and no shared
    connection is open, the first call instead hands that login to the user's own terminal (`preauth_command`;
    `complete_preauth` only as its fallback for a one-time code); once it is open, call teardown_endpoint again.
    A campaign of this endpoint (open_campaign) that can still bill makes the first call ask and do nothing — a
    teardown ends its pool too: teardown_endpoint(campaigns="cancel") aborts each first once the user agrees (to keep
    one, stop_endpoint(campaigns="keep") instead). Where the question offers campaigns="keep", the campaign's blocks are
    jobs of their own: those that run outlive the endpoint, admit nothing more, and are named with what ends them
    (`draining`); those still in the queue are cancelled.
    A swarm whose job can still bill makes it ask the same way (swarms=).
    Jobs-mode jobs (submit_job's, or hand submits it adopted) that can still bill make it ask too, naming each (`jobs`):
    teardown_endpoint(jobs="cancel") cancels them before the endpoint goes (`down` only once the scheduler lists none);
    teardown_endpoint(jobs="keep") tears down and leaves them running under their envelope (`draining`, naming them and
    how to end them; ending one later needs connect_facility first). Either way nothing new is admitted into their
    envelope. With more than one kind live it asks about every one in ONE question and does nothing until every answer
    is in: send them all in one call, as its notice names it."""
    return await _heartbeat(ctx, _call(ctx, facility).teardown_endpoint(jobs, campaigns, swarms), "teardown_endpoint",
                            state=_doing("tearing down the endpoint"))


async def login_shell(command: str, ctx: Context, facility: _OnFacility = None) -> LoginShellResult:
    """Run a READ-ONLY command on the HPC login node over a FRESH SSH connection — the
    cold-start discovery escape hatch (`sinfo`, `sacctmgr`, `echo $SCRATCH`) for when no
    endpoint exists yet. It provisions nothing and costs no allocation — unless the command itself
    submits a scheduler job (sbatch/qsub/srun/salloc), which bills the allocation like a block and
    needs the user's spend confirmation first.

    Prefer `run_shell(command, shape="login")` once an endpoint is up: that runs the same
    login-node command THROUGH the endpoint (over the network), avoiding a fresh SSH — which
    on an MFA facility can force a re-auth. SSH is meant to be a one-time bootstrap, not a
    channel. Only available for an SSH facility (a catalog machine via HPC_BRIDGE_MACHINE or
    connect_facility), not local dev."""
    return await _heartbeat(ctx, _call(ctx, facility).login_shell(command), "login_shell",
                            state=_doing("command running on the login node"))


async def transfer_file(
    ctx: Context,
    direction: Annotated[Literal["put", "get"], Field(description=(
        "\"put\": from this computer to the facility. \"get\": from the facility to this computer."))],
    local_path: Annotated[str, Field(description="The file on this computer: an absolute path, or one from ~.")],
    remote_path: Annotated[str, Field(description=(
        "The file on the facility: an absolute path, or one from your home directory there. No variable is expanded: "
        "ask run_shell for $SCRATCH first."))],
    overwrite: Annotated[bool, Field(description="Replace a file that is already at the destination.")] = False,
    facility: _OnFacility = None,
) -> TransferResult:
    """Copy ONE small file (at most 1 MiB) between this computer and the facility, over the endpoint: a script, a
    config, a small input or result. No SSH, and what is in the file never appears in the answer, so use it rather than
    printing or pasting a file through run_shell. Any content works, binary too; both ends check its SHA-256, and the
    file is put in place whole or not at all.

    Name the file itself at both ends: a directory or a symbolic link is refused, the destination's directory must be
    there, and a file already there stays unless overwrite=True. Bigger files, and directories: scp or rsync over the
    user's own SSH login, or Globus Transfer (or pack a directory into one small archive first).

    It costs nothing. On an endpoint of the user's own it runs on the free login node, so write to a filesystem the
    compute nodes share, not to /tmp. A facility's own endpoint has no login node: there it uses the compute block while
    one is up and idle, and answers refused (`no_warm_block`, `block_busy`) otherwise; it never starts a block. With no
    answer within a minute it becomes a task, which the notice names: poll_task says how it ended."""
    return await _heartbeat(ctx, _call(ctx, facility).transfer_file(direction, local_path, remote_path, overwrite),
                            "transfer_file")


# run_shell's `wait_s`
_CommandWait = Annotated[float | None, Field(description=(
    "How long this call waits for the command to end before it answers phase=\"running\" with its task_id, in seconds: "
    "0 to about 120. Default: about 120."))]


async def run_shell(command: str, ctx: Context, session_id: str = "default", shape: str = DEFAULT_SHAPE,
                    facility: _OnFacility = None, wait_s: _CommandWait = None) -> ShellOutcome:
    """Run a shell command on the warm HPC compute block.

    `shape` picks the execution target on the same endpoint: "compute" runs on a
    scheduler block (heavy compute, billed, idle-released); "login" runs on the login
    node via a LocalProvider (lightweight, no allocation). A batch job submitted from either shape
    (sbatch/qsub/salloc, or srun from the login node) bills the allocation like a block, outside
    hpc-bridge's tracking, so it needs the user's spend confirmation first. Sessions (cwd/env)
    persist per session_id within a shape. A billed shape whose spend is not confirmed answers
    phase="needs_confirmation" (nothing runs), with `block`: the block's queue and account, each with
    where it came from, and its size — name them to the user. Commands run in the session's env (ensure_endpoint_up's
    `env`); phase="env_building": nothing ran, that env is being built (or rebuilt) on the login node.

    LONG WORK: run it as a normal (foreground) command — do NOT background/detach it. A command
    still running past the sync-wait comes back phase="running" with a task_id; poll it with
    poll_task(task_id) until phase="complete". The task runs up to the block walltime and keeps the
    block warm while it runs, so it won't be cut or idle-released — but a *detached* process is not a
    task, so the block would idle-release out from under it (issue #21).

    A PROGRAM THAT RUNS ON (a server, a daemon): run it as a command too, with a short `wait_s` (5, say), in a
    session_id of its own: the call comes back with its task_id in seconds, on a block that is up. status(detail=
    "services") then says where it listens, and wait_for([task_id]) waits for its end."""
    return await run_shell_reach(command, ctx, session_id, shape, facility=facility, wait_s=wait_s)


# run_shell with the reach tools on (HPC_BRIDGE_REACH=1): an envelope's yes and a swarm's node, after its own words
_RUN_SHELL_REACH_DOC = """
    While a budget envelope of this session is open (submit_job), a hand sbatch/qsub answers
    phase="needs_confirmation" and runs nothing; after the user's yes, call it again with confirm_spend=True: its jobs
    are held, adopted into the envelope (`jobs`, their job- ids) and released. confirm_spend never confirms a block.

    In a swarm, `node` is a node handle ("hnd-…", from assign_node): the command runs on that node of the swarm's job,
    in `session_id`'s shell there, through the node's counterpart (never a block); a long one is polled with
    poll_task("hnd-….n"). `wait_s` there: 20 unless said, 60 at most. phase="no_answer": the node's answer did not come
    back in time, so what the command did is unknown (not failed) — the notice says what to do. The node is your own:
    give it back with cancel("hnd-…")."""


async def run_shell_reach(
    command: str, ctx: Context, session_id: str = "default", shape: str = DEFAULT_SHAPE, confirm_spend: bool = False,
    node: str | None = None, facility: _OnFacility = None, wait_s: _CommandWait = None,
) -> ShellOutcome:
    call = _call(ctx, facility)
    return await _heartbeat(ctx, call.run_shell(command, session_id, shape, confirm_spend, node, wait_s), "run_shell",
                            state=None if node is not None else lambda t: _command_words(call.app, shape, t))


async def poll_task(task_id: str, ctx: Context, wait: float = 0.0, facility: _OnFacility = None) -> ShellOutcome:
    """Retrieve the result of a long task that run_shell returned as phase="running" (with a task_id).

    Returns phase="complete" (exit_code, stdout, stderr) once the task finishes, or phase="running"
    if it's still going — poll again. `wait` optionally blocks up to that many seconds for the result
    before returning (at most 600; default 0 = check once and return now): one call can wait out a long
    task, where a `sleep N; squeue` loop in run_shell would hold one of the login shape's two workers. The task runs
    up to the block walltime and the block stays warm while it runs, so a long job never needs detaching. An unknown
    or ended task_id returns a failed outcome explaining why (already retrieved, or the block was
    stopped/repointed). One with no result past its ceiling still reads phase="running" — it may only be queued
    behind a relaunching block — and its notice says how to abandon it instead. A swarm node's command (a task_id
    "hnd-….n") waits at most 60 s a call (the node's own cap): a longer `wait` is cut to 60, and a running answer
    says so — poll again; phase="no_answer" is an answer that did not come back in time (unknown, not failed)."""
    return await _heartbeat(ctx, _call(ctx, facility).poll_task(task_id, wait), "poll_task",
                            state=_doing("waiting for the task's result"))


async def reset_session(
    ctx: Context, session_id: str = "default", shape: str = DEFAULT_SHAPE, facility: _OnFacility = None,
) -> ShellOutcome:
    """Clear a session's persisted working directory and environment (fresh slate). Like run_shell, a reset still
    waiting past the sync-wait (queued behind other work on the block) comes back phase="running" with a task_id."""
    call = _call(ctx, facility)
    return await _heartbeat(ctx, call.reset_session(session_id, shape), "reset_session",
                            state=lambda t: _command_words(call.app, shape, t))


async def run_batch(
    ctx: Context, command: str | None = None, rows: list[Any] | None = None, task_walltime_s: float | None = None,
    results_dir: str | None = None, session_id: str = "default", shape: str = DEFAULT_SHAPE, idempotent: bool = False,
    confirm_spend: bool = False, batch_id: str | None = None, cores: int | None = None, memory_gb: float | None = None,
    gpus: int | None = None, concurrency: int | None = None, pin: bool | None = None, pilot: int = 0,
    env: EnvRequest | None = None, campaign_id: str | None = None, facility: _OnFacility = None,
) -> BatchStatus:
    """Run ONE command once per row, many rows, on the session's confirmed compute block — instead of a run_shell
    per row. hpc-bridge keeps the backlog and sends rows as the block's slots free; a durable ledger records every row,
    so the batch survives this server.

    SIZE THE ROWS the sbatch way, per row as submit_job's array tasks: `cores` (CPUs per row, as -c counts them),
    `memory_gb` (per row; a row past it is killed: why "memory"), `gpus` (per row, each its own) and `concurrency` (at
    most this many at once, as --array=…%N). With NO block confirmed yet the block is DERIVED from them (concurrency ×
    the row + one CPU and one worker for your interactive commands) and the spend question names it: the sized call
    quotes it (nothing starts), and the same call with confirm_spend=True — the user's yes to THOSE terms — starts it;
    a yes for a derived block no answer has shown yet is answered with its terms, never started. With no size it
    answers phase="needs_sizing" with `facts` (the block's or the partition's CPUs, memory, GPUs and how many rows each
    size fits) — ask the user in those terms. On a confirmed block the size is checked against what the block measured
    (a row that cannot fit is refused with the numbers; too many at once is capped and said); a CPU block with no size
    given runs 1-CPU rows, the block's share of memory each, as many as fit (said in `sizing.defaulted`). Each row is
    pinned to its own CPUs (`pin=False`: not pinned) with OMP/MKL/OPENBLAS/NUMEXPR_NUM_THREADS and PYTHON_CPU_COUNT set
    to its cores. `pilot=1` (or 2): that many rows run alone with the whole block, then phase="needs_sizing" with a
    `proposal` (cores, memory) from what they used (a pilot of EVERY row runs to "done", its answer carrying the
    `proposal` for the next batch); resume with run_batch(batch_id=…, cores=…, memory_gb=…) — a
    resize changes only what it names (memory, unnamed, is the block's share again) and is kept even when the block
    still needs the user's yes (add confirm_spend=True once they give it). Every
    result carries its peak_rss_mb, cpu_s and nproc; status names rows that ran over their size.

    `command`: shell, with `{name}` for each field of a row and `{index}` for the row's number — written BARE, never
    inside quotes, a here-document, arithmetic, [[ ]], ${…} or backticks: each value reaches the command as one word,
    as data (the environment variable HPCB_F_<name>). The command is your own code, as run_shell's is: a lint refuses
    the obvious mistakes, but it is not a security boundary. Never hand a value to eval, sh -c, ssh or an interpreter
    as code, nor pipe it into one. A value starting with `-` can be read
    as an option: put `--` before its placeholder (run_batch names such rows). For an inner program pass it as an
    argument or read
    $HPCB_F_<name> from the environment in a here-document with a quoted delimiter (<<'EOF'). Other braces such as
    ${HOME} stay as written. `rows`: a list of objects with identifier keys, e.g.
    [{"n": 1}, {"n": 2}], or of plain values, bound as `{row}`. `task_walltime_s` (required): the most seconds one row
    may run — it is killed then (rc 124), and a row is admitted only while the block has task_walltime_s + 30 s of
    walltime left. Each row's stdout/stderr are kept (capped) in the batch's own dir, `<results_dir>/<batch id>/`
    (default: under the facility's scratch root); a result carries the exit code, the output's tail and a pointer to
    the file.

    Spend: the same floor as ensure_endpoint_up — an unconfirmed block answers phase="needs_confirmation" with `block`
    (nothing recorded); confirm_spend=True confirms ONE block, as there. When the block ends (its walltime, a reap, a
    stop, a server restart) the batch pauses at needs_confirmation with a `reason`; resume it only after the user's yes
    with run_batch(batch_id=…, confirm_spend=True). `idempotent=True` lets a row lost with its worker run again
    (3 times at most, then it is `lost`); it also decides whether rows killed at the default memory (the block's share,
    not a size the user chose) run again once the user resizes the batch — without it they stay failed.
    `env` (as ensure_endpoint_up's; omitted: the session's env) is the batch's own: every row runs in it, the session's
    stays the session's, and no new block is asked for; a row whose env is gone from its node runs nothing and waits
    for its rebuild. A batch's env is fixed at its start: env= with batch_id= is refused.
    `campaign_id` (open_campaign's `camp-…`): the rows go to that campaign's OWN pool — several blocks, never the
    session's — with no spend question (the campaign's envelope is the approval); the pool's size is the rows' (no
    cores=/memory_gb=/gpus=/concurrency=), and task_walltime_s must be at most the campaign's own. A paused campaign
    admits nothing: resume it on the user's yes with open_campaign(campaign_id=…, confirm_spend=True).
    Follow it with status(id, wait_s=60); stop it with cancel(id)."""
    return await _heartbeat(ctx, _call(ctx, facility).run_batch(
        command, rows, task_walltime_s, results_dir, session_id, shape, idempotent, confirm_spend, batch_id, cores,
        memory_gb, gpus, concurrency, pin, pilot, env, campaign_id), "run_batch")


async def submit_job(
    ctx: Context, command: str | None = None, session_id: str = "default", account: str | None = None,
    partition: str | None = None, nodes: int | None = None, cores: int | None = None, memory_gb: float | None = None,
    gpus: int | None = None, whole_node: bool | None = None, walltime: str | None = None, array: str | None = None,
    depends_on: list[str] | None = None, adopt: str | None = None, envelope: EnvelopeRequest | None = None,
    confirm_spend: bool = False, exclude_jobs: list[str] | None = None, env: EnvRequest | None = None,
    facility: _OnFacility = None,
) -> JobStatus:
    """Run `command` as a SCHEDULER JOB that outlives any endpoint (long walltime, arrays, dependencies) — SSH
    facilities only. The job carries the session's cwd and env (`session_id`); hpc-bridge writes it a frozen job.sh
    and tracks it in its ledger. Size as for ensure_endpoint_up (`partition`, `account`, `nodes`, `cores`,
    `memory_gb`, `gpus`, `whole_node`) plus `walltime` (HH:MM:SS; omitted: the session's block walltime, as
    ensure_endpoint_up's — name the job's own). `array`: task indices, e.g. "0-19" or "0-19%4"
    (at most 4 at once); `{index}` in the command is each task's index, written BARE (as run_batch's placeholders).
    `depends_on`: job- ids that must finish first. `adopt`: a scheduler job id submitted by hand, to bring under the
    envelope.

    Spend: every job runs under a budget ENVELOPE the user approves once — the first call answers
    phase="needs_confirmation" with `terms` (the job's worst case: EVERY array task × its size × (walltime + the 3
    min a facility may bill past it)) and the
    `envelope` it would open (cap, deadline ≤ 24 h by default, site backstop "none" unless the user names one).
    Nothing is submitted until the user's yes comes back as confirm_spend=True (with `envelope={cap, deadline_hours,
    max_jobs, site_backstop, …}` when the user set them). Later jobs that fit are admitted at once; one that does not
    answers needs_confirmation, reason "envelope_exhausted" — ask the user, never split the work to fit. A later
    session asks again ("envelope_new_session"). phase="busy" (hpc-bridge's login channel was still busy with a
    scheduler command of its own, or the accounting could not be read before the envelope's first job): nothing was
    submitted or refused — make the same call again shortly, no new yes. refused, reason "envelope_unit": a job the
    meter counts bills in another unit than the envelope (node-hours vs billing units, never added nor converted) —
    wait for it, or the user cancels it, or exclude_jobs. `exclude_jobs`: scheduler ids of jobs the meter counts that
    the user says are not theirs to count (with confirm_spend=True) — never one of hpc-bridge's own blocks (this
    session's, a pilot taken for it while its job is not known, another session's), which is always counted
    (refused); inside an open envelope while the session's block's job is not known, never a job the envelope's last
    reading did not list (refused: read it with status first; one the reading does not list is not counted — call
    again without it). Follow a job with
    status("job-…"), the envelope
    with status("env-…"); end them with cancel(id, "abort"). `env` (as ensure_endpoint_up's; omitted: the session's
    env): the env the job's script activates before its command (frozen in it)."""
    return await _heartbeat(ctx, _call(ctx, facility).submit_job(
        command, session_id, account, partition, nodes, cores, memory_gb, gpus, whole_node, walltime, array, depends_on,
        adopt, envelope, confirm_spend, exclude_jobs, env), "submit_job")


async def status_tool(ctx: Context, id: str | None = None, detail: str = "summary",  # noqa: A002
                      offset: int = 0, limit: int = 50, wait_s: float = 0.0, facility: str | None = None,
                      active_only: bool = False) -> BatchStatus:
    """How a batch (a `batch-…` id from run_batch) stands: counts by state, and the rows themselves with
    detail="failed" (failed / lost ones, with exit codes) or detail="page" (every row, `offset`/`limit`). `wait_s` (at
    most 90, for any kind of id) waits until it is over, its phase changes, a swarm's node is ready, or one more row,
    task or job of it fails, is lost or is of unknown fate — those that complete cleanly are counted, not waited on
    (wait_for waits for several ids). It collects results and keeps a running batch going; it never resumes a paused
    one (phase="needs_confirmation": see `reason`). From another hpc-bridge server it reads the ledger (`owner` names
    the server that runs the batch). A `job-…` id (submit_job) answers kind="job" with `job` (state, exit code, charged
    and still committed, the scheduler's reason) and its `envelope`; an `env-…` id answers
    kind="envelope": what it holds, what remains, what still bills — each read with one scheduler call. With NO id it
    lists the ledger (kind="list", `entries`): every batch, job, envelope, campaign and swarm (its nodes by state),
    active first then newest, a page at a time (`offset`/`limit`), optionally only `facility`'s or only active ones
    (`active_only`); a pure read that starts
    nothing, and names any active record that looks abandoned (`stale`). A `camp-…` id (open_campaign) answers
    kind="campaign" with `campaign` (its state, window, chunk, blocks seen, rows by state) and its `envelope`; phase
    open | needs_confirmation (paused: `reason`) | draining (aborting) | closed. A `swm-…` id (open_swarm) answers
    kind="swarm" with `swarm`: its jobs, how many nodes are in each state, and what is wrong (`anomalies`); each node
    and worker too where they are 16 or fewer, else with detail="nodes", a page at a time (`offset`/`limit`); a worker
    sees its own nodes. detail="services" answers kind="services" with `services`: the ports that programs on your
    nodes say another job can use (`host`, `port`, `ready`), those up now; with an id, that one's, the ended ones too
    (`ended`) unless `active_only`. An agent of a swarm also sees, by their ids, its coordinator's other open
    swarms'."""
    return await _heartbeat(ctx, _call(ctx).status(id, detail, offset, limit, wait_s, facility, active_only), "status")


async def node_telemetry(
    ctx: Context,
    id: Annotated[str | None, Field(description=(  # noqa: A002
        "A job-, batch-, camp-, swm- or hnd- id, or \"block\" for the compute block. Default: all that this session's "
        "facilities hold."))] = None,
    facility: Annotated[str | None, Field(description="Only this facility.")] = None,
    hours: Annotated[float, Field(description="How far back to look, 168 at most.")] = 1.0,
    detail: Annotated[Literal["summary", "series"], Field(description=(
        "\"series\" adds each node's samples over `hours`, at most 20 points, for at most 4 nodes."))] = "summary",
    offset: int = 0,
    limit: Annotated[int, Field(description="Nodes in one answer, 1 to 50.")] = 16,
) -> TelemetryView:
    """How busy the nodes of your jobs, blocks, campaigns and swarms are: CPU, memory and GPU use, sampled once a minute
    on each node, and what looks wrong (`flags`, explained in `flag_meanings`): a process killed for memory, memory near
    its limit, a GPU or CPUs idle while they bill. Per job: nodes held and reporting, what it has billed, its walltime
    left. Per node, those with flags first: its newest sample, `age_s` old. A node that sent no sample is unknown, not
    idle (`not_sampled_why`).

    A program can add numbers of its own (a loss, a step, a rate): written as one flat JSON object of numbers to the
    file that $HPCB_METRICS_FILE names, where that is set, they come back as `custom`.

    It only reads: it starts, changes and bills nothing. A worker of a swarm sees only the nodes it holds."""
    return await _heartbeat(ctx, _call(ctx).node_telemetry(id, facility, hours, detail, offset, limit),
                            "node_telemetry")


async def wait_for(
    ctx: Context,
    ids: Annotated[list[str], Field(description=(
        "1 to 20 ids, on any connected facility: batch-, job-, env-, camp- and swm- ids, and the task_id of a command "
        "that still runs (compute-1, hnd-….1)."))],
    wait_s: Annotated[float, Field(description="How long to wait at most, 90 s at most.")] = 60.0,
) -> WaitResult:
    """Wait for several things at once — commands still running, jobs, batches, campaigns, swarms — until the first of
    them has news: it is over, its state changed, a swarm's node is ready or answers no more, or one more row, task or
    job of it failed. A row or an array task that completes cleanly is counted and does not end the wait. An id that is
    over already, or not known, ends it at once.

    phase="changed": `woke` names the ids with news, and `items` says how each id is now, with no output — read that
    with poll_task(id) or status(id). `changed` is since this call began: for what changed between two calls, compare
    `state` with the last answer. phase="timed_out": nothing changed; call again, or do other work first. Leave an id
    that is `done` out of the next call. For a compute block that is coming up use ensure_endpoint_up(wait_s=90).

    It only reads: it starts, stops and bills nothing, and a running command keeps running if you stop waiting."""
    return await _heartbeat(ctx, _call(ctx).wait_for(ids, wait_s), "wait_for")


async def cancel_tool(ctx: Context, id: str, mode: str = "drain",  # noqa: A002
                      facility: _OnFacility = None) -> CancelResult:
    """Stop a batch. mode="drain": admit nothing more, let the tasks in flight finish, keep the backlog (resumable with
    run_batch(batch_id=…, confirm_spend=True)). mode="abort": cancel the backlog and end the tasks in flight (each is
    killed within a few seconds, rc 143, when the notice says the marker was written). status="draining" while any
    task is still in flight — call again — and "down" once none is; `blocks_left` names every block of ours that can
    still bill. A `job-…` id: abort cancels the job (drain only its pending array tasks); an `env-…` id: drain admits
    nothing more, abort cancels every job of the envelope; "down" only once the scheduler lists none of them. A
    `camp-…` id (open_campaign): drain admits nothing more and lets what is out finish ("down" once nothing is out and
    the scheduler lists nothing of its pool); abort retires its config, drops its backlog and ends ITS pool — its user
    endpoint and its blocks only, never another campaign's, a job's or the session's block ("down" once nothing of it
    is listed or running). A `swm-…` id (open_swarm): its coordinator ends the swarm — abort: `qdel` of its job now;
    drain: its commands get TERM, then the job ends ("down" once the scheduler lists it no more); the `job-…` id of
    one of its jobs ends that job alone (its lead may, but for the last one). An `hnd-…` id (a node handle): the node
    given back — free, still billed, given again with assign_node."""
    return await _heartbeat(ctx, _call(ctx, facility).cancel(id, mode), "cancel")


async def open_campaign(ctx: Context, pool: CampaignPool | None = None, envelope: EnvelopeRequest | None = None,
                        confirm_spend: bool = False, campaign_id: str | None = None,
                        exclude_jobs: list[str] | None = None, facility: _OnFacility = None) -> CampaignResult:
    """Open a CAMPAIGN: a pool of blocks of its own (its own user endpoint), for many rows over hours — run_batch(…,
    campaign_id=…) sends rows to it. The pool starts with NO block (init_blocks 0) and holds none when idle
    (min_blocks 0): its first block starts with the first row, and it runs up to max_blocks one-node blocks at once.

    On a facility multi-user endpoint (Polaris, …) a campaign is DRAIN-ONLY: hpc-bridge has no channel to that
    facility's scheduler, so cancel(campaign_id, "abort") is refused and a drain answers "draining" for good, naming
    each block job and the user's own qdel/scancel. The pool takes what the facility's template renders: keys it fixes
    otherwise are refused by name (not_rendered), and gpus=N there pins one worker per GPU (available_accelerators).

    What a row's processes can use is the CPUs of the block's worker: on Slurm one job step, bound to its
    --cpus-per-task where one is set, shared by every row running on the block at once. On a facility endpoint whose
    template renders a core count (cores_per_node), a whole node sends the node's cores; where the worker gets fewer,
    the terms say so (`usable_cpus`, and `workers_per_node`). hpc-bridge's own endpoint over SSH sends none for a whole
    node, and the worker's step gets the job's CPUs. `nproc` at a row's start shows what it can use (each result
    carries it), and status names a block whose rows saw fewer CPUs, or that runs fewer workers, than the terms
    said.

    `pool`: max_blocks, walltime (HH:MM:SS, each block) and task_walltime_s (the most seconds one row may run; it fixes
    the pool's drain period — or, where a facility's template renders none, each row starts only while its block has
    that much walltime left) are required; partition, account,
    cores / memory_gb / gpus / whole_node (each block, as ensure_endpoint_up's), workers_per_node (default one per GPU,
    else one per core), max_idletime (seconds an idle block is kept; default 120 — on a facility endpoint, its
    template's; never released before it has used its queue's minimum charge). Any other key is refused by name.
    `envelope`: as submit_job's (cap, deadline_hours — the campaign ends by this deadline —, site_backstop, …), plus
    max_concurrent_blocks.

    Spend: the first call answers phase="needs_confirmation" with `terms` — the pool's worst case to the deadline (every
    block back to back, each its run and the 3 min a facility may bill past it, at least a queue's minimum charge, plus
    one more), in the facility's unit — and the
    `envelope` it would open, and `user_endpoint_config`, the template keys it would send; nothing is opened or
    started. Ask the user; on their yes call again with the same
    arguments and confirm_spend=True. Inside this session's open envelope a campaign that fits opens on its first call
    (the envelope is the approval); one that does not answers needs_confirmation (envelope_exhausted) — ask, never
    split the work to fit. The envelope binds what hpc-bridge starts, not what a row's own code can do. phase="busy"
    (hpc-bridge's login channel was busy, what else the user runs could not be read yet, or the program each block runs
    is not on the facility yet): nothing was opened or refused — the same call again shortly, no new yes.
    refused, reason "envelope_unit": a job the meter counts bills in another unit than the envelope (node-hours vs
    billing units, never added nor converted) — wait for it to end, or the user cancels it, or `exclude_jobs`:
    as submit_job's, scheduler ids of jobs the meter counts that the user says are not theirs to count, sent with
    their yes (confirm_spend=True) and never counted in the envelope again — never one of hpc-bridge's own blocks.

    phase="open": `campaign` (campaign_id camp-…, its config as sent, window, chunk). Follow it with
    status(campaign_id), end it with cancel(campaign_id, "drain") (admit nothing more, let rows out finish) or
    "abort" (drop the backlog and end ITS pool only). A paused campaign (a drain, a restart, another session)
    resumes only on the user's yes: open_campaign(campaign_id=…, confirm_spend=True)."""
    return await _heartbeat(ctx, _call(ctx, facility).open_campaign(pool, envelope, confirm_spend, campaign_id,
                                                                    exclude_jobs), "open_campaign")


# ---- swarm phase 2: open_swarm, the swarm's budget on the user's own confirmation (hpc_bridge.swarm) ----------------

async def open_swarm(ctx: Context, agents: int | None = None, walltime: str | None = None, nodes_per_agent: int = 1,
                     queue: str | None = None, account: str | None = None, cap: float | None = None,
                     deadline_hours: float | None = None, dead_man_minutes: int = 60,
                     swarm_id: str | None = None,
                     max_nodes: Annotated[int | None, Field(description=(
                         "The most nodes the swarm may hold at once. Default: what it starts with; above that it can "
                         "grow (add_nodes), and the user confirms the cost of all of it."))] = None,
                     max_jobs: Annotated[int | None, Field(description=(
                         "The most jobs it may ever start, the first one too. Default, where it can grow: max_nodes, "
                         "at least 4."))] = None,
                     slices_per_node: Annotated[int, Field(description=(
                         "Cut each node into this many equal shares, one for an agent: nodes_per_agent then counts "
                         "shares. Each has CPUs, GPUs, a TMPDIR and ports of its own; memory and /dev/shm are shared, "
                         "so one share can use up another's."))] = 1,
                     gpus_per_slice: Annotated[int | None, Field(description=(
                         "The GPUs of each share. Default: the node's, divided evenly."))] = None,
                     add_nodes: Annotated[int | None, Field(description=(
                         "With swarm_id: add one job of this many nodes to the open swarm, within what the user "
                         "confirmed, with no new sign-in."))] = None,
                     delegate: Annotated[str | None, Field(description=(
                         "With swarm_id, from the coordinator: a short name for an agent that is to manage the swarm "
                         "(its lead). The answer's lead_handle is for that agent alone. \"\" takes the role "
                         "back."))] = None,
                     lead: Annotated[str | None, Field(description=(
                         "With swarm_id: the lead-… handle that the coordinator gave you. It makes you the swarm's "
                         "lead."))] = None,
                     facility: _OnFacility = None) -> SwarmResult:
    """Ask for a swarm: several agents of this harness, each holding its own nodes of a job they share, under one budget
    the user confirms in their own terminal (a fresh Globus sign-in), never through this chat.

    `agents` and `walltime` (HH:MM:SS) are required; `queue`, `account` and `cap` are optional. `deadline_hours` (at
    most 47) counts from the user's sign-in, queue wait included: by default the walltime plus 2 h. `dead_man_minutes`
    (15 to 1440): how long its jobs outlive silence from here.

    phase="needs_confirmation": show the `terms` and ask the USER to run `confirm_command` (`hpc-bridge confirm
    swm-…`). Then open_swarm(swarm_id="swm-…") submits the job (phase="open", `job`); give nodes out with
    assign_node. Meanwhile your other billed paths are refused (swarm_open). End one job with cancel("job-…"), the swarm
    with cancel("swm-…")."""
    return await _call(ctx, facility).open_swarm(
        agents=agents, walltime=walltime, nodes_per_agent=nodes_per_agent, queue=queue, account=account, cap=cap,
        deadline_hours=deadline_hours, dead_man_minutes=dead_man_minutes, swarm_id=swarm_id, max_nodes=max_nodes,
        max_jobs=max_jobs, slices_per_node=slices_per_node, gpus_per_slice=gpus_per_slice, add_nodes=add_nodes,
        delegate=delegate, lead=lead)


async def assign_node(ctx: Context, swarm_id: str, worker: str) -> NodeResult:
    """Give a node of your open swarm's jobs to a worker (a share of a node, where they are cut): the coordinator's
    call, or its lead's. `worker` is your name for it; the answer's `handle` ("hnd-…") is the worker's node — pass it
    to that worker.

    The worker runs commands there with run_shell(node="hnd-…", command=…), polls a long one with poll_task, and gives
    the node back with cancel("hnd-…"): the node is then free (still billed: it stays in the job) and can be given
    again. Refused by name: swarm_worker (not the coordinator), per_agent_max (the worker holds its nodes already: the
    answer carries every handle it holds, `handles`), swarm_full (no node can be given now: the notice says why),
    closed, unknown_swarm."""
    return await _call(ctx).assign_node(swarm_id, worker)


# ---- a bug report for hpc-bridge itself: report_issue (hpc_bridge.issue_report) -----------------------------------

async def report_issue(ctx: Context, doing: str, expected: str, happened: str, facility: str | None = None,
                       title: str | None = None, include_log_excerpt: bool = False) -> IssueDraft:
    """Draft a GitHub issue for what looks like a bug in hpc-bridge ITSELF: a wrong answer, two answers that
    contradict, a crash, a refusal whose reason does not hold. Not for the user's own mistake, a facility outage, a
    queue wait or a scheduler rejection with a clear reason. It only drafts: it NEVER posts, and runs no command.

    The rule: never post without the user's explicit yes, and search for duplicates first, before posting. Show the
    user the whole draft (`title`, `body`) before anything else. The log excerpt (hpc-bridge's last notices, scrubbed)
    goes in only when the user agrees: then call again with include_log_excerpt=true and show that draft. Then run
    `search_command` (its terms are only tool names and states, nothing of the draft); if an issue already covers it,
    offer to add to that issue instead. On the user's yes, run `create_command` (gh). If gh is missing or not signed
    in, give the user the title and body to post themselves.

    `doing`: the tool you called and its arguments, in summary. `expected`: what you expected. `happened`: what came
    back (its summary or notice). `facility`: the facility and route, if any. `title`: a short title (default: the
    first line of `happened`). The issue is public: describe the problem in your own words and hpc-bridge's terms
    (its tools, states and phases). Never paste raw command or scheduler output, other people's names, a password,
    token, key, username or account code into the fields. Every field, and what hpc-bridge adds (its version, Python
    and OS, the facility, the blocks, the last calls' one-line summaries), goes through one scrubber: the values the
    session knows to be private (usernames, hosts, accounts, job ids, endpoint ids, a facility name the user
    registered) and emails, IPs, UUIDs, credentials, paths and hostnames become placeholders (`<user>`, `<path>`,
    `<account>`, `<job-id>`, …), and the body says what it replaced. The scrub is a backstop, not a guarantee: the
    user reviews the whole draft before anything is searched or posted. The body is also written to `body_file`, in
    hpc-bridge's data directory, never in a git work tree; without one, `create_command` reads it from a quoted
    here-document (`--body-file - <<'HPCB_BODY'`), so the shell expands nothing in it."""
    return await _call(ctx).report_issue(
        doing=doing, expected=expected, happened=happened, facility=facility, title=title,
        include_log_excerpt=include_log_excerpt, tools=tuple(TOOL_TITLES))


# ---- the tool surface ---------------------------------------------------------------------------------------------


# The tools that START reach work, and run_shell's arguments that do: registered only with reach on. A server without
# them refuses a call that names one, saying why, rather than not know the tool or drop the argument unsaid (FastMCP
# drops an argument its schema lacks), so nothing runs somewhere the agent did not mean.
_REACH_STARTS = ("run_batch", "submit_job", "open_campaign", "open_swarm", "assign_node")
_REACH_ARGUMENTS = {"run_shell": ("confirm_spend", "node")}


def _refuse_reach_starts(server: FastMCP) -> None:
    """With reach off: a call of a tool that starts reach work, or a run_shell that names a swarm's `node` or an
    envelope's `confirm_spend` (any value but the default), fails with a reason that names HPC_BRIDGE_REACH=1."""
    tm = server._tool_manager
    inner = tm.call_tool

    async def call_tool(name: str, arguments: dict, *args: Any, **kwargs: Any) -> Any:
        given = [a for a in _REACH_ARGUMENTS.get(name, ()) if (arguments or {}).get(a) not in (None, False)]
        if name in _REACH_STARTS or given:
            what = f"{name}({', '.join(f'{a}=…' for a in given)})" if given else name
            raise ToolError(
                f"Refused. Nothing ran: {what} starts batch, job, campaign or swarm work, which this "
                "hpc-bridge server was started without. The user turns it on with HPC_BRIDGE_REACH=1 where "
                "hpc-bridge starts, then restarts it. Without it, run_shell(command) runs on the session's own block, "
                "and status() and cancel(id) still see and end such work.")
        return await inner(name, arguments, *args, **kwargs)

    _call_through(server, call_tool)


@functools.cache
def _tool(fn: Callable[..., Any], name: str, description: str) -> Tool:
    """One tool as FastMCP registers it, made once: working out all their schemas takes about 0.2 s, which a daemon
    would spend on its event loop for every client that connects. Each server takes a copy."""
    return Tool.from_function(fn, name=name, description=description, **_shown(name))


def _register_tools(server: FastMCP, *, reach: bool) -> None:
    """Every tool, on `server`, in one place. The REPL tools always: they connect one agent to compute. So do the tools
    that MANAGE reach work — status, cancel, and the stop's and teardown's answers about it — so any session can see and
    end what bills, node_telemetry, which shows how its nodes and the session's block are used, and wait_for, which
    waits for the session's commands as for any of it. The tools that START reach work (batches, jobs and their
    envelope, campaigns and swarms) only with `reach` (HPC_BRIDGE_REACH=1, read once at start); without it they are not
    registered, and run_shell takes neither a swarm's `node` nor an envelope's `confirm_spend` (`_refuse_reach_starts`);
    with it, their guidance (the skill's reach.md) is a resource too. Each tool gets its title and hints (`_shown`), and
    its docstring as its description through `inspect.cleandoc`: before Python 3.13 a docstring keeps its indentation,
    which every host would otherwise read on every line."""
    def tool(fn: Callable[..., Any], name: str | None = None, description: str | None = None) -> None:
        made = _tool(fn, name or fn.__name__, inspect.cleandoc(description or fn.__doc__ or "")).model_copy()
        server._tool_manager._tools[made.name] = made

    tool(ensure_endpoint_up)
    tool(authenticate)
    tool(complete_login)
    tool(complete_preauth)
    tool(list_facilities)
    tool(connect_facility)
    tool(stop_endpoint)
    tool(teardown_endpoint)
    tool(login_shell)
    tool(transfer_file)
    if reach:
        tool(run_shell_reach, name="run_shell",
             description=inspect.cleandoc(run_shell.__doc__ or "") + "\n\n" + inspect.cleandoc(_RUN_SHELL_REACH_DOC))
    else:
        tool(run_shell)
    tool(poll_task)
    tool(reset_session)
    tool(status_tool, name="status")
    tool(cancel_tool, name="cancel")
    tool(node_telemetry)
    tool(wait_for)
    tool(report_issue)
    if reach:
        tool(run_batch)
        tool(submit_job)
        tool(open_campaign)
        tool(open_swarm)
        tool(assign_node)
        server.resource(_REACH_GUIDANCE_URI, name="driving-hpc reach guidance", mime_type="text/markdown")(
            _reach_guidance)
    else:
        _refuse_reach_starts(server)
    _install_headlines(server)   # after the refusals: a refused call raises, and an error result gets no headline
    _install_recent(server)      # after the headlines: it keeps each answer's summary
    _install_answers(server)


def build_server(shared: Core | None = None, *, reach: bool | None = None, envelope_max: str | None = None,
                 instructions: bool | None = None, grant: grants.Grant | None = None) -> FastMCP:
    """hpc-bridge's MCP server. Alone (`shared` None), it has a session of its own per connection, started from the
    environment and closed with it (`lifespan`): the stdio server's one. On `shared`, a session its caller starts and
    closes, each connection is a client of that session (`_connection_to`), with the tools `reach` gives it (default: as
    the session started) and the ceiling `envelope_max` (`Core.new_client`). Both are refused without `shared`: a
    session of its own takes them from the environment. `instructions`: whether the host is given the guidance pointer
    (default: as HPC_BRIDGE_OMIT_INSTRUCTIONS says here). `grant`: what the client's token lets it do, where it
    connected with one: it is that one agent, and has the tools of that role alone (`_install_grant`)."""
    life: Callable[[FastMCP], AbstractAsyncContextManager[Core]] = lifespan
    if shared is None:
        if reach is not None or envelope_max is not None or grant is not None:
            raise ValueError("reach, envelope_max and grant are for a client of a shared session; without one, set "
                             "HPC_BRIDGE_REACH and HPC_BRIDGE_ENVELOPE_MAX")
        reach = REACH
    else:
        reach = grant is not None or (shared.app.reach if reach is None else reach)   # (a role's tools are among them)
        life = _connection_to(shared, reach=reach, envelope_max=envelope_max)
    # Named "endpoint", not "hpc-bridge" (the plugin/CLI name): Claude Code namespaces a plugin's MCP
    # tools as plugin:<plugin>:<server>, so matching names would read the doubled plugin:hpc-bridge:hpc-bridge.
    # Keep in sync with the mcpServers key in .mcp.json — CC namespaces by that key, this name just mirrors it.
    server = FastMCP("endpoint", lifespan=life, instructions=_server_instructions(instructions))
    server.resource(_GUIDANCE_URI, name="driving-hpc operational guidance", mime_type="text/markdown")(
        _operations_guidance)
    _register_tools(server, reach=reach)
    if grant is not None:
        _install_grant(server, grant)
    _install_journal(server)   # after the refusals: a refused call is journalled too
    # outermost: the stamp is off before the journal, a headline or a tool sees the arguments
    _install_agent_stamp(server, grant)
    return server


mcp = build_server()


def _spare_the_collector() -> None:
    """What is loaded by now stays for good, so Python's garbage collector never looks at it again. A full collection
    stops every thread for as long as it takes to walk the heap, whichever thread set it off: the event loop, and every
    client with it, waited out each one that a telemetry read's own thread caused."""
    gc.collect()   # (garbage frozen would stay as well)
    gc.freeze()


def main() -> None:
    """The MCP server in this process, on its stdio: what `hpc-bridge` is where no daemon serves its host
    (hpc_bridge.daemon, whose `main` is the console script), `hpc-bridge --no-daemon` included. And the commands a user
    runs in their terminal: `hpc-bridge confirm <swarm_id>` (their own yes to a swarm) and `hpc-bridge close <swarm_id>`
    (they end one: hpc_bridge.confirm); `hpc-bridge daemon …` (hpc_bridge.daemon's `cli`); `hpc-bridge dashboard`, which
    writes (or serves on 127.0.0.1) the node telemetry page (hpc_bridge.dashboard)."""
    if sys.argv[1:2] == ["daemon"]:
        from . import daemon

        sys.exit(daemon.cli(sys.argv[2:]))
    if sys.argv[1:2] == ["dashboard"]:
        from . import dashboard

        sys.exit(dashboard.main(sys.argv[2:]))
    if sys.argv[1:2] in (["confirm"], ["close"]):
        from . import confirm

        sys.exit((confirm.main if sys.argv[1] == "confirm" else confirm.close_main)(sys.argv[2:]))
    _spare_the_collector()
    mcp.run()
