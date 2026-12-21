from __future__ import annotations

import asyncio
import concurrent.futures
import dataclasses
import functools
import inspect
import itertools
import json
import os
import re
import secrets
import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import Any, Literal, NamedTuple, ParamSpec, TypeVar, cast

from mcp.server.fastmcp import Context, FastMCP
from mcp.server.fastmcp.exceptions import ToolError
from mcp.types import TextContent, ToolAnnotations

from . import (
    batch,
    binding,
    config,
    connect,
    dispatch,
    display,
    earlier,
    envs,
    footprint,
    handoff,
    issue_report,
    login_gate,
    queues,
    resources,
    scheduler_ops,
    session_shell,
    stewards,
    swarm,
    swarm_nodes,
    swarm_sched,
    warmth,
)
from . import jobs as jobmode
from . import pool as poolmode
from .agents import IMPLICIT, Agent, take_stamp, yes_covers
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
from .catalog.entry import CatalogSummary
from .config import (  # noqa: F401 - re-exported: tests patch/import these on server
    CANARY_TIMEOUT_S,
    CANARY_TTL_S,
    PROVISION_GRACE_S,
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
    SentCheck,
    ShapeRuntime,
    TaskHandle,
    _has_login_shape,
    _idle_release_s,
    _no_facility_bound,
    _supported_shapes,
    facility_key,
)
from .cost import (  # noqa: F401 - re-exported
    _bank_warm_interval,
    _billable,
    _session_spend,
    _settle_billing,
    _total_session_spend,
    spend_unit,
    with_session_spend,
)
from .lifecycle import BlockState, EndpointState, ProvisionResult
from .login import NO_LOGIN, LoginFlow, LoginMode, LoginNeededError
from .login_gate import (  # noqa: F401 - re-exported for imports
    _authenticate,
    _complete_login,
    _start_login_and_wait,
)
from .models import (
    NAME,
    BatchStatus,
    BlockTerms,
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
    LoginFootprint,
    LoginShellResult,
    LoginStatus,
    NodeResult,
    PreauthStatus,
    ShellOutcome,
    Submission,
    SwarmResult,
    ToolAnswer,
)
from .notices.block import (
    MEP_UNSEEN_S,
    _allocating_notice,
    _billed_bounds_note,
    _block_left_s,
    _dispatch_error_suffix,
    _held_off_notice,
    _logged_refusal_notice,
    _login_check_notice,
    _login_expired_notice,
    _no_account_notice,
    _rejected_notice,
    _spend_clock_note,
    _worker_notice,
)
from .notices.connect import _explain_provision_error, _needs_preauth_result, _no_facility_notice
from .notices.earlier import _EARLIER_UNREAD, _earlier_teardown_unbound, _earlier_unread_stop
from .notices.outcomes import (
    _CLIENT_CANCELLED,
    _busy_session_outcome,
    _cold_outcome,
    _error_outcome,
    _needs_account_outcome,
    _needs_confirmation_outcome,
    _never_sent_outcome,
    _no_facility_outcome,
    _orphaned_outcome,
    _past_ceiling_outcome,
    _released_under_outcome,
    _reserved_session_outcome,
    _running_outcome,
    _scheduler_submit_notice,
    _shape_reject_outcome,
    _with_submission_notice,
)
from .notices.phrases import (
    _hpc_bridge_error,
    _idle_window_text,
    _scheduler_cmds,
    _skipped_end,
    personal_route_pointer,
)
from .notices.spend import (
    _dropped_term_notice,
    _needs_account_notice,
    _needs_confirmation_notice,
    _rejected_switch_note,
    _switch_receipt,
    _terms_line,
)
from .notices.stop import (
    _check_pending_notice,
    _check_words,
    _failed_release_notice,
    _no_cancel_notice,
    _stop_down_notice,
)
from .profile import Profile
from .reach import with_open_work
from .runner import (
    HANDLES_UNREAD,
    GlobusRunner,
    _no_account_failure,
    _submit_rejected,
    broken_endpoint_env,
    stream_broke,
    wait_result,
)
from .scheduler_ops import (  # noqa: F401 - re-exported for imports; PATCH scheduler_ops.<name>
    _augment_provisioning_notice,
    _pilot_status_cmd,
    _pilot_status_over_login,
    _release_blocks_over_login,
    _release_cmd,
    _summarize_pilot,
)
from .session_shell import Session
from .shapes import LOGIN_WORKERS, SHAPES
from .terms import (
    block_terms,
    queue_word,
    size_key,
    size_refusal,
    walltime_arg,
    walltime_refusal,
    with_default_gpus,
)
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
async def lifespan(server: FastMCP) -> AsyncIterator[AppCtx]:
    try:
        facility = await binding.make_facility()
        endpoint_id = _env_endpoint_id()  # HPC_BRIDGE_ENDPOINT_ID: dispatch to that endpoint, never provision one
    except Exception as exc:  # noqa: BLE001 - a config error must NOT brick the MCP server at boot
        # (a startup crash = the agent silently sees no tools). Start unbound and let the
        # catalog tools surface/bind: list_facilities / connect_facility.
        print(
            f"hpc-bridge: facility setup failed at startup ({type(exc).__name__}: {exc}); starting "
            "unbound — use list_facilities / connect_facility to bind a machine.",
            file=sys.stderr,
        )
        # Unbound means unbound: no facility AND no endpoint. HPC_BRIDGE_ENDPOINT_ID may be the very UUID the failed pin
        # refused (a MEP entry's conflict) — dispatching to it, or stop/teardown acting on it, would be a silent guess.
        facility, endpoint_id = binding._default_local_facility(unbound=True), None
    scratch = binding._resolve_scratch_root(facility)
    app = AppCtx(
        facility=facility,
        profile=Profile(mode=_env_mode(), uep_idle_heartbeats=config.uep_idle_heartbeats()),  # type: ignore[arg-type]
        state=EndpointState(endpoint_id=endpoint_id),
        scratch_root=scratch,
        charge_factor=config.charge_factor(),
        login_flow=LoginFlow(),
        exchange_flow=LoginFlow(exchange=True),   # the stewards' optional consent: asked once, never in the login
        # the startup pin's default terms (registry or preset; recorded only by a pin that succeeded); None unpinned
        terms_origin=binding._PINNED_ORIGIN.get(config.machine() or ""),
        pinned_machine=binding.pinned_id(),   # its facility key, however HPC_BRIDGE_MACHINE spelled it
        personal_route=binding.pinned_offer(),   # a pinned facility endpoint's personal route, where it has one
        route_chosen=binding.pinned_choice(),    # the pinned route is the session's choice: a connect is not asked
        reach=REACH,
        stewards=STEWARDS,
        telemetry=TELEMETRY,
    )
    stewards.bind_facility(app.facility, STEWARDS)   # its blocks' block memory: stewards on only (D1, #383)
    try:
        yield app
    finally:
        await _shutdown(app)


async def _shutdown(app: AppCtx) -> None:
    """The server is going away: write what may still be queued on the bound endpoint to the record and wait (bounded)
    for every pending write — a server that starts again must see it (#24) — then close the runners."""
    eid = app.state.endpoint_id
    if eid is not None:
        warmth._persist_checks(app, eid)
    await warmth._flush_all(app, timeout=5.0)
    app.tasks.clear()  # drop any live poll handles — their blocks are going away with the process
    for rt in app.shapes.values():
        if rt.runner is not None:
            rt.runner.close()
    for run in list(app.batches.values()):   # sent batch tasks run on; the next server collects them from the ledger
        if run.loop is not None:
            run.loop.cancel()
        if run.runner is not None:
            run.runner.close()
    for live in list(app.campaigns.values()):   # a campaign's chunks run on; the next server asks before admitting
        if live.loop is not None:
            live.loop.cancel()
        if live.runner is not None:
            live.runner.close()
    loc = app.steward_local   # the stewards' rotation and the telemetry's loop: this process's tasks, ended with it
    for task in (getattr(loc, "telemetry", None), getattr(loc, "rotation", None)):
        if task is not None and not task.done():
            task.cancel()
    if app.ledger is not None:
        app.ledger.close()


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
    "the resource, each tool's own description is the fallback."
)


def _skill_path() -> Path | None:
    """The first SKILL.md that exists — the bundled wheel copy, else the source-tree copy."""
    return next((p for p in _SKILL_CANDIDATES if p.is_file()), None)


def _guidance_text() -> str:
    """The full driving-hpc guidance (SKILL.md) served verbatim as an MCP resource, for hosts without a skill system.
    Found whether the server is installed (wheel) or run from the source tree; a graceful note if neither exists."""
    p = _skill_path()
    if p is not None:
        try:
            return p.read_text()
        except OSError:
            pass
    return ("hpc-bridge operational guidance is unavailable in this installation — rely on each tool's own "
            "description. (The driving-hpc SKILL.md could not be located.)")


def _reach_guidance_text() -> str:
    """The reach tools' guidance (the skill's reach.md, beside SKILL.md in either layout) served verbatim as an MCP
    resource while those tools are registered; a graceful note if it is missing."""
    p = _skill_path()
    if p is not None:
        try:
            return (p.parent / "reach.md").read_text()
        except OSError:
            pass
    return ("hpc-bridge's reach guidance is unavailable in this installation — rely on each reach tool's own "
            "description. (The driving-hpc reach.md could not be located.)")


def _server_instructions() -> str | None:
    """The pointer, unless the host opts out (Claude Code, which loads the skill itself)."""
    return None if config.omit_instructions() else _INSTRUCTIONS_POINTER


# Named "endpoint", not "hpc-bridge" (the plugin/CLI name): Claude Code namespaces a plugin's MCP
# tools as plugin:<plugin>:<server>, so matching names would read the doubled plugin:hpc-bridge:hpc-bridge.
# Keep in sync with the mcpServers key in .mcp.json — CC namespaces by that key, this name just mirrors it.
mcp = FastMCP("endpoint", lifespan=lifespan, instructions=_server_instructions())

# The tools that START reach work (batches, jobs and their envelope, the endpoint handoff, campaigns and swarms) are
# opt-in, read ONCE here as the server starts (HPC_BRIDGE_REACH, config.reach): a change needs a restart. Off, the
# default, the server registers the REPL tools and those that manage reach work (`_register_tools`, at the end).
REACH = config.reach()
# Whether the jobs hpc-bridge writes start a steward (hpc_bridge.stewards), read ONCE here as the server starts
# (config.stewards, its one reader): a change needs a restart. Carried as AppCtx.stewards.
STEWARDS = config.stewards()
# Whether the stewards also sample their node and job (hpc_bridge.telemetry), read ONCE here (config.telemetry, its one
# reader). Carried as AppCtx.telemetry.
TELEMETRY = config.telemetry()
STEWARD_CLOSE_S = 5.0   # what a connect, a stop or a teardown spends closing ended records' mailboxes, at most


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

    tm.call_tool = call_tool  # type: ignore[method-assign]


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

    tm.call_tool = call_tool  # type: ignore[method-assign]


def _install_recent(server: FastMCP) -> None:
    """Every call's outcome is kept on its session for a bug report (issue_report.remember, `AppCtx.recent_calls`): the
    tool (one of ours, else `<unknown tool>`), the answer's summary and its notice; for a call that raised, its error's
    type only (its words can quote the call's arguments). A record only: the answer, or the error, goes on
    unchanged."""
    tm = server._tool_manager
    inner = tm.call_tool

    async def call_tool(name: str, arguments: dict, *args: Any, **kwargs: Any) -> Any:
        context = kwargs.get("context", args[0] if args else None)
        try:
            out = await inner(name, arguments, *args, **kwargs)
        except Exception as exc:
            issue_report.remember(_app_of((context,), {}), name, error=exc, ours=_TOOL_TITLES)
            raise
        issue_report.remember(_app_of((context,), {}), name, out, ours=_TOOL_TITLES)
        return out

    tm.call_tool = call_tool  # type: ignore[method-assign]


def _install_agent_stamp(server: FastMCP) -> None:
    """The reserved keys a harness's hook stamps into a call's arguments to say which agent calls (`_hpcb_agent`,
    `_hpcb_root`: hpc_bridge.agents) are taken off here, outermost — installed last, so the journal, a headline, the
    refusals and FastMCP's argument validation never see them, and no tool receives them (FastMCP would drop them
    unsaid: no schema has them) — and carried to `agents.resolve` for the call. A call without them runs as before."""
    tm = server._tool_manager
    inner = tm.call_tool

    async def call_tool(name: str, arguments: dict, *args: Any, **kwargs: Any) -> Any:
        clean, stamp = take_stamp(arguments)
        with agent_stamped(stamp):
            return await inner(name, clean, *args, **kwargs)

    tm.call_tool = call_tool  # type: ignore[method-assign]


def _call_of(name: str, tool: Any, arguments: dict, context: Any, elapsed_s: float) -> display.Call:
    """What a headline may say of the call beside its answer, none of it agent text: the bound facility's key (none
    with nothing bound), the shape it ran on (only one of the server's own), how long it took."""
    app = _app_of((context,), {})
    facility = None
    if app is not None and not _no_facility_bound(app):
        facility = facility_key(app)
    shape = None
    if "shape" in (getattr(tool, "parameters", None) or {}).get("properties", {}):
        asked = (arguments or {}).get("shape", DEFAULT_SHAPE)
        shape = asked if asked in SHAPES else None
    return display.Call(tool=name, facility=facility, shape=shape, elapsed_s=elapsed_s)


@mcp.resource(_GUIDANCE_URI, name="driving-hpc operational guidance", mime_type="text/markdown")
def _operations_guidance() -> str:
    """The full hpc-bridge operating guidance (the driving-hpc skill) — how to select → discover → gate → provision →
    wait, compute-only facilities, stop semantics, and the long-job rule. Read it before consequential actions."""
    return _guidance_text()


def _reach_guidance() -> str:
    """The reach tools' guidance — sizing, spend and ending batches, scheduler jobs and their budget envelope,
    campaigns and the endpoint handoff. Read it with the operations guidance before starting any of that work."""
    return _reach_guidance_text()


_P = ParamSpec("_P")
_R = TypeVar("_R")
_Noticed = TypeVar("_Noticed", EndpointStatus, ShellOutcome, BatchStatus, JobStatus)   # an answer with a notice


def _app_of(args: tuple[Any, ...], kwargs: dict[str, Any]) -> AppCtx | None:
    """The session a tool call answers for: its AppCtx (the inner tools' first argument), or its MCP Context's."""
    for a in (*args, *kwargs.values()):
        if isinstance(a, AppCtx):
            return a
        try:
            found = a.request_context.lifespan_context
        except (AttributeError, ValueError):   # not a Context, or one outside a request
            continue
        if isinstance(found, AppCtx):
            return found
    return None


def _fills_spend(tool: Callable[_P, Awaitable[_R]]) -> Callable[_P, Awaitable[_R]]:
    """The tool boundary of every answer that carries `session_spend` (ShellOutcome, EndpointStatus, BatchStatus): the
    figure is filled here, from the session's real total (cost.with_session_spend), never by the answer's builder. On
    the tools and on the inner `_tool(app, …)` each wraps (what tests and run_batch call); the first fill stands. The
    signature and annotations are the tool's own: FastMCP builds the tool's schema from them. The clocks of blocks let
    go of while D9's ran on them are settled first (warmth._settle_left_behind). While D9's clock runs with its earlier
    work out, the MCP tool's own answer — never an inner helper's, which the login runner and the stops read and quote
    (review round 5, F1) — says why the block is counted and what would end it (warmth._behind_note)."""
    @functools.wraps(tool, assigned=(*functools.WRAPPER_ASSIGNMENTS, "__annotations__"))
    async def answered(*args: _P.args, **kwargs: _P.kwargs) -> _R:
        if (before := _app_of(args, kwargs)) is not None:
            warmth.note_wake(before)   # a sleep since the last call: the result streams are renewed before any send
        # every scheduler read or cancel that went over an SSH connection already open meanwhile — a stop's question,
        # a block's admission, an adoption — is said in this answer (jobmode.says_ssh_rides; review round 1, E)
        out = await jobmode.says_ssh_rides(tool)(*args, **kwargs)
        if isinstance(out, (ShellOutcome, EndpointStatus, BatchStatus)) and (app := _app_of(args, kwargs)) is not None:
            warmth._settle_left_behind(app)
            with_session_spend(app, out)
            outer = not any(isinstance(a, AppCtx) for a in (*args, *kwargs.values()))   # called with an MCP Context
            if (outer and (note := warmth._behind_note(app, stop_refused=lambda: _stop_would_refuse(app))) is not None
                    and note not in (out.notice or "")):
                out.notice = f"{out.notice} {note}" if out.notice else note
            if outer and (woke := warmth.take_wake_note(app)) is not None:   # said once, at the head of the answer
                out.notice = f"{woke} {out.notice}" if out.notice else woke
        return out
    return answered


def _stop_would_refuse(app: AppCtx) -> bool:
    """Could stop_endpoint refuse now: for work of ours on the compute block (`_busy_block_refusal`), or for a command
    of ours whose result this process cannot fetch (`warmth._lost_commands_on`, the stop's own list: it refuses while
    the service says one still runs, which only the stop asks — review round 6, N1)? Read from what this process holds
    in memory, never the record on disk: the stop also adopts the rows another process or an earlier server left
    there (`warmth._our_checks`), but reading them is file I/O, bounded and off the loop, which a note on every answer
    cannot do (review round 7, N2). So where such a row holds a lost command, the stop can refuse though this says it
    would not. A ledger that cannot be read here says it may: the note then names no stop it cannot promise."""
    eid = app.state.endpoint_id or ""
    try:
        return _busy_block_refusal(app, eid, op="stop") is not None or bool(warmth._lost_commands_on(app, eid))
    except Exception:  # noqa: BLE001 - only the wording of a note rides on it
        return True


@_fills_spend
async def _ensure_endpoint_up(
    app: AppCtx,
    shape: str = DEFAULT_SHAPE,
    partition: str | None = None,
    confirm_spend: bool = False,
    account: str | None = None,
    cores: int | None = None,
    memory_gb: float | None = None,
    gpus: int | None = None,
    nodes: int | None = None,
    whole_node: bool | None = None,
    *,
    recheck: bool = True,
    workers: int | None = None,
    env: Any = None,
    say_env: bool = True,
    agent: Agent = IMPLICIT,
    walltime: str | None = None,
) -> EndpointStatus:
    """ensure_endpoint_up, with the block as its check measured it from inside once it is up (`measured`, batch row
    sizing), and the session's env (`env`, block environments: hpc_bridge.envs). The env never changes the block's
    terms — a built env on the login node is free and activated per command, an existing one is a line run per command
    — so the block part answers as it would without it. Its order (review round 1): the env is CHECKED first (a refused
    one changes nothing in this call: `_dropped_term_status`) — after the shape and the facility are (a shape this
    facility does not serve, or no facility, is that answer, the env not looked at: S16). It is APPLIED after the block
    part — never when the block part refused the call's arguments and set nothing (S15, R2-S1: its explicit
    `_nothing_set`, whatever refused them — a size, a queue, a template, a partition change a running task holds, the
    envelope's admission), and only once the endpoint exists (S8: a build is never sent to no endpoint; one asked for
    before the endpoint stood up waits for the next call, which says so). A pending env whose build was lost is sent
    again on this ask, env omitted included (R2-S3); the install warning is marked said only with this answer
    (R2-S10). `agent` (swarm phase 2): the caller — a block whose yes does not cover it (another conversation's:
    `agents.yes_covers`) is a spend question for it (nothing set or started) unless this call carries its own yes,
    which is then recorded under its conversation (`Agent.consent`).

    When this agent's block admission met a re-bind to another facility (jobs._changed_block: the yes it carried was
    for the facility it started on), the facility bound now gets a fresh proposal: until its terms have been stated to
    that agent — by a call without a yes, or by this one in its place — a yes of theirs for a billed block there is
    answered with those terms instead (`AppCtx.ask_again_on`, keyed by its conversation: `Agent.consent`; the follow-up
    PR's review rounds 2–3, item 5). Once stated, the user's yes starts the block."""
    start_key = facility_key(app)
    if (shape != "login" and (was := app.yes_for.pop(agent.consent, None)) is not None
            and was != (start_key, _has_login_shape(app))):   # another facility, or its other route
        app.ask_again_on[agent.consent] = start_key   # its yes was for `was`, held off while a re-bind moved it
    afresh = ""
    if confirm_spend and shape != "login" and app.ask_again_on.get(agent.consent) == start_key:
        confirm_spend = False
        afresh = (f"Not started: the last yes came under a block admission that was for another facility, and this is "
                  f"{start_key}'s block — ask the user about these terms, then call again with confirm_spend=True. ")
    if shape == DEFAULT_SHAPE and not confirm_spend and (other := _agent_not_covered(app, shape, agent)) is not None:
        if app.ask_again_on.get(agent.consent) == start_key:   # this answer states the block's terms: the proposal
            del app.ask_again_on[agent.consent]   # owed is made — the user's next yes counts (review round 4, 1)
        out = _another_agents_yes_status(app, other)
        if afresh:
            out.notice = f"{afresh}{out.notice or ''}"
        return out
    since = time.monotonic()
    spec: envs.EnvSpec | None = None
    not_looked = ""
    if env is not None:
        if _no_facility_bound(app) or _shape_reject(app, shape):
            not_looked = " The env was not looked at."   # the block part below says why (S16)
        else:
            try:
                spec = envs.parse(env)
                if spec is not None and spec.kind != "none":
                    envs.delivery(spec, access=envs.access_of(app), client_python=envs.default_python())
            except envs.EnvRefusal as exc:
                async with app.lock:
                    refused = _dropped_term_status(app, shape, f"{exc}. Nothing in this call was set or started.")
                refused.env = envs.session_info(app)
                if refused.block is not None:
                    refused.block.env = refused.env
                return refused
    rt0 = app.shapes.get(shape)
    before = (rt0, rt0.spend_confirmed, rt0.block_epoch) if rt0 is not None else None
    st = await _ensure_up_once(app, shape, partition, confirm_spend, account, cores, memory_gb, gpus, nodes,
                               whole_node, recheck=recheck, workers=workers, walltime=walltime)
    if (unread := app.shapes.get(shape)) is not None and unread.earlier_unread:
        # the bring-up learnt an endpoint whose record no read of this process covers: read now (off the lock), and
        # this yes decided again — reused, asked about, or a fresh block (hpc_bridge.earlier.unread)
        unread.earlier_unread = False
        await earlier.refresh(app, app.state.endpoint_id, _login_runner(app) if _has_login_shape(app) else None,
                              force=True)
        st = await _ensure_up_once(app, shape, partition, confirm_spend, account, cores, memory_gb, gpus, nodes,
                                   whole_node, recheck=recheck, workers=workers, walltime=walltime)
        if (again := app.shapes.get(shape)) is not None:
            again.earlier_unread = False   # (once: a second miss answers as it stands — nothing started)
    chosen: envs.Chosen | None = None
    if spec is not None:
        if st._nothing_set:
            not_looked = " The env was not looked at: nothing in this call was set."
        elif app.state.endpoint_id is None:
            not_looked = (" The env was not applied: no endpoint is up yet to build or check it on — ask for it again "
                          "once ensure_endpoint_up answers up.")
        else:
            try:
                chosen = await envs.choose(app, spec)
            except envs.EnvRefusal as exc:   # a facility the call bound only now (a startup pin's first call)
                not_looked = f" The env was not applied: {exc}."
    if not st._nothing_set and warmth.WATCH.get() is None:   # (never from a wait's look: it sends nothing)
        envs.resume_pending(app)   # a pending env whose build was lost: sent again, as its answer promised (R2-S3)
    rt1 = app.shapes.get(shape)
    if (confirm_spend and shape == DEFAULT_SHAPE and rt1 is not None and rt1.spend_confirmed
            and (before is None or before != (rt1, True, rt1.block_epoch))):
        rt1.confirmed_by = {agent.consent}     # a new yes: it covers the conversation it was given in
        await envs.recheck(app, since=since)   # a block newly confirmed: the session's built env checked again (quiet)
    elif confirm_spend and shape == DEFAULT_SHAPE and rt1 is not None and rt1.spend_confirmed:
        rt1.confirmed_by.add(agent.consent)    # another conversation's own yes to the block already confirmed
    if st.status == "up" and shape == DEFAULT_SHAPE and st.measured is None:
        rt = app.shapes.get(shape)
        c = rt.last_canary if rt is not None else None
        if c is not None and c.ok and c.block_measure is not None:
            m = c.block_measure
            if m.workers is None and c.worker_count:
                m = dataclasses.replace(m, workers=c.worker_count)
            st.measured = batch.facts_of(m, workers_fixed=batch._fixed_workers(app))
    # `env`: the env this answer is about — the one asked for when it did not become the session's (still being built,
    # or failed: the session's own serves on, and the notice says which); else the session's (or a pending one's, while
    # one is being built). `block.env`: the env the block's commands run in now — always the session's.
    session = envs.session_info(app)
    st.env = session
    if chosen is not None and not chosen.taken:
        st.env = chosen.info
    elif chosen is None and app.env_pending is not None:
        st.env = envs.pending_info(app)
    # what became of a pending env since the last answer — said, and a failure in its own field — only on an answer
    # that reaches the agent (`say_env`): run_batch's and submit_job's own ensure-ups leave it for their answers (review
    # round 1: their answers dropped it, and the rows ran in the old env, unsaid)
    words = " ".join(x for x in (chosen.notice if chosen is not None else "", envs.take_note(app) if say_env else "")
                     if x)
    if say_env:
        st.env_failed = envs.take_failed(app)
    if words:
        st.notice = f"{words} {st.notice}".strip() if st.notice else words
    if not_looked:
        st.notice = f"{st.notice or ''}{not_looked}".strip()
    if st.block is not None:
        st.block.env = session
    if say_env:
        _said_landed(app, st)
    envs.mark_said(app, st.notice)
    now_key = facility_key(app)
    if st.reason == jobmode.CALL_IN_FLIGHT and confirm_spend:
        app.yes_for[agent.consent] = (start_key, _has_login_shape(app))   # a re-bind held this yes off: one on another
        # facility or route is asked again first
    if st.reason == "endpoint_changed" and now_key != start_key and app.state.endpoint_id is not None:
        app.ask_again_on[agent.consent] = now_key   # the yes was for start_key: now_key's terms said before one counts
    elif app.ask_again_on.get(agent.consent) == now_key and st.status == "needs_confirmation" and st.block is not None:
        del app.ask_again_on[agent.consent]   # its terms stated to this conversation: the user's yes now starts it
    if afresh:
        st.notice = f"{afresh}{st.notice or ''}"
    return st


def _said_landed(app: AppCtx, out: _Noticed) -> _Noticed:
    """The answer of a call that waited for a Globus login (login_gate._login_for) opens with who it landed as, once
    (security review B-02: a foreign identity completing the link is seen at once). run_batch's and submit_job's own
    ensure-ups leave it for their answers (`_say_env`). And it ends with the one ask for the stewards' optional
    exchange consent, when its placement asked it (login_gate.take_consent_note), once."""
    if landed := login_gate.take_landed(app):
        out.notice = landed + (out.notice or "")
    if asked := login_gate.take_consent_note(app):
        out.notice = f"{out.notice} {asked}" if out.notice else asked
    return out


def _set_nothing(st: EndpointStatus) -> EndpointStatus:
    """The block part's answer to a call whose arguments it refused, setting nothing: so marked (block environments,
    review R2-S1 — the env asked with them is not applied either)."""
    st._nothing_set = True
    return st


async def _ensure_up_once(
    app: AppCtx,
    shape: str = DEFAULT_SHAPE,
    partition: str | None = None,
    confirm_spend: bool = False,
    account: str | None = None,
    cores: int | None = None,
    memory_gb: float | None = None,
    gpus: int | None = None,
    nodes: int | None = None,
    whole_node: bool | None = None,
    *,
    recheck: bool = True,
    workers: int | None = None,
    walltime: str | None = None,
) -> EndpointStatus:
    """ensure_endpoint_up, in four steps: the call's arguments checked (`_checked_args`: nothing is set unless all of
    them hold), the terms applied to the shape (`_apply_terms`), the block provisioned behind the spend and account
    floors (`warmth._provision`), and the answer shaped (`_block_answer` under the lock, `_finish_answer` off it).
    `recheck` (the tool's own call): a check is sent even when one passed moments ago — a status probe re-verifies the
    worker. A caller about to send work there (run_batch) passes False: a check that passed within the canary TTL is
    trusted, as run_shell trusts it — its work carries the wrong-block guard. `workers` (run_batch's derived block): the
    block runs exactly that many workers — on our own template (resources.WORKERS), on a facility endpoint only where
    its template renders max_workers_per_node (else its own count stands).

    With no Globus login stored, a call that only states terms (needs_confirmation, needs_account) is answered as ever;
    one that would reach the Globus Compute service stops at `warmth._provision`'s boundary (LoginNeededError), and
    the login gate runs off the lock (`login_gate._login_for`): a login stored now, or one that landed while this call
    waited, makes the call once more; otherwise the answer is the login's link, nothing sent or started — a Compute
    Client built then would run the SDK's own login on stdin (facility-routes review, 2026-12-08) — on the shape's
    standing state (`_login_status`)."""
    async def one_pass() -> EndpointStatus | _NeedsLogin:
        return await _ensure_up_pass(app, shape, partition=partition, confirm_spend=confirm_spend, account=account,
                                     cores=cores, memory_gb=memory_gb, gpus=gpus, nodes=nodes, whole_node=whole_node,
                                     recheck=recheck, workers=workers, walltime=walltime)

    st = await one_pass()
    if not isinstance(st, _NeedsLogin):
        return st
    if warmth.WATCH.get() is not None:
        raise warmth.WatchMoved("login")   # a wait's look never arms a login: the login left since the call began
    if (needs := await login_gate._login_for(app)) is None:   # stored now, or landed while this call waited
        st = await one_pass()
        if not isinstance(st, _NeedsLogin):
            return st
        needs = NO_LOGIN
    return await _login_status(app, shape, st, needs)


async def _login_status(app: AppCtx, shape: str, stopped: _NeedsLogin, needs: str) -> EndpointStatus:
    """ensure_endpoint_up's answer when the login's link is all it can give: nothing was set or started by it, and the
    shape answers with its standing state — a block that may still bill (confirmed, or seen up: the login left
    mid-process) is never a `down` (`_dropped_term_status`, with its job: review round 2 of the login gate); one with
    nothing of it up is `down`, as a refused call's."""
    rt = stopped.rt if stopped.rt is not None else app.shapes.get(shape)
    notice = (_answer_notice(app, stopped.rt, stopped.applied, needs) if stopped.rt is not None
              and stopped.applied is not None else needs)
    if rt is not None and (rt.spend_confirmed or rt.block.since is not None or rt.block.warm_confirmed_at is not None
                           or _presumed_up(rt)):
        async with app.lock:
            st = _dropped_term_status(app, shape, notice or "")
        # (a block presumed released that may still be up: its standing state is the spend question, said with the
        # block that may bill — `warm`, its job — never `cold`)
        st.block_state, st.block_job_id = _standing_block(app, shape), _standing_job(rt)
        return _set_nothing(st)
    if stopped.applied is None:
        return _set_nothing(_nothing_there(app, notice or needs))
    return _set_nothing(_down_status(app.state.endpoint_id, stopped.applied, notice))


class _NeedsLogin(NamedTuple):
    """An ensure_endpoint_up pass that stopped at the Globus boundary with no login stored (LoginNeededError): the
    shape and the terms it applied, for the answer that gives the login's link (None, None: it stopped while its
    arguments were checked, before either)."""

    rt: ShapeRuntime | None
    applied: _Applied | None


async def _ensure_up_pass(
    app: AppCtx, shape: str, *, partition: str | None, confirm_spend: bool, account: str | None, cores: int | None,
    memory_gb: float | None, gpus: int | None, nodes: int | None, whole_node: bool | None, recheck: bool,
    workers: int | None, walltime: str | None = None,
) -> EndpointStatus | _NeedsLogin:
    """One pass of `_ensure_up_once`: its four steps, or `_NeedsLogin` when the block step would reach Globus with no
    login stored — or the size or walltime it names needs a facility template unread for want of one
    (`_template_refusal`)."""
    try:
        asked = await _checked_args(app, shape, partition, account, cores, memory_gb, gpus, nodes, whole_node,
                                    confirm_spend=confirm_spend, workers=workers, walltime=walltime)
    except LoginNeededError:   # (raised before an envelope's admission: no reservation was made)
        return _NeedsLogin(None, None)
    reserved = app.block_reserved.pop(shape, None)   # the envelope's reservation this confirmation made, if any
    if isinstance(asked, EndpointStatus):
        return asked
    # the steward of a block this yes may ask for is placed BEFORE the locked step that draws its block request — the
    # exchange and the login shape are never called under app.lock — and one no block took has its mailbox terminated
    # (hpc_bridge.stewards; stewards off: nothing, and no await)
    prep = await _prepare_steward(app, shape, asked, confirm_spend=confirm_spend)
    try:
        return await _ensure_up_steps(app, shape, asked, reserved, confirm_spend=confirm_spend, recheck=recheck,
                                      prep=prep)
    finally:
        await stewards.discard(app, prep)


async def _prepare_steward(app: AppCtx, shape: str, asked: _Asked, *,
                           confirm_spend: bool) -> stewards.Prepared | None:
    """The placement of the steward of the block this call may ask for (stewards.prepare_block), off the lock: its
    config as the call's terms read now — the shape's config (or a new one's) with the partition, account, size and
    walltime the call names, which `_apply_terms` sets under the lock. Stewards off, no yes, the login shape: None. So
    is a yes this pass certainly answers before any block request is drawn, read here without the lock, so no
    placement (up to 30 s) is made only to be discarded: the account floor with no account named or set, a reap whose
    spend question comes first, no Globus login stored. (A yes that `earlier.must_ask` stops, asking about an earlier
    server's block first, still prepares: whether it asks depends on the terms the lock applies.)"""
    if not (app.stewards and confirm_spend) or shape == "login":
        return None
    rt = app.shapes.get(shape)
    now = dict(rt.user_endpoint_config) if rt is not None else warmth._seed_uec(app, shape)
    after = dict(now)
    for key, value in (("partition", asked.partition), ("account", asked.account), ("walltime", asked.walltime)):
        if value is not None:
            after[key] = value
    for key, value in asked.sizing.items():
        if value is None:
            after.pop(key, None)
        else:
            after[key] = value
    if rt is not None and rt.spend_confirmed and after == now:
        return None   # no new block request may be drawn (as prepare_block reads it): nothing more to ask
    if getattr(app.facility, "account_required", False) and not after.get("account"):
        return None   # warmth._provision answers needs_account first
    if rt is not None and rt.reap.why is not None and not rt.reap.told:
        return None   # …or the spend question the reap's finding asks
    if app.login_flow is not None and await asyncio.to_thread(app.login_flow.login_required):
        return None   # …or LoginNeededError (the login gate runs, and the pass after it prepares)
    return await stewards.prepare_block(app, shape, after, confirm_spend=confirm_spend, changes=after != now)


async def _ensure_up_steps(app: AppCtx, shape: str, asked: _Asked, reserved: Any, *, confirm_spend: bool,
                           recheck: bool, prep: stewards.Prepared | None) -> EndpointStatus | _NeedsLogin:
    """`_ensure_up_pass` once its arguments are checked: the earlier blocks read, the terms applied, the block
    provisioned under the lock (`prep`, the call's prepared steward placement, rides that locked step:
    stewards.PREPARED), and the answer shaped."""
    if (shape == DEFAULT_SHAPE and not getattr(app.shapes.get(shape), "spend_confirmed", False)
            and warmth.WATCH.get() is None):
        # a spend question or a new block may follow: what an EARLIER server left billing on this endpoint, read from
        # the scheduler again when the last read is stale (off the lock: the read rides the login shape); no endpoint id
        # yet, its facility's records are only named — warmth._provision reads them once the bring-up knows the id
        await earlier.refresh(app, earlier.bound_eid(app), _login_runner(app) if _has_login_shape(app) else None)
    async with app.lock:  # serialize provisioning/state mutation across concurrent tool calls
        if (watch := warmth.WATCH.get()) is not None and not watch.holds(app, shape):
            # a wait's look, after a stop, a teardown, a connect or a rebuild: nothing is created, bootstrapped or sent
            raise warmth.WatchMoved
        rt = _shape_runtime(app, shape)
        applied = _apply_terms(app, shape, rt, asked, confirm_spend=confirm_spend)
        if isinstance(applied, EndpointStatus):
            return applied
        prior = rt.block.reservation
        if reserved is not None:
            # it stands for the block these terms now name (a switch just started a fresh one), never a later block:
            # a reap, a rejection or a switch starts another Block (jobs._link_block; review round 3, R3-B1)
            rt.block.reservation = reserved
        placed = stewards.PREPARED.set(prep)   # warmth._fresh_block takes it if it draws a block request
        try:
            # force_canary: a status probe must re-verify the worker (and kick a cold block),
            # never trust the TTL — that's exactly the cold-start gap callers are asking about. Not run_batch's: a
            # second check right after one passed, slow under load, read a live block as reaped (sweep 2026-11-02).
            state = await warmth._provision(app, shape, force_canary=recheck, confirm_spend=confirm_spend)
        except LoginNeededError:
            # nothing reached Globus and the yes was not recorded: the reservation this confirmation made stands for no
            # block, so it goes (a pass made again after a login lands reserves once more: one per block, review
            # round 2 of the login gate). The gate runs off the lock (_ensure_up_once).
            if reserved is not None:
                jobmode.drop_block_reservation(app, reserved, "its confirmation met no stored Globus login: no block "
                                                              "was asked for")
                rt.block.reservation = prior
            return _NeedsLogin(rt, applied)
        except warmth.WatchMoved:
            raise   # a wait's look found what it watched gone: the wait says so (`_wait_for_block`)
        except Exception as exc:  # noqa: BLE001 - provisioning unavailable (e.g. non-Linux host)
            # _provision stopped the clock: a down leaves none running
            return _down_status(app.state.endpoint_id, applied,
                                _answer_notice(app, rt, applied, _hpc_bridge_error(exc)))
        finally:
            stewards.PREPARED.reset(placed)
        answer = _block_answer(app, shape, rt, state, applied, confirm_spend=confirm_spend)
        # the block's config and a read bound to this endpoint, as they stand under the lock (a re-bind after it
        # cannot redirect the read)
        uec, read_login = dict(rt.user_endpoint_config), _login_reader(app)
    if isinstance(answer, EndpointStatus):
        # the spend question, off the lock: when Slurm estimates a block on these terms would start (free, capped,
        # never failing the answer; only over a login shape that is up and idle, never provisioning, never by SSH) —
        # never from a wait's look, which reads nothing on the scheduler (warmth.WATCH)
        if (answer.status == "needs_confirmation" and answer.block is not None and shape == DEFAULT_SHAPE
                and warmth.WATCH.get() is None
                and (estimate := await queues.before_submit(app, uec, read_login))):
            answer.notice = f"{answer.notice or ''} {estimate}".strip()
        return answer
    return await _finish_answer(app, shape, rt, applied, answer)


class _Asked(NamedTuple):
    """An ensure_endpoint_up's arguments, checked (`_checked_args`)."""

    partition: str | None   # (the terms' empty queue sent back for a facility that sends none: None, the session's)
    account: str | None
    sizing: dict[str, Any]  # resources.requested's, with a derived block's workers ({} on the login shape)
    sizes_named: list[str]  # the size arguments the call gave, by name: a login shape says them ignored
    walltime: str | None    # HH:MM:SS (terms.walltime_arg)


async def _checked_args(
    app: AppCtx, shape: str, partition: str | None, account: str | None, cores: int | None, memory_gb: float | None,
    gpus: int | None, nodes: int | None, whole_node: bool | None, *, confirm_spend: bool, workers: int | None,
    walltime: str | None = None,
) -> _Asked | EndpointStatus:
    """An ensure_endpoint_up's arguments, checked before anything is set: a facility bound and a shape it serves, a
    well-formed partition, account and walltime, a well-formed size, terms the facility sends and a size the partition
    and its template can hold (`_template_refusal`), and — while this session's envelope is open — a block this call
    confirms admitted against it. The first refusal is the answer, and nothing in the call is set (`_set_nothing`)."""
    if _no_facility_bound(app):  # nothing pinned or connected: never stand up a local endpoint in its place
        return _set_nothing(_nothing_there(app, _no_facility_notice(app)))
    if reject := _shape_reject(app, shape):  # compute-only facility: never build a login runtime
        return _set_nothing(_nothing_there(app, reject))
    if partition == "" and shape != "login":
        # the terms' empty queue sent back: a facility whose details= set partition "" sends none (the scheduler routes
        # the block, as on NERSC); that is already the session's partition, so it is kept, never refused as invalid
        uec = app.shapes[shape].user_endpoint_config if shape in app.shapes else warmth._seed_uec(app, shape)
        if uec.get("compute") and uec.get("partition") == "":
            partition = None
    # a partition or account renders into the endpoint's template on the login node: checked whole by the one name rule
    # (models.NAME, as submit_job's are) before anything is set — no shell or YAML character, no trailing newline
    if partition is not None and not NAME.fullmatch(partition):
        return await _malformed(app, shape, f"invalid partition {partition!r}: must match {NAME.pattern}")
    if account is not None and not NAME.fullmatch(account):
        return await _malformed(app, shape, f"invalid account {account!r}: must match {NAME.pattern}")
    if walltime is not None:
        if (checked := walltime_arg(walltime)) is None:
            return await _malformed(app, shape, (
                f"invalid walltime {walltime!r}: give how long the block runs as HH:MM:SS in whole minutes, at least "
                "00:01:00 — hours may pass 24 (48:00:00 is two days). Nothing in this call was set or started."))
        walltime = checked
    # the block's size (hpc_bridge.resources): cores, memory and GPUs per node, the node count, whole nodes or not
    sizing, bad_size = resources.requested(cores, memory_gb, gpus, nodes, whole_node)
    login_only = shape == "login"  # the login shape is free and has no size: a size named for it is said ignored
    if bad_size and not login_only:
        async with app.lock:
            return _set_nothing(_dropped_term_status(app, shape,
                                                     f"{bad_size}. Nothing in this call was set or started."))
    if login_only:
        sizing = {}
    elif workers is not None and not bad_size:
        takes_key = getattr(app.facility, "takes_size_key", None)
        if _has_login_shape(app):
            sizing[resources.WORKERS] = workers
        elif callable(takes_key) and takes_key("max_workers_per_node"):
            sizing["max_workers_per_node"] = workers
    # (a size asked alone keeps a derived block's worker count only while it IS that block — its own size restated, the
    # same block (review R2-H); any real switch drops it: warmth._repoint, review F1 / R2-E)
    if ((partition is not None or account is not None or sizing or walltime is not None)
            and (dropped := await _template_refusal(app, shape, partition, account, sizing, login_only=login_only,
                                                    walltime=walltime))):
        async with app.lock:
            return _set_nothing(_dropped_term_status(app, shape, dropped))
    if confirm_spend and shape == DEFAULT_SHAPE:
        # batch phase 2a: while this session's envelope is open, a block it confirms is admitted against it (read off
        # the lock: the meter rides the login shape)
        refused = await jobmode.block_admission(app, shape, partition=partition, account=account,
                                                sizing=sizing if not login_only else None, walltime=walltime)
        if refused is not None:
            if refused.reason == jobmode.CALL_IN_FLIGHT:   # held off by a re-bind: the block as this process knows it
                refused.block_state = _standing_block(app, shape)
            return _set_nothing(refused)
    named = [a for a, v in (("cores", cores), ("memory_gb", memory_gb), ("gpus", gpus), ("nodes", nodes),
                            ("whole_node", whole_node)) if v is not None]
    return _Asked(partition, account, sizing, named, walltime)


def _nothing_there(app: AppCtx, notice: str) -> EndpointStatus:
    """`down` for a call refused where the shape it asks for has nothing to bill — no facility bound, a shape the
    facility does not serve, a malformed argument for a shape with no runtime yet. Its session_spend is the
    session's real one (filled at the tool boundary, `_fills_spend`), never a 0 that drops what it already billed."""
    return EndpointStatus(status="down", block_state="cold", endpoint_id=app.state.endpoint_id, notice=notice)


async def _malformed(app: AppCtx, shape: str, notice: str) -> EndpointStatus:
    """A call refused before anything is set — a malformed partition or account, or a Globus login still needed (the
    startup gate). A shape with a runtime answers with its standing state (`_dropped_term_status`): never a `down` that
    would read as its block gone while it bills."""
    async with app.lock:
        if shape not in app.shapes:
            return _set_nothing(_nothing_there(app, notice))
        return _set_nothing(_dropped_term_status(app, shape, notice))


async def _template_refusal(app: AppCtx, shape: str, partition: str | None, account: str | None,
                            sizing: dict[str, Any], *, login_only: bool, walltime: str | None = None) -> str | None:
    """Why the partition, account, size or walltime a call names cannot be set — all or nothing — or None. A facility
    endpoint whose schema has no such setting drops it at the wire: never set what is not sent. A size is checked on the
    partition the call names (or the session's) against what discovery or the registry saw of it and what the
    facility's template renders; a walltime against what the facility's template takes and its own scheduler_options
    (`terms.walltime_refusal`). On a facility endpoint whose template takes it, a slice gets `exclusive: false` in
    `sizing` here (parsl's default is the whole node)."""
    # A startup-pinned facility endpoint has not read its template yet (that happens at its first block): read it first.
    load = getattr(app.facility, "load_template", None)
    if inspect.iscoroutinefunction(load):
        await load()
    if (sizing or walltime is not None) and not login_only and getattr(app.facility, "unread_for_login", False):
        # a size or walltime is checked against what the facility's template renders, which could not be read for want
        # of a Globus login: never refused on facts no one could read — the call asks for the login instead (its link),
        # and the pass after it reads the template (review round 2 of the login gate). A call naming neither needs it.
        raise LoginNeededError(NO_LOGIN)
    dropped = next((n for k, v in (("partition", partition), ("account", account))
                    if v is not None and (n := _dropped_term_notice(app, k, v))), None)  # all or nothing
    takes_key = getattr(app.facility, "takes_size_key", None)
    if (not _has_login_shape(app) and callable(takes_key) and sizing.get(resources.WHOLE, False) is None
            and (sizing.get(resources.CORES) or sizing.get(resources.MEM)) and takes_key(resources.WHOLE)):
        # on a facility endpoint a slice is only a slice when `exclusive: false` reaches its template (parsl's
        # default is the whole node): cores= / memory_gb= send it where the template takes the key
        sizing[resources.WHOLE] = False
    if not dropped and (sizing or partition is not None or walltime is not None) and not login_only:
        # the size this call asks for, on the partition it names (or the session's), checked against what
        # discovery or the registry saw of it — a slice of a whole-node partition, more than a node has, over a QOS
        # per-job cap — and against what the facility's template renders; nothing is set unless all of it holds
        base = app.shapes[shape].user_endpoint_config if shape in app.shapes else warmth._seed_uec(app, shape)
        after = {**base, **({"partition": partition} if partition is not None else {})}
        for k, v in sizing.items():
            if v is None:
                after.pop(k, None)
            else:
                after[k] = v
        if after.get("compute"):
            # the route's default GPUs follow the partition this call names, unless the session or this call chose them
            with_default_gpus(app, after, asked=resources.GPUS in sizing or resources.GPUS in app.compute_choice)
            if sizing or partition is not None:
                named_now = set(sizing) | ({"partition"} if partition is not None else set())
                dropped = size_refusal(app, after, sizing, named_now)
            if not dropped and walltime is not None:
                dropped = walltime_refusal(app, {**after, "walltime": walltime}, walltime)
    return dropped


@dataclasses.dataclass(frozen=True)
class _Applied:
    """What applying an ensure_endpoint_up's terms to the shape left, for its answer (`_apply_terms`)."""

    named: set[str]            # what THIS call named for the block (BlockTerms' "this_call"); the login shape has none
    partition: str | None      # the block's terms now
    account: str | None
    receipt: str               # a switch confirmed in this same call: what it is for, and the old block's fate
    switched_from: tuple[Any, ...] | None  # the terms that receipt moved from, read before a confirmation clears them
    was_confirmed: bool        # after a switch dropped it: this call's own confirmation is what is new
    ignored_partition: str | None  # a partition named for a login shape, which has none: said ignored
    ignored_size: list[str]    # a size named for a login shape, which has no block: said ignored
    ignored_walltime: str | None = None  # a walltime named for a login shape, which has no block: said ignored


def _answer_notice(app: AppCtx, rt: ShapeRuntime, applied: _Applied, notice: str | None) -> str | None:
    """`notice` as this call's answer says it: what the first answer after a block request that could not be recorded
    for later sessions says (said once: this clears `rt.unrecorded`), then the switch receipt (no needs_confirmation
    answer said what became of the old block, so the call that confirms the new one does, once)."""
    if unrecorded := earlier.unrecorded_note(rt):
        notice = unrecorded + (notice or "")
    if applied.receipt and rt.spend_confirmed:  # the confirmation held: what it is for, and the old block's fate
        return applied.receipt + (notice or "")
    if applied.receipt and rt.rejection is not None and notice:
        # this call's own check met a rejection (warmth._void_rejected): no new block exists, so not the
        # receipt ("…this new one included") — only what became of the old terms' block, then the rejection
        return _rejected_switch_note(app, rt, applied.switched_from) + notice[:1].upper() + notice[1:]
    return notice


def _apply_terms(app: AppCtx, shape: str, rt: ShapeRuntime, asked: _Asked, *,
                 confirm_spend: bool) -> _Applied | EndpointStatus:
    """The call's partition, account, size and walltime applied to the shape (a real change is a different block:
    warmth._repoint) — or, while a live task holds the block (the swap would cancel it), nothing changed, and the answer
    says why. Callers hold app.lock."""
    compute = rt.user_endpoint_config.get("compute")
    # what THIS call named for the block (BlockTerms' "this_call"); the login shape has none of them
    named = {k for k, v in (("partition", asked.partition), ("account", asked.account), ("walltime", asked.walltime))
             if v is not None and compute}
    if compute:
        named |= set(asked.sizing)
    epoch = rt.block_epoch
    reject = (_apply_partition(app, shape, rt, asked.partition) or _apply_account(app, shape, rt, asked.account)
              or warmth._apply_resources(app, shape, rt, asked.sizing)
              or warmth._apply_walltime(app, shape, rt, asked.walltime))
    if reject:  # a live task blocks repointing the block (the swap would cancel it) — change nothing
        return _set_nothing(EndpointStatus(
            status="up",
            block_state="warm",
            endpoint_id=app.state.endpoint_id,
            partition=rt.user_endpoint_config.get("partition"),
            account=rt.user_endpoint_config.get("account"),
            notice=reject,
        ))
    applied = _Applied(
        named=named, partition=rt.user_endpoint_config.get("partition"), account=rt.user_endpoint_config.get("account"),
        receipt=_switch_receipt(app, rt) if confirm_spend and rt.block_epoch != epoch else "",
        switched_from=rt.switch.terms, was_confirmed=rt.spend_confirmed,
        # A login shape has no partition; surface that we ignored a supplied one rather than
        # silently dropping the user's selection.
        ignored_partition=asked.partition if not compute else None, ignored_size=[] if compute else asked.sizes_named,
        ignored_walltime=asked.walltime if not compute else None)
    if confirm_spend and named and rt.user_endpoint_config.get("compute"):
        rt.question_size = size_key(app, rt.user_endpoint_config)  # the terms this call named itself
    return applied


def _down_status(eid: str | None, applied: _Applied, notice: str | None) -> EndpointStatus:
    """A terminal `down` for the block this call asked for — cold, nothing of it running, no clock left running — with
    the terms it was on, and the notice that names the cause, so the agent stops polling."""
    return EndpointStatus(status="down", block_state="cold", endpoint_id=eid,
                          partition=applied.partition, account=applied.account, notice=notice)


class _Pending(NamedTuple):
    """An ensure_endpoint_up answer that `_finish_answer` completes off the lock: the answer as it stands (its notice
    not yet said), how long the block has been provisioning, whether it is billed, and what a repair of the endpoint's
    environment did (`_env_repair_note`, which opens every answer: a `down` built off the lock opens with it too),
    whether a facility endpoint reads offline (`offline`: no queue wait, so nothing for `wait_s` to wait on), and the
    check a `provisioning` answer left out on the block, taken under the lock (`watch`, warmth.watch_of: what `wait_s`
    watches — another call may read it before `_finish_answer` runs)."""

    status: EndpointStatus
    elapsed: float
    billable: bool
    repaired: str = ""
    offline: bool = False
    watch: warmth.Watch | None = None


def _block_answer(app: AppCtx, shape: str, rt: ShapeRuntime, state: ProvisionResult, applied: _Applied, *,
                  confirm_spend: bool) -> EndpointStatus | _Pending:
    """The answer to the block's state after `warmth._provision` (`state`): the spend or account floor's question
    (nothing started by this call), a still-cold block's verdict that ends the polling (`_cold_verdict`), or — up, or
    still provisioning — the answer as it stands (`_Pending`). Callers hold app.lock."""
    if state == "needs_confirmation" and rt.earlier_unread:   # read off the lock, then decided again (the caller)
        return EndpointStatus(status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
                              partition=applied.partition, account=applied.account,
                              notice=earlier.unread_note(app) + _EARLIER_UNREAD)
    if state == "needs_confirmation":  # the spend floor — nothing started by this call (a reap's check may have)
        terms = block_terms(app, rt, named=applied.named)
        rt.question_size = size_key(app, rt.user_endpoint_config)  # the size this question names
        # what an earlier server left billing here, first: this question names it, and a yes after it is informed
        lead = earlier.spend_lead(app, rt, yes=confirm_spend)
        return EndpointStatus(
            status="needs_confirmation",
            block_state="provisioning" if rt.reap.kicked else "cold",
            endpoint_id=app.state.endpoint_id,
            partition=applied.partition,
            account=applied.account,
            block=terms,
            notice=lead + _needs_confirmation_notice(app, rt, terms),
        )
    if state == "needs_account":  # the account floor (account_required facility, no account) — nothing was started
        terms = block_terms(app, rt, named=applied.named)
        return EndpointStatus(
            status="needs_account",
            block_state="cold",
            endpoint_id=app.state.endpoint_id,
            partition=applied.partition,
            account=None,
            block=terms,
            notice=_needs_account_notice(app, terms),
        )
    billable = _billable(rt)
    # The receipt: the call that newly confirmed a billed block names what it confirmed, so a one-call start (no
    # needs_confirmation answer before it) still shows its queue, account and size. A poll that passes
    # confirm_spend=True again on a block already confirmed confirmed nothing new: no receipt.
    receipt_terms = (block_terms(app, rt, named=applied.named)
                     if confirm_spend and billable and not applied.was_confirmed and rt.spend_confirmed else None)
    eid = app.state.endpoint_id
    elapsed = 0.0
    offline = False
    status: Literal["up", "provisioning"]
    if state == "warm" and app.state.endpoint_id is not None:
        app.env_repair_handoff.pop(app.state.endpoint_id, None)   # up: nothing waits for the user's login now
    repaired = _env_repair_note(app)
    if state == "warm":
        status, notice = "up", repaired + (_worker_notice(rt.last_canary) or "worker live")
        rt.block.cold_since = None  # warm -> the cold-start grace clock resets (#32)
        if shape == "login" and app.machine:  # the login shape is PROVEN here too, not only inside connect
            connect._commit_proven_facility(app, app.machine)
        if billable:  # #21: name the block's bounds so a caller runs long work as a task
            bounds = _billed_bounds_note(app, rt)
            notice = f"{notice}. {bounds}" if notice else bounds
            notice += f" {_spend_clock_note(rt)}"   # where its figure starts (the billed sweeps of 2026-12-12)
            if spend_unit(app) == "node-hours":   # walk finding: a 0, then a null, on a billed block read as free
                why = ("no charge factor is configured for this facility" if app.charge_factor is None else
                       "HPC_BRIDGE_CHARGE_FACTOR prices one facility, and this session has billed on more")
                notice += (f" (session_spend counts node-hours: {why}, so it is not in the allocation's own units — "
                           "the block is a billed allocation, not a free tier)")
    else:
        status = "provisioning"
        if rt.block.cold_since is None:  # start the grace clock on the first cold poll
            rt.block.cold_since = time.monotonic()
        elapsed = time.monotonic() - rt.block.cold_since
        stale = getattr(app.facility, "stale_worker_note", lambda: None)()
        job, verified = warmth._known_block_job(app, rt)
        notice = _allocating_notice(applied.partition, elapsed, facility_mep=not _has_login_shape(app),
                                    stale=stale, job=job, job_verified=verified,
                                    scheduler=getattr(app.facility, "scheduler", None), user=app.worker_user)
        if shape == "login":   # no allocation on a login node: what the service says of its check, once looked up
            notice = _login_check_notice(rt.last_canary) or notice
        held_off = rt.last_canary is not None and rt.last_canary.error == HANDLES_UNREAD
        if held_off:   # after a sleep its open commands could not be read: held off, nothing is allocating (U1)
            notice = _held_off_notice()
        if (verdict := _cold_verdict(app, rt, state, applied, repaired, eid=eid,
                                     receipt_terms=receipt_terms)) is not None:
            return verdict
        offline = not _has_login_shape(app) and rt.last_canary is None
        if offline:
            # On a MEP a canary runs on EVERY poll whose manager gate passes (and is recorded even
            # when it fails), so "provisioning with no canary ever recorded" means the manager
            # itself reported OFFLINE — a facility outage, not a queue wait. "allocating nodes…"
            # would have the agent wait on a queue that doesn't exist (the #32 pilot query that
            # normally disambiguates rides the login shape, which a MEP hasn't got).
            notice = (
                f"the facility's multi-user endpoint {eid} reports OFFLINE — not a queue wait. It is run "
                "by the facility (not hpc-bridge), so nothing here restarts it: contact the facility / "
                "check its status page, then try again."
            )
        notice = repaired + notice + ("" if held_off else _dispatch_error_suffix(rt.last_canary))
    if receipt_terms is not None:   # the earlier server's block it reused, or those still billing beside it
        notice = earlier.receipt(app, rt) + (notice or "")
    if applied.ignored_partition is not None:
        notice = f"{notice or ''} (login shape has no partition; ignored {applied.ignored_partition!r})".strip()
    if applied.ignored_size:
        notice = (f"{notice or ''} (the login shape is the login node itself, with no block to size; ignored "
                  f"{', '.join(applied.ignored_size)})").strip()
    if applied.ignored_walltime is not None:
        notice = (f"{notice or ''} (the login shape is the login node itself, with no block walltime; ignored "
                  f"walltime={applied.ignored_walltime!r})").strip()
    # the block's scheduler job: the one its check answered from, once it is up (while it provisions: _finish_answer)
    st = EndpointStatus(status=status, block_state=state, endpoint_id=eid,
                        partition=applied.partition, account=applied.account,
                        block_job_id=rt.block.job if status == "up" and billable else None, block=receipt_terms,
                        notice=notice)
    return _Pending(st, elapsed, billable, repaired, offline,
                    warmth.watch_of(app, shape) if status == "provisioning" else None)


def _cold_verdict(app: AppCtx, rt: ShapeRuntime, state: BlockState, applied: _Applied, repaired: str, *,
                  eid: str | None, receipt_terms: BlockTerms | None) -> EndpointStatus | None:
    """A still-cold block's verdict that ends the polling, or None: the conflict streak at its limit, a stored login
    Globus refuses to refresh, no account for this identity, a submission whose job may have been queued (held,
    `provisioning`: #212), or a submission the scheduler REJECTED — each said as its cause. `repaired`: what a repair
    of the endpoint's environment did, which opens every answer. Callers hold app.lock."""
    if rt.transient_conflicts >= TRANSIENT_CONFLICT_LIMIT:
        rt.block.cold_since = None
        why = (f"the endpoint refused to start for this identity {rt.transient_conflicts} times in a row "
               f"(RESOURCE_CONFLICT: 'already in use … concurrent requests'). This is NO LONGER transient: "
               "another session with the SAME Globus identity is starting or holding a user endpoint here "
               "(a concurrent hpc-bridge run?), or the facility's manager is wedged. Stop retrying: end the "
               "other session or wait a few minutes, then call ensure_endpoint_up again. Nothing was started.")
        return _down_status(eid, applied, _answer_notice(app, rt, applied, repaired + why))
    if rt.last_canary is not None and rt.last_canary.login_expired:
        # Globus Auth refused to refresh the stored login: nothing can be sent until the user logs in again.
        # Not "allocating nodes…", not a config fault (live 2026-10-14). The block's state is not known, so it
        # stays `provisioning`, never a `down` that could hide a block still billing.
        rt.block.cold_since = None  # the cold-start clock restarts once work can be sent again
        return EndpointStatus(
            status="provisioning", block_state=state, endpoint_id=eid,
            partition=applied.partition, account=applied.account, block=receipt_terms,  # what it confirmed
            notice=_answer_notice(app, rt, applied, repaired + _login_expired_notice(rt.last_canary.error)),
        )
    if rt.last_canary is not None and _no_account_failure(rt.last_canary.error):
        # The manager refused to start a user endpoint for THIS identity: no local account. Not
        # 'allocating nodes' — a terminal `down`, so the agent stops polling and tells the user.
        from .login import globus_identity_label

        identity = globus_identity_label(fetch=False)  # never a network call under app.lock
        rt.block.cold_since = None
        return _down_status(eid, applied, _answer_notice(app, rt, applied, repaired + _no_account_notice(
            app, rt.last_canary.error, identity)))
    if (held := rt.block.may_be_queued) is not None:
        # The submit command exited 0, printed a job receipt or timed out (#212): its job may be queued and billing, so
        # this is never a `down` — the confirmation stands for it, no further check is sent on it
        # (warmth._confirm_worker), and the notice says how to end it (a stop releases it). It ends the polling all the
        # same: nothing changes on its own.
        return EndpointStatus(
            status="provisioning", block_state=state, endpoint_id=eid,
            partition=applied.partition, account=applied.account, block=receipt_terms,
            notice=_answer_notice(app, rt, applied, repaired + _rejected_notice(app, rt, held)),
        )
    if rt.last_canary is not None and _submit_rejected(rt.last_canary.error):
        # The scheduler refused the submission (bad account/partition/QOS, missing resource request): a
        # terminal `down` for THIS config, so the agent stops polling and changes it — not "allocating
        # nodes…" with the cause buried in a suffix (live 2026-09-09: five polls before anyone read it).
        # With one block, _provision has voided the spend confirmation (warmth._void_rejected): the next
        # call without confirm_spend asks again, and a stop expects no pilot from it.
        rt.block.cold_since = None
        return _down_status(eid, applied,
                            _answer_notice(app, rt, applied, repaired + _rejected_notice(app, rt, rt.last_canary)))
    return None


async def _finish_answer(app: AppCtx, shape: str, rt: ShapeRuntime, applied: _Applied,
                         pending: _Pending) -> EndpointStatus:
    """The answer, finished OUTSIDE the lock (dispatch takes it): for a still-cold BILLED block, ask the scheduler
    whether the pilot actually submitted. A rejected/held qsub is otherwise indistinguishable from a normal queue wait,
    leaving the caller stuck on "allocating nodes…" forever ([#32]). The grace clock keeps a not-yet-visible pilot
    during normal cold-start from being cried as rejected. (The query rides the free login shape — a compute-only
    facility has none, so it is skipped there; the #37 failure-signal path for a MEP is the dispatch-error suffix
    already on the notice.) While the block provisions, its scheduler job is the newest pilot the probe lists for this
    endpoint (the one its verdict names). Where its verdict quotes a refusal its user endpoint logged, the answer may
    instead be a final `down`: the void of `_void_logged_refusal` (#212). A wait's look (warmth.WATCH) adds none of it:
    the probe and the estimate are the call's own first answer's, said once (`_wait_for_block`)."""
    st = pending.status
    notice, eid = st.notice, st.endpoint_id
    probe: scheduler_ops.PilotProbe | None = None
    if (st.status == "provisioning" and pending.billable and eid and _has_login_shape(app)
            and warmth.WATCH.get() is None):
        block = rt.block   # the block the probe reads (read before it, as the probe reads it)
        found, probe = await _probe_cold_block(app, shape, rt, eid, pending.elapsed)
        if probe is not None and probe.refused:   # its own probe: it looks whatever a concurrent call does
            voided = await _void_logged_refusal(app, shape, rt, eid, block)
            if voided is not None:
                return _down_status(eid, applied, _answer_notice(app, rt, applied, pending.repaired + voided))
        broken = rt.last_canary is not None and broken_endpoint_env(rt.last_canary.error)
        if found and not (broken and probe is not None and probe.category == "rejected"):
            # (an endpoint that could not start its user endpoint submitted nothing: the empty queue is that, not a
            # rejection the probe could only guess at)
            notice = f"{notice} {found}"
        if probe is not None and probe.category != "unknown":
            st.block_job_id = probe.subject
        # still queued (not held, not refused, not running): the scheduler's planned start, said as an estimate
        if ((job := _queued_pilot(probe)) is not None
                and (estimate := await queues.while_queued(app, job, _login_reader(app, eid), what=f"pilot {job}"))):
            notice = f"{notice} {estimate}".strip()
    st.preauth_command = _env_repair_preauth(app) if st.status == "provisioning" else None
    # what a wait can watch: a check sent to the block still out — or landed, its answer unread — when this answer was
    # decided under the lock (never one that failed and was read: its failure is the answer), nothing the user must do,
    # no verdict the probe read, and not a facility endpoint's block allocating so long that its notice asks the user
    # to look instead. The check is the one taken
    # under the lock (`pending.watch`), never looked up again here: another call may have read it while the probe above
    # ran off the lock, and the wait's look then answers from the state that call left (up), where looking again found
    # nothing out and this answer said "allocating nodes…" of a block already up, with no wait (test_wait_s, 2026-12-16)
    unseen = not _has_login_shape(app) and pending.elapsed >= MEP_UNSEEN_S
    st._waits = (st.status == "provisioning" and st.preauth_command is None and not pending.offline and not unseen
                 and (probe is None or probe.category in ("unknown", "starting", "queued"))
                 and pending.watch is not None)
    st._watch = pending.watch if st._waits else None
    # the WORDS offer a wait only while that check is still this runner's, unread, and nothing under it changed: one
    # another call read meanwhile — up, or failed and its runner marked for a rebuild — is no check left to wait on (the
    # next call reads where the block stands). A wait_s call still watches it: its look answers from what that call
    # recorded, or says the failure (`_wait_for_block`; review round 1 of #377)
    if st._waits and _still_watchable(app, shape, pending.watch):
        notice = f"{notice}{_wait_advice(shape)}".strip()
    st.notice = _answer_notice(app, rt, applied, notice)
    return st


def _still_watchable(app: AppCtx, shape: str, watch: warmth.Watch | None) -> bool:
    """`watch` still holds (the same endpoint, runtime and runner, not marked for a rebuild) and its check is still the
    runner's own, unread (`holds_check`; a runner without it: held)."""
    if watch is None or not watch.holds(app, shape):
        return False
    holds_check = getattr(watch.runner, "holds_check", None)
    return not callable(holds_check) or bool(holds_check(watch.check))


def _wait_advice(shape: str) -> str:
    """The words that offer a wait where one would watch a check still out (`EndpointStatus._waits`)."""
    shape_arg = "" if shape == DEFAULT_SHAPE else f"shape={shape!r}, "
    return f" ensure_endpoint_up({shape_arg}wait_s=60) waits for it in one call."


async def _void_logged_refusal(app: AppCtx, shape: str, rt: ShapeRuntime, eid: str, block: Block) -> str | None:
    """#212, the user's decision D1. The probe quoted a refusal of these terms from the block request's own user
    endpoint log: the lost-result race (upstream globus/globus-compute#2217) — that user endpoint failed our check with
    bad state and its report never left it, so the service lists the check as queued. Left alone, the runner sends a
    check again after runner._CANARY_MAX_WAIT_S, the manager starts that user endpoint again, and it submits again on a
    yes the user was told was refused. So this looks once more, with the stop's own evidence under the stop's own
    conditions (`_settle_by_evidence`), and voids the confirmation only where that evidence settles the check `lost`:

    - batch mode: a new life of a user endpoint starts no block by itself (`compute_init_blocks` 0), on an endpoint
      whose template gives each block request a user endpoint of its own and names the request in its log;
    - every task of ours for that block request — in memory and on the record on disk, which must be readable — is a
      check with a task id, at least `_EVIDENCE_SETTLED_S` (35 s) old (warmth._void_candidates), taken before that user
      endpoint's latest bad state in a life that had subscribed; no process of it and no fresh pid file; the manager's
      log shows that life's exit with nothing after it; two samples that agree (scheduler_ops._uep_verdict);
    - the refusal is that very life's — read again between the two samples and tied to the life they judged by the line
      it starts on (scheduler_ops._life_refusal), never an earlier life's — and a refusal of these terms: never an exit
      0, a job receipt or a timeout, whose job may exist (#212's Part 1).

    The void is then FINAL, like the stop's own `lost` (warmth._void_lost_refusal): the check's verdict is recorded
    once, the re-ask and stop_endpoint reuse it, nothing reads the log again, and the answer says it in words no later
    stop contradicts (it sees the same verdict: "nothing to cancel"). A block after it needs a fresh yes and is a new
    block request. What it takes on trust is what the stop takes: a wrong void needs the Globus Compute service both to
    deliver a check to that user endpoint's queue more than about a second after returning its task id AND its start
    request to reach the manager more than 35 s late.

    Returns the void's words (`_logged_refusal_notice`), which each caller's answer carries: ensure_endpoint_up's `down`
    (`_finish_answer`) and run_shell's / reset_session's `failed` (`_cold_answer`) — one rule, one verdict. Concurrent
    calls may each look; the lock's second reading makes a double void impossible. Short of any condition: None, and the
    answer stays as it was — likely REJECTED, `provisioning` / `cold_start`, the confirmation kept.

    A look whose evidence command came back (void or not), or was cut off at `_EVIDENCE_TIMEOUT_S` — its command may
    still be queued on the login worker, where `_login_busy` cannot see it, and another would queue behind it — spends
    the look of the probe of this block recorded before it was sent (`_spend_look`). So sequential polls inside the
    reuse window send at most one evidence command per probe (one that completes or is cut off at 25 s); a cancelled
    one may be sent again, and a cheap condition, which touches no login node, spends nothing. Bounded: the record's
    flush and read at 5 s each, the look at `_EVIDENCE_TIMEOUT_S`; the look is read-only, so a cancelled answer leaves
    nothing behind."""
    fac = app.facility
    if not (getattr(fac, "fresh_ueps", False) is True and getattr(fac, "logs_block_requests", False) is True
            and getattr(fac, "compute_init_blocks", None) == 0):
        return None
    # the record of our tasks on disk too, as the stop reads it (after this process's own pending writes; off the loop):
    # one that cannot be read may hide a check of that block request, so nothing is voided (fail closed)
    await warmth._flush_all(app, timeout=5.0)
    rows, problem = await warmth._read_checks(eid, 5.0)
    if problem:
        return None
    async with app.lock:
        checks = warmth._void_candidates(app, shape, rt, eid, block, rows)
    n = checks[0].block if checks else None
    if not checks or n is None:
        return None
    # each check's age, read BEFORE the command is sent (the login node's clock is read after it), as the stop reads it
    now, mono = time.time(), time.monotonic()
    wanted = [(warmth._check_key(c), n, (mono - c.taken_mono) if c.taken_mono is not None else (now - c.taken_at))
              for c in checks if c.taken_at is not None]
    if min(age for _, _, age in wanted) < scheduler_ops._EVIDENCE_SETTLED_S:
        return None   # too recent for its user endpoint's fate to be settled: the evidence would say so
    try:
        cmd = scheduler_ops._uep_evidence_cmd(eid, [n], refusal=n)
    except ValueError:   # an endpoint id that is not a UUID: no command is built
        return None
    try:
        out = await asyncio.wait_for(_login_runner(app)(cmd), timeout=_EVIDENCE_TIMEOUT_S)
    except TimeoutError:
        out = None   # cut off: its command may still be queued on the login worker, where `_login_busy` cannot see it
    if out is not None and out.phase != "complete":
        return None
    async with app.lock:   # it ran to completion, void or not, or was cut off: the look of its probe is spent
        _spend_look(rt, block, mono)
    if out is None or out.exit_code != 0:
        return None
    stdout = out.stdout or ""
    found = scheduler_ops._read_uep_evidence(stdout, eid, wanted)
    evidence = [found[key] for key, _, _ in wanted]
    if not all(ev.lost for ev in evidence):
        return None
    answer = scheduler_ops._life_refusal(stdout, eid, evidence[0])   # (every check names the same user endpoint)
    if answer is None:
        return None
    async with app.lock:   # nothing moved meanwhile: the same block, its spend confirmed, the same checks unresolved
        again = warmth._void_candidates(app, shape, rt, eid, block, rows)
        if again is None or {warmth._check_key(c) for c in again} != {key for key, _, _ in wanted}:
            return None
        warmth._void_lost_refusal(app, rt, eid, checks, answer)
        lost = [(c, ev.uep or "", ev.bad_at or "") for c, ev in zip(checks, evidence, strict=True)]
        return _logged_refusal_notice(app, rt, answer, lost)


def _queued_pilot(probe: scheduler_ops.PilotProbe | None) -> str | None:
    """The pilot the probe's verdict names, while the scheduler still has it waiting to start — Slurm's PENDING (P),
    PBS's queued (Q) or waiting (W); not held (H), not one it cannot run as submitted (N), not running
    (scheduler_ops._pilot_state) — else None."""
    if probe is None or probe.subject is None or probe.category == "unknown":
        return None
    state = next((s for job, s, _reason, _word in probe.live if job == probe.subject), None)
    return probe.subject if state in ("P", "Q", "W") else None


def _env_repair_note(app: AppCtx) -> str:
    """What a repair of this endpoint's broken environment did (warmth._repair_broken_env), said once per note — or,
    while it waits for the user's login (`AppCtx.env_repair_handoff`) or for work on the endpoint to end
    (`env_repair_deferred`), what it waits for, said on every answer until then. Read only where every answer that
    follows carries it — the `down` ones included (review round 1, 2026-10-31: a refused block's answer dropped a note
    already marked said, and the repair went unsaid)."""
    eid = app.state.endpoint_id
    if eid is None:
        return ""
    if eid in app.env_repair_handoff:
        return app.env_repair_handoff[eid][1]
    if eid in app.env_repair_deferred:
        return app.env_repair_deferred[eid]
    note = app.env_repairs.get(eid)
    if not note or app.env_repair_said.get(eid) == note:
        return ""
    app.env_repair_said[eid] = note
    return note


def _env_repair_preauth(app: AppCtx) -> str | None:
    """The command the user runs in their own terminal so a repair can log in (`_env_repair_note`), or None."""
    eid = app.state.endpoint_id
    return app.env_repair_handoff[eid][0] if eid is not None and eid in app.env_repair_handoff else None


async def _probe_cold_block(app: AppCtx, shape: str, rt: ShapeRuntime, eid: str,
                            elapsed: float) -> tuple[str, scheduler_ops.PilotProbe | None]:
    """The pilot probe of a billed block still cold after `elapsed` s (scheduler_ops._augment_provisioning), run OFF the
    lock (its dispatch takes it), and what it found recorded on the runtime and terms it was for — and the pilot it
    names recorded as one of this session's blocks (`AppCtx.session_pilots`). Returns the words it
    adds to the notice ("" when it could not tell, or inside the grace) and the probe (None: it could not tell)."""
    # what the probe is for, read before it runs off the lock: the block (a concurrent switch, reap or rejection starts
    # another, which its reading is no news about — warmth._same_block) and when a worker last answered on it, so the
    # record can tell one that answered DURING the probe
    probe_block, answered = rt.block, rt.block.warm_confirmed_at
    # the block request names its user endpoint's log, where the probe may read a refusal's own words (quoted: this
    # read alone is not conclusive, so nothing is voided on it — only on the stop's own evidence, which a refusal of
    # these terms lets the caller look for: `_void_logged_refusal`)
    found, probe = await scheduler_ops._augment_provisioning(app, eid, "", elapsed, _login_runner(app),
                                                             confirmed_at=rt.confirmed_at,
                                                             block=rt.user_endpoint_config.get("hpcb_block"),
                                                             confirmed_wall=rt.confirmed_wall)
    found = found.strip()
    async with app.lock:
        if (elapsed >= PROVISION_GRACE_S and app.state.endpoint_id == eid and app.shapes.get(shape) is rt
                and warmth._same_block(rt, probe_block)):
            # for run_shell's cold answer (_cold_answer): its words, and whether they quoted a refusal of these terms —
            # its look owed until one comes back or is cut off (`_spend_look`)
            rt.probe_said = (probe_block, time.monotonic(), found, probe is not None and probe.refused)
        if probe is not None and probe.category != "unknown":
            if probe.subject:
                # the block's pilot, as the answer names it (`block_job_id`): this session's own block from here, so
                # the envelope's meter counts it as such and exclude_jobs refuses it (sweep 2026-12-06, P1) — even
                # when a switch during the probe makes it an earlier request's (still this session's). A guessed one
                # (not `exact`) is a pilot of this endpoint all the same (the probe lists only those), so it is
                # counted so too; only one told by its user endpoint stands for the block's reservation
                # (jobs._link_block: a guess linked there hid a bigger block behind it — review round 2, B1)
                app.session_pilots.add((eid, probe.subject))
            # what is still queued or HELD, for a switch or a reconnect to say (a held pilot never idle-releases)
            warmth._record_pilots(app, shape, rt, eid, probe_block, probe.live, probe.subject, probe.exact)
            if probe.dead is not None:
                # A pilot that ran and died before any worker answered: the check it was started for is still
                # queued, and the endpoint can submit pilots for it. Recorded to NAME it (a stop says what became of
                # that check, which its own state decides) — on the runtime and terms the probe was for (live
                # 2026-10-15, slurm_worker_died).
                warmth._record_dead_pilot(app, shape, rt, eid, probe_block, answered, *probe.dead, probe.jobs)
    return found, probe


def _look_owed(rt: ShapeRuntime, block: Block) -> bool:
    """The last probe of `block` (`probe_said`) quoted a refusal of these terms whose look (`_void_logged_refusal`) is
    not yet spent (`_spend_look`): a poll that reuses its words may take it (`_cold_answer`). Callers hold app.lock."""
    said = rt.probe_said
    return said is not None and said[0] is block and said[3]


def _spend_look(rt: ShapeRuntime, block: Block, sent: float) -> None:
    """A look with the stop's evidence, sent at `sent` (time.monotonic()), came back or was cut off: the last probe of
    `block`, if recorded before then, has had its look — a poll reusing its words sends no other (the reuse window keeps
    polls off the login shape's one worker), and a probe after the window may look again. A probe recorded since keeps
    its own. Callers hold app.lock."""
    said = rt.probe_said
    if said is not None and said[0] is block and said[1] <= sent and said[3]:
        rt.probe_said = (said[0], said[1], said[2], False)


def _login_busy(app: AppCtx) -> bool:
    """The login shape's one worker has work in flight (a command counted in `inflight`, a live task): a probe or a look
    sent now would wait behind it. Callers hold app.lock."""
    login = app.shapes.get("login")
    return login is not None and (login.inflight > 0 or bool(_live_task_handles(app, "login")))


def _dropped_term_status(app: AppCtx, shape: str, dropped: str) -> EndpointStatus:
    """A refused partition/account (the facility would drop it at the wire): nothing changed, so the answer is the
    shape's standing state, never a `down` that would read as the block gone while it bills. A confirmed block is `up`
    (or `provisioning` until first seen warm) on its current terms; an unconfirmed shape is the spend question for
    those terms. No probe: a refusal sends nothing."""
    rt = _shape_runtime(app, shape)
    terms = block_terms(app, rt) if _billable(rt) else None
    uec = rt.user_endpoint_config
    # the refusal says what to send again; the current terms follow — never "ask which account": the call carried it
    stood = f" {_terms_line(app, terms, lead='The current terms')}" if terms is not None else ""
    if rt.spend_confirmed or terms is None:
        warm = rt.block.since is not None or rt.block.warm_confirmed_at is not None
        return EndpointStatus(status="up" if warm else "provisioning", block_state="warm" if warm else "provisioning",
                              endpoint_id=app.state.endpoint_id,
                              partition=uec.get("partition"), account=uec.get("account"),
                              notice=(dropped + stood).strip())
    return EndpointStatus(status="needs_confirmation", block_state="provisioning" if rt.reap.kicked else "cold",
                          endpoint_id=app.state.endpoint_id,
                          partition=uec.get("partition"), account=uec.get("account"), block=terms,
                          notice=(dropped + stood).strip())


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
    if app.login_flow is not None and app.login_flow.status() == "waiting":
        return f"waiting for the Globus sign-in in the browser — {took}"
    if not _has_login_shape(app):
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


@_fills_spend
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
) -> EndpointStatus:
    """Ensure the personal HPC endpoint is up; report whether its pilot block is warm.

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
    Not needed for shape="login" (free). While a budget envelope of this session's is open (submit_job,
    open_campaign), the block is admitted against it; status="refused", reason "envelope_unit", while a job the meter
    counts there bills in another unit than the envelope (the notice names it and the ways out).

    The block's size, per node — `cores`, `memory_gb` (GB), `gpus` — and `nodes` ask for what the work needs: a slice of
    a node, not a whole one, unless `whole_node=True` or the partition hands out only whole nodes. With none of them on
    a per-core partition the terms PROPOSE a modest slice (a few cores and their memory) for the user to confirm or
    change. `nodes` > 1 is one shell over the whole allocation, on the first node, like salloc: run work across the
    nodes with srun from it; nodes not used still bill. Like `partition`, the size persists for the session, and a
    change is a different block (spend is asked again). The terms never claim a slice they cannot show: where nothing
    shows a partition shares nodes they say a whole node (parsl's default), and its cost. A size the partition cannot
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
    app, agent = ctx.request_context.lifespan_context, resolve_agent(ctx)
    if shape == DEFAULT_SHAPE and (got := await _swarm_refusal(app, agent)) is not None:
        return _refused_endpoint(app, got[1], got[0])   # a swarm is open: a billed block is not this agent's to start

    async def asked_then_waited() -> EndpointStatus:
        t0 = time.monotonic()
        first = await _ensure_endpoint_up(app, shape, partition, confirm_spend, account, cores, memory_gb, gpus, nodes,
                                          whole_node, env=env, agent=agent, walltime=walltime)
        out = await _wait_for_block(app, shape, first, started=t0, wait_s=wait_s, agent=agent)
        # the login node up: what of hpc-bridge's runs there, from one read (the value-study pilot, 2026-12-16)
        return await _with_footprint(app, out) if shape == "login" and out.status == "up" else out

    return await _heartbeat(ctx, asked_then_waited(), "ensure_endpoint_up", state=lambda t: _block_words(app, shape, t))


# ---- one wait instead of repeated polls (ensure_endpoint_up's `wait_s`) ----------------------------------------------

# The most a call waits, counted from its start: under the 2 minutes after which a host may move a long tool call to
# the background; the 15 s heartbeat keeps a client's per-request timer alive meanwhile (`_HEARTBEAT_S`). The one look
# that reads a landed check gets at most `_WAIT_MARGIN_S` more, so a call answers within about 100 s.
_WAIT_MAX_S = 90.0
_WAIT_MARGIN_S = 10.0
_WAIT_POLL_S = 1.0   # how often the wait reads whether the check it watches has landed (a read in memory: free)
_wait_sleep = asyncio.sleep   # indirection: a test acts once the wait has begun, however long the first pass took


def _wait_limit(wait_s: Any) -> float:
    """`wait_s` as a call may wait: 0 for none (and anything that is not a positive number), at most `_WAIT_MAX_S`."""
    try:
        w = float(wait_s or 0.0)
    except (TypeError, ValueError):
        return 0.0
    return min(w, _WAIT_MAX_S) if w > 0 else 0.0


async def _wait_for_block(app: AppCtx, shape: str, first: EndpointStatus, *, started: float, wait_s: Any,
                          agent: Agent = IMPLICIT) -> EndpointStatus:
    """ensure_endpoint_up's wait. It only WATCHES: the check the call's own pass left out on the block (taken under the
    lock that decided its answer: `EndpointStatus._watch`, the runner's `pending_check`), read in memory every
    `_WAIT_POLL_S` — never a check sent, a runner rebuilt, a bootstrap, a probe or a submit. It waits only while its
    first answer is one a wait can help
    (`EndpointStatus._waits`) and that check is still out, until `wait_s` (`_wait_limit`) since the call `started`
    (time.monotonic()), and answers:

    - the check landed — answered or failed: ONE look reads it (`_ensure_endpoint_up` under `warmth.WATCH`: no terms, no
      confirm_spend, nothing sent, rebuilt, repaired or probed; at most `_WAIT_MARGIN_S` past the limit) and its answer
      is the call's — up, or the failure's own answer;
    - the endpoint, runtime or runner changed under it (a stop, a teardown, a connect, a rebuild), the Globus login
      left, or the look could not be made in time: nothing is read, and the answer says which (`_stopped_waiting`);
    - another call read the landed check first: the look answers from the state that call left (warmth._confirm_worker:
      up if it saw a worker), never reading, sending or overwriting anything;
    - the limit, or the check past the time after which the next call sends it again: the first answer, still coming up
      (`_still_coming_up`).

    Every answer after a wait says how long it waited and keeps what the call's first answer said, its notes on the
    call's own arguments included ("As this call began: …"). `first` itself when there was nothing to watch."""
    until = started + _wait_limit(wait_s)
    # the check the call's own pass left out, as its locked step saw it (`EndpointStatus._watch`): never looked up again
    # now — another call may have read it since (the look then answers from what that call recorded) or sent another
    watch: warmth.Watch | None = first._watch if first._waits else None
    if watch is None or until <= time.monotonic():
        return first
    # a check whose answer the result stream lost is looked up at the service by its task id (the runner's
    # `look_check`, at most every runner.LOOK_EVERY_S: a read, never a send) — its answer there lands it
    landed = getattr(watch.runner, "check_landed", None) or (lambda c: c.done())
    look = getattr(watch.runner, "look_check", None)
    while not landed(watch.check) and watch.holds(app, shape) and watch.runner.pending_check() is watch.check:
        if (left := until - time.monotonic()) <= 0:
            break
        await _wait_sleep(min(_WAIT_POLL_S, left))
        if callable(look) and not landed(watch.check) and watch.holds(app, shape):
            await look(watch.check)
    if not watch.holds(app, shape):
        rt = app.shapes.get(shape)
        holds_check = getattr(watch.runner, "holds_check", None)
        if (app.state.endpoint_id == watch.eid and rt is watch.rt and rt.runner is watch.runner
                and landed(watch.check) and callable(holds_check) and not holds_check(watch.check)):
            # the same runtime and runner, the watched check landed and read by another call, which marked the runner
            # for a rebuild: it had failed — its failure is said (what that call recorded), nothing read or rebuilt
            # here. Anything else that marks a runner (a new login, a batch row's failed submit, a repair, an adopted
            # earlier block) is said as what it is: what the wait watched changed (review round 3)
            return _stopped_waiting(first, time.monotonic() - started, shape, "failed",
                                    _dispatch_error_suffix(rt.last_canary))
        return _stopped_waiting(first, time.monotonic() - started, shape, "moved")
    if not landed(watch.check):
        return _still_coming_up(first, time.monotonic() - started, shape,
                                out=watch.runner.pending_check() is watch.check)
    token = warmth.WATCH.set(watch)
    try:
        last = await asyncio.wait_for(_ensure_endpoint_up(app, shape, agent=agent, say_env=False),
                                      timeout=max(until - time.monotonic(), 0.0) + _WAIT_MARGIN_S)
    except warmth.WatchMoved as moved:
        return _stopped_waiting(first, time.monotonic() - started, shape, moved.args[0] if moved.args else "moved")
    except TimeoutError:   # the look could not be made in time (a busy session, a slow service): said, not waited out
        return _stopped_waiting(first, time.monotonic() - started, shape, "late")
    finally:
        warmth.WATCH.reset(token)
    if last.status in ("up", "provisioning") and last.block is None:
        last.block = first.block   # the receipt of this call's own yes (a one-call start still shows what it started)
    return _said_after_wait(app, _after_wait(first, last, time.monotonic() - started, shape))


def _began(first: EndpointStatus, shape: str) -> str:
    """The call's first answer as an answer after a wait carries it — everything it said once and its notes on the
    call's own arguments — less the offer of a wait (`_wait_advice`), which the wait has taken."""
    said = (first.notice or "").replace(_wait_advice(shape).strip(), "").strip()
    return f" As this call began: {said}" if said else ""


def _after_wait(first: EndpointStatus, last: EndpointStatus, waited_s: float, shape: str) -> EndpointStatus:
    """The answer of a wait whose look read the landed check: that look's, opening with how long it waited, then what
    the call's first answer said (`_began`)."""
    said = f"After waiting {display.ago(waited_s)}: {last.notice or ''}".strip()
    last.notice = (said if said.endswith((".", "!", "?", ")")) else f"{said}.") + _began(first, shape)
    return last


def _restated(first: EndpointStatus) -> EndpointStatus:
    """The call's first answer, given again after a wait: the same answer, its session spend read again at the tool
    boundary (`_fills_spend`), not as it stood when the wait began."""
    return EndpointStatus.model_validate(first.model_dump(exclude={"session_spend", "session_spend_unit"}))


def _still_coming_up(first: EndpointStatus, waited_s: float, shape: str, *, out: bool) -> EndpointStatus:
    """A wait that ended with the block still coming up: the call's first answer, saying so — and offering the wait
    again only while the check it watched is still out (`out`; past its time the next call sends it again)."""
    st = _restated(first)
    again = _wait_advice(shape) if out else " The next ensure_endpoint_up looks again."
    st.notice = (f"Still coming up after waiting {display.ago(waited_s)}: the check sent to the block has not been "
                 f"answered yet.{again}" + _began(first, shape))
    return st


# Why a wait stopped with nothing read (`_stopped_waiting`), each in its own words (review round 2: a look the session's
# busy lock kept out was said as a check not answered yet, and a login gone as a stop or a teardown).
_STOPPED_WHY = {
    "moved": "this session's endpoint or block changed meanwhile (a stop, a teardown, a connect, or its runner "
             "rebuilt), so nothing more was looked at and this answer may be out of date — call ensure_endpoint_up to "
             "see where it stands.",
    "login": "the stored Globus login went away meanwhile, so the check's answer was not read and nothing was sent — "
             "call ensure_endpoint_up, which asks for the login first.",
    "late": "the check this call waited for has been answered, but this call could not read the answer in time (the "
            "session busy with another call, or a slow service) — call ensure_endpoint_up to see where the block "
            "stands.",
    "failed": "another call read the check this call waited for, and it had failed{detail}. That call's answer is the "
              "block's; call ensure_endpoint_up to see where it stands.",
}


def _stopped_waiting(first: EndpointStatus, waited_s: float, shape: str, why: str, detail: str = "") -> EndpointStatus:
    """A wait that read nothing — what it watched changed under it (`moved`), another call read its check and found it
    failed (`failed`, with that call's diagnosis: `detail`), the Globus login left (`login`), or its look could not be
    made in time (`late`): the answer is the call's first, saying why and that it may be out of date — never a
    bring-up, a check or a submit made to find out."""
    st = _restated(first)
    said = _STOPPED_WHY.get(why, _STOPPED_WHY["moved"]).replace("{detail}", detail)
    st.notice = f"Stopped waiting after {display.ago(waited_s)}: {said}" + _began(first, shape)
    return st


def _said_after_wait(app: AppCtx, st: EndpointStatus) -> EndpointStatus:
    """What the looks of a wait left unsaid (`say_env=False`), said once by its answer, as `_ensure_endpoint_up` says
    it: a pending env's news and failure, and a Globus login that landed."""
    if note := envs.take_note(app):
        st.notice = f"{note} {st.notice}".strip() if st.notice else note
    st.env_failed = st.env_failed or envs.take_failed(app)
    _said_landed(app, st)
    envs.mark_said(app, st.notice)
    return st


class RegistryUnavailable(RuntimeError):
    """list_facilities could not read the registry — the network or the Search service, not an empty index."""


def _registry_transport_error(exc: BaseException) -> bool:
    """Network / Globus API / OS failures reaching the registry — the cases an empty list may stand for."""
    if isinstance(exc, (OSError, TimeoutError)) or hasattr(exc, "http_status"):
        return True
    return type(exc).__name__ in ("GlobusAPIError", "GlobusConnectionError", "GlobusTimeoutError",
                                  "NetworkError", "SearchAPIError", "GlobusConnectionTimeoutError")


async def _list_facilities(query: str = "") -> list[CatalogSummary]:
    try:
        return await binding.make_catalog().discover(query)
    except Exception as exc:
        # The registry id is built in, so what lands here is either the network (an empty list is
        # honest: the agent can still BYO) or a BUG — which must not hide behind "no facilities"
        # (found in review: the old blanket net reported an AttributeError as an empty registry).
        print(f"hpc-bridge: list_facilities failed ({type(exc).__name__}: {exc})", file=sys.stderr)
        if _registry_transport_error(exc):
            # an error, never an empty list: `[]` read as "no facilities" while Globus Search was down for
            # maintenance (2026-10-24) — the agent had to probe the index itself to tell the two apart
            raise RegistryUnavailable(
                f"the facility registry (a Globus Search index) is unavailable — {binding.registry_outage(exc)}. "
                "This is not an empty registry: list_facilities again in a few minutes. A cluster you bring still "
                "works meanwhile (connect_facility with ssh_host=…).") from exc
        raise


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

    stewards=True asks instead the OPTIONAL consent for the exchange job stewards report through (only when a notice
    said how to turn them on): one Globus consent page; declining it changes nothing else."""
    return await _heartbeat(ctx, login_gate._authenticate(ctx.request_context.lifespan_context, force=force, mode=mode,
                                                          stewards=stewards),
                            "authenticate (waiting for the Globus login)")


async def complete_login(code: str, ctx: Context, stewards: bool | None = None) -> LoginStatus:
    """Finish a paste-mode Globus login with the one-time authorization code the user pasted (from
    the page Globus showed after they approved). Single-use and short-lived — not a password, not a
    token. Only needed when authenticate()/connect_facility reported login_mode="paste".

    stewards=True: the code came from the page of the stewards' OPTIONAL consent (its notice says so); stewards=False:
    from hpc-bridge's login page. Unset, the link that is waiting decides."""
    return await login_gate._complete_login(ctx.request_context.lifespan_context, code, stewards=stewards)


async def complete_preauth(code: str, ctx: Context) -> PreauthStatus:
    """Open the shared SSH connection to a facility that asked for a ONE-TIME CODE (TOTP / Duo passcode) — the
    FALLBACK after connect_facility returned needs_preauth with preauth_code_ok=true: the user's own terminal comes
    first (the preauth_command); use this only if they cannot run it. Ask the USER for the current code from their
    authenticator and pass it here; it is single-use and expires in seconds. NEVER pass a password: this tool
    refuses any login prompt that says "Password" (some passcode prompts do, ALCF's among them), and then the user
    opens the session in their own terminal with the preauth_command. On success, call connect_facility again."""
    return await _heartbeat(ctx, _complete_preauth(ctx.request_context.lifespan_context, code), "complete_preauth")


async def _complete_preauth(app: AppCtx, code: str) -> PreauthStatus:
    from . import preauth as _pre
    from .state import _state_dir

    pending = app.pending_preauth
    if pending is None:
        return PreauthStatus(phase="failed",
                             notice="no facility is waiting for a code — call connect_facility first (it reports "
                                    "needs_preauth with the host).")
    facility, target = pending
    if not _pre.looks_like_code(code):
        return PreauthStatus(phase="failed", preauth_command=target.preauth_command(),
                             notice="that is not a one-time code (4–16 letters/digits). hpc-bridge never sends "
                                    "passwords; ask the user for the CURRENT authenticator code, or have them open "
                                    "the session in their own terminal with preauth_command. If it was their "
                                    "password, it is now in the transcript: tell them to change it, and never "
                                    "repeat it.")
    state = _state_dir()
    state.mkdir(parents=True, exist_ok=True)
    ok, why = await asyncio.to_thread(_pre.open_master_with_code, target, code, state_dir=state)
    if ok:
        resume = app.preauth_resume or f"connect_facility({facility!r})"
        app.pending_preauth = None
        app.preauth_resume = None
        return PreauthStatus(phase="opened",
                             notice=f"{why}. Call {resume} again — it rides this connection with no further auth.")
    if "PASSWORD" in why:
        return PreauthStatus(phase="needs_terminal", preauth_command=target.preauth_command(),
                             notice=why + f"\n    {target.preauth_command()}")
    return PreauthStatus(phase="failed", preauth_command=target.preauth_command(), notice=why)


# MCP tool annotations. Codex lets a tool skip its approval prompt only when it is read-only (or non-destructive AND
# closed-world). Only the two that just read say so, and report_issue, the one closed-world tool: it writes a draft to a
# file of its own and reaches nothing else (posting is the agent's `gh`, on the user's yes). Every other tool reaches a
# remote facility. The spend gate is enforced by the server regardless of a host's approvals.
_READ_ONLY = ToolAnnotations(readOnlyHint=True, openWorldHint=True)
_DESTRUCTIVE = ToolAnnotations(readOnlyHint=False, destructiveHint=True, openWorldHint=True)
_LOCAL_DRAFT = ToolAnnotations(readOnlyHint=False, destructiveHint=False, openWorldHint=False)
_HINTS = {"list_facilities": _READ_ONLY, "poll_task": _READ_ONLY, "teardown_endpoint": _DESTRUCTIVE,
          "report_issue": _LOCAL_DRAFT}

# Each tool's title: what a host shows a person in place of its name ("Run a shell command", not run_shell). MCP's
# display order is `title`, then `annotations.title`, then the name; `_register_tools` sets both, with the hints above.
_TOOL_TITLES = {
    "list_facilities": "List facilities",
    "connect_facility": "Connect to a facility",
    "authenticate": "Sign in to Globus",
    "complete_login": "Finish the Globus sign-in",
    "complete_preauth": "Open the SSH login with a one-time code",
    "ensure_endpoint_up": "Bring up the endpoint",
    "run_shell": "Run a shell command",
    "poll_task": "Check on a running command",
    "reset_session": "Reset the shell session",
    "stop_endpoint": "Stop the block (stop spending)",
    "teardown_endpoint": "Tear down the endpoint",
    "login_shell": "Run a command on the login node over SSH",
    "status": "Check a batch, job or campaign",
    "cancel": "Cancel a batch, job or campaign",
    "run_batch": "Run a batch of tasks",
    "submit_job": "Submit a scheduler job",
    "export_handoff": "Hand off the endpoint",
    "open_campaign": "Open a campaign",
    "open_swarm": "Open an agent swarm",
    "assign_node": "Assign a swarm node",
    "report_issue": "Draft a bug report for hpc-bridge",
}


def _shown(name: str) -> dict[str, Any]:
    """A tool's title and annotations as `add_tool` takes them: its title on the tool and in its annotations, with the
    read-only or destructive hint it has (`_HINTS`) and no other."""
    title = _TOOL_TITLES[name]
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
    return await _list_facilities(query)


async def _connect_facility(
    app: AppCtx, facility: str, ssh_host: str | None = None, details: FacilityDetails | None = None,
    route: str | None = None, *, agent: Agent = IMPLICIT,
) -> ConnectFacilityResult:
    """The connect flow lives in connect.py; this wrapper injects the login-shape runner (resolved from
    this module at call time, so a test that patches server._run_shell reaches the allocation listing). At bind, the
    swarms' loop starts (swarm_nodes.ensure_loop: it reconciles every swarm an earlier process left, any facility), a
    bind with a login shape catches the facility up — every open job this ledger holds there read once, in the
    background, after this answer (jobs.ensure_catch_up) —, the mailboxes of ended records an earlier process's
    stewards left are closed (stewards.close_ended), and the stewards' rotation starts (stewards.ensure_rotation: it
    ends at once with no open record to rotate for). A sleep
    since the last call renews the result streams first (warmth.note_wake; the next answer that carries session_spend
    says it). While another tool call on the session is in flight it answers busy and changes nothing; from its check
    to its end, a counted call that starts is refused (jobs.rebind_guard)."""
    with jobmode.rebind_guard(app, "connect_facility", facility) as other:
        if other is not None:
            if connect.would_rebind(app, facility, ssh_host, details, route):   # local, no await: never stale
                jobmode.hold_new_calls(app, "connect_facility", facility)
            return ConnectFacilityResult(phase="busy", reason=jobmode.CALL_IN_FLIGHT, facility=facility,
                                         notice=f"Nothing was changed: {jobmode.in_flight_words(other)}.")
        warmth.note_wake(app)
        res = await connect._connect_facility(app, facility, ssh_host, details, route=route,
                                              run_login=_login_runner(app))
        if getattr(res, "block", None) is not None:   # it states the facility's block terms to this agent: a yes
            app.yes_for.pop(agent.consent, None)   # held off for the last one: not asked again (round 2 of #380, F3)
        swarm_nodes.ensure_loop(app)
        if getattr(res, "phase", None) in ("needs_account", "provisioning"):   # bound, its login shape up or coming up
            jobmode.ensure_catch_up(app)   # every open job of this ledger here read once, in the background
        await stewards.close_ended(app, budget_s=STEWARD_CLOSE_S)
        stewards.ensure_rotation(app)   # an earlier process's records still open here: their credential kept fresh
        # the login node up on an endpoint hpc-bridge stood up over SSH: what of hpc-bridge's runs there (one read)
        if isinstance(res, ConnectFacilityResult) and res.phase not in _NO_FOOTPRINT_PHASES:
            return await _with_footprint(app, res)
        return res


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
    app = ctx.request_context.lifespan_context
    return await _heartbeat(ctx, _connect_facility(app, facility, ssh_host=ssh_host, details=details, route=route,
                                                   agent=resolve_agent(ctx)),
                            "connect_facility", state=lambda t: _block_words(app, "login", t))


def _block_work(app: AppCtx, *, then: str) -> tuple[str, str] | None:
    """What of ours holds the compute block, and what to do about it — or None when nothing does.

    Holding it: a task running behind a poll handle (including one whose call the client cancelled, and one whose
    block was released under it — a sent task runs on), or a run_shell / reset_session still inside its sync-wait
    (`rt.inflight`: no handle yet, but its command is on the block now). A task past its ceiling still holds it: it may
    only be queued behind a relaunching block. Except on a facility endpoint, where nothing could ever end a lost one:
    there a task presumed lost (`warmth._overdue`) does not hold it. Returns (`what`, `action`): what holds it, and the
    steps that end with "call {then}"."""
    rt = app.shapes.get(DEFAULT_SHAPE)
    mep = not _has_login_shape(app)
    now = time.monotonic()
    live = [(tid, h) for tid, h in _live_task_handles(app, DEFAULT_SHAPE) if not (mep and warmth._overdue(h, now))]
    # calls in their sync-wait: on the shape's runtime, or on one dropped under them (a teardown's release, a re-bind)
    # whose endpoint is still the bound one — after a teardown or a re-bind elsewhere that work is abandoned
    waiting = [r for r in ([rt] if rt is not None else []) if r.inflight] + warmth._released_waiting(app)
    inflight = sum(r.inflight for r in waiting)
    if not live and not inflight:
        return None
    block = "the block" if mep else "the compute block"
    # the latest any of it can still be running: a task is killed at its ceiling (counted from its start — it may queue
    # first); a call in its sync-wait has at most its full ceiling ahead of it
    left = max([h.ceiling_s - (now - h.submitted_at) for _, h in live]
               + [_task_ceiling_s(r.user_endpoint_config) for r in waiting])
    if left >= 1:
        bound = f"at most ~{int(left)}s more"
    else:
        bound = "past its ceiling with no result — queued behind another task or a relaunching block, or lost"
        if mep:
            lost_in = max(h.ceiling_s + warmth._LOST_TASK_GRACE_S - (now - h.submitted_at) for _, h in live)
            bound += f"; with none within ~{int(lost_in)}s it is presumed lost and no longer holds the block"
    held = []
    if live:
        held.append(f"task(s) {', '.join(tid for tid, _ in live)} are still running on {block}")
        cancelled = [tid for tid, h in live if h.client_cancelled]
        if cancelled:
            held[-1] += f" ({', '.join(cancelled)}: {_CLIENT_CANCELLED})"
    if inflight:
        held.append(f"a run_shell or reset_session call is still inside its sync-wait, its command on {block} now"
                    if inflight == 1 else
                    f"{inflight} run_shell / reset_session calls are still inside their sync-wait, their commands on "
                    f"{block} now")
    steps = []
    if inflight:
        steps.append(f"Let {'that call' if inflight == 1 else 'those calls'} return (within ~{int(SYNC_WAIT_S)}s "
                     f"{'it' if inflight == 1 else 'each'} hands back its result, or a task_id to poll_task)")
    if live:  # a tool name opens the sentence in lower case, as everywhere else
        steps.append("poll_task " + ("them" if len(live) > 1 else "it") + " to completion (results stay retrievable)")
    what = " and ".join(held)
    action = f"{' and '.join(steps)}, then call {then}."
    if mep:
        what += (". On a facility multi-user endpoint hpc-bridge has NO cancel channel — nothing here can end that "
                 "work: the block stays busy (billing) until it finishes" + (f", {bound}" if left >= 1 else
                                                                            f". It is {bound}"))
    else:
        what += f", {bound}" if left >= 1 else f"; it is {bound}"
        action += " To abandon that work and remove everything, teardown_endpoint."
    return what, action


def _lost_note(app: AppCtx, *, op: str) -> str:
    """On a facility endpoint: the tasks a stop or detach abandons because they are presumed lost (`warmth._overdue`),
    said plainly — their handles go with the shape, and one that was only queued may keep the facility relaunching."""
    lost = [tid for tid, h in _live_task_handles(app, DEFAULT_SHAPE) if warmth._overdue(h)]
    if not lost:
        return ""
    return (f"Task(s) {', '.join(lost)} had no result long past their ceiling and are presumed lost, so they did not "
            f"hold this {op}: they are abandoned (their results can no longer be retrieved here), and one that was "
            "only queued counts as a task of ours still queued there. ")


def _busy_block_refusal(app: AppCtx, eid: str, *, op: Literal["stop", "detach"] = "stop") -> EndpointStatus | None:
    """`stop_endpoint` (either kind) and a facility-MEP detach REFUSE while our work holds the compute block
    (`_block_work`). On an SSH endpoint releasing the block does not end that work — the endpoint relaunches a block for
    it (fake-cluster chaos `stop_while_running`, 2026-09-05); on a MEP nothing here can end it. Either way, dropping the
    shape would lose the result and leave the block billing behind a 'down'/'draining'. Callers hold app.lock, so a
    dispatch holding it (provisioning, its canary) has been counted before the look. None = nothing holds the block."""
    rt = app.shapes.get(DEFAULT_SHAPE)
    if (held := batch.in_flight_note(app)) is not None:
        return EndpointStatus(
            status="up", block_state="warm" if rt is not None else "cold", endpoint_id=eid,
            block_job_id=rt.block.job if rt is not None else None, spend_stopped=False,
            notice=(f"can't {op} yet: {held}. Releasing the block now would not end that work"
                    + ("" if not _has_login_shape(app) else " — the endpoint would relaunch a block to run it") + "."))
    work = _block_work(app, then="stop_endpoint" if op == "stop" else "teardown_endpoint")
    if work is None:
        return None
    what, action = work
    why = ("" if not _has_login_shape(app) else
           ". Releasing the block now would not end that work — the endpoint would relaunch a block to run it and "
           "spend would continue after a false 'down'")
    return EndpointStatus(  # "cold" when the shape holding the work was already released under it
        status="up", block_state="warm" if rt is not None else "cold", endpoint_id=eid,
        block_job_id=rt.block.job if rt is not None else None,
        spend_stopped=False,  # refused: the block runs on with our work on it
        notice=f"can't {op} yet: {what}{why}. {action}",
    )


async def _stop_mep(app: AppCtx, eid: str | None) -> EndpointStatus:
    """Stop on a facility-run multi-user endpoint: **draining-only, never 'down' — and NO cancel is issued**.

    We own neither the manager nor a login channel, and the Globus SDK offers no foreign-endpoint
    cancel (ComputeFuture.cancel is pre-run only; stop/delete_endpoint act on OUR registration). A block cancelling
    itself (a last task running `scancel $SLURM_JOB_ID`) was rejected (#178): the task stays outstanding until the
    manager notices the worker is gone, so parsl starts a replacement block, which then idles out its window — and it
    could kill a sibling session's block. So the honest thing (#24, #178) is: stop submitting, drop the shape so no
    further work lands on the block, and SAY what is left billing — the block's scheduler job (resolved in this
    locked step, before the shape goes: `warmth._leave_block`), the latest it can bill until, and the user's own
    command to end it now — remembering it (`app.left_blocks`) so a second stop, or a stop after a reconnect, still
    names it. `draining` here is TERMINAL: re-polling stop will never yield `down`. `eid` None: nothing is bound any
    more (a detach), but blocks it left may still bill.

    A steward in the block (hpc_bridge.stewards; vault Planned/Stewards.md §9, step 5) is the one cancel there is:
    with stewards on, once nothing of ours can still be queued on the block's user endpoint (`_facility_drained`: a
    queued task makes a replacement block, A4), `end()` goes to its current steward — off the lock, after the shape is
    dropped, within stewards.STOP_READ_S + STOP_END_S. An `end()` accepted is the block's own cancel (on Slurm a plain
    scancel kills at once, so its answer is the first-hand word): the answer names that block as cancelled by its
    steward, in place of the user's own command, and only that block. The answer stays `draining`, never `down` (§13
    Q4: what a steward says never closes anything). No steward, or no drain: the answer of today, word for word."""
    refs: list[str] = []
    async with app.lock:  # look and drop in ONE step: no dispatch can be counted in between
        lost, current = "", None
        batch.pause_all(app, "stop_endpoint was called: admission stops before anything is released")
        if eid is not None:
            if busy := _busy_block_refusal(app, eid):  # our work holds the block, and nothing here can end it
                return busy
            batch.retire_all(app, app.shapes.get(DEFAULT_SHAPE), "stop_endpoint left this block to drain")
            lost = _lost_note(app, op="stop")
            rt = app.shapes.get(DEFAULT_SHAPE)
            current = warmth._leave_block(app, DEFAULT_SHAPE, rt, how="stop") if rt is not None else None
            if app.stewards and rt is not None and _facility_drained(app, eid, current, lost):
                ref = stewards.facility_box(app, eid, rt.user_endpoint_config)
                refs += [ref] if ref is not None else []
            # marked before the lock goes: a confirmation while end() is out takes another key (another user
            # endpoint), so no check of it is ever answered by the block being ended (stewards.facility_reattach)
            stewards.mark_ending(app, refs)
            warmth._drop_compute_shape_locked(app)  # its spend stays in the session total (app.released_spend)
        out = _mep_stop_answer(app, eid, current, lost)
    if not refs:
        return out
    ended: dict[str, tuple[str, float]] = {}
    try:
        ended = await stewards.end_facility(app, refs, budget_s=stewards.STOP_READ_S + stewards.STOP_END_S)
    finally:
        stewards.ended_marks(app, refs, accepted=bool(ended))
    if not ended:
        return out
    async with app.lock:
        return _mep_stop_answer(app, eid, current, lost, ended=ended)


def _mep_stop_answer(app: AppCtx, eid: str | None, current: LeftBlock | None, lost: str, *,
                     ended: dict[str, tuple[str, float]] | None = None) -> EndpointStatus:
    """`_stop_mep`'s answer (`draining`, final): what is left billing, and — `ended` — the jobs a steward's `end()` was
    accepted for. Callers hold app.lock."""
    out = _left_blocks_status(app, eid, current, lost, op="stop", ended=ended)
    if (unknown_batch := batch.unknown_note(app)) is not None:  # a batch submit the service may have queued
        out.notice = f"{out.notice or ''} Also: {unknown_batch}.".strip()
    return out


def _facility_drained(app: AppCtx, eid: str, current: LeftBlock | None, lost: str) -> bool:
    """Nothing of ours can still be queued on the facility block this stop leaves, by what this process knows (our own
    work on it refused the stop before this): the block left is a block (not a check of ours still queued, not a submit
    that may have queued a job, #212), with no check of ours queued beside it, nor beside any block left earlier on the
    endpoint; no task presumed lost (`lost`: one may only be queued); no batch submit of unknown fate; and the block's
    lay-down task answered (stewards.lay_down_done). The drain a steward's `end()` waits for: a queued task makes a
    replacement block within a minute (A4). Callers hold app.lock."""
    if current is None or current.kind != "block" or current.check_queued or current.held or lost:
        return False
    if batch.unknown_note(app) is not None:
        return False
    if any(b.kind != "block" or b.check_queued or b.held for b in warmth._prune_left(app) if b.endpoint_id == eid):
        return False
    return stewards.lay_down_done(app, eid, current.job)


def _left_blocks_here(app: AppCtx, eid: str | None, current: LeftBlock | None) -> list[LeftBlock]:
    """The blocks a facility stop or detach reports: this call's own first, then the ones earlier stops, detaches,
    reconnects and switches left on the same endpoint (every one, with nothing bound), newest first — those that can
    still be running (`warmth._prune_left`)."""
    rest = [b for b in reversed(warmth._prune_left(app)) if b is not current and (eid is None or b.endpoint_id == eid)]
    return ([current] if current is not None else []) + rest


def _left_blocks_status(app: AppCtx, eid: str | None, current: LeftBlock | None, lost: str, *,
                        op: Literal["stop", "detach"],
                        ended: dict[str, tuple[str, float]] | None = None) -> EndpointStatus:
    """The answer of a facility-endpoint stop (`draining`, final) or detach (`down` — for OUR state only): no cancel was
    issued by hpc-bridge, and the notice and fields say what is left billing (#178) — `ended`: the jobs a steward's
    `end()` was accepted for, named so. Callers hold app.lock."""
    now = time.monotonic()
    blocks = _left_blocks_here(app, eid, current)
    return EndpointStatus(
        status="draining" if op == "stop" else "down",
        block_state=_left_block_state(blocks, now),  # its presumed state: never 'cold' while it may run
        endpoint_id=eid,
        block_job_id=_left_job(blocks, now),
        spend_stopped=_left_spend_stopped(blocks, now),
        notice=_no_cancel_notice(app, blocks, now, current=current, lost=lost, op=op, ended=ended),
    )


# The login-shape session the scheduler ops (block release, pilot probe, allocation listing) run in — never one of the
# agent's: an agent command still running in its own session must not make the stop's scancel "busy", and an internal
# op that outlives its sync-wait must not occupy the agent's session. The prefix is reserved: an agent call may not
# use it (`_reserved_session_outcome`), or its command could make the scheduler ops wait.
_RESERVED_SESSION_PREFIX = "_hpc-bridge"


# ---- swarm phase 2: per-agent state (hpc_bridge.agents) and the swarm's roles (hpc_bridge.swarm) --------------------

def _agent_session(agent: Agent, session_id: str) -> str:
    """The session a call runs in: the agent's own (the implicit agent's is the session_id as given). A reserved id is
    left as it is, for _run_shell to refuse."""
    return session_id if session_id.startswith(_RESERVED_SESSION_PREFIX) else agent.session(session_id)


def _agent_not_covered(app: AppCtx, shape: str, agent: Agent) -> ShapeRuntime | None:
    """The billed block whose spend yes does not cover `agent`'s call — given outside its conversation — else None (no
    block, a free shape, no yes at all: those answer as before). A yes covers every agent of the conversations it was
    given in (`ShapeRuntime.confirmed_by`, `agents.yes_covers`); none recorded, the implicit agent."""
    rt = app.shapes.get(shape)
    if rt is None or not _billable(rt) or not rt.spend_confirmed:
        return None
    return None if yes_covers(rt.confirmed_by, agent.consent) else rt


_FOREIGN_SESSION = ("That session_id is another agent's own session (ag-…): a call that names no agent cannot reach "
                    "it. Use another session_id. Nothing was run.")


def _foreign_session_outcome(app: AppCtx, shape: str) -> ShellOutcome:
    return ShellOutcome(phase="failed", block_state=_block_word(app, shape), notice=_FOREIGN_SESSION)


_ANOTHER_AGENTS_YES = ("This block's yes was given before this conversation began, or outside it, so it does not cover "
                       "this call. Nothing was started or run for this call: ask your user, then call "
                       "ensure_endpoint_up with confirm_spend=True. ")


def _block_word(app: AppCtx, shape: str) -> Literal["warm", "cold"]:
    rt = app.shapes.get(shape)
    return "warm" if rt is not None and rt.block.warm_confirmed_at is not None else "cold"


def _refused_shell(app: AppCtx, shape: str, why: str, reason: str = "swarm_worker") -> ShellOutcome:
    return ShellOutcome(phase="refused", reason=reason, block_state=_block_word(app, shape), notice=why)


def _refused_endpoint(app: AppCtx, why: str, reason: str = "swarm_worker") -> EndpointStatus:
    return EndpointStatus(status="refused", reason=reason, block_state=_block_word(app, DEFAULT_SHAPE),
                          endpoint_id=app.state.endpoint_id, notice=why)


async def _swarm_refusal(app: AppCtx, agent: Agent) -> tuple[str, str] | None:
    """Whether a spend path is refused while a swarm is open (swarm_worker | swarm_open). A swarm's owed end is the
    loop's (swarm_sched.run_stops), never this call's to wait on. A billed path asks this at its door, before any spend
    question: it is refused at once, never asked first and refused at the yes (the Aurora pilot, 2026-12-08)."""
    return swarm.spend_refusal(app, agent)


async def _swarm_door(app: AppCtx, agent: Agent, command: str, shape: str,
                      confirm_spend: bool = False) -> tuple[str, str] | None:
    """A shell call's door while a swarm is open (run_shell with no node; login_shell, as the login shape): its billed
    paths are refused at once, before any spend question — the block's shape, a yes (confirm_spend), and a scheduler
    job the command submits by hand, read as the swarm's node guard reads it (`swarm_nodes.hand_submit`: the bodies of
    the functions it defines too), the refusal naming it (`swarm.submit_refusal`). A command that reading fails on, or
    cannot finish (nested too deep to read), is refused too, saying it could not be read and what to do: the door
    fails closed (review round 2). (reason, notice), or None: no swarm open for this agent — a hand submit then keeps
    #176's advisory —, or a free login-shape command."""
    got = await _swarm_refusal(app, agent)
    if got is None or shape == DEFAULT_SHAPE:
        return got
    try:
        sub = await swarm_nodes.hand_submit(command, inside_job=shape != "login")
    except swarm_nodes.CommandUnread as exc:
        return swarm.submit_refusal(app, agent, None, unread=str(exc), advice=exc.advice) or got
    if sub is not None:
        return swarm.submit_refusal(app, agent, sub) or got
    return got if confirm_spend else None


def _another_agents_yes_status(app: AppCtx, rt: ShapeRuntime) -> EndpointStatus:
    terms = block_terms(app, rt)
    uec = rt.user_endpoint_config
    return EndpointStatus(status="needs_confirmation", block_state=_block_word(app, DEFAULT_SHAPE),
                          endpoint_id=app.state.endpoint_id,
                          partition=uec.get("partition"), account=uec.get("account"), block=terms,
                          notice=_terms_line(app, terms) + _ANOTHER_AGENTS_YES)


def _another_agents_yes_outcome(app: AppCtx, shape: str, rt: ShapeRuntime, agent: Agent) -> ShellOutcome:
    """A command on a block whose yes does not cover the caller (another conversation's): a worker of an open swarm
    is refused by role; any other caller is asked for its own yes. Nothing is sent."""
    if (why := swarm.worker_refusal(app, agent)) is not None:
        return _refused_shell(app, shape, why)
    out = _needs_confirmation_outcome(app, rt)
    out.notice = _ANOTHER_AGENTS_YES + (out.notice or "")
    return out
_INTERNAL_SESSION = f"{_RESERVED_SESSION_PREFIX}-internal"


def _login_runner(app: AppCtx):
    """The free login-shape channel the scheduler ops ride, INJECTED into scheduler_ops so it needn't
    import server. Resolves `_run_shell` at call time from this module's namespace, so a test that
    patches `server._run_shell` still reaches every scheduler op. Runs in `_INTERNAL_SESSION`, and is not
    an agent call: cancelled, its command is not tracked."""
    async def run(cmd: str) -> ShellOutcome:
        return await _run_shell(app, cmd, session_id=_INTERNAL_SESSION, shape="login")
    return run


class _Read(NamedTuple):
    """An internal read (`_login_reader`): the endpoint it was made for, whether it waits for none of the login
    worker's work (`idle_only`: no work out there at all), and whether it goes out only while a login worker is free
    (`spare`: fewer of the login shape's commands out than its workers, shapes.LOGIN_WORKERS)."""

    on: str | None
    idle_only: bool
    spare: bool = False


def _login_reader(app: AppCtx, on: str | None = None, *, idle_only: bool = True):
    """The login-shape channel for a read that must never provision (queues' estimates): bound to endpoint `on`
    (default: the one bound NOW), its command goes out only while that same endpoint is still bound and its login
    shape is up — and, with `idle_only`, while its one worker runs nothing else (a read would wait behind it) — else it
    comes back `failed`
    with nothing sent. Never a warm-up, a canary, a repair or a bootstrap: no SSH, and no other facility's login node
    after a re-bind (`_not_up_for_read`, under app.lock in the dispatch's own locked step). The other internal reads
    (earlier.refresh, the pilot probe) could take it in place of `_login_runner` in one line (idle_only=False to keep
    queuing behind the worker)."""
    read = _Read(on if on is not None else app.state.endpoint_id, idle_only)

    async def run(cmd: str) -> ShellOutcome:
        return await _run_shell(app, cmd, session_id=_INTERNAL_SESSION, shape="login", read=read)
    return run


def _not_up_for_read(app: AppCtx, shape: str, read: _Read) -> str | None:
    """Why an internal read (`_login_reader`) cannot go out now, or None. Callers hold app.lock."""
    rt = app.shapes.get(shape)
    if read.on is None or app.state.endpoint_id != read.on:
        return "not read: the endpoint it was asked of is no longer bound"
    if rt is None or rt.runner is None or rt.runner_stale or rt.block.warm_confirmed_at is None:
        return "not read: the login shape is not up, and a read never brings it up"
    if read.idle_only and (rt.inflight > 0 or _live_task_handles(app, shape)):
        return "not read: the login worker is busy"
    if read.spare and rt.inflight + len(_live_task_handles(app, shape)) >= LOGIN_WORKERS:
        return "not read: every login worker is busy"
    return None


def _login_idle(app: AppCtx) -> bool:
    """The bound endpoint's login shape is up and its one worker runs nothing (`_not_up_for_read`'s idle read): a look,
    without app.lock — what a catch-up on connect waits for before its read (jobs.catch_up); the dispatch checks the
    endpoint again under the lock."""
    return _not_up_for_read(app, "login", _Read(app.state.endpoint_id, True)) is None


# A stop's ONE budget, under the 300 s a client gives a tool call (review r3; the branch's review rounds 2 and 3). Its
# steps run in order — the ask's reads, the swarms and campaigns it ends or keeps, our Jobs-mode jobs, the block
# release, the read after it — each within the budget, and each later step keeps a share no earlier one can take
# (`_stop_by`). Round 2: the ask's reads had run outside it. Round 3: a slow campaign abort had used the time the
# Jobs-mode step read and cancelled in, so the job's scancel was never sent, and the swarms' and campaigns' ends had
# no bound at all. Round 4: the handoff's own release, last, had no share; and a stop with nothing bound counted its
# budget from before its setup (STOP_COLD_SETUP_S). What a step did not reach in time is named as not ended, with how
# to end it (never `down`).
STOP_BUDGET_S = 280.0
STOP_PRE_S = 60.0             # the ask's reads, from the stop's start
STOP_JOBS_S = 60.0            # the Jobs-mode step, from its own start: its reads, an adoption, the cancel…
STOP_JOBS_SHARE_S = 40.0      # …of which it keeps at least this, whatever the swarms and campaigns took before it
STOP_RELEASE_SHARE_S = 60.0   # the block release keeps at least this (and takes at most config.STOP_CALL_BUDGET_S)
STOP_AFTER_SHARE_S = 20.0     # the read after the release keeps at least this…
STOP_AFTER_S = 40.0           # …and takes at most this
STOP_HANDOFF_SHARE_S = 20.0   # a handoff's own release (handoffs="cancel"), last, keeps at least this
# A stop with nothing bound: the session's lock, then every recorded endpoint's setup (its facility, its login, a read
# of another machine's records) side by side, at most this from its start — its budget starts after it
# (earlier.stop_cold), so the call ends within this plus STOP_BUDGET_S, under the client's 300 s
STOP_COLD_SETUP_S = 15.0
_STOP_STEPS = ("ends", "jobs", "release", "after", "handoff")   # after the ask, in order


def _stop_by(t0: float, step: str) -> float:
    """When `step` of the stop that started at `t0` must be done: the end of its one budget, less the shares that the
    steps after it keep (`_STOP_STEPS`)."""
    shares = {"jobs": STOP_JOBS_SHARE_S, "release": STOP_RELEASE_SHARE_S, "after": STOP_AFTER_SHARE_S,
              "handoff": STOP_HANDOFF_SHARE_S}
    return t0 + STOP_BUDGET_S - sum(shares[s] for s in _STOP_STEPS[_STOP_STEPS.index(step) + 1:])


def _swarm_question(app: AppCtx, rows: list[dict], op: str, agent: Agent) -> EndpointStatus:
    """A stop or teardown while a swarm's job can bill: it asks and changes nothing (swarm phase 3, D15), naming each
    swarm's facility, and a swarm that is not the caller's (`swarm_sched.callers`) as another session's."""
    named = ", ".join(f"{r['id']} (job {(_swarm_native(app, r) or 'being submitted')} on {r.get('facility')}"
                      + ("" if swarm_sched.callers(agent, r) else
                         f"; another hpc-bridge session's, coordinator {swarm_sched._coordinator(r) or '?'}") + ")"
                      for r in rows)
    keep = ("keeps it running to its deadline (draining, never down)" if op == "stop" else
            "tears the endpoint down and leaves the swarm's job running with no lifecycle channel from here: only its "
            "counterparts' end() and their dead-man switch end it, at the latest its walltime")
    mine = [r["id"] for r in rows if agent.name and swarm_sched._coordinator(r) == agent.name]   # cancel_swarm's gate
    st = EndpointStatus(status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
                        swarms=[swarm_sched.info_of(r) for r in rows], notice=(
        f"{op}_endpoint needs the user's choice first: a swarm's job can still bill — {named}. Ask the user, then call "
        f"{op}_endpoint(swarms=\"cancel\") to end it (qdel of its job; down only once the scheduler lists it no more) "
        f"or {op}_endpoint(swarms=\"keep\"), which {keep}. "
        + "".join(f"As its coordinator you can also end {s} alone: cancel(\"{s}\"). " for s in mine)
        + "Nothing was changed."))
    st._asks = ("swarms",)
    return st


def _swarm_native(app: AppCtx, row: dict) -> str | None:
    led = batch.ledger_of(app)
    j = led.job(row["job_id"]) if row.get("job_id") and row["job_id"] != "submitting" else None
    return str(j["native_id"]) if j and j.get("native_id") else None


async def _swarms_for_stop(app: AppCtx, swarms: str | None, op: str, agent: Agent, *, rows: list[dict] | None = None,
                           deadline: float | None = None, act: _Act | None = None
                           ) -> tuple[EndpointStatus | None, list[dict], list[dict], list[dict]]:
    """(the question to answer, or None; the swarms kept; the swarms cancelled; the swarms it did not reach) for a stop
    or teardown: the swarms on the endpoint it stops and the caller's own (`swarm_sched.for_stop`), never another
    session's elsewhere — or `rows`, the cold stop's (`_cold_swarms`). `deadline`: a stop's for its swarms (`_stop_by`:
    one whose end is not done by then is not reached — the branch's review round 3: the ends had no bound), or a
    teardown's one deadline for what it does before its claim (its read until each job is gone stops there: the answer
    says what is still listed, `_after_swarms`). `act`: a teardown's, which ends no further swarm once the session was
    re-bound — those are not reached, and its refusal names them (`_teardown_rebound`; review round 3)."""
    rows = swarm_sched.for_stop(app, agent) if rows is None else rows
    if not rows:
        return None, [], [], []
    if swarms not in ("cancel", "keep"):
        return _swarm_question(app, rows, op, agent), [], [], []
    if swarms == "keep":
        return None, rows, [], []
    ended: list[dict] = []
    short: list[dict] = []
    why = f"{op}_endpoint(swarms=\"cancel\")"
    for r in rows:   # a teardown reads until each job is gone (bounded): once deleted, its endpoint reads nothing
        if act is not None and act.moved(app):
            short.append(r)   # re-bound meanwhile: the teardown does nothing more (`_teardown_rebound`)
            continue
        if op == "teardown":
            ended.append(r)
            room = None if deadline is None else max(0.5, deadline - time.monotonic())
            try:
                await asyncio.wait_for(swarm_sched.until_gone(app, r["id"], why), room)
            except TimeoutError:
                pass   # still listed: said so (`_after_swarms`)
            continue
        room = None if deadline is None else deadline - time.monotonic()
        try:
            if room is not None and room <= 0.5:
                raise TimeoutError
            await asyncio.wait_for(swarm_sched.end_job(app, r["id"], why), room)
        except TimeoutError:
            short.append(r)   # not ended in the stop's time: named so (`_after_swarms`)
            continue
        ended.append(r)
    return None, [], ended, short


def _short_swarms(rows: list[dict], agent: Agent, why: str) -> str:
    """The words for swarms a stop or teardown did not end (`why`), each with how it ends."""
    ends = [f'cancel("{r["id"]}")' for r in rows if agent.name and swarm_sched._coordinator(r) == agent.name]
    return (f"Not ended: swarm(s) {', '.join(r['id'] for r in rows)} — {why}; each can still bill: "
            + (f"{' or '.join(ends)} (as its coordinator) or " if ends else "")
            + 'stop_endpoint(swarms="cancel") ends it.')


def _qdel_owed(row: dict, native: str) -> str:
    """The words for a swarm a stop or teardown asked to end whose qdel the scheduler did not take — it failed, or no
    answer of it came back (`swarm_sched.after_end` left it owed; PR #414's review round 1: the answer had said
    "ended"): in the scheduler's own words where this process's last try had them (`swarm_sched.QDEL_SAID`)."""
    q = f"`{'qdel' if swarm_sched._terms(row).scheduler == 'pbs' else 'scancel'} {native}`"
    said = swarm_sched.QDEL_SAID.get(row["id"]) or (f"{q} was not taken by the scheduler (it failed, or no answer of "
                                                   "it came back)")
    return (f"Not ended: swarm {row['id']} — {said}, so its job can still bill. hpc-bridge sends it on its next look "
            f"while its endpoint can be reached; else run {q} on the facility. ")


def _submit_undecided(row: dict) -> str:
    """The words for a swarm a stop or teardown asked to end whose submit is not decided yet (`job_id` "submitting":
    no job id has come back from its qsub — its task still on its way, held by Globus Compute's rate limit, or its
    answer lost): no qdel can go without its job's id; the loop reads its qsub's answer when it comes
    (`swarm_sched.settle_claim`), or finds a job of its name (`sweep`), and ends it by its id (PR #414's review round
    2: it had said a qdel "was not taken" when none was sent; round 3: never "its answer was lost" of a task on its
    way). In the scheduler's own commands: sbatch and scancel on Slurm (round 4, W1)."""
    name = f"hpcb-{row['id']}"
    pbs = swarm_sched._terms(row).scheduler == "pbs"
    look = f"`qselect -N {name}`" if pbs else f"`squeue -h -n {name} -o %i`"
    sub, kill = ("qsub", "qdel") if pbs else ("sbatch", "scancel")
    return (f"Not ended: swarm {row['id']} — its submit is not decided yet (no job id has come back from its {sub}: "
            f"still on its way, or lost), so a job of it may be queued or running, billing; no {kill} can be sent "
            f"without its id. hpc-bridge reads its {sub}'s answer, or looks for a job named `{name}`, on each look and "
            f"ends it by its id while its endpoint can be reached; else look that name up on the facility ({look}) and "
            f"`{kill}` what it lists. ")


def _after_swarms(app: AppCtx, st: EndpointStatus, kept: list[dict], cancelled: list[dict],
                  short: list[dict] | None = None, agent: Agent = IMPLICIT) -> EndpointStatus:
    led = batch.ledger_of(app)

    def named(rows: list[dict]) -> list:   # these swarms, and any the answer already names (a refusal's not reached)
        ids = {r["id"] for r in rows}
        return [swarm_sched.info_of(r) for r in rows] + [s for s in st.swarms if s.swarm_id not in ids]

    if kept:
        st.swarms = named(kept)
        if st.status == "down":
            st.status, st.spend_stopped = "draining", None
        st.notice = (f"Kept running, as asked: swarm(s) {', '.join(r['id'] for r in kept)} — its job bills on to its "
                     "deadline; end it with cancel(\"swm-…\"). " + (st.notice or ""))
    if cancelled:
        rows = [led.swarm(r["id"]) or r for r in cancelled]
        st.swarms = named(rows)
        # never "ended": a submit still undecided (no job id to qdel), or a qdel the scheduler did not take (it
        # failed, or no answer of it came back: still owed)
        not_ended: dict[str, str] = {}
        for r in (r for r in rows if r["state"] != "closed"):
            nid = _swarm_native(app, r)
            if nid is None:
                not_ended[r["id"]] = _submit_undecided(r)
            elif r.get("stop") == "qdel_due":
                not_ended[r["id"]] = _qdel_owed(r, nid)
        sent = [r for r in rows if r["id"] not in not_ended]
        left = [r["id"] for r in sent if r["state"] != "closed"]   # listed after the qdel, or its listing unread
        if (not_ended or left) and st.status == "down":
            st.status, st.spend_stopped = "draining", None
        said = ((f"Swarm(s) {', '.join(r['id'] for r in sent)} ended (qdel of the job)"
                 + (f"; still listed, or not read yet: {', '.join(left)} — call again to confirm. " if left else ". "))
                if sent else "")
        st.notice = said + "".join(not_ended.values()) + (st.notice or "")
    if short:   # not reached in the stop's time: named, never down (the branch's review round 3)
        rows = [led.swarm(r["id"]) or r for r in short]
        st.swarms = named(rows)
        if st.status == "down":
            st.status = "draining"
        st.spend_stopped = False
        st.notice = (_short_swarms(rows, agent, "the stop's time ran out before its end was done") + " "
                     + (st.notice or ""))
    return st


def _after_waiting(st: EndpointStatus, rows: list[dict], agent: Agent, op: str) -> EndpointStatus:
    """The stop's or teardown's answer with the swarms it closed that had no job yet (`swarm_sched.close_waiting`):
    named first — the caller's own as its own — and listed in `swarms`. Nothing of them billed, so the status stands."""
    if not rows:
        return st
    ids = {r["id"] for r in rows}
    st.swarms = [swarm_sched.info_of(r) for r in rows] + [s for s in (st.swarms or []) if s.swarm_id not in ids]
    st.notice = f"{swarm_sched.closed_waiting_words(rows, agent, op)} {st.notice or ''}".strip()
    return st


# The kinds of billing work a stop and a teardown ask about, in the tools' argument order, and what each answer can be:
# THE one list of them (every reader of a kind goes through `_stop_question`). A teardown ends a handoff's pool and a
# campaign's with the endpoint, so it takes only "cancel" for those (it asks again on anything else; stop_endpoint is
# what keeps them); our Jobs-mode jobs outlive the endpoint, so it asks jobs= as the stop does (the user's choice of
# 2026-12-06, option b): "cancel" ends them before the endpoint goes, "keep" leaves them billing
_TAKES: dict[str, dict[str, tuple[str, ...]]] = {
    "stop": {"jobs": ("cancel", "keep"), "handoffs": ("cancel", "keep"), "campaigns": ("cancel", "keep"),
             "swarms": ("cancel", "keep")},
    "teardown": {"jobs": ("cancel", "keep"), "handoffs": ("cancel",), "campaigns": ("cancel",),
                 "swarms": ("cancel", "keep")},
}
_KIND_WORDS = {"jobs": "Jobs-mode jobs", "handoffs": "a handoff", "campaigns": "campaigns", "swarms": "swarms"}
_ANSWERS = ("cancel", "keep")   # every answer either call is given; one a call cannot take is asked again (`_TAKES`)


def _bad_answer(app: AppCtx, op: str, given: dict[str, str | None]) -> EndpointStatus | None:
    """An answer that is neither "cancel" nor "keep", refused by name before anything is read or changed."""
    for kind in _TAKES[op]:
        if (answer := given.get(kind)) not in (None, *_ANSWERS):
            return EndpointStatus(status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
                                  notice=f"{kind} must be \"cancel\" or \"keep\", not {answer!r}. Nothing was done.")
    return None


_ONE_CALL = re.compile(r"\b(stop|teardown)_endpoint\(((?:jobs|handoffs|campaigns|swarms)=(?:\"[a-z]+\"|…))\)")


def _answers_only(words: str, op: str) -> str:
    """A merged question's words with each kind's own call of `op` (`stop_endpoint(jobs="cancel")`) as its answer alone
    (`jobs="cancel"`), so the one call they name is the whole call: an agent that sent the first call named went round
    forever, its other answers dropped (the branch's review round 1). The other tool's call (a teardown's "to keep
    them, stop_endpoint(campaigns=\"keep\")") stays as it is."""
    words = _ONE_CALL.sub(lambda m: m.group(2) if m.group(1) == op else m.group(0), words)
    return re.sub(r"\bthen call (?=(?:jobs|handoffs|campaigns|swarms)=)", "then answer ", words)


def _whole_call(st: EndpointStatus, op: str, given: dict[str, str | None]) -> EndpointStatus:
    """A question that comes back once some answers were given, or that asks about more than one kind, ends naming the
    whole call, in the tool's argument order: every answer given that this call takes, filled in, and each it asks for,
    with the values this call can take (`_TAKES`). Answers are not kept between calls, and each kind's question names
    only its own argument: an agent that sends just that one is asked the others again, round and round (the 2026-12
    modelling review's verify, VP); one that sends an answer the call cannot take is asked it again (review round 1).
    One that asks about several kinds says so first: nothing is changed until every answer is in. Within it, each
    kind's own call is its answer alone (`_answers_only`): the whole call is the one call named."""
    takes = _TAKES[op]
    asks = [k for k in st._asks if given.get(k) not in takes.get(k, ())]
    have = {k: v for k, v in given.items() if v in takes.get(k, ()) and k not in asks}
    if st.status != "needs_confirmation" or not asks:
        return st
    if not (have or len(asks) > 1 or any(given.get(k) is not None for k in asks)):
        return st   # the question as it is names the one answer it needs
    args = [f'{k}="{have[k]}"' if k in have else f"{k}=…" if len(takes[k]) > 1 else f'{k}="{takes[k][0]}"'
            for k in takes if k in have or k in asks]
    each = ', each … "cancel" or "keep"' if any(len(takes[k]) > 1 for k in asks) else ""
    only = [k for k in asks if len(takes[k]) == 1]
    why = (f" A teardown takes only \"cancel\" for {' and '.join(only)}: it ends them with the endpoint (to keep them, "
           "stop_endpoint instead)." if only else "")
    kinds = [_KIND_WORDS[k] for k in takes if k in asks]
    lead = (f"This {op} asks about {', '.join(kinds[:-1])} and {kinds[-1]} at once, and nothing is changed until every "
            "answer is in. " if len(kinds) > 1 else "")
    st.notice = (f"{lead}{_answers_only(st.notice or '', op)} Answers are not kept between calls: once the user has "
                 f"chosen, send every answer in one call — {op}_endpoint({', '.join(args)}){each}.{why}").strip()
    return st


async def _stop_question(app: AppCtx, op: Literal["stop", "teardown"], given: dict[str, str | None],
                         agent: Agent = IMPLICIT, *, swarms: list[dict] | None = None,
                         deadline: float | None = None) -> EndpointStatus | None:
    """The ONE read-only ask a stop or a teardown makes before it changes anything (the stop-path redesign of
    2026-12-06; the modelling review's M4, as its skeptic corrected it): every kind of our billing work still live whose
    answer this call does not carry (`given`; an answer `op` cannot take counts as none: `_TAKES`), each in its own
    question's words — the swarms (`swarm_sched.for_stop`: the bound endpoint's and the caller's own; `swarms`: the
    cold stop's, which settles them itself), an unexpired handoff and a campaign of an endpoint hpc-bridge stood up,
    our Jobs-mode jobs (`_jobs_question`) — as ONE question (`earlier.questions`; `_whole_call` ends it with the one
    call that carries every answer). None: nothing asks, and the stop acts on what it was given. A stop had asked one
    kind per call and acted between its questions: a campaign aborted, then the jobs question saying "Nothing was
    changed" (finding D7). The kinds' questions are merged in the tool's argument order (`_TAKES`). `deadline`: the
    stop's, which its reads take from (`STOP_PRE_S`)."""
    takes = _TAKES[op]
    open_ = {k for k in takes if given.get(k) not in takes[k]}
    qs: dict[str, EndpointStatus] = {}
    rows = swarm_sched.for_stop(app, agent) if swarms is None else swarms
    if "swarms" in open_ and rows:
        qs["swarms"] = _swarm_question(app, rows, op, agent)
    ssh = _has_login_shape(app) and app.state.endpoint_id is not None
    if ssh and "handoffs" in open_ and (items := handoff.live(app)):
        qs["handoffs"] = handoff.question(app, items, op=op)
    if ssh and "campaigns" in open_ and (camps := poolmode.live(app)):
        qs["campaigns"] = poolmode.stop_question(app, camps, op=op)
    if "jobs" in open_ and (q := await _jobs_question(app, op, deadline=deadline)) is not None:
        qs["jobs"] = q
    return earlier.questions([qs[k] for k in takes if k in qs]) if qs else None


async def _jobs_question(app: AppCtx, op: Literal["stop", "teardown"], *,
                         deadline: float | None = None) -> EndpointStatus | None:
    """The ask's Jobs-mode part, read only (nothing adopted, nothing closed): our jobs that can still bill and the hand
    submits not yet accounted for — a stop's read fresh (one meter read: the question says what each can still bill), a
    teardown's the ledger's view, which awaits nothing before the teardown claims its endpoint (a read before the claim
    was a window a parallel connect_facility could retarget it in: #287's review round 1). A teardown asks only what it
    can end: this facility's jobs, or an approved hand submit still open, while a cancel from here reaches their
    scheduler (`jobs.cancellable`) — another facility's, or any on a facility endpoint, it names and leaves billing
    (`jobs.after_teardown`), with no choice to offer (the branch's review round 1). None: none can bill, there is no
    ledger (a single agent's stop never makes one), or the read failed — asked nothing then, and the stop's own read
    decides: `down` only when it reads nothing of ours billing; what it does read is kept and named, never ended
    unasked (`jobs.after_stop`'s `late`; `jobs.unconfirmed` and `jobs.ledger_unreadable` when it cannot read either).
    A stop, too, offers a choice only for what a cancel from here reaches (the branch's review round 2: it offered
    jobs="cancel" for another facility's job, or any on a facility endpoint, and its answer looped on "again until
    down"): the rest is named in the question and after the stop, with how each ends. Its reads take from the stop's
    one `deadline`."""
    if batch.ledger_if_any(app) is None:
        return None

    def room(cap: float) -> float:
        return cap if deadline is None else max(0.5, min(cap, deadline - time.monotonic()))

    hands: list = []
    try:
        if op == "teardown":
            live = await jobmode.billing_jobs(app, reconcile=False, fresh=False)
            n = jobmode.open_hands(app) if jobmode.reachable(app) else 0
            if jobmode.cancellable(app, live) or n:
                return jobmode.stop_question(app, live, op=op, open_hands=n)
            return None
        hands = await asyncio.wait_for(jobmode.hand_results(app, budget_s=min(20.0, room(20.0)), adopt=False),
                                       room(25.0))
        live = await asyncio.wait_for(jobmode.billing_jobs(app, reconcile=False), room(40.0))
    except Exception as exc:  # noqa: BLE001 - asked nothing: the stop's own read answers it
        print(f"hpc-bridge: the {op}'s ask could not read the Jobs-mode ledger ({type(exc).__name__}: {exc})",
              file=sys.stderr)
        return None
    if jobmode.cancellable(app, live) or any(res.pending or res.running for _h, res in hands):
        return jobmode.stop_question(app, live, hands, op=op)
    return None


@_fills_spend
@jobmode.counts_call("stop_endpoint", lambda exc, app, *_a, **_kw: _in_flight_status(app, exc, "Nothing was stopped"))
async def _stop_endpoint(app: AppCtx, jobs: str | None = None, handoffs: str | None = None,
                         campaigns: str | None = None, swarms: str | None = None,
                         agent: Agent = IMPLICIT) -> EndpointStatus:
    """stop_endpoint (`_stop_once`); a question it comes back with names the whole call (`_whole_call`). A step that
    reached Globus with no login stored (one that left during the stop) is answered as the stop's own check is. The
    whole call is counted in flight for the re-bind guard (jobs.counts_call): busy, nothing done, while a
    connect_facility or a teardown is under way or waiting."""
    try:
        st = await _stop_once(app, jobs, handoffs, campaigns, swarms, agent=agent)
    except LoginNeededError:
        return await _stop_without_login(app, app.state.endpoint_id)
    await stewards.close_ended(app, budget_s=STEWARD_CLOSE_S)   # what the stop ended: its stewards' mailboxes
    return _whole_call(st, "stop", {"jobs": jobs, "handoffs": handoffs, "campaigns": campaigns, "swarms": swarms})


def _standing_block(app: AppCtx, shape: str) -> Literal["warm", "cold", "provisioning"]:
    """The shape's block as this process last knew it, with nothing asked: `warm` once a worker answered on it (or its
    job was seen), `provisioning` while a confirmed one has not answered yet, else `cold`. For an answer that could not
    look (no Globus login stored): never `cold` for a block that may bill."""
    rt = app.shapes.get(shape)
    if rt is None:
        return "cold"
    if rt.block.warm_confirmed_at is not None or rt.block.since is not None or _presumed_up(rt):
        return "warm"
    return "provisioning" if rt.spend_confirmed and _billable(rt) else "cold"


def _presumed_up(rt: ShapeRuntime) -> bool:
    """The idle presumption took the shape's block for released, but it may still be up until its latest end
    (`Presumed.until`): a block that may still bill (review round 3 of the login gate)."""
    return rt.presumed.until is not None and rt.presumed.until > time.monotonic()


def _standing_job(rt: ShapeRuntime | None) -> str | None:
    """The scheduler job of the block that may still bill: the confirmed block's, else the one the idle presumption
    took for released while it may still be up."""
    if rt is None:
        return None
    return rt.block.job or (rt.presumed.job if _presumed_up(rt) else None)


async def _stop_without_login(app: AppCtx, eid: str | None) -> EndpointStatus:
    """A stop of an endpoint whose blocks it releases over Globus Compute (the login shape's scheduler commands: an SSH
    endpoint, local dev), with no Globus login stored. What needs no Globus is done as ever — admission stops first,
    under the lock (batch phase 1, design §5), our own work on the block still refuses the stop, the batches' block
    config is retired — and the answer says what could not be done, in structure: `draining`, with the block as this
    process last knew it and its job, never `cold` while it may bill (review rounds 1 and 2 of the login gate,
    2026-12-09: a local-dev stop raised the Client builder's LoginNeededError out of the tool; then a stop returned
    before pausing).
    A facility endpoint's stop needs none of this: it is local (`_stop_mep`), and runs as ever."""
    async with app.lock:
        batch.pause_all(app, "stop_endpoint was called: admission stops before anything is released")
        if eid is not None and (busy := _busy_block_refusal(app, eid)):
            return busy
        rt = app.shapes.get(DEFAULT_SHAPE)
        batch.retire_all(app, rt, "stop_endpoint was called; the block's release waits for a Globus login")
        state = _standing_block(app, DEFAULT_SHAPE)
        job = _standing_job(rt)
    where = f"endpoint {eid}" if eid else "this endpoint"
    held = (f"its block{f' (scheduler job {job})' if job else ''} may still be up and billing" if state != "cold"
            else "a block of it may still be up")
    st = _draining(app, eid or "", (
        "The stop could not release anything: no Globus login is stored on this machine (first use, or a stored one "
        "missing a scope an endpoint needs), and the release of this endpoint's blocks runs over Globus Compute. "
        f"Admission is stopped (batches paused), but nothing on {where} was released or cancelled: {held}. Call "
        "authenticate() and give the user its link; once they have logged in, call stop_endpoint again."))
    st.block_state, st.block_job_id = state, job
    st.spend_stopped = False if state != "cold" else None
    return st


async def _stop_once(app: AppCtx, jobs: str | None = None, handoffs: str | None = None,
                     campaigns: str | None = None, swarms: str | None = None,
                     agent: Agent = IMPLICIT) -> EndpointStatus:
    """One stop: its answers checked; ONE read-only ask first (`_stop_question`: every kind still live with no answer,
    in one question, before anything is ended — with nothing bound, the recorded endpoints' stop asks it of each of
    them first, hpc_bridge.earlier, and of its own swarms, `_cold_swarms`); then the swarms (`swarm_sched.for_stop`:
    the bound endpoint's and the caller's own, wherever they run — with nothing bound and nothing on record, its own
    alone, so never `down` while one of them bills); then the rest (`_stop_endpoint_rest`), which never asks: a kind
    that turned up after the ask, or whose read in it failed, is kept and named (the branch's review round 1: a race
    guard that asked after the stop had acted said "Nothing was changed", D7 again)."""
    # the facility and endpoint this stop is for, snapshotted as it starts (as a teardown's `_Act` does): its question,
    # its swarms, campaigns and jobs, `close_admission` and the release all act on them, or not at all (round 3, 1)
    facility, eid, name = app.facility, app.state.endpoint_id, facility_key(app)
    given = {"jobs": jobs, "handoffs": handoffs, "campaigns": campaigns, "swarms": swarms}
    if (bad := _bad_answer(app, "stop", given)) is not None:
        return bad
    if (app.state.endpoint_id is not None and _has_login_shape(app) and app.login_flow is not None
            and await asyncio.to_thread(app.login_flow.login_required)):
        # its release rides Globus Compute: done what needs none, said the rest (a facility endpoint's stop is local
        # and runs as ever; nothing bound: the cold stop names it per record)
        return await _stop_without_login(app, app.state.endpoint_id)
    t0 = time.monotonic()   # ONE budget for the whole stop, its ask's read included (review r3)
    if app.state.endpoint_id is None:
        # Nothing bound (a fresh server's first call, a startup pin before its first block): the blocks the record names
        # — an earlier server's, or this one's left by a re-bind — get THIS stop on a context bound to their endpoint
        # for this call alone (hpc_bridge.earlier): its handoff question and scope, its campaigns, its Jobs-mode choice,
        # its busy refusal; what any would ask is asked first, and nothing changes (review round 1: the block release
        # alone had cancelled a handoff consumer's pool unasked). The swarms are this stop's own, settled once: asked
        # with theirs (`also`) even when no endpoint can be reached, ended or kept after (the branch's review round 1:
        # each endpoint's stop had ended the caller's swarm again, and one reached nowhere was never asked about)
        rows = _cold_swarms(app, agent)
        stops = earlier.stop_endpoints(app)   # read before the stop: its release closes their records (PR #413 r5, C1)
        # each endpoint's stop within one budget that starts once the setup is done — the setup itself at most
        # STOP_COLD_SETUP_S (the branch's review round 4: the budget had started before it, so a slow setup left the
        # ask's and the Jobs-mode step's reads no time); the setups run side by side (round 5: one after another, a
        # slow one had left the rest none), and so do the stops
        cold = await earlier.stop_cold(
            app, lambda s, t: _stop_endpoint_rest(s, jobs, handoffs, campaigns, t0=t),
            ask=lambda s, t: _stop_question(s, "stop", given, agent, swarms=[], deadline=t + STOP_PRE_S),
            login_of=_login_runner, also=_swarm_question(app, rows, "stop", agent) if rows and swarms is None else None,
            setup_s=STOP_COLD_SETUP_S)
        if cold is not None:
            if cold.status != "needs_confirmation":   # the swarms come last here: the rest of the budget is theirs
                q, kept, cancelled, short = await _swarms_for_stop(app, swarms, "stop", agent, rows=rows,
                                                                   deadline=t0 + STOP_COLD_SETUP_S + STOP_BUDGET_S)
                if q is not None:   # the record could not be read, so nothing was reached: asked before anything else
                    return q
                if kept or cancelled or short:
                    cold = _after_swarms(app, cold, kept, cancelled, short, agent)
                cold = _after_waiting(cold, swarm_sched.close_waiting(app, stops, "stop"), agent, "stop")
            # the session's own detached blocks, too — but never while the answer only ASKS: that stop pauses batches
            # (review round 2: a question had changed state)
            if (cold.status != "needs_confirmation" and not _has_login_shape(app) and warmth._prune_left(app)):
                cold = earlier.combined([cold, await _stop_mep(app, None)])
            return cold   # its session_spend is the session's: the boundary fills it (`_fills_spend`), not a scratch's
    with jobmode.bound_call(app, facility=facility, endpoint=eid, name=name, given=True):
        if (moved := _stop_moved(app)) is not None:   # bound elsewhere while its login was checked
            return moved
        if (ask := await _stop_question(app, "stop", given, agent, deadline=t0 + STOP_PRE_S)) is not None:
            return ask   # nothing was changed: the one call that carries every answer acts
        if (moved := _stop_moved(app)) is not None:   # bound elsewhere after its question: none of its answers acts
            return moved
        q, kept, cancelled, short = await _swarms_for_stop(app, swarms, "stop", agent, deadline=_stop_by(t0, "ends"))
        if q is not None:
            return q
        if (moved := _stop_moved(app)) is not None:
            return moved
        waiting = swarm_sched.close_waiting(app, {eid} if eid else set(), "stop")   # nothing more starts there
        st = await _stop_endpoint_rest(app, jobs, handoffs, campaigns, t0=t0)
        st = _after_swarms(app, st, kept, cancelled, short, agent) if (kept or cancelled or short) else st
        return _after_waiting(st, waiting, agent, "stop")


def _in_flight_status(app: AppCtx, exc: jobmode.CallInFlight | jobmode.InFlight, done: str) -> EndpointStatus:
    """`busy`, reason call_in_flight (jobs.rebind_guard): another tool call is in the way — a re-bind under way or
    waiting for a stop that starts, a counted call for a teardown — so nothing was done; the notice names that call's
    tool, its age and the most it can still block."""
    words = str(exc) if isinstance(exc, jobmode.CallInFlight) else jobmode.in_flight_words(exc)
    return EndpointStatus(status="busy", reason=jobmode.CALL_IN_FLIGHT, block_state=_standing_block(app, DEFAULT_SHAPE),
                          endpoint_id=app.state.endpoint_id, spend_stopped=False, notice=f"{done}: {words}.")


def _stop_moved(app: AppCtx) -> EndpointStatus | None:
    """A stop whose session moved off the facility and endpoint it started on (jobs.CALL_ENDPOINT): nothing more of it
    is done — `draining`, spend not confirmed stopped, in the words of what changed (jobs.endpoint_changed_words: on
    another facility, never to be repeated there without asking the user) — else None."""
    if (exc := jobmode.call_changed(app)) is None:
        return None
    words = jobmode.endpoint_changed_words(app, jobmode.CALL_ENDPOINT.get(), done="this stop did nothing more")
    # on the same facility (a rebuild or repair) the shapes stay, and its block may still be up and billing: its real
    # state, and the same stop again (review round 4)
    block = _block_word(app, DEFAULT_SHAPE) if exc.same_facility else "cold"
    again = " Call stop_endpoint again." if exc.same_facility else ""
    return EndpointStatus(status="draining", reason="endpoint_changed", block_state=block,
                          endpoint_id=app.state.endpoint_id, spend_stopped=None,
                          notice=f"The stop is not done: {words}. What it was for can still bill.{again}")


async def _stop_endpoint_rest(app: AppCtx, jobs: str | None = None, handoffs: str | None = None,
                              campaigns: str | None = None, *, t0: float | None = None) -> EndpointStatus:
    """stop_endpoint, endpoint handoffs first (batch phase 2b), then Jobs mode (`_stop_endpoint_jobs`).

    On an endpoint hpc-bridge stood up, a handoff of it that is unexpired (or still validating) makes a stop ASK and
    change nothing: `handoffs="keep"` releases only this session's blocks — the consumer's user endpoint is spared by
    the release — and answers `draining`, naming it; `handoffs="cancel"` releases its blocks too, ends the handoff, and
    is `down` only once the scheduler lists nothing of its user endpoint (and no canary of it is still queued). A
    separate argument from `jobs`: they are two consents about two owners' work, and one may be kept while the other
    ends. On a facility endpoint the handoff's user endpoint is not ours to stop: the stop names it and its release,
    nothing more.

    A campaign of this endpoint that can still bill (batch phase 3a, hpc_bridge.pool) makes a stop ASK the same way,
    after the handoff question: `campaigns="cancel"` aborts each (its pool's user endpoint and blocks, only its own)
    before the usual stop; `campaigns="keep"` pauses each (nothing more is admitted after a stop) and the release spares
    its pool's blocks, so what it has out runs on (`draining`, naming it).

    The stop asks all of these first, in one question (`_stop_question`), and acts only on the call that carries every
    answer: nothing here asks. A kind with no answer here was not in that question — it turned up after it, or its
    read there failed — and is kept as "keep" keeps it, its answer saying so and how to end it (`late`): a question
    asked after the stop has acted said "Nothing was changed" of a stop that had aborted a campaign (the branch's
    review round 1, D7 again). `t0`: when the stop started (one budget, its ask's read included). The campaigns' aborts
    take from the share before the Jobs-mode step (`_stop_by`): one not aborted in it is paused and named as not ended
    (`poolmode.stop_cancel`; the branch's review round 3). What a kept one spares costs no read here
    (`poolmode.keep_scope`; round 4). A handoff's own release keeps the last share."""
    # ONE budget for the whole stop, the handoff's own read included (review round 1, item 7)
    t0 = time.monotonic() if t0 is None else t0
    items = handoff.live(app)
    ssh = _has_login_shape(app) and app.state.endpoint_id is not None
    camps = poolmode.live(app) if ssh else []
    fac_camps = poolmode.live(app) if not ssh else []   # a facility endpoint's: drained, no question (phase 3b)
    poolmode.stop_keep(app, fac_camps)
    camps_as = campaigns or "late"   # not in the question: kept, and said so
    aborted: list[CancelResult] = []
    if camps and camps_as == "cancel":
        aborted = await poolmode.stop_cancel(app, camps, deadline=_stop_by(t0, "ends"))
    elif camps:
        poolmode.stop_keep(app, camps)
    # the scope rides THIS call's context (a concurrent stop has its own): never shared state (review round 1, item 2)
    keep = handoff.scope_of(items) if ssh and items and handoffs != "cancel" else None
    if camps and camps_as != "cancel":   # one with no user endpoint yet spares nothing (scheduler_ops: review round 1)
        theirs = poolmode.keep_scope(camps)
        keep = theirs if keep is None else (keep[0] + theirs[0], keep[1] + theirs[1])
    scope_set = scheduler_ops.RELEASE_KEEP.set(keep)
    try:
        st = await _stop_endpoint_jobs(app, jobs, t0=t0)
    finally:
        scheduler_ops.RELEASE_KEEP.reset(scope_set)
    if camps:
        st = poolmode.after_stop(st, camps, camps_as, aborted)
    if fac_camps:
        st = poolmode.after_stop_facility(app, st, fac_camps, campaigns)
    if not items:
        return st
    if not ssh:
        st.handoffs = [it.ref for it in items]
        st.notice = f"{st.notice or ''} {handoff.mep_note(items)}".strip()
        return st
    return await _handoff_after_stop(app, st, items, handoffs or "late", deadline=_stop_by(t0, "handoff"))


def _cold_swarms(app: AppCtx, agent: Agent) -> list[dict]:
    """The swarms a stop with nothing bound settles itself, once: the caller's own, wherever they run, and any
    session's on an endpoint whose blocks it stops (`earlier.stop_endpoints`; the question says whose) — as a bound stop
    settles its endpoint's and the caller's own, never per recorded endpoint (the branch's review round 1: two
    endpoints' stops each ended the caller's swarm)."""
    eids = earlier.stop_endpoints(app)
    return [r for r in swarm_sched.live(app) if r.get("endpoint_id") in eids or swarm_sched.callers(agent, r)]


async def _handoff_after_stop(app: AppCtx, st: EndpointStatus, items: list, choice: str, *,
                              deadline: float) -> EndpointStatus:
    """The stop's answer with the endpoint's handoff(s) in it. Nothing to add while the stop itself only asked or
    refused. `choice`: the user's answer, or `late` — not in the stop's question (it turned up after it, or its read
    failed): kept as "keep" keeps it, and said so. The read of what is left of the consumer's pool runs within the
    stop's last share (`_stop_by`); past it, the answer is `draining`, saying what was not confirmed.

    The consumer's blocks are said cancelled, and the handoff ended (no later stop asks about it), only on a release
    the scheduler confirmed: the stop's own (`st._released` — it spared nothing of the consumer's) or this one, of the
    consumer's user endpoint alone. Neither confirmed: NOT confirmed cancelled, and the handoff stays live, so the
    next stop asks again (the branch's review round 4: it had said "cancelled" and ended the record whatever the
    releases said)."""
    if st.status not in ("down", "draining"):
        return st
    st.handoffs = [it.ref for it in items]
    if choice in ("keep", "late"):
        if st.status == "down":
            st.status, st.spend_stopped = "draining", None
        if choice == "late":
            st.spend_stopped = False
        lead = ("Kept running, as asked: " if choice == "keep" else
                "Not ended: this handoff was not in this stop's question (it turned up after it, or its read failed), "
                "so it was kept — ")
        spared = ("the consumer's user endpoint was spared by the release and keeps running" if st._released else
                  "the consumer's user endpoint keeps running (this stop's release was not confirmed — below — and it "
                  "never cancels its blocks)")
        st.notice = (f"{lead}{handoff._named(items)} — {spared} under its record (hpc-bridge does not police it)"
                     + ("; stop_endpoint(handoffs=\"cancel\") ends it" if choice == "late" else "") + ". "
                     + (st.notice or ""))
        return st
    eid = app.state.endpoint_id
    assert eid is not None
    pending = [it for it in items if it.pending is not None]
    handoff.drop_pending(app, items)
    cmd = scheduler_ops._release_cmd(jobmode.scheduler_of(app), eid, only=handoff.scope_of(items))
    last, why = "", "the stop's time ran out first"
    if (room := deadline - time.monotonic()) > 0.5:
        try:
            out = await asyncio.wait_for(_login_runner(app)(cmd), timeout=room)
            last = ((out.stdout or "").strip().splitlines() or [""])[-1].strip() if out.phase == "complete" else ""
            why = last or out.phase
        except TimeoutError:
            pass
    if not (st._released or last.startswith("released ")):
        if st.status == "down":
            st.status, st.spend_stopped = "draining", None
        recorded = any(it.record is not None for it in items)
        st.notice = (f"NOT confirmed cancelled: {handoff._named(items)} — neither this stop's release nor its cancel "
                     f"of the consumer's user endpoint was confirmed ({why}), so the consumer's blocks can still bill. "
                     + ("Its record stays live, so the next stop asks about it again: "
                        "stop_endpoint(handoffs=\"cancel\") again ends it. " if recorded else "")
                     + ("A handoff still validating is dropped (no record will be exported), but its canary task may "
                        "still be queued, and its user endpoint starts a block to run it once. " if pending else "")
                     + (st.notice or ""))
        return st
    handoff.end(items, "stop_endpoint(handoffs=\"cancel\")")
    left: list[str] = []
    if not last.startswith("released "):
        left.append(f"whether anything of its user endpoint is still listed was not confirmed ({why})")
    elif scheduler_ops._released_jobs(last):
        left.append(f"its job(s) {' '.join(scheduler_ops._released_jobs(last))} were still listed and are cancelled "
                    "now — call stop_endpoint again to confirm none is")
    if pending:
        left.append("its canary task may still be queued, and its user endpoint starts a block to run it once")
    if left and st.status == "down":
        st.status, st.spend_stopped = "draining", None
    st.notice = ((f"Ended, as asked: {handoff._named(items)} — the consumer's blocks are cancelled"
                  + (f", but {'; '.join(left)}." if left else ", and the scheduler lists nothing of it.")
                  + " A submit from the consumer with that config would start its user endpoint again. ")
                 + (st.notice or ""))
    return st


async def _stop_endpoint_jobs(app: AppCtx, jobs: str | None = None, *, t0: float | None = None) -> EndpointStatus:
    """The stop's Jobs-mode step (`_stop_jobs`), every send of it — the reads, the cancel and its listing, the release
    — bound to the endpoint the stop started on (jobs.CALL_ENDPOINT, review round 2 of the follow-up PR)."""
    with jobmode.bound_call(app):
        return await _stop_jobs(app, jobs, t0=t0)


async def _stop_jobs(app: AppCtx, jobs: str | None = None, *, t0: float | None = None) -> EndpointStatus:
    """stop_endpoint, Jobs mode first (batch phase 2a). With no Jobs-mode job of ours that can still bill — any
    session's, a dead server's and a held hand submit included — it is the stop it always was
    (`_stop_endpoint_blocks`). With one, `jobs="cancel"` cancels them and closes their envelope — `down` only once the
    scheduler lists none — and `"keep"` releases only the endpoint's blocks and leaves them running under their
    envelope and deadline (`draining`, never `down`). The stop asked first (`_stop_question`); with no answer here they
    were not in its question — landed after it, or its read failed — and are kept, named (`jobs.after_stop`'s `late`):
    this read decides, and it never asks after the stop has acted (the branch's review round 1). Either way nothing is
    admitted after a stop.

    Its time is its own share of the stop's one budget (`_stop_by`): at most STOP_JOBS_S from its start, never into the
    release's and the last read's shares, and — whatever the swarms and campaigns took before it — at least
    STOP_JOBS_SHARE_S (the branch's review round 3: a slow campaign abort had left it 0.5 s floors, and the job's
    scancel was never sent). The release then takes what is left up to the last read's share, and that read what is
    left up to a handoff's own release's (round 4)."""
    if jobs not in (None, "cancel", "keep"):
        return EndpointStatus(status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
                              notice=f"jobs must be \"cancel\" or \"keep\", not {jobs!r}. Nothing was done.")
    t0 = time.monotonic() if t0 is None else t0   # the caller's start: one budget for the whole stop
    until = min(time.monotonic() + STOP_JOBS_S, _stop_by(t0, "jobs"))

    def left(cap: float) -> float:   # this step's share of the stop's one budget
        return max(0.5, min(cap, until - time.monotonic()))

    async def release() -> EndpointStatus:   # the release: what is left before the last read's share
        if (moved := _stop_moved(app)) is not None:   # never the release of the endpoint bound now (round 3, 7)
            return moved
        return await _stop_endpoint_blocks(app, deadline=_stop_by(t0, "release"))

    # 1. read only: a stop that ASKS changes nothing — no adoption, no admission closed (review r3)
    try:
        hands = await asyncio.wait_for(jobmode.hand_results(app, budget_s=min(20.0, left(20.0)), adopt=False),
                                       left(25.0))
        live = await asyncio.wait_for(jobmode.billing_jobs(app, reconcile=False), left(40.0))
    except TimeoutError:
        return jobmode.unconfirmed(await release(), "what of ours can still bill was not read")
    except Exception as exc:  # noqa: BLE001 - the ledger unreadable: the blocks are released, and it is never down
        print(f"hpc-bridge: the stop could not read the Jobs-mode ledger ({type(exc).__name__}: {exc})",
              file=sys.stderr)
        return jobmode.ledger_unreadable(await release(), exc)
    choice = jobs or "late"   # not in the stop's question: kept, and said so
    if (moved := _stop_moved(app)) is not None:   # nothing closed, cancelled or kept for the facility bound now
        return moved
    if live and app.state.endpoint_id is None:
        return jobmode.stop_without_channel(app, live, choice)
    # 2. it proceeds: admission closes FIRST — a submit_job while the blocks are released is proposed afresh (r2, P5)
    try:
        jobmode.close_admission(app)
    except Exception as exc:  # noqa: BLE001 - the ledger unreadable: said by the answer's own read
        print(f"hpc-bridge: the stop could not close admission ({type(exc).__name__}: {exc})", file=sys.stderr)
    notes: list[str] = []
    cancel: jobmode.StopCancel | None = None
    try:
        if hands:   # what appeared while approved commands ran is adopted — then read again what can bill
            notes = await asyncio.wait_for(jobmode.reconcile_pending(app, budget_s=min(20.0, left(20.0))), left(25.0))
            live = await asyncio.wait_for(jobmode.billing_jobs(app, reconcile=False), left(30.0))
    except TimeoutError:
        return jobmode.unconfirmed(await release(), "what of ours can still bill was not read again after the "
                                                    "approved commands' jobs were adopted")
    if (moved := _stop_moved(app)) is not None:
        return moved
    if live and choice == "cancel":
        try:
            cancel = await asyncio.wait_for(jobmode.cancel_for_stop(app, live), left(25.0))
        except TimeoutError:   # each named, with how it ends: never down (the branch's review rounds 3 and 4)
            return jobmode.cancel_cut_short(app, await release(), live)
    elif live:   # kept: what the user kept, or what a cancel from here reaches (the rest is not this stop's)
        jobmode.keep_for_stop(app, live if choice == "keep" else jobmode.cancellable(app, live))
    st = await release()
    try:   # the ledger is read again before the answer: an admission that raced the stop is never left out of it
        return await asyncio.wait_for(jobmode.after_stop(app, st, choice if live else None, cancel, notes),
                                      max(0.5, min(STOP_AFTER_S, _stop_by(t0, "after") - time.monotonic())))
    except TimeoutError:
        return jobmode.unconfirmed(st, "what of ours can still bill was not read again after the release")
    except Exception as exc:  # noqa: BLE001
        print(f"hpc-bridge: the stop's Jobs-mode answer failed ({type(exc).__name__}: {exc})", file=sys.stderr)
        return jobmode.ledger_unreadable(st, exc)


async def _stop_endpoint_blocks(app: AppCtx, *, deadline: float | None = None) -> EndpointStatus:
    """Release the compute block over the **login endpoint (AMQP)** and LEAVE the manager online for
    reuse. "Stop" means *stop spending*, not destroy the endpoint: the login-node manager is the
    whole point — it persists so the next session reuses it with **zero SSH** ([[Standing up the
    endpoint|SSH-once]], #12). Fully pulling the endpoint down (`gce stop`, the facility's
    `teardown()`) is a separate, rarer operation, not done here. `deadline`: the stop's, for its release (`_stop_by`):
    it takes at most config.STOP_CALL_BUDGET_S, and never past it. The answer carries the release's own `released …`
    line when the scheduler confirmed it (`_released`), whatever else it says — what a kept pool's and a handoff's
    words rest on (the branch's review round 4)."""
    said: list[str] = []
    st = await _release_blocks(app, said, deadline=deadline)
    st._released = said[0] if said else None
    return st


def _seeded_store_kept(app: AppCtx) -> str:
    """A stop with no endpoint bound, where the bound facility's record says hpc-bridge placed the login node's token
    store (a first bring-up that failed after seeding it: #219): kept — a stop keeps what the next connect reuses, as it
    keeps the store of an endpoint that came up — and named, with the call that removes it (`_teardown_seeded_store`).
    Read from the local record only, no SSH; one that cannot be read names nothing."""
    seeded = getattr(app.facility, "seeded_store", None)
    try:
        if seeded is None or not seeded():
            return ""
    except OSError:
        return ""
    host = getattr(app.facility, "alias", None) or "the login node"
    return (f". The Globus token copy hpc-bridge placed on {host} is still there: a stop keeps it for the next "
            "connect_facility; teardown_endpoint removes it")


def _drained(app: AppCtx, checks: list[SentCheck], problem: str | None) -> bool:
    """Nothing of ours may still be queued on the endpoint, by what this process knows without asking the service:
    every task of ours there known resolved (its own future, or a lookup of this session), the record of them trusted,
    no batch submit of unknown fate. (Our own work on the block refused the stop before this.) The drain a steward's
    `end()` waits for: a queued task makes a replacement block within a minute (A4)."""
    return (problem is None and batch.unknown_note(app) is None
            and all(warmth._locally_resolved(c) or warmth._check_key(c) in app.resolved_checks for c in checks))


def _kept_requests() -> tuple[int, ...]:
    """The block requests this stop's release keeps (scheduler_ops.RELEASE_KEEP: a handed-off pool's), whose stewards
    are never sent `end()` either."""
    keep = scheduler_ops.RELEASE_KEEP.get()
    return tuple(keep[1]) if keep is not None else ()


def _steward_share(deadline: float) -> float:
    """What a stop's `end()` to its block stewards may spend (stewards.STOP_READ_S + STOP_END_S at most): never the
    time its release keeps (STOP_RELEASE_SHARE_S before the call's deadline)."""
    return max(0.0, min(stewards.STOP_READ_S + stewards.STOP_END_S,
                        deadline - time.monotonic() - STOP_RELEASE_SHARE_S))


async def _release_blocks(app: AppCtx, said: list[str], *, deadline: float | None) -> EndpointStatus:
    """`_stop_endpoint_blocks`: `said` gets the release's line when the scheduler confirmed it."""
    eid = app.state.endpoint_id
    if eid is None and not _has_login_shape(app) and warmth._prune_left(app):
        return await _stop_mep(app, None)  # detached, but a block it left may still bill: name it again (#178)
    if eid is None:
        return EndpointStatus(status="down", block_state="cold", notice="no endpoint was up" + _seeded_store_kept(app))
    if not _has_login_shape(app):  # a facility MEP: no release channel exists — drain honestly
        return await _stop_mep(app, eid)
    # The whole call is bounded (config.STOP_CALL_BUDGET_S): under the tool timeouts of the clients that drive it —
    # the waits for the lock, the releases, the lookups and the liveness check included.
    call_deadline = time.monotonic() + config.STOP_CALL_BUDGET_S
    call_deadline = call_deadline if deadline is None else min(call_deadline, deadline)
    # Our own work on the block refuses the stop at once — before any wait on the record below (a slow home directory
    # must not let a command still in its sync-wait turn into a handle first, nor delay the answer that names it).
    if not await _acquire_within(app, call_deadline):
        return _lock_busy_status(app, eid, released=None)
    try:
        # admission stops FIRST, under the lock, before anything is looked at or released (batch phase 1, design §5)
        batch.pause_all(app, "stop_endpoint was called: admission stops before anything is released")
        if busy := _busy_block_refusal(app, eid):
            return busy
        batch.retire_all(app, app.shapes.get(DEFAULT_SHAPE), "stop_endpoint released this block")
    finally:
        app.lock.release()
    # the record of our tasks on disk, read off the loop (a hung home directory must not freeze the server) — after this
    # process's own pending writes, so it reads what this process knows
    await warmth._flush_all(app, timeout=min(5.0, call_deadline - time.monotonic()))
    disk = await warmth._read_checks(eid, min(5.0, call_deadline - time.monotonic()))
    if not await _acquire_within(app, call_deadline):
        return _lock_busy_status(app, eid, released=None)
    try:  # under the lock: a run_shell provisioning right now has counted its dispatch before we look
        if busy := _busy_block_refusal(app, eid):  # releasing would not end our work: the endpoint relaunches for it
            return busy
        rt_pre = app.shapes.get(DEFAULT_SHAPE)
        rejected = rt_pre.rejection if rt_pre is not None else None  # its cause, and whether the scheduler refused
        # The evidence (#24): every task of ours sent to a compute user endpoint that has not been seen to finish — the
        # current runner's checks, the ones the endpoint kept from runners a stop, switch, rebuild or re-bind retired, a
        # command whose result the client lost, and those a restarted server reads back from disk. While one is queued
        # the endpoint can start a block to run it: after a cancel parsl submits another block for a task still
        # outstanding (live 2026-10-16, `queued_check_relaunch`: "released 4", `down`, job 5 submitted 53 s later). So
        # `down` needs the release confirmed AND every one resolved (or never sent), whatever the shape's own state
        # says. (Our own commands with a live handle are the busy refusal's: a stop never releases under them.)
        checks, store_problem = warmth._our_checks(app, eid, rt_pre, disk)
        # On a fresh compute user endpoint (warmth._fresh_block) a cancelled or dead first pilot makes parsl give our
        # check up (bad state) within one scheduler status poll: worth waiting for, so one call usually ends `down`. An
        # endpoint of an earlier plugin keeps one user endpoint, where a cancel is followed by another block instead.
        fresh = getattr(app.facility, "fresh_ueps", False) is True
        wait = config.stop_check_wait_s() if fresh else 0.0
        # an earlier scheduler command of ours already occupying the internal login session (the cancel would wait)
        internal_before = _busy_session(app, "login", _INTERNAL_SESSION)
    finally:
        app.lock.release()
    # A command whose result the client lost (its handle is gone) that may still be running: like a live task, a stop
    # refuses — releasing the block would not end it (the endpoint starts another block to run it).
    if refusal := await _lost_command_refusal(app, eid, checks, fresh, call_deadline):
        return refusal
    # A steward in the session's block cancels its own job first (stewards.end_blocks; design §9) — only once nothing
    # of ours can still be queued there (a queued task makes a replacement block: A4), within its own share of the
    # call's budget. The release below runs as ever: its listing alone says `down`, and the answer is the one a stop
    # with no steward gives for that listing.
    if app.stewards and _drained(app, checks, store_problem):
        await stewards.end_blocks(app, eid, keep=_kept_requests(), budget_s=_steward_share(call_deadline))
    # Cancel the scheduler block over the login shape (AMQP) — no SSH. OFF the lock: the release rides run_shell.
    started = time.monotonic()
    settled = await _release_until_settled(app, eid, checks, wait, call_deadline, fresh=fresh)
    confirmed, detail, states, ran = settled.confirmed, settled.detail, settled.states, settled.ran
    if confirmed:
        said.append(detail)
    waited = time.monotonic() - started
    # A check the service still lists as queued after that wait may be one whose failure its own user endpoint never
    # reported (the globus-compute-endpoint race, scheduler_ops): read that user endpoint's fate on the login node —
    # once, only where its log names the check's block request, and only for a confirmed release that a `down` could
    # follow. `looked`: why the evidence did not settle it, for the `draining`.
    # The endpoint's template is known by now even after a restart: the release rode the login shape, whose provision
    # read it (warmth._provision -> adopt_endpoint).
    fresh = fresh or getattr(app.facility, "fresh_ueps", False) is True
    evidence: dict[str, scheduler_ops.UepEvidence] = {}
    looked: str | None = None
    # Only where a new life of a user endpoint starts no block by itself (`init_blocks` 0: batch mode, the default):
    # with 1 (interactive) any restart bills, task or not, and that the Globus Compute service never restarts a user
    # endpoint it thinks still holds a pending task cannot be shown from here. Unknown: not either.
    if (confirmed and fresh and not store_problem and getattr(app.facility, "logs_block_requests", False) is True
            and getattr(app.facility, "compute_init_blocks", None) == 0):
        states, evidence, looked = await _settle_by_evidence(app, eid, checks, states, call_deadline)
    if not await _acquire_within(app, call_deadline):
        return _lock_busy_status(app, eid, released=detail if confirmed else None)
    try:  # look again and drop in ONE step: a dispatch may have reached the block during the release
        if work := _block_work(app, then="stop_endpoint again"):
            # Its command was sent to a block being cancelled: the endpoint may relaunch one to run it. Keep the shape
            # (its handle or returning call stays tracked there, and the next stop refuses or releases honestly).
            what, action = work
            return _draining(app, eid, _unconfirmed_notice("reached_block", detail=detail, what=what, action=action))
        # A worker answered a check of another call AFTER this stop's last cancel began: that block is up now.
        up_late = _answered_since(app.shapes.get(DEFAULT_SHAPE), settled.released_at)
        # the block's scheduler job, read before its shape goes: an offline endpoint's answer names it
        rt_now = app.shapes.get(DEFAULT_SHAPE)
        job_before = rt_now.block.job if rt_now is not None else None
        # its spend stays in the session total (to its latest end where the block may still be up), its checks with
        # the endpoint
        warmth._drop_compute_shape_locked(app, released=confirmed and not up_late)
        if confirmed:  # the release cancelled every pilot of this endpoint: a re-bind names none (an unconfirmed one —
            app.ssh_left.pop(eid, None)  # a cold channel, a refused qdel, out of time — may have left a held one)
            warmth._end_left_behind(app, eid)   # …and a block left there behind earlier work ended with them
        warmth._settle_checks(app, eid, checks, states)
        # a check sent while the release ran (a concurrent ensure_endpoint_up), or a command on the record that no live
        # handle holds since (`warmth._unheld_commands`: its result lost, never polled), was not looked at: what its
        # own future says, else queued
        seen = {warmth._check_key(c) for c in checks}
        late = [c for c in [*app.sent_checks.get(eid, []), *warmth._unheld_commands(app, eid)]
                if warmth._check_key(c) not in seen
                and warmth._local_state(c, time.time(), drop_no_id=fresh) not in ("ok", "failed", "unsent")]
    finally:
        app.lock.release()
    if up_late and confirmed:
        return _draining(app, eid, _unconfirmed_notice("came_up", detail=detail))
    pending = [c for c, st in zip(checks, states, strict=True) if st in ("pending", "unknown")] + late
    unknown = "unknown" in states
    gave_up = [c for c, st in zip(checks, states, strict=True) if st == "failed"]
    lost = [(c, ev.uep or "", ev.bad_at or "") for c, st in zip(checks, states, strict=True)
            if st == "lost" and (ev := evidence.get(warmth._check_key(c))) is not None]
    if confirmed and not pending and store_problem:  # fail closed: a task we cannot see may still be queued
        return _draining(app, eid, _unconfirmed_notice("record_unread", detail=detail, problem=store_problem))
    if confirmed and not pending and (unknown_batch := batch.unknown_note(app)) is not None:
        # a batch submit of unknown fate may be queued at the service: the endpoint can start a block for it
        return _draining(app, eid, _unconfirmed_notice("batch_unknown", detail=detail, batch=unknown_batch))
    if confirmed and not pending:
        # every block of this endpoint is gone (the release read them all by its marker): their records close — an
        # earlier server's included, which the answer names
        theirs = earlier.released_note(app, eid, detail)
        earlier.end_endpoint(app, eid, "stop")
        return EndpointStatus(
            status="down",  # the cancel CONFIRMED, and no task of ours is left that could start a block
            block_state="cold",
            endpoint_id=eid,
            spend_stopped=True,  # the one result that may say so
            notice=_stop_down_notice(app, detail, rejected=rejected, gave_up=gave_up, ran=ran, lost=lost) + theirs,
        )
    if confirmed:  # the scheduler holds nothing of ours now, but a task still queued can start a block
        released = detail if detail != "released none" else None
        return _draining(app, eid, _check_pending_notice(app, pending, released=released, unknown=unknown,
                                                         waited_s=waited, fresh=fresh, looked=looked)
                         + _store_problem_note(store_problem))
    if await _gone_within(app, call_deadline):   # never `down` while a task of ours may be queued there
        return _orphaned_stop(app, eid, pending, unknown=unknown, store_problem=store_problem, job=job_before)
    # HONEST unconfirmed release (#24): NEVER "down" here — the agent must know spend may still be running.
    backstop = _backstop(app, pending, store_problem)
    internal = _busy_session(app, "login", _INTERNAL_SESSION)
    held = app.tasks.get(internal) if internal is not None else None
    if held is not None and internal != internal_before and held.command == scheduler_ops._release_cmd_for(app, eid):
        notice = _unconfirmed_notice("cancel_running", task=internal, backstop=backstop)
    elif internal is not None:
        notice = _unconfirmed_notice("channel_busy", task=internal, backstop=backstop)
    elif detail == _OUT_OF_TIME:
        notice = _unconfirmed_notice("out_of_time", backstop=backstop)
    elif scheduler_ops.SCOPE_UNTOLD in detail:   # not a scheduler that failed (the branch's review round 4)
        notice = _unconfirmed_notice("scope_untold", backstop=backstop)
    elif (failure := scheduler_ops._release_failure(detail)) is not None:
        # a scheduler command itself failed (unreachable, or a cancel refused): not a cold channel, quoted as it is
        notice = _failed_release_notice(failure, queued=bool(pending))
    elif pending:  # the release could not look (a cold channel), and a task of ours is still queued
        notice = _check_pending_notice(app, pending, released=None, unknown=unknown, waited_s=0.0, fresh=fresh,
                                       reason="the login release channel was cold, and ") + _store_problem_note(
                                           store_problem)
    else:
        notice = _unconfirmed_notice("channel_cold", detail=detail, backstop=backstop)
    return _draining(app, eid, notice)


# Why a stop could not confirm that spend stopped, by cause: the text of its `draining` answers (`_unconfirmed_notice`,
# `_draining`). Those after a release open with the release's own words (`detail`); `backstop` is what may still end
# the block (`_backstop`).
_UNCONFIRMED: dict[str, str] = {
    # another hpc-bridge operation holds the endpoint past the stop's budget (`head`: what this stop's cancel did first)
    "lock_busy": ("{head}Spend is NOT confirmed stopped: another hpc-bridge operation holds this endpoint (for example "
                  "a bring-up over SSH, or a long provisioning call), and this stop could not finish within its time. "
                  "Call stop_endpoint again in a little while. The login endpoint stays online for reuse."),
    # a command of ours was sent to the block while it was being released: the endpoint may relaunch a block for it
    "reached_block": ("{detail}. Spend is NOT confirmed stopped: {what} — it reached the block while it was being "
                      "released, so the endpoint may relaunch a block to run it. {action}"),
    # a worker answered a check of another call after this stop's last cancel began: that block is up now
    "came_up": ("{detail}. Spend is NOT confirmed stopped: a block came up and answered a check of hpc-bridge's after "
                "this stop's last cancel began — it is up now. Call stop_endpoint again to cancel it. The login "
                "endpoint stays online for reuse."),
    # a confirmed release and no task of ours seen queued — but the record on disk could not be read: fail closed
    "record_unread": ("compute block released over AMQP ({detail}). Spend is NOT confirmed stopped: hpc-bridge's "
                      "record of the checks it sent to this endpoint cannot be trusted — {problem} — so a check of an "
                      "earlier session may still be queued there, which can start a block to run it. teardown_endpoint "
                      "ends every one of them (the user's call). The login endpoint stays online for reuse."),
    # a batch submit of unknown fate may be queued at the service: the endpoint can start a block for it
    "batch_unknown": ("{detail}. Spend is NOT confirmed stopped: {batch}. Call stop_endpoint again once they are "
                      "settled. The login endpoint stays online for reuse."),
    # this stop's own cancel went out but outlived its sync-wait: queued behind other login-node work, or a slow
    # scheduler — sent, not confirmed
    "cancel_running": ("Spend is NOT confirmed stopped: the cancel was sent (task_id={task!r}) but has not finished — "
                       "it is queued behind other work on the login node, or the scheduler is slow. Call stop_endpoint "
                       "again in a little while to confirm.{backstop} The login endpoint stays online for reuse."),
    # the cancel never left: another scheduler command of ours (an earlier one, or one started meanwhile) occupies the
    # internal login session
    "channel_busy": ("Spend is NOT confirmed stopped: the cancel could not be sent — the login release channel is "
                     "busy, not cold, with another scheduler command of hpc-bridge's own (task_id={task!r}) that is "
                     "still running. Call stop_endpoint again in a little while.{backstop} The login endpoint stays "
                     "online for reuse."),
    # this call's time ran out before the scheduler answered (the login node or the scheduler is slow)
    "out_of_time": ("Spend is NOT confirmed stopped: the cancel did not finish within this call — the login node or "
                    "the scheduler is slow. Call stop_endpoint again in a little while to confirm.{backstop} The login "
                    "endpoint stays online for reuse."),
    # the stop keeps a handoff's user endpoint it has no id or block request for: nothing was released
    "scope_untold": ("Spend is NOT confirmed stopped: nothing was released — this stop keeps a handoff's user endpoint "
                     "running that it has neither an id nor a block request for, so it cannot tell that user "
                     "endpoint's blocks from the session's own, and a release could cancel the very pool it keeps. "
                     "stop_endpoint(handoffs=\"cancel\") releases them all.{backstop} The login endpoint stays online "
                     "for reuse."),
    # a command of ours still out on an endpoint that reads offline: nothing was released (`_offline_with_commands`)
    "offline_commands": ("Spend is NOT confirmed stopped, and nothing was released: the login endpoint reads OFFLINE, "
                         "so no cancel can be dispatched through it, and {what} may still be running on a block "
                         "already submitted, which bills until {it} {ends} — at the latest at the block's walltime "
                         "and the " + resources.ALLOWANCE_WORDS + "."
                         "{cancel} Do not call stop_endpoint again while it is offline: once it is back online, a stop "
                         "asks the service about {them} again. connect_facility stands the endpoint up afresh."),
    # the release could not be sent (the endpoint reads offline: ORPHANED), and a task of ours may still be queued there
    # (`_orphaned_stop`): it starts no block while the endpoint is offline, and can once this same endpoint runs again.
    # What to do NOW (teardown_endpoint, over SSH), what would let it bill (a restart), then what to do after a restart
    "offline_queued": ("Spend is NOT confirmed stopped: the login endpoint reads OFFLINE, so the cancel cannot be "
                       "dispatched through it (ORPHANED), and {what}. While the endpoint is offline nothing starts a "
                       "block for {it}, so the scheduler's queue holds none for {it} yet; once this same endpoint runs "
                       "again it can start a billed block to run {it}, and connect_facility to this facility restarts "
                       "it.{job} To end {it} now, teardown_endpoint works over SSH while the endpoint is offline: it "
                       "deletes the endpoint, which ends {it} (the user's call). Do not call stop_endpoint again while "
                       "it is offline. If the endpoint comes back first, a stop cancels what it finds and looks "
                       "again, and the user can find such a block with `{listing}` and end it by its job id with "
                       "`{cancel}`, in their own terminal on the facility."),
    # the release could not look: the login release channel was cold (it is warming)
    "channel_cold": ("{detail}. Spend is NOT confirmed stopped — the login release channel was cold. Call "
                     "stop_endpoint again in a few seconds (the channel is warming) to confirm the cancel.{backstop} "
                     "The login endpoint stays online for reuse."),
}


def _unconfirmed_notice(reason: str, **words: object) -> str:
    """The `draining` notice for `reason` (a key of `_UNCONFIRMED`), its words filled in."""
    return _UNCONFIRMED[reason].format(**words)


def _draining(app: AppCtx, eid: str, notice: str) -> EndpointStatus:
    """A stop's `draining` answer: spend is NOT confirmed stopped, and `notice` says why and what to do."""
    return EndpointStatus(status="draining", block_state="cold", endpoint_id=eid, notice=notice)


def _backstop(app: AppCtx, pending: list[SentCheck], store_problem: str | None) -> str:
    """What may still end the block after a release that was not confirmed. Idle-release (min_blocks=0) ends a block
    after its idle window — or, if that is skipped (S6: after an external cancel), at its user endpoint's exit, at the
    latest its walltime — ONLY while no task of ours is outstanding there: never offered as the backstop while one may
    be queued (it is named instead), nor while the record of our tasks cannot be trusted."""
    if pending:
        what, plural = _check_words(pending, queue_word(app))
        return (f" {what} {'are' if plural else 'is'} also not seen to finish, and the endpoint can start a block "
                "to run " + ("them" if plural else "it") + ": idle-release does not end that.")
    if store_problem:
        return _store_problem_note(store_problem)
    return (" No task of hpc-bridge's is queued there, so idle-release (min_blocks=0) ends the block "
            f"{_idle_window_text(app)} after its last task{_skipped_end(app)}.")


def _answered_since(rt: ShapeRuntime | None, since: float | None) -> bool:
    """A worker answered a check on this shape at or after `since` (monotonic; None: no confirmed release): the block it
    ran on came up after that cancel began, so it may still be up. Read from the shape's last confirmation, and from a
    check that answered after its caller stopped waiting (`canary_answer`, not read yet)."""
    if rt is None or since is None:
        return False
    if rt.block.warm_confirmed_at is not None and rt.block.warm_confirmed_at >= since:
        return True
    late = getattr(rt.runner, "canary_answer", lambda: None)() if rt.runner is not None else None
    return late is not None and late.answered_at is not None and late.answered_at >= since


# How often a stop that waits for our checks looks again: each look is a release (cancelling whatever pilot landed) and
# a lookup of each check.
_SETTLE_STEP_S = 10.0
# Kept back from the call's budget while waiting: one more release and one more round of lookups.
_SETTLE_RESERVE_S = 40.0
_sleep = asyncio.sleep  # indirection so tests can run the settle loop without waiting
# The detail of a release that this call's budget cut short.
_OUT_OF_TIME = "cancel not confirmed (this call ran out of time before the scheduler answered)"


class _Settled(NamedTuple):
    confirmed: bool               # the last release was confirmed
    detail: str                   # every job cancelled on the way, or the last attempt's words
    states: list[warmth.CheckState]
    ran: bool                     # a check ran during the stop (a block came up for it): it was cancelled after
    released_at: float | None     # when the last confirmed release began (monotonic)


async def _acquire_within(app: AppCtx, deadline: float) -> bool:
    """Take app.lock, waiting no later than `deadline` (monotonic): another operation can hold it for long (a bring-up
    over SSH, a provisioning call), and the stop must answer within its budget. A free lock is taken at once, even
    with no time left (its final locked step must still run). True: the caller holds it now."""
    if not app.lock.locked():
        await app.lock.acquire()  # free: no suspension, so nothing can take it in between
        return True
    try:
        await asyncio.wait_for(app.lock.acquire(), timeout=max(0.5, deadline - time.monotonic()))
    except TimeoutError:
        return False
    return True


def _lock_busy_status(app: AppCtx, eid: str, *, released: str | None) -> EndpointStatus:
    """The stop could not take the endpoint within its budget: another hpc-bridge operation holds it. Nothing is
    confirmed — `released`: what this stop's cancel did before that."""
    head = f"compute block released over AMQP ({released}), but " if released else ""
    return _draining(app, eid, _unconfirmed_notice("lock_busy", head=head))


async def _gone_within(app: AppCtx, deadline: float) -> bool:
    """`_endpoint_gone`, within the stop's budget (out of time: not known gone — the honest `draining` follows)."""
    try:
        return await asyncio.wait_for(_endpoint_gone(app), timeout=max(0.01, deadline - time.monotonic()))
    except TimeoutError:
        return False


async def _lost_command_refusal(app: AppCtx, eid: str, checks: list[SentCheck], fresh: bool,
                                deadline: float) -> EndpointStatus | None:
    """A command of ours whose result the client lost (its future failed on the client's side alone) that the SERVICE
    says is still queued or running: like a live task, releasing the block would not end it — the endpoint starts
    another block to run it, and spend continues after a false `down` — so the stop refuses, naming it. Only on that
    answer: one whose state cannot be read (no client yet after a restart — the release builds the login runner that
    looks it up —, or a record the service no longer returns) never blocks a stop: the stop releases, and names it in
    its `draining` while it cannot be read. Nor does one past its ceiling (`SentCheck.ceiling_at`: killed at its
    walltime once running, plus the grace a queued one gets). The ones that hold it (`warmth._lost_commands`) are the
    ones the D9 note and the block's clock read too (`warmth._lost_commands_on`), with the record's rows another
    process left. None: nothing holds the stop.

    With any command of ours still out — not seen ended, inside its ceiling or past it — on an endpoint whose manager
    reads offline (`_gone_within`; a status that cannot be read is not offline), nothing is released either: no cancel
    can be dispatched through it (a release queued there runs once it is back, maybe under the command), and refusing
    until the ceiling only loops. It answers `draining`, spend NOT stopped, naming the command and what ends it
    (`_offline_with_commands`), the shape and its clock left as a refusal leaves them (review round 1 of the
    lost-command follow-up: one offline read had let the stop release under a running command and bank the block to
    now; offline throughout, it answered `down` with spend not stopped)."""
    cmds = [c for c in checks if c.what == "command" and warmth._check_key(c) not in app.resolved_checks]
    if not cmds:
        return None
    states = await warmth._check_states(cmds, _lookup_client(app),
                                        min(warmth._LOOKUP_TIMEOUT_S, deadline - time.monotonic()),
                                        known=app.resolved_checks, drop_no_id=fresh)
    out = [c for c, st in zip(cmds, states, strict=True) if st not in ("ok", "failed", "unsent")]
    if out and await _gone_within(app, deadline):
        return _offline_with_commands(app, eid, out)
    holding = {id(c) for c in warmth._lost_commands(app, out)}       # inside their ceiling
    live = [c for c, st in zip(cmds, states, strict=True) if st == "pending" and id(c) in holding]
    if not live:
        return None
    what, plural = _check_words(live, queue_word(app))
    it = "them" if plural else "it"
    rt = app.shapes.get(DEFAULT_SHAPE)
    return EndpointStatus(
        status="up", block_state="warm" if rt is not None else "cold", endpoint_id=eid,
        block_job_id=rt.block.job if rt is not None else None, spend_stopped=False,
        notice=(f"can't stop yet: {what} may still be running on the block. Releasing the block now would not end "
                f"{it} — the endpoint would start another block to run {it} and spend would continue after a false "
                f"'down'. {'Their results' if plural else 'Its result'} cannot be fetched (poll_task cannot return "
                f"{it}): call stop_endpoint again once {'they have' if plural else 'it has'} had time to finish, or "
                f"teardown_endpoint ends {it} now (the user's call)."),
    )


def _offline_with_commands(app: AppCtx, eid: str, cmds: list[SentCheck]) -> EndpointStatus:
    """The stop's answer with commands of ours still out on an endpoint that reads offline (`_lost_command_refusal`):
    `draining`, spend NOT stopped, nothing released. What ends it is the commands' own end, or the user's cancel of the
    block's job where the record names one; the block stays as it was (its shape, and its clock running)."""
    rt = app.shapes.get(DEFAULT_SHAPE)
    job = rt.block.job if rt is not None else None
    what, plural = _check_words(cmds, queue_word(app))
    cancel = (f" The user can end that block now with {warmth._cancel_words(job, jobmode.scheduler_of(app))}."
              if job else "")
    st = _draining(app, eid, _unconfirmed_notice(
        "offline_commands", what=what, it="they" if plural else "it", ends="end" if plural else "ends",
        them="them" if plural else "it", cancel=cancel))
    st.block_state = "warm" if rt is not None else "cold"
    st.block_job_id, st.spend_stopped = job, False
    return st


def _store_problem_note(problem: str | None) -> str:
    """The sentence a stop adds when the record of our checks on disk cannot be trusted (state.SentCheckStore)."""
    if not problem:
        return ""
    return (f" hpc-bridge's record of the checks it sent to this endpoint cannot be trusted — {problem} — so a check "
            "still queued there may go unseen; teardown_endpoint ends every one of them (the user's call).")


def _lookup_client(app: AppCtx) -> Any:
    """An SDK Client to look up a task read back from disk (it has none of its own): any runner of this binding's —
    the login shape's first, which the release itself just used."""
    for name in ("login", DEFAULT_SHAPE):
        runner = getattr(app.shapes.get(name), "runner", None)
        client = getattr(runner, "task_client", lambda: None)() if runner is not None else None
        if client is not None:
            return client
    return None


async def _bounded_release(app: AppCtx, eid: str, run_login: Any, deadline: float) -> tuple[bool, str]:
    """One release, within what is left of the call's budget."""
    left = deadline - time.monotonic()
    if left <= 0:
        return False, _OUT_OF_TIME
    try:
        return await asyncio.wait_for(scheduler_ops._release_blocks_over_login(app, eid, run_login), timeout=left)
    except TimeoutError:
        return False, _OUT_OF_TIME


async def _release_until_settled(app: AppCtx, eid: str, checks: list[SentCheck], wait_s: float,
                                 deadline: float, *, fresh: bool = False) -> _Settled:
    """Release this endpoint's blocks, and — for up to `wait_s` while a task of ours is still queued — release again
    and look again every `_SETTLE_STEP_S`: a pilot that lands is cancelled, and a fresh user endpoint whose first pilot
    was cancelled (or died) gives our check up. A check that RAN meanwhile ran on a block that came up for it: one more
    release cancels that block. Everything — releases and lookups — within the call's `deadline`."""
    run_login = _login_runner(app)
    wait_until = min(time.monotonic() + wait_s, deadline - _SETTLE_RESERVE_S)
    cancelled: list[str] = []
    ran = False
    released_at: float | None = None
    while True:
        began = time.monotonic()
        confirmed, detail = await _bounded_release(app, eid, run_login, deadline)
        if confirmed:
            released_at = began
        cancelled += [j for j in scheduler_ops._released_jobs(detail) if j not in cancelled]
        states = await warmth._check_states(checks, _lookup_client(app),
                                            min(warmth._LOOKUP_TIMEOUT_S, deadline - time.monotonic()),
                                            known=app.resolved_checks, drop_no_id=fresh)
        ran = ran or "ok" in states
        if not confirmed or not any(st in ("pending", "unknown") for st in states) or time.monotonic() >= wait_until:
            break
        await _sleep(min(_SETTLE_STEP_S, max(0.0, wait_until - time.monotonic())))
    if ran and confirmed:  # a block came up for a check during the stop: it ran it, and is cancelled now
        began = time.monotonic()
        confirmed, detail = await _bounded_release(app, eid, run_login, deadline)
        if confirmed:
            released_at = began
        cancelled += [j for j in scheduler_ops._released_jobs(detail) if j not in cancelled]
    if confirmed:
        detail = f"released {' '.join(cancelled)}" if cancelled else "released none"
    return _Settled(confirmed, detail, states, ran, released_at)


# One look at the login node for checks the service still lists as queued (`_settle_by_evidence`): at most this long,
# only with at least `_EVIDENCE_MIN_S` of it to spend (the command takes two samples `scheduler_ops._EVIDENCE_GAP_S`
# apart), and never into the last `_EVIDENCE_RESERVE_S` of the call's budget (its final locked step and the answer).
_EVIDENCE_TIMEOUT_S = 25.0
_EVIDENCE_MIN_S = 10.0
_EVIDENCE_RESERVE_S = 10.0


async def _settle_by_evidence(app: AppCtx, eid: str, checks: list[SentCheck], states: list[warmth.CheckState],
                              deadline: float) -> tuple[list[warmth.CheckState], dict[str, scheduler_ops.UepEvidence],
                                                        str | None]:
    """The checks a stop's wait left `pending` (or `unknown`), read on the login node: a check is `lost` when its own
    compute user endpoint received it and failed it with bad state, and that user endpoint has stopped for good —
    gone, and its manager neither reviving nor restarting it (scheduler_ops: what the evidence rules out, and how). The
    service lists such a check as queued only because that endpoint's report of its failure never left
    (globus-compute-endpoint 4.18 stops its result publisher without blocking, right after bad state). Nothing else
    changes a state.

    Only when EVERY task still waiting is a check the service registered (a task id first seen here at a known time)
    that names its block request. Otherwise nothing can make this stop `down`, so nothing is run: a command whose result
    the client lost runs the user's work — whatever its user endpoint's fate, a stop must not say it ended (the stop
    names it, and teardown_endpoint ends it); a check with no block request (an endpoint configured before this change,
    an older record) has no user endpoint to find; and one with no task id may still be on its way to the service,
    where it would have the manager start that user endpoint again. The checks are dated by when their task id was
    first seen (`SentCheck.taken_at`), never by the submit, which only queues them in the SDK. One command for all of
    them over the free login shape (AMQP, no SSH), bounded by what is left of the call's budget; a stop's wait need not
    have run first — the command itself asks that each check be old enough (`scheduler_ops._EVIDENCE_SETTLED_S`), so a
    short `HPC_BRIDGE_STOP_CHECK_WAIT_S` does not loosen it. An age is measured on this process's monotonic clock from
    when the task id was seen here (`SentCheck.taken_mono`), else — read back from disk — on the wall clock.

    What it still takes on trust, from the Globus Compute service: a wrong `down` would need BOTH the service
    delivering the task to that user endpoint's queue more than about a second after returning its task id (so it could
    arrive while that endpoint quiesced, and not be acked) AND its start request reaching the manager more than 35 s
    late (so the restart it causes comes after this look). The caller looks only where a new life starts no block by
    itself (`init_blocks` 0), so a restart without our task bills nothing. Returns the states, each check's evidence by
    its key, and why the evidence settled nothing (None: not looked, or all settled)."""
    waiting = [c for c, st in zip(checks, states, strict=True) if st in ("pending", "unknown")]
    if not waiting or any(c.what != "check" or c.block is None or c.tid is None or c.taken_at is None
                          for c in waiting):
        return states, {}, None
    budget = min(_EVIDENCE_TIMEOUT_S, deadline - time.monotonic() - _EVIDENCE_RESERVE_S)
    if budget < _EVIDENCE_MIN_S:
        return states, {}, "this stop had no time left to look"
    # each check's age, read BEFORE the command is sent: the login node's clock is read after it, so the check is
    # never placed earlier on it than the service took it
    now, mono = time.time(), time.monotonic()
    wanted = [(warmth._check_key(c), c.block, (mono - c.taken_mono) if c.taken_mono is not None else (now - c.taken_at))
              for c in waiting if c.block is not None and c.taken_at is not None]
    try:
        cmd = scheduler_ops._uep_evidence_cmd(eid, [b for _, b, _ in wanted])
    except ValueError:  # an endpoint id that is not a UUID: no command is built from it
        return states, {}, None
    try:
        out = await asyncio.wait_for(_login_runner(app)(cmd), timeout=budget)
    except TimeoutError:
        return states, {}, "the login node did not answer in time"
    if out.phase != "complete" or out.exit_code != 0:
        return states, {}, "the login channel was cold or busy"
    found = scheduler_ops._read_uep_evidence(out.stdout or "", eid, wanted)
    new = [("lost" if st in ("pending", "unknown") and (ev := found.get(warmth._check_key(c))) is not None and ev.lost
            else st) for c, st in zip(checks, states, strict=True)]
    why = next((ev.why for ev in found.values() if not ev.lost), None)
    return new, found, why


def _orphaned_stop(app: AppCtx, eid: str, pending: list[SentCheck], *, unknown: bool = False,
                   store_problem: str | None = None, job: str | None = None) -> EndpointStatus:
    """The login endpoint is OFFLINE/gone (the #44 liveness check poll_task got, applied here — found in review): "call
    again in a few seconds" would loop forever. A block whose manager is gone exits on its own (workers lose their
    manager). Our tasks are KEPT (in memory and on disk): an OFFLINE status can be transient, and a task of ours still
    queued there can start a block once the endpoint is back — a later stop sees it.

    So `down` only as a confirmed release's is: no task of ours `pending` (not known resolved; `unknown`: one's state
    could not be read), the record of them trusted (`store_problem`) and no batch submit of unknown fate
    (`batch.unknown_note`). Otherwise `draining` (`offline_queued`): what may still start a block, that nothing starts
    one while the endpoint is offline and a restart of it (connect_facility) is what would, that teardown_endpoint ends
    it now (over SSH), and how the user finds such a block and ends it by its job id once the endpoint is back. `job`:
    the bound block's scheduler job, read before the release dropped its shape — named once, with the user's own check
    and cancel of it, as `_offline_with_commands` names it. `spend_stopped` false while a task of ours is pending there
    (its state unread included: the side that errs high), else None (the record or a batch submit leaves it unknown).
    Follow-ups 2026-12-06: it answered `down` with a check of ours queued on the offline endpoint."""
    queued: list[str] = []
    plural = False
    if pending:
        what, plural = _check_words(pending, queue_word(app))
        where = "queued or running" if any(c.what == "command" for c in pending) else "queued"
        is_ = "may still be" if unknown else ("are still" if plural else "is still")
        read = f" ({'their' if plural else 'its'} state could not be read from the service)" if unknown else ""
        queued.append(f"{what} {is_} {where} there{read}")
    if store_problem:
        queued.append(f"hpc-bridge's record of the checks it sent to this endpoint cannot be trusted — {store_problem} "
                      "— so a check of an earlier session may still be queued there")
    if (unknown_batch := batch.unknown_note(app)) is not None:
        queued.append(unknown_batch)
    if not queued:
        return EndpointStatus(
            status="down", block_state="cold", endpoint_id=eid,
            notice=("the login endpoint is OFFLINE — the cancel cannot be dispatched through it (ORPHANED). "
                    "A block without its manager exits on its own; nothing is spending through hpc-bridge, and no "
                    "task of ours is queued there. Do not call stop_endpoint again while it is offline; "
                    "connect_facility stands the endpoint up afresh."),
        )
    cancel, check, by_user = _scheduler_cmds(jobmode.scheduler_of(app))
    on_record = (f" The block hpc-bridge started there before, job {job}, may still be listed: the user checks it with "
                 f"`{check.format(job=job)}` and ends it with `{cancel.format(job=job)}` in their own terminal on the "
                 "facility." if job else "")
    st = _draining(app, eid, _unconfirmed_notice(
        "offline_queued", what="; and ".join(queued),
        it="them" if plural or len(queued) > 1 or unknown_batch is not None else "it", job=on_record,
        listing=by_user.format(user="$USER"), cancel=cancel.format(job="<job>")))
    st.block_job_id = job
    st.spend_stopped = False if pending else None
    return st


@_fills_spend
async def stop_endpoint(ctx: Context, jobs: Literal["cancel", "keep"] | None = None,
                        handoffs: Literal["cancel", "keep"] | None = None,
                        campaigns: Literal["cancel", "keep"] | None = None,
                        swarms: Literal["cancel", "keep"] | None = None) -> EndpointStatus:
    """Stop spending on the HPC compute block. On an endpoint hpc-bridge stood up over SSH it cancels the billed
    scheduler block over the login endpoint (no SSH) and **leaves the login-node endpoint online** so a later
    reconnect reuses it with zero SSH — "stop" means stop spending, not tear the endpoint down; `down` (with
    `spend_stopped` true) means nothing of ours is left to bill there — the cancel was confirmed (or there was nothing
    to cancel) and no check of hpc-bridge's can still start a block (none is queued; or the service still lists one,
    but its user endpoint shut down for good, which the notice says) — and `draining` that this is not confirmed yet:
    the cancel was not confirmed, or such a check is still queued and the endpoint can start a block to run it.
    Call it again when its notice says; a check that stays queued ends with teardown_endpoint. On a facility multi-user
    endpoint NO cancel is issued (hpc-bridge has no cancel channel there): it stops submitting and answers `draining`,
    which is final, naming the block's scheduler job (`block_job_id`), the latest it can bill until, and the command
    the user runs to end it now — relay those; do not check from here afterwards. Call when you're done with a
    compute block. In a new session with nothing connected yet it still works: it releases the blocks an earlier
    session of hpc-bridge left running (from hpc-bridge's own record, checked against the scheduler), with the same
    `down` / `draining` meaning.

    Jobs (submit_job's, or hand submits it adopted) that can still bill make a stop ASK first: it answers
    `needs_confirmation`, names each job (`jobs`) and does nothing. Ask the user, then call stop_endpoint(jobs="cancel")
    — cancel them too (`down` only once the scheduler lists none) — or stop_endpoint(jobs="keep") — release only the
    endpoint's blocks and leave the jobs running under their envelope and deadline (`draining`, naming how to end
    them). Either way nothing new is admitted afterwards.

    A handoff of this endpoint (export_handoff) that is unexpired makes a stop on an endpoint hpc-bridge stood up ASK
    first too (`handoffs` names each, with its expiry): stop_endpoint(handoffs="cancel") cancels the consumer's blocks
    as well and ends the handoff; stop_endpoint(handoffs="keep") releases only this session's block and leaves the
    consumer's user endpoint running (`draining`, naming it). On a facility endpoint the stop only names the handoff
    and its release.

    A campaign of this endpoint (open_campaign) that can still bill makes a stop ASK first too, naming each:
    stop_endpoint(campaigns="cancel") aborts each campaign (its own pool's user endpoint and blocks) and stops;
    stop_endpoint(campaigns="keep") releases only the session's block and leaves each campaign's pool running what it
    has out — it admits nothing more (`draining`, naming it). A swarm (open_swarm) whose job can still bill makes it
    ask too: swarms="cancel" ends its job; swarms="keep" leaves it running to its deadline (`draining`).

    With more than one kind live it asks about every one in ONE question and does nothing until every answer is in:
    send them all in one call, as its notice names it (stop_endpoint(jobs=…, campaigns=…))."""
    app = ctx.request_context.lifespan_context

    async def stopped() -> EndpointStatus:
        t0, began = time.monotonic(), time.time()
        st = await _stop_endpoint(app, jobs, handoffs, campaigns, swarms, agent=resolve_agent(ctx))
        if st.status not in ("down", "draining"):
            return st
        # what the stop LEAVES on the login node (the endpoint stays there for reuse), from one fresh read there: the
        # agent says it as measured, never "a small process" (the value-study pilot, 2026-12-16) — within what is left
        # of the stop's own budget, else what is held (review round 1 of #386, F2)
        left_s = STOP_BUDGET_S - (time.monotonic() - t0) - 5.0
        if left_s < 1.0:
            return await _with_footprint(app, st, left=True, wait=False, since=began)
        return await _with_footprint(app, st, left=True, fresh=True, bound=min(FOOTPRINT_WAIT_S, left_s),
                                     since=began)

    # with the reach tools off, reach work another session left open is named after the answer (hpc_bridge.reach)
    return with_open_work(app, await _heartbeat(ctx, stopped(), "stop_endpoint", state=_doing("releasing the block")))


@_fills_spend
async def _teardown_endpoint(app: AppCtx, jobs: str | None = None, handoffs: str | None = None,
                             campaigns: str | None = None, swarms: str | None = None,
                             agent: Agent = IMPLICIT) -> EndpointStatus:
    """teardown_endpoint (`_teardown_once`); a question it comes back with names the whole call (`_whole_call`).
    While another counted tool call is in flight it answers busy and changes nothing; from its check to its end, a
    counted call that starts is refused (jobs.rebind_guard) — except a call that only confirms a teardown already under
    way (`_awaits_teardown`: it awaits that task and starts nothing). Its own ops in the background are not counted:
    one that outlives its call's wait (`tearing_down`) clears the endpoint later, after the guard is released."""
    if _awaits_teardown(app):
        st = await _teardown_once(app, jobs, handoffs, campaigns, swarms, agent=agent)
    else:
        with jobmode.rebind_guard(app, "teardown_endpoint", "") as other:
            if other is not None:
                if app.state.endpoint_id is not None:   # it would tear one down: new calls are held off meanwhile
                    jobmode.hold_new_calls(app, "teardown_endpoint", "")
                return _in_flight_status(app, other, "Nothing was torn down")
            st = await _teardown_once(app, jobs, handoffs, campaigns, swarms, agent=agent)
    await stewards.close_ended(app, budget_s=STEWARD_CLOSE_S)   # what the teardown ended: its stewards' mailboxes
    return _whole_call(st, "teardown", {"jobs": jobs, "handoffs": handoffs, "campaigns": campaigns, "swarms": swarms})


def _torn_down(app: AppCtx) -> None:
    """A teardown's (or a facility endpoint's detach's) state clear: every shape dropped, its spend banked
    (`_drop_all_shapes`), and the block yeses a re-bind held off (`AppCtx.yes_for`): nothing of the endpoint they were
    for is left (review round 2 of #380, F3). Callers hold app.lock."""
    _drop_all_shapes(app, bank=True)
    app.yes_for.clear()


def _awaits_teardown(app: AppCtx) -> bool:
    """A teardown call now only awaits the teardown under way (or takes its unseen result: `_replayable_teardown`) and
    starts nothing — `_teardown_once`'s first branch, read the same way."""
    task = app.teardown_task
    return task is not None and (not task.done() or _replayable_teardown(app, task))


async def _teardown_once(app: AppCtx, jobs: str | None = None, handoffs: str | None = None,
                         campaigns: str | None = None, swarms: str | None = None,
                         agent: Agent = IMPLICIT) -> EndpointStatus:
    """One teardown: its answers checked by name; a teardown under way is awaited, never asked about again — one that
    finished for another endpoint (or a code gate since answered: `_replayable_teardown`) is cleared and this call
    asks (the branch's review round 2: it had started a new teardown of what is bound now, unasked); with nothing
    bound, what can still bill named (`_teardown_unbound`); else ONE read-only ask first — the stop's
    (`_stop_question`), Jobs-mode jobs included — of the endpoint bound when it was called, and then it acts on that
    endpoint alone (`_Act`: that endpoint, one deadline for all it does before it claims it, and what it did): a
    re-bind since is refused (`_teardown_rebound`), a kind that turned up since the ask is asked about while nothing
    has been done (`_teardown_late`), then the swarms, then the rest (`_teardown_endpoint_rest`)."""
    given = {"jobs": jobs, "handoffs": handoffs, "campaigns": campaigns, "swarms": swarms}
    if (bad := _bad_answer(app, "teardown", given)) is not None:
        return bad
    task = app.teardown_task
    if task is not None and task.done() and not _replayable_teardown(app, task):
        app.teardown_task = None   # a stale result no call saw: not this endpoint's, so never a reason to skip the ask
    if app.teardown_task is not None:
        return await _teardown_endpoint_rest(app, jobs, handoffs, campaigns)   # awaits it, and starts nothing new
    if app.state.endpoint_id is None:   # nothing to tear down: what can still bill, named; a store we seeded, removed
        st = _teardown_unbound(app, await _teardown_endpoint_rest(app, jobs, handoffs, campaigns), agent)
        return await _teardown_seeded_store(app, st)
    if (_has_login_shape(app) and app.login_flow is not None
            and await asyncio.to_thread(app.login_flow.login_required)):
        # no Globus login stored: its release and its reads ride Globus Compute — so admission stops, and nothing else
        # is done (never a manager stopped and deleted behind a block release that could not be sent). A facility
        # endpoint's teardown is local (a detach), and runs as ever
        async with app.lock:
            batch.pause_all(app, "teardown_endpoint was called: admission stops before anything is released")
            state = _standing_block(app, DEFAULT_SHAPE)
            rt = app.shapes.get(DEFAULT_SHAPE)
        st = _teardown_failed(app, app.state.endpoint_id, NO_LOGIN)
        st.block_state, st.block_job_id = state, _standing_job(rt)
        return st
    act = _Act(eid=app.state.endpoint_id, facility=app.facility, deadline=0.0, agent=agent)   # what it asks about
    if (ask := await _stop_question(app, "teardown", given, agent)) is not None:
        return ask   # nothing was changed: the one call that carries every answer tears down
    if act.moved(app):
        return _teardown_rebound(app, act)   # re-bound during the ask's read: nothing done, and nothing asked of it
    if (late := _teardown_late(app, handoffs, campaigns)) is not None:
        return late   # it turned up during the ask's read: nothing has been done yet, so this is a question
    act.deadline = time.monotonic() + TEARDOWN_ACT_S
    q, kept, cancelled, act.short = await _swarms_for_stop(app, swarms, "teardown", agent, deadline=act.deadline,
                                                           act=act)
    if q is not None:
        return q   # a swarm that turned up since the ask: nothing has been done yet
    act.settled = {r["id"] for r in kept + cancelled}
    waiting = swarm_sched.close_waiting(app, {act.eid}, "teardown")   # nothing more starts there
    st = await _teardown_endpoint_rest(app, jobs, handoffs, campaigns, act=act)
    st = _after_swarms(app, st, kept, cancelled) if (kept or cancelled) else st
    return _after_waiting(st, waiting, agent, "teardown")


TEARDOWN_ACT_S = 180.0   # what a teardown does before it claims its endpoint (its cancels and their waits), at most:
                         # with the claim's own wait (config.teardown_wait_s) after it, one tool call's ~300 s


class _Rebound(Exception):
    """The session was re-bound while a teardown acted (`_Act.check`): it does nothing more, and its answer says what it
    did (`_teardown_rebound`)."""


@dataclasses.dataclass
class _Act:
    """A teardown that acts, on the endpoint it asked about: that endpoint and facility, snapshotted before its ask — a
    parallel connect_facility that re-binds the session meanwhile is never acted on in its place (the branch's review
    rounds 1 and 2: a re-bind during the cancel's awaits was claimed, then the new endpoint's campaign aborted) — ONE
    deadline for all it does before the claim (`left`), and what it did (`did`, said by any refusal after it).
    `agent`: the caller (whose swarms it settles); `settled`: the swarms it kept or ended; `short`: those it was asked
    to end and did not reach (a re-bind came first: its refusal names them, review round 3)."""
    eid: str
    facility: Any
    deadline: float
    agent: Agent = IMPLICIT
    settled: set[str] = dataclasses.field(default_factory=set)
    did: list[str] = dataclasses.field(default_factory=list)
    short: list[dict] = dataclasses.field(default_factory=list)

    def left(self, cap: float) -> float:
        return max(0.5, min(cap, self.deadline - time.monotonic()))

    def moved(self, app: AppCtx) -> bool:
        """Whether the session is bound to another endpoint or facility than the one this teardown asked about."""
        return app.state.endpoint_id != self.eid or app.facility is not self.facility

    def check(self, app: AppCtx) -> None:
        """Before each thing it does, after every await: never act on an endpoint it did not ask about."""
        if self.moved(app):
            raise _Rebound


# What a teardown may claim (`_teardown_endpoint_blocks` checks it inside its lock): the endpoint of the act that asked
# about it (`_Act`), or nothing new (`_AWAIT_ONLY`: a call that asked nothing awaits a teardown under way, and starts
# none) — this call's context alone, as the release's keep scope rides its stop's (scheduler_ops.RELEASE_KEEP)
_AWAIT_ONLY = "await"
_TEARDOWN_OF: ContextVar[_Act | str | None] = ContextVar("hpc_bridge_teardown_of", default=None)


def _teardown_late(app: AppCtx, handoffs: str | None, campaigns: str | None) -> EndpointStatus | None:
    """A handoff or a campaign of this endpoint the teardown's answers do not end ("cancel") — one that turned up during
    its ask's read — asked about before anything is done (its question's "Nothing was done" is true then)."""
    if not _has_login_shape(app):
        return None
    if handoffs != "cancel" and (items := handoff.live(app)):
        return handoff.question(app, items, op="teardown")
    if campaigns != "cancel" and (camps := poolmode.live(app)):
        return poolmode.stop_question(app, camps, op="teardown")
    return None


def _teardown_unbound(app: AppCtx, st: EndpointStatus, agent: Agent) -> EndpointStatus:
    """A teardown with nothing bound tears nothing down ("no endpoint was up"), but is never `down` while work of ours
    can still bill (the branch's review round 1): the caller's own swarms, wherever they run, and every block
    hpc-bridge's record names (`earlier.on_record`: an earlier session's, unverified) are named with the call that ends
    them — stop_endpoint, which reaches recorded endpoints with nothing bound, or the coordinator's cancel("swm-…"). It
    ends none of them. (Its Jobs-mode jobs: `jobs.after_teardown`.)"""
    if st.status != "down" and st.status != "draining":
        return st
    rows = swarm_sched.for_stop(app, agent)   # nothing bound: the caller's own
    blocks, problem = earlier.on_record(app)
    words: list[str] = []
    if rows:
        st.swarms = [swarm_sched.info_of(r) for r in rows]
        named = ", ".join(f"{r['id']} (job {_swarm_native(app, r) or 'being submitted'} on {r.get('facility')})"
                          for r in rows)
        ends = [f'cancel("{r["id"]}")' for r in rows if agent.name and swarm_sched._coordinator(r) == agent.name]
        words.append(f"A swarm of yours can still bill: {named}. A teardown with nothing bound ends none: "
                     + (f"{' or '.join(ends)} ends it, or " if ends else "") + 'stop_endpoint(swarms="cancel").')
    if blocks:
        words.append(_earlier_teardown_unbound(blocks))
        st.block_job_id = st.block_job_id or next((b.job for b in blocks if b.job), None)
    if problem is not None:
        words.append(_earlier_unread_stop(problem))
    if not words:
        return st
    st.status = "draining"
    st.spend_stopped = False if rows or st.spend_stopped is False else None   # a swarm's job bills; a record: unread
    lead = (st.notice or "").strip()
    st.notice = " ".join([lead + ("" if not lead or lead.endswith(".") else ".")] + words).strip()
    return st


async def _teardown_seeded_store(app: AppCtx, st: EndpointStatus) -> EndpointStatus:
    """A teardown with no endpoint bound (#219): a first bring-up that failed after it seeded the login node's token
    store left that store there (a refresh token: a bearer credential), and no endpoint's teardown would remove it.
    Where the bound facility's record says hpc-bridge placed it, it is removed as a teardown removes it (the facility's
    `remove_seeded_store`: never while any endpoint in that home has a pid file, never a store the record does not say
    is ours), and the answer says what was removed, or why not. Its SSH waits behind the bound teardown's gate
    (`_login_gate`): on a one-time-code facility with its sign-in closed, the user's own terminal first, and no login is
    sent. Under the session's lock, as a bring-up runs: none can seed or reuse the store meanwhile. Nothing bills either
    way, so the status is the teardown's."""
    remove = getattr(app.facility, "remove_seeded_store", None)
    seeded = getattr(app.facility, "seeded_store", None)
    if remove is None or seeded is None or st.status not in ("down", "draining"):
        return st
    host = getattr(app.facility, "alias", None) or "the login node"
    report: dict | None
    async with app.lock:
        if app.state.endpoint_id is not None or app.teardown_task is not None:
            return st   # an endpoint came up meanwhile: the store is its own now, and its teardown removes it
        try:
            ours = seeded()   # local: no SSH, and no sign-in asked for, unless there is a store of ours to remove
        except OSError as exc:
            report = {"unknown": str(exc)}
        else:
            if not ours:
                return st
            gate = await _login_gate(app, app.facility, app.machine)
            try:
                report = await remove() if gate is None else {"host": host, "gate": gate}
            except OSError as exc:
                report = {"unknown": str(exc)}
    if report is None:
        return st
    host = report.get("host") or host
    copy = f"The Globus token copy hpc-bridge placed on {host}"
    failed = (f"{copy} could NOT be removed ({{}}); hpc-bridge's record keeps it, so teardown_endpoint removes it once "
              "the login node answers.")
    if "unknown" in report:
        words = (f"Whether hpc-bridge placed a Globus token store on the login node is not known (its local record "
                 f"could not be read: {report['unknown']}), so none was removed — it may be the user's own.")
    elif "gate" in report:
        kind, said = report["gate"]
        words = (f"{copy} is still there: removing it needs an SSH connection to the login node, which is not open. "
                 f"{said}" if kind == "code" else failed.format(said))
    elif report.get("removed"):
        words = (f"{copy} (~/.globus_compute/storage.db) was removed: no globus-compute endpoint there had a pid file, "
                 "so no manager was using it.")
        if report.get("record_error"):
            words += f" But hpc-bridge's local record of it was not updated: {report['record_error']}."
    elif report.get("manager"):
        words = (f"{copy} was NOT removed: {report.get('error')}, so a globus-compute process may be running in that "
                 "home and using it (every endpoint there shares the store, and a live one touches its pid file every "
                 "15 s). If it is an endpoint's manager, a teardown of that endpoint stops it. If no globus-compute "
                 "process runs there (a stale pid file a killed worker left), remove that file, then call "
                 "teardown_endpoint again.")
    else:
        words = failed.format(report.get("error"))
    lead = (st.notice or "").strip()
    st.notice = " ".join([lead + ("" if not lead or lead.endswith(".") else ".")] + [words]).strip()
    return st


async def _teardown_endpoint_rest(app: AppCtx, jobs: str | None = None, handoffs: str | None = None,
                                  campaigns: str | None = None, *, act: _Act | None = None) -> EndpointStatus:
    """A teardown that acts (`act`: the endpoint it asked about, and its one deadline; None — nothing bound, or a
    teardown already under way — acts on nothing before the claim). It asked first, in one question
    (`_stop_question`), and acts only on the call that carries every answer. Our Jobs-mode jobs outlive the endpoint:
    jobs="cancel" ends them before it goes (`_teardown_cancel_jobs`: the cancel rides its login channel) — and when the
    cancel did not go to each of them, nothing is torn down (`jobs.cancel_refused`); jobs="keep" leaves them billing.
    On an endpoint hpc-bridge stood up, handoffs="cancel" ends each unexpired handoff and campaigns="cancel" aborts
    each campaign (a teardown ends their pools with the endpoint; "keep" is the stop's). A kind that turned up while it
    acted — one its answers do not end — is never ended unasked, nor asked about as if nothing had been done: nothing is
    torn down, and the answer says what was done (`_teardown_not_done`). Each act checks first that the session is
    still bound to the endpoint it asked about (`_Act.check`: after every await, the claim's lock included), or it does
    nothing more and says what it did (`_teardown_rebound`); what ends with no await before the claim — the handoffs,
    a facility endpoint's campaigns drained — goes after the last check of late work, so a refusal there never follows
    it unsaid (the branch's review round 2). Then the claim, of the endpoint it asked about alone, and the answer
    names each job of ours that can still bill (`_teardown_jobs`, `jobs.after_teardown`; never `down` while one does,
    nor while an approved hand submit is still open). With no `act` it starts no teardown: it awaits the one under
    way, or tears nothing down (`_AWAIT_ONLY`)."""
    cancel: jobmode.StopCancel | None = None
    ssh = _has_login_shape(app)
    try:
        if act is not None:
            act.check(app)   # re-bound since its swarms were settled
        if act is not None and jobs == "cancel":
            cancel = await _teardown_cancel_jobs(app, act)
            if cancel.failed or cancel.error:
                return jobmode.cancel_refused(app, cancel, eid=act.eid)
            if cancel.sent:
                natives = {j["id"]: j.get("native_id") for j in cancel.rows}
                act.did.append("the cancel went to Jobs-mode job(s) "
                               + ", ".join(f"{i} ({natives.get(i) or 'by its name'})" for i in cancel.sent))
        if act is not None and ssh and campaigns == "cancel":
            for c in poolmode.live(app):   # each its own act: never one of an endpoint bound since (review round 2)
                act.check(app)
                try:
                    await asyncio.wait_for(poolmode.stop_cancel(app, [c]), act.left(120.0))
                except TimeoutError:   # its pool ends with the endpoint all the same: the teardown stops every UEP
                    print("hpc-bridge: the teardown's campaign abort did not finish in its time", file=sys.stderr)
                act.did.append(f"campaign {c['id']} aborted")
        if act is not None and (no := _teardown_not_done(app, act, handoffs, campaigns)) is not None:
            return no
        # no await from here to the claim: what ends now is ended on the endpoint the last check found bound
        if act is not None and ssh and handoffs == "cancel" and (items := handoff.live(app)):
            handoff.drop_pending(app, items)
            handoff.end(items, "teardown_endpoint(handoffs=\"cancel\")")
            act.did.append(f"handoff(s) {handoff._named(items)} ended")
        # a facility endpoint's campaigns: drained before the detach, and named in its answer (phase 3b, fix round 1)
        fac_camps = poolmode.live(app) if act is not None and not ssh else []
        poolmode.stop_keep(app, fac_camps)
        if fac_camps and act is not None:
            act.did.append(f"campaign(s) {', '.join(c['id'] for c in fac_camps)} drained (nothing more is admitted)")
        # what the answer needs that the claim clears, read before it
        hands = jobmode.open_hands(app)
        reach = jobmode.reachable(app) or app.state.endpoint_id is None
        sched = jobmode.scheduler_of(app)
        no_cancel = ("a teardown of this endpoint was already under way" if app.teardown_task is not None else
                     "nothing is bound here — connect_facility to their facility first")
        jobs_ledger = _teardown_admission(app)
        claim = _TEARDOWN_OF.set(act if act is not None else _AWAIT_ONLY)
        try:
            st = await _teardown_endpoint_blocks(app)
        finally:
            _TEARDOWN_OF.reset(claim)
    except _Rebound:
        return _teardown_rebound(app, act)
    billing, unread = await _teardown_jobs(app, jobs_ledger)
    st = poolmode.after_stop_facility(app, st, fac_camps, campaigns) if fac_camps else st
    return jobmode.after_teardown(app, st, billing, unread, choice=jobs, cancel=cancel, no_cancel=no_cancel,
                                  open_hands=hands, reach=reach, sched=sched)


def _teardown_not_done(app: AppCtx, act: _Act, handoffs: str | None, campaigns: str | None) -> EndpointStatus | None:
    """Read again before the claim, with no await after it: work the teardown's answers do not end that turned up
    while it acted (a swarm not settled, a handoff or a campaign with no "cancel"), or a session re-bound meanwhile to
    another endpoint than the one it asked about (`act`: `_teardown_rebound`). Either way NOTHING is torn down — a
    teardown would end the late work unasked, or the wrong endpoint — and the answer says what this call did
    (`act.did`) and how to go on: never "Nothing was done" once it has acted (the branch's review round 1: a race guard
    asked after an abort, and a re-bind during the cancel was claimed). Its block as it is (`jobs.session_block`).
    None: the claim may go ahead."""
    if act.moved(app):
        return _teardown_rebound(app, act)
    done = (" This call had already done this: " + "; ".join(act.did) + "." if act.did else "")
    late = []
    ssh = _has_login_shape(app)
    if swarms_late := [r["id"] for r in swarm_sched.for_stop(app, act.agent) if r["id"] not in act.settled]:
        late.append(("swarms", f"swarm(s) {', '.join(swarms_late)}"))
    if ssh and handoffs != "cancel" and (items := handoff.live(app)):
        late.append(("handoffs", f"handoff(s) {handoff._named(items)}"))
    if ssh and campaigns != "cancel" and (camps := poolmode.live(app)):
        late.append(("campaigns", f"campaign(s) {'; '.join(c['id'] for c in camps)}"))
    if not late:
        return None
    kinds = ", ".join(k for k, _w in late)
    return EndpointStatus(status="up", endpoint_id=act.eid, spend_stopped=False, **jobmode.session_block(app, act.eid),
                          notice=(
        f"TEARDOWN NOT DONE — nothing was torn down: {'; '.join(w for _k, w in late)} turned up after this teardown's "
        f"question, so it was never asked about, and a teardown would end it unasked.{done} Ask the user about it, "
        f"then call teardown_endpoint again with an answer for {kinds} (\"cancel\" ends it with the endpoint), or "
        "stop_endpoint to keep it."))


def _teardown_rebound(app: AppCtx, act: _Act | None) -> EndpointStatus:
    """A teardown refused because what is bound now is not what it asked about: the session was re-bound while it
    acted (`act`, re-read after every await and in the claim's lock), or — a call that asked nothing (`act` None:
    nothing was bound, or a teardown was under way) — an endpoint is bound now that no question asked about. NOTHING
    is torn down: the answer says what this call did (`act.did`; its swarms, `_after_swarms`), what it was asked to end
    and never reached (`act.short`: a swarm still open, review round 3), and how to go on (the branch's review round
    2)."""
    now = app.state.endpoint_id
    if act is None:
        return EndpointStatus(status="up", endpoint_id=now, spend_stopped=False, **jobmode.session_block(app, now),
                              notice=(
            f"TEARDOWN NOT DONE — nothing was torn down: this call asked nothing (when it came, nothing was bound or a "
            f"teardown was under way), and endpoint {now or 'nothing'} is bound now (a connect_facility meanwhile), "
            "which no question asked about. Call teardown_endpoint again: it asks first."))
    done = (" This call had already done this: " + "; ".join(act.did) + "." if act.did else "")
    rows = [batch.ledger_of(app).swarm(r["id"]) or r for r in act.short]
    short = (" " + _short_swarms(rows, act.agent, "the re-bind came before its end") if rows else "")
    return EndpointStatus(status="up", endpoint_id=act.eid, spend_stopped=False, **jobmode.session_block(app, act.eid),
                          swarms=[swarm_sched.info_of(r) for r in rows], notice=(
        f"TEARDOWN NOT DONE — nothing was torn down: this teardown was asked of endpoint {act.eid}, and since then "
        f"this session was bound to {now or 'nothing'} instead (a connect_facility meanwhile).{done}{short} Call "
        "teardown_endpoint again to tear down what is bound now, once the user has said so."))


JOBS_GONE_S = 60.0      # a teardown that cancels our jobs reads the scheduler this long for them to be gone…
JOBS_GONE_POLL_S = 2.0  # …this often: once its endpoint is deleted nothing here can read them (swarm_sched.GONE_WAIT_S)


async def _teardown_cancel_jobs(app: AppCtx, act: _Act) -> jobmode.StopCancel:
    """`_teardown_cancel`, every send of it — the reads, the cancel and its listing, each pass's `relist` — bound to the
    endpoint the teardown asked about (`act`; jobs.CALL_ENDPOINT, review round 2 of the follow-up PR)."""
    with jobmode.bound_call(app, facility=act.facility, endpoint=act.eid, given=True):
        return await _teardown_cancel(app, act)


async def _teardown_cancel(app: AppCtx, act: _Act) -> jobmode.StopCancel:
    """teardown_endpoint(jobs="cancel"), before the teardown claims its endpoint: the cancel rides that endpoint's login
    channel, which the teardown removes. Nothing more is admitted; what an approved hand submit left is adopted; ONE
    cancel goes to this facility's jobs of ours (`jobs.cancel_for_stop`: what went to each, and what did not and why;
    another facility's cannot be reached from here); then, when a cancel went, the scheduler is read until it lists
    none of them, at most JOBS_GONE_S. All of it within the teardown's one deadline (`act.left`; the branch's review
    round 1: its fixed timeouts and its wait had added up past a tool call's window), and each step on the endpoint it
    asked about (`act.check` after each await: a re-bind sends no cancel to what is bound now — review round 2). What
    it did (`jobs.StopCancel`): `error` when the cancel or its read failed as a whole, so nothing is torn down
    (`jobs.cancel_refused`); `unconfirmed` when the read after it failed — the answer names whatever can still bill
    (`jobs.after_teardown`). The awaits here come before the claim, as a campaign's or a swarm's cancel at a teardown
    do: only on this answer."""
    left = act.left
    live: list[dict] = []
    try:
        jobmode.close_admission(app)
        await asyncio.wait_for(jobmode.reconcile_pending(app, budget_s=min(20.0, left(20.0))), left(25.0))
        live = await asyncio.wait_for(jobmode.billing_jobs(app, reconcile=False), left(40.0))
        act.check(app)   # re-bound during these reads: no cancel goes to what they read (review round 2)
        if not live:
            return jobmode.StopCancel()
        out = await asyncio.wait_for(jobmode.cancel_for_stop(app, live), left(25.0))
    except _Rebound:
        raise
    except Exception as exc:  # noqa: BLE001 - a timeout too: no cancel is said to have gone, and nothing is torn down
        why = ("the scheduler did not answer in time" if isinstance(exc, TimeoutError) else
               f"{type(exc).__name__}: {exc}")
        print(f"hpc-bridge: the teardown could not cancel our jobs ({why})", file=sys.stderr)
        mine = jobmode.cancellable(app, live) or live
        return jobmode.StopCancel(rows=live, failed={j["id"]: why for j in mine}, error=why)
    end = min(time.monotonic() + JOBS_GONE_S, act.deadline)
    first = True
    try:
        while out.sent and not out.failed and time.monotonic() < end and not act.moved(app):   # refused: no teardown
            if not first:   # the listing read again each pass: a job still exiting at the cancel ends once unlisted
                await asyncio.wait_for(jobmode.relist(app, out), max(0.5, min(20.0, end - time.monotonic())))
                if act.moved(app):   # re-bound during it: what it listed is not this endpoint's
                    break
            first = False
            still = await asyncio.wait_for(jobmode.billing_jobs(app, reconcile=False),
                                           max(0.5, min(40.0, end - time.monotonic())))
            still = jobmode.unlisted_ended(app, out, still)   # one the cancel's (or a pass's) listing lists no more
            if not {j["id"] for j in still} & set(out.sent):
                break
            await asyncio.sleep(max(0.0, min(JOBS_GONE_POLL_S, end - time.monotonic())))
    except Exception as exc:  # noqa: BLE001 - the cancel went; whether they are gone was not read
        out.unconfirmed = ("the scheduler did not answer in time" if isinstance(exc, TimeoutError) else
                           f"{type(exc).__name__}: {exc}")
    return out


def _teardown_admission(app: AppCtx) -> tuple[bool, str | None]:
    """A teardown and our Jobs-mode jobs (submit_job's, adopted hand submits): they are the scheduler's, under their
    envelope, and outlive the endpoint — only jobs="cancel" ends them, before it goes (`_teardown_cancel_jobs`) — and
    as after a stop nothing more is admitted into this facility's envelopes (`close_admission`), with no await: nothing
    runs before the teardown claims its endpoint. (is there a ledger to read them from; why it could not be opened). No
    ledger means none — there is no ledger file, or none can be kept on this state dir (a network filesystem) — and a
    single agent's teardown never makes one; a ledger that is there but will not open is never taken for none."""
    from .ledger import NetworkFilesystemError
    from .state import _state_dir

    if app.ledger is None and not (_state_dir() / "ledger.sqlite3").exists():
        return False, None
    try:
        batch.ledger_of(app)   # opened here: a ledger that will not open is a read that failed, never "none"
        jobmode.close_admission(app)
    except NetworkFilesystemError:
        return False, None
    except Exception as exc:  # noqa: BLE001 - said in the answer, which is then never `down`
        print(f"hpc-bridge: the teardown could not open the Jobs-mode ledger ({type(exc).__name__}: {exc})",
              file=sys.stderr)
        return True, f"{type(exc).__name__}: {exc}"
    return True, None


async def _teardown_jobs(app: AppCtx, ledger_: tuple[bool, str | None]) -> tuple[list[dict], str | None]:
    """What of our Jobs-mode jobs can still bill, read once the teardown has claimed its endpoint (review round 1: a
    read before the claim was a window a parallel connect_facility could retarget it in): the ledger's view, never the
    meter — the teardown's login-node ops own the login channel, and once they ran there is none. It can name a job
    that ended since the last tick, never leave out one that bills. (the jobs, or why they were not read: None when
    they were.)"""
    there, why = ledger_
    if not there or why is not None:
        return [], why
    try:
        live = await asyncio.wait_for(jobmode.billing_jobs(app, reconcile=False, fresh=False), 40.0)
    except TimeoutError:
        return [], "the read did not finish in time"
    except Exception as exc:  # noqa: BLE001 - said in the answer, which is then never `down`
        print(f"hpc-bridge: the teardown could not read the Jobs-mode ledger ({type(exc).__name__}: {exc})",
              file=sys.stderr)
        return [], f"{type(exc).__name__}: {exc}"
    return live, None


async def _teardown_endpoint_blocks(app: AppCtx) -> EndpointStatus:
    """FULLY tear the endpoint down: release the billed block, then `gce stop` + delete the login
    manager over SSH (the facility's `teardown()`), and clear ALL shape/state so nothing lingers.
    The rare, explicit 'destroy it' op — normally the login endpoint STAYS ONLINE for zero-SSH reuse
    and costs nothing; a later run_shell would re-bootstrap a fresh endpoint from scratch.

    The SSH ops run in a task (`app.teardown_task`): this call waits `config.teardown_wait_s()` (60 s) for them and
    otherwise returns `tearing_down`; calling again waits again / reports the finished result.

    Everything that decides WHAT is torn down happens in ONE locked section with no await before it: the SSH
    teardown is claimed and snapshotted there (the task then runs on that facility and endpoint, whatever a
    parallel connect_facility binds), and a facility MEP is detached there outright. A teardown awaiting
    anything before claiming could be retargeted at the facility a parallel connect binds (review 2026-09-05 #3)."""
    async with app.lock:
        task = app.teardown_task
        eid = app.state.endpoint_id
        if task is not None and task.done() and not _replayable_teardown(app, task):
            task = app.teardown_task = None  # a stale result (another endpoint, or a code gate since answered)
        of = _TEARDOWN_OF.get()
        if task is None and ((isinstance(of, _Act) and of.moved(app)) or (of == _AWAIT_ONLY and eid is not None)):
            # what is bound now was never asked about — a teardown that acted (its cancels awaited) on another endpoint,
            # re-bound meanwhile (review round 1), or a call that asked nothing and found the teardown it would await
            # finished (review round 2): claimed by nothing, its answer saying what it did (`_teardown_rebound`)
            raise _Rebound
        if task is None and eid is None and not _has_login_shape(app) and warmth._prune_left(app):
            # already detached, but a block it left may still bill: say so again, never a bare 'down' (#178)
            return _left_blocks_status(app, None, None, "", op="detach")
        if task is None and eid is None:
            return EndpointStatus(status="down", block_state="cold", notice="no endpoint was up")
        if task is None and not _has_login_shape(app):
            # A facility MEP is NOT ours to destroy (and there's no release channel): detach — drop our
            # shapes/state so nothing of ours lingers — and say exactly that. The facility's endpoint
            # stays online; a block we left is reclaimed by its idle-release (see _stop_mep).
            assert eid is not None  # the no-endpoint case returned above
            if busy := _busy_block_refusal(app, eid, op="detach"):  # detaching would lose results, not idle it
                return busy
            lost = _lost_note(app, op="detach") or "No task of ours is known to be running there."
            # the block it leaves, resolved before the shapes go, banked to its latest end and remembered (#178)
            rt = app.shapes.get(DEFAULT_SHAPE)
            current = warmth._leave_block(app, DEFAULT_SHAPE, rt, how="detach") if rt is not None else None
            # banks the compute shape too (its hours stay in the session's spend: the boundary says it); tasks cleared
            _torn_down(app)
            # `down`: OUR state is fully cleared; the facility's endpoint is untouched — and so is its block
            return _left_blocks_status(app, eid, current, lost, op="detach")
        if task is None:
            assert eid is not None  # the no-endpoint case returned above
            app.teardown_eid, app.teardown_release, app.teardown_asked_code = eid, None, False
            # a repair a cancelled call left running is cancelled here (no await: the claim stays one step) and the
            # teardown task waits for it to unwind before the login-node ops (review round 2, 2026-10-31)
            warmth._abandon_env_repairs(app)
            task = app.teardown_task = asyncio.create_task(_run_teardown(app, app.facility, app.machine, eid),
                                                           context=jobmode.detached_context())   # (no rides: r2 S4)
    return await _await_teardown(app, task)


def _replayable_teardown(app: AppCtx, task: asyncio.Task) -> bool:
    """A FINISHED teardown's result is worth replaying only if it is the 'down' of the endpoint still in question.
    A one-time-code gate or a failure is a request to act and call again — answering the next call with it again
    would loop (the code may have been completed since); a 'down' for an endpoint a later run_shell replaced
    would leave the new one untouched (review 2026-10-05).

    A task still in the slot has answered NO call: `_await_teardown` empties the slot when it hands a result over. So a
    failure here was never seen, and it is the next call's answer, once (`_await_teardown` then empties the slot, and
    the call after it is the retry the failure asks for) — never "again". Live on Perlmutter (2026-12-02) a stop that
    failed on the wrong login node finished after the call's wait, and the next call started over and answered with an
    unrelated ssh denial: the real failure was never seen. A code request is still never replayed (the code may have
    been entered since), nor a failure for an endpoint other than the one bound now."""
    if task.cancelled():  # CancelledError is a BaseException: check before result()
        return False
    try:
        res = task.result()
    except Exception:  # noqa: BLE001 - _run_teardown never raises
        return False
    # A real `down` always cleared the state; a bound endpoint (even with the same id — `gce start` re-adopts its
    # endpoint.json after a failed delete) means there is something to tear down now, not a result to replay.
    if res.status == "down":
        return app.state.endpoint_id is None
    return not app.teardown_asked_code and app.state.endpoint_id is not None \
        and app.state.endpoint_id == app.teardown_eid


async def _run_teardown(app: AppCtx, fac, machine: str | None, eid: str) -> EndpointStatus:
    """The SSH teardown, start to finish, as ONE task on the facility/endpoint snapshotted when it was claimed:
    release the block, stop its spend clock, gate on a one-time code if needed, then the login-node ops. Never
    raises — _await_teardown returns its result to whichever call is waiting."""
    try:
        await warmth._settle_env_repairs(app)   # the repair the claim cancelled: unwound before anything here runs
        await _teardown_steward_end(app, eid)   # a steward cancels its block's own job first, once drained
        # halt spend first (a confirmed stop is stop_endpoint's job); what the release achieved is reported
        confirmed, _detail = await scheduler_ops._release_blocks_over_login(app, eid, _login_runner(app))
        app.teardown_release = bool(confirmed)
        # The block is being released: stop its spend clock NOW, as stop_endpoint does — not after the login-node
        # ops (minutes on Expanse), and not never on the one-time-code path (review 2026-09-05 #6c). The spend
        # stays in the session total (app.released_spend) — to the block's latest end when the release is not
        # confirmed: it may run on to its idle-release or its walltime (review round 6)
        await warmth._drop_compute_shape(app, released=bool(confirmed))
        gate = await _teardown_preauth_gate(app, eid, fac=fac, machine=machine)
        if gate is not None:
            return gate
        return await _finish_teardown(app, eid, fac=fac)
    except Exception as exc:  # noqa: BLE001 - a waiting call must get a structured answer, never an exception
        return _teardown_failed(app, eid, _raised("teardown", exc), fac=fac)


async def _teardown_steward_end(app: AppCtx, eid: str) -> None:
    """The teardown's `end()` to the stewards of the session's block records (stewards.end_blocks), before its
    release, only after a drain as the stop's (`_drained`): every task of ours on the endpoint known resolved — this
    process's, and the record's on disk (read off the loop, at most 5 s) — no batch submit of unknown fate, nothing of
    ours on the block. Bounded (stewards.STOP_READ_S + STOP_END_S); the release runs as ever and its answer is
    unchanged. Stewards off: nothing. Never raises: the teardown goes on whatever this did."""
    if not app.stewards:
        return
    try:
        await warmth._flush_all(app, timeout=5.0)
        disk = await warmth._read_checks(eid, 5.0)
        async with app.lock:
            rt = app.shapes.get(DEFAULT_SHAPE)
            drained = (warmth._unresolved_count(app, eid, disk) == 0 and batch.in_flight_note(app) is None
                       and _block_work(app, then="teardown_endpoint") is None
                       and _drained(app, warmth._current_checks(app, rt), None))
        if drained:
            await stewards.end_blocks(app, eid, keep=_kept_requests())
    except Exception as exc:  # noqa: BLE001 - a witness's step: the release decides what is torn down
        print(f"hpc-bridge: the teardown's steward step failed ({type(exc).__name__}: {exc})", file=sys.stderr)


def _release_words(app: AppCtx, *, sentence: bool = False) -> str:
    """What is TRUE of this teardown's block release, for the agent to relay (`sentence`: capitalised to open one)."""
    if app.teardown_release is None:
        words = "the block release is still in progress (the login channel may be warming)"
    elif app.teardown_release:
        words = "the block release went through"
    else:
        words = ("the block release was dispatched but NOT confirmed — the login channel stayed cold, so the block may "
                 "run until the facility's idle-release or its walltime")
    return words[:1].upper() + words[1:] if sentence else words


async def _await_teardown(app: AppCtx, task: asyncio.Task) -> EndpointStatus:
    """Wait a bounded time for the in-flight teardown; its result when it finished, else `tearing_down`. Two calls
    may wait on the same task: each gets the result, and only the slot still holding THIS task is cleared. A task
    that finishes with nobody waiting stays in the slot for the next call (`_replayable_teardown` decides)."""
    done, _pending = await asyncio.wait({task}, timeout=config.teardown_wait_s())
    if task in done:
        if app.teardown_task is task:
            app.teardown_task = None  # reported to a caller: nothing left to confirm or replay
        return task.result()  # _run_teardown never raises: every failure is folded into the notice
    return EndpointStatus(
        status="tearing_down",
        block_state="cold",
        endpoint_id=app.state.endpoint_id,
        notice=(f"teardown is still running — {_release_words(app)}; the login-node manager's stop + delete take a "
                "few minutes on a slow filesystem. Call teardown_endpoint again in about a minute to confirm 'down'. "
                "Do NOT call run_shell or connect_facility meanwhile."),
    )


async def _finish_teardown(app: AppCtx, eid: str, *, fac=None) -> EndpointStatus:
    """The login-node half of teardown (the facility's `teardown()`), then clear ALL shape/state. Runs inside
    `app.teardown_task` so a slow login node cannot hold the MCP call — or be interrupted by its client. `fac` is
    the facility snapshotted when the teardown was claimed, never whatever is bound by the time this runs."""
    fac = fac if fac is not None else app.facility
    released = ("block released" if app.teardown_release is not False else
                "block release dispatched but NOT confirmed — the facility's idle-release is the backstop")
    notice = f"endpoint fully torn down ({released}; manager gce-stopped + deleted)"
    teardown = getattr(fac, "teardown", None)
    report: Any = None
    if teardown is not None:
        try:
            # the seeded token store leaves with the endpoint (B-03)
            report = await teardown(eid, wipe_credentials=True)
        except Exception as exc:  # noqa: BLE001 - report, don't crash the tool
            return _teardown_failed(app, eid, _raised("the login-node teardown", exc), fac=fac)
        else:
            if isinstance(report, dict):  # say what actually happened, not what was intended (live 2026-09-04)
                if report.get("ssh_failed"):
                    return _teardown_failed(app, eid, report.get("error") or "ssh failed", ssh_denial=True, fac=fac)
                if report.get("wrong_node"):   # its connection reached another login node: nothing was done there
                    return _teardown_failed(app, eid, report.get("error") or "ssh reached another login node", fac=fac)
                if "stopped" in report and report["stopped"] is None:   # measured (absent = not reported): not known,
                    # so nothing was removed (review round 2 of the teardown fixes: it had deleted and wiped)
                    return _teardown_failed(
                        app, eid, "the manager's stop could not be confirmed — the login node did not answer in time"
                        + (f" ({report.get('error')})" if report.get("error") else ""), fac=fac, unconfirmed=True)
                if not report.get("stopped", True):
                    # judged only after the facility waited out the manager's own shutdown, bounded (`stop_waited`)
                    waited, said = report.get("stop_waited"), report.get("error")
                    last = next((ln.strip() for ln in reversed(str(said or "").splitlines()) if ln.strip()), "")
                    if report.get("state_unknown"):   # `list` failed after the stop: nothing was measured
                        return _teardown_failed(
                            app, eid, "`globus-compute-endpoint stop` did not exit cleanly, and whether the manager "
                            f"stopped is not known: {report['state_unknown']}"
                            + (f". The stop said: {said}" if said else ""), fac=fac, unconfirmed=True)
                    if report.get("stuck"):   # signalled on an earlier call too, and still running past both waits
                        node = getattr(getattr(fac, "cli", None), "login_node", None)
                        name = getattr(getattr(fac, "profile", None), "endpoint_name", None) or "<endpoint>"
                        return _teardown_failed(
                            app, eid, "the manager was told to stop on two teardown calls and still reported running "
                            f"{waited or 0:.0f} s after the second: it is not shutting down by itself. Stop its "
                            f"globus-compute-endpoint process on {f'login node {node}' if node else 'its login node'} "
                            f"yourself (its pid is in ~/.globus_compute/{name}/daemon.pid)"
                            + (f". The stop said: {last}" if last else ""), fac=fac)
                    if report.get("shutting_down"):   # gce signalled it and gave up waiting: not failed, not done yet
                        return EndpointStatus(status="up", block_state="cold", endpoint_id=eid, notice=(
                            "TEARDOWN NOT DONE YET — nothing was removed: the login-node manager was told to stop and "
                            f"is still shutting down {waited or 0:.0f} s after `globus-compute-endpoint stop` gave up "
                            f"waiting for it ({last}); any token copy hpc-bridge placed there is still in place. Call "
                            "teardown_endpoint again in a minute to finish."))
                    return _teardown_failed(
                        app, eid, "`globus-compute-endpoint stop` failed and the manager still "
                        + (f"reported running {waited:.0f} s later" if waited else "reports running")
                        + (f": {said}" if said else ""), fac=fac)
                deleted = ("manager gce-stopped + deleted" if report.get("deleted") else
                           "manager gce-stopped, but DELETE FAILED: the endpoint directory and its registration "
                           "remain on the login node (the next connect will re-adopt them)"
                           + (f" — {report.get('delete_error')}" if report.get("delete_error") else ""))
                creds = ("the Globus token copy hpc-bridge placed on the login node removed"
                         if report.get("credentials_wiped") else
                         "whether hpc-bridge placed the Globus token copy on the login node is not known (its local "
                         "record could not be read), so none was removed — it may be the user's own"
                         if report.get("credentials_unknown") else "no token store of ours was removed")
                # never closed (hpc-bridge borrows it: the user's terminal or another session may ride it), and said
                # so — an agent left to guess told the user something false about their machine (live 2026-09-04)
                # the command is the USER's: an agent that ran it would end the user's sign-in itself (review)
                ssh = (f"; the shared SSH connection was left open for anything still using it (the user's terminal, "
                       f"another session) — never close it yourself; if the user wants it closed now, they run "
                       f"`{report['ssh_kept']}` in their own terminal"
                       if report.get("ssh_kept") else "")
                notice = f"endpoint fully torn down ({released}; {deleted}; {creds}{ssh})"
                if report.get("record_error"):   # the login node's work is done; only the local record is stale
                    notice += f". But {report['record_error']}"
                # what of it is left on that login node, read there after the teardown (the value-study pilot)
                left = report.get("footprint")
                if isinstance(left, LoginFootprint):
                    notice += f". Read after the teardown: {footprint.words(left, when='after the teardown')}"
    async with app.lock:  # clear everything so a stray run_shell can't silently revive a stale endpoint
        # — unless a connect meanwhile bound a NEW endpoint: that state is its, not this teardown's to clear
        if app.state.endpoint_id in (eid, None):   # its blocks' hours stay in the session's spend (the boundary's)
            _torn_down(app)
        warmth._forget_checks(app, eid)  # the endpoint is deleted, and its user endpoints with our checks with it
        app.ssh_left.pop(eid, None)
        app.check_learning.pop(eid, None)   # and its login node's worker: nothing of it carries to a new one (#379)
        if app.teardown_release is not False:   # its blocks were released with it: a block left behind earlier work too
            warmth._end_left_behind(app, eid)
        else:   # a block left there behind earlier work runs on, and no stop of ours reaches it now: the user's cancel
            for b in app.left_behind:
                if b.endpoint_id == eid:
                    b.no_stop = True
        earlier.end_endpoint(app, eid, "teardown")   # its blocks were released with it: their records close
    await warmth._flush_all(app, timeout=5.0)  # its record goes before the answer says it is gone
    gone = report.get("footprint") if isinstance(report, dict) else None
    return EndpointStatus(
        status="down",
        block_state="cold",
        endpoint_id=eid,
        notice=notice + ". It will NOT be reused — a fresh connect_facility re-bootstraps over SSH. "
        "Do NOT call run_shell now (it would provision a new endpoint).",
        login_footprint=gone if isinstance(gone, LoginFootprint) else None,
    )


def _teardown_failed(app: AppCtx, eid: str, why: str, *, ssh_denial: bool = False, fac=None,
                     unconfirmed: bool = False) -> EndpointStatus:
    """Teardown did NOT happen: the endpoint stays bound (so a retry can finish the job) and the notice says
    what is still there. An SSH denial that offers a second factor becomes the one-time-code handoff, so a
    bring-your-own MFA facility gets the same treatment as a curated one (review 2026-09-05, Fix-now #1)."""
    from .facility.remote import key_accepted_second_factor_pending

    fac = fac if fac is not None else app.facility
    target = getattr(getattr(fac, "cli", None), "target", None)
    facility = app.machine or "the facility"
    head = ("TEARDOWN NOT CONFIRMED — nothing was removed: the manager may or may not have stopped, so its endpoint "
            "and any token copy hpc-bridge placed there are still in place. "
            if unconfirmed else
            "TEARDOWN FAILED — nothing was removed: the login-node manager is STILL RUNNING and any token copy "
            "hpc-bridge placed there is still in place. ")
    if ssh_denial and target is not None and key_accepted_second_factor_pending(why):
        app.pending_preauth = (facility, target)
        app.preauth_resume = "teardown_endpoint()"
        app.teardown_asked_code = True
        handoff = _needs_preauth_result(facility, target, otp_ok=True, resume="teardown_endpoint")
        # the handoff itself says to call teardown_endpoint again once the user's own connection is open
        return EndpointStatus(status="up", block_state="cold", endpoint_id=eid, notice=(
            head + f"The SSH connection to the login node needs its one-time code again. {handoff.notice}"))
    # (a cause that ends its own sentence, as NO_LOGIN does, is not ended twice)
    detail = (_explain_provision_error(RuntimeError(why), fac) + " " if ssh_denial
              else why.rstrip().removesuffix(".") + ". ")
    return EndpointStatus(
        status="up", block_state="cold", endpoint_id=eid,
        notice=head + detail + "Then call teardown_endpoint again to finish.",
    )


def _raised(what: str, exc: BaseException) -> str:
    """Why a teardown step failed with `exc`, for `_teardown_failed`: a missing Globus login in its own words (NO_LOGIN:
    nothing was sent, and how to log in), any other error as '<what> raised <type>: <text>'."""
    if isinstance(exc, LoginNeededError):
        return str(exc)
    return f"{what} raised {type(exc).__name__}: {exc}"[:300]


async def _probe_login_node(target) -> tuple[int, str]:
    """One cheap BatchMode SSH (`true`) to learn whether the login node will take our key right now.
    (rc, stderr): 0 = yes; 255 = ssh failed (the stderr names why: a second factor pending, host down, key
    refused). Used by the teardown gate when no shared connection is open, so the gate rests on EVIDENCE
    rather than the curated `auth_method` flag — a bring-your-own facility has none."""
    from .facility.remote import ssh_exec

    try:
        rc, _out, err = await ssh_exec(target, "true", timeout=20.0)
    except Exception as exc:  # noqa: BLE001 - timeout / no ssh binary: read as unreachable
        return 255, f"ssh: connect to host {getattr(target, 'host', '?')}: {type(exc).__name__}: {exc}"
    return rc, (err or "").strip()


async def _teardown_preauth_gate(app: AppCtx, eid: str, *, fac=None, machine: str | None = None,
                                 ) -> EndpointStatus | None:
    """Teardown is the one post-bootstrap op that MUST SSH the login node (`gce stop` + delete run there).
    On a one-time-code facility with no shared connection open, ask for the code BEFORE any SSH — the same
    handoff connect_facility uses — instead of letting `stop`/`delete` fail their BatchMode logins and then
    reporting "DELETE FAILED" about an endpoint that is in fact still running. The block release above has
    already gone over AMQP, so spend is halted before the user is asked for anything. None = proceed."""
    fac = fac if fac is not None else app.facility
    gate = await _login_gate(app, fac, machine)
    if gate is None:
        return None
    kind, words = gate
    if kind == "denied":   # reported as a failed teardown with the endpoint still bound
        return _teardown_failed(app, eid, words, ssh_denial=True, fac=fac)
    app.teardown_asked_code = True
    return EndpointStatus(
        status="up",  # the login-node manager is still running — nothing has been torn down yet
        block_state="cold",
        endpoint_id=eid,
        notice=(f"{_release_words(app, sentence=True)}; the login-node manager is STILL RUNNING — tearing it down "
                "needs an SSH "
                f"connection to the login node, which is not open. {words} (That teardown_endpoint may "
                "answer 'tearing_down' first: the login-node ops take a few minutes.)"),
    )


def _keep_pinned_master(app: AppCtx, target: Any) -> None:
    """Remember an open shared connection to a PINNED login node (a HostName override on the user's alias) by that
    alias: the teardown that went over it removes the endpoint's record, pin included, and the bring-up that follows
    builds its target from the alias alone — another ControlMaster socket (`%C` hashes the HostName), so the user was
    asked to sign in twice for one rebuild (Polaris, 2026-12-15). [[connect]] `_ride_pinned_master` rides it."""
    alias = getattr(target, "ssh_alias", None)
    if alias and alias != getattr(target, "host", None):
        app.pinned_masters[alias] = target


async def _login_gate(app: AppCtx, fac: Any, machine: str | None) -> tuple[str, str] | None:
    """Whether a teardown's SSH may go to the login node now — the bound teardown's (`_teardown_preauth_gate`) and the
    store a failed bring-up left (`_teardown_seeded_store`, review round 1 of #219: it had sent a BatchMode login to a
    one-time-code node whose sign-in was closed — a failing attempt, a fail2ban strike — and its retry another). First
    a ControlMaster already open on the endpoint's login node is ridden (`ride_master_on_node`: never a new login).
    None: go on — no SSH control plane (a MEP) or multiplexing off, the shared connection is open, or (not flagged
    `mfa-otp`) the login node takes our key now. ("code", the handoff's words): the user's own terminal first, armed
    (`app.pending_preauth`; teardown_endpoint is the call after it). ("denied", the ssh's words): a denial that offers
    no second factor."""
    from .connect import _master_alive

    ride = getattr(fac, "ride_master_on_node", None)
    if ride is not None:
        await ride()
    target = getattr(getattr(fac, "cli", None), "target", None)
    if target is None or not getattr(target, "control_dir", None):
        return None
    if await asyncio.to_thread(_master_alive, target):
        _keep_pinned_master(app, target)   # a bring-up after this teardown rides it too, while it stays open
        return None  # the shared connection is open: every op rides it
    if getattr(fac, "auth_method", None) != "mfa-otp":
        # Not flagged as a one-time-code facility — but the flag exists only on curated entries. Ask the login
        # node itself, once: a key that works means proceed; a denial that offers a second factor is the same
        # handoff; anything else is the caller's failure to report.
        rc, err = await _probe_login_node(target)
        if rc == 0:
            return None
        from .facility.remote import key_accepted_second_factor_pending

        if not key_accepted_second_factor_pending(err):
            return "denied", err or "ssh failed"
    facility = machine or app.machine or "the facility"
    app.pending_preauth = (facility, target)
    app.preauth_resume = "teardown_endpoint()"
    return "code", _needs_preauth_result(facility, target, otp_ok=True, resume="teardown_endpoint").notice or ""


@_fills_spend
async def teardown_endpoint(ctx: Context, jobs: Literal["cancel", "keep"] | None = None,
                            handoffs: Literal["cancel", "keep"] | None = None,
                            campaigns: Literal["cancel", "keep"] | None = None,
                            swarms: Literal["cancel", "keep"] | None = None) -> EndpointStatus:
    """FULLY tear down the login-node endpoint (gce stop + delete over SSH) — the rare 'destroy it'
    operation. **Normally do NOT call this.** The login endpoint is DESIGNED to stay online for
    zero-SSH reuse and costs nothing (a free login-node process, no allocation); `stop_endpoint`
    already halts ALL spend by releasing the billed block. Only call this when the user EXPLICITLY
    insists on removing the endpoint entirely. Afterwards, do not call run_shell (it re-provisions).
    The login-node ops can take a few minutes on a slow filesystem: a `tearing_down` status means they are
    still running — call teardown_endpoint again in about a minute to confirm `down`; call nothing else
    meanwhile. Where the login node's SSH asks for the user's own login (a one-time code, a password) and no shared
    connection is open, the first call instead hands that login to the user's own terminal (`preauth_command`;
    `complete_preauth` only as its fallback for a one-time code); once it is open, call teardown_endpoint again.
    With an unexpired handoff (export_handoff) of this endpoint the first call asks and does nothing — a teardown ends
    the consumer's user endpoint too: teardown_endpoint(handoffs="cancel") once the user agrees (to keep that pool,
    stop_endpoint(handoffs="keep") instead). A campaign of this endpoint (open_campaign) that can still bill makes it
    ask the same way: teardown_endpoint(campaigns="cancel") aborts each first (to keep one,
    stop_endpoint(campaigns="keep") instead). A swarm whose job can still bill makes it ask the same way (swarms=).
    Jobs-mode jobs (submit_job's, or hand submits it adopted) that can still bill make it ask too, naming each (`jobs`):
    teardown_endpoint(jobs="cancel") cancels them before the endpoint goes (`down` only once the scheduler lists none);
    teardown_endpoint(jobs="keep") tears down and leaves them running under their envelope (`draining`, naming them and
    how to end them; ending one later needs connect_facility first). Either way nothing new is admitted into their
    envelope. With more than one kind live it asks about every one in ONE question and does nothing until every answer
    is in: send them all in one call, as its notice names it."""
    app = ctx.request_context.lifespan_context
    # with the reach tools off, reach work another session left open is named after the answer (hpc_bridge.reach)
    return with_open_work(app, await _heartbeat(ctx, _teardown_endpoint(app, jobs, handoffs, campaigns, swarms,
                                                                        agent=resolve_agent(ctx)),
                                                "teardown_endpoint", state=_doing("tearing down the endpoint")))


async def _login_shell(app: AppCtx, command: str, agent: Agent = IMPLICIT) -> LoginShellResult:
    # No lock: read-only login-node command, independent of the provision/runner state machine.
    login_exec = getattr(app.facility, "login_exec", None)
    if login_exec is None and not _has_login_shape(app):
        return LoginShellResult(
            exit_code=1,
            notice="This facility is a compute-only multi-user endpoint: there is no SSH and no login "
            "node to shell into (the facility maps your Globus identity to a local account over "
            "AMQP). Use run_shell(shape='compute') — the block stays warm between calls. "
            + personal_route_pointer(app),
        )
    if login_exec is None:
        return LoginShellResult(exit_code=1, notice=_no_facility_notice(app))
    if (refused := await _swarm_door(app, agent, command, "login")) is not None:   # a hand submit in a swarm: never run
        return LoginShellResult(exit_code=1, notice=refused[1])
    sub = await _detect_submission(command, "login")  # the same login node, over SSH: a job submitted here is billed
    gate = jobmode.gate_envelope(app, sub)
    if gate is not None:   # review A6: a fresh SSH runs outside the hold — the envelope's jobs go through run_shell
        return LoginShellResult(
            exit_code=1,
            notice=(f"Refused, NOTHING ran: this command submits a batch job by hand while envelope {gate['id']} is "
                    "open, and login_shell runs over a fresh SSH, outside the hold that adopts such a job into the "
                    "envelope. Use submit_job (the envelope admits it), or run_shell(command, shape='login') — it "
                    "asks, then submits HELD and adopts each job."),
        )
    try:
        rc, out, err = await login_exec(command)
    except Exception as exc:  # noqa: BLE001 - never crash the tool; report structurally
        return LoginShellResult(exit_code=1, notice=f"login_shell error: {type(exc).__name__}: {exc}"[:300])
    return LoginShellResult(
        exit_code=rc, stdout=out, stderr_snippet=err,
        notice=(_scheduler_submit_notice(sub, inside_block=False, phase="complete", exit_code=rc, stdout=out)
                if sub else None),
    )


async def login_shell(command: str, ctx: Context) -> LoginShellResult:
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
    res = await _heartbeat(ctx, _login_shell(ctx.request_context.lifespan_context, command, resolve_agent(ctx)),
                           "login_shell", state=_doing("command running on the login node"))
    return dispatch.for_agent(res)  # the agent gets each stream's marked end


async def _ready_session(
    app: AppCtx, shape: str, session_id: str, agent: Agent = IMPLICIT, *, agent_call: bool = False,
    read: _Read | None = None,
) -> tuple[GlobusRunner, Session, ShapeRuntime, session_shell.Guard | None] | ShellOutcome:
    """The shared preamble of run_shell and reset_session: reject an unsupported shape, validate the
    session id, provision + bind the runner atomically under app.lock, and refuse to dispatch when
    the block is cold, the spend is unconfirmed, or a live task owns the session. Returns the runner,
    session and shape state — with the dispatch counted in `rt.inflight` under the lock, which the caller
    MUST undo when its sync-wait ends (`_dispatch_counted`, or `_uncount` if something raises before it) — and the
    dispatch's wrong-block guard (the block job it must run in, read in the same locked step, and a fresh nonce; None:
    unguarded), or the outcome to hand back. With no facility bound it refuses first: the implicit local default must
    never be provisioned in place of the facility the agent forgot to connect. With no Globus login stored, an answer
    that only states terms (needs_confirmation) is given as ever; a call that would reach Globus gets the login gate
    (`login_gate._login_for`, an agent's call) or the words (hpc-bridge's own).

    `agent_call`: the agent's own command. Its session is marked as waiting (`AppCtx.sessions_waiting`, by session id:
    a session's files are the same for every shape) and a second agent command there meanwhile is refused (code review
    2026-12, #18). hpc-bridge's own calls share their sessions on purpose (the internal one, a swarm's): read-only,
    they never change its cwd or env, and they queue as before — refused, a read would come back empty, read as data."""
    if _no_facility_bound(app):
        return _no_facility_outcome(app)
    if reject := _shape_reject(app, shape):
        return _shape_reject_outcome(reject)
    session = Session(session_id, app.scratch_root)  # validates session_id before provisioning
    for again in (False, True):
        try:
            return await _ready_locked(app, shape, session, session_id, agent, agent_call=agent_call, read=read)
        except LoginNeededError:
            # no Globus login stored, met at warmth._provision's boundary: nothing reached Globus, nothing was counted.
            # The agent's call gets the login's link (and, once it is stored or lands, is made once more); hpc-bridge's
            # own calls are not made to wait for a browser — they get the words, as the Client builders give them
            # (the block as this process last knew it: never `cold` for one that may bill — the login left mid-process)
            if not agent_call or again:
                return ShellOutcome(phase="failed", block_state=_standing_block(app, shape), notice=NO_LOGIN)
            if (needs := await login_gate._login_for(app)) is not None:
                return ShellOutcome(phase="failed", block_state=_standing_block(app, shape), notice=needs)
    raise AssertionError("unreachable")  # pragma: no cover - the second pass returns


async def _ready_locked(
    app: AppCtx, shape: str, session: Session, session_id: str, agent: Agent, *, agent_call: bool,
    read: _Read | None = None,
) -> tuple[GlobusRunner, Session, ShapeRuntime, session_shell.Guard | None] | ShellOutcome:
    """`_ready_session`'s locked step and its answer: provision + bind the runner, count the dispatch, or say why not.
    Raises LoginNeededError (from `warmth._provision`) before anything is counted. `read` (an internal read,
    `_login_reader`): nothing is provisioned — the command goes out only on the warm runner already bound, in the same
    locked step that checks it (`_not_up_for_read`)."""
    busy = None
    busy_cancelled = False
    busy_stop: str | None = None
    guard: session_shell.Guard | None = None
    async with app.lock:  # provision + bind the runner atomically (no race with a concurrent stop)
        # a jobs or pool tool call's command goes to the endpoint the call started on, or nowhere: checked here, in the
        # step a connect_facility (which holds this lock) cannot slip past (jobs.CALL_ENDPOINT, review round 2)
        if (was := jobmode.CALL_ENDPOINT.get()) is not None and app.state.endpoint_id != was.endpoint:
            refused = ShellOutcome(phase="failed", block_state=_standing_block(app, shape), notice=jobmode.NOT_SENT)
            refused._endpoint_changed = True
            return refused
        if (other := _agent_not_covered(app, shape, agent)) is not None:   # another conversation's yes
            return _another_agents_yes_outcome(app, shape, other, agent)
        if read is not None:   # an internal read (`_login_reader`): it never provisions
            if (why := _not_up_for_read(app, shape, read)) is not None:
                return ShellOutcome(phase="failed", block_state=_standing_block(app, shape), notice=why)
            not_warm = None
        else:
            not_warm = await _ensure_warm_runner(app, shape)
        rt = _shape_runtime(app, shape)
        runner = rt.runner
        if not_warm is None:
            busy = _busy_session(app, shape, session_id)
            if busy is None and agent_call and session_id in app.sessions_waiting:
                return _busy_session_outcome(None, shape, session_id)   # its command is still in its sync-wait
            if busy is None:
                if agent_call:
                    app.sessions_waiting.add(session_id)   # handed back with the count
                # the worker is about to be busy with this: a canary meanwhile is not a reap probe — on this block only
                # (`Block.waiting`: a reap during the wait starts another, which this call is no news about)
                rt.inflight += 1
                rt.block.waiting += 1
                # The confirmed block's job: the command runs only there. Within CANARY_TTL_S no check ran first, so
                # this guard is what keeps it off a replacement the user never confirmed (session_shell).
                guard = warmth._new_guard(rt)
            else:
                busy_cancelled, busy_stop = app.tasks[busy].client_cancelled, app.tasks[busy].stop
    if not_warm == "needs_confirmation":  # billed shape, spend not acknowledged (or its block reaped) -> don't dispatch
        out = _needs_confirmation_outcome(app, rt)
        out.notice = earlier.spend_lead(app, rt) + (out.notice or "")   # an earlier server's block still billing here
        return out
    if not_warm == "needs_account":  # account-required facility, no account -> don't dispatch, nothing started
        return _needs_account_outcome(app, rt)
    if not_warm is not None:
        return await _cold_answer(app, shape, rt, not_warm)
    if busy is not None:  # a live task owns this session's cwd/env -> don't dispatch a second command
        return _busy_session_outcome(busy, shape, session_id, client_cancelled=busy_cancelled,
                                     internal=session_id == _INTERNAL_SESSION, stop=busy_stop)
    assert runner is not None  # _ensure_warm_runner returns None only after binding the runner
    return runner, session, rt, guard


# How long run_shell's cold answer reuses the last pilot probe's words on a still-cold block before probing again: the
# probe is a login-shape round trip (two, with its check), and an agent may poll run_shell every few seconds.
_COLD_PROBE_REUSE_S = 60.0
# ...and how long its own probe may take: the login shape has ONE worker, and a command of the agent's on it would hold
# the probe for the whole sync-wait. Cut off at this, or skipped while the login shape has work in flight, the answer
# is the plain cold start and nothing is recorded (the next answer probes again). The probe's internal dispatch is not
# tracked, so cancelling it leaves nothing behind but the read-only command.
_COLD_PROBE_WAIT_S = 15.0


async def _cold_answer(app: AppCtx, shape: str, rt: ShapeRuntime, block: BlockState) -> ShellOutcome:
    """run_shell's and reset_session's answer on a shape that is not warm (`_cold_outcome`). A billed block still
    cold past the cold-start grace says what ensure_endpoint_up's answer says of its pilot (#32, #213) — queued, HELD,
    already FINISHED, or none in the scheduler and likely REJECTED, with the reply its user endpoint logged — so an
    agent polling run_shell learns it too, not "allocating nodes…" forever (Perlmutter report, 2026-10-29): the last
    probe of this cold spell on these terms while it is under `_COLD_PROBE_REUSE_S` old (ensure_endpoint_up's or an
    earlier answer's), else a probe of its own, bounded by `_COLD_PROBE_WAIT_S` and skipped while the login shape is
    busy. On the probe's read alone the phase stays cold_start. Where it quoted a refusal of these terms (`probe_said`
    keeps whether it did, until its look is spent: `_look_owed`), the answer may instead be the void
    ensure_endpoint_up's would be (`_void_logged_refusal`, #212's D1: the same look, words and recorded verdict), said
    `failed` with the block cold, as a REJECTED check is (`_cold_outcome`): a poll does not leave the old yes for the
    runner to send a check again on. The look is skipped while the login shape is busy as it would start (read again
    then: the probe took up to `_COLD_PROBE_WAIT_S`), and stays owed for the next poll. The grace clock starts here too,
    as on ensure_endpoint_up's first cold poll."""
    out = _cold_outcome(block, rt.last_canary, app=app, rt=rt)
    if out.phase == "cold_start" and shape == "login" and (words := _login_check_notice(rt.last_canary)):
        out.notice = words   # no allocation on a login node: what the service says of its check, once looked up
    eid = app.state.endpoint_id
    if out.phase != "cold_start" or not eid or not _billable(rt) or not rt.spend_confirmed or not _has_login_shape(app):
        return out
    async with app.lock:
        if app.shapes.get(shape) is not rt or app.state.endpoint_id != eid:
            return out
        now = time.monotonic()
        probed = rt.block   # the block the probe reads (read before it, as the probe reads it)
        if probed.cold_since is None:
            probed.cold_since = now
        since = probed.cold_since
        elapsed, seen = now - since, rt.probe_said
        busy = _login_busy(app)
    if elapsed < PROVISION_GRACE_S:
        return out
    if seen is not None and seen[0] is probed and seen[1] >= since and now - seen[1] < _COLD_PROBE_REUSE_S:
        found, refused = seen[2], seen[3]
    elif busy:  # its one worker is running a command: a probe would wait behind it
        found, refused = "", False
    else:
        try:
            found, probe = await asyncio.wait_for(_probe_cold_block(app, shape, rt, eid, elapsed), _COLD_PROBE_WAIT_S)
        except TimeoutError:
            found, probe = "", None
        refused = probe is not None and probe.refused
    if refused:
        async with app.lock:   # as the look would start: the agent may have started a login command meanwhile
            look = not _login_busy(app) and _look_owed(rt, probed)
        if look and (voided := await _void_logged_refusal(app, shape, rt, eid, probed)) is not None:
            return ShellOutcome(phase="failed", block_state="cold", notice="scheduler compute shape: " + voided)
    if found:
        out.notice = f"{out.notice} {found}" if out.notice else found
    return out


async def _detect_submission(command: str, shape: str) -> Submission | None:
    """The scheduler job `command` starts by hand (sbatch/qsub/salloc, or srun outside a block), or None. The spend
    floor never sees one: the login shape is free, and from inside a block it is a new job beside the block. Worked
    out BEFORE the dispatch is counted (never between the count and the submit), off the event loop and outside
    app.lock, and never raising — recognising a submission must not fail or stall the command. A command the reading
    cannot finish (`scheduler_ops.Unanalysable`: nested too deep to read) reads as no submit here: no advisory, as
    before. Only a swarm's doors refuse it (`_swarm_door`)."""
    try:
        return await asyncio.to_thread(scheduler_ops._submission, command, inside_job=shape != "login")
    except Exception:  # noqa: BLE001 - advisory: a lexer surprise, or a command too deep to read, leaves it as it was
        return None


async def _dispatch_counted(
    app: AppCtx, rt: ShapeRuntime, runner: GlobusRunner, shape: str, session_id: str, command: str,
    payload: Callable[[], str], *, agent_call: bool, reset: bool = False, submission: Submission | None = None,
    guard: session_shell.Guard | None = None, result_key: str | None = None, env: Any = None,
    stop_key: str | None = None, sync_wait: float | None = None,
) -> ShellOutcome:
    """Submit `payload()` — a dispatch _ready_session counted in `rt.inflight` — wait the bounded sync-wait OFF the
    lock, and hand the count back on EVERY path. A failed submit is a dispatch failure like any other. A command still
    running past the wait comes back as a poll handle (`command` is what the handle records).

    A SENT task stays tracked while it can still report: the endpoint it was sent to is still bound and its shape's
    runner is the one it went out on (`tracked`). That holds even when a stop released the block and dropped the shape
    meanwhile — Executor.shutdown cancels only UNSENT tasks, and the SDK's result watcher still resolves sent ones —
    so the task keeps its handle (poll_task returns it; stop refuses honestly while it runs), but the dropped runtime is
    never rebuilt for it and nothing is noted on it. A teardown or re-bind abandons tasks (`_drop_all_shapes`), and a
    runner swapped for a new endpoint drains them (`_runner_for`); there it is reported, not tracked.

    `agent_call`: the agent's own run_shell / reset_session. If the CLIENT cancels it (Esc in Claude Code →
    notifications/cancelled → `_heartbeat` cancels this coroutine), in the sync-wait or queued for the lock after it,
    its command is not cancelled with it: untracked, a stop would answer a false 'down', a forced canary would queue
    behind it and read as a reap, and a second command could clobber the session. So the count is handed to a poll
    handle marked `client_cancelled` in ONE synchronous step (no await: a cancelled call must not wait for the lock, and
    nothing interleaves without one), and the cancellation propagates. An internal call (the scheduler ops, which run
    in their own login session, `_INTERNAL_SESSION`) that is cancelled is not tracked, as before. `reset`: the dispatch
    is a reset_session (its running notice says so).

    `guard`: the wrong-block guard `payload` carries (session_shell: the block job and this dispatch's nonce). A result
    the guard refused did NOT run: it becomes the reap of the confirmed block (warmth._wrong_block_outcome), here or —
    through the handle, which records the guard — whenever a poll resolves it, a client-cancelled call's command
    included. `env`: the session env's (nonce, activation) the payload carries (block environments), kept on the handle
    the same way — a refusal polled later is still a command that never ran (review S9).

    `sync_wait`: a shorter sync-wait than the runner's (an internal call that must hand back a poll handle within a
    bound of its own: `_stop_cancelled`).

    `stop_key`: the command is a stoppable login-shape command of the agent's (session_shell `wrap(stoppable=True)`,
    with this result key). A client cancel then also STOPS it (`_start_stop`, started in the same synchronous step as
    the handle: the pilot of 2026-12-16 — the cancelled command had held the login worker, and the cancel the agent sent
    next queued behind it until the job it was meant for ended).

    (A cancel BEFORE the submit — still in _ready_session — propagates from there with nothing counted or sent; the
    submit is synchronous, so once anything was sent the future is in hand.)"""
    counted: ShapeRuntime | None = rt  # the in-flight count _ready_session took, until it is handed back
    fut: Any = None  # the SDK future, once sent
    sub = submission  # the scheduler job the command submits by hand, if any (_run_shell finds it before the count)
    # the block it goes out on: its answer is proof of life for that block only — a reap or a rejection during the
    # sync-wait starts another, which it is no news about (warmth._same_block)
    sent_block = rt.block

    def tracked() -> bool:
        return rt.runner is runner and runner.endpoint_id == app.state.endpoint_id

    try:
        try:
            fut = runner.submit(payload())  # submit; wait a bounded time OFF the lock, else hand back a handle
            # on the record while it runs (#24): a server that restarts mid-command must still see it
            warmth._note_command_sent(app, shape, rt, fut, getattr(runner, "task_client", lambda: None)(),
                                      runner.walltime)
            res = await wait_result(fut, runner.timeout if sync_wait is None else min(runner.timeout, sync_wait))
        except concurrent.futures.CancelledError:
            # NOT this call (the client's cancel is asyncio's, handled below): the SDK cancelled the task before
            # sending it — its runner was closed under the call
            out = _never_sent_outcome(app)
        except TimeoutError as exc:
            if fut is None:  # the submit itself timed out: nothing was sent
                out = dispatch.failure_outcome(exc, "warm")
            else:  # still running past the sync-wait -> a poll handle, NOT a kill
                async with app.lock:
                    _hand_back(rt, sent_block)  # the handle takes over as the liveness signal, in the same locked step
                    counted = None
                    if not tracked():
                        return _released_under_outcome(app, None, runner.walltime)
                    task_id = _register_task(app, shape, session_id, command, fut, runner.walltime, runtime=rt,
                                             reset=reset, submission=sub, guard=guard, env=env, block=sent_block)
                    released = app.shapes.get(shape) is not rt
                    ended = released or not warmth._same_block(rt, sent_block)   # (ended while it waited)
                    out = _with_submission_notice(
                        _running_outcome(app, task_id, runner.walltime, reset=reset,
                                         block_state="cold" if ended else "warm",
                                         block_left_s=None if ended else _block_left_s(rt),
                                         from_start=rt.block.scheduler_start is not None,
                                         kills=getattr(runner, "kills_at_ceiling", True)), sub, shape)
                    gid = getattr(fut, "task_id", None)
                    if isinstance(gid, str) and batch.is_task_uuid(gid):
                        out.globus_task_id = gid
                        batch.record_interactive(app, gid, shape=shape, session_id=session_id,
                                                 result_key=result_key, handle=task_id)
                    if released:  # released under the call: tracked, but don't revive the shape
                        return _released_under_outcome(app, out, runner.walltime)
                    if not ended:
                        _note_dispatch(rt, out)  # the worker took our task -> it's alive
                    return out
        except Exception as exc:  # noqa: BLE001 - the submit or the task failed: a structured outcome, never a raise
            if stream_broke(fut) and callable(renew := getattr(runner, "renew", None)):
                renew("the result stream failed on this machine's side", fut)   # its Executor's next send: a new one
            out = dispatch.failure_outcome(exc, "warm")
        else:
            out = dispatch.complete_outcome(res, "warm")
        async with app.lock:
            _hand_back(rt, sent_block)
            counted = None
            if fut is not None:  # a future that failed on the client's side alone: the task may live on — evidence
                warmth._keep_lost_command(app, shape, rt, fut, getattr(runner, "task_client", lambda: None)(),
                                          ceiling_s=runner.walltime)
                warmth._note_command_done(app, fut)  # its result is in: off the record
            if guard is not None and (refused := warmth._guard_refusal(out, guard)) is not None:
                # refused on a replacement block: nothing ran, so no submission and no proof of life — the reap
                return warmth._wrong_block_outcome(app, shape, rt, guard, refused, reset=reset)
            out = _with_submission_notice(out, sub, shape)  # the command ran (or may have): its job is spend
            if app.shapes.get(shape) is not rt:  # released under the call: say so, and don't revive the shape
                sent = fut is not None and not fut.cancelled()
                return _released_under_outcome(app, out, runner.walltime) if sent else out
            if warmth._same_block(rt, sent_block):
                _note_dispatch(rt, out)
                # a facility block with a steward, its credential due: a rotation rides right behind this answer
                # (stewards.rotate_soon: scheduled, sent only if the block is idle within seconds; else nothing)
                stewards.rotate_soon(app, shape, rt)
            else:
                out.block_state = "cold"  # its block ended while it waited: its answer, but no news about the next
            return out
    except asyncio.CancelledError:
        if counted is not None:  # cancelled before the count was handed back
            _hand_back(rt, sent_block)
            counted = None
            if agent_call and fut is not None and not fut.done() and tracked():  # still running and reachable
                tid = _register_task(app, shape, session_id, command, fut, runner.walltime, client_cancelled=True,
                                     runtime=rt, reset=reset, submission=sub, guard=guard, env=env, block=sent_block)
                if stop_key is not None:
                    _start_stop(app, tid, session_id, stop_key)   # no await: the cancellation propagates at once
        raise
    finally:
        if counted is not None:  # an exception escaped before the count was handed back
            _hand_back(counted, sent_block)
        # the session is free for its next command: this one has returned, or is a poll handle that holds it now
        if agent_call:
            app.sessions_waiting.discard(session_id)


def _uncount(app: AppCtx, rt: ShapeRuntime, session_id: str, *, agent_call: bool) -> None:
    """Hand back what `_ready_session` counted for a dispatch that never reached `_dispatch_counted`: something between
    them raised (a ledger write, an env's activation). Left, the session read as still waiting for good, with no task
    to poll, and the shape's in-flight count leaked (review round 2). Nothing awaits between the count and here, so the
    block counted is still the shape's."""
    _hand_back(rt, rt.block)
    if agent_call:
        app.sessions_waiting.discard(session_id)


def _hand_back(rt: ShapeRuntime, block: Block) -> None:
    """Hand back one dispatch's count (`_ready_session`): the runtime's, and the block's it went out on."""
    rt.inflight -= 1
    block.waiting = max(0, block.waiting - 1)


# ---- a client-cancelled login-node command stops with its call (the pilot of 2026-12-16, product finding 1) ---------
# The session hpc-bridge's control commands run in — the stop of a cancelled command, the read of its own footprint
# (`_login_footprint`): reserved (`_RESERVED_SESSION_PREFIX`: no agent call may use it), and not the internal one, so a
# slow scheduler read of hpc-bridge's own still running there never refuses them as busy. Each is read-only as far as
# the session goes (no cd, no export), so two at once cannot disturb its cwd or env.
_CONTROL_SESSION = f"{_RESERVED_SESSION_PREFIX}-control"
# A stop's bound, from its send to its verdict: the stop itself takes session_shell.STOP_GRACE_S and a few seconds; the
# rest is for the login shape's free worker to take it (shapes.LOGIN_WORKERS: one more than an agent command needs).
STOP_WAIT_S = 60.0
_STOP_STATES = {"done": "stopped", "queued": "queued", "ended": "ended", "gone": "gone"}


def _start_stop(app: AppCtx, task_id: str, session_id: str, key: str) -> None:
    """Start the stop of the client-cancelled login-shape command `task_id` (`_stop_cancelled`) as a task of its own.
    Synchronous, with no await: a cancelled call starts it on its way out and propagates its cancellation at once. The
    task runs in a detached context (jobs.detached_context): no answer is waiting for it, so it rides no SSH connection
    — it goes to the login shape's free worker, or nowhere."""
    handle = app.tasks.get(task_id)
    if handle is None:
        return
    handle.stop = "sending"
    task = asyncio.get_running_loop().create_task(_stop_cancelled(app, handle, session_id, key),
                                                  context=jobmode.detached_context())
    handle.stop_task = task
    app.stop_tasks.add(task)
    task.add_done_callback(app.stop_tasks.discard)


async def _stop_verdict_first(app: AppCtx, task_id: str) -> None:
    """A client-cancelled login-shape command whose stop is still on its way: wait for the stop's verdict before
    anything reads the task. The stop KILLs the command's wrapper as its last step and says its verdict after, so the
    command's result comes back FIRST — and the answer that claims it is the last one to name the task: without the
    verdict it said only "hpc-bridge is stopping it", never what the stop found (a KILLed salloc whose allocation may
    bill, a PARTIAL stop) — review round 1 at 434b7d12, item 1. Bounded by the stop's own bound (it always ends with a
    verdict, "unknown" at worst); a wait cut short (the caller cancelled) leaves the stop running."""
    handle = app.tasks.get(task_id)
    stop = getattr(handle, "stop_task", None)
    if handle is None or handle.stop != "sending" or stop is None or stop.done():
        return
    await asyncio.wait({stop}, timeout=STOP_WAIT_S + 10.0)


async def _stop_cancelled(app: AppCtx, handle: TaskHandle, session_id: str, key: str) -> None:
    """Stop one client-cancelled login-shape command — `session_id`'s command with result key `key`, and nothing else
    (session_shell.stop_command: it kills only the process tree of the wrapper that carries that key, this user's) —
    over the login shape's channel as an internal read (`_Read`, never waiting for the login worker to be idle): it
    never provisions, never brings up a cold login shape, never goes to an endpoint bound since. Its verdict lands on
    the handle (`TaskHandle.stop`), which every later answer naming the task says; the command's own result still
    comes back through its task. A stop that could not be sent, or whose verdict did not come back, says so there:
    never "stopped" without the stop's own word."""
    # the endpoint the command went to (its runner's): the stop goes there, or nowhere (`_Read`: a re-bind since)
    eid = getattr(getattr(handle.runtime, "runner", None), "endpoint_id", None) or app.state.endpoint_id
    if eid is None:
        handle.stop = "unsent: no endpoint is bound"
        return
    try:
        script = session_shell.stop_command(Session(session_id, app.scratch_root), key)
        deadline = time.monotonic() + STOP_WAIT_S
        # its own sync-wait, a third of its bound (the login runner's is 120 s, past the stop's 60 s: review round 3 of
        # #386, item 1): a slow login node hands back a poll handle in time, polled for its verdict within the bound —
        # never lost as "unknown" while it still runs
        out = await asyncio.wait_for(
            _run_shell(app, script, session_id=_CONTROL_SESSION, shape="login", read=_Read(eid, False),
                       sync_wait=STOP_WAIT_S / 3), STOP_WAIT_S)
        while out.phase == "running" and out.task_id and (left := deadline - time.monotonic()) > 0:
            out = await asyncio.wait_for(_poll_task(app, out.task_id, wait=min(left, 30.0)), left + 5.0)
    except TimeoutError:
        handle.stop = f"unknown: hpc-bridge's stop did not answer within {STOP_WAIT_S:.0f} s"
        return
    except Exception as exc:  # noqa: BLE001 - a stop is best effort: its failure is said on the handle, never raised
        handle.stop = " ".join(f"unsent: {type(exc).__name__}: {exc}".split())[:240]
        return
    verdict = session_shell.stop_verdict(out.stdout)
    if verdict is None:
        why = " ".join(str(out.notice or f"its channel answered {out.phase}").split())[:200]
        handle.stop = f"{'unsent' if jobmode._sent_nothing(out) else 'unknown'}: {why}"
        return
    state, rest = verdict
    if state == "gone" and rest.startswith("replaced"):   # its pid is another command line now: an exec, maybe
        handle.stop = "gone: replaced"
    elif state == "done" and "sched-killed" in rest:      # a salloc/srun ignored TERM: its allocation may bill on
        handle.stop = "stopped: sched-killed"
    elif state == "partial":                              # TERM sent, the table unread after: some may still run
        handle.stop = "partial: sched" if "sched-" in rest else "partial"
    else:
        handle.stop = _STOP_STATES.get(state) or f"failed: {rest or 'it said nothing more'}"


# ---- hpc-bridge's own footprint on the login node (the pilot of 2026-12-16, its H9 and product finding 4) ------------
# A read is reused this long (`AppCtx.footprint`) — a read that failed too (a negative entry): a status polled often
# sends one `ps` a minute at most, never one a poll (review round 1 of #386, F1).
FOOTPRINT_REUSE_S = 60.0
# …and bounded by this: one `ps` on the node, sent only while a login worker is free (`_Read.spare`), so it never waits
# behind the agent's commands; past it the answer says "not read just now".
FOOTPRINT_WAIT_S = 4.0
_NOT_READ = ("hpc-bridge's own processes on the login node: not read just now (a read goes out only while a login "
             "worker is free; the next answer may carry it).")
_NOT_READ_LEFT = ("What the stop leaves on the login node: not read (no read during this stop came back; a read before "
                  "it is never said as what it left).")


def _footprint_eligible(app: AppCtx) -> str | None:
    """The endpoint a footprint read is for — one hpc-bridge stood up over SSH whose login shape is up now — else
    None (no read, and nothing said)."""
    eid = app.state.endpoint_id
    rt = app.shapes.get("login")
    if (eid is None or getattr(app.facility, "login_exec", None) is None or not _has_login_shape(app) or rt is None
            or rt.runner is None or rt.runner_stale or rt.block.warm_confirmed_at is None):
        return None
    return eid


def _footprint_held(app: AppCtx, eid: str) -> tuple[bool, LoginFootprint | None]:
    """(a read of `eid` within FOOTPRINT_REUSE_S is held, what it read — None for a read that failed)."""
    held = app.footprint
    if held is not None and held[0] == eid and time.monotonic() - held[1] < FOOTPRINT_REUSE_S:
        return True, cast("LoginFootprint | None", held[2])
    return False, None


async def _login_footprint(app: AppCtx, *, fresh: bool = False, bound: float | None = None
                           ) -> LoginFootprint | None:
    """hpc-bridge's own processes on the login node (hpc_bridge.footprint), from ONE read there — only on an endpoint
    hpc-bridge stood up over SSH whose login shape is up now: the read rides the login shape as an internal read
    (`_Read`: it never brings a cold login shape up, never provisions, never signs in, never goes to another endpoint)
    in hpc-bridge's control session, and only while a login worker is free (`spare`): with both busy it is not sent at
    all. Bounded by `bound`; reused for FOOTPRINT_REUSE_S — a failed read as well, as a negative entry — unless `fresh`
    (a stop's answer reads it again). None when there is no such read: nothing is then said of it, never a guess."""
    eid = _footprint_eligible(app)
    if eid is None:
        return None
    held, fp = _footprint_held(app, eid)
    if held and not fresh:
        return fp
    bound = FOOTPRINT_WAIT_S if bound is None else bound
    got: LoginFootprint | None = None
    if bound >= 0.5:
        try:
            out = await asyncio.wait_for(_run_shell(app, footprint.script(eid), session_id=_CONTROL_SESSION,
                                                    shape="login", read=_Read(eid, False, True)), bound)
            got = footprint.parse(getattr(out, "stdout", None))
        except Exception:  # noqa: BLE001 - a footprint is said only as read: a failed or slow read says nothing
            got = None
    if got is None and held and fresh:
        return fp   # a fresh read that did not come back: what was read within the minute stands, as read then
    if app.state.endpoint_id == eid:
        app.footprint = (eid, time.monotonic(), got)   # a failed read held too: no read a poll
    return got


def _footprint_soon(app: AppCtx) -> None:
    """A footprint read for the NEXT answer (status never waits for one): started in the background when nothing is
    held for the bound endpoint and none is on its way; its result (or its failure) is held as any read's."""
    eid = _footprint_eligible(app)
    busy = app.footprint_task is not None and not app.footprint_task.done()
    if eid is None or _footprint_held(app, eid)[0] or busy:
        return
    app.footprint_task = asyncio.get_running_loop().create_task(_login_footprint(app),
                                                                context=jobmode.detached_context())


_AnswerT = TypeVar("_AnswerT", EndpointStatus, ConnectFacilityResult, BatchStatus)
# connect_facility's answers that say nothing of a login node up: no read for them (it would find none, or not yet)
_NO_FOOTPRINT_PHASES = frozenset({"needs_login", "needs_preauth", "needs_facility_details", "proposed_facility_details",
                                  "choose_route", "unsupported", "failed", "provisioning"})


async def _with_footprint(app: AppCtx, out: _AnswerT, *, left: bool = False, fresh: bool = False,
                          wait: bool = True, bound: float | None = None, since: float | None = None) -> _AnswerT:
    """`out` with hpc-bridge's login-node footprint (`_login_footprint`) in its `login_footprint` and one sentence of
    its notice: its own `words`, after "Left on the login node:" on a stop's answer (`left`: what the stop leaves
    there — the endpoint stays for reuse). `wait` False (status): never waits — what is held, else "not read just now"
    and a read started for the next answer (`_footprint_soon`). Where a read was possible but none came back, the
    notice says it was not read (the skill: never a guess). Nothing at all where no read is possible. The words are
    rendered NOW from the read's time ("read 40 s ago": `footprint.said`), and a stop's answer (`left`) counts only a
    read made since `since` (the stop's start, epoch seconds) — never one from before it as what it left (review round
    2 of #386, C4)."""
    eid = _footprint_eligible(app)
    if eid is None:
        return out
    if left and since is None:
        since = time.time()   # a stop's answer: only a read made during this call is what it left
    if wait:
        fp = await _login_footprint(app, fresh=fresh, bound=bound)
    else:
        fp = _footprint_held(app, eid)[1]
        if fp is None:
            _footprint_soon(app)
    # read before this stop: not what it left (`read_at` keeps whole seconds: a second's slack)
    if fp is not None and left and since is not None and (footprint.ago(fp.read_at) or 0.0) > time.time() - since + 1.0:
        fp = None
    if fp is None:
        miss = _NOT_READ_LEFT if left else _NOT_READ   # ("hpc-bridge" stays lower-case, a sentence's start too)
        out.notice = f"{out.notice} {miss}" if out.notice else miss
        return out
    fp = footprint.said(fp)
    out.login_footprint = fp
    words = f"Left on the login node: {fp.words}." if left else f"{fp.words}."
    if words.startswith("no "):
        words = "N" + words[1:]
    out.notice = f"{out.notice} {words}" if out.notice else words
    return out


@_fills_spend
async def _run_shell(
    app: AppCtx, command: str, session_id: str = "default", shape: str = DEFAULT_SHAPE, *, agent_call: bool = False,
    confirm_spend: bool = False, agent: Agent = IMPLICIT, read: _Read | None = None, sync_wait: float | None = None,
) -> ShellOutcome:
    """`agent_call`: the agent's own command (the run_shell tool) — a client cancel keeps it tracked, and the internal
    session is off limits. Internal callers (the scheduler ops on the login shape) leave it False.

    `confirm_spend` (batch phase 2a, D2): the user's yes to a hand sbatch / qsub that this session's open envelope
    gated — it then runs with its jobs HELD and each is adopted (`jobs.adopt_hand_submits`). It never confirms a
    block (ensure_endpoint_up does).

    `read` (an internal read, `_login_reader`): never provisions — see `_not_up_for_read`."""
    if agent_call and session_id.startswith(_RESERVED_SESSION_PREFIX):
        return _reserved_session_outcome(session_id)
    # Before the dispatch is counted: once it is, nothing may await before its submit (a stop queued behind it must
    # find the command sent), and a cancel here propagates with nothing counted or sent.
    sub = await _detect_submission(command, shape)
    gate = jobmode.gate_envelope(app, sub) if agent_call else None
    if gate is not None and not confirm_spend:
        return jobmode.gated_outcome(app, gate, sub)  # type: ignore[arg-type]
    if gate is not None:
        return _said_landed(app, await _run_held(app, command, session_id, shape, gate, agent=agent))
    # block environments: the session's env, for the agent's own commands only (never hpc-bridge's internal session).
    # One still being built on the login node runs nothing yet — answered before anything is counted or sent.
    use = envs.for_command(app) if agent_call else envs.ForCommand()
    if use.building or use.failed is not None:
        return _env_outcome(app, shape, use)
    ready = await _ready_session(app, shape, session_id, agent, agent_call=agent_call, read=read)
    if isinstance(ready, ShellOutcome):
        ready._sent_nothing = True   # its session was never readied: nothing handed to a worker (jobs._sent_nothing)
        return _said_landed(app, ready) if agent_call else ready
    runner, session, rt, guard = ready
    try:
        # an agent's command also leaves its rc and output tail in the session dir (poll_task by Globus task id
        # outlives the service's 30-minute window and a restart that lost the handle: batch phase 1)
        key = secrets.token_hex(8) if agent_call else None
        nonce = secrets.token_hex(8)
        env_sh = envs.activation_sh(use.act, nonce) if use.act is not None else None
        shared = batch.shared_worker_note(app, rt) if agent_call and shape == DEFAULT_SHAPE else None
        # a billed shape's ceiling kills the command (runner._under_ceiling): the session dir says by when it is over
        kill_after = runner.walltime if getattr(runner, "kills_at_ceiling", False) else None
        # an agent's login-node command stops with its call (Esc): it can be found and stopped by its key alone
        stop_key = key if agent_call and shape == "login" else None
    except BaseException:
        _uncount(app, rt, session_id, agent_call=agent_call)
        raise
    out = await _dispatch_counted(app, rt, runner, shape, session_id, command,
                                  lambda: session_shell.wrap(command, session, guard=guard, result_key=key,
                                                             env_sh=env_sh, kill_after_s=kill_after,
                                                             stoppable=stop_key is not None),
                                  agent_call=agent_call, submission=sub, guard=guard, result_key=key,
                                  env=(nonce, use.act) if use.act is not None else None, stop_key=stop_key,
                                  sync_wait=sync_wait)
    if use.act is not None and (ref := envs.refusal(out.exit_code, out.stderr_snippet, nonce)) is not None:
        out.phase, out.notice = envs.refused(app, ref, use.act, out.stderr_snippet or "")
    if agent_call and (note := envs.take_note(app)):   # a pending env built (or not) since the last answer: said once
        out.notice = f"{out.notice} {note}" if out.notice else note
    if agent_call:
        out.env_failed = envs.take_failed(app)   # …and a failed one in its own field too (review G1)
    if shared:
        out.notice = f"{out.notice} {shared}" if out.notice else shared
    return _said_landed(app, out) if agent_call else out


def _env_outcome(app: AppCtx, shape: str, use: envs.ForCommand) -> ShellOutcome:
    """run_shell's answer when the session's env cannot take a command now (nothing ran, nothing was counted): still
    being rebuilt on the login node (`env_building`), or its rebuild failed (`failed`, in the words of what failed:
    the installer, or the runner — review U9)."""
    rt = app.shapes.get(shape)
    warm = rt is not None and rt.block.warm_confirmed_at is not None
    if use.building:
        return ShellOutcome(phase="env_building", block_state="warm" if warm else "cold",
                            notice=envs.building_words(use.info))
    key = use.info.key if use.info is not None else "?"
    return ShellOutcome(phase="failed", block_state="warm" if warm else "cold",
                        notice=(f"Nothing ran: the session's env {key} is not there — {use.failed} Ask for it again "
                                "with ensure_endpoint_up(env=…), choose another, or none with env={}."))


async def _run_held(app: AppCtx, command: str, session_id: str, shape: str, envelope: dict, *,
                    agent: Agent = IMPLICIT) -> ShellOutcome:
    """D2 after the user's yes (round 3, the user's decision): the hand submit runs UNMODIFIED, inside one remote shell
    that lists the user's jobs immediately before it and — into the session dir — immediately after it ends
    (`jobs.hand_command`); its `hand` ledger row is written in the same locked step as the dispatch's count, with no
    await between (`jobs.open_hand`). Whatever the outcome, the jobs that appeared are adopted after the fact
    (`jobs.finish_hand`) — or, for a command still running, by the next call once it ends; never cancelled by
    hpc-bridge on its own. With nothing submitted, #176's advisory is kept."""
    ready = await _ready_session(app, shape, session_id, agent, agent_call=True)
    if isinstance(ready, ShellOutcome):
        return ready
    runner, session, rt, guard = ready
    try:
        hand = jobmode.open_hand(app, envelope, session)   # sync: nothing awaits between the count and the submit
        key = secrets.token_hex(8)
        held = jobmode.hand_command(app, hand, command)
        kill_after = runner.walltime if getattr(runner, "kills_at_ceiling", False) else None
    except BaseException:
        _uncount(app, rt, session_id, agent_call=True)
        raise
    out = await _dispatch_counted(app, rt, runner, shape, session_id, command,
                                  lambda: session_shell.wrap(held, session, guard=guard, result_key=key,
                                                             kill_after_s=kill_after),
                                  agent_call=True, submission=None, guard=guard, result_key=key)
    out, found = await jobmode.finish_hand(app, hand, out)
    if not found:
        sub = await _detect_submission(command, shape)
        out = _with_submission_notice(out, sub, shape)
    return out


@_fills_spend
async def _reset_session(
    app: AppCtx, session_id: str = "default", shape: str = DEFAULT_SHAPE, *, agent_call: bool = False,
    agent: Agent = IMPLICIT,
) -> ShellOutcome:
    if agent_call and session_id.startswith(_RESERVED_SESSION_PREFIX):
        return _reserved_session_outcome(session_id)
    ready = await _ready_session(app, shape, session_id, agent, agent_call=agent_call)
    if isinstance(ready, ShellOutcome):
        return _said_landed(app, ready) if agent_call else ready
    runner, session, rt, guard = ready
    # A reset is a task like any other: queued behind work on the worker it can outlive the sync-wait (a poll handle)
    # or be cancelled mid-wait (tracked) — untracked, it would keep the endpoint asking for a block after a stop. It is
    # guarded like a command: on a replacement block it would be work there unasked, and a reset that "succeeded" there
    # would refresh the trust window and hide the replacement from the next check.
    out = await _dispatch_counted(app, rt, runner, shape, session_id, "reset_session",
                                  lambda: session_shell.reset_command(session, guard=guard),
                                  agent_call=agent_call, reset=True, guard=guard)
    return _said_landed(app, out) if agent_call else out


@_fills_spend
async def _poll_task(app: AppCtx, task_id: str, wait: float = 0.0) -> ShellOutcome:
    """Retrieve a running task's result (or report it still running). Optionally block up to `wait`
    seconds for it OFF the lock, then re-check under the lock.

    A pending future is only 'running' if something can still resolve it. If the endpoint behind the
    task is offline/gone (torn down by us or by someone else, a facility outage), the future never
    resolves and an agent would poll forever — seen live 2026-08-19: 25 polls over 20 minutes after
    another process deleted the endpoint. So a pending task on a dead endpoint is reported as a
    terminal `failed` (orphaned) and its handle dropped. One still pending past its ceiling (counted from its
    submit) is still `running` — it may be queued behind another task or a relaunching block, or lost — and the
    notice says so and what, for its shape, can abandon it. A client-cancelled login-shape command whose stop is still
    on its way is read only once the stop has its verdict (within the stop's own bound: `_stop_verdict_first`)."""
    wait = max(0.0, min(wait, 600.0))  # a bounded courtesy wait; never an unbounded tool hang
    if task_id not in app.tasks and batch.is_task_uuid(task_id):
        # a Globus task id: the live handle that carries it, else a batch row or an interactive task in the ledger —
        # which a new server answers too (batch phase 1)
        handle_id = next((tid for tid, h in app.tasks.items() if getattr(h.future, "task_id", None) == task_id), None)
        if handle_id is not None:
            task_id = handle_id
        elif (by_uuid := await batch.poll_uuid(app, task_id)) is not None:
            return by_uuid
    # a stop of its command still on its way (a client-cancelled login-shape call): its verdict first, so whichever
    # answer claims the result says what the stop did
    await _stop_verdict_first(app, task_id)
    async with app.lock:
        resolved = _resolve_task(app, task_id)
        if resolved is not None:
            return resolved
        handle = app.tasks[task_id]  # resolved is None => the still-running handle is present
        ceiling_s, cancelled, reset = handle.ceiling_s, handle.client_cancelled, handle.reset
    # A poll_task call cancelled anywhere below drops nothing: the handle is only ever popped once the task resolved
    # (or its endpoint is gone), and a cancellation propagates past every await here.
    if wait > 0:
        # in slices, each on the handle's CURRENT future: another call may settle it from a look meanwhile, into a
        # future of our own (warmth._settle_handle) — the SDK's it captured would never resolve (review round 4)
        until = time.monotonic() + wait
        while (left := until - time.monotonic()) > 0:
            cur = app.tasks.get(task_id)
            if cur is None or cur.future.done():
                break
            try:
                await wait_result(cur.future, min(left, 1.0))
            except Exception:  # noqa: BLE001 - the re-resolve reads the true state (done / failed / cancelled)
                pass
        async with app.lock:
            resolved = _resolve_task(app, task_id)
            if resolved is not None:
                return resolved
            still = app.tasks.get(task_id)  # re-read: a rebuild may have re-registered the task
            if still is not None:
                ceiling_s = still.ceiling_s
    # Its result may be at the service though the result stream never brought it (a laptop asleep, a dropped
    # connection): one look by its task id (at most every runner.LOOK_EVERY_S), off the lock
    if (looked := await _look_up_task(app, task_id)) is not None:
        return looked
    # Still pending: can anything resolve it? (web call — off the lock; then claim under the lock)
    if await _endpoint_gone(app):
        async with app.lock:
            resolved = _resolve_task(app, task_id)  # it may have raced to done in the meantime
            if resolved is not None:
                return resolved
            orphan = app.tasks.pop(task_id, None)
            if orphan is not None:
                rt = app.shapes.get(orphan.shape)
                if rt is not None and (orphan.runtime is None or orphan.runtime is rt):
                    # its endpoint is gone: the block's clock stops with the verdict — but D9's, which one status read
                    # never stops (review round 3, N5: after a reap the earlier block's task shares the runtime)
                    warmth._bank_unless_behind(app, orphan.shape, rt)
                return _orphaned_outcome(app, task_id)
    still = app.tasks.get(task_id)
    # its block was released under it (its runtime is no longer the shape's) or ended since it was sent (a reap, a
    # rejection, a switch: another `Block`): what it runs on reads cold, as in the call's own result
    current = app.shapes.get(handle.shape)
    block: Literal["warm", "cold"] = "warm" if warmth._same_block(current, handle.block) else "cold"
    if still is not None and warmth._past_ceiling(still):
        return _past_ceiling_outcome(app, task_id, ceiling_s, shape=still.shape, session_id=still.session_id,
                                     facility_mep=not _has_login_shape(app), block_state=block,
                                     lost_in=still.ceiling_s + warmth._LOST_TASK_GRACE_S
                                     - (time.monotonic() - still.submitted_at))
    return _running_outcome(app, task_id, ceiling_s, client_cancelled=cancelled, reset=reset, block_state=block,
                            block_left_s=_block_left_s(current) if block == "warm" else None,
                            from_start=current is not None and current.block.scheduler_start is not None,
                            kills=handle.shape != "login", stop=handle.stop if still is None else still.stop)


async def _look_up_task(app: AppCtx, task_id: str) -> ShellOutcome | None:
    """A poll handle's task looked up at the web service by its task id (the runner's `look_up`: a read, never a
    send) — for a result the Executor's result stream did not bring. Its outcome when the service holds one (a success
    or a failure), settled into the handle as a future of our own, dated by when it ended (warmth._settle_handle) and
    said as read from the service; None while the service has it pending, when it was looked up within
    runner.LOOK_EVERY_S, or when it cannot be read. A future the SDK failed on the client's side alone is not looked up
    here: it resolves as a lost command, as before (warmth._keep_lost_command)."""
    handle = app.tasks.get(task_id)
    rt = getattr(handle, "runtime", None) if handle is not None else None
    runner = getattr(rt, "runner", None) or getattr(app.shapes.get(handle.shape) if handle else None, "runner", None)
    look_up = getattr(runner, "look_up", None)
    if handle is None or not callable(look_up) or handle.future.done():
        return None
    sdk_future = handle.future
    look = await look_up(sdk_future)
    if look is None or look.state not in ("success", "failed"):
        return None
    async with app.lock:
        if app.tasks.get(task_id) is not handle:
            return None   # another poll claimed it meanwhile: this one reads as it would have
        if handle.future is sdk_future:
            warmth._settle_handle(app, handle, look)
        # (else another call settled it meanwhile: its own future carries the verdict — review round 4)
        out = warmth._resolve_task(app, task_id)
    if out is not None:
        note = ("its result was read from Globus Compute by its task id: the result stream to this server had not "
                "delivered it (hpc-bridge opened a new one for what comes next)")
        out.notice = f"{out.notice} ({note})" if out.notice else f"{note[:1].upper()}{note[1:]}."
    return out


@_fills_spend
async def run_shell(command: str, ctx: Context, session_id: str = "default", shape: str = DEFAULT_SHAPE
                    ) -> ShellOutcome:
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
    task, so the block would idle-release out from under it (issue #21)."""
    return await run_shell_reach(command, ctx, session_id, shape)


# run_shell with the reach tools on (HPC_BRIDGE_REACH=1): an envelope's yes and a swarm's node, after its own words
_RUN_SHELL_REACH_DOC = """
    While a budget envelope of this session is open (submit_job), a hand sbatch/qsub answers
    phase="needs_confirmation" and runs nothing; after the user's yes, call it again with confirm_spend=True: its jobs
    are held, adopted into the envelope (`jobs`, their job- ids) and released. confirm_spend never confirms a block.

    In a swarm, `node` is a node handle ("hnd-…", from assign_node): the command runs on that node of the swarm's job,
    in `session_id`'s shell there, through the node's counterpart (never a block); a long one is polled with
    poll_task("hnd-….n"). phase="no_answer": the node's answer did not come back in time, so what the command did is
    unknown (not failed) — the notice says what to do. The node is your own: give it back with cancel("hnd-…")."""


@_fills_spend
async def run_shell_reach(
    command: str, ctx: Context, session_id: str = "default", shape: str = DEFAULT_SHAPE, confirm_spend: bool = False,
    node: str | None = None,
) -> ShellOutcome:
    try:
        app, agent = ctx.request_context.lifespan_context, resolve_agent(ctx)
        if node is not None:
            return await swarm_nodes.node_shell(app, agent, node, command, session_id, shape, confirm_spend)
        if (got := await _swarm_door(app, agent, command, shape, confirm_spend)) is not None:
            return _refused_shell(app, shape, got[1], got[0])   # a billed path in a swarm: refused at once
        if agent.foreign(session_id):
            return _foreign_session_outcome(app, shape)
        # cut only here: _run_shell's own callers read it whole
        return dispatch.for_agent(await _heartbeat(ctx, _run_shell(
            app, command, _agent_session(agent, session_id), shape, agent_call=True, confirm_spend=confirm_spend,
            agent=agent), "run_shell", state=lambda t: _command_words(app, shape, t)))
    except Exception as exc:  # noqa: BLE001
        return _error_outcome(exc)


@_fills_spend
async def poll_task(task_id: str, ctx: Context, wait: float = 0.0) -> ShellOutcome:
    """Retrieve the result of a long task that run_shell returned as phase="running" (with a task_id).

    Returns phase="complete" (exit_code, stdout, stderr) once the task finishes, or phase="running"
    if it's still going — poll again. `wait` optionally blocks up to that many seconds for the result
    before returning (at most 600; default 0 = check once and return now): one call can wait out a long
    task, where a `sleep N; squeue` loop in run_shell on the login shape would hold its only worker. The task runs
    up to the block walltime and the block stays warm while it runs, so a long job never needs detaching. An unknown
    or ended task_id returns a failed outcome explaining why (already retrieved, or the block was
    stopped/repointed). One with no result past its ceiling still reads phase="running" — it may only be queued
    behind a relaunching block — and its notice says how to abandon it instead. A swarm node's command (a task_id
    "hnd-….n") waits at most 60 s a call (the node's own cap): a longer `wait` is cut to 60, and a running answer
    says so — poll again; phase="no_answer" is an answer that did not come back in time (unknown, not failed)."""
    try:
        if isinstance(task_id, str) and task_id.startswith("hnd-"):   # a swarm node's command (run_shell(node=…))
            return await swarm_nodes.poll(ctx.request_context.lifespan_context, resolve_agent(ctx), task_id, wait)
        return dispatch.for_agent(
            await _heartbeat(ctx, _poll_task(ctx.request_context.lifespan_context, task_id, wait), "poll_task",
                             state=_doing("waiting for the task's result"))
        )
    except Exception as exc:  # noqa: BLE001 - never crash the tool; return a structured failure
        return _error_outcome(exc)


@_fills_spend
async def reset_session(
    ctx: Context, session_id: str = "default", shape: str = DEFAULT_SHAPE
) -> ShellOutcome:
    """Clear a session's persisted working directory and environment (fresh slate). Like run_shell, a reset still
    waiting past the sync-wait (queued behind other work on the block) comes back phase="running" with a task_id."""
    try:
        app, agent = ctx.request_context.lifespan_context, resolve_agent(ctx)
        if shape == DEFAULT_SHAPE and (got := await _swarm_refusal(app, agent)) is not None:
            return _refused_shell(app, shape, got[1], got[0])   # the block's session needs the block: refused at once
        if agent.foreign(session_id):
            return _foreign_session_outcome(app, shape)
        return dispatch.for_agent(await _heartbeat(ctx, _reset_session(
            app, _agent_session(agent, session_id), shape, agent_call=True, agent=agent), "reset_session",
            state=lambda t: _command_words(app, shape, t)))
    except Exception as exc:  # noqa: BLE001 - never crash the tool; return a structured failure
        return _error_outcome(exc)


# ---- batch phase 1: run_batch / status / cancel (hpc_bridge.batch; vault `Planned/Batch and swarm execution.md`) ---

batch.login_runner = _login_runner   # the free login-shape channel the batch engine's markers and job looks ride
batch.login_reader = _login_reader   # …and a read on it that never provisions (a queued Job's estimated start)
batch.login_busy = lambda app: _busy_session(app, "login", _INTERNAL_SESSION)   # an op of ours still holds it
batch.login_idle = lambda app: _login_idle(app)   # the login shape up, its worker running nothing (a catch-up's wait)


async def _batch_ensure_up(app: AppCtx, confirm_spend: bool, size: Any = None, *,
                           agent: Agent = IMPLICIT) -> EndpointStatus:
    # a check that passed within the canary TTL stands (`recheck`): run_batch right after ensure_endpoint_up said `up`
    # sent a second one, which under load outlived the canary wait and voided a live block's confirmation
    # (the env's note and a pending env's failure are left for run_batch's own answer: `_run_batch`, review round 1)
    if size is None:
        return await _ensure_endpoint_up(app, DEFAULT_SHAPE, confirm_spend=confirm_spend, recheck=False, say_env=False,
                                         agent=agent)
    # batch row sizing: the block derived from the rows (sizing.DerivedBlock), asked for as ensure_endpoint_up's size —
    # its cores, memory and GPUs per node (or a whole node, where the partition hands out no less), one node — and its
    # workers (slots + 1) where the template takes them
    # one node: named only where the session asked for more (a facility template that renders no nodes_per_block would
    # refuse the key it already defaults to one)
    uec = app.shapes["compute"].user_endpoint_config if "compute" in app.shapes else warmth._seed_uec(app, "compute")
    try:
        nodes = 1 if int(uec.get("nodes_per_block") or 1) > 1 else None
    except (TypeError, ValueError):
        nodes = 1
    if size.whole_node:
        return await _ensure_endpoint_up(app, DEFAULT_SHAPE, confirm_spend=confirm_spend, whole_node=True,
                                         gpus=size.gpus, nodes=nodes, recheck=False, workers=size.workers,
                                         say_env=False, agent=agent)
    return await _ensure_endpoint_up(app, DEFAULT_SHAPE, confirm_spend=confirm_spend, cores=size.cores,
                                     memory_gb=size.memory_gb, gpus=size.gpus, nodes=nodes, recheck=False,
                                     workers=size.workers, say_env=False, agent=agent)


def _say_env(app: AppCtx, out: Any) -> Any:
    """A tool's answer that is not ensure_endpoint_up's or run_shell's (run_batch, submit_job): what became of a
    pending env since the last answer, said in its notice, and a failed one in its `env_failed` (review round 1: the
    tools' own ensure-ups had taken them, and their answers dropped them). And who a Globus login their ensure-up
    waited for landed as (`_said_landed`)."""
    note = envs.take_note(app)
    failed = envs.take_failed(app)
    if note:
        out.notice = f"{out.notice} {note}" if out.notice else note
    if failed is not None:
        out.env_failed = failed
    return _said_landed(app, out)


@_fills_spend
async def _run_batch(
    app: AppCtx, command: str | None = None, rows: list[Any] | None = None, task_walltime_s: float | None = None,
    results_dir: str | None = None, session_id: str = "default", shape: str = DEFAULT_SHAPE, idempotent: bool = False,
    confirm_spend: bool = False, batch_id: str | None = None, cores: int | None = None, memory_gb: float | None = None,
    gpus: int | None = None, concurrency: int | None = None, pin: bool | None = None, pilot: int = 0,
    env: Any = None, campaign_id: str | None = None, agent: Agent = IMPLICIT,
) -> BatchStatus:
    if _no_facility_bound(app) and batch_id is None:
        return BatchStatus(phase="refused", reason="no facility connected", notice=_no_facility_notice(app))
    if isinstance(command, str) and batch_id is None:
        sub = await _detect_submission(command, shape)
        if sub is not None and {"sbatch", "qsub"} & {sub.command, *sub.names}:   # review A6
            return BatchStatus(
                phase="refused", reason="template submits jobs",
                notice=("Refused, nothing was recorded or run: the template submits a scheduler job per row "
                        f"(`{next(n for n in (*sub.names, sub.command) if n in ('sbatch', 'qsub'))}`) — each would be "
                        "a billed job outside every envelope and the confirmed block. Use submit_job with array=… "
                        "(one job, every row a task, {index} in the command), or a run_batch template that does the "
                        "work itself on the block."))
    async def ensure_up(app: AppCtx, confirm_spend: bool, size: Any = None) -> EndpointStatus:
        return await _batch_ensure_up(app, confirm_spend, size, agent=agent)   # the caller's own yes (swarm phase 2)

    out = await batch.run_batch(app, ensure_up=ensure_up, command=command, rows=rows,
                                task_walltime_s=task_walltime_s, results_dir=results_dir, session_id=session_id,
                                shape=shape, idempotent=idempotent, confirm_spend=confirm_spend, batch_id=batch_id,
                                cores=cores, memory_gb=memory_gb, gpus=gpus, concurrency=concurrency, pin=pin,
                                pilot=pilot, env=env, campaign_id=campaign_id, agent_id=agent.consent)
    _say_env(app, out)
    envs.mark_said(app, out.notice)   # the install warning: said once, by the answer that carries it (R2-S10)
    return out


@_fills_spend
async def _status(app: AppCtx, id: str | None = None, detail: str = "summary", offset: int = 0,  # noqa: A002
                  limit: int = 50, wait_s: float = 0.0, facility: str | None = None,
                  active_only: bool = False, *, agent: Agent = IMPLICIT) -> BatchStatus:
    if id is None or id == "":   # no id: the ledger's listing — a read, which starts nothing
        # …and, the login node up on an endpoint hpc-bridge stood up over SSH, what of hpc-bridge's runs there (one
        # read on the free login shape, reused for a minute; never brought up for it)
        return await _with_footprint(app, batch.listing(app, offset=offset, limit=limit, facility=facility,
                                                        active_only=active_only), wait=False)
    if isinstance(id, str) and id.startswith("swm-"):   # swarm phase 3: its job and its nodes
        return await swarm_nodes.status(app, agent, id)
    if isinstance(id, str) and id.startswith(("job-", "env-")):   # batch phase 2a: Jobs mode and the envelope
        return await jobmode.status(app, id)
    if isinstance(id, str) and id.startswith("camp-"):   # batch phase 3a: a campaign
        return await poolmode.status_campaign(app, id)
    return await batch.status(app, id, detail=detail, offset=offset, limit=limit, wait_s=wait_s)


async def _cancel(app: AppCtx, id: str, mode: str = "drain", *,  # noqa: A002 - the tool's own name
                  agent: Agent = IMPLICIT) -> CancelResult:
    if isinstance(id, str) and id.startswith("swm-"):   # its coordinator ends the swarm (and its job)
        return await swarm_nodes.cancel_swarm(app, agent, id, mode)
    if isinstance(id, str) and id.startswith("hnd-"):   # a node given back (exactly a handle: never a task id)
        return await swarm_nodes.release(app, agent, id, mode)
    if isinstance(id, str) and id.startswith(("job-", "env-")):
        return await jobmode.cancel(app, id, mode)
    if isinstance(id, str) and id.startswith("camp-"):   # batch phase 3a: a campaign
        return await poolmode.cancel_campaign(app, id, mode)
    return await batch.cancel(app, id, mode=mode)


@jobmode.counts_call("submit_job", lambda exc, app, *_a, **_kw: JobStatus(
    phase="busy", reason=jobmode.CALL_IN_FLIGHT, notice=f"Not submitted, and not refused: {exc}."), binds=True)
async def _submit_job(
    app: AppCtx, command: str | None = None, session_id: str = "default", account: str | None = None,
    partition: str | None = None, nodes: int | None = None, cores: int | None = None, memory_gb: float | None = None,
    gpus: int | None = None, whole_node: bool | None = None, walltime: str | None = None, array: str | None = None,
    depends_on: list[str] | None = None, adopt: str | None = None, envelope: dict | None = None,
    confirm_spend: bool = False, exclude_jobs: list[str] | None = None, env: Any = None, *, agent: Agent = IMPLICIT,
) -> JobStatus:
    if _no_facility_bound(app):
        return JobStatus(phase="refused", reason="no facility connected", notice=_no_facility_notice(app))
    if app.state.endpoint_id is None and _has_login_shape(app):
        # the free login shape the job is written and sent over (the env's note is this tool's answer's: `_say_env`)
        st = await _ensure_endpoint_up(app, "login", say_env=False)
        if st.status not in ("up", "provisioning") or app.state.endpoint_id is None:
            down = f"The login shape is not up ({st.status}): {st.notice or ''}".strip()
            return _say_env(app, JobStatus(phase="refused", reason="login shape", notice=down))
    if app.state.endpoint_id is not None and _has_login_shape(app):
        # an earlier server's blocks, read before the meter names what it counts (as open_campaign does): each is
        # hpc-bridge's own, never "not started by hpc-bridge" (review round 1, S2); a ledger read when none is open
        await earlier.refresh(app, app.state.endpoint_id, _login_runner(app))
    out = await jobmode.submit_job(
        app, command=command, session_id=session_id, account=account, partition=partition, nodes=nodes, cores=cores,
        memory_gb=memory_gb, gpus=gpus, whole_node=whole_node, walltime=walltime, array=array,
        depends_on=depends_on, adopt=adopt, envelope=envelope, confirm_spend=confirm_spend,
        exclude_jobs=exclude_jobs, env=env, agent_id=agent.consent)
    _say_env(app, out)
    envs.mark_said(app, out.notice)   # the install warning: said once, by the answer that carries it (R2-S10)
    return out


@_fills_spend
async def run_batch(
    ctx: Context, command: str | None = None, rows: list[Any] | None = None, task_walltime_s: float | None = None,
    results_dir: str | None = None, session_id: str = "default", shape: str = DEFAULT_SHAPE, idempotent: bool = False,
    confirm_spend: bool = False, batch_id: str | None = None, cores: int | None = None, memory_gb: float | None = None,
    gpus: int | None = None, concurrency: int | None = None, pin: bool | None = None, pilot: int = 0,
    env: EnvRequest | None = None, campaign_id: str | None = None,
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
    with run_batch(batch_id=…, confirm_spend=True). `idempotent=True` lets a row lost with its worker run again; it
    also decides whether rows killed at the default memory (the block's share, not a size the user chose) run again
    once the user resizes the batch — without it they stay failed.
    `env` (as ensure_endpoint_up's; omitted: the session's env) is the batch's own: every row runs in it, the session's
    stays the session's, and no new block is asked for; a row whose env is gone from its node runs nothing and waits
    for its rebuild. A batch's env is fixed at its start: env= with batch_id= is refused.
    `campaign_id` (open_campaign's `camp-…`): the rows go to that campaign's OWN pool — several blocks, never the
    session's — with no spend question (the campaign's envelope is the approval); the pool's size is the rows' (no
    cores=/memory_gb=/gpus=/concurrency=), and task_walltime_s must be at most the campaign's own. A paused campaign
    admits nothing: resume it on the user's yes with open_campaign(campaign_id=…, confirm_spend=True).
    Follow it with status(id, wait_s=60); stop it with cancel(id)."""
    try:
        app, agent = ctx.request_context.lifespan_context, resolve_agent(ctx)
        if (got := await _swarm_refusal(app, agent)) is not None:
            return BatchStatus(phase="refused", reason=got[0], notice=got[1])
        if agent.foreign(session_id):
            return BatchStatus(phase="refused", reason="session_of_another_agent", notice=_FOREIGN_SESSION)
        return await _heartbeat(ctx, _run_batch(
            app, command, rows, task_walltime_s, results_dir, _agent_session(agent, session_id), shape,
            idempotent, confirm_spend, batch_id, cores, memory_gb, gpus, concurrency, pin, pilot, env, campaign_id,
            agent=agent), "run_batch")
    except Exception as exc:  # noqa: BLE001 - never crash the tool; return a structured refusal
        return BatchStatus(phase="refused", reason=f"{type(exc).__name__}: {exc}",
                           notice=f"run_batch failed: {type(exc).__name__}: {exc}")


async def submit_job(
    ctx: Context, command: str | None = None, session_id: str = "default", account: str | None = None,
    partition: str | None = None, nodes: int | None = None, cores: int | None = None, memory_gb: float | None = None,
    gpus: int | None = None, whole_node: bool | None = None, walltime: str | None = None, array: str | None = None,
    depends_on: list[str] | None = None, adopt: str | None = None, envelope: EnvelopeRequest | None = None,
    confirm_spend: bool = False, exclude_jobs: list[str] | None = None, env: EnvRequest | None = None,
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
    try:
        app, agent = ctx.request_context.lifespan_context, resolve_agent(ctx)
        if (got := await _swarm_refusal(app, agent)) is not None:
            return JobStatus(phase="refused", reason=got[0], notice=got[1])
        if agent.foreign(session_id):
            return JobStatus(phase="refused", reason="session_of_another_agent", notice=_FOREIGN_SESSION)
        return await _heartbeat(ctx, _submit_job(
            app, command, _agent_session(agent, session_id), account, partition, nodes, cores, memory_gb,
            gpus, whole_node, walltime, array, depends_on, adopt,
            envelope.model_dump() if envelope is not None else None, confirm_spend, exclude_jobs, env, agent=agent),
            "submit_job")
    except Exception as exc:  # noqa: BLE001 - never crash the tool; return a structured refusal
        return JobStatus(phase="refused", reason=f"{type(exc).__name__}: {exc}"[:200],
                         notice=f"submit_job failed: {type(exc).__name__}: {exc}"[:400])


@_fills_spend
async def status_tool(ctx: Context, id: str | None = None, detail: str = "summary",  # noqa: A002
                      offset: int = 0, limit: int = 50, wait_s: float = 0.0, facility: str | None = None,
                      active_only: bool = False) -> BatchStatus:
    """How a batch (a `batch-…` id from run_batch) stands: counts by state, and the rows themselves with
    detail="failed" (failed / lost ones, with exit codes) or detail="page" (every row, `offset`/`limit`). `wait_s` (at
    most 60) waits until the batch ends, a row fails, is lost or is of unknown fate, or its phase changes — rows that
    complete cleanly are counted, not waited on. It collects results and keeps a running batch going; it never
    resumes a paused one (phase="needs_confirmation": see `reason`). From another hpc-bridge server it reads the
    ledger (`owner` names the server that runs the batch). A `job-…` id (submit_job) answers kind="job" with `job`
    (state, exit code, charged and still committed, the scheduler's reason) and its `envelope`; an `env-…` id answers
    kind="envelope": what it holds, what remains, what still bills — each read with one scheduler call. With NO id it
    lists the ledger (kind="list", `entries`): every batch, job, envelope, campaign and swarm (its nodes by state),
    active first then newest, a page at a time (`offset`/`limit`), optionally only `facility`'s or only active ones
    (`active_only`); a pure read that starts
    nothing, and names any active record that looks abandoned (`stale`). A `camp-…` id (open_campaign) answers
    kind="campaign" with `campaign` (its state, window, chunk, blocks seen, rows by state) and its `envelope`; phase
    open | needs_confirmation (paused: `reason`) | draining (aborting) | closed. A `swm-…` id (open_swarm) answers
    kind="swarm" with `swarm`: its job, each node's state and busy, held and free node-hours (a worker sees its own
    node only)."""
    try:
        return await _heartbeat(ctx, _status(ctx.request_context.lifespan_context, id, detail, offset, limit, wait_s,
                                             facility, active_only, agent=resolve_agent(ctx)), "status")
    except Exception as exc:  # noqa: BLE001
        return BatchStatus(batch_id=id, phase="refused", reason=f"{type(exc).__name__}: {exc}",
                           notice=f"status failed: {type(exc).__name__}: {exc}")


async def cancel_tool(ctx: Context, id: str, mode: str = "drain") -> CancelResult:  # noqa: A002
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
    drain: its commands get TERM, then the job ends ("down" once the scheduler lists it no more). An `hnd-…` id (a
    node handle): the node given back — free, still billed, given again with assign_node."""
    try:
        return await _heartbeat(ctx, _cancel(ctx.request_context.lifespan_context, id, mode,
                                             agent=resolve_agent(ctx)), "cancel")
    except Exception as exc:  # noqa: BLE001
        return CancelResult(id=str(id), status="refused", notice=f"cancel failed: {type(exc).__name__}: {exc}")


# ---- batch phase 2b: export_handoff, the endpoint handoff (hpc_bridge.handoff; design §8) ----------------------------

async def _export_handoff(app: AppCtx, user_endpoint_config: Any = None, expires_hours: Any = handoff.DEFAULT_EXPIRES_H,
                          confirm_spend: bool = False, env: Any = None) -> handoff.HandoffResult:
    if app.state.endpoint_id is not None:   # an earlier server's block still billing here: read before the canary
        await earlier.refresh(app, app.state.endpoint_id, _login_runner(app) if _has_login_shape(app) else None)
    out = await handoff.export(app, user_endpoint_config, expires_hours, confirm_spend, env=env)
    if (out.phase == "needs_confirmation" or confirm_spend) and (beside := earlier.handoff_note(app)):
        out.notice = beside + (out.notice or "")   # its billed canary starts a block beside it: named, as ensure does
    envs.mark_said(app, out.notice)   # the install warning: said once, by the answer that carries it (R2-S10)
    return out


async def export_handoff(ctx: Context, user_endpoint_config: dict[str, Any], expires_hours: float = 24.0,
                         confirm_spend: bool = False, env: EnvRequest | None = None) -> handoff.HandoffResult:
    """Hand a Globus Compute endpoint to an orchestrator (the consumer) that runs its own work on it: validate the
    consumer's EXACT user endpoint config with one billed canary, then export a data-only record (`hpc-bridge.handoff`
    v1) the consumer reads.

    `user_endpoint_config`: the consumer's config, in the facility template's own key names (queue, account, walltime,
    nodes_per_block, max_blocks, min_blocks, max_workers_per_node, available_accelerators, scheduler_options,
    worker_init, …) or hpc-bridge's (partition); the facility's defaults fill what it leaves out. Every value must be
    data the template renders: a key the template does not use, or its schema refuses, is refused by name — never
    dropped — and `scheduler_options` may carry only harmless directives (a job name, mail, filesystems): one that sets
    the nodes, time, queue, account, GPUs, an array or the output path is refused; use the config's own key. The
    `worker_init` value is the consumer's own code: it runs as shell in the canary's block and in every block of the
    consumer's pool, by design. `expires_hours`: how long the record is good for, from the user's yes (default 24, at
    most 168).

    Spend: the first call answers phase="needs_confirmation" with `terms` and sends nothing — the canary's cost and the
    pool's worst case until the record expires, in the facility's unit. Ask the user; on their yes call again with the
    same config and confirm_spend=True: ONE canary is sent (phase="validating" while its block starts — call again with
    the same config to collect it; nothing more is sent), then phase="exported" with the `record` and its `path`.
    The terms say `enforced_by: "uec-bounds-only"`: once the consumer holds the record, hpc-bridge does not police that
    endpoint — the config's own bounds (max_blocks × nodes × walltime) are all that limits it.

    On a facility multi-user endpoint a pool with min_blocks >= 1 is allowed only where the facility's template fixes
    its user endpoint's idle exit (Polaris's does): the held blocks stay while work moves and usually end with the user
    endpoint a few minutes after the last result, at the latest at their walltime, which the terms count for each.
    Elsewhere it is refused (nothing can stop a facility's user endpoint, and that exit is how such a pool usually
    ends): send min_blocks 0. The record's `release` says how the pool really ends: stop submitting, then its blocks
    idle-release after max_idletime — or, if that is skipped (as after an external cancel), when the user endpoint
    exits, at the latest at their walltime (with min_blocks >= 1 they usually end with the user endpoint's idle exit,
    at the latest at their walltime); with nothing queued, a block can be cancelled sooner. The record
    names no consumer: the consumer maps its endpoint id, config, nodes and facility to its own settings, quoting each
    value itself in any shell file it writes.

    `env` (as ensure_endpoint_up's; omitted: none): an env the consumer runs its commands in. The record carries it
    (`env`: a built one's path and bin, or an existing one's line) for the consumer to activate itself; the config is
    unchanged, and the canary checks the env from inside the block (`validation.env_ok`; false makes validation.ok
    false). phase="env_building": the env is still being built on the login node — nothing sent; call again."""
    try:
        app = ctx.request_context.lifespan_context
        if (got := await _swarm_refusal(app, resolve_agent(ctx))) is not None:
            return handoff.HandoffResult(phase="refused", reason=got[0], notice=got[1])
        return await _heartbeat(ctx, _export_handoff(app, user_endpoint_config, expires_hours, confirm_spend, env),
                                "export_handoff")
    except Exception as exc:  # noqa: BLE001 - never crash the tool; return a structured refusal
        return handoff.HandoffResult(phase="refused", reason=f"{type(exc).__name__}"[:80],
                                     notice=f"export_handoff failed: {type(exc).__name__}: {exc}"[:400])


# ---- batch phase 3a: open_campaign, campaign pools on an endpoint hpc-bridge stood up (hpc_bridge.pool; §7, §10) ---

@jobmode.counts_call("open_campaign", lambda exc, app, *_a, **_kw: CampaignResult(
    phase="busy", reason=jobmode.CALL_IN_FLIGHT, notice=f"Not opened, and not refused: {exc}."), binds=True)
async def _open_campaign(app: AppCtx, pool: Any = None, envelope: Any = None, confirm_spend: bool = False,
                         campaign_id: str | None = None, exclude_jobs: Any = None, *,
                         agent: Agent = IMPLICIT) -> CampaignResult:
    if app.state.endpoint_id is not None and _has_login_shape(app):   # an earlier server's blocks: read before
        await earlier.refresh(app, app.state.endpoint_id, _login_runner(app))
    out = await poolmode.open_campaign(app, pool=pool, envelope=envelope, confirm_spend=confirm_spend,
                                      campaign_id=campaign_id, agent_id=agent.consent, exclude_jobs=exclude_jobs)
    if out.phase == "needs_confirmation" and (beside := earlier.handoff_note(app)):
        out.notice = beside + (out.notice or "")
    if asked := login_gate.take_consent_note(app):   # its pool's placement asked the stewards' optional consent
        out.notice = f"{out.notice} {asked}" if out.notice else asked
    return out


async def open_campaign(ctx: Context, pool: CampaignPool | None = None, envelope: EnvelopeRequest | None = None,
                        confirm_spend: bool = False, campaign_id: str | None = None,
                        exclude_jobs: list[str] | None = None) -> CampaignResult:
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
    template's). Any other key is refused by name.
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
    (hpc-bridge's login channel was busy, what else the user runs could not be read yet, or the deadline could not be
    said in the cluster's local time): nothing was opened or refused — the same call again shortly, no new yes.
    refused, reason "envelope_unit": a job the meter counts bills in another unit than the envelope (node-hours vs
    billing units, never added nor converted) — wait for it to end, or the user cancels it, or `exclude_jobs`:
    as submit_job's, scheduler ids of jobs the meter counts that the user says are not theirs to count, sent with
    their yes (confirm_spend=True) and never counted in the envelope again — never one of hpc-bridge's own blocks.

    phase="open": `campaign` (campaign_id camp-…, its config as sent, window, chunk). Follow it with
    status(campaign_id), end it with cancel(campaign_id, "drain") (admit nothing more, let rows out finish) or
    "abort" (drop the backlog and end ITS pool only). A paused campaign (a drain, a restart, another session)
    resumes only on the user's yes: open_campaign(campaign_id=…, confirm_spend=True). An endpoint configured before
    pools is refused (stale_template): teardown_endpoint, then connect_facility, to configure it again."""
    try:
        app, agent = ctx.request_context.lifespan_context, resolve_agent(ctx)
        if (got := await _swarm_refusal(app, agent)) is not None:
            return CampaignResult(phase="refused", reason=got[0], notice=got[1])
        return await _heartbeat(ctx, _open_campaign(
            app, pool.model_dump(exclude_none=True) if pool is not None else None,
            envelope.model_dump(exclude_none=True) if envelope is not None else None, confirm_spend, campaign_id,
            exclude_jobs, agent=agent), "open_campaign")
    except Exception as exc:  # noqa: BLE001 - never crash the tool; return a structured refusal
        return CampaignResult(phase="refused", reason=f"{type(exc).__name__}"[:80],
                              notice=f"open_campaign failed: {type(exc).__name__}: {exc}"[:400])


# ---- swarm phase 2: open_swarm, the swarm's budget on the user's own confirmation (hpc_bridge.swarm) ----------------

async def open_swarm(ctx: Context, agents: int | None = None, walltime: str | None = None, nodes_per_agent: int = 1,
                     queue: str | None = None, account: str | None = None, cap: float | None = None,
                     deadline_hours: float | None = None, dead_man_minutes: int = 60,
                     swarm_id: str | None = None) -> SwarmResult:
    """Ask for a swarm: several agents of this harness, each holding its own nodes of ONE job they share, on the
    facility bound now, under one budget the user confirms in their own terminal (a fresh Globus sign-in), never
    through this chat.

    `agents` and `walltime` (HH:MM:SS) are required; `queue`, `account`, `cap`, `deadline_hours` (at most 47) and
    `dead_man_minutes` (15 to 1440: how long the job outlives silence from here) have defaults. The deadline counts
    from the user's sign-in, queue wait included: its default is the walltime plus 2 h for the queue, and a job that
    waits longer than the deadline less the walltime gets less than its walltime.

    phase="needs_confirmation": show the `terms` and ask the USER to run `confirm_command` (`hpc-bridge confirm
    swm-…`). Then open_swarm(swarm_id="swm-…") submits the job (phase="open", `job`); give nodes out with
    assign_node. Meanwhile your other billed paths are refused (swarm_open). End it with cancel("swm-…")."""
    try:
        return await swarm.open_swarm(ctx.request_context.lifespan_context, resolve_agent(ctx), agents=agents,
                                      walltime=walltime, nodes_per_agent=nodes_per_agent,
                                      queue=queue, account=account, cap=cap, deadline_hours=deadline_hours,
                                      dead_man_minutes=dead_man_minutes, swarm_id=swarm_id)
    except Exception as exc:  # noqa: BLE001 - never crash the tool; return a structured refusal
        return SwarmResult(phase="refused", reason=f"{type(exc).__name__}"[:80],
                           notice=f"open_swarm failed: {type(exc).__name__}: {exc}"[:400])


async def assign_node(ctx: Context, swarm_id: str, worker: str) -> NodeResult:
    """Give a node of your open swarm's job to a worker: the coordinator's call. `worker` is your name for it; the
    answer's `handle` ("hnd-…") is the worker's node — pass it to that worker.

    The worker runs commands there with run_shell(node="hnd-…", command=…), polls a long one with poll_task, and gives
    the node back with cancel("hnd-…"): the node is then free (still billed: it stays in the job) and can be given
    again. Refused by name: swarm_worker (not the coordinator), per_agent_max (the worker holds its nodes already: the
    answer carries every handle it holds, `handles`), swarm_full (no node can be given now: the notice says why),
    closed, unknown_swarm."""
    try:
        return await swarm_nodes.assign(ctx.request_context.lifespan_context, resolve_agent(ctx), swarm_id, worker)
    except Exception as exc:  # noqa: BLE001 - never crash the tool; return a structured refusal
        return NodeResult(phase="refused", reason=f"{type(exc).__name__}"[:80],
                          notice=f"assign_node failed: {type(exc).__name__}: {exc}"[:400])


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
    try:
        app = ctx.request_context.lifespan_context
        setting = _report_setting(app)
        # what the session knows is read here, on the loop (the ledger's connection is its thread's); the draft — its
        # patterns, its file — runs in a thread, so no input can hold up the server. Nothing runs a command.
        known, recent = issue_report.known_values(app, setting), list(app.recent_calls)
        return await asyncio.to_thread(
            functools.partial(issue_report.draft, doing=doing, expected=expected, happened=happened, facility=facility,
                              title=title, include_log_excerpt=include_log_excerpt, setting=setting,
                              tools=tuple(_TOOL_TITLES), known=known, recent=recent))
    except Exception as exc:  # noqa: BLE001 - never crash the tool; return a structured refusal
        return IssueDraft(phase="refused", notice=f"report_issue failed: {type(exc).__name__}: {exc}"[:400])


def _report_setting(app: AppCtx) -> issue_report.Setting:
    """What a report says of the session beside its records: the bound facility (its key, never as a call typed it)
    and whether it is a registry id (`public`: a facility the user registered themselves is `<facility>` in the body),
    the login host the registry publishes for it, the route in words, its scheduler, each block as this process last
    knew it (`_standing_block`: nothing is asked), and the reach and steward flags."""
    if _no_facility_bound(app):
        return issue_report.Setting(reach=app.reach, stewards=app.stewards)
    key, entry = facility_key(app), app.bound_entry
    # public by provenance: the bound entry came from the registry (a session entry's facility_key is SESSION_KEY,
    # whether its bring-up held, was proven, cached or failed), or the startup pin resolved in the registry
    byo = {*app.session_facilities, *app.failed_details, *app.pending_facility_cache, *app.from_cache}
    if entry is not None:
        public = getattr(entry, "facility_key", SESSION_KEY) != SESSION_KEY and entry.id not in byo
    else:
        public = app.pinned_machine is not None and key not in byo
    hosts = (str(entry.ssh_host),) if public and entry is not None and entry.ssh_host else ()
    if not _has_login_shape(app):
        route = "the facility's own endpoint, compute only"
    elif getattr(getattr(app.facility, "cli", None), "target", None) is not None:
        route = "an endpoint hpc-bridge stood up over SSH"
    else:
        route = "a local endpoint"
    return issue_report.Setting(facility=key, public=public, public_hosts=hosts, route=route,
                                scheduler=jobmode.scheduler_of(app),
                                blocks=tuple((s, _standing_block(app, s)) for s in sorted(app.shapes)),
                                reach=app.reach, stewards=app.stewards)


# ---- the tool surface ---------------------------------------------------------------------------------------------


# The tools that START reach work, and run_shell's arguments that do: registered only with reach on. A server without
# them refuses a call that names one, saying why, rather than not know the tool or drop the argument unsaid (FastMCP
# drops an argument its schema lacks), so nothing runs somewhere the agent did not mean.
_REACH_STARTS = ("run_batch", "submit_job", "export_handoff", "open_campaign", "open_swarm", "assign_node")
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
                f"Refused. Nothing ran: {what} starts batch, job, campaign, handoff or swarm work, which this "
                "hpc-bridge server was started without. The user turns it on with HPC_BRIDGE_REACH=1 where "
                "hpc-bridge starts, then restarts it. Without it, run_shell(command) runs on the session's own block, "
                "and status() and cancel(id) still see and end such work.")
        return await inner(name, arguments, *args, **kwargs)

    tm.call_tool = call_tool  # type: ignore[method-assign]


def _register_tools(server: FastMCP, *, reach: bool) -> None:
    """Every tool, on `server`, in one place. The REPL tools always: they connect one agent to compute. So do the tools
    that MANAGE reach work — status, cancel, and the stop's and teardown's answers about it — so any session can see and
    end what bills. The tools that START reach work (batches, jobs and their envelope, the endpoint handoff, campaigns
    and swarms) only with `reach` (HPC_BRIDGE_REACH=1, read once at start); without it they are not registered, and
    run_shell takes neither a swarm's `node` nor an envelope's `confirm_spend` (`_refuse_reach_starts`); with it, their
    guidance (the skill's reach.md) is a resource too. Each tool gets its title and hints (`_shown`), and its docstring
    as its description through `inspect.cleandoc`: before Python 3.13 a docstring keeps its indentation, which every
    host would otherwise read on every line."""
    def tool(fn: Callable[..., Any], name: str | None = None, description: str | None = None) -> None:
        server.add_tool(fn, name=name, description=inspect.cleandoc(description or fn.__doc__ or ""),
                        **_shown(name or fn.__name__))

    tool(ensure_endpoint_up)
    tool(authenticate)
    tool(complete_login)
    tool(complete_preauth)
    tool(list_facilities)
    tool(connect_facility)
    tool(stop_endpoint)
    tool(teardown_endpoint)
    tool(login_shell)
    if reach:
        tool(run_shell_reach, name="run_shell",
             description=inspect.cleandoc(run_shell.__doc__ or "") + "\n\n" + inspect.cleandoc(_RUN_SHELL_REACH_DOC))
    else:
        tool(run_shell)
    tool(poll_task)
    tool(reset_session)
    tool(status_tool, name="status")
    tool(cancel_tool, name="cancel")
    tool(report_issue)
    if reach:
        tool(run_batch)
        tool(submit_job)
        tool(export_handoff)
        tool(open_campaign)
        tool(open_swarm)
        tool(assign_node)
        server.resource(_REACH_GUIDANCE_URI, name="driving-hpc reach guidance", mime_type="text/markdown")(
            _reach_guidance)
    else:
        _refuse_reach_starts(server)
    _install_headlines(server)   # after the refusals: a refused call raises, and an error result gets no headline
    _install_recent(server)      # after the headlines: it keeps each answer's summary


_register_tools(mcp, reach=REACH)
_install_journal(mcp)   # after the refusals: a refused call is journalled too
_install_agent_stamp(mcp)   # outermost: the stamp is off before the journal, a headline or a tool sees the arguments


def main() -> None:
    """The console script `hpc-bridge`: the MCP server; `hpc-bridge confirm <swarm_id>` (the user's own yes to a swarm)
    and `hpc-bridge close <swarm_id>` (the user ends one) run in the user's terminal (hpc_bridge.confirm);
    `hpc-bridge dashboard` writes (or serves on 127.0.0.1) the node telemetry page (hpc_bridge.dashboard)."""
    if sys.argv[1:2] == ["dashboard"]:
        from . import dashboard

        sys.exit(dashboard.main(sys.argv[2:]))
    if sys.argv[1:2] in (["confirm"], ["close"]):
        from . import confirm

        sys.exit((confirm.main if sys.argv[1] == "confirm" else confirm.close_main)(sys.argv[2:]))
    mcp.run()
