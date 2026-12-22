"""Record real tool answers for the display mod's tests (hooks/display.test.tsx): writes hooks/display.fixtures.ts.

Each answer goes through the server as a session's call does — the headline hook (`_install_headlines`) and
FastMCP's own conversion — with only the tool's body replaced by a stand-in that returns a fixed model, so the
recorded `content` and `structuredContent` are exactly what a client receives. Hermetic: nothing runs on a facility.
Re-run it after a change to an answer's shape or its summary:

    PYTHONPATH=src python scripts/display_mod_fixtures.py
"""
from __future__ import annotations

import asyncio
import json
import time
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session

from hpc_bridge import server
from hpc_bridge.catalog.entry import CatalogSummary, RouteSummary
from hpc_bridge.context import AppCtx
from hpc_bridge.core import Core
from hpc_bridge.facility.local import LocalFacility
from hpc_bridge.models import BlockTerms, ConnectFacilityResult, EndpointStatus, LoginStatus, ShellOutcome
from hpc_bridge.profile import Profile

OUT = Path(__file__).resolve().parents[1] / "hooks" / "display.fixtures.ts"
TOOL = "mcp__plugin_hpc-bridge_endpoint__"   # how Claude Code names the plugin's tools (hooks/answer.ts HPC_TOOL)


def _terms(**kw) -> BlockTerms:
    base = dict(facility="polaris", queue="debug", queue_source="registry", account="proj", account_source="this_call",
                nodes=1, walltime="00:10:00", max_node_hours=0.17)
    return BlockTerms(**{**base, **kw})


_ROUTE = RouteSummary(route="facility", can="compute", needs="an account", proven="2026-12-01")

# name: (tool, its arguments, what its body returns, how long it takes[, the facility bound when it answers])
CALLS = {
    "connectNeedsAccount": ("connect_facility", {"facility": "polaris"},
                            ConnectFacilityResult(phase="needs_account", facility="polaris", reused=True,
                                                  block=_terms(account=None, account_required=True),
                                                  notice="Connected to polaris; an account is needed."), 3.0),
    "ensureProvisioning": ("ensure_endpoint_up", {"confirm_spend": True, "account": "proj"},
                           EndpointStatus(status="provisioning", block_state="provisioning", partition="debug",
                                          block=_terms(), session_spend=0.0, session_spend_unit="node-hours",
                                          notice="Provisioning a compute block on debug."), 4.0),
    "ensureUp": ("ensure_endpoint_up", {},
                 EndpointStatus(status="up", block_state="warm", partition="debug", block_job_id="1.pbsserver",
                                session_spend=0.42, session_spend_unit="node-hours", notice="The block is warm."), 1.2),
    "runShellExit0": ("run_shell", {"command": "hostname"},
                      ShellOutcome(phase="complete", block_state="warm", exit_code=0, stdout="x3006c0s13b0n0\n",
                                   session_spend=0.42, session_spend_unit="node-hours"), 2.14),
    "pollRunning": ("poll_task", {"task_id": "compute-3"},
                    ShellOutcome(phase="running", block_state="warm", task_id="compute-3", session_spend=0.42,
                                 session_spend_unit="node-hours", notice="still running past the sync wait."), 0.3),
    "stopDown": ("stop_endpoint", {},
                 EndpointStatus(status="down", block_state="cold", spend_stopped=True, session_spend=0.42,
                                session_spend_unit="node-hours", notice="Stopped; spend stopped."), 5.0),
    "resetSessionCold": ("reset_session", {},
                         ShellOutcome(phase="complete", block_state="cold", session_spend=0.42,
                                      session_spend_unit="node-hours"), 0.5),
    "connectAnvil": ("connect_facility", {"facility": "anvil"},
                     ConnectFacilityResult(phase="provisioning", facility="anvil",
                                           notice="Bringing up the login node on anvil."), 2.0, "anvil"),
    "authenticateNeedsLogin": ("authenticate", {},
                               LoginStatus(phase="needs_login", login_url="https://auth.globus.org/v2/oauth2/authorize",
                                           login_mode="browser", notice="Open the link to log in."), 0.2),
    "listFacilities": ("list_facilities", {},
                       [CatalogSummary(subject=f"x:{i}", id=i, facility="F", description="d", display_name="D",
                                       provenance="curated", routes=[_ROUTE], scheduler="pbs")
                        for i in ("anvil", "polaris")], 0.1),
}


def _app() -> AppCtx:
    """The session the headline hook reads: polaris bound (context.facility_key). The tools never run on it."""
    return AppCtx(facility=LocalFacility(cli=None), profile=Profile(), machine="polaris")


def _server(reach: bool, app: AppCtx | None = None) -> FastMCP:
    @asynccontextmanager
    async def life(_s):
        yield Core(app if app is not None else _app())

    srv = FastMCP("endpoint", lifespan=life)
    server._register_tools(srv, reach=reach)
    return srv


def _returning(answer):
    async def fn(**_kw):
        return answer
    return fn


class _Clock:
    """The server's clock for one call: the call takes `took` seconds (a headline's `in 2.1 s`)."""
    def __init__(self) -> None:
        self.ticks: list[float] = []

    def monotonic(self) -> float:
        return self.ticks.pop(0) if self.ticks else 0.0


async def record() -> dict[str, dict]:
    """Each call in CALLS, and a refused one, through a server as `hpc-bridge` builds it: what the client received."""
    clock = _Clock()
    real = server.time   # the server's clock, for the headline's `in 2.1 s` alone; put back after
    server.time = SimpleNamespace(**{**{k: getattr(time, k) for k in dir(time) if not k.startswith("_")},
                                     "monotonic": clock.monotonic})
    try:
        app = _app()
        srv = _server(reach=True, app=app)
        out: dict[str, dict] = {}
        async with create_connected_server_and_client_session(srv._mcp_server) as client:
            for name, (tool, args, answer, took, *bound) in CALLS.items():
                app.machine = bound[0] if bound else "polaris"
                srv._tool_manager.get_tool(tool).fn = _returning(answer)
                clock.ticks = [100.0, 100.0 + took]
                got = await client.call_tool(tool, args)
                out[name] = {"tool": TOOL + tool, "input": args,
                             "result": got.model_dump(mode="json", exclude_none=True)}
        # an error result: a refused call (reach off: submit_job), as test_display's test_an_error_result_is_unchanged
        args = {"command": "sleep 60", "walltime": "00:10:00"}
        async with create_connected_server_and_client_session(_server(reach=False)._mcp_server) as client:
            got = await client.call_tool("submit_job", args)
        out["submitRefused"] = {"tool": TOOL + "submit_job", "input": args,
                                "result": got.model_dump(mode="json", exclude_none=True)}
    finally:
        server.time = real
    for rec in out.values():
        rec["result"].pop("meta", None)
    return out


HEADER = (
    "// Real hpc-bridge tool answers, as a client receives them: written by scripts/display_mod_fixtures.py (each\n"
    "// call through the server's headline hook and FastMCP's conversion, its tool body a stand-in). Do not edit:\n"
    "// re-run the script.\n\n"
)


def render(answers: dict[str, dict]) -> str:
    """The fixtures file's text."""
    return HEADER + "export const ANSWERS = " + json.dumps(answers, indent=2, ensure_ascii=False) + " as const\n"


def main() -> None:
    answers = asyncio.run(record())
    OUT.write_text(render(answers))
    print(f"wrote {OUT} ({len(answers)} answers)")


if __name__ == "__main__":
    main()
