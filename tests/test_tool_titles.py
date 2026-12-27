"""Every tool has a plain-English title (MCP `Tool.title` and `annotations.title`: a host shows "Run a shell command",
not `run_shell`), with reach on and off; the read-only and destructive hints the three tools had are kept."""
from __future__ import annotations

import inspect

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session

from hpc_bridge import server
from hpc_bridge.tool_titles import TOOL_TITLES


async def _listed(reach: bool):
    srv = FastMCP("endpoint")
    server._register_tools(srv, reach=reach)
    async with create_connected_server_and_client_session(srv._mcp_server) as client:
        return {t.name: t for t in (await client.list_tools()).tools}


@pytest.mark.parametrize("reach", [False, True])
async def test_every_tool_has_a_plain_english_title(reach):
    tools = await _listed(reach)
    for name, t in tools.items():
        assert t.title and t.annotations is not None and t.annotations.title == t.title, name
        assert t.title != name and "_" not in t.title and t.title[0].isupper(), (name, t.title)
    assert len({t.title for t in tools.values()}) == len(tools)   # no two tools read alike


async def test_the_titles_a_user_sees_first():
    tools = await _listed(True)
    assert tools["run_shell"].title == "Run a shell command"
    assert tools["connect_facility"].title == "Connect to a facility"
    assert tools["ensure_endpoint_up"].title == "Bring up the endpoint"


async def test_the_read_only_and_destructive_hints_are_kept():
    tools = await _listed(True)
    for name in ("list_facilities", "poll_task", "node_telemetry"):
        a = tools[name].annotations
        assert a.readOnlyHint is True and a.openWorldHint is True and a.destructiveHint is None, name
    a = tools["teardown_endpoint"].annotations
    assert a.readOnlyHint is False and a.destructiveHint is True and a.openWorldHint is True
    a = tools["report_issue"].annotations   # it writes its own draft file and reaches nothing: closed-world
    assert a.readOnlyHint is False and a.destructiveHint is False and a.openWorldHint is False
    for name, t in tools.items():   # every other tool: a title and nothing else, as before
        if name not in ("list_facilities", "poll_task", "node_telemetry", "teardown_endpoint", "report_issue"):
            a = t.annotations
            assert (a.readOnlyHint, a.destructiveHint, a.idempotentHint, a.openWorldHint) == (None,) * 4, name


def test_every_tool_named_in_the_titles_is_registered():
    srv = FastMCP("endpoint")
    server._register_tools(srv, reach=True)
    assert set(TOOL_TITLES) == {t.name for t in srv._tool_manager.list_tools()}


@pytest.mark.parametrize("reach", [False, True])
async def test_every_description_is_its_docstring_without_the_indentation(reach):
    """Before Python 3.13 a docstring keeps its indentation, and every host read it on every line of every description
    (the token audit of 2026-12-16: ~3% of the tool schemas). A description is its docstring through inspect.cleandoc:
    the same words, none of that whitespace."""
    names = {"status": "status_tool", "cancel": "cancel_tool"}
    for name, t in (await _listed(reach)).items():
        desc = t.description or ""
        assert desc and desc == inspect.cleandoc(desc), name
        if reach and name == "run_shell":   # its own words, then the reach tools' (_RUN_SHELL_REACH_DOC)
            doc = (server.run_shell.__doc__ or "") + " " + server._RUN_SHELL_REACH_DOC
        else:
            doc = getattr(server, names.get(name, name)).__doc__ or ""
        assert desc.split() == doc.split(), name
