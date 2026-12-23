"""The display mod (hooks/display.tsx, Layer 2 of readable tool calls: the vault's Modules/display-mod.md) as the plugin
ships it. hooks.json names it beside the credential guard; its tool pattern (hooks/answer.ts HPC_TOOL) meets the names
Claude Code gives this plugin's tools and no other server's; and the answers its tests are recorded on
(hooks/display.fixtures.ts) are what the server answers today. The mod's own tests run under `claude plugin test .`
(hooks/display.test.tsx), which needs Claude Code: not part of this tier."""
from __future__ import annotations

import importlib.util
import json
import re
from pathlib import Path
from typing import get_args

from mcp.server.fastmcp import FastMCP

from hpc_bridge import server
from hpc_bridge.display import Call, headline
from hpc_bridge.models import ConnectFacilityResult, EndpointStatus, ShellOutcome

ROOT = Path(__file__).resolve().parents[1]


def test_hooks_json_names_the_module_beside_the_credential_guard():
    """One hooks.json: the guard's command hook and the hooks module. A Claude Code without hooks modules reads the
    guard as before and passes over the key it does not know."""
    h = json.loads((ROOT / "hooks" / "hooks.json").read_text())
    (guard,) = h["hooks"]["PreToolUse"][0]["hooks"]
    assert guard["type"] == "command" and guard["command"].endswith("/hooks/credential-guard.sh")
    assert h["modules"] == ["./display.tsx"]
    assert (ROOT / "hooks" / "display.tsx").is_file()


def _hpc_tool() -> re.Pattern[str]:
    """The mod's tool pattern, read from its source (a JavaScript regex literal Python reads the same way)."""
    found = re.search(r"^export const HPC_TOOL = /(.+)/$", (ROOT / "hooks" / "answer.ts").read_text(), re.MULTILINE)
    assert found, "hooks/answer.ts: HPC_TOOL"
    return re.compile(found.group(1))


def test_the_mod_meets_this_plugins_tools_and_no_other_servers():
    """Claude Code names a plugin's MCP tool `mcp__plugin_<plugin>_<server>__<tool>`, installed or from --plugin-dir
    (test_plugin_packaging pins the same form for the guard). A server rename, or a plugin rename, must not orphan it."""
    name = json.loads((ROOT / ".claude-plugin" / "plugin.json").read_text())["name"]
    (key,) = json.loads((ROOT / ".mcp.json").read_text())["mcpServers"]
    pattern = _hpc_tool()
    tools = FastMCP("probe")
    server._register_tools(tools, reach=True)
    for tool in tools._tool_manager.list_tools():
        assert pattern.fullmatch(f"mcp__plugin_{name}_{key}__{tool.name}"), tool.name
        assert not pattern.search(f"mcp__{key}__{tool.name}"), tool.name   # a bare server (the agentic harness's)
        assert not pattern.search(f"mcp__plugin_other_{key}__{tool.name}"), tool.name


async def test_the_recorded_answers_are_what_the_server_answers_today():
    """hooks/display.fixtures.ts is what scripts/display_mod_fixtures.py records now: an answer whose shape or summary
    changed fails here until the fixtures are recorded again (and the mod's tests re-run on them)."""
    spec = importlib.util.spec_from_file_location("display_mod_fixtures", ROOT / "scripts" / "display_mod_fixtures.py")
    assert spec and spec.loader
    fixtures = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(fixtures)
    want = fixtures.render(await fixtures.record())
    assert (ROOT / "hooks" / "display.fixtures.ts").read_text() == want, (
        "hooks/display.fixtures.ts is stale: run `PYTHONPATH=src python scripts/display_mod_fixtures.py`, then "
        "`claude plugin test .`")


def test_the_band_knows_every_status_word_the_server_leads_with():
    """An answer of a server bound to no facility leads with what happened, and a one-word head has the shape of a
    facility's id: the band took `stopped` and `refused` for facilities, and the real one's block stayed `warm`. Every
    such word the headlines can start with is in the mod's list, and no other."""
    answers = [(tool, EndpointStatus(status=s, block_state="cold", spend_stopped=stopped, notice="n"))
               for tool in ("ensure_endpoint_up", "stop_endpoint", "teardown_endpoint")
               for s in get_args(EndpointStatus.model_fields["status"].annotation) for stopped in (None, True, False)]
    answers += [(tool, ShellOutcome(phase=p, block_state="cold"))
                for tool in ("run_shell", "poll_task", "reset_session")
                for p in get_args(ShellOutcome.model_fields["phase"].annotation)]
    answers += [("connect_facility", ConnectFacilityResult(phase=p, facility="polaris", notice="n"))
                for p in get_args(ConnectFacilityResult.model_fields["phase"].annotation)]
    heads = {headline(answer, Call(tool)).split(" · ")[0] for tool, answer in answers}
    found = re.search(r"^export const STATUS_HEADS: readonly string\[\] = \[(.+)\]$",
                      (ROOT / "hooks" / "answer.ts").read_text(), re.MULTILINE)
    assert found, "hooks/answer.ts: STATUS_HEADS"
    assert sorted(re.findall(r"'([a-z]+)'", found.group(1))) == sorted(h for h in heads if " " not in h)
