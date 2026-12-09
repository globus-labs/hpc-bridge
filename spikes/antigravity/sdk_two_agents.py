"""Run 8 (optional): two Antigravity SDK agents, each with its own stdio probe and its own app_data_dir.

Needs the SDK in a SEPARATE venv (never the hpc-bridge one): `pip install google-antigravity`, plus a sign-in or
GEMINI_API_KEY. API per https://antigravity.google/docs/sdk/mcp (LocalAgentConfig, McpStdioServer). The
`app_data_dir` keyword comes from the SDK source as the research report read it; it is not in the docs. If it is
rejected, drop it and run each agent under its own throwaway HOME instead.
"""
from __future__ import annotations

import asyncio
import tempfile
from pathlib import Path

from google.antigravity import Agent, LocalAgentConfig
from google.antigravity.types import McpStdioServer

PY = str(Path(__file__).resolve().parents[2] / ".venv" / "bin" / "python")   # the repo's venv
PROBE = str(Path(__file__).resolve().parent / "plugin" / "scripts" / "probe.py")


async def one(name: str, data_dir: str) -> None:
    server = McpStdioServer(name="sdkprobe", command=PY, args=[PROBE], env={"PROBE_SERVER_KEY": name})
    async with Agent(LocalAgentConfig(mcp_servers=[server], app_data_dir=data_dir)) as agent:
        reply = await agent.chat(f"Call the sdkprobe MCP tool whoami with agent_name='{name}'. Reply with its pid.")
        print(name, await reply.text())


async def main() -> None:
    with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b:
        await asyncio.gather(one("sdk-a", a), one("sdk-b", b))


if __name__ == "__main__":
    asyncio.run(main())
