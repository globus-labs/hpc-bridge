"""result.py: what every operator hands the graders needs no agent SDK, so a run of any operator but Claude does without it."""
from __future__ import annotations

import json
from pathlib import Path

from agentic.tests._support import run_without_the_sdk, scenario_source, stub_calls, stub_server

SCRIPTED = scenario_source("zz_no_sdk", (
    'operators=["script"], script=SCRIPT, expect_ok=["agent_engaged"], teardown="keep", trust_host_key=False, '
    "postcheck_delay_s=0"), before="""
async def SCRIPT(ops):
    await ops.call("connect_facility", facility="fake-1")
    return "connected"
""")


def test_a_scripted_run_reaches_its_result_without_the_agent_sdk(tmp_path: Path) -> None:
    server = stub_server(tmp_path / "server", {"connect_facility": [{"phase": "ready", "facility": "fake-1"}]})
    rc, out, bundle = run_without_the_sdk(tmp_path, SCRIPTED, "script", server)
    assert rc == 0 and "RESULT: OK" in out, out
    assert [c["tool"] for c in stub_calls(server)] == ["connect_facility"]
    record = json.loads((bundle / "record.json").read_text())
    assert record["result"] == "OK" and record["config"]["operator"] == "script"
