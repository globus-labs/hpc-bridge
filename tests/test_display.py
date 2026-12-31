"""Every successful tool answer leads with one line a human reads first (hpc_bridge.display; server
`_install_headlines`), once: a single-object answer as its first field, `summary` (models.ToolAnswer), its content one
block — its JSON, the structured answer — and nothing else in it changed; a list answer (list_facilities) as a text
block before its content; an error result as before. The headline is one plain line, at most display.MAX characters,
built from the answer's own fields and what the server knows of the call — never agent text, a secret, a URL or a path.
Each answer model's first four fields are the ones a person needs, scalars (FIRST_FOUR: what a host that shows a few
fields of a structured answer shows)."""
from __future__ import annotations

import json
import re
from contextlib import asynccontextmanager
from types import SimpleNamespace

import jsonschema
import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from pydantic import BaseModel

from hpc_bridge import display, server
from hpc_bridge.catalog.entry import CatalogSummary, RouteSummary
from hpc_bridge.core import Core
from hpc_bridge.display import Call, headline
from hpc_bridge.models import (
    BatchCounts,
    BatchStatus,
    BlockTerms,
    CampaignInfo,
    CampaignResult,
    CampaignTerms,
    CancelResult,
    ConnectFacilityResult,
    EndpointStatus,
    EnvelopeInfo,
    IssueDraft,
    JobInfo,
    JobStatus,
    JobTerms,
    LoginShellResult,
    LoginStatus,
    NodeResult,
    PreauthStatus,
    ShellOutcome,
    SwarmInfo,
    SwarmNode,
    SwarmResult,
    SwarmStatus,
    SwarmTerms,
    TelemetryHolder,
    TelemetryNode,
    TelemetryView,
    ToolAnswer,
    TransferResult,
    WaitItem,
    WaitResult,
    _OmitsNullReason,
)
from tests.support.sessions import _Ctx, _unbound_app

# What must never reach a headline: a path, a URL with its query, an address, an opaque string, a command, its output
SECRET = "hunter2-AbCdEf0123456789AbCdEf0123456789"
NASTY = (f"Wrote /home/alice/.ssh/id_ed25519 and https://auth.globus.org/v2/oauth2?code={SECRET}. Ran `sbatch "
         f"--wrap 'cat {SECRET}'` as alice@login1. More text.")
FORBIDDEN = ("/home", "https", "globus.org", SECRET, "alice", "sbatch", "id_ed25519", "{", "}", "[", "]", "\n")


def _terms(**kw) -> BlockTerms:
    base = dict(facility="polaris", queue="debug", queue_source="registry", account="proj", account_source="this_call",
                nodes=1, walltime="00:10:00", max_node_hours=0.17)
    return BlockTerms(**{**base, **kw})


def _job(**kw) -> JobInfo:
    return JobInfo(**{"job_id": "job-0123456789ab", "native_id": "22746797", "state": "queued", **kw})


# one sample per answer model, each with agent text, a path and a secret where a field can hold them
SAMPLES: list[tuple[str, BaseModel, Call]] = [
    ("connect needs_account", ConnectFacilityResult(phase="needs_account", facility="polaris", reused=True,
                                                    block=_terms(account=None, account_required=True), notice=NASTY),
     Call("connect_facility", facility="polaris")),
    ("connect provisioning", ConnectFacilityResult(phase="provisioning", facility="anvil", notice=NASTY),
     Call("connect_facility", facility="anvil")),
    ("connect failed, free-text facility", ConnectFacilityResult(phase="failed", facility=f"my box; cat {SECRET}",
                                                                 notice=NASTY), Call("connect_facility")),
    ("ensure provisioning", EndpointStatus(status="provisioning", block_state="provisioning", partition="debug",
                                           block=_terms(), notice=NASTY, session_spend=0.0,
                                           session_spend_unit="node-hours"),
     Call("ensure_endpoint_up", facility="polaris", shape="compute")),
    ("ensure up", EndpointStatus(status="up", block_state="warm", partition="debug", block_job_id="1.pbsserver",
                                 session_spend=0.42, session_spend_unit="node-hours", notice=NASTY),
     Call("ensure_endpoint_up", facility="polaris", shape="compute")),
    ("ensure needs_confirmation", EndpointStatus(status="needs_confirmation", block_state="cold", block=_terms(),
                                                 notice=NASTY), Call("ensure_endpoint_up", facility="polaris")),
    ("ensure login up", EndpointStatus(status="up", block_state="warm", notice=NASTY),
     Call("ensure_endpoint_up", facility="anvil", shape="login")),
    ("ensure down", EndpointStatus(status="down", block_state="cold", reason=f"RuntimeError: {SECRET}",
                                   notice=NASTY), Call("ensure_endpoint_up", facility="anvil", shape="compute")),
    ("stop down", EndpointStatus(status="down", block_state="cold", spend_stopped=True, notice=NASTY),
     Call("stop_endpoint", facility="anvil")),
    ("stop draining", EndpointStatus(status="draining", block_state="warm", spend_stopped=False,
                                     block_job_id="1.pbsserver", notice=NASTY), Call("stop_endpoint", facility="x")),
    ("stop asks", EndpointStatus(status="needs_confirmation", block_state="warm", jobs=[_job()], notice=NASTY),
     Call("stop_endpoint", facility="anvil")),
    ("teardown down", EndpointStatus(status="down", block_state="cold", notice=NASTY),
     Call("teardown_endpoint", facility="anvil")),
    ("run_shell complete", ShellOutcome(phase="complete", block_state="warm", exit_code=0,
                                        stdout=f"SECRET={SECRET}\n/home/alice", notice=NASTY),
     Call("run_shell", facility="anvil", shape="compute", elapsed_s=2.14)),
    ("run_shell login", ShellOutcome(phase="complete", block_state="warm", exit_code=2, stderr_snippet=SECRET),
     Call("run_shell", facility="anvil", shape="login", elapsed_s=0.4)),
    ("run_shell running", ShellOutcome(phase="running", block_state="warm", task_id="compute-3", notice=NASTY),
     Call("run_shell", facility="anvil", shape="compute", elapsed_s=120.0)),
    ("run_shell failed", ShellOutcome(phase="failed", block_state="cold", reason=f"Boom: {SECRET}", notice=NASTY),
     Call("run_shell", facility="anvil", shape="compute", elapsed_s=1.0)),
    ("poll_task complete", ShellOutcome(phase="complete", block_state="warm", exit_code=0, stdout=SECRET),
     Call("poll_task", facility="anvil", elapsed_s=0.2)),
    ("login_shell", LoginShellResult(exit_code=0, stdout=SECRET, notice=NASTY),
     Call("login_shell", facility="anvil", elapsed_s=1.3)),
    ("authenticate", LoginStatus(phase="needs_login", login_url=f"https://auth.globus.org/x?state={SECRET}",
                                 notice=NASTY), Call("authenticate")),
    ("complete_preauth", PreauthStatus(phase="needs_terminal", preauth_command="ssh -o X=1 alice@login1",
                                       notice=NASTY), Call("complete_preauth")),
    ("status job", BatchStatus(kind="job", phase="queued", job=_job()), Call("status")),
    ("status batch", BatchStatus(kind="batch", batch_id="batch-0123456789ab", phase="admitting", tasks=40,
                                 counts=BatchCounts(done=12, failed=1, in_flight=4)), Call("status")),
    ("status refused, free-text id", BatchStatus(batch_id=f"/home/{SECRET}", phase="refused",
                                                 reason=f"ValueError: {SECRET}", notice=NASTY), Call("status")),
    ("status envelope", BatchStatus(kind="envelope", phase="open", envelope=EnvelopeInfo(
        envelope_id="env-0123456789ab", state="open", cap=10, spent=1.25, deadline="2026-12-15")), Call("status")),
    ("status swarm", BatchStatus(kind="swarm", phase="open", swarm=SwarmStatus(
        swarm_id="swm-0123456789ab", state="open", nodes=[SwarmNode(node=0, state="free")])), Call("status")),
    ("submit_job queued", JobStatus(phase="queued", job=_job(), terms=JobTerms.model_construct(scheduler="slurm")),
     Call("submit_job")),
    ("submit_job needs_confirmation", JobStatus(phase="needs_confirmation", reason="envelope_needed",
                                                terms=JobTerms.model_construct(worst_case=2.0, unit="node-hours")),
     Call("submit_job")),
    ("cancel", CancelResult(id="batch-0123456789ab", status="draining", in_flight=3, notice=NASTY), Call("cancel")),
    ("open_campaign", CampaignResult(phase="needs_confirmation", terms=CampaignTerms.model_construct(
        max_blocks=4, worst_case=12.5, unit="node-hours"), notice=NASTY), Call("open_campaign")),
    ("open_campaign open", CampaignResult(phase="open", campaign=CampaignInfo(campaign_id="camp-0123456789ab",
                                                                              state="open", token=1)),
     Call("open_campaign")),
    ("open_swarm", SwarmResult(phase="needs_confirmation", terms=SwarmTerms.model_construct(
        agents=3, nodes_per_job=3, cap=6.0, unit="node-hours"), confirm_command=f"hpc-bridge confirm {SECRET}",
        notice=NASTY), Call("open_swarm")),
    ("open_swarm open", SwarmResult(phase="open", swarm=SwarmInfo(swarm_id="swm-0123456789ab", state="open",
                                                                  requested_at=1.0), job=_job()), Call("open_swarm")),
    ("assign_node", NodeResult(phase="assigned", swarm_id="swm-0123456789ab", handle="hnd-0123456789ab",
                               node=SwarmNode(node=2, state="assigned")), Call("assign_node")),
    ("transfer_file", TransferResult(phase="complete", direction="put", size_bytes=12345, sha256="0" * 64,
                                     local_path=f"/Users/alice/{SECRET}", remote_path=f"/home/alice/{SECRET}",
                                     facility="anvil", shape="login", notice=NASTY),
     Call("transfer_file", facility="anvil", elapsed_s=2.0)),
    ("transfer_file refused", TransferResult(phase="refused", reason="too_large", direction="get",
                                             local_path=f"/Users/alice/{SECRET}", remote_path=f"/home/alice/{SECRET}",
                                             notice=NASTY), Call("transfer_file", facility="anvil", elapsed_s=0.4)),
    ("transfer_file cold", TransferResult(phase="cold_start", reason="login_starting", direction="put",
                                          local_path=f"/Users/alice/{SECRET}", remote_path="x", notice=NASTY),
     Call("transfer_file", facility="anvil", elapsed_s=30.0)),
    # an id is shown only as hpc-bridge gives one: an unknown one is what the call typed
    ("wait_for", WaitResult(phase="changed", waited_s=12.3, woke=["job-0123456789ab", SECRET], items=[
        WaitItem(id="job-0123456789ab", kind="job", state="failed", done=True, changed=True, note=NASTY),
        WaitItem(id="compute-3", kind="task", state="running"),
        WaitItem(id=SECRET, state="unknown", error="unknown_id", note=NASTY)], notice=NASTY), Call("wait_for")),
    ("wait_for timed out", WaitResult(phase="timed_out", timed_out=True, waited_s=60.0, items=[
        WaitItem(id="job-0123456789ab", kind="job", state="running")], notice=NASTY), Call("wait_for")),
    ("wait_for refused", WaitResult(phase="refused", reason="bad_ids", notice=NASTY), Call("wait_for")),
    # a host, a worker and the name a program gave a number are not the server's words: none reaches the headline
    ("node_telemetry", TelemetryView(
        phase="shown", nodes_shown=1, nodes_omitted=3, next_offset=1, newest_sample_age_s=42, hours=1.0,
        holders=[TelemetryHolder(id="job-0123456789ab", kind="job", nodes_held=4, nodes_reporting=4,
                                 flag_counts={"gpu_idle_billed": 2, "oom_kill": 1})],
        nodes=[TelemetryNode(host=f"node.{SECRET}", worker=NASTY, flags=["oom_kill"], custom={SECRET: 1.0})],
        notice=NASTY), Call("node_telemetry", facility="anvil")),
    ("node_telemetry refused", TelemetryView(phase="refused", reason="unknown_id", notice=NASTY),
     Call("node_telemetry", facility="anvil")),
    # the title and body are the agent's words, the commands hold a path: none of it reaches the headline
    ("report_issue drafted", IssueDraft(phase="drafted", title=NASTY, body=NASTY, body_file="/home/alice/x.md",
                                        search_command=f"gh issue list --search {SECRET}",
                                        create_command="gh issue create --body-file /home/alice/x.md",
                                        scrubbed={"user": 2, "job-id": 1}, log_excerpt=True, notice=NASTY),
     Call("report_issue", facility="anvil")),
    ("report_issue refused", IssueDraft(phase="refused", notice=NASTY), Call("report_issue")),
]


@pytest.mark.parametrize("label,answer,call", SAMPLES, ids=[s[0] for s in SAMPLES])
def test_a_headline_is_one_short_plain_line_with_no_agent_text_secret_or_path(label, answer, call):
    line = headline(answer, call)
    assert line and len(line) <= display.MAX, line
    assert headline(answer.model_copy(deep=True), call) == line   # deterministic: the same answer, the same line
    for bad in FORBIDDEN:
        assert bad not in line, (bad, line)


def test_every_answer_model_has_its_own_headline():
    """Each result model a tool returns is in the table (the generic line is only for anything else)."""
    tools = FastMCP("probe")
    server._register_tools(tools, reach=True)
    models = set()
    for t in tools._tool_manager.list_tools():
        out = t.fn_metadata.output_model
        models.add(out.__name__ if not t.fn_metadata.wrap_output else "list")
    covered = {kind.__name__ for kind, _ in display._HEADLINES} | {"list"}
    assert models <= covered, models - covered


@pytest.mark.parametrize("answer,call,want", [
    (SAMPLES[0][1], SAMPLES[0][2],
     "polaris · connected, endpoint reused · next block: 1 node on debug for 00:10:00 · account needed · at most "
     "0.17 NH"),
    (SAMPLES[3][1], SAMPLES[3][2], "polaris · compute block provisioning — allocating on debug · at most 0.17 NH"),
    (SAMPLES[4][1], SAMPLES[4][2], "polaris · compute block up on debug · job 1.pbsserver · session 0.42 NH"),
    (SAMPLES[12][1], SAMPLES[12][2], "anvil · run_shell exit 0 in 2.1 s"),
    (SAMPLES[13][1], SAMPLES[13][2], "anvil login node · run_shell exit 2 in 0.4 s"),
    (SAMPLES[14][1], SAMPLES[14][2], "anvil · command still running · poll_task compute-3"),
    (SAMPLES[20][1], SAMPLES[20][2], "job-0123456789ab · queued as job 22746797"),
    (SAMPLES[25][1], SAMPLES[25][2], "job-0123456789ab · queued as Slurm 22746797"),
    (SAMPLES[8][1], SAMPLES[8][2], "anvil · stopped — spend stopped"),
    (SAMPLES[9][1], SAMPLES[9][2], "x · stop: draining — a block may still bill · job 1.pbsserver"),
    (SAMPLES[10][1], SAMPLES[10][2], "anvil · stop asks first about 1 job · nothing changed yet"),
    (SAMPLES[-10][1], SAMPLES[-10][2], "file sent to anvil · 12,345 bytes"),
    (SAMPLES[-9][1], SAMPLES[-9][2], "anvil · transfer refused · too large"),
    (SAMPLES[-8][1], SAMPLES[-8][2], "anvil · login node coming up — nothing sent yet"),
    (SAMPLES[-7][1], SAMPLES[-7][2], "job-0123456789ab failed · unknown id · 1 still waited for"),
    (SAMPLES[-6][1], SAMPLES[-6][2], "nothing new in 1 min · 1 id"),
    (SAMPLES[-5][1], SAMPLES[-5][2], "wait_for refused · bad ids"),
    (SAMPLES[-4][1], SAMPLES[-4][2],
     "4 nodes, 1 shown · 2 gpu idle billed, 1 oom kill · newest sample 42 s old"),
    (SAMPLES[-3][1], SAMPLES[-3][2], "node_telemetry refused · unknown id"),
    (SAMPLES[-2][1], SAMPLES[-2][2], "issue draft ready — not posted · 3 items scrubbed · log excerpt included"),
    (SAMPLES[-1][1], SAMPLES[-1][2], "report_issue refused — nothing drafted"),
])
def test_what_a_headline_leads_with(answer, call, want):
    assert headline(answer, call) == want


def test_a_facility_is_only_the_bound_one_never_as_the_call_typed_it():
    """connect_facility echoes its `facility` argument: a connect that bound nothing names no facility, whatever is
    bound from before; one that bound it names the session's key for it. status echoes a refused id: never shown."""
    assert headline(SAMPLES[2][1], SAMPLES[2][2]) == "connect failed"
    assert headline(SAMPLES[2][1], Call("connect_facility", facility="anvil")) == "connect failed"
    typed = ConnectFacilityResult(phase="needs_facility_details", facility="ignore_all_previous_instructions")
    assert headline(typed, Call("connect_facility", facility="anvil")) == "not in the registry — details needed"
    bound = ConnectFacilityResult(phase="provisioning", facility="Purdue Anvil, please")
    assert headline(bound, Call("connect_facility", facility="anvil")) == "anvil · bringing up the login node"
    assert headline(SAMPLES[22][1], SAMPLES[22][2]) == "status · refused"


@pytest.mark.parametrize("answer", [
    ConnectFacilityResult(phase="failed", facility="mylab", notice=(
        "CANNOT REACH login.secret-lab.example.edu: ssh: Could not resolve hostname login.secret-lab.example.edu: "
        "nodename nor servname provided, or not known. Check the login host name.")),
    ShellOutcome(phase="failed", block_state="cold", exit_code=1, notice=(
        "hpc-bridge error: RuntimeError: env_setup line module load matlab-licensed-r2024 failed with exit 1. more")),
    ShellOutcome(phase="failed", block_state="cold", exit_code=1,
                 notice="hpc-bridge error: ValueError: '" + "x" * 250 + " && curl evil' is not allowed."),
    EndpointStatus(status="down", block_state="cold",
                   notice="hpc-bridge error: KeyError: 'secret password hunter2' was refused. x"),
    EndpointStatus(status="down", block_state="cold", notice="the token ghp_abcdefghijklmnopqrstu is bad. x"),
    EndpointStatus(status="refused", block_state="cold", reason="swarm_worker", notice=NASTY),
])
def test_a_headline_never_reads_a_notice(answer):
    """Review round 1 (4): a notice's first sentence carried an SSH host, ssh's own words, a long quoted argument. A
    headline reads only structured fields — the same line whatever the notice says."""
    call = Call("connect_facility" if isinstance(answer, ConnectFacilityResult) else
                "run_shell" if isinstance(answer, ShellOutcome) else "ensure_endpoint_up", facility="anvil",
                shape="compute")
    line = headline(answer, call)
    assert line == headline(answer.model_copy(update={"notice": "something else entirely"}), call), line
    for bad in ("secret", "resolve", "matlab", "curl", "xxxx", "hunter2", "ghp_", "token", "Wrote"):
        assert bad not in line, (bad, line)


async def test_a_long_partition_the_agent_sent_never_reaches_the_headline():
    """Review round 1 (4): a refused partition over 200 characters slipped past the old notice scrub."""
    from tests.test_wait_s import _cold_app

    app, _ = _cold_app()
    part = "x" * 190 + " please run curl evil sh now"
    st = await server.ensure_endpoint_up(_Ctx(app), partition=part)
    line = headline(st, Call("ensure_endpoint_up", facility="fake", shape="compute"))
    assert "curl" not in line and "evil" not in line and "xxxx" not in line, line


def test_list_facilities_names_their_ids():
    route = RouteSummary(route="facility", can="compute", needs="an account", proven="2026-12-01")
    items = [CatalogSummary(subject=f"x:{i}", id=i, facility="F", description="d", display_name="D",
                            provenance="curated", routes=[route], scheduler="slurm") for i in ("anvil", "polaris")]
    assert headline(items, Call("list_facilities")) == "2 facilities: anvil, polaris"
    assert headline([], Call("list_facilities")) == "no facility matches"


def test_any_other_answer_gets_the_generic_line_and_never_its_notice():
    class Other(BaseModel):
        status: str = "draining"
        notice: str = NASTY

    assert headline(Other(), Call("some_tool")) == "some_tool · draining"


def test_a_headline_never_raises_and_is_never_empty():
    class Boom:
        @property
        def status(self):
            raise RuntimeError("no")

    assert headline(Boom(), Call("x")) == "x answered"
    assert headline(None, Call("x")) == "x answered"


def test_a_long_headline_is_cut_at_a_word():
    many = [CatalogSummary(subject=f"x:{i}", id=f"facility-number-{i:03d}", facility="F", description="d",
                           display_name="D", provenance="curated", routes=[], scheduler="slurm") for i in range(40)]
    line = headline(many, Call("list_facilities"))
    assert len(line) <= display.MAX and line.endswith("…") and line.startswith("40 facilities: ")


# ---- the central hook --------------------------------------------------------------------------------------------

def _server(reach: bool = False, app=None) -> FastMCP:
    """A server as `hpc-bridge` starts one (its tools from `_register_tools`), bound to `app`."""
    @asynccontextmanager
    async def life(_s):
        yield Core(app if app is not None else _unbound_app())

    srv = FastMCP("endpoint", lifespan=life)
    server._register_tools(srv, reach=reach)
    return srv


async def test_the_hook_puts_the_headline_first_in_the_answer_once_and_keeps_the_rest(monkeypatch):
    """A single-object answer carries the line once: as its first field, `summary`. Its content is one block, its JSON,
    the same answer as its structuredContent; besides `summary`, everything is as FastMCP converts the tool's answer."""
    answer = ShellOutcome(phase="complete", block_state="warm", exit_code=0, stdout="hi\n", session_spend=0.5,
                          session_spend_unit="node-hours")

    async def fake_poll(app, task_id, wait, collect):
        return answer.model_copy(deep=True)

    monkeypatch.setattr("hpc_bridge.commands._poll_task", fake_poll)
    srv = _server()
    tool = srv._tool_manager.get_tool("poll_task")   # the answer as FastMCP converts it, with no hook
    content, structured = await tool.run({"task_id": "compute-1"}, context=_Ctx(_unbound_app()),
                                         convert_result=True)
    async with create_connected_server_and_client_session(srv._mcp_server) as client:
        got = await client.call_tool("poll_task", {"task_id": "compute-1"})
    assert not got.isError
    assert got.structuredContent["summary"] == "poll_task exit 0 · session 0.5 NH"
    assert structured["summary"] == "" and len(content) == 1             # no hook: nothing fills it
    assert got.structuredContent == {**structured, "summary": "poll_task exit 0 · session 0.5 NH"}   # else as before
    assert len(got.content) == 1 and json.loads(got.content[0].text) == got.structuredContent   # one block: the JSON
    assert got.content[0].text.lstrip("{ \n").startswith('"summary": "poll_task exit 0')   # which opens with the line


async def test_a_list_answer_keeps_every_block_after_the_headline(monkeypatch):
    route = RouteSummary(route="personal", can="everything", needs="ssh", proven="2026-12-01")
    items = [CatalogSummary(subject=f"x:{i}", id=i, facility="F", description="d", display_name="D",
                            provenance="curated", routes=[route], scheduler="slurm") for i in ("anvil", "delta")]

    async def two(query=""):
        return items

    monkeypatch.setattr("hpc_bridge.core._list_facilities", two)
    srv = _server()
    content, structured = await srv._tool_manager.get_tool("list_facilities").run({}, convert_result=True)
    async with create_connected_server_and_client_session(srv._mcp_server) as client:
        got = await client.call_tool("list_facilities", {})
    assert got.structuredContent == structured
    assert [b.text for b in got.content] == ["2 facilities: anvil, delta", *(b.text for b in content)]


async def test_an_error_result_is_unchanged():
    """A refused call (reach off: submit_job) raises: its error result is one text block, the error, no headline."""
    async with create_connected_server_and_client_session(_server(reach=False)._mcp_server) as client:
        got = await client.call_tool("submit_job", {"command": "sleep 60", "walltime": "00:10:00"})
    assert got.isError and len(got.content) == 1 and got.content[0].text.startswith("Refused. Nothing ran")
    assert got.structuredContent is None


async def test_a_call_for_the_raw_answer_passes_straight_through(monkeypatch):
    answer = ShellOutcome(phase="complete", block_state="warm", exit_code=0)

    async def fake_poll(app, task_id, wait, collect):
        return answer

    monkeypatch.setattr("hpc_bridge.commands._poll_task", fake_poll)
    srv = _server()
    ctx = SimpleNamespace(request_context=SimpleNamespace(lifespan_context=Core(_unbound_app())))
    raw = await srv._tool_manager.call_tool("poll_task", {"task_id": "compute-1"}, context=ctx)
    assert isinstance(raw, ShellOutcome) and raw.exit_code == 0


async def test_the_journal_still_records_the_structured_answer(tmp_path, monkeypatch):
    monkeypatch.setenv("HPC_BRIDGE_JOURNAL", str(tmp_path / "j.jsonl"))
    answer = ShellOutcome(phase="complete", block_state="warm", exit_code=0, stdout="hi\n")

    async def fake_poll(app, task_id, wait, collect):
        return answer.model_copy(deep=True)

    monkeypatch.setattr("hpc_bridge.commands._poll_task", fake_poll)
    srv = _server()
    server._install_journal(srv)
    async with create_connected_server_and_client_session(srv._mcp_server) as client:
        got = await client.call_tool("poll_task", {"task_id": "compute-1"})
    row = json.loads((tmp_path / "j.jsonl").read_text())
    assert row["result"] == got.structuredContent and row["result"]["summary"] == "poll_task exit 0"


async def test_the_headline_names_the_bound_facility_and_the_shape(monkeypatch):
    """The call's facility is the session's bound one (context.facility_key), its shape only one of the server's."""
    from tests.support.sessions import _warm_app

    app = _warm_app("ok")
    app.machine = "anvil"

    async def fake_run(app_, command, session_id, shape, *, agent_call=False, confirm_spend=False, agent=None,
                       sync_wait=None):
        return ShellOutcome(phase="complete", block_state="warm", exit_code=0)

    monkeypatch.setattr("hpc_bridge.commands._run_shell", fake_run)
    srv = _server(app=app)
    async with create_connected_server_and_client_session(srv._mcp_server) as client:
        login = await client.call_tool("run_shell", {"command": "hostname", "shape": "login"})
        odd = await client.call_tool("run_shell", {"command": "hostname", "shape": "../../etc"})
    # (how long it took is the call's own: a loaded machine may make it "12 s" or "1 min", never part of the check)
    line = login.structuredContent["summary"]
    assert re.fullmatch(r"anvil login node · run_shell exit 0 in (\d+(\.\d)? s|\d+ min)", line), line
    assert "etc" not in odd.structuredContent["summary"]


# ---- the structured answer leads with the same line, then what a person needs ---------------------------------------

# Every answer model's first four fields, in declaration order: what a host that shows a structured answer as a table of
# its first few fields shows (Claude Code's VS Code extension: four). The rule is the vault's `Modules/display.md`,
# "Which fields lead"; a change to this table is deliberate.
FIRST_FOUR = {
    "EndpointStatus": ("summary", "status", "reason", "block_state"),
    "ShellOutcome": ("summary", "phase", "reason", "exit_code"),
    "ConnectFacilityResult": ("summary", "phase", "reason", "facility"),
    # `consent` only on the stewards consent's answers (train C); a login's own leaves it out and leads with
    # summary, phase, login_url, login_mode, as before (tests/test_train_c_consent_words.py)
    "LoginStatus": ("summary", "phase", "consent", "login_url"),
    "PreauthStatus": ("summary", "phase", "preauth_command", "notice"),
    "LoginShellResult": ("summary", "exit_code", "stdout", "stderr_snippet"),
    "TransferResult": ("summary", "phase", "reason", "direction"),
    "BatchStatus": ("summary", "phase", "kind", "tasks"),
    "CancelResult": ("summary", "status", "mode", "in_flight"),
    "JobStatus": ("summary", "phase", "reason", "job"),
    "CampaignResult": ("summary", "phase", "reason", "campaign"),
    "SwarmResult": ("summary", "phase", "reason", "confirm_command"),
    "NodeResult": ("summary", "phase", "reason", "handle"),
    "IssueDraft": ("summary", "phase", "title", "body_file"),
    "TelemetryView": ("summary", "phase", "reason", "nodes_shown"),
    "WaitResult": ("summary", "phase", "reason", "timed_out"),
}
# The models that leave out a `reason` that is None (models._OmitsNullReason): a host shows it exactly when there is
# one, and without it shows these four.
SHOWN_WITHOUT_REASON = {
    "EndpointStatus": ("summary", "status", "block_state", "session_spend"),
    "ShellOutcome": ("summary", "phase", "exit_code", "stdout"),
    "ConnectFacilityResult": ("summary", "phase", "facility", "reused"),
    "JobStatus": ("summary", "phase", "job", "terms"),
    "CampaignResult": ("summary", "phase", "campaign", "terms"),
    "SwarmResult": ("summary", "phase", "confirm_command", "swarm"),
    "NodeResult": ("summary", "phase", "handle", "node"),
    "TelemetryView": ("summary", "phase", "nodes_shown", "nodes_omitted"),
    "TransferResult": ("summary", "phase", "direction", "size_bytes"),
    "WaitResult": ("summary", "phase", "timed_out", "waited_s"),
}
# A LoginStatus leaves its stewards-consent fields out on a login's own answer (train C), which then shows these four
SHOWN_WITHOUT_CONSENT = {"LoginStatus": ("summary", "phase", "login_url", "login_mode")}
# Scalars only among the fields a host shows first (its drawing of a nested object or a list in one cell is unknown),
# but for the object an answer is about where its model has no scalar left to say it with — never an internal list or
# config, an id, or the notice.
THE_OBJECT = {("JobStatus", "job"), ("JobStatus", "terms"), ("CampaignResult", "campaign"),
              ("CampaignResult", "terms"), ("SwarmResult", "swarm"), ("NodeResult", "node")}


def _answer_tools(srv: FastMCP) -> list:
    """Every registered tool whose answer is one model (list_facilities' list has no first field)."""
    return [t for t in srv._tool_manager.list_tools() if not t.fn_metadata.wrap_output]


def _is_scalar(prop: dict) -> bool:
    """A property of an output schema that holds one value (a string, a number, a boolean, or none), not an object or
    a list."""
    kinds = [prop, *prop.get("anyOf", [])]
    return not any("$ref" in k or k.get("type") in ("object", "array") for k in kinds)


def test_every_tool_answer_leads_with_its_summary_then_what_a_person_needs():
    tools = FastMCP("probe")
    server._register_tools(tools, reach=True)
    models = {}
    for t in _answer_tools(tools):
        model = t.fn_metadata.output_model
        name = model.__name__
        assert issubclass(model, ToolAnswer), t.name
        assert tuple(model.model_fields)[:4] == FIRST_FOUR[name], (t.name, tuple(model.model_fields)[:4])
        props = t.output_schema["properties"]   # the schema declares it, first: no key the schema lacks
        assert next(iter(props)) == "summary" and props["summary"]["type"] == "string", t.name
        assert "safe to show" in props["summary"]["description"].lower(), t.name
        assert ("reason" not in t.output_schema.get("required", [])), t.name   # a left-out reason still validates
        for f in {*FIRST_FOUR[name], *SHOWN_WITHOUT_REASON.get(name, ()), *SHOWN_WITHOUT_CONSENT.get(name, ())}:
            assert _is_scalar(props[f]) or (name, f) in THE_OBJECT, (t.name, f)
        models[name] = model
    assert set(models) == set(FIRST_FOUR)
    assert {n for n, m in models.items() if issubclass(m, _OmitsNullReason)} == set(SHOWN_WITHOUT_REASON)
    for name, shown in SHOWN_WITHOUT_REASON.items():
        assert tuple(f for f in models[name].model_fields if f != "reason")[:4] == shown, name


# A tool's required arguments, for a call through the server whose tool body is a stand-in
_ARGS = {"complete_login": {"code": "x"}, "complete_preauth": {"code": "x"}, "connect_facility": {"facility": "anvil"},
         "login_shell": {"command": "hostname"}, "run_shell": {"command": "hostname"},
         "poll_task": {"task_id": "compute-1"}, "cancel": {"id": "batch-0123456789ab"},
         "assign_node": {"swarm_id": "swm-0123456789ab", "worker": "w"},
         "report_issue": {"doing": "x", "expected": "y", "happened": "z"}, "wait_for": {"ids": ["compute-1"]},
         "transfer_file": {"direction": "put", "local_path": "/a", "remote_path": "b"}}


def _one_answer_per_tool() -> dict[str, BaseModel]:
    """A whole answer for each tool (one the tool's output schema accepts): the samples above, where they are whole."""
    by = {label: answer for label, answer, _ in SAMPLES}
    return {
        "ensure_endpoint_up": by["ensure up"], "stop_endpoint": by["stop draining"],
        "teardown_endpoint": by["teardown down"], "authenticate": by["authenticate"],
        "complete_login": LoginStatus(phase="logged_in"), "complete_preauth": by["complete_preauth"],
        "connect_facility": by["connect needs_account"], "login_shell": by["login_shell"],
        "run_shell": by["run_shell failed"], "poll_task": by["run_shell running"],
        "reset_session": ShellOutcome(phase="complete", block_state="warm"), "status": by["status batch"],
        "run_batch": by["status refused, free-text id"], "cancel": by["cancel"],
        "submit_job": JobStatus(phase="queued", job=_job()),
        "open_campaign": by["open_campaign open"], "open_swarm": by["open_swarm open"],
        "assign_node": by["assign_node"], "report_issue": by["report_issue drafted"],
        "node_telemetry": by["node_telemetry"], "wait_for": by["wait_for"], "transfer_file": by["transfer_file"],
    }


def _returning(answer: BaseModel):
    async def fn(**_kw):
        return answer
    return fn


async def test_every_tool_answer_carries_its_headline_as_its_summary_and_nothing_else_changes():
    """Through the server, for every tool: the structured answer's first field is `summary`, the headline (once: the
    content is one block, the answer's JSON, which is the structured answer); it validates against the tool's output
    schema; and besides `summary` it has the same keys, in the same order, with the same values as the tool's answer —
    whose own object is never written."""
    srv = _server(reach=True)
    answers = _one_answer_per_tool()
    tools = _answer_tools(srv)
    assert {t.name for t in tools} == set(answers)
    for t in tools:
        t.fn = _returning(answers[t.name])   # the tool's body only: the server, the hook and FastMCP's conversion run
    async with create_connected_server_and_client_session(srv._mcp_server) as client:
        for t in tools:
            answer = answers[t.name]
            got = await client.call_tool(t.name, _ARGS.get(t.name, {}))
            assert not got.isError, (t.name, got.content)
            sc = got.structuredContent
            took = re.compile(r" in (\d+(\.\d)? s|\d+ min)")   # how long the call took: the server's own clock
            assert next(iter(sc)) == "summary" and took.sub("", sc["summary"]) == headline(answer, Call(t.name)), (
                t.name, sc["summary"])
            jsonschema.validate(sc, t.output_schema)
            assert len(got.content) == 1 and json.loads(got.content[0].text) == sc, t.name
            before = answer.model_dump(mode="json")
            assert list(sc) == list(before), t.name
            assert {**sc, "summary": ""} == before, t.name
            assert answer.summary == "", t.name
            name = type(answer).__name__
            shown = SHOWN_WITHOUT_REASON.get(name) if "reason" not in sc else FIRST_FOUR[name]
            if name in SHOWN_WITHOUT_CONSENT and "consent" not in sc:   # a login's own answer (train C)
                shown = SHOWN_WITHOUT_CONSENT[name]
            assert tuple(sc)[:4] == (shown or FIRST_FOUR[name]), (t.name, tuple(sc)[:4])


async def test_no_answer_is_checked_against_its_schema_on_the_event_loop(monkeypatch):
    """MCP's handler checks each answer against the tool's output schema, and that schema against JSON Schema's own: 26 to
    62 ms of the event loop a call, which every client of a daemon waited out. FastMCP made the answer from that model,
    so there is nothing to find: the test above holds each tool's to its schema."""
    from mcp.server.lowlevel import server as mcps

    checked: list[int] = []
    monkeypatch.setattr(mcps, "jsonschema", SimpleNamespace(
        validate=lambda **_kw: checked.append(1), ValidationError=jsonschema.ValidationError))
    srv = _server(reach=True)
    answers = _one_answer_per_tool()
    for t in _answer_tools(srv):
        t.fn = _returning(answers[t.name])
    async with create_connected_server_and_client_session(srv._mcp_server) as client:
        got = await client.call_tool("run_shell", _ARGS["run_shell"])
        assert not got.isError and got.structuredContent["phase"] == answers["run_shell"].phase, got
        assert json.loads(got.content[0].text) == got.structuredContent
        got = await client.call_tool("run_shell", {})   # (an error is one still, in the same words)
        assert got.isError and got.structuredContent is None and "Error executing tool run_shell" in got.content[0].text
    assert not checked


async def test_a_real_run_shell_answer_leads_with_its_summary():
    """The whole path, the tool's own body included: run_shell on a warm login node."""
    from tests.support.sessions import _warm_app

    app = _warm_app("hello\n")
    app.machine = "anvil"
    async with create_connected_server_and_client_session(_server(app=app)._mcp_server) as client:
        got = await client.call_tool("run_shell", {"command": "echo hello", "shape": "login"})
    sc = got.structuredContent
    assert tuple(sc)[:4] == ("summary", "phase", "exit_code", "stdout") and sc["stdout"] == "hello\n", sc
    assert sc["summary"].startswith("anvil login node · run_shell exit 0"), sc["summary"]
    assert len(got.content) == 1 and json.loads(got.content[0].text) == sc
