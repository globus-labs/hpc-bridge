"""The cross-harness guidance mechanism (0.1.15): the env-gated MCP `instructions` pointer and the SKILL.md resource.

Claude Code loads the driving-hpc skill itself and opts out via HPC_BRIDGE_OMIT_INSTRUCTIONS; every other MCP host
gets a small pointer telling it to read `hpcbridge://guidance/operations`, which serves SKILL.md verbatim on demand.

The reach tools' guidance is the skill's reach.md, beside SKILL.md (the token audit of 2026-12-16: 7.4k tokens of the
skill, on every request, for tools a default server does not register). SKILL.md points to it for when those tools
are present; over MCP it is `hpcbridge://guidance/reach`, a resource only a server with the reach tools offers.
"""
from __future__ import annotations

from mcp.server.fastmcp import FastMCP

from hpc_bridge import config, server, shapes

_REACH_SECTIONS = ("## Many independent runs: `run_batch`",
                   "## Scheduler jobs and the budget envelope: `submit_job` (SSH facilities)",
                   "## Many rows over several blocks: `open_campaign`",
                   "## Several agents on one job: `open_swarm`")   # the Aurora scale scenarios (2026-12-18)


def _flat(text: str) -> str:
    return " ".join(text.split())


def _skill_dir():
    p = server._skill_path()
    assert p is not None
    return p.parent


def test_omit_instructions_env_parsing(monkeypatch):
    monkeypatch.delenv("HPC_BRIDGE_OMIT_INSTRUCTIONS", raising=False)
    assert config.omit_instructions() is False
    for on in ("1", "true", "TRUE", "yes", "on", "anything"):
        monkeypatch.setenv("HPC_BRIDGE_OMIT_INSTRUCTIONS", on)
        assert config.omit_instructions() is True, on
    for off in ("0", "false", "False", "no", "off", ""):
        monkeypatch.setenv("HPC_BRIDGE_OMIT_INSTRUCTIONS", off)
        assert config.omit_instructions() is False, off


def test_server_instructions_gated_by_env(monkeypatch):
    monkeypatch.delenv("HPC_BRIDGE_OMIT_INSTRUCTIONS", raising=False)
    ptr = server._server_instructions()
    assert ptr and server._GUIDANCE_URI in ptr          # non-CC hosts get a pointer that names the resource
    assert len(ptr) < 1200                               # it's a POINTER, not the whole skill (kept small/always-on)
    monkeypatch.setenv("HPC_BRIDGE_OMIT_INSTRUCTIONS", "1")
    assert server._server_instructions() is None         # Claude Code opts out — no pointer, no duplication


def test_guidance_resource_serves_skill_verbatim():
    txt = server._guidance_text()
    assert "Driving HPC with hpc-bridge" in txt           # the real SKILL.md content
    assert txt == server._operations_guidance()           # the resource function returns it
    p = server._skill_path()
    assert p is not None and txt == p.read_text()          # verbatim: byte-for-byte the resolved file, so zero drift


def test_skill_resolves_from_source_tree_today():
    # running from the repo, the source-tree candidate exists (the wheel copy won't in a dev checkout)
    p = server._skill_path()
    assert p is not None and p.is_file() and p.name == "SKILL.md"


def test_guidance_text_falls_back_when_skill_missing(monkeypatch, tmp_path):
    monkeypatch.setattr(server, "_SKILL_CANDIDATES", (tmp_path / "does-not-exist.md",))
    assert server._skill_path() is None
    txt = server._guidance_text()
    assert "unavailable" in txt.lower()                   # graceful, never crashes the server


# ---- the reach tools' guidance ------------------------------------------------------------------------------------

def test_the_default_skill_leaves_the_reach_sections_to_reach_md_and_points_to_it():
    skill, reach = (_skill_dir() / "SKILL.md").read_text(), (_skill_dir() / "reach.md").read_text()
    for heading in _REACH_SECTIONS:
        assert heading not in skill and heading in reach, heading
    assert "## Starting batches, jobs, campaigns and swarms is opt-in: `HPC_BRIDGE_REACH=1`" in skill
    flat = _flat(skill)
    assert "When they are among your tools, read [reach.md](reach.md), next to this file" in flat
    assert f"(over MCP: the resource `{server._REACH_GUIDANCE_URI}`)" in flat
    assert "Without them (no search finds them), run the work with `run_shell`" in flat
    assert not reach.startswith("---")   # a supporting file of the skill, not a skill of its own


def test_the_stop_s_rules_about_reach_work_stay_in_the_default_skill():
    """A stop and a teardown are default tools, and reach work another session left can meet them: their consent and
    spend rules stayed in SKILL.md, word for word, when the reach sections moved."""
    skill = _flat((_skill_dir() / "SKILL.md").read_text())
    for words in ("`stop_endpoint` refuses while a batch's tasks are out, and its notice names the batch: abort it, "
                  "or let its tasks finish, then stop;",
                  '**A stop asks first while a campaign can still bill:** `stop_endpoint(campaigns="cancel")` aborts '
                  'each; `campaigns="keep"` releases only the session\'s block',
                  "Only set `confirm_spend=True` once the user has agreed to the terms (or named them)",
                  "If the user pastes a password anyway, never repeat it back"):
        assert words in skill, words


async def test_the_reach_guidance_is_a_resource_only_where_the_reach_tools_are():
    async def resources(reach: bool) -> dict:
        srv = FastMCP("endpoint")
        server._register_tools(srv, reach=reach)
        return {str(r.uri): (srv, r) for r in await srv.list_resources()}

    assert server._REACH_GUIDANCE_URI not in await resources(False)
    srv, r = (await resources(True))[server._REACH_GUIDANCE_URI]
    assert r.mimeType == "text/markdown"
    (got,) = list(await srv.read_resource(server._REACH_GUIDANCE_URI))
    assert got.content == (_skill_dir() / "reach.md").read_text()          # verbatim, as the operations resource is
    assert got.content == server._reach_guidance_text() == server._reach_guidance()


def test_the_reach_guidance_falls_back_when_reach_md_is_missing(monkeypatch, tmp_path):
    (tmp_path / "SKILL.md").write_text("---\nname: driving-hpc\n---\n")
    monkeypatch.setattr(server, "_SKILL_CANDIDATES", (tmp_path / "SKILL.md",))
    assert "unavailable" in server._reach_guidance_text().lower()       # graceful, never crashes the server


# ---- waits --------------------------------------------------------------------------------------------------------

async def test_the_skill_and_poll_task_say_one_wait_goes_to_600_s_and_a_sleep_loop_holds_a_login_worker():
    """The value-study pilot (2026-12-16): agents polled with poll_task(wait=60–90) and watched a job with
    `sleep N; squeue` loops on the login shape, whose one worker the loop held (a scancel queued behind it). It has two now."""
    import inspect

    skill = _flat((_skill_dir() / "SKILL.md").read_text())
    assert "`wait=` waits for it in one call, up to 600 s" in skill
    assert "**Never watch with a `sleep N; squeue` loop on the login shape**" in skill
    assert "the login shape runs two commands at a time, shared by every session" in skill
    assert "a `scancel` included" in skill and shapes.LOGIN_WORKERS == 2   # the number the words give is the code's
    assert "`poll_task(task_id, wait=…)` waits on a running command (up to 600 s)" in skill
    doc = _flat(inspect.cleandoc(server.poll_task.__doc__ or ""))
    assert "(at most 600; default 0 = check once and return now)" in doc
    assert "a `sleep N; squeue` loop in run_shell would hold one of the login shape's two workers" in doc
    assert "min(wait, 600.0)" in inspect.getsource(server._poll_task)  # the number the words give is the code's


def test_the_words_on_waits_give_the_codes_own_bound():
    """One bound for every wait but poll_task's: the skill, its reach part and both tools' descriptions name it."""
    import inspect

    from hpc_bridge import bring_up

    at_most = f"{bring_up._WAIT_MAX_S:.0f}"
    skill = _flat((_skill_dir() / "SKILL.md").read_text())
    for call in ("`status(id, wait_s=…)`", "`wait_for(ids, wait_s=…)`", "`ensure_endpoint_up(wait_s=…)`"):
        assert f"(up to {at_most} s)" in skill.partition(call)[2][:160], call
    assert f"`wait_s` (up to {at_most})" in _flat((_skill_dir() / "reach.md").read_text())
    assert f"`wait_s` (at most {at_most}, for any kind of id)" in _flat(inspect.cleandoc(server.status_tool.__doc__ or ""))
