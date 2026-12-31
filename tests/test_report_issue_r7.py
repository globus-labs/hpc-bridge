"""report_issue, review RV3 (2026-12-20): what GitHub shows must be what the scrub read, and every value the session
holds is a known value. The reviewer's 19 probes (each failed on main), then each fix pinned on BOTH sides and, where a
fix closes a class, a case of the class the reviewer did not write. Synthetic values only.

What GitHub shows is checked with markdown-it (CommonMark, which GitHub's renderer follows for blocks, code, escapes,
entities and raw HTML): it ships with rich, a dependency of hpc-bridge. Nothing here reaches GitHub.
"""
from __future__ import annotations

import html
import json
import random
import re
import time
from html.parser import HTMLParser

import pytest
from markdown_it import MarkdownIt

from hpc_bridge import issue_report as report
from hpc_bridge.core import Core
from hpc_bridge.issue_report import Known, Scrubber, clean
from hpc_bridge.ledger import Ledger, Owner
from tests.support.swarm_rows import job_row, set_node


@pytest.fixture
def fake_machine(monkeypatch, tmp_path):
    home = tmp_path / "home" / "fakelocal1"
    home.mkdir(parents=True)
    for name in ("USER", "LOGNAME", "LNAME", "USERNAME"):
        monkeypatch.setenv(name, "fakelocal1")
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(report, "_local_host", lambda: "fake-laptop-9.local")
    for name in ("HPC_BRIDGE_SSH_USER", "HPC_BRIDGE_SSH_HOST", "HPC_BRIDGE_ACCOUNT", "CLAUDE_PLUGIN_DATA"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path / "state"))
    return home


KNOWN = Known(users={"qzmira", "qz_mira2"}, homes={"/home/qzmira"}, accounts={"fake_alloc7", "fakealloc7"},
              hosts={"spark-a7.fakelab.org"}, job_ids={"9200417"}, keep={"anvil"})


def _draft(happened: str, known: Known = KNOWN, **kw) -> report.IssueDraft:
    kw.setdefault("expected", "it runs")
    kw.setdefault("doing", "run_shell")
    return report.draft(None, happened=happened, known=known, recent=[], **kw)


def _shown(body: str) -> str:
    """The text a reader of the issue sees: GitHub's rendering, its tags dropped (their text kept)."""
    return re.sub(r"<[^>]*>", "", MarkdownIt("commonmark").render(body))


def scrub(known: Known, text: str) -> str:
    return Scrubber(known)(clean(text))


def _app_with(led: Ledger):
    from hpc_bridge.context import AppCtx
    from hpc_bridge.profile import Profile
    from tests.fakes import FakeFacility

    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.ledger = led
    return app


# ==== the reviewer's probes ==========================================================================================

# ---- F1: a Markdown backslash escape hides a known value from the scrub; GitHub renders it unescaped -----------------

@pytest.mark.parametrize(("happened", "value"), [
    (r"the account fake\_alloc7 has no hours left", "fake_alloc7"),     # an agent's habitual `\_`
    (r"user qz\_mira2 cannot submit", "qz_mira2"),
    (r"node spark\-a7 went down", "spark-a7"),
])
def test_a_markdown_escaped_known_value_is_scrubbed(fake_machine, happened, value):
    d = _draft(happened)
    rendered = MarkdownIt("commonmark").render(d.body)        # what GitHub shows (CommonMark backslash escapes)
    assert value not in rendered, rendered.split("\n")[1]


# ---- F2: values the ledger holds, which the agent is shown, are not known values --------------------------------------

def test_a_swarm_node_host_in_the_ledger_is_known(fake_machine, tmp_path):
    led = Ledger.open(tmp_path / "led")
    led.ask_swarm("swm-0001", facility="delta", endpoint_id="ep", root_id=None, coordinator="c", identity="i",
                  terms={}, digest="d", owner=Owner(host="h", pid=1, started="s"))
    led.add_swarm_nodes("swm-0001", job_row(led, "job-0001"), 1)
    set_node(led, "swm-0001", 0, host="fakegpu042")                # what status(swm) shows the agent
    known = report.known_values(_app_with(led), report.Setting(facility="delta", public=True))
    d = report.draft(None, doing="run_shell(node=0)", expected="ok", happened="node 0 (fakegpu042) shows phase failed",
                     known=known, recent=[])
    assert "fakegpu042" not in d.body


def test_an_ended_block_row_is_known(fake_machine, tmp_path):
    led = Ledger.open(tmp_path / "led")
    led._con.execute("insert into block (endpoint_id, request, account, confirmed_at, job, ended_at) "
                     "values ('ep', 'r1', 'fakealloc5', 1.0, '9300003', 2.0)")   # an ENDED block of this ledger
    known = report.known_values(_app_with(led), report.Setting(facility="delta", public=True))
    d = report.draft(None, doing="status", expected="ok", happened="the earlier block 9300003 on fakealloc5 still bills",
                     known=known, recent=[])
    assert "9300003" not in d.body and "fakealloc5" not in d.body, d.body.split("\n")[1]


# ---- F3: `_literal_entities` tracked fences its own way; where GitHub disagrees, an entity-built mention goes live ----

def _mention_live(body: str) -> list[str]:
    """Text GitHub would show OUTSIDE code with an `@name` it builds from an entity."""
    md = MarkdownIt("commonmark")
    out = []
    for tok in md.parse(body):
        if tok.type == "inline" and "&#64;" in tok.content:
            out.append(tok.content)
    return out


@pytest.mark.parametrize("opener,inner", [("```", "```py"), ("~~~", "```"), ("````", "```")])
def test_an_entity_built_mention_never_goes_live_after_an_uneven_fence(fake_machine, opener, inner):
    happened = f"{opener}\nout\n{inner}\nmore\n{opener}\nthanks &#6&#52;;fakeghuser"
    d = _draft(happened)
    assert not _mention_live(d.body), _mention_live(d.body)


def test_an_entity_built_known_value_never_renders_after_an_uneven_fence(fake_machine):
    # `&#11&#52;;` reads (once) as `&#114;` = "r": clean() decodes one pass, the scrub sees `qzmi&#114;a`
    d = _draft("```\nout\n```py\nmore\n```\nrun by qzmi&#11&#52;;a")
    assert "qzmira" not in MarkdownIt("commonmark").render(d.body)


# ---- F4: a `user@host` keeps a dotless host --------------------------------------------------------------------------

def test_the_host_after_user_at_is_scrubbed(fake_machine):
    d = _draft("ssh fakeother3@fakegpu044 'nvidia-smi' hung")
    assert "fakegpu044" not in d.body, d.body.split("\n")[1]


# ---- F8: common prose forms of a job id ------------------------------------------------------------------------------

@pytest.mark.parametrize("happened,leak", [
    ("jobid 9311111 failed", "9311111"),
    ("job #9311112 failed", "9311112"),
    ("jobs 9311113 and 9311114 failed", "9311113"),
])
def test_unknown_job_ids_in_prose(fake_machine, happened, leak):
    d = _draft(happened)
    assert leak not in d.body, d.body.split("\n")[1]


# ---- F5: placeholders are raw HTML tags outside code; GitHub's sanitizer drops them ---------------------------------

def test_a_placeholder_outside_code_is_shown_as_text(fake_machine):
    # the reviewer's probe asserted `<user>`; this line's placeholders are `<email>` (user@host) and `<home>`
    d = _draft("ssh qzmira@spark-a7.fakelab.org refused from /home/qzmira/x")
    html = MarkdownIt("commonmark").render(d.body.split("## What was expected")[0])
    assert "&lt;email&gt;" in html and "&lt;home&gt;" in html, html   # the reader sees each placeholder as text


# ---- F6: a BYO facility at the proposal stage (connect proposed details, nothing bound) -----------------------------

async def test_a_proposed_byo_facility_and_its_host_are_known(fake_machine):
    from contextlib import asynccontextmanager

    from mcp.server.fastmcp import FastMCP
    from mcp.shared.memory import create_connected_server_and_client_session

    from hpc_bridge import binding, server
    from hpc_bridge.context import AppCtx
    from hpc_bridge.models import FacilityDetails
    from hpc_bridge.profile import Profile

    app = AppCtx(facility=binding._default_local_facility(), profile=Profile())
    assert getattr(app.facility, "implicit", False) is True        # nothing bound: a proposal binds nothing
    app.proposed_facility = "fakelab-dgx"
    app.proposed_drafts["fakelab-dgx"] = FacilityDetails(ssh_host="dgx-head.fakelab.org", interface="ib0",
                                                         scratch_root="/scratch/x", partition="gpu")

    @asynccontextmanager
    async def life(_s):
        yield Core(app)

    srv = FastMCP("endpoint", lifespan=life)
    server._register_tools(srv, reach=False)
    async with create_connected_server_and_client_session(srv._mcp_server) as client:
        got = await client.call_tool("report_issue", {
            "doing": "connect_facility('fakelab-dgx') with the user's login host dgx-head",
            "expected": "a proposal with interface ib0",
            "happened": "the proposal for fakelab-dgx names eth0; dgx-head has ib0"})
    body = got.structuredContent["body"]
    for bit in ("fakelab-dgx", "dgx-head"):
        assert bit not in body, (bit, body.split("## Environment")[0])


# ---- F7: an empty HTML tag or emphasis splits a known value; the page shows it whole --------------------------------

@pytest.mark.parametrize("happened", ["by qz<wbr>mira", "by qz<b></b>mira", "by qz**mira**", "on fake<span></span>alloc7"])
def test_a_tag_split_known_value_never_shows_whole(fake_machine, happened):
    d = _draft(happened.replace("fakealloc7", "fake_alloc7"))
    text = _shown(d.body)
    for v in ("qzmira", "fakealloc7"):
        assert v not in text, text.split("\n")[0:2]


# ==== each fix, both sides ===========================================================================================

# ---- F1: a Markdown escape inside a word is read as GitHub shows it; a Windows path keeps its backslashes -----------

@pytest.mark.parametrize("happened,private", [
    (r"mail fakeperson4\@fakelab.org bounced", "fakeperson4"),           # an escaped `@`: the email rule reads it
    (r"login fakenew\_user9 on spark\-b3.fakeother.edu", "spark"),      # an unknown host, escaped: read whole
    (r"in code: `fake\_alloc7` and `qz\\_mira2`", "alloc7"),            # code shows the backslash: the reader still
    (r"double fake\\_alloc7", "alloc7"),                                # reads the value, so it is matched there too
])
def test_f1_an_escaped_value_is_scrubbed_where_the_reader_would_read_it(fake_machine, happened, private):
    d = _draft(happened)
    assert private not in d.body.split("## What was expected")[0], d.body.split("\n")[1]


@pytest.mark.parametrize("text", [
    r"C:\Users\Public\.ssh\config", r"\\fileserver\share\_build", r"see D:\work\_out\x.log",
    r"a \_lone escape\_ and 1\. a list marker",
])
def test_f1_a_windows_path_and_an_escape_outside_a_word_are_kept(text):
    assert clean(text) == text


# ---- F2: every private column the ledger holds is read; a new one must be classified -------------------------------

# Every text column of the ledger that the report does NOT read, by why it is not private (PR #418 review r1, R1: a
# guard by column NAME missed JSON columns, such as `envelope.unledgered`). A text column in neither this list nor
# what the report reads (`_LEDGER_PRIVATE`, `_LEDGER_FACILITIES`, `block.entry`) fails the test below.
_NOT_PRIVATE: dict[str, str] = {
    "hpc-bridge's own ids, handles, sessions and tokens (random; nothing of the facility's or the user's)": (
        "batch.id batch.session_id batch.campaign_id block.request block.session block.row campaign.id campaign.session "
        "campaign.envelope_id campaign.job_id envelope.id envelope.approved_by event.batch_id hand.token "
        "hand.envelope_id hand.session hand.handle itask.session_id itask.result_key itask.handle itask.block_row "
        "itask.ticket job.id "
        "job.envelope_id job.session_id job.approved_by job.hand job.depends_on job.campaign_job meter_reading.envelope_id "
        "slot_token.token swarm.id "
        "swarm.job_id swarm.envelope_id swarm.submit_task swarm.lead_handle swarm_confirm.swarm_id swarm_handle.handle "
        "swarm_handle.swarm_id swarm_node.swarm_id swarm_node.job_id swarm_slice.swarm_id swarm_slice.job_id "
        "swarm_slice.handle swarm_slice.fence swarm_request.request "
        "swarm_request.handle swarm_request.session swarm_request.ticket task.batch_id task.chunk tgroup.batch_id "
        "steward.ref steward_box.ref node_sample.ref node_service.ref meta.key"),
    "Globus, Academy and harness UUIDs (the uuid rule scrubs any UUID; the bound endpoint's is a known value)": (
        "batch.endpoint_id batch.task_group_id block.endpoint_id block_measure.endpoint_id block_workers.endpoint_id "
        "campaign.endpoint_id campaign.uep_id envelope.endpoint_id itask.task_id itask.endpoint_id job.endpoint_id "
        "job.mailbox job.lead_agent "
        "retired.endpoint_id slot_token.endpoint_id swarm.endpoint_id swarm.root_id "
        "swarm.coordinator swarm.lead_id swarm.mailbox swarm_handle.agent_id steward.agent steward_box.mailbox node_sample.agent "
        "node_service.agent task.task_id tgroup.group_id swarm_node.counterpart"),
    "hashes, digests and nonces": (
        "batch.uec_hash batch.script_hash block.uec_hash block_measure.uec_hash block_workers.uec_hash "
        "campaign.uec_hash job.script_hash retired.uec_hash slot_token.uec_hash swarm.digest "
        "swarm_confirm.digest swarm_confirm.nonce task.sent_uec"),
    "credentials the agent is never shown (token-shaped: the secret rules)": (
        "swarm_confirm.id_token swarm_confirm.exchange_token"),
    "hpc-bridge's own words: states, kinds, shapes, units, reasons, the scheduler's name (a scheduler message one "
    "quotes is read by the patterns)": (
        "batch.shape batch.state batch.pause_reason batch.cancel_requested batch.sizing_defaulted batch.pilot_saved "
        "batch.needs_yes batch.backend block.scheduler block.ended_how block.held campaign.scheduler campaign.at_deadline "
        "campaign.backend "
        "campaign.state campaign.pause_reason campaign.close_reason envelope.unit envelope.at_deadline envelope.opened_for "
        "job.own_unit "
        "envelope.site_backstop envelope.state envelope.close_reason event.kind hand.state hand.note itask.shape "
        "job.source job.scheduler job.state job.sched_state job.reason job.came_to_nothing job.meter_source "
        "meter_reading.source "
        "retired.why steward.kind steward.state steward.reason steward_box.kind steward_box.why_none "
        "steward_box.read_error swarm.state swarm.close_reason swarm.lead_label job.stop swarm_handle.worker swarm_handle.released_why "
        "swarm_node.state swarm_slice.state swarm_slice.worker task.state task.settled_by task.unheld task.why "
        "node_sample.kind node_service.kind"),
    "hpc-bridge's own words, naming a host that `swarm_node.host` holds too (swarm_nodes._mark_refused)": (
        "swarm_node.refused"),
    "the server's own process start times and pid namespace, and an opaque machine id": (
        "batch.owner_start block.owner_start block.owner_ns block.owner_machine campaign.owner_start "
        "envelope.owner_start swarm.owner_start task.sent_start"),
    "a facility's public vocabulary: partitions, an array's spec, the exchange's URL": (
        "block.partition envelope.partitions job.partition job.array_spec steward_box.exchange"),
    "numbers and sizes as JSON (cores, memory, GPUs, counts, walls, times, the agents' count)": (
        "swarm_node.timings batch.proposal block_measure.measure campaign.pool campaign.walls envelope.agents job.array_counts "
        "task.cpus task.gpu_ids meta.value"),
    "paths on the facility (the path rule replaces every segment after the first)": (
        "batch.results_dir hand.mark_path hand.shim_dir itask.state_dir job.script_path swarm.session_root "
        "task.stdout_path"),
    "free text, not a value (the patterns read any quote of it): the user's own commands, rows, output and "
    "environments, a submit's failure text, a meter's read error, what the user's programs call their services": (
        "batch.command batch.env job.env swarm_request.command task.row_json task.tail task.stderr_tail "
        "task.evidence meter_reading.detail node_service.body"),
    "always empty (the hold design's columns round 3 removed)": "hand.before",
    "a journal of what other columns hold (task.job_id, envelope.account), never shown as it is": "event.data",
    "NOT READ, logged for a follow-up (the coordinator's call): a node's unconfirmed counterparts' hosts, and a "
    "sample's body": "swarm_node.said node_sample.body",
}


def test_f2_every_text_column_of_the_ledger_is_classified(tmp_path):
    led = Ledger.open(tmp_path / "led")
    read = {(t, c) for cols in report._LEDGER_PRIVATE.values() for t, c in cols}
    read |= set(report._LEDGER_FACILITIES) | {("block", "entry")}
    not_private = {tuple(tc.split(".")) for cols in _NOT_PRIVATE.values() for tc in cols.split()}
    tables = [r[0] for r in led._con.execute("select name from sqlite_master where type = 'table' "
                                              "and name not like 'sqlite_%'")]
    text = {(t, r[1]) for t in tables for r in led._con.execute(f"pragma table_info({t})") if r[2].lower() == "text"}
    unclassified = sorted(f"{t}.{c}" for t, c in text - read - not_private)
    both = sorted(f"{t}.{c}" for t, c in read & not_private)
    gone = sorted(f"{t}.{c}" for t, c in (read | not_private) - text)
    assert not unclassified, f"read these in issue_report or list them in _NOT_PRIVATE here: {unclassified}"
    assert not both and not gone, (both, gone)


def test_f2_each_kind_of_ledger_row_is_known(fake_machine, tmp_path):
    led = Ledger.open(tmp_path / "led")
    con = led._con
    con.execute("insert into batch (id, created_at, command, task_walltime_s, state, blocks_seen, owner_host) "
                "values ('b1', 1, 'x', 60, 'done', '[\"9300011\", \"9300012.fakepbs1\"]', 'fake-old-laptop')")
    con.execute("insert into task (batch_id, idx, row_json, state, job_id, host, sent_job, sent_host) "
                "values ('b1', 0, '{}', 'done', '9300013', 'fakecn017', '9300014', 'fake-old-laptop2')")
    con.execute("insert into steward (agent, kind, ref, native, host, state) "
                "values ('a1', 'job', 'j1', '9300015_3', 'fakecn018', 'ended')")
    con.execute("insert into node_sample (agent, seq, kind, ref, host, at, body) "
                "values ('a1', 1, 'job', 'j1', 'fakecn019', 1, '{}')")
    con.execute("insert into block_workers (endpoint_id, uec_hash, block_job, workers) values ('ep', 'h', '9300016', 2)")
    known = report.known_values(_app_with(led), report.Setting(facility="delta", public=True))
    assert {"9300011", "9300012.fakepbs1", "9300013", "9300014", "9300015_3", "9300016"} <= known.job_ids
    assert {"fakecn017", "fakecn018", "fakecn019", "fake-old-laptop", "fake-old-laptop2"} <= known.hosts
    d = report.draft(None, doing="status", expected="ok", known=known, recent=[], happened=(
        "row 0 ran on fakecn017 in block 9300013; the steward on fakecn018 (9300015_3) and fakecn019 went quiet; "
        "9300012.fakepbs1 is gone"))
    for bit in ("fakecn017", "fakecn018", "fakecn019", "9300013", "9300015", "9300012", "fakepbs1"):
        assert bit not in d.body, (bit, d.body.split("\n")[1])


def test_f2_the_nodes_and_addresses_services_are_reached_at_are_known(fake_machine, tmp_path):
    led = Ledger.open(tmp_path / "led")
    for agent, node, reached in (("a1", "fakecn021", "10.99.7.21"), ("a2", "fakecn022", "fd00:99::22"),
                                 ("a3", "fakecn023", "fakecn023-hsn0")):
        led._con.execute("insert into node_service (agent, kind, ref, seq, host, fabric_host, at, body) "
                         "values (?, 'job', 'j1', 1, ?, ?, 1, '[]')", (agent, node, reached))
    known = report.known_values(_app_with(led), report.Setting(facility="delta", public=True))
    private = {"fakecn021", "fakecn022", "fakecn023", "10.99.7.21", "fd00:99::22", "fakecn023-hsn0"}
    assert private <= known.hosts
    d = report.draft(None, doing="status", expected="ok", known=known, recent=[], happened=(
        "http://10.99.7.21:8000 on fakecn021 refused; [fd00:99::22]:8000 on fakecn022 and fakecn023-hsn0:8000 too; "
        "ssh -O forward -L 127.0.0.1:8000:10.99.7.21:8000"))
    for bit in private:
        assert bit not in d.body, (bit, d.body.split("\n")[1])


def test_f2_a_ledger_that_cannot_be_read_adds_nothing_and_breaks_nothing(fake_machine, tmp_path):
    led = Ledger.open(tmp_path / "led")
    led._con.execute("insert into job (id, envelope_id, created_at, source, native_id, account, worst_case, state) "
                     "values ('j1', 'e1', 1, 'submit', '9300021', 'fakealloc6', 1, 'queued')")
    led._con.execute("drop table node_sample")                            # one column gone: the others still read
    known = report.known_values(_app_with(led), report.Setting())
    assert "9300021" in known.job_ids and "fakealloc6" in known.accounts
    assert report.known_values(_app_with(None), report.Setting()) is not None   # no ledger: nothing read, no error


# ---- F3: entities and comments are shown as written everywhere; a field's open fence is closed ----------------------

def test_f3_a_code_span_closed_by_a_longer_run_never_makes_a_live_mention(fake_machine):
    # the span variant: `_CODE_SPAN` read `` `&#64;…` `` as code, but GitHub's span needs a closing run of the SAME
    # length, so the text after the opening backtick is text there and `&#64;` an `@`
    d = _draft("x `&#6&#52;;fakeghuser`` y")
    assert "@fakeghuser" not in _shown(d.body) and not _mention_live(d.body), d.body.split("\n")[1]


def test_f3_an_unclosed_fence_never_swallows_the_sections_after_it(fake_machine):
    d = _draft("the output was:\n```\nTraceback (most recent call last):\n  File x")
    html = MarkdownIt("commonmark").render(d.body)
    for head in ("What was expected", "What the agent was doing", "Environment", "Recent tool calls"):
        assert f"<h2>{head}</h2>" in html, html


@pytest.mark.parametrize("lines,code", [
    (["```", "a", "```"], [True, True, True]),
    (["````", "```", "a", "````"], [True, True, True, True]),       # a shorter run never closes a longer fence
    (["~~~", "```", "a", "~~~"], [True, True, True, True]),         # nor the other character
    (["```", "```py", "a", "```"], [True, True, True, True]),       # nor a run with an info string after it
    (["```py`x", "a"], [False, False]),                             # a backtick after a backtick run: no fence
    (["    ```", "a"], [False, False]),                             # indented 4: no fence
    (["   ```", "a", "  ```  "], [False, False, False]),            # an indented opener is not followed (r1, R5)
    (["```", "a", "  ```  "], [True, True, True]),                  # a closer indented 3 at most, spaces after it
])
def test_f3_fences_open_and_close_by_commonmark_s_rule(lines, code):
    fence, got = None, []
    for line in lines:
        was = fence
        fence, own = report._fence_after(fence, line)
        got.append(was is not None or own)
    assert got == code


def test_f3_entities_and_comments_in_text_are_still_shown_as_written(fake_machine):
    b = _draft("Tom &amp; Jerry <!-- a note --> &lt;b&gt;").body.split("## What was expected")[0]
    assert "Tom &amp;amp; Jerry &lt;!-- a note --> &amp;lt;b&amp;gt;" in b, b


# ---- F4: the dotless host after a user, never a dotted one's first label --------------------------------------------

@pytest.mark.parametrize("text,out", [
    ("ssh fakeother3@fakegpu044.", "ssh <user>@<host>."),                 # at a sentence's end
    ("ssh fakeother3@fakegpu044:22 hung", "ssh <user>@<host>:22 hung"),
    ("qzmira@fakegpu047 hung", "<user>@<host> hung"),                     # after a known user too
    ("ssh fakeother3@login works", "ssh <user>@login works"),             # a word of ours stays
])
def test_f4_the_host_after_a_user(text, out):
    assert scrub(Known(users={"qzmira"}), text) == out


# ---- F5: every tag outside code is shown as written; code keeps its placeholders raw -------------------------------

def test_f5_markup_outside_code_shows_as_written_and_code_is_left_alone(fake_machine):
    d = _draft('File "<stdin>", line 1, in <module>: List<String> <b>bold</b> `ssh <user>@<host>`\n'
               "```\nssh qzmira@fakegpu046\n```")
    body = d.body.split("## What was expected")[0]
    html = MarkdownIt("commonmark").render(body)
    for shown in ("&lt;stdin&gt;", "&lt;module&gt;", "List&lt;String&gt;", "&lt;b&gt;bold&lt;/b&gt;"):
        assert shown in html, html
    assert "`ssh <user>@<host>`" in body and "\nssh <user>@<host>\n" in body, body   # code: raw, as GitHub shows it


@pytest.mark.parametrize("text,written", [
    (r"already \<escaped>", r"already \<escaped>"),                     # an odd run of backslashes escapes it already
    (r"a \\<b>x", r"a \\\<b>x"),                                        # an even one does not
    ("a < b and x<3", "a < b and x<3"),                                 # no tag: kept
    ("see <https://github.com/globus-labs/hpc-bridge/issues/1>",        # a URL's autolink shows its own text: kept
     "see <https://github.com/globus-labs/hpc-bridge/issues/1>"),
    ("cc @fakemaint", "cc @<!-- -->fakemaint"),                         # a defused mention keeps its live comment
])
def test_f5_the_escape_of_a_tag_counts_backslashes_and_spares_what_is_no_tag(fake_machine, text, written):
    assert written in _draft(text, known=Known()).body, _draft(text, known=Known()).body.split("\n")[1]


# ---- F7: an empty tag pair goes; stars inside a word are shown as written; emphasis between words stays ------------

@pytest.mark.parametrize("text,out", [
    ("qz<b><i></i></b>mira", "<user>"), ("qz<B></b>mira", "<user>"), ("qz<b>&#8203;</b>mira", "<user>"),
    ("fake<span class='x'></span>alloc7", "<account>"), ("qz<b/>mira", "<user>"), ("`qz<wbr>mira`", "`<user>`"),
    ("qz<b></b><i></i>mira", "<user>"),
])
def test_f7_an_empty_tag_pair_never_splits_a_value(text, out):
    assert scrub(KNOWN, text) == out


@pytest.mark.parametrize("text,shown", [
    ("2*3*4 nodes", "2*3*4 nodes"),                                       # GitHub made it 2<em>3</em>4
    ("qz~~mira~~ and un*believ*able", "qz~~mira~~ and un*believ*able"),
])
def test_f7_stars_inside_a_word_are_shown_as_written(fake_machine, text, shown):
    assert shown in _shown(_draft(text, known=Known()).body)


def test_f7_emphasis_between_words_is_still_live(fake_machine):
    html = MarkdownIt("commonmark").render(_draft("this is **really** odd", known=Known()).body)
    assert "<strong>really</strong>" in html, html


# ---- F8: job id lists and labels; never a count -------------------------------------------------------------------

@pytest.mark.parametrize("text,out", [
    ("jobs 9311113, 9311114 and 9311115 failed", "jobs <job-id>, <job-id> and <job-id> failed"),
    ("job IDs: 9311116 or #9311117", "job IDs: <job-id> or #<job-id>"),
    ("job-id 9311118.fakepbs2 ran", "job-id <job-id> ran"),
    ("job 2 of 3; jobs 12 and 13; job 2026", "job 2 of 3; jobs 12 and 13; job 2026"),
])
def test_f8_job_ids_after_a_label(text, out):
    assert scrub(Known(), text) == out


# ---- F6: a facility the registry does not know, named in a connect, whatever came of it ------------------------------

async def test_f6_an_unlisted_facility_is_known_after_a_failed_probe_and_an_ask(fake_machine, monkeypatch):
    from hpc_bridge import binding, config, connect
    from tests.test_scheduler_directives import _connect_app

    class _Empty:
        async def get(self, machine_id):
            return None

    async def discover(target):
        raise OSError("fake: connection refused")

    async def no_login(cmd):
        raise AssertionError("no login-node command here")

    monkeypatch.setattr(binding, "make_catalog", lambda: _Empty())
    monkeypatch.setattr(connect, "discover_facility_details", discover)
    monkeypatch.setattr(config, "_control_settings", lambda: (None, 60))
    app = _connect_app(monkeypatch)
    failed = await connect._connect_facility(app, "fakelab-dgx", ssh_host="dgx-head.fakelab.org", run_login=no_login)
    asked = await connect._connect_facility(app, "fakelab-ws9", run_login=no_login)
    assert failed.phase == "failed" and asked.phase == "needs_facility_details", (failed.phase, asked.phase)
    assert app.proposed_facility is None and not app.proposed_drafts          # no proposal held either of them
    known = report.known_values(app, report.Setting())
    d = report.draft(None, doing="connect_facility('fakelab-ws9')", expected="a probe", known=known, recent=[],
                     happened="discovery over SSH to 'dgx-head' failed for fakelab-dgx; fakelab-ws9 asked for a host")
    for bit in ("fakelab-dgx", "dgx-head", "fakelab-ws9"):
        assert bit not in d.body, (bit, d.body.split("\n")[1])


# ==== PR #418 review, round 1 (the reviewer's probes, then each fix's other side) =====================================

def _seen(body: str, md: MarkdownIt | None = None) -> str:
    """What a reader of the rendered page sees: tags dropped, entities read."""
    return html.unescape(re.sub(r"<[^>]*>", "", (md or MarkdownIt("commonmark")).render(body)))


async def _connect_twice(monkeypatch, *hosts):
    from hpc_bridge import binding, config, connect
    from tests.test_scheduler_directives import _connect_app

    class _Empty:
        async def get(self, machine_id):
            return None

    async def discover(target):
        raise OSError("fake: connection refused")

    async def no_login(cmd):
        raise AssertionError("no login-node command here")

    monkeypatch.setattr(binding, "make_catalog", lambda: _Empty())
    monkeypatch.setattr(connect, "discover_facility_details", discover)
    monkeypatch.setattr(config, "_control_settings", lambda: (None, 60))
    app = _connect_app(monkeypatch)
    phases = [(await connect._connect_facility(app, "fakelab-dgx", ssh_host=h, run_login=no_login)).phase
              for h in hosts]
    return app, phases


# ---- R1: the ids in the ledger's JSON columns ------------------------------------------------------------------------

def test_r1_unledgered_and_excluded_job_ids_are_known_and_a_dependency_handle_is_not(fake_machine, tmp_path):
    # governance._unledgered_note shows each: "It counts job(s) hpc-bridge did not start: 9311190 (fakerun) — …"
    led = Ledger.open(tmp_path / "led")
    led._con.execute("insert into envelope (id, created_at, account, accounts, cap, deadline, state, unledgered, "
                     "excluded) values ('e1', 1, 'fakealloc9', '[]', 1, 2, 'open', ?, ?)",
                     (json.dumps([{"native_id": "9311190", "name": "fakerun", "charged": 0.5}]),
                      json.dumps(["9311191"])))
    led._con.execute("insert into meter_reading (at, envelope_id, unledgered) values (1, 'e1', ?)",
                     (json.dumps([{"native_id": "9311192"}]),))
    # a job's depends_on holds hpc-bridge's own handles (jobs.py writes `job-<hex>`): never a value (review r2, N5)
    led._con.execute("insert into job (id, envelope_id, created_at, source, depends_on, worst_case, state) "
                     "values ('job-0f9e8d7c6b5a', 'e1', 1, 'submit', '[\"job-0a1b2c3d4e5f\"]', 1, 'queued')")
    known = report.known_values(_app_with(led), report.Setting(facility="delta", public=True))
    assert {"9311190", "9311191", "9311192"} <= known.job_ids and "job-0a1b2c3d4e5f" not in known.job_ids
    d = report.draft(None, doing="submit_job", expected="no foreign job counted", known=known, recent=[], happened=(
        "the notice says it counts job(s) hpc-bridge did not start: 9311190 (fakerun); I had excluded 9311191"))
    for bit in ("9311190", "9311191"):
        assert bit not in d.body, (bit, d.body.split("\n")[1])


# ---- R2: a facility the user brought in an earlier session, as the ledger names it ------------------------------------

def test_r2_an_earlier_sessions_own_facility_and_host_in_a_block_record_are_known(fake_machine, tmp_path):
    # notices/earlier.py names a recorded block "… on 'fakelab-dgx' (endpoint …)"; the record keeps the entry it was
    # bound from (a facility of the user's own: facility_key "session", its ssh_host)
    led = Ledger.open(tmp_path / "led")
    entry = json.dumps({"id": "fakelab-dgx", "facility_key": "session", "ssh_host": "dgx-head.fakelab.org"})
    led._con.execute("insert into block (endpoint_id, request, facility, entry, confirmed_at, job, ended_at) "
                     "values ('ep', 'r1', 'fakelab-dgx', ?, 1.0, '9300009', 2.0)", (entry,))
    known = report.known_values(_app_with(led), report.Setting(facility="delta", public=True))
    d = report.draft(None, doing="stop_endpoint", expected="ok", known=known, recent=[], happened=(
        "stop_endpoint named an earlier block on 'fakelab-dgx' (login dgx-head) that I never started"))
    for bit in ("fakelab-dgx", "dgx-head"):
        assert bit not in d.body, (bit, d.body.split("\n")[1])


def test_r2_a_facility_column_is_known_unless_the_registry_names_it(fake_machine, tmp_path):
    led = Ledger.open(tmp_path / "led")
    for i, facility in enumerate(("fakelab-ws9", "delta", "anvil-personal", "fakenewreg")):
        led._con.execute("insert into envelope (id, created_at, facility, cap, deadline, state) "
                         "values (?, 1, ?, 1, 2, 'open')", (f"e{i}", facility))
    registry_entry = json.dumps({"id": "fakenewreg", "facility_key": "fakenewreg", "ssh_host": "login.fakenewreg.edu"})
    led._con.execute("insert into block (endpoint_id, request, facility, entry, confirmed_at) "
                     "values ('ep', 'r1', 'fakenewreg', ?, 1.0)", (registry_entry,))
    known = report.known_values(_app_with(led), report.Setting())
    assert "fakelab-ws9" in known.facilities                     # a submit on a facility the user brought: no block
    assert not {"delta", "anvil-personal", "fakenewreg"} & known.facilities   # the seed's, a route; newer than the seed
    assert "login.fakenewreg.edu" not in known.hosts


# ---- R3: every host a connect gave for a facility the registry does not know -----------------------------------------

async def test_r3_a_retry_without_the_host_keeps_the_first_host_known(fake_machine, monkeypatch):
    app, phases = await _connect_twice(monkeypatch, "dgx-head.fakelab.org", None)
    assert phases[0] == "failed", phases
    known = report.known_values(app, report.Setting())
    d = report.draft(None, doing="connect_facility('fakelab-dgx')", expected="a probe", known=known, recent=[],
                     happened=f"discovery over SSH to 'dgx-head' failed, then the retry said {phases[1]}")
    assert "dgx-head" not in d.body, d.body.split("\n")[1]


async def test_r3_a_second_host_for_the_same_facility_keeps_the_first_known(fake_machine, monkeypatch):
    app, _ = await _connect_twice(monkeypatch, "dgx-head.fakelab.org", "dgx-login2.fakelab.org")
    known = report.known_values(app, report.Setting())
    d = report.draft(None, doing="connect_facility", expected="a probe", known=known, recent=[],
                     happened="dgx-head refused the probe and dgx-login2 too")
    for bit in ("dgx-head", "dgx-login2"):
        assert bit not in d.body, (bit, d.body.split("\n")[1])


# ---- R4: code spans paired per paragraph by CommonMark's rule --------------------------------------------------------

def test_r4_a_bash_quote_before_a_code_span_on_the_next_line_keeps_the_placeholders(fake_machine):
    # bash quotes as `word' (one backtick): CommonMark pairs it with the next line's first backtick, so the span a line
    # tracker saw is text there, and `<email>` is an unknown tag the page drops
    d = _draft("bash said: -bash: line 1: `sbatch run.sh'\nthen `ssh qzmira@spark-a7.fakelab.org` hung")
    assert "<email>" in _seen(d.body.split("## What was expected")[0])


@pytest.mark.parametrize("happened", [
    "x `qz**mira**`` y",                      # a span "closed" by a longer run: no span on GitHub
    "x \\`qz**mira**` y",                     # an escaped backtick: no span on GitHub
    "it printed `foo\nbar` qz**mira** `baz`",  # a span across lines: the middle is text on GitHub
    "x `qz<b>m</b>ira`` y",                   # the same, split by a tag with text in it
])
def test_r4_a_split_value_never_shows_whole_where_a_line_tracker_saw_code(fake_machine, happened):
    assert "qzmira" not in _seen(_draft(happened).body)


@pytest.mark.parametrize("text,spans", [
    ("a `b` c", ["`b`"]),
    ("a ``b`c`` d", ["``b`c``"]),                      # a run of 2 closes only at a run of 2
    ("a `b`` c` d", ["`b`` c`"]),                      # the run of 2 inside is content
    ("a \\`b` c `d`", ["` c `"]),                      # an escaped backtick opens nothing
    ("a \\\\`b` c", ["`b`"]),                          # an escaped backslash escapes nothing after it
    ("a `b\nc` d", ["`b\nc`"]),                        # across lines, within a paragraph
    ("a ```b", []),                                    # no closer: literal
])
def test_r4_spans_by_commonmark_s_rule(text, spans):
    assert [text[a:b] for a, b in report._span_ranges(text)] == spans


def test_r4_no_span_crosses_a_blank_line_a_list_item_or_a_heading():
    text = "a `b\n\nc` d\n- e `f\n- g` h\n## i `j\nk` l"
    assert [text[a:b] for a, b in report._code_ranges(text)] == []


# ---- R5: only a fence opened at the margin is followed and closed -----------------------------------------------------

def test_r5_a_list_items_open_fence_never_drops_the_next_sections_placeholders(fake_machine):
    d = _draft("- ran:\n  ```\n  sbatch job.sh\nit failed", expected="```\nssh qzmira@spark-a7 works\n```")
    rendered = MarkdownIt("commonmark").render(d.body)
    assert "<h2>Environment</h2>" in rendered and "<user>" not in rendered, rendered


def test_r5_a_list_items_fence_closed_at_the_margin_agrees_with_github(fake_machine):
    # GitHub: the margin line ends the list item and OPENS a fence; the line after it is code, the next closes it
    d = _draft("1. ran:\n   ```\n   x\n```\nssh qzmira@fakegpu048\n```\nby qz**mira** at <user>")
    assert "qzmira" not in _seen(d.body) and "at <user>" in _seen(d.body.split("## What was expected")[0])


# ---- R6: a longer run of backslashes before a separator ---------------------------------------------------------------

@pytest.mark.parametrize("happened", [r"account fake\\\_alloc7 is empty", r"account fake\\\\_alloc7 is empty"])
def test_r6_a_longer_backslash_run_never_shows_the_value(fake_machine, happened):
    assert "alloc7" not in _seen(_draft(happened).body)


# ---- R7: code GitHub shows as written is left as written, but for what a privacy rule needs ---------------------------

@pytest.mark.parametrize("happened,kept", [
    ("ran `grep 'foo\\.bar' x.log`", "grep 'foo\\.bar' x.log"),           # a regex's escape, in code
    ("its config has `<value></value>` empty", "<value></value>"),         # an empty XML element, in code
    ("ran `cd build&&make; ./run`", "cd build&&make; ./run"),              # no entity at all, in code
    ("ran `cd x&&make;` and fake&amp &lt; ok", "fake&amp &lt; ok"),        # one GitHub reads, escaped: shown as written
    ("an empty <td></td> cell between words", "an empty <td></td> cell"),  # not inside a word: shown as written
])
def test_r7_code_and_text_are_shown_as_written(fake_machine, happened, kept):
    assert kept in _seen(_draft(happened, known=Known()).body)


def test_r7_what_privacy_needs_still_holds_in_code(fake_machine):
    # an empty tag inside a word goes wherever it stands (no judgement of code can leave the word whole); tags between
    # words, in code, stay as written
    d = _draft("in code `&#6&#52;;fakeghuser and qz<b></b>mira and fake\\_alloc7`\n```\n<a><b></b></a>\n```")
    seen = _seen(d.body.split("## What was expected")[0])
    assert "@fakeghuser" not in seen and "&amp;#64;fakeghuser" in seen  # an entity GitHub reads: escaped in code too
    assert "qz" not in seen and "alloc7" not in seen                     # the values, matched in the span
    assert "<a><b></b></a>" in seen                                      # XML in a fenced block: as written


def test_r7_an_html_block_never_ends_a_paragraph_the_tracker_kept_whole(fake_machine):
    # `<script>` at a line's start would open an HTML block on GitHub and end the paragraph, unpairing the span the
    # tracker saw across it: it is escaped there even inside the span
    d = _draft("x `a\n<script>\nb` y fake<span></span>_alloc7 qz<b>m</b>ira")
    assert "alloc7" not in _seen(d.body) and "qzmira" not in _seen(d.body)


# ==== PR #418 review, round 2: the reviewer's probes, then the backstop itself =======================================
# Each probe must come out with no visible known value (and no dropped placeholder where it checks one): because the
# trackers read it right, or because the backstop (`_finished`, `_read_back`) showed its section as plain text.

KNOWN_R2 = Known(users={"qzmira"}, accounts={"fake_alloc7"}, hosts={"spark-a7.fakelab.org"}, job_ids={"9200417"},
                 keep={"anvil"})


def _draft2(happened: str, **kw) -> report.IssueDraft:
    return _draft(happened, known=KNOWN_R2, **kw)


def _happened(d: report.IssueDraft) -> str:
    return d.body.split("## What was expected")[0]


@pytest.mark.parametrize("happened", [
    "user qz<!-<b></b>- -->mira on the node",
    "user qz<!-- -<wbr>->mira on the node",
    "user qz<!-<x/>- -->mira on the node",
    "node spark<!-<i></i>- -->-a7 died",
    "qstat said\n    Output_Path = qz<!--\n\t -->mira\nthen nothing",     # on main: a continuation rebuilt it
])
def test_n1_an_empty_tag_or_a_continuation_never_rebuilds_a_hidden_comment(fake_machine, happened):
    seen = _seen(_draft2(happened).body)
    assert "qzmira" not in seen and "spark-a7" not in seen


def test_n1_every_comment_but_a_defused_mentions_is_shown(fake_machine):
    b = _happened(_draft2("a <!-- note --> b, c <!-- -->d and cc @fakemaint"))
    assert "a &lt;!-- note --> b, c d" in b and "@<!-- -->fakemaint" in b, b   # an empty one only splits: it goes


def test_n2_a_blank_quote_line_never_drops_a_placeholder(fake_machine):
    d = _draft2("> bash: `sbatch' failed for qzmira\n>\n> retry `x` ok")
    assert "failed for <user>" in _seen(_happened(d))


@pytest.mark.parametrize("happened", [
    "> bash: `sbatch' failed for qz**mira**\n>\n> retry `x` ok",
    "> bash: `sbatch' failed for qz<b>m</b>ira\n>\n> retry `x` ok",
    "> `a\n>\nqz**mira** b` c",
    "> - a `b\n> - qz**mira** c` d",
    "> a `b\n> # qz**mira** c` d",
    "> a `b\n> ***\n> qz**mira** c` d",
    "> a `b\n> > qz**mira** c` d",
    "> it said `run\n> <div> qz<b>m</b>ira ` done",
    "- a\n    - b `x\n      <div> qz<b>m</b>ira ` y",
    "see [log](http://x.org/a`b) qz**mira** `c` ok",                    # N2b: a link destination's backtick
    "by qz[mira](x) here",                                            # round 1's on-main cases, closed too
    "on fake_**alloc7** here", "on **fake**_alloc7 here", "on fake._alloc7_ here",
])
def test_n2_a_split_value_never_shows_whole_whatever_the_tracker_reads(fake_machine, happened):
    seen = _seen(_draft2(happened).body).lower()
    assert not re.search(r"qzmira|fake[-_.]alloc7", seen), seen


def test_n2_an_indented_code_block_then_a_paragraph_line(fake_machine):
    d = _draft2("it printed:\n\n    -bash: `sbatch run.sh'\nas qzmira, then `x` y")
    assert "as <user>" in _seen(_happened(d))
    assert "qzmira" not in _seen(_draft2("it printed:\n\n    -bash: `sbatch run.sh'\nby qz<b>m</b>ira then `x` y").body)


def test_n2b_a_gfm_table_splits_a_span_at_its_pipe(fake_machine):
    d = _draft2("| a | b |\n|---|---|\n| `qz**mira**|x` | y |")
    assert "qzmira" not in _seen(d.body, MarkdownIt("commonmark").enable("table"))


def test_n3_an_indented_fence_closed_at_the_margin(fake_machine):
    seen = _seen(_happened(_draft2("ran:\n  ```\n  sbatch job.sh\n```\nafter that qz**mira** said <x> qzmira")))
    assert "qzmira" not in seen and "<user>" in seen


def test_n3_an_unclosed_indented_fence_never_swallows_the_body_or_flips_the_next_field(fake_machine):
    d = _draft2("ran:\n  ```\n  sbatch job.sh", expected="```\nssh qzmira@spark-a7 as qz**mira**\n```")
    assert "<h2>What was expected</h2>" in MarkdownIt("commonmark").render(d.body) and "qzmira" not in _seen(d.body)


def test_n3_an_indented_fence_whose_closer_the_field_cut_dropped(fake_machine):
    log = "\n".join(f"  step {i}: ok" for i in range(200))
    d = _draft2(f"log:\n  ```\n{log}\n  ```", expected="```\nssh qzmira@spark-a7 as qz**mira**\n```")
    assert "<h2>What was expected</h2>" in MarkdownIt("commonmark").render(d.body) and "qzmira" not in _seen(d.body)


@pytest.mark.parametrize("lines,code", [
    (["- ran:", "  ```", "  x", "it failed"], [False, False, False, False]),     # a list item's: not followed
    (["ran:", "  ```", "  x"], [False, True, True]),                            # a top-level one: followed
    (["- a", "", "text", "  ```", "x"], [False, False, False, True, True]),     # a list ended by a blank line
])
def test_n3_an_indented_opener_is_followed_unless_a_list_may_hold_it(lines, code):
    text = "\n".join(lines)
    ranges = report._code_ranges(text, spans=False)
    got, pos = [], 0
    for line in lines:
        got.append(any(a <= pos < b or (a == pos == b) for a, b in ranges) if line else False)
        pos += len(line) + 1
    assert got == code


@pytest.mark.parametrize(("happened", "private"), [
    ("ran `ssh qzx\\@fakelab.org` and it hung", "qzx"),
    ("ran `ssh qzx\\@fakegpu\\-048` and it hung", "fakegpu"),
    ("ran `ssh qzx\\@fakegpu\\-048` and it hung", "qzx"),
])
def test_n4_an_escaped_address_in_code_is_still_scrubbed(fake_machine, happened, private):
    assert private not in _seen(_happened(_draft2(happened)))


def test_n5_a_dependency_handle_is_not_scrubbed_as_a_job_id(fake_machine, tmp_path):
    led = Ledger.open(tmp_path / "led")
    led._con.execute("insert into job (id, envelope_id, created_at, source, depends_on, worst_case, state) "
                     "values ('job-0f9e8d7c6b5a', 'e1', 2, 'submit', ?, 1, 'queued')", (json.dumps(["job-0a1b2c3d4e5f"]),))
    known = report.known_values(_app_with(led), report.Setting(facility="delta", public=True))
    d = report.draft(None, doing="submit_job", expected="job-0f9e8d7c6b5a starts after job-0a1b2c3d4e5f",
                     happened="it never left the queue", known=known, recent=[])
    assert "job-0a1b2c3d4e5f" in d.body


# ---- the backstop, directly ------------------------------------------------------------------------------------------

def test_backstop_withholds_a_section_whose_page_would_show_a_known_value(fake_machine):
    # a link destination's backtick: the trackers pair `…b) qz**mira** `` as a span; on GitHub it is text, and the page
    # reads `qzmira`. Withheld (the lead's decision, review r3): as plain text a person still reads `qz**mira**`
    d = _draft2("see [log](https://github.com/a`b) qz**mira** `c` ok")
    happened = _happened(d)
    assert report.WITHHELD in happened and "mira" not in d.body
    assert "WITHHELD from the draft: 'What happened'" in d.notice and "without the value" in d.notice
    assert report.WITHHELD not in d.body.split("## What was expected")[1]   # only that section


@pytest.mark.parametrize("markdown,shown,runs,raw", [
    ("by qz**mira** here", "by qzmira here", ["by qz", "mira", " here"], []),   # emphasis joins the value
    ("by qz<!-- -->mira", "by qzmira", ["by qz", "mira"], ["<!-- -->"]),       # a comment hides, joining it
    ("<div>\nqz<b>m</b>ira\n</div>", "\nqzmira\n", ["\nqzmira\n"], ["<div>\nqz<b>m</b>ira\n</div>"]),
    ("cc @<!-- -->x and `@y`", "cc @x and @y", ["cc @", "x and "], ["<!-- -->"]),   # code: no mention run
    ("a [qz](u)mira", "a qzmira", ["a ", "qz", "mira"], []),                         # a link's text joins
    ("an ![qz[mira](y)](x) image", "an qzmira image", ["an ", " image"], []),       # an image's rendered alt (B1)
])
def test_read_back_sees_what_a_reader_sees(markdown, shown, runs, raw):
    got = report._read_back(markdown, [0])[0]
    assert (got.shown, got.runs, got.raw) == ([shown], runs, raw)


def _sections(*items: tuple[str, str]) -> list[tuple[str, str, str]]:
    return [(head, body, body) for head, body in items]


@pytest.mark.parametrize("markdown", [
    "cc @fakeghuser please",                                  # a live mention
    "see [l](https://github.com/a`b) <user> `c` ok",          # raw HTML where the tracker saw code (a dropped tag)
    'see [l](https://github.com/a`b) <span title="x">h</span> `c` ok',   # any raw HTML (B2)
    "x fake_~alloc7~ y",                                      # GitHub's single-tilde strikethrough (P1)
    "see x[^1] there",                                        # a footnote's reference (P1)
    "math $\\text{qz}$mira",                                  # `$` math (P1)
])
def test_backstop_shows_what_github_would_render_otherwise_as_plain_text(markdown):
    out, withheld = report._finished(_sections(("A", markdown), ("B", "fine")), Scrubber(KNOWN_R2))
    a, b = out.split("## B")
    assert report.PLAIN_NOTE in a and "```\n" + markdown + "\n```" in a and report.PLAIN_NOTE not in b, out
    assert withheld == []


def test_backstop_withholds_a_known_value_and_names_the_section():
    out, withheld = report._finished(_sections(("A", "see [l](https://github.com/a`b) qz**mira** `c` ok"),
                                               ("B", "fine")), Scrubber(KNOWN_R2))
    assert withheld == ["A"] and report.WITHHELD in out.split("## B")[0] and "mira" not in out


def test_backstop_fence_is_longer_than_any_backtick_run_in_the_section():
    src = "cc @fakeghuser\n`````\nstill inside"
    out, _ = report._finished(_sections(("A", src)), Scrubber(KNOWN_R2))
    assert "\n``````\n" + src + "\n``````" in out
    assert MarkdownIt("commonmark").parse(out)[-1].type == "fence"        # one block to the end: nothing closed it


def test_backstop_withholds_a_plain_section_that_still_shows_what_it_should_not(monkeypatch):
    monkeypatch.setattr(report, "_as_plain", lambda source: source)     # a plain text that would not hold
    out, withheld = report._finished(_sections(("A", "cc @fakeghuser"), ("B", "fine")), Scrubber(KNOWN_R2))
    assert report.WITHHELD_OTHER in out.split("## B")[0] and "fakeghuser" not in out and withheld == []


def test_backstop_leaves_ordinary_reports_as_markdown(fake_machine):
    for happened in ("sbatch failed: Invalid account for qzmira",
                     "run_shell rc=1:\n```\nKeyError: fake_alloc7\n```\nthen status said draining",
                     "I ran `squeue -u qzmira` and saw job 9311111 *pending* for **2 hours**",
                     "1. connect_facility\n2. ensure_endpoint_up\n   ```\n   no worker\n   ```\n3. run_shell hung",
                     "it took ~30 s, then ~2 min; costs $5 and $10; `export PATH=$HOME/bin:$PATH`"):
        body = _draft2(happened).body
        assert report.PLAIN_NOTE not in body and report.WITHHELD not in body, happened


# ==== PR #418 review, round 3: the backstop's gaps ===================================================================

class _Page(HTMLParser):
    """The rendered page as a browser reads it: its text, and the alt/title attributes it shows."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.text: list[str] = []
        self.attrs: list[str] = []

    def handle_starttag(self, tag, attrs):
        self.attrs += [v for k, v in attrs if k in ("alt", "title") and v]

    handle_startendtag = handle_starttag

    def handle_data(self, data):
        self.text.append(data)


_GFM = MarkdownIt("commonmark").enable(["table", "strikethrough"])


def _page(body: str) -> _Page:
    page = _Page()
    page.feed(_GFM.render(body))
    return page


def _headings(body: str) -> list[str]:
    toks = _GFM.parse(body)
    return [toks[i + 1].content for i, tok in enumerate(toks) if tok.type == "heading_open"]


@pytest.mark.parametrize("happened", [
    "the node log: ![qz[mira](y)](x) as shown",
    "the node log: ![qz![](y)mira](x) as shown",
    "the node log: ![fake_[alloc7](y)](x) as shown",
])
def test_b1_an_images_alt_text_never_shows_a_known_value(fake_machine, happened):
    page = _page(_draft2(happened).body)
    assert not any("qzmira" in a or "fake_alloc7" in a for a in page.attrs), page.attrs


@pytest.mark.parametrize("happened", [
    'see [log](http://x.org/a`b) <img src="x" alt="qz&#109ira"> `c` ok',
    'see [log](http://x.org/a`b) <span title="qz&#109ira">hover</span> `c` ok',
])
def test_b2_a_live_tags_attribute_never_shows_a_known_value(fake_machine, happened):
    page = _page(_draft2(happened).body)
    assert not any("qzmira" in a for a in page.attrs), page.attrs


_LOG = "\n".join(f"  step {i}: ok" for i in range(300))
_HEADINGS = ["What happened", "What was expected", "What the agent was doing", "Environment", "Recent tool calls"]


def test_b3_a_cut_fence_under_a_numbered_item_never_swallows_the_rest_of_the_body(fake_machine):
    d = _draft2("what I did:\n\n1. ran the job script\n  ```\n" + _LOG + "\n  ```", expected="ssh qzmira@spark-a7 works")
    assert _headings(d.body) == _HEADINGS


def test_b3_the_same_with_a_fenced_expectation_never_shows_it_as_plain_text(fake_machine):
    d = _draft2("what I did:\n\n1. ran the job script\n  ```\n" + _LOG + "\n  ```",
                expected="```\nssh qzmira@spark-a7 works\n```")
    assert report.PLAIN_NOTE not in d.body.split("## What was expected")[-1] and _headings(d.body) == _HEADINGS


@pytest.mark.parametrize("known", [Known(facilities={"recent"}), Known(facilities={"environment"}),
                                   Known(users={"happened"}), Known(users={"shown"}), Known(facilities={"finished"})])
def test_b4_a_known_value_that_is_one_of_hpc_bridges_own_words_never_withholds_a_section(fake_machine, known):
    d = report.draft(None, doing="run_shell", happened="it hung on the node", expected="it runs", known=known,
                     recent=[])
    assert report.WITHHELD not in d.body and report.PLAIN_NOTE not in d.body


def test_p2_a_mention_after_a_non_ascii_letter_is_defused(fake_machine):
    b = _happened(_draft2("merci café@fakeghuser"))
    assert "café@<!-- -->fakeghuser" in b, b


def test_sanity_the_plain_fence_holds_whatever_the_source():
    alpha = ["`", "``", "```", "````", "~~~", "~", " ", "    ", "\n", "\t", "\r", "\r\n", ">", "- ", "1. ", "<",
             "<pre>", "<!--", "-->", "a", "@", "&lt;", "&#64;", "\\", "\\`", "#", "|", "\u2028", "\x0b", "\x85", "=",
             "---"]
    rng = random.Random(418)
    for _ in range(1500):
        src = "".join(rng.choice(alpha) for _ in range(rng.randint(1, 40)))
        src = report._visible_only(src.replace("\r\n", "\n").replace("\r", "\n"))
        text = report._literal_markup(report._visible_only(
            "\n\n".join(["## A\nbefore", "## B\n" + report._as_plain(src), "## C\nafter"])))
        fences = [t for t in _GFM.parse(text) if t.type == "fence"]
        assert _headings(text) == ["A", "B", "C"] and len(fences) == 1, repr(src)
        got = fences[0].content.replace("&amp;", "&").replace("&lt;!--", "<!--")
        assert got.rstrip("\n") == src.rstrip("\n"), repr(src)


@pytest.mark.parametrize("happened", [
    "run_shell came back with exit 127:\n\n```\n-bash: line 1: sbatch: command not found\n```\n\nexpected `sbatch`",
    "Traceback (most recent call last):\n  File \"<stdin>\", line 1, in <module>\nKeyError: 'x'",
    "squeue showed:\n\n| JOBID | USER | STATE |\n|---|---|---|\n| 9200417 | qzmira | PD |\n\nthen nothing",
    "> sbatch: error: Invalid account or account/partition combination\n>\n> (account fake_alloc7 on spark-a7)",
    "it printed `std::vector<int>` errors; `g++ -O2 a.cpp && ./a.out`, then <details> and a <- b",
    "the log has `@pytest.fixture` and `@types/node`; cc @someone",
    "- first with `code`\n- second:\n\n  ```\n  nested code\n  ```\n\n- third with **bold** and _em_",
    "Windows client: C:\\Users\\qzmira\\.ssh\\config has `Host spark-a7`",
    "Heading-ish\n===\n\nsetext\n---\n    indented code\n\n~~~\nweird ``` inside\n~~~",
    "user **qzmira** on spark-a7 got `Permission denied`; see [docs](https://github.com/x) and ![s](https://e.org/x.png)",
])
def test_sanity_ordinary_reports_stay_markdown(fake_machine, happened):
    body = _draft2(happened).body
    assert report.PLAIN_NOTE not in body and report.WITHHELD not in body


@pytest.mark.parametrize("field", [
    "[" * 3990, "![" * 1995, "[a](" * 998, "*a" * 1995, "<a " * 1330, ">" * 3990, "|a" * 1995,
    " ".join("`" * (i % 60 + 1) for i in range(200)), "qz[mira](x) " * 330, "~a~ " * 990, "$a$ " * 990,
])
def test_sanity_no_input_stalls_the_backstop(fake_machine, field):
    _draft2("warm")
    t0 = time.perf_counter()
    _draft2(field, expected=field, doing=field)
    assert time.perf_counter() - t0 < 5.0


def test_sanity_a_split_value_never_shows_in_the_pages_text_or_attributes(fake_machine):
    splits = ["qz**mira**", "qz<b>m</b>ira", "qz~~mira~~", "qz[mira](x)", "qz`mira`", "**qz**mira", "qz_mira_",
              "![qz[mira](y)](x)", "qz~mira~"]
    pre = ["", "> ", "- ", "1. ", "  ", "    ", "> - ", "| ", "# "]
    mids = ["see [log](http://x.org/a`b) ", "it said `run\n", "> a `b\n", "`", "``", " | ", "\n>\n", "\n\n", "\n",
            " ", "~~~\n", "```\n", "<div>\n"]
    rng = random.Random(3)
    for _ in range(400):
        s = "".join(rng.choice(pre) + rng.choice(mids) + rng.choice(splits) + rng.choice(mids)
                    for _ in range(rng.randint(1, 4)))
        page = _page(_draft2(s).body)
        assert "qzmira" not in html.unescape("".join(page.text)) and not any("qzmira" in a for a in page.attrs), s


def test_a_title_never_carries_what_its_section_withheld_or_a_split_value(fake_machine):
    d = _draft2("see [log](https://github.com/a`b) qz**mira** `c` ok")          # the title is taken from it
    assert d.title == "hpc-bridge bug report" and "mira" not in d.title
    d = _draft2("it hung", title="run_shell hung for qz`mira` today")           # GitHub shows a title's code span
    assert d.title == "hpc-bridge bug report" and "The title was replaced" in d.notice
    assert _draft2("it hung", title="run_shell hung on the node").title == "run_shell hung on the node"
