"""report_issue, review RV3 (2026-12-20): what GitHub shows must be what the scrub read, and every value the session
holds is a known value. The reviewer's 19 probes (each failed on main), then each fix pinned on BOTH sides and, where a
fix closes a class, a case of the class the reviewer did not write. Synthetic values only.

What GitHub shows is checked with markdown-it (CommonMark, which GitHub's renderer follows for blocks, code, escapes,
entities and raw HTML): it ships with rich, a dependency of hpc-bridge. Nothing here reaches GitHub.
"""
from __future__ import annotations

import re

import pytest
from markdown_it import MarkdownIt

from hpc_bridge import issue_report as report
from hpc_bridge.issue_report import Known, Scrubber, clean
from hpc_bridge.ledger import Ledger, Owner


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
    return report.draft(None, doing="run_shell", expected="it runs", happened=happened, known=known, recent=[], **kw)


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
    led.add_swarm_nodes("swm-0001", "job-0001", 1)
    led.update_swarm_node("swm-0001", 0, host="fakegpu042")                # what status(swm) shows the agent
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
        yield app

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

# Columns named like a host, a job, an account or an identity that are NOT private, each with its reason.
_NOT_PRIVATE = {
    ("campaign", "job_id"): "hpc-bridge's own job handle (`job-<hex>`), not the scheduler's id (in job.native_id)",
    ("swarm", "job_id"): "hpc-bridge's own job handle",
    ("swarm_node", "job_id"): "hpc-bridge's own job handle",
    ("envelope", "max_jobs"): "a count",
    ("block", "owner_machine"): "an opaque machine id the agent is never shown (a token by shape all the same)",
}
_NAMED_PRIVATE = re.compile(r"host|job|native|account|user|ident|machine|login")


def test_f2_every_column_named_like_a_private_value_is_classified(tmp_path):
    led = Ledger.open(tmp_path / "led")
    read = {(t, c) for cols in report._LEDGER_PRIVATE.values() for t, c in cols}
    unclassified, missing = [], []
    tables = [r[0] for r in led._con.execute("select name from sqlite_master where type = 'table'")]
    columns = {(t, r[1]) for t in tables for r in led._con.execute(f"pragma table_info({t})")}
    for t, c in sorted(columns):
        if _NAMED_PRIVATE.search(c) and (t, c) not in read and (t, c) not in _NOT_PRIVATE:
            unclassified.append(f"{t}.{c}")
    missing = sorted(f"{t}.{c}" for t, c in read | set(_NOT_PRIVATE) if (t, c) not in columns)
    assert not unclassified, f"classify these in issue_report._LEDGER_PRIVATE or _NOT_PRIVATE here: {unclassified}"
    assert not missing, f"no such ledger column (renamed?): {missing}"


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
    (["   ```", "a", "  ```  "], [True, True, True]),               # indented 3 at most, spaces after a closer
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
    ("fake<span class='x'></span>alloc7", "<account>"),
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
