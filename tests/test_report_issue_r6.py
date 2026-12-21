"""report_issue, review round 6 (2026-12-16): an entity, an escape or a placeholder never hides a mention, a value or
a URL; the finished body shows every entity and comment as written. Each rule pinned on BOTH sides, with the reviewer's
probe cases. Fake values only.
"""
from __future__ import annotations

import pytest

from hpc_bridge import issue_report as report
from hpc_bridge.issue_report import Known, RecentCall, Scrubber, clean


def scrub(known: Known, text: str) -> str:
    return Scrubber(known)(clean(text))


K = Known(users={"qzmira", "abby"}, hosts={"fakebox7", "spark-a7.fakelab.org"}, job_ids={"9200417"},
          accounts={"cis990001"})


def body(happened: str, recent: list[RecentCall] | None = None) -> str:
    d = report.draft(None, doing="x", expected="y", happened=happened, known=K, recent=recent or [],
                     setting=report.Setting())
    return d.body.split("\n---\n")[0]


# ---- 1. an entity-written `@` is defused; every entity left in the body is shown as written -------------------------

@pytest.mark.parametrize("text", ["cc &#64;octocat", "cc &commat;octocat", "cc &#x40;octocat", "cc @oct&#111;cat"])
def test_1_an_entity_written_mention_is_defused(text):
    assert "@<!-- -->octocat" in body(text)


@pytest.mark.parametrize("text,shown", [
    ("&#6&#52;;octocat builds an entity", "&amp;#64;octocat"),            # two entities never build a live one
    ("&l&#116;;!-- x --&gt; tail", "&amp;lt;!-- x --&amp;gt; tail"),
    ("&lt;details&gt;&lt;summary&gt;x&lt;/summary&gt;", "&amp;lt;details&amp;gt;"),
    ("Tom &amp; Jerry", "Tom &amp;amp; Jerry"),
    ("<!-&#45; hidden --> tail", "&lt;!-- hidden --> tail"),            # nor a comment
    ("a <!-- a note --> b", "a &lt;!-- a note --> b"),                  # a real comment is shown, not hidden
])
def test_1_entities_and_comments_in_the_body_are_shown_as_written(text, shown):
    assert shown in body(text)


def test_1_code_shows_its_entities_escaped_too_and_a_defused_mention_keeps_its_comment():
    # review RV3 (F3): escaped in code too, since no tracker of ours can promise to agree with GitHub on what is code;
    # there it costs a visible `&amp;` (was: code kept its entities as written)
    b = body("run `echo &lt;x&gt;` then\n```\nif a &lt; b: pass <!-- c -->\n```\ncc @fakemaint")
    assert "`echo &amp;lt;x&amp;gt;`" in b and "if a &amp;lt; b: pass &lt;!-- c -->" in b, b
    assert "@<!-- -->fakemaint" in b, b


# ---- 2. an entity for `-`, `_` or `.` never splits a known value ----------------------------------------------------

@pytest.mark.parametrize("text", [
    "node spark&#45;a7", "node spark&#x2d;a7", "node spark&hyphen;a7", "node spark&period;a7",
])
def test_2_a_host_split_by_a_separator_entity_is_scrubbed(text):
    assert scrub(K, text) == "node <host>"


@pytest.mark.parametrize("text", ["user qz&#95;mira", "user qz&lowbar;mira"])
def test_2_a_user_split_by_an_underscore_entity_is_scrubbed(text):
    assert scrub(Known(users={"qz_mira"}), text) == "user <user>"


def test_2_other_punctuation_entities_stay_as_written():
    text = "a &lt; b &amp;&amp; c &quot;d&quot; e&nbsp;f"
    assert scrub(K, text) == clean(text) == text


# ---- 3. a placeholder never ends a URL; an escaped separator never splits a value ----------------------------------

def test_3_a_url_after_a_placeholder_is_still_read_as_a_url():
    out = scrub(Known(), "https://app.globus.org/file-manager/collections/1f2e3d4c-1111-2222-3333-444455556666/"
                         "overview%2Fhome%2Fbobsmith%2Fsecret")
    assert "bobsmith" not in out and "<uuid>" in out, out
    out = scrub(Known(), "https://compute.api.globus.org/v2/endpoints/1f2e3d4c-1111-2222-3333-444455556666/files/"
                         "%2Fhome%2Fbobsmith%2Fdata.h5")
    assert "bobsmith" not in out, out


def test_3_a_home_directory_in_a_url_path_is_scrubbed_and_a_plain_url_path_kept():
    assert scrub(Known(), "https://fakelab.org/dav/home/bobsmith/proj") == "https://<host>/dav/home/<path>"
    assert scrub(Known(), "see https://github.com/globus/globus-compute/blob/main/README.md#L10") == (
        "see https://github.com/globus/globus-compute/blob/main/README.md#L10")


def test_3_an_escaped_separator_inside_a_value_and_an_escape_s_own_letters():
    assert scrub(K, "spark%2Da7 and spark%5Fa7 and spark%2Ea7") == "<host> and <host> and <host>"
    assert scrub(K, "qz%2Emira and qz%5Fmira") == "qz%2Emira and qz%5Fmira"   # `qz.mira` is not `qzmira`
    assert scrub(K, "url %2Cabby%20 and %ABby") == "url %2C<user>%20 and %ABby"   # `%AB` + `by`: no abby


@pytest.mark.parametrize("text", [
    'printf "%-20s%40s.txt\\n" a b',
    "wget 'https://fakelab.org/files/report%202026.pdf?dl=1'",
    "sacct --format=JobID%20,JobName%40,User%12,Account%20",
    'squeue -o "%.18i %.9P %.30j %.8u %.2t %.10M %.6D %R"',
    "sacct --format=JobID%9200417 ; log at 50%9200417",
])
def test_3_format_strings_and_escaped_numbers_are_kept(text):
    out = scrub(K, text)
    assert out == text.replace("fakelab.org", "<host>"), out


# ---- 4. a tab line is joined only after a qstat -f attribute line ----------------------------------------------------

@pytest.mark.parametrize("text", [
    'Exception in thread "main" java.lang.IllegalStateException: expected count = 3\n\tat com.foo.Bar.run(Bar.java:12)',
    "FAILED tests/test_x.py::test_a - assert result = 3\n\tat line 4",
    "some message: x = 1\n\tqzmi\n\tra",
])
def test_4_a_trace_whose_message_has_an_equals_keeps_its_tabs(text):
    assert clean(text) == text


def test_4_the_path_after_such_a_trace_is_scrubbed_as_a_path():
    assert scrub(Known(), "IllegalStateException: expected count = 3\n\t/home/bobsmith/proj/run.py:12") == (
        "IllegalStateException: expected count = 3\n\t/home/<path>/run.py:12")


def test_4_a_qstat_wrap_joins_and_a_tab_indented_attribute_does_not():
    assert clean("    Job_Owner = qz\n\tmira@login07.fakehpc.example.edu") == (
        "    Job_Owner = qzmira@login07.fakehpc.example.edu")
    text = "Job Id: 4567890.pbs01\n\tJob_Owner = bob@fakehost\n\tAccount_Name = qzproj"
    assert clean(text) == text


# ---- 5. a secret in a URL's fragment -----------------------------------------------------------------------------

@pytest.mark.parametrize("text,private", [
    ("https://app.fakelab.org/callback#access_token=ya29a0AfH6SMBx&expires_in=3599", "ya29a0AfH6SMBx"),
    ("https://app.fakelab.org/callback#code=4%2F0AX4XfWhq9&state=xyz", "0AX4XfWhq9"),
    ("https://app.fakelab.org/cb#id_token=abc%2Ddef%2Dghi99&state=1", "ghi99"),
])
def test_5_a_fragment_secret_is_scrubbed(text, private):
    out = scrub(Known(), text)
    assert private not in out and "<secret>" in out, out


def test_5_a_fragment_that_is_no_secret_is_kept():
    assert scrub(Known(), "see README.md#install and #L10") == "see README.md#install and #L10"


# ---- 6. the recent tool calls are defused too ------------------------------------------------------------------------

def test_6_a_mention_in_a_recent_call_s_summary_is_defused():
    b = body("x", recent=[RecentCall(tool="run_shell", summary="cc @octocat; see ?cc=%40octocat", notice="")])
    line = next(ln for ln in b.splitlines() if ln.startswith("- `run_shell`"))
    assert "@octocat" not in line, line
