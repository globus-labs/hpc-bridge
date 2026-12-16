"""report_issue, review round 5 (2026-12-16): nothing is shown decoded. Decoding only helps FIND a value; the body
keeps the characters as written, but for the replacements. Each rule is pinned on BOTH sides, scrubbed and kept, with
the reviewer's probe cases. Fake values only.
"""
from __future__ import annotations

import subprocess
from types import SimpleNamespace

import pytest

from hpc_bridge import binding
from hpc_bridge import issue_report as report
from hpc_bridge.facility import remote
from hpc_bridge.issue_report import Known, Scrubber, clean
from tests.test_login_pin_nat import _profile


def scrub(known: Known, text: str) -> str:
    return Scrubber(known)(clean(text))


K = Known(users={"qzmira", "iris"}, hosts={"fakebox7", "spark-a7.fakelab.org"}, job_ids={"9200417"},
          accounts={"cis990001"})


# ---- 1. `%XX`: secrets read as written; an escape decoded only in a URL, and only of a character with no meaning -----

@pytest.mark.parametrize("text,private", [
    ("https://qzmira:hunter%202@fakebox7/x", ("hunter", "%202", " 2")),
    ("?password=correct%20horse%20battery&x=1", ("correct", "horse", "battery")),
    ("the password is pass%20word99", ("pass%20", "word99")),
    ("curl --user qz:pa%20ss https://fakebox7/ ; export API_TOKEN=abc%20defghij", ("pa%20ss", "defghij")),
    ("https://u%3Apw9secret%40fakebox7/x", ("pw9secret",)),             # a secret its escapes spell is read too
    ("?q=owner%20iris%20jobs", ("iris",)),                              # an escape ends a word: nothing decoded
    ("cmd=squeue%20-j%209200417", ("9200417",)),
    ("https://app.globus.org/file-manager?origin_path=%2Fhome%2Fqzmira%2F", ("qzmira",)),
])
def test_1_an_encoded_secret_or_value_is_scrubbed(text, private):
    out = scrub(K, text)
    assert not [p for p in private if p in out], out


def test_1_an_encoded_email_or_tilde_is_read_by_the_patterns_alone():
    assert scrub(Known(), "login_hint=qzmira%40fakeuni.edu") == "login_hint=<email>"
    assert scrub(Known(), "%7Eqzmira") == "%7E<user>"


@pytest.mark.parametrize("text", [
    'sinfo -o "%20P %10a %10l %6D %N"',
    "#SBATCH --array=1-100\n#SBATCH -o out_%A_%4a.log",
    "#SBATCH --output=slurm-%A_%a.out\n#SBATCH --error=%x-%j.err\n#SBATCH -o run-%5a.log",
    'awk \'{printf "%10s %5d\\n", $1, $2}\'',
    'printf "%02d:%5d %10s %08x %2f %3a %40s\\n" 1 2 3 4',
    "date +%Y%m%d_%H%M%S ; log at %d%b",
    "node at 95% CPU and 100%memory; load 12%25 of quota",
    "name caf%C3%A9 and %E2%80%AE reversed and ping %40octocat; line%0Anext",
])
def test_1_format_strings_and_plain_percents_are_kept_as_written(text):
    assert scrub(K, text) == clean(text) == text


def test_1_a_kept_url_stays_one_url():
    url = "see https://github.com/globus/globus-compute/issues?q=is%3Aissue%20label%3Abug"
    assert scrub(K, url) == "see https://github.com/globus/globus-compute/issues?q=is:issue%20label:bug"
    assert clean(url) == url


# ---- 2. a known host's domain never covers the registry's public hosts --------------------------------------------

def test_2_the_pinned_node_s_domain_leaves_the_public_login_hosts():
    known = Known(users={"qzmira"}, hosts={"dt-login02.delta.ncsa.illinois.edu"})
    assert "delta.ncsa.illinois.edu" not in report._expanded(known)["host"]
    text = "ssh login.delta.ncsa.illinois.edu refused; DeltaAI is dtai-login.delta.ncsa.illinois.edu"
    assert scrub(known, text) == text
    assert scrub(known, "dt-login02.delta.ncsa.illinois.edu refused") == "<host> refused"
    known = Known(hosts={"login02.expanse.sdsc.edu"}, public_hosts={"login.expanse.sdsc.edu"})
    assert scrub(known, "ssh login.expanse.sdsc.edu: denied; login02.expanse.sdsc.edu up") == (
        "ssh login.expanse.sdsc.edu: denied; <host> up")


def test_2_a_private_site_s_domain_is_still_scrubbed_and_a_country_s_second_level_never():
    known = Known(hosts={"fakebox7.fakelab.org"})
    assert scrub(known, "spark-b2.fakelab.org up; see fakelab.org") == "<host> up; see <host>"
    assert "ac.uk" not in report._expanded(Known(hosts={"mybox.ac.uk"}))["host"]


# ---- 3. a tab-continued line is joined only after a qstat -f attribute line ---------------------------------------

def test_3_a_qstat_continuation_is_joined_and_scrubbed():
    text = ("Job Id: 4567890.pbs01\n    Job_Owner = qzmira@login07.fakehpc.examp\n\tle.edu\n"
            "    Variable_List = PBS_O_LOGNAME=qzmira,\n\tPBS_O_HOST=login07.fakehpc.example.edu")
    out = scrub(K, text)
    assert "qzmira" not in out and "login07" not in out and "examp" not in out, out


@pytest.mark.parametrize("text", [
    'Exception in thread "main" java.lang.RuntimeException: boom\n\tat com.foo.Bar.run(Bar.java:12)\n'
    "\tat com.foo.Main.main(Main.java:3)",
    "```make\nall:\n\tgcc -o x x.c\n\t./x\n```",
    "goroutine 1 [running]:\nmain.main()\n\t/src/main.go:12 +0x1d\nexit status 2",
    "JOBID\tNAME\tSTATE\n9200418\tjob\tRUNNING",
])
def test_3_a_trace_a_makefile_and_a_go_panic_keep_their_tabs(text):
    assert clean(text) == text
    assert scrub(K, text).count("\n\t") == text.count("\n\t")   # (the panic's path is scrubbed, as any path)


# ---- 4. entities and comments: only what splits a word goes; markup stays text ------------------------------------

@pytest.mark.parametrize("text", [
    "before &lt;!-- the rest is hidden after this",
    "&lt;details&gt;&lt;summary&gt;x&lt;/summary&gt;",
    "qzmir&amp;#97; and &amp;#64;octocat and &amp;#8238;evil",
    "Error: &lt;html&gt;&lt;title&gt;503&lt;/title&gt; Tom &amp; Jerry &quot;x&quot; a&nbsp;b",
    "a <!-- a note --> b",
    "if [ $a -lt 3 ]; then echo &gt; out; fi && echo 'x<!--y-->z'",
])
def test_4_markup_and_real_comments_stay_as_written(text):
    assert scrub(K, text) == clean(text) == text


@pytest.mark.parametrize("text", [
    "owner qz&shy;mira", "owner qz&#8203;mira", "owner qz&zwj;mira", "owner qz&#x200B;mira",
    "owner qz<!---->mira", "owner qz<!-- -->mira", "owner qzmir&#97;",
])
def test_4_a_splitting_entity_or_empty_comment_goes_and_the_value_is_scrubbed(text):
    assert scrub(K, text) == "owner <user>"


def test_4_a_bidi_entity_goes_and_mentions_are_still_defused():
    assert clean("abc&#8238;def") == "abcdef"
    d = report.draft(None, doing="x", expected="y", happened="cc @fakemaint; &lt;!-- not a comment; qz<!-- -->mira",
                     known=K, recent=[], setting=report.Setting())
    head = d.body.split("\n---\n")[0]
    # (round 6: the body escapes an entity's `&`, so GitHub shows `&lt;!--` as written)
    assert "@<!-- -->fakemaint" in head and "&amp;lt;!-- not a comment" in head and "qzmira" not in head, head


# ---- 5. an empty `ssh -G` answer is an answer ---------------------------------------------------------------------

@pytest.mark.client_view
def test_5_an_empty_ssh_answer_is_kept_and_not_asked_again(monkeypatch):
    calls: list[tuple] = []

    def fake_run(*a, **k):
        calls.append(a)
        return SimpleNamespace(stdout="")
    monkeypatch.setattr(subprocess, "run", fake_run)
    assert remote.ssh_config_seen("qzbox") is None                 # none ran
    assert remote._ssh_config("qzbox") == {}
    assert remote.ssh_config_seen("qzbox") == {}                   # ran, and answered nothing
    binding._slurm_facility(_profile(), alias="qzbox", user="u")
    assert [a for a in calls if "-G" in a[0]] == [calls[0]], calls


@pytest.mark.client_view
def test_5_no_ssh_at_all_is_an_answer_too(monkeypatch):
    def no_ssh(*a, **k):
        raise FileNotFoundError("ssh")
    monkeypatch.setattr(subprocess, "run", no_ssh)
    assert remote._ssh_config("qzbox") == {} and remote.ssh_config_seen("qzbox") == {}
