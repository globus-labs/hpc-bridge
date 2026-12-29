"""report_issue: a bug report for hpc-bridge itself, drafted and scrubbed, never posted (the user's decisions of
2026-12-15: an opt-in scrubbed log excerpt; the agent posts with `gh` on the user's yes, or hands the text over).

What is proved here, on fake data only (no real username, account, job id, host or email):
- the scrubber, on a realistic corpus with every kind it names, leaves none of them (no false negatives there), and keeps
  what a report needs (the facility's public name, a walltime, hpc-bridge's own ids, versions, public URLs);
- the session's own private values (the local user, home and hostname; the remote user, SSH host and login node; the
  account; the block's job id) are replaced wherever they appear;
- the agent's fields go through the same scrubber; the body says a scrub ran and what it replaced;
- the log excerpt is absent unless the call opts in, and bounded when it does;
- the tool spawns no process (gh above all) and opens no network connection;
- the body file is written outside any git work tree, 0600, and never inside the repo;
- the answer carries the duplicate search and the `gh issue create` command (labelled agent-report), and the tool's own
  description carries the rule for a harness that never loads the skill.
"""
from __future__ import annotations

import os
import shlex
import stat
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session

from hpc_bridge import issue_report as report
from hpc_bridge import server
from hpc_bridge.context import AppCtx
from hpc_bridge.core import Core
from hpc_bridge.issue_report import EXCERPT_MAX, EXCERPT_NOTICE_MAX, Known, RecentCall, Scrubber
from hpc_bridge.profile import Profile
from tests.fakes import FakeFacility, fake_entry

REPO_ROOT = Path(__file__).resolve().parents[1]


# ---- the fake world -------------------------------------------------------------------------------------------------

LOCAL_USER = "fakeuser1"
LOCAL_HOST = "fake-laptop-7.local"
REMOTE_USER = "fakeremote2"
SSH_HOST = "login07.fakehpc.example.edu"
ACCOUNT = "fake-alloc7"
JOB = "9100001"
CANARY_HOST = "fc0042"
CANARY_USER = "fakemapped3"


def _known() -> Known:
    return Known(users={LOCAL_USER, REMOTE_USER}, homes={f"/home/{LOCAL_USER}"}, accounts={ACCOUNT},
                 hosts={SSH_HOST, LOCAL_HOST}, job_ids={JOB}, keep={"anvil"})


# (kind, a line as hpc-bridge or a facility would say it, the private parts that must be gone)
CORPUS: list[tuple[str, str, tuple[str, ...]]] = [
    # usernames
    ("user", f"connected as {LOCAL_USER} on anvil", (LOCAL_USER,)),
    ("user", f"the worker runs as {REMOTE_USER}", (REMOTE_USER,)),
    ("user", "run squeue -u someone4 -h -o %i to list the jobs", ("someone4",)),
    ("user", "ssh -o BatchMode=yes otherfake5@login02 true", ("otherfake5",)),
    ("user", "a file under ~fakeperson6/runs", ("fakeperson6",)),
    ("user", '{"user": "jsonfake8", "state": "R"}', ("jsonfake8",)),
    ("user", "env USER=envfake9 LOGNAME=envfake9 ran", ("envfake9",)),
    ("user", "sacct --user=flagfake10 -X", ("flagfake10",)),
    ("user", "git clone ssh://urlfake11@git.example.org/x.git", ("urlfake11",)),
    # home paths
    ("path", "wrote /home/homefake1/.hpc-bridge/out.log", ("homefake1",)),
    ("path", "read /Users/macfake2/Projects/x", ("macfake2",)),
    ("path", "Delta home /u/deltafake3/venv", ("deltafake3",)),
    ("path", "NERSC home /global/homes/n/nerscfake4/x", ("nerscfake4",)),
    ("path", "TACC home /home1/01234/taccfake5/x", ("taccfake5",)),
    ("home", r"C:\Users\winfake6\AppData\Local", ("winfake6",)),
    ("home", f"the session root is /home/{LOCAL_USER}/.hpc-bridge/sessions", (LOCAL_USER,)),
    # account codes
    ("account", "#SBATCH -A FAK123456", ("FAK123456",)),
    ("account", "sbatch --account=pi-fakeperson --partition=debug job.sh", ("pi-fakeperson",)),
    ("account", '{"account": "proj-fake42", "partition": "debug"}', ("proj-fake42",)),
    ("account", "charged to account TG-FAK654321 today", ("FAK654321",)),
    ("account", "NERSC project m9999_g has 10 NH left", ("m9999_g",)),
    ("path", "data under /lus/eagle/projects/FakeProject/run1", ("FakeProject",)),
    ("account", "qsub -A fakeproj2 -q debug job.pbs", ("fakeproj2",)),
    ("account", f"the block charges {ACCOUNT} on debug", (ACCOUNT,)),
    ("account", "allocation=fakealloc", ("fakealloc",)),
    # scheduler job ids
    ("job-id", "Submitted batch job 9100002", ("9100002",)),
    ("job-id", "end it now with scancel 9100003", ("9100003",)),
    ("job-id", "qdel 4567890.fakepbs01.hsn.cm.example.gov", ("4567890", "fakepbs01")),
    ("job-id", "JobId=9100004 JobName=hpcb UserId=x", ("9100004",)),
    ("job-id", '{"native_id": "9100005", "state": "PENDING"}', ("9100005",)),
    ("job-id", "srun: job 9100006 queued and waiting for resources", ("9100006",)),
    ("job-id", "job-0123456789ab · queued as Slurm 9100007", ("9100007",)),
    ("job-id", "compute block up on debug · job 1.fakepbsserver", ("1.fakepbsserver",)),
    ("job-id", "qstat -f 9100008", ("9100008",)),
    ("job-id", "array job 9100009_[0-3] queued", ("9100009",)),
    ("job-id", f"the block's job {JOB} is RUNNING", (JOB,)),
    # emails
    ("email", "identity fake.person@example.org was refused", ("fake.person", "example.org")),
    ("email", "contact help+fake@example.edu", ("help+fake",)),
    # node hostnames
    ("host", f"the manager landed on {SSH_HOST}", ("login07", "fakehpc")),
    ("host", "pinned to login42.otherfake.example.gov:22", ("login42", "otherfake")),
    ("host", "the worker ran on nid001234", ("nid001234",)),
    ("host", "Cray node x3005c0s13b0n0 answered", ("x3005c0s13b0n0",)),
    ("host", "nodes nid[001234-001240] allocated", ("001234-001240",)),
    ("host", "polaris-login-02 refused the key", ("polaris-login-02",)),
    ("host", "ran on login04 as expected", ("login04",)),
    ("host", f"from {LOCAL_HOST} over ssh", ("fake-laptop-7",)),
    ("host", "https://login03.fakehpc.example.edu:8443/api", ("login03",)),
    # IPs
    ("ip", "connect to host 10.11.12.13 port 22: timed out", ("10.11.12.13",)),
    ("ip", "SSH_CONNECTION=192.0.2.44 51515 198.51.100.7 22", ("192.0.2.44", "198.51.100.7")),
    ("ip", "bound to fd00:dead:beef::17 on hsn0", ("fd00:dead:beef::17",)),
    ("ip", "link fe80::1ff:fe23:4567:890a up", ("fe80::1ff:fe23:4567:890a",)),
    # Globus / endpoint UUIDs
    ("uuid", "endpoint 0e0e0e0e-1111-4222-8333-444444444444 is online", ("0e0e0e0e-1111-4222-8333-444444444444",)),
    ("uuid", "task 9F9F9F9F-AAAA-4BBB-8CCC-DDDDDDDDDDDD failed", ("9F9F9F9F-AAAA",)),
    # anything shaped like a credential
    ("secret", "Authorization: Bearer fakeBearerValue0123", ("fakeBearerValue0123",)),
    ("secret", "headers {'Authorization': 'Basic ZmFrZTpmYWtl'}", ("ZmFrZTpmYWtl",)),
    ("secret", "refresh_token=FakeRefresh0123456789", ("FakeRefresh0123456789",)),
    ("secret", "password: FakePass99!", ("FakePass99!",)),
    ("secret", "GLOBUS_COMPUTE_CLIENT_SECRET=fakesecretvalue1", ("fakesecretvalue1",)),
    ("secret", "gh token ghp_FAKEfakeFAKEfakeFAKEfake0123", ("ghp_FAKEfakeFAKEfakeFAKEfake0123",)),
    ("secret", "key sk-ant-fake-0123456789abcdefFAKE", ("sk-ant-fake-0123456789abcdefFAKE",)),
    ("secret", "jwt eyJmYWtlIjoxfQ.eyJzdWIiOiJmYWtlIn0.ZmFrZXNpZw", ("eyJmYWtlIjoxfQ",)),
    ("secret", "index https://fakeidx:FakeIdxPass@pypi.example.org/simple", ("FakeIdxPass", "fakeidx")),
    ("secret", "opaque 3f9c2b7a1d4e8f60a5b3c2d1e0f9a8b7c6d5e4f3 in the reply", ("3f9c2b7a1d4e8f60a5b3c2d1e0f9a8b7c6d5e4f3",)),
    ("secret", "-----BEGIN OPENSSH PRIVATE KEY-----\nZmFrZWtleWZha2VrZXk=\n-----END OPENSSH PRIVATE KEY-----",
     ("ZmFrZWtleWZha2VrZXk=",)),
    ("secret", "-----BEGIN RSA PRIVATE KEY-----\nZmFrZWN1dGtleQ== (cut here", ("ZmFrZWN1dGtleQ==",)),
    ("secret", "authorized ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIFakeFakeFakeFake fake@host", ("AAAAC3NzaC1lZDI1NTE5",)),
]


@pytest.mark.parametrize("kind,line,private", CORPUS, ids=[f"{k}-{i}" for i, (k, _, _) in enumerate(CORPUS)])
def test_the_scrubber_leaves_none_of_each_kind_and_says_which_it_replaced(kind, line, private):
    scrub = Scrubber(_known())
    out = scrub(line)
    for bit in private:
        assert bit not in out, (bit, out)
    assert f"<{kind}>" in out and scrub.counts[kind] >= 1, (out, scrub.counts)


def test_the_whole_corpus_at_once_leaves_nothing_private_and_names_every_kind():
    scrub = Scrubber(_known())
    out = scrub("\n".join(line for _, line, _ in CORPUS))
    for _, _, private in CORPUS:
        for bit in private:
            assert bit not in out, (bit, out)
    assert set(report.KINDS) - {"facility"} <= set(scrub.counts), scrub.counts   # (a facility name: when known)
    said = scrub.said()
    assert all(f"`<{k}>`" in said for k in set(report.KINDS) - {"facility"}), said


def test_the_scrubber_keeps_what_a_report_needs():
    scrub = Scrubber(_known())
    line = ("anvil · compute block up on debug for 01:00:00 · session 0.42 NH; job-0123456789ab, batch-0123456789ab, "
            "poll_task compute-3, connect_facility(anvil, route=personal); hpc-bridge 0.1.35, Python 3.12.4; "
            "1 node, 4 cores, 2 jobs; see https://github.com/globus-labs/hpc-bridge/issues and "
            "https://app.globus.org/file-manager; mcp.server.fastmcp and os.path.join; exit 0")
    assert scrub(line) == line, scrub(line)
    assert not scrub.counts


def test_a_placeholder_is_never_replaced_again_and_the_same_text_scrubs_the_same():
    once = Scrubber(_known())("\n".join(line for _, line, _ in CORPUS))
    twice = Scrubber(_known())
    assert twice(once) == once and not twice.counts, twice.counts


# ---- what the session knows to be private ---------------------------------------------------------------------------

@pytest.fixture()
def fake_machine(monkeypatch, tmp_path):
    """This machine as a report sees it: a fake login name, home and hostname (never the real ones)."""
    home = tmp_path / "home" / LOCAL_USER
    home.mkdir(parents=True)
    for name in ("USER", "LOGNAME", "LNAME", "USERNAME"):
        monkeypatch.setenv(name, LOCAL_USER)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(report, "_local_host", lambda: LOCAL_HOST)
    for name in ("HPC_BRIDGE_SSH_USER", "HPC_BRIDGE_SSH_HOST", "HPC_BRIDGE_ACCOUNT", "CLAUDE_PLUGIN_DATA"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path / "state"))
    return home


def _app(**over) -> AppCtx:
    """A bound session on `anvil` over SSH: the remote user and host, a compute block with its job, account and the
    login node a check ran on."""
    fac = FakeFacility()
    fac.cli = SimpleNamespace(target=SimpleNamespace(user=REMOTE_USER, host=SSH_HOST, ssh_alias="fakehpc",
                                                     host_key_alias=None))
    app = AppCtx(facility=fac, profile=Profile())
    app.machine = "anvil"
    app.bound_entry = fake_entry(id="anvil", facility_key="purdue")   # a registry entry: its id is public
    app.compute_choice["account"] = ACCOUNT
    rt = server._shape_runtime(app, "compute")
    rt.user_endpoint_config["account"] = ACCOUNT
    rt.block.job = JOB
    rt.last_canary = SimpleNamespace(worker_host=CANARY_HOST, worker_job=JOB, worker_user=CANARY_USER)
    for k, v in over.items():
        setattr(app, k, v)
    return app


def test_the_session_s_own_values_are_known(fake_machine):
    known = report.known_values(_app(), report.Setting(facility="anvil", public=True))
    assert {LOCAL_USER, REMOTE_USER, CANARY_USER} <= known.users
    assert {SSH_HOST, "fakehpc", LOCAL_HOST, CANARY_HOST} <= known.hosts
    assert known.accounts >= {ACCOUNT} and known.job_ids >= {JOB}
    assert str(fake_machine) in known.homes and known.keep == {"anvil"}
    assert "login07" in report._expanded(known)["host"]   # the host's first label: the Scrubber adds it
    out = Scrubber(known)("endpoint hpc-bridge-login07-fakehpc-example-edu; login07_fakehpc_example_edu")
    assert "login07" not in out and "fakehpc" not in out, out   # `-`, `_`, `.`: one separator


def test_a_known_value_is_replaced_wherever_it_appears_but_never_the_facility_s_name(fake_machine):
    scrub = Scrubber(report.known_values(_app(), report.Setting(facility="anvil", public=True)))
    out = scrub(f"anvil: {CANARY_USER} on {CANARY_HOST} ran job {JOB} for {ACCOUNT}; {fake_machine}/x; "
                f"{LOCAL_HOST}; via fakehpc as {REMOTE_USER}")
    for bit in (CANARY_USER, CANARY_HOST, JOB, ACCOUNT, LOCAL_USER, "fake-laptop", "fakehpc", REMOTE_USER):
        assert bit not in out, (bit, out)
    assert out.startswith("anvil: "), out


# ---- the tool, through the MCP layer ---------------------------------------------------------------------------------

def _mcp(app, reach: bool = False) -> FastMCP:
    @asynccontextmanager
    async def life(_s):
        yield Core(app)

    srv = FastMCP("endpoint", lifespan=life)
    server._register_tools(srv, reach=reach)
    return srv


async def _report(app, **args):
    async with create_connected_server_and_client_session(_mcp(app)._mcp_server) as client:
        got = await client.call_tool("report_issue", args)
    assert not got.isError, got.content
    return got.structuredContent


FIELDS = {
    "doing": f"run_shell(command='squeue -u {REMOTE_USER}', shape='login') on {SSH_HOST} with account {ACCOUNT}",
    "expected": "the queue listing, exit 0",
    "happened": f"stop_endpoint said draining forever after scancel {JOB}; worker ran as {CANARY_USER}",
}


async def test_a_draft_is_scrubbed_written_outside_the_repo_and_carries_the_commands(fake_machine, tmp_path):
    sc = await _report(_app(), **FIELDS, facility="anvil (personal route)")
    assert sc["phase"] == "drafted" and sc["summary"].startswith("issue draft ready — not posted"), sc
    body, title = sc["body"], sc["title"]
    for bit in (REMOTE_USER, SSH_HOST, ACCOUNT, JOB, CANARY_USER, LOCAL_USER, str(fake_machine)):
        assert bit not in body and bit not in title and bit not in sc["search_command"], bit
    for head in ("## What happened", "## What was expected", "## What the agent was doing", "## Environment",
                 "## Recent tool calls"):
        assert head in body, head
    assert "## Log excerpt" not in body and sc["log_excerpt"] is False
    assert "- Facility: anvil (an endpoint hpc-bridge stood up over SSH, Slurm)" in body, body
    assert "- Facility, as the agent named it: anvil (personal route)" in body
    assert "Blocks: compute " in body and "hpc-bridge " in body and "Python " in body
    assert "scrubbed this report before anyone saw it: it replaced" in body and "`<job-id>`" in body
    assert sc["scrubbed"]["job-id"] >= 1 and sc["scrubbed"]["account"] >= 1
    # the file: the body, 0600, under the state dir, outside the repo and any git work tree
    path = Path(sc["body_file"])
    assert path.read_text(encoding="utf-8") == body
    assert path.is_relative_to(tmp_path / "state" / "reports") and not path.is_relative_to(REPO_ROOT)
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    # the commands: a duplicate search first, then the post — gh, the repo, the title and the file, and no label
    assert sc["search_command"].startswith('gh issue list --repo globus-labs/hpc-bridge --search "')
    assert sc["search_command"].endswith('" --state all')
    terms = sc["search_command"].split('"')[1]
    assert terms and all(c.isalnum() or c in " _-" for c in terms), terms
    assert "stop_endpoint" in terms.split(), terms
    argv = shlex.split(sc["create_command"])
    assert argv == ["gh", "issue", "create", "--repo", "globus-labs/hpc-bridge", "--label", "agent-report",
                    "--title", title, "--body-file", str(path)], argv
    notice = sc["notice"]
    assert "Nothing was posted" in notice and "explicit yes" in notice and "search_command" in notice
    assert "gh issue comment" in notice and "include_log_excerpt=true" not in notice   # no notices to offer yet


async def test_the_title_defaults_to_the_start_of_what_happened_and_is_scrubbed(fake_machine):
    sc = await _report(_app(), **FIELDS)
    assert sc["title"].startswith("stop_endpoint said draining forever after scancel <job-id>"), sc["title"]
    sc = await _report(_app(), **FIELDS, title=f"draining forever for {REMOTE_USER}")
    assert sc["title"] == "draining forever for <user>", sc["title"]


async def test_nothing_is_drafted_without_what_happened(fake_machine):
    sc = await _report(_app(), doing="x", expected="y", happened="   ")
    assert sc["phase"] == "refused" and sc["body_file"] is None and not sc["create_command"], sc
    assert sc["summary"] == "report_issue refused — nothing drafted"


async def test_with_nothing_bound_it_says_so(fake_machine):
    fac = FakeFacility()
    fac.implicit = True   # binding._default_local_facility's mark
    sc = await _report(AppCtx(facility=fac, profile=Profile()), **FIELDS)
    assert "- Facility: none connected" in sc["body"] and "Blocks: none yet" in sc["body"], sc["body"]


async def test_the_recent_calls_are_named_by_their_summaries_and_a_raised_call_too(fake_machine, monkeypatch):
    app = _app()

    async def no_facilities(query: str = ""):
        return []

    monkeypatch.setattr("hpc_bridge.core._list_facilities", no_facilities)
    async with create_connected_server_and_client_session(_mcp(app)._mcp_server) as client:
        await client.call_tool("list_facilities", {})
        refused = await client.call_tool("run_batch", {"command": f"echo {REMOTE_USER}"})   # reach off: refused
        assert refused.isError
        sc = (await client.call_tool("report_issue", {**FIELDS, "include_log_excerpt": True})).structuredContent
        again = (await client.call_tool("report_issue", FIELDS)).structuredContent
    assert [c.tool for c in app.recent_calls] == ["list_facilities", "run_batch"]   # report_issue keeps none
    assert "- `list_facilities`: no facility matches" in sc["body"], sc["body"]
    assert "- `run_batch`: run_batch raised ToolError" in sc["body"], sc["body"]
    assert "HPC_BRIDGE_REACH" not in sc["body"]   # an error keeps its type only: its words can quote the arguments
    assert "include_log_excerpt=true" not in again["notice"]   # no notice recorded: no excerpt to offer


async def test_a_report_carries_no_call_of_another_client_of_the_same_session(fake_machine, monkeypatch):
    """Two connections to one shared session: each call is kept by the client it came from, so neither one's draft names
    the other's, nor its words in the excerpt."""
    async def no_facilities(query: str = ""):
        return []

    monkeypatch.setattr("hpc_bridge.core._list_facilities", no_facilities)
    shared = Core(_app())
    served = server.build_server(shared, reach=False)
    async with create_connected_server_and_client_session(served._mcp_server) as one, \
            create_connected_server_and_client_session(served._mcp_server) as two:
        await one.call_tool("list_facilities", {})
        assert (await two.call_tool("run_batch", {"command": "true"})).isError
        said = [(await c.call_tool("report_issue", {**FIELDS, "include_log_excerpt": True})).structuredContent["body"]
                for c in (one, two)]
        kept = [[c.tool for c in client.recent_calls] for client in shared.app.clients]
    assert kept == [[], ["list_facilities"], ["run_batch"]], "the default client's, then each connection's"
    assert ["`list_facilities`" in body for body in said] == [True, False]
    assert ["`run_batch`" in body for body in said] == [False, True]


def _noisy_app(n: int = 20, size: int = 2000) -> AppCtx:
    app = _app()
    for i in range(n):
        app.recent_calls.append(RecentCall(
            tool="ensure_endpoint_up", summary=f"anvil · compute block provisioning · {i}",
            notice=f"MARK{i:02d} scancel {JOB} on {SSH_HOST} " + ("word " * (size // 5))))
    return app


async def test_the_log_excerpt_is_absent_unless_the_call_opts_in(fake_machine):
    app = _noisy_app(3, 100)
    sc = await _report(app, **FIELDS)
    assert "## Log excerpt" not in sc["body"] and "MARK" not in sc["body"] and sc["log_excerpt"] is False
    assert "include_log_excerpt=true" in sc["notice"] and "Ask the user" in sc["notice"]
    sc = await _report(app, **FIELDS, include_log_excerpt=True)
    assert "## Log excerpt" in sc["body"] and "MARK00" in sc["body"] and sc["log_excerpt"] is True
    assert "included because the user agreed" in sc["body"]
    assert JOB not in sc["body"] and SSH_HOST not in sc["body"] and "scancel <job-id> on <host>" in sc["body"]
    assert sc["summary"].endswith("log excerpt included"), sc["summary"]
    assert Path(sc["body_file"]).read_text(encoding="utf-8") == sc["body"]


async def test_the_log_excerpt_is_bounded_whatever_the_session_said(fake_machine):
    sc = await _report(_noisy_app(20, 2000), **FIELDS, include_log_excerpt=True)
    excerpt = sc["body"].split("## Log excerpt", 1)[1].split("\n---\n", 1)[0]
    fenced = excerpt.split("```text\n", 1)[1].split("\n```", 1)[0]
    lines = fenced.splitlines()
    assert len(fenced) <= EXCERPT_MAX and 1 <= len(lines) <= report.EXCERPT_CALLS, (len(fenced), len(lines))
    assert all(len(ln) <= len("ensure_endpoint_up: ") + EXCERPT_NOTICE_MAX + 2 for ln in lines)
    assert "MARK19" in fenced and "MARK00" not in fenced   # the newest kept
    assert lines == sorted(lines)                          # oldest first


async def test_a_long_field_is_bounded_and_leaves_no_secret_at_its_cut(fake_machine):
    secret = "FakeRefresh" + "0123456789" * 4
    sc = await _report(_app(), doing="x", expected="y", happened="word " * 390 + f"refresh_token={secret} tail")
    assert "FakeRefresh" not in sc["body"] and "0123456789" not in sc["body"]
    happened = sc["body"].split("## What happened\n", 1)[1].split("\n\n## ", 1)[0]
    assert len(happened) <= report.FIELD_MAX + 2


# ---- it never posts: no process, no network --------------------------------------------------------------------------

_WATCHING: list[str] | None = None
_SPAWNS = ("subprocess.Popen", "os.system", "os.posix_spawn", "os.exec", "os.fork", "os.forkpty", "os.spawn",
           "os.startfile", "pty.spawn")
_NETWORK = ("socket.connect", "socket.getaddrinfo", "urllib.Request", "http.client.connect")


def _audit(event: str, _args: tuple) -> None:
    if _WATCHING is not None and event in (*_SPAWNS, *_NETWORK):
        _WATCHING.append(event)


sys.addaudithook(_audit)


@pytest.mark.client_view   # conftest leaves remote._ssh_config as it is: an `ssh -G` would really run (a fake)
async def test_the_tool_spawns_no_process_and_opens_no_connection(fake_machine, tmp_path, monkeypatch):
    """The realistic session: a pinned target behind a dotless ssh-config alias (`fakehpc`), the user named, as
    binding always builds it. A FAKE `ssh` (a wrapper script, first on PATH) would log any call. Nothing runs: no
    `gh`, no `ssh -G`, no connection."""
    global _WATCHING
    fakebin = tmp_path / "fakebin"
    fakebin.mkdir()
    (fakebin / "ssh").write_text('#!/bin/sh\necho "$@" >> "$FAKESSH_LOG"\nprintf "user qzmira\\n"\n')
    (fakebin / "ssh").chmod(0o755)
    monkeypatch.setenv("PATH", f"{fakebin}:{os.environ.get('PATH', '')}")
    monkeypatch.setenv("FAKESSH_LOG", str(tmp_path / "ssh.log"))
    app = _noisy_app(5, 200)
    assert app.facility.cli.target.ssh_alias == "fakehpc"
    srv = _mcp(app)
    async with create_connected_server_and_client_session(srv._mcp_server) as client:
        _WATCHING = []
        try:
            got = await client.call_tool("report_issue", {**FIELDS, "include_log_excerpt": True})
            seen = list(_WATCHING)
        finally:
            _WATCHING = None
    assert not got.isError and got.structuredContent["phase"] == "drafted"
    assert seen == [], seen
    assert not (tmp_path / "ssh.log").exists()


async def test_the_watch_itself_sees_a_spawn():
    """The audit hook above would see gh: a spawn under it is recorded (so the empty list above means something)."""
    global _WATCHING
    import subprocess

    _WATCHING = []
    try:
        subprocess.run([sys.executable, "-c", "pass"], check=True)
        seen = list(_WATCHING)
    finally:
        _WATCHING = None
    assert "subprocess.Popen" in seen, seen


# ---- where the body goes ---------------------------------------------------------------------------------------------

def test_the_body_goes_to_the_plugin_data_dir_when_the_host_gives_one(fake_machine, tmp_path, monkeypatch):
    monkeypatch.setenv("CLAUDE_PLUGIN_DATA", str(tmp_path / "plugin-data"))
    path, why = report.write_body("body")
    assert path is not None and not why
    assert path.parent == (tmp_path / "plugin-data" / "reports").resolve() and path.read_text() == "body"
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700


@pytest.mark.parametrize("var", ["CLAUDE_PLUGIN_DATA", "HPC_BRIDGE_STATE_DIR"])
def test_a_data_dir_inside_a_git_work_tree_is_never_written(fake_machine, tmp_path, monkeypatch, var):
    """A fake work tree (never the real repo): a data directory pointed into it is passed over for a private temporary
    directory, so a draft never lands where `git add` would find it."""
    tree = tmp_path / "project"
    (tree / ".git").mkdir(parents=True)
    monkeypatch.delenv("CLAUDE_PLUGIN_DATA", raising=False)
    monkeypatch.setenv(var, str(tree / "data"))
    path, _ = report.write_body("body")
    assert path is not None and not path.resolve().is_relative_to(tree.resolve()), path
    assert not (tree / "data").exists()
    assert path.read_text() == "body" and stat.S_IMODE(path.stat().st_mode) == 0o600
    path.unlink()
    path.parent.rmdir()


def test_the_repo_itself_is_a_work_tree_the_guard_sees():
    assert report._in_work_tree(REPO_ROOT / "src" / "hpc_bridge")


# ---- the tool's own words --------------------------------------------------------------------------------------------

async def test_the_description_carries_the_rule_for_a_harness_that_never_loads_the_skill():
    tools = {t.name: t for t in await _mcp(SimpleNamespace()).list_tools()}
    doc = " ".join((tools["report_issue"].description or "").split()).lower()
    assert "never post without the user's explicit yes" in doc, doc
    assert "search for duplicates first" in doc, doc
    assert "never posts" in doc and "include_log_excerpt=true" in doc and "gh" in doc
    assert set(tools["report_issue"].inputSchema["required"]) == {"doing", "expected", "happened"}


def test_the_tool_labels_its_issue_agent_report():
    src = (REPO_ROOT / "src" / "hpc_bridge" / "issue_report.py").read_text()
    assert 'LABEL = "agent-report"' in src


def test_the_issue_template_has_the_draft_s_sections():
    tpl = (REPO_ROOT / ".github" / "ISSUE_TEMPLATE" / "agent-report.md").read_text()
    for head in ("## What happened", "## What was expected", "## What the agent was doing", "## Environment",
                 "## Recent tool calls", "## Log excerpt"):
        assert head in tpl, head
    assert "labels: agent-report" in tpl.split("---", 2)[1]

