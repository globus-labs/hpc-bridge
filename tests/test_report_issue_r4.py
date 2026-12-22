"""report_issue, review round 4 (2026-12-15): narrow rules, each pinned on BOTH sides — what is scrubbed and what is
kept. Each was red on round 3's build (34c604b4). Fake values only; the fake `ssh` is the pin tests' wrapper script.
"""
from __future__ import annotations

import sys
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session

from hpc_bridge import binding, server
from hpc_bridge import issue_report as report
from hpc_bridge.context import AppCtx, PendingPreauth
from hpc_bridge.core import Core
from hpc_bridge.facility import remote
from hpc_bridge.issue_report import Known, Scrubber, clean
from hpc_bridge.notices.connect import _needs_preauth_result
from hpc_bridge.profile import Profile
from hpc_bridge.state import LoginNodeStore
from tests.fakes import fake_entry
from tests.test_login_pin_nat import Client, _profile, _record


def scrub(known: Known, text: str) -> str:
    return Scrubber(known)(clean(text))


# ---- R1. a role or container login is never a value; a word login only at a label; `_` is part of a word ------------

def test_r1_node_and_agent_are_never_known_users():
    out = scrub(Known(users={"node", "agent", "ubuntu", "ec2-user", "vscode", "codespace", "runner", "jovyan"}),
                "assign_node failed; the login node is down; the agent called run_shell; runner up; vscode attached")
    assert out == "assign_node failed; the login node is down; the agent called run_shell; runner up; vscode attached"


def test_r1_a_word_login_is_replaced_at_a_label_and_kept_elsewhere():
    known = Known(users={"will"})
    assert scrub(known, "ssh -l will fakebox; squeue -u will; connected as will; user=will; will@fakebox") == (
        "ssh -l <user> fakebox; squeue -u <user>; connected as <user>; user=<user>; <user>@<host>")   # RV3 F4
    assert scrub(known, "it will start; will's job; the will to run") == "it will start; will's job; the will to run"


def test_r1_an_underscore_is_part_of_a_word_for_a_whole_word_value():
    known = Known(users={"iris"})
    assert scrub(known, "assign_iris and iris_lab") == "assign_iris and iris_lab"            # kept: identifiers
    assert scrub(known, "iris's job; owner iris; hpc-bridge-iris-dev") == (
        "<user>'s job; owner <user>; hpc-bridge-<user>-dev")                                     # scrubbed


# ---- R2. inside a token only when no word of ours or of English holds the value ---------------------------------------

def test_r2_a_word_value_never_matches_inside_another_word():
    known = Known(hosts={"master.fakecluster.edu", "submit.fakehpc.edu", "server", "head"}, users={"global", "config"},
                  accounts={"service"})
    kept = ("the ControlMaster socket; submit_job refused; Submitted batch; NameError: global_settings; globally; "
            "user_endpoint_config; ServiceUnavailable; observer; git HEAD; the head of the queue; the MCP server")
    out = scrub(known, kept)
    assert "<" not in out.replace("<job-id>", ""), out
    assert scrub(known, "master.fakecluster.edu refused; ssh submit.fakehpc.edu") == "<host> refused; ssh <host>"


def test_r2_a_pbs_server_label_that_is_a_word_is_no_known_host():
    assert report._expanded(Known(job_ids={"1234567.master", "2345678.head", "3456789.server"}))["host"] == set()
    assert "fakepbs01" in report._expanded(Known(job_ids={"7712345.fakepbs01"}))["host"]


def test_r2_a_value_no_word_holds_still_matches_inside_a_token():
    out = scrub(Known(users={"qzmira"}, accounts={"qzac1"}), "qzmira123; QzmiraLab; qzac1x; qzac1_gpu")
    assert "qzmira" not in out.lower() and "qzac1" not in out, out


# ---- R3. only the kinds' placeholders are protected ------------------------------------------------------------------

def test_r3_an_angle_bracketed_value_is_scrubbed_and_a_kind_placeholder_kept():
    out = scrub(Known(users={"qzmira", "iris"}, hosts={"qz-gpu"}, facilities={"qzlab-dgx"}),
                "user <qzmira> on <qz-gpu>; facility <qzlab-dgx>; <iris>; and a <user> placeholder")
    for bit in ("qzmira", "qz-gpu", "qzlab-dgx", "iris"):
        assert bit not in out, (bit, out)
    assert "and a <user> placeholder" in out and "<<<" not in out, out


# ---- R4. binding keeps the HostName on every path ---------------------------------------------------------------------

def _known_of(fac) -> Known:
    return report.known_values(SimpleNamespace(
        worker_user=None, state=SimpleNamespace(endpoint_id=None), tasks={}, session_facilities={}, failed_details={},
        pending_facility_cache={}, from_cache={}, bound_entry=None, facility=fac, compute_choice={}, shapes={},
        ledger=None))


@pytest.mark.client_view
@pytest.mark.skipif(sys.platform == "win32", reason="the fake OpenSSH client is a sh script")
def test_r4_an_env_user_with_a_recorded_pin_keeps_the_hostname(monkeypatch, tmp_path):
    """The reviewer's repro, inverted: HPC_BRIDGE_SSH_USER is set (binding never calls _ssh_config_user), and a pin is
    recorded (the HostName was read after the target was built)."""
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path / "st"))
    Client(monkeypatch, tmp_path, answers={("gw7", 22)})
    (tmp_path / "ssh-config" / "qzbox").write_text("hostname gw7\nport 22\nuser u\n")
    _record(LoginNodeStore(), "qzbox", "login3.gw7.lab")
    fac = binding._slurm_facility(_profile(), alias="qzbox", user="u")
    assert fac.cli.target.ssh_hostname == "gw7"
    assert "gw7" not in Scrubber(_known_of(fac))("gw7 refused the connection")


@pytest.mark.client_view
@pytest.mark.skipif(sys.platform == "win32", reason="the fake OpenSSH client is a sh script")
async def test_r4_an_env_user_without_a_pin_keeps_the_hostname_and_the_report_spawns_nothing(monkeypatch, tmp_path):
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path / "st"))
    Client(monkeypatch, tmp_path)
    (tmp_path / "ssh-config" / "qzbox").write_text("hostname gw7\nport 22\nuser u\n")
    fac = binding._slurm_facility(_profile(), alias="qzbox", user="u")      # the bind may run the fake `ssh -G`
    assert fac.cli.target.ssh_hostname == "gw7"
    app = AppCtx(facility=fac, profile=Profile())
    app.machine = "qzlab"
    app.bound_entry = fake_entry(id="qzlab", facility_key=report.SESSION_KEY)

    @asynccontextmanager
    async def life(_s):
        yield Core(app)

    srv = FastMCP("endpoint", lifespan=life)
    server._register_tools(srv, reach=False)
    seen: list[str] = []

    def hook(event: str, args: tuple) -> None:
        if watching and event in ("subprocess.Popen", "os.system", "os.posix_spawn", "os.exec", "os.fork"):
            seen.append(event)

    watching = False
    sys.addaudithook(hook)
    async with create_connected_server_and_client_session(srv._mcp_server) as client:
        watching = True
        got = await client.call_tool("report_issue", {"doing": "x", "expected": "y",
                                                       "happened": "gw7 refused; qzbox down"})
        watching = False
    assert seen == [], seen
    assert "gw7" not in got.structuredContent["body"] and "qzbox" not in got.structuredContent["body"]


# ---- P1–P3. encodings, wrapped lines and HTML never hide a value ------------------------------------------------------

K = Known(users={"qzmira", "iris"}, hosts={"fakebox7", "spark-a7.fakelab.org"}, job_ids={"9200417"},
          ids={"0e0e0e0e-1111-4222-8333-444444444444"})


@pytest.mark.parametrize("text,private", [
    ("https://x.example.org/q?cmd=squeue%20-j%209200417", ("9200417",)),          # P1: every %XX
    ("?q=owner%20iris%20jobs", ("iris",)),
    ("file:C:%5CUsers%5Ciris%5Cproj", ("iris",)),
    ("    Output_Path = fakelogin1.fakehpc.example.gov:/home/qz\n\tmira/run/out.log", ("mira",)),   # P2: PBS's wrap
    ("    depend = afterok:92004\n\t17.fakepbs01", ("92004",)),
    ("endpoint 0e0e0e0e-1111-4222-\n8333-444444444444", ("8333-444444444444",)),   # P2: a hyphen at a line's end
    ("owner qz&shy;mira; owner qz<!-- -->mira; owner qz&#8203;mira", ("qz",)),      # P3: entities and comments
    ("search fakelab.org; *.fakelab.org", ("fakelab",)),                             # the known host's own domain
    ("cache.Xy7GkP2mQ9vL4sT8nW1zR6bF3hJ5dC0a", ("Xy7GkP2m",)),                       # the token after a dot again
])
def test_p1_p3_an_encoded_or_wrapped_value_is_scrubbed(text, private):
    out = scrub(K, text)
    assert not [p for p in private if p in out], out


@pytest.mark.parametrize("text", [
    "df: fakenfs 10T 9T 1T 90% /home",                       # a lone `%` is no escape
    "ControlPath ~/.ssh/cm-%r@%h:%p",
    'Traceback (most recent call last):\n  File "x.py", line 3, in run\n    raise KeyError',   # indentation kept
    "the steps:\n- one\n- two",
])
def test_p1_p3_text_with_no_encoding_or_wrap_is_kept(text):
    assert scrub(Known(), text) == clean(text) == text


async def test_p3_mentions_are_defused_after_the_scrub():
    fac = SimpleNamespace(cli=SimpleNamespace(target=remote.SshTarget(host="fakebox7", user="qzmira")))
    app = AppCtx(facility=fac, profile=Profile())
    d = report.draft(app, doing="x", expected="y", happened="cc @fakemaint and qz<!-- -->mira")
    head = d.body.split("\n---\n")[0]
    assert "@<!-- -->fakemaint" in head and "qzmira" not in head, head


# ---- P4. a pending one-time-code login, its resume words and the login node are known ---------------------------------

def test_p4_a_pending_preauth_and_the_login_node_are_known():
    fac = SimpleNamespace(cli=SimpleNamespace(target=remote.SshTarget(host="fakebox7", user="qzmira"),
                                              login_node="fakelogin3.fakelab.org"))
    app = AppCtx(facility=fac, profile=Profile())
    app.pending_preauth["", "qzlab"] = PendingPreauth(remote.SshTarget(host="fakebox8", user="qzbenji"),
                                                      "connect_facility('qzlab2', ssh_host='fakebox9')")
    known = report.known_values(app)
    assert {"fakebox8", "fakebox9", "fakelogin3.fakelab.org"} <= known.hosts and "qzbenji" in known.users
    assert {"qzlab", "qzlab2"} <= known.facilities
    app.pending_preauth.clear()
    app.pending_preauth["", "aurora"] = PendingPreauth(remote.SshTarget(host="aurora.alcf.anl.gov"),
                                                       "connect_facility('aurora')")   # a registry facility: public
    assert "aurora" not in report.known_values(app).facilities


# ---- P5. hpc-bridge's own words are never a secret, nor split -------------------------------------------------------

def test_p5_the_preauth_notice_is_kept_and_a_real_password_scrubbed():
    notice = _needs_preauth_result("qzlab", remote.SshTarget(host="fakebox7", control_dir="/tmp/cm")).notice
    out = scrub(Known(), notice)
    assert "<secret>" not in out and "(a password and/or MFA/Duo)" in out and "password yourself:" in out, out
    assert scrub(Known(), "the user's password is Hunter9pw") == "the user's password is <secret>"


def test_p5_a_facility_called_hpc_never_splits_hpc_bridge():
    known = Known(facilities={"hpc"})
    assert scrub(known, "hpc-bridge 0.1.35; hpc_bridge.server; endpoint hpc-bridge-fakebox7") == (
        "hpc-bridge 0.1.35; hpc_bridge.server; endpoint hpc-bridge-fakebox7")
    assert scrub(known, "connect_facility(hpc) failed; the hpc facility") == (
        "connect_facility(<facility>) failed; the <facility> facility")


# ---- minor ----------------------------------------------------------------------------------------------------------

def test_a_job_script_s_suffix_is_never_taken_for_a_domain():
    assert scrub(Known(users={"qzmira"}), "sbatch qzmira.sbatch; qsub qzmira.pbs") == (
        "sbatch <user>.sbatch; qsub <user>.pbs")
