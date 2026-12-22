"""report_issue, review round 3 (2026-12-15): the tool runs no command (it reads the HostName connect already
resolved), the forms a known value takes elsewhere are scrubbed too, and a few over-scrubs are gone. Each test was red
on round 2's build (ec904048). Fake values only; the fake `ssh` is a wrapper script in a temp directory.
"""
from __future__ import annotations

import gc
import os
import sys
import time
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session

from hpc_bridge import binding, server
from hpc_bridge import issue_report as report
from hpc_bridge.context import AppCtx
from hpc_bridge.core import Core
from hpc_bridge.facility import remote
from hpc_bridge.issue_report import Known, Scrubber, clean
from hpc_bridge.profile import Profile
from tests.fakes import FakeFacility, fake_entry
from tests.test_login_pin_nat import _profile

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture()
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


@pytest.fixture()
def fake_ssh(tmp_path, monkeypatch):
    """A FAKE `ssh` first on PATH (a wrapper script, never a link to a real one): it logs each call and answers as
    `ssh -G` would for an alias whose user is qzmira and HostName fakebox7.fakelab.org."""
    fakebin = tmp_path / "fakebin"
    fakebin.mkdir()
    (fakebin / "ssh").write_text('#!/bin/sh\necho "$@" >> "$FAKESSH_LOG"\n'
                                 'printf "user qzmira\\nhostname fakebox7.fakelab.org\\nport 22\\n"\n')
    (fakebin / "ssh").chmod(0o755)
    assert not (fakebin / "ssh").is_symlink()
    monkeypatch.setenv("PATH", f"{fakebin}:{os.environ.get('PATH', '')}")
    log = tmp_path / "ssh.log"
    monkeypatch.setenv("FAKESSH_LOG", str(log))
    return log


def _mcp(app) -> FastMCP:
    @asynccontextmanager
    async def life(_s):
        yield Core(app)

    srv = FastMCP("endpoint", lifespan=life)
    server._register_tools(srv, reach=False)
    return srv


# ---- 1. the tool runs no command: it reads what binding resolved ------------------------------------------------------

SPAWNS: list[str] | None = None


def _audit(event: str, args: tuple) -> None:
    if SPAWNS is not None and event in ("subprocess.Popen", "os.system", "os.posix_spawn", "os.exec", "os.fork"):
        SPAWNS.append(f"{event} {str(args[1] if len(args) > 1 else args)[:60]}")


sys.addaudithook(_audit)


@pytest.mark.client_view   # conftest leaves remote._ssh_config alone: an `ssh -G` would run (the fake)
async def test_a_session_behind_a_dotless_alias_spawns_nothing(fake_machine, fake_ssh):
    """The realistic session: the user named (binding always names it), a host behind a dotless ssh-config alias, a
    self-registered facility. Before round 3 the tool ran `ssh -G -- <alias>` here."""
    global SPAWNS
    fac = FakeFacility()
    fac.cli = SimpleNamespace(target=remote.SshTarget(host="fakebox7", user="qzmira"))
    app = AppCtx(facility=fac, profile=Profile())
    app.machine = "qzlab"
    app.bound_entry = fake_entry(id="qzlab", facility_key=report.SESSION_KEY)
    async with create_connected_server_and_client_session(_mcp(app)._mcp_server) as client:
        SPAWNS = []
        try:
            got = await client.call_tool("report_issue", {"doing": "x", "expected": "y",
                                                           "happened": "fakebox7.fakelab.org refused"})
            seen = list(SPAWNS)
        finally:
            SPAWNS = None
    assert got.structuredContent["phase"] == "drafted"
    assert seen == [] and not fake_ssh.exists(), (seen, fake_ssh.read_text() if fake_ssh.exists() else "")
    assert "fakebox7" not in got.structuredContent["body"]


@pytest.mark.client_view
def test_binding_keeps_the_hostname_its_own_ssh_g_resolved(fake_ssh, monkeypatch, tmp_path):
    """`_facility_from_entry` reads the user with `ssh -G` (`_ssh_config_user`); the HostName of the same answer is kept
    on the target (`SshTarget.ssh_hostname`), so no one runs ssh again to know it."""
    monkeypatch.setattr(remote, "_SSH_SEEN", {})
    assert binding._ssh_config_user("fakebox7") == "qzmira"           # the fake ssh -G, at bind time
    assert remote.ssh_config_seen("fakebox7")["hostname"] == "fakebox7.fakelab.org"
    calls = fake_ssh.read_text().count("\n")
    fac = binding._slurm_facility(_profile(), alias="fakebox7", user="qzmira")
    assert fac.cli.target.ssh_hostname == "fakebox7.fakelab.org"
    assert fake_ssh.read_text().count("\n") == calls                    # read from the answer kept, never again
    known = report.known_values(SimpleNamespace(
        worker_user=None, state=SimpleNamespace(endpoint_id=None), tasks={}, session_facilities={}, failed_details={},
        pending_facility_cache={}, from_cache={}, bound_entry=None, facility=fac, compute_choice={}, shapes={},
        ledger=None))
    assert "fakebox7.fakelab.org" in known.hosts


def test_a_host_written_with_brackets_and_a_port_is_its_name():
    hosts = report._expanded(Known(hosts={"[spark-a7.fakelab.internal]:2222", "fakebox7:22"}))["host"]
    assert {"spark-a7.fakelab.internal", "spark-a7", "fakebox7"} <= hosts and not any("[" in h for h in hosts), hosts


def test_no_claim_says_the_tool_may_run_ssh():
    src = (REPO_ROOT / "src" / "hpc_bridge" / "issue_report.py").read_text()
    assert "_ssh_config" not in src and "ssh -G" not in src.split('"""', 2)[1]   # the module docstring
    assert "runs no command" in src.split('"""', 2)[1]
    vault = (REPO_ROOT / "docs" / "hpc-bridge-vault" / "Modules" / "issue_report.md").read_text()
    assert "it may run `ssh -G`" not in vault


# ---- 2. the forms a known value takes elsewhere ---------------------------------------------------------------------

K = Known(users={"qzmira", "iris", "will", "root"}, homes={"/Users/qzmira"}, accounts={"fakealloc"},
          hosts={"fakec101", "spark-a7.fakelab.org", "localhost", "host"},
          job_ids={"9200417", "7712345.fakepbs01.hsn.cm.fakehpc.example.gov"},
          ids={"0e0e0e0e-1111-4222-8333-444444444444"}, facilities={"qzlab-dgx"})


@pytest.mark.parametrize("label,text,private", [
    # A. a known host's (or user's) trailing domain
    ("host then domain", "fakec101.fakelab.org refused; ping fakec101.ib.fakelab.org", ("fakec101", "fakelab")),
    ("user then domain", "qzmira.fakelab.org is a host", ("qzmira", "fakelab")),
    # B. glued to letters or digits
    ("user glued", "files owned by qzmira123; env qzmiraenv; QzmiraLab; 2qzmira", ("qzmira", "Qzmira")),
    ("account glued", "sbatch -J fakealloc2025 job.sh", ("fakealloc",)),
    ("job id glued", "hpcb.o9200417; job9200417; j9200417; 9200417_3; 9200417+0", ("9200417",)),
    # C. a PBS id's number and its server
    ("pbs number and server", "block 7712345 gone; hpcb.o7712345; 7712345[2].fakepbs01; server = fakepbs01",
     ("7712345", "fakepbs01")),
    # D. a UUID without dashes, or with underscores
    ("dashless uuid", "https://app.globus.org/compute/0e0e0e0e111142228333444444444444 and "
                      "ep_0e0e0e0e_1111_4222_8333_444444444444", ("0e0e0e0e",)),
    # F. a person's login
    ("iris", "connected as iris; iris's endpoint never started", ("iris",)),
    # underscore spellings of a hyphenated name
    ("underscores", "spark_a7 refused; qzlab_dgx is down", ("spark_a7", "qzlab_dgx")),
])
def test_each_form_of_a_known_value_is_scrubbed(label, text, private):
    out = Scrubber(K)(clean(text))
    left = [p for p in private if p in out]
    assert not left, (left, out)


def test_a_placeholder_word_as_a_value_never_grows_placeholders():
    """E: a known value `host` (or `path`) must not turn `<host>` into `<<host>>`."""
    out = Scrubber(Known(users={"path", "user"}, hosts={"host"}, accounts={"account"}))(
        "/home/qzmira/x on fakec101.fakelab.org: host path user account")
    assert "<<" not in out and ">>" not in out, out


def test_a_role_login_is_never_replaced_and_a_word_login_only_at_a_label():
    """F, as round 4 settled it: a role or container login (`root`, `node`, `agent`) is never a known value; a login
    that is a word (`will`) is replaced only where a label puts it; a person's login (`iris`) everywhere."""
    out = Scrubber(Known(users={"root", "node", "will", "iris"}))(
        "root cause: will's job; ssh -l will fakebox; squeue -u will; connected as will; iris's job; node down")
    assert out == ("root cause: will's job; ssh -l <user> fakebox; squeue -u <user>; connected as <user>; "
                   "<user>'s job; node down"), out


def test_the_home_literal_has_a_boundary():
    """G: `/Users/qzmira2` is not the home `/Users/qzmira`."""
    out = Scrubber(Known(homes={"/Users/qzmira"}))("/Users/qzmira2/x and /users/QZMIRA/y")
    assert "<home>2" not in out and out.endswith("<home>/y") and "qzmira" not in out.lower(), out


@pytest.mark.parametrize("text", ["ping -c1 10.20.30.40", "ssh -4 10.20.30.40", "nc -zv 10.20.30.40 22",
                                  "--ip 10.20.30.40", "pkg-a 10.20.30.40"])
def test_an_address_after_a_flag_or_in_a_private_range_is_scrubbed(text):
    """H: the version exemption (`globus-compute-endpoint 2.31.0.1`) never covers a flag, nor a private address."""
    assert "10.20.30.40" not in Scrubber(Known())(clean(text))


def test_a_version_after_a_package_name_stays():
    assert Scrubber(Known())("globus-compute-endpoint 2.31.0.1") == "globus-compute-endpoint 2.31.0.1"


def test_variation_selectors_never_split_a_value():
    """I: U+FE00–FE0F and U+E0100–E01EF are stripped like any invisible character."""
    out = Scrubber(Known(users={"qzmira"}))(clean("qz️mira and qzm\U000e0100ira"))
    assert "qz" not in out, out


# ---- 3. over-scrubbing ----------------------------------------------------------------------------------------------

def test_a_mixed_case_path_segment_is_a_path_never_a_credential():
    text = 'File "/Users/qzmira/.cache/uv/archive-v0/AbCdEfGhIjKlMnOpQrStUv/lib/python3.12/site.py", line 3'
    out = Scrubber(Known())(text)
    assert "<secret>" not in out and "<path>" in out and "qzmira" not in out, out


def test_the_machine_itself_is_never_a_known_value():
    out = Scrubber(Known(hosts={"localhost", "127.0.0.1", "::1"}))("curl http://localhost:8000 and 127.0.0.1")
    assert "localhost" in out and "<host>" not in out, out


# ---- 4. smaller items -----------------------------------------------------------------------------------------------

def test_the_skill_names_the_here_document_s_word_as_create_command_gives_it():
    skill = " ".join((REPO_ROOT / "skills" / "driving-hpc" / "SKILL.md").read_text().split())
    assert "the word `create_command` names" in skill


def _best_cpu_s(fn, bound: float, tries: int = 3):
    """The CPU seconds `fn()` takes, and its result: the best of up to `tries` runs, the cyclic collector off while each
    runs. On loaded CI runners the 4,000-character scrub below measured 0.53–0.55 s against its 0.5 s bound
    (2026-12-16) where a quiet machine takes under 0.1 s: CPU time still grows on a busy machine (shared cores and
    caches), and a collection of the whole xdist worker's heap, which other tests filled, can land inside the timing.
    That noise only adds time, and only now and then; a regression adds it to every run, so the best of three still
    fails it."""
    best, out = float("inf"), None
    for _ in range(tries):
        was_enabled = gc.isenabled()
        gc.disable()
        try:
            t0 = time.process_time()
            out = fn()
            best = min(best, time.process_time() - t0)
        finally:
            if was_enabled:
                gc.enable()
        if best < bound:
            break
    return best, out


def test_a_ledger_of_20000_job_ids_costs_little():
    """Digit job ids are a set look-up: 20,000 of them cost what one does. Accounts stay one pattern, whose cost grows
    with their number: 2,000 of them on a field as the draft reads it (4,000 characters) stay small."""
    text = ("  File \"/home/qzmira/x.py\", line 1\nKeyError: 9001234 on fakealloc17\n" * 1200)[:100_000]
    jobs = {str(9_000_000 + i) for i in range(20_000)}
    cost, out = _best_cpu_s(lambda: Scrubber(Known(users={"qzmira"}, job_ids=jobs,
                                                   accounts={f"fakealloc{i}" for i in range(200)}))(text), 1.0)
    assert cost < 1.0, cost
    assert "9001234" not in out and "fakealloc17" not in out
    cost, out = _best_cpu_s(lambda: Scrubber(Known(job_ids=jobs, accounts={f"fakealloc{i}" for i in range(2_000)}))(
        text[:report.INPUT_MAX]), 0.5)
    assert cost < 0.5 and "fakealloc17" not in out, cost

