"""report_issue, review round 1 (2026-12-15): the draft goes to a PUBLIC issue, so what the scrubber misses is
published. Each test here was red on the first build (12b81748) and is green on the fix.

The corpus is the reviewer's (fake values only): every private part of each line must be gone, and each line a report
needs must come through unchanged.
"""
from __future__ import annotations

import re
import tempfile
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session

from hpc_bridge import issue_report as report
from hpc_bridge import server
from hpc_bridge.context import AppCtx
from hpc_bridge.issue_report import Known, RecentCall, Scrubber
from hpc_bridge.profile import Profile
from tests.fakes import FakeFacility, fake_entry


@pytest.fixture(autouse=True)
def no_ssh_g(monkeypatch):
    """`ssh -G` reads the developer's real ssh config: never in a test. The aliases it would have been asked about."""
    asked: list[str] = []

    def fake(alias: str) -> tuple[str, str]:
        asked.append(alias)
        return "", ""

    monkeypatch.setattr(report, "_ssh_names", fake)
    return asked

# ---- the corpus: (label, text, the private parts that must be gone) — pattern rules alone, nothing known -------------

CORPUS: list[tuple[str, str, tuple[str, ...]]] = [
    # usernames
    ("ssh -l", "ssh -l fakeuzr login.fakehpc.example.edu true", ("fakeuzr", "fakehpc")),
    ("ssh config User", "Host fakealias\n  HostName login.fakehpc.example.edu\n  User fakeuzr", ("fakeuzr",)),
    ("prose user", "Permission denied for user fakeuzr on the login node", ("fakeuzr",)),
    ("netrc", "machine fakehost login fakeuzr password Hunter2pw", ("fakeuzr", "Hunter2pw")),
    # paths under a storage root
    ("pscratch", "wrote /pscratch/sd/f/fakeuzr/run1/out.log", ("fakeuzr",)),
    ("tacc scratch", "TACC /scratch/01234/fakeuzr/run", ("fakeuzr",)),
    ("tacc work", "TACC /work/01234/fakeuzr/stampede3", ("fakeuzr",)),
    ("tacc work2", "TACC /work2/01234/fakeuzr/stampede3", ("fakeuzr",)),
    ("expanse scratch", "/expanse/lustre/scratch/fakeuzr/temp_project", ("fakeuzr",)),
    ("expanse projects", "/expanse/lustre/projects/fak123/fakeuzr", ("fak123", "fakeuzr")),
    ("midway scratch", "/scratch/midway3/fakeuzr/x", ("fakeuzr",)),
    ("anvil projects", "/anvil/projects/x-fak250001/data", ("fak250001",)),
    ("anvil scratch", "/anvil/scratch/x-fakeuzr/run", ("fakeuzr",)),
    ("delta work", "/work/hdd/bfak/fakeuzr/run", ("bfak", "fakeuzr")),
    ("delta projects", "/projects/bfak/fakeuzr/run", ("bfak", "fakeuzr")),
    ("lus projects", "/lus/eagle/projects/FakeProj/fakeuzr/run", ("FakeProj", "fakeuzr")),
    ("eagle", "data under /eagle/FakeProj/run1", ("FakeProj",)),
    ("flare", "data under /flare/FakeProj/run1", ("FakeProj",)),
    ("grand", "data under /grand/FakeProj/run1", ("FakeProj",)),
    ("nersc cfs", "/global/cfs/cdirs/fakeproj/fakeuzr", ("fakeproj", "fakeuzr")),
    ("mac tmp", "/private/var/folders/ab/xyz123/T/fakeuzr-tmp", ("fakeuzr",)),
    ("home group user", "/home/fakegroup/fakeuzr/x", ("fakeuzr",)),
    ("storage home", "/storage/home/hcoda1/1/fakeuzr/x", ("fakeuzr",)),
    ("gpfs home", "/gpfs/home/fakeuzr/x", ("fakeuzr",)),
    ("ccs home", "/ccs/home/fakeuzr/x", ("fakeuzr",)),
    ("mnt home", "/mnt/home/fakeuzr/x", ("fakeuzr",)),
    ("nfs home", "/nfs/home/fakeuzr/x", ("fakeuzr",)),
    ("orion", "/lustre/orion/fak123/scratch/fakeuzr", ("fak123", "fakeuzr")),
    ("home end of sentence", "it wrote /home/fakegroup/fakeuzr.", ("fakeuzr",)),
    # account codes
    ("delta account", "charged bfak-delta-gpu for 0.1 GPU-h", ("bfak-delta-gpu",)),
    ("access lowercase", "sbank shows fak250001 with 7600 SU", ("fak250001",)),
    ("mybalance row", "Allocation  Type  SU Limit\nx-fak250001  CPU  7600.0", ("fak250001",)),
    ("SLURM_JOB_ACCOUNT", "SLURM_JOB_ACCOUNT=fakeproj", ("fakeproj",)),
    ("PBS_ACCOUNT", "PBS_ACCOUNT=FakeProj", ("FakeProj",)),
    ("scontrol Account=", "JobId=9100001 Account=fakeproj QOS=normal", ("fakeproj", "9100001")),
    ("sbatch --account space", "sbatch --account fakeproj job.sh", ("fakeproj",)),
    ("-A attached", "sbatch -Afakeproj job.sh", ("fakeproj",)),
    ("#PBS -A", "#PBS -A FakeProj", ("FakeProj",)),
    # scheduler job ids
    ("salloc granted", "salloc: Granted job allocation 9100001", ("9100001",)),
    ("salloc pending", "salloc: Pending job allocation 9100001", ("9100001",)),
    ("srun step", "srun: error: nid001234: task 0: Exited with exit code 1 (step 9100001.0)", ("9100001", "nid001234")),
    ("array task", "array task 9100001_4 failed", ("9100001",)),
    ("bare array", "see 9100001_4 in the log", ("9100001",)),
    ("pbs array", "9100001[].polaris-pbs-01.hsn.cm.polaris.alcf.anl.gov", ("9100001", "pbs-01")),
    ("slurm-N.out", "see slurm-9100001.out", ("9100001",)),
    ("stepd", "slurmstepd: error: *** JOB 9100001 ON nid001234 CANCELLED AT 2026-12-15T10:00:00 ***",
     ("9100001", "nid001234")),
    ("JOBID=", "JOBID=9100001", ("9100001",)),
    ("json job_id", '{"job_id": 9100001}', ("9100001",)),
    ("pbs Job Id", "Job Id: 4567890.fakepbs01", ("4567890",)),
    ("sstat", "sstat -j 9100001.batch", ("9100001",)),
    ("qdel short", "qdel 4567890", ("4567890",)),
    # emails
    ("email upper", "FAKE.PERSON@EXAMPLE.ORG refused", ("FAKE.PERSON",)),
    ("email subdomain", "fakeuzr@mail.fakeuni.edu", ("fakeuzr", "fakeuni")),
    # hosts
    ("resolve hostname", "Could not resolve hostname fakelabbox: nodename nor servname", ("fakelabbox",)),
    ("connect to host", "ssh: connect to host fakelab-head port 22: Connection refused", ("fakelab-head",)),
    ("host .info", "pinned to login.fakehpc.info", ("fakehpc",)),
    ("host .mil", "login.fakehpc.mil refused", ("fakehpc",)),
    ("host .ac.za", "login.fakehpc.ac.za refused", ("fakehpc",)),
    ("host .be", "login.fakehpc.be refused", ("fakehpc",)),
    ("host .example", "login.fakehpc.example refused", ("fakehpc",)),
    ("nodelist", "NodeList=gpu[001-004],cpu[010-012]", ("001-004", "010-012")),
    # IPs
    ("ipv6 digits only", "bound to 2001:4860:4860:0:0:0:0:8888", ("4860:4860",)),
    ("ipv6 bracket", "connect to [fd00::17]:22", ("fd00::17",)),
    ("ipv4 cidr", "allow 10.11.12.0/24", ("10.11.12.0",)),
    ("ipv4 mapped", "::ffff:10.11.12.13", ("10.11.12.13",)),
    # UUIDs
    ("uuid no dashes", "endpoint 0e0e0e0e11114222833344444444abcd online", ("0e0e0e0e1111",)),
    ("uuid in url", "https://app.globus.org/console/compute/endpoints/0e0e0e0e-1111-4222-8333-444444444444",
     ("0e0e0e0e-1111",)),
    # credentials
    ("--password", "tool --password Hunter2pw --user fakeuzr", ("Hunter2pw", "fakeuzr")),
    ("sshpass -p", "sshpass -p 'Hunter2pw' ssh fakeuzr@login04", ("Hunter2pw", "fakeuzr")),
    ("mysql -p", "mysql -u root -pHunter2pw db", ("Hunter2pw",)),
    ("short password", "password=abc12", ("abc12",)),
    ("passcode", "Duo passcode=123456", ("123456",)),
    ("url ?code=", "https://auth.globus.org/v2/web/auth-code?code=FakeCode01234567890abcdefABCD&state=_default",
     ("FakeCode01234567890abcdefABCD",)),
    ("url ?sig=", "https://fake.blob.core.windows.net/c/b?sv=2020-08-04&sig=FaKe%2Bsig%2Fvalue0123%3D",
     ("FaKe%2Bsig",)),
    ("url ?key=", "https://fake.example.com/api?key=FakeKey01234", ("FakeKey01234",)),
    ("url ?sessionid=", "https://fake.example.com/x?sessionid=FakeSess0123", ("FakeSess0123",)),
    ("Cookie", "Cookie: session=FakeCookie0123", ("FakeCookie0123",)),
    ("base64 with slash", "blob Zm9vYmFyYmF6cXV4cXV1eHF1dXhxdXV4cXV1eA/Zm9vYmFyYmF6cXV4cXV1eHF1dXhxdXV4cXV1eA==",
     ("Zm9vYmFyYmF6cXV4",)),
    ("base64 with plus", "blob Zm9vYmFy+YmF6cXV4cXV1eHF1dXhxdXV4c+XV1eA1234567==", ("YmF6cXV4cXV1eHF1",)),
    ("aws secret bare", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYFAKEKEY99", ("K7MDENG",)),
    ("glpat", "glpat-FakeFakeFake0123456", ("glpat-FakeFakeFake0123456",)),
    ("refresh token", "AgFakeRefreshToken0123456789abcdefFAKEfakeFAKEfake0123456789", ("AgFakeRefreshToken",)),
    ("pgp key", "-----BEGIN PGP PRIVATE KEY BLOCK-----\nlQOYBFakeFakeFake\n-----END PGP PRIVATE KEY BLOCK-----",
     ("lQOYBFakeFakeFake",)),
    ("putty", "PuTTY-User-Key-File-3: ssh-ed25519\nPrivate-Lines: 1\nAAAAIFakeFake/FakeFake+FakeFake0123",
     ("AAAAIFakeFake",)),
    ("authorization urlencoded", "authorization=Bearer%20FakeTok0123", ("FakeTok0123",)),
    ("json client_secret", '{"client_secret": "FakeSecretVal01"}', ("FakeSecretVal01",)),
    ("env DB_PASS", "export DB_PASS=Hunter2pw", ("Hunter2pw",)),
    ("totp secret", "otpauth://totp/Fake:fakeuzr?secret=JBSWY3DPEHPK3PXP&issuer=Fake", ("JBSWY3DPEHPK3PXP",)),
    ("hex 31", "opaque 3f9c2b7a1d4e8f60a5b3c2d1e0f9a8b in reply", ("3f9c2b7a1d4e8f60a5b3c2d1e0f9a8b",)),
    ("quoted token", "the token was 'FakeTok0123456789'", ("FakeTok0123456789",)),
    ("api key header", "X-Api-Key: FakeApi0123", ("FakeApi0123",)),
    ("der key", "id_rsa contents: MIIEpAIBAAKCAQEAfake+fake/fake", ("MIIEpAIBAAKCAQEAfake",)),
]

# Lines a report needs as they are: the scrubber must leave each one unchanged.
KEEP: list[tuple[str, str]] = [
    ("walltime", "walltime 01:00:00, 2 nodes"),
    ("version 4-part", "globus-compute-endpoint 2.31.0.1"),
    ("wsl kernel", "Linux 5.15.153.1-microsoft-standard-WSL2 (x86_64)"),
    ("MANIFEST.in", "edit MANIFEST.in and requirements.in"),
    ("pip @", "pip install hpc-bridge@git+https://github.com/globus-labs/hpc-bridge"),
    ("project prose", "this project hpc-bridge-v2 is great"),
    ("PBS version", "PBS 2024.1.0 rejected the select"),
    ("gpu word", "CUDA saw gpu0 and gpu1"),
    ("12345 rows", "12345 rows were read"),
    ("python modules", "hpc_bridge.issue_report and anyio.to_thread"),
    ("python attributes", "os.path.join, self.id and README.md"),
    ("account prose", "the account is required (account_required)"),
    ("jobs 100", "submit 4 jobs 100 times"),
    ("short sha", "commit 12b81748 on main"),
    ("ssh fingerprint", "ED25519 key fingerprint is SHA256:AbCdEf0123456789AbCdEf0123456789AbCdEf01234."),
    ("time", "at 10:42:17 the block went warm"),
    ("polaris public", "polaris.alcf.anl.gov is the facility"),
    ("anvil public", "anvil.rcac.purdue.edu login"),
    ("docs host", "see https://errors.pydantic.dev/2.11/v/missing"),
    ("node-1", "partition node-1 is fine"),
    ("cn1", "found cn1 config"),
    ("exit code", "Exited with exit code 1 (step 0)"),
    ("traceback", 'File "/opt/venv/lib/python3.12/site-packages/globus_sdk/client.py", line 123'),
    ("sha256 digest", "sha256:3f9c2b7a1d4e8f60a5b3c2d1e0f9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d3e2f1"),
    ("parsl module", "parsl.executors.high_throughput.interchange"),
    ("our ids", "job-0123456789ab and env-40a8c5598f97, poll_task compute-3"),
    ("a date", "hpc-bridge 0.1.35 on 2026-12-15"),
]


@pytest.mark.parametrize("label,text,private", CORPUS, ids=[c[0] for c in CORPUS])
def test_the_corpus_leaves_nothing_private(label, text, private):
    out = Scrubber(Known())(text)
    left = [p for p in private if p in out]
    assert not left, (left, out)


# Cases a label rule caught in round 1, until round 2 removed those rules (they over-reached: "runs as expected",
# "ran on arm64", "project Globus"). The values are the session's own, so they are KNOWN values now (the remote user,
# the canary's node, the account, the block's job id, the SSH host): each line is scrubbed by the known values alone.
BY_KNOWN_VALUES = Known(users={"fakeuzr"}, accounts={"FakeProj", "fakeproj"}, job_ids={"9100001"},
                        hosts={"a240", "g004", "gpub001", "c303-005", "midway3-0123", "ac001", "frontier00042",
                               "login.fakehpc.pl"})
BY_KNOWN: list[tuple[str, str, tuple[str, ...]]] = [
    ("squeue table", "  JOBID PARTITION NAME USER ST\n 9100001 debug hpcb fakeuzr R", ("fakeuzr", "9100001")),
    ("pbs qstat row", "4567890.polaris-pbs-01  hpcb  fakeuzr  00:00:00 R debug", ("fakeuzr", "4567890", "pbs-01")),
    ("whoami", "$ whoami\nfakeuzr", ("fakeuzr",)),
    ("runs as", "the worker runs as fakeuzr on the node", ("fakeuzr",)),
    ("login complete as", "Globus login complete as fakeuzr", ("fakeuzr",)),
    ("chown", "chown: changing ownership of '/tmp/x': fakeuzr:fakegrp", ("fakeuzr",)),
    ("ls -l", "-rw------- 1 fakeuzr fakegrp 1024 Dec 15 10:00 key", ("fakeuzr",)),
    ("sacctmgr", "sacctmgr: User fakeuzr Account fakeproj", ("fakeuzr", "fakeproj")),
    ("project prose", "qsub: Error: You are not a member of project FakeProj", ("FakeProj",)),
    ("ran on, and", "ran on a240 and g004", ("a240", "g004")),
    ("ran on gpub001", "ran on gpub001", ("gpub001",)),
    ("ran on c303-005", "ran on c303-005", ("c303-005",)),
    ("ran on midway3-0123", "ran on midway3-0123", ("midway3-0123",)),
    ("ran on ac001", "ran on ac001", ("ac001",)),
    ("ran on frontier00042", "ran on frontier00042", ("frontier00042",)),
    ("host .pl", "login.fakehpc.pl refused", ("fakehpc",)),
]


@pytest.mark.parametrize("label,text,private", BY_KNOWN, ids=[c[0] for c in BY_KNOWN])
def test_the_cases_round_2_left_to_the_known_values_are_scrubbed_by_them(label, text, private):
    out = Scrubber(BY_KNOWN_VALUES)(text)
    left = [p for p in private if p in out]
    assert not left, (left, out)


@pytest.mark.parametrize("label,text", KEEP, ids=[k[0] for k in KEEP])
def test_the_corpus_keeps_what_a_report_needs(label, text):
    assert Scrubber(Known())(text) == text


# ---- the fake world -------------------------------------------------------------------------------------------------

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


def _app(machine: str = "anvil") -> AppCtx:
    fac = FakeFacility()
    fac.cli = SimpleNamespace(target=SimpleNamespace(user="fakeremote2", host="login07.fakehpc.example.edu",
                                                     ssh_alias="fakehpc", host_key_alias=None))
    app = AppCtx(facility=fac, profile=Profile())
    app.machine = machine
    app.bound_entry = fake_entry(id=machine, facility_key="purdue")   # a registry entry: its id is public
    return app


def _mcp(app) -> FastMCP:
    @asynccontextmanager
    async def life(_s):
        yield app

    srv = FastMCP("endpoint", lifespan=life)
    server._register_tools(srv, reach=False)
    return srv


async def _report(app, **args) -> dict:
    async with create_connected_server_and_client_session(_mcp(app)._mcp_server) as client:
        got = await client.call_tool("report_issue", {"doing": "x", "expected": "y", "happened": "z", **args})
    assert not got.isError, got.content
    return got.structuredContent


# ---- 1. a private value is scrubbed everywhere ------------------------------------------------------------------------
# Round 1 learned values from labels (`qstat -u fakeuzr`); round 2 removed learning: the values are the session's own,
# KNOWN (the remote user, the canary's node, the account), and replaced wherever they stand, in any case.

async def test_a_value_a_pattern_caught_once_is_scrubbed_everywhere(fake_machine):
    app = _app()
    app.facility.cli.target.user = "fakeuzr"
    app.compute_choice["account"] = "FakeProj"
    rt = server._shape_runtime(app, "compute")
    rt.last_canary = SimpleNamespace(worker_host="a240", worker_job=None, worker_user="fakeuzr")
    sc = await _report(app, doing="run_shell(command='qstat -u fakeuzr; ls /eagle/FakeProj/fakeuzr')",
                       happened="the worker ran as fakeuzr on a240; later fakeuzr's job on a240 stalled",
                       expected="fakeuzr's queue listing", title="a240 stalled for fakeuzr")
    for text in (sc["body"], sc["title"]):
        assert "fakeuzr" not in text and "a240" not in text and "FakeProj" not in text, text


# ---- 2. a call's bad arguments never reach the record ----------------------------------------------------------------

async def test_bad_arguments_in_a_validation_error_never_reach_the_record_or_the_excerpt(fake_machine):
    app = _app()
    async with create_connected_server_and_client_session(_mcp(app)._mcp_server) as client:
        assert (await client.call_tool("complete_preauth", {"code": 482913})).isError
        assert (await client.call_tool("run_shell", {"command": ["sshpass", "-p", "FakePw0rd99", "ssh", "x"]})).isError
        assert (await client.call_tool("login_shell", {"command": {"cmd": "mysql -pFakePw0rd88"}})).isError
        sc = (await client.call_tool("report_issue", {"doing": "x", "expected": "y", "happened": "z",
                                                       "include_log_excerpt": True})).structuredContent
    kept = " ".join(f"{c.tool} {c.summary} {c.notice}" for c in app.recent_calls)
    for secret in ("482913", "FakePw0rd99", "FakePw0rd88", "input_value"):
        assert secret not in kept and secret not in sc["body"], secret
    assert [c.summary for c in app.recent_calls] == [
        "complete_preauth raised ToolError", "run_shell raised ToolError", "login_shell raised ToolError"]


# ---- 3. every field is scrubbed before it is cut ---------------------------------------------------------------------

_TOKEN = "Q" + "w3rTy" * 8   # 41 characters: a bare token, caught only whole


@pytest.mark.parametrize("field,limit", [("facility", 80), ("title", report.TITLE_MAX), ("doing", report.FIELD_MAX),
                                          ("expected", report.FIELD_MAX), ("happened", report.FIELD_MAX)])
async def test_no_field_is_cut_before_it_is_scrubbed(fake_machine, field, limit):
    """A token that straddles the field's cut: cut first, its head is too short for the rule; scrubbed first, it is
    gone whole. Every placement around the cut is tried."""
    for pad in range(limit - 30, limit + 1, 3):
        sc = await _report(_app(), **{field: "anvil " + "x" * pad + " " + _TOKEN + " tail"})
        for text in (sc["body"], sc["title"]):
            assert "Qw3rTyw3" not in text, (field, pad, text[-200:])


# ---- 5. no body file inside a git work tree, ever --------------------------------------------------------------------

async def test_with_every_candidate_dir_inside_a_work_tree_no_file_is_written(fake_machine, tmp_path, monkeypatch):
    tree = tmp_path / "fakeproject"
    (tree / ".git").mkdir(parents=True)
    (tree / ".tmp").mkdir()
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tree / "state"))
    monkeypatch.setenv("TMPDIR", str(tree / ".tmp"))
    monkeypatch.setattr(tempfile, "tempdir", None)   # re-read TMPDIR
    sc = await _report(_app())
    assert sc["phase"] == "drafted" and sc["body_file"] is None and sc["body"], sc
    assert [p for p in tree.rglob("*") if p.is_file()] == [], list(tree.rglob("*"))
    assert sc["create_command"].endswith("--body-file - <<'HPCB_BODY'"), sc["create_command"]
    assert "No body file was written" in sc["notice"] and "git work tree" in sc["notice"], sc["notice"]


# ---- 6. a facility the user named themselves is never published by name ----------------------------------------------

async def test_a_self_registered_facility_name_is_written_as_a_placeholder(fake_machine):
    app = _app(machine="fakelab-dgx")
    app.bound_entry = None
    app.session_facilities["fakelab-dgx"] = SimpleNamespace(id="fakelab-dgx")
    sc = await _report(app, happened="connect_facility(fakelab-dgx) failed: ssh fakelab-dgx refused")
    assert "fakelab-dgx" not in sc["body"] and "fakelab-dgx" not in sc["title"], sc["body"]
    assert "- Facility: <facility> (" in sc["body"], sc["body"]


async def test_a_registry_facility_keeps_its_public_name(fake_machine):
    sc = await _report(_app(machine="anvil"), happened="connect_facility(anvil) answered twice")
    assert "- Facility: anvil (" in sc["body"] and "connect_facility(anvil)" in sc["body"], sc["body"]


# ---- 7. one count ----------------------------------------------------------------------------------------------------

def test_the_footer_the_answer_and_the_headline_count_the_same(fake_machine):
    d = report.draft(None, doing="scancel 9100001 then qdel 4567890.fakepbs01", expected="gone",
                     happened="scancel 9100001 left job 9100002 RUNNING", title="stop left a job")
    footer = d.body.rsplit("\n---\n", 1)[1]
    said = dict((k, int(n)) for n, k in re.findall(r"(\d+) × `<([a-z-]+)>`", footer))
    assert said == d.scrubbed and said["job-id"] == 4, (said, d.scrubbed)


# ---- 8. a tool name is recorded only when it is ours -----------------------------------------------------------------

async def test_an_unknown_tool_name_is_never_recorded_as_typed(fake_machine):
    app = _app()
    async with create_connected_server_and_client_session(_mcp(app)._mcp_server) as client:
        assert (await client.call_tool("x` password Hunter2pw", {})).isError
    assert [(c.tool, c.summary) for c in app.recent_calls] == [("<unknown tool>", "<unknown tool> raised ToolError")]


# ---- 9. no control characters --------------------------------------------------------------------------------------

async def test_control_characters_never_reach_the_title_or_the_body(fake_machine):
    sc = await _report(_app(), title="red \x1b[31mtitle\x07 \u202eevil", happened="z \x1b]0;x\x07 \x00\x7f tail")
    for text in (sc["title"], sc["body"]):
        assert not re.search(r"[\x00-\x08\x0b-\x1f\x7f\u202a-\u202e\u2066-\u2069]", text), repr(text)


# ---- 10. no @mention notifies anyone ---------------------------------------------------------------------------------

async def test_an_at_mention_in_the_agent_s_words_never_notifies_anyone(fake_machine):
    sc = await _report(_app(), happened="cc @fakemaintainer and @fake-team", title="ping @fakemaintainer")
    assert not re.search(r"(?<![\w`])@fake", sc["body"].split("\n---\n")[0]), sc["body"]
    assert "@fakemaintainer" not in sc["title"], sc["title"]


# ---- 11. the duplicate search sends only hpc-bridge's own words ------------------------------------------------------

async def test_the_search_terms_are_only_hpc_bridge_s_own_words(fake_machine):
    sc = await _report(_app(), title="fakeprivate words about stop_endpoint", doing="stop_endpoint()",
                       happened="stop_endpoint answered draining forever, fakesecretproject")
    terms = sc["search_command"].split('"')[1].split()
    assert terms and set(terms) <= set(server._TOOL_TITLES) | report.vocabulary(), terms
    assert "stop_endpoint" in terms and "draining" in terms, terms
    notice = sc["notice"]
    assert notice.index("Show the user the whole draft") < notice.index("search_command"), notice


# ---- 12. never more than it should ----------------------------------------------------------------------------------

def test_a_short_or_common_known_value_is_not_replaced_everywhere():
    out = Scrubber(Known(users={"ed", "root"}))("the job ed it; root cause: an ed25519 key")
    assert out == "the job ed it; root cause: an ed25519 key", out


def test_a_four_digit_job_id_never_eats_a_year():
    out = Scrubber(Known(job_ids={"2026"}))("hpc-bridge 0.1.35 on 2026-12-15")
    assert out == "hpc-bridge 0.1.35 on 2026-12-15", out


async def test_the_recent_calls_say_the_order_they_finished_in(fake_machine):
    app = _app()
    app.recent_calls.append(RecentCall(tool="status", summary="ledger: 0 records"))
    sc = await _report(app)
    assert "oldest first" not in sc["body"].lower() and "in the order they finished" in sc["body"].lower(), sc["body"]
