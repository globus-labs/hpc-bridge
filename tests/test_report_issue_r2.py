"""report_issue, review round 2 (2026-12-15): known values are authoritative, a few linear patterns back them, and the
user reviews the whole draft. Each test here was red on round 1's build (284e51a1) or pins a round-2 decision.

The corpora are the reviewer's (fake values only). A case the patterns alone scrub is in MUST_SCRUB; a case that only a
removed label rule caught, or none, is in BY_KNOWN, scrubbed by the values the session knows (the remote user, the
canary's node, the accounts, the ledger's job ids) — never by guessing.
"""
from __future__ import annotations

import asyncio
import re
import time
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session

from hpc_bridge import issue_report as report
from hpc_bridge import server
from hpc_bridge.binding import SESSION_KEY
from hpc_bridge.catalog.entry import CatalogEntry
from hpc_bridge.context import AppCtx, FailedDetails
from hpc_bridge.core import Core
from hpc_bridge.issue_report import Known, Scrubber, clean
from hpc_bridge.profile import Profile
from tests.fakes import FakeFacility, fake_entry

REPO_ROOT = Path(__file__).resolve().parents[1]


# ---- A. leaks: the patterns alone scrub each one (fake values only) -------------------------------------------------

MUST_SCRUB: list[tuple[str, str, tuple[str, ...]]] = [
    ("scp user@host:path", "scp out.tar qzmira@fakebox:/home/qzmira/run/", ("qzmira", "fakebox")),
    ("rsync host:path", "rsync -av res/ fakebox:/scratch/qzbenji/run7/", ("qzbenji",)),
    ("rsync host:/home", "rsync -av fakebox2:/home/qzbenji/proj ./", ("qzbenji",)),
    ("kerberos realm", "kinit: Client 'qzmira@FAKEREALM' not found in Kerberos database", ("qzmira",)),
    ("kerberos klist", "Default principal: qzmira@FAKE.REALM.ORG", ("qzmira",)),
    ("tilde in url", "see https://www.fakeuni.edu/~qzmira/notes", ("qzmira",)),
    ("tilde after =", "HOME=~qzmira", ("qzmira",)),
    ("file url", "open file:///home/qzmira/run/out.log failed", ("qzmira",)),
    ("windows fwd slash", "File \"C:/Users/qzmira/AppData/Local/hpc-bridge/x.py\", line 3", ("qzmira",)),
    ("windows backslash json", '{"path": "C:\\\\Users\\\\qzmira\\\\x"}', ("qzmira",)),
    ("PATH list", "PATH=/usr/bin:/home/qzmira/.local/bin:/home/qzmira/miniconda3/bin", ("qzmira",)),
    ("PYTHONPATH list", "PYTHONPATH=/opt/x:/projects/fakeproj01/qzmira/lib", ("qzmira", "fakeproj01")),
    ("LD_LIBRARY_PATH", "LD_LIBRARY_PATH=/sw/lib:/work/qzmira/lib", ("qzmira",)),
    ("env USER", "USER=qzmira", ("qzmira",)),
    ("env LOGNAME", "LOGNAME=qzmira", ("qzmira",)),
    ("env MAIL", "MAIL=/var/spool/mail/qzmira", ("qzmira",)),
    ("env SLURM_JOB_USER", "SLURM_JOB_USER=qzmira", ("qzmira",)),
    ("env PBS_O_HOME", "PBS_O_HOME=/home/qzmira", ("qzmira",)),
    ("env PBS_O_LOGNAME", "PBS_O_LOGNAME=qzmira", ("qzmira",)),
    ("env SLURM_SUBMIT_HOST", "SLURM_SUBMIT_HOST=fakelogin3", ("fakelogin3",)),
    ("env HOSTNAME", "HOSTNAME=fakebox7", ("fakebox7",)),
    ("env SLURM_JOB_NODELIST", "SLURM_JOB_NODELIST=fakec[101-104]", ("fakec[101-104]",)),
    ("env SLURM_JOB_ID", "SLURM_JOB_ID=9200417", ("9200417",)),
    ("env PBS_JOBID", "PBS_JOBID=7712345.fakepbs", ("7712345",)),
    ("env SLURM_JOBID", "SLURM_JOBID=9200417", ("9200417",)),
    ("env SLURM_ACCOUNT", "SLURM_ACCOUNT=fakealloc", ("fakealloc",)),
    ("env SBATCH_ACCOUNT", "SBATCH_ACCOUNT=fakealloc", ("fakealloc",)),
    ("env client secret", "GLOBUS_COMPUTE_CLIENT_SECRET=FakeSecretValue0123=", ("FakeSecretValue0123",)),
    ("env SSH_CONNECTION", "SSH_CONNECTION=10.20.30.40 51234 10.20.30.41 22", ("10.20.30.40",)),
    ("env SSH_CLIENT v6", "SSH_CLIENT=2001:db8:abcd::17 51234 22", ("abcd::17",)),
    ("bashrc export", "export SCRATCH=/lustre/fakefs/qzmira", ("qzmira",)),
    ("bashrc alias", "alias sq='squeue --me -o %u'; alias myq='squeue -u qzmira'", ("qzmira",)),
    ("module use", "module use /home/qzmira/modulefiles", ("qzmira",)),
    ("module list", "Loaded: python/3.11 (from /home/qzmira/mods)", ("qzmira",)),
    ("sbatch submitted", "Submitted batch job 9200417", ("9200417",)),
    ("scontrol show job", "JobId=9200417 JobName=hpcb\n   UserId=qzmira(51234) GroupId=fakegrp(5000)", ("qzmira",
                                                                                                         "9200417")),
    ("scontrol nodes", "   NodeList=fakec101 BatchHost=fakec101", ("fakec101",)),
    ("scontrol WorkDir", "   WorkDir=/home/qzmira/run StdOut=/home/qzmira/run/slurm-9200417.out", ("qzmira",
                                                                                                    "9200417")),
    ("squeue --user", "squeue --user=qzmira", ("qzmira",)),
    ("squeue -u list", "squeue -u qzmira,qzbenji", ("qzmira", "qzbenji")),
    ("qstat Job_Owner", "    Job_Owner = qzmira@fakelogin2.fakehpc.org", ("qzmira",)),
    ("qstat euser", "    euser = qzmira", ("qzmira",)),
    ("qstat Account_Name", "    Account_Name = FakeAlloc", ("FakeAlloc",)),
    ("qstat exec_host", "    exec_host = fakex1001c0s0b0n0/0*64", ("fakex1001c0s0b0n0",)),
    ("qstat Output_Path", "    Output_Path = fakelogin2:/home/qzmira/run/hpcb.o7712345", ("qzmira", "7712345")),
    ("qsub reject", "qsub: Unauthorized Request  MSG=user qzmira is not allowed", ("qzmira",)),
    ("pbs job id", "7712345.fakepbs-01 queued", ("7712345",)),
    ("srun prose", "srun: job 9200417 queued and waiting for resources", ("9200417",)),
    ("ssh denied", "qzmira@fakebox.fakelab.org: Permission denied (publickey,keyboard-interactive).", ("qzmira",
                                                                                                      "fakelab")),
    ("ssh host key", "Warning: Permanently added 'fakebox' (ED25519) to the list of known hosts.", ("fakebox",)),
    ("ssh host key ip", "Warning: Permanently added 'fakebox,10.1.2.3' (ED25519) to the list of known hosts.",
     ("fakebox", "10.1.2.3")),
    ("ssh closed by", "Connection closed by 10.1.2.3 port 22", ("10.1.2.3",)),
    ("ssh closed by host", "Connection to fakebox closed by remote host.", ("fakebox",)),
    ("ssh banner", "Authenticated to fakebox ([10.1.2.3]:22) using \"publickey\".", ("fakebox", "10.1.2.3")),
    ("ssh debug1", "debug1: Connecting to fakebox [10.1.2.3] port 22.", ("fakebox",)),
    ("ssh offending key", "Offending ECDSA key in /Users/qzmira/.ssh/known_hosts:12", ("qzmira",)),
    ("ssh controlpath", "ControlPath /Users/qzmira/.ssh/cm-%r@%h:%p", ("qzmira",)),
    ("ssh controlpath expanded", "mux_client_request_session: /tmp/ssh-qzmira@fakebox:22", ("qzmira", "fakebox")),
    ("globus identity", "Globus identity qzmira@fakeuni.edu is not linked", ("qzmira", "fakeuni")),
    ("globus sdk error", "globus_sdk.GlobusAPIError: (403, 'FORBIDDEN', 'Identity qzmira@globusid.org lacks access')",
     ("qzmira",)),
    ("globus username", "{'username': 'qzmira@fakeuni.edu', 'name': 'Mira Fakename'}", ("qzmira", "Fakename")),
    ("globus name", '"name": "Mira Fakename", "email": null', ("Fakename",)),
    ("gce endpoint dir", "Endpoint directory: /home/qzmira/.globus_compute/hpc-bridge-fakebox", ("qzmira",)),
    ("traceback home", 'File "/home/qzmira/.venv/lib/python3.11/site-packages/x.py", line 9, in <module>', ("qzmira",)),
    ("traceback /tmp", 'File "/tmp/qzmira-hpcb/run.py", line 1', ("qzmira",)),
    ("PermissionError", "PermissionError: [Errno 13] Permission denied: '/home/qzmira'", ("qzmira",)),
    ("FileNotFound", "FileNotFoundError: [Errno 2] No such file or directory: '/data/qzmira/inputs'", ("qzmira",)),
    ("path /srv", "/srv/fake/qzmira/bin", ("qzmira",)),
    ("path /N/u", "/N/u/qzmira/Quartz/run", ("qzmira",)),
    ("path /hpc/home", "/hpc/home/qzmira/run", ("qzmira",)),
    ("path /nobackup", "/nobackup/qzmira/run", ("qzmira",)),
    ("path /scratch1", "/scratch1/qzmira", ("qzmira",)),
    ("path /lustre1", "/lustre1/qzmira/x", ("qzmira",)),
    ("path /ihome", "/ihome/fakegrp/qzmira/x", ("qzmira",)),
    ("path /cluster/home", "/cluster/home/qzmira/x", ("qzmira",)),
    ("path /dev/shm", "/dev/shm/qzmira/x", ("qzmira",)),
    ("path /run/user", "/run/user/51234/x", ("51234",)),
    ("path slurmd spool", "/var/spool/slurmd/job9200417/slurm_script: line 4", ("9200417",)),
    ("json escaped path", '{"cwd": "\\/home\\/qzmira\\/run"}', ("qzmira",)),
    ("url encoded path", "GET /api?dir=%2Fhome%2Fqzmira%2Frun", ("qzmira",)),
    ("url encoded email", "login_hint=qzmira%40fakeuni.edu", ("qzmira",)),
    ("url encoded tilde", "%7Eqzmira", ("qzmira",)),
    ("url user", "git clone https://qzmira@fakegit.fakeuni.edu/x.git", ("qzmira",)),
    ("url user:pw", "https://qzmira:Hunter9pw@fakegit.fakeuni.edu/x.git", ("qzmira", "Hunter9pw")),
    ("url user:pw encoded @", "https://qzmira%40fakeuni.edu:Hunter9pw@host.fakeuni.edu/", ("qzmira", "Hunter9pw")),
    ("proxy env", "https_proxy=http://qzmira:Hunter9pw@proxy.fakeuni.edu:3128", ("qzmira", "Hunter9pw")),
    ("fqdn ccTLD one dot", "ssh: connect to fakehpc.de port 22", ("fakehpc",)),
    ("ipv6 in brackets", "[2001:db8::1]:22", ("2001:db8::1",)),
    ("ipv6 zone", "fe80::1ff:fe23:4567:890a%eth0", ("fe80::1ff",)),
    ("ipv6 uppercase", "2001:DB8:0:0:8:800:200C:417A", ("200C:417A",)),
    ("ipv4 port", "10.1.2.3:8080", ("10.1.2.3",)),
    ("hostname -f", "$ hostname -f\nfakebox.fakelab.cluster", ("fakebox",)),
    ("aws key, spaced", "aws_secret_access_key = FakeAws0123456789abcdefGHIJ", ("FakeAws0123456789",)),
    ("Password: short", "Password: Hunter9", ("Hunter9",)),
    ("password yaml", "password: hunter2", ("hunter2",)),
    ("passphrase prompt", "Enter passphrase for key '/Users/qzmira/.ssh/id_ed25519': ", ("qzmira",)),
    ("client id+secret", "client_id=0e0e0e0e-1111-4222-8333-444444444444 client_secret=FakeSec", ("FakeSec",)),
    ("token in url", "https://x-access-token:ghs_FakeFakeFakeFakeFakeFake12@github.com/o/r", ("ghs_Fake",)),
    ("private key, no end", "-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC1rZXktdjEAAAAA\n",
     ("b3BlbnNzaC1rZXktdjEAAAAA",)),
    ("duo passcode prose", "Duo passcode 482913 rejected", ("482913",)),
    # more.py
    ("first.last user", "ls: cannot access '/home/fakegrp/mira.fakename': No such file", ("mira.fakename",)),
    ("first.last under /Users", "cd /Users/mira.fakename/src", ("mira.fakename",)),
    ("user in file name", "tail /scratch/fakeproj/qzmira/qzmira-endpoint.log", ("qzmira",)),
    ("curl -u", "curl -u qzmira:Hunter9pw https://api.fakeuni.edu/x", ("qzmira", "Hunter9pw")),
    ("curl --user", "curl --user qzmira:Hunter9pw https://api.fakeuni.edu/x", ("qzmira", "Hunter9pw")),
    ("password prose", "the user's password is Hunter9pw and it was rejected", ("Hunter9pw",)),
    ("passphrase prose", "passphrase Hunter9pw rejected", ("Hunter9pw",)),
    ("token prose", "token FakeTok9 expired", ("FakeTok9",)),
    ("ssh -i key path", "ssh -i /Users/qzmira/.ssh/id_fakelab fakelab", ("qzmira",)),
    ("su -", "su - qzmira", ("qzmira",)),
    ("sudo -u", "sudo -u qzmira id", ("qzmira",)),
    ("id output", "uid=51234(qzmira) gid=5000(fakegrp) groups=5000(fakegrp)", ("qzmira",)),
    ("getent passwd", "qzmira:x:51234:5000:Mira Fakename:/home/qzmira:/bin/bash", ("qzmira", "Fakename")),
    ("qsub -A", "qsub -A FakeAlloc -q debug job.sh", ("FakeAlloc",)),
    ("qsub -P", "qsub -P fk12 job.sh", ("fk12",)),
    ("srun --account=", "srun --account=fakealloc hostname", ("fakealloc",)),
    ("ssh -J", "ssh -J qzmira@fakebastion.fakelab.org fakebox", ("qzmira", "fakebastion")),
    ("ProxyJump", "ProxyJump qzmira@fakebastion", ("qzmira",)),
    ("globus whoami", "$ globus whoami\nqzmira@globusid.org", ("qzmira",)),
    ("globus whoami linked", "For more information, run globus whoami --linked-identities\nqzmira@fakeuni.edu",
     ("qzmira",)),
]


@pytest.mark.parametrize("label,text,private", MUST_SCRUB, ids=[c[0] for c in MUST_SCRUB])
def test_the_patterns_alone_scrub_the_round_2_corpus(label, text, private):
    out = Scrubber(Known())(clean(text))
    left = [p for p in private if p in out]
    assert not left, (left, out)


# ---- the cases no rule should guess at: the session's KNOWN values scrub them ----------------------------------------
# (a scheduler row, a short host name, a user name in prose: the remote user, the canary's node, the accounts and the
# ledger's job ids are what the session knows; with them, each line is clean)

BY_KNOWN_VALUES = Known(users={"qzmira"}, accounts={"fakealloc", "fakeproj01", "FakeAlloc"}, job_ids={"9200417"},
                        hosts={"fakec101", "fakebox7", "fakebox"})
BY_KNOWN: list[tuple[str, str, tuple[str, ...]]] = [
    ("sacct row", "9200417      hpcb-blk    cpu   fakealloc          4  COMPLETED      0:0", ("9200417", "fakealloc")),
    ("sacct parsable", "9200417|hpcb|cpu|fakealloc|qzmira|COMPLETED", ("9200417", "fakealloc", "qzmira")),
    ("squeue -o", "9200417 cpu hpcb qzmira R 0:05 1 fakec101", ("9200417", "qzmira", "fakec101")),
    ("slurm user prose", "error: Job submit/allocate failed: User's group not permitted to use this partition "
                         "(qzmira)", ("qzmira",)),
    ("sshare", "fakealloc        qzmira          1    0.000100", ("fakealloc", "qzmira")),
    ("sinfo node", "cpu*  up  2-00:00:00  1  idle fakec101", ("fakec101",)),
    ("traceback /opt, user inside", 'File "/opt/envs/qzmira/lib/python3.11/site.py", line 9', ("qzmira",)),
    ("split user", "squeue -u \\\n  qzmira", ("qzmira",)),
    ("split path", "/home/\nqzmira/run", ("qzmira",)),
    ("short host", "fakebox7 refused the connection", ("fakebox7",)),
    ("hostname bare", "$ hostname\nfakebox", ("fakebox",)),
    ("uname -a", "Linux fakebox7 5.14.0 #1 SMP x86_64 GNU/Linux", ("fakebox7",)),
    ("user in socket name", "/var/run/hpcb/qzmira.sock", ("qzmira",)),
    ("IdentityFile", "IdentityFile ~/.ssh/id_qzmira", ("qzmira",)),
    ("project listing", "Project      Allocation  Used\nfakeproj01   10000       12", ("fakeproj01",)),
    ("sbank", "Allocation  Suballocation  Project  Jobs  Charged\n  12345   6789   FakeAlloc   2   0.5", ("FakeAlloc",)),
]


@pytest.mark.parametrize("label,text,private", BY_KNOWN, ids=[c[0] for c in BY_KNOWN])
def test_what_no_rule_guesses_the_known_values_scrub(label, text, private):
    out = Scrubber(BY_KNOWN_VALUES)(clean(text))
    left = [p for p in private if p in out]
    assert not left, (left, out)


# ---- the known values: any case, glued to punctuation, split by an invisible character, a host's first label --------

@pytest.mark.parametrize("text", [
    "title: QZMira's queue is empty",                                  # another case
    "(qzmira), qzmira's, qzmira_run, qzmira-dev, qzmira:",             # glued to punctuation
    "endpoint hpc-bridge-qzmira-dev never started for qzmira",
    "qz\u2060mira lost the job; qz\u00admira; qz\u200dmira",           # split by an invisible character
    "qzm's jobs vanished",                                             # a three-letter name
])
def test_a_known_value_is_replaced_wherever_it_stands(text):
    out = Scrubber(Known(users={"qzmira", "qzm"}))(clean(text))
    assert "qzm" not in out.lower().replace("<user>", ""), out


def test_a_known_host_s_first_label_is_known_too():
    out = Scrubber(Known(hosts={"spark-a7.fakelab.org"}))("spark-a7 is unreachable; ssh spark-a7.fakelab.org refused")
    assert "spark-a7" not in out and "fakelab" not in out, out


def test_a_short_or_common_known_value_is_not_replaced_everywhere():
    out = Scrubber(Known(users={"ed", "root"}, job_ids={"2026"}))("the job ed it; root cause; on 2026-12-15")
    assert out == "the job ed it; root cause; on 2026-12-15", out


# ---- B/D. over-reach and over-scrub: lines a report needs, kept as they are ------------------------------------------

MUST_KEEP: list[tuple[str, str]] = [
    # keep.py
    ("logger.info", '  File "x.py", line 3, in run\n    logger.info("block warm")'),
    ("log.info", "log.info(msg) raised"),
    ("path.name", "p.name and self.name were empty"),
    ("threading.local", "threading.local() holds the session"),
    ("np.int", "np.int was removed in numpy 1.24"),
    ("ctx.app", "ctx.app is None"),
    ("tarball", "pip downloaded globus_compute_sdk-2.31.0.tar.gz"),
    ("README.en.md", "see docs/README.en.md"),
    ("model.best.pt", "torch.load('model.best.pt')"),
    ("run.slurm.sh", "sbatch run.slurm.sh"),
    ("settings.local.py", "edit settings.local.py"),
    ("config.local", "config.local"),
    ("pydantic field", "1 validation error for IssueDraft\nphase\n  Input should be 'drafted' or 'refused'"),
    ("python version", "Python 3.12.1 (arm64)"),
    ("slurm version", "slurm 23.02.7"),
    ("gce version", "globus-compute-endpoint==2.31.0"),
    ("walltime", "--time=00:05:00 --nodes=1"),
    ("hpc-bridge wording", "phase needs_confirmation: confirm_spend=True with account"),
    ("state words", "the compute block is draining; status says cold_start"),
    ("tool call", "connect_facility('anvil') then ensure_endpoint_up(shape='compute')"),
    ("partition names", "partitions: debug, wholenode, gpu, wide, shared"),
    ("node counts", "4 nodes x 128 cores, 256 GB each"),
    ("exit status", "exit status 137 (OOM killed)"),
    ("traceback header", "Traceback (most recent call last):"),
    ("system path", 'File "/usr/lib/python3.11/asyncio/base_events.py", line 654'),
    ("sbatch flags", "sbatch --partition=debug --nodes=1 --time=00:05:00"),
    ("arm64", "on an arm64 Mac"),
    ("openssh version", "OpenSSH_9.6p1, LibreSSL 3.3.6"),
    ("cuda", "CUDA 12.4, driver 550.54.15"),
    ("utc time", "2026-12-15T10:42:17Z"),
    ("globus urls", "https://auth.globus.org and https://compute.api.globus.org/v2/endpoints"),
    ("pypi", "https://pypi.org/project/hpc-bridge/"),
    ("module", "module load python/3.11 cuda/12.4"),
    ("parsl", "parsl.dataflow.dflow.DataFlowKernel"),
    ("status json", '{"phase": "drafted", "log_excerpt": false}'),
    ("setup.py, main.rs", "see setup.py and main.rs"),
    # learn.py: what label-learning over-reached on
    ("submitted as separate", "the step was submitted as separate jobs"),
    ("separate blocks", "three separate blocks; the separate queue"),
    ("ran as written", "the command ran as written"),
    ("written to disk", "the file was written to disk"),
    ("executed as configured", "it executed as configured"),
    ("account configured", "the account configured in the profile"),
    ("runs as daemon", "the manager runs as daemon"),
    ("daemon restarted", "daemon restarted"),
    ("ran on arm64", "the worker ran on arm64"),
    ("environment line", "- hpc-bridge 0.1.35, Python 3.12.1, Darwin 25.0 (arm64)"),
    ("job on a100", "the job on a100 stalled"),
    ("gres a100", "--gres=gpu:a100:1 then nvidia-smi saw an a100"),
    ("project Globus", "this hits project Globus users"),
    ("gce and auth", "globus-compute-endpoint 2.31 and auth.globus.org"),
    ("account needs_confirmation", "the account needs_confirmation came back"),
    ("phase twice", "phase needs_confirmation, then needs_confirmation again"),
    ("allocation cold_start", "allocation cold_start was reported"),
    ("run_shell cold_start", "run_shell said cold_start"),
    ("is on main2", "the fix is on main2"),
    ("branch main2", "branch main2 has it"),
    ("logged in as expected", "globus logged in as expected"),
    ("logged in as someone", "Globus logged in as someone"),
    ("user= in code", "Profile(user='connect_facility')"),
    ("call again", "call connect_facility again"),
    ("token expired", "the Globus token expired"),
    ("dev null", "cmd > /dev/null 2>&1"),
]


@pytest.mark.parametrize("label,text", MUST_KEEP, ids=[k[0] for k in MUST_KEEP])
def test_a_line_a_report_needs_is_kept(label, text):
    assert Scrubber(Known())(clean(text)) == text


# ---- 3. every pattern is linear -------------------------------------------------------------------------------------

N = 100_000
SHAPES = {
    "prose": ("the block went warm and the job ran fine. " * 3000)[:N],
    "a.a.": ("a." * N)[:N], "a-a-": ("a-" * N)[:N], "a_a_": ("a_" * N)[:N], "underscores": "_" * N,
    "ps ps": ("ps " * N)[:N], "top top": ("top " * N)[:N], "ssh ssh": ("ssh " * N)[:N], "sbatch": ("sbatch " * N)[:N],
    "whoami": ("whoami " * N)[:N], "mysql": ("mysql " * N)[:N], "is on a111.": "is on a" + "1" * (N - 9) + ".",
    "KEYKEY": ("KEY" * N)[:N], "tokentoken": ("token" * N)[:N], "x://": ("x://" * N)[:N], "a:a:": ("a:" * N)[:N],
    "1.1.": ("1." * N)[:N], "nid list": ("nid001234," * N)[:N], "a@a.": "a@" + ("a." * N)[: N - 3],
    "long word": "a" * N, "a1a1": "a1" * (N // 2), "<host>, and": "ran on a1" + (", b1" * N)[: N - 9],
    "account account": ("account " * N)[:N], "job job": ("job " * N)[:N], "qstat -a": "qstat" + (" -a" * N)[: N - 5],
    "a-a-a. on": "is on a" + ("a-" * N)[: N - 9] + ".", "/a/a": ("/a" * N)[:N], "a=a=": ("a=" * N)[:N],
    "user user": ("user " * N)[:N], "password password": ("password " * N)[:N], "1:1:": ("1:" * N)[:N],
    "fake log": ("Traceback (most recent call last):\n  File \"/home/qzmira/.venv/lib/x.py\", line 8, in f\n"
                 "squeue -u qzmira -o '%i %u'\n9200417 debug hpcb qzmira RUNNING 0:05 1 fakec101\n" * 2000)[:N],
}


@pytest.fixture(scope="module")
def warm():
    report.never()                     # the tool names and the models' words, read once
    Scrubber(Known(users={"qzmira"}))("warm up")


@pytest.mark.parametrize("name", sorted(SHAPES))
def test_100kb_of_each_adversarial_shape_scrubs_in_under_a_second(warm, name):
    scrub = Scrubber(Known(users={"qzmira", "fakeuzr"}, hosts={"fakec101"}, accounts={"fakealloc"},
                           job_ids={"9200417"}))
    t0 = time.process_time()   # CPU time: what the scrub costs, whatever else the machine runs meanwhile
    scrub(SHAPES[name])
    assert time.process_time() - t0 < 1.0, name


def test_a_field_is_read_to_4000_characters_at_whitespace_before_the_scrub():
    secret = "FakeRefresh" + "0123456789" * 4
    text = "word " * 799 + f"refresh_token={secret} " + "tail " * 10_000
    bounded = report._bound(text)
    assert len(bounded) <= report.INPUT_MAX + 2 and "FakeRefresh" not in bounded and bounded.endswith(" …")
    assert report._bound("x" * 10_000) == " …"   # one word past the bound: dropped whole, never a fragment
    t0 = time.perf_counter()
    d = report.draft(None, doing="x", expected="y", happened="output: " + ("1." * 50_000))
    assert d.phase == "drafted" and time.perf_counter() - t0 < 1.0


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


def _app(machine: str = "anvil", *, user: str | None = "fakeremote2", host: str = "login07.fakehpc.example.edu",
         alias: str | None = "fakehpc", registry: bool = True) -> AppCtx:
    fac = FakeFacility()
    fac.cli = SimpleNamespace(target=SimpleNamespace(user=user, host=host, ssh_alias=alias, host_key_alias=None,
                                                     ssh_hostname=None))
    app = AppCtx(facility=fac, profile=Profile())
    app.machine = machine
    if registry:
        app.bound_entry = fake_entry(id=machine, facility_key="purdue")
    return app


def _mcp(app) -> FastMCP:
    @asynccontextmanager
    async def life(_s):
        yield Core(app)

    srv = FastMCP("endpoint", lifespan=life)
    server._register_tools(srv, reach=False)
    return srv


async def _report(app, **args) -> dict:
    async with create_connected_server_and_client_session(_mcp(app)._mcp_server) as client:
        got = await client.call_tool("report_issue", {"doing": "x", "expected": "y", "happened": "z", **args})
    assert not got.isError, got.content
    return got.structuredContent


def _text(sc: dict) -> str:
    return sc["title"] + "\n" + sc["body"]


# ---- 1. the remote user and the HostName connect resolved (round 3: never `ssh -G` from the tool) --------------------

async def test_the_hostname_connect_resolved_is_a_known_host(fake_machine):
    app = _app(user="qzmira", host="fakelab", alias=None)
    app.facility.cli.target.ssh_hostname = "spark-a7.fakelab.org"   # what binding kept from its own `ssh -G`
    sc = await _report(app, title="endpoint for qzmira never starts", happened=(
        "PATH=/usr/bin:/home/qzmira/.local/bin\nscp: fakelab:/scratch/qzmira/run/out.log: No such file\n"
        "SLURM_JOB_USER=qzmira; spark-a7 refused the connection"))
    for bit in ("qzmira", "spark-a7", "fakelab"):
        assert bit not in _text(sc), (bit, _text(sc))


def test_the_ledger_s_accounts_and_job_ids_are_known(fake_machine, tmp_path):
    from hpc_bridge.ledger import Ledger

    led = Ledger.open(tmp_path / "led")   # a real ledger: the report reads its columns (RV3 F2)
    led._con.execute("insert into envelope (id, created_at, account, accounts, cap, deadline, state) "
                     "values ('e1', 1, 'fakealloc9', '[\"fakealloc8\"]', 1, 2, 'open')")
    led._con.execute("insert into job (id, envelope_id, created_at, source, native_id, account, worst_case, state) "
                     "values ('j1', 'e1', 1, 'submit', '9300001', 'fakealloc7', 1, 'queued')")
    led._con.execute("insert into block (endpoint_id, request, confirmed_at, job) values ('ep', 'r1', 1, '9300002')")
    app = _app()
    app.ledger = led
    known = report.known_values(app, report.Setting(facility="anvil", public=True))
    assert {"fakealloc9", "fakealloc8", "fakealloc7"} <= known.accounts and {"9300001", "9300002"} <= known.job_ids


# ---- 4. A1: a failed self-registered facility is never published, nor its host spared --------------------------------

async def test_a_failed_self_registered_facility_and_its_host_are_scrubbed(fake_machine):
    app = _app(machine="fakelab-dgx", host="dgx-head.fakelab.org", alias=None, registry=False)
    app.bound_entry = CatalogEntry.model_construct(id="fakelab-dgx", facility_key=SESSION_KEY,
                                                   ssh_host="dgx-head.fakelab.org")
    app.failed_details["fakelab-dgx"] = FailedDetails(ssh_host="dgx-head.fakelab.org", error="denied")
    assert not server._report_setting(app).public and server._report_setting(app).public_hosts == ()
    sc = await _report(app, facility="fakelab-dgx", happened=(
        "connect_facility('fakelab-dgx') failed: ssh dgx-head.fakelab.org: Permission denied"))
    for bit in ("fakelab-dgx", "dgx-head"):
        assert bit not in _text(sc), (bit, _text(sc))
    assert "- Facility: \\<facility> (" in sc["body"]   # escaped, so GitHub shows it (RV3 F5)


def test_public_is_decided_by_provenance():
    app = _app(machine="anvil")
    assert server._report_setting(app).public                       # a registry entry
    app.bound_entry = CatalogEntry.model_construct(id="anvil", ssh_host="anvil.example.edu")   # no provenance
    assert not server._report_setting(app).public
    assert report.SESSION_KEY == SESSION_KEY


# ---- 5. counts: only what is visible --------------------------------------------------------------------------------

async def test_the_footer_counts_only_what_stays_visible_after_the_cuts(fake_machine):
    sc = await _report(_app(), happened="word " * 390 + " ".join(f"job 93000{i:02d}" for i in range(40)),
                       title="lost jobs")
    body = sc["body"].split("\n---\n")[0]
    visible = {k: (body + sc["title"]).count(f"<{k}>") for k in report.KINDS if f"<{k}>" in body + sc["title"]}
    footer = sc["body"].rsplit("\n---\n", 1)[1]
    said = {k: int(n) for n, k in re.findall(r"(\d+) × `<([a-z-]+)>`", footer)}
    assert said == visible == sc["scrubbed"] and 0 < said["job-id"] < 40, (said, visible, sc["scrubbed"])
    assert sc["summary"].startswith(f"issue draft ready — not posted · {sum(said.values())} items scrubbed")


# ---- 6. the title: the first meaningful line ------------------------------------------------------------------------

async def test_the_title_skips_fences_quotes_and_headings(fake_machine):
    sc = await _report(_app(), happened="```\n\n> ## stop_endpoint said draining forever\nmore")
    assert sc["title"] == "stop_endpoint said draining forever", sc["title"]


# ---- 7. every @mention GitHub would read ----------------------------------------------------------------------------

async def test_an_at_mention_after_any_non_word_character_is_defused(fake_machine):
    sc = await _report(_app(), happened="cc (@fakemaint), x/@fake-team, [@fakeone] and \"@faketwo\"")
    assert not re.search(r"(?<!\w)@fake", sc["body"].split("\n---\n")[0]), sc["body"]


# ---- 8. the body on stdin: a quoted here-document --------------------------------------------------------------------

async def test_with_no_body_file_the_commands_read_a_quoted_here_document(fake_machine, tmp_path, monkeypatch):
    import tempfile

    tree = tmp_path / "fakeproject"
    (tree / ".git").mkdir(parents=True)
    (tree / ".tmp").mkdir()
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tree / "state"))
    monkeypatch.setenv("TMPDIR", str(tree / ".tmp"))
    monkeypatch.setattr(tempfile, "tempdir", None)
    sc = await _report(_app(), happened="the body has `backticks` and $HOME")
    assert sc["body_file"] is None and sc["create_command"].endswith("--body-file - <<'HPCB_BODY'"), sc
    assert "QUOTED here-document" in sc["notice"] and "a line `HPCB_BODY`" in sc["notice"], sc["notice"]
    skill = (REPO_ROOT / "skills" / "driving-hpc" / "SKILL.md").read_text()
    vault = (REPO_ROOT / "docs" / "hpc-bridge-vault" / "Modules" / "issue_report.md").read_text()
    for text in (skill, vault):
        assert "--body-file - <<'HPCB_BODY'" in text


def test_the_here_document_s_word_is_never_a_line_of_the_body():
    assert report._heredoc_word("a\nHPCB_BODY\nb") == "HPCB_BODY_"


# ---- 9. the guidance: own words, no raw output, no one else's names, the user reviews ---------------------------------

async def test_the_guidance_says_own_words_no_raw_output_and_the_user_reviews():
    tools = {t.name: t for t in await _mcp(SimpleNamespace()).list_tools()}
    doc = " ".join((tools["report_issue"].description or "").split())
    skill = " ".join((REPO_ROOT / "skills" / "driving-hpc" / "SKILL.md").read_text().split())
    for text in (doc, skill):
        assert "own words and hpc-bridge's terms" in text, text[-600:]
        assert "Never paste raw command or scheduler output" in text and "other people's names" in text
    assert "the user reviews the whole draft before anything is searched or posted" in doc


# ---- 3. the draft runs off the event loop ----------------------------------------------------------------------------

async def test_the_draft_runs_in_a_thread(fake_machine, monkeypatch):
    ran = []
    real = asyncio.to_thread

    async def recording(fn, *a, **kw):
        ran.append(getattr(fn, "func", fn))
        return await real(fn, *a, **kw)

    monkeypatch.setattr(server.asyncio, "to_thread", recording)
    sc = await _report(_app())
    assert sc["phase"] == "drafted" and report.draft in ran, ran
