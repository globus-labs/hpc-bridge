"""Stewards on facility endpoints (vault `Planned/Stewards.md` step 5 and its addendum; `Modules/stewards.md`): a
facility's multi-user endpoint, where hpc-bridge has no login shape, for the session's block and for campaign pools.

What is pinned (the user's decisions of 2026-12-14):
- the facility form of the worker_init snippet: the templates' rules, a waiter that starts the steward only once the
  install landed (exec'd: a direct child of the batch shell), `--cred-wait-s`; under bash;
- through MEPFacility.dispatch_uec for the real templates' shapes — Anvil (strict schema, worker_init allowed, its own
  env_setup), Delta (its own env_setup), Polaris/Crux (no worker_init of ours; the template appends its PATH line) —
  the steward ADDS a line and changes nothing else; a template that would drop its own init, or a strict schema that
  takes none, gets `not_rendered`;
- the key per SESSION AND TERMS: one session's successive blocks the same key (no new user endpoint), concurrent
  sessions different keys, a restarted server the same key and wire hash with the flag on then off and off then on;
- one mailbox serves a session's successive blocks: `end()` goes to the newest steward heard to start only, and the
  mailbox is never closed while an open block record still uses it;
- the token and the install by ONE confirmed task on the block (counterpart.lay_down): never in a config, an argument
  of a command, an answer or a log;
- the facility stop: drain first, then `end()`; "cancel it yourself" goes ONLY for the block an `end()` was accepted
  for; `draining` stays final, never `down`; no drain or no steward: the answer of today;
- a placed steward is a facility pool's stop (`MepPool.end`): an abort is no longer refused, and never `down` on what stewards say;
- flag off: configs and wire hashes byte-identical, nothing written, nothing sent.

Nothing reaches a network, Globus or a real scheduler: the exchange is tests/swarm_world.py's FakeExchange, the
facility endpoint the REAL MEPFacility with its published templates (tests/mep_fixtures/live-2026-12-05).
"""
from __future__ import annotations

import asyncio
import concurrent.futures
import dataclasses
import hashlib
import json
import os
import shlex
import shutil
import signal
import stat
import subprocess
import time
import uuid

import pytest

from hpc_bridge import (
    backends,
    counterpart,
    earlier,
    ledger_session,
    live_work,
    login,
    mep_pool,
    node_install,
    stewards,
    stopping,
    warmth,
    work_queue,
)
from hpc_bridge.config import _parse_hhmmss
from hpc_bridge.context import LeftBlock
from hpc_bridge.facility.mep import MEPFacility
from hpc_bridge.ledger import Ledger
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx, _ensure_endpoint_up, _stop_endpoint
from tests.support import node_home
from tests.support.runners import _DoneFuture, _FakeRunner, _PendingFuture, _Res
from tests.swarm_world import FakeClock, FakeExchange
from tests.test_facility_cores import (
    ACCOUNT,
    ANVIL_SCHEMA,
    ANVIL_TEMPLATE,
    DELTA_SCHEMA,
    DELTA_TEMPLATE,
    LIVE,
    _seed,
    _session,
)
from tests.test_spend_terms import _ok
from tests.test_stewards_blocks import MAILBOX, TOKEN, _Steward, snippet_problems

BASH = shutil.which("bash")
POLARIS_TEMPLATE = (LIVE / "alcf-polaris.yaml.j2").read_text()
POLARIS_SCHEMA = json.loads((LIVE / "alcf-polaris.schema.json").read_text())
REAL = [("anvil", ANVIL_TEMPLATE, ANVIL_SCHEMA, True), ("delta", DELTA_TEMPLATE, DELTA_SCHEMA, True),
        ("polaris", POLARIS_TEMPLATE, POLARIS_SCHEMA, False)]
LABEL = stewards.facility_label(MAILBOX)
PROXY = "http://proxy.example.invalid:3128"   # a facility's own way to the exchange
YOURSELF = "`qdel 41`"   # the user's own cancel of the block's job: Polaris is PBS


@pytest.fixture
def hub():
    return FakeExchange(FakeClock())


@pytest.fixture
def no_login(monkeypatch):
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: None)


# ---- the facility snippet --------------------------------------------------------------------------------------------

def test_the_facility_snippet_passes_the_templates_rules_and_waits_for_its_own_blocks_lay_down():
    s = stewards.snippet(MAILBOX, LABEL, 300, proxy=None)
    assert snippet_problems(s) == [] and "\n" not in s and s.endswith(" & :")
    for part in (f"--mailbox {MAILBOX}", f"--record {LABEL}", "--walltime-s 300", "--cred-wait-s 300",
                 "--dir $__hpcb_sd", "--role steward", "__hpcb_nh=$HOME/.hpc-bridge/counterpart;",
                 "__hpcb_sd=$__hpcb_nh/jobs/$SLURM_JOB_ID$PBS_JOBID;", "while [ ! -e $__hpcb_sd/laid ]",
                 "exec $__hpcb_nh/node-python $__hpcb_nh/counterpart.py "):
        assert part in s                                # it waits for ITS OWN block's lay-down
    assert "--payload" not in s and "--t0" not in s     # a block has no payload of its own
    assert "rm -f $__hpcb_sd/laid" not in s             # a requeued run keeps its earlier run's (review round 3)
    for never in ("token", "credential", "Bearer", "proxy", "export "):
        assert never not in s                           # ids and paths only: never a value
    pool = stewards.snippet(MAILBOX, "camp-0123456789ab", 300, proxy=None)   # a pool block: no task of its own
    assert "while [ ! -e $__hpcb_nh/laid ] || [ ! -x $__hpcb_nh/node-python ]; do" in pool
    assert "rm -f" not in pool.split("__hpcb_s()")[0].split("steward.up;")[1] and snippet_problems(pool) == []
    assert f"blk-{uuid.UUID(MAILBOX).hex[:12]}" == LABEL
    if BASH is not None:
        for own in ("export PATH=$HOME/x:$PATH", ""):
            text = f"{s}; {own}" if own else s
            assert subprocess.run([BASH, "-n", "-c", text], capture_output=True).returncode == 0, text


def test_a_facility_with_a_proxy_says_it_to_its_steward_alone_and_one_with_none_keeps_its_config():
    """Machines that share a home share its counterpart.json, and the last install's proxy is there (Crux and Sophia,
    live 2026-12-25): a Polaris campaign's steward read what a later Sophia setup left, and went silent."""
    for record in (LABEL, "camp-0123456789ab"):
        plain, s = (stewards.snippet(MAILBOX, record, 300, proxy=p) for p in (None, PROXY))
        assert s.count(PROXY) == 1 and snippet_problems(s) == []
        assert s == plain.replace("exec ", f"exec env HPCB_COUNTERPART_PROXY={PROXY} ") != plain
    for odd in ("proxy.example.invalid:3128", "http://x:1; rm -rf ~", "http://u:p@x:1", "http://x:1/$(id)"):
        with pytest.raises(ValueError):
            stewards.snippet(MAILBOX, LABEL, 300, proxy=odd)


# The line as hpc-bridge 0.2.0 sent it: its parameters, and its sha256. A facility routes a block by its whole
# configuration, this line in it, so another byte here is another user endpoint: a server upgraded while a block runs
# would no longer find that block (earlier.wire_hash), and would start a second billed one beside it.
_SENT_BY_0_2_0 = [
    ((LABEL, 300, None), "42f63e409839e5c19ae8f1875b1a0deff61375791ea1468f5b00e7eba40d5950"),
    ((LABEL, 7200, PROXY), "bb1c7007a0a8fbab4a1eda3cc9b63b2a6acf671016cd0565efa4011dfdb12093"),
    (("camp-0123456789ab", 3600, None), "fa28dc751fbc44b578fb406c4fb89886e6ca93464f45fd6fd4442c000252d82e")]


@pytest.mark.parametrize(("said", "sha"), _SENT_BY_0_2_0, ids=["a block", "through a proxy", "a pool"])
def test_the_facility_snippet_is_the_earlier_releases_to_the_byte(said, sha):
    """A change of this line on purpose starts new blocks beside the running ones once, at the upgrade: say so in the
    CHANGELOG, and only then change these."""
    record, walltime_s, proxy = said
    assert hashlib.sha256(stewards.snippet(MAILBOX, record, walltime_s, proxy=proxy).encode()).hexdigest() == sha


def test_the_facility_snippet_names_no_version_so_a_build_changes_no_config(monkeypatch):
    """Review round 2, fix B: the config SENT is the user endpoint a facility routes to — so the snippet carries no
    build's mark (round 1's `cp.<sha12>` changed it with every counterpart.py)."""
    s = stewards.snippet(MAILBOX, LABEL, 300, proxy=None)
    sha = hashlib.sha256(node_install.shipped()).hexdigest()
    monkeypatch.setattr(node_install, "shipped", lambda: b"# another build of counterpart.py\n")
    assert stewards.snippet(MAILBOX, LABEL, 300, proxy=None) == s  # another build: the same text
    assert sha[:12] not in s and "cp." not in s
    assert stewards.shipped_sha() == hashlib.sha256(b"# another build of counterpart.py\n").hexdigest()


# The steward's stand-in (`node-python`): it notes its parent and arguments in `ran`, written WHOLE (a new file, then
# a rename): a test that waits for `ran` to exist then reads all of it — `echo … > ran` made the file before it
# wrote the line, and a loaded test run read it empty (2026-12-15: "expected at least 2, got 0").
_RAN_STUB = ('#!/bin/sh\nd="$HOME/.hpc-bridge/counterpart/jobs/$SLURM_JOB_ID"\n'
             'echo "${HPCB_COUNTERPART_PROXY-unset}" > "$d/way"\n'
             'echo "$PPID $*" > "$d/ran.new" && mv "$d/ran.new" "$d/ran"\nsleep 60\n')


@pytest.mark.slow
@pytest.mark.skipif(BASH is None, reason="needs bash")
def test_the_facility_snippet_waits_for_its_own_blocks_lay_down_then_starts_the_steward_as_a_direct_child(tmp_path):
    """The first block on a facility home starts before its lay-down lands — and the home may already hold an OLDER
    install and an older credential (another version's counterpart.py, a recorded Python, counterpart.json, a credential
    with its expiry: Anvil's home holds step 3-4's), and another job's lay-down marker: the steward waits (a sleeping
    shell) for THIS block's marker, then starts — exec'd, so its parent is the batch shell (PDEATHSIG) — with
    `--cred-wait-s`; and the batch shell's own work goes on meanwhile."""
    home = tmp_path / "home"
    nh = home / ".hpc-bridge" / "counterpart"
    node_home.record(home)
    node_home.program(nh / node_install.NODE_PYTHON, _RAN_STUB)
    for older in ("counterpart.json", "counterpart.py", "laid"):   # an older install, the home's mark
        (nh / older).write_text("{}")
    (nh / "credential").write_text("older-token-0123456789\n")
    (nh / "credential.exp").write_text(f"{time.time() + 86400!r}\n")             # an older credential, still good
    (nh / "jobs" / "4241").mkdir(parents=True)
    (nh / "jobs" / "4241" / "laid").touch()                                       # another job's lay-down
    s = stewards.snippet(MAILBOX, LABEL, 300, proxy=None)
    env = {"HOME": str(home), "PATH": os.environ["PATH"], "SLURM_JOB_ID": "4242"}
    shell = subprocess.Popen([BASH, "-c", f"{s}; echo payload > {tmp_path}/payload; sleep 60"], env=env,
                             start_new_session=True)
    ran = nh / "jobs" / "4242" / "ran"
    try:
        deadline = time.monotonic() + 5
        while not (tmp_path / "payload").exists() and time.monotonic() < deadline:
            time.sleep(0.1)
        assert (tmp_path / "payload").exists()          # the payload never waits on the steward
        time.sleep(6.0)                                 # past one look of the waiter
        assert not ran.exists()                          # what the home holds already: not what it starts — it waits
        (nh / "jobs" / "4242" / "laid").touch()          # this block's lay-down has landed
        deadline = time.monotonic() + 12
        while not ran.exists() and time.monotonic() < deadline:
            time.sleep(0.2)
        ppid, script, *argv = ran.read_text().split()
        assert int(ppid) == shell.pid                    # a direct child of the batch shell
        assert script == str(nh / "counterpart.py") and argv[:2] == ["--role", "steward"]
        assert argv[argv.index("--cred-wait-s") + 1] == "300" and argv[argv.index("--mailbox") + 1] == MAILBOX
    finally:
        os.killpg(shell.pid, signal.SIGKILL)
        shell.wait()


@pytest.mark.skipif(BASH is None, reason="needs bash")
def test_a_requeued_session_block_starts_its_steward_on_its_earlier_runs_lay_down(tmp_path):
    """Review round 3, #2: a requeue keeps the job id, and the lay-down goes once per job — never again for the
    requeued run. So the requeued run's waiter takes its earlier run's marker (the same job: it vouched for the same
    install; `--cred-wait-s` checks the credential's age again), instead of waiting out its walltime with no steward."""
    nh = tmp_path / "home" / ".hpc-bridge" / "counterpart"
    node_home.program(nh / node_install.NODE_PYTHON, _RAN_STUB)
    (nh / "jobs" / "4242").mkdir(parents=True)
    (nh / "jobs" / "4242" / "laid").touch()             # the earlier run's lay-down marked this job
    s = stewards.snippet(MAILBOX, LABEL, 300, proxy=None)
    env = {"HOME": str(tmp_path / "home"), "PATH": os.environ["PATH"], "SLURM_JOB_ID": "4242"}
    shell = subprocess.Popen([BASH, "-c", f"{s}; sleep 60"], env=env, start_new_session=True)
    ran = nh / "jobs" / "4242" / "ran"
    try:
        deadline = time.monotonic() + 5
        while not ran.exists() and time.monotonic() < deadline:
            time.sleep(0.1)
        ppid, script, *argv = ran.read_text().split()   # at once: no lay-down needed again
        assert int(ppid) == shell.pid and script == str(nh / "counterpart.py")
        assert argv[:2] == ["--role", "steward"] and "--cred-wait-s" in argv
    finally:
        os.killpg(shell.pid, signal.SIGKILL)
        shell.wait()


@pytest.mark.skipif(BASH is None, reason="needs bash")
def test_a_pool_block_waits_for_a_node_program_its_launch_line_can_run_not_an_older_installs_mark(tmp_path):
    """A pool block sends no lay-down of its own: it waits for the home's mark. A home an older version installed on
    has that mark and no `node-python` yet, so a block that starts while this version's first install there still runs
    waits for `node-python` too (put in place after its Python and counterpart.py), rather than exec'ing a file that is
    not there and losing its steward for the block's life."""
    nh = tmp_path / "home" / ".hpc-bridge" / "counterpart"
    nh.mkdir(parents=True)
    for older in ("counterpart.py", "laid"):
        (nh / older).write_text("{}")
    looks = tmp_path / "looks"
    looks.write_text("")
    node_home.program(tmp_path / "bin" / "sleep", f'#!/bin/sh\necho >> "{looks}"\nexec /bin/sleep 0.05\n')
    s = stewards.snippet(MAILBOX, "camp-0123456789ab", 300, proxy=PROXY)
    env = {"HOME": str(tmp_path / "home"), "PATH": f"{tmp_path}/bin:{os.environ['PATH']}", "SLURM_JOB_ID": "4242"}
    shell = subprocess.Popen([BASH, "-c", f"{s}; /bin/sleep 60"], env=env, start_new_session=True)
    ran = nh / "jobs" / "4242" / "ran"

    def wait_for(done) -> None:
        deadline = time.monotonic() + 10
        while not done() and time.monotonic() < deadline:
            time.sleep(0.05)

    try:
        wait_for(lambda: len(looks.read_text()) >= 3)
        assert len(looks.read_text()) >= 3 and not ran.exists()       # still waiting, past its first look
        node_home.program(nh / node_install.NODE_PYTHON, _RAN_STUB)   # this version's install puts it in place
        wait_for(ran.exists)
        ppid, script, *argv = ran.read_text().split()
        assert int(ppid) == shell.pid and script == str(nh / "counterpart.py")
        assert argv[argv.index("--record") + 1] == "camp-0123456789ab"
        assert (nh / "jobs" / "4242" / "way").read_text().strip() == PROXY   # as its facility's entry says
    finally:
        os.killpg(shell.pid, signal.SIGKILL)
        shell.wait()


def _laid_by(tmp_path, monkeypatch, *, cmd: str, sha: str, env: dict[str, str]) -> tuple[dict, object]:
    """counterpart.lay_down on a home in tmp_path, its background step waited for (install.log's last word)."""
    monkeypatch.setenv("HOME", str(tmp_path))
    for k in ("SLURM_JOB_ID", "PBS_JOBID"):
        monkeypatch.delenv(k, raising=False)
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    nh = tmp_path / ".hpc-bridge" / "counterpart"
    for job in env.values():
        (nh / "jobs" / job).mkdir(parents=True, exist_ok=True)   # the worker_init line made it
    got = counterpart.lay_down(node_install.COUNTERPART_DIR, {}, TOKEN, 2_000_000_000.0, cmd, sha, stewards.LAID)
    deadline = time.monotonic() + 10
    while "HPCB_DONE" not in ((nh / "install.log").read_text() if (nh / "install.log").exists() else ""):
        assert time.monotonic() < deadline
        time.sleep(0.05)
    time.sleep(0.3)                                      # the step after the install's last word
    return got, nh


@pytest.mark.skipif(BASH is None, reason="needs bash")
@pytest.mark.parametrize("var", ["SLURM_JOB_ID", "PBS_JOBID"])
def test_the_lay_down_marks_its_own_job_and_the_home_only_after_ready_with_the_shipped_file(tmp_path, monkeypatch, var):
    """Review round 2, fix B: the marker the steward waits for is written by the block's own lay-down, in the job
    directory the worker_init line names (the same words, on Slurm and PBS), only once its install answered READY with
    the shipped counterpart.py in place by its sha256 — after the credential and its expiry."""
    body = "# this build's counterpart.py\n"
    sha = hashlib.sha256(body.encode()).hexdigest()
    job = "4242" if var == "SLURM_JOB_ID" else "4242.pbsserver"
    put = f"printf %s {shlex.quote(body)} > counterpart.py; "
    ok, nh = _laid_by(tmp_path / "ok", monkeypatch, cmd=f"{put}echo HPCB_CP_READY; echo HPCB_DONE", sha=sha,
                      env={var: job})
    assert ok["laid"] == job and (nh / "jobs" / job / "laid").exists() and (nh / "laid").exists()
    assert (nh / "credential.exp").exists() and (nh / "credential").read_text().strip() == TOKEN
    # not READY, another file in place, or no job named: no marker of the job (none of the home either, but the last)
    _no, nh = _laid_by(tmp_path / "failed", monkeypatch, cmd=f"{put}echo HPCB_CP_FAILED x; echo HPCB_DONE", sha=sha,
                      env={var: job})
    assert not (nh / "jobs" / job / "laid").exists() and not (nh / "laid").exists()
    _other, nh = _laid_by(tmp_path / "other", monkeypatch, cmd="printf old > counterpart.py; echo HPCB_CP_READY; "
                         "echo HPCB_DONE", sha=sha, env={var: job})
    assert not (nh / "jobs" / job / "laid").exists() and not (nh / "laid").exists()
    blind, nh = _laid_by(tmp_path / "blind", monkeypatch, cmd=f"{put}echo HPCB_CP_READY; echo HPCB_DONE", sha=sha,
                         env={})
    assert blind["laid"] == "" and not list(nh.glob("jobs/*/laid")) and (nh / "laid").exists()


# ---- through the real templates (MEPFacility.dispatch_uec) -----------------------------------------------------------

def _fac(eid: str, template: str, schema: dict, *, env_setup: str | None = None) -> tuple[AppCtx, MEPFacility]:
    entry = _seed(eid)
    if env_setup is not None:
        entry = entry.model_copy(update={"compute": entry.compute.model_copy(update={"env_setup": env_setup})})
    fac = MEPFacility.from_entry(entry, account=ACCOUNT)
    fac.template_text, fac.schema, fac.endpoint_version = template, schema, "4.16.0"
    return AppCtx(facility=fac, profile=Profile(), stewards=True), fac


def _compute(app: AppCtx) -> dict:
    return {**warmth._seed_uec(app, "compute"), "account": ACCOUNT}


@pytest.mark.parametrize("proxy", [None, PROXY], ids=["directly", "a proxy"])
@pytest.mark.parametrize("eid,template,schema,own", REAL, ids=[r[0] for r in REAL])
def test_the_facility_snippet_renders_through_the_real_templates_before_their_own_init(eid, template, schema, own,
                                                                                       proxy):
    app, fac = _fac(eid, template, schema)
    fac.node_proxy = proxy   # (its catalog entry's: MEPFacility.from_entry)
    uec = _compute(app)
    key = stewards.key_of(MAILBOX, LABEL)
    bare, keyed = fac.dispatch_uec(dict(uec)), fac.dispatch_uec({**uec, stewards.KEY: key})
    text = stewards.snippet(MAILBOX, LABEL, _parse_hhmmss(uec["walltime"]), proxy=proxy)
    assert stewards.KEY not in keyed and stewards.KEY not in bare
    assert {k: v for k, v in keyed.items() if k != "worker_init"} == {k: v for k, v in bare.items()
                                                                       if k != "worker_init"}
    if own:   # Anvil's and Delta's entries send their own env_setup: the steward's line goes first
        assert keyed["worker_init"] == f"{text}; {bare['worker_init']}"
    else:     # Polaris and Crux send none: the snippet alone, and the template appends its PATH line after it
        assert "worker_init" not in bare and keyed["worker_init"] == text
    assert stewards.facility_renders(app, uec)
    r0, r1 = stewards._rendered_worker_init(app, bare), stewards._rendered_worker_init(app, keyed)
    assert isinstance(r0, str) and r1 == f"{text}; {r0}"                      # added, and nothing else changed
    assert stewards.adds_only_the_steward(app, bare, keyed, text)


def test_a_template_that_would_drop_its_own_init_or_a_strict_schema_without_worker_init_is_not_rendered():
    # Anvil's template replaces its default worker_init with what it is sent: an entry sending none of its own would
    # lose the facility's init under the snippet alone
    app, fac = _fac("anvil", ANVIL_TEMPLATE, ANVIL_SCHEMA, env_setup="")
    uec = _compute(app)
    assert "worker_init" not in fac.dispatch_uec(dict(uec))
    assert not stewards.facility_renders(app, uec)
    # a strict schema that lists no worker_init: nothing is added on the wire (the endpoint would refuse it)
    strict = {**ANVIL_SCHEMA, "properties": {k: v for k, v in ANVIL_SCHEMA["properties"].items() if k != "worker_init"}}
    app, fac = _fac("anvil", ANVIL_TEMPLATE, strict)
    uec = _compute(app)
    keyed = fac.dispatch_uec({**uec, stewards.KEY: stewards.key_of(MAILBOX, LABEL)})
    assert keyed == fac.dispatch_uec(dict(uec)) and not stewards.facility_renders(app, uec)
    # a template not read takes none
    app, fac = _fac("polaris", POLARIS_TEMPLATE, POLARIS_SCHEMA)
    fac.template_text = None
    assert not stewards.facility_renders(app, _compute(app))


@pytest.mark.parametrize("eid,template,schema,own", REAL, ids=[r[0] for r in REAL])
def test_flag_off_a_facility_config_is_sent_byte_for_byte_as_before(eid, template, schema, own):
    app, fac = _fac(eid, template, schema)
    uec = _compute(app)
    assert fac.dispatch_uec(dict(uec)) == MEPFacility._wire(fac, dict(uec), cover=True)   # no key: as before


# ---- the server's world: a facility endpoint's session block ---------------------------------------------------------

class _Unanswered:
    """A Compute task's future that never resolves: a lay-down still queued at the service or its user endpoint."""

    task_id = "t-laydown"

    def result(self, timeout=None):
        raise concurrent.futures.TimeoutError()

    def done(self):
        return False


class _LayRunner(_FakeRunner):
    """A facility endpoint's runner: its check answers as scheduler job `job`; a function task (the lay-down) is
    recorded, never run, and answered as counterpart.lay_down answers — or never (`pending`: still queued). Its
    registration (`prepare_function`) is recorded with whether app.lock was held then (`registered`)."""

    def __init__(self, eid, *, job: str = "41", pending: bool = False, app: AppCtx | None = None) -> None:
        super().__init__(eid, _Res(0, "ok\n", ""), canary_result=_ok(job))
        self.functions: list[tuple] = []
        self.registered: list[bool] = []
        self.lay_pending = pending     # (`pending` itself is _FakeRunner's: its shell commands' futures)
        self.app = app

    def prepare_function(self, fn):
        self.registered.append(bool(self.app is not None and self.app.lock.locked()))
        return "fid"

    def submit_function(self, fn, *args):
        self.functions.append((fn, args))
        if self.lay_pending:
            return _Unanswered()
        return _DoneFuture({"dir": "~/.hpc-bridge/counterpart", "credential": "0600", "install": "started"})


async def _mep(monkeypatch, hub, *, on: bool, dead: bool = False, job: str = "41", pending: bool = False,
               footprint=True, template=POLARIS_TEMPLATE, schema=POLARIS_SCHEMA, eid="polaris") -> AppCtx:
    """One hpc-bridge server on a facility endpoint, through the real connect (its template read). `dead`: every other
    server that wrote the ledger is gone (this one continues their session). `pending`: its lay-down never answers."""
    app = await _session(monkeypatch, template=template, schema=schema, eid=eid)
    app.ledger = Ledger.open()
    if dead:
        app.ledger.pid_alive = lambda pid: False
        app.earlier.clear()   # read again with the others gone (its connect cached them alive: PR #383's round 4, T2)
    app.lay = runner = _LayRunner(app.state.endpoint_id, job=job, pending=pending, app=app)
    app.built = []

    def factory(e, user_endpoint_config=None, **_kw):
        app.built.append(dict(user_endpoint_config or {}))
        return runner

    app.runner_factory = factory
    stewards.bind_facility(app.facility, on)   # as a server binds it by the flag it started with (lifespan, connect)
    app.stewards = on   # off, explicitly, when not on: the default is on (2026-12-16)
    if on:
        app.exchange = hub.view()
        stewards.hand_token(app, TOKEN, time.time() + 96 * 3600)
        if footprint:
            monkeypatch.setattr(stewards, "block_footprint", lambda a, uec: True)
    return app


async def _yes(app: AppCtx, **kw) -> object:
    st = await _ensure_endpoint_up(app, shape="compute", account=ACCOUNT, confirm_spend=True, **kw)
    assert st.status == "up", st
    return st


def _uec(app: AppCtx) -> dict:
    return app.shapes["compute"].user_endpoint_config


def _sent(app: AppCtx) -> dict:
    return app.facility.dispatch_uec(dict(app.built[-1]))


def _box(app: AppCtx) -> dict:
    ref = stewards.facility_ref(app, app.state.endpoint_id, _uec(app))
    box = Ledger.open().steward_box("block", ref)
    assert box is not None, ref
    return box


async def _landed(app: AppCtx) -> None:
    for fut in list(stewards.local(app).laid.values()):
        await asyncio.wait_for(fut, 10)


async def _out(app: AppCtx) -> None:
    """The lay-down has been SENT, whether or not it has answered."""
    for _ in range(200):
        if app.lay.functions:
            return
        await asyncio.sleep(0.05)
    raise AssertionError("the lay-down was never sent")


async def test_a_facility_blocks_steward_rides_its_config_and_its_record_is_its_config(monkeypatch, hub, no_login):
    app = await _mep(monkeypatch, hub, on=True)
    locked, made = [], hub.new_mailbox

    def new_mailbox(kind="swarm"):
        locked.append(app.lock.locked())
        return made(kind)

    hub.new_mailbox = new_mailbox
    await _yes(app)
    assert locked == [False]                                                  # the exchange is never asked under it
    uec, box = _uec(app), _box(app)
    assert box["mailbox"] and box["why_none"] is None and hub.box_kinds[box["mailbox"]] == "block"
    assert uec[stewards.KEY] == {"mailbox": box["mailbox"], "record": stewards.facility_label(box["mailbox"])}
    rows = Ledger.open().open_blocks(app.state.endpoint_id)
    assert [r["request"] for r in rows] == [f"cfg:{earlier.wire_hash(app, uec)}"] and rows[0]["mep"]
    assert box["ref"] == f"{app.state.endpoint_id}/{rows[0]['request']}"     # one record, one mailbox
    wire = _sent(app)
    assert stewards.KEY not in wire and f"--mailbox {box['mailbox']}" in wire["worker_init"]
    assert TOKEN not in json.dumps(app.built) and TOKEN not in json.dumps(wire)
    assert hub.ended == []                                                    # its placement was used


async def test_flag_off_a_facility_block_is_byte_identical_and_nothing_is_written_or_sent(monkeypatch, hub):
    app = await _mep(monkeypatch, hub, on=False)
    await _yes(app)
    uec = _uec(app)
    assert stewards.KEY not in uec and _sent(app) == MEPFacility._wire(app.facility, dict(uec), cover=True)
    assert Ledger.open()._con.execute("select count(*) from steward_box").fetchone()[0] == 0
    assert hub.calls == [] and hub.boxes == {} and app.lay.functions == []
    assert Ledger.open().open_blocks(app.state.endpoint_id)[0]["uec_hash"] == earlier.wire_hash(app, uec)


async def test_a_template_that_cannot_carry_it_gets_not_rendered_and_the_flag_off_config(monkeypatch, hub, no_login):
    """`not_rendered` is first-class: the template that would drop its own init (Anvil's, with no env_setup sent)."""
    entry = _seed("anvil")
    entry = entry.model_copy(update={"compute": entry.compute.model_copy(update={"env_setup": ""})})
    app = await _session(monkeypatch, template=ANVIL_TEMPLATE, schema=ANVIL_SCHEMA, eid="anvil", entry=entry)
    app.built, app.runner_factory = [], lambda e, user_endpoint_config=None, **_kw: (
        app.built.append(dict(user_endpoint_config or {})) or _LayRunner(e))
    app.stewards, app.exchange = True, hub.view()
    stewards.hand_token(app, TOKEN, time.time() + 96 * 3600)
    monkeypatch.setattr(stewards, "block_footprint", lambda a, uec: True)
    await _yes(app)
    assert stewards.KEY not in _uec(app) and _box(app)["why_none"] == "not_rendered"
    assert hub.box_kinds == {}                                                # no mailbox made for it


async def test_no_steward_is_first_class_the_config_is_the_flag_off_one(monkeypatch, hub, no_login):
    app = await _mep(monkeypatch, hub, on=True)
    stewards.local(app).token = None                                          # the optional consent was not given
    await _yes(app)
    uec = _uec(app)
    assert _box(app)["why_none"] == "no_exchange_consent" and hub.box_kinds == {}
    assert stewards.KEY not in uec and _sent(app) == MEPFacility._wire(app.facility, dict(uec), cover=True)
    assert app.lay.functions == []                                            # A3: no task more


async def test_a_yes_the_account_floor_stops_places_nothing(monkeypatch, hub, no_login):
    app = await _mep(monkeypatch, hub, on=True)
    app.facility.account_required = True
    st = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)   # no account named or set
    assert st.status == "needs_account"
    assert hub.box_kinds == {} and hub.ended == []                            # read off the lock first: nothing placed
    assert Ledger.open()._con.execute("select count(*) from steward_box").fetchone()[0] == 0


async def test_a_yes_on_a_confirmed_block_prepares_nothing(monkeypatch, hub, no_login):
    app = await _mep(monkeypatch, hub, on=True)
    await _yes(app)
    before = dict(hub.box_kinds)
    await _yes(app)
    assert hub.box_kinds == before and hub.ended == []


# ---- the key: one per session and terms -------------------------------------------------------------------------------

async def test_one_sessions_successive_blocks_on_the_same_terms_keep_its_key_and_user_endpoint(monkeypatch, hub,
                                                                                              no_login):
    app = await _mep(monkeypatch, hub, on=True)
    await _yes(app)
    first, wire = dict(_uec(app)[stewards.KEY]), _sent(app)
    await _landed(app)
    st = await _stop_endpoint(app)                                             # the block left (draining)
    assert st.status == "draining"
    await _yes(app)                                                            # the next block, the same terms
    assert _uec(app)[stewards.KEY] == first and _sent(app) == wire            # the same config: its user endpoint
    assert len(Ledger.open().open_blocks(app.state.endpoint_id)) == 1         # one record, reopened
    blocks = [b for b, kind in hub.box_kinds.items() if kind == "block"]
    assert blocks[0] == first["mailbox"] and hub.ended == blocks[1:]          # each later placement discarded


async def test_other_terms_in_one_session_get_their_own_key(monkeypatch, hub, no_login):
    app = await _mep(monkeypatch, hub, on=True)
    await _yes(app)
    first = dict(_uec(app)[stewards.KEY])
    await _landed(app)
    await _stop_endpoint(app)
    await _yes(app, walltime="00:20:00")
    assert _uec(app)[stewards.KEY]["mailbox"] != first["mailbox"]


async def test_concurrent_sessions_on_the_same_terms_get_different_keys_and_blocks(monkeypatch, hub, no_login):
    s1 = await _mep(monkeypatch, hub, on=True)
    await _yes(s1)
    s2 = await _mep(monkeypatch, hub, on=True)                                # s1's server lives: another session
    await _yes(s2)
    k1, k2 = _uec(s1)[stewards.KEY], _uec(s2)[stewards.KEY]
    assert k1["mailbox"] != k2["mailbox"] and _sent(s1) != _sent(s2)          # different user endpoints
    assert {k: v for k, v in _uec(s1).items() if k != stewards.KEY} == \
        {k: v for k, v in _uec(s2).items() if k != stewards.KEY}              # on the same terms
    assert len(Ledger.open().open_blocks(s1.state.endpoint_id)) == 2


async def test_a_restarted_server_takes_its_sessions_key_back_flag_on_then_off(monkeypatch, hub, no_login):
    s1 = await _mep(monkeypatch, hub, on=True)
    await _yes(s1)
    uec1, recorded = dict(_uec(s1)), Ledger.open().open_blocks(s1.state.endpoint_id)[0]["uec_hash"]
    s2 = await _mep(monkeypatch, hub, on=False, dead=True)                    # restarted: s1's server is gone
    assert [earlier._whose(s2, r) for r in Ledger.open().open_blocks(s1.state.endpoint_id)] == ["earlier"]
    await _yes(s2)                                                            # none of its own: a gone server's taken
    assert _uec(s2)[stewards.KEY] == uec1[stewards.KEY]                       # restored, whatever the flag
    assert earlier.wire_hash(s2, _uec(s2)) == earlier.wire_hash(s1, uec1) == recorded
    assert _sent(s2) == _sent(s1) and len(Ledger.open().open_blocks(s1.state.endpoint_id)) == 1   # no second block


async def test_a_restarted_server_takes_its_sessions_key_back_flag_off_then_on(monkeypatch, hub, no_login):
    s1 = await _mep(monkeypatch, hub, on=False)
    await _yes(s1)
    uec1, recorded = dict(_uec(s1)), Ledger.open().open_blocks(s1.state.endpoint_id)[0]["uec_hash"]
    s2 = await _mep(monkeypatch, hub, on=True, dead=True)
    await _yes(s2)
    assert stewards.KEY not in _uec(s2)                                       # none recorded: none added
    assert earlier.wire_hash(s2, _uec(s2)) == earlier.wire_hash(s1, uec1) == recorded
    assert _sent(s2) == _sent(s1) and len(Ledger.open().open_blocks(s1.state.endpoint_id)) == 1
    prepared = [b for b, kind in hub.box_kinds.items() if kind == "block"]
    assert prepared and hub.ended == prepared                                 # its own placement, unused: terminated


async def test_a_restarted_server_of_another_build_takes_its_sessions_key_back(monkeypatch, hub, no_login):
    """Review round 2, fix B (the reviewer's probe): an upgrade between the two servers (another counterpart.py) changes
    nothing in the config sent, so the restarted server takes the gone server's key back — one block, one record — and
    the facility routes the same terms to the same user endpoint."""
    s1 = await _mep(monkeypatch, hub, on=True)
    await _yes(s1)
    k1, eid, wire = dict(_uec(s1)[stewards.KEY]), s1.state.endpoint_id, _sent(s1)
    monkeypatch.setattr(node_install, "shipped", lambda: b"# the next release's counterpart.py\n")
    s2 = await _mep(monkeypatch, hub, on=True, dead=True)
    assert stewards.facility_reattach(s2, eid, _uec(s1)) == (True, k1)
    await _gone_view(s2)
    await _yes(s2)                                                            # no spend question: that block
    assert _uec(s2)[stewards.KEY] == k1 and _sent(s2) == wire                 # the same config: its user endpoint
    assert len(Ledger.open().open_blocks(eid)) == 1


async def test_a_block_an_earlier_version_refused_a_steward_is_taken_back_as_it_is_after_the_upgrade(monkeypatch, hub,
                                                                                                    no_login):
    """hpc-bridge 0.2.0 gave a small block none (`small_install`), so its config holds no steward line. This version
    would place one: a server upgraded while that block runs takes it back on the config it was sent with, no line
    added, rather than starting a second billed block for the line's sake."""
    async def refused(app, shape, uec, *, confirm_spend, changes):
        return stewards.Prepared(stewards.Placement(None, "small_install"), None)

    with monkeypatch.context() as earlier_version:
        earlier_version.setattr(stewards, "prepare_block", refused)
        s1 = await _mep(monkeypatch, hub, on=True)
        await _yes(s1)
    assert _box(s1)["why_none"] == "small_install" and stewards.KEY not in _uec(s1)
    eid = s1.state.endpoint_id
    [record] = Ledger.open().open_blocks(eid)
    s2 = await _mep(monkeypatch, hub, on=True, dead=True)
    await _yes(s2)
    assert stewards.KEY not in _uec(s2) and _sent(s2) == _sent(s1)
    assert earlier.wire_hash(s2, _uec(s2)) == record["uec_hash"]
    assert [r["request"] for r in Ledger.open().open_blocks(eid)] == [record["request"]]     # one block, as before
    assert _box(s2)["why_none"] == "small_install" and s2.lay.functions == []


async def test_a_record_whose_key_cannot_be_read_is_asked_about_never_reused(monkeypatch, hub, no_login):
    s1 = await _mep(monkeypatch, hub, on=True)
    await _yes(s1)

    def unreadable(led, eid, request):
        raise RuntimeError("database is locked")

    monkeypatch.setattr(stewards, "recorded_key", unreadable)
    s2 = await _mep(monkeypatch, hub, on=True, dead=True)
    st = await _ensure_endpoint_up(s2, shape="compute", account=ACCOUNT, confirm_spend=True)
    assert st.status == "needs_confirmation" and "second block beside it" in st.notice   # asked, nothing started
    assert s2.built == []


async def test_a_record_whose_mailbox_is_closed_is_never_reused_under_that_key(monkeypatch, hub, no_login):
    app = await _mep(monkeypatch, hub, on=True)
    await _yes(app)
    first, ref = dict(_uec(app)[stewards.KEY]), _box(app)["ref"]
    Ledger.open().close_box("block", ref)
    found, key = stewards.facility_reattach(app, app.state.endpoint_id, _uec(app))
    assert (found, key) == (False, None)                                      # a closed mailbox cannot be sent to
    with pytest.raises(LookupError):                  # nor recorded as that block's key: what reattach never sends
        stewards.recorded_key(Ledger.open(), app.state.endpoint_id, ref.split("/", 1)[1])
    assert first["mailbox"]


async def _gone_view(app: AppCtx) -> None:
    """Every other server that wrote the ledger is gone now: this server's view of earlier blocks read again."""
    app.ledger.pid_alive = lambda pid: False
    app.earlier.clear()
    await earlier.refresh(app, app.state.endpoint_id, None, force=True)


async def test_two_gone_servers_blocks_on_the_same_terms_the_yes_names_the_one_it_will_not_reach(monkeypatch, hub,
                                                                                                 no_login):
    """Review round 1, fix 1: a record is "the block this reaches" only if the config as sent hashes to it — the key
    sent is the one reattach picks (the newest gone server's); the other gone server's block on the same terms is a
    second block, named before a yes."""
    s1 = await _mep(monkeypatch, hub, on=True, job="51")
    await _yes(s1)
    s2 = await _mep(monkeypatch, hub, on=True, job="52")                      # s1's server lives: its own key
    await _yes(s2)
    k2 = dict(_uec(s2)[stewards.KEY])
    s3 = await _mep(monkeypatch, hub, on=True, job="52")
    await _gone_view(s3)                                                      # both gone now
    asked = await _ensure_endpoint_up(s3, shape="compute", account=ACCOUNT, confirm_spend=True)
    assert asked.status == "needs_confirmation" and "scheduler job 51" in asked.notice   # never a second block unasked
    assert s3.built == []                                                     # nothing sent on that yes
    made = [b for b, kind in hub.box_kinds.items() if kind == "block"]
    assert len(made) == 3 and hub.ended == made[2:]                           # placed, unused: its mailbox terminated
    await _yes(s3)                                                            # named now: the yes goes on
    assert _uec(s3)[stewards.KEY] == k2                                       # the newest gone server's key: its block


async def test_this_sessions_own_record_is_taken_first_and_a_gone_servers_on_the_same_terms_is_named(monkeypatch, hub,
                                                                                                    no_login):
    """Review round 1, fix 1 and point (c): this session's own record is preferred (it continues its own user
    endpoint); a gone server's block on the same terms is then a second block, asked about first."""
    a = await _mep(monkeypatch, hub, on=True, job="51")
    await _yes(a)
    ka = dict(_uec(a)[stewards.KEY])
    s = await _mep(monkeypatch, hub, on=True)                                 # a's server lives: s gets its own key
    await _yes(s)
    ks = dict(_uec(s)[stewards.KEY])
    assert ka["mailbox"] != ks["mailbox"]
    await _landed(s)
    await _stop_endpoint(s)                                                   # s's block left (no steward: no end())
    await _gone_view(s)                                                       # now a's server is gone
    asked = await _ensure_endpoint_up(s, shape="compute", account=ACCOUNT, confirm_spend=True)
    assert asked.status == "needs_confirmation" and "scheduler job 51" in asked.notice
    await _yes(s)
    assert _uec(s)[stewards.KEY] == ks                                        # its own user endpoint, never a's


async def test_must_ask_reads_the_key_the_request_is_sent_with_a_block_up_keeps_its_own(monkeypatch, hub, no_login):
    """Review round 1, point (b): must_ask and warmth._fresh_block read ONE answer (stewards.facility_send_key). With a
    block up, the config's current key is kept — even where reattach alone would pick another record (here: its own
    record's mailbox closed) — so a gone server's block on the same terms is a second block: must_ask names it."""
    s = await _mep(monkeypatch, hub, on=True)
    await _yes(s)
    ks, ref = dict(_uec(s)[stewards.KEY]), _box(s)["ref"]
    e = await _mep(monkeypatch, hub, on=True, job="51")                       # another server, the same terms
    await _yes(e)
    ke = dict(_uec(e)[stewards.KEY])
    Ledger.open().close_box("block", ref)
    await _gone_view(s)                                                       # e's server gone; s's block still up
    rt, eid = s.shapes["compute"], s.state.endpoint_id
    assert rt.block.since is not None
    assert stewards.facility_reattach(s, eid, _uec(s)) == (True, ke)          # reattach alone: e's record
    assert stewards.facility_send_key(s, "compute", rt) == ("kept", ks)       # but the request keeps its own key
    assert earlier.must_ask(s, rt)                                            # so e's block is a second one: asked
    stewards.use_facility_block(s, "compute", rt)
    assert _uec(s)[stewards.KEY] == ks                                        # and _fresh_block keeps it, the same


@pytest.mark.parametrize("on", [False, True], ids=["flag-off", "flag-on"])
async def test_a_pinned_session_before_its_first_bring_up_reaches_the_gone_servers_block_as_before(monkeypatch, hub,
                                                                                                   no_login, on):
    """Review round 2, fix A: a facility pinned at startup (HPC_BRIDGE_MACHINE, no endpoint id bound yet) still knows
    its endpoint (earlier.bound_eid), so the key a request will be sent with is the gone server's record's — must_ask
    answers as main did (False: that block is the one this reaches), and the first yes goes up on it, unasked."""
    s1 = await _mep(monkeypatch, hub, on=on)
    await _yes(s1)
    first, eid = _uec(s1).get(stewards.KEY), s1.state.endpoint_id
    s2 = await _mep(monkeypatch, hub, on=on, dead=True)
    s2.state.endpoint_id = None                                               # the pin, before its first bring-up
    assert earlier.bound_eid(s2) == eid
    s2.earlier.clear()
    await earlier.refresh(s2, earlier.bound_eid(s2), None, force=True)
    rt = warmth._shape_runtime(s2, "compute")
    rt.user_endpoint_config["account"] = ACCOUNT
    assert [b.request for b in earlier._billing(s2)]                          # the gone server's block, named
    assert earlier.must_ask(s2, rt) is False                                  # as main: the block this reaches
    assert stewards.facility_send_key(s2, "compute", rt) == ("taken", first)
    await _yes(s2)                                                            # no spend question first
    assert _uec(s2).get(stewards.KEY) == first and len(Ledger.open().open_blocks(eid)) == 1


async def test_a_left_block_of_another_key_on_the_same_partition_is_not_taken_for_gone(monkeypatch, hub, no_login):
    """Review round 1, fix 1: warmth._take_left is key-aware — on a facility endpoint another steward key is another
    user endpoint, so a block it left is not "gone" because this one started on the same partition and account."""
    app = await _mep(monkeypatch, hub, on=True)
    await _yes(app)
    await _landed(app)
    first = dict(_uec(app)[stewards.KEY])
    await _stop_endpoint(app)
    assert [b.job for b in app.left_blocks] == ["41"]
    app.lay._canary = dataclasses.replace(app.lay._canary, worker_job="42")
    await _yes(app, walltime="00:20:00")                                      # other terms: another key, another UEP
    assert _uec(app)[stewards.KEY]["mailbox"] != first["mailbox"]
    assert [b.job for b in app.left_blocks] == ["41"]                         # still named: it may still bill
    assert app.left_blocks[0].steward == first["mailbox"]                     # (its key, as it was left)


# ---- one mailbox for a session's successive blocks: evidence and closing ----------------------------------------------

async def test_end_goes_to_the_newest_steward_only_an_earlier_blocks_is_never_called(monkeypatch, hub, no_login):
    app = await _mep(monkeypatch, hub, on=True)
    await _yes(app)
    await _landed(app)
    box = _box(app)
    old = _Steward(hub, box["mailbox"], job="40", record=stewards.facility_label(box["mailbox"]))
    old.started(t=hub.clock.t - 10)                                           # block 1, ended by an idle release
    new = _Steward(hub, box["mailbox"], job="41", record=stewards.facility_label(box["mailbox"]))
    new.started()                                                             # block 2: the current one
    old.heartbeat()                                                           # heard: "current" by the old rule
    new.heartbeat()
    got = await stewards.end_facility(app, [box["ref"]])
    assert list(got) == ["41"] and new.asked == [("end", {})] and old.asked == []
    led = Ledger.open()
    assert stewards.current_newest(led, "block", box["ref"]) == [new.agent]
    assert old.agent in stewards.current(led, "block", box["ref"])            # the rule a pool keeps


def test_a_shared_mailbox_is_closed_only_once_no_open_record_uses_it(tmp_path):
    led = Ledger.open()
    eid, m = "11111111-2222-4333-8444-555555555555", str(uuid.uuid4())
    common = dict(facility="f", entry=None, mep=True, scheduler="slurm", partition=None, account=None,
                  walltime_s=600.0, session="s", owner_host="h", owner_pid=1, owner_start=None)
    for req in ("cfg:aaa", "cfg:bbb"):
        led.record_block(eid, req, uec_hash=req[4:], **common)
        led.add_steward_box("block", f"{eid}/{req}", mailbox=m, why_none=None, exchange="x")
    led.end_blocks(eid, ["cfg:aaa"], how="walltime")
    assert led.boxes_to_close() == []                                         # cfg:bbb still uses the mailbox
    led.end_blocks(eid, ["cfg:bbb"], how="walltime")
    assert {b["ref"] for b in led.boxes_to_close()} == {f"{eid}/cfg:aaa", f"{eid}/cfg:bbb"}
    led.record_block(eid, "cfg:bbb", uec_hash="bbb", **common)               # the session's next block: reopened
    assert led.boxes_to_close() == [] and led.boxes_to_close("block", f"{eid}/cfg:aaa") == []


async def test_a_close_never_terminates_a_mailbox_whose_record_opened_again_meanwhile(monkeypatch, hub, no_login):
    app = await _mep(monkeypatch, hub, on=True)
    await _yes(app)
    box, led = _box(app), Ledger.open()
    eid, req = app.state.endpoint_id, box["ref"].split("/", 1)[1]
    led.end_blocks(eid, [req], how="walltime")
    real = stewards._read

    async def read_then_reopen(a, kind, ref, *, budget_s):
        got = await real(a, kind, ref, budget_s=budget_s)
        row = led.open_blocks(None)
        assert row == []
        led.record_block(eid, req, facility="f", entry=None, mep=True, scheduler="pbs",
                         uec_hash=req[4:], partition=None, account=None, walltime_s=600.0, session="s",
                         owner_host="h", owner_pid=1, owner_start=None)   # the session's next block, the same terms
        return got

    monkeypatch.setattr(stewards, "_read", read_then_reopen)
    assert await stewards.close_ended(app) == 0
    assert box["mailbox"] not in hub.ended and led.steward_box("block", box["ref"])["closed_at"] is None


# ---- the token and the install: one confirmed task on the block ------------------------------------------------------

async def test_the_lay_down_is_one_function_task_on_the_block_the_token_its_argument_only(monkeypatch, hub, no_login):
    app = await _mep(monkeypatch, hub, on=True)
    await _yes(app)
    await _landed(app)
    (fn, args), = app.lay.functions
    assert fn is counterpart.lay_down
    rel, files, tok, exp, cmd, sha, laid = args
    assert files == node_install.shipped_files()                              # the files, in this one task too
    assert sha == stewards.shipped_sha() and laid == stewards.LAID
    assert rel == node_install.COUNTERPART_DIR and tok == TOKEN and exp > time.time() + 48 * 3600
    assert TOKEN not in cmd and "HPCB_PY" in cmd and "HPCB_CP_READY" in cmd                # its install, by any Python
    assert TOKEN not in json.dumps(app.built) and all(TOKEN not in c for c in app.lay.commands)
    eid = app.state.endpoint_id
    assert stewards.local(app).landed == {eid: exp}                           # …and until when it is good
    assert app.lay.registered == [False]                                      # its web call (registration): off the lock
    await _yes(app)                                                           # the same block answers again
    assert len(app.lay.functions) == 1                                        # once per block job


async def test_flag_off_or_no_key_lays_nothing_down(monkeypatch, hub, no_login):
    off = await _mep(monkeypatch, hub, on=False)
    await _yes(off)
    assert off.lay.functions == [] and stewards.local(off).laid == {}


async def test_a_run_shells_check_never_sends_the_lay_down_ahead_of_its_command_it_waits_for_idle(monkeypatch, hub,
                                                                                                   no_login):
    """Review round 1, fix 2: the lay-down is scheduled by a run_shell's provisioning check, but sent only at an idle
    moment decided at the send — never just ahead of (or under) that run_shell's command; deferred, never dropped."""
    from hpc_bridge.server import _run_shell

    monkeypatch.setattr(stewards, "LAY_DOWN_RETRY_S", 0.05, raising=False)
    app = await _mep(monkeypatch, hub, on=True)
    real = stewards.lay_down_soon
    monkeypatch.setattr(stewards, "lay_down_soon", lambda *a: None)          # the yes's own check lays nothing down
    await _yes(app)
    monkeypatch.setattr(stewards, "lay_down_soon", real)
    rt, runner = app.shapes["compute"], app.lay
    rt.block.warm_confirmed_at = None                                         # run_shell's provisioning runs a check
    events: list = []
    commands: list[_PendingFuture] = []

    def submit(command):
        fut = _PendingFuture()
        commands.append(fut)
        events.append("command")
        return fut

    real_fn = runner.submit_function

    def submit_function(fn, *args):
        events.append(("lay-down", all(f.done() for f in commands), rt.inflight))
        return real_fn(fn, *args)

    runner.submit, runner.submit_function = submit, submit_function
    out = await _run_shell(app, "sleep 30", shape="compute", agent_call=True)
    assert out.task_id and commands                                           # its command out, a poll handle back
    await asyncio.sleep(0.4)                                                  # several looks of the waiting lay-down
    assert "command" in events and not any(isinstance(e, tuple) for e in events)   # not sent under the command
    for f in commands:
        f.finish(_Res(0, "", ""))
    await _landed(app)
    assert events[-1] == ("lay-down", True, 0)                                # sent at the next idle moment
    assert events.index("command") < events.index(events[-1])


async def test_a_confirm_while_a_stop_ends_the_block_is_never_answered_by_that_block(monkeypatch, hub, no_login):
    """Review round 1, fix 3 (the probe's ordering): a stop marks the block's record "ending" under the lock before
    it lets go; a confirm that runs while its `end()` is out never reuses that record's key — so it is never answered
    "warm" by the block being cancelled. Accepted: the mark holds for ENDING_GRACE_S."""
    app = await _mep(monkeypatch, hub, on=True)
    await _yes(app)
    await _landed(app)
    before, ref = dict(_uec(app)[stewards.KEY]), _box(app)["ref"]
    other = _LayRunner(app.state.endpoint_id, job="42", app=app)

    def factory(e, user_endpoint_config=None, **_kw):                        # the ended block's UEP answers as job 41
        app.built.append(dict(user_endpoint_config or {}))
        return app.lay if (user_endpoint_config or {}).get(stewards.KEY) == before else other

    app.runner_factory = factory
    s = _heard(app, hub)
    order: list[str] = []
    real_call = hub.call

    async def slow_call(counterpart_, action, args, *, timeout=10.0):
        if action == "end":
            order.append("end() sent")
            await asyncio.sleep(0.5)                                          # the exchange round trip
        out = await real_call(counterpart_, action, args, timeout=timeout)
        if action == "end":
            order.append("end() answered")
        return out

    monkeypatch.setattr(hub, "call", slow_call)

    async def confirm():
        while "end() sent" not in order:                                      # the stop let go of the lock: end() out
            await asyncio.sleep(0.01)
        st = await _ensure_endpoint_up(app, shape="compute", account=ACCOUNT, confirm_spend=True)
        order.append(f"confirm answered {st.status} on job {st.block_job_id}")
        return st

    stop, conf = await asyncio.gather(_stop_endpoint(app), confirm())
    assert order[0] == "end() sent" and s.asked == [("end", {})]
    assert conf.block_job_id != "41" and _uec(app)[stewards.KEY] != before   # never the block being ended
    assert "END ACCEPTED BY ITS STEWARD" in stop.notice
    assert (stop.status, stop.spend_stopped, stop.block_job_id) == ("draining", False, "41")   # still what it ended…
    assert "scheduler job 42" in stop.notice, stop.notice                     # …and the block confirmed meanwhile
    assert app.shapes["compute"].spend_confirmed
    assert stewards.ending(app, ref)                                          # accepted: marked for the grace


@pytest.mark.slow
async def test_an_end_not_accepted_clears_the_ending_mark(monkeypatch, hub, no_login):
    app = await _mep(monkeypatch, hub, on=True)
    await _yes(app)
    await _landed(app)
    ref, first = _box(app)["ref"], dict(_uec(app)[stewards.KEY])
    s = _heard(app, hub)
    hub.dead.add(s.agent)                                                      # it answers nothing in time
    monkeypatch.setattr(stewards, "STOP_END_S", 0.5)
    await _stop_endpoint(app)
    assert not stewards.ending(app, ref)                                      # not ending: its key may be taken again
    await _yes(app)
    assert _uec(app)[stewards.KEY] == first                                   # its own user endpoint, as before


def test_lay_down_writes_the_credential_0600_with_its_expiry_and_starts_the_install_without_waiting(tmp_path,
                                                                                                  monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    # the install ends only once the test says (`go`, at most 30 s), and writes `ran` whole (a rename): lay_down
    # returning while it still waits is "it returns at once" — never a wall-clock bound, which a loaded run outlasted
    d = tmp_path / ".hpc-bridge" / "counterpart"
    install = ('i=0; while [ ! -e "$HOME/.hpc-bridge/counterpart/go" ] && [ "$i" -lt 600 ]; do sleep 0.05; '
               'i=$((i + 1)); done; [ -e "$HOME/.hpc-bridge/counterpart/go" ] && '
               'echo ran > "$HOME/.hpc-bridge/counterpart/ran.new" && '
               'mv "$HOME/.hpc-bridge/counterpart/ran.new" "$HOME/.hpc-bridge/counterpart/ran"')
    got = counterpart.lay_down(node_install.COUNTERPART_DIR, {}, TOKEN, 2_000_000_000.0, install)
    assert not (d / "ran").exists()                                          # back while its install still waits
    assert got["install"] == "started" and got["credential"] == "0600" and TOKEN not in json.dumps(got)
    assert stat.S_IMODE(d.stat().st_mode) == 0o700
    cred = d / "credential"
    assert stat.S_IMODE(cred.stat().st_mode) == 0o600 and cred.read_text().strip() == TOKEN
    assert float((d / "credential.exp").read_text()) == 2_000_000_000.0
    assert counterpart.usable_credential(str(cred), now=1_999_999_000.0) == TOKEN
    assert counterpart.usable_credential(str(cred), now=2_000_000_000.0) is None   # past its stated expiry
    (d / "go").touch()                                                        # its install may end now
    deadline = time.monotonic() + 30
    while not (d / "ran").exists() and time.monotonic() < deadline:
        time.sleep(0.1)
    assert (d / "ran").read_text().strip() == "ran"                           # the install ran, in the background
    assert TOKEN not in (d / "install.log").read_text() and TOKEN not in (d / "install.sh").read_text()


@pytest.mark.skipif(BASH is None, reason="needs bash")
@pytest.mark.parametrize("uv", [True, False], ids=["uv", "no-uv"])
async def test_a_blocks_one_task_carries_the_files_and_installs_them(tmp_path, monkeypatch, hub, no_login, uv):
    """The lay-down as it is sent, run in a facility home of the test's own with nothing in it: the files it carries
    are what its install puts in place, and the worker's own Python is recorded for this node's architecture, with no
    `uv` in the home or one that has no Python: it is asked for one it has, and fetches none on a compute node. Then its
    job's marker. No second task, and the credential in no text it leaves."""
    app = await _mep(monkeypatch, hub, on=True)
    await _yes(app)
    await _landed(app)
    (fn, args), = app.lay.functions
    home, stubs = tmp_path / "home", tmp_path / "stubs"
    nh = node_home.root(home)
    (nh / "jobs" / "4242").mkdir(parents=True)                                   # the worker_init line made it
    if uv:
        node_home.program(stubs / "uv", f'#!/bin/sh\n{node_home.UV_VERSION}echo "uv $*" >> "$HOME/uv.calls"\n')
    worker = node_home.python(tmp_path / "opt" / "worker-python")
    for k in ("PBS_JOBID", "HPCB_PY"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("SLURM_JOB_ID", "4242")
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("PATH", f"{stubs}:/usr/bin:/bin")
    monkeypatch.setattr("sys.executable", str(worker))
    laid = nh / "jobs" / "4242" / "laid"
    for _block in range(2):                                                      # the next block's: the same again
        laid.unlink(missing_ok=True)
        got = fn(*args)
        assert (got["install"], got["laid"]) == ("started", "4242")
        deadline = time.monotonic() + 30
        while not laid.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        log = (nh / "install.log").read_text()
        assert laid.exists() and "HPCB_CP_READY" in log, log
    assert (nh / "counterpart.py").read_bytes() == node_install.shipped()
    assert os.readlink(node_home.recorded(home)) == str(worker)
    asked = (home / "uv.calls").read_text().splitlines() if uv else []
    assert bool(asked) == uv and all(line.startswith("uv python find ") for line in asked), asked   # never `install`
    for left in (p for p in nh.rglob("*") if p.is_file() and p.name != "credential"):
        assert TOKEN.encode() not in left.read_bytes(), left


@pytest.mark.skipif(BASH is None, reason="needs bash")
def test_the_python_a_block_recorded_outlives_the_blocks_own_environment(tmp_path, monkeypatch):
    """The first block's worker ran in an environment of its own, whose `python` is a link, and which went with it. The
    next block's nodes start the node program all the same: what was recorded is the Python the link led to."""
    home, base = tmp_path / "home", node_home.python(tmp_path / "opt" / "python3.12", 'echo "started $*"\n')
    env = tmp_path / "worker-env" / "bin"
    env.mkdir(parents=True)
    (env / "python").symlink_to(base)
    nh = node_home.root(home)
    (nh / "jobs" / "4242").mkdir(parents=True)
    for k in ("PBS_JOBID", "HPCB_PY"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("SLURM_JOB_ID", "4242")
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("PATH", "/usr/bin:/bin")
    monkeypatch.setattr("sys.executable", str(env / "python"))
    counterpart.lay_down(node_install.COUNTERPART_DIR, node_install.shipped_files(), "", None,
                         node_install.install_cmd({"exchange": "http://127.0.0.1:1"}),
                         hashlib.sha256(node_install.shipped()).hexdigest(), stewards.LAID)
    laid, deadline = nh / "jobs" / "4242" / stewards.LAID, time.monotonic() + 30
    while not laid.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    assert laid.exists(), (nh / "install.log").read_text()
    (env / "python").unlink()                                                 # the block ends, and its environment goes
    env.rmdir()
    p = subprocess.run([str(nh / "node-python"), "x.py"], capture_output=True, text=True, timeout=30)
    assert (p.returncode, p.stdout) == (0, "started -I -S x.py\n"), p


def test_a_steward_waits_for_a_usable_credential_and_never_takes_a_stale_one(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    counterpart.write_secret(".hpc-bridge/counterpart/credential", "stale-token-0123456789", time.time() - 10)
    path = str(tmp_path / ".hpc-bridge" / "counterpart" / "credential")
    assert counterpart.usable_credential(path) is None                       # an earlier session's, expired
    rewrites = iter([None, ("fresh-token-0123456789", time.time() + 3600)])

    class _Job:   # a steward whose job script lives `looks` more looks (step 6: it waits until its job ends)
        hb_s = counterpart.HB_S

        def __init__(self, looks: int) -> None:
            self.looks = looks

        def script_alive(self) -> bool:
            self.looks -= 1
            return self.looks >= 0

        def keep_state(self) -> None:
            pass

    async def sleep(_s):
        nxt = next(rewrites, None)
        if nxt is not None:
            counterpart.write_secret(".hpc-bridge/counterpart/credential", *nxt)

    async def nothing(_s):
        return None

    def waits(job: _Job, sleeper=nothing) -> bool:
        watch = counterpart.CredentialWatch(path, {})
        return asyncio.run(counterpart.wait_newer_credential(watch, job, None, need_exp=True, sleep=sleeper))

    assert waits(_Job(30), sleep)
    assert counterpart.usable_credential(path) == "fresh-token-0123456789"
    counterpart.write_secret(".hpc-bridge/counterpart/credential", "no-expiry-token-0123456789")
    assert not os.path.exists(path + ".exp")                                  # an expiry not known: an old one goes
    assert counterpart.usable_credential(path) == "no-expiry-token-0123456789"
    # review round 1, fix 6: no `.exp` is no proof it is this block's — never usable to --cred-wait-s
    assert counterpart.usable_credential(path, need_exp=True) is None
    assert not waits(_Job(5))                                                 # waited past, until its job ended
    os.remove(path)
    assert not waits(_Job(5))


# ---- the facility stop: drain first, then end() ------------------------------------------------------------------------

def _heard(app: AppCtx, hub: FakeExchange, job: str = "41") -> _Steward:
    box = _box(app)
    s = _Steward(hub, box["mailbox"], job=job, record=stewards.facility_label(box["mailbox"]))
    s.started()
    s.heartbeat()
    return s


async def test_a_facility_stop_drains_then_ends_the_block_through_its_steward(monkeypatch, hub, no_login):
    app = await _mep(monkeypatch, hub, on=True)
    await _yes(app)
    await _landed(app)
    s = _heard(app, hub)
    st = await _stop_endpoint(app)
    assert s.asked == [("end", {})]
    assert st.status == "draining" and st.spend_stopped is not True           # never `down` on a steward's word
    assert st.notice.startswith("END ACCEPTED BY ITS STEWARD")
    assert ("Its steward accepted `end()` for scheduler job 41 and answered `cancelling 41` (first-hand: its `end()` "
            "answer at 20") in st.notice
    assert "the scheduler's accounting follows" in st.notice
    assert "cancelled" not in st.notice.lower()                              # no word the job ended: not first-hand
    assert f"If job 41 is still listed on the facility, the user ends it with {YOURSELF}." in st.notice  # the fallback
    assert "'draining' is final" in st.notice


async def test_a_facility_stop_with_no_drain_or_no_steward_answers_as_today(monkeypatch, hub, no_login):
    off = await _mep(monkeypatch, hub, on=False)
    await _yes(off)
    today = await _stop_endpoint(off)
    assert today.notice.startswith("NO CANCEL WAS ISSUED") and YOURSELF in today.notice
    # the lay-down still out (no answer yet): a queued task would make a replacement block (A4) — no end()
    on = await _mep(monkeypatch, hub, on=True, pending=True)
    await _yes(on)
    await _out(on)
    s = _heard(on, hub)
    held = await _stop_endpoint(on)
    assert s.asked == [] and held.notice.startswith("NO CANCEL WAS ISSUED") and YOURSELF in held.notice
    assert held.status == today.status == "draining"
    # no steward heard: end() goes nowhere, the answer as today
    quiet = await _mep(monkeypatch, hub, on=True)
    await _yes(quiet)
    await _landed(quiet)
    st = await _stop_endpoint(quiet)
    assert st.notice.startswith("NO CANCEL WAS ISSUED") and YOURSELF in st.notice


@pytest.mark.slow
async def test_a_refused_end_changes_nothing_in_the_answer(monkeypatch, hub, no_login):
    app = await _mep(monkeypatch, hub, on=True)
    await _yes(app)
    await _landed(app)
    s = _heard(app, hub)
    hub.dead.add(s.agent)                                                      # it answers nothing in time
    monkeypatch.setattr(stewards, "STOP_END_S", 0.5)
    st = await _stop_endpoint(app)
    assert st.notice.startswith("NO CANCEL WAS ISSUED") and YOURSELF in st.notice


def test_a_facility_block_is_drained_only_when_nothing_of_ours_can_still_be_queued(monkeypatch):
    app = AppCtx(facility=MEPFacility.from_entry(_seed("polaris"), account=ACCOUNT), profile=Profile())
    monkeypatch.setattr(live_work, "unknown_note", lambda a: None)
    block = LeftBlock(endpoint_id="e1", job="41", until=None, left_at=0.0, how="stop")

    def drained(current=block, lost: str = "") -> bool:
        return stopping._facility_drained(app, "e1", current, lost)

    assert drained()
    assert not drained(None) and not drained(lost="a task presumed lost")
    for more in ({"kind": "check"}, {"check_queued": True}, {"held": "its submit got no answer"}):
        assert not drained(dataclasses.replace(block, **more)), more
        app.left_blocks = [dataclasses.replace(block, job="40", **more)]      # a block left earlier, the same words
        assert not drained(), more
        app.left_blocks = [dataclasses.replace(app.left_blocks[0], endpoint_id="e2")]
        assert drained(), more                                                # another endpoint's: not this one's queue
    app.left_blocks = []
    stewards.local(app).sent["e1/41"] = queued = concurrent.futures.Future()
    assert not drained()                                                      # its lay-down is still out
    queued.set_result({})
    assert drained()
    monkeypatch.setattr(live_work, "unknown_note", lambda a: "a batch submit of unknown fate")
    assert not drained()


# ---- a facility pool: its stewards are its stop ------------------------------------------------------------------------

def _facility_campaign(app: AppCtx, *, abort_at: float = 0.0, state: str = "open", blocks_seen=("501",)) -> dict:
    led = ledger_session.ledger_of(app)
    cid = "camp-" + uuid.uuid4().hex[:12]
    led.add_campaign(cid, facility="polaris", endpoint_id=app.state.endpoint_id, scheduler="pbs",
                     session=app.session_token, owner=ledger_session.owner_of(app), uec={"compute": True, "hpcb_pool": 7},
                     uec_hash="h-" + cid, pool={}, terms={}, task_walltime_s=60.0, walltime_s=600.0, max_blocks=2,
                     nodes=1, workers_per_node=1, drain_period_s=300.0, max_idletime_s=120.0,
                     deadline=time.time() + 3600, at_deadline="drain", envelope_id=None, job_id=None, block_request=7)
    led.update_campaign(cid, state=state, abort_at=abort_at, blocks_seen=json.dumps(list(blocks_seen)))
    return led.campaign(cid)


async def test_a_facility_pool_with_a_steward_gets_steward_channel_and_flag_off_or_none_drain_only(monkeypatch, hub,
                                                                                                    no_login):
    app = await _mep(monkeypatch, hub, on=True)
    camp = _facility_campaign(app)
    assert backends.for_campaign(app, camp).why_no_end(app, camp)             # no steward placed: drain-only
    ledger_session.ledger_of(app).add_steward_box("campaign", camp["id"], mailbox=hub.new_mailbox("campaign"),
                                                  why_none=None, exchange=hub.url)
    ch = backends.for_campaign(app, camp)
    assert isinstance(ch, mep_pool.MepPool) and ch.why_no_end(app, camp) is None
    app.stewards = False
    assert backends.for_campaign(app, camp).why_no_end(app, camp)


async def test_a_facility_pools_abort_is_no_longer_refused_and_ends_its_blocks_once_drained(monkeypatch, hub,
                                                                                            no_login):
    app = await _mep(monkeypatch, hub, on=True)
    camp = _facility_campaign(app)
    m = hub.new_mailbox("campaign")
    ledger_session.ledger_of(app).add_steward_box("campaign", camp["id"], mailbox=m, why_none=None, exchange=hub.url)
    s = _Steward(hub, m, job="501", record=camp["id"])
    s.started()
    s.heartbeat()
    first = await work_queue.cancel_campaign(app, camp["id"], "abort")
    assert first.status == "draining" and "Refused" not in first.notice
    assert "not drained" in first.notice and s.asked == []                    # the abort just now: SEND_GRACE_S first
    ledger_session.ledger_of(app).update_campaign(camp["id"], abort_at=time.time() - 2 * mep_pool.MepPool.SEND_GRACE_S)
    again = await work_queue.cancel_campaign(app, camp["id"], "abort")
    assert s.asked == [("end", {})] and again.status == "draining"            # never `down` on stewards' word
    assert ("Its steward accepted `end()` for scheduler job 501 and answered `cancelling 501` (first-hand: its "
            "`end()` answer at") in again.notice and "the scheduler's accounting follows" in again.notice
    assert "If job 501 is still listed on the facility, the user ends it with `qdel 501`." in again.notice
    how = next(b.how_to_end for b in again.blocks_left if b.job_id == "501")
    assert how.startswith("its steward accepted end() and answered `cancelling 501`") and "`qdel 501`" in how
    assert "cancelled scheduler job" not in again.notice                     # no word the job ended: not first-hand
    third = await work_queue.cancel_campaign(app, camp["id"], "abort")             # asked again: never called twice
    assert s.asked == [("end", {})] and third.status == "draining"
    assert ledger_session.ledger_of(app).campaign(camp["id"])["state"] == "aborting"   # closed by its deadline, not by this


async def test_a_closed_facility_pools_abort_still_ends_the_block_its_steward_runs(monkeypatch, hub, no_login):
    """The Anvil live check (2026-12-14): the pool's deadline paused it while its block queued; the block started and
    ran the row, and the row's return closed the campaign (paused past its deadline, nothing out). Every abort after
    found it closed and sent no end(), and the block idled until the facility released it. A closed facility pool's
    abort still goes through its stewards, under the same drained rule, and it stays closed."""
    app = await _mep(monkeypatch, hub, on=True)
    camp = _facility_campaign(app, state="closed")
    m = hub.new_mailbox("campaign")
    ledger_session.ledger_of(app).add_steward_box("campaign", camp["id"], mailbox=m, why_none=None, exchange=hub.url)
    s = _Steward(hub, m, job="501", record=camp["id"])
    s.started()
    s.heartbeat()
    drained = await work_queue.cancel_campaign(app, camp["id"], "drain")
    assert s.asked == [] and drained.status == "draining"                    # a drain sends nothing
    r = await work_queue.cancel_campaign(app, camp["id"], "abort")
    assert s.asked == [("end", {})] and r.status == "draining", r.notice
    assert "answered `cancelling 501`" in r.notice and "Its reservation ended at its deadline." in r.notice
    assert ledger_session.ledger_of(app).campaign(camp["id"])["state"] == "closed"


async def test_an_envelopes_abort_aborts_its_facility_pool_through_its_stewards_and_stays_final(monkeypatch, hub,
                                                                                                 no_login):
    from hpc_bridge.server import _cancel

    app = await _mep(monkeypatch, hub, on=True)
    led = ledger_session.ledger_of(app)
    env = "env-" + uuid.uuid4().hex[:12]
    led.add_envelope(env, facility="polaris", account=ACCOUNT, unit="node-hours", cap=1.0, deadline=time.time() + 3600,
                     approved_by=app.session_token, owner=ledger_session.owner_of(app), endpoint_id=app.state.endpoint_id)
    camp = _facility_campaign(app)
    led.update_campaign(camp["id"], envelope_id=env)
    m = hub.new_mailbox("campaign")
    led.add_steward_box("campaign", camp["id"], mailbox=m, why_none=None, exchange=hub.url)
    r = await _cancel(app, env, "abort")
    assert r.status == "draining" and "an abort cannot be done there" not in r.notice
    assert "until it says down" not in r.notice and "`draining` is final there" in r.notice
    assert led.campaign(camp["id"])["state"] == "aborting"                   # aborted, through its stewards
    app.stewards = False                                                      # no steward channel: drained, as before
    camp2 = _facility_campaign(app)
    led.update_campaign(camp2["id"], envelope_id=env)
    r2 = await _cancel(app, env, "abort")
    assert "an abort cannot be done there" in r2.notice and led.campaign(camp2["id"])["state"] == "paused"


async def test_a_facility_pools_placement_needs_a_landed_lay_down(monkeypatch, hub, no_login):
    app = await _mep(monkeypatch, hub, on=True)
    uec = _compute(app)
    got = await stewards.prepare_pool(app, uec, walltime_s=600)
    assert got is not None and got.placement == stewards.Placement(None, "installing") and hub.box_kinds == {}
    stewards.local(app).landed[app.state.endpoint_id] = time.time() + 96 * 3600
    got = await stewards.prepare_pool(app, uec, walltime_s=600)
    assert got is not None and got.placement.mailbox and hub.box_kinds[got.placement.mailbox] == "campaign"
    stewards.local(app).landed[app.state.endpoint_id] = time.time() + 600       # it would not cover the pool
    got = await stewards.prepare_pool(app, uec, walltime_s=600)
    assert got is not None and got.placement.why_none == "installing"


@pytest.mark.parametrize("proxy", [None, PROXY], ids=["directly", "a proxy"])
async def test_a_facility_pools_wire_carries_its_steward_only_as_an_added_line(monkeypatch, hub, no_login, proxy):
    app = await _mep(monkeypatch, hub, on=True)
    app.facility.node_proxy = proxy
    spec = work_queue.parse_pool({"max_blocks": 1, "walltime": "00:10:00", "task_walltime_s": 60, "account": ACCOUNT})
    bare = mep_pool.fit_facility_pool(app, spec, pool_token=7)
    key = stewards.key_of(MAILBOX, "camp-0123456789ab")
    keyed = mep_pool.fit_facility_pool(app, spec, pool_token=7, steward=key)
    text = stewards.snippet(MAILBOX, "camp-0123456789ab", spec.walltime_s, proxy=proxy)
    assert keyed.wire["worker_init"].startswith(text)
    assert {k: v for k, v in keyed.wire.items() if k != "worker_init"} == {k: v for k, v in bare.wire.items()
                                                                            if k != "worker_init"}
    assert stewards.adds_only_the_steward(app, bare.wire, keyed.wire, text)
