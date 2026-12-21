"""A user's agent on 0.1.35, Polaris personal route (PBS), 2026-12-14/15 — three findings, each a failing test first.

1. Whole nodes on PBS hold one host each. PBS counts a node's CPUs as it sees them (Polaris: 64 — 32 cores × 2
   threads; Crux: 256 for 128 cores), so a chunk of the catalog's cores is part of a node to it: `submit_job(nodes=10,
   partition="debug-scaling")` wrote `select=10:ncpus=32` with `place=excl` alone and ran on 5 hosts, each listed twice,
   while the meter charged 10 × walltime. A whole-node PBS request now asks `place=scatter:excl` — each chunk on its
   own host, no other job there — on every path that writes one: a job (arrays too), a swarm, a block of hpc-bridge's
   own template on an SSH route, an SSH handoff's config. Nodes asked are then nodes held, and the node-hour terms
   stay right. The catalog's cores stay the physical count. A slice asks what it asked before (a follow-up of its
   own).
2. A transient "no answer" from the login channel while job.sh is written is `busy` (the same call later, no new yes,
   the reservation released) — never `refused` / `invalid` with "job.sh could not be written" said twice. A write that
   failed for good (no login, a Globus API error, a permission or quota error: review round 1) is a refusal, said once,
   in its own words.
3. A job's and an envelope's stale reading (the login worker down) says how old the ledger's last view is; and a stale
   view never counts one of the envelope's own jobs at less than it can bill, so it never admits past the cap.
"""
from __future__ import annotations

import json
import shutil
from types import SimpleNamespace

import pytest

from hpc_bridge.models import PartitionShape, ShellOutcome
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from tests.fake_sched import FakeSched
from tests.fakes import FakeFacility
from tests.test_batch_phase2a import _app, _confirmed, _submit

_BASH = shutil.which("bash")
pytestmark = [pytest.mark.skipif(_BASH is None, reason="needs bash")]

# Polaris's queues as the catalog says them: whole nodes of 32 cores (PBS counts 64), no charge weights (node-hours)
SCALING = PartitionShape(name="debug-scaling", kind="whole_node", cores=32, memory_gb=512, gpus=4)
# a PBS queue that hands out slices, whose default place is exclusive (a slice must ask to share)
WORKQ = PartitionShape(name="workq", kind="per_core", cores=64, memory_gb=256.0, place="free:shared")
OPENQ = PartitionShape(name="openq", kind="per_core", cores=64, memory_gb=256.0)


def _pbs_heads(text: str) -> list[str]:
    return [ln for ln in text.splitlines() if ln.startswith("#PBS ")]


@pytest.fixture
def polaris(tmp_path):
    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u")
    return SimpleNamespace(tmp=tmp_path, sched=sched,
                           app=_app(tmp_path, sched, scheduler="pbs", partitions=[SCALING, WORKQ, OPENQ]))


# ---- 1. whole nodes: one chunk per host ------------------------------------------------------------------------------

@pytest.mark.slow
@pytest.mark.parametrize("array", [None, "0-3"])
async def test_a_whole_node_multi_node_pbs_job_asks_one_chunk_per_host_and_is_costed_by_its_nodes(polaris, array):
    """BEFORE: `#PBS -l select=10:ncpus=32` and `#PBS -l place=excl` — PBS packed two 32-CPU chunks on each 64-CPU host
    (5 hosts) and the meter charged 10. AFTER: `place=scatter:excl`, so 10 chunks are 10 hosts: the 10 node-hours an
    hour the terms count are what the job holds."""
    kw = {"array": array} if array else {}
    out = await _confirmed(polaris.app, command="hostname", partition="debug-scaling", nodes=10, **kw)
    job = polaris.sched.job(out.job.native_id)
    heads = _pbs_heads(job["script"])
    assert "#PBS -l select=10:ncpus=32" in heads, heads                  # the catalog's cores: the physical count
    assert "#PBS -l place=scatter:excl" in heads, heads                  # each chunk a host of its own
    assert "#PBS -l place=excl" not in heads, heads
    assert out.terms.unit == "node-hours" and out.terms.rate == pytest.approx(10.0), out.terms   # nodes asked = held
    tasks = 4 if array else 1
    assert out.job.worst_case == pytest.approx(10.5 * tasks), out.job                # 10 nodes × (1 h + 3 min) a task
    if array:
        assert "#PBS -J 0-3" in heads, heads


async def test_a_single_whole_node_pbs_job_asks_the_same_placement():
    """One chunk, scattered and exclusive, is one host with no other job on it: the same line for every whole-node job,
    whatever PBS counts as a node's CPUs (the Crux route's script: 128 cores, PBS counts 256)."""
    from hpc_bridge import jobs
    from hpc_bridge.catalog.bundled import BundledCatalog
    from hpc_bridge.facility.remote import profile_from_catalog_entry

    fac = FakeFacility()
    fac.profile = profile_from_catalog_entry((await BundledCatalog().get("crux")).route("personal"), user="x-u",
                                             account="")
    app = AppCtx(facility=fac, profile=Profile())
    spec = jobs.Spec(command="true", session_id="default", account="MyProject", partition="debug", nodes=1,
                     whole_node=True, cores=128, memory_gb=None, gpus=None, walltime_s=3600, tasks=1, throttle=None,
                     array=None, depends=[], rate=1.0, per_task=1.0, worst_case=1.0, basis="", min_charge_h=None,
                     shape=None)
    heads = _pbs_heads(jobs.job_script(app, job_id="job-0123456789ab", envelope_id="env-0123456789ab", spec=spec,
                                       deadline=0.0))
    assert {"#PBS -l select=1:ncpus=128", "#PBS -l place=scatter:excl"} <= set(heads), heads


@pytest.mark.slow
async def test_a_pbs_slice_job_and_block_ask_what_they_asked_before(polaris):
    """Out of this fix (the coordinator's ruling, 2026-12-15): a slice's placement changes how shared nodes are used
    and billed, and needs a live check of its own (vault `Planned/Resource requests.md`). A job's slice asks no place,
    one or several, on a queue whose default place is exclusive or not; a block's slice keeps its own rule (scatter for
    several, `free:shared` where the default place is exclusive); a block whose size the queue decides asks none."""
    from hpc_bridge import resources

    for part, nodes in (("workq", 2), ("workq", 1), ("openq", 2), ("openq", 1)):
        out = await _confirmed(polaris.app, command="hostname", partition=part, nodes=nodes, cores=4,
                               envelope={"cap": 1000})
        heads = _pbs_heads(polaris.sched.job(out.job.native_id)["script"])
        assert f"#PBS -l select={nodes}:ncpus=4" in heads and not [h for h in heads if "place=" in h], heads
    base = {"compute": True, "partition": "workq", "nodes_per_block": 2, "scheduler_options": "#PBS -l x=y"}
    two = {**base, "cores_per_node": 4}
    out = resources.pbs_wire(two, resources.effective(two, WORKQ, channel="ssh", scheduler="pbs"), WORKQ)
    assert out["scheduler_options"] == "#PBS -l x=y\n#PBS -l place=scatter:shared", out          # as on main
    one = {**two, "nodes_per_block": 1}
    out = resources.pbs_wire(one, resources.effective(one, WORKQ, channel="ssh", scheduler="pbs"), WORKQ)
    assert out["scheduler_options"] == "#PBS -l x=y\n#PBS -l place=free:shared", out             # as on main
    plain = {**base, "partition": "anyq"}
    out = resources.pbs_wire(plain, resources.effective(plain, None, channel="ssh", scheduler="pbs"), None)
    assert out["scheduler_options"] == "#PBS -l x=y", out                                        # as on main


def test_a_swarms_pbs_job_asks_one_whole_host_per_chunk(tmp_path):
    """A swarm's request, as the user confirms it and as its script carries it: `select=N` with `place=scatter:excl`
    (it already did; pinned beside the other paths)."""
    from hpc_bridge import swarm, swarm_sched
    from hpc_bridge.models import SwarmTerms

    req = swarm._request_line("pbs", 10, "01:00:00", "debug-scaling", "MyProject")
    assert req.split()[:5] == ["qsub", "-l", "select=10", "-l", "place=scatter:excl"], req
    terms = SwarmTerms(scheduler="pbs", coordinator="agent-a", agents=10, jobs=1, nodes_per_job=10,
                       walltime="01:00:00", queue="debug-scaling", request=req, hours_per_agent=1, deadline_hours=1,
                       cap=10, rate=1, worst_case=10)
    app = SimpleNamespace(facility=SimpleNamespace(profile=SimpleNamespace(scheduler_options="#PBS -l filesystems=home")),
                          scratch_root=str(tmp_path / "scratch"))
    row = {"id": "swm-0123456789ab", "terms": json.dumps(terms.model_dump(mode="json"))}
    heads = _pbs_heads(swarm_sched.job_script(app, row, job_id="job-0123456789ab", envelope_id="env-0123456789ab",
                                              mailbox="0b7c9a52-1d3e-4f60-8a71-92b3c4d5e6f7", deadline_at=2e9))
    assert {"#PBS -l select=10", "#PBS -l place=scatter:excl"} <= set(heads), heads


def _polaris_personal():
    import asyncio

    from hpc_bridge.catalog.bundled import BundledCatalog
    from hpc_bridge.facility.remote import SlurmFacility, profile_from_catalog_entry

    entry = asyncio.run(BundledCatalog().get("polaris")).route("personal")
    fac = SlurmFacility(profile_from_catalog_entry(entry, user="u", account="MyProject"), cli=None)
    fac.takes_resources = True
    return fac


def _rendered(fac, **request) -> dict:
    """The block's provider as the endpoint's manager renders it (its sanitizer, then Jinja), from `dispatch_uec`."""
    import jinja2
    import yaml

    from hpc_bridge.shapes import shape_config
    from tests.test_resource_templates import _sanitize

    tmpl, defaults = fac.config_template(Profile(mode="batch"))
    wire = fac.dispatch_uec({**defaults, **shape_config("compute"), **request})
    env = jinja2.Environment(undefined=jinja2.StrictUndefined)
    return yaml.safe_load(env.from_string(tmpl).render(**_sanitize(wire)))["engine"]["provider"]


def test_an_ssh_multi_node_whole_node_block_asks_one_chunk_per_host_and_its_terms_count_its_nodes():
    """hpc-bridge's own PBS template on an SSH route (Polaris's personal route): parsl writes `select=<nodes>:ncpus=
    <cpus_per_node>` itself and has no placement setting, so the placement rides scheduler_options, after the
    facility's own `filesystems=` line. BEFORE: no place at all — the queue's default placement could pack the chunks.
    AFTER: `place=scatter:excl`; the terms' 10 node-hours an hour are the 10 hosts held."""
    from hpc_bridge import resources

    fac = _polaris_personal()
    p = _rendered(fac, partition="debug-scaling", nodes_per_block=10)
    assert (p["nodes_per_block"], p["cpus_per_node"]) == (10, 32), p                 # select=10:ncpus=32
    assert p["scheduler_options"] == "#PBS -l filesystems=home\n#PBS -l place=scatter:excl", p
    size = fac.block_size({"compute": True, "partition": "debug-scaling", "nodes_per_block": 10})
    assert resources.rate_of(size, SCALING, "pbs")[:2] == (10.0, "node-hours")
    one = _rendered(fac, partition="debug")
    assert one["scheduler_options"] == "#PBS -l filesystems=home\n#PBS -l place=scatter:excl", one   # one host, alone


def test_parsl_writes_the_scattered_select_into_the_submit_script(tmp_path, monkeypatch):
    """Through parsl itself where it is importable (the locked version): its script carries the select, then the
    placement among the template's lines."""
    from tests.test_resource_templates import _parsl_script

    _cmd, script, launcher = _parsl_script(_polaris_personal(), tmp_path, monkeypatch, partition="debug-scaling",
                                           nodes_per_block=10)
    assert "#PBS -l select=10:ncpus=32" in script and "#PBS -l place=scatter:excl" in script, script
    assert launcher == "SimpleLauncher"



async def test_an_ssh_pbs_handoffs_config_asks_one_chunk_per_host_too(tmp_path):
    """export_handoff on an SSH route: the consumer's pool renders hpc-bridge's own PBS template from the record's config
    (sent as it is, no wire mapping), so the config carries the placement itself — BEFORE none, and parsl's
    `select=<nodes>:ncpus=…` could share a host among the chunks while the terms counted every node. The terms are
    unchanged: N whole nodes, N node-hours an hour."""
    from tests.test_handoff_phase2b import _export, _ssh_app

    app = _ssh_app(tmp_path, scheduler="pbs", partitions=(SCALING,))
    uec = {"partition": "debug-scaling", "walltime": "00:30:00", "nodes_per_block": 4, "max_blocks": 1}
    ask = await _export(app, uec)
    assert ask.phase == "needs_confirmation", ask
    assert ask.user_endpoint_config["scheduler_options"].endswith("#PBS -l place=scatter:excl"), ask.user_endpoint_config
    assert ask.terms.nodes_per_block == 4 and ask.terms.unit == "node-hours" and ask.terms.rate == pytest.approx(4.0)
    slurm = _ssh_app(tmp_path / "s", partitions=(PartitionShape(name="main", kind="whole_node", cores=4,
                                                                  billing={"cpu": 1.0}),))
    out = await _export(slurm, {"partition": "main", "walltime": "00:30:00", "nodes_per_block": 2, "max_blocks": 1})
    assert "place=" not in str(out.user_endpoint_config.get("scheduler_options") or ""), out   # Slurm: untouched

# ---- 2. a write the login channel did not answer is `busy`; one that failed is a refusal ------------------------------

def _no_answers() -> dict:
    """What a write gets back when the login channel gave NO answer — the same call later may get one."""
    from hpc_bridge import dispatch
    from hpc_bridge.notices.outcomes import _busy_session_outcome

    return {
        "cold": ShellOutcome(phase="cold_start", block_state="cold", notice="the login shape is still warming"),
        "running": ShellOutcome(phase="running", block_state="warm", task_id="t-0001",
                                notice="still running past the sync-wait", stdout="partial out"),
        "timeout": dispatch.failure_outcome(TimeoutError(), "warm"),                    # failed, exit 124
        "busy session": _busy_session_outcome("t-0002", "login", "_hpcb-internal", internal=True),
        "raised timeout": TimeoutError("the login worker did not answer in time"),
        "lost worker": dispatch.failure_outcome(_task_failed(
            "parsl.executors.high_throughput.errors.WorkerLost: Task failure due to loss of worker 0 on host login1"),
            "warm"),
    }


def _task_failed(last_line: str):
    """A TaskExecutionFailed as the SDK raises it: the remote traceback, then whatever help it appends after it (its
    serialization and WorkerLost help, for a line that names either)."""
    from globus_compute_sdk.errors import TaskExecutionFailed

    return TaskExecutionFailed("Traceback (most recent call last):\n  File \"/x/shell.py\", line 1, in run\n"
                               f"    raise it\n{last_line}")


def _failures() -> dict:
    """What a write gets back when the channel answered with a failure waiting will not clear: (the answer, the words
    the refusal must carry, its reason)."""
    from globus_compute_sdk.errors import TaskExecutionFailed

    from hpc_bridge import dispatch
    from hpc_bridge.login import NO_LOGIN
    from tests.test_login_expired import _dead_refresh, _response

    forbidden = __import__("globus_sdk").GlobusAPIError(_response(
        "POST", "https://compute.api.globus.org/v3/endpoints/x/submit", 403,
        {"code": "FORBIDDEN", "message": "endpoint is not owned by you"}, "Forbidden"))
    return {
        "no login": (ShellOutcome(phase="failed", block_state="warm", notice=NO_LOGIN), "call authenticate()",
                     "no_login"),
        "login expired": (dispatch.failure_outcome(_dead_refresh(), "warm"), "authenticate(force=True)", "no_login"),
        "403": (dispatch.failure_outcome(forbidden, "warm"), "endpoint is not owned by you", "invalid"),
        "task failed": (dispatch.failure_outcome(TaskExecutionFailed("Traceback: OSError: disk gone"), "warm"),
                        "OSError: disk gone", "invalid"),
        "raised": (RuntimeError("no login-shape channel"), "no login-shape channel", "invalid"),
        "raised expired": (_dead_refresh(), "authenticate(force=True)", "no_login"),
        "traceback": (dispatch.failure_outcome(_task_failed("_pickle.PicklingError: cannot pickle '_thread.lock'"),
                                               "warm"), "_pickle.PicklingError: cannot pickle", "invalid"),
    }


def _silent_write(monkeypatch, answer):
    """The login channel answers every command but the one that writes job.sh as it does; that one gets `answer`."""
    from hpc_bridge import jobs

    real = jobs._login

    async def login(app, cmd):
        if "HPCB_JOB_SH" in cmd:
            if isinstance(answer, BaseException):
                raise answer
            return answer
        return await real(app, cmd)

    monkeypatch.setattr(jobs, "_login", login)
    return real


@pytest.mark.slow
@pytest.mark.parametrize("silence", ["cold", "running", "timeout", "busy session", "raised timeout", "lost worker"])
async def test_a_write_the_login_channel_did_not_answer_is_busy_and_the_same_call_submits_later(polaris, monkeypatch,
                                                                                                silence):
    """BEFORE: refused / invalid, "job.sh could not be written: job.sh could not be written: no answer". AFTER: busy
    (login_channel_busy), the reservation released, the yes kept on the open envelope: the same call submits once the
    channel answers — with no new yes. The output the channel did return is said."""
    from hpc_bridge import jobs

    asked = await _submit(polaris.app, command="hostname", partition="debug-scaling")
    assert asked.phase == "needs_confirmation", asked
    answer = _no_answers()[silence]
    real = _silent_write(monkeypatch, answer)
    yes = await _submit(polaris.app, command="hostname", partition="debug-scaling", confirm_spend=True)
    assert yes.phase == "busy" and yes.reason == "login_channel_busy", yes
    notice = yes.notice or ""
    # it says the channel gave no answer, naming hpc-bridge's login channel once (the follow-up PR's review round 1, D2)
    assert any(w in notice for w in ("did not answer", "has not answered", "timed out")), notice
    assert notice.count("hpc-bridge's login channel") == 1 and "no new yes is needed" in notice, notice
    assert "could not be written: job.sh could not be written" not in notice, notice
    if silence == "running":
        assert "partial out" in notice, notice                                  # what it did say
    if silence == "lost worker":   # the line that says it — never the SDK's help appended after the traceback
        assert "WorkerLost: Task failure due to loss of worker 0" in notice, notice
        assert "Python version mismatch" not in notice and "serialization" not in notice, notice
    assert polaris.sched.calls("qsub") == []
    led = polaris.app.ledger
    assert [j["state"] for j in led.jobs()] == ["refused"], led.jobs()          # the reservation released
    assert [e["state"] for e in led.envelopes()] == ["open"]                    # the yes stays on it
    monkeypatch.setattr(jobs, "_login", real)
    again = await _submit(polaris.app, command="hostname", partition="debug-scaling")   # no confirm_spend
    assert again.phase in ("queued", "running"), again
    assert len(polaris.sched.calls("qsub")) == 1


@pytest.mark.slow
@pytest.mark.parametrize("failure", ["no login", "login expired", "403", "task failed", "raised", "raised expired",
                                     "traceback"])
async def test_a_write_that_failed_for_good_is_a_refusal_in_its_own_words_never_busy(polaris, monkeypatch, failure):
    """Review round 1 (a reviewer's probe): every non-complete outcome had become busy — no login stored, a login
    Globus will not renew, a 403, a task that failed to execute — and the 403's own text was lost. Waiting clears none
    of them, so an open envelope's next job met the same `busy` every time. AFTER: refused, once, in their own words
    (a login's with how to sign in, reason `no_login`, as open_swarm's); the same call again is refused again, never
    admitted. A traceback is quoted by its exception line, never by the SDK's help appended after it (round 2)."""
    await _confirmed(polaris.app, command="hostname", partition="debug-scaling", envelope={"cap": 10})
    answer, words, reason = _failures()[failure]
    _silent_write(monkeypatch, answer)
    for _ in range(2):
        out = await _submit(polaris.app, command="hostname", partition="debug-scaling")
        notice = out.notice or ""
        assert out.phase == "refused" and out.reason == reason, out
        assert words in notice and notice.count("job.sh could not be written") == 1, notice
        assert "PicklingError" not in notice or "serialization strategy" not in notice, notice
    assert len(polaris.sched.calls("qsub")) == 1                                # only the first job's
    assert all(j["state"] != "reserved" for j in polaris.app.ledger.jobs())


@pytest.mark.slow
async def test_a_write_that_answers_why_it_failed_stays_a_refusal_said_once(polaris, monkeypatch):
    await _confirmed(polaris.app, command="hostname", partition="debug-scaling", envelope={"cap": 10})
    _silent_write(monkeypatch, ShellOutcome(phase="complete", block_state="warm", exit_code=0,
                                            stdout="HPCB_WRITE_FAILED cannot create /scratch/jobs/job-x\n"))
    out = await _submit(polaris.app, command="hostname", partition="debug-scaling")
    assert out.phase == "refused", out
    notice = out.notice or ""
    assert notice.count("job.sh could not be written") == 1 and "cannot create /scratch/jobs/job-x" in notice, notice
    assert len(polaris.sched.calls("qsub")) == 1                                # only the first job's
    _silent_write(monkeypatch, ShellOutcome(phase="complete", block_state="warm", exit_code=1,
                                            stderr_snippet="mkdir: Disk quota exceeded"))
    out = await _submit(polaris.app, command="hostname", partition="debug-scaling")
    assert out.phase == "refused" and "Disk quota exceeded" in (out.notice or ""), out
    assert (out.notice or "").count("job.sh could not be written") == 1, out.notice


@pytest.mark.skipif(__import__("os").geteuid() == 0, reason="root writes anywhere")
async def test_a_write_into_an_unwritable_job_dir_says_why_never_that_job_sh_exists(polaris):
    """Review round 1 (finding 2, pre-existing): `( set -C; … ) 2>/dev/null || echo HPCB_JOB_EXISTS` threw the shell's
    error away, so a permission or quota failure read as "job.sh … exists". AFTER: HPCB_WRITE_FAILED with the shell's
    own message; "exists" only when job.sh is there."""
    import os

    from hpc_bridge import jobs

    jid = "job-0123456789ab"
    d = jobs.job_dir(polaris.app, jid)
    os.makedirs(d)
    os.chmod(d, 0o500)
    try:
        with pytest.raises(jobs.JobRefusal) as got:
            await jobs.write_job_script(polaris.app, jid, "#!/bin/bash\necho hi\n")
    finally:
        os.chmod(d, 0o700)
    said = str(got.value)
    assert not isinstance(got.value, jobs.LoginUnanswered), said
    assert "exists" not in said and "Permission denied" in said, said
    assert said.count("job.sh could not be written") == 1, said
    (__import__("pathlib").Path(d) / "job.sh").write_text("#!/bin/bash\n")       # one there already: it exists
    with pytest.raises(jobs.JobRefusal) as got:
        await jobs.write_job_script(polaris.app, jid, "#!/bin/bash\necho hi\n")
    assert "exists" in str(got.value), got.value


async def test_a_write_the_disk_cut_short_says_why_and_leaves_no_partial_script(polaris, tmp_path, monkeypatch):
    """Review round 2: with `set -C` the exclusive create succeeds, then a full disk or quota fails the write — job.sh
    is there, partial, so "exists" had answered ("… exists (a job's script is written once and never replaced)"), and
    the partial file stayed. AFTER: "exists" only on bash's own noclobber refusal (the pre-check already rules out a
    file there before); any other failure is HPCB_WRITE_FAILED with what the shell said, and the partial job.sh this
    write made is removed. The stand-in: a `base64` on PATH that writes part of the script, then fails."""
    import os
    import subprocess

    from hpc_bridge import jobs

    shim = tmp_path / "shim"
    shim.mkdir()
    (shim / "base64").write_text("#!/bin/bash\ncat >/dev/null\nprintf '#!/bin/bash\\n#PB'\n"
                                 "echo 'base64: write error: No space left on device' >&2\nexit 1\n")
    (shim / "base64").chmod(0o755)

    async def login(app, cmd):
        env = {**os.environ, "PATH": f"{shim}:{os.environ['PATH']}"}
        p = subprocess.run([_BASH, "-c", cmd], capture_output=True, text=True, env=env)
        return ShellOutcome(phase="complete", block_state="warm", exit_code=p.returncode, stdout=p.stdout,
                            stderr_snippet=p.stderr)

    monkeypatch.setattr(jobs, "_login", login)
    jid = "job-0123456789ac"
    with pytest.raises(jobs.JobRefusal) as got:
        await jobs.write_job_script(polaris.app, jid, "#!/bin/bash\necho hi\n")
    said = str(got.value)
    assert "No space left on device" in said and "exists" not in said, said
    assert not (__import__("pathlib").Path(jobs.job_dir(polaris.app, jid)) / "job.sh").exists()   # nothing partial


def _no_login_anywhere(monkeypatch, answer):
    """Every command hpc-bridge sends on the login channel meets `answer` (no Globus login works)."""
    from hpc_bridge import jobs

    async def login(app, cmd):
        if isinstance(answer, BaseException):
            raise answer
        return answer

    monkeypatch.setattr(jobs, "_login", login)


def _logins() -> dict:
    from hpc_bridge import dispatch
    from hpc_bridge.login import NO_LOGIN
    from tests.test_login_expired import _dead_refresh

    return {"no login": (ShellOutcome(phase="failed", block_state="warm", notice=NO_LOGIN), "call authenticate()"),
            "expired": (dispatch.failure_outcome(_dead_refresh(), "warm"), "authenticate(force=True)")}


@pytest.mark.slow
@pytest.mark.parametrize("which", ["no login", "expired"])
async def test_no_login_is_one_refusal_at_the_ask_the_yes_and_a_later_job(polaris, monkeypatch, which):
    """Review round 2: with no Globus login, an envelope's first job read the meter, the read failed on the login, and
    the yes answered busy / meter_unread ("If it keeps answering this, the accounting is down") while a later job of
    the same envelope answered refused. AFTER: every meter read and every write that meets it answers the same —
    refused, reason `no_login` (open_swarm's name for it), saying how to sign in; never busy."""
    answer, words = _logins()[which]
    _no_login_anywhere(monkeypatch, answer)
    for confirm in (False, True):   # the ask, and the yes: nothing is opened
        out = await _submit(polaris.app, command="hostname", partition="debug-scaling", confirm_spend=confirm)
        assert out.phase == "refused" and out.reason == "no_login" and words in (out.notice or ""), out
    assert polaris.app.ledger is None or polaris.app.ledger.envelopes() == []
    monkeypatch.undo()
    first = await _confirmed(polaris.app, command="hostname", partition="debug-scaling", envelope={"cap": 10})
    _no_login_anywhere(monkeypatch, answer)   # the login goes while the envelope is open
    out = await _submit(polaris.app, command="hostname", partition="debug-scaling")
    notice = out.notice or ""
    assert out.phase == "refused" and out.reason == "no_login" and words in notice, out
    assert first.envelope.envelope_id in notice and "no new yes is needed" in notice, notice
    assert len(polaris.sched.calls("qsub")) == 1


@pytest.mark.parametrize("which", ["no login", "expired"])
async def test_no_login_refuses_open_campaign_too(tmp_path, monkeypatch, which):
    from tests.test_campaign_phase3a import _open, _opened, _world

    answer, words = _logins()[which]
    w = _world(tmp_path)
    _no_login_anywhere(monkeypatch, answer)
    for confirm in (False, True):
        out = await _open(w.app, confirm_spend=confirm)
        assert out.phase == "refused" and out.reason == "no_login" and words in (out.notice or ""), out
    monkeypatch.undo()
    await _opened(w.app)                        # an envelope open, read once
    _no_login_anywhere(monkeypatch, answer)
    out = await _open(w.app)
    assert out.phase == "refused" and out.reason == "no_login" and words in (out.notice or ""), out


# ---- 3. a stale reading says its age, and never admits past the cap --------------------------------------------------

def _login_down(monkeypatch):
    """The login worker down: every scheduler read hpc-bridge sends fails before it runs."""
    from hpc_bridge import jobs

    async def login(app, cmd):
        raise RuntimeError("the login worker is down")

    monkeypatch.setattr(jobs, "_login", login)


@pytest.mark.slow
async def test_a_stale_job_and_envelope_reading_says_how_old_the_ledgers_last_view_is(polaris, monkeypatch):
    from hpc_bridge import jobs, server

    out = await _confirmed(polaris.app, command="hostname", partition="debug-scaling", envelope={"cap": 10})
    jid, eid = out.job.job_id, out.envelope.envelope_id
    read = await server._status(polaris.app, jid)
    assert "Not read just now" not in (read.notice or ""), read.notice
    led = polaris.app.ledger
    assert led.job(jid)["meter_source"] not in ("missing", "squeue", "none"), led.job(jid)
    then = jobs._now() - (3600 + 24 * 60 + 5)
    led.update_job(jid, metered_at=then)
    led.update_envelope(eid, metered_at=then)
    _login_down(monkeypatch)
    st = await server._status(polaris.app, jid)
    assert "Not read just now" in (st.notice or "") and "last read 1 h 24 m ago" in (st.notice or ""), st.notice
    env = await server._status(polaris.app, eid)
    assert "Not read just now" in (env.notice or "") and "last read 1 h 24 m ago" in (env.notice or ""), env.notice


def test_the_age_is_said_in_plain_units():
    from hpc_bridge import jobs

    assert jobs._last_read(None, 100.0) == "nothing has read it yet"
    assert jobs._last_read(100.0, 145.0) == "last read 45 s ago"
    assert jobs._last_read(100.0, 100.0 + 12 * 60 + 9) == "last read 12 m ago"
    assert jobs._last_read(100.0, 100.0 + 3600 + 24 * 60) == "last read 1 h 24 m ago"
    assert jobs._last_read(100.0, 100.0 + 2 * 86400 + 3 * 3600 + 59) == "last read 2 d 3 h ago"


@pytest.mark.slow
async def test_a_stale_reading_never_counts_the_envelopes_own_running_job_below_what_it_can_bill(polaris, monkeypatch):
    """The last view read one job RUNNING, half charged; then the login worker went down, and the job ended unread. Its
    hold stays charged + what it can still bill (its whole walltime's worth), so a second job that fits only if the
    first's remaining hour were dropped is not admitted: the stale view never admits past the cap."""
    from hpc_bridge import jobs, server

    first = await _confirmed(polaris.app, command="sleep 3600", partition="debug-scaling", nodes=2,
                             walltime="02:00:00", envelope={"cap": 5})        # 2 nodes × (2 h + 3 min) = 4.1 of 5
    eid = first.envelope.envelope_id
    native = first.job.native_id
    polaris.sched.set(native, state="RUNNING", start_time=jobs._now() - 3600)        # one of its two hours used
    read = await server._status(polaris.app, first.job.job_id)
    assert read.job.charged == pytest.approx(2.0, abs=0.05) and read.job.state == "RUNNING", read.job
    polaris.sched.set(native, state="COMPLETED", end_time=jobs._now())               # it ends, unread
    _login_down(monkeypatch)
    held = jobs.envelope_info(polaris.app, polaris.app.ledger.envelope(eid))
    assert held.spent + held.committed == pytest.approx(4.1, abs=0.05), held          # never less than it can bill
    out = await _submit(polaris.app, command="hostname", partition="debug-scaling", walltime="02:00:00")   # needs 2
    # not admitted. It would fit only at the unread job's last charge, so the answer is #372's for that case
    # (`jobs._fits_at_last_charge`): busy, meter_unread, the yes kept — a reading that finds the first job ended makes
    # room — never envelope_exhausted, and never admitted past the cap (train 2026-12-16)
    assert out.phase == "busy" and out.reason == "meter_unread", out
    assert len(polaris.sched.calls("qsub")) == 1
