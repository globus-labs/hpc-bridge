"""Round 3 of the review of the scheduler-directive fix (on d22f2a2): what the `-l select=` ban took from a PBS site (a
chunk's resources now go in `select_options`, appended to the job's own select so the node count stays hpc-bridge's), a
Slurm reason read only to its first word and state words read by their first letter, a job's own output files and arrays
that slip past the terms, and an unconfirmed stop that forgot the block a re-bind left in the scheduler.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from hpc_bridge import binding, connect, earlier, stopping
from hpc_bridge.catalog.entry import CatalogEntry, defaults_extra_raw_problems
from hpc_bridge.context import AppCtx, SshLeft
from hpc_bridge.facility.remote import MachineProfile, SlurmFacility, profile_from_catalog_entry
from hpc_bridge.models import FacilityDetails
from hpc_bridge.profile import Profile
from tests.fakes import fake_entry
from tests.support import node_block
from tests.test_batch_phase2a import pbs, world  # noqa: F401 - the fixtures, by name
from tests.test_scheduler_directives import _PBS, _SLURM, _no_login, _refusal


def _directives(details: FacilityDetails) -> list[str]:
    """details= → the session entry → the MachineProfile → the directives of the job a compute block is."""
    from tests.test_resource_templates import _asks

    entry = binding._entry_from_details("mine", details)
    return _asks(SlurmFacility(profile_from_catalog_entry(entry, user="u", account=""), cli=None))


# --- 1. a chunk's resources go in select_options -----------------------------------------------------------------------


@pytest.mark.parametrize(("sel", "cpus", "line"), [
    ("ngpus=4", None, "#PBS -l select=1:ncpus=1:ngpus=4"),
    ("ngpus=4", 64, "#PBS -l select=1:ncpus=64:ngpus=4"),
    ("system=polaris", 32, "#PBS -l select=1:ncpus=32:system=polaris"),
    (":system=polaris:ngpus=4", 32, "#PBS -l select=1:ncpus=32:system=polaris:ngpus=4"),
])
def test_select_options_reach_the_jobs_select_line(sel, cpus, line):
    # the node count is the block's, hpc-bridge's
    assert line in _directives(FacilityDetails(**_PBS, select_options=sel, cpus_per_node=cpus))


def test_no_select_options_add_nothing_to_the_select_line():
    assert "#PBS -l select=1:ncpus=1" in _directives(FacilityDetails(**_PBS))


@pytest.mark.parametrize(("opts", "advice"), [
    ("-l select=1:ngpus=4", "write it as select_options='ngpus=4'"),
    ("#PBS -l select=1:ncpus=64:ngpus=4", "write it as select_options='ngpus=4' and cpus_per_node=64"),
    ("#PBS -l select=1:system=polaris", "write it as select_options='system=polaris'"),
    ("-l select=2:ngpus=4", "write the resources after the chunk as select_options='ngpus=4' (for instance"),
    ("-l select=1:ngpus=2+1:ngpus=4", "write the resources after the chunk as select_options='ngpus=4' (for instance"),
])
def test_a_select_line_is_refused_and_pointed_at_select_options(opts, advice):
    msg = _refusal(opts)
    assert "sets the node count (a select)" in msg and advice in msg
    assert "hpc-bridge writes select=<the block's node count>:ncpus=<cpus_per_node>:<select_options>" in msg


@pytest.mark.parametrize("sel", ["ngpus=4", ":ngpus=4", "system=polaris:ngpus=4", "mem=64gb:host=x0001"])
def test_a_chunk_resource_list_passes(sel):
    from hpc_bridge.catalog.entry import select_options_problem
    assert select_options_problem(sel) is None
    assert binding._entry_from_details("mine", FacilityDetails(**_PBS, select_options=sel)).defaults.select_options == sel


@pytest.mark.parametrize(("sel", "why"), [
    ("select=1:ngpus=4", "a select of its own"), ("2:ngpus=4", "chunk count"), ("ngpus=4+1:ngpus=2", "second chunk"),
    ("ncpus=64", "cpus_per_node"), ("walltime=04:00:00", "the walltime"), ("nodes=2", "the node count"),
    ("place=scatter", "a placement"), ("account=x", "the account"), ("ngpus=4 -A x", "not a chunk resource"),
    ("ngpus=4\n#PBS -A x", "not a chunk resource"), ("", "empty"),
])
def test_select_options_carry_chunk_resources_only(sel, why):
    from hpc_bridge.catalog.entry import select_options_problem
    assert why in (select_options_problem(sel) or "")
    with pytest.raises(ValueError, match="select_options"):
        binding._entry_from_details("mine", FacilityDetails(**_PBS, select_options=sel))


def test_select_options_are_pbs_only():
    with pytest.raises(ValueError, match="select_options is PBS only"):
        binding._entry_from_details("mine", FacilityDetails(**_SLURM, select_options="ngpus=4"))


def test_a_registry_pbs_entry_may_carry_select_options_and_the_ingest_checks_them():
    raw = fake_entry(id="pbsx", facility_key="lab").model_dump(mode="json")
    raw["compute"]["scheduler"] = "pbs"
    raw["defaults"]["select_options"] = "ngpus=4"
    e = CatalogEntry.model_validate(raw)
    assert e.defaults.select_options == "ngpus=4" and e.profile_kwargs()["select_options"] == "ngpus=4"
    assert defaults_extra_raw_problems(raw) == []
    raw["defaults"]["select_options"] = "2:ngpus=4"
    assert CatalogEntry.model_validate(raw).defaults.select_options is None      # read leniently: dropped
    assert any("defaults.select_options starts a chunk count" in p for p in defaults_extra_raw_problems(raw))


async def test_a_cached_select_line_is_offered_back_as_select_options(monkeypatch):
    class _Empty:
        async def get(self, machine_id):
            return None

    from tests.test_scheduler_directives import _connect_app

    monkeypatch.setattr(binding, "make_catalog", lambda: _Empty())
    monkeypatch.setenv("HPC_BRIDGE_SSH_USER", "u")
    binding._facility_store().put("login.example.edu",
                                  {**_PBS, "scheduler_options": "#PBS -l filesystems=home\n-l select=1:ncpus=64:ngpus=4"})
    app = _connect_app(monkeypatch)
    res = await connect._connect_facility(app, "mine", ssh_host="login.example.edu", run_login=_no_login)
    assert res.phase == "proposed_facility_details" and res.proposed_details is not None
    d = res.proposed_details
    assert d.scheduler_options == "#PBS -l filesystems=home" and d.select_options == "ngpus=4" and d.cpus_per_node == 64
    assert "its resources are offered as select_options='ngpus=4' and cpus_per_node=64" in res.notice


# --- 2. a Slurm reason read whole, a state word read whole -------------------------------------------------------------


@pytest.mark.parametrize(("word", "reason", "state"), [
    ("PENDING", "job requeued in held state", "H"), ("PENDING", "JobHoldMaxRequeue", "H"),
    ("REQUEUE_HOLD", "JobHeldUser", "H"), ("RESV_DEL_HOLD", "ReservationDeleted", "H"),
    ("PENDING", "ReqNodeNotAvail, UnavailableNodes:c[1-3]", "P"), ("PENDING", "AssocGrpBillingMinutes", "P"),
    ("PENDING", "QOSNotAllowed", "N"),
])
def test_a_slurm_reason_and_a_state_word_are_read_whole(word, reason, state):
    assert earlier._state(word, reason) == state


# --- 3. the pilot's files and arrays -----------------------------------------------------------------------------------


@pytest.mark.parametrize(("base", "opts", "kind"), [
    (_SLURM, "--output=/scratch/u/%x-%j.out", "the pilot's output file"),
    (_SLURM, "-o /scratch/u/x.out", "the pilot's output file"),
    (_SLURM, "--error=/scratch/u/x.err", "the pilot's error file"),
    (_SLURM, "-e x.err", "the pilot's error file"), (_SLURM, "--out=x", "the pilot's output file"),
    (_SLURM, "--err=x", "the pilot's error file"), (_SLURM, "-vo x", "the pilot's output file"),
    (_SLURM, "--array=0-9", "a job array"), (_SLURM, "-a 0-9", "a job array"), (_PBS, "-J 0-9", "a job array"),
])
def test_the_pilots_files_and_an_array_are_refused(base, opts, kind):
    msg = _refusal(opts, base)
    assert f"sets {kind}" in msg
    if "output" in kind:   # the release and the probe find the pilot by its StdOut (squeue), the output file only
        assert "stop_endpoint could not cancel the pilot" in msg
    elif "error" in kind:  # round 4 #5: the error file is where a dead pilot's reason is read, nothing more
        assert "stop_endpoint could not cancel" not in msg and "reported without that reason" in msg
        assert "no setting that moves that directory" in msg and "GLOBUS_COMPUTE_USER_DIR" not in msg
    else:
        assert "several blocks" in msg


@pytest.mark.parametrize("opts", ["#PBS -o /scratch/u/out.log", "#PBS -e /scratch/u/err.log", "#SBATCH --open-mode=append",
                                  "#SBATCH --export=ALL"])
def test_options_beside_them_pass(opts):
    base = _PBS if opts.startswith("#PBS") else _SLURM
    assert binding._entry_from_details("mine", FacilityDetails(**base, scheduler_options=opts))


# --- 5. only a confirmed release forgets what a re-bind left -------------------------------------------------------------


async def _left(w) -> str:
    """The endpoint a re-bind left a block of the session's running on; the session is bound to it again."""
    await node_block.up(w, walltime="01:00:00")
    eid = w.app.state.endpoint_id
    w.app.ssh_left[eid] = SshLeft(up=True, job=w.app.shapes["compute"].block.driver.native)
    return eid


async def test_an_unconfirmed_stop_keeps_naming_the_left_block_and_a_confirmed_one_forgets_it(pbs, monkeypatch):  # noqa: F811
    eid = await _left(pbs)
    down = node_block.login_down(monkeypatch)                             # nothing confirmed
    res = await stopping._stop_endpoint(pbs.app)
    assert res.status != "down" and eid in pbs.app.ssh_left, res
    down[0] = False
    res = await stopping._stop_endpoint(pbs.app)
    assert res.status == "down" and eid not in pbs.app.ssh_left, res


async def test_a_teardown_forgets_what_a_re_bind_left(world, monkeypatch):  # noqa: F811
    async def ok(*a, **k):
        return None

    async def teardown(eid, *a, **k):
        return "deleted"

    eid = await _left(world)
    world.app.facility.teardown = teardown
    monkeypatch.setattr(stopping, "_teardown_preauth_gate", ok)
    res = await stopping._teardown_endpoint(world.app)
    assert res.status == "down" and eid not in world.app.ssh_left, res


# --- 9. what an endpoint holds is the endpoint's, not this session's ------------------------------------------------------


def test_the_reconnect_note_says_this_endpoints():
    from hpc_bridge.notices.connect import _ssh_left_note

    app = AppCtx(facility=SimpleNamespace(supported_shapes=("login", "compute")), profile=Profile())
    note = _ssh_left_note(app, "eid", SshLeft(up=False, job="0.pbsserver"), same=True)
    assert "this endpoint, which still has work in its scheduler" in note and "0.pbsserver" in note


def test_a_slurm_job_never_asks_for_select_options():
    from tests.test_resource_templates import _asks

    prof = MachineProfile(name="m", endpoint_name="hpc-bridge-m", env_setup="x", interface="ib0", partition="p",
                          account="", worker_init="x", scheduler="slurm", select_options="ngpus=4")
    lines = _asks(SlurmFacility(prof, cli=None))
    assert "#SBATCH --partition=p" in lines and not any("ngpus" in ln or "select" in ln for ln in lines), lines
