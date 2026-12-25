"""Round 4 of the review of the scheduler-directive fix (on 117afe2): a select line's other resources lost by the advice
and the cached conversion, PBS-only advice on Slurm, the error file's refusal giving the output file's reason, and nits;
and the state of an earlier session's block job, in its scheduler's own words.
New names are imported inside the tests, so each fails on its own against the round-3 code.
"""
from __future__ import annotations

import pytest

from hpc_bridge import binding, connect, earlier
from hpc_bridge.models import FacilityDetails
from hpc_bridge.notices.earlier import _earlier_job_words
from tests.fakes import fake_entry, fake_mep_entry
from tests.test_scheduler_directives import _PBS, _SLURM, _no_login, _refusal
from tests.test_scheduler_directives_r3 import _directives

# --- 1. an earlier session's block job is named in its scheduler's words -------------------------------------------------


@pytest.mark.parametrize(("word", "reason", "state"), [
    ("RUNNING", "None", "R"), ("RESIZING", "None", "R"), ("PENDING", "Priority", "P"), ("CONFIGURING", "None", "C"),
    ("SUSPENDED", "None", "S"), ("REQUEUED", "None", "P"), ("PENDING", "JobHeldUser", "H"),
    ("REQUEUE_HOLD", "None", "H"), ("SPECIAL_EXIT", "None", "H"), ("PENDING", "launch failed requeued held", "H"),
    ("PENDING", "PartitionTimeLimit", "N"), ("PENDING", "QOSMaxJobsPerUserLimit", "P"),
    ("Q", "", "Q"), ("W", "", "W"), ("H", "held", "H"), ("Q", "Can Never Run: no such chunk", "N"),
])
def test_a_job_s_state_is_running_held_never_as_submitted_or_waiting(word, reason, state):
    assert earlier._state(word, reason) == state


def test_a_job_is_named_with_its_state_and_why_it_waits():
    # review r4 #1 (seen_words.py): a Slurm job was named "PBS state P: see qstat" on a Slurm site
    slurm = _earlier_job_words((("57", "P", "Priority", "PENDING"), ("58", "C", "None", "CONFIGURING"),
                                ("59", "S", "None", "SUSPENDED")))
    assert slurm == "block jobs 57 (PENDING, reason 'Priority'), 58 (CONFIGURING) and 59 (SUSPENDED)"
    pbs = _earlier_job_words((("7.pbs", "Q", "", "Q"), ("8.pbs", "W", "", "W")))
    assert pbs == "block jobs 7.pbs (queued) and 8.pbs (waiting for its start time)"


# --- 3. a select line's other resources are kept, and said so -----------------------------------------------------------


@pytest.mark.parametrize(("line", "options", "rest"), [
    ("#PBS -l select=1:ngpus=4,filesystems=home:eagle", "ngpus=4", "#PBS -l filesystems=home:eagle"),
    ("-l select=1:system=polaris -l filesystems=home:eagle", "system=polaris", "#PBS -l filesystems=home:eagle"),
    ("#PBS -l select=1:ngpus=4 -l filesystems=home", "ngpus=4", "#PBS -l filesystems=home"),
    ("#PBS -l filesystems=home,select=1:ngpus=4", "ngpus=4", "#PBS -l filesystems=home"),
    ("#PBS -lselect=1:ngpus=4,filesystems=home -m abe", "ngpus=4", "#PBS -l filesystems=home -m abe"),
])
def test_the_refusal_keeps_the_lines_other_resources(line, options, rest):
    # review r4 #3 (sel_probe.py): "write it as select_options='ngpus=4'" lost filesystems= (a Polaris hook holds it)
    msg = _refusal(line)
    assert f"write it as select_options={options!r}" in msg
    assert f"keep the line's other resources as {rest!r} in scheduler_options" in msg
    # …and what it says is accepted, and the job asks for the same chunk with the rest beside it
    d = FacilityDetails(**_PBS, scheduler_options=rest, select_options=options)
    assert binding._entry_from_details("mine", d).compute.scheduler_options == rest
    assert {rest, f"#PBS -l select=1:ncpus=1:{options}"} <= set(_directives(d))


@pytest.mark.parametrize("line", ["#PBS -l select=1:ncpus=64:ngpus=4,walltime=01:00:00",
                                  "#PBS -l select=1:ngpus=4 -l select=1:ngpus=2"])
def test_a_rest_that_sets_a_term_gets_no_conversion(line):
    from hpc_bridge.catalog.entry import select_advice

    assert select_advice(line) is None
    assert "write the resources after the chunk as select_options='ngpus=4' (for instance" in _refusal(line)
    d, dropped = binding._accepted_details(FacilityDetails(**_PBS, scheduler_options=line))
    assert d.scheduler_options is None and d.select_options is None and len(dropped) == 1


@pytest.mark.parametrize(("line", "rest"), [
    ("#PBS -l select=1:ngpus=4,filesystems=home:eagle", "#PBS -l filesystems=home:eagle"),
    ("-l select=1:system=polaris -l filesystems=home:eagle", "#PBS -l filesystems=home:eagle"),
])
def test_the_cached_conversion_keeps_the_lines_other_resources(line, rest):
    d, dropped = binding._accepted_details(FacilityDetails(**_PBS, scheduler_options=line))
    assert d.scheduler_options == rest and d.select_options in ("ngpus=4", "system=polaris")
    assert any(f"the line's other resources are kept as {rest!r}" in why for why in dropped)
    assert binding._entry_from_details("mine", d)          # the proposal is a configuration the connect accepts


async def test_a_cached_select_line_with_filesystems_is_proposed_with_both(monkeypatch):
    class _Empty:
        async def get(self, machine_id):
            return None

    from tests.test_scheduler_directives import _connect_app

    monkeypatch.setattr(binding, "make_catalog", lambda: _Empty())
    monkeypatch.setenv("HPC_BRIDGE_SSH_USER", "u")
    binding._facility_store().put("login.example.edu",
                                  {**_PBS, "scheduler_options": "#PBS -l select=1:ngpus=4,filesystems=home:eagle"})
    app = _connect_app(monkeypatch)
    res = await connect._connect_facility(app, "mine", ssh_host="login.example.edu", run_login=_no_login)
    assert res.phase == "proposed_facility_details" and res.proposed_details is not None
    d = res.proposed_details
    assert d.scheduler_options == "#PBS -l filesystems=home:eagle" and d.select_options == "ngpus=4"
    assert "its resources are offered as select_options='ngpus=4'" in res.notice
    assert "the line's other resources are kept as '#PBS -l filesystems=home:eagle'" in res.notice


# --- 4. on Slurm a select gets Slurm's advice ---------------------------------------------------------------------------


@pytest.mark.parametrize(("opts", "gpus"), [("#PBS -l select=1:ngpus=4", "4"),
                                            ("#PBS -l select=1:system=x", "<n>")])
def test_a_slurm_facility_is_pointed_at_the_gpus_argument_not_select_options(opts, gpus):
    # review r4 #4 (slurm_select.py): "write it as select_options='ngpus=4'", which is then refused as PBS only; since
    # resource requests (review round 1) a Slurm block's GPUs are ensure_endpoint_up(gpus=…), never a directive
    msg = _refusal(opts, _SLURM)
    assert f"ensure_endpoint_up(gpus={gpus})" in msg and "select_options is PBS only" in msg
    assert "write it as select_options" not in msg and "writes the block's own select" not in msg
    with pytest.raises(binding.TermsDirectiveError, match="the block's size"):
        binding._entry_from_details("mine", FacilityDetails(**_SLURM, scheduler_options="#SBATCH --gres=gpu:4"))


# --- 5. the error file's refusal and the cached record's reason ---------------------------------------------------------


def test_a_cached_error_file_line_names_its_own_reason():
    d, dropped = binding._accepted_details(FacilityDetails(**_SLURM, scheduler_options="#SBATCH -e /scratch/x.err"))
    assert d.scheduler_options is None and len(dropped) == 1
    assert "it sets the job's error file: a job's errors go into its one output file" in dropped[0]
    d, dropped = binding._accepted_details(FacilityDetails(**_SLURM, scheduler_options="#SBATCH -o /scratch/x.out"))
    assert "it sets the job's output file: hpc-bridge gives sbatch the output file of each job it submits" in dropped[0]


# --- 7-9. nits ----------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("which", ["slurm", "mep"])
def test_the_ingest_refuses_select_options_where_nothing_renders_them(which):
    # review r4 #8: a Slurm or facility-endpoint entry's select_options would be published only to be ignored
    from hpc_bridge.catalog.entry import defaults_extra_raw_problems

    raw = (fake_entry(id="x", facility_key="lab") if which == "slurm" else fake_mep_entry()).model_dump(mode="json")
    if which == "mep":
        raw["compute"]["scheduler"] = "pbs"
    raw["defaults"]["select_options"] = "ngpus=4"
    assert any("defaults.select_options is for an SSH entry on PBS" in p for p in defaults_extra_raw_problems(raw))
    pbs = fake_entry(id="y", facility_key="lab").model_dump(mode="json")
    pbs["compute"]["scheduler"] = "pbs"
    pbs["defaults"]["select_options"] = "ngpus=4"
    assert defaults_extra_raw_problems(pbs) == []


def test_advice_for_a_chunk_without_ncpus_names_cpus_per_node():
    # review r4 #9: without it the block's chunk is select=1:ncpus=1:ngpus=4 (one core, on a shared-node site)
    msg = _refusal("-l select=1:ngpus=4")
    assert "write it as select_options='ngpus=4', with cpus_per_node=<the cores per node> if it is not set" in msg
    assert "(without it the block's chunk asks for ncpus=1)" in msg
    # the block's job script writes its own select after the facility's lines (sched_jobs.job_header)
    assert "hpc-bridge writes the block's own select=<nodes>:ncpus=… after the scheduler_options lines" in msg
    assert "parsl" not in msg
    assert "cpus_per_node=<the cores" not in _refusal("#PBS -l select=1:ncpus=64:ngpus=4")
