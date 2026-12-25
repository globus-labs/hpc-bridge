"""Round 5 of the review of the scheduler-directive fix (on ad664ce): the Slurm GPU advice that lost the line's ngpus, and
a foreign directive on PBS refused for a term it does not set.
"""
from __future__ import annotations

import pytest

from hpc_bridge import binding
from hpc_bridge.catalog.entry import defaults_extra_raw_problems
from hpc_bridge.models import FacilityDetails
from tests.fakes import fake_entry
from tests.test_scheduler_directives import _PBS, _SLURM, _refusal

# --- N4. the Slurm GPU advice reads the line's own ngpus -----------------------------------------------------------------


@pytest.mark.parametrize("opts", ["#PBS -l select=2:ngpus=4", "#PBS -l select=1:ngpus=4,walltime=01:00:00",
                                  "#PBS -l select=1:ngpus=4+1:ngpus=4", "#PBS -l select=1:ncpus=8:ngpus=4"])
def test_the_slurm_gpu_advice_keeps_the_lines_ngpus(opts):
    msg = _refusal(opts, _SLURM)
    assert "ensure_endpoint_up(gpus=4)" in msg and "gpus=<n>" not in msg


# --- 6a. a foreign directive on PBS is refused as what it is -----------------------------------------------------------


@pytest.mark.parametrize("opts", ["#SBATCH --output=/x", "#SBATCH -a 0-3", "#SBATCH -A proj", "#BSUB -q gpu"])
def test_a_foreign_directive_on_pbs_is_not_a_directive_there(opts):
    # qsub reads #PBS alone: an #SBATCH line sets nothing there — it is refused as not this scheduler's directive
    msg = _refusal(opts, _PBS)
    assert "is not a #PBS directive or a plain comment" in msg and "scheduler_options sets" not in msg


@pytest.mark.parametrize(("opts", "kind"), [("#PBS -J 0-3", "a job array"), ("#SLURM --account=x", "the account"),
                                            ("#PBS -A x", "the account")])
def test_a_foreign_directive_sbatch_reads_is_still_refused_for_its_term(opts, kind):
    assert f"scheduler_options sets {kind}" in _refusal(opts, _SLURM)              # sbatch translates or reads these
    assert "scheduler_options sets the account" in _refusal("#PBS-Afoo", _PBS)  # qsub reads its own word unspaced


def test_the_ingest_names_a_foreign_directive_on_pbs_as_such():
    raw = fake_entry(id="pbsx", facility_key="lab").model_dump(mode="json")
    raw["compute"]["scheduler"] = "pbs"
    raw["compute"]["scheduler_options"] = "#SBATCH -A proj"
    problems = defaults_extra_raw_problems(raw)
    assert any("is not a #PBS directive or a plain comment" in p for p in problems)
    assert not any("sets the account" in p for p in problems)
    raw["compute"]["scheduler"] = "slurm"
    raw["compute"]["scheduler_options"] = "#PBS -A proj"                               # sbatch translates it
    assert any("sets the account or the partition/queue" in p for p in defaults_extra_raw_problems(raw))


def test_a_cached_foreign_directive_on_pbs_is_dropped_as_not_this_schedulers():
    d, dropped = binding._accepted_details(FacilityDetails(**_PBS, scheduler_options="#SBATCH --output=/x"))
    assert d.scheduler_options is None and dropped == ["'#SBATCH --output=/x' (not a directive of this scheduler)"]
