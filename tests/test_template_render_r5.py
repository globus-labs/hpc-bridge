"""The template render, fix round 3c: a review of a0a2b4a (round 5). Each test that pins a change is red on a0a2b4a for
the reason its docstring names, and green after (probe R5 r5_options: a 4-core slice, 1 node, 1 h, on an Anvil-like
`shared` — 128 cores, MaxMemPerCPU 1896, billed by the core).

SF. Template lines that still left the session terms below the bill: a tab after `#SBATCH` / `#PBS`, a PBS node
    count (`-l select=N`, `-l nodes=N`), a `-lwalltime` with no space, a `--mincpus` (and the other CPU or task counts
    read nowhere here), a node-count list.
N.  A refusal for a name an older endpoint does not pass says what is known: what it renders there cannot be read.
"""
from __future__ import annotations

import json
from typing import Any

import pytest

from hpc_bridge import resources, template_render
from hpc_bridge.facility.mep import MEPFacility
from hpc_bridge.models import PartitionShape
from tests.test_template_render_r3 import P, _ours

SHARED = PartitionShape(name="shared", kind="per_core", cores=128, memory_gb=256, mem_per_core_mb=1896,
                        max_mem_per_core_mb=1896, max_mem_per_core_known=True, billing={"cpu": 1.0})
_UEC = {"compute": True, "partition": "shared", "cores_per_node": 4, "exclusive": False, "nodes_per_block": 1,
        "walltime": "01:00:00"}


def _block(line: str, scheduler: str = "slurm") -> Any:
    head = ("engine:\n  provider:\n    type: SlurmProvider\n    partition: {{ partition }}\n"
            "    cores_per_node: {{ cores_per_node }}\n" if scheduler == "slurm" else
            "engine:\n  provider:\n    type: PBSProProvider\n    queue: {{ partition }}\n"
            "    cpus_per_node: {{ cores_per_node }}\n")
    fac = MEPFacility(endpoint_id="e", name="m", user_opts={}, scheduler=scheduler)
    fac.template_text = (head + "    nodes_per_block: {{ nodes_per_block }}\n    walltime: {{ walltime }}\n"
                         "    exclusive: {{ exclusive }}\n    scheduler_options: " + json.dumps(line) + "\n")
    fac.partitions = (SHARED,)
    return fac.block_size(dict(_UEC))


def _charge(size: Any) -> float:
    got = resources.charge(size, SHARED, size.walltime_s or 3600)
    assert got is not None, size
    return got[0]


@pytest.mark.parametrize("line, want", [("#SBATCH\t--nodes=4", 16), ("#SBATCH\t--exclusive", 128),
                                        ("#SBATCH\t--mem=200G", 109)], ids=["nodes", "exclusive", "mem"])
def test_a_tab_after_the_directive_is_read_as_a_space_is(line, want):
    """Red on a0a2b4a: a line split only on a space read an empty body after a tab — nothing counted (4)."""
    assert _charge(_block(line)) == want


def test_a_tab_before_a_gpu_line_counts_its_gpus():
    """Red on a0a2b4a: `#SBATCH\\t--gpus-per-node=4` read no GPUs."""
    assert _block("#SBATCH\t--gpus-per-node=4").gpus == 4


@pytest.mark.parametrize("line", ["#PBS -l select=4:ncpus=64", "#PBS -l nodes=4", "#PBS\t-l select=4"])
def test_a_pbs_node_count_of_the_templates_own_is_counted(line):
    """Red on a0a2b4a: a PBS `-l select=N` or `-l nodes=N` was never read (1 node). Each chunk is counted as a node
    (never fewer: `place=pack` could put them on one), and the chunk's own size is not read — each the whole node it
    may be."""
    got = _block(line, "pbs")
    assert got.nodes == 4 and got.whole_node is not False, got
    assert _charge(got) == 4 * 128


def test_a_pbs_select_of_several_chunk_specs_counts_them_all():
    assert resources.options_size("#PBS -l select=2:ncpus=64+1:ncpus=8").nodes == 3


@pytest.mark.parametrize("line", ["#PBS -lwalltime=48:00:00", "#PBS -l select=1,walltime=48:00:00",
                                  "#PBS -l walltime=48:00:00"])
def test_a_pbs_walltime_however_it_is_written_is_counted(line):
    """Red on a0a2b4a for `-lwalltime=` (no space; the lookbehind refused the `l`): 4, where the block bills 192."""
    assert resources.options_size(line).walltime_s == 172800
    if "select" not in line:
        assert _charge(_block(line, "pbs")) == 192


@pytest.mark.parametrize("line", ["#SBATCH --mincpus=64", "#SBATCH --ntasks=16", "#SBATCH -n 16",
                                  "#SBATCH --gpus-per-node=1\n#SBATCH --cpus-per-gpu=16"])
def test_a_cpu_or_task_count_read_nowhere_here_costs_the_whole_node(line):
    """Red on a0a2b4a: a 4-core slice was charged 4 where the line asks 16 CPUs or more."""
    got = _block(line)
    assert got.whole_node is not False and _charge(got) >= 64, got


@pytest.mark.parametrize("line, want", [("#SBATCH --nodes=1,5,9,13", 13), ("#SBATCH --nodes=2,8", 8),
                                        ("#SBATCH -N2-8", 8), ("#SBATCH --nodes 4", 4)])
def test_a_node_count_list_or_range_counts_its_largest(line, want):
    """Red on a0a2b4a for a list: only its first count was read (1, 2)."""
    assert _block(line).nodes == want


def test_a_refusal_for_a_name_an_older_endpoint_does_not_pass_says_what_is_known():
    """Red on a0a2b4a: "…runs 4.13, so it refuses this config" — not so for `_GC is defined` (100 renders there)."""
    with pytest.raises(template_render.TemplateUnread) as e:
        _ours(P + "    max_blocks: {{ 1 if _GC is defined else 100 }}\n", version="4.13.0")
    words = str(e.value)
    assert "refuses this config" not in words and "cannot be read here" in words and "4.13" in words, words
