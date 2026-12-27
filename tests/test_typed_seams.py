"""The typed facility and scheduler seams (consolidation Stage 5, vault `Modules/facility-base.md`,
`Modules/sched_adapter.md`): what each seam reads a facility as, and the AST ratchets that keep the server reading a
facility and a scheduler through them — no `getattr(app.facility, …)` / `hasattr(app.facility, …)` outside
`facility/base.py`, no `_has_login_shape`, and no more raw `== "pbs"` / `== "slurm"` branches than this stage left."""
from __future__ import annotations

import ast
import functools
from collections import Counter
from pathlib import Path
from types import SimpleNamespace

import pytest

from hpc_bridge.facility.base import (
    FacilityCapabilities,
    SshGateway,
    UepContract,
    capabilities_of,
    meta_of,
    ssh_of,
    uep_of,
)
from hpc_bridge.facility.local import LocalFacility
from hpc_bridge.profile import Profile
from hpc_bridge.sched_adapter import PBS, SLURM, adapter_for, of, scheduler_named

SRC = Path(__file__).resolve().parents[1] / "src" / "hpc_bridge"
SEAM = SRC / "facility" / "base.py"

# The `== "pbs"` / `== "slurm"` comparisons still there, by module: a profile's own defaults, which only one scheduler
# has (facility/remote.py: PBS's cpus_per_node and select_options, Slurm's exclusive), discovery's parse of what a
# login node printed, the PBS directive grammar (uep_template._directive_problem), PBS's queue-placed sizing rule
# (resources.effective), and the uploaded node program, which cannot import hpc_bridge (counterpart.py). A new branch
# on the raw name goes through the adapter (sched_adapter) instead: lower a count here when one goes, never raise it.
SCHEDULER_COMPARES = {
    "facility/remote.py": 3,
    "discovery.py": 3,
    "uep_template.py": 1,
    "resources.py": 1,
    "counterpart.py": 1,
}


@functools.cache
def _trees() -> tuple[tuple[Path, ast.Module], ...]:
    """Every module of src/hpc_bridge, parsed once for the ratchets."""
    return tuple((p, ast.parse(p.read_text())) for p in sorted(SRC.rglob("*.py")))


def _rel(p: Path) -> str:
    return p.relative_to(SRC).as_posix()


def _is_facility(node: ast.expr) -> bool:
    """`app.facility`, `self.app.facility`, … — or a local of the usual names for one (`fac`, `facility`)."""
    return ((isinstance(node, ast.Attribute) and node.attr == "facility")
            or (isinstance(node, ast.Name) and node.id in ("fac", "facility")))


def test_no_facility_is_read_by_attribute_name_outside_the_seam():
    found = []
    for path, tree in _trees():
        if path == SEAM:
            continue
        for node in ast.walk(tree):
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                    and node.func.id in ("getattr", "hasattr", "setattr") and node.args and _is_facility(node.args[0])):
                found.append(f"{_rel(path)}:{node.lineno} {node.func.id}")
    assert found == [], "read the facility through facility.base (capabilities_of / meta_of / uep_of / ssh_of)"


def test_has_login_shape_is_gone():
    found = []
    for path, tree in _trees():
        for node in ast.walk(tree):
            name = (node.id if isinstance(node, ast.Name) else node.attr if isinstance(node, ast.Attribute)
                    else node.name if isinstance(node, ast.FunctionDef) else None)
            if name == "_has_login_shape":
                found.append(f"{_rel(path)}:{node.lineno}")
    assert found == [], "name the capability you need (context.facility_caps)"


def _scheduler_compares(tree: ast.AST) -> list[int]:
    lines = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Compare) and any(isinstance(op, ast.Eq | ast.NotEq) for op in node.ops):
            sides = [node.left, *node.comparators]
            if any(isinstance(s, ast.Constant) and s.value in ("pbs", "slurm") for s in sides):
                lines.append(node.lineno)
    return lines


def test_scheduler_name_branches_stay_at_their_ceiling():
    got: Counter[str] = Counter()
    for path, tree in _trees():
        n = len(_scheduler_compares(tree))
        if n:
            got[_rel(path)] = n
    over = {m: (n, SCHEDULER_COMPARES.get(m, 0)) for m, n in got.items() if n > SCHEDULER_COMPARES.get(m, 0)}
    assert not over, f"branch through sched_adapter, not the raw name (module: (now, ceiling)): {over}"
    assert sum(got.values()) == sum(SCHEDULER_COMPARES.values()), (
        f"fewer than the ceiling now — lower SCHEDULER_COMPARES to {dict(got)}")


def test_the_counterpart_imports_nothing_relative():
    """Uploaded to the nodes, where hpc_bridge cannot be imported: not even a relative import (test_swarm_phase3 holds
    the absolute ones to the stdlib)."""
    tree = ast.parse((SRC / "counterpart.py").read_text())
    assert [n.lineno for n in ast.walk(tree) if isinstance(n, ast.ImportFrom) and n.level] == []


def test_capabilities_follow_the_route():
    personal, facility = capabilities_of(SimpleNamespace()), capabilities_of(SimpleNamespace(supported_shapes=("compute",)))
    assert personal.route == "personal" and personal.personal_route and not personal.facility_endpoint
    assert personal.shapes == ("login", "compute")
    assert (personal.has_login_channel, personal.can_meter_scheduler, personal.supports_direct_jobs,
            personal.owns_template, personal.teardown_deletes_endpoint, personal.whole_gb_memory) == (
        True, True, True, True, True, False)
    assert facility.route == "facility" and facility.facility_endpoint and facility.shapes == ("compute",)
    assert (facility.has_login_channel, facility.can_meter_scheduler, facility.supports_direct_jobs,
            facility.owns_template, facility.teardown_deletes_endpoint, facility.whole_gb_memory) == (
        False, False, False, False, False, True)
    with pytest.raises(AttributeError):   # frozen
        personal.route = "facility"  # type: ignore[misc]
    assert FacilityCapabilities.of_route("facility", ("compute",)) == facility


def test_meta_reads_the_profile_first_and_defaults_what_is_unsaid():
    fac = SimpleNamespace(name="x", scheduler="slurm", node_proxy="http://facility:1", partitions=None,
                          profile=SimpleNamespace(scheduler="pbs", node_proxy="http://profile:1"), implicit=1)
    m = meta_of(fac)
    assert (m.name, m.scheduler, m.node_proxy, m.partitions, m.implicit) == ("x", "pbs", "http://profile:1", (), False)
    bare = meta_of(object())
    assert (bare.name, bare.scheduler, bare.account_required, bare.quick_partition, bare.endpoint_id) == (
        None, None, False, None, None)
    assert meta_of(SimpleNamespace(scheduler="pbs")).scheduler == "pbs"   # a facility endpoint's own
    # the interface its workers bind to: the machine profile's, or a facility endpoint's own (its entry's)
    prof = SimpleNamespace(interface="hsn0")
    assert meta_of(SimpleNamespace(profile=prof, interface="bond0")).interface == "hsn0"
    assert meta_of(SimpleNamespace(interface="bond0")).interface == "bond0" and bare.interface is None
    assert meta_of(SimpleNamespace(interface=["hsn0", "hsn1"])).interface is None   # not one name: nothing to ask for


def test_the_uep_and_ssh_views_default_what_a_facility_leaves_out():
    for fac in (object(), LocalFacility(cli=None)):
        uep, ssh = uep_of(fac), ssh_of(fac)
        assert isinstance(uep, UepContract) and isinstance(ssh, SshGateway)
        cfg = {"compute": True}
        assert uep.dispatch_uec(cfg) is cfg and uep.sanitize_uec(cfg) is cfg and not uep.dispatches
        assert (uep.asks_block_memory, uep.block_size, uep.takes_size_key, uep.load_template, uep.adopt_endpoint,
                dict(uep.key_map), dict(uep.user_opts)) == (False, None, None, None, None, {}, {})
        assert (ssh.target, ssh.login_exec, ssh.teardown, ssh.bootstrap, ssh.worker_init_note) == (
            None, None, None, None, "")
    local = uep_of(LocalFacility(cli=None))
    assert local.keeps_block_warm is not None and local.keeps_block_warm(Profile(mode="interactive")) is True


def test_the_scheduler_adapter_keeps_every_readers_default():
    assert adapter_for("pbs") is PBS and adapter_for("slurm") is SLURM
    assert adapter_for(None) is SLURM and adapter_for("") is SLURM and adapter_for("lsf") is SLURM
    assert scheduler_named("lsf") is None and scheduler_named(None) is None and scheduler_named("pbs") is PBS
    assert of("pbs") is PBS and of("slurm") is SLURM
    assert (SLURM.submit, SLURM.cancel, SLURM.accounting, SLURM.directive, SLURM.queue_word) == (
        "sbatch", "scancel", "sacct", "#SBATCH", "partition")
    assert (PBS.submit, PBS.cancel, PBS.accounting, PBS.directive, PBS.queue_word) == (
        "qsub", "qdel", "qstat", "#PBS", "queue")
    assert SLURM.has_deadline and not PBS.has_deadline
    assert (SLURM.pool_overrun_blocks, PBS.pool_overrun_blocks) == (1, 2)
    assert SLURM.end_command("1 2") == "scancel 1 2" and PBS.end_command("3.pbs") == "qdel 3.pbs"
    assert SLURM.list_ids("u") == "squeue -h -u u -o %i" and PBS.list_ids("u") == "qselect -u u"
