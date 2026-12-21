"""#324: where hpc-bridge's endpoint venv lives, per facility.

hpc-bridge built its endpoint venv under `$HOME/hpc-bridge/gce-venv-endpoint-<gce>-py<X.Y>` on every SSH facility; only
the process-wide HPC_BRIDGE_REMOTE_VENV moved it, so a registry entry could not say where a facility's venv belongs. A
home with a small file-count quota (TAMU ACES: 10,000 files in /home) cannot hold a Python venv with
globus-compute-endpoint: the first live sweep's ACES bring-up (2026-12-11) failed building it, "Disk quota exceeded".

Now a route's `compute.venv_dir` (a registry entry's, its `personal:` block's, or details= `venv_dir` for a cluster you
bring) names the directory: `{venv}` is `<venv_dir>/gce-venv`, `{user}` templated as in scratch_root, refused when the
line could not quote it. Unset, every facility keeps `$HOME/hpc-bridge`; HPC_BRIDGE_REMOTE_VENV still wins for a
process. A build the filesystem refused for want of room names the setting. Written test-first: red on bfab500a.
"""
from __future__ import annotations

import copy
import os
import subprocess
from pathlib import Path

import pytest
from pydantic import ValidationError

from hpc_bridge import binding, connect, earlier
from hpc_bridge.catalog import entry as entry_mod
from hpc_bridge.catalog.bundled import BundledCatalog
from hpc_bridge.catalog.entry import CatalogEntry, personal_raw_problems
from hpc_bridge.context import AppCtx
from hpc_bridge.facility import endpoint_venv as ev
from hpc_bridge.facility.base import ConfigStepFailed
from hpc_bridge.facility.remote import profile_from_catalog_entry
from hpc_bridge.models import FacilityDetails
from hpc_bridge.profile import Profile
from tests import venv_stubs as vs
from tests.fakes import MEP_UUID, FakeFacility
from tests.test_endpoint_venv_build import PIN as _PIN
from tests.test_endpoint_venv_build import PY as _PY
from tests.test_endpoint_venv_build import Remote, _ensure, _real, box, stubs  # noqa: F401 - the real-shell fixtures
from tests.test_endpoint_venv_build import _mv as _build_mv

SEEDS = Path(__file__).resolve().parents[1] / "src" / "hpc_bridge" / "catalog" / "seed"
LIVE = Path(__file__).resolve().parents[1] / "live" / "facilities.yaml"
LINE = ev.short_env_setup("{venv}")
PY, GCE = ev.client_python(), ev.client_gce()


def _ssh_raw(**compute) -> dict:
    """A registry entry reached only over SSH (Expanse's shape), on hpc-bridge's own venv line."""
    return {
        "id": "bigiron", "facility_key": "example", "facility": "Example U", "description": "a cluster over SSH",
        "display_name": "Big Iron", "ssh_host": "login.bigiron.example.edu", "account_required": True,
        "compute": {"scheduler": "slurm", "interface": "ib0", "env_setup": LINE,
                    "scratch_root": "/scratch/{user}/.hpc-bridge", **compute},
        "defaults": {"partition": "batch"},
        "last_validated": "2026-12-20",
    }


def _entry(**compute) -> CatalogEntry:
    return CatalogEntry.model_validate(_ssh_raw(**compute))


def _base(entry: CatalogEntry, *, user: str = "alice", venv: str | None = None) -> str:
    prof = profile_from_catalog_entry(entry, user=user, account="", venv=venv)
    mv = ev.managed_venv(prof.env_setup)
    assert mv is not None and prof.worker_init == prof.env_setup   # the compute node activates the same venv
    return mv.base


# ---- a registry entry says where the venv lives ---------------------------------------------------------------------

def test_a_registry_entrys_venv_dir_is_where_the_bring_up_builds_and_the_worker_activates():
    entry = _entry(venv_dir="/scratch/{user}/hpc-bridge")
    assert entry.compute.venv_dir == "/scratch/{user}/hpc-bridge"
    prof = profile_from_catalog_entry(entry, user="alice", account="")
    mv = ev.managed_venv(prof.env_setup)
    assert mv is not None and mv.base == "/scratch/alice/hpc-bridge/gce-venv"
    assert mv.key == ev.keyed_venv("/scratch/alice/hpc-bridge/gce-venv", python=PY, gce=GCE)
    assert prof.worker_init == prof.env_setup and '__hb_b="/scratch/alice/hpc-bridge/gce-venv"' in prof.worker_init


def test_without_venv_dir_every_facility_keeps_the_home_default():
    # a guard, green before and after: an entry that names no venv_dir, and every seed's SSH route on hpc-bridge's line
    assert _base(_entry()) == "$HOME/hpc-bridge/gce-venv"
    routes = [e.route(r) for e in BundledCatalog(SEEDS).entries() for r in e.routes() if r == "personal"]
    lines = [r for r in routes if ev.is_line(ev.migrate_env_setup(r.compute.env_setup))]
    assert len(lines) >= 5
    for r in lines:
        assert _base(r) == "$HOME/hpc-bridge/gce-venv", r.id


def test_the_default_venv_dir_is_the_old_default_venvs_directory():
    assert ev.DEFAULT_VENV_DIR == "$HOME/hpc-bridge" and ev.venv_in(ev.DEFAULT_VENV_DIR) == ev.DEFAULT_REMOTE_VENV
    assert all(e.route(r).compute.venv_dir is None for e in BundledCatalog(SEEDS).entries() for r in e.routes())


def test_hpc_bridge_remote_venv_still_wins_for_a_process(monkeypatch):
    entry = _entry(venv_dir="/scratch/{user}/hpc-bridge")
    assert _base(entry, venv="/elsewhere/gce") == "/elsewhere/gce"
    # …on the path a bring-up takes: binding passes the variable in
    monkeypatch.setenv("HPC_BRIDGE_SSH_USER", "alice")
    monkeypatch.delenv("HPC_BRIDGE_SSH_KEY", raising=False)
    monkeypatch.setenv("HPC_BRIDGE_REMOTE_VENV", "/elsewhere/gce")
    assert binding._facility_from_entry(entry, account="").cli.venv.base == "/elsewhere/gce"
    monkeypatch.delenv("HPC_BRIDGE_REMOTE_VENV")
    assert binding._facility_from_entry(entry, account="").cli.venv.base == "/scratch/alice/hpc-bridge/gce-venv"


@pytest.mark.parametrize(("venv_dir", "base"), [
    ("~/big", "$HOME/big/gce-venv"),                         # `~` does not expand inside the line's quotes
    ("$HOME/big/", "$HOME/big/gce-venv"),
    ("/scratch/$USER/hpc-bridge", "/scratch/alice/hpc-bridge/gce-venv"),   # as scratch_root takes it
    ("/scratch/${USER}", "/scratch/alice/gce-venv"),
    ("/proj/x/{user}/", "/proj/x/alice/gce-venv"),
])
def test_venv_dir_takes_the_forms_scratch_root_takes(venv_dir, base):
    assert _base(_entry(venv_dir=venv_dir)) == base


@pytest.mark.parametrize("venv_dir", [
    "relative/dir",                 # the login shell's working directory is not a place
    "/scratch/a b",                 # split by the shell
    '/scratch/"$(id)"',             # a command, run
    "/scratch/`id`",
    "$SCRATCH/hpc-bridge",          # a variable the line would not expand: spell the path out
    "/scratch/x\\y",
    "/scratch/{venv}",
    "${HOME}/x",
])
def test_an_unsafe_venv_dir_is_refused_at_the_entry(venv_dir):
    with pytest.raises(ValidationError, match="venv_dir"):
        _entry(venv_dir=venv_dir)
    assert ev.venv_dir_problem(venv_dir) is not None
    assert ev.venv_dir_problem("/scratch/{user}/hpc-bridge") is None


def test_a_blank_venv_dir_is_unset():
    assert _entry(venv_dir="  ").compute.venv_dir is None


# ---- routes: a facility endpoint builds no venv; a personal route may say where its venv goes --------------------------

def _two(personal_compute: dict | None = None, **top) -> dict:
    return {
        "id": "twoway", "facility_key": "example", "facility": "Example U", "description": "both routes",
        "display_name": "Two Way", "compute_mep_uuid": MEP_UUID, "ssh_host": None, "account_required": True,
        "compute": {"scheduler": "slurm", "interface": "ib0", "env_setup": "true", "scratch_root": "$HOME/.hpc-bridge",
                    **top},
        "defaults": {"partition": "batch"},
        "personal": {"ssh_host": "login.twoway.example.edu",
                     "compute": {"scheduler": "slurm", "interface": "ib0", "env_setup": LINE,
                                 "scratch_root": "/scratch/{user}/.hpc-bridge", **(personal_compute or {})},
                     "defaults": {"partition": "batch"}},
        "last_validated": "2026-12-20",
    }


def test_a_facility_endpoints_top_level_venv_dir_is_refused():
    with pytest.raises(ValidationError, match=r"venv_dir.*personal"):
        CatalogEntry.model_validate(_two(venv_dir="/scratch/u/hpc-bridge"))


def test_a_personal_routes_venv_dir_reaches_its_bring_up_and_passes_the_curators_check():
    raw = _two({"venv_dir": "/scratch/{user}/hpc-bridge"})
    assert personal_raw_problems(copy.deepcopy(raw)) == []
    entry = CatalogEntry.model_validate(raw)
    assert _base(entry.route("personal")) == "/scratch/alice/hpc-bridge/gce-venv"
    assert entry.route("facility").compute.venv_dir is None


# ---- a cluster you bring: details= venv_dir ---------------------------------------------------------------------------

def _details(**over) -> FacilityDetails:
    return FacilityDetails(**{"ssh_host": "login.example.edu", "interface": "ib0", "env_setup": LINE,
                              "scratch_root": "/scratch/{user}/.hpc-bridge", "partition": "batch", **over})


def test_details_venv_dir_is_where_a_brought_cluster_builds(monkeypatch):
    monkeypatch.setenv("HPC_BRIDGE_SSH_USER", "alice")
    monkeypatch.delenv("HPC_BRIDGE_SSH_KEY", raising=False)
    monkeypatch.delenv("HPC_BRIDGE_REMOTE_VENV", raising=False)
    d = _details(venv_dir="/scratch/{user}/hpc-bridge")
    fac = binding._facility_from_entry(binding._entry_from_details("mine", d), account="")
    # what ensure_venv builds into
    assert fac.cli.venv.key == ev.keyed_venv("/scratch/alice/hpc-bridge/gce-venv", python=PY, gce=GCE)
    # the config the local cache (facilities.json) keeps, read back, says the same
    again = FacilityDetails(**d.model_dump(mode="json"))
    assert binding._entry_from_details("mine", again).compute.venv_dir == "/scratch/{user}/hpc-bridge"
    # without it, the default
    assert binding._facility_from_entry(binding._entry_from_details("mine", _details()), account="").cli.venv.base == (
        "$HOME/hpc-bridge/gce-venv")


def test_details_that_leave_env_setup_to_the_proposal_keep_their_venv_dir():
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.proposed_drafts["mine"] = _details()   # the probe's proposal: hpc-bridge's own line, `{venv}` open
    got = connect._details_entry(app, "mine", _details(env_setup=None, venv_dir="/scratch/{user}/hpc-bridge"))
    assert isinstance(got, connect._Resolved), got
    assert got.entry.compute.env_setup == LINE and got.entry.compute.venv_dir == "/scratch/{user}/hpc-bridge"
    assert _base(got.entry) == "/scratch/alice/hpc-bridge/gce-venv"


def test_an_unsafe_details_venv_dir_is_refused_before_anything_starts():
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    got = connect._details_entry(app, "mine", _details(venv_dir="/scratch/a b"))
    assert not isinstance(got, connect._Resolved)
    assert got.phase == "failed" and "invalid facility details" in got.notice and "venv_dir" in got.notice


# ---- a build the filesystem had no room for names the setting ---------------------------------------------------------

_KEY = _build_mv().key   # /home/u/hpc-bridge/gce-venv-endpoint-<pin>-py<this python>
_NO_ROOM_SAID = {        # how uv says it, per kind; `{at}` is the directory it could not write
    "quota": "error: failed to create directory `{at}/lib/python3.13/site-packages/filelock-4.5.1.dist-info`: Disk "
             "quota exceeded (os error 122)",
    "full": "error: Failed to write to {at}/bin/python: No space left on device (os error 28)",
    "read-only": "error: failed to create directory `{at}/lib`: Read-only file system (os error 30)",
}


async def _no_room(kind: str, at: str, mv: ev.ManagedVenv | None = None) -> ev.EndpointVenvError:
    said = _NO_ROOM_SAID[kind].format(at=at)
    r = Remote("missing", build_rc=2, build_err="Resolved 41 packages in 2.1s\n" + said + "\n")
    with pytest.raises(ev.EndpointVenvError) as got:
        await _ensure(r, mv)
    msg = str(got.value)
    assert said.split(": ", 1)[1][:30] in msg                         # what the node said, as before
    assert "Fix that" not in msg and "Nothing was started or billed." in msg and msg.count("connect_facility again") == 1
    assert not isinstance(got.value, ConfigStepFailed)                 # the node's, not the config's: it is kept
    return got.value


@pytest.mark.parametrize("kind", ["quota", "full"])
async def test_a_build_with_no_room_in_its_own_directory_names_venv_dir(kind):
    msg = str(await _no_room(kind, f"{_KEY}.build.0123abcd"))
    assert "/home/u/hpc-bridge has no room for it" in msg and "file-count quota" in msg
    assert "venv_dir in connect_facility's details=" in msg and "compute.venv_dir" in msg
    assert "HPC_BRIDGE_REMOTE_VENV=<dir>/gce-venv" in msg and ", one with room" in msg


async def test_a_read_only_build_directory_is_not_called_a_size_problem():
    msg = str(await _no_room("read-only", f"{_KEY}.build.0123abcd"))
    assert "/home/u/hpc-bridge is on a read-only filesystem" in msg and "venv_dir" in msg
    assert "quota" not in msg.split("(os error 30)")[1] and "room" not in msg   # nothing about size


@pytest.mark.parametrize("kind", ["quota", "full", "read-only"])
async def test_no_room_elsewhere_never_sends_the_user_round_to_venv_dir_again(kind):
    # review of #410, F1: with the venv on scratch, a full HOME — uv's own Python under ~/.local/share/uv — said
    # "/scratch/alice/hpc-bridge cannot take it … set venv_dir", which the user had already done
    mv = ev.managed_venv(ev.short_env_setup("/scratch/alice/hpc-bridge/gce-venv", python=_PY, gce=_PIN))
    msg = str(await _no_room(kind, "/home/alice/.local/share/uv/python/cpython-3.13-linux-x86_64-gnu", mv))
    assert "/scratch/alice/hpc-bridge has no room" not in msg and "read-only filesystem. Put" not in msg
    assert "so moving the venv (venv_dir) would not help" in msg and "venv_dir in connect_facility" not in msg
    assert ("earlier `.failed.*` builds" in msg) is (kind != "read-only")
    assert ("the site's to fix" in msg) is (kind == "read-only") and "Make that filesystem writable" not in msg
    assert f"a site module with Python {_PY}" in msg                         # uv's own Python: how to spare it


async def test_a_build_that_failed_otherwise_still_says_fix_that():
    r = Remote("missing", build_rc=2, build_err="error: No interpreter found for Python 3.13\n")
    with pytest.raises(ev.EndpointVenvError, match="Fix that, then connect_facility again") as got:
        await _ensure(r)
    assert "venv_dir" not in str(got.value)


@pytest.mark.slow
@pytest.mark.parametrize(("words", "says"), [
    ("Disk quota exceeded", "has no room for it"),          # #324's first bring-up: the home at its file quota
    ("Read-only file system", "is on a read-only filesystem"),
    ("No space left on device", "has no room for it"),
])
async def test_the_venvs_own_directory_that_cannot_be_made_names_venv_dir(box, words, says):  # noqa: F811 - the fixture
    # round 2: the build's first write is `mkdir -p` of the venv's own directory; its failure named no `.build.`, so the
    # message said moving the venv "would not help" — on #324's own first bring-up, before ~/hpc-bridge exists. Run
    # through the real `ensure` in a real shell, mkdir answering as the node would (a wrapper script in the test's own
    # home, never a link to a real binary).
    stub = box["home"] / ".local" / "bin" / "mkdir"
    stub.parent.mkdir(parents=True)
    stub.write_text(f"#!/bin/sh\necho \"mkdir: cannot create directory '$2': {words}\" >&2\nexit 1\n")
    stub.chmod(0o755)
    with pytest.raises(ev.EndpointVenvError) as got:
        await _real(box)
    msg = str(got.value)
    assert f"{ev.MKDIR_FAILED} {box['home']}/hpc-bridge: {words}" in msg      # what failed, and mkdir's reason
    assert f"{box['home']}/hpc-bridge {says}" in msg and "venv_dir in connect_facility's details=" in msg
    assert "would not help" not in msg and not isinstance(got.value, ConfigStepFailed)
    assert vs.calls(box) == []                                                # nothing built


# ---- review of #410: a name that only starts with USER, and globs ----------------------------------------------------

@pytest.mark.parametrize("venv_dir", ["/scratch/$USERNAME/hpc-bridge", "/scratch/$USER_x/hpc-bridge",
                                      "/scratch/a*b", "/scratch/[ab]", "/scratch/a?b", "/scratch/a!b"])
def test_another_variable_or_a_glob_in_venv_dir_is_refused(venv_dir):
    # F2: `$USERNAME` was rewritten to `<login>NAME`; F3: a glob passed, and teardown's search re-globbed it
    assert ev.venv_dir_problem(venv_dir) is not None
    with pytest.raises(ValidationError, match="venv_dir"):
        _entry(venv_dir=venv_dir)


def test_only_user_itself_is_the_login_name_everywhere_a_template_is_resolved():
    # F2 on main too: env_setup went through the same rewrite, so `$USERNAME` became `aliceNAME`; the shell reads it now
    entry = CatalogEntry.model_validate({**_ssh_raw(), "compute": {
        **_ssh_raw()["compute"], "env_setup": "export A=$USERNAME B=$USER C=${USER} D={user} E=$USER_x; " + LINE,
        "scratch_root": "/scratch/$USER/${USER}/{user}/.hpc-bridge"}})
    prof = profile_from_catalog_entry(entry, user="alice", account="")
    assert prof.env_setup.startswith("export A=$USERNAME B=alice C=alice D=alice E=$USER_x; ")
    assert prof.scratch_root == "/scratch/alice/alice/alice/.hpc-bridge"
    assert ev.with_user("$USER/$USER", "alice") == "alice/alice" and ev.with_user("$USERS", "alice") == "$USERS"


@pytest.mark.parametrize("scratch_root", ["/scratch/$USERNAME/.hpc-bridge", "$SCRATCH/.hpc-bridge",
                                          "$HOME/$WORK/.hpc-bridge", "/scratch/${PROJECT}/.hpc-bridge"])
def test_a_scratch_root_with_another_variable_is_refused_where_it_enters(scratch_root):
    # round 2: the session shell quotes anything but a leading $HOME literal, so `$USERNAME` (main: `aliceNAME`; round 1:
    # a directory named `$USERNAME`) or `$SCRATCH` is a wrong directory; the login name and a leading $HOME still read.
    # Round 3: refused where a configuration ENTERS — details= (and the facilities.json rung, below), and the ingest —
    # never on every read of an entry (the ledger's, below)
    assert ev.venv_dir_problem("/x") is None and entry_mod.scratch_root_problem(scratch_root) is not None
    for fine in ("$HOME/.hpc-bridge", "${HOME}/x", "~/x", "$HOME", "/scratch/$USER/x", "/scratch/{user}/x",
                 "/scratch/${USER}/x"):
        assert entry_mod.scratch_root_problem(fine) is None, fine
    got = connect._details_entry(AppCtx(facility=FakeFacility(), profile=Profile()), "mine",
                                 _details(scratch_root=scratch_root))
    assert not isinstance(got, connect._Resolved)
    assert got.notice.startswith(f"invalid facility details: ScratchRootError: scratch_root {scratch_root!r} uses a")
    with pytest.raises(binding.ScratchRootError):
        binding._entry_from_details("mine", _details(scratch_root=scratch_root))
    # a registry row, its own or its personal block's: refused at ingest
    row = {**_ssh_raw(), "compute": {**_ssh_raw()["compute"], "scratch_root": scratch_root}}
    assert [p for p in entry_mod.scratch_root_raw_problems(row) if p.startswith("compute.scratch_root")]
    two = _two({"scratch_root": scratch_root})
    assert [p for p in entry_mod.scratch_root_raw_problems(two) if p.startswith("personal.compute.scratch_root")]
    assert entry_mod.scratch_root_raw_problems(_ssh_raw()) == entry_mod.scratch_root_raw_problems(_two()) == []


# what bfab500a's `_entry_from_details` recorded in the ledger for a brought cluster whose details= scratch_root held
# `$SCRATCH` (the review's probe, round 3; synthetic)
_MAIN_BYO_ENTRY = (
    '{"id":"mine","facility_key":"session","facility":"mine","description":"session-local facility (user-supplied, not '
    'catalogued)","display_name":"hpc-bridge-login-example-edu","compute_mep_uuid":null,"transfer_endpoint_uuid":null,'
    '"ssh_host":"login.example.edu","auth_method":"ssh-key","allocation":null,"account_required":false,"account_hint":'
    'null,"compute":{"scheduler":"pbs","interface":"eth0","env_setup":"module load x","scratch_root":"$SCRATCH/'
    '.hpc-bridge","endpoint_name":"hpc-bridge-login-example-edu","amqp_port":443,"worker_version":"manager",'
    '"scheduler_options":null,"node_proxy":null,"node_exchange":null,"key_map":{},"worker_env":null},"defaults":'
    '{"partition":"debug","walltime":"00:30:00","max_workers_per_node":2,"nodes_per_block":1,"cpus_per_node":null,'
    '"select_options":null,"exclusive":null,"gpus_per_node":null,"init_blocks":0,"max_blocks":1,'
    '"available_accelerators":null,"extra":null,"partitions":null,"quick_partition":null,"allocation_units":null},'
    '"provenance":"session","last_validated":"2026-12-21","verification":null,"personal":null}')


async def test_a_cold_stop_still_reaches_a_block_an_older_plugin_recorded_with_such_a_scratch_root(monkeypatch):
    # round 3, R3-F1: the check ran on every read, so `earlier._facility` could not rebuild the facility from the
    # ledger's record ("Spend is NOT confirmed stopped") and `_of_session` left the record out of the spend question
    sentinel = object()
    monkeypatch.setattr(binding, "_facility_from_entry", lambda entry, *, account: sentinel)
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    fac, entry, why = await earlier._facility(app, [{"entry": _MAIN_BYO_ENTRY, "facility": "mine"}])
    assert fac is sentinel and why is None and entry.compute.scratch_root == "$SCRATCH/.hpc-bridge"
    app.bound_entry = entry
    assert earlier._of_session(app, {"entry": _MAIN_BYO_ENTRY}) is True


async def test_a_cached_record_with_such_a_scratch_root_is_offered_back_not_probed_silently(monkeypatch):
    # round 3, P-R3-1: the facilities.json rung skipped the record without a word and probed afresh on every connect;
    # it is offered back, saying why, as a refused scheduler_options line is (`_cached_refusal_proposal`)
    from hpc_bridge import server
    from tests.test_failed_details import GOOD, HOST, World, _app

    w, app = World(monkeypatch), _app()
    store = binding._facility_store()
    store.put(HOST, {**_details(ssh_host=HOST, env_setup=GOOD).model_dump(mode="json"),
                     "scratch_root": "$SCRATCH/.hpc-bridge"})
    offer = await server._connect_facility(app, "byo", ssh_host=HOST)
    assert offer.phase == "proposed_facility_details" and w.probed == [] and w.brought_up == []
    assert offer.proposed_details.scratch_root == "$SCRATCH/.hpc-bridge" and app.proposed_drafts["byo"] is not None
    assert "no longer accepted as it is: scratch_root '$SCRATCH/.hpc-bridge' uses a variable" in offer.notice
    assert "with scratch_root spelled out" in offer.notice and "Nothing was started." in offer.notice
    assert "(they can run `echo $SCRATCH/.hpc-bridge` on the login node, in their own terminal" in offer.notice
    fixed = offer.proposed_details.model_copy(update={"env_setup": None, "scratch_root": "/scratch/{user}/.hpc-bridge"})
    up = await server._connect_facility(app, "byo", details=fixed)
    assert up.phase == "needs_account" and w.brought_up == [GOOD]


@pytest.mark.parametrize("root, shown", [
    ("$SCRATCH/.hpc-bridge", True), ("${SCRATCH}/{user}/hb", True), ("$HOME/x-1.2/~y", True),
    ("/scratch/{a..b}/x", False), ("${X/a/b}/x", False), ("${X-y}/x", False), ("${SCRATCH/x", False),
    ("$(id)/x", False), ("$X;id", False), ("$X/*", False), ("$X y", False), ("$X/:z", False),
])
def test_the_echo_hint_is_given_only_for_a_root_echo_prints_as_its_path(root, shown):
    """Review round 5 of #410 (train): the hint's gate admits path characters, `$NAME`, `${NAME}` and `{user}` only."""
    from hpc_bridge import connect

    assert bool(connect._ECHO_ROOT.fullmatch(root)) is shown


_EID = "00000000-0000-4000-8000-000000000410"   # synthetic


def _reused_endpoint(w, *, runs_it: bool = True):
    """warmth._provision finding our endpoint for the host already online (a returning user's, the usual case): reused,
    and — as `adopt_endpoint` reads it from the endpoint's published template — its own worker_init, which is this
    config's env_setup when `runs_it`, else another (the "started with a different env_setup" note)."""
    async def provision(app, shape, **kw):
        w.brought_up.append(app.facility.env_setup)
        app.state.endpoint_id, app.state.reused = _EID, True
        app.facility.endpoint_worker_init = app.facility.env_setup if runs_it else "module load other"
        app.facility.worker_init_note = "" if runs_it else "started with a different env_setup"
        return "warm"
    return provision


@pytest.mark.parametrize("refused", ["scratch_root", "scheduler_options"])
async def test_a_correction_proven_on_a_reused_endpoint_replaces_the_offered_record(monkeypatch, refused):
    # round 4, R4-F1: the correction came up on the endpoint already online, `_reuse_runs` saw the refused record still
    # stored and kept it, so every new session was offered it again. The scheduler_options twin was on main.
    from hpc_bridge import server, warmth
    from tests.test_failed_details import GOOD, HOST, World, _app

    w = World(monkeypatch)
    monkeypatch.setattr(warmth, "_provision", _reused_endpoint(w))
    bad = ({"scratch_root": "$SCRATCH/.hpc-bridge"} if refused == "scratch_root"
           else {"scheduler": "slurm", "scheduler_options": "#SBATCH -A someacct"})
    binding._facility_store().put(HOST, {**_details(ssh_host=HOST, env_setup=GOOD).model_dump(mode="json"), **bad})
    app = _app()
    offer = await server._connect_facility(app, "byo", ssh_host=HOST)
    assert offer.phase == "proposed_facility_details" and "no longer accepted" in offer.notice
    fixed = offer.proposed_details.model_copy(update={"env_setup": None, "scratch_root": "/scratch/{user}/.hpc-bridge"})
    up = await server._connect_facility(app, "byo", details=fixed)
    assert up.phase == "needs_account" and w.brought_up == [GOOD] and app.state.reused
    stored = binding._facility_store().get(HOST)
    assert stored["scratch_root"] == "/scratch/{user}/.hpc-bridge" and not stored.get("scheduler_options")
    # a new session: the corrected record serves, with no offer and no probe
    again = await server._connect_facility(_app(), "byo", ssh_host=HOST)
    assert again.phase == "needs_account" and w.probed == [], again.notice


async def test_a_reused_endpoint_that_runs_another_env_setup_still_caches_nothing(monkeypatch):
    # the guard round 4's fix keeps: with the refused record counted as absent, a reuse is cached only when the endpoint
    # is known to run these details (its own worker_init is their env_setup) — never an unproven config
    from hpc_bridge import server, warmth
    from tests.test_failed_details import GOOD, HOST, World, _app

    w = World(monkeypatch)
    monkeypatch.setattr(warmth, "_provision", _reused_endpoint(w, runs_it=False))
    binding._facility_store().put(HOST, {**_details(ssh_host=HOST, env_setup=GOOD).model_dump(mode="json"),
                                         "scratch_root": "$SCRATCH/.hpc-bridge"})
    app = _app()
    offer = await server._connect_facility(app, "byo", ssh_host=HOST)
    fixed = offer.proposed_details.model_copy(update={"env_setup": None, "scratch_root": "/scratch/{user}/.hpc-bridge"})
    assert (await server._connect_facility(app, "byo", details=fixed)).phase == "needs_account"
    assert binding._facility_store().get(HOST)["scratch_root"] == "$SCRATCH/.hpc-bridge"


def test_a_colon_in_venv_dir_is_refused_it_would_split_the_lines_path(tmp_path):
    # round 2: `<dir>/a:b` split `PATH="$__hb_v/bin:$PATH"` into `<dir>/a` and a relative `b/…/bin`, so the line ran
    # another directory's globus-compute-endpoint
    assert ev.venv_dir_problem("/scratch/a:b") is not None
    with pytest.raises(ValidationError, match="colons"):
        _entry(venv_dir="/scratch/a:b")


def _cli(path: str, rc: int) -> None:
    """A stub globus-compute-endpoint that exits `rc`: a wrapper script in tmp, never a link to a real binary."""
    os.makedirs(f"{path}/bin", exist_ok=True)
    with open(f"{path}/bin/globus-compute-endpoint", "w") as f:
        f.write(f"#!/bin/sh\nexit {rc}\n")
    os.chmod(f"{path}/bin/globus-compute-endpoint", 0o755)


def test_teardowns_search_never_globs_into_another_directorys_venv(tmp_path):
    # F3, and its variant on main: HPC_BRIDGE_REMOTE_VENV may still hold a glob (`safe_base` admits one), and the
    # search split `find`'s output unquoted — `<tmp>/a*b/…` also matched `<tmp>/aXb/…`, whose CLI the teardown ran
    mv = ev.managed_venv(ev.short_env_setup(f"{tmp_path}/a*b/gce-venv", python=_PY, gce=_PIN))
    assert mv is not None
    older = f"{mv.base}-endpoint-0.0.1-py{_PY}"
    _cli(mv.key, 1)
    _cli(older, 1)
    _cli(older.replace("/a*b/", "/aXb/"), 0)    # another directory's venv, which works
    (tmp_path / "home").mkdir()
    out = subprocess.run(["bash", "-c", ev.find_script(mv, (ev.HOME_VENV,))], capture_output=True, text=True,
                         env={"HOME": str(tmp_path / "home"), "PATH": "/usr/bin:/bin"}, check=False).stdout
    assert "/aXb/" not in out and "HPCB_CLI=" not in out, out
    _cli(older, 0)                               # its own older venv, which works now: found, as before
    out = subprocess.run(["bash", "-c", ev.find_script(mv, (ev.HOME_VENV,))], capture_output=True, text=True,
                         env={"HOME": str(tmp_path / "home"), "PATH": "/usr/bin:/bin"}, check=False).stdout
    assert f"HPCB_CLI={older}" in out, out


# ---- the live runner: a brought cluster's details may say where its venv goes -----------------------------------------

def test_the_live_manifest_takes_venv_dir_for_a_brought_cluster():
    from live import manifest

    raw = {"facilities": [{"id": "bee", "name": "Bee", "registry": None, "routes": {"personal": "key"},
                           "levels": ["connects"], "needs": {"personal": "SSH with a key"},
                           "details": {"venv_dir": "/scratch/{user}/hpc-bridge"}}]}
    (bee,) = manifest.parse_manifest(raw, registry={})
    assert bee.details == {"venv_dir": "/scratch/{user}/hpc-bridge"}
    # ACES's home allows 10,000 files: its venv goes to its scratch, as its scratch_root does
    aces = next(f for f in manifest.load_manifest(LIVE, registry=None) if f.id == "aces")
    assert ev.venv_dir_problem(aces.details["venv_dir"]) is None
    assert aces.details["venv_dir"].startswith("/scratch/")
