"""Facility routes (docs/hpc-bridge-vault/Planned/Facility routes.md, decided 2026-12-08): a registry entry can offer two
routes into one facility — `facility`, the facility's own multi-user endpoint (its top-level `compute_mep_uuid`), and
`personal`, an endpoint hpc-bridge stands up over SSH (a `personal:` block). Written test-first: every test here ran
red on fc34f00.

1. The entry: `CatalogEntry.route(name)` is a plain single-route entry — the personal one with no `compute_mep_uuid`,
   the block's fields in place, `defaults` merged over the entry's (`partitions` inherited) and an id of its own
   (`<id>-personal`); the facility one without `personal`. Every existing rule holds per route. An entry reached only
   over SSH (Expanse) is one personal route; a facility endpoint alone, one facility route. A top-level `ssh_host`
   beside `compute_mep_uuid` is refused: the SSH route goes in `personal:`.
2. connect_facility(route=…): a two-route facility with no route answers `choose_route` before anything is done, the
   Globus login gate included; each route connects with its own facility class and keys (`facility_key`, the ledger's
   recorded entry); one-route facilities connect as before; an unknown route is refused, naming the routes there are.
3. The startup pin picks a route with HPC_BRIDGE_ROUTE, the facility route by default; `earlier` rebuilds the recorded
   route's facility.
4. list_facilities: `routes: [{route, can, needs}]` replaces `access` / `access_note`; `can` comes from the route's
   shapes.
5. On a facility endpoint the limit is said up front, with one pointer (notices.phrases.personal_route_pointer): its
   personal route where the registry offers one, else the cluster brought as your own — in the connect notice, a
   campaign's terms and abort refusals, submit_job's and open_swarm's refusals, login_shell and a refused shape.
6. The seeds: Anvil offers both routes (its personal route from the retired SSH entry, proven live on 2026-12-08), and
   so does Polaris (its personal route from the bring-your-own probe, proven live on 2026-12-09; red on f8cd233).
   NERSC Perlmutter, ALCF Aurora and ALCF Sophia offer one route each, your own endpoint over SSH, from the probe's
   free checks of 2026-12-11 (red on c4b441e); so does NCSA DeltaAI (red on 8c58223).
"""
from __future__ import annotations

import copy
import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from hpc_bridge import binding, connect, earlier, server
from hpc_bridge.catalog.entry import CatalogEntry
from hpc_bridge.context import AppCtx, facility_key
from hpc_bridge.facility.mep import MEPFacility
from hpc_bridge.facility.remote import SlurmFacility
from hpc_bridge.facility_manager import FacilityManager, Pin
from hpc_bridge.models import ShellOutcome
from hpc_bridge.profile import Profile
from tests.fakes import MEP_UUID, FakeCatalog, FakeFacility, fake_entry, fake_mep_entry
from tests.support.node_block import asks, node_jobs, on_node, submitted, yes  # noqa: F401 - the fixture
from tests.support.runners import _FakeRunner, _Res

SEED_DIR = Path(__file__).resolve().parents[1] / "src" / "hpc_bridge" / "catalog" / "seed"
ANVIL_SSH = Path(__file__).resolve().parent / "catalog_fixtures" / "anvil-ssh.yaml"

PERSONAL = {
    "ssh_host": "anvil.rcac.purdue.edu",
    "auth_method": "ssh-key",
    "allocation": {"command": "mybalance", "parser": "mybalance"},
    "compute": {"scheduler": "slurm", "interface": "ib0",
                "env_setup": "module load anaconda/2024.02-py311 && source {venv}/bin/activate",
                "scratch_root": "/anvil/scratch/{user}/.hpc-bridge"},
    "defaults": {"partition": "debug", "walltime": "00:30:00", "max_workers_per_node": 2},
}


def _raw(**over) -> dict:
    """Anvil's shape: the facility's multi-user endpoint at the top level, the SSH route in `personal:`."""
    raw = {
        "id": "anvil", "facility_key": "purdue", "facility": "Purdue / ACCESS",
        "description": "Anvil: its multi-user endpoint, or your own endpoint over SSH",
        "display_name": "Purdue Anvil", "compute_mep_uuid": MEP_UUID, "ssh_host": None,
        "account_required": True, "account_hint": "your ACCESS project id, lowercased (e.g. abc123456)",
        "compute": {"scheduler": "slurm", "interface": "ib0", "env_setup": "uv pip install -q globus-compute-endpoint",
                    "scratch_root": "$HOME/.hpc-bridge", "endpoint_name": "anvil-mep"},
        "defaults": {"partition": "shared", "walltime": "00:15:00", "max_workers_per_node": 1, "init_blocks": 1,
                     "max_blocks": 1, "extra": {"cores_per_node": 1},
                     "partitions": [{"name": "shared", "kind": "per_core", "cores": 128},
                                    {"name": "debug", "kind": "per_core", "cores": 128}]},
        "personal": copy.deepcopy(PERSONAL),
        "last_validated": "2026-12-08",
        # what the facility endpoint was last proven against (the re-prove tool writes it): the facility route's alone
        "verification": {"verified_on": "2026-10-09", "endpoint_version": "4.16.0"},
    }
    raw.update(over)
    return raw


def _two(**over) -> CatalogEntry:
    return CatalogEntry.model_validate(_raw(**over))


# ================================================================================================================
# 1. the entry
# ================================================================================================================

def test_an_entry_with_a_personal_block_offers_two_routes_the_facility_one_first():
    e = _two()
    assert e.routes() == ("facility", "personal")
    assert fake_entry(id="expanse", facility_key="sdsc").routes() == ("personal",)
    assert fake_mep_entry().routes() == ("facility",)


def test_the_personal_route_is_a_plain_ssh_entry_with_an_id_of_its_own():
    e = _two()
    p = e.route("personal")
    assert p.id == "anvil-personal" and p.subject == "purdue:anvil-personal"
    assert p.compute_mep_uuid is None and p.ssh_host == "anvil.rcac.purdue.edu" and p.personal is None
    assert p.routes() == ("personal",)
    assert p.allocation is not None and p.allocation.parser == "mybalance"
    assert p.compute.env_setup == PERSONAL["compute"]["env_setup"]          # client-side {venv}/{user} allowed here
    assert p.compute.scratch_root == "/anvil/scratch/{user}/.hpc-bridge"
    assert p.compute.endpoint_name is None                                   # derived: hpc-bridge-anvil-personal
    # defaults merged over the entry's: the block's own keys win, the rest (partitions included) inherited
    assert (p.defaults.partition, p.defaults.walltime, p.defaults.max_workers_per_node) == ("debug", "00:30:00", 2)
    assert [s.name for s in p.defaults.partitions or ()] == ["shared", "debug"]
    assert p.defaults.extra is None            # the facility template's own keys stay with the facility route
    # the facility, its account rule and hint are the facility's
    assert (p.facility_key, p.facility, p.account_required, p.account_hint) == (
        e.facility_key, e.facility, e.account_required, e.account_hint)
    assert p.verification is None


def test_the_personal_routes_endpoint_name_never_mixes_with_the_facility_route():
    from hpc_bridge.facility.remote import profile_from_catalog_entry

    prof = profile_from_catalog_entry(_two().route("personal"), user="x-u", account="")
    assert prof.endpoint_name == "hpc-bridge-anvil-personal" and prof.name == "anvil-personal"
    assert "/anvil/scratch/x-u/" in prof.scratch_root


def test_the_facility_route_is_the_entry_without_its_personal_block():
    e = _two()
    f = e.route("facility")
    assert f.id == "anvil" and f.subject == "purdue:anvil" and f.compute_mep_uuid == MEP_UUID
    assert f.personal is None and f.routes() == ("facility",) and f.ssh_host is None
    assert f.compute == e.compute and f.defaults == e.defaults
    assert "personal" not in f.model_dump_json() or '"personal":null' in f.model_dump_json()


def test_a_one_route_entry_is_its_own_route():
    ssh, mep = fake_entry(id="expanse", facility_key="sdsc"), fake_mep_entry()
    assert ssh.route("personal") is ssh and mep.route("facility") is mep


@pytest.mark.parametrize(("entry", "name", "said"), [
    (lambda: fake_entry(id="expanse", facility_key="sdsc"), "facility", ("one route is 'personal'",)),
    (lambda: fake_mep_entry(), "personal", ("one route is 'facility'",)),
    (lambda: _two(), "ssh", ("routes are 'facility'", "and 'personal'")),
], ids=["ssh-only", "facility-only", "no-such-route"])
def test_a_route_the_entry_does_not_offer_is_refused_naming_the_ones_it_does(entry, name, said):
    with pytest.raises(ValueError, match="route") as err:
        entry().route(name)
    for words in said:
        assert words in str(err.value), str(err.value)


def test_the_personal_route_keeps_every_ssh_rule():
    # its scheduler_options go into hpc-bridge's own submit script: written as directives, an account line dropped
    raw = _raw()
    raw["personal"]["compute"]["scheduler_options"] = "-C cpu\n#SBATCH -A someone-else"
    p = CatalogEntry.model_validate(raw).route("personal")
    assert p.compute.scheduler_options == "#SBATCH -C cpu", p.compute.scheduler_options


def test_the_facility_route_keeps_its_rules_too():
    # the top level is still a facility endpoint: client-side templating there is refused as before, while the same
    # forms in the personal block are an SSH route's own
    templated = {"scheduler": "slurm", "interface": "ib0", "env_setup": "source {venv}/bin/activate",
                 "scratch_root": "$HOME/.hpc-bridge"}
    with pytest.raises(ValidationError, match="client-side templating"):
        CatalogEntry.model_validate(_raw(compute=templated))
    raw = _raw()
    raw["personal"]["compute"] = {**templated, "scratch_root": "/scratch/{user}"}
    assert CatalogEntry.model_validate(raw).route("personal").compute.env_setup == "source {venv}/bin/activate"


def test_a_top_level_ssh_host_beside_a_facility_endpoint_is_refused():
    with pytest.raises(ValidationError, match="personal"):
        fake_mep_entry(ssh_host="h.example.edu")
    with pytest.raises(ValidationError, match="personal"):
        CatalogEntry.model_validate(_raw(ssh_host="anvil.rcac.purdue.edu", personal=None))


def test_a_personal_block_on_an_entry_reached_only_over_ssh_is_refused():
    raw = {**fake_entry(id="expanse", facility_key="sdsc").model_dump(mode="json"), "personal": copy.deepcopy(PERSONAL)}
    with pytest.raises(ValidationError, match="personal"):
        CatalogEntry.model_validate(raw)


@pytest.mark.parametrize("bad", [
    {"ssh_host": "anvil; rm -rf /"},                                   # a host that would reach ssh's argv
    {"defaults": {"max_blocks": "many"}},                              # a default the route cannot read
    {"compute": {"scheduler": "slurm"}},                               # compute without its required facts
    {"auth_method": "carrier-pigeon"},
], ids=["host", "defaults", "compute", "auth"])
def test_a_personal_block_that_breaks_a_rule_costs_that_route_on_read_and_is_refused_at_ingest(bad):
    from hpc_bridge.catalog.entry import personal_raw_problems

    raw = _raw()
    raw["personal"] = {**raw["personal"], **bad}
    e = CatalogEntry.model_validate(raw)           # read leniently: the facility route stays
    assert e.routes() == ("facility",) and e.personal is None
    assert personal_raw_problems(raw), raw["personal"]
    assert personal_raw_problems(_raw()) == []


def test_ingest_refuses_a_seed_whose_personal_block_does_not_hold(tmp_path):
    import yaml

    from hpc_bridge.catalog.ingest import ingest

    class _Client:
        def __init__(self):
            self.docs = []

        def ingest(self, index_id, doc):
            self.docs.append(doc)

    raw = _raw()
    raw["personal"]["sshhost"] = raw["personal"].pop("ssh_host")      # a misspelt key
    seed = tmp_path / "bad.yaml"
    seed.write_text(yaml.safe_dump([raw]))
    client = _Client()
    with pytest.raises(ValueError, match="personal"):
        ingest("idx", seed, client)
    assert client.docs == []
    good = tmp_path / "good.yaml"
    good.write_text(yaml.safe_dump([_raw()]))
    assert ingest("idx", good, client) == 1
    assert client.docs[0]["ingest_data"]["gmeta"][0]["content"]["personal"]["ssh_host"] == "anvil.rcac.purdue.edu"


def test_registry_health_checks_each_route_on_its_own(monkeypatch):
    from hpc_bridge.catalog import health

    seen = []
    monkeypatch.setattr(health, "check_ssh", lambda e, **kw: seen.append(e.id) or [])
    health.run_checks([_two(), fake_entry(id="expanse", facility_key="sdsc")], index_id="idx",
                      skip=("index", "facility", "releases", "install"))
    assert seen == ["anvil", "anvil-personal", "expanse"], seen


# ================================================================================================================
# 4. list_facilities
# ================================================================================================================

def test_a_summary_lists_each_route_with_what_it_can_do_and_what_it_needs():
    from hpc_bridge.catalog.entry import CatalogSummary

    assert "routes" in CatalogSummary.model_fields
    assert "access" not in CatalogSummary.model_fields
    s = _two().summary()
    assert [r.route for r in s.routes] == ["facility", "personal"]
    fac, own = s.routes
    assert "compute only" in fac.can and "drain-only" in fac.can and "never cancels" in fac.can, fac.can
    for word in ("Jobs", "swarms", "login"):
        assert word in fac.can, (word, fac.can)
    assert fac.can.startswith("compute only") and own.can.startswith("everything"), own.can
    assert "identity mapped" in fac.needs and "NO ACCOUNT" in fac.needs and "only attaches" in fac.needs
    assert "anvil.rcac.purdue.edu" in own.needs and "key-based SSH" in own.needs
    assert MEP_UUID not in s.model_dump_json()                      # still no raw UUIDs


_KEY_NEEDS = ("SSH bootstrap on {host}: you need an account and key-based SSH there (login name and key from "
              "~/.ssh/config, or HPC_BRIDGE_SSH_USER / HPC_BRIDGE_SSH_KEY); hpc-bridge stands up a personal endpoint "
              "once, then reuses it with no further SSH")
# a second factor, a passcode or a push (NCSA's Duo): tests/test_partition_shapes_delta_route.py, 2026-12-09
_CODE_NEEDS = ("SSH bootstrap on {host}: you need an account there, and its SSH login asks for a second factor every "
               "time (a one-time passcode from an authenticator app or token, or a push you approve). You sign in from "
               "your own terminal, which opens a shared connection hpc-bridge then reuses (login name, and key if you "
               "use one, from ~/.ssh/config, or HPC_BRIDGE_SSH_USER / HPC_BRIDGE_SSH_KEY); hpc-bridge stands up a "
               "personal endpoint once, then reconnects to it with no further SSH, though taking it down may ask for "
               "the second factor again")


async def test_a_routes_needs_follow_how_its_login_signs_in():
    """What a personal route needs follows its `auth_method` (red on fe4b65b): a one-time-code login (`mfa-otp`:
    Polaris's MobilePASS+, Expanse's TOTP) was told to bring "key-based SSH … key from ~/.ssh/config", which ALCF does
    not take. `ssh-key` says what it said. `sfapi` is reserved — nothing reads it, so such a route is bootstrapped over
    SSH exactly as `ssh-key` is — and says what `ssh-key` says."""
    from hpc_bridge.catalog.bundled import BundledCatalog

    def needs(auth_method: str) -> str:
        raw = _raw()
        raw["personal"]["auth_method"] = auth_method
        return CatalogEntry.model_validate(raw).summary().routes[1].needs

    host = "anvil.rcac.purdue.edu"
    assert needs("ssh-key") == _KEY_NEEDS.format(host=host)
    assert needs("mfa-otp") == _CODE_NEEDS.format(host=host)
    assert needs("sfapi") == _KEY_NEEDS.format(host=host)
    # the seeds: Polaris's personal route and Expanse take a one-time code; Anvil's personal route takes a key
    cat = BundledCatalog()
    polaris, expanse, anvil = [await cat.get(fid) for fid in ("polaris", "expanse", "anvil")]
    assert polaris is not None and expanse is not None and anvil is not None
    assert polaris.route_summaries()[1].needs == _CODE_NEEDS.format(host="polaris.alcf.anl.gov")
    assert expanse.route_summaries()[0].needs == _CODE_NEEDS.format(host="login.expanse.sdsc.edu")
    assert anvil.route_summaries()[1].needs == _KEY_NEEDS.format(host=host)


def test_one_route_facilities_list_their_one_route():
    ssh = fake_entry(id="expanse", facility_key="sdsc").summary()
    mep = fake_mep_entry().summary()
    assert [r.route for r in ssh.routes] == ["personal"] and "expanse.example.edu" in ssh.routes[0].needs
    assert [r.route for r in mep.routes] == ["facility"] and "zero SSH" in mep.routes[0].needs


def test_what_a_route_can_do_comes_from_its_shapes():
    from hpc_bridge.catalog.entry import route_can
    from hpc_bridge.shapes import FACILITY_ENDPOINT_SHAPES, SHAPES

    assert MEPFacility.supported_shapes == FACILITY_ENDPOINT_SHAPES == ("compute",)
    assert _two().summary().routes[0].can == route_can(FACILITY_ENDPOINT_SHAPES)
    assert _two().summary().routes[1].can == route_can(SHAPES)
    # a facility endpoint that ever offers a login shape is a full route: the words follow the shapes
    assert route_can(("login", "compute")) == route_can(SHAPES)


async def test_list_facilities_answers_routes(monkeypatch):
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([_two(), fake_entry(id="expanse",
                                                                                      facility_key="sdsc")]))
    out = {s.id: s for s in await server._list_facilities()}
    assert [r.route for r in out["anvil"].routes] == ["facility", "personal"]
    assert [r.route for r in out["expanse"].routes] == ["personal"]
    assert "access" not in out["anvil"].model_dump()


# ================================================================================================================
# 2. connect_facility(route=…)
# ================================================================================================================

class _Status:
    def get_endpoint_status(self, endpoint_id):
        return {"status": "online"}


def _builder(seen: list):
    """_facility_from_entry as the routes need it: the entry it got recorded, a facility endpoint for a facility
    route (no network: a fake status client), an SSH stand-in for a personal one."""
    def build(e, *, account, **_):
        seen.append(e)
        if e.compute_mep_uuid:
            return MEPFacility.from_entry(e, client_factory=_Status)
        f = FakeFacility()
        f.workers = 1
        return f
    return build


async def _run_login(cmd):
    return ShellOutcome(phase="complete", block_state="warm", exit_code=0, stdout="")


def _routes_app() -> AppCtx:
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, "", ""))
    return app


async def _connect(app, monkeypatch, entries=None, facility="anvil", **kw):
    seen: list = []
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog(entries if entries is not None else [_two()]))
    monkeypatch.setattr(binding, "_facility_from_entry", _builder(seen))
    res = await connect._connect_facility(app, facility, run_login=_run_login, **kw)
    return res, seen


async def test_a_two_route_facility_with_no_route_asks_which_before_anything_even_the_login(monkeypatch):
    from tests.test_login import _StubFlow

    app = _routes_app()
    app.login_flow = _StubFlow(required=True)          # a login would be needed: the question comes first
    before = app.facility
    res, seen = await _connect(app, monkeypatch)
    assert res.phase == "choose_route", res
    assert seen == [] and app.facility is before and app.bound_entry is None and app.state.endpoint_id is None
    assert app.login_flow.started == 0                 # no login started either
    assert [r.route for r in res.routes] == ["facility", "personal"]
    assert all(r.can and r.needs for r in res.routes)
    notice = res.notice or ""
    for word in ("campaigns", "Jobs", "swarms", "personal", "quick compute", "facility", "ask once",
                 "connect_facility('anvil', route="):
        assert word in notice, (word, notice)
    assert "Nothing was started" in notice


async def test_a_two_route_facility_is_asked_about_by_any_of_its_names(monkeypatch):
    res, _seen = await _connect(_routes_app(), monkeypatch, facility="purdue:anvil")
    assert res.phase == "choose_route" and "connect_facility('purdue:anvil', route=" in (res.notice or ""), res


async def test_the_facility_route_connects_a_facility_endpoint_and_names_the_personal_one(monkeypatch):
    app = _routes_app()
    res, seen = await _connect(app, monkeypatch, route="facility")
    assert res.phase == "needs_account", res
    assert [e.id for e in seen] == ["anvil"] and seen[0].compute_mep_uuid == MEP_UUID and seen[0].personal is None
    assert isinstance(app.facility, MEPFacility)
    assert app.bound_entry is not None and app.bound_entry.id == "anvil" and app.bound_entry.personal is None
    assert facility_key(app) == "anvil" and app.personal_route == "anvil"
    notice = res.notice or ""
    assert "connect_facility('anvil', route='personal')" in notice, notice
    assert "drain-only" in notice and "Jobs" in notice and "swarms" in notice, notice   # the limit, up front


async def test_the_personal_route_connects_over_ssh_under_an_id_of_its_own(monkeypatch):
    app = _routes_app()
    res, seen = await _connect(app, monkeypatch, route="personal")
    assert res.phase == "needs_account", res
    assert [e.id for e in seen] == ["anvil-personal"]
    assert seen[0].compute_mep_uuid is None and seen[0].ssh_host == "anvil.rcac.purdue.edu"
    assert app.bound_entry is not None and app.bound_entry.id == "anvil-personal"
    assert facility_key(app) == "anvil-personal" and app.personal_route is None
    # what the ledger records of this binding is the personal route's own entry: a cold stop rebuilds THIS route
    recorded = CatalogEntry.model_validate_json(app.bound_entry.model_dump_json())
    assert recorded.routes() == ("personal",) and recorded.id == "anvil-personal"


async def test_a_route_once_chosen_is_not_asked_again_this_session(monkeypatch):
    app = _routes_app()
    first, _ = await _connect(app, monkeypatch, route="personal")
    assert first.phase == "needs_account", first
    again, seen = await _connect(app, monkeypatch)
    assert again.phase != "choose_route", again
    assert [e.id for e in seen] == ["anvil-personal"]
    switch, seen = await _connect(app, monkeypatch, route="facility")     # an explicit route switches (a re-bind)
    assert switch.phase == "needs_account" and [e.id for e in seen] == ["anvil"], switch


def _two_route_seeds() -> list[str]:
    from hpc_bridge.catalog.bundled import BundledCatalog

    return [e.id for e in BundledCatalog().entries() if len(e.routes()) == 2]


def test_the_seeds_with_two_routes():
    assert {"anvil", "crux", "delta", "polaris"} <= set(_two_route_seeds())


@pytest.mark.parametrize("fid", _two_route_seeds())
async def test_the_name_answers_give_a_personal_route_connects_to_it(monkeypatch, fid):
    """On `crux`'s personal route a job's terms, its envelope and node_telemetry say `"facility": "crux-personal"`, and
    a connect of that name answered needs_facility_details (Crux, 2026-12). It is the connect of `crux` by that route."""
    from hpc_bridge.catalog.bundled import BundledCatalog

    entries = BundledCatalog().entries()
    app = _routes_app()
    first, _ = await _connect(app, monkeypatch, entries=entries, facility=fid, route="personal")
    name = facility_key(app)
    assert first.phase == "needs_account" and name == f"{fid}-personal", first
    for given in ({}, {"route": "personal"}, {"ssh_host": app.bound_entry.ssh_host}):
        app = _routes_app()
        res, seen = await _connect(app, monkeypatch, entries=entries, facility=name, **given)
        assert res == first and [e.id for e in seen] == [name], res
        assert app.route_chosen == {fid: "personal"} and facility_key(app) == name
    res, seen = await _connect(_routes_app(), monkeypatch, entries=entries, facility=app.bound_entry.subject)
    assert res.phase == "needs_account" and [e.subject for e in seen] == [app.bound_entry.subject], res
    again, seen = await _connect(app, monkeypatch, entries=entries, facility=fid)     # the route is the session's now
    assert again.phase == "needs_account" and [e.id for e in seen] == [name], again


async def test_a_reconnect_by_the_personal_routes_name_renews_what_the_session_has(monkeypatch):
    app = _routes_app()
    await _connect(app, monkeypatch, route="personal")
    held = list(app.facility_manager.contexts)
    assert connect.renews(app, "anvil-personal", None) is held[-1] and held[-1].key == "anvil-personal"
    res, _ = await _connect(app, monkeypatch, facility="anvil-personal")
    assert res.phase == "needs_account" and [id(c) for c in app.facility_manager.contexts] == [id(c) for c in held], res


async def test_the_personal_routes_name_with_the_other_route_is_refused(monkeypatch):
    app = _routes_app()
    res, seen = await _connect(app, monkeypatch, facility="anvil-personal", route="facility")
    assert res.phase == "failed" and seen == [] and app.route_chosen == {}, res
    assert "connect_facility('anvil', route='facility')" in res.notice and "Nothing was started" in res.notice


async def test_an_entry_of_its_own_by_such_a_name_is_what_the_name_means(monkeypatch):
    own = fake_entry(id="anvil-personal", facility_key="lab")
    res, seen = await _connect(_routes_app(), monkeypatch, entries=[_two(), own], facility="anvil-personal")
    assert res.phase == "needs_account" and seen == [own], res


@pytest.mark.parametrize(("entries", "name"), [
    (lambda: [fake_entry(id="expanse", facility_key="sdsc")], "expanse-personal"),
    (lambda: [fake_mep_entry()], "globus1-personal"),
    (lambda: [_two()], "delta-personal"),
    (lambda: [_two()], "-personal"),
    (lambda: [_two()], "personal"),
], ids=["ssh-only", "facility-only", "not-in-the-registry", "no-name", "the-word"])
async def test_no_other_facility_answers_to_such_a_name(monkeypatch, entries, name):
    """One route has no second name, so the name stays free for a cluster of the user's own."""
    app = _routes_app()
    res, seen = await _connect(app, monkeypatch, entries=entries(), facility=name)
    assert res.phase != "needs_account" and seen == [] and app.route_chosen == {}, res
    if "-personal" in name[1:]:
        assert (res.phase, res.facility) == ("needs_facility_details", name), res


async def test_a_configuration_of_the_users_own_keeps_such_a_name(monkeypatch):
    """Given now, held by the session, or dropped after its bring-up failed: the name is the user's."""
    from hpc_bridge.models import FacilityDetails

    details = FacilityDetails(ssh_host="h.example.edu", interface="ib0", env_setup="true", scratch_root="/s/{user}",
                              partition="main")
    app, failed, read = _routes_app(), _routes_app(), _routes_app()
    failed.failed_details["anvil-personal"] = connect.FailedDetails("h.example.edu", "it did not come up")
    read.from_cache["anvil-personal"] = "h.example.edu"
    for on, given in ((app, details), (app, None), (failed, None), (read, None)):
        res, seen = await _connect(on, monkeypatch, facility="anvil-personal", details=given)
        assert res.phase == "needs_account" and [(e.id, e.ssh_host) for e in seen] == [
            ("anvil-personal", "h.example.edu")], res
        assert on.route_chosen == {}


async def test_a_host_named_beside_such_a_name_is_the_one_reached(monkeypatch):
    """A cluster of the user's own by that name, in a later session: the call names its host, as the tool asks of a
    reconnect. It is never answered with the registry's machine, whether or not a configuration is saved for the host."""
    from hpc_bridge.models import ConnectFacilityResult, FacilityDetails

    asked = []

    async def ask(facility, ssh_host, *a, **k):
        asked.append((facility, ssh_host))
        return ConnectFacilityResult(phase="needs_facility_details", facility=facility, notice="asked")

    monkeypatch.setattr(connect, "_propose_or_ask", ask)
    res, seen = await _connect(_routes_app(), monkeypatch, facility="anvil-personal", ssh_host="h.example.edu")
    assert seen == [] and asked == [("anvil-personal", "h.example.edu")], res
    details = FacilityDetails(ssh_host="h.example.edu", interface="ib0", env_setup="true", scratch_root="/s/{user}",
                              partition="main")
    first = _routes_app()
    await _connect(first, monkeypatch, facility="anvil-personal", details=details)
    binding._facility_store().put("h.example.edu", details.model_dump())                 # (as a proven one is saved)
    app = _routes_app()
    res, seen = await _connect(app, monkeypatch, facility="anvil-personal", ssh_host="h.example.edu")
    assert res.phase == "needs_account" and [e.ssh_host for e in seen] == ["h.example.edu"], res
    assert app.route_chosen == {} and len(asked) == 1


async def test_such_a_name_never_means_the_users_own_cluster_by_the_plain_one(monkeypatch):
    """A cluster of the user's own that this session holds as `anvil` has no other route, and records that say
    `anvil-personal` are of the registry's machine."""
    from hpc_bridge.models import FacilityDetails

    app = _routes_app()
    details = FacilityDetails(ssh_host="h.example.edu", interface="ib0", env_setup="true", scratch_root="/s/{user}",
                              partition="main")
    await _connect(app, monkeypatch, facility="anvil", details=details)
    res, seen = await _connect(app, monkeypatch, facility="anvil-personal")
    assert (res.phase, seen, app.route_chosen) == ("needs_facility_details", [], {}), res


async def test_in_an_outage_such_a_name_is_read_from_the_offline_copy(monkeypatch):
    """One read of the registry, whose retries take 11–22 s; what an earlier connect kept of the facility serves."""
    cat = _CountingCatalog([_two()], fail=99)
    seen: list = []
    monkeypatch.setattr(binding, "make_catalog", lambda: cat)
    monkeypatch.setattr(binding, "_facility_from_entry", _builder(seen))
    monkeypatch.setattr(binding, "local_catalog_entry", {"anvil": _two()}.get)
    res = await connect._connect_facility(_routes_app(), "anvil-personal", run_login=_run_login)
    assert res.phase == "needs_account" and [e.id for e in seen] == ["anvil-personal"] and cat.reads == 1, res
    monkeypatch.setattr(binding, "local_catalog_entry", {}.get)                        # nothing kept: the outage is said
    res = await connect._connect_facility(_routes_app(), "anvil-personal", run_login=_run_login)
    assert "registry" in res.notice and "503" in res.notice and len(seen) == 1 and cat.reads == 2, res


def test_the_re_bind_guard_knows_the_facility_by_such_a_name(monkeypatch):
    """`target_key`, from local data alone: a name it does not place leaves calls on the facility free to start while
    the connect re-binds it."""
    own = fake_entry(id="lab-personal", facility_key="lab")
    monkeypatch.setattr(binding, "local_catalog_entry", {
        "anvil": _two(), "expanse": fake_entry(id="expanse", facility_key="sdsc"), "lab": _two(id="lab"),
        "lab-personal": own}.get)
    app = _routes_app()
    app.route_chosen["anvil"] = "facility"                                             # the name says which one, still
    key = {(n, r): connect.target_key(app, n, None, None, r) for n, r in (
        ("anvil-personal", None), ("anvil-personal", "personal"), ("anvil-personal", "facility"),
        ("expanse-personal", None), ("lab-personal", None))}
    assert connect.target_key(app, "anvil-personal", "h.example.edu", None, None) is None        # another host's: not it
    assert connect.target_key(app, "anvil-personal", "anvil.rcac.purdue.edu", None, None) == "anvil-personal"
    assert key == {("anvil-personal", None): "anvil-personal", ("anvil-personal", "personal"): "anvil-personal",
                   ("anvil-personal", "facility"): None, ("expanse-personal", None): None,
                   ("lab-personal", None): "lab-personal"}


async def test_each_route_builds_its_own_facility_class(monkeypatch):
    monkeypatch.setenv("HPC_BRIDGE_SSH_USER", "x-u")
    monkeypatch.delenv("HPC_BRIDGE_MACHINE", raising=False)
    e = _two()
    fac = binding._facility_from_entry(e.route("facility"), account="")
    assert isinstance(fac, MEPFacility) and fac.endpoint_id == MEP_UUID
    own = binding._facility_from_entry(e.route("personal"), account="")
    assert isinstance(own, SlurmFacility)
    assert own.profile.endpoint_name == "hpc-bridge-anvil-personal" and own.profile.partition == "debug"


async def test_one_route_facilities_connect_as_before(monkeypatch):
    app = _routes_app()
    ssh = fake_entry(id="expanse", facility_key="sdsc")
    res, seen = await _connect(app, monkeypatch, entries=[ssh], facility="expanse")
    assert res.phase == "needs_account" and [e.id for e in seen] == ["expanse"] and seen[0] is ssh, res
    app2 = _routes_app()
    mep = fake_mep_entry()
    res, seen = await _connect(app2, monkeypatch, entries=[mep], facility="globus1")
    assert res.phase == "needs_account" and seen == [mep] and isinstance(app2.facility, MEPFacility), res
    assert app2.personal_route is None
    # a facility endpoint with no personal route: the pointer says to bring the cluster as your own
    assert "ssh_host=" in (res.notice or "") and "route='personal'" not in (res.notice or ""), res.notice


@pytest.mark.parametrize(("entries", "facility", "route", "said"), [
    (lambda: [fake_entry(id="expanse", facility_key="sdsc")], "expanse", "facility", "'personal'"),
    (lambda: [fake_mep_entry()], "globus1", "personal", "'facility'"),
    (lambda: [_two()], "anvil", "ssh", "or 'personal'"),
    (list, "my-cluster", "facility", "personal"),
], ids=["ssh-only", "facility-only", "no-such-route", "not-in-the-registry"])
async def test_a_route_that_is_not_there_is_refused_naming_the_ones_that_are(monkeypatch, entries, facility, route,
                                                                              said):
    probed = []

    async def no_probe(*a, **k):
        probed.append(a)
        raise AssertionError("no probe for a refused route")

    monkeypatch.setattr(connect, "_propose_or_ask", no_probe)
    app = _routes_app()
    res, seen = await _connect(app, monkeypatch, entries=entries(), facility=facility, route=route,
                               ssh_host="login.example.edu")
    assert res.phase == "failed" and said in (res.notice or "") and "Nothing was started" in (res.notice or ""), res
    assert seen == [] and probed == [] and app.bound_entry is None


async def test_a_facility_route_is_refused_for_a_cluster_of_your_own(monkeypatch):
    from hpc_bridge.models import FacilityDetails

    app = _routes_app()
    details = FacilityDetails(ssh_host="h.example.edu", interface="ib0", env_setup="true", scratch_root="/s/{user}",
                              partition="main")
    res, seen = await _connect(app, monkeypatch, entries=[], facility="byo", details=details, route="facility")
    assert res.phase == "failed" and "personal" in (res.notice or ""), res
    assert seen == [] and "byo" not in app.session_facilities


async def test_a_configuration_the_session_holds_is_settled_as_it_stands(monkeypatch):
    # a live check puts a seed's FACILITY route in the session to prove it: it
    # connects with no question and no registry read; a two-route entry held there is asked about like the registry's
    reads = []
    monkeypatch.setattr(binding, "make_catalog", lambda: reads.append(1) or FakeCatalog([]))
    seen: list = []
    monkeypatch.setattr(binding, "_facility_from_entry", _builder(seen))
    app = _routes_app()
    app.session_facilities["anvil"] = _two().route("facility")
    res = await connect._connect_facility(app, "anvil", run_login=_run_login)
    assert res.phase == "needs_account" and [e.id for e in seen] == ["anvil"] and reads == [], res
    app2 = _routes_app()
    app2.session_facilities["anvil"] = _two()
    res = await connect._connect_facility(app2, "anvil", run_login=_run_login)
    assert res.phase == "choose_route" and reads == [], res


async def test_the_server_tool_takes_a_route(monkeypatch):
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([_two()]))
    seen: list = []
    monkeypatch.setattr(binding, "_facility_from_entry", _builder(seen))
    app = _routes_app()
    res = await server._connect_facility(app, "anvil", route="facility")
    assert res.phase == "needs_account" and [e.id for e in seen] == ["anvil"], res


# ================================================================================================================
# 3. the startup pin, and earlier's rebuild
# ================================================================================================================

def _pin(monkeypatch, *, machine="anvil", route=None, entries=None):
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog(entries if entries is not None else [_two()]))
    monkeypatch.setenv("HPC_BRIDGE_MACHINE", machine)
    monkeypatch.setenv("HPC_BRIDGE_SSH_USER", "x-u")
    monkeypatch.setenv("HPC_BRIDGE_ACCOUNT", "abc123456")
    for v in ("HPC_BRIDGE_SSH_HOST", "HPC_BRIDGE_PARTITION", "HPC_BRIDGE_ENDPOINT_ID"):
        monkeypatch.delenv(v, raising=False)
    if route is None:
        monkeypatch.delenv("HPC_BRIDGE_ROUTE", raising=False)
    else:
        monkeypatch.setenv("HPC_BRIDGE_ROUTE", route)


async def test_a_pin_takes_the_facility_route_by_default(monkeypatch):
    _pin(monkeypatch)
    manager = FacilityManager()
    fac = await binding.make_facility(manager)
    assert isinstance(fac, MEPFacility)
    assert manager.pin.entry.id == "anvil" and manager.pin.offer == "anvil"
    assert manager.pin.entry.personal is None


async def test_hpc_bridge_route_pins_the_personal_route(monkeypatch):
    _pin(monkeypatch, route="personal")
    manager = FacilityManager()
    fac = await binding.make_facility(manager)
    assert isinstance(fac, SlurmFacility) and fac.profile.endpoint_name == "hpc-bridge-anvil-personal"
    assert fac.profile.account == "abc123456"
    assert manager.pin.entry.id == "anvil-personal" and manager.pin.offer is None


@pytest.mark.parametrize(("entries", "machine", "route"), [
    (lambda: [fake_entry(id="expanse", facility_key="sdsc")], "expanse", "facility"),
    (lambda: [_two()], "anvil", "ssh"),
], ids=["not-offered", "no-such-route"])
async def test_a_pinned_route_that_is_not_there_fails_the_pin_naming_the_routes(monkeypatch, entries, machine, route):
    _pin(monkeypatch, machine=machine, route=route, entries=entries())
    manager = FacilityManager()
    with pytest.raises(RuntimeError, match="route"):
        await binding.make_facility(manager)
    assert manager.pin is None


async def test_the_pinned_facility_routes_offer_reaches_the_session(monkeypatch):
    from hpc_bridge.server import lifespan, mcp

    _pin(monkeypatch)
    async with lifespan(mcp) as session:
        app = session.app
        assert app.personal_route == "anvil" and app.pinned_machine == "anvil"
    _pin(monkeypatch, route="personal")
    async with lifespan(mcp) as session:
        app = session.app
        assert app.personal_route is None and app.pinned_machine == "anvil-personal"


async def test_a_pin_of_a_one_route_facility_is_as_before(monkeypatch):
    _pin(monkeypatch, machine="expanse", entries=[fake_entry(id="expanse", facility_key="sdsc")])
    manager = FacilityManager()
    fac = await binding.make_facility(manager)
    assert isinstance(fac, SlurmFacility) and (manager.pin.entry.id, manager.pin.offer) == ("expanse", None)


@pytest.mark.parametrize(("name", "cls"), [("facility", MEPFacility), ("personal", SlurmFacility)])
async def test_earlier_rebuilds_the_recorded_routes_facility(monkeypatch, name, cls):
    monkeypatch.setenv("HPC_BRIDGE_SSH_USER", "x-u")
    entry = _two().route(name)
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    fac, got, why = await earlier._facility(app, [{"entry": entry.model_dump_json(), "facility": entry.id}])
    assert why is None and isinstance(fac, cls) and got is not None and got.id == entry.id, why


def test_a_session_on_one_route_never_claims_the_other_routes_records(monkeypatch):
    e = _two()
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.bound_entry = e.route("facility")
    mine = {"entry": e.route("facility").model_dump_json()}
    other = {"entry": e.route("personal").model_dump_json()}
    assert earlier._of_session(app, mine) and not earlier._of_session(app, other)
    # a session pinned to a route (HPC_BRIDGE_MACHINE=anvil, HPC_BRIDGE_ROUTE=…) claims that route's records alone:
    # the facility route's id is the machine's, so by name alone a personal pin would have claimed it too
    monkeypatch.setenv("HPC_BRIDGE_MACHINE", "anvil")
    for name, own, theirs in (("personal", other, mine), ("facility", mine, other)):
        pinned = AppCtx(facility=FakeFacility(), profile=Profile())
        pinned.facility_manager.pin = Pin(machine="anvil", entry=e.route(name), choice=("anvil", name))
        assert earlier._of_session(pinned, own) and not earlier._of_session(pinned, theirs), name


# ================================================================================================================
# 5. the limit up front, with one pointer
# ================================================================================================================

def _mep_app(personal: str | None) -> AppCtx:
    app = AppCtx(facility=MEPFacility.from_entry(fake_mep_entry(), client_factory=_Status), profile=Profile())
    app.bound_entry = fake_mep_entry()
    app.personal_route = personal
    return app


def _points_at_personal(text: str | None, fid: str = "globus1") -> None:
    assert (f"Your own endpoint over SSH lifts these limits: connect_facility('{fid}', route='personal')"
            in (text or "")), text


def _points_at_your_own(text: str | None, fid: str = "globus1") -> None:
    t = text or ""
    assert "Your own endpoint over SSH lifts these limits: bring the cluster as your own with connect_facility(" in t, t
    assert "ssh_host=" in t and f"under a name other than '{fid}'" in t, t
    assert "route='personal'" not in t and "as your own:" not in t, t      # one colon (review round 1, N5)


def test_the_pointer_names_the_personal_route_or_the_cluster_as_your_own():
    from hpc_bridge.notices.phrases import personal_route_pointer

    _points_at_personal(personal_route_pointer(_mep_app("globus1")))
    _points_at_your_own(personal_route_pointer(_mep_app(None)))
    for p in (personal_route_pointer(_mep_app("globus1")), personal_route_pointer(_mep_app(None))):
        for product in ("Claude", "Codex", "Hermes", "loam"):      # consumer-neutral
            assert product not in p, p


def test_a_refused_shape_carries_the_pointer():
    from hpc_bridge import warmth

    _points_at_personal(warmth._shape_reject(_mep_app("globus1"), "login"))
    _points_at_your_own(warmth._shape_reject(_mep_app(None), "login"))


async def test_login_shell_on_a_facility_endpoint_carries_the_pointer():
    _points_at_personal((await server._login_shell(_mep_app("globus1"), "sinfo")).notice)
    _points_at_your_own((await server._login_shell(_mep_app(None), "sinfo")).notice)


async def test_submit_jobs_facility_refusal_carries_the_pointer_not_an_alcf_line():
    from hpc_bridge import sched_jobs

    for personal, check in (("globus1", _points_at_personal), (None, _points_at_your_own)):
        out = await sched_jobs.submit_job(_mep_app(personal), command="true")
        assert out.phase == "refused" and out.reason == "mep", out
        check(out.notice)
        assert "ALCF" not in (out.notice or ""), out.notice


async def test_open_swarm_without_a_login_shape_carries_the_pointer(tmp_path, monkeypatch):
    from tests.swarm_world import pbs_world
    from tests.test_swarm_phase2 import COORD, _fake_globus
    from tests.test_swarm_phase3 import SHARED, _as

    _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    w.app.facility.supported_shapes = ("compute",)                          # a facility's multi-user endpoint
    w.app.personal_route = "fakehpc"
    out = await _as(w.app, COORD, "open_swarm", **SHARED)
    assert out.phase == "refused" and out.reason == "no_login_shape", out
    _points_at_personal(out.notice, "fakehpc")


async def test_the_connect_notice_on_a_facility_endpoint_says_the_limit_up_front(monkeypatch):
    app = _routes_app()
    res, _seen = await _connect(app, monkeypatch, route="facility")
    _points_at_personal(res.notice, "anvil")
    notice = res.notice or ""
    assert notice.index("drain-only") < notice.index("connect_facility('anvil', route='personal')"), notice


# a campaign on a facility endpoint: its terms and its abort refusals carry the pointer -------------------------------

async def _routes_mep_world(tmp, monkeypatch):
    """test_campaign_phase3b's Polaris world, bound through the real connect path to the facility route of an entry
    that offers a personal route too."""
    from tests.support.facility_world import _Block, _Meta, _Runners
    from tests.test_campaign_phase3b import JOB, REAL_SCHEMA, REAL_TEMPLATE, _polaris_entry

    base = _polaris_entry()
    entry = CatalogEntry.model_validate({**base.model_dump(mode="json"), "personal": {
        "ssh_host": "polaris.alcf.anl.gov",
        "compute": {"scheduler": "pbs", "interface": "hsn0", "env_setup": "source {venv}/bin/activate",
                    "scratch_root": "/home/{user}/.hpc-bridge"},
        "defaults": {"partition": "debug"}}})
    meta = _Meta(REAL_TEMPLATE, REAL_SCHEMA)
    fac = MEPFacility.from_entry(entry.route("facility"), client_factory=lambda: meta)
    app = AppCtx(facility=fac, profile=Profile())
    app.meta = meta
    app.runners = _Runners(_Block(tmp, MEP_UUID, scheduler="pbs", job=JOB, pin="0", workers=4))
    app.runner_factory = app.runners
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([entry]))
    monkeypatch.setattr(binding, "_facility_from_entry", lambda e, *, account, **_: fac)
    res = await server._connect_facility(app, "polaris", route="facility")
    assert app.state.endpoint_id == MEP_UUID and app.personal_route == "polaris", res
    app.batch_autoloop = False
    return app


async def test_a_facility_campaigns_terms_name_the_personal_route(tmp_path, monkeypatch):
    from tests.test_campaign_phase3b import _open

    app = await _routes_mep_world(tmp_path, monkeypatch)
    ask = await _open(app)
    assert ask.phase == "needs_confirmation", ask
    assert "drain" in ask.terms.binds, ask.terms.binds
    _points_at_personal(ask.terms.binds, "polaris")


async def test_a_facility_campaigns_terms_without_a_personal_route_say_bring_your_own(tmp_path, monkeypatch):
    from tests.test_campaign_phase3b import _open, _polaris

    app = await _polaris(tmp_path, monkeypatch)
    ask = await _open(app)
    assert ask.phase == "needs_confirmation", ask
    _points_at_your_own(ask.terms.binds, "polaris")


async def test_an_at_deadline_abort_refusal_names_the_personal_route(tmp_path, monkeypatch):
    from tests.test_campaign_phase3b import ENV, _open

    app = await _routes_mep_world(tmp_path, monkeypatch)
    out = await _open(app, envelope={**ENV, "at_deadline": "abort"}, confirm_spend=True)
    assert out.phase == "refused" and out.reason == "invalid", out
    _points_at_personal(out.notice, "polaris")


async def test_a_facility_campaigns_abort_refusal_names_the_personal_route(tmp_path, monkeypatch):
    """Review round 1, should-fix 1: the refusal says THIS campaign stays drain-only — it stays on the endpoint it
    started on, so a connect to the personal route never makes it abortable — and that a campaign opened on your own
    endpoint can be aborted; the pointer is for that next campaign."""
    from tests.test_campaign_phase3b import _opened

    app = await _routes_mep_world(tmp_path, monkeypatch)
    _ask, out = await _opened(app)
    r = await server._cancel(app, out.campaign.campaign_id, "abort")
    notice = r.notice or ""
    assert r.status == "refused" and "drain" in notice, r
    assert "stays on the endpoint it started on" in notice, notice
    assert "A campaign opened on your own endpoint can be aborted" in notice, notice
    assert notice.index("stays on the endpoint it started on") < notice.index("lifts these limits"), notice
    _points_at_personal(r.notice, "polaris")


# ================================================================================================================
# 6. the seeds
# ================================================================================================================

async def test_the_anvil_seed_offers_both_routes_its_personal_one_from_the_retired_ssh_entry():
    import yaml

    from hpc_bridge.catalog.bundled import BundledCatalog

    anvil = await BundledCatalog().get("anvil")
    assert anvil is not None and anvil.routes() == ("facility", "personal")
    assert anvil.compute_mep_uuid == "5aafb4c1-27b2-40d8-a038-a0277611868f" and anvil.ssh_host is None
    old = yaml.safe_load(ANVIL_SSH.read_text())[0]
    p = anvil.route("personal")
    assert p.ssh_host == old["ssh_host"] and p.auth_method == old["auth_method"]
    assert p.allocation is not None and p.allocation.model_dump() == old["allocation"]
    for key in ("scheduler", "interface", "env_setup", "scratch_root"):
        assert getattr(p.compute, key) == old["compute"][key], key
    for key in ("partition", "walltime", "max_workers_per_node", "nodes_per_block", "max_blocks"):
        assert getattr(p.defaults, key) == old["defaults"][key], key
    # The live free check of 2026-12-08 (bootstrap over SSH, the login shape, teardown) proved it.
    assert anvil.personal is not None and str(anvil.personal.verified_on) == "2026-12-08"
    assert p.defaults.partitions and {s.name for s in p.defaults.partitions} >= {"debug", "shared"}


async def test_the_polaris_seed_offers_both_routes_its_personal_one_proven_live_on_2026_12_09():
    """Polaris's personal route (red on f8cd233), from the free live check of 2026-12-09: hpc-bridge's bring-your-own
    probe of the login node, the config it proposed as confirmed (`hsn0`, a scratch on the shared /home), the bring-up,
    `qstat -Q` and `pbsnodes -a` through the login shape, a teardown to `down`; nothing billed. Every ALCF login takes a
    MobilePASS+ passcode, so the route is the curated one-time-code login (`mfa-otp`: the handoff comes before any SSH).
    Its env_setup is hpc-bridge's own venv line, which the bring-up builds over SSH; its blocks name the filesystems
    they use, as Polaris's queues require: `home`, and `eagle` for the projects' data."""
    from hpc_bridge.catalog.bundled import BundledCatalog
    from hpc_bridge.catalog.ingest import ingest
    from hpc_bridge.facility import endpoint_venv
    from hpc_bridge.facility.remote import profile_from_catalog_entry

    polaris = await BundledCatalog().get("polaris")
    assert polaris is not None and polaris.routes() == ("facility", "personal")
    assert polaris.compute_mep_uuid == "9a947ba5-f537-4681-acf3-cc66485aadec" and polaris.ssh_host is None
    p = polaris.route("personal")
    assert p.id == "polaris-personal" and p.subject == "alcf:polaris-personal" and p.compute_mep_uuid is None
    assert p.ssh_host == "polaris.alcf.anl.gov" and p.auth_method == "mfa-otp" and p.allocation is None
    assert (p.compute.scheduler, p.compute.interface) == ("pbs", "hsn0")
    assert p.compute.scratch_root == "/home/{user}/.hpc-bridge"
    assert endpoint_venv.is_line(p.compute.env_setup), p.compute.env_setup      # hpc-bridge's own venv line
    assert p.compute.scheduler_options == "#PBS -l filesystems=home:eagle"
    assert (p.defaults.partition, p.defaults.walltime, p.defaults.nodes_per_block, p.defaults.max_blocks) == (
        "debug", "00:30:00", 1, 1)
    debug = next(s for s in p.defaults.partitions or () if s.name == "debug")   # the entry's, inherited: whole nodes
    assert debug.kind == "whole_node" and debug.gpus == 4 and p.defaults.extra is None
    assert "MyProject" in (p.account_hint or "") and p.account_required            # the facility's placeholder hint
    # the endpoint and its venv: its own name, never the facility route's; {user} and {venv} resolved at the bootstrap
    prof = profile_from_catalog_entry(p, user="x-u", account="")
    assert prof.endpoint_name == "hpc-bridge-polaris-personal" and prof.name == "polaris-personal"
    assert prof.scratch_root == "/home/x-u/.hpc-bridge"
    assert endpoint_venv.managed_venv(prof.env_setup) is not None, prof.env_setup  # one the bring-up builds
    # proven per route: the facility endpoint by its re-prove, the personal route by the free check
    assert polaris.personal is not None and str(polaris.personal.verified_on) == "2026-12-09"
    assert {r.route: r.proven for r in polaris.route_summaries()} == {
        # (the live runner writes the facility route's date at each pass)
        "facility": f"proven live on {polaris.verification.verified_on}", "personal": "proven live on 2026-12-09"}
    # the curator's ingest takes the seed as it stands (a fake index client: nothing is published)
    docs: list = []
    client = type("_Client", (), {"ingest": lambda self, index_id, doc: docs.append(doc)})()
    assert ingest("idx", SEED_DIR / "alcf-polaris.yaml", client) == 1
    assert docs[0]["ingest_data"]["gmeta"][0]["content"]["personal"]["ssh_host"] == "polaris.alcf.anl.gov"


@pytest.mark.parametrize(("fid", "least", "take_one", "take_eight"), [
    ("polaris", 10, "debug, debug-scaling, preemptable, capacity", "debug-scaling, preemptable"),
    ("aurora", 256, "debug, debug-scaling, capacity", "debug-scaling, capacity"),
])
@pytest.mark.usefixtures("node_jobs")
async def test_a_one_node_block_on_an_alcf_prod_queue_is_refused_not_proposed(tmp_path, fid, least, take_one, take_eight):
    """Polaris's `prod` takes 10 nodes or more (qstat -Qf, 2026-12-28: resources_min.nodect = 10), and Aurora's 256
    (qstat -Qf, 2026-12-11). The refusal on Polaris's facility route: tests/test_facility_cores.py."""
    from hpc_bridge.catalog.bundled import BundledCatalog
    from tests.test_resource_requests import _app

    entry = await BundledCatalog().get(fid)
    for route in entry.routes():
        shapes = {s.name: s.min_nodes_per_job for s in entry.route(route).defaults.partitions}
        assert shapes["prod"] == least and not any(v for n, v in shapes.items() if n != "prod"), shapes
    w = on_node(_app(partitions=entry.defaults.partitions, scheduler="pbs", partition="debug", scheduler_options=None),
                tmp_path)
    res = await server._ensure_endpoint_up(w.app, shape="compute", partition="prod")
    assert f"queue 'prod' takes no job of fewer than {least} nodes" in res.notice and submitted(w) == [], res.notice
    assert take_one in res.notice
    assert res.block is None or res.block.queue != "prod", res.block
    eight = await server._ensure_endpoint_up(w.app, shape="compute", partition="prod", nodes=8)
    assert f"or another queue ({take_eight})." in eight.notice, eight.notice                  # those that take 8
    enough = await server._ensure_endpoint_up(w.app, shape="compute", partition="prod", nodes=least)
    assert enough.status == "needs_confirmation" and (enough.block.queue, enough.block.nodes) == ("prod", least), enough


@pytest.mark.parametrize("fid", ["polaris", "crux"])
async def test_each_route_of_an_alcf_facility_names_both_filesystems_once_in_its_own_place(fid):
    """The facility route in the template's own key (`defaults.extra`), which replaces its default of `home` alone; the
    personal route in its `compute`, for hpc-bridge's own submit script, with nothing of the template's."""
    from hpc_bridge.catalog.bundled import BundledCatalog
    from hpc_bridge.facility.remote import profile_from_catalog_entry

    entry, line = await BundledCatalog().get(fid), "#PBS -l filesystems=home:eagle"
    f, p = entry.route("facility"), entry.route("personal")
    assert f.defaults.extra == {"scheduler_options": line} and f.compute.scheduler_options is None
    assert p.defaults.extra is None and p.compute.scheduler_options == line
    assert "extra" not in entry.personal.defaults
    assert profile_from_catalog_entry(p, user="x-u", account="").scheduler_options == line


async def test_the_crux_seed_offers_both_routes_proven_live():
    """ALCF Crux (added 2026-12-10), Polaris's CPU-only sibling: its facility endpoint (the template Polaris's with
    `system=crux`), re-proven on a billed debug block, and a personal route from the free bring-up on a login node
    (`hsn0`, a scratch on the shared /home, MobilePASS+). Crux hands out whole nodes on its general queues (pbsnodes:
    sharing=force_exclhost); the probe read them as per-core (12 single users' nodes, shared, tied to their own queues by
    a resource it does not read), so the curated partitions say whole_node, and the personal route inherits them."""
    from hpc_bridge.catalog.bundled import BundledCatalog
    from hpc_bridge.catalog.ingest import ingest
    from hpc_bridge.facility import endpoint_venv
    from hpc_bridge.facility.remote import profile_from_catalog_entry

    crux = await BundledCatalog().get("crux")
    assert crux is not None and crux.routes() == ("facility", "personal")
    assert (await BundledCatalog().get("alcf-crux")).id == "crux"                       # the bundled alias
    # the facility route: the facility's own install (no worker_init), its queue under the template's name
    assert crux.compute_mep_uuid == "fd8b54bb-9452-411d-8e3a-09408156a886" and crux.ssh_host is None
    assert crux.facility_key == "alcf" and crux.account_required and "MyProject" in (crux.account_hint or "")
    assert crux.compute.scheduler == "pbs" and crux.compute.env_setup == "" and crux.compute.worker_env is None
    assert crux.compute.key_map == {"partition": "queue"}
    assert crux.defaults.partition == "debug" and crux.defaults.walltime == "00:15:00"
    shapes = {s.name: s for s in crux.defaults.partitions or ()}
    assert set(shapes) == {"debug", "workq-route", "workq", "preemptable", "demand"}  # no single user's own queue
    assert all(s.kind == "whole_node" and s.cores == 128 and not s.gpus for s in shapes.values())
    assert shapes["debug"].max_nodes_per_job == 4
    assert crux.verification is not None and crux.verification.endpoint_version == "4.20.0"
    # the personal route
    p = crux.route("personal")
    assert p.id == "crux-personal" and p.subject == "alcf:crux-personal" and p.compute_mep_uuid is None
    assert p.ssh_host == "crux.alcf.anl.gov" and p.auth_method == "mfa-otp" and p.allocation is None
    assert (p.compute.scheduler, p.compute.interface) == ("pbs", "hsn0")
    assert endpoint_venv.is_line(p.compute.env_setup), p.compute.env_setup
    assert p.compute.scheduler_options == "#PBS -l filesystems=home:eagle"   # the projects' data too
    assert {s.name: s.kind for s in p.defaults.partitions or ()}["debug"] == "whole_node"   # inherited
    prof = profile_from_catalog_entry(p, user="x-u", account="")
    assert prof.endpoint_name == "hpc-bridge-crux-personal" and prof.scratch_root == "/home/x-u/.hpc-bridge"
    assert {r.route: r.proven for r in crux.route_summaries()} == {
        # (the live runner writes the facility route's date at each pass)
        "facility": f"proven live on {crux.verification.verified_on}", "personal": "proven live on 2026-12-10"}
    docs: list = []
    client = type("_Client", (), {"ingest": lambda self, index_id, doc: docs.append(doc)})()
    assert ingest("idx", SEED_DIR / "alcf-crux.yaml", client) == 1
    assert docs[0]["ingest_data"]["gmeta"][0]["subject"] == "alcf:crux"
    assert docs[0]["ingest_data"]["gmeta"][0]["content"]["personal"]["ssh_host"] == "crux.alcf.anl.gov"


async def test_a_crux_job_carries_the_facility_filesystems_directive_before_its_own():
    """Crux (2026-12-10, the user's own session): submit_job's script named no filesystems, and Crux's qsub refused it
    ("Resource: filesystems is required to be set") — a block on the same route carries the route's own line, and so must every job and swarm script. The facility's lines come first, so the job's own directives win."""
    from hpc_bridge import sched_jobs
    from hpc_bridge.catalog.bundled import BundledCatalog
    from hpc_bridge.facility.remote import profile_from_catalog_entry

    p = (await BundledCatalog().get("crux")).route("personal")
    fac = FakeFacility()
    fac.profile = profile_from_catalog_entry(p, user="x-u", account="")
    app = AppCtx(facility=fac, profile=Profile())
    spec = sched_jobs.Spec(command="true", session_id="default", account="MyProject", partition="debug", nodes=1,
                           whole_node=True, cores=128, memory_gb=None, gpus=None, walltime_s=7200, tasks=1, throttle=None,
                           array=None, depends=[], rate=1.0, per_task=2.0, worst_case=2.0, basis="", min_charge_h=None,
                           shape=None)
    script = sched_jobs.job_script(app, job_id="job-0123456789ab", envelope_id="env-0123456789ab", spec=spec, deadline=0.0)
    head = [ln for ln in script.splitlines() if ln.startswith("#PBS ")]
    assert head[0] == "#PBS -l filesystems=home:eagle", head
    assert {"#PBS -l select=1:ncpus=128", "#PBS -l place=scatter:excl", "#PBS -q debug", "#PBS -A MyProject",
            "#PBS -l walltime=02:00:00"} <= set(head[1:]), head
    # a Slurm facility's own lines too (a details= cluster's constraint), never a shell line among them
    fac.profile = SimpleNamespace(scheduler="slurm", scheduler_options="#SBATCH --constraint=cpu\n# a comment")
    script = sched_jobs.job_script(app, job_id="job-0123456789ab", envelope_id="env-0123456789ab", spec=spec, deadline=0.0)
    head = [ln for ln in script.splitlines() if ln.startswith("#SBATCH ")]
    assert head[0] == "#SBATCH --constraint=cpu" and "# a comment" not in script.split("#SBATCH --job-name")[0], head


def _alcf_personal_routes() -> list[str]:
    from hpc_bridge.catalog.bundled import BundledCatalog

    return [e.id for e in BundledCatalog().entries()
            if e.facility_key == "alcf" and e.compute.scheduler == "pbs" and "personal" in e.routes()]


@pytest.mark.parametrize("fid", _alcf_personal_routes())
async def test_every_alcf_route_that_takes_jobs_names_its_filesystems_in_a_job_script(fid):
    """Polaris, 2026-12-14 (a user's session on 0.1.34): qsub refused submit_job ("Resource: filesystems is required to
    be set") — #318 had fixed it, tested on Crux alone. Every ALCF PBS route a job can be submitted on (an endpoint over
    SSH: Jobs mode and swarms are SSH-only, `sched_jobs.submit_job`) names its filesystems first in a job's script."""
    from hpc_bridge import sched_jobs
    from hpc_bridge.catalog.bundled import BundledCatalog
    from hpc_bridge.facility.remote import profile_from_catalog_entry

    fac = FakeFacility()
    fac.profile = profile_from_catalog_entry((await BundledCatalog().get(fid)).route("personal"), user="x-u",
                                             account="")
    spec = sched_jobs.Spec(command="true", session_id="default", account="MyProject", partition="debug", nodes=1,
                           whole_node=True, cores=32, memory_gb=None, gpus=None, walltime_s=600, tasks=1, throttle=None,
                           array=None, depends=[], rate=1.0, per_task=2.0, worst_case=2.0, basis="", min_charge_h=None,
                           shape=None)
    script = sched_jobs.job_script(AppCtx(facility=fac, profile=Profile()), job_id="job-0123456789ab",
                                   envelope_id="env-0123456789ab", spec=spec, deadline=0.0)
    head = [ln for ln in script.splitlines() if ln.startswith("#PBS ")]
    assert head[0].startswith("#PBS -l filesystems="), (fid, head)


def _ingested(seed: str) -> dict:
    """The one GMetaEntry the curator's ingest would publish for `seed` (every raw check passed), to a fake client."""
    from hpc_bridge.catalog.ingest import ingest

    docs: list = []
    client = type("_Client", (), {"ingest": lambda self, index_id, doc: docs.append(doc)})()
    assert ingest("idx", SEED_DIR / seed, client) == 1
    return docs[0]["ingest_data"]["gmeta"][0]


async def test_the_perlmutter_seed_offers_a_personal_route_proven_live_on_2026_12_11():
    """NERSC Perlmutter (added 2026-12-11): no facility endpoint, so one route, your own endpoint over SSH, as on
    Expanse — from the bring-your-own probe's free check that day, curated. NERSC routes a job by its node type and a
    QOS name its submit filter also takes as `-p` (`debug`, the default QOS), never by the probe's starred `system` nor
    an internal partition; GPU nodes (`-C gpu`, 4 A100s each, asked by default) on `hsn1`, the interface a GPU block's
    worker registered over (2026-12-02); a scratch under $HOME, which is /global/homes/<initial>/<user> there."""
    from hpc_bridge.catalog.bundled import BundledCatalog
    from hpc_bridge.facility import endpoint_venv
    from hpc_bridge.facility.remote import profile_from_catalog_entry

    pm = await BundledCatalog().get("perlmutter")
    assert pm is not None and pm.routes() == ("personal",) and pm.route("personal") is pm
    assert (await BundledCatalog().get("perlmutter.nersc.gov")).id == "perlmutter"        # the bundled alias
    assert pm.subject == "nersc:perlmutter" and pm.compute_mep_uuid is None and pm.personal is None
    assert pm.ssh_host == "perlmutter.nersc.gov" and pm.auth_method == "mfa-otp" and pm.allocation is None
    assert pm.account_required and "MyProject" in (pm.account_hint or "")
    assert (pm.compute.scheduler, pm.compute.interface) == ("slurm", "hsn1")
    assert endpoint_venv.is_line(pm.compute.env_setup), pm.compute.env_setup
    assert pm.compute.scheduler_options == "#SBATCH --constraint=gpu"
    assert (pm.defaults.partition, pm.defaults.walltime, pm.defaults.gpus_per_node) == ("debug", "00:30:00", 4)
    shapes = {s.name: s for s in pm.defaults.partitions or ()}
    assert set(shapes) == {"debug"}                         # not `system`, `resv`, `*_ss11`…: no job names those
    assert shapes["debug"].kind == "whole_node" and shapes["debug"].gpus == 4 and shapes["debug"].max_nodes_per_job == 8
    prof = profile_from_catalog_entry(pm, user="x-u", account="")
    assert prof.endpoint_name == "hpc-bridge-perlmutter" and prof.scratch_root == "$HOME/.hpc-bridge"
    (route,) = pm.route_summaries()
    assert (route.route, route.proven) == ("personal", "proven live on 2026-12-11") and "second factor" in route.needs
    assert _ingested("nersc-perlmutter.yaml")["subject"] == "nersc:perlmutter"


async def test_the_aurora_seed_offers_a_personal_route_proven_live_on_2026_12_11():
    """ALCF Aurora (added 2026-12-11): no facility endpoint (ALCF: Aurora does not support one), so one route, your own
    endpoint over SSH, from the bring-your-own probe's free check that day. Only the public queues a user submits to
    are kept — debug, debug-scaling and capacity, and the routing queue prod — never the facility's internal or
    reservation queues; every job gets whole nodes (pbsnodes sharing=force_exclhost). Its jobs must name their
    filesystems (`home:flare`); compute nodes reach the internet only through ALCF's proxy (a swarm's counterparts)."""
    from hpc_bridge.catalog.bundled import BundledCatalog
    from hpc_bridge.facility import endpoint_venv
    from hpc_bridge.facility.remote import profile_from_catalog_entry

    au = await BundledCatalog().get("aurora")
    assert au is not None and au.routes() == ("personal",) and au.route("personal") is au
    assert (await BundledCatalog().get("aurora.alcf.anl.gov")).id == "aurora"             # the bundled alias
    assert au.subject == "alcf:aurora" and au.compute_mep_uuid is None and au.personal is None
    assert au.ssh_host == "aurora.alcf.anl.gov" and au.auth_method == "mfa-otp" and au.allocation is None
    assert au.account_required and "MyProject" in (au.account_hint or "")
    assert (au.compute.scheduler, au.compute.interface) == ("pbs", "hsn0")
    assert endpoint_venv.is_line(au.compute.env_setup), au.compute.env_setup
    assert au.compute.scheduler_options == "#PBS -l filesystems=home:flare"
    assert au.compute.node_proxy == "http://proxy.alcf.anl.gov:3128"
    assert (au.defaults.partition, au.defaults.walltime, au.defaults.nodes_per_block) == ("debug", "00:30:00", 1)
    shapes = {s.name: s for s in au.defaults.partitions or ()}
    assert set(shapes) == {"debug", "debug-scaling", "capacity", "prod"}
    assert all(s.kind == "whole_node" and s.cores == 208 and s.gpus == 6 for s in shapes.values())
    assert {n: s.max_nodes_per_job for n, s in shapes.items()} == {"debug": 2, "debug-scaling": 256, "capacity": 16,
                                                                    "prod": 10624}
    prof = profile_from_catalog_entry(au, user="x-u", account="")
    assert prof.endpoint_name == "hpc-bridge-aurora" and prof.scratch_root == "/home/x-u/.hpc-bridge"
    (route,) = au.route_summaries()
    assert (route.route, route.proven) == ("personal", "proven live on 2026-12-11") and "second factor" in route.needs
    assert _ingested("alcf-aurora.yaml")["subject"] == "alcf:aurora"


async def test_the_sophia_seed_offers_a_personal_route_proven_live_on_2026_12_11():
    """ALCF Sophia (added 2026-12-11): one route, your own endpoint over SSH, from the bring-your-own probe's free check
    that day. Its nodes are shared (pbsnodes sharing=default_shared), so a block is a slice; only the queues open to
    every project are kept — single-gpu, single-node, by-gpu and by-node — never `workq` (ACL groups), `bigmem`
    (disabled) or the inference service's queues (ACL users). `bond0.2210` is the login node's route to the compute
    nodes; the job names its filesystems, as on every ALCF PBS system (`home`: the venv and the scratch)."""
    from hpc_bridge.catalog.bundled import BundledCatalog
    from hpc_bridge.facility import endpoint_venv
    from hpc_bridge.facility.remote import profile_from_catalog_entry

    so = await BundledCatalog().get("sophia")
    assert so is not None and so.routes() == ("personal",) and so.route("personal") is so
    assert (await BundledCatalog().get("sophia.alcf.anl.gov")).id == "sophia"             # the bundled alias
    assert so.subject == "alcf:sophia" and so.compute_mep_uuid is None and so.personal is None
    assert so.ssh_host == "sophia.alcf.anl.gov" and so.auth_method == "mfa-otp" and so.allocation is None
    assert so.account_required and "MyProject" in (so.account_hint or "")
    assert (so.compute.scheduler, so.compute.interface) == ("pbs", "bond0.2210")
    assert endpoint_venv.is_line(so.compute.env_setup), so.compute.env_setup
    assert so.compute.scheduler_options == "#PBS -l filesystems=home:eagle"
    # its compute nodes' way out is ALCF's proxy, by ALCF's docs; no node of ours has said so yet, so the exchange's
    # place is left unknown (hpc-bridge tries, through the proxy)
    assert (so.compute.node_proxy, so.compute.node_exchange) == ("http://proxy.alcf.anl.gov:3128", None)
    assert (so.defaults.partition, so.defaults.walltime) == ("single-gpu", "00:30:00")
    shapes = {s.name: s for s in so.defaults.partitions or ()}
    assert set(shapes) == {"single-gpu", "single-node", "by-gpu", "by-node"}
    assert all(s.kind == "per_core" and s.cores == 256 and s.gpus == 8 for s in shapes.values())
    assert shapes["single-gpu"].max_gpus_per_job == 1 and shapes["by-node"].max_nodes_per_job == 8
    prof = profile_from_catalog_entry(so, user="x-u", account="")
    assert prof.endpoint_name == "hpc-bridge-sophia" and prof.scratch_root == "/home/x-u/.hpc-bridge"
    (route,) = so.route_summaries()
    assert (route.route, route.proven) == ("personal", "proven live on 2026-12-11") and "second factor" in route.needs
    assert _ingested("alcf-sophia.yaml")["subject"] == "alcf:sophia"


@pytest.mark.usefixtures("node_jobs")
async def test_the_deltaai_seed_offers_a_personal_route_proven_live_on_2026_12_11(tmp_path):
    """NCSA DeltaAI (added 2026-12-11): no facility endpoint (its running-jobs guide has no MEP section), so one route,
    your own endpoint over SSH, signed in as on Delta's personal route (the NCSA password and Duo). From the probe's free
    check that day, curated: the two partitions NCSA documents, `ghx4` (the default) and `ghx4-interactive`, shared
    nodes (a block is a slice: 1 GH200 by default, as Delta's GPU slices), Slurm's own billing weights; never `test` or
    `full`. `hsn0`, the probe's — NOT Delta's `hsn0.561`: read live, the compute nodes sit on the login node's own hsn0
    subnet. MAX_TRES billing, but summed weights until per-GPU default memory is modelled (never under). Its home is its
    own (aarch64), apart from Delta's."""
    from hpc_bridge.catalog.bundled import BundledCatalog
    from hpc_bridge.facility import endpoint_venv
    from hpc_bridge.facility.remote import profile_from_catalog_entry

    ai = await BundledCatalog().get("deltaai")
    assert ai is not None and ai.routes() == ("personal",) and ai.route("personal") is ai
    assert (await BundledCatalog().get("dtai-login.delta.ncsa.illinois.edu")).id == "deltaai"   # the bundled alias
    assert ai.subject == "ncsa:deltaai" and ai.compute_mep_uuid is None and ai.personal is None
    assert ai.ssh_host == "dtai-login.delta.ncsa.illinois.edu" and ai.allocation is None
    delta = (await BundledCatalog().get("delta")).route("personal")
    assert ai.auth_method == delta.auth_method == "mfa-otp"                               # NCSA password + Duo
    assert ai.account_required and "-dtai-gh" in (ai.account_hint or "") and "accounts" in (ai.account_hint or "")
    assert (ai.compute.scheduler, ai.compute.interface) == ("slurm", "hsn0") != ("slurm", delta.compute.interface)
    assert endpoint_venv.is_line(ai.compute.env_setup), ai.compute.env_setup
    assert ai.compute.scheduler_options is None
    assert (ai.defaults.partition, ai.defaults.gpus_per_node, ai.defaults.walltime) == ("ghx4", 1, "00:30:00")
    shapes = {s.name: s for s in ai.defaults.partitions or ()}
    assert set(shapes) == {"ghx4", "ghx4-interactive"}
    assert all(s.kind == "per_core" and s.cores == 288 and s.gpus == 4 and s.mem_per_core_mb == 1000
               for s in shapes.values())
    assert shapes["ghx4"].billing == {"cpu": 13.888888, "mem_gb": 9.06195, "gpu": 1000}
    assert shapes["ghx4-interactive"].billing == {"cpu": 27.777776, "mem_gb": 18.12389, "gpu": 2000}
    assert not any(s.max_tres for s in shapes.values())       # summed until a live read says MAX_TRES: never under
    prof = profile_from_catalog_entry(ai, user="x-u", account="")
    assert prof.endpoint_name == "hpc-bridge-deltaai" and prof.scratch_root == "/u/x-u/.hpc-bridge"
    (route,) = ai.route_summaries()
    assert (route.route, route.proven) == ("personal", "proven live on 2026-12-11") and "second factor" in route.needs
    assert _ingested("ncsa-deltaai.yaml")["subject"] == "ncsa:deltaai"
    # the first block, as the server words and sends it: a slice with its one GPU, costed summed (MAX_TRES would bill 500)
    from hpc_bridge.facility.remote import SlurmFacility
    from tests.test_resource_requests import _Sized

    real = SlurmFacility(profile_from_catalog_entry(ai, user="x-u", account="abcd-dtai-gh"), cli=None)
    w = on_node(AppCtx(facility=_Sized(real), profile=Profile()), tmp_path)
    b = (await server._ensure_endpoint_up(w.app, shape="compute", account="abcd-dtai-gh")).block
    # 649.99 billing units (summed: 590.9 for its 30 min walltime, and the 3 min a facility may bill past it), quoted in
    # DeltaAI's allocation unit since 2026-12-13: GH200 GPU-hours, ÷ 1000
    assert (b.queue, b.whole_node, b.cores_per_node, b.gpus_per_node, b.max_charge, b.charge_unit) == (
        "ghx4", False, 8, 1, 0.65, "GPU-hours"), b
    assert (b.charge_basis or "").endswith(" = 649.99 billing units, 1000 per GPU-hour"), b.charge_basis
    await yes(w)
    assert len(submitted(w)) == 1
    assert {"--partition=ghx4", "--account=abcd-dtai-gh", "--cpus-per-task=8", "--gres=gpu:1"} <= set(asks(w)), asks(w)


# (Delta offers both since 2026-12-09: tests/test_partition_shapes_delta_route.py)
@pytest.mark.parametrize(("fid", "routes"), [("expanse", ("personal",)), ("globus-labs", ("facility",))])
async def test_the_other_seeds_keep_their_one_route(fid, routes):
    from hpc_bridge.catalog.bundled import BundledCatalog

    e = await BundledCatalog().get(fid)
    assert e is not None and e.routes() == routes


def test_every_seed_passes_the_curators_checks_route_by_route():
    import yaml

    from hpc_bridge.catalog.entry import personal_raw_problems

    for f in sorted(SEED_DIR.glob("*.yaml")):
        for row in yaml.safe_load(f.read_text()) or []:
            assert personal_raw_problems(row) == [], (f.name, row.get("id"))


def test_a_personal_routes_verified_on_is_a_date():
    raw = _raw()
    raw["personal"]["verified_on"] = "2026-12-09"
    e = CatalogEntry.model_validate(raw)
    assert e.personal is not None and e.personal.verified_on == datetime.date(2026, 12, 9)


# ================================================================================================================
# 7. Review round 1 (fc34f00..6640d74). Red on 681bdba unless a test says it is a guard: a guard pins what the review's
#    mutation runner (mutate.py) showed no test held, and passes before and after.
# ================================================================================================================

# --- should-fix 1: a facility campaign stays drain-only wherever the session connects next ----------------------------

async def test_after_a_switch_to_the_personal_route_a_facility_campaigns_abort_points_nowhere(tmp_path, monkeypatch):
    """Following the pointer to the personal route never makes the facility campaign abortable (it stays on the
    endpoint it started on): the refusal says so, and points at no connect, since the session is on its own endpoint
    already (kills M45: the pointer said on every drain-only refusal)."""
    from hpc_bridge.lifecycle import EndpointState
    from tests.test_campaign_phase3b import _opened

    app = await _routes_mep_world(tmp_path, monkeypatch)
    _ask, out = await _opened(app)
    cid = out.campaign.campaign_id
    full = await binding.make_catalog().get("polaris")
    async with app.lock:
        await connect._rebind(app, "polaris", full.route("personal"), FakeFacility(), offer=None)
    app.state = EndpointState(endpoint_id="11111111-2222-3333-4444-555555555555", reused=False)
    r = await server._cancel(app, cid, "abort")
    notice = r.notice or ""
    assert r.status == "refused" and "stays on the endpoint it started on" in notice, r
    assert "lifts these limits" not in notice and "connect_facility(" not in notice, notice


# --- should-fix 2: a pinned route is the session's choice -------------------------------------------------------------

@pytest.mark.parametrize("route", ["personal", None])
async def test_a_pinned_route_is_the_sessions_choice(monkeypatch, route):
    """HPC_BRIDGE_MACHINE=anvil (HPC_BRIDGE_ROUTE=personal, or the facility route by default): a connect of anvil that
    names no route takes the pinned one, not choose_route (the review's probe_a)."""
    from hpc_bridge.server import lifespan, mcp

    _pin(monkeypatch, route=route)
    async with lifespan(mcp) as session:
        app = session.app
        assert app.route_chosen == {"anvil": route or "facility"}
        step = await connect._route_step(app, "anvil", None, None)
        assert not hasattr(step, "phase") and step.route == (route or "facility"), step


async def test_a_route_is_the_choice_of_the_client_whose_user_made_it(monkeypatch):
    """Two clients of one server, on a facility with two routes: one's route answers the question for it alone. The
    route a startup pin settled is every client's, until its user names another."""
    from hpc_bridge.core import Core

    session = Core(_routes_app())
    a, b = (session.app.for_client(session.new_client()) for _ in range(2))
    res, _seen = await _connect(a, monkeypatch, route="facility")
    assert res.phase != "choose_route" and a.route_chosen == {"anvil": "facility"}, res
    asked, seen = await _connect(b, monkeypatch)
    assert asked.phase == "choose_route" and seen == [] and b.route_chosen == {}, asked
    again, _seen = await _connect(a, monkeypatch)
    assert again.phase != "choose_route", again
    assert connect.renews(b, "anvil", None) is not None and session.app.route_chosen == {}

    session.app.facility_manager.pin = Pin(machine="anvil", entry=_two(), choice=("anvil", "personal"))
    c, d = (session.app.for_client(session.new_client()) for _ in range(2))
    c.route_chosen["anvil"] = "facility"
    step = await connect._route_step(d, "anvil", None, None)
    assert d.route_chosen == {"anvil": "personal"} and step.route == "personal", step


# --- should-fix 3: a typo inside the personal block is refused at ingest --------------------------------------------

@pytest.mark.parametrize(("where", "typo"), [("defaults", {"partiton": "debug"}), ("compute", {"scratch_rot": "/x"})])
def test_a_typo_inside_the_personal_block_is_refused_at_ingest(where, typo):
    from hpc_bridge.catalog.entry import personal_raw_problems

    raw = _raw()
    raw["personal"][where] = {**raw["personal"][where], **typo}
    key = next(iter(typo))
    problems = personal_raw_problems(raw)
    assert any(f"personal.{where}" in p and key in p for p in problems), problems


# --- N1 / N10: one registry read per connect, success or failure ---------------------------------------------------

class _CountingCatalog(FakeCatalog):
    def __init__(self, entries, *, fail: int = 0):
        super().__init__(entries)
        self.reads, self.fail = 0, fail

    async def get(self, machine_id):
        self.reads += 1
        if self.reads <= self.fail:
            raise RuntimeError("503 Unavailable.ServiceMaintenance: Globus Search is down for maintenance")
        return await super().get(machine_id)


@pytest.mark.parametrize("case", ["two-routes", "one-route", "miss", "outage"])
async def test_a_connect_reads_the_registry_once(monkeypatch, case):
    """Red for an outage on 681bdba (the ladder read again: 11–22 s of SDK retries each); a guard for the rest (kills
    M21: the ladder reading again after the route step's read)."""
    from hpc_bridge.models import ConnectFacilityResult

    entries = {"two-routes": [_two()], "one-route": [fake_mep_entry()]}.get(case, [])
    cat = _CountingCatalog(entries, fail=99 if case == "outage" else 0)
    monkeypatch.setattr(binding, "make_catalog", lambda: cat)
    monkeypatch.setattr(binding, "_facility_from_entry", _builder([]))

    async def asked(*a, **k):
        return ConnectFacilityResult(phase="needs_facility_details", facility="my-cluster", notice="asked")

    monkeypatch.setattr(connect, "_propose_or_ask", asked)
    facility = {"two-routes": "anvil", "one-route": "globus1"}.get(case, "my-cluster")
    kw = {"route": "personal"} if case == "two-routes" else {}
    await connect._connect_facility(_routes_app(), facility, run_login=_run_login, **kw)
    assert cat.reads == 1, (case, cat.reads)


async def test_a_read_that_failed_before_a_login_landed_is_read_again(monkeypatch):
    """Guard: a read that failed on a stored login Globus no longer renews is no outage once the login has landed in
    the same call — read again (the one case with a second read)."""
    from tests.test_login import _StubFlow

    cat = _CountingCatalog([fake_mep_entry()], fail=1)
    monkeypatch.setattr(binding, "make_catalog", lambda: cat)
    seen: list = []
    monkeypatch.setattr(binding, "_facility_from_entry", _builder(seen))
    app = _routes_app()
    app.login_flow = _StubFlow(required=True, wait_result="done")
    res = await connect._connect_facility(app, "globus1", run_login=_run_login)
    assert res.phase == "needs_account" and cat.reads == 2 and [e.id for e in seen] == ["globus1"], res


async def test_a_personal_routes_name_is_read_again_after_such_a_login_too(monkeypatch):
    """…as the facility it is of: the read made again looked for the whole name alone, which no entry has."""
    from tests.test_login import _StubFlow

    cat = _CountingCatalog([_two()], fail=1)
    monkeypatch.setattr(binding, "make_catalog", lambda: cat)
    seen: list = []
    monkeypatch.setattr(binding, "_facility_from_entry", _builder(seen))
    app = _routes_app()
    app.login_flow = _StubFlow(required=True, wait_result="done")
    res = await connect._connect_facility(app, "anvil-personal", run_login=_run_login)
    assert (res.phase, res.facility) == ("needs_account", "anvil") and [e.id for e in seen] == ["anvil-personal"], res
    assert app.route_chosen == {"anvil": "personal"} and app.unlisted_facilities == {} and cat.reads == 3


# --- N2: an early answer clears a proposal, as every connect does -----------------------------------------------------

async def test_an_early_answer_clears_a_proposal_as_every_connect_does(monkeypatch):
    app = _routes_app()
    app.proposed_facility = "mycluster"
    res, _ = await _connect(app, monkeypatch)
    assert res.phase == "choose_route" and app.proposed_facility is None, res
    app.proposed_facility = "mycluster"
    res, _ = await _connect(app, monkeypatch, route="ssh")
    assert res.phase == "failed" and app.proposed_facility is None, res


# --- N3: the presets belong to the pinned route alone ---------------------------------------------------------------

async def test_the_presets_belong_to_the_pinned_route_alone(monkeypatch):
    """Under HPC_BRIDGE_ROUTE=personal, HPC_BRIDGE_ACCOUNT never reaches a connect of the facility route (whose id is
    the machine's), and the connect says the preset was not used, naming the route it belongs to."""
    _pin(monkeypatch, route="personal")
    app = _routes_app()
    await binding.make_facility(app.facility_manager)
    e, pin = _two(), app.facility_manager.pin
    assert binding._names_machine(e.route("personal"), pin) is True
    assert binding._names_machine(e.route("facility"), pin) is False
    accounts: list = []

    def build(entry, *, account, **_):
        accounts.append(account)
        return _builder([])(entry, account=account)

    monkeypatch.setattr(binding, "_facility_from_entry", build)
    res = await connect._connect_facility(app, "anvil", route="facility", run_login=_run_login)
    assert res.phase == "needs_account" and accounts == [""], res
    assert ("HPC_BRIDGE_ACCOUNT applies only to the personal route of HPC_BRIDGE_MACHINE=anvil, so it was not used here"
            in (res.notice or "")), res.notice


async def test_the_presets_never_reach_a_personal_route_that_is_not_pinned(monkeypatch):
    """Guard (kills M64): HPC_BRIDGE_MACHINE=anvil names the facility route — pinned by default, or not pinned at all
    (a pin that failed) — never anvil-personal."""
    e = _two()
    monkeypatch.setenv("HPC_BRIDGE_MACHINE", "anvil")
    assert binding._names_machine(e.route("facility")) is True and binding._names_machine(e.route("personal")) is False
    _pin(monkeypatch)
    manager = FacilityManager()
    await binding.make_facility(manager)
    assert binding._names_machine(e.route("facility"), manager.pin) is True
    assert binding._names_machine(e.route("personal"), manager.pin) is False


# --- N4: a personal route asked of a facility that has none ---------------------------------------------------------

async def test_a_personal_route_asked_of_a_facility_without_one_says_bring_it_as_your_own(monkeypatch):
    res, seen = await _connect(_routes_app(), monkeypatch, entries=[fake_mep_entry()], facility="globus1",
                               route="personal")
    notice = res.notice or ""
    assert res.phase == "failed" and seen == [] and "one route is 'facility'" in notice, res
    assert "bring the cluster as your own with connect_facility('<a name of your own>'" in notice, notice
    assert "under a name other than 'globus1'" in notice, notice


# --- N5: the facility route's connect notice, said once ----------------------------------------------------------------

async def test_the_facility_routes_connect_notice_says_compute_only_once(monkeypatch):
    res, _ = await _connect(_routes_app(), monkeypatch, route="facility")
    n = res.notice or ""
    assert n.lower().count("compute-only") + n.lower().count("compute only") == 1, n
    assert n.count("every command runs on a billed") == 1, n
    assert "lifts these limits" in n, n


# --- N6: what a route can do, and the rule, true with the reach tools off --------------------------------------------

def test_what_a_route_can_do_is_true_with_the_reach_tools_off():
    fac, own = _two().summary().routes
    assert "free login-node commands" in own.can and "a stop that cancels" in own.can, own.can
    for r in (fac, own):
        assert "with the reach tools on (HPC_BRIDGE_REACH=1)" in r.can, r.can
        # Jobs, campaigns and swarms exist only with the reach tools on: named only after that clause
        assert r.can.index("Jobs") > r.can.index("with the reach tools on"), r.can
        assert r.can.index("swarms") > r.can.index("with the reach tools on"), r.can


@pytest.mark.parametrize("reach", [False, True])
async def test_the_route_rule_is_true_with_the_reach_tools_off(monkeypatch, reach):
    app = _routes_app()
    app.reach = reach
    res, _ = await _connect(app, monkeypatch)
    assert res.phase == "choose_route", res
    rule = (res.notice or "").split("Propose one", 1)[1]
    assert "free login-node commands or a stop that cancels → personal" in rule, rule
    assert "quick compute → facility" in rule, rule
    assert ("campaigns, Jobs or swarms" in rule) is reach, rule


# --- N7: each route says whether it has been proven live ---------------------------------------------------------------

async def test_each_route_says_whether_it_has_been_proven_live(monkeypatch):
    from hpc_bridge.catalog.entry import CatalogSummary

    assert "last_validated" not in CatalogSummary.model_fields     # never read as covering both routes
    fac, own = _two().summary().routes
    assert fac.proven == "proven live on 2026-10-09" and own.proven == "not yet proven live", (fac, own)
    raw = _raw()
    raw["personal"]["verified_on"] = "2026-12-09"
    assert CatalogEntry.model_validate(raw).summary().routes[1].proven == "proven live on 2026-12-09"
    (ssh,) = fake_entry(id="expanse", facility_key="sdsc").summary().routes
    assert ssh.proven == "last validated 2026-06-03", ssh
    res, _ = await _connect(_routes_app(), monkeypatch)
    assert "personal (not yet proven live)" in (res.notice or ""), res.notice


# --- the review's surviving mutations: guards ------------------------------------------------------------------------

async def test_a_binding_without_an_offer_drops_the_last_ones(monkeypatch):
    """Guard (kills M16): a binding that offers no personal route forgets the last binding's offer."""
    app = _routes_app()
    await _connect(app, monkeypatch, route="facility")
    assert app.personal_route == "anvil"
    await _connect(app, monkeypatch, route="personal")
    assert app.personal_route is None
    await _connect(app, monkeypatch, route="facility")
    res, _ = await _connect(app, monkeypatch, entries=[fake_mep_entry()], facility="globus1")
    assert res.phase == "needs_account" and app.personal_route is None, res
    _points_at_your_own(res.notice)


def test_an_unknown_key_in_the_personal_block_is_refused_at_ingest():
    """Guard (kills M29): a key PersonalRoute does not have (endpoint_name belongs in its compute) — read leniently, the
    route still builds — is refused at ingest."""
    from hpc_bridge.catalog.entry import personal_raw_problems

    raw = _raw()
    raw["personal"]["endpoint_name"] = "hpc-bridge-anvil-own"
    assert CatalogEntry.model_validate(raw).routes() == ("facility", "personal")
    problems = personal_raw_problems(raw)
    assert any("unknown key" in p and "endpoint_name" in p for p in problems), problems


async def test_a_route_chosen_under_one_name_holds_under_another(monkeypatch):
    """Guard (kills M44): the choice is the facility's (its registry id), whichever name the connect typed."""
    app = _routes_app()
    res, _ = await _connect(app, monkeypatch, facility="purdue:anvil", route="personal")
    assert res.phase == "needs_account", res
    again, seen = await _connect(app, monkeypatch, facility="anvil")
    assert again.phase == "needs_account" and [e.id for e in seen] == ["anvil-personal"], again


def test_the_personal_routes_display_name_is_its_endpoints_and_it_carries_no_verification():
    """Guard (kills M47, M51): the personal route never takes the facility endpoint's title or proof."""
    p = _two().route("personal")
    assert p.display_name == "hpc-bridge-anvil-personal" and p.verification is None
    assert _two().route("facility").verification is not None


async def test_a_later_pin_of_the_personal_route_carries_no_offer(monkeypatch):
    """Guard (kills M48): the same process pinning again, now the personal route, drops the facility route's offer."""
    _pin(monkeypatch)
    manager = FacilityManager()
    await binding.make_facility(manager)
    assert manager.pin.offer == "anvil"
    monkeypatch.setenv("HPC_BRIDGE_ROUTE", "personal")
    await binding.make_facility(manager)
    assert manager.pin.offer is None


def test_the_personal_block_gets_the_ssh_raw_checks():
    """Guard (kills M49, M50): its scheduler_options are an SSH entry's (written as directives), its partitions read
    whole."""
    from hpc_bridge.catalog.entry import personal_raw_problems

    raw = _raw()
    raw["personal"]["compute"]["scheduler_options"] = "-C cpu"     # a bare option: the client prefixes it
    assert any(p.startswith("personal: compute.scheduler_options has a bare option") for p in
               personal_raw_problems(raw)), personal_raw_problems(raw)
    raw = _raw()
    raw["personal"]["defaults"]["partitions"] = [{"name": "debug", "kind": "per-core"}]
    assert any(p.startswith("personal: defaults.partitions[0]") for p in personal_raw_problems(raw)), \
        personal_raw_problems(raw)


# ================================================================================================================
# 8. Review round 2 (681bdba..070f18b). Red on b86990a unless a test says it is a guard (one killing a mutation the
#    review's mutate2.py showed no test held).
# ================================================================================================================

async def test_a_failed_pin_under_hpc_bridge_route_keeps_the_presets_on_that_route(monkeypatch):
    """Should-fix 1: the registry unreachable at boot, the pin of anvil (HPC_BRIDGE_ROUTE=personal) failed, so no
    route was recorded. HPC_BRIDGE_ROUTE still names the route the presets belong to: a connect of the personal route
    takes HPC_BRIDGE_ACCOUNT, one of the facility route does not, and says whose it is."""
    _pin(monkeypatch, route="personal")
    cat = _CountingCatalog([_two()], fail=1)            # the boot read fails; every later read answers
    monkeypatch.setattr(binding, "make_catalog", lambda: cat)
    app = _routes_app()
    with pytest.raises(RuntimeError):
        await binding.make_facility(app.facility_manager)
    assert app.facility_manager.pin is None
    accounts: list = []

    def build(entry, *, account, **_):
        accounts.append((entry.id, account))
        return _builder([])(entry, account=account)

    monkeypatch.setattr(binding, "_facility_from_entry", build)
    res = await connect._connect_facility(app, "anvil", route="personal", run_login=_run_login)
    assert accounts == [("anvil-personal", "abc123456")] and "HPC_BRIDGE_ACCOUNT" not in (res.notice or ""), res
    res = await connect._connect_facility(app, "anvil", route="facility", run_login=_run_login)
    assert accounts[1] == ("anvil", ""), accounts
    assert ("HPC_BRIDGE_ACCOUNT applies only to the personal route of HPC_BRIDGE_MACHINE=anvil, so it was not used here"
            in (res.notice or "")), res.notice


async def test_a_default_pin_says_its_presets_are_the_facility_routes(monkeypatch):
    """Nit 3: HPC_BRIDGE_MACHINE=anvil pins its facility route by default; a connect of the personal route says the
    presets were the facility route's, not merely the machine's (which it also is)."""
    _pin(monkeypatch)
    app = _routes_app()
    await binding.make_facility(app.facility_manager)
    res, _ = await _connect(app, monkeypatch, route="personal")
    assert ("HPC_BRIDGE_ACCOUNT applies only to the facility route of HPC_BRIDGE_MACHINE=anvil, so it was not used here"
            in (res.notice or "")), res.notice


async def test_a_pass_with_no_login_of_its_own_reads_a_failed_registry_no_more(monkeypatch):
    """Nit 4: the `_Again` pass carries the note of a login an earlier pass saw land; with none landing in this pass, a
    read that failed before is not made again."""
    from hpc_bridge.models import ConnectFacilityResult

    cat = _CountingCatalog([fake_mep_entry()])
    monkeypatch.setattr(binding, "make_catalog", lambda: cat)
    monkeypatch.setattr(binding, "_facility_from_entry", _builder([]))

    async def asked(*a, **k):
        return ConnectFacilityResult(phase="needs_facility_details", facility="globus1", notice="asked")

    monkeypatch.setattr(connect, "_propose_or_ask", asked)
    step = connect._Route(None, error=RuntimeError("503 Unavailable.ServiceMaintenance"))
    await connect._connect(_routes_app(), "globus1", None, None, run_login=_run_login, failed=None,
                           carried="Globus login landed as someone. ", step=step)
    assert cat.reads == 0, cat.reads


async def test_an_abort_refusal_points_only_at_the_campaigns_own_facility(tmp_path, monkeypatch):
    """Nit 5: a facility campaign on polaris, then a connect of anvil's facility route: the refusal says the campaign
    stays drain-only and never points at anvil's personal route — which cannot reach polaris' campaign."""
    from tests.test_campaign_phase3b import _opened

    app = await _routes_mep_world(tmp_path, monkeypatch)
    _ask, out = await _opened(app)
    cid = out.campaign.campaign_id
    anvil = _two().route("facility")
    async with app.lock:
        await connect._rebind(app, "anvil", anvil, MEPFacility.from_entry(anvil, client_factory=_Status),
                              offer="anvil")
    r = await server._cancel(app, cid, "abort")
    notice = r.notice or ""
    assert r.status == "refused" and "stays on the endpoint it started on" in notice, r
    assert "anvil" not in notice and "lifts these limits" not in notice, notice


def test_extra_in_the_personal_defaults_is_refused_at_ingest():
    """Nit 6: `extra` is the facility template's own keys; a personal route runs hpc-bridge's template, which never
    reads it."""
    from hpc_bridge.catalog.entry import personal_raw_problems

    raw = _raw()
    raw["personal"]["defaults"]["extra"] = {"qos": "standby"}
    problems = personal_raw_problems(raw)
    assert any("personal.defaults.extra" in p and "facility template" in p for p in problems), problems
    assert personal_raw_problems(_raw()) == []


@pytest.mark.parametrize(("machine", "aliases"), [("purdue:anvil", None), ("anv", {"anvil": ["anv"]})],
                         ids=["subject", "alias"])
async def test_a_pin_by_subject_or_alias_is_the_facilitys_choice(monkeypatch, machine, aliases):
    """Guard (kills P8): the session's choice is keyed by the registry id, whichever name HPC_BRIDGE_MACHINE gave."""
    _pin(monkeypatch, machine=machine, route="personal")
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([_two()], aliases=aliases))
    manager = FacilityManager()
    await binding.make_facility(manager)
    assert manager.pin.choice == ("anvil", "personal")
    e = _two()
    assert binding._names_machine(e.route("personal"), manager.pin)
    assert not binding._names_machine(e.route("facility"), manager.pin)


async def test_a_refused_facility_route_says_nothing_of_bringing_your_own(monkeypatch):
    """Guard (kills O3): only a refused personal route is told how to bring the cluster as your own."""
    res, _ = await _connect(_routes_app(), monkeypatch, entries=[fake_entry(id="expanse", facility_key="sdsc")],
                            facility="expanse", route="facility")
    notice = res.notice or ""
    assert res.phase == "failed" and "one route is 'personal'" in notice and "as your own" not in notice, notice


async def test_a_refused_personal_route_names_the_registry_id_whatever_was_typed(monkeypatch):
    """Guard (kills O4): typed by its subject, the name to avoid is still the registry's id."""
    res, _ = await _connect(_routes_app(), monkeypatch, entries=[fake_mep_entry()], facility="globus:globus1",
                            route="personal")
    notice = res.notice or ""
    assert "under a name other than 'globus1'" in notice and "globus:globus1'" not in notice, notice


@pytest.mark.skipif(__import__("shutil").which("bash") is None, reason="needs bash")
@pytest.mark.usefixtures("node_jobs")
async def test_an_ssh_campaigns_abort_refusal_off_its_endpoint_says_nothing_of_facility_campaigns(tmp_path):
    """Guard (kills A1): an SSH campaign refused an abort because another facility is bound is no facility campaign —
    the refusal says nothing of staying drain-only on a facility endpoint, nor points at a route: it says where to
    connect."""
    from tests.test_campaign_phase3a import _opened, _world

    w = _world(tmp_path)
    out = await _opened(w.app)
    w.app.machine = "otherhpc"                                        # another facility: no channel to its pool here
    w.app.state.endpoint_id = "22222222-3333-4444-5555-666666666666"
    r = await server._cancel(w.app, out.campaign.campaign_id, "abort")
    notice = r.notice or ""
    assert r.status == "refused" and "connect_facility to fakehpc first" in notice and "drain-only" not in notice, r
    assert "stays on the endpoint it started on" not in notice and "lifts these limits" not in notice, notice


def test_either_route_s_facility_names_the_interface_its_entry_does():
    """`FacilityMeta.interface`, by which a node resolves the address other nodes reach it by (HPCB_FABRIC_HOST)."""
    from hpc_bridge.facility.base import meta_of
    from hpc_bridge.facility.remote import profile_from_catalog_entry

    raw = _raw()
    raw["personal"]["compute"]["interface"] = "hsn0.561"      # as where a site's network differs by route
    entry = CatalogEntry.model_validate(raw)
    own = SlurmFacility(profile_from_catalog_entry(entry.route("personal"), user="u", account=""), cli=None)
    assert meta_of(own).interface == "hsn0.561"
    assert meta_of(MEPFacility.from_entry(entry.route("facility"), account=None)).interface == "ib0"
