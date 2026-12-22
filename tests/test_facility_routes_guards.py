"""Guards from facility-routes review round 3 (b86990a..765333b). Each holds a mutation the other tests let through:
an `_Again` pass never reuses a failure from before a login (G1/G2); the presets' route after a failed or successful
pin (Q4, Q5, Q6, Q10). No real lifespan anywhere."""
from __future__ import annotations

import pytest

from hpc_bridge import binding, connect
from hpc_bridge.catalog.entry import CatalogEntry
from hpc_bridge.facility_manager import FacilityManager
from hpc_bridge.models import FacilityDetails
from tests.fakes import FakeCatalog, fake_mep_entry
from tests.test_facility_routes import _builder, _connect, _pin, _routes_app, _run_login, _two


class _Counting(FakeCatalog):
    def __init__(self, entries, *, fail: int = 0):
        super().__init__(entries)
        self.reads, self.fail = 0, fail

    async def get(self, machine_id):
        self.reads += 1
        if self.reads <= self.fail:
            raise RuntimeError("503 Unavailable.ServiceMaintenance: down")
        return await super().get(machine_id)


# --- nit 4 follow-through: an `_Again` pass after a pass that read again post-login --------------------------------

@pytest.mark.parametrize("fail", [2, 1], ids=["re-read-failed", "re-read-answered-none"])
async def test_probe_again_pass_after_a_login_reads_again(monkeypatch, tmp_path, fail):
    """Registry down at the route step; a login lands in pass 1, which reads again (fails again, or answers "no such
    facility"); the local cache serves the config; a concurrent connect drops it before the lock: `_Again`. Pass 2 gets
    `_Route(route)` (no read, no error) and reads the registry a third time."""
    from hpc_bridge.state import FacilityStore
    from tests.test_login import _StubFlow

    store = FacilityStore(tmp_path / "facilities.json")
    store.put("login.example.org", FacilityDetails(ssh_host="login.example.org", interface="eth0", env_setup="true",
                                                   scratch_root="/s/{user}", partition="debug").model_dump(mode="json"))
    monkeypatch.setattr(binding, "_facility_store", lambda: store)
    cat = _Counting([], fail=fail)
    monkeypatch.setattr(binding, "make_catalog", lambda: cat)
    app = _routes_app()
    app.login_flow = _StubFlow(required=True, wait_result="done")
    calls: list = []

    def build(entry, *, account, **_):
        calls.append(entry.id)
        if len(calls) == 1:
            app.session_facilities.pop("mycluster", None)   # another connect dropped this session's config meanwhile
        return _builder([])(entry, account=account)

    monkeypatch.setattr(binding, "_facility_from_entry", build)
    res = await connect._connect_facility(app, "mycluster", ssh_host="login.example.org", run_login=_run_login)
    print(f"\nfail={fail}: reads={cat.reads} builds={len(calls)} phase={res.phase} :: {(res.notice or '')[:160]}")
    assert len(calls) == 2            # two passes happened
    assert cat.reads == 3             # route step, pass 1's post-login read, and pass 2's read again


# --- should-fix 1 follow-through: the presets under every pin shape ------------------------------------------------

def _failed_pin(monkeypatch, **kw):
    _pin(monkeypatch, **kw)
    cat = _Counting([_two()], fail=1)
    monkeypatch.setattr(binding, "make_catalog", lambda: cat)


@pytest.mark.parametrize(("machine", "route", "takes", "said"), [
    ("anvil", "personal", "anvil-personal", "applies only to the personal route of HPC_BRIDGE_MACHINE=anvil"),
    ("anvil", "facility", "anvil", "applies only to the facility route of HPC_BRIDGE_MACHINE=anvil"),
    ("anvil", None, "anvil", "applies only to the facility route of HPC_BRIDGE_MACHINE=anvil"),
    ("purdue:anvil", "personal", "anvil-personal",
     "applies only to the personal route of HPC_BRIDGE_MACHINE=purdue:anvil"),
])
async def test_probe_failed_pin_presets(monkeypatch, machine, route, takes, said):
    _failed_pin(monkeypatch, machine=machine, route=route)
    with pytest.raises(RuntimeError):
        await binding.make_facility(FacilityManager())
    got: list = []

    def build(entry, *, account, **_):
        got.append((entry.id, account))
        return _builder([])(entry, account=account)

    monkeypatch.setattr(binding, "_facility_from_entry", build)
    app = _routes_app()
    notes = {}
    for r in ("personal", "facility"):
        res = await connect._connect_facility(app, "anvil", route=r, run_login=_run_login)
        notes[r] = res.notice or ""
    applied = [i for i, a in got if a == "abc123456"]
    print(f"\n{machine}/{route}: applied to {applied}; facility note: {notes['facility'][:110]!r}; "
          f"personal note: {notes['personal'][:110]!r}")
    assert applied == [takes]
    other = "facility" if takes == "anvil-personal" else "personal"
    assert said in notes[other], notes[other]


async def test_probe_successful_pins_presets_and_notes(monkeypatch):
    orig = binding._facility_from_entry
    for route, other, said in (("personal", "facility", "the personal route of"),
                               (None, "personal", "the facility route of")):
        monkeypatch.setattr(binding, "_facility_from_entry", orig)
        _pin(monkeypatch, route=route)
        app = _routes_app()
        await binding.make_facility(app.facility_manager)
        res, _ = await _connect(app, monkeypatch, route=other)
        assert f"applies only to {said} HPC_BRIDGE_MACHINE=anvil" in (res.notice or ""), res.notice
    # another facility entirely: no route named
    monkeypatch.setattr(binding, "_facility_from_entry", orig)
    _pin(monkeypatch, route="personal")
    app = _routes_app()
    await binding.make_facility(app.facility_manager)
    res, _ = await _connect(app, monkeypatch, entries=[fake_mep_entry()], facility="globus1")
    assert "applies only to HPC_BRIDGE_MACHINE=anvil, so" in (res.notice or ""), res.notice


# --- the private attribute ----------------------------------------------------------------------------------------

def test_probe_private_attribute_never_serialised():
    p = _two().route("personal")
    assert p.facility_names() == ("anvil", "purdue:anvil")
    for text in (p.model_dump_json(), str(p.model_dump()), str(p.model_dump(mode="json"))):
        assert "_facility" not in text
    back = CatalogEntry.model_validate_json(p.model_dump_json())
    assert back.facility_names() == ("anvil-personal", "purdue:anvil-personal")   # a ledger round trip drops it
    assert back != p          # pydantic compares private attributes: a derived route no longer equals its round trip


# --- one-route SSH facility under HPC_BRIDGE_ROUTE: an alias pin, and a failed pin -----------------------------------

def _expanse():
    from tests.fakes import fake_entry
    return fake_entry(id="expanse", facility_key="sdsc")


@pytest.mark.parametrize("pin", ["alias-pinned", "failed"])
async def test_probe_one_route_ssh_facility_keeps_its_presets_under_route(monkeypatch, pin):
    """HPC_BRIDGE_ROUTE=personal with a one-route SSH facility: by an alias pin that succeeded, or a pin that failed —
    a connect of it takes HPC_BRIDGE_ACCOUNT (holds Q4 and Q10)."""
    machine = "exp" if pin == "alias-pinned" else "expanse"
    _pin(monkeypatch, machine=machine, route="personal", entries=[_expanse()])
    cat = _Counting([_expanse()], fail=1 if pin == "failed" else 0)
    cat._aliases = {"expanse": ["exp"]}
    monkeypatch.setattr(binding, "make_catalog", lambda: cat)
    app = _routes_app()
    if pin == "failed":
        with pytest.raises(RuntimeError):
            await binding.make_facility(app.facility_manager)
    else:
        await binding.make_facility(app.facility_manager)
    got: list = []

    def build(entry, *, account, **_):
        got.append((entry.id, account))
        return _builder([])(entry, account=account)

    monkeypatch.setattr(binding, "_facility_from_entry", build)
    await connect._connect_facility(app, "expanse", run_login=_run_login)
    assert got == [("expanse", "abc123456")], got
