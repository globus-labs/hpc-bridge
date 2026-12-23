"""An https:// node_proxy (reviews of #420, rounds 2 and 3): refused where a configuration ENTERS, read where it is
stored.

The node agent's client (aiohttp 3.14.5) ignores an HTTPS proxy set in its environment and connects direct, so with
#420's outage tolerance a node given one waits out its dead-man time for an exchange it cannot reach (on main it failed
in seconds). So a NEW one is refused, saying what to give instead: details= (`connect._details_entry`) and the registry's
ingest (`catalog.entry.node_proxy_raw_problems`). But `validate_node_proxy` is also the read check of every stored
catalog entry and config, and 0.1.37 recorded https:// as given: those reads keep the form check alone, so a cold stop
still reaches a block recorded with one (round 3, C1-r3, as #410 did for scratch_root), and the facilities.json rung
serves a cached config without it, saying so — never a silent re-probe. Synthetic names only.
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from hpc_bridge import binding, earlier, models, server
from hpc_bridge.catalog import entry as catalog_entry
from hpc_bridge.catalog.entry import CatalogEntry, Compute
from hpc_bridge.ledger import Ledger
from hpc_bridge.models import FacilityDetails, validate_node_proxy
from tests import test_restart_block_record as rb
from tests.support.sessions import _scripted_login
from tests.test_failed_details import GOOD, HOST, World, _app

PROXY = "https://proxy.example.invalid:3128"
ROOT = Path(__file__).resolve().parents[1]


def _with_proxy(entry_json: str, proxy: str = PROXY) -> str:
    d = json.loads(entry_json)
    d["compute"]["node_proxy"] = proxy
    return json.dumps(d)


def _good(**kw) -> FacilityDetails:
    return FacilityDetails(ssh_host=HOST, interface="ib0", env_setup=GOOD, scratch_root="/scratch/{user}/.hpc-bridge",
                           partition="debug", **kw)


# ---- where a node_proxy enters: refused, saying what to give --------------------------------------------------------

def test_a_new_https_node_proxy_is_a_problem_an_http_one_is_not_and_both_forms_still_read():
    for v in (PROXY, "HTTPS://proxy.example.invalid:3128"):
        why = models.node_proxy_problem(v)
        assert why is not None and "https:// proxy is not supported" in why and "http://host:port" in why, why
    assert validate_node_proxy(PROXY) == PROXY                     # the read check: the form alone, as on main
    assert models.node_proxy_problem("http://proxy.example.invalid:3128") is None
    assert models.node_proxy_problem(None) is None
    for bad in ("proxy.example.invalid:3128", "ftp://x:21", "http://x y:1"):
        with pytest.raises(ValueError):
            validate_node_proxy(bad)


async def test_details_with_an_https_node_proxy_are_refused_before_anything_is_built(monkeypatch):
    w, app = World(monkeypatch), _app()
    res = await server._connect_facility(app, "byo", ssh_host=HOST, details=_good(node_proxy=PROXY))
    assert res.phase == "failed" and "https:// proxy is not supported" in (res.notice or ""), res.notice
    assert "Nothing was started" in res.notice and w.built == [] and w.brought_up == []


def test_the_ingest_refuses_an_https_node_proxy_and_every_seed_passes():
    row = {"id": "made-up", "compute": {"node_proxy": PROXY},
           "personal": {"compute": {"node_proxy": "https://other.example.invalid:8080"}}}
    got = catalog_entry.node_proxy_raw_problems(row)
    assert [g.split(":", 1)[0] for g in got] == ["compute.node_proxy 'https", "personal.compute.node_proxy 'https"], got
    assert catalog_entry.node_proxy_raw_problems({"compute": {"node_proxy": "http://proxy.example.invalid:3128"}}) == []
    for p in sorted((ROOT / "src" / "hpc_bridge" / "catalog" / "seed").glob("*.yaml")):
        for row in yaml.safe_load(p.read_text()) or []:
            assert catalog_entry.node_proxy_raw_problems(row) == [], p.name


# ---- where it is stored: still read --------------------------------------------------------------------------------

def test_a_stored_entry_with_an_https_node_proxy_still_reads():
    got = Compute.model_validate({"scheduler": "slurm", "interface": "ib0", "env_setup": "true",
                                  "scratch_root": "$HOME/x", "node_proxy": PROXY})
    assert got.node_proxy == PROXY
    assert FacilityDetails(ssh_host=HOST, interface="ib0", env_setup=GOOD, scratch_root="$HOME/x", partition="debug",
                           node_proxy=PROXY).node_proxy == PROXY   # a facilities.json record, read back


async def test_a_cold_stop_reaches_a_block_an_earlier_plugin_recorded_with_an_https_node_proxy(monkeypatch):
    """C1-r3: a cold stop builds its facility from the ledger's record of the block (`earlier._facility`). With the
    refusal in the read check, the record no longer parsed: "NOT confirmed stopped", no release sent."""
    fac = rb._Slurm()
    await rb._session_1(monkeypatch, fac)
    led = Ledger.open()
    rec = rb._open(rb.EID)[0]
    with led._tx() as c:   # the record as 0.1.37 wrote it for details= node_proxy="https://…" (it accepted that)
        c.execute("update block set entry = ? where endpoint_id = ?", (_with_proxy(rec["entry"]), rb.EID))
    s2 = rb._server(monkeypatch, fac, bound=False)
    log = _scripted_login(monkeypatch, releases=["released 40\n"])
    st = await server._stop_endpoint(s2)
    assert st.status == "down" and st.spend_stopped is True, st.notice
    assert [k for k, _ in log if k == "release"], log


async def test_the_facility_is_built_from_such_a_record_and_it_counts_as_the_sessions(monkeypatch):
    fac = rb._Slurm()
    await rb._session_1(monkeypatch, fac)
    raw = _with_proxy(rb._open(rb.EID)[0]["entry"])
    sentinel = object()
    app = rb._server(monkeypatch, fac, bound=False)
    monkeypatch.setattr(binding, "_facility_from_entry", lambda entry, *, account, **_: sentinel)
    got, _entry, why = await earlier._facility(app, [{"entry": raw, "facility": "mine"}])
    assert got is sentinel and why is None
    app.bound_entry = CatalogEntry.model_validate_json(rb._open(rb.EID)[0]["entry"])   # bound again, no proxy named
    assert earlier._of_session(app, {"entry": raw}) is True


async def test_a_cached_config_with_an_https_node_proxy_is_served_without_it_saying_so_never_re_probed(monkeypatch):
    """The facilities.json rung read the cached config through FacilityDetails: refused, it was skipped silently and
    the login node probed again (an MFA facility asks again). The node ignored that proxy anyway, so the config is
    served without it, and the answer says so."""
    w, app = World(monkeypatch), _app()
    binding._facility_store().put(HOST, {**_good().model_dump(mode="json"), "node_proxy": PROXY})
    res = await server._connect_facility(app, "byo", ssh_host=HOST)
    assert w.probed == [], "the cached config was skipped and the login node probed again"
    assert app.session_facilities["byo"].compute.node_proxy is None
    notes = (res.notice or "") + app.directive_notes.get("byo", "")
    assert f"node_proxy {PROXY!r} is left out" in notes, (res.phase, notes[:600])
