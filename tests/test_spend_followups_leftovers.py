"""The spend follow-ups' small leftovers (2026-12), each pinned before it was changed.

1. A partition and an account are checked by ONE rule, `models.NAME` applied whole (`fullmatch`), the rule submit_job
   and the envelope already use. ensure_endpoint_up had its own two copies of the pattern (`warmth._VALID_PARTITION`,
   `_VALID_ACCOUNT`) applied with `match`, where `$` also matches before a final newline, so "main\\n" passed there.
2. `connect._details_entry`'s `if details.ssh_host:` could never be false, nor `binding._entry_from_details`'s
   `details.ssh_host or facility` fall back: `FacilityDetails.ssh_host` is required and validated non-empty
   (`validate_host`), and nothing between the model and those lines changes it. Both removed; a connect with details=
   keeps its pending cache as before (tests/test_failed_details.py pins that).
3. One connect wrote its scheduler_options as directives twice (`binding._directive_details`, then again inside
   `_entry_from_details`): now once, on the details= rung and on the cache rung alike.
4. `config.py` said it read every environment variable; most are read there, and each one read elsewhere is named in
   the vault's Reference/Configuration.md ("Where these are read"), as its docstring now says.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest
from pydantic import ValidationError

from hpc_bridge import binding
from hpc_bridge.models import NAME, FacilityDetails
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx, _ensure_endpoint_up
from tests.fakes import FakeFacility

ROOT = Path(__file__).resolve().parents[1]

# ---- 1. one name rule --------------------------------------------------------------------------------------------------

NAMES = ["main", "a.b:c-d_1", "x" * 64, "", "x" * 65, "bad; rm -rf /", "$(id)", "ma in", "main\n", "main\r", "\nmain"]


@pytest.mark.parametrize("field", ["partition", "account"])
@pytest.mark.parametrize("value", NAMES)
async def test_ensure_endpoint_up_checks_a_partition_or_account_by_the_one_name_rule(field, value):
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    res = await _ensure_endpoint_up(app, **{field: value})
    refused = f"invalid {field}" in (res.notice or "")
    assert refused == (NAME.fullmatch(value) is None), (value, res.status, res.notice)
    if refused:
        assert not f.provisioned and "compute" not in app.shapes                   # refused before any state


# ---- 2. a connect with details= always has an ssh_host -------------------------------------------------------------------

_DETAILS = dict(ssh_host="frontier.olcf.ornl.gov", interface="hsn0", env_setup="true",
                scratch_root="/lustre/{user}/.hpc-bridge", partition="batch")


@pytest.mark.parametrize("host", ["", "   ", "bad host", "-oProxyCommand=x"])
def test_details_without_a_usable_ssh_host_are_refused_by_the_model(host):
    with pytest.raises(ValidationError):
        FacilityDetails(**{**_DETAILS, "ssh_host": host})
    with pytest.raises(ValidationError):
        FacilityDetails(**{k: v for k, v in _DETAILS.items() if k != "ssh_host"})   # required: no default


# ---- 3. a connect writes its scheduler_options as directives once ---------------------------------------------------------

def _count_directive_passes(monkeypatch) -> list[str | None]:
    calls: list[str | None] = []
    real = binding._directive_details

    def counted(details):
        calls.append(details.scheduler_options)
        return real(details)

    monkeypatch.setattr(binding, "_directive_details", counted)
    return calls


async def test_a_connect_with_details_writes_its_directives_once(monkeypatch):
    from hpc_bridge import server
    from tests.test_catalog_flow import _byo_app, _details

    calls = _count_directive_passes(monkeypatch)
    app = _byo_app(monkeypatch, FakeFacility())
    res = await server._connect_facility(app, "frontier", details=_details(scheduler="pbs", scheduler_options="-l x=y"))
    assert res.phase == "needs_account", res
    assert calls == ["-l x=y"], calls                                          # once, on the details as given
    entry = app.session_facilities["frontier"]
    assert entry.compute.scheduler_options == "#PBS -l x=y"                   # written as the submit script carries it
    assert "#PBS -l x=y" in (res.notice or ""), res.notice                     # and the rewrite said back


async def test_a_connect_served_from_the_cache_writes_its_directives_once(monkeypatch):
    from hpc_bridge import server
    from tests.test_catalog_flow import _byo_app, _details

    binding._facility_store().put("midway3", _details(ssh_host="midway3", scheduler="pbs",
                                                      scheduler_options="-l x=y").model_dump(mode="json"))
    calls = _count_directive_passes(monkeypatch)
    app = _byo_app(monkeypatch, FakeFacility())
    res = await server._connect_facility(app, "midway3", ssh_host="midway3")
    assert app.session_facilities["midway3"].compute.scheduler_options == "#PBS -l x=y", res
    assert "#PBS -l x=y" in (res.notice or ""), res.notice                     # the cached bare option, said back
    assert calls == ["-l x=y"], calls


# ---- 4. where the environment variables are read ---------------------------------------------------------------------------

_READS = (r'os\.environ\.get\(\s*"([A-Z][A-Z0-9_]*)"', r'os\.environ\[\s*"([A-Z][A-Z0-9_]*)"\s*\](?!\s*=[^=])',
          r'os\.getenv\(\s*"([A-Z][A-Z0-9_]*)"')


def test_every_variable_read_outside_config_is_named_where_the_vault_says_so():
    read: dict[str, str] = {}
    for p in sorted((ROOT / "src" / "hpc_bridge").rglob("*.py")):
        if p.name == "config.py":
            continue
        for pat in _READS:
            for name in re.findall(pat, p.read_text()):
                read.setdefault(name, p.name)
    assert "HPC_BRIDGE_ENVELOPE_MAX" in read and "HPC_BRIDGE_STATE_DIR" in read, read      # the scan finds them
    text = (ROOT / "docs" / "hpc-bridge-vault" / "Reference" / "Configuration.md").read_text()
    note = text.split("Where these are read", 1)[1]
    missing = {name: where for name, where in read.items() if f"`{name}`" not in note}
    assert not missing, f"read outside config.py but not named in Configuration.md's note: {missing}"
    doc = (ROOT / "src" / "hpc_bridge" / "config.py").read_text().split('"""')[1]
    assert "every environment variable" not in doc, doc                       # it never read every one
