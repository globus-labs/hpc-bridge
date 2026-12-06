"""The spend follow-ups' small leftovers (2026-12), each pinned before it was changed.

1. A partition and an account are checked by ONE rule, `models.NAME` applied whole (`fullmatch`), the rule submit_job
   and the envelope already use. ensure_endpoint_up had its own two copies of the pattern (`warmth._VALID_PARTITION`,
   `_VALID_ACCOUNT`) applied with `match`, where `$` also matches before a final newline, so "main\\n" passed there.
2. `connect._details_entry`'s `if details.ssh_host:` could never be false, nor `binding._entry_from_details`'s
   `details.ssh_host or facility` fall back: `FacilityDetails.ssh_host` is required and validated non-empty
   (`validate_host`), and nothing between the model and those lines changes it. Both removed; a connect with details=
   keeps its pending cache as before (tests/test_failed_details.py pins that).
"""
from __future__ import annotations

import pytest
from pydantic import ValidationError

from hpc_bridge.models import NAME, FacilityDetails
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx, _ensure_endpoint_up
from tests.fakes import FakeFacility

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
