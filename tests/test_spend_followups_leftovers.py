"""The spend follow-ups' small leftovers (2026-12), each pinned before it was changed.

1. A partition and an account are checked by ONE rule, `models.NAME` applied whole (`fullmatch`), the rule submit_job
   and the envelope already use. ensure_endpoint_up had its own two copies of the pattern (`warmth._VALID_PARTITION`,
   `_VALID_ACCOUNT`) applied with `match`, where `$` also matches before a final newline, so "main\\n" passed there.
"""
from __future__ import annotations

import pytest

from hpc_bridge.models import NAME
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
