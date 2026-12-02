"""The unit tier never opens the developer's own Globus Compute token store (batch phase 3b, item 5 of the brief).

`globus_compute_sdk` 4.18 keeps its tokens in `<compute dir>/storage.db`, the compute dir being
`$GLOBUS_COMPUTE_USER_DIR` when set, else `~/.globus_compute` (`sdk/compute_dir.py:get_compute_dir`, read at every
call; `sdk/auth/token_storage.py:_get_storage_filepath` creates the dir and `get_token_storage` opens the db). Before
this guard the unit tier created and opened `~/.globus_compute/storage.db` under the developer's real HOME. With
`HPC_BRIDGE_TEST_GUARD=1` (tests/conftest.py sets it), every test now points the SDK — and hpc-bridge's own endpoint
CLI dir, `HPC_BRIDGE_USER_DIR` — at a scratch dir of its own; a session-wide audit hook (stage B) fails the run if any
path under the real one is opened.

Written failing first (stage A, strict xfail): on main nothing sets GLOBUS_COMPUTE_USER_DIR, so the SDK resolves to the
default under HOME. Neither test opens anything under the developer's real HOME, red or green: the first only computes
the path; the second gives the process a HOME of its own (a temporary "real" home) before the SDK opens its store.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

pytestmark = [pytest.mark.xfail(strict=True, reason="batch phase 3b, stage A: the token-store guard, failing first")]

_SEEN: list[tuple[str, str]] = []
_WATCH: list[bool] = [False]
_EVENTS = frozenset({"open", "sqlite3.connect", "sqlite3.connect/handle", "os.mkdir", "os.listdir", "os.scandir"})


def _hook(event: str, args: tuple) -> None:
    if _WATCH[0] and event in _EVENTS and args:
        _SEEN.append((event, os.fsdecode(args[0]) if isinstance(args[0], str | bytes | os.PathLike) else str(args[0])))


sys.addaudithook(_hook)   # (an audit hook stays for the process; it records only while a test watches)


def test_the_sdk_token_store_points_at_a_scratch_dir_under_the_guard(tmp_path):
    """Under the guard GLOBUS_COMPUTE_USER_DIR is set, to a dir of this test's own, and the SDK resolves to it — never
    to `~/.globus_compute` (computed only: nothing is opened or created here)."""
    from globus_compute_sdk.sdk.compute_dir import COMPUTE_DIR_ENV, get_compute_dir

    assert COMPUTE_DIR_ENV == "GLOBUS_COMPUTE_USER_DIR"   # the variable the installed SDK honours (4.18)
    assert os.environ.get("HPC_BRIDGE_TEST_GUARD") == "1"
    got = os.environ.get(COMPUTE_DIR_ENV)
    assert got, "the guard sets GLOBUS_COMPUTE_USER_DIR"
    assert Path(got).is_relative_to(tmp_path.parent.parent), (got, tmp_path)    # pytest's own tmp tree
    assert get_compute_dir() == Path(got) != Path.home() / ".globus_compute"
    assert os.environ.get("HPC_BRIDGE_USER_DIR") == got, "hpc-bridge's endpoint CLI dir follows it"


def test_opening_the_sdk_token_store_never_touches_the_home_it_would_default_to(tmp_path, monkeypatch):
    """The product opens the store as the SDK does (`get_token_storage()`: login.py, login_flow_manager.py). With HOME
    a temporary stand-in for the developer's, every path the open touches is under the guard's scratch dir — none
    under `<HOME>/.globus_compute` — and the store exists there afterwards."""
    from globus_compute_sdk.sdk.auth.token_storage import get_token_storage

    home = tmp_path / "real-home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    real = home / ".globus_compute"
    _SEEN.clear()
    _WATCH[0] = True
    try:
        store = get_token_storage()
        try:
            store.get_token_data("funcx_service")
        finally:
            store.close()
    finally:
        _WATCH[0] = False
    touched = [(e, p) for e, p in _SEEN if Path(p).is_absolute() and Path(p).is_relative_to(real)]
    assert touched == [] and not real.exists(), touched
    scratch = Path(os.environ["GLOBUS_COMPUTE_USER_DIR"])
    assert (scratch / "storage.db").is_file() and not scratch.is_relative_to(home), scratch
