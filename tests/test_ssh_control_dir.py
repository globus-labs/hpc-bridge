"""HPC_BRIDGE_SSH_CONTROL_DIR (2026-12-11): where hpc-bridge keeps its SSH ControlMaster sockets, apart from its state.

A process with a state dir of its own (the live facility runner) shares the user's sign-ins by pointing its sockets
at the user's own `~/.hpc-bridge/cm` — where the user's ssh config already keeps them for their MFA facilities. A
teardown never closes a shared connection (#321), so sharing is safe. A value that cannot serve is refused, loudly:
never a silent fallback to another dir (`_short_control_dir`'s, for the default only)."""
from __future__ import annotations

import os
import stat

import pytest

from hpc_bridge import config

VAR = "HPC_BRIDGE_SSH_CONTROL_DIR"


def test_the_setting_puts_the_sockets_there_apart_from_the_state_dir(tmp_path, monkeypatch):
    cm = tmp_path / "shared-cm"
    monkeypatch.setenv(VAR, str(cm))
    got, persist = config._control_settings()
    assert got == str(cm) and persist == 60
    assert stat.S_IMODE(os.stat(cm).st_mode) == 0o700           # the socket runs commands without a new login
    assert not str(got).startswith(os.environ["HPC_BRIDGE_STATE_DIR"])


def test_a_home_relative_value_is_expanded(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv(VAR, "~/cm")
    assert config._control_settings()[0] == str(tmp_path / "cm")


def test_unset_or_empty_keeps_the_state_dirs_own(monkeypatch):
    monkeypatch.setenv(VAR, "  ")
    got, _ = config._control_settings()
    assert got == os.path.join(os.environ["HPC_BRIDGE_STATE_DIR"], "cm")


def test_persist_zero_still_turns_multiplexing_off(tmp_path, monkeypatch):
    monkeypatch.setenv(VAR, str(tmp_path / "cm"))
    monkeypatch.setenv("HPC_BRIDGE_SSH_CONTROL_PERSIST", "0")
    assert config._control_settings() == (None, 60)
    assert not (tmp_path / "cm").exists()


@pytest.mark.parametrize("why", ["relative", "symlink", "file"])
def test_a_value_that_cannot_serve_is_refused_never_replaced(tmp_path, monkeypatch, why):
    target = tmp_path / "real-cm"
    target.mkdir()
    value = {"relative": "cm", "symlink": str(tmp_path / "link"), "file": str(tmp_path / "f")}[why]
    if why == "symlink":
        os.symlink(target, value)      # a planted link must not pass as our dir
    if why == "file":
        (tmp_path / "f").write_text("")
    monkeypatch.setenv(VAR, value)
    with pytest.raises(ValueError, match=VAR):
        config._control_settings()


@pytest.mark.real_control_budget
def test_a_value_too_long_for_a_socket_path_is_refused_not_moved(tmp_path, monkeypatch):
    # the default dir falls back to a short one (`_short_control_dir`); a dir the user NAMED never moves elsewhere
    long_dir = tmp_path / ("x" * 80)
    monkeypatch.setenv(VAR, str(long_dir))
    with pytest.raises(ValueError, match="too long"):
        config._control_settings()
    assert not long_dir.exists()
