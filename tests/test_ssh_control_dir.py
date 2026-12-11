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


def test_dirs_our_first_call_made_pass_our_second_under_a_group_writable_umask(tmp_path, monkeypatch):
    # review of #323: os.makedirs made the missing parents 0777 & ~umask (0775 under Debian's umask 002), and the
    # next call refused them as "writable by others" — every dir hpc-bridge makes on the way is the user's alone
    monkeypatch.setenv(VAR, str(tmp_path / "fresh" / "inner" / "cm"))
    old = os.umask(0o002)
    try:
        assert config._control_settings()[0] == str(tmp_path / "fresh" / "inner" / "cm")
        assert config._control_settings()[0] == str(tmp_path / "fresh" / "inner" / "cm")   # the second call too
    finally:
        os.umask(old)
    for d in (tmp_path / "fresh", tmp_path / "fresh" / "inner"):
        assert stat.S_IMODE(os.stat(d).st_mode) == 0o700, d


def test_a_symlinked_ancestor_is_judged_by_where_it_leads(tmp_path, monkeypatch):
    # review of #323: `safe/link -> shared/real` with `shared` world-writable; the walk had stat-ed the path as
    # written and passed it. The usual HPC layout (~/proj -> /project/<group>/…) makes this real.
    (tmp_path / "shared" / "real").mkdir(parents=True)
    os.chmod(tmp_path / "shared", 0o777)
    (tmp_path / "safe").mkdir()
    os.symlink(tmp_path / "shared" / "real", tmp_path / "safe" / "link")
    monkeypatch.setenv(VAR, str(tmp_path / "safe" / "link" / "cm"))
    with pytest.raises(ValueError, match="writable by others"):
        config._control_settings()


def test_a_symlink_in_a_dir_others_can_write_is_refused(tmp_path, monkeypatch):
    # review of #323 round 3: our own link in an open dir passed — anyone who writes that dir can swap the link
    (tmp_path / "safe" / "real").mkdir(parents=True)
    (tmp_path / "open").mkdir()
    os.chmod(tmp_path / "open", 0o777)
    os.symlink(tmp_path / "safe" / "real", tmp_path / "open" / "link")
    monkeypatch.setenv(VAR, str(tmp_path / "open" / "link" / "cm"))
    with pytest.raises(ValueError, match="writable by others"):
        config._control_settings()


def test_a_parent_a_neighbour_makes_in_the_gap_is_judged_after_it_is_made(tmp_path, monkeypatch):
    # review of #323 round 3: the checks ran before the dirs were made; one a neighbour made in between (0777) was
    # taken as ours. The checks run again once the dirs exist.
    monkeypatch.setenv(VAR, str(tmp_path / "race" / "cm"))
    real = config._private_makedirs

    def neighbour_first(path):
        os.mkdir(tmp_path / "race")
        os.chmod(tmp_path / "race", 0o777)
        real(path)

    monkeypatch.setattr(config, "_private_makedirs", neighbour_first)
    with pytest.raises(ValueError, match="writable by others"):
        config._control_settings()


@pytest.mark.parametrize(("name", "why"), [("a b", "space"), ("a%hb", "%"), ("a\tb", "space"), ('a"b', "quote"),
                                           ("a'b", "quote")])
def test_a_value_ssh_cannot_take_as_a_control_path_is_refused(tmp_path, monkeypatch, name, why):
    # review of #322: ssh reads a ControlPath with a space as extra arguments (every ssh then fails), and expands `%h`,
    # `%u`… inside it (the socket would land in another dir): a clear refusal instead
    monkeypatch.setenv(VAR, str(tmp_path / name))
    with pytest.raises(ValueError, match=VAR):
        config._control_settings()
    assert not (tmp_path / name).exists()


def test_a_dir_of_another_user_is_refused(tmp_path, monkeypatch):
    (tmp_path / "cm").mkdir()
    monkeypatch.setenv(VAR, str(tmp_path / "cm"))
    real = os.getuid()
    monkeypatch.setattr(config.os, "getuid", lambda: real + 1)
    with pytest.raises(ValueError, match="another user"):
        config._control_settings()


@pytest.mark.parametrize("mode", [0o777, 0o775])
def test_a_dir_under_a_parent_others_can_write_is_refused(tmp_path, monkeypatch, mode):
    # review of #322: anyone who can write the parent can rename our dir away after the check and plant their own
    # (an ssh mux client does not check who owns the master it talks to, and ours carries seeded credentials)
    parent = tmp_path / "shared"
    parent.mkdir()
    os.chmod(parent, mode)
    monkeypatch.setenv(VAR, str(parent / "cm"))
    with pytest.raises(ValueError, match="writable by others"):
        config._control_settings()
    assert not (parent / "cm").exists()


def test_a_sticky_parent_others_can_write_is_fine(tmp_path, monkeypatch):
    # /tmp's kind: world-writable with the sticky bit — no one renames another's entry there
    parent = tmp_path / "sticky"
    parent.mkdir()
    os.chmod(parent, 0o1777)
    monkeypatch.setenv(VAR, str(parent / "cm"))
    assert config._control_settings()[0] == str(parent / "cm")


@pytest.mark.real_control_budget
def test_the_length_is_counted_in_bytes(tmp_path, monkeypatch):
    # a socket path's limit is bytes: a name of few characters and many bytes does not fit
    monkeypatch.setenv(VAR, "/" + "é" * 40)
    assert len("/" + "é" * 40) <= config._CONTROL_PATH_BUDGET < len(("/" + "é" * 40).encode())
    with pytest.raises(ValueError, match="too long"):
        config._control_settings()


@pytest.mark.real_control_budget
def test_a_value_too_long_for_a_socket_path_is_refused_not_moved(tmp_path, monkeypatch):
    # the default dir falls back to a short one (`_short_control_dir`); a dir the user NAMED never moves elsewhere
    long_dir = tmp_path / ("x" * 80)
    monkeypatch.setenv(VAR, str(long_dir))
    with pytest.raises(ValueError, match="too long"):
        config._control_settings()
    assert not long_dir.exists()
