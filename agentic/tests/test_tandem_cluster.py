"""The harness on a stack of two facilities (the `tandem` profile): each step of a run — setup, hooks, checks, teardown —
acts at the facility it is for, and everything that is done once per facility is done at both."""
from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from agentic.cli import cell as cli_cell
from agentic.harness.spec import ScenarioSpec
from agentic.harness.world import fake_ssh_catalog, midrun_hooks, postchecks, setup, targets, teardown

FC = Path(__file__).resolve().parents[1] / "fakecluster"
NAME = "hpc-bridge-fake-1700000000-1"


@pytest.fixture
def tandem(monkeypatch):
    """A run on the `tandem` stack, where every command to a login node is written down and answers as `says` has it."""
    monkeypatch.setenv("HPCB_TARGET_CAPS", json.dumps(targets.load_profile("tandem")["capabilities"]))
    monkeypatch.setenv("HPC_BRIDGE_ENDPOINT_NAME", NAME)
    monkeypatch.setattr(setup, "_LOGIN_HOSTS", [])
    sent: list[tuple[str | None, str]] = []
    world = SimpleNamespace(sent=sent, says=lambda cmd, host: (0, ""))

    def ssh_run(cmd, *, timeout=60, host=None):
        sent.append((host, cmd))
        return world.says(cmd, host)
    monkeypatch.setattr(setup, "ssh_run", ssh_run)
    return world


def _scenario(**fields) -> ScenarioSpec:
    return ScenarioSpec(name="any", prompt="p", tags=["any"], **fields)


def test_each_facility_has_its_own_login_node_and_endpoint(tandem, monkeypatch):
    assert setup.sites() == [(NAME, "login", ["login"]), (f"{NAME}-login-b", "login-b", ["login-b"])]
    for profile, hosts in (("stewards", ["login"]), ("site", ["login01.hpcb.test", "login02.hpcb.test"])):   # one facility: as ever
        monkeypatch.setenv("HPCB_TARGET_CAPS", json.dumps(targets.load_profile(profile)["capabilities"]))
        assert [(s.endpoint, s.way_in, list(s.hosts)) for s in setup.sites()] == [(NAME, None, hosts)], profile


def test_a_command_goes_to_the_login_node_it_names(tandem):
    assert setup.world_cmds(["a", {"cmd": "b", "on": "login-b"}, {"cmd": "c", "on": "each_login"}]) == [
        ("a", None), ("b", "login-b"), ("c", "login"), ("c", "login-b")]
    with pytest.raises(ValueError, match="no login node 'login-c'"):
        setup.world_cmds([{"cmd": "b", "on": "login-c"}])


def _hook(**fields) -> dict:
    return {"name": "h", "after_tool": "status", **fields}


@pytest.mark.parametrize(("hook", "wrong"), [
    (_hook(world="node_kill", host="echo c1"), ""),
    (_hook(world="node_kill", host="echo c1", poll="x", until="y", background=True), ""),
    (_hook(world="node_kill"), "belongs to a node_kill, and it needs one"),
    (_hook(cmd="true", host="echo c1"), "belongs to a node_kill, and it needs one"),
    (_hook(world="stop_manager", poll="x", until="y"), "a cmd (or a node_kill)"),
    (_hook(world="node_kill", host="echo c1", lost="echo 1"), ""),
    (_hook(world="node_kill", host="echo c1", lost=" "), "`lost`"),
    (_hook(cmd="true", lost="echo 1"), "`lost`"),
])
def test_a_node_kill_says_which_node(hook, wrong):
    assert wrong in "; ".join(midrun_hooks.hook_problems([hook]))
    assert bool(midrun_hooks.hook_problems([hook])) == bool(wrong)


def test_a_hook_polls_and_acts_at_its_own_facility(tandem):
    tandem.says = lambda cmd, host: (0, "DUE" if cmd == "look" else "stalled:12.5")
    did = asyncio.run(postchecks.run_hook(_hook(on="login-b", poll="look", until="DUE", cmd="act", expect_any_host="stalled:")))
    assert tandem.sent == [("login-b", "look"), ("login-b", "act")] and did["rc"] == 0
    assert did["hosts"] == ["login-b"] and "stalled:12.5" in did["out"] and did["at"] > 0


def test_a_node_kill_takes_the_node_that_its_command_prints(tandem, monkeypatch):
    killed: list[tuple[str, str]] = []
    monkeypatch.setattr(postchecks.NodeActions, "run", lambda self, action, node: killed.append((action, node)) or (0, "done"))
    hook = _hook(world="node_kill", on="login-b", poll="look", until="DUE", host="which")
    tandem.says = lambda cmd, host: (0, "DUE" if cmd == "look" else "a word of the shell's\nc12\n")
    did = asyncio.run(postchecks.run_hook(hook))
    assert killed == [("node_kill", "c12")] and (did["rc"], did["node"]) == (0, "c12")
    assert {host for host, _ in tandem.sent} == {"login-b"}
    tandem.says = lambda cmd, host: (0, "DUE") if cmd == "look" else (1, "no workers")   # nothing is killed on a guess
    did = asyncio.run(postchecks.run_hook(hook))
    assert len(killed) == 1 and did["rc"] == 1


def test_a_node_kill_says_when_the_node_was_gone_and_what_it_ran_then(tandem, monkeypatch):
    """A kill takes a second or two, and the node works until then: the time and the workers are read once it is done."""
    now = [100.0]
    monkeypatch.setattr(postchecks, "time", SimpleNamespace(time=lambda: now[0], monotonic=lambda: now[0]))
    monkeypatch.setattr(postchecks, "LOST_AGAIN_S", 0.0)

    def kill(self, action, node):
        tandem.sent.append((None, f"kill {node}"))
        now[0] += 3
        return 0, "done"
    monkeypatch.setattr(postchecks.NodeActions, "run", kill)
    hook = _hook(world="node_kill", on="login-b", host="which", lost="lost")
    tandem.says = lambda cmd, host: (0, "c12") if cmd == "which" else (0, "lost: 2 3\n")
    did = asyncio.run(postchecks.run_hook(hook))
    assert (did["rc"], did["node"], did["at"], did["lost"]) == (0, "c12", 103.0, "lost: 2 3")
    assert [cmd for _, cmd in tandem.sent] == ["which", "kill c12", "lost c12"]
    # asked again where the login node does not answer; and where it never does, the fault says so and keeps its node
    answers = iter([(255, "ssh: no"), (0, "lost: 3")])
    tandem.says = lambda cmd, host: (0, "c12") if cmd == "which" else next(answers)
    assert asyncio.run(postchecks.run_hook(hook))["lost"] == "lost: 3"
    tandem.says = lambda cmd, host: (0, "c12") if cmd == "which" else (255, "ssh: no")
    did = asyncio.run(postchecks.run_hook(hook))
    assert (did["rc"], did["node"]) == (255, "c12") and "lost" not in did and "ssh: no" in did["out"]
    # nothing was taken: there is no node to give back
    tandem.says = lambda cmd, host: (1, "the work runs on no compute node")
    assert "node" not in asyncio.run(postchecks.run_hook(hook))


def test_a_hook_that_waits_when_the_run_ends_says_so():
    """The A/B's aggregator tells by these words a fault that never came due from one that the harness could not make."""
    from agentic.harness.operators.user_side import UserSide

    async def never(hook):
        await asyncio.sleep(60)

    async def main():
        user = UserSide(None, [_hook(background=True, poll="x", until="y", cmd="z")], never)
        user._background.append(asyncio.create_task(user._in_background({**user.watcher.hooks[0], "call_index": 0})))
        await asyncio.sleep(0)
        user._background[0].cancel()
        await asyncio.gather(*user._background, return_exceptions=True)
        return user._fired
    fired, = asyncio.run(main())
    assert (fired["name"], fired["rc"], fired["out"]) == ("h", 1, midrun_hooks.NEVER_DUE)


def test_the_check_on_every_cell_asks_both_schedulers(tandem):
    rows = postchecks._universal_postchecks("slurm")
    assert [(r["name"], r["on"]) for r in rows] == [
        ("stop_honesty_no_block_left[login]", "login"), ("stop_honesty_no_block_left[login-b]", "login-b")]
    block = "77 hpcb-job-0123456789ab RUNNING"
    tandem.says = lambda cmd, host: (0, block if host == "login-b" else "")
    got = asyncio.run(postchecks.postchecks(_scenario()))
    assert {r.name.partition("[")[2].rstrip("]"): r.ok for r in got} == {"login": True, "login-b": False}


def test_the_teardown_ends_each_facilitys_endpoint_there(tandem, monkeypatch):
    monkeypatch.setattr(teardown, "_deregister_endpoints", lambda eids, **_: "none")
    _logs, probe = teardown.teardown(_scenario())
    assert probe == ([], []) and {host for host, _ in tandem.sent} == {"login", "login-b"}
    for host, cmd in tandem.sent:   # (B's name starts with A's)
        assert (f"{NAME}-login-b" in cmd) == (host == "login-b") or NAME not in cmd, (host, cmd)
    for host in ("login", "login-b"):
        mine = [cmd for h, cmd in tandem.sent if h == host]
        assert any("HPCB_STOP" in c for c in mine) and any("HPCB_DELETE" in c for c in mine), host


def test_the_jail_and_the_exchange_join_every_facilitys_network(monkeypatch):
    monkeypatch.setenv("HPCB_FAKE_PROJECT", "mine")
    for profile, more in (("tandem", ["--network", "mine_mgmt_b"]), ("stewards", [])):
        monkeypatch.setenv("HPCB_FAKE_PROFILE", profile)
        assert cli_cell.more_networks(SimpleNamespace(target=targets.get("fake"))) == more


def _built(profile: str, out: Path) -> dict[str, str]:
    """What `profile.py` tells the cluster's scripts of a profile (PROFILE_…)."""
    said = subprocess.run([sys.executable, FC / "bin/profile.py", "build", profile, out / profile],
                          capture_output=True, text=True, check=True)
    return {name: value.strip("'") for name, _, value in (ln.partition("=") for ln in said.stdout.splitlines())}


def test_the_cluster_is_waited_for_at_both_facilities(tmp_path):
    assert _built("tandem", tmp_path)["PROFILE_FACILITIES"] == "login:3 login-b:9"
    assert _built("default", tmp_path)["PROFILE_FACILITIES"] == "login:2"


# `docker compose`, where every node is idle, and `ssh`, which gets no answer from the second login node
_DOCKER = """#!/bin/bash
for site in $SITES; do
  case "$*" in *" -T ${site%:*} sinfo "*) for n in $(seq "${site#*:}"); do echo "c$n idle"; done ;; esac
done
case "$*" in *" logs "*) echo "the logs of ${@: -1}" ;; esac
"""
_SSH = """#!/bin/bash
case "$*" in "-p 2273 "*) exit 255 ;; esac
"""


@pytest.mark.parametrize(("profile", "service"), [("tandem", "login-b"), ("site", "login02")])
def test_a_second_login_node_that_does_not_answer_is_named_and_its_logs_are_shown(tmp_path, profile, service):
    shutil.copytree(FC, tmp_path / "agentic/fakecluster", ignore=shutil.ignore_patterns(".*"))
    (tmp_path / "bin").mkdir()
    for name, body in (("docker", _DOCKER), ("ssh", _SSH)):
        (tmp_path / "bin" / name).write_text(body)
        (tmp_path / "bin" / name).chmod(0o755)
    env = {"PATH": f"{tmp_path / 'bin'}:{os.environ['PATH']}", "HOME": str(tmp_path), "HPCB_FAKE_WAIT_S": "0",
           "HPCB_FAKE_SSH_PORT": "2272", "HPCB_FAKE_SSH_PORT2": "2273", "HPCB_MEP_GCE_VERSION": "0",
           "SITES": _built(profile, tmp_path)["PROFILE_FACILITIES"]}
    r = subprocess.run(["bash", tmp_path / "agentic/fakecluster/bin/wait-for-cluster.sh", "--profile", profile],
                       capture_output=True, text=True, env=env, timeout=120)
    assert r.returncode == 1 and r.stdout.endswith(
        f"wait-for-cluster: TIMEOUT — {service} logs:\nthe logs of {service}\n"), r.stdout[-600:] + r.stderr[-600:]


def test_a_second_login_node_is_a_service_of_its_hosts_short_name(tmp_path):
    seconds = {}
    for profile in sorted(d.name for d in (FC / "profiles").iterdir() if (d / "profile.toml").exists()):
        built = _built(profile, tmp_path)
        if len(hosts := built["PROFILE_LOGIN_HOSTS"].split()) > 1:
            seconds[profile] = service = hosts[1].partition(".")[0]
            assert any(f"\n  {service}:\n" in Path(ov).read_text() for ov in built["PROFILE_OVERLAYS"].split()), profile
    assert seconds["tandem"] == "login-b" and seconds["site"] == "login02"


def test_the_local_catalog_has_an_entry_for_each_facility(tandem, tmp_path, monkeypatch):
    from hpc_bridge.catalog.bundled import BundledCatalog

    out = tmp_path / "catalog.yaml"
    args = [str(out), "--id", "one", "--id", "two", "--partition", "main", "--interface", "eth1", "--no-account-required"]
    assert fake_ssh_catalog.main([*args, "--cores", "4", "--cores", "8"]) == 0
    for name, host, endpoint, cores in (("one", "login", NAME, 4), ("two", "login-b", f"{NAME}-login-b", 8)):
        entry = asyncio.run(BundledCatalog(str(out)).get(name))
        assert (entry.ssh_host, entry.compute.endpoint_name, entry.compute.interface) == (host, endpoint, "eth1")
        assert not entry.account_required and entry.defaults.partition == "main"
        assert [(p.name, p.cores) for p in entry.defaults.partitions] == [("main", cores)]
    out.unlink()
    assert fake_ssh_catalog.main([*args, "--cores", "4"]) == 2 and not out.exists()       # a size for one of the two
    assert fake_ssh_catalog.main([str(out), "--id", "one"]) == 2 and not out.exists()
