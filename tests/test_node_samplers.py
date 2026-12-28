"""A sampler on every node of a multi-node job, hpc-bridge's side (#395; vault `Planned/Node telemetry.md` §7). Written
failing first: on main (bfab500a) a multi-node job's steward sampled only the node its job script runs on, and the
page said "1 of 5 reporting", "its steward samples only the node its job script runs on".

What is pinned here (the node's side is tests/test_node_samplers_node.py; the lifetime on a real Slurm and a real
OpenPBS is agentic/fakecluster/bin/node_samplers_cell.py):
1. **job.sh starts them, with the scheduler's own launcher** (`sched_jobs.sampler_lines`), for every job of several nodes
   whose steward was placed and which may carry a node process (the footprint rule) — at every size: Slurm's
   `srun --overlap --ntasks-per-node=1` (a step of the job, sharing every resource with the user's own steps); PBS's
   `mpiexec --ppn 1` where `mpiexec` is Cray PALS's, else `pbsdsh` — never OpenPBS's own mpiexec wrapper, never ssh
   or nohup. One job, one node, a job with no steward, a slice under the footprint rule: the script as before.
2. **The ledger says so** (`job.node_samplers`), and the page's words for nodes not sampled yet follow it.
3. **The page counts each node sampler as its run's node** (`telemetry.view`): one row per node, "k of N" with k the
   steward and its samplers, each node's own flags; a sampler of an earlier run is not current; an array's samplers
   belong to their task (the rate's floor counts tasks, not nodes).
4. **The shipped sampler against a real exchange** (Academy's own server on 127.0.0.1): it registers, pushes samples
   naming its steward into the job's mailbox — each one hpc-bridge keeps (`clean_sample`) and the page counts —, and
   ends with its job (its exit code, its steward's silence); a credential refused does not end it; with telemetry off
   it samples nothing, and connects only once its job names a service on its node, to say that one.
5. **job.sh tells the job's commands where to write their own numbers** (`HPCB_METRICS_FILE`, `HPCB_METRICS_DIR`): the
   file its node's samples read, one a node and an array task, whatever the session or the job's env had there.
6. **…and where to name what they serve** (`HPCB_SERVICES_FILE`, `HPCB_SERVICES_DIR`), and the address other nodes reach
   their node by (`HPCB_FABRIC_HOST`): the node's name, or in a job with a steward the installed node program's answer,
   never a failed job.
"""
from __future__ import annotations

import asyncio
import json
import os
import shutil
import stat
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest

from hpc_bridge import counterpart, login, node_install, sched_jobs, stewards, telemetry
from hpc_bridge.ledger import Ledger, Owner
from tests.support import node_home
from tests.test_exchange_cut import _until
from tests.test_steward_exchange import TapExchange, _close, _credential, _events, _gather, _home
from tests.test_stewards import HOUR, TOKEN, _script, _submit, _world

BASH = shutil.which("bash")
pytestmark = [pytest.mark.skipif(BASH is None, reason="needs bash")]
JOB = "job-0123456789ab"
BOX = str(uuid.uuid4())
PROXY = "http://proxy.example.invalid:3128"   # the job's own facility's way to the exchange


def _spec(app, **kw):
    base = {"command": "srun -N3 hostname", "session_id": "default", "account": None, "partition": "main",
            "nodes": 3, "cores": None, "memory_gb": None, "gpus": None, "whole_node": None, "walltime": "01:00:00",
            "array": None, "depends_on": None}
    return sched_jobs.spec_of(app, **{**base, **kw})


@pytest.fixture
def on(tmp_path, monkeypatch):
    """tests/test_stewards.py's world, stewards on, a token handed in (nothing reaches a network)."""
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: None)
    w = _world(tmp_path, on=True)
    monkeypatch.setattr(stewards, "_now", w.clock)
    stewards.hand_token(w.app, TOKEN, w.clock.t + 48 * HOUR)
    return w


# ---- 1. job.sh starts a sampler on every node, by the scheduler's own launcher ---------------------------------------

def test_a_multi_node_job_s_script_starts_its_samplers_after_its_steward_and_before_its_payload(on):
    spec = _spec(on.app)
    text = sched_jobs.job_script(on.app, job_id=JOB, envelope_id="env-0123456789ab", spec=spec, deadline=time.time(),
                                 steward=BOX)
    lines = text.split("\n")
    added = sched_jobs.sampler_lines(JOB, BOX, spec.walltime_s, sched="slurm", nodes=3, whole_node=True, proxy=None)
    start = lines.index(added[0])
    assert lines[start:start + len(added)] == added
    keeper = next(i for i, ln in enumerate(lines) if ln.startswith("__hpcb_keep()"))
    scrub = next(i for i, ln in enumerate(lines) if "ENDPOINT_VENV_SCRUB" in ln)
    assert keeper < start < scrub                                    # beside the steward, before the session's env
    [srun] = [ln.strip() for ln in added if ln.strip().startswith("srun --overlap")]
    assert srun.startswith("srun --overlap --nodes=3 --ntasks=3 --ntasks-per-node=1 --cpus-per-task=1 ")
    assert "--role sampler" in srun and f"--mailbox {BOX} --record {JOB}" in srun and "--whole-node" in srun
    assert '--lead "$(uname -n)"' in srun and srun.endswith("& __hpcb_lp=$!")   # in the background, its pid kept
    assert "ssh" not in "\n".join(added) and "nohup" not in "\n".join(added)
    # only where the node program is installed and has the sampler role; otherwise samplers.log says which. With
    # telemetry off they start too: they say the services the job names on its other nodes
    assert added[2] == 'if [ -z "$__hpcb_sw" ]; then __hpcb_why="the node program is not installed here"'
    assert f"grep -q '{sched_jobs.SAMPLER_ROLE_MARK}'" in added[3] and "telemetry_s" not in "\n".join(added)
    p = subprocess.run([BASH, "-n"], input=text, capture_output=True, text=True)
    assert p.returncode == 0, p.stderr


@pytest.mark.parametrize("own,other", [(PROXY, None), (None, PROXY)], ids=["a proxy", "directly"])
@pytest.mark.parametrize("sched", ["slurm", "pbs"])
def test_a_job_s_monitors_go_out_as_its_own_facility_does_whichever_wrote_the_home_last(on, tmp_path, sched, own,
                                                                                         other):
    """Machines that share a home share its counterpart.json, and the last install's proxy is there (Crux and Sophia,
    live 2026-12-25). The job's own script, run: its steward's attach and its samplers, whichever launcher starts
    them, are told its own facility's way to the exchange, or that it has none."""
    on.app.facility.profile.scheduler = sched
    on.app.facility.profile.node_proxy = other                       # the last install: the other machine's
    installed = node_install.node_config(on.app, "https://exchange.example.invalid")
    on.app.facility.profile.node_proxy = own
    on.app.facility.profile.interface = "hsn0.561" if own else None  # what its workers bind to, as its entry says
    nh = on.home / node_install.COUNTERPART_DIR
    node_home.program(nh / node_home.ARCH / "venv" / "bin" / "python", "#!/bin/sh\nexit 0\n")
    (nh / "counterpart.py").write_bytes(node_install.shipped())
    (nh / "counterpart.json").write_text(json.dumps(installed, sort_keys=True))
    ways = on.home / "ways"
    ways.touch()
    node_home.program(nh / node_install.NODE_PYTHON,                 # notes how each role was told to go out, and ends
                      '#!/bin/sh\ncase "$*" in *--fabric-host) exit 0;; esac\n'
                      'echo "$3=${HPCB_COUNTERPART_PROXY-unset} by ${HPCB_COUNTERPART_IFACE-unset}" '
                      f'>> "{ways}"\n'
                      f'exit {sched_jobs.ATTACH_STOP}\n')
    launcher = {"slurm": tmp_path / "bin" / "srun", "pbs": tmp_path / "pals" / "bin" / "mpiexec"}[sched]
    node_home.program(launcher, '#!/bin/sh\nif [ "$1" = --version ]; then echo "slurm 23.11.4"; exit 0; fi\n'
                                'while [ "${1#/}" = "$1" ]; do shift; done\nexec "$@"\n')   # its options, then runs it
    (tmp_path / "nodefile").write_text("c1\nc2\nc3\n")
    spec = _spec(on.app, command=f'while [ "$(wc -l < "{ways}")" -lt 2 ]; do sleep 0.05; done')
    text = sched_jobs.job_script(on.app, job_id=JOB, envelope_id="env-0123456789ab", spec=spec, deadline=time.time(),
                                 steward=BOX)
    Path(sched_jobs.job_dir(on.app, JOB)).mkdir(parents=True)
    subprocess.run([BASH], input=text, text=True, check=True, timeout=30, stdout=subprocess.DEVNULL,
                   env={"PATH": f"{launcher.parent}:{os.environ['PATH']}", "HOME": str(on.home),
                        "PBS_NODEFILE": str(tmp_path / "nodefile")})
    by = f"{own or ''} by {'hsn0.561' if own else ''}"
    assert installed.get("proxy") == other and sorted(ways.read_text().splitlines()) == [
        f"sampler={by}", f"steward={by}"]


@pytest.mark.parametrize("case", ["one_node", "no_steward", "may_not_carry"])
def test_no_sampler_where_the_job_has_one_node_no_steward_or_may_not_carry_a_node_process(on, case):
    spec = _spec(on.app, nodes=1) if case == "one_node" else _spec(on.app)
    steward = None if case == "no_steward" else BOX
    text = sched_jobs.job_script(on.app, job_id=JOB, envelope_id="env-0123456789ab", spec=spec, deadline=time.time(),
                                 steward=steward, steward_host=case != "may_not_carry")
    assert "--role sampler" not in text and "srun --overlap" not in text
    assert not sched_jobs.samples_every_node(spec, steward, case != "may_not_carry")


def test_a_gpu_job_s_samplers_share_its_gpus_and_an_array_task_s_carry_its_index():
    gpu = sched_jobs.sampler_lines(JOB, BOX, 3600, sched="slurm", nodes=2, gpus=4, proxy=None)
    [line] = [ln for ln in gpu if ln.strip().startswith("srun --overlap")]
    assert " --gres=gpu:4 " in line and "--whole-node" not in line
    assert '${__hpcb_task:+--task "$__hpcb_task"}' in line


def _fake(bin_: Path, name: str, record: Path, version: str = "slurm 23.11.4") -> None:
    """A fake command: a wrapper script in tmp that records its arguments, one per line (never a link to anything);
    `--version` answers `version`, as srun's does."""
    bin_.mkdir(parents=True, exist_ok=True)
    (bin_ / name).write_text(f'#!/bin/sh\nif [ "$1" = --version ]; then echo "{version}"; exit 0; fi\n'
                             f'printf "%s\\n" "{name}" "$@" > "{record}"\n')
    (bin_ / name).chmod(0o755)


def _launch(tmp: Path, sched: str, path: list[Path], *, task: str = "", nodefile: str = "c1\nc1\nc2\nc3\n",
            telemetry: bool = True, before: str = "", role: bool = True, installed: bool = True,
            arch: str = node_home.ARCH) -> str:
    """The sampler lines run under bash as job.sh runs them (the steward's variables set — `__hpcb_sw` only where
    `installed` —; counterpart.json naming a period unless `telemetry` is False; counterpart.py the shipped file, or
    an older one with no sampler role where `role` is False; a venv for machines of `arch`), with only `path` on PATH
    beside the system's; returns what the launcher was called with (or samplers.log, where none was). `before`: shell
    run first."""
    d = tmp / "job"
    d.mkdir(exist_ok=True)
    (tmp / "nh").mkdir(exist_ok=True)
    shipped = Path(counterpart.__file__).read_text()
    (tmp / "nh" / "counterpart.py").write_text(shipped if role else shipped.replace(sched_jobs.SAMPLER_ROLE_MARK, ""))
    (tmp / "nh" / "counterpart.json").write_text(json.dumps({"exchange": "https://exchange.example.invalid",
                                                             **({"telemetry_s": 60} if telemetry else {})},
                                                            sort_keys=True))
    node_home.program(tmp / "nh" / arch / "venv" / "bin" / "python", "#!/bin/sh\nexit 0\n")
    (tmp / "nodefile").write_text(nodefile)
    lines = sched_jobs.sampler_lines(JOB, BOX, 3600, sched=sched, nodes=3, proxy=PROXY)
    script = "\n".join([f'__hpcb_sw={"1" if installed else ""}; __hpcb_nh="{tmp}/nh"; __hpcb_dir="{d}"; '
                        '__hpcb_t0=1700000000.5',
                        f'__hpcb_task="{task}"; __hpcb_s="${{__hpcb_task:+.$__hpcb_task}}"',
                        f'PBS_NODEFILE="{tmp}/nodefile"', before, *lines, "jobs > \"$__hpcb_dir/jobs.left\"",
                        "sleep 0.5"]) + "\n"
    env = {"PATH": os.pathsep.join([*map(str, path), "/usr/bin", "/bin"]), "HOME": str(tmp)}
    p = subprocess.run([BASH, "-c", script], env=env, capture_output=True, text=True, timeout=30)
    assert p.returncode == 0 and p.stderr == "", p.stderr      # nothing of the launch in the job's own stderr
    rec = tmp / "called"
    log = d / f"samplers{'.' + task if task else ''}.log"
    return rec.read_text() if rec.exists() else (log.read_text() if log.exists() else "")


def _cmd(tmp: Path, task: str = "") -> list[str]:
    return ["/usr/bin/env", f"HPCB_COUNTERPART_PROXY={PROXY}", "HPCB_COUNTERPART_IFACE=",
            f"{tmp}/nh/node-python", f"{tmp}/nh/counterpart.py", "--role", "sampler", "--mailbox", BOX,
            "--record", JOB, "--dir", f"{tmp}/job", "--lead", os.uname().nodename, "--walltime-s", "3600", "--t0",
            "1700000000.5", *(["--task", task] if task else [])]


def test_slurm_s_launch_is_one_overlapping_step_one_task_a_node(tmp_path):
    _fake(tmp_path / "bin", "srun", tmp_path / "called")
    got = _launch(tmp_path, "slurm", [tmp_path / "bin"], task="3").split("\n")[:-1]
    assert got == ["srun", "--overlap", "--nodes=3", "--ntasks=3", "--ntasks-per-node=1", "--cpus-per-task=1",
                   "--kill-on-bad-exit=0", "--input=none", "--output=/dev/null", "--job-name=hpcb-samplers",
                   *_cmd(tmp_path, "3")]


def test_pbs_launches_with_cray_pals_mpiexec_one_rank_on_each_of_its_hosts(tmp_path):
    pals = tmp_path / "opt" / "cray" / "pals" / "1.4" / "bin"
    _fake(pals, "mpiexec", tmp_path / "called")
    _fake(tmp_path / "pbs", "pbsdsh", tmp_path / "wrong")
    got = _launch(tmp_path, "pbs", [pals, tmp_path / "pbs"]).split("\n")[:-1]
    assert got == ["mpiexec", "-n", "3", "--ppn", "1", *_cmd(tmp_path)]   # its 3 hosts (c1 had two chunks)
    assert not (tmp_path / "wrong").exists()


def test_pals_is_known_by_its_palstat_beside_mpiexec_too(tmp_path):
    other = tmp_path / "opt" / "launcher" / "bin"
    _fake(other, "mpiexec", tmp_path / "called")
    _fake(other, "palstat", tmp_path / "palstat-ran")
    got = _launch(tmp_path, "pbs", [other]).split("\n")[:-1]
    assert got[:5] == ["mpiexec", "-n", "3", "--ppn", "1"]


def test_pbs_without_pals_launches_with_pbsdsh_never_openpbs_s_own_mpiexec(tmp_path):
    pbs = tmp_path / "opt" / "pbs" / "bin"   # OpenPBS ships an `mpiexec` wrapper of its own: not PALS's
    _fake(pbs, "mpiexec", tmp_path / "wrong")
    _fake(pbs, "pbsdsh", tmp_path / "called")
    got = _launch(tmp_path, "pbs", [pbs]).split("\n")[:-1]
    assert got == ["pbsdsh", "--", *_cmd(tmp_path)]                      # every vnode; the node's one sampler idles
    assert not (tmp_path / "wrong").exists()


def test_a_pbs_node_with_no_launcher_starts_none_and_says_so(tmp_path):
    said = _launch(tmp_path, "pbs", [])
    assert "no launcher" in said and "no sampler on its other nodes" in said


@pytest.mark.parametrize(("version", "launches"), [("slurm 22.05.0", True), ("slurm-wlm 23.11.4", True),
                                                   ("slurm 24.11.1", True), ("slurm 21.08.8", False),
                                                   ("slurm 20.11.9", False), ("no version here", False)])
def test_slurm_older_than_22_05_starts_no_sampler_and_says_why(tmp_path, version, launches):
    """Before Slurm 22.05 `--overlap` overlapped only steps that asked for it too: a sampler step there could hold a
    user's `srun` over every core until the walltime. So the launch asks `srun --version` first (review round 1, P1)."""
    _fake(tmp_path / "bin", "srun", tmp_path / "called", version)
    said = _launch(tmp_path, "slurm", [tmp_path / "bin"])
    if launches:
        assert said.startswith("srun\n--overlap\n"), said
    else:
        assert not (tmp_path / "called").exists()
        assert "older than 22.05" in said and "no sampler on its other nodes" in said, said
        assert not (tmp_path / "job" / "samplers.pid").exists()


@pytest.mark.parametrize("sched", ["slurm", "pbs"])
@pytest.mark.parametrize(("case", "why"), [
    ("older_program", "the node program installed here is an older one, with no sampler role"),
    ("not_installed", "the node program is not installed here"),
    ("other_machine", f"the facility home has no node program venv that runs on {node_home.ARCH}")])
def test_job_sh_starts_no_sampler_where_none_can_run_and_says_why(tmp_path, sched, case, why):
    """No launcher, no step, no process where the facility home's counterpart.py is an older one without the sampler
    role — whose refusal would land in the user's .e under pbsdsh (review round 2, N1) —, where the node program is
    not installed, or where the home's venvs are all another architecture's (every node's launch would refuse, into
    that same .e); and samplers.log says which, as the page's words for the nodes not sampled promise (round 2)."""
    _fake(tmp_path / "bin", "srun", tmp_path / "called")
    _fake(tmp_path / "bin", "pbsdsh", tmp_path / "called")
    said = _launch(tmp_path, sched, [tmp_path / "bin"], role=case != "older_program", installed=case != "not_installed",
                   arch=node_home.OTHER if case == "other_machine" else node_home.ARCH)
    assert said == f"no sampler on its other nodes: {why}\n", said
    assert not (tmp_path / "called").exists() and not (tmp_path / "job" / "samplers.pid").exists()
    assert "samplers.log beside job.sh says why" in telemetry.SAMPLERS_SILENT


@pytest.mark.parametrize("sched", ["slurm", "pbs"])
def test_with_telemetry_off_a_program_starts_on_each_of_its_nodes_all_the_same(tmp_path, sched):
    """What a job serves on its other nodes is said whether or not hpc-bridge samples them (`HPC_BRIDGE_TELEMETRY=0`
    turns off the numbers, not the services): the same launch, to the word."""
    _fake(tmp_path / "bin", {"slurm": "srun", "pbs": "pbsdsh"}[sched], tmp_path / "called")
    off = _launch(tmp_path, sched, [tmp_path / "bin"], telemetry=False)
    assert off.endswith("\n".join(_cmd(tmp_path)) + "\n"), off
    assert off == _launch(tmp_path, sched, [tmp_path / "bin"])


def test_the_shipped_node_program_carries_the_mark_job_sh_greps_for():
    """job.sh launches a sampler only where the installed counterpart.py has the role, by SAMPLER_ROLE_MARK: the
    shipped file must carry it, once, in its ROLES (a rename would silently start none)."""
    from hpc_bridge import counterpart

    text = Path(counterpart.__file__).read_text()
    assert text.count(sched_jobs.SAMPLER_ROLE_MARK) == 1
    assert "sampler" in counterpart.ROLES and counterpart.ROLES["sampler"] is counterpart.run_sampler


@pytest.mark.parametrize("sched", ["slurm", "pbs"])
def test_the_launcher_s_pid_goes_beside_job_sh_disowned_and_an_earlier_run_s_files_go_first(tmp_path, sched):
    """Its pid beside job.sh (`samplers.pid`: a checkpoint never signals it, review round 1, C1), the launcher out of
    the job table (`disown`: no job-status line in the user's stderr, whatever ends it), and an earlier run's exit code
    and pid removed before the launch (any exit code a sampler finds is this run's, C3)."""
    _fake(tmp_path / "bin", "srun", tmp_path / "called")
    _fake(tmp_path / "bin", "pbsdsh", tmp_path / "called")
    old = 'echo 137 > "$__hpcb_dir/exit_code.4"; echo 99999 > "$__hpcb_dir/samplers.4.pid"'
    assert _launch(tmp_path, sched, [tmp_path / "bin"], task="4", before=old)
    d = tmp_path / "job"
    assert not (d / "exit_code.4").exists()
    assert (d / "samplers.4.pid").read_text().strip().isdigit() and (d / "samplers.4.pid").read_text() != "99999\n"
    assert (d / "jobs.left").read_text() == ""                   # disowned: not in the job script's job table


def test_a_checkpoint_never_signals_hpc_bridge_s_own_sampler_launcher(tmp_path):
    """Review round 1, C1 (its probe, as `ps` showed job.sh's tree on the fake Slurm): the job script, its keeper (the
    steward's `exclude`), the payload's subshell and its command, and the launcher with a child of its own — the
    checkpoint reaches the payload only. The steward reads the launcher's pid beside job.sh (`Steward.launcher`)."""
    import signal

    from hpc_bridge.counterpart import Steward, payload_targets

    script, keeper, payload_sh, payload, srun, srun_child = 1776, 1779, 1781, 1782, 1780, 1790
    tree = {script: [keeper, srun, payload_sh], payload_sh: [payload], srun: [srun_child]}
    (tmp_path / "samplers.2.pid").write_text(f"{srun}\n")
    st = Steward(mailbox=BOX, record=JOB, dir=str(tmp_path), walltime_s=600, payload=True,
                 env={"SLURM_JOB_ID": "4242", "SLURM_ARRAY_JOB_ID": "4240", "SLURM_ARRAY_TASK_ID": "2"})
    assert st.launcher() == (srun,)
    got = payload_targets(script, int(signal.SIGUSR1), keeper, tree, handles=lambda _pid, _sig: False,
                          skip=st.launcher())
    assert set(got) == {payload}, got
    assert set(payload_targets(script, int(signal.SIGUSR1), keeper, tree, handles=lambda _p, _s: False)) == {
        payload, srun_child}                                        # (what it reached before: the launcher's child)
    (tmp_path / "samplers.2.pid").unlink()
    assert st.launcher() == ()                                      # a job with no samplers: nothing more skipped


# ---- 2. the ledger says so ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("nodes", [2, 1])
async def test_a_submitted_multi_node_job_records_its_samplers_and_its_script_parses(on, nodes):
    from hpc_bridge import ledger_session

    out = await _submit(on.app, nodes=nodes, command="srun hostname")
    text = _script(on, out.job.job_id)
    assert ledger_session.ledger_of(on.app).job(out.job.job_id)["node_samplers"] == (nodes > 1)
    assert ("--role sampler" in text) == (nodes > 1) and TOKEN not in text
    p = subprocess.run([BASH, "-n"], input=text, capture_output=True, text=True)
    assert p.returncode == 0, p.stderr


async def test_a_multi_node_slice_too_small_to_carry_a_node_process_starts_no_sampler(on):
    out = await _submit(on.app, partition="shared", nodes=2, cores=1, memory_gb=0.5)
    from hpc_bridge import ledger_session

    assert ledger_session.ledger_of(on.app).job(out.job.job_id)["node_samplers"] == 0
    assert "--role sampler" not in _script(on, out.job.job_id)


# ---- 3. the page counts each node sampler as its run's node --------------------------------------------------------

def _sample(agent: str, seq: int, t: float, host: str, lead: str | None = None, **body) -> dict:
    ev = {"v": 1, "kind": "sample", "agent": agent, "seq": seq, "t": t, "host": host, "period_s": 60.0,
          "ncpu": 64, "mem_total_mb": 515_000.0, "unknown": [], **body}
    if lead is not None:
        ev["lead"] = lead
    return telemetry.clean_sample(ev)


def _job(led: Ledger, ref: str, now: float, *, nodes: int, samplers: bool = True, array: int = 1,
         throttle: int | None = None) -> None:
    led.reserve_job("env-aaaaaaaaaaa1", ref, session="s1", worst_case=float(nodes * array), nodes=nodes, rate=float(
                    nodes), state="running", native_id="4242", partition="main", walltime_s=HOUR, whole_node=1,
                    no_requeue=1, tasks=array, throttle=throttle, now=now - 50 * 60)
    led.update_job(ref, sched_state="RUNNING", meter_source="sacct", metered_at=now - 60, live_seen_at=now - 60,
                   node_samplers=1 if samplers else 0)
    led.add_steward_box("job", ref, mailbox=str(uuid.uuid4()), why_none=None,
                        exchange="https://exchange.example.invalid/v1", now=now - 50 * 60)


def _steward(led: Ledger, ref: str, now: float, host: str, native: str, *, started: float, task: str | None = None,
             minutes: int = 20, gpu_util: float = 80.0) -> str:
    agent = str(uuid.uuid4())
    led.hear("job", ref, {"v": 1, "kind": "started", "agent": agent, "seq": 1, "t": started, "host": host,
                          "job": native, "task": task, "scheduler": "slurm"}, started + 1)
    gpus = [{"util": gpu_util, "mem": 1000.0, "total": 40960.0}]
    led.add_samples("job", ref, [(_sample(agent, 2 + i, now - (minutes - i) * 60, host, gpus=gpus),
                                  now - (minutes - i) * 60 + 1) for i in range(minutes)])
    return agent


def _sampler(led: Ledger, ref: str, now: float, host: str, lead: str, *, minutes: int = 20, gpu_util: float = 80.0,
             until: float = 0.0) -> str:
    agent = str(uuid.uuid4())
    gpus = [{"util": gpu_util, "mem": 1000.0, "total": 40960.0}]
    led.add_samples("job", ref, [(_sample(agent, 1 + i, now - until - (minutes - i) * 60, host, lead, gpus=gpus),
                                  now - until - (minutes - i) * 60 + 1) for i in range(minutes)])
    return agent


@pytest.fixture
def led(tmp_path):
    led = Ledger.open(tmp_path / "state")
    led.add_envelope("env-aaaaaaaaaaa1", facility="fakeslurm", account=None, unit="node-hours", cap=1e4,
                     deadline=time.time() + 30 * 86400.0, approved_by="s1", owner=Owner.here(),
                     now=time.time() - 86400.0)
    try:
        yield led
    finally:
        led.close()


def test_clean_sample_keeps_the_steward_a_node_sampler_names_and_nothing_that_is_not_one():
    a = str(uuid.uuid4())
    assert _sample(a, 1, 1.0, "c2", lead=a.upper())["lead"] == a           # (its canonical form)
    assert "lead" not in _sample(a, 1, 1.0, "c2", lead="c1; rm -rf ~")
    assert "lead" not in _sample(a, 1, 1.0, "c2")


def test_a_three_node_job_s_steward_and_two_samplers_are_three_of_three_each_its_own_row(led):
    now = time.time()
    _job(led, "job-aaaaaaaaaaa1", now, nodes=3)
    lead = _steward(led, "job-aaaaaaaaaaa1", now, "c1", "4242", started=now - 25 * 60)
    _sampler(led, "job-aaaaaaaaaaa1", now, "c2", lead)
    _sampler(led, "job-aaaaaaaaaaa1", now, "c3", lead, gpu_util=0.0)       # its GPU idle: only its row says so
    led.read_result("job", "job-aaaaaaaaaaa1", ok=True, now=now - 5)
    hs = [h for h in telemetry.view(led, now) if h.ref == "job-aaaaaaaaaaa1"]
    assert sorted(h.host for h in hs) == ["c1", "c2", "c3"] and all(h.current and h.live for h in hs)
    assert all(h.native == "4242" for h in hs)                             # each its run's task
    by = {h.host: h for h in hs}
    assert by["c2"].steward == "its node sampler, beside its steward on c1"
    assert "gpu_idle_billed" in [f.key for f in by["c3"].flags]
    assert "gpu_idle_billed" not in [f.key for f in by["c2"].flags] + [f.key for f in by["c1"].flags]
    [hd] = [x for x in telemetry.timeline(led, now)["holders"] if x["ref"] == "job-aaaaaaaaaaa1"]
    assert (hd["nodesHeld"], hd["heard"], hd["notSampled"]) == (3, 3, 0) and len(hd["nodes"]) == 3
    assert hd["rate"] == pytest.approx(3.0)                                # one task: its rate, not a node's each


def test_nodes_whose_samplers_have_not_sampled_yet_say_so(led):
    now = time.time()
    _job(led, "job-aaaaaaaaaaa1", now, nodes=4)
    _steward(led, "job-aaaaaaaaaaa1", now, "c1", "4242", started=now - 25 * 60)
    _job(led, "job-bbbbbbbbbbb2", now, nodes=4, samplers=False)            # (one whose script starts none)
    _steward(led, "job-bbbbbbbbbbb2", now, "c5", "4243", started=now - 25 * 60)
    holders = {x["ref"]: x for x in telemetry.timeline(led, now)["holders"]}
    a, b = holders["job-aaaaaaaaaaa1"], holders["job-bbbbbbbbbbb2"]
    assert (a["heard"], a["notSampled"], a["notSampledWhy"]) == (1, 3, telemetry.SAMPLERS_SILENT)
    assert telemetry.SAMPLERS_SILENT.startswith("no sample from their node samplers (none yet, or none can run there")
    assert b["notSampledWhy"] == "its steward samples only the node its job script runs on"


def test_an_earlier_run_s_samplers_are_not_counted_in_the_current_run(led):
    """A requeued run (the same scheduler job, a new steward): the earlier run's node samplers name the earlier
    steward, so they are not current — never counted in "k of N" now."""
    now = time.time()
    _job(led, "job-aaaaaaaaaaa1", now, nodes=2)
    old = _steward(led, "job-aaaaaaaaaaa1", now, "c1", "4242", started=now - 50 * 60, minutes=5)
    _sampler(led, "job-aaaaaaaaaaa1", now, "c2", old, minutes=5, until=25 * 60)
    new = _steward(led, "job-aaaaaaaaaaa1", now, "c3", "4242", started=now - 20 * 60, minutes=15)
    _sampler(led, "job-aaaaaaaaaaa1", now, "c4", new, minutes=15)
    hs = {h.host: h for h in telemetry.view(led, now) if h.ref == "job-aaaaaaaaaaa1"}
    assert (hs["c3"].current, hs["c4"].current) == (True, True)
    assert (hs["c1"].current, hs["c2"].current) == (False, False)
    assert hs["c2"].steward.startswith("an earlier run's; its node sampler")
    [hd] = [x for x in telemetry.timeline(led, now)["holders"] if x["ref"] == "job-aaaaaaaaaaa1"]
    assert (hd["heard"], hd["notSampled"]) == (2, 0)


def test_an_array_s_samplers_belong_to_their_task_and_the_rate_counts_tasks_not_nodes(led):
    """An array of 4 two-node tasks, at most 1 at once by its throttle, yet two tasks heard sampling (the rate's floor:
    tasks heard sampling now): each task's sampler is its steward's task, so the floor is 2 tasks — never 4 agents."""
    now = time.time()
    _job(led, "job-aaaaaaaaaaa1", now, nodes=2, array=4, throttle=1)
    for i, (a, b) in enumerate((("c1", "c2"), ("c3", "c4"))):
        lead = _steward(led, "job-aaaaaaaaaaa1", now, a, "4242", task=str(i), started=now - 25 * 60)
        _sampler(led, "job-aaaaaaaaaaa1", now, b, lead)
    hs = [h for h in telemetry.view(led, now) if h.ref == "job-aaaaaaaaaaa1"]
    assert sorted(h.native for h in hs) == ["4242_0", "4242_0", "4242_1", "4242_1"]
    [hd] = [x for x in telemetry.timeline(led, now)["holders"] if x["ref"] == "job-aaaaaaaaaaa1"]
    assert hd["heard"] == 4
    assert hd["rate"] == pytest.approx(2.0 * 2)        # 2 tasks sampling, 2.0 an hour each: never 4 agents' worth


# ---- 4. the shipped sampler against a real exchange ----------------------------------------------------------------

FAST = {"TELEMETRY_MIN_S = 30.0": "TELEMETRY_MIN_S = 0.2", "\nSAMPLER_LOOK_S = 5.0 ": "\nSAMPLER_LOOK_S = 0.2 "}
LEAD = str(uuid.uuid4())


def _start(tmp_path: Path, home: Path, job: Path, box: str, *, lead_host: str = "c1-made-up",
           env: dict | None = None) -> subprocess.Popen[bytes]:
    """The sampler, started as the launcher starts it on another node of the job (the shipped file, its venv's
    Python: here this one)."""
    argv = [sys.executable, "-I", str(home / ".hpc-bridge" / "counterpart" / "counterpart.py"), "--role", "sampler",
            "--mailbox", box, "--record", JOB, "--dir", str(job), "--lead", lead_host, "--walltime-s", "600",
            "--t0", f"{time.time():.3f}", "--whole-node"]
    return subprocess.Popen(argv, env={"HOME": str(home), "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                                       "SLURM_JOB_ID": "4242", **(env or {})},
                            stdin=subprocess.DEVNULL, stdout=(tmp_path / "launcher.log").open("w"),
                            stderr=subprocess.STDOUT, cwd=str(job))


def _speak(job: Path, seq: int) -> None:
    """The steward's state beside job.sh, as the node's steward process rewrites it at each event."""
    (job / "steward.state.new").write_text(json.dumps({"agent": LEAD, "seq": seq, "started": True}) + "\n")
    os.replace(job / "steward.state.new", job / "steward.state")


def _log(job: Path) -> str:
    p = job / f"sampler.{os.uname().nodename}.log"
    return p.read_text() if p.exists() else ""


@pytest.mark.slow
async def test_the_shipped_sampler_samples_beside_its_steward_and_ends_with_its_job(tmp_path):
    ex = TapExchange()
    url = await ex.start()
    from hpc_bridge.exchange import AcademyExchange

    maker, reader = AcademyExchange(url, None), AcademyExchange(url, None)
    home, job = _home(tmp_path, url, FAST, cfg={"telemetry_s": 0.4})
    proc, stop = None, asyncio.Event()

    async def steward() -> None:   # the job's steward, alive: its state rewritten at each of its events
        n = 1
        while not stop.is_set():
            _speak(job, n)
            n += 1
            await asyncio.sleep(0.3)

    beat = asyncio.ensure_future(steward())
    try:
        box = await maker.new_mailbox("job")
        proc = _start(tmp_path, home, job, box)
        got: list[dict] = []
        await _gather(ex, reader, box, got, lambda g: sum(e.get("kind") == "sample" for e in g) >= 3, s=60,
                      what="no three samples")
        assert proc.poll() is None
        (job / "exit_code").write_text("0\n")                               # its command exited
        await _until(lambda: proc.poll() is not None, s=20, what="it outlived its job's exit")
        assert proc.returncode == 0
        samples = [e for e in got if e.get("kind") == "sample"]
        assert all(e["lead"] == LEAD and e["host"] == os.uname().nodename and e["record"] == JOB for e in samples)
        seqs = [e["seq"] for e in samples]
        assert seqs == sorted(set(seqs))                                    # one seq each, never resent
        kept = [telemetry.clean_sample(e) for e in samples]
        assert all(k is not None and k["lead"] == LEAD for k in kept)
        # what hpc-bridge's own reader makes of them: the steward's node and this one, 2 of 2 reporting
        led = Ledger.open(tmp_path / "state")
        try:
            now = time.time()
            led.add_envelope("env-aaaaaaaaaaa1", facility="fakeslurm", account=None, unit="node-hours", cap=1e4,
                             deadline=now + 86400.0, approved_by="s1", owner=Owner.here(), now=now - 3600)
            _job(led, JOB, now, nodes=2)
            led.hear("job", JOB, {"v": 1, "kind": "started", "agent": LEAD, "seq": 1, "t": now - 60, "host": "c1",
                                  "job": "4242", "task": None, "scheduler": "slurm"}, now - 59)
            led.add_samples("job", JOB, [(k, now) for k in kept])
            led.read_result("job", JOB, ok=True, now=now)
            [hd] = [x for x in telemetry.timeline(led, now)["holders"] if x["ref"] == JOB]
            assert (hd["nodesHeld"], hd["heard"], hd["notSampled"]) == (2, 2, 0)
            assert sorted(n["host"] for n in hd["nodes"]) == sorted(["c1", os.uname().nodename])
            assert all(n["current"] for n in hd["nodes"])
        finally:
            led.close()
        log = _log(job)
        assert "beside its job's steward" in log and "its command exited" in log, log[-3000:]
        assert "Traceback" not in log and "ERROR" not in log, log[-3000:]
        assert (tmp_path / "launcher.log").read_text() == ""               # nothing on its own stdout or stderr
    finally:
        stop.set()
        await asyncio.gather(beat, return_exceptions=True)
        await _close(proc, (maker, reader), ex)


@pytest.mark.slow
async def test_the_shipped_sampler_ends_once_its_steward_has_been_silent(tmp_path):
    ex = TapExchange()
    url = await ex.start()
    from hpc_bridge.exchange import AcademyExchange

    maker, reader = AcademyExchange(url, None), AcademyExchange(url, None)
    home, job = _home(tmp_path, url, {**FAST, "\nLEAD_SILENT_S = 300.0 ": "\nLEAD_SILENT_S = 4.0 "},
                      cfg={"telemetry_s": 0.4})
    proc = None
    try:
        box = await maker.new_mailbox("job")
        _speak(job, 1)                                                      # its steward spoke once, then nothing
        proc = _start(tmp_path, home, job, box)
        t0 = time.monotonic()
        await _until(lambda: proc.poll() is not None, s=40, what="it outlived its silent steward")
        assert proc.returncode == 0 and time.monotonic() - t0 >= 3.5
        assert "its steward has said nothing for 4 s" in _log(job), _log(job)[-3000:]
    finally:
        await _close(proc, (maker, reader), ex)


async def test_the_shipped_sampler_sends_nothing_before_its_steward_speaks(tmp_path):
    ex = TapExchange()
    url = await ex.start()
    from hpc_bridge.exchange import AcademyExchange

    maker, reader = AcademyExchange(url, None), AcademyExchange(url, None)
    home, job = _home(tmp_path, url, FAST, cfg={"telemetry_s": 0.4})
    proc = None
    try:
        box = await maker.new_mailbox("job")
        proc = _start(tmp_path, home, job, box)
        await asyncio.sleep(1.5)
        assert proc.poll() is None                                          # waiting for its steward
        (job / "exit_code").write_text("0\n")
        await _until(lambda: proc.poll() is not None, s=20, what="it did not end")
        assert proc.returncode == 0
        assert await _events(ex, reader, box) == []
        assert "before it could sample" in _log(job), _log(job)
    finally:
        await _close(proc, (maker, reader), ex)


@pytest.mark.slow
async def test_with_telemetry_off_the_shipped_sampler_connects_only_to_say_a_service_and_ends_with_its_job(tmp_path):
    """No period in counterpart.json: it waits without loading Academy or connecting, though its steward has spoken.
    Its job names a service on its node: it says that one, beside its steward and never a sample. The service goes:
    an empty list. Its job's command exits: nothing after, whatever the file then says."""
    ex = TapExchange()
    url = await ex.start()
    from hpc_bridge.exchange import AcademyExchange

    maker, reader = AcademyExchange(url, None), AcademyExchange(url, None)
    home, job = _home(tmp_path, url, FAST)
    proc, stop = None, asyncio.Event()
    (job / "services").mkdir()
    named = job / "services" / f"{os.uname().nodename}.json"

    async def steward() -> None:
        n = 1
        while not stop.is_set():
            _speak(job, n)
            n += 1
            await asyncio.sleep(0.3)

    def name(what: str) -> None:
        (job / "services" / "next").write_text(what)
        os.replace(job / "services" / "next", named)

    beat = asyncio.ensure_future(steward())
    try:
        box = await maker.new_mailbox("job")
        proc = _start(tmp_path, home, job, box)
        await _until(lambda: "telemetry is off" in _log(job), s=30, what="it never said why it waits")
        await asyncio.sleep(1.0)
        assert proc.poll() is None and "agent" not in _log(job) and await _events(ex, reader, box) == []
        name(json.dumps([{"name": "store", "port": 6379, "meta": {"keys": 3}}]))
        got: list[dict] = []
        await _gather(ex, reader, box, got, lambda g: any(e["kind"] == "services" for e in g), s=60,
                      what="its service never came")
        said = got[0]
        assert [e["kind"] for e in got] == ["services"] and (said["lead"], said["record"]) == (LEAD, JOB), got
        assert said["host"] == os.uname().nodename and said["fabric_host"] and "unread" not in said
        assert [(s["name"], s["port"], s["protocol"], s["meta"]) for s in said["services"]] == [
            ("store", 6379, "tcp", {"keys": 3})]
        name("[]")
        await _gather(ex, reader, box, got, lambda g: len(g) > 1, what="its end never came")
        assert [(e["kind"], e["services"]) for e in got[1:]] == [("services", [])] and got[1]["seq"] > got[0]["seq"]
        (job / "exit_code").write_text("0\n")
        # (once it has seen that: a look at the file that was under way at the exit may still say what it finds)
        await _until(lambda: "its job is ending" in _log(job), s=20, what="it never saw its job's exit")
        name(json.dumps([{"name": "late", "port": 6380}]))
        await _until(lambda: proc.poll() is not None, s=20, what="it outlived its job's exit")
        assert proc.returncode == 0 and await _events(ex, reader, box) == []
        assert "Traceback" not in _log(job) and (tmp_path / "launcher.log").read_text() == "", _log(job)[-3000:]
    finally:
        stop.set()
        await asyncio.gather(beat, return_exceptions=True)
        await _close(proc, (maker, reader), ex)


@pytest.mark.slow
async def test_a_refused_sampler_goes_on_as_the_same_agent_once_a_newer_credential_is_there(tmp_path):
    """As a steward's and a swarm's node's agent does. It stopped for good, so its node's services stayed as they were
    last said until its job ended. While it waits for the newer one its job's end still ends it.

    A look at the services file that the refusal cuts counts as a read that hung, and the file is then left alone for
    DROP_IN_BACKOFF_S: longer than this test waits, so it failed now and then (1 in 60). Shorter here."""
    from hpc_bridge.exchange import AcademyExchange

    ex = TapExchange(allowed={"reader", "tok-A"})
    url = await ex.start()
    maker, reader = AcademyExchange(url, "reader"), AcademyExchange(url, "reader")
    home, job = _home(tmp_path, url, FAST | {"DROP_IN_BACKOFF_S = 120.0": "DROP_IN_BACKOFF_S = 0.5"})
    proc, stop = None, asyncio.Event()
    (job / "services").mkdir()
    named = job / "services" / f"{os.uname().nodename}.json"

    async def steward() -> None:
        n = 1
        while not stop.is_set():
            _speak(job, n)
            n += 1
            await asyncio.sleep(0.3)

    async def refuse(times: int) -> None:
        ex.allowed = {"reader"}
        ex.cut(got[0]["agent"])                                                  # its listen stream reopens: 403
        await _until(lambda: _log(job).count("the exchange refused its credential") == times, s=60,
                     what="it never saw its credential refused")

    named.write_text(json.dumps([{"name": "store", "port": 6379}]))
    beat = asyncio.ensure_future(steward())
    got: list[dict] = []
    try:
        box = await maker.new_mailbox("job")
        cred = _credential(home, "tok-A")
        proc = _start(tmp_path, home, job, box)
        await _gather(ex, reader, box, got, lambda g: len(g) > 0, s=60, what="its service never came")
        await refuse(1)
        named.unlink()                                                           # its service goes meanwhile
        await asyncio.sleep(2.5)
        assert proc.poll() is None and await _events(ex, reader, box) == []
        _credential(home, "tok-B")                                               # the next rotation's
        os.utime(cred, (time.time() + 1, time.time() + 1))
        ex.allowed = {"reader", "tok-B"}
        await _gather(ex, reader, box, got, lambda g: len(g) > 1, s=60, what="its service was never said to be gone")
        assert [[s["name"] for s in e["services"]] for e in got] == [["store"], []], got
        assert got[1]["agent"] == got[0]["agent"] and got[1]["seq"] > got[0]["seq"]
        await refuse(2)
        (job / "exit_code").write_text("0\n")
        await _until(lambda: proc.poll() is not None, s=20, what="it outlived its job's exit")
        assert proc.returncode == 0 and "its command exited" in _log(job)
        assert "stopped sampling" not in _log(job) and "idles" not in _log(job), _log(job)[-3000:]
    finally:
        stop.set()
        await asyncio.gather(beat, return_exceptions=True)
        await _close(proc, (maker, reader), ex)


# ---- 5. the job's own numbers ----------------------------------------------------------------------------------------

TOLD = ("HPCB_METRICS_DIR", "HPCB_METRICS_FILE", "HPCB_SERVICES_DIR", "HPCB_SERVICES_FILE", "HPCB_FABRIC_HOST")


def _run(on, *, task: str = "", steward: str | None = None, path: Path | None = None,
         **kw) -> tuple[subprocess.CompletedProcess, Path]:
    """A one-node job's script, run under bash as its scheduler would (its array task's index where `task`; `path`
    first on its PATH), and its directory; its session had set what hpc-bridge tells a job itself."""
    spec = _spec(on.app, nodes=1, array="0-9" if task else None, **kw)
    text = sched_jobs.job_script(on.app, job_id=JOB, envelope_id="env-0123456789ab", spec=spec, deadline=time.time(),
                                 steward=steward)
    d = Path(sched_jobs.job_dir(on.app, JOB))
    d.mkdir(parents=True, exist_ok=True)
    (d / "session.env").write_text("".join(f"export {k}=/elsewhere\n" for k in TOLD))
    index = "SLURM_ARRAY_TASK_ID" if on.app.facility.profile.scheduler == "slurm" else "PBS_ARRAY_INDEX"
    env = {"PATH": os.pathsep.join([*([str(path)] if path else []), os.environ["PATH"]]), "HOME": str(on.home),
           **({index: task} if task else {})}
    return subprocess.run([BASH], input=text, text=True, capture_output=True, timeout=60, env=env), d


@pytest.mark.parametrize("steward", [BOX, None], ids=["a steward", "no steward"])
@pytest.mark.parametrize("task", ["", "3"], ids=["a job", "a task"])
@pytest.mark.parametrize("sched", ["slurm", "pbs"])
def test_a_job_s_commands_write_their_numbers_where_their_node_s_samples_read_them(on, sched, task, steward):
    """The script says the path and the node program works it out for itself (from the job's directory, its own node's
    name and the task): the two must agree, on both schedulers, and with no steward's lines in the script."""
    on.app.facility.profile.scheduler = sched
    p, d = _run(on, task=task, steward=steward,
                command='echo "$HPCB_METRICS_DIR"; sh -c \'printf "{\\"loss\\": -0.5}" > "$HPCB_METRICS_FILE"\'')
    assert p.returncode == 0 and p.stdout.splitlines() == [str(d / "metrics")], (p.stdout, p.stderr)
    assert stat.S_IMODE((d / "metrics").stat().st_mode) == 0o700
    node = counterpart.JobNode(mailbox=BOX, record=JOB, dir=str(d), host=counterpart.node_name(), lead=None, task=task,
                               env={})
    assert counterpart.read_metrics(*node.metrics_at)["custom"] == {"loss": -0.5}, os.listdir(d / "metrics")


def test_a_directory_that_cannot_be_made_for_them_costs_the_job_nothing(on):
    d = Path(sched_jobs.job_dir(on.app, JOB))
    d.mkdir(parents=True)
    for name in ("metrics", "services"):
        (d / name).write_text("in the way")
    p, _ = _run(on, command="echo ran; exit 3")
    assert (p.returncode, p.stdout, p.stderr) == (3, "ran\n", "") and (d / "exit_code").read_text() == "3\n"


# ---- 6. what serves on its nodes: the file its commands name it in, and the address other nodes reach them by ---------

@pytest.mark.parametrize("steward", [BOX, None], ids=["a steward", "no steward"])
@pytest.mark.parametrize("task", ["", "3"], ids=["a job", "a task"])
@pytest.mark.parametrize("sched", ["slurm", "pbs"])
def test_a_job_s_commands_name_their_services_where_their_node_s_program_looks_for_them(on, sched, task, steward):
    """As its numbers: the script says the path, the node program works the same one out for itself."""
    on.app.facility.profile.scheduler = sched
    p, d = _run(on, task=task, steward=steward,
                command='echo "$HPCB_SERVICES_DIR"; echo "$HPCB_FABRIC_HOST"; sh -c \'echo "[]" > "$HPCB_SERVICES_FILE"\'')
    assert p.returncode == 0 and p.stdout.splitlines() == [str(d / "services"), os.uname().nodename], (p.stdout, p.stderr)
    assert stat.S_IMODE((d / "services").stat().st_mode) == 0o700
    where = {"mailbox": BOX, "record": JOB, "dir": str(d), "host": counterpart.node_name()}
    ident = {"SLURM_JOB_ID": "77", **({"SLURM_ARRAY_JOB_ID": "76", "SLURM_ARRAY_TASK_ID": task} if task else {})}
    st = counterpart.Steward(**where, walltime_s=60, env=ident, payload=True)
    node = counterpart.JobNode(**where, lead=None, task=task, env={})
    assert node.services_at == st.services_at == (str(d / "services"), os.listdir(d / "services")[0])
    assert Path(*node.services_at).read_text() == "[]\n"


@pytest.mark.parametrize("task,left", [("", ["next"]), ("3", ["c1.13.json", "c1.json", "next"])])
def test_what_an_earlier_run_of_a_job_said_it_runs_goes_before_its_command_starts(on, task, left):
    """A requeued job runs in the same directory: the services its first run named are gone with it, on every node it
    had. An array's task takes only its own, whatever the others still run."""
    d = Path(sched_jobs.job_dir(on.app, JOB)) / "services"
    d.mkdir(parents=True)
    for name in ("c1.json", "c1.3.json", "c2.3.json", "c1.13.json", "next"):
        (d / name).write_text("[]")
    p, _ = _run(on, task=task, command='ls "$HPCB_SERVICES_DIR"')
    assert (p.returncode, p.stdout.split(), p.stderr) == (0, left, "")


def _node_program(on, says: str, *, timeout: bool = True, tmp: Path) -> Path:
    """The node program installed in the job's home as `says` (shell), noting how it was asked, and a directory with a
    `timeout` that notes its bound and runs its command (or fails as a missing one does). A wrapper in tmp each."""
    nh = on.home / node_install.COUNTERPART_DIR
    node_home.program(nh / node_install.NODE_PYTHON, f'#!/bin/sh\necho "$HPCB_COUNTERPART_IFACE $*" >> "{tmp}/asked"\n{says}\n')
    node_home.program(tmp / "bin" / "timeout", f'#!/bin/sh\necho "$1 $2 $3" >> "{tmp}/bound"; shift 3\nexec "$@"\n'
                      if timeout else "#!/bin/sh\nexit 127\n")
    return tmp / "bin"


@pytest.mark.parametrize("named,word", [("hsn0", "hsn0"), (None, ""), ("${HPCB_IF:-hsn0}", "")])
def test_a_job_s_commands_are_told_the_address_other_nodes_reach_its_node_by(on, tmp_path, named, word):
    """The node program's answer, asked once, before the session's environment, with the interface the facility's entry
    names (a plain name, or none), and never waited for longer than its bound."""
    on.app.facility.profile.interface = named
    p, _ = _run(on, steward=BOX, command='echo "$HPCB_FABRIC_HOST"; env | grep -c HPCB_COUNTERPART_',
                path=_node_program(on, "echo 10.4.0.9", tmp=tmp_path))
    assert p.stdout == "10.4.0.9\n0\n" and p.stderr == "", (p.stdout, p.stderr)
    nh = on.home / node_install.COUNTERPART_DIR
    assert (tmp_path / "asked").read_text() == f"{word} -I -S {nh}/counterpart.py --fabric-host\n"
    assert (tmp_path / "bound").read_text() == f"-k 1 {sched_jobs.FABRIC_ASK_S}\n"


def test_a_job_with_no_steward_never_starts_the_node_program(on, tmp_path):
    """Nothing reads its services file then, so no Python is started for an address: it is the node's name."""
    p, _ = _run(on, steward=None, command='echo "$HPCB_FABRIC_HOST"', path=_node_program(on, "echo 10.4.0.9", tmp=tmp_path))
    assert (p.returncode, p.stdout, p.stderr) == (0, f"{os.uname().nodename}\n", ""), p
    assert not (tmp_path / "asked").exists() and not (tmp_path / "bound").exists()


@pytest.mark.parametrize("says,there", [
    ("exit 2", True), ("echo 10.4.0.9; exit 124", True), ("exit 0", True), ("echo '10.4.0.9; rm x'", True),
    ("echo 10.4.0.9; echo 10.4.0.10", True), ("echo 'Traceback' >&2; exit 1", True), ("echo 10.4.0.9", False)],
    ids=["an older one", "out of time", "nothing", "not an address", "two", "a fault", "no timeout here"])
def test_an_address_the_node_program_cannot_tell_costs_the_job_only_that(on, tmp_path, says, there):
    """The node's own name then, which is what a command would have used without it."""
    p, d = _run(on, steward=BOX, command='echo "$HPCB_FABRIC_HOST"; exit 3',
                path=_node_program(on, says, timeout=there, tmp=tmp_path))
    assert (p.returncode, p.stdout, p.stderr) == (3, f"{os.uname().nodename}\n", ""), p
    assert (d / "exit_code").read_text() == "3\n"


def test_the_shipped_node_program_answers_its_job_script(on, tmp_path):
    path = _node_program(on, f'exec "{sys.executable}" "$@"', tmp=tmp_path)
    (on.home / node_install.COUNTERPART_DIR / "counterpart.py").write_bytes(node_install.shipped())
    p, _ = _run(on, steward=BOX, command='echo "$HPCB_FABRIC_HOST"', path=path)
    assert p.stdout.strip() == counterpart.fabric_host(None) and p.stderr == "", (p.stdout, p.stderr)
