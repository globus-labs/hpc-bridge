"""One scheduler job that runs the node program (`hpc_bridge.node_job`), and what it needs first (`stewards.make_ready`).

The world is the swarm's (tests/swarm_world.py), on a fake PBS and a fake Slurm: the login shape is this machine's bash,
the job's frozen script runs under it, and each node program it starts is a real `counterpart.Node`, which runs its
commands for real. Only the exchange between them is a stand-in."""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import subprocess
import sys
import time
import uuid
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from hpc_bridge import (
    counterpart,
    governance,
    login,
    login_gate,
    node_install,
    node_job,
    sched_channel,
    sched_jobs,
    stewards,
    swarm_sched,
    warmth,
)
from hpc_bridge.ledger import Owner
from hpc_bridge.ledger_session import ledger_of
from tests.support import node_home
from tests.support.swarm_rows import script_app
from tests.swarm_world import BASH, EID, HOSTS, counterpart_dir, pbs_world, slurm_world
from tests.test_node_roles import _node_args, _swarm_script

pytestmark = [pytest.mark.skipif(BASH is None, reason="needs bash")]

SLICE = {"pbs": "qsub -A MyProject -q workq -l select=1:ncpus=8 -l walltime=01:00:00",
         "slurm": "sbatch --account=MyProject --partition=shared --cpus-per-task=8 --time=01:00:00"}
ENV, JOB, HOLDER = "env-0123456789ab", "job-0123456789ab", "cmp-0123456789ab"
BOX = "0b7c9a52-1d3e-4f60-8a71-92b3c4d5e6f7"
HOUR = 3600.0
XCHG = "xchg-access-value-for-the-tests-0123456789abcdef"   # never in a script, a command or an answer
WORLDS = {"pbs": pbs_world, "slurm": slurm_world}


# ---- the world -------------------------------------------------------------------------------------------------------

@pytest.fixture
def signed_in(monkeypatch):
    """hpc-bridge's login holds the exchange's scope: its value is good for 48 h."""
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: (XCHG, time.time() + 48 * HOUR))


@pytest.fixture(params=["pbs", "slurm"])
def w(request, tmp_path, signed_in):
    return WORLDS[request.param](tmp_path)


@pytest.fixture
def pbs(tmp_path, signed_in):
    return pbs_world(tmp_path)


def _spec(**said) -> sched_jobs.Spec:
    size = dict(command="", session_id="", account=None, partition="capacity", nodes=1, whole_node=True, cores=4,
                memory_gb=None, gpus=None, walltime_s=HOUR, tasks=1, throttle=None, array=None, depends=[], rate=1.0,
                per_task=1.0, worst_case=1.0, basis="1 node x 1 h", min_charge_h=None, shape=None)
    return sched_jobs.Spec(**{**size, **said})


def _reserve(w, job_id: str = JOB, source: str = "campaign_block"):
    """`job_id` reserved in an envelope of the world's endpoint, as a pool does before it submits a block."""
    led, now = ledger_of(w.app), time.time()
    if led.envelope(ENV) is None:
        led.add_envelope(ENV, facility=sched_channel.facility_key(w.app), account=None, unit="node-hours", cap=50.0,
                         deadline=now + 6 * HOUR, approved_by="session-a", owner=Owner.here(), endpoint_id=EID)
    led.reserve_job(ENV, job_id, session="session-a", worst_case=1.0, source=source, walltime_s=HOUR, rate=1.0)
    return led


def _job(box: str = BOX, **said) -> node_job.NodeJob:
    return node_job.NodeJob(**{**dict(job_id=JOB, holder=HOLDER, spec=_spec(), mailbox=box,
                                      deadline_at=time.time() + 5 * HOUR), **said})


async def _submitted(w, **said) -> tuple[str, str]:
    """A node job reserved, readied and submitted: its scheduler id and its mailbox."""
    _reserve(w)
    ready = await stewards.make_ready(w.app, walltime_s=HOUR)
    assert ready.state == "ready", ready
    out = await node_job.submit(w.app, _job(ready.mailbox, **said))
    assert (out.fate, out.cause) == ("submitted", None), out
    return str(out.native), str(ready.mailbox)


async def _heard(w, box: str) -> list[node_job.Started]:
    kept: list[node_job.Started] = []
    await node_job.hear(w.app, box, job_id=JOB, keep=kept.append)
    return kept


async def _up(w, *, hosts: tuple[str, ...] = HOSTS[:1], **said) -> node_job.Started:
    """The same job running: its lead, as it said itself."""
    native, box = await _submitted(w, **said)
    w.exchange.start(w, hosts=hosts, native=native)
    return next(s for s in await _heard(w, box) if s.lead)


async def _done(w, agent: str, command: str, *, session: str = "s1", request: str = "r1", **said) -> node_job.Answer:
    """`command` run to its end on the node of `agent`."""
    taken = await node_job.run(w.app, agent, command, job_id=JOB, session=session, request=request, **said)
    assert isinstance(taken, node_job.Taken), taken
    for _ in range(100):
        got = await node_job.poll(w.app, agent, taken.ticket, wait_s=1.0)
        assert isinstance(got, node_job.Answer), got
        if got.state != "running":
            return got
    raise AssertionError(got)


def _runs(w) -> list[dict]:
    return [args for _, action, args in w.exchange.calls if action == "run"]


def _submits(w) -> list[list[str]]:
    return w.sched.calls("qsub") + w.sched.calls("sbatch")


# ---- the script ------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("build", ["this one", "an earlier one"])
async def test_its_programs_are_told_when_the_job_began_unless_they_are_an_earlier_builds(w, build):
    """The node program is the facility home's: by the time a job starts, another hpc-bridge may have installed its own
    build there. An earlier one refuses a flag it does not know, and the job would end at once."""
    native, _box = await _submitted(w, spec=_spec(nodes=2), setup="sleep 1")
    program = counterpart_dir(w) / "counterpart.py"
    if build != "this one":
        text = program.read_text()
        assert text.count(node_job.T0_MARK) == 1
        program.write_text(text.replace(node_job.T0_MARK, '"scratch": a.scratch'))
    before = time.time()
    nodes = w.exchange.start(w, hosts=HOSTS[:2], native=native)
    if build != "this one":
        assert not any("--t0" in arg for args in w.exchange.started for arg in args), w.exchange.started
        assert [n.started()["timings"]["t0"] for n in nodes] == [None, None]
        return
    lead, other = (n.started()["timings"]["t0"] for n in nodes)
    assert lead == other and before - 1 <= lead <= time.time() - 1   # from the script's first line: the setup is in it


@pytest.mark.parametrize(("build", "limits"), [("this one", (120.0, 3600.0)), ("an earlier one", (3600.0, None))])
async def test_a_block_is_told_its_least_life_and_an_earlier_builds_program_idles_for_all_of_it(w, build, limits):
    """An earlier build's program knows one limit, the idle time, and refuses a flag it does not know. It is given the
    longer of the two, so no block ends before it has used what its queue charges in any case."""
    native, _box = await _submitted(w, idle_s=120.0, min_life_s=3600.0)
    program = counterpart_dir(w) / "counterpart.py"
    if build != "this one":
        text = program.read_text()
        assert text.count(node_job.MIN_LIFE_MARK) == 1
        program.write_text(text.replace(node_job.MIN_LIFE_MARK, '"was": 0'))
    node, = w.exchange.start(w, hosts=HOSTS[:1], native=native)
    argv, = w.exchange.started
    assert ("--min-life-s" in argv) is (limits[1] is not None), argv
    assert (node.idle_s, node.min_life_s or None) == limits


@pytest.mark.parametrize("limits", [{}, {"min_life_s": 3600.0}, {"idle_s": 600.0}, {"idle_s": 600.0, "min_life_s": 600.0}])
def test_a_least_life_is_in_the_script_only_where_it_outlasts_the_idle_time(tmp_path, limits):
    """A job idle for `idle_s` has lived that long, and one that never ends for idleness needs no least life."""
    app, idle = script_app(tmp_path, "slurm"), {k: v for k, v in limits.items() if k == "idle_s"}
    assert node_job.script(app, _job(deadline_at=2e9, **limits)) == node_job.script(app, _job(deadline_at=2e9, **idle))


@pytest.mark.parametrize(("said", "args"), [(None, ["--no-whole-node"]), (False, ["--no-whole-node"]), (True, [])])
@pytest.mark.parametrize("scheduler", ["pbs", "slurm"])
def test_whether_a_job_has_its_nodes_to_itself_is_read_from_its_directives_unless_it_is_said(tmp_path, scheduler, said,
                                                                                             args):
    """The request asks for a slice. A partition that gives whole nodes whatever a job asks for says it nowhere in the
    directives: the caller does."""
    asked = {} if said is None else {"whole_node": said}
    assert _node_args(_swarm_script(tmp_path, scheduler=scheduler, request=SLICE[scheduler], **asked)) == args


def test_a_job_of_whole_nodes_may_be_said_to_share_them(tmp_path):
    assert _node_args(_swarm_script(tmp_path)) == []
    assert _node_args(_swarm_script(tmp_path, whole_node=False)) == ["--no-whole-node"]


SIZES = {"whole": {}, "two nodes": {"nodes": 2}, "slice": {"whole_node": False, "cores": 2, "memory_gb": 1.5},
         "gpu": {"whole_node": False, "cores": 1, "gpus": 1}, "account": {"account": "MyProject"}}


@pytest.mark.parametrize("size", SIZES)
@pytest.mark.parametrize("scheduler", ["pbs", "slurm"])
def test_a_node_job_asks_for_its_size_as_a_job_of_that_size_does(tmp_path, scheduler, size):
    app, spec = script_app(tmp_path, scheduler), _spec(command="true", **SIZES[size])
    text = node_job.script(app, _job(spec=spec, lead_only=True)).splitlines()
    job = sched_jobs.job_script(app, job_id=JOB, envelope_id=ENV, spec=spec, deadline=2e9).splitlines()
    head = sched_jobs.job_header(app, job_id=JOB, spec=spec)
    assert text[:len(head)] == job[:len(head)] == head
    mark = {"pbs": "#PBS", "slurm": "#SBATCH"}[scheduler]
    assert [ln for ln in text if ln.startswith(mark)] == [ln for ln in job if ln.startswith(mark)] == head[1:]


def test_a_job_whose_owner_names_its_scheduler_is_written_for_that_one(tmp_path):
    """Whatever the server is bound to; with none named, for the bound facility's."""
    on_pbs, on_slurm = script_app(tmp_path, "pbs"), script_app(tmp_path, "slurm")
    for said in ({}, {"request": ("#PBS -N hpcb-x",)}):
        text = node_job.script(on_slurm, _job(scheduler="pbs", deadline_at=2e9, **said))
        assert text == node_job.script(on_pbs, _job(deadline_at=2e9, **said))
        assert "#PBS -N" in text and "#SBATCH" not in text
    assert "#SBATCH" in node_job.script(on_slurm, _job(scheduler=None))


@pytest.mark.parametrize("scheduler", ["pbs", "slurm"])
def test_below_its_directives_a_node_job_is_a_swarms_job(tmp_path, scheduler):
    """The same lines but for whose it is and its directory's owner: what starts a program on every node is written
    once."""
    app = script_app(tmp_path, scheduler)

    def below(text: str) -> list[str]:
        lines = text.splitlines()
        return lines[next(i for i, ln in enumerate(lines) if ln.startswith("__hpcb_dir=")):]

    mine = below(node_job.script(app, _job(holder="swm-0123456789ab", spec=_spec(nodes=3), deadline_at=2e9)))
    assert mine == below(_swarm_script(tmp_path, scheduler=scheduler, nodes=3))


def test_a_node_jobs_program_is_told_what_kind_of_job_it_is_in(tmp_path):
    app = script_app(tmp_path, "pbs")
    text = node_job.script(app, _job(spec=_spec(nodes=2, walltime_s=1799.5), deadline_at=2e9, idle_s=300,
                                     lead_only=True, whole_node=False, results_in_scratch=True))
    (cmd,) = re.findall(r'^__hpcb_cmd="(.*)"$', text, re.M)
    kw = counterpart.parse_args([*cmd.replace("'", "").replace("$__hpcb_job", "77").split()[5:], "--node", "0"])
    assert (kw["swarm_id"], kw["job_id"], kw["mailbox"], kw["native"]) == (HOLDER, JOB, BOX, "77")
    assert (kw["dead_man_s"], kw["deadline"]) == (1800, 2e9)          # its lease: the walltime, whole
    assert (kw["idle_s"], kw["lead_only"], kw["whole_node"], kw["scratch"]) == (300, True, False, "$__hpcb_scratch")


@pytest.mark.parametrize("wrong", [
    {"job_id": "job-1"}, {"job_id": "job-0123456789ab\nx"}, {"holder": "a b"}, {"holder": "x$(true)"}, {"holder": ""},
    {"holder": "x\n"}, {"mailbox": "somewhere"}, {"spec": _spec(array="0-3")}, {"spec": _spec(nodes=2), "idle_s": 60}])
def test_a_job_that_cannot_be_a_node_job_is_refused_before_anything_is_written(wrong):
    with pytest.raises(ValueError):
        _job(**wrong)


# ---- the endpoint's own setup, before the program and its commands ---------------------------------------------------

# Stands where the shipped program does: hpc-bridge's own Node, which runs the commands of `rows.json` one after the
# other and writes what each said. It is a process of its own, so what the job's shell exports reaches it.
_PROGRAM = """import json, os, sys
sys.path.insert(0, {src!r})
from hpc_bridge import counterpart
node = counterpart.Node(**counterpart.parse_args(sys.argv[1:]), host="n0")
said = []
for i, command in enumerate(json.load(open("rows.json"))):
    took = node.act("run", {{"session": f"s{{i}}", "command": command, "request": f"r{{i}}"}})
    said.append(node.act("poll", {{"ticket": took["ticket"], "wait_s": 20}}))
json.dump(said, open("said.json", "w"))
sys.exit(int(os.environ.get("LEAVES", 0)))
"""


def _ran(tmp_path, setup: str, *rows: str, rc: int = 0) -> tuple[list[str], str]:
    """A node job with `setup` run by bash as its scheduler would, `rows` on its node: what each printed, and the job's
    own log. The node program's interpreter is this one, started as the installed launcher starts it."""
    app, home = script_app(tmp_path, "pbs"), tmp_path / "home"
    cp, job = home / node_install.COUNTERPART_DIR, Path(sched_jobs.job_dir(app, JOB))
    python = node_home.recorded(home)
    for d in (python.parent, job):
        d.mkdir(parents=True)
    for path, text in ((cp / node_install.NODE_PYTHON, node_install.launcher()),
                       (python, f'#!{BASH}\nexec "{sys.executable}" "$@"\n')):
        path.write_text(text)
        path.chmod(0o755)
    (cp / "counterpart.py").write_text(_PROGRAM.format(src=str(Path(counterpart.__file__).parents[1])))
    (job / "rows.json").write_text(json.dumps(rows))
    (tmp_path / "nodefile").write_text("n0\n")
    (tmp_path / "job.sh").write_text(node_job.script(app, _job(setup=setup)))
    env = {"HOME": str(home), "PATH": "/usr/bin:/bin", "PBS_JOBID": "77", "PBS_NODEFILE": str(tmp_path / "nodefile")}
    done = subprocess.run([BASH, str(tmp_path / "job.sh")], cwd=tmp_path, env=env, text=True, timeout=60,
                          input="the job's stdin\n", stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    assert done.returncode == rc and (job / "said.json").exists(), done.stdout
    said = json.loads((job / "said.json").read_text())
    assert [s["rc"] for s in said] == [0] * len(rows), said
    return [s["tail"] for s in said], done.stdout


def test_a_command_has_what_the_setup_exported(tmp_path):
    setup = ('export SITE_DATA=/site/data; export PATH="$HOME/tools/bin:$PATH"\n'
             'greet() { echo "hello $1 from $SITE_DATA"; }\nexport -f greet; cd /')
    (one, two), log = _ran(tmp_path, setup, 'greet row; echo "$PATH"', "greet again; pwd -P")
    said, path = one.splitlines()
    assert said == "hello row from /site/data"
    assert path.split(":")[0] == f"{tmp_path}/home/tools/bin"
    assert two.splitlines()[0] == "hello again from /site/data"
    assert "hpc-bridge: " not in log


@pytest.mark.parametrize("setup,said", [
    ("export SEEN=1; no-such-command-here", "no-such-command-here"),
    ("export SEEN=1; false", "status 1"),
    ("export SEEN=1\nif [ x = x ; then echo 'unfinished", "status"),
    ("echo to the log; read -r x; export SEEN=${x:-1}", "to the log")],        # nothing to read: not the job's stdin
    ids=["no such command", "fails", "does not parse", "prints and reads"])
def test_a_setup_that_goes_wrong_does_not_keep_the_block_from_starting(tmp_path, setup, said):
    (out,), log = _ran(tmp_path, setup, 'echo "ran ${SEEN:-without}"')
    assert out.strip() == "ran 1"
    assert said in log


def test_the_shell_options_a_setup_sets_do_not_end_the_jobs_own_lines(tmp_path):
    _said, _log = _ran(tmp_path, "set -euo pipefail; export LEAVES=3", rc=3)
    assert (tmp_path / "scratch" / "jobs" / JOB / "exit_code").read_text() == "3\n"


def test_the_setup_is_run_as_it_is_written(tmp_path):
    setup = ("export A='single \"quoted\"' B=\"$HOME/it's\"\n"
             "export C=$(printf '%s' 'a  b')   # a comment, with a ' and a \" in it\n"
             "export D=\"two\nlines\" E='$HOME `x` \\'   # the last line is a comment")
    (out,), log = _ran(tmp_path, setup, 'printf "%s|" "$A" "$B" "$C" "$D" "$E"')
    assert out == f"single \"quoted\"|{tmp_path}/home/it's|a  b|two\nlines|$HOME `x` \\|"
    assert "hpc-bridge: " not in log


def test_a_python_the_setup_sets_up_is_the_commands_and_not_the_programs(tmp_path):
    (tmp_path / "theirs").mkdir()
    (tmp_path / "theirs" / "json.py").write_text("raise SystemExit('not the program')")
    setup = f"export PYTHONHOME={tmp_path}/no-python PYTHONPATH={tmp_path}/theirs"
    (out,), _log = _ran(tmp_path, setup, 'echo "$PYTHONHOME $PYTHONPATH"')
    assert out.split() == [f"{tmp_path}/no-python", f"{tmp_path}/theirs"]


@pytest.mark.parametrize("scheduler", ["pbs", "slurm"])
def test_a_job_with_no_setup_has_no_line_for_one(tmp_path, scheduler):
    app = script_app(tmp_path, scheduler)
    plain, has = (node_job.script(app, _job(deadline_at=2e9, setup=s)).splitlines() for s in ("", "module load x"))
    assert node_job.script(app, _job(deadline_at=2e9)).splitlines() == plain
    assert not [ln for ln in plain if ln.startswith("eval '") or " -E " in ln]
    # beside its own lines, one word of the program's command line
    assert [ln.replace(" -E ", " ") for ln in has if ln.replace(" -E ", " ") in plain] == plain
    assert sum(" -E " in ln for ln in has) == 1 and sum("module load x" in ln for ln in has) == 1


# ---- it runs ---------------------------------------------------------------------------------------------------------

async def test_a_node_job_starts_takes_a_command_and_answers_its_whole_output(w):
    native, box = await _submitted(w, idle_s=600)
    row = ledger_of(w.app).job(JOB)
    assert (row["state"], row["native_id"]) == ("queued", native)
    assert w.sched.job(native)["name"] == f"hpcb-{JOB}"
    assert XCHG not in w.sched.job(native)["script"]
    assert await _heard(w, box) == []                                # nothing waits yet, and that is no failure

    (node,) = w.exchange.start(w, hosts=HOSTS[:1], native=native)
    (lead,) = await _heard(w, box)
    assert lead == node_job.Started(node.id, 0, HOSTS[0], True, node.began)
    assert await _heard(w, box) == []                                # an event is read once
    assert await node_job.look(w.app, JOB) == lead                   # and the job's directory says the same

    said = await node_job.status(w.app, lead.agent)
    assert (said.holder, said.node, said.lead, said.sessions, said.ending) == (HOLDER, 0, True, {}, None)

    got = await _done(w, lead.agent, "export KEPT=yes; cd /; echo out; echo err >&2; (exit 3)")
    assert (got.state, got.rc, got.stdout, got.stderr) == ("exited", 3, "out\n", "err\n")
    again = await _done(w, lead.agent, 'echo "$KEPT $PWD"', request="r2")
    assert (again.rc, again.stdout) == (0, "yes /\n")                # the session's shell goes on
    assert await node_job.output(w.app, got) == (node_job.Stream("out\n"), node_job.Stream("err\n"))

    big = await _done(w, lead.agent, "seq 1 9000; seq 1 5000 >&2", request="r3", result="results/r3.out")
    assert big.stdout_truncated and big.stderr_truncated and len(big.stdout) == counterpart.TAIL_CHARS
    out, err = await node_job.output(w.app, big)
    assert out == node_job.Stream("".join(f"{i}\n" for i in range(1, 9001)))
    assert err == node_job.Stream("".join(f"{i}\n" for i in range(1, 5001)))
    assert set((await node_job.status(w.app, lead.agent)).sessions) == {"s1"}

    assert await node_job.end(w.app, lead.agent) is None
    assert w.sched.job(native)["state"] == "COMPLETED"


async def test_a_command_finds_its_schedulers_variables(w):
    lead = await _up(w)
    jid = w.sched.submitted()[0]["id"]
    got = await _done(w, lead.agent, 'echo "${PBS_JOBID:-$SLURM_JOB_ID}"')
    assert got.stdout.split(".")[0].strip() == jid


@pytest.mark.slow
async def test_a_job_of_several_nodes_hears_each_and_runs_on_its_lead_alone(w):
    native, box = await _submitted(w, spec=_spec(nodes=2), lead_only=True, idle_s=600)
    w.exchange.start(w, hosts=HOSTS[:2], native=native)
    by_node = {s.node: s for s in await _heard(w, box)}
    assert {i: (s.host, s.lead) for i, s in by_node.items()} == {0: (HOSTS[0], True), 1: (HOSTS[1], False)}
    assert (await node_job.look(w.app, JOB)).agent == by_node[0].agent
    got = await node_job.run(w.app, by_node[1].agent, "echo no", job_id=JOB, session="s1", request="r1")
    assert isinstance(got, node_job.Declined) and got.reason == "lead_only"
    assert (await _done(w, by_node[0].agent, "echo yes")).stdout == "yes\n"


@pytest.mark.slow
@pytest.mark.parametrize(("own", "other"), [("http://proxy.example.invalid:3128", None),
                                            (None, "http://proxy.example.invalid:3128")], ids=["a proxy", "directly"])
async def test_a_job_goes_out_as_its_own_facility_does_whichever_wrote_the_home_last(w, own, other):
    """Two machines with one home (ALCF's Crux and Sophia, live 2026-12-25): an install for the other one, after this
    job's, leaves its own way out in the home's counterpart.json. The nodes of this job, over any launcher, are told
    theirs by its script."""
    w.app.facility.profile.node_proxy = own
    native, _box = await _submitted(w, spec=_spec(nodes=2), lead_only=True)
    w.app.facility.profile.node_proxy = other
    (counterpart_dir(w) / "counterpart.json").write_text(json.dumps(node_install.node_config(w.app, w.exchange.url)))
    w.exchange.start(w, hosts=HOSTS[:2], native=native)
    said = (w.home / "counterparts.way").read_text().splitlines()
    assert said == [own or ""] * 2
    got = subprocess.run(
        [sys.executable, "-c", "from hpc_bridge import counterpart as c; print(c.read_config().get('proxy') or '')"],
        env={**os.environ, "HOME": str(w.home), "HPCB_COUNTERPART_PROXY": said[0]}, capture_output=True, text=True)
    assert got.stdout.strip() == (own or ""), got.stderr


async def test_every_node_of_a_job_is_told_the_interface_its_facility_s_workers_use(w):
    """What it resolves HPCB_FABRIC_HOST by (counterpart.fabric_host): its script's word at each launch, as the way to
    the exchange is, never the shared home's counterpart.json."""
    w.app.facility.profile.interface = "hsn0.561"
    native, _box = await _submitted(w, spec=_spec(nodes=2), lead_only=True)
    w.exchange.start(w, hosts=HOSTS[:2], native=native)
    assert (w.home / "counterparts.iface").read_text().splitlines() == ["hsn0.561"] * 2
    assert "hsn0" not in json.dumps(node_install.node_config(w.app, w.exchange.url))


async def test_a_job_nothing_runs_in_ends_and_says_so(pbs, monkeypatch):
    monkeypatch.setattr(counterpart, "exit_within", lambda s: None)   # (they end this process, and the job)
    monkeypatch.setattr(counterpart, "cancel_if_left", lambda *a: None)
    lead = await _up(pbs, idle_s=300)
    (node,) = pbs.exchange.nodes.values()
    pbs.clock.advance(200)
    pbs.exchange.tick()
    assert not node.stopped
    for _ in range(5):   # a look that cannot read another process of the machine takes the node for busy
        pbs.clock.advance(200)
        node.tick()
    assert node.stopped
    counterpart.keep_time(node)                                       # says why it ended
    assert await node_job.look(pbs.app, JOB) == replace(lead, ended=True)


async def test_a_job_whose_server_is_gone_runs_to_its_walltime(pbs):
    """Nothing renews its lease: the walltime is its lease."""
    await _up(pbs)
    (node,) = pbs.exchange.nodes.values()
    pbs.clock.advance(HOUR - 5)
    pbs.exchange.tick()
    assert not node.stopped and node.winding is None


# ---- hearing it ------------------------------------------------------------------------------------------------------

def _event(**said) -> dict:
    return {"kind": "started", "swarm": HOLDER, "job": JOB, "node": 0, "host": HOSTS[0],
            "counterpart": str(uuid.uuid4()), "lead": True, "seq": 1, "began": 5.0, **said}


async def test_only_this_jobs_starts_are_kept(pbs):
    box = pbs.exchange.new_mailbox("job")
    mine = _event()
    for ev in ({"kind": "started"}, _event(job="job-ffffffffffff"), _event(counterpart="x; rm"), mine):
        pbs.exchange.post(box, ev)
    kept = []
    await node_job.hear(pbs.app, box, job_id=JOB, keep=kept.append)
    assert kept == [node_job.Started(mine["counterpart"], 0, HOSTS[0], True, 5.0)]


@pytest.mark.parametrize("on", [True, False], ids=["telemetry", "no telemetry"])
async def test_the_samples_a_read_takes_are_kept_whatever_became_of_the_rest(pbs, on):
    """A read takes them off the exchange: nobody else can keep them. Only this job's, and none with telemetry off."""
    pbs.app.stewards, pbs.app.telemetry = True, on
    box, agent = pbs.exchange.new_mailbox("job"), str(uuid.uuid4())
    for seq, job in ((2, JOB), (3, "job-ffffffffffff"), (4, JOB)):
        pbs.exchange.post(box, {"v": 1, "kind": "sample", "agent": agent, "seq": seq, "t": 5.0, "record": job,
                                "host": HOSTS[0], "node": 0})
    pbs.exchange.post(box, _event())

    def full(_got):
        raise OSError("the ledger is on a full disk")

    with pytest.raises(OSError, match="full disk"):
        await node_job.hear(pbs.app, box, job_id=JOB, keep=full)
    kept = ledger_of(pbs.app).samples_since(0)
    assert [(s["kind"], s["ref"], s["agent"], s["seq"]) for s in kept] == (
        [("job", JOB, agent, 2), ("job", JOB, agent, 4)] if on else [])


@pytest.mark.parametrize("on", [True, False], ids=["telemetry", "no telemetry"])
async def test_what_the_node_advertises_is_kept_by_the_read_that_takes_it_telemetry_or_not(pbs, on):
    """A read takes it off the exchange, as a sample. Only this job's."""
    pbs.app.stewards, pbs.app.telemetry = True, on
    box, agent = pbs.exchange.new_mailbox("job"), str(uuid.uuid4())
    for seq, job, port in ((2, JOB, 8000), (3, JOB, 8001), (4, "job-ffffffffffff", 8002)):
        pbs.exchange.post(box, {"v": 1, "kind": "services", "agent": agent, "seq": seq, "t": 5.0, "record": job,
                                "host": HOSTS[0], "node": 0, "fabric_host": "10.20.0.7", "services": [
                                    {"name": "infer", "port": port, "protocol": "http", "ready": True,
                                     "listening": True, "loopback_only": False, "meta": {}}]})
    await node_job.hear(pbs.app, box, job_id=JOB, keep=lambda _got: None)
    row, = ledger_of(pbs.app).services_rows()
    assert (row["kind"], row["ref"], row["agent"], row["seq"], row["fabric_host"]) == ("job", JOB, agent, 3, "10.20.0.7")
    assert [s["port"] for s in row["body"]["services"]] == [8001]


async def test_a_start_that_could_not_be_kept_is_the_callers_error(pbs):
    box = pbs.exchange.new_mailbox("job")
    pbs.exchange.post(box, _event())

    def full(_got):
        raise OSError("the ledger is on a full disk")

    with pytest.raises(OSError, match="full disk"):
        await node_job.hear(pbs.app, box, job_id=JOB, keep=full)


async def test_an_unread_mailbox_is_told_apart_from_a_closed_one(pbs):
    box = pbs.exchange.new_mailbox("job")
    pbs.exchange.read_fails = "the exchange is unreachable"
    with pytest.raises(node_job.NoAnswer):
        await _heard(pbs, box)
    pbs.exchange.read_fails = None
    await pbs.exchange.end_mailbox(box)
    with pytest.raises(node_job.MailboxGone):
        await _heard(pbs, box)


async def test_the_jobs_directory_says_why_its_node_could_not_run_the_program(w):
    assert await node_job.look(w.app, JOB) is None                    # no row, no script: nothing to read
    native, _ = await _submitted(w)
    assert await node_job.look(w.app, JOB) is None                    # it has not started
    d = os.path.dirname(w.sched.job(native)["script_path"])
    host = HOSTS[0]
    with open(os.path.join(d, f"refused.{host}.0.json"), "w") as fh:
        json.dump({"refused": "no_python", "host": host, "node": 0, "machine": "riscv64"}, fh)
    got = await node_job.look(w.app, JOB)
    assert isinstance(got, node_job.Refused) and got.host == host
    assert got.why == node_install.refusal({"refused": "no_python", "host": host, "machine": "riscv64"})


async def test_a_refusal_has_the_install_run_again_on_the_endpoint_it_was_read_through(pbs):
    """A swarm's directory is read through the swarm's own endpoint, whatever is bound. A node's number is a number."""
    await _submitted(pbs)
    ready, elsewhere = stewards.local(pbs.app).ready, str(uuid.uuid4())

    def read(*nodes):
        lines = [json.dumps({"refused": "no_python", "host": "n0", "node": n, "machine": "riscv64"}) for n in nodes]

        async def cat(_cmd):
            return "\n".join(["HPCB_NODE_BEGIN", *lines, "HPCB_NODE_END"])
        return cat

    ready |= {EID, elsewhere}
    assert await node_job.look_nodes(pbs.app, JOB, read=read(True, "1"), endpoint_id=elsewhere) == {}
    assert ready == {EID, elsewhere}
    assert set(await node_job.look_nodes(pbs.app, JOB, read=read(1), endpoint_id=elsewhere)) == {1}
    assert ready == {EID}
    assert set(await node_job.look_nodes(pbs.app, JOB, read=read(0))) == {0} and ready == set()
    assert node_job.started({"counterpart": str(uuid.uuid4()), "node": True, "host": "n0", "lead": False, "began": 1}) is None


async def test_a_directory_that_cannot_be_read_is_no_answer(pbs, monkeypatch):
    await _submitted(pbs)

    async def silent(app, cmd):
        raise TimeoutError("the login node did not answer")

    monkeypatch.setattr(sched_channel, "_login", silent)
    with pytest.raises(node_job.NoAnswer):
        await node_job.look(pbs.app, JOB)


# ---- every fate of its submit ----------------------------------------------------------------------------------------

async def test_a_refused_submit_says_the_schedulers_words_and_holds_nothing(w):
    led = _reserve(w)
    w.sched.knob(refuse=True)
    out = await node_job.submit(w.app, _job())
    assert (out.fate, out.native) == ("refused", None) and out.why
    row = led.job(JOB)
    assert row["state"] == "refused" and out.why[-40:] in row["reason"]
    assert w.sched.submitted() == [] and len(_submits(w)) == 1


async def test_a_submit_with_no_receipt_is_found_by_its_name_and_never_sent_again(w):
    led = _reserve(w)
    w.sched.knob(no_receipt=True)
    out = await node_job.submit(w.app, _job())
    assert (out.fate, out.native) == ("unknown", None)
    assert led.job(JOB)["state"] == "submit_unknown"                  # it keeps its reservation
    (job,) = w.sched.submitted()
    await governance.tick(w.app, envelope_ids=[ENV])
    row = led.job(JOB)
    assert (row["state"], str(row["native_id"]).split(".")[0]) == ("queued", job["id"])
    assert len(_submits(w)) == 1


async def test_a_cancel_before_the_submit_wins(w):
    led = _reserve(w)
    led.update_job(JOB, cancel_requested=1)
    out = await node_job.submit(w.app, _job())
    assert (out.fate, out.cause) == ("not_sent", "stopped")
    assert led.job(JOB)["state"] == "refused" and _submits(w) == []


async def test_a_cancel_while_it_is_submitted_is_sent_at_once(w, monkeypatch):
    led, real = _reserve(w), sched_jobs._submit_script

    async def meanwhile(*args):
        got = await real(*args)
        led.update_job(JOB, cancel_requested=1)
        return got

    monkeypatch.setattr(sched_jobs, "_submit_script", meanwhile)
    out = await node_job.submit(w.app, _job())
    assert out.fate == "submitted" and out.cancelled is not None
    sent = w.sched.calls("scancel") + w.sched.calls("qdel")
    assert len(sent) == 1 and str(out.native) in sent[0]


@pytest.mark.parametrize("when", ["before its script", "before its submit"])
async def test_a_job_whose_endpoint_changed_is_not_submitted_anywhere(pbs, monkeypatch, when):
    led = _reserve(pbs)
    if when == "before its submit":
        real = sched_jobs.write_job_script

        async def written(*args, **kw):
            got = await real(*args, **kw)
            pbs.app.state.endpoint_id = str(uuid.uuid4())
            return got

        monkeypatch.setattr(sched_jobs, "write_job_script", written)
    with sched_channel.bound_call(pbs.app):
        if when == "before its script":
            pbs.app.state.endpoint_id = str(uuid.uuid4())
        out = await node_job.submit(pbs.app, _job())
    assert (out.fate, out.cause) == ("not_sent", "endpoint_changed")
    assert led.job(JOB)["state"] == "refused" and _submits(pbs) == []


async def test_a_script_that_cannot_be_written_as_asked_is_not_sent(tmp_path, signed_in):
    w = pbs_world(tmp_path, launch="mpiexec")
    led = _reserve(w)
    out = await node_job.submit(w.app, _job())
    assert (out.fate, out.cause) == ("not_sent", "script_refused") and "mpiexec" in out.why
    assert led.job(JOB)["state"] == "refused" and _submits(w) == [] and w.login.commands == []


@pytest.mark.parametrize("opened_for", ["block", None])
async def test_a_script_that_is_refused_gives_back_all_its_reservation_took(tmp_path, signed_in, opened_for):
    """What the yes added to the cap goes back, and a budget opened for this block alone is closed with it."""
    w = pbs_world(tmp_path, launch="mpiexec")
    led, now = ledger_of(w.app), time.time()
    led.add_envelope(ENV, facility=sched_channel.facility_key(w.app), account=None, unit="node-hours", cap=0.5,
                     deadline=now + 6 * HOUR, approved_by="session-a", owner=Owner.here(), endpoint_id=EID,
                     opened_for=opened_for)
    led.reserve_job(ENV, JOB, session="session-a", worst_case=1.0, source="block", walltime_s=HOUR, rate=1.0,
                    raise_cap=True, ceiling=50.0, ceiling_unit="node-hours")
    assert (led.envelope(ENV)["cap"], led.job(JOB)["cap_added"]) == (1.5, 1.0)
    assert (await node_job.submit(w.app, _job())).cause == "script_refused"
    env, row = led.envelope(ENV), led.job(JOB)
    assert (row["state"], row["cap_added"]) == ("refused", None) and "mpiexec" in row["reason"], row
    assert (env["cap"], env["state"]) == (0.5, "closed" if opened_for else "open"), env


async def test_a_job_being_submitted_is_one_a_stop_waits_for(pbs, monkeypatch):
    led, seen, real = _reserve(pbs), [], sched_jobs.write_job_script

    async def written(app, *args, **kw):
        seen.append(set(app.jobs_admitting))
        return await real(app, *args, **kw)

    monkeypatch.setattr(sched_jobs, "write_job_script", written)
    assert (await node_job.submit(pbs.app, _job())).fate == "submitted"
    assert seen == [{JOB}] and pbs.app.jobs_admitting == set() and led.job(JOB)["state"] == "queued"


# ---- calls whose answer is lost --------------------------------------------------------------------------------------

@pytest.fixture
def quick(monkeypatch):
    """A lost answer is known soon."""
    monkeypatch.setattr(node_job, "CALL_TIMEOUT_S", 0.2)


async def test_a_run_nobody_answered_is_asked_again_and_runs_once(pbs, quick):
    lead = await _up(pbs)
    pbs.exchange.lose_answer.add(lead.agent)
    got = await _done(pbs, lead.agent, "echo ran >> ran.txt; cat ran.txt")
    assert (got.rc, got.stdout) == (0, "ran\n")
    first, second = _runs(pbs)
    assert first == second and first["request"] == "r1"


@pytest.mark.parametrize("steps", range(6))
@pytest.mark.parametrize("what", ["a call", "the mailbox"])
async def test_a_cancel_that_meets_the_answer_ends_whoever_asks(pbs, quick, what, steps):
    """What follows a node asks again and again: with a cancel lost to one answer it would go on for ever."""
    lead = await _up(pbs)

    async def ask() -> None:
        while True:
            if what == "a call":
                await node_job.status(pbs.app, lead.agent)
            else:
                await _heard(pbs, BOX)
            await asyncio.sleep(0)

    asks = asyncio.create_task(ask())
    for _ in range(steps):
        await asyncio.sleep(0)
    asks.cancel()
    for _ in range(20):
        await asyncio.sleep(0)
    assert asks.cancelled()


async def test_a_run_with_no_answer_at_all_may_be_asked_again_by_its_caller(pbs, quick):
    lead = await _up(pbs)
    pbs.exchange.deaf = True                                          # it reaches the node; no answer comes back
    with pytest.raises(node_job.NoAnswer):
        await node_job.run(pbs.app, lead.agent, "echo ran >> ran.txt; cat ran.txt", job_id=JOB, session="s1",
                           request="r1")
    pbs.exchange.deaf = False
    got = await _done(pbs, lead.agent, "echo ran >> ran.txt; cat ran.txt")
    assert (got.ticket, got.stdout) == ("1", "ran\n")
    assert list((await node_job.status(pbs.app, lead.agent)).sessions) == ["s1"]


async def test_a_job_that_stops_after_a_lost_ask_may_have_run_it(pbs, quick, monkeypatch):
    lead = await _up(pbs)
    (node,) = pbs.exchange.nodes.values()
    pbs.exchange.lose_answer.add(lead.agent)
    real = pbs.exchange.call

    async def then_it_ends(*args, **kw):
        try:
            return await real(*args, **kw)
        except TimeoutError:
            node.act("end", {})
            raise

    monkeypatch.setattr(pbs.exchange, "call", then_it_ends)
    got = await node_job.run(pbs.app, lead.agent, "echo ran", job_id=JOB, session="s1", request="r1")
    assert isinstance(got, node_job.Declined) and (got.reason, got.maybe_ran) == ("stopping", True)
    got = await node_job.run(pbs.app, lead.agent, "echo ran", job_id=JOB, session="s1", request="r2")
    assert (got.reason, got.maybe_ran) == ("stopping", False)


async def test_a_closed_mailbox_is_told_apart_from_silence(pbs, quick, monkeypatch):
    from academy.exception import AgentTerminatedError
    from academy.identifier import AgentId

    lead = await _up(pbs)
    pbs.exchange.dead.add(lead.agent)
    with pytest.raises(node_job.NoAnswer):
        await node_job.poll(pbs.app, lead.agent, "1")

    async def gone(agent, action, args, *, timeout):
        raise AgentTerminatedError(AgentId(uid=uuid.UUID(agent), name=None, role="agent"))

    monkeypatch.setattr(pbs.exchange, "call", gone)
    calls = (node_job.poll(pbs.app, lead.agent, "1"), node_job.status(pbs.app, lead.agent),
             node_job.end(pbs.app, lead.agent),
             node_job.run(pbs.app, lead.agent, "true", job_id=JOB, session="s1", request="r1"))
    for call in calls:
        with pytest.raises(node_job.MailboxGone):
            await call


async def test_a_call_that_never_returns_is_bounded(pbs, quick, monkeypatch):
    lead = await _up(pbs)
    monkeypatch.setattr(node_job, "LATE_S", 0.1)
    pbs.exchange.hangs.add(lead.agent)
    t0 = time.monotonic()
    with pytest.raises(node_job.NoAnswer):
        await node_job.status(pbs.app, lead.agent)
    assert time.monotonic() - t0 < 3.0


async def test_the_programs_refusals_are_typed(pbs):
    lead = await _up(pbs)
    held = await node_job.run(pbs.app, lead.agent, "sleep 30", job_id=JOB, session="s1", request="r1")
    got = await node_job.run(pbs.app, lead.agent, "true", job_id=JOB, session="s1", request="r2")
    assert (got.reason, got.ticket) == ("busy", held.ticket)
    assert (await node_job.poll(pbs.app, lead.agent, held.ticket)).state == "running"
    outside = await node_job.run(pbs.app, lead.agent, "true", job_id=JOB, session="s2", request="r3",
                                 result="/elsewhere/r3.out")
    assert outside.reason == "result_path"
    assert (await node_job.poll(pbs.app, lead.agent, "99")).reason == "no_command"
    assert (await node_job.run(pbs.app, lead.agent, " ", job_id=JOB, session="s2", request="r4")).reason == "other"
    await node_job.end(pbs.app, lead.agent)
    assert (await node_job.poll(pbs.app, lead.agent, held.ticket)).state == "killed"


# ---- a command's whole output ----------------------------------------------------------------------------------------

async def test_output_that_is_not_whole_says_so(pbs, monkeypatch):
    monkeypatch.setattr(node_install, "RESULT_SEEN_S", 0.0)
    lead = await _up(pbs)
    plain = await _done(pbs, lead.agent, "seq 1 9000")                # no `result`: nothing kept it
    out, err = await node_job.output(pbs.app, plain)
    assert not out.whole and out.text == plain.stdout and out.why and err == node_job.Stream("")

    kept = await _done(pbs, lead.agent, "seq 1 9000", request="r2", result="results/r2.out")
    with open(kept.kept["path"], "a") as fh:
        fh.write("another line\n")                                    # not what the node says it wrote
    out, _ = await node_job.output(pbs.app, kept)
    assert not out.whole and out.text == kept.stdout and "differs" in out.why

    end = replace(kept, kept={**kept.kept, "truncated": True, **_fingerprint(kept.kept["path"])})
    out, _ = await node_job.output(pbs.app, end)
    assert not out.whole and out.text.endswith("9000\nanother line\n")


def _fingerprint(path: str) -> dict:
    import hashlib

    with open(path, "rb") as fh:
        body = fh.read()
    return {"size": len(body), "sha256": hashlib.sha256(body).hexdigest()}


async def test_output_the_login_node_gave_no_answer_for_can_be_asked_again(pbs, monkeypatch):
    lead = await _up(pbs)
    got = await _done(pbs, lead.agent, "seq 1 9000", result="results/r1.out")

    def silent(app, shape):
        raise TimeoutError("the login node did not answer")

    with monkeypatch.context() as m:
        m.setattr(warmth, "_runner_for", silent)
        with pytest.raises(node_job.NoAnswer):
            await node_job.output(pbs.app, got)
    out, _ = await node_job.output(pbs.app, got)
    assert out.whole and out.text.endswith("9000\n")


# ---- a command too long for the exchange -----------------------------------------------------------------------------

@pytest.mark.parametrize("wrapped", [False, True])
async def test_a_command_too_long_for_the_exchange_goes_by_the_login_node(pbs, wrapped):
    lead = await _up(pbs)
    text = "x" * 400_000
    command = f"V='{text}'; echo ${{#V}}; echo err >&2; exit 4"
    if wrapped:
        command = f"( {command} )"
    got = await _done(pbs, lead.agent, command, wrapped=wrapped)
    assert (got.rc, got.stdout, got.stderr) == (4, "400000\n", "err\n")
    (args,) = _runs(pbs)
    assert len(json.dumps(args)) < 1000
    d = os.path.dirname(pbs.sched.submitted()[0]["script_path"])
    (name,) = os.listdir(os.path.join(d, "commands"))
    path = os.path.join(d, "commands", name)
    assert args["command"] == f". {path}" and os.stat(path).st_mode & 0o777 == 0o600
    with open(path) as fh:
        assert fh.read() == command
    await _done(pbs, lead.agent, command, session="s2", request="r2", wrapped=wrapped)
    assert os.listdir(os.path.join(d, "commands")) == [name]          # the same command is the same file


async def test_a_staged_command_keeps_its_sessions_shell(pbs):
    lead = await _up(pbs)
    await _done(pbs, lead.agent, f"cd /; export KEPT=yes # {'x' * 300_000}")
    assert (await _done(pbs, lead.agent, 'echo "$KEPT $PWD"', request="r2")).stdout == "yes /\n"


@pytest.mark.parametrize("char", ["x", '"', "\\", "é", "\x01"])
def test_the_longest_command_sent_on_the_exchange_fits_in_one_message(char):
    """Its HTTP server takes 1 MiB (aiohttp's own limit), whatever the command is made of. The message is built as the
    exchange's client builds it."""
    from academy.identifier import AgentId, UserId
    from academy.message import ActionRequest, Message
    from academy.serialize import SerializationStrategy

    n = 1
    while node_job._wire(char * (n + 1000)) <= node_job.INLINE_BYTES:
        n += 1000
    args = {"session": "s" * 64, "command": char * n, "request": "r" * 64, "wrapped": True, "separate": True,
            "result": "/scratch/" + "p" * 3000}
    msg = Message.create(src=UserId.new(), dest=AgentId.new(), label=uuid.uuid4(),
                         body=ActionRequest(action="call", pargs=("run", json.dumps(args)), kargs={},
                                            serialization=SerializationStrategy.JSON))
    assert len(json.dumps({"message": msg.model_dump_json()})) < 1024 ** 2


async def test_a_command_that_could_not_be_staged_was_not_run(pbs, quick, monkeypatch):
    lead = await _up(pbs)
    long = "true # " + "x" * 300_000
    d = os.path.dirname(pbs.sched.submitted()[0]["script_path"])
    with open(os.path.join(d, "commands"), "w"):
        pass                                                          # a file where the directory would be
    got = await node_job.run(pbs.app, lead.agent, long, job_id=JOB, session="s1", request="r1")
    assert isinstance(got, node_job.Declined) and got.reason == "not_staged"

    def silent(app, shape):
        raise TimeoutError("the login node did not answer")

    monkeypatch.setattr(warmth, "_runner_for", silent)
    with pytest.raises(node_job.NoAnswer):
        await node_job.run(pbs.app, lead.agent, long, job_id=JOB, session="s1", request="r1")
    assert _runs(pbs) == []


# ---- the node program laid down, whatever the stewards' flag ---------------------------------------------------------

@pytest.mark.parametrize("on", [False, True])
async def test_the_program_its_credential_and_a_mailbox_are_ready_whatever_the_stewards_flag(w, on):
    w.app.stewards = on
    got = await stewards.make_ready(w.app, walltime_s=HOUR)
    assert (got.state, got.why) == ("ready", "") and w.exchange.box_kinds == {got.mailbox: "job"}
    assert (counterpart_dir(w) / "credential").read_text() == XCHG + "\n"
    assert (counterpart_dir(w) / "node-python").exists()
    assert not any(XCHG in c for c in w.login.commands)
    assert ledger_of(w.app).open_steward_records(EID) == []           # it is nobody's steward
    again = await stewards.make_ready(w.app, walltime_s=HOUR)
    assert again.state == "ready" and again.mailbox != got.mailbox    # each job has a mailbox of its own
    assert [f[0] for f in w.login.functions].count("lay_down") == 1   # installed once


async def test_without_the_users_consent_nothing_is_laid_down(pbs, monkeypatch):
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: None)
    got = await stewards.make_ready(pbs.app, walltime_s=HOUR)
    assert (got.state, got.mailbox) == ("no_consent", None) and got.why
    assert pbs.login.commands == [] and pbs.login.functions == [] and pbs.exchange.boxes == {}
    assert not pbs.app.exchange_asked                                 # stewards are off: the caller says what is missing


@pytest.mark.parametrize(("stands", "state"), [("missing", "no_consent"), ("expired", "no_consent"),
                                               ("other_identity", "no_consent"), ("works", "failed"),
                                               ("unchecked", "failed")])
async def test_a_consent_that_stands_is_not_called_missing(pbs, monkeypatch, stands, state):
    """Globus Auth out of reach for a moment gives nothing either; the user is not to be asked for what they gave."""
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: None)
    pbs.app.exchange_flow = SimpleNamespace()

    async def at(flow, *, check=True):
        assert flow is pbs.app.exchange_flow
        return stands, None

    monkeypatch.setattr(login_gate, "consent_state", at)
    got = await stewards.make_ready(pbs.app, walltime_s=HOUR)
    assert (got.state, got.mailbox) == (state, None)


async def test_a_first_install_still_running_is_said_and_waited_for_by_the_next_ask(pbs, monkeypatch):
    calls, gate = [], asyncio.Event()

    async def slow(app, url, session):   # installed (None) once let
        calls.append(session)
        await gate.wait()

    monkeypatch.setattr(swarm_sched, "install", slow)
    monkeypatch.setattr(stewards, "PLACE_BUDGET_S", 0.3)
    assert (await stewards.make_ready(pbs.app, walltime_s=HOUR)).state == "installing"
    assert pbs.exchange.boxes == {}
    monkeypatch.setattr(stewards, "PLACE_BUDGET_S", 30.0)
    gate.set()
    assert (await stewards.make_ready(pbs.app, walltime_s=HOUR)).state == "ready"
    assert len(calls) == 1


async def test_an_install_that_failed_says_what_it_said(pbs):
    (pbs.home / ".github_needs_proxy").write_text("")                # the stub uv can get no Python
    got = await stewards.make_ready(pbs.app, walltime_s=HOUR)
    assert (got.state, got.mailbox) == ("failed", None) and "python.log" in got.why
    assert not (counterpart_dir(pbs) / "credential").exists() and pbs.exchange.boxes == {}
    (pbs.home / ".github_needs_proxy").unlink()
    assert (await stewards.make_ready(pbs.app, walltime_s=HOUR)).state == "ready"   # and it is tried again


async def test_a_mailbox_the_exchange_did_not_make_is_a_failure(pbs):
    pbs.exchange.mailbox_fails = "the exchange is unreachable"
    got = await stewards.make_ready(pbs.app, walltime_s=HOUR)
    assert (got.state, got.mailbox) == ("failed", None) and "mailbox" in got.why


# ---- its credential, while it is up ----------------------------------------------------------------------------------

async def test_the_credential_is_rewritten_while_a_node_job_is_up_and_not_after(pbs, monkeypatch):
    monkeypatch.setattr(stewards, "_login_up", lambda app, eid: True)
    await _submitted(pbs)
    pbs.app.stewards = False
    warmth._runner_for(pbs.app, "login")
    loc, led = stewards.local(pbs.app), ledger_of(pbs.app)
    assert await stewards.rotate(pbs.app) == "fresh"
    loc.written[EID] = (0.0, 0.0)                                     # due
    assert await stewards.rotate(pbs.app) == "rotated"
    led.update_job(JOB, state="done")
    loc.written[EID] = (0.0, 0.0)
    assert await stewards.rotate(pbs.app) == "none"


@pytest.mark.parametrize(("source", "said", "got"), [
    ("campaign_block", {}, "fresh"), ("submit_job", {}, "none"),
    # the endpoint it was opened on is gone and the facility is connected to under another: the job is still up there
    ("campaign_block", {"endpoint_id": "the endpoint before this one"}, "fresh"),
    ("campaign_block", {"facility": "another facility"}, "none")])
async def test_only_a_node_job_of_this_facility_needs_the_credential(pbs, monkeypatch, source, said, got):
    monkeypatch.setattr(stewards, "_login_up", lambda app, eid: True)
    await stewards.make_ready(pbs.app, walltime_s=HOUR)
    led = _reserve(pbs, source=source)
    led.update_envelope(ENV, **said)
    assert await stewards.rotate(pbs.app) == got


async def test_a_submit_starts_the_rotation_with_stewards_off(pbs, monkeypatch):
    real = stewards.ensure_rotation

    def ensure(app):   # the tests' switch for background loops, on for this one alone
        app.batch_autoloop = True
        try:
            real(app)
        finally:
            app.batch_autoloop = False

    monkeypatch.setattr(stewards, "ensure_rotation", ensure)
    loc = stewards.local(pbs.app)
    pbs.app.stewards = False
    stewards.ensure_rotation(pbs.app)
    assert loc.rotation is None                                       # nothing is up
    await _submitted(pbs)
    loop = loc.rotation
    assert loop is not None
    await asyncio.sleep(0.1)
    assert not loop.done()                                            # its look found the job
    loop.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await loop
