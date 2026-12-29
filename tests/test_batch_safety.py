"""Fix PR D of the 2026-12 code review ("batch safety"): SUMMARY.md #15–#17, #25 and #26 (slice 5 C1–C5, E6, S1). Each
is written from its hermetic probe (`probes-slice5/`) and was run red on main at e161b63 first.

- #15 (C1, S1): the batch template's hand-written bash grammar let a row's value run as code in six forms (combined
  interpreter flags, an array assignment, an integer variable). The user's ruling (2026-12-03): a lint and honest
  docs — the template is the agent's own code, as a run_shell command is; the lint refuses the obvious mistakes.
- #16 (C3, E6): the wrapper's stream FIFOs sat at a predictable path in the node's shared TMPDIR and their creation was
  never checked — a planted file swallowed a row's output while the result said 0 bytes. The wrapper's own stderr
  went to /dev/null, so an infrastructure failure was a bare rc 1.
- #17 (C2): a result delivered late (REST after a sleep, a restart) was taken as fresh: the walltime gate believed the
  block had as long left as when the row ENDED, and admitted a row into a block that was ending.
- #25 (C4): after a restart, a non-idempotent row with no task id, absent from the RECORDED task groups, was sent
  again — though a runner rebuilt before the kill may have queued it in a group no record names.
- #26 (C5): a built env linked to the first Python matching X.Y on the login node's PATH (a conda base over a
  uv-managed one), which compute nodes may not have.
"""
from __future__ import annotations

import json
import os
import subprocess
import time
from pathlib import Path

import pytest

from hpc_bridge import row_engine
from tests.support.clocks import batch_clock
from tests.test_batch_phase1 import _BASH, _batch_app, _BatchRunner, _ok_report, _owner, _row_of, _start

# ---- #15 (C1): the template lint --------------------------------------------------------------------------------------

# The probe's six (p_template.py): each was substituted, and a hostile value then ran as code
_C1_TEMPLATES = ["perl -ne {x} /dev/null", "perl -le {x}", "python3 -Ic {x}", "python3 -Sc {x}", "a=( [{x}]=1 )",
                 "declare -i n; n={x}"]


@pytest.mark.parametrize("template", _C1_TEMPLATES)
def test_c1_a_value_in_an_obvious_code_slot_is_refused(template):

    with pytest.raises(row_engine.BatchRefusal):
        row_engine.validate(template, [{"x": "1"}], 10)


@pytest.mark.skipif(_BASH is None, reason="needs bash")
def test_c1_the_probes_hostile_values_run_nothing(tmp_path):
    """The probe's run: each C1 template with a value that touches a marker file if anything evaluates it as code —
    refused, or (where a template is allowed) the marker is never made."""

    m = tmp_path / "PWNED"
    values = [f"BEGIN {{ open(F,'>{m}') }}", f"open(F,'>{m}')", f"open({str(m)!r},'w')", f"open({str(m)!r},'w')",
              f"b[$(touch {m})]", f"b[$(touch {m})]"]
    for template, value in zip(_C1_TEMPLATES, values, strict=True):
        try:
            cmd = row_engine.substitute(template, {"x": value}, 0, {"x", "index"})
        except row_engine.BatchRefusal:
            continue
        script = row_engine._field_exports(row_engine.row_values({"x": value}, 0, {"x"})) + "\n" + cmd
        subprocess.run([_BASH, "-c", script], capture_output=True, text=True, timeout=20, cwd=tmp_path)
        assert not m.exists(), (template, value)


def test_c1_the_lint_says_it_is_no_security_boundary():
    """S1: the module says plainly what the lint is — the obvious mistakes, never a guarantee."""
    doc = " ".join((row_engine.__doc__ or "").split())
    assert "not a security boundary" in doc and "own code" in doc, doc


async def test_c1_the_run_batch_tool_promises_no_more_than_the_lint():
    """The agent reads the tool's description, not the module: it said piping a value into an interpreter is refused
    ("the obvious forms are refused"), which a lint no longer promises."""
    from hpc_bridge import server

    tool = next(t for t in await server.mcp.list_tools() if t.name == "run_batch")
    doc = " ".join((tool.description or "").split())
    assert "a lint refuses the obvious mistakes, but it is not a security boundary" in doc, doc
    assert "The command is your own code, as run_shell's is" in doc, doc


def _refused(template: str) -> str | None:
    """Why the lint refuses `template` (with a row field `x`), or None when it substitutes it."""

    try:
        row_engine.substitute(template, {"x": "v"}, 0, {"x", "index"})
    except row_engine.BatchRefusal as e:
        return str(e)
    return None


# Round 2 (probe p_lint2.py): a script's own options after its path, read as the interpreter's code flag — the regexes
# round 1 widened (`-[A-Za-z]*[eE]`, `-[A-Za-z]*c`) caught `-file`, `-src`, `-config`… — and plain data refused by name
_SCRIPT_OPTIONS = ["python train.py -c {x}", "python3 -u train.py -c {x}", "srun python train.py -c {x}",
                   "mpirun -np 4 python a.py -c {x}", "node server.js -p {x}", "ruby app.rb -e {x}",
                   "perl script.pl -file {x}", "perl script.pl -name {x}", "ruby a.rb -type {x}",
                   "python convert.py -src {x}", "python a.py -nc {x}", "bash run.sh -c {x}", "bash run.sh -config {x}",
                   "bash run.sh -checkpoint {x}", "sh ./run.sh -ncpus {x}", "bash run_model.sh -case {x}",
                   "Rscript analysis.R -e {x}", "python -m pkg.main -c {x}"]
_PLAIN_DATA = ["export OMP_NUM_THREADS={x}; ./a.out", "export CUDA_VISIBLE_DEVICES={x}", "readonly OUT={x}",
               "local_dir={x}; export local_dir", "mapfile -t lines < {x}", "IFS= read -r first < {x}",
               "echo $(grep -c case {x})", "sort {x} > {x}.sorted 2> {x}.err"]


@pytest.mark.parametrize("template", _SCRIPT_OPTIONS + _PLAIN_DATA)
def test_r2_a_scripts_own_options_and_plain_data_are_not_refused(template):
    assert _refused(template) is None


# ...while the interpreter's own code flags stay refused: the C1 forms, an option or its argument before the flag, a
# launcher before the interpreter, the flag attached to its operand, and the evaluating forms of a declaration
_STILL_REFUSED = [*_C1_TEMPLATES, "python3 -u -c {x}", "python3 -W ignore -c {x}", "bash -o pipefail -c {x}",
                  "mpirun -np 4 python -c {x}", "srun bash -lc {x}", "perl -I lib -e {x}", "node --eval {x}",
                  "python3 -c{x}", "python3 -Ic{x}", "perl -e{x}", "perl -ne{x} /dev/null", "ruby -e{x}",
                  "node --eval={x}", "declare -a arr={x}", "declare -n ref={x}", "local -A m={x}", "export {x}",
                  "read {x}", "eval {x}", "source /dev/stdin <<< {x}", "[[ -f {x} ]] && cat {x}",
                  "declare -i n; export n={x}", "cat >&{x}", "cat <&{x}", "echo hi 2>&{x}",
                  "bash 2>/dev/null -c {x}", "python3 > out.log -c {x}"]


@pytest.mark.parametrize("template", _STILL_REFUSED)
def test_r2_the_obvious_code_slots_stay_refused(template):
    assert _refused(template) is not None


def test_r2_a_scripts_option_is_never_named_as_the_interpreters_code():
    """The refusal named the wrong cause: `perl script.pl -file {x}` "as the program `perl -file` runs"."""
    for template in ("perl script.pl -file {x}", "bash run.sh -config {x}"):
        why = _refused(template) or ""
        assert "runs" not in why, (template, why)


@pytest.mark.skipif(_BASH is None, reason="needs bash")
def test_r2_an_attached_code_flags_value_runs_nothing(tmp_path):
    """Probe p_lint2.py (b): `python3 -c{x}` and its kin substituted, and the value ran as code."""
    import shutil


    m = tmp_path / "PWNED"
    for template, value in [("python3 -c{x}", f"open({str(m)!r},'w')"), ("perl -e{x}", f"open(F,'>{m}')")]:
        if shutil.which(template.split()[0]) is None:
            continue
        try:
            cmd = row_engine.substitute(template, {"x": value}, 0, {"x", "index"})
        except row_engine.BatchRefusal:
            continue
        script = row_engine._field_exports(row_engine.row_values({"x": value}, 0, {"x"})) + "\n" + cmd
        subprocess.run([_BASH, "-c", script], capture_output=True, text=True, timeout=20, cwd=tmp_path)
        assert not m.exists(), template


# ---- #16 (C3, E6): the wrapper's stream FIFOs ---------------------------------------------------------------------------

def _node_env(tmp: Path, tmpdir: Path, path: str | None = None) -> dict[str, str]:
    return {"PATH": path or os.environ["PATH"], "HOME": str(tmp), "SLURM_JOB_ID": "101",
            "SLURM_JOB_END_TIME": str(int(time.time()) + 600), "TMPDIR": str(tmpdir)}


def _run_row(tmp: Path, command: str, tmpdir: Path, *, prefix: str = "", path: str | None = None,
             rd: str = "rd"):

    script = row_engine.task_script(command, results_dir=str(tmp / rd), index=0, attempt=1, task_walltime_s=30)
    p = subprocess.run([_BASH, "-c", prefix + script], capture_output=True, text=True, timeout=60,
                       env=_node_env(tmp, tmpdir, path))
    return row_engine.parse_result(p.stdout), script


@pytest.mark.skipif(_BASH is None, reason="needs bash")
def test_c3_a_planted_path_in_the_shared_tmpdir_swallows_no_output(tmp_path):
    """Probe B: another user plants the stream FIFO's path in the node's sticky TMPDIR (a 0666 file the wrapper cannot
    remove; on the old wrapper the pid part of the name guessed). The row's stdout must reach its own result."""
    node_tmp = tmp_path / "nodetmp"
    node_tmp.mkdir()
    planted = node_tmp / "hpcb-4242-0-1.o"
    planted.write_text("")
    planted.chmod(0o666)
    # the old wrapper's names, with the attacker's pid guess; `rm` fails on them as on another user's file

    script = row_engine.task_script("echo secret-output", results_dir=str(tmp_path / "rd"), index=0, attempt=1,
                               task_walltime_s=30).replace("hpcb-$$-", "hpcb-4242-")
    shadow = 'rm() { case "$*" in *hpcb-4242-*) return 1;; *) command rm "$@";; esac; }\n'
    p = subprocess.run([_BASH, "-c", shadow + script], capture_output=True, text=True, timeout=60,
                       env=_node_env(tmp_path, node_tmp))
    rep = row_engine.parse_result(p.stdout)
    assert rep is not None and rep.rc == 0 and rep.tail == "secret-output\n", rep
    assert rep.stdout_bytes == len("secret-output\n") and planted.read_text() == "", (rep, planted.read_text())
    # the FIFOs lived in a private directory of their own, gone with the row
    assert not [x.name for x in node_tmp.iterdir() if x.name.startswith("hpcb.")]


@pytest.mark.skipif(_BASH is None, reason="needs bash")
def test_c3_an_unusable_tmpdir_fails_the_row_naming_why(tmp_path):
    """Probe A: TMPDIR is unusable (a per-job TMPDIR the prolog did not make). The row says so, never a bare rc 1 with
    nothing said — and that it ran nothing (round 2: `ran: false`, `why: tmpdir`, the row back to the backlog)."""

    rep, _script = _run_row(tmp_path, "echo hi", tmp_path / "no-such-dir")
    assert rep is not None and rep.ran is False and rep.why == "tmpdir" and rep.rc == row_engine.NO_SPACE_RC, rep
    assert rep.error and "no-such-dir" in rep.error and "pipes" in rep.error, rep.error


@pytest.mark.skipif(_BASH is None, reason="needs bash")
def test_c3_a_failed_mkfifo_fails_the_row_with_its_own_words(tmp_path):
    bindir = tmp_path / "bin"
    bindir.mkdir()
    (bindir / "mkfifo").write_text("#!/bin/sh\necho 'mkfifo: simulated: Operation not permitted' >&2\nexit 1\n")
    (bindir / "mkfifo").chmod(0o755)
    node_tmp = tmp_path / "nodetmp"
    node_tmp.mkdir()
    rep, _script = _run_row(tmp_path, "echo hi", node_tmp, path=f"{bindir}:{os.environ['PATH']}")
    assert rep is not None and rep.ran is False and rep.why == "tmpdir", rep
    assert rep.error and "simulated: Operation not permitted" in rep.error and "pipes" in rep.error, rep.error
    assert not [x.name for x in node_tmp.iterdir() if x.name.startswith("hpcb.")]   # its private dir went with it


async def test_r2_a_row_whose_pipes_could_not_be_made_goes_back_and_the_batch_pauses_naming_why():
    """Round 2: the row whose TMPDIR could not hold its pipes ran nothing, yet it was settled `failed` and the batch went
    on, sending row after row to the same broken node. As a lock-dir refusal does: back to the backlog, the batch
    paused, the cause named."""
    import base64

    from hpc_bridge import work_queue
    from tests.support.runners import _Res
    from tests.test_batch_sizing_r2 import _app_with, _measure, _run

    app, _rt, runner = _app_with(_measure(cpus=4, workers=5, mem_limit_mb=4000, idle_mb=500))
    out = await _run(app, n=12, cores=1, memory_gb=0.5)
    bid = out.batch_id
    err = "no private directory for the row's output pipes in /scratch/job101: No such file or directory; nothing ran"
    for _ in range(3):
        for cmd, f in list(zip(runner.commands, runner.futures, strict=True)):
            if not f.done():
                idx, att = _row_of(cmd)
                rep = {"index": idx, "attempt": att, "job": "101", "host": "c1", "workers": "5", "remaining_s": 800,
                       "rc": row_engine.NO_SPACE_RC, "why": "tmpdir", "ran": False,
                       "error_b64": base64.b64encode(err.encode()).decode()}
                f.finish(_Res(0, "HPCB_RESULT " + json.dumps(rep) + "\n", ""))
        await work_queue.tick(app, bid)
    c = app.ledger.counts(bid)
    assert not c.get("failed"), c
    b = app.ledger.batch(bid)
    assert b["state"] == "needs_confirmation" and "/scratch/job101" in (b["pause_reason"] or ""), b
    assert "output pipes" in b["pause_reason"], b["pause_reason"]


@pytest.mark.skipif(_BASH is None, reason="needs bash")
def test_r2_a_quiet_failing_row_on_a_node_with_no_ps_carries_no_proc_noise(tmp_path):
    """Probe p_wrapper.py (1): with no `ps`, the row's tree is read from /proc, and a process gone by then made the
    shell print "…/task/<pid>/children: No such file or directory" — which E6 then quoted as the row's reason."""
    node_tmp = tmp_path / "nodetmp"
    node_tmp.mkdir()
    rep, _script = _run_row(tmp_path, "grep -q zzz /dev/null", node_tmp, prefix="ps() { return 127; }\n")
    assert rep is not None and rep.rc == 1, rep
    assert "children" not in (rep.error or "") and "/proc/" not in (rep.error or ""), rep.error


@pytest.mark.skipif(_BASH is None, reason="needs bash")
def test_r2_a_slot_busy_results_end_is_counted_from_when_its_time_left_was_read(tmp_path):
    """Probe p_wrapper.py (2), #17's other half: a row that gave way to a busy slot read the block's time left before
    the claim wait, but `ended` was the moment it wrote its result — after the wait — so `ended + remaining_s`
    overstated the block's end by the claim wait (CLAIM_WAIT_S, 60 s: twice MARGIN_S)."""

    node_tmp = tmp_path / "nodetmp"
    node_tmp.mkdir()
    end = int(time.time()) + 600
    env = {**_node_env(tmp_path, node_tmp), "SLURM_JOB_END_TIME": str(end)}
    lockdir = node_tmp / f"hpcb-slots-{os.getuid()}-101tk"
    pre = f"mkdir -p -m 700 {lockdir}/cpu-0.d; echo $$ > {lockdir}/cpu-0.d/pid\nflock() {{ return 1; }}\n"
    slot = row_engine.Slot(cores=1, cpu_ids=(0,), claim_wait_s=2, token="tk")
    script = row_engine.task_script("true", results_dir=str(tmp_path / "rd"), index=0, attempt=1, task_walltime_s=30,
                               slot=slot)
    p = subprocess.run([_BASH, "-c", pre + script], capture_output=True, text=True, timeout=60, env=env)
    rep = row_engine.parse_result(p.stdout)
    assert rep is not None and rep.slot_busy and rep.remaining_s is not None and rep.ended is not None, p.stdout
    assert rep.ended + rep.remaining_s <= end, (rep.ended + rep.remaining_s - end, rep)


@pytest.mark.skipif(_BASH is None, reason="needs bash")
def test_e6_a_result_that_says_nothing_quotes_the_wrappers_own_stderr(tmp_path):
    """E6: a row that failed with no output and no reason quotes the tail of the wrapper's own stderr (kept in the
    attempt directory, never /dev/null). Here the stream readers' `tail` (`gnutail` where the node has it: Ubuntu) fails on
    the node, saying why on stderr."""
    bindir = tmp_path / "bin"
    bindir.mkdir()
    real = next(p for p in ("/usr/bin/tail", "/bin/tail") if os.path.exists(p))
    for name in ("tail", "gnutail"):
        (bindir / name).write_text("#!/bin/sh\nif [ $# -eq 2 ]; then cat >/dev/null; echo 'tail: simulated failure' >&2; "
                                   f"exit 1; fi\nexec {real} \"$@\"\n")
        (bindir / name).chmod(0o755)
    node_tmp = tmp_path / "nodetmp"
    node_tmp.mkdir()
    rep, _script = _run_row(tmp_path, "exit 3", node_tmp, path=f"{bindir}:{os.environ['PATH']}")
    assert rep is not None and rep.rc == 3 and rep.tail == "" and rep.stderr_tail == "", rep
    assert rep.error and "tail: simulated failure" in rep.error, rep.error


@pytest.mark.skipif(_BASH is None, reason="needs bash")
@pytest.mark.parametrize("command", ["exit 3", "sleep 1; exit 3"])
def test_e6_a_quiet_failing_row_carries_no_wrapper_noise(tmp_path, command):
    """The wrapper's stderr file holds only real failures: a row that fails quietly on a healthy node says nothing
    more than its rc (no `cat: .why`, no `kill: No such process`)."""
    node_tmp = tmp_path / "nodetmp"
    node_tmp.mkdir()
    rep, _script = _run_row(tmp_path, command, node_tmp)
    assert rep is not None and rep.rc == 3 and rep.error is None, rep
    err = next((tmp_path / "rd").glob("tasks/0/attempt-1/.wrapper.err"))
    assert err.read_text() == "", err.read_text()


@pytest.mark.slow
@pytest.mark.skipif(_BASH is None, reason="needs bash")
def test_e6_bashs_own_words_at_the_launch_still_reach_the_result(tmp_path):
    """The launch's stderr is set aside for bash's job-control chatter (E6's noise, kept out), but bash's own words
    there (`$0: …`) are the wrapper's and reach the result: here the command's stdout stream cannot be opened (a
    directory where its FIFO should be, by a `mkfifo` shadowed for the test), so its error ends with bash's line."""
    node_tmp = tmp_path / "nodetmp"
    node_tmp.mkdir()
    shadow = ('mkfifo() { for __x in "$@"; do case "$__x" in *.o) mkdir "$__x";; '
              '*) command mkfifo "$__x" || return;; esac; done; }\n')
    rep, _script = _run_row(tmp_path, "exit 3", node_tmp, prefix=shadow)
    assert rep is not None and rep.rc == 1, rep
    assert rep.error and rep.error.rstrip().endswith("/s.o: Is a directory"), rep.error


# ---- #17 (C2): a late result ----------------------------------------------------------------------------------------

async def test_c2_a_late_result_never_overstates_the_blocks_remaining_walltime():
    """Probe e3: a result 850 s old said remaining_s=900 (measured when its row ENDED). The block has ~50 s left, under
    task_walltime_s 60 + the 30 s margin: the gate must not believe 900 s, and admits nothing."""
    from hpc_bridge import work_queue
    from tests.support.runners import _Res

    app, _rt, runner = await _batch_app(workers=2)          # capacity 1: one row at a time
    out = await _start(app, n=3, walltime=60.0)
    now = time.time()
    rep = {"index": 0, "attempt": 1, "rc": 0, "tail": "", "stderr_tail": "", "stdout_path": "/x", "stdout_bytes": 0,
           "truncated": False, "job": "101", "host": "c1", "workers": 2, "remaining_s": 900,
           "started": int(now) - 860, "ended": int(now) - 850}
    runner.futures[0].finish(_Res(0, "HPCB_RESULT " + json.dumps(rep) + "\n", ""))
    sent_before = len(runner.futures)
    await work_queue.tick(app, out.batch_id)
    run = app.batches[out.batch_id]
    assert run.backend.remaining() is not None and run.backend.remaining() < 60, run.backend.remaining()
    assert len(runner.futures) == sent_before, "a row was admitted into a block that is ending"


async def test_c2_a_fresh_result_still_admits_and_a_worker_clock_ahead_adds_no_time():
    """The rule never understates a fresh result, and a worker clock ahead of ours (`ended` in our future) is read as
    now — never as extra walltime."""
    from hpc_bridge import work_queue
    from tests.support.runners import _Res

    app, _rt, runner = await _batch_app(workers=2)
    out = await _start(app, n=3, walltime=60.0)
    now = time.time()
    rep = {"index": 0, "attempt": 1, "rc": 0, "tail": "", "stderr_tail": "", "stdout_path": "/x", "stdout_bytes": 0,
           "truncated": False, "job": "101", "host": "c1", "workers": 2, "remaining_s": 900,
           "started": int(now) + 290, "ended": int(now) + 300}
    runner.futures[0].finish(_Res(0, "HPCB_RESULT " + json.dumps(rep) + "\n", ""))
    sent_before = len(runner.futures)
    await work_queue.tick(app, out.batch_id)
    left = app.batches[out.batch_id].backend.remaining()
    assert left is not None and 890 <= left <= 900, left
    assert len(runner.futures) == sent_before + 1                    # the next row went out


def test_c2_the_result_line_carries_when_it_was_written():

    rep = row_engine.parse_result('HPCB_RESULT {"index": 0, "attempt": 1, "rc": 0, "remaining_s": 60, "ended": 1700000000}')
    assert rep is not None and rep.ended == 1700000000.0


@pytest.mark.skipif(_BASH is None, reason="needs bash")
def test_c2_every_result_the_wrapper_prints_says_when(tmp_path):
    """Early results too (a duplicate, no space, a failure before the command) carry `ended`: no result is fresh by
    default."""
    node_tmp = tmp_path / "nodetmp"
    node_tmp.mkdir()
    rep, _ = _run_row(tmp_path, "true", node_tmp)
    dup, _ = _run_row(tmp_path, "true", node_tmp)                     # the same attempt again: a duplicate
    for r in (rep, dup):
        assert r is not None and r.ended is not None and abs(r.ended - time.time()) < 120, r
    assert dup is not None and dup.duplicate


# ---- #25 (C4): never sent again on absence alone ------------------------------------------------------------------------

async def test_c4_a_non_idempotent_row_in_an_unrecorded_group_never_runs_twice():
    """Probe e4: a runner rebuilt mid-batch mints a NEW task group at its first submit, recorded only at the next pass.
    The server dies in between: row 2's task is in G2, which no record names. After the restart row 2 must not go
    back to the backlog (a non-idempotent row whose fate is unknown is never sent again on absence alone)."""
    from hpc_bridge import server, work_queue
    from hpc_bridge.ledger import Ledger, Owner

    app, _rt, r1 = await _batch_app(workers=3)                         # capacity 2
    out = await _start(app, n=4, idempotent=False)                    # rows 0, 1 out on runner 1 (group G1)
    await work_queue.tick(app, out.batch_id)                               # G1 on the record
    r2 = _BatchRunner(canary=None)                                    # the rebuilt runner: group G2
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: r2
    app.batches[out.batch_id].backend.runner = None                           # as _runner_broken leaves it
    r1.futures[0].finish(_ok_report(0))
    await work_queue.tick(app, out.batch_id)                               # row 0 settles; row 2 goes out on runner 2
    assert len(r2.futures) == 1, len(r2.futures)
    tid = r2.futures[0].task_id                                       # the service has it, in G2 ...
    app.ledger._con.execute("update task set task_id = null where batch_id = ? and idx = 2", (out.batch_id,))
    groups = app.ledger.task_groups(out.batch_id)                     # ... and the server dies before its next pass
    assert r2.task_group_id not in groups
    app.ledger.close()

    app2, rt2, r3 = await _batch_app(workers=3)
    r3.rest = {tid: ("success", _ok_report(2, attempt=1))}            # row 2 ran: its result is at the service
    app2.batch_owner = _owner(pid=os.getpid() + 100_000, host=Owner.here().host)
    app2.ledger = Ledger.open()
    app2.ledger.pid_alive = lambda pid: pid != os.getpid()
    app2.ledger.lease_stale_s = 0.0
    rt2.runner = r3
    st = await server._status(app2, out.batch_id, detail="page")
    row2 = next(r for r in st.results if r.index == 2)
    assert row2.state != "backlog", "a non-idempotent row whose task may have run was sent back to the backlog"
    # settled at once, terminal: its fate cannot be known (its task id is nowhere), and it holds nothing
    assert row2.state == "lost", row2.state
    evidence = app2.ledger.task(out.batch_id, 2)["evidence"] or ""
    assert "not idempotent" in evidence and "may have run" in evidence, evidence


async def test_c4_a_non_idempotent_row_of_unknown_fate_never_strands_its_batch(monkeypatch):
    """Round 2's blocker (probe test_p_c4_strand.py): the row #25 kept in flight was presumed lost — a state that holds
    a slot, which nothing could settle (no task id to pull, no group naming it) — so the batch said `admitting` an hour
    and a day later, and never finished. Settled lost, the batch ends once its other rows do."""
    from hpc_bridge import server, work_queue
    from hpc_bridge.ledger import Ledger, Owner

    app, _rt, r1 = await _batch_app(workers=3)                         # capacity 2
    out = await _start(app, n=4, idempotent=False)
    await work_queue.tick(app, out.batch_id)
    r2 = _BatchRunner(canary=None)                                     # a rebuilt runner: a group no record names
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: r2
    app.batches[out.batch_id].backend.runner = None
    r1.futures[0].finish(_ok_report(0))
    await work_queue.tick(app, out.batch_id)
    tid1 = r1.futures[1].task_id
    app.ledger._con.execute("update task set task_id = null where batch_id = ? and idx = 2", (out.batch_id,))
    app.ledger.close()

    app2, rt2, r3 = await _batch_app(workers=3)
    r3.rest = {tid1: ("success", _ok_report(1, attempt=1))}
    app2.batch_owner = _owner(pid=os.getpid() + 100_000, host=Owner.here().host)
    app2.ledger = Ledger.open()
    app2.ledger.pid_alive = lambda pid: pid != os.getpid()
    app2.ledger.lease_stale_s = 0.0
    rt2.runner = r3
    await server._status(app2, out.batch_id, detail="page")
    assert (await server._run_batch(app2, batch_id=out.batch_id, confirm_spend=True)).phase == "admitting"
    for _ in range(4):                                                 # row 3 goes out and finishes
        await work_queue.tick(app2, out.batch_id)
        for f in r3.futures:
            if not f.done():
                f.finish(_ok_report(3))
        await work_queue.tick(app2, out.batch_id)
    real = work_queue._now
    batch_clock(monkeypatch, lambda: real() + 3600)          # an hour on: presumed, had it stayed in flight
    for _ in range(3):
        await work_queue.tick(app2, out.batch_id)
    st = await server._status(app2, out.batch_id, detail="page")
    assert {r.index: r.state for r in st.results} == {0: "done", 1: "done", 2: "lost", 3: "done"}, st.results
    assert st.phase == "done", st.phase


async def test_c4_an_idempotent_row_absent_from_every_group_is_still_sent_again():
    """The other half of the rule: an idempotent row with no task in any recorded group goes back to the backlog."""
    from hpc_bridge import server, work_queue
    from tests.test_batch_phase1 import _restart

    app, _rt, runner = await _batch_app(workers=4)                    # capacity 3
    out = await _start(app, n=6, idempotent=True)
    runner.futures[0].finish(_ok_report(0))
    await work_queue.tick(app, out.batch_id)                               # the group id is on the record
    app.ledger._con.execute("update task set task_id = null where batch_id = ? and idx = 2", (out.batch_id,))
    runner.group_tasks.remove(runner.futures[2].task_id)               # row 2 never reached the service
    app2, _rt2, runner2 = await _restart(app, workers=4)
    runner2.group_tasks = list(runner.group_tasks)
    runner2.task_group_id = runner.task_group_id
    st = await server._status(app2, out.batch_id, detail="page")
    assert {r.index: r.state for r in st.results}[2] == "backlog"


@pytest.mark.skipif(_BASH is None, reason="needs bash")
@pytest.mark.parametrize("idempotent", [False, True])
async def test_c4_a_campaign_chunk_absent_from_every_recorded_group(tmp_path, idempotent):
    """The same rule for a campaign's pool (work_queue._never_answered): after a restart, a chunk whose task id the dead server
    never recorded, absent from every RECORDED task group, went back to the backlog whatever the batch's idempotency —
    though its task may be in a group no record names (a pool runner rebuilt after a failed send mints a new one). A
    non-idempotent chunk is never sent again on absence alone; an idempotent one still is."""
    from hpc_bridge import server
    from tests.support.facility_pool import _new_app, _opened, _pool_runners, _rows, _sent, facility_world
    from tests.test_campaign_phase3a_r1 import _late

    world = _late(facility_world(tmp_path))
    c = (await _opened(world.app)).campaign
    b = await _rows(world.app, c.campaign_id, 2, idempotent=idempotent)   # one row a chunk, two chunks
    first = _pool_runners(world, c.token)[0]
    first.run_queued(world)                                  # both ran; the server died before it saw their ids
    first.group_tasks.remove(first.futures[1].task_id)       # the second's task is in a group no record names
    world.app.ledger._con.execute("update task set admitted_at = admitted_at - 31")   # (sent a while ago: it is no news)
    w2 = _late(_new_app(world))
    sent = _sent(world)
    yes = await server._open_campaign(w2.app, campaign_id=c.campaign_id, confirm_spend=True)
    assert yes.phase == "open", yes
    rows = {int(t["idx"]): t for t in w2.app.ledger.tasks(b.batch_id)}
    assert rows[0]["state"] == "done", rows[0]
    if idempotent:
        assert _sent(world) > sent, "an idempotent chunk absent from every group was not sent again"
    else:
        assert _sent(world) == sent, "a non-idempotent chunk whose task may have run was sent again"
        assert rows[1]["state"] == "lost" and "not idempotent" in (rows[1].get("evidence") or ""), rows[1]


# ---- #26 (C5): a built env's Python -----------------------------------------------------------------------------------

def test_c5_a_built_env_uses_a_uv_managed_python_only(tmp_path):
    """The env links to a uv-managed Python (under $HOME, on the shared filesystem), never the first X.Y on the login
    node's PATH (a conda base, a module's, /usr/bin's)."""
    from tests.test_block_envs import PY, _built, _uv

    _spec, _key, _root, b, p = _built(tmp_path)
    assert p.returncode == 0 and b is not None and b.ok, (p.stdout, p.stderr)
    venv = next(c["argv"] for c in _uv(tmp_path) if c["argv"][:1] == ["venv"])
    assert venv[venv.index("--python") + 1] == PY
    assert "--python-preference" in venv and venv[venv.index("--python-preference") + 1] == "only-managed", venv


@pytest.mark.skipif(_BASH is None, reason="needs bash")
@pytest.mark.parametrize("var", ["UV_MANAGED_PYTHON", "UV_NO_MANAGED_PYTHON"])
def test_r2_a_login_node_that_sets_uvs_managed_python_variable_still_builds(tmp_path, var):
    """Round 2: uv refuses `--python-preference` beside UV_MANAGED_PYTHON or UV_NO_MANAGED_PYTHON, so a login node that
    sets either refused every env build. The venv step runs without them."""
    from tests.test_block_envs import _built

    wrap = tmp_path / "uvwrap"
    wrap.mkdir()
    (wrap / "uv").write_text(
        "#!/bin/sh\n"
        'if [ -n "${UV_MANAGED_PYTHON+x}${UV_NO_MANAGED_PYTHON+x}" ]; then for a in "$@"; do\n'
        '  [ "$a" = --python-preference ] && { echo "error: --python-preference conflicts with the environment" >&2;'
        " exit 2; }\ndone; fi\n"
        f'exec {tmp_path / "uvbin" / "uv"} "$@"\n')
    (wrap / "uv").chmod(0o755)
    _spec, _key, _root, b, p = _built(tmp_path, PATH=f"{wrap}:{tmp_path / 'uvbin'}:{os.environ['PATH']}", **{var: "1"})
    assert p.returncode == 0 and b is not None and b.ok, (p.stdout, p.stderr)
