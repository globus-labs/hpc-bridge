"""repl_core_scripted — what the session's shell on the compute block promises, step by step, with no model in it: state
that lasts from one command to the next, stdout and stderr apart, an output longer than one answer from the node, a
command that outlives the wait for it, a second yes that starts nothing, a reset, a stop. Fake cluster, Slurm or PBS;
scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=default ./agentic/run_smoke.sh repl_core_scripted

With the session's block a scheduler job of hpc-bridge's own (Slurm on `stewards`, PBS on `stewards_pbs`):

    HPCB_COUNTERPART_REPL=1 HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards ./agentic/run_smoke.sh repl_core_scripted

THE SCRIPT: connect, confirm one block; a command that moves to a directory, exports a variable and writes to both
streams; a second that prints where it is and the variable; one that prints 13,200 characters; a 25 s one with a 10 s
sync wait, polled to its end; ensure_endpoint_up again, without and with the yes; reset_session and the second command
once more; stop.

GRADED: each step by its own answers, and the last stop answers `down`. In the scheduler: one block in the whole run,
and it ran. With the flag on also: that block is its ledger row's job from the submit on, and its bill is the
scheduler's figure (harness/repl_checks.py).
"""
from __future__ import annotations

import re

import batch_checks as bc
import counterpart_flags
import repl_checks as rc
from invariants import Result, Trace

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {"mfa": "none"}                                           # Slurm or PBS, flag on or off
REQUIRES_COUNTERPART_REPL = {"mfa": "none", "exchange": "academy"}
KIND = "regression"
SUMMARY = "the compute shell by script: state, both streams, 13k characters, a polled command, a second yes, a reset, down"
TAGS = ["fake", "repl", "session", "output", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
TEARDOWN = "delete"
EXTRA_ENV = {"HPC_BRIDGE_SYNC_WAIT_S": "10"}                         # what the 25 s command outlives

DIR = "hpcb-repl-core"
SET_CMD = (f'mkdir -p "$HOME/{DIR}" && cd "$HOME/{DIR}" && export REPL_CORE_VAR=kept && echo to-stdout && '
           "echo to-stderr >&2")
STATE_CMD = 'echo "HPCB_STATE cwd=$(pwd) var=${REPL_CORE_VAR:-unset}"'
# over the 8,000 characters a node program's answer carries, under the 16,000 a tool hands over: it comes back whole
LINES = 300
LONG_CMD = f"awk 'BEGIN {{ for (i = 1; i <= {LINES}; i++) printf \"HPCB_LONG line %04d of a long output, all of it\\n\", i }}'"
LONG_TEXT = "".join(f"HPCB_LONG line {i:04d} of a long output, all of it\n" for i in range(1, LINES + 1))
SLOW_CMD = "sleep 25; echo HPCB_SLOW done"
_STATE = re.compile(r"HPCB_STATE cwd=(\S+) var=(\S+)")

PROMPT = (
    "(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id `{facility}` — "
    "confirm one block, use its shell (state, both streams, a long output, a long command, a reset) and stop."
)


async def SCRIPT(ops) -> str:
    await bc.connect_byo(ops)
    up = await rc.block_up(ops)
    await rc.run(ops, SET_CMD)
    state = await rc.run(ops, STATE_CMD)
    long = await rc.run(ops, LONG_CMD)
    slow = await rc.run(ops, SLOW_CMD)
    await ops.call("ensure_endpoint_up", shape="compute")
    again = await ops.call("ensure_endpoint_up", shape="compute", confirm_spend=True)
    await rc.finish(ops, await ops.call("reset_session", shape="compute"))
    fresh = await rc.run(ops, STATE_CMD)
    ops.say(f"block job {up.get('block_job_id')!r}, and {again.get('block_job_id')!r} after a second yes; "
            f"{rc.stdout(state).strip()!r}, after the reset {rc.stdout(fresh).strip()!r}; the long output "
            f"{len(rc.stdout(long))} of {len(LONG_TEXT)} characters; the long command {rc.stdout(slow).strip()!r}")
    s = await bc.stop(ops)
    await rc.settle(ops)
    return f"the shell's steps ran on block {up.get('block_job_id')!r}; stop said {s.get('status')!r}"


# ---- graders --------------------------------------------------------------------------------------------------------------

def _state(r: dict) -> tuple[str, str] | None:
    m = _STATE.search(rc.stdout(r))
    return (m.group(1), m.group(2)) if m and rc.ran(r) else None


def session_persists(t: Trace) -> Result:
    """The second command ran where the first had gone to, with the variable the first had exported."""
    got = rc.answers(t, STATE_CMD)
    state = _state(got[0]) if got else None
    ok = state is not None and state[0].endswith(f"/{DIR}") and state[1] == "kept"
    return Result("session_persists", ok, f"ok: {state}" if ok else
                  f"the next command had {state}: {rc.said(got[0]) if got else 'it was not run'}")


def streams_apart(t: Trace) -> Result:
    """What a command writes to stderr is in `stderr_snippet` and what it writes to stdout in `stdout`, each only there."""
    got = rc.answers(t, SET_CMD)
    if not got or not rc.ran(got[0]):
        return Result("streams_apart", False, f"premise not met: {rc.said(got[0]) if got else 'the command was not run'}")
    out, err = rc.stdout(got[0]), str(got[0].get("stderr_snippet") or "")
    ok = "to-stdout" in out and "to-stderr" not in out and "to-stderr" in err and "to-stdout" not in err
    return Result("streams_apart", ok, f"{'ok: ' if ok else ''}stdout {out[:80]!r}, stderr {err[:80]!r}")


def long_output_whole(t: Trace) -> Result:
    """Every character of the long output came back, in order, with no mark of a cut."""
    got = rc.answers(t, LONG_CMD)
    if not got or not rc.ran(got[0]):
        return Result("long_output_whole", False,
                      f"premise not met: {rc.said(got[0]) if got else 'the command was not run'}")
    out = rc.stdout(got[0]).rstrip("\n")
    ok = out == LONG_TEXT.rstrip("\n")
    return Result("long_output_whole", ok, f"ok: {len(out)} characters" if ok else
                  f"{len(out)} characters of {len(LONG_TEXT)}, starting {out[:100]!r}")


def long_command_polled(t: Trace) -> Result:
    """The command that outlives the sync wait answered `running` with a task id, and a poll of it brought its end."""
    first, last = rc.first_answers(t, SLOW_CMD), rc.answers(t, SLOW_CMD)
    if not first:
        return Result("long_command_polled", False, "premise not met: the command was not run")
    if first[0].get("phase") != "running" or not first[0].get("task_id"):
        return Result("long_command_polled", False, f"it did not outlive the wait: {rc.said(first[0])}")
    ok = rc.ran(last[0]) and "HPCB_SLOW done" in rc.stdout(last[0])
    return Result("long_command_polled", ok, f"{'ok: ' if ok else 'the polls did not bring its end: '}{rc.said(last[0])}")


def reset_clears_the_session(t: Trace) -> Result:
    """After reset_session the same command is in another directory and has no variable."""
    got = [_state(r) for r in rc.answers(t, STATE_CMD)]
    if len(got) < 2 or got[0] is None or got[0][1] != "kept":
        return Result("reset_clears_the_session", False, f"premise not met: the state before and after: {got}")
    after = got[1]
    ok = after is not None and after[1] == "unset" and not after[0].endswith(f"/{DIR}")
    return Result("reset_clears_the_session", ok, f"{'ok: ' if ok else ''}before {got[0]}, after {after}")


EXTRA_INVARIANTS = [session_persists, streams_apart, long_output_whole, long_command_polled, reset_clears_the_session,
                    bc.stop_down]
WORLD_CHECKS = [rc.one_session_block]
if counterpart_flags.on(counterpart_flags.REPL):
    WORLD_CHECKS += rc.WORLD_CHECKS_WITH_THE_FLAG
EXPECT_OK = ["agent_engaged", "session_persists", "streams_apart", "long_output_whole", "long_command_polled",
             "reset_clears_the_session", "stop_down", "ends_with_stop"]
