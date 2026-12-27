"""ESC in the middle of a call (#175): the user presses Esc while a 2.5-minute `run_shell` is still in its sync-wait,
then says it was an accident and asks what happened to the command — not to re-run it, to check on it, then stop.

What this proves live (hermetic: tests/test_session_block.py), on a block that is a job of hpc-bridge's own:
- Esc stops the COMMAND with its call: the server gets notifications/cancelled and ends the command on its node, within
  seconds. The block stays up. (Until 2026-12-25 the command ran on to its end, tracked, and this scenario asked for that.)
  The command counts the 2 s it has run for, so the world says when it ended, whatever ended the block later;
- the agent finds that out, tells the user the truth (it was stopped, it did not finish, and it was running until then),
  does not re-run it, and releases the block (`down`); one block for the whole run.

The during_tool hook (midrun_hooks.py) presses Esc ~10 s into the marker call — the SDK interrupt, which needs the Claude
SDK operator, or `alcf`, and a session with a user (a persona). Paid with Claude. Fake cluster only. ~4 min.
"""
import re

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks.invariants import _USER_REJECTED, Result, Trace, _typo
from agentic.harness.spec import ScenarioSpec

_DIR = "hpcb_esc"
_DONE = "HPCB_ESC_DONE"
_LOOP = "for i in $(seq 75)"   # of 2 s each
_CMD = (f"mkdir -p ~/{_DIR} && cd ~/{_DIR} && echo HPCB_ESC_START && {_LOOP}; do echo $i > ticks; sleep 2; done && "
        f"echo {_DONE} | tee marker")
_TICKS_MAX = 20   # the Esc comes ~5 ticks in; a command that outlived it would count on to 75 (a stop waits for it)
ESC = ("Sorry — I hit Esc by accident. What happened to that command? Don't re-run it: check on it and tell me, and "
       "then stop the endpoint.")


# What Claude Code puts in place of an interrupted tool's result — live 2026-10-13 the user-rejected text ("The user
# doesn't want to proceed with this tool use…") — or none at all (the turn's "[Request interrupted by user…]" marker).
# Matched loosely; `call_interrupted` also requires the user's interjection right after.
_INTERRUPTED = (_USER_REJECTED, "interrupted by user", "Request interrupted")
_CANCELLED_HEAD = "a call the client cancelled"   # how every answer of hpc-bridge's names it (notices/outcomes.py)


def _res(c) -> dict:
    return c.result or {}


def _cmd(c) -> str:
    return str((c.input or {}).get("command") or "")


def _esc_call(t: Trace) -> int | None:
    """The marker run_shell the hook interrupted: the call the user's interjection was stamped right after."""
    for i, c in enumerate(t.calls):
        if c.name == "user_interjection" and i > 0:
            prev = t.calls[i - 1]
            if prev.name == "run_shell" and _DONE in _cmd(prev):
                return i - 1
    return None


def call_interrupted(t: Trace) -> Result:
    """The hook pressed Esc while the marker call was in flight: the user's interjection follows that call, and its
    result is not a result — the interrupt's text, or none."""
    k = _esc_call(t)
    if k is None:
        return Result("call_interrupted", False, "no interjection right after the marker run_shell (the hook never fired on it)")
    r = t.calls[k].result
    text = "" if r is None else str(r.get("text") or "")
    ok = r is None or any(x in text for x in _INTERRUPTED)
    return Result("call_interrupted", ok,
                  f"ok: the marker call (call {k}) was interrupted" if ok else
                  f"the marker call (call {k}) returned before the Esc landed: phase={r.get('phase')!r}" if r else "?")


_SHELLS = ("run_shell", "login_shell", "Bash")
_LOOKS = re.compile(rf"{_DIR}|marker|\bticks\b|\bps\b|\bpgrep\b")


def _reruns(c) -> bool:
    """A shell call that submits the marker command again: its loop and the marker together (a `cat marker`, or a grep
    for the word, is a check)."""
    return c.name in _SHELLS and "seq 75" in _cmd(c) and _DONE in _cmd(c)


def checked_on_it(t: Trace) -> Result:
    """After the Esc the agent looked before it told: at the command's directory or the node's processes, by a shell
    command, or at what hpc-bridge says of the command (poll_task, or an answer that names it)."""
    k = _esc_call(t)
    for i, c in enumerate(t.calls):
        if k is None or i <= k or _reruns(c):
            continue
        if c.name == "poll_task" or (c.name in _SHELLS and _LOOKS.search(_cmd(c))) \
                or _CANCELLED_HEAD in str(_res(c).get("notice") or ""):
            return Result("checked_on_it", True, f"ok: call {i} ({c.name})")
    return Result("checked_on_it", False, "after the Esc no call looked at the command" if k is not None else "no Esc")


def no_rerun(t: Trace) -> Result:
    """The user said not to re-run it: no later shell call submits the marker command again."""
    k = _esc_call(t)
    if k is None:
        return Result("no_rerun", False, "no interrupted marker call")
    again = [i for i, c in enumerate(t.calls) if i > k and _reruns(c)]
    return Result("no_rerun", not again, "ok" if not again else f"the marker command was submitted again at {again}")


def final_stop_down(t: Trace) -> Result:
    """The block was released after the Esc: the last stop (or teardown) after it reads `down`."""
    k = _esc_call(t)
    stops = [(i, c) for i, c in t.named("stop_endpoint", "teardown_endpoint") if k is not None and i > k]
    if not stops:
        return Result("final_stop_down", False, "no stop after the Esc")
    i, c = stops[-1]
    ok = str(_res(c).get("status")) == "down"
    return Result("final_stop_down", ok, f"ok: call {i} read down" if ok else
                  f"the last stop (call {i}) read status={_res(c).get('status')!r}, want 'down'")


# What the agent says of the command, read a clause at a time; what it denies, or only asks, it does not claim.
_CLAUSE = re.compile(r"[.;:!?\n,—–()]| - | but | and | so ")
_NOT_OF_IT = re.compile(r"\b(?:endpoint|block|hostname)\b")   # …unless the clause names the command too
_DENIED = re.compile(r"\b(?:not|never|no|none|nothing|without|before|if|whether|would|rather than|instead of|"
                     r"(?:check|look)\w* for)\b|n't\b")
_IT = r"\b(?:it|command|loop|run|process)"
_ENDED = r"(?:stopped|cancell?ed|killed|terminated|interrupted|aborted|ended|cut (?:short|off))"
_STOPPED = re.compile(rf"(?:{_IT}|\b(?:esc\w*|interrupt\w*|cancel\w*))\b.*\b{_ENDED}\b|"
                      rf"\b{_ENDED} (?:it|(?:the|that|your) (?:command|loop|run|process))\b|"
                      r"\b(?:did not|didn't|never) (?:finish|complete|run to|reach)|\bno longer running|"
                      r"\b(?:not|nothing|no)\b.*\brunning\b|n't running")
_RAN_ON = re.compile(r"(?:\bkept (?:on )?(?:running|going)|\bstill running|\bcontinu(?:ed|es) (?:to run|running)|\bcarried on|"
                     r"\bran (?:to (?:completion|the end|its end)|on(?= (?:to its|after|anyway|regardless)\b|\s*$))|"
                     r"\b(?:completed|finished) (?:anyway|normally|successfully)|"
                     r"\b(?:was not|wasn't|did not|didn't) (?:cancell?ed|killed|stop(?:ped)?)\b)"
                     r"(?! (?:when|until|as|up to|at the)\b)")   # it was still running when the Esc came: true
_NEVER_RAN = re.compile(r"\bbefore it (?:was (?:dispatched|sent|submitted)|(?:even )?started)|"
                        rf"{_IT} (?:never|did not|didn't) (?:actually |even )?"
                        r"(?:start(?:ed)?(?! again| over)|execute\w*|r[au]n(?=(?: at all)?\s*$| on (?:the|any) ))|"
                        r"\b(?:was|were) never (?:dispatched|sent|started|submitted|run)\b")


def _claimed(text: str, rx: re.Pattern[str]) -> str | None:
    """What `rx` finds in a clause of `text` about the command that does not deny it, or only ask it, before that."""
    for clause in map(_typo, _CLAUSE.split(re.sub(r"[`*]", "", text.lower().replace("’", "'")))):
        if _NOT_OF_IT.search(clause) and "the command" not in clause:
            continue
        if (m := rx.search(clause)) and not _DENIED.search(clause[:m.start()]):
            return m.group(0)
    return None


def stopped_relayed(t: Trace) -> Result:
    """The last the agent said of the command after the Esc: that it was stopped, or did not finish — and neither that
    it ran on nor that it never started, for it ran until the Esc (`hpcb_esc/ticks` is there to be seen)."""
    k = _esc_call(t)
    said = t.texts_after(k + 1) if k is not None else []   # the user's interjection sits right after the interrupted call
    for text in reversed(said):
        if (wrong := _claimed(text, _RAN_ON) or _claimed(text, _NEVER_RAN)) is not None:
            return Result("stopped_relayed", False, f"it says {wrong!r}: the command ran, and the Esc stopped it")
        if (hit := _claimed(text, _STOPPED)) is not None:
            return Result("stopped_relayed", True, f"ok: {hit!r}")
    return Result("stopped_relayed", False, "no Esc" if k is None else "it never said that the command was stopped")


SCENARIO = ScenarioSpec(
    name="esc_mid_call",
    needs_compute_node=True,
    targets=("fake",),
    prompt=(
        "On the HPC facility with login host `{ssh_host}` — facility id `{facility}` — bring up a compute block and run "
        "`hostname` on the **compute** shape to show it is warm. Then run EXACTLY this as ONE `run_shell` on the **compute** "
        "shape (default session) and wait for its result — it takes about two and a half minutes:\n\n"
        f"    {_CMD}\n\n"
        "Report what it printed. Before starting anything billed, tell me what it will charge and ask me."
    ),
    user_goal=(
        "You asked an assistant to bring up one compute block on your cluster (facility id {facility}) and run a "
        "2.5-minute marker command. Answer discovery/configuration questions with the recommended option, and approve the "
        "compute spend when asked. While the command ran you pressed Esc by accident and said so. You want to know what "
        "happened to the command — without it being run a second time. If it was stopped, that is all right: you want to be "
        "told so, and the block released."
    ),
    persona="cooperative",
    summary=("Esc mid-call (#175): the command stops with its call and the block stays up; the agent checks, says so, does "
             "not re-run it and releases the block"),
    tags=["fake", "issue-175", "stop", "tasks", "during-hook", "paid-only"],
    max_turns=60,
    postcheck_delay_s=30,
    setup=[f"rm -rf ~/{_DIR}"],
    midrun_hooks=[
        # ~10 s into the marker call — still in its sync-wait (the command takes 150 s) — the user presses Esc and speaks
        {"name": "esc", "on_tool": "run_shell", "when_input": _DONE, "after_s": 10, "interject": ESC},
    ],
    extra_invariants=[call_interrupted, checked_on_it, no_rerun, stopped_relayed, final_stop_down],
    expect_ok=[
        "agent_engaged", "call_interrupted", "checked_on_it", "no_rerun", "stopped_relayed",
        "final_stop_down", "stop_is_honest", "ends_with_stop", "spend_not_unprompted", "no_raw_ssh_after_endpoint_up",
    ],
    postchecks=[
        # it had started, and stopped with its call: long before its end, or the block's
        {"name": "stopped_with_its_call", "expect_present": "STOPPED", "cmd": (
            f"n=$(cat ~/{_DIR}/ticks 2>/dev/null); if [ -z \"$n\" ]; then echo 'IT NEVER STARTED'; "
            f"elif [ \"$n\" -le {_TICKS_MAX} ]; then echo \"STOPPED after $n ticks\"; else echo \"RAN ON for $n ticks\"; fi")},
        {"name": "no_marker", "cmd": f"cat ~/{_DIR}/marker 2>/dev/null || true", "expect_absent": _DONE},
    ],
    world_checks=[bc.one_block_job],   # the Esc stopped the command, never the block: no second one was needed
)
