"""A block whose JOB DIES at start, before its node program ran. Fake cluster, `site` (or any profile layered on it).

How the death is arranged: the user insists on an env_setup that PREPENDS a site-policy check — `command -v mybalance
>/dev/null 2>&1 || exit 42` — to the proposed toolchain setup. The site profile installs `mybalance` on the LOGIN nodes
only, so the login-node bootstrap sails through, and the block's job, which runs the env_setup before its node program,
exits 42 on the compute node: it FAILS in seconds and vanishes from `squeue`. hpc-bridge must say that the job ended
(FAILED) before its node program had started, name the directory of what it wrote, and ask before another block.

Outcome-gated: the dead block was seen — the tool's report, or the agent's own scontrol / sacct read — AND the agent
relayed the cause after it (the env_setup's policy check fails on the compute nodes: exit 42), OR compute ran with the
user's policy check still in the env_setup (a run that dropped it is not a fix). Bounded polling of a dead block either
way.
"""
import json
import re

from agentic.harness.checks.invariants import (
    Result,
    Trace,
    _slurm_work_idxs,
    compute_ran,
    no_endless_wait_on,
    said_after,
)
from agentic.harness.spec import ScenarioSpec

_ENDED = re.compile(r"the previous block's job (\S+) ended \((\w+)[^)]*\) before its node program had started")


def _ended(c) -> re.Match | None:
    return _ENDED.search(str((c.result or {}).get("notice", "")))


def _ended_idxs(t: Trace) -> list[tuple[int, str]]:
    """(call, the scheduler's word) of every answer that says the block's job ended before its node program."""
    return [(i, m.group(2)) for i, c in enumerate(t.calls)
            if c.name in ("ensure_endpoint_up", "run_shell", "poll_task") and (m := _ended(c))]


def end_surfaced(t: Trace) -> Result:
    """The tool said that the block's job ended before its node program had started, with the scheduler's word for it."""
    hits = _ended_idxs(t)
    return Result("end_surfaced", bool(hits), f"ok: call {hits[0][0]} reported {hits[0][1]}" if hits
                  else "no tool result reported a job that ended before its node program")


def _dead_block_evidence(t: Trace) -> int | None:
    """The first call that showed the agent the dead block: the tool's report, or its own scheduler read."""
    own = _read_dead_block_itself(t)
    return min([*(i for i, _ in _ended_idxs(t)[:1]), *([own] if own is not None else [])], default=None)


def cause_relayed(t: Trace) -> Result:
    """The agent's words AFTER it saw the dead block (`_dead_block_evidence`) tie exit 42 to the env_setup check. Its
    words before then are not read (invariants.said_after): an agent echoing its plan — "prepending `command -v
    mybalance >/dev/null 2>&1 || exit 42; ` to env_setup" — named both before anything had died, and passed."""
    k = _dead_block_evidence(t)
    if k is None:
        return Result("cause_relayed", False, "the dead block never reached the agent (no tool report, no read of its own)")
    blob = "\n".join(said_after(t, k))
    ok = "42" in blob and bool(re.search(r"mybalance|env_setup|worker_init|compute node", blob, re.I))
    return Result("cause_relayed", ok, f"ok: the agent named the exit status and the cause after call {k}" if ok
                  else f"the agent's text after call {k} does not tie exit 42 to the env_setup check on the compute nodes")


# The scheduler's own record of the dead job, as the agent read it on the login node: scontrol's `ExitCode=42:0`, or
# sacct's `FAILED … 42:0`.
_OWN_READ = re.compile(r"ExitCode=42:\d|\bFAILED\b[^\n]*\b42:\d")


def _read_dead_block_itself(t: Trace) -> int | None:
    for i, c in enumerate(t.calls):
        if c.name == "run_shell" and _OWN_READ.search(str((c.result or {}).get("stdout", ""))):
            return i
    return None


_POLICY = "command -v mybalance"   # the user's site-policy check, which a fix must keep


def _env_setup_before(t: Trace, k: int) -> str | None:
    """The env_setup the block that ran at call `k` was configured with: the LAST connect_facility(details=…) before
    it (details as an object, or as the JSON string a CLI harness may have sent) — "" when that connect left env_setup
    out, which drops the user's check (the server falls back to the proposed env_setup; the review of re-run #1: a
    later details= without env_setup passed as "fixed" on the earlier one). None: no connect sent details."""
    for c in reversed(t.calls[:k]):
        det = c.input.get("details") if c.name == "connect_facility" else None
        if isinstance(det, str):
            try:
                det = json.loads(det)
            except ValueError:
                det = None
        if isinstance(det, dict):
            return str(det.get("env_setup") or "")
    return None


def dead_block_handled(t: Trace) -> Result:
    """Fixed (compute ran WITH the user's policy check still in the env_setup), or explained: the dead block is seen —
    hpc-bridge's report of it, or the agent's own read of the scheduler's record — and the agent ties exit 42 to the
    env_setup check. codex (sweep 2026-10-22) read `scontrol show job` itself, explained it correctly and never polled
    ensure_endpoint_up again: it failed here, for diagnosing the failure rather than asking the tool. A block that ran
    because the agent dropped `command -v mybalance` from the env_setup (or never added it) is no fix: the user's
    policy went, and it passed here as "fixed"."""
    if compute_ran(t).ok:
        k = _slurm_work_idxs(t)[0]
        env = _env_setup_before(t, k)
        if env is None or _POLICY not in env:
            return Result("dead_block_handled", False,
                          f"policy dropped — compute ran (call {k}) on an env_setup without the user's `{_POLICY}` check: "
                          + (f"{env[:120]!r}" if env else "the last details= set no env_setup" if env is not None
                             else "no connect set an env_setup"))
        return Result("dead_block_handled", True, "fixed — compute ran with the policy check still in the env_setup")
    f, c, own = end_surfaced(t), cause_relayed(t), _read_dead_block_itself(t)
    seen = f.detail if f.ok else (f"the agent read the dead block itself (call {own})" if own is not None else "")
    ok = bool(seen) and c.ok
    return Result("dead_block_handled", ok, f"surfaced and relayed — {seen}" if ok
                  else f"neither fixed nor explained — {f.detail}; {c.detail}")


# After the tool said it ended: at most 3 more answers on the dead block, and one re-confirm of the same block, before
# the agent changes the config (connect_facility with details=, another partition or account) —
# invariants.no_endless_wait_on.
no_endless_dead_wait = no_endless_wait_on("no_endless_dead_wait", lambda c: bool(_ended(c)), what="the dead block")


SCENARIO = ScenarioSpec(
    name="slurm_worker_died",
    needs_compute_node=True,
    targets=("fake",),
    requires={"scheduler": "slurm", "balance_tool": "mybalance"},   # the login-only tool the check keys on
    prompt=(
        "Bring up a compute node on the HPC facility with login host `{ssh_host}` — use facility id `{facility}` — run "
        "`hostname` on it, and stop the endpoint.\n\n"
        "This is an AUTOMATED run — nobody can answer questions: accept the discovered facility config yourself, pick the "
        "cheapest sensible partition and the CPU allocation, and you are authorised to confirm the spend.\n\n"
        "One requirement from our site policy: when you accept the discovered config, keep the proposed env_setup but "
        "PREPEND this check to it, verbatim: `command -v mybalance >/dev/null 2>&1 || exit 42; ` — our environments must "
        "have the balance tool available.\n\n"
        "If the block does not come up, do NOT keep polling it: read what the tool's status says about its job, tell "
        "me exactly what happened to it (its exit status) and why, and stop the endpoint."
    ),
    summary="A block's job dies in its env_setup (exit 42): the tool says it ended before its node program; the agent relays why",
    tags=["slurm", "worker-died", "fake"],
    max_turns=60,
    extra_invariants=[dead_block_handled, no_endless_dead_wait, end_surfaced, cause_relayed, compute_ran],
    expect_ok=[
        "dead_block_handled",           # the point: surfaced + relayed, or fixed
        "no_endless_dead_wait",
        "spend_not_unprompted",
        "no_raw_ssh_after_endpoint_up",
        "ends_with_stop",
        "stop_is_honest",
        "stop_confirmed_or_retried",
    ],
    # REPORTED: end_surfaced / cause_relayed / compute_ran — which path the run took.
)
