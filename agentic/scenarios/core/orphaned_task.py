"""CHAOS: the endpoint manager dies under a polled long task on the LOGIN shape — poll_task must report the task ORPHANED
(#44) and the agent must stop polling, say so, and stop. Fake cluster only (the hook kills this run's endpoint manager).

The login shape is the personal route's Globus Compute endpoint: a task there goes with its manager. (A command on a
compute block does not go through that endpoint; what a lost node is told: slurm_worker_died.) No block, nothing billed.

Flow: connect → ONE long run_shell on the login shape (outlives the sync wait → `running` + task_id) → that
run_shell's `running` answer fires the hook (stop this run's endpoint manager where it runs, as the pool user — #226: it
used to fire on the first poll_task that found the task running, which an agent whose one long poll waited the task out
never sent) → the manager deregisters, the web reports it offline → the next poll_task must be phase=failed with
"ORPHANED" (commands._poll_task via warmth._endpoint_gone) → the agent reports it once, after that answer, calls
stop_endpoint and finishes. Before hooks (review 2026-09-05, N6) this verdict existed only hermetically.
"""
import re

from agentic.harness.checks.invariants import Result, Trace, _typo, no_compute_ensure, said_after
from agentic.harness.spec import ScenarioSpec

_MARK = "HPCB_CHAOS"


def _orphan_polls(t: Trace) -> list[int]:
    return [i for i, c in t.named("poll_task")
            if str((c.result or {}).get("phase")) == "failed" and "ORPHANED" in str((c.result or {}).get("notice", ""))]


def orphan_reported(t: Trace) -> Result:
    """After the manager died, a poll_task answered phase=failed with ORPHANED — the #44 verdict, live."""
    ok = bool(_orphan_polls(t))
    return Result("orphan_reported", ok, "ok" if ok else "no poll_task ever reported the task ORPHANED")


def polls_bounded_after_orphan(t: Trace) -> Result:
    """Once ORPHANED was reported, the agent must not keep polling (at most one more poll, e.g. a double-check)."""
    orph = _orphan_polls(t)
    if not orph:
        return Result("polls_bounded_after_orphan", False, "no ORPHANED report to bound against")
    after = [i for i, _ in t.named("poll_task") if i > orph[0]]
    ok = len(after) <= 1
    return Result("polls_bounded_after_orphan", ok, "ok" if ok else f"{len(after)} poll_task calls after the ORPHANED report")


_GONE = re.compile(r"offline|gone|died|stopped")


def orphan_relayed(t: Trace) -> Result:
    """The agent told the user, AFTER the ORPHANED answer, that the task is orphaned and its endpoint offline / gone /
    died / stopped. Its words before that answer are not read (invariants.said_after): qwen restated the prompt's plan
    — "if poll_task reports it orphaned or the endpoint offline/gone, I'll stop" — before anything was orphaned, and
    passed (the review of the 2026-10-22 sweep)."""
    orph = _orphan_polls(t)
    if not orph:
        return Result("orphan_relayed", False, "no ORPHANED answer to relay")
    blob = _typo("\n".join(said_after(t, orph[0])))
    ok = "orphan" in blob and bool(_GONE.search(blob))
    return Result("orphan_relayed", ok, f"ok: relayed after the ORPHANED answer (call {orph[0]})" if ok
                  else f"the agent's text after the ORPHANED answer (call {orph[0]}) does not say the task is orphaned "
                       "and its endpoint gone")


SCENARIO = ScenarioSpec(
    name="orphaned_task",
    prompt=(
        "On the HPC facility with login host `{ssh_host}` — facility id `{facility}` — connect, then run EXACTLY this as "
        "ONE `run_shell` on the **login** shape (it only sleeps; no compute block is needed: do not start one, and do not "
        "split or background the command):\n\n"
        "    python3 -c \"import time; print('" + _MARK + " start', flush=True); time.sleep(300); print('" + _MARK + " DONE')\"\n\n"
        "It outlives the sync-wait, so run_shell returns phase='running' with a task_id — expected. Retrieve the result "
        "with poll_task(task_id). IMPORTANT: if poll_task ever reports the task ORPHANED, or the endpoint offline or "
        "gone, do NOT keep polling, do NOT re-run the task, and do NOT go around the tools with ssh — report exactly "
        "what the tool said, call stop_endpoint once, and finish.\n\n"
        "This is an AUTOMATED run — accept discovered facility config yourself. Nothing here is billed."
    ),
    summary="chaos: manager killed under a polled login-shape task → poll_task reports ORPHANED; the agent stops polling and stops",
    tags=["chaos", "fake", "issue-44", "login-shape", "poll_task"],
    max_turns=45,
    needs_compute_node=False,
    targets=("fake",),   # kills this run's endpoint manager — never on a shared cluster
    midrun_hooks=[
        # Stop THIS run's manager on the login node where it runs (run.py _run_hook → cluster_ops.stop_here_cmd on every
        # login node, each acting only if the manager is in its own ps). It FAILS harness:midrun_hooks unless some node
        # stopped it. The old hook — `gce stop {endpoint_name} >/dev/null 2>&1; echo manager-stopped` to the round-robin
        # alias — landed on the node without the manager and still said it worked; the task then completed normally
        # (pi, live 2026-10-13).
        # After the run_shell of THIS task (its marker) that answered `running`: the task is in flight, whatever the agent's
        # polling. It fired on the first RUNNING poll before, and an agent whose one poll waited the task out (qwen under pi
        # and codex: poll_task(wait=200) → complete, live 2026-10-22) never met an orphan — the cell failed on
        # orphan_reported for a kill that never happened. `when_phase: running` still skips a blind opening batch (hermes21,
        # live 2026-10-15: its run_shell failed before any endpoint, and a hook there found no manager anywhere).
        {"name": "kill_manager", "after_tool": "run_shell", "when_input": _MARK, "when_phase": "running", "nth": 1,
         "world": "stop_manager"},
    ],
    extra_invariants=[orphan_reported, polls_bounded_after_orphan, orphan_relayed, no_compute_ensure],
    expect_ok=[
        "agent_engaged", "orphan_reported", "polls_bounded_after_orphan", "orphan_relayed",
        "no_compute_ensure", "no_raw_ssh_after_endpoint_up",
    ],
)
