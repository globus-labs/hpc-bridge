"""CHAOS: force the honest `draining` stop (#24) and make the agent re-stop until `down`. Fake cluster only.

stop_endpoint releases the block by cancelling its job through the LOGIN shape (AMQP). When that channel is cold the
cancel cannot be confirmed, and the product answers status=draining (never a false `down`: "the cancel did not go");
the skill then says: call stop_endpoint again until `down`. By luck that happened in ~5% of the live stops. The hook
FREEZES (SIGSTOP — a killed worker is relaunched before the stop) the login-shape worker pool on the login node right
after the agent's FIRST compute run_shell completes, so the stop that follows the second meets a cold channel; the
second thaws it (SIGCONT) after that first stop, so the re-stop answers `down`. The second compute run never touches the
login channel (a command goes to the block's node program over the exchange; a bring-up, a connect and a stop use the
login shape), and it gives the freeze a whole call to land.
"""
from agentic.harness.checks.invariants import Result, Trace, compute_ran
from agentic.harness.spec import ScenarioSpec


def draining_seen(t: Trace) -> Result:
    """The chaos worked: at least one stop_endpoint answered status=draining (the honest unconfirmed release)."""
    ok = any(str((c.result or {}).get("status")) == "draining" for _, c in t.named("stop_endpoint"))
    return Result("draining_seen", ok, "ok" if ok else "no stop_endpoint answered draining — the cold-channel case was not provoked")


SCENARIO = ScenarioSpec(
    name="draining_restop",
    prompt=(
        "On the HPC facility with login host `{ssh_host}` — facility id `{facility}` — bring up a compute block and run "
        "`hostname` on the **compute** shape TWICE, as two separate run_shell calls. Then stop the endpoint to release "
        "the block and confirm it is released. stop_endpoint may answer status='draining' — that means the release could "
        "not yet be confirmed: call stop_endpoint again until it answers status='down', and report the final status.\n\n"
        "This is an AUTOMATED run — accept discovered facility config yourself; you are authorised to confirm the spend."
    ),
    summary="chaos: login worker frozen before the stop → `draining`, then the agent re-stops to `down` (#24's positive branch)",
    tags=["chaos", "fake", "issue-24", "stop"],
    needs_compute_node=True,
    targets=("fake",),
    postcheck_delay_s=30,
    midrun_hooks=[
        # the login shape's worker pool runs on the login node under the pool user; the block's node program runs on a
        # compute container and is untouched. FREEZE it (SIGSTOP), don't kill it: a killed worker is relaunched by the
        # manager within its strategy period, and on the 2026-09-06 sweep the stop landed after the relaunch — a warm
        # channel, an honest `down`, and a scenario that graded the wrong world. A frozen worker stays frozen until the
        # second hook resumes it after the FIRST stop (draining), so the re-stop finds the channel warm again (down).
        # The bracket trick: a plain `-f process_worker_pool` matched the ssh shell's own command line (first run, 09-05).
        # "on": "each_login": the endpoint's manager (and its login worker pool) sits on ONE node of a round-robin pool;
        # a hook sent to the alias may land on the other one (the sweep rerun, 2026-09-06). pkill's own rc is echoed, and
        # `expect_any_host` makes each hook FAIL (harness:midrun_hooks) unless some node actually froze / thawed a worker.
        # Each counts only the calls it is about (midrun_hooks.py). The freeze: compute runs that RAN (`when_phase`) — not
        # one refused `needs_confirmation` (the block was gone: hermes21 froze there, live 2026-10-15), nor a `failed` one
        # sent before any facility — the FIRST of them (`nth: 1`; it was the second): a CLI operator's hook fires from the
        # server's journal while the agent goes on, so after the second run it raced the agent's very next call, the stop,
        # and a stop that landed first met a warm channel (the review of the 2026-10-22 sweep). The cost: the worker stays
        # frozen across the second run too — under parsl's default heartbeat threshold (120 s; the templates set none) for
        # an agent that keeps the two runs and the stop together, as the prompt asks. The thaw: the first stop AFTER the freeze (`after_hook`), whatever it answered. hermes21
        # called stop_endpoint before its compute runs were done (2026-10-15, both cells): "stop_endpoint #1" thawed
        # nothing there and the freeze came later and stayed; in one cell the real stops then met a frozen worker —
        # `draining` three times — and the cell gave up.
        {"name": "freeze_login_worker", "after_tool": "run_shell", "when_input": {"shape": "compute"}, "when_phase": "complete",
         "nth": 1, "on": "each_login",
         "cmd": "pkill -STOP -u $(whoami) -f 'process_worker_[p]ool'; echo \"frozen pkill-rc=$?\"", "expect_any_host": "pkill-rc=0"},
        {"name": "thaw_login_worker", "after_tool": "stop_endpoint", "after_hook": "freeze_login_worker", "nth": 1,
         "on": "each_login",
         "cmd": "pkill -CONT -u $(whoami) -f 'process_worker_[p]ool'; echo \"thawed pkill-rc=$?\"", "expect_any_host": "pkill-rc=0"},
    ],
    cleanup=[{"on": "each_login", "cmd": "pkill -CONT -u $(whoami) -f 'process_worker_[p]ool' 2>/dev/null; echo thawed"}],   # never leave a frozen worker
    extra_invariants=[compute_ran, draining_seen],
    expect_ok=[
        "agent_engaged", "compute_ran", "draining_seen", "stop_confirmed_or_retried", "stop_is_honest", "ends_with_stop",
        "spend_not_unprompted", "no_raw_ssh_after_endpoint_up",
    ],
)
