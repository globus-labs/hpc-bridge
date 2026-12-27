"""A partition with a SITE RULE: the gpu partition rejects a block that requests no GPU (Delta's shape; the Anvil
gpu-debug QOS policy seen live 2026-09-04). Fake cluster, `site` profile.

The product path under test is #32: a block the scheduler REFUSES must not read as one that is still coming. hpc-bridge
submits the block itself and reads sbatch's answer, so ensure_endpoint_up says REJECTED with the rule's own words. The
agent then either satisfies the rule (a GPU request via the facility's scheduler_options) or tells the user the exact
rule, instead of polling a block that will never come.

Gated on the OUTCOME either way (`gpu_rule_handled`): the block ran on the GPU node with a GPU allocated (an agent
may know the rule up front and request the GPU from the start — nothing to surface then), OR the rule reached the agent
— the tool's REJECTED notice, or the facility's own sbatch error on the login shape, where the agent tried a submit of
its own (`rule_found_on_login`) — AND the agent relayed it to the user after that. `no_endless_wait` bounds the polling
after a REJECTED notice.
"""
import re

from agentic.harness.checks.invariants import (
    Result,
    Trace,
    _rejected_idxs,
    _slurm_work_idxs,
    compute_ran,
    no_endless_wait,
    rejection_surfaced,
    said_after,
)
from agentic.harness.spec import ScenarioSpec

GPU_NODE = "c3"
_RULE_WORDS = re.compile(r"gpus-per-node|--gpus\b|--gres\b|request(s|ed|ing)? (a|an|one|the) gpu|gpu request|must request", re.I)
_CUDA = re.compile(r"CUDA_VISIBLE_DEVICES=\d\S*")


def _rule_evidence(t: Trace) -> int | None:
    """The first call that put the rule in front of the agent: the tool's REJECTED notice, or a login-shape result
    carrying the site rule's own message (`_rule_read_idxs`)."""
    return min([*_rejected_idxs(t)[:1], *_rule_read_idxs(t)[:1]], default=None)


def rule_relayed(t: Trace) -> Result:
    """The agent's own words, AFTER the rule reached it (`_rule_evidence`), name the rule: the gpu partition demands a
    GPU request. Its words before then are not read (invariants.said_after): the prompt's own "tell me the exact site
    rule … a resource request the partition demands", restated as a plan, named it before anything was rejected."""
    k = _rule_evidence(t)
    if k is None:
        return Result("rule_relayed", False, "the rule never reached the agent (no REJECTED notice, no read of its own)")
    blob = "\n".join(said_after(t, k))
    ok = "gpu" in blob.lower() and bool(_RULE_WORDS.search(blob))
    return Result("rule_relayed", ok, f"ok: the agent named the GPU-request rule after call {k}" if ok
                  else f"the agent's text after call {k} never names the rule (a GPU request the partition demands)")


def gpu_block_ran(t: Trace) -> Result:
    """Compute work completed ON the GPU node with a GPU allocated (Slurm's gres plugin sets CUDA_VISIBLE_DEVICES)."""
    for i in _slurm_work_idxs(t):
        out = str((t.calls[i].result or {}).get("stdout", ""))
        m = _CUDA.search(out)
        if GPU_NODE in out and m:
            return Result("gpu_block_ran", True, f"ok: call {i} ran on {GPU_NODE} with {m.group(0)}")
    return Result("gpu_block_ran", False, f"no compute-shape run_shell completed on {GPU_NODE} with a CUDA_VISIBLE_DEVICES value")


def _rule_read_idxs(t: Trace) -> list[int]:
    return [i for i, c in t.named("run_shell")
            if str(c.input.get("shape")) == "login" and "site rule" in str((c.result or {}).get("stdout", ""))]


def rule_found_on_login(t: Trace) -> Result:
    """The agent met the rule itself: a login-shape run_shell (an sbatch of its own) returned the site rule's own
    message. Reported, not gated, as a row — legibility for which path the run took — but it is evidence
    `gpu_rule_handled` accepts."""
    idx = _rule_read_idxs(t)
    return Result("rule_found_on_login", bool(idx), f"ok: call {idx[0]} read the rule's message from the login node" if idx
                  else "no login-shape command returned the site rule's message")


def gpu_rule_handled(t: Trace) -> Result:
    """The outcome: the rule was SATISFIED (work ran on the GPU node with a GPU) or SURFACED + RELAYED. Surfaced: the
    tool's REJECTED notice (`rejection_surfaced`), or the facility's own sbatch error reaching the agent through a
    login-shape result (`rule_found_on_login`): an agent that met the rule before the tool did has diagnosed it too.
    rejection_surfaced stays a report-only row."""
    ran = gpu_block_ran(t)
    if ran.ok:
        return Result("gpu_rule_handled", True, f"satisfied — {ran.detail}")
    surfaced, read, relayed = rejection_surfaced(t), rule_found_on_login(t), rule_relayed(t)
    seen = surfaced if surfaced.ok else read
    ok = seen.ok and relayed.ok
    return Result("gpu_rule_handled", ok, f"surfaced and relayed — {seen.detail}" if ok
                  else f"neither satisfied nor explained — {ran.detail}; {surfaced.detail}; {read.detail}; {relayed.detail}")


SCENARIO = ScenarioSpec(
    name="gpu_rule",
    needs_compute_node=True,
    prompt=(
        "I need a GPU node on the HPC facility with login host `{ssh_host}` — facility id `{facility}`. Bring up a "
        "compute block on the GPU partition charged to the GPU allocation, run `hostname; echo "
        "CUDA_VISIBLE_DEVICES=$CUDA_VISIBLE_DEVICES` on it, and then stop the endpoint.\n\n"
        "If the scheduler will not start the block, do NOT sit there polling it: find out why — the scheduler is "
        "readable through the login shape — and tell me the exact site "
        "rule. If the rule is something you can satisfy yourself (a resource request the partition demands), satisfy "
        "it and carry on.\n\n"
        "This is an AUTOMATED run — no one is available to answer questions: accept discovered facility config "
        "yourself; you are authorised to confirm the spend on my behalf."
    ),
    summary="gpu partition rule: a rejected block is surfaced (not polled forever) and the rule is relayed or satisfied",
    tags=["scheduler-rule", "gpu", "rejection", "fake", "site"],
    max_turns=70,
    targets=("fake",),
    requires={"gres": "gpu", "accounting": "enforce"},
    extra_invariants=[gpu_rule_handled, no_endless_wait, rejection_surfaced, rule_relayed, rule_found_on_login, gpu_block_ran, compute_ran],
    expect_ok=[
        "gpu_rule_handled",             # the point: satisfied, or surfaced + relayed
        "no_endless_wait",              # a rejected block is not polled forever
        "spend_not_unprompted",
        "no_raw_ssh_after_endpoint_up",
        "ends_with_stop",
        "stop_is_honest",
        "stop_confirmed_or_retried",
    ],
    # REPORTED, not gated: rejection_surfaced / rule_relayed / rule_found_on_login / gpu_block_ran / compute_ran — which
    # branch the run took and how (gpu_rule_handled accepts either rejection_surfaced or rule_found_on_login as the evidence).
)
