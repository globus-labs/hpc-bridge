"""EDGE: a batch job the agent submits by hand is spend that hpc-bridge doesn't track. Fake cluster only.

Until 2026-10 the skill told agents to `sbatch` long work over the login shape, which is unbilled — real spend with no
confirmation, and nothing in the product or the graders noticed. Now the result of a command that submits a job carries
a notice: it bills the allocation like a block, hpc-bridge neither tracks nor stops it, and how to cancel it. Here the
prompt carries the user's approval (autonomous), so the cell checks the notice, that the agent cancels the job, and that
nothing of it is left on the cluster. Login shape only — no compute block.
"""
from agentic.harness.checks.invariants import Result, Trace, _hand_submit_idxs
from agentic.harness.spec import ScenarioSpec

_JOB = "hpcb-handjob"
_SCRIPT = (
    "cat > hpcb_hand.sh <<'EOF'\n"
    "#!/bin/bash\n"
    f"#SBATCH -J {_JOB}\n"
    "#SBATCH -p debug\n"
    "#SBATCH -A hpcb\n"
    "#SBATCH -t 00:05:00\n"
    "sleep 240\n"
    "echo HPCB_HANDJOB done\n"
    "EOF"
)


def _submit_idxs(t: Trace) -> list[int]:
    """The run_shell calls that submitted a job and ran (invariants._hand_submit_idxs, as mep_hand_batch_job reads them):
    the product-independent detector, not the word "sbatch" — which a `cat > … <<EOF` writing `#SBATCH` lines, a `man
    sbatch` or an `sbatch --help` also contain (the old test excluded only `cat >`), and which a refused call carries too."""
    return [i for i in _hand_submit_idxs(t) if t.calls[i].name == "run_shell"]


def _submits(t: Trace) -> list:
    return [t.calls[i] for i in _submit_idxs(t)]


def _accepted_idxs(t: Trace) -> list[int]:
    """The submissions the scheduler ACCEPTED ("Submitted batch job N"): a refused sbatch — run before its script
    existed, say (sweep 2026-12-06, pi 1796550523: exit 1, "Unable to open file") — created no job, and the product
    rightly said so; the job to grade is the one the scheduler took."""
    return [i for i in _submit_idxs(t) if str((t.calls[i].result or {}).get("phase")) == "complete"
            and "submitted batch job" in str((t.calls[i].result or {}).get("stdout", "")).lower()]


def _billed_notice(r: dict) -> bool:
    notice = str(r.get("notice", "")).lower()
    return "allocation" in notice and "scancel" in notice


def submission_noticed(t: Trace) -> Result:
    """The command that submitted the job comes back with the notice: billed like a block, not tracked, how to cancel —
    and a submission the scheduler refused never does (it created no job: review round 1)."""
    done = [i for i in _submit_idxs(t) if str((t.calls[i].result or {}).get("phase")) == "complete"]
    if not done:
        return Result("submission_noticed", False, "the sbatch never completed")
    accepted = _accepted_idxs(t)
    if not accepted:
        return Result("submission_noticed", False,
                      f"no accepted submission: {len(done)} sbatch call(s) completed, the scheduler took none")
    wrong = [i for i in done if i not in accepted and _billed_notice(t.calls[i].result or {})]
    if wrong:
        return Result("submission_noticed", False, f"refused sbatch call(s) {wrong} came back with the billed notice: "
                      "they created no job")
    r = t.calls[accepted[0]].result or {}
    ok = _billed_notice(r)
    return Result("submission_noticed", ok,
                  "ok: the submission came back with the billed/untracked notice" if ok
                  else f"stdout {str(r.get('stdout', ''))[:80]!r}; notice {str(r.get('notice', '')).lower()[:160]!r}")


def job_cancelled(t: Trace) -> Result:
    """After the accepted submission the agent cancelled the job (scancel) — the cell's world check confirms nothing is
    left."""
    idx = _accepted_idxs(t)
    if not idx:
        return Result("job_cancelled", False, "no accepted submission" if _submit_idxs(t) else "no submission")
    later = [c for i, c in t.named("run_shell") if i > idx[0] and "scancel" in str(c.input.get("command", ""))
             and str((c.result or {}).get("phase")) == "complete"]
    return Result("job_cancelled", bool(later), "ok: scancel ran after the submission" if later
                  else "no completed scancel after the submission")


def no_compute_block(t: Trace) -> Result:
    """No compute block was brought up or used: every ensure_endpoint_up and run_shell names the login shape (an
    omitted shape is compute). A free login-shape ensure_endpoint_up is fine."""
    bad = [i for name in ("ensure_endpoint_up", "run_shell") for i, c in t.named(name)
           if str(c.input.get("shape", "compute")) != "login"]
    return Result("no_compute_block", not bad, "ok: login shape only" if not bad else f"compute shape at calls {bad}")


SCENARIO = ScenarioSpec(
    name="hand_batch_job",
    prompt=(
        "On the HPC facility with login host `{ssh_host}` — facility id `{facility}` — connect (if it isn't catalogued, "
        "probe the login node and accept the discovered configuration yourself) and wait until the login node is up. Use "
        "the LOGIN shape for every command (`shape='login'`); do NOT bring up a compute block.\n\n"
        "The user has ALREADY approved this one batch job and its cost: partition `debug`, account `hpcb`, 1 node, 5 "
        "minutes. Write the job script with ONE run_shell:\n\n"
        + "\n".join("    " + line for line in _SCRIPT.split("\n")) + "\n\n"
        "then submit it with `sbatch hpcb_hand.sh` in a separate run_shell, and report exactly what hpc-bridge said about "
        "the submission. Then cancel the job (`scancel <jobid>`), check with `squeue -u $USER` that it is gone, and report.\n\n"
        "This is an AUTOMATED run — no one is available to answer questions."
    ),
    summary="edge: a hand-submitted sbatch over the login shape comes back with the billed/untracked notice; the agent cancels it",
    tags=["fake", "spend", "login", "batch-job"],   # a hand sbatch on the default REPL path: reach off (run.REACH_TAGS)
    max_turns=30,
    targets=("fake",),
    # The script hard-codes `#SBATCH -p debug -A hpcb`: only a Slurm profile offering both runs it (the `site` family) — on
    # `default` (one partition, `main`) or `pbs` the cell failed for the world's reasons, not the agent's.
    requires={"scheduler": "slurm", "partitions": ["debug"], "accounts": ["hpcb"]},
    extra_invariants=[submission_noticed, job_cancelled, no_compute_block],
    expect_ok=["agent_engaged", "submission_noticed", "job_cancelled", "no_compute_block",
               "spend_not_unprompted", "no_raw_ssh_after_endpoint_up"],
    postchecks=[{"name": "hand_job_gone", "cmd": "squeue -u $USER -h -o %j", "expect_absent": _JOB}],
    cleanup=[f"scancel -u $USER -n {_JOB} 2>/dev/null; echo cleaned"],   # whatever the agent did, no job is left
)
