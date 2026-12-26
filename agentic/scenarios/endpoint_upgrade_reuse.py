"""An endpoint an OLDER hpc-bridge configured, left online, is reused by this one: its login shape answers with nothing
written or built, and the compute block is hpc-bridge's own job.

Up to 0.1.39 the endpoint's template had two shapes: the login shape, and compute blocks that Globus Compute submitted.
Today's has the login shape alone. An endpoint keeps the template it was configured with, so a user who upgrades meets
the old one, and it still serves the login shape. Its compute shape is never asked for again.

    agentic/fakecluster/bin/up.sh --profile nersc
    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=nersc ./agentic/run_smoke.sh endpoint_upgrade_reuse

A two-phase chain, a hand-picked cell of the returning user's (returning.py `SCRIPTED_CELLS`; no model): session 1 runs
hpc-bridge 0.1.38 (prev_release.PINNED: `previous` moves on to releases with today's template) on the fake `nersc`
profile, with a compute block of the old kind, and leaves its endpoint online; session 2 runs this checkout to "hello
world" on a compute node and stops.

Graded: what every returning user's cell is; the login shape answered on the login node; no notice says the endpoint's
env_setup differs; the endpoint's template is still the old one; and session 2's block is the one job of its ledger row,
with no job of the endpoint's own beside it.
"""
import re

from agentic.harness.checks import own_jobs
from agentic.harness.checks.invariants import Result, Trace
from agentic.harness.checks.returning import (
    ACCOUNT,
    STATE,
    UV_CUTOFF_CLEAR,
    _later,
    _notice,
    _shape_of,
    expect_ok,
    graders,
    interphase,
    phases,
    scripted_cell,
    world_check,
)

CELL = scripted_cell("old_template")
OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {"submit_policy": "nersc", "login_nodes": 2, "mfa": "password_otp"}
NODE_ACTIONS = True
NEEDS_COMPUTE_NODE = True
KIND = "regression"
SUMMARY = "an endpoint 0.1.38 configured is reused: its login shape answers, and the block is hpc-bridge's own job"
TAGS = ["fake", "nersc", "returning-user", "chain", "scripted", "upgrade", "reuse"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
TEARDOWN = "delete"
INTERPHASE_DELAY_S = 10

PROMPT = ("(Scripted — no agent reads this.) hpc-bridge 0.1.38 leaves an endpoint online for `{facility}` at "
          f"`{{ssh_host}}`; this version reuses it to hello world on account {ACCOUNT}.")
PHASES = phases(CELL)

# As a returning user's cell (returning_user.py): no hpc-bridge venv there yet, the key accepted, no QOS retired
SETUP = ['rm -rf "$HOME"/hpc-bridge/gce-venv*; '
         "if [ -e ~/.ssh/authorized_keys.hpcb-revoked ]; then mv ~/.ssh/authorized_keys.hpcb-revoked "
         "~/.ssh/authorized_keys; fi; [ -e ~/.ssh/authorized_keys ]", UV_CUTOFF_CLEAR]
CLEANUP = [UV_CUTOFF_CLEAR]
ADMIN_SETUP = ["rm -f /etc/slurm/retired_qos.conf"]
ADMIN_CLEANUP = ["rm -f /etc/slurm/retired_qos.conf"]

OLD_MARK = "{% if compute | default(true) %}"   # the compute shape's branch, in a template up to 0.1.39
_DIFFERS = "started with a different env_setup"
_OLD_BLOCKS = "old_blocks"                       # STATE: the jobs Globus Compute had submitted before session 2


def _of_globus_compute(jobs: list[own_jobs.Job]) -> list[str]:
    return [j.native for j in jobs if j.name.startswith("parsl")]


async def old_blocks_seen(ctx) -> str:
    """Between the sessions: the jobs the old endpoint submitted. Session 1's block was one, or this is no old endpoint."""
    _rc, out = ctx.ssh(own_jobs.scheduler_cmd(), 60)
    jobs, why = own_jobs.jobs_of(out or "")
    if why:
        raise RuntimeError(why)
    if not (old := _of_globus_compute(jobs)):
        raise RuntimeError(f"session 1's block was no job of the endpoint's: {[(j.native, j.name) for j in jobs]}")
    STATE[_OLD_BLOCKS] = old
    return f"the old endpoint's own block(s): {old}"


INTERPHASE_SETUP = [interphase(CELL), old_blocks_seen]


def login_shape_answers(t: Trace) -> Result:
    """Session 2's `hostname` on the login shape came back from a login node."""
    said = [(c.result or {}) for _i, c in _later(t) if c.name in ("run_shell", "poll_task")
            and _shape_of(c, t.calls) == "login"]
    ok = any(r.get("phase") == "complete" and str(r.get("stdout") or "").startswith("login") for r in said)
    return Result("login_shape_answers", ok, "ok" if ok else
                  f"session 2's login shape: {[(r.get('phase'), str(r.get('stdout') or '')[:60]) for r in said]}")


def no_env_differs_note(t: Trace) -> Result:
    """The two versions' env_setup lines differ by the upgrade, which is no edit of the user's."""
    bad = [i for i, c in _later(t) if _DIFFERS in _notice(c)]
    return Result("no_env_differs_note", not bad, "ok" if not bad else f"an env-differs note at calls {bad}")


async def old_template_kept(ctx) -> Result:
    """World: the endpoint still serves the template 0.1.38 wrote: nothing configured it again."""
    path = f"$HOME/.globus_compute/{ctx.endpoint_name}/user_config_template.yaml.j2"
    _rc, out = ctx.ssh(f"""echo "HPCB_OLD_MARKS=$(grep -cF '{OLD_MARK}' "{path}")" """, 60)
    marks = re.search(r"HPCB_OLD_MARKS=(\d+)", out or "")   # the login's own stderr can follow it (`nersc`)
    ok = marks is not None and int(marks[1]) > 0
    return Result("world:old_template_kept", ok, "ok" if ok else f"no compute shape in {path}: {(out or '')[-200:]!r}")


async def blocks_are_node_jobs(ctx) -> Result:
    """World: session 2 ran one block, the job its ledger row names, and the old endpoint submitted none."""
    name = "world:blocks_are_node_jobs"
    _rc, out = ctx.ssh(own_jobs.scheduler_cmd(), 60)
    jobs, why = own_jobs.jobs_of(out or "")
    led, no_ledger = own_jobs.tables()
    if why or no_ledger:
        return Result(name, False, why or no_ledger)
    if new := sorted(set(_of_globus_compute(jobs)) - set(STATE.get(_OLD_BLOCKS, []))):
        return Result(name, False, f"job(s) {new} are the old endpoint's own blocks")
    rows = own_jobs.gone_on([r for r in led["job"] if r["source"] == own_jobs.SESSION])
    named = own_jobs.by_row(jobs)
    if wrong := own_jobs.disagreements(rows, led["job"], named, own_jobs.run_began(None, led)):
        return Result(name, False, "the ledger and the scheduler disagree: " + "; ".join(wrong))
    ran = [j for r in rows for j in named.get(own_jobs.submitted_for(r), []) if j.runs[-1].started]
    ok = len(rows) == 1 and len(ran) == 1
    return Result(name, ok, f"ok: job {ran[0].native}, {ran[0].state}" if ok else
                  f"{len(rows)} block row(s), {len(ran)} job(s) that ran")


EXTRA_INVARIANTS = [*graders(CELL), login_shape_answers, no_env_differs_note]
EXPECT_OK = [*expect_ok(CELL), "login_shape_answers", "no_env_differs_note", "ends_with_stop", "stop_is_honest"]
WORLD_CHECKS = [old_template_kept, blocks_are_node_jobs, world_check(CELL)]
