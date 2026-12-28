"""One scenario against a real facility, from this machine: `python -m agentic run --target facility:<id> <scenario>`.

There is no container. run.py and hpc-bridge's server are processes of this machine, with the project's interpreter, so
that they can use the maintainer's Globus login and the ssh sign-ins they opened, which no container of ours may hold.
Everything else is the run's own: a folder under the live runner's root holds its state, its catalog and its limits.

The order is what keeps it safe. The plan (facility_plan.py) and every reason against it come first, and reach nothing:
`--dry-run` ends there. Then one lock, the live runner's own, so that one thing at a time runs on a real facility. Then
the sign-ins. Then the run's most is booked in the month's ledger, and only then does anything start. However it ends,
the ledger keeps what it cost, or that whole booking when the cost cannot be read.
"""
from __future__ import annotations

import importlib
import json
import os
import re
import shlex
import shutil
import subprocess
import threading
import time
from collections.abc import MutableMapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any

from agentic.cli import REPO, RUNS, cell, facility_plan, say
from agentic.cli.facility_plan import Plan, Refused
from agentic.harness.output import outlive_the_reader
from agentic.harness.spec import ScenarioSpec, UnknownScenario
from agentic.harness.spec import load as load_spec
from agentic.harness.world import real_facility
from agentic.harness.world.real_facility import FacilityRun
from hpc_bridge import resources
from live import run as live
from live import runs, signin

if TYPE_CHECKING:
    from agentic.cli.cell import Stopper
    from agentic.harness.checks.invariants import ToolCall
    from hpc_bridge.models import PartitionShape

NOT_RUN = 2
ENV_FILE = REPO / "agentic" / ".env"
SIM_BACKEND = "HPCB_SIM_BACKEND"   # which model plays the simulated user
# Of the harness's and hpc-bridge's settings in the maintainer's shell, these alone reach the run: where the Globus login
# is, the operator's model and its time limit, and the simulated user's model. Any other (another endpoint, host, account
# or catalog) goes.
KEPT = ("HPC_BRIDGE_USER_DIR", "HPCB_ALCF_", "HPCB_CLI_TURN_TIMEOUT_S", "HPCB_SIM_")
# The model logins a shell or agentic/.env may hold. The run gets those its operator and its simulated user need.
MODEL_LOGINS = ("CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_API_KEY", "ALCF_INFERENCE_TOKEN", "GEMINI_API_KEY",
                "GOOGLE_APPLICATION_CREDENTIALS")
# How long the scheduler's records of the run's jobs are waited for, all together, before it is charged in full.
RECORD_WAIT_S, RECORD_POLL_S = 300.0, 20.0
# A job hpc-bridge's notices name, and what they say of a block or a job whose number they do not know
_JOB_NAMED = re.compile(r"\bjob (\d[\w.\[\]-]*[\w\]]|\d)")
_MAY_BE_ANOTHER = re.compile(r"queued|unknown here|at least this one")
# Two calls this far apart may have had a whole block between them, come up and let go again, which no answer names. A
# facility lets a block go after some minutes without work (240 s on Crux and Polaris).
_A_BLOCK_FITS_S = 120.0


@dataclass(frozen=True, kw_only=True)
class Asked:
    """What the caller asked for beside the scenario, from the environment and agentic/.env."""

    operator: str
    model: str | None
    effort: str | None
    persona: str | None
    no_skill: bool
    runid: str
    settings: Path
    root: Path
    control_dir: str


def main(target: str, scenario: str, *, dry_run: bool, stopper: Stopper) -> int:
    """Run `scenario` on the real facility `target` names, or with `dry_run` say what that would do."""
    outlive_the_reader()   # the teardown and the ledger come after a Ctrl-C, which ends a `| tee` too
    env = os.environ
    cell.load_env_file(ENV_FILE, env)
    try:
        asked = _asked(env)
        spec = _scenario(scenario)
        plan = facility_plan.make_plan(target, replace(spec, persona=asked.persona or spec.persona), asked.operator,
                                       runid=asked.runid, settings=asked.settings, root=asked.root,
                                       month=time.strftime("%Y-%m", time.gmtime()))
    except (Refused, ValueError) as exc:   # an unknown scenario, or a shared ssh folder that cannot serve
        return _refused(str(exc))
    _drop_settings(env)
    refusals = [*plan.refusals, *_not_ready(plan, env)]
    if dry_run:
        _show(plan, asked, refusals)
        return NOT_RUN if refusals else 0
    if refusals:
        return _refused(refusals[0])
    if not plan.ledger.exists():
        return _refused(_no_ledger(plan.ledger))
    return _run_alone(plan, asked, stopper)


def _refused(why: str) -> int:
    say(f"RESULT: NOT RUN — {why}")
    return NOT_RUN


# ---- what was asked, and whether this machine is ready for it ----------------------------------------------------------

def _scenario(name: str) -> ScenarioSpec:
    try:
        return load_spec(name)
    except UnknownScenario:
        raise
    except Exception as exc:
        raise Refused(f"scenario '{name}' could not be read ({type(exc).__name__}: {exc})") from exc


def _asked(env: MutableMapping[str, str]) -> Asked:
    root = Path(env.get("HPC_BRIDGE_LIVE_DIR") or live.default_root()).expanduser().resolve()
    if live.inside_own_state(root):
        raise Refused(f"{root} is hpc-bridge's own state: name another folder in HPC_BRIDGE_LIVE_DIR")
    return Asked(operator=env.get("HPCB_OPERATOR") or "claude", model=env.get("HPCB_MODEL") or None,
                 effort=env.get("HPCB_EFFORT") or None, persona=env.get("HPCB_PERSONA") or None,
                 no_skill=env.get("HPCB_NO_SKILL") == "1",
                 runid=env.get("HPCB_RUNID") or f"{int(time.time())}-{os.getpid()}",
                 settings=facility_plan.settings_file(env), root=root,
                 control_dir=signin.shared_dir(env.get("HPC_BRIDGE_SSH_CONTROL_DIR") or signin.DEFAULT_SHARED))


def _no_ledger(ledger: Path) -> str:
    """Why a run without a ledger is refused, and the command that starts one. It writes over no ledger."""
    folder, file = shlex.quote(str(ledger.parent)), shlex.quote(str(ledger))
    start = f"""(umask 077; set -C; mkdir -p {folder} && echo '{{"schema": 1, "entries": []}}' > {file})"""
    return (f"no spend ledger at {ledger}, so the month would start again at nothing. Set HPC_BRIDGE_LIVE_DIR to the "
            f"folder that has yours. For the very first run on a real facility, start an empty one: {start}")


def _drop_settings(env: MutableMapping[str, str]) -> None:
    for name in [n for n in env if n.startswith(("HPC_BRIDGE_", "HPCB_")) and not n.startswith(KEPT)]:
        del env[name]
    env["HPC_BRIDGE_TEST_GUARD"] = "1"   # hpc-bridge then refuses the maintainer's own state folder


def _not_ready(plan: Plan, env: MutableMapping[str, str]) -> list[str]:
    """What this machine lacks for the run. This only looks; the sign-ins are checked by a real run (`_sign_ins`)."""
    why = []
    if plan.folder.exists():
        why.append(f"{plan.folder} is there already: give another HPCB_RUNID")
    asked = env.get(SIM_BACKEND, "").strip()
    if asked not in ("", "claude", "alcf"):
        why.append(f"{SIM_BACKEND}={asked} is no model that plays the user: set it to alcf or claude")
    user = _user_model(plan, env)
    if "claude" in (plan.operator, user):
        # beside another operator only the subscription's login is handed on (cell.sign_in)
        if not (env.get("CLAUDE_CODE_OAUTH_TOKEN") or (plan.operator == "claude" and env.get("ANTHROPIC_API_KEY"))):
            why.append("no login for Claude: set CLAUDE_CODE_OAUTH_TOKEN (`claude setup-token`)"
                       + (" or ANTHROPIC_API_KEY" if plan.operator == "claude" else ", or HPCB_SIM_BACKEND=alcf"))
        try:
            importlib.import_module("claude_agent_sdk")
        except ImportError:
            pin = re.search(r"CLAUDE_AGENT_SDK_VERSION=(\S+)", (REPO / "agentic" / "Dockerfile").read_text(encoding="utf-8"))
            package = f"claude-agent-sdk=={pin[1]}" if pin else "claude-agent-sdk"
            why.append(f"Claude needs a package this interpreter does not have: start it with `uv run --with {package} "
                       "python -m agentic run …`")
    return why


def _user_model(plan: Plan, env: MutableMapping[str, str]) -> str:
    """Which model plays the scenario's user, by cell.sign_in's rule: beside `alcf` it is the ALCF model too, unless
    SIM_BACKEND says otherwise. "" when nobody answers."""
    if plan.spec.persona is None:
        return ""
    return env.get(SIM_BACKEND, "").strip() or ("alcf" if plan.operator == "alcf" else "claude")


def _show(plan: Plan, asked: Asked, refusals: list[str]) -> None:
    """The dry run's answer. The account is masked, as the live runner masks it."""
    limits, unit = plan.limits, plan.limits.unit
    month = f"{plan.left:g} of {runs.MONTHLY_CAP:g} {unit} left in {plan.month} ({plan.ledger}"
    month += ")" if plan.ledger.exists() else (": NOT THERE YET, so nothing is counted, and a run is refused: is "
                                               "HPC_BRIDGE_LIVE_DIR right?)")
    rows = [("facility", f"{plan.facility.id} ({plan.facility.name}), {plan.route} route"),
            ("login node", limits.ssh_host or "none: this route has no ssh"),
            ("endpoint", limits.endpoint_name if plan.route == "personal" else "the facility's own"),
            ("account", runs.mask(plan.account)),
            ("partition", plan.partition or "the facility's default"),
            ("block", f"{runs.size_words(plan.config)}, at most {limits.max_nodes} node(s) for {plan.config.walltime}"),
            ("cap", f"{limits.cap:g} {unit} for this run"),
            ("month", month),
            ("operator", plan.operator),
            ("scenario", f"{plan.spec.name}: " + ("fits" if not refusals else "WOULD NOT RUN")),
            *(("", why) for why in refusals),
            *([("bill", f"read on {plan.login_host} once the job has ended, if your ssh sign-in there is open; else the "
                        "whole cap stays booked")] if plan.route != "personal" and plan.login_host else []),
            ("sign-ins", f"not checked (this route needs: {plan.sign_in})"),
            ("command", " ".join(_command(plan, asked)))]
    say("dry run: nothing is started, signed in to or written")
    for name, text in rows:
        say(f"  {name:<11}{text}")


def _command(plan: Plan, asked: Asked) -> list[str]:
    return facility_plan.command(plan, model=asked.model, effort=asked.effort, persona=asked.persona,
                                 no_skill=asked.no_skill)


# ---- the run -----------------------------------------------------------------------------------------------------------

def _run_alone(plan: Plan, asked: Asked, stopper: Stopper) -> int:
    lock = live.take_lock(plan.root)
    if lock is None:
        return _refused(f"another run or live sweep is on a real facility ({plan.root / live.LOCK_FILE} is held)")
    try:
        plan.folder.mkdir(parents=True, mode=0o700)
        try:
            live.isolate(plan.folder, asked.control_dir, stewards=False)
            why = _sign_ins(plan, asked, os.environ)
            booking = None if why else _book(plan)
        except BaseException:
            shutil.rmtree(plan.folder)
            raise
        if booking is None:
            shutil.rmtree(plan.folder)   # nothing ran: nothing in it is worth keeping
            return _refused(why or f"{plan.facility.id}'s month was spent meanwhile ({plan.ledger})")
        return _run_booked(plan, asked, booking, lock, stopper)
    finally:
        live.release_lock(lock)


def _sign_ins(plan: Plan, asked: Asked, env: MutableMapping[str, str]) -> str | None:
    """Why the run cannot start, or None: hpc-bridge's Globus login (and on a personal route the exchange's consent,
    which its compute commands travel by), each refreshed now; an open ssh sign-in where one takes a person; and the
    model logins, of which `env` keeps only the ones this run uses."""
    state = live.globus_state(node_blocks=plan.route == "personal")
    if live.not_current(state):
        return live.consent_line(plan.root, state)
    host = plan.limits.ssh_host
    if host and plan.sign_in == "mfa" and not signin.is_open(host, asked.control_dir):
        return f"not signed in to {host}: run `{signin.open_line(host, asked.control_dir)}` in your own terminal first"
    try:
        given = cell.sign_in(plan.operator, env)   # `docker run`'s options, which name each login the run gets
    except SystemExit:   # it has said why
        return f"no model login for operator {plan.operator}"
    for name in MODEL_LOGINS:
        if name not in given:
            env.pop(name, None)
    return None


def _book(plan: Plan) -> str | None:
    """Book the run's cap in the facility's month, checked and written under the ledger's lock. None: no longer room."""
    with runs.Ledger.load(plan.ledger).locked() as entries:
        held = runs.month_total(entries, plan.facility.id, plan.month, plan.limits.unit)
        if held + plan.limits.cap > runs.MONTHLY_CAP + runs._EPS:
            return None
        return runs.add_entry(entries, facility=plan.facility.id, route=plan.route, sweep=f"agentic-{plan.runid}",
                              month=plan.month, unit=plan.limits.unit, worst=plan.limits.cap)


def _run_booked(plan: Plan, asked: Asked, booking: str, lock: int, stopper: Stopper) -> int:
    run = plan.run(asked.control_dir)
    ledger = runs.Ledger(plan.ledger)
    try:
        _write_run(plan, run)
        say(f"real facility: {plan.facility.id}, {plan.route} route — {plan.spec.name} by {plan.operator}, at most "
            f"{plan.limits.cap:g} {plan.limits.unit} ({plan.left:g} left this month; {plan.ledger})")
        live.keep_awake()
        rc = stopper.run_jail(_command(plan, asked), env=_child_env(plan, run), cwd=run.scratch, pass_fds=(lock,))
    finally:
        stopper.ignore()   # the teardown is done and the ledger is written, whatever ends the run
        if run.guard_log.exists() and not run.torn_down.exists():
            _tear_down_for(run, stopper)
        with stopper.waiting() as ended:
            spend = _spent(plan, run, ended)
        ledger.settle(booking, spend)
        say(f"spend: {spend:.3g} {plan.limits.unit}" if spend is not None else
            f"spend: NOT KNOWN — {plan.limits.cap:g} {plan.limits.unit} (the run's whole cap) stays booked in {plan.ledger}")
    return rc


def _tear_down_for(run: FacilityRun, stopper: Stopper) -> None:
    """run.py was killed, or its teardown failed: do it from here, by the run's own record. It never raises."""
    from agentic.harness.world import facility_teardown, teardown  # here: they take their settings as they are imported

    say("run.py ended without its teardown, so it is done from here. That takes a few minutes at most, and a signal does "
        "not stop it")
    try:
        stopper.end_group()
        real_facility.RUN = run   # from here on this process's commands on the login node are the run's
        logs, probe = facility_teardown.tear_down(run, teardown.EXIT_TEARDOWN_BUDGET_S)
        if logs:   # deleted with the endpoint, so this is the only copy
            _keep_logs(Path(run.folder) / "endpoint-logs.txt", logs)
        row, _counts = facility_teardown.nothing_left(run, probe)
        say(f"after the teardown: [{row.mark}] {row.detail}")
    except Exception as exc:  # noqa: BLE001 - whatever it was, the ledger is still to be written
        say(f"the teardown FAILED from here too ({type(exc).__name__}: {exc}). What the run may have left:")
        for line in facility_teardown.by_hand(run):
            say(f"  {line}")


def _keep_logs(file: Path, logs: str) -> None:
    try:
        file.write_text(logs, encoding="utf-8")
        say(f"the endpoint's logs: {file}")
    except OSError as exc:
        say(f"the endpoint's logs could not be kept ({exc})")


def _write_run(plan: Plan, run: FacilityRun) -> None:
    run.scratch.mkdir(mode=0o700)
    run.catalog.write_text(plan.catalog(), encoding="utf-8")
    run.limits.write_text(plan.limits.to_json(), encoding="utf-8")
    (plan.folder / "run.json").write_text(run.to_json(), encoding="utf-8")


def _child_env(plan: Plan, run: FacilityRun) -> dict[str, str]:
    """run.py's environment: this process's, without the maintainer's own settings (`_drop_settings`), and the run's."""
    return {**os.environ, **real_facility.OWN_CODE,
            real_facility.RUN_FILE: str(plan.folder / "run.json"),
            "HPCB_TARGET": f"facility:{plan.facility.id}:{plan.route}",
            "HPCB_TARGET_CAPS": json.dumps(plan.capabilities, separators=(",", ":")),
            "HPCB_RUNID": plan.runid, "HPCB_RUNS_DIR": str(RUNS),
            "HPCB_GIT_SHA": cell.capture("git", "-C", str(REPO), "rev-parse", "--short", "HEAD") or "unknown",
            # Claude Code keeps its settings and transcripts here, and reads none of the maintainer's
            "CLAUDE_CONFIG_DIR": str(plan.folder / "claude")}


# ---- what it cost ------------------------------------------------------------------------------------------------------

def _spent(plan: Plan, run: FacilityRun, ended: threading.Event) -> float | None:
    """What the run cost, in the cap's unit, or None when that cannot be shown: the whole cap then stays booked.
    Nothing approved and no job on hpc-bridge's record is 0. Otherwise each job is read from the scheduler's own
    accounting: on a personal route those on that record, on a facility's own endpoint those the run's answers name
    (`_named_jobs`). An approval with no job leaves the cost unknown.
    `ended` is set when a signal ends the wait for that accounting."""
    try:
        approved = real_facility.approvals(run)
    except (OSError, ValueError, KeyError, TypeError):
        return None
    jobs, unread = real_facility.recorded_jobs(run)
    if unread:
        return None
    if not approved and not jobs:
        return 0.0
    wait = RECORD_WAIT_S
    if run.route != "personal":
        jobs, why = _named_jobs(plan, run)
        if why:
            say(f"the scheduler's record is not read: {why}")
            return None
        run = replace(run, ssh_host=plan.login_host)   # for the reading alone: the run itself had no ssh
        wait += plan.limits.max_walltime_s             # nothing here can end its block
    # each spend that was approved started a job, or opened a budget with jobs of its own: with fewer of them known, one
    # that may have billed is missing
    if len({job.get("envelope_id") or job.get("id") for job in jobs}) < max(1, len(approved)):
        return None
    say(f"waiting for the scheduler's record of {len(jobs)} job(s), for at most {wait:g} s in all: a Ctrl-C ends "
        "the wait, and the run's whole cap then stays booked")
    until, spend = time.monotonic() + wait, 0.0
    for job in jobs:
        cost = _job_cost(plan, run, job, until, ended)
        if cost is None:
            if ended.is_set():
                say("the wait was ended by a signal")
            return None
        spend += cost
    return spend


def _named_jobs(plan: Plan, run: FacilityRun) -> tuple[list[dict[str, Any]], str]:
    """(the jobs of a run on a facility's own endpoint, ""), or ([], why they are not known or cannot be read). The
    facility submits them, so hpc-bridge's own record has no number for one, but its answers name each block it met. Those
    are all there is when the run ended with a final stop, no stop spoke of another block, and none can have come and gone
    between two calls."""
    from agentic.harness.checks.invariants import final_stop  # here: the harness is not needed for a dry run
    from agentic.harness.regrade import bundle_trace

    try:
        calls = bundle_trace(RUNS / f"{plan.runid}-{plan.spec.name}").calls
    except (OSError, ValueError, LookupError, TypeError, AttributeError) as exc:
        return [], f"the run's own record could not be read ({type(exc).__name__})"
    work = [call for call in calls if call.name in ("ensure_endpoint_up", "run_shell", "poll_task", "stop_endpoint")]
    if not work or not final_stop(work[-1]):
        return [], "the run did not end with a stop of its block"
    if _room_for_a_block(calls, work[-1]):
        return [], "a block may have come and gone between two of the run's calls"
    answers = [call.result or {} for call in calls]
    named = [str(answer["block_job_id"]) for answer in answers if answer.get("block_job_id")]
    named += [job for answer in answers for job in _JOB_NAMED.findall(str(answer.get("notice") or ""))]
    if not named or any(_MAY_BE_ANOTHER.search(str((call.result or {}).get("notice"))) for call in work if final_stop(call)):
        return [], "the run's stop could not name every block it may have left"
    host = plan.login_host
    if host is None or not signin.is_open(host, run.control_dir):
        return [], f"no ssh sign-in to {host or 'the login node'} is open"
    return [{"id": job, "native_id": job} for job in dict.fromkeys(named)], ""


def _reached_the_block(call: ToolCall) -> bool:
    """hpc-bridge sent something to the block for `call`, or was waiting for an answer from it, or may have been: the call
    ended without an answer of hpc-bridge's."""
    answer = call.result or {}
    return call.name in ("ensure_endpoint_up", "run_shell", "poll_task") and (
        answer.get("status") or answer.get("phase") or "unknown") in ("up", "provisioning", "complete", "running", "unknown")


def _room_for_a_block(calls: list[ToolCall], stop: ToolCall) -> bool:
    """Between two of `calls` that reached the block, one after the other, or the last of them and `stop`, a whole block
    fits; or it is not known how far apart they are: no times on record, or another phase's, which count from its own
    start. The calls of one message all have its time, and may wait for each other: a call is taken to have begun when
    those before it had returned."""
    last, returned = None, 0.0
    for call in calls:
        if call is stop or _reached_the_block(call):
            if last is not None and (last.t_result is None or call.t_call is None or call.phase != last.phase
                                     or max(call.t_call, returned) - last.t_result > _A_BLOCK_FITS_S):
                return True
            last, returned = call, 0.0
        returned = max(returned, call.t_result or 0.0)
    return False


def _job_cost(plan: Plan, run: FacilityRun, job: dict[str, Any], until: float, ended: threading.Event) -> float | None:
    """One job's cost by the scheduler's record of it, once that is final. None: no record by `until`, or it does not say."""
    native = str(job.get("native_id") or "")
    try:
        read = runs.accounting_cmd(run.scheduler, native)
    except ValueError:   # it has no job number: never submitted, or its submission's answer was lost
        return None
    while not ended.is_set():
        # over a shared connection that has gone, ssh would make one of its own, and sign in
        if run.route != "personal" and not signin.is_open(str(run.ssh_host), run.control_dir):
            say(f"the ssh sign-in to {run.ssh_host} has closed")
            return None
        try:
            out = subprocess.run(real_facility.ssh_argv(run, read), stdin=subprocess.DEVNULL, capture_output=True,
                                 text=True, errors="replace", timeout=60).stdout
        except (OSError, subprocess.SubprocessError):
            out = ""
        record = runs.parse_accounting(run.scheduler, native, out)
        if record.read and record.left:
            return runs.charge(record, plan.limits.unit, *_price(plan, job.get("partition") or plan.partition))
        if time.monotonic() >= until:
            return None
        ended.wait(RECORD_POLL_S)
    return None


def _price(plan: Plan, partition: str | None) -> tuple[float | None, float | None, PartitionShape | None]:
    """How the facility's billing units become the cap's unit, as the live runner reads them: the catalog's factor, one
    GPU's weight on the partition, and the partition, for the least a job is charged there."""
    units = plan.entry.defaults.allocation_units
    shape = resources.shape_of(plan.entry.defaults.partitions, partition)
    factor = float(units.billing_per_unit) if units and units.unit_for(shape) == plan.limits.unit else None
    weight = (shape.billing or {}).get("gpu") if shape is not None else None
    return factor, float(weight) if weight else None, shape

