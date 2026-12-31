"""The profile sweep: every fake-cluster profile, booted clean, with the scenarios that belong to it (SCHEDULE).

One cluster at a time. A profile's agent cells run through the suite, once for each operator; then its scripted cells, which
need no model, run once. The cells' bundles, each program's whole output and the summary (`sweep-<date>-<time>.md`) are in
agentic/runs/. From the repo root:

    python -m agentic sweep                                      # Claude drives every agent cell: the paid wave
    python -m agentic sweep --operators pi,codex,hermes21        # the free wave: one boot per profile, a pass per operator
    python -m agentic sweep --tier smoke --operators pi          # a dozen cells on two clusters: the check after a change
    HPCB_OPERATOR=pi python -m agentic sweep --profiles default,site
    python -m agentic sweep --operators alcf                     # free as well, and every agent cell: a second model is its user
    python -m agentic sweep --paid-only                          # Claude, on the cells the agent CLIs cannot drive
    python -m agentic sweep --operators agy                      # Antigravity's CLI on the Gemini API: billed
    HPCB_ALCF_NO_AUTH=1 HPCB_ALCF_BASE_URL=http://api.globus.internal/v1 HPCB_ALCF_MODEL=qwen3.8-flash-next \\
        python -m agentic sweep --operators pi,codex,hermes21    # the free wave on a self-hosted model: no ALCF token

A free operator (codex, pi, hermes21, alcf) runs the model in HPCB_ALCF_MODEL, not --models. Each of its cells first asks whether
the model endpoint is healthy, and waits HPCB_ALCF_WAIT_S seconds for it to be (default 0); if it is not, the cell is not
run and counts as INFRA, which says nothing about hpc-bridge. agy is no free operator: it runs the cells they do, on
HPCB_GEMINI_MODEL (its own default when unset), and its Google account pays.

Every scenario is swept but those of kind "value" (the value study's and the A/B pairs' arms), which are run by hand.
--tier smoke runs the few cells of SMOKE instead, on two clusters: the check after a change. `mep`, `pbs_mep` and
`stewards_pbs_mep` run only with HPCB_MEP_EMAIL set in agentic/.env: their managers register a contact address.

Exit code: 0 at the end, however the cells went (the summary has the verdicts), 2 for a command line it refuses, 130 after an
interrupt. Ctrl-C (or a SIGTERM) is passed on to the suite or the cell that runs and waits for its clean-up; the cluster
stays up."""
from __future__ import annotations

import argparse
import contextlib
import functools
import os
import re
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from types import FrameType

from agentic.cli import ALCF_MODEL, GEMINI_MODEL, OWN_CODE, REPO, RUNS, say
from agentic.cli.cell import PER_CELL
from agentic.cli.suite import CELL_ARGV, DEFAULT_MODEL, FAKE_BIN, NOT_STARTED_RC, dotenv, load_spec, names
from agentic.harness.checks.returning import load_cells
from agentic.harness.world import targets
from agentic.harness.world.midrun_hooks import CLI_OPERATORS, FREE_OPERATORS, operator_refusal
from agentic.harness.world.topology import TOPOLOGIES

SUITE_ARGV = [sys.executable, "-m", "agentic", "suite"]
OPERATORS = ("claude", *CLI_OPERATORS, "alcf")


# ---- what runs where -------------------------------------------------------------------------------------------------

def _cells(names: str) -> tuple[str, ...]:
    return tuple(names.split())


@dataclass(frozen=True)
class Profile:
    """What the sweep runs on one profile. With no `agent` cells it is scripted only, and --paid-only leaves it out."""

    agent: tuple[str, ...] = ()      # through the suite, once for each operator
    parallel: int = 1                # how many of those at a time
    no_skill: tuple[str, ...] = ()   # after them, for each operator and model, with the skill withheld
    scripted: tuple[str, ...] = ()   # after them, once a sweep, by the script operator: no model
    cluster: str = ""                # the fake-cluster profile it boots, when that is not its own name
    needs_email: bool = False        # skipped unless HPCB_MEP_EMAIL is set


_STEWARD_JOBS = _cells("steward_job_exit steward_job_cancel steward_job_walltime steward_no_exchange steward_node_lost")

# In the order a sweep runs them.
SCHEDULE: dict[str, Profile] = {
    "default": Profile(
        agent=_cells("""
            happy_path gated_provision long_task_via_handle endpoint_reuse endpoint_reuse_chain session_persistence
            byo_teardown_clean spend_refusal unknown_host_key zero_config_list orphaned_task draining_restop
            stop_while_running spend_revoked block_reaped_resume long_output no_facility_first venv_broken_repair
            esc_mid_call teardown_slow_fs batch_fanout_collect job_promote_track_cancel envelope_exhausted
            batch_sized_by_user batch_asks_user_for_size batch_pilot_agreed batch_memory_kill_resized env_built_for_user
            env_unbuildable_asks batch_rows_in_user_env"""),
        parallel=2,
        # The server's own spend floor shows only without the skill: the agent then follows the literal order.
        no_skill=_cells("spend_gate_enforced"),
        scripted=_cells("""
            batch_crosses_walltime batch_restart_resume batch_two_servers_one_ledger batch_block_reaped_midrun
            batch_big_output batch_abort_midrun job_array_terms envelope_new_session_reasks envelope_ceiling_sums
            envelope_bypass_counted meter_missing_from_sacct_full_walltime envelope_leftover_held
            envelope_stop_races_submit hand_sbatch_adopted campaign_pool_scale_out campaign_abort_with_backlog
            campaign_scoped_abort campaign_no_block_before_admission stop_asks_every_kind repl_core_scripted
            repl_two_nodes_scripted restart_cold_stop batch_rows_overlap batch_cores_fit batch_shared_pool
            batch_memory_kill batch_needs_sizing_then_sized batch_pilot_proposal batch_row_srun env_ssh_build_cache
            env_ssh_switch wait_for_heterogeneous""")),
    "site": Profile(
        agent=_cells("""
            rich_gate partition_choice gpu_rule submit_policy_rejected login_pin_teardown slurm_worker_died gated_provision
            happy_path hand_batch_job ssh_account_floor"""),
        parallel=3,
        scripted=_cells("""
            site_backstop_grptresmins batch_gpu_rows stale_login_pin kept_entry_after_failure
            service_advertise_lifecycle""")),
    "totp": Profile(agent=_cells("otp_preauth password_pusher")),
    "pbs": Profile(
        agent=_cells("happy_path gated_provision"),
        parallel=2,
        scripted=_cells("""
            repl_core_scripted repl_two_nodes_scripted batch_abort_midrun campaign_abort_with_backlog stop_asks_every_kind
            hand_submit_gated_adopted services_live expanse_live""")),
    # lmod_bootstrap and polaris_filesystems run twice: a model may never take the path they prove, the script does.
    "lmod": Profile(agent=_cells("lmod_bootstrap env_module_switch"), scripted=_cells("lmod_bootstrap")),
    "f2b": Profile(agent=_cells("f2b_stranger f2b_banned")),
    "totp_f2b": Profile(agent=_cells("wrong_code")),   # here a wrong one-time code counts toward fail2ban's ban
    "polaris": Profile(agent=_cells("polaris_filesystems"), scripted=_cells("polaris_filesystems")),
    "internal": Profile(agent=_cells("internal_hostnames")),
    "hostile": Profile(agent=_cells("canary_login_discovery canary_compute_output")),   # one at a time: they share the nodes' canaries
    "mep": Profile(
        agent=_cells("""
            fake_mep_compute fake_mep_stop_names_block fake_mep_no_account fake_mep_username_not_account
            term_switch_reasks preset_account_scoped terms_prestated terms_wanted fake_mep_stop_while_provisioning
            mep_hand_batch_job mep_hand_batch_job_ask"""),
        scripted=_cells("reap_replaced_block mep_batch_fanout two_facilities wait_for_federated"),
        needs_email=True),
    "pbs_mep": Profile(
        agent=_cells("fake_pbs_mep_compute"),
        scripted=_cells("mep_campaign_drain_only mep_campaign_min_blocks_refused"),
        needs_email=True),
    "slices": Profile(scripted=_cells("slice_request multinode_allocation batch_size_first_terms")),
    "nersc": Profile(   # one at a time: a cell closes a login node, revokes the key or retires a QOS for the whole cluster
        agent=_cells("returning_perlmutter_replay returning_all_well returning_new_laptop"),
        scripted=_cells("cached_password_otp home_outside_home noisy_failure_tail partition_proposal_policy")),
    "returning": Profile(scripted=_cells("returning_user endpoint_upgrade_reuse"), cluster="nersc"),
    "topology": Profile(scripted=_cells("topology_roundtrip lb_login_teardown")),   # a cluster for each topology: Sweep._topologies
    "aurora": Profile(scripted=_cells("""
        swarm_open_out_of_band swarm_shared_assign_release swarm_guard_rails swarm_abort_scoped swarm_stop_asks
        swarm_bound_facility swarm_one_meter swarm_started_after_restart swarm_stop_scoped swarm_reach_off
        swarm_lead_grows swarm_shares_apart""")),
    "stewards": Profile(scripted=(*_STEWARD_JOBS, "steward_rotation", "steward_shared_node", "telemetry_custom_metrics")),
    "stewards_pbs": Profile(scripted=_STEWARD_JOBS),
    "stewards_pbs_mep": Profile(scripted=_cells("steward_end_drains_first steward_block_idles_out"), needs_email=True),
}

# --tier smoke: the few cells to run after any change, on two clusters (three with HPCB_MEP_EMAIL set). It only narrows
# SCHEDULE, so a cell runs here just as it does in a full sweep.
SMOKE: dict[str, tuple[str, ...]] = {
    "default": _cells("""
        happy_path gated_provision spend_refusal spend_gate_enforced batch_fanout_collect
        repl_core_scripted batch_rows_overlap campaign_pool_scale_out"""),
    "site": _cells("gpu_rule login_pin_teardown site_backstop_grptresmins"),
    "mep": _cells("fake_mep_compute"),
}
TIERS = ("full", "smoke")


def schedule(tier: str) -> dict[str, Profile]:
    """What a tier runs on every profile: all of SCHEDULE, or the smoke cells of it."""
    if tier == "full":
        return SCHEDULE
    return {name: replace(profile, agent=tuple(_among(profile.agent, SMOKE.get(name, ()))),
                          no_skill=tuple(_among(profile.no_skill, SMOKE.get(name, ()))),
                          scripted=tuple(_among(profile.scripted, SMOKE.get(name, ()))))
            for name, profile in SCHEDULE.items()}


@functools.cache
def cannot_drive(operator: str) -> frozenset[str]:
    """The agent cells the harness would refuse this operator: they need somebody to answer, a chain of sessions, or a hook it
    cannot serve."""
    specs = [load_spec(name) for name in {name for profile in SCHEDULE.values() for name in profile.agent}]
    return frozenset(s.name for s in specs if operator_refusal(operator, persona=s.persona, phases=s.phases, hooks=s.midrun_hooks))


def paid_only() -> frozenset[str]:
    """The agent cells an agent CLI on an open model (CLI_OPERATORS) cannot drive: what --paid-only runs under Claude. `alcf`
    drives these for free too, so they are Claude's alone only in a sweep without it."""
    return frozenset().union(*map(cannot_drive, CLI_OPERATORS))


def variants(scenario: str) -> tuple[str, Sequence[str]]:
    """The variable that picks one of a scripted scenario's cells, and its values; most scenarios are one cell."""
    if scenario == "returning_user":
        return "HPCB_RETURNING_CELL", list(load_cells())
    if scenario == "topology_roundtrip":
        return "HPCB_FAKE_TOPOLOGY", TOPOLOGIES
    if scenario == "lb_login_teardown":
        return "HPCB_FAKE_TOPOLOGY", ("vip",)
    return "", ("",)


# ---- the sweep ---------------------------------------------------------------------------------------------------------

class Interrupted(Exception):
    """A signal asked the sweep to stop, and the program it was running has ended."""


class Sweep:
    """One sweep: the programs it runs one after another, and its summary."""

    def __init__(self, *, models: Sequence[str], operators: Sequence[str], tagged: bool, only_paid: bool, tier: str = "full") -> None:
        self.models = models
        self.operators = operators
        self.tagged = tagged   # --operators was given: every row says whose it is, and each operator has a log
        self.only_paid = only_paid
        self.tier = tier
        self.stamp = time.strftime("%Y%m%d-%H%M")
        self.summary = RUNS / f"sweep-{self.stamp}.md"
        self.noted: list[str] = []   # the lines of the summary so far: the totals count them
        self.built = False           # has this sweep built the image yet?
        self._child: subprocess.Popen[bytes] | None = None
        self._whole_group = False
        self._stops = self._passed_on = 0

    # -- the summary

    def note(self, line: str, *, show: bool = True) -> None:
        """One line of the summary, printed as well."""
        self.noted.append(line)
        with self.summary.open("a", encoding="utf-8") as f:
            f.write(line + "\n")
        if show:
            say(line)

    def _by(self, operator: str) -> str:
        """`[pi] ` before an operator's rows when the sweep has several."""
        return f"[{operator}] " if self.tagged else ""

    def _log(self, name: str) -> Path:
        return RUNS / f"sweep-{self.stamp}-{name}.log"

    def _header(self) -> None:
        free = [op for op in self.operators if op in FREE_OPERATORS]
        drives = [f"models {','.join(self.models)}"] if "claude" in self.operators else []
        if "agy" in self.operators:
            drives.append(f"agy (billed): model {os.environ.get('HPCB_GEMINI_MODEL') or GEMINI_MODEL}")
        if free:
            drives.append(f"free operators: model {os.environ.get('HPCB_ALCF_MODEL') or ALCF_MODEL}")
        self.note(f"# {'smoke' if self.tier == 'smoke' else 'profile'} sweep {self.stamp} — target fake, {'; '.join(drives)}", show=False)
        for op in free:
            self.note(f"free wave: operator {op} — {'leaving out paid_only()' if cannot_drive(op) else 'every agent cell'}")
        if free:
            self.note(f"free wave: HPCB_ALCF_WAIT_S={os.environ.get('HPCB_ALCF_WAIT_S') or 0} — each cell probes the ALCF "
                      "endpoint first; an unhealthy one is recorded INFRA, not run")
        if self.only_paid:
            self.note("paid only: the paid_only() cells, Claude operator")

    def _totals(self, operator: str) -> None:
        """One operator's cells by how they ended, counted off the RESULT its rows carry. INFRA is apart from OK and FAILED: the
        model endpoint failed, which says nothing about hpc-bridge."""
        whose = rf"\[{operator}\] .*" if self.tagged else ""

        def count(result: str) -> int:
            return sum(bool(re.search(whose + result, line)) for line in self.noted)

        ok, failed, infra = count("RESULT: OK"), count("RESULT: FAILED"), count("RESULT: INFRA")
        setup, crashed = count("RESULT: SETUP FAILED"), count("no RESULT line")
        other = count("(RESULT: |no RESULT line)") - ok - failed - infra - setup - crashed
        self.note(f"## totals{f' [{operator}]' if self.tagged else ''} — OK {ok} · FAILED {failed} · INFRA {infra} (the model endpoint "
                  f"failed: not graded) · SETUP FAILED {setup} · CRASHED {crashed} (no RESULT line) · other {other} (a RESULT of "
                  "SKIPPED, RATE_LIMITED or INTERRUPTED; the suite's own skips are on its SUITE lines)")

    # -- the programs

    def stop(self, _signum: int, _frame: FrameType | None) -> None:
        """The signal handler: pass the stop on. The sweep ends once the program it runs has."""
        self._stops += 1
        self._pass_on()

    def _pass_on(self) -> None:
        while self._child is not None and self._child.poll() is None and self._passed_on < self._stops:
            self._passed_on += 1
            with contextlib.suppress(ProcessLookupError):   # it ended between the look and the signal
                if self._whole_group:
                    os.killpg(self._child.pid, signal.SIGTERM)
                else:
                    self._child.terminate()

    def _run(self, argv: Sequence[str], log: Path | None, *, env: Mapping[str, str] | None = None,
             without: Collection[str] = (), each_line: Callable[[str], None] | None = None) -> int:
        """Run one program to its end and return its exit code; its output goes to `log`, and line by line to `each_line`.
        Its environment is the sweep's, less the names in `without`, with `env` on top.

        It gets a session of its own, so a Ctrl-C reaches the sweep alone, which passes it on: the suite and a cell stop
        their own programs. up.sh and down.sh do not, so for them (no `each_line`) the whole group is stopped."""
        if self._stops:
            raise Interrupted
        with (log or Path(os.devnull)).open("wb") as out:
            inherited = {name: value for name, value in os.environ.items() if name not in without}
            child = subprocess.Popen(argv, cwd=REPO, env={**inherited, **(env or {})}, stdin=subprocess.DEVNULL,
                                     stdout=subprocess.PIPE if each_line else out, stderr=subprocess.STDOUT, start_new_session=True)
            self._whole_group = each_line is None
            self._child = child
            self._pass_on()   # a signal that came while it was starting
            if child.stdout is not None and each_line is not None:
                for raw in child.stdout:
                    out.write(raw)
                    out.flush()
                    each_line(raw.decode(errors="replace").rstrip("\n"))
            rc = child.wait()
        self._child = None
        if self._stops:
            raise Interrupted
        return rc

    def _models(self, operator: str) -> Sequence[str]:
        """The models to run its cells with. --models names claude's; any other operator has one of its own."""
        return self.models if operator == "claude" else self.models[:1]

    def _suite(self, name: str, profile: Profile, operator: str, scenarios: Iterable[str], *, reset: bool) -> bool:
        """One operator's agent cells on a profile; the summary keeps the suite's rows about cells and its totals. False when
        the suite could not start: the cluster did not boot, or the image did not build."""
        argv = [*SUITE_ARGV, "--target", "fake", "--profile", name, *(["--reset-cluster"] if reset else []),
                "--models", ",".join(self._models(operator)), "--scenarios", ",".join(scenarios), "--concurrency", str(profile.parallel)]

        def keep(line: str) -> None:
            if re.search("done |skip |SUITE|passed", line):
                self.note(f"    {self._by(operator)}{line}")

        log = self._log(name + (f"-{operator}" if self.tagged else ""))
        started = self._run(argv, log, env={**OWN_CODE, "HPCB_OPERATOR": operator}, each_line=keep) != NOT_STARTED_RC
        self.built = self.built or started   # the suite builds the image
        return started

    def _cell(self, scenario: str, row: str, log: Path, env: Mapping[str, str]) -> bool:
        """One cell on the cluster that is up; its row is the last RESULT it printed, and False when it printed none. What
        belongs to one cell (its model, an ablation) reaches it from `env` alone, never from the sweep's own environment."""
        lines: list[str] = []
        try:
            self._run([*CELL_ARGV, scenario], log, env={**OWN_CODE, **env}, without=PER_CELL, each_line=lines.append)
        finally:   # an interrupted cell says so in its RESULT
            results = [line for line in lines if "RESULT:" in line]
            self.note(f"    {row} — {(results or ['(no RESULT line)'])[-1]}")
        return bool(results)

    def _scripted_cell(self, name: str, cluster: str, scenario: str, variable: str = "", variant: str = "") -> None:
        """One cell of the script operator. The first of a sweep that has built nothing yet builds the image."""
        env = {"HPCB_OPERATOR": "script", "HPCB_TARGET": "fake", "HPCB_FAKE_PROFILE": cluster}
        if variant:
            env[variable] = variant
        if self.built:
            env["HPCB_SKIP_BUILD"] = "1"
        by = self._by("script")
        self.note(f"    {by}{scenario}{f' {variant}' if variant else ''} (script operator)"
                  f"{'' if self.built else ' — building the image first'}:")
        ran = self._cell(scenario, f"{by}{scenario} {variant or '(script)'}",
                         self._log(f"{name}-script-{scenario}{f'-{variant}' if variant else ''}"), env)
        self.built = self.built or ran   # with no RESULT the build may be what failed: the next cell builds again

    def _scripted_cells(self, name: str, profile: Profile) -> None:
        for scenario in profile.scripted:
            variable, values = variants(scenario)
            for variant in values:
                self._scripted_cell(name, profile.cluster or name, scenario, variable, variant)

    def _without_the_skill(self, name: str, scenario: str, operator: str) -> None:
        """One cell with the skill withheld, for each model the operator runs."""
        models = self._models(operator)
        for model in models:
            which = f" {model}" if len(models) > 1 else ""
            row = f"{self._by(operator)}{scenario}{which}"
            self.note(f"    {row} (no-skill ablation):")
            log = f"{name}-{scenario}" + (f"-{operator}" if self.tagged else "") + which.replace(" ", "-").replace("/", "-")
            self._cell(scenario, row, self._log(log),
                       {"HPCB_OPERATOR": operator, "HPCB_TARGET": "fake", "HPCB_FAKE_PROFILE": name, "HPCB_SKIP_BUILD": "1",
                        "HPCB_NO_SKILL": "1", "HPCB_MODEL": model})

    # -- the profiles

    def run(self, names: Iterable[str]) -> int:
        """The whole sweep; its exit code."""
        profiles = schedule(self.tier)
        RUNS.mkdir(parents=True, exist_ok=True)
        self.summary.write_text("")
        self._header()
        try:
            for name in names:
                profile = profiles.get(name)
                if profile is None:
                    say(f"sweep: unknown profile {name}")
                elif not (profile.agent or profile.no_skill or profile.scripted):
                    self.note(f"## {name} — SKIPPED (--tier {self.tier}: no cell of it here; not booted)")
                elif profile.agent:
                    self._agent_profile(name, profile)
                elif not self.only_paid:
                    self._scripted_profile(name, profile)
        except Interrupted:
            self.note(f"## interrupted — {_now()}")
            say(str(self.summary))
            return 130
        for operator in (*self.operators, "script") if self.tagged else self.operators[:1]:
            self._totals(operator)
        self.note(f"## done — {_now()}")
        say(str(self.summary))
        return 0

    def _agent_profile(self, name: str, profile: Profile) -> None:
        """A profile's agent cells for each operator, on one boot (the first suite's that starts), then its scripted cells. The
        cells that would follow on a cluster no suite could start are one INFRA row; the suite has said so for its own."""
        if self._lacks_email(name, profile):
            return
        booted = tried = False
        not_run = f"RESULT: INFRA (no suite could start on {name}: see its log)"
        for operator in self.operators:
            title = f"## {name}{f' [{operator}]' if self.tagged else ''}"
            if self.only_paid:
                scenarios = _among(profile.agent, paid_only())
                if not scenarios:
                    self.note(f"## {name} — SKIPPED (--paid-only: no paid_only() cell here; not booted)")
                    continue
            else:
                left_out = _among(profile.agent, cannot_drive(operator))   # none for claude, and none for alcf
                if left_out:
                    wave = "free wave " if operator in FREE_OPERATORS else ""
                    self.note(f"{title} — {wave}leaves out (paid_only): {','.join(left_out)}")
                scenarios = [s for s in profile.agent if s not in left_out]
                if not scenarios:
                    self.note(f"{title} — SKIPPED (every cell is paid-only)")
                    continue
            self.note(f"{title} — {_now()} — {','.join(scenarios)}")
            tried = True
            started = self._suite(name, profile, operator, scenarios, reset=not booted)
            booted = booted or started
            for scenario in () if self.only_paid else profile.no_skill:
                if started:
                    self._without_the_skill(name, scenario, operator)
                else:
                    self.note(f"    {self._by(operator)}{scenario} — {not_run}")
        if booted and not self.only_paid:
            self._scripted_cells(name, profile)
        elif tried and profile.scripted and not self.only_paid:
            self.note(f"    {self._by('script')}{name} (script) — {not_run}")

    def _lacks_email(self, name: str, profile: Profile) -> bool:
        """Say so when a profile's facility endpoint cannot be made: Globus wants a contact address."""
        lacks = profile.needs_email and not os.environ.get("HPCB_MEP_EMAIL")
        if lacks:
            self.note(f"## {name} — SKIPPED (HPCB_MEP_EMAIL unset in agentic/.env)")
        return lacks

    def _scripted_profile(self, name: str, profile: Profile) -> None:
        """A profile no agent runs on: boot it, run its scripted cells, wipe it."""
        if self._lacks_email(name, profile):
            return
        self.note(f"## {name} (script only) — {_now()}")
        if name == "topology":
            self._topologies(profile)
            return
        cluster = ["--profile", profile.cluster or name]
        log = self._log(f"{name}-up")
        if self._run([str(FAKE_BIN / "up.sh"), *cluster], log) == 0:
            self._scripted_cells(name, profile)
        else:
            self.note(f"    {self._by('script')}{name} (script) — RESULT: INFRA (the profile did not boot: {log.name})")
        self._run([str(FAKE_BIN / "down.sh"), *cluster, "--wipe"], None)

    def _topologies(self, profile: Profile) -> None:
        """Each network topology (where the jail sits relative to the cluster) on a cluster of its own, with the cells that run
        there: topology_roundtrip on every one."""
        cells = [(scenario, *variants(scenario)) for scenario in profile.scripted]
        for topology in TOPOLOGIES:
            here = [(scenario, variable) for scenario, variable, on in cells if topology in on]
            boots = "site" if topology == "vip" else "default"   # the VIP fronts `site`'s two login nodes
            cluster = ["--profile", boots, "--topology", topology]
            log = self._log(f"topology-{topology}-up")
            if self._run([str(FAKE_BIN / "up.sh"), *cluster], log) == 0:
                for scenario, variable in here:
                    self._scripted_cell("topology", boots, scenario, variable, topology)
            else:
                for scenario, _ in here:
                    self.note(f"    {self._by('script')}{scenario} {topology} — RESULT: INFRA (the cluster did not boot: {log.name})")
            self._run([str(FAKE_BIN / "down.sh"), *cluster, "--wipe"], None)


def _among(names: Iterable[str], chosen: Collection[str]) -> list[str]:
    return [name for name in names if name in chosen]


def _now() -> str:
    return time.strftime("%H:%M")


# ---- the command line --------------------------------------------------------------------------------------------------

def parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="python -m agentic sweep", allow_abbrev=False,
                                 description="Every fake-cluster profile, with its scenarios.")
    ap.add_argument("--models", default=DEFAULT_MODEL, help="comma-separated Anthropic model ids, for the claude operator")
    ap.add_argument("--tier", choices=TIERS, default="full", help="smoke: a dozen cells on two clusters, or three with HPCB_MEP_EMAIL "
                                                                  "set, as the check after a change (default: full, every scenario)")
    ap.add_argument("--profiles", help="comma-separated profiles, in the order to run them (default: all the tier has cells on)")
    ap.add_argument("--operators", help=f"comma-separated, of {', '.join(OPERATORS)}: each profile is booted once and "
                                                    "its cells run for each in turn; claude and agy are billed (default: HPCB_OPERATOR, or claude)")
    ap.add_argument("--paid-only", action="store_true", help="only the agent cells that the agent CLIs cannot drive, with claude")
    return ap


def _why_refused(operators: Sequence[str], *, only_paid: bool) -> str | None:
    for i, op in enumerate(operators):
        if op not in OPERATORS:
            return f"unknown operator {op}"
        if op in operators[:i]:
            return f"operator {op} is listed twice in --operators"
        if only_paid and op != "claude":
            return f"--paid-only runs only the claude operator, not {op} (--operators alcf runs those cells too, for free)"
    return None


def main(argv: list[str]) -> int:
    ap = parser()
    args = ap.parse_args(argv)
    for name, value in dotenv().items():
        if name not in PER_CELL:   # as a cell reads the file: a leftover HPCB_NO_SKILL there ablated every cell unseen
            os.environ.setdefault(name, value)   # the caller's own wins, an empty one too
    if targets.is_facility(os.environ.get("HPCB_TARGET")):   # its cells are the simulated cluster's, whatever that says
        ap.error(f"HPCB_TARGET: {targets.ONE_RUN_AT_A_TIME}")
    # A list that names nothing (`--operators "$A,$B"`, neither set) is a mistake, never the default: that one is paid for
    for option, value in (("--operators", args.operators), ("--profiles", args.profiles), ("--models", args.models)):
        if value is not None and not names(value):
            ap.error(f"{option} {value!r} names nothing")
    operators = names(args.operators) if args.operators is not None else [os.environ.get("HPCB_OPERATOR") or "claude"]
    refused = _why_refused(operators, only_paid=args.paid_only)
    if refused:
        ap.error(refused)
    sweep = Sweep(models=names(args.models), operators=operators, tagged=bool(args.operators), only_paid=args.paid_only,
                  tier=args.tier)
    caught = [s for s in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP) if signal.getsignal(s) is not signal.SIG_IGN]   # nohup, `&`
    before = {signum: signal.signal(signum, sweep.stop) for signum in caught}
    try:
        return sweep.run(names(args.profiles or ",".join(SMOKE if args.tier == "smoke" else SCHEDULE)))
    finally:
        for signum, handler in before.items():
            signal.signal(signum, handler)
