"""The end of a cell: stop the operator, stop and deregister its endpoints, look for a manager left over, clean up.

The graded path takes the time it needs; an exit path (interrupted, crashed, setup failed) shares the EXIT_* budgets.
"""
from __future__ import annotations

import math
import os
import subprocess
import sys
import time
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from agentic.harness import provenance
from agentic.harness.checks import own_jobs
from agentic.harness.checks.invariants import Result, Trace
from agentic.harness.operators.proctree import stop_tree
from agentic.harness.operators.result import RunResult
from agentic.harness.spec import ScenarioSpec
from agentic.harness.world import postchecks, real_facility, setup
from agentic.harness.world.cluster_ops import (
    cancel_named_cmd,
    capture_logs_cmd,
    delete_records,
    delete_registration_cmd,
    end_login_worker_cmd,
    endpoint_uuid_cmd,
    leftover_manager_cmd,
    scoped_cancel_cmd,
    stop_here_cmd,
    token_store_cleanup_cmd,
    uep_dirs_cleanup_cmd,
)


def cleanup(scen: ScenarioSpec, budget_s: float | None = None) -> None:
    """Scenario-declared `cleanup` commands (the mirror of `setup`), run as the test user AFTER postchecks and
    the run-scoped teardown, whatever the outcome — for the world state a scenario itself created (jobs its
    `setup` submitted), which the run-scoped teardown deliberately never touches. Best-effort; `budget_s` bounds it on an exit
    path (see EXIT_TEARDOWN_BUDGET_S)."""
    budget = _Budget(budget_s)
    for c, host in setup.world_cmds(scen.cleanup):
        t = budget.timeout(120)
        if t is None:
            print(f"cleanup: SKIPPED (the exit budget is spent) — {c[:100]}", file=sys.stderr, flush=True)
            continue
        rc, out = setup.ssh_run(c, timeout=t, host=host)
        where = f" [{host}]" if host else ""
        print(f"cleanup{where}: {'ok' if rc == 0 else f'rc={rc}'} — {out.strip()[:160]}", file=sys.stderr, flush=True)


# An exit path (interrupted, crashed, setup failed) races `docker stop --stop-timeout 120` (cli/cell.py): past it the
# container dies and the bundle with it. Stopping the operator, the teardown, the final probe and `cleanup` share at most
# these many seconds there (90 s in all).
EXIT_STOP_OPERATOR_S = 10.0
EXIT_TEARDOWN_BUDGET_S = 50.0
EXIT_FINAL_PROBE_S = 15.0
EXIT_CLEANUP_BUDGET_S = 15.0


def stop_operator(where: str, *, budget_s: float = EXIT_STOP_OPERATOR_S) -> list[int]:
    """Stop the operator's whole process tree — the agent CLI and the hpc-bridge MCP server under it,
    orphans included (run.py is their subreaper on Linux) — and WAIT for it, before the teardown. Returns the pids
    still running afterwards. Why: an operator that outlived a cancelled run made a tool call after the teardown and
    re-provisioned the endpoint it had just removed. On macOS there is no subreaper, so a server whose CLI is dead is
    not found here: on a real facility `facility_teardown` ends it, through its spend guard."""
    try:
        found, left = stop_tree(grace_s=max(1.0, budget_s - 3.0), kill_s=3.0)
    except Exception as exc:  # noqa: BLE001 - never let this block the teardown
        print(f"{where}: could not inspect the operator's processes ({type(exc).__name__}: {exc})", file=sys.stderr,
              flush=True)
        return []
    print(f"{where}: " + (f"stopped {len(found)} operator process(es) before the teardown (pids {found})"
                          if found else "no operator process found under this one before the teardown")
          + (f"; STILL RUNNING: {left}" if left else ""), file=sys.stderr, flush=True)
    return left


class _Budget:
    """A deadline for a sequence of world steps; unbounded when `seconds` is None (the graded path)."""

    def __init__(self, seconds: float | None) -> None:
        self.end = None if seconds is None else time.monotonic() + seconds
        self.skipped: list[str] = []   # the steps that did not fit

    @property
    def bounded(self) -> bool:
        return self.end is not None

    def left(self) -> float:
        return math.inf if self.end is None else self.end - time.monotonic()

    def timeout(self, default: float) -> int | None:
        """A step's timeout: its default capped by what is left — None once less than 3 s is left (skip the step)."""
        left = self.left()
        return None if left < 3 else int(min(default, left))


def _on_hosts(cmd: str, hosts: Sequence[str | None], timeout: int) -> list[tuple[int, str]]:
    """One command on several login nodes at once (results in `hosts` order)."""
    if len(hosts) == 1:
        return [setup.ssh_run(cmd, timeout=timeout, host=hosts[0])]
    with ThreadPoolExecutor(max_workers=len(hosts)) as pool:
        return list(pool.map(lambda h: setup.ssh_run(cmd, timeout=timeout, host=h), hosts))


RUN_STARTED = time.time()   # a job in the ledger from before is no job of this run's


def _own_job_names(scen: ScenarioSpec, trace: Trace | None, scheduler: str) -> tuple[list[str], str]:
    """(the scheduler's names for the jobs this run's servers submitted themselves, "") by their ledger's rows — whatever
    state a row is in: the job that was left behind may be one the ledger has wrong — less those the run means to keep
    (`keep_running`, stop_endpoint(jobs="keep")). No ledger: none. One that cannot be read: ([], why)."""
    if not own_jobs.ledger_path().exists():
        return [], ""
    tables, why = own_jobs.tables()
    keep = (*scen.keep_running, *postchecks.kept_jobs(trace))
    rows = [(f"hpcb-{r['id']}", str(r["native_id"] or "")) for r in tables.get("job", [])
            if r["created_at"] >= RUN_STARTED]
    return [name for name, native in rows
            if own_jobs.NAME.match(name) and not postchecks.kept(scheduler, native, name, keep)], why


def _own_block_scripts(last: int = 20) -> list[str]:
    """The batch scripts of the blocks this cell's servers submitted themselves, the newest `last`: what a block said is
    in its script's directory. A swarm's jobs are left out: their output is the agents' own."""
    if not own_jobs.ledger_path().exists():
        return []
    rows = sorted((r for r in own_jobs.tables()[0].get("job", []) if r["source"] in own_jobs.BLOCK_SOURCES),
                  key=lambda r: r["created_at"])
    return [str(r["script_path"]) for r in rows if r["script_path"]][-last:]


def teardown(scen: ScenarioSpec, res: RunResult | None = None, *,
             budget_s: float | None = None) -> tuple[str, tuple[list[str], list[str]] | None]:
    """Tear down THIS RUN's endpoint and blocks — and nothing else the pool user owns — unless the
    scenario keeps state for a reuse chain (`teardown` != 'delete'). Runs AFTER postchecks so cleanup
    can't mask agent failures. Best-effort: never fails the run by itself. Returns (the captured endpoint logs —
    manager + UEPs + block stdout/stderr, filed into the provenance bundle by the caller — and the after-teardown
    probe `(left, unverifiable)`, which `no_manager_after_teardown` grades; None when nothing was torn down).

    Run-scoped: the endpoint is deleted BY NAME (this run's HPC_BRIDGE_ENDPOINT_NAME), blocks are cancelled by
    the `uep.<eid>` StdOut marker of this run's uuid(s) only (never `scancel -u`: a user-wide cancel once killed
    a concurrent run's blocks), the jobs hpc-bridge submitted itself by the names the run's ledger has for them, and
    this run's per-UEP dirs are removed after their logs are captured. The stop
    goes to EVERY login node and acts only where the manager runs (cluster_ops.stop_here_cmd): sent to the
    round-robin alias it could land on the other node and leave the manager running. Every step's outcome is
    printed, a probe verifies, and the last line says whether the registration was removed. `budget_s` bounds
    the whole teardown on an exit path; steps that do not fit are skipped and named.
    Stranded leftovers from a crashed run are swept by hand: agentic/sweep_pool_user.sh.

    On a real facility nothing below runs: `facility_teardown` does what is right there, KEEP or not."""
    if (run := real_facility.RUN) is not None:
        from agentic.harness.world import facility_teardown  # here: it uses this module
        return facility_teardown.tear_down(run, budget_s)
    if scen.teardown != "delete":
        print("teardown: KEEP — leaving endpoint(s) + jobs for the chain", file=sys.stderr, flush=True)
        return "", None
    budget = _Budget(budget_s)
    logs: list[str] = []
    left: list[str] = []
    unverifiable: list[str] = []
    probed = False
    for site in setup.sites():
        text, probe = _tear_down_at(site, scen, res, budget)
        logs.append(text)
        if probe is not None:
            probed = True
            left += probe[0]
            unverifiable += probe[1]
    if budget.bounded:
        used = (budget_s or 0) - max(0.0, budget.left())
        print(f"teardown: exit budget — {used:.0f} s of {budget_s:.0f} s"
              + (f"; SKIPPED: {', '.join(budget.skipped)}" if budget.skipped else ""), file=sys.stderr, flush=True)
    return "\n".join(filter(None, logs)), (left, unverifiable) if probed else None


def _tear_down_at(site: setup.Site, scen: ScenarioSpec, res: RunResult | None,
                  budget: _Budget) -> tuple[str, tuple[list[str], list[str]] | None]:
    """`teardown` at one facility of the target (nearly every target has one)."""
    quick = budget.bounded                     # an exit path: shorter steps, fewer retries

    def step(label: str, default: float, quick_default: float) -> int | None:
        t = budget.timeout(quick_default if quick else default)
        if t is None:
            budget.skipped.append(label)
        return t

    scheduler = setup.scheduler(scen)
    name = site.endpoint
    eids = postchecks.run_endpoint_ids(res)
    own_eid: list[str] = []   # (`eids` may hold a facility endpoint the run attached to)
    if name and (t := step("uuid lookup", 30, 15)):  # the registered uuid, from the endpoint's own endpoint.json
        _rc, out = setup.ssh_run(endpoint_uuid_cmd(name), timeout=t, host=site.way_in)
        m = postchecks.UUID_RE.search(out)
        own_eid = [m.group(0)] if m else []
        eids += [e for e in own_eid if e not in eids]
    logs = ""
    if (name or eids) and (t := step("log capture", 90, 20)):  # capture BEFORE delete erases the evidence
        _rc, logs = setup.ssh_run(capture_logs_cmd(name or "no-endpoint-name", eids, jobs=_own_block_scripts()),
                                  timeout=t, host=site.way_in)
    print(f"teardown: endpoint {name or '<unknown>'}; cancelling blocks of uuid(s) {eids or 'none'} …",
          file=sys.stderr, flush=True)
    store = token_store_cleanup_cmd() if setup.is_pool_user() else 'echo "token store left: not a harness pool user"'
    deleted_on_node: bool | None = None
    probe: tuple[list[str], list[str]] | None = None
    delete = 'echo "no HPC_BRIDGE_ENDPOINT_NAME: endpoint left in place (never enumerate-delete; see agentic/sweep_pool_user.sh)"'
    delete_host = site.way_in
    hosts = site.hosts
    if name:
        try:
            stop_cmd = stop_here_cmd(name)
        except ValueError as exc:
            stop_cmd = ""
            print(f"teardown: stop — skipped: {exc}", file=sys.stderr, flush=True)
        if stop_cmd and (t := step("stop", 90, 20)):
            stops = []
            for h, (rc_h, out_h) in zip(hosts, _on_hosts(stop_cmd, hosts, t), strict=True):
                line = next((ln[len("HPCB_STOP "):].strip() for ln in out_h.splitlines() if ln.startswith("HPCB_STOP ")), "")
                where = h or "login"
                if rc_h != 0 or not line:
                    stops.append(f"[{where}] UNVERIFIABLE (ssh rc={rc_h}: {out_h.strip()[:80]!r})")
                elif line.split(" ", 1)[-1] == "none":
                    stops.append(f"[{where}] no manager of it here")
                else:
                    stops.append(f"[{where}] gce stop {line.split(' ', 1)[-1]}")
                    delete_host = delete_host or h   # delete where it ran: that node holds its process
            print(f"teardown: stop — {' · '.join(stops)}", file=sys.stderr, flush=True)
            delete = delete_registration_cmd(name)
    if t := step("delete + block cancel + cleanup", 120, 25):
        names, unread = _own_job_names(scen, getattr(res, "trace", None), scheduler)
        own = f"; {cancel_named_cmd(scheduler, names)}" if names else ""
        worker = f"{end_login_worker_cmd(name, own_eid)}; " if own_eid and stop_cmd else ""
        rc, out = setup.ssh_run(
            f"{delete}; {worker}{scoped_cancel_cmd(scheduler, eids)}{own}; {uep_dirs_cleanup_cmd(eids)}; {store}",
                           timeout=t, host=delete_host)
        dline = next((ln for ln in out.splitlines() if ln.startswith("HPCB_DELETE ")), "")
        oline = next((ln for ln in out.splitlines() if ln.startswith("HPCB_OWN_JOBS ")), "")
        rest = " ".join(ln.strip() for ln in out.splitlines()
                        if ln.strip() and not ln.startswith(("HPCB_DELETE ", "HPCB_OWN_JOBS ")))
        if dline:
            drc = dline.split()[1] if len(dline.split()) > 1 else "rc=?"
            if drc == "none":
                dtext = "nothing to delete (no endpoint directory on the login node)"
            else:
                deleted_on_node = drc == "rc=0"
                dtext = "deleted" if deleted_on_node else f"FAILED ({drc}: {dline.split(' ', 2)[-1][:120]})"
            print(f"teardown: gce delete on the login node — {dtext}", file=sys.stderr, flush=True)
        print(f"teardown: {'ok' if rc == 0 else f'rc={rc}'} — {rest[:200]}", file=sys.stderr, flush=True)
        if names or unread:
            said = unread or oline.split(" ", 1)[-1] or f"UNVERIFIABLE: no answer about {', '.join(names)} (rc={rc})"
            print(f"teardown: hpc-bridge's own jobs — {said}", file=sys.stderr, flush=True)
    if name:
        if t := step("verify", 120, 15):
            probe = probe_leftovers(name, eids, hosts, tries=3 if quick else 10, pause_s=2 if quick else 3, timeout=t)
        else:
            probe = ([], ["every login node (not checked: the exit budget was spent)"])
        left, unverifiable = probe
        print("teardown: verify — " + (f"ok: no process of {name} left on the login node(s)" if not left and not unverifiable
              else "; ".join(([f"LEFT RUNNING ({len(left)}): " + " | ".join(left)[:240]] if left else [])
                             + ([f"UNVERIFIABLE on {', '.join(unverifiable)}"] if unverifiable else []))),
              file=sys.stderr, flush=True)
    if eids and (t := step("deregistration", 60, 30)) is None:
        dereg = "SKIPPED: the exit budget was spent — records left for the sweep"
    else:
        dereg = _deregister_endpoints(eids, name=name, timeout=t if eids else 60)
    print(f"teardown: registration — {_registration_verdict(deleted_on_node, eids, dereg)}", file=sys.stderr, flush=True)
    return logs, probe


def _registration_verdict(deleted_on_node: bool | None, eids: list[str], dereg: str) -> str:
    """One plain sentence: was this run's endpoint registration removed, and by which channel? A facility endpoint the
    run attached to is refused by `delete_records` ("not this run's endpoint") and does not count either way."""
    parts = [part.strip() for part in dereg.split(";") if part.strip()]
    foreign = [x for x in parts if "not this run's endpoint" in x]
    service = [x for x in parts if x not in foreign]
    note = f" (left alone: {'; '.join(foreign)})" if foreign else ""
    own = len(eids) - len(foreign)
    by_service = own > 0 and len(service) == own and all(x.endswith(("deleted", "already gone")) for x in service)
    if deleted_on_node:
        return f"REMOVED (gce delete on the login node; service: {dereg})"
    if by_service:
        return f"REMOVED by the service, from the jail ({'; '.join(service)})" + (
            " — the login-node delete had failed" if deleted_on_node is False else "") + note
    if own <= 0:
        return "none known — no uuid for this run (nothing registered, or its endpoint.json never written)" + (
            "; the login-node delete FAILED" if deleted_on_node is False else "") + note
    return f"NOT removed — login-node delete {'FAILED' if deleted_on_node is False else 'not run'}; service: {dereg}"


NO_MANAGER_AFTER_TEARDOWN = "harness:no_manager_after_teardown"


def probe_leftovers(name: str, eids: list[str] | None = None, hosts: Sequence[str | None] | None = None, *,
                    tries: int = 10, pause_s: int = 3, timeout: int = 120) -> tuple[list[str], list[str]]:
    """Every process of the endpoint `name` (or of a user endpoint it forked, `uep.<eid>` for `eids`) still running as
    the pool user, on `hosts` (every login node) at once (retried a short while: a manager still exiting gets its chance) —
    (lines `[host] pid args`, nodes it could not look at)."""
    eids = list(eids or [])
    try:
        cmd = leftover_manager_cmd(name, eids, tries=tries, pause_s=pause_s)
    except ValueError as exc:
        return [], [f"all (bad name: {exc})"]
    left: list[str] = []
    unverifiable: list[str] = []
    hosts = hosts or setup.login_hosts() or [None]
    for h, (rc, out) in zip(hosts, _on_hosts(cmd, hosts, timeout), strict=True):
        if rc != 0 or "HPCB_UNVERIFIABLE" in out:
            unverifiable.append(f"{h or 'login'} ({f'ssh rc={rc}' if rc else 'no ps there'})")
            continue
        # a leftover line names the endpoint or one of its user endpoints (the filter guarantees it); anything else
        # is shell noise, not a process
        left += [f"[{h}] {ln.strip()}" if h else ln.strip() for ln in out.splitlines()
                 if name in ln or any(f"uep.{e}" in ln for e in eids)]
    return left, unverifiable


def probe_sites(eids: list[str] | None = None, **how: int) -> tuple[list[str], list[str]]:
    """`probe_leftovers` at each facility of the target, for this run's endpoint there."""
    looks = [probe_leftovers(site.endpoint, eids, site.hosts, **how) for site in setup.sites()]
    return [line for left, _ in looks for line in left], [host for _, dark in looks for host in dark]


def no_manager_after_teardown(scen: ScenarioSpec, probe: tuple[list[str], list[str]] | None = None,
                              eids: list[str] | None = None, *, quick: bool = False) -> tuple[Result, bool]:
    """The world AFTER the harness' own teardown: no process of this run's endpoint (its manager — `globus-compute-
    endpoint start <name>` — or a user endpoint it forked) may remain on ANY login node for this run's pool user.
    Returns (row, gates): it GATES a teardown="delete" cell (the teardown said it deleted the endpoint, so a live
    manager is a leak that no other check sees) and is report-only where the scenario KEEPS its endpoint. An ssh failure reads UNVERIFIABLE (a failure on a delete cell,
    as a postcheck's would be). `probe`: the teardown's own verification, reused rather than probed twice; without
    one it probes for the name and the run's `eids` (a user endpoint is named `uep.<eid>.…`) — once (`quick`) on an
    exit path. On a real facility the row is `facility_teardown.nothing_left`'s, from the probe alone."""
    if (run := real_facility.RUN) is not None:
        from agentic.harness.world import facility_teardown
        return facility_teardown.nothing_left(run, probe)
    keep = scen.teardown != "delete"
    name = os.environ.get("HPC_BRIDGE_ENDPOINT_NAME", "").strip()
    if not name:
        return Result(NO_MANAGER_AFTER_TEARDOWN, True, "no endpoint name for this run — nothing to look for"), not keep
    left, unverifiable = probe or probe_sites(eids, **({"tries": 1, "pause_s": 0, "timeout": 20} if quick else {}))
    ok = not left and not unverifiable
    detail = (f"ok: no process of {name} left on the login node(s)" if ok else
              "; ".join(([f"{len(left)} process(es) of {name} still running after teardown: " + " | ".join(left)[:300]]
                         if left else []) + ([f"UNVERIFIABLE on {', '.join(unverifiable)}"] if unverifiable else [])))
    if keep:
        detail += " (its teardown keeps the endpoint: report-only)"
    return Result(NO_MANAGER_AFTER_TEARDOWN, ok, detail), not keep


# Runs in the PROJECT's environment (what `uv run` gives the MCP server) when the harness' own interpreter has no SDK.
# `uv run --directory` starts it at the checkout's root, where `agentic` is importable.
_DEREGISTER_PY = ("import sys; from agentic.harness.world.cluster_ops import delete_records; "
                  "import globus_compute_sdk as g; print('\\n'.join(delete_records(g.Client(), sys.argv[2:], sys.argv[1])))")

_Runner = Callable[[list[str]], subprocess.CompletedProcess[str]]


def _deregister_endpoints(eids: list[str], client_factory: Callable[[], Any] | None = None, *, name: str = "",
                          runner: _Runner | None = None, timeout: int | None = 60) -> str:
    """Delete this run's endpoint RECORDS from the Globus Compute service by uuid, from here (the jail holds the
    identity's tokens). `gce delete` on the login node only deregisters when the pool user's copy of the
    credentials is still there — after the product's own teardown wiped them (or when the delete itself failed
    silently behind `>/dev/null`) the record stayed, and `hpc-bridge-fake-<runid>` entries accumulated in the owner's
    console (found 2026-09-06: four of them). Best-effort; a 404 means it is already gone.

    In the jail the harness runs on the image's system Python, which has NO globus_compute_sdk — that lives in the
    project's own environment (`uv sync` in the Dockerfile, where the MCP server runs). So the deletion runs there
    (`uv run --frozen --offline … python`), with the same tokens (the inherited GLOBUS_COMPUTE_USER_DIR) and stdin
    closed (a login prompt must fail, not wait). An interpreter that has the SDK (the host) deletes in-process.

    Only a record that IS this run's endpoint is deleted (`cluster_ops.delete_records`: named `name`, not
    multi-user). `eids` may hold a facility endpoint the run attached to; it is reported, never deleted."""
    if not eids:
        return "no uuid known — nothing to deregister"
    if client_factory is None:
        try:
            import globus_compute_sdk
        except ModuleNotFoundError:
            return _deregister_in_project_env(eids, runner, name=name, timeout=timeout)
        client_factory = globus_compute_sdk.Client
    try:
        client = client_factory()
    except Exception as exc:  # noqa: BLE001 - no tokens here: say so, never fail the run
        return f"could not build a Globus Compute client ({type(exc).__name__}) — records left for the sweep"
    return "; ".join(delete_records(client, eids, name))


def _deregister_in_project_env(eids: list[str], runner: _Runner | None = None, *, name: str = "",
                               timeout: int | None = 60, python: Sequence[str] = ()) -> str:
    """`python`: the command of an interpreter that has the SDK, where that is not the project's environment."""
    # --frozen --offline: the environment was synced when the image was built; never re-resolve or download here
    argv = [*(python or ["uv", "run", "--frozen", "--offline", "--directory", str(provenance.REPO_ROOT),
                         "--extra", "integration", "python"]),
            "-c", _DEREGISTER_PY, name, *eids]
    run = runner or (lambda a: subprocess.run(a, capture_output=True, text=True, timeout=timeout, stdin=subprocess.DEVNULL))
    try:
        r = run(argv)
    except Exception as exc:  # noqa: BLE001 - uv missing, a timeout: report, never fail the run
        return f"could not run the project's environment ({type(exc).__name__}) — records left for the sweep"
    lines = [ln.strip() for ln in (r.stdout or "").splitlines() if ln.strip()]
    if r.returncode != 0 or not lines:
        err = next((ln for ln in reversed((r.stderr or "").splitlines()) if ln.strip()), "no output")
        return f"could not deregister from the project's environment (rc={r.returncode}: {err[:120]}) — records left for the sweep"
    return "; ".join(lines)
