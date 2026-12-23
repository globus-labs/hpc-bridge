#!/usr/bin/env python
"""Live check of a job's steward on Purdue Anvil's personal route, through hpc-bridge's real functions — no agent.

    python agentic/steward_live_check.py --state-dir DIR --academy-home DIR --account ACCOUNT
        [--partition debug] [--cores 3] [--walltime 00:05:00] [--ssh-host HOST] [--no-cancel-test]
        [--no-block-test] [--keep-endpoint] [--out FILE] (--dry-run | --yes)
    python agentic/steward_live_check.py --route facility --state-dir DIR --academy-home DIR --account ACCOUNT
        [--partition debug] [--cores 3] [--walltime 00:05:00] [--no-second-block --pool-test]
        [--pool-walltime 00:04:45] [--pool-deadline-min 5] [--out FILE] (--dry-run | --yes)

`--route facility` (step 5, below "The facility route"): Anvil's facility endpoint (its multi-user endpoint, zero SSH).

The vault's `Planned/Stewards.md` §11 "Live", steps 3 and 4: a steward beside a `submit_job` job on an SSH route, and
one in the session's compute block.

1. The exchange token, from an Academy sign-in store (`--academy-home`; spikes/steward/tier2/SIGNIN.md), read with
   academy's own `get_user_app()` as spikes/steward/tier2/a9.py does, refreshed when it has under 6 h left, and handed
   to placement (`stewards.hand_token`). Stewards are on for this script's own AppCtx (`stewards=True`), never through
   your environment (HPC_BRIDGE_STEWARDS is set to 0 here — stewards are on by default since 2026-12-16 — so
   hpc-bridge's own login asks only its usual scopes).
2. Connect Anvil's personal route (your own endpoint over SSH, Slurm) under an endpoint name of the check's own
   (ENDPOINT_NAME: never your own endpoint), then wait for the node program's install and its 0600 credential on the
   facility home — the steps every placement runs, done up front so the first job is not `installing`.
3. Job 1, an exit: `sleep 60; exit 3` on 3 cores (the partition's default memory a core: 3 × 1896 MB passes the
   footprint rule), walltime 00:05:00. `status` every 15 s until it ends (at most 20 min queued, then 8 min running). Expected: "running" from a
   live status() answer while it runs; the steward's `exit` rc 3; the scheduler's FAILED 3:0 (the product's status
   and sacct over the login shape); the record's mailbox closed after (`steward_box.closed_at`).
4. Job 2, a cancel (`--cancel-test`, on by default): `sleep 240`, the same shape; once a status says its steward is
   running, `cancel(<job id>, "abort")` — the product's own cancel. Expected: the scheduler's CANCELLED; the mailbox
   closed after. (A plain Slurm scancel kills at once, so an `ending` is INFO only.)
5. The block (`--block-test`, on by default; step 4), on the same endpoint, through the product: ensure_endpoint_up
   with the same partition, cores and walltime and `--account` — its terms checked against the plan, then the yes.
   Expected: its config carries the steward key and its record a mailbox (else why none is said, and the endpoint is
   stopped); warm within 20 min; one run_shell on it, `hostname; cat ~/.hpc-bridge/counterpart/jobs/$SLURM_JOB_ID/
   steward.up`; its steward's `started` read and a live status() answer whose host is that hostname; then
   stop_endpoint — its steward's `end()` answered `cancelling <the block's job>`, `down` with spend_stopped, sacct
   CANCELLED, the record's mailbox closed. Reported: the seconds from the `end()` answer to the scheduler's end of the
   job (sacct's End). A plain Slurm scancel kills at once: an `ending` is INFO only.
6. The endpoint is torn down (`--keep-endpoint`: left up). A JSON report goes to `--out` (default: in the state dir).

Safety, hard-coded: at most 2 jobs and 1 block, each at most 4 cores and 00:05:00, on a per-core CPU partition the
registry knows (never a GPU partition or a `--gres`); the spend bound (cores × walltime hours × the partition's CPU
weight, in SU, for each job and the block) printed before anything is submitted, at most 1.0 SU in all, and
hpc-bridge's own terms checked against it before each first yes; `--yes` required to submit; every job's cancel is by
its own id, through hpc-bridge, and the block ends by stop_endpoint. On any exception or Ctrl-C the jobs it submitted
are cancelled that way, the endpoint is stopped when a block was asked for, and what is left is said.

Isolation: hpc-bridge's state goes to `--state-dir` (HPC_BRIDGE_STATE_DIR, with HPC_BRIDGE_TEST_GUARD=1: hpc-bridge then
refuses ~/.hpc-bridge outright); a state dir in ~/.hpc-bridge, or one too long for its SSH sockets (hpc-bridge would
fall back to ~/.hpc-bridge/cm), is refused. Your Globus login is the Compute SDK's store, as the live runner's.

The token is never printed, logged or written: everything this prints goes through a scrubber that registers it the
moment it is read; the report is scrubbed and checked; the state dir is scanned for it at the end
(`token_never_shown`).

Exit: 0 every expectation passed; 1 one failed (or a step did); 2 refused before anything was submitted; 130
interrupted. `--dry-run`: the plan and the spend bound, no network.

The facility route (`--route facility`; vault `Planned/Stewards.md` step 5). Anvil's facility endpoint: no login shape,
so no job, no sacct and nothing to tear down; the facility runs the endpoint.
1. The exchange token as above; connect Anvil's facility route (zero SSH).
2. Block 1: ensure_endpoint_up with `--partition`, `--cores` and `--walltime` and `--account`, its terms checked
   against the plan, then the yes. Expected: its config carries the steward key (one per session and terms) and its
   record (`cfg:<the config's hash>`) a mailbox; warm; the lay-down (the credential and the node program's install,
   ONE function task to the block once its first worker answered) lands; the steward's `started` read (the first
   block on a facility home waits for the install: up to STEWARD_WAIT_S); one run_shell, `hostname; cat …/steward.up`;
   a live status() answer whose host is that hostname; then stop_endpoint — drained, then its steward's `end()`
   answered `cancelling <the block's job>`, the answer `draining` and leading with END ACCEPTED BY ITS STEWARD (the
   steward's word, first-hand: that it accepted end() and is cancelling; the scheduler's accounting is the
   confirmation, read below).
3. Block 2 (`--second-block`, on by default), in the same session, on the same terms — once the ending grace after
   block 1's accepted end() has passed (hpc_bridge.stewards.ENDING_GRACE_S: until then no request takes that record's
   key; nothing bills meanwhile): the SAME steward key and the same config sent (its user endpoint, still up: no new
   one started), one block record; warm; its own steward heard and answering from its host; the scheduler's truth for
   block 1's job read from it (`sacct_cmd`: its State and End, run_shell on block 2, again every POLL_S while it is up
   and has no End, at most SACCT_WAIT_S): expected CANCELLED with its End within END_WINDOW_S (30 s) of its steward's
   `end()` answer — parsl's own idle release also scancels as the same user, so CANCELLED alone is no proof; outside
   the window FAIL, no End yet INFO; stopped the same way.
4. The pool (`--pool-test`, off by default; with `--no-second-block`): open_campaign with one block of `--cores` for
   `--pool-walltime` (00:04:45: a row of POOL_TASK_S needs it, its drain and a 120 s margin) and a deadline
   `--pool-deadline-min` away (5: the product refuses a pool whose walltime does not fit before it) — an envelope whose
   cap is the plan's bound and whose max_jobs counts EVERY block of the run —, one row (`pool_cmd`: its hostname, and
   the scheduler's truth for block 1's job — its State and End, read again within the row while it is not yet
   terminal; judged as block 2's read is), its pool
   block's steward heard, then cancel(<campaign>, 'abort') — through its stewards: `draining`, then, once drained (its
   row done and SEND_GRACE_S after the abort), its steward's `end()` accepted; never `down`. Its worst case (one block
   back to back to its deadline plus two walltimes past it: 0.73 SU at 3 cores) fitted the 1 SU bound beside one
   session block, not two: so it was a run of its own. Since the charge allowance (2026-12-20: each block may bill 3
   min past its end) it is 1.40 SU alone, over the bound, and the personal route's default (2 jobs and the block,
   0.40 SU each) is 1.20 SU: both are refused until the bound is the user's to raise, or the plan is cut
   (--no-cancel-test, a shorter --walltime).
Safety, hard-coded: at most 2 session blocks and 1 pool block, each at most 4 cores and 00:05:00, on a per-core CPU
partition (never a GPU partition); the spend bound — the blocks at cores × (walltime + 3 min) × the partition's CPU
weight (the product's worst case: resources.billed_hours), the
pool at the product's own worst case (one block back to back to its deadline plus two walltimes past it) — at most 1.0
SU in all, refused otherwise, and hpc-bridge's own terms checked against it before each yes.
"""
from __future__ import annotations

import argparse
import asyncio
import io
import json
import os
import re
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

FACILITY, ROUTE = "anvil", "personal"
FACILITY_ROUTE = "facility"   # --route facility: Anvil's facility endpoint (step 5)
FAC_BLOCKS = 2                # the facility route's session blocks: the second on the same terms, in the same session
POOL_TASK_S = 30              # the pool row's task_walltime_s (a block needs it, its drain and 120 s: 285 s at least)
SACCT_WAIT_S = 150            # block 2's reads of block 1's job in the scheduler's accounting, while block 2 is up
# the scheduler's truth for an earlier job, from a block (a facility route has no login shape): its allocation's state
SACCT_STATE = "sacct -j {job} -n -X -P -o State,End"   # read with SLURM_TIME_FORMAT=%s: End in epoch seconds
# the earlier job's End must lie this close to its steward's `end()` answer (our clock; End is the scheduler's): parsl's
# own idle release also scancels as the same user, so CANCELLED alone does not say whose cancel it was. Generous for
# clock skew between this machine and the facility; the steward's cancel itself runs 0.2 s after its answer.
END_WINDOW_S = 30.0
# still listed live by a read sent this long after its steward's `end()` answer: the cancel did not happen. Generous:
# the accounting (slurmdbd) can trail the scheduler by minutes, so an earlier read that shows it live is INFO
SACCT_LAG_S = 300.0
STEWARD_WAIT_S = 300          # a facility block's steward heard start: the install (a first venv build) and the credential
LAYDOWN_WAIT_S = 180          # a facility block's lay-down task answered
ABORT_AGAIN_S = 70            # the pool's abort asked again after this: end() goes once SEND_GRACE_S (60 s) has passed
ENDPOINT_NAME = "hpc-bridge-steward-check-anvil-personal"   # the check's own endpoint, never the user's
MAX_JOBS = 2
MAX_CORES = 4
MAX_WALLTIME_S = 300          # 00:05:00
MAX_SU = 1.0                  # the whole check, at most
DEFAULT_CORES = 3             # 3 × 1896 MB a core on Anvil's debug: past the block's floor (stewards.BLOCK_MIN_MEM_MB)
EXIT_CMD = "sleep 60; exit 3"
CANCEL_CMD = "sleep 240"
POLL_S = 15
WAIT_S = 8 * 60               # one job, from when the scheduler lists it RUNNING to its end
QUEUE_WAIT_S = 20 * 60        # one job, from its submit while the scheduler still lists it queued (debug can be busy)
CANCEL_ANYWAY_S = 120         # job 2 listed RUNNING this long with no steward "running": cancelled all the same
BLOCK_SESSION = "steward-check-block"   # the run_shell session the check's one command on the block runs in
BLOCK_CMD = "hostname; cat ~/.hpc-bridge/counterpart/jobs/$SLURM_JOB_ID/steward.up"
HEARD_TRIES = 4               # reads of the block's mailbox for its `started`, POLL_S apart, once the block is warm
CONNECT_WAIT_S = 900          # the login node's first bring-up (a venv on a slow home filesystem)
INSTALL_WAIT_S = 600          # the node program's install on the facility home
CALL_S = 300                  # any one call into hpc-bridge
TOKEN_MIN_LEFT_H = 6.0
SESSION = "steward-check"     # the login-shape session the check's own sacct reads run in
SU_UNITS = ("billing units", "SU")   # Anvil bills in Slurm billing units: one is an SU
RUNNING_WORDS = "Its steward answered just now: running"
ACCOUNT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
HOST = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$")
NATIVE = re.compile(r"^[0-9]{1,12}$")
SACCT_COLS = ("JobID", "State", "ExitCode", "Elapsed", "AllocTRES")
STILL = ("PENDING", "RUNNING", "COMPLETING", "CONFIGURING", "SUSPENDED", "REQUEUED", "RESIZING")
# a process-wide setting that would redirect what is connected, where state goes, or which exchange is used
OVERRIDES = ("HPC_BRIDGE_ENDPOINT_ID", "HPC_BRIDGE_ENDPOINT_NAME", "HPC_BRIDGE_MACHINE", "HPC_BRIDGE_ACCOUNT",
             "HPC_BRIDGE_SSH_HOST", "HPC_BRIDGE_ROUTE", "HPC_BRIDGE_PARTITION", "HPC_BRIDGE_SSH_CONTROL_PERSIST",
             "HPC_BRIDGE_SSH_USER", "HPC_BRIDGE_SSH_KEY", "HPC_BRIDGE_SCRATCH", "HPC_BRIDGE_REMOTE_VENV",
             "HPC_BRIDGE_CATALOG_FILE", "HPC_BRIDGE_CHARGE_FACTOR", "HPC_BRIDGE_SSH_CONTROL_DIR",
             "HPC_BRIDGE_STEWARDS", "HPC_BRIDGE_EXCHANGE_URL", "HPC_BRIDGE_EXCHANGE_SCOPE", "HPC_BRIDGE_JOURNAL")
# point academy away from the user's own sign-in (a9.py refuses them too)
ACADEMY_CLIENT_VARS = ("ACADEMY_EXCHANGE_CLIENT_ID", "ACADEMY_GLOBUS_SCOPE_ID", "ACADEMY_GLOBUS_CLIENT_ID",
                       "ACADEMY_GLOBUS_CLIENT_SECRET")
EXIT_OK, EXIT_FAILED, EXIT_REFUSED, EXIT_INTERRUPTED = 0, 1, 2, 130


class Refused(Exception):
    """Stop before anything was submitted (exit 2)."""


class Failed(Exception):
    """A step failed (exit 1); the jobs submitted are cancelled first."""


# ---- secrets never leave the scrubber -------------------------------------------------------------------------------

_BEARER = re.compile(r"(?i)(bearer\s+)[A-Za-z0-9._~+/=-]{8,}")


class Secrets:
    """What must never be shown or written (the exchange token: `add`), and what is shown masked (the account:
    `mask`). `scrub` replaces both; `caught` counts every text that held a secret on its way out — the check's
    `token_never_shown` needs it to stay 0."""

    def __init__(self) -> None:
        self._values: list[str] = []
        self._masked: dict[str, str] = {}
        self.caught = 0

    def add(self, value: Any) -> None:
        if isinstance(value, str) and len(value) >= 8 and value not in self._values:
            self._values.append(value)
            self._values.sort(key=len, reverse=True)

    def mask(self, value: str, shown: str) -> None:
        if len(value) >= 4:
            self._masked[value] = shown

    def holds(self, text: str) -> bool:
        return any(v in text for v in self._values) or _BEARER.search(text) is not None

    def held_in(self, data: bytes) -> bool:
        return any(v.encode() in data for v in self._values)

    def scrub(self, text: str) -> str:
        if self.holds(text):
            self.caught += 1
            for v in self._values:
                text = text.replace(v, "<redacted>")
            text = _BEARER.sub(r"\1<redacted>", text)
        for v, shown in self._masked.items():
            text = text.replace(v, shown)
        return text


class Scrubbed(io.TextIOBase):
    """A stream that scrubs what is written to it (sys.stdout and sys.stderr while the live check runs: this script's
    lines, and anything hpc-bridge, academy or the SDKs log)."""

    def __init__(self, inner: Any, secrets: Secrets) -> None:
        self._inner, self._secrets = inner, secrets

    def write(self, s: str) -> int:
        self._inner.write(self._secrets.scrub(s))
        return len(s)

    def flush(self) -> None:
        self._inner.flush()

    def writable(self) -> bool:
        return True

    @property
    def encoding(self) -> str:  # type: ignore[override]
        return str(getattr(self._inner, "encoding", None) or "utf-8")

    def isatty(self) -> bool:
        return bool(getattr(self._inner, "isatty", lambda: False)())

    def fileno(self) -> int:
        return int(self._inner.fileno())


# ---- the plan ---------------------------------------------------------------------------------------------------------

@dataclass
class Plan:
    entry: Any                     # Anvil's personal route, as the check connects it (its own endpoint name)
    ssh_host: str
    partition: str
    cores: int
    walltime: str                  # HH:MM:SS
    walltime_s: int
    jobs: int
    su_job: float
    su_total: float
    cpu_weight: float | None
    mem_gb: float | None
    steward_ok: bool
    state_dir: Path | None
    academy_home: Path | None
    out: Path | None
    account: str
    block: bool = False            # the block test (step 4), after the jobs, on the same endpoint
    su_block: float = 0.0          # its bound: the same cores, walltime and partition as a job
    notes: list[str] = field(default_factory=list)
    route: str = ROUTE             # "personal" (steps 3 and 4) or "facility" (step 5)
    blocks: int = 1                # the facility route's session blocks
    pool: bool = False             # the facility route's pool test
    pool_walltime: str = "00:04:45"
    pool_walltime_s: int = 285
    pool_deadline_min: float = 5.0
    su_pool: float = 0.0           # the pool's bound: the product's own worst case for it


def parse(argv: list[str]) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Live check of a job's steward on Anvil's personal route (billed, small)")
    ap.add_argument("--state-dir", help="hpc-bridge's state for this check: a short directory of its own, never "
                                        "~/.hpc-bridge (required)")
    ap.add_argument("--academy-home", help="the Academy sign-in store the exchange token is read from (required)")
    ap.add_argument("--account", help="the allocation the jobs charge (required)")
    ap.add_argument("--partition", default="debug", help="a per-core CPU partition (default debug)")
    ap.add_argument("--cores", type=int, default=DEFAULT_CORES, help=f"cores a job (default {DEFAULT_CORES}, "
                                                                     f"at most {MAX_CORES})")
    ap.add_argument("--walltime", default="00:05:00", help="HH:MM:SS a job (default and most: 00:05:00)")
    ap.add_argument("--ssh-host", help="your ssh alias for Anvil's login node (default: the registry's)")
    ap.add_argument("--gres", help="refused: CPU partitions only")
    ap.add_argument("--cancel-test", action=argparse.BooleanOptionalAction, default=True,
                    help="job 2, cancelled once its steward answers running (default on)")
    ap.add_argument("--block-test", action=argparse.BooleanOptionalAction, default=True,
                    help="the session's compute block with its steward, then stop_endpoint (default on)")
    ap.add_argument("--keep-endpoint", action="store_true", help="leave the check's endpoint up at the end")
    ap.add_argument("--route", choices=(ROUTE, FACILITY_ROUTE), default=ROUTE,
                    help="personal (your own endpoint over SSH: jobs and a block) or facility (Anvil's multi-user "
                         "endpoint, zero SSH: two session blocks and a pool)")
    ap.add_argument("--second-block", action=argparse.BooleanOptionalAction, default=True,
                    help="the facility route: a second session block on the same terms (default on)")
    ap.add_argument("--pool-test", action=argparse.BooleanOptionalAction, default=False,
                    help="the facility route: a campaign pool aborted through its stewards (default off: its worst case "
                         "fits the 1 SU bound beside ONE session block only — run it with --no-second-block)")
    ap.add_argument("--pool-walltime", default="00:04:45", help="the facility route's pool block walltime (its row "
                                                                f"of {POOL_TASK_S} s needs at least 00:04:45)")
    ap.add_argument("--queue-wait-min", type=int, default=QUEUE_WAIT_S // 60,
                    help=f"how long a job or block may stay queued before the check gives up, in minutes (default "
                         f"{QUEUE_WAIT_S // 60}; queued time bills nothing — a busy partition needs more)")
    ap.add_argument("--pool-deadline-min", type=float, default=5.0,
                    help="the facility route's pool deadline, in minutes (its worst case counts blocks back to back "
                         "until it, plus two walltimes past it)")
    ap.add_argument("--out", help="the JSON report (default: <state-dir>/steward-live-report.json)")
    ap.add_argument("--dry-run", action="store_true", help="print the plan and the spend bound; no network")
    ap.add_argument("--yes", action="store_true", help="submit: the spend printed is approved")
    return ap.parse_args(argv)


def _secs(hms: str) -> int | None:
    m = re.fullmatch(r"(\d{1,2}):(\d{2}):(\d{2})", hms or "")
    if m is None or int(m.group(2)) > 59 or int(m.group(3)) > 59:
        return None
    return int(m.group(1)) * 3600 + int(m.group(2)) * 60 + int(m.group(3))


def _hms(s: int) -> str:
    return f"{s // 3600:02d}:{s % 3600 // 60:02d}:{s % 60:02d}"


def _own_state(p: Path) -> bool:
    mine = (Path.home() / ".hpc-bridge").resolve()
    return p == mine or mine in p.parents


def state_dir_problem(raw: str | None) -> tuple[Path | None, str | None]:
    """The state dir, resolved, or why it cannot be one — decided before anything of hpc-bridge's is imported."""
    if not raw:
        return None, ("--state-dir is required: hpc-bridge's state for this check, a directory of its own (never "
                      "~/.hpc-bridge)")
    p = Path(raw).expanduser().resolve()
    if _own_state(p):
        return None, f"--state-dir {p} is your own hpc-bridge state (~/.hpc-bridge) or inside it: give one of its own"
    return p, None


def isolate(state_dir: Path | None) -> None:
    """hpc-bridge's state in the check's own dir (with the guard: never ~/.hpc-bridge), its registry cache beside it,
    and the overrides gone. With no state dir, the guard alone: any state hpc-bridge reaches for then raises."""
    os.environ["HPC_BRIDGE_TEST_GUARD"] = "1"
    os.environ.pop("HPC_BRIDGE_STATE_DIR", None)
    for k in OVERRIDES:
        os.environ.pop(k, None)
    # on by default (2026-12-16): off in the environment, so hpc-bridge's login asks only its usual scopes; the
    # check's own AppCtx turns stewards on for itself (`new_app`), with the token handed in
    os.environ["HPC_BRIDGE_STEWARDS"] = "0"
    if state_dir is not None:
        os.environ["HPC_BRIDGE_STATE_DIR"] = str(state_dir)
        os.environ["CLAUDE_PLUGIN_DATA"] = str(state_dir / "plugin-data")


def route_entry(ssh_host: str | None, route: str = ROUTE) -> Any:
    """Anvil's personal route from this checkout's registry seed, under the check's own endpoint name and title (its
    reattach, bring-up and teardown never touch your own endpoint), on your ssh alias if given. `route` "facility":
    its facility route as the seed has it (the facility's own endpoint: nothing of it is the check's to name)."""
    import yaml

    from hpc_bridge.catalog import entry as entry_mod
    from hpc_bridge.catalog.entry import CatalogEntry

    seed = Path(entry_mod.__file__).resolve().parent / "seed"
    row = next((r for f in sorted(seed.glob("*.yaml")) for r in (yaml.safe_load(f.read_text()) or [])
                if isinstance(r, dict) and r.get("id") == FACILITY), None)
    if row is None:
        raise Refused(f"no {FACILITY!r} entry in the registry seed ({seed})")
    if route == FACILITY_ROUTE:
        return CatalogEntry.model_validate(row).route(FACILITY_ROUTE)
    entry = CatalogEntry.model_validate(row).route(ROUTE)
    compute = entry.compute.model_copy(update={"endpoint_name": ENDPOINT_NAME})
    update: dict[str, Any] = {"compute": compute, "display_name": ENDPOINT_NAME}
    if ssh_host:
        update["ssh_host"] = ssh_host
    return entry.model_copy(update=update)


def plan_of(a: argparse.Namespace, state_dir: Path | None) -> tuple[Plan | None, list[str]]:
    """The plan, and every reason it is refused (none: it may run). Local only: the registry seed and the product's
    own footprint rule; no network."""
    from hpc_bridge import config, resources, stewards

    no: list[str] = []
    if a.gres:
        no.append(f"--gres {a.gres}: never asked for here (CPU partitions only)")
    if (a.route != FACILITY_ROUTE and state_dir is not None   # (the facility route opens no SSH socket)
            and len(str(state_dir / "cm")) > config._CONTROL_PATH_BUDGET):
        no.append(f"--state-dir {state_dir} is too long: its SSH sockets go in <state-dir>/cm, at most "
                  f"{config._CONTROL_PATH_BUDGET} characters (else hpc-bridge would fall back to ~/.hpc-bridge/cm) — "
                  "give a shorter one, for example ~/hpcb-steward")
    academy = Path(a.academy_home).expanduser().resolve() if a.academy_home else None
    if academy is None:
        no.append("--academy-home is required: the Academy sign-in store the exchange token is read from "
                  "(spikes/steward/tier2/SIGNIN.md)")
    elif not (academy / "storage.db").is_file():
        no.append(f"--academy-home {academy} holds no storage.db: sign in first (spikes/steward/tier2/SIGNIN.md)")
    elif state_dir is not None and (academy == state_dir or state_dir in academy.parents):
        no.append("--academy-home must not be inside --state-dir (the state dir is scanned for the token at the end)")
    if not a.account:
        no.append("--account is required: the allocation the jobs charge")
    elif not ACCOUNT.fullmatch(a.account):
        no.append("--account: letters, digits, '.', '-' and '_' only")
    if a.ssh_host and not HOST.fullmatch(a.ssh_host):
        no.append(f"--ssh-host {a.ssh_host!r}: a host name or an ssh alias")
    if not 1 <= a.cores <= MAX_CORES:
        no.append(f"--cores {a.cores}: at most {MAX_CORES} a job (and at least 1)")
    wall_s = _secs(a.walltime)
    if wall_s is None or wall_s <= 0:
        no.append(f"--walltime {a.walltime!r}: HH:MM:SS")
        wall_s = MAX_WALLTIME_S
    elif wall_s > MAX_WALLTIME_S:
        no.append(f"--walltime {a.walltime}: at most {_hms(MAX_WALLTIME_S)} a job")
    facility = a.route == FACILITY_ROUTE
    if facility and a.ssh_host:
        no.append(f"--ssh-host {a.ssh_host}: the facility route reaches Anvil with zero SSH — leave it out")
    try:
        entry = route_entry(None if facility else a.ssh_host, a.route)
    except Refused as exc:
        return None, [*no, str(exc)]
    shape = resources.shape_of(entry.defaults.partitions, a.partition)
    weight: float | None = None
    if "gpu" in a.partition.lower() or (shape is not None and shape.gpus):
        no.append(f"--partition {a.partition}: a GPU partition — CPU partitions only")
    elif shape is None:
        no.append(f"--partition {a.partition}: not a partition the registry knows on Anvil, so what a job there bills "
                  "is not known")
    elif shape.kind != "per_core":
        no.append(f"--partition {a.partition}: it hands out whole nodes ({shape.kind or 'not known'}), billed whole — "
                  "a per-core partition only")
    elif set(shape.billing or {}) != {"cpu"}:
        no.append(f"--partition {a.partition}: it bills {shape.billing or 'an unknown way'}, not per core alone, so "
                  "the spend bound would not hold")
    else:
        weight = float((shape.billing or {})["cpu"])
    jobs = 0 if facility else 2 if a.cancel_test else 1
    # the product's worst case for it: its walltime and the 3 min a facility may bill past it (resources.billed_hours)
    su_job = a.cores * (weight if weight is not None else 1.0) * resources.billed_hours(wall_s)
    su_block = su_job if (a.block_test or facility) else 0.0   # a block: the same cores, walltime and partition
    blocks = (FAC_BLOCKS if a.second_block else 1) if facility else 1
    pool_s, su_pool = _secs(a.pool_walltime) or 0, 0.0
    if facility and a.pool_test:
        if not 0 < pool_s <= MAX_WALLTIME_S:
            no.append(f"--pool-walltime {a.pool_walltime!r}: HH:MM:SS, at most {_hms(MAX_WALLTIME_S)}")
            pool_s = MAX_WALLTIME_S
        if not 0 < a.pool_deadline_min <= 60:
            no.append(f"--pool-deadline-min {a.pool_deadline_min:g}: more than 0 and at most 60")
        su_pool = _pool_bound(a.cores * (weight if weight is not None else 1.0), pool_s,
                              max(0.0, a.pool_deadline_min) * 60, getattr(shape, "min_charge_h", None))
    total = (blocks * su_block + su_pool) if facility else jobs * su_job + su_block
    if total > MAX_SU + 1e-9:
        why = (" — the pool fits beside one session block only: --no-second-block, or leave the pool out"
               if facility and su_pool and blocks > 1 and su_block + su_pool <= MAX_SU + 1e-9 else
               " — shorten --walltime, --pool-walltime or --pool-deadline-min" if facility and su_pool else
               " — leave a step out (--no-cancel-test, --no-block-test) or shorten --walltime" if not facility else "")
        no.append(f"spend: at most {total:.2f} SU, over the check's {MAX_SU:.1f} SU{why}")
    mem = resources._slice_memory(max(1, a.cores), shape)[0] if shape is not None else None
    # every run has a block leg, whose steward is a process of its own: a block's floor (a job's is lower, for carrying
    # its node's shared process, stewards.STEWARD_MIN_MEM_MB)
    ok = shape is not None and stewards.footprint_ok(whole_node=None, memory_gb=None, cores=max(1, a.cores),
                                                     shape=shape, block=True)
    mb = stewards.node_memory_mb(whole_node=None, memory_gb=None, cores=max(1, a.cores), shape=shape) if shape else None
    said = f"{mb:.0f} MB" if mb is not None else "an unknown memory"
    if shape is not None and not ok:
        no.append(f"--cores {a.cores}: {said} a node is under the footprint rule's {stewards.BLOCK_MIN_MEM_MB} MB for a "
                  "block, so no steward would be placed")
    elif shape is not None and facility and (mb is None or mb < stewards.BUILD_MIN_MEM_MB):
        # the product's rule on a facility endpoint (stewards.facility_builds_ok): under the venv's build floor, a
        # steward only where the facility home's venv is known ready — which a plan cannot know: `small_install` else
        no.append(f"--cores {a.cores}: {said} a node is under {stewards.BUILD_MIN_MEM_MB} MB, where a facility block "
                  "builds the node program's venv: it gets a steward only where the facility home's venv is known "
                  "ready, else none (`small_install`) — ask at least 3 cores on Anvil")
        ok = False
    out = Path(a.out).expanduser().resolve() if a.out else (state_dir / "steward-live-report.json" if state_dir
                                                             else None)
    plan = Plan(entry=entry, ssh_host=str(entry.ssh_host or "(none: zero SSH)"), partition=a.partition, cores=a.cores,
                walltime=_hms(wall_s), walltime_s=wall_s, jobs=jobs, su_job=su_job, su_total=total, cpu_weight=weight,
                mem_gb=mem, steward_ok=ok, state_dir=state_dir, academy_home=academy, out=out,
                account=a.account or "", block=bool(a.block_test) and not facility, su_block=su_block,
                route=a.route, blocks=blocks, pool=bool(facility and a.pool_test), pool_walltime=_hms(pool_s or 285),
                pool_walltime_s=pool_s or 285, pool_deadline_min=float(a.pool_deadline_min), su_pool=su_pool)
    return plan, no


def _pool_bound(rate: float, walltime_s: int, horizon_s: float, min_charge_h: float | None) -> float:
    """The pool's worst case, by the product's own rule for a facility endpoint's pool (pool_terms.worst_case, `after` 2: no
    --deadline reaches its blocks): one block back to back until the deadline, plus two walltimes past it, each block
    billed the 3 min a facility may bill past its end. Its idle release is taken as the engine's default, the shortest
    life a block can have (the allowance weighs most on the shortest block). Rounded up to the hundredth as the
    product's terms round it (sched_channel._up)."""
    from hpc_bridge import pool_terms, sched_channel

    return float(sched_channel._up(pool_terms.worst_case(max_blocks=1, rate=rate, walltime_s=walltime_s, idle_s=pool_terms.ENGINE_IDLE_S,
                                                   min_charge_h=min_charge_h, horizon_s=horizon_s, scheduler="slurm", after=2),
                                   2))


def _footprint_line(p: Plan) -> str:
    """The plan's footprint line: the block's memory a node against its floor (stewards.BLOCK_MIN_MEM_MB)."""
    from hpc_bridge import stewards

    floor = stewards.BLOCK_MIN_MEM_MB
    return (f"  footprint    {p.cores} cores × the partition's memory a core = {p.mem_gb:g} GB a node: "
            + (f"a steward is placed ({floor} MB or more)" if p.steward_ok else f"under {floor} MB: no steward"))


def plan_lines(p: Plan) -> list[str]:
    from hpc_bridge import resources

    weight = f"CPU={p.cpu_weight:g}" if p.cpu_weight is not None else "billing not known"
    hours = resources.billed_hours(p.walltime_s)   # the walltime and the 3 min a facility may bill past it
    used = p.state_dir is not None and p.state_dir.is_dir() and any(p.state_dir.iterdir())
    if p.route == FACILITY_ROUTE:
        return _facility_plan_lines(p, weight, hours, used)
    lines = [
        "steward live check — Purdue Anvil, personal route (your own endpoint over SSH; Slurm)",
        f"  endpoint     {ENDPOINT_NAME} on {p.ssh_host} (the check's own: never your endpoint)",
        f"  state dir    {p.state_dir or '(none)'} (isolated: never ~/.hpc-bridge)"
        + ("; NOT EMPTY: an earlier run's records are read (a fresh dir per run is clearer)" if used else ""),
        f"  academy home {p.academy_home or '(none)'} (the exchange token: read here, never shown)",
        f"  account      {'<account>' if p.account else '(none)'}   partition {p.partition} (per core; {weight})",
        f"  job 1 exit   {p.cores} cores, {p.walltime}: `{EXIT_CMD}` — expect running, exit 3, FAILED 3:0, its "
        "mailbox closed",
    ]
    if p.jobs == 2:
        lines.append(f"  job 2 cancel {p.cores} cores, {p.walltime}: `{CANCEL_CMD}`, cancel(<its job id>, 'abort') once "
                     "its steward answers running — expect CANCELLED and its mailbox closed (an `ending` only if the scheduler signals first: a plain scancel kills at once)")
    if p.block:
        lines.append(f"  block        {p.cores} cores, {p.walltime} on {p.partition}, through ensure_endpoint_up — expect its "
                     "steward placed, warm (at most 20 min queued), its `started` and a live status() on its host, "
                     "then stop_endpoint: end() answered `cancelling <its job>`, down, CANCELLED, its mailbox closed "
                     "(an `ending` only if the scheduler signals first: a plain scancel kills at once)")
    if p.mem_gb is not None:
        lines.append(_footprint_line(p))
    what = f"{p.jobs} job{'s' if p.jobs > 1 else ''}" + (" and the block" if p.block else "")
    lines.append(f"  spend        at most {p.cores} cores × {hours:.4f} h (the walltime + 3 min) × {p.cpu_weight or 1:g} = "
                 f"{p.su_job:.2f} SU a job"
                 + (" or the block" if p.block else "") + f"; {p.su_total:.2f} SU in all ({what}; the check's cap: "
                 f"{MAX_SU:.1f} SU); at most {MAX_JOBS} jobs and 1 block")
    return lines


def _facility_plan_lines(p: Plan, weight: str, hours: float, used: bool) -> list[str]:
    lines = [
        "steward live check — Purdue Anvil, facility route (its multi-user endpoint, zero SSH; Slurm)",
        f"  endpoint     the facility's own, {p.entry.compute_mep_uuid} (nothing to stand up or tear down)",
        f"  state dir    {p.state_dir or '(none)'} (isolated: never ~/.hpc-bridge)"
        + ("; NOT EMPTY: an earlier run's records are read (a fresh dir per run is clearer)" if used else ""),
        f"  academy home {p.academy_home or '(none)'} (the exchange token: read here, never shown)",
        f"  account      {'<account>' if p.account else '(none)'}   partition {p.partition} (per core; {weight})",
        f"  block 1      {p.cores} cores, {p.walltime}, through ensure_endpoint_up — expect its steward key and mailbox, "
        "warm, the lay-down task landed (the credential and the install), its `started` and a live status() on its "
        "host, then stop_endpoint: drained, end() answered `cancelling <its job>`, draining, END ACCEPTED BY ITS "
        "STEWARD (the steward's word; the scheduler's accounting confirms it)",
    ]
    if p.blocks > 1:
        lines.append("  block 2      the same terms in the same session, once block 1's ending grace has passed "
                     "(nothing bills meanwhile) — expect the SAME steward key and config (its user endpoint, one "
                     "record), its own steward heard and answering, block 1's job CANCELLED in the scheduler's "
                     f"accounting with its End within {END_WINDOW_S:.0f} s of its steward's end() answer (sacct from "
                     "block 2, while it is up; INFO if no End yet), then the same stop")
    if p.pool:
        lines.append(f"  pool         1 block of {p.cores} cores, {p.pool_walltime}, deadline {p.pool_deadline_min:g} min, "
                     "one row (its hostname and block 1's job in the scheduler's accounting: sacct, expect CANCELLED "
                     f"with its End within {END_WINDOW_S:.0f} s of its steward's end() answer, INFO if no End yet) — "
                     "expect a steward in its block, then cancel(<it>, 'abort') through its stewards: draining, end() "
                     "accepted once drained, never down")
    if p.mem_gb is not None:
        lines.append(_footprint_line(p))
    lines.append(f"  spend        at most {p.cores} cores × {hours:.4f} h (the walltime + 3 min) × {p.cpu_weight or 1:g} = "
                 f"{p.su_block:.2f} SU a block × {p.blocks}" + (f" + the pool's worst case {p.su_pool:.2f} SU (one block back to back to its "
                                          "deadline, plus two walltimes past it)" if p.pool else "")
                 + f"; {p.su_total:.2f} SU in all (the check's cap: {MAX_SU:.1f} SU); at most {p.blocks} session "
                 f"block{'s' if p.blocks > 1 else ''}{' and 1 pool block' if p.pool else ''}; the envelope's max_jobs "
                 "counts every block "
                 f"({p.blocks + (1 if p.pool else 0)})")
    return lines


# ---- the live check ---------------------------------------------------------------------------------------------------

def sacct_cmd(job: str) -> str:
    """The scheduler's truth for a job, from a block: its allocation's state and End, End in epoch seconds."""
    return f"SLURM_TIME_FORMAT=%s {SACCT_STATE.format(job=job)}"


def pool_cmd(job: str | None) -> str:
    """The pool's one row: its hostname, then — block 1's job known — the scheduler's truth for it (`sacct_cmd`), read
    again within the row (at most 3 reads, each bounded to 4 s, 4 s apart) while it is not terminal; the row lasts 20 s
    as before (`hostname; sleep 20`), and 24 s at its worst — within POOL_TASK_S."""
    if not job or not NATIVE.match(job):
        return "hostname; sleep 20"
    still = "|".join(STILL)
    read = f"env SLURM_TIME_FORMAT=%s {SACCT_STATE.format(job=job)}"
    return (f"t0=$(date +%s); hostname; for i in 1 2 3; do s=$(timeout 4 {read} 2>/dev/null | head -n 1); "
            f'w=${{s%%|*}}; w=${{w%% *}}; case "$w" in {still}|"") sleep 4;; *) break;; esac; done; '
            f'echo "sacct {job}: ${{s:-none}}"; r=$((t0 + 20 - $(date +%s))); if [ "$r" -gt 0 ]; then sleep "$r"; fi')


def sacct_read(text: str | None, job: str) -> tuple[str | None, float | None]:
    """(the state, the End) `sacct -j <job> -n -X -P -o State,End` printed with SLURM_TIME_FORMAT=%s — the state its
    first word ("CANCELLED by 123" is CANCELLED), the End in epoch seconds or None (not ended: "Unknown"); (None, None)
    when nothing is listed yet. A pool row's tail says it on its own line, `sacct <job>: <state>|<end>`, read first."""
    lines = [ln.strip() for ln in (text or "").splitlines()]
    tagged = [ln.split(":", 1)[1].strip() for ln in lines if ln.startswith(f"sacct {job}:")]
    for ln in tagged or lines:
        state, _, end = ln.partition("|")
        word = (state.split() or [""])[0].rstrip("+")
        if re.fullmatch(r"[A-Z][A-Z_]+", word):
            end = end.strip()
            return word, float(end) if end.isdigit() else None
    return None, None


def sacct_verdict(got: dict[str, Any]) -> tuple[str, str]:
    """("pass" | "info" | "fail", the words): the earlier block's job in the scheduler's accounting against its steward's
    `end()` answer (`end_at`, our clock). CANCELLED with its End within END_WINDOW_S of that answer passes — the
    steward's own cancel; CANCELLED at another time fails (another cancel: parsl's idle release scancels as the same
    user); still listed as live by a read sent more than SACCT_LAG_S after the answer (`read_at`, our clock, taken
    before the read was sent) fails — even a trailing accounting has caught up, and the cancel did not happen (review
    round 3); not listed yet, or live or with no End on an earlier read, is INFO; another end fails."""
    state, end, at, job, via = got.get("state"), got.get("end"), got.get("end_at"), got.get("job"), got.get("via")
    said = f"sacct (from {via}): job {job} {state or 'not listed yet'}"
    read_at = got.get("read_at")
    if state in STILL and at is not None and read_at is not None and float(read_at) - float(at) > SACCT_LAG_S:
        return "fail", (f"{said} by a read sent {float(read_at) - float(at):.0f} s after its steward's `end()` answer "
                        f"(more than {SACCT_LAG_S:.0f} s): the cancel it answered did not happen")
    if state is None or state in STILL or (state == "CANCELLED" and end is None):
        return "info", f"{said}, no End yet — the accounting had not caught up while it was read; not a failure"
    if state != "CANCELLED":
        return "fail", f"{said}, not CANCELLED"
    if at is None:
        return "info", f"{said} at {end:.0f}, but no `end()` answer of its steward to compare it with"
    off = float(end) - float(at)
    if abs(off) > END_WINDOW_S:
        return "fail", (f"{said} at {end:.0f}, {off:+.0f} s from its steward's `end()` answer at {at:.0f} — outside "
                        f"{END_WINDOW_S:.0f} s: another cancel (parsl's idle release scancels as the same user)")
    return "pass", f"{said}, its End {off:+.0f} s from its steward's `end()` answer (within {END_WINDOW_S:.0f} s)"


def _iso(t: float | None) -> str | None:
    return None if t is None else time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))


def _short(text: Any, n: int = 240) -> str:
    s = " ".join(str(text or "").split())
    return s if len(s) <= n else s[: n - 1] + "…"


def steward_words(notice: str | None) -> str:
    """What an answer said of the job's steward: its text from the first "Its steward" (hpc_bridge.stewards.words);
    "" when it said nothing of one."""
    text = notice or ""
    i = text.find("Its steward")
    return text[i:] if i >= 0 else ""


def exchange_token(academy_home: Path, secrets: Secrets) -> tuple[str, float, bool]:
    """The hosted exchange's access token from the Academy sign-in store, refreshed when it has under
    TOKEN_MIN_LEFT_H left: (token, its expiry, refreshed). Each token is registered with the scrubber the moment it
    is read; this returns it only to be handed to placement."""
    os.environ["ACADEMY_HOME"] = str(academy_home)
    for v in ACADEMY_CLIENT_VARS:
        if os.environ.get(v):
            raise Refused(f"unset {v}: it points academy away from your own sign-in")
    from academy.exchange.cloud.login import get_user_app
    from academy.exchange.cloud.scopes import AcademyExchangeScopes

    from hpc_bridge import exchange

    rs, scope = str(AcademyExchangeScopes.resource_server), str(AcademyExchangeScopes.academy_exchange)
    if exchange.exchange_scope() != (rs, scope):
        raise Refused("hpc-bridge's exchange here is not academy's hosted one, which the sign-in store is for")
    ua = get_user_app()
    ua.add_scope_requirements({rs: [scope]})
    if ua.login_required():   # builds the authorizers with no login on error: nothing below prompts
        raise Refused(f"not signed in to Academy's hosted exchange in {academy_home}: run "
                      "spikes/steward/tier2/SIGNIN.md's command in your own terminal")
    authz: Any = ua.get_authorizer(rs)   # a refresh-token authorizer: its token, expiry and refresh are read below
    secrets.add(getattr(authz, "access_token", None))
    secrets.add(getattr(authz, "refresh_token", None))   # never sent anywhere; scrubbed should a library log it
    exp = getattr(authz, "expires_at", None)
    refreshed = False
    if not isinstance(exp, int | float) or exp - time.time() < TOKEN_MIN_LEFT_H * 3600:
        again = getattr(authz, "handle_missing_authorization", None)
        if callable(again):
            again()   # the SDK's "this token is no good": the ensure below refreshes it
            refreshed = True
    authz.ensure_valid_token()
    tok, exp = getattr(authz, "access_token", None), getattr(authz, "expires_at", None)
    secrets.add(tok)
    if not isinstance(tok, str) or not tok or not isinstance(exp, int | float):
        raise Refused("the sign-in store gave no exchange token with an expiry")
    if exp - time.time() < TOKEN_MIN_LEFT_H * 3600:
        raise Refused(f"the exchange token has {(exp - time.time()) / 3600:.1f} h left after a refresh (under "
                      f"{TOKEN_MIN_LEFT_H:g} h)")
    return tok, float(exp), refreshed


def files_holding(root: Path, secrets: Secrets) -> list[str]:
    """The files under `root` that hold a secret (their paths relative to it; never what they hold)."""
    hits = []
    for p in sorted(root.rglob("*")):
        try:
            if p.is_file() and not p.is_symlink() and p.stat().st_size < (64 << 20) and secrets.held_in(p.read_bytes()):
                hits.append(str(p.relative_to(root)))
        except OSError:
            continue
    return hits


class EndRecorder:
    """The app's exchange client as it is, with each steward `end()` call kept as it went — its answer (or the
    error's class) and our clock when it came — so the block test can report its steward's `cancelling <job>`. Set
    for the stop's call only (`Check.stop_block`); every other attribute is the client's own."""

    def __init__(self, inner: Any, log: list[dict[str, Any]]) -> None:
        self._inner, self._log = inner, log

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def call(self, counterpart: str, action: str, args: dict[str, Any], *, timeout: float) -> Any:
        try:
            got = self._inner.call(counterpart, action, args, timeout=timeout)
            if asyncio.iscoroutine(got):
                got = await got
        except BaseException as exc:
            if action == "end":
                self._log.append({"agent": counterpart, "error": type(exc).__name__, "at": time.time()})
            raise
        if action == "end":
            self._log.append({"agent": counterpart, "answer": got, "at": time.time()})
        return got


class Check:
    """One live run: hpc-bridge's app, the plan, what was done (`report`), the jobs submitted (`jobs`, by which), and
    the block (`block`)."""

    def __init__(self, plan: Plan, a: argparse.Namespace, secrets: Secrets) -> None:
        self.plan, self.a, self.secrets = plan, a, secrets
        self.t0 = time.monotonic()
        self.app: Any = None
        self.jobs: dict[str, dict[str, Any]] = {}
        self.block: dict[str, Any] | None = None
        self.steps: list[dict[str, Any]] = []
        self.token_facts: dict[str, Any] = {}
        self.left: list[str] = []
        self.torn_down: bool | None = None
        self.connecting = False       # a connect was started (its endpoint may be up even if it did not answer)
        self.interrupted = False
        self.error: str | None = None

    # -- what it says and keeps

    def say(self, line: str) -> None:
        print(line, flush=True)

    def t(self) -> float:
        return round(time.monotonic() - self.t0, 1)

    def step(self, name: str, started: float, **facts: Any) -> None:
        self.steps.append({"step": name, "t_s": round(started - self.t0, 1),
                           "took_s": round(time.monotonic() - started, 1), **facts})

    async def call(self, aw: Any, what: str, budget_s: float = CALL_S) -> Any:
        try:
            return await asyncio.wait_for(aw, budget_s)
        except TimeoutError:
            raise Failed(f"{what}: no answer from hpc-bridge within {budget_s:g} s") from None

    # -- the steps

    async def connect(self) -> None:
        from hpc_bridge import core

        entry = self.plan.entry
        self.app.session_facilities[entry.id] = entry   # a session entry wins over the registry
        started = time.monotonic()
        self.connecting = True
        res = await self.call(core._connect_facility(self.app, entry.id), "connect_facility", CONNECT_WAIT_S)
        while res.phase == "provisioning" and time.monotonic() - started < CONNECT_WAIT_S:
            self.say(f"  +{self.t():.0f}s the login node is coming up …")
            await asyncio.sleep(20)
            res = await self.call(core._connect_facility(self.app, entry.id), "connect_facility", CONNECT_WAIT_S)
        self.step("connect", started, phase=res.phase, notice=res.notice)
        self.say(f"  +{self.t():.0f}s connect: {res.phase} — {_short(res.notice, 200)}")
        if res.phase != "needs_account":
            raise Refused(f"connect_facility answered {res.phase}: {_short(res.notice, 400)}")

    async def prepare(self) -> None:
        """The node program's install and the token's 0600 file on the facility home: the steps each placement runs
        (stewards._install, stewards._credential), waited for up front so the first job is not `installing`."""
        from hpc_bridge import stewards

        started = time.monotonic()
        while True:
            why = await stewards._install(self.app, time.monotonic() + 30)
            if why is None:
                break
            if why != "installing" or time.monotonic() - started > INSTALL_WAIT_S:
                self.step("install", started, ok=False, why=why)
                raise Refused(f"the node program's install on the facility home: {why} (on Anvil, "
                              "~/.hpc-bridge/counterpart/<uname -m>/venv.log says why a venv build failed)")
            self.say(f"  +{self.t():.0f}s the node program is installing on the facility home …")
            await asyncio.sleep(10)
        self.step("install", started, ok=True)
        started = time.monotonic()
        held = stewards.local(self.app).token
        if held is None:
            raise Refused("no exchange token held for placement")
        try:
            await stewards._credential(self.app, held[0], wait_s=150)
        except Exception as exc:  # noqa: BLE001 - said by its class only: its text could carry what was sent
            self.step("credential", started, ok=False, error=type(exc).__name__)
            raise Refused(f"the exchange token's 0600 file on the facility home was not written ({type(exc).__name__})"
                          ) from None
        self.step("credential", started, ok=True)
        self.say(f"  +{self.t():.0f}s the node program and its credential are in place on the facility home")

    def _terms_problem(self, terms: Any) -> str | None:
        p = self.plan
        if terms is None:
            return "no terms"
        if terms.partition != p.partition or (terms.nodes or 1) != 1 or terms.cores_per_node != p.cores:
            return f"{terms.nodes} node(s) × {terms.cores_per_node} cores on {terms.partition}"
        if terms.gpus_per_node:
            return f"{terms.gpus_per_node} GPU(s)"
        if _secs(terms.walltime or "") != p.walltime_s:
            return f"walltime {terms.walltime}"
        if terms.unit not in SU_UNITS:
            return f"its cost in {terms.unit}, not SU"
        if float(terms.worst_case) > p.su_job + 1e-6:
            return f"its worst case {terms.worst_case} {terms.unit} is over the plan's {p.su_job:.4f} SU"
        return None

    async def submit(self, which: str, command: str) -> dict[str, Any]:
        """One job through submit_job: the terms checked against the plan before the first yes (an envelope that
        holds both jobs, at most the plan's SU and MAX_JOBS jobs); recorded the moment hpc-bridge names it."""
        from hpc_bridge import core, ledger_session

        p = self.plan
        if len(self.jobs) >= MAX_JOBS or p.cores > MAX_CORES or p.walltime_s > MAX_WALLTIME_S:
            raise Failed("refused: past the check's hard limits")   # never reached: the plan holds them
        kw: dict[str, Any] = {
            "command": command, "account": p.account, "partition": p.partition, "cores": p.cores,
            "walltime": p.walltime,
            # the block test's block counts against the same envelope (a block is a task it admits): live 2026-12-14,
            # max_jobs = the jobs alone refused the block ("1 task(s) would make 3, over max_jobs 2")
            "envelope": {"cap": round(p.su_total, 4), "max_jobs": p.jobs + (1 if p.block else 0), "deadline_hours": 2,
                         "accounts": [p.account], "partitions": [p.partition]}}
        started = time.monotonic()
        st = await self.call(core._submit_job(self.app, **kw), "submit_job")
        asked = None
        if st.phase == "needs_confirmation":
            asked = st.terms.model_dump(mode="json") if st.terms is not None else None
            if (why := self._terms_problem(st.terms)) is not None:
                raise Refused(f"hpc-bridge's terms are not the planned job ({why}); nothing was submitted")
            st = await self.call(core._submit_job(self.app, confirm_spend=True, **kw), "submit_job (yes)")
        rec: dict[str, Any] = {"which": which, "command": command, "statuses": [], "ended": False}
        if st.job is not None:
            rec.update(job_id=st.job.job_id, native_id=st.job.native_id)
            self.jobs[which] = rec
        terms = st.terms.model_dump(mode="json") if st.terms is not None else None
        self.step(f"{which}.submit", started, phase=st.phase, reason=st.reason, notice=st.notice, terms_asked=asked,
                  terms=terms)
        rec["terms_problem"] = self._terms_problem(st.terms)
        if st.phase not in ("queued", "running") or st.job is None or not st.job.native_id:
            raise Failed(f"submit_job answered {st.phase} ({st.reason}): {_short(st.notice, 400)}")
        box = ledger_session.ledger_of(self.app).steward_box("job", st.job.job_id)
        rec["placement"] = {"mailbox": (box or {}).get("mailbox"), "why_none": (box or {}).get("why_none")}
        placed = f"a steward placed (mailbox {rec['placement']['mailbox']})" if rec["placement"]["mailbox"] else \
            f"NO steward placed ({rec['placement']['why_none']})"
        self.say(f"  +{self.t():.0f}s {which}: {st.job.job_id} = Slurm job {st.job.native_id}; {placed}")
        return rec

    async def status(self, rec: dict[str, Any]) -> Any:
        from hpc_bridge import core

        started = time.monotonic()
        st = await self.call(core._status(self.app, rec["job_id"]), "status")
        job = st.job
        said = steward_words(st.notice)
        row = {"t_s": round(started - self.t0, 1), "took_s": round(time.monotonic() - started, 1), "phase": st.phase,
               "state": job.state if job else None, "exit_code": job.exit_code if job else None,
               "meter_source": job.meter_source if job else None, "steward": said,
               "steward_running": RUNNING_WORDS in said}
        rec["statuses"].append(row)
        rec["final"] = {"phase": st.phase, "state": row["state"], "exit_code": row["exit_code"], "notice": st.notice}
        self.say(f"  +{row['t_s']:.0f}s {rec['which']} status: {row['state']} ({st.phase})"
                 + (f" — {_short(said, 260)}" if said else " — no steward words"))
        if st.phase not in ("queued", "running"):
            rec["ended"] = True
        return st

    async def follow(self, rec: dict[str, Any], *, cancel_when_running: bool) -> None:
        """status every POLL_S until the job ends (at most QUEUE_WAIT_S queued, then WAIT_S running); job 2 is cancelled once a status says its steward
        answered running (or once the scheduler has listed it RUNNING CANCEL_ANYWAY_S with no such answer)."""
        start = time.monotonic()
        running_since: float | None = None
        while True:
            t_call = time.monotonic()
            st = await self.status(rec)
            if rec["ended"]:
                break
            state = (str(st.job.state if st.job else "").split() or [""])[0]
            if state == "RUNNING" and running_since is None:
                running_since = time.monotonic()
            if cancel_when_running and "cancel" not in rec:
                said = rec["statuses"][-1]["steward_running"]
                late = running_since is not None and time.monotonic() - running_since >= CANCEL_ANYWAY_S
                if said or late:
                    await self.cancel(rec, "its steward answered running" if said else
                                      f"listed RUNNING {CANCEL_ANYWAY_S} s with no steward answer")
            if running_since is None and time.monotonic() - start > QUEUE_WAIT_S:
                raise Failed(f"{rec['which']}: {rec['job_id']} stayed queued {QUEUE_WAIT_S // 60} min (the "
                             "scheduler's queue, not the steward: nothing of it ran)")
            if running_since is not None and time.monotonic() - running_since > WAIT_S:
                raise Failed(f"{rec['which']}: {rec['job_id']} did not end within {WAIT_S // 60} min of running")
            await asyncio.sleep(max(0.0, POLL_S - (time.monotonic() - t_call)))
        await self.closed(rec)

    async def cancel(self, rec: dict[str, Any], why: str) -> None:
        """cancel(<its job id>, 'abort'): the product's own cancel, by the job's own id."""
        from hpc_bridge import core

        started = time.monotonic()
        r = await self.call(core._cancel(self.app, rec["job_id"], "abort"), "cancel")
        rec["cancel"] = {"t_s": round(started - self.t0, 1), "why": why, "status": r.status, "notice": r.notice}
        self.step(f"{rec['which']}.cancel", started, why=why, status=r.status, notice=r.notice)
        self.say(f"  +{self.t():.0f}s {rec['which']}: cancel('{rec['job_id']}', 'abort') ({why}): {r.status} — "
                 f"{_short(r.notice, 200)}")

    async def closed(self, rec: dict[str, Any]) -> None:
        """The record's mailbox, closed by the sweep each status runs once the scheduler says the job ended; asked
        twice more (POLL_S apart) when the first status after the end did not close it."""
        from hpc_bridge import ledger_session

        for _ in range(2):
            box = ledger_session.ledger_of(self.app).steward_box("job", rec["job_id"]) or {}
            if not box.get("mailbox") or box.get("closed_at") is not None:
                return
            await asyncio.sleep(POLL_S)
            await self.status(rec)

    async def sacct(self, rec: dict[str, Any], *, end: bool = False) -> None:
        """The scheduler's own record of the job (sacct over the login shape, free), once it has left the queue.
        `end`: its End too, in epoch seconds (the block test's timing)."""
        from hpc_bridge import commands

        native = str(rec.get("native_id") or "")
        if not NATIVE.fullmatch(native):
            return
        cols = (*SACCT_COLS, "End") if end else SACCT_COLS
        cmd = ("SLURM_TIME_FORMAT=%s " if end else "") + f"sacct -j {native} -n -P -o {','.join(cols)}"
        rows: list[dict[str, str]] = []
        out: Any = None
        for _ in range(4):
            out = await self.call(commands._run_shell(self.app, cmd, session_id=SESSION, shape="login"), "sacct")
            rows = [dict(zip(cols, ln.split("|"), strict=False)) for ln in (out.stdout or "").splitlines()
                    if ln.count("|") >= len(cols) - 1]
            alloc = next((r for r in rows if r.get("JobID") == native), None)
            if alloc is not None and (alloc.get("State", "").split() or [""])[0] not in STILL:
                break
            await asyncio.sleep(10)
        rec["sacct"] = {"phase": getattr(out, "phase", None), "exit": getattr(out, "exit_code", None), "rows": rows}
        alloc = next((r for r in rows if r.get("JobID") == native), {})
        self.say(f"  +{self.t():.0f}s {rec['which']} sacct: {alloc.get('State', '?')} {alloc.get('ExitCode', '?')} "
                 f"(elapsed {alloc.get('Elapsed', '?')})")

    def ledger_rows(self, rec: dict[str, Any]) -> None:
        from hpc_bridge import ledger_session

        led = ledger_session.ledger_of(self.app)
        rec["steward_box"] = led.steward_box("job", rec["job_id"])
        rec["stewards"] = led.stewards_of("job", rec["job_id"])

    async def run_job(self, which: str, command: str, *, cancel_when_running: bool) -> dict[str, Any]:
        rec = await self.submit(which, command)
        await self.follow(rec, cancel_when_running=cancel_when_running)
        await self.sacct(rec)
        self.ledger_rows(rec)
        return rec

    # -- the block (step 4)

    def _block_terms_problem(self, terms: Any) -> str | None:
        p = self.plan
        if terms is None:
            return "no terms"
        if terms.queue != p.partition or (terms.nodes or 1) != 1 or terms.cores_per_node != p.cores:
            return f"{terms.nodes} node(s) × {terms.cores_per_node} cores on {terms.queue}"
        if terms.gpus_per_node:
            return f"{terms.gpus_per_node} GPU(s)"
        if _secs(terms.walltime or "") != p.walltime_s:
            return f"walltime {terms.walltime}"
        if terms.account != p.account:
            return "another account than --account"
        if terms.charge_unit not in SU_UNITS:
            return f"its cost in {terms.charge_unit}, not SU"
        if terms.max_charge is None or float(terms.max_charge) > p.su_block + 1e-6:
            return f"its most {terms.max_charge} {terms.charge_unit} is over the plan's {p.su_block:.4f} SU"
        return None

    def _block_status(self, rec: dict[str, Any], st: Any, what: str) -> None:
        row = {"t_s": self.t(), "call": what, "status": st.status, "block_state": st.block_state,
               "job": st.block_job_id, "spend_stopped": st.spend_stopped, "notice": _short(st.notice, 400)}
        rec["statuses"].append(row)
        self.say(f"  +{row['t_s']:.0f}s block {what}: {st.status} ({st.block_state}"
                 + (f", job {st.block_job_id}" if st.block_job_id else "") + f") — {_short(st.notice, 200)}")

    async def run_block(self) -> None:
        """The block test: the session's compute block through ensure_endpoint_up — its terms checked against the plan
        before the one yes — then its steward's placement, the block warm (at most QUEUE_WAIT_S from the yes), one
        command on it, its steward's `started` read and a live status() answer, and stop_endpoint (`stop_block`). A
        block with no steward placed says why and is stopped at once."""
        from hpc_bridge import bring_up, commands, ledger_session, stewards

        p = self.plan
        if not p.block or p.cores > MAX_CORES or p.walltime_s > MAX_WALLTIME_S:
            raise Failed("refused: past the check's hard limits")   # never reached: the plan holds them
        kw: dict[str, Any] = {"partition": p.partition, "cores": p.cores, "walltime": p.walltime, "account": p.account}
        rec: dict[str, Any] = {"which": "block", "statuses": []}
        self.block = rec
        started = time.monotonic()
        st = await self.call(bring_up._ensure_endpoint_up(self.app, **kw), "ensure_endpoint_up")
        self._block_status(rec, st, "terms")
        rec["terms"] = st.block.model_dump(mode="json") if st.block is not None else None
        rec["terms_problem"] = self._block_terms_problem(st.block) if st.status == "needs_confirmation" else (
            f"answered {st.status} before any yes")
        if rec["terms_problem"] is not None:
            raise Failed(f"block: hpc-bridge's terms are not the planned block ({rec['terms_problem']}); no yes was "
                         "given")
        rec["confirmed_at"] = time.time()   # from here a block may bill: a failure stops the endpoint (`cleanup`)
        st = await self.call(bring_up._ensure_endpoint_up(self.app, confirm_spend=True, **kw), "ensure_endpoint_up (yes)")
        self._block_status(rec, st, "yes")
        self.step("block.yes", started, status=st.status, notice=st.notice, terms=rec["terms"])
        led = ledger_session.ledger_of(self.app)
        uec = self.app.shapes["compute"].user_endpoint_config
        rec["ref"] = ref = f"{self.app.state.endpoint_id}/{uec.get('hpcb_block')}"
        box = led.steward_box("block", ref) or {}
        rec["placement"] = {"key": stewards.KEY in uec, "mailbox": box.get("mailbox"), "why_none": box.get("why_none")}
        if not (stewards.KEY in uec and box.get("mailbox")):
            self.say(f"  +{self.t():.0f}s block: NO steward placed ({box.get('why_none') or 'no record of one'}) — "
                     "the block test stops here, and so does the endpoint")
            await self.stop_block(rec)
            return
        self.say(f"  +{self.t():.0f}s block: a steward placed (mailbox {box['mailbox']}, record {ref})")
        yes_at = time.monotonic()
        while not (st.status == "up" and st.block_state == "warm"):
            if st.status in ("down", "needs_confirmation", "needs_account") or st.status not in ("up", "provisioning"):
                raise Failed(f"block: ensure_endpoint_up answered {st.status} while it was coming up: "
                             f"{_short(st.notice, 400)}")
            if time.monotonic() - yes_at > QUEUE_WAIT_S:
                raise Failed(f"block: not warm within {QUEUE_WAIT_S // 60} min of the yes (the scheduler's queue, or "
                             "its start: the endpoint is stopped)")
            await asyncio.sleep(POLL_S)
            st = await self.call(bring_up._ensure_endpoint_up(self.app, recheck=False, **kw), "ensure_endpoint_up")
            self._block_status(rec, st, "wait")
        rec["native_id"] = rec["job"] = st.block_job_id
        rec["warm_after_s"] = round(time.monotonic() - yes_at, 1)
        out = await self.call(commands._run_shell(self.app, BLOCK_CMD, session_id=BLOCK_SESSION, shape="compute"),
                              "run_shell on the block")
        lines = [ln.strip() for ln in (out.stdout or "").splitlines() if ln.strip()]
        up: Any = None
        for ln in lines[1:]:
            try:
                up = json.loads(ln)
                break
            except ValueError:
                continue
        rec["run_shell"] = {"phase": out.phase, "exit": out.exit_code, "hostname": lines[0] if lines else None,
                            "steward_up": up if isinstance(up, dict) else None}
        self.say(f"  +{self.t():.0f}s block run_shell: {out.phase} exit {out.exit_code} on {rec['run_shell']['hostname']}; "
                 f"steward.up {'read' if rec['run_shell']['steward_up'] else 'not read'}")
        for i in range(HEARD_TRIES):
            await stewards.read(self.app, "block", ref, budget_s=stewards.READ_S)
            if any(r.get("started_at") is not None for r in led.stewards_of("block", ref)):
                break
            if i + 1 < HEARD_TRIES:
                await asyncio.sleep(POLL_S)
        answers = await stewards.ask(self.app, "block", ref)
        rec["answers"] = {agent: {"answer": answer, "at": _iso(at)} for agent, (answer, at) in answers.items()}
        rec["heard"] = led.stewards_of("block", ref)
        hosts = [a["answer"].get("host") for a in rec["answers"].values()]
        self.say(f"  +{self.t():.0f}s block steward: {len([r for r in rec['heard'] if r.get('started_at')])} heard "
                 f"start; a live status() answer from {hosts or 'none'}")
        await self.stop_block(rec)
        await self.sacct(rec, end=True)
        alloc = next((r for r in (rec.get("sacct") or {}).get("rows", []) if r.get("JobID") == rec.get("native_id")),
                     {})
        try:
            rec["end_to_job_end_s"] = round(float(alloc.get("End", "")) - float(rec["t_end"]), 1)
        except (KeyError, TypeError, ValueError):
            rec["end_to_job_end_s"] = None
        self.say(f"  +{self.t():.0f}s block: the end() answer to the scheduler's end (sacct End): "
                 f"{rec['end_to_job_end_s'] if rec['end_to_job_end_s'] is not None else 'not read'} s")

    async def stop_block(self, rec: dict[str, Any]) -> None:
        """stop_endpoint, with the steward `end()` answers it gets recorded (`EndRecorder`, for this call only); then
        whether the scheduler still lists the block's job, and the record's mailbox (the stop's own sweep closes it
        once `down`; one more sweep is asked when it did not). Never a job's cancel: a job of the check's still listed
        is kept by this stop (jobs="keep") — its cancel is by its own id."""
        from hpc_bridge import commands, exchange, ledger_session, stewards, stopping

        log: list[dict[str, Any]] = []
        inner = exchange.exchange_of(self.app)
        self.app.exchange = EndRecorder(inner, log)
        started = time.monotonic()
        try:
            st = await self.call(stopping._stop_endpoint(self.app), "stop_endpoint")
            if st.status == "needs_confirmation":
                st = await self.call(stopping._stop_endpoint(self.app, jobs="keep"), "stop_endpoint (jobs kept)")
        finally:
            self.app.exchange = inner
        rec["stop"] = {"t_s": round(started - self.t0, 1), "took_s": round(time.monotonic() - started, 1),
                       "status": st.status, "spend_stopped": st.spend_stopped, "notice": st.notice}
        rec["stopped_down"] = st.status == "down"
        rec["end_answers"] = [{**e, "at": _iso(e["at"])} for e in log]
        rec["t_end"] = next((e["at"] for e in log if isinstance(e.get("answer"), dict)
                             and e["answer"].get("cancelling")), None)
        self.step("block.stop", started, status=st.status, spend_stopped=st.spend_stopped, notice=st.notice,
                  end_answers=rec["end_answers"])
        said = [e.get("answer") or e.get("error") for e in log]
        self.say(f"  +{self.t():.0f}s stop_endpoint: {st.status} (spend_stopped {st.spend_stopped}); its steward's "
                 f"end(): {said or 'not sent'} — {_short(st.notice, 200)}")
        job = str(rec.get("job") or "")
        if NATIVE.fullmatch(job):
            out = await self.call(commands._run_shell(self.app, f"squeue -h -j {job} -o %T", session_id=SESSION,
                                                    shape="login"), "squeue")
            rec["squeue_after_stop"] = (out.stdout or "").strip()
        ref = rec.get("ref")
        if ref:
            led = ledger_session.ledger_of(self.app)
            box = led.steward_box("block", ref) or {}
            rec["closed_by"] = "the stop" if box.get("closed_at") is not None else None
            if box.get("mailbox") and box.get("closed_at") is None and rec["stopped_down"]:
                await stewards.close_ended(self.app, budget_s=10.0)
                box = led.steward_box("block", ref) or {}
                rec["closed_by"] = "a later sweep" if box.get("closed_at") is not None else None
            rec["steward_box"] = box
            rec["heard"] = led.stewards_of("block", ref)

    async def cleanup(self) -> None:
        """Every job submitted and not seen ended: cancelled by its own id through hpc-bridge, then followed (at most
        a minute) until the scheduler says it ended. A job the check's own ledger holds that it never got an answer
        for (a submit that timed out) is one of them: the state dir is the check's alone."""
        from hpc_bridge import core, ledger_session
        from hpc_bridge.ledger import JOB_LIVE

        b = self.block
        if b is not None and b.get("confirmed_at") and not b.get("stopped_down"):   # a block asked for: stopped first
            try:
                await self.stop_block(b)
            except BaseException as exc:  # noqa: BLE001 - said; the teardown releases it too, and `left` names it
                b["cleanup"] = {"error": type(exc).__name__}
                self.say(f"  cleanup: stop_endpoint did not finish ({type(exc).__name__})")
        try:
            known = {r.get("job_id") for r in self.jobs.values()}
            for j in ledger_session.ledger_of(self.app).jobs(states=JOB_LIVE):
                if j["id"] not in known:
                    self.jobs[f"unanswered-{len(self.jobs) + 1}"] = {
                        "which": "unanswered", "job_id": j["id"], "native_id": j.get("native_id"), "statuses": [],
                        "ended": False}
        except Exception:  # noqa: BLE001 - the ledger unreadable: the jobs recorded are still cancelled
            pass
        for rec in self.jobs.values():
            if rec.get("ended"):
                continue
            try:
                r = await asyncio.wait_for(core._cancel(self.app, rec["job_id"], "abort"), CALL_S)
                rec["cleanup"] = {"status": r.status, "notice": r.notice}
                self.say(f"  cleanup: cancel('{rec['job_id']}', 'abort'): {r.status} — {_short(r.notice, 200)}")
                for _ in range(4):
                    await self.status(rec)
                    if rec["ended"]:
                        break
                    await asyncio.sleep(POLL_S)
            except BaseException as exc:  # noqa: BLE001 - said; what is left is listed below
                rec["cleanup"] = {"error": type(exc).__name__}
                self.say(f"  cleanup: the cancel of {rec['job_id']} did not finish ({type(exc).__name__})")
            try:
                self.ledger_rows(rec)
            except Exception:  # noqa: BLE001 - the report goes without them
                pass

    async def teardown(self) -> None:
        from hpc_bridge import stopping

        live = [r for r in self.jobs.values() if not r.get("ended")]
        if self.app is None or self.app.state.endpoint_id is None:
            if self.connecting:
                self.left.append(f"possibly the endpoint {ENDPOINT_NAME} on Anvil's login node (the connect did not "
                                 "finish, so it was not torn down): on the login node, `globus-compute-endpoint stop "
                                 f"{ENDPOINT_NAME}; globus-compute-endpoint delete --yes {ENDPOINT_NAME}`")
            return
        if live:
            self.left.append(f"the endpoint {ENDPOINT_NAME} on Anvil's login node, left up: a job of the check's may "
                             "still run, and the endpoint is how hpc-bridge follows and cancels it")
            return
        if self.a.keep_endpoint:
            self.left.append(f"the endpoint {ENDPOINT_NAME} on Anvil's login node (--keep-endpoint)")
            return
        started = time.monotonic()
        st = None
        for _ in range(6):
            try:
                st = await asyncio.wait_for(stopping._teardown_endpoint(self.app), CALL_S)
            except BaseException as exc:  # noqa: BLE001 - said below
                self.step("teardown", started, error=type(exc).__name__)
                break
            if st.status != "tearing_down":
                break
            await asyncio.sleep(30)
        self.torn_down = st is not None and st.status == "down"
        if st is not None:
            self.step("teardown", started, status=st.status, notice=st.notice)
        self.say(f"  +{self.t():.0f}s teardown: {getattr(st, 'status', 'no answer')} — {_short(getattr(st, 'notice', ''), 200)}")
        if not self.torn_down:
            self.left.append(f"the endpoint {ENDPOINT_NAME} on Anvil's login node (its teardown did not say down): on the "
                             f"login node, `globus-compute-endpoint stop {ENDPOINT_NAME}; globus-compute-endpoint delete "
                             f"--yes {ENDPOINT_NAME}`")

    def leftovers(self) -> list[str]:
        out = []
        for rec in self.jobs.values():
            if not rec.get("ended"):
                out.append(f"job {rec['job_id']} (Slurm job {rec.get('native_id') or 'not named'}) may still run: "
                           f"hpc-bridge's cancel('{rec['job_id']}', 'abort') from this state dir, or `scancel "
                           f"{rec.get('native_id') or '<its id>'}` on Anvil, ends it")
        b = self.block
        if b is not None and b.get("confirmed_at") and not b.get("stopped_down"):
            job = b.get("job")
            out.append(f"the block (Slurm job {job or 'not named'}) may still run: stop_endpoint from this state dir, "
                       f"or `scancel {job or '<its id>'}` on Anvil, ends it (it idle-releases, or ends at its "
                       f"{self.plan.walltime} walltime, on its own)")
        out += self.left
        out.append("the node program in ~/.hpc-bridge/counterpart on Anvil's facility home, with its 0600 credential "
                   "(shared with swarms; the token in it expires on its own)")
        return out

    # -- the verdict

    def expectations(self, token_files: list[str], report_held: bool) -> list[dict[str, Any]]:
        from hpc_bridge import stewards

        out: list[dict[str, Any]] = []

        def ex(name: str, ok: Any, detail: str, *, info: bool = False) -> None:
            out.append({"name": name, "ok": bool(ok), "detail": detail, "info": info})

        for which, rec in self.jobs.items():
            if which not in ("exit", "cancel"):   # a job the cleanup found unanswered: in the report and `left`
                continue
            box = rec.get("steward_box") or {}
            rows = rec.get("stewards") or []
            sts = rec.get("statuses") or []
            final = rec.get("final") or {}
            state = (str(final.get("state") or "").split() or [""])[0]
            sacct_rows: list[dict[str, str]] = (rec.get("sacct") or {}).get("rows", [])
            alloc = next((r for r in sacct_rows if r.get("JobID") == rec.get("native_id")), {})
            ex(f"{which}.steward_placed", box.get("mailbox") and not box.get("why_none"),
               f"mailbox {box.get('mailbox')}" if box.get("mailbox") else f"none: {box.get('why_none')}")
            heard = [r for r in rows if r.get("started_at") is not None]
            ex(f"{which}.started_heard", heard, f"{len(heard)} steward(s) heard start" +
               (f", on {heard[0].get('host')}" if heard else ""))
            run = [s for s in sts if s.get("steward_running") and (str(s.get("state") or "").split() or [""])[0]
                   == "RUNNING"]
            ex(f"{which}.running_from_a_live_status_answer", run,
               f"{len(run)} status answer(s) said its steward answered running" if run else
               "no status answer said running while the scheduler listed it RUNNING")
            if which == "exit":
                rc = [r.get("rc") for r in rows if r.get("rc") is not None]
                ex("exit.exit_rc_3", 3 in rc, f"the steward's `exit` rc read: {rc or 'none'}")
                quoted = any(re.search(r"Its steward reported its command exited 3\b", s.get("steward") or "")
                             for s in sts)
                ex("exit.answer_quoted_the_exit", quoted, "a status answer said it exited 3, first-hand" if quoted
                   else "no status answer quoted the exit")
                ex("exit.scheduler_failed_rc_3", state == "FAILED" and final.get("exit_code") == 3,
                   f"hpc-bridge's status: {final.get('state')} rc {final.get('exit_code')}")
                ex("exit.sacct_failed_3_0", (alloc.get("State") or "").split()[:1] == ["FAILED"]
                   and alloc.get("ExitCode") == "3:0", f"sacct: {alloc.get('State')} {alloc.get('ExitCode')}")
            else:
                reasons = [r.get("reason") for r in rows if r.get("reason")]
                # informational: a plain scancel on Slurm kills the batch step's processes at once — no TERM first
                # (live on Anvil, 2026-12-14: a trapped batch shell never ran its next line) — so a steward has no
                # chance to report an `ending` on a cancel; the scheduler's CANCELLED is the record
                ex("cancel.ending_signal", "signal" in reasons, f"the steward's `ending` reason read: "
                                                                f"{reasons or 'none'} (a plain scancel kills at once: "
                                                                "not expected)", info=True)
                words = stewards.REASON_WORDS["signal"]
                quoted = any(words in (s.get("steward") or "") for s in sts)
                ex("cancel.answer_quoted_the_ending", quoted, f"a status answer said {words!r}, first-hand" if quoted
                   else "no status answer quoted the ending (none expected after a plain scancel)", info=True)
                c = rec.get("cancel") or {}
                ex("cancel.cancelled_by_its_id_through_hpc_bridge", c.get("status") in ("down", "draining"),
                   f"cancel('{rec.get('job_id')}', 'abort'): {c.get('status')} ({c.get('why')})")
                ex("cancel.scheduler_cancelled", state == "CANCELLED", f"hpc-bridge's status: {final.get('state')}")
                ex("cancel.sacct_cancelled", (alloc.get("State") or "").split()[:1] == ["CANCELLED"],
                   f"sacct: {alloc.get('State')}")
            ex(f"{which}.mailbox_closed", box.get("closed_at") is not None,
               f"closed {_iso(box.get('closed_at'))}" if box.get("closed_at") else "still open")
        if self.block is not None:
            self._block_expectations(ex)
        ex("token_never_shown", self.secrets.caught == 0 and not token_files and not report_held,
           f"{self.secrets.caught} text(s) scrubbed on the way out; state-dir files holding it: {token_files or 'none'}"
           f"; the report before its scrub: {'held it' if report_held else 'clean'}")
        return out

    def _block_expectations(self, ex: Any) -> None:
        b = self.block or {}
        pl = b.get("placement") or {}
        ex("block.terms_within_the_plan", b.get("terms") is not None and b.get("terms_problem") is None,
           "its terms are the planned block" if b.get("terms_problem") is None and b.get("terms") else
           f"not: {b.get('terms_problem')}")
        placed = bool(pl.get("key") and pl.get("mailbox"))
        if b.get("confirmed_at"):
            ex("block.steward_placed", placed, f"mailbox {pl.get('mailbox')} in its config" if placed else
               f"none: {pl.get('why_none') or ('no key in its config' if not pl.get('key') else 'no record')}")
        if placed:
            job = str(b.get("job") or "")
            ex("block.warm", job, f"warm as Slurm job {job} after {b.get('warm_after_s')} s" if job else "never warm")
            rs = b.get("run_shell") or {}
            up = rs.get("steward_up") or {}
            heard = [r for r in b.get("heard") or [] if r.get("started_at") is not None]
            ex("block.steward_up_on_its_job", up.get("agent"), f"steward.up under jobs/{job}: agent {up.get('agent')}"
               if up.get("agent") else f"not read (run_shell {rs.get('phase')}, exit {rs.get('exit')})")
            ex("block.started_heard", heard, f"{len(heard)} steward(s) heard start" +
               (f", on {heard[-1].get('host')}" if heard else ""))
            host = str(rs.get("hostname") or "")
            said = [a.get("answer") or {} for a in (b.get("answers") or {}).values()]
            same = [a for a in said if _same_host(a.get("host"), host)]
            ex("block.running_from_a_live_status_answer", same,
               f"its steward's status() answered from {same[0].get('host')} (the block's hostname: {host})" if same
               else f"no live answer from the block's host {host or '(not read)'}: {said or 'none'}")
            ends = [e.get("answer") or {} for e in b.get("end_answers") or []]
            ok_end = [e for e in ends if str(e.get("cancelling") or "") == job and job]
            ex("block.end_accepted", ok_end, f"its steward's end() answered `cancelling {job}`" if ok_end else
               f"no end() answer named job {job or '?'}: {[e.get('answer') or e.get('error') for e in b.get('end_answers') or []] or 'none sent'}")
        stop = b.get("stop") or {}
        if b.get("confirmed_at"):
            ex("block.stop_down", stop.get("status") == "down" and stop.get("spend_stopped") is True,
               f"stop_endpoint: {stop.get('status')} (spend_stopped {stop.get('spend_stopped')})")
        if placed:
            rows: list[dict[str, str]] = (b.get("sacct") or {}).get("rows", [])
            alloc = next((r for r in rows if r.get("JobID") == b.get("native_id")), {})
            ex("block.sacct_cancelled", (alloc.get("State") or "").split()[:1] == ["CANCELLED"],
               f"sacct: {alloc.get('State')}")
            box = b.get("steward_box") or {}
            ex("block.mailbox_closed", box.get("closed_at") is not None,
               f"closed {_iso(box.get('closed_at'))} by {b.get('closed_by')}" if box.get("closed_at") else "still open")
            reasons = [r.get("reason") for r in b.get("heard") or [] if r.get("reason")]
            ex("block.ending", reasons, f"the steward's `ending` read: {reasons or 'none'} (a plain scancel kills at "
                                        "once: not expected)", info=True)
            secs = b.get("end_to_job_end_s")
            ex("block.end_to_job_end", secs is not None, f"{secs} s from the end() answer to the scheduler's end of "
               f"job {job} (sacct End; squeue right after the stop: {b.get('squeue_after_stop') or 'not listed'!r})"
               if secs is not None else "not measured", info=True)

    def report(self, expectations: list[dict[str, Any]]) -> dict[str, Any]:
        p = self.plan
        return {
            "check": "steward_live_check", "commit": _commit(), "facility": FACILITY, "route": ROUTE,
            "endpoint": ENDPOINT_NAME, "ssh_host": p.ssh_host,
            "plan": {"partition": p.partition, "cores": p.cores, "walltime": p.walltime, "jobs": p.jobs,
                     "block": p.block, "su_job": round(p.su_job, 4), "su_block": round(p.su_block, 4),
                     "su_total": round(p.su_total, 4), "mem_gb": p.mem_gb, "account": "<account>"},
            "token": self.token_facts, "steps": self.steps, "jobs": self.jobs, "block": self.block,
            "torn_down": self.torn_down,
            "interrupted": self.interrupted, "error": self.error, "left": self.leftovers(),
            "expectations": expectations,
            "verdict": "PASS" if expectations and all(e["ok"] for e in expectations if not e.get("info"))
            and not self.error else "FAIL"}


class FacilityCheck(Check):
    """The facility route (step 5): Anvil's facility endpoint, zero SSH — two session blocks on the same terms (the
    second must reuse the first's steward key and config: its user endpoint), each stopped through its steward, and a
    campaign pool aborted through its stewards. No job, no sacct and no teardown: the facility runs the endpoint."""

    def __init__(self, plan: Plan, a: argparse.Namespace, secrets: Secrets) -> None:
        super().__init__(plan, a, secrets)
        self.blocks: list[dict[str, Any]] = []
        self.pool: dict[str, Any] | None = None

    async def run_facility_block(self, n: int) -> dict[str, Any]:
        """One session block through ensure_endpoint_up: its terms checked against the plan before the yes; its
        steward key and mailbox; warm; its lay-down task answered; its steward's `started` read (the first block on a
        facility home waits for the install); one command on it; a live status() answer; then the stop."""
        from hpc_bridge import bring_up, commands, earlier, ledger_session, stewards

        p = self.plan
        if len(self.blocks) >= p.blocks or p.cores > MAX_CORES or p.walltime_s > MAX_WALLTIME_S:
            raise Failed("refused: past the check's hard limits")   # never reached: the plan holds them
        kw: dict[str, Any] = {"partition": p.partition, "cores": p.cores, "walltime": p.walltime, "account": p.account}
        prev = self.blocks[-1] if self.blocks else None
        rec: dict[str, Any] = {"which": f"block{n}", "statuses": []}
        if prev is not None and _end_accepted(prev) and prev.get("stopped_mono") is not None:
            # the record a stop's accepted end() is ending is passed over for ENDING_GRACE_S (no check may be answered
            # by the block being cancelled): block 2 waits it out to take the same key. Nothing bills meanwhile.
            wait = float(stewards.ENDING_GRACE_S) - (time.monotonic() - float(prev["stopped_mono"]))
            if wait > 0:
                self.say(f"  +{self.t():.0f}s {rec['which']}: waiting {wait:.0f} s — {prev['which']}'s ending grace "
                         "(its record's key is not taken while its block is being cancelled)")
                await asyncio.sleep(wait)
        self.blocks.append(rec)
        self.block = rec   # the stop's cleanup reads the block it is on
        started = time.monotonic()
        st = await self.call(bring_up._ensure_endpoint_up(self.app, **kw), "ensure_endpoint_up")
        self._block_status(rec, st, "terms")
        rec["terms"] = st.block.model_dump(mode="json") if st.block is not None else None
        rec["terms_problem"] = self._block_terms_problem(st.block) if st.status == "needs_confirmation" else (
            f"answered {st.status} before any yes")
        if rec["terms_problem"] is not None:
            raise Failed(f"{rec['which']}: hpc-bridge's terms are not the planned block ({rec['terms_problem']}); no "
                         "yes was given")
        rec["confirmed_at"] = time.time()   # from here a block may bill: a failure stops it (`cleanup`)
        st = await self.call(bring_up._ensure_endpoint_up(self.app, confirm_spend=True, **kw), "ensure_endpoint_up (yes)")
        self._block_status(rec, st, "yes")
        self.step(f"{rec['which']}.yes", started, status=st.status, notice=st.notice, terms=rec["terms"])
        led = ledger_session.ledger_of(self.app)
        eid = str(self.app.state.endpoint_id)
        uec = self.app.shapes["compute"].user_endpoint_config
        rec["ref"] = ref = stewards.facility_ref(self.app, eid, uec)
        rec["key"] = dict(uec[stewards.KEY]) if isinstance(uec.get(stewards.KEY), dict) else None
        rec["wire_hash"] = earlier.wire_hash(self.app, uec)
        rec["records"] = [r["request"] for r in led.open_blocks(eid)]
        box = led.steward_box("block", ref) or {}
        rec["placement"] = {"key": rec["key"] is not None, "mailbox": box.get("mailbox"), "why_none": box.get("why_none")}
        if not (rec["key"] and box.get("mailbox")):
            why = box.get("why_none") or "no record of one"
            self.say(f"  +{self.t():.0f}s {rec['which']}: NO steward placed ({why}) — stopped at once")
            await self.stop_facility_block(rec)
            return rec
        self.say(f"  +{self.t():.0f}s {rec['which']}: a steward key in its config (mailbox {box['mailbox']}, record "
                 f"{ref})")
        yes_at = time.monotonic()
        while not (st.status == "up" and st.block_state == "warm"):
            if st.status not in ("up", "provisioning"):
                raise Failed(f"{rec['which']}: ensure_endpoint_up answered {st.status} while it was coming up: "
                             f"{_short(st.notice, 400)}")
            if time.monotonic() - yes_at > QUEUE_WAIT_S:
                raise Failed(f"{rec['which']}: not warm within {QUEUE_WAIT_S // 60} min of the yes")
            await asyncio.sleep(POLL_S)
            st = await self.call(bring_up._ensure_endpoint_up(self.app, recheck=False, **kw), "ensure_endpoint_up")
            self._block_status(rec, st, "wait")
        rec["job"] = st.block_job_id
        rec["warm_after_s"] = round(time.monotonic() - yes_at, 1)
        fut = stewards.local(self.app).laid.get(f"{eid}/{rec['job']}")
        try:
            rec["lay_down"] = await asyncio.wait_for(asyncio.shield(fut), LAYDOWN_WAIT_S) if fut else "not sent"
        except TimeoutError:
            rec["lay_down"] = f"no answer within {LAYDOWN_WAIT_S} s"
        self.say(f"  +{self.t():.0f}s {rec['which']}: warm as job {rec['job']}; its lay-down task: {rec['lay_down']}")
        heard_by = time.monotonic() + STEWARD_WAIT_S
        while True:
            await stewards.read(self.app, "block", ref, budget_s=stewards.READ_S)
            if any(r.get("started_at") is not None and r.get("native") == rec["job"]
                   for r in led.stewards_of("block", ref)) or time.monotonic() > heard_by:
                break
            await asyncio.sleep(POLL_S)
        out = await self.call(commands._run_shell(self.app, BLOCK_CMD, session_id=BLOCK_SESSION, shape="compute"),
                              "run_shell on the block")
        lines = [ln.strip() for ln in (out.stdout or "").splitlines() if ln.strip()]
        up: Any = None
        for ln in lines[1:]:
            try:
                up = json.loads(ln)
                break
            except ValueError:
                continue
        rec["run_shell"] = {"phase": out.phase, "exit": out.exit_code, "hostname": lines[0] if lines else None,
                            "steward_up": up if isinstance(up, dict) else None}
        answers = await stewards.ask(self.app, "block", ref)
        rec["answers"] = {agent: {"answer": answer, "at": _iso(at)} for agent, (answer, at) in answers.items()}
        rec["heard"] = led.stewards_of("block", ref)
        hosts = [a["answer"].get("host") for a in rec["answers"].values()]
        self.say(f"  +{self.t():.0f}s {rec['which']} steward: {len([r for r in rec['heard'] if r.get('started_at')])} "
                 f"heard start in its mailbox; a live status() answer from {hosts or 'none'} (the block's hostname: "
                 f"{rec['run_shell']['hostname']})")
        if prev is not None and prev.get("job"):
            rec["earlier_sacct"] = await self.earlier_sacct(str(prev["job"]), prev.get("end_at"))
        await self.stop_facility_block(rec)
        return rec

    async def earlier_sacct(self, job: str, end_at: float | None) -> dict[str, Any]:
        """The scheduler's truth for an earlier block's job, read FROM this block (run_shell: a facility route has no
        login shape): its state and End (`sacct_cmd`), again every POLL_S while it has no End, at most SACCT_WAIT_S —
        all within this block's own walltime (no block more, no walltime more). `end_at`: its steward's `end()` answer,
        which the End is held against (`sacct_verdict`)."""
        from hpc_bridge import commands

        reads: list[str | None] = []
        state: str | None = None
        end: float | None = None
        until = time.monotonic() + SACCT_WAIT_S
        while True:
            read_at = time.time()   # the last read's: taken before it is sent (`sacct_verdict`)
            out = await self.call(commands._run_shell(self.app, sacct_cmd(job), session_id=BLOCK_SESSION,
                                                    shape="compute"), "run_shell (sacct of the earlier block)")
            state, end = sacct_read(out.stdout, job) if getattr(out, "phase", None) == "complete" else (None, None)
            reads.append(state)
            if (state is not None and state not in STILL and end is not None) or time.monotonic() + POLL_S > until:
                break
            await asyncio.sleep(POLL_S)
        got = {"job": job, "state": state, "end": end, "end_at": end_at, "reads": reads, "via": "run_shell",
               "read_at": read_at}
        self.say(f"  +{self.t():.0f}s the scheduler's accounting for job {job} (sacct, from this block): "
                 f"{sacct_verdict(got)[1]} after {len(reads)} read(s)")
        return got

    async def stop_facility_block(self, rec: dict[str, Any]) -> None:
        """stop_endpoint, with the steward `end()` answers it gets recorded (`EndRecorder`): on a facility endpoint it
        drains, then sends `end()` to the block's current steward; its answer stays `draining`."""
        from hpc_bridge import exchange, ledger_session, stopping

        log: list[dict[str, Any]] = []
        inner = exchange.exchange_of(self.app)
        self.app.exchange = EndRecorder(inner, log)
        started = time.monotonic()
        try:
            st = await self.call(stopping._stop_endpoint(self.app), "stop_endpoint")
        finally:
            self.app.exchange = inner
        rec["stop"] = {"t_s": round(started - self.t0, 1), "took_s": round(time.monotonic() - started, 1),
                       "status": st.status, "spend_stopped": st.spend_stopped, "notice": st.notice}
        rec["stopped"] = st.status in ("draining", "down")
        rec["stopped_mono"] = time.monotonic()
        rec["end_answers"] = [{**e, "at": _iso(e["at"])} for e in log]
        rec["end_at"] = next((e["at"] for e in log if isinstance(e.get("answer"), dict)
                              and e["answer"].get("cancelling")), None)   # our clock: the End is held against it
        self.step(f"{rec['which']}.stop", started, status=st.status, notice=st.notice, end_answers=rec["end_answers"])
        said = [e.get("answer") or e.get("error") for e in log]
        self.say(f"  +{self.t():.0f}s stop_endpoint: {st.status}; its steward's end(): {said or 'not sent'} — "
                 f"{_short(st.notice, 240)}")
        if rec.get("ref"):
            led = ledger_session.ledger_of(self.app)
            rec["steward_box"] = led.steward_box("block", rec["ref"])
            rec["heard"] = led.stewards_of("block", rec["ref"])

    async def run_pool(self) -> None:
        """A campaign pool on the facility endpoint: its terms checked against the plan before the yes (an envelope
        whose cap is the plan's bound and whose max_jobs counts every block of the run), one row, its pool block's
        steward heard, then cancel(<it>, 'abort') through its stewards — again once drained."""
        from hpc_bridge import core, exchange, ledger_session, stewards

        p = self.plan
        spec = {"max_blocks": 1, "walltime": p.pool_walltime, "task_walltime_s": POOL_TASK_S, "partition": p.partition,
                "account": p.account, "cores": p.cores}
        envelope = {"cap": round(p.su_total, 4), "max_jobs": p.blocks + 1, "deadline_hours": p.pool_deadline_min / 60,
                    "accounts": [p.account], "partitions": [p.partition]}
        rec: dict[str, Any] = {"which": "pool", "spec": spec, "envelope": envelope}
        self.pool = rec
        started = time.monotonic()
        res = await self.call(core._open_campaign(self.app, pool=spec, envelope=envelope), "open_campaign")
        rec["terms"] = res.terms.model_dump(mode="json") if res.terms is not None else None
        worst = float(res.terms.worst_case) if res.terms is not None else None
        rec["terms_problem"] = (f"answered {res.phase} ({res.reason})" if res.phase != "needs_confirmation" else
                                "no terms" if worst is None else
                                f"its worst case {worst} {res.terms.unit} is over the plan's {p.su_pool:.4f} SU"
                                if worst > p.su_pool + 1e-6 or res.terms.unit not in SU_UNITS else None)
        if rec["terms_problem"] is not None:
            raise Failed(f"pool: not the planned pool ({rec['terms_problem']}): {_short(res.notice, 300)}")
        res = await self.call(core._open_campaign(self.app, pool=spec, envelope=envelope, confirm_spend=True),
                              "open_campaign (yes)")
        self.step("pool.open", started, phase=res.phase, notice=res.notice)
        if res.phase != "open" or res.campaign is None:
            raise Failed(f"pool: open_campaign answered {res.phase} ({res.reason}): {_short(res.notice, 300)}")
        rec["campaign_id"] = cid = res.campaign.campaign_id
        rec["confirmed_at"] = time.time()
        box = ledger_session.ledger_of(self.app).steward_box("campaign", cid) or {}
        rec["placement"] = {"mailbox": box.get("mailbox"), "why_none": box.get("why_none")}
        self.say(f"  +{self.t():.0f}s pool {cid}: " + (f"a steward in its blocks (mailbox {box['mailbox']})"
                                                      if box.get("mailbox") else f"NO steward ({box.get('why_none')})"))
        earlier_job = str(self.blocks[0].get("job") or "") if self.blocks else ""
        rec["command"] = command = pool_cmd(earlier_job)
        row_sent_at = time.time()   # the row reads sacct after this: its read's lower bound (`sacct_verdict`)
        b = await self.call(core._run_batch(self.app, command=command, rows=[{}], task_walltime_s=POOL_TASK_S,
                                              campaign_id=cid), "run_batch")
        rec["batch"] = {"phase": b.phase, "notice": b.notice, "id": b.batch_id}
        heard_by = time.monotonic() + QUEUE_WAIT_S
        while box.get("mailbox") and time.monotonic() < heard_by:
            st = await self.call(core._status(self.app, cid), "status (campaign)")
            await stewards.read(self.app, "campaign", cid, budget_s=stewards.READ_S)
            heard = [r for r in ledger_session.ledger_of(self.app).stewards_of("campaign", cid) if r.get("started_at")]
            if heard and (st.counts is None or not (st.counts.in_flight or st.counts.backlog)):
                break
            await asyncio.sleep(POLL_S)
        rec["heard"] = ledger_session.ledger_of(self.app).stewards_of("campaign", cid)
        if earlier_job and b.batch_id:   # the row's own read of block 1's job (its tail): the scheduler's truth
            row = await self.call(core._status(self.app, b.batch_id), "status (the pool's row)")
            tail = "\n".join(r.tail for r in getattr(row, "results", None) or [])
            state, end = sacct_read(tail, earlier_job)
            rec["earlier_sacct"] = {"job": earlier_job, "state": state, "end": end,
                                    "end_at": self.blocks[0].get("end_at"), "via": "the pool's row",
                                    "read_at": row_sent_at,
                                    "row_state": [str(r.state) for r in getattr(row, "results", None) or []]}
            self.say(f"  +{self.t():.0f}s the scheduler's accounting for job {earlier_job} (sacct, from the pool's "
                     f"row): {sacct_verdict(rec['earlier_sacct'])[1]}")
        aborts: list[dict[str, Any]] = []
        rec["aborts"] = aborts
        for i in range(4):   # the first only stops admission; end() goes once drained (SEND_GRACE_S after the abort)
            log: list[dict[str, Any]] = []
            inner = exchange.exchange_of(self.app)
            self.app.exchange = EndRecorder(inner, log)
            try:
                r = await self.call(core._cancel(self.app, cid, "abort"), "cancel (abort)")
            finally:
                self.app.exchange = inner
            aborts.append({"t_s": self.t(), "status": r.status, "notice": r.notice,
                           "end_answers": [{**e, "at": _iso(e["at"])} for e in log]})
            self.say(f"  +{self.t():.0f}s cancel('{cid}', 'abort') #{i + 1}: {r.status} — {_short(r.notice, 240)}")
            if any(isinstance(e.get("answer"), dict) and e["answer"].get("cancelling") for e in log):
                break
            await asyncio.sleep(ABORT_AGAIN_S)
        rec["stopped"] = True

    async def cleanup(self) -> None:
        """A block asked for and not stopped: stop_endpoint; a pool opened: cancel(<it>, 'abort')."""
        from hpc_bridge import core

        b = self.block
        if b is not None and b.get("confirmed_at") and not b.get("stopped"):
            try:
                await self.stop_facility_block(b)
            except BaseException as exc:  # noqa: BLE001 - said; `left` names it
                b["cleanup"] = {"error": type(exc).__name__}
        pl = self.pool
        if pl is not None and pl.get("campaign_id") and not pl.get("stopped"):
            try:
                r = await asyncio.wait_for(core._cancel(self.app, pl["campaign_id"], "abort"), CALL_S)
                pl["cleanup"] = {"status": r.status, "notice": r.notice}
            except BaseException as exc:  # noqa: BLE001 - said; `left` names it
                pl["cleanup"] = {"error": type(exc).__name__}

    async def teardown(self) -> None:
        self.torn_down = None   # the facility runs the endpoint: nothing of ours to tear down

    def leftovers(self) -> list[str]:
        out = []
        confirmed = {str(r["earlier_sacct"]["job"]) for r in [*self.blocks, self.pool or {}]
                     if r.get("earlier_sacct") is not None and sacct_verdict(r["earlier_sacct"])[0] == "pass"}
        for b in self.blocks:
            job = b.get("job")
            if not b.get("confirmed_at") or (job and str(job) in confirmed):
                continue
            if _end_accepted(b):   # the steward's word only: the scheduler's accounting is the confirmation
                out.append(f"{b['which']} (Slurm job {job}): its steward accepted end() and answered `cancelling "
                           f"{job}`; if `squeue -j {job}` still lists it, `scancel {job}` on Anvil ends it")
            else:
                out.append(f"{b['which']} (Slurm job {job or 'not named'}) may still run: `scancel {job or '<its id>'}` "
                           f"on Anvil ends it (it idle-releases, or ends at its {self.plan.walltime} walltime, on its own)")
        pl = self.pool
        if pl is not None and pl.get("campaign_id"):
            jobs = [r.get("native") for r in pl.get("heard") or [] if r.get("native")]
            out.append(f"the pool {pl['campaign_id']}'s block ({', '.join(jobs) or 'its job not named'}) if its steward's "
                       "end() was not accepted: `scancel <its id>` on Anvil; it idle-releases or ends at its "
                       f"{self.plan.pool_walltime} walltime on its own")
        out += self.left
        out.append("the node program in ~/.hpc-bridge/counterpart on Anvil's facility home, with its 0600 credential "
                   "(shared with the personal route and swarms; the token in it expires on its own)")
        return out

    def expectations(self, token_files: list[str], report_held: bool) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []

        def ex(name: str, ok: Any, detail: str, *, info: bool = False) -> None:
            out.append({"name": name, "ok": bool(ok), "detail": detail, "info": info})

        for b in self.blocks:
            w = b["which"]
            pl = b.get("placement") or {}
            ex(f"{w}.terms_within_the_plan", b.get("terms") is not None and b.get("terms_problem") is None,
               "its terms are the planned block" if b.get("terms_problem") is None else f"not: {b.get('terms_problem')}")
            placed = bool(pl.get("key") and pl.get("mailbox"))
            ex(f"{w}.steward_placed", placed, f"mailbox {pl.get('mailbox')} in its config" if placed else
               f"none: {pl.get('why_none') or 'no key in its config'}")
            if not placed:
                continue
            job = str(b.get("job") or "")
            ex(f"{w}.warm", job, f"warm as Slurm job {job} after {b.get('warm_after_s')} s" if job else "never warm")
            ex(f"{w}.lay_down_landed", b.get("lay_down") in ("ready", "started"), f"its lay-down task: {b.get('lay_down')}")
            heard = [r for r in b.get("heard") or [] if r.get("started_at") is not None and r.get("native") == job]
            ex(f"{w}.started_heard", heard, f"its steward heard start on {heard[-1].get('host')}" if heard else
               "no `started` of its job read")
            host = str((b.get("run_shell") or {}).get("hostname") or "")
            said = [a.get("answer") or {} for a in (b.get("answers") or {}).values()]
            same = [a for a in said if _same_host(a.get("host"), host)]
            ex(f"{w}.running_from_a_live_status_answer", same,
               f"its steward's status() answered from {same[0].get('host')} (the block's hostname: {host})" if same
               else f"no live answer from the block's host {host or '(not read)'}: {said or 'none'}")
            ends = [e.get("answer") or {} for e in b.get("end_answers") or []]
            ok_end = [e for e in ends if str(e.get("cancelling") or "") == job and job]
            ex(f"{w}.end_accepted", ok_end, f"its steward's end() answered `cancelling {job}`" if ok_end else
               f"no end() answer named job {job or '?'}: {[e.get('answer') or e.get('error') for e in b.get('end_answers') or []] or 'none sent'}")
            stop = b.get("stop") or {}
            notice = str(stop.get("notice") or "")
            said = (f"Its steward accepted `end()` for scheduler job {job} and answered `cancelling {job}` (first-hand: "
                    "its `end()` answer at")
            ex(f"{w}.stop_draining_named_first_hand", stop.get("status") == "draining" and stop.get("spend_stopped")
               is not True and notice.startswith("END ACCEPTED BY ITS STEWARD") and said in notice
               and f"still listed on the facility, the user ends it with `scancel {job}`" in notice,
               f"stop_endpoint: {stop.get('status')} — {_short(notice, 160)}")
            if b.get("earlier_sacct") is not None:
                _sacct_expectation(ex, f"{w}.earlier_job_cancelled_at_its_steward_end", b["earlier_sacct"])
        if len(self.blocks) == 2 and all((b.get("placement") or {}).get("key") for b in self.blocks):
            b1, b2 = self.blocks
            ex("block2.same_key_and_user_endpoint", b1.get("key") == b2.get("key") and b1.get("wire_hash") ==
               b2.get("wire_hash") and b2.get("records") == b1.get("records"),
               f"key {(b2.get('key') or {}).get('record')} = {(b1.get('key') or {}).get('record')}; the config's hash "
               f"{b2.get('wire_hash')} = {b1.get('wire_hash')}; records {b2.get('records')}")
            ex("block2.a_new_job", b1.get("job") and b2.get("job") and b1.get("job") != b2.get("job"),
               f"jobs {b1.get('job')} then {b2.get('job')}")
        pl = self.pool
        if pl is not None:
            placed = bool((pl.get("placement") or {}).get("mailbox"))
            ex("pool.terms_within_the_plan", pl.get("terms") is not None and pl.get("terms_problem") is None,
               "its terms are the planned pool" if pl.get("terms_problem") is None else f"not: {pl.get('terms_problem')}")
            ex("pool.steward_placed", placed, f"mailbox {(pl.get('placement') or {}).get('mailbox')}" if placed else
               f"none: {(pl.get('placement') or {}).get('why_none')}")
            heard = [r for r in pl.get("heard") or [] if r.get("started_at") is not None]
            ex("pool.started_heard", heard, f"{len(heard)} pool steward(s) heard start" if heard else "none heard")
            aborts = pl.get("aborts") or []
            first = aborts[0] if aborts else {}
            ex("pool.abort_not_refused", first.get("status") == "draining" and "Refused" not in str(first.get("notice")),
               f"cancel(abort) #1: {first.get('status')}")
            jobs = {str(r.get("native")) for r in heard if r.get("native")}
            ok_end = [e for a in aborts for e in a.get("end_answers") or []
                      if isinstance(e.get("answer"), dict) and str(e["answer"].get("cancelling")) in jobs]
            ex("pool.end_accepted_once_drained", ok_end, f"end() answered `cancelling {ok_end[0]['answer']['cancelling']}`"
               if ok_end else f"none accepted over {len(aborts)} abort call(s)")
            ex("pool.never_down", all(a.get("status") == "draining" for a in aborts),
               f"statuses: {[a.get('status') for a in aborts]}")
            if pl.get("earlier_sacct") is not None:
                _sacct_expectation(ex, "pool.earlier_job_cancelled_at_its_steward_end", pl["earlier_sacct"])
        ex("token_never_shown", self.secrets.caught == 0 and not token_files and not report_held,
           f"{self.secrets.caught} text(s) scrubbed on the way out; state-dir files holding it: {token_files or 'none'}"
           f"; the report before its scrub: {'held it' if report_held else 'clean'}")
        return out

    def report(self, expectations: list[dict[str, Any]]) -> dict[str, Any]:
        p = self.plan
        return {
            "check": "steward_live_check", "commit": _commit(), "facility": FACILITY, "route": FACILITY_ROUTE,
            "endpoint": p.entry.compute_mep_uuid,
            "plan": {"partition": p.partition, "cores": p.cores, "walltime": p.walltime, "blocks": p.blocks,
                     "pool": p.pool, "pool_walltime": p.pool_walltime, "pool_deadline_min": p.pool_deadline_min,
                     "su_block": round(p.su_block, 4), "su_pool": round(p.su_pool, 4),
                     "su_total": round(p.su_total, 4), "mem_gb": p.mem_gb, "account": "<account>"},
            "token": self.token_facts, "steps": self.steps, "blocks": self.blocks, "pool": self.pool,
            "interrupted": self.interrupted, "error": self.error, "left": self.leftovers(),
            "expectations": expectations,
            "verdict": "PASS" if expectations and all(e["ok"] for e in expectations if not e.get("info"))
            and not self.error else "FAIL"}


def _end_accepted(rec: dict[str, Any]) -> bool:
    """A block's stop had its steward's `end()` accepted (an answer `cancelling <job>`)."""
    return any(isinstance(e.get("answer"), dict) and e["answer"].get("cancelling") for e in rec.get("end_answers") or [])


def _sacct_expectation(ex: Any, name: str, got: dict[str, Any]) -> None:
    """The scheduler's truth for the earlier block's job, held against its steward's `end()` answer (`sacct_verdict`):
    pass, INFO (no End yet: not a failure), or FAIL."""
    verdict, words = sacct_verdict(got)
    ex(name, verdict == "pass", words, info=verdict == "info")


async def run_facility(check: FacilityCheck, tok_exp: tuple[str, float]) -> int:
    """The facility route: connect, block 1, block 2 (the same terms, the same session), the pool; on any exception or
    Ctrl-C a block asked for is stopped and a pool opened is aborted. Returns the exit code (`finish` writes the
    report)."""
    from hpc_bridge import stewards

    check.app = new_app()
    stewards.hand_token(check.app, *tok_exp)
    del tok_exp
    refused = False
    try:
        check.say("1. connect (the facility route: zero SSH)")
        await check.connect()
        check.say(f"2. block 1: {check.plan.cores} cores, {check.plan.walltime} on {check.plan.partition}, then its stop")
        first = await check.run_facility_block(1)
        if (first.get("placement") or {}).get("mailbox"):
            if check.plan.blocks > 1:
                check.say("3. block 2: the same terms, the same session — its steward key and user endpoint again")
                await check.run_facility_block(2)
            if check.plan.pool:
                check.say(f"4. the pool: one block of {check.plan.cores} cores, {check.plan.pool_walltime}, one row, "
                          "then cancel(abort) through its stewards")
                await check.run_pool()
        else:
            check.say("3. the rest skipped: block 1 got no steward, so a later block or a pool would get none either")
    except Refused as exc:
        refused = not check.blocks
        check.error = f"refused: {exc}"
        check.say(f"REFUSED: {exc}")
    except (Exception, asyncio.CancelledError) as exc:  # noqa: BLE001 - a failure is a result: what bills goes first
        if isinstance(exc, asyncio.CancelledError):
            check.interrupted = True
            task = asyncio.current_task()
            if task is not None:
                task.uncancel()
        check.error = f"{type(exc).__name__}: {exc}" if not check.interrupted else "interrupted (Ctrl-C)"
        check.say(f"STOPPED: {check.error}")
    if check.error is not None:
        await check.cleanup()
    await check.teardown()
    return EXIT_REFUSED if refused else EXIT_INTERRUPTED if check.interrupted else EXIT_OK


def _same_host(a: Any, b: Any) -> bool:
    """Two names of one host: equal, or equal up to the first dot (a short name and its FQDN)."""
    a, b = str(a or ""), str(b or "")
    return bool(a and b) and (a == b or a.split(".")[0] == b.split(".")[0])


def _commit() -> str | None:
    import subprocess

    try:
        out = subprocess.run(["git", "-C", str(Path(__file__).resolve().parent), "rev-parse", "--short", "HEAD"],
                             capture_output=True, text=True, timeout=10, stdin=subprocess.DEVNULL)
    except (OSError, subprocess.SubprocessError):
        return None
    return out.stdout.strip() or None


def new_app() -> Any:
    """hpc-bridge's app for the check, as the live runner builds one, with stewards on for it alone — and node
    telemetry off, as the check was proven (both are on by default since 2026-12-16; `isolate` turns them off in the
    environment, so hpc-bridge's own login asks only its usual scopes)."""
    from hpc_bridge import server
    from hpc_bridge.endpoint import EndpointCLI
    from hpc_bridge.facility.local import LocalFacility
    from hpc_bridge.profile import Profile

    return server.AppCtx(facility=LocalFacility(EndpointCLI()), profile=Profile(), stewards=True, telemetry=False)


async def run(check: Check, tok_exp: tuple[str, float]) -> int:
    """The live check: connect, prepare, job 1, job 2, the block; on any exception or Ctrl-C the endpoint stopped when a
    block was asked for and the jobs cancelled by their ids; then the teardown. Returns the exit code (`finish` writes
    the report)."""
    from hpc_bridge import stewards

    check.app = new_app()
    stewards.hand_token(check.app, *tok_exp)
    del tok_exp
    refused = False
    try:
        check.say("1. connect")
        await check.connect()
        check.say("2. the node program and the exchange token on the facility home")
        await check.prepare()
        check.say(f"3. job 1 (exit): `{EXIT_CMD}`")
        first = await check.run_job("exit", EXIT_CMD, cancel_when_running=False)
        if check.plan.jobs == 2:
            if (first.get("placement") or {}).get("mailbox"):
                check.say(f"4. job 2 (cancel): `{CANCEL_CMD}`")
                await check.run_job("cancel", CANCEL_CMD, cancel_when_running=True)
            else:
                check.say("4. job 2 skipped: job 1 got no steward, so the cancel would prove nothing more")
        if check.plan.block:
            if (first.get("placement") or {}).get("mailbox"):
                check.say(f"5. the block: {check.plan.cores} cores, {check.plan.walltime} on {check.plan.partition}, "
                          "then stop_endpoint")
                await check.run_block()
            else:
                check.say("5. the block skipped: job 1 got no steward, so the block's would get none either")
    except Refused as exc:
        refused = not check.jobs
        check.error = f"refused: {exc}"
        check.say(f"REFUSED: {exc}")
    except (Exception, asyncio.CancelledError) as exc:  # noqa: BLE001 - a failure is a result: the jobs go first
        if isinstance(exc, asyncio.CancelledError):
            check.interrupted = True
            task = asyncio.current_task()
            if task is not None:
                task.uncancel()
        check.error = f"{type(exc).__name__}: {exc}" if not check.interrupted else "interrupted (Ctrl-C)"
        check.say(f"STOPPED: {check.error}")
    if check.error is not None:
        await check.cleanup()
    await check.teardown()
    return EXIT_REFUSED if refused else EXIT_INTERRUPTED if check.interrupted else EXIT_OK


def finish(check: Check, code: int) -> int:
    """The expectations, the report (scrubbed, checked, 0600) and the summary. Returns the exit code."""
    p = check.plan
    token_files = files_holding(p.state_dir, check.secrets) if p.state_dir is not None else []
    report_held = check.secrets.holds(json.dumps(check.report([]), default=str))   # before its scrub
    exps = check.expectations(token_files, report_held) if check.jobs or check.block else []
    rep = check.report(exps)
    text = check.secrets.scrub(json.dumps(rep, indent=2, default=str))
    if p.out is not None:
        p.out.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(p.out, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as fh:
            fh.write(text + "\n")
        if check.secrets.held_in(p.out.read_bytes()):
            check.say("FAIL: the report holds a secret after its scrub — deleted")
            p.out.unlink()
    check.say("\nSUMMARY")
    for e in rep["expectations"]:
        mark = ("INFO" if not e["ok"] else "PASS") if e.get("info") else ("PASS" if e["ok"] else "FAIL")
        check.say(f"  [{mark}] {e['name']}: {e['detail']}")
    left = rep["left"]
    if left:
        check.say("What is left:")
        for item in left:
            check.say(f"  - {item}")
    check.say(f"VERDICT: {rep['verdict']}" + (f" — report: {p.out}" if p.out is not None else ""))
    if code != EXIT_OK:
        return code
    return EXIT_OK if rep["verdict"] == "PASS" else EXIT_FAILED


def main(argv: list[str]) -> int:
    global QUEUE_WAIT_S
    a = parse(argv)
    if a.queue_wait_min < 1:
        print("REFUSED: --queue-wait-min is at least 1\nNothing was submitted.")
        return EXIT_REFUSED
    QUEUE_WAIT_S = a.queue_wait_min * 60   # queued time bills nothing: the spend bound is unchanged
    state_dir, why = state_dir_problem(a.state_dir)
    isolate(state_dir)   # before anything of hpc-bridge's is imported
    plan, refusals = plan_of(a, state_dir)
    if why is not None:
        refusals.insert(0, why)
    for line in plan_lines(plan) if plan is not None else []:
        print(line)
    if refusals:
        for r in refusals:
            print(f"REFUSED: {r}")
        print("Nothing was submitted.")
        return EXIT_REFUSED
    assert plan is not None and plan.state_dir is not None and plan.academy_home is not None
    if a.dry_run:
        print("dry run: nothing connected or submitted, no network. To run it: the same line without --dry-run, "
              "with --yes.")
        return EXIT_OK
    if not a.yes:
        print("REFUSED: --yes is required to submit (the spend above is what it approves). Nothing was submitted.")
        return EXIT_REFUSED
    plan.state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    secrets = Secrets()
    secrets.mask(plan.account, "<account>")
    sys.stdout = Scrubbed(sys.stdout, secrets)   # this script's lines and every library's, scrubbed from here on
    sys.stderr = Scrubbed(sys.stderr, secrets)
    check = FacilityCheck(plan, a, secrets) if plan.route == FACILITY_ROUTE else Check(plan, a, secrets)
    try:
        tok, exp, refreshed = exchange_token(plan.academy_home, secrets)
        check.token_facts = {"expires_at": _iso(exp), "expires_in_h": round((exp - time.time()) / 3600, 2),
                             "refreshed": refreshed}
        check.say(f"exchange token: read from the sign-in store, {check.token_facts['expires_in_h']} h left"
                  + (" (refreshed)" if refreshed else "") + " — never shown")
        from hpc_bridge.login import LoginFlow

        if LoginFlow().login_required():
            raise Refused("no hpc-bridge Globus login in the Compute SDK's store (GLOBUS_COMPUTE_USER_DIR, else "
                          "~/.globus_compute): sign in with hpc-bridge first")
    except Refused as exc:
        print(f"REFUSED: {exc}. Nothing was submitted.")
        return EXIT_REFUSED
    except KeyboardInterrupt:
        print("Interrupted before anything was submitted.")
        return EXIT_INTERRUPTED
    except Exception as exc:  # noqa: BLE001 - a sign-in that failed: said by its class (its text is scrubbed anyway)
        print(f"REFUSED: the sign-ins could not be read ({type(exc).__name__}: {_short(exc, 200)}). Nothing was "
              "submitted.")
        return EXIT_REFUSED
    try:
        code = asyncio.run(run_facility(check, (tok, exp)) if isinstance(check, FacilityCheck) else
                           run(check, (tok, exp)))
    except KeyboardInterrupt:   # a second Ctrl-C during the cleanup: what may be left is said
        check.interrupted = True
        check.error = check.error or "interrupted (Ctrl-C)"
        code = EXIT_INTERRUPTED
    del tok
    code = finish(check, code)
    sys.stdout.flush()
    os._exit(code)   # the SDKs' threads must not hold the exit


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
