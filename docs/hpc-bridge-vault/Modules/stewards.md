# stewards.py

> [!abstract] Role
> hpc-bridge's side of a job's **steward**: the [[counterpart]]'s second role (`--role steward`), a small Academy agent that a job hpc-bridge writes starts beside its payload — one line of its frozen `job.sh`, never a Globus Compute task. It reports into its record's own mailbox on the [[exchange]]: `started` (its host), a `heartbeat` every 30 s, `exit` (the payload's exit code) and `ending` (a SIGTERM: walltime, a cancel). It witnesses; the scheduler stays the record and the only source of a charge. This module places a steward (or says why not), reads the mailbox, turns what was read into first-hand words, and closes ended records' mailboxes. Step 3 of [[Stewards]]: `submit_job` jobs on SSH routes ([[jobs]]). Blocks, campaigns and facility endpoints are later steps.

## One flag, and "no steward" everywhere

- **`HPC_BRIDGE_STEWARDS`**, read only by [[config]] `stewards()` (its default `config.STEWARDS_DEFAULT = False`), once at start (`server.STEWARDS`), carried as `AppCtx.stewards`. Flipping that constant is the whole change to make stewards the default (plus the consent note of [[Stewards]] §8). No answer names the flag, and no wording says "opt-in" or "experimental" (pinned by `tests/test_stewards.py`).
- **Off:** `place` returns `Placement()` (no mailbox, no reason), writes no row and reaches nothing; every `job.sh` is byte for byte what it was (pinned against the code before stewards, and structurally: the flag-on script minus its five steward lines is the flag-off script).
- **On:** every placement writes its `steward_box` row ([[ledger]]): a mailbox, or why there is none. Every reader takes absent evidence as the normal case.
- Steward evidence **never writes a job, block, campaign or envelope row**, never moves a state, a charge or a hold, and never sets a `native_id`. A test runs the same meter readings with and without steward events and compares the rows.

## What it does

- **`place(app, kind, ref, *, walltime_s, footprint_ok, array=False, token=None) -> Placement(mailbox, why_none)`**, asked in order, stopping at the first "none":
  1. stewards on (else `Placement()`, nothing written);
  2. the registry's `node_exchange` ([[Facility catalog]]; `Compute.node_exchange`, through `MachineProfile.node_exchange`): `none` → `unreachable`; `direct`, `proxy` or unknown → try;
  3. the mode's rule: an array → `array`; under the footprint rule → `small`;
  4. the token: none at all → `consent`; one expiring before `walltime_s` + 1 h → `token_short`. No exchange scope applies (an exchange of the user's own with no auth) → none needed;
  5. the install ([[swarm_sched]] `install`, [[node_install]] `install_cmd`), in the stewards' own login session `_hpc-bridge-steward` (so Jobs mode's internal session is never held and `jobs._login_free` never reads busy). The call is this process's own asyncio task: still running when the placement's time is up → `installing`, and the next placement waits on the same call (one past the sync-wait is read as `lay_down` reads its task); `HPCB_CP_FAILED` → `install_failed`. This process remembers an endpoint once installed;
  6. the credential: [[node_install]] `write_credential` (a function task, the 0600 file), skipped when this process's last write there is good past `walltime_s` + 1 h; not written → `install_failed`;
  7. the record's mailbox: `new_mailbox`, bounded at `CALL_TIMEOUT_S` (10 s); it must be a UUID (it goes into `job.sh`); failure → `mailbox`.

  The whole placement is bounded at `PLACE_BUDGET_S` (30 s); out of time, the reason is the step it was on. Never call it under `app.lock` ([[jobs]] `_write_and_submit` does not hold it).
- **The footprint rule** (`footprint_ok`): a job gets a steward when it holds whole nodes, or at least `STEWARD_MIN_MEM_GB = 4.0` a node — `memory_gb` when stated, else the partition's per-core share times its cores ([[resources]] `_slice_memory`). Unknown counts as small. A steward costs ~80 MB a process (A5): 2 % at 4 GB.
- **The token** ([[Stewards]] §8, default A): with stewards on, [[login]] `required_scopes()` adds the exchange's scope ([[exchange]] `exchange_scope`), so an existing login is asked for that consent once. `login.exchange_token()` refreshes one access token for the exchange's resource server from the stored login (as `check_stored_login(force_refresh=True)` does), off the event loop. This process keeps it in `Local.token` (never shown: `repr=False`) and refreshes it only when it does not cover what is asked. The exchange's refresh token stays on this machine: the login node's copy of the credentials is the endpoint's floor ([[credentials]]). **`hand_token(app, tok, expires_at)`** (or `place(…, token=…)`) hands one in instead: the seam for a live test with no hpc-bridge login. A token is never logged, printed, put in a script or a command.
- **`read(app, kind, ref, *, budget_s=READ_S)`**: the record's open mailbox, read through [[exchange]] `read_events` (bounded; what is left waits for the next read). Each event is checked (`clean`: schema v1, `kind` one of the four, `agent` a UUID, `seq` an int ≥ 1; a host, a job id or a reason that does not look like one is dropped, never kept as said) and kept at once by `Ledger.hear`, which drops a duplicate by (agent, seq). Records `read_at` on success, `read_error` on failure (the last success kept). A box on another exchange than this process's is not read.
- **`evidence(led, kind, ref, now) -> [Evidence]`**, per steward:

  | Value | When | What it allows |
  |---|---|---|
  | `running` | a `started` read, no `exit`/`ending`, heard within `SILENT_S` (90 s) before our last successful read | "Its steward reports it running on `<host>` since T" |
  | `exited` | its `exit` read | "…exited `<rc>` at T …; the scheduler's accounting follows" |
  | `ending` | its `ending` read | "…ending at T: walltime / cancelled / its job script exited" |
  | `silent` | up, nothing for `SILENT_S` before a read that succeeded | the fact only: "last heard at T, and nothing since by our read at R: the scheduler's state above is the record" |
  | `unread` | our last read failed, or is older than `SILENT_S` | nothing |
  | `none` | no row, no mailbox, or no `started` read | nothing |

  Silence counts only after a read of ours that succeeded: a sleeping laptop or an exchange outage is our silence. `T` in "since T" and "at T" is the steward's own clock in that event (shown only, never used for liveness); every first-hand line quotes the event (`` `started` ``, `` `exit` ``, `` `ending` ``) and when it was read.
- **`words(evs, *, ended=False)`** / **`said(led, kind, ref, *, ended=False)`**: the evidence in an answer's words; `""` when it allows nothing, so an answer with no steward to speak of is exactly the answer without stewards. With `ended` (the scheduler already says the record ended) an up steward says nothing of now; an `exit` or `ending` read stays true.
- **`close_ended(app, *, budget_s=CLOSE_BUDGET_S)`**: each open mailbox whose record the scheduler says ended (`Ledger.boxes_to_close`: a job in `JOB_ENDED`, a block record with `ended_at`, a campaign closed) — one last read, then every steward of it and the record's mailbox terminated on the exchange (a gone one: nothing), and the box closed. A box whose last read or terminate failed waits for the next sweep, as does what the budget did not reach. Idempotent; it reads only the ledger and the exchange, so a restarted server closes what a gone one left. It runs from [[jobs]] `status` (any `job-`/`env-` id), and from [[server]] `connect_facility`, `stop_endpoint` and `teardown_endpoint` (5 s at most, `server.STEWARD_CLOSE_S`; their answers unchanged). Needed because a killed node's steward never closes its own mailbox (academy#346).

## The job.sh lines

[[jobs]] `job_script(…, steward=<mailbox>)` adds them (`jobs.steward_lines`) only when a steward is placed: `__hpcb_t0=$(date +%s.%N)` first after the directives; after `__hpcb_dir`/`__hpcb_task` and before the scrub, the steward started as a **direct child** of the batch shell, only where the node program is installed (`$HOME/.hpc-bridge/counterpart`: `venv/bin/python` and `counterpart.json`), with `--role steward --mailbox <uuid> --record <job id> --payload --walltime-s <n> --t0 "$__hpcb_t0" --dir "$__hpcb_dir"`, its output to `steward[.<task>].log`; and after the exit code is written, a wait for a steward that registered (`steward.up`) to report it, never more than 15 s. Ids and paths only. Tested under bash: the wait only after `steward.up`, the payload runs when the steward fails or is not installed, and the 15 s cap.

## See also
[[Stewards]] (the design) · [[Job stewards]] (the spike evidence) · [[counterpart]] · [[node_install]] · [[exchange]] · [[jobs]] · [[ledger]] · [[login]] · [[Configuration]]
