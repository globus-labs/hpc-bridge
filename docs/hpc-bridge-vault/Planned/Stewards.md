# Stewards: design

> [!abstract] In one line
> Designed 2026-12-13, not built. A **steward** is the second role of the one shipped node program ([[counterpart]]): a small Academy agent that a job or block hpc-bridge writes starts beside its payload, never as a Globus Compute task. It gives hpc-bridge a first-hand channel per job: events (`started`, `heartbeat` every 30 s, `exit`, `ending`) into a mailbox on the exchange, and the actions `status()`, `checkpoint(sig)` and `end()` (a cancel of its own job only). It witnesses; the scheduler stays the record. It starts behind one flag, `HPC_BRIDGE_STEWARDS`, and "no steward" is a first-class path everywhere. **On by default for every user since 2026-12-16** (the user's decision; `HPC_BRIDGE_STEWARDS=0` turns it off): R1 and §8. The spike evidence is [[Job stewards]]; this note is what the builders follow.

_Design note, 2026-12-13, against `main` at 0b53d56 and the structure the node-roles refactor (step 2, branch `refactor/node-roles`) is building: a shared core in `counterpart.py` (exchange registration, the JSON-only `RuntimeConfig`, the credential read, the start-up push, signals, `guard_listen`), a swarm role, a role per launch, and the facility-home install (venv, credential, config; today `swarm_sched.install_cmd`, `lay_down`, `_write_token`) moved to a shared module, now `node_install.py` (#350), called "the install module" below. The user's decisions of 2026-12-13 are taken as given. No product code._

## 0. The calls in brief

1. **One node program, two roles.** `swarm` is today's counterpart. `steward` has no command shell and **no dead-man switch**: a job or block runs on while the laptop sleeps, and its walltime and idle release bound it.
2. **One flag**, `HPC_BRIDGE_STEWARDS`, read in one place, its default a module constant. Every rule of §1 is written so that flipping that constant is the whole change.
3. **One mailbox per record**: a Jobs-mode job, a block request, a campaign. Not per server or per envelope (§4). On a facility endpoint a session block's record is its config (`cfg:<hash>`), keyed per session and terms, so one mailbox serves that session's successive blocks on those terms (the addendum, §14).
4. **Two new ledger tables** (`steward_box`, `steward`). No existing table gains a column; steward evidence never writes a job, block, campaign or envelope row (§5).
5. **A steward may say "running" or "ended" first-hand.** Silence, `INACTIVE` or a failed call only sends hpc-bridge to the scheduler. `down` and billing stay the scheduler's (§6).
6. **Tonight:** step 3 (a steward in `submit_job` jobs on SSH routes) and step 4 (SSH blocks, plus `StewardChannel` proven against the scheduler). Facility endpoints came in step 5 (§14); arrays, small slices and rotation in step 6 (§15).
7. **The token, default for tonight:** with the flag on, hpc-bridge's own Globus login also asks for the exchange's scope. An existing user consents once more. A job that outlasts the token's 48 h gets no steward until rotation exists (step 6, §15: it does now, where hpc-bridge rotates). **A decision for the user** (§8, §13 Q1).

```mermaid
flowchart LR
  S[hpc-bridge server] -- "placement: token file (0600), mailbox, job.sh line / worker_init snippet" --> L[login shape]
  J[job.sh or block] -- "starts, as a direct child" --> W[steward]
  W -- "started · heartbeat · exit · ending" --> M[(record's mailbox<br/>on the exchange)]
  S -- "read (bounded), dedup by agent+seq" --> M
  S -- "status() · checkpoint() · end() (bounded)" --> W
  S -- "the record: squeue / sacct / qstat" --> L
```

## 1. Rules for every step

**The flag.**
- **R1. One flag, read once.** `HPC_BRIDGE_STEWARDS` is read by `config.stewards()` only, with its default in `config.STEWARDS_DEFAULT` (`True` since 2026-12-16; `False` before). It follows the precedent of `config.reach()`: 1/true/yes/on and 0/false/no/off, anything else off with a line on stderr. `server.STEWARDS = config.stewards()` reads it once at start, and `AppCtx.stewards` carries it. Nothing else reads the environment variable. Making stewards the default meant changing that constant, plus the consent note of §8: done on 2026-12-16, with node telemetry's `TELEMETRY_DEFAULT` ([[Node telemetry]]).
- **R2. "No steward" is a first-class path.** Every placement can answer "none" with a reason (§5 `why_none`). Every reader takes absent evidence as the normal case. A facility whose compute nodes cannot reach the exchange (`node_exchange: none`, §10) never gets a steward.
- **R3. The same records, state rules and stop paths, with the flag on or off.**
  - No existing table gains a column. Steward evidence never writes `job`, `block`, `campaign` or `envelope` rows, never changes a `job.state`, charge or hold, and never sets a `native_id`.
  - With the flag off, every new `job.sh` and every new user-endpoint config is byte for byte today's.
  - A record that already has a steward keeps its steward key in its config whatever the flag of the process restoring it (§7, the warning).
  - A steward may make a step happen **sooner**. It never adds, removes or reorders a decision: the same questions, the same states, `down` only from the scheduler's listing.
- **R4. Tests run under both settings.** The affected test modules use a fixture parametrized on `app.stewards` (False, True). CI runs the unit tier and the agentic harness suite once more with the other setting: `HPC_BRIDGE_STEWARDS=0` since the default flipped (2026-12-16; `=1` before), and the unit tier once more with `HPC_BRIDGE_TELEMETRY=0` (stewards on, telemetry off) on one matrix entry. An AppCtx built without `stewards=` reads the flag as the server would (`field(default_factory=config.stewards)`, and telemetry likewise: the review of #390), so the `=0` leg runs every test-built app off and the default leg on; it never reaches a network for them: `tests/conftest.py` refuses the hosted exchange's and Globus's hosts in the test process and fails the session if anything looked one up (`_never_the_hosted_services`). A test asserts that the flag-off `job.sh` and wire configs are unchanged; `tests/test_stewards.py` pins the defaults on and each `0` turning them off, through the real server start.
- **R5. No product wording says "opt-in" or "experimental"**, and no answer names the flag — but one: the login's reason when the exchange's consent alone is missing (`config.EXCHANGE_CONSENT_WHY`, §8), which names `HPC_BRIDGE_STEWARDS=0` as the way to use hpc-bridge without stewards (the review of #390, 2026-12-16). The variable's name stays in `config.py` alone; a grep test pins both.

**The user's principles, applied.**
- **Familiar HPC words:** a steward says "running on `<host>` since T", "exited 3", "cancelled", "walltime". It never says "lease", "dead-man", "heartbeat lost".
- **Discovery-first:** answers state what a steward reported and when. The agent decides what to do.
- **Consumer-agnostic:** nothing in the event schema or the answers names a consumer.
- **The scheduler bills:** the meter's sacct/qstat reading is the only source of charge, commitment and release.

## 2. The steward role (the node program)

**What each role runs.**

| | `swarm` (unchanged) | `steward` (new) |
|---|---|---|
| Started by | the swarm's job script, one per node | one line of `job.sh`, or a block's `worker_init` |
| Shell for an agent | yes (`run`, `poll`, `signal`, `reset`) | **no** (refused as `no action`) |
| Lease and dead-man switch | yes (`renew`, `Node.tick`) | **no** |
| Pushes | one `started` | `started`, `heartbeat` every 30 s, `exit`, `ending` (§3) |
| Actions | through the one `call` action (`serve`) | `status`, `checkpoint`, `end` through the **same** `call` action, so `AcademyExchange.call` reaches both roles unchanged |
| Ends | when the lead stops (the job ends) | when the payload's exit is reported, on SIGTERM, or when the job script exits (PDEATHSIG) |

**Its configuration.** Two parts, neither holding a secret:
- **The facility-wide file** the install module writes over the login shape: today's `counterpart.json`, with `exchange` (the URL) and `proxy` (the facility's `node_proxy`, for the steward's own traffic only, A8). Both roles share it, because a swarm's node program and a job's steward share one facility home. The role is therefore never in this file.
- **Per launch, as arguments** (ids and paths only):
  - `--role steward`;
  - `--mailbox <uuid>`: the record's mailbox (§4);
  - `--record <ref>`: a label for logs and events; the server maps by mailbox, never by this;
  - `--dir <dir>`: the job's directory, or `~/.hpc-bridge/counterpart/jobs/<native id>` for a block;
  - `--walltime-s <n>`;
  - `--payload`: there is a payload exit to watch (job.sh), absent for a block;
  - `--t0 <epoch>`: the job script's start, for the timings;
  - `--hb-s <s>`: default 30.

**Its job identity, read from the environment at start.**
- **Scheduler and job:** `SLURM_JOB_ID`, else `PBS_JOBID`. With neither, it exits at once: there is no job to witness.
- **Array task:** `SLURM_ARRAY_TASK_ID`, else `PBS_ARRAY_INDEX`. A Slurm task's own cancel id is `<SLURM_ARRAY_JOB_ID>_<task>`; a PBS subjob's is its `PBS_JOBID`. Arrays get no steward before step 6, but the identity code handles them now, as the spike's `identity` did.
- **The end time:** `SLURM_JOB_END_TIME` where Slurm sets it, else its own start plus `--walltime-s`. Its own start is the job script's first lines, so that end is a little later than `stime` plus the walltime: inside the 5 s tolerance that decides `walltime` (§3). No `qstat` from the node.
- **Host:** `socket.gethostname()`.

**Where `exit_code` comes from.** `jobs.job_script` already writes the payload's exit code to `exit_code[.<task>]` beside `job.sh`. With `--payload`, the steward watches that file every 0.5 s. Once it appears, the steward pushes `exit` with `rc` (null if the file cannot be read as a number) and shuts down. A block has no payload exit: it reports only `ending`.

**Actions** (JSON arguments only):
- **`status()`:** its identity, its clock, `uptime_s`, `remaining_s` (end time minus now), `rc`, the `ending` reason if any, and its `seq`.
- **`checkpoint(sig)`:**
  - `sig` must be one of USR1, USR2, TERM, INT, CONT, STOP; anything else is refused.
  - The signal goes to the payload, meaning the batch shell's other children (the spike's `siblings`), never the steward or its parent. `job.sh` runs the payload no differently.
  - A block refuses: it has no payload of its own.
- **`end()`:**
  - It answers first. 0.2 s later it runs `scancel <its cancel id>` or `qdel <its PBS_JOBID>`, and nothing else: never `-u`, never another id.
  - It notes that the cancel is its own, so the SIGTERM that follows reports reason `end`.
  - With no job id it refuses.

**Hardening.** Each item below is the spike's behaviour (`spikes/steward/steward.py`), made product code:
- **`PR_SET_PDEATHSIG`.** It sets the signal to SIGUSR2 first thing, and exits at once if its parent is already init. Without it, a steward stuck connecting outlived its job by 13 s (A2).
  - It must be a **direct child** of the batch shell: one simple command before `&`, no `&&` list, no subshell. `if …; then cmd & fi` is fine.
  - **Steward role only, never the shared core:** a swarm's ssh-launched counterparts (`swarm_sched.LAUNCHERS`) would die with their ssh.
- **The `steward.up` marker.** Once registered, it writes `<dir>/steward.up[.<task>]` with its agent id and time. `job.sh` waits for its exit report only if that file exists, and never more than 15 s, so an exchange that is down costs a job nothing (A2 `noexchange`: 3.0 s, not 18).
- **A credential others can read is refused.** It uses the shared core's `read_credential`: mode 0600 and owned by the user, else no credential. With an authenticated exchange, the registration then fails: silence, the job unharmed.
- **A rewritten credential is read again.** It checks the file's mtime every 2 s and updates the **same** headers dict that `HttpExchangeFactory` holds, so the transport's next session, opened after a 403, sends the new token (A7: no restart; the new token on every request 1.5–1.7 s after the revoke).
- **A SIGTERM before the agent is up is remembered** (the spike's `_EARLY`) and reported once the agent is up.
- **Academy's heartbeat and listener are kept alive.** A supervising `@loop` restarts the client's heartbeat task when it has died ([#343](https://github.com/globus-labs/hpc-bridge/issues/343), below). The listener is kept alive by the shared core's `guard_listen` ([#274](https://github.com/globus-labs/hpc-bridge/issues/274), academy#421). If its Runtime ends anyway (for example a 403 with no new credential), the steward exits: silence. Registering again is step 6's, with rotation.

**Academy 1.0.0's gaps and our workarounds.**

| Gap | Issue | Workaround (name it in the code, drop it with the fix) |
|---|---|---|
| The client's heartbeat task stops for good after one network error | [#343](https://github.com/globus-labs/hpc-bridge/issues/343) | Liveness is **our push heartbeat**: hpc-bridge never reads the exchange's own heartbeat or `INACTIVE`. The steward's supervising loop also restarts the task (`ExchangeClient._heartbeat_task` done ⇒ `_start_heartbeat()`), so the exchange's view stays honest for a human |
| `Handle.action` has no timeout | [#344](https://github.com/globus-labs/hpc-bridge/issues/344) | Every call is wrapped in `asyncio.wait_for(…, swarm_sched.CALL_TIMEOUT_S)`, as `AcademyExchange.call` already does. Many calls run concurrently (at most 50 at a time), never serially: a serial pull stalled 90 s on dead stewards (A6) |
| Registration needs a user mailbox | [#345](https://github.com/globus-labs/hpc-bridge/issues/345) | Open a user client with no listener, register, close it: what `counterpart.main` already does. Each steward leaves one extra closed mailbox on the exchange |
| The Python backend never expires a mailbox | [#346](https://github.com/globus-labs/hpc-bridge/issues/346) | hpc-bridge terminates every steward's mailbox, and the record's, once the scheduler says the record ended (§4 "Closing") |
| A client closing mid-request logs a `CancelledError` traceback at ERROR | [#347](https://github.com/globus-labs/hpc-bridge/issues/347) | The `academy.exchange.cloud.client` logger is set to CRITICAL in the steward (as the spike did) and around the server's client closes (`exchange._close_client`) |

## 3. Events

Every event is one JSON object, sent as the swarm's `started` already is: an `ActionRequest(action="event", pargs=(ev,))` posted to the record's mailbox with `agent_exchange_client.send` (`counterpart.main`'s pattern). It is not an acknowledged call to a live collector: there is no collector process.

| Field | In | What |
|---|---|---|
| `v` | all | 1 |
| `kind` | all | `started` · `heartbeat` · `exit` · `ending` |
| `agent` | all | the steward's Academy agent id |
| `seq` | all | per agent: 1 for `started`, then +1 for each event. Never reused |
| `t` | all | the steward's clock at sending; shown only, never used for liveness |
| `record` | all | the `--record` label |
| `scheduler`, `job`, `task`, `host` | all | §2 identity (`task` null outside arrays) |
| `end_time` | `started` | its job's end as it read it, or null |
| `timings` | `started` | `t0` (the job script's start), `t_proc` (the interpreter up), `t_imported`, `t_registered`, `t_running` |
| `rc` | `exit` | the payload's exit code, or null when unreadable |
| `reason`, `signal`, `t_signal` | `ending` | see below |

**Reasons for `ending`:**
- `end`: its own `end()` cancelled the job;
- `walltime`: a SIGTERM at or after `end_time − 5 s`;
- `signal`: any other SIGTERM, such as the user's or hpc-bridge's scancel, or a block's idle release by parsl. hpc-bridge knows when the cancel was its own;
- `script_exited`: PDEATHSIG, meaning the job script exited before the steward reported. It then exits within 20 s.

**Sending rules.**
- One event at a time, in order.
- A `started`, `exit` or `ending` whose POST failed is sent again within 10 s (an `ending` within 15 s, inside KillWait: A2 measured 5–7 ms). A failed heartbeat is not resent: the next one supersedes it.
- **Dropping duplicates:** the server keeps `last_seq` per agent and drops any event with `seq ≤ last_seq` (A6 lost acknowledgements for events that had arrived).

**Start-up timings to expect:**
- 0.23–0.27 s from the job script's start to `started` received, warm, and 0.88 s on a cold venv (A2);
- 17 s on Polaris, through the proxy on a first connection (A9);
- registration takes 4–12 ms.

So **no conclusion is ever drawn from a `started` that has not come yet.** Its absence is "no steward evidence", not lateness.

## 4. Mailboxes

**Decision: one mailbox per record.** That means per Jobs-mode `job` row, per block request (`block` row: endpoint plus request), and per `campaign`. The server makes it with `AcademyExchange.new_mailbox` (a registration with no runtime behind it, as swarms do) when the steward is placed. Its id goes into the job script or the block's `worker_init`. Every steward of that record (a block request's replacement blocks, a pool's several blocks) sends there. Swarms keep their own per-swarm mailbox.

Why not one per server identity, or one per envelope:
- **Reads after a restart.** All three survive a restart: the mailbox lives on the exchange, and any process of the user's identity reads it. Only a process sharing the ledger knows its id, so two machines never take each other's events.
- **Growth.**
  - Heartbeats wait in a mailbox until read: 2 a minute per steward while no server reads.
  - With a mailbox per record, the backlog is bounded by that record's walltime (a 24 h job: 2,880 messages). Closing the mailbox when the record ends **discards** it unread.
  - A shared mailbox (per server or per envelope) has no such bound: it can only be drained, message by message, whatever ended long ago. An envelope also covers neither REPL blocks nor jobs outside it.
- **Reading cost.** A mailbox per record means one short listen per open record. Those run concurrently (at most 50) with a time budget. Today's counts are a handful of records; A5's 5,000-steward pull took 2.5 s.
- **Closing.** A record's mailbox has a natural end, its record's. A shared one never closes.
- **Isolation.** The mailbox id in a block's `worker_init` makes that config the record's own. On SSH that is already true (`hpcb_block`). On a facility endpoint it is what keeps one session's `end()` off another session's block ([#178](https://github.com/globus-labs/hpc-bridge/issues/178)'s sibling problem; §13 Q5).
- **Facility endpoints (step 5, the addendum §14):** a session block's record there is its config's hash, and its key is one per session and terms, so the record — and its one mailbox — is reopened by each successive block of that session on those terms. The evidence takes the newest steward heard to start as the current one; a mailbox closes only once no open block record uses it.

**Reading.**
- `exchange.read_events(mailbox, keep, *, budget_s)` generalises `read_started`: a listen on a transport of its own (as `read_started` does) hands **every** kind to `keep` the moment it is read.
- A read takes the message off the exchange, so `keep` writes it to the ledger before the next one, as `swarm_nodes._hear_started` does.
- It stops when the mailbox is empty (a 1 s idle listen) or the budget is spent. What is left waits for the next read.
- `read_started` stays, for swarms, as the `started`-only filter.

Who reads, and when (no new loop in steps 3–4):

| Who reads | Which records | Budget |
|---|---|---|
| `status(job-…)` | that job | 3 s |
| `status()` (the list) | none: it reads only the ledger | — |
| `poll_task` | the session block's record, while it is provisioning and no `started` has been read | 1 s |
| `stop_endpoint`, `teardown_endpoint` | the records they stop | 5 s in all |
| the campaign loop (`pool._loop` via `pool.tick`), for SSH campaigns from step 4 | that campaign | 1 s per tick |

The server's own exchange client is `exchange_of(app)`. With the flag on, it adopts the login's exchange token (§8) whenever no token is adopted or the adopted one expires within an hour. A swarm's token and the login's are the same identity and scope, so swarms are not affected.

**Closing.**
- **When:** once the scheduler says the record ended:
  - a job row in `JOB_ENDED` (by the meter's reading);
  - a block row with `ended_at` set (by `Ledger.end_blocks`'s callers);
  - a campaign `closed`.
- **Who:** any server process that sees it, through one idempotent sweep, `stewards.close_ended(app)`. It runs from `status`, the stop, teardown and `connect_facility`, so a restart closes what a gone server left, as `swarm_sched.end_mailboxes` does.
- **How:** one last read (3 s), then terminate every steward agent of the record (a gone one is a no-op) and the record's mailbox, then set `steward_box.closed_at`.
- **With stewards off it still runs** (the review of #390): a server started with `HPC_BRIDGE_STEWARDS=0` still closes the mailboxes an earlier, stewards-on session left once their records ended — and reaches no steward otherwise: `look` (status(job-…)) neither reads a mailbox nor asks `status()`, and a pool's `StewardChannel` is never handed out (`channel_for`; its listing refuses too). `docs/user/stewards.md` says so.
- **Why it is needed:** a cleanly ending steward closes its own mailbox (Academy's `terminate_on_success`); a killed node's stays `INACTIVE` forever (A2, [#346](https://github.com/globus-labs/hpc-bridge/issues/346)).

## 5. The ledger

Two new tables in `ledger._SCHEMA` (`create table if not exists`, so an existing ledger gains them on open). **No migration is needed**: the user does not need backward compatibility. The builder notes the two tables in the CHANGELOG. No existing table changes (R3).

```sql
create table if not exists steward_box (     -- one per record a steward was considered for (flag on only)
  kind text not null,          -- 'job' | 'block' | 'campaign'
  ref text not null,           -- job.id | '<block.endpoint_id>/<block.request>' | campaign.id
  mailbox text,                -- the record's mailbox; null: no steward
  why_none text,               -- null when mailbox is set; else unreachable | array | small | consent |
                               --   token_short | installing | install_failed | mailbox | not_rendered
  exchange text,               -- the URL the mailbox lives on
  created_at real not null,
  read_at real,                -- our last read of it that succeeded (our clock)
  read_error text,             -- why the last read failed; cleared by a success
  closed_at real,              -- it and its stewards' mailboxes terminated
  primary key (kind, ref)
);
create table if not exists steward (           -- one per steward heard (its `started`)
  agent text primary key,      -- its Academy agent id
  kind text not null,
  ref text not null,           -- its record (steward_box)
  native text,                 -- the scheduler job; an array task as <id>_<task>
  host text,
  end_time real,               -- as it read it
  started_at real,             -- when its `started` was read (our clock)
  last_seq integer not null default 0,
  last_heard real,             -- our clock, at the read that took its newest event
  state text not null,         -- 'up' | 'exited' | 'ending'
  rc integer,                  -- from `exit`
  reason text,                 -- from `ending`
  ended_at real                -- when its `exit` or `ending` was read
);
create index if not exists steward_by_ref on steward (kind, ref);
```

**Rules.**
- With the flag off, no row is written. With it on, every placement writes its row: a mailbox, or why there is none.
- Heartbeats only move `last_heard` and `last_seq`. There is no row per heartbeat and no growth with time.
- Methods on `Ledger`, each its own transaction:
  - `add_steward_box`;
  - `steward_box(kind, ref)`;
  - `hear(kind, ref, event, at)`: the dedup by `seq ≤ last_seq` and the state move, in one statement;
  - `stewards_of(kind, ref)`;
  - `boxes_to_close(now)`: open boxes whose record has ended (a join on the three record tables);
  - `close_box`;
  - `read_result(kind, ref, ok, error)`.

## 6. Liveness, and where steward evidence enters

One reader, `stewards.evidence(led, kind, ref, now)`, gives each steward of a record one of these values:

| Evidence | When | What it allows |
|---|---|---|
| `running` | a `started` read, no `exit`/`ending`, and heard within `SILENT_S` (90 s = 3 × 30 s) before our last successful read | "running on `<host>` since T", first-hand |
| `exited` / `ending` | that event read | "its payload exited `<rc>` at T" / "ending at T (walltime / cancelled / a signal)", first-hand |
| `silent` | up, but nothing for `SILENT_S` before a read of ours that **succeeded** | **only** a look at the scheduler. The fact may be stated ("its steward was last heard at T; the scheduler lists it RUNNING"), never a conclusion |
| `unread` | our last read failed, or is older than `SILENT_S` | nothing: the scheduler only |
| `none` | no row, no mailbox, or no `started` read | nothing: the scheduler only |

Silence counts only after a read of ours that succeeded. A sleeping laptop or an exchange outage is our silence, not the steward's. A dead node's job stayed `RUNNING` for 7 minutes in the scheduler (A2), and a revoked credential left a live job with a silent steward (A7). `INACTIVE` and `discover()` are never read for liveness ([#343](https://github.com/globus-labs/hpc-bridge/issues/343), A2).

**Per answer:**

| Answer | May (first-hand) | May not |
|---|---|---|
| `status(job-…)` | after its usual `jobs.tick`, add the evidence in words: running on H since T / exited rc at T, "the scheduler's accounting follows" / ending (reason) at T | change `job.state`, charged, committed or the envelope's hold; call a job lost or ended on silence |
| `poll_task`, compute block provisioning | add "the block's job J is running on H since T; its worker is starting" | call the block warm (warm = a worker answered); skip or end the canary; change the provisioning clock; skip the scheduler probe (`scheduler_ops._augment_provisioning_notice` runs as today) |
| `stop_endpoint` (SSH) | send `end()` to the session block's live stewards before the login-shape release (§9); quote `ending` events in the answer | answer `down` without the release's listing; skip the release; touch a campaign's or a handoff's blocks |
| `teardown_endpoint` (SSH) | as the stop | as the stop |
| `run_batch` / campaign admission | nothing in steps 3–4. Later, at most hold back sends to a block whose steward reported `ending` | admit more; settle a row; extend a block's life |
| a restarted server's earlier blocks ([[earlier]]) | name an earlier block as running first-hand | skip its scheduler read (`earlier.verify`) |

## 7. Where a steward starts, per mode (the code today)

**Placement.** `stewards.place(app, kind, ref, *, walltime_s, footprint_ok) -> Placement(mailbox | None, why_none)` asks, in order, stopping at the first "none":
1. Is the flag on? If not: no row, no steward.
2. `node_exchange`, from the registry (§10): `none` gives `unreachable`. Unknown means try.
3. The mode's rule: an array gives `array`; a job too small gives `small` (step 3's footprint rule below).
4. The token (§8): `consent` when there is no exchange token; `token_short` when its life left is less than `walltime_s` plus 1 h.
5. **The install:**
   - The install module's command (`install_cmd`) runs over the login shape in a **login session of its own** (`_hpc-bridge-steward`, as the swarm's `_submit_session`), so Jobs mode's internal session is never held and `jobs._login_free` never reads busy. Its marker is `.ready`.
   - Still running after the sync-wait: `installing`. The next placement reads that same task, as `lay_down` reads `_install_task`.
   - `HPCB_CP_FAILED`: `install_failed`.
6. **The token file:** written through a function task, `counterpart.write_secret`, as `node_install.write_credential` does. It is skipped when this process's last write already covers `walltime_s` plus 1 h.
7. **The mailbox:** `new_mailbox`, bounded at `CALL_TIMEOUT_S`. Failure gives `mailbox`.

The whole placement is bounded at 30 s. Never call the exchange or the login shape under `app.lock`.

**Step 3's footprint rule.** A steward costs 77–80 MB per process (A5). A job gets one when it holds whole nodes, or when its memory per node is at least `STEWARD_MIN_MEM_GB = 4.0`. That memory is `spec.memory_gb` when stated, else the partition's per-core share times `cores` (`resources._slice_memory`). Unknown counts as small. At 4 GB, 80 MB is 2 %. Smaller jobs wait for step 6's shared process (§13 Q2).

> [!note] Step 6 made it a per-node rule (§15)
> A job's steward is now an agent of its node's ONE shared steward process: ~80 MB once per node, plus ~0.09 MB for each agent it serves (A5). The rule now says which job may CARRY that process (it is charged to the job whose allocation it runs in): one holding whole nodes or at least 1 GB a node (`STEWARD_MIN_MEM_GB`, the user's call of 2026-12-14, §13 Q14 — ~8 % of the smallest such job, ~4 % of a 2 GB one-core slice, 2 % of 4 GB). A job under the rule still gets its steward (`Placement.may_host` False), served by a process another job of the user's carries on that node. A BLOCK keeps its own steward process (its worker_init) and its own floor, so a block under it still gets none (`small`).
>
> **Amended 2026-12-16 (§16):** the floors are in the scheduler's MB and read the exact memory a job holds: a job may carry the process at `STEWARD_MIN_MEM_MB` = 1000 (the user's 1 GB; Delta's 1000 MB a core had read 0.9 GB, under it); a block's own process needs a job's floor beside the block's worker pool, `BLOCK_MIN_MEM_MB` = 1456 (it was 4 GB, which no one-core block reached).

**Per mode:**

| Mode | Where, in the code today | Steward | When |
|---|---|---|---|
| `submit_job` on an SSH route | `jobs._write_and_submit` calls `stewards.place(app, "job", job_id, …)` **before** `jobs.job_script` builds the text, because the line is part of the frozen, hashed script. `job_script` takes the placement and adds the lines below | one per job: an agent of its node's shared process (step 6) | **step 3, tonight**; shared in step 6 |
| An array job | the same | one per task, each an agent of its node's shared process | **step 6, built** (§15) |
| The session's compute block on SSH (REPL; `run_batch` rows ride it) | `warmth._fresh_block`, where a new `hpcb_block` is drawn, sets the steward key from a placement prepared **before** the locked step. A prepared placement left unused has its mailbox terminated | one per block job of the request | **step 4, tonight** |
| An SSH campaign pool | `pool`'s open: the campaign's config (`campaign.uec`, kept whole in the ledger) carries the steward key | one per pool block; a witness, with `LoginShapeChannel` still the stop | **step 4** (split it out as 4b if step 4 runs long) |
| A facility endpoint's blocks and pools | `MEPFacility.dispatch_uec` (`stewards.into_facility_wire`), only where its template renders the steward's `worker_init` as an ADDED line and a strict schema lists it (`stewards.facility_renders`; else `not_rendered`). The session block's key: `warmth._fresh_block` → `stewards.use_facility_block`, one per session and terms (§14) | one per block job: the session's, and each pool block's | **step 5, built** |
| Swarms | `swarm_sched.job_script` | none: their counterpart is the `swarm` role | unchanged |

**The `job.sh` lines (step 3).**
- First line after the directives, only when a steward is placed: `__hpcb_t0=$(date +%s.%N)`.
- After `__hpcb_dir` and `__hpcb_task` are set, and before the scrub, the cwd and the session env:

```bash
# the job's steward: a direct child of this script, never a Compute task; it dies with the script
__hpcb_sw=; __hpcb_nh="$HOME/.hpc-bridge/counterpart"; if [ -x "$__hpcb_nh/venv/bin/python" ] && [ -f "$__hpcb_nh/counterpart.json" ]; then "$__hpcb_nh/venv/bin/python" "$__hpcb_nh/counterpart.py" --role steward --mailbox <uuid> --record <job id> --payload --walltime-s <n> --t0 "$__hpcb_t0" --dir "$__hpcb_dir" </dev/null >>"$__hpcb_dir/steward${__hpcb_task:+.$__hpcb_task}.log" 2>&1 & __hpcb_sw=$!; fi
```

- After `echo "$__hpcb_rc" > …/exit_code…`, and before `exit "$__hpcb_rc"`:

```bash
# a steward that registered reports the exit code, then ends: wait for it, never more than 15 s
if [ -n "$__hpcb_sw" ] && [ -e "$__hpcb_dir/steward.up${__hpcb_task:+.$__hpcb_task}" ]; then for __hpcb_i in $(seq 150); do kill -0 "$__hpcb_sw" 2>/dev/null || break; sleep 0.1; done; fi
```

The paths and the program's name are today's (`node_install.COUNTERPART_DIR`); use wherever step 2 puts them. The line names a path and ids, never a value (A7).

**The `worker_init` snippet (step 4).**
- **Where:** carried in the runtime config under one key (`stewards.KEY`) and turned into wire text only in `SlurmFacility.dispatch_uec` ([[facility-remote]]; Slurm and PBS), **after** its substitution of `endpoint_worker_init`: `worker_init = snippet + "; " + own` (own may be empty). The key is popped there, as `resources.WORKERS` is mapped there.
- **The text:**

```text
__hpcb_nh=$HOME/.hpc-bridge/counterpart; __hpcb_sd=$__hpcb_nh/jobs/$SLURM_JOB_ID$PBS_JOBID; mkdir -p $__hpcb_sd; $__hpcb_nh/venv/bin/python $__hpcb_nh/counterpart.py --role steward --mailbox <uuid> --record <ref> --walltime-s <n> --dir $__hpcb_sd </dev/null >>$__hpcb_sd/steward.log 2>&1 & :
```

- **Its checks:**
  - It must pass A9's `snippet_problems` (`spikes/steward/tier2/a9.py`): unchanged under JSON escaping; no quotes, braces, `#`, `: ` or backslash; no leading YAML indicator; and it ends with `& :`, so the `; ` after it parses (A4).
  - The steward is a direct child of the batch shell, so PDEATHSIG holds.
  - The proxy reaches the steward only (through `counterpart.json`), never the workers (A8).
  - It takes no worker and starts no block, and the block idle-releases on time (A3).
- **The ref:** `blk-<hpcb_block>` or the campaign's id.
- **Its directory** under `jobs/` holds one block's log and marker. The install prunes entries older than 7 days.

> [!warning] A block's config must stay byte for byte the same for the record's life
> The snippet carries the record's mailbox id, and the web service keys user endpoints on the config. A config sent without it, or with another id, goes to a **new user endpoint and a new block**: two blocks billing.
> - `earlier.adopt`, which restores `hpcb_block` from the ledger for a restarted server, must restore the steward key from `steward_box` too, **whatever this process's flag** (R3).
> - `earlier._same_config` must compare configs with it.
> - A test pins the wire hash (`earlier.wire_hash`) across a restart, with the flag on in the first server and off in the second. (Not where a block asks its partition's block memory: §16's known limit.)

## 8. The token (a decision for the user)

**What exists.**
- **Swarms:** `confirm.sign_in` asks for `confirm.SCOPES` plus `exchange.exchange_scope()`. The token, 48 h with no refresh token, is kept in `swarm_confirm.exchange_token`. `swarm_sched._token_for` refuses a swarm that would outlive it, and `_write_token` writes it into the 0600 file.
- **REPL blocks** are confirmed by the agent's `confirm_spend=True`, with no sign-in step of the user's. So stewards need another source.

**Default for tonight (A): the exchange's scope joins hpc-bridge's own Globus login when the flag is on.**
- **The scope:** `login.required_scopes()` adds `exchange_scope()` (resource server and scope) when `config.stewards()` is on and an exchange scope applies. An exchange of the user's own with no auth needs none.
- **It covers both logins:** browser (`_default_app_factory`'s `UserApp`) and paste (`login_flow_manager`). The exchange's refresh token lands in the Compute SDK's own `storage.db`.
- **A steward's token** is a freshly refreshed access token for that resource server: the app's authorizer, refreshed as `LoginFlow.check_stored_login(force_refresh=True)` does. It is good for 48 h from the placement.
- **It never leaves the laptop except as that one access token in the 0600 file.** `credentials.build_minimal_storage_db` copies only the Compute and Auth records to the login node, so the exchange's refresh token stays local.
- **An existing user's consent:** their stored login lacks the new scope, so `LoginFlow.login_required()` turns true. Their next call that checks the login answers `needs_login` once: one browser round trip, on a consent page that names the Academy exchange. With the flag off, nothing changes. **Its own reason (the review of #390):** when the stored login holds every scope but the exchange's (`login.only_exchange_missing`: two local reads of the SDK's store, the endpoint's floor and the full set), the needs-login answer of connect, authenticate and the startup gate says so in one line (`config.EXCHANGE_CONSENT_WHY`): the Academy exchange that job stewards report through, that Globus consent is all-or-nothing — declining that page stores no login, so every call keeps asking — and the way to use hpc-bridge without stewards (`HPC_BRIDGE_STEWARDS=0`, a restart). The consent stays required (decision A); making it optional is a later choice of the user's. **The default flipped on 2026-12-16** (the user's decision, with node telemetry): every existing user consents once, at the first login check after the upgrade — one extra consent page, for the Academy exchange; a new user sees it in the first login. The CHANGELOG's release note and `docs/user/stewards.md` (linked from the README, `docs/user/login.md` and `docs/user/trust.md`) say so, with what runs on the node (one steward process, ~80 MB), every field a steward sends (its events; with telemetry, `counterpart.NodeSampler`'s numbers as `telemetry.clean_sample` keeps them — said plainly as a per-minute utilisation record per job, linked on the exchange to the user's Globus identity, with the node-wide use figures (`counterpart.NODE_WIDE`) only as the fallback where the job's own cgroup cannot be read: the default-on review of #378), what is never sent (no file contents, no command output, no credentials), that a facility whose nodes cannot reach the exchange simply gets no steward, and the two opt-outs (`HPC_BRIDGE_STEWARDS=0`: both off, and no exchange scope in the login; `HPC_BRIDGE_TELEMETRY=0`: telemetry alone), set in every hpc-bridge server's environment and each restarted, for work started after that (running stewards stop sampling within a minute of the next install on their facility — an SSH route's next placement, a facility endpoint's next session block that carries a steward, never a pool's — else when their jobs end: `counterpart.TelemetrySwitch`, `config.TELEMETRY_OFF_WORDS`).
- **Tonight's live test needs the user's sign-in once** (with the flag on). Without it, the live run proves only the fallback path (`consent`).

**The 48 h limit.**
- At placement, a job whose `walltime_s` plus 1 h exceeds the token's life left gets **no steward** (`token_short`). That is the fallback path, not an error. Rotation (step 6) lifts it.
- **Step 6 (built, §15):** where hpc-bridge rotates the credential (SSH routes; a facility endpoint's session block), a placement's token must last only until the next rotation can replace it — its walltime, at most the rotation's 28 h, plus an hour — so `token_short` now applies only to a facility POOL (no task of its own) and to a token handed in that cannot reach the next rotation.
- **The credential file is one per facility home.** A later placement rewrites it, and running stewards read it again (§2), so later submits refresh earlier jobs' credential for free.
- A job queued past every token's life starts a steward that fails at once: silence, the job unharmed (A7).
- **On facility endpoints** (no free login shape), the token goes in the payload of a confirmed task, into the same 0600 file (A9's `put_token`, proven on Polaris). The steward then waits for a valid credential before it registers (step 5, built: §14 — "valid" is present, private, and not past the expiry written beside it in `credential.exp`).

**The alternative (B):** keep the login gate at its minimum and request the exchange's scope only on the login itself. The check instance would hold the minimum and the login instance both. An existing login without the scope then means no steward (`consent`), and a way to ask for the added consent is needed. It never blocks a user, but costs a second scope set and a new prompt path. **Recommendation: A** (§13 Q1).

## 9. Stopping

**`pool.StewardChannel`** sits behind `pool.StopChannel`, beside `LoginShapeChannel`:
- **`end(app, camp)`:**
  - **Drain first**: nothing of the campaign holds a slot (`Ledger.campaign_holding`), and the last send and the abort are at least `pool.SEND_GRACE_S` old. Otherwise it answers "not drained" and sends nothing, because a queued or in-flight task makes a replacement block within 22–67 s (A4, A9).
  - Then `end()` goes to every steward of the campaign's mailbox whose evidence is `running`: concurrently, each call bounded.
  - It returns `Ended(said)`.
- **`listing(app, camp)`:**
  - It reads the mailbox. `jobs` are the block jobs not yet ended first-hand: stewards `running` or `silent`, plus `campaign.blocks_seen` jobs with no steward.
  - `ok` is our read's success. `procs` is 0; `exited` is None, because there is no manager log.
  - Because `exited` is None, `pool._abort_step` can **never** settle `down` on this listing alone: by construction, silence or the stewards alone never close a campaign.
- **Step 4 builds it and proves it on SSH**, where the login shape can check it: a fake-cluster test aborts an SSH campaign through `StewardChannel.end`, then `LoginShapeChannel.listing` must list none of its jobs. In the product, `pool.channel_for` still returns `LoginShapeChannel` on SSH, because killing the pool's user endpoint first is strictly better there and `end()` cannot do it. Step 5 wires `StewardChannel` for facility-endpoint campaigns, where `channel_for` returns None today (drain-only).

**`stop_endpoint` and teardown on SSH blocks (step 4, tonight).**
- **Where:** `server._release_blocks` and `_teardown_endpoint_blocks`, after admission is paused, the config retired and `_busy_block_refusal` passed, right **before** `scheduler_ops._release_blocks_over_login`.
- **What:** `end()` goes to each `running` steward of the session's own block records on this endpoint. Never a campaign's or a handoff's: their own stop questions cover them (`RELEASE_KEEP`). The calls run concurrently, 10 s in all, inside `config.STOP_CALL_BUDGET_S`.
- **Then the release runs as today.** Its listing (`released …`) and `_release_until_settled` stay the evidence for `down`. A refused or timed-out `end()` changes nothing in the answer, and neither does an `ending` heard. The answer may quote the `ending` events.
- **What it buys:** the cancel happens about 0.3 s after the call (A2), and every SSH stop proves `end()` against the scheduler before step 5 relies on it.

**Facility endpoints (step 5, built: §14).**
- `server._stop_mep` drains as today (draining-only, [#24](https://github.com/globus-labs/hpc-bridge/issues/24), [#178](https://github.com/globus-labs/hpc-bridge/issues/178)). Once nothing of ours can be queued there (`server._facility_drained`), it sends `end()` to the block's current steward, off the lock.
- On Slurm a plain scancel (what `end()` sends) kills at once, so the steward reports no `ending`: the `end()` answer (`cancelling <job>`) is the first-hand word — that it accepted `end()` and is cancelling, given BEFORE its cancel runs. The answer says exactly that, quoting it; the scheduler's accounting is the confirmation, and the user's own command stays as the fallback if the job is still listed; every other block left keeps "cancel it yourself". It never answers `down` (§13 Q4: kept no).
- A campaign there with a steward gets `StewardChannel`, so an abort is no longer refused by name.

## 10. Registry fields

- **`Compute.node_exchange: Literal["direct", "proxy", "none"] | None`** (in `catalog/entry.py`, on the entry's and a `PersonalRoute`'s `compute`):
  - `proxy` uses the existing `Compute.node_proxy` (validated by `validate_node_proxy`; the install already passes it to `counterpart.json`).
  - `none`: never placed (`unreachable`).
  - **Unset means unknown, and unknown means try:** through `node_proxy` if set, else direct. A steward that cannot connect costs the payload nothing (A2 `noexchange`) and the node about 80 MB for at most the 30 s connect timeout.
  - Known today: Anvil `direct` (both routes, 2026-12-13). Polaris and Crux `proxy`, with Aurora's `node_proxy`, on the entry's compute for both routes (A8; the user's calls, 2026-12-16 — before them they named no proxy and their stewards tried directly, never heard). Aurora names the proxy with `node_exchange` unset (tried through it).
  - A compute node's reach is the FACILITY's: both routes write one facility home's `counterpart.json`, so `CatalogEntry.route("personal")` takes the entry's `node_proxy` / `node_exchange` and the curator refuses a personal value that differs (§16, item 5).
  - The live runner (`live/`) can record what it saw, for curation.
- **No field for "the template renders `worker_init`".** It is read from the facility's published template at attach (`MEPFacility.renders`, `template_render.renders`), as campaign pools already are, so a registry field could only drift. For example, the fake `mep` profile's strict manager, Anvil's shape, takes no `worker_init`: no steward on that route. Polaris renders it (A9).

## 11. Tests, per tier

- **Unit (hermetic, `python -m pytest -q`), both settings (R4).**
  - The steward role's pure core, driven as `counterpart.Node` is, with a fake clock and environment:
    - identity (Slurm, PBS, array), end time, `seq`, the four reasons;
    - the `exit_code` watch;
    - `checkpoint`'s signal set and targets;
    - `end()`'s command (a stub `scancel`/`qdel` on PATH), sent after its answer and only its own id;
    - no dead-man switch (an hour without calls: still up); every swarm action refused.
  - The server side against `tests/swarm_world.py`'s `FakeExchange`, extended with mailboxes holding all kinds:
    - placement and each `why_none`;
    - `read_events` with the dedup;
    - each evidence value and the words for it;
    - `close_ended` (idempotent; after a restart);
    - R3's property: the same meter readings give the same job, block and envelope rows with and without steward events.
  - Text:
    - flag-off `job.sh` and wire configs byte-identical to today's;
    - flag-on `job.sh` passes `bash -n` and holds no token;
    - the snippet passes `snippet_problems` and renders through the real `_SLURM_TEMPLATE` and `_PBS_TEMPLATE`.
  - `job.sh` under bash with the fake scheduler (`tests/fake_sched.py`): the 15 s wait only after `steward.up`, and the payload runs when the steward fails.
  - The R5 grep.
- **Local exchange (Academy's own server on 127.0.0.1; the `tests/test_exchange_cut.py` pattern).**
  - The shipped `counterpart.py --role steward` `main()`, run as a node runs it: registers, and sends `started`, heartbeats and `exit` into a mailbox `new_mailbox` made; another client reads each once.
  - A 0644 credential is refused. A rewritten credential is used after a 403, with a tap as in `spikes/steward/exchange_tap.py`.
  - The heartbeat task is restarted after a cut ([#343](https://github.com/globus-labs/hpc-bridge/issues/343)). The listener survives a cut and a stall (`guard_listen`).
  - `end()` runs the stub with its own id. PDEATHSIG is tested on Linux CI only.
- **Fake cluster** (`agentic/fakecluster`):
  - **New layered profiles:** `stewards` (base `default`, `exchange = "academy"`, as `aurora` declares it, so `run_smoke.sh` starts Academy's exchange per cell) and `stewards_pbs` (base `pbs`).
  - **Spike results that become scripted scenarios:**
    - A2 `normal` → `steward_job_exit` (rc 3; sacct FAILED 3:0 agrees);
    - `scancel` → `steward_job_cancel` (through `cancel(job, "abort")`);
    - `walltime` → `steward_job_walltime` (TIMEOUT);
    - `noexchange` → `steward_no_exchange` (the exchange container stopped: the job runs and its answers read as with the flag off);
    - `kill` → `steward_node_lost` (`docker kill` of the node: silence, the scheduler still RUNNING, never ended or `down`);
    - A3 → `steward_block_idles_out` (step 4);
    - SSH `StewardChannel` → `steward_channel_ssh_abort` (step 4);
    - A4 → `steward_end_drains_first` on `pbs_mep` plus an exchange (step 5).
  - Every existing cell of `default`, `pbs`, `site` and `mep` also passes with `HPC_BRIDGE_STEWARDS=1` (for example `job_promote_track_cancel`, `stop_asks_every_kind`, `idle_release_kill`, `campaign_abort_with_backlog`, `queued_check_relaunch`).
  - A5 (scale) stays a one-off benchmark, not a scenario. A6 and A7 belong to the local-exchange tier.
- **Agentic harness** (`agentic/harness`, hermetic; part of every gate):
  - The whole suite under both settings; it pins product wording.
  - A new invariant: no answer calls a job ended, lost or `down` on silence, and every first-hand "ended" quotes an event that was read.
  - No live agent runs unprompted.
- **Live.**
  - **Anvil tonight** (small CPU tests approved):
    1. The flag on, and the user's one sign-in for the exchange's scope (§8).
    2. Step 3: `submit_job` with 2 cores (4 GB, which passes the footprint rule) for 5 minutes on a per-core partition, payload `sleep 30; exit 3`. Expect `started` within about 30 s of RUNNING, `exit` rc 3, `status` first-hand, sacct FAILED 3:0, and the mailbox closed after.
    3. A second job cancelled with `cancel(job, "abort")`: `ending` reason `signal`, sacct CANCELLED.
    4. Step 4: the smallest session block, then `stop_endpoint`. Expect `end()` followed by the release's `released none` or the remainder, and `down` from the listing.
    5. If Anvil's compute nodes cannot reach the exchange, the same runs prove the fallback (no steward heard; answers as with the flag off), and Anvil's entry is proposed `node_exchange: none` (a registry change, for the user).
  - **Polaris** for step 5 (A9 in product form).

## 12. The PR plan

| Step | What | Files | Acceptance |
|---|---|---|---|
| **2** | The refactor (in flight): shared core, swarm role, role per launch, install module | `counterpart.py`, `swarm_sched.py`, the new install module, tests | no behaviour change: the swarm suite, `test_exchange_cut.py` and the swarm cells pass unchanged |
| **3** | A steward in `submit_job` jobs on SSH routes | `config.py` (`stewards()`, `STEWARDS_DEFAULT`), `server.py` (`STEWARDS`), `context.py` (`AppCtx.stewards`), `counterpart.py` (the steward role), **new `stewards.py`** (placement, token, mailbox, reads, evidence, words, `close_ended`), `exchange.py` (`read_events`; `exchange_of` adopting the login token), `login.py` (`required_scopes` with the flag), `ledger.py` (two tables, methods), `jobs.py` (`_write_and_submit`, `job_script`, `status`), the install module (steward use), `catalog/entry.py` (`node_exchange`), the vault (`Modules/stewards`, [[counterpart]], [[jobs]], [[ledger]], [[exchange]], [[Configuration]]), CHANGELOG | §11 unit and local-exchange items for jobs; the fake-cluster `steward_job_*` and `steward_no_exchange`/`steward_node_lost` on `stewards` and `stewards_pbs`; the harness suite under both settings; Anvil live steps 1–3 |
| **4** | SSH blocks, plus `StewardChannel` | `warmth.py` (`_fresh_block`, a placement prepared before the lock), `facility/remote.py` (`SlurmFacility.dispatch_uec`: key → snippet), `earlier.py` (`adopt`, `_same_config`), `server.py` (`_release_blocks`, `_teardown_endpoint_blocks`, `poll_task` words), `pool.py` (`StewardChannel`; the campaign's key at open; reads in `pool.tick`) | the snippet's text and template tests; the wire hash stable across a restart (flag on, then off); `steward_block_idles_out` (A3); stop and teardown answers identical to flag-off for the same listing; `steward_channel_ssh_abort`; Anvil live step 4 |
| **5** | Facility endpoints (**built**, the addendum §14) | `facility/mep.py` (`dispatch_uec`, where `worker_init` renders), `stewards.py` (the key per session and terms; install and token by a confirmed task; the steward waits for its credential), `pool.py` (`channel_for` → `StewardChannel` for facility campaigns), `server.py` (`_stop_mep`: drain, then `end()`), `counterpart.py` (`--cred-wait-s`, `credential.exp`, `lay_down`) | unit: `tests/test_stewards_mep.py` (both flag settings); the strict `mep` manager gets no steward (`not_rendered`); `steward_end_drains_first` (A4) on `pbs_mep`; Anvil live (`agentic/steward_live_check.py --route facility`) |
| **6** | Rotation, one-core slices and arrays (**built**, §15) | `stewards.py` (rewrite the credential within every 24 h while a steward-bearing record is open: free over the login shape on SSH; on facility endpoints by a confirmed task riding behind the block's own answer — the untested `rotate(token)` action not built); `counterpart.py` (one shared steward process per node serving many agents, as A5's `--count`: 128 in about 90 MB; register again after a 403 once a new credential is in place); `jobs.py` (job.sh's keeper and attach); `ledger.py` (`open_steward_records`) | unit: `tests/test_stewards_step6.py` (both flag settings); local exchange: a 403 then the same agent, one node process serving three jobs with per-task `end()` and a handover (`tests/test_steward_exchange.py`); fake cells `steward_rotation`, `steward_shared_node` |
| **7** | The dashboard (a telemetry role reading the same mailboxes) — **a prototype, built 2026-12-15** ([[Node telemetry]]): the steward's telemetry role samples /proc, its job's cgroup and nvidia-smi into the record's mailbox (counterpart.json's `telemetry_s`, behind `HPC_BRIDGE_TELEMETRY`); hpc-bridge keeps the samples and reads live mailboxes once a minute; `hpc-bridge dashboard` | `counterpart.py` (`NodeSampler`, `JobSteward.take_samples`), new `telemetry.py`, new `dashboard.py`, `ledger.py` (`node_sample`), `node_install.py` (`telemetry_s`), `config.py` (`telemetry()`), `stewards.py` (samples kept by every read), `scripts/dashboard_demo.py` | unit: `tests/test_telemetry_node.py` (also in the fake node image, Linux), `tests/test_telemetry.py`, `tests/test_dashboard.py` (both settings); local exchange: samples between the events, none after the exit; a draft PR — the hosted dashboard later |

## 13. Open questions for the user

1. **The token's source (decision needed).** A: the exchange's scope joins hpc-bridge's login when the flag is on, so existing users consent once. B: requested at login but not required, so no steward until the user adds it. **Recommend A**: one conditional, no new prompt path. Tonight's live Anvil test needs your one sign-in either way.
2. **The footprint threshold.** No steward for jobs under 4 GB per node until step 6. **Recommend 4 GB** (80 MB is 2 % of it).
3. **`node_exchange` unknown.** **Recommend try** (the payload pays nothing), with the live runner recording what it saw.
4. **May a facility-endpoint stop or campaign close on stewards' first-hand `ending` alone?** A block whose steward never reported cannot be ruled out. **Recommend no:** name each block as ended first-hand; `down` and closing keep today's evidence (or the deadline). Revisit after step 5's live run.
5. **Facility endpoints' session block.** The snippet's mailbox id makes each confirmation its own user endpoint, so two sessions with the same config no longer share one block: more blocks, but `end()` can never hit a sibling's block ([#178](https://github.com/globus-labs/hpc-bridge/issues/178)). **Recommend stewards in facility campaign pools first** (they are already their own user endpoint, `hpcb_pool`) and the session block after you decide. **Answered 2026-12-14: both** — pools, and the session block keyed PER SESSION AND TERMS (not per confirmation: a session's successive blocks on the same terms keep one user endpoint). Built in step 5; §14.
6. **`end()` before the release on SSH stops.** It is an extra exchange call; the outcome is unchanged and it proves `end()` before step 5. **Recommend yes**; the alternative is witness-only on SSH.
7. **When to flip the default.** **Recommend:** after step 5 is live on two facilities and one clean sweep with the flag on, with the re-consent said in the release notes. **DECIDED by the user, 2026-12-16: now, stewards and node telemetry both**, so the dashboard has data while agents use hpc-bridge. The re-consent and every field sent are said in the CHANGELOG and `docs/user/stewards.md`; the live runner and the one-off live checks pin `HPC_BRIDGE_STEWARDS=0`, and the fake-cluster cells set it explicitly (`run._scenario_server_env`).
8. **Two servers restarting together (logged, not fixed: step 5's review round 1, #7).** `stewards.facility_reattach` reads the ledger only; two servers of this machine that restart at the same moment can both find the same gone server's record and both take its key — one user endpoint, so one block, but two sessions on it (and `end()` from either reaches it). Plausible, not seen; fixed only if real use shows it.
9. **The lay-down's retry bound (logged, not fixed: step 5's review round 2, C).** A lay-down waiting for an idle moment retries up to the block's walltime, not its presumed idle release: after an outage it could be sent to a user endpoint whose block idled out meanwhile, and start a block for it. Plausible, not seen.
10. **An Executor rebuilt off the lock (logged, not fixed: round 2, D).** `_send_when_idle` registers the lay-down's function (`prepare_function`) off `app.lock`; a runner closed in that window can rebuild its Executor there, which leaks. Plausible, not seen.
11. **Local bookkeeping (logged, not fixed: round 2, H).** A lay-down whose answer lands late never updates `Local.landed`; a lost future keeps `lay_down_done` False for good (fails safe: no `end()`); expired `Local.ending` entries are never pruned. Plausible, not seen.
12. **A pool's home marker (logged, not fixed: round 3, #1).** A facility pool waits for the home's `laid`, which no lay-down removes, and `_landed_covers` passes on the lay-down task's answer, before its background install has run: a pool block that starts in that window may exec what an earlier install left (an older exchange's counterpart.json, or a counterpart.py an older installer rewrote). At worst that pool block has no steward; its abort answer stays honest. Plausible, not seen.
13. **An envelope's abort and a closed facility pool (logged, not fixed: the live pool run, 2026-12-14).** `cancel(campaign, "abort")` on a facility pool its deadline closed now reaches its stewards (§14). An envelope's abort walks only its open, paused and aborting campaigns (`jobs.cancel`), so it does not: a block of such a pool still idles until the facility releases it (120–240 s on Anvil and Polaris) or its walltime. Plausible, not seen through an envelope.

14. **May a job under 4 GB a node CARRY its node's shared steward process? (step 6, §15) — DECIDED by the user, 2026-12-14: yes, down to 1 GB a node.** The process (~80 MB, plus ~0.09 MB an agent) is charged to the job whose allocation it runs in: at 4 GB that is 2 %, as Q2 approved; a one-core slice of ~2 GB (Anvil's 256 GB over 128 cores) pays ~4 %, a 1 GB job ~8 %, against its own memory limit (a payload sized to that limit could be killed by it). The first build held 4 GB, so an all-small array's stewards stayed silent. **Built now:** `STEWARD_MIN_MEM_GB = 1.0` is the floor for carrying the node's process (`may_host`); a job under 1 GB still gets its steward as an agent, served once a job of the user's that may carry the process runs on that node. A block's own process kept 4 GB (`BLOCK_MIN_MEM_GB`). The fake cell still lowers the job's floor to 0 through its test-only knob. **Amended 2026-12-16 (§16):** the floors in MB (`STEWARD_MIN_MEM_MB` = 1000, `BLOCK_MIN_MEM_MB` = 1456), read exactly.
15. **A swarm's shorter token written by ANOTHER server process (logged, not fixed: step 6).** The rotation counts from this process's own last write on a facility home (`Local.written`). A swarm submitted by another server on the same facility writes its own token there (swarm_sched.lay_down), shorter-lived, which this process cannot see: the stewards may lapse up to a rotation's period before this process's clock says the home is due — silent in between (each refused, waiting), then going on as the same agents. Plausible, not seen.
16. **A rotation queued at a stopped SSH endpoint (logged, not fixed: step 6).** The rotation writes only while this process holds its login shape up (`_login_up`), but an endpoint stopped behind it (its manager gone) takes the function task into the service's queue; it runs when the endpoint returns, writing an older token and its expiry. The next due rotation writes a newer one; a steward meanwhile refused waits and goes on. Plausible, not seen.
17. **A node process's pid reused (logged, not fixed: step 6).** job.sh's keeper reads `nodes/$(uname -n)/host.pid` and checks the pid alone (`kill -0`; the node program also checks its start time). A node process that died with its job, its pid then taken by another process of the user's on that node, reads as alive: no keeper starts the next one until that process ends — those agents silent meanwhile. Plausible, not seen.
18. **A facility home whose filesystem gives no `flock` across processes (logged; review round 1 made it fail safe).** One node process at a time rests on `host.lock` (fcntl `flock`, which NFSv4 and NFSv3 with lockd honour). A filesystem that refuses the lock (ENOLCK, EOPNOTSUPP, ENOSYS) now gets NO node process at all — the attach says so once in the job's steward log and stops its keeper (`take_host` → `NO_LOCK`, `ATTACH_STOP`): no stewards there, never two agents for one job. Only those errnos (review round 2: any error had read so): a try that fails this time — the spool or `host.lock` not made, `host.pid` not written, an I/O error, a full home — is logged with its errno and the attach exits 0, so the keeper looks again. One that accepts the lock but does not honour it across processes could still start two node processes on one node (each serving every request: the second agent's `started` read as a newer run's). Plausible, not seen; the fake cluster's NFS-less home cannot show it.
19. **An all-small node after its carrying job ends (logged: by design, step 6).** When the job that carried a node's process ends, the other jobs' keepers start the next — but a keeper whose job may not carry it attaches once and is gone. Agents of jobs that may not carry it stay silent until a job that may starts a process on that node again.
20. **The first call to an agent taken over (logged, not fixed: step 6).** The exchange's end of the killed node process's listen stream goes on taking what reaches the mailbox until its listen timeout (guard_listen's caveat), so the first `status()` or `end()` to a taken-over agent may be lost: it times out, and the next look asks again (the local-exchange test retries). Plausible, seen once in the tests.
21. **A long command on a facility session block (logged: by design, step 6).** A facility rotation rides only at an idle moment within 10 s of the block's answer, never under a command of ours (a queued task can make a replacement block, A4). A command that holds the block past its steward's token's life leaves the steward refused and waiting until the command returns and the next rotation rides.
22. **The keeper outlives its job by up to 5 s on proctrack/linuxproc (logged: by design, step 6).** Its wait between looks — backed off or not — is slept in `STEWARD_KEEP_S` slices, each looking whether its job script lives (review round 2: it had looked only between waits, so a backed-off keeper, TERM ignored, outlived its job by up to 5 min); a scheduler that tracks by cgroup (Anvil) kills it with the job at once.
23. **A requeued run can find the earlier run's `steward.done` (logged, not fixed: step 6).** job.sh removes an earlier run's markers at its start, but the earlier run's agent writes `steward.done` once its report went — up to ~18 s after that run's job script died (the node process's next look, then the report). A requeued run that starts in that window finds a stale `steward.done`: its final wait is skipped, and its keeper, which looks no more once `steward.done` is there, never attaches — that run has no steward (silence: unknown). An evidence gap only: the scheduler's record and the exit-code file stand, and nothing closes on a steward's word. Plausible (a requeue started within ~18 s of the earlier run's end), not seen.
24. **A node process killed just after an agent's `started` went (logged, not fixed: the flaky-test hunt, 2026-12-16).** `report` marks `started_sent` (and keeps it in `steward.state`) only after the event's second copy, TWICE_GAP_S later, has gone too — so a node process killed in that window (1 s, more with a slow exchange) leaves `"started": false`, and the next process sends `started` again under the same agent with a new seq. A real handover is the carrying job ending within a second of another job's steward starting; the reader keeps both. Fix if it shows: mark `started_sent` as soon as the first push goes. (The handover test's own failure that week was not this: it read the designed second copy, same seq, left in the mailbox.)
25. **A steward made after its payload's exit code was written (logged: by design, the same hunt).** The exit-code file found at a steward's start is taken for a requeued run's (`Steward._exit_before`), so its exit is never reported. With the shared node process a short payload can end before the process takes its request; then no `steward.up` existed when the payload ended, so job.sh does not wait, ends, and the request is dropped (its script gone) — only a job script that lives on in that state (the handover test's unreaped job.sh) meets it. Comparing the file's mtime with the request's `t0` would tell the two apart if it ever matters.

## 14. Addendum: facility endpoints (step 5, built 2026-12-14)

The user's decisions of 2026-12-14 (taken as given): facility campaign pools get stewards, and `StewardChannel` is their stop; facility SESSION blocks get stewards too, keyed per session and terms; data sharing across sessions is out of scope ([#357](https://github.com/globus-labs/hpc-bridge/issues/357)); the token and the install come by a confirmed task; R1–R5 hold; a facility stop drains, then `end()`s.

**The key: one per session and one set of terms** (amends §4 and §7 for a facility session block).
- A facility endpoint keys a user endpoint on the config it is sent. Today a session block's config is its terms, so two hpc-bridge sessions of one user on the same terms land on one user endpoint and one block. With a steward, the config carries a steward key (`stewards.KEY`: the mailbox, and a label fixed by it, `blk-<12 hex of the mailbox>`), chosen under `app.lock` when a new block request is drawn (`warmth._fresh_block` → `stewards.use_facility_block`, before `earlier.record_request`).
- **A session** is one server process, and a server that restarts on this machine continues a gone server's session: `stewards.facility_reattach` takes an OPEN facility block record that is this process's own or a gone server's of this machine (`earlier._whose`: "mine" or "earlier"; never a live server's or another machine's) whose config, with the key its record holds (or none), hashes to the record's own (`uec_hash`) — and uses that very key, or none. **This process's own record first** (a session continues its own user endpoint), then a gone server's, the newest confirmed first in each; a process with no record of its own takes a gone server's (the restart tests). Passed over: a record whose mailbox is closed (`recorded_key` refuses it: its key is never sent again), and one a stop of this process is ending through its steward (below). Whatever this process's flag (the §7 warning box: a config without its key, or with another, is a new user endpoint and a second billed block). Only with nothing to take over does a fresh placement's key go in (stewards on), or none (off: the config byte for byte as before).
- **One answer to "the key this request will be sent with"** (`stewards.facility_send_key`: `kept`, `taken` or `fresh`), read by both sides: `warmth._fresh_block` (through `use_facility_block`) and `earlier.must_ask` (through `facility_reaches`, from `_matched`). `kept`: a block of ours is up on the config as it is (`key_may_change` is False: a block dated, a command inside its sync-wait, a live task) — its current key stays, whatever reattach would pick. `taken`: `facility_reattach`'s record. `fresh`: none, so no earlier record is reached. An earlier facility record is "the block this reaches" only if the config, as actually sent, hashes to it; ANY other earlier facility block on the same terms is a second block, which a spend question names before a yes (never a second block unasked). `warmth._take_left` is key-aware too: a block left under another key (another user endpoint, even on the same partition and account) is not taken for gone when this one starts.
- So: a session's successive blocks on the same terms send one config — the same user endpoint, with no fresh start per block (on Anvil each user-endpoint start rebuilds its venv); concurrent sessions get different keys — different user endpoints and blocks; and `end()` only ever reaches that session's own block. Other terms (a walltime, a partition) are other keys.
- The record of a facility block is its config's hash (`cfg:<hash>`, `earlier._request`), and the mailbox's row is `<endpoint>/cfg:<hash>`: ONE record and ONE mailbox per session and terms, reopened by each successive block (`Ledger.record_block`). This changes "one mailbox per record" only in that the record now outlives one block.
- **Evidence, current-only:** the current steward is the newest one heard to start (`_newest`, as for a requeued job). A facility stop calls `end()` on that steward alone (`stewards.current_newest`): an earlier block's steward — its block idle-released by a plain scancel, which leaves it `up` with no `ending` — is never called. (A pool keeps `current`: its blocks run side by side.)
- **Closing:** a block mailbox closes only once its record has ended AND no open block record's row has the same mailbox (`Ledger.boxes_to_close`), and a close asks again just before it terminates anything: a record reopened meanwhile (the session's next block) keeps its mailbox. A record whose mailbox is closed is never taken over under that key (a fresh one is placed).

**Placement on a facility endpoint** (§7's order; `stewards._prepare_facility_block`, off the lock): the facility's published template read (once, best effort); stewards on; `node_exchange` (the entry's own, `MEPFacility.node_exchange`); **`not_rendered`** unless the template renders the steward's line as an ADDED one (`stewards.facility_renders`: worker_init looked up under the facility's name, listed by a strict schema, within its bounds — Anvil's maxLength —, and the worker_init it renders with the key is the snippet, then exactly what it renders without it; a template that replaces its own default init with what it is sent, where the config carries none, would lose the facility's init: no); the footprint (`small`); the token (`consent`, `token_short`); the mailbox. No install or credential step: there is no login shape. All four facility routes in the registry render it (Anvil and Delta send their own env_setup, so the steward's line goes first; Polaris and Crux send none, and their template appends its PATH line after it).

**The token and the install: one confirmed task** (decision 4).
- Once a facility block whose config carries a steward key has answered a check, `stewards.lay_down_soon` SCHEDULES ONE function task to that block, once per block job, with stewards on: `counterpart.lay_down` (its source sent, `runner.submit_function`), the token its argument only — never an environment variable, a command line or the config. It writes `~/.hpc-bridge/counterpart/credential` (0600 in a 0700 directory) and its expiry beside it (`credential.exp`), then STARTS the install (`node_install.install_cmd(…, python=True)`: its venv by the worker's own Python where `uv` is missing) in the background, its output in `install.log`, and returns at once.
- **Sent only at an idle moment, decided at the send** (`stewards._send_when_idle`): the function's registration with the service (`GlobusRunner.prepare_function`, the one web call) is made OFF `app.lock`, bounded by `LAY_DOWN_SEND_S`; then, under the lock, the shape, its block job and its runner are read again, idleness is checked again (no command with a live handle, none inside its sync-wait — `inflight` —, no batch row in flight), and the submit is the SDK's enqueue only — with its future kept (`Local.sent`) in that same locked step. Not idle: it looks again every `LAY_DOWN_RETRY_S`, up to the block's walltime — deferred, never dropped. So it never goes under a command of ours, nor just ahead of the command a run_shell's own provisioning check is about to submit (that command is counted in `inflight` before the lock is let go).
- **"Answered" means answered**: a lay-down counts as done for a stop's drain (`lay_down_done`) only when none was sent, or its Compute task's result arrived, or it failed definitively. One whose answer timed out (`pending`) may still be queued at the service or its user endpoint, and a queued task makes a replacement block (A4): no `end()` while it is out.
- **The first block on a facility home (decision 4's choice): a steward that waits — for ITS OWN block's lay-down.** The block starts before the install has landed, so the facility snippet (`stewards.snippet(…, wait=True)`) starts a background function that waits, `sleep 5` at a time, for a job-scoped marker, `$__hpcb_sd/laid` in the block's own `jobs/$SLURM_JOB_ID$PBS_JOBID` directory (a requeued run — the same job, whose lay-down is never sent again — starts on its earlier run's marker; `--cred-wait-s` checks the credential's age again: review round 3). `counterpart.lay_down` writes it from the worker — the job directory named from the job's environment in the same words — only once its own background install answered READY with the shipped counterpart.py in place by its sha256 (`stewards.shipped_sha`), after it wrote the fresh credential and its expiry: so never on what the home already holds (an OLDER install's counterpart.py, `venv/.ready` and `counterpart.json` — Anvil's home holds steps 3–4's —, an earlier session's credential or exchange), nor on another job's marker. A worker that cannot name the directory writes none: no steward (fails safe). The snippet's text names no version: the config SENT, and so the user endpoint a facility routes it to, is the same across builds, and a restarted server of another build takes its session's key back. A facility POOL block, which sends no task of its own, waits for the home's marker (`$__hpcb_nh/laid`), which every lay-down writes the same way (a pool is placed only once this process's lay-down on that home landed). Then it `exec`s the steward — the same process, so it is still a direct child of the batch shell (PDEATHSIG) — with `--cred-wait-s <walltime>`: on the hosted exchange it registers only once a credential of KNOWN age is there (`counterpart.wait_credential` — since step 6 `wait_newer_credential`, until its job ends —, `usable_credential(…, need_exp=True)`: present, private, with a `credential.exp` beside it and not past it — a credential with no stated expiry is waited past, as is an earlier session's stale one, rather than refused at the exchange). What it costs: a sleeping shell, and on the first-ever install a background venv build beside the payload (one core, about a minute), never a worker: the payload's work waits on the lay-down task a moment at most, and nothing holds the block past its idle release (the block dies with everything in it). An install that never lands leaves no steward, and the payload unharmed. `installing` is kept for a facility POOL, which sends no task of its own (an extra task beside its rows could make its user endpoint start one more block): a pool gets a steward only once this process's last lay-down on that facility home covers its walltime and an hour.
- The facility lay-down and the SSH placement write `credential.exp` beside the credential; a writer that does not know the expiry (a swarm's submit) removes an old one, so it never speaks for another token. A facility steward (`--cred-wait-s`) trusts only a credential with one (`need_exp`); an SSH steward still tries one without. (Its own block's lay-down wrote the credential and its expiry just before its marker, so the steward finds one; a swarm's submit on the same home in those seconds would leave that block with no steward — fails safe.)

**The stop on a facility endpoint** (decision 6; amends §9).
- `server._stop_mep` drains as today (its busy refusal, the shape dropped, the block left named). With stewards on, once nothing of ours can be queued there — the block left is a block (not a check of ours still queued, not a held submit, #212), no check of ours queued beside it or beside any block left earlier on the endpoint, no task presumed lost, no batch submit of unknown fate, and the block's lay-down task answered (`server._facility_drained`, above) — `end()` goes to its current steward, off the lock, within `STOP_READ_S` + `STOP_END_S`.
- **No confirm is answered "warm" by the block a stop is ending.** Before it lets go of the lock, the stop marks the records it may end (`stewards.mark_ending`); `facility_reattach` passes a marked record over, so a confirm that runs while `end()` is out sends another key (another user endpoint) rather than reaching the block being cancelled. An `end()` accepted keeps the mark `ENDING_GRACE_S` (60 s: the steward's cancel runs 0.2 s after its answer, the scheduler's kill delay after that); one not accepted clears it at once (`ended_marks`).
- An `end()` accepted is said only as far as it is first-hand: "Its steward accepted `end()` for scheduler job J and answered `cancelling J` (first-hand: its `end()` answer at T); the scheduler's accounting follows. If job J is still listed on the facility, the user ends it with `scancel J`." — the steward answers BEFORE it runs its cancel, so its answer is no word that the job ended: the scheduler's accounting is the confirmation, and the user's own `scancel`/`qdel` stays as the fallback. The answer leads with `END ACCEPTED BY ITS STEWARD` (hpc-bridge itself still issued no cancel). It stays `draining`, final; `spend_stopped` is never True; what is counted is unchanged (R3). §13 Q4 stays no: nothing closes on what a steward says. No drain, no steward heard, an `end()` refused or unanswered: the answer of before, word for word. The harness's `steward_evidence_first_hand` reads the `end()` answer as a quote (`_STEWARD_CLAIM`: "accepted").
- **A facility pool** with a steward gets `StewardChannel` (`pool.channel_for`, stewards on): an abort is no longer refused by name; it retires the config and drops the backlog, then — once drained (no row holds a slot, `SEND_GRACE_S` after the last send and the abort) — `end()` to its blocks' current stewards, each called once (`Local.ended`), by the call or the campaign's loop. The answer is `draining` for good, the blocks whose steward accepted `end()` named so first-hand (with the user's own command as the fallback), the others with the user's own command; an aborting facility pool closes at its deadline by the clock, as a drained one does. A facility pool its deadline already closed — paused past it, then closed by its last row's return, a block of it maybe still up and idle until the facility releases it — is aborted through its stewards the same way, under the same drained rule, and stays closed (the Anvil live check, 2026-12-14: every abort found it closed and sent no `end()`).

**Fake cluster (A4 in product form):** `steward_end_drains_first` on the layered profile `stewards_pbs_mep` (`pbs_mep` + an exchange). What it proves: (1) with the block UP and its steward CURRENT — registered on the node for that job (`steward.up`, read by a command on the block) — and a check of ours queued on it (its worker pool frozen by a command of ours, then a checked ensure_endpoint_up), the stop sends no `end()`: NO CANCEL WAS ISSUED, naming the queued check — and the next confirm on the same terms finds the SAME job still up, so nothing ended it; (2) once drained, the stop's `end()` is accepted, the answer says so first-hand (END ACCEPTED BY ITS STEWARD), and no block of the mapped account is queued or running 90 s later (the job ended; nothing of ours relaunched it). (Round 0's leg 1 held the queue before any block ran: no steward existed, so it proved nothing about `end()` being withheld.) Run end to end twice on one freshly booted side stack, 2026-12-14 (review round 2; this checkout mounted): RESULT OK both times — each block's steward registered (its own lay-down's marker), a check of ours queued, stop 1 NO CANCEL WAS ISSUED, the same job up again for leg 2, its `end()` accepted, nothing queued or running 90 s later. The second run on the same stack is the point: each cell has its own exchange, and round 1's version marker had let the second run's steward start on the first run's counterpart.json (its exchange gone).

**Unchanged:** shared-filesystem behaviour (the session shell's directories, envs, results) — data sharing across sessions and swarms is #357's. With the flag off, every facility config, wire hash and answer is byte for byte what it was, and nothing is written or sent (`tests/test_stewards_mep.py`).

**Live (the user runs it):** `agentic/steward_live_check.py --route facility` on Anvil's facility endpoint — CIS250223, CPU only, `debug`, 3 cores, 5 min a block: two session blocks on the same terms (the second's key and config the first's, once block 1's ending grace has passed — nothing bills meanwhile), each with its lay-down landed, its steward heard and answering from its host, and stopped through its `end()` (0.50 SU). It trusts the scheduler, not the steward's word: block 2 reads block 1's job in the scheduler's accounting (its State and End, `SLURM_TIME_FORMAT=%s sacct -j <job> -n -X -P -o State,End` by run_shell, again while block 2 is up) — CANCELLED with its End within 30 s of its steward's `end()` answer passes (parsl's own idle release also scancels as the same user, so CANCELLED alone proves nothing), CANCELLED at another time or another end fails, no End yet is INFO; in the pool run the pool's row reads it. The pool is a run of its own beside one block (`--no-second-block --pool-test`, 0.98 SU): the product refuses a pool whose walltime does not fit before its deadline, and needs its row plus a 120 s margin in a block, so its worst case alone is 0.73 SU at 3 cores.

**Live, run 2026-12-14 on `shared`** (`debug` was full; 3 cores; `--queue-wait-min 60`). The two-block run passed 20/20: block 1 (job warm after 1194 s) and block 2 (after 2180 s) had the same key and config, each steward was heard and answered from its host, and block 1's job was CANCELLED in sacct with its End +0 s from its steward's `end()` answer; 74 s of 3 cores billed. The pool run passed block 1 the same way but failed `pool.end_accepted_once_drained`: its 5-min deadline passed while its block queued (36 min), the block ran the row, the row's return closed the campaign, and the four aborts after found it closed and sent no `end()`; the facility's 120 s idle release ended the block (151 s). That gap is fixed above (a closed facility pool's abort still reaches its stewards). Pool re-run, 2026-12-14 (run 4): PASS 16/16 + 1 INFO — the campaign again closed past its deadline while its block queued (31 min), and the first abort reached the pool's steward (the closed-campaign fix): `end()` answered `cancelling <job>`, the scheduler's accounting End +0 s; block 1 also +0 s; about 0.065 SU.

## 15. Addendum: rotation, one shared steward process per node, an agent run again (step 6, built 2026-12-14)

The asks of §12's step 6, as built. R1–R5 hold: with `HPC_BRIDGE_STEWARDS` off every config, wire hash, script and answer is byte for byte what it was, nothing rotates and nothing is written (`tests/test_stewards_step6.py`, `tests/test_stewards.py`).

**Part 1: rotation — `token_short` lifted where hpc-bridge rotates** (`stewards.rotate`, `ensure_rotation`, `rotate_soon`; amends §8).
- **What it rewrites.** The facility home's 0600 `credential` and its `credential.exp` — the steward's ONE access token (48 h, no refresh token on the node; the exchange's refresh token never leaves the laptop). **When:** while a record that carries a steward is open (`Ledger.open_steward_records(eid)`: a job of an envelope on the endpoint not ended, a block record of it not ended, a campaign on it not closed — each with its mailbox open), once the credential this process last wrote there (`Local.written`: when, its expiry) has under `ROTATE_LEFT_S` (28 h) left — its expiry unknown, once it is `ROTATE_EVERY_S` (20 h) old. With a fresh 48 h token that is every ~20 h: within every 24 h. The token is refreshed from the login when it has under 29 h (`_token`), so each rotation writes a fresh one. A restarted server (nothing written yet) rotates at its first look. Running stewards read a rewritten file within 2 s (`CredentialWatch`, A7): the next session Academy opens sends it.
- **SSH routes:** a function task on the free login shape (`node_install.write_credential`, the token its argument only), by this process's loop (`ensure_rotation`: started by a placement that made a mailbox and at bind; a look every `ROTATE_TICK_S`, 15 min; it ends once nothing is open), only while the login shape is up as a read sees it (`_login_up`, server._not_up_for_read's test): **it never brings the login shape up**.
- **Facility endpoints (no login shape):** ONE function task to the session's block (`counterpart.write_secret`: the credential and its expiry), the step 5 lay-down's own path (`_send_when_idle`), riding right behind the block's answer to a command of ours (`server._dispatch_counted` → `rotate_soon`, under app.lock, scheduled): only with stewards on, a steward key in the block's config, its lay-down answered (`lay_down_done`), the home due; sent only at an idle moment, and only within `ROTATE_RIDE_S` (10 s) of that answer — the deadline is taken when the block answered (`rotate_soon`), the token's refresh is waited for only inside it, and `_send_when_idle` checks it again under the lock, so a ride never goes later than meant (review round 1: it had been counted after a refresh of up to 30 s); else at the block's next answer. A refresh the ride cuts short is not dropped: it runs on and its token is kept when it lands (`_token`, `Local.refreshing`), so the next answer's ride has it. The block's lay-down asks the same cover as the placement (`_cover`): a session block outliving the token is laid down, its marker written (review round 1: it had asked walltime + 1 h, `token_short`, and its steward waited forever). **It starts no block** (the block answered seconds ago, its idle release is minutes), **holds none** (the task returns at once), and moves the block's idle release by those seconds at most, once a day. Its future becomes the block's newest task of ours (`Local.sent`), so a stop's drain waits for it as for the lay-down (a queued task makes a replacement block, A4). A facility POOL sends no task of its own: nothing rotates for it.
- **`token_short`, step 6** (`_cover`): where hpc-bridge rotates — every SSH record, a facility session block — a placement's token must last only until the next rotation can replace it: its walltime, at most `ROTATE_LEFT_S`, plus an hour. **It still applies** to (a) a facility pool whose walltime plus an hour outlives the token (no task of its own to rotate by: the cover of before), and (b) a token handed in (`hand_token`, a live test with no login to refresh from) that cannot reach the next rotation.
- **Silence, never `down`:** a laptop asleep past the token's life, a server gone (its session ended), or a server bound to another facility rotates nothing for that home. The stewards' token lapses; each is refused, waits (part 3), and goes on once a server bound to that facility rotates again — at its bind (`ensure_rotation` from `connect_facility`). The job is unharmed (A7).
- **Why not the `rotate(token)` steward action** §12 offered: the login shape on SSH (A7's proven path: rewrite the file, the steward reads it again) and the step 5 lay-down's task on a facility endpoint (proven by step 5) need no new action. A `rotate` action would put the token in an exchange message (stored in the exchange until read), reach only stewards up and listening at that moment, and on a shared node process fan out per agent — untested, and more than needed.

**Part 2: one shared steward process per node** (`counterpart.run_attach`, `_host_main`; `jobs.steward_lines`; amends §2, §7).
- **Why a keeper and a hand-over.** The node process runs in the allocation of the job that started it. Where the scheduler tracks processes by cgroup (Anvil), it dies with that job — no process can outlive its job's allocation, and none should. So it is not one process for the node's life but one at a time: when the job carrying it ends, another job's keeper starts the next, which takes every job's agent over as the same agent.
- **job.sh (frozen, hashed; flag off: no line).** A background subshell of the batch shell, the KEEPER (`__hpcb_keep`, TERM and INT ignored: the node process may serve other jobs), runs `counterpart.py --role steward --attach --mailbox … --record … --payload --walltime-s … --t0 … --dir … --batch $$ [--host-ok]`, only where the node program is installed. The attach hands the node's spool this job's REQUEST and either leaves (a node process runs: `host.pid` alive) or — none running, and `--host-ok` — becomes the node's process (`host.lock`, flock, never waited on: one at a time). With `--host-ok` the keeper stays, sleeping, and every `STEWARD_KEEP_S` (5 s) reads `nodes/<node>/host.pid`, the node named once by `$(uname -n)` — the node program's own name for it (`node_name`), never `$HOSTNAME`, which bash keeps when sbatch's default `--export=ALL` carries the login node's (review round 1: the keeper then never found the node process and attached every 5 s for the job's life): when that process is gone (its job ended), it attaches again — and the first to take the lock carries the next process. While its attaches leave no node process it can see, it backs off, its wait doubling but never past `STEWARD_KEEP_MAX_S` (300 s: 5, 10, … 160, then 300 s), slept in `STEWARD_KEEP_S` slices that each look whether its job script lives, so it outlives that script by one slice at most (review round 2: one doubling went past the cap, to 320 s, and the keeper looked only between waits). An attach that says none can run here (`ATTACH_STOP`, exit status 3: no spool can be named here, or a home that takes no lock at all) ends its looks; one that fails this time (the spool or the lock file not made, an I/O error) exits 0, its errno in the log, and the keeper looks again. Without it the keeper attaches once and is gone. An attach imports nothing but the standard library until it becomes the node process (counterpart.json, the credential and Academy are read only then); run as a script, `counterpart.py` is compiled afresh at each look (Python caches no bytecode for a script run), a small cost beside Academy's import. job.sh's TERM trap also notes the signal beside the script (`steward.term[.<task>]`, its time): the node process may run in another job's allocation, so the scheduler's TERM to THIS job reaches its steward through that file. Its last wait (≤15 s, only after `steward.up`) is for `steward.done[.<task>]`, which the node process writes once the job's report went. Earlier runs' markers (`up`, `done`, `term`, `state`) are removed at its start.
- **The spool** (`~/.hpc-bridge/counterpart/nodes/<host name>/`, the facility home): `agents/<job's cancel id>.json` — one request per job or array task: the steward's settings (ids and paths, never a secret), the job's identity as its environment says it (`SLURM_JOB_ID`, `SLURM_ARRAY_JOB_ID`, `SLURM_ARRAY_TASK_ID`, `SLURM_JOB_END_TIME`, `PBS_JOBID`, `PBS_ARRAY_ID`, `PBS_ARRAY_INDEX`), the job script's pid and start time (`batch`), its keeper's pid — and `host.lock`, `host.pid`. A request is the run whose pid AND start time it names (`same_run`): the node process never takes a requeued run given the old pid as the run it serves, nor drops its request for the earlier run's (review round 2: it had compared the pid alone).
- **The node process** looks at the spool every second (`_host_main`) and runs ONE AGENT per request (`steward_of`, `serve_steward`), each its own Academy agent, mailbox and events — an array's tasks into their job's one record mailbox, `task` set — its `end()` the cancel of its OWN job or array task (`Steward.end_command`: `scancel <array>_<task>` / `qdel <subjob>`), never another's. What a node process's agent watches instead of its parent: its job script by pid and start time (`script_alive`, a reused pid never taken for it; gone: `script_exited`), job.sh's TERM marker (`term_marker`: `walltime` or `signal` by its time; read before the exit code, which job.sh writes after the trap), the payload's exit code as before; a checkpoint goes to that job's payload, never its keeper's tree (`exclude`). A SIGTERM to the node process is its OWN job's. It ends with its own job (its job script gone, or its keeper's PDEATHSIG): its own agent's report given 20 s at most, then `os._exit` — no other agent's mailbox closed, so the next process takes them over.
- **The same agent across processes** (`Steward.keep_state`): what an agent has said — its agent id, its last `seq` (kept BEFORE it is sent, so never reused), whether `started` went, and the exit-code file found at its first start (a requeued run's is still not its payload's) — is kept beside job.sh in `steward.state[.<task>]`. The next process reads it and runs the agent again on its registration (`resumed`); one already up says so with a heartbeat at once, never a second `started`, so hpc-bridge reads one steward, never a newer run's.
- **The footprint rule, per node** (amends §7). One process per node ~80 MB, plus ~0.09 MB per agent (A5); measured below. `small` and `array` are gone for jobs: every job gets its steward (`stewards.place`), and the rule (whole nodes, or 1 GB a node: the user's call of 2026-12-14, §13 Q14; `STEWARD_MIN_MEM_MB` = 1000 since §16) says whether the job may CARRY its node's process (`Placement.may_host` → `--host-ok`). A job under it is served only where a job of the user's that may carry the process runs on that node. A block keeps its own process (its worker_init's text rules leave no room for the keeper) and its own floor (4 GB then; `BLOCK_MIN_MEM_MB` = 1456 since §16), so a block under that is still `small`.
- **An array's evidence and words** (`stewards.evidence(…, array=True)`, `words`): per task (by its native: Slurm's `<id>_<task>`; PBS's own subjob id, `<id>[<task>].<server>`, now kept so by `Ledger.hear`, no schema change), each task's newest steward its current run's. An answer names at most `ARRAY_SAID` (5) tasks — a nonzero exit or an ending first, then the newest — "Its steward of task N …", then "Stewards of M more tasks of this array were heard; at most 5 are named here." No task's steward is asked (`status()`: the scheduler's counts say what runs, so no array task reads "running"), and no task's event is tied to the job's end (the job row carries no task's state or exit code): each is said neutrally.

**Part 3: an agent run again after a 403** (`counterpart.serve_steward`, `run_once`, `wait_newer_credential`; amends §2's hardening).
- A token the exchange rejects (Academy's `ForbiddenError` or `UnauthorizedError`, from the agent's listen stream when it reconnects — at most a listen timeout after the token lapsed — or at registration) ends that agent's Runtime, as before. The steward does **not** end: it waits, polling every 2 s, for a NEWER usable credential — present, private (0600, the user's own), not past its stated expiry, and not the refused one — and runs the agent again on its own registration (its id and mailbox kept: an error end never closes its own mailbox, `terminate_on_error` off), its `seq` going on. A terminal event claimed while it waited (its payload's exit, a SIGTERM) is sent once it runs again; it gives up only once its job script has ended (`script_alive`, not merely its payload: review round 1 found the wait had given up at the payload's exit, so that branch never ran) — job.sh's own wait for the report, at most 15 s after the exit, bounds it. The credential refused is the one the run STARTED with (snapshotted before `run_once`), so a rotation the watch picks up while the Runtime shuts down is taken at once, never waited past (review round 1). A loose credential (0644) is refused and waited past the same way (it is never sent). Academy's heartbeat task, refused, is not restarted (it would only be refused again).
- **Silence in between is "unknown", never "down"**: hpc-bridge sees one steward that was silent a while (`reported`, `silent`, `unread` — the scheduler decides), then heard again from the same agent.
- **A signal before its agent is up** (`_on_signal`, `Slot`). An agent is up once its `report` loop runs — where the signal handlers went before step 6. Until then (still connecting or registering, its Runtime starting, or between two runs while refused) a SIGTERM is only claimed, and sent once the agent is up; but a block's own-process steward whose job script exits (PDEATHSIG) while its agent is not up ends AT ONCE, as `die_with_parent` says — nothing waits for what it would say, and it must not outlive its job (A2). Found by Linux CI after the merge with main (2026-12-15): step 6 had put the signals on the event loop from the steward's start, so one still registering with an exchange that never answers only claimed the ending and lived 20 s (`SCRIPT_EXITED_S`) past its job script (`test_the_steward_dies_with_its_job_script_while_still_connecting`, Linux only: the macOS gates cannot see PDEATHSIG). Reproduced and fixed inside a Linux container: 20.0 s before, 0.0 s after.

**What was run.**
- Unit, both flag settings: `tests/test_stewards_step6.py` (27), and the step-3 suite's job.sh tests rewritten for the keeper (`tests/test_stewards.py`).
- Local exchange (Academy's own server on 127.0.0.1, the shipped file): a credential revoked with no newer one — the steward stays, silent, then goes on as the same agent once one is in place, its seq going on; a loose credential waited past, then registered; one node process serving two array tasks and a small job through job.sh's own lines — one process, three agents, task 2's `end()` running `scancel 6000_2` only, the small job's exit reported and its job.sh released by `steward.done`; then the carrying task's process group killed, and the other task's keeper starting the next process, which took the agents over as the same agents (`tests/test_steward_exchange.py`).
- Fake cluster, 2026-12-14, freshly booted side stacks from the existing local images (no build, no pull), this checkout mounted on the jail image (agentic/README.md, "Steward cells"):
  - `steward_rotation` (`stewards`): RESULT OK — running first-hand past the first token's life; `credential.exp` +201 s (rotated); the server away 360 s, the exchange refusing the lapsed stand-in on the steward's heartbeat and listen stream; back, its steward answered running again; ONE steward in the ledger (the same agent, its seq at 17), its log on the facility "the exchange refused its credential" then "agent … goes on"; CANCELLED in sacct.
  - `steward_shared_node` (`stewards`): RESULT OK (its third run: the first two stopped on the script's own bugs — an envelope sized for one job, an `end()` call from an interpreter with no hpc_bridge — after one process per node and the four tasks had already passed) — one steward process on c1 and one on c2 for the array's four one-core tasks and two one-core jobs; the array's answer named all four tasks first-hand; task 1's `end()` answered `cancelling 30_1` and sacct: task 1 CANCELLED, tasks 0, 2, 3 COMPLETED; both jobs beside it heard start by their own stewards.
  - Review round 1 (the keeper by `uname -n`, its back-off and stop, the lay-down's cover, the ride's deadline, the 1 GB carrier floor): `steward_shared_node` and `steward_rotation` re-run on a fresh `stewards` side stack — RESULT OK both (one steward process on c1 and on c2, task 1 alone CANCELLED; `credential.exp` +302 s, one steward throughout, refused then going on as the same agent).
  - The existing steward cells on the step-6 code: `steward_job_exit`, `steward_job_cancel`, `steward_job_walltime`, `steward_no_exchange`, `steward_node_lost`, `steward_block_idles_out`, `steward_channel_ssh_abort` on `stewards`; the five job cells on `stewards_pbs`; `steward_end_drains_first` on `stewards_pbs_mep` — RESULT OK, every one.

**The measured footprint** (2026-12-14, the builder's Mac against Academy's own exchange on 127.0.0.1: the shipped node program, `--attach`, N array tasks' requests; macOS RSS, which compresses idle pages, so indicative only): ONE node process served every agent, each registered — N = 1: 92.9 MB; 16: 95.2 MB; 64: 75.7 MB; 128: 80.2 MB. So the marginal agent costs well under ~0.15 MB, as A5's 0.09 MB, and 128 agents fit in the ~90 MB of one process — where 128 processes of their own would hold ~11 GB (A5: 77–80 MB each on a Linux node). A5's +0.4 % for an array of 500 was the time cost per task (+0.13 s); the shared process adds the attach's own start (a stdlib-only Python, no Academy import) per task, and nothing per task once its agent runs.

## 16. Addendum: the floors in MB, a block's floor beside its pool, 2000 MB blocks on Delta and Expanse, the ALCF proxy (2026-12-16)

The live stewards sweep's dry run (PR #382) found four gaps (its note, `Stewards - live sweep 2026-12`, lands with that PR) that kept a steward quietly absent from common small jobs and blocks. Fixed together in PR #383, test-first (`tests/test_steward_floors.py`), then review rounds 1–5 and the user's two decisions of 2026-12-16 (`tests/test_steward_floors_r1.py`).

1. **A block's floor.** A block's own steward process needed 4 GB a node (§13 Q2's first build, kept for blocks when Q14 lowered jobs to 1 GB), so every one-core block was `small` — Anvil's facility route's default block (its template sends one core: 1896 MB) included. Its floor is now a job's, kept for what the user runs beside the block's own worker pool (the manager and its workers, `sizing.pool_mb`: 256 MB + 100 MB a worker, the estimate block sizing already uses): `BLOCK_MIN_MEM_MB = STEWARD_MIN_MEM_MB + pool_mb(2)` = 1456 MB, at a small block's two workers.
   - Why not 1000 MB, as a job: a block's commands do not get its whole memory. One core holding only 1000 MB leaves ~544 MB beside the pool (1000 − `pool_mb(2)`), and the steward's ~80 MB is ~15 % of that, past the ~8 % the user accepted for a job. A steward must not risk the user's work (an OOM), which is why the floor exists.
   - "No cores stated counts one" (`node_memory_mb`): any allocation holds at least one core, so at least one core's default — the lower bound, kept. A facility template's default size is read so.
   - **Logged, not fixed (review round 1, finding 5):** the floor assumes two workers, whatever the block's own count. The pools measured on blocks are smaller than `pool_mb`'s estimate, so the risk is low; fixed only if real use shows it.
2. **2000 MB blocks on Delta and Expanse `shared` (the user's call D1, 2026-12-16), with stewards on.** Their blocks that ask no memory ask `PartitionShape.block_memory_mb` = 2000 MB where their cores' default is less (one core: 1000 MB), so a one-core block there clears the 1456 MB floor and gets its steward — only where the block's rate is SHOWN the same (`resources.with_block_memory`).
   - **Only with stewards on (review round 2, F6):** the memory exists so a steward fits. Each facility's `block_memory` is set from the server's flag where it is bound (`stewards.bind_facility`: the startup pin, connect_facility, a stop's scratch context); off, every block, its terms and its facility config hash are main's.
   - **Shown free, or nothing (review round 2, F3, F4):** a rate not known with and without it adds nothing (Expanse's `debug`, its node not described: it was "None == None"), and a partition with an enforced per-core share adds nothing (a memory over it would raise the cores, which this never re-covers).
   - Free there: on Delta's GPU partitions the GPU outweighs it (MAX_TRES: 2 GB × 8 against one GPU's 500); on `cpu`, 2000 MB bills 2000/1024 × 512 = 1000, exactly one core's — 2 GB would bill 1024, so on the facility route, whose template takes whole GB, nothing is added on `cpu`. On Expanse `shared`, 2000/1024 × 1800 = 3516 against a core's 3600 (its weights are in the registry now: item 4).
   - The terms say the real request: "2000 MB" on the personal routes (hpc-bridge's own template sends `--mem=2000M`), "2 GB" on Delta's facility route (`MEPFacility.with_block_memory`, which the terms and the wire both read). A memory past hundredths of a GB is said as its MB (`resources.memory_words`).
   - Untouched: a memory asked, more cores (two cores already hold 2000 MB), whole nodes, an exported handoff (sent as written), every other facility, and jobs.
   - **Known limit — a flipped restart is honest, not seamless (review round 5).** A server restarted with the stewards flag flipped asks before a new block, names the earlier open block (which idles out), and does not take it over: the block memory differs. The memory follows the server's flag, so the same terms are another config — another user endpoint. The same, with stewards on, on an upgrade from 0.1.35, whose blocks asked no memory (with stewards off the wire is main's, so the old block is taken over as before). Rounds 3 and 4 pinned the earlier block's memory in the session's config to take it over byte for byte; each round found the pin read somewhere it had not been resolved (the question, a direct yes's size check, a reap, connect's terms), so round 5 removed it. Tests (`tests/test_steward_floors_r1.py`, both flip orders, Delta's facility and personal routes): the question names the earlier block; a direct yes asks first and sends nothing; the yes after it starts this server's own block, its question, wire and steward placement on this server's memory.
3. **The unit.** The floors are in the scheduler's MB (what `--mem` asks and its limit enforces), and the rule reads the exact MB a node holds (`stewards.node_memory_mb`: a stated memory as the MB it is asked as, `resources.mem_mb`; else the partition's default for its cores, `resources.default_memory_mb` — cores × DefMemPerCPU). It never reads the one-decimal GB the terms say a default in (`tenth_down`, rounded down so the words never claim more than a job holds): Delta's 1000 MB a core read 0.9 GB, under a 1.0 GB floor, so a one-core Delta job's steward had no process to carry it. "1 GB" counts 1000 MB: a site that gives 1 GB a core writes 1000 (Delta) or 1024 (Slurm's `1G`), and either is 1 GB to the rule; the 24 MB between them is under a third of the steward. A block reads the memory its wire sends (`Size.send_mem`), else the default exactly. The test-only knob (`HPC_BRIDGE_STEWARD_TEST_HOST_GB`) counts GB of 1000 MB, a job's floor only.
4. **Expanse's memory per core, and `shared`'s weights.** The registry knew none, so a job's memory there was unknown and counted as small. SDSC's Expanse user guide (Job Charge Considerations): "Each standard node core will be allocated 1 GB of memory, users should explicitly include the --mem directive to request additional memory". `shared` and `debug` (standard nodes) now say `mem_per_core_mb: 1000` — the reading never above what a core holds, whether SDSC counts 1000 or 1024; `compute` hands out whole nodes. TODO: a free `scontrol show partition shared debug` over the login shape would give the exact DefMemPerCPU, MaxMemPerCPU and `debug`'s sharing.
   - **Review round 3, C2:** with weights but no node memory, a whole node of `shared` (or a size the partition decides) could not be priced. `shared` now says `memory_gb: 243.3`: SDSC's "Max. available memory per compute node --mem = 249208M" (Job Charge Considerations), rounded down. Its whole node bills max(128 × 3600, 243.3 × 1800) = 460800 an hour, 128 SU: the cores outweigh any memory up to the ~256 GB installed, so the figure cannot understate it. (The free login-shape read was not possible: Expanse asks for its one-time code.) Priced is not startable: a whole node of `shared` is over its QOS cap (127 of 128 cores). The block path checks that cap (`resources.cores_cap`), but jobs' `whole_node` path does not, so `submit_job(whole_node=True)` there is priced and queues a job that never starts. That is on main too, and is a follow-up. The test prices a size the partition decides (round 6).
   - **Review round 2, F1 (confirmed):** saying memory adds no cores on Expanse dropped the only warning that memory bills there. `shared` now carries its billing weights, read live 2026-12-12 — `cpu: 3600`, `mem_gb: 1800`, `max_tres` (SDSC: "the number of cores or the fraction of the memory requested, whichever is larger") — so its terms quote SU and count a memory: one core and 16 GB is 8 SU an hour, never 1. With the weights, `max_mem_per_core_known: true` stays true there (the guide's example runs `--ntasks-per-node=8 --mem=40G` "using 8 cores and 40 GB of memory": memory bills, it never adds cores). `debug`'s node is not described, so it carries neither the weights (they could not price a block whose size the partition decides) nor the flag: its share stays not known, and its terms say so.
   - **Review round 1, finding 1 (confirmed):** with that figure, a block derived from a batch's rows (`sizing.derive_block`) held its defaulted memory to the cores' share in whole GB rounded DOWN — one row on Expanse's `shared` was 2 cores and 1 GB, under the 2000 MB its cores get by default, and a row using its ~1 GB was OOM-killed (Delta already did the same). Now a derived block never asks less than its cores' own default: where memory could add cores it is held to exactly their share, in MB; where the partition adds none (Delta) it is not held. A facility's template takes whole GB (`derive_block(…, whole_gb=True)`), so there it is still rounded down where memory could add cores — Anvil's facility route may get up to 1023 MB under the default — never under the rows' own memory ([[sizing]]).
   - **Review round 2, F5:** where memory bills by itself, summed (`billing` with `mem_gb`, no `max_tres`: DeltaAI, whose per-GPU default memory hpc-bridge does not model, so its seed keeps `max_tres` false), every GB a derived block asks bills — one row's quote had gone from 36.84 to 45.90 an hour. There it is held as before (the cores' share, whole GB, rounded down), so no derived block's quote moves anywhere in the registry: the reviewer's sweep over every seeded partition is a test (`test_the_reviewers_sweep_…`).
5. **The ALCF proxy, both routes (the user's calls, 2026-12-16).** Polaris and Crux say `node_exchange: proxy` with Aurora's `node_proxy` (`http://proxy.alcf.anl.gov:3128`) on the ENTRY's compute: Polaris's compute nodes reach nothing directly (A8), and A9's stewards worked through that proxy on Polaris's facility endpoint. Crux's own egress was not read.
   - **Review round 1, finding 3:** the two routes of one facility write ONE facility home's `counterpart.json` (`node_install.node_config`: an SSH route's profile, a facility endpoint's own fields), so with the proxy on the personal route alone the last install won. A compute node's reach is now a fact of the facility: `CatalogEntry.route("personal")` takes the entry's `node_proxy` / `node_exchange` (`NODE_REACH_KEYS`), and the curator refuses a personal value that differs (`personal_raw_problems`). Both routes write the same `counterpart.json`.
6. **A small facility block never builds the venv (review round 1, finding 4), and checks (round 2, F2).** With item 1, a one-core Anvil facility block (1896 MB) carries a steward, and the first lay-down on a facility home builds academy-py's venv INSIDE the block (~100–300 MB while it runs). Under `BUILD_MIN_MEM_MB` (4096, the first build's floor) a facility block gets a steward only where the home's venv is known ready (`stewards.home_ready`, `facility_builds_ok`) — else none, `why_none` **`small_install`**. A block of 4 GB or more (or whole nodes) may build it, as before. SSH routes build on the login node, never in a block.
   - **Known ready, and remembered (round 2, F2):** the first build left this as process memory only (`Local.landed`), and a small block never sent a lay-down, so the default facility blocks (Anvil's, Delta's) never got a steward in a fresh server. Now a `small_install` block sends ONE check-only lay-down once it answered (`stewards._check_home_soon` → `node_install.home_ready`: whether `venv/.ready` is there — nothing written, nothing built; sent at an idle moment and drained like a lay-down). Where it — or any lay-down — answers ready, the ledger says so for this endpoint and this build's node program (`steward_home`: endpoint, `shipped_sha`; since §17 `home_build`, the venv's tag too), and the next fresh placement on the endpoint carries a steward, in this server or a later one. A first small block on a fresh home still gets `small_install`, honestly; a new build checks again.
   - A session's blocks on the same terms keep its first block's decision while that block's record is open (one config, one user endpoint: `facility_send_key`); the steward comes with the next fresh placement — other terms, or after the record closed.
   - **Logged, not fixed (review round 3, P1):** a `steward_home` row is never cleared — a later lay-down answering `started`, or a check saying not ready (a home wiped or rebuilt), leaves it; a block then placed on it may find no venv (its steward waits, silent, and costs the payload nothing). Plausible, not seen; a new build checks again (`shipped_sha`).
   - The live check (`agentic/steward_live_check.py --route facility`) plans by the same rule (review round 3, P2): under `BUILD_MIN_MEM_MB` it refuses `--cores`, since the product places `small_install` unless the home is known ready, which a plan cannot know.
**The registry needs a re-ingest after merge** for installed clients to see the Expanse, Delta and ALCF fields.

What each one-core case gives now:

| Route, one core, no memory asked | Memory a node | Job (carries at 1000 MB) | Block (1456 MB) |
|---|---|---|---|
| Anvil `shared` / `debug`, personal | 1896 MB | carries | steward |
| Anvil `shared`, facility | 1896 MB | — | steward where the home's venv is known ready (a lay-down's or a check's answer, in the ledger), else `small_install` and a check |
| Delta GPU partitions, personal | 1000 MB; a block 2000 MB with stewards on | carries (was 0.9 GB: no) | steward (was `small`) |
| Delta GPU partitions, facility | a block 2 GB with stewards on | — | steward where the home's venv is known ready, else `small_install` and a check (was `small`) |
| Delta `cpu` | 1000 MB; a personal block 2000 MB | carries | steward on the personal route; `small` on the facility route (its 2 GB would bill more: none added) |
| Expanse `shared` | 1000 MB (from the guide); a block 2000 MB with stewards on | carries (was unknown: no) | steward (was `small`) |
| Expanse `debug` | 1000 MB (from the guide) | carries (was unknown: no) | `small` (its rate is not known, so no block memory) |

## 17. Addendum: hardening — the venv knows what it was built for, and a breaker on placement (2026-12-17)

Stewards stay on by default (since 0.1.36). A dependency-risk review found two failure modes; both are closed here (`tests/test_steward_hardening.py`, written failing first).

1. **Version skew on the node.** The venv's `.ready` marker was an empty `touch`: a release that bumped `node_install.ACADEMY` never rebuilt an existing facility home's venv, while `counterpart.py` is replaced whenever its hash changes — new node code on an old academy, a steward that crashes, and nothing heard. And academy's own dependencies floated on the node.
   - **The marker** now holds `node_install.venv_tag()`: the academy pin and the first 16 hex of the constraints' sha256 (`academy-py==1.0.0 <16 hex>`). The install builds the venv unless the marker holds exactly that; a missing marker, the empty one every earlier install left, another academy pin or another dependency set is built again from nothing (`rm -rf`, then the build), by a first build's rules: on SSH routes on the free login node (a placement meanwhile answers `installing`, as on a first install); on a facility endpoint by the lay-down's background build, which runs only where a build is allowed — a block under `BUILD_MIN_MEM_MB` builds nothing (`small_install`), so a skewed home costs no block anything new. Idempotent: a matching marker builds nothing and rewrites nothing.
   - **The constraints.** `src/hpc_bridge/node_constraints.txt` (package data; `node_install.constraints()`) pins academy-py and every package it needs, transitively, at the version `uv.lock` pins — what CI installs (`uv sync`) and tests. `scripts/node_constraints.py` generates it from the lock (`--check` to compare); a test regenerates it, so a `uv lock` that moves academy or a dependency of it fails until it is regenerated, and the install's pin must be the lock's. Each line carries the lock's Python floor (`python_full_version >= '3.11'`): the install asks uv for `>=3.10`, which the lock does not resolve for, so a 3.10 venv is unconstrained, as before. The install writes it (gzip-compressed in the command, as the shipped file) as `constraints.txt` beside the venv and builds with `-c` (uv's, or the worker's pip on a node with no uv). ASCII only: pip reads it in the node's locale.
   - **Who reads the marker.** The install itself (shell); `node_install.home_ready(rel, tag)` (the small block's check-only task) and `counterpart.lay_down(…, tag)` (its `ready`), both sent as source with the server's tag, say ready only for this tag; and the ledger's `steward_home` is keyed by `stewards.home_build()` (the node program's sha256 and the tag), so a new academy or dependency set is checked again rather than taken as ready by a small block. The `stewards_pbs_mep` fake-cluster profile's boot build writes the same constraints and marker.
   - **Known limit.** A rebuild replaces the venv under any steward process still running from the old one (as a first install's `rm -rf` always could): that steward may stop at its next lazy import and go silent — `silent`, never `down`; the next job's steward starts on the new venv. Rare: once per academy or dependency change per facility home.
2. **A breaker on placement.** In an exchange outage every placement spent up to its budget on a mailbox the exchange never made, so every submit and block waited. Per process (`stewards.Local`), in one place (`_breaker_open`, `_breaker_note`): after `BREAKER_FAILURES` (3) placements in a row whose mailbox the exchange did not make (`mailbox`), placements are skipped for `BREAKER_COOL_S` (10 min) — `why_none` **`exchange_unavailable`**, answered at once after the cheap rules (`unreachable`, `not_rendered`, `small`, `small_install` keep their own reason), with no token refresh, install, credential write or exchange call. The job or block goes ahead with no steward, as for any other reason (a steward is never needed for correctness). After the cool-down the next placement tries again: a mailbox made closes the breaker; a failure opens it for another cool-down at once (while the exchange stays down, one placement in each cool-down tries it). Only the exchange counts: a placement that answers before it counts nothing either way. The reason is said once, where `why_none` already surfaces — the dashboard's no-steward words (`telemetry._NO_STEWARD`).

## See also
[[Job stewards]] (the evidence: A0–A9) · [[Agent swarms]] (§10, the counterpart) · [[counterpart]] · [[exchange]] · [[jobs]] · [[pool]] (`StopChannel`) · [[ledger]] · [[earlier]] · [[warmth]] · [[login]] · [[Facility catalog]] · [[Batch and swarm execution]] (phase 3b)
