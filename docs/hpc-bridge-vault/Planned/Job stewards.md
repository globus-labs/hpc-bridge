# Job stewards: the spikes

> [!abstract] In one line
> A **steward** is a tiny Academy agent (academy-py 1.0.0) that every job or block hpc-bridge writes starts in the background, never as a Globus Compute task. It gives a control channel per job through an Academy exchange: events (`started`, `heartbeat`, `exit`, `ending`) to one collector mailbox of ours, and the actions `status()`, `checkpoint()` and `end()` (scancel/qdel of its own job only). It is meant to become the second `StopChannel` ([[work_queue|pool]]) for campaign pools on facility endpoints (phase 3b of [[Batch and swarm execution]]). This note holds the spike evidence: A0, A1, A3 and A4 (recovered, run earlier), and A2 and A5–A7 (Tier 1, fake clusters, 2026-12-01), then what they decide for phase 3b. A8 (compute-node egress) and A9 (Polaris end to end) ran on 2026-12-02 (Tier 2, "A8 and A9: Polaris" below).

> [!note] The design (2026-12-13)
> What the builders follow is [[Stewards]]: the steward as the second role of the one node program, behind one flag, a mailbox per record (no collector process), two ledger tables, the liveness rule, the injection points per mode, the token, `StewardChannel`, and the PR plan. This note stays the evidence.

_Tier 1 ran on fake clusters of its own: compose projects `hpcb-steward` (profile `default`, SSH on 2262) and, for A6 and A7, `hpcb-steward-pbs` (profile `pbs`, 2264), from the local images only (no build, no pull). The exchange (`python -m academy.exchange.cloud`, auth OFF, Python backend; for A7 the same app with a tap) and the collector ran as containers: on the Slurm stack's network for A2 and A5, on a network of their own with the exchange published on 127.0.0.1 only for A6 and A7. Only academy-py 1.0.0 and its dependencies were downloaded. No Globus Compute, no Globus Auth, no model, nothing billed; the `hpcb-fake` stack was never touched. Every timestamp below was taken inside the Docker VM (the job, the steward, the collector, the controller). Scripts and runbook: `spikes/steward/` (`RUNBOOK.md`); the raw results were kept outside the repo._

## Summary

| Spike | Outcome | One line |
|---|---|---|
| **A0** | **PASS** | academy-py 1.0.0 co-installs with globus-compute 4.18 on Python 3.11–3.13; the steward lives in its own small venv |
| **A1** | **PASS** | Academy defaults to pickle and unpickles arguments BEFORE the action runs; `RuntimeConfig(allowed_deserializers={JSON})` refuses a pickled call first. Stewards and the collector are JSON-only |
| **A2** | **PASS** | Registered and reporting 0.25 s after the job script starts; `status()` 1–7 ms; `end()` → job gone in 0.23–0.34 s; `ending` arrives within milliseconds on `scancel` and on walltime, and the collector agrees with `sacct` in every case. A killed node is silent; its mailbox is an orphan until we close it |
| **A3** | **PASS** | A `worker_init` steward takes no worker, starts no block, and the block idle-releases on time. Control: a never-returning Compute task at walltime made parsl start an unconfirmed replacement about 60 s later, so a steward is never a Compute task |
| **A4** | **done** (fake `pbs_mep`) | `end()` is a free, fast cancel, but a queued or in-flight task makes a replacement block within 22–56 s. The `worker_init` snippet must survive `; ` concatenation and end with `& :` |
| **A5** | **PASS** | One Python-backend exchange and one collector carry 5,000 stewards: registered in 8–13 s; at a 30 s push the exchange runs at 16 % and the collector at 10 % of a core; all 5,000 `ending` events within 3.6 s of a `scancel`. Exchange memory grows by about 57 KB per steward and is never returned. A steward process costs 77–80 MB; each extra steward in it about 0.09 MB. An array of 500 took +0.4 % with a steward per task |
| **A6** | **PASS** | Fake Slurm and fake PBS, one exchange reached only through the host's port, one collector: one view, events tagged by facility. Cutting PBS off left Slurm's heartbeats and bounded pulls untouched; a serial pull stalled 90 s. After a network cut Academy's own heartbeat task stayed dead (a working steward reads `INACTIVE`); push heartbeats recovered |
| **A7** | **PASS** (plumbing, dummy credentials) | A 0600 file in the facility home: found in no script, `scontrol`/`qstat -f` output, spool, `/proc`, log or endpoint config. Rotation by rewriting the file works through the 403, with no restart; without it the steward dies and the job runs on. A 48 h token does not cover a 168 h envelope alone. Controls: an env var leaks to `qstat -f` for every user, an argument to `ps` |
| **A8** | **PASS** (Polaris) | Compute nodes have no direct egress; through ALCF's proxy (`http://proxy.alcf.anl.gov:3128`) they reach the hosted exchange and PyPI. The proxy variables go on the steward only, never the workers |
| **A9** | **PASS** (Polaris, 0.096 node-hours) | Hosted exchange under Globus auth; the token reached the node only in a Compute task's payload, 0600 in a 0700 directory, and leaked nowhere. Four workers pinned to `CUDA_VISIBLE_DEVICES` 0–3. `status()` 50–125 ms from the lead's laptop. `end()` with nothing queued: job gone in 15–21 s, no relaunch; with a task queued: a relaunch 67 s later, which ran it; the user endpoint exited 324 s after the last result |

## The straw man

As tested (`spikes/steward/steward.py`):
- **Started** by one line of the job script, before the payload, as a background child of the batch shell (`… & __hpcb_sw=$!`). Its venv and code live in the facility home (`~/.hpc-bridge/steward/`), its exchange URL and the collector's id in `steward.json` beside them.
- **Identity:** facility, scheduler, job id (`SLURM_JOB_ID` / `PBS_JOBID`), array task, the ledger id passed in, and the end time (`SLURM_JOB_END_TIME`; on PBS `stime` + walltime, S8).
- **Registers one agent mailbox** through a user client (academy's public route; the user mailbox it opens is closed again), then runs the agent with `RuntimeConfig(allowed_deserializers={JSON}, default_serializer=JSON)`.
- **Events** go to the collector agent as a JSON `event(ev)` action (so each is acknowledged): `started` (with its start-up timings), `heartbeat` every `hb_s`, `exit` with the payload's exit code (job.sh writes `exit_code` beside itself, as `sched_jobs.job_script` already does; the steward reads it), `ending` on SIGTERM, with a reason: `end()` if it cancelled itself, `walltime` if the signal came at or after the end time, else `signal`.
- **Actions:** `status()`; `checkpoint(sig)` sends one of a fixed set of signals to the payload (the batch shell's other children: no change to how job.sh runs the payload); `end()` answers, then runs `scancel <own id>` 0.2 s later (`qdel` on PBS).
- **Never** submits work, launches agents, holds Globus Compute credentials or runs a model.

## A2: a steward in a job we write

**Method.** `spikes/steward/a2.py`, on the `default` profile. Each case writes a `submit_job`-shaped `job.sh` (sched_jobs.job_script's body: `__hpcb_dir`, `__hpcb_task`, the payload base64, `exit_code` written beside the script) plus the steward line, submits it as the pool user with `sbatch --parsable`, and reads the collector's events, `squeue` (polled every 0.1 s on the controller), `sacct`, the exchange's view of the mailbox (`status` and heartbeat age) and the node's process table. Push heartbeat 10 s; Academy's own exchange heartbeat at its default 30 s (a mailbox is `INACTIVE` after 3 missed). Cases: `normal` (`sleep 15; exit 3`, five runs), `end` (a payload trapping USR1: `checkpoint`, then `end()`), `scancel`, `walltime` (`--time=1`), `kill` (`docker kill` of the node), `noexchange` (`steward.json` pointing at an address that never answers) and `footprint`.

**Evidence.**

| Measure | Result |
|---|---|
| Job script start → `started` received | **0.23–0.27 s** warm (Python start 0.01 s, imports 0.21–0.24 s, registration 4–12 ms, runtime 1–2 ms); **0.88 s** on the first job after the venv was built (imports 0.84 s, cold page cache). Slurm's StartTime → `started` received: 0.25–0.29 s (0.90 s cold) |
| Event fan-in (`t_recv` − `t_sent`) | 2–9 ms (`started`, heartbeats) |
| `status()` round trip, from a fresh client | first call 3–15 ms; the next nine, median **1.2–6.6 ms** across five runs |
| `exit` event | rc 3 reported; received 0.4–0.5 s after sacct's End (1 s resolution); sacct `FAILED 3:0`. Mailbox `TERMINATED` after |
| `checkpoint("USR1")` | answered in 4–7 ms; the payload's trap wrote its marker 0.8–0.9 s later (bash runs a trap after the current `sleep 1`) |
| `end()` | answered in 2.7–3.4 ms; job left `RUNNING` 0.23–0.26 s after the call, gone from `squeue` 0.25–0.34 s; `ending` (reason `end()`) received 0.21 s after the call; sacct `CANCELLED by 2000` |
| user's `scancel` | `ending` (reason `signal`) received **5–7 ms** after the scancel (KillWait is 30 s); job gone 0.04–0.07 s; sacct `CANCELLED` |
| walltime (`--time=1`) | SIGTERM 1.0–5.0 s after `SLURM_JOB_END_TIME` (slurmctld's periodic check); `ending` (reason `walltime`) 2–7 ms after it; sacct `TIMEOUT` |
| `docker kill` of the node (two runs) | the last event 0.1–0.2 s before the kill, then silence. The exchange showed the mailbox `ACTIVE` until **82–84 s** after the kill, then `INACTIVE` (3 × 30 s since its last heartbeat); a 10 s push heartbeat shows the silence after 30 s. **Slurm still said `RUNNING` 7 min after the kill** (node `alloc*`, not responding, at 173–178 s; never `DOWN` in the window, SlurmdTimeout 300 s). `status()` to the dead steward never answered (cut at 5 s by the caller). The mailbox stayed an orphan (`INACTIVE`, never closed) until we terminated it (3–4 ms) |
| exchange unreachable | the payload started at once; the job ran 3.0 s (`sleep 2`): job.sh waits only for a steward that registered. Before that rule, the same job ran 18 s (job.sh's 15 s wait) |
| steward outliving its job | before the fix, a steward still connecting outlived its job by 13 s: reparented to init, `proctrack/linuxproc` lost it. With `PR_SET_PDEATHSIG` none was left 1 s after any job |
| Footprint on the node | one process: **79–80 MB RSS** (VSZ 391 MB), 5 threads, 9 fds, 4 TCP connections to the exchange |
| Collector vs scheduler | agreed in every case: `exit` rc 3 / `FAILED 3:0`; `end()` / `CANCELLED`; `signal` / `CANCELLED`; `walltime` / `TIMEOUT`. No steward process left on a node after any job |

**Outcome.** PASS: the `ending` event arrives on `scancel` and on walltime, well inside KillWait, and the collector and the scheduler agree.

**What it decides.**
- **The job script's steward rules.** One background line before the payload (it survives `; ` concatenation); the steward dies with the job script (`PR_SET_PDEATHSIG`; a scheduler's process tracking is not enough); job.sh waits for its exit report only if the steward registered (it writes `steward.up` beside the script), and never more than 15 s. So an exchange that is down costs a job nothing.
- **Silence decides nothing.** A dead node's steward goes silent within a heartbeat or two, while the scheduler still calls the job `RUNNING` minutes later. Silence is a reason to look (the ledger and the scheduler stay the record), never a `down`, as the straw man says.
- **Every call the collector makes is bounded.** Academy's `Handle.action` has no timeout of its own: a call to a dead steward waits forever.
- **Orphan mailboxes are ours to close.** The Python backend never expires a mailbox; one whose steward died stays `INACTIVE` until the collector terminates it (cheap). `discover()` skips only terminated mailboxes, so it lists orphans too: discovery is not liveness.
- **Three liveness sources, not two:** our push heartbeat, a `status()` pull, and the exchange's own heartbeat (each agent client posts one every 30 s by default; one GET per mailbox reads its age). A5 compares their cost.
- **Per-process cost is real.** 80 MB per steward process is fine for one job, but an array of many small tasks on one node pays it per task. A5 measures stewards per process and the array.
- **For the product (not changed here):** `sched_jobs.job_script` would carry the steward line and the registered-only wait; the steward's venv and `steward.json` would be laid down with the endpoint venv on the facility home; the collector needs a per-call timeout and an orphan sweep.

**Academy 1.0.0 notes.** Registration through a user client opens and closes an extra user mailbox per steward (the Python backend keeps every closed mailbox as a gravestone, so memory only grows: A5). A client closing with its heartbeat POST in flight logs a `CancelledError` traceback at ERROR (`academy.exchange.cloud.client`): noise, silenced in the spike scripts. `HttpExchangeTransport.new`'s first POST has no retry; a steward that cannot reach the exchange fails after the 30 s connect timeout.

## A5: many stewards, one exchange, one collector

**Method.** `spikes/steward/a5.py`, same stack. N = 100, 1,000 and 5,000 stewards in ONE job on one node, packed as P processes × K stewards (`steward.py --count K`: 1×100, 10×100, 50×100). Each steward is its own client to the exchange: its own HTTP session, listener and heartbeat. So the exchange sees N clients, whatever the packing. 5,000 separate interpreters would need about 400 GB, so the node cost is reported per process plus a marginal cost per extra steward. Each run restarted the exchange and the collector first, because the Python backend never frees a mailbox. Academy's own exchange heartbeat ran at its default 30 s throughout. Modes:
- `push10` and `push30`: a push heartbeat every 10 or 30 s; the run ends with a `scancel`, so every steward sends `ending` at once.
- `pull`: no push heartbeat; `status()` to every steward at concurrency N, 200 and 50, each call bounded at 10 s; the run ends with `kill -9` of every steward process, leaving N orphans to close.

Each window was 90 s. Plus an array of 500 one-steward tasks (`sleep 5`, 8 slots), and the same array without stewards. Redis was not tried: no Redis image is local.

**Evidence.**

| | N = 100 | N = 1,000 | N = 5,000 |
|---|---|---|---|
| All registered, from the job's start | 0.45 s | 2.7–3.0 s | 8.2–13.3 s (380–610 a second) |
| Exchange RSS (90 MB idle) | 95–97 MB | 142 MB | 372–377 MB: **about 57 KB per steward, never returned** |
| Exchange CPU, no push heartbeat (Academy's 30 s heartbeat and listener reopens only) | 0.3 % | 1.7 % | 10.8 % |
| Exchange CPU, push every 30 s / 10 s | — / 0.5 % | — / 5.9 % | 15.7 % / 30.8 % |
| Collector CPU, push every 30 s / 10 s | — / 0.6 % | — / 7.0 % | 10.2 % / 33.7 % (about 0.65 ms per event) |
| Push fan-in p50 / p99 (10 s; 30 s at 5,000) | 11 / 37 ms | 8 / 132 ms | 28 / 682 ms; 32 / 1,163 ms at 30 s (the heartbeats bunch: they started together) |
| Heartbeats received vs expected | 900 / 908 | 9,347 / 9,135 | 45,604 / 45,632 |
| Pull: `status()` to all, concurrency 50–200 | 53–102 ms | 0.37–0.40 s | 2.5–2.6 s; 3.3–4.5 s unbounded. No failures |
| Pull cost per sweep: exchange / puller CPU | 0.03 / 0.04 s | 0.3 / 0.37 s | 2.2–3.3 / 2.0–2.4 s |
| The exchange's heartbeat read: one GET per mailbox | 40 ms | 0.21–0.27 s | 0.9–1.5 s; 1.0–1.5 s of client CPU |
| `discover()` | 1.4–6 ms | 4–8 ms | 13–25 ms |
| `ending` after `scancel`: all within KillWait? | yes: p99 0.05 s | yes: p99 0.52 s | yes: p99 2.8–3.6 s, max 3.6 s |
| `kill -9` of every process: orphans | `discover()` still lists 100; closed in 40 ms | lists 1,000; closed in 0.22 s | lists 5,000; closed in 0.9 s. RSS unchanged after |

**The node.** One steward process costs **77–80 MB RSS**, 5 threads and 9 fds. One process of 10 stewards costs 78.6 MB, and one of 100 costs 86–88 MB, 23 threads and about 306 fds. So each extra steward in a process costs **about 0.09 MB** and 3 fds. A process starts in 0.21–0.31 s of CPU (imports). At 5,000 stewards, all 50 processes together used 43 % of one core with no push heartbeat and 65 % with a 10 s one: about 1 % of a core per process of 100.

**The array of 500.** It took 379.6 s with a steward in every task and 378.2 s without (+0.4 %). Each task ran 5.18 s on average instead of 5.05 s (+0.13 s). All 500 tasks reported `started` (0.25 s p50, 0.46 s p99 after the task began) and `exit` rc 0. No steward was left on a node; the exchange grew 2 MB.

**What one steward per job costs.** At 80 MB per process:
- A whole-node or multi-core job: noise (0.03 % of a 256 GB node).
- A one-core task with about 2 GB per core (Anvil's 256 GB over 128 cores): **4 % of its memory**, charged to the job's own memory limit where the scheduler enforces one.
- A node packed with 128 one-core array tasks: **about 10 GB resident**.

The same 128 tasks served by one process of 128 stewards would use about 90 MB.

**Outcome.** One Python-backend exchange and one collector carry 5,000 stewards. At the 30 s push, the exchange runs at 16 % of a core and the collector at 10 %. The `ending` burst of 5,000 lands within 3.6 s. Memory grows by about 57 KB per steward ever registered and is never returned.

## A6: two facilities, one exchange

**Method.** `spikes/steward/a6.py`.
- **The facilities:** fake Slurm (`hpcb-steward`, 2262) and fake OpenPBS (`hpcb-steward-pbs`, 2264, Python 3.10; academy-py 1.0.0 installed from PyPI wheels and the steward ran unchanged).
- **The exchange and the collector** ran on a network of their own, `hpcb-steward_ours`. The exchange was published on 127.0.0.1:18700 only, and every steward used `http://host.docker.internal:18700`: the `host_forward` path.
- **The jobs:** three long jobs and one short one (`exit 4` on Slurm, `exit 5` on PBS) per facility; push heartbeat 10 s.
- **The cuts:** PBS's two compute nodes were cut off for 110 s, twice, then given 90 s to recover:
  - `docker pause` (frozen processes, connections left open);
  - `docker network disconnect` (no network at all).
- **During each cut:** a concurrent pull of all six stewards, each call bounded at 5 s, and a serial pull (one call at a time, PBS first, 30 s allowed per call), plus the exchange's view of every mailbox every 15 s.

**Evidence.**
- **Outside path only.** Neither facility's nodes could resolve `exchange`; both reached the published port. Every steward connection reached the exchange from its own network's gateway (172.23.0.1), and none from either facility's address range (172.21/172.22).
- **One view.** The collector's view held eight rows, keyed `fake-slurm/<job>` and `fake-pbs/<job>.pbsserver`, with every event tagged by facility. The two exits arrived as `fake-slurm` rc 4 and `fake-pbs` rc 5. A `scancel` or `qdel` of the long jobs gave `ending` 0.06 s (Slurm) and 0.16 s (PBS) later.

| During a 110 s cut of PBS | `docker pause` | network disconnect |
|---|---|---|
| Slurm heartbeats received | 39 of 39, fan-in p50 6.1 ms (6.8 ms before) | 39 of 39, p50 5.8 ms |
| PBS heartbeats received | 0 of 39 | 0 of 39 |
| Concurrent pull, each call bounded at 5 s | Slurm answered in 8 ms; PBS timed out; the sweep took 5.0 s | the same: 5.0 s |
| Serial pull, PBS first, 30 s a call | **90 s before the first Slurm answer** | 90 s |
| The exchange's view | PBS `INACTIVE` from about 99 s; Slurm `ACTIVE` throughout | the same |
| 90 s after the cut ends | PBS heartbeats 18 of 18; mailboxes `ACTIVE`; pull 6/6 | PBS heartbeats 9 of 18; pull 6/6; **mailboxes still `INACTIVE`** |

**What the network cut did to a steward** (from its log):
- **Academy's own exchange heartbeat task died** 10 s into the cut, on a DNS failure, and was never restarted. Academy 1.0.0 only logs a failed background task unless `ACADEMY_DEBUG` is set. So a steward that works again reads `INACTIVE` for the rest of its life.
- **Its push heartbeats reached the collector again** 5 s after the network returned. But for about 80 s their acknowledgements did not come back: the steward's listener had not recovered, so the steward logged timeouts for events the collector had received. The listener reconnected 83 s after the network returned; queued `status()` calls were then answered, to a client that had gone.
- **The steward survived,** and reported `ending` on `qdel`. The PBS jobs ran throughout.

**Outcome.** PASS: one exchange and one collector give one view of both facilities, with events tagged by facility, and cutting one facility off does not stall the other, provided every call is bounded and calls run concurrently. A serial, long-timeout pull stalls on the first dead steward.

## A7: the credential on the node

**Method.** `spikes/steward/a7.py`, both stacks. The exchange was `exchange_tap.py`: Academy's own app, auth OFF, plus one middleware. The middleware records a 12-hex hash of each request's `Authorization` header (never the header itself) and answers 403 "Token expired or revoked." (the exchange's own answer) to a hash on its revoked list, which simulates expiry. Every credential was a random dummy made by the script; no Globus token was obtained or read. The credential is written over the login channel (`docker exec` as the user stands in for SSH; the value goes by stdin) to `~/.hpc-bridge/steward/credential`. The steward reads it, refuses a file anyone else can read, sends it as `Authorization: Bearer …`, and re-reads it when it changes. Searches ran `grep -F` with the value passed by stdin; `/proc/<pid>/environ` was read as its owner, because root in a container has no ptrace rights over another uid.

**Evidence.**
- **(a) A loose file is refused.** With mode 0644, the steward logged a refusal and ran without a credential; the tap never saw that value.
- **(a) A 0600 file.** The file was 0600 in a 0700 directory, and another user of the facility could not read it. The tap saw it on the steward's requests (9 on Slurm, 8 on PBS). The dummy was found in **none** of these places:
  - Slurm: `job.sh`; `scontrol show job -dd` (as the user and as another user); `scontrol write batch_script`; `sacct --env-vars`; slurmctld's state directory; slurmd's spool on the node; `slurm-*.out`.
  - PBS: `job.sh`; `qstat -f` (as the user and as another user); the server's and the moms' spools.
  - The steward's process: its `/proc` cmdline and environ; another user's `ps` on the node.
  - Our side: the steward's log, the collector's events, the exchange's and the collector's container logs, the tap's log.
  - The steward line itself, the same line a `worker_init` carries, so nothing goes into an endpoint config: it names a path, never a value.
- **The controls: the same kind of dummy, carried the ways the file avoids.**
  - As an environment variable at `sbatch`: it was in slurmctld's stored job environment (root on the controller) and in the job's processes.
  - As an environment variable at `qsub -v`: **any user could read it with `qstat -f`**, because `query_other_jobs = True` here, as at many sites.
  - As a command-line argument: another user saw it in `ps`.
- **(b) Rotation works without a restart.** A new value was written to the file, and the old one revoked 5 s later. The steward's next request was refused once (403); its transport reopened its session with the re-read header; the new value was on every request from 1.5–1.7 s after the revoke. Events kept flowing and the mailbox stayed `ACTIVE`.
- **(b) With no rotation, the steward dies.** Revoking the value with no new one in the file ended the steward at its next request. Its runtime raised `ForbiddenError` and the process exited (16 refused requests). Its mailbox was left `INACTIVE`, not closed (the close was refused too), and the job kept `RUNNING`. That is silence, never `down`.

**Lifetimes against an envelope (deadline ≤ 168 h).**

| Credential in the 0600 file | Lifetime | Covers 168 h? | What it takes |
|---|---|---|---|
| (b) an access token for the exchange's scope only | 48 h | **No**, not alone | Rewrite the file within every 48 h: free over the login shape on SSH; the steward picks it up at its next 403. A 168 h envelope needs at least 3 rotations. A job queued past the token's life starts a steward that fails at once (silence, the job unharmed) |
| (c) `GlobusExchangeFactory`: per-agent refresh tokens | refresh tokens last while used | Yes | Desk check only. Each steward gets its own Globus Auth client (a hybrid confidential client in a project the launcher administers), a client secret, and a scope that depends on the exchange's. The launcher logs in to consent to each new scope (`register_agents` batches them into one login), and must log in again (`prompt=login`) whenever its last login is over 30 minutes old. The agent trades the delegated token (48 h) for a refresh token, so either the registration is used within 48 h or the collector, which holds the secret too, makes that trade at submit. On the node: a client secret and a refresh token, long-lived, so a stolen file is worth more; one Auth client per steward to clean up |

Under Globus auth the exchange's mailbox owner is the token's identity (`username`). A steward holding a token for the user's own identity is in the same mailboxes as the collector, and **anyone holding that file can call `end()` on every steward**: the user's own power over their jobs, now held in a file. So the file carries the exchange's scope only, never the user's Compute or Transfer tokens.

## A8 and A9: Polaris (Tier 2, 2026-12-02)

_Run by the lead with `spikes/steward/tier2/a9.py` (user-approved: the user's ALCF project, `debug`, one node, 15 minutes per block, at most 4 jobs, a hard stop at 1.0 node-hours; ALCF IRI watched every block, and only jobs absent from the baseline could be cancelled). The steward ran from its own venv in `~/.hpcb-steward` on Polaris home, started by the block's `worker_init`, against Academy's hosted exchange (`https://exchange.academy-agents.org/v1`, Globus auth, the user's own sign-in, scope `academy_exchange`). The user chose to send the exchange token in a Compute task's payload: `put_token` wrote it 0600 into a 0700 directory and returned only the modes and a match flag; the runner scrubbed every record. Spend: 4 jobs, 0.096 node-hours (observed, conservative). Debug-queue waits were 4–17 minutes._

| Block | Job(s) | What it showed |
|---|---|---|
| 1, no steward | 7909051 | **A8:** direct egress fails (`curl` rc 7) for the exchange and for PyPI; through ALCF's proxy both work. The steward's venv (academy-py 1.0.0 from PyPI through the proxy) and the token file (0600, 0700 directory) in place; a client on the node reached the exchange (about 2.7 s, first connection) |
| 2, a pinned pool | 7909081 | The steward registered 17 s after the job started (fan-in 15–143 ms). Four workers, `available_accelerators: 4`: `CUDA_VISIBLE_DEVICES` 0, 1, 2, 3, one per worker (**the live proof of per-GPU pinning**). A leak scan of 30 places on the node found no token; the proxy variables were on the steward only. `status()` from the lead's laptop: 57–124 ms. `end()` (qdel) with nothing queued: the job was gone 21 s later and **nothing relaunched** in 3 minutes |
| 3, A4 on the real endpoint | 7909285 → 7909355 | `end()` with one task running and one queued: the job was gone in 31 s and **a relaunch appeared 67 s later** (it then waited 14 minutes in the queue); the running task failed (`TaskExecutionFailed`), the queued one ran on the relaunch and removed the token file. A second `end()` with nothing queued: gone in 15.6 s, no relaunch in 3 minutes. The user endpoint exited 324 s after the last result |

**What it confirms for phase 3b:**
- A steward per block works on a facility endpoint with zero SSH: egress through the facility's proxy, the credential by a Compute task into a 0600 file, and `end()` as the free cancel.
- The stop order on a facility endpoint is **drain, then `end()`**: an `end()` while work is queued buys a relaunch (S6 and A4 agree, now on Polaris with the steward's own qdel).
- `available_accelerators` pins one GPU per worker on Polaris, so pinned pools need no launcher of their own.
- Every `status()` stays bounded; the hosted exchange answered within 50–125 ms from a laptop.

## What this decides for phase 3b

- **Beyond 3b:** [[Agent swarms]] generalises the steward into a stateful counterpart per node, which runs a swarm agent's commands and holds a lease and a dead-man switch (2026-12-02).
- **Push for events; push heartbeats for liveness, every 30 s; pull only on demand.**
  - `started`, `exit` and `ending` are pushed: one to three per job.
  - Liveness comes from a push heartbeat every 30 s. At 5,000 stewards that costs the exchange 16 % and the collector 10 % of a core (A5); at 1,000 it is noise. Each push is a fresh request, so it recovers on its own after a network cut (A6).
  - The exchange's own heartbeat (one GET per mailbox: 5,000 in about 1 s) is a cross-check only. Academy 1.0.0's heartbeat task dies on the first network error and never restarts, so a working steward can read `INACTIVE` forever (A6).
  - `status()` is pulled only when a stop needs evidence or a row has gone silent. It runs concurrently (50–200 at a time; 5,000 in 2.5 s), never serially.
- **The liveness rule.**
  - Silence (3 missed heartbeats), `INACTIVE` or a failed call means **look at the scheduler**, never `down`. A dead node's job stayed `RUNNING` for 7 minutes (A2); a revoked credential left a live job with a silent steward (A7).
  - `discover()` lists orphans, so it is not liveness. The collector keeps each steward's id from its `started` event (in the ledger).
  - Every call is bounded: `Handle.action` has no timeout of its own, and a serial pull stalls 90 s on three dead stewards (A6).
  - Events are deduplicated by (agent, seq), because acknowledgements can be lost while the event arrived (A6).
  - The collector closes a mailbox once the scheduler says its job ended (5,000 in 0.9 s, A5). The Python backend keeps every mailbox (about 57 KB each) until the exchange restarts.
- **Footprint: every pool block, and every job except small ones.**
  - A steward process costs 77–80 MB and starts in about 0.25 s; each extra steward in the same process costs about 0.09 MB (A5).
  - So a steward belongs in every pool block and every `submit_job` job of a node, or of a slice with several GB.
  - It does not belong in each task of an array, or in a one-core slice of about 2 GB, where 80 MB is 4 % of the task's memory, charged to its limit. A node packed with 128 such tasks would carry 10 GB of stewards. Those keep the scheduler as their only channel until a shared per-node steward process exists (one process of 128 stewards: about 90 MB).
  - The added time per task is +0.13 s (A5's array).
- **The credential path: a 0600 file, never anything else.**
  - The file is `~/.hpc-bridge/steward/credential` in the facility home (directory 0700), written over the login shape.
  - It is never an environment variable, an argument, or part of the script or an endpoint config (A7's controls show each of those leaks).
  - It holds an access token for the exchange's scope only, rewritten within every 48 h for the envelope's life (≤ 168 h); the steward picks the new one up at its next 403, with no restart.
  - On a facility endpoint there is no free login shape. The file needs a confirmed task, or a `rotate(token)` action over the exchange itself; the exchange already sees every bearer token, but this option is untested.
  - (c)'s refresh tokens are not for 3b: an Auth client and a secret per steward, minted with a consent at submit.
- **Product changes in `src/` (written down, not made):**
  - **`sched_jobs.job_script`:** the steward line before the payload, and the wait only for a steward that registered (`steward.up`) after it.
  - **The SSH user-endpoint template and a facility endpoint's `worker_init`:** the A3/A4 snippet for pool blocks (it survives `; `, ends with `& :`), only where the template renders it.
  - **`facility/endpoint_venv.py`, `facility/remote.py`:** lay down the steward's own venv (academy-py only), `steward.py`, `steward.json` and the credential over the login shape, as the endpoint venv is.
  - **`pool.py`:** a `StewardChannel` behind `StopChannel`.
    - `end`: drain first, then `end()` per block. A queued task makes a replacement block (A4).
    - `listing`: the scheduler joined with the collector's view, never silence alone.
  - **A collector:** in the server process now, in D1's daemon later. JSON-only `RuntimeConfig`; bounded concurrent calls; dedup by (agent, seq); the orphan sweep; a ledger table for steward ids (a schema change).
  - **A new runtime dependency:** academy-py in hpc-bridge's own environment (A0: it co-installs).
  - **The steward itself, as a shipped file:** `PR_SET_PDEATHSIG`; `steward.up`; refuse a credential others can read; re-read it on change; supervise Academy's heartbeat task and listener, and register again after they fail.
  - **Upstream (Academy), worth asking for:**
    - the heartbeat task survives transient errors;
    - a default timeout on `Handle.action`;
    - self-registration without a user mailbox;
    - mailbox expiry in the Python backend;
    - no ERROR traceback when a client closes.

## See also
[[Stewards]] (the design) · [[Batch and swarm execution]] (phase 3b) · [[work_queue|pool]] (`StopChannel`; now [[pool_backend]] `PoolBackend`'s `end` and `listing`) · [[jobs]] (job.sh) · [[Batch spikes 2026-10-30]] · [[Batch spikes Polaris 2026-11-30]]
