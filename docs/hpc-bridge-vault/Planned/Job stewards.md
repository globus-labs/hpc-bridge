# Job stewards: the spikes

> [!abstract] In one line
> A **steward** is a tiny Academy agent (academy-py 1.0.0) that every job or block hpc-bridge writes starts in the background, never as a Globus Compute task. It gives a control channel per job through an Academy exchange: events (`started`, `heartbeat`, `exit`, `ending`) to one collector mailbox of ours, and the actions `status()`, `checkpoint()` and `end()` (scancel/qdel of its own job only). It is meant to become the second `StopChannel` ([[pool]]) for campaign pools on facility endpoints (phase 3b of [[Batch and swarm execution]]). This note holds the spike evidence: A0, A1, A3 and A4 (recovered, run earlier), A2 (2026-12-01); A5–A7 follow.

_Tier 1 ran on a fake cluster of its own: compose project `hpcb-steward` (profile `default`, SSH on 2262), from the local images only (no build, no pull). The exchange (`python -m academy.exchange.cloud`, auth OFF, Python backend) and the collector ran as containers on that stack's network. No Globus Compute, no Globus Auth, no model, nothing billed; the `hpcb-fake` stack was never touched. Every timestamp below was taken inside the Docker VM (the job, the steward, the collector, the controller). Scripts and runbook: `spikes/steward/` (`RUNBOOK.md`); the raw results were kept outside the repo._

## Summary

| Spike | Outcome | One line |
|---|---|---|
| **A0** | **PASS** | academy-py 1.0.0 co-installs with globus-compute 4.18 on Python 3.11–3.13; the steward lives in its own small venv |
| **A1** | **PASS** | Academy defaults to pickle and unpickles arguments BEFORE the action runs; `RuntimeConfig(allowed_deserializers={JSON})` refuses a pickled call first. Stewards and the collector are JSON-only |
| **A2** | **PASS** | Registered and reporting 0.25 s after the job script starts; `status()` 1–7 ms; `end()` → job gone in 0.23–0.34 s; `ending` arrives within milliseconds on `scancel` and on walltime, and the collector agrees with `sacct` in every case. A killed node is silent; its mailbox is an orphan until we close it |
| **A3** | **PASS** | A `worker_init` steward takes no worker, starts no block, and the block idle-releases on time. Control: a never-returning Compute task at walltime made parsl start an unconfirmed replacement about 60 s later, so a steward is never a Compute task |
| **A4** | **done** (fake `pbs_mep`) | `end()` is a free, fast cancel, but a queued or in-flight task makes a replacement block within 22–56 s. The `worker_init` snippet must survive `; ` concatenation and end with `& :` |
| **A5–A7** | pending | scale, two facilities on one exchange, credentials on the node |

## The straw man

As tested (`spikes/steward/steward.py`):
- **Started** by one line of the job script, before the payload, as a background child of the batch shell (`… & __hpcb_sw=$!`). Its venv and code live in the facility home (`~/.hpc-bridge/steward/`), its exchange URL and the collector's id in `steward.json` beside them.
- **Identity:** facility, scheduler, job id (`SLURM_JOB_ID` / `PBS_JOBID`), array task, the ledger id passed in, and the end time (`SLURM_JOB_END_TIME`; on PBS `stime` + walltime, S8).
- **Registers one agent mailbox** through a user client (academy's public route; the user mailbox it opens is closed again), then runs the agent with `RuntimeConfig(allowed_deserializers={JSON}, default_serializer=JSON)`.
- **Events** go to the collector agent as a JSON `event(ev)` action (so each is acknowledged): `started` (with its start-up timings), `heartbeat` every `hb_s`, `exit` with the payload's exit code (job.sh writes `exit_code` beside itself, as `jobs.job_script` already does; the steward reads it), `ending` on SIGTERM, with a reason: `end()` if it cancelled itself, `walltime` if the signal came at or after the end time, else `signal`.
- **Actions:** `status()`; `checkpoint(sig)` sends one of a fixed set of signals to the payload (the batch shell's other children: no change to how job.sh runs the payload); `end()` answers, then runs `scancel <own id>` 0.2 s later (`qdel` on PBS).
- **Never** submits work, launches agents, holds Globus Compute credentials or runs a model.

## A2: a steward in a job we write

**Method.** `spikes/steward/a2.py`, on the `default` profile. Each case writes a `submit_job`-shaped `job.sh` (jobs.job_script's body: `__hpcb_dir`, `__hpcb_task`, the payload base64, `exit_code` written beside the script) plus the steward line, submits it as the pool user with `sbatch --parsable`, and reads the collector's events, `squeue` (polled every 0.1 s on the controller), `sacct`, the exchange's view of the mailbox (`status` and heartbeat age) and the node's process table. Push heartbeat 10 s; Academy's own exchange heartbeat at its default 30 s (a mailbox is `INACTIVE` after 3 missed). Cases: `normal` (`sleep 15; exit 3`, five runs), `end` (a payload trapping USR1: `checkpoint`, then `end()`), `scancel`, `walltime` (`--time=1`), `kill` (`docker kill` of the node), `noexchange` (`steward.json` pointing at an address that never answers) and `footprint`.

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
- **For the product (not changed here):** `jobs.job_script` would carry the steward line and the registered-only wait; the steward's venv and `steward.json` would be laid down with the endpoint venv on the facility home; the collector needs a per-call timeout and an orphan sweep.

**Academy 1.0.0 notes.** Registration through a user client opens and closes an extra user mailbox per steward (the Python backend keeps every closed mailbox as a gravestone, so memory only grows: A5). A client closing with its heartbeat POST in flight logs a `CancelledError` traceback at ERROR (`academy.exchange.cloud.client`): noise, silenced in the spike scripts. `HttpExchangeTransport.new`'s first POST has no retry; a steward that cannot reach the exchange fails after the 30 s connect timeout.

## See also
[[Batch and swarm execution]] (phase 3b) · [[pool]] (`StopChannel`) · [[jobs]] (job.sh) · [[Batch spikes 2026-10-30]] · [[Batch spikes Polaris 2026-11-30]]
