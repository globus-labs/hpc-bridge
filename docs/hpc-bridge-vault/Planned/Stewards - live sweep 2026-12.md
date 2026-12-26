# Stewards: the live sweep (2026-12)

> [!abstract] In one line
> A billed live sweep with stewards ON across facilities, to show whether [[Stewards]] can become the default (`config.STEWARDS_DEFAULT`; they are, since 0.1.36, and every runner sweep now has them on). Beside it, the one-rotation check (`live/rotation.py`, approved 2026-12-16, at most 25 SU). The runner's `--stewards` option (`live/steward_checks.py`) watches each route's block, and on an SSH route one tiny job, through its steward. It reads the block's `started` and heartbeats, the stop's `end()`, the scheduler's End and the job's `exit`. Where there is no steward it judges whether the reason given is honest. Built and run on 2026-12-16 (the user's OK for "item one"): 12 pass, 2 skipped; every steward heard started, sent heartbeats, answered first-hand and ended through `end()` within a second of the scheduler's record; every honest no-steward case (`small`, no egress) was said so. Results below.

## What the sweep does

`python -m live.run --level runs --stewards [--only …] --root ~/.local/state/hpcb-live` (from the checkout, its `src` first on `PYTHONPATH`).

- **The flag, as the product reads it.** Since 2026-12-17 (#382, the maintainer's call: the runner tests what ships) every sweep has the stewards on: `run.isolate` drops `HPC_BRIDGE_STEWARDS` before any worker starts, whatever the shell had, so the product's own default applies (on since 0.1.36); `--no-stewards` sets `0`, as the runner ran before; `--stewards` sets `1` and adds the watch below (with `--no-stewards` it is refused). Each worker's hpc-bridge reads it once, at server start (`server.STEWARDS`), and the runner's session reads it the same way (`HpcBridge.new_app`: `config.stewards`, `config.telemetry` into `AppCtx`). Node telemetry rides the stewards at its default (on) unless the shell sets `HPC_BRIDGE_TELEMETRY=0`. The exchange's consent is optional and apart from the login since 2026-12-17 ([[Stewards]] §8, B: `LoginFlow(exchange=True)`); without it no steward is placed (`no_exchange_consent`).
- **The consent gate.** Every consent current, not just present (the maintainer's decision, 2026-12-17, train C): before any sweep `run.globus_state` checks hpc-bridge's login (`check_stored_login(force_refresh=True)`) and, with stewards on, the Academy exchange's consent ([[login_gate]] `consent_state`: a forced refresh of the consent's own tokens), and the sweep refuses while either is missing or not current — Globus refused the refresh (revoked, or expired unused), another identity's, or no answer — (`not_current`): without the consent no steward is placed, so none would be heard. `--globus-login` asks again only the part that is not current. The dry run says so and prints the one command the maintainer runs in their own terminal: `python -m live.run --globus-login`. That is hpc-bridge's own login (`login.LoginFlow`), then the exchange's consent (`LoginFlow(exchange=True)`), each only when not current, and a browser opens Globus's consent page; in a session, `authenticate(stewards=True)` asks the consent too. The runner never runs it on its own.
- **The bill.** Each runs block's dry-run line says what the stewards do to its bill (`steward_checks.bill_words`, read with the product's own rules): nothing, but a one-core block on a partition with block memory (Delta's and Expanse's 2000 MB, #383) asks it, and only where `resources.with_block_memory` shows the rate the same (the line gives the rate). A job's request never changes. The caps and the month's ledger read hpc-bridge's own terms, which include it.
- **Per route that passes `runs`** (`Witness`, its errors kept apart, so the runs level's own result never changes):
  1. On an SSH route, the node program's install is waited for before the block is asked, as every placement runs it but with time to finish. How long it took is evidence in itself: a first block on that facility would have met `installing`.
  2. Once the block has run its command, the runner reads its placement from the ledger: a mailbox, or a `why_none`. Where a steward was placed, its mailbox is read until `started` (its host), then until a heartbeat, then one live `status()`. These are reads only, so on a facility endpoint the block's lay-down is never held back. After that comes an **egress probe** from the block: curl to the exchange's address directly, then as the job's environment has it, then through the registry's `node_proxy`. A steward placed and never heard has its log's tail read: over the login node on an SSH route, from the block on a facility route.
  3. **The end.** The stop's `end()` calls are recorded with each answer and our clock. Then the steward's row is read again (an `ending`?) and so is the scheduler's own record of the block's job, by its id (`sacct` End, PBS `obittime`). On a personal route that read goes over its own login node. On a facility route it goes over the same facility's personal route, the way its bill is read.
  4. **The job** (SSH routes only: Jobs mode is SSH-only). One `submit_job`: `sleep 60; hostname`, `00:03:00` by default and at most `00:05:00` (raised from `00:03:00` on 2026-12-25: ALCF's queues refuse less than 5 minutes), the route's runs block's `job`. Its terms are checked against its own cap and booked in the month before its one yes, which sits behind its own budget check (`runs.Billed.submit_job_yes`, `_require_approval(app, job=True)`). The runner then follows it with `status` until it ends. Its steward must report `started` and then its `exit` (rc 0), and the scheduler must say COMPLETED. A job still listed when the runner is done with it, or when the run is interrupted, is cancelled through hpc-bridge by its own id, shielded.
- **Verdicts** (`steward_checks.verdicts`):
  - **A steward heard** passes only on `started`, at least one heartbeat, and its end gone through it. That means either `end()` accepted, with the scheduler's End within 30 s of the answer, or an `ending` reported.
  - **No steward** passes when it is honest. For a `why_none` the facts must bear it out: `small` under a block's floor (`stewards.BLOCK_MIN_MEM_MB`, 1456 MB since #383; the yardstick reads memory in the scheduler's MB, with a block's partition block memory where the product asks it), `unreachable` where the node cannot reach the exchange. For a steward never heard, the node must fail to reach the exchange by the steward's own path; in that case the product made no claim.
  - `installing`, `not_rendered` and `small_install` are info. A job placed as an agent with no process to carry it (under 1000 MB a node, `stewards.STEWARD_MIN_MEM_MB`, or its memory unknown) is not heard by design, so it is info too.
- **Kept local.** Nothing goes to `facility-status`, because the public allow-list knows no steward vocabulary. `--push`, `--apply`, `--retire` and `--results` are refused with `--stewards`, and no seed is changed. The results go to `<root>/stewards/<sweep>.json` (0600, scrubbed), each route's runs record beside its steward evidence. What hpc-bridge said goes to the sweep's log only.
- **The budget.** Each block and each job is refused over its cap before anything bills, as a runs block always is. The sweep stops before anything if the caps, summed per unit (never across units), pass 2 (`steward_checks.TOTAL_MAX`, the maintainer's line).

## The routes, as dry-run on 2026-12-16

The same caps as the earlier `runs` sweeps (the 2026-12-12 sweep for Anvil; 0.09 for Delta, Expanse and Polaris personal), plus the tiny job. The block sizes changed only where the steward rules need it, and the cost is unchanged. (These were the rules of the day: #383 has since put the floors in MB — a block 1456 MB, a job's carrier 1000 MB, so one core clears both on Anvil and a one-core Delta job carries — and gives Delta's and Expanse's one-core blocks 2000 MB with stewards on.)

- **Anvil:** 3 cores clears the block's 4 GB rule. One core holds 1.8 GB, which would be `small`.
- **Delta:**
  - The block asks 5 cores beside its GPU, which clears 4 GB. Delta bills the largest TRES, so the GPU still sets the price.
  - The job asks 1 GPU and 2 cores. Delta's GPU partitions refuse a job with no GPU, and one core holds 0.9 GB, under the 1 GB a job needs to carry its node's steward process.
- **Expanse:** the job asks 2 GB, because the registry knows no memory per core on Expanse's partitions, and unknown counts as small.

| Route | Block | Job | Expected (from the registry) |
|---|---|---|---|
| Anvil facility | `shared`, 3 cores, 5 min, ≤ 0.5 SU (est. 0.25) | — | a steward; the exchange directly (`node_exchange: direct`) |
| Anvil personal | `shared`, 3 cores, 5 min, ≤ 0.5 SU (est. 0.25) | 1 core, 3 min, ≤ 0.06 SU (est. 0.05) | both stewards; direct |
| Delta facility | `gpuA40x4-interactive`, 5 cores + 1 GPU, 5 min, ≤ 0.09 GPU-h (est. 0.083) | — | a steward; the exchange not known (tried directly) |
| Delta personal | the same | 2 cores + 1 GPU, 3 min, ≤ 0.06 GPU-h (est. 0.05) | both stewards; tried directly |
| Expanse personal | `debug`, 1 core, 5 min, ≤ 0.09 SU (est. 0.083) | 1 core, 2 GB, 3 min, ≤ 0.06 SU (est. 0.05) | block: `small` (memory a core not in the registry); the job's steward; tried directly |
| Polaris personal | `debug`, 1 node, 5 min, ≤ 0.09 node-h (est. 0.083) | whole node, 3 min, ≤ 0.06 node-h (est. 0.05) | both stewards placed, tried DIRECTLY: the registry's personal route names no `node_proxy`, and Polaris's compute nodes have no direct egress ([[Job stewards]] A8) |

Total, at most (the caps): **1.21 SU, 0.24 GPU-hours, 0.15 node-hours**. About (the estimates): 0.68 SU, 0.22 GPU-hours, 0.13 node-hours. Every unit is under 2.

**Which facility has no egress.** No registry entry says `node_exchange: none`, so the honest `unreachable` cannot appear live from the registry as it stands. The no-egress case the sweep exercises is **Polaris personal**:
- Its compute nodes reach nothing directly; only ALCF's proxy gets out (A8, 2026-12-01; Aurora the same, 2026-12-02).
- Its personal route names no `node_proxy`, so its stewards try directly, are never heard, and the product claims nothing. The egress probe shows why.
- The registry follow-up is for the user: either Polaris personal gets `node_exchange: proxy` with Aurora's `node_proxy` (stewards would then work there), or it gets `none` (an honest `unreachable`, no steward).

## Results: the sweep of 2026-12-16 (20:11–23:00 UTC)

Run after the user's Globus consent and MFA sign-ins: `--level runs --stewards --only anvil,delta,expanse,polaris`, under caffeinate, results local. **12 pass, 2 skipped, exit 0.** Each block and job was cancelled or completed, every endpoint was torn down, and nothing was left running.

| Route | Block steward | The job's steward | Bill (scheduler) / cap |
|---|---|---|---|
| Anvil facility | **started** 12 s after the block's command, 1 heartbeat, `status()` answered from its node; the stop's **`end()` accepted** (`cancelling <job>`), and the scheduler's End **0.5 s** from the answer | — | 0.059 SU / 0.5 |
| Anvil personal | **started** (+1.1 s), 1 heartbeat, `status()` answered; **`end()` accepted**, End **0.7 s** from the answer | **started, then `exit` rc 0**; COMPLETED | block 0.035 SU / 0.5; job 0.018 SU / 0.06 |
| Delta personal | **started** (+1.1 s), 1 heartbeat, `status()` answered; **`end()` accepted**, End **0.6 s** from the answer | **started, then `exit` rc 0**; COMPLETED | block 0.014 GPU-h / 0.09; job 0.019 GPU-h / 0.06 |
| Expanse personal | none: **`small`** (no memory a core in the registry: unknown counts as small), honest | **started, then `exit` rc 0**; COMPLETED (asked 2 GB) | block 0.011 SU / 0.09; job 0.018 SU / 0.06 |
| Polaris personal | **placed, never heard** in 158 s; the node's egress probe reached nothing directly (curl rc 7), so the product made no claim: the honest no-steward case | not run: refused before any yes (the runner sent `cores=` to a whole-node queue; fixed since) | block 0.072 node-h / 0.09 |
| Delta facility | skipped before anything billed: the runner sent `gpus=1`, which this template does not take (it sets the GPU itself); config fixed since | — | 0 |

- **Spent:** 0.14 SU, 0.033 GPU-hours and 0.072 node-hours, against at most 1.21, 0.24 and 0.15. Every bill was within its worst case.
- **Egress:**
  - Anvil, Delta and Expanse compute nodes reach the hosted exchange directly. The exchange's root answers 502, and any answer counts as a reach.
  - **Polaris has no direct egress** (A8). Its personal route gets ALCF's proxy on `fix/stewards-default-ready`, the user's call of 2026-12-16.
- **The end through the steward.** Wherever a steward was heard (three blocks), the stop's `end()` was accepted, and the scheduler's End lay within a second of the answer. That includes the facility route: the stop answered `draining` with "END ACCEPTED BY ITS STEWARD". The runner's old note there ("drains … cannot cancel it") was its generic facility line, and it now says the steward ended the block.
- **The jobs.** Every job steward that could run reported `started`, then `exit` rc 0, and the scheduler said COMPLETED (Anvil, Delta, Expanse). Each job's mailbox closed after.
- **The install** was in place in 1–21 s on each SSH home (Polaris 21 s), so no first block met `installing`.
- **Academy's workarounds held live.**
  - Every heard steward registered and pushed to the hosted exchange with its credential, with no Globus login prompt on a node. That is the caller-token path `factory._auth_method = None` keeps open (hpc-bridge#353).
  - The push heartbeat arrived within its 30 s.
  - The client heartbeat task's restart (#343) only acts after a network error, and none happened, so it was not exercised.
- **Not closed:** the Anvil facility block's record mailbox (`cfg:` record) stayed open after the detach. The next `close_ended` sweep from that state dir closes it.

**What it says about the default.** Where a steward can be placed, it did everything the design asks, live on two facilities and both routes: it started, sent heartbeats, answered first-hand, and the end went through `end()` with the scheduler's confirmation. Where none can be, the answer was honest. The gaps are in the registry, not the steward:
- Expanse records no memory per core, so its blocks are `small` and its jobs need `memory_gb`.
- Delta's 1000 MB a core reads as 0.9 GB, under the 1 GB a job needs to carry its node's steward process.
- One-core blocks are `small` on per-core partitions.
- ALCF personal routes had no proxy (being fixed).

## The rotation check: one rotation (approved 2026-12-16; run, PASS on 2026-12-17)

This is step 6's Anvil check ([[Stewards]] §15), in its smaller form. **The user approved the one-rotation version, at most 25 SU.** It proves the credential is rewritten once and the steward keeps answering first-hand afterwards. Going past the first token's 48 h was the 50 SU option, and was not taken.

**The driver:** `python -m live.rotation (--dry-run | --yes) [--root ~/.local/state/hpcb-live]` (`live/rotation.py`; proof `tests/test_live_rotation.py`). It runs only with `--yes`, only once the Globus consent is stored, and one at a time (`<root>/rotation.lock`). It uses an endpoint and a session of its own (`hpc-bridge-live-anvil-rotation`, `<root>/state/rotation-anvil`), so a sweep may run beside it.

1. Stewards on, set before hpc-bridge's server is imported. The check refuses if the server read them off. Connect Anvil's personal route and wait for the node program's install.
2. One `submit_job` on `shared`: 1 core, walltime `23:00:00`, `sleep 86400`.
   - Its terms must be exactly that job, and its worst case (23 SU) at most the **25 SU hard cap**.
   - It is booked in the month's ledger at its worst before its one yes, which sits behind its own budget check.
   - Its placement covers `min(walltime, 28 h) + 1 h = 24 h` against the token's 48 h, so it is not `token_short`.
   - With no steward placed, the job is cancelled at once.
3. Every 10 minutes, `status(job)`. This keeps the login shape up, because the rotation writes only while it is up. It also gives the steward's first-hand words.
   - `credential.exp` (epoch seconds) is read hourly over the login shape, and every 10 minutes from 19.5 h on, when the rewrite is due.
   - The value moving on by an hour or more is the rewrite, but only where it matches this process's own later write (`stewards.Local.written`). The file is one per facility home, so a sweep's placement or another process's swarm moves it too; such a move is noted and not counted.
   - The steward table's agents are counted each time.
4. **Done** once the rewrite and a first-hand answer after it have both been seen, which should be around 20.3 h. **Otherwise** the job is cancelled at 22.5 h running, or after 90 min still queued. Either way the cancel goes through hpc-bridge by the job's own id. Then sacct confirms it by that id (state and End), its bill is read, and the bill is settled in the ledger.
5. The endpoint is torn down. A Ctrl-C or `kill <pid>` cancels the job by its id first, shielded.
- **Passes:** a steward placed; a first-hand answer before and after the rewrite; one agent throughout; sacct CANCELLED (or TIMEOUT); a bill at most 25 SU.
- It runs under `caffeinate -i -w <pid>`. Its lines go to `<root>/stewards/rotation-<UTC>.log` (0600, scrubbed) and its result to the `.json` beside it.

**How long and what it costs:** about 20.5 h running, plus the queue, so about 20.5 SU expected. The walltime bounds it at 23 SU, under the 25 SU cap. The Mac must stay awake and online throughout. A sleep pauses `status` and the rotation, and the driver measures its hours by the wall clock.

**One interaction to know about.** Booked at its 23 SU worst, this job takes Anvil's December in `<root>/spend.json` past the runner's 20 SU a month. Anvil was at 0.05 SU on 2026-12-16. After it is booked, a runs sweep's Anvil blocks this month are refused ("over the monthly cap"), so the stewards sweep's Anvil routes must run first. The dry run says so. Running them first also keeps their placements from rewriting the home's credential while the check watches it.

**The ALCF proxy (the user's call, 2026-12-16).** Polaris and Crux personal get ALCF's proxy (`node_exchange: proxy` with `node_proxy`). A separate builder is making that change on `fix/stewards-default-ready`. Until it is merged and ingested, Polaris personal's stewards stay unheard in the sweep. That counts as an honest "no steward" only where the sweep's egress probe confirms the node cannot reach the exchange by the steward's path.

## See also
[[Stewards]] (the design; §8 the token, §10 `node_exchange`, §15 rotation) · [[Live facility testing]] (the runner) · [[Job stewards]] (A8: Polaris's egress) · `live/README.md` ("A stewards sweep")
