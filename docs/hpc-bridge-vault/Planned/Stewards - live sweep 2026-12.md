# Stewards: the live sweep (2026-12)

> [!abstract] In one line
> A billed live sweep with stewards ON across facilities, to show whether [[Stewards]] can become the default (`config.STEWARDS_DEFAULT`). Beside it, the one-rotation check (`live/rotation.py`, approved 2026-12-16, at most 25 SU). The runner's `--stewards` option (`live/steward_checks.py`) watches each route's block, and on an SSH route one tiny job, through its steward. It reads the block's `started` and heartbeats, the stop's `end()`, the scheduler's End and the job's `exit`. Where there is no steward it judges whether the reason given is honest. Built and dry-run on 2026-12-16 (the user's OK for "item one"). **Not run yet:** hpc-bridge's Globus login has to consent once to the exchange's scope (§8), and three facilities need their MFA sign-ins.

## What the sweep does

`python -m live.run --level runs --stewards [--only …] --root ~/.local/state/hpcb-live` (from the checkout, its `src` first on `PYTHONPATH`).

- **The flag, as the product reads it.** `run.isolate` sets `HPC_BRIDGE_STEWARDS` from `--stewards` before any worker starts: `1` with the option, `0` without, whatever the shell had. Each worker's hpc-bridge reads it once, at server start (`server.STEWARDS`), and the runner's session carries that reading (`HpcBridge.new_app`: `AppCtx.stewards`). Its Globus login asks for the exchange's scope with it (`login.required_scopes`).
- **The consent gate.** The sweep refuses to run while the stored login lacks a scope it needs. With stewards on that includes the Academy exchange's. The dry run says so and prints the one command the maintainer runs in their own terminal: `python -m live.run --stewards --level runs --globus-login`. That is hpc-bridge's own login (`login.LoginFlow`), and a browser opens Globus's consent page. The runner never runs it on its own.
- **Per route that passes `runs`** (`Witness`, its errors kept apart, so the runs level's own result never changes):
  1. On an SSH route, the node program's install is waited for before the block is asked, as every placement runs it but with time to finish. How long it took is evidence in itself: a first block on that facility would have met `installing`.
  2. Once the block has run its command, the runner reads its placement from the ledger: a mailbox, or a `why_none`. Where a steward was placed, its mailbox is read until `started` (its host), then until a heartbeat, then one live `status()`. These are reads only, so on a facility endpoint the block's lay-down is never held back. After that comes an **egress probe** from the block: curl to the exchange's address directly, then as the job's environment has it, then through the registry's `node_proxy`. A steward placed and never heard has its log's tail read: over the login node on an SSH route, from the block on a facility route.
  3. **The end.** The stop's `end()` calls are recorded with each answer and our clock. Then the steward's row is read again (an `ending`?) and so is the scheduler's own record of the block's job, by its id (`sacct` End, PBS `obittime`). On a personal route that read goes over its own login node. On a facility route it goes over the same facility's personal route, the way its bill is read.
  4. **The job** (SSH routes only: Jobs mode is SSH-only). One `submit_job`: `sleep 60; hostname`, at most `00:03:00`, the route's runs block's `job`. Its terms are checked against its own cap and booked in the month before its one yes, which sits behind its own budget check (`runs.Billed.submit_job_yes`, `_require_approval(app, job=True)`). The runner then follows it with `status` until it ends. Its steward must report `started` and then its `exit` (rc 0), and the scheduler must say COMPLETED. A job still listed when the runner is done with it, or when the run is interrupted, is cancelled through hpc-bridge by its own id, shielded.
- **Verdicts** (`steward_checks.verdicts`):
  - **A steward heard** passes only on `started`, at least one heartbeat, and its end gone through it. That means either `end()` accepted, with the scheduler's End within 30 s of the answer, or an `ending` reported.
  - **No steward** passes when it is honest. For a `why_none` the facts must bear it out: `small` under the block's 4 GB rule, `unreachable` where the node cannot reach the exchange. For a steward never heard, the node must fail to reach the exchange by the steward's own path; in that case the product made no claim.
  - `installing` and `not_rendered` are info. A job placed as an agent with no process to carry it (under 1 GB a node, or its memory unknown) is not heard by design, so it is info too.
- **Kept local.** Nothing goes to `facility-status`, because the public allow-list knows no steward vocabulary. `--push`, `--apply`, `--retire` and `--results` are refused with `--stewards`, and no seed is changed. The results go to `<root>/stewards/<sweep>.json` (0600, scrubbed), each route's runs record beside its steward evidence. What hpc-bridge said goes to the sweep's log only.
- **The budget.** Each block and each job is refused over its cap before anything bills, as a runs block always is. The sweep stops before anything if the caps, summed per unit (never across units), pass 2 (`steward_checks.TOTAL_MAX`, the maintainer's line).

## The routes, as dry-run on 2026-12-16

The same caps as the earlier `runs` sweeps (the 2026-12-12 sweep for Anvil; 0.09 for Delta, Expanse and Polaris personal), plus the tiny job. The block sizes changed only where the steward rules need it, and the cost is unchanged:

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

## Status (2026-12-16)

- Built, with tests: `tests/test_live_stewards.py`, plus the billed-names guard in `tests/test_live_runner.py`, which now admits the job's `_submit_job` in `live/runs.py` only, behind its own check.
- The dry run is clean and nothing remote was touched.
- **Not run.** Two things are in the way:
  - **The Globus consent.** The stored login lacks the exchange's scope: `login_required()` is True with stewards on and False with them off.
  - **The MFA sign-ins.** Delta (Duo), Expanse (ACCESS one-time code) and Polaris (MobilePASS+, login04) are not open.
- Anvil needs only the consent (key-based SSH), and so does Delta's facility route. Delta facility's End and bill are read over Delta's personal route, so they stay unknown without Delta's sign-in.
- The results go here once the sweep has run.

## The rotation check: one rotation (approved 2026-12-16, built, not run yet)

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
