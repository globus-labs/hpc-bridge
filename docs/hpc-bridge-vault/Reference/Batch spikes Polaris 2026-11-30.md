# Polaris batch spikes (2026-11-30)

> [!abstract] In one line
> Spikes S3 and S6 of [[Batch and swarm execution]], run live on ALCF Polaris's facility multi-user endpoint (MEP) on 2026-11-30. A pool token gives a distinct user endpoint (S3a). Polaris's template renders every pool key and fixes the user endpoint's idle exit (S3b). A `min_blocks: 1` pool ended with its user endpoint about 6 minutes after the last result (S3c); the source shows that is the usual end, and a held block's walltime the sure one. ALCF IRI can cancel a block, but it cannot end the pool or list a pool's blocks (S6). The results lifted D6 where proven and deferred D4. § numbers and D1–D6 refer to that design; phase 0's other spikes are in [[Batch spikes 2026-10-30]].

_Run by a scripted runner against the Polaris MEP `9a947ba5-f537-4681-acf3-cc66485aadec` (globus-compute-endpoint 4.9.0, workers on Python 3.13.11). The client was the raw SDK (globus-compute-sdk 4.18.0). ALCF IRI's REST API (`https://api.alcf.anl.gov/api/v2`) watched every block. hpc-bridge's product code was not in the loop; the runner borrowed only `renders()` (for S3b's verdicts) and the ShellFunction escaping. The raw events, the job ledger and the endpoint metadata were kept outside the repo._

## Method

**Caps (approved by the user before the run):**
- the user's one ALCF project only, the `debug` queue;
- 1 node per block, 10-minute walltime, `init_blocks: 0`, `max_idletime: 60`;
- a hard stop at 1.5 node-hours for the whole session.

**Watching:**
- Before the first submit, the runner took a snapshot of the user's jobs through IRI (none). A job that appeared after it was "ours", and only ours could be cancelled.
- Every 20 s it listed the user's jobs on the project through IRI (`owner` and `accountingId` filters). It kept a ledger of each job: first seen, first and last seen active, and gone.
- It would cancel everything of ours if a block waited in the queue over 30 minutes, or if the node-hours neared the cap. Neither happened.
- The IRI token came from `alcf-tokens` and was never printed or written down.

**What every task reported** from inside its block:
- its host, its PBS job and `$PBS_O_WORKDIR`;
- its user endpoint's directory listing and `endpoint.json`;
- every `uep.*` directory in `~/.globus_compute`, and whether its `daemon.pid` existed;
- its own `qstat -f` record.

## Summary

| Spike | Outcome | One line |
|---|---|---|
| **S3b** | **Polaris passes §7's gate** (free) | Every pool key renders; `idle_heartbeats_soft: 10` and `idle_heartbeats_hard: 5760` are literals |
| **S3a** | **CONFIRMED** | Two pool tokens gave two user endpoints, each with its own PBS job. The same config sent twice at once got one `409 RESOURCE_CONFLICT` |
| **S3c** | **PASS (D6), the usual end** | With `min_blocks: 1`, the block stayed after its task and ended with its user endpoint, about 5.8 min after the last result. Nothing relaunched. The source shows the sure end is the block's walltime |
| **S6** | **Cancel works; the pool's end does not** | IRI cancelled a block (204, gone in under 40 s). With a task queued, parsl relaunched it 60 s later. IRI's job record has no job name and no output path |

## Spend

Five PBS jobs, all on that project, `debug`, 1 node, 10-minute walltime. Times are from the 20-second polls.

| Job (`<id>.polaris-pbs-01…`) | Spike | Queued | Active | How it ended |
|---|---|---|---|---|
| 7903119 | S3a, pool 1 | 114 s | 81–95 s | `canceled`, exit 143 (parsl's scale-in) |
| 7903120 | S3a, pool 2 | 209 s | 81–101 s | `canceled`, exit 143 (parsl's scale-in) |
| 7903151 | S6 | 20 s | 111–131 s | `canceled`, exit 143 (IRI's cancel) |
| 7903160 | S6, the relaunch | 90 s | 333–354 s | `canceled`, exit 143 (with its user endpoint's exit) |
| 7903192 | S3c | 112 s | 324–351 s | `canceled`, exit 143 (with its user endpoint's exit) |

**About 0.26 node-hours** were observed (0.258 from each job's first to last poll seen active; 0.287 up to the poll that saw it gone). The runner's own conservative tally said 0.286.

## S3b: what the Polaris template renders

A free read: one `get_endpoint_status` and one `get_endpoint_metadata`. Nothing was submitted.

- The schema has `additionalProperties: true` and requires `queue` and `account`.
- Every pool key renders from the user's config.
- The user endpoint's idle exit is fixed by the template.

| Key | Polaris |
|---|---|
| `min_blocks` | **R**, default 0 (schema: minimum 0) |
| `max_blocks` | **R**, default 1 (schema: 0–100) |
| `init_blocks` | **R**, default 0 |
| `nodes_per_block` | **R**, default 1 (schema: 1–496) |
| `max_workers_per_node` | **R**, default 100 |
| `max_idletime` | **R**, default 240 |
| `drain_period` | **R**, no default |
| `available_accelerators` | **R**, no default (an integer) |
| `walltime` | **R**, default `1:00:00` |
| `queue`, `account` | **R**, required, no default |
| `worker_init` | **R**, put before the facility's own |
| `scheduler_options` | **R**, default `#PBS -l filesystems=home` |
| `idle_heartbeats_soft` | **lit `10`**. The schema lists `IDLE_SOFT` (0–100), but the template ignores it |
| `idle_heartbeats_hard` | **lit `5760`** (48 h at 30 s). The schema's `IDLE_HARD` is ignored too |
| `heartbeat_period` | absent: the engine's 30 s |

**R** = rendered from the user's config; **lit** = fixed in the template.

So Polaris passes §7's pool gate, which Delta and Anvil fail (S7). The fixed idle exit is what lifted D6 here: an idle user endpoint exits after 10 heartbeats of 30 s.

## S3a: a pool token gives its own user endpoint

**Method.** Two configs, identical but for `hpcb_pool` (`s3a-s1130-1`, `s3a-s1130-2`). Three Executors sent one task each at the same instant: two with config 1, one with config 2.

**Evidence.**
- Config 1's second Executor got `409 RESOURCE_CONFLICT` ("Endpoint … is already in use: possibly due to concurrent requests") within 2 s, and nothing ran for it. S4 saw the same on the fake cluster; this is the real MEP.
- Config 1 ran on user endpoint `a3fa675b-0bcf-bd5f-563a-7c3bcf8072a6`, job 7903119.
- Config 2 ran on user endpoint `9029e911-c772-3b1b-4c48-b2cb8747596e`, job 7903120.
- Each block's `$PBS_O_WORKDIR` was its user endpoint's directory, `~/.globus_compute/uep.<MEP id>.<UEP id>`. The job name was parsl's `parsl.GlobusComputeEngine-HighThroughputExecutor.block-0.<time>`, and its output path pointed into the home directory's `.globus_compute` (the record cut it short).
- `hpcb_pool` is not rendered. The schema accepts it (`additionalProperties: true`), and the service keys a user endpoint on the config it is sent, so the token alone made the difference.
- With `min_blocks: 0`, each block ended 81–101 s after its task (`max_idletime` 60, plus the polls), as `canceled` with exit 143: parsl's scale-in looks like that in PBS.
- A live user endpoint has `daemon.pid` in its directory; an exited one has none. Both S3a user endpoints had none when S6's task listed them at 13:27, ten minutes after their last result. Read through IRI `ls` during the session (`s3a-uep-exit-iri-ls.md`, kept outside the repo, taking `endpoint.log`'s last write as the exit): `a3fa675b` exited about 5.35 min after its last result and `9029e911` about 5.3 min (10 heartbeats × 30 s, plus the count's start). S6's user endpoint `8f86ae17` exited about 5.4 min after its last result, the same way.

**Outcome.** Confirmed: one pool token, one user endpoint. One submitter per identity (§6) holds on the real MEP too.

## S3c: does a `min_blocks: 1` user endpoint exit when idle? (D6)

**Method.** One config with `min_blocks: 1`, `max_blocks: 1`, `max_idletime: 60`, a 10-minute walltime. One task, then a watch: every 20 s, IRI's `ls` of the user endpoint's directory (for `daemon.pid`) and IRI's job list.

**Evidence.**
- The task ran at 13:36:26 on job 7903192, user endpoint `f63b136d-6aa5-d39c-17b7-ea97ccd86fe2`.
- The block did **not** idle-release at 60 s: `min_blocks: 1` held it.
- The user endpoint's `daemon.pid` was gone 350 s after the result. The block ended 324–351 s after the result, `canceled` with exit 143. Its walltime would have ended it at about 597 s.
- Nothing relaunched in the 4 minutes the watch went on.

**Source check** (globus-compute-endpoint's interchange, `_main_loop`, read at 4.12):
- The soft idle count runs only in a heartbeat where no task or result moved, and only while the results forwarded are at least the tasks received. The endpoint exits at `idle_heartbeats_soft` such heartbeats. The count starts at the first heartbeat after the last result, so the exit comes 10 to 11 heartbeats after it; stopping then cancels the blocks.
- Otherwise only `idle_heartbeats_hard` applies: 5760 × 30 s = 48 h. That happens if a task never returns a result. It also happens after any restart of the loop: the task and result counts are locals of `_main_loop`, and `start()` re-enters `_main_loop` after a quiesce, which one failed heartbeat publish sets. With the counts back at 0, the soft count never runs again.
- With `min_blocks: 0` that 48-hour tail bills nothing, since the blocks idle-release while the user endpoint lingers. D6 is what made it matter: a held block does not idle-release.
- Parsl's strategy (read at 2026.1.26 and 2026.10.26) never scales in below `min_blocks`, and never starts a block to keep `min_blocks` without work (case 1a: "no active tasks and minimum blocks. Taking no action"). It starts blocks only for queued work.

**Outcome.** PASS where the template fixes the idle exit, as the usual end: a held block stays while work moves and usually ends about 6 minutes after the last result, with its user endpoint. The sure end is the block's own walltime: the idle count can restart, and nothing starts a held block again without work. So hpc-bridge counts each held block for a full walltime after the last result, and says the 6 minutes as the usual end.

**The design's D6 premise is refuted by the source.** "Parsl replaces a cancelled block to keep its minimum" is not what parsl does: `min_blocks` only stops it scaling in. S6's relaunch was for a queued task: load, not the minimum.

## S6: cancelling a MEP block through ALCF IRI

**Method.** One config with `min_blocks: 0` and one worker. T1 slept 300 s; a marker file made a rerun exit at once. Once its block ran, a second Executor sent T2, which queued behind T1. Then the runner read the block's IRI record and cancelled the block through IRI.

**Evidence.**
- `DELETE /compute/cancel/{resource}/{job}` answered 204 at 13:24:38. The block (7903151) was gone by 13:25:18, under 40 s.
- **It relaunched.** Job 7903160 appeared 60 s after the cancel, named `block-1`: the same parsl executor, so the same user endpoint (`8f86ae17-bafe-afcc-2e92-936238cbb82b`). T1 failed (`TaskExecutionFailed`); T2 ran on the relaunch.
- **The relaunch ignored `max_idletime: 60`.** It stayed 333–354 s after T2's result and ended when its user endpoint exited, `canceled` with exit 143.
- **IRI's job record** (the list and a single GET) carries only `id`, `status {state, exit_code}` and `job_spec.attributes {queue_name, account}`. It has no job name and no output path. The list's filters are `states`, `owner`, `jobIds`, `queue` and `accountingId`. So IRI cannot list a user endpoint's jobs by output path, nor tell one pool's blocks from another's.

**IRI itself:**
- **Auth:** `alcf-tokens login iri` (PyPI `alcf-tokens`), the ALCF native client `8b84fc2d-49e9-49ea-b54d-b3a29a70cf31`, scope `https://auth.globus.org/scopes/6be511f6-a071-471f-9bc0-02a0d0836723/filesystem`. Tokens last 48 h; the refresh lasts 7 days. The guide is `docs/services/iri-api.md` in GitHub's `argonne-lcf/user-guides`.
- **Resources:** Polaris is `55c1c993-1124-47f9-b823-514ba3849a9a`. Paths under `/home` need the Home storage resource `6115bd2c-957a-4543-abff-5fae52992ff2`; Eagle's id refuses them ("Allowed base paths for filesystem Eagle are: /eagle, /lus/eagle").
- **Filesystem operations are asynchronous:** a POST answers with a task id, read at `GET /api/v2/task/{id}`. `ls` works on hidden paths, but `head` and `tail` refuse them ("Hidden content cannot be part of queries").
- **They run through another Globus Compute MEP** (`69fd4ab0-5388-4498-93b3-48b1c4cdc8ac`) under the user's own account. A local-provider user endpoint of it appeared in `~/.globus_compute`, with no PBS job.

**Outcome.** IRI cancels a block, quickly. It does not end the pool: with work queued parsl starts another, and with `min_blocks: 0` the user endpoint's idle exit ends the relaunch anyway. Nor can IRI find a pool's blocks.

## What it changes in the design

- **D6 lifted, where proven (the user's decision, 2026-11-30).** On a MEP a handoff pool with `min_blocks ≥ 1` is allowed only where the template fixes the user endpoint's idle exit: a whole top-level `idle_heartbeats_soft` above 0, at a known heartbeat. The terms say a block stays while work moves and usually ends about 6 minutes after the last result, at the latest at its walltime; they count a full walltime for each held block. Elsewhere it is still refused (`mep_min_blocks`). Built in the endpoint handoff (deleted in consolidation Stage 3).
- **D6's premise is refuted by the source:** parsl does not replace a cancelled block to keep `min_blocks`; it starts blocks only for queued work.
- **D4 deferred (the user's decision, 2026-11-30).** In the usual case an IRI cancel saves at most about 5 minutes per block, since the idle exit ends it anyway; otherwise a held block can bill on to its walltime. It needs its own consent flow (another login, another scope). Revisit it only for a "stop now" need.
- **§5:** IRI's API is v2 and its cancel is live-tested. A cancel with work queued relaunches the block, and the record cannot name a pool's blocks.
- **§6:** S3a confirms the pool token on Polaris. On an open schema the token needs no rendering.
- **§7:** Polaris passes the gate, as S7's reading predicted.
- **Open, not changed:** after S6's external cancel, the relaunched `min_blocks: 0` block was held to the user endpoint's idle exit rather than `max_idletime`. Text that names `max_idletime` as a MEP block's end can be wrong after such a cancel.

## Not run, or not answered

- **A cancel of a held block with nothing queued.** Parsl's strategy starts blocks only for queued work, so by the source nothing replaces it. This was not run live.
- **The 48-hour tail** (a task that never returns a result, or a restarted loop, keeps the user endpoint up to `idle_heartbeats_hard`) and a held block ending at its walltime under it are from the source only.
- **The same config twice, in sequence:** seen only through S6, where T2, sent by a second Executor, ran on the first one's user endpoint.

## See also
[[Batch and swarm execution]] · [[Batch spikes 2026-10-30]] · [[facility-mep]] · [[MEP facilities survey]]
