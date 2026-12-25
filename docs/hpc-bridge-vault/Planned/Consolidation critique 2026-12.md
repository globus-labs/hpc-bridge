# Foundational Architecture Critique: `hpc-bridge` (v3 — Final Bird's-Eye Blueprint)

> [!note] 2026-12-25 (Stage 11)
> A personal endpoint starts no compute block any more: on a personal route compute is a node job ([[counterpart_driver]]). The SSH-Parsl stack this critique describes is deleted.

> **Status:** Complete v3 critique & hardened consolidation blueprint (Areas 1–4 + two rounds of adversarial verification across 5 read-only critics + 4 bird's-eye figures; ready for executive review & developer-agent handoff).
> **Target codebase:** `globus-labs/hpc-bridge` (audited at `bfab500a` / v0.1.37: 70,010 LOC; **execution baseline: `main` @ `f0cd5430` / `v0.1.39`**, 72,154 LOC — notably landing `#354` long commands as files in `runner.py`, which Gate A can use directly, and `#413` counterpart hardening).
> **Core lens:** Simplification & consolidation around the program's foundational function — **managing HPC slices and providing them as governed resources for pools of agents (or one agent)**.
> **Scope boundary:** Read-only architectural critique. Deliberately avoids duplicating local bug-hunting in active worktrees (`review/counterpart`, `review/issue-report`, `review/ledger`, `review/swarms`) and builds atop [[One spend system]].

---

## Bird's-Eye Visual Overview

````carousel
![Figure 1: Side-by-Side System Architecture — Current v0.1.37 vs. Target 2B Architecture](../assets/fig1_before_vs_after_architecture.png)
<!-- slide -->
![Figure 2: Execution Planes — Solving the Both-Worlds Trap Across Personal (SSH) and Facility (MEP) Routes](../assets/fig2_three_plane_shift.png)
<!-- slide -->
![Figure 3: Quantitative Impact — LOC by Subsystem (70.0k to ~50.3k) and Structural Debt Collapse](../assets/fig3_codebase_consolidation.png)
<!-- slide -->
![Figure 4: Sequenced Delivery Roadmap — Phases 0 to 2.3, Hard Gates A–E, and Demand-Gated Phase 3 Daemon](../assets/fig4_phased_roadmap.png)
````

---

## Executive Snapshot (Codebase Gravity)

| Subsystem | Key Modules | Current LOC | Persistence |
|---|---|---:|---|
| **Server & orchestration** | `server.py` (6,486), `connect.py` (1,469), `context.py` (1,048), `binding.py` (686), `display.py`, `notices/*` | ~12,500 | In-memory `AppCtx` (120 fields) |
| **REPL Compute Block** | `warmth.py` (3,216), `scheduler_ops.py` (2,246), `earlier.py` (1,249), `cost.py`, `session_shell.py` | 7,608 | `ShapeRuntime` (30) + `Block` (16) + 9 dataclasses + `block`/`itask` + `SentCheckStore` JSON |
| **Facility & Transport** | `facility/remote.py` (2,859), `runner.py` (1,501), `facility/endpoint_venv.py` (879), `facility/mep.py` (568), `login*.py`, `preauth.py`, `credentials.py` | 7,485 | `~/.globus_compute`, `state.py` JSON files |
| **Stewards & Telemetry** | `counterpart.py` (3,162), `stewards.py` (2,171), `telemetry.py` (1,136), `dashboard.py`, `exchange.py`, `node_install.py` | 7,319 | `steward_box`, `steward`, `steward_home`, `node_sample` |
| **Jobs Mode & Envelopes** | `jobs.py` (5,825), `meter.py` (776) | 6,601 | `envelope`, `job`, `hand`, `meter_reading` |
| **Batch (on Session Block)** | `batch.py` (3,267), `row_engine.py` (815), `sizing.py` (670) | 4,752 | `batch`, `task`, `block_workers`, `block_measure`, `slot_token`, `tgroup`, `retired`, `event` |
| **Swarms** | `swarm_sched.py` (1,289), `swarm_nodes.py` (1,275), `swarm.py`, `confirm.py`, `agents.py` | 4,076 | `swarm`, `swarm_confirm`, `swarm_node`, `swarm_handle`, `swarm_request` |
| **Campaign Pools** | `pool.py` (3,008) | 3,008 | `campaign` (34 cols) + reuses `batch`/`task`/`tgroup`/`retired` |
| **Endpoint Handoff** | `handoff.py` (1,781), `template_render.py` (549) | 2,330 | `<state_dir>/handoffs/*.json` (outside SQLite) |
| **Other Kept Core** | `catalog/*` (2,364), `envs.py` (1,734), `models.py` (1,722), `resources.py` (1,375), `issue_report.py` (1,284), `discovery.py` (754), `config.py`, `terms.py`, `queues.py`, etc. | ~14,331 | Registry, local cache, config |

- **Untouched/kept floor across 58 modules:** **33,192 LOC** (shrinking to **~31,000 LOC** once `facility/remote.py`'s ~487 LOC of SSH Slurm/PBS compute templates and minor trims are removed under 2B).
- **SQLite ledger (`src/hpc_bridge/ledger.py`, 2,717 LOC):** **25 tables**.
- **Measured structural debt:** **215** duck-typed `getattr`/`hasattr` lookups across 64 attributes on `app.facility`; **111** overloaded `_has_login_shape(app)` checks masking 7 distinct capabilities; **109** scattered `== "pbs"`/`== "slurm"` checks across 19 files; **160** `app.lock` references.

---

## Area 1: Execution Mode Taxonomy & Core Abstraction Gap

1. **1-agent REPL and N-agent Swarm solve the same problem via opposite architectures:** Conceptually, a 1-agent REPL block is a 1-slice allocation leased to 1 agent. Today it pays ~7,600 LOC of opaque-pilot forensics (`warmth.py`, `scheduler_ops.py`, `earlier.py`, 250+ fields in `context.py`) on personal routes while Swarms use direct `sbatch`/`qsub` + `counterpart.py`.
2. **Conflation of Slice Acquisition vs. Workload Dispatch:**
   - `batch.py` (3,267 LOC) + `pool.py` (3,008 LOC) = **6,275 LOC** with ~1,200–1,800 LOC of duplicated tick/lease/REST/env/status mechanics — yet each carries real value (`batch.py`'s `pilot` sizing + `slot_token` CPU/GPU pinning; `pool.py`'s MEP `fit_facility_pool` + chunking + `StewardChannel`). Unifying them into one `work_queue.py` over a `PoolBackend` seam cuts >50% while keeping every capability.
   - `jobs.py` (5,825 LOC) conflates **three** layers: a shared scheduler channel (`sched_channel.py`), universal envelope/meter governance (`governance.py`), and fire-and-forget `submit_job` (`sched_jobs.py`).

---

## Area 2: Three-Plane Architecture Audit & Solving the "Both-Worlds Trap"

### 2.1 The Split Identity of Globus Compute — and Why **2B (via 2C)** Beats 2A
1. **Role 2A — Gateway / Access Plane (Keep):** Zero-SSH Facility MEPs (`Polaris`, `Crux`, `Anvil`, `Delta`) + MFA-free `login` shape proxy on personal routes (7 of 9 production facilities are `mfa-otp`).
2. **Role 2B — Indirect Compute-Block Pilot via Parsl:** 651 hits of `pilot`, 561 of `canary`, 357 of `parsl`, 323 of `uep`/`user_endpoint`, 268 of `reap`/`presumed`.
3. **Round-2 Catch — Avoiding the "Both-Worlds Trap":**
   - Keeping personal Campaign Pools on Parsl UEPs (v2's **2A**) while moving personal REPL and Swarms to `CounterpartDriver` is **NOT free**: SSH personal Parsl pools and MEP Parsl pools are separate codebases. Option 2A forces **~1,050–1,150 LOC of SSH-Parsl-only compute baggage across 7 modules** to live permanently (`facility/remote.py` ~487 LOC of `_SLURM_TEMPLATE`/`_PBS_TEMPLATE`/`takes_pools`/`dispatch_uec`/`cancel_blocks`; `pool.py` ~324 LOC of UEP SIGTERM/pidfile/manager-log awk forensics; `scheduler_ops.py` `_scoped_release_cmd`; `resources.py` `slurm_wire`/`pbs_wire`; `stewards.py` SSH `worker_init` injection; compute-node `gce-venv`/`dill` arch hazards; and `teardown_endpoint` killing active campaigns).
   - Meanwhile, building **`CounterpartPoolBackend`** takes only **~350–500 LOC** (reusing direct `#SBATCH`/`#PBS` scripts, `Node._run`'s concurrent `slot-<i>` sessions, `chunk_script` with result files fixing `TAIL_CHARS=8000`, and `row_engine.Slot` GPU/CPU pinning).
   - **Adopted target (2B via Incremental 2C):** Move **ALL personal compute** (1-agent REPL, Swarms, *and* personal Campaign Pools) onto `CounterpartDriver` / `CounterpartPoolBackend` together once Gates A–E pass. Personal GCE collapses to a **single ~15-LOC `LocalProvider`-only login gateway** (identical for Slurm & PBS; zero compute templates; teardown never kills pools!), all 1,340 LOC of `scheduler_ops.py` L34–1373 disappear, and Facility MEPs stay 100% isolated on `MepDriver` + `MepPoolBackend`.

### 2.2 Vault Rationale Audit (`export_handoff` & D2)
1. **`export_handoff` → REMOVE:** Built as a transitional bridge for `loam` ([[Batch and swarm execution]] §8); `loam` is retired. Extract the **~300 LOC** shared across 4 non-handoff callers (`facility/mep.py`, `pool.py`, `stewards.py`, `notices/phrases.py`) + shared fixtures in `test_handoff_phase2b.py`, then delete the remaining ~1,480 LOC + `handoffs=` stop/teardown plumbing + `"export_handoff"` in `hooks/agent_stamp.py:41` + `hoff-` in `hooks/answer.ts:42` & `display.py:77` + `agentic/harness/handoff_checks.py` (314 LOC).
2. **D2 Hand-Submit Adoption → KEEP:** Round-1 review proved the ~800 LOC bash submit-lexer (`scheduler_ops.py:1430–2246`) is load-bearing for **Swarms** fail-closed security (`swarm_nodes.hand_submit`, `server._swarm_door`), D2-only code is just **~440 LOC**, and cutting it introduces **5 regressions against spend/stop honesty** (false `down` on `stop_endpoint`, PBS no-history blind spot, PBS 26 h unchecked sweep, lost immediate `exhausted`, lost `at_deadline="abort"`).

---

## Area 3: Coordinator State, Surface Stability & Typed Seams

### 3.1 Public MCP Surface Stability Rule (Round-2 Audit)
- **Keep all 20 remaining MCP tool names and serialized Pydantic field names backwards-compatible in Phases 0–2** (only deleting `export_handoff`/`handoffs=` in Phase 0 and adding optional `facility: str | None = None` to stateful tools in Phase 1).
- *Why:* 9,477 LOC of `agentic/harness/` graders assert 15–51 exact Pydantic field names per mode; `hooks/agent_stamp.py:38–42` hardcodes tool names; and merging `run_batch`/`open_campaign` or `ensure_endpoint_up`/`open_swarm` deletes **0 LOC** of real backend complexity while breaking consent tiers and `HPC_BRIDGE_REACH=0` schema hygiene.
- **Required Claude Code hook fix in Phase 1:** `hooks/answer.ts:230–258` (`Bound = { facility?, block?, spend? }`) assumes a single bound facility and will mis-label `AbovePrompt` once optional `facility=` is added unless updated to track per-facility blocks (`blocks: Record<string, string>` keyed by `input.facility ?? bound.facility`).
- **Zero-breakage token hygiene:** Deduplicating prose repeated verbatim between `server.py` docstrings (41.4 KB) and `SKILL.md`/`reach.md` (69.6 KB) + removing Parsl canary forensics after Phase 2.3 safely trims **~10–15 KB** of prompt load without breaking any tool schema.

### 3.2 Phase 1 Typed Interface Prerequisites (Eliminating 215 `getattr`s, 111 `_has_login_shape`s & 109 Slurm/PBS Branches)
Before introducing `FacilityManager`, establish **4 explicit typed protocols**:
1. **`FacilityCapabilities` + `FacilityMeta`** (`facility/base.py`): Replaces all 111 `_has_login_shape(app)` calls (unbundling its 7 overloaded meanings: `has_login_channel`, `can_cancel_blocks`, `can_meter_scheduler`, `supports_direct_jobs`, `owns_template`, `teardown_deletes_endpoint`, `whole_gb_memory`) and ~62 metadata `getattr`s.
2. **`UepContract` + `SshGateway` sub-protocols on `Facility`** (`facility/base.py`): Replaces ~150 duck-typed `getattr`s (including cross-module private `_user_opts` peeking) and isolates Parsl UEP methods cleanly away from `CounterpartDriver`.
3. **`FacilityContext`** (`facility_manager.py`): Stored per key in `FacilityManager.facilities[key]` — owns its own `asyncio.Lock`, **per-facility lifecycle guard** (protects same-facility teardown/route-switch/env-repair while leaving other facilities unblocked), `shapes`, `login_runner`, `earlier`, `catch_up`, and `env_state`. Also fixes multi-facility edge cases: `(agent_scope, facility)` keying for `pending_preauth`, `elsewhere` reporting on `stop_endpoint()`, global fan-out for `_forget_identity_verdicts`/`note_wake`, moving `login_landed`/`exchange_note` off shared `AppCtx` strings, moving `binding._PINNED*` onto `FacilityManager`, and retaining `ask_again_on` consent invalidation for omitted-`facility=` (`IMPLICIT`) calls.
4. **`SchedulerAdapter` (`sched_adapter.py`, ~250–300 LOC: `SlurmAdapter` + `PbsAdapter`)**: Centralizes `sbatch`/`qsub`, `scancel`/`qdel` (re-branched 15× today), `squeue`/`qselect`, `meter` commands/parsers, `#SBATCH`/`#PBS` directives, `--deadline`, and `pool_overrun_blocks` — eliminating ~85 of 99 post-Phase-0 `== "pbs"` checks. *(Keep `counterpart.py:1097` standalone — uploaded scripts cannot import `hpc_bridge`.)*

### 3.3 Process Model Verdict (Local Daemon Demoted to Demand-Gated Phase 3)
- `earlier.py` (1,249 LOC) is **89% crash/reboot/upgrade/MEP/cold-stop recovery** (only ~140 LOC is live multi-process arbitration); `SentCheckStore` and `LetGoRow` die in **Phase 2.3**, not Phase 3; and `confirm`/`close`/`dashboard` CLI tools directly open and write `ledger.sqlite3` concurrently (WAL / `BEGIN IMMEDIATE` stay).
- Building a real daemon adds **+1,200–2,000 LOC** (Windows IPC fallback, `<104 B` `AF_UNIX` path guard, per-proxy `proxy_session_id` isolation protecting Rule 3 `EnvelopeNotOwned` for `IMPLICIT` chats, streaming `_heartbeat` progress + `_stop_cancelled` RPC, `min` ceiling for `HPC_BRIDGE_ENVELOPE_MAX`, per-call `SSH_TTY`/`SSH_AUTH_SOCK`, upgrade handshake, `agentic/` `proctree.py` compatibility).
- **Strategy (aligned with `Agent swarms.md` D9):** Keep `Core` strictly FastMCP-free in Phase 1 so a local daemon (or Streamable HTTP front-end) plugs in cleanly in **demand-gated Phase 3** when cross-chat persistence or detached background autonomy justifies it — never pitched as a LOC-deletion play.

---

## Area 4: Final Consolidated Blueprint & Sequenced Developer Handoff

### 4.1 Verified Module Disposition Map (Option A + 2B Target)

| Subsystem / Modules | Current LOC | Target LOC | Disposition | Key Notes |
|---|---:|---:|---|---|
| **Kept Core (58 modules)** (`counterpart`, `remote`, `catalog/*`, `stewards`, `telemetry`, `envs`, `models`, `connect`, `resources`, `issue_report`, `endpoint_venv`, `row_engine`, `meter`, `discovery`, `session_shell`, `sizing`, `template_render`, `notices/*`, `login*`, `confirm`, `mep`, `exchange`, etc.) | 33,192 | ~31,000 | **Keep & trim** | `facility/remote.py` drops ~487 LOC of SSH Slurm/PBS compute templates (collapsing personal GCE to ~15-LOC `LocalProvider`-only); `resources.py` drops `slurm_wire`/`pbs_wire` (64 LOC); `state.py` drops `SentCheckStore` (Phase 2.3); `template_render.py`/`uep_template.py` absorbs ~300 LOC shared from `handoff.py`; `sched_adapter.py` adds ~280 LOC. |
| **`server.py` + `jobs.py` + `binding.py`** | 12,997 | ~8,600 | **Split & decompose (Phase 1)** | 3-way split of `jobs.py` (`sched_channel.py`, `governance.py`, `sched_jobs.py`); **keep D2 (~440 LOC)**; extract `Core`, `FacilityManager`, `Reconciler`; `server.py` becomes thin MCP wiring. |
| **`warmth.py` + `scheduler_ops.py` + `runner.py` + `context.py` + `cost.py`** | 8,210 | ~4,100 | **Shrink (Phases 1–2.3)** | Delete `scheduler_ops.py` L34–1373 (**1,340 LOC** — keeps only 872-LOC bash lexer for Swarms + D2); delete SSH Parsl pilot forensics in `warmth.py` (~1.3k LOC); keep `runner.py` (Gateway + MEP) and thin MEP/login warmth; `cost.py` becomes a ledger view. |
| **`batch.py` + `pool.py`** | 6,275 | ~2,900 | **Unify (Phase 2.1 → 2.3)** | Single `work_queue.py` over `PoolBackend`; Phase 2.3 deletes ~324 LOC of SSH-UEP SIGTERM/pidfile/log-awk abort code in `pool.py`; keeps `fit_facility_pool`, `StewardChannel`, `pilot` sizing, and `slot_token` pinning. |
| **`swarm*.py`** | 3,325 | ~4,100 | **Generalize (Phase 2.2)** | Evolve into `slice_manager.py` + `CounterpartDriver` + `CounterpartPoolBackend` (~350–500 LOC elastic 0..N scaler + runaway breaker). |
| **`ledger.py`** | 2,717 | ~2,100 | **Consolidate (Phases 1–2)** | **15–18 tables** (down from 25) with `v1 → v2` migration; **retain** WAL / `BEGIN IMMEDIATE` / `NetworkFilesystemError` for CLI concurrency. |
| **`handoff.py`** | 1,781 | 0 | **Delete (Phase 0)** | Extract ~300 LOC shared across 4 callers + test fixtures first; delete ~1,480 LOC + `handoffs=` stop/teardown + `agent_stamp` + `handoff_checks.py`. |
| **`earlier.py` + `notices/earlier.py`** | 1,513 | ~700 | **Shrink & fold (Phases 1–2)** | Drops `_scratch` `AppCtx` & SSH Parsl `wire_hash`/`HPCB_BREQ` forensics; **retains** crash/reboot/MEP/cold-stop recovery. |
| **Total (Phases 0–2.3, no daemon)** | **70,010** | **~50,300** | **−19.7k LOC (−28%)** | Zero dual-stack personal compute; clean 4-layer architecture. *(Optional Phase 3 daemon adds ~1.2–2.0k LOC for cross-chat/detached autonomy.)* |

---

### 4.2 Sequenced Delivery Roadmap (Phases 0 → 2.3 + Optional Phase 3)

> **Pre-condition:** Merge active worktrees (`train/2026-12-21`, `release/0.1.38`) to `main` first.

1. **Phase 0 — Prune `export_handoff`, Land `One spend system` Steps 1–3 & Fast Test Inner Loop:**
   - **CI / Test Speedup (ratified):** Add `@pytest.mark.slow` to the ~40–60 real-bash/multi-second unit tests (local agent inner loop runs `pytest -m "not slow" -q -n auto` in ~15–25 s; CI runs **both** fast + slow jobs), and replace literal 15–30 s sleeps in `test_stewards.py`, `test_swarm_phase3.py`, and consent-decline tests with injectable ~0.1–0.2 s timeouts.
   - Extract ~300 LOC shared UEP helpers (`facility/mep.py`, `pool.py`, `stewards.py`, `notices/phrases.py`) into `uep_template.py`/`template_render.py` + move shared fixtures out of `tests/test_handoff_phase2b.py` into `tests/support/`.
   - Delete `handoff.py`, `export_handoff` tool, `handoffs=` args, `EndpointStatus.handoffs`, `HandoffRef`, `display._handoff`, `hoff-` regexes (`display.py:77`, `hooks/answer.ts:42`), `"export_handoff"` in `hooks/agent_stamp.py:41`, and `agentic/harness/handoff_checks.py`. Keep `scheduler_ops._scoped_release_cmd` until Phase 2.3 and keep `env_repair_handoff`/`_preauth_handoff` untouched.
   - Keep **D2 hand-submit adoption** (~440 LOC) and `scheduler_ops.py`'s bash submit-lexer intact.
   - Land [[One spend system]] Steps 1–3 (open decisions **D1–D4 are now ratified**: `D1=A`, `D2=B`, `D3=B`, `D4=A`, `D5=moot` — ready to proceed directly into Milestone 1b after Phase 1c).

2. **Phase 1 — Typed Seams, Strict Typing, 3-Way `jobs.py` Split, `FacilityManager` & FastMCP-Free `Core`:**
   - Land `FacilityCapabilities`, `FacilityMeta`, `UepContract`, `SshGateway`, and `SchedulerAdapter` (`sched_adapter.py`) first, replacing 215 `getattr`s, 111 `_has_login_shape`s, and ~85 `== "pbs"` checks.
   - **Agentic Type-Safety Standard (`pyproject.toml` `[tool.mypy.overrides]`):** Enroll **every** new and refactored module (`uep_template.py`, `sched_adapter.py`, `sched_channel.py`, `governance.py`, `sched_jobs.py`, `facility_manager.py`, `core.py`, `reconciler.py`, and in Phase 2 `work_queue.py`, `slice_manager.py`) in strict `mypy` (`disallow_untyped_defs`, `strict_equality`, `no_implicit_optional`, `warn_return_any`). Use **frozen dataclasses**, typed `Protocol`s, closed `Literal`/union state enums, and **`typing.assert_never`** for exhaustive dispatch (making forgotten allocation kinds or states a CI type error), backed by AST ratchet tests forbidding new `getattr(app.facility, ...)` or `_has_login_shape` regressions.
   - 3-way split of `jobs.py` → `sched_channel.py`, `governance.py`, `sched_jobs.py`.
   - Introduce `FacilityManager` (`facilities[key] -> FacilityContext` with per-facility lock & lifecycle guard), add optional `facility=` to stateful MCP tools, update `hooks/answer.ts:230–258` `Bound` to be multi-facility aware, key `pending_preauth` by `(agent_scope, facility)`, report `elsewhere` on `stop_endpoint()`, fan out `_forget_identity_verdicts`/`note_wake`, and use a temporary `AppCtx` property facade during incremental migration.
   - Extract FastMCP-free `Core` + single `Reconciler` (removing `batch.py`'s 4 module callbacks; do **not** rewrite `batch.py`/`pool.py` loops here).
   - **Milestone 1b:** Land `One spend system` Steps 4–5 under ratified **D1=A, D2=B, D3=B, D4=A** (every compute block opens/raises a block-sized session envelope, one allocation unit per answer, `max(scheduler, clock)` labelled mid-run, generic ledger-driven `stop`/`cancel`).

3. **Phase 2.1 — Unified `WorkQueue` over `PoolBackend` (2C Safe First Step):**
   - Collapse `batch.py` + `pool.py` (6,275 LOC) into `work_queue.py` (~3.1k LOC) over `PoolBackend`, keeping the existing Parsl UEP backend green for SSH & MEP first while preserving `pilot` sizing, `slot_token` pinning, `fit_facility_pool`, and `StewardChannel`.

4. **Phase 2.2 — Clear the 5 Hard Gates (A–E) & Build `CounterpartPoolBackend`:**
   - **Gate A (Upload delivery):** Move `node_install.py` delivery of `counterpart.py` off `install_cmd` (72,637 / 73,728 B — only 1,091 B left!) to `submit_function` upload + `uname -m` arch check. **Built in Stage 10a (PR 2.2a, 2026-12-23):** the command is ~4 KB, whatever `counterpart.py`'s size, and each architecture has its own venv ([[node_install]]).
   - **Gate B (Transport & rotation):** Move `counterpart.py`'s `run_swarm` onto `steward_factory()` (`_auth_method=None`, `CredentialWatch`, `serve_steward` 403 recovery, `RETRIES=6`, `REGISTER_TRIES=3`, `_keep_heartbeat`, `quiet_cancelled`) + fix cross-process credential clobbering (`Stewards.md:483–484`). **Built in Stage 10b (PR 2.2b, 2026-12-23):** every role connects by `connect()`, the swarm and the steward share one loop over a refused credential (`run_through_refusals`), and every writer keeps a later-expiring credential ([[counterpart]]).
   - **Gate C (REPL parity):** Reuse `session_shell.wrap()` in `Node._run` (shared `<scratch>/sessions/<id>`, ambient-diff + volatile filter, `envs.py`, `>|` noclobber, EXIT trap, separate stdout/stderr); add `--idle-s` command-idle self-release + `Steward.end_command` backstop; support `resources.py` per-core slices & fix `whole_node=True` telemetry; lead-only execution on node 0 for 1-agent `nodes > 1`. **Built in Stage 10c (PR 2.2c, 2026-12-23), with the chunk result files below:** what the pool backend needs of the node program, each asked for by an optional argument or flag that no swarm uses ([[counterpart]], "What a caller may ask for").
   - **Gate D (Egress verification):** Live-test Academy egress on `Sophia` (add `node_proxy`), `Perlmutter`, `DeltaAI`, and `Crux`. *(Air-gapped BYO / declined-consent Parsl fallback deferred to future work.)*
   - **Gate E (Consent & latency sign-off):** Document superseding v0.1.37 optional exchange on personal compute + benchmark ALCF Lustre/proxy startup latency.
   - **Fix `TAIL_CHARS=8000` chunk truncation** via chunk result files (built in Stage 10c: `run(result=…)`, [[node_install]] `read_result`) and build **`CounterpartPoolBackend`** (~350–500 LOC: elastic 0..N scaler, runaway-submission breaker, exact walltime-aware drain, per-slot GPU/CPU pinning, direct `scancel`/`qdel` abort & orphan sweep). From the review of Stage 10c, the backend is to: decide on a pipe for a wrapped command's stdout and stderr (they are regular files, so a command that opens `/dev/stdout` or `/dev/stderr` on Linux truncates its own output); tell a job that ended for idleness by `"ended": "idle"` in its `counterparts/node0.json`; and pass on a kept result's `open` ([[counterpart]], "What a caller may ask for").

5. **Phase 2.3 — Atomic Personal-Compute Cutover (Achieving Clean 2B End-State):**
   - Switch **both** personal 1-agent REPL and personal Campaign Pools onto `CounterpartDriver` / `CounterpartPoolBackend` together.
   - Delete in one clean sweep: ~487 LOC of Slurm/PBS Parsl compute templates in `facility/remote.py` (leaving one **~15-LOC `LocalProvider`-only** login gateway), all 1,340 LOC of `scheduler_ops.py` L34–1373, ~324 LOC of SSH-UEP SIGTERM/pidfile/log-awk code in `pool.py`, `resources.slurm_wire`/`pbs_wire`, `SentCheckStore`, `LetGoRow`, and SSH Parsl pilot forensics in `warmth.py`/`earlier.py`.
   - Facility MEPs stay cleanly isolated on `MepDriver` + `MepPoolBackend`.

6. **Phase 3 (Demand-Gated) — Optional Local Daemon (+1.2–2.0k LOC):**
   - Build on top of FastMCP-free `Core` only when cross-chat persistence, multi-terminal shared swarms, or detached background wakes justify it — following the full checklist (Windows IPC fallback, `<104 B` socket path, per-proxy `proxy_session_id` isolation for `IMPLICIT` chats, streaming `_heartbeat` + `_stop_cancelled` RPC, `min` ceiling on `HPC_BRIDGE_ENVELOPE_MAX`, per-call `SSH_TTY`/`SSH_AUTH_SOCK`, wire-protocol version handshake, retaining WAL + crash/MEP recovery).

7. **Future Track — Polyglot Go Node-Counterpart Binary (`counterpart-go`):**
   - **Keep the MCP server in Python** (Globus Compute `dill`/MEP serialization and exact Python `jinja2` template parity make Python load-bearing for the server; strict `mypy` + frozen dataclasses + fast tests capture most of Go/Rust's agentic-development benefits without breaking the ecosystem).
   - **Target only the node-side `counterpart` for Go:** Because `counterpart` communicates strictly via **JSON over HTTPS** to `exchange.academy-agents.org` (zero `dill`, zero Globus Compute SDK), replacing `counterpart.py` with a small cross-compiled **Go static binary** (`linux/amd64` + `linux/arm64`) once Academy's HTTP mailbox API stabilizes would:
     - cut billed node startup on Aurora Lustre/Flare from **95–120 s down to <1 s**;
     - eliminate remote node-venv builds (`node_install.py`) and Python/dependency drift;
     - drop per-node resident memory from **~80 MB to ~10 MB**;
     - map concurrent command slots (`slot-<i>`), `/proc` + GPU telemetry sampling, and dead-man/idle timers cleanly onto native goroutines and `context.Context`.

---

## Section 5: Two-Round Adversarial Stress-Test Audit (5 Critics)

| Round & Critic | Prior Assumption Tested | Code-Verified Reality | Resolution in v3 |
|---|---|---|---|
| **R1 · Prune & Governance** | Delete D2 (~800–1k LOC) + bash submit-lexer | Bash lexer (`scheduler_ops.py:1430–2246`) is load-bearing for **Swarms**; D2 is ~440 LOC; dropping it breaks Invariant #1 in 5 ways. | **Keep D2 & bash lexer.** |
| **R1 · Prune & Governance** | Delete all 1,781 LOC of `handoff.py`; 2-way `jobs.py` split | 4 modules share ~300 LOC of `handoff.py` + 5 test suites share fixtures; `jobs.py` needs a **3-way** split (`sched_channel`, `governance`, `sched_jobs`). | **Extract 300 LOC first; 3-way split.** |
| **R1 · Daemon & Concurrency** | ~300 LOC daemon deletes `earlier.py` + WAL (~2k LOC); 35–42k LOC / 10–12 tables | `earlier.py` is 89% crash/MEP recovery; CLI tools write SQLite concurrently (WAL stays); daemon costs +1.2–2.0k LOC; 58 kept modules alone = 33,192 LOC; 15–18 tables required. | **Demote daemon to demand-gated Phase 3; corrected LOC (~50.3k) & tables (15–18).** |
| **R1 · Three-Plane & Slice** | `counterpart.py` drops straight into 1-agent REPL | `install_cmd` has only **1,091 B headroom**; `run_swarm` lacks `steward_factory` 403 recovery; missing `envs.py`, `session_shell.wrap`, `--idle-s`, slices; 4/10 seeds untested for egress; `TAIL_CHARS=8000` truncates 64-row chunks. | **5 Hard Gates (A–E) + result-file chunk handoff.** |
| **R2 · Both-Worlds Trap** | Keep personal Campaign Pools on Parsl (2A) while moving REPL to `CounterpartDriver` | SSH Parsl pools are separate from MEP pools and force **~1,050–1,150 LOC across 7 modules** to stay alive forever (487 LOC templates in `remote.py`, 324 LOC UEP forensics in `pool.py`, `teardown` killing campaigns); `CounterpartPoolBackend` is only ~350–500 LOC. | **Adopt 2B via incremental 2C (Phases 2.1 → 2.2 → 2.3 atomic cutover).** |
| **R2 · Surface & Seams** | Internal refactor vs. MCP tool merge; implicit `app.facility` seam | Merging MCP tools deletes **0 LOC** and breaks 9.5k LOC of `agentic/` graders; **215** `getattr`s, **111** `_has_login_shape`s, **109** Slurm/PBS checks permeate codebase; `hooks/answer.ts` `Bound` breaks on multi-facility `facility=`. | **Keep 20 MCP tools stable; add 4 typed Phase 1 interfaces + fix `hooks/answer.ts`.** |

---

## Section 6: Unit Test Suite Audit (`tests/`)

Audited statically across all **262 files / 124,488 LOC / 5,658 test functions (8,779 parametrized items)** (1.78× `src/hpc_bridge/` LOC) and profiled live via `pytest -q -n auto --durations=30`.

### 6.1 Why the Suite Feels Heavy, Slow & Verbose
1. **Wall-clock waits & real subprocesses inside the "unit" tier (~4–5 min even with `-n auto`):**
   - **86 files** call real `time.sleep()` / `asyncio.sleep()` (**346 calls**); **93 files** spawn real `subprocess.run` / `Popen` / `create_subprocess` (**326 calls**).
   - Just the **top 30 slowest tests consume >670 CPU-seconds**, dominated by:
     - `test_anvil_live_findings_node.py` & `test_batch_sizing*.py`: **60–64 s each** (4 tests >60 s + 42 s, 32 s, 21 s running real bash `row_wrapper.sh` memory-watch & `srun` stubs with real sleeps).
     - `test_swarm_phase3.py`: **33.6 s**, **19.3 s** (real renewal/owner-death loops).
     - `test_pilot_findings_r1.py`: **30.5 s**; `test_steward_node.py`: **20.1 s**; `test_optional_exchange_consent_r1.py` & `test_train_c_consent_words.py`: **4 tests at 20.0 s each** (real browser/OAuth timeout waits); `test_stewards.py`: **2 tests at ~17 s each** (sleeping a literal 15 real seconds to test *"waits at most 15 s"*).
2. **Chronological PR / review-round sprawl:**
   - **74 `*_rN.py` files** account for **23,172 LOC (19% of `tests/`)** — e.g., `test_report_issue_r1..r6.py`, `test_swarm_phase3_r1..r6.py`, `test_stop_one_ask_r1..r5.py`, `test_template_render_r1..r5.py` — plus dated catch-all files (`test_followups_1216.py` 1,411 LOC, `test_issues_373_379_387.py`, `test_sweep_20261206.py`, `test_words_20261206.py`). Each round repeats setup boilerplate instead of folding regressions into the owning module's test file.
3. **Cross-test-file import web (collection tax + refactor hazard):**
   - `test_server.py` (4,831 LOC) is imported as a helper library by **77** other test files; `test_batch_phase2a.py` by **38**; `test_swarm_phase2.py` by **32**; `test_campaign_phase3a.py` by **30**; `test_mep_server.py` by **27**; `test_swarm_phase3.py` by **25**; `test_batch_phase1.py` by **21**; `test_restart_block_record.py` by **20**; **`test_handoff_phase2b.py` by 19**! Just starting pytest-xdist workers and importing these webs takes ~34 s before tests even execute.
4. **Private monkeypatch & prose-assertion brittleness:**
   - **Top monkeypatched internals:** `binding.make_catalog` (125×), `binding._facility_from_entry` (92×), `server._run_shell` (70×), `remote.ssh_exec` (43×), `jobs._login`/`jobmode._login` (54×), `warmth._provision` (24×), `scheduler_ops._release_blocks_over_login` (21×), `connect.discover_facility_details` (20×).
   - **Direct private imports:** `server._stop_endpoint` (103×), `server._ensure_endpoint_up` (68×), `server._run_shell` (44×), `server._poll_task` (29×), `server._teardown_endpoint` (25×).
   - **2,675 of 17,437 assertions (15.3%)** match substrings in prose `notice`/`summary`/`words` strings.

### 6.2 Test-Suite Action Plan (Folded Into Phases 0–2)
1. **Fast inner loop (~15–25 s vs. 4–5 min):**
   - Add a `@pytest.mark.slow` (or `node_shell`) marker to the ~40–60 tests that run real bash wrappers/subprocesses or multi-second wall-clock waits (`-m "not slow"` for local dev; CI runs both).
   - Replace literal 15 s / 20 s / 30 s sleeps in `test_stewards.py`, `test_swarm_phase3.py`, and consent-decline tests with injectable short timeouts (`0.1–0.2 s`), reclaiming >300 CPU-seconds immediately.
2. **Extract `tests/support/` before Phase 1:** Move shared fakes/builders out of `test_server.py` (77 importers), `test_handoff_phase2b.py` (19 importers — required in Phase 0a!), `test_batch_phase2a.py` (38), `test_swarm_phase2.py` (32), `test_campaign_phase3a.py` (30), and `test_mep_server.py` (27) into `tests/support/` so deleting/refactoring `test_*.py` never breaks unrelated suites.
3. **Keep thin compatibility wrappers during Phase 1:** Keep `server._stop_endpoint` / `_ensure_endpoint_up` / `_run_shell` and `binding.make_catalog` / `_facility_from_entry` delegating cleanly to `Core` / `FacilityManager` during Phase 1 migration so 300+ test patches don't all break in one giant diff.
4. **Stop creating `*_rN.py` files:** Fold new review-round regressions into the owning module's test file, prefer structured Pydantic field assertions (`phase`, `status`, `reason`, `terms`) over prose substring matches, and consolidate `test_batch_*` + `test_campaign_*` when Phase 2.1 introduces `work_queue.py`.

---

## Decisions & Direction Log
- **Area 1 (2026-12-21):** Globus Compute kept for zero-SSH Facility MEPs + mature personal login-node gateway (Option A). Campaign Pools, Swarms, and primary agent → resource coupling are core pillars; `batch` unified as a workload layer over pools/slices.
- **Area 2 (2026-12-21):** **Remove `export_handoff`** (extract ~300 LOC shared helpers + test fixtures first). **Keep D2 hand-submit adoption** (~440 LOC) & Swarm bash lexer. **Adopt 2B via incremental 2C**: move **all** personal compute (1-agent REPL, Swarms, and personal Campaign Pools) onto `CounterpartDriver` / `CounterpartPoolBackend` together once Gates A–E pass, collapsing personal GCE to a 15-LOC `LocalProvider`-only login gateway (air-gapped/declined-consent Parsl fallback noted as future work; Facility MEPs remain isolated on `MepDriver` + `MepPoolBackend`).
- **Area 3 (2026-12-21):** Land **4 typed Phase 1 interfaces** (`FacilityCapabilities`/`Meta`, `UepContract`/`SshGateway`, `FacilityContext`, `SchedulerAdapter`), **3-way `jobs.py` split**, **`FacilityManager`** (with per-facility guard + optional `facility=` + multi-facility `hooks/answer.ts`), and **FastMCP-free `Core`**. Keep public MCP tool names & Pydantic wire shapes backwards-compatible across Phases 0–2. Treat **Local Daemon** as a demand-gated Phase 3 capability milestone.
- **One Spend System (`D1–D6`, 2026-12-21 — RATIFIED):**
  - **D1 = (A):** A compute block's yes opens the session's envelope at that block's worst case; each later block's yes adds its own (preserving per-block consent).
  - **D2 = (B):** A compute block's yes raises an open session envelope's cap by its worst case (stated explicitly in the question; campaigns keep their strict no-raise rule).
  - **D3 = (B):** One unit per answer — the envelope/allocation's own unit (matches user balance & 0.1.36 terms; multi-unit sessions shown apart).
  - **D4 = (A):** Mid-run billed figure is `max(scheduler, clock)`, explicitly labelled with its basis (never understates while PBS/`sacct` lags).
  - **D5 = Moot:** `export_handoff` is removed in Phase 0.
  - **D6 = Sequenced:** Steps 1–3 in Phase 0c; Steps 4–5 in Milestone 1b after `FacilityManager` lands.
- **CI & Unit Test Policy (2026-12-21 — RATIFIED):**
  - **Fast vs. slow split:** Add `@pytest.mark.slow` for the ~40–60 real-bash/multi-second tests (local agent iteration runs `-m "not slow"` in ~15–25 s; CI runs **both** fast and slow jobs so zero coverage is lost) + shrink literal 15–30 s unit-test sleeps to injectable ~0.1–0.2 s timeouts (done in Phase 0 so Phases 1–2 immediately benefit).
  - **Incremental cleanup & standing rules:** Extract shared test helpers into `tests/support/` incrementally as each phase touches an area (`test_handoff_phase2b` in Phase 0a, `test_server` in Phase 1). Enforce going forward: **no new `*_rN.py` files** (fold review-round tests into the owning module's test file) and prefer structured Pydantic field assertions over prose `notice` substring matching.
- **Language & Type-Safety Strategy (2026-12-21):** Keep the MCP server in Python, enrolling all new/refactored Phase 1–2 modules in **strict `mypy` + frozen dataclasses + `Protocol` + `typing.assert_never`** (+ AST ratchet tests) for compiler-enforced agentic velocity. Keep a standalone **Go static binary for the node-side `counterpart`** (`linux/amd64` + `linux/arm64`, JSON/HTTPS to Academy Exchange) as a planned future track to eliminate Aurora Lustre 95–120 s startup latency and remote node venvs.
