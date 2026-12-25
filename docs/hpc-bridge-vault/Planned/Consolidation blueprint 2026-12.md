# `hpc-bridge` Consolidation Blueprint & Stage-by-Stage Developer Handoff

> [!note] 2026-12-25 (Stage 11)
> Stage 11 (`PR 2.3`) is built: a personal route's session block and campaign pools are node jobs, and the SSH-Parsl compute stack is deleted ([[counterpart_driver]], [[counterpart_pool]]).

> [!note] Status at v0.1.39 (2026-12-21)
> The plan below is copied as written (less its note on copying it here); its critique is [[Consolidation critique 2026-12]]. Since it was written: Gate A's file route landed in [#417](https://github.com/globus-labs/hpc-bridge/pull/417); part of Gate B (the swarm role's retries, the listen reopen) landed in [#420](https://github.com/globus-labs/hpc-bridge/pull/420), not #413; the install command had grown to 83 KiB, about 2.6 KB under its bound, when the rest of Gate A landed (Stage 10a, PR 2.2a, 2026-12-23): the files go by `submit_function` ([[counterpart]] `lay_down`), the command is ~4 KB, and the venv is keyed by `uname -m` ([[node_install]]). The rest of Gate B landed in Stage 10b (PR 2.2b, 2026-12-23): the swarm's transport and refused-credential recovery, the rotation counting swarms, and the rule that keeps a later-expiring credential ([[counterpart]]); a swarm's 47 h bound is unchanged. Gate C landed in Stage 10c (PR 2.2c, 2026-12-23), with the chunk result files the pool backend needs: options of the node program that no swarm asks for ([[counterpart]]).
>
> Stage 9 landed in [#435](https://github.com/globus-labs/hpc-bridge/pull/435) (PR 2.1, 2026-12-24): `batch.py` and `pool.py` are one queue ([[work_queue]]) over the two backend protocols ([[pool_backend]]), with the Parsl user endpoint kept as the backend on SSH (`parsl_pool.py`, deleted by Stage 11) and on a facility endpoint ([[mep_pool]]). Left for Stage 10d (PR 2.2d): `CounterpartPoolBackend` behind the same queue, and with it the charge a closed campaign keeps at its worst case.

> **Execution Baseline:** `globus-labs/hpc-bridge` `main` @ `f0cd5430` (`v0.1.39`, 72,154 LOC across `src/hpc_bridge/`). Audited at `bfab500a` (`v0.1.37`, 70,010 LOC) across 2 adversarial review rounds (5 independent critics).
> **Core Goal:** Simplify and consolidate `hpc-bridge` around its foundational function — **managing HPC slices and providing them as governed resources for pools of agents (or one agent)** — while preserving zero-SSH Facility MEPs, spend/stop honesty, and public MCP wire compatibility.

---

## Part 1: Bird's-Eye Figures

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

## Part 2: Ratified Architectural Decisions (Zero Open Calls)

1. **Three-Plane Target (`Option A + 2B via Incremental 2C`):**
   - **Personal Login Gateway:** Keep Globus Compute `LocalProvider` on the login node (MFA-free after 1 SSH bootstrap), collapsing `facility/remote.py`'s ~487 LOC of Slurm/PBS Parsl compute templates down to a single **~15-LOC static `LocalProvider`-only template** (identical for Slurm and PBS).
   - **ALL Personal Compute (`CounterpartDriver` + `CounterpartPoolBackend`):** Unify **1-agent REPL slices, Multi-Agent Swarms, AND Elastic 0..N Personal Campaign Pools** onto direct `sbatch`/`qsub` + hardened Academy `counterpart.py` in one atomic cutover (Phase 2.3) once Gates A–E pass. Air-gapped BYO / declined-consent Parsl fallback is **deferred to future work**.
   - **Facility MEPs (`MepDriver` + `MepPoolBackend`):** Remain cleanly isolated on zero-SSH Globus Compute client + `template_render.py` + `fit_facility_pool` + `StewardChannel`.
2. **Mode Pruning & Retention:**
   - **Remove `export_handoff`** (`loam` retired): extract ~300 LOC shared across 4 non-handoff callers (`facility/mep.py`, `pool.py`, `stewards.py`, `notices/phrases.py`) + shared fixtures in `test_handoff_phase2b.py`, then delete the remaining ~1,480 LOC + `handoffs=` stop/teardown plumbing + `hooks/agent_stamp.py` entry + `hoff-` regexes + `handoff_checks.py`.
   - **Keep D2 Hand-Submit Adoption (~440 LOC) & Bash Submit-Lexer (~800 LOC):** Lexer is load-bearing for Swarms fail-closed security; removing D2 introduces 5 regressions against spend/stop honesty.
   - **Unify `batch.py` + `pool.py` → `work_queue.py`** (~2.9–3.1k LOC over `PoolBackend`), preserving `pilot` sizing, `slot_token` CPU/GPU pinning, `fit_facility_pool`, and `StewardChannel`.
3. **Public MCP Surface Stability:**
   - Keep all 20 remaining MCP tool names and serialized Pydantic field names backwards-compatible across Phases 0–2 (9,477 LOC of `agentic/harness/` graders and hooks pin them). Only delete `export_handoff`/`handoffs=` (Phase 0) and add optional `facility: str | None = None` to stateful tools + multi-facility `hooks/answer.ts` (Phase 1).
4. **Typed Seams & Strict Typing (Phase 1–2 Standard):**
   - Introduce 4 typed protocols before `FacilityManager`: `FacilityCapabilities` + `FacilityMeta`, `UepContract` + `SshGateway`, `FacilityContext`, and `SchedulerAdapter` (`sched_adapter.py`) — eliminating 215 duck-typed `getattr`s, 111 overloaded `_has_login_shape` checks, and ~85 of 109 `== "pbs"` checks.
   - Enroll **all new/refactored modules** (`uep_template.py`, `sched_adapter.py`, `sched_channel.py`, `governance.py`, `sched_jobs.py`, `facility_manager.py`, `core.py`, `reconciler.py`, `work_queue.py`, `slice_manager.py`) in strict `mypy` (`pyproject.toml` `[tool.mypy.overrides]`), using frozen dataclasses, `Protocol`s, `typing.assert_never`, and AST ratchet tests.
5. **One Spend System (`D1–D6` — Ratified):**
   - **D1 = (A):** REPL compute block yes opens the session's envelope at that block's worst case; each later block's yes adds its own.
   - **D2 = (B):** REPL compute block yes raises an open session envelope's cap by its worst case (campaigns keep strict no-raise).
   - **D3 = (B):** One unit per answer (the allocation's own unit; multi-unit sessions shown apart).
   - **D4 = (A):** Running row's mid-run billed figure is `max(scheduler, clock)`, explicitly labelled with its basis.
   - **D5 = Moot** (`export_handoff` deleted); **D6 = Sequenced** (Steps 1–3 in Phase 0c, Steps 4–5 in Milestone 1b).
6. **CI & Unit Test Policy (Ratified):**
   - Add `@pytest.mark.slow` to the ~40–60 real-bash / multi-second unit tests (`-m "not slow"` gives a ~15–25 s local/agent inner loop; CI runs **both** fast and slow jobs) and replace literal 15–30 s sleeps with injectable ~0.1–0.2 s timeouts in Phase 0.
   - Extract shared helpers out of `test_*.py` into `tests/support/` incrementally as each phase touches an area (`test_handoff_phase2b` in Phase 0a, `test_server` in Phase 1).
   - Standing rules: **no new `*_rN.py` files** (fold regressions into the owning module's test file) and prefer structured Pydantic field assertions over prose `notice` substrings.
7. **Process Model & Future Polyglot Track:**
   - Keep `Core` strictly FastMCP-free in Phase 1. Treat the **Local Daemon** (+1.2–2.0k LOC) as a **demand-gated Phase 3 capability** (for cross-chat/detached autonomy, per `Agent swarms.md` D9 — not a simplification phase; retain SQLite WAL for `confirm`/`close`/`dashboard` CLI tools and crash/MEP recovery in `earlier`).
   - Keep the MCP server in **Python**; retain a standalone **Go static binary for the node-side `counterpart`** (`linux/amd64` + `linux/arm64`, JSON/HTTPS to Academy Exchange) as a planned future track (<1 s Aurora Lustre boot vs. 95–120 s, ~10 MB RAM, zero remote node venvs).

---

## Part 3: Stage-by-Stage Developer Agent Prompts (Phase 0: Stages 1–4)

> **Conventions (`CLAUDE.md`):** Always work on a feature branch off `main` and open a squash-merged PR; never commit directly to `main`; keep the vault in step when behaviour changes; end commits with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

### Stage 1 (`PR 0.0` — Fast Unit-Test Inner Loop)
```text
Read `docs/hpc-bridge-vault/Planned/Consolidation blueprint 2026-12.md` (Section 6 & Phase 0).
On a new branch off `main` (`v0.1.39`), implement PR 0.0 only:
1. Register a `slow` pytest marker in `pyproject.toml` and tag the ~40–60 real-bash / multi-second unit tests (including `test_anvil_live_findings_node.py`, `test_batch_sizing*.py`, `test_swarm_phase3.py`, `test_steward_node.py`, `test_pilot_findings_r1.py`, and other >5 s subprocess/sleep tests) so `pytest -m "not slow" -q -n auto` finishes in ~15–25 s.
2. Update GitHub Actions CI so both fast (`-m "not slow"`) and slow (`-m slow`) legs run with zero lost coverage.
3. Replace literal 15–30 s sleeps in `test_stewards.py`, `test_swarm_phase3.py`, `test_optional_exchange_consent_r1.py`, and `test_train_c_consent_words.py` with injectable ~0.1–0.2 s timeouts in tests.
4. Do NOT touch `handoff.py`, `jobs.py`, or any product behaviour.
Run full `pytest -q -n auto`, `pytest agentic/harness/test_invariants.py -q`, `uv run ruff check .`, and `uv run --with mypy python -m mypy`, and report before/after wall-clock time for the fast loop.
```

### Stage 2 (`PR 0a` — Pure Extraction of Shared UEP Helpers & Handoff Test Fixtures)
```text
Read `docs/hpc-bridge-vault/Planned/Consolidation blueprint 2026-12.md` (Phase 0 & Section 5).
On a new branch off `main`, implement PR 0a only (pure move, zero behaviour change):
1. Extract the ~300 LOC of shared UEP template/schema/directive/idle-exit helpers out of `src/hpc_bridge/handoff.py` (`read`, `_UNSET`, `usable_cpus`, `workers_of`, `walltime_of`, `unsent_value`, `uep_exit`, `uep_exit_of`, `skipped_end`, `HEARTBEAT_S`, `_schema_problem`, `template_directive`, `_directive_problem`, and their supporting constants) into a new `src/hpc_bridge/uep_template.py`.
2. Enroll `hpc_bridge.uep_template` in strict `mypy` (`pyproject.toml` `[tool.mypy.overrides]`).
3. Update all 4 non-handoff callers (`facility/mep.py`, `pool.py`, `stewards.py`, `notices/phrases.py`) plus `handoff.py` itself to import from `uep_template.py`.
4. Extract all shared test fixtures currently imported from `tests/test_handoff_phase2b.py` (used by ~19 test files) into `tests/support/` and update those importers.
5. Do NOT delete `export_handoff` yet. All unit tests, harness invariant tests, `ruff`, and `mypy` must pass unchanged.
```

### Stage 3 (`PR 0b` — Delete `export_handoff`)
```text
Read `docs/hpc-bridge-vault/Planned/Consolidation blueprint 2026-12.md` (Phase 0 & Area 3.1).
On a new branch off `main`, implement PR 0b only:
1. Delete `src/hpc_bridge/handoff.py`, the `export_handoff` MCP tool registration, `handoffs=` args on `stop_endpoint`/`teardown_endpoint`, `EndpointStatus.handoffs`, `HandoffRef`, `display._handoff`, `hoff-` regexes (`display.py`, `hooks/answer.ts`), `"export_handoff"` in `hooks/agent_stamp.py`, `agentic/harness/handoff_checks.py`, `tests/test_handoff_*`, and handoff sections in `SKILL.md`, `reach.md`, and vault docs (`Home.md`, `The MCP tools.md`, `Modules/handoff.md`).
2. Keep untouched: `scheduler_ops._scoped_release_cmd` (still used by `pool.py`), `AppCtx.env_repair_handoff` / `connect._preauth_handoff` (SSH auth handoffs, unrelated), and D2 hand-submit adoption (`jobs.py` + bash submit-lexer).
3. Run `pytest`, `agentic/harness/test_invariants.py`, `ruff`, `mypy`, and `hooks/display.test.tsx`.
```

### Stage 4 (`PR 0c` — `One spend system` Steps 1–3)
```text
Read `docs/hpc-bridge-vault/Planned/One spend system.md` (§6 Steps 1–3) and `docs/hpc-bridge-vault/Planned/Consolidation blueprint 2026-12.md` (ratified decisions: D1=A, D2=B, D3=B, D4=A).
On a new branch off `main`, implement Steps 1–3 only:
1. One labelled billed figure per row (shared across swarm status, envelope `spent`, and dashboard; envelope says when meter last read).
2. Meter linked `pool_block` reservations via `meter.py` instead of charging worst case at stop.
3. One shared cost-line terms writer across BlockTerms, JobTerms, CampaignTerms, and SwarmTerms (bringing the allocation's own unit to job/campaign/swarm terms).
Standing test rules: do NOT create any new `*_rN.py` files (fold tests into owning module test files) and assert structured model fields rather than prose `notice` substrings. Run `pytest`, `test_invariants.py`, `ruff`, and `mypy`.
```

---

## Part 4: Stages 5–11 Roadmap & Reviewer Checkpoints (Phases 1–2)

Launch Stages 5–9 **serially** (core seams touch shared state). Stage 10's Gates A–D can run **in parallel**.

| Stage | PR & Scope | Key Deliverables | Reviewer Checkpoint Before Merging |
|---|---|---|---|
| **Stage 5** | **`PR 1a`** — Typed Facility & Scheduler Seams | Add `FacilityCapabilities`, `FacilityMeta`, `UepContract`, `SshGateway` (`facility/base.py`) and `SchedulerAdapter` (`sched_adapter.py`: `SlurmAdapter` + `PbsAdapter`). Enroll in strict `mypy`. Migrate 215 `getattr(app.facility, …)`, 111 `_has_login_shape(app)`, and ~85 `== "pbs"` checks. | AST ratchet test passes (`0` `getattr(app.facility, …)` & `0` `_has_login_shape`); `counterpart.py:1097` stays standalone (no `hpc_bridge` import); `mypy` strict green. |
| **Stage 6** | **`PR 1b`** — 3-Way Split of `jobs.py` | Split `jobs.py` (5.8k LOC) cleanly into strict-`mypy` modules: `sched_channel.py` (shared login/directives/pricing), `governance.py` (envelopes/ceilings/meter/reservations), and `sched_jobs.py` (`submit_job`, arrays, deps, `adopt`, D2). | Pure extraction; D2 (~440 LOC) & Swarm bash lexer untouched; zero circular imports; all tests green. |
| **Stage 7** | **`PR 1c`** — `FacilityManager`, FastMCP-Free `Core` & `Reconciler` | Replace global `app.facility` with `FacilityManager` (`facilities[key] -> FacilityContext` with per-facility lock & per-facility lifecycle guard). Add optional `facility=` to stateful MCP tools; update `hooks/answer.ts:230–258` `Bound` to be multi-facility aware; key `pending_preauth` by `(agent_scope, facility)`; add `elsewhere` to `stop_endpoint()`; fan out `_forget_identity_verdicts`/`note_wake`; move `login_landed`/`exchange_note` off shared `AppCtx` strings; move `binding._PINNED*` onto `FacilityManager`. Extract `Core` + 1 `Reconciler` (removing `batch.py`'s 4 module callbacks). Extract `test_server.py` helpers into `tests/support/`. | Scripted fake-cluster sweep green; concurrent 2-facility test passes with zero `call_in_flight` collisions; `hooks/display.test.tsx` green; `batch.py`/`pool.py` loops NOT rewritten here; public MCP tool names & wire fields unchanged. |
| **Stage 8** | **`PR 1d`** — `One spend system` Steps 4–5 (Milestone 1b) | Every REPL compute block opens/raises a block-sized session envelope (ratified `D1=A, D2=B, D3=B, D4=A`); `session_spend` becomes a ledger view; `stop`/`cancel` iterate active ledgered allocations generically instead of per-kind readers. | Fake-cluster sweep green across Slurm, PBS, MEP, and Swarm profiles; spend-honesty invariants verified (never understate, never mix units, `down` only on confirmed cancel). |
| **Stage 9** (landed, #435) | **`PR 2.1`** — Unified `WorkQueue` over `PoolBackend` (2C Step 1) | Replace `batch.py` + `pool.py` (6.3k LOC) with strict-`mypy` `work_queue.py` (~3.1k LOC) over `PoolBackend`, keeping existing Parsl UEP backend passing for SSH & MEP first. Preserve `pilot` sizing, `slot_token` CPU/GPU pinning, `fit_facility_pool`, and `StewardChannel`. | Fake-cluster SSH (`default`) + MEP (`pbs_mep`) sweeps green; `run_batch` and `open_campaign` MCP contracts unchanged. |
| **Stage 10** | **`PR 2.2a–d`** — Gates A–E & `CounterpartPoolBackend` *(parallelizable)* | **Gate A:** Move `node_install.py` upload onto `#354` file route / `submit_function` + `uname -m` arch check.<br>**Gate B:** Move `counterpart.py` `run_swarm` onto `steward_factory()` (`_auth_method=None`, `CredentialWatch`, 403 recovery, rotation >47 h, fix cred clobbering).<br>**Gate C:** Reuse `session_shell.wrap()` + `envs.py` in `Node._run`, separate stdout/stderr, add `--idle-s` + `Steward.end_command` backstop, per-core `resources.py` slices, fix `whole_node=True` telemetry, lead-only `nodes > 1`.<br>**Gate D:** Live egress test on `Sophia` (add `node_proxy`), `Perlmutter`, `DeltaAI`, `Crux`.<br>**Gate E:** Document superseding v0.1.37 optional exchange on personal compute + benchmark ALCF startup.<br>**Pool Backend:** Fix `TAIL_CHARS=8000` via chunk result files & build `CounterpartPoolBackend` (~350–500 LOC elastic 0..N scaler + runaway breaker). | All 5 gates verified; 64-row chunks return zero truncated `HPCB_RESULT` lines; Aurora fake-cluster swarm + pool cells green. |
| **Stage 11** (built, 2026-12-25) | **`PR 2.3`** — Atomic 2B Cutover & SSH-Parsl Deletion | Flip **both** personal 1-agent REPL and personal Campaign Pools onto `CounterpartDriver` / `CounterpartPoolBackend` together. Immediately delete ~1,100 LOC of SSH-Parsl compute stack: collapse `facility/remote.py` to ~15-LOC `LocalProvider`-only template, delete `scheduler_ops.py` L34–1373 (1,340 LOC), delete `resources.slurm_wire`/`pbs_wire`, `SentCheckStore`, `LetGoRow`, and SSH Parsl pilot forensics in `warmth.py`/`earlier.py`. Trim dead Parsl prose from `SKILL.md`/`reach.md`. | AST ratchet forbids SSH compute templates in `facility/remote.py`; `teardown_endpoint` no longer kills running personal campaigns; full scripted fake-cluster sweep + small billed live check (Anvil/Polaris/Aurora personal + MEP) green. |

---

## Part 5: Non-Negotiable Guardrails & Future Tracks

- **Invariants every PR must preserve:**
  1. **Spend honesty:** Never understate; never mix units; atomic SQLite reservation before admit; scheduler accounting is authoritative; `down`/`spend_stopped=True` only on confirmed cancel.
  2. **Two-tier consent:** In-chat `confirm_spend=True` for single-agent work; out-of-band signed Globus `hpc-bridge confirm` for multi-agent swarms.
  3. **Zero-SSH Facility MEPs & MFA-once Personal Routes:** Never regress Polaris/Crux/Anvil/Delta MEPs or ControlMaster + login-gateway MFA-once.
  4. **Hermetic testability & strict typing:** `Core` runs in-process for `pytest`; every PR passes fast+slow `pytest`, `agentic/harness/test_invariants.py`, `ruff`, and `mypy`.
- **Deferred Future Tracks (do NOT pull into Phases 0–2):**
  - **Phase 3 Local Daemon** (+1.2–2.0k LOC, demand-gated per `Agent swarms.md` D9: Windows IPC, `<104 B` path guard, per-proxy `proxy_session_id` Rule 3 isolation, streaming `_heartbeat`/`_stop_cancelled`, `min` ceiling for `HPC_BRIDGE_ENVELOPE_MAX`, per-call `SSH_TTY`/`SSH_AUTH_SOCK`, upgrade handshake, WAL retained).
  - **Go Node-Counterpart Binary (`counterpart-go`):** Cross-compiled static binary (`linux/amd64`, `linux/arm64`) speaking JSON/HTTPS to Academy Exchange (<1 s Aurora Lustre boot vs. 95–120 s, ~10 MB RAM, zero remote node venvs).
  - **Air-gapped BYO / declined-consent fallback** (Parsl fallback or login-node relay), **Option B** (replacing 15-LOC personal GCE with `counterpart --role login`), **Event-driven waits**, **Utilisation feedback**, and **Globus Transfer** (Pattern 6).
