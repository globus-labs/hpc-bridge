# hpc-bridge — Vault Home

**What this is.** A maintainer's map of hpc-bridge: a Claude Code plugin (FastMCP server) that makes a batch supercomputer feel like a REPL. It reaches a facility one of two ways — stand up (or reuse) a *personal* Globus Compute endpoint on the login node over **one** SSH, or attach to a facility-run **multi-user endpoint with zero SSH** — then dispatches shell work to a warm compute block over Globus Compute's credential-free AMQP path. The one credential it needs is a Globus login, obtained in-terminal.

This vault has two halves:
- **Implemented (ground truth)** — how the code works *today*. It tracks the codebase; update it when the code changes. ← you are here.
- **Planned (transient)** — designed work and refactors; churns as features land. *(phase 2 — will absorb `docs/design/`.)*

> [!info] Reading order
> New here? Read **[[Happy path]]** — a first-time user's path (no config → `list_facilities` → Globus login → attach or bootstrap → run → stop) — then the concepts ([[Two-channel architecture]] → [[Standing up the endpoint]] → [[MEP & templated endpoints]] → [[Facility catalog]]). Then the three seams that shape a new user's first minute: [[login]] (the in-terminal Globus login), [[facility-mep]] (zero-SSH facility endpoints), [[discovery]] (an un-indexed facility). Contributing? Read the [[Vault style guide]] first. Where things stand *today*: `HANDOFF.md` at the repo root and [[V1 release]]. Future direction: [[Cross-harness portability]] (running hpc-bridge beyond Claude Code).

## Concepts — how it works
- [[Two-channel architecture]] — SSH control plane vs AMQP hot path (a facility MEP needs no control plane at all)
- [[Standing up the endpoint]] — bootstrap on a login node · SSH-once · reuse · the first-contact failures a newcomer sees
- [[MEP & templated endpoints]] — manager + per-task UEP template → scheduler block (Slurm/PBS) → compute node; the two senses of "MEP"
- [[Credential seeding]] — why we ship a trimmed `storage.db` (and where the login it trims now comes from)
- [[Warmth, the canary & cold-start]] — what "up" really means; the terminal failures the canary surfaces
- [[Resource shapes & the spend floor]] — `login` vs `compute`; `confirm_spend`; compute-only facilities
- [[Session continuity]] — the cwd/env shim
- [[Cost control]] — idle-release · spend clock · budget gate · draining-only stop on a MEP
- [[Discovery today]] — login-shape probe · the registry · the local cache
- [Resolution ladder](assets/discovery-resolution-ladder.html) *(interactive diagram)* — how `connect_facility` resolves: the Globus login gate first, then session → **registry** → local cache → probe, and where the agent deviates
- [[Facility catalog]] — the public registry (a Globus Search index, read anonymously) → `MachineProfile` or `MEPFacility`; `list_facilities` / `connect_facility`; the resolution precedence

## Modules — `src/hpc_bridge/`
**Server & runtime:** [[server]] · [[login]] · [[login_flow_manager]] · [[runner]] · [[dispatch]] · [[lifecycle]] · [[session_shell]] · [[cost]] · [[models]] · [[profile]] · [[shapes]] · [[discovery]] · [[resources]] · [[terms]] (a block's terms and size, worked out) · [[queues]] (the quick-start queue for a short test; the scheduler's estimated start) · [[notices]] (the words, by the tool that speaks them) · [[batch]] · [[row_engine]] (one row of a batch: template, wrapper, result) · [[sizing]] · [[jobs]] · [[meter]] · [[handoff]] · [[template_render]] (a facility's template, rendered as its endpoint does) · [[pool]] · [[envs]] · [[earlier]] (billed blocks an earlier server process left) · [[reach]] (the reach tools' opt-in, `HPC_BRIDGE_REACH`) · [[agents]] (who is calling) · [[swarm]] · [[confirm]] (swarm phase 2) · [[swarm_sched]] (a swarm's job on the scheduler) · [[swarm_nodes]] (its nodes, over the exchange) · [[counterpart]] (the node program, in roles) · [[node_install]] (its install in the facility home) · [[stewards]] (a job's steward: placement, reads, first-hand words)
**Facility seam:** [[facility-base]] · [[facility-local]] · [[facility-remote]] · [[facility-endpoint_venv]] · [[facility-mep]]
**Bootstrap & state:** [[endpoint]] · [[credentials]] · [[state]] · [[ledger]]
*(The `catalog/` package — `entry` · `search` · `bundled` · `ingest` · `parsers` — is documented in [[Facility catalog]].)*

## Reference
- [[The MCP tools]] — the agent-facing surface (twelve REPL tools and `status`/`cancel`; six tools that start reach work more with `HPC_BRIDGE_REACH=1`)
- [[Plugin packaging]] — `.mcp.json` · `plugin.json` · the `driving-hpc` skill · `hpc-connect` · the fresh-user script
- [[Configuration]] — environment variables
- [[Batch spikes 2026-10-30]] · [[Batch design review 2026-10-30]] — the evidence behind [[Batch and swarm execution]]: the phase-0 spike results (S1, S2, S4, S5, S7, S8; fake cluster, S7 read-only on Delta and Anvil) and the adversarial review the design answered
- [[Batch spikes Polaris 2026-11-30]] — S3 and S6, run live on ALCF Polaris's facility endpoint (≈0.26 node-hours): a pool token gives its own user endpoint, Polaris renders every pool key and fixes the user endpoint's idle exit (D6 lifted where proven), and IRI can cancel a block but not end a pool (D4 deferred)
- [[Scenario itinerary 2026-10-13]] — **every agentic scenario at 0.1.23**: what each guards, its last verdict per operator, the behaviours with no scenario, ranked proposals for new ones, and a free-first sweep plan
- [[Hackathon readiness 2026-10-09]] — **is it ready for the hackathon**: the registry checked against its facilities, the install and simulated jobs under the latest Codex / Pi / Hermes (15/18, failures all the open model's), how the grading stays honest
- [[Using hpc-bridge with hermes-agent]] — drive hpc-bridge from hermes-agent on ALCF (or any model); the 2026-09 recipe + config gotchas (current recipes: `docs/user/other-hosts.md`)
- [[Cross-harness study - gpt-oss-120b vs Claude]] — the first weaker-model study (2026-09-06) and its confound analysis: the OPERATOR dominated the model signal; why those interactive numbers are not a model comparison
- [[Cross-harness benchmark - sonnet-4.6 core pair 2026-09-09]] — **the harness-axis result**: claude-sonnet-4.6 through hermes vs through Claude Code (both over ACP, same client/sim/graders/guidance): 30/30, identical dialogue shape and call counts; process metrics, validity notes, next steps
- [[Handoff - ACP cross-harness 2026-09-07]] — archived thread handoff from the ACP driver's landing (#148): what shipped, the two bugs, the run recipe and gotchas; its blocker was resolved by #150
- [[MEP facilities survey]] — which real facilities run a Globus Compute MEP: registry candidates, their template keys, the unmapped-identity behaviour (2026-09-03)
- [[Model sweep 2026-09-03]] — the cheap-tier agentic model sweep (six new-user scenarios × Opus/Sonnet/Haiku): 29/30 on round 2; what the failures actually were
- [[Model sweep 2026-09-03 block tier]] — the block-tier sweep: stranger's MEP walk 6/6 on all three models; node starvation → the idle-node gate (#69); the human-sim fixes (#70); #39 fires on every SSH bring-up
- [[Security review 2026-09-04]] — the pre-beta security review (three surfaces): the host-trust gap and the host-key decision, the registry governance decision, every finding and what was done
- Code reviews 2026-09-03 — round 1: [[Review 2026-09-03 — bugs]], [[Review 2026-09-03 — code quality]], [[Review 2026-09-03 — dependencies]]; round 2: [[Review 2 2026-09-03 — bugs]], [[Review 2 2026-09-03 — static analysis]], [[Review 2 2026-09-03 — code quality]]

## Planned — design notes (core built; deferred extras remain)
- [[Live facility testing]] — **decided 2026-12-08; stage 1 built 2026-12-11** (`live/`, branch `feat/live-facility-badges`): a scripted runner checks every facility the maintainer can reach at three levels (connects, runs, full) under the standing budget, after one sign-in round; results on an orphan `facility-status` branch, built from an allow-list (never raw output); the README opens with a tile drawn there (hpc-bridge's wordmark over one pill per facility known good, each route's mark aging daily; 2026-12-12, L33), linked to a status page. Stage 1 is the free part: the manifest, the sign-in round, `connects` on both routes, the tile and page; `runs` and `full` (billed) are stage 2. Follows [[Facility routes]]
- [[Facility routes]] — **decided 2026-12-08, built** (branch `feat/facility-routes`; the live free checks and the seed's ingest pending): a registry entry offers two routes into one facility, its own multi-user endpoint (no SSH, compute only) and a personal endpoint over SSH (everything works); the agent proposes by intent, the user confirms; a facility endpoint states its limits up front; first personal routes Anvil, Delta, Polaris (free live checks)
- [[Batch and swarm execution]] — **designed 2026-10-30; phase 1 BUILT 2026-10-31** ([[batch]], [[ledger]]) (branch `feat/batch-phase1`: the durable ledger and `run_batch` / `status` / `cancel` on the session's confirmed block); phases 2–4 (envelope and Jobs mode, campaign pools, shared service) designed, not built; spikes in [[Batch spikes 2026-10-30]], review in [[Batch design review 2026-10-30]]
- [[Agent swarms]] — **designed 2026-12-02, not built**: a harness's swarm (first: Antigravity's swarm mode) with a node and a persistent session per agent, first on ALCF Aurora (test app: enzyme reaction modelling). Each node's work goes through an Academy counterpart in the job (the steward generalised); the lifecycle through Jobs mode over the login shape; a swarm core in-process (one envelope confirmed out of band, a per-agent max, assignment, leases, a dead-man switch, accounting). Two modes: separate jobs, and one N-node job divided (Aurora's and the pilot's). The user's decisions D7–D17; phasing starts with a free Antigravity probe spike and ends with a 2–4 node Aurora pilot before 2027-01-17
- [[Job stewards]] — **spiking (2026-12)**: a tiny Academy agent in every job hpc-bridge writes, never a Compute task, as phase 3b's second stop channel. Tier 1 done (fake clusters, 2026-12-01): A2 (a steward in `job.sh`: up 0.25 s after the script starts, `ending` within milliseconds on scancel and walltime), A5 (5,000 stewards on one exchange; 80 MB per steward process), A6 (Slurm and PBS on one exchange; a cut facility does not stall the other), A7 (the credential as a 0600 file; rotation without a restart). Ends with what it decides for phase 3b; A8/A9 (real facilities) not run
- [[Block environments]] — **PR 3 built and reviewed 2026-11-05; its live cells pass** ([[envs]]): `env` on ensure_endpoint_up, run_batch, submit_job and export_handoff. It takes an existing env (`activate`) on any facility, or one built from requirements on an endpoint hpc-bridge stood up over SSH (built on the login node, free; activated per command, row and job; no new block on a switch). Building on a facility endpoint (pass-through, worker_init fallback) is PR 4 (branch `feat/block-envs-mep`), after a live check. The note has the rulings as built, the split, and the follow-ups
- [[Resource requests]] — **built 2026-10-24, live checks pending**: a block asks for a slice of a node (cores, memory, GPUs per node) or whole nodes, the spend question proposes a slice on a per-core partition (D3), N nodes are one shell on the first node (D2); discovery classifies partitions per-core / whole-node; module [[resources]]
- [[Next priorities 2026-10]] — **the ordered work list after the hackathon push**: 18 items for UX, stability and usefulness, cheapest-for-the-value first (strategy tick, output truncation, honest Esc/stop, walltime …), each with effort, usefulness and the code evidence
- [[Per-architecture endpoint venvs]] — designed, not built: a venv per CPU architecture, so a compute partition unlike the login node can run an endpoint hpc-bridge stands up over SSH (today it fails at once with a message naming both; a facility's own multi-user endpoint is not affected)
- [[V1 release]] — **the plan of record** for the sprint (scope, tiers, what's ticked); reorient here when a task runs long
- [[ACP interactive benchmark driver]] — the cross-harness benchmark's plan of record: the agent-agnostic ACP driver, the human-sim turn policy, trace sources per harness, the Claude-Code-over-ACP operator, the refined objective (like models through a variety of harnesses) and the ordered next steps
- [[Facility self-description via Compute]] — scoping (2026-09-22): can facilities describe themselves through their multi-user endpoint instead of the external index? Measured: `get_endpoints(role="any")` lists every public MEP (57), metadata (template, schema, config) is readable for any UUID, nobody uses `description`; design = standard JSON-Schema keywords + an `x-facility` block, a login-shape MEP for dynamic probes, the index demoted to cache/fallback
- [[Cross-harness portability]] — running hpc-bridge beyond Claude Code: what is host-neutral, the two portability levers (guidance delivery, the server-side spend gate), the harness matrix
- [[In-terminal Globus login]] — design + live findings for the login that is now built ([[login]]; Tier-2 B, [#48](https://github.com/globus-labs/hpc-bridge/issues/48))
- [[Endpoint reuse and MEP integration]] — the zero-SSH ladder: Phase 1 (reuse our own, [#20](https://github.com/globus-labs/hpc-bridge/issues/20)) and Phase 2 M1 (facility MEPs, [#41](https://github.com/globus-labs/hpc-bridge/issues/41)) both **shipped**; M2 (consent) deferred to V1.x; plus the live record of the no-account failure
- [[Discovery channel model]] — the target model: channels, the provide-vs-discover matrix, the principles. Remaining, untracked since [#7](https://github.com/globus-labs/hpc-bridge/issues/7) closed as not planned (2026-12-13): per-channel ablation flags + the resolution trace
- [[Globus index discovery channel]] — the catalog resolver + agentic selection + the raw-SSH discover-then-confirm sweep (all built); the 2026-09-03 flip to the anonymous public registry. Remaining, untracked since [#7](https://github.com/globus-labs/hpc-bridge/issues/7) closed: seed-emission / write-back for curation
- [[MFA and interactive SSH auth]] — Duo/MFA + password facilities without the agent ever handling a secret: the pre-open ControlMaster hand-off (`needs_preauth`, **built**) + the non-secret push relay (not planned) ([#3](https://github.com/globus-labs/hpc-bridge/issues/3), closed as done 2026-12-13)
- [[Aurora (PBS + bastion) bring-up]] — the first PBS + bastion/MFA facility: two-hop ProxyJump, the management-hostname pin fix, the discovered `hsn0`/`filesystems=home:flare` config. SSH/PBS path proven live; compute block validated-pending an Aurora allocation
- [[New-user testing (clean-session)]] — `agentic/clean-session.sh` (a pristine Claude Code session) and `scripts/fresh_user_session.sh` (a pristine *Globus* user: no tokens, no cache) — the host-side counterparts to the Docker harness
- [[REPL-like interaction benchmark]] — what "REPL-like" means without reference to hpc-bridge (P1–P7), the scripted protocol that tests the claim on a warm compute block, and the local-Bash baseline it is measured against (built, not yet run live)
- [[Agentic testing - Plan B (runtime sandbox)]] — the live-agent regression harness (`agentic/`): the jail, invariants, scenarios, pool isolation, the fake cluster; with [[Agentic testing - Plan A (cluster cost accounting)]] (cluster side) and [[Agentic testing - Plan C (human-in-the-loop)]] (the simulated user)

*(Persistent SSH / ControlMaster shipped — see [[facility-remote]].)*

## Meta
- [[Vault style guide]] — how to write & maintain these notes (for contributors and agents)
- [[Demos]] — archived, version-stamped demos from older conceptualizations

---
> [!note] Status
> **Section 1 (implemented) is complete** — all Concept, Module, and Reference notes track the codebase as of the 2026-09-03 audit (`main` after [#50](https://github.com/globus-labs/hpc-bridge/issues/50): in-terminal login, public registry, stranger's-walk fixes), with [[Happy path]] as the end-to-end spine. **Section 2 (Planned)** carries the design records for what shipped and the plan of record ([[V1 release]]); the rest of `docs/design/` is absorbed as work proceeds.

> [!note] The server split (2026-09-03)
> `server.py` is now the FastMCP app + orchestration only; the runtime lives in [[context]], [[config]], [[notices]], [[cost]], [[binding]], [[scheduler_ops]], [[warmth]], [[login_gate]] and [[connect]] — see [[server]] for the map and [[Review 2026-09-03 — code quality]] §1 for the plan that produced it.
