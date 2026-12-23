# One spend system: every billed thing a reservation in an envelope

> [!abstract] In one line
> Proposed 2026-12-20; steps 1–5 built by 2026-12-22. Before it, hpc-bridge counted spend in two systems that shared no code, unit or source of truth. The **session spend clock** ([[cost]]) counted the REPL compute block from what hpc-bridge saw. The **envelope ledger** ([[jobs]], [[ledger]]) held reservations for jobs, campaigns and swarms, metered from the scheduler. The REPL block entered the ledger only when an envelope happened to be open, and a handoff never did (it was deleted in consolidation Stage 3). The proposal: every billed thing becomes a reservation in an envelope. That gives one ledger of holds, one "billed now", one "held against your caps", one stop, one proposal path, one meter and one terms writer. The session clock becomes a view over the ledger. Consent stays two-tier.

> [!success] Status, 2026-12-22: steps 4 and 5 built (consolidation Stage 8, PR 1d)
> Every confirmed compute block is a reservation, `session_spend` is a view over the ledger's rows, and the stop reads one list. §6 says how each was built. §1 describes the system before.

> [!success] Status, 2026-12-21: steps 1–3 built (consolidation Stage 4, PR 0c)
> The user ratified the decisions (§7): **D1 = A, D2 = B, D3 = B, D4 = A**; D5 is moot (the handoff was deleted in Stage 3); D6: steps 1–3 now, steps 4–5 in a later stage (the consolidation blueprint's Stage 8). Built: **step 1** — one labelled billed figure per row (`meter.billed`, read through `governance.row_billed` by the envelope's `spent`, a swarm's status and the telemetry page; the envelope says when the meter last read, `EnvelopeInfo.read_at`, and how much of `spent` is clocks, `spent_clock`, or worst cases, `spent_worst_case`); **step 2** — a linked `pool_block` reservation is metered (`governance.ticked`), and a stop charges its worst case only when nothing ever read it; **step 3** — one cost-line writer (`terms.cost_line`) for BlockTerms, JobTerms, CampaignTerms and SwarmTerms, so a Job's, a campaign's and a swarm's terms state the allocation's own unit (`max_charge`, `charge_unit`, `charge_basis`). Steps 4 and 5 were built later (the status above); step 6 is moot, since the handoff was deleted in Stage 3. The rest of this note is the proposal as written; §6 marks what is done. Modules: [[meter]], [[jobs]], [[terms]], [[swarm_nodes]], [[telemetry]], [[ledger]].

_Design note, 2026-12-20, against `main` at a8d20fd. Docs only: no product code changed. The user asked for it on 2026-12-18, as a proposal to discuss. Every claim about today was checked in the code (symbols cited). The Aurora evidence is described without hosts, job ids, usernames or accounts._

## 0. The calls in brief

1. **Every billed thing is a row in the ledger's `job` table, inside an envelope.** Jobs, campaigns and swarms already are. The REPL block and the handoff join them.
2. **The rules stay.** Never understate, never mix units, reserve before you admit, and the scheduler is the record ([[Cost control]]).
3. **Each row has one billed figure and says where it came from:** the scheduler's reading (and when it was taken), or the clock. `session_spend`, the envelope, the swarm's status and the dashboard all read that one figure.
4. **Consent stays two-tier:** a yes relayed by the agent for single-agent work, and the user's own signed `hpc-bridge confirm` for swarms. An envelope admits a reservation only on the kind of yes that opened it (§4).
5. **Little changes for a user:** the same questions, the same stop, familiar words. Swarms stay opt-in reach (§5).
6. **This builds no new model.** The modelling review rejected a new evidence-log fold for spend (M2) because "the reach meter already is that model". This note puts the REPL block into that existing model.
7. **Six steps, smallest first, each shippable alone,** with no migrations (§6). Six decisions for the user (§7).

## 1. Today

| Path | Proposed (terms writer) | The user's yes | Metered by | Holds against the caps | Stops |
|---|---|---|---|---|---|
| **REPL compute block** (`ensure_endpoint_up`, then `run_shell`) | `needs_confirmation` with `BlockTerms` (`terms.block_terms`). The cost is in the allocation's own unit where the registry states one (`resources.in_units`). | `confirm_spend=True`, for one block. The next block after a reap or an idle release asks again (`warmth._mark_reaped`). | **The session clock:** node-hours from when a worker was seen up (`cost._settle_billing`, `cost._total_session_spend`). It never reads the scheduler. | **Nothing,** unless this session's envelope is open on an SSH endpoint. Then the block becomes a `pool_block` reservation at its worst case (`governance.block_admission`), and is never metered (`governance.NOT_TICKED`). A stop charges it that worst case (`governance.close_admission`). | `stop_endpoint` (a cancel over the login shape; on a facility endpoint, no cancel and `draining`), or idle release |
| **`run_batch`** | The REPL block's terms (a derived block: `needs_sizing`, then `needs_confirmation`) | The block's `confirm_spend=True`. A batch paused by the block's end resumes only on a new yes. | The session clock: it rides the REPL block. With `campaign_id`, the campaign's pool. | As the REPL block | `cancel("batch-…")` ends the rows, not the block |
| **`submit_job`** | `governance.propose` (the shared proposal, [#278](https://github.com/globus-labs/hpc-bridge/issues/278)) → `JobTerms` (`sched_jobs.terms_of`) plus the envelope it would open | `confirm_spend=True` opens the session's envelope. Later jobs that fit are admitted at once. | **The scheduler:** `governance.tick` → [[meter]] → `governance.record_reading` | Its worst case until it is read, then `charged + committed` (`ledger.job_hold`) | `cancel("job-…")`, `cancel("env-…")`, the envelope's deadline (drain or abort), `stop_endpoint(jobs=…)` |
| **`open_campaign`** | The same `governance.propose` → `CampaignTerms` ([[work_queue|pool]]; the figures now [[pool_terms]] and each pool's `plan`) | `confirm_spend=True`. Inside an open envelope, no ask. | Not per block: at close, the reservation is charged its whole worst case (`pool._close_reservation`) | The pool's whole-life worst case (`pool.worst_case`) | `cancel("camp-…", drain/abort)`, the deadline, `stop_endpoint(campaigns=…)`. On a facility endpoint: drain only. |
| **`open_swarm`** | `swarm.terms_for` → `SwarmTerms` | **The user's own `hpc-bridge confirm swm-…`:** a fresh Globus sign-in whose signed token is verified (`swarm._consent`, [[confirm]]). A relayed yes opens nothing. | Its own look (`swarm_sched._meter`, through the same writer `record_reading`). Its status shows a **second** figure (`swarm_nodes._billed_node_hours`). | Its job's reservation, in an envelope of its own (`approved_by` = the swarm id, `swarm_sched._submit`) | `cancel("swm-…")`, `hpc-bridge close`, the dead-man switch, `stop_endpoint(swarms=…)`, or the deadline: sign-in `iat` + `deadline_hours` (`swarm._deadline`) |
| **`export_handoff`** (deleted in consolidation Stage 3) | `HandoffTerms` | `confirm_spend=True` | Nothing after its canary (`enforced_by: "uec-bounds-only"`) | None | `stop_endpoint(handoffs="cancel")`, or its expiry |
| **The envelope itself** | Opened with its first job or campaign (`governance.propose`, `open_envelope`) | That call's yes | The sum of its rows (`ledger.envelope_hold`) | Its cap. `HPC_BRIDGE_ENVELOPE_MAX` sums the open envelopes (`governance._ceiling_room`, `swarm_sched.ceiling_refusal`). | `cancel("env-…", mode)`, its deadline. Any stop closes admission (`governance.close_admission`). |

A hand `sbatch` or `qsub` run through the shell has the same shape as the REPL block. It is gated and adopted only while an envelope is open (`sched_jobs.gate_envelope`); otherwise it gets an advisory only.

**The overlaps:**
- **Five terms writers** (`terms.block_terms`, `sched_jobs.terms_of`, `pool`'s `CampaignTerms`, `swarm.terms_for`, `HandoffTerms` — deleted in consolidation Stage 3), in **three unit conventions**. A block's terms use the allocation's own unit (GPU-hours on Delta). A job's, campaign's or swarm's use `resources.rate_of`'s billing units or node-hours. `session_spend` uses node-hours, or billing units under `HPC_BRIDGE_CHARGE_FACTOR` (`cost.spend_unit`). So a Delta block inside an envelope is stated three ways: its terms in GPU-hours, its reservation in billing units, its spend in node-hours.
- **Four ways of counting what billed:**
  - the session clock (what hpc-bridge saw);
  - the scheduler meter (jobs and swarms);
  - a worst case charged at close (`pool_block`, campaigns);
  - the swarm's own status figure.

  The same REPL block inside an envelope is counted twice: once by the clock (measured) and once by its reservation (its worst case).
- **The caps don't cover everything.** The ceiling counts envelopes only. It never counts a REPL block confirmed outside one (or confirmed before one opened: `block_admission` skips a block already confirmed), and it never counts a handoff.
- **The stop lists kinds by hand.** `server._stop_question` reads swarms, handoffs (until consolidation Stage 3), campaigns and jobs, each through its own reader. The modelling review found a recurring defect class there: "one kind of work is forgotten by a path that lists kinds by hand". Its D4 and D6 were each a `down` answered while something billed.

**The outlier is the REPL compute block.** It has its own per-block confirm and its own clock ([[cost]]), and becomes a reservation only when an envelope happens to be open. The handoff was a smaller second outlier (deleted in consolidation Stage 3): it had a yes, but no hold and no meter.

## 2. What the Aurora swarm runs showed

**The deadline counted the queue wait.** A swarm's deadline is the user's sign-in plus `deadline_hours` (`swarm._deadline`), and `deadline_hours` defaults to the walltime (`swarm.terms_for`). In one run the job waited 16 minutes in the queue, so it had 2.5 minutes of its 20-minute walltime left when the deadline came. The deadline drained the running work halfway through. A small fix is in flight (branch `fix/swarm-findings`). It gives a default deadline with a queue allowance, says so in the terms, and warns in a queued status. The absolute deadline keeps its meaning. **For this note:** a deadline counted from the yes is a fact about the budget, and the one terms writer should state its queue allowance the same way for every kind (§3).

**Two spend figures disagreed mid-run.** The swarm's status said 0.371 node-hours billed since its job started. Its envelope said 0.149 spent. At the close both said 0.88. They are two clocks:
- the status takes the larger of nodes × the time since the job's start and the meter's last reading (`_billed_node_hours`);
- the envelope sums the meter's readings (`governance.envelope_info`), and PBS's own count lags.

Neither figure said which kind it was. The fix in flight shows both swarm figures, the accounting one with the time it was read. **For this note:** that fix should apply to every row, not only to swarms (§6, step 1).

## 3. The proposal

**One ledger of holds.** Every billed thing is a row in the ledger's `job` table, inside an envelope, admitted by the one admission point (`Ledger.reserve_job`, one `BEGIN IMMEDIATE` transaction). The REPL block is always a reservation. If no envelope is open, its yes opens the session's envelope (D1). The ceiling then counts everything hpc-bridge starts.

**One meter.** Each row has one billed figure, written by one function, with a `basis`:
- **scheduler:** the meter's reading, and when it was taken;
- **clock:** nodes × the time since the start the scheduler or a worker reported, capped at the walltime and never below the queue's minimum;
- **worst case:** nothing has been read yet.

While a row runs, its figure is the larger of the scheduler and clock figures (D4). Once it ends, the figure is the scheduler's. On a facility endpoint there is no login channel to read, so only the clock exists there. It is bounded as today: the evidence rules in [[Cost control]] stay, and only where their result is kept changes. On an SSH endpoint the meter already ties the block's job to its reservation (`governance._link_block`). It just doesn't record a reading on it (`NOT_TICKED`).

**Two numbers.** "Billed now" and "held against your caps", in each envelope's own unit and never added across units. The user approved these on 2026-12-17 for the node telemetry page ([#397](https://github.com/globus-labs/hpc-bridge/issues/397), landed in [#401](https://github.com/globus-labs/hpc-bridge/issues/401)). `status()` and every answer that speaks of spend say the same two numbers.

**The session clock becomes a view.** `session_spend` sums the billed figures of the rows this session made. Today `cost._total_session_spend` sums in-memory fields instead (`ShapeRuntime.spend_accrued`, `AppCtx.released_spend`, `AppCtx.left_behind`). A block's bill is then on disk, like a job's, so the envelope that holds an earlier server's block counts it. Today [[earlier]] only names such a block.

**One stop.** `cancel(id)` ends one reservation, or with an envelope's id, all of its reservations. `stop_endpoint` keeps its one question and its per-kind words (the stop plan built on 2026-12-06), but takes its list of what bills from the ledger's live rows, not four readers. The REPL block's own release is unchanged.

**One proposal path and one terms writer.** Every first yes goes through `governance.propose` / `open_envelope` ([#278](https://github.com/globus-labs/hpc-bridge/issues/278)). A block's question is that proposal with one reservation. A swarm's is the same proposal, confirmed out of band. One function writes the cost lines for all five terms models: the rate, the unit, the worst case, the basis, the allocation's own unit where the registry states one, and the queue allowance where a deadline applies. Each model keeps its own other fields.

It also gives [[Event-driven waits]] one kind of record to wait on.

## 4. Consent stays two-tier

| | Single-agent work | A swarm |
|---|---|---|
| **Who says yes** | The user, in chat. The agent relays it as `confirm_spend=True`. | The user, in their own terminal: `hpc-bridge confirm swm-…`, a fresh Globus sign-in whose signed token is checked on every trust decision |
| **What it opens** | The session's envelope (`approved_by` = the session), with its first reservation | The swarm's envelope (`approved_by` = the swarm), with its job's reservation |
| **What it adds** | A reservation that fits. One that does not fit is asked again (D2). A block's yes is one reservation, as today. | A relayed yes adds nothing. A reservation past the signed terms needs a new signed confirm. `assign_node` hands out nodes inside the job's reservation, which is not new spend. |
| **While it is open** | No change | The coordinator's other billed paths stay refused (`swarm.spend_refusal`), and so do hand submits (`swarm.submit_refusal`) |

The rule in one line: **an envelope admits a reservation only on the kind of yes that opened it.**

## 5. What changes for a user and for an agent

**For a user, little.** A compute block asks the same question in the same words, plus at most one clause: "this opens your session's budget at X" or "adds X to it". A session can hold a budget for its compute blocks beside an envelope for its jobs and campaigns, on one facility and account. `status()` shows each with its two numbers, and says which is the blocks'. Both count against `HPC_BRIDGE_ENVELOPE_MAX`, and one block is counted in one of them only. `session_spend` keeps its name and meaning. `stop_endpoint` does what it does today. Every figure says where it came from.

**For an agent, almost nothing.** The single-agent path gets no new tool and no new argument. A block's answer carries `envelope`, as a job's does. A block that doesn't fit gets the reasons blocks inside an envelope already get (`envelope_exhausted`, `envelope_limit`, `envelope_unit`). The skill changes by one line at most. Swarms and fleets stay opt-in reach (`HPC_BRIDGE_REACH`).

This follows the user's standing principle: familiar HPC vocabulary (a budget, a job, a reservation, a cap), a single-agent path that stays simple, and the plain words a person can check against their allocation's balance.

## 6. Steps, smallest first

Each step is shippable alone, tested hermetically and on the fake cluster. No step needs a migration or a compatibility read. A column a step needs is added the way the ledger adds columns today (`_ADDED_COLUMNS`). Every change to answers or records is noted in the CHANGELOG.

1. **One labelled figure per row.** ✅ *Done (Stage 4).* One function returns a row's billed figure and its basis. The swarm's status, `envelope_info`'s `spent` and the dashboard all read it, and the envelope says when the meter last read. This extends the swarm fix in flight to every row. It changes answer fields only.
   - *As built:* `meter.billed(row, now, start=, start_read=)` → `Billed(amount, basis, read_at, reading, clock, final)`, basis `scheduler` | `clock` | `worst_case`. Ended: the scheduler's reading (`final` once nothing is committed). Running (D4, as written): the larger of the reading and the clock — its rate × the time since the start the scheduler reported, capped at its walltime (the larger of the one asked and the scheduler's limit) and at what the row holds. A swarm's job counts from the start its own look read (`start_read`: no start means not started, 0). Any other job of one task counts from the start the reading that last read it running reported, kept on its row (`run_started_at`, and the run time that reading charged, `run_counted_s`, both written by `governance.record_reading`: Slurm's elapsed; PBS's stime on qstat's own clock where the read shows its times true — so a PBS job's figure is not its used walltime, which lags by minutes: review of #426, F1): the reading plus its rate × the run time it had not counted, the time past the reading in **whole minutes** (an answer read again at once says the same figure). An array, or a row read with no start, runs on from its reading: its rate × the tasks running then × the whole minutes since (over, never under). Never read: `None` (not known; its worst case held). A reservation charged its worst case at its close (`meter_source` `reservation`): that figure, basis `worst_case`. `governance.row_billed` finds a swarm job's start (its swarm row). `JobInfo` gains `billed`, `billed_basis`, `read_at`; `EnvelopeInfo` gains `spent_clock`, `spent_worst_case`, `read_at` (`spent` sums the rows' figures; `committed` = held − spent, so the identity with `cap` holds); `SwarmStatus` gains `billed_basis`, and its status computes its envelope at the same instant; the page's job records carry `billed` and `billedBasis`.
2. **Meter the block reservation.** ✅ *Done (Stage 4).* Record the meter's reading on a linked `pool_block` row, instead of charging its worst case at the stop. The envelope then shows what a block really billed.
   - *As built:* `governance.ticked(row)` — the tick meters every Jobs-mode job and a `pool_block` row once `_link_block` gave it its block's job (`native_id`); an unlinked one keeps its worst case. `close_admission` leaves a linked row the accounting has read (`metered_at`) to the meter — the stop's own last read after the release (`after_stop` → `billing_jobs`, which reads every envelope with a live row) settles it — and charges the worst case only to one never read. A live metered reservation keeps its envelope `draining` (`governance.keeps_open`: in `close_admission`, the tick's deadline and draining closes, and an envelope's cancel) until a reading settles it; `status("env-…")` names it in what still bills and `cancel("env-…")` answers `draining`, naming it (review of #426, F2 and n2: a stop had left `closed` an envelope still holding a running reservation); an envelope's deadline abort never cancels the block. Nothing holds it for ever (G1): a reservation a stop left to the meter is ended (unconfirmed, `released`), its hold kept as last read, once — its envelope admitting no more — an OK live listing lists it no more while it was last read queued, or at its stop's time plus its walltime and the grace whatever is read (`governance.released_by`); one last read running also by a job's walltime bound (`ran_out_at`). `ran_out_at` bounds one last read running by its walltime as a job's (a `pool_block` row joins `submit_job`; one last read queued is bounded as above), a bind's catch-up reads its envelope, and `_fits_at_last_charge` counts it at what it charged; `Ledger.live_records` leaves metered reservations out (the block's own record stands for it on the telemetry page).
3. **One terms writer.** ✅ *Done (Stage 4).* One cost-line writer for the five terms models (four since the handoff went). Job, campaign and swarm terms gain the allocation's own unit (Delta's GPU-hours), as block terms already have. Words only.
   - *As built:* `terms.cost_line(app, cost, shape)` → `CostLine(max_charge, charge_unit, charge_basis)`: the block's rule, moved out of `block_terms` unchanged — the allocation's own unit where the registry states one for the partition's kind (`resources.in_units`), else the listing's unit (Anvil's SU) or billing units. `terms.billing_cost` hands it a Job's, a pool's or a swarm's worst case and basis only where they are in billing units on a partition with known charge weights (as `resources.charge` needs); a PBS queue's node-hours get an empty line. JobTerms, CampaignTerms and SwarmTerms gain the three fields; the envelope still counts `worst_case` in `unit`. `terms.cost_words` says the converted figure in the proposals and receipts of submit_job, open_campaign and open_swarm. The queue allowance where a deadline applies stays in each model's own words (the swarm's `deadline_counts`): not moved here.
4. **Every compute block is a reservation.** ✅ *Done (Stage 8).* A block's yes opens the session's envelope when none is open (D1), or adds the block's worst case to the one that has no room (D2), on SSH and facility endpoints alike, with `HPC_BRIDGE_REACH` on or off. `session_spend` reads the rows (D3, D4), and the ceiling counts the block. `run_batch` rides the block unchanged.
   - *As built, the budget* ([[governance]] "The compute block"): `block_budget` reads which envelope a block goes in, for the question and for the admission; `Ledger.reserve_job(raise_cap=True, ceiling=)` admits it, raising the cap and checking `HPC_BRIDGE_ENVELOPE_MAX` in one transaction. The envelope a block's yes opens is **marked** (`envelope.opened_for = block`) and admits blocks alone. So a yes to one block never becomes a budget jobs can use, and a job still asks for its own: a session can hold two envelopes on one facility and account, and both count against the ceiling. While an envelope for jobs or campaigns is open, blocks go in that one, if this conversation's own yes approved it. What a block's yes added there and the block did not bill goes back when it ends (`ledger._return_unspent`), by the same rule: that yes was for the block, not for the next job. A campaign still raises nothing, and a relayed yes never reaches a swarm's envelope.
   - *As built, what a yes covers* ([[bring_up]] "What a yes covers"): the block terms it was admitted for, and nothing else. It is admitted before the session's lock, so what would start under the lock is compared with what was admitted. Other terms, or a stop in between, start nothing and are asked about. The same terms with nothing reserved for them are admitted again, as if the calls had come one after the other.
   - *As built, the clock* ([[cost]], [[spend_view]]): each reservation has a clock in memory, written on its row (`clock_h`, `clock_at`) at the tool boundary. `meter.billed` takes the larger of it and the scheduler's reading (D4). On a facility endpoint, where no scheduler can be read, the clock is the figure. A block no worker ever answered on is charged what the accounting says of every job its endpoint's releases cancelled that nothing else counts, once a stop has seen nothing left there; until then it is held at its worst case. One nothing came of holds nothing, and what its yes added goes with it.
   - *As built, the view* ([[spend_view]] `session_bill`): the rows of this session's yeses, on every facility, and of the swarms this server runs. Each in the unit its terms named (`job.own_unit`, `own_rate`). Two units are two figures (`session_spend_other`), and `session_spend_basis` says scheduler, clock or worst case. No ledger, or one that cannot be read: the in-memory clock's figure.
   - *Not done here:* no live check yet (ask first). `BlockTerms.max_node_hours` stays.
5. **One stop list.** ✅ *Done (Stage 8).* [[live_work]] reads what of ours can still bill from the ledger's live rows, by kind. The stop's and the teardown's question, a stop with nothing bound, the campaigns' and the swarms' own lists and [[elsewhere]] all start from it. The answers are the same (`jobs=`, `campaigns=`, `swarms=`). A compute block is in the list too: it is no question, since a stop releases it, and the question names it. A ledger that is there but cannot be read is never an empty list: the stop does nothing and says so ([[stopping]] `_ledger_unread`).
6. **Handoffs become reservations** (D5). Moot: the handoff was deleted in Stage 3.

## 7. Open decisions (for the user)

> [!note] Ratified 2026-12-21: D1 = A, D2 = B, D3 = B, D4 = A; D5 moot (the handoff is gone); D6 sequenced — steps 1–3 in consolidation Stage 4, steps 4–5 in its Stage 8 ([[Consolidation blueprint 2026-12]] Part 2, item 5).

> [!note] After Stage 4
> - **G2, decided 2026-12-22 (the user): a `draining` envelope counts what it holds against `HPC_BRIDGE_ENVELOPE_MAX`, not its cap** (`ledger.ceiling_share`; Jobs-mode drains too). An envelope whose deadline passes while its compute block runs stays `draining` (`governance.keeps_open`) for the rest of the block's life; it admits nothing more and never reopens, so the rest of its cap is never spent, and it must not refuse the blocks step 4 opens envelopes for. An open or exhausted one still counts its cap (or what it holds, when more) until its deadline, and then what it holds; a stored cap that is not a finite number still fails closed, in any state.
> - *Logged, not changed (n1):* a running PBS job's start comes from its `stime` only on a read whose times are shown true (`meter.SchedView.verified`, which every running job of the user's decides); a verified read and then an unverified one move its billed figure from its clock back to the lagging used walltime — never below the reading, and what the base said.

- **D1. What a compute block's yes opens when no envelope is open.**
  - (A) The session's envelope, at that block's worst case. Each later block's yes adds its own, so consent stays per block, as today. My lean.
  - (B) A session envelope with a default cap and deadline, proposed at the first block, as a job's is. Later blocks inside it need no new yes. Fewer questions, but the single-agent floor changes.
  - (C) Leave the REPL block outside envelopes: build steps 1–3 and 5 only.
- **D2. A compute block that doesn't fit an open envelope.**
  - (A) Refused, as today: "a block's confirmation cannot raise the envelope's cap".
  - (B) Its yes raises the cap by its own worst case, and the question says so, as a job's own yes does (`Ledger.set_cap`). My lean, and D1 (A) needs it.

  Campaigns keep the user's rule of 2026-12-06: no raise.
- **D3. The unit an answer speaks in.**
  - (A) `session_spend` stays in node-hours, beside the envelope's figures in the envelope's unit.
  - (B) One unit per answer: the envelope's, shown in the allocation's own unit where the registry states one. That is the unit the user's balance shows, and the one the terms moved to in 0.1.36. `max_node_hours` stays on the terms. If a session bills in two units, they are shown apart. My lean.
- **D4. The billed figure while a row runs.**
  - (A) The larger of the scheduler's last reading and the clock, saying which it is. My lean: it never understates, and it is what the swarm's status does today, minus the silence about which.
  - (B) The scheduler's reading only, with its age. Simpler, but it lags mid-run.
- **D5. Handoffs.**
  - (A) A reservation at its worst case until it expires, in the session's envelope and under the ceiling. My lean.
  - (B) Left outside: once exported, only the config's own bounds hold.
- **D6. When.**
  - (A) Step 1 before the Aurora swarm scale scenarios, the rest after. My lean: step 1 is small and makes those runs' spend readable, while step 4 changes the single-agent path and should not move under a live campaign.
  - (B) All of it after the swarm tests.
  - (C) Steps 1–3 now, steps 4–6 after.

## See also

[[Cost control]] · [[cost]] · [[jobs]] · [[meter]] · [[ledger]] · [[work_queue|pool]] · [[terms]] · [[earlier]] · [[swarm]] · [[swarm_sched]] · [[swarm_nodes]] · [[confirm]] · [[Agent swarms]] (§7, spend) · [[Batch and swarm execution]] (§3, the envelope) · [[Event-driven waits]] · [[Node telemetry]] · [[dashboard]] · [[Resource shapes & the spend floor]]. The modelling review (2026-12; its working notes are kept outside the repo) found "two unrelated spend systems" (M2) and the stop as one plan (M4). Its lenses "derive, not track" and "one interface for many kinds" are what this note applies.
