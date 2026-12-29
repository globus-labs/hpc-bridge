# pool_terms.py

> [!abstract] Role
> What the kinds of campaign pool bill and say: the worst case, the drain period, the window, the pool tokens and the shared words. [[counterpart_pool]] and [[mep_pool]] never import each other, so what they share is here.

## What it does

- **The terms** (`CampaignTerms`, built by each pool's `plan`; its cost line — `max_charge`, `charge_unit`, `charge_basis`: the worst case in the allocation's own unit where the registry states one, Delta's GPU-hours — by [[terms]] `cost_line`, the one writer every terms model shares since consolidation Stage 4, said in the proposal and the receipt, `cost_words`): `worst_case`, rounded up, per slot (`max_blocks` of them; parsl counts a draining block among them; `worst_case`, made drain-aware in review 2026-12):

    `rate × (hours to the deadline × max(life + A, min_charge) ÷ life + after × max(walltime + A, min_charge))`, life the shortest life and A the charge allowance ([[resources]] `CHARGE_ALLOWANCE_MIN`, 3 min a facility may bill a job past its walltime) (`slot_factor`; `slot_words` says it in the terms: "charged its run + 3 min a facility may bill past it")

    A block holds its slot — from its submission, pending, to its end — at least `shortest_life_s` = min(max(idle, `min_life_s`), drain_period, walltime): a busy block drains at its `drain_period` and parsl starts the next (review round 1: `min(idle, walltime)` missed that cycle), and parsl's executor-wide idle release may end a block that started late soon after it starts, but it was pending in its slot since before the pool went idle (envelope merge, round 1: the proof counts slot time, not run time). It is charged max(its run, the minimum) ≤ max(its slot time, the minimum), at most its slot time × max(1, minimum ÷ that life). Every block of a slot that is submitted before the deadline but the last had ended before the next was submitted, so their slot times sum to at most the horizon; the last one, and on PBS one more, are charged at most max(walltime + A, minimum) each. Each block may bill A past its end, and the end frees its slot (parsl reads a job leaving as done) while it still bills: so a block's charge is at most max(its slot time + A, minimum), at most its slot time × max(life + A, minimum) ÷ life — the allowance weighs most on the shortest block (2026-12-20: on SSH, where a pool block idles out after 120 s, 2.5× the horizon). `after` is 1 (the block straddling the deadline) on Slurm, 2 on PBS and on facility endpoints (no `--deadline`: one more may start after it for rows already out). It is never above round 2's tighter-of-two bound it replaces (`min(n × max(min_charge, walltime), hours + after × walltime + n × min_charge)`, `n = ⌈horizon ÷ life⌉ + after`: a 2 h minimum, 12 h walltime and 2 h idle over a day is 36 h a slot, not 62), and never below the cycle: `test_envelope_merge` searches every schedule of block lives on slice 6's cases, phase 3a's and PBS's, and `test_campaign_phase3a_r1` simulates it. (Round 2's minimum branch had counted one block more than its own no-minimum branch on Slurm.) The terms also carry `init_blocks` 0, `min_blocks` 0, the drain period, the idle release and `binds` (the envelope's honest limit).
- **The idle time and the least life** (`idle_s`, `min_life_s`; split 2026-12-28). A block of hpc-bridge's own pool has two limits, and is released when both are over:
    - **`idle_s`** counts from its last command's end: `max_idletime` as asked, or `POOL_IDLE_S` (120 s).
    - **`min_life_s`** counts from its job's start: its queue's minimum charge, in time at the block's rate ([[resources]] `min_hours`: Expanse's 1 SU is an hour of one core, 28 s of 128), at most the block's walltime. That time is paid in any case, so the block stays for it and takes rows. Ended sooner, the next block would pay it again.

    Before, the idle time itself was raised to the minimum, so a block on Expanse idled up to an hour after its last row however long it had run. **The worst case is the same figure as before:** a block still lives at least max(idle, minimum), which is all `slot_factor` needs. The one exception is a queued block cancelled after the idle time that starts just before the cancel reaches it: it is charged the minimum for less slot time than the formula counts. The ledger bounds those (`reserve_block`: no block past the campaign's reservation, which is this figure). `CampaignTerms.min_life_s` states it; `min_life_of` reads it back from a campaign's record, 0 where the terms have none: a facility's pool, whose one limit is its template's `max_idletime` and stays raised to the minimum ([[mep_pool]]), and a campaign an earlier build opened, whose recorded idle time is the raised one.
- **The drain period** (`drain_period_s`): **`drain_period_s`** = walltime − a chunk's bound ([[row_engine]] `chunk_bound_s`) − `POOL_MARGIN_S` (120 s, which also covers a manager's start after its job's: parsl drains a manager `drain_period` seconds after IT starts). Refused under 60 s.
- **The window** (`window`, `window_of`): `max_blocks × nodes × workers`, one worker per block until a block reported its own count.
- **A size** (`size_refusal`): one the partition cannot give is refused by name, never sent as another size.
- Also here: the keys of a pool's config hpc-bridge sets itself (`OWN_KEYS`), the constants (`POOL_MARGIN_S`, `POOL_IDLE_S`, …), a campaign's recorded config and terms (`uec_of`, `terms_of`), a fresh pool token (`taken`, `draw_token`), and the words both pools say (`drain_words`, `held_words`, `slot_words`, `abort_refused`, `named`).

> [!warning] The terms never understate the bill
> A figure here is a bound: slot time counts a block pending as well as running, and the charge allowance and a queue's minimum are applied to the shortest life a block can have.

## What it doesn't do
- Send, read or end anything.
- Price a job, a compute block or a swarm: the rate rule is [[resources]] `rate_of`, the cost line [[terms]] `cost_line`.

## See also
[[work_queue]] · [[mep_pool]] · [[pool_backend]] · [[resources]] · [[terms]] · [[governance]] · [[Cost control]]
