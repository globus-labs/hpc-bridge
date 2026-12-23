# spend_view.py

> [!abstract] Role
> The session's spend, read from its ledger rows: each compute block's clock written on its row, and what an answer says as `session_spend`. Step 4 of the [[One spend system]] (consolidation Stage 8, 2026-12-22).

## What it does

- **`write_clocks(app)`** puts what this session has seen of its compute blocks ([[context]] `AppCtx.block_clocks`, one `BlockClock` per reservation, kept by [[cost]]) on their ledger rows: `clock_h` (the hours held) and `clock_at` (since when it runs on). A row that already says it is not written again: a running clock is rewritten only once it drifts 2 s from what its row's own count says, so a poll does not cost a write. It also gives a row its scheduler job once a worker on the block named it (`native_id`), so the meter can read it.
- **`_settle`** ends the row of a block this session let go of:
  - *no block came of the yes* (the scheduler refused it, a confirmed release found nothing to cancel, nothing was left that could start it): the row holds nothing, and what its yes added to the budget is taken back (`Ledger.drop_reservation`, `cap_added`);
  - *its scheduler job is known*: the accounting settles it, as it settles a job. `released_at` is when its hours ended (`BlockClock.until`), not when someone looked: a block can idle out unseen for an hour, and the last reading runs on only to that moment;
  - *no worker ever answered, and the stop's release cancelled jobs* (`BlockClock.cancelled`): the one job no other row stands for is its own, and is linked. Several left: nothing says which, so its worst case is charged ([[governance]] `charge_worst_case`);
  - *it ran, and no job is known* (every facility endpoint): it is charged what its clock says, to the latest it can have lived;
  - *it may still be queued*: its hold stands until the bound of [[governance]] `released_by`.
- **One block, one row.** A block taken for gone can answer again on the next yes, with the same scheduler job. Its first row stands, the new one holds nothing (`_same_block_again`).
- **`session_bill(app)`** → `Bill(unit, amounts, basis)`: the billed figures ([[governance]] `row_billed`, [[meter]] `billed`) of the rows this session's yeses made, on every facility, and of the swarms this server runs for the user who confirmed them.
  - *One unit per answer* (the user's D3). A row's figure is in the unit its terms named: its own columns `own_unit` and `own_rate` ([[terms]] `own_columns`), else its envelope's. Amounts in two units are never added. The answer's `session_spend` is the bound facility's unit, and the rest goes in `session_spend_other`.
  - *Where it comes from* (D4). `basis` is the weakest of the rows': `scheduler`, `clock` or `worst_case`.
  - *A block with no row* (no ledger here, no known walltime, a replacement a check found) is counted beside them by the clock alone, in node-hours.
  - *`HPC_BRIDGE_CHARGE_FACTOR`* prices a block's hours instead, as it always did ([[cost]] `_factor`: on the one facility the session has billed on).
  - The ledger is only read. A session with none makes none, and one that cannot be read leaves the in-memory figure: an answer is never lost for it, and a block never reads as free.
- **`with_session_spend(app, answer)`** — **the one place** an answer's `session_spend`, `session_spend_unit`, `session_spend_basis` and `session_spend_other` are set, at the tool boundary ([[calls]] `_fills_spend`). Answers do not carry them by hand: before the modelling review of 2026-12 (M2 C1), 69 of 111 constructions relied on a default of `0.0`, which read as free beside a billed block. The default is `None`, "not known". The first fill stands.

## See also
[[Cost control]] · [[cost]] · [[governance]] · [[ledger]] · [[meter]] · [[calls]]
