# spend_view.py

> [!abstract] Role
> The session's spend, read from its ledger rows: each compute block's clock written on its row, and what an answer says as `session_spend`. Step 4 of the [[One spend system]] (consolidation Stage 8, 2026-12-22).

## What it does

- **`write_clocks(app)`** puts what this session has seen of its compute blocks ([[context]] `AppCtx.block_clocks`, one `BlockClock` per reservation, kept by [[cost]]) on their ledger rows: `clock_h` (the hours held), `clock_at` (since when it runs on) and the block's `endpoint_id`. A row that already says it is not written again: a running clock is rewritten only once it drifts 2 s from what its row's own count says, so a poll does not cost a write. A node job's row already has its scheduler job, from the submit ([[counterpart_driver]]).
- **`_settle`** ends the row of a block this session let go of, by the first of these that holds:
  - *its scheduler job is known*: the accounting settles it, as it settles a job. `released_at` is when its hours ended (`BlockClock.until`), not when someone looked: a block can idle out unseen for an hour, and the last reading runs on only to that moment;
  - *it is a job of hpc-bridge's own whose id is not known*, its submit's answer lost ([[governance]] `is_own_job`): its hold stands. It has a name, and a reading finds it by that, or finds that there is none;
  - *it ran, and no job is known* (behind Globus Compute): it is charged what its clock says, to the latest it can have lived;
  - *no block came of the yes* (the scheduler refused it, it was never sent, or a stop saw nothing left on its endpoint and none of our checks is left to start it): the row holds nothing, and what its yes added to the budget is taken back (`Ledger.drop_reservation`);
  - *it may still be queued, or run*: its hold stands, and the next answer asks again, until such a stop or the bound of [[governance]] `released_by`.
- **`settle_released`** does this for a teardown, once its release has read the accounting (`counterpart_driver.release`) and before the endpoint is deleted.
- **A job cancelled in the queue is free once the accounting says so** ([[meter]] `_read_waiting`; Stage 11). The stop's own reading usually lists it, cancelled with no start: 0, nothing held, and its budget closes. When no reading lists it yet, the stop says its worst case and the row holds it, until one does. Having been seen in the queue is not enough: the job may have started in between.
- **`session_bill(app)`** → `Bill(unit, amounts, basis)`: the billed figures ([[governance]] `row_billed`, [[meter]] `billed`) of the rows this session's yeses made, on every facility, and of the swarms this server runs for the user who confirmed them. A session here is one client's ([[context]] `ClientCtx`): a block or a swarm another client of the server said yes to is in that one's bill, and left out of this one's (`BlockClock.session`, `swarm_openers`). A swarm no client opened here (the server restarted) is in the first client's.
  - *One unit per answer* (the user's D3). A row's figure is in the unit its terms named: its own columns `own_unit` and `own_rate` ([[terms]] `own_columns`), else its envelope's. Amounts in two units are never added. The answer's `session_spend` is in the bound facility's unit; where nothing is billed in that unit and something is in another, it is in one that has billed. The rest goes in `session_spend_other`.
  - *Where it comes from* (D4). `basis` is the weakest of the rows': `scheduler`, `clock` or `worst_case`.
  - *A block with no row* (no ledger here, no known walltime, a ledger that was busy at the yes) is counted beside them by the clock alone, in node-hours. Where there is a ledger, a yes that got no row still has its `BlockClock`, under an id no row has ([[cost]] `start_clock`). One no worker ever answered on has no hours, so what its job billed is counted nowhere.
  - *`HPC_BRIDGE_CHARGE_FACTOR`* prices every row's node-hours, or none (`_one_price`). It is what one node-hour costs on one facility, in a unit that is the user's own, so its figures are never added to what the scheduler counted. It prices none once a second facility has billed, or a billed row has no hours to price.
  - The ledger is only read. A session with none makes none, and one that cannot be read leaves the in-memory figure: an answer is never lost for it, and a block never reads as free.
- **`with_session_spend(app, answer)`** — **the one place** an answer's `session_spend`, `session_spend_unit`, `session_spend_basis` and `session_spend_other` are set, at the tool boundary ([[calls]] `_fills_spend`). Answers do not carry them by hand: before the modelling review of 2026-12 (M2 C1), 69 of 111 constructions relied on a default of `0.0`, which read as free beside a billed block. The default is `None`, "not known". The first fill stands. A wait's figure is that of after the wait. `without_session_spend(answer)` empties all four, for an agent that is not to know them (a swarm's worker: [[calls]] `_may_know_the_spend`).

## See also
[[Cost control]] · [[cost]] · [[governance]] · [[ledger]] · [[meter]] · [[calls]]
