# ledger_session.py

> [!abstract] Role
> This server's hold on the [[ledger]]: opening the file, the identity its leases are held under (`owner_of`, `is_task_uuid` for the ids it records), and the journal's event rows. One ledger per server, kept on `app.ledger`.

## How it works

| To | Call | When there is no ledger | When one will not open |
|---|---|---|---|
| record, or decide on what is recorded | `ledger_of` | creates it | raises `LedgerError` |
| look for what may never have been recorded | `ledger_if_any` | None | raises `LedgerError` |
| add to an answer | `ledger_if_it_opens` | None | None |

- **The journal's event rows** (`journal`): `batch.admit` (with `in_flight`, `capacity`, `remaining_s`, `need_s`), `batch.settle`, `batch.pause`, `batch.resume` — what the harness grades the window and the gate from.
- **The ledger, for a look** — it is never created just to look.
  - `ledger_if_any(app)` is None only where nothing was ever recorded: there is no ledger file, or none can be kept there ([[ledger]] `NoLedgerHere`). A ledger that is there but will not open raises `LedgerError`, and the caller does the safe thing: a stop or a teardown does nothing more and says so ([[stopping]] `_ledger_unread`), a swarm worker's spend stays refused ([[swarm]]).
  - `ledger_if_it_opens(app)` is None in that case too. It is only for what an answer adds: a steward's mailbox, a hint, a list it shows.

`event` writes one row attempt's journal line.

> [!warning] Never take a ledger that will not open for none
> A stop or a spend check that read it as "nothing recorded" would release or admit over work it cannot see.

## What it doesn't do
- The ledger's tables and rules are [[ledger]]'s.

## See also
[[ledger]] · [[ledger_listing]] · [[work_queue]] · [[live_work]] · [[stopping]] · [[swarm]]
