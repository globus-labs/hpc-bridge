# changes

> [!abstract] Role
> Word to a session's waits that something changed. One `Changes` a session (`SessionState.changes`). A leaf module (strict mypy).

- **`poke()`** says that something changed, never what. It is called by every write of this process to the ledger ([[ledger]] `Ledger.on_write`, after the commit, and only when a row changed), by a command's result landing (from the SDK's own thread), and as a binding's shapes are dropped.
- **`heard_by(news)`** sets an `asyncio.Event` at every change, until the wait ends ([[waits]] `_until_news`).
- **The first change after a quiet moment is heard of at once.** However much changes after it, a round of all the waits begins at most every `ROUND_S` (0.1 s), and a round wakes `WAKE_EACH` (4) of them in each turn of the event loop. A look costs a few reads of the ledger, and a hundred in one turn would hold up every other call.
- **Another process's write is not heard.** The waits' own look every `POLL_S` (3 s) finds it.

## See also
[[waits]] · [[ledger]] · [[ledger_session]]
