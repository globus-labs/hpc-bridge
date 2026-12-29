# changes

> [!abstract] Role
> Word to a session's waits that something changed. One `Changes` a session (`SessionState.changes`). A leaf module (strict mypy).

- **`poke()`** says that something changed, never what. It is called by every write of this process to the ledger ([[ledger]] `Ledger.on_write`, after the commit, and only when a row changed), by a command's result landing (from the SDK's own thread) or found at the service by another call, as a command still running is given up ([[warmth]] `_let_go`: its future would end nothing), and as an environment repair brings another endpoint up.
- **`heard_by(news)`** sets an `asyncio.Event` at every change, until the wait ends ([[waits]] `_until_news`).
- **The first change after a quiet moment is heard of at once.** A round of all the waits wakes `WAKE_EACH` (4) of them in each turn of the event loop: a look costs a few reads of the ledger, and a hundred in one turn would hold up every other call.
- **However much changes, the looks take a quarter of the loop at most.** The next round begins `ROUND_S` (0.1 s) after the last one ended, or `REST` (3) times as long as its looks took, whichever is later. Forty waits on an envelope of 100 jobs, with 20 writes a second, took 87% of the loop when rounds followed each other at once.
- **Another process's write is not heard.** The waits' own look every `POLL_S` (3 s) finds it.

## See also
[[waits]] · [[ledger]] · [[ledger_session]]
