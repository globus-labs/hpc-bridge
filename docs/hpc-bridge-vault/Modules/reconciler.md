# reconciler

> [!abstract] Role
> The server's background work, owned in one place. Some work goes on after a tool call has answered: the batches' and swarms' loops, the rotation of the nodes' exchange credential, the telemetry reads, a catch-up at a connect, the writes of the sent-check record, an env repair, a teardown on a slow login node, the reads beside a wait. Every one of those tasks is started here. A leaf module (strict mypy).

- **`Reconciler.start(kind, work, key=…)`** — runs `work` until it ends or the server does. `kind` says what it does in plain words, `key` for what (an endpoint id, a batch id). `awaited=True`: a caller waits for the result and says its failure; any other failure is logged to stderr with its kind and key, never lost. `context=` takes `sched_channel.detached_context()` for work that outlives the call starting it.
- **`start_or_none(…)`** — the same for work a call does without: `None` where nothing can be started (the server is closing), so a call that ends with the server still gives its own answer.
- **`running(kind, key)`** — what is still running, to start nothing twice.
- **`standing=True`** — a loop that goes on for as long as the server does, or as there is something to look after (the stewards' rotation, the telemetry reads, the swarms' loop, a campaign's loop, the end of the blocks given up at a switch: `obligations` counts what those two look after itself). Whatever such a loop starts is a part of it, and standing too, however deep: the context goes along (`_IN_STANDING`). **`finite(within_s)`** lists the kinds of all the others still running, or of those that began so recently: the work a server's end would cut short ([[core]] `obligations`).
- **`close()`** — ends every task at the server's shutdown and waits a few seconds for them to unwind. Nothing starts afterwards.

It decides nothing: the module that starts a task still decides when it is needed and what its end means ([[work_queue]], [[swarm_sched]], [[stewards]], [[governance]], [[warmth]], [[stopping]], [[waits]]). One session has one (`SessionState.reconciler`, [[context]]).

> [!warning] No module starts a task of its own
> `tests/test_reconciler.py` fails on an `asyncio.create_task` or `ensure_future` anywhere else in the package, but for the few it lists with who ends them (the exchange client's among them: [[exchange]] `close`). Before, each loop kept its own reference, its own failure handling and its own place in the shutdown.

## See also
[[core]] · [[work_queue]] · [[stewards]] · [[governance]] · [[warmth]]
