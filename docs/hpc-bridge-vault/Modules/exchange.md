# exchange.py

> [!abstract] Role
> How hpc-bridge reaches a swarm's [[counterpart]]s: through an Academy exchange over HTTPS, never a direct connection. `Exchange` is all [[swarm_nodes]] uses — `url`, `new_mailbox()` (a collector mailbox per swarm), `token()` (for the counterparts' credential file), `call(counterpart, action, args, timeout=…)` (bounded), `drain(mailbox)`. The tests give the server their own (`tests/swarm_world.py` `FakeExchange`, hosting real counterparts). Design: [[Agent swarms]] §3, §10.

## What it does

- **`exchange_of(app)`** connects on first use (`AppCtx.exchange`), with no token — then adopts the newest live swarm's from the ledger, if any.
- **The token is a swarm's** (stage B round 3): the user's `hpc-bridge confirm` sign-in asks also for `exchange_scope()` — the hosted exchange's, read from academy-py (`AcademyExchangeScopes`: `https://auth.globus.org/scopes/ca1e2fbf-4e73-40a6-b2ab-c9458e5fcf99/academy_exchange`), or `HPC_BRIDGE_EXCHANGE_SCOPE` for an exchange of the user's own — and the token it gives is kept with the confirmation; the submit writes it to the counterparts and `adopt_token`s it. `token()` is the fallback (hpc-bridge's login, consented by hand). academy-py is a required dependency.
- **`AcademyExchange`** (the real one; not exercised by the hermetic tiers — the pilot checks it live): the exchange at `HPC_BRIDGE_EXCHANGE_URL`, else Academy's hosted one, signed in with a token for the exchange's scope (`HPC_BRIDGE_EXCHANGE_SCOPE`, from hpc-bridge's own Globus login); each collector mailbox is an agent of ours in this process keeping the events pushed to it; a counterpart's action is called through a handle to its mailbox, JSON only, under `asyncio.wait_for`.
- **`token()`** mints a fresh token (a refresh of hpc-bridge's login for the exchange's scope: 48 h from then) and the client's own calls switch to it (`_user` rebuilds the client on a new token). A swarm lasts at most 47 h, so the token written at its submit outlives it: nothing rotates.
- **`ExchangeUnavailable`**: no client (academy-py is not installed: not a dependency, the user's decision) or no token (no scope set for the hosted exchange, or none could be had) — checked when a swarm is ASKED for ([[swarm]]: refused `no_exchange`, nothing recorded, no sign-in), and again at its open (nothing submitted, closed).
