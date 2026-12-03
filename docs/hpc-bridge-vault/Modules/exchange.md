# exchange.py

> [!abstract] Role
> How hpc-bridge reaches a swarm's [[counterpart]]s: through an Academy exchange over HTTPS, never a direct connection. `Exchange` is all [[swarm_nodes]] uses — `url`, `new_mailbox()` (a collector mailbox per swarm), `token()` (for the counterparts' credential file), `call(counterpart, action, args, timeout=…)` (bounded), `drain(mailbox)`. The tests give the server their own (`tests/swarm_world.py` `FakeExchange`, hosting real counterparts). Design: [[Agent swarms]] §3, §10.

## What it does

- **`exchange_of(app)`** connects on first use (`AppCtx.exchange`).
- **`AcademyExchange`** (the real one; not exercised by the hermetic tiers — the pilot checks it live): the exchange at `HPC_BRIDGE_EXCHANGE_URL`, else Academy's hosted one, signed in with a token for the exchange's scope (`HPC_BRIDGE_EXCHANGE_SCOPE`, from hpc-bridge's own Globus login); each collector mailbox is an agent of ours in this process keeping the events pushed to it; a counterpart's action is called through a handle to its mailbox, JSON only, under `asyncio.wait_for`.
- **`ExchangeUnavailable`**: no client or no token — a swarm's open then submits nothing and closes, saying so.
