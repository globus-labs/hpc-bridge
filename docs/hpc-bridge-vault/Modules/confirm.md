# confirm.py

> [!abstract] Role
> `hpc-bridge confirm <swarm_id>`: the user's own yes to a swarm, run in their own terminal. It shows the terms, asks, then opens a fresh Globus sign-in in their browser, bound to this swarm and these terms. On a sign-in that proves the user's fresh yes, it writes a confirmation to the [[ledger]]; the coordinator's next `open_swarm(swarm_id=…)` opens the swarm ([[swarm]]). Swarm phase 2 (D16, D18).

## What it does

- **How the user runs it:** `server.main()` dispatches `hpc-bridge confirm …` to `main` (`:170`); with no arguments the console script is still the MCP server. There is no new entry point. The command line comes in `open_swarm`'s `confirm_command`: the plugin venv's own `hpc-bridge`, or `uv run --directory <plugin folder> hpc-bridge confirm <id>`. Exit codes: 0 confirmed, 1 not, 2 a bad id.
- **`confirm(swarm_id, *, sign_in, ask, state_dir)`** (`:100`), in this order:
  - It refuses a swarm that is unknown (`unknown_swarm`), not waiting (`not_requested`), or whose recorded terms no longer match their digest (`terms_changed`).
  - It prints the terms: the scheduler line, agents and nodes, the worst case and cap, the deadline, what binds, and the digest's first 12 characters.
  - It asks; anything but yes is `declined`, and nothing is signed in or written.
  - **`sign_in`** (`:55`): a native-app auth-code flow on the Compute SDK's client id (the hpc-bridge login's). Scopes `openid profile`, no refresh token, nothing stored. `prompt=login`, `session_required_identities` = the login's identity, a `session_message` naming the swarm, and `nonce` = `swarm.confirm_nonce`. The browser opens; the user pastes the code Globus shows.
  - It checks the id_token with `swarm.verify_id_token` (Globus's keys, audience, expiry), then prints **which claims arrived**: the identity (same or other), `auth_time` (present, or MISSING), the nonce (echoed, MISSING or different), `iat` and `exp`. It never prints the token.
  - The sign-in must be the identity hpc-bridge's login holds (`other_identity`), made no earlier than the request's second (`stale_sign_in`, also when `auth_time` is missing), for these terms (`other_terms`).
  - It writes `swarm_confirm` (`Ledger.add_swarm_confirm`, BEGIN IMMEDIATE) with the identity, `auth_time`, nonce, `iat`, `exp` and digest, and no token. The write happens only while the swarm still waits on the digest shown (`terms_changed`).

> [!warning] Fail closed on the claims
> That Globus Auth's id_token carries `auth_time` and echoes `nonce` is not visible in the SDK's source. Without them nothing is confirmed. The printed claims make a free live check decisive.

## See also
[[swarm]] · [[agents]] · [[login]] · [[ledger]] · [[Agent swarms]]
