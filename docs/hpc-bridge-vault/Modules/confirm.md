# confirm.py

> [!abstract] Role
> The user's two swarm commands, run in their own terminal. `hpc-bridge confirm <swarm_id>` shows the terms, asks, then opens a fresh Globus sign-in in their browser, bound to this swarm and these terms; on a sign-in that proves the user's fresh yes it writes a confirmation, with Globus's signed id_token, to the [[ledger]]. The coordinator's next `open_swarm(swarm_id=…)` opens the swarm ([[swarm]]). `hpc-bridge close <swarm_id>` ends a swarm when its coordinator is gone or it was opened by mistake. Swarm phase 2 (D16, D18).

## What it does

- **How the user runs it:** `server.main()` dispatches `hpc-bridge confirm …` to `main`, and `hpc-bridge close …` to `close_main`. With no arguments the console script is still the MCP server; there is no new entry point. The command line comes in `open_swarm`'s `confirm_command`: the plugin venv's own `hpc-bridge`, or `uv run --directory <plugin folder> hpc-bridge confirm <id>`. Exit codes: 0 done, 1 not, 2 a bad id.
- **`confirm(swarm_id, *, sign_in, ask, state_dir)`**, in this order:
  - It refuses a swarm that is unknown (`unknown_swarm`), not waiting (`not_requested`), or whose recorded terms no longer match their digest (`terms_changed`).
  - It prints the terms: the scheduler line, agents and nodes, the worst case and cap, the deadline, what binds, and the digest's first 12 characters.
  - It asks; anything but yes is `declined`, and nothing is signed in or written.
  - **`sign_in`**: a native-app auth-code flow on the Compute SDK's client id (the hpc-bridge login's). Scopes `openid profile`, no refresh token, nothing stored. `prompt=login`, `session_required_identities` = the login's identity, and `nonce` = `swarm.confirm_nonce`.
  - **`sign_in_message`**: the sign-in page's `session_message` names the swarm, its job line, cap and deadline, and the digest. It is kept to 255 characters, since neither the SDK nor its installed docs state a limit; the job line is shortened first. The browser opens; the user pastes the code Globus shows.
  - **A sign-in that fails** (a bad code, Ctrl-C, no input) answers `sign_in_failed` with one line, never a traceback.
  - It checks the id_token with `swarm.verify_id_token`, then prints **which claims arrived**: the identity (same or other), `auth_time` (present, or MISSING), the nonce (echoed, MISSING or different), `iat` and `exp`. It never prints the token.
  - The sign-in must be the identity hpc-bridge's login holds (`other_identity`), and for these terms (`other_terms`). It must be made after the request, allowing Globus's clock to differ from ours by up to `swarm.SKEW_S`, 5 minutes (`stale_sign_in`; also when `auth_time` is missing).
  - It writes `swarm_confirm` (`Ledger.add_swarm_confirm`, BEGIN IMMEDIATE) with the token, and the identity, `auth_time`, nonce, `iat`, `exp` and digest for reading. The write happens only while the swarm still waits on the digest shown (`terms_changed`). The token is deleted when the swarm closes.
- **`close(swarm_id)`** closes the swarm (`Ledger.close_swarm`) and deletes its tokens. Every server's roles for it lift at their next look.

> [!warning] Fail closed on the claims
> That Globus Auth's id_token carries `auth_time` and echoes `nonce` is not visible in the SDK's source. Without them nothing is confirmed. The printed claims make a free live check decisive.

## See also
[[swarm]] · [[agents]] · [[login]] · [[ledger]] · [[Agent swarms]]
