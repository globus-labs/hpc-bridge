# confirm.py

> [!abstract] Role
> The user's two swarm commands, run in their own terminal. `hpc-bridge confirm <swarm_id>` shows the terms, asks, then opens a fresh Globus sign-in in their browser, bound to this swarm and these terms; on a sign-in that proves the user's fresh yes it writes a confirmation, with Globus's signed id_token, to the [[ledger]]. The coordinator's next `open_swarm(swarm_id=…)` opens the swarm ([[swarm]]). `hpc-bridge close <swarm_id>` ends a swarm when its coordinator is gone or it was opened by mistake. Swarm phase 2 (D16, D18).

## What it does

- **How the user runs it:** `server.main()` dispatches `hpc-bridge confirm …` to `main`, and `hpc-bridge close …` to `close_main`. With no arguments the console script is still the MCP server; there is no new entry point. The command line comes in `open_swarm`'s `confirm_command`: the plugin venv's own `hpc-bridge`, or `uv run --directory <plugin folder> hpc-bridge confirm <id>`; it carries the server's `--state-dir` and, always, its `--exchange-url` and `--exchange-scope` (`default` when the server sets none), which the command sets — or, for `default`, clears — for its sign-in, so the scope the user consents to is the one the submit uses, whatever the terminal's own environment says. Exit codes: 0 done, 1 not, 2 a bad id.
- **`confirm(swarm_id, *, sign_in, ask, state_dir)`**, in this order:
  - It refuses a swarm that is unknown (`unknown_swarm`), not waiting (`not_requested`), or whose recorded terms no longer match their digest (`terms_changed`).
  - It prints the terms: the scheduler line, agents and nodes, the worst case and cap, the deadline, what binds, and the digest's first 12 characters.
  - It asks; anything but yes is `declined`, and nothing is signed in or written.
  - **`sign_in`**: a native-app auth-code flow on the Compute SDK's client id (the hpc-bridge login's). Scopes `openid profile` and — stage B round 3 — the exchange's (`exchange.exchange_scope()`: the hosted exchange's, from academy-py), so one sign-in is the user's consent to the exchange and the swarm's token for it (`SignedIn.exchange_token`, kept with the confirmation in the 0600 ledger until the swarm is closed); no refresh token. `prompt=login`, `session_required_identities` = the login's identity, and `nonce` = `swarm.confirm_nonce`.
  - **`sign_in_message`**: the sign-in page's `session_message` names the swarm, its job line, cap and deadline, and the digest. It is kept to 255 characters, since neither the SDK nor its installed docs state a limit; the job line is shortened first. The browser opens; the user pastes the code Globus shows.
  - **A sign-in that fails** (a bad code, Ctrl-C, no input) answers `sign_in_failed` with one line, never a traceback.
  - It checks the id_token with `swarm.verify_id_token`, then prints **which claims arrived**: the identity (same or other), the nonce (echoed, MISSING or different), `iat` and `exp`, `last_authentication: <time> (after the request: yes/NO)` (or MISSING), and `auth_time: not sent by Globus (not needed)`. It never prints the token.
  - The sign-in must be the identity hpc-bridge's login holds (`other_identity`), and for these terms: the nonce (`other_terms`).
  - Its token's `iat` and its `last_authentication` must both fall between the request and now, each widened by `swarm.SKEW_S`, 5 minutes of clock skew (`swarm.fresh`; `stale_sign_in`). A token without `last_authentication` confirms nothing (`no_last_authentication`).
  - It writes `swarm_confirm` (`Ledger.add_swarm_confirm`, BEGIN IMMEDIATE) with the token, and the identity, nonce, `iat`, `exp` and digest for reading. The write happens only while the swarm still waits on the digest shown (`terms_changed`). The token is deleted when the swarm closes.
- **The terms it shows** name the facility and endpoint (the swarm's job is submitted there and nowhere else: [[swarm]] refuses a collect bound elsewhere), the job line (`-r n` / `--no-requeue`: never requeued), one job the agents share, the worst case and cap, and the deadline counted from this sign-in. The sign-in page's message names the facility too.
- **`close(swarm_id)`** closes the swarm (`Ledger.close_swarm`), deletes its tokens, and — when it has a job — ends it as every close path does ([[swarm_sched]] `begin_end`/`after_end`): `qdel <its id>` over its endpoint's login shape, printed; with the endpoint offline the swarm stays `closing`, and it prints the `qdel` for the user to run and the dead-man bound. Every server's roles for it lift at their next look.

> [!warning] What the sign-in proves (the live checks of 2026-12-02)
> Globus Auth's id_tokens carry no `auth_time`; they carry `last_authentication`, its time of the user's last actual sign-in. Freshness is three verified claims:
> - the nonce, bound to the swarm's random id and its terms' digest, so a token carrying it proves a sign-in completed after the request for exactly these terms;
> - `iat` after the request;
> - `last_authentication` after the request: the credentials were entered again. This is checked by hpc-bridge, not only promised by Globus for `prompt=login`, which was also observed live.
>
> Globus echoed the nonce and showed `session_message` on its page. The second live run passed end to end, the server verifying Globus's signature.

## See also
[[swarm]] · [[agents]] · [[login]] · [[ledger]] · [[Agent swarms]]
