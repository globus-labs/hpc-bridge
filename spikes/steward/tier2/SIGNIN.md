# Tier 2: the user's sign-in to Academy's hosted exchange

Run by the USER, in their own terminal (never by an agent). Globus auth, academy-py **1.0.0**, from the uv cache.

```bash
(umask 077; env -u ACADEMY_GLOBUS_CLIENT_ID -u ACADEMY_GLOBUS_CLIENT_SECRET -u ACADEMY_EXCHANGE_CLIENT_ID \
  -u ACADEMY_GLOBUS_SCOPE_ID -u GLOBUS_SDK_ENVIRONMENT \
  ACADEMY_HOME=/Users/gusellerm/Projects/hpc-bridge/.claude/worktrees/_live/steward/academy-home \
  uv run -q --offline --no-project --with academy-py==1.0.0 python -I -c \
  "from academy.exchange.cloud.login import get_auth_headers as g; g('globus'); print('signed in')")
```

The first time it shows Globus's login URL and asks for the code; after that it prints only `signed in`. It never
prints the token (the header `g` returns is dropped).

Verified against academy-py 1.0.0 itself (uv cache):
- `academy.exchange.cloud.login.get_auth_headers('globus')` → `get_globus_app()` → `get_user_app()` (a `UserApp`,
  client `1624cf3f-45ee-4f54-9de4-2d5d79191346`, refresh tokens on) unless `ACADEMY_GLOBUS_CLIENT_ID`/`_SECRET` are
  set (then a `ClientApp`: unset above). It requires the exchange scope and asks for its authorizer; globus-sdk 4.9.1's
  default validation handler runs the command-line login when no usable token is stored.
- Tokens: `$ACADEMY_HOME/storage.db` (SQLite, namespace `DEFAULT`); `ACADEMY_HOME` else `~/.local/share/academy`.
- Exchange scope: `https://auth.globus.org/scopes/ca1e2fbf-4e73-40a6-b2ab-c9458e5fcf99/academy_exchange`
  (resource server `ca1e2fbf-4e73-40a6-b2ab-c9458e5fcf99`).
- The hosted exchange: **`https://exchange.academy-agents.org/v1`** (`academy.exchange.cloud.client.DEFAULT_EXCHANGE_URL`;
  `HttpExchangeFactory` forces Globus auth for it). Its host for A8's egress probe: `exchange.academy-agents.org:443`.
- 1.0.0 has no `login` CLI (`python -m academy.exchange.cloud` is the exchange server itself).

`a9.py check` confirms the sign-in without a prompt (`UserApp.login_required()`), and never prints the token.
