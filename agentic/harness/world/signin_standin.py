"""The swarm cells' out-of-band user on the fake cluster: Globus's signature is the ONE thing stood in.

Why: a swarm opens only after the user's own `hpc-bridge confirm <swarm_id>` — a fresh Globus sign-in in a browser
(hpc_bridge.confirm). A fake-cluster cell has neither a browser nor a person, so without this a swarm cell could only
stop at `needs_confirmation`. What is stood in is Globus Auth signing the id_token, nothing else: the confirm
command's checks (the identity, the nonce, `iat`, `last_authentication`), the ledger row it writes, the collect's
second check of the same token (swarm._check_token), the terms digest and the deadline are all the product's own code.

- `serve`: the hpc-bridge MCP server (hpc_bridge.server.main), with `swarm.verify_id_token` checking an HS256
  signature under `HPCB_SIGNIN_KEY` (and the issuer and audience, as the real one does) instead of Globus's keys.
- `confirm <swarm_id>`: the user's terminal. `confirm.confirm` with a "yes" to the terms and a sign-in that mints the
  token Globus would (`sub`: the identity hpc-bridge's login holds, the nonce asked for, `iat` and
  `last_authentication` now). Its last line is `HPCB_CONFIRM {"ok": …, "reason": …}`; exit 0 when confirmed, 1 not.

The key is the harness process's own (run.py makes one per run, `signin_env`) and is never written to disk. A cell
uses this with `SIGN_IN = "stand-in"`. The sign-in asks for no exchange token: the cell's exchange is Academy's own
server with no auth (the profile's `exchange = "academy"`), which needs none.
"""
from __future__ import annotations

import json
import os
import secrets
import sys
import time
from typing import Any

KEY_ENV = "HPCB_SIGNIN_KEY"
ALGORITHM = "HS256"
LIFETIME_S = 48 * 3600            # Globus's id_tokens live 48 h
_KEY: str | None = None


def signin_env() -> dict[str, str]:
    """The env a stand-in run's server and its confirm command share: one key per harness process."""
    global _KEY
    if _KEY is None:
        _KEY = secrets.token_hex(32)
    return {KEY_ENV: _KEY}


def _key() -> str:
    key = os.environ.get(KEY_ENV, "").strip()
    if not key:
        raise SystemExit(f"signin_standin: {KEY_ENV} is unset (run.py sets it for a SIGN_IN = \"stand-in\" cell)")
    return key


def _audience() -> str:
    from globus_compute_sdk.sdk.auth.globus_app import DEFAULT_CLIENT_ID  # the client hpc-bridge's sign-in uses

    return str(DEFAULT_CLIENT_ID)


def mint(*, sub: str, nonce: str, now: float | None = None) -> str:
    """An id_token as Globus would issue it for a fresh sign-in, signed with the stand-in's key."""
    import jwt

    t = int(time.time() if now is None else now)
    claims = {"iss": _issuer(), "sub": sub, "aud": _audience(), "nonce": nonce, "iat": t,
              "last_authentication": t, "exp": t + LIFETIME_S}
    return jwt.encode(claims, _key(), algorithm=ALGORITHM)


def _issuer() -> str:
    from hpc_bridge import swarm

    return swarm.GLOBUS_AUTH


def verify(token: str) -> dict[str, Any]:
    """`swarm.verify_id_token`'s stand-in: the signature (the stand-in's key), the audience and the issuer; the expiry
    is not checked, as the real decoder does not (the token is kept for the swarm's life)."""
    import jwt

    claims = dict(jwt.decode(token, _key(), algorithms=[ALGORITHM], audience=_audience(),
                             options={"verify_exp": False}))
    if claims.get("iss") != _issuer():
        raise ValueError(f"the token was not issued by Globus Auth ({claims.get('iss')!r})")
    return claims


def _install() -> None:
    from hpc_bridge import swarm

    swarm.verify_id_token = verify   # read at call time by swarm._check_token and confirm.confirm


def sign_in(*, nonce: str, identity: str | None, message: str = "", **_kw: Any) -> Any:
    """`confirm.sign_in`'s stand-in: the user signs in afresh as the identity hpc-bridge's login holds."""
    from hpc_bridge.confirm import SignedIn

    if not identity:
        raise RuntimeError("the swarm's request names no identity to sign in as")
    return SignedIn(id_token=mint(sub=identity, nonce=nonce))


def confirm_main(argv: list[str]) -> int:
    from hpc_bridge import confirm

    if len(argv) != 1:
        print("usage: signin_standin.py confirm <swarm_id>", file=sys.stderr)
        return 2
    _install()
    res = confirm.confirm(argv[0], sign_in=sign_in, ask=lambda _q: "yes")
    print("HPCB_CONFIRM " + json.dumps({"ok": res.ok, "reason": res.reason}), flush=True)
    return 0 if res.ok else 1


def serve_main() -> int:
    from hpc_bridge import server

    _install()
    sys.argv = ["hpc-bridge"]
    server.main()
    return 0


def main(argv: list[str]) -> int:
    if argv[:1] == ["serve"]:
        return serve_main()
    if argv[:1] == ["confirm"]:
        return confirm_main(argv[1:])
    print("usage: signin_standin.py serve | confirm <swarm_id>", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
