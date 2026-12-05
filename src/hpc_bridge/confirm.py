"""`hpc-bridge confirm <swarm_id>`: the user's own yes to a swarm (swarm phase 2; vault `Planned/Agent swarms.md` §7,
D16, D18).

What it is: a command the USER runs in their own terminal. It shows the swarm's terms (the job line, the worst case, the
cap, the deadline), asks, then opens a fresh Globus sign-in in their browser — `prompt=login`, so their password and
MFA, which no agent can supply — bound to this swarm and these terms by a nonce; the sign-in page names the job line,
cap and deadline. When Globus's signed token says the sign-in is the same identity hpc-bridge's login holds, carries
this swarm's nonce (bound to its random id and its terms' digest) and was issued after the swarm was asked for (`iat`;
Globus's clock may differ from this machine's by up to `swarm.SKEW_S`), it writes a confirmation to the ledger with
the token, which the server verifies every time it takes the swarm to be open; the token is deleted when the swarm
closes. The coordinator's next `open_swarm(swarm_id=…)` opens the swarm. Globus's id_tokens carry no `auth_time` (the
live check of 2026-12-02): that the identity provider asked for the credentials again is Globus's guarantee for
`prompt=login` (observed), not something this command can check. It prints which claims Globus sent (never the
token), so a check of the flow can see them.

`hpc-bridge close <swarm_id>`: the user ends a swarm (its coordinator gone, or one opened by mistake).

From the plugin: the `confirm_command` open_swarm answers (the plugin venv's own `hpc-bridge`), or
`uv run --directory <plugin folder> hpc-bridge confirm <swarm_id>`.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import webbrowser
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from . import swarm
from .ledger import Ledger, SwarmTermsChanged

# what the sign-in asks Globus for: the identity (the id_token) and — stage B round 3 — the exchange's scope, so the
# same sign-in is the user's consent to the exchange and gives the swarm its exchange token; no refresh token
SCOPES = "openid profile"


@dataclass
class SignedIn:
    """What a sign-in returns: the id_token Globus issued (checked by `swarm.verify_id_token`), and the exchange's
    token the same sign-in gave (and when it expires), if any."""

    id_token: str
    exchange_token: str | None = None
    exchange_expires_at: float | None = None


@dataclass
class ConfirmResult:
    """`ok`: the confirmation was written. `reason` (when not): stale_sign_in | other_identity | other_terms |
    terms_changed | not_requested | declined | unknown_swarm | unverified | sign_in_failed | no_last_authentication.
    `text`: what the command said."""

    ok: bool
    reason: str | None
    swarm_id: str
    digest: str | None
    text: str


def sign_in(*, nonce: str, identity: str | None, message: str) -> SignedIn:
    """A FRESH Globus sign-in in the user's browser, with the Compute SDK's client id (the one hpc-bridge's login uses):
    prompt=login (the identity provider asks again even with a live session), the identity hpc-bridge's login holds
    required, the nonce in the request. It asks for the exchange's scope too (exchange.exchange_scope()): one sign-in
    is the user's consent to the exchange and the swarm's token for it. The browser shows a code; the user pastes it
    here. Nothing is stored here."""
    from globus_compute_sdk.sdk.auth.globus_app import DEFAULT_CLIENT_ID
    from globus_sdk import NativeAppAuthClient

    from .exchange import exchange_scope

    xscope = exchange_scope()
    client = NativeAppAuthClient(client_id=DEFAULT_CLIENT_ID, app_name="hpc-bridge confirm")
    client.oauth2_start_flow(SCOPES + (f" {xscope[1]}" if xscope else ""), refresh_tokens=False)
    kw: dict[str, Any] = {"prompt": "login", "session_message": message, "query_params": {"nonce": nonce}}
    if identity:
        kw["session_required_identities"] = [identity]
    url = client.oauth2_get_authorize_url(**kw)
    print(f"\nSign in to Globus in your browser (it opens now; if not, open this link):\n  {url}\n", flush=True)
    try:
        webbrowser.open(url)
    except Exception:  # noqa: BLE001 - the link is printed
        pass
    code = input("Paste the code Globus shows after you sign in: ").strip()
    tokens = client.oauth2_exchange_code_for_tokens(code)
    x = (getattr(tokens, "by_resource_server", None) or {}).get(xscope[0]) if xscope else None
    return SignedIn(id_token=str(tokens["id_token"]),
                    exchange_token=str(x["access_token"]) if x and x.get("access_token") else None,
                    exchange_expires_at=float(x["expires_at_seconds"]) if x and x.get("expires_at_seconds") else None)


def _when(t: Any) -> str:
    try:
        return time.strftime("%Y-%m-%d %H:%M:%S %Z", time.localtime(float(t)))
    except (TypeError, ValueError):
        return "?"


def _terms_text(sid: str, row: dict[str, Any], terms: dict[str, Any]) -> str:
    return "\n".join([
        f"hpc-bridge: confirm swarm {sid}",
        f"  asked for by agent {terms.get('coordinator') or '(the one agent)'} at {_when(row['requested_at'])}",
        f"  on: {terms.get('facility')} (endpoint {row.get('endpoint_id')}): its job is submitted there, nowhere else",
        f"  job{'s' if terms['jobs'] > 1 else ''}: {terms['jobs']} × `{terms['request']}`",
        f"  agents: {terms['agents']}, {terms['nodes_per_agent']} node(s) each (one job they share); "
        f"{terms['hours_per_agent']:g} node-hours per agent",
        f"  worst case: {terms['worst_case']:g} {terms['unit']} ({terms['basis']}); cap {terms['cap']:g}",
        f"  deadline: {terms['deadline_hours']:g} h from your sign-in; dead-man time "
        f"{terms.get('dead_man_minutes', 60)} min (with no word from hpc-bridge that long, the job ends itself)",
        f"  {terms['binds']}",
        "  the sign-in also lets this swarm's nodes reach the Academy exchange (its token kept until the swarm ends)",
        f"  terms digest: {row['digest'][:12]}…",
    ])


# Globus Auth shows `session_message` on its sign-in page. Neither the SDK nor its docs (as installed) state a length
# limit; it rides in the authorize URL's query, so it is kept to this many characters — the scheduler line shortened
# first, the swarm id, cap, deadline and digest always whole.
SESSION_MESSAGE_MAX = 255


def sign_in_message(swarm_id: str, digest: str, terms: dict[str, Any]) -> str:
    """What the browser's sign-in page says: the swarm, the machine, its job line, cap, deadline and the terms' digest
    — at most SESSION_MESSAGE_MAX characters in every case: the job line is shortened first, then anything else but
    the digest."""
    end = f"; terms {digest[:12]}"
    tail = f"; cap {terms['cap']:g} {terms['unit']}; deadline {terms['deadline_hours']:g} h"
    head = f"hpc-bridge: confirm swarm {swarm_id} on {terms.get('facility')}: {terms['jobs']} × "
    line = str(terms["request"])
    room = SESSION_MESSAGE_MAX - len(head) - len(tail) - len(end)
    if len(line) > room:
        line = line[: max(room - 1, 0)] + "…"
    body = head + line + tail
    if len(body) + len(end) > SESSION_MESSAGE_MAX:   # a long unit name, say: cut it, keep the digest
        body = body[: SESSION_MESSAGE_MAX - len(end) - 1] + "…"
    return body + end


def confirm(swarm_id: str, *, sign_in: Callable[..., SignedIn], ask: Callable[[str], str],
            state_dir: str | Path | None = None, say: Callable[[str], None] = print) -> ConfirmResult:
    """Show the terms, ask, sign in afresh, check, write the confirmation (see the module doc)."""
    said: list[str] = []

    def out(text: str) -> None:
        said.append(text)
        say(text)

    def done(ok: bool, reason: str | None, digest: str | None, text: str) -> ConfirmResult:
        out(text)
        return ConfirmResult(ok=ok, reason=reason, swarm_id=swarm_id, digest=digest, text="\n".join(said))

    led = Ledger.open(state_dir)
    try:
        row = led.swarm(swarm_id)
        if row is None:
            return done(False, "unknown_swarm", None, f"No swarm {swarm_id!r} in {led.path}: check the id (and "
                        "--state-dir, if the server uses HPC_BRIDGE_STATE_DIR).")
        digest = str(row["digest"])
        if row["state"] != "requested":
            return done(False, "not_requested", digest, f"Swarm {swarm_id} is {row['state']}: there is nothing to "
                        "confirm. A new swarm is asked for with open_swarm.")
        terms = json.loads(row["terms"])
        if swarm.terms_digest(terms) != digest:
            return done(False, "terms_changed", digest, "The swarm's recorded terms do not match their digest: "
                        "nothing was confirmed. Ask the agent to ask for the swarm again.")
        out(_terms_text(swarm_id, row, terms))
        answer = ask("\nConfirm these terms with a fresh Globus sign-in in your browser? Type yes to go on: ")
        if answer.strip().lower() not in ("yes", "y"):
            return done(False, "declined", digest, "Not confirmed: nothing was written.")
        nonce = swarm.confirm_nonce(swarm_id, digest)
        try:
            got = sign_in(nonce=nonce, identity=row["identity"], message=sign_in_message(swarm_id, digest, terms))
        except (Exception, KeyboardInterrupt) as exc:  # noqa: BLE001 - a bad code, Ctrl-C, no input: said, no traceback
            if isinstance(exc, KeyboardInterrupt):
                why = "cancelled"
            elif isinstance(exc, EOFError):
                why = "no input"
            else:
                why = f"{type(exc).__name__}: {' '.join(str(exc).split())}"[:160]
            return done(False, "sign_in_failed", digest, f"The Globus sign-in did not complete ({why}): nothing was "
                        "confirmed. Run the command again to retry.")
        try:
            claims = swarm.verify_id_token(got.id_token)
        except Exception as exc:  # noqa: BLE001 - any failure to verify is no confirmation
            return done(False, "unverified", digest, f"Globus's answer could not be verified ({type(exc).__name__}): "
                        "nothing was confirmed.")
        sub, got_nonce, iat = claims.get("sub"), claims.get("nonce"), claims.get("iat")
        if got_nonce is None:
            nonce_word = "MISSING"
        else:
            nonce_word = "echoed, matches" if got_nonce == nonce else "echoed, DIFFERENT"
        asked = float(row["requested_at"])
        last = swarm._seconds(claims.get("last_authentication"))
        last_word = ("MISSING" if last is None else
                     f"{_when(last)} (after the request: {'yes' if swarm.fresh(last, asked) else 'NO'})")
        auth_word = "not sent by Globus (not needed)" if claims.get("auth_time") is None else "sent (not needed)"
        out("Globus sign-in, the claims it sent:\n"
            f"  identity (sub): {'the same as hpc-bridge login' if sub == row['identity'] else 'ANOTHER identity'}\n"
            f"  nonce: {nonce_word}\n"
            f"  iat {_when(iat)}, exp {_when(claims.get('exp'))}\n"
            f"  last_authentication: {last_word}\n"
            f"  auth_time: {auth_word}")
        if sub != row["identity"]:
            return done(False, "other_identity", digest, "Not confirmed: that sign-in is another Globus identity than "
                        "the one hpc-bridge's login holds. Run the command again and sign in as that identity.")
        if not swarm.fresh(swarm._seconds(iat), asked):
            return done(False, "stale_sign_in", digest, "Not confirmed: Globus's token was not issued between the "
                        f"swarm's request and now (its iat; Globus's clock may differ from this machine's by up to "
                        f"{swarm.SKEW_S / 60:g} minutes). Run the command again.")
        if last is None:
            return done(False, "no_last_authentication", digest, "Not confirmed: Globus's token carries no "
                        "last_authentication (its time of your last sign-in), so a fresh sign-in is not shown. Run the "
                        "command again.")
        if not swarm.fresh(last, asked):
            return done(False, "stale_sign_in", digest, "Not confirmed: your last sign-in (last_authentication) was "
                        "not made after the swarm was asked for — Globus reused an earlier session. Run the command "
                        "again and enter your credentials.")
        if got_nonce != nonce:
            return done(False, "other_terms", digest, "Not confirmed: that sign-in was not made for these terms (its "
                        "nonce). Run the command again.")
        try:
            led.add_swarm_confirm(swarm_id, digest=digest, identity=str(sub), nonce=str(got_nonce), iat=iat,
                                  exp=claims.get("exp"), id_token=got.id_token,
                                  exchange_token=got.exchange_token, exchange_expires=got.exchange_expires_at)
        except SwarmTermsChanged as exc:
            return done(False, "terms_changed", digest, f"Not confirmed: {exc}. Ask the agent to show you the new "
                        "terms.")
        return done(True, None, digest, f"Confirmed: swarm {swarm_id} on the terms above. Tell the agent; its next "
                    f"open_swarm(swarm_id=\"{swarm_id}\") opens it.")
    finally:
        led.close()


def _login_runner_for(row: dict[str, Any]) -> Callable[[str], str]:   # pragma: no cover - needs the live endpoint
    """The swarm's endpoint's free login shape, from the user's terminal (a Globus Compute task, as the server's)."""
    from .runner import GlobusRunner
    from .shapes import shape_config

    runner = GlobusRunner(str(row["endpoint_id"]), user_endpoint_config=shape_config("login"), timeout=120.0)

    def run(cmd: str) -> str:
        res = runner.submit(cmd).result(timeout=180)
        return str(getattr(res, "stdout", "") or "")

    return run


def close(swarm_id: str, *, state_dir: str | Path | None = None, say: Callable[[str], None] = print,
          run_login: Callable[[str], str] | None = None) -> bool:
    """`hpc-bridge close <swarm_id>`: the user ends a swarm (its coordinator gone, or a swarm opened by mistake): its
    confirmations' tokens deleted, every server's roles for it lift, and its job — if it has one — is ended the way
    every close path ends it (swarm_nodes.begin_end/after_end): `qdel <its id>` over its endpoint's login shape,
    printed. When that cannot run (the endpoint offline), the swarm stays `closing` and the command prints the qdel for
    the user to run, and the dead-man bound. True once it is closed or its qdel was sent (the listing came back)."""
    from . import swarm_nodes

    led = Ledger.open(state_dir)
    try:
        row = led.swarm(swarm_id)
        if row is None:
            say(f"No swarm {swarm_id!r} in {led.path}: check the id (and --state-dir).")
            return False
        if row["state"] == "closed":
            say(f"Swarm {swarm_id} was already closed ({row.get('close_reason') or 'ended'}).")
            return True
        if not row.get("job_id"):
            led.close_swarm(swarm_id, reason="closed by the user (hpc-bridge close)")
            say(f"Closed swarm {swarm_id}: nothing of it was submitted, and its other agents are no longer refused.")
            return True
        cmd, native, sent = swarm_nodes.begin_end(led, swarm_id, "closed by the user (hpc-bridge close)")
        if cmd is None:
            say(f"Swarm {swarm_id} is closing: its job is still being submitted, and the server that submits it ends "
                "it. Run `hpc-bridge close` again shortly.")
            return False
        word = "qdel" if json.loads(row["terms"]).get("scheduler") == "pbs" else "scancel"
        dead_man = int(json.loads(row["terms"]).get("dead_man_minutes") or 60)
        yourself = (f"End its job yourself on the facility: {word} {native}. Otherwise hpc-bridge sends it on its next "
                    f"look, or its counterparts end it within {dead_man} minutes (its dead-man time) of hpc-bridge's "
                    "last renewal, and its walltime at the latest.")
        try:
            out = (run_login or _login_runner_for(row))(cmd)
        except Exception as exc:  # noqa: BLE001 - the user is told what to run instead
            say(f"Swarm {swarm_id} is closing, but its endpoint could not be reached ({type(exc).__name__}: {exc}). "
                + yourself)
            return False
        gone = swarm_nodes.after_end(led, swarm_id, out, sent=sent)
        if gone is None:      # no listing came back: no evidence the qdel ran
            say(f"Swarm {swarm_id} is closing, but `{word} {native}` could not be sent yet: its endpoint's login "
                "shape gave no answer. " + yourself)
            return False
        say((f"Sent `{word} {native}` for swarm {swarm_id}: " if sent else f"Swarm {swarm_id}: ")
            + ("the scheduler lists its job no more; the swarm is closed." if gone else
               "the scheduler still lists its job (ending); the swarm is closing until it is gone."))
        return True
    finally:
        led.close()


def _args(prog: str, what: str, argv: list[str] | None) -> argparse.Namespace | None:
    p = argparse.ArgumentParser(prog=prog, description=what)
    p.add_argument("swarm_id", help="the swm-… id the agent showed you")
    p.add_argument("--state-dir", default=None, help="hpc-bridge's state directory (its HPC_BRIDGE_STATE_DIR)")
    p.add_argument("--exchange-url", default=None, help="the server's HPC_BRIDGE_EXCHANGE_URL (default: none set)")
    p.add_argument("--exchange-scope", default=None, help="the server's HPC_BRIDGE_EXCHANGE_SCOPE (default: none set)")
    args = p.parse_args(argv)
    for env, value in (("HPC_BRIDGE_EXCHANGE_URL", args.exchange_url), ("HPC_BRIDGE_EXCHANGE_SCOPE",
                                                                         args.exchange_scope)):
        # the server's, which the command it gave carries: the sign-in asks for what the submit uses — never this
        # terminal's own (`default`: the server sets none; a command from an earlier build may carry neither)
        if value == "default":
            os.environ.pop(env, None)
        elif value:
            os.environ[env] = value
    if not swarm.SWARM_ID.match(args.swarm_id):
        print(f"{args.swarm_id!r} is not a swarm id (swm- and 12 hex digits)", file=sys.stderr)
        return None
    return args


def main(argv: list[str] | None = None) -> int:
    """`hpc-bridge confirm <swarm_id> [--state-dir DIR]`: 0 once confirmed, 1 when not, 2 on a usage error."""
    args = _args("hpc-bridge confirm", "Confirm a swarm hpc-bridge asked for, with a fresh Globus sign-in in your "
                 "browser.", argv)
    if args is None:
        return 2
    res = confirm(args.swarm_id, sign_in=sign_in, ask=input, state_dir=args.state_dir)
    return 0 if res.ok else 1


def close_main(argv: list[str] | None = None) -> int:
    """`hpc-bridge close <swarm_id> [--state-dir DIR]`: 0 once closed, 1 when not, 2 on a usage error."""
    args = _args("hpc-bridge close", "End a swarm hpc-bridge opened (nothing of it is submitted in this version).",
                 argv)
    if args is None:
        return 2
    return 0 if close(args.swarm_id, state_dir=args.state_dir) else 1


if __name__ == "__main__":
    sys.exit(main())
