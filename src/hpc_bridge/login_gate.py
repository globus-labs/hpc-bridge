"""The Globus login GATE as the tools see it (split step 9, 2026-09-03): arm a login and wait for it
(`_start_login_and_wait`: browser mode waits up to HPC_BRIDGE_LOGIN_WAIT_S and continues in the same call;
a browser attempt that fails during the wait is re-armed in paste mode), the two tool bodies
`_authenticate` / `_complete_login`, and the gate of a call about to reach Globus Compute with no login stored
(`_login_for`: a startup pin's or local dev's, which no connect_facility gated). A new login may be a different
identity, so each forgets the sticky
no-account verdicts and marks the runners stale (warmth._forget_identity_verdicts).

The flow itself — loopback listener, paste-back, the SDK's own client id and token store — is `login.py`,
kept free of any import of the server or the runtime; this module is the seam between the two.
"""
from __future__ import annotations

import asyncio
from typing import Literal

from . import config
from .context import AppCtx
from .login import (
    LOGIN_EXPIRED,
    NO_LOGIN,
    LoginFlow,
    LoginMode,
    LoginStart,
    globus_identity_label,
    only_exchange_missing,
)
from .models import LoginStatus
from .notices.connect import _login_notice
from .warmth import _forget_identity_verdicts


async def _start_login_and_wait(flow: LoginFlow, mode: LoginMode | None = None) -> tuple[LoginStart, str]:
    """Arm a login and, in browser mode, wait for it. Returns (start, status). A browser attempt that
    FAILS during the wait (no browser after all, Globus rejected the redirect) is re-armed at once in
    paste mode — the failure is remembered by the flow — so the caller shows a usable link, not an error."""
    start = await asyncio.to_thread(flow.start, mode)
    if start.mode != "browser":
        return start, "waiting"  # paste mode: nothing to wait for — the user must hand us a code
    status = await asyncio.to_thread(flow.wait, config.login_wait_s())
    if status == "failed":
        start = await asyncio.to_thread(flow.start)  # goes to paste (browser failure remembered)
        status = "waiting"
    return start, status

# Why a login is needed when the stored one no longer works; and what a login that replaced it says.
EXPIRED_WHY = f"{LOGIN_EXPIRED}: Globus refused to refresh it"
REPLACED = f" ({LOGIN_EXPIRED}; this one replaces it)"


async def _stored_login(flow: LoginFlow) -> tuple[Literal["missing", "works", "expired", "unchecked"], str | None]:
    """Where the stored login stands: 'missing' (none, or one short of a scope: `login_required`), else whether it
    still WORKS (`check_stored_login`). Holding every scope is not working: a revoked or expired refresh token passes
    login_required() and fails every dispatch (live 2026-10-14), so the stored login is used once, as a dispatch would
    use it. The gate of authenticate() and of connect_facility."""
    if await asyncio.to_thread(flow.login_required):
        return "missing", None
    return await asyncio.to_thread(flow.check_stored_login)


async def _missing_why(flow: LoginFlow) -> str | None:
    """The reason a login is needed when it is the exchange's consent alone (config.EXCHANGE_CONSENT_WHY), else None
    (the notice's general words). Off the event loop: two local reads of the SDK's store."""
    return config.EXCHANGE_CONSENT_WHY if await asyncio.to_thread(only_exchange_missing, flow) else None


async def _login_for(app: AppCtx) -> str | None:
    """The login gate of a call that was about to reach the Globus Compute service with no login stored
    (warmth._require_login raised LoginNeededError): an ensure_endpoint_up, a run_shell or reset_session of the agent's,
    or a run_batch / submit_job through them — on a session no connect_facility gated (a startup pin, local dev), or
    one whose login left mid-process. Without it the SDK would run its own command-line login, whose input() reads
    stdin, the MCP transport (facility-routes review, 2026-12-08). As connect's gate: a login is armed and, in browser
    mode, waited for. Called off app.lock.

    None: make the call again — a login is stored now, or one landed while this call waited (who it landed as is said
    once, by the answer of the call that waited: `take_landed`). Else the needs-login notice, with the link: nothing
    was sent or started. No login flow (hermetic tests) never gets here unless a Client builder refused: its words."""
    flow = app.login_flow
    if flow is None:
        return NO_LOGIN
    if not await asyncio.to_thread(flow.login_required):
        return None
    why = await _missing_why(flow)
    start, status = await _start_login_and_wait(flow)
    if status == "done":
        _forget_identity_verdicts(app)
        app.login_landed = "Globus login landed" + await _as_identity() + ". "
        return None
    return _login_notice(start, flow.error, facility=app.pinned_machine, resume=None, why=why,
                         waited_s=config.login_wait_s() if status == "waiting" else None) + (
        " Nothing was sent or started.")


def take_landed(app: AppCtx) -> str:
    """What a login that landed in `_login_for`'s wait says ("Globus login landed as …. "), once: "" after. Taken by
    the answer of the call that waited — ensure_endpoint_up's, run_shell's, reset_session's, or run_batch's /
    submit_job's (server `_said_landed`, `_say_env`)."""
    said, app.login_landed = app.login_landed, ""
    return said


async def _authenticate(app: AppCtx, force: bool = False, mode: LoginMode | None = None) -> LoginStatus:
    flow = app.login_flow
    if flow is None:
        flow = app.login_flow = LoginFlow()
    why = None
    if not force:
        verdict, detail = await _stored_login(flow)
        if verdict == "works":
            return LoginStatus(phase="logged_in", notice="Globus login present with every scope hpc-bridge needs.")
        if verdict == "unchecked":  # no answer either way: never call a login dead for a network error
            return LoginStatus(phase="logged_in", notice=(
                "Globus login present with every scope hpc-bridge needs; whether it still works could not be checked "
                f"just now ({detail}). If dispatches then fail with a Globus login error, call "
                "authenticate(force=True)."))
        why = EXPIRED_WHY if verdict == "expired" else await _missing_why(flow)
    start, status = await _start_login_and_wait(flow, mode)
    if status == "done":
        _forget_identity_verdicts(app)
        replaced = REPLACED if why == EXPIRED_WHY else ""
        return LoginStatus(phase="logged_in", notice=(
            "Globus login completed in the browser" + await _as_identity() + replaced + "; carry on."))
    return LoginStatus(phase="needs_login", login_url=start.login_url, login_mode=start.mode,
                       notice=_login_notice(start, flow.error, resume="authenticate",
                                            waited_s=config.login_wait_s() if status == "waiting" else None, why=why))

async def _complete_login(app: AppCtx, code: str) -> LoginStatus:
    flow = app.login_flow
    if flow is None:
        return LoginStatus(phase="failed", notice="no login is waiting — call authenticate() first")
    try:
        await asyncio.to_thread(flow.complete_with_code, code)
    except Exception as exc:  # noqa: BLE001 - a bad/expired code is a structured outcome, not a crash
        return LoginStatus(phase="failed", notice=f"login code not accepted: {type(exc).__name__}: {exc}"[:300]
                           + " — call authenticate() for a fresh link.")
    _forget_identity_verdicts(app)
    return LoginStatus(phase="logged_in",
                       notice="Globus login complete" + await _as_identity() + (
                           ". Continue: make again the call that asked for the login (connect_facility, or the "
                           "ensure_endpoint_up / run_shell whose notice carried the link)."))


async def _as_identity() -> str:
    """" as <username>" for a login that just landed — so a foreign identity completing the link (anyone who
    held the URL during its window) is visible at once in the transcript (security review 2026-09-04, B-02)."""
    try:
        label = await asyncio.to_thread(globus_identity_label)
    except Exception:  # noqa: BLE001 - the label is a courtesy; the login itself already succeeded
        label = None
    return f" as {label}" if label else ""
