"""The Globus login GATE as the tools see it (split step 9, 2026-09-03): arm a login and wait for it
(`_start_login_and_wait`: browser mode waits up to HPC_BRIDGE_LOGIN_WAIT_S and continues in the same call;
a browser attempt that fails during the wait is re-armed in paste mode), the two tool bodies
`_authenticate` / `_complete_login`, and the gate of a call about to reach Globus Compute with no login stored
(`_login_for`: a startup pin's or local dev's, which no connect_facility gated). A new login may be a different
identity, so each forgets the sticky
no-account verdicts and marks the runners stale (warmth._forget_identity_verdicts).

The flow itself — loopback listener, paste-back, the SDK's own client id and token store — is `login.py`,
kept free of any import of the server or the runtime; this module is the seam between the two.

The stewards' exchange consent is a second, OPTIONAL login of its own (vault `Planned/Stewards.md` §8, B; AppCtx
`exchange_flow`): asked once per server, by the first steward placement that found no exchange token
(`ask_exchange_consent`), or when the agent calls authenticate(stewards=True) (`_exchange_consent`). Declined or never
answered, it stores nothing: the login above stays as it was, and work placed meanwhile has no steward.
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
)
from .models import LoginStatus
from .notices.connect import _login_notice
from .warmth import _forget_identity_verdicts


async def _start_login_and_wait(flow: LoginFlow, mode: LoginMode | None = None, *,
                                rearm: bool = True) -> tuple[LoginStart, str]:
    """Arm a login and, in browser mode, wait for it. Returns (start, status). A browser attempt that
    FAILS during the wait (no browser after all, Globus rejected the redirect) is re-armed at once in
    paste mode — the failure is remembered by the flow — so the caller shows a usable link, not an error.
    `rearm` False (the optional exchange consent, which a decline also fails): the failure is the answer."""
    start = await asyncio.to_thread(flow.start, mode)
    if start.mode != "browser":
        return start, "waiting"  # paste mode: nothing to wait for — the user must hand us a code
    status = await asyncio.to_thread(flow.wait, config.login_wait_s())
    if status == "failed" and rearm:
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
    start, status = await _start_login_and_wait(flow)
    if status == "done":
        _forget_identity_verdicts(app)
        app.login_landed = "Globus login landed" + await _as_identity() + ". "
        return None
    return _login_notice(start, flow.error, facility=app.pinned_machine, resume=None,
                         waited_s=config.login_wait_s() if status == "waiting" else None) + (
        " Nothing was sent or started.")


def take_landed(app: AppCtx) -> str:
    """What a login that landed in `_login_for`'s wait says ("Globus login landed as …. "), once: "" after. Taken by
    the answer of the call that waited — ensure_endpoint_up's, run_shell's, reset_session's, or run_batch's /
    submit_job's (server `_said_landed`, `_say_env`)."""
    said, app.login_landed = app.login_landed, ""
    return said


def _consent_note(start: LoginStart) -> str:
    """What the one ask for the exchange consent says, on the answer of the call whose placement asked it: plainly
    optional, how to give it now (the link, by mode), and how to give it later (config.EXCHANGE_CONSENT_LATER)."""
    if start.mode == "browser":
        how = ("A Globus consent page for it should have opened in the user's browser; if none did, give the USER this "
               f"link: {start.login_url} (single-use, ~10 minutes). Once they allow it, work placed after that gets a "
               "steward, with no restart. ")
    else:
        how = (f"To give it, the USER opens this link: {start.login_url} — Globus then shows a one-time code: ask them "
               "to paste it here and call complete_login(code) with it (single-use, ~10 minutes). ")
    return (f"No steward for this work: {config.EXCHANGE_CONSENT_WHY}. " + how
            + "Never ask the user for a Globus password. " + config.EXCHANGE_CONSENT_LATER)


async def ask_exchange_consent(app: AppCtx) -> None:
    """The ONE ask, per server, for the optional consent to the stewards' exchange (vault `Planned/Stewards.md` §8, B):
    called by a steward placement that found no exchange token (stewards.NO_CONSENT). It arms the consent's own login
    (`app.exchange_flow`: browser — the consent page opens in the user's browser; paste — a link and a code) WITHOUT
    waiting for it, and leaves what it says for the answer of the call that placed (`take_consent_note`). Never again in
    this server: declined or ignored, stewards stay off here — each record says `no_exchange_consent` — until the user
    gives it (here, or by authenticate(stewards=True)); a consent that lands is read by the next placement, no restart.
    Nothing is asked with no flow (hermetic tests), with stewards off, or when the stored login holds the consent
    already (its token failed for another reason). Never raises."""
    flow = app.exchange_flow
    if flow is None or not app.stewards or app.exchange_asked:
        return
    app.exchange_asked = True   # before any wait: concurrent placements ask once
    try:
        if flow.status() != "idle" or not await asyncio.to_thread(flow.login_required):
            return
        start = await asyncio.to_thread(flow.start)
    except Exception as exc:  # noqa: BLE001 - the ask is a courtesy: the placement goes on without a steward
        app.exchange_note = (f"No steward for this work: {config.EXCHANGE_CONSENT_WHY}. Its consent could not be asked "
                             f"just now ({type(exc).__name__}). {config.EXCHANGE_CONSENT_LATER}")
        return
    app.exchange_note = _consent_note(start)


def take_consent_note(app: AppCtx) -> str:
    """What the exchange consent's one ask says (`ask_exchange_consent`), once: "" after. Taken by the answer of the
    call whose placement asked it — submit_job's, ensure_endpoint_up's, run_shell's, run_batch's, open_campaign's
    (server `_said_landed`, `_open_campaign`)."""
    said, app.exchange_note = app.exchange_note, ""
    return said


# What authenticate(stewards=True) answers when there is nothing to ask. No answer names the stewards' flag (vault
# `Planned/Stewards.md` R5).
CONSENT_STEWARDS_OFF = ("Job stewards are off in this server's settings, so it asks no consent for the exchange they "
                        "report through: nothing was asked, and nothing else changes.")
CONSENT_NOT_NEEDED = "The exchange job stewards report through here needs no Globus consent: nothing was asked."
CONSENT_HELD = "The Academy exchange consent is held: work placed from now on gets a steward."
CONSENT_GIVEN = ": work placed from now on gets a steward, with no restart."


async def _exchange_consent(app: AppCtx, mode: LoginMode | None) -> LoginStatus:
    """authenticate(stewards=True): the optional exchange consent, asked now through its own login (the same
    browser/paste flow and wait as the login's; never the login's own flow, so a decline leaves that as it was). Asked,
    it counts as this server's one ask: a placement asks no more. A login that was not stored before is a new one (the
    consent's scope set holds hpc-bridge's own), so its sticky verdicts go, as authenticate()'s do."""
    from .exchange import exchange_scope

    if not app.stewards:
        return LoginStatus(phase="failed", notice=CONSENT_STEWARDS_OFF)
    if exchange_scope() is None:
        return LoginStatus(phase="logged_in", notice=CONSENT_NOT_NEEDED)
    flow = app.exchange_flow
    if flow is None:
        flow = app.exchange_flow = LoginFlow(exchange=True)
    app.exchange_asked = True
    if not await asyncio.to_thread(flow.login_required):
        return LoginStatus(phase="logged_in", notice=CONSENT_HELD)
    fresh = app.login_flow is not None and await asyncio.to_thread(app.login_flow.login_required)
    start, status = await _start_login_and_wait(flow, mode, rearm=False)
    if status == "done":
        if fresh:
            _forget_identity_verdicts(app)
        return LoginStatus(phase="logged_in", notice=(
            "Consent for the Academy exchange given" + await _as_identity() + CONSENT_GIVEN))
    if status in ("failed", "expired"):
        return LoginStatus(phase="failed", notice=(
            f"The Academy exchange consent was not given ({flow.error or status}): job stewards stay off in this "
            "server, and everything else works. authenticate(stewards=True) asks again (with mode='paste' where this "
            "machine's browser cannot be used)."))
    return LoginStatus(phase="needs_login", login_url=start.login_url, login_mode=start.mode,
                       notice=_login_notice(start, flow.error, resume="authenticate(stewards=True)",
                                            what="The optional Globus consent for job stewards is asked",
                                            waited_s=config.login_wait_s() if status == "waiting" else None,
                                            why=config.EXCHANGE_CONSENT_WHY))


async def _authenticate(app: AppCtx, force: bool = False, mode: LoginMode | None = None,
                        stewards: bool = False) -> LoginStatus:
    if stewards:
        return await _exchange_consent(app, mode)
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
        why = EXPIRED_WHY if verdict == "expired" else None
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
    x = app.exchange_flow
    # the code is the exchange consent's when that flow alone waits for one (the login's own comes first)
    if x is not None and x.waits_for_code() and not (flow is not None and flow.waits_for_code()):
        return await _complete_consent(app, x, code)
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


async def _complete_consent(app: AppCtx, flow: LoginFlow, code: str) -> LoginStatus:
    """complete_login(code) for the exchange consent's paste-back: stored, the next placement gets a steward."""
    fresh = app.login_flow is not None and await asyncio.to_thread(app.login_flow.login_required)
    try:
        await asyncio.to_thread(flow.complete_with_code, code)
    except Exception as exc:  # noqa: BLE001 - a bad/expired code is a structured outcome, not a crash
        return LoginStatus(phase="failed", notice=(
            f"consent code not accepted: {type(exc).__name__}: {exc}"[:300] + " — job stewards stay off in this "
            "server, and everything else works; authenticate(stewards=True) gives a fresh link."))
    if fresh:
        _forget_identity_verdicts(app)
    return LoginStatus(phase="logged_in", notice="Consent for the Academy exchange given" + await _as_identity()
                       + CONSENT_GIVEN)


async def _as_identity() -> str:
    """" as <username>" for a login that just landed — so a foreign identity completing the link (anyone who
    held the URL during its window) is visible at once in the transcript (security review 2026-09-04, B-02)."""
    try:
        label = await asyncio.to_thread(globus_identity_label)
    except Exception:  # noqa: BLE001 - the label is a courtesy; the login itself already succeeded
        label = None
    return f" as {label}" if label else ""
