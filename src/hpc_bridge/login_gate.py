"""The Globus login GATE as the tools see it (split step 9, 2026-09-03): arm a login and wait for it
(`_start_login_and_wait`: browser mode waits up to HPC_BRIDGE_LOGIN_WAIT_S and continues in the same call;
a browser attempt that fails during the wait is re-armed in paste mode), the two tool bodies
`_authenticate` / `_complete_login`, and the gate of a call about to reach Globus Compute with no login stored
(`_login_for`: a startup pin's or local dev's, which no connect_facility gated). A new login may be a different
identity, so each forgets the sticky
no-account verdicts and marks the runners stale (warmth._forget_identity_verdicts).

The flow itself — loopback listener, paste-back, the SDK's own client id and token store — is `login.py`,
kept free of any import of the server or the runtime; this module is the seam between the two.

The consent to the Academy exchange is a second login of its own (vault `Planned/Stewards.md` §8, B; AppCtx
`exchange_flow`), into a token-store namespace of its own (login._exchange_storage). Three calls ask it, where it is
missing, another identity's, or one Globus refuses to renew (`consent_state`):
- a compute block or a campaign that hpc-bridge's own program would run (`ask_compute_consent`): it cannot go on without
  the consent, so the call waits for it, whether stewards are on or off;
- the first steward placement of the server that found no exchange token (`ask_exchange_consent`): never waited for;
- the agent's authenticate(stewards=True) (`_exchange_consent`).
Declined or never answered, it stores nothing and the login above is never touched. A pasted code reaches the flow it
belongs to, or is refused in words (`_consent_code`).
"""
from __future__ import annotations

import asyncio
from typing import Literal

from . import config
from .context import AppCtx, facility_meta, serves
from .login import (
    LOGIN_EXPIRED,
    NO_LOGIN,
    LoginFlow,
    LoginMode,
    LoginStart,
    exchange_identity_ok,
    forget_exchange_consent,
    globus_identity_label,
)
from .models import ConsentOutcome, LoginStatus
from .notices.connect import _login_notice
from .warmth import _forget_identity_verdicts


async def _start_login_and_wait(flow: LoginFlow, mode: LoginMode | None = None, *,
                                rearm: bool = True) -> tuple[LoginStart, str]:
    """Arm a login and, in browser mode, wait for it. Returns (start, status). A browser attempt that
    FAILS during the wait (no browser after all, Globus rejected the redirect) is re-armed at once in
    paste mode — the failure is remembered by the flow — so the caller shows a usable link, not an error.
    `rearm` False (the exchange consent, which a decline also fails): the failure is the answer."""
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
        app.call.login_landed = "Globus login landed" + await _as_identity() + ". "
        return None
    return _login_notice(start, flow.error, facility=app.pinned_machine, resume=None,
                         waited_s=config.login_wait_s() if status == "waiting" else None) + (
        " Nothing was sent or started.")


def take_landed(app: AppCtx) -> str:
    """What a login that landed in `_login_for`'s wait says ("Globus login landed as …. "), once: "" after. Taken by
    the answer of the call that waited — ensure_endpoint_up's, run_shell's, reset_session's, or run_batch's /
    submit_job's (server `_said_landed`, `_say_env`)."""
    said, app.call.login_landed = app.call.login_landed, ""
    return said


# What a consent that holds lets happen — never more: a placement can still have none for its own reasons (`small`,
# `unreachable`, `not_rendered`, `small_install`, `token_short`…; review round 1 of #399).
CONSENT_ON = "stewards are on: work placed from now on gets one where its facility and size allow"
COMPUTE_ON = "compute blocks and campaigns can start on an endpoint hpc-bridge set up"
# What stands without one: on a facility endpoint only its stewards stay off.
STAY_OFF = "job stewards stay off; your Globus login is unaffected, and everything else works"
COMPUTE_OFF = "no compute block or campaign can start on an endpoint hpc-bridge set up"
# How the consent's paste code is handed back (the stewards' flag tells it from the login's: `_complete_login`), and how
# it is asked where no link is at hand.
CONSENT_COMPLETE = "complete_login(code, stewards=True)"
SIGN_IN = "call authenticate(stewards=True) and give the user its link"


def _compute_needs_it(app: AppCtx) -> bool:
    """Compute here takes its commands through the exchange. On a facility's own endpoint, or one the user runs, they go
    through Globus Compute, and only the stewards use the exchange. With nothing connected yet: as over SSH."""
    return facility_meta(app).implicit or serves(app)


def _consent_why(app: AppCtx) -> str:
    return config.COMPUTE_CONSENT_WHY if _compute_needs_it(app) else config.EXCHANGE_CONSENT_WHY


def _with_it(app: AppCtx) -> str:
    """What a consent that holds lets happen on this route, with this server's settings."""
    if not _compute_needs_it(app):
        return CONSENT_ON
    return f"{COMPUTE_ON}, and {CONSENT_ON}" if app.stewards else COMPUTE_ON


def _without_it(app: AppCtx) -> str:
    """What stands with none."""
    if not _compute_needs_it(app):
        return STAY_OFF
    return (f"{COMPUTE_OFF}{', and job stewards stay off' if app.stewards else ''}; your Globus login is unaffected, "
            "and login commands and submit_job work")


def _consent_note(app: AppCtx, start: LoginStart, *, renew: bool = False) -> str:
    """What the stewards' one ask for the exchange consent says, on the answer of the call whose placement asked it: why
    (`_consent_why`), how to give it now (the link, by mode), and how to give it later (config.EXCHANGE_CONSENT_LATER).
    `renew`: a consent given earlier that Globus refused to renew (revoked, or expired unused)."""
    lead = ("No steward for this work: the Academy exchange consent given earlier no longer works (Globus refused to "
            "renew it), so it is asked once more — " if renew else "No steward for this work: ")
    if start.mode == "browser":
        how = ("A Globus consent page for it should have opened in the user's browser; if none did, give the USER this "
               f"link: {start.login_url} (single-use, ~10 minutes). Once they allow it, {_with_it(app)}, with "
               "no restart. ")
    else:
        how = (f"To give it, the USER opens this link: {start.login_url} — Globus then shows a one-time code: ask them "
               f"to paste it here and call {CONSENT_COMPLETE} with it (single-use, ~10 minutes). ")
    return (lead + f"{_consent_why(app)}. " + how + "Never ask the user for a Globus password. "
            + config.EXCHANGE_CONSENT_LATER)


async def consent_state(flow: LoginFlow, *, check: bool = True) -> tuple[str, str | None]:
    """Where the exchange consent stands, with why: `missing` — its store holds none; `other_identity` — it is
    another Globus identity than the login's (the real store only: `exchange_identity_ok`), so it is never used;
    else, with `check`, one forced refresh of its tokens (network, off the event loop; as the bootstrap gate checks the
    login): `works`, `expired` — Globus Auth refused the refresh (revoked at app.globus.org, or expired unused) — or
    `unchecked` (no answer either way). Without `check`: `works`."""
    if await asyncio.to_thread(flow.login_required):
        return "missing", None
    if flow.app_factory is None and not await asyncio.to_thread(exchange_identity_ok):
        return "other_identity", None
    if not check:
        return "works", None
    return await asyncio.to_thread(flow.check_stored_login, force_refresh=True)


async def ask_exchange_consent(app: AppCtx) -> None:
    """The stewards' ONE ask, per server, for the consent to the exchange (vault `Planned/Stewards.md` §8, B): called
    by a steward placement that found no exchange token (stewards.NO_CONSENT). When the consent is missing, is
    another identity's (dropped first: `forget_exchange_consent`), or Globus refuses to renew it (`consent_state`:
    review round 1 of #399 — a dead one used to read as held, and was never asked again), it arms the consent's own
    login (`app.exchange_flow`: browser — the consent page opens in the user's browser; paste — a link and a code)
    WITHOUT waiting for it, and leaves what it says for the answer of the call that placed (`take_consent_note`). Never
    again in this server: declined or ignored, stewards stay off here — each record says `no_exchange_consent` — until
    the user gives it (here, or by authenticate(stewards=True)); a consent that lands is read by the next placement, no
    restart. A consent that works after all (its token failed for a passing reason), or one that could not be checked,
    asks nothing and leaves the ask for a later placement. Nothing is asked with no flow (hermetic tests) or with
    stewards off. Never raises."""
    flow = app.exchange_flow
    if flow is None or not app.stewards or app.exchange_asked:
        return
    app.exchange_asked = True   # before any wait: concurrent placements ask once
    try:
        if flow.status() == "waiting":
            return
        state, _why = await consent_state(flow)
        if state in ("works", "unchecked"):
            app.exchange_asked = False   # nothing asked: a later placement that finds no token looks again
            return
        if state == "other_identity":
            await asyncio.to_thread(forget_exchange_consent)
        start = await asyncio.to_thread(flow.start)
    except Exception as exc:  # noqa: BLE001 - the ask is a courtesy: the placement goes on without a steward
        app.exchange_note = (f"No steward for this work: {_consent_why(app)}. Its consent could not be asked "
                             f"just now ({type(exc).__name__}). {config.EXCHANGE_CONSENT_LATER}")
        return
    app.exchange_note = _consent_note(app, start, renew=state == "expired")


def take_consent_note(app: AppCtx) -> str:
    """What the exchange consent's one ask says (`ask_exchange_consent`), once: "" after. Taken by the answer of the
    call whose placement asked it — submit_job's, ensure_endpoint_up's, run_shell's, run_batch's, open_campaign's
    (server `_said_landed`, `_open_campaign`)."""
    said, app.exchange_note = app.exchange_note, ""
    return said


async def ask_compute_consent(app: AppCtx, what: str) -> str | None:
    """The ask of a call that cannot go on without the consent: `what` ("a compute block", "a campaign") takes its
    commands through the exchange. Whether stewards are on does not matter. hpc-bridge's own login comes first, with its
    own link (`_login_for`); then the consent's is armed and, in browser mode, waited for. Never under app.lock.

    None: it landed (said once by this call's answer: `take_landed`), so the call goes on. Else why it does not, with a
    link that is good now; nothing was submitted. A later call gives the same link while it waits, then a new one."""
    if app.login_flow is not None and (needs := await _login_for(app)) is not None:
        return needs
    needs = (f"The user's Globus consent to the Academy exchange is needed before {what} can start here: its commands "
             "go to its node over the exchange")
    nothing = " Nothing was submitted, and nothing bills."
    flow = app.exchange_flow
    if flow is None:
        return f"{needs}. To ask for it, {SIGN_IN}; then make this call again." + nothing
    app.exchange_asked = True   # a steward placement asks no more: this link is the one ask
    try:
        state, _why = await consent_state(flow, check=False)
        if state == "other_identity":
            await asyncio.to_thread(forget_exchange_consent)
        start, status = await _start_login_and_wait(flow, rearm=False)
        if status == "done":
            landed = await _consent_landed(app, flow)
            if landed.phase != "logged_in":
                return f"{landed.notice}{nothing}"
            app.call.login_landed += f"{landed.notice} "
            return None
        if status == "failed" and flow.declined:
            said = f"the error {flow.oauth_error!r}" if flow.oauth_error else "an error"
            return (f"{needs}. {NO_CONSENT_CAME} (Globus answered with {said}, most often the user's Deny). This call "
                    f"asks again when it is made again.{nothing}")
        if status != "waiting":   # no browser could open it here (the next link is to paste a code from), or it lapsed
            start, status = await asyncio.to_thread(flow.start), ""
    except Exception as exc:  # noqa: BLE001 - the page could not be asked for: said, and nothing was started
        return f"{needs}. It could not be asked just now ({type(exc).__name__}): make this call again.{nothing}"
    return _login_notice(start, flow.error, resume=None, what=needs,
                         why="login commands and submit_job work without it; docs/user/login.md says what it covers",
                         complete=f"{CONSENT_COMPLETE}, then make this call again",
                         waited_s=config.login_wait_s() if status == "waiting" else None) + nothing


# What authenticate(stewards=True) answers when there is nothing to ask. No answer names the stewards' flag (vault
# `Planned/Stewards.md` R5).
CONSENT_STEWARDS_OFF = ("Job stewards are off in this server's settings, so it asks no consent for the exchange they "
                        "report through: nothing was asked, and nothing else changes.")
CONSENT_NOT_NEEDED = "The exchange job stewards report through here needs no Globus consent: nothing was asked."
CONSENT_LOGIN_FIRST = ("hpc-bridge's own Globus login comes first, and none is stored: call authenticate() and give "
                       "the user its link; then authenticate(stewards=True) asks the exchange's consent.")
# An ask that gave no new consent — declined, lapsed, failed — says what stands after it (`_no_new_consent`), never
# "stewards stay off" while a consent that works is still stored (train C, the maintainer's real login check: a forced
# re-ask declined left the earlier consent working, and the answer said stewards stay off). Any OAuth error redirect
# without a code reads as a decline (login_flow_manager), so the words never claim it was one: Globus's own code is in
# the answer's `oauth_error` (a call for a block or a campaign has no such field: `ask_compute_consent` names it).
NO_CONSENT_CAME = "The consent page came back without a consent"
DECLINED_WHY = (f"{NO_CONSENT_CAME} (Globus answered with an error, most often the user's Deny; its code is in "
                "oauth_error)")
LAPSED_WHY = "The consent link lapsed unanswered"
ASK_AGAIN = "authenticate(stewards=True) asks again."
CONSENT_OTHER_IDENTITY = ("That consent was given as another Globus identity than hpc-bridge's login, so it is not "
                          "used and was not kept")
# A pasted code with no consent link waiting for it (it lapsed — the ask is never waited for, so this is the common
# case — or none was given): never handed to the login's own flow (review round 1 of #399).
CONSENT_LINK_GONE = ("No link for the exchange's consent waits for that code: a link lasts about 10 minutes, and this "
                     "one lapsed (or none was given). Nothing was exchanged, and hpc-bridge's own login is untouched. "
                     "authenticate(stewards=True) gives a fresh link.")
# Both flows wait for a code, and a code does not say which page gave it: nothing is guessed.
BOTH_WAITING = ("Two Globus links wait for a pasted code — hpc-bridge's login and the consent to the Academy exchange "
                "— and a code does not say which page gave it, so nothing was exchanged. Call complete_login(code, "
                "stewards=True) if the user's code came from the exchange's consent page, or complete_login(code, "
                "stewards=False) if it came from hpc-bridge's login page.")


async def _consent_landed(app: AppCtx, flow: LoginFlow) -> LoginStatus:
    """A consent that landed (browser or paste): used only as the login's own identity — another's is dropped, never
    kept (the real store: `exchange_identity_ok`, as a swarm's sign-in is checked)."""
    if flow.app_factory is None and not await asyncio.to_thread(exchange_identity_ok):
        await asyncio.to_thread(forget_exchange_consent)
        return LoginStatus(phase="failed", consent="other_identity", consent_stands=False, notice=(
            f"{CONSENT_OTHER_IDENTITY}: {_without_it(app)}. {ASK_AGAIN} The user signs in as the identity of "
            "hpc-bridge's login."))
    return LoginStatus(phase="logged_in", consent="given", consent_stands=True, notice=(
        "Consent for the Academy exchange given" + await _as_identity() + f": {_with_it(app)}, with no restart."))


async def _no_new_consent(app: AppCtx, flow: LoginFlow, outcome: ConsentOutcome, why: str, again: str) -> LoginStatus:
    """An ask that gave no new consent (`outcome`: declined, lapsed, failed — a code not taken), said by what stands
    after it: the consent's store is checked as `consent_state` checks it (one forced refresh). A consent that works
    still stands, and the answer says so: whoever needs a token reads the store (stewards._token). None stored, or none
    that works ⇒ what cannot run without it (`_without_it`), the login untouched. Not checked (no answer either way) ⇒
    said so. `again`: how to ask once more."""
    state, detail = await consent_state(flow)
    stands = True if state == "works" else None if state == "unchecked" else False
    if stands:
        words = f"{why}: your earlier consent still stands, so nothing changed: {_with_it(app)}."
    elif stands is None:
        words = (f"{why}. An earlier consent is still stored, but whether it works could not be checked just now "
                 f"({detail}); if it is still said to be missing, authenticate(stewards=True, force=True) asks again.")
    else:
        words = f"{why}: {_without_it(app)}. {again}"
    return LoginStatus(phase="failed", consent=outcome, consent_stands=stands, notice=words,
                       oauth_error=flow.oauth_error if outcome == "declined" else None)


async def _exchange_consent(app: AppCtx, mode: LoginMode | None, force: bool = False) -> LoginStatus:
    """authenticate(stewards=True): the exchange consent, asked now through its own login (the same
    browser/paste flow and wait as the login's, never re-armed in paste mode on a failure — a decline fails the flow
    too; never the login's own flow or store, so whatever happens the login stays as it was). A consent that is held
    is checked first (`consent_state`): one that works is said so; one Globus refused to renew, or another identity's,
    is asked again — and `force` asks again regardless (review round 1 of #399). hpc-bridge's own login comes first.
    With stewards off a facility endpoint has no use for it, so nothing is asked there. Asked, it counts as the
    stewards' one ask: a placement asks no more."""
    from .exchange import exchange_scope

    if not app.stewards and not _compute_needs_it(app):
        return LoginStatus(phase="failed", consent="off", notice=CONSENT_STEWARDS_OFF)
    if exchange_scope() is None:
        return LoginStatus(phase="logged_in", consent="not_needed", notice=CONSENT_NOT_NEEDED)
    if app.login_flow is not None and await asyncio.to_thread(app.login_flow.login_required):
        return LoginStatus(phase="failed", consent="login_first", notice=CONSENT_LOGIN_FIRST)
    flow = app.exchange_flow
    if flow is None:
        flow = app.exchange_flow = LoginFlow(exchange=True)
    app.exchange_asked = True
    state = "forced"
    if not force:
        state, why = await consent_state(flow)
        if state == "works":
            return LoginStatus(phase="logged_in", consent="held", consent_stands=True,
                               notice=f"The Academy exchange consent is held and works: {_with_it(app)}.")
        if state == "unchecked":   # no answer either way: never call a consent dead for a network error
            return LoginStatus(phase="logged_in", consent="unchecked", notice=(
                f"The Academy exchange consent is held; whether it still works could not be checked just now ({why}). "
                "If it is still said to be missing, call authenticate(stewards=True, force=True)."))
        if state == "other_identity":
            await asyncio.to_thread(forget_exchange_consent)
    start, status = await _start_login_and_wait(flow, mode, rearm=False)
    if status == "done":
        return await _consent_landed(app, flow)
    if status == "failed":
        if flow.declined:
            return await _no_new_consent(app, flow, "declined", DECLINED_WHY, ASK_AGAIN)
        return await _no_new_consent(app, flow, "failed", f"The consent page could not be completed in a browser here "
                                     f"({flow.error})", "authenticate(stewards=True) asks again with a link to open "
                                     "anywhere and a code to paste back.")
    if status == "expired":
        return await _no_new_consent(app, flow, "lapsed", LAPSED_WHY, "authenticate(stewards=True) gives a fresh one.")
    what = "The Globus consent to the Academy exchange is asked" + (
        " again (the one given earlier no longer works)" if state == "expired" else "")
    return LoginStatus(phase="needs_login", consent="asked",
                       consent_stands=False if state in ("missing", "expired", "other_identity") else None,
                       login_url=start.login_url, login_mode=start.mode,
                       notice=_login_notice(start, flow.error, resume="authenticate(stewards=True)", what=what,
                                            complete=CONSENT_COMPLETE,
                                            waited_s=config.login_wait_s() if status == "waiting" else None,
                                            why=_consent_why(app)))


async def _authenticate(app: AppCtx, force: bool = False, mode: LoginMode | None = None,
                        stewards: bool = False) -> LoginStatus:
    if stewards:
        return await _exchange_consent(app, mode, force=force)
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

def _consent_code(app: AppCtx, stewards: bool | None) -> bool | None:
    """Whose is a pasted code: True the exchange consent's, False the login's, None — both wait and nothing says which
    (`BOTH_WAITING`). The agent's word first (`stewards`: the consent's notices say `stewards=True`). Unsaid: the flow
    that waits for one; neither waiting, the flow that last handed out a paste link (`LoginFlow.pasted_at`), so a
    consent code that comes after its link lapsed is told so and never reaches the login's flow (review round 1 of
    #399)."""
    if stewards is not None:
        return stewards
    core, x = app.login_flow, app.exchange_flow
    if x is None:
        return False
    core_waits = core is not None and core.waits_for_code()
    x_waits = x is not None and x.waits_for_code()
    if core_waits and x_waits:
        return None
    if x_waits or core_waits:
        return x_waits
    x_at = x.pasted_at if x is not None else None
    core_at = core.pasted_at if core is not None else None
    return x_at is not None and (core_at is None or x_at > core_at)


async def _complete_login(app: AppCtx, code: str, stewards: bool | None = None) -> LoginStatus:
    whose = _consent_code(app, stewards)
    if whose is None:
        return LoginStatus(phase="failed", notice=BOTH_WAITING)
    if whose:
        x = app.exchange_flow
        if x is None or not x.waits_for_code():
            return LoginStatus(phase="failed", consent="link_gone", notice=CONSENT_LINK_GONE)
        return await _complete_consent(app, x, code)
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


async def _complete_consent(app: AppCtx, flow: LoginFlow, code: str) -> LoginStatus:
    """complete_login(code, stewards=True): the exchange consent's paste-back, into its own store (never the login's);
    landed, the next placement's refresh finds it (`_consent_landed`)."""
    try:
        await asyncio.to_thread(flow.complete_with_code, code)
    except Exception as exc:  # noqa: BLE001 - a bad/expired code is a structured outcome, not a crash
        why = f"consent code not accepted: {type(exc).__name__}: {exc}"[:300]
        return await _no_new_consent(app, flow, "failed", why, "authenticate(stewards=True) gives a fresh link.")
    return await _consent_landed(app, flow)


async def _as_identity() -> str:
    """" as <username>" for a login that just landed — so a foreign identity completing the link (anyone who
    held the URL during its window) is visible at once in the transcript (security review 2026-09-04, B-02)."""
    try:
        label = await asyncio.to_thread(globus_identity_label)
    except Exception:  # noqa: BLE001 - the label is a courtesy; the login itself already succeeded
        label = None
    return f" as {label}" if label else ""
