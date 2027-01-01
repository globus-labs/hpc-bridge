"""The connect flow (split step 10, 2026-09-03): bind a facility and bring up its free login shape.

`_connect_facility` is the entry point the agent drives (`_connect`, one function per step): the facility's route
FIRST (`_route_step`: a facility with two routes and none named answers choose_route — read from the registry
anonymously, as list_facilities reads it, before the login and any SSH; Planned/Facility routes), then the Globus login
gate (`_login_gate`, before any other registry read and any SSH), then the resolution ladder (`_resolve_entry`) —
explicit details this session → the registry → the local BYO cache → the SSH probe (`_propose_or_ask`, which proposes
a config for the user to confirm) — then the route's own entry (`_settle_route`, `CatalogEntry.route`), the facility's
context (`_home`: the one the session already has, renewed, else a new one beside the others) and its binding
(`_rebind`), the attach (`_connect_mep`, identity-blind) or the bootstrap (`_bring_up_login`), and the allocation
listing over the login shape (`_finish`). `_commit_proven_facility` writes a BYO
config to the local cache only once the login-shape canary has answered; `_drop_failed_details` drops one whose
bring-up failed on the login node before that, so a connect without details resolves the facility afresh instead of
running it again; `_drop_cached_config` drops a config read from the cache whose bring-up failed or handed off, so the
next connect reads it afresh; `_drop_dead_pin` forgets a login-node pin whose host is unreachable.

The login-shape channel is INJECTED (`run_login`): `core._connect_facility` is a
thin wrapper that supplies `commands._login_runner(app)`, so tests that call `core._connect_facility` and
patch `commands._run_shell` keep working. Tests that patch the probe patch `connect.discover_facility_details`
/ `connect._propose_or_ask`.
"""
from __future__ import annotations

import asyncio
import os
import re
import sys
import time
from dataclasses import dataclass
from typing import cast

from . import (
    binding,
    config,
    earlier,
    elsewhere,
    live_work,
    login_gate,
    reach,
    sched_channel,
    spend_view,
    stewards,
    warmth,
)
from .catalog.entry import PERSONAL_SUFFIX, CatalogEntry, facility_id_problem, route_limits, shown
from .catalog.parsers import PARSERS
from .context import (
    DEFAULT_SHAPE,
    AppCtx,
    FailedDetails,
    LeftBlock,
    ShapeRuntime,
    SshLeft,
    _supported_shapes,
    ask_preauth,
    connected,
    facility_caps,
    facility_key,
    facility_meta,
    facility_ssh,
    forget_preauth,
    serves,
)
from .cost import spend_unit
from .discovery import discover_facility_details
from .dispatch import for_agent
from .earlier import LoginRunner
from .facility.base import _failure_of_the_config, capabilities_of, meta_of, ssh_of, uep_of
from .facility.remote import (
    NeedsPreauth,
    SshTarget,
    _alias_answers,
    _ssh_route,
    is_interactive_auth_failure,
    key_accepted_second_factor_pending,
    offers_one_time_code,
    same_login,
)
from .facility_manager import FacilityContext
from .lifecycle import EndpointState, ProvisionResult, ensure_warm
from .models import (
    ROUTES,
    BlockTerms,
    ConnectFacilityResult,
    FacilityDetails,
    node_proxy_problem,
    validate_host,
)
from .notices.connect import (
    _choose_route_result,
    _directive_note,
    _explain_provision_error,
    _first_contact_note,
    _needs_login_result,
    _needs_preauth_result,
    _route_refused,
    _ssh_left_note,
)
from .notices.phrases import _hpc_bridge_error, _left_block_clause, own_cluster, personal_route_pointer
from .notices.spend import _connect_terms_note, _unapplied_presets_note
from .terms import block_terms
from .warmth import _drop_all_shapes


def _session_is_ours(app: AppCtx, facility: str, entry: CatalogEntry | None) -> bool:
    """Is the session's config for `facility` the one `entry` (what came up) was built from — or none at all (a registry
    entry, a direct call)? Not when a details= of another connect replaced it while this one held the lock: that config
    never ran here (review round 4: a warm bring-up committed the waiting call's untried config as PROVEN)."""
    current = app.session_facilities.get(facility)
    return current is None or current is entry


def _commit_proven_facility(app: AppCtx, facility: str) -> None:
    """PROVEN: the login shape's canary answered — the only step that exercises the network interface
    the probe flags as its riskiest guess. Only now does a BYO config earn a zero-probe reconnect
    (decision 2026-09-03; caching on acceptance remembered a wrong interface every session). Only the BOUND config's
    pending entry (`AppCtx.bound_entry`): another connect's details= that replaced it meanwhile is left pending."""
    if not _session_is_ours(app, facility, app.bound_entry):
        return
    pending = app.pending_facility_cache.pop(facility, None)
    if pending is None:
        return
    started_for = app.bootstrapped_endpoints.get(app.state.endpoint_id or "")
    if app.state.reused and started_for != facility and not _reuse_runs(app, pending):
        # The canary ran on an endpoint that was ALREADY online under an earlier config — it proves nothing
        # about these details (review 2: a bogus interface got committed this way). Leave the old proven
        # entry as it is. An endpoint THIS session bootstrapped and then re-found online is ours: the
        # canary did run on these details (live 2026-09-04: a fresh BYO bring-up was never cached). Ours by its
        # endpoint id AND the facility id it was started for: a later connect of the same facility may reach another
        # endpoint, and two facility ids on one host share one endpoint (round 2 of 2026-12-06: the second id's
        # untried config had been cached as proven).
        return
    try:
        binding._facility_store().put(*pending)
    except OSError as exc:   # a cache: the next session probes again, and the file is left for the user
        print(f"hpc-bridge: the proven config for {pending[0]} was not cached ({exc})", file=sys.stderr)


def _reuse_runs(app: AppCtx, pending: tuple[str, dict]) -> bool:
    """A configuration confirmed with details= and brought up on a REUSED endpoint is cached only when the cache has no
    record for its host that the cache rung would serve, and the endpoint is known to run what it says: its own
    worker_init, read from its published template (`adopt_endpoint`), is these details' env_setup — no "started with a
    different env_setup" note. A returning user whose facilities.json lost the record (deleted by hand, a new laptop)
    reattached, confirmed the probe's proposal, ran work, and the next session probed again (returning-user cell c14,
    2026-10-30). An existing proven record is never replaced from a reuse, and nothing unconfirmed is saved: `pending`
    holds details= only. A record the cache rung refuses (`_cache_serves`: a scheduler_options line or a scratch_root
    hpc-bridge no longer accepts) is never served, so it is no proven record to protect: it counts as absent, and the
    correction the user confirmed from its offer replaces it — before, the offer came back in every new session (review
    of #410, round 4, and its scheduler_options twin on main)."""
    host = pending[0]
    try:
        stored = binding._facility_store().get(host)
    except Exception:  # noqa: BLE001 - an unreadable cache proves nothing either way: leave it
        return False
    if stored is not None and _cache_serves(stored):
        return False
    ssh = facility_ssh(app)
    return ssh.endpoint_worker_init is not None and not ssh.worker_init_note


def _cache_serves(stored: dict) -> bool:
    """Whether the cache rung (`_ladder_entry`) would serve this facilities.json record rather than offer it back: False
    for one whose scheduler_options or scratch_root hpc-bridge refuses now (`_cached_refusal_proposal`,
    `_cached_scratch_root_proposal`). Any other trouble reading it is left as it was: a record is protected."""
    try:
        details, _ = binding._directive_details(FacilityDetails(**stored))
        binding._entry_from_written("cached", details)
    except (binding.SchedulerOptionsError, binding.ScratchRootError):
        return False
    except Exception:  # noqa: BLE001 - not one the rung offers back: protected as before
        return True
    return True


def _drop_failed_details(app: AppCtx, facility: str, notice: str, entry: CatalogEntry) -> str:
    """A configuration this session gave with details= failed ON THE LOGIN NODE (`facility.base._failure_of_the_config`)
    before it was ever proven: drop it from the session (and from what would be cached once proven), so a connect
    without details= resolves the facility afresh — the registry, a config already proven for that host, else a probe
    that proposes one — instead of running it again. Live 2026-10-16 (lmod_bootstrap): a made-up `module load
    gcc/10.2.0` failed the remote configure; the connect without details that the refusal's advice named re-ran it and
    failed the same way, because the session kept the entry before the bring-up had proven it.

    Dropped, not marked: every reader of `AppCtx.session_facilities` (the no-details rung, `_without_details`)
    then keeps one meaning — a config the session keeps is one still coming up or proven — and none has to learn to skip
    a mark. Why it failed is kept apart (`AppCtx.failed_details`), for the next answer to say, and the facility this
    failed connect left BOUND is marked (`AppCtx.dropped_binding`), so ensure_endpoint_up and run_shell do not bring the
    dropped config up either (warmth._provision refuses). Kept: a PROVEN config (the login shape came up on it, or the
    local cache had it — never pending), whose later failure is the facility's or the network's — and so one equal to
    the config the local cache holds as proven for that host (re-sent as it was, or as an older plugin cached it with a
    bare scheduler option: compared as written, the cache rung would serve it again anyway), and one whose bring-up
    already got past `start` this session (`AppCtx.details_started`: a later poll re-runs the venv check, whoami and
    list through env_setup, and a flaky login node must not cost a config that started). Only this connect's OWN config
    is dropped (`entry`): a details= that replaced it while this bring-up held the lock is another call's, and stays.
    How its scheduler_options were written (`AppCtx.directive_notes`) is dropped with it: no later answer says it.
    `notice`: the failure's own. Returns the sentence that ends that answer: what a connect does next, with details= and
    without. Callers hold app.lock."""
    pending = app.pending_facility_cache.get(facility)
    if pending is None or app.session_facilities.get(facility) is not entry or facility in app.details_started:
        return ""
    host, dump = pending
    try:  # compared through the model: a config an older plugin cached carries no field it now defaults
        stored = binding._facility_store().get(host)
        # …and as the cache rung serves it: its scheduler_options written as directives, as `dump`'s are (a bare
        # option an older plugin cached is the same config); one with a line now refused is not served as it is
        proven = (binding._directive_details(FacilityDetails(**stored))[0].model_dump(mode="json")
                  if stored is not None else None)
    except Exception:  # noqa: BLE001 - an unreadable or invalid cache proves nothing: the config stays unproven
        proven = None
    if proven == dump:
        return ""
    del app.pending_facility_cache[facility]
    app.session_facilities.pop(facility, None)
    app.directive_notes.pop(facility, None)  # how it was written goes with it: no later answer says it of another
    failed = FailedDetails(ssh_host=host, error=notice)
    app.failed_details[facility] = failed
    app.dropped_binding = (app.facility, (
        f"connect_facility({facility!r}) failed to bring up the configuration given with details= ({_one_line(notice)})"
        f", and hpc-bridge does not keep it, so no tool brings it up. {_afresh(facility, host)}; or give details= "
        "again (this configuration, or a corrected one). Nothing was started."))
    routes = (f"{_afresh(facility, host)}, and does not run this one; with details= it runs the configuration given — "
              "this one again, or a corrected one (an env_setup left out of details= comes from the latest proposal "
              "for this facility)")
    # on its own line: the failure before it is often the login node's own text, with no full stop of its own
    if "connect_facility again" in notice:  # its own advice, made one with this: which connect does what
        return f"\nThis configuration (details=) is not kept. So, to connect_facility again as above: {routes}."
    return f"\nThis configuration (details=) is not kept: {routes}."


def _afresh(facility: str, host: str) -> str:
    """What connect_facility(facility, ssh_host=host) without details= does when this session keeps no configuration for
    `facility`: the resolution ladder below the session's own rung, said as it will happen."""
    return (f"connect_facility({facility!r}, ssh_host={host!r}) without details resolves the facility afresh — the "
            f"registry's entry if it lists {facility!r}, else a configuration already proven for that host, else a "
            "probe of the login node that proposes one")


def _without_details(app: AppCtx, facility: str, host: str) -> str:
    """What a connect_facility without details= for `facility` does next, said as it will happen (advice that sends the
    agent there must come true): while this session keeps a configuration for it, that one wins over every other rung
    — unless the call names another ssh_host, which is resolved afresh (the kept one is not run for it)."""
    kept = app.session_facilities.get(facility)
    if kept is None:
        return _afresh(facility, host)
    said = (f"connect_facility({facility!r}) without details reconnects with the configuration this session keeps for "
            f"it (for {kept.ssh_host!r}) and proposes nothing while that one is kept")
    if host != kept.ssh_host:
        said += f"; {_afresh(facility, host)}, and does not run the kept one"
    return said


def _forget_kept_config(app: AppCtx, facility: str) -> None:
    """The configuration this session keeps for `facility` is replaced by one resolved for another host the call named:
    what was kept of it goes with it — its pending cache write (never committed as PROVEN on another config's canary),
    its `details_started` mark, its directive note."""
    app.session_facilities.pop(facility, None)
    app.pending_facility_cache.pop(facility, None)
    app.details_started.discard(facility)
    app.directive_notes.pop(facility, None)


def _drop_cached_config(app: AppCtx, facility: str, entry: CatalogEntry) -> None:
    """A configuration this session READ from facilities.json (`AppCtx.from_cache`) whose bring-up failed or handed off
    (needs_preauth) leaves the session, so the next connect resolves the facility afresh — that host's record again, or
    a probe if the user deleted it — instead of running the kept copy (Perlmutter report 2026-10-29, items 1b and 3: a
    retry naming the facility's own host, and one after the record was deleted, both ran it again). Free: the record is
    still on disk. A details= config keeps its own rule (`_drop_failed_details`). Only this connect's own `entry`.
    Callers hold app.lock."""
    if facility in app.from_cache and app.session_facilities.get(facility) is entry:
        del app.session_facilities[facility]
        app.directive_notes.pop(facility, None)  # the re-read says its rewrite again


def _access_proven(entry: CatalogEntry) -> bool:
    """Has this user's SSH access to `entry`'s login host been PROVEN — a facilities.json record for that host, which is
    written only once the login canary answered there (`_commit_proven_facility`)? A stranger has none."""
    try:
        return bool(entry.ssh_host) and binding._facility_store().get(entry.ssh_host) is not None
    except Exception:  # noqa: BLE001 - an unreadable cache proves nothing
        return False


def _preauth_handoff(app: AppCtx, facility: str, target, entry: CatalogEntry, *, otp_ok: bool) -> ConnectFacilityResult:
    """The bring-up was denied in a way an interactive login completes: hand it to the user (`_needs_preauth_result`),
    resumed by `connect_facility(<id>)`. A config read from facilities.json is re-read then (`_drop_cached_config`)."""
    _drop_cached_config(app, facility, entry)
    ask_preauth(app, facility_key(app), target, resume=f"connect_facility({facility!r})")
    return _needs_preauth_result(facility, target, otp_ok=otp_ok)


_LEAD_ERROR_CAP = 300  # of the dropped config's failure, in the next answer's opening


def _one_line(text: str) -> str:
    """A failure's text as one line of at most `_LEAD_ERROR_CAP` characters (the end marked "…")."""
    why = " ".join(text.split())
    return why if len(why) <= _LEAD_ERROR_CAP else why[: _LEAD_ERROR_CAP - 1] + "…"


def _failed_details_lead(facility: str, failed: FailedDetails) -> str:
    """How every answer to a connect without details= opens while a details= of this session lies dropped
    (`_drop_failed_details`): what failed, so the fresh answer is read against it."""
    return (f"The details= given earlier for {facility!r} failed to come up ({_one_line(failed.error)}) and is not "
            "kept: this connect did not run it. ")


def _ours(app: AppCtx) -> bool:
    """Is the bound endpoint one THIS session bootstrapped over SSH? By its endpoint id (`bootstrapped_endpoints`):
    a later connect of the same facility id may reach another endpoint, online from an earlier session."""
    return app.state.endpoint_id is not None and app.state.endpoint_id in app.bootstrapped_endpoints


def _reuse_note(app: AppCtx, reused: bool, fac) -> str:
    """How a connect's answer names the endpoint it reached. An endpoint this session stood up, found online again,
    answers `reused: false` (#78), so its note says outright that it is the same endpoint: two gpt-oss agents read the
    false field as "a new endpoint was set up" (sweep 2026-12-06, P3; the user's decision, option b). Only the
    endpoint this session started is called the same one (`_ours`)."""
    if reused and _ours(app):
        return ("reconnected to the endpoint this session started (zero-SSH): the SAME endpoint, not a new one "
                "(`reused` is true only for one from before this session). ")
    if reused:
        return "reused the already-online endpoint (zero-SSH reconnect). "
    return _first_contact_note(fac)

def _venv_note(fac) -> str:
    """What this bring-up did to hpc-bridge's endpoint venv, when it built one (a first build, or a repair)."""
    res = ssh_of(fac).venv_built
    if res is None or not getattr(res, "built", False):
        return ""
    aside = f"; the broken one was moved to {res.moved_aside}" if getattr(res, "moved_aside", None) else ""
    return f"built hpc-bridge's endpoint venv {res.path} ({res.reason}){aside}. "


def _start_note(fac) -> str:
    """What this bring-up's start did beyond starting: it waited out a dead manager's pid file
    (`RemoteEndpointCLI.start_note`)."""
    return ssh_of(fac).start_note


def _master_alive(target) -> bool:
    """Is a shared SSH connection (ControlMaster) already open for `target`? (`SshTarget.master_alive`)"""
    alive = getattr(target, "master_alive", None)
    return bool(alive is not None and alive())


async def _ride_pinned_master(app: AppCtx, fac, target) -> bool:
    """A bring-up on an alias with no shared connection of its own: ride the one this session went over to a pinned
    login node of the SAME alias, user and socket directory (`AppCtx.pinned_masters`, kept by stopping._login_gate
    when a teardown rode it), while it is still open — never a new login. A bring-up may land on any login node, and
    this one is the user's own sign-in, its host key checked against the alias's (HostKeyAlias). The bring-up then
    pins the node it ran on, as any does. True when it rides one (the facility's CLI now targets it)."""
    alias = str(getattr(target, "ssh_alias", None) or getattr(target, "host", None) or "")
    kept = app.pinned_masters.get(alias) if alias else None
    ssh = ssh_of(fac)
    if kept is None or not ssh.has_cli or kept == target or not same_login(kept, target):
        return False
    if not await asyncio.to_thread(_master_alive, kept):
        app.pinned_masters.pop(alias, None)   # closed (or expired): nothing to ride
        return False
    ssh.retarget(kept)
    return True


async def _online_endpoint(fac) -> str | None:
    """UUID of an online endpoint of ours at `fac`, asked of the Globus web service only — NO SSH. None when
    there is none, or the facility cannot say (no finder, no profile, a web error: `find_online_endpoint`
    already swallows those to None so the caller falls through to the path that surfaces them)."""
    ssh = ssh_of(fac)
    finder, name = ssh.find_online_endpoint, ssh.endpoint_name
    if finder is None or not name:
        return None
    try:
        return await finder(name)
    except Exception:  # noqa: BLE001 - "can't tell" reads as "none online"; the bootstrap path reports the cause
        return None


def _drop_dead_pin(fac) -> bool:
    """A login-node PIN (endpoints.json) that no longer answers is dropped, so the next connect goes
    back to the facility's canonical host — pins used to be permanent (vault audit 2026-09-03). Only
    an UNREACHABLE host qualifies: a refused login keeps the pin (the host is fine; the access isn't).
    Only the pin goes (`LoginNodeStore.drop_pin`): the endpoint record stays, since it also says which token store
    hpc-bridge placed (`seeded_credentials`, which teardown wipes) and which login node the manager runs on.
    True when a pin was in use and got dropped.

    The facility's host is probed where the client's ssh connects for the alias: its HostName AND its port (`ssh -G`).
    An ssh-config Host such as `perlmutter` is no name a resolver knows, so a probe of the alias itself read as a
    client-side outage and kept the dead pin (Perlmutter report 2026-10-29, #1); a port-forward's `localhost` probed
    on 22 instead of its 2222 did the same (2026-11-03). Through a ProxyJump/ProxyCommand no TCP probe reaches the
    far side: the failure the caller saw is then never read as the client's outage, and the pin goes."""
    ssh = ssh_of(fac)
    store, alias = ssh.store, meta_of(fac).alias
    target, name = ssh.target, ssh.endpoint_name
    if store is None or not alias or target is None or not name or getattr(target, "host", alias) == alias:
        return False
    if _alias_answers(_ssh_route(alias)) is False:
        # The facility's canonical host doesn't answer either: a CLIENT-side outage (VPN off, no network),
        # not a dead pin. Dropping it would send teardown/login_shell to the round-robin alias later
        # and orphan the endpoint the pin protects (review 2). Keep the pin.
        return False
    try:
        return store.drop_pin(alias=alias, name=name)
    except Exception:  # noqa: BLE001 - best-effort hygiene; the structured failure is what matters
        return False

def _discovered_partition(app: AppCtx, facility: str, entry: CatalogEntry) -> bool:
    """A facility you bring yourself whose partition is the one the login-node probe proposed for it this session
    (kept by the details= the user confirmed): its default partition was discovered, not named."""
    draft = app.proposed_drafts.get(facility)
    return (entry.facility_key == binding.SESSION_KEY and draft is not None and draft.ssh_host == entry.ssh_host
            and draft.partition == entry.defaults.partition)

def _next_block_terms(app: AppCtx) -> BlockTerms | None:
    """The terms the bound facility's next billed block would start on — read from the config a new compute runtime
    would get (`warmth._seed_uec`); nothing is built or started. None if it cannot be read (the connect goes on)."""
    if DEFAULT_SHAPE not in _supported_shapes(app):
        return None
    try:
        return block_terms(app, ShapeRuntime(user_endpoint_config=warmth._seed_uec(app, DEFAULT_SHAPE)))
    except Exception:  # noqa: BLE001 - a preview must never fail the connect it describes
        return None

async def _connect_facility(
    app: AppCtx, facility: str, ssh_host: str | None = None, details: FacilityDetails | None = None,
    *, route: str | None = None, run_login: LoginRunner,
) -> ConnectFacilityResult:
    """The connect flow (`_connect`), after the facility's route is settled (`_route_step`). While a details= this
    session gave for `facility` lies dropped after its bring-up failed (`_drop_failed_details`), a connect without
    details= resolves the facility afresh, and its answer opens with what failed (a proposal says it within its own
    cap; a login gate, which resolved nothing yet, does not) — until a details= replaces it or the facility comes up.

    A connect without details= resolves its config before it waits for `app.lock`: when another connect changed this
    session's config for the facility meanwhile (it dropped or replaced it, under the lock), `_connect` answers None
    and the connect resolves again — never running the config that other call just dropped (review 2026-10-20). A
    Globus login that landed during the first pass is still named in the answer (`_Again.login_note`)."""
    app.proposed_facility = None  # a draft belongs to the connect that made it: even a route's question clears it
    step = await _route_step(app, facility, route, details, ssh_host)
    if isinstance(step, ConnectFacilityResult):
        return step
    carried = ""
    for _ in range(2):
        facility = step.facility or facility
        failed = app.failed_details.get(facility) if details is None else None
        res = await _connect(app, facility, ssh_host, details, run_login=run_login, failed=failed, carried=carried,
                             step=step)
        if isinstance(res, _Again):
            carried, step = res.login_note, res.step or step
            continue
        if failed is not None and res.phase not in ("needs_login", "proposed_facility_details"):
            res.notice = _failed_details_lead(facility, failed) + (res.notice or "")
        return res
    return ConnectFacilityResult(
        phase="failed", facility=facility,
        notice=(f"{carried}this session's configuration for {facility!r} changed twice while this call waited for "
                "other connects to finish, so it brought nothing up. Call connect_facility again. Nothing was "
                "started."))


@dataclass(frozen=True)
class _Again:
    """`_connect`'s answer when the session's config it resolved changed while it waited for the lock: resolve again,
    carrying the login note this pass made (a login that landed in it would otherwise go unnamed) and the route step as
    this pass left it (a failed registry read it made again after a login is not taken from before that login)."""

    login_note: str
    step: _Route | None = None


@dataclass(frozen=True)
class _Route:
    """What `_route_step` settled before the login gate: the route asked for (None: the one this client chose for the
    facility, or its one route — settled again on the resolved entry, `_settle_route`), and what the registry read to
    settle it gave — `read`: the registry answered, `entry` being its entry or None for no such facility; `error`: the
    read failed — which the ladder takes instead of reading the registry again: one read per connect, an outage
    included (its SDK retries take 11–22 s; review round 1). Only a login that lands in a pass of the connect has a
    failed read made again, in that pass (`_connect`): it may have failed on the stored login the gate replaced. A
    later pass (`_Again`) takes the step as that pass left it. `facility`: the facility's own name, where the connect
    was given its personal route's (`_personal_base`); the connect goes on by it."""

    route: str | None
    entry: CatalogEntry | None = None
    read: bool = False
    error: Exception | None = None
    facility: str | None = None


def _personal_base(app: AppCtx, facility: str) -> str | None:
    """`crux` of `crux-personal`, the id that answers and records give a two-route facility's personal route
    (`CatalogEntry.route`) and that no registry entry has: a connect of that name means that route, where the registry
    has nothing by the whole name and `_has_personal` holds of what it has by this one. None: a name of another form, or
    one this session has a configuration of the user's own by, dropped ones too — or has by this one, which is then no
    name of the registry's."""
    base = facility.removesuffix(PERSONAL_SUFFIX)
    if base in ("", facility) or base in app.session_facilities or any(
            facility in own for own in (app.session_facilities, app.failed_details, app.from_cache)):
        return None
    return base


def _has_personal(entry: CatalogEntry | None, ssh_host: str | None) -> bool:
    """Whether a connect by the id of `entry`'s personal route is of that route: it has two, and the call names no other
    host. One it names is where a cluster of the user's own is, and is never answered with the registry's machine."""
    return entry is not None and entry.personal is not None and ssh_host in (None, "", entry.personal.ssh_host)


def _settle_route(app: AppCtx, facility: str, entry: CatalogEntry, route: str | None) -> str | ConnectFacilityResult:
    """Which route of `entry` this connect binds: the one named, else the one this client's user chose for the facility
    (`ClientCtx.route_chosen`), else its one route. Two routes and none of those: the question (choose_route). One it
    does not offer: refused, naming the routes it has. A route chosen on a two-route facility is kept for the client, so
    its user is asked once. A personal route asked of a facility the registry offers none for is told how to reach it
    over SSH anyway: as a cluster of your own, under a name of your own (`notices.phrases.own_cluster`)."""
    routes = entry.routes()
    kept = app.route_chosen.get(entry.id)
    chosen = route or (kept if kept in routes else None)
    if chosen is None:
        if len(routes) > 1:
            return _choose_route_result(facility, entry, reach=app.reach)
        chosen = routes[0]
    if (why := entry.route_problem(chosen)) is not None:
        if chosen == "personal":
            why += f". To reach it over SSH, {own_cluster(entry.id)}"
        return _route_refused(facility, why)
    if len(routes) > 1:
        app.route_chosen[entry.id] = chosen
    return chosen


def target_key(app: AppCtx, facility: str, ssh_host: str | None, details: FacilityDetails | None,
               route: str | None) -> str | None:
    """The key (`FacilityContext.key`) of the facility this connect binds once it runs — or None: it would only answer
    a question or a refusal (a route to choose or refused, a facility it cannot resolve: a proposal, a request for
    details), or this cannot be told from local data. The re-bind guard holds new calls off only for a connect whose
    facility is known (review round 2 of #380, F1: a typo held stops off for a minute). Local data only, synchronous,
    no write (round 3, A): the session's config, the registry's offline copy (`binding.local_catalog_entry`) and the
    BYO cache — never a registry read, which can take 11–22 s in an outage. A miss is no marker: at worst some
    starvation, never a safety matter. It can name one for a connect that then refuses before it re-binds (a bad
    details=, a host it rejects, a login it waits for) — that holds the other calls off for at most REBIND_WAIT_S
    (logged, vault `Modules/sched_channel.md`)."""
    if route is not None and route not in ROUTES:
        return None
    if details is not None:   # a configuration of the user's own: one route, personal
        return facility if route != "facility" else None
    entry = app.session_facilities.get(facility)
    if entry is not None and ssh_host and ssh_host != entry.ssh_host:
        entry = None
    if entry is None:
        entry = binding.local_catalog_entry(facility)
    if entry is None and (base := _personal_base(app, facility)) is not None:   # (as `_route_step` takes such a name)
        whole = binding.local_catalog_entry(base)
        if whole is not None and _has_personal(whole, ssh_host):
            return whole.route("personal").id if route != "facility" else None
    if entry is None:   # the BYO cache rung (`_ladder_entry`), read only
        host = ssh_host or app.from_cache.get(facility) or config.ssh_host()
        try:
            cached = binding._facility_store().get(host or facility)
        except Exception:  # noqa: BLE001 - an unreadable cache: the connect would probe, re-binding nothing yet
            cached = None
        known = route != "facility" and cached is not None and (not host or cached.get("ssh_host") == host)
        return facility if known else None
    routes = entry.routes()
    kept = app.route_chosen.get(entry.id)
    chosen = route or (kept if kept in routes else None) or (routes[0] if len(routes) == 1 else None)
    return entry.route(chosen).id if chosen is not None and entry.route_problem(chosen) is None else None


def renews(app: AppCtx, facility: str, route: str | None) -> FacilityContext | None:
    """The facility of the session a connect of `facility` would renew, by its name and route alone (in memory: nothing
    is read): the only one that answers to both. None: one new to the session, or not to be told yet — a call in flight
    on another facility never holds this connect off (`_home` finds the one it renews before it binds anything). None
    too with nothing connected: of several first connects at once only one takes the local default's place, so none of
    them holds that before it binds (its calls, all refused with nothing connected, hold no connect off either)."""
    manager = app.facility_manager
    asked = route or app.route_chosen.get(facility)
    named = [c for c in manager.contexts if not c.implicit and facility in c.names
             and asked in (None, "facility" if capabilities_of(c.facility).facility_endpoint else "personal")]
    return named[0] if len(named) == 1 else None


def _home(app: AppCtx, entry: CatalogEntry, fac) -> FacilityContext | None:
    """The facility of the session this connect renews, now that `entry` and the facility built from it say which one:
    the one bound under its key, else one bound to the very same endpoint under another name (one endpoint has one lock
    and one guard), else the local default nothing chose that its client started on. None: new to the session."""
    chosen = [c for c in app.facility_manager.contexts if not c.implicit]
    same = [c for c in chosen if c.key == entry.id] or [c for c in chosen if _one_endpoint(c.facility, fac)]
    return same[0] if same else app.last if app.last.implicit else None


def _one_endpoint(a, b) -> bool:
    """Whether two facilities are one endpoint: a facility endpoint by its id, one of the user's own by the host it is
    reached at and its name there."""
    if capabilities_of(a).facility_endpoint != capabilities_of(b).facility_endpoint:
        return False
    one, two = meta_of(a), meta_of(b)
    if capabilities_of(a).facility_endpoint:
        return one.endpoint_id is not None and one.endpoint_id == two.endpoint_id
    name = ssh_of(a).endpoint_name
    return name is not None and one.alias is not None and (name, one.alias) == (ssh_of(b).endpoint_name, two.alias)


def busy(facility: str, other: sched_channel.InFlight) -> ConnectFacilityResult:
    """A connect refused by the re-bind guard: a call is in flight on the facility it would renew."""
    return ConnectFacilityResult(phase="busy", reason=sched_channel.CALL_IN_FLIGHT, facility=facility,
                                 notice=f"Nothing was changed: {sched_channel.in_flight_words(other)}.")


async def _route_step(
    app: AppCtx, facility: str, route: str | None, details: FacilityDetails | None, ssh_host: str | None = None,
) -> _Route | ConnectFacilityResult:
    """The facility's route, settled BEFORE anything is done, the Globus login gate included (Planned/Facility routes,
    D3): a facility with two routes and no route named (nor one this client chose) answers choose_route; a route that
    is not there is refused, naming the ones that are. The registry is read here as list_facilities reads it —
    anonymously, no login and no SSH (`binding._make_search_client` never prompts) — and its answer, or its failure, is
    handed to the ladder (`_Route`). A read that fails leaves the route to `_settle_route` after the gate, where the
    outage is said. A configuration given with details= is reached over SSH: its one route is personal. One this
    session already holds for the facility (the ladder's first rung) is settled on as it stands, without a registry
    read. A personal route's own id (`_personal_base`) names both the facility and the route: a second read, of the
    facility, once the registry has said that it has nothing by the whole name; in an outage the offline copy alone,
    never a second wait for the registry."""
    if route is not None and route not in ROUTES:
        return _route_refused(facility, "route is 'facility' (the facility's own multi-user endpoint) or 'personal' "
                                        f"(your own endpoint, which hpc-bridge stands up over SSH), not {shown(route)}")
    if details is not None:
        if route == "facility":
            return _route_refused(facility, f"details= describe a cluster of your own, reached over SSH: {facility!r} "
                                            "has one route there, 'personal'")
        return _Route(route)
    if (own := app.session_facilities.get(facility)) is not None:
        # asked or refused on it now; the pick itself is made again on what the ladder resolves (which may not be it)
        held = _settle_route(app, facility, own, route)
        return held if isinstance(held, ConnectFacilityResult) else _Route(route)
    base = _personal_base(app, facility)
    entry = whole = error = None
    try:
        catalog = binding.make_catalog()
        entry = await catalog.get(facility)
        if entry is None and base is not None:
            whole = await catalog.get(base)
    except Exception as exc:  # noqa: BLE001 - an outage is said after the gate, where the facility is resolved
        error = exc
        whole = binding.local_catalog_entry(base) if base is not None else None
    if base is not None and whole is not None and _has_personal(whole, ssh_host):
        if route == "facility":
            return _route_refused(facility, f"{facility!r} is the personal route of {base!r}. For the facility's own "
                                            f"endpoint, call connect_facility({base!r}, route='facility')")
        chosen = _settle_route(app, base, whole, "personal")
        return chosen if isinstance(chosen, ConnectFacilityResult) else _Route(chosen, whole, read=True, facility=base)
    if error is not None:
        return _Route(route, error=error)
    if entry is None:
        if route == "facility":
            return _route_refused(facility, f"{facility!r} is not in the registry, so it has no facility endpoint "
                                            "here: a cluster you bring is reached over SSH, its one route 'personal'")
        return _Route(route, None, read=True)
    chosen = _settle_route(app, facility, entry, route)
    if isinstance(chosen, ConnectFacilityResult):
        return chosen
    return _Route(chosen, entry, read=True)


async def _connect(
    app: AppCtx, facility: str, ssh_host: str | None, details: FacilityDetails | None,
    *, run_login: LoginRunner, failed: FailedDetails | None, carried: str = "", step: _Route | None = None,
) -> ConnectFacilityResult | _Again:
    """The connect flow: the Globus login gate, the configuration to bring up (`_resolve_entry`) and its route
    (`_settle_route`: `step` is what `_route_step` settled), the facility built from that route's entry, its context
    (`_home`), then, on that one and under its lock (`_bind`), the re-bind (`_rebind`) and either the attach of a
    facility endpoint (`_connect_mep`) or the bring-up of the login shape (`_bring_up_login`), and the answer
    (`_finish`). `_Again` when a connect without details= finds, once it holds the lock, that the session's config it
    resolved is no longer the session's (`_connect_facility` then resolves again). `carried`: the login note an earlier
    pass made."""
    step = step or _Route(None)
    app.proposed_facility = None  # a draft belongs to the connect that made it: this one proposes again, or doesn't
    if ssh_host:
        try:
            ssh_host = validate_host(ssh_host)
        except ValueError as exc:
            return ConnectFacilityResult(phase="failed", facility=facility, notice=f"hpc-bridge error: {exc}")
    login_note = await _login_gate(app, facility, carried)
    if isinstance(login_note, ConnectFacilityResult):
        return login_note
    if step.error is not None and login_note != carried:
        # a login landed in THIS pass (the gate added its note to what an earlier pass carried): the read before it may
        # have failed on the stored login it replaced, so it is made again. The step goes on with the pass
        # (`_Again.step`), so a later pass never takes the stale failure; in a rare race (a login, then another
        # pass) that pass may read the registry once more. By a personal route's own id the ladder has nothing to
        # find: the route step, which knows such a name, makes that read
        again = (_Route(step.route) if _personal_base(app, facility) is None
                 else await _route_step(app, facility, step.route, details, ssh_host))
        if isinstance(again, ConnectFacilityResult):
            return again
        step, facility = again, again.facility or facility
    resolved = await _resolve_entry(app, facility, ssh_host, details, failed, step)
    if isinstance(resolved, ConnectFacilityResult):
        return resolved
    chosen = _settle_route(app, facility, resolved.entry, step.route)
    if isinstance(chosen, ConnectFacilityResult):
        return chosen
    # the route's own entry from here on: a personal route's has its own id, so nothing below mixes the two
    entry = resolved.entry.route(chosen)
    offer = binding.offer_of(resolved.entry, chosen)
    reason = binding._unsupported_entry_reason(entry)
    if reason is None and entry.allocation is not None and entry.allocation.parser not in PARSERS:
        reason = (
            f"allocation parser {entry.allocation.parser!r} not implemented yet "
            f"(have: {sorted(PARSERS)})"
        )
    if reason:
        return ConnectFacilityResult(phase="unsupported", facility=facility, notice=reason)
    # HPC_BRIDGE_ACCOUNT is the account of the facility HPC_BRIDGE_MACHINE names, never of another one; a connect where
    # a preset goes unused is told so in one clause
    pin = app.facility_manager.pin
    named = binding._names_machine(entry, pin)
    preset = config.account() if named else None
    presets_note = _unapplied_presets_note(named=named, facility_endpoint=entry.compute_mep_uuid is not None,
                                           own_partition=entry.facility_key == binding.SESSION_KEY,
                                           route=binding.presets_route(entry, pin))
    try:
        # off the loop: it may run `ssh -G` (a subprocess with a 10 s timeout) to read ~/.ssh/config
        fac = await asyncio.to_thread(binding._facility_from_entry, entry, account=(preset or ""), pin=pin)
        ssh_of(fac).share_ghosts(app.ghost_endpoints)   # a ghost the reattach found is not re-adopted
    except Exception as exc:  # noqa: BLE001 - a facility that cannot be built (bad entry, store I/O) is a structured failure
        return ConnectFacilityResult(
            phase="failed",
            facility=facility,
            notice=f"hpc-bridge error: {type(exc).__name__}: {exc}"[:500],
        )
    # On its own context from here: the one it renews, or a new one beside the session's others. A new one, or the
    # local default nothing chose, becomes this facility's at once: another connect to it finds it and waits for its
    # lock, and a connect to another facility never takes the same one.
    manager = app.facility_manager
    home = _home(app, entry, fac)
    placeholder = home.facility if home is not None and home.implicit else None
    context = home or manager.bind(FacilityContext(facility=fac), default=False)
    if home is None or placeholder is not None:
        context.facility, context.machine, context.bound_entry = fac, facility, entry
    view = app.on(context)
    if placeholder is not None:
        live_work.let_go_elsewhere(view)
    try:
        with sched_channel.rebind_guard(view, "connect_facility", facility) as other:
            if other is not None:
                sched_channel.hold_new_calls(view, "connect_facility", facility)
                return busy(facility, other)
            return await _bind(view, facility, resolved, entry, fac, offer=offer, new=home is None, step=step,
                               login_note=login_note, presets_note=presets_note, run_login=run_login)
    finally:
        if app.call.bound is not context:   # it never got to bind it
            if placeholder is not None:
                context.facility, context.machine, context.bound_entry = placeholder, None, None
                if context is not app.last or app.client not in app.clients:   # its client moved on meanwhile, or left
                    manager.leave(context)
            elif home is None and not context.calls_in_flight:   # (another connect to it may be waiting)
                manager.drop(context)


async def _bind(
    app: AppCtx, facility: str, resolved: _Resolved, entry: CatalogEntry, fac, *, offer: str | None, new: bool,
    step: _Route, login_note: str, presets_note: str, run_login: LoginRunner,
) -> ConnectFacilityResult | _Again:
    """The connect's last steps, on the facility it binds (`app` is on it) and in every shape's turn: the re-bind, the
    attach or the bring-up, and the answer. `new`: the session was not bound to it before. The session's other
    facilities stay as they are; the answer names them (`elsewhere.kept_words`)."""
    # the turns are taken for the re-bind (sched_channel.rebind_lock: its guard entry kept while it waits, bounded by
    # its bring-up from when it has them); what it waits for outside, it waits for without the lock (turns.Turns.aside)
    async with sched_channel.rebind_lock(app):
        if resolved.session_scoped and app.session_facilities.get(facility) is not entry:
            # another connect changed this session's config for the facility while this one waited for its turn (it
            # dropped a failed one, or a details= replaced it): nothing is touched, and the connect resolves again
            return _Again(login_note, step)
        if app.teardown_task is not None and not app.teardown_task.done():
            # The teardown runs on the facility it snapshotted, but re-binding under it would drop the shapes its
            # spend report and state-clearing read — finish it first (review 2026-09-05 #3).
            return ConnectFacilityResult(
                phase="failed", facility=facility,
                notice=("a teardown of the current endpoint is still running on its login node. Call "
                        "teardown_endpoint to wait for it (it reports 'down' when done), then connect_facility again."),
            )
        old = await _rebind(app, facility, entry, fac, offer=offer, new=new)
        if facility_caps(app).facility_endpoint:  # a facility-run multi-user endpoint: attach, don't provision
            checks_note = _left_job_note(app, old.endpoint_id, old.ssh_left)
            # blocks an EARLIER server left on it, from their records (no scheduler channel here): named, never billed
            mep_note = earlier.mep_left(app, old.here)
            res = await _connect_mep(app, facility, fac, left=bool(checks_note or mep_note) or old.left is not None
                                     or old.others_up)
            if res.phase == "needs_account":  # attached, on another config: the details= that failed is history
                app.failed_details.pop(facility, None)
            same = old.here is not None and old.here == old.endpoint_id
            res.notice = (login_note + presets_note + checks_note + mep_note + old.prior_note(same=same)
                          + (res.notice or ""))
            return old.beside(res)
        block = await _bring_up_login(app, facility, entry, fac)
        if isinstance(block, ConnectFacilityResult):
            return old.beside(block)
    return old.beside(await _finish(app, facility, entry, fac, block, old, run_login=run_login,
                                    lead=login_note + presets_note + resolved.directive_note))


async def _login_gate(app: AppCtx, facility: str, carried: str) -> str | ConnectFacilityResult:
    """The Globus login gate — after the route step's one anonymous registry read (`_route_step`), before every other
    step and before any SSH: the login note that opens the answer (`carried`, and the identity a login that landed
    while this call waited landed as), or the needs_login answer. The note grows past `carried` only when a login
    lands in this pass (`_connect` reads the registry again then, where the read before the gate failed).

    Every non-`unsupported` outcome needs Globus (the SSH path seeds the endpoint's credential from our token storage;
    the MEP path dispatches with it). Found in review (2026-09): constructing the Compute SDK Client for the catalog on
    a fresh install ran the SDK's OWN command-line login — a URL on stdout and input() on stdin, i.e. the MCP transport
    — which is why the gate once preceded every registry read; `binding._make_search_client` builds it with
    do_version_check=False and never prompts (anonymous with no login, as list_facilities reads), so the route step's
    read may come first (review round 1 of facility routes verified it). A phase, not a prompt: the agent shows the
    link, the user's browser completes it, the next call proceeds. (login_required() is a local SQLite read; the check
    that the stored login still works adds a token refresh only for an access token past its expiry.)"""
    # A stored login Globus refuses to renew is gated like a missing one (live 2026-10-14: it passed, the MEP attach
    # said only "template not readable", and an SSH bootstrap would copy the dead token to the login node); a check
    # that cannot reach Globus carries on as before.
    verdict = (await login_gate._stored_login(app.login_flow))[0] if app.login_flow is not None else "works"
    if app.login_flow is None or verdict not in ("missing", "expired"):
        return carried
    why = login_gate.EXPIRED_WHY if verdict == "expired" else None
    start, status = await login_gate._start_login_and_wait(app.login_flow)
    if status != "done":
        return _needs_login_result(facility, start, app.login_flow.error,
                                   waited_s=config.login_wait_s() if status == "waiting" else None, why=why)
    # the browser flow completed while we waited — carry straight on with the connection, but NAME the identity that
    # landed: on this (most common) path nothing else would (security review B-02). A new login may be another
    # identity, and runners hold the old token: forget both first, as authenticate() does.
    warmth._forget_identity_verdicts(app)
    return (carried + "Globus login landed" + await login_gate._as_identity()
            + (login_gate.REPLACED if why == login_gate.EXPIRED_WHY else "") + ". ")


@dataclass(frozen=True)
class _Resolved:
    """The configuration a connect resolved (`_resolve_entry`), before anything is bound."""

    entry: CatalogEntry
    directive_note: str   # how its scheduler_options were written as directives, said back ("" when none was)
    session_scoped: bool  # this session's own config (a connect without details= took it, or put the cache's there)


async def _resolve_entry(
    app: AppCtx, facility: str, ssh_host: str | None, details: FacilityDetails | None, failed: FailedDetails | None,
    step: _Route | None = None,
) -> _Resolved | ConnectFacilityResult:
    """Which configuration this connect brings up — or the answer when there is none to bring up yet (a refused
    details=, a proposal, a question for the SSH host). An explicit details= is a (re)definition that overrides every
    other rung (`_details_entry`); without it, the resolution ladder (`_ladder_entry`, which takes the registry's answer
    `_route_step` read, when it read one). The entry may offer two routes: the caller binds one (`_settle_route`)."""
    if details is not None:
        return _details_entry(app, facility, details)
    return await _ladder_entry(app, facility, ssh_host, failed, step)


def _name_refused(facility: str, outage: str | None = None) -> ConnectFacilityResult | None:
    """A name for a facility of the user's own that cannot be its catalog id (`facility_id_problem`) — refused before
    anything is probed, built or started: the name becomes the terms' `facility`, which the user's confirm screen
    shows. `outage`: the registry could not be read, so the name may still be a catalogued facility's subject."""
    why = facility_id_problem(facility)
    if why is None:
        return None
    if outage:   # main's advice for an outage stands: list_facilities needs the same registry (review round 1)
        notice = (f"The facility registry (a Globus Search index) is unavailable — {outage}. That is the registry: if "
                  "this is a catalogued facility, connect_facility again once the registry is back (a maintenance "
                  f"window is usually short). As your own facility's name it is refused — {why}. Nothing was started.")
    else:
        notice = (f"{why}. Call connect_facility again with such a name (a catalogued facility: its id from "
                  "list_facilities). Nothing was started.")
    return ConnectFacilityResult(phase="failed", facility=facility, notice=notice)


def _details_entry(app: AppCtx, facility: str, details: FacilityDetails) -> _Resolved | ConnectFacilityResult:
    """The configuration given with details=, kept by this session from here on — or why it is refused. It OVERRIDES
    any cached session entry or catalog match, so a correction after discovery actually takes effect. Previously the
    cached entry (frozen on the FIRST call — even one that later failed) silently won, so a wrong field could never be
    fixed and stranded the whole session (seen live on Midway). What it leaves out of a proposal (env_setup, the
    partitions seen) comes from that proposal. The facility's name becomes its id: one outside the rule is refused
    first (`_name_refused`)."""
    if (refused := _name_refused(facility)) is not None:
        return refused
    if details.env_setup is None:
        # env_setup is optional after a proposal: the proposal's line is used, never an agent's copy of it
        draft = app.proposed_drafts.get(facility)
        # the advice says what a connect without details does from HERE (this session may keep a config for it)
        if draft is None or draft.env_setup is None:
            return ConnectFacilityResult(
                phase="failed", facility=facility,
                notice=("details= has no env_setup and there is no proposal for this facility to take it from. "
                        f"Give env_setup; otherwise {_without_details(app, facility, details.ssh_host)}. Nothing "
                        "was started."))
        if draft.ssh_host != details.ssh_host:
            return ConnectFacilityResult(
                phase="failed", facility=facility,
                notice=(f"details= has no env_setup, and the proposal for {facility!r} was for {draft.ssh_host!r}, "
                        f"not {details.ssh_host!r}: its env_setup may not fit. Give env_setup; otherwise "
                        f"{_without_details(app, facility, details.ssh_host)}. Nothing was started."))
        details = details.model_copy(update={"env_setup": draft.env_setup})
    if details.partitions is None:
        # what the probe saw of each partition rides the proposal: kept server-side like its env_setup, so a
        # details= that leaves it out (as the proposal asks) still sizes the block by it (hpc_bridge.resources)
        draft = app.proposed_drafts.get(facility)
        if draft is not None and draft.partitions and draft.ssh_host == details.ssh_host:
            details = details.model_copy(update={"partitions": draft.partitions})
    if (why := node_proxy_problem(details.node_proxy)) is not None:   # where a node_proxy enters (never on a read)
        return ConnectFacilityResult(phase="failed", facility=facility,
                                     notice=f"invalid facility details: {why}. Nothing was started.")
    try:
        # scheduler_options as the submit script carries them (a bare "-l …" gets the scheduler's prefix), said back
        details, rewrites = binding._directive_details(details)
        entry = binding._entry_from_written(facility, details)   # written once: not again inside
    except Exception as exc:  # noqa: BLE001 - bad details -> structured failure, not a crash
        return ConnectFacilityResult(
            phase="failed",
            facility=facility,
            notice=f"invalid facility details: {type(exc).__name__}: {exc}"[:_DETAILS_ERROR_CAP],
        )
    directive_note = _directive_note(rewrites)
    if directive_note:  # kept until a result carries it (a needs_preauth first is resumed with no details)
        app.directive_notes[facility] = directive_note
    else:
        app.directive_notes.pop(facility, None)
    # this session's config, kept from here so a connect while it comes up keeps polling it (and a one-time-code
    # handoff resumes it); on disk only once PROVEN (_commit_proven_facility); dropped by _drop_failed_details if it
    # fails on the login node before that
    app.session_facilities[facility] = entry
    app.from_cache.pop(facility, None)       # the session's config is this one, not the cache's
    app.failed_details.pop(facility, None)  # a new config replaces the one that failed
    app.details_started.discard(facility)   # …and has not started yet
    # persist for LOCAL DISCOVERY (keyed on its ssh_host, which FacilityDetails requires non-empty) — but only once the
    # login shape is PROVEN warm
    app.pending_facility_cache[facility] = (details.ssh_host, details.model_dump(mode="json"))
    return _Resolved(entry, directive_note, session_scoped=False)


async def _ladder_entry(
    app: AppCtx, facility: str, ssh_host: str | None, failed: FailedDetails | None, step: _Route | None = None,
) -> _Resolved | ConnectFacilityResult:
    """The resolution ladder, for a connect without details=: this session's own config (never a dropped one, nor one
    for another host than the call names) → the registry, which wins for any catalogued id → the local BYO cache (a
    config proven earlier, keyed on ssh_host) → the SSH probe, which proposes a config (`_propose_or_ask`). A registry
    error is treated as "unresolved" (the cache may still serve, the agent can still supply details), not a hard fail.
    `failed`: a details= this session gave that lies dropped — the facility is resolved afresh for its host, and a
    proposal opens with what failed."""
    if failed is not None and not ssh_host:
        ssh_host = failed.ssh_host  # the host the dropped details= named: the facility is resolved afresh for it
    entry = app.session_facilities.get(facility)  # never the dropped config: _drop_failed_details took it out
    if entry is not None and ssh_host and ssh_host != entry.ssh_host:
        # the call names another host than the config this session keeps: resolved afresh for that host, never the
        # kept config silently (Perlmutter report 2026-10-29, #1: a retry naming the facility's own host went to the
        # kept config's dead login node again)
        entry = None
    if entry is None and not ssh_host:
        ssh_host = app.from_cache.get(facility)  # a config read from facilities.json and dropped: that record again
    session_scoped = entry is not None  # read before the lock: checked again once it is held (_connect)
    # the rewrite of the session's own config, said until a result carries it — never a dropped config's (its note
    # went with it: _drop_failed_details)
    directive_note = app.directive_notes.get(facility, "") if entry is not None else ""
    lead = _failed_details_lead(facility, failed) if failed is not None else ""
    registry_error: Exception | None = None
    if entry is None:
        # THE REGISTRY WINS for any catalogued id (decision 2026-09-03: curated entries are the stable
        # ones). Found live: the maintainer's local cache held an SSH-era `globus1` config that would
        # have shadowed the registry's MEP entry and silently taken the SSH path. Read once per connect: what
        # `_route_step` read before the gate stands — an entry, no such facility, or the registry's failure.
        if step is not None and step.read:
            entry = step.entry
        elif step is not None and step.error is not None:
            registry_error = step.error
        else:
            try:
                entry = await binding.make_catalog().get(facility)
            except Exception as exc:  # noqa: BLE001 - registry unreachable -> the cache may still serve
                registry_error = exc
    if entry is None and (refused := _name_refused(
            facility, binding.registry_outage(registry_error) if registry_error is not None else None)) is not None:
        # not the registry's, so the name would become a config's id: one outside the rule is refused before the cache
        # is read or the login node probed
        return refused
    if entry is None:
        # LOCAL DISCOVERY: a previously-confirmed BYO config for this host, cached to disk (keyed on
        # ssh_host, canonical; facility id as fallback) — only for facilities the registry does NOT
        # know (or when it is unreachable). Used with NO SSH probe; bootstrap then reuses the online
        # endpoint over the web. A stale/invalid cache falls through to the probe. The host is the call's, else
        # HPC_BRIDGE_SSH_HOST — the one the probe would use (`_propose_or_ask`): with the host pinned by env, a connect
        # with no ssh_host missed the record for it and probed again (sweep 2026-12-06, P2)
        host = ssh_host or config.ssh_host()
        cached = binding._facility_store().get(host or facility)
        if cached is not None and host and cached.get("ssh_host") != host:
            # a record whose host is not the host it is filed under must never redirect the bootstrap (C-5)
            cached = None
        if cached is not None:
            proxy_note = ""
            if node_proxy_problem(cached.get("node_proxy")) is not None:   # an earlier plugin took an https:// one,
                # which the node agent ignored (it connected direct): served without it, saying so, never re-probed
                proxy_note = (f"the cached configuration's node_proxy {cached['node_proxy']!r} is left out: an "
                              "https:// proxy was never used (the node agent connects direct); give an http:// one "
                              "with details= if the nodes need it. ")
                cached = {**cached, "node_proxy": None}
            try:
                cached_details, rewrites = binding._directive_details(FacilityDetails(**cached))
                entry = binding._entry_from_written(facility, cached_details)
                _forget_kept_config(app, facility)  # one kept for another host (the call named this one)
                app.session_facilities[facility] = entry
                app.from_cache[facility] = host
                session_scoped = True
                directive_note = _directive_note(rewrites) + proxy_note  # a bare option cached by an earlier plugin
                if directive_note:
                    app.directive_notes[facility] = directive_note
            except binding.SchedulerOptionsError:  # cached before such lines were refused: offered back, without
                # them, for the user to confirm — "with ssh_host=" would re-read this same record (keyed on it);
                # after a dropped details=, it opens with what failed, as a probe's proposal does
                return _cached_refusal_proposal(app, facility, FacilityDetails(**cached), lead=lead)
            except binding.ScratchRootError as exc:   # cached before such a root was refused: offered back as it is,
                # saying why, for the user to spell the path out — never skipped silently for a fresh probe — until a
                # correction is proven, which replaces it (`_reuse_runs` counts the refused record as absent)
                return _cached_scratch_root_proposal(app, facility, cached_details, str(exc), lead=lead)
            except Exception:  # noqa: BLE001 - stale/invalid cached config
                entry = None
    if entry is None and registry_error is not None:
        # the registry, not the facility: say so in the service's words, and put "connect again" first — a
        # catalogued facility (polaris, reached through its own endpoint) is no SSH cluster to probe instead
        return await _propose_or_ask(
            facility, ssh_host,
            f"the facility registry (a Globus Search index) is unavailable — "
            f"{binding.registry_outage(registry_error)}. That is the registry, not {facility!r}: if it is a "
            "catalogued facility, connect_facility again once the registry is back (a maintenance window is "
            "usually short). To use a cluster you bring instead, give its SSH host (ssh_host=… or "
            "HPC_BRIDGE_SSH_HOST) to probe it, or supply details= directly.", app=app,
            proposal_lead=lead)
    if entry is None:
        # the registry answered and knows no such facility, and no record is cached: the reuse ladder's facility
        # endpoint rung does not apply, so our own endpoint for the host is asked for before any SSH (`reattach`)
        app.unlisted_facilities.setdefault(facility, set()).add(ssh_host or "")   # a name the user gave: never reported
        return await _propose_or_ask(
            facility, ssh_host,
            f"{facility!r} isn't in the catalog. Give me its SSH host (ssh_host=… or "
            "HPC_BRIDGE_SSH_HOST) and I'll probe the login node to propose a config, or supply "
            "details= directly (or list_facilities() if you meant a catalogued one).", app=app,
            proposal_lead=lead, reattach=True)
    return _Resolved(entry, directive_note, session_scoped)


@dataclass(frozen=True)
class _Rebound:
    """What the re-bind (`_rebind`) let go of, for the answer to name — a re-bind cancels nothing: the session spend so
    far, whether the facility is new to the session (`new`: then nothing was let go of), what the session's other
    facilities have up (`others`, `others_up`: elsewhere.kept_words), a Globus Compute block left billing (`left`,
    #178), the old binding's scheduler, endpoint id and kind (`gc`: its blocks are behind Globus Compute), and a node
    job left in its scheduler (`ssh_left`). `here`: the new binding's endpoint id when it is a facility endpoint (None:
    an SSH facility, whose id comes with its bring-up)."""

    # the session's spend so far, as a sentence says it (spend_view.Bill), or "" for none; None: not to be said to who
    # asked (`Call.tells_spend`)
    spent: str | None
    left: LeftBlock | None
    scheduler: str | None
    endpoint_id: str | None
    gc: bool
    ssh_left: SshLeft | None
    here: str | None
    # the session's figure is priced by a charge factor for another facility: a block billed here ends that
    factor_ends: bool = False
    new: bool = False
    others: str = ""
    others_up: bool = False

    def prior_note(self, *, same: bool) -> str:
        """What the re-bind did to this facility's earlier blocks, with the session spend so far (`_prior_note`) — a
        block left billing is named whatever the figure; nothing where nothing was spent, or this facility is new to
        the session (`beside` says the spend then)."""
        if self.new or (not self.spent and self.left is None):
            return ""
        return _prior_note("none" if self.spent == "" else self.spent, self.left, self.scheduler, same=same,
                           old_gc=self.gc, factor_ends=self.factor_ends)

    def beside(self, res: ConnectFacilityResult) -> ConnectFacilityResult:
        """The connect's answer, whatever came of it, ending with the session's other facilities (`others`)."""
        if self.others:
            res.notice = f"{res.notice or ''} {self.others}".strip()
        return res


async def _rebind(app: AppCtx, facility: str, entry: CatalogEntry, fac, *, offer: str | None = None,
                  new: bool = False) -> _Rebound:
    """Bind the facility `app` is on to `fac`, built from `entry` (one route's): what its earlier binding left is
    remembered (`_Rebound`), its shapes are dropped with their spend banked, a repair of it is unwound, the blocks it
    left are forgotten unless this binding is their endpoint again, and the new facility, entry, terms' origin,
    session-shell root and personal route on offer (`offer`: `binding.offer_of`) are bound. From here on it is the
    facility of a call that names none: this agent's, and one's that has made no call yet. The session's other
    facilities are left as they are. `new`: the session was not bound to this one, so nothing is let go of. Callers
    have every shape's turn (`_bind`), once no teardown is running."""
    app.teardown_task = None  # a FINISHED teardown's result belongs to the endpoint this connect replaces
    # this connect got past the one-time login it was asked for, if any, however the facility was spelled then
    forget_preauth(app, facility, entry.id, entry.subject, *entry.facility_names())
    compute, old_eid = app.shapes.get(DEFAULT_SHAPE), app.state.endpoint_id
    old_gc = not serves(app)
    left = None
    if compute is not None and old_gc:
        # its blocks are behind Globus Compute: nothing cancels this one, which bills on — remember it (#178)
        left = warmth._leave_block(app, DEFAULT_SHAPE, compute, how="reconnect")
    elif compute is not None:
        # a node job: a re-bind cancels nothing either (a stop does), so its block idles on to its latest end — banked
        # there, as a facility endpoint's is (review round 1: it was banked to now), and never named here: `ssh_left`
        # says what is left
        warmth._leave_block(app, DEFAULT_SHAPE, compute, how="reconnect", remember=False)
    sched = facility_meta(app).scheduler
    ssh_left = None if old_gc else warmth._ssh_left(compute)   # said, not "nothing billed"
    if ssh_left is None and not old_gc and old_eid is not None:
        # an earlier re-bind left it and dropped the shape it was read from: name it again
        ssh_left = app.ssh_left.get(old_eid)
    if ssh_left is not None and old_eid is not None:  # until a confirmation or a stop there (warmth, server)
        app.ssh_left[old_eid] = ssh_left
    _drop_all_shapes(app, bank=True)  # the old endpoint's runners and handles are gone
    if old_eid is not None:           # …and a block of ours left there is one the next question names: read afresh
        app.earlier.pop(old_eid, None)
    spend_view.write_clocks(app)      # …and its block's row says how far it is counted, before the figure is read
    bill = spend_view.session_bill(app)
    spent = None if not app.call.tells_spend else bill.words() if any(bill.amounts.values()) else ""
    # …and a repair of it, cancelled there: unwound before this binding brings anything up (review round 2)
    async with app.turns.aside("login"):
        await warmth._settle_env_repairs(app)
    # Blocks a facility stop, detach or switch left belong to THAT endpoint: a reconnect to it keeps them (the next
    # stop still names them); a bind to any other endpoint drops them, and the account its identity was mapped to.
    here = meta_of(fac).endpoint_id if capabilities_of(fac).facility_endpoint else None
    app.left_blocks = [b for b in app.left_blocks if here is not None and b.endpoint_id == here]
    app.billed_to = {k: t for k, t in app.billed_to.items() if here is not None and k[0] == here}
    app.job_seen_since = {k: t for k, t in app.job_seen_since.items() if here is not None and k[0] == here}
    if not app.left_blocks and (here is None or here != old_eid):
        app.worker_user = None
    app.facility = stewards.bind_facility(fac, app.stewards)   # (its blocks' block memory: stewards on only)
    app.bound_entry = entry   # what this binding was built from: only its pending config may be committed as proven
    app.personal_route = offer  # where a facility endpoint's limits point (notices.phrases.personal_route_pointer)
    app.dropped_binding = None  # a new facility object: what a dropped config's bring-up refused is behind it
    app.machine = facility   # (the records are keyed by the entry's catalog id, whichever spelling was typed)
    # where this binding's default partition and account come from, for every block's terms (BlockTerms)
    app.terms_origin = binding._terms_origin(entry, discovered=_discovered_partition(app, facility, entry),
                                              pin=app.facility_manager.pin)
    # The session-shell root follows the bound facility — else run_shell would use the local
    # ~/.hpc-bridge path on the remote node (same resolution as lifespan's).
    app.scratch_root = binding._resolve_scratch_root(fac)
    # HPC_BRIDGE_CHARGE_FACTOR prices one facility's node-hours (cost._factor): a session priced on another one is told
    # what a block billed here does to its figure
    factor_ends = (app.call.tells_spend and spend_unit(app) == "billing units" and bool(app.billed_on)
                   and facility_key(app) not in app.billed_on)
    connected(app)
    # (the spend: said by `prior_note` for a facility the session was bound to)
    others, others_up = elsewhere.kept_words(app, spent if new and spent else "")
    others += f" {_FACTOR_ENDS}" if new and factor_ends else ""
    return _Rebound(new=new, others=others if new or others_up else "", others_up=others_up,
                    spent=spent, left=left, scheduler=sched, endpoint_id=old_eid,
                    gc=old_gc, ssh_left=ssh_left, here=here, factor_ends=factor_ends)


async def _bring_up_login(
    app: AppCtx, facility: str, entry: CatalogEntry, fac,
) -> ProvisionResult | ConnectFacilityResult:
    """Bring up the bound SSH facility's free login shape (`warmth._provision`, its canary forced): its state ("warm"
    once a worker answered, else still coming up), or the answer when it cannot come up — a one-time-code handoff, or
    a failure said in the facility's words (a dead pin dropped, a config the login node refused dropped). A warm login
    shape PROVES this connect's config (`_commit_proven_facility`). Callers have every shape's turn, after `_rebind`."""
    # An MFA facility (curated `auth_method: mfa-otp`) with no shared connection yet: don't burn a failing
    # SSH attempt (and a fail2ban strike) to learn what the entry already says — hand off first. But ONLY
    # a bootstrap needs SSH: reuse asks the web service whether our endpoint is online and the login shape
    # runs over AMQP. So the reuse check comes first — live 2026-09-04 the code was requested, typed, and
    # then never used, because the very next step found the endpoint online (zero-SSH reconnect).
    target = ssh_of(fac).target
    if getattr(entry, "auth_method", None) == "mfa-otp" and target is not None:
        async with app.turns.aside("login"):
            closed = not await asyncio.to_thread(_master_alive, target)
            online = await _online_endpoint(fac) if closed else None
            closed = closed and online is None and not await _ride_pinned_master(app, fac, target)
        if closed:
            ask_preauth(app, facility_key(app), target, resume=f"connect_facility({facility!r})")
            return _needs_preauth_result(facility, target, otp_ok=True)
        if online is not None:
            app.state = EndpointState(endpoint_id=online, reused=True)  # _provision then skips the bootstrap
    try:
        block = await warmth._provision(app, "login", force_canary=True)
        if not app.state.reused and app.state.endpoint_id:  # a FRESH bootstrap: later calls re-find it online
            app.bootstrapped_endpoints[app.state.endpoint_id] = facility  # and read as reused (`_ours`)
        if (facility in app.pending_facility_cache and app.session_facilities.get(facility) is entry
                and not app.state.reused):  # a reused endpoint ran none of this config: nothing of it started
            app.details_started.add(facility)  # past `start` on it: a later poll's failure never drops it
    except Exception as exc:  # noqa: BLE001 - provisioning unavailable (e.g. non-Linux host)
        # A denial that OFFERS an interactive method is the pre-auth handoff, not "no access": the
        # discovery probe knew this; the registry/cached bootstrap path did not (Expanse, live 2026-09-04 —
        # a curated MFA entry came back NO SSH ACCESS and the agent went hunting in ~/.ssh/config).
        if target is not None and key_accepted_second_factor_pending(str(exc)):
            return _preauth_handoff(app, facility, target, entry, otp_ok=True)
        notice = _explain_provision_error(exc, fac)
        # So is any denial that offers a password or keyboard-interactive on a host this user has PROVEN access to
        # (a facilities.json record): NERSC is password + one-time code, and its denial still lists publickey
        # (Perlmutter report 2026-10-29, #2). A stranger whose key is refused on a 2FA site (Anvil) has no such
        # record: still NO SSH ACCESS.
        if (target is not None and notice.startswith("NO SSH ACCESS") and is_interactive_auth_failure(255, str(exc))
                and _access_proven(entry)):
            return _preauth_handoff(app, facility, target, entry, otp_ok=offers_one_time_code(str(exc)))
        dropped = False
        if notice.startswith(("CANNOT REACH", "UNKNOWN HOST KEY")):
            async with app.turns.aside("login"):
                dropped = await asyncio.to_thread(_drop_dead_pin, fac)
        if dropped:
            notice += " (The remembered login-node pin was dropped: the next connect resolves the facility's host afresh.)"  # noqa: E501
        if _failure_of_the_config(exc):  # the login node ran the config and refused it: not run again unasked
            notice += _drop_failed_details(app, facility, notice, entry)
        _drop_cached_config(app, facility, entry)
        return ConnectFacilityResult(phase="failed", facility=facility, notice=notice)
    if block == "warm" and _session_is_ours(app, facility, entry):  # never another connect's waiting config
        _commit_proven_facility(app, facility)
        app.failed_details.pop(facility, None)  # up, on whichever config: the details= that failed is history
        app.details_started.discard(facility)   # proven now (or the cache's): nothing pending to protect
    return block


def _coming_up_words(app: AppCtx, entry: CatalogEntry) -> str:
    """What a connect whose login node is still coming up tells the agent to do: call it again shortly — or, where the
    check sent to the login node is still out, wait for it in one call with ensure_endpoint_up(shape='login',
    wait_s=60), which only watches that check (bring_up._wait_for_block), then connect again."""
    then = " to read your allocations" if entry.allocation is not None else ""
    if warmth.check_out(app, "login") is None:
        return f"bringing up the login node; call connect_facility again shortly{then}."
    return (f"bringing up the login node: ensure_endpoint_up(shape='login', wait_s=60) waits for it in one call; then "
            f"call connect_facility again{then}.")


async def _finish(
    app: AppCtx, facility: str, entry: CatalogEntry, fac, block: ProvisionResult, old: _Rebound,
    *, lead: str, run_login: LoginRunner,
) -> ConnectFacilityResult:
    """The answer to a connect that brought up an SSH facility's login shape: `provisioning` while it comes up, else
    `needs_account` — with the allocations listed over it where the entry names a listing command. Every answer first
    names what may still bill (what the re-bind left, `old`; reach work another session left open; blocks an earlier
    server left), so none says "nothing billed" while something may, then states the next block's terms. `lead`: the
    login, presets and directive notes, which open the reuse note. Called off the lock."""
    ssh = ssh_of(fac)
    wi_note = ssh.worker_init_note  # an edited env_setup that a reused endpoint does not run
    reuse_note = lead + _reuse_note(app, app.state.reused, fac) + wi_note + _venv_note(fac) + _start_note(fac)
    # `reused` in the RESULT means "reattached to an endpoint from before this session" — our own
    # just-started endpoint re-found online is not a reuse the agent should report as one (by its endpoint id)
    reused = app.state.reused and not _ours(app)
    reuse_note = old.prior_note(same=False) + reuse_note   # what it cost, and a block left billing: never lost
    checks_note = _left_job_note(app, old.endpoint_id, old.ssh_left)
    reuse_note = checks_note + reuse_note
    # something of this session is still up, here or elsewhere: never "nothing billed"
    still = bool(checks_note) or old.left is not None or old.others_up
    terms = _next_block_terms(app)
    rewrite_held = app.directive_notes.pop(facility, None)  # the result below carries it (bar a failed listing)
    if block != "warm":  # login node still coming up — nothing to read yet
        app.allocations_unread = entry.allocation is not None
        return ConnectFacilityResult(
            phase="provisioning",
            facility=facility,
            reused=reused,
            block=terms,
            notice=reuse_note + _coming_up_words(app, entry),
        )
    # Blocks an EARLIER server process left on this endpoint (hpc_bridge.earlier): checked against the scheduler through
    # the login endpoint just proven (one command, only while such a record is open), and named first — so this answer
    # never says "Nothing is started or billed yet" while one bills (live 2026-11, job 40), and says whether a yes to
    # the next block's terms reuses it. After them, with the reach tools off, reach work another session left open, with
    # the tools that see and end it (hpc_bridge.reach): named too, never "nothing billed".
    if reach_note := reach.open_work_note(app):
        reuse_note, still = reach_note + reuse_note, True
    if app.state.endpoint_id is not None:
        await earlier.refresh(app, app.state.endpoint_id, run_login, force=True)
        if earlier_note := earlier.connect_note(app):
            reuse_note, still = earlier_note + reuse_note, True
    if entry.allocation is None:  # no auto-listable allocations -> the human supplies the account
        return ConnectFacilityResult(
            phase="needs_account",
            facility=facility,
            reused=reused,
            allocations=[],
            block=terms,
            notice=reuse_note + "login node is up; hpc-bridge reads no allocation listing here. "
            + _connect_terms_note(app, terms, left=still),
        )
    out = await run_login(entry.allocation.command)
    if out.phase != "complete" or out.exit_code != 0:
        if rewrite_held:  # not said here: the next connect says it
            app.directive_notes[facility] = rewrite_held
        return ConnectFacilityResult(
            phase="failed",
            facility=facility,
            notice=f"allocation discovery ({entry.allocation.command!r}) failed: "
            f"{out.notice or for_agent(out).stderr_snippet or out.phase}",  # its stderr, cut as run_shell's
        )
    app.allocations_unread = False
    allocations = PARSERS[entry.allocation.parser](out.stdout)
    units = {a.units for a in allocations if a.units}
    if len(units) == 1:  # the facility's own billing unit: the terms' cost says it (resources.charge)
        app.charge_unit = units.pop()
        terms = _next_block_terms(app)
    return ConnectFacilityResult(
        phase="needs_account",
        facility=facility,
        reused=reused,
        allocations=allocations,
        block=terms,
        notice=reuse_note + ("login node is up; your allocations are listed (`allocations`). " if allocations else
                             "login node is up; the allocation listing returned none. ")
        + _connect_terms_note(app, terms, listed=bool(allocations), left=still),
    )

def _cached_refusal_proposal(
    app: AppCtx, facility: str, cached: FacilityDetails, *, lead: str = "",
) -> ConnectFacilityResult:
    """A configuration cached by an earlier session whose scheduler_options hold lines hpc-bridge now refuses (a shell
    command, another batch system's directive, the account, the queue, the walltime or the size): offered back as a
    PROPOSAL without them (`binding._accepted_details`), saying what was left out and why, for the user to confirm with
    details= — the store is keyed on ssh_host, so "connect with ssh_host= for a fresh proposal" re-read the same record
    and the agent looped. Nothing is bound; the draft seeds `proposed_drafts`, so details= may leave env_setup out.
    `lead` opens the notice: what a details= this session gave for `facility` failed with, once dropped
    (`_failed_details_lead`) — `_connect_facility` opens no proposal with it, so the proposal says it itself."""
    draft, dropped = binding._accepted_details(cached)
    app.proposed_facility = facility  # a run_shell meanwhile is told to finish this connect
    app.proposed_drafts[facility] = draft
    shown = "; ".join(dropped[:5]) + (f"; and {len(dropped) - 5} more" if len(dropped) > 5 else "")
    return ConnectFacilityResult(
        phase="proposed_facility_details", facility=facility, proposed_details=draft,
        notice=(lead
                + f"the configuration cached for {facility!r} from an earlier session is no longer accepted as it is: "
                f"its scheduler_options carry lines hpc-bridge no longer sends — {shown}. This is that configuration "
                "without them (`proposed_details`): review it WITH THE USER (a directive they need goes back in this "
                f"scheduler's own form), then call connect_facility({facility!r}, details=…); leave env_setup out to "
                "keep the cached one. Nothing was started."))


# a root `echo` prints as the one path it names: path characters, `$NAME`, `${NAME}` and `{user}` only — never a
# `{a..b}` sequence, a `${X/…}` or `${X-…}` operator or an unbalanced `${` (review round 5 of #410: none could run
# anything, but each printed something other than the path)
_ECHO_ROOT = re.compile(r"(?:[A-Za-z0-9_./~-]|\$[A-Za-z_][A-Za-z0-9_]*|\$\{[A-Za-z_][A-Za-z0-9_]*\}|\{user\})+")


def _cached_scratch_root_proposal(
    app: AppCtx, facility: str, cached: FacilityDetails, why: str, *, lead: str = "",
) -> ConnectFacilityResult:
    """A configuration cached by an earlier session whose scratch_root holds a variable the session shell would not
    expand (`binding.ScratchRootError`, review of #410, round 3): offered back as a PROPOSAL, as it is, saying why, for
    the user to spell the path out and confirm with details= — as `_cached_refusal_proposal` does for refused
    scheduler_options (the store is keyed on ssh_host, so asking for a probe would reach this record again). It is
    offered at each connect until a correction comes up and is cached in its place, a reused endpoint's included
    (`_reuse_runs`, round 4). Nothing is bound; the draft seeds `proposed_drafts`, so details= may leave env_setup out.
    Where the root is plain (`$VAR`s and path characters), the notice gives the `echo` that shows the path."""
    app.proposed_facility = facility  # a run_shell meanwhile is told to finish this connect
    app.proposed_drafts[facility] = cached
    root = cached.scratch_root
    echo = (f" (they can run `echo {root}` on the login node, in their own terminal, to see it)"
            if _ECHO_ROOT.fullmatch(root) else "")
    return ConnectFacilityResult(
        phase="proposed_facility_details", facility=facility, proposed_details=cached,
        notice=(lead
                + f"the configuration cached for {facility!r} from an earlier session is no longer accepted as it is: "
                f"{why}. This is that configuration (`proposed_details`): ask the user for the path that variable "
                f"names on the login node{echo}, then call connect_facility({facility!r}, details=…) with scratch_root "
                "spelled out ({user} for the login name); leave env_setup out to keep the cached one. Nothing was "
                "started."))


def _left_job_note(app: AppCtx, old_eid: str | None, left: SshLeft | None) -> str:
    """A re-bind cancels nothing in the scheduler (a stop does): the block of hpc-bridge's own this session's earlier
    work left there (`left`, warmth._ssh_left) — on this endpoint again, or on the one this connect left
    (notices.connect._ssh_left_note). Empty when nothing is known left."""
    if old_eid is None or left is None:
        return ""
    return _ssh_left_note(app, old_eid, left, same=app.state.endpoint_id == old_eid)


_FACTOR_ENDS = ("HPC_BRIDGE_CHARGE_FACTOR prices a node-hour of one facility, and this session has billed on another: "
                "once a block bills here, session_spend no longer prices the session by it.")


def _prior_note(spent: str | None, left: LeftBlock | None, scheduler: str | None, *, same: bool,
                old_gc: bool, factor_ends: bool = False) -> str:
    """What a re-bind did to the facility's previous binding's blocks, with the session spend so far, in words (the
    re-bind keeps it: the next answers' session_spend says the same figure, or more; None: it is not said). Where the
    compute block is a job of hpc-bridge's own the shapes are closed (nothing is cancelled: `_left_job_note` says what
    is left); a block behind Globus Compute (`old_gc`) is NOT — nothing here cancels it (#178): it bills until its
    idle-release, so the note names it (and a stop on the same endpoint names it again). `factor_ends`: the figure is
    priced by a charge factor of another facility, which never prices this one's node-hours (cost._factor) — said."""
    factor = f"{_FACTOR_ENDS} " if factor_ends else ""
    so_far = "" if spent is None else f" (session spend so far {spent})"
    if not old_gc:
        return f"the previous facility's shapes were closed{so_far}. {factor}"
    where = "this endpoint" if same else "the previous facility's endpoint"
    note = f"the previous session on {where} was closed{so_far}"
    if left is None:
        return f"{note}. {factor}"
    return (f"{note}, but {_left_block_clause(left, scheduler)}" + ("; stop_endpoint names it. " if same else ". ")
            + factor)


async def _connect_mep(app: AppCtx, facility: str, fac, *, left: bool = False) -> ConnectFacilityResult:
    """Bind a facility-run multi-user endpoint (MEP). Called in every shape's turn, after the bind. `left`: the caller's
    notice says what an earlier binding left billing or queued, so the terms never say nothing is billed.

    There is nothing to stand up: the facility runs the manager and its identity mapping makes our
    Globus identity a local account — zero SSH. So we only ATTACH the catalogued UUID (free) and
    read the manager's status. We deliberately do NOT warm a block here: on a MEP every shape is a
    billed scheduler block, so warming belongs behind the spend gate (ensure_endpoint_up
    confirm_spend=True), not inside connect. There is no login SHAPE through this channel (the facility's login
    nodes exist, but a MEP does not expose them), hence no allocation listing — the account (if the facility needs
    one) is passed directly. The route's limits are said up front, once (D4: compute only, then `route_limits` of the
    shapes it serves — a stop that never cancels; with the reach tools on, campaigns drain-only and no Jobs or swarms),
    with the pointer to where they are lifted (`personal_route_pointer`)."""
    try:
        async with app.turns.aside(DEFAULT_SHAPE):
            block, state = await ensure_warm(app.facility, app.profile, app.state)
        app.state = state
    except Exception as exc:  # noqa: BLE001 - e.g. the SDK can't reach the status API
        return ConnectFacilityResult(phase="failed", facility=facility, notice=_hpc_bridge_error(exc))
    if block != "warm":
        # The manager reported OFFLINE. It isn't ours: no retry on our side brings it up, so don't
        # say "call again shortly" — name the facility as the owner.
        return ConnectFacilityResult(
            phase="failed", facility=facility, reused=True,
            notice=(
                f"the facility's multi-user endpoint {app.state.endpoint_id} reports offline. It is "
                "run by the facility (not by hpc-bridge), so there is nothing to restart here — "
                "contact the facility / check its status page, then connect_facility again."
            ),
        )
    # reach work another session left open, read now the attach has bound the endpoint: named first, with the tools
    # that see and end it, and never "nothing billed" (hpc_bridge.reach)
    tmpl = reach.open_work_note(app)
    left = left or bool(tmpl)
    uep = uep_of(fac)
    if uep.display_name or uep.endpoint_version:
        tmpl += (f"Facility endpoint: {uep.display_name or 'unnamed'}"
                 + (f" (v{uep.endpoint_version})" if uep.endpoint_version else "") + ". ")
    # Read the terms first: fitting the config to the facility's schema notes what it drops (a key the schema has no
    # place for) and how the worker is pinned — said here, before any spend, with the facility's other notes. Off the
    # loop: the block's size is read from the facility's template, rendered (template_render; kept for later reads).
    async with app.turns.aside(DEFAULT_SHAPE):
        terms = await asyncio.to_thread(_next_block_terms, app)
    notes = list(uep.template_notes)
    if notes:
        tmpl += "; ".join(notes) + ". "
    where = ("Allocation names and balances come from the facility's own allocation tool/portal or your own SSH "
             "session, not from here. " if meta_of(fac).account_required else "")
    return ConnectFacilityResult(
        phase="needs_account",
        facility=facility,
        reused=True,  # attached to the facility's always-on endpoint: zero SSH, nothing bootstrapped
        allocations=[],
        block=terms,
        notice=tmpl + (
            "attached to the facility's multi-user endpoint (zero SSH, nothing to bootstrap). Attaching "
            "does NOT test your identity mapping — the first block start does (no account there ⇒ a "
            "terminal NO ACCOUNT then, nothing billed). This "
            "channel is COMPUTE-ONLY: hpc-bridge reaches the facility only through its compute endpoint — the "
            "facility's login nodes exist but are outside this channel, so there is no free login shape here and "
            "every command runs on a billed scheduler block that stays warm between calls. "
            f"Its other limits: {route_limits(_supported_shapes(app))}. {personal_route_pointer(app)} "
            + where + _connect_terms_note(app, terms, left=left)
        ),
    )

async def _propose_or_ask(
    facility: str, ssh_host: str | None, ask_notice: str
, *, app: AppCtx | None = None, proposal_lead: str = "", reattach: bool = False) -> ConnectFacilityResult:
    """Index miss + no details: if we have an SSH host, probe the login node and PROPOSE a draft
    config; otherwise ask the agent for the host (SSH access is the one irreducible input). The
    discovery target carries the same ControlMaster socket as the later bootstrap, so probing warms
    the master the bootstrap then rides — no extra authentication. `proposal_lead` opens a proposal's notice, beyond
    its cap, so no note is cut for it (`_failed_details_lead`; `_connect_facility` opens every other answer with it).

    `reattach` (the registry answered and knows no such facility, and no record is cached — a new laptop): our own
    endpoint for the host is asked for first, over the web, and when its login worker answers the same probe runs
    THROUGH it (`_probe_through_endpoint`) — zero SSH; a ghost or no endpoint falls back to the SSH probe."""
    host = (ssh_host or config.ssh_host() or "").strip()
    if not host:
        return ConnectFacilityResult(
            phase="needs_facility_details", facility=facility, notice=ask_notice
        )
    fallback = ""
    if reattach and app is not None:
        got = await _probe_through_endpoint(app, facility, host)
        if isinstance(got, tuple):
            draft, notes, name, eid = got
            lead = (f"found your endpoint {name} ({eid}) online for {host} and ran the probe THROUGH it — zero "
                    "SSH, nothing bootstrapped; the config it proposes is what a reconnect brings up on that same "
                    "endpoint. ")
            return _proposal(app, facility, draft, notes, lead=proposal_lead + lead, reused=True)
        fallback = got or ""

    try:
        control_dir, persist = config._control_settings()
        key = (config.ssh_key() or "")
        target = SshTarget(
            host=host,
            user=config.ssh_user(),  # else ~/.ssh/config User
            key_path=os.path.expanduser(key) if key else None,  # else config's IdentityFile
            control_dir=control_dir,
            control_persist=persist,
        )
        draft, notes = await discover_facility_details(target)
    except NeedsPreauth as pre:  # host wants an interactive login (password/MFA) — hand off to the user
        if app is not None:
            # resumed WITH the host: an un-catalogued facility resumed without it resolves to nothing and answers
            # needs_facility_details (review 2026-10-10)
            ask_preauth(app, facility, pre.target, resume=f"connect_facility({facility!r}, ssh_host={host!r})")
        handoff = _needs_preauth_result(facility, pre.target, otp_ok=pre.otp_ok)
        handoff.notice = _then_context(handoff.notice or "", fallback)   # why the endpoint was not used: after it
        return handoff
    except Exception as exc:  # noqa: BLE001 - probe/connect/creds failure -> structured result
        # The same first-contact explanation the bootstrap gives (stranger's walk): a refused SSH is
        # "NO SSH ACCESS to <host> as <user>" with the remedies, not a raw rc=255 dump.
        return ConnectFacilityResult(
            phase="failed",
            facility=facility,
            notice=_then_context(_explain_provision_error(
                exc, host=host, user=config.ssh_user(),
                fallback=f"discovery over SSH to {host!r} failed: {type(exc).__name__}: {exc}",  # bounded by its ends
            ), fallback),
        )
    return _proposal(app, facility, draft, notes, lead=proposal_lead + fallback)


def _then_context(failure: str, context: str) -> str:
    """A failure's notice with `context` after it, never before: what failed leads — NO SSH ACCESS, CANNOT REACH, the
    pre-auth handoff — which the agent reads first and graders match by its head (sweep 2026-11-02: the zero-SSH
    reattach's "no endpoint of yours … is online: probed over SSH." opened them). The context is the reattach's note:
    why our endpoint was not used instead."""
    context = context.strip()
    if not context:
        return failure
    sep = "" if failure.endswith(("\n", " ")) else " "
    return f"{failure}{sep}{context[:1].upper()}{context[1:]}"


def _proposal(app: AppCtx | None, facility: str, draft: FacilityDetails, notes: list[str], *, lead: str = "",
              reused: bool = False) -> ConnectFacilityResult:
    """The probe's draft as a proposal for the user to confirm (`lead` opens its notice beyond the cap). `reused`: the
    probe ran through the user's online endpoint, not over SSH."""
    notice = lead + (
        "probed the login node and proposed this config — review/correct it WITH THE USER "
        "(confirm the flagged fields, above all `interface`), then call connect_facility(details=…). "
        "Leave env_setup OUT of details= unless the user wants to change it: the server keeps the proposed one. "
        "The probe has already run: do NOT re-probe the host over your own ssh. The confirmation must come "
        "from the user in THIS conversation — a remembered or previously cached confirmation is not consent. "
        "Notes: " + " | ".join(_fit_notes(notes, _PROPOSAL_CAP - 600))
    )
    if app is not None:  # nothing is bound by a proposal: a run_shell meanwhile is told to finish this connect
        app.proposed_facility = facility
        app.proposed_drafts[facility] = draft  # a details= without env_setup takes this one
    return ConnectFacilityResult(
        phase="proposed_facility_details",
        facility=facility,
        reused=reused,
        proposed_details=draft,
        notice=notice[:_PROPOSAL_CAP + len(lead)],
    )


# How a new laptop's reattach waits for its online endpoint's login worker (`_probe_through_endpoint`). The whole of
# it — the wait, then the probe through the worker — stays within `_REATTACH_BUDGET_S`, so the SSH probe it may fall
# back to (`discover_facility_details`: its own 120 s ssh bound) still ends inside the ~300 s a tool call may run in the
# clients that drive hpc-bridge (config.STOP_CALL_BUDGET_S's reasoning). A check that is still queued is waited on (the
# runner never resubmits one in flight); a refused one (the web service's transient 409 conflict) is sent again after
# a back-off that grows from `_REATTACH_BACKOFF_S`; any other answer ends the wait — the manager answered (review round
# 1, 2026-10-31: the loop resent a check on every pass, 433 tasks in 0.5 s against a manager that failed fast, without
# yielding the event loop when the failure came back at once).
_REATTACH_WAIT_S = 60.0
_REATTACH_BUDGET_S = 120.0
_REATTACH_CANARY_S = 15.0
_REATTACH_BACKOFF_S = 2.0
_REATTACH_BACKOFF_MAX_S = 10.0
_monotonic = time.monotonic   # indirections, so a test drives the real loop on a fake clock
_sleep = asyncio.sleep


def _endpoint_client():
    from globus_compute_sdk import Client

    from .login import require_stored_login

    require_stored_login()   # no login stored: refused in words — the SDK's own login would read stdin
    return Client()


async def _online_for_host(app: AppCtx, facility: str, host: str) -> tuple[str, str | None, str] | None:
    """(name, id, why) for our endpoint for `host`: the id when the Globus web service lists it ONLINE and owned by this
    identity — no SSH — else None, with `why` it is not used (none online under that name, or the service could not be
    asked: its error). Its name is the one a bring-up for the host registers (HPC_BRIDGE_ENDPOINT_NAME, else
    `hpc-bridge-<host>`, `binding._session_endpoint_name`). An id this session found to be a ghost is not used again
    (`AppCtx.ghost_endpoints`). None: not asked — with no Globus login gate (a hermetic test, a dev server) the SDK's
    Client on a store with no login runs its own command-line login on the MCP transport (the catalog read once did)."""
    from .facility.remote import online_endpoint_named

    if app.login_flow is None:
        return None
    name = (config.endpoint_name() or "") or binding._session_endpoint_name(host)
    from .login import LoginNeededError

    try:
        eid, error = await online_endpoint_named(name, _endpoint_client)
    except LoginNeededError as exc:   # the login left since this connect's gate: the probe over SSH needs none
        eid, error = None, str(exc)
    if error is not None:
        return name, None, (f"the Globus web service could not say whether your endpoint {name} is online ({error}): "
                            "probed over SSH instead. ")
    if eid is None:
        return name, None, f"no endpoint of yours named {name} is online: probed over SSH. "
    if eid in app.ghost_endpoints:
        return name, None, (f"your endpoint {name} ({eid}) is listed online, but this session found its login worker "
                            "does not answer (a stale registration): probed over SSH instead. ")
    return name, eid, ""


def _answered(error: str) -> str:
    """What an online endpoint's manager answered a check with — a failure it returned, not a silence."""
    from .runner import broken_endpoint_env

    cause = broken_endpoint_env(error)
    if cause:
        return (f"its manager answered, but could not start a login worker ({cause}): the environment it runs from is "
                "broken. Probed over SSH instead; once the config is confirmed, hpc-bridge reconnects to that same "
                "endpoint and repairs its environment (the repair needs SSH anyway). ")
    return (f"its manager answered the check with an error ({' '.join(error.split())[:240]}): probed over SSH "
            "instead. ")


async def _probe_through_endpoint(app: AppCtx, facility: str, host: str
                                  ) -> tuple[FacilityDetails, list[str], str, str] | str | None:
    """A new laptop's first connect (no record, not in the registry): when our endpoint for `host` is online
    (`_online_for_host`), wait for its login worker to answer a check and run discovery's own probe THROUGH it — the
    login node's answers without an SSH login, which on a password + one-time-code site (nersc) is the user's terminal
    (the returning-user review, 2026-10-30). The login worker runs on the template the endpoint was configured with: the
    check sends no interface or env_setup of ours (`shapes.plain_login_config()` alone), so the template's own defaults
    — the config that brought it up — apply.

    The wait: a check still queued is waited on, a transient refusal sent again after a growing back-off, any other
    answer ends it (said: the manager is alive — a broken environment is the repair's, after the confirm). No passing
    check within `_REATTACH_WAIT_S` — silence, or the service's "busy" (a 409 is not the manager's answer) — is a ghost
    (#37: "online" is the heartbeat the service last saw): recorded in `AppCtx.ghost_endpoints`, so the confirm that
    follows does not adopt it again without SSH; a later check that passes clears it. Everything is bounded by
    `_REATTACH_BUDGET_S`. Returns (draft, notes, name, id); otherwise None (not asked) or why the SSH probe runs."""
    import shlex

    from .discovery import _probe_script, parse_probe
    from .runner import STREAM_UNKNOWN, GlobusRunner, _transient_dispatch_failure
    from .shapes import plain_login_config

    found = await _online_for_host(app, facility, host)
    if found is None:
        return None
    name, eid, why = found
    if eid is None:
        return why
    t0 = _monotonic()
    deadline = t0 + _REATTACH_WAIT_S
    runner = cast(GlobusRunner, app.runner_factory(eid, user_endpoint_config=plain_login_config()))
    try:
        backoff, busy, silent = _REATTACH_BACKOFF_S, "", False
        while True:
            left = deadline - _monotonic()
            check = await runner.canary(timeout=max(1.0, min(_REATTACH_CANARY_S, left)))
            if check.ok:
                break
            error = str(check.error or "")
            if error == STREAM_UNKNOWN:
                error = "timeout"   # whether it was answered is not known: waited on like a check still queued
            if error != "timeout" and not _transient_dispatch_failure(error):
                return f"your endpoint {name} ({eid}) is listed online and {_answered(error)}"
            busy = busy or (error if error != "timeout" else "")
            silent = silent or error == "timeout"
            if _monotonic() >= deadline:
                # No check passed: not adopted again without SSH, whatever "busy" answers came — a 409 is the web
                # service's, not proof the manager lives (review round 2). A later check that passes clears it.
                app.ghost_endpoints.add(eid)
                said = f" ({' '.join(busy.split())[:160]})" if busy else ""
                if busy and not silent:
                    return (f"your endpoint {name} ({eid}) is listed online, but the service kept answering that it is "
                            f"busy for {_REATTACH_WAIT_S:.0f} s{said} and no check passed: probed over SSH instead. ")
                also = f"; the service also answered that it is busy{said}" if busy else ""
                return (f"your endpoint {name} ({eid}) is listed online, but its login worker did not answer within "
                        f"{_REATTACH_WAIT_S:.0f} s (a stale registration, or a manager that is gone{also}): probed "
                        "over SSH instead. ")
            # a still-queued check is waited on by the next canary itself; a refused one is sent again only after a
            # back-off — and either way the loop yields (a fake or a fast failure must not starve the heartbeat)
            pause = 0.5 if error == "timeout" else backoff
            if error != "timeout":
                backoff = min(backoff * 2, _REATTACH_BACKOFF_MAX_S)
            await _sleep(min(pause, max(0.0, deadline - _monotonic())))
        left = _REATTACH_BUDGET_S - (_monotonic() - t0)
        try:
            async with asyncio.timeout(max(1.0, left)):
                res = await runner.run(f"bash -lc {shlex.quote(_probe_script())}")
        except TimeoutError:
            return (f"your endpoint {name} ({eid}) answered, but the probe through it did not finish within "
                    f"{max(1.0, left):.0f} s: probed over SSH instead. ")
        out = str(getattr(res, "stdout", "") or "")
        if "HPCB_PROBE_BEGIN" not in out:
            return (f"your endpoint {name} ({eid}) answered, but the probe did not run through it "
                    f"(exit {getattr(res, 'returncode', '?')}): probed over SSH instead. ")
        draft, notes = parse_probe(out, ssh_host=host, through_endpoint=True)
        return draft, notes, name, eid
    except Exception as exc:  # noqa: BLE001 - the SSH probe is the fallback; why is said
        return (f"your endpoint {name} ({eid}) is listed online, but probing through it failed "
                f"({type(exc).__name__}: {str(exc)[:160]}): probed over SSH instead. ")
    finally:
        close = getattr(runner, "close", None)
        if callable(close):
            close()


_PROPOSAL_CAP = 1800  # the proposal's notice; its fixed head is under 600 chars
# A refused details=: its reason with its remedy (the scheduler_options refusals run to ~550 chars; 300 cut the remedy)
_DETAILS_ERROR_CAP = 800


def _fit_notes(notes: list[str], budget: int) -> list[str]:
    """Every note keeps its start: when they run over `budget`, the longest are clipped first (never below 120 chars),
    instead of the notice losing its last notes to a blind cut. Bounded: each note is clipped at most once."""
    out = list(notes)
    for i in sorted(range(len(out)), key=lambda j: -len(out[j])):
        over = sum(len(n) for n in out) + 3 * max(len(out) - 1, 0) - budget
        if over <= 0:
            break
        if len(out[i]) > 120:
            out[i] = out[i][: max(120, len(out[i]) - over - 1)] + "…"
    return out
