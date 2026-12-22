"""Binding a machine: build the Facility for a catalog entry, the runtime catalog (the public registry),
the session/BYO helpers and the local stores (split step 5, 2026-09-03).

Everything here answers "how do we reach this facility": the SSH facility (login name from ~/.ssh/config,
key, ControlMaster, login-node pin) or the facility-run multi-user endpoint; the registry client
(anonymous unless a Search-scoped login exists); the session endpoint name; the facilities.json store.
The orchestration that USES a bound facility (connect, provision, run, stop) stays in `server`.

Tests patch names on THIS module (`binding.make_catalog`, `binding._facility_from_entry`,
`binding._make_search_client`, `binding._ssh_config_user`) and `config._control_settings`; callers
everywhere go through the owning module's attribute so a patch reaches them.
"""
from __future__ import annotations

import datetime
import os
import re
from dataclasses import replace

from . import config
from .catalog.entry import (
    TERMS_WORDS,
    Allocation,
    CatalogEntry,
    Compute,
    Defaults,
    SchedulerOptionsError,
    directive_lines,
    read_as_directive,
    scheduler_options_problem,
    scheduler_terms_directive,
    scheduler_terms_kind,
    scratch_root_problem,
    select_advice,
    select_options_problem,
)
from .config import _env_endpoint_id, _require_env
from .endpoint import EndpointCLI
from .facility.base import Facility, meta_of
from .facility.local import LocalFacility
from .models import DefaultSource, FacilityDetails, TermsOrigin, validate_host
from .sched_adapter import adapter_for
from .state import FacilityStore

# The facility_key of an entry built from a user's own details (`_entry_from_details`): a bring-your-own facility.
SESSION_KEY = "session"
# What HPC_BRIDGE_MACHINE resolved to at the startup pin (its value -> the entry's subject): the pin resolves aliases
# too, and the presets must follow the machine it named, however it was named (`_names_machine`).
_PINNED: dict[str, str] = {}
# Where the startup pin's default terms came from (its value -> TermsOrigin), for lifespan to bind with the facility.
_PINNED_ORIGIN: dict[str, TermsOrigin] = {}
# The catalog entry the startup pin's facility was built from (its value -> CatalogEntry): a billed block's record
# carries it (hpc_bridge.earlier), so a later server with nothing bound can reach that endpoint again. The route's own
# entry (`CatalogEntry.route`), never one with two routes.
_PINNED_ENTRY: dict[str, CatalogEntry] = {}
# The facility id whose personal route the startup pin's facility endpoint points at (its value -> the id; `offer_of`).
_PINNED_OFFER: dict[str, str] = {}
# The route a startup pin took of a facility with two routes (its value -> (the registry id, the route)): the session's
# choice for that facility (`pinned_choice`, seeded into AppCtx.route_chosen by lifespan), and the one route the env
# presets belong to (`_names_machine`).
_PINNED_ROUTE: dict[str, tuple[str, str]] = {}


def pinned_id() -> str | None:
    """The catalog id the startup pin resolved to, whichever way HPC_BRIDGE_MACHINE named it (its id, its subject or an
    alias) — its route's id (`anvil-personal` for a personal route); None unpinned, or a pin that failed. The facility
    key of a pinned binding (context.facility_key)."""
    entry = _PINNED_ENTRY.get(config.machine() or "")
    return entry.id if entry is not None else None


def pinned_offer() -> str | None:
    """The facility id whose personal route a startup pin of its facility route points at (AppCtx.personal_route); None
    unpinned, pinned to a personal route, or a facility that offers none."""
    return _PINNED_OFFER.get(config.machine() or "")


def pinned_choice() -> dict[str, str]:
    """The route the startup pin took of a facility with two routes, as the session's choice for it ({registry id:
    route}, for AppCtx.route_chosen): HPC_BRIDGE_ROUTE's, or the facility route it defaults to. A connect of that
    facility naming no route then takes it rather than asking. Empty unpinned, or for a facility with one route."""
    got = _PINNED_ROUTE.get(config.machine() or "")
    return {got[0]: got[1]} if got is not None else {}


def offer_of(entry: CatalogEntry, route: str) -> str | None:
    """The facility id a binding of `route` into `entry` (the registry's entry, both routes) points at for its personal
    route — its facility route of a facility that offers one; else None (notices.phrases.personal_route_pointer)."""
    return entry.id if route == "facility" and "personal" in entry.routes() else None


def _names_machine(entry) -> bool:
    """Whether HPC_BRIDGE_MACHINE names `entry` — by id or subject, or by the alias the startup pin resolved to it: the
    one facility the env presets apply to. A facility with two routes pinned to one: that route alone, never the other
    — though its facility route's id is the machine's own (review round 1 of facility routes). No pin recorded (it
    failed at boot, the registry down) and HPC_BRIDGE_ROUTE set: that route of the machine alone, by the facility its
    entry belongs to (`CatalogEntry.facility_names`; review round 2). Otherwise a personal route's own id
    (`<id>-personal`) is never the machine's, so the presets reach the facility route alone — the default route."""
    machine = config.machine()
    if machine is not None and machine in _PINNED_ROUTE:
        return _PINNED.get(machine) == entry.subject
    route = config.route()
    if machine is not None and route is not None and machine not in _PINNED:
        return entry.route_name() == route and config.names_machine(*entry.facility_names())
    if config.names_machine(entry.id, entry.subject):
        return True
    return machine is not None and _PINNED.get(machine) == entry.subject


def presets_route(entry) -> str | None:
    """The route of `entry`'s facility that the env presets belong to, when HPC_BRIDGE_MACHINE names that facility but
    not this route of it — so a connect of the other route is told whose they are (notices.spend
    `_unapplied_presets_note`): the pinned route, else HPC_BRIDGE_ROUTE's, else the facility route. None otherwise."""
    machine = config.machine()
    if machine is None or _names_machine(entry):
        return None
    fid, subject = entry.facility_names()
    pinned = _PINNED_ROUTE.get(machine)
    if pinned is not None:
        return pinned[1] if pinned[0] == fid else None
    return (config.route() or "facility") if config.names_machine(fid, subject) else None


def _ssh_config_user(host: str) -> str:
    """The login name OpenSSH would use for `host`, honoring ~/.ssh/config — via a local, no-connect
    `ssh -G`. Sources the user from the config the user already maintains, not a boot-env var the
    already-running server can't see. Falls back to the local username if `ssh -G` is unavailable."""
    import getpass

    from .facility.remote import _ssh_config

    return _ssh_config(host).get("user") or getpass.getuser()

def _slurm_facility(profile, *, alias: str, user: str, auth_method: str = "ssh-key") -> Facility:
    """Wire a Slurm `MachineProfile` into a `SlurmFacility` over SSH — shared by the catalog
    and the hardcoded-Anvil paths."""
    from .facility.remote import (
        RemoteEndpointCLI,
        SlurmFacility,
        SshTarget,
        _alias_answers,
        _routable_pin,
        _ssh_config,
        _ssh_route,
        ssh_config_seen,
    )
    from .state import LoginNodeStore

    control_dir, persist = config._control_settings()  # multiplex all SSH over one ControlMaster (MFA-once)
    key = (config.ssh_key() or "")  # else defer to ~/.ssh/config IdentityFile
    target = SshTarget(
        host=alias,
        user=user,
        key_path=os.path.expanduser(key) if key else None,
        control_dir=control_dir,
        control_persist=persist,
    )
    cli = RemoteEndpointCLI(target, profile.env_setup)
    store = LoginNodeStore()
    rec = store.get(alias=alias, name=profile.endpoint_name)
    if rec is not None:
        # the login node its manager runs on, by hostname: every step that changes its state checks it is there first
        cli.login_node = rec.login_node
    if rec is not None and rec.login_host:
        # A recorded pin is checked again, from HERE, on the alias's own path (`_routable_pin`): it may predate the
        # check (a NAT address pinned before 2026-11-03), or the node may have gone. A usable one pins the node the
        # manager runs on, as a HostName override on the alias, instead of the round-robin alias.
        route = _ssh_route(alias)
        pin = _routable_pin(rec.login_host, route=route)
        if pin is None and _alias_answers(route) is False:
            # The alias's own host does not answer either: the CLIENT's outage (VPN off, no network), which no probe
            # can see past. The recorded pin stays in use, as before the check (review 2): a reuse over the web needs
            # no SSH, and a teardown once the network is back must still reach the node the manager runs on. Only the
            # rules that need no network apply (no internal name, no address through a proxy).
            pin = _routable_pin(rec.login_host, route=route, resolves=lambda h: True, answers=lambda h, p: True)
        if pin is not None:
            cli.rebind(pin, route)
        else:
            # Unusable from here while the alias's own host answers (or sits behind a proxy no probe reaches past): the
            # pin is forgotten — the record kept, as it also says who placed the remote token store. Best-effort, as at
            # the other drop sites: the CLI is not pinned to it either way.
            try:
                store.drop_pin(alias=alias, name=profile.endpoint_name)
            except OSError:
                pass
    # The HostName the client's ssh config resolves the alias to, kept on the target (after any pin, which replaces
    # it) so no one runs ssh again to know it: the `ssh -G` this bind already ran (_ssh_config_user, _ssh_route), or —
    # a user from the environment and no pin — one run now, at bind time.
    seen = ssh_config_seen(alias)
    if seen is None:   # none ran: an empty answer is an answer, and is not asked again
        seen = _ssh_config(alias)
    if seen.get("hostname"):
        cli.target = replace(cli.target, ssh_hostname=seen["hostname"])
    return SlurmFacility(profile, cli, store=store, alias=alias, auth_method=auth_method)

def _unsupported_entry_reason(entry) -> str | None:
    """Why this catalog entry can't drive a stand-up, or None.

    A `compute_mep_uuid` entry is a facility-run multi-user endpoint: consumed with zero SSH, and
    with NO login shape — so an allocation LISTING (which runs over the free login node) has no
    channel on it. Such an entry must omit `allocation`; the account (if any) is supplied directly."""
    if entry.compute_mep_uuid:
        if entry.allocation is not None:
            return (
                "a multi-user-endpoint entry cannot list allocations (no login-node channel on a "
                "MEP) — drop `allocation` and let ensure_endpoint_up(account=…) take the account"
            )
        return None
    if entry.compute.scheduler not in ("slurm", "pbs"):
        return f"scheduler {entry.compute.scheduler!r} not supported yet (slurm/pbs only)"
    return None

def _partition_preset(entry) -> str | None:
    """HPC_BRIDGE_PARTITION, when it is this entry's default partition: an SSH facility from the registry that
    HPC_BRIDGE_MACHINE names. Never a facility endpoint (its defaults are the entry's) nor one you bring yourself
    (its details= give the partition)."""
    if entry.compute_mep_uuid or entry.facility_key == SESSION_KEY or not _names_machine(entry):
        return None
    return config.partition()

def _terms_origin(entry, *, discovered: bool = False) -> TermsOrigin:
    """Where the default terms of the facility built from `entry` come from (BlockTerms' sources): its partition from
    the registry, the HPC_BRIDGE_PARTITION preset, or — a facility you bring yourself — its details (`discovered`: the
    probe's proposal, kept); whether the registry says an account is needed (None for your own: nothing curated says);
    and the entry's account hint."""
    byo = entry.facility_key == SESSION_KEY
    partition: DefaultSource = (("discovered" if discovered else "byo_details") if byo
                                else "env" if _partition_preset(entry) else "registry")
    return TermsOrigin(partition=partition, account_needed=None if byo else bool(entry.account_required),
                       account_hint=getattr(entry, "account_hint", None))

def _facility_from_entry(entry, *, account: str, pinned_host: str | None = None) -> Facility:
    """Build the facility for a catalog entry + per-user runtime values — shared by the startup
    path (make_facility) and the runtime path (connect_facility). `account` may be empty for the
    agentic flow; ensure_endpoint_up(account=…) overrides it per scheduler block.

    HPC_BRIDGE_PARTITION is the default partition of ONE facility: the one HPC_BRIDGE_MACHINE names (`_names_machine`:
    the startup pin's, however it was named, or the same entry reached by connect_facility). Any other facility keeps
    its own default, and so does a bring-your-own one, whose details= give the partition explicitly. A facility MEP
    never takes it: its defaults are the entry's.

    `entry` is ONE route's entry (`CatalogEntry.route`; every caller passes one: connect's chosen route, the startup
    pin's, the ledger's record of a block). A `compute_mep_uuid` entry builds a **MEPFacility** (zero SSH: no login
    name, no key, no host — the facility's identity mapping is the access); its facility route keeps that top level.
    Otherwise — an entry reached over SSH, or a personal route — a SlurmFacility over SSH.

    `pinned_host` overrides the entry's `ssh_host` and is passed ONLY on the env-pinned startup path
    (HPC_BRIDGE_MACHINE + HPC_BRIDGE_SSH_HOST). The agentic connect path leaves it None so the BOUND
    facility's own `ssh_host` is authoritative — a process-wide env must never silently redirect an
    agent-chosen facility to a different host (the "globus1 is Aurora" trap, [#35])."""
    if entry.compute_mep_uuid:
        from .facility.mep import MEPFacility

        return MEPFacility.from_entry(entry, account=account or None)

    from .facility.remote import profile_from_catalog_entry

    alias = validate_host(pinned_host) if pinned_host else entry.ssh_host  # an env pin reaches ssh argv too
    # Login name: optional env override, else read live from ~/.ssh/config (`ssh -G`) — never a
    # *required* boot-env var. The key is deferred to the config's IdentityFile in _slurm_facility.
    user = (config.ssh_user() or "") or _ssh_config_user(alias)
    profile = profile_from_catalog_entry(
        entry,
        user=user,
        account=account,
        partition=_partition_preset(entry),
        venv=config.remote_venv(),
    )
    return _slurm_facility(profile, alias=alias, user=user, auth_method=getattr(entry, "auth_method", "ssh-key"))

async def _catalog_facility(machine: str) -> Facility:
    """Build a facility from a catalog entry (HPC_BRIDGE_MACHINE), sourcing the machine config
    from `make_catalog()` (the live Globus Search index — HPC_BRIDGE_SEARCH_INDEX; no bundled
    fallback). v1 slice: SSH-bootstrap Slurm/PBS machines only.

    A facility with two routes is pinned to one: HPC_BRIDGE_ROUTE names it ("facility" | "personal"); unset, the
    facility route (its multi-user endpoint, as a pin of it always was). A route the entry does not offer fails the
    pin, naming the routes it has."""
    full = await make_catalog().get(machine)
    if full is None:
        raise RuntimeError(f"HPC_BRIDGE_MACHINE={machine!r} not found in the catalog")
    route = config.route() or full.routes()[0]   # unset: the facility route where there is one, else the one route
    try:
        entry = full.route(route)
    except ValueError as exc:
        raise RuntimeError(f"HPC_BRIDGE_MACHINE={machine!r} with HPC_BRIDGE_ROUTE={route!r}: {exc}") from None
    offer = offer_of(full, route)
    choice = (full.id, route) if len(full.routes()) > 1 else None   # the session's choice for it (pinned_choice)
    reason = _unsupported_entry_reason(entry)
    if reason:
        raise RuntimeError(f"{machine}: {reason}")
    if entry.compute_mep_uuid:
        # A MEP entry IS the endpoint: a stray HPC_BRIDGE_ENDPOINT_ID (the BYO-UUID hatch this entry
        # supersedes) would otherwise seed app.state and silently win over the entry's UUID while
        # the entry's UEC defaults were applied to it. Refuse the ambiguity rather than guess.
        env_eid = _env_endpoint_id()
        if env_eid and env_eid != entry.compute_mep_uuid:
            raise RuntimeError(
                f"{machine}: HPC_BRIDGE_ENDPOINT_ID={env_eid} conflicts with the entry's "
                f"compute_mep_uuid={entry.compute_mep_uuid}; unset it (the entry is the endpoint)"
            )
        account = (config.account() or "")
        if entry.account_required and not account:
            account = _require_env("HPC_BRIDGE_ACCOUNT")  # raises with the standard message
        return _pinned_facility(machine, entry, account=account, offer=offer, choice=choice)
    # Startup pin only: HPC_BRIDGE_SSH_HOST may override the catalog's canonical ssh_host (your own
    # alias / a login node, or the FQDN the container needs). The agentic connect path does NOT (#35).
    return _pinned_facility(machine, entry, account=_require_env("HPC_BRIDGE_ACCOUNT"), pinned_host=config.ssh_host(),
                            offer=offer, choice=choice)


def _pinned_facility(machine: str, entry, *, offer: str | None = None, choice: tuple[str, str] | None = None,
                     **kw) -> Facility:
    """The startup pin's facility, built from its route's entry. The alias it resolved is recorded while the facility
    is built (its partition preset follows the machine named) and kept only if the build succeeds: a pin that fails — a
    bad HPC_BRIDGE_SSH_HOST, say — names no machine for the presets. `offer`: the facility id whose personal route the
    pinned facility endpoint points at (`offer_of`). `choice`: (registry id, route) for a facility with two routes —
    the session's choice, and the one route the presets belong to (`pinned_choice`, `_names_machine`)."""
    _PINNED[machine] = entry.subject
    try:
        fac = _facility_from_entry(entry, **kw)
    except Exception:
        _PINNED.pop(machine, None)
        raise
    _PINNED_ORIGIN[machine] = _terms_origin(entry)
    _PINNED_ENTRY[machine] = entry
    if offer is not None:
        _PINNED_OFFER[machine] = offer
    else:
        _PINNED_OFFER.pop(machine, None)
    if choice is not None:
        _PINNED_ROUTE[machine] = choice
    else:
        _PINNED_ROUTE.pop(machine, None)
    return fac

def _default_local_facility(*, unbound: bool = False) -> LocalFacility:
    """The facility the server holds when no machine is pinned (or the pin failed at boot) — make_facility's and
    lifespan's one builder. It is `implicit` (nothing chose it: the tools that would stand up or use an endpoint
    refuse on it with "No facility connected") unless HPC_BRIDGE_ENDPOINT_ID opts into local dev: an endpoint the
    user runs themself, which hpc-bridge dispatches to (it never stands one up on this boot path). `unbound=True` —
    lifespan's fallback after a FAILED pin — is implicit even with HPC_BRIDGE_ENDPOINT_ID set: that UUID may be the
    very one the pin refused (a MEP entry's conflict), and a failed pin starts unbound. Before, the unpinned server
    stood up a local `hpc-bridge-dev` endpoint on the MCP host for a run_shell made before any connect_facility
    (Hermes on the fake cluster, live 2026-10-10)."""
    return LocalFacility(EndpointCLI(user_dir=config.user_dir()), implicit=unbound or not _env_endpoint_id())

async def make_facility() -> Facility:
    """Select the facility: a catalog-described machine (HPC_BRIDGE_MACHINE — sourced from the
    Globus Search index), or — none pinned — the no-facility default (_default_local_facility: unbound,
    or local dev when opted into). Machines are catalog *data*, never hardcoded; the agent binds one
    at runtime via connect_facility. (lifespan boots resiliently if this raises.)"""
    machine = (config.machine() or "")
    if not machine and (config.env("HPC_BRIDGE_FACILITY") or ""):
        raise RuntimeError(
            "HPC_BRIDGE_FACILITY was removed — machines are catalog data now. Use "
            "HPC_BRIDGE_MACHINE=<id> (e.g. anvil), or let the agent pick via connect_facility."
        )
    if machine:
        return await _catalog_facility(machine)
    return _default_local_facility()

def _resolve_scratch_root(facility) -> str:
    """The session-shell root for `facility`: explicit env wins, else the facility's shared-FS
    scratch (e.g. Anvil $SCRATCH), else a home-relative default.

    `~` is expanded CLIENT-side only for a LocalFacility, whose worker IS this machine. A remote
    facility's root is kept verbatim: expanding `~/.hpc-bridge` here would bake the CLIENT's home
    (e.g. a Mac laptop's home path) into a command that runs as a different user on a different host —
    the exact bug a bound facility's scratch is meant to avoid. A `~/`/`$HOME/` root is instead
    expanded on the WORKER by `Session.quoted_state_dir()`, which is also what lets a multi-user
    endpoint (whose local username we can't know client-side) use a `$HOME`-relative scratch."""
    root = config.scratch() or meta_of(facility).scratch_root or "~/.hpc-bridge"
    return os.path.expanduser(root) if isinstance(facility, LocalFacility) else root

def _make_search_client(_app_factory=None):
    """Build the Globus SearchClient for the facility registry.

    The registry's entries are `visible_to: public`, and Globus Search requires authentication
    ONLY for non-public entries (docs, verified 2026-09-03) — so the default is an **anonymous**
    client: a fresh install can `list_facilities` with zero setup and no consent. If the user's
    Compute identity already holds the Search scope (a curator who ran `hpc-bridge-catalog`, or a
    later registry with `visible_to`-restricted entries), we use it — the authenticated client also
    sees restricted entries. We never trigger a login here (a server runs non-interactively); a
    restricted registry that needs one is the job of the `needs_login` flow, lazily. Isolated so
    tests can substitute it.
    """
    from globus_sdk import SearchClient

    try:
        from globus_compute_sdk import Client

        # do_version_check=False: the check is an AUTHENTICATED call — on a fresh install it would
        # trigger the SDK's command-line login on the MCP transport (see the gate in _connect_facility).
        app = (_app_factory or (lambda: Client(do_version_check=False).app))()
        client = SearchClient(app=app)  # registers the search scope requirement on this app instance
        if not app.login_required():  # non-prompting: the scope is already granted -> authenticated
            return client
    except Exception:  # noqa: BLE001 - no Compute login at all, unreadable storage, SDK trouble -> anonymous
        pass
    return SearchClient()  # anonymous: public entries only (the registry's default)

def registry_outage(exc: BaseException) -> str:
    """Why the facility registry (a Globus Search index) could not be read, in the service's own words when it gave
    any: Search's maintenance window answered `503 Unavailable.ServiceMaintenance: We're sorry, but Globus Search is
    currently down for maintenance…` (2026-10-24), which a bare `SearchAPIError` hid — the agent had to curl the
    index itself to learn it was an outage and not the facility."""
    status, code, msg = getattr(exc, "http_status", None), getattr(exc, "code", None), getattr(exc, "message", None)
    if status is not None:
        said = " ".join(str(x) for x in (status, code) if x not in (None, "", "Error"))
        return f"{said}: {str(msg).strip()[:240]}" if msg else said
    return f"{type(exc).__name__}: {str(exc).strip()[:240]}" if str(exc).strip() else type(exc).__name__


def make_catalog():
    """The runtime catalog is the PUBLIC REGISTRY — a Globus Search index, read anonymously. The
    plugin ships its id (`PUBLIC_REGISTRY_INDEX`), so `list_facilities()` works out of the box with no
    login and no configuration; HPC_BRIDGE_SEARCH_INDEX overrides it (a private/staging registry).
    There is **no bundled fallback**: a machine the registry can't resolve is a hard failure (the
    soft agent-discovery fallback is a later slice). The bundled seed is the curator's ingest source
    (see `hpc-bridge-catalog`), never a runtime catalog. The one exception is the explicit dev/test
    seam HPC_BRIDGE_CATALOG_FILE (a seed-format YAML the caller supplies): the agentic fake cluster's
    facility MEPs are minted per cluster and cannot be registry entries; a curator can rehearse one.
    """
    from .catalog.search import SearchCatalog

    local = config.catalog_file()
    if local:  # dev/test seam (config.catalog_file): a seed-format YAML stands in for the registry
        from .catalog.bundled import BundledCatalog

        return BundledCatalog(local)
    index = config.search_index()
    client = _make_search_client()  # anonymous unless a Search-scoped login is already held
    cache_dir = (
        config.plugin_data_dir()
        / "catalog-cache"
    )
    return SearchCatalog(index_id=index, client=client, cache_dir=cache_dir)

def local_catalog_entry(facility: str) -> CatalogEntry | None:
    """The registry's entry for `facility` from local data only — the dev seam's file (HPC_BRIDGE_CATALOG_FILE) or the
    offline copy of the public registry (the catalog cache `make_catalog` keeps) — never the network, never a write;
    None on a miss or an unreadable copy (connect.would_rebind)."""
    local = config.catalog_file()
    try:
        if local:
            from .catalog.bundled import BundledCatalog

            return BundledCatalog(local).lookup(facility)
        from .catalog.search import from_cache

        return from_cache(config.plugin_data_dir() / "catalog-cache", facility)
    except Exception:  # noqa: BLE001 - an unreadable copy is a miss
        return None


def _session_endpoint_name(ssh_host: str) -> str:
    """A stable endpoint name for a session (BYO) facility, keyed on the **SSH host** — the canonical
    per-cluster identity — so it never SHARES a registration with another facility AND doesn't sprawl
    when the agent picks different facility ids for the same host (`midway` vs `midway3` both →
    `hpc-bridge-midway3`). Endpoints are keyed by (identity, name); a bare 'hpc-bridge' would collide
    with the curated Anvil endpoint and any stale 'online' registration, which find_online_endpoint
    would then wrongly reuse — leaving a canary that can never warm."""
    slug = re.sub(r"[^a-z0-9]+", "-", (ssh_host or "session").lower()).strip("-") or "session"
    return f"hpc-bridge-{slug}"

def _facility_store():
    """The persistent local-discovery cache of confirmed BYO facility configs (keyed by ssh_host).
    A thin indirection so tests can point it at a tmp path."""

    return FacilityStore()

class TermsDirectiveError(SchedulerOptionsError):
    """details= whose scheduler_options set the account or the partition/queue (refused: `_entry_from_details`)."""


def _select_words(line: str, scheduler: str | None) -> str:
    """Where a refused `-l select=…` line's resources go. On PBS: `select_options` (and its ncpus to `cpus_per_node`),
    worked out from the line where it holds one chunk of the block's node count, with the line's other resources kept
    as a line of their own (`select_advice`). On any other scheduler (sbatch translates a #PBS line): an #SBATCH
    directive — select_options is PBS only."""
    adv = select_advice(line)
    # the GPUs the line names, whatever select_advice makes of it (two chunks, a walltime too)
    if not adapter_for(scheduler).has_select:
        gpus = re.search(r"(?<![\w])ngpus=(\d+)", line, re.I)
        return ("take it out — on Slurm a chunk's GPUs are ensure_endpoint_up(gpus="
                f"{gpus.group(1) if gpus else '<n>'}) and its cores and memory cores=/memory_gb= (select_options is "
                "PBS only)")
    how = ("hpc-bridge writes select=<the block's node count>:ncpus=<cpus_per_node>:<select_options>, so the node "
           "count and the spend terms stay its own")
    if adv is None:
        return f"write the resources after the chunk as select_options='ngpus=4' (for instance; {how})"
    said = " and ".join(([f"select_options={adv.options!r}"] if adv.options else [])
                        + ([f"cpus_per_node={adv.cpus}"] if adv.cpus else []))
    out = f"write it as {said}" if said else "take the select out"
    if adv.cpus is None:
        out += (", with cpus_per_node=<the cores per node> if it is not set (without it parsl's chunk asks for "
                "ncpus=1)")
    if adv.rest:
        out += f", and keep the line's other resources as {adv.rest[:120]!r} in scheduler_options"
    if re.search(r"(?<![\w])place=", line, re.I):   # taken out with the select (select_advice): hpc-bridge's to write
        out += ", leaving its place= out (hpc-bridge writes the placement: whole_node=True for whole nodes)"
    return f"{out} ({how})"


def _terms_refusal(line: str, was: str | None, scheduler: str | None = None) -> str:
    """Why a written scheduler_options line that sets one of the block's terms (or hpc-bridge's own hold on its pilot)
    is refused, and where it goes instead (`scheduler`: the facility's, for where a select's resources go). Each echoed
    line is cut to 120 characters."""
    kind = scheduler_terms_kind(line) or "account"
    head = (f"scheduler_options sets {TERMS_WORDS[kind]} ({line[:120]!r}"
            + (f", as hpc-bridge writes {was[:120]!r}" if was else ""))
    if kind in ("account", "queue"):
        return (head + "; #SBATCH -A/--account/-p/--partition, #PBS -A/-q): take it out — give the partition as "
                "details' `partition` and the account to ensure_endpoint_up(account=…), so the spend question names "
                "what the block charges")
    if kind == "select" and not adapter_for(scheduler).has_select:
        return (head + "): sbatch reads a #PBS line as its own, and a select there would size the block behind "
                f"hpc-bridge's node count — {_select_words(line, scheduler)}")
    if kind == "select":
        return (head + "): parsl writes the block's own select=<nodes>:ncpus=… before scheduler_options, and a second "
                f"select would replace it — {_select_words(line, scheduler)}")
    if kind == "output":
        return (head + "; #SBATCH -o/--output): take it out — parsl writes the pilot's output in its user endpoint's "
                "directory, the path squeue's StdOut shows and hpc-bridge finds and cancels the pilot by: with "
                "another, stop_endpoint could not cancel the pilot, and the probe would read it as missing")
    if kind == "error":
        return (head + "; #SBATCH -e/--error): take it out — parsl writes the pilot's error file beside its script in "
                "its user endpoint's directory, where hpc-bridge reads why a pilot that died exited (its own "
                "`hpc-bridge: …` line): with another, such a pilot is reported without that reason. (hpc-bridge has "
                "no setting that moves that directory.)")
    if kind == "array":
        return (head + "; #SBATCH -a/--array, #PBS -J): take it out — an array starts several blocks behind one spend "
                "question")
    if kind == "size":
        return (head + "; #SBATCH --exclusive/-c/--cpus-per-task/-n/--ntasks/--mem/--gres=gpu/--gpus/-G/"
                "--oversubscribe, #PBS -l place/ncpus/mem/ngpus): take it out — ask for the size with "
                "ensure_endpoint_up(cores=…, memory_gb=…, gpus=…, whole_node=…), so the spend question names what the "
                "block holds and bills (a directive here would size the block behind the terms)")
    return (head + "; #SBATCH -t/--time/-N/--nodes, #PBS -l walltime=/nodes=): take it out — the block's walltime is "
            "details' `walltime` and its size is hpc-bridge's (one node per block), so the spend question names what "
            "the block asks for (parsl writes both before scheduler_options, and a later directive would override "
            "them)")


def _directive_details(details: FacilityDetails) -> tuple[FacilityDetails, list[tuple[str, str]]]:
    """details= with its scheduler_options as the submit script will carry them (`directive_lines`: a bare option
    such as "-l filesystems=home:eagle" written as "#PBS -l filesystems=home:eagle", an indented directive unindented,
    blank lines dropped), and each rewrite made as (given, written) for the connect to report. Idempotent: written
    details give no rewrite. A line that is not this scheduler's directive or a plain comment is refused
    (`SchedulerOptionsError`), as is one that sets one of the block's terms — the account, the partition/queue, the
    walltime, the node count (a select of its own: its resources go in `select_options`), the pilot's files, an array
    — read AFTER the prefix, so "-A x" is the directive it becomes (`TermsDirectiveError`). `select_options` (PBS) must
    be chunk resources only (`select_options_problem`)."""
    if details.select_options is not None:
        if not adapter_for(details.scheduler).has_select:
            raise SchedulerOptionsError("select_options is PBS only: on Slurm a block's GPUs, cores and memory are "
                                        "ensure_endpoint_up(gpus=…, cores=…, memory_gb=…)")
        if why := select_options_problem(details.select_options):
            raise SchedulerOptionsError(f"{why}; hpc-bridge writes select=<the block's node count>:ncpus="
                                        "<cpus_per_node>:<select_options>")
    written, rewrites, other = directive_lines(details.scheduler_options, details.scheduler)
    read = [ln for ln in other if read_as_directive(ln, details.scheduler)]
    if line := scheduler_terms_directive("\n".join(read)):
        # a refused line the scheduler still reads as a directive, setting a term (sbatch translates `#PBS -A`, reads
        # `#SLURM`; `#PBS-Ax` on PBS): that is the reason to give. qsub reads `#PBS` alone, so on PBS an `#SBATCH`
        # line is only not a directive of this scheduler (the reason below).
        raise TermsDirectiveError(_terms_refusal(line, None, details.scheduler))
    if other:
        raise SchedulerOptionsError(scheduler_options_problem(other, details.scheduler))
    if line := scheduler_terms_directive(written):
        # it would charge an account, pick a queue or size the block behind the terms the user confirmed
        was = next((g for g, w in rewrites if w.strip() == line), None)
        raise TermsDirectiveError(_terms_refusal(line, was, details.scheduler))
    if written != details.scheduler_options:
        details = details.model_copy(update={"scheduler_options": written})
    return details, rewrites


def _accepted_details(details: FacilityDetails) -> tuple[FacilityDetails, list[str]]:
    """`details` with every scheduler_options line `_directive_details` would refuse left out (the rest as written), and
    why each was left out — for a configuration cached before such lines were refused, offered back as a proposal for
    the user to confirm (connect) rather than a dead end that re-reads the same record. A one-chunk `-l select=<n>:…`
    line of the block's node count (on PBS) is offered as what it means now: its resources as `select_options`, its
    ncpus as `cpus_per_node` (where those are not set already), and whatever else the line names kept as a line of its
    own (`select_advice`), so nothing beside the select is lost."""
    kept: list[str] = []
    dropped: list[str] = []
    update: dict = {}
    for raw in (details.scheduler_options or "").splitlines():
        written, _rewrites, other = directive_lines(raw, details.scheduler)
        if other:
            dropped.append(f"{other[0][:120]!r} (not a directive of this scheduler)")
        elif written and (line := scheduler_terms_directive(written)):
            kind = scheduler_terms_kind(line) or "account"
            adv = select_advice(line) if kind == "select" and adapter_for(details.scheduler).has_select else None
            if adv is not None:
                offered = []
                if adv.options and details.select_options is None and "select_options" not in update:
                    update["select_options"] = adv.options
                    offered.append(f"select_options={adv.options!r}")
                if adv.cpus and details.cpus_per_node is None and "cpus_per_node" not in update:
                    update["cpus_per_node"] = adv.cpus
                    offered.append(f"cpus_per_node={adv.cpus}")
                where = ("its resources are offered as " + " and ".join(offered) if offered else
                         "a select of its own: its resources go in select_options")
                if adv.rest:
                    kept.append(adv.rest)
                    where += f", and the line's other resources are kept as {adv.rest[:120]!r}"
            elif kind in ("account", "queue"):
                where = "give those as `partition` and ensure_endpoint_up(account=…)"
            elif kind in ("walltime", "nodes", "select"):
                where = "the walltime is `walltime`, the size hpc-bridge's"
            elif kind == "size":
                where = "ask for the size with ensure_endpoint_up(cores=, memory_gb=, gpus=, whole_node=)"
            elif kind == "output":
                where = "hpc-bridge finds and cancels its pilots by their own output file"
            elif kind == "error":
                where = "hpc-bridge reads why a pilot died from its own error file"
            else:
                where = "it would start several blocks"
            dropped.append(f"{line[:120]!r} (it sets {TERMS_WORDS[kind]}: {where})")
        elif written:
            kept.append(written)
    if details.select_options is not None and select_options_problem(details.select_options):
        update["select_options"] = None
        dropped.append(f"select_options {details.select_options[:120]!r} (not chunk resources only)")
    return details.model_copy(update={"scheduler_options": "\n".join(kept) or None, **update}), dropped


def _entry_from_details(facility: str, details: FacilityDetails) -> CatalogEntry:
    """Build a SESSION-LOCAL CatalogEntry from user-supplied details — the Socratic fallback for a
    machine not in the catalog. provenance="session"; never written to the shared index. Identity is
    defaulted from the id; the transfer endpoint is omitted (compute-only); the allocation block is
    set only when a listing command + a parser were given (else the human supplies the account).
    Its scheduler_options are written as directives first (`_directive_details`, which also refuses the account,
    the queue and any line that is not a directive)."""
    return _entry_from_written(facility, _directive_details(details)[0])


class ScratchRootError(ValueError):
    """A configuration given with details= (or cached in facilities.json) whose scratch_root would not land where it
    reads (`catalog.entry.scratch_root_problem`)."""


def _entry_from_written(facility: str, details: FacilityDetails) -> CatalogEntry:
    """`_entry_from_details` for details whose scheduler_options `_directive_details` has already written (a connect
    writes them once, and says each rewrite back): they are not written again. A scratch_root with a variable the
    session shell would not expand is refused here, where a brought cluster's configuration enters (`ScratchRootError`),
    never when a recorded entry is read back."""
    if (why := scratch_root_problem(details.scratch_root)) is not None:
        raise ScratchRootError(why)
    if details.env_setup is None:
        raise ValueError("env_setup is missing and there is no proposal to take it from: call connect_facility with "
                         "ssh_host=… (no details) for a proposed config, or give env_setup")
    alloc = None
    if details.allocation_command and details.allocation_parser:
        alloc = Allocation(command=details.allocation_command, parser=details.allocation_parser)
    # HPC_BRIDGE_ENDPOINT_NAME: opt-in override giving each agentic-harness RUN a DISTINCT endpoint
    # name — the shared ssh-host name + a shared test identity would otherwise collide one registration
    # across concurrent runs. Wins over an agent-supplied name too, so a flailing agent can't defeat run
    # isolation. Real users leave it unset and get the ssh-host key (_session_endpoint_name).
    ep_name = ((config.endpoint_name() or "")
               or details.endpoint_name or _session_endpoint_name(details.ssh_host))   # required, never empty
    return CatalogEntry(
        id=facility,
        facility_key=SESSION_KEY,
        facility=details.display_name or facility,
        description="session-local facility (user-supplied, not catalogued)",
        # The endpoint's UI title (manager config display_name) follows the same convention as its
        # registration name — `hpc-bridge-<ssh_host>` (ssh-host-keyed) — so the two never diverge.
        display_name=details.display_name or ep_name,
        transfer_endpoint_uuid=None,
        ssh_host=details.ssh_host,
        allocation=alloc,
        # Nothing curated says whether this scheduler enforces accounting, so the account floor stays off: the user
        # names an account when the facility needs one. The schema's default (True) is the registry's claim to make.
        account_required=False,
        compute=Compute(
            scheduler=details.scheduler,
            interface=details.interface,
            env_setup=details.env_setup,
            scratch_root=details.scratch_root,
            venv_dir=details.venv_dir,
            endpoint_name=ep_name,
            amqp_port=details.amqp_port,
            scheduler_options=details.scheduler_options,
            node_proxy=details.node_proxy,
        ),
        defaults=Defaults(
            partition=details.partition,
            walltime=details.walltime,
            cpus_per_node=details.cpus_per_node,
            select_options=details.select_options,
            partitions=details.partitions,  # what the probe saw of each partition (hpc_bridge.resources)
        ),
        provenance="session",
        last_validated=datetime.date.today(),
    )
