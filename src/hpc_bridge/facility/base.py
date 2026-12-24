"""What every facility shares: the words a failed remote step printed, the endpoint handle, the `Facility` protocol —
and the typed seams the server reads a facility through (consolidation Stage 5): `FacilityCapabilities` (what its
route lets hpc-bridge do), `FacilityMeta` (what the registry or the binding says of it), `UepContract` (its user
endpoint template) and `SshGateway` (its SSH side, on a personal route). The seam functions below (`capabilities_of`,
`meta_of`, `uep_of`, `ssh_of`) are the ONE place that reads a facility's attributes by name: a facility class (or a
test's double) declares what it implements, and every member it leaves out reads as the documented default."""
from __future__ import annotations

import asyncio
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, Protocol, assert_never, cast, runtime_checkable

from ..login import login_expired
from ..profile import Profile
from ..shapes import SHAPES

if TYPE_CHECKING:
    from ..models import AllocationUnits, PartitionShape
    from ..state import LoginNodeStore
    from .remote import SshTarget

# Terminal control sequences a login shell may print around a command's words: CSI (colours, cursor) and OSC (a window
# title, `\x1b]0;user@host:~\x07`, ended by BEL or ST).
_ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)?")
# Lines a login shell prints after the command, never its cause: `clear` in ~/.bash_logout with no TERM.
_SHELL_NOISE = re.compile(r"^(?:TERM environment variable not set\.?|tput: No value for \$TERM.*)$")
TAIL_LINES = 4   # how many of a step's last meaningful lines a cause may sit in (`said_tail`)


def said_lines(text: str) -> list[str]:
    """The meaningful lines of what a step printed: control sequences, blank lines and the shell's own trailers out."""
    lines = (ln.strip() for ln in _ANSI.sub("", text or "").splitlines())
    return [ln for ln in lines if ln and not _SHELL_NOISE.match(ln)]


def last_said(text: str) -> str:
    """The last meaningful line of what a step printed: the decisive one — a traceback's exception, a command's final
    error — never a login banner or a frame before it. "" when it printed nothing."""
    lines = said_lines(text)
    return lines[-1][:400] if lines else ""


def said_tail(text: str, lines: int = TAIL_LINES) -> str:
    """The last `lines` meaningful lines, joined: where a cause printed just before the final error sits (pip's
    "Connection to pypi.org timed out" warning before its "No matching distribution"), but a banner far above never."""
    return "\n".join(ln[:400] for ln in said_lines(text)[-lines:])


END_CHARS = 400  # how much of its output a failed step's message quotes, from the end (`said_end`)


def said_end(text: str, chars: int = END_CHARS) -> str:
    """What a failed remote step printed, for its error: its END — the last meaningful lines that fit in `chars` (the
    last one always, cut at 400), after a cut mark when earlier lines were dropped. Every step runs in a login shell,
    whose startup files print first (Lmod's module swaps, a stale ~/.gitconfig.lock's git error), as do ssh's warnings
    and a site's pre-auth banner ahead of its verdict: the head is their noise, the end the step's own words (the
    Perlmutter report, item 5, 2026-10-29). Characters, not a count of lines: a message that opens with its cause and
    ends in help (Lmod's "The following module(s) are unknown", seven lines in all) is kept whole. "" when it printed
    nothing."""
    got = said_lines(text)
    kept: list[str] = []
    size = 0
    for ln in reversed(got):
        if kept and size + len(ln) + 1 > chars:
            break
        kept.append(ln[:400])
        size += len(kept[-1]) + 1
    body = "\n".join(reversed(kept))
    n = len(got) - len(kept)
    return f"[hpc-bridge: output cut — {n} earlier line{'s' if n != 1 else ''} dropped]\n{body}" if n else body


class ConfigStepFailed(RuntimeError):
    """A bring-up step that ran THROUGH the configuration's env_setup on the login node failed there: `configure`,
    `start` or `list` of globus-compute-endpoint, or the check or build of hpc-bridge's endpoint venv (after the site's
    prefix). Raised only when ssh itself got through — never for its own exit status 255, nor a negative one (the local
    ssh killed by a signal) — so the login node ran the configuration and refused it. `said`: the step's own last
    meaningful line (`last_said`), what an explanation quotes; `tail`: its last few (`said_tail`), which
    `_failure_of_the_config` (below) reads to keep one that failed for the network, a timeout, Globus, the login node's
    own state or its filesystem; connect drops a details= configuration for the rest (connect._drop_failed_details)."""

    def __init__(self, message: str, *, said: str | None = None, tail: str | None = None) -> None:
        super().__init__(message)
        self.said = last_said(message) if said is None else said
        self.tail = (said_tail(message) if said is None else said) if tail is None else tail


def step_error(rc: int, message: str, *, output: str | None = None) -> RuntimeError:
    """The error for a failed step that ran through env_setup: ConfigStepFailed when the login node ran it, a plain
    RuntimeError when ssh itself failed (rc 255, or a negative rc: nothing of the configuration is known to have run).
    `output`: what the step printed — only its own words decide (`ConfigStepFailed.said` / `tail`), never a note the
    message adds after them; "" when it printed nothing."""
    if rc == 255 or rc < 0:
        return RuntimeError(message)
    if output is None:
        return ConfigStepFailed(message)
    return ConfigStepFailed(message, said=last_said(output), tail=said_tail(output))


# A write refused by the login node's filesystem, in a step's last few lines: globus-compute-endpoint's own under
# ~/.globus_compute (Errno 13, a read-only file system — live 2026-09-03: `PermissionError: [Errno 13] Permission
# denied: '…/.globus_compute/…/endpoint.log'`), or a full disk or quota anywhere. Explained as REMOTE FILESYSTEM.
_REMOTE_FS_REFUSED = re.compile(
    r"read-only file system|\[errno 30\]|(?:\[errno 13\]|permission denied)[^\n]*\.globus_compute"
    r"|no space left on device|\[errno 28\]|disk quota exceeded|\[errno 122\]",
    re.IGNORECASE,
)

# Words that make a step that ran the configuration fail for something else, read from the step's LAST FEW meaningful
# lines (`ConfigStepFailed.tail`, `base.TAIL_LINES`: the final error and what printed just before it — pip's "Connection
# to pypi.org timed out" warning above its "No matching distribution", a site script's `curl: (28)` above its own last
# line — but never a banner far above): the network or a timeout (a pip, uv or license server env_setup calls that did
# not answer in time), the Globus service — globus-compute-endpoint's own "Network failure; unable to register endpoint:
# ConnectionError on request" (exit 75, EX_TEMPFAIL) and its "Endpoint registration blocked" (409/423) — an ssh
# connection lost under the step, an endpoint still registering, the login node's own state (out of processes, a stale
# NFS handle) or its filesystem (`_REMOTE_FS_REFUSED`). The same configuration may come up on the next try, so it is
# kept. Narrow on purpose: a bare "timeout" (`sock.settimeout`, "idle sessions timeout") or a `globus_sdk` path is no
# cause. (agentic/scenarios/lmod_bootstrap.py keeps a copy for its grader; a hermetic test holds the two equal.)
_NOT_THE_CONFIG_WORDS = re.compile(
    r"\btimed out\b|timeout ?error|network timeout|globus_sdk\.\S*error|globus ?api ?error|globus ?connection ?error"
    r"|globus ?timeout ?error|auth\.globus\.org|api\.globus\.org"
    r"|network failure|unable to register endpoint|(?:connect)?(?:connection|timeout)error on request"
    r"|registration blocked"
    r"|connection (?:to \S+ )?closed|client_loop:|broken pipe|connection reset by peer|kex_exchange_identification"
    r"|ssh: connect to host|could not find endpoint|resource temporarily unavailable|stale file handle"
    r"|read-only file system|\[errno 30\]|(?:\[errno 13\]|permission denied)[^\n]*\.globus_compute"
    r"|no space left on device|\[errno 28\]|disk quota exceeded|\[errno 122\]",
    re.IGNORECASE,
)


def _failure_of_the_config(exc: BaseException) -> bool:
    """Did the configuration being brought up fail on the login node? Decided POSITIVELY: only a step that ran through
    its env_setup and was refused there (`ConfigStepFailed`: configure, start, list, the endpoint venv's check or
    build — never ssh's own exit status 255 or a negative one) whose last few meaningful lines (`tail`) name none of
    `_NOT_THE_CONFIG_WORDS`. Everything else says nothing about the configuration and connect keeps it, for the retry
    its answer asks for: ssh refused or unreachable, a host key, the socket path, a timeout, the Globus service (the
    manager check's web error), the Globus login, an endpoint still registering, the login node out of processes or on
    a stale handle, a write the remote filesystem refused, a token store hpc-bridge will not replace, a venv in the way,
    an old uv, a venv build that could not reach the network."""
    return (isinstance(exc, ConfigStepFailed) and not login_expired(exc)
            and not _NOT_THE_CONFIG_WORDS.search(exc.tail))


async def endpoint_metadata(client_factory: Callable[[], Any], endpoint_id: str) -> dict[str, Any]:
    """The web service's metadata for an endpoint — its published UEP template, schema, version — read off the event
    loop; `{}` when the service returns nothing. Raises what the client raises; callers decide how best-effort to be."""
    md = await asyncio.to_thread(lambda: client_factory().get_endpoint_metadata(endpoint_id))
    return md or {}


@dataclass(frozen=True)
class EndpointHandle:
    endpoint_id: str
    name: str
    login_host: str | None = None  # resolved FQDN the manager daemon landed on
    reused: bool = False  # attached to an already-online endpoint (no fresh provision, no SSH)
    login_node: str | None = None  # the login node's hostname (`uname -n`) where this provision started the manager


@runtime_checkable
class Facility(Protocol):
    name: str

    async def provision(self, profile: Profile) -> EndpointHandle: ...
    async def manager_online(self, endpoint_id: str) -> bool: ...
    def config_template(self, profile: Profile) -> dict[str, Any] | tuple[str, dict[str, Any]]: ...


# ---- The typed seams (consolidation Stage 5) ----------------------------------------------------------------------
#
# Every reader of a facility goes through one of the four below. Nothing else reads a facility's attributes by name
# (`getattr(app.facility, …)` / `hasattr(app.facility, …)` — an AST ratchet in tests/test_typed_seams.py holds it at
# zero): what a facility implements is declared here once, with what a facility that does not implement it reads as.

# Which way the bound facility is reached: a PERSONAL endpoint hpc-bridge stood up (over SSH, or locally for dev), whose
# template is hpc-bridge's own and serves both shapes; or a FACILITY's own multi-user endpoint, compute only.
Route = Literal["personal", "facility"]


@dataclass(frozen=True)
class FacilityCapabilities:
    """What the bound facility's route lets hpc-bridge do. Every field follows from ONE fact today — whether the
    facility serves the free login shape (a facility's multi-user endpoint declares `supported_shapes=("compute",)`:
    its schema refuses the login shape's LocalProvider block) — but each names what a reader needs, apart, so a route
    that has some and not others (a personal route on counterparts, a facility endpoint with a login channel) changes
    this one place, not a hundred readers:
    - `has_login_channel`: a free shell on the login node, through the endpoint (run_shell shape="login", login_shell,
      the allocation listing, the scheduler queries a status or a stop makes there);
    - `can_cancel_blocks`: a stop releases hpc-bridge's own blocks (scancel / qdel) — without it, a stop drains and the
      facility's idle-release ends the block;
    - `can_meter_scheduler`: the scheduler's own accounting is read through that channel (the meter, the pilot query,
      what an earlier server left);
    - `supports_direct_jobs`: submit_job, campaigns and swarms submit to the scheduler themselves, through it;
    - `owns_template`: hpc-bridge wrote the endpoint's user endpoint template (its sizes, walltime, idle-release) —
      a facility endpoint renders the facility's own, under its own schema;
    - `teardown_deletes_endpoint`: teardown stops and deletes the endpoint and what hpc-bridge placed on the login node
      — on a facility endpoint there is nothing of hpc-bridge's to remove;
    - `whole_gb_memory`: a block's memory is asked in whole GB (a facility template's memory key), not MB."""

    route: Route
    shapes: tuple[str, ...]
    has_login_channel: bool
    can_cancel_blocks: bool
    can_meter_scheduler: bool
    supports_direct_jobs: bool
    owns_template: bool
    teardown_deletes_endpoint: bool
    whole_gb_memory: bool

    @property
    def facility_endpoint(self) -> bool:
        """The facility's own multi-user endpoint (a facility MEP): the wording a status, a stop or a refusal uses."""
        return self.route == "facility"

    @property
    def personal_route(self) -> bool:
        """An endpoint hpc-bridge stood up: what a route-keyed record (a held yes, a batch's slot rule) is keyed by."""
        return self.route == "personal"

    @classmethod
    def of_route(cls, route: Route, shapes: tuple[str, ...]) -> FacilityCapabilities:
        match route:
            case "personal":
                return cls(route, shapes, has_login_channel=True, can_cancel_blocks=True, can_meter_scheduler=True,
                           supports_direct_jobs=True, owns_template=True, teardown_deletes_endpoint=True,
                           whole_gb_memory=False)
            case "facility":
                return cls(route, shapes, has_login_channel=False, can_cancel_blocks=False,
                           can_meter_scheduler=False, supports_direct_jobs=False, owns_template=False,
                           teardown_deletes_endpoint=False, whole_gb_memory=True)
            case _:
                assert_never(route)


def capabilities_of(facility: object) -> FacilityCapabilities:
    """The capabilities of `facility` (bound or not): its `supported_shapes`, else every shape — a personal endpoint
    renders hpc-bridge's own template, which has both."""
    shapes = tuple(getattr(facility, "supported_shapes", None) or SHAPES)
    return FacilityCapabilities.of_route("personal" if "login" in shapes else "facility", shapes)


def _text(value: object) -> str | None:
    return value if isinstance(value, str) and value else None


@dataclass(frozen=True)
class FacilityMeta:
    """What the registry entry or the binding says of a facility, read at once (a snapshot: read it where it is used).
    - `name`: the facility's own name (an SSH facility's profile name, a facility endpoint's entry id); `alias`: the
      ssh alias it is reached by; `implicit`: the server's default local facility that nothing chose
      (binding._default_local_facility) — the tools that would stand up an endpoint refuse on it;
    - `endpoint_id`: a facility endpoint's own fixed endpoint id (None on a personal route: its id is the session's);
    - `scheduler`: its batch scheduler — the profile's (an SSH facility's), else the facility's own (a facility
      endpoint's entry); None when neither says (local dev, a test's double): readers default to Slurm
      (`context.scheduler_of`, `sched_adapter.adapter_for`);
    - `account_required`: the entry's account floor (a block starts nothing without an account; False when unsaid);
    - `allocation_units`, `partitions`, `quick_partition`: what the registry or discovery saw of its allocation and
      partitions (`quick_partition`: None when it says nothing);
    - `scratch_root`, `node_proxy`, `node_exchange`: the session-shell root and what a compute node reaches the
      exchange through (the profile's, else the facility's own: a facility endpoint's catalog entry);
    - `auth_method`: "ssh-key" | "mfa-otp" (the entry's), None when unsaid; `swarm_launch`: how a swarm reaches its
      nodes, when the entry says."""

    name: str | None
    alias: str | None
    implicit: bool
    endpoint_id: str | None
    scheduler: str | None
    account_required: bool
    allocation_units: AllocationUnits | None
    partitions: tuple[PartitionShape, ...]
    quick_partition: Mapping[str, str] | None
    scratch_root: str | None
    node_proxy: str | None
    node_exchange: str | None
    auth_method: str | None
    swarm_launch: str | None


def meta_of(facility: object) -> FacilityMeta:
    """The metadata of `facility`, read now (see FacilityMeta for what each field defaults to)."""
    prof = getattr(facility, "profile", None)
    return FacilityMeta(
        name=_text(getattr(facility, "name", None)),
        alias=_text(getattr(facility, "alias", None)),
        implicit=getattr(facility, "implicit", False) is True,
        endpoint_id=_text(getattr(facility, "endpoint_id", None)),
        scheduler=_text(getattr(prof, "scheduler", None)) or _text(getattr(facility, "scheduler", None)),
        account_required=bool(getattr(facility, "account_required", False)),
        allocation_units=getattr(facility, "allocation_units", None),
        partitions=tuple(getattr(facility, "partitions", None) or ()),
        quick_partition=getattr(facility, "quick_partition", None),
        scratch_root=_text(getattr(facility, "scratch_root", None)),
        node_proxy=_text(getattr(prof, "node_proxy", None)) or _text(getattr(facility, "node_proxy", None)),
        node_exchange=_text(getattr(prof, "node_exchange", None)) or _text(getattr(facility, "node_exchange", None)),
        auth_method=_text(getattr(facility, "auth_method", None)),
        swarm_launch=_text(getattr(facility, "swarm_launch", None)),
    )


@runtime_checkable
class UepContract(Protocol):
    """A facility's user endpoint (UEP) template, as hpc-bridge talks to it: what a compute config becomes on the wire
    and what the template is known to render. A personal endpoint's (`SlurmFacility`) is the template hpc-bridge wrote
    and adopted; a facility endpoint's (`MEPFacility`) is the facility's published one, read from the web service. An
    operation a facility does not implement is None (or, for the two config filters, passes the config through)."""

    @property
    def template_text(self) -> str | None: ...
    @property
    def schema(self) -> Mapping[str, Any] | None: ...
    @property
    def key_map(self) -> Mapping[str, str]: ...
    @property
    def user_opts(self) -> Mapping[str, Any]: ...
    @property
    def endpoint_version(self) -> str | None: ...
    @property
    def display_name(self) -> str | None: ...
    @property
    def template_notes(self) -> tuple[str, ...]: ...
    @property
    def fresh_ueps(self) -> bool: ...
    @property
    def logs_block_requests(self) -> bool: ...
    @property
    def compute_init_blocks(self) -> int | None: ...
    @property
    def takes_resources(self) -> bool | None: ...
    @property
    def takes_pools(self) -> bool | None: ...
    @property
    def asks_block_memory(self) -> bool: ...
    @property
    def unread_for_login(self) -> bool: ...
    @property
    def declares_idle_release(self) -> bool: ...
    @property
    def max_idletime_s(self) -> Any: ...
    @property
    def block_size(self) -> Callable[[dict[str, Any]], Any] | None: ...
    @property
    def takes_size_key(self) -> Callable[[str], bool] | None: ...
    @property
    def idle_release_s(self) -> Callable[[dict[str, Any]], Any] | None: ...
    @property
    def keeps_block_warm(self) -> Callable[[Profile], bool] | None: ...
    @property
    def config_template(self) -> Callable[[Profile], Any] | None: ...
    @property
    def stale_worker_note(self) -> Callable[[], str | None] | None: ...
    @property
    def template_value(self) -> Callable[[str], Any] | None: ...
    @property
    def load_template(self) -> Callable[[], Awaitable[None]] | None: ...
    @property
    def adopt_endpoint(self) -> Callable[[str], Awaitable[None]] | None: ...
    @property
    def dispatches(self) -> bool: ...
    def dispatch_uec(self, uec: dict[str, Any]) -> dict[str, Any]: ...
    def sanitize_uec(self, uec: dict[str, Any]) -> dict[str, Any]: ...
    def ask_block_memory(self, on: bool) -> None: ...


def _callable(value: object) -> Any:
    return value if callable(value) else None


@dataclass(frozen=True)
class _UepView:
    """`UepContract` over any facility object: its own member where it has one, else the contract's default."""

    facility: object

    def _get(self, name: str, default: Any = None) -> Any:
        return getattr(self.facility, name, default)

    @property
    def template_text(self) -> str | None:
        return cast("str | None", self._get("template_text"))

    @property
    def schema(self) -> Mapping[str, Any] | None:
        return cast("Mapping[str, Any] | None", self._get("schema"))

    @property
    def key_map(self) -> Mapping[str, str]:
        return cast("Mapping[str, str]", self._get("key_map") or {})

    @property
    def user_opts(self) -> Mapping[str, Any]:
        """A facility endpoint's compute config defaults (`MEPFacility.user_opts`): what its blocks get when a config
        leaves a key out."""
        return cast("Mapping[str, Any]", self._get("user_opts") or {})

    @property
    def endpoint_version(self) -> str | None:
        return cast("str | None", self._get("endpoint_version"))

    @property
    def display_name(self) -> str | None:
        return cast("str | None", self._get("display_name"))

    @property
    def template_notes(self) -> tuple[str, ...]:
        return tuple(self._get("template_notes") or ())

    @property
    def fresh_ueps(self) -> bool:
        """Its template gives each block request its own compute user endpoint, which exits when idle."""
        return self._get("fresh_ueps", False) is True

    @property
    def logs_block_requests(self) -> bool:
        """…and names each block request in that user endpoint's own log."""
        return self._get("logs_block_requests", False) is True

    @property
    def compute_init_blocks(self) -> int | None:
        return cast("int | None", self._get("compute_init_blocks"))

    @property
    def takes_resources(self) -> bool | None:
        return cast("bool | None", self._get("takes_resources"))

    @property
    def takes_pools(self) -> bool | None:
        return cast("bool | None", self._get("takes_pools"))

    @property
    def asks_block_memory(self) -> bool:
        """It can ask a partition's block memory for its blocks (stewards.bind_facility sets whether it does)."""
        return hasattr(self.facility, "block_memory")

    @property
    def unread_for_login(self) -> bool:
        return bool(self._get("unread_for_login", False))

    @property
    def declares_idle_release(self) -> bool:
        """It declares the idle-release window as its own (a facility endpoint's template), known or not."""
        return hasattr(self.facility, "max_idletime_s")

    @property
    def max_idletime_s(self) -> Any:
        return self._get("max_idletime_s")

    @property
    def block_size(self) -> Callable[[dict[str, Any]], Any] | None:
        return cast("Callable[[dict[str, Any]], Any] | None", _callable(self._get("block_size")))

    @property
    def takes_size_key(self) -> Callable[[str], bool] | None:
        return cast("Callable[[str], bool] | None", _callable(self._get("takes_size_key")))

    @property
    def idle_release_s(self) -> Callable[[dict[str, Any]], Any] | None:
        return cast("Callable[[dict[str, Any]], Any] | None", _callable(self._get("idle_release_s")))

    @property
    def keeps_block_warm(self) -> Callable[[Profile], bool] | None:
        return cast("Callable[[Profile], bool] | None", _callable(self._get("keeps_block_warm")))

    @property
    def config_template(self) -> Callable[[Profile], Any] | None:
        return cast("Callable[[Profile], Any] | None", _callable(self._get("config_template")))

    @property
    def stale_worker_note(self) -> Callable[[], str | None] | None:
        return cast("Callable[[], str | None] | None", _callable(self._get("stale_worker_note")))

    @property
    def template_value(self) -> Callable[[str], Any] | None:
        return cast("Callable[[str], Any] | None", _callable(self._get("template_value")))

    @property
    def load_template(self) -> Callable[[], Awaitable[None]] | None:
        return cast("Callable[[], Awaitable[None]] | None", _callable(self._get("load_template")))

    @property
    def adopt_endpoint(self) -> Callable[[str], Awaitable[None]] | None:
        return cast("Callable[[str], Awaitable[None]] | None", _callable(self._get("adopt_endpoint")))

    @property
    def dispatches(self) -> bool:
        """It filters a config on its way to the wire (its own `dispatch_uec`): every endpoint but a local one."""
        return callable(self._get("dispatch_uec"))

    def ask_block_memory(self, on: bool) -> None:
        """Whether its compute blocks ask their partition's block memory — set where it can (`asks_block_memory`)."""
        if self.asks_block_memory:
            setattr(self.facility, "block_memory", bool(on))  # noqa: B010 - a facility's own attribute

    def dispatch_uec(self, uec: dict[str, Any]) -> dict[str, Any]:
        """The compute config as it goes on the wire (a facility endpoint's key names, its schema's keys only; a
        personal endpoint's own worker_init): `uec` itself where the facility does not filter."""
        f = self._get("dispatch_uec")
        return cast("dict[str, Any]", f(uec)) if callable(f) else uec

    def sanitize_uec(self, uec: dict[str, Any]) -> dict[str, Any]:
        """The config with what the facility's schema refuses dropped (a facility endpoint's): `uec` itself else."""
        f = self._get("sanitize_uec")
        return cast("dict[str, Any]", f(uec)) if callable(f) else uec


def uep_of(facility: object) -> UepContract:
    """The user endpoint template contract of `facility`."""
    return _UepView(facility)


LoginExec = Callable[[str], Awaitable[tuple[int, str, str]]]


@runtime_checkable
class SshGateway(Protocol):
    """A personal facility's SSH side (`SlurmFacility`): the one-time bootstrap, the login node's state and the
    operations that must reach it over SSH (teardown, the env repair, a command over the alias's master). On a
    facility endpoint, and locally, every operation is None and every reading empty."""

    @property
    def has_cli(self) -> bool: ...
    @property
    def target(self) -> SshTarget | None: ...
    def retarget(self, target: SshTarget) -> None: ...
    @property
    def login_node(self) -> str | None: ...
    @property
    def venv_built(self) -> Any: ...
    @property
    def start_note(self) -> str: ...
    @property
    def endpoint_name(self) -> str | None: ...
    @property
    def account(self) -> str | None: ...
    @property
    def scheduler_options(self) -> str | None: ...
    @property
    def gpus_per_node(self) -> Any: ...
    @property
    def partition(self) -> Any: ...
    @property
    def profile_partitions(self) -> tuple[Any, ...]: ...
    @property
    def env_setup(self) -> str | None: ...
    @property
    def store(self) -> LoginNodeStore | None: ...
    @property
    def ghosts(self) -> set[str] | None: ...
    def share_ghosts(self, ghosts: set[str]) -> None: ...
    @property
    def endpoint_worker_init(self) -> str | None: ...
    @property
    def block_setup(self) -> str: ...
    @property
    def worker_init_note(self) -> str: ...
    @property
    def select_note(self) -> str: ...
    @property
    def login_exec(self) -> LoginExec | None: ...
    @property
    def bootstrap(self) -> Callable[[Profile], Awaitable[EndpointHandle]] | None: ...
    @property
    def repair_endpoint_env(self) -> Callable[..., Awaitable[tuple[str, str]]] | None: ...
    @property
    def teardown(self) -> Callable[..., Awaitable[dict[str, Any]]] | None: ...
    @property
    def ride_master_on_node(self) -> Callable[[], Awaitable[None]] | None: ...
    @property
    def over_open_master(self) -> Callable[..., Awaitable[tuple[str, int, str, str] | None]] | None: ...
    @property
    def find_online_endpoint(self) -> Callable[[str], Awaitable[str | None]] | None: ...
    @property
    def seeded_store(self) -> Callable[[], bool] | None: ...
    @property
    def remove_seeded_store(self) -> Callable[[], Awaitable[dict[str, Any] | None]] | None: ...


@dataclass(frozen=True)
class _SshView:
    """`SshGateway` over any facility object: its own member where it has one, else empty."""

    facility: object

    def _get(self, name: str, default: Any = None) -> Any:
        return getattr(self.facility, name, default)

    def _cli(self, name: str, default: Any = None) -> Any:
        return getattr(self._get("cli"), name, default)

    def _profile(self, name: str) -> Any:
        return getattr(self._get("profile"), name, None)

    @property
    def has_cli(self) -> bool:
        return self._get("cli") is not None

    @property
    def target(self) -> SshTarget | None:
        """The ssh target its endpoint CLI runs on (None: no SSH — a facility endpoint, a local one)."""
        return cast("SshTarget | None", self._cli("target"))

    def retarget(self, target: SshTarget) -> None:
        """Point its endpoint CLI at `target` (a pinned login node's open master the bring-up rides). A facility with no
        SSH side has none to point."""
        if (cli := self._get("cli")) is not None:
            cli.target = target

    @property
    def login_node(self) -> str | None:
        """The login node its manager was started on (`uname -n`), when known."""
        return cast("str | None", self._cli("login_node"))

    @property
    def venv_built(self) -> Any:
        return self._cli("venv_built")

    @property
    def start_note(self) -> str:
        note = self._cli("start_note", "")
        return note if isinstance(note, str) else ""

    @property
    def endpoint_name(self) -> str | None:
        return cast("str | None", self._profile("endpoint_name"))

    @property
    def account(self) -> str | None:
        return cast("str | None", self._profile("account"))

    @property
    def scheduler_options(self) -> str | None:
        return cast("str | None", self._profile("scheduler_options"))

    @property
    def gpus_per_node(self) -> Any:
        """The route's own default GPUs per node (`MachineProfile.gpus_per_node`), unchecked."""
        return self._profile("gpus_per_node")

    @property
    def partition(self) -> Any:
        """The profile's partition as configured ("" — a facility brought with details= — sends none), None unsaid."""
        return self._profile("partition")

    @property
    def profile_partitions(self) -> tuple[Any, ...]:
        """What its profile says of each partition (`MachineProfile.partitions`), empty where it has none."""
        return tuple(self._profile("partitions") or ())

    @property
    def env_setup(self) -> str | None:
        """The shell line its endpoint CLI runs on the login node first (`RemoteEndpointCLI.env_setup`)."""
        return cast("str | None", self._cli("env_setup"))

    @property
    def store(self) -> LoginNodeStore | None:
        return cast("LoginNodeStore | None", self._get("store"))

    @property
    def ghosts(self) -> set[str] | None:
        got = self._get("ghosts")
        return got if isinstance(got, set) else None

    def share_ghosts(self, ghosts: set[str]) -> None:
        """Let its reattach skip the session's ghost endpoints: an SSH facility's own set, replaced by the session's."""
        if self.ghosts is not None:
            setattr(self.facility, "ghosts", ghosts)  # noqa: B010 - an SSH facility's attribute, not the protocol's

    @property
    def endpoint_worker_init(self) -> str | None:
        return cast("str | None", self._get("endpoint_worker_init"))

    @property
    def block_setup(self) -> str:
        """What a job hpc-bridge submits itself runs first, so that its commands have the environment they have on a
        block of the user's own endpoint; "" where there is nothing to run."""
        setup = self._get("block_setup", "")
        return setup if isinstance(setup, str) else ""

    @property
    def worker_init_note(self) -> str:
        note = self._get("worker_init_note", "")
        return note if isinstance(note, str) else ""

    @property
    def select_note(self) -> str:
        note = self._get("select_note", "")
        return note if isinstance(note, str) else ""

    @property
    def login_exec(self) -> LoginExec | None:
        return cast("LoginExec | None", _callable(self._get("login_exec")))

    @property
    def bootstrap(self) -> Callable[[Profile], Awaitable[EndpointHandle]] | None:
        return cast("Callable[[Profile], Awaitable[EndpointHandle]] | None", _callable(self._get("bootstrap")))

    @property
    def repair_endpoint_env(self) -> Callable[..., Awaitable[tuple[str, str]]] | None:
        return cast("Callable[..., Awaitable[tuple[str, str]]] | None", _callable(self._get("repair_endpoint_env")))

    @property
    def teardown(self) -> Callable[..., Awaitable[dict[str, Any]]] | None:
        return cast("Callable[..., Awaitable[dict[str, Any]]] | None", _callable(self._get("teardown")))

    @property
    def ride_master_on_node(self) -> Callable[[], Awaitable[None]] | None:
        return cast("Callable[[], Awaitable[None]] | None", _callable(self._get("ride_master_on_node")))

    @property
    def over_open_master(self) -> Callable[..., Awaitable[tuple[str, int, str, str] | None]] | None:
        return cast("Callable[..., Awaitable[tuple[str, int, str, str] | None]] | None",
                    _callable(self._get("over_open_master")))

    @property
    def find_online_endpoint(self) -> Callable[[str], Awaitable[str | None]] | None:
        return cast("Callable[[str], Awaitable[str | None]] | None", _callable(self._get("find_online_endpoint")))

    @property
    def seeded_store(self) -> Callable[[], bool] | None:
        return cast("Callable[[], bool] | None", _callable(self._get("seeded_store")))

    @property
    def remove_seeded_store(self) -> Callable[[], Awaitable[dict[str, Any] | None]] | None:
        return cast("Callable[[], Awaitable[dict[str, Any] | None]] | None",
                    _callable(self._get("remove_seeded_store")))


def ssh_of(facility: object) -> SshGateway:
    """The SSH side of `facility` (empty where it has none)."""
    return _SshView(facility)
