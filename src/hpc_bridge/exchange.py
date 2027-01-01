"""The exchange: how hpc-bridge reaches the counterparts of a swarm's job (swarm phase 3; vault `Planned/Agent
swarms.md` §3, §10).

What it is: the counterparts on the compute nodes and hpc-bridge on the laptop never connect to each other; both talk
to an Academy exchange over HTTPS. hpc-bridge calls a counterpart's actions there (bounded: every call has a timeout,
because a dead counterpart never answers). Each counterpart pushes ONE message, at its start: its id, to the swarm's own
mailbox (`new_mailbox`, made at the submit). That mailbox lives on the exchange, not in a process: messages wait there
until read, and any process of the user's Globus identity reads them (`read_started`) — after a restart or a takeover.
Everything else hpc-bridge hears of the counterparts is in their answers (a renewal's, a command's). Everything goes as
JSON (A1): a pickled call is refused before it is read.

A job's steward (hpc_bridge.stewards) pushes more: `started`, a `heartbeat` every 30 s, `exit` and `ending`, into its
record's own mailbox, made the same way at the placement; `read_events` reads every kind, bounded by a budget.

`Exchange` is the whole of what hpc_bridge.swarm_sched, swarm_nodes and stewards use; the tests give the server their
own (tests/swarm_world.py).
`AcademyExchange` is the real one (academy-py, a required dependency: the user's ruling of 2026-12-02): the hosted
exchange (`HPC_BRIDGE_EXCHANGE_URL`, else Academy's). Its token is a swarm's: the user's `hpc-bridge confirm` sign-in
asks for the exchange's scope too (`exchange_scope()`: academy-py's own `AcademyExchangeScopes` for the hosted
exchange), and the token it gives is kept with the confirmation for the swarm's life; the submit hands it to the
counterparts and to this client (`adopt_token`). It lives 48 h, a swarm at most 47 (swarm.MAX_DEADLINE_H), so it
covers the swarm by itself; the facility home's one credential file is still rewritten while the swarm runs, by the
rotation it shares with the stewards (stewards.rotate). An exchange of the user's own with no scope set needs no token.
Whether the hosted exchange accepts a token issued to hpc-bridge's client (the Compute SDK's) is a live check; its
server code checks only the token's audience. The pilot checks it live; tests/test_exchange_cut.py runs it against
Academy's own exchange server on 127.0.0.1 (a listen stream cut mid-body: `guard_listen`, academy#421's stopgap).
academy-py is this end's alone: the node program speaks the same HTTP API with the standard library
(`counterpart.Exchange`).

Academy's own Globus login NEVER runs in this process (the telemetry default's review, B1). academy-py 1.0.0's
HttpExchangeFactory forces `auth_method="globus"` for the hosted exchange: a factory built with no Authorization
header, and every transport's retry after a 403, then call `get_auth_headers("globus")` — Academy's command-line login,
whose URL goes to stdout (the MCP server's JSON-RPC channel) and whose `click.prompt` blocks on stdin, on the event
loop. So: no client is built without a token where one is needed (`NoExchangeToken`, before anything is sent); every
factory built here carries `_auth_method = None` (a 403 then fails as a 403); and `guard_login` replaces Academy's
`get_auth_headers` in this process with one that refuses any login (`LoginRefused`) — whatever path a later Academy
takes. tests/test_exchange_auth.py pins all three against the real client.
"""
from __future__ import annotations

import asyncio
import collections
import contextlib
import hashlib
import logging
import os
import time
import uuid
from collections.abc import AsyncIterator, Callable, Coroutine, Iterator
from typing import Any, Protocol

from . import ledger_session
from .context import AppCtx

DEFAULT_URL = "https://exchange.academy-agents.org/v1"
log = logging.getLogger("hpc_bridge.exchange")


class NoExchangeToken(RuntimeError):
    """This process holds no token for an exchange that needs one: no client was built and nothing was sent (Academy's
    own login would have run in its place)."""


class LoginRefused(RuntimeError):
    """Academy asked for a Globus login in this process (`guard_login`): refused — it would print a URL on the MCP
    server's stdout and wait on its stdin."""


def guard_login() -> None:
    """Academy's `get_auth_headers` replaced, in this process, by one that never logs in: no method (an exchange with
    no auth) is no headers, as Academy's own; any other (`globus`) raises LoginRefused. Academy's client calls it when a
    factory is built with no Authorization header and when a transport retries after a 403 (both forced to `globus` for
    the hosted exchange); its login is a command-line flow — a URL on stdout, a prompt on stdin — which in the MCP
    server would write into its JSON-RPC channel and block its event loop. hpc-bridge's exchange token comes from its
    own login (hpc_bridge.login.exchange_token, which never prompts) or a swarm's confirmation, never from Academy's.
    Patched once per process."""
    import academy.exchange.cloud.client as client
    import academy.exchange.cloud.login as academy_login

    if getattr(client.get_auth_headers, "hpcb_guarded", False):
        return
    original = client.get_auth_headers

    def refused(method: Any, **_kw: Any) -> dict[str, str]:
        if method is None:
            return {}
        raise LoginRefused(f"Academy asked for a {method!r} login: hpc-bridge never runs Academy's own login (its "
                           "exchange token is hpc-bridge's login's, or a swarm's)")

    refused.hpcb_guarded = True   # type: ignore[attr-defined]
    refused.hpcb_original = original   # type: ignore[attr-defined]  # (a test restores Academy's own, to prove a path)
    client.get_auth_headers = refused
    academy_login.get_auth_headers = refused


def client_timeout() -> Any:
    """This client's timeout: Academy's own default (no total, 30 s to connect) plus a bound on each read
    (counterpart.SOCK_READ_S, the nodes' own). Without it a half-open stream — a laptop's sleep, a proxy or NAT dropping
    its state silently — sends nothing more and raises nothing, and Academy's listen waits forever; the hosted exchange
    pings every 15 s, so a live stream never trips it, and Academy's other calls answer promptly. Passed to
    HttpExchangeFactory (public since academy#403; kept when its session is rebuilt after re-authentication). Read at
    call time: a test lowers it."""
    import aiohttp

    from . import counterpart

    return aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=counterpart.SOCK_READ_S)


def guard_listen() -> None:
    """A STOPGAP for academy-agents/academy#421: drop it once Academy reconnects a cut or stalled stream itself.

    Two ways the hosted exchange's listen stream (SSE) dies under a live client, and Academy 1.0.0's
    `HttpExchangeTransport.listen` lets either escape (its #449 retries only OPENING the request), so the client's
    listener dies:
    - a CUT mid-body (a reset or an early close): `aiohttp.ClientPayloadError`, which aiohttp raises for every cut while
      a body is read;
    - a STALL (a half-open stream: open, silent, no error): `aiohttp.SocketTimeoutError` once a read waits past
      `client_timeout()`'s bound (with none, Academy's own default, it waited forever).
    Guarded, either logs one line and Academy's own listen starts again after the stream's reconnect delay
    (`_retry_time_ms`, the wait its listen already makes when a stream ends cleanly). Only those two aiohttp types (not
    TimeoutError at large, nor ServerTimeoutError, which a connect timeout is too): what goes wrong while OPENING the
    stream (a connection lost before the response, a connect timeout) is Academy's own to retry. Anything else still
    propagates.

    It keeps the listener alive; it cannot bring back what the cut took. When a proxy cuts the stream, the exchange's
    end of the old one can go on taking messages until its listen timeout (60 s), and those are lost: a call then
    times out (and is sent again), a renewal repeats on the next tick. Patched once per process."""
    import aiohttp
    from academy.exchange.cloud.client import HttpExchangeTransport

    from .counterpart import why

    listen = HttpExchangeTransport.listen
    if getattr(listen, "hpcb_guarded", False):
        return

    async def guarded(self: Any, timeout: float | None = None) -> Any:
        while True:
            try:
                async with contextlib.aclosing(listen(self, timeout)) as stream:
                    async for message in stream:
                        yield message
                return
            except (aiohttp.ClientPayloadError, aiohttp.SocketTimeoutError) as exc:
                how = "stalled" if isinstance(exc, aiohttp.SocketTimeoutError) else "was cut"
                log.warning("hpc-bridge: the exchange's listen stream of %s %s (%s); listening again (academy#421)",
                            self.mailbox_id, how, why(exc))
                await asyncio.sleep(self._retry_time_ms / 1000)

    guarded.hpcb_guarded = True   # type: ignore[attr-defined]
    HttpExchangeTransport.listen = guarded   # type: ignore[method-assign]


def needs_token(url: str) -> bool:
    """Does the exchange at `url` need a token: Academy's hosted exchange (its client forces a Globus login without
    one), or an exchange of the user's own given a scope (`HPC_BRIDGE_EXCHANGE_SCOPE`, as `exchange_scope` reads it);
    an exchange of the user's own with none set has no auth."""
    from academy.exchange.cloud.client import DEFAULT_EXCHANGE_URL

    hosted = {str(DEFAULT_EXCHANGE_URL).rstrip("/"), DEFAULT_URL.rstrip("/")}
    return url.rstrip("/") in hosted or bool(os.environ.get("HPC_BRIDGE_EXCHANGE_SCOPE", "").strip())


@contextlib.asynccontextmanager
async def one_session(ex: Any, *, open_s: float = 10.0) -> AsyncIterator[None]:
    """A read pass: the HTTP session `ex`'s mailbox reads share (`open_session`; a test's exchange may have none) is
    opened before its reads are. An exchange that does not open it within `open_s` holds the pass no longer (review
    round 2: unbounded, it was ~30 s a pass), and what fails here (no token: `NoExchangeToken`) is left for each read to
    say. The session stays open for the next pass."""
    if callable(opener := getattr(ex, "open_session", None)):
        with contextlib.suppress(Exception):
            async with asyncio.timeout(max(0.1, open_s)):
                await opener()
    yield


def exchange_scope() -> tuple[str, str] | None:
    """(the resource server, the scope) a token for the exchange is asked for: `HPC_BRIDGE_EXCHANGE_SCOPE` (an
    exchange of the user's own; its resource server is the scope URL's client id), else the hosted exchange's, from
    academy-py itself (`academy.exchange.cloud.scopes.AcademyExchangeScopes`:
    https://auth.globus.org/scopes/<its client id>/academy_exchange). None: an exchange of the user's own with no
    scope set (no auth)."""
    scope = os.environ.get("HPC_BRIDGE_EXCHANGE_SCOPE", "").strip()
    if scope:
        return scope.rstrip("/").split("/")[-2], scope
    if os.environ.get("HPC_BRIDGE_EXCHANGE_URL", "").strip() not in ("", DEFAULT_URL):
        return None
    from academy.exchange.cloud.scopes import AcademyExchangeScopes

    return str(AcademyExchangeScopes.resource_server), str(AcademyExchangeScopes.academy_exchange)


class Exchange(Protocol):
    url: str

    def adopt_token(self, tok: str, expires_at: float | None = None, *, force: bool = False) -> None:
        """This client's calls use `tok` from now on (a swarm's, from the user's confirmation), unless the one it holds
        is good for longer. `force`: `tok` whatever is held."""
        ...

    async def reconnect(self, at: float | None = None) -> None:
        """A new client in the place of one that may hear nothing any more; the calls on the old one go on. `at`: the
        time of the caller's look, one new client a look."""
        ...

    async def close(self) -> None:
        """The server is going: every client and connection closed."""
        ...

    async def call(self, counterpart: str, action: str, args: dict[str, Any], *, timeout: float) -> dict[str, Any]:
        """A counterpart's action, bounded by `timeout` (TimeoutError: no answer in time)."""
        ...

    async def new_mailbox(self, kind: str = "swarm") -> str:
        """A mailbox of its own on the exchange — a swarm's, or (`kind` job, block, campaign) a record's for its
        stewards: its id."""
        ...

    async def read_started(self, mailbox: str, keep: Callable[[dict[str, Any]], None]) -> None:
        """The "started" messages waiting in `mailbox` (and the counterparts' `sample`s and `services` beside them: a
        read takes them all), each handed to `keep` the moment it is read: a read takes a message off the exchange (by
        whichever process reads first), so a timeout or a cancel after it loses nothing."""
        ...

    async def read_events(self, mailbox: str, keep: Callable[[dict[str, Any]], None], *, budget_s: float) -> None:
        """EVERY event waiting in `mailbox` (a steward's `started`, `heartbeat`, `exit`, `ending`), each handed to
        `keep` the moment it is read, as `read_started` does. It stops when the mailbox is empty (an idle listen of
        1 s) or `budget_s` is spent — what is left waits for the next read. Raises when the read itself failed (the
        exchange unreachable, or a listen that hung past the budget): that read is no evidence of silence."""
        ...

    async def end_mailbox(self, mailbox: str) -> None:
        """A closed swarm's mailbox, terminated on the exchange (nothing if it is gone)."""
        ...


async def token_owner(app: AppCtx) -> str:
    """Whose exchange token hpc-bridge writes on a facility home, as the file beside it says (`credential.for`:
    counterpart.write_secret): the Globus identity of its login — the only one whose tokens it uses, a swarm's checked
    against it at the sign-in — and the exchange. "" when the identity cannot be read."""
    from . import login

    who = await asyncio.to_thread(login.login_identity)
    return f"{who} {exchange_of(app).url}" if who else ""


TOKEN_MARGIN_S = 3600.0   # a token that expires within this is replaced by a longer one, where this process has one


def wants_token(ex: Any, now: float) -> bool:
    """Does exchange client `ex` need a token: it holds none, or one that expires within TOKEN_MARGIN_S? A client that
    cannot say (`token_held`) is taken to need one."""
    held = getattr(ex, "token_held", None)
    if not callable(held):
        return True
    tok, exp = held()
    return not tok or (exp is not None and float(exp) - now < TOKEN_MARGIN_S)


def exchange_of(app: AppCtx) -> Any:
    """The app's exchange, connected on first use — with the newest live swarm's token, if the ledger holds one (a
    process that starts while a swarm runs: its calls to the counterparts need that swarm's token). Where this process
    holds the login's exchange token for the stewards (hpc_bridge.stewards: refreshed from the login, or handed in), the
    client takes it whenever it holds no token or one that expires within an hour: the same identity and scope as a
    swarm's, so a swarm's calls are not affected."""
    if app.exchange is None:
        app.exchange = AcademyExchange.connect()
        got = ledger_session.ledger_of(app).newest_exchange_token()
        if got is not None:
            app.exchange.adopt_token(*got)
    login_token = getattr(app.steward_local, "token", None)
    if login_token is not None and wants_token(app.exchange, time.time()):
        app.exchange.adopt_token(*login_token)
    return app.exchange


class AcademyExchange:   # pragma: no cover - the live client: exercised by the pilot, never by the hermetic tiers
    """Academy's HTTP exchange: a counterpart's action is called through a handle to its mailbox, by this process's
    one user client (its listener brings the answers back); a mailbox is read by a short listen of its own
    (`read_started`, `read_events`), all of them on one HTTP session.

    Every swarm and every client of this server shares the two, so neither is closed under another's call: one that is
    replaced (a new token's: `_follow_token`; a `reconnect`'s) takes no new calls, and is closed once its last one has
    ended (`_let_go`)."""

    def __init__(self, url: str, token: str | None) -> None:
        self.url = url
        self._token = token
        self._expires_at: float | None = None
        self._key: tuple[str, str] | None = None   # the exchange and token (its fingerprint) the next three are for
        self._factory: Any = None
        self._client: Any = None                   # the user client, made by the first call that needs one (`_user`)
        self._session: Any = None                  # the HTTP session the mailbox reads share (`_shared_session`)
        self._making: asyncio.Task[None] | None = None   # the newest try to make a client
        self._stale = False                        # `reconnect` asked for a new client, and none has been made yet
        self._rebuilt_at: float | None = None
        self._uses: collections.Counter[Any] = collections.Counter()   # calls and reads on each client and session now
        self._replaced: set[Any] = set()           # clients and sessions replaced under a call or a read
        self._makings: set[asyncio.Task[None]] = set()   # every try still out: an older token's is `_making` no more
        self._tasks: set[asyncio.Task[None]] = set()   # clients being made or closed

    @classmethod
    def connect(cls) -> AcademyExchange:
        """The client, with no token yet (a swarm's comes with its confirmation: `adopt_token`). No network."""
        return cls(os.environ.get("HPC_BRIDGE_EXCHANGE_URL", "").strip() or DEFAULT_URL, None)

    def adopt_token(self, tok: str, expires_at: float | None = None, *, force: bool = False) -> None:
        """This client's calls use `tok` from now on (a swarm's, from the user's confirmation; or the login's, for the
        stewards), unless the one held expires later: every token here is one identity's, so the longer one serves them
        all, and each change of token is a change of client. `force`: `tok` whatever is held."""
        held = self._expires_at
        if self._token and held is not None and expires_at is not None and not force \
                and held > time.time() and held >= expires_at:
            return
        self._token, self._expires_at = tok, expires_at

    def token_held(self) -> tuple[bool, float | None]:
        """(whether this client holds a token, when it expires: None unknown) — never the token itself."""
        return bool(self._token), self._expires_at

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._token}"} if self._token else {}

    def _new_factory(self) -> Any:
        """A factory for this client's exchange and token — never one that would log in: no token where one is needed
        raises NoExchangeToken before anything is built or sent (Academy's constructor would run its own login), and
        its `_auth_method` is None, so a 403's retry asks Globus for nothing and fails as the 403 it is (`guard_login`
        refuses any login all the same). What it makes listens through `guard_listen`: a cut or stalled stream must not
        silence the client's listener (#421)."""
        from academy.exchange.cloud.client import HttpExchangeFactory

        guard_login()
        guard_listen()
        if not self._token and needs_token(self.url):
            raise NoExchangeToken("no exchange token is held here: nothing was sent to the exchange")
        factory = HttpExchangeFactory(self.url, additional_headers=self._headers(), client_timeout=client_timeout())
        factory._auth_method = None
        return factory

    def _key_now(self) -> tuple[str, str]:
        """This exchange and the token held now, by a short hash: a key never holds the token."""
        return self.url, hashlib.sha256((self._token or "").encode()).hexdigest()[:12]

    def _follow_token(self) -> None:
        """The factory, client and reads' session in use are the held token's: with a new token the old ones are let go,
        and new ones made as they are needed. NoExchangeToken where a token is needed and none is held."""
        if (key := self._key_now()) == self._key:
            return
        factory = self._new_factory()
        self._let_go(self._client)
        self._let_go(self._session)
        self._key, self._factory, self._client, self._session, self._making = key, factory, None, None, None

    async def _user(self) -> Any:
        """The user client of the token held now, made if there is none."""
        self._follow_token()
        while self._client is None:
            key, making = self._key, self._make()
            await asyncio.wait({making})   # (never cancels it: a call out of time leaves it to the others)
            if making.cancelled() or key == self._key_now():
                making.result()
            self._follow_token()           # a token adopted meanwhile: a client of its own, whatever became of that one
        if self._stale:
            self._make()   # behind this call, which goes out by the client in use
        return self._client

    def _make(self) -> asyncio.Task[None]:
        """The making of a user client, one at a time: the calls that wait for it share the one try, and its failure —
        one after another, each would wait out an exchange that does not answer."""
        if self._making is None or self._making.done():
            self._making = self._start(self._new_client(self._key, self._factory))
            self._makings.add(self._making)
            self._making.add_done_callback(self._makings.discard)
        return self._making

    async def _new_client(self, key: tuple[str, str] | None, factory: Any) -> None:
        """A user client made, then put in the place of the one in use. If it cannot be made, that one stays. (`key`,
        `factory`: those of the call that asked, whatever is adopted before this runs.)"""
        try:
            client = await factory.create_user_client(start_listener=True)
        except Exception as exc:
            from academy.exception import ForbiddenError

            from .counterpart import why

            log.warning("hpc-bridge: no new client of the exchange could be made (%s)", why(exc))
            if isinstance(exc, ForbiddenError) and key == self._key_now():
                self._expires_at = 0.0   # a mailbox of its own refused is the token refused: any other replaces it
            raise
        if key != self._key:   # a token was adopted meanwhile: its calls make their own
            self._let_go(client)
            return
        self._let_go(self._client)
        self._client, self._stale = client, False

    def _start(self, work: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        """`work` as a task of its own, held until it ends (asyncio holds a task only weakly)."""
        def ended(task: asyncio.Task[None]) -> None:
            self._tasks.discard(task)
            if not task.cancelled():
                task.exception()   # read here, so asyncio does not log it as never retrieved

        task = asyncio.create_task(work)
        self._tasks.add(task)
        task.add_done_callback(ended)
        return task

    @contextlib.contextmanager
    def _using(self, it: Any) -> Iterator[None]:
        """A call or a read on client or session `it`, which stays open until this ends (`_let_go`)."""
        self._uses[it] += 1
        try:
            yield
        finally:
            self._uses[it] -= 1
            if it in self._replaced and not self._uses[it]:
                self._replaced.discard(it)
                self._let_go(it)

    def _let_go(self, it: Any) -> None:
        """A client or session replaced: closed behind the caller, now or when the last call on it ends. A client's
        answers come back through its own listener, so the calls in flight on one closed earlier would lose theirs."""
        if self._uses[it]:
            self._replaced.add(it)
            return
        del self._uses[it]
        if it is not None:
            self._start(_close_client(it))

    async def reconnect(self, at: float | None = None) -> None:
        """A new client (and listener) in the place of the one in use, whose listener may have died of a refused reopen,
        or hang on a half-open stream after a sleep: it is otherwise replaced only for a new token (swarm_nodes._renew
        asks once per unheard swarm). Nothing is torn down for it: the calls in flight end on the old client, which
        stays in use while no new one can be made, and each later call tries again (`_user`). `at`: the swarm loop's
        time of this look — a second ask in the same look is the same rebuild, so k unheard swarms rebuild once. Waits
        for the new client as long as for a counterpart's answer, no longer."""
        from .swarm_sched import CALL_TIMEOUT_S

        if at is not None and at == self._rebuilt_at:
            return
        self._rebuilt_at = at
        if self._client is None or self._key != self._key_now():
            return   # the next call makes one as it is
        self._stale = True
        await asyncio.wait({self._make()}, timeout=CALL_TIMEOUT_S)

    async def close(self) -> None:
        """The server is going: the client and the reads' session closed, and those replaced, whatever still uses them;
        each with a bound (`_close_client`). No client is made any more."""
        for making in self._makings:
            making.cancel()
        for it in {self._client, self._session, *self._replaced} - {None}:
            self._start(_close_client(it))
        self._replaced.clear()
        self._key = self._factory = self._client = self._session = self._making = None
        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def call(self, counterpart: str, action: str, args: dict[str, Any], *, timeout: float) -> dict[str, Any]:
        from academy.handle import Handle
        from academy.identifier import AgentId
        from academy.serialize import SerializationStrategy

        async with asyncio.timeout(timeout):   # the wait for a client, when one is being made, is part of it
            client = await self._user()
            with self._using(client):
                h: Any = Handle(AgentId(uid=uuid.UUID(counterpart), name=None, role="agent"), exchange=client,
                                request_serializer=SerializationStrategy.JSON)
                got = await h.action("call", action, args)
        return got if isinstance(got, dict) else {"refused": f"unexpected answer {got!r}"[:200]}

    async def new_mailbox(self, kind: str = "swarm") -> str:
        """A swarm's own mailbox, or a record's for its stewards (`kind`: job, block, campaign): an Academy registration
        with no runtime behind it — it only holds what is sent to it until it is read (`read_started`, `read_events`),
        in this process or any later one of the same identity. Named `hpcb-<kind>-<8 hex>` on the exchange."""
        from academy.agent import Agent

        class SwarmMailbox(Agent):
            pass

        class StewardMailbox(Agent):
            pass

        if kind not in ("swarm", "job", "block", "campaign"):
            raise ValueError(f"no mailbox kind {kind!r}")
        cls: Any = SwarmMailbox if kind == "swarm" else StewardMailbox
        client = await self._user()
        with self._using(client):
            reg = await client.register_agent(cls, name=f"hpcb-{kind}-{uuid.uuid4().hex[:8]}")
        return str(reg.agent_id.uid)

    def _shared_session(self) -> Any:
        """The one HTTP session every mailbox read shares, for the token held now: a TLS handshake for them all, not one
        a mailbox. It needs no user client, and opening it sends nothing. NoExchangeToken as `_follow_token`."""
        from academy.exchange.cloud.client import HttpExchangeTransport

        self._follow_token()
        if self._session is None:
            self._session = HttpExchangeTransport.create_session(self._factory._info)
        return self._session

    async def open_session(self) -> Any:
        """`_shared_session`, for a read pass to open it once before its reads (`one_session`)."""
        return self._shared_session()

    @contextlib.asynccontextmanager
    async def _listen(self, mailbox: str) -> AsyncIterator[AsyncIterator[Any]]:
        """A short listen on `mailbox`, by a transport of its own on the shared session: its messages, then TimeoutError
        once it has been empty for 1 s. One that stops earlier closes its stream here, and the connection with it: left
        open on the shared session, the exchange would go on putting the mailbox's messages into it, unread."""
        from academy.exchange.cloud.client import HttpExchangeTransport
        from academy.identifier import AgentId

        class Reading(HttpExchangeTransport):
            @contextlib.asynccontextmanager
            async def _request_with_retry_and_refresh(self, method: str, url: str, **kw: Any) -> AsyncIterator[Any]:
                async with super()._request_with_retry_and_refresh(method, url, **kw) as response:
                    with contextlib.closing(response):   # Academy never closes one whose reader stopped
                        yield response

        session = self._shared_session()
        box: Any = AgentId(uid=uuid.UUID(mailbox), name=None, role="agent")
        transport = Reading(box, session, self._factory._info, None)
        with self._using(session):
            try:
                async with contextlib.aclosing(transport.listen(timeout=1.0)) as stream:
                    yield stream
            finally:
                if transport._session is not session:   # its retry after a 403 opened one of its own
                    await transport.close()

    async def read_started(self, mailbox: str, keep: Callable[[dict[str, Any]], None]) -> None:
        """The counterparts' "started" messages waiting in `mailbox`, and their `sample`s and `services` (which share
        the mailbox): a short listen on it (`_listen`), each message read once and handed to `keep` at once — the ledger
        then holds it (swarm_nodes._hear_started, `_box_keep`: what is taken here is kept, never lost to this read)."""
        with contextlib.suppress(TimeoutError):   # idle for 1 s: the mailbox is empty
            async with self._listen(mailbox) as messages:
                async for m in messages:
                    for a in _events(m):
                        if a.get("kind") in ("started", "sample", "services"):
                            keep(a)

    async def read_events(self, mailbox: str, keep: Callable[[dict[str, Any]], None], *, budget_s: float) -> None:
        """Every event waiting in a record's mailbox (the stewards'), handed to `keep` the moment it is read: a short
        listen, as `read_started`, which ends when the mailbox is empty (idle 1 s) or the budget is spent between two
        messages. A listen that hangs is cut 2 s past the budget, and that read FAILED (TimeoutError): no evidence of
        silence."""
        end = time.monotonic() + budget_s
        async with asyncio.timeout(budget_s + 2.0):   # its expiry raises TimeoutError out of this block: failed
            with contextlib.suppress(TimeoutError):   # idle for 1 s: the mailbox is empty
                async with self._listen(mailbox) as messages:
                    async for m in messages:
                        for a in _events(m):
                            keep(a)
                        if time.monotonic() >= end:
                            break

    async def end_mailbox(self, mailbox: str) -> None:
        """A closed swarm's mailbox terminated, by the user's client (Academy's terminate: nothing if it is gone)."""
        from academy.identifier import AgentId

        box: Any = AgentId(uid=uuid.UUID(mailbox), name=None, role="agent")
        client = await self._user()
        with self._using(client):
            await client.terminate(box)


def _events(m: Any) -> list[dict[str, Any]]:   # pragma: no cover - the live client's: tests/test_exchange_cut.py
    """The JSON events one message off a mailbox carries: an `ActionRequest(action="event")`'s arguments (the
    counterpart's `push_event`), as the transport leaves it (a model, or its dict)."""
    from academy.message import ActionRequest

    body = getattr(m, "body", None)
    if isinstance(body, dict) and body.get("kind") == "action-request":   # as the transport leaves it
        body = ActionRequest.model_validate(body)
    if not (isinstance(body, ActionRequest) and body.action == "event"):
        return []
    return [a for a in body.get_args() if isinstance(a, dict)]


async def _close_client(client: Any) -> None:
    """A client closed (or a session of the reads'), with a bound, like every call to a counterpart
    (swarm_sched.CALL_TIMEOUT_S) — the exchange is likely unreachable when its client is replaced — and its aiohttp
    session closed even when Academy's close raises or runs out of time (it terminates the client's mailbox first; one
    left on the exchange is harmless)."""
    from .swarm_sched import CALL_TIMEOUT_S

    try:
        async with asyncio.timeout(CALL_TIMEOUT_S):
            await client.close()
    except Exception:  # noqa: BLE001 - closing what is being replaced: its session is closed below all the same
        pass
    session = getattr(getattr(client, "_transport", None), "_session", None)
    if session is not None and not session.closed:
        await session.close()
