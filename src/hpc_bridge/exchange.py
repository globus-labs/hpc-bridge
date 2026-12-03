"""The exchange: how hpc-bridge reaches the counterparts of a swarm's job (swarm phase 3; vault `Planned/Agent
swarms.md` §3, §10).

What it is: the counterparts on the compute nodes and hpc-bridge on the laptop never connect to each other; both talk
to an Academy exchange over HTTPS. hpc-bridge calls a counterpart's actions there (bounded: every call has a timeout,
because a dead counterpart never answers) and reads the events the counterparts pushed to the swarm's own collector
mailbox. Everything goes as JSON (A1): a pickled call is refused before it is read.

`Exchange` is the whole of what hpc_bridge.swarm_nodes uses; the tests give the server their own (tests/swarm_world.py).
`AcademyExchange` is the real one (academy-py, a required dependency: the user's ruling of 2026-12-02): the hosted
exchange (`HPC_BRIDGE_EXCHANGE_URL`, else Academy's). Its token is a swarm's: the user's `hpc-bridge confirm` sign-in
asks for the exchange's scope too (`exchange_scope()`: academy-py's own `AcademyExchangeScopes` for the hosted
exchange), and the token it gives is kept with the confirmation for the swarm's life; the submit hands it to the
counterparts and to this client (`adopt_token`). It lives 48 h, a swarm at most 47 (swarm.MAX_DEADLINE_H): nothing
rotates. `token()` is the fallback — hpc-bridge's own login, consented to the scope once by hand. Whether the hosted
exchange accepts a token issued to hpc-bridge's client (the Compute SDK's) is a live check; its server code checks only
the token's audience. The pilot checks it live; tests/test_exchange_cut.py runs it against Academy's own exchange
server on 127.0.0.1 (a listen stream cut mid-body: `counterpart.guard_listen`, academy#421's stopgap).
"""
from __future__ import annotations

import asyncio
import os
import uuid
from typing import Any, Protocol

from .context import AppCtx

DEFAULT_URL = "https://exchange.academy-agents.org/v1"


class ExchangeUnavailable(RuntimeError):
    """No exchange can be reached from here (no token for the exchange's scope)."""


def exchange_scope() -> tuple[str, str] | None:
    """(the resource server, the scope) a token for the exchange is asked for: `HPC_BRIDGE_EXCHANGE_SCOPE` (an
    exchange of the user's own; its resource server from `HPC_BRIDGE_EXCHANGE_RESOURCE_SERVER` or the scope's URL),
    else the hosted exchange's, from academy-py itself (`academy.exchange.cloud.scopes.AcademyExchangeScopes`:
    https://auth.globus.org/scopes/<its client id>/academy_exchange). None: an exchange of the user's own with no
    scope set (no auth)."""
    scope = os.environ.get("HPC_BRIDGE_EXCHANGE_SCOPE", "").strip()
    if scope:
        rs = os.environ.get("HPC_BRIDGE_EXCHANGE_RESOURCE_SERVER", "").strip() or scope.rstrip("/").split("/")[-2]
        return rs, scope
    if os.environ.get("HPC_BRIDGE_EXCHANGE_URL", "").strip() not in ("", DEFAULT_URL):
        return None
    from academy.exchange.cloud.scopes import AcademyExchangeScopes

    return str(AcademyExchangeScopes.resource_server), str(AcademyExchangeScopes.academy_exchange)


class Exchange(Protocol):
    url: str

    def new_mailbox(self) -> Any:
        """A collector mailbox of ours (one per swarm): its id, a string (or an awaitable of it)."""
        ...

    def token(self) -> Any:
        """The bearer token the counterparts' credential file holds (or an awaitable of it); None: no auth."""
        ...

    async def call(self, counterpart: str, action: str, args: dict[str, Any], *, timeout: float) -> dict[str, Any]:
        """A counterpart's action, bounded by `timeout` (TimeoutError: no answer in time)."""
        ...

    async def drain(self, mailbox: str) -> list[dict[str, Any]]:
        """The events pushed to `mailbox` since its last drain."""
        ...


def exchange_of(app: AppCtx) -> Any:
    """The app's exchange, connected on first use — with the newest live swarm's token, if the ledger holds one (a
    process that starts while a swarm runs: its calls to the counterparts need that swarm's token)."""
    if app.exchange is None:
        from . import batch

        app.exchange = AcademyExchange.connect()
        got = batch.ledger_of(app).newest_exchange_token()
        if got is not None:
            app.exchange.adopt_token(*got)
    return app.exchange


class AcademyExchange:   # pragma: no cover - the live client: exercised by the pilot, never by the hermetic tiers
    """Academy's HTTP exchange: our collector mailboxes are agents of ours run in this process, each keeping the
    events pushed to it; a counterpart's action is called through a handle to its mailbox."""

    def __init__(self, url: str, token: str | None) -> None:
        self.url = url
        self._token = token
        self._boxes: dict[str, list[dict[str, Any]]] = {}
        self._factory: Any = None
        self._client: Any = None
        self._client_token: str | None = None
        self._expires_at: float | None = None
        self._runtimes: list[Any] = []
        self._building = asyncio.Lock()   # one client at a time: concurrent calls share the one being built
        self._rebuilt_at: float | None = None

    @classmethod
    def connect(cls) -> AcademyExchange:
        """The client, with no token yet (a swarm's comes with its confirmation: `adopt_token`). No network."""
        return cls(os.environ.get("HPC_BRIDGE_EXCHANGE_URL", "").strip() or DEFAULT_URL, None)

    def adopt_token(self, tok: str, expires_at: float | None = None) -> None:
        """This client's calls use `tok` from now on (a swarm's, from the user's confirmation)."""
        self._token, self._expires_at = tok, expires_at

    def token(self) -> str | None:
        """The fallback: a token minted now (48 h from here) from hpc-bridge's own login, when it was consented to the
        exchange's scope by hand (the runbook's consent_exchange.py); None when it holds none. This client's own calls
        switch to it too (`_user`)."""
        try:
            self._token, self._expires_at = _exchange_auth(fresh=True)
        except ExchangeUnavailable:
            return None
        return self._token

    def token_expiry(self) -> float | None:
        """When the token `token()` last minted expires (epoch seconds; None: not known). The submit refuses a swarm
        whose deadline it would not reach."""
        return self._expires_at

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._token}"} if self._token else {}

    async def _user(self) -> Any:
        from academy.exchange.cloud.client import HttpExchangeFactory

        from .counterpart import client_timeout, guard_listen

        guard_listen()   # a cut or stalled listen stream must not silence this client, nor its collectors (#421)
        async with self._building:   # a renew round's gathered calls share ONE new client, never one each
            if self._client is None or self._client_token != self._token:   # a new token: a client that sends it
                old = self._client
                self._factory = HttpExchangeFactory(self.url, additional_headers=self._headers(),
                                                    client_timeout=client_timeout())
                self._client = await self._factory.create_user_client(start_listener=True)
                self._client_token = self._token
                if old is not None:     # the old client's listener closed, never left running on the old token
                    await _close_client(old)
            return self._client

    async def reconnect(self, at: float | None = None) -> None:
        """A new client (and listener) on the next call: one whose listener died of a refused reopen, or hangs on a
        half-open stream after a sleep, is otherwise rebuilt only for a new token (swarm_nodes._renew asks once per
        unheard swarm). `at`: the swarm loop's time of this look — a second ask in the same look is the same rebuild,
        so k unheard swarms rebuild once. The old client is closed with a bound (`_close_client`)."""
        if at is not None and at == self._rebuilt_at:
            return
        self._rebuilt_at = at
        async with self._building:
            old, self._client = self._client, None
        if old is not None:
            await _close_client(old)

    async def new_mailbox(self) -> str:
        from academy.agent import Agent, action
        from academy.runtime import Runtime, RuntimeConfig
        from academy.serialize import SerializationStrategy

        boxes = self._boxes

        class Collector(Agent):
            @action
            async def event(self, ev: dict[str, Any]) -> bool:
                if isinstance(ev, dict):
                    boxes.setdefault(str(self.agent_id.uid), []).append(ev)
                return True

        client = await self._user()
        reg = await client.register_agent(Collector, name=f"hpcb-collector-{uuid.uuid4().hex[:8]}")
        json_only = SerializationStrategy.JSON
        rt = Runtime(Collector(), exchange_factory=self._factory, registration=reg,
                     config=RuntimeConfig(allowed_deserializers={json_only}, default_serializer=json_only))
        self._runtimes.append(asyncio.ensure_future(rt.run_until_complete()))
        box = str(reg.agent_id.uid)
        boxes.setdefault(box, [])
        return box

    async def call(self, counterpart: str, action: str, args: dict[str, Any], *, timeout: float) -> dict[str, Any]:
        from academy.handle import Handle
        from academy.identifier import AgentId
        from academy.serialize import SerializationStrategy

        client = await self._user()
        h: Any = Handle(AgentId(uid=uuid.UUID(counterpart), name=None, role="agent"), exchange=client,
                        request_serializer=SerializationStrategy.JSON)
        got = await asyncio.wait_for(h.action("call", action, args), timeout)
        return got if isinstance(got, dict) else {"refused": f"unexpected answer {got!r}"[:200]}

    async def drain(self, mailbox: str) -> list[dict[str, Any]]:
        out = self._boxes.get(mailbox, [])
        self._boxes[mailbox] = []
        return out


async def _close_client(client: Any) -> None:
    """A replaced client, closed without holding up the caller (the swarm loop's look): bounded like every call to a
    counterpart (swarm_nodes.CALL_TIMEOUT_S) — the exchange is likely unreachable when its client is replaced — and its
    aiohttp session closed even when Academy's close raises or runs out of time (it terminates the client's mailbox
    first; one left on the exchange is harmless)."""
    from .swarm_nodes import CALL_TIMEOUT_S

    try:
        await asyncio.wait_for(client.close(), CALL_TIMEOUT_S)
    except Exception:  # noqa: BLE001 - closing what is being replaced: its session is closed below all the same
        pass
    session = getattr(getattr(client, "_transport", None), "_session", None)
    if session is not None and not session.closed:
        await session.close()


def _exchange_auth(fresh: bool = False) -> tuple[str | None, float | None]:   # pragma: no cover - a Globus sign-in
    """(a token for the exchange's scope from hpc-bridge's own Globus login, when it expires); `fresh`: minted now (a
    refresh), so it lives its full 48 h. (None, None) for an exchange of the user's own with no scope set (no auth).
    ExchangeUnavailable when the login holds none (it was never consented to the scope)."""
    got = exchange_scope()
    if got is None:
        return None, None
    rs, scope = got
    try:
        from .login import _default_app_factory

        app = _default_app_factory(None)
        app.add_scope_requirements({rs: [scope]})
        authorizer = app.get_authorizer(rs)
        if fresh and hasattr(authorizer, "handle_missing_authorization"):
            authorizer.handle_missing_authorization()   # a refresh: a new access token, its 48 h from now
        tok = str(authorizer.get_authorization_header()).removeprefix("Bearer ").strip() or None
        exp = getattr(authorizer, "expires_at", None)   # a renewing authorizer's, in epoch seconds
        return tok, (float(exp) if exp is not None else None)
    except Exception as exc:
        raise ExchangeUnavailable(f"no token for the exchange: {type(exc).__name__}: {exc}"[:300]) from exc
