"""The exchange: how hpc-bridge reaches the counterparts of a swarm's job (swarm phase 3; vault `Planned/Agent
swarms.md` §3, §10).

What it is: the counterparts on the compute nodes and hpc-bridge on the laptop never connect to each other; both talk
to an Academy exchange over HTTPS. hpc-bridge calls a counterpart's actions there (bounded: every call has a timeout,
because a dead counterpart never answers) and reads the events the counterparts pushed to the swarm's own collector
mailbox. Everything goes as JSON (A1): a pickled call is refused before it is read.

`Exchange` is the whole of what hpc_bridge.swarm_nodes uses; the tests give the server their own (tests/swarm_world.py).
`AcademyExchange` is the real one: the hosted exchange (`HPC_BRIDGE_EXCHANGE_URL`, else Academy's), signed in with a
token for the exchange's scope (`HPC_BRIDGE_EXCHANGE_SCOPE`). `token()` mints a fresh one — it lives 48 h, and a swarm
at most 47 (swarm.MAX_DEADLINE_H), so the token written at a swarm's submit outlives the swarm and nothing rotates —
and this client's own calls use it from then on. It is not exercised by the hermetic tiers: the pilot checks it live.
"""
from __future__ import annotations

import asyncio
import os
import uuid
from typing import Any, Protocol

from .context import AppCtx

DEFAULT_URL = "https://exchange.academy-agents.org/v1"


class ExchangeUnavailable(RuntimeError):
    """No exchange can be reached from here (the client is missing, or no token for the exchange's scope)."""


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
    """The app's exchange, connected on first use."""
    if app.exchange is None:
        app.exchange = AcademyExchange.connect()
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

    @classmethod
    def connect(cls) -> AcademyExchange:
        try:
            import academy  # noqa: F401
        except ImportError as exc:
            raise ExchangeUnavailable("the Academy client (academy-py) is not installed in hpc-bridge's environment: "
                                      "a swarm's nodes cannot be reached") from exc
        return cls(os.environ.get("HPC_BRIDGE_EXCHANGE_URL", "").strip() or DEFAULT_URL, _exchange_token())

    def token(self) -> str | None:
        """A token minted now (48 h from here): the one a swarm's counterparts are given at its submit; this client's
        own calls switch to it too (`_user`)."""
        self._token, self._expires_at = _exchange_auth(fresh=True)
        return self._token

    def token_expiry(self) -> float | None:
        """When the token `token()` last minted expires (epoch seconds; None: not known). The submit refuses a swarm
        whose deadline it would not reach."""
        return self._expires_at

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._token}"} if self._token else {}

    async def _user(self) -> Any:
        from academy.exchange.cloud.client import HttpExchangeFactory

        if self._client is None or self._client_token != self._token:   # a new token: a client that sends it
            old = self._client
            self._factory = HttpExchangeFactory(self.url, additional_headers=self._headers())
            self._client = await self._factory.create_user_client(start_listener=True)
            self._client_token = self._token
            if old is not None:     # the old client's listener closed, never left running on the old token
                try:
                    await old.close()
                except Exception:  # noqa: BLE001 - closing what is being replaced: nothing more to do
                    pass
        return self._client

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
        h: Any = Handle(AgentId(uid=uuid.UUID(counterpart)), exchange=client,
                        request_serializer=SerializationStrategy.JSON)
        got = await asyncio.wait_for(h.action("call", action, args), timeout)
        return got if isinstance(got, dict) else {"refused": f"unexpected answer {got!r}"[:200]}

    async def drain(self, mailbox: str) -> list[dict[str, Any]]:
        out = self._boxes.get(mailbox, [])
        self._boxes[mailbox] = []
        return out


def _exchange_token() -> str | None:   # pragma: no cover - needs the user's Globus sign-in
    return _exchange_auth()[0]


def _exchange_auth(fresh: bool = False) -> tuple[str | None, float | None]:   # pragma: no cover - a Globus sign-in
    """(a token for the exchange's scope from hpc-bridge's own Globus login, when it expires); `fresh`: minted now (a
    refresh), so it lives its full 48 h. (None, None) only for an exchange of the user's own (HPC_BRIDGE_EXCHANGE_URL)
    with no scope set."""
    scope = os.environ.get("HPC_BRIDGE_EXCHANGE_SCOPE", "").strip()
    if not scope:
        if os.environ.get("HPC_BRIDGE_EXCHANGE_URL", "").strip():
            return None, None
        raise ExchangeUnavailable("no scope is set for the exchange (HPC_BRIDGE_EXCHANGE_SCOPE): hpc-bridge cannot "
                                  "sign in to it")
    try:
        from .login import _default_app_factory

        # the scope's resource server: https://auth.globus.org/scopes/<resource server>/<name>
        rs = os.environ.get("HPC_BRIDGE_EXCHANGE_RESOURCE_SERVER", "").strip() or scope.rstrip("/").split("/")[-2]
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
