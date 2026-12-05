"""The exchange: how hpc-bridge reaches the counterparts of a swarm's job (swarm phase 3; vault `Planned/Agent
swarms.md` §3, §10).

What it is: the counterparts on the compute nodes and hpc-bridge on the laptop never connect to each other; both talk
to an Academy exchange over HTTPS. hpc-bridge calls a counterpart's actions there (bounded: every call has a timeout,
because a dead counterpart never answers). Each counterpart pushes ONE message, at its start: its id, to the swarm's own
mailbox (`new_mailbox`, made at the submit). That mailbox lives on the exchange, not in a process: messages wait there
until read, and any process of the user's Globus identity reads them (`read_started`) — after a restart or a takeover.
Everything else hpc-bridge hears of the counterparts is in their answers (a renewal's, a command's). Everything goes as
JSON (A1): a pickled call is refused before it is read.

`Exchange` is the whole of what hpc_bridge.swarm_sched and swarm_nodes use; the tests give the server their own
(tests/swarm_world.py).
`AcademyExchange` is the real one (academy-py, a required dependency: the user's ruling of 2026-12-02): the hosted
exchange (`HPC_BRIDGE_EXCHANGE_URL`, else Academy's). Its token is a swarm's: the user's `hpc-bridge confirm` sign-in
asks for the exchange's scope too (`exchange_scope()`: academy-py's own `AcademyExchangeScopes` for the hosted
exchange), and the token it gives is kept with the confirmation for the swarm's life; the submit hands it to the
counterparts and to this client (`adopt_token`). It lives 48 h, a swarm at most 47 (swarm.MAX_DEADLINE_H): nothing
rotates. An exchange of the user's own with no scope set needs no token. Whether the hosted exchange accepts a token
issued to hpc-bridge's client (the Compute SDK's) is a live check; its server code checks only the token's audience.
The pilot checks it live; tests/test_exchange_cut.py runs it against Academy's own exchange server on 127.0.0.1 (a
listen stream cut mid-body: `counterpart.guard_listen`, academy#421's stopgap).
"""
from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import Callable
from typing import Any, Protocol

from .context import AppCtx

DEFAULT_URL = "https://exchange.academy-agents.org/v1"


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

    def adopt_token(self, tok: str, expires_at: float | None = None) -> None:
        """This client's calls use `tok` from now on (a swarm's, from the user's confirmation)."""
        ...

    async def call(self, counterpart: str, action: str, args: dict[str, Any], *, timeout: float) -> dict[str, Any]:
        """A counterpart's action, bounded by `timeout` (TimeoutError: no answer in time)."""
        ...

    async def new_mailbox(self) -> str:
        """A swarm's own mailbox on the exchange: its id."""
        ...

    async def read_started(self, mailbox: str, keep: Callable[[dict[str, Any]], None]) -> None:
        """The "started" messages waiting in `mailbox`, each handed to `keep` the moment it is read: a read takes a
        message off the exchange (by whichever process reads first), so a timeout or a cancel after it loses
        nothing."""
        ...

    async def end_mailbox(self, mailbox: str) -> None:
        """A closed swarm's mailbox, terminated on the exchange (nothing if it is gone)."""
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
    """Academy's HTTP exchange: a counterpart's action is called through a handle to its mailbox, by this process's
    one user client (its listener brings the answers back); a swarm's mailbox is read by a short listen
    (`read_started`)."""

    def __init__(self, url: str, token: str | None) -> None:
        self.url = url
        self._token = token
        self._factory: Any = None
        self._client: Any = None
        self._client_token: str | None = None
        self._expires_at: float | None = None
        self._building = asyncio.Lock()   # one client at a time: concurrent calls share the one being built
        self._rebuilt_at: float | None = None

    @classmethod
    def connect(cls) -> AcademyExchange:
        """The client, with no token yet (a swarm's comes with its confirmation: `adopt_token`). No network."""
        return cls(os.environ.get("HPC_BRIDGE_EXCHANGE_URL", "").strip() or DEFAULT_URL, None)

    def adopt_token(self, tok: str, expires_at: float | None = None) -> None:
        """This client's calls use `tok` from now on (a swarm's, from the user's confirmation)."""
        self._token, self._expires_at = tok, expires_at

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._token}"} if self._token else {}

    async def _user(self) -> Any:
        from academy.exchange.cloud.client import HttpExchangeFactory

        from .counterpart import client_timeout, guard_listen

        guard_listen()   # a cut or stalled listen stream must not silence this client's listener (#421)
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

    async def call(self, counterpart: str, action: str, args: dict[str, Any], *, timeout: float) -> dict[str, Any]:
        from academy.handle import Handle
        from academy.identifier import AgentId
        from academy.serialize import SerializationStrategy

        client = await self._user()
        h: Any = Handle(AgentId(uid=uuid.UUID(counterpart), name=None, role="agent"), exchange=client,
                        request_serializer=SerializationStrategy.JSON)
        got = await asyncio.wait_for(h.action("call", action, args), timeout)
        return got if isinstance(got, dict) else {"refused": f"unexpected answer {got!r}"[:200]}

    async def new_mailbox(self) -> str:
        """A swarm's own mailbox: an Academy registration with no runtime behind it — it only holds what the
        counterparts send it until `read_started` reads it, in this process or any later one of the same identity."""
        from academy.agent import Agent

        class SwarmMailbox(Agent):
            pass

        reg = await (await self._user()).register_agent(SwarmMailbox, name=f"hpcb-swarm-{uuid.uuid4().hex[:8]}")
        return str(reg.agent_id.uid)

    async def read_started(self, mailbox: str, keep: Callable[[dict[str, Any]], None]) -> None:
        """The counterparts' "started" messages waiting in `mailbox`: a short listen on it (a transport of its own,
        bound to it, through the guarded listen), each message read once and handed to `keep` at once — the ledger
        then holds it (swarm_nodes._hear_started)."""
        from academy.identifier import AgentId
        from academy.message import ActionRequest

        await self._user()   # the factory, with the swarm's token
        box: Any = AgentId(uid=uuid.UUID(mailbox), name=None, role="agent")
        transport = await self._factory._create_transport(mailbox_id=box)
        try:
            async for m in transport.listen(timeout=1.0):
                body = getattr(m, "body", None)
                if isinstance(body, dict) and body.get("kind") == "action-request":   # as the transport leaves it
                    body = ActionRequest.model_validate(body)
                if isinstance(body, ActionRequest) and body.action == "event":
                    for a in body.get_args():
                        if isinstance(a, dict) and a.get("kind") == "started":
                            keep(a)
        except TimeoutError:
            pass
        finally:
            await transport.close()

    async def end_mailbox(self, mailbox: str) -> None:
        """A closed swarm's mailbox terminated, by the user's client (Academy's terminate: nothing if it is gone)."""
        from academy.identifier import AgentId

        box: Any = AgentId(uid=uuid.UUID(mailbox), name=None, role="agent")
        await (await self._user()).terminate(box)


async def _close_client(client: Any) -> None:
    """A replaced client, closed without holding up the caller (the swarm loop's look): bounded like every call to a
    counterpart (swarm_sched.CALL_TIMEOUT_S) — the exchange is likely unreachable when its client is replaced — and its
    aiohttp session closed even when Academy's close raises or runs out of time (it terminates the client's mailbox
    first; one left on the exchange is harmless)."""
    from .swarm_sched import CALL_TIMEOUT_S

    try:
        await asyncio.wait_for(client.close(), CALL_TIMEOUT_S)
    except Exception:  # noqa: BLE001 - closing what is being replaced: its session is closed below all the same
        pass
    session = getattr(getattr(client, "_transport", None), "_session", None)
    if session is not None and not session.closed:
        await session.close()
