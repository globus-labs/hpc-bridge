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
counterparts and to this client (`adopt_token`). It lives 48 h, a swarm at most 47 (swarm.MAX_DEADLINE_H): nothing
rotates. An exchange of the user's own with no scope set needs no token. Whether the hosted exchange accepts a token
issued to hpc-bridge's client (the Compute SDK's) is a live check; its server code checks only the token's audience.
The pilot checks it live; tests/test_exchange_cut.py runs it against Academy's own exchange server on 127.0.0.1 (a
listen stream cut mid-body: `counterpart.guard_listen`, academy#421's stopgap).
"""
from __future__ import annotations

import asyncio
import os
import time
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

    async def new_mailbox(self, kind: str = "swarm") -> str:
        """A mailbox of its own on the exchange — a swarm's, or (`kind` job, block, campaign) a record's for its
        stewards: its id."""
        ...

    async def read_started(self, mailbox: str, keep: Callable[[dict[str, Any]], None]) -> None:
        """The "started" messages waiting in `mailbox`, each handed to `keep` the moment it is read: a read takes a
        message off the exchange (by whichever process reads first), so a timeout or a cancel after it loses
        nothing."""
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
        from . import batch

        app.exchange = AcademyExchange.connect()
        got = batch.ledger_of(app).newest_exchange_token()
        if got is not None:
            app.exchange.adopt_token(*got)
    login_token = getattr(app.steward_local, "token", None)
    if login_token is not None and wants_token(app.exchange, time.time()):
        app.exchange.adopt_token(*login_token)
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
        """This client's calls use `tok` from now on (a swarm's, from the user's confirmation; or the login's, for the
        stewards)."""
        self._token, self._expires_at = tok, expires_at

    def token_held(self) -> tuple[bool, float | None]:
        """(whether this client holds a token, when it expires: None unknown) — never the token itself."""
        return bool(self._token), self._expires_at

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
        reg = await (await self._user()).register_agent(cls, name=f"hpcb-{kind}-{uuid.uuid4().hex[:8]}")
        return str(reg.agent_id.uid)

    async def read_started(self, mailbox: str, keep: Callable[[dict[str, Any]], None]) -> None:
        """The counterparts' "started" messages waiting in `mailbox`: a short listen on it (a transport of its own,
        bound to it, through the guarded listen), each message read once and handed to `keep` at once — the ledger
        then holds it (swarm_nodes._hear_started)."""
        from academy.identifier import AgentId

        await self._user()   # the factory, with the swarm's token
        box: Any = AgentId(uid=uuid.UUID(mailbox), name=None, role="agent")
        transport = await self._factory._create_transport(mailbox_id=box)
        try:
            async for m in transport.listen(timeout=1.0):
                for a in _events(m):
                    if a.get("kind") == "started":
                        keep(a)
        except TimeoutError:
            pass
        finally:
            await transport.close()

    async def read_events(self, mailbox: str, keep: Callable[[dict[str, Any]], None], *, budget_s: float) -> None:
        """Every event waiting in a record's mailbox (the stewards'), handed to `keep` the moment it is read: a short
        listen on a transport of its own, as `read_started`, which ends when the mailbox is empty (idle 1 s) or the
        budget is spent between two messages. A listen that hangs is cut 2 s past the budget, and that read FAILED
        (TimeoutError): no evidence of silence."""
        from academy.identifier import AgentId

        await self._user()   # the factory, with this client's token
        box: Any = AgentId(uid=uuid.UUID(mailbox), name=None, role="agent")
        transport = await self._factory._create_transport(mailbox_id=box)
        end = time.monotonic() + budget_s
        try:
            async with asyncio.timeout(budget_s + 2.0):   # its expiry raises TimeoutError out of this block: failed
                try:
                    async for m in transport.listen(timeout=1.0):
                        for a in _events(m):
                            keep(a)
                        if time.monotonic() >= end:
                            break
                except TimeoutError:
                    pass   # idle for 1 s: the mailbox is empty
        finally:
            await transport.close()

    async def end_mailbox(self, mailbox: str) -> None:
        """A closed swarm's mailbox terminated, by the user's client (Academy's terminate: nothing if it is gone)."""
        from academy.identifier import AgentId

        box: Any = AgentId(uid=uuid.UUID(mailbox), name=None, role="agent")
        await (await self._user()).terminate(box)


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
