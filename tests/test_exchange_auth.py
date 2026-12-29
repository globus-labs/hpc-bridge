"""Academy's own Globus login never runs in hpc-bridge's server (the telemetry default's review, blocker B1).

academy-py 1.0.0's HttpExchangeFactory forces `auth_method="globus"` for the hosted exchange. A factory built there
with no Authorization header, and every transport's retry after a 403, then call `get_auth_headers("globus")`:
Academy's command-line login, whose URL goes to stdout — the MCP server's JSON-RPC channel — and whose `click.prompt`
blocks on stdin, on the event loop. With telemetry on by default the server reads every live record's mailbox once a
minute, unattended, so this path was one missing token (or one revoked token) away.

What is pinned, against the REAL client (hpc_bridge.exchange.AcademyExchange, Academy's own factory and transport —
the FakeExchange of the other tiers skips auth altogether), with every way into an interactive login made to fail the
test (`no_academy_login`):
(0) the fixture catches it: Academy as shipped does log in for the hosted exchange with no token;
(1) no token for an exchange that needs one: no client is built and nothing is sent (`NoExchangeToken`);
(2) `exchange.guard_login`: Academy's `get_auth_headers` refuses any login in this process (`LoginRefused`);
(3) every factory hpc-bridge builds carries `_auth_method = None`;
(4) a 403 from the hosted exchange (Academy's own server on 127.0.0.1, standing in for it: Academy's client forces its
    login for it as for the real one) fails as a 403 — with Academy's own `get_auth_headers` back in place, so the
    guard is not what saves it;
(5) the server's reads through the real client — `stewards.read`, `stewards.ask`, `telemetry.read_once`,
    `stewards.close_ended` — with no token: none is tried, the read says "no exchange token", no login;
(6) the same reads with a token the exchange refuses: the 403 is said, no login.
And which token the one client holds, when every swarm and every client of the server brings its own:
(7) the one that expires later stays (each change is a new client), unless it is gone, unknown, or the caller's to force;
(8) one the exchange refused gives way to any other.
Nothing reaches a network: (1), (2), (3), (5) and (7) send nothing; (4), (6) and (8) reach 127.0.0.1 only.
"""
from __future__ import annotations

import asyncio
import time
import uuid

import pytest
from aiohttp import web

from hpc_bridge import exchange, login, stewards, telemetry
from hpc_bridge.ledger import Ledger, Owner
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from tests.fakes import FakeFacility
from tests.test_exchange_cut import CuttingExchange

HOUR = 3600.0


@pytest.fixture
def no_academy_login(monkeypatch, tmp_path):
    """Every way into Academy's (and the Globus SDK's) interactive login fails the test, and is recorded: Academy's
    app builders and token storage, its login flow manager's URL print and code prompt, the SDK's command-line flow,
    `click.prompt` and `input`. Academy's home is a temporary directory, so nothing could be written under ~."""
    import builtins

    import academy.exchange.cloud.login as academy_login
    import click
    from globus_sdk.login_flows import CommandLineLoginFlowManager

    tried: list[str] = []

    def fail(name):
        def f(*_a, **_k):
            tried.append(name)
            raise AssertionError(f"{name} ran: an interactive login was reached")
        return f

    monkeypatch.setenv("ACADEMY_HOME", str(tmp_path / "academy-home"))
    for name in ("get_globus_app", "get_user_app", "get_client_app", "get_token_storage"):
        monkeypatch.setattr(academy_login, name, fail(name))
    monkeypatch.setattr(academy_login._CustomLoginFlowManager, "print_authorize_url", fail("print_authorize_url"))
    monkeypatch.setattr(academy_login._CustomLoginFlowManager, "prompt_for_code", fail("prompt_for_code"))
    monkeypatch.setattr(CommandLineLoginFlowManager, "run_login_flow", fail("run_login_flow"))
    monkeypatch.setattr(click, "prompt", fail("click.prompt"))
    monkeypatch.setattr(builtins, "input", fail("input"))
    monkeypatch.delenv("HPC_BRIDGE_EXCHANGE_URL", raising=False)   # the hosted exchange: a scope applies
    monkeypatch.delenv("HPC_BRIDGE_EXCHANGE_SCOPE", raising=False)
    return tried


@pytest.fixture
def academy_as_shipped(monkeypatch):
    """Academy's own `get_auth_headers` back in place for the test (exchange.guard_login replaces it for the whole
    process), and the guard not put back meanwhile: what saves a path then is hpc-bridge's factory, not the guard."""
    import academy.exchange.cloud.client as client
    import academy.exchange.cloud.login as academy_login

    exchange.guard_login()
    original = client.get_auth_headers.hpcb_original
    monkeypatch.setattr(client, "get_auth_headers", original)
    monkeypatch.setattr(academy_login, "get_auth_headers", original)
    monkeypatch.setattr(exchange, "guard_login", lambda: None)


class RefusingExchange(CuttingExchange):
    """Academy's own exchange server on 127.0.0.1, answering every request 403 "Token expired or revoked." (the
    hosted exchange's answer for an expired or revoked token), and counting them."""

    def __init__(self) -> None:
        super().__init__()
        self.refused = 0

    def middlewares(self) -> tuple[list, list]:
        @web.middleware
        async def refuse(request: web.Request, handler):
            self.refused += 1
            return web.Response(status=403, text="Token expired or revoked.")

        return [refuse], []


@pytest.fixture
async def hosted_403(monkeypatch):
    """A local stand-in for the hosted exchange that refuses every token: Academy's client takes its URL for the hosted
    one (its DEFAULT_EXCHANGE_URL), so it forces its Globus login for it, as it does for the real one."""
    import academy.exchange.cloud.client as client

    server = RefusingExchange()
    url = await server.start()
    monkeypatch.setattr(client, "DEFAULT_EXCHANGE_URL", url)
    try:
        yield server, url
    finally:
        await server.stop()


def _app(tmp_path, ex) -> AppCtx:
    app = AppCtx(facility=FakeFacility(), profile=Profile(), stewards=True, telemetry=True)
    app.state.endpoint_id = str(uuid.uuid4())
    app.batch_autoloop = False
    app.exchange = ex
    app.ledger = Ledger.open(tmp_path / "state")
    return app


def _live_job(app, now: float, url: str) -> tuple[str, str]:
    led = app.ledger
    led.add_envelope("env-0123456789ab", facility="f", account=None, unit="node-hours", cap=10.0, deadline=now + HOUR,
                     approved_by="s1", owner=Owner.here(), now=now - 60, endpoint_id=app.state.endpoint_id)
    led.reserve_job("env-0123456789ab", "job-0123456789ab", session="s1", worst_case=1.0, state="running",
                    now=now - 60)
    box = str(uuid.uuid4())
    led.add_steward_box("job", "job-0123456789ab", mailbox=box, why_none=None, exchange=url, now=now - 30)
    return "job-0123456789ab", box


# ---- (0)-(3) the client itself ----------------------------------------------------------------------------------------

def test_academy_as_shipped_logs_in_for_the_hosted_exchange_with_no_token(no_academy_login, academy_as_shipped):
    """(0) The fixture catches the path the review found: Academy's factory, for its hosted exchange with no token,
    goes straight to its Globus app."""
    from academy.exchange.cloud.client import DEFAULT_EXCHANGE_URL, HttpExchangeFactory

    with pytest.raises(AssertionError, match="get_globus_app"):
        HttpExchangeFactory(DEFAULT_EXCHANGE_URL)
    assert no_academy_login == ["get_globus_app"]


async def test_no_token_for_the_hosted_exchange_builds_no_client(no_academy_login, academy_as_shipped):
    """(1) Nothing is built, nothing sent: NoExchangeToken, before Academy's factory is called."""
    ex = exchange.AcademyExchange(exchange.DEFAULT_URL, None)
    with pytest.raises(exchange.NoExchangeToken):
        await ex._user()
    with pytest.raises(exchange.NoExchangeToken):
        await ex.read_events(str(uuid.uuid4()), lambda _ev: None, budget_s=1.0)
    with pytest.raises(exchange.NoExchangeToken):
        await ex.open_session()
    assert ex._factory is None and ex._client is None and no_academy_login == []


def test_the_guard_refuses_any_login_academy_asks_for(no_academy_login):
    """(2) Whatever path a later Academy takes to its login in this process, it is refused, never run."""
    import academy.exchange.cloud.client as client
    import academy.exchange.cloud.login as academy_login

    exchange.guard_login()
    guarded = client.get_auth_headers
    exchange.guard_login()   # once per process: a second call changes nothing
    assert client.get_auth_headers is guarded and guarded.hpcb_guarded
    assert academy_login.get_auth_headers.hpcb_guarded
    assert client.get_auth_headers(None) == {}        # an exchange with no auth: no headers, as Academy's own
    with pytest.raises(exchange.LoginRefused):
        client.get_auth_headers("globus")
    with pytest.raises(exchange.LoginRefused):          # Academy's factory for its hosted exchange, no header
        client.HttpExchangeFactory(client.DEFAULT_EXCHANGE_URL)
    assert no_academy_login == []


def test_every_factory_hpc_bridge_builds_asks_globus_for_nothing(no_academy_login, academy_as_shipped):
    """(3) Academy forces `globus` for its hosted exchange; hpc-bridge's factory clears it (a 403 then fails as a
    403), and sends the token it holds."""
    ex = exchange.AcademyExchange(exchange.DEFAULT_URL, None)
    ex.adopt_token("tok-0123456789", time.time() + HOUR)
    f = ex._new_factory()
    assert f._auth_method is None and f._info.additional_headers["Authorization"] == "Bearer tok-0123456789"
    assert no_academy_login == []


# ---- (4) a 403 from the hosted exchange ------------------------------------------------------------------------------

async def test_a_403_from_the_hosted_exchange_fails_as_a_403_with_no_login(no_academy_login, academy_as_shipped,
                                                                           hosted_403):
    from academy.exception import ForbiddenError

    server, url = hosted_403
    ex = exchange.AcademyExchange(url, None)
    ex.adopt_token("tok-revoked", time.time() + HOUR)
    with pytest.raises(ForbiddenError):
        await ex.read_events(str(uuid.uuid4()), lambda _ev: None, budget_s=2.0)
    assert server.refused >= 2           # the request, and Academy's one retry (with no new headers)
    assert no_academy_login == []


# ---- (5) and (6) the server's reads, through the real client ----------------------------------------------------------

@pytest.fixture
def no_login_token(monkeypatch):
    """hpc-bridge's own login holds no exchange token (the user has not consented to its scope)."""
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: None)


async def test_with_no_token_the_server_s_reads_try_nothing_and_never_log_in(tmp_path, no_academy_login,
                                                                              academy_as_shipped, no_login_token):
    ex = exchange.AcademyExchange(exchange.DEFAULT_URL, None)
    app = _app(tmp_path, ex)
    now = time.time()
    ref, _box = _live_job(app, now, exchange.DEFAULT_URL)
    app.ledger.hear("job", ref, {"v": 1, "kind": "started", "agent": str(uuid.uuid4()), "seq": 1, "t": now - 20,
                                 "host": "c001", "job": "1001", "scheduler": "slurm"}, now - 20)
    assert await stewards.read(app, "job", ref) is False
    box = app.ledger.steward_box("job", ref)
    assert box["read_at"] is None and box["read_error"] == "not read: no exchange token here (no_exchange_consent)"
    assert await stewards.ask(app, "job", ref) == {}
    assert await telemetry.read_once(app) == 0
    app.ledger.update_job(ref, state="done")
    assert await stewards.close_ended(app, budget_s=5.0) == 0     # tried again by the next sweep, never by a login
    assert ex._factory is None and no_academy_login == []


async def test_with_a_token_the_exchange_refuses_the_reads_say_its_403_and_never_log_in(
        tmp_path, no_academy_login, academy_as_shipped, no_login_token, hosted_403):
    server, url = hosted_403
    ex = exchange.AcademyExchange(url, None)
    app = _app(tmp_path, ex)
    stewards.hand_token(app, "tok-revoked", time.time() + 48 * HOUR)
    exchange.exchange_of(app)            # the client takes the token handed in, as at a placement
    now = time.time()
    ref, _box = _live_job(app, now, url)
    assert await stewards.read(app, "job", ref) is False
    box = app.ledger.steward_box("job", ref)
    assert box["read_at"] is None and ("403" in box["read_error"] or "Forbidden" in box["read_error"]), box
    assert await telemetry.read_once(app) == 0
    assert server.refused >= 2 and no_academy_login == []


# ---- (7) and (8) which token the client holds ---------------------------------------------------------------------------

def test_the_token_that_expires_later_is_kept():
    now = time.time()
    ex = exchange.AcademyExchange(exchange.DEFAULT_URL, None)
    ex.adopt_token("tok-a", now + 40 * HOUR)
    held = ex._key_now()
    ex.adopt_token("tok-b", now + 10 * HOUR)            # an older swarm's, or a login's near its end
    assert ex.token_held() == (True, now + 40 * HOUR) and ex._key_now() == held   # the same key: the same client
    ex.adopt_token("tok-c", now + 48 * HOUR)            # a longer one
    assert ex.token_held() == (True, now + 48 * HOUR) and ex._headers() == {"Authorization": "Bearer tok-c"}
    assert ex._key_now() != held and "tok" not in str(ex._key_now())   # another key, which never holds the token


@pytest.mark.parametrize("held, new_h, force", [
    (None, 10, False),                 # none held
    (("tok-a", -1), 10, False),        # the one held has expired…
    (("tok-a", -1), -2, False),        # …and the new one too: the exchange will say
    (("tok-a", None), 10, False),      # no one knows when the one held expires…
    (("tok-a", 40), None, False),      # …or the new one
    (("tok-a", 40), 10, True),         # the caller says so
])
def test_a_token_is_adopted_unless_the_one_held_is_known_to_last_longer(held, new_h, force):
    now = time.time()

    def at(h):
        return None if h is None else now + h * HOUR

    ex = exchange.AcademyExchange(exchange.DEFAULT_URL, None)
    if held is not None:
        ex.adopt_token(held[0], at(held[1]))
    ex.adopt_token("tok-b", at(new_h), force=force)
    assert ex._headers() == {"Authorization": "Bearer tok-b"} and ex.token_held() == (True, at(new_h))


async def test_a_call_that_waits_for_an_old_tokens_client_goes_on_with_the_new_tokens(monkeypatch):
    """The old token's client could not be made. That is no answer for a call whose token is another by now."""
    ex, asked, go = exchange.AcademyExchange("http://127.0.0.1:9", "tok-a"), [], asyncio.Event()

    class Client:
        async def close(self) -> None:
            pass

    class Factory:
        def __init__(self) -> None:
            self.token = ex._token

        async def create_user_client(self, start_listener=True):
            asked.append(self.token)
            if self.token == "tok-a":
                await go.wait()
                raise OSError("the exchange cut it")
            return Client()

    monkeypatch.setattr(ex, "_new_factory", Factory)
    call = asyncio.create_task(ex._user())
    while not asked:
        await asyncio.sleep(0)
    ex.adopt_token("tok-b")
    go.set()
    assert isinstance(await asyncio.wait_for(call, 20), Client) and asked == ["tok-a", "tok-b"]
    await ex.close()


async def test_a_token_the_exchange_refused_gives_way_to_any_other(no_academy_login, hosted_403):
    from academy.exception import ForbiddenError

    _server, url = hosted_403
    ex = exchange.AcademyExchange(url, None)
    ex.adopt_token("tok-revoked", time.time() + 48 * HOUR)
    assert not exchange.wants_token(ex, time.time())
    with pytest.raises(ForbiddenError):
        await ex.new_mailbox("job")                     # no client can be made with it
    assert exchange.wants_token(ex, time.time())        # so `exchange_of` offers it the login's
    ex.adopt_token("tok-b", time.time() + 2 * HOUR)     # though it expires sooner than the one refused
    assert ex._headers() == {"Authorization": "Bearer tok-b"} and not exchange.wants_token(ex, time.time())
    assert no_academy_login == []
