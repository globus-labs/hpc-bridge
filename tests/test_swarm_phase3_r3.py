"""Swarm phase 3, stage B round 3: the user's rulings and the live checks' prerequisites (vault `Planned/Agent
swarms.md` §13 "Phase 3, as built").

What it pins, each written failing first against 983d9f8:
1. academy-py is a required dependency (the user's ruling), at the version the counterpart's venv installs; the
   exchange client connects with no token (the token comes with the user's confirmation); a submit with no token for
   the exchange is refused, nothing submitted.
2. `node_proxy` is a facility-details (catalog `compute`) field, the one way in; it reaches the counterpart alone —
   never job.sh, never an agent's command — and lets the login node's venv build reach PyPI when it needs the proxy.
3. The user's `hpc-bridge confirm` sign-in also asks for the exchange's scope (academy-py's own
   `AcademyExchangeScopes`): one sign-in for the consent and the exchange token, kept with the confirmation for the
   swarm's life (the ledger, 0600), written to the counterparts and used by hpc-bridge's own exchange client.
"""
from __future__ import annotations

import stat
import tomllib
from pathlib import Path
from typing import ClassVar

import pytest

from tests.support import node_home
from tests.swarm_world import counterpart_dir, pbs_world, read_json, swarm_job
from tests.test_swarm_phase2 import COORD, W1, _fake_globus, _ledger, _rows, _user_confirms
from tests.test_swarm_phase3 import _as, _ask, _assign, _open, _running
from tests.test_swarm_phase3 import pytestmark as _phase3_marks

pytestmark = _phase3_marks
ROOT = Path(__file__).resolve().parents[1]


def _reset_all(w) -> None:
    for n in w.exchange.nodes.values():
        n.act("reset", {})


# ---- 1. academy-py, required -----------------------------------------------------------------------------------------

def test_academy_py_is_a_required_dependency_at_the_version_the_nodes_install():
    from hpc_bridge import node_install

    deps = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["dependencies"]
    pinned = [d for d in deps if d.replace(" ", "").startswith("academy-py")]
    assert pinned == [node_install.ACADEMY], (pinned, node_install.ACADEMY)     # one version, here and on the nodes
    lock = (ROOT / "uv.lock").read_text()
    version = node_install.ACADEMY.split("==")[1]
    assert f'name = "academy-py"\nversion = "{version}"' in lock


def test_the_exchange_client_connects_with_no_token_and_no_network():
    import academy  # noqa: F401 - installed with hpc-bridge

    from hpc_bridge import exchange

    ex = exchange.AcademyExchange.connect()
    assert ex.url.startswith("https://") and ex._headers() == {}              # its token comes with a confirmation


async def test_a_submit_with_no_token_for_the_exchange_is_refused_and_submits_nothing(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    g.exchange_tokens = False                                                  # its scope was not consented there
    w = pbs_world(tmp_path)
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok                                           # a sign-in with no exchange token
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "refused" and out.reason == "no_exchange", out
    assert "token" in (out.notice or "") and w.sched.calls("qsub") == [] and w.login.functions == []
    assert _ledger().swarm(sid)["state"] == "closed"


# ---- 2. node_proxy: one way in, the counterpart alone ----------------------------------------------------------------

PROXY = "http://proxy.alcf.anl.gov:3128"


def test_node_proxy_is_a_facility_details_field_that_reaches_the_machine_profile():
    from hpc_bridge.binding import _entry_from_details
    from hpc_bridge.facility.remote import profile_from_catalog_entry
    from hpc_bridge.models import FacilityDetails

    d = FacilityDetails(ssh_host="aurora.alcf.anl.gov", interface="hsn0", scheduler="pbs", partition="debug",
                        scratch_root="$HOME/hpc-bridge", env_setup="module load frameworks", node_proxy=PROXY)
    entry = _entry_from_details("aurora", d)
    assert entry.compute.node_proxy == PROXY
    prof = profile_from_catalog_entry(entry, user="u", account="MyProject")
    assert prof.node_proxy == PROXY
    for bad in ("proxy.alcf.anl.gov:3128", "http://x:3128; rm -rf ~", "ftp://x:21", "http://x y:1"):
        with pytest.raises(ValueError):
            FacilityDetails(ssh_host="h", interface="i", scheduler="pbs", partition="p", scratch_root="$HOME/x",
                            node_proxy=bad)


async def test_the_proxy_reaches_the_counterpart_alone_never_a_command(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path, node_proxy=PROXY)
    out = await _running(w, g, monkeypatch)
    assert read_json(counterpart_dir(w) / "counterpart.json")["proxy"] == PROXY
    assert f"env HPCB_COUNTERPART_PROXY={PROXY} " in Path(swarm_job(w)["script_path"]).read_text()
    monkeypatch.setenv("HPCB_COUNTERPART_PROXY", PROXY)                        # as its job's script starts it
    h = (await _assign(w, out.swarm.swarm_id, "w1")).handle
    got = await _as(w.app, W1, "run_shell", node=h, command='echo "P=$(env | grep -c proxy.alcf)"')
    assert "P=0" in got.stdout, got.stdout
    _reset_all(w)


async def test_the_login_nodes_venv_build_reaches_pypi_through_the_proxy_when_it_must(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path, node_proxy=PROXY)
    (w.home / ".pypi_needs_proxy").write_text("")                              # no direct route to PyPI here
    await _open(w, g)                                                          # the counterpart's venv: built
    calls = (w.home / "uv.calls").read_text()
    assert "pip install" in calls and (node_home.venv(w.home) / "bin" / "python").exists(), calls
    assert f"https_proxy={PROXY}" in (w.home / "uv.env").read_text()           # the retry went through the proxy


# ---- 3. the exchange's consent and token in the user's own sign-in ----------------------------------------------------

def test_the_confirm_sign_in_asks_for_the_exchanges_scope_and_keeps_its_token(monkeypatch):
    from academy.exchange.cloud.scopes import AcademyExchangeScopes

    from hpc_bridge import confirm

    seen: dict = {}

    class Client:
        def __init__(self, client_id=None, app_name=None):
            seen["client_id"] = client_id

        def oauth2_start_flow(self, scopes, refresh_tokens=False):
            seen["scopes"], seen["refresh"] = scopes, refresh_tokens

        def oauth2_get_authorize_url(self, **kw):
            return "https://auth.globus.org/v2/oauth2/authorize?x"

        def oauth2_exchange_code_for_tokens(self, code):
            return Tokens()

    class Tokens:
        """Globus's token response: the id_token by key, each resource server's token by `by_resource_server`."""

        by_resource_server: ClassVar[dict] = {AcademyExchangeScopes.resource_server: {"access_token": "xch-1",
                                                                      "expires_at_seconds": 1_900_000_000}}

        def __getitem__(self, key):
            return {"id_token": "idt-1"}[key]

    monkeypatch.setattr("globus_sdk.NativeAppAuthClient", Client)
    monkeypatch.setattr("webbrowser.open", lambda url: True)
    monkeypatch.setattr("builtins.input", lambda prompt="": "the-code")
    got = confirm.sign_in(nonce="n", identity=None, message="m")
    assert str(AcademyExchangeScopes.academy_exchange) in str(seen["scopes"]).split(), seen
    assert seen["refresh"] is False                                            # no refresh token: kept for one swarm
    assert (got.id_token, got.exchange_token, got.exchange_expires_at) == ("idt-1", "xch-1", 1_900_000_000)


async def test_the_confirmations_exchange_token_is_the_swarms_for_its_life(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    g.exchange_tokens = True                                                   # the sign-in gave one (consented)
    w = pbs_world(tmp_path)
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    tok = _rows("swarm_confirm", swarm_id=sid)[0]["exchange_token"]
    assert tok and tok.startswith("xch-")
    assert stat.S_IMODE(Path(_ledger().path).stat().st_mode) == 0o600          # kept 0600, with the confirmation
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "open", out
    assert (counterpart_dir(w) / "credential").read_text().strip() == tok       # the counterparts' token
    assert w.app.exchange.hub.adopted == [tok]                                 # hpc-bridge's own calls use it too
    for _ in range(4):
        if (await _as(w.app, COORD, "cancel", id=sid, mode="abort")).status == "down":
            break
    assert _ledger().swarm(sid)["state"] == "closed"
    assert _rows("swarm_confirm", swarm_id=sid)[0]["exchange_token"] is None    # gone with the swarm


def test_the_runbooks_scope_is_academys_own():
    from academy.exchange.cloud.scopes import AcademyExchangeScopes

    from hpc_bridge import exchange

    assert exchange.exchange_scope() == (AcademyExchangeScopes.resource_server,
                                         str(AcademyExchangeScopes.academy_exchange))
