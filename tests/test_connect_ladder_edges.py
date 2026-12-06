"""Three branches of connect_facility that no other test ran: a cached record filed under one host that names another
(never served: C-5), a cached record that no longer reads as details (falls through to the SSH probe), and a failed
allocation listing that keeps the directive rewrite for the next connect to say.
"""
from __future__ import annotations

from hpc_bridge import binding, config, connect
from hpc_bridge.models import FacilityDetails, ShellOutcome
from tests.test_scheduler_directives import _PBS, BARE, WRITTEN, _connect_app


class _Empty:
    async def get(self, machine_id):
        return None


def _probe_records(monkeypatch) -> list[str]:
    """The SSH probe, faked: records the host it was asked to read and proposes a config for it."""
    seen: list[str] = []

    async def discover(target):
        seen.append(target.host)
        return FacilityDetails(**{**_PBS, "ssh_host": target.host}), []

    monkeypatch.setattr(connect, "discover_facility_details", discover)
    monkeypatch.setenv("HPC_BRIDGE_SSH_USER", "u")
    monkeypatch.setattr(config, "_control_settings", lambda: (None, 60))
    return seen


async def _no_login(cmd):
    raise AssertionError("no login-node command here")


async def test_a_cached_record_naming_another_host_is_never_served(monkeypatch):
    # C-5: a record whose host is not the host it is filed under must never redirect the bootstrap
    monkeypatch.setattr(binding, "make_catalog", lambda: _Empty())
    binding._facility_store().put("login.a.edu", {**_PBS, "ssh_host": "login.b.edu"})
    seen = _probe_records(monkeypatch)
    app = _connect_app(monkeypatch)
    res = await connect._connect_facility(app, "mine", ssh_host="login.a.edu", run_login=_no_login)
    assert res.phase == "proposed_facility_details" and seen == ["login.a.edu"]
    assert "mine" not in app.session_facilities and "mine" not in app.from_cache


async def test_a_cached_record_that_no_longer_reads_falls_through_to_the_probe(monkeypatch):
    monkeypatch.setattr(binding, "make_catalog", lambda: _Empty())
    binding._facility_store().put("login.a.edu", {"ssh_host": "login.a.edu", "interface": "eth0"})  # no env_setup …
    seen = _probe_records(monkeypatch)
    app = _connect_app(monkeypatch)
    res = await connect._connect_facility(app, "mine", ssh_host="login.a.edu", run_login=_no_login)
    assert res.phase == "proposed_facility_details" and seen == ["login.a.edu"]
    assert "mine" not in app.session_facilities and "mine" not in app.from_cache


async def test_a_failed_allocation_listing_leaves_the_rewrite_for_the_next_connect(monkeypatch):
    app = _connect_app(monkeypatch)
    details = FacilityDetails(**_PBS, scheduler_options=BARE, allocation_command="mybalance",
                              allocation_parser="mybalance")
    listings = [ShellOutcome(phase="failed", exit_code=127, stderr_snippet="mybalance: not found", block_state="warm"),
                ShellOutcome(phase="complete", exit_code=0, stdout="", block_state="warm")]

    async def run_login(cmd):
        assert cmd == "mybalance"
        return listings.pop(0)

    first = await connect._connect_facility(app, "mine", details=details, run_login=run_login)
    assert first.phase == "failed" and "allocation discovery ('mybalance') failed" in (first.notice or "")
    assert "wrote" not in (first.notice or "") and app.directive_notes.get("mine")
    again = await connect._connect_facility(app, "mine", run_login=run_login)
    assert again.phase == "needs_account" and f"wrote {BARE!r} as {WRITTEN!r}" in (again.notice or "")
    assert "mine" not in app.directive_notes and listings == []
