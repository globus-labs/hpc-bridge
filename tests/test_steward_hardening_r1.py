"""What the breaker on a steward's placement counts (tests/test_steward_hardening.py; the review of PR #400): the
exchange's own failure alone, in a row. It counted a mailbox call that ran out of the PLACEMENT's time (a slow
credential write left it 0.1 s) as the exchange failing, and its count never decayed: three blips days apart opened it.
Now a call counts when it raised, or timed out with its whole CALL_TIMEOUT_S, and a failure more than BREAKER_QUIET_S
after the one before counts afresh.

And two checks of the repository's own files: no fake-cluster profile holds a link, and the node program checks out with
LF on every OS.
"""
from __future__ import annotations

import asyncio
import subprocess
import time
from pathlib import Path

import pytest

from hpc_bridge import stewards
from tests.test_steward_hardening import (  # noqa: F401 - `no_login` and `on`: fixtures, by name
    HOUR,
    _hang,
    _place,
    no_login,
    on,
)
from tests.test_stewards import _settled

ROOT = Path(__file__).resolve().parent.parent


# ---- the breaker counts only the exchange's own failure, in a row ------------------------------------------------------

@pytest.mark.slow
async def test_a_mailbox_call_cut_short_after_a_slow_install_counts_nothing(on, monkeypatch):  # noqa: F811
    """A healthy exchange (1.5 s a mailbox) after an install that leaves the call 1 s of the placement's budget: that is
    the placement's time running out, not the exchange failing. One failure short of the breaker's limit it stays
    closed, and the next placement, whose install is quick again, gets its mailbox."""
    assert (await _place(on, "job-0000000000w0")).mailbox is not None    # warm: the install done, as in use
    on.exchange.mailbox_fails = "a blip"
    for i in range(stewards.BREAKER_FAILURES - 1):
        assert (await _place(on, f"job-00000000000{i}")).why_none == "mailbox"
    on.exchange.mailbox_fails = None
    monkeypatch.setattr(stewards, "PLACE_BUDGET_S", 2.8)                 # (30 s in use; the shape is the same)
    install, made_by = stewards._install, on.exchange.new_mailbox

    async def slow_install(app, deadline):
        await asyncio.sleep(deadline - time.monotonic() - 1.0)
        return await install(app, deadline)

    async def healthy(kind: str = "swarm") -> str:
        await asyncio.sleep(1.5)
        return made_by(kind)

    on.exchange.new_mailbox = healthy
    monkeypatch.setattr(stewards, "_install", slow_install)
    assert (await _place(on, "job-0000000000a1")).why_none == "mailbox"
    await _settled(on.app)                                               # (the call's own task may end just after it)
    assert stewards.local(on.app).exchange_failures == stewards.BREAKER_FAILURES - 1
    monkeypatch.setattr(stewards, "_install", install)
    got = await _place(on, "job-0000000000a2")
    assert got.mailbox is not None and stewards.local(on.app).exchange_failures == 0, got


@pytest.mark.slow
async def test_a_placement_whose_own_budget_ends_at_the_mailbox_counts_nothing(on, monkeypatch):  # noqa: F811
    """An exchange that hangs, but a placement budget shorter than CALL_TIMEOUT_S: every mailbox call is cut by the
    placement's own time, never given its whole call — so nothing is counted, and every placement still tries."""
    await _place(on, "job-0000000000w0")
    calls = _hang(on)
    # well under CALL_TIMEOUT_S (10 s), yet room for the steps before the mailbox on a loaded CI runner: at 0.3 s the
    # budget once ran out in the install step there (`install_failed`, py3.11/ubuntu-latest, train C)
    monkeypatch.setattr(stewards, "PLACE_BUDGET_S", 2.0)
    for i in range(stewards.BREAKER_FAILURES + 1):
        assert (await _place(on, f"job-00000000000{i}")).why_none == "mailbox"
    assert len(calls) == stewards.BREAKER_FAILURES + 1 and stewards.local(on.app).exchange_failures == 0


async def test_blips_further_apart_than_the_quiet_spell_never_add_up(on, monkeypatch):  # noqa: F811
    """The reviewer's P4, turned around: three one-off failures, days apart (placements between them never reaching
    the exchange), are not "in a row": a failure more than BREAKER_QUIET_S after the one before counts afresh."""
    assert stewards.BREAKER_QUIET_S == 1200.0
    monkeypatch.setattr(stewards, "CALL_TIMEOUT_S", 0.2)
    for i in range(stewards.BREAKER_FAILURES):
        on.exchange.mailbox_fails = "a one-off blip"
        assert (await _place(on, f"job-00000000000{i}")).why_none == "mailbox"
        on.exchange.mailbox_fails = None
        on.clock.advance(2 * 24 * HOUR)
        stewards.hand_token(on.app, "tok-made-up", on.clock.t + 48 * HOUR)   # a fresh token each time
    assert (await _place(on, "job-0000000000a1")).mailbox is not None


async def test_failures_within_the_quiet_spell_are_in_a_row(on, monkeypatch):  # noqa: F811
    monkeypatch.setattr(stewards, "CALL_TIMEOUT_S", 0.2)
    on.exchange.mailbox_fails = "the exchange is unreachable"
    for i in range(stewards.BREAKER_FAILURES):
        if i:
            on.clock.advance(stewards.BREAKER_QUIET_S - 1)                # each within the quiet spell of the last
        assert (await _place(on, f"job-00000000000{i}")).why_none == "mailbox"
    on.exchange.mailbox_fails = None
    assert (await _place(on, "job-0000000000a1")).why_none == "exchange_unavailable"


# ---- the repository's files --------------------------------------------------------------------------------------------

def test_no_fake_cluster_profile_holds_a_link():
    """A profile is copied whole into the stack's build, where a link would name nothing."""
    assert not [p for p in (ROOT / "agentic" / "fakecluster" / "profiles").rglob("*") if p.is_symlink()]


def test_the_node_program_checks_out_with_lf_on_every_os():
    """counterpart.py is shipped byte for byte and its sha256 checked on the node: on a Windows checkout with autocrlf
    it would be another file, and a user on two OSes would replace it back and forth."""
    rel = "src/hpc_bridge/counterpart.py"
    got = subprocess.run(["git", "check-attr", "eol", rel], cwd=ROOT, capture_output=True, text=True).stdout
    assert got.strip() == f"{rel}: eol: lf", got
