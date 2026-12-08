"""The styled `hpc-bridge confirm` screen (the user's mockup of 2026-12-08). Red on aa1782e, green after.

What it covers:
- a value from the agent's request (its job line, its agent id, the facility, …) is shown as written: never parsed as
  Rich markup, and its control characters written out, so a crafted value cannot restyle, hide or reorder the screen
  the user approves;
- off a terminal (piped, captured) the screen is its plain text, with no colour codes: exactly `ConfirmResult.text`;
- counts are words: `1 node`, `2 nodes`, `1 node-hour`, never `node(s)` or `1 node-hours` (the sign-in page's message
  too, and the swarm's own basis);
- each check of Globus's answer is a row: ✔ when it passes, ✘ naming the check and the value when it fails, so nothing
  the old claim lines said is lost; every refusal is one `✘ Not confirmed — …` line, the reason unchanged;
- `hpc-bridge close` says its result with the same marks.
"""
from __future__ import annotations

import json
import re
import time

import pytest

USER = "b6f1c2d4-1111-4a2b-8c3d-000000000001"     # the identity hpc-bridge's login holds
OTHER = "b6f1c2d4-1111-4a2b-8c3d-000000000002"
SID = "swm-0123456789ab"
ENDPOINT = "7e0f6c1a-2b3d-4e5f-8a9b-0c1d2e3f4a5b"
AURORA = "qsub -l select=3 -l place=scatter:excl -l walltime=01:00:00 -r n -q capacity -A Diaspora"
ANSI = re.compile(r"\x1b\[[0-9;]*m")
MISSING = object()


def _terms(**over) -> dict:
    """A swarm's terms as hpc-bridge writes them (SwarmTerms, as JSON), with `over` in place of any field."""
    from hpc_bridge import swarm
    from hpc_bridge.models import SwarmTerms

    t = SwarmTerms(facility="aurora", scheduler="pbs", coordinator="conv-coordinator-0001", agents=3,
                   nodes_per_agent=1, jobs=1, nodes_per_job=3, walltime="01:00:00", queue="capacity",
                   account="Diaspora", request=AURORA, hours_per_agent=1.0, deadline_hours=1.0, cap=3.0,
                   unit="node-hours", rate=1.0, worst_case=3.0, basis="1 job × 3 nodes × 1 per node-hour × 1 h",
                   binds=swarm.BINDS, dead_man_minutes=15)
    return {**t.model_dump(mode="json"), **over}


def _asked(state, **over) -> dict:
    """A swarm asked for on these terms, waiting on the user (its ledger row, as `open_swarm` writes it)."""
    from hpc_bridge import swarm
    from hpc_bridge.ledger import Ledger, Owner

    terms = _terms(**over)
    led = Ledger.open(state)
    try:
        return led.ask_swarm(SID, facility="aurora", endpoint_id=ENDPOINT, root_id=None,
                             coordinator=str(terms["coordinator"]), identity=USER, terms=terms,
                             digest=swarm.terms_digest(terms), owner=Owner.here())
    finally:
        led.close()


class _Globus:
    """The fake Globus Auth: `verify` knows only the tokens `sign_in` minted. A sign-in as `sub`, its token issued at
    `iat` (default now) echoing the nonce asked for (or `echo`; MISSING leaves it out), `last` its
    last_authentication (default: the token's iat; MISSING leaves it out). `forged`: a token Globus never signed."""

    def __init__(self, monkeypatch):
        from hpc_bridge import swarm

        self.signed: dict[str, dict] = {}
        monkeypatch.setattr(swarm, "verify_id_token", self.verify)

    def verify(self, token: str) -> dict:
        if token not in self.signed:
            raise ValueError("signature verification failed")
        return dict(self.signed[token])

    def sign_in(self, *, sub=USER, iat=None, echo=None, last="iat", forged=False):
        from hpc_bridge.confirm import SignedIn

        def sign(*, nonce: str, identity=None, message="", **_kw):
            issued = int(time.time()) if iat is None else int(iat)
            claims = {"sub": sub, "aud": "x", "iss": "https://auth.globus.org", "iat": issued, "exp": issued + 3600}
            if echo is not MISSING:
                claims["nonce"] = nonce if echo is None else echo
            if last is not MISSING:
                claims["last_authentication"] = issued if last == "iat" else int(last)
            tok = f"idt-{len(self.signed)}"
            if not forged:
                self.signed[tok] = claims
            return SignedIn(id_token=tok)

        return sign


def _plain_stdout(monkeypatch) -> None:
    """stdout as a pipe or a test's capture: nothing tells Rich it is a terminal."""
    for env in ("FORCE_COLOR", "TTY_COMPATIBLE", "TTY_INTERACTIVE"):
        monkeypatch.delenv(env, raising=False)


def _a_terminal(monkeypatch) -> None:
    """stdout as a colour terminal 140 columns wide (Rich's own switches: FORCE_COLOR, COLUMNS)."""
    monkeypatch.setenv("FORCE_COLOR", "1")
    monkeypatch.setenv("COLUMNS", "140")
    monkeypatch.setenv("TERM", "xterm-256color")
    for env in ("NO_COLOR", "TTY_COMPATIBLE"):
        monkeypatch.delenv(env, raising=False)


def claim_row(text: str, label: str) -> str:
    """The line of the 'Globus sign-in checked' panel whose check is `label` (its mark, label and value)."""
    rows = [ln for ln in text.splitlines() if re.search(rf"[✔✘]\s+{re.escape(label)}\s", ln)]
    assert len(rows) == 1, (label, text)
    return rows[0]


# ---- 1. a value from the request is shown as written ------------------------------------------------------------------

def test_a_value_from_the_request_is_shown_as_written_never_as_markup(tmp_path, monkeypatch, capsys):
    """On a terminal the screen is styled (Rich), and a value carrying Rich markup — in the job line, the agent's id,
    the facility, the basis — appears literally: nothing in it is taken as a style, a link or a hidden span."""
    from hpc_bridge import confirm

    _a_terminal(monkeypatch)
    crafted = {"request": "qsub [white on white]hidden[/] -r n", "coordinator": "[bold red]boss[/bold red]",
               "facility": "[link=https://example.org]aurora[/link]", "basis": "[/][dim]free[/dim]"}
    _asked(tmp_path, **crafted)
    g = _Globus(monkeypatch)
    res = confirm.confirm(SID, sign_in=g.sign_in(), ask=lambda q: "no", state_dir=tmp_path)
    out = capsys.readouterr().out
    assert res.reason == "declined", res
    assert ANSI.search(out), out                                  # styled: stdout is a terminal
    assert "\x1b]8;" not in out, out                              # no hyperlink was made of the facility
    for value in crafted.values():
        assert value in out, (value, out)
        assert value in res.text, (value, res.text)


def test_a_control_character_in_a_value_is_written_out_never_sent_to_the_terminal(tmp_path, monkeypatch, capsys):
    """An escape sequence (here: conceal), a newline or a right-to-left override in a value is shown as its escape: it
    can neither hide the rest of the line, nor fake a line of its own, nor reorder what follows."""
    from hpc_bridge import confirm

    _plain_stdout(monkeypatch)
    rlo = chr(0x202E)                                             # RIGHT-TO-LEFT OVERRIDE
    _asked(tmp_path, request="qsub -r n \x1b[8m-q secret", coordinator=f"agent{rlo}evil",
           facility="aurora\nworst case: 0 node-hours")
    g = _Globus(monkeypatch)
    res = confirm.confirm(SID, sign_in=g.sign_in(), ask=lambda q: "no", state_dir=tmp_path)
    out = capsys.readouterr().out
    for raw, written in (("\x1b", "\\x1b[8m-q secret"), (rlo, "agent\\u202eevil"),
                         ("aurora\nworst", "aurora\\nworst case: 0 node-hours")):
        assert raw not in out and raw not in res.text, (raw, out)
        assert written in out and written in res.text, (written, out)


# ---- 2. off a terminal: the plain text, no colour codes ---------------------------------------------------------------

def test_off_a_terminal_the_screen_is_its_plain_text_with_no_colour_codes(tmp_path, monkeypatch, capsys):
    from hpc_bridge import confirm

    _plain_stdout(monkeypatch)
    _asked(tmp_path)
    g = _Globus(monkeypatch)
    res = confirm.confirm(SID, sign_in=g.sign_in(), ask=lambda q: "yes", state_dir=tmp_path)
    out = capsys.readouterr().out
    assert res.ok, res
    assert "\x1b" not in out and "\x1b" not in res.text, out
    assert out == res.text + "\n", (out, res.text)                 # what a pipe gets is what the log keeps
    for heading in ("What runs", "What it can cost", "When it ends", "Globus sign-in checked"):
        assert heading in out, (heading, out)
    assert AURORA in out                                          # the job line whole, on one line
    assert res.text.splitlines()[-1].startswith(f"✔ Confirmed: swarm {SID} on the terms above."), res.text


def test_a_say_given_gets_the_plain_text_and_the_terminal_gets_nothing(tmp_path, monkeypatch, capsys):
    """A caller's `say` (a log, a test) gets each part as plain text, colour codes never, even on a terminal."""
    from hpc_bridge import confirm

    _a_terminal(monkeypatch)
    _asked(tmp_path)
    g = _Globus(monkeypatch)
    said: list[str] = []
    res = confirm.confirm(SID, sign_in=g.sign_in(), ask=lambda q: "yes", state_dir=tmp_path, say=said.append)
    assert res.ok and capsys.readouterr().out == "", res
    assert "\n".join(said) == res.text and "\x1b" not in res.text, said
    assert "Globus sign-in checked" in res.text and "What runs" in res.text, res.text


def test_a_narrow_terminal_or_a_long_agent_id_never_cuts_the_terms_digest(tmp_path, monkeypatch, capsys):
    """The digest leads the subtitle: an 80-column terminal and a 60-character agent id cut the line's end, marked."""
    from hpc_bridge import confirm

    _a_terminal(monkeypatch)
    monkeypatch.setenv("COLUMNS", "80")
    row = _asked(tmp_path, coordinator="c" * 60)
    g = _Globus(monkeypatch)
    confirm.confirm(SID, sign_in=g.sign_in(), ask=lambda q: "no", state_dir=tmp_path)
    out = ANSI.sub("", capsys.readouterr().out)
    assert f"terms {row['digest'][:12]} · asked by ccc" in out and "c" * 60 not in out and "…" in out, out


# ---- 3. counts are words ----------------------------------------------------------------------------------------------

@pytest.mark.parametrize("many", [False, True])
def test_counts_are_singular_at_one_and_plural_above(tmp_path, monkeypatch, many):
    from hpc_bridge import confirm, swarm

    over = (dict(agents=2, nodes_per_agent=2, nodes_per_job=4, hours_per_agent=4.0, worst_case=8.0, cap=8.0,
                 walltime="02:00:00") if many else
            dict(agents=1, nodes_per_agent=1, nodes_per_job=1, hours_per_agent=1.0, worst_case=1.0, cap=1.0))
    row = _asked(tmp_path, **over)
    g = _Globus(monkeypatch)
    said: list[str] = []
    res = confirm.confirm(SID, sign_in=g.sign_in(), ask=lambda q: "no", state_dir=tmp_path, say=said.append)
    text = res.text
    assert "(s)" not in text and "1 node-hours" not in text and "1 nodes" not in text, text
    if many:
        assert "2 nodes each" in text and "4 node-hours per agent" in text and "8 node-hours" in text, text
    else:
        assert "1 node each" in text and "1 node-hour per agent" in text, text
        assert re.search(r"worst case\s+1 node-hour\b", text) and re.search(r"cap\s+1 node-hour\b", text), text
    msg = confirm.sign_in_message(SID, row["digest"], json.loads(row["terms"]))
    assert ("cap 8 node-hours;" in msg) if many else ("cap 1 node-hour;" in msg), msg
    assert swarm.terms_digest(json.loads(row["terms"])) == row["digest"]


async def test_the_swarms_basis_counts_its_job_and_nodes_in_words(tmp_path, monkeypatch):
    """The basis the user confirms (part of the signed terms, shown beside the worst case) is written by open_swarm."""
    from tests.test_swarm_phase2 import _ask, _fake_globus, _world

    _fake_globus(monkeypatch)
    ask = await _ask(_world(tmp_path))
    assert ask.phase == "needs_confirmation", ask
    assert "(s)" not in ask.terms.basis and ask.terms.basis.startswith("1 job × 2 nodes × "), ask.terms.basis


# ---- 4. each check of Globus's answer: ✔, or ✘ naming the check and its value ------------------------------------------

def test_a_good_sign_in_shows_three_checks_passed(tmp_path, monkeypatch):
    from hpc_bridge import confirm

    _asked(tmp_path)
    g = _Globus(monkeypatch)
    res = confirm.confirm(SID, sign_in=g.sign_in(), ask=lambda q: "yes", state_dir=tmp_path, say=lambda s: None)
    assert res.ok, res
    (claims,) = g.signed.values()
    assert "✔" in claim_row(res.text, "identity") and "the same as your hpc-bridge login" in claim_row(res.text,
                                                                                                    "identity")
    assert "✔" in claim_row(res.text, "this request") and "nonce" in claim_row(res.text, "this request")
    fresh = claim_row(res.text, "fresh sign-in")
    assert "✔" in fresh and confirm._when(claims["last_authentication"]) in fresh and "after the request" in fresh
    assert "✘" not in res.text, res.text


def _asked_at(state) -> float:
    from hpc_bridge.ledger import Ledger

    led = Ledger.open(state)
    try:
        return float(led.swarm(SID)["requested_at"])
    finally:
        led.close()


@pytest.mark.parametrize("case", ["other_identity", "nonce_missing", "nonce_different", "iat_before", "last_before",
                                  "last_missing", "unverified"])
def test_each_failed_check_is_named_with_its_value(tmp_path, monkeypatch, case):
    from hpc_bridge import confirm

    _asked(tmp_path)
    asked = _asked_at(tmp_path)
    old = int(asked) - 3600
    g = _Globus(monkeypatch)
    sign, reason, label, words, passed = {
        "other_identity": (dict(sub=OTHER), "other_identity", "identity", [OTHER],
                           ["this request", "fresh sign-in"]),
        "nonce_missing": (dict(echo=MISSING), "other_terms", "this request", ["MISSING"],
                          ["identity", "fresh sign-in"]),
        "nonce_different": (dict(echo="0" * 32), "other_terms", "this request", ["DIFFERENT", "000000000000"],
                            ["identity", "fresh sign-in"]),
        "iat_before": (dict(iat=old, last=int(time.time())), "stale_sign_in", "fresh sign-in",
                       ["iat", confirm._when(old)], ["identity", "this request"]),
        "last_before": (dict(last=old), "stale_sign_in", "fresh sign-in", ["last_authentication", confirm._when(old)],
                        ["identity", "this request"]),
        "last_missing": (dict(last=MISSING), "no_last_authentication", "fresh sign-in",
                         ["last_authentication", "MISSING"], ["identity", "this request"]),
        "unverified": (dict(forged=True), "unverified", "signed by Globus", ["ValueError"], []),
    }[case]
    res = confirm.confirm(SID, sign_in=g.sign_in(**sign), ask=lambda q: "yes", state_dir=tmp_path,
                          say=lambda s: None)
    assert not res.ok and res.reason == reason, res
    bad = claim_row(res.text, label)
    assert "✘" in bad and all(w in bad for w in words), (words, bad)
    for ok in passed:
        assert "✔" in claim_row(res.text, ok), (ok, res.text)
    assert res.text.splitlines()[-1].startswith("✘ Not confirmed — "), res.text


@pytest.mark.parametrize("answer", ["no", ""])
def test_a_refusal_is_one_red_cross_line(tmp_path, monkeypatch, answer):
    from hpc_bridge import confirm

    _asked(tmp_path)
    g = _Globus(monkeypatch)
    res = confirm.confirm(SID, sign_in=g.sign_in(), ask=lambda q: answer, state_dir=tmp_path, say=lambda s: None)
    assert res.reason == "declined" and res.text.splitlines()[-1] == "✘ Not confirmed — nothing was written.", res
    gone = confirm.confirm("swm-ffffffffffff", sign_in=g.sign_in(), ask=lambda q: "yes", state_dir=tmp_path,
                           say=lambda s: None)
    assert gone.reason == "unknown_swarm" and gone.text.startswith("✘ Not confirmed — no swarm "), gone


# ---- 5. close: the same marks ----------------------------------------------------------------------------------------

def test_the_close_command_says_its_result_with_a_mark(tmp_path):
    from hpc_bridge import confirm

    _asked(tmp_path)
    said: list[str] = []
    assert confirm.close(SID, state_dir=tmp_path, say=said.append) is True
    assert said[-1].startswith(f"✔ Closed swarm {SID}: nothing of it was submitted"), said
    assert confirm.close("swm-ffffffffffff", state_dir=tmp_path, say=said.append) is False
    assert said[-1].startswith("✘ No swarm 'swm-ffffffffffff'"), said
