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

Review round 1 (red on 5615fb1, green after): no value on the screen is ever cut — a narrow terminal folds a long
account, facility, endpoint or identity onto the next line, never ends it with "…"; the subtitle names the time asked
before the agent's id, which is capped, so a long id cannot push the time or the digest out; combining marks, variation
selectors and blank letters are written out like the other invisible characters, and the agent's id is shown in
printable ASCII; the screen keeps every part of the terms (the endpoint "and nowhere else", the deadline, the dead-man
time, what binds, the exchange note); a cost is never shown below what it is, nor in exponent notation; open_swarm's
own notices count in words as the basis does.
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
AURORA = "qsub -l select=3 -l place=scatter:excl -l walltime=01:00:00 -r n -q capacity -A MyProject"
ANSI = re.compile(r"\x1b\[[0-9;]*m")
MISSING = object()


def _terms(**over) -> dict:
    """A swarm's terms as hpc-bridge writes them (SwarmTerms, as JSON), with `over` in place of any field."""
    from hpc_bridge import swarm
    from hpc_bridge.models import SwarmTerms

    t = SwarmTerms(facility="aurora", scheduler="pbs", coordinator="conv-coordinator-0001", agents=3,
                   nodes_per_agent=1, jobs=1, nodes_per_job=3, walltime="01:00:00", queue="capacity",
                   account="MyProject", request=AURORA, hours_per_agent=1.0, deadline_hours=1.0, cap=3.0,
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
    """The digest leads the subtitle, then the time asked: an 80-column terminal and a 60-character agent id cut the
    line's end (the agent's id), marked."""
    from hpc_bridge import confirm

    _a_terminal(monkeypatch)
    monkeypatch.setenv("COLUMNS", "80")
    row = _asked(tmp_path, coordinator="c" * 60)
    g = _Globus(monkeypatch)
    confirm.confirm(SID, sign_in=g.sign_in(), ask=lambda q: "no", state_dir=tmp_path)
    out = ANSI.sub("", capsys.readouterr().out)
    asked = confirm._when(row["requested_at"], "%Y-%m-%d %H:%M %Z")
    assert f"terms {row['digest'][:12]} · asked {asked} by ccc" in out and "c" * 60 not in out and "…" in out, out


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


# ---- review round 1 (red on 5615fb1) ----------------------------------------------------------------------------------

BOX = re.compile(r"[\s│╭╮╰╯─]")


def _squashed(screen: str) -> str:
    """The screen with its borders and all white space gone: a value folded over lines reads whole again."""
    return BOX.sub("", ANSI.sub("", screen))


def _words(screen: str) -> str:
    """The screen's words in order, its borders gone: a paragraph wrapped in a panel reads as one line."""
    return " ".join(re.sub(r"[│╭╮╰╯─]", " ", ANSI.sub("", screen)).split())


def test_a_narrow_terminal_folds_a_long_value_and_never_cuts_it(tmp_path, monkeypatch, capsys):
    """At 60 columns a 60-character account (as jobs' name check allows), a long facility and the endpoint go onto
    as many lines as they need: each is whole on the screen, and no row of the terms ends in "…"."""
    from hpc_bridge import confirm

    _a_terminal(monkeypatch)
    monkeypatch.setenv("COLUMNS", "60")
    acct = "ABC123456-" + "a" * 40 + "-OTHERPROJ"
    facility = "facility-" + "f" * 70 + "-END"
    req = f"sbatch --nodes=3 --exclusive --time=01:00:00 --no-requeue --partition=compute --account={acct}"
    _asked(tmp_path, request=req, account=acct, scheduler="slurm", facility=facility)
    g = _Globus(monkeypatch)
    confirm.confirm(SID, sign_in=g.sign_in(), ask=lambda q: "no", state_dir=tmp_path)
    out = ANSI.sub("", capsys.readouterr().out)
    for value in (f"--account={acct}", facility, ENDPOINT):
        assert value in _squashed(out), (value, out)
    rows = [ln for ln in out.splitlines() if ln.startswith("│")]
    assert rows and not any("…" in ln for ln in rows), out


def test_a_narrow_terminal_folds_a_failed_checks_value_and_never_cuts_it(tmp_path, monkeypatch, capsys):
    from hpc_bridge import confirm

    _a_terminal(monkeypatch)
    monkeypatch.setenv("COLUMNS", "40")
    _asked(tmp_path)
    g = _Globus(monkeypatch)
    res = confirm.confirm(SID, sign_in=g.sign_in(sub=OTHER), ask=lambda q: "yes", state_dir=tmp_path)
    assert res.reason == "other_identity", res
    out = ANSI.sub("", capsys.readouterr().out)
    checks = out[out.index("Globus sign-in checked"):]
    assert OTHER in _squashed(checks) and USER in _squashed(checks), out
    assert not any("…" in ln for ln in checks.splitlines() if ln.startswith("│")), out


@pytest.mark.parametrize("terminal", [False, True])
def test_a_long_agent_id_never_pushes_out_when_it_asked_or_the_digest(tmp_path, monkeypatch, capsys, terminal):
    """The time asked comes before the agent's id, which is shown to 40 characters: a 400-character id that names a
    time of its own cannot hide the real one, on the screen or in `text`."""
    from hpc_bridge import confirm

    (_a_terminal if terminal else _plain_stdout)(monkeypatch)
    if terminal:
        monkeypatch.setenv("COLUMNS", "100")
    row = _asked(tmp_path, coordinator="agent-at-2026-01-01-00:00-UTC " + "x" * 400)
    g = _Globus(monkeypatch)
    res = confirm.confirm(SID, sign_in=g.sign_in(), ask=lambda q: "no", state_dir=tmp_path)
    out = ANSI.sub("", capsys.readouterr().out)
    asked = confirm._when(row["requested_at"], "%Y-%m-%d %H:%M %Z")
    for screen in (out, res.text):
        assert f"terms {row['digest'][:12]} · asked {asked} by agent-at-2026-01-01-00:00-UTC x" in screen, screen
        assert "x" * 41 not in screen, screen


def test_combining_marks_and_blank_letters_are_written_out_and_the_agent_id_is_ascii(tmp_path, monkeypatch, capsys):
    from hpc_bridge import confirm

    _plain_stdout(monkeypatch)
    strike, cgj, vs16, filler, braille = chr(0x336), chr(0x34F), chr(0xFE0F), chr(0x3164), chr(0x2800)
    _asked(tmp_path, facility=f"aurora{strike * 3}", request=f"qsub{vs16} -r n{filler} -q x{braille}",
           coordinator=f"al{cgj}ice-{chr(0x430)}")                     # U+0430: a Cyrillic a
    g = _Globus(monkeypatch)
    res = confirm.confirm(SID, sign_in=g.sign_in(), ask=lambda q: "no", state_dir=tmp_path)
    out = capsys.readouterr().out
    for raw in (strike, cgj, vs16, filler, braille, chr(0x430)):
        assert raw not in out and raw not in res.text, (hex(ord(raw)), out)
    for written in ("aurora\\u0336\\u0336\\u0336", "qsub\\ufe0f -r n\\u3164 -q x\\u2800", "al\\u034fice-\\u0430"):
        assert written in out and written in res.text, (written, out)


def test_the_screen_keeps_every_part_of_the_terms(tmp_path, monkeypatch):
    """Nothing the terms say is dropped: where the job is submitted (that endpoint, nowhere else), the job line, the
    agents, the worst case and its basis, the cap, the deadline, the dead-man time, what binds, the exchange note."""
    from hpc_bridge import confirm, swarm

    _asked(tmp_path)
    g = _Globus(monkeypatch)
    res = confirm.confirm(SID, sign_in=g.sign_in(), ask=lambda q: "no", state_dir=tmp_path, say=lambda s: None)
    words = _words(res.text)
    for part in (f"endpoint {ENDPOINT}, nowhere else", AURORA, "3, 1 node each, sharing one job",
                 "3 node-hours (1 job × 3 nodes × 1 per node-hour × 1 h)", "cap 3 node-hours",
                 "deadline 1 h from your sign-in",
                 "dead-man 15 min: with no word from hpc-bridge that long, the job ends itself",
                 " ".join(swarm.BINDS.split()),
                 "Your sign-in also lets the swarm's nodes reach the Academy exchange, until the swarm ends."):
        assert part in words, (part, words)


def test_the_worst_case_says_the_allocation_s_own_unit_as_the_agent_s_notice_does(tmp_path, monkeypatch):
    """The user's yes is given on this screen: its worst case says the allocation's own unit where the terms carry one
    (terms.cost_words, the one writer the agent's notice uses), its text shown as the rest of the terms are. Red on
    c6fdee72: the notice said it, this screen did not."""
    from types import SimpleNamespace

    from hpc_bridge import confirm
    from hpc_bridge.terms import cost_words

    over = dict(unit="billing units", worst_case=1050.0, cap=1050.0, max_charge=1.05, charge_unit="GPU-hours",
                basis="1 job x 1.05 h", charge_basis="1 job x 1.05 h = 1050 billing units, 1000 per GPU-hour")
    _asked(tmp_path, **over)
    g = _Globus(monkeypatch)
    res = confirm.confirm(SID, sign_in=g.sign_in(), ask=lambda q: "no", state_dir=tmp_path, say=lambda s: None)
    said = cost_words(SimpleNamespace(**over), over["unit"])
    assert "1.05 GPU-hours" in said and f"worst case 1050 billing units{said} (1 job x 1.05 h)" in _words(res.text), \
        res.text


def test_the_allocation_s_unit_on_the_screen_is_shown_never_obeyed(tmp_path, monkeypatch, capsys):
    """The unit's name is a facility's listing's text: a character the screen would act on is written as its escape,
    as every other part of the terms is."""
    from hpc_bridge import confirm

    _plain_stdout(monkeypatch)
    _asked(tmp_path, unit="billing units", max_charge=3.0, charge_unit=f"S{chr(0x202E)}U{chr(27)}[2K",
           charge_basis="x")
    g = _Globus(monkeypatch)
    res = confirm.confirm(SID, sign_in=g.sign_in(), ask=lambda q: "no", state_dir=tmp_path)
    out = capsys.readouterr().out
    for text in (out, res.text):
        assert chr(0x202E) not in text and f"{chr(27)}[2K" not in text and "S\\u202eU\\x1b[2K" in _words(text), text


def test_a_cost_is_never_shown_below_what_it_is_nor_in_exponent_notation(tmp_path, monkeypatch):
    from hpc_bridge import confirm

    row = _asked(tmp_path, worst_case=133.3334, cap=1234564.0, hours_per_agent=1 / 3)
    g = _Globus(monkeypatch)
    res = confirm.confirm(SID, sign_in=g.sign_in(), ask=lambda q: "no", state_dir=tmp_path, say=lambda s: None)
    words = _words(res.text)
    assert "worst case 133.34 node-hours" in words and "cap 1234564 node-hours" in words, words
    assert "0.34 node-hours per agent" in words and "e+" not in words, words
    msg = confirm.sign_in_message(SID, row["digest"], json.loads(row["terms"]))
    assert "cap 1234564 node-hours;" in msg, msg


@pytest.mark.parametrize("nodes", [1, 3])
def test_open_swarms_own_notices_count_in_words(tmp_path, nodes):
    """The agent is told what the user is shown: `1 job`, `3 nodes`, never `job(s)` or `node(s)`."""
    from hpc_bridge import swarm
    from hpc_bridge.models import JobInfo

    row = _asked(tmp_path, nodes_per_job=nodes)
    asked = swarm._question(row)
    assert "job(s)" not in (asked.notice or "") and ", 1 job, worst case" in (asked.notice or ""), asked.notice
    job = JobInfo(job_id="j-1", native_id="123.pbs", source="swarm", state="RUNNING")
    opened = swarm._open_answer(row, time.time() + 3600, job)
    want = "(1 node, queue capacity)" if nodes == 1 else "(3 nodes, queue capacity)"
    assert "node(s)" not in (opened.notice or "") and want in (opened.notice or ""), opened.notice
