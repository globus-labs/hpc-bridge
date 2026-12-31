"""`hpc-bridge confirm <swarm_id>`: the user's own yes to a swarm (swarm phase 2; vault `Planned/Agent swarms.md` §7,
D16, D18).

What it is: a command the USER runs in their own terminal. It shows the swarm's terms (the job line, the worst case, the
cap, the deadline), asks, then opens a fresh Globus sign-in in their browser — `prompt=login`, so their password and
MFA, which no agent can supply — bound to this swarm and these terms by a nonce; the sign-in page names the job line,
cap and deadline. When Globus's signed token says the sign-in is the same identity hpc-bridge's login holds, carries
this swarm's nonce (bound to its random id and its terms' digest) and was issued after the swarm was asked for (`iat`;
Globus's clock may differ from this machine's by up to `swarm.SKEW_S`), it writes a confirmation to the ledger with
the token, which the server verifies every time it takes the swarm to be open; the token is deleted when the swarm
closes. The coordinator's next `open_swarm(swarm_id=…)` opens the swarm. Globus's id_tokens carry no `auth_time` (the
live check of 2026-12-02): that the identity provider asked for the credentials again is Globus's guarantee for
`prompt=login` (observed), not something this command can check. After the sign-in it shows each check of Globus's
answer — ✔, or ✘ with the claim and the value found — never the token.

The screen (the user's mockup of 2026-12-08): on a terminal, Rich panels — the terms in one, headed What runs, What it
can cost and When it ends; the checks in another — and a ✔ or ✘ result line. Off a terminal (a pipe, a capture) it is
the same screen as plain text, no colour codes: what `ConfirmResult.text` keeps. Every value from the swarm's row or
its terms is shown as written (`_shown`): never parsed as markup, its control characters written out.

`hpc-bridge close <swarm_id>`: the user ends a swarm (its coordinator gone, or one opened by mistake).

From the plugin: the `confirm_command` open_swarm answers (the plugin venv's own `hpc-bridge`), or
`uv run --directory <plugin folder> hpc-bridge confirm <swarm_id>`.
"""
from __future__ import annotations

import argparse
import io
import json
import os
import sys
import time
import unicodedata
import webbrowser
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from rich import box
from rich.console import Console, Group, RenderableType
from rich.panel import Panel
from rich.rule import Rule
from rich.table import Table
from rich.text import Text

from . import swarm, swarm_sched
from .ledger import Ledger, SwarmTermsChanged
from .sched_adapter import adapter_for

# what the sign-in asks Globus for: the identity (the id_token) and — stage B round 3 — the exchange's scope, so the
# same sign-in is the user's consent to the exchange and gives the swarm its exchange token; no refresh token
SCOPES = "openid profile"


@dataclass
class SignedIn:
    """What a sign-in returns: the id_token Globus issued (checked by `swarm.verify_id_token`), and the exchange's
    token the same sign-in gave (and when it expires), if any."""

    id_token: str
    exchange_token: str | None = None
    exchange_expires_at: float | None = None


@dataclass
class ConfirmResult:
    """`ok`: the confirmation was written. `reason` (when not): stale_sign_in | other_identity | other_terms |
    terms_changed | not_requested | declined | unknown_swarm | unverified | sign_in_failed | no_last_authentication.
    `text`: what the command said, as plain text (no colour codes); its last line is the result."""

    ok: bool
    reason: str | None
    swarm_id: str
    digest: str | None
    text: str


def sign_in(*, nonce: str, identity: str | None, message: str) -> SignedIn:
    """A FRESH Globus sign-in in the user's browser, with the Compute SDK's client id (the one hpc-bridge's login uses):
    prompt=login (the identity provider asks again even with a live session), the identity hpc-bridge's login holds
    required, the nonce in the request. It asks for the exchange's scope too (exchange.exchange_scope()): one sign-in
    is the user's consent to the exchange and the swarm's token for it. The browser shows a code; the user pastes it
    here. Nothing is stored here."""
    from globus_compute_sdk.sdk.auth.globus_app import DEFAULT_CLIENT_ID
    from globus_sdk import NativeAppAuthClient

    from .exchange import exchange_scope

    xscope = exchange_scope()
    client = NativeAppAuthClient(client_id=DEFAULT_CLIENT_ID, app_name="hpc-bridge confirm")
    client.oauth2_start_flow(SCOPES + (f" {xscope[1]}" if xscope else ""), refresh_tokens=False)
    kw: dict[str, Any] = {"prompt": "login", "session_message": message, "query_params": {"nonce": nonce}}
    if identity:
        kw["session_required_identities"] = [identity]
    url = client.oauth2_get_authorize_url(**kw)
    con = _console()
    con.print(Text("\nSign in to Globus in your browser (it opens now; if not, open this link):", style="dim"))
    con.print(Text(f"  {url}\n"), soft_wrap=True)     # never wrapped by us: the link copies as one line
    try:
        webbrowser.open(url)
    except Exception:  # noqa: BLE001 - the link is printed
        pass
    code = con.input(Text("Paste the code Globus shows after you sign in: ", style="bold")).strip()
    tokens = client.oauth2_exchange_code_for_tokens(code)
    x = (getattr(tokens, "by_resource_server", None) or {}).get(xscope[0]) if xscope else None
    return SignedIn(id_token=str(tokens["id_token"]),
                    exchange_token=str(x["access_token"]) if x and x.get("access_token") else None,
                    exchange_expires_at=float(x["expires_at_seconds"]) if x and x.get("expires_at_seconds") else None)


def _when(t: Any, fmt: str = "%Y-%m-%d %H:%M:%S %Z") -> str:
    try:
        return time.strftime(fmt, time.localtime(float(t)))
    except (TypeError, ValueError):
        return "?"


# ---- the screen: Rich on a terminal, the same as plain text everywhere else ------------------------------------------
# Every value from the swarm's row or its terms — the agent's request: its job line, queue and account, the facility,
# the agent's id — goes on the screen as a Rich `Text` (never parsed as markup), with its control and invisible
# characters written out (`_shown`): a crafted value can neither restyle, hide nor reorder what the user approves. A
# value too long for its line folds onto the next (`overflow="fold"`): nothing on this screen is ever cut short.

TERMS_WIDTH = 100   # the terms panel's width, unless its job line needs more (a narrower terminal wraps it)
_LABEL_WIDTH = 12   # the terms' label column
_INSET = 2 + 2 * 2 + 2   # around the job line in its panel: the borders, the padding either side, the label's gap
_PLAIN_WIDTH = 1000  # the plain text's page: wider than any panel here, so each keeps its own width
_AGENT_SHOWN = 40   # the most of the agent's own id the subtitle shows (it names the agent; it binds nothing)
# letters and symbols that draw nothing (Hangul fillers, the blank braille pattern): written out as the invisible are
_BLANK = frozenset(map(chr, (0x115F, 0x1160, 0x3164, 0xFFA0, 0x2800)))


def _console() -> Console:
    """This terminal: styled when it is one (Rich honours NO_COLOR, FORCE_COLOR and TERM=dumb). Nothing is read as
    markup or emoji codes, and nothing is highlighted that is not styled here."""
    return Console(highlight=False, markup=False, emoji=False)


def _visible(c: str) -> bool:
    """Does `c` draw as itself? Not a control or format character, a separator other than the space, a combining mark
    (one stacks on its neighbour; a variation selector or U+034F draws nothing), or a blank letter."""
    return c.isprintable() and unicodedata.category(c) not in ("Mn", "Me") and c not in _BLANK


def _shown(value: Any, *, ascii_only: bool = False) -> str:
    """A value as the user reads it: every character that does not draw as itself (an escape sequence, a newline, a
    right-to-left override, a combining mark, a blank letter) written out as its escape — with `ascii_only` (the agent's
    own id, free-form), every character but printable ASCII."""
    return "".join(c if (" " <= c <= "~" if ascii_only else _visible(c)) else c.encode("unicode_escape").decode("ascii")
                   for c in str(value))


def _plain(screen: RenderableType) -> str:
    """`screen` as plain text, no colour codes: what `ConfirmResult.text` keeps, a `say` given gets and a stdout that
    is not a terminal shows. A line of text stays one line."""
    if isinstance(screen, Text):
        return screen.plain
    page = io.StringIO()
    Console(file=page, width=_PLAIN_WIDTH, color_system=None, force_terminal=False, legacy_windows=False,
            highlight=False, markup=False, emoji=False).print(screen)
    return page.getvalue().rstrip("\n")


def _put(screen: RenderableType, say: Callable[[str], None] | None) -> str:
    """Show `screen`, and return its plain text: to `say` when one is given; else on this terminal, styled when it is
    one, or as the plain text when it is not (a pipe, a capture). Never a crash on a terminal whose encoding cannot
    print a character: the screen's own marks are already in its ASCII (`_mark`), and Rich draws its boxes in ASCII
    there; anything else it cannot print (Rich's own … on a narrow terminal, a value's letter) gets the plain text,
    that character as `?`."""
    plain = _plain(screen)
    if say is not None:
        say(plain)
        return plain
    con = _console()
    if con.is_terminal:
        try:
            con.print(screen)
            return plain
        except UnicodeEncodeError:   # nothing was written: Rich encodes the whole screen before it writes
            pass
    enc = getattr(sys.stdout, "encoding", None) or "utf-8"
    print(plain.encode(enc, "replace").decode(enc), flush=True)
    return plain


# The screen's own marks, and what stands in for each on a terminal whose encoding cannot print it (latin-1, a C
# locale's ascii), chosen before anything is drawn (`_mark`) so the layout is Rich's own.
_MARKS = {"ok": ("✔", "OK"), "no": ("✘", "X"), "more": ("…", "..."), "rule": ("─", "-"), "dash": ("—", "-"),
          "times": ("×", "x"), "dot": ("·", "-")}


def _mark(name: str) -> str:
    """One of the screen's marks as this terminal prints it: its own, or its ASCII stand-in where the terminal's
    encoding cannot print it (on a pipe or a capture, stdout's)."""
    mark, ascii_mark = _MARKS[name]
    try:
        mark.encode(_console().encoding)
    except (UnicodeEncodeError, LookupError):
        return ascii_mark
    return mark


def _answer(question: Text, ask: Callable[[str], str], say: Callable[[str], None] | None) -> str:
    """The user's answer to `question`: asked styled on this terminal, else `ask` gets it as plain text."""
    if say is None and (con := _console()).is_terminal:
        con.print()
        con.print(question, end="")
        return ask("")
    return ask("\n" + question.plain)


def _n(count: Any, word: str) -> str:
    """`1 node`, `2 nodes`."""
    return f"{_shown(count)} {word}" + ("" if count == 1 else "s")


def _amount(value: float, unit: str) -> str:
    """`1 node-hour`, `2.5 node-hours`, `3 SU`: a cost as the user approves it — `swarm.amount`, the figure the agent's
    own notices say too: rounded UP to 2 decimals, never in exponent notation, the unit singular for 1."""
    return swarm.amount(value, _shown(unit))


def _one_line(value: Any) -> str:
    """A free-form name (the facility) as the user reads it: printable ASCII only, as the agent's id is — any other
    character, a tab or a newline included, written out as its escape — and its whitespace collapsed: a run of spaces
    is one space, none at either end. So no padding can fold it into lines that read as rows of their own
    (connect_facility refuses such a name; a row recorded before it did may hold one)."""
    return _shown(" ".join(w for w in str(value).split(" ") if w), ascii_only=True)


def _section(title: str, rows: list[tuple[str, Text]]) -> Group:
    """A heading, then its label/value rows (the labels dim)."""
    grid = Table.grid(padding=(0, 2))
    grid.add_column(style="dim", no_wrap=True, min_width=_LABEL_WIDTH)
    grid.add_column(overflow="fold")
    for label, value in rows:
        grid.add_row(Text(label), value)
    return Group(Text(title, style="bold"), grid)


def _terms_screen(sid: str, row: dict[str, Any], terms: dict[str, Any]) -> Panel:
    """The terms the user approves: what runs, what it can cost, when it ends, then what the cap cannot bind. The
    subtitle: the terms' digest (the sign-in page shows it too), when they were asked for, and by which agent — its id
    last and at most _AGENT_SHOWN characters, so it never pushes the digest or the time out (a narrow terminal cuts
    the end of the line, marked …)."""
    from .terms import cost_words

    n_jobs, slices = terms["jobs"], terms.get("slices_per_node") or 1
    job = Text(_shown(terms["request"]), style="cyan")
    if n_jobs != 1:
        job = Text.assemble(f"{_shown(n_jobs)} {_mark('times')} ", job)
    where = Text.assemble((_one_line(terms.get("facility") or "unknown"), "bold"))
    where.append((f"  endpoint {_shown(row['endpoint_id'])}" if row.get("endpoint_id") else "") + ", nowhere else",
                 style="dim")
    sharing = "one job" if n_jobs == 1 else f"{_shown(n_jobs)} jobs"
    grows = terms.get("max_jobs", n_jobs) > n_jobs   # (terms asked for under 0.3.0 have neither key)
    agents = Text(f"{'at most ' if grows else ''}{_shown(terms['agents'])}, "
                  f"{_n(terms['nodes_per_agent'], 'node' if slices == 1 else 'share')} each, sharing "
                  f"{'its jobs' if grows else sharing}; at most "
                  f"{_amount(terms['hours_per_agent'], 'node-hours')} per agent")
    runs = [("facility", where), ("job" if n_jobs == 1 else "jobs", job)]
    if grows:
        runs += [("may grow", Text(f"to {_n(terms['max_nodes'], 'node')} at once and {_n(terms['max_jobs'], 'job')} in "
                                   "all, with no new sign-in, within the cap below", style="bold yellow"))]
    if slices > 1:
        gpus = terms.get("gpus_per_slice")
        runs += [("shares", Text(f"each node is cut into {_shown(slices)}"
                                 + ("" if gpus is None else f", with {_n(gpus, 'GPU')} each")))]
    # in the allocation's own unit too, where the terms say it, as the agent's notice does (swarm._question)
    worst = Text.assemble((_amount(terms["worst_case"], terms["unit"]), "bold yellow"),
                          _shown(cost_words(SimpleNamespace(**terms), terms["unit"])),
                          (f"  ({_shown(terms['basis'])})", "dim"))
    dead_man = _shown(terms.get("dead_man_minutes", 60))
    # how the deadline counts (from the sign-in, queue wait included) and the billed start-up, as the terms say them
    ends = [("deadline", Text(f"{terms['deadline_hours']:g} h from your sign-in"))]
    ends += [("queue wait", Text(_shown(terms["deadline_counts"])))] if terms.get("deadline_counts") else []
    ends += [("dead-man", Text(f"{dead_man} min: with no word from hpc-bridge that long, the job ends itself"))]
    cost = [("worst case", worst), ("cap", Text(_amount(terms["cap"], terms["unit"]), style="bold yellow"))]
    cost += [("start-up", Text(_shown(terms["start_up"])))] if terms.get("start_up") else []
    body = Group(
        _section("What runs", [*runs, ("agents", agents)]),
        Text(),
        _section("What it can cost", cost),
        Text(),
        _section("When it ends", ends),
        Text(),
        Rule(characters=_mark("rule"), style="dim"),
        Text(_shown(terms["binds"]), style="italic dim"),
        Text("Your sign-in also lets the swarm's nodes reach the Academy exchange, until the swarm ends.", style="dim"),
    )
    dot = _mark("dot")
    title = Text.assemble(("hpc-bridge", "bold"), f" {dot} confirm swarm ", (_shown(sid), "bold"))
    who = _shown(terms.get("coordinator") or "the one agent", ascii_only=True)
    if len(who) > _AGENT_SHOWN:
        who = who[: _AGENT_SHOWN - 1] + _mark("more")
    subtitle = Text(f"terms {_shown(row['digest'])[:12]} {dot} asked "
                    f"{_when(row['requested_at'], '%Y-%m-%d %H:%M %Z')} by {who}", style="dim", overflow="ellipsis")
    return Panel(body, title=title, subtitle=subtitle, box=box.ROUNDED, border_style="blue", padding=(1, 2),
                 width=max(TERMS_WIDTH, _LABEL_WIDTH + job.cell_len + _INSET))


def _checks(claims: dict[str, Any], *, identity: str, nonce: str, asked: float) -> list[tuple[bool, str, str]]:
    """Each check of Globus's verified answer, as (passed, the check, what was found) — the checks `confirm` refuses
    on, in the screen's order; a failed one names the claim and its value."""
    sub, got = claims.get("sub"), claims.get("nonce")
    iat, last = swarm._seconds(claims.get("iat")), swarm._seconds(claims.get("last_authentication"))
    stale = []
    if not swarm.fresh(iat, asked):
        stale.append("Globus sent no time it issued the token (iat MISSING)" if iat is None else
                     f"token issued {_when(iat)} (iat), not between the request at {_when(asked)} and now")
    if last is None:
        stale.append("Globus sent no time of your last sign-in (last_authentication MISSING)")
    elif not swarm.fresh(last, asked):
        stale.append(f"your last sign-in {_when(last)} (last_authentication), not between the request at "
                     f"{_when(asked)} and now")
    if got == nonce:
        echoed = "Globus echoed this swarm's nonce"
    elif got is None:
        echoed = "nonce MISSING: Globus echoed none"
    else:
        more = _mark("more")
        echoed = f"nonce DIFFERENT: Globus echoed {str(got)[:12]}{more}, this swarm's is {nonce[:12]}{more}"
    return [
        (sub == identity, "identity", "the same as your hpc-bridge login" if sub == identity else
         f"ANOTHER identity: {sub} (hpc-bridge's login holds {identity})"),
        (got == nonce, "this request", echoed),
        (not stale, "fresh sign-in", "; ".join(stale) or f"{_when(last)}, after the request"),
    ]


def _checks_screen(checks: list[tuple[bool, str, str]]) -> Panel:
    """'Globus sign-in checked': a row per check, ✔ when it passed, ✘ in red with what was found when it failed."""
    grid = Table.grid(padding=(0, 2))
    grid.add_column(no_wrap=True)
    grid.add_column(style="dim", no_wrap=True)
    grid.add_column(overflow="fold")
    for ok, label, found in checks:
        grid.add_row(Text(_mark("ok"), style="bold green") if ok else Text(_mark("no"), style="bold red"),
                     Text(label), Text(_shown(found), style="" if ok else "red"))
    return Panel(grid, title=Text("Globus sign-in checked"), box=box.ROUNDED, expand=False,
                 border_style="green" if all(ok for ok, _, _ in checks) else "red")


def _result(ok: bool, lead: str, rest: str = "") -> Text:
    """A result line: `✔ lead` in bold green, or `✘ lead` in bold red, then the rest as written."""
    return Text.assemble((f"{_mark('ok' if ok else 'no')} {lead}", "bold green" if ok else "bold red"), _shown(rest))


# Globus Auth shows `session_message` on its sign-in page. Neither the SDK nor its docs (as installed) state a length
# limit; it rides in the authorize URL's query, so it is kept to this many characters — the scheduler line shortened
# first, the swarm id, cap, deadline and digest always whole.
SESSION_MESSAGE_MAX = 255


def sign_in_message(swarm_id: str, digest: str, terms: dict[str, Any]) -> str:
    """What the browser's sign-in page says: the swarm, the machine, its job line, how far it may grow, cap, deadline
    and the terms' digest
    — at most SESSION_MESSAGE_MAX characters in every case: the job line is shortened first, then anything else but
    the digest."""
    end = f"; terms {digest[:12]}"
    grows = terms.get("max_jobs", terms["jobs"]) > terms["jobs"]
    tail = (f"; may grow to {_n(terms['max_nodes'], 'node')}, {_n(terms['max_jobs'], 'job')}" if grows else "") + (
        f"; cap {_amount(terms['cap'], terms['unit'])}; deadline {terms['deadline_hours']:g} h")
    head = f"hpc-bridge: confirm swarm {swarm_id} on {_one_line(terms.get('facility'))}: {terms['jobs']} × "
    line = str(terms["request"])
    room = SESSION_MESSAGE_MAX - len(head) - len(tail) - len(end)
    if len(line) > room:
        line = line[: max(room - 1, 0)] + "…"
    body = head + line + tail
    if len(body) + len(end) > SESSION_MESSAGE_MAX:   # a long unit name, say: cut it, keep the digest
        body = body[: SESSION_MESSAGE_MAX - len(end) - 1] + "…"
    return body + end


def confirm(swarm_id: str, *, sign_in: Callable[..., SignedIn], ask: Callable[[str], str],
            state_dir: str | Path | None = None, say: Callable[[str], None] | None = None) -> ConfirmResult:
    """Show the terms, ask, sign in afresh, check, write the confirmation (see the module doc). `say`: where each part
    goes, as plain text (a log, a test); None, this terminal."""
    said: list[str] = []

    def out(screen: RenderableType) -> None:
        said.append(_put(screen, say))

    def done(ok: bool, reason: str | None, digest: str | None, why: str) -> ConfirmResult:
        out(_result(True, "Confirmed:", f" {why}") if ok else
            _result(False, "Not confirmed", f" {_mark('dash')} {why}"))
        return ConfirmResult(ok=ok, reason=reason, swarm_id=swarm_id, digest=digest, text="\n".join(said))

    led = Ledger.open(state_dir)
    try:
        row = led.swarm(swarm_id)
        if row is None:
            return done(False, "unknown_swarm", None, f"no swarm {swarm_id!r} in {led.path}: check the id (and "
                        "--state-dir, if the server uses HPC_BRIDGE_STATE_DIR).")
        digest = str(row["digest"])
        if row["state"] != "requested":
            return done(False, "not_requested", digest, f"swarm {swarm_id} is {row['state']}: there is nothing to "
                        "confirm. A new swarm is asked for with open_swarm.")
        terms = json.loads(row["terms"])
        if swarm.terms_digest(terms) != digest:
            return done(False, "terms_changed", digest, "the swarm's recorded terms do not match their digest. Ask "
                        "the agent to ask for the swarm again.")
        out(_terms_screen(swarm_id, row, terms))
        answer = _answer(Text.assemble(("Confirm these terms with a fresh Globus sign-in in your browser?", "bold"),
                                       " Type ", ("yes", "bold green"), " to go on: "), ask, say)
        if answer.strip().lower() not in ("yes", "y"):
            return done(False, "declined", digest, "nothing was written.")
        nonce = swarm.confirm_nonce(swarm_id, digest)
        try:
            got = sign_in(nonce=nonce, identity=row["identity"], message=sign_in_message(swarm_id, digest, terms))
        except (Exception, KeyboardInterrupt) as exc:  # noqa: BLE001 - a bad code, Ctrl-C, no input: said, no traceback
            if isinstance(exc, KeyboardInterrupt):
                why = "cancelled"
            elif isinstance(exc, EOFError):
                why = "no input"
            else:
                why = f"{type(exc).__name__}: {' '.join(str(exc).split())}"[:160]
            return done(False, "sign_in_failed", digest, f"the Globus sign-in did not complete ({why}). Run the "
                        "command again to retry.")
        try:
            claims = swarm.verify_id_token(got.id_token)
        except Exception as exc:  # noqa: BLE001 - any failure to verify is no confirmation
            out(_checks_screen([(False, "signed by Globus", f"could not be verified: {type(exc).__name__}")]))
            return done(False, "unverified", digest, f"Globus's answer could not be verified ({type(exc).__name__}).")
        sub, got_nonce, iat = claims.get("sub"), claims.get("nonce"), claims.get("iat")
        asked = float(row["requested_at"])
        last = swarm._seconds(claims.get("last_authentication"))
        out(_checks_screen(_checks(claims, identity=row["identity"], nonce=nonce, asked=asked)))
        if sub != row["identity"]:
            return done(False, "other_identity", digest, "that sign-in is another Globus identity than the one "
                        "hpc-bridge's login holds. Run the command again and sign in as that identity.")
        if not swarm.fresh(swarm._seconds(iat), asked):
            return done(False, "stale_sign_in", digest, "Globus's token was not issued between the swarm's request "
                        "and now (its iat; Globus's clock may differ from this machine's by up to "
                        f"{swarm.SKEW_S / 60:g} minutes). Run the command again.")
        if last is None:
            return done(False, "no_last_authentication", digest, "Globus's token carries no last_authentication (its "
                        "time of your last sign-in), so a fresh sign-in is not shown. Run the command again.")
        if not swarm.fresh(last, asked):
            return done(False, "stale_sign_in", digest, "your last sign-in (last_authentication) was not made after "
                        "the swarm was asked for: Globus reused an earlier session. Run the command again and enter "
                        "your credentials.")
        if got_nonce != nonce:
            return done(False, "other_terms", digest, "that sign-in was not made for these terms (its nonce). Run the "
                        "command again.")
        try:
            led.add_swarm_confirm(swarm_id, digest=digest, identity=str(sub), nonce=str(got_nonce), iat=iat,
                                  exp=claims.get("exp"), id_token=got.id_token,
                                  exchange_token=got.exchange_token, exchange_expires=got.exchange_expires_at)
        except SwarmTermsChanged as exc:
            return done(False, "terms_changed", digest, f"{exc}. Ask the agent to show you the new terms.")
        return done(True, None, digest, f"swarm {swarm_id} on the terms above. Tell the agent; its next "
                    f"open_swarm(swarm_id=\"{swarm_id}\") opens it.")
    finally:
        led.close()


def _login_runner_for(row: dict[str, Any]) -> Callable[[str], str]:   # pragma: no cover - needs the live endpoint
    """The swarm's endpoint's free login shape, from the user's terminal (a Globus Compute task, as the server's)."""
    from .runner import GlobusRunner
    from .shapes import plain_login_config

    runner = GlobusRunner(str(row["endpoint_id"]), user_endpoint_config=plain_login_config(), timeout=120.0)

    def run(cmd: str) -> str:
        res = runner.submit(cmd).result(timeout=180)
        return str(getattr(res, "stdout", "") or "")

    return run


def close(swarm_id: str, *, state_dir: str | Path | None = None, say: Callable[[str], None] | None = None,
          run_login: Callable[[str], str] | None = None) -> bool:
    """`hpc-bridge close <swarm_id>`: the user ends a swarm (its coordinator gone, or a swarm opened by mistake): its
    confirmations' tokens deleted, every server's roles for it lift, and its jobs — if it has any — are ended the way
    every close path ends them (swarm_sched.begin_end/after_end): `qdel <its id>` over its endpoint's login shape,
    printed. When that cannot run (the endpoint offline), the swarm stays `closing` and the command prints the qdel for
    the user to run, and the dead-man bound; so does a qdel the scheduler did not take (it failed: hpc-bridge's loop
    sends it again), and a job whose submit had no answer yet is named. True once it is closed (at once where none of
    its jobs is left) or the scheduler took each qdel (`swarm_sched.after_end`): its one line starts ✔, else ✘. `say`:
    where that line goes, as plain text; None, this terminal."""
    def done(ok: bool, message: str) -> bool:
        _put(_result(ok, "", message), say)
        return ok

    led = Ledger.open(state_dir)
    try:
        row = led.swarm(swarm_id)
        if row is None:
            return done(False, f"No swarm {swarm_id!r} in {led.path}: check the id (and --state-dir).")
        if row["state"] == "closed":
            return done(True, f"Swarm {swarm_id} was already closed ({row.get('close_reason') or 'ended'}).")
        if not row.get("job_id"):
            led.close_swarm(swarm_id, reason="closed by the user (hpc-bridge close)")
            return done(True, f"Closed swarm {swarm_id}: nothing of it was submitted, and its other agents are no "
                        "longer refused.")
        ends = swarm_sched.begin_end(led, swarm_id, "closed by the user (hpc-bridge close)")
        row = led.swarm(swarm_id) or row
        if row["state"] != "closed" and swarm_sched.first_job(led, row) is None:
            return done(False, f"Swarm {swarm_id} is closing: its job is still being submitted, and the server that "
                        "submits it ends it. Run `hpc-bridge close` again shortly.")
        left = led.swarm_jobs(swarm_id, left=True)
        if not left:
            led.finish_swarm(swarm_id, reason="its jobs ended")
            return done(True, f"Closed swarm {swarm_id}: none of its jobs is left, and nothing of it bills.")
        unsent = [j["id"] for j in left if not swarm_sched._native(j)]
        said = [_end_job(led, row, end, run_login) for end in ends]
        said += [(False, f"The submit of its job {j} had no answer yet, so it may be queued or running: hpc-bridge "
                         f"looks for it by its name (hpcb-{j}) and ends it.") for j in unsent]
        return done(all(ok for ok, _ in said), " ".join(message for _, message in said))
    finally:
        led.close()


def _end_job(led: Ledger, row: dict[str, Any], end: swarm_sched.Ending,
             run_login: Callable[[str], str] | None) -> tuple[bool, str]:
    """One job of swarm `row` ended, for `close`: whether the scheduler took its qdel, and what the user is told."""
    sid, native = row["id"], end.native
    word = adapter_for(json.loads(row["terms"]).get("scheduler")).cancel
    dead_man = int(json.loads(row["terms"]).get("dead_man_minutes") or 60)
    yourself = (f"End its job yourself on the facility: {word} {native}. Otherwise hpc-bridge sends it on its next "
                f"look, or its counterparts end it within {dead_man} minutes (its dead-man time) of hpc-bridge's "
                "last renewal, and its walltime at the latest.")
    try:
        out = (run_login or _login_runner_for(row))(end.cmd)
    except Exception as exc:  # noqa: BLE001 - the user is told what to run instead
        return False, (f"Swarm {sid} is closing, but its endpoint could not be reached ({type(exc).__name__}: {exc}). "
                       + yourself)
    gone = swarm_sched.after_end(led, sid, end, out)
    if end.qdel and (led.job(end.job) or {}).get("stop") == "qdel_due":   # the scheduler did not take it
        return False, f"Swarm {sid} is closing, but {swarm_sched.qdel_failed(word, native, out)}. " + yourself
    head = f"Sent `{word} {native}` for swarm {sid}: " if end.qdel else f"Swarm {sid}: "
    if gone is None:      # the qdel was taken (now or before); the listing after it was not read
        return True, head + ("the scheduler's listing could not be read yet; the swarm is closing until it lists its "
                             "job no more.")
    if gone:
        closed = (led.swarm(sid) or {}).get("state") == "closed"
        return True, head + ("the scheduler lists its job no more; the swarm is "
                             + ("closed." if closed else "closing until its other jobs are gone."))
    return True, head + "the scheduler still lists its job (ending); the swarm is closing until it is gone."


def _args(prog: str, what: str, argv: list[str] | None) -> argparse.Namespace | None:
    p = argparse.ArgumentParser(prog=prog, description=what)
    p.add_argument("swarm_id", help="the swm-… id the agent showed you")
    p.add_argument("--state-dir", default=None, help="hpc-bridge's state directory (its HPC_BRIDGE_STATE_DIR)")
    p.add_argument("--exchange-url", default=None, help="the server's HPC_BRIDGE_EXCHANGE_URL (default: none set)")
    p.add_argument("--exchange-scope", default=None, help="the server's HPC_BRIDGE_EXCHANGE_SCOPE (default: none set)")
    args = p.parse_args(argv)
    for env, value in (("HPC_BRIDGE_EXCHANGE_URL", args.exchange_url), ("HPC_BRIDGE_EXCHANGE_SCOPE",
                                                                         args.exchange_scope)):
        # the server's, which the command it gave carries: the sign-in asks for what the submit uses — never this
        # terminal's own (`default`: the server sets none; a command from an earlier build may carry neither)
        if value == "default":
            os.environ.pop(env, None)
        elif value:
            os.environ[env] = value
    if not swarm.SWARM_ID.match(args.swarm_id):
        print(f"{args.swarm_id!r} is not a swarm id (swm- and 12 hex digits)", file=sys.stderr)
        return None
    return args


def main(argv: list[str] | None = None) -> int:
    """`hpc-bridge confirm <swarm_id> [--state-dir DIR]`: 0 once confirmed, 1 when not, 2 on a usage error."""
    args = _args("hpc-bridge confirm", "Confirm a swarm hpc-bridge asked for, with a fresh Globus sign-in in your "
                 "browser.", argv)
    if args is None:
        return 2
    res = confirm(args.swarm_id, sign_in=sign_in, ask=input, state_dir=args.state_dir)
    return 0 if res.ok else 1


def close_main(argv: list[str] | None = None) -> int:
    """`hpc-bridge close <swarm_id> [--state-dir DIR]`: 0 once closed, 1 when not, 2 on a usage error."""
    args = _args("hpc-bridge close", "End a swarm hpc-bridge opened (nothing of it is submitted in this version).",
                 argv)
    if args is None:
        return 2
    return 0 if close(args.swarm_id, state_dir=args.state_dir) else 1


if __name__ == "__main__":
    sys.exit(main())
