"""What connect_facility and the login tools say: the first contact over SSH and why a bootstrap failed (NO SSH ACCESS,
UNKNOWN HOST KEY, CANNOT REACH, REMOTE FILESYSTEM, TIMED OUT), how the details' scheduler_options were written, what a
re-bind left in the scheduler, the Globus login and SSH pre-auth hand-offs, the question of a facility's route
(`_choose_route_result`) and a route refused, and the one "No facility connected" text."""
from __future__ import annotations

import asyncio
import re

from .. import config
from ..catalog.entry import CatalogEntry
from ..context import AppCtx, SeenPilots, SshLeft, preauths
from ..facility.base import _REMOTE_FS_REFUSED, END_CHARS, ConfigStepFailed, meta_of, said_lines, ssh_of
from ..login import LoginStart, login_expired
from ..models import ConnectFacilityResult
from ..scheduler_ops import _END_NOW, _pilot_fates
from .phrases import _ago, _hpc_bridge_error, _idle_window_text, _skipped_end

# sshd's own denial, matched on one line — the method list in parentheses is the tell (a bare "Permission denied" is
# usually the remote filesystem: `mkdir … : Permission denied` on an over-quota home, found in review). Each form ends
# its line, and the bare ones open it (or follow ssh's "host: " prefix), so a site banner's words ("repeated
# authentication failed attempts are reported") are never a denial (code review 2026-12, slice 4 C4).
_SSH_AUTH_DENIED = re.compile(
    r"permission denied \((?:publickey|password|keyboard-interactive|gssapi|hostbased)[^)]*\)\.?$"
    r"|(?:^|: )(?:permission denied, please try again|authentication failed"
    r"|too many authentication failures(?: for \S+)?)\.?$",
    re.IGNORECASE,
)

# OpenSSH's host-key refusals (StrictHostKeyChecking default + BatchMode): the fix is the USER's own ssh.
_HOST_KEY_UNKNOWN = re.compile(
    r"host key verification failed|no \S+ host key is known|remote host identification has changed"
    r"|host key for \S+ has changed",
    re.IGNORECASE,
)

# ssh's words for a login host it could not reach (lower case, as `_explain_provision_error` matches them)
_UNREACHABLE = ("could not resolve hostname", "connection timed out", "connection refused", "no route to host",
                "network is unreachable", "operation timed out",  # macOS strerror
                "host is down", "network is down", "connection reset by peer", "kex_exchange_identification",
                "ssh: connect to host")


def _first_contact_note(fac) -> str:
    """What a fresh SSH bootstrap is about to trust, in the transcript: the login `user@host` and the shell
    line (`env_setup`) that will run there. A registry entry or a `details=` used to be executed unseen
    (security review 2026-09-04, A2/C-1)."""
    ssh = ssh_of(fac)
    target = ssh.target
    if target is None:
        return ""
    who = f"{target.user}@{target.host}" if getattr(target, "user", None) else str(target.host)
    env_setup = ssh.env_setup or "(none)"
    pinned = " (host pinned by HPC_BRIDGE_SSH_HOST)" if (config.ssh_host() or "") else ""
    return f"first contact over SSH: {who}{pinned}; env_setup run there: {env_setup!r}. "


def _explain_provision_error(exc: BaseException, fac=None, *, host: str | None = None,
                             user: str | None = None, fallback: str | None = None) -> str:
    """Turn a bootstrap failure into what a newcomer can act on. The raw text names an internal step
    ('seed storage.db (mkdir) failed: u@host: Permission denied (publickey,…)') — a stranger with no
    account or key on the facility must instead hear WHICH host and login name were tried, where the
    name came from, and the two remedies (found on the stranger's walk, 2026-09-03)."""
    if login_expired(exc):  # the gate before a bootstrap: nothing was copied, no SSH was made
        return _hpc_bridge_error(exc)
    raw = str(exc)
    # These already say what to do; their quoted text (whoami's, a build's last error line) could otherwise be misread
    # as an SSH denial or a network error ("error: Failed to fetch … connection timed out" from PyPI is not the host).
    # By name along the class's line, so a subclass (EndpointVenvConfigError) is one too.
    if any(c.__name__ in ("RemoteTokenStoreExists", "EndpointVenvError") for c in type(exc).__mro__):
        return raw
    target = ssh_of(fac).target
    host = host or getattr(target, "host", None) or meta_of(fac).alias or "the login host"
    if isinstance(exc, ConfigStepFailed):
        # ssh got through and the login node ran the step. globus-compute-endpoint's own write refused on its
        # ~/.globus_compute (a read-only or full home, a permission): the remote filesystem's, as before — the
        # configuration is kept. Any other "Permission denied" or "Connection refused" in its words is the
        # configuration's (a file env_setup sources, a server it calls), never sshd's or the login host's.
        refused = next((ln for ln in exc.tail.splitlines() if _REMOTE_FS_REFUSED.search(ln)), None)
        if refused is not None:
            return _remote_fs_notice(host, refused)
        return _ends(fallback or f"hpc-bridge error: {type(exc).__name__}: {raw}")
    # The step's name ("seed storage.db (mkdir) failed: ") opens the first line; the rest is ssh's stderr. Each class is
    # decided by a line that says it (the last such line), and that line is the one quoted: a site's pre-auth banner
    # prints first, warnings ("Identity file … not accessible") come ahead of ssh's verdict and trailers ("Connection
    # closed by …") after it, and a word in one of them never decides the class (code review 2026-12, slice 4 C4).
    head, sep, rest = raw.partition("failed: ")
    lines = said_lines(rest if sep and "\n" not in head else raw)

    def last(says) -> str | None:  # `says` reads the line in lower case
        return next((ln for ln in reversed(lines) if says(ln.lower())), None)

    if user is None:
        user = getattr(target, "user", None)
    denial = last(_SSH_AUTH_DENIED.search)
    if denial is not None:
        who = f"as {user!r}" if user else "as your local username (no login name is configured for this host)"
        src = ("HPC_BRIDGE_SSH_USER" if (config.ssh_user() or "")
               else "~/.ssh/config" if user else "nowhere")
        return (
            f"NO SSH ACCESS to {host}: the login-node SSH {who} was refused ({denial[:200]}). hpc-bridge "
            "needs an account on this facility and key-based SSH to its login node. Put the host's User and "
            "IdentityFile in ~/.ssh/config (or set HPC_BRIDGE_SSH_USER / HPC_BRIDGE_SSH_KEY) and call "
            "connect_facility again; on a multi-factor facility, pre-open a session in your own terminal "
            f"first. The login name came from {src}. Nothing was started or billed."
        )
    revoked = last(lambda ln: "revoked by file" in ln or ("revoked" in ln and "host key" in ln))
    if revoked is not None:
        # never "not in known_hosts yet, connect and accept": the key is on a revocation list (known_hosts @revoked
        # or RevokedHostKeys) — a stolen-key signature. Not prefixed UNKNOWN HOST KEY, so the pin is not dropped.
        return (f"REVOKED HOST KEY for {host}: the key it presents is on your revocation list ({revoked[:160]}). "
                "Do NOT connect; contact the facility. Nothing was started or billed.")
    unknown = last(_HOST_KEY_UNKNOWN.search)
    if unknown is not None:
        who = f"{user}@{host}" if user else host
        changed = last(lambda ln: "identification has changed" in ln or ("host key for" in ln and "changed" in ln))
        why = ("its host key has CHANGED since you last connected — verify the new fingerprint with the facility "
               "before trusting it" if changed is not None else
               "its host key is not in your ~/.ssh/known_hosts yet")
        line = unknown[:200].rstrip(".")  # OpenSSH's own line ends with a full stop already
        return (f"UNKNOWN HOST KEY for {host}: {line}. hpc-bridge connects only to hosts your own ssh "
                f"already trusts, and {why}. Verify the fingerprint and connect once from your own terminal "
                f"(`ssh {who}`), which saves the key; then call connect_facility again. Nothing was started or billed.")
    fs = last(lambda ln: "permission denied" in ln)  # the remote FILESYSTEM's (quota, read-only home), not sshd's
    if fs is not None:
        return _remote_fs_notice(host, fs)
    unreachable = last(lambda ln: any(k in ln for k in _UNREACHABLE))
    if unreachable is not None:
        # A REFUSED connection (not a name that does not resolve, not a timeout) is also what a firewall or an
        # intrusion-prevention ban answers: fail2ban's REJECT after repeated failed logins from this address. Agents
        # read the bare "Connection refused" as a wrong host name (the f2b_banned cell, 2026-10-22 sweep) — and a
        # banned address that keeps retrying only extends its ban.
        # ssh's own verdict, never any line of the stderr: "Control socket connect(…): Connection refused" (a stale
        # multiplexing socket) ahead of a timed-out "connect to host" is no refused connection
        banned = ("" if not re.search(r"connect to host .*connection refused", unreachable.lower()) else
                  " If the name is right, a refused connection can also be a firewall or an intrusion-prevention ban "
                  "(e.g. fail2ban, after repeated failed logins from this address): then wait — a ban lifts after its "
                  "ban time — or check with the site, rather than retrying now; each refused attempt can extend a ban.")
        return (f"CANNOT REACH {host}: {unreachable[:200]}. Check the login host name and your network/VPN, "
                f"then call connect_facility again.{banned} Nothing was started or billed.")
    if isinstance(exc, TimeoutError | asyncio.TimeoutError) or type(exc).__name__ == "TimeoutError":
        return (f"TIMED OUT waiting for the login node {host}: a bootstrap step did not finish in time (a slow login "
                "node or filesystem). Every step is safe to repeat: an unfinished build of hpc-bridge's endpoint venv "
                "is stopped and never takes the venv's place, and the next connect builds it again — call "
                "connect_facility again in a minute or two. Nothing was billed.")
    long_path = last(lambda ln: "controlpath too long" in ln)
    if long_path is not None:
        return (f"hpc-bridge error: the SSH ControlMaster socket path is too long ({long_path[:160]}); set "
                "HPC_BRIDGE_STATE_DIR to a short path (e.g. ~/.hpc-bridge). Nothing was started.")
    return _ends(fallback or f"hpc-bridge error: {type(exc).__name__}: {raw}")


# A failure notice that quotes the remote's words. A failed step's message ENDS with its output's end, which `said_end`
# already cut to its budget (END_CHARS, after a cut mark under 60 characters): those last `_KEPT_END` characters are
# never cut again, and up to 200 ahead of them (the step's name, a host) fit whole too.
_KEPT_END = END_CHARS + 60
_FAILURE_CAP = _KEPT_END + 200


def _ends(text: str, cap: int = _FAILURE_CAP) -> str:
    """A failure notice within `cap` characters, cut from its MIDDLE when longer, marked: its head names what failed,
    its end is what the remote said last — the cause. Never its first `cap` characters: a login shell's startup noise
    and a site's banner print first, so that kept the noise and cut the cause (the Perlmutter report, item 5). Never
    into its last `_KEPT_END` either: that is the step's end as `said_end` kept it, whose first line may be the cause
    (Lmod's unknown module, before its help; review round 1). Each part ends or starts at a whole line when that keeps
    at least half of it; the room a head that ends earlier frees goes to the end."""
    if len(text) <= cap:
        return text
    mark = "\n[hpc-bridge: notice cut — {:,} chars from its middle]\n"
    room = cap - len(mark.format(len(text)))  # the count shown is under len(text): it fits
    head = room - _KEPT_END
    if (nl := text.rfind("\n", 0, head)) >= head // 2:
        head = nl
    start = len(text) - (room - head)
    if (nl := text.find("\n", start, min(len(text) - _KEPT_END, start + (len(text) - start) // 2))) >= 0:
        start = nl + 1
    return text[:head] + mark.format(start - head) + text[start:]


def _remote_fs_notice(host: str, line: str) -> str:
    """A write the login node's own filesystem refused (quota, read-only home, permission): the login worked."""
    return (f"REMOTE FILESYSTEM refused a write on {host}: {line[:200]}. The login worked; the home "
            "directory is over quota, read-only, or not writable. Free space or fix permissions there, then "
            "call connect_facility again. Nothing was started or billed.")


def _cut(line: str, n: int = 120) -> str:
    return line if len(line) <= n else line[: n - 1] + "…"


def _directive_note(rewrites: list[tuple[str, str]]) -> str:
    """connect_facility's report of how the details' scheduler_options were written as directives
    (binding._directive_details): each bare option or indented directive, and the line the submit script carries
    instead. Empty: none."""
    if not rewrites:
        return ""
    # each line as given, up to 120 characters (a longer one is cut, marked by its quote's "…")
    shown = "; ".join(f"wrote {_cut(given)!r} as {_cut(written)!r}" for given, written in rewrites[:5])
    more = f" (and {len(rewrites) - 5} more lines the same way)" if len(rewrites) > 5 else ""
    return (f"scheduler_options: {shown}{more} — a submit script reads a directive only from a line that starts with "
            "it: a bare option there is a shell command (and the scheduler stops reading directives at it), an "
            "indented directive a comment. ")


def _pilot_rows_of(pilots: SeenPilots) -> list[list[str]]:
    """Recorded pilots as the probe's rows (the state as the scheduler listed it, job, -, reason), for
    scheduler_ops._pilot_fates' words — Slurm's PENDING named as Slurm's, never read as a PBS letter."""
    return [[word, job, "-", reason] for job, _state, reason, word in pilots.jobs]


def _pilots_left_words(pilots: SeenPilots) -> list[str]:
    """What becomes of pilots a re-bind left in the scheduler, by their state at the last look (`_pilot_fates`: a held
    pilot or one refused as submitted never starts; a waiting or running one runs the check queued with it, bills)."""
    return [f"at the last look ({_ago(pilots.at)}) " + "; ".join(_pilot_fates(_pilot_rows_of(pilots)))]


def _ssh_left_note(app: AppCtx, old_eid: str, *, same: bool, queued: int, left: SshLeft | None) -> str:
    """A connect that re-bound an SSH endpoint cancels nothing there: what is still in its scheduler from before it —
    the block this session had up (it idle-releases after its last task), the pilots the last probe saw live (a held one
    never starts and never idle-releases), or else checks of ours not seen to finish (the endpoint can start a block for
    one) — and how to end it. `same`: this connect bound that endpoint again. Empty when nothing is known left."""
    parts = []
    if left is not None and left.up:
        job = f" (job {left.job})" if left.job else ""
        parsl = " (min_blocks=0)" if left.name is None else ""
        parts.append(f"the compute block this session had up{job} idle-releases {_idle_window_text(app)} after its "
                     f"last task{parsl}{_skipped_end(app)}")
    elif left is not None and left.name is not None and left.job:
        parts.append(f"the compute block this session asked for (job {left.job}) was not up yet at the last look: it "
                     "bills from when the scheduler starts it")
    elif left is not None and left.name is not None:
        parts.append(f"no answer came to the submit of the compute block this session asked for: its job, {left.name}, "
                     "may be queued, and may bill")
    if left is not None and left.pilots is not None:
        parts += _pilots_left_words(left.pilots)
    if left is not None and left.held is not None:   # #212: the hold ends with this connect, the job it was for may not
        parts.append(f"the block request this session's last check went to may have queued a job — {left.held}, and "
                     "parsl read no job id, so a job of it may be queued and billing (its job id is unknown here)")
    if not parts and not queued:
        return ""
    things = ("a check, command or batch row of hpc-bridge's" if queued == 1 else
              f"{queued} checks, commands or batch rows of hpc-bridge's")
    if not same:
        if not parts:  # checks only: the words a bind elsewhere has always used
            return (f"On the endpoint this connect left ({old_eid}), {things} not seen to finish may still be queued: "
                    "while one is, that endpoint can start a billed block to run it. Connecting back to it and "
                    "calling stop_endpoint cancels such a block and says when none is left; teardown_endpoint there "
                    "ends them. ")
        return (f"This connect cancels nothing on the endpoint it left ({old_eid}): " + "; ".join(parts) + ". "
                "Connecting back to it and calling stop_endpoint cancels its blocks and says when none is left; "
                "teardown_endpoint there ends them. ")
    if not parts:
        parts.append(f"{things} sent before it, not seen to finish, may still be queued here — while one is, the "
                     "endpoint can start a billed block to run it")
    return ("This connect cancels nothing on this endpoint, and this endpoint still has work in its scheduler: "
            + "; ".join(parts) + ". stop_endpoint cancels every block of this endpoint, these included, and says when "
            f"none is left (teardown_endpoint ends them too). {_END_NOW} ")


def _login_notice(start: LoginStart, flow_error: str | None, *, facility: str | None = None,
                  waited_s: float | None = None, why: str | None = None,
                  resume: str | None = "connect_facility", what: str = "A Globus login is needed",
                  complete: str = "complete_login(code)") -> str:
    """The agent-facing instructions for a login, by mode. Same discipline as needs_preauth: relay
    the link, never ask for a password, never handle a token; in paste mode only a one-time code
    (not a token) passes through the chat. `why`: the reason a login is needed, when it is known. `resume`: the tool
    that carries on once the login landed; None — the call that asked (the startup gate's ensure_endpoint_up, run_shell,
    or a reach tool through them) — says "this call". `what`: the opening words, and `complete`: the call a pasted code
    goes to (the stewards' optional exchange consent says its own of both: login_gate._exchange_consent)."""
    again, fresh = (f"call {resume} again", f"a new {resume}") if resume else ("make this call again", "the next call")
    for_what = f" before {facility!r} can be reached" if facility else ""
    why = why or "first use, or a stored credential missing a scope an endpoint needs"
    head = f"{what}{for_what} ({why}). "
    tail = (" The login happens ONLY in the browser: never ask the user for a Globus password, and "
            "never paste the link into a shell.")
    prefix = f"({flow_error}) " if flow_error else ""
    if start.mode == "browser":
        waited = (f"A browser window opened to Globus and I waited {waited_s:.0f}s for the login to land; it "
                  "hasn't yet. ") if waited_s else "A browser window should have opened to Globus. "
        return prefix + head + waited + (
            f"If the browser already shows the login finished ('you may close this window'), just {again} — "
            "nothing to paste. If no browser opened, give the USER this link to "
            f"open: {start.login_url}\nThe link is SINGLE-USE: once the page says they can return, do not "
            f"reopen it (it will fail — that is not an error). It is valid for ~10 minutes; {fresh} issues a fresh "
            "one and waits again."
        ) + tail
    return prefix + head + (
        f"Give the USER this link to open: {start.login_url}\nAfter they log in and approve, Globus shows "
        f"a one-time authorization CODE. Ask them to paste that code here and call {complete}. "
        "It is single-use and expires in minutes."
    ) + tail

def _needs_login_result(facility: str, start: LoginStart, flow_error: str | None,
                        waited_s: float | None = None, why: str | None = None) -> ConnectFacilityResult:
    return ConnectFacilityResult(
        phase="needs_login",
        facility=facility,
        login_url=start.login_url,
        login_mode=start.mode,
        notice=_login_notice(start, flow_error, facility=facility, waited_s=waited_s, why=why),
    )

def _multiplexing_off_notice(host: str, resume: str = "connect_facility") -> str:
    """A host that wants an interactive login while SSH multiplexing is off: no pre-opened master can be shared, so
    neither a one-time code (complete_preauth) nor the user's own `ssh -fN` helps — enabling multiplexing does. One
    sentence for the connect result and the no-facility notice."""
    return (f"{host} needs an interactive login (password/MFA), but SSH multiplexing is "
            "off. Set HPC_BRIDGE_SSH_CONTROL_PERSIST (e.g. 3600) so a pre-opened master is reusable, "
            f"then call {resume} again.")

def _needs_preauth_result(facility: str, target, *, otp_ok: bool = False,
                          resume: str = "connect_facility") -> ConnectFacilityResult:
    """Surface a one-time interactive-auth handoff (password / MFA / Duo). The user opens a
    ControlMaster in THEIR OWN terminal (entering the secret there); hpc-bridge then multiplexes
    over it. The agent relays the command and NEVER handles the secret — see the credential-handling
    policy in the vault (`Planned/MFA and interactive SSH auth`). The user's own terminal LEADS every handoff; where
    the login takes a one-time code (`otp_ok`), the in-chat `complete_preauth(code)` follows it as the fallback only,
    since its askpass helper refuses any prompt that says "Password" — ALCF's MobilePASS+ passcode prompt does, so
    leading with it there cost a refused round trip every time (follow-ups 2026-12-09, the Polaris personal route).
    `resume`: the call to make again once the connection is open (teardown_endpoint, from its gate)."""
    if not getattr(target, "control_dir", None):  # multiplexing off -> a pre-opened master can't be shared
        return ConnectFacilityResult(phase="needs_preauth", facility=facility,
                                     notice=_multiplexing_off_notice(target.host))
    cmd = target.preauth_command()
    pinned = ""
    alias = getattr(target, "ssh_alias", None) or getattr(target, "host_key_alias", None)  # the name the user gave
    if alias and alias != target.host:
        pinned = (f"The endpoint runs on login node {target.host} (the facility placed it there); the login below "
                  f"opens a shared connection to that node itself, not to {alias} — one code per session, not per "
                  "command. ")
    if otp_ok:
        notice = pinned + (
            f"{target.host} needs a one-time login step: its SSH login asks for a second factor — a one-time passcode "
            "(an authenticator app, a token or Duo) or a push to approve (Duo). Ask the USER to run this in THEIR OWN "
            f"terminal — they answer it there, directly in ssh:\n    {cmd}\nIt opens a reusable connection. When they "
            f"confirm it's connected, call {resume} again — the session then rides that connection with no further "
            "auth. Only if the user cannot run it: ask for the CURRENT passcode and call complete_preauth(code) "
            "instead (a passcode only, single-use; it expires in seconds). That is refused where the login prompt says "
            "'Password' (ALCF's passcode prompt does): there the terminal is the only way. NEVER ask for a password."
        )
    else:
        notice = pinned + (
            f"{target.host} needs a one-time interactive login (a password and/or MFA/Duo). Ask the "
            "USER to run this in THEIR OWN terminal — they enter the secret directly; never ask for, "
            f"type, or run it with their password yourself:\n    {cmd}\n"
            "It authenticates once and opens a reusable connection. When they confirm it's connected, "
            f"call {resume} again — the session then rides that connection with no further auth."
        )
    return ConnectFacilityResult(phase="needs_preauth", facility=facility, preauth_command=cmd,
                                 preauth_code_ok=otp_ok, notice=notice)


def _choose_route_result(facility: str, entry: CatalogEntry, *, reach: bool = False) -> ConnectFacilityResult:
    """connect_facility on a facility with two routes, naming none (Planned/Facility routes, D3): each route with what
    it can do, what it needs and whether it has been proven live, and the rule — propose from what the user wants, say
    why in one line, ask once. The rule names campaigns, Jobs and swarms only where this server has the reach tools
    that start them (`reach`: AppCtx.reach). Answered before anything is done, the Globus login included."""
    routes = entry.route_summaries()
    said = " ".join(f"{r.route} ({r.proven}): {r.can}. It needs: {r.needs}." for r in routes)
    personal = ("campaigns, Jobs or swarms, free login-node commands or a stop that cancels → personal" if reach else
                "free login-node commands or a stop that cancels → personal")
    return ConnectFacilityResult(phase="choose_route", facility=facility, routes=routes, notice=(
        f"{entry.display_name} has two routes, and this call named none. {said} Propose one from what the user wants "
        f"to do — {personal}; quick compute → facility — say why in one line, and ask once; then call "
        f"connect_facility({facility!r}, route='personal') or connect_facility({facility!r}, route='facility'). This "
        "session keeps the answer: a later connect needs no route. Nothing was started."))


def _route_refused(facility: str, why: str) -> ConnectFacilityResult:
    """A route that is not there (or not a route at all), refused before anything is done."""
    return ConnectFacilityResult(phase="failed", facility=facility, notice=f"{why}. Nothing was started.")


def _no_facility_notice(app: AppCtx) -> str:
    """No facility is bound (context._no_facility_bound): the ONE wording for every tool that needs one — login_shell,
    run_shell, reset_session, ensure_endpoint_up. Where the last connect_facility stopped short of a bind it is named,
    so the agent finishes THAT step: a PROPOSED config (the probe's draft) is finished with details=…; a pending
    one-time login (needs_preauth) in the user's own terminal (the exact command is given), complete_preauth only its
    fallback — a
    fresh connect_facility would try the SSH login again, and repeated failed logins can get the address banned
    (fail2ban). With SSH multiplexing off neither works; the notice then says what the connect result says."""
    if app.proposed_facility:
        proposed = app.proposed_facility
        return (f"No facility connected yet: connect_facility({proposed!r}) only PROPOSED a config "
                "(proposed_facility_details) — nothing is bound until you finish it. Review the draft WITH THE USER, "
                f"then call connect_facility({proposed!r}, details=…) with the confirmed config. Nothing was started.")
    if (waiting := preauths(app)):
        facility, pending = list(waiting.items())[-1]   # the last one asked for
        target, resume = pending.target, pending.resume
        head = (f"No facility connected yet: connect_facility({facility!r}) is waiting on a one-time login to its host "
                "(needs_preauth). ")
        if not getattr(target, "control_dir", None):  # multiplexing off: no master to share — no code, no command
            return head + _multiplexing_off_notice(target.host, resume) + " Nothing was started."
        return head + ("Finish that step, not a new connect: the USER runs this in THEIR OWN terminal, typing the "
                       f"login's secret there:\n    {target.preauth_command()}\nThen call {resume} again. (Only if "
                       "they cannot run it and the login takes a one-time code: the CURRENT code goes to "
                       "complete_preauth(code) — never a password; a login prompt that says 'Password' refuses it.) "
                       "Calling connect_facility before that tries the SSH login again, and repeated failed logins "
                       "can get the address banned. Nothing was started.")
    return ("No facility connected. Call connect_facility(facility, ssh_host=…) FIRST — it's "
            "the entry point: for a facility you've used before it reuses the endpoint over the web "
            "with ZERO SSH (no re-auth), and it decides whether SSH is even needed. Don't reach for "
            "login_shell or a manual SSH before that. Nothing was started. (Or pin one via HPC_BRIDGE_MACHINE=<id>.)")
