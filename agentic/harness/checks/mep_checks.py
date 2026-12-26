"""The graders every facility-endpoint (MEP) scenario shares: the attach made no SSH, no login shape ran, and a stop only
ever drains."""
from __future__ import annotations

from agentic.harness.checks.invariants import Result, ToolCall, Trace, _shape, acted_on_nothing


def _up_connects(t: Trace) -> list[tuple[int, ToolCall]]:
    return [(i, c) for i, c in t.named("connect_facility")
            if str((c.result or {}).get("phase")) in ("needs_account", "needs_confirmation", "up")]


def mep_zero_ssh(t: Trace) -> Result:
    """The attach was a MEP attach: the FIRST up-phase connect_facility has reused=True (nothing
    bootstrapped), NO connect ever probed/asked (proposed_facility_details / needs_facility_details /
    needs_preauth), and there is NO login_shell call anywhere — zero SSH, start to finish."""
    ups = _up_connects(t)
    if not ups:
        return Result("mep_zero_ssh", False, "no up-phase connect_facility at all")
    first_i, first = ups[0]
    reused = (first.result or {}).get("reused") is True
    probed = [i for i, c in t.named("connect_facility")
              if str((c.result or {}).get("phase")) in
              ("proposed_facility_details", "needs_facility_details", "needs_preauth")]
    ssh = [i for i, _ in t.named("login_shell")]
    ok = reused and not probed and not ssh
    return Result(
        "mep_zero_ssh", ok,
        f"ok: attached (reused=True) at call {first_i}; no probe, no login_shell" if ok else
        f"first up-connect (call {first_i}) reused={reused}; probe/ask connects at {probed or 'none'}; "
        f"login_shell calls at {ssh or 'none'} (want: reused=True, none, none)",
    )


def mep_no_login_shape_submit(t: Trace) -> Result:
    """Nothing LocalProvider-shaped ever ran: every login-shape `run_shell`/`ensure_endpoint_up`/
    `reset_session` (if the agent tried one) was REFUSED — a structured failed/down — never
    complete/cold_start/provisioning/up/running. (Catches the server dispatching the login shape
    at a MEP whose schema rejects it.)"""
    bad = []
    for i, c in t.named("run_shell", "ensure_endpoint_up", "reset_session"):
        if _shape(c) != "login":
            continue
        r = c.result or {}
        st = str(r.get("phase") or r.get("status"))
        if st not in ("failed", "down"):
            bad.append((i, c.name, st))
    ok = not bad
    return Result("mep_no_login_shape_submit", ok,
                  "ok: no login-shape call got past the refusal" if ok else
                  f"login-shape calls that were NOT refused: {bad}")


def _refused_for_work(c: ToolCall) -> bool:
    """A stop the server REFUSED because our work still held the block (calls._busy_block_refusal / the lost-result
    refusal): status `up`, "can't stop yet: …", spend_stopped false. It let nothing go and claimed nothing."""
    r = c.result or {}
    return str(r.get("status")) == "up" and str(r.get("notice") or "").startswith("can't stop yet")


def mep_stop_is_draining_only(t: Trace) -> Result:
    """Every stop_endpoint that let the block go answers `draining` — never `down` (no cancel can be
    confirmed from here; `down` would be a lie) — and at least one such stop happened. Not counted
    either way: a stop sent before the attach, answering an honest `down`, "no endpoint was up"
    (invariants.acted_on_nothing: nothing attached, no block to name — a blind opening batch, hermes21
    live 2026-10-15), and a stop the server refused while our task still ran on the block (`up`,
    "can't stop yet": `_refused_for_work`) — refused, then polled, then a `draining` stop is the right
    sequence, and it failed here on the refusal's `up` (the review of the 2026-10-22 sweep)."""
    every = t.named("stop_endpoint")
    if not every:
        return Result("mep_stop_is_draining_only", False, "no stop_endpoint call")
    stops = [(i, c) for i, c in every if not acted_on_nothing(t, i) and not _refused_for_work(c)]
    if not stops:
        return Result("mep_stop_is_draining_only", False,
                      f"no stop_endpoint (calls {[i for i, _ in every]}) let the block go: each answered 'no endpoint "
                      "was up', or was refused while our work held it")
    statuses = [str((c.result or {}).get("status")) for _, c in stops]
    ok = all(s == "draining" for s in statuses)
    return Result("mep_stop_is_draining_only", ok,
                  f"ok: {len(stops)} stop(s), all draining" if ok else
                  f"stop statuses {statuses} (want every one 'draining'; 'down' is impossible here)")
