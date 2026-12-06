from __future__ import annotations

import time
from typing import TypeVar

from . import shapes
from .config import _parse_hhmmss
from .context import AppCtx, ShapeRuntime, TaskHandle, _idle_release_s
from .models import BatchStatus, EndpointStatus, ShellOutcome

# The answers that carry `session_spend` (with_session_spend).
Answer = TypeVar("Answer", bound=ShellOutcome | EndpointStatus | BatchStatus)


def node_hours(elapsed_s: float, nodes: int) -> float:
    """Node-hours a block of `nodes` nodes held for `elapsed_s` seconds: the spend clock's unit."""
    return (elapsed_s / 3600.0) * nodes


def estimate_spend(elapsed_s: float, nodes: int, charge_factor: float) -> float:
    """The cost of a block held `elapsed_s` seconds: its node-hours × `charge_factor` (HPC_BRIDGE_CHARGE_FACTOR, what
    one node-hour costs; 0.0 = free)."""
    return node_hours(elapsed_s, nodes) * charge_factor


def _line_count(text: str) -> int:
    """Lines as the SDK's `readlines()` counts them: one per newline, plus an unterminated last line."""
    return text.count("\n") + (1 if text and not text.endswith("\n") else 0)


def _n(count: int, unit: str) -> str:
    """`1 line`, `2,001 lines`."""
    return f"{count:,} {unit}" + ("" if count == 1 else "s")


def cut_output(text: str, max_chars: int, *, stream: str = "output", sdk_lines: int | None = None) -> tuple[str, bool]:
    """Bound one output stream for the agent: (the text to hand back, whether any of it was dropped).

    Keeps the END: errors, tracebacks and summaries land there, and the SDK's own silent cut (`sdk_lines`, its
    `snippet_lines`: past it only the last lines come back) keeps the end too, so the two compose into the true tail.
    The kept part starts at a whole line when that still keeps half the cap; otherwise (a long line just before a
    short last one: a one-line JSON result, then a trailer) it starts mid-line and says so. A cut is never silent: the
    text opens with a marker line naming the stream and what was dropped — counted "at least" when the received text
    is `sdk_lines` long, because the SDK may already have dropped lines it does not report."""
    sdk_cut = sdk_lines is not None and _line_count(text) >= sdk_lines
    if len(text) <= max_chars and not sdk_cut:
        return text, False
    start = max(len(text) - max_chars, 0)
    if start and text[start - 1] != "\n":  # mid-line: begin at the next whole line, if that keeps half the cap
        nl = text.find("\n", start)
        if nl >= 0 and len(text) - (nl + 1) >= max_chars // 2:
            start = nl + 1
    kept = text[start:]
    n_kept, n_dropped = _line_count(kept), text.count("\n", 0, start)  # `start` chars precede the kept part
    them = "it" if n_kept == 1 else "them"
    least = "at least " if sdk_cut else ""
    if start and text[start - 1] != "\n":  # the first kept line is shown from its middle
        first = "starting mid-line" if n_kept == 1 else "the first starting mid-line"
        shown = f"its last {_n(len(kept), 'char')} ({_n(n_kept, 'line')}, {first})"
        was = "was" if start == 1 else "were"
        gone = f"{least}{_n(start, 'char')} before {them} {was} dropped"
    elif start:
        shown = f"its last {_n(n_kept, 'line')} ({_n(len(kept), 'char')})"
        was = "was" if n_dropped == 1 else "were"
        gone = f"{least}{_n(n_dropped, 'line')} ({least}{_n(start, 'char')}) before {them} {was} dropped"
    else:  # only the SDK's line limit cut it: how much it dropped is unknown
        shown = f"its last {_n(n_kept, 'line')} ({_n(len(kept), 'char')})"
        gone = (f"the worker returns at most {sdk_lines:,} lines, so earlier ones may have been dropped "
                "(how many is unknown)")
    return f"[hpc-bridge: {stream} too long — showing only {shown}; {gone}]\n{kept}", True


def cut_streams(
    stdout: str, stderr: str, max_chars: int, *, sdk_lines: int | None = None
) -> tuple[str, str, str | None]:
    """Bound both streams of a result: (stdout, stderr, the notice when either was cut, else None). The marker in a
    cut stream says how much was dropped; the notice says how to read the whole output."""
    out, out_cut = cut_output(stdout, max_chars, stream="stdout", sdk_lines=sdk_lines)
    err, err_cut = cut_output(stderr, max_chars, stream="stderr", sdk_lines=sdk_lines)
    cut = [name for name, was_cut in (("stdout", out_cut), ("stderr", err_cut)) if was_cut]
    if not cut:
        return out, err, None
    return out, err, (
        f"{' and '.join(cut)} too long for one result: only the end is kept (errors and summaries land there), "
        "opening with a marker that says what was dropped. To read all of it, redirect it to a file on the "
        "facility (`cmd > out.log 2>&1`; the file stays for later calls) and read it in ranges: `wc -l out.log`, "
        "`head -n 100 out.log`, `sed -n '101,200p' out.log`, `tail -n 100 out.log`."
    )


# --- the session spend clock (split step 4, 2026-09-03: it belonged with estimate_spend) ---

def _block_nodes(rt: ShapeRuntime, app: AppCtx) -> int:
    """How many nodes this shape's block holds: its own config (what the scheduler is asked for), not the
    never-set `Profile` default — a 4-node block billed as 1 under-reported spend 4x (review 2026-09-05 #6b)."""
    try:
        return max(1, int(rt.user_endpoint_config.get("nodes_per_block") or app.profile.nodes_per_block or 1))
    except (TypeError, ValueError):
        return max(1, int(app.profile.nodes_per_block or 1))

def _lead() -> float:
    """How far the wall clock is ahead of the monotonic one. It grows by every second the machine sleeps
    (time.monotonic stops then, on macOS and Linux; the wall clock does not), and moves with a step of the wall
    clock."""
    return time.time() - time.monotonic()

# The latest an idle block outlives its window on any endpoint hpc-bridge has configured (two 30 s passes + their work);
# approximate on a facility MEP, whose period is unknown. A block presumed or found gone is billed up to here (capped at
# its walltime's end), and a sleep with no work of ours on the block counts up to here past its last proof of life: an
# upper bound, the honest side of a spend estimate.
_RELEASE_BOUND_S = 65.0

def _idle_window(app: AppCtx) -> int | None:
    """The idle-release window the clock may presume from: None when it is unknown, or when the facility holds its
    block warm (local dev's min_blocks=1) and nothing idle-releases."""
    keeps = getattr(app.facility, "keeps_block_warm", None)
    if keeps is not None and keeps(app.profile):
        return None
    return _idle_release_s(app)

def lived_through(rt: ShapeRuntime, lead: float | None) -> None:
    """A worker of the block answered, or work of ours on it ended, when the wall clock's lead (`_lead`) was `lead`:
    the block may have lived through all the clock has gained up to then, so that part of a sleep is billed in full
    (`_slept_s`). None: not known (nothing changes)."""
    if lead is not None and rt.clock_lead is not None:
        rt.slept_s = max(rt.slept_s, lead - rt.clock_lead)

def _ours(app: AppCtx, rt: ShapeRuntime) -> list[TaskHandle]:
    """The poll handles of commands sent on this runtime's block."""
    return [h for h in app.tasks.values()
            if h.runtime is rt or (h.runtime is None and app.shapes.get(h.shape) is rt)]

def _slept_s(rt: ShapeRuntime, app: AppCtx, held: float) -> float:
    """The part of the running interval the monotonic clock missed that the block may have lived through: what the
    wall clock has gained on it since the clock last started or stopped (`ShapeRuntime.clock_lead`) — the machine
    asleep (time.monotonic stops then, on macOS and Linux), or the wall clock stepped forward (NTP), the same to it.

    A block holding work of ours (a command still running, a dispatch in its sync-wait, a batch row) is not released
    for being idle, so all of it counts, as when no idle window is known; and the part a worker's answer, or the end of
    our work, came after (`ShapeRuntime.slept_s`, `TaskHandle.done_lead`) counts in full — the block lived through it,
    or our work held it. Past that, an idle block bills only its idle window plus `_RELEASE_BOUND_S`: it was released
    by then (a 10 h sleep beside an idle block billed 10 h: review round 1). Never past the block's walltime, counted
    for the block as a whole (`Block.slept_s` holds what its earlier intervals billed), never for each interval alone.

    What a read billed stays billed when the work that showed it ends (`ShapeRuntime.slept_s` keeps it). A step of the
    wall clock backwards only lowers the gain, never what is kept, and the monotonic span is billed besides: it never
    lowers the figure below that span."""
    if rt.clock_lead is None:
        return 0.0
    gain = _lead() - rt.clock_lead
    ours = _ours(app, rt)
    lived = max([rt.slept_s, *(h.done_lead - rt.clock_lead for h in ours if h.done_lead is not None)])
    if rt.inflight or rt.batch_inflight or any(h.done_at is None for h in ours):   # work of ours on the block
        lived = max(lived, gain)
    rt.slept_s = lived
    idle = _idle_window(app)
    slept = max(0.0, lived, gain if idle is None else min(gain, lived + idle + _RELEASE_BOUND_S))
    if wall := _parse_hhmmss(rt.user_endpoint_config.get("walltime")):
        # the block's age when this interval began: its monotonic age, and what its earlier intervals billed asleep
        aged = (rt.block.slept_s + max(0.0, (rt.warm_since or 0.0) - rt.block.since)
                if rt.block.since is not None else 0.0)
        slept = min(slept, max(0.0, wall - aged - held))
    return slept

def _warm_parts(rt: ShapeRuntime, app: AppCtx, *, until: float | None = None) -> tuple[float, float]:
    """How long the running warm interval has held its block, in seconds: (its monotonic span, to now or to `until` —
    monotonic, the latest the block could have lived; and the time the monotonic clock missed, `_slept_s`). Their sum
    is billed, so a sleep is never left out: the swarm's bill takes the larger of its two clocks too (0.1.29; the
    modelling review of 2026-12, M2 C2)."""
    if rt.warm_since is None:
        return 0.0, 0.0
    now = time.monotonic()
    held = max(0.0, (now if until is None else min(now, until)) - rt.warm_since)
    return held, _slept_s(rt, app, held)

def _bank_warm_interval(rt: ShapeRuntime, app: AppCtx, *, until: float | None = None) -> None:
    """Fold the elapsed warm interval into the node-hours held and stop the clock. `until` (monotonic) ends the
    interval earlier than now — when the block is known to have been released at an estimated time (its idle
    window or walltime ran out while nobody was calling), so the gap after it is not billed."""
    if rt.warm_since is not None:
        end = time.monotonic() if until is None else min(time.monotonic(), until)
        held, slept = _warm_parts(rt, app, until=until)
        rt.spend_accrued += node_hours(held + slept, _block_nodes(rt, app))
        rt.block.slept_s += slept   # the block's age, for its walltime, if its clock resumes
        # a sleep after this stop is the gap's, if the clock resumes
        rt.warm_since, rt.clock_lead, rt.slept_s = None, _lead(), 0.0
        if rt.block.since is not None:  # the block keeps its identity: if it answers again, its clock resumes here
            rt.block.clock_stopped_at = end

def _billable(rt: ShapeRuntime) -> bool:
    """LocalProvider (login-node) shapes consume no allocation, so they don't bill."""
    return shapes.billable(rt.user_endpoint_config)

def _settle_billing(rt: ShapeRuntime, app: AppCtx, block: str) -> None:
    """Drive the session-spend clock from TRUE worker presence (the canary), not manager
    liveness. Banking on warm->not-warm makes spend survive an idle block release without
    over-counting the idle gap (the clock stays stopped while cold) — closes the over-report
    without the symmetric under-report of simply resetting. Login (LocalProvider) shapes are
    not billable, so their clock never starts and nothing accrues."""
    if block == "warm" and _billable(rt):
        if rt.warm_since is None:
            rt.warm_since, rt.clock_lead, rt.slept_s = time.monotonic(), _lead(), 0.0
    else:
        _bank_warm_interval(rt, app)

def _held(rt: ShapeRuntime, app: AppCtx) -> float:
    """Node-hours this shape's blocks have held: what is banked, plus the warm interval still running."""
    held = rt.spend_accrued
    if rt.warm_since is not None:
        held += node_hours(sum(_warm_parts(rt, app)), _block_nodes(rt, app))
    return held

def _priced(app: AppCtx, held: float, *, billing: bool) -> float | None:
    """`held` node-hours at the charge factor — or None ("not known") when no factor is configured and anything
    billed was held (`billing`: a billed block's clock is running): a 0 there would read as a free tier."""
    if app.charge_factor is None:
        return None if held > 0 or billing else 0.0
    return held * app.charge_factor

def _session_spend(rt: ShapeRuntime, app: AppCtx) -> float | None:
    return _priced(app, _held(rt, app), billing=rt.warm_since is not None)

def _total_session_spend(app: AppCtx) -> float | None:
    """Total spend across every shape, plus the blocks already released on this binding — the cost the agent sees
    on outcomes/status. None: not known (see `_priced`)."""
    held = sum(_held(rt, app) for rt in app.shapes.values()) + app.released_spend
    return _priced(app, held, billing=any(rt.warm_since is not None for rt in app.shapes.values()))

def spend_words(spent: float | None) -> str:
    """The session's spend as a sentence says it: "≈ 1.23", or that it is not known."""
    if spent is None:
        return "not known: billed blocks ran and no charge factor is configured"
    return f"≈ {spent:.2f}"

def with_session_spend(app: AppCtx, out: Answer) -> Answer:
    """THE place an answer's `session_spend` is set, at the tool boundary (server._fills_spend): the session's real
    total (`_total_session_spend`) — a number when it is known, None ("not known") when no charge factor is set, and 0
    only when nothing billed. Answers do not carry it by hand: 69 of 111 had relied on the model's default, 0.0, which
    read as free beside a billed block (the modelling review of 2026-12, M2 C1). An answer whose builder set it keeps
    it, None included: a teardown or a detach says what the binding billed, read before the binding reset to 0."""
    if "session_spend" not in out.model_fields_set:
        out.session_spend = _total_session_spend(app)
    return out
