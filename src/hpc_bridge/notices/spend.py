"""The block's terms and the spend question: the one line that states a block's terms (queue and account with where
each came from, its size, walltime and most it can bill — the walltime and the charge allowance past it, said once:
resources.CHARGE_ALLOWANCE_MIN), connect_facility's question, ensure_endpoint_up's and
run_shell's "not confirmed" and account floor, why spend is asked again, what a partition, account, size or walltime
switch does to the block it moved away from, a term the facility would drop, and a preset not used here."""
from __future__ import annotations

import math
import re
import time
from typing import Any

from .. import config, queues, resources
from ..context import (
    DEFAULT_SHAPE,
    AppCtx,
    LeftBlock,
    SeenPilots,
    ShapeRuntime,
    facility_caps,
    facility_meta,
    facility_ssh,
    facility_uep,
)
from ..models import BlockTerms
from ..terms import block_key, block_terms, queue_word, size_key, size_moved, walltime_moved, wire_keys
from .phrases import _ago, _idle_window_text, _left_block_clause, _partition_account, _skipped_end, more_cpus_clause


def _dropped_term_notice(app: AppCtx, key: str, value: str) -> str | None:
    """A partition or account the bound facility would drop at the wire (a facility endpoint whose published schema has
    no such setting): refuse to set it — the block would run on the facility's own default while hpc-bridge said
    otherwise. None when the facility takes it."""
    if key in wire_keys(app, {key: value, "compute": True}):
        return None
    word = "account" if key == "account" else queue_word(app)
    wire = facility_uep(app).key_map.get(key, key)
    return (f"this facility's endpoint takes no {word}: its published template has no `{wire}` setting, so "
            f"{value!r} would be dropped on the way and the facility's own default used. Nothing in this call was set "
            f"or started: leave {key}= out and send the rest of it again (the account, confirm_spend, as it was), "
            f"telling the user the block runs on the facility's own default {word}.")


# How a source reads in a notice (BlockTerms' vocabulary: models.py).
_QUEUE_FROM = {
    "registry": "the registry's default",
    "env": "the HPC_BRIDGE_PARTITION preset",
    "byo_details": "from the facility details you confirmed",
    "discovered": "proposed by the login-node probe",
    "this_call": "set by this call",
    "earlier_call": "chosen earlier this session",
}
_ACCOUNT_FROM = {"this_call": "set by this call", "earlier_call": "chosen earlier this session",
                 "env": "the HPC_BRIDGE_ACCOUNT preset"}
_WALLTIME_FROM = {"this_call": "set by this call", "earlier_call": "chosen earlier this session"}   # a default: unsaid

def _needs_an_account(t: BlockTerms) -> bool:
    """The block cannot start without an account, and none is set: the user must name one."""
    return t.account is None and t.account_required

def _hint_sentence(t: BlockTerms) -> str:
    """Where the user finds the account to charge — the registry entry's own words, quoted as data, said only when an
    account is needed and none is set."""
    if not (_needs_an_account(t) and t.account_hint):
        return ""
    return f'Where the user finds the account (the facility registry\'s words): "{t.account_hint}". '

def _terms_line(app: AppCtx, t: BlockTerms, *, compute_note: bool = True, lead: str = "Block terms") -> str:
    """The block in one sentence, queue and account first, each with where it came from — the same words for
    ensure_endpoint_up, run_shell and connect_facility, so the question to the user can name them — then, where the
    account is missing, where the user finds it (`_hint_sentence`). On a facility endpoint it adds what compute-only
    means for spend (`compute_note`; connect's own notice already says it)."""
    word = queue_word(app)
    where = (f"{word} '{t.queue}' ({_QUEUE_FROM.get(t.queue_source, t.queue_source)})" if t.queue
             else f"the facility's default {word} (hpc-bridge sends none)")
    ssh = facility_ssh(app)
    if not t.queue and ssh.partition == "":
        # partition "" (a facility brought with details=): no partition is sent and the scheduler routes the block —
        # by the node type a constraint names, on a site like NERSC, not to the starred default; a GPU type says so
        opts = ssh.scheduler_options
        types = [m.group(1) for ln in (opts if isinstance(opts, str) else "").splitlines() if ln.strip().startswith("#")
                 for m in re.finditer(r"(?:^|\s)(?:--constraint[= ]|-C\s*)(\S+)", ln.strip())]
        where = f"no {word}: the scheduler routes the block" + "".join(
            f" (scheduler_options: --constraint={c}"
            + (" — a GPU node type" if re.search(r"gpu|[ahv]100|mi\d", c, re.I) else "") + ")"
            for c in types[-1:])
    if t.account:
        acct = f"account '{t.account}' ({_ACCOUNT_FROM.get(t.account_source, t.account_source)})"
    elif t.account_source == "none_needed":
        acct = "no allocation account is needed — do not look for one"
    elif t.account_required:
        acct = "account: none set (required here)"
    else:
        acct = "no account set (the scheduler's default account applies, if it has one)"
    size = resources.size_words(nodes=t.nodes, whole_node=t.whole_node, cores=t.cores_per_node,
                                memory_gb=t.memory_gb, memory_default=t.memory_default, gpus=t.gpus_per_node,
                                why=t.size_why)
    charged = (f"; at most {resources.charge_fig(t.max_charge)} {t.charge_unit or 'billing units'}: {t.charge_basis}"
               if t.max_charge is not None and t.charge_basis else "")
    if t.walltime:
        nh = t.max_node_hours
        # the charge allowance said once, with the node-hours: the cost's basis counts the same hours
        said = [w for w in (_WALLTIME_FROM.get(t.walltime_source or ""),
                            f"at most {nh:g} node-hour{'' if nh == 1 else 's'}: the walltime and "
                            f"{resources.ALLOWANCE_WORDS}{charged}" if nh else None) if w]
        size += f" for up to {t.walltime}" + (f" ({'; '.join(said)})" if said else "")
    else:
        size += " for the facility's default walltime"
    line = f"{lead}: {where}; {acct}; {size}. " + _hint_sentence(t) + _size_sentence(app, t) + _quick_sentence(app, t)
    if t.compute_only and compute_note:
        line += ("Compute-only through this channel: every command bills, and the block stays warm between commands "
                 "until the facility's idle window ends it. ")
    return line

def _quick_sentence(app: AppCtx, t: BlockTerms) -> str:
    """For a short test, the queue the route keeps for them (BlockTerms.quick_partition), in one line: its limits and
    its rate against the block's queue, never understated (queues.quick_start). A pointer only: the agent proposes
    it, and hpc-bridge never switches the queue by itself."""
    if not t.quick_partition or not t.queue:
        return ""
    line = queues.quick_start(t.queue, {t.queue: t.quick_partition}, facility_meta(app).partitions,
                              word=queue_word(app))
    return f"{line} " if line else ""


def _size_sentence(app: AppCtx, t: BlockTerms) -> str:
    """What the block's size means, after its terms: a slice hpc-bridge proposes on a per-core partition (D3: the user
    confirms or changes it), a whole node because the partition gives only those, and what N > 1 nodes is (D2)."""
    word = queue_word(app)
    out = ""
    if t.size_source == "proposed":
        out += (f"The size is hpc-bridge's proposal for this per-core {word}, a slice and not the whole node: ask the "
                "user to confirm it or to say what the work needs (cores=, memory_gb=, gpus=, nodes=; whole_node=True "
                "for whole nodes). ")
    elif t.size_source == "partition" and t.queue:
        shape = resources.shape_of(facility_meta(app).partitions, t.queue)
        why = f" ({shape.why})" if shape is not None and shape.why else ""
        out += f"Whole nodes: {word} '{t.queue}' hands out only whole nodes{why}. "
    elif t.size_why and "predates block sizes" in t.size_why and t.queue:
        out += (f"{word.capitalize()} '{t.queue}' can give a slice of a node, but this endpoint was configured before "
                "hpc-bridge sized blocks, so it asks for parsl's default whole node there: teardown_endpoint, then "
                "connect_facility, to configure it again for a slice. ")
    elif t.whole_node is None and t.compute_only and t.cores_per_node and t.size_why and "parsl's" in t.size_why:
        # "counted" only where a count is shown (review round 2)
        out += ("Whether that node is shared is the facility template's own default (parsl's is the whole node), so "
                + ("the most it can bill is counted as a whole node. " if t.max_charge is not None else
                   "it may hold — and bill — the whole node. "))
    elif t.whole_node is None and t.size_why and t.size_why.startswith("read from the facility's template once"):
        out += ("Until an account is set, " + ("the most it can bill is counted as a whole node. "
                                               if t.max_charge is not None else
                                               "it may hold — and bill — the whole node. "))
    return (out + _usable_cpus_sentence(app, t) + _memory_cores_sentence(app, t)
            + resources.multinode_note(t.nodes, t.compute_only))


def _usable_cpus_sentence(app: AppCtx, t: BlockTerms) -> str:
    """What a command or row can use where the block's worker gets fewer CPUs than the block may hold and bill
    (BlockTerms.usable_cpus: the cores_per_node the facility's template renders, the worker step's --cpus-per-task),
    and how to get more (`more_cpus_clause`) — never the node's count alone (the Anvil field report of 2026-12-09: 128
    cores billed, every row on CPU 0). Said for a whole node that gives its worker fewer than its cores, and for a
    block the facility's template sizes that may be a whole node (Delta's default, Anvil's `wide`: 1 core sent, the
    whole node billable); not for a slice, nor a size the user asked where the partition decides (its size_why says
    so)."""
    n = t.usable_cpus
    if n is None or t.whole_node is False or (t.whole_node and t.cores_per_node is not None
                                              and n >= t.cores_per_node):
        return ""
    if t.whole_node is None and t.size_source in ("this_call", "earlier_call"):
        return ""
    if t.whole_node and t.cores_per_node is not None:
        held = f" of the {t.cores_per_node} the block holds and bills"
    elif t.whole_node:
        held = " of the whole node it bills"
    else:
        held = ", though the block may hold — and bill — the whole node"
    more = more_cpus_clause(app, n, t.queue, whole=bool(t.whole_node), arg="cores=N", gpus=bool(t.gpus_per_node))
    return (f"A command or row on this block can use {n} CPU{'' if n == 1 else 's'}{held}: its worker gets "
            f"cores_per_node {n} (Slurm --cpus-per-task={n}), shared by everything running at once; `nproc` at a row's "
            f"start shows it. {more[:1].upper()}{more[1:]}. ")


def _memory_cores_sentence(app: AppCtx, t: BlockTerms) -> str:
    """What a memory sent with a slice does to its cores (the Anvil live test of 2026-11-10), where the cost line does
    not already say it — case (a), an enforced share (MaxMemPerCPU): the cores raised to it
    (`resources.cores_for_memory`), or, with no core count sent, the cores the scheduler gives — and bills — at least;
    (b) known to have none: nothing (Slurm adds no CPUs for memory there); (c) not known: that the scheduler may give
    and bill more cores than asked (nothing is guessed)."""
    if t.memory_gb is None or t.memory_default or t.whole_node is True:
        return ""
    word = queue_word(app)
    basis = t.charge_basis or ""
    if t.cores_asked is not None and t.cores_per_node and t.memory_share_mb:
        if "memory share" in basis:
            return ""
        shape = resources.shape_of(facility_meta(app).partitions, t.queue)
        size = resources.Size(cores=t.cores_per_node, memory_gb=t.memory_gb, cores_asked=t.cores_asked,
                              share_mb=t.memory_share_mb)
        return resources.memory_cores_words(size, shape, word, billed=t.whole_node is False) + ". "
    if t.memory_share_mb and t.cores_per_node is None:
        need = math.ceil(resources.mem_mb(t.memory_gb) / t.memory_share_mb)
        where = f"{word} '{t.queue}'" if t.queue else f"this {word}"
        return (f"{t.memory_gb:g} GB is {need} cores' memory share on {where} ({t.memory_share_mb} MB "
                f"each): the scheduler gives — and bills — at least {need} cores, whatever core count the template "
                "asks for. ")
    if (not t.memory_share_known and word == "partition" and "may bill too" not in basis
            and (t.whole_node is False or t.max_charge is None)):
        return (f"The memory is sent with the cores; this {word}'s per-core memory share is not known, so where the "
                "memory is above the cores' share the scheduler may give — and bill — more cores than asked. ")
    return ""


def _connect_terms_note(app: AppCtx, terms: BlockTerms | None, *, listed: bool = False, left: bool = False) -> str:
    """connect_facility's statement of the next block's terms, before any spend, and the one question to ask: only for
    what the user has not said — a preset (HPC_BRIDGE_ACCOUNT / HPC_BRIDGE_PARTITION) counts as said — and their yes
    to it IS the spend confirmation, sent with their answer in one ensure_endpoint_up call. `listed`: the result lists
    allocations to choose from. With no terms (they could not be read), a short instruction alone. `left`: the notice
    already says what an earlier block or pilot of this session left in the scheduler (a reconnect cancels nothing), so
    it never says nothing is started or billed — only that this connect started nothing."""
    lead = "Nothing new is started or billed by this connect. " if left else "Nothing is started or billed yet. "
    if terms is None:
        return (lead + "Before the first block, ask the user in one question for what they "
                "have not said (the account to charge where one is needed, and whether the default partition is OK); "
                "their yes is the spend confirmation: send it with their answer in one call, "
                "ensure_endpoint_up(account=…, partition=…, confirm_spend=True).")
    word = queue_word(app)
    asks: list[str] = []
    args: list[str] = []
    # never ask for (or offer to send) what the facility would drop at the wire: it would only be refused
    takes_account = _dropped_term_notice(app, "account", "x") is None
    takes_partition = _dropped_term_notice(app, "partition", "x") is None
    if terms.account is None and (terms.account_required or listed) and takes_account:
        asks.append(("which listed allocation" if listed else "which account") + " to charge")
        args.append("account=…")
    elif terms.account is None and terms.account_source == "none_set" and takes_account:  # a cluster you bring
        asks.append("which account to charge, if their cluster charges one")
        args.append("account=…")
    if terms.queue_source != "env" and takes_partition:
        asks.append(f"whether that {word} is OK")
        args.append("partition=…")
    if terms.size_source == "proposed":
        asks.append("whether that slice is enough (or the cores, memory and GPUs the work needs)")
        args.append("cores=…")
    presets = [n for n, src in (("HPC_BRIDGE_PARTITION", terms.queue_source), ("HPC_BRIDGE_ACCOUNT",
                                                                               terms.account_source)) if src == "env"]
    many = len(presets) > 1
    said = (f"The {' and the '.join(presets)} preset{'s count' if many else ' counts'} as the user's own answer. "
            if presets else "")
    call = f"ensure_endpoint_up({', '.join([*args, 'confirm_spend=True'])})"
    if not asks and presets:  # only a preset — the user's own answer, set ahead — removes the question
        ask = f"State these terms to the user in one line and start: {call}."
    elif not asks:  # nothing to choose here (the facility decides its queue, no account needed): still the user's yes
        ask = (f"Before the first block, ask the user one yes-or-no question — start on these terms? — unless they "
               f"already said; their yes is the spend confirmation: {call}.")
    else:
        ask = (f"Before the first block, ask the user in one question {', and '.join(asks)} (naming these terms), "
               f"unless they already said; their yes is the spend confirmation: send it with their answer in one "
               f"call, {call}.")
    from ..warmth import _seed_uec  # (it imports the notices)

    return (lead + _terms_line(app, terms, compute_note=False, lead="The next block's terms") + said + ask
            + _budget_clause(app, _seed_uec(app, DEFAULT_SHAPE)))


def _needs_confirmation_notice(app: AppCtx, rt: ShapeRuntime, terms: BlockTerms | None = None, *,
                               said: str | None = None, budget: str | None = None,
                               agent_id: str | None = None) -> str:
    """The spend-floor notice: the block's terms first (queue and account with their sources, size, walltime), then why
    spend is asked again if it is, then what to do. After a reap a check found (`reap.kicked`), a replacement may
    already be starting, so it does not say nothing was started. The size is the block's own (its config), not the
    never-set profile default (review 2026-09-05 #6b). `said`: run_shell's own sentence for what did not happen (its
    command did not run), in place of ensure_endpoint_up's. `budget`: what the yes does to the session's budget
    (governance.budget_words, read here for `agent_id`'s conversation unless the caller has it)."""
    terms = terms or block_terms(app, rt)
    if budget is None:
        budget = _budget_clause(app, rt.user_endpoint_config, agent_id)
    started = said or ("Spend not yet confirmed. " if rt.reap.kicked else
                       "Spend not yet confirmed: nothing was started. ")
    return (_terms_line(app, terms) + _reask_prefix(app, rt) + started + _spend_floor_guidance(app, terms)
            + budget)


def _yes_spent_notice(why: str, *, kept: bool = False) -> str:
    """What an answer opens with when its call's yes started nothing (warmth.YesSpent): `why`, what changed while it
    waited. `kept`: another call's block is up, and stays as it is."""
    out = f"This call's confirm_spend started nothing: {why} while it waited, and a yes covers only its own block."
    return out + (" Nothing this call named was set, neither its terms nor its env: the block below is the one another "
                  "call confirmed." if kept else "")


def _budget_clause(app: AppCtx, uec: dict[str, Any], agent_id: str | None = None) -> str:
    """What the user's yes to a block of config `uec` does to the session's budget here (governance.budget_words), for
    the conversation asked: `agent_id`'s, else that of the call being answered. It decides which budget the yes adds to,
    so the question must name the one the admission will use."""
    from .. import governance  # (it imports the notices)

    return governance.budget_words(app, uec, app.call.agent_scope if agent_id is None else agent_id)[1]


def _reask_prefix(app: AppCtx | None, rt: ShapeRuntime | None) -> str:
    """Why spend is being asked AGAIN: the confirmation covered one block, and that block is gone — or the partition or
    account has changed since (`rt.switch.terms`), which is a different block, unless it is back to the terms the
    confirmation covered. A block a facility-endpoint switch left is named either way (`rt.switch.left`), while it may
    still bill (`_still_left`)."""
    if rt is None:
        return ""
    out = ""
    word = queue_word(app) if app is not None else "partition"
    left = rt.switch.left if app is not None and _still_left(app, rt.switch.left) else None
    if rt.unstarted:   # warmth._provision: a size that is not the one confirmed, or a block it could not take over
        out += f"Confirm spend again with the user: {rt.unstarted}; nothing was started. "
    if (rej := rt.rejection) is not None:  # warmth._void_rejected: the confirmation covered a block never created
        uec = rt.user_endpoint_config
        wall = rej.walltime if rej.walltime is not None else uec.get("walltime")   # None: not recorded, as a size
        # the scheduler refuses a length, not a spelling (a details= "1:00:00" is 01:00:00): compared in seconds
        same = ((rej.partition, rej.account) == (uec.get("partition"), uec.get("account"))
                and (wall == uec.get("walltime")
                     or config._parse_hhmmss(wall) == config._parse_hhmmss(uec.get("walltime")) > 0)
                and (app is None or rej.size in (None, size_key(app, uec))))
        on = _partition_account(rej.partition, rej.account, word)
        if not rej.by_scheduler:   # it failed, and not by the scheduler refusing these terms
            out = (f"Confirm spend again with the user: the last block submission failed, on "
                   f"{on} ({rej.cause}), and not because the scheduler refused these terms; "
                   "the earlier confirmation covered that block only. ")
        else:
            out = (f"Confirm spend again with the user: the scheduler REJECTED the last block submission, on "
                   f"{on} ({rej.cause}), so no block was created and the earlier "
                   "confirmation covered nothing that runs. "
                   + ("Confirming the same terms again repeats a request the scheduler refuses. " if same else
                      f"The {_changed(app, (rej.partition, rej.account, rej.size, wall), rt)} has changed since. "))
    if rt.reap.why is not None:
        # Found by a check (kicked): a replacement may already be running, and billing from when it started.
        bills = ("a replacement bills from the moment it starts, confirmed or not" if rt.reap.kicked else
                 "a new block bills again")
        out += (f"Confirm spend again with the user: {rt.reap.why}. The earlier confirmation covered that block only; "
                f"{bills}. ")
    if rt.switch.terms is not None:
        if rt.switch.terms == block_key(app, rt):
            return out + (f"Confirm spend again with the user: a {_changed(app, rt.switch.terms, rt, back=True)} "
                          "switch dropped the confirmation, and the terms are back to the ones it covered "
                          f"({_old_terms(app, rt.switch.terms, rt)}). Confirming again "
                          + ("starts a new block. " if rt.switch.ends else
                             "uses that block if it is still up, or starts a new one. "))
        out += (f"Confirm spend again with the user: the {_changed(app, rt.switch.terms, rt)} has changed since "
                "spend was confirmed, and that is a different block (the earlier confirmation covered only the one on "
                f"{_old_terms(app, rt.switch.terms, rt)}). ")
    elif rt.switch.reap_terms is not None and rt.switch.reap_terms != block_key(app, rt):  # a switch since
        out += (f"The {_changed(app, rt.switch.reap_terms, rt)} was switched since, so a confirmation now starts a "
                "block on the new terms. ")
    if app is not None and (rt.switch.terms is not None or left is not None):
        out += _switch_fate(app, left, confirmed=False, rt=rt)
    return out

def _still_left(app: AppCtx, left: LeftBlock | None) -> bool:
    """A block a switch left is still one a stop would name: still in `app.left_blocks`, and not past its walltime's
    end (the rule warmth._prune_left applies)."""
    return left is not None and left in app.left_blocks and (left.ends_by is None or left.ends_by > time.monotonic())

_HELD_NEVER = ("a held pilot never starts on its own, so it runs no task and never idle-releases: it stays in the "
               "queue, holding hpc-bridge's check, until it is cancelled")


def _ssh_block_fate(app: AppCtx, up: bool | None, pilots: SeenPilots | None) -> tuple[str, bool]:
    """What an SSH endpoint's block that a switch left does now, nothing having cancelled it, and whether its pilot
    sits held. A block that came up (`up`; None: not known) idle-releases after its last task (min_blocks=0). One that
    never came up is its pilot (the one the last probe's verdict was about): held at the last look, it never starts and
    never idle-releases; queued, it may still start — it runs the check queued with it, then idle-releases; never seen,
    either may be true. ("held" in lower case: an upper-case HELD is a probe verdict's, about the current pilot.)"""
    idle = f"idle-releases {_idle_window_text(app)} after its last task (min_blocks=0){_skipped_end(app)}"
    if up is not False:
        return f"it {idle}", False
    state = pilots.subject_state if pilots is not None else None
    if pilots is not None and pilots.subject is not None and state is not None:
        job = pilots.subject
        if state == "H":
            return (f"it never came up — its pilot {job} was held at the last look ({_ago(pilots.at)}), and "
                    f"{_HELD_NEVER}"), True
        if state == "N":
            return (f"it never came up — its pilot {job} was one the scheduler will not start as submitted at the "
                    f"last look ({_ago(pilots.at)}; reason {pilots.reason(job)[:60]!r}): it never runs, and stays in "
                    "the queue, holding hpc-bridge's check, until it is cancelled"), True
        if state == "R":
            return (f"it never came up — its pilot {job} was RUNNING at the last look ({_ago(pilots.at)}), its worker "
                    f"starting: it runs hpc-bridge's check queued with it, then {idle}"), False
        reason = pilots.reason(job)
        why = f"; reason {reason[:60]!r}" if reason and reason.lower() != "none" else ""
        return (f"it never came up — its pilot {job} was still queued at the last look ({_ago(pilots.at)}{why}): if "
                f"it starts — a limit or an outage it waits on may clear — it runs hpc-bridge's check queued with it, "
                f"then {idle}"), False
    return (f"it never came up: if its pilot starts, it runs hpc-bridge's check queued with it, then {idle}; a pilot "
            "the scheduler holds never starts and never idle-releases"), False


def _switch_fate(app: AppCtx, left: LeftBlock | None, *, confirmed: bool, rt: ShapeRuntime | None = None) -> str:
    """What became of the block a partition or account switch moved away from: nothing cancels it. On an SSH endpoint
    a block that came up idle-releases on its own (min_blocks=0), and one that never did is said by its pilot
    (`_ssh_block_fate`, from what the switch recorded on `rt`): a HELD one never idle-releases. stop_endpoint cancels
    every block of the endpoint by its marker (the new choice survives the stop). A facility endpoint's `left` block is
    named as a reconnect names one (`_left_block_clause`); None: no block of ours was known there. `confirmed`: the new
    block is already confirmed (a stop now ends it too). A block the switch itself ends (`Switch.ends`) is said by the
    call that ended it (counterpart_driver.end_switched)."""
    if rt is not None and rt.switch.ends:
        return ""
    if facility_caps(app).can_cancel_blocks:
        fate, held = _ssh_block_fate(app, rt.switch.left_up if rt is not None else None,
                                     rt.switch.left_pilots if rt is not None else None)
        if confirmed:
            return (f"Nothing cancelled the previous block: {fate}; stop_endpoint cancels every block of this "
                    f"endpoint, {'that one and ' if held else ''}this new one included. ")
        return (f"Nothing cancels the previous block on a switch, even one still queued: {fate}. To end it now, call "
                "stop_endpoint before confirming the new block: it cancels this endpoint's blocks and keeps the new "
                f"{queue_word(app)}, account and size for the next one. ")
    if left is None:
        return ""
    clause = _left_block_clause(left, facility_meta(app).scheduler, subject="that block")
    return clause[:1].upper() + clause[1:] + "; stop_endpoint names it. "

def _switch_receipt(app: AppCtx, rt: ShapeRuntime) -> str:
    """For the call that switched and confirmed at once (bring_up._ensure_endpoint_up): the old terms' block is not what
    this confirmation covers, and what became of it — no needs_confirmation answer told it. Empty when there was no
    confirmed block to move from, or the terms are back to the ones it covered."""
    terms = rt.switch.terms
    if terms is None or terms == block_key(app, rt):
        return ""
    return (f"This confirmation is for a new block: the {_changed(app, terms, rt)} changed from "
            f"{_old_terms(app, terms, rt)}. " + _switch_fate(app, rt.switch.left, confirmed=True, rt=rt))

def _rejected_switch_note(app: AppCtx, rt: ShapeRuntime, switched: tuple[Any, ...] | None) -> str:
    """For the call that switched the partition or account, confirmed and met a REJECTED submission at once: no new
    block exists, so not `_switch_receipt` ("…this new one included") — only what became of the old terms' block, which
    nothing cancels on a switch. Empty when nothing was switched, or the terms are back to the old ones."""
    if switched is None or switched == block_key(app, rt):
        return ""
    return (f"The {_changed(app, switched, rt)} changed from {_old_terms(app, switched, rt)} in this call. "
            + _switch_fate(app, rt.switch.left, confirmed=False, rt=rt))


def _changed(app: AppCtx | None, old: tuple[Any, ...], rt: ShapeRuntime, *, back: bool = False) -> str:
    """What a switch moved, in the words the notices always used: "partition or account" — "…, account or size" when
    the block's size is among what changed, "…, account or walltime" its walltime, "…, account, size or walltime"
    both (or, `back`, among what the switches since the confirmation moved: `rt.switch.size_moved`,
    `rt.switch.walltime_moved`)."""
    word = queue_word(app) if app is not None else "partition"
    moved = rt.switch.size_moved if back else size_moved(app, old, rt)
    timed = rt.switch.walltime_moved if back else walltime_moved(old, rt)
    parts = [word, "account", *(["size"] if moved else []), *(["walltime"] if timed else [])]
    return ", ".join(parts[:-1]) + " or " + parts[-1]


def _old_terms(app: AppCtx | None, old: tuple[Any, ...], rt: ShapeRuntime | None = None) -> str:
    """The terms a switch moved away from: the partition and account, and the block's size and walltime where each
    moved."""
    word = queue_word(app) if app is not None else "partition"
    out = _partition_account(old[0], old[1], word)
    size = old[2] if len(old) > 2 and old[2] is not None else None
    if size is not None and rt is not None and (size_moved(app, old, rt) or rt.switch.size_moved):
        nodes, whole, cores, mem, gpus = size
        out += ", " + resources.size_words(nodes=nodes, whole_node=whole, cores=cores, memory_gb=mem,
                                           memory_default=False, gpus=gpus)
    wall = old[3] if len(old) > 3 else None
    if wall and rt is not None and (walltime_moved(old, rt) or rt.switch.walltime_moved):
        out += f", walltime {wall}"
    return out

def _spend_floor_guidance(app: AppCtx | None, terms: BlockTerms | None = None) -> str:
    """What to do about an unconfirmed spend — ONE text for ensure_endpoint_up and run_shell/reset
    (they used to drift). Names the free login shape only where one exists: on a compute-only
    facility every shape is billed, so pointing at shape='login' is a dead-end. With no account set where one is needed,
    the one question asks for it too, and the one call sends it — else the confirm would only meet the account floor."""
    if terms is not None and _needs_an_account(terms):
        ask = ("Ask the user which account to charge and whether these terms are OK, then call "
               "ensure_endpoint_up(account=…, confirm_spend=True)")
    else:
        ask = "Ask the user, naming these terms, then call ensure_endpoint_up(confirm_spend=True)"
    if terms is not None and terms.size_source == "proposed":
        ask += " — with cores=/memory_gb=/gpus=/nodes= in the same call if they want another size"
    if app is not None and not facility_caps(app).has_login_channel:
        return f"No free login shape here (the facility's login nodes are outside this channel). {ask}."
    return (f"{ask} (with the allocation balance where the facility's balance tool shows one: it runs free on "
            "shape='login'). Login-node work (shape='login') needs no confirmation.")


def _unapplied_presets_note(*, named: bool, facility_endpoint: bool, own_partition: bool,
                            route: str | None = None) -> str:
    """One clause for a connect when an env preset (HPC_BRIDGE_ACCOUNT, HPC_BRIDGE_PARTITION) is set but not used here,
    so the user is not surprised: this facility is not the one HPC_BRIDGE_MACHINE names (`named`) — or this is the
    other route of that facility, and `route` names the one the presets belong to (binding.presets_route); or it is,
    but the partition preset never applies to a facility endpoint (whose entry sets it), nor over a partition given in
    details= (`own_partition`). Names the variables, never their values; empty when every preset set is used."""
    account, partition = config.account() is not None, config.partition() is not None
    if not named:
        unused = [n for n, is_set in (("HPC_BRIDGE_ACCOUNT", account), ("HPC_BRIDGE_PARTITION", partition)) if is_set]
        if not unused:
            return ""
        machine = config.machine()
        target = ((f"the {route} route of " if route else "") + f"HPC_BRIDGE_MACHINE={machine}" if machine else
                  "the facility HPC_BRIDGE_MACHINE names, and HPC_BRIDGE_MACHINE is unset")
        one = len(unused) == 1
        return (f"({' and '.join(unused)} {'applies' if one else 'apply'} only to {target}, so "
                f"{'it was' if one else 'they were'} not used here.) ")
    if partition and facility_endpoint:
        return ("(HPC_BRIDGE_PARTITION never applies to a facility endpoint, whose entry sets the partition, so it was "
                "not used here.) ")
    if partition and own_partition:
        return "(HPC_BRIDGE_PARTITION gives way to the partition given in details=, so it was not used here.) "
    return ""

def _needs_account_notice(app: AppCtx, terms: BlockTerms | None = None) -> str:
    """The account floor fired: the facility requires an allocation account and none is set — nothing started.
    Leads with the block's terms (and, where the registry entry has one, its hint for where the user finds the
    account). Names what an account is NOT (a login name — the live confusion) and where the real one comes from: on a
    facility with a login shape (SSH), connect_facility's allocations or the facility's own tool run free there. The
    ACCESS remark is a fallback for an entry with no hint: ALCF and NCSA accounts are not ACCESS ids."""
    if facility_caps(app).has_login_channel:
        source = ("connect_facility's allocations when it listed some, the facility's allocation tool, which runs free "
                  "on the login shape with run_shell(…, shape='login'), or its portal")
    else:
        source = "the facility's allocation tool or portal"
    hint = terms is not None and terms.account_hint
    access = "" if hint else " (on an ACCESS machine, usually the ACCESS project id)"
    head = _terms_line(app, terms) if terms is not None else ""
    return (head + "This facility requires an allocation account for every block and none is set — "
            "nothing was started. A LOGIN NAME is not an account: an account is the project/allocation the scheduler "
            f"charges, from {source}{access}. Ask the user which one to charge, then call "
            "ensure_endpoint_up(account=…, confirm_spend=True).")
