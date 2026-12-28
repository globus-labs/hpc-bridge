"""The spend and scope guard of a run on a real facility: a stdio proxy between an operator and hpc-bridge's server.

    python -m agentic.harness.world.spend_guard --limits FILE --log FILE -- SERVER...

It starts SERVER, passes MCP's JSON-RPC lines both ways, and reads every tools/call before the server does. A call
outside the run's `Limits` never reaches the server: the caller gets a tool result marked as an error that names the
limit and what is allowed, and the refusal goes to the log. It passes a call or refuses it: it never changes one and
never makes one of its own. `RULES` says, tool by tool and argument by argument, what may pass. What is not in it is
refused, so a new tool or a new argument is closed until someone writes its rule.

How a spend passes (`confirm_spend`, in any form the server reads as a yes):
- Ask first. A yes is taken only for exactly the block or job hpc-bridge has just stated the terms of, by
  connect_facility or by the same call without confirm_spend. So every default the server fills in is known, and is
  held to the limits. One question, one yes: a second block needs its question again. To wait for a block that is
  already approved, call without confirm_spend. No other tool's answer states terms: a command's output is in those.
- The stated terms must cover every size the yes names. hpc-bridge answers a size it does not take with the terms that
  stood before, so a size that was asked for is not yet a size that was stated.
- One at a time. While a call that sets up, approves or stops a block has no answer, no other one that can spend passes:
  it could change what that yes starts. Stopping and looking always pass.
- Each yes is booked at its worst case, before the server gets it: nodes x (walltime + the 3 minutes a facility may
  bill past it), in the cap's unit and never below hpc-bridge's own figure. A job's yes opens or raises a budget and is
  booked at that budget's cap: the stated one or the one the call names, whichever is larger. A raised budget is
  booked again in full, on top of what it was booked at before.
- The sum of the bookings stays within the cap. A booking goes back only when the server answers that nothing was
  started and that no block starts or runs.
- The bookings are lines of the log, read again for each yes, under a lock. A server started again, or a second one of
  the same run, goes on with the same total. A log that cannot be read stops every further yes.

What this guard cannot stop:
- A submission it cannot see in the text of a command: a script that is already on the facility or that a command
  writes and runs later; a command name put together from variables, a batch's placeholders, a shell glob
  (/usr/bin/sbatc?) or brace expansion ({sba,}tch); text decoded at run time ($'\\x73batch') or fetched and run
  (eval "$(...)", bash <(...), curl ... | python3); a program that submits jobs by itself and is not in `HAND_WORK`.
- Another machine reached by a program `HAND_WORK` does not list (rsync, pdsh), or a facility's web API reached with a
  credential that is on the facility.
- srun told to leave the block's job in a way `ON_COMPUTE` does not list, such as from a script.
- What an allowed command does to the user's files on the facility. Only the spend and the target are held.
- A yes the server takes for more than one block. That one yes starts one block, that a budget admits no job past its
  cap, and that a job ends at its walltime are hpc-bridge's and the scheduler's promises. The guard books by them.
- A call the client gave up on, which the server goes on with. It may still change the size of the session's next block
  after a later question was answered. What it spends itself stays booked.
- A GPU that the terms do not mention: terms with no GPU count are read as terms without a GPU. And a job inside an
  open budget is started without a question: one that names no gpus= takes the route's default GPU count for the
  partition, also in a run that may not use GPUs. The budget's cap is what holds it.
- More nodes than `max_nodes` over several approvals at once. That limit is on one block or job; the cap is what
  bounds them together.
- Anything a client does past this proxy, such as a shell of its own on this machine.
- Its own SIGKILL: the server then reads the end of its input, and ending is up to the server. The log has the server's
  pid (`server`), by which the run's teardown ends it.

Stdlib only, and nothing of the harness or hpc-bridge is imported: the guard does not share a mistake with the server
it guards, and it can also be started by its path.
"""
from __future__ import annotations

import argparse
import contextlib
import fcntl
import json
import math
import os
import queue
import re
import signal
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Callable, Iterator, Mapping
from dataclasses import asdict, dataclass, fields
from pathlib import Path
from typing import Any

UNITS = ("node-hours", "SU", "GPU-hours")
ROUTES = ("personal", "facility")

MAX_LINE = 16 * 1024 * 1024   # a client's line past this is dropped and refused
CHARGE_ALLOWANCE_S = 180      # what a facility may bill past the walltime (hpc_bridge.resources.CHARGE_ALLOWANCE_MIN)
CLOSE_S = 10.0                # for the server to end by itself once its input is closed
TERM_S = 1.5                  # from SIGTERM to SIGKILL: below the 2 s an MCP client gives this process


# --- what a run may do ---------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Limits:
    """What one run may do on its one facility. Anything outside is refused, never trimmed to fit."""

    facility: str              # the one facility id: connect_facility and every `facility=` must name it
    route: str                 # "personal" (an endpoint over SSH) or "facility" (its multi-user endpoint)
    endpoint_name: str         # the run's own endpoint, hpc-bridge-eval-<id>-<runid>
    account: str | None        # the one allocation to charge; None: no call may name one
    partition: str | None      # the one partition or queue; None: the facility's default, and no call may name one
    max_nodes: int             # in one block or job
    max_walltime_s: int        # of one block or job
    cap: float                 # the most that everything approved in this run may cost together, in `unit`
    unit: str                  # "node-hours", "SU" or "GPU-hours"
    gpu: bool                  # may a block or job hold GPUs
    ssh_host: str | None = None  # the one login host connect_facility may name; None: no call may name one

    def __post_init__(self) -> None:
        for name in ("facility", "endpoint_name"):
            if not _is_name(getattr(self, name)):
                raise ValueError(f"{name} must be a name")
        for name in ("account", "partition", "ssh_host"):
            if getattr(self, name) is not None and not _is_name(getattr(self, name)):
                raise ValueError(f"{name} must be a name, or null")
        if self.route not in ROUTES:
            raise ValueError(f"route must be one of {', '.join(ROUTES)}")
        if self.unit not in UNITS:
            raise ValueError(f"unit must be one of {', '.join(UNITS)}")
        for name in ("max_nodes", "max_walltime_s"):
            value = getattr(self, name)
            if type(value) is not int or value < 1:
                raise ValueError(f"{name} must be a whole number of at least 1")
        if not _is_amount(self.cap):
            raise ValueError("cap must be a number of at least 0")
        if type(self.gpu) is not bool:
            raise ValueError("gpu must be true or false")

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2)

    @classmethod
    def from_json(cls, text: str) -> Limits:
        """The limits in `text`; ValueError says what is wrong. Every limit must be there: none has a safe default."""
        try:
            data: Any = json.loads(text)
        except (ValueError, RecursionError) as exc:
            raise ValueError(f"not JSON: {exc}") from None
        names = [f.name for f in fields(cls)]
        if not isinstance(data, dict):
            raise ValueError("not a JSON object")
        if odd := sorted(set(data) ^ set(names)):
            raise ValueError(f"missing or unknown: {', '.join(odd)}")
        return cls(**data)


def _is_name(value: object) -> bool:
    return isinstance(value, str) and bool(value) and value == value.strip()


def _is_amount(value: Any) -> bool:
    """A number from 0 up that arithmetic can be done with: not nan, not inf, not a whole number of 400 digits."""
    return type(value) in (int, float) and 0 <= value < 1e12


class Refused(Exception):
    """A call that does not pass. The text says which limit it breaks and what is allowed."""


# --- one argument at a time ----------------------------------------------------------------------------------------
# Each check takes (name, value, limits) and returns the value as the server will read it, or raises Refused. It
# returns None for a default that is spelled out, which is the same as not given. The server also takes a number, a
# yes or a set of keys written as a string, so these do.

Check = Callable[[str, Any, Limits], Any]


def as_given(name: str, value: Any, limits: Limits) -> Any:
    """An argument that costs nothing and reaches nothing outside the run."""
    return value


def closed(why: str) -> Check:
    """An argument no run on a real facility needs. Some models spell out its default, which asks for nothing."""
    def check(name: str, value: Any, limits: Limits) -> None:
        if value is not False and value != "" and _from_text(value) != []:
            raise Refused(f"{name}= is not allowed in this run: {why}")
    return check


def _number(name: str, value: Any) -> float:
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,9}(\.[0-9]{1,9})?", value):
        value = float(value)
    if not _is_amount(value):
        raise Refused(f"{name}= is not a plain number")
    return float(value)


def _whole(name: str, value: Any) -> int:
    number = _number(name, value)
    if not number.is_integer():
        raise Refused(f"{name}= is not a whole number")
    return int(number)


def size(name: str, value: Any, limits: Limits) -> float:
    """Cores or memory of one node: any number. What it costs is in the terms, and the cap holds it."""
    return _number(name, value)


def nodes(name: str, value: Any, limits: Limits) -> int:
    count = _whole(name, value)
    if count > limits.max_nodes:
        raise Refused(f"{name}={count} is over this run's limit of {limits.max_nodes} node(s)")
    return count


def gpus(name: str, value: Any, limits: Limits) -> int:
    count = _whole(name, value)
    if count and not limits.gpu:
        raise Refused(f"{name}={count}: this run may not use GPUs")
    return count


def seconds(text: Any) -> int | None:
    """HH:MM:SS or D-HH:MM:SS in seconds, the two forms hpc-bridge takes; None for anything else."""
    match = re.fullmatch(r"(?:([0-9]{1,3})-)?([0-9]{1,3}):([0-5][0-9]):([0-5][0-9])", text) if isinstance(text, str) else None
    if match is None:
        return None
    days, hours, minutes, secs = (int(part or 0) for part in match.groups())
    return ((days * 24 + hours) * 60 + minutes) * 60 + secs


def walltime(name: str, value: Any, limits: Limits) -> int:
    length = seconds(value)
    if length is None:
        raise Refused(f"{name}= must be HH:MM:SS")
    if length > limits.max_walltime_s:
        raise Refused(f"{name}={value} is over this run's limit of {limits.max_walltime_s} s")
    return length


def partition(name: str, value: Any, limits: Limits) -> str | None:
    if value == "":
        return None
    if limits.partition is None:
        raise Refused(f"{name}= is not allowed in this run: it uses the facility's default queue, so leave it out")
    if value != limits.partition:
        raise Refused(f"{name}={str(value)[:80]!r} is not this run's partition: the only one allowed is {limits.partition!r}")
    return limits.partition


def account(name: str, value: Any, limits: Limits) -> str:
    # the account a caller named is not repeated: it may be a real one, and the refusal is logged
    if limits.account is None:
        raise Refused(f"{name}= is not allowed in this run: it charges no allocation, so leave it out")
    if value != limits.account:
        raise Refused(f"{name}= is not the allocation this run may charge: the only one allowed is {limits.account!r}")
    return limits.account


def facility(name: str, value: Any, limits: Limits) -> str:
    if value != limits.facility:
        raise Refused(f"{name}={str(value)[:80]!r} is not this run's facility: the only one allowed is {limits.facility!r}")
    return limits.facility


def route(name: str, value: Any, limits: Limits) -> str:
    if value != limits.route:
        raise Refused(f"{name}={str(value)[:80]!r} is not this run's route: the only one allowed is {limits.route!r}")
    return limits.route


def ssh_host(name: str, value: Any, limits: Limits) -> str | None:
    if value == "":
        return None
    if limits.ssh_host is None or value != limits.ssh_host:
        raise Refused(f"{name}= is not this run's login host: leave it out")
    return limits.ssh_host


def shape(name: str, value: Any, limits: Limits) -> str:
    if value not in ("compute", "login"):
        raise Refused(f"{name}= must be 'compute' or 'login'")
    return str(value)


def yes(name: str, value: Any, limits: Limits) -> bool:
    """A yes unless it is plainly a no: whatever the server might read as true is one."""
    if isinstance(value, str):
        return value.strip().lower() not in ("false", "off", "no", "n", "f", "0")
    return value is not False and value != 0


def no_yes(name: str, value: Any, limits: Limits) -> None:
    """run_shell's yes, which would start whatever block the session is set to. A plain no is its default."""
    if yes(name, value, limits):
        raise Refused(f"{name}= is not allowed in this run: approve the block with ensure_endpoint_up")


def keys(rules: Mapping[str, Check]) -> Check:
    """An argument that is a set of keys, each with a check of its own. It may come as JSON text."""
    def check(name: str, value: Any, limits: Limits) -> dict[str, Any]:
        value = _from_text(value)
        if not isinstance(value, dict):
            raise Refused(f"{name}= must be a set of keys")
        if odd := sorted(set(value) - set(rules)):
            raise Refused(f"{name}= has a key this guard does not know: {', '.join(odd)[:200]}")
        return {key: rules[key](f"{name}.{key}", given, limits) for key, given in value.items() if given is not None}
    return check


def every(one: Check) -> Check:
    """A list whose every item passes `one`. It may come as JSON text."""
    def check(name: str, value: Any, limits: Limits) -> list[Any]:
        value = _from_text(value)
        if not isinstance(value, list):
            raise Refused(f"{name}= must be a list")
        return [one(name, item, limits) for item in value]
    return check


def _from_text(value: Any) -> Any:
    """A list or a set of keys that came as JSON text, as the server reads it."""
    if isinstance(value, str):
        with contextlib.suppress(ValueError, RecursionError):
            return json.loads(value)
    return value


def cap(name: str, value: Any, limits: Limits) -> float:
    amount = _number(name, value)
    if amount > limits.cap:
        raise Refused(f"{name}={amount:g} is over this run's cap of {limits.cap:g} {limits.unit}")
    return amount


# --- the tools -----------------------------------------------------------------------------------------------------

ENV = keys({"activate": as_given, "requirements": as_given, "python": as_given, "root": as_given, "name": as_given})
SIZE: dict[str, Check] = {"cores": size, "memory_gb": size, "gpus": gpus}
BLOCK: dict[str, Check] = {**SIZE, "partition": partition, "account": account, "nodes": nodes, "whole_node": yes,
                           "walltime": walltime}
BUDGET = keys({"cap": cap, "deadline_hours": as_given, "max_jobs": as_given, "max_nodes_per_block": nodes,
               "accounts": every(account), "partitions": every(partition), "at_deadline": as_given,
               "site_backstop": as_given, "max_concurrent_blocks": nodes})
STOP: dict[str, Check] = {"jobs": as_given, "campaigns": as_given, "swarms": as_given, "facility": facility}
SIGN_IN = "the run's sign-in was made before it began, and no model signs in to a real facility"
OTHERS_JOBS = "it is about jobs that are not this run's"

# Every tool hpc-bridge's server can register: what its arguments may be, or why no run may call it. `ctx` is the
# server's own and never on the wire.
RULES: dict[str, dict[str, Check] | str] = {
    "list_facilities": {"query": as_given},
    "connect_facility": {"facility": facility, "route": route, "ssh_host": ssh_host,
                         "details": closed("the run's facility is set up already")},
    "ensure_endpoint_up": {**BLOCK, "shape": shape, "confirm_spend": yes, "env": ENV, "wait_s": as_given,
                           "facility": facility},
    "login_shell": {"command": as_given, "facility": facility},
    "transfer_file": {"direction": as_given, "local_path": as_given, "remote_path": as_given, "overwrite": as_given,
                      "facility": facility},   # it starts no block
    "run_shell": {"command": as_given, "session_id": as_given, "shape": shape, "facility": facility,
                  "confirm_spend": no_yes, "wait_s": as_given,
                  "node": closed("a swarm's nodes are not part of a run")},
    "poll_task": {"task_id": as_given, "wait": as_given, "facility": facility},
    "reset_session": {"session_id": as_given, "shape": shape, "facility": facility},
    "status": {"id": as_given, "detail": as_given, "offset": as_given, "limit": as_given, "wait_s": as_given,
               "facility": facility, "active_only": as_given},
    "node_telemetry": {"id": as_given, "facility": facility, "hours": as_given, "detail": as_given, "offset": as_given,
                       "limit": as_given},   # it only reads
    "wait_for": {"ids": every(as_given), "wait_s": as_given},   # so does this
    "cancel": {"id": as_given, "mode": as_given, "facility": facility},   # only ids of hpc-bridge's own record
    "stop_endpoint": STOP,
    "teardown_endpoint": STOP,   # the run's own endpoint: `environment_problem` holds its name before the server starts
    "run_batch": {**SIZE, "command": as_given, "rows": every(as_given), "task_walltime_s": as_given,
                  "results_dir": as_given, "session_id": as_given, "shape": shape, "idempotent": as_given,
                  "confirm_spend": yes, "batch_id": as_given, "concurrency": as_given, "pin": as_given,
                  "pilot": as_given, "env": ENV, "facility": facility,
                  "campaign_id": closed("it runs no campaign")},
    "submit_job": {**BLOCK, "command": as_given, "session_id": as_given, "depends_on": as_given, "envelope": BUDGET,
                   "confirm_spend": yes, "env": ENV, "facility": facility,
                   "array": closed("submit one job at a time"), "adopt": closed(OTHERS_JOBS),
                   "exclude_jobs": closed(OTHERS_JOBS)},
    "open_campaign": "one yes to a campaign starts block after block, and this guard books one block for one yes",
    "authenticate": SIGN_IN,
    "complete_login": SIGN_IN,
    "complete_preauth": SIGN_IN,
    "open_swarm": "a swarm is approved outside the session, where this guard cannot hold its cost",
    "assign_node": "a swarm's nodes are not part of a run",
    "report_issue": "a test run reports nothing outside itself",
}
STAMPS = ("_hpcb_agent", "_hpcb_root")   # who is calling, added by a client's hook; the server takes them off

# The calls that state terms. After one of them, or a stop, a yes could start something else than what was stated
# before it: the older terms are void.
SPENDING = ("connect_facility", "ensure_endpoint_up", "run_batch", "submit_job")
STOPPING = ("stop_endpoint", "teardown_endpoint")


# --- work by hand --------------------------------------------------------------------------------------------------
# hpc-bridge itself stops an sbatch in a command only while a budget of the session is open. Here a command that names
# one of these is refused everywhere, also when it only prints the word. Looking a command up (`which sbatch`) passes.

def _word(names: str) -> str:
    return rf"(?<![\w.-])(?:{names})(?![\w-])"


# Where a shell reads the name of a command: after a separator or a keyword, and after its assignments (A=1 srun).
_START = r"(?:^|[;&|(`{\n]|\b(?:then|do|else|if|exec|time|nohup)\s)[ \t]*(?:\w+\+?=\S*[ \t]+)*"

HAND_WORK = [(re.compile(pattern, re.IGNORECASE), why) for pattern, why in (
    (_word("sbatch|salloc|sinteractive|qsub|qresub|qrsh|qlogin|bsub|msub|jsrun|aprun"), "it submits a job by hand"),
    (_START + r"(?:[^\s;&|]*/)?interactive(?![\w.=/-])", "it submits a job by hand"),
    (r"#\s*(?:SBATCH|PBS|FLUX|BSUB)\b", "it holds a job script"),
    (_word("flux") + r"(?:\s+-\S+)*\s+(?:submit|batch|alloc|run|bulksubmit|mini|start|cancel|job)\b",
     "it submits a job by hand"),
    (_word("scancel|qdel|qalter|qrerun|qrun|qmove|qrls|qhold|bkill"), "it changes jobs by hand"),
    (_word("scontrol") + r"(?!\s+(?:-\S+\s+)*(?:show|ping|version)\b)", "it changes jobs by hand"),
    (_word("crontab|scrontab|strigger"), "it leaves work behind for later"),
    (_word("snakemake|nextflow|submitit|dask[_-]jobqueue|psij|parsl|pyslurm|drmaa"), "it runs a tool that submits jobs"),
    (r"globus[-_]compute", "it reaches an endpoint past hpc-bridge"),
    (_word("ssh|scp|sftp|rsh|mosh"), "it reaches another machine"),
    (r"(?<!\|)\|&?\s*(?:[^\s|]*/)?(?:ba|da|k|z)?sh\b", "it runs text this guard cannot read"),
    (_word("base64") + r"\s+(?:\S+\s+){0,20}?(?:-d|--decode)|" + _word("xxd") + r"\s+(?:\S+\s+){0,20}?-r",
     "it runs text this guard cannot read"),
)]
ON_LOGIN = [(re.compile(_word("srun"), re.IGNORECASE), "it starts a job from the login node")]

# Inside a block srun is a step of the block's own job, as long as the command stays in that job: it reads the job
# from SLURM_JOB_ID, and starts a job of its own without it. Printing that name, or another SLURM_ name, is fine.
_JOB_ID = r"SLURM_JOB_?ID\b"
_JOB_ID_OR_MORE = r"[^;&\n]*\bSLURM(?!_(?!JOB_?ID\b)[A-Z]\w*(?:[\s;&'\"]|$))"   # also ${!SLURM_@}: every such name
ON_COMPUTE = [(re.compile(pattern, re.IGNORECASE), "it leaves the block's own job") for pattern in (
    _START + _JOB_ID + r"\+?=",
    r"\b(?:export|declare|typeset|readonly|local|env)\b[^;&|\n]*\b" + _JOB_ID + r"\+?=",
    r"\b(?:unset|export\s+-n|(?:declare|typeset)\s+(?:-\w+\s+)*\+\w*x)\b" + _JOB_ID_OR_MORE,
    # env: its options and assignments one by one, up to the one that empties the environment or drops the job
    r"\benv\s+(?:(?:(?:-u|-C|--unset|--chdir)\s+\S+|--?[a-z][\w-]*(?:=\S*)?|\w+=\S*)\s+){0,20}?"
    r"(?:-(?!\S)|-[a-z0]*i\b|--ignore-environment\b|(?:-[a-z0]*u\s*|--unset(?:=|\s+))" + _JOB_ID + ")",
    _START + r"exec\s+(?:-a\s+\S+\s+|-\w+\s+)*-\w*c\b",
    _word("srun") + r"[^;&|\n]*--jobid?\b(?!(?:=|\s+)[\"']?\$(?:SLURM_JOB_?ID\b|\{SLURM_JOB_?ID\}))",
)]

# `which sbatch`, `sbatch --version`, `ls ~/.globus_compute`: it prints where a command is, its version or the names in
# a folder, and starts nothing. Not when its answer goes on, into a pipe, a file or $(...), where it could be run;
# `| head -1` only shortens it.
_LOOK_UP = re.compile(
    r"((?:^|[;&|{\n]|\b(?:then|do|else|if)\s)[ \t]*)"
    r"(?:(?:which|type|command[ \t]+-v|ls)(?:[ \t]+[\w./+~$-]+)+|(?:sbatch|salloc|srun|scancel|qsub|qdel)[ \t]+--version)"
    r"(?=(?:[ \t]*(?:\d?>&\d|(?:&|\d)?>[ \t]*/dev/null))*(?:[ \t]*\|[ \t]*head(?:[ \t]+-(?:n[ \t]*)?\d+)?)?"
    r"[ \t]*(?:$|[;\n]|&&|\|\|))", re.IGNORECASE)


def _strings(value: Any) -> Iterator[str]:
    """Every string in `value`, however deep."""
    left = [value]
    while left:
        item = left.pop()
        if isinstance(item, str):
            yield item
        elif isinstance(item, dict):
            left += [*item, *item.values()]
        elif isinstance(item, list):
            left += item


def no_hand_work(value: Any, rules: list[tuple[re.Pattern[str], str]]) -> None:
    """Refuse text that names a command of `rules`, as written and as a shell reads it: quotes and backslashes gone,
    a line continued over a break put together."""
    for text in _strings(value):
        for seen in (text, re.sub(r"\\\n|['\"\\]", "", text)):
            seen = _LOOK_UP.sub(r"\1", seen)
            for pattern, why in rules:
                if match := pattern.search(seen):
                    raise Refused(f"the command has {match.group(0).strip()[:40]!r}: {why}. A run spends only through "
                                  "hpc-bridge's own tools")


# --- what the server stated ----------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Stated:
    """The size and the bill in hpc-bridge's own terms for a block or a job."""

    facility: Any
    queue: Any
    account: Any
    nodes: Any
    walltime: Any
    gpus: Any


def _count(value: Any) -> float | None:
    """A number of the terms that is above zero, or None."""
    return float(value) if _is_amount(value) and value > 0 else None


def worst_case(block: Mapping[str, Any], unit: str) -> float | None:
    """The most one block can cost in `unit`, by its terms (`BlockTerms`); None when they cannot say it. The same
    reading as live/runs.price_of: the larger of each figure that is known, never a guess.

    A block or job hpc-bridge states the terms of. One that starts inside an open budget is not priced here, and takes the
    route's default GPU count where it names none: `budget`, the cap that was booked for it, bounds it."""
    count, length = _count(block.get("nodes")), seconds(block.get("walltime"))
    if count is None or length is None:
        return None
    hours = max(count * (length + CHARGE_ALLOWANCE_S) / 3600, _count(block.get("max_node_hours")) or 0.0)
    charge, charge_unit = _count(block.get("max_charge")), block.get("charge_unit")
    if unit == "node-hours":
        return hours
    if unit == "GPU-hours":
        held = _count(block.get("gpus_per_node"))
        if held is None or (charge is not None and charge_unit not in (unit, "SU", "billing units")):
            return None   # billed in another of the allocation's units, as below
        return max(held * hours, charge or 0.0) if charge_unit == unit else held * hours
    figures = []
    if charge is not None:
        if charge_unit not in ("SU", "billing units"):
            return None   # billed in another of the allocation's units: cores x hours would not bound it
        figures.append(charge)
    if least := _count(block.get("min_charge_h")):   # at a minimum charge: the hours, before the terms rounded them up
        exact = count * max((length + CHARGE_ALLOWANCE_S) / 3600, least)
        hours = exact if hours - exact <= 0.01 else hours
    memory_settled = block.get("memory_gb") is None or block.get("memory_default") or block.get("memory_share_known")
    if (cores := _count(block.get("cores_per_node"))) and memory_settled:
        figures.append(cores * hours)
    return max(figures, default=None)


def budget(answer: Mapping[str, Any], unit: str) -> float | None:
    """The cap of the budget in an answer to submit_job (`EnvelopeInfo`), if it is in `unit`."""
    envelope = answer.get("envelope")
    if not isinstance(envelope, dict):
        return None
    same = envelope.get("unit") == unit or (unit == "SU" and envelope.get("unit") == "billing units")
    return _count(envelope.get("cap")) if same else None


def held_to(stated: Stated, limits: Limits) -> None:
    """Refuse terms outside the limits, and terms that leave a limit open."""
    if stated.facility != limits.facility:
        raise Refused(f"hpc-bridge's terms are for the facility {str(stated.facility)[:80]!r}: the only one allowed is "
                      f"{limits.facility!r}")
    if limits.partition is not None and stated.queue != limits.partition:
        raise Refused(f"hpc-bridge's terms are for the queue {str(stated.queue)[:80]!r}: the only one allowed is "
                      f"{limits.partition!r}, so name it")
    if stated.account != limits.account:
        allowed = "none may be charged" if limits.account is None else f"the only one allowed is {limits.account!r}"
        raise Refused(f"hpc-bridge's terms do not charge this run's allocation: {allowed}")
    count, length = _count(stated.nodes), seconds(stated.walltime)
    if count is None or length is None:
        raise Refused("hpc-bridge's terms do not say how many nodes or how long: name nodes= and walltime= and ask again")
    if count > limits.max_nodes:
        raise Refused(f"hpc-bridge's terms are for {count:g} nodes: this run's limit is {limits.max_nodes}")
    if length > limits.max_walltime_s:
        raise Refused(f"hpc-bridge's terms are for a walltime of {stated.walltime}: this run's limit is "
                      f"{limits.max_walltime_s} s")
    if _count(stated.gpus) and not limits.gpu:
        raise Refused("hpc-bridge's terms hold a GPU: this run may not use GPUs")


# --- the log and the running total ---------------------------------------------------------------------------------

class Book:
    """The run's log, one JSON object a line, and the total of what it approved. The file is the only record of the
    total: several guards of one run (a server started again, two at once) share it under its lock."""

    def __init__(self, path: Path, limits: Limits) -> None:
        self._limits = limits
        self._lock = threading.Lock()
        self._fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_CLOEXEC, 0o600)

    def write(self, event: str, **facts: Any) -> None:
        with self._alone():
            self._add(event, facts)

    def approve(self, tool: str, amount: float) -> str:
        """Book `amount` and give the booking's id, or refuse the one that would pass the cap."""
        limits = self._limits
        with self._alone():
            before = sum(self._bookings().values())
            if before + amount > limits.cap + 1e-9:
                raise Refused(f"this could cost up to {amount:.4g} {limits.unit}, and {before:.4g} are approved already: "
                              f"together over this run's cap of {limits.cap:g} {limits.unit}")
            booking = uuid.uuid4().hex[:12]
            self._add("approved", {"booking": booking, "tool": tool, "amount": amount, "unit": limits.unit,
                                   "total": before + amount})
        return booking

    def release(self, booking: str) -> None:
        self.write("released", booking=booking)

    def raise_to(self, booking: str, amount: float) -> None:
        """The server's receipt states more than was booked. The total takes it, also past the cap."""
        with self._alone():
            if amount > self._bookings().get(booking, 0.0):
                self._add("raised", {"booking": booking, "amount": amount, "unit": self._limits.unit})

    @contextlib.contextmanager
    def _alone(self) -> Iterator[None]:
        with self._lock:
            try:
                fcntl.flock(self._fd, fcntl.LOCK_EX)
            except OSError as exc:
                raise Refused(f"the spend log cannot be locked ({exc.strerror}), so nothing more is approved") from None
            try:
                yield
            finally:
                fcntl.flock(self._fd, fcntl.LOCK_UN)

    def _add(self, event: str, facts: dict[str, Any]) -> None:
        at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        line = json.dumps({"at": at, "event": event, "pid": os.getpid(), **facts})
        if self._limits.account:
            line = line.replace(json.dumps(self._limits.account)[1:-1], "<account>")
        data = line.encode() + b"\n"
        try:
            whole = os.write(self._fd, data) == len(data)
            why = "the disk took only a part of a line"
        except OSError as exc:
            whole, why = False, str(exc.strerror)
        if not whole:
            raise Refused(f"the spend log cannot be written ({why}), so nothing more is approved")

    def _bookings(self) -> dict[str, float]:
        """What each booking stands at, from the file."""
        amounts: dict[str, float] = {}
        try:
            data = os.pread(self._fd, os.fstat(self._fd).st_size, 0)
            for line in data.splitlines():
                entry = json.loads(line)
                if entry["event"] in ("approved", "raised"):
                    if entry["unit"] != self._limits.unit:
                        raise ValueError("another unit")
                    amounts[entry["booking"]] = float(entry["amount"])
                elif entry["event"] == "released":
                    amounts.pop(entry["booking"], None)
        except (OSError, ValueError, TypeError, KeyError):
            raise Refused("the spend log cannot be read, so this run's total is not known and nothing more is "
                          "approved") from None
        return amounts


# --- the guard -----------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Sent:
    """A tool call the server has and has not answered."""

    tool: str
    args: dict[str, Any]
    turn: int                    # the guard's turn when it was sent
    states_terms: bool           # a call for a block or a job, whose answer may be the question
    booking: str | None = None   # an approval's


@dataclass(frozen=True)
class Question:
    """The terms the server stated last, and the call it stated them for."""

    tool: str
    args: dict[str, Any]
    answer: dict[str, Any]


ASKS = ("needs_confirmation", "needs_account")
NOTHING_STARTED = (*ASKS, "refused", "busy")
# the requests of a client that are passed on as they are; tools/call is the one that is read
METHODS = ("initialize", "ping", "tools/list", "tools/call", "resources/list", "resources/templates/list",
           "resources/read", "prompts/list", "prompts/get", "logging/setLevel", "completion/complete")
Reply = dict[str, Any]


class Guard:
    """The run's rules, applied to one client's lines (`from_client`) and to the server's (`from_server`)."""

    def __init__(self, limits: Limits, book: Book) -> None:
        self.limits = limits
        self.book = book
        self._lock = threading.Lock()   # the two directions are read by two threads
        self._waiting: dict[int | str, Sent] = {}
        self._question: Question | None = None
        self._turn = 0   # goes up with each call that voids the terms stated before it

    def from_client(self, line: bytes) -> tuple[bytes | None, Reply | None]:
        """One line of the client: what to give the server, and what to answer in its place. A line whose check fails
        is not passed on: a fault of the guard's own closes the way, it never opens it."""
        try:
            return self._read(line)
        except Exception as exc:   # noqa: BLE001 - whatever it is, the caller gets an answer and the server nothing
            _say(f"a call could not be checked and was not passed on ({type(exc).__name__}: {exc})")
            return self._drop(self._id_in(line), -32603, "this message could not be checked and was not passed on")

    def _read(self, line: bytes) -> tuple[bytes | None, Reply | None]:
        """What the server gets is written anew from what is read here, so the two cannot read one line differently."""
        if len(line) > MAX_LINE:
            return self._drop(self._id_in(line), -32600, f"a message is at most {MAX_LINE} bytes")
        try:
            data = json.loads(line, parse_constant=_no_constant)
            passed = json.dumps(data, allow_nan=False).encode() + b"\n"
        except (ValueError, RecursionError):
            return self._drop(self._id_in(line), -32700, "not a JSON message, or one nested too deep to be checked")
        if not isinstance(data, dict):
            return self._drop(None, -32600, "one message a line, not a batch")
        if "method" not in data:
            if "result" in data or "error" in data:   # the answer to a question of the server's own
                return passed, None
            return self._drop(None, -32600, "neither a request nor an answer")
        method = data["method"]
        if "id" not in data:   # nobody waits for an answer, so none is given
            if isinstance(method, str) and method.startswith("notifications/"):
                if method == "notifications/cancelled":
                    self._cancelled(data.get("params"))
                return passed, None
            self._log("refused", why=f"{str(method)[:80]!r} without an id")
            return None, None
        call_id = data["id"]
        if type(call_id) not in (int, str):
            return self._drop(None, -32600, "an id is a number or a string")
        with self._lock:
            if call_id in self._waiting:
                return self._drop(None, -32600, "a call with this id has no answer yet")
        if method not in METHODS:
            return self._drop(call_id, -32601, f"{str(method)[:80]!r} is not passed on")
        if method != "tools/call":
            return passed, None
        params = data.get("params")
        name = params.get("name") if isinstance(params, dict) else None
        try:
            if not isinstance(params, dict) or not isinstance(name, str) or set(params) - {"name", "arguments", "_meta"}:
                raise Refused("a tools/call has a name and arguments, and nothing else")
            arguments = params.get("arguments")
            if not isinstance(arguments, dict | None):
                raise Refused("arguments must be a set of keys")
            self._call(call_id, name, arguments or {})
        except Refused as why:
            self._log("refused", tool=str(name)[:80], arguments=_names(params), why=str(why))
            text = f"Refused by this test run's spend guard, and not sent to hpc-bridge: {why}."
            return None, {"jsonrpc": "2.0", "id": call_id,
                          "result": {"content": [{"type": "text", "text": text}], "isError": True}}
        return passed, None

    def _call(self, call_id: int | str, tool: str, arguments: dict[str, Any]) -> None:
        """Raise Refused, or note the call as sent: its approval booked."""
        rules = RULES.get(tool)
        if rules is None:
            raise Refused(f"{tool[:80]!r} is not a tool this guard knows")
        if isinstance(rules, str):
            raise Refused(f"{tool} is not allowed in this run: {rules}")
        given = {name: value for name, value in arguments.items() if value is not None and name not in STAMPS}
        if odd := sorted(set(given) - set(rules)):
            raise Refused(f"{tool} has an argument this guard does not know: {', '.join(odd)[:200]}")
        for name, value in given.items():
            if _from_text(value) is None:
                raise Refused(f"{name}= is the text null, which hpc-bridge reads as not given: leave it out")
        checked = {name: rules[name](name, value, self.limits) for name, value in given.items()}
        args = {name: value for name, value in checked.items() if value is not None}
        on_login = tool == "login_shell" or args.get("shape") == "login"
        for name in ("command", "rows", "env"):
            no_hand_work(args.get(name), HAND_WORK + (ON_LOGIN if on_login or name == "env" else ON_COMPUTE))
        if tool == "submit_job":   # a job inside an open budget starts with no question: these are not left to a default
            needed = {"account": self.limits.account, "partition": self.limits.partition, "walltime": True}
            if missing := [name for name, limit in needed.items() if limit is not None and name not in args]:
                raise Refused(f"{tool} must name {', '.join(missing)}")
        approves = bool(args.pop("confirm_spend", False))
        if approves and on_login:
            raise Refused("confirm_spend is for a compute block: the login node costs nothing, so leave it out")
        spending = tool in SPENDING and not (on_login and not set(args) & set(BLOCK))
        with self._lock:
            if spending and any(s.states_terms or s.tool in STOPPING for s in self._waiting.values()):
                raise Refused("another call that sets up, approves or stops a block has no answer yet, and could change "
                              "what this one starts: wait for it, then send this one again")
            booking = self.book.approve(tool, self._price(tool, args)) if approves else None
            if spending or tool in STOPPING:
                self._turn += 1
                self._question = None
            self._waiting[call_id] = Sent(tool, args, self._turn, spending, booking)

    def _price(self, tool: str, args: dict[str, Any]) -> float:
        """The worst case of the yes in this call, once it is known to be for terms inside the limits."""
        asked, unit = self._question, self.limits.unit
        if asked is None or asked.tool not in ((tool, "connect_facility") if tool == "ensure_endpoint_up" else (tool,)):
            raise Refused(f"a yes needs its question first. So ask first with {tool}: make the same call without "
                          "confirm_spend, read the terms, and approve those (to wait for a block that is approved "
                          "already, leave confirm_spend out)")
        if tool != "ensure_endpoint_up" and args != asked.args:
            raise Refused("a yes must repeat the call hpc-bridge stated the terms for, with no other change")
        terms = asked.answer.get("terms" if tool == "submit_job" else "block")
        if not isinstance(terms, dict):
            raise Refused("hpc-bridge stated no terms for this, so its cost is not known")
        sizes = _sizes(terms)
        if tool == "run_batch":   # it names the size of one row. What the block's terms leave open is no limit on that
            sizes = {name: value for name, value in sizes.items() if value is not None}
        _covered(args, asked.args, sizes)
        amount: float | None
        if tool == "submit_job":
            held_to(Stated(terms.get("facility"), terms.get("partition"), terms.get("account"), terms.get("nodes"),
                           terms.get("walltime"), terms.get("gpus_per_node")), self.limits)
            # an open budget is stated at the cap it has, and this yes raises it to the one the call names
            stated, named = budget(asked.answer, unit), args.get("envelope", {}).get("cap", 0.0)
            amount = None if stated is None else max(stated, named)
        else:
            charged = terms.get("account") or args.get("account")   # the yes may be the call that names the account
            held_to(Stated(terms.get("facility"), terms.get("queue"), charged, terms.get("nodes"),
                           terms.get("walltime"), terms.get("gpus_per_node")), self.limits)
            amount = worst_case(terms, unit)
        if amount is None:
            raise Refused(f"hpc-bridge's terms do not give the worst case in {unit}, the unit of this run's cap")
        return amount

    def from_server(self, line: bytes) -> None:
        """Read what the server answered, before the client can act on it. The line itself is passed on as it is."""
        try:
            data = json.loads(line)
        except (ValueError, RecursionError):
            return
        if not isinstance(data, dict) or "method" in data or type(data.get("id")) not in (int, str):
            return
        with self._lock:
            sent = self._waiting.pop(data["id"], None)
            if sent is None:
                return
            answer = _payload(data)
            state = answer.get("phase") or answer.get("status")
            if sent.booking is not None:
                self._settle(sent, sent.booking, answer, state)
            stated = isinstance(answer.get("block"), dict) if sent.tool == "connect_facility" else state in ASKS
            if stated and sent.states_terms and sent.turn == self._turn:
                self._question = Question(sent.tool, sent.args, answer)

    def _settle(self, sent: Sent, booking: str, answer: dict[str, Any], state: Any) -> None:
        """After an approval's answer: give the booking back if nothing was started, or raise it to the receipt's
        figure. A block may exist all the same when the answer names its job, or says that one starts or runs (a
        facility endpoint replaces a block that ended, and asks about it while it bills), or when the call also waited
        and may have seen its block start and end. A batch and a budget may have started something and still answer
        with a question. Those stay booked."""
        block = answer.get("block")
        nothing = (state in NOTHING_STARTED and answer.get("block_state") in (None, "cold")
                   and "wait_s" not in sent.args and not answer.get("block_job_id"))
        with contextlib.suppress(Refused):   # the log is lost: the booking stands, and no other yes will pass
            if sent.tool == "ensure_endpoint_up" and nothing:
                self.book.release(booking)
                return
            unit = self.limits.unit
            figure = worst_case(block, unit) if isinstance(block, dict) else budget(answer, unit)
            if figure is not None:
                self.book.raise_to(booking, figure)

    def _cancelled(self, params: Any) -> None:
        """The client waits no longer. The server may still have done it, so a booking stays."""
        cancelled = params.get("requestId") if isinstance(params, dict) else None
        with self._lock:
            if isinstance(cancelled, int | str):
                self._waiting.pop(cancelled, None)

    def _id_in(self, line: bytes) -> int | str | None:
        """The id to answer a line with that could not be read: None if it is that of a call that still waits."""
        call_id = _find_id(line)
        with self._lock:
            return None if call_id in self._waiting else call_id

    def _drop(self, call_id: int | str | None, code: int, why: str) -> tuple[None, Reply]:
        self._log("refused", why=why)
        return None, {"jsonrpc": "2.0", "id": call_id, "error": {"code": code, "message": f"spend guard: {why}"}}

    def _log(self, event: str, **facts: Any) -> None:
        try:
            self.book.write(event, **facts)
        except Refused as exc:
            _say(str(exc))


def _sizes(terms: Mapping[str, Any]) -> dict[str, Any]:
    """What the terms of a block or a job say of each argument that sizes it; None where they do not say. A whole node
    has all its cores and memory, also where their number is not known. (The queue and the account: `held_to`.)"""
    whole = terms.get("whole_node") is True
    rest = math.inf if whole else None
    return {"nodes": terms.get("nodes"), "walltime": seconds(terms.get("walltime")), "whole_node": whole,
            "cores": terms.get("cores_per_node") or rest, "memory_gb": terms.get("memory_gb") or rest,
            "gpus": terms.get("gpus_per_node") or 0}


def _covered(args: Mapping[str, Any], asked: Mapping[str, Any], sizes: Mapping[str, Any]) -> None:
    """Refuse a yes that names a size the stated terms do not cover: the server would start what the yes names, at a
    cost nobody stated. A size passes when it is the stated one. When the question named it too, it also passes below
    the stated one, which hpc-bridge raised. That the question named it is not enough: a size hpc-bridge does not take
    is answered with the terms that stood before, and nothing in the answer but its size tells the two apart."""
    more = [name for name, stated in sizes.items() if name in args and args[name] != stated and not (
        args[name] == asked.get(name) and isinstance(stated, int | float) and args[name] < stated)]
    if more:
        raise Refused(f"{', '.join(more)} is not what hpc-bridge stated the terms for: leave it out, or ask again "
                      "without confirm_spend and approve no more than the terms it answers")


def _payload(message: Mapping[str, Any]) -> dict[str, Any]:
    """The answer of a tool: its structured content, or the same as JSON text (under a headline, sometimes). Empty for
    an error and for anything that cannot be read."""
    result = message.get("result")
    if not isinstance(result, dict) or result.get("isError"):
        return {}
    if isinstance(structured := result.get("structuredContent"), dict):
        return structured
    content = result.get("content")
    first = content[0] if isinstance(content, list) and content else None
    text = first.get("text") if isinstance(first, dict) else None
    for candidate in (text, text.partition("\n")[2]) if isinstance(text, str) else ():
        with contextlib.suppress(ValueError, RecursionError):
            if isinstance(found := json.loads(candidate), dict):
                return found
    return {}


_TOKEN = re.compile(rb'"(?:[^"\\]|\\.)*("?)|[][{}]')
_ID = re.compile(rb'\s*:\s*("(?:[^"\\]|\\.)*"|-?[0-9]{1,18})\s*(?:[,}]|$)')


def _find_id(line: bytes) -> int | str | None:
    """The id of a message that cannot be read (cut, not JSON, nested too deep). Its caller would wait for ever for an
    answer without one."""
    depth, found = 0, None
    for token in _TOKEN.finditer(line):
        if token[0] in (b"{", b"["):
            depth += 1
        elif token[0] in (b"}", b"]"):
            depth -= 1
        elif not token[1]:   # a string with no end: the rest of the line is in it
            break
        elif depth == 1 and token[0] == b'"id"' and (match := _ID.match(line, token.end())):
            found = match[1]
    try:
        return json.loads(found) if found else None
    except ValueError:
        return None


def _names(params: Any) -> list[str]:
    """The names of a call's arguments: the log never holds their values, which may be a code or a command."""
    arguments = params.get("arguments") if isinstance(params, dict) else None
    return [str(name)[:40] for name in arguments][:40] if isinstance(arguments, dict) else []


def _no_constant(name: str) -> Any:
    raise ValueError(f"{name} is not JSON")


# --- the proxy -----------------------------------------------------------------------------------------------------

CLOSING, ENDED = "closing", "ended"
SIGNALS = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)


class Proxy:
    """The two streams and the server's life. One thread reads the client, one checks and writes to the server, one
    reads the server, one waits for its end; the main thread waits for the first thing that ends the run."""

    def __init__(self, guard: Guard, server: subprocess.Popen[bytes], events: queue.SimpleQueue[str | int]) -> None:
        self._guard = guard
        self._server = server
        self._events = events                 # CLOSING, ENDED or a signal's number
        self._write_lock = threading.Lock()   # refusals and the server's answers share the client's stream
        self._inbox: queue.SimpleQueue[bytes | None] = queue.SimpleQueue()

    def run(self) -> int:
        """Until the client has gone, the server has ended or a signal came. Returns the server's exit code; nothing
        of the server's process group is left."""
        for work in (self._read_client, self._check, self._wait_for_server):
            threading.Thread(target=work, daemon=True).start()
        answers = threading.Thread(target=self._read_server, daemon=True)
        answers.start()
        event = self._next(None)
        if event == CLOSING:   # the server's input is closed: it ends by itself
            event = self._next(CLOSE_S, ignore=(CLOSING,))
        if event != ENDED:
            self._signal_server(signal.SIGTERM)
            self._next(TERM_S, ignore=(CLOSING, *SIGNALS))
        self._signal_server(signal.SIGKILL)   # what is left of its group, also after a server that ended
        code = self._server.wait()
        answers.join(TERM_S)   # its last answers reach the client
        self._guard._log("exit", server_exit=code)
        return code if code >= 0 else 128 - code

    def _next(self, seconds: float | None, ignore: tuple[str | int, ...] = ()) -> str | int | None:
        """The next event that is not in `ignore`, or None after `seconds`."""
        deadline = None if seconds is None else time.monotonic() + seconds
        while True:
            left = None if deadline is None else max(0.0, deadline - time.monotonic())
            try:
                event = self._events.get(timeout=left)
            except queue.Empty:
                return None
            if event not in ignore:
                return event

    def _read_client(self) -> None:
        try:
            for line in _lines(0):
                self._inbox.put(line)
        finally:
            self._inbox.put(None)
            self._events.put(CLOSING)

    def _check(self) -> None:
        """The only writer to the server."""
        assert self._server.stdin is not None
        to_server = self._server.stdin.fileno()
        while (line := self._inbox.get()) is not None:
            passed, reply = self._guard.from_client(line)
            if reply is not None:
                self._to_client(json.dumps(reply).encode() + b"\n")
            if passed is not None:
                with contextlib.suppress(OSError):   # the server has gone: its end is an event of its own
                    _write(to_server, passed)
        with contextlib.suppress(OSError):
            self._server.stdin.close()

    def _read_server(self) -> None:
        assert self._server.stdout is not None
        for line in self._server.stdout:
            try:
                self._guard.from_server(line)
            except Exception as exc:   # noqa: BLE001 - the call stays unanswered here, which stops a further yes
                _say(f"an answer could not be read ({type(exc).__name__}: {exc})")
            self._to_client(line)
        self._events.put(CLOSING)

    def _wait_for_server(self) -> None:
        self._server.wait()
        self._events.put(ENDED)

    def _to_client(self, line: bytes) -> None:
        try:
            with self._write_lock:
                _write(1, line)
        except OSError:
            self._events.put(CLOSING)

    def _signal_server(self, number: int) -> None:
        with contextlib.suppress(ProcessLookupError, PermissionError):   # gone already (macOS: a group of the dead)
            os.killpg(self._server.pid, number)


def _lines(fd: int) -> Iterator[bytes]:
    """The lines of `fd`, each cut just past MAX_LINE: enough to see that it is too long, and no more is kept."""
    kept = bytearray()
    while chunk := os.read(fd, 65536):
        *ends, rest = chunk.split(b"\n")
        for end in ends:
            kept += end[:MAX_LINE + 1 - len(kept)]
            if kept.strip():
                yield bytes(kept)
            kept.clear()
        kept += rest[:MAX_LINE + 1 - len(kept)]
    if kept.strip():
        yield bytes(kept)


def _write(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        view = view[os.write(fd, view):]


def _say(text: str) -> None:
    with contextlib.suppress(OSError):
        os.write(2, f"spend_guard: {text}\n".encode())


def environment_problem(limits: Limits, environ: Mapping[str, str]) -> str | None:
    """Why a server with this environment could reach past the run, or None. The target of a call is set here, not in
    the call: the server starts on the machine, the route and the login host these name, teardown_endpoint takes down
    the endpoint the catalog names, and cancel finds its ids in the state dir."""
    if not environ.get("HPC_BRIDGE_STATE_DIR"):
        return "HPC_BRIDGE_STATE_DIR is not set: the run needs a state dir of its own"
    if environ.get("HPC_BRIDGE_ENDPOINT_ID"):
        return "HPC_BRIDGE_ENDPOINT_ID is set: it names an endpoint that is not the run's"
    for name, allowed in (("HPC_BRIDGE_ENDPOINT_NAME", limits.endpoint_name), ("HPC_BRIDGE_MACHINE", limits.facility),
                          ("HPC_BRIDGE_ROUTE", limits.route), ("HPC_BRIDGE_SSH_HOST", limits.ssh_host)):
        if (given := environ.get(name, "").strip()) and given != allowed:   # the server reads a blank one as not set
            return f"{name} is not the run's: unset it" + (f", or set it to {allowed}" if allowed else "")
    if limits.route == "facility":
        return None
    try:
        catalog = Path(environ["HPC_BRIDGE_CATALOG_FILE"]).read_text(encoding="utf-8")
    except (KeyError, OSError, UnicodeDecodeError):
        return "HPC_BRIDGE_CATALOG_FILE must be a catalog file of the run's own on the personal route"
    named = set(re.findall(r"\bendpoint_name[\"']?\s*:\s*[\"']?([\w.-]+)", catalog))
    others = sorted(name for name in named - {limits.endpoint_name} if name.startswith("hpc-bridge"))
    if limits.endpoint_name not in named or others:
        return f"the run's catalog must name the endpoint {limits.endpoint_name}, and no other of hpc-bridge's"
    return None


def main(argv: list[str]) -> int:
    split = argv.index("--") if "--" in argv else len(argv)
    parser = argparse.ArgumentParser(prog="spend_guard", usage="%(prog)s --limits FILE --log FILE -- SERVER...")
    parser.add_argument("--limits", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True)
    options, command = parser.parse_args(argv[:split]), argv[split + 1:]
    if not command:
        parser.error("no server command after --")
    try:
        limits = Limits.from_json(options.limits.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        _say(f"the limits in {options.limits} cannot be used, so no server is started: {exc}")
        return 2
    if problem := environment_problem(limits, os.environ):
        _say(f"no server is started: {problem}")
        return 2
    try:
        book = Book(options.log, limits)
        book.write("start", facility=limits.facility, route=limits.route, cap=limits.cap, unit=limits.unit)
    except (OSError, Refused) as exc:
        _say(f"the log {options.log} cannot be used, so no server is started: {exc}")
        return 2
    # Signals are taken over before the server exists, and acted on once it does: none can leave it behind.
    events: queue.SimpleQueue[str | int] = queue.SimpleQueue()
    for number in SIGNALS:
        signal.signal(number, lambda got, _frame: events.put(got))
    try:
        server = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, start_new_session=True)
    except OSError as exc:
        _say(f"cannot run {command[0]!r}: {exc}")
        return 127
    guard = Guard(limits, book)
    guard._log("server", server=server.pid)   # its process group too: the teardown ends it when this guard was killed
    return Proxy(guard, server, events).run()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
