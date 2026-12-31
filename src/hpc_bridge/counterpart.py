"""The counterpart: the node program, one small program per node of a job hpc-bridge starts, run in a ROLE (vault
`Modules/counterpart.md`; `Planned/Agent swarms.md` §10).

Roles: a launch may name one on its command line (`--role`); none named reads as `swarm` (a swarm's job script names
none), and a role this build does not have refuses to start (`role_of`). The role is never in counterpart.json: that
file is one per facility home, shared by every job there. There are three roles, `swarm`, `steward` and `sampler`.
The shared core is every role's: the client of the exchange, the standard library alone (`Exchange`: its credential,
its proxy, its certificates, its bounded listen streams), an agent registered there (`register`) and run (`AgentRun`:
JSON only), each call off the event loop (`serve`), a message pushed to a mailbox (`push_event`), the credential read
again when it is rewritten (`CredentialWatch`, `keep_connected`), and an agent whose credential the exchange refuses
waiting for a newer one, then run again as the same agent (`run_through_refusals`).
In every role, with telemetry on or off, the services its job's commands say they run on this node (the file
HPCB_SERVICES_FILE names) are looked at every few seconds and pushed to the mailbox when they change, with the address
other nodes reach this node by and whether something listens on each port (`Advertiser`).

The swarm role (swarm phase 3): the swarm's job script starts one counterpart on each of its nodes (the first one, the
lead, in the script's foreground). It is the node's shell for the agent that holds the node: it runs the agent's
commands in sessions that keep their working directory and environment, reports how they end, and keeps nothing else
(but a command's full output, in a file on the shared filesystem, where its `run` asks: `result`, `keep_output`).
(In a job whose one agent works from the lead, `--lead-only`, the other nodes' programs have no shell: they keep their
leases and sample their nodes, which the agent reaches from the lead by srun or mpiexec.)
Started with `--slices N`, it cuts its node into N fixed shares, each the shell of an agent of its own, with CPUs, GPUs,
files and commands of its own (`slice_layout`, `Slice`); nothing in hpc-bridge asks for that yet.
It hears a lease renewal from hpc-bridge every minute or so; when none has come for the swarm's dead-man time (or the
swarm's deadline passes), it sends its commands TERM, waits a grace, kills them and stops: on a clock of its own
(`keep_time`), whatever its agent is doing. The lead stopping ends the job: the job script exits. Told to (`--idle-s`;
no swarm is), the lead also stops once no command has run for that long, so an idle job gives its allocation back; and
since that is meant to save the job's hours, it backs its exit with its own job's cancel, should the job still be there
a minute later (`cancel_if_left`): the one command of the scheduler's the swarm role runs.

The steward role (vault `Planned/Stewards.md` §2, §3): one line of a job script hpc-bridge writes (or a block's
worker_init) starts it beside the payload, as a direct child of the batch shell, never as a Globus Compute task. It
witnesses its job and nothing else: events into the record's mailbox (`started`, a `heartbeat` every 30 s, the
payload's `exit`, and `ending` with a reason), and three actions, `status`, `checkpoint` (a signal to the payload) and
`end` (its own job's `scancel`/`qdel`, and only its own: `Steward.end_command`, `cancel_command`). No command shell, no
dead-man switch: the job's walltime bounds it, and it dies with the job script (PR_SET_PDEATHSIG). A steward that cannot
reach the exchange costs the job nothing: the payload runs regardless. Step 6 (Stewards.md §15): a JOB's steward is an
agent of its node's ONE shared steward process (`run_attach`, `_host_main`); a block's keeps a process of its own.

The telemetry role (vault `Planned/Node telemetry.md`) rides the steward's own process: where counterpart.json names a
period (`telemetry_s`), each steward also pushes a bounded `sample` of its node and its job's cgroup (and the GPUs
nvidia-smi lists) once a period (`NodeSampler`, `JobSteward.take_samples`). The swarm role samples its node the same
way, into the swarm's mailbox (`swarm_samples`, `Node.sample_event`). Absent, nothing is sampled. A sample also
carries the numbers its job wrote to its own HPCB_METRICS_FILE (`read_metrics`, on threads of their own: `DropIns`).

The sampler role (#395): a multi-node job's script starts one on every node, by its scheduler's own launcher, so the
scheduler ends it with the job; each samples its node as the steward samples its own, into the job's mailbox, naming
the steward it stands beside (`JobNode`, `JobEnd`, `run_sampler`). The one on the steward's own node idles. With
telemetry off, one waits, unconnected, until its job names a service on its node.

This file is shipped as it is to the facility (hpc_bridge.node_install), uploaded by a function task, so its size is
bounded by no shell's argument limit. It imports the standard library alone, so any Python 3.10 or later runs it: the
node's own, or the one recorded in the facility home for its architecture (`node-python` picks). `Node` is the whole of
the swarm role's behaviour, `Steward` the steward role's, and they are what the tests drive; `main()` only wires them to
the exchange (JSON only: a pickled call is refused before it is read). Each call runs off the event loop (`serve`), so a
long poll never holds up a renewal. It answers calls, and pushes ONE message: at its start, its id, to the swarm's
mailbox on the exchange (`started`), so its lease is renewed without the login shape — and, where counterpart.json names
a period, a `sample` of its node once a period (the telemetry role's, never resent), and its node's `services` when they
change.

Commands run under bash, as run_shell's do. On a node the job reached over ssh (a login's environment), a command
still sees the job's own scheduler variables ($PBS_JOBID, $PBS_NODEFILE; Slurm's), from the job's `job.env`, so the
agent's own mpiexec works from any node. At start each counterpart writes its id into the job's directory
(`counterparts/node<i>.json`): hpc-bridge's second path, over the login shape (`swarm_nodes._discover`). Either way it
takes the id once that counterpart answers, itself, that it is that node.
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import contextlib
import copy
import errno
import functools
import glob
import hashlib
import io
import itertools
import json
import logging
import math
import os
import random
import re
import select
import shutil
import signal
import socket
import ssl
import stat
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections import deque
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, NamedTuple, Protocol
from urllib.parse import SplitResult, unquote, urlsplit

if TYPE_CHECKING:
    from http.client import HTTPConnection

T_PROC = time.time()     # the interpreter is up (the `timings` of a `started`)

SOCK_READ_S = 60.0       # an exchange stream silent this long is dead (the hosted exchange pings every 15 s)
CONNECT_S = 30.0         # a connection to the exchange is made within this
LISTEN_S = 60.0          # the exchange ends a listen stream with nothing to say after this (it takes no more)
KEEP_S = 15.0            # a connection to the exchange is kept this long for another request
END_S = 10.0             # what an agent that is done still asks of the exchange is given up on after this, each step

# ---- the swarm role's ----
GRACE_S = 120.0           # between the TERM of a wind-down and the kill
CANCEL_GRACE_S = 6.0      # …where its job was cancelled: PBS kills this program 10 s after its SIGTERM (kill_delay)
TAIL_CHARS = 8000         # a command's output is returned cut to its last this many characters
POLL_MAX_S = 60.0         # one poll's wait, at most
SCAN_S = 3.0              # one /proc scan, at most: an environ read can block behind a process in D state (Aurora S1)
SETTLE_S = 2.0            # a reset's count of what is left, taken again for up to this (`settled_work`)
REOPEN_S = 10.0           # a listen stream that could not be opened, opened again after this (`AgentRun._listen`)
DEADLINE_MARGIN_S = 0.25  # a wait that would end within this of the deadline gives up instead: a sleep wakes late
GROUP_LOOK_S = 1.0        # the processes a finished command left in its group are read this often (`_Command.live`)
IDLE_SCAN_S = 5.0         # a node that may stop for idleness counts what its commands detached this often (`_idle`)
SESSIONS_SAID = 64        # `status` names this many of the sessions with nothing running, the last used (`status`)
RESULT_MAX_BYTES = 4_000_000   # a command's output kept in a file (`result`) is its last this many bytes, a stream
RESULT_NAME_BYTES = 250   # the file's name, at most (a filesystem's 255, less `.err`)
RESULT_DEPTH = 64         # …and the directories its path may name
RESULT_SETTLE_S = 1.0     # what an ended command left running may still write its output for this long (`settled`)
IDLE_CANCEL_S = 60.0      # and its job, if it is still there this long after it stopped, is cancelled (> SHUTDOWN_S)
WORK_MARKER = "HPCB_SWARM_WORK"   # every command runs with it: "<counterpart id>/<session>"; on a node cut into
#                                   slices, "<counterpart id>/<slice>/<session>"
SESSION = re.compile(r"^[A-Za-z0-9_-]{1,64}$")   # a session id: a plain name (run_shell's own rule)
_OWN_VARS = ("HPCB_COUNTERPART_",)   # the counterpart's own settings: never a command's
_SIGNALS = {"TERM": signal.SIGTERM, "INT": signal.SIGINT, "USR1": signal.SIGUSR1, "USR2": signal.SIGUSR2,
            "HUP": signal.SIGHUP, "CONT": signal.SIGCONT, "KILL": signal.SIGKILL}
# never kept in a session's env file: the shell's own, the wrapper's own, the marker (set afresh for each command), and
# what this job or node is told by hpc-bridge (its metrics file, its services, its fabric's address): kept, a session
# would carry one job's into the next (session_shell._VOLATILE_NAME_GLOBS names the same)
_SKIP_ENV = ("PWD|OLDPWD|SHLVL|_|SHELLOPTS|BASHOPTS|BASH_*|__hpcb_*|HPCB_METRICS_*|HPCB_SERVICES_*|HPCB_FABRIC_HOST|"
             + WORK_MARKER)
# the job's own scheduler variables (job.env, written by the job script): the only names read from that file
JOB_VARS = ("PBS_JOBID", "PBS_NODEFILE", "SLURM_JOB_ID", "SLURM_JOBID", "SLURM_JOB_NODELIST", "SLURM_NODELIST",
            "SLURM_JOB_NUM_NODES", "SLURM_NNODES")

# ---- a node cut into slices (`slice_layout`): fixed shares of it, each for an agent of its own ----
THREAD_VARS = ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS",
               "RAYON_NUM_THREADS", "PYTHON_CPU_COUNT")   # a slice's commands start as many threads as it has CPUs
SLICE_PORT = 20000         # HPCB_PORT_BASE, the first port of a slice's own: this, and…
SLICE_PORTS = 100          # …this many more for each slice before it
# the variable each maker's own driver goes by, so a program sees those GPUs and no other…
GPU_VARS = {"nvidia": "CUDA_VISIBLE_DEVICES", "amd": "ROCR_VISIBLE_DEVICES", "intel": "ZE_AFFINITY_MASK"}
# …and those AMD's HIP then applies to what ROCR_VISIBLE_DEVICES left, counting from 0 again: never beside it
HIP_VARS = ("HIP_VISIBLE_DEVICES", "CUDA_VISIBLE_DEVICES", "GPU_DEVICE_ORDINAL")
# before a slice's command: when the node runs out of memory, the kernel kills it rather than the node's own program
# (a kernel or a container that does not take it costs nothing). Every process it starts has it too
OOM_FIRST = "{ echo 500 > /proc/$$/oom_score_adj; } 2>/dev/null || true; "
TMP_WIPE_S = 1.0           # a slice's old TMPDIR, out of the way at once, is waited for this long as it is deleted
CUSTOM_SLICES_BYTES = 16384   # what a sample carries of its slices' own numbers, at most, as JSON
SLICE_ACTIONS = ("status", "renew", "run", "signal", "reset")   # the calls that may name a slice…
FENCED_ACTIONS = ("run", "signal", "reset")                     # …and those that may say whose it is (`fence`)

# ---- the steward role's ----
HB_S = 30.0                # its heartbeat (--hb-s)
EXIT_POLL_S = 0.5          # how often it looks for the payload's exit_code beside job.sh
EXIT_EMPTY_S = 2.0         # an exit_code file still empty this long is unreadable (null); before that, being written
CRED_POLL_S = 2.0          # how often it looks at the credential file (A7)
CRED_MIN_LEFT_S = 60.0     # a credential whose stated expiry (credential.exp) is nearer than this is not usable
CRED_EXP = ".exp"          # beside the credential: its expiry (epoch seconds), when the writer knew it; never secret
CRED_FOR = ".for"          # …and whose it is, or `refused` (`write_secret`, `mark_refused`): a writer's to read
END_DELAY_S = 0.2         # end(): its answer first, then its own job's cancel this much later
WALLTIME_SLACK_S = 5.0     # a SIGTERM at or after its end time less this is the walltime's
RESEND_S = 10.0            # a `started` or `exit` that did not go is sent again for this long
ENDING_RESEND_S = 15.0     # an `ending`: inside the scheduler's KillWait (A2: it arrived in 5-7 ms)
TWICE_GAP_S = 1.0          # a `started`, `exit` or `ending` goes twice, this far apart: a cut read loses at most one
SCRIPT_EXITED_S = 20.0     # once the job script has exited (PDEATHSIG), it is gone within this
SHUTDOWN_S = 20.0          # once it ends (an exit or an ending sent), its own shutdown is bounded by this
CANCELLED_EXIT_S = 2.0     # …and a cancelled job's node's by this: whoever cancelled it waits for the job to be gone
CALL_S = 10.0              # each call it makes on the exchange is bounded by this (#344)
REGISTER_S = 60.0          # a registration is bounded by this (#345)
REGISTER_TRIES = 3         # ... and tried this many times when the exchange cannot be reached (#345)
EXCHANGE_HB_S = 30.0       # the exchange is told that an agent is there this often (Academy's own default)
RETRIES = 6                # each request is asked again this many times, the wait doubling from 1 s: about a minute of
#                            exchange outage outlived, the listen stream's reopening included (`persist`)
CHECKPOINT_SIGNALS = ("USR1", "USR2", "TERM", "INT", "CONT", "STOP")   # checkpoint(sig): these, and no other
PR_SET_PDEATHSIG = 1       # prctl(2)
# ---- the steward role's shared process: one per node, serving every job's steward there (Stewards.md §15) ----
NODES_DIR = "nodes"        # under the facility home: one directory per node, named by its host name (the node's spool)
HOST_SCAN_S = 1.0          # the node's process looks at its spool this often
_NODE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")   # a host name the spool's directory may be named by
# the job's identity in the environment: what an attach hands the node's process (which runs in another job's)
IDENTITY_VARS = ("SLURM_JOB_ID", "SLURM_ARRAY_JOB_ID", "SLURM_ARRAY_TASK_ID", "SLURM_JOB_END_TIME", "PBS_JOBID",
                 "PBS_ARRAY_ID", "PBS_ARRAY_INDEX")
# ---- the telemetry role's: a steward's samples of its node and its job (vault `Planned/Node telemetry.md`) ----
TELEMETRY_KEY = "telemetry_s"   # counterpart.json: the period of the samples; absent (the default), none are taken
TELEMETRY_MIN_S = 30.0     # the rate limit: a sample at most this often, whatever counterpart.json asks
TELEMETRY_MAX_S = 3600.0
TELEMETRY_LOOK_S = 60.0    # with no period, counterpart.json is looked at again this often (telemetry turned on)
SAMPLE_S = 10.0            # one whole sample, at most (it runs in a thread): past it, the sample says `unknown`
SAMPLE_CMD_S = 5.0         # nvidia-smi, at most
GPU_BACKOFF_S = 300.0      # an nvidia-smi that failed or ran past its bound is not run again for this long
GPUS_MAX = 16              # a sample names at most this many GPUs
GPUS_LISTED = 64           # nvidia-smi's rows read, at most (the job's own picked from them: `job_gpus`)
READ_MAX = 65536           # a /proc or cgroup file is read this far, at most
# a GPU with no nvidia-smi to read it (Aurora's Intel GPUs: gap 1 of the Aurora scale scenarios): its DRM device's PCI
# vendor under /sys/class/drm — Intel, AMD, NVIDIA. A node that has one reads its GPUs `unknown`, never "none"
NVIDIA = 0x10DE
GPU_VENDORS = {0x8086: "intel", 0x1002: "amd", NVIDIA: "nvidia"}
DRM_ENTRIES_MAX = 64       # /sys/class/drm entries looked at, at most
# an nvidia-smi that fails may be a shared image's, on a node with no GPU: the PCI bus tells (`no_gpu`)
PCI_DEVICES_MAX = 1024     # a bus of more devices than this is not read: it tells nothing
_DRM_DEVICE = re.compile(r"^(card|renderD)[0-9]+$")   # a DRM device node (not a connector: card0-HDMI-A-1)
# Intel's GPUs: xpu-smi, on the PATH or else the newest these match (Aurora's: a module, never loaded)
XPU_SMI_PATHS = ("/opt/aurora/*/spack/unified/*/install/linux-x86_64/xpu-smi-*/bin/xpu-smi",)
XPU_SMI_FOUND_MAX = 32     # paths a pattern yields, at most
XPU_SMI_ARGS = ("dump", "-d", "-1", "-m", "0,18", "-n", "1")   # every device once: utilisation %, memory used MiB
XPU_SMI_S = 30.0           # a dump, at most (~6 s on Aurora: never waited on, `NodeSampler._xpu`)
# the numbers a job writes itself (`read_metrics`): a small JSON file for its node, in its own directory
METRICS_DIR = "metrics"    # …under the job's directory: `HPCB_METRICS_DIR`, the file in it `HPCB_METRICS_FILE`
METRICS_FILE_MAX = 4096    # the file, at most (bytes)
METRICS_MAX = 24           # the metrics in it, at most…
METRICS_BYTES = 1536       # …and what a sample carries of them, as JSON (bytes)
_METRIC = re.compile(r"[A-Za-z][A-Za-z0-9_.-]{0,47}")   # a metric's name (matched whole: `fullmatch`)
DROP_IN_S = 2.0            # a read of such a file is waited for this long, at most: a shared filesystem may hang…
DROP_IN_BACKOFF_S = 120.0  # …and one that took longer is not tried again for this long
DROP_IN_THREADS = 4        # threads reading them at once, at most, in a process: apart from the samples' own
DROP_IN_AGAIN_S = 0.05     # one caught half written is read once more, this much later
# the services a node's commands say they run, each in one such file of its node
SERVICES_DIR = "services"  # …under the job's directory: `HPCB_SERVICES_DIR`, the file in it `HPCB_SERVICES_FILE`
SERVICES_FILE_MAX = 4096   # the file, at most (bytes)
SERVICES_MAX = 8           # the services in it, at most…
SERVICE_META_MAX = 8       # …and the numbers each says of itself (`meta`)
SERVICE_INT_MAX = 2**53    # a whole number there, at most: past it, a reader in another language gets another number
_SERVICE_NAME = re.compile(r"[A-Za-z0-9_.-]{1,48}")   # a service's name, and a `meta` key (matched whole)
SERVICE_PROTOCOLS = ("tcp", "http", "grpc")
SERVICE_KEYS = frozenset({"name", "port", "protocol", "ready", "meta"})   # all a command may say of one
SERVICES_AGAIN_S = 30.0    # a file that was no use is read again this often, though it has not changed
SERVICE_META_S = 30.0      # when nothing but the numbers in `meta` changed, they are said at most this often
SERVICES_REPEAT_S = 300.0  # a list once said is said again this often, unchanged: a message can be lost after it went
SERVICES_BURST = 5         # this many changes are said at once…
SERVICES_PACE_S = 30.0     # …and then one for each of these: the mailbox carries the job's `exit` too
SERVICES_FIELDS = ("fabric_host", "services", "unread")   # what a `services` event says, beside whose it is
LISTENING = ("/proc/net/tcp", "/proc/net/tcp6")   # the kernel's sockets, the listening ones first
# ---- the address other nodes reach this node by (`fabric_host`), which its commands are told as HPCB_FABRIC_HOST ----
INTERFACE_VAR = "HPCB_COUNTERPART_IFACE"   # each launch's own word: the network interface its facility's entry names
_INTERFACE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,14}")   # a Linux interface's name (the kernel's 15 characters)
FAST_NICS = ("hsn", "ib", "bond")   # with none named, or not on this node: Slingshot, InfiniBand, then a bond
VIRTUAL_NICS = ("docker", "virbr", "veth", "br-", "cni", "flannel", "tap")   # never another node's way in (nor `lo`)
SIOCGIFADDR = 0x8915       # Linux's ioctl: an interface's IPv4 address
RESOLVE_S = 2.0            # the node's own name is looked up for this long, at most
log = logging.getLogger("hpc_bridge.steward")


# ================================================================================================================
# The swarm role: the node's shell for the agent that holds it, under a lease (`Node`)
# ================================================================================================================


class Place(NamedTuple):
    """Where a command's full output is to be kept (`Node._place`)."""

    path: str   # as its caller names it: what `poll` says, since another machine may know the directory by this name
    real: str   # its directory's links followed: what was checked, and what is written


class _Command:
    def __init__(self, ticket: str, session: str, request: str | None, proc: subprocess.Popen[bytes], out: str,
                 err: str | None = None, keep: Mapping[str, tuple[str, Place]] | None = None, slice_idx: int = 0):
        self.ticket, self.session, self.request, self.proc = ticket, session, request, proc
        self.slice = slice_idx   # the slice of the node it runs in
        self.out, self.err = out, err   # its output's file, and its stderr's own where it asked for one (`separate`)
        self.keep = dict(keep or {})    # poll's field (`result`, `stderr_result`): the file, and where it is kept
        self.kept: dict[str, dict[str, Any]] = {}   # …and what it says there, once the command has ended (`_keep`)
        self.over = threading.Event()   # nothing (more) of it is to be kept
        if not self.keep:
            self.over.set()
        self.killed = False
        self.ended: float | None = None   # when it was first seen over (`settled`)
        self.gone = False     # its process group was seen gone: never probed or signalled again (a pid is reused)
        self.looked: float | None = None   # when its group's processes were last read, after its own end (`live`)

    def live(self, proc: str = "/proc") -> bool:
        """Whether its process group still has a process that is not over. A member that has ended counts until it is
        collected, and one left behind by the command is collected by whoever took it over: the init system, or a
        job's supervisor or a container's first process, not all of which do. Its group would then outlive its work
        for as long as the job, so once the command is over the group's processes are read too (`_all_over`)."""
        if not self.gone:
            over = self.proc.poll() is not None
            try:
                os.killpg(self.proc.pid, 0)
            except (ProcessLookupError, PermissionError):
                self.gone = True
            else:
                now = time.monotonic()
                if over and (self.looked is None or now - self.looked >= GROUP_LOOK_S):
                    self.looked = now
                    self.gone = _all_over(proc, self.proc.pid)
        return not self.gone

    def settled(self) -> bool:
        """Whether nothing it left runs any more, once it is over: in its process group, or in its session (the one it
        was started in: `timeout` takes a group of its own). Waits for that, at most RESULT_SETTLE_S from its end. A
        session's output passes a `tee`, which bash does not wait for where the command calls `exit` itself: it writes
        the last of the output just after the exit code is there."""
        if self.ended is None:
            self.ended = time.monotonic()
        while (left := self.live() or _in_session(self.proc.pid)) and time.monotonic() < self.ended + RESULT_SETTLE_S:
            time.sleep(0.02)
        return not left


class Scan(NamedTuple):
    pids: list[int]    # carrying the marker, outside the live groups
    unread: int        # this user's processes not read in time: unknown
    refused: int = 0   # …and those the node was refused, which may be a command's all the same (`Node._carries`)


def read_environ(path: str) -> bytes:
    with open(path, "rb") as fh:
        return fh.read()


def _stat(proc: str, pid: int) -> list[str]:
    """/proc/<pid>/stat from its third field on: its state, its parent, its group… (its name, before them, may hold
    anything)."""
    with open(f"{proc}/{pid}/stat") as fh:
        return fh.read().rsplit(")", 1)[1].split()


def _began(proc: str, pid: int) -> str | None:
    """When process `pid` started, by its stat: what tells it from a later one with its number. None: it is gone, or
    could not be read."""
    try:
        return _stat(proc, pid)[19]
    except (OSError, IndexError):
        return None


def _over(proc: str, pid: int, began: str) -> bool:
    """Whether the process `pid` that started at `began` has let go of all it had: it is gone (or its number is now
    another's), or only waits to be collected. One just killed loses its memory first, and its marker with it, and
    closes its files after that: until then it may hold a port or a GPU. Not known is False."""
    try:
        stat = _stat(proc, pid)
        return stat[19] != began or (stat[0] in "ZX" and int(stat[17]) <= 1)   # (its first thread may end first)
    except (FileNotFoundError, ProcessLookupError, PermissionError):   # (the last: another user's, on a node that
        return True                                                    # hides them)
    except (OSError, ValueError, IndexError):
        return False


def _all_over(proc: str, group: int) -> bool:
    """Whether every process of `group` has ended and only waits to be collected: by two readings that agree, since
    one misses a process forked while it is taken. Not known (no /proc, or a process of it not to be read) is False."""
    def ended() -> set[int]:
        found = set()
        for pid in [int(p) for p in os.listdir(proc) if p.isdigit()]:
            try:
                stat = _stat(proc, pid)
            except (FileNotFoundError, ProcessLookupError):   # gone since the listing
                continue
            if int(stat[2]) != group:
                continue
            if stat[0] not in "ZX" or int(stat[17]) > 1:      # (its first thread may end before the others)
                return set()
            found.add(pid)
        return found

    try:
        first = ended()
        return bool(first) and ended() == first
    except (OSError, ValueError, IndexError):
        return False


def _in_session(sid: int, proc: str = "/proc") -> bool:
    """Whether a process of the session `sid` still runs. Not known (no /proc) is False."""
    try:
        pids = [int(p) for p in os.listdir(proc) if p.isdigit()]
    except OSError:
        return False
    for pid in pids:
        try:
            if os.getsid(pid) == sid and ((stat := _stat(proc, pid))[0] not in "ZX" or int(stat[17]) > 1):
                return True
        except (OSError, ValueError, IndexError):   # gone since the listing
            continue
    return False


def make_dirs(path: str) -> None:
    """The directory `path`, and those it lacks above it, each 0700."""
    if not os.path.isdir(path):
        make_dirs(os.path.dirname(path))
        with contextlib.suppress(FileExistsError):   # (another command's, made meanwhile)
            os.mkdir(path, 0o700)


def keep_output(src: str, dest: str) -> dict[str, Any]:
    """The output file `src` kept at `dest`: whole, or its last RESULT_MAX_BYTES (`truncated`). It is written 0600
    under another name beside it, synced, then put in place (`_put`), so a file at `dest` is complete and durable.
    Answers its `size` and `sha256`, or an `error` and nothing left there: an errno's name (a full disk: ENOSPC),
    `outside` (a link now stands in `dest`'s directory path, which had none when it was checked) or `exists` (something
    is there: never written over)."""
    parent = os.path.dirname(dest)
    new = os.path.join(parent, f".hpcb-{uuid.uuid4().hex}")
    if os.path.realpath(parent) != parent:
        return {"error": "outside"}
    sha = hashlib.sha256()
    try:
        with open(src, "rb") as fh, open(os.open(new, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as out:
            whole = os.fstat(fh.fileno()).st_size
            size = left = min(whole, RESULT_MAX_BYTES)
            fh.seek(whole - size)
            while left and (block := fh.read(min(left, 1 << 20))):
                out.write(block)
                sha.update(block)
                left -= len(block)
            out.flush()
            os.fsync(out.fileno())
        _put(new, dest)
    except FileExistsError:
        return {"error": "exists"}
    except OSError as exc:
        return {"error": _errname(exc)}
    finally:
        with contextlib.suppress(OSError):
            os.unlink(new)
    return {"size": size - left, "sha256": sha.hexdigest(), "truncated": size < whole}


def _put(new: str, dest: str) -> None:
    """The file `new` put at `dest`, in the same directory, durably. Never over what is there, another node's file that
    came meanwhile included (FileExistsError): a hard link, which the filesystem makes only where there is nothing.
    Where it makes none, a look and a rename. Any error leaves nothing of it there."""
    fd = os.open(os.path.dirname(dest), os.O_RDONLY)   # first: nothing is put where it could not be synced
    try:
        try:
            os.link(new, dest)
        except OSError as exc:
            if not os.path.lexists(dest):
                os.replace(new, dest)
            elif not os.path.samestat(os.lstat(new), os.lstat(dest)):   # (the same: NFS asked twice for one link)
                raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST)) from exc
        try:
            os.fsync(fd)
        except OSError as exc:
            if exc.errno not in (errno.EINVAL, errno.EOPNOTSUPP, errno.ENOTSUP):   # (no directory is synced there)
                os.unlink(dest)
                raise
    finally:
        os.close(fd)


def wipe(path: str) -> None:
    """The directory `path` taken away: out of the way at once, under another name beside it, then deleted, by a thread
    waited on for TMP_WIPE_S. What cannot be deleted stays under that name. A link a command put in its place goes
    alone, never what it names."""
    old = f"{path}.{uuid.uuid4().hex[:8]}.old"
    try:
        os.rename(path, old)
        if os.path.islink(old) or not os.path.isdir(old):
            os.unlink(old)
            return
    except OSError:   # there is none
        return

    def delete() -> None:
        with contextlib.suppress(OSError):
            os.chmod(old, 0o700)
            for at, dirs, _ in os.walk(old):   # a directory its owner may not write in keeps its files
                for d in [os.path.join(at, d) for d in dirs]:
                    if not os.path.islink(d):
                        with contextlib.suppress(OSError):   # (the others' files go all the same)
                            os.chmod(d, 0o700)
        shutil.rmtree(old, ignore_errors=True)

    t = threading.Thread(target=delete, name="hpcb-wipe")   # no daemon: this process ends once it is deleted (or
    #                                                         SHUTDOWN_S after the node stopped)
    with contextlib.suppress(RuntimeError):   # no thread to be had
        t.start()
        t.join(TMP_WIPE_S)


class Slice:
    """One fixed share of a node (`slice_layout`), and who holds it now."""

    def __init__(self, index: int, cpus: tuple[int, ...] = (), gpus: tuple[str, ...] = (),
                 env: Mapping[str, str | None] | None = None) -> None:
        self.index = index
        self.cpus = cpus   # its CPUs; none said: a node of one slice, whose commands run where its program does
        self.gpus = gpus   # its GPUs, as its variable names them (GPU_VARS)
        self.env = dict(env or {})   # what its commands are told of both; None: a variable they are not to have
        self.fence: str | None = None   # its holder's name, which the holder's calls carry (`Node._stale`)
        # no command starts in it from the start of a reset for its next holder until one has cleared it, and none is
        # still at it (`Node._clear`)
        self.cleared = True
        self.clearing = 0
        self.clear_gen = 0   # the resets begun to clear it: where they overlap, only the last one's word counts

    def ready(self) -> bool:
        return self.cleared and not self.clearing


def usable_cpus() -> list[int]:
    """The CPUs the calling thread may run on: the job's own, where the scheduler binds it to them."""
    ask = getattr(os, "sched_getaffinity", None)   # (Linux's)
    return sorted(ask(0)) if ask else list(range(os.cpu_count() or 1))


def slice_cpus(n: int, usable: Sequence[int], sys: str = "/sys") -> list[tuple[int, ...]]:
    """`usable` dealt to `n` slices, no CPU to two of them, in order. Whole cores, so that two slices never share one
    (its hardware threads: `thread_siblings_list`), unless there are fewer cores than slices. What does not divide goes
    to the first slices, one core each. ValueError: fewer CPUs than slices."""
    if len(usable) < n:
        raise ValueError(f"{n} slices need {n} CPUs or more: this node's program may use {len(usable)}")
    left, cores = set(usable), []
    for cpu in sorted(usable):
        if cpu in left:
            same = _text(f"{sys}/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list")
            cores.append(sorted(left & {cpu, *(cpu_ids(same) or ())}))
            left -= set(cores[-1])
    if len(cores) < n:
        cores = [[cpu] for core in cores for cpu in core]
    each, more = divmod(len(cores), n)
    dealt = iter(cores)
    return [tuple(sorted(cpu for core in itertools.islice(dealt, each + (i < more)) for cpu in core))
            for i in range(n)]


def gpus_given(env: Mapping[str, str], names: Sequence[str]) -> list[str] | None:
    """The GPUs the scheduler gave the job, by the first of the variables `names` that lists any: indices or UUIDs, as
    it has them. []: it holds none (empty, or `-1`). None: not told; `NoDevFiles` is no list, and on Slurm
    (`SLURM_JOB_ID` set) a list counts only where Slurm gave this job GPUs (`SLURM_JOB_GPUS` or `SLURM_GPUS_ON_NODE`
    set): another may be the submitter's, inherited."""
    if env.get("SLURM_JOB_ID") and env.get("SLURM_JOB_GPUS") is None and env.get("SLURM_GPUS_ON_NODE") is None:
        return None
    for name in names:
        ids = [x.strip() for x in env.get(name, "NoDevFiles").split(",") if x.strip()]
        if ids != ["NoDevFiles"]:
            return [] if ids == ["-1"] else ids
    return None


def node_gpus(whole_node: bool, env: Mapping[str, str], sys: str = "/sys",
              dev: str = "/dev") -> tuple[str, list[str], bool]:
    """(the maker of this node's GPUs, the job's own GPUs as that maker's variable names them, whether they were counted
    here). The maker by the devices the node has; the GPUs by what the scheduler told the job, else, on a node the job
    holds whole, by counting them. On a node it shares they are then none: they may be another job's."""
    if os.path.exists(f"{dev}/nvidiactl"):
        maker, there = "nvidia", sum(bool(re.fullmatch(r"nvidia[0-9]+", name)) for name in os.listdir(dev))
    elif os.path.exists(f"{dev}/kfd"):   # (its own list has the CPUs too, with a gpu_id of 0)
        nodes = glob.glob(f"{sys}/class/kfd/kfd/topology/nodes/*/gpu_id")
        maker, there = "amd", sum(bool(_num(path)) for path in nodes)
    else:
        sampler = NodeSampler(env=env, sys=sys)
        if sampler.gpu_makers() != {"intel"}:
            return "", [], False
        maker, there = "intel", sampler.intel_cards
    given = gpus_given(env, (GPU_VARS[maker], *(HIP_VARS[:1] if maker == "amd" else ())))
    if given is None and whole_node:
        return maker, [str(i) for i in range(there)], True
    return maker, list(dict.fromkeys(given or ())), False


def slice_layout(n: int, gpus_each: int | None, *, whole_node: bool, env: Mapping[str, str], sys: str = "/sys",
                 dev: str = "/dev") -> list[Slice]:
    """A node's `n` slices, settled once, as its program starts: its CPUs (`slice_cpus`) and the job's GPUs there
    (`node_gpus`) dealt out, none to two slices. `gpus_each`: the GPUs of each; not said, as many as divide evenly.
    ValueError: the node has too few. One slice with no word of GPUs is the node as it is: nothing is read or set."""
    if n < 1 or (gpus_each is not None and gpus_each < 0):
        raise ValueError(f"no node has {n} slices of {gpus_each} GPUs each")
    if n == 1 and gpus_each is None:
        return [Slice(0)]
    cpus = slice_cpus(n, usable_cpus(), sys) if n > 1 else [()]
    maker, gpus, counted = node_gpus(whole_node, env, sys, dev)
    each = len(gpus) // n if gpus_each is None else gpus_each
    if n * each > len(gpus):
        raise ValueError(f"{n} slices of {each} GPUs each: this job has {len(gpus)} on this node")
    slices = []
    for i in range(n):
        own = tuple(gpus[i * each:(i + 1) * each])
        told: dict[str, str | None] = {}
        if own:
            told[GPU_VARS[maker]] = ",".join(own)
            if maker == "amd":
                told.update(dict.fromkeys(HIP_VARS))
            elif maker == "intel" and counted:   # an index then is a whole GPU, never one of its tiles
                told["ZE_FLAT_DEVICE_HIERARCHY"] = "COMPOSITE"
        else:   # none: said to every maker's driver, or its commands would have the node's. (Intel's reads an empty
            #     mask as no mask: SYCL's own variable hides them from SYCL programs, not from Level Zero's)
            told.update({**dict.fromkeys(HIP_VARS), **dict.fromkeys(GPU_VARS.values(), ""),
                         "ONEAPI_DEVICE_SELECTOR": "!*:gpu"})
        if n > 1:
            told.update({**dict.fromkeys(THREAD_VARS, str(len(cpus[i]))),
                         "HPCB_PORT_BASE": str(SLICE_PORT + i * SLICE_PORTS)})
        slices.append(Slice(i, cpus[i], own, told))
    return slices


class Node:
    """One node's counterpart. `act(action, args)` is every call the exchange delivers (JSON in, JSON out);
    `tick()` is its own timer (the deadline, the dead-man switch). It may be cut into slices (`slices`), each the shell
    of another agent: a slice's commands, sessions, files and holder are its own, the lease and the node's end are the
    node's. By default it is one, whole."""

    def __init__(self, *, swarm_id: str, job_id: str, node: int, dir: str, dead_man_s: float,  # noqa: A002
                 deadline: float, native: str, scheduler: str = "pbs", lead: bool = False, host: str = "",
                 proxy: str | None = None, clock: Callable[[], float] = time.time, grace_s: float = GRACE_S,
                 mailbox: str | None = None, idle_s: float = 0.0, min_life_s: float = 0.0, whole_node: bool = True,
                 lead_only: bool = False, scratch: str | None = None, interface: str | None = None,
                 t0: float | None = None, t_proc: float = T_PROC, slices_per_node: int = 1,
                 gpus_per_slice: int | None = None) -> None:
        self.id = str(uuid.uuid4())
        self.mailbox = mailbox   # the swarm's own, on the exchange: its one "started" message goes there (`started`)
        self.swarm_id, self.job_id, self.node, self.dir = swarm_id, job_id, int(node), dir
        self.dead_man_s, self.deadline = float(dead_man_s), float(deadline)
        self.native, self.scheduler, self.lead, self.host = native, scheduler, bool(lead), host
        self.shell = self.lead or not lead_only   # it runs commands (`lead_only`: only the lead does)
        self.scratch = scratch   # the user's scratch root, where results may be kept too (`_place`)
        self.proxy = proxy   # for the counterpart's own traffic to the exchange only
        self.interface = interface   # what its facility's workers use, as its launch says (`fabric_host`)
        self.clock = clock
        self.grace_s = float(grace_s)
        self.last_heard = clock()
        self.began = self.last_heard   # when it came up, seconds into its job: the start hpc-bridge bills from until
        #                                it reads the scheduler's own (`started`)
        # where its start-up time went, as a steward's says it: the job script's start (the head node's clock), this
        # process up, its exchange client made (`t_imported`), registered there, its agent running. None: not reached,
        # or not told
        self.timings: dict[str, float | None] = {"t0": t0, "t_proc": t_proc, "t_imported": None,
                                                 "t_registered": None, "t_running": None}
        self.idle_s = float(idle_s)    # the lead stops once no command has run for this long (`_idle`); 0: never
        self.min_life_s = float(min_life_s)   # …and its job began this long ago: what its queue charges in any case
        self._job_began = self.began if t0 is None else min(t0, self.began)
        self._busy_at = self.began     # when a command was last seen running, or came
        self._looked = self.began      # when `_idle` last counted what the commands detached
        self.stopped = False
        self.winding: tuple[str, float] | None = None   # (why, when the TERM went out)
        self.cancelled = threading.Event()   # its job was: a SIGTERM reached this process (`end_when_cancelled`)
        self.started_late = self.last_heard >= self.deadline   # it came up past the swarm's deadline
        self.slices = slice_layout(slices_per_node, gpus_per_slice, whole_node=whole_node, env=os.environ)
        self.sliced = len(self.slices) > 1
        self._tmp_root: str | None = None   # the directory its slices' own TMPDIRs are in, once one is (`_tmp`)
        self.commands: dict[str, _Command] = {}
        self.requests: dict[tuple[int, str | None, str], str] = {}   # (slice, its holder, the request) → its ticket
        self.n = 0
        self._lock = threading.RLock()   # calls run in threads (serve), the timer too: one at a time on the state
        # the marker's scan (`_marked`): where it reads, the read that can block, the pids still blocked
        self.proc = "/proc"
        self.read_environ: Callable[[str], bytes] = read_environ
        self._stuck: set[int] = set()
        self._stuck_lock = threading.Lock()
        self._killed: dict[tuple[int, str], int] = {}   # what a command detached and it SIGKILLed, until that is over
        #                                                 (`_going`): (its pid, when it started) → its slice
        # the telemetry role (`swarm_samples`): its period (counterpart.json's: `telemetry_period`), or none; its
        # messages' seq (its `started` is 1); whose cgroup is its job's — its own process's (the lead runs in job.sh's
        # foreground, the others under the launcher); and whether its job holds its nodes whole (as every swarm's does:
        # `-l place=scatter:excl`, `--exclusive`), so every GPU of its node is the job's own (#395). A slice's node is
        # shared: only the GPUs the scheduler gave the job are (`NodeSampler.job_gpus`)
        self.telemetry_s: float | None = None
        self.seq = 1
        self._seq_lock = threading.Lock()   # the events' seq only: never held across anything that can block
        self.parent: int | None = os.getpid()
        self.whole_node = bool(whole_node)
        self.announced = False   # its id is its agent's own (`announce`): no `services` event before that

    # ---- its start ------------------------------------------------------------------------------------------------
    def announce(self) -> None:
        """Up: its id written where hpc-bridge reads it (`_record`), and the directories its commands may write their
        own numbers in (`metrics_at`) and name their services in (`services_at`) made; one started past the deadline
        stops at once."""
        self._record()
        for at in (self.metrics_at, self.services_at):
            with contextlib.suppress(OSError):
                make_dirs(at[0])
        self.announced = True
        if self.started_late:
            self.stop_now()

    def started(self) -> dict[str, Any]:
        """Its one message to the swarm's mailbox: who it is, so hpc-bridge renews its lease with no login shape. In
        the shape of an earlier build's `started` event, so an earlier server's collector reads it too; `timings` is
        beside it, and an agent run again after a refused credential says those of its first run."""
        if self.timings["t_running"] is None:
            self.timings["t_running"] = self.clock()
        return {"kind": "started", "swarm": self.swarm_id, "job": self.job_id, "node": self.node, "host": self.host,
                "counterpart": self.id, "lead": self.lead, "seq": 1, "began": self.began,
                "timings": dict(self.timings),
                **({"slices_per_node": len(self.slices), "slices": self._slices_said()} if self.sliced else {})}

    def _slices_said(self) -> list[dict[str, Any]]:
        """Each slice: how many CPUs it has, its GPUs, and whether a command runs in it. (It takes no lock: `started`
        runs on the event loop.)"""
        busy = {c.slice for c in list(self.commands.values()) if c.proc.poll() is None}
        return [{"slice": s.index, "cpus": len(s.cpus), "gpus": list(s.gpus), "busy": s.index in busy}
                for s in self.slices]

    def sample_event(self, body: Mapping[str, Any]) -> dict[str, Any] | None:
        """A `sample` of its node (the telemetry role: `NodeSampler.sample`'s numbers, only SAMPLE_FIELDS), in a
        steward's sample's shape (v1; `record` hpc-bridge's job id, `job` the scheduler's) plus the swarm and its node
        index, with the next `seq` — so hpc-bridge keeps it as a steward's (telemetry.clean_sample), keyed to the
        swarm's job record and this node. None once it is stopping or stopped: nothing is sampled past its wind-down.
        Its slices' own numbers go in `custom_slices` (`sliced_metrics`)."""
        return self._event("sample", {k: v for k, v in body.items() if k in SAMPLE_FIELDS or k == "custom_slices"})

    def services_event(self, body: Mapping[str, Any]) -> dict[str, Any] | None:
        """The services its commands say they run on this node (`Advertiser`'s body, only SERVICES_FIELDS), as a sample
        is said. None before its agent has announced itself, and once it is stopping or stopped."""
        if not self.announced:
            return None
        return self._event("services", {k: v for k, v in body.items() if k in SERVICES_FIELDS})

    def _event(self, kind: str, body: Mapping[str, Any]) -> dict[str, Any] | None:
        """It runs ON THE EVENT LOOP (`swarm_samples`, `Advertiser`), so it never takes the Node's RLock (review round
        1 of #403): an action holds that lock while it writes the shared filesystem and starts a command, or kills and
        waits on commands (`_reset`, `_stop`), and the whole loop — its listening and its heartbeat, the
        clock, every answer — would wait behind it. `stopped` and `winding` are read as they are (one attribute each;
        a wind-down that lands meanwhile stops the next event), and the seq has a lock of its own, held for the
        increment alone."""
        if self.stopped or self.winding is not None:
            return None
        with self._seq_lock:
            self.seq += 1
            seq = self.seq
        return {"v": 1, "kind": kind, "agent": self.id, "seq": seq, "t": self.clock(), "record": self.job_id,
                "scheduler": self.scheduler, "job": self.native, "task": None, "host": self.host,
                "swarm": self.swarm_id, "node": self.node, **body}

    def _record(self) -> None:
        """This counterpart's id in the job's directory (counterparts/node<i>.json): how hpc-bridge learns it. Once it
        has stopped for idleness, that too (`ended`): why the job ended, for a reader that asks when it is over."""
        ended = {"ended": "idle"} if self.winding is not None and self.winding[0] == "idle" else {}
        try:
            d = os.path.join(self.dir, "counterparts")
            os.makedirs(d, exist_ok=True)
            path = os.path.join(d, f"node{self.node}.json")
            with open(path + ".new", "w") as fh:
                fh.write(json.dumps({"node": self.node, "host": self.host, "counterpart": self.id,
                                     "lead": self.lead, "began": self.began, **ended}) + "\n")
            os.replace(path + ".new", path)
        except OSError:
            pass

    # ---- the session shell --------------------------------------------------------------------------------------
    def _home(self, slice_idx: int) -> str:
        """The directory of a slice's sessions, in the job's: the node's own where it is one slice."""
        return os.path.join(self.dir, f"node{self.node}", *([f"slice{slice_idx}"] if self.sliced else []))

    def _session_dir(self, session: str, slice_idx: int = 0) -> str:
        d = os.path.join(self._home(slice_idx), session)
        os.makedirs(d, exist_ok=True)
        return d

    def _tmp(self, slice_idx: int) -> str:
        """A slice's own TMPDIR, 0700: under this program's own (TMPDIR, else /tmp), or in the job's directory where
        that takes none. Made as a command starts, where there is none: the first, or the next after a reset, or after
        one that removed it. (With the lock held and the node not stopping, so none is made once `_sweep` took them.)"""
        if self._tmp_root is None:
            try:
                self._tmp_root = tempfile.mkdtemp(prefix=f"hpcb-node{self.node}-")
            except OSError:
                self._tmp_root = os.path.join(self.dir, f"node{self.node}", ".tmp")   # (no session has a dot)
        path = os.path.join(self._tmp_root, f"slice{slice_idx}")
        make_dirs(path)
        return path

    def _job_vars(self) -> dict[str, str]:
        """The job's own scheduler variables, from the job script's job.env (only the names in JOB_VARS)."""
        got: dict[str, str] = {}
        try:
            with open(os.path.join(self.dir, "job.env")) as fh:
                for line in fh:
                    k, eq, v = line.rstrip("\n").partition("=")
                    if eq and k in JOB_VARS and v:
                        got[k] = v
        except OSError:
            pass
        return got

    @property
    def metrics_at(self) -> tuple[str, str]:
        """Where its commands may write their own numbers (`read_metrics`), one file a node: (the directory, the file's
        name). Every session of the node, and every row of a campaign's chunk running on it, is told this same file. On
        a node cut into slices, the first one's: each has its own (`metrics_of`)."""
        return self.metrics_of(0)

    @property
    def services_at(self) -> tuple[str, str]:
        """Where its commands may name the services they run on this node (`read_services`), as `metrics_at`."""
        return self.services_of(0)

    def metrics_of(self, slice_idx: int) -> tuple[str, str]:
        return os.path.join(self.dir, METRICS_DIR), self._own_file(slice_idx)

    def services_of(self, slice_idx: int) -> tuple[str, str]:
        return os.path.join(self.dir, SERVICES_DIR), self._own_file(slice_idx)

    def _own_file(self, slice_idx: int) -> str:
        return f"node{self.node}.slice{slice_idx}.json" if self.sliced else f"node{self.node}.json"

    def _env(self, session: str) -> dict[str, str]:
        env = {k: v for k, v in os.environ.items() if not k.startswith(_OWN_VARS)}
        env.update(self._job_vars())
        env[WORK_MARKER] = f"{self.id}/{session}"
        env["HPCB_METRICS_DIR"] = self.metrics_at[0]
        env["HPCB_METRICS_FILE"] = os.path.join(*self.metrics_at)
        env["HPCB_SERVICES_DIR"] = self.services_at[0]
        env["HPCB_SERVICES_FILE"] = os.path.join(*self.services_at)
        env["HPCB_FABRIC_HOST"] = this_fabric(self.interface)
        return env

    def _slice_env(self, s: Slice, session: str) -> dict[str, str]:
        """The node's environment for a command (`_env`), with what is the slice's own in it."""
        env = self._env(session)
        if self.sliced:
            env[WORK_MARKER] = f"{self.id}/{s.index}/{session}"
            env["HPCB_METRICS_FILE"] = os.path.join(*self.metrics_of(s.index))
            env["HPCB_SERVICES_FILE"] = os.path.join(*self.services_of(s.index))
            env.update(dict.fromkeys(("TMPDIR", "TEMP", "TMP"), self._tmp(s.index)))
        for name, value in s.env.items():
            if value is None:
                env.pop(name, None)
            else:
                env[name] = value
        return env

    @contextlib.contextmanager
    def _on_cpus(self, s: Slice) -> Iterator[None]:
        """The calling thread on the slice's CPUs, and back: a command it starts meanwhile is on them from its first
        instruction, and so is all it starts (Linux: an affinity is a thread's own, and is inherited). Never a
        `preexec_fn`: Python run between the fork and the exec of a program with threads can wait for ever for a lock
        that one of them held."""
        put = getattr(os, "sched_setaffinity", None)
        if not s.cpus or put is None:
            yield
            return
        was = usable_cpus()
        try:
            put(0, s.cpus)
        except OSError as exc:   # (a CPU taken away since the node started)
            log.warning("slice %d is not held to its CPUs: %s", s.index, _errname(exc))
        try:
            yield
        finally:
            with contextlib.suppress(OSError):
                put(0, was)

    def _place(self, asked: Any, separate: bool) -> Place | str:
        """Where a `run`'s `result` is: relative to the job's directory, or absolute, under it or the scratch root the
        server named, once every link is followed. Its directory is made (0700). Else why not: `invalid` (no path, a
        `..`, a `~` or `$` nothing here expands, a name too long, more than RESULT_DEPTH directories), `outside`,
        `exists` (something is there: never written over) or `unwritable`. Never with the lock held: a shared
        filesystem may block."""
        name = asked.rsplit("/", 1)[-1] if isinstance(asked, str) else ""
        if (name in ("", ".") or ".." in asked.split("/") or "\0" in asked or asked[0] in "~$"
                or len(os.fsencode(name)) > RESULT_NAME_BYTES or asked.count("/") > RESULT_DEPTH):
            return "invalid"
        path = os.path.normpath(os.path.join(self.dir, asked))
        real = os.path.realpath(os.path.dirname(path))
        roots = [os.path.realpath(r) for r in (self.dir, self.scratch) if r]
        if not any(os.path.commonpath([root, real]) == root for root in roots):
            return "outside"
        try:
            make_dirs(real)
        except OSError:
            return "unwritable"
        if not (os.path.isdir(real) and os.access(real, os.R_OK | os.W_OK | os.X_OK)):   # (read: to sync it, `_put`)
            return "unwritable"
        place = Place(path, os.path.join(real, name))
        if os.path.lexists(place.real) or (separate and os.path.lexists(place.real + ".err")):
            return "exists"
        return place

    def _run(self, s: Slice, session: str, command: str, request: str | None, *, wrapped: bool = False,
             separate: bool = False, result: Any = None, place: Place | str | None = None) -> dict[str, Any]:
        """A command started in `session` of the slice `s`. `wrapped`: the server composed it with run_shell's own
        session wrapper (hpc_bridge.node_install.shell_command: the working directory, the kept environment, the
        session's env), so it runs as it is, and its session's state is run_shell's (`<scratch>/sessions/<id>`), not
        this node's.
        `separate`: its stderr in a file of its own; else the two are one stream, as they were written. `result`: its
        full output kept in a file as well, at the `place` that names (`_place`'s answer), and a separate stderr beside
        it (`.err`), once it has ended (`_keep`)."""
        key = (s.index, s.fence, request or "")
        if request and key in self.requests:
            return {"ticket": self.requests[key]}
        no = self._not_cleared(s)
        if no is not None:
            return no
        busy = next((c.ticket for c in self.commands.values()
                     if (c.slice, c.session) == (s.index, session) and c.proc.poll() is None), None)
        if busy is not None:   # one command at a time in a session: two would race on its cwd and env files
            return {"refused": "busy", "ticket": busy}
        places: dict[str, Place] = {}   # poll's field: where that stream is kept
        if isinstance(place, Place):
            places = {"result": place}
            if separate:
                places["stderr_result"] = Place(place.path + ".err", place.real + ".err")
        taken = {p.real for c in self.commands.values() if not c.over.is_set() for _, p in c.keep.values()}
        if taken & {p.real for p in places.values()}:   # another command's, still to be written
            place = "exists"
        if isinstance(place, str):
            return {"refused": "result_path", "why": place, "path": str(result)[:300]}
        sd = self._session_dir(session, s.index)
        self.n += 1
        ticket = str(self.n)
        cmd_file = os.path.join(sd, f"{ticket}.sh")
        with open(cmd_file, "w") as fh:
            fh.write(command + "\n")
        out = os.path.join(sd, f"{ticket}.out")
        err = os.path.join(sd, f"{ticket}.err") if separate else None
        bash = shutil.which("bash") or "/bin/bash"
        argv = [bash, cmd_file] if wrapped else [bash, "-c", self._wrapper(sd, cmd_file)]
        if self.sliced:
            argv = [bash, "-c", OOM_FIRST + (f"exec {_q(bash)} {_q(cmd_file)}" if wrapped else argv[2])]
        env = self._slice_env(s, session)
        with open(out, "wb") as fh, (open(err, "wb") if err else contextlib.nullcontext()) as efh, self._on_cpus(s):
            proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=fh, stderr=efh or subprocess.STDOUT,
                                    env=env, start_new_session=True)
        keep = {k: (err if err and k == "stderr_result" else out, p) for k, p in places.items()}
        c = self.commands[ticket] = _Command(ticket, session, request, proc, out, err, keep, s.index)
        self._busy_at = self.clock()
        if request:
            self.requests[key] = ticket
        if keep:
            try:   # no daemon: the process ends once its files are written (or SHUTDOWN_S after the node stopped)
                threading.Thread(target=self._keep, args=(c,), name=f"keep-{ticket}").start()
            except RuntimeError:   # no thread to be had: the command runs, and `poll` says its output was not kept
                c.kept = {k: {"path": p.path, "error": "EAGAIN"} for k, (_, p) in keep.items()}
                c.over.set()
        return {"ticket": ticket}

    @staticmethod
    def _keep(c: _Command) -> None:
        """The command's full output kept where its `run` asked, once it has ended (a killed one's so far). Where what
        it left running has not ended either (`settled`), the file is written all the same and marked `open`: it may
        still write to the output. A thread of its own: it blocks on the command, then on the shared filesystem."""
        c.proc.wait()
        left = not c.settled()
        for k, (src, place) in c.keep.items():
            try:
                said = keep_output(src, place.real)
            except Exception as exc:  # noqa: BLE001 - said, whatever it is
                said = {"error": type(exc).__name__}
            c.kept[k] = {"path": place.path, **said, **({"open": True} if left and "error" not in said else {})}
        c.over.set()

    def _wrapper(self, sd: str, cmd_file: str) -> str:
        """The node's own session wrapper around a command (one not sent `wrapped`): its state in `sd`, on this node's
        part of the job's directory."""
        # under bash, as run_shell's commands; the session's env kept one `export NAME=<%q>` line per variable (a
        # multi-line value stays one line), in a known shell state whatever the command left (set -xaeuC, IFS,
        # nocasematch: as run_shell's), the rc's capture and `set +x` untraced
        return (
            f'cd "$(cat {_q(sd)}/cwd 2>/dev/null || echo {_q(self.dir)})" 2>/dev/null || cd {_q(self.dir)}; '
            f'[ -f {_q(sd)}/env ] && . {_q(sd)}/env; '
            f'. {_q(cmd_file)}; {{ __hpcb_rc=$?; set +x; }} 2>/dev/null; '
            "set +euaC; shopt -u nocasematch 2>/dev/null; IFS=$' \\t\\n'; "
            f'pwd > {_q(sd)}/cwd.new && mv {_q(sd)}/cwd.new {_q(sd)}/cwd; '
            f'for __hpcb_n in $(compgen -A export); do case "$__hpcb_n" in {_SKIP_ENV}) continue;; esac; '
            f'printf "export %s=%q\\n" "$__hpcb_n" "${{!__hpcb_n}}"; done > {_q(sd)}/env.new && '
            f'mv {_q(sd)}/env.new {_q(sd)}/env; '
            'exit $__hpcb_rc')

    @staticmethod
    def _tail(path: str) -> tuple[str, bool]:
        """The last TAIL_CHARS characters (not bytes) of a command's output file, and whether that cut it: read from 4
        bytes a character before the end, a character the read split dropped."""
        span = 4 * TAIL_CHARS
        try:
            size = os.path.getsize(path)
            with open(path, "rb") as fh:
                if size > span:
                    fh.seek(size - span)
                data = fh.read(span)
        except OSError:
            return "", False
        cut = size > span
        if cut:   # continuation bytes (10xxxxxx) at its start
            data = data[next((i for i, b in enumerate(data[:4]) if b & 0xC0 != 0x80), 0):]
        text = data.decode("utf-8", "replace")
        if len(text) > TAIL_CHARS:
            text, cut = text[-TAIL_CHARS:], True
        return text, cut

    def _poll(self, ticket: str, wait_s: float) -> dict[str, Any]:
        """A command's state, waiting up to `wait_s` for its exit — the wait, read and count OUTSIDE the lock. One
        whose output is kept in a file (`result`) runs until the file is written, or could not be. One that has ended
        is answered with the last of its output: RESULT_SETTLE_S past `wait_s` at most (`settled`)."""
        with self._lock:
            c = self.commands.get(str(ticket))
        if c is None:
            return {"refused": f"no command {ticket!r} on this node"}
        end = time.monotonic() + max(0.0, min(float(wait_s or 0), POLL_MAX_S))
        try:
            c.proc.wait(timeout=max(0.0, end - time.monotonic()))
        except subprocess.TimeoutExpired:
            over = False
        else:
            c.settled()
            over = c.over.wait(max(0.0, end - time.monotonic()))
        with self._lock:
            rc = c.proc.poll() if over else None
            state = "running" if rc is None else ("killed" if c.killed else "exited")
        tail, cut = self._tail(c.out)
        running, unread = self.work(c.slice)   # its slice's count (every session's): the node's own, where it is one
        got = {"ticket": c.ticket, "session": c.session, "request": c.request, "state": state, "rc": rc,
               "tail": tail, "truncated": cut, "running": running, "unread": unread}
        if self.sliced:
            got["slice"] = c.slice
        if c.err is not None:   # `tail` is then the stdout alone
            got["stderr_tail"], got["stderr_truncated"] = self._tail(c.err)
        return {**got, **(c.kept if over else {})}

    # ---- the node's work: its commands' process groups, and what they detached (Linux: by the marker) ------------
    # `slice_idx`, in each of these: the work of that slice alone. None: the whole node's.
    def _of(self, session: str | None, slice_idx: int | None) -> list[_Command]:
        return [c for c in self.commands.values() if (session is None or c.session == session)
                and (slice_idx is None or c.slice == slice_idx)]

    def _groups(self, session: str | None = None, slice_idx: int | None = None) -> list[_Command]:
        """The commands (of `session`, or every one) whose process group still has a process (`_Command.live`). A group
        once seen gone is never probed again: its pid may since be another process's."""
        return [c for c in self._of(session, slice_idx) if c.live(self.proc)]

    def _marked(self, session: str | None = None, groups: set[int] | None = None, slice_idx: int | None = None,
                by: list[int] | None = None) -> Scan:
        """The processes carrying this counterpart's marker (of `session`) outside its commands' live groups: what a
        command detached. Read through /proc (Linux); none elsewhere. Never anything by uid alone. Never called with
        the lock held: only this user's processes outside the live groups are read, in a thread bounded by SCAN_S
        (`_scan`). `by` gets the slice of each one found."""
        prefix = f"{WORK_MARKER}={self.id}/".encode()
        if groups is None:
            with self._lock:
                groups = {c.proc.pid for c in self._groups()}
        try:
            pids = sorted(int(p) for p in os.listdir(self.proc) if p.isdigit())
        except OSError:
            return Scan([], 0, int(os.path.isdir(self.proc)))   # there, and not to be read: anything may run
        with self._stuck_lock:
            stuck = {p for p in pids if p in self._stuck}
        me, uid = os.getpid(), os.getuid()
        todo = [p for p in pids if p != me and p not in stuck and self._mine(p, uid)]
        groups = groups | {os.getpgrp()}   # its own group too: its children (the sampler's nvidia-smi) are never read

        def carries(e: bytes) -> bool:
            if not e.startswith(prefix):
                return False
            name = e[len(prefix):].decode("utf-8", "replace")
            at, _, name = name.partition("/") if self.sliced else ("0", "", name)
            if (slice_idx is not None and at != str(slice_idx)) or (session is not None and name != session):
                return False
            if by is not None:
                by.append(int(at) if at.isdecimal() else -1)
            return True

        return self._scan(todo, groups, carries, len(stuck))

    def _mine(self, pid: int, uid: int) -> bool:
        try:
            return os.stat(f"{self.proc}/{pid}").st_uid == uid
        except OSError:
            return False

    def _carries(self, pid: int, groups: set[int], carries: Callable[[bytes], bool]) -> bool | None:
        """Whether process `pid`, outside `groups`, carries the marker. None: it may, but the node was refused it (a
        program its user may run and not read; no descriptor left), and it started after the node did, as every
        command's processes do. One from before it — the user's own login helper, `(sd-pam)` — is none, and neither is
        one that is gone, or over and not reaped yet."""
        stat: list[str] = []
        try:
            stat = _stat(self.proc, pid)
            if stat[0] in "ZX" or int(stat[2]) in groups:
                return False
            return any(carries(e) for e in self.read_environ(f"{self.proc}/{pid}/environ").split(b"\0"))
        except (FileNotFoundError, ProcessLookupError, ValueError, IndexError):
            return False
        except OSError:
            try:
                return None if int(stat[19]) >= int(_stat(self.proc, os.getpid())[19]) else False
            except (OSError, ValueError, IndexError):   # when either started is not known
                return None

    def _scan(self, todo: list[int], groups: set[int], carries: Callable[[bytes], bool], skipped: int) -> Scan:
        """`todo` read in a daemon thread, waited on SCAN_S at most; the rest, and `skipped`, are unread. A read still
        blocked is skipped by later scans until it returns (`_stuck`)."""
        found: list[int] = []
        done = [0]
        at: list[int | None] = [None]       # the pid being read
        blocked: list[int | None] = [None]  # the pid left blocked
        refused = [0]
        over = threading.Event()
        guard = threading.Lock()

        def run() -> None:
            for pid in todo:
                if over.is_set():
                    return
                with guard:
                    at[0] = pid
                hit: bool | None = False
                try:
                    hit = self._carries(pid, groups, carries)
                finally:
                    with guard:
                        at[0] = None
                        done[0] += 1
                        if hit:
                            found.append(pid)
                        refused[0] += hit is None
                        if blocked[0] == pid:
                            with self._stuck_lock:
                                self._stuck.discard(pid)

        t = threading.Thread(target=run, name="hpcb-marker-scan", daemon=True)
        t.start()
        t.join(SCAN_S)
        over.set()
        with guard:
            if at[0] is not None:
                blocked[0] = at[0]
                with self._stuck_lock:
                    self._stuck.add(at[0])
            return Scan(list(found), len(todo) - done[0] + skipped, refused[0])

    def _signal(self, sig: int, session: str | None = None, slice_idx: int | None = None) -> int:
        """The live groups signalled, under the lock (what they detached: `_signal_marked`)."""
        n = 0
        for c in self._groups(session, slice_idx):
            try:
                os.killpg(c.proc.pid, sig)
                n += 1
            except OSError:
                pass
            if sig == signal.SIGKILL:
                c.killed = c.killed or c.proc.poll() is None
        return n

    def _signal_marked(self, sig: int, session: str | None = None, slice_idx: int | None = None,
                       fence: str | None = None) -> int:
        """What the commands detached: found with no lock held, signalled under it, each group read again there (a
        command started meanwhile is never hit). A slice given to another since the call was let in, when its holder
        was `fence`, is let be: what was found may be the next holder's. What gets a SIGKILL is counted until it is over
        (`work`). Never called with the lock held."""
        scan = self._marked(session, slice_idx=slice_idx)
        began = {pid: _began(self.proc, pid) for pid in scan.pids} if sig == signal.SIGKILL else {}
        n = 0
        if scan.pids:
            with self._lock:
                if slice_idx is not None and self.slices[slice_idx].fence != fence:
                    return 0
                groups = {c.proc.pid for c in self._groups()}
                for pid in scan.pids:
                    try:
                        if os.getpgid(pid) in groups:
                            continue
                        os.kill(pid, sig)
                        n += 1
                    except OSError:
                        continue
                    if (start := began.get(pid)) is not None:
                        self._killed[pid, start] = slice_idx or 0
        return n

    def _reset(self, session: str | None, slice_idx: int | None = None) -> dict[str, Any]:
        live = [c for c in self._of(session, slice_idx) if c.proc.poll() is None]
        killed = self._signal(signal.SIGKILL, session, slice_idx)
        for c in live:
            c.killed = True
            try:
                c.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
        sessions = {(c.slice, c.session) for c in self._of(None, slice_idx)} if session is None else {
            (slice_idx or 0, session)}
        for at, s in sessions:
            for name in ("cwd", "env"):
                try:
                    os.remove(os.path.join(self._home(at), s, name))
                except OSError:
                    pass
        return {"reset": sorted({s for _, s in sessions}), "killed": killed}

    def _clean(self, slice_idx: int) -> None:
        """What the slice's holder left in its files taken away, once its processes are gone: its TMPDIR, its metrics
        and its services. The next holder has none of it."""
        if self._tmp_root is not None and not self.stopped:   # (a node that stops takes them all: `_sweep`)
            wipe(os.path.join(self._tmp_root, f"slice{slice_idx}"))   # (its next command makes it again: `_tmp`)
        for at in (self.metrics_of(slice_idx), self.services_of(slice_idx)):
            with contextlib.suppress(OSError):
                os.unlink(os.path.join(*at))

    def running(self) -> int:
        return self.work()[0]

    def work(self, slice_idx: int | None = None, by: list[int] | None = None) -> tuple[int, int]:
        """(live groups + what they detached, the processes not read in time: unknown, any slice's). Never with the
        lock held. Those it was refused are not said: nothing tells them from another job's, and hpc-bridge would hold
        the node for them (`_idle`, which would end the job over them, counts them). But one of them that it killed
        itself is known, and counts until it is over (`_going`). `by` gets the slice of each."""
        with self._lock:
            live = self._groups()
        scan = self._marked(None, {c.proc.pid for c in live}, slice_idx, by)
        mine = [c.slice for c in live if slice_idx is None or c.slice == slice_idx]
        mine += self._going(slice_idx, scan.pids)   # after the scan: one killed meanwhile is in one of the two
        if by is not None:
            by += mine
        return len(mine) + len(scan.pids), scan.unread

    def _going(self, slice_idx: int | None, seen: list[int]) -> list[int]:
        """The slice of each detached process that it killed and that is not over yet, but for those a scan has `seen`.
        One that is over is forgotten. Never with the lock held."""
        with self._lock:
            killed = dict(self._killed)
        over = [k for k in killed if _over(self.proc, *k)]
        with self._lock:
            for k in over:
                self._killed.pop(k, None)
        return [at for k, at in killed.items() if k not in over and k[0] not in seen and slice_idx in (None, at)]

    def settled_work(self, slice_idx: int | None = None, again: Callable[[], Any] = lambda: None) -> tuple[int, int]:
        """`work()` just after a kill, taken again for up to SETTLE_S while something runs: a process just killed is
        counted until it is over (a give-back read it as work left). `again` is called before each further look. Never
        with the lock held."""
        end = time.monotonic() + SETTLE_S
        running, unread = self.work(slice_idx)
        while running and time.monotonic() < end:
            time.sleep(0.1)
            again()
            running, unread = self.work(slice_idx)
        return running, unread

    # ---- the lease, the deadline, the dead-man switch -------------------------------------------------------------
    def _wind_down(self, why: str, now: float) -> int | None:
        if self.winding is None:
            self.winding = (why, now)
            self._signal(signal.SIGTERM)
            return signal.SIGTERM
        if now - self.winding[1] >= (CANCEL_GRACE_S if self.winding[0] == "cancelled" else self.grace_s):
            return self._stop()
        return None

    def _stop(self) -> int | None:
        """Its commands killed, and it stops (`main()` exits; the lead's exit ends the job). SIGKILL for what they
        detached (the caller's, lock released), or None."""
        if self.stopped:
            return None
        self._reset(None)
        self.stopped = True
        return signal.SIGKILL

    def stop_now(self) -> None:
        """Its commands, and what they detached, killed now (no TERM, no grace), and it stops: started past the
        deadline, or its agent ended any other way (`run_swarm`). Never with the lock held."""
        with self._lock:
            sig = self._stop()
        if sig is not None:
            self._sweep(sig)

    def _sweep(self, sig: int) -> None:
        """What the commands detached signalled, with the lock released; and, once the node has stopped, its slices'
        TMPDIRs taken away."""
        self._signal_marked(sig)
        if self.stopped and self._tmp_root is not None:
            wipe(self._tmp_root)

    def _may_go(self, t: float) -> bool:
        """Whether both limits are over: `idle_s` since a command was last seen, `min_life_s` since the job began."""
        return t - self._busy_at >= self.idle_s and t - self._job_began >= self.min_life_s

    def _idle(self, t: float) -> bool:
        """Whether this node may give its job back (`_may_go`): no command has run here for `idle_s`, since its start or
        since the last one ended (its output kept where it asked), and the job is `min_life_s` old. What the commands
        detached counts with them (`_marked`; seen every IDLE_SCAN_S, so to within that). A
        process not read, in time or at all (`Scan`), may be a command's: no sign of idleness, and neither is a look
        the node could not take (no thread to be had). Only the lead asks: no other node can end the job, and it sees
        its own node's commands only, so a job of several nodes is given `idle_s` only where the lead runs them all
        (`swarm_sched.job_script`): an srun or mpiexec that waits for its ranks is work here, a process left behind on
        another node is not. Never with the lock held."""
        if not self.idle_s or not self.lead or self.stopped or self.winding is not None:
            return False
        with self._lock:
            busy = bool(self._groups()) or not all(c.over.is_set() for c in self.commands.values())
        if not busy and (t - self._looked >= IDLE_SCAN_S or self._may_go(t)):
            self._looked = t
            try:
                busy = any(self._marked())   # any of the three
            except RuntimeError:
                busy = True
        with self._lock:
            if busy:
                self._busy_at = max(self._busy_at, t)
        return self._may_go(t)

    def _cleared(self) -> bool:
        """Whether nothing of a cancelled job's commands is left, what they detached counted with them: `timeout` and
        `set -m` make a process group of their own, which outlives the shell this node started. The job's end waits for
        this process, so it does not sit out a grace that nothing uses. Never with the lock held."""
        if self.winding is None or self.winding[0] != "cancelled":
            return False
        try:
            return self.work() == (0, 0)
        except RuntimeError:   # no thread to be had for the look
            return False

    def _ends_for(self) -> str | None:
        """What this node winds down for. A cancel from its signal on, which the scheduler may send to the commands too:
        one of them can end, and be asked about, before the clock's next tick."""
        return "cancelled" if self.cancelled.is_set() else self.winding[0] if self.winding is not None else None

    def tick(self, now: float | None = None) -> None:
        t = self.clock() if now is None else now
        idle, cleared = self._idle(t), self._cleared()
        with self._lock:
            sig = self._stop() if cleared else self._tick(t, idle)
        if sig is not None:
            self._sweep(sig)

    def _tick(self, t: float, idle: bool) -> int | None:
        if self.stopped:
            return None
        if self.started_late:
            return self._stop()
        if self.cancelled.is_set() and (self.winding is None or self.winding[0] != "cancelled"):
            self.winding = None   # whatever it was winding down for: there is no time for that grace
            return self._wind_down("cancelled", t)
        if self.winding is not None:
            return self._wind_down(self.winding[0], t)
        if t >= self.deadline:
            return self._wind_down("deadline", t)
        if t - self.last_heard >= self.dead_man_s:
            return self._wind_down("dead_man", t)
        if idle and self._may_go(t):   # (no command came since it looked)
            log.warning("no command for %.0f s: this job gives its allocation back", t - self._busy_at)
            self.winding = ("idle", t)
            return self._stop()   # at once: nothing runs that a grace would serve
        return None

    # ---- the actions --------------------------------------------------------------------------------------------
    def status(self) -> dict[str, Any]:
        """How this node is. Its answer has to fit one message, whatever number of sessions the node has had: every one
        with a command that runs is in it, and of the others the SESSIONS_SAID used last (`sessions_left_out`: how many
        more there are, where there are)."""
        now = self.clock()
        sessions: dict[str, dict[str, list[str]]] = {}
        for c in self.commands.values():
            name = f"{c.slice}/{c.session}" if self.sliced else c.session
            s = sessions[name] = sessions.pop(name, {"running": []})   # in the order of their last commands
            if c.proc.poll() is None:
                s["running"].append(c.ticket)
        over = [k for k, s in sessions.items() if not s["running"]][:-SESSIONS_SAID]
        for k in over:
            del sessions[k]
        cut: dict[str, Any] = {}
        if self.sliced:
            cut = {"slices_per_node": len(self.slices),
                   "slices": [{**said, "fence": s.fence, "cleared": s.ready()}
                              for said, s in zip(self._slices_said(), self.slices, strict=True)]}
        elif self.slices[0].fence is not None:
            cut = {"fence": self.slices[0].fence, "cleared": self.slices[0].ready()}
        return {"node": self.node, "host": self.host, "lead": self.lead, "swarm": self.swarm_id, "job": self.job_id,
                "lease_left_s": round(self.last_heard + self.dead_man_s - now, 3),
                "sessions": sessions, "stopped": self.stopped, "winding": self._ends_for(),
                **({"sessions_left_out": len(over)} if over else {}), **({} if self.shell else {"shell": False}),
                **cut}

    def act(self, action: Any, args: Any) -> dict[str, Any]:
        """Every call the exchange delivers: JSON in, JSON out. An unknown action, or arguments that are not an
        object, are refused, and so is what the node could not do (an OSError: a full home, a failed fork). Its /proc
        reads run after its locked part, with the lock released (`_unlocked`).

        On a node cut into slices, `slice` (0 when not said) is the slice a run, a signal or a reset is for; the
        answers to status and renew are the node's, with a row for each slice. A slice may have a holder's name, its
        `fence`, which only a reset gives it: `reset(fence=<its name now>, next_fence=<the next one's>)`, with no
        `fence` the first time. A run, a signal or a reset that carries another name than the slice's is refused
        (`stale_fence`) and does nothing, so a call of an earlier holder's that comes late cannot reach the next one's
        work. One that carries none is taken as ever. Until a reset has cleared the slice, a run there is refused
        (`not_cleared`)."""
        if not isinstance(args, dict):
            return {"refused": "arguments must be a JSON object"}
        try:
            if action == "poll":       # waits outside the lock (_poll)
                return self._poll(str(args.get("ticket")), float(args.get("wait_s") or 0))
            s, place = self._slice_of(action, args), None
            if action == "run" and args.get("result") is not None:   # its path looked at outside the lock too
                # first: `_place` makes directories (both looked at again with the lock held)
                no = self._stale(s, action, args) or self._no_run() or self._not_cleared(s)
                if no is not None:
                    return no
                place = self._place(args["result"], args.get("separate") is True)
            with self._lock:
                was = s.clear_gen
                got = self._stale(s, action, args) or self._act(str(action), args, s, place)
                fence, gen = s.fence, s.clear_gen
            return self._unlocked(str(action), args, got, s, fence, gen if gen != was else None)
        except (TypeError, ValueError, KeyError) as exc:
            return {"refused": f"{type(exc).__name__}: {exc}"[:300]}
        except OSError as exc:   # its strerror, never its path
            started = " (nothing was started)" if action == "run" else ""
            return {"refused": f"{type(exc).__name__}: {exc.strerror or exc}{started}"[:300]}

    def _unlocked(self, action: str, a: dict[str, Any], got: dict[str, Any], s: Slice,
                  fence: str | None, gen: int | None) -> dict[str, Any]:
        """The count for status and renew (`running`, `unread`, and each slice's); what the commands detached, for
        signal, reset, end. `fence`: the slice's holder as the call was let in. `gen`: the clearing of the slice that
        this reset began there (`Slice.clear_gen`); None: it began none."""
        if "refused" in got:
            return got
        if action in ("status", "renew"):
            by: list[int] = []
            got["running"], got["unread"] = self.work(by=by)
            if self.sliced:
                got["slices"] = [{**said, "running": by.count(said["slice"])}
                                 for said in got.get("slices") or [{"slice": x.index} for x in self.slices]]
        elif action == "signal":
            sig = self._sig_of(a)
            if sig is not None:
                got["signalled"] = int(got.get("signalled") or 0) + self._signal_marked(sig, self._session_of(a),
                                                                                        s.index, fence)
        elif action == "reset" and gen is not None:
            self._clear(s, got, fence, gen)
        elif action == "reset":   # and what is left: a process not read in time is never killed blind
            got["killed"] = int(got.get("killed") or 0) + self._signal_marked(signal.SIGKILL, self._session_of(a),
                                                                              s.index, fence)
            got["running"], got["unread"] = self.settled_work(s.index)
        elif action == "end":
            self._sweep(signal.SIGKILL)
        return got

    def _clear(self, s: Slice, got: dict[str, Any], fence: str | None, gen: int) -> None:
        """The rest of a reset that clears the slice `s`: what its commands detached is killed, and again whatever is
        left of them (a process started as the others were killed), then its files go. Only one that finds nothing
        running makes the slice clear, and only where none has begun since (`gen`): after a reset that left something,
        or failed on the way, it takes no command until the next reset."""
        def kill() -> int:
            return self._signal_marked(signal.SIGKILL, None, s.index, fence)

        def again() -> None:   # (no command starts there meanwhile: every one in the slice is a last holder's)
            with self._lock:
                self._signal(signal.SIGKILL, None, s.index)
            kill()

        clear = False
        try:
            got["killed"] = int(got.get("killed") or 0) + kill()
            got["running"], got["unread"] = self.settled_work(s.index, again)
            self._clean(s.index)
            clear = not got["running"]
        finally:
            with self._lock:
                s.clearing -= 1
                if clear and gen == s.clear_gen:
                    s.cleared = True

    def _slice_of(self, action: Any, a: dict[str, Any]) -> Slice:
        """The slice a call is for: the first where it names none, or where the call is the whole node's."""
        i = a.get("slice") if action in SLICE_ACTIONS else None
        if i is None:
            return self.slices[0]
        if not isinstance(i, int) or isinstance(i, bool) or not 0 <= i < len(self.slices):
            raise ValueError(f"slice {i!r} is not one of this node's: 0 to {len(self.slices) - 1}")
        return self.slices[i]

    def _stale(self, s: Slice, action: Any, a: dict[str, Any]) -> dict[str, Any] | None:
        """The refusal of a call that names a holder the slice does not have. One that gives it to the next holder says
        whose it is now, or nothing where it has had none: sent twice, or late, it does nothing."""
        if action not in FENCED_ACTIONS:
            return None
        fence = self._name_of(a, "fence")
        if fence == s.fence or (fence is None and a.get("next_fence") is None):
            return None
        return {"refused": "stale_fence", "slice": s.index}

    @staticmethod
    def _sig_of(a: dict[str, Any]) -> int | None:
        return _SIGNALS.get(str(a.get("sig") or "TERM").upper().removeprefix("SIG"))

    @staticmethod
    def _session_of(a: dict[str, Any]) -> str | None:
        """The call's session: None when it names none; ValueError when it is not a plain name (never a path)."""
        return None if a.get("session") == "" else Node._name_of(a, "session")

    @staticmethod
    def _name_of(a: dict[str, Any], key: str) -> str | None:
        """As `_session_of`, but an empty one is no name: refused, never read as none."""
        s = a.get(key)
        if s is None:
            return None
        if not isinstance(s, str) or not SESSION.match(s):
            raise ValueError(f"{key} {s!r} is not a plain name (letters, digits, - and _; at most 64)")
        return s

    @staticmethod
    def _not_cleared(s: Slice) -> dict[str, Any] | None:
        return None if s.ready() else {"refused": "not_cleared", "slice": s.index}

    def _no_run(self) -> dict[str, Any] | None:
        """Why this node runs no command at all: it has no shell, or it is stopping. None: it does."""
        if not self.shell:
            return {"refused": "lead_only"}
        if self.stopped or self.winding is not None:
            return {"refused": "this counterpart is stopping: no new command"}
        return None

    def _act(self, action: str, a: dict[str, Any], s: Slice, place: Place | str | None = None) -> dict[str, Any]:
        if action == "status":
            return self.status()
        if action == "renew":
            if self.stopped or self.winding is not None:
                return {"refused": "this counterpart is stopping", "stopped": self.stopped}
            self.last_heard = self.clock()          # its own clock: never the caller's times
            return {"lease_until": self.last_heard + self.dead_man_s}   # its count: `_unlocked`, with the lock released
        if action == "run":
            no = self._no_run()
            if no is not None:
                return no
            session, command = self._session_of(a), a.get("command")
            if session is None or not isinstance(command, str) or not command.strip():
                return {"refused": "run needs a session and a command"}
            request = a.get("request")
            return self._run(s, session, command, str(request) if request else None,
                             wrapped=a.get("wrapped") is True, separate=a.get("separate") is True,
                             result=a.get("result"), place=place)
        if action == "signal":
            sig = self._sig_of(a)
            if sig is None:
                return {"refused": f"signal {a.get('sig')!r} is not one of {sorted(_SIGNALS)}"}
            return {"signalled": self._signal(sig, self._session_of(a), s.index)}
        if action == "reset":
            session, after = self._session_of(a), self._name_of(a, "next_fence")
            if after is not None and (session is not None or after == s.fence):
                return {"refused": "next_fence names the next holder of a whole slice: another name, and no session"}
            if after is not None:   # before anything of the last holder's is killed
                s.cleared, s.fence = False, after   # (in this order: `Advertiser._holders` reads them the other way)
                self.requests = {k: ticket for k, ticket in self.requests.items() if k[0] != s.index}
            # A slice is cleared by any reset that names no session. So is a whole node for its next holder, or while an
            # earlier reset has yet to clear it; any other reset of a whole node keeps its files, and a command may
            # start meanwhile. Settled here once, for `_unlocked` too (`act`: the slice's new `clear_gen`)
            clears = session is None and (self.sliced or after is not None or not s.cleared)
            if clears:
                s.cleared = False
                s.clear_gen += 1
            got = self._reset(session, s.index)
            s.clearing += clears   # (once nothing more can fail before `_clear`, which takes it off again)
            return got
        if action == "end":
            if not self.lead:
                return {"refused": "only the lead counterpart (node 0) ends the job"}
            self._stop()
            return {"ending": True, "job": self.native}
        return {"refused": f"no action {action!r}"}


def _q(s: str) -> str:
    return "'" + s.replace("'", "'\\''") + "'"


def parse_args(argv: list[str]) -> dict[str, Any]:
    """The swarm role's settings, as its job script passes them (after the role: `role_of`): `Node`'s arguments."""
    p = argparse.ArgumentParser(prog="counterpart.py")
    p.add_argument("--swarm", required=True)
    p.add_argument("--job", required=True)
    p.add_argument("--node", type=int, required=True)
    p.add_argument("--dir", required=True)
    p.add_argument("--dead-man-s", type=float, required=True)
    p.add_argument("--deadline", type=float, required=True)
    p.add_argument("--mailbox")   # the swarm's own; every build's job.sh passes it (an earlier counterpart requires it)
    p.add_argument("--native", required=True)
    p.add_argument("--scheduler", default="pbs")
    p.add_argument("--lead", action="store_true")
    p.add_argument("--idle-s", type=_positive, default=0.0)   # not passed: it never stops for idleness
    p.add_argument("--min-life-s", type=_positive, default=0.0)   # …nor before its job is this old (MIN_LIFE_MARK)
    p.add_argument("--no-whole-node", dest="whole_node", action="store_false")   # its job shares its nodes (a slice)
    p.add_argument("--lead-only", action="store_true")   # the job's one shell is the lead's (every node is told)
    p.add_argument("--scratch")   # the scratch root: a command's `result` may be there too, not under --dir only
    p.add_argument("--t0", type=_lenient_time)   # the job script's start, for the timings (node_job.T0_MARK)
    p.add_argument("--slices", type=_whole(1), default=1)   # the node cut into so many shares (`slice_layout`)
    p.add_argument("--gpus-per-slice", type=_whole(0))   # not passed: as many as divide evenly
    a = p.parse_args(argv)
    cut = {"slices_per_node": a.slices, "gpus_per_slice": a.gpus_per_slice}
    return {"swarm_id": a.swarm, "job_id": a.job, "node": a.node, "dir": a.dir, "dead_man_s": a.dead_man_s,
            "deadline": a.deadline, "native": a.native, "scheduler": a.scheduler, "lead": a.lead,
            "mailbox": a.mailbox, "idle_s": a.idle_s, "whole_node": a.whole_node,
            "lead_only": a.lead_only, "scratch": a.scratch, "t0": a.t0,
            "min_life_s": a.min_life_s, **(cut if cut != {"slices_per_node": 1, "gpus_per_slice": None} else {})}


# ================================================================================================================
# The steward role: its job's witness, with no shell and no dead-man switch (`Steward`)
# ================================================================================================================

def job_identity(env: Mapping[str, str]) -> dict[str, Any] | None:
    """The job a steward witnesses, read from its environment; None when there is none (it then does not start).

    `job` is the job as its submit printed it (an array's own id, in an array) and `task` the array index (None outside
    arrays), so hpc-bridge finds its record by them; `cancel_id` is what cancels this task alone (Slurm's
    `<array>_<task>`, a PBS subjob's own PBS_JOBID). `end_time` is Slurm's SLURM_JOB_END_TIME where it sets it."""
    task = env.get("SLURM_ARRAY_TASK_ID") or env.get("PBS_ARRAY_INDEX") or None
    if env.get("SLURM_JOB_ID"):
        arr = env.get("SLURM_ARRAY_JOB_ID") if task else None
        job = arr or env["SLURM_JOB_ID"]
        return {"scheduler": "slurm", "job": job, "task": task, "cancel_id": f"{arr}_{task}" if arr else job,
                "end_time": _number(env.get("SLURM_JOB_END_TIME"))}
    if env.get("PBS_JOBID"):
        own = env["PBS_JOBID"]
        return {"scheduler": "pbs", "job": (env.get("PBS_ARRAY_ID") if task else None) or own, "task": task,
                "cancel_id": own, "end_time": None}
    return None


def _number(text: str | None) -> float | None:
    try:
        return float(text) if text else None
    except ValueError:
        return None


def process_tree() -> dict[int, list[int]]:
    """Every process's children (parent pid -> child pids): read through /proc (Linux), else from `ps` (a Mac)."""
    pairs: list[tuple[int, int]] = []
    if os.path.isdir("/proc/self"):
        for d in os.listdir("/proc"):
            if not d.isdigit():
                continue
            try:
                with open(f"/proc/{d}/stat") as fh:
                    pairs.append((int(d), int(fh.read().rsplit(")", 1)[1].split()[1])))
            except (OSError, IndexError, ValueError):
                continue
    else:
        try:
            out = subprocess.run(["ps", "-A", "-o", "pid=", "-o", "ppid="], stdin=subprocess.DEVNULL,
                                 capture_output=True, text=True, timeout=10).stdout
        except (OSError, subprocess.TimeoutExpired):
            return {}
        for line in out.splitlines():
            f = line.split()
            if len(f) == 2 and f[0].isdigit() and f[1].isdigit():
                pairs.append((int(f[0]), int(f[1])))
    tree: dict[int, list[int]] = {}
    for pid, ppid in pairs:
        tree.setdefault(ppid, []).append(pid)
    return tree


def catches(pid: int, signum: int) -> bool:
    """Whether `pid` handles `signum` itself (a shell's trap, mpirun's or srun's forwarding, python's handler): its
    SigCgt mask in /proc/<pid>/status (Linux). False where that cannot be read (a Mac)."""
    try:
        with open(f"/proc/{pid}/status") as fh:
            for line in fh:
                if line.startswith("SigCgt:"):
                    return bool(int(line.split()[1], 16) >> (signum - 1) & 1)
    except (OSError, ValueError, IndexError):
        pass
    return False


def payload_targets(parent: int, signum: int, me: int, tree: Mapping[int, list[int]],
                    handles: Callable[[int, int], bool] = catches, *, skip: tuple[int, ...] = ()) -> list[int]:
    """Who a checkpoint signal goes to: every one of the payload's own processes — as a terminal's Ctrl-C reaches a
    whole foreground job, or Slurm's signal a whole step — and never the job script (`parent`), nor this steward (`me`)
    or what it runs.

    That is every process under the job script's other children, and each such child too, but one: job.sh's
    `( eval … )` subshell, the payload's wrapper. While it waits on the payload, signalled, it would die of TERM, USR1
    or USR2 at once, record a false exit code and end the job under its payload. It gets the signal only when it
    handles it itself (`handles`: a trap in the payload's own shell code; bash's own SIGINT handler while it waits,
    which waits for the payload and then does what the payload did), or has no children (it is the payload: shell
    code running, or a command that replaced it). `skip`: more of the job script's children that are hpc-bridge's own,
    never the payload (job.sh's sampler launcher), with all they run."""
    out: list[int] = []
    for top in tree.get(parent, []):
        if top == me or top in skip:
            continue
        below, todo = [], list(tree.get(top, []))
        while todo:
            pid = todo.pop()
            below.append(pid)
            todo.extend(tree.get(pid, []))
        if not below or handles(top, signum):
            out.append(top)
        out += below
    return sorted(out)


def proc_start(pid: int) -> str | None:
    """A process's start time as the kernel counts it (`/proc/<pid>/stat`, field 22): with its pid, what tells it from
    a later process given the same pid. None where /proc cannot say (a Mac, a gone process)."""
    try:
        with open(f"/proc/{pid}/stat") as fh:
            return fh.read().rsplit(")", 1)[1].split()[19]
    except (OSError, IndexError):
        return None


def pid_alive(pid: int | None, start: str | None = None) -> bool:
    """Whether process `pid` (of this user: same node) still runs — and, with `start` (its `proc_start`), is still that
    process, not a later one given its pid."""
    if not pid or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except PermissionError:
        return False   # another user's: not the job script of ours it was
    except OSError:
        return False
    return start is None or proc_start(pid) in (None, start)


_JOB_ID = re.compile(r"[0-9][A-Za-z0-9._\[\]-]*")   # a job's id: 1001, 1001_3 (an array's task), 1001[3].server


def _timer(delay_s: float, fn: Callable[[], None]) -> None:
    t = threading.Timer(delay_s, fn)
    t.daemon = True
    t.start()


def cancel_command(scheduler: str | None, native: str | None) -> list[str] | None:
    """The cancel of the ONE job `native`, the caller's own: `scancel <id>` or `qdel <id>`; never `-u`. None where it
    is no job id (none, or anything but digits first and an id's characters after: never an option or a second word).
    The ONLY scheduler commands in this file (tests/test_swarm_phase3.py pins that)."""
    if not native or not _JOB_ID.fullmatch(native):
        return None
    return ["scancel", native] if scheduler == "slurm" else ["qdel", native]


def cancel_if_left(scheduler: str, native: str) -> None:
    """The caller's own job cancelled IDLE_CANCEL_S from now, if it is still there: by a process of its own that the
    scheduler ends with the job. For a job whose lead has stopped and whose job script does not end all the same (its
    last write held by a filesystem that does not answer). Where a scheduler leaves the process behind, the job is over
    and its cancel changes nothing."""
    cmd = cancel_command(scheduler, native)
    if cmd is None:
        log.warning("no job id of its own to cancel, should the job stay: %r", native)
        return
    try:
        subprocess.Popen(["/bin/sh", "-c", 'sleep "$1"; shift; exec "$@"', "sh", f"{IDLE_CANCEL_S:g}", *cmd],
                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                         start_new_session=True)
    except OSError as exc:
        log.warning("its job's cancel, should the job stay, was not set: %s", exc.strerror or exc)


def exit_within(seconds: float) -> None:
    """This process ends within `seconds`, whatever it is waiting on (a call to an exchange that does not answer)."""
    _timer(seconds, lambda: os._exit(0))


class Steward:
    """One job's steward. `act(action, args)` is every call the exchange delivers (JSON in, JSON out); the events it
    pushes are built here (`started`, `heartbeat`, `exit_event`, `ending_event`), each with the next `seq`; what ends
    it is decided here (`payload_exit`, `claim_exit`, `claim_ending`). It has no timer of its own: no dead-man switch.
    The agent that runs it (`steward_agent`) does the sending and the waiting.

    Two ways it runs (Stewards.md §15). Its OWN process, a direct child of the batch shell (a block's worker_init):
    the job script is its parent, and PR_SET_PDEATHSIG says when it exits. Or as one agent of its node's SHARED
    process (`batch` set: a job's job.sh, step 6), which runs in another job's allocation: its job script is the
    process `batch` (with its `batch_start`, so a later process given that pid is not taken for it), watched rather
    than its parent; `exclude` is its keeper (job.sh's background subshell, whose tree holds the node's process), never
    a checkpoint's target; a SIGTERM to its job reaches it through the marker job.sh's trap writes (`steward.term`);
    and what it has said (its agent id, its last `seq`, whether `started` went, whether it named services, the
    exit-code file found at its start) is kept beside job.sh (`steward.state`), so the node process that takes it over
    when the one serving it ends goes on as the same agent, its `seq` never reused."""

    def __init__(self, *, mailbox: str, record: str, dir: str, walltime_s: float,  # noqa: A002
                 payload: bool = False, t0: float | None = None, hb_s: float = HB_S,
                 env: Mapping[str, str] | None = None, host: str = "", parent: int | None = None,
                 clock: Callable[[], float] = time.time, t_proc: float = T_PROC,
                 later: Callable[[float, Callable[[], None]], None] = _timer,
                 early: list[tuple[str, float]] | None = None, batch: int | None = None,
                 batch_start: str | None = None, exclude: int | None = None, whole_node: bool = False,
                 interface: str | None = None) -> None:
        self.id = ""                  # its agent id, once registered
        self.mailbox, self.record, self.dir = mailbox, record, dir
        self.whole_node = bool(whole_node)   # its job holds its node alone: every GPU there is its own (#395)
        self.interface = interface   # what its job's script says its facility's workers use (`fabric_host`)
        self.walltime_s, self.payload, self.hb_s = float(walltime_s), bool(payload), float(hb_s)
        self.host = host
        self.batch, self.batch_start, self.exclude = batch, batch_start, exclude
        # the job script: its other children are the payload (the node's shared process: the job script it was handed)
        self.parent = batch if batch is not None else os.getppid() if parent is None else parent
        self.clock, self.later = clock, later
        self.early = early if early is not None else []   # a SIGTERM that came before its agent was up
        ident = job_identity(os.environ if env is None else env) or {}
        self.scheduler: str | None = ident.get("scheduler")
        self.job: str | None = ident.get("job")
        self.task: str | None = ident.get("task")
        self.cancel_id: str | None = ident.get("cancel_id")
        self.began = clock()
        # its job's end: Slurm's own where it sets it, else the job script's start (or its own) plus the walltime — a
        # little later than the scheduler's start plus the walltime, inside WALLTIME_SLACK_S (Stewards.md §2)
        self.end_time: float = ident.get("end_time") or (t0 if t0 is not None else self.began) + self.walltime_s
        self.timings: dict[str, float | None] = {"t0": t0, "t_proc": t_proc, "t_imported": None,
                                                 "t_registered": None, "t_running": None}
        self.seq = 0
        self.rc: int | None = None
        self.exited = False           # the payload's exit was claimed (it is reported, or being reported)
        self.reason: str | None = None   # the `ending` claimed: end | walltime | signal | script_exited
        self.signal: str | None = None
        self.t_signal: float | None = None
        self.by_end = False           # its own end() ran its job's cancel: the SIGTERM that follows is its own
        self.cancel: str | None = None   # what end() did: pending | sent | failed | skipped (its payload exited first)
        self.started_sent = False     # its `started` reached the exchange (an agent run again after a 403 sends none)
        self.said_services = False    # it has said, or tried to say, services: their end is then to be said too
        self.finished = False         # its terminal event went (or could not): nothing more to say
        self.telemetry_s: float | None = None   # its samples' period (counterpart.json's: `telemetry_period`), or none
        suffix = f".{self.task}" if self.task else ""
        self._exit_path = os.path.join(dir, "exit_code" + suffix)
        self._exit_before = self._signature(self._exit_path)   # a requeued run's file is not its payload's
        self._empty_since: float | None = None
        self._lock = threading.RLock()   # calls run in threads (serve); the agent's loops on the event loop
        self.state_path = os.path.join(dir, "steward.state" + suffix)   # the shared process's: what it has said
        self.term_path = os.path.join(dir, "steward.term" + suffix)     # job.sh's trap: a SIGTERM reached the job
        self.done_path = os.path.join(dir, "steward.done" + suffix)     # job.sh waits for it: its report went
        if self.shared:
            self._take_state()

    @property
    def shared(self) -> bool:
        """It runs as one agent of its node's shared process (job.sh's), not in a process of its own."""
        return self.batch is not None

    @property
    def metrics_at(self) -> tuple[str, str] | None:
        """Where its job's command may write its own numbers (`read_metrics`), as job.sh tells it (`HPCB_METRICS_FILE`):
        by its OWN job's directory and task, never by this process's environment, which is another job's where the
        node's one process serves several. None for a block's: its commands are told no file."""
        return (os.path.join(self.dir, METRICS_DIR), metrics_name(self.host, self.task)) if self.payload else None

    @property
    def services_at(self) -> tuple[str, str] | None:
        """Where its job's command may name the services it runs on this node (`read_services`), as `metrics_at`."""
        return (os.path.join(self.dir, SERVICES_DIR), metrics_name(self.host, self.task)) if self.payload else None

    # ---- what the node's shared process keeps of it, beside job.sh (a later process goes on as the same agent) -----
    def _take_state(self) -> None:
        """What an earlier node process said as this agent, this run of the job (job.sh removes the file at its start):
        its agent id, its last `seq`, whether `started` went, whether it named services, and the exit-code file found
        when it first started. None there: this is its first start."""
        try:
            with open(self.state_path) as fh:
                s = json.load(fh)
        except (OSError, ValueError):
            return
        if not isinstance(s, dict) or not isinstance(s.get("agent"), str):
            return
        self.id = s["agent"]
        self.seq = int(s.get("seq") or 0) if isinstance(s.get("seq"), int) else 0
        self.started_sent = bool(s.get("started"))
        self.said_services = bool(s.get("services"))
        before = s.get("exit_before")
        self._exit_before = (int(before[0]), int(before[1]), int(before[2])) if isinstance(before, list) and len(
            before) == 3 else None

    def keep_state(self) -> None:
        """What it has said, written whole beside job.sh (the shared process only). One that is not registered yet
        (`wait_newer_credential`) has no id: the process that takes it over registers it."""
        if not self.shared:
            return
        body = {"agent": self.id, "seq": self.seq, "started": self.started_sent, "services": self.said_services,
                "exit_before": list(self._exit_before) if self._exit_before else None}
        try:
            with open(self.state_path + ".new", "w") as fh:
                fh.write(json.dumps(body) + "\n")
            os.replace(self.state_path + ".new", self.state_path)
        except OSError as exc:
            log.warning("could not write %s: %s", self.state_path, exc)

    def script_alive(self) -> bool:
        """Its job script still runs: the shared process watches the job script it was handed; its own process, its
        parent (PR_SET_PDEATHSIG says when that exits)."""
        if self.shared:
            return pid_alive(self.batch, self.batch_start)
        return os.getppid() == self.parent

    def term_marker(self) -> float | None:
        """When job.sh's trap noted a SIGTERM to the job (the shared process only: the scheduler signals the job's own
        processes, and the node's process may be another job's): the time it wrote, else the file's own."""
        if not self.shared:
            return None
        try:
            with open(self.term_path) as fh:
                text = fh.read().strip()
            return float(text.split()[0]) if text else os.stat(self.term_path).st_mtime
        except (OSError, ValueError, IndexError):
            return None

    def mark_done(self) -> None:
        """Its report went, or could not: `steward.done` beside job.sh, which waits for it (the shared process only;
        its own process ends instead, which job.sh sees)."""
        self.finished = True
        if not self.shared:
            return
        try:
            with open(self.done_path, "w") as fh:
                fh.write(f"{self.clock()}\n")
        except OSError as exc:
            log.warning("could not write %s: %s", self.done_path, exc)

    def over(self) -> bool:
        """Nothing more it could say: its terminal event is claimed, its payload exited, or its job script is gone."""
        with self._lock:
            if self.exited or self.reason is not None:
                return True
        return not self.script_alive() or self.payload_exit()[0]

    # ---- its start ------------------------------------------------------------------------------------------------
    def registered(self, agent_id: str) -> None:
        """Registered on the exchange as `agent_id`: written to `steward.up[.<task>]` beside job.sh, which waits for
        its exit report only when that file exists (so an exchange that is down costs the job nothing: A2)."""
        now = self.clock()
        with self._lock:
            self.id = agent_id
            self.timings["t_registered"] = now
            self.keep_state()
        path = os.path.join(self.dir, "steward.up" + (f".{self.task}" if self.task else ""))
        try:
            with open(path + ".new", "w") as fh:
                fh.write(json.dumps({"agent": agent_id, "t": now}) + "\n")
            os.replace(path + ".new", path)
        except OSError as exc:
            log.warning("could not write %s: %s", path, exc)

    # ---- its events (Stewards.md §3) --------------------------------------------------------------------------------
    def _event(self, kind: str, **extra: Any) -> dict[str, Any]:
        with self._lock:
            self.seq += 1
            self.keep_state()   # the shared process: the seq kept before it is sent, so a later one never reuses it
            return {"v": 1, "kind": kind, "agent": self.id, "seq": self.seq, "t": self.clock(), "record": self.record,
                    "scheduler": self.scheduler, "job": self.job, "task": self.task, "host": self.host, **extra}

    def started(self) -> dict[str, Any]:
        with self._lock:
            if self.timings["t_running"] is None:
                self.timings["t_running"] = self.clock()
            return self._event("started", end_time=self.end_time, timings=dict(self.timings))

    def heartbeat(self) -> dict[str, Any] | None:
        """None once its exit or ending is claimed: no heartbeat follows its terminal event (decided under the
        lock, so one waiting to be sent behind the exit is dropped)."""
        with self._lock:
            if self.exited or self.reason is not None:
                return None
            return self._event("heartbeat")

    def sample_event(self, body: Mapping[str, Any]) -> dict[str, Any] | None:
        """A `sample` (the telemetry role: `NodeSampler.sample`'s numbers, with the next `seq`). None once its exit or
        ending is claimed, as a heartbeat: nothing is sampled past its terminal event."""
        with self._lock:
            if self.exited or self.reason is not None:
                return None
            return self._event("sample", **{k: v for k, v in body.items() if k in SAMPLE_FIELDS})

    def services_event(self, body: Mapping[str, Any]) -> dict[str, Any] | None:
        """The services its job's command says it runs on this node (`Advertiser`'s body, only SERVICES_FIELDS). None
        before its `started`, which is an agent's first word, and once its exit or ending is claimed."""
        with self._lock:
            if self.exited or self.reason is not None or not self.seq:
                return None
            self.said_services = True   # (`_event` keeps it, with the seq, before this is sent)
            return self._event("services", **{k: v for k, v in body.items() if k in SERVICES_FIELDS})

    def exit_event(self) -> dict[str, Any]:
        return self._event("exit", rc=self.rc)

    def ending_event(self) -> dict[str, Any]:
        return self._event("ending", reason=self.reason, signal=self.signal, t_signal=self.t_signal)

    # ---- what ends it -----------------------------------------------------------------------------------------------
    @staticmethod
    def _signature(path: str) -> tuple[int, int, int] | None:
        try:
            st = os.stat(path)
        except OSError:
            return None
        return (st.st_mtime_ns, st.st_size, st.st_ino)

    def payload_exit(self) -> tuple[bool, int | None]:
        """(exited, rc): the payload's exit code, from the `exit_code[.<task>]` job.sh writes beside itself once its
        payload ends. rc is None when the file cannot be read as a number (an empty file is still being written, for
        up to EXIT_EMPTY_S). A file already there at its start — a requeued job's earlier run — is not its payload's
        until it is written again. A steward with no payload (a block's) has none to watch."""
        if not self.payload:
            return False, None
        sig = self._signature(self._exit_path)
        if sig is None or sig == self._exit_before:
            return False, None
        try:
            with open(self._exit_path) as fh:
                text = fh.read().strip()
        except OSError:
            return True, None
        if not text:
            now = self.clock()
            if self._empty_since is None:
                self._empty_since = now
            if now - self._empty_since < EXIT_EMPTY_S:
                return False, None
            return True, None
        try:
            return True, int(text)
        except ValueError:
            return True, None

    def claim_exit(self, rc: int | None) -> bool:
        """The payload exited with `rc`: True when that is its one terminal event to report (no `ending` claimed)."""
        with self._lock:
            if self.exited or self.reason is not None:
                return False
            self.exited, self.rc = True, rc
            return True

    def claim_ending(self, sig: str, t_signal: float) -> str | None:
        """A signal came at `t_signal` (`TERM`, or `USR2`: the kernel's PR_SET_PDEATHSIG). Its reason, when it is this
        steward's one terminal event to report; None when it is not (an exit or an ending already claimed, or a USR2
        while the job script lives: someone else's signal).
        - `end`: its own end() cancelled the job;
        - `walltime`: a SIGTERM at or after its end time less WALLTIME_SLACK_S;
        - `signal`: any other SIGTERM (a user's or hpc-bridge's cancel, a block's idle release);
        - `script_exited`: the job script exited before the steward reported (it is then gone within 20 s)."""
        with self._lock:
            if self.exited or self.reason is not None:
                return None
            if sig == "USR2":
                if self.script_alive():
                    return None
                reason = "script_exited"
            elif self.by_end:
                reason = "end"
            elif t_signal >= self.end_time - WALLTIME_SLACK_S:
                reason = "walltime"
            else:
                reason = "signal"
            self.reason, self.signal, self.t_signal = reason, sig, t_signal
            return reason

    # ---- the actions --------------------------------------------------------------------------------------------
    def status(self) -> dict[str, Any]:
        now = self.clock()
        with self._lock:
            return {"agent": self.id, "record": self.record, "scheduler": self.scheduler, "job": self.job,
                    "task": self.task, "cancel_id": self.cancel_id, "host": self.host, "t": now,
                    "uptime_s": round(now - self.began, 3), "end_time": self.end_time,
                    "remaining_s": round(self.end_time - now, 3), "rc": self.rc, "ending": self.reason,
                    "cancel": self.cancel, "seq": self.seq}

    def act(self, action: Any, args: Any) -> dict[str, Any]:
        """Every call the exchange delivers: JSON in, JSON out. A steward answers `status`, `checkpoint` and `end`; any
        other action (every swarm action: run, poll, signal, reset, renew) is refused — it has no shell."""
        if not isinstance(args, dict):
            return {"refused": "arguments must be a JSON object"}
        try:
            if action == "status":
                return self.status()
            if action == "checkpoint":
                return self._checkpoint(args.get("sig"))
            if action == "end":
                return self._end()
        except (TypeError, ValueError, KeyError) as exc:
            return {"refused": f"{type(exc).__name__}: {exc}"[:300]}
        return {"refused": f"no action {action!r}: a job's steward answers status, checkpoint and end, and has no "
                           "shell"}

    def _checkpoint(self, sig: Any) -> dict[str, Any]:
        """`sig` to the payload's processes (`payload_targets`): never the job script, never this steward."""
        if not self.payload:
            return {"refused": "a block's steward has no payload of its own to signal"}
        name = sig.upper().removeprefix("SIG") if isinstance(sig, str) else ""
        if name not in CHECKPOINT_SIGNALS:
            return {"refused": f"checkpoint's signal {sig!r} is not one of {', '.join(CHECKPOINT_SIGNALS)}"}
        signum = int(getattr(signal, "SIG" + name))
        sent = []
        # never this steward or what it runs: its own process, or (the node's shared process) its job's keeper's tree;
        # nor job.sh's sampler launcher (#395: its pid beside job.sh, `samplers[.<task>].pid`) and what it runs
        me = self.exclude if self.exclude is not None else os.getpid()
        for pid in payload_targets(self.parent, signum, me, process_tree(), skip=self.launcher()):
            try:
                os.kill(pid, signum)
                sent.append(pid)
            except OSError as exc:
                log.warning("checkpoint: %s to %d: %s", name, pid, exc)
        return {"signal": name, "signalled": sent, "t": self.clock()}

    def launcher(self) -> tuple[int, ...]:
        """job.sh's sampler launcher (srun, mpiexec or pbsdsh: a direct child of the job script, #395), by the pid
        job.sh wrote beside itself; none when there is no such file."""
        try:
            with open(os.path.join(self.dir, "samplers" + (f".{self.task}" if self.task else "") + ".pid")) as fh:
                return (int(fh.read(64).split()[0]),)
        except (OSError, ValueError, IndexError):
            return ()

    def end_command(self) -> list[str] | None:
        """Its own job's cancel, and only its own (`cancel_command`): by its cancel id (an array task's own
        `<array>_<task>`) or its PBS_JOBID. None with no job."""
        return cancel_command(self.scheduler, self.cancel_id)

    def _end(self) -> dict[str, Any]:
        """It answers first; END_DELAY_S later it runs its own job's cancel. The SIGTERM that follows is its own
        (reason `end`). Refused with no job, and once the job ends on its own (its payload has exited: a cancel then
        would turn the job's COMPLETED or FAILED into CANCELLED) or is ending."""
        cmd = self.end_command()
        with self._lock:
            if cmd is None:
                return {"refused": "no job id: there is no job of its own to end"}
            if self.exited or self.payload_exit()[0]:   # reported, or written and not yet seen
                return {"refused": "its payload has exited: the job is ending on its own"}
            if self.reason is not None:
                return {"refused": f"the job is already ending ({self.reason})"}
            first = not self.by_end   # a cancel already sent (or pending) is not sent again, and stays as it is
            if first:
                self.by_end, self.cancel = True, "pending"
        if first:
            self.later(END_DELAY_S, self._cancel)
        return {"cancelling": cmd[1], "command": cmd[0], "t": self.clock()}

    def _cancel(self) -> None:
        """Its own job's cancel, run — unless, in the END_DELAY_S since its answer, its payload exited or the job began
        ending: then it is skipped (`cancel` says so), and the job ends as it would have. One that fails is not its own
        cancel: a SIGTERM after it reads as what it is."""
        cmd = self.end_command()
        if cmd is None:
            return
        with self._lock:
            if self.exited or self.reason is not None or self.payload_exit()[0]:
                self.by_end, self.cancel = False, "skipped"
                log.info("end(): %s not run: its payload exited, or the job began ending, first", " ".join(cmd))
                return
        try:
            r = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=60)
            ok = r.returncode == 0
            log.info("end(): %s exited %s %s", " ".join(cmd), r.returncode, (r.stdout + r.stderr).strip()[-300:])
        except (OSError, subprocess.TimeoutExpired) as exc:
            ok = False
            log.warning("end(): %s did not run: %s", " ".join(cmd), exc)
        with self._lock:
            self.cancel = "sent" if ok else "failed"
            if not ok:
                self.by_end = False


def die_with_parent(*, orphan_exits: bool = True) -> bool:
    """PR_SET_PDEATHSIG: the kernel sends this process SIGUSR2 when its parent — the job script — exits. Without it a
    steward still connecting outlived its job by 13 s (A2: reparented to init, the scheduler's process tracking lost
    it). The steward role's only, never the shared core's: a swarm's counterparts started over ssh would die with their
    ssh. Until its agent is up a SIGUSR2 with the parent gone just ends it (one while the parent lives is someone
    else's, and changes nothing). Exits at once when the parent is already init — unless `orphan_exits` is False (the
    sampler role: a launcher may start its task as init's child, and its other ends then still hold). Linux only,
    through ctypes; elsewhere, or with no prctl, it does nothing and answers False."""
    if not sys.platform.startswith("linux"):
        return False
    parent = os.getppid()

    def gone(_signum: int, _frame: Any) -> None:
        if os.getppid() != parent:
            os._exit(0)

    signal.signal(signal.SIGUSR2, gone)
    try:
        import ctypes

        if ctypes.CDLL(None, use_errno=True).prctl(PR_SET_PDEATHSIG, int(signal.SIGUSR2), 0, 0, 0) != 0:
            return False
    except (OSError, AttributeError):
        return False
    if os.getppid() == 1 and orphan_exits:   # the job script was gone before the call
        os._exit(0)
    return True


class CredentialWatch:
    """The exchange credential (A7): read now, then looked at every CRED_POLL_S and read again when the file is
    rewritten (a later placement refreshes it), into `headers`, which the exchange's client reads when the exchange
    refuses the one it sends (`Exchange.newer`): the new token goes, with no restart. A file others can read is refused
    (`read_credential`): never sent, and a token already held is kept. A file missing, blank (an earlier build's writer
    truncates before it writes) or unreadable at this look is "not yet": the token held is kept, and the file is looked
    at again."""

    def __init__(self, path: str, headers: dict[str, str]) -> None:
        self.path, self.headers = path, headers
        self.seen: tuple[int, int, int] | None = None
        self._lock = threading.Lock()   # a request's thread looks too
        self.check()

    def check(self) -> bool:
        """True when a new token was taken."""
        with self._lock:
            return self._check()

    def _check(self) -> bool:
        sig = Steward._signature(self.path)
        if sig is None or sig == self.seen:
            return False
        tok = read_credential(self.path)
        if tok is None:
            try:
                st = os.stat(self.path)
            except OSError:
                return False
            if st.st_mode & (stat.S_IRWXG | stat.S_IRWXO) or st.st_uid != os.getuid():
                self.seen = sig
                log.warning("the credential %s is readable by others or not this user's: refused", self.path)
            return False   # blank (being written), or not read this time: looked at again
        self.seen = sig
        if self.headers.get("Authorization") == f"Bearer {tok}":
            return False
        self.headers["Authorization"] = f"Bearer {tok}"
        return True


def _uuid(text: str) -> str:
    return str(uuid.UUID(text))


def _positive(text: str) -> float:
    v = float(text)
    if not v > 0:   # NaN too
        raise ValueError(text)
    return v


def _whole(least: int) -> Callable[[str], int]:
    """An argument that is a whole number, `least` or more."""
    def number(text: str) -> int:
        if not text.isdecimal() or int(text) < least:
            raise argparse.ArgumentTypeError(f"{text!r} is not a whole number, {least} or more")
        return int(text)

    return number


def _lenient_time(text: str) -> float | None:
    """The job script's start (`date +%s.%N`): a BSD date leaves `%N` as it is, so the seconds alone are read then;
    anything else reads as none. Never a reason not to start."""
    for t in (text, text.split(".")[0]):
        try:
            return float(t)
        except ValueError:
            continue
    return None


def parse_steward_args(argv: list[str]) -> dict[str, Any]:
    """The steward role's settings, as job.sh (or a block's worker_init) passes them after `--role steward`: ids and
    paths only, never a secret (Stewards.md §2, §7)."""
    p = argparse.ArgumentParser(prog="counterpart.py --role steward", allow_abbrev=False)
    p.add_argument("--mailbox", required=True, type=_uuid)   # the record's mailbox: every event goes there
    p.add_argument("--record", required=True)                # a label for its logs and events (never mapped by)
    p.add_argument("--dir", required=True)                   # the job's directory (a block's: counterpart/jobs/<id>)
    p.add_argument("--walltime-s", required=True, type=_positive)
    p.add_argument("--payload", action="store_true")         # there is a payload exit to watch (job.sh's)
    p.add_argument("--t0", type=_lenient_time)               # the job script's start, for the timings
    p.add_argument("--hb-s", type=_positive, default=HB_S)
    # a facility endpoint's block (hpc_bridge.stewards.snippet): the credential comes by a task on the block
    # itself, after its worker started — given, it registers only with a credential whose expiry is stated beside it,
    # and waits for one (step 6: until its job ends — `wait_newer_credential`; the value, its walltime, is kept so the
    # config sent stays the same across builds)
    p.add_argument("--cred-wait-s", type=_positive, default=None)
    # a job's job.sh (step 6): this job's steward is an agent of its node's ONE shared process — `--attach` hands the
    # node's spool this job's request, then leaves, or (none running, and `--host-ok`: the footprint rule lets this job
    # carry it) becomes that process. `--batch`: the job script's pid (job.sh's $$), which the shared process watches
    p.add_argument("--attach", action="store_true")
    p.add_argument("--batch", type=int, default=None)
    p.add_argument("--host-ok", action="store_true")
    a = p.parse_args(argv)
    if a.attach and not (a.batch and a.batch > 1):
        p.error("--attach needs --batch <the job script's pid>")
    return {"mailbox": a.mailbox, "record": a.record, "dir": a.dir, "walltime_s": a.walltime_s,
            "payload": a.payload, "t0": a.t0, "hb_s": a.hb_s, "cred_wait_s": a.cred_wait_s or 0.0,
            "attach": a.attach, "batch": a.batch, "host_ok": a.host_ok}


# ---- the steward role's shared process: one per node (Stewards.md §15) ---------------------------------------------
# A job's steward does not get a process of its own: job.sh hands its node's spool a REQUEST (`attach`), and the node's
# one shared process (the "host": the first job there whose size lets it carry it) runs an agent for each request it
# finds — each its own agent, mailbox and events, `end()` its own job's cancel only. The spool is a directory
# per node in the facility home, `nodes/<host name>/`: `agents/<job>.json` (one request per job or array task),
# `host.lock` (held by the node's process for its life: one at a time) and `host.pid` (its pid and start time, which
# job.sh's keeper reads to see that one runs). The node's process runs in the allocation of the job that started it,
# so it ends with that job (the scheduler kills what the job left); the other jobs' keepers then start the next one,
# which takes their agents over as the same agents (`Steward.keep_state`).

def node_name() -> str:
    """This node's name as the kernel says it (`uname -n`): job.sh's keeper reads the spool by `$(uname -n)` too —
    never `$HOSTNAME`, which bash keeps when it is inherited (sbatch's default --export=ALL carries the login
    node's)."""
    return os.uname().nodename


def node_spool(hostname: str | None = None, home: str | None = None) -> str | None:
    """This node's spool directory (made, 0700), or None where the node's name cannot name one. A directory that cannot
    be made this time (a full home, an NFS error) raises the OSError: that is no reason to stop looking."""
    name = hostname if hostname is not None else node_name()
    if not _NODE.match(name or ""):
        return None
    d = os.path.join(home or HOME, NODES_DIR, name)
    os.makedirs(os.path.join(d, "agents"), mode=0o700, exist_ok=True)
    return d


# job.sh sets this ("1") in its attach's environment when its job holds its nodes alone (whole nodes: PBS place=excl,
# Slurm --exclusive): its sampler then counts every GPU on the node as the job's (#395; `NodeSampler.sample`). A word
# in the environment, never a flag: an older node program ignores it (an unknown flag would stop its steward).
WHOLE_NODE_VAR = "HPCB_WHOLE_NODE"


def request_key(cancel_id: str) -> str:
    """A request's file name: the job's own cancel id (an array task's `<array>_<task>`, a PBS subjob's id), plain."""
    return re.sub(r"[^A-Za-z0-9._-]", "_", cancel_id)[:120]


def make_request(kw: Mapping[str, Any], env: Mapping[str, str], *, keeper: int) -> dict[str, Any] | None:
    """What a job's attach hands its node's process: the steward's settings (ids and paths, never a secret), its job's
    identity as the environment says it (the node's process runs in another job's), the job script it watches (`batch`,
    and its start time), its keeper (the attach's parent: job.sh's background subshell), and what job.sh says in the
    attach's environment: whether its job holds its node alone (`WHOLE_NODE_VAR`), and the network interface its
    facility's workers use (`INTERFACE_VAR`). None with no job."""
    ident = job_identity(env)
    if ident is None or not kw.get("batch"):
        return None
    return {"v": 1, "key": request_key(str(ident["cancel_id"])), "mailbox": kw["mailbox"], "record": kw["record"],
            "dir": kw["dir"], "walltime_s": kw["walltime_s"], "payload": bool(kw.get("payload")), "t0": kw.get("t0"),
            "hb_s": kw.get("hb_s", HB_S), "batch": int(kw["batch"]), "batch_start": proc_start(int(kw["batch"])),
            "keeper": keeper, "env": {k: env[k] for k in IDENTITY_VARS if env.get(k)},
            "whole_node": env.get(WHOLE_NODE_VAR) == "1", "interface": plain_interface(env.get(INTERFACE_VAR))}


def write_request(spool: str, req: Mapping[str, Any]) -> str:
    """The request written whole into the spool (a reader never finds it half written). Returns its path."""
    path = os.path.join(spool, "agents", f"{req['key']}.json")
    tmp = f"{path}.{os.getpid()}.new"
    with open(tmp, "w") as fh:
        fh.write(json.dumps(req) + "\n")
    os.replace(tmp, path)
    return path


def read_requests(spool: str) -> list[dict[str, Any]]:
    """Every request in the spool that reads as one (oldest first); a file that does not is skipped."""
    d = os.path.join(spool, "agents")
    try:
        names = sorted(n for n in os.listdir(d) if n.endswith(".json"))
    except OSError:
        return []
    out = []
    for n in names:
        try:
            with open(os.path.join(d, n)) as fh:
                r = json.load(fh)
        except (OSError, ValueError):
            continue
        if isinstance(r, dict) and r.get("v") == 1 and isinstance(r.get("batch"), int) and r.get("key") == n[:-5]:
            out.append(r)
    return out


def same_run(req: Mapping[str, Any], batch: int | None, start: str | None) -> bool:
    """Is request `req` the run whose job script is process `batch` started at `start` (its `proc_start`)? A requeued
    run on the same node may be given the old pid number (wrap-around, a container's deterministic pids): the start
    time tells the two apart."""
    return req.get("batch") == batch and req.get("batch_start") == start


def drop_request(spool: str, key: str, batch: int | None, start: str | None) -> None:
    """A request removed — only while it is still the one for that run's job script (`same_run`: a requeued run's,
    even under the old pid, is kept)."""
    path = os.path.join(spool, "agents", f"{key}.json")
    try:
        with open(path) as fh:
            if not same_run(json.load(fh), batch, start):
                return
        os.remove(path)
    except (OSError, ValueError, AttributeError):
        pass


def host_alive(spool: str) -> bool:
    """A node process runs: `host.pid`'s process is alive and still that process."""
    try:
        with open(os.path.join(spool, "host.pid")) as fh:
            f = fh.read().split()
        return pid_alive(int(f[0]), f[1] if len(f) > 1 else None)
    except (OSError, ValueError, IndexError):
        return False


NO_LOCK = -1   # `take_host`: the facility home's filesystem takes no lock — no node process can be sure to be the one


def _errname(exc: OSError) -> str:
    """An OSError said by its errno's name (ENOSPC, EIO), never its text: a path may name a home."""
    import errno

    return errno.errorcode.get(exc.errno or 0, type(exc).__name__)


def _no_flock(exc: OSError) -> bool:
    """Does `exc` say this filesystem has no flock at all (ENOSYS, EOPNOTSUPP/ENOTSUP, ENOLCK) — not that this one try
    failed (EIO, ENOSPC, EDQUOT, a stale NFS handle: the next look may well succeed)?"""
    import errno

    return exc.errno in {errno.ENOSYS, errno.EOPNOTSUPP, getattr(errno, "ENOTSUP", errno.EOPNOTSUPP), errno.ENOLCK}


def take_host(spool: str) -> int | None:
    """This process becomes the node's: `host.lock` held (flock, never waited on: one node process at a time) and
    `host.pid` written. The lock's file descriptor, kept open for the process's life. None: not this time — another
    process holds the lock, or this try failed (the lock file not made, an I/O error: said in the job's steward log,
    with its cause), and the keeper's next look tries again. NO_LOCK: the filesystem takes no lock at all (`_no_flock`)
    — then no node process starts, rather than two serving one node (fails safe)."""
    import errno
    import fcntl

    try:
        fd = os.open(os.path.join(spool, "host.lock"), os.O_RDWR | os.O_CREAT, 0o600)
    except OSError as exc:
        log.warning("the node's lock file could not be made this time (%s): tried again at the next look",
                    _errname(exc))
        return None
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        os.close(fd)
        if _no_flock(exc):
            return NO_LOCK
        if exc.errno not in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EACCES):   # (those: another holds it)
            log.warning("the node's lock could not be taken this time (%s): tried again at the next look",
                        _errname(exc))
        return None
    pid = os.getpid()
    tmp = os.path.join(spool, f"host.pid.{pid}.new")
    try:
        with open(tmp, "w") as fh:
            fh.write(f"{pid} {proc_start(pid) or ''}\n")
        os.replace(tmp, os.path.join(spool, "host.pid"))
    except OSError as exc:   # a full home: the lock let go with the descriptor, the next look tries again
        os.close(fd)
        log.warning("host.pid could not be written this time (%s): tried again at the next look",
                    _errname(exc))
        return None
    return fd


def steward_of(req: Mapping[str, Any], *, host: str, clock: Callable[[], float] = time.time,
               later: Callable[[float, Callable[[], None]], None] = _timer) -> Steward:
    """The agent a request asks the node's process for: its settings and identity from the request, its job script
    and keeper watched rather than its parent (`Steward.shared`)."""
    return Steward(mailbox=_uuid(str(req["mailbox"])), record=str(req["record"]), dir=str(req["dir"]),
                   walltime_s=float(req["walltime_s"]), payload=bool(req.get("payload")),
                   t0=_number(str(req["t0"])) if req.get("t0") is not None else None,
                   hb_s=float(req.get("hb_s") or HB_S), env=dict(req.get("env") or {}), host=host, clock=clock,
                   later=later, batch=int(req["batch"]), batch_start=req.get("batch_start"),
                   exclude=int(req["keeper"]) if isinstance(req.get("keeper"), int) else None,
                   whole_node=req.get("whole_node") is True, interface=plain_interface(req.get("interface")))


# ---- the telemetry role: what a steward samples of its node and its job (vault `Planned/Node telemetry.md`) --------
# A part of the steward's own process, never a process of its own (another ~80 MB and another registration): where
# counterpart.json names a period (`telemetry_s`, written by the install only when hpc-bridge's telemetry is on), each
# steward pushes a `sample` into its record's mailbox once a period — the node's CPU, memory and load (/proc), its job's
# cgroup (CPU and memory use, its limit, its OOM kills) and the GPUs nvidia-smi lists — as a heartbeat goes: once,
# bounded, never resent. One sampler per process (`node_sampler`): a node's shared steward process reads the node once a
# period for every job it serves. A reader that fails says `unknown`; nothing here ever raises into the steward, and
# nothing here is a reason to stay up (the loop ends with the agent).

SAMPLE_FIELDS = ("period_s", "node_cpu_pct", "load1", "ncpu", "mem_total_mb", "mem_used_mb", "job_cpu_used",
                 "job_cpus", "job_mem_mb", "job_mem_limit_mb", "job_oom_kills", "gpus", "custom", "custom_age_s",
                 "unknown")
# The node's own use — on a shared node, other users' work as well: sent only as a fallback, where the job's own cgroup
# cannot be read (its sample then names `cgroup` unknown: these are node-wide). The node's size (`ncpu`,
# `mem_total_mb`) describes nobody's work and always goes.
NODE_WIDE = ("node_cpu_pct", "load1", "mem_used_mb")
_JOB_CGROUP = re.compile(r"^job_[0-9]+$")   # Slurm's job-level cgroup: every step of the job is under it
# PBS's cgroup hook (and Torque's): a directory named by the job's id under its own parent (`pbs_jobs.service/jobid/`,
# `pbspro/`, `torque/`)
_PBS_CGROUP = re.compile(r"^[0-9]+(\[[0-9]*\])?\.[A-Za-z0-9][A-Za-z0-9.-]*$")
_PBS_PARENTS = ("jobid", "pbspro", "torque")
_UNLIMITED = 1 << 60                         # a cgroup v1 memory limit at or past this is no limit


def telemetry_period(cfg: Mapping[str, Any]) -> float | None:
    """The period counterpart.json asks the stewards to sample at (`telemetry_s`), held within TELEMETRY_MIN_S and
    TELEMETRY_MAX_S; None (no samples) when it names none, or not a positive number."""
    v = cfg.get(TELEMETRY_KEY)
    if isinstance(v, bool) or not isinstance(v, int | float) or not v > 0:
        return None
    return min(max(float(v), TELEMETRY_MIN_S), TELEMETRY_MAX_S)


def _text(path: str) -> str | None:
    try:
        with open(path) as fh:
            return fh.read(READ_MAX)
    except (OSError, UnicodeDecodeError):
        return None


def _num(path: str) -> float | None:
    text = _text(path)
    try:
        return float(text.split()[0]) if text else None
    except (ValueError, IndexError):
        return None


def _hex(path: str) -> int | None:
    """A PCI device's `vendor` or `class`: "0x10de"."""
    try:
        return int((_text(path) or "").strip(), 16)
    except ValueError:
        return None


def _keyed(path: str, key: str) -> float | None:
    """`key N` in a cgroup's flat-keyed file (cpu.stat, memory.events, memory.oom_control)."""
    for line in (_text(path) or "").splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0] == key:
            try:
                return float(parts[1])
            except ValueError:
                return None
    return None


def cpu_ids(spec: str | None) -> list[int] | None:
    """The CPUs a kernel's list names (`0-3,8,10-11`); None when it cannot be read, or names none."""
    ids: list[int] = []
    for part in (spec or "").strip().split(","):
        if not part:
            continue
        lo, _, hi = part.partition("-")
        try:
            ids += range(int(lo), int(hi or lo) + 1)
        except ValueError:
            return None
    return ids or None


def cpus_in(spec: str | None) -> int | None:
    """How many CPUs a cpuset list names (`0-3,8,10-11` → 7); None when it cannot be read."""
    return len(cpu_ids(spec) or ()) or None


def _job_level(path: str) -> str | None:
    """A cgroup path cut at its JOB's level — Slurm's `…/job_<id>` (every step of the job under it), or PBS's (and
    Torque's) directory named by the job's id under `jobid/`, `pbspro/` or `torque/` — or None: a path with no job of
    its own (`/`, `/system.slice/slurmd.service`, a `user.slice` session: shared with other work, so never read as the
    job's), one that climbs (`..`), or one that is not absolute."""
    parts = [p for p in path.strip().split("/") if p]
    if not path.startswith("/") or ".." in parts:
        return None
    idx = [i for i, p in enumerate(parts) if _JOB_CGROUP.match(p)
           or (_PBS_CGROUP.match(p) and i > 0 and (parts[i - 1] in _PBS_PARENTS or parts[i - 1].startswith("pbs")))]
    return "/" + "/".join(parts[: idx[-1] + 1]) if idx else None


def _r(v: float | None, nd: int = 1) -> float | None:
    return None if v is None else round(v, nd)


def _num_key(path: str) -> list[Any]:   # numbers compared as numbers: 1.2.10 after 1.2.9
    return [int(x) if i % 2 else x for i, x in enumerate(re.split(r"([0-9]+)", path))]


def xpu_rows(out: str) -> list[dict[str, Any]] | None:
    """`XPU_SMI_ARGS`' output as {util, mem, total: None} a device, or None where it is not one (Intel's docs, 1.2-2.4:
    a `Timestamp, DeviceId, …` header, then `time, id, util, MiB` a device; `N/A` none). Read by place, not name."""
    lines = [[c.strip().strip('"') for c in ln.split(",")] for ln in str(out or "").splitlines() if ln.strip()]
    start = next((i for i, c in enumerate(lines) if c[:2] == ["Timestamp", "DeviceId"]), None)
    if start is None:
        return None
    rows, seen = [], set()
    for c in lines[start + 1:start + 1 + GPUS_LISTED]:
        if len(c) != 4 or not c[1].isdigit() or c[1] in seen:
            return None
        seen.add(c[1])
        vals = [float(v) if re.fullmatch(r"[0-9]+(\.[0-9]+)?", v) else None for v in c[2:]]
        rows.append({"util": vals[0], "mem": vals[1], "total": None})
    return rows or None


class NodeSampler:
    """The telemetry role's sampler: standard library only, every read bounded (files at most READ_MAX; nvidia-smi
    under SAMPLE_CMD_S, and not run again for GPU_BACKOFF_S after it failed). The node's own numbers are taken once per
    half period for every agent of this process (one monitor per node); a job's CPU use is the change in its cgroup's
    CPU time since its last sample. Paths and commands are the tests' seams (`sys`: /sys, where a node's GPU devices
    are found with no nvidia-smi: `gpu_makers`, and its PCI bus: `no_gpu`; `xpu_paths`)."""

    def __init__(self, *, proc: str = "/proc", cgroup: str = "/sys/fs/cgroup",
                 popen: Callable[..., Any] = subprocess.Popen, which: Callable[[str], str | None] = shutil.which,
                 clock: Callable[[], float] = time.monotonic, me: int | None = None,
                 env: Mapping[str, str] | None = None, sys: str = "/sys",
                 xpu_paths: tuple[str, ...] = XPU_SMI_PATHS) -> None:
        self.proc, self.cgroup, self.popen, self.which, self.clock = proc, cgroup, popen, which, clock
        self.sys, self.xpu_paths = sys, xpu_paths
        self._makers: frozenset[str] | None = None   # `gpu_makers`: read once
        self.intel_cards = 0                        # ... and its Intel `card<N>` entries: a dump lists them all
        self._no_gpu: bool | None = None             # `no_gpu`: read once
        self._xpu_exe: str | None = None             # `xpu_smi`: found once ("" none)
        self._xpu_proc: tuple[Any, float, bool] | None = None   # a dump not yet read: (process, started, killed)
        self._xpu_read: tuple[float, list[dict[str, Any]] | None] | None = None   # the last read: (started, rows)
        self.me = os.getpid() if me is None else me
        self.env: Mapping[str, str] = os.environ if env is None else env   # the job's devices (`job_gpus`)
        self._lock = threading.Lock()
        self._gpu_lock = threading.Lock()
        self._node: tuple[float, dict[str, Any]] | None = None
        self._gpus: tuple[float, list[dict[str, Any]] | None, bool] | None = None
        self._gpu_off_until = 0.0
        self._smi: Any = None   # an nvidia-smi left running (a wedged GPU): no other starts until it ends
        self._used: dict[str, tuple[float, float]] = {}   # a cgroup → (our clock, its CPU seconds) at its last look
        self._stat = self._cpu_times()                     # primed: the first node sample has its CPU use

    # ---- the node ----------------------------------------------------------------------------------------------
    def _cpu_times(self) -> tuple[float, float, int] | None:
        """(busy, total) jiffies over every CPU, and how many CPUs /proc/stat lists."""
        lines = (_text(f"{self.proc}/stat") or "").splitlines()
        first = lines[0].split() if lines else []
        if len(first) < 5 or first[0] != "cpu":
            return None
        try:
            vals = [float(x) for x in first[1:9]]
        except ValueError:
            return None
        total = sum(vals)
        n = sum(1 for ln in lines[1:] if re.match(r"cpu[0-9]+\s", ln))
        return total - vals[3] - (vals[4] if len(vals) > 4 else 0.0), total, n

    def node(self, max_age: float) -> dict[str, Any]:
        """The node's CPU use since the last look (% of all its CPUs), its 1-minute load, its CPUs, and its memory
        (total and used: total less available, MB). Unread values are None."""
        with self._lock:
            now = self.clock()
            if self._node is not None and now - self._node[0] < max_age:
                return dict(self._node[1])
            cur, prev = self._cpu_times(), self._stat
            self._stat = cur
            pct = (100.0 * (cur[0] - prev[0]) / (cur[1] - prev[1])
                   if cur is not None and prev is not None and cur[1] > prev[1] else None)
            mem: dict[str, float] = {}
            for line in (_text(f"{self.proc}/meminfo") or "").splitlines():
                key, _, rest = line.partition(":")
                if key in ("MemTotal", "MemAvailable") and rest.split():
                    try:
                        mem[key] = float(rest.split()[0]) / 1024.0   # kB → MB
                    except ValueError:
                        pass
            total, avail = mem.get("MemTotal"), mem.get("MemAvailable")
            out = {"node_cpu_pct": _r(pct), "load1": _r(_num(f"{self.proc}/loadavg"), 2),
                   "ncpu": cur[2] if cur is not None and cur[2] else None, "mem_total_mb": _r(total, 0),
                   "mem_used_mb": _r(total - avail, 0) if total is not None and avail is not None else None}
            self._node = (now, out)
            return dict(out)

    # ---- the job's cgroup ----------------------------------------------------------------------------------------
    def job_cgroup(self, pid: int | None) -> tuple[str, dict[str, str]] | None:
        """The cgroup of the job whose process is `pid`, from /proc/<pid>/cgroup: ("v2", {"": dir}) or ("v1",
        {"memory", "cpuacct", "cpuset": dir}) — each at its job's level (`_job_level`); a controller whose path has no
        job of its own is left out (on v1, cpuacct at `/`: shared, never the job's). None when nothing of the job's
        own can be read: its numbers are then unknown, as are its GPUs."""
        if not pid:
            return None
        v2: str | None = None
        v1: dict[str, str] = {}
        for line in (_text(f"{self.proc}/{int(pid)}/cgroup") or "").splitlines():
            parts = line.split(":", 2)
            if len(parts) != 3 or (path := _job_level(parts[2])) is None:
                continue
            if parts[1] == "":
                v2 = path
            for ctl in parts[1].split(","):
                if ctl in ("memory", "cpuacct", "cpuset"):
                    v1[ctl] = os.path.join(self.cgroup, parts[1], path.lstrip("/"))
        if v1:
            return "v1", v1
        if v2 is not None:
            return "v2", {"": os.path.join(self.cgroup, v2.lstrip("/"))}
        return None

    def job(self, pid: int | None) -> tuple[dict[str, Any], bool, bool]:
        """The job's cgroup: CPUs in use (cores busy since its last look), its CPUs (its cpuset, else its CPU quota),
        memory in use and its limit (MB; no limit: None), and its OOM kills. And whether any of it was read, and
        whether its CPU time was (a first look reads it, with no CPUs in use to say yet)."""
        out: dict[str, Any] = {"job_cpu_used": None, "job_cpus": None, "job_mem_mb": None, "job_mem_limit_mb": None,
                               "job_oom_kills": None}
        cg = self.job_cgroup(pid)
        if cg is None:
            return out, False, False
        kind, d = cg
        if kind == "v2":
            base = d[""]
            usec = _keyed(f"{base}/cpu.stat", "usage_usec")
            used = None if usec is None else usec / 1e6
            mem = _num(f"{base}/memory.current")
            lim_text = (_text(f"{base}/memory.max") or "").strip()
            lim = None if lim_text in ("", "max") else _num(f"{base}/memory.max")
            oom = _keyed(f"{base}/memory.events", "oom_kill")
            cpus = cpus_in(_text(f"{base}/cpuset.cpus.effective"))
            if cpus is None:
                quota = (_text(f"{base}/cpu.max") or "").split()
                if len(quota) == 2 and quota[0] != "max":
                    try:
                        cpus = max(1, round(float(quota[0]) / float(quota[1])))
                    except (ValueError, ZeroDivisionError):
                        cpus = None
            key = base
        else:
            ns = _num(f"{d.get('cpuacct', '')}/cpuacct.usage") if "cpuacct" in d else None
            used = None if ns is None else ns / 1e9
            mem = _num(f"{d['memory']}/memory.usage_in_bytes") if "memory" in d else None
            lim = _num(f"{d['memory']}/memory.limit_in_bytes") if "memory" in d else None
            lim = None if lim is None or lim >= _UNLIMITED else lim
            oom = _keyed(f"{d['memory']}/memory.oom_control", "oom_kill") if "memory" in d else None
            cpus = cpus_in(_text(f"{d['cpuset']}/cpuset.cpus")) if "cpuset" in d else None
            key = d.get("cpuacct") or d.get("memory") or ""
        if used is not None:
            with self._lock:
                now = self.clock()
                prev = self._used.get(key)
                self._used[key] = (now, used)
                for k in [k for k, (t, _u) in self._used.items() if now - t > TELEMETRY_MAX_S * 2]:
                    del self._used[k]   # a job no longer sampled
            if prev is not None and now > prev[0] and used >= prev[1]:
                out["job_cpu_used"] = round((used - prev[1]) / (now - prev[0]), 2)
        out.update(job_cpus=cpus, job_mem_mb=_r(None if mem is None else mem / 1048576.0, 0),
                   job_mem_limit_mb=_r(None if lim is None else lim / 1048576.0, 0),
                   job_oom_kills=None if oom is None else int(oom))
        return out, any(v is not None for v in (used, mem, oom, cpus)), used is not None

    # ---- the GPUs ----------------------------------------------------------------------------------------------
    def gpu_makers(self) -> frozenset[str]:
        """This node's GPU makers, whatever reads them: of each DRM device (`card<N>` or `renderD<N>` under
        /sys/class/drm, at most DRM_ENTRIES_MAX looked at) whose PCI vendor is a GPU maker's (GPU_VENDORS) — a BMC's
        display (ASPEED, Matrox) is none. Read once (devices do not come and go under a job); none when /sys cannot be
        read (nothing seen, nothing said)."""
        if self._makers is not None:
            return self._makers
        found: set[str] = set()
        cards = 0
        base = os.path.join(self.sys, "class", "drm")
        try:
            names = sorted(n for n in os.listdir(base) if _DRM_DEVICE.match(n))[:DRM_ENTRIES_MAX]
        except OSError:
            names = []
        for name in names:
            vendor = _hex(os.path.join(base, name, "device", "vendor"))
            if vendor in GPU_VENDORS:
                found.add(GPU_VENDORS[vendor])
                if GPU_VENDORS[vendor] == "intel" and name.startswith("card"):
                    cards += 1
        self._makers, self.intel_cards = frozenset(found), cards
        return self._makers

    def gpu_devices(self) -> bool:
        return bool(self.gpu_makers())

    def no_gpu(self) -> bool:
        """Whether this node's PCI bus shows that it has no GPU: every device's vendor and class read, and none a GPU
        maker's (GPU_VENDORS) display controller (0x03) or processing accelerator (0x12), nor anything of NVIDIA's (its
        NVSwitch: the GPUs beside it may have left the bus). Asked only where nvidia-smi
        is there and does not answer: a site's one image puts it on its CPU nodes too. Any doubt is False: a bus
        unreadable, empty or past PCI_DEVICES_MAX, one device unread. Never the DRM devices' word (`gpu_makers`): a
        headless NVIDIA node may have none. Read once."""
        if self._no_gpu is None:
            base = os.path.join(self.sys, "bus", "pci", "devices")
            try:
                names = os.listdir(base)
            except OSError:
                names = []
            none = 0 < len(names) <= PCI_DEVICES_MAX
            for name in names if none else ():
                vendor, cls = (_hex(os.path.join(base, name, f)) for f in ("vendor", "class"))
                if vendor in (None, NVIDIA) or cls is None or (vendor in GPU_VENDORS and cls >> 16 in (0x03, 0x12)):
                    none = False
                    break
            self._no_gpu = none
        return self._no_gpu

    def xpu_smi(self) -> str | None:
        """xpu-smi: the PATH's, else the newest executable `xpu_paths` match; found once a process."""
        if self._xpu_exe is None:
            exe = self.which("xpu-smi") or max(
                (p for pat in self.xpu_paths for p in itertools.islice(glob.iglob(pat), XPU_SMI_FOUND_MAX)
                 if os.access(p, os.X_OK)), key=_num_key, default="")
            self._xpu_exe = exe
        return self._xpu_exe or None

    def _xpu(self, exe: str, now: float, fresh_s: float) -> tuple[list[dict[str, Any]] | None, bool]:
        """Intel's GPUs by a dump never waited on (it takes ~6 s): each read starts one where none runs, and reads the
        one a read before started once it has ended, counted `fresh_s` from its start. One that fails, lists fewer
        GPUs than the node's Intel cards, reads a GPU's utilisation N/A, or runs past XPU_SMI_S (killed, then kept
        while it lives: none other starts) is unknown, and none starts for GPU_BACKOFF_S. Its rows have no index:
        `sample` asks it only with `whole_node`; `gpus`, only where Intel is the node's one GPU maker."""
        if self._xpu_proc is not None:
            p, started, killed = self._xpu_proc
            try:
                rc = p.poll()
            except (OSError, ValueError):
                rc = None
            rows, settled = None, rc is not None   # settled: it ended, or is killed now
            if rc is None and not killed and now - started > XPU_SMI_S:
                try:
                    p.kill()
                except (OSError, ValueError):
                    pass
                self._xpu_proc, settled = (p, started, True), True
            elif rc is not None:
                self._xpu_proc = None
                try:   # it has exited: all it wrote is in its pipe (a killed one's is never read)
                    rows = xpu_rows(p.communicate(timeout=1.0)[0]) if rc == 0 and not killed else None
                except (OSError, ValueError, subprocess.SubprocessError):
                    pass
                with contextlib.suppress(OSError, ValueError, AttributeError):
                    p.stdout.close()
            if settled:
                ok = rows is not None and len(rows) >= self.intel_cards and all(r["util"] is not None for r in rows)
                self._xpu_read = (started, rows if ok else None)
                if not ok:
                    self._gpu_off_until = now + GPU_BACKOFF_S
        if self._xpu_proc is None and now >= self._gpu_off_until:
            env = {k: v for k, v in os.environ.items() if k != "ZE_AFFINITY_MASK"}   # a rank's view: not ours
            try:
                self._xpu_proc = (self.popen([exe, *XPU_SMI_ARGS], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                             stderr=subprocess.DEVNULL, text=True, env=env), now, False)
            except (OSError, ValueError, subprocess.SubprocessError):
                self._gpu_off_until = now + GPU_BACKOFF_S
        got = self._xpu_read
        return (got[1], False) if got and got[1] is not None and now - got[0] <= fresh_s else (None, True)

    def gpus(self, max_age: float) -> tuple[list[dict[str, Any]] | None, bool]:
        """(the GPUs nvidia-smi lists — utilisation %, memory used and total MB, each None when it says N/A — or None
        where there is no nvidia-smi, and whether that read is unknown: nvidia-smi failed, ran past SAMPLE_CMD_S, or
        is in its GPU_BACKOFF_S after that, or another sample's nvidia-smi is still running — or there is no
        nvidia-smi on a node that has GPUs all the same (`gpu_devices`), which is unknown, never "no GPUs" — Intel's
        read by xpu-smi where found (`_xpu`, fresh for two periods: `max_age` is half of one). An nvidia-smi that does
        not answer on a node whose PCI bus shows no GPU (`no_gpu`) is no GPUs, nothing unknown; its rows, where it
        lists any, are believed over the bus.

        The lock is never waited on: a probe still running (an nvidia-smi on a wedged GPU, in uninterruptible sleep,
        can outlive every bound) makes every later read `unknown` at once, so no sample piles up behind it."""
        if not self._gpu_lock.acquire(blocking=False):
            return None, not self.no_gpu()
        try:
            now = self.clock()
            if self._gpus is not None and now - self._gpus[0] < max_age:
                return self._gpus[1], self._gpus[2]
            exe = self.which("nvidia-smi")
            got: tuple[list[dict[str, Any]] | None, bool]
            if exe is None:
                xpu = self.xpu_smi() if self.gpu_makers() == {"intel"} else None   # another maker's: unread
                got = self._xpu(xpu, now, 4.0 * max_age) if xpu else (None, self.gpu_devices())
            elif now < self._gpu_off_until or self._still_running():
                got = (None, not self.no_gpu())
            else:
                got = self._nvidia_smi(exe)
                if got[1]:   # failed or ran past its bound: not run again for a while
                    self._gpu_off_until = self.clock() + GPU_BACKOFF_S
                    got = (None, not self.no_gpu())
                elif got[0]:
                    self._no_gpu = False   # it has GPUs, on the bus or not: a later failure is unknown
            self._gpus = (now, *got)
            return got
        finally:
            self._gpu_lock.release()

    def _still_running(self) -> bool:
        """An nvidia-smi abandoned earlier is still there (`poll`, which never waits). While it is, no other starts:
        on a wedged GPU each would hang the same way — a process and an open pipe more every back-off, for good. Once
        it has ended, its pipe is closed and it is let go."""
        p = self._smi
        if p is None:
            return False
        try:
            if p.poll() is None:
                return True
        except (OSError, ValueError):
            return True
        self._smi = None
        try:
            if p.stdout is not None:
                p.stdout.close()
        except (OSError, ValueError, AttributeError):
            pass
        return False

    def _nvidia_smi(self, exe: str) -> tuple[list[dict[str, Any]] | None, bool]:
        """nvidia-smi, every wait ON it bounded: its output within SAMPLE_CMD_S, else it is killed and given 1 s more —
        and then, still there, kept (`_smi`) but never waited on: a process in uninterruptible sleep does not die of a
        kill, and while it lives no other nvidia-smi starts (`_still_running`). (Its spawn, and `which`, are not
        bounded; a sample's thread lost in one is one of at most SAMPLE_THREADS.)"""
        try:
            p = self.popen([exe, "--query-gpu=index,uuid,utilization.gpu,memory.used,memory.total",
                            "--format=csv,noheader,nounits"], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                           stderr=subprocess.DEVNULL, text=True)
        except (OSError, ValueError, subprocess.SubprocessError):
            return None, True
        try:
            out, _err = p.communicate(timeout=SAMPLE_CMD_S)
        except subprocess.TimeoutExpired:
            try:
                p.kill()
                p.communicate(timeout=1.0)
            except (OSError, ValueError, subprocess.SubprocessError):
                self._smi = p   # still there: kept, never waited on; no other starts while it lives
            return None, True
        except (OSError, ValueError, subprocess.SubprocessError):
            return None, True
        if p.returncode != 0:
            return None, True

        def val(s: str) -> float | None:
            try:
                return float(s.strip())
            except ValueError:   # "[N/A]", "[Not Supported]"
                return None

        rows = []   # each GPU's index and UUID kept to tell the job's own (`job_gpus`), never sent
        for line in str(out or "").splitlines()[:GPUS_LISTED]:
            cells = line.split(",")
            if len(cells) == 5:
                rows.append({"index": cells[0].strip(), "uuid": cells[1].strip(), "util": val(cells[2]),
                             "mem": val(cells[3]), "total": val(cells[4])})
        return rows, False

    # ---- one sample --------------------------------------------------------------------------------------------
    def sample(self, pid: int | None, period: float, whole_node: bool = False) -> dict[str, Any]:
        """One sample's numbers for the job whose script is `pid`: the node's (shared for half a period across this
        process's agents), the job's cgroup, and its GPUs — the GPUs nvidia-smi lists are those THIS process's
        cgroup may see, so they are the job's only when the job's cgroup is this process's own (a node's shared
        process serving another job's steward sees the job's that carries it: `gpu` is then unknown) — or, with
        `whole_node` (its job holds the node alone: no other job's process runs there, #395), every GPU nvidia-smi
        lists, whatever its cgroup and whatever the scheduler named. `unknown` names what could not be read (`node`,
        `cgroup`, `cpu` — its cgroup read, its CPU time not: on cgroup v1 a site may count that in its daemon's own
        cgroup, shared by every job — `gpu` — a node with GPUs that nvidia-smi does not read, `gpu_devices`, included,
        never one whose PCI bus shows none, `no_gpu`). The node's own use
        (NODE_WIDE: on a shared node, other users' work too) goes only where the job's cgroup could not be read —
        node-wide numbers in its place, said by `cgroup` in `unknown`. Never raises."""
        unknown: list[str] = []
        try:
            node = self.node(period / 2)
        except Exception:  # noqa: BLE001 - a reader that failed is unknown, never the steward's end
            node = {}
        if node.get("node_cpu_pct") is None and node.get("mem_total_mb") is None:
            unknown.append("node")
        try:
            job, read, cpu_read = self.job(pid)
        except Exception:  # noqa: BLE001
            job, read, cpu_read = {}, False, False
        if not read:
            unknown.append("cgroup")
        else:   # the job's own numbers were read: nothing of the rest of the node's use is sent
            node = {k: v for k, v in node.items() if k not in NODE_WIDE}
            if not cpu_read:
                unknown.append("cpu")
        gpus: list[dict[str, Any]] | None = None
        try:
            mine, theirs = self.job_cgroup(self.me), self.job_cgroup(pid)
            if whole_node:   # the node is the job's alone: what nvidia-smi lists is its own (none listed: none)
                gpus, gpu_unknown = self.gpus(period / 2)
            elif mine is not None and mine == theirs and self.which("nvidia-smi") is not None:
                listed, gpu_unknown = self.gpus(period / 2)
                if listed is not None and not gpu_unknown:
                    gpus, gpu_unknown = self.job_gpus(listed)
            else:   # another job's view, or GPUs no scheduler's list names (xpu-smi's own ids: no dump started):
                # unknown, if the node has any
                gpu_unknown = self.gpu_devices() or (self.which("nvidia-smi") is not None and not self.no_gpu())
        except Exception:  # noqa: BLE001
            gpus, gpu_unknown = None, True
        if gpu_unknown:
            unknown.append("gpu")
        sent = None if gpus is None else [{k: g.get(k) for k in ("util", "mem", "total")} for g in gpus[:GPUS_MAX]]
        return {"period_s": period, **node, **job, "gpus": sent, "unknown": unknown}

    def job_gpus(self, rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]] | None, bool]:
        """The job's OWN GPUs among nvidia-smi's rows, and whether that is unknown — sent only where ownership is
        certain, never a GPU that may be another job's (where a site does not constrain devices, nvidia-smi lists
        every GPU of the node). By the devices the scheduler gave the job (`gpus_given`): `CUDA_VISIBLE_DEVICES`, else
        `SLURM_JOB_GPUS` (indices or UUIDs, as nvidia-smi's `index` and `uuid` name them; an empty list: it holds
        none — no GPUs, nothing unknown). A name no row answers to (a MIG device, another numbering) tells nothing. No
        list, or none to trust: (None, unknown) — nothing is inferred from the job's CPUs (round 3: on cgroup v2 with
        cores unconstrained, its cpuset is the parent's, every CPU). The environment is this process's — the job's
        whose cgroup it shares, the only one whose GPUs are ever read (`sample`)."""
        names = gpus_given(self.env, ("CUDA_VISIBLE_DEVICES", "SLURM_JOB_GPUS"))
        if not names:
            return None, names is None
        picked = [r for r in rows if r.get("index") in names or r.get("uuid") in names]
        return (None, True) if len(picked) != len(set(names)) else (picked, False)


_SAMPLER: list[NodeSampler] = []
_SAMPLER_LOCK = threading.Lock()
SAMPLE_THREADS = 2   # sample threads of a process at once, at most: one stuck (a wedged reader) never makes more
_SAMPLE_SLOTS = threading.BoundedSemaphore(SAMPLE_THREADS)


def node_sampler() -> NodeSampler:
    """This process's one sampler (one monitor per node: a node's shared steward process serves every job there)."""
    with _SAMPLER_LOCK:
        if not _SAMPLER:
            _SAMPLER.append(NodeSampler())
        return _SAMPLER[0]


class Sampled(Protocol):
    """What a sample needs of whoever asks (a `Steward`, a swarm's `Node`, a `JobNode`): whose cgroup is its job's
    (`parent`), whether its job holds its node whole (`whole_node`: every GPU there is its own), and where its job's own
    numbers are, if it was told a file for them (`metrics_at`: the directory, the file's name)."""

    @property
    def parent(self) -> int | None: ...

    @property
    def whole_node(self) -> bool: ...

    @property
    def metrics_at(self) -> tuple[str, str] | None: ...


class SampleRounds:
    """One sampling ROUND for every steward of this process that asks at once (the readiness review's L4: an array's
    tasks packed onto one node, each its own agent of the node's shared process, all waking on the same tick — two
    sample threads a process lost 28 of 32 of them). The agents' loops share the process's ticks (`until_tick`), so
    they ask together; the first ask starts one thread (one of the process's SAMPLE_THREADS slots) that takes every
    ask waiting — and every ask that comes while it works, in its next pass — reading the node once (its numbers kept
    for half a period) and each job's own cgroup, then hands each its sample. A thread stuck in a read for SAMPLE_S
    (a wedged GPU) no longer counts: the next ask starts another, while a slot is free; none free, unknown at once."""

    def __init__(self, sampler: NodeSampler) -> None:
        self.sampler = sampler
        self._lock = threading.Lock()
        self._pending: list[tuple[Sampled, float, Callable[[dict[str, Any]], None]]] = []
        self._fresh: dict[object, float] = {}   # each serving thread → until when its current read counts as live

    def serving(self) -> int:
        """How many threads hold one of the process's SAMPLE_THREADS slots for these rounds now (a thread that gave
        its slot back is only returning: it samples nothing more)."""
        with self._lock:
            return len(self._fresh)

    def ask(self, st: Sampled, period: float, deliver: Callable[[dict[str, Any]], None]) -> bool:
        """`st`'s sample joins the round being taken, or starts one; `deliver` gets it (on that thread). False — no
        thread could take it (every slot held by a stuck one): unknown at once."""
        entry = (st, period, deliver)
        with self._lock:
            self._pending.append(entry)
            now = time.monotonic()
            if any(until > now for until in self._fresh.values()):
                return True   # a thread at work takes it in its next pass
            if not _SAMPLE_SLOTS.acquire(blocking=False):
                self._pending.remove(entry)
                return False
            me = object()
            self._fresh[me] = now + SAMPLE_S
        try:
            threading.Thread(target=self._serve, args=(me,), name="hpcb-sample", daemon=True).start()
        except RuntimeError:
            with self._lock:
                self._fresh.pop(me, None)
                if entry in self._pending:
                    self._pending.remove(entry)
            _SAMPLE_SLOTS.release()
            return False
        return True

    def _serve(self, me: object) -> None:
        while True:
            with self._lock:
                if not self._pending:   # nothing more: this thread ends, its slot free
                    self._fresh.pop(me, None)
                    _SAMPLE_SLOTS.release()
                    return
                batch, self._pending = self._pending, []
            for st, period, deliver in batch:
                with self._lock:
                    self._fresh[me] = time.monotonic() + SAMPLE_S
                try:
                    got = self.sampler.sample(st.parent, period, getattr(st, "whole_node", False) is True)
                except BaseException:  # noqa: BLE001 - telemetry never ends a steward
                    got = {"period_s": period, "unknown": ["sample"]}
                try:
                    deliver(got)
                except Exception:  # noqa: BLE001 - its asker gone (its loop closed): nobody waits for it
                    pass


_ROUNDS_LOCK = threading.Lock()


def rounds_of(sampler: NodeSampler) -> SampleRounds:
    """`sampler`'s rounds (one per sampler: the process's one, `node_sampler`)."""
    with _ROUNDS_LOCK:
        got = getattr(sampler, "_rounds", None)
        if got is None:
            got = SampleRounds(sampler)
            sampler._rounds = got   # type: ignore[attr-defined]
        return got


async def sampled(sampler: NodeSampler, st: Sampled, period: float) -> dict[str, Any]:
    """One sample for steward `st`'s job, bounded by SAMPLE_S: one that failed or ran past it says `unknown`
    (`sample`), never the steward's end. It is taken in its sampler's round (`SampleRounds`: every steward of the
    process asking at once, one thread, the node read once) on a DAEMON thread, never the event loop's default
    executor — which the steward's calls (`serve`: status, end) and its exchange client's name lookups need — and at
    most SAMPLE_THREADS such threads run at once (none free: unknown at once), so a reader stuck for good (a wedged
    GPU) costs one thread and holds nothing else up, and never keeps the process from exiting."""
    unknown = {"period_s": period, "unknown": ["sample"]}
    loop = asyncio.get_running_loop()
    fut: asyncio.Future[dict[str, Any]] = loop.create_future()

    def done(r: dict[str, Any]) -> None:
        if not fut.done():
            fut.set_result(r)

    def deliver(r: dict[str, Any]) -> None:
        try:
            loop.call_soon_threadsafe(done, r)
        except RuntimeError:   # the loop has closed: nobody waits for it
            pass

    if not rounds_of(sampler).ask(st, period, deliver):
        return unknown
    try:
        return await asyncio.wait_for(asyncio.shield(fut), SAMPLE_S)
    except Exception:  # noqa: BLE001 - past its bound: unknown; the thread finishes (or not) on its own
        return unknown


# ---- a small file a job leaves for its node's program, and the numbers a job writes itself ----
# The job's own processes write these files, on a filesystem that may hang: a file is checked before a byte of it is
# read, its text is never logged, and its reads run on threads of their own — none of a sample's, never the event loop.

ABSENT, BAD = "absent", "bad"   # `read_drop_in`'s other two answers


def read_drop_in(directory: str, name: str, cap: int) -> tuple[bytes, float] | str:
    """The small file `name` a job left in `directory`: its bytes and when it was last written (its mtime). ABSENT: no
    such file, or no such directory. BAD: something is there that is not read — the directory or the file is a link, or
    another user's; it is no plain file (a FIFO, a device, a directory); it is over `cap` bytes; or it cannot be opened.
    It may block where its filesystem does: `DropIns` bounds it."""
    if not name or name in (".", "..") or "/" in name or "\0" in name:
        return BAD
    dirfd = fd = -1
    try:
        dirfd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        d = os.fstat(dirfd)
        if not stat.S_ISDIR(d.st_mode) or d.st_uid != os.getuid():
            return BAD
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dirfd)   # (a FIFO's open never waits)
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_uid != os.getuid() or st.st_size > cap:
            return BAD
        data = os.read(fd, cap + 1)
        return BAD if len(data) > cap else (data, st.st_mtime)   # (it may have grown since)
    except FileNotFoundError:
        return ABSENT
    except OSError:
        return BAD
    finally:
        for f in (fd, dirfd):
            if f >= 0:
                with contextlib.suppress(OSError):
                    os.close(f)


class DropIns:
    """The bounded reader of those files, one for the process (`_DROP_INS`): at most DROP_IN_THREADS daemon threads,
    which end once nothing waits, and one read of a path at a time. A read is waited for DROP_IN_S at most. One that
    takes longer holds its own thread and nothing else: its path is refused while it lasts and for DROP_IN_BACKOFF_S
    after, and every other path is still read while a thread is free. When every thread is held so, each ask is refused
    at once: no job's file is read until one comes back, and everything else a sample says goes as before. An asker
    that is cancelled (its agent's run is over) says nothing of the read under way: only the read's own time does."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self.clock = clock
        self._lock = threading.Lock()
        self._waiting: deque[tuple[str, Callable[[], Any], Callable[[Any], None]]] = deque()
        self._reading: dict[str, float] = {}  # each path being read → from when on that takes too long
        self._until: dict[str, float] = {}    # each path whose read took too long → when it may be read again
        self._threads = 0

    def _ask(self, path: str, read: Callable[[], Any], deliver: Callable[[Any], None]) -> bool:
        """`read` runs on one of the threads and `deliver` gets its answer there. False: refused."""
        with self._lock:
            now = self.clock()
            self._until = {p: t for p, t in self._until.items() if t > now}
            if (path in self._until or path in self._reading or any(path == w[0] for w in self._waiting)
                    or sum(late <= now for late in self._reading.values()) >= DROP_IN_THREADS):
                return False
            self._waiting.append((path, read, deliver))
            if self._threads < DROP_IN_THREADS:
                try:
                    threading.Thread(target=self._serve, name="hpcb-drop-in", daemon=True).start()
                    self._threads += 1
                except RuntimeError:   # no thread to be had: another one takes it, if any runs
                    if not self._threads:
                        self._waiting.pop()
                        return False
            return True

    def _serve(self) -> None:
        while True:
            with self._lock:
                if not self._waiting:
                    self._threads -= 1
                    return
                path, read, deliver = self._waiting.popleft()
                self._reading[path] = self.clock() + DROP_IN_S
            try:
                got = read()
            except BaseException:  # noqa: BLE001 - a job's file never ends its node's program
                got = None
            with self._lock:
                now = self.clock()
                if self._reading.pop(path) <= now:
                    self._until[path] = now + DROP_IN_BACKOFF_S
            deliver(got)

    def _give_up(self, path: str, late: bool) -> None:
        """Nobody waits for `path`'s read any more. Still queued, it is not made. Being made, it takes too long if its
        asker has waited its whole bound (`late`)."""
        with self._lock:
            if late and path in self._reading:
                self._reading[path] = self.clock()
            self._waiting = deque(w for w in self._waiting if w[0] != path)

    async def get(self, path: str, read: Callable[[], Any]) -> Any:
        """What `read` (a read of `path`) answers; None when it is refused, fails, or takes longer than DROP_IN_S."""
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Any] = loop.create_future()

        def deliver(got: Any) -> None:
            with contextlib.suppress(RuntimeError):   # the loop has closed: nobody waits for it
                loop.call_soon_threadsafe(lambda: None if fut.done() else fut.set_result(got))

        if not self._ask(path, read, deliver):
            return None
        try:
            return await asyncio.wait_for(fut, DROP_IN_S)
        except asyncio.TimeoutError:  # noqa: UP041 - the node's Python may be 3.10
            self._give_up(path, late=True)
            return None
        except asyncio.CancelledError:
            if fut.cancelled():   # (else it had been answered: what waits for this path by now is another asker's)
                self._give_up(path, late=False)
            raise


_DROP_INS = DropIns()
_SERVICE_INS = DropIns()   # the services files', on threads of their own: neither can hold up the other's


def metrics_name(host: str, task: str | None) -> str:
    """The metrics file of a job's node `host` (its `uname -n`), and of its array task: as job.sh names it (and the
    services file, in a directory of its own)."""
    return f"{host}{'.' + task if task else ''}.json"


def clean_metrics(raw: Any) -> tuple[dict[str, float], bool]:
    """The metrics of a job's file that a sample carries, and whether some of it was no use: a flat object of at most
    METRICS_MAX names (`_METRIC`) and finite numbers, negative too, at most METRICS_BYTES as JSON. An entry that is
    none (a bad name, a bool, NaN, a text that is no number) is left out and the others kept; one that is no such
    object, or is over a cap, leaves nothing. (telemetry.clean_metrics: hpc-bridge's own check, the same rule.)"""
    if not isinstance(raw, dict) or not 0 < len(raw) <= METRICS_MAX:
        return {}, True
    kept: dict[str, float] = {}
    for k, v in raw.items():
        if not isinstance(k, str) or not _METRIC.fullmatch(k) or isinstance(v, bool):
            continue
        try:
            fv = float(v)
        except (TypeError, ValueError, OverflowError):   # (OverflowError: an integer of thousands of digits)
            continue
        if math.isfinite(fv):
            kept[k] = fv
    if len(json.dumps(kept)) > METRICS_BYTES:
        return {}, True
    return kept, len(kept) < len(raw)


def read_metrics(directory: str, name: str) -> dict[str, Any]:
    """What a sample says of the numbers its job wrote itself in `directory`/`name`: `custom` (`clean_metrics`) and
    `custom_age_s`, how long ago the file was written by this node's clock — a file an earlier run left in the same
    directory is read like any other, and its age is what tells. No file: nothing. One that cannot be used, or some of
    it: `custom` in `unknown`. One caught half written (empty, or not whole JSON) is read once more, DROP_IN_AGAIN_S
    later: a writer that does not write another file and rename it."""
    for again in (True, False):
        got = read_drop_in(directory, name, METRICS_FILE_MAX)
        if got == ABSENT:
            return {}
        if not isinstance(got, str):
            data, written = got
            try:
                kept, dropped = clean_metrics(json.loads(data))
            except (ValueError, RecursionError):   # (RecursionError: lists nested thousands deep)
                pass
            else:
                age = round(max(0.0, time.time() - written), 1)
                return {**({"custom": kept, "custom_age_s": age} if kept else {}),
                        **({"unknown": ["custom"]} if dropped else {})}
        if again:
            time.sleep(DROP_IN_AGAIN_S)
    return {"unknown": ["custom"]}


async def sliced_metrics(node: Node) -> dict[str, Any]:
    """What a sample says of the numbers each slice's commands wrote, each slice in its own file (`read_metrics`):
    `custom_slices`, a row for each slice that has any. `custom` in `unknown`: one's could not be read or was no use,
    in part or whole, or did not fit (CUSTOM_SLICES_BYTES)."""
    files = [node.metrics_of(s.index) for s in node.slices]
    read = await asyncio.gather(*(_DROP_INS.get(os.path.join(*at), functools.partial(read_metrics, *at))
                                  for at in files))
    rows: list[dict[str, Any]] = []
    unknown, left = False, CUSTOM_SLICES_BYTES - len("[]")
    for s, own in zip(node.slices, read, strict=True):
        unknown = unknown or own is None or "unknown" in own
        if own and "custom" in own:
            row = {"slice": s.index, "custom": own["custom"], "custom_age_s": own["custom_age_s"]}
            left -= len(json.dumps(row)) + (len(", ") if rows else 0)
            if left < 0:
                unknown = True
                break
            rows.append(row)
    return {**({"custom_slices": rows} if rows else {}), **({"unknown": ["custom"]} if unknown else {})}


async def sampled_whole(sampler: NodeSampler, st: Sampled, period: float) -> dict[str, Any]:
    """`sampled`, and beside it the numbers `st`'s job wrote itself (`read_metrics`; of a node cut into slices, each
    slice's: `sliced_metrics`): the two at once, each within its own bound, so a filesystem that hangs costs `custom`
    (unknown) and at most DROP_IN_S, never the other numbers."""
    at = st.metrics_at
    if at is None:   # its job was told no file
        return await sampled(sampler, st, period)
    body, own = await asyncio.gather(sampled(sampler, st, period),
                                     sliced_metrics(st) if isinstance(st, Node) and st.sliced
                                     else _DROP_INS.get(os.path.join(*at), lambda: read_metrics(*at)))
    own = {"unknown": ["custom"]} if own is None else own
    return {**body, **own, "unknown": [*body.get("unknown", []), *own.get("unknown", [])]}


_PHASE = random.random() * 3600.0   # this process's tick phase: its agents sample together, other nodes' at other times


def until_tick(period: float, now: float | None = None) -> float:
    """Seconds to this process's next sampling tick (every `period`, at a phase of its own): its agents wake together,
    so a round serves them all (`SampleRounds`), while other processes — other nodes — push at other moments. Never
    under half a period (a first wait just short of a tick skips to the next, so no two samples come close)."""
    t = time.monotonic() if now is None else now
    w = period - ((t - _PHASE) % period)
    return w + period if w < period / 2 else w


class TelemetrySwitch:
    """counterpart.json's sampling period, read again whenever the file changes (one `stat` a look; the readiness
    review's opt-out lag: a long-lived node process read it once). Its install rewrites it — leaving `telemetry_s` out
    once hpc-bridge's telemetry is off — and a running steward then stops sampling at its next tick; one turned back on
    starts again. A file that cannot be read keeps the period it had."""

    def __init__(self, path: str, period: float | None) -> None:
        self.path = path
        self._period = period
        self._sig: tuple[int, int, int] | None = self._signature()

    def _signature(self) -> tuple[int, int, int] | None:
        try:
            st = os.stat(self.path)
        except OSError:
            return None
        return (st.st_mtime_ns, st.st_size, st.st_ino)

    def period(self) -> float | None:
        """The period now (None: no samples)."""
        sig = self._signature()
        if sig is not None and sig != self._sig:
            try:
                with open(self.path) as fh:
                    cfg = json.loads(fh.read(READ_MAX))
                if isinstance(cfg, dict):
                    self._period = telemetry_period(cfg)
                    self._sig = sig
            except (OSError, ValueError):
                pass   # half written, or gone a moment: the period it had, and read again at the next look
        return self._period


_SWITCHES: dict[str, TelemetrySwitch] = {}


def telemetry_switch(period: float | None, path: str | None = None) -> TelemetrySwitch:
    """This process's switch on counterpart.json (`path`: the facility home's), started at `period` (what the process
    read at its start)."""
    where = path or os.path.join(HOME, "counterpart.json")
    with _SAMPLER_LOCK:
        if where not in _SWITCHES:
            _SWITCHES[where] = TelemetrySwitch(where, period)
        return _SWITCHES[where]


async def swarm_samples(node: Node | JobNode, push: Callable[[dict[str, Any]], Awaitable[bool]],
                        shutdown: asyncio.Event, *, sampler: NodeSampler | None = None,
                        path: str | None = None) -> None:
    """The swarm role's telemetry — the steward's `take_samples`, for one node of a swarm's job (and the sampler
    role's, for one other node of a multi-node job: `JobNode`, whole only where its job is): counterpart.json's
    `telemetry_s` (`path`: the facility home's; read again whenever the file changes, `TelemetrySwitch` — so the
    stewards' opt-out, an install that leaves it out, stops it within a tick; none: no samples, and it looks again
    every TELEMETRY_LOOK_S), at each of the process's ticks (`until_tick`) one bounded sample of its node and its job's
    cgroup where it can be read (`sampled`, in the process's one round; every GPU of the node is the job's where it
    holds its nodes whole, as a swarm's does), its `seq` taken (`Node.sample_event`) and pushed to the swarm's mailbox
    ONCE (`push`, which the caller bounds), never resent: the next one supersedes it. Nothing is sampled past its
    wind-down; nothing here holds the counterpart up (the loop ends with `shutdown`), and a sample that fails is said
    `unknown` or logged, never raised."""
    switch = telemetry_switch(node.telemetry_s, path)
    sampler = sampler or node_sampler()
    primed = False
    while not shutdown.is_set() and not node.stopped:
        period = switch.period()
        if period is None:   # telemetry off (or turned off since): no sample; look at the file again later
            primed = False
            try:
                await asyncio.wait_for(shutdown.wait(), TELEMETRY_LOOK_S)
                return
            except asyncio.TimeoutError:  # noqa: UP041 - the node's Python may be 3.10
                continue
        if not primed:   # primes its job's CPU time: the first sample sent has its use
            await sampled(sampler, node, period)
            primed = True
        try:
            await asyncio.wait_for(shutdown.wait(), until_tick(period))
            return
        except asyncio.TimeoutError:  # noqa: UP041 - the node's Python may be 3.10
            pass
        if switch.period() is None:
            continue
        try:
            ev = node.sample_event(await sampled_whole(sampler, node, period))
            if ev is None:
                return   # it is winding down
            if not await push(ev):
                log.info("its sample (seq %s) did not reach the exchange", ev["seq"])
        except Exception as exc:  # noqa: BLE001 - telemetry is never the counterpart's end (the lead's is its job's)
            log.warning("a sample: %s", why(exc))


# ================================================================================================================
# The services a node says it runs: its address on the fabric, what it tells hpc-bridge of them
# ================================================================================================================
# A job's command that serves something (a model, a database) says so in one small file of its node; what makes it of
# use elsewhere is the address other nodes reach this one by, which only the node can tell.

class Net:
    """What `fabric_host` reads of this node's own network (Linux's; elsewhere each raises OSError or reads nothing).
    Nothing is sent to any other node, but for the lookup of this node's own name."""

    def nics(self) -> list[str]:
        return os.listdir("/sys/class/net")

    def ipv4(self, nic: str) -> str:
        """`nic`'s IPv4 address. OSError: no such interface (ENODEV), or it has none (EADDRNOTAVAIL)."""
        import fcntl
        import socket
        import struct

        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            got = fcntl.ioctl(s.fileno(), SIOCGIFADDR, struct.pack("256s", nic.encode()))
        return socket.inet_ntoa(got[20:24])

    def inet6(self) -> str:
        with open("/proc/net/if_inet6") as fh:
            return fh.read(READ_MAX)

    def lookup(self, host: str) -> list[str]:
        """What `host` resolves to, waited for RESOLVE_S at most (a name service may hang)."""
        import socket

        got: list[str] = []

        def ask() -> None:
            with contextlib.suppress(OSError, UnicodeError):
                got.extend(str(a[4][0]) for a in socket.getaddrinfo(host, None, type=socket.SOCK_STREAM))

        t = threading.Thread(target=ask, name="hpcb-lookup", daemon=True)
        t.start()
        t.join(RESOLVE_S)
        return list(got)

    def route(self) -> list[str]:
        """The addresses its default routes leave from: a UDP socket connected (which sends nothing) to an address
        kept for documentation."""
        import socket

        got = []
        for family, far in ((socket.AF_INET, "192.0.2.1"), (socket.AF_INET6, "2001:db8::1")):
            with contextlib.suppress(OSError), socket.socket(family, socket.SOCK_DGRAM) as s:
                s.connect((far, 9))
                got.append(str(s.getsockname()[0]))
        return got

    def hostname(self) -> str:
        import socket

        return socket.gethostname()


def plain_interface(name: Any) -> str | None:
    """`name` when it is one plain interface name, else None: an entry may hold a list there, or an expression."""
    return name if isinstance(name, str) and _INTERFACE.fullmatch(name) else None


def _ip(text: str | bytes) -> Any:
    """The address `text` writes (as bytes: the address itself), or None. An IPv4 one written as IPv6 is that IPv4
    one."""
    import ipaddress

    try:
        ip = ipaddress.ip_address(text)
    except ValueError:
        return None
    return getattr(ip, "ipv4_mapped", None) or ip


def _usable(text: str) -> str | None:
    """`text` when it is an address another node may reach this one by (no loopback or link-local one), else None."""
    ip = _ip(text)
    return None if ip is None or ip.is_loopback or ip.is_link_local or ip.is_unspecified or ip.is_multicast else str(ip)


def _nic_address(nic: str, net: Net) -> str | None:
    """Interface `nic`'s address: its IPv4 one, else its first global IPv6 one (/proc/net/if_inet6)."""
    with contextlib.suppress(OSError):
        if (v4 := _usable(net.ipv4(nic))) is not None:
            return v4
    with contextlib.suppress(OSError):
        for line in net.inet6().splitlines():
            f = line.split()
            if (len(f) == 6 and f[5] == nic and len(f[0]) == 32
                    and (v6 := _usable(":".join(f[0][i:i + 4] for i in range(0, 32, 4)))) is not None):
                return v6
    return None


def _in_order(nic: str) -> list[Any]:
    """Interfaces by name, their numbers as numbers (hsn2 before hsn10)."""
    return [int(p) if p.isdigit() else p for p in re.split(r"([0-9]+)", nic)]


def _kind(nic: str) -> str:
    """An interface's kind, by its name: the letters it starts with (hsn1, hsn0.561: `hsn`)."""
    return re.split(r"[^A-Za-z]", nic, maxsplit=1)[0]


def fabric_host(asked: Any, net: Net | None = None) -> str:
    """The address other nodes reach this node by. That of interface `asked`, which the facility's entry names (the one
    its workers use); where it is not on this node or has no address, another of its kind (hsn1: hsn0), then a fast
    network's (FAST_NICS); then what the node's own name resolves to, or the address its default route leaves from; and
    the node's name when there is nothing better. Never a loopback or link-local address, nor a virtual interface's."""
    net = net or Net()
    nic = plain_interface(asked)
    try:
        there = sorted((n for n in net.nics() if n != "lo" and not n.startswith(VIRTUAL_NICS)), key=_in_order)
    except OSError:
        there = []
    order = [*([nic] if nic else []),
             *(n for n in there if nic and _kind(n) == _kind(nic)),
             *(n for fast in FAST_NICS for n in there if n.startswith(fast))]
    for n in dict.fromkeys(order):
        if (got := _nic_address(n, net)) is not None:
            return got
    name = net.hostname()
    return next((a for find in (lambda: net.lookup(name), net.route) for t in find() if (a := _usable(t))), name)


_FABRIC: dict[str | None, str] = {}   # what `fabric_host` said, by the interface asked: found once in a process


def this_fabric(asked: str | None) -> str:
    """`fabric_host` of this node, found once, so what its commands are told and what hpc-bridge is told are the same.
    Off the event loop the first time: the lookup of the node's own name may take RESOLVE_S."""
    if asked not in _FABRIC:
        _FABRIC[asked] = fabric_host(asked)
    return _FABRIC[asked]


def _meta(raw: Any) -> tuple[dict[str, float | int | bool], bool]:
    """A service's `meta` as an event carries it (at most SERVICE_META_MAX finite numbers and booleans, by name), and
    whether some of it was no use. Never a text: what a workload writes there would be read by whoever asks for the
    services."""
    if not isinstance(raw, dict) or len(raw) > SERVICE_META_MAX:
        return {}, True
    kept = {k: v for k, v in raw.items()
            if isinstance(k, str) and _SERVICE_NAME.fullmatch(k) and (
                isinstance(v, bool) or (isinstance(v, int) and abs(v) <= SERVICE_INT_MAX)
                or (isinstance(v, float) and math.isfinite(v)))}
    return kept, len(kept) < len(raw)


def clean_services(raw: Any) -> tuple[list[dict[str, Any]], bool]:
    """The services of a node's file that are told of, and whether some of it was no use. The file is a list of at most
    SERVICES_MAX of them: a `name` and a `port`, and where it says so its `protocol` (`tcp` unless said), whether it is
    `ready` (unless said, it is) and `meta` (`_meta`). One with anything else in those is left out, the others kept; so
    is one that names a `host`: where a service is, only its node says (`fabric_host`), never its workload. A key that
    is none of these is left out alone. (services.clean_services: hpc-bridge's own check of the event.)"""
    if not isinstance(raw, list):
        return [], True
    kept: list[dict[str, Any]] = []
    whole = len(raw) <= SERVICES_MAX
    for s in raw[:SERVICES_MAX]:
        if not isinstance(s, dict) or "host" in s:
            whole = False
            continue
        name, port, protocol, ready = s.get("name"), s.get("port"), s.get("protocol", "tcp"), s.get("ready", True)
        if not (isinstance(name, str) and _SERVICE_NAME.fullmatch(name) and type(port) is int and 0 < port < 65536
                and protocol in SERVICE_PROTOCOLS and isinstance(ready, bool)):
            whole = False
            continue
        meta, dropped = _meta(s.get("meta", {}))
        whole = whole and not dropped and s.keys() <= SERVICE_KEYS
        kept.append({"name": name, "port": port, "protocol": protocol, "ready": ready, "meta": meta})
    return kept, not whole


def read_services(directory: str, name: str) -> tuple[list[dict[str, Any]], bool] | None:
    """The services named in `directory`/`name` (`clean_services`); None when there is no such file. It is read as a
    metrics file is (`read_metrics`): by `read_drop_in`'s rules, and once more when caught half written."""
    for again in (True, False):
        got = read_drop_in(directory, name, SERVICES_FILE_MAX)
        if got == ABSENT:
            return None
        if not isinstance(got, str):
            with contextlib.suppress(ValueError, RecursionError):   # (RecursionError: lists nested thousands deep)
                return clean_services(json.loads(got[0]))
        if again:
            time.sleep(DROP_IN_AGAIN_S)
    return [], True


def listeners(paths: Sequence[str] = LISTENING) -> dict[int, list[Any]] | None:
    """The TCP ports something listens on, on this node: each with the addresses it is bound to. Read from the kernel's
    own tables, so nothing is ever sent to a service to find out. None: they cannot be read. The kernel lists the
    listening sockets first, then every connection: the read stops at the first of those."""
    found: dict[int, list[Any]] = {}
    for i, path in enumerate(paths):
        try:
            with open(path) as fh:
                next(fh, None)   # its header
                for line in fh:
                    f = line.split()
                    if len(f) < 4:
                        continue
                    if f[3] not in ("0A", "03"):   # (03: a connection being made, which some kernels list among them)
                        break
                    addr, _, port = f[1].partition(":")
                    with contextlib.suppress(ValueError):
                        ip = _ip(b"".join(int(addr[n:n + 8], 16).to_bytes(4, sys.byteorder)
                                          for n in range(0, len(addr), 8)))
                        if f[3] == "0A" and ip is not None:
                            found.setdefault(int(port, 16), []).append(ip)
        except OSError:
            if i == 0:
                return None
            # (a node with IPv6 off has no tcp6)
    return found


def heard(port: int, ports: Mapping[int, Sequence[Any]] | None, fabric: str) -> tuple[bool | None, bool]:
    """(`listening`, `loopback_only`) of a service on `port`, from this node's `listeners`. `listening`: something
    listens there, on every interface or on the address other nodes are given (`fabric`), or on loopback alone, which
    `loopback_only` says: no other node reaches that one. A port bound to another of the node's interfaces is not
    listening at the address given. None: not known."""
    if ports is None:
        return None, False
    at = ports.get(port, ())
    here = _ip(fabric)
    if any(ip.is_unspecified or (not ip.is_loopback if here is None else ip == here) for ip in at):
        return True, False
    alone = bool(at) and all(ip.is_loopback for ip in at)
    return alone, alone


class Seen(NamedTuple):
    """What one look at a node's services file found (`see_services`)."""

    sig: tuple[int, int, int] | None   # the file's own marks when it was read; None: there is no file any more
    entries: list[dict[str, Any]]      # the services in it (`clean_services`)
    unread: bool                       # it, or some of it, was no use
    ports: dict[int, list[Any]] | None   # what listens on this node now (`listeners`): read when there is a service
    read_at: float


# what an agent that said services before this process ran it starts from, until its first look: were there no file now,
# it is one that is gone, not one that never was (known by identity: a look that finds none is another)
SAID_BEFORE = Seen(None, [], False, None, 0.0)


def see_services(at: tuple[str, str], was: Seen | None) -> Seen | None:
    """One look at the services file `at` (its directory, its name), after `was`, the look before: one `stat`, and a
    read only when the file has changed since; or a while later (SERVICES_AGAIN_S) when it was no use, since a shared
    filesystem that fails for a moment leaves no mark on it. What listens is read every time. None: there is no file,
    and never was, or it could not be looked at. It may block where the filesystem does: `DropIns` bounds it."""
    now = time.monotonic()
    gone = None if was is None else Seen(None, [], False, None, now)
    try:
        st = os.lstat(os.path.join(*at))
    except (FileNotFoundError, NotADirectoryError):
        return gone
    except OSError:
        return None   # not known now
    sig = (st.st_mtime_ns, st.st_size, st.st_ino)
    if was is None or sig != was.sig or (was.unread and not was.entries and now - was.read_at >= SERVICES_AGAIN_S):
        got = read_services(*at)
        if got is None:
            return gone
        was = Seen(sig, *got, None, now)
    return was._replace(ports=listeners() if was.entries else None)


class Served(Protocol):
    """What an `Advertiser` needs of whoever it speaks for (a `Steward`, a swarm's `Node`, a `JobNode`): the services
    file its commands were told, if they were told one (the directory, the file's name), and the network interface its
    launch named (`fabric_host`)."""

    @property
    def services_at(self) -> tuple[str, str] | None: ...

    @property
    def interface(self) -> str | None: ...


class Advertiser:
    """What a node says of the services its commands run on it (vault `Modules/counterpart.md`, "The services a node
    says it runs"). Its agent's own loop asks for a look every few seconds (`turn`), with telemetry on or off, and goes
    on at once: the look runs as a task of its own, one at a time, its file read on the services' own threads
    (`_SERVICE_INS`), so a shared filesystem that hangs costs the services and nothing else.

    It says the node's whole list, and says it again when that changed (the file, or what listens on one of its ports)
    and every SERVICES_REPEAT_S when it did not, an empty one too: a message can be lost after its push went. One that
    did not reach the exchange is said again at a next look, as it is by then, until one did. It may have arrived all
    the same (its answer lost), so what was said before it no longer counts as what hpc-bridge holds.

    The mailbox carries its job's `exit` too, so neither what a command writes nor an outage floods it: numbers alone
    (`meta`) are said at most every SERVICE_META_S, and after SERVICES_BURST quick pushes, failed ones too, one goes for
    each SERVICES_PACE_S, with the list as it is by then.

    One per node, not per run of its agent: run again after a refused credential, it knows what it has said. `said`: the
    same agent said services before, in another process (`Steward.said_services`).

    A node cut into slices has a file for each: they are said as one list, each service with its `slice`. A swarm's
    node says with each whose it is, by the name its slice's holder has (`Slice.fence`): hpc-bridge lists a service only
    while that one holds the slice."""

    def __init__(self, node: Served, ins: DropIns | None = None, clock: Callable[[], float] = time.monotonic,
                 said: bool = False) -> None:
        self._node, self._ins, self._clock = node, ins or _SERVICE_INS, clock
        # each file's last look that could be made (its slice; None: the node's one file); not there: never a file
        self._seen: dict[int | None, Seen] = {None: SAID_BEFORE} if said else {}
        self._said: dict[str, Any] | None = None  # what hpc-bridge was last told, as far as known; None: not known…
        self._said_at = 0.0                       # …and when
        self._pushes = float(SERVICES_BURST)      # the pushes it may make now…
        self._pushes_at = clock()                 # …as counted then (`_paced`)
        self._task: asyncio.Task[None] | None = None

    def turn(self, send: Callable[[dict[str, Any]], Awaitable[bool]]) -> None:
        """A look started, unless the one before is still under way, or there is no file to look for. `send`: its
        agent's push of such a body, False when it did not go. Never waits, never raises."""
        if self._node.services_at is None or (self._task is not None and not self._task.done()):
            return
        self._task = asyncio.get_running_loop().create_task(self._look(send))

    def stop(self) -> None:
        """Its agent's run is over: the look under way is let go. What it was pushing counts as not said."""
        task, self._task = self._task, None
        if task is not None:
            task.cancel()

    async def _look(self, send: Callable[[dict[str, Any]], Awaitable[bool]]) -> None:
        try:
            body = await self._body()
            if body is None or not self._news(body) or not self._paced():
                return
            self._pushes -= 1.0
            self._said = None   # not known while it is under way, nor after one that seemed to fail or was cut
            if await send(body):
                self._said, self._said_at = body, self._clock()
        except Exception as exc:  # noqa: BLE001 - looked at again at the next turn: never its agent's end
            log.warning("its services: %s", why(exc))

    async def _body(self) -> dict[str, Any] | None:
        """What there is to say now; None when its commands have never written a services file, or it cannot be looked
        at now: never what an earlier look found, which would seem to be known still."""
        files, holders = self._files(), self._holders()   # (whose they are, before they are read)
        looks: list[Seen | None] = await asyncio.gather(*(
            self._ins.get(os.path.join(*at), functools.partial(see_services, at, self._seen.get(i)))
            for i, at in files))
        found = {i: seen for (i, _), seen in zip(files, looks, strict=True) if seen is not None}
        # never a file, or no look could be made at one there was: what was said stands, and grows old
        blind = self._seen.keys() - found.keys()
        self._seen.update(found)
        if not found or blind:
            return None
        nic = self._node.interface   # looked up only now that there is something to say, and once in a process
        fabric = _FABRIC[nic] if nic in _FABRIC else await asyncio.to_thread(this_fabric, nic)
        services = []
        for i, seen in found.items():
            for entry in seen.entries if i in holders else ():
                listening, alone = heard(entry["port"], seen.ports, fabric)
                services.append({**({} if i is None else {"slice": i}),
                                 **({} if holders[i] is None else {"fence": holders[i]}), **entry,
                                 "listening": listening, "loopback_only": alone})
        unread = any(seen.unread for seen in found.values())
        return {"fabric_host": fabric, "services": services, **({"unread": True} if unread else {})}

    def _files(self) -> list[tuple[int | None, tuple[str, str]]]:
        """The node's services files: one, or each slice's with its slice."""
        node = self._node
        if isinstance(node, Node) and node.sliced:
            return [(s.index, node.services_of(s.index)) for s in node.slices]
        return [] if node.services_at is None else [(None, node.services_at)]

    def _holders(self) -> dict[int | None, str | None]:
        """Whose each of those files is: its slice's holder's name. None: a job's own, or one never given out by name.
        A slice that is being cleared is not there: what its file still says is over. Read before the files are, and
        the name before `ready`: a last holder's service never gets the next one's name. The next one's may get the
        last one's for a moment, and is said again as its own at the next look."""
        node = self._node
        if not isinstance(node, Node):
            return {None: None}
        named = [(s.index if node.sliced else None, s.fence, s.ready()) for s in node.slices]
        return {i: fence for i, fence, ready in named if ready}

    def _news(self, body: dict[str, Any]) -> bool:
        """`body` is to be said: not what the last one that went said, nor that with other numbers, unless that was a
        while ago."""
        def plain(b: dict[str, Any]) -> dict[str, Any]:
            return {**b, "services": [{k: v for k, v in s.items() if k != "meta"} for s in b["services"]]}

        if self._said is None:
            return True
        ago = self._clock() - self._said_at
        if body == self._said:
            return ago >= SERVICES_REPEAT_S
        return plain(body) != plain(self._said) or ago >= SERVICE_META_S

    def _paced(self) -> bool:
        """It may push now: SERVICES_BURST at once, each regained SERVICES_PACE_S after it."""
        now = self._clock()
        self._pushes = min(float(SERVICES_BURST), self._pushes + (now - self._pushes_at) / SERVICES_PACE_S)
        self._pushes_at = now
        return self._pushes >= 1.0


# ================================================================================================================
# The shared core: every role's
# ================================================================================================================

async def serve(node: Node | Steward | JobNode, action: Any, args: Any) -> dict[str, Any]:
    """One call the exchange delivered, run in a thread off the event loop: a poll that waits 20 s never holds up a
    renewal or the timer (the node's state is under its lock). Each role's actions are behind the one `call` action."""
    return await asyncio.to_thread(node.act, action, args)


# ---- the credential (A7): a private file, never an environment variable or an argument -----------------------------

def read_credential(path: str) -> str | None:
    """The exchange token in a 0600 file of the user's own; None when it is missing, anyone else could read it, or it
    cannot be read now (a shared filesystem's passing error: its reader looks again). Every token read is kept for
    `redact`: no log line of this process ever shows it."""
    try:
        st = os.stat(path)
    except OSError:
        return None
    if st.st_mode & (stat.S_IRWXG | stat.S_IRWXO) or st.st_uid != os.getuid():
        return None
    try:
        with open(path) as fh:
            tok = fh.read().strip() or None
    except (OSError, ValueError):
        return None
    if tok is not None:
        _SECRETS.add(tok)
    return tok


def usable_credential(path: str, now: float | None = None, *, need_exp: bool = False) -> str | None:
    """`read_credential`'s token, unless the expiry its writer stated beside it (`<path>.exp`, epoch seconds) is past or
    nearer than CRED_MIN_LEFT_S: a stale one left on a facility home by an earlier session is not used (it would only be
    refused by the exchange). No expiry stated, or one that cannot be read: usable (try) — unless `need_exp` (a facility
    block's steward, `--cred-wait-s`): then a credential of unknown age is not usable, and is waited past. The token is
    read again after its expiry: one rewritten in between is read anew, never taken with another's expiry."""
    tok = read_credential(path)
    while tok is not None:
        exp: float | None = None
        try:
            with open(path + CRED_EXP) as fh:
                exp = float(fh.read().strip())
        except (OSError, ValueError):
            pass
        again = read_credential(path)
        if again != tok:
            tok = again
            continue
        if exp is None:
            return None if need_exp else tok
        return tok if exp - (time.time() if now is None else now) >= CRED_MIN_LEFT_S else None
    return None


# ---- the logs never hold a secret ----------------------------------------------------------------------------------
# The job's log (a steward's steward.log, a swarm's job output) is readable wherever the job's directory is, and every
# request to the exchange carries the token in its headers. Two rules: no exception from the exchange path is logged but
# by `why` (its type, and an error answer's status and path); and `redact_logs` puts `Redact` on every handler, the last
# line.

_SECRETS: set[str] = set()   # every credential this process read (read_credential)
_REFUSED: set[str] = set()   # the agents whose hold on the exchange it refused (a 403 or 401: their credential)
_BEARER = re.compile(r"(Bearer\s+)[^\s'\"<>,;)\]}]+")


def redact(text: str) -> str:
    """`text` with any bearer token, and every credential this process read, replaced by <redacted>."""
    text = _BEARER.sub(r"\1<redacted>", text)
    for tok in _SECRETS:
        text = text.replace(tok, "<redacted>")
    return text


def why(exc: BaseException) -> str:
    """An exception from the exchange path, said with nothing it carries: its type, and for an answer that was an error
    (`ClientResponseError`) its status and the URL's path. Never its repr or str."""
    if isinstance(exc, (ClientResponseError, ProxyError)):
        return f"{type(exc).__name__} {exc}"
    return type(exc).__name__


class Redact(logging.Filter):
    """The last line: on a handler, every record leaves with its message, traceback and stack redacted (`redact`),
    formatted here — so a token in an argument's repr or in an exception's text never reaches the log."""

    def filter(self, record: logging.LogRecord) -> bool:
        """Never raises (a logging call must not): a record it cannot format and redact is kept as `UNLOGGABLE`."""
        try:
            try:
                msg = record.getMessage()
            except Exception:  # noqa: BLE001 - a record whose arguments do not format: its bare message
                msg = str(record.msg)
            record.msg, record.args = redact(msg), None
            if record.exc_info and not record.exc_text:
                record.exc_text = logging.Formatter().formatException(record.exc_info)
            if record.exc_text:
                record.exc_text = redact(record.exc_text)
            if record.stack_info:
                record.stack_info = redact(record.stack_info)
        except Exception:  # noqa: BLE001 - even its message's str() raised: what it held is not written
            record.msg, record.args = UNLOGGABLE, None
            record.exc_info, record.exc_text, record.stack_info = None, None, None
        return True


UNLOGGABLE = "<unloggable record>"


def redact_logs() -> None:
    """`Redact` on every handler of the root logger, and on logging's last resort (what a role with no handlers of its
    own writes through: the swarm's). Every record of every logger passes one of them. Called again after a role adds a
    handler (the steward's basicConfig); once per handler."""
    for h in [*logging.getLogger().handlers, logging.lastResort]:
        if h is not None and not any(isinstance(f, Redact) for f in h.filters):
            h.addFilter(Redact())


def lock_credential(path: str, wait_s: float = 10.0) -> int | None:
    """The credential file at `path` taken for one writer: an exclusive `flock` on `<path>.lock` beside it, a file its
    holder removes as it lets go (so one just locked is taken only if it is still the one in the directory).
    Returns its descriptor, for `unlock_credential`. None: a lock that another writer still holds after `wait_s`, or
    that the filesystem refuses (the empty lock file then stays there), is gone on without. Each file is then still
    written whole, but two writers at the very same moment may each compare with what the other is about to replace, or
    leave one's token beside the other's expiry. Self-contained: it is sent with `write_secret`."""
    import errno
    import fcntl
    import os
    import time

    lock, until = path + ".lock", time.monotonic() + wait_s
    while True:
        fd = os.open(lock, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if os.path.samestat(os.fstat(fd), os.stat(lock)):
                return fd
        except (BlockingIOError, FileNotFoundError):   # another writer's; or let go of since it was opened
            pass
        except OSError as exc:
            if exc.errno != errno.ESTALE:              # (NFS: let go of since) else: no locks on this filesystem
                until = 0.0
        os.close(fd)
        if time.monotonic() >= until:
            return None
        time.sleep(0.05)


def unlock_credential(path: str, lock: int | None) -> None:
    """Lets go of what `lock_credential` returned for `path`. It never fails what was done under the lock: a lock file
    that is already gone, or cannot be removed, is left at that. Self-contained: it is sent with `write_secret`."""
    import os

    if lock is not None:
        try:
            os.unlink(path + ".lock")   # (while it is still held: whoever waits for it opens it again)
        except OSError:
            pass
        finally:
            os.close(lock)


def write_secret(rel: str, text: str, expires_at: float | None = None, whose: str = "") -> dict[str, str]:
    """The facility home's exchange credential, `text`, into ~/`rel` (0600, its directory 0700) — unless the one there
    is the same user's and expires later. The file is ONE per facility home and has several writers (a swarm's submit,
    a steward's placement, the rotation, other hpc-bridge processes), so each compares and writes under one lock
    (`lock_credential`), and a token never takes the place of one that outlives it.

    Beside it: `<rel>.exp`, its expiry (`expires_at`, epoch seconds; none when it is not known), and `<rel>.for`, whose
    it is (`whose`: the Globus identity and the exchange, hpc_bridge.exchange.token_owner; `refused`: `mark_refused`).

    The one in place is KEPT when its stated expiry is later than the new one's, and:
    - it can be used: private, not blank, not within a minute of its expiry (`usable_credential`). One with no expiry
      stated, or none that can be read, is written over;
    - it is for the same identity on the same exchange, as far as both are known: another's says nothing about this
      one, however long it lives;
    - the exchange has not refused it (the refused one written again stays marked so).
    A new one whose expiry is not known is taken as good for an hour: written unless the one in place has longer, so a
    home is never left with a credential that is about to lapse.

    Every new file is first written whole beside its place, and only then are they put in it. What a reader sees:
    1. while they are written, and after a write that fails (no space, a quota): the earlier token with its expiry;
    2. the expiry taken away: the earlier token, of unknown age;
    3. the token renamed into place (`.for` just before it, a writer's to read): the new one, of unknown age;
    4. the expiry renamed into place: the new one with its expiry.
    So a token never stands beside another's expiry, and what is cut short at 2 or 3 the next writes over.
    Returns where, and for one kept `kept` ("newer") and `expires` (its expiry); never a token.

    A function task: it is sent as its SOURCE, after the lock's two (hpc_bridge.runner.function_source), the token
    as its argument: in no shell's command line, and the endpoint has no hpc_bridge to import it from. So its imports
    and its constants are inside."""
    import os
    import tempfile
    import time

    USABLE_S, UNKNOWN_S = 60.0, 3600.0   # (CRED_MIN_LEFT_S; what an expiry not known is taken as)
    path = os.path.join(os.path.expanduser("~"), rel)
    d = os.path.dirname(path)
    os.makedirs(d, mode=0o700, exist_ok=True)
    os.chmod(d, 0o700)
    staged = os.path.join(d, "staged")   # where there is one, what a killed task leaves is pruned (node_install)
    beside = staged if os.path.isdir(staged) else d

    def read(suffix: str) -> str:
        try:
            with open(path + suffix) as fh:
                return fh.read().strip()
        except (OSError, ValueError):
            return ""

    def take_away(suffix: str) -> None:
        try:
            os.remove(path + suffix)
        except FileNotFoundError:   # none; or, with no lock, another writer's doing just now
            pass

    def in_place_until() -> float:
        """The expiry of the one in place, where a reader would use it and this one may be compared with it; else 0."""
        try:
            st = os.stat(path)
            until = float(read(".exp"))
        except (OSError, ValueError):
            return 0.0
        was = read(".for")
        same = was != "refused" and (not was or not whose or was == whose)
        private = st.st_uid == os.getuid() and not st.st_mode & 0o077
        return until if same and private and read("") and until - time.time() >= USABLE_S else 0.0

    new: dict[str, str] = {}   # each file to put in place, by its suffix: where it is written first
    lock = lock_credential(path)
    try:
        there = in_place_until()
        if there > (time.time() + UNKNOWN_S if expires_at is None else float(expires_at)):
            return {"path": path, "mode": "0600", "kept": "newer", "expires": repr(there)}
        if read(".for") == "refused" and read("") == text.strip():
            whose = "refused"
        bodies = {".for": whose, "": text.strip(), ".exp": "" if expires_at is None else repr(float(expires_at))}
        for suffix, body in bodies.items():
            if body:
                fd, new[suffix] = tempfile.mkstemp(prefix="new.", dir=beside)   # (0600)
                with os.fdopen(fd, "w") as fh:
                    fh.write(body + "\n")
        take_away(".exp")
        for suffix in bodies:
            if suffix in new:
                os.replace(new[suffix], path + suffix)
                del new[suffix]
            else:
                take_away(suffix)
    finally:
        unlock_credential(path, lock)
        for tmp in new.values():   # (it failed: what was not put in place)
            os.unlink(tmp)
    return {"path": path, "mode": "0600"}


# what goes before it when it is sent (hpc_bridge.runner.function_source)
write_secret.sent_with = (lock_credential, unlock_credential)   # type: ignore[attr-defined]


def mark_refused(path: str, rejected: str | None) -> None:
    """The exchange refused the credential at `path`, sent as the header `rejected`: said beside it (`<path>.for`), so
    that the next one written takes its place whatever the two expiries (`write_secret`). Nothing is done where another
    has been written since."""
    import tempfile

    if rejected is None or f"Bearer {read_credential(path)}" != rejected:
        return
    lock = lock_credential(path)
    try:
        if f"Bearer {read_credential(path)}" == rejected:   # (still, now that no one else writes)
            fd, tmp = tempfile.mkstemp(prefix="new.", dir=os.path.dirname(path))   # (0600, and new: no one's file)
            try:
                with os.fdopen(fd, "w") as fh:
                    fh.write("refused\n")
                os.replace(tmp, path + CRED_FOR)
            except BaseException:
                os.unlink(tmp)
                raise
    finally:
        unlock_credential(path, lock)


def lay_down(rel: str, files: dict[str, bytes], text: str = "", expires_at: float | None = None, cmd: str = "",
             sha: str = "", laid: str = "", whose: str = "") -> dict[str, str]:
    """What the node program needs on the facility home, by ONE function task, sent as its SOURCE, with
    `write_secret`'s (runner.function_source): `files` and the token are its arguments, never in a shell's text, an
    environment variable or the config. The login shape sends it the files alone (hpc_bridge.node_install.upload,
    before the install's own command); a facility endpoint's block, which has no login shape, sends the whole of it, by
    the one task the user's yes covers (hpc_bridge.stewards.lay_down_soon):
    - `files` ({"<sha256>-<name>": the file, gzip-compressed}: hpc_bridge.node_install.shipped_files) staged in
      ~/`rel`/staged for the install to put in place, each under the sha256 of what it holds, so two hpc-bridge
      versions never cross files. One already there and whole is only marked used (its time: the install prunes what
      is not); one that did not arrive whole raises, and nothing is staged under its name;
    - the exchange token (`text`; `expires_at`, `whose`) into ~/`rel`/credential, by `write_secret`: one there that
      expires later is kept. "": no token (an exchange of the user's own with no auth);
    - the node program's install (`cmd`: hpc_bridge.node_install.install_cmd; "": none, and the task ends here) STARTED
      in the background, its output in install.log, and not waited for: the task returns at once, so it holds a worker
      for a moment only. It is told this worker's own Python (HPCB_PY; the one its environment links to, for that may
      be gone with this block), which it records for the nodes whose system has none new enough. The install runs as a
      child of this worker, so it ends with the block at the latest; an install cut short is done again by the next
      block's task (the install is idempotent, and locked);
    - the lay-down's markers (`laid`), written by that background step only once the install answered READY and the
      counterpart.py in place has the shipped sha256 (`sha`), so after the credential above: THIS block's, in its own
      job directory, ~/`rel`/jobs/<$SLURM_JOB_ID$PBS_JOBID> — the same words as the steward's worker_init line,
      hpc_bridge.stewards.snippet —, which a session block's steward waits for; and the home's, ~/`rel`/`laid`, which
      a facility pool block's steward waits for (a pool sends no task of its own). Nothing here costs the payload a
      worker. A job directory the worker cannot name (neither variable set), or not there, gets none: no steward.
    Every file is 0600 in a 0700 directory, written whole beside its place and then renamed into it: a reader never
    finds one empty or half written. Returns what it did (`credential`: its mode; `kept` and `expires` where the one in
    place was kept, as `write_secret` says; `install`: "started"; `laid`: the marker's job, or "" when none will be
    written), never the token."""
    import gzip
    import hashlib
    import os
    import shutil
    import subprocess
    import sys
    import tempfile

    d = os.path.join(os.path.expanduser("~"), rel)
    staged = os.path.join(d, "staged")
    os.makedirs(staged, mode=0o700, exist_ok=True)
    for made in (d, staged):
        os.chmod(made, 0o700)

    def put(path: str, body: bytes) -> None:
        fd, tmp = tempfile.mkstemp(prefix="new.", dir=staged)   # (0600; one left by a killed task is pruned there)
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(body)
            os.replace(tmp, path)
        except BaseException:
            os.unlink(tmp)
            raise

    def held(path: str) -> str:
        try:
            with open(path, "rb") as fh:
                return hashlib.sha256(fh.read()).hexdigest()
        except OSError:
            return ""

    for name, packed in files.items():
        path, want = os.path.join(staged, name), name.partition("-")[0]
        if held(path) == want:
            os.utime(path)
            continue
        body = gzip.decompress(packed)
        if hashlib.sha256(body).hexdigest() != want:
            raise ValueError(f"{name} did not arrive whole: nothing was staged under its name")
        put(path, body)
    out = {"dir": d}
    if text:
        wrote = write_secret(f"{rel}/credential", text, expires_at, whose)
        out["credential"] = wrote["mode"]
        out.update({k: wrote[k] for k in ("kept", "expires") if k in wrote})
    if not cmd:
        return out
    script = os.path.join(d, "install.sh")
    put(script, (cmd + "\n").encode())
    plain = bool(laid and sha and "/" not in laid and laid not in (".", ".."))
    job = os.environ.get("SLURM_JOB_ID", "") + os.environ.get("PBS_JOBID", "")   # the snippet's own words
    named = plain and bool(job) and "/" not in job and job not in (".", "..")
    home = os.path.join(d, laid) if plain else ""
    marker = os.path.join(d, "jobs", job, laid) if named else ""
    # the install, then — READY, and the shipped counterpart.py in place by its sha256 — the home's marker and this
    # block's; the job directory is the worker_init line's (`: >` writes nothing where it is missing)
    step = ('o=$("$0" "$1" 2>&1); printf "%s\\n" "$o"; case "$o" in *HPCB_CP_READY*) '
            'h=$( (sha256sum "$2" 2>/dev/null || shasum -a 256 "$2" 2>/dev/null) | cut -c1-64); '
            'if [ -n "$3" ] && [ "$h" = "$3" ]; then for m in "$4" "$5"; do [ -z "$m" ] || : > "$m"; done; fi;; esac')
    sh = shutil.which("bash") or "/bin/sh"
    with open(os.path.join(d, "install.log"), "ab") as log:
        subprocess.Popen([sh, "-c", step, sh, script, os.path.join(d, "counterpart.py"), sha, home, marker], cwd=d,
                         stdin=subprocess.DEVNULL, stdout=log, stderr=log, close_fds=True,
                         env={**os.environ, "HPCB_PY": os.path.realpath(sys.executable) if sys.executable else ""})
    return {**out, "laid": job if named else "", "install": "started"}


lay_down.sent_with = (lock_credential, unlock_credential, write_secret)   # type: ignore[attr-defined]


# ---- the exchange, by the standard library alone (every role's) ------------------------------------------------------
# What a node needs of Academy's exchange: its HTTP API as academy-py 1.0.0 speaks it (the laptop's end is academy-py
# itself, hpc_bridge.exchange; tests/test_steward_exchange.py and its neighbours run this end against Academy's own
# server). A mailbox is made (POST /mailbox), listened to (GET /mailbox/listen, server-sent events), kept alive
# (POST /mailbox/heartbeat; a GET there asks whether it is there), closed (DELETE /mailbox), and a message is put in one
# (PUT /message). An entity's id and a message travel as JSON text inside the JSON body. Every request blocks a daemon
# thread of its own, never the event loop, nor the loop's own threads, which the commands' polls hold.

DEFAULT_EXCHANGE_URL = "https://exchange.academy-agents.org/v1"   # the hosted one: it takes no request without a token
ACADEMY_VERSION = "1.0.0"      # what every request and message says it speaks…
PROTOCOL_VERSION = "1.1"       # …and the messages' own version: another major one is answered, never read
TRANSIENT_STATUS = frozenset({429, 500, 502, 503, 504})
REFUSED_STATUS = frozenset({401, 403})   # the exchange refuses the credential
CLOSED_STATUS = 419            # the mailbox was closed on the exchange
ACTION_UNKNOWN, ACTION_CANCELLED, WRONG_PROTOCOL = 2, 3, 5   # Academy's error answers
# A system's own CA certificates, one file each: RHEL and Rocky, Debian, SUSE, RHEL's newer place, Alpine
CA_BUNDLES = ("/etc/pki/tls/certs/ca-bundle.crt", "/etc/ssl/certs/ca-certificates.crt", "/etc/ssl/ca-bundle.pem",
              "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem", "/etc/ssl/cert.pem")


class ClientResponseError(Exception):
    """The exchange answered a request with an error: its status and the URL's path, and nothing of what was sent."""

    def __init__(self, status: int, path: str) -> None:
        super().__init__(f"{status} {path}")
        self.status, self.path = status, path


class ProxyError(Exception):
    """The proxy did not open the way to the exchange: its own status, which says nothing of the credential."""

    def __init__(self, status: int) -> None:
        super().__init__(str(status))
        self.status = status


class StreamLost(Exception):
    """A listen stream that was open is no more: `how` it went, and what a read of it raised."""

    def __init__(self, how: str, cause: Exception) -> None:
        super().__init__(how)
        self.how, self.cause = how, cause


class Stopped(Exception):
    """A read was told to stop (`Reads`)."""


def transient(exc: BaseException) -> bool:
    """An exchange failure that may pass: a connection refused, lost or timed out, a 429 or a 5xx. Never a 401, 403 or
    404, nor a certificate refused (refused again however long it waits)."""
    from http.client import HTTPException

    if isinstance(exc, ssl.SSLCertVerificationError):
        return False
    if isinstance(exc, (ClientResponseError, ProxyError)):
        return exc.status in TRANSIENT_STATUS
    return isinstance(exc, (OSError, HTTPException, asyncio.TimeoutError))


def refused(exc: BaseException | None) -> bool:
    """Is `exc` the exchange refusing the credential (a 401 or a 403)?"""
    return isinstance(exc, ClientResponseError) and exc.status in REFUSED_STATUS


def tls_context() -> ssl.SSLContext:
    """What the exchange's certificate is checked against: this Python's own CA certificates, and the system's file of
    them where this Python knows of none that is there (a standalone build, `uv`'s, looks where Debian keeps them: on
    RHEL and Rocky that directory may hold nothing it can use)."""
    ctx = ssl.create_default_context()
    ctx.set_alpn_protocols(["http/1.1"])
    known = ssl.get_default_verify_paths()
    if known.cafile is None and not (known.capath and os.environ.get(known.openssl_capath_env)):
        bundle = next((p for p in CA_BUNDLES if os.path.isfile(p)), None)
        if bundle is not None:
            ctx.load_verify_locations(cafile=bundle)
    return ctx


def proxy_of(url: SplitResult, own: str | None) -> SplitResult | None:
    """The proxy on the way to the exchange at `url`: the environment's for its scheme (HTTPS_PROXY, http_proxy…), else
    counterpart.json's (`own`: a facility's, for https); none where NO_PROXY names the exchange. The environment is only
    read: a command never sees the counterpart's own proxy (A8)."""
    from urllib.request import getproxies_environment, proxy_bypass

    found = getproxies_environment().get(url.scheme) or (own if url.scheme == "https" else None)
    if not found or proxy_bypass(url.netloc):
        return None
    return urlsplit(found if "://" in found else f"http://{found}")


def readable(what: Any) -> bool:
    """Has a socket or a pipe something to read now, its end included?"""
    look = select.poll()
    look.register(what, select.POLLIN)
    return bool(look.poll(0))


class Reads(io.RawIOBase):
    """A connected socket's bytes, each read waited for beside `wake`, a pipe's read end: closing the pipe's other end,
    from any thread, ends a read that waits at once (`Stopped`) — closing the socket itself under a TLS read is not
    safe. Nothing heard for SOCK_READ_S is a TimeoutError. http.client reads its response through it."""

    def __init__(self, sock: socket.socket, wake: int) -> None:
        super().__init__()
        sock.setblocking(False)
        self.sock, self.wake, self.poll = sock, wake, select.poll()
        self.poll.register(wake, select.POLLIN)

    def makefile(self, _mode: str) -> io.BufferedReader:
        return io.BufferedReader(self, 65536)

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Any) -> int:
        want, until = select.POLLIN, time.monotonic() + SOCK_READ_S
        while True:
            held = self.sock.pending() if isinstance(self.sock, ssl.SSLSocket) else 0   # TLS has read these already:
            self.poll.register(self.sock, want)                                         # the socket shows nothing
            ready = {fd for fd, _ in self.poll.poll(0 if held else max(0.0, until - time.monotonic()) * 1000)}
            if self.wake in ready:
                raise Stopped
            if not ready and not held:
                raise TimeoutError("nothing was heard")
            try:
                return self.sock.recv_into(buffer)
            except (BlockingIOError, ssl.SSLWantReadError):   # a TLS record that is not all here yet
                want = select.POLLIN
            except ssl.SSLWantWriteError:
                want = select.POLLOUT


def off_loop(fn: Callable[..., Any], *args: Any) -> asyncio.Future[Any]:
    """`fn` run in a daemon thread of its own: its answer. Cancelled, the thread is left to end by itself, and its
    answer goes nowhere. No thread to be had (a limit on this user's) is an OSError: it may pass."""
    loop = asyncio.get_running_loop()
    done: asyncio.Future[Any] = loop.create_future()

    def settle(value: Any, exc: Exception | None) -> None:
        if not done.done():
            done.set_result(value) if exc is None else done.set_exception(exc)

    def work() -> None:
        value, exc = None, None
        try:
            value = fn(*args)
        except Exception as e:  # noqa: BLE001 - the caller's
            exc = e
        try:
            loop.call_soon_threadsafe(settle, value, exc)
        except RuntimeError:   # the loop is over: nobody waits
            pass

    try:
        threading.Thread(target=work, name="exchange", daemon=True).start()
    except RuntimeError as exc:
        raise OSError(errno.EAGAIN, "no thread for a request") from exc
    return done


async def persist(ask: Callable[[], Awaitable[Any]], retries: int | None = None) -> Any:
    """`ask`'s answer, asked again while it fails for a reason that may pass (`transient`): RETRIES times, the wait
    between two doubling from 1 s."""
    left, wait = RETRIES if retries is None else retries, 1.0
    while True:
        try:
            return await ask()
        except Exception as exc:
            if left <= 0 or not transient(exc):
                raise
        await asyncio.sleep(wait)
        left, wait = left - 1, wait * 2


class Exchange:
    """An agent's client of the exchange. The methods that block run in threads (`off_loop`); `call` and `listen` are
    the event loop's."""

    def __init__(self, url: str, watch: CredentialWatch, proxy: str | None = None) -> None:
        self.url, self.watch = urlsplit(url.rstrip("/")), watch
        self.tls = self.url.scheme == "https"
        self.proxy = proxy_of(self.url, proxy)
        self.auth = watch.headers.get("Authorization")   # what is sent until it is refused, or a run begins (`renew`)
        self.refused: str | None = None   # the last one refused with none newer to send in its place
        self.hung_up = False   # an open listen stream was closed at this end (`AgentRun._wake_old_end`)
        self._idle: list[tuple[HTTPConnection, float]] = []   # connections kept for the next request, and since when
        self._context: list[ssl.SSLContext] = []   # one, once a connection needed it
        self._lock = threading.Lock()

    def beside(self) -> Exchange:
        """A client for another agent of this process, with a credential of its own: which one an agent sends, and
        whether it was refused, changes nothing for the others. They share the connections kept, and the TLS context."""
        return copy.copy(self)

    # -- the credential

    def renew(self) -> None:
        """An agent registers, or runs: the credential the watch holds now is the one sent."""
        self.auth = self.watch.headers.get("Authorization")

    def newer(self, sent: str | None) -> bool:
        """The exchange refused `sent`: is there another credential to send (A7)? The file is read again now: a rotation
        may have landed since the watch's last look; or another request of this agent's found the newer one first."""
        self.watch.check()
        now = self.watch.headers.get("Authorization")
        with self._lock:
            if self.auth == sent:
                self.auth = now
            return self.auth not in (None, sent)

    def _failed(self, status: int, path: str, sent: str | None) -> ClientResponseError:
        if status in REFUSED_STATUS:
            self.refused = sent
        return ClientResponseError(status, self.url.path + path)

    # -- one request, in a thread

    def _connect(self, timeout: float) -> HTTPConnection:
        """A new connection to the exchange, through its proxy where there is one."""
        import http.client

        to, port = self.proxy or self.url, 443 if self.tls and self.proxy is None else 80
        conn: http.client.HTTPConnection
        if self.tls:
            with self._lock:
                if not self._context:
                    self._context.append(tls_context())
            conn = http.client.HTTPSConnection(to.hostname or "", to.port or port, timeout=timeout,
                                               context=self._context[0])
            if self.proxy is not None:
                conn.set_tunnel(self.url.hostname or "", self.url.port or 443, self._proxy_headers())
        else:
            conn = http.client.HTTPConnection(to.hostname or "", to.port or port, timeout=timeout)
        try:
            conn.connect()
        except Exception as exc:
            conn.close()
            if m := re.match(r"Tunnel connection failed: (\d+)", str(exc)):   # (http.client's own words)
                raise ProxyError(int(m[1])) from None
            raise
        return conn

    def _proxy_headers(self) -> dict[str, str]:
        if self.proxy is None or not self.proxy.username:
            return {}
        user = f"{unquote(self.proxy.username)}:{unquote(self.proxy.password or '')}"
        return {"Proxy-Authorization": "Basic " + base64.b64encode(user.encode()).decode()}

    def _send(self, conn: HTTPConnection, method: str, path: str, body: dict[str, Any], auth: str | None,
              **more: str) -> None:
        headers = {"academy_version": ACADEMY_VERSION, "Content-Type": "application/json", "Accept": "*/*",
                   "User-Agent": f"Python/{sys.version_info[0]}.{sys.version_info[1]} http.client", **more}
        if auth is not None:
            headers["Authorization"] = auth
        target = self.url.path + path
        if self.proxy is not None and not self.tls:   # a plain request is the proxy's to send on: its whole URL
            target = f"{self.url.scheme}://{self.url.netloc}{target}"
            headers |= self._proxy_headers()
        conn.request(method, target, json.dumps(body).encode(), headers)

    def _kept(self) -> HTTPConnection | None:
        """A connection an earlier request left open, if the other end has not closed it since."""
        while True:
            with self._lock:
                if not self._idle:
                    return None
                conn, since = self._idle.pop()
            if time.monotonic() - since < KEEP_S and not readable(conn.sock):   # (readable: closed, or not in step)
                return conn
            conn.close()

    def _keep(self, conn: HTTPConnection) -> None:
        now = time.monotonic()
        with self._lock:
            old = [c for c, since in self._idle if now - since >= KEEP_S]
            self._idle[:] = [(c, since) for c, since in self._idle if now - since < KEEP_S] + [(conn, now)]
        for c in old:
            c.close()

    def request(self, method: str, path: str, body: dict[str, Any], timeout: float) -> None:
        """One request, answered: an error status raises ClientResponseError. A credential refused is asked about again
        at once, once, where there is a newer one (`newer`)."""
        from http.client import HTTPException

        again = True
        while True:
            sent, kept = self.auth, self._kept()
            conn = kept or self._connect(min(CONNECT_S, timeout))
            try:
                conn.sock.settimeout(min(SOCK_READ_S, timeout))
                self._send(conn, method, path, body, sent)
                answer = conn.getresponse()
                answer.read()
            except Exception as exc:
                conn.close()
                if kept is not None and isinstance(exc, (ConnectionError, HTTPException, ssl.SSLError)):
                    continue   # closed by the other end as it was taken: no answer, so asked on another
                raise
            if conn.sock is not None:   # (http.client closes one that the other end said it would close)
                self._keep(conn)
            if 200 <= answer.status < 300:
                return
            if answer.status in REFUSED_STATUS and again and self.newer(sent):
                again = False
                continue
            raise self._failed(answer.status, path, sent)

    def stream(self, box: str, wake: int, take: Callable[[str], None]) -> float:
        """One listen stream of mailbox `box`: each message's JSON text given to `take`, until the exchange ends it (its
        listen timeout: the seconds to wait before the next), `wake`'s other end is closed (`Stopped`), or it is lost
        (`StreamLost`). What goes wrong before it is open is raised as it is."""
        try:
            from http.client import HTTPException, HTTPResponse

            path, again = "/mailbox/listen", True
            while True:
                sent, conn = self.auth, self._connect(CONNECT_S)
                try:
                    if readable(wake):
                        raise Stopped   # told while it connected: never asked, so no message is taken for nobody
                    conn.sock.settimeout(SOCK_READ_S)
                    self._send(conn, "GET", path, {"mailbox": box, "timeout": LISTEN_S}, sent,
                               Accept="text/event-stream", **{"Cache-Control": "no-cache"})
                    with contextlib.closing(HTTPResponse(Reads(conn.sock, wake), method="GET")) as answer:   # type: ignore[arg-type]
                        answer.begin()
                        if answer.status == 200:
                            try:
                                return read_events(answer.read1, take)
                            except TimeoutError as exc:
                                raise StreamLost("stalled", exc) from exc
                            except (OSError, HTTPException) as exc:
                                raise StreamLost("was cut", exc) from exc
                    if not (answer.status in REFUSED_STATUS and again and self.newer(sent)):
                        raise self._failed(answer.status, path, sent)
                    again = False
                finally:
                    conn.close()
        finally:
            os.close(wake)

    # -- the event loop's

    async def call(self, method: str, path: str, body: dict[str, Any], *, timeout: float | None = None,
                   retries: int | None = None) -> None:
        """One request, off the event loop, asked again while what stops it may pass (`persist`). `timeout`: each step
        of it is given up on after this, so its thread does not outlive the caller's own bound by much."""
        bound = SOCK_READ_S if timeout is None else timeout
        await persist(lambda: off_loop(self.request, method, path, body, bound), retries)

    async def listen(self, box: str, take: Callable[[str], None]) -> float:
        """`stream` in a daemon thread of its own, `take` called on the event loop. Cancelled, the thread is told at
        once: it closes its connection itself."""
        loop = asyncio.get_running_loop()
        told, tell = os.pipe()   # the thread closes the end it reads, this the other: closing it is the word to stop
        try:
            try:
                over = off_loop(self.stream, box, told, lambda text: loop.call_soon_threadsafe(take, text))
            except OSError:
                os.close(told)   # no thread to
                raise
            return float(await over)
        except asyncio.CancelledError:
            self.hung_up = True
            raise
        finally:
            os.close(tell)


def read_events(read: Callable[[int], bytes], take: Callable[[str], None]) -> float:
    """Server-sent events, off `read` until it ends: each one's data given to `take`. The exchange puts one message in
    one event, and a comment (a line that begins with a colon) in a ping. Returns how long to wait before the next
    stream: 1 s, or what the exchange's `retry` said."""
    rest, data, wait = b"", [], 1.0
    while got := read(65536):
        *lines, rest = (rest + got).split(b"\n")
        for line in lines:
            field, colon, value = line.rstrip(b"\r").decode("utf-8", "replace").partition(":")
            if field == "data":
                data.append(value.removeprefix(" "))
            elif field == "retry" and value.strip().isdigit():
                wait = min(int(value) / 1000, REOPEN_S)
            elif not field and not colon and data:   # a blank line: the event is whole
                take("\n".join(data))
                data = []
    return wait


# ---- an agent on the exchange (every role's) -------------------------------------------------------------------------

class Agent:
    """What an `AgentRun` runs: `call`, the one action hpc-bridge asks of it, and its `loops`, each given the event that
    says it is over. `kind`: its type, as the exchange lists it."""

    kind = "hpcb.Agent"
    run: AgentRun

    async def call(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
        raise NotImplementedError

    def loops(self) -> tuple[Callable[[asyncio.Event], Awaitable[None]], ...]:
        return ()

    @property
    def agent_id(self) -> str:
        return self.run.uid

    def agent_shutdown(self) -> None:
        """Its work is done: its run ends, and its mailbox is closed."""
        self.run.over.set()


class AgentRun:
    """One run of `agent`, as the agent registered on the exchange as `uid`: its mailbox listened to, each request there
    answered, the exchange told every EXCHANGE_HB_S that it is there, its loops run. `complete` runs it to its end.

    It ends when the agent says so (`Agent.agent_shutdown`), on a request to shut down, or on an error: a loop's, or its
    listening's. Only an end without an error closes its mailbox: one whose credential was refused runs again in it, as
    the same agent, in an `AgentRun` of its own, and what an earlier run's stream still hands over is dropped
    (`_heard`). A mailbox that was closed on the exchange (419) is not listened to again, nor closed again: nobody can
    call the agent any more, but what it has left to say (its job's exit) goes to another's mailbox, so it runs on.

    `reopen` (the swarm role's, D19): a listen stream that cannot be opened for a reason that may pass is tried again
    without end, REOPEN_S apart: its dead-man switch ends a node nobody reaches, never a blip."""

    def __init__(self, ex: Exchange, agent: Agent, uid: str, name: str, *, reopen: bool = False) -> None:
        self.ex, self.agent, self.uid, self.reopen = ex, agent, uid, reopen
        self.id = entity(uid, name)
        self.box = {"mailbox": json.dumps(self.id)}
        self.up = False            # it reached the exchange, and began
        self.ended = False         # it is over: whatever its stream's thread still hands over is nobody's
        self.closed = False        # its mailbox was closed on the exchange
        self.close: bool | None = None   # a request to shut down may say whether to close it
        self.over = asyncio.Event()
        self.error: Exception | None = None
        self.answering: dict[str, asyncio.Task[None]] = {}
        self.cut: asyncio.TimerHandle | None = None   # its credential is refused: when its open stream is given up

    async def complete(self) -> None:
        """The agent, run to its end. Raises what ended it, if that was an error (a refused credential before any).
        Cancelled, it ends at once and its mailbox stays open: a later run may be the same agent's."""
        self.ex.renew()
        try:
            await self.ex.call("GET", "/mailbox/heartbeat", self.box)   # its mailbox is there: nothing said before that
        except ClientResponseError as exc:
            if exc.status != CLOSED_STATUS:
                raise
            self.closed = True
        self.agent.run, self.up = self, True
        held: list[Awaitable[None]] = [] if self.closed else [self._listen(), self._heartbeat()]
        held += [loop(self.over) for loop in self.agent.loops()]
        tasks = [asyncio.ensure_future(self._hold(what)) for what in held]
        try:
            await self.over.wait()
        except asyncio.CancelledError:
            self._stop(tasks)
            raise
        await self._end(self._stop(tasks))
        if self.error is not None:
            raise self.error

    def _stop(self, tasks: list[asyncio.Task[None]]) -> list[asyncio.Task[None]]:
        """Its loops and its listening told to stop, and the calls it is answering: those tasks."""
        self.ended = True
        self.over.set()
        self._through()
        tasks = [*tasks, *self.answering.values()]
        for t in tasks:
            t.cancel()
        return tasks

    async def _end(self, tasks: list[asyncio.Task[None]]) -> None:
        """What it was told to stop has stopped, the calls it was answering told so, and its mailbox is closed. Each
        request here is asked again once at most: an exchange that is away never holds up an agent that is done."""
        await asyncio.gather(*tasks, return_exceptions=True)
        if not self.closed and (self.error is None if self.close is None else self.close):
            try:
                await self.ex.call("DELETE", "/mailbox", self.box, timeout=END_S, retries=1)
            except Exception as exc:  # noqa: BLE001 - it is over all the same
                if not (isinstance(exc, ClientResponseError) and exc.status == CLOSED_STATUS):
                    log.warning("its mailbox %s was not closed on the exchange (%s)", self.uid, why(exc))

    async def _hold(self, what: Awaitable[None]) -> None:
        """One of its loops, or its hold on the exchange: an error in it ends the run."""
        try:
            await what
        except Exception as exc:  # noqa: BLE001 - `_fail` says it
            self._fail(exc)

    def _fail(self, exc: Exception) -> None:
        """`exc` ends the run."""
        if self.ended:
            return   # (its own end's doing)
        if refused(exc):
            _REFUSED.add(self.uid)
        else:
            log.error("the agent ends (%s)", why(exc), exc_info=exc)
        if self.error is None or refused(exc):
            self.error = exc
        self.over.set()

    # -- its hold on the exchange

    async def _ask(self, method: str, path: str, body: dict[str, Any], timeout: float | None = None,
                   retries: int | None = None) -> None:
        """One request beside its open listen stream. The exchange looked at that stream's credential when it was
        opened, and keeps one that brings messages open for good: so a refusal here gives the stream LISTEN_S more, and
        then the run ends as refused. Not at once: a stream closed at this end loses the next message (what
        `_wake_old_end` is for), and one that brings none ends by itself within that time, and loses none. A request
        that gets through takes that back (a newer credential came; or it was not the credential: a 403 is also what a
        message to another identity's mailbox gets)."""
        try:
            await self.ex.call(method, path, body, timeout=timeout, retries=retries)
        except Exception as exc:
            if refused(exc) and self.cut is None and not self.ended:
                self.cut = asyncio.get_running_loop().call_later(LISTEN_S, self._fail, exc)
            raise
        self._through()

    def _through(self) -> None:
        if self.cut is not None:
            self.cut.cancel()
            self.cut = None

    async def _listen(self) -> None:
        """Its mailbox's messages, for as long as it runs: one stream after another, since the exchange ends one it has
        nothing for (LISTEN_S). One that is cut mid-body (a reset, or a proxy's early close: live on Aurora 2026-12-03)
        or falls silent (a half-open connection; the hosted exchange pings every 15 s) is opened again. That keeps the
        agent listening; it cannot bring back what a cut took: the exchange's end of a stream a proxy cut can go on
        taking messages until its own timeout, and those are lost (a call then times out and is sent again, a renewal
        repeats)."""
        if self.ex.hung_up:
            await self._wake_old_end()
        while not self.ended:   # (before Python 3.12, a `wait_for` that is just done can swallow the word to stop)
            try:
                wait = await persist(lambda: self.ex.listen(self.box["mailbox"], self._heard))
            except StreamLost as exc:
                log.warning("the exchange's listen stream of %s %s (%s): listening again", self.uid, exc.how,
                            why(exc.cause))
                wait = 1.0
            except Exception as exc:
                if self._is_closed(exc):
                    return
                if not (self.reopen and transient(exc)):
                    raise
                log.warning("the exchange's listen stream of %s could not be opened (%s); trying again in %.0f s",
                            self.uid, why(exc), REOPEN_S)
                wait = REOPEN_S
            await asyncio.sleep(wait)

    async def _wake_old_end(self) -> None:
        """An earlier run of this agent closed its stream while it was open (its credential refused: `_ask`). The
        exchange's end of that one waits on for up to LISTEN_S, takes one message more, and only then finds nobody
        there: the message is lost. So it is sent one here that asks nothing, before it can take a caller's. If that
        end has gone by itself meanwhile, this run gets the message, and drops it (`_heard`)."""
        self.ex.hung_up = False
        try:
            await asyncio.wait_for(self._put({"src": self.id, "dest": self.id, "tag": str(uuid.uuid4()), "label": None,
                                              "kind": "response"}, SUCCESS, CALL_S), CALL_S)
        except Exception as exc:  # noqa: BLE001 - it listens all the same: at worst one call is lost, and asked again
            log.warning("its own first message did not reach the exchange (%s): the first call may be lost", why(exc))

    async def _heartbeat(self) -> None:
        """The exchange told that it is there. hpc-bridge never reads that (a steward's own `heartbeat` event, or a
        node's answer to a renewal, is what it reads), but the exchange's own view stays honest for a human. An outage
        never ends it, nor does a refused credential end the run here at once (`_ask`)."""
        while True:
            wait = EXCHANGE_HB_S
            try:
                await self._ask("POST", "/mailbox/heartbeat", self.box)
            except Exception as exc:  # noqa: BLE001 - asked again, whatever it was
                if self._is_closed(exc):
                    return
                if not refused(exc):
                    log.warning("Academy's heartbeat to the exchange had stopped (%s): started again (hpc-bridge#343)",
                                why(exc))
                    wait = CRED_POLL_S
            await asyncio.sleep(wait)

    def _is_closed(self, exc: Exception) -> bool:
        if not (isinstance(exc, ClientResponseError) and exc.status == CLOSED_STATUS):
            return False
        if not self.closed:
            log.warning("its mailbox %s was closed on the exchange: no call reaches it any more", self.uid)
        self.closed = True
        return True

    # -- what comes in

    def _heard(self, text: str) -> None:
        """A message off its mailbox: a request is answered in a task of its own."""
        if self.ended:
            return
        try:
            message = json.loads(text)
            head, body = message["header"], message["body"]
            tag, kind, version = str(head["tag"]), str(body["kind"]), str(head.get("protocol_version"))
            if head["kind"] != "request":
                return   # it asks nothing, so an answer is none of its own
        except (ValueError, KeyError, TypeError) as exc:
            log.warning("a message that cannot be read (%s): dropped", type(exc).__name__)
            return
        if version.split(".")[0] != PROTOCOL_VERSION.split(".")[0] or "+" in version:   # (a fork's says "+")
            what = self._answer(head, academy_error(WRONG_PROTOCOL, self.id))
        elif kind == "action-request":
            what = self._act(head, body)
        elif kind == "cancel-request":
            asked = self.answering.get(str(body.get("target_tag")))
            told = asked is not None and asked.cancel()
            what = self._answer(head, SUCCESS if told else academy_error(ACTION_UNKNOWN))
        elif kind == "ping-request":
            what = self._answer(head, SUCCESS)
        elif kind == "shutdown-request":
            what = self._shut_down(head, body.get("terminate"))
        else:
            log.warning("a request of a kind it does not know: dropped")
            return
        self.answering[tag] = task = asyncio.ensure_future(what)
        task.add_done_callback(lambda _: self.answering.pop(tag, None))

    async def _act(self, head: dict[str, Any], body: dict[str, Any]) -> None:
        """A call of its action, answered with what it returned, or what it raised. JSON only (A1): a call in any other
        form, or that asks for its answer in one, is refused before its arguments are read."""
        try:
            if body.get("serialization") != "json" or any(body.get(k) not in (None, "json") for k in
                                                          ("result_serialization", "exception_serialization")):
                raise ValueError("JSON only: a call in any other form is not read")
            if body["action"] != "call":
                raise AttributeError(f"no action {body['action']!r}")
            got = await self.agent.call(*json.loads(body["pargs"]), **json.loads(body["kargs"]))
            answer = {"result": ["__serialized__", json.dumps(got)], "serialization": "json", "kind": "action-response"}
        except asyncio.CancelledError:
            answer = academy_error(ACTION_CANCELLED)
        except Exception as exc:  # noqa: BLE001 - its caller's to read
            said = {"__exception__": True, "exception_str": redact(f"{type(exc).__name__}: {exc}\n")}
            answer = {"serialization": "json", "exception": json.dumps(said), "kind": "user-error-response"}
        await asyncio.shield(self._answer(head, answer))   # its caller waits for one, whatever ends this run

    async def _shut_down(self, head: dict[str, Any], close: Any) -> None:
        await self._answer(head, SUCCESS)
        self.close = close if isinstance(close, bool) else None
        self.over.set()

    # -- what goes out

    async def _answer(self, head: dict[str, Any], body: dict[str, Any]) -> None:
        """An answer to the request with `head`. One that does not go (its caller's mailbox closed meanwhile, the
        exchange unreachable) is dropped, and nothing more: the agent goes on."""
        try:
            await self._put({"src": head["dest"], "dest": head["src"], "tag": head["tag"], "label": head.get("label"),
                             "kind": "response"}, body)
        except Exception as exc:  # noqa: BLE001 - its caller asks again, or has gone
            log.warning("an answer did not reach the exchange (%s)", why(exc))

    async def tell(self, box: str, event: dict[str, Any], timeout: float) -> None:
        """`event`, put in mailbox `box` as an `event` action: nobody answers it."""
        await self._put({"src": self.id, "dest": entity(box, None), "tag": str(uuid.uuid4()), "label": None,
                         "kind": "request"},
                        {"action": "event", "serialization": "json", "pargs": json.dumps([event]), "kargs": "{}",
                         "kind": "action-request"}, timeout)

    async def _put(self, head: dict[str, Any], body: dict[str, Any], timeout: float | None = None) -> None:
        message = {"header": {**head, "protocol_version": PROTOCOL_VERSION, "academy_version": ACADEMY_VERSION},
                   "body": body}
        if self.ended:   # an answer at its end: no longer than its mailbox's closing
            await self._ask("PUT", "/message", {"message": json.dumps(message)}, END_S, 1)
        else:
            await self._ask("PUT", "/message", {"message": json.dumps(message)}, timeout)


SUCCESS = {"kind": "success-response"}


def academy_error(code: int, mailbox: dict[str, Any] | None = None) -> dict[str, Any]:
    return {"error_code": code, "mailbox_id": mailbox, "kind": "academy-error-response"}


def entity(uid: str, name: str | None) -> dict[str, Any]:
    """An agent's id, as the exchange writes one: its mailbox's too."""
    return {"uid": uid, "name": name, "role": "agent"}


# ---- on the node: a role's hold on the exchange (every role's) -------------------------------------------------------

HOME = os.path.join(os.path.expanduser("~"), ".hpc-bridge", "counterpart")


def read_config() -> dict[str, Any]:   # pragma: no cover
    """counterpart.json, as the install wrote it (hpc_bridge.node_install): the exchange, and the facility's proxy —
    its job's own word on that ("" for none) where the job's script gives one (hpc_bridge.node_job.body): the file is
    the home's, and another machine with the same home may have written it since, with another way out."""
    with open(os.path.join(HOME, "counterpart.json")) as fh:
        cfg: dict[str, Any] = json.load(fh)
    if (own := os.environ.get("HPCB_COUNTERPART_PROXY")) is not None:   # (_OWN_VARS: no command gets it)
        cfg["proxy"] = own
    return cfg


def credential_path() -> str:
    """Where the exchange credential is: the facility home's `credential` (a test names another file)."""
    return os.environ.get("HPCB_COUNTERPART_CRED") or os.path.join(HOME, "credential")


def connect(cfg: dict[str, Any], watch: CredentialWatch) -> Exchange:
    """The client of counterpart.json's exchange, through its facility's proxy where it names one."""
    return Exchange(cfg["exchange"], watch, cfg.get("proxy"))


async def push_event(agent: Agent, mailbox: str, event: dict[str, Any], timeout: float = 10.0) -> bool:
    """One message from `agent` (running) to `mailbox` on the exchange: `event`, as an `event` action, sent and waited
    on at most `timeout` (#344), never answered. True once sent; one that fails is False, and dropped here (the swarm
    role's one `started`: hpc-bridge reads the job's directory as the second path; a steward sends its `started`, `exit`
    and `ending` again)."""
    try:
        await asyncio.wait_for(agent.run.tell(mailbox, event, timeout), timeout)
        return True
    except Exception:  # noqa: BLE001 - not heard this way: hpc-bridge reads the job's directory
        return False


async def register(ex: Exchange, agent: type[Agent], name: str, *, tries: int = 1, until: float | None = None) -> str:
    """An agent registered on the exchange as `name`, its mailbox made there: its id, which this end chooses. A
    registration that cannot reach the exchange is tried `tries` times, and while `transient` until `until` (a monotonic
    time: the swarm's; past it no new try starts), each bounded by REGISTER_S. Every try asks for the same id, so one
    whose answer was lost leaves no mailbox behind."""
    uid, n = str(uuid.uuid4()), 0
    asked = {"mailbox": json.dumps(entity(uid, name)), "agent": f"{agent.kind},academy.agent.Agent"}
    while True:
        n += 1
        ex.renew()
        try:
            await asyncio.wait_for(ex.call("POST", "/mailbox", asked, timeout=REGISTER_S, retries=0), REGISTER_S)
            return uid
        except Exception as exc:
            left = None if until is None else until - time.monotonic()
            wait = min(2.0 * n, REOPEN_S)
            late = left is not None and left <= wait + DEADLINE_MARGIN_S
            if refused(exc) or late or (n >= tries and (left is None or not transient(exc))):
                raise   # no try starts at or past `until`, the floor of tries included
            log.warning("registration try %d%s did not reach the exchange (%s): trying again%s", n,
                        f" of {tries}" if n <= tries else "", why(exc), "" if left is None else f" ({left:.0f} s left)")
            await asyncio.sleep(wait)


async def keep_connected(watch: CredentialWatch, shutdown: asyncio.Event,
                         look: Callable[[], None] = lambda: None) -> None:
    """Looked at every CRED_POLL_S until its agent shuts down: the credential read again when rewritten (`watch`; off
    the event loop, for the file is on a shared filesystem). At the same pace, `look`: its node's services looked at
    (`Advertiser.turn`), which only starts that and never waits. Never raises: a loop that did would end its agent."""
    while not shutdown.is_set():
        try:
            look()
            if await asyncio.to_thread(watch.check):
                log.info("the credential was rewritten: read again (sent once the exchange refuses the one before it)")
        except Exception as exc:  # noqa: BLE001 - it tries again in 2 s
            log.warning("keeping up: %s", why(exc))
        try:
            await asyncio.wait_for(shutdown.wait(), CRED_POLL_S)
        except asyncio.TimeoutError:  # noqa: UP041 - the node's Python may be 3.10
            pass


# ---- the credential refused, and the agent run again as itself (every role's) ---------------------------------------
# A token the exchange rejects (it expired: a laptop asleep past its life, no rotation; or it was revoked) ends an
# agent's run (`AgentRun`: a 401 or a 403 to its listening, or none of its other requests taken for LISTEN_S since one
# got that). The node program does NOT end then: it
# waits for a NEWER credential in the 0600 file (present, private, not past the expiry written beside it, and not the
# one refused), then runs again as the SAME agent — its agent id kept, its `seq` going on — so hpc-bridge reads one
# agent that was silent a while, never a new run's. Silence in between is "unknown", never "down". A run that ends
# refused never closes its own mailbox, so the same agent can run again in it.

async def newer_credential(watch: CredentialWatch, rejected: str | None, waiting: Callable[[], bool], *,
                           need_exp: bool = False, sleep: Callable[[float], Any] = asyncio.sleep) -> bool:
    """Wait for a credential the exchange may take: present, private (`read_credential`), not past the expiry written
    beside it (`usable_credential`; `need_exp`: one that must state it), and not the one refused (`rejected`, as the
    headers sent it). Looked at every CRED_POLL_S while `waiting()`: how long is the role's to say. True once there is
    one (it is in the headers the exchange client sends)."""
    while waiting():
        watch.check()
        tok = usable_credential(watch.path, need_exp=need_exp)
        if tok is not None and f"Bearer {tok}" != rejected:
            watch.headers["Authorization"] = f"Bearer {tok}"
            return True
        await sleep(CRED_POLL_S)
    return False


async def run_through_refusals(ex: Exchange, run: Callable[[], Awaitable[str]],
                               newer: Callable[[str | None], Awaitable[bool]], agent: Callable[[], str]) -> str:
    """An agent run (`run`: one run, saying how it ended) over its client `ex` until it ends for any reason but a
    refused credential: each time the exchange refuses that, `newer` waits for one that is not the refused one, and it
    runs again. Returns how its last run ended: `refused` when no newer one came while it waited. `agent()`: its id,
    once it has one."""
    while True:
        how = await run()
        if how != "refused":
            return how
        # the one the exchange refused: not the one the run began with (a newer one may have taken its place while it
        # ran), nor the one in the file now (which may be the newer one waited for)
        rejected = ex.refused
        log.warning("the exchange refused its credential: silent until a newer one is in place, then it goes on as "
                    "the same agent")
        try:   # said beside the file too, for whoever writes the next one
            await asyncio.to_thread(mark_refused, ex.watch.path, rejected)
        except Exception as exc:  # noqa: BLE001 - the wait goes on without it
            log.warning("the refusal could not be noted beside the credential: %s", why(exc))
        if not await newer(rejected):
            return "refused"
        log.warning("a newer credential is in place: %s", f"agent {agent()} goes on" if agent() else "registering")


# ---- on the node: the swarm role's agent ----------------------------------------------------------------------------

def swarm_agent(node: Node, watch: CredentialWatch) -> type[Agent]:
    """The swarm role's agent class (one instance per run: a node whose credential was refused runs again as
    the same agent, over the same `node`). Every call goes to `node` (`serve`). Its loops: `until_stopped` takes the
    agent's id, announces it, pushes its `started` message to the swarm's mailbox, then waits for the node's end
    (`keep_time` ticks it) to shut the agent down; `keep_up` is its hold on the exchange (`keep_connected`);
    `take_samples` is the telemetry role's (`swarm_samples`: where counterpart.json names a period, a `sample` of its
    node into the same mailbox once a period, never resent). `keep_up` also looks at its node's services, and pushes
    them there when they change (`Advertiser`)."""
    services = Advertiser(node)

    class Counterpart(Agent):
        kind = "hpcb_swarm.Counterpart"

        def loops(self) -> tuple[Callable[[asyncio.Event], Awaitable[None]], ...]:
            return self.until_stopped, self.keep_up, self.take_samples

        async def call(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
            return await serve(node, name, args)

        async def take_samples(self, shutdown: asyncio.Event) -> None:
            if not node.mailbox:
                return
            box = node.mailbox
            try:
                await swarm_samples(node, lambda ev: push_event(self, box, ev, timeout=CALL_S), shutdown)
            except Exception as exc:  # noqa: BLE001 - a loop that raises shuts its agent down: the lead's end is the job's
                log.warning("the telemetry role stops: %s", why(exc))

        async def keep_up(self, shutdown: asyncio.Event) -> None:
            box = node.mailbox
            if not box:
                await keep_connected(watch, shutdown)
                return

            async def send(body: dict[str, Any]) -> bool:
                ev = node.services_event(body)
                return ev is not None and await push_event(self, box, ev, timeout=CALL_S)

            try:
                await keep_connected(watch, shutdown, lambda: services.turn(send))
            finally:
                services.stop()

        async def until_stopped(self, shutdown: asyncio.Event) -> None:
            node.id = self.agent_id
            node.announce()
            if node.mailbox:   # ONE message, sent and not waited on; the job's directory is the second path
                await push_event(self, node.mailbox, node.started())
            while not shutdown.is_set() and not node.stopped:
                try:
                    await asyncio.wait_for(shutdown.wait(), 1.0)
                except asyncio.TimeoutError:  # noqa: UP041 - the node's Python may be 3.10
                    pass
            self.agent_shutdown()

    return Counterpart


def _caught(_signum: int, _frame: Any) -> None:
    """A signal caught, and let go (`catch_hangups`)."""


def catch_hangups() -> None:
    """HUP, INT and QUIT caught, and let go: ssh's `nohup … &` starts a node's counterpart with them ignored, which
    every command it ran inherited; a caught signal is reset in an exec'd child."""
    for sig in (signal.SIGHUP, signal.SIGINT, signal.SIGQUIT):
        signal.signal(sig, _caught)


def end_when_cancelled(node: Node) -> None:
    """A SIGTERM to this process says that its job is being ended (a cancel, the walltime, a preemption). Its commands
    are told, then killed, before it ends (`Node.cancelled`): each has a session of its own, so a scheduler that does
    not track the job's processes by a cgroup (PBS without its cgroup hook) signals this process and never them, and
    they would run on, on a node that is no longer the job's. Later SIGTERMs say nothing new, and one handled inside
    the first one's `set()` would wait for ever for the lock that this very thread holds."""
    def told(_signum: int, _frame: object) -> None:
        signal.signal(signal.SIGTERM, _caught)
        node.cancelled.set()

    signal.signal(signal.SIGTERM, told)


def keep_time(node: Node) -> None:
    """The node's clock: `Node.tick` every second until it stops. One, in a thread of its own for the process's life,
    so its deadline and its dead-man switch run on whatever its agent is doing: registering, up, or waiting for a newer
    credential. A tick that raises ends the node, as its agent ending does. Once the node has stopped, the process
    ends within SHUTDOWN_S: the exchange calls of its agent's shutdown, retried a minute when the exchange is down,
    never hold the job. A node that stopped for idleness has its own job cancelled too, should it still be there
    (`cancel_if_left`), and says why it ended in the job's directory (`Node._record`): last, as that write may block."""
    try:
        while not node.stopped:
            node.tick()
            if node.cancelled.is_set():
                time.sleep(1.0)
            else:
                node.cancelled.wait(1.0)   # a cancel is acted on at once
    except Exception as exc:  # noqa: BLE001 - said, and the node ends
        log.warning("the node's clock failed (%s): the node ends", why(exc))
        node.stop_now()
    finally:
        why_it_ends = node.winding[0] if node.winding is not None else None
        exit_within(CANCELLED_EXIT_S if why_it_ends == "cancelled" else SHUTDOWN_S)
        if why_it_ends == "idle":
            cancel_if_left(node.scheduler, node.native)
            node._record()


async def _swarm_main(cfg: dict[str, Any], node: Node, watch: CredentialWatch, name: str, *,
                      hosted: bool) -> None:
    """The swarm role's agent, registered as `name` and run until the node is over: through refused credentials
    (`run_through_refusals`), `node` untouched between two runs — its commands go on, and its tickets, requests and
    sessions are there when it answers again. While it waits it hears no renewal, so its dead-man switch ends it
    `dead_man_s` after the last one it handled. Those sent meanwhile are in its mailbox: running again, it handles them
    then, and each counts from then, so a swarm hpc-bridge has let go of may live up to one more dead-man time (its
    deadline still bounds it). With the hosted exchange and no usable credential yet it waits for one first. However it
    ends, its commands are killed, once (`Node.stop_now`)."""
    ex = connect(cfg, watch)
    node.timings["t_imported"] = time.time()
    cls = swarm_agent(node, watch)
    uid: str | None = None   # its id once it is registered, kept: every run is the same agent's

    def left() -> float:
        """Seconds until its dead-man switch, or its deadline."""
        return max(0.0, min(node.last_heard + node.dead_man_s, node.deadline) - time.time())

    def waiting() -> bool:   # while the node lives; one that never registered has no command to give a grace
        return not node.stopped and (uid is not None or node.winding is None)

    async def run() -> str:
        """One run: `refused`, `over`, or an error raised. A registration or a start that cannot reach the exchange is
        tried again while that may pass (`transient`): until its dead-man time (or deadline) at its first run, and
        after that until the node stops, since commands may be running."""
        nonlocal uid
        first = uid is None
        try:
            if uid is None:
                uid = await register(ex, cls, name, tries=REGISTER_TRIES, until=time.monotonic() + left())
                node.timings["t_registered"] = time.time()
            _REFUSED.discard(uid)
            while True:
                rt = AgentRun(ex, cls(), uid, name, reopen=True)
                try:
                    await rt.complete()
                    return "refused" if uid in _REFUSED and not node.stopped else "over"
                except Exception as exc:
                    late = first and left() <= REOPEN_S + DEADLINE_MARGIN_S   # no start begins at or past its end
                    if late or rt.up or not transient(exc):
                        raise
                    log.warning("its start did not reach the exchange (%s): trying again (%.0f s left)", why(exc),
                                left())
                    await asyncio.sleep(REOPEN_S)
                    if node.stopped:
                        return "over"
        except Exception as exc:
            if refused(exc):   # (or, the node over, its own shutdown's last calls)
                return "over" if node.stopped else "refused"
            raise

    async def newer(rejected: str | None) -> bool:
        return await newer_credential(watch, rejected, waiting)

    try:
        if hosted and usable_credential(watch.path) is None:
            log.warning("no usable credential at %s for the hosted exchange yet: waiting for one", watch.path)
            if not await newer(None):
                return
        await run_through_refusals(ex, run, newer, lambda: uid or "")
    finally:
        node.stop_now()


def run_swarm(argv: list[str]) -> None:   # pragma: no cover
    """The swarm role: its signals (`catch_hangups`, `end_when_cancelled`), its settings (`parse_args`), its `Node` with
    its clock (`keep_time`), and its agent (`_swarm_main`), run as `hpcb-<swarm>-<node>`. Neither an exchange outage
    nor a refused credential shorter than its dead-man time ends it (D19). The process ends after its clock has: what
    the commands detached is killed by then, or SHUTDOWN_S is up."""
    catch_hangups()
    kw = parse_args(argv)
    cfg = read_config()
    try:
        node = Node(**kw, host=socket.gethostname(), proxy=cfg.get("proxy"),
                    interface=plain_interface(os.environ.get(INTERFACE_VAR)))
    except ValueError as exc:   # it cannot be cut as its job asks (`slice_layout`)
        raise SystemExit(f"counterpart.py: {exc}") from None
    node.telemetry_s = telemetry_period(cfg)   # the telemetry role's period (none: no samples, looked at again)
    end_when_cancelled(node)
    watch = CredentialWatch(credential_path(), {})
    clock = threading.Thread(target=keep_time, args=(node,), name="keep_time", daemon=True)
    clock.start()
    this_fabric(node.interface)   # found before the loop starts: its first command waits for no lookup
    try:
        asyncio.run(_swarm_main(cfg, node, watch, f"hpcb-{kw['swarm_id']}-{kw['node']}",
                                hosted=cfg.get("exchange") == DEFAULT_EXCHANGE_URL))
    finally:
        # its last tick may still be finding and killing what the commands detached: that would end with the process
        clock.join(SHUTDOWN_S)


# ---- on the node: the steward role's agent --------------------------------------------------------------------------

class Slot:
    """The agent a steward runs as NOW — set once it is up (its `report` loop started), as the signal handlers were
    before step 6 — and None until then: still connecting or registering, or between two runs (its credential refused,
    a newer one awaited). A signal reaches its Steward through it (`_on_signal`)."""

    def __init__(self) -> None:
        self.agent: Any = None


def steward_agent(st: Steward, watch: CredentialWatch, slot: Slot) -> type[Agent]:
    """The steward role's agent class (one instance per run: an agent run again after a 403 is a new instance
    of the same agent). Every call goes to `st` (`serve`). Its loops: `report` (`started` — or, run again, a heartbeat
    at once —, then a heartbeat every hb_s), `watch_exit` (the payload's exit code: its `exit`; in the node's shared
    process also job.sh's SIGTERM marker and the job script's end: its `ending`), `take_samples` (the telemetry role,
    where counterpart.json names a period: a `sample` once a period) and `keep_up` (the credential read again when
    rewritten; and its job's services on this node looked at, and pushed when they change: `Advertiser`). Its events go
    one at a time, in order (`_send`). The signals reach it from its runner (`_on_signal`), never from a handler of its
    own: the node's shared process runs many."""
    services = Advertiser(st, said=st.said_services)

    class JobSteward(Agent):
        kind = "hpcb_steward.JobSteward"

        def __init__(self) -> None:
            self._sending = asyncio.Lock()
            self._pending: set[asyncio.Future[None]] = set()   # the signal handlers' tasks, kept referenced
            self._reporting = False   # its terminal event is being sent

        def loops(self) -> tuple[Callable[[asyncio.Event], Awaitable[None]], ...]:
            return self.report, self.watch_exit, self.take_samples, self.keep_up

        async def call(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
            return await serve(st, name, args)

        async def _send(self, make: Callable[[], dict[str, Any] | None], resend_s: float,
                        twice: bool = False) -> bool:
            """One event (`started`, `exit`, `ending`: a heartbeat is `_beat`'s), built and sent under the lock, so
            `seq` is the order sent (a builder may answer none: nothing to send), pushed to the record's mailbox; one
            that does not go is sent again for `resend_s`. Each push is bounded (#344).

            `twice` (`started`, `exit`, `ending`): once sent, the very same event (one `seq`) goes again TWICE_GAP_S
            later, best effort. A read of the mailbox cut mid-stream (a server's budget, a proxy) can leave the
            exchange's end of that stream taking the next message, which is then lost: at most one per cut.
            Heartbeats need no copy; these events do, and hpc-bridge drops a `seq` it has already read. The copy is
            bounded by what is left of the event's resend window (at least 1 s): the worst case to its end is
            `resend_s` + 3 s (13 s for an exit, inside job.sh's 15 s wait; 18 s for an ending)."""
            async with self._sending:
                ev = make()
                if ev is None:
                    return False
                deadline = time.monotonic() + resend_s
                while True:
                    left = deadline - time.monotonic()
                    if await push_event(self, st.mailbox, ev, timeout=min(CALL_S, max(left, 1.0))):
                        break
                    if deadline - time.monotonic() <= 1.0:
                        log.warning("its %s (seq %s) did not reach the exchange", ev["kind"], ev["seq"])
                        return False
                    await asyncio.sleep(1.0)
                if twice:   # a failed copy changes nothing: the first went
                    await asyncio.sleep(TWICE_GAP_S)
                    await push_event(self, st.mailbox, ev,
                                     timeout=min(CALL_S, max(deadline - time.monotonic(), 1.0)))
                return True

        async def _beat(self) -> None:
            """A heartbeat: built under the send lock (its `seq`; none once its exit or ending is claimed), pushed
            outside it, once, bounded: a terminal event never waits behind one (job.sh waits at most 15 s for the exit).
            One that lands after a later event is dropped by its `seq`, as a duplicate is; one that fails is superseded
            by the next."""
            async with self._sending:
                ev = st.heartbeat()
            if ev is not None and not await push_event(self, st.mailbox, ev, timeout=CALL_S):
                log.warning("its heartbeat (seq %s) did not reach the exchange", ev["seq"])

        def _finish(self) -> None:
            """Its report went: job.sh may go on (`steward.done`), and the agent ends — its own process within
            SHUTDOWN_S, its mailbox closed (a clean end); the node's shared process runs on for the others."""
            st.mark_done()
            if not st.shared:
                exit_within(SHUTDOWN_S)   # its mailbox closed and its client too, but never waited on longer
            self.agent_shutdown()

        async def _terminal(self) -> None:
            """The terminal event it claimed (its `exit`, else its `ending`), sent; then it ends. Once: `report` finds
            it claimed too when that came while its `started` was going."""
            if self._reporting:
                return
            self._reporting = True
            if st.exited:
                await self._send(st.exit_event, RESEND_S, twice=True)
            else:
                await self._send(st.ending_event, ENDING_RESEND_S, twice=True)
            self._finish()

        async def _ending(self, sig: str, t_signal: float) -> None:
            reason = st.claim_ending(sig, t_signal)
            if reason is None:
                return
            if reason == "script_exited" and not st.shared:
                exit_within(SCRIPT_EXITED_S)
            await self._terminal()

        def signalled(self, sig: str, t_signal: float) -> None:
            fut = asyncio.ensure_future(self._ending(sig, t_signal))
            self._pending.add(fut)
            fut.add_done_callback(self._pending.discard)

        async def report(self, shutdown: asyncio.Event) -> None:
            slot.agent = self   # up: a signal from here is its own to report (`_on_signal`)
            if not st.started_sent:
                if await self._send(st.started, RESEND_S, twice=True):
                    st.started_sent = True
                    st.keep_state()
            else:   # run again (a newer credential, or the node's next shared process): up again, said at once
                await self._beat()
            if st.early and st.reason is None:   # a SIGTERM that came before it was up: reported now
                await self._ending(*st.early[0])
            if (st.exited or st.reason is not None) and not st.finished:
                await self._terminal()   # claimed while no agent ran (its credential refused): said now
            while not shutdown.is_set():
                try:
                    await asyncio.wait_for(shutdown.wait(), st.hb_s)
                except asyncio.TimeoutError:  # noqa: UP041 - the node's Python may be 3.10
                    await self._beat()

        async def watch_exit(self, shutdown: asyncio.Event) -> None:
            if not st.payload and not st.shared:   # a block's steward: no payload exit, only an ending
                await shutdown.wait()
                return
            while not shutdown.is_set():
                if st.shared:   # the job's SIGTERM (job.sh's trap writes it before the exit code), and its end
                    if (t := st.term_marker()) is not None:
                        await self._ending("TERM", t)
                        return
                    if not st.script_alive():
                        await self._ending("USR2", time.time())
                        return
                if st.payload:
                    done, rc = st.payload_exit()
                    if done:
                        if st.claim_exit(rc):
                            await self._terminal()
                        return
                try:
                    await asyncio.wait_for(shutdown.wait(), EXIT_POLL_S)
                except asyncio.TimeoutError:  # noqa: UP041 - the node's Python may be 3.10
                    pass

        async def take_samples(self, shutdown: asyncio.Event) -> None:
            """The telemetry role (counterpart.json's `telemetry_s`, read again whenever the file changes:
            `TelemetrySwitch`; none: no samples, and it looks again every TELEMETRY_LOOK_S): at each of the process's
            ticks (`until_tick`: every agent of the process together), one bounded sample of its node and its job
            (`sampled`, in the process's one round), pushed as a heartbeat is — its `seq` taken under the send lock,
            the push outside it, once, bounded, never resent. Nothing is sampled past its terminal event, and nothing
            here holds the steward up: the loop ends with the agent, and a sample that fails is said `unknown`, never
            raised."""
            switch = telemetry_switch(st.telemetry_s)
            sampler = node_sampler()
            primed = False
            while not shutdown.is_set():
                period = switch.period()
                if period is None:   # telemetry off (or turned off since): no sample; look at the file again later
                    primed = False
                    try:
                        await asyncio.wait_for(shutdown.wait(), TELEMETRY_LOOK_S)
                        return
                    except asyncio.TimeoutError:  # noqa: UP041 - the node's Python may be 3.10
                        continue
                if not primed:   # primes the job's CPU time: the first sample sent has its use
                    await sampled(sampler, st, period)
                    primed = True
                try:
                    await asyncio.wait_for(shutdown.wait(), until_tick(period))
                    return
                except asyncio.TimeoutError:  # noqa: UP041 - the node's Python may be 3.10
                    pass
                if switch.period() is None:
                    continue
                try:
                    body = await sampled_whole(sampler, st, period)
                    async with self._sending:
                        ev = st.sample_event(body)
                    if ev is None:
                        return   # its terminal event is claimed
                    if not await push_event(self, st.mailbox, ev, timeout=CALL_S):
                        log.info("its sample (seq %s) did not reach the exchange", ev["seq"])
                except Exception as exc:  # noqa: BLE001 - telemetry is never the steward's end
                    log.warning("a sample: %s", why(exc))

        async def _services(self, body: dict[str, Any]) -> bool:
            """Its job's services on this node, pushed as a heartbeat is (`_beat`): a terminal event never waits behind
            them, and none is built after one."""
            async with self._sending:
                ev = st.services_event(body)
            return ev is not None and await push_event(self, st.mailbox, ev, timeout=CALL_S)

        async def keep_up(self, shutdown: asyncio.Event) -> None:
            try:
                await keep_connected(watch, shutdown, lambda: services.turn(self._services))
            finally:
                services.stop()

    return JobSteward


# ---- the steward's agent run, and run again as itself ---------------------------------------------------------------

async def wait_newer_credential(watch: CredentialWatch, st: Steward, rejected: str | None, *, need_exp: bool,
                                sleep: Callable[[float], Any] = asyncio.sleep) -> bool:
    """The steward's wait for a `newer_credential` (`need_exp`: a facility block's, which must state its expiry): until
    its job script has ended (`Steward.script_alive`) — not merely its payload: a terminal event claimed meanwhile (the
    payload's exit, a SIGTERM) is sent once the agent runs again, and job.sh's own wait for that report (at most 15 s
    after the exit, `steward.done`) bounds how long its script lives on for it. Its state is written again at its
    heartbeat's pace meanwhile, registered or not: it says nothing on the exchange, and its job's samplers on the other
    nodes, refused as it is, would read that silence as their job's end (`JobEnd`)."""
    kept = time.monotonic()

    def waiting() -> bool:
        nonlocal kept
        alive = st.script_alive()
        if alive and time.monotonic() - kept >= st.hb_s:
            kept = time.monotonic()
            st.keep_state()
        return alive

    return await newer_credential(watch, rejected, waiting, need_exp=need_exp, sleep=sleep)


async def run_once(ex: Exchange, st: Steward, cls: Any, slot: Slot, name: str) -> str:
    """One run of the steward's agent: registered first (no agent id yet), else run again as itself, until it ends.
    Why it ended: `finished` (its report went), `refused` (the exchange refused its credential, at
    registration or once up), `over` (nothing more to say), `stopped` (anything else: one line in its log)."""
    try:
        if not st.id:
            st.registered(await register(ex, cls, name, tries=REGISTER_TRIES))
    except Exception as exc:  # noqa: BLE001 - not registered: refused (wait for a newer credential), else stopped
        if refused(exc):
            return "refused"
        log.warning("the steward stops (no steward for this job from here): %s", why(exc))
        return "stopped"
    _REFUSED.discard(st.id)
    agent = cls()   # (in `slot` once it is up: its `report` loop puts it there)
    try:
        await AgentRun(ex, agent, st.id, name).complete()
    except Exception as exc:  # noqa: BLE001 - it ended in an error: refused, or one line said by `why`
        if refused(exc):
            _REFUSED.add(st.id)
        else:
            log.warning("the steward stops (no steward for this job from here): %s", why(exc))
    finally:
        slot.agent = None
    if st.finished:
        return "finished"
    if st.id in _REFUSED:
        return "refused"
    return "over" if st.over() else "stopped"


async def serve_steward(ex: Exchange, st: Steward, cls: Any, slot: Slot, name: str, watch: CredentialWatch, *,
                        need_exp: bool) -> str:
    """The steward's agent run until it has nothing more to say (`run_through_refusals`: `run_once`, and
    `wait_newer_credential` between two runs). Returns how it ended."""
    async def newer(rejected: str | None) -> bool:
        return await wait_newer_credential(watch, st, rejected, need_exp=need_exp)

    how = await run_through_refusals(ex, lambda: run_once(ex, st, cls, slot, name), newer, lambda: st.id)
    if how in ("refused", "stopped"):   # (refused: and its job ended before a newer credential came)
        st.mark_done()
    return "over" if how == "refused" else how


def _on_signal(st: Steward, slot: Slot, sig: str) -> None:
    """A signal for this steward's job (`TERM`, or `USR2`: PR_SET_PDEATHSIG's, its job script gone): an agent that is
    up claims the ending and sends it; with none up (still connecting or registering, or its credential refused) the
    ending is only claimed — sent if the agent comes up in time. But a steward in its own process whose job script is
    gone and whose agent is not up ends AT ONCE, as `die_with_parent` says: nothing waits for what it would say, and
    a steward still connecting must not outlive its job (A2: reparented to init, the scheduler's tracking lost it)."""
    now = time.time()
    if slot.agent is not None:
        slot.agent.signalled(sig, now)
        return
    reason = st.claim_ending(sig, now)
    if reason == "script_exited" and not st.shared:
        log.info("its job script ended before its agent was up: the steward ends")
        os._exit(0)


async def _steward_main(cfg: dict[str, Any], watch: CredentialWatch, st: Steward, *, hosted: bool,
                        need_exp: bool) -> None:
    """A steward in its own process (a block's): its signals, then — with the hosted exchange and no usable credential
    yet (a facility block's comes by a task on the block, after its worker started; an SSH job's, by the next
    rotation) — a wait for one, then its agent (`serve_steward`)."""
    slot = Slot()
    ev_loop = asyncio.get_running_loop()
    ev_loop.add_signal_handler(signal.SIGTERM, _on_signal, st, slot, "TERM")
    ev_loop.add_signal_handler(signal.SIGUSR2, _on_signal, st, slot, "USR2")   # PR_SET_PDEATHSIG's
    if hosted and usable_credential(watch.path, need_exp=need_exp) is None:
        log.warning("no usable credential at %s for the hosted exchange yet: waiting for one", watch.path)
        if not await wait_newer_credential(watch, st, None, need_exp=need_exp):
            return
    await serve_steward(connect(cfg, watch), st, steward_agent(st, watch, slot), slot,
                        f"hpcb-steward-{st.cancel_id}", watch, need_exp=need_exp)


async def _host_main(cfg: dict[str, Any], watch: CredentialWatch, spool: str, own: str, hostname: str,
                     early: list[tuple[str, float]], *, hosted: bool) -> None:
    """The node's shared steward process: every request in its spool served as an agent of its own (`serve_steward`),
    until its OWN job ends (the job whose attach started it: its keeper or job script gone). Then, its own agent's
    report given SCRIPT_EXITED_S at most, it ends at once — no agent's mailbox closed — and the other jobs' keepers
    start the node's next process, which takes their agents over as the same agents. A SIGTERM to this process is its
    own job's; the other jobs' come through their markers (`Steward.term_marker`)."""
    ex = connect(cfg, watch)   # what the agents' own clients share (`Exchange.beside`)
    served: dict[str, tuple[Steward, Slot, asyncio.Task[str]]] = {}
    gone = asyncio.Event()

    def signalled(sig: str) -> None:
        if (mine := served.get(own)) is not None:
            _on_signal(mine[0], mine[1], sig)
        if sig == "USR2":   # its keeper is gone: its own job is ending
            gone.set()

    ev_loop = asyncio.get_running_loop()
    ev_loop.add_signal_handler(signal.SIGTERM, signalled, "TERM")
    ev_loop.add_signal_handler(signal.SIGUSR2, signalled, "USR2")   # PR_SET_PDEATHSIG's: its keeper
    mine_batch: tuple[int, str | None] | None = None
    while not gone.is_set():
        watch.check()
        for req in read_requests(spool):
            key, batch, start = str(req["key"]), int(req["batch"]), req.get("batch_start")
            cur = served.get(key)
            if cur is not None and same_run(req, cur[0].batch, cur[0].batch_start):
                continue   # (a pid and its start both: a requeued run given the same pid is not the run served)
            if not pid_alive(batch, start):
                if cur is None:   # a job script gone before it was served: nothing to witness
                    drop_request(spool, key, batch, start)
                continue
            if cur is not None:   # a requeued run's request in place of the earlier run's: its agent goes
                cur[2].cancel()
            try:
                st = steward_of(req, host=hostname)
            except (KeyError, TypeError, ValueError) as exc:
                log.warning("a request it cannot read (%s): skipped", type(exc).__name__)
                drop_request(spool, key, batch, start)
                continue
            if key == own:
                st.early, mine_batch = early, (batch, start)
                st.timings["t_imported"] = time.time()
            st.telemetry_s = telemetry_period(cfg)
            if hosted and usable_credential(watch.path) is None:
                log.warning("no usable credential yet: %s waits for one", key)
            slot = Slot()
            task = asyncio.ensure_future(serve_steward(ex.beside(), st, steward_agent(st, watch, slot), slot,
                                                       f"hpcb-steward-{st.cancel_id}", watch, need_exp=False))
            served[key] = (st, slot, task)
        for key, (st, _slot, task) in list(served.items()):
            if task.done() and key != own:
                del served[key]
                drop_request(spool, key, st.batch, st.batch_start)
        if mine_batch is not None and not pid_alive(*mine_batch):
            break
        try:
            await asyncio.wait_for(gone.wait(), HOST_SCAN_S)
        except asyncio.TimeoutError:  # noqa: UP041 - the node's Python may be 3.10
            pass
    if (mine := served.get(own)) is not None:   # its own report: given SCRIPT_EXITED_S, never more
        await asyncio.wait({mine[2]}, timeout=SCRIPT_EXITED_S)
        drop_request(spool, own, mine[0].batch, mine[0].batch_start)
    log.info("its own job ended: this node's steward process ends; the other jobs' keepers start the next")
    os._exit(0)   # never a clean shutdown of the others' agents: their mailboxes stay open for the next process


ATTACH_STOP = 3   # an attach's exit status that tells job.sh's keeper to look no more: no node process can run here


def run_attach(kw: dict[str, Any], *, batch: int, host_ok: bool,
               early: list[tuple[str, float]]) -> int:   # pragma: no cover
    """A job's steward (job.sh, step 6): its request into its node's spool, then — a node process runs: it serves the
    request at its next look; none, and this job may carry one (`host_ok`, the footprint rule): this process becomes
    it (`take_host`, one at a time); else the job's steward starts once a job that may carry the node's process starts
    one here. counterpart.json and the credential are read, and the exchange's client is loaded, only once it becomes
    the node process, so a keeper's look costs a small Python start. Returns its exit status:
    0 — its request handed over, or not this time (the spool or the lock not made, an I/O error: said with its errno,
    and the keeper's next look tries again) — or ATTACH_STOP (no spool can be named here, or the facility home's
    filesystem takes no lock at all — said once, and no node process ever starts: fails safe), which ends its looks."""
    name = node_name()
    try:
        spool = node_spool(name)
    except OSError as exc:   # a full home, an NFS error: not this time — the keeper's next look tries again
        log.warning("this node's spool could not be made this time (%s): tried again at the next look",
                    _errname(exc))
        return 0
    req = make_request({**kw, "batch": batch}, os.environ, keeper=os.getppid())
    if spool is None or req is None:
        log.warning("no spool on this node (its name %r): no steward for this job", name)
        return ATTACH_STOP
    try:
        write_request(spool, req)
    except OSError as exc:
        log.warning("this job's request could not be written this time (%s): tried again at the next look",
                    _errname(exc))
        return 0
    if host_alive(spool):
        return 0   # this node's steward process takes it at its next look
    if not host_ok:
        log.info("no steward process runs on this node yet, and this job is too small to carry one: its steward "
                 "starts once a job that may carry it starts one here")
        return 0
    fd = take_host(spool)
    if fd is None:
        return 0   # another job's attach took it a moment ago (it serves this request too), or not this time (logged)
    if fd == NO_LOCK:
        log.warning("the facility home takes no lock (%s): no node may be sure it alone serves its stewards, so none "
                    "does — no steward for this job", os.path.join(spool, "host.lock"))
        return ATTACH_STOP
    cfg = read_config()
    watch = CredentialWatch(credential_path(), {})
    log.info("this job carries its node's steward process (%s): it serves every job's steward here", name)
    asyncio.run(_host_main(cfg, watch, spool, str(req["key"]), name, early,
                           hosted=cfg["exchange"] == DEFAULT_EXCHANGE_URL))
    return 0


def run_steward(argv: list[str]) -> int:   # pragma: no cover
    """The steward role: PR_SET_PDEATHSIG first; a SIGTERM before its agent is up remembered; its settings
    (`parse_steward_args`); its job from the environment (none: it does not start). Then either, `--attach` (a job's),
    its request into its node's shared process (`run_attach`, which reads nothing more until it becomes that process)
    — or its own process (a block's): its exchange client, the credential kept in a dict it reads again
    (`CredentialWatch`), its `Steward`, registered as `hpcb-steward-<id>`. Whatever goes wrong is one line in its log:
    the job runs regardless. With the hosted exchange it registers only with a usable credential (one past its stated
    expiry is never used), and waits for one; `--cred-wait-s` (a facility endpoint's block) trusts only a credential
    whose expiry is stated beside it. Returns its exit status (an attach's: `run_attach`)."""
    die_with_parent()
    early: list[tuple[str, float]] = []
    signal.signal(signal.SIGTERM, lambda _s, _f: early.append(("TERM", time.time())))
    kw = parse_steward_args(argv)
    need_exp = bool(kw.pop("cred_wait_s") or 0.0)
    attach, batch, host_ok = kw.pop("attach"), kw.pop("batch"), kw.pop("host_ok")
    if job_identity(os.environ) is None:
        print("hpc-bridge steward: no job to witness (neither SLURM_JOB_ID nor PBS_JOBID is set): it does not start",
              file=sys.stderr)
        return 0
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    redact_logs()   # basicConfig's handler too: the last line
    try:
        if attach:
            return run_attach(kw, batch=int(batch), host_ok=bool(host_ok), early=early)
        t_imported = time.time()
        cfg = read_config()
        hosted = cfg["exchange"] == DEFAULT_EXCHANGE_URL
        watch = CredentialWatch(credential_path(), {})
        st = Steward(**kw, host=socket.gethostname(), early=early,
                     interface=plain_interface(os.environ.get(INTERFACE_VAR)))
        st.timings["t_imported"] = t_imported
        st.telemetry_s = telemetry_period(cfg)
        asyncio.run(_steward_main(cfg, watch, st, hosted=hosted, need_exp=need_exp))
    except Exception as exc:  # noqa: BLE001 - a steward that cannot run costs the job nothing: one line, then gone
        log.warning("the steward stops (no steward for this job from here): %s", why(exc))
    return 0


# ================================================================================================================
# The sampler role: a multi-node job's other nodes (#395; vault `Planned/Node telemetry.md` §1c)
# ================================================================================================================
# job.sh starts one on EVERY node of a multi-node job by its scheduler's own launcher
# (hpc_bridge.sched_jobs.sampler_lines), so the scheduler ends it with the job. It samples its node as a steward does
# (`swarm_samples` over a `JobNode`) into the job's mailbox, naming the steward it stands beside (`lead`, from
# steward.state), and says the services its job names on its node (`Advertiser`). With telemetry off only those are
# left to say, so it waits, with no connection to the exchange, until one is named there. The one on the steward's
# node, and a second one on any node, idles. Its ends (`JobEnd`): its launcher's death (PDEATHSIG), the payload's exit
# code, the steward's report or silence, the walltime. Otherwise it idles, never gone early (a launcher may end a step
# when one task exits).

LEAD_SILENT_S = 300.0     # its job's steward silent this long (steward.state unchanged), by this node's clock: it ends
SAMPLER_LOOK_S = 5.0      # how often it looks at its job's end
SAMPLER_SLACK_S = 120.0   # this long past its job's walltime (from the job script's start), it ends
_TASK = re.compile(r"^[A-Za-z0-9_-]{0,64}$")   # an array task's index


def parse_sampler_args(argv: list[str]) -> dict[str, Any]:
    """The sampler role's settings, as job.sh passes them: ids and paths only."""
    p = argparse.ArgumentParser(prog="counterpart.py --role sampler", allow_abbrev=False)
    p.add_argument("--mailbox", required=True, type=_uuid)   # the job's (its steward's)
    p.add_argument("--record", required=True)
    p.add_argument("--dir", required=True)                   # beside job.sh
    p.add_argument("--lead", required=True)                  # the node its job script runs on (`uname -n` there)
    p.add_argument("--walltime-s", required=True, type=_positive)
    p.add_argument("--t0", type=_lenient_time)
    p.add_argument("--task", default="")
    p.add_argument("--whole-node", action="store_true")
    a = p.parse_args(argv)
    if not _TASK.match(a.task):
        p.error(f"--task {a.task!r} is not an array task's index")
    return {"mailbox": a.mailbox, "record": a.record, "dir": a.dir, "lead": a.lead, "walltime_s": a.walltime_s,
            "t0": a.t0, "task": a.task, "whole_node": a.whole_node}


class JobEnd:
    """What a sampler's node can tell of its job's end (`why()`, None while it runs; never raises): the markers beside
    job.sh — any there at all, as job.sh removes an earlier run's before it launches the samplers (so a payload that
    ends before a sampler starts still ends it) —, its steward's silence (steward.state's signature unchanged, timed by
    this node's monotonic clock), the walltime. `lead`: the steward's agent id."""

    def __init__(self, dir: str, task: str = "", *, t0: float | None, walltime_s: float,  # noqa: A002
                 clock: Callable[[], float] = time.time, mono: Callable[[], float] = time.monotonic,
                 silent_s: float = LEAD_SILENT_S) -> None:
        s = f".{task}" if task else ""
        self.exit_path, self.done_path, self.state_path = (os.path.join(dir, n + s) for n in (
            "exit_code", "steward.done", "steward.state"))
        self.clock, self.mono, self.silent_s = clock, mono, float(silent_s)
        self._state = Steward._signature(self.state_path)
        self._since = mono()   # the steward's last word, or this sampler's start
        self.end_at = (t0 if t0 is not None else clock()) + float(walltime_s) + SAMPLER_SLACK_S
        self.lead: str | None = None
        if self._state is not None:
            self.lead = self._lead()
        self.ended: str | None = None

    def _lead(self) -> str | None:
        try:
            with open(self.state_path) as fh:
                return str(uuid.UUID(str(json.loads(fh.read(READ_MAX))["agent"])))
        except (OSError, ValueError, TypeError, KeyError):
            return self.lead

    def why(self) -> str | None:
        for path, words in ((self.exit_path, "its command exited"), (self.done_path, "its steward reported its end")):
            if Steward._signature(path) is not None:
                return words
        sig, now = Steward._signature(self.state_path), self.mono()
        if sig != self._state:
            self._state, self._since = sig, now
            if sig is not None:
                self.lead = self._lead()
        elif now - self._since >= self.silent_s:
            return f"its steward has said nothing for {int(self.silent_s)} s"
        if self.clock() >= self.end_at:
            return "its walltime has passed"
        return None


def idle(end: JobEnd, why_idle: str, sleep: Callable[[float], None] = time.sleep) -> int:
    """Sample nothing until the job ends (`JobEnd.why`); never gone early."""
    log.info("this sampler idles (%s) until its job ends", why_idle)
    while (w := end.why()) is None:
        sleep(SAMPLER_LOOK_S)
    end.ended = w
    log.info("its job is ending (%s): the sampler ends", w)
    return 0


def take_node(dir: str, host: str, task: str = "") -> int | None:  # noqa: A002
    """This node's one sampler for its job: `sampler.<host>[.<task>].lock` beside job.sh (flock, never waited on, held
    for life). None: another holds it (pbsdsh on a job whose chunks share a node). NO_LOCK (no lock to take): sample."""
    import errno
    import fcntl

    try:
        fd = os.open(os.path.join(dir, f"sampler.{host}{'.' + task if task else ''}.lock"), os.O_RDWR | os.O_CREAT,
                     0o600)
    except OSError:
        return NO_LOCK
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        os.close(fd)
        return None if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EACCES) else NO_LOCK
    return fd


class JobNode:
    """One other node of a multi-node job, as `swarm_samples` samples it (its own process's cgroup is its job's there),
    and the one action it answers (`status`)."""

    def __init__(self, *, mailbox: str, record: str, dir: str, host: str, lead: str | None, task: str = "",  # noqa: A002
                 whole_node: bool = False, env: Mapping[str, str] | None = None,
                 clock: Callable[[], float] = time.time, interface: str | None = None) -> None:
        self.id = ""
        self.mailbox, self.record, self.host, self.lead = mailbox, record, host, lead
        self.dir = dir   # its job's directory
        self.interface = interface   # what its facility's workers use, as its launch says (`fabric_host`)
        self.whole_node = bool(whole_node)
        self.parent: int | None = os.getpid()
        self.telemetry_s: float | None = None
        self.stopped = False
        ident = job_identity(os.environ if env is None else env) or {}
        self.scheduler: str | None = ident.get("scheduler")
        self.job: str | None = ident.get("job")
        self.task: str | None = task or ident.get("task")
        self.cancel_id: str | None = ident.get("cancel_id")
        self.clock = clock
        self.seq = 0
        self._seq_lock = threading.Lock()

    @property
    def metrics_at(self) -> tuple[str, str]:
        """Where its job's ranks on THIS node may write their own numbers (`read_metrics`): beside its steward's node's
        file, by this node's name."""
        return os.path.join(self.dir, METRICS_DIR), metrics_name(self.host, self.task)

    @property
    def services_at(self) -> tuple[str, str]:
        """Where a command of the job on this node may name the services it runs here (`read_services`): job.sh's own
        file on the first node, and one a rank names from `HPCB_SERVICES_DIR` on another."""
        return os.path.join(self.dir, SERVICES_DIR), metrics_name(self.host, self.task)

    def sample_event(self, body: Mapping[str, Any]) -> dict[str, Any] | None:
        """A steward's sample's shape plus `lead`; None before it is registered or knows its steward, or once ending."""
        return self._event("sample", {k: v for k, v in body.items() if k in SAMPLE_FIELDS})

    def services_event(self, body: Mapping[str, Any]) -> dict[str, Any] | None:
        """The services its job names on this node (`Advertiser`'s body, only SERVICES_FIELDS), as a sample is said."""
        return self._event("services", {k: v for k, v in body.items() if k in SERVICES_FIELDS})

    def _event(self, kind: str, body: Mapping[str, Any]) -> dict[str, Any] | None:
        if self.stopped or not self.id or not self.lead:
            return None
        with self._seq_lock:
            self.seq += 1
            seq = self.seq
        return {"v": 1, "kind": kind, "agent": self.id, "seq": seq, "t": self.clock(), "record": self.record,
                "scheduler": self.scheduler, "job": self.job, "task": self.task, "host": self.host, "lead": self.lead,
                **body}

    def act(self, action: Any, args: Any) -> dict[str, Any]:
        if action == "status":
            return {"agent": self.id, "record": self.record, "host": self.host, "lead": self.lead, "job": self.job,
                    "task": self.task, "seq": self.seq, "t": self.clock()}
        return {"refused": f"no action {action!r}: a node sampler answers status only"}


def sampler_agent(jn: JobNode, end: JobEnd, watch: CredentialWatch) -> type[Agent]:
    """Its agent class (one instance per run, over the same `jn`: `_sampler_main`): `take_samples`
    (`swarm_samples` into the job's mailbox) and `watch_end` (`JobEnd.why` off the event loop, and the credential read
    again when rewritten, every SAMPLER_LOOK_S; its job ending shuts it down), which also looks at its node's services,
    and pushes them when they change (`Advertiser`)."""
    services = Advertiser(jn)

    class JobNodeSampler(Agent):
        kind = "hpcb_sampler.JobNodeSampler"

        def loops(self) -> tuple[Callable[[asyncio.Event], Awaitable[None]], ...]:
            return self.take_samples, self.watch_end

        async def call(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
            return await serve(jn, name, args)

        async def take_samples(self, shutdown: asyncio.Event) -> None:
            jn.id = self.agent_id
            try:
                await swarm_samples(jn, lambda ev: push_event(self, jn.mailbox, ev, timeout=CALL_S), shutdown)
            except Exception as exc:  # noqa: BLE001 - never its end
                log.warning("its samples stop: %s", why(exc))

        async def _services(self, body: dict[str, Any]) -> bool:
            ev = jn.services_event(body)
            return ev is not None and await push_event(self, jn.mailbox, ev, timeout=CALL_S)

        async def watch_end(self, shutdown: asyncio.Event) -> None:
            try:
                await self._until_its_end(shutdown)
            finally:
                services.stop()

        async def _until_its_end(self, shutdown: asyncio.Event) -> None:
            while not shutdown.is_set():
                ending = None
                try:
                    watch.check()
                    ending = await asyncio.to_thread(end.why)   # stats on the shared filesystem
                except Exception as exc:  # noqa: BLE001 - looked at again
                    log.warning("its job's end could not be read: %s", why(exc))
                jn.lead = end.lead or jn.lead
                if ending is not None:
                    jn.stopped, end.ended = True, ending
                    log.info("its job is ending (%s): the sampler ends", ending)
                    self.agent_shutdown()
                    return
                services.turn(self._services)
                try:
                    await asyncio.wait_for(shutdown.wait(), SAMPLER_LOOK_S)
                except asyncio.TimeoutError:  # noqa: UP041 - the node's Python may be 3.10
                    pass

    return JobNodeSampler


def own_output(argv: list[str]) -> None:
    """Its stdout and stderr onto its own log beside job.sh (`sampler.<host>[.<task>].log`, by its `--dir` and `--task`
    as given), else /dev/null — never its job's own output files (a TM task's, pbsdsh's, go to the user's .o and .e):
    an argparse error, a traceback or a warning lands in its log."""
    def opt(name: str) -> str:
        try:
            return argv[argv.index(name) + 1]
        except (ValueError, IndexError):
            return ""

    task = opt("--task") if _TASK.match(opt("--task")) else ""
    path = os.path.join(opt("--dir"), f"sampler.{node_name()}{'.' + task if task else ''}.log") if opt("--dir") else ""
    try:
        fd = os.open(path or os.devnull, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    except OSError:
        fd = os.open(os.devnull, os.O_WRONLY)
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.flush()
        except (OSError, ValueError):
            pass
    os.dup2(fd, 1)
    os.dup2(fd, 2)
    if fd > 2:
        os.close(fd)


def ready_before(ready: Callable[[], bool], end: JobEnd, sleep: Callable[[float], None] = time.sleep) -> bool:
    """`ready` looked at every SAMPLER_LOOK_S until it holds. False: its job is ending first."""
    while not ready():
        if (w := end.why()) is not None:
            log.info("its job is ending (%s) before it could sample: the sampler ends", w)
            return False
        sleep(SAMPLER_LOOK_S)
    return True


async def _sampler_main(ex: Exchange, jn: JobNode, end: JobEnd, watch: CredentialWatch, name: str) -> None:
    """The sampler's agent, registered as `name` and run until its job ends: through refused credentials
    (`run_through_refusals`), as the same agent, its `seq` and what it has said of its node's services going on. While
    it waits for a newer one its job's end ends it, as at any other time (`JobEnd`). Any other error is raised."""
    cls = sampler_agent(jn, end, watch)
    uid: str | None = None   # its id once it is registered, kept: every run is the same agent's

    def waiting() -> bool:
        end.ended = end.why()
        if end.ended is not None:
            log.info("its job is ending (%s): the sampler ends", end.ended)
        return end.ended is None

    async def run() -> str:
        """One run: `refused`, `over`, or an error raised."""
        nonlocal uid
        try:
            if uid is None:
                uid = await register(ex, cls, name, tries=REGISTER_TRIES)
            _REFUSED.discard(uid)
            await AgentRun(ex, cls(), uid, name).complete()
            return "refused" if uid in _REFUSED and not jn.stopped else "over"
        except Exception as exc:
            if refused(exc):   # (or, its job ending, its own shutdown's last calls)
                return "over" if jn.stopped else "refused"
            raise

    async def newer(rejected: str | None) -> bool:
        return await newer_credential(watch, rejected, waiting)

    await run_through_refusals(ex, run, newer, lambda: jn.id)


def run_sampler(argv: list[str]) -> int:   # pragma: no cover
    """The sampler role: PDEATHSIG first, its output onto its own log beside job.sh (`own_output`); counterpart.json not
    to be read: gone at once, on every node; idle on its steward's node or as a second one. With telemetry off
    (counterpart.json names no period) it has nothing to say until its job names a service on its node, and waits for
    that (or for telemetry turned on) before it connects. Then it waits for its steward's id (and a
    usable credential on the hosted exchange) and runs as `hpcb-sampler-<job>-<host>` until its job ends
    (`_sampler_main`), idling if it cannot. Returns 0 (main()'s 1 if anything escapes)."""
    die_with_parent(orphan_exits=False)
    own_output(argv)
    kw = parse_sampler_args(argv)
    host, task = node_name(), kw["task"]
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    redact_logs()
    try:
        cfg = read_config()
        period = telemetry_period(cfg)
    except (OSError, ValueError) as exc:
        log.info("counterpart.json could not be read (%s): nothing to sample, the sampler ends", type(exc).__name__)
        return 0
    end = JobEnd(kw["dir"], task, t0=kw["t0"], walltime_s=kw["walltime_s"])
    if host == kw["lead"]:
        return idle(end, "its job's steward samples this node: its job script runs here")
    if take_node(kw["dir"], host, task) is None:
        return idle(end, "another sampler of this job samples this node")
    try:
        jn = JobNode(mailbox=kw["mailbox"], record=kw["record"], dir=kw["dir"], host=host, lead=None, task=task,
                     whole_node=kw["whole_node"], interface=plain_interface(os.environ.get(INTERFACE_VAR)))
        jn.telemetry_s = period
        if period is None:
            switch, services = telemetry_switch(period), os.path.join(*jn.services_at)
            log.info("telemetry is off (counterpart.json names no period): this sampler waits until its job names a "
                     "service on this node")
            if not ready_before(lambda: os.path.lexists(services) or switch.period() is not None, end):
                return 0
        watch = CredentialWatch(credential_path(), {})
        hosted = cfg.get("exchange") == DEFAULT_EXCHANGE_URL

        def knows() -> bool:
            watch.check()
            return end.lead is not None and not (hosted and usable_credential(watch.path) is None)

        if not ready_before(knows, end):
            return 0
        jn.lead = end.lead
        log.info("this sampler samples its node beside its job's steward (agent %s)", end.lead)
        asyncio.run(_sampler_main(connect(cfg, watch), jn, end, watch,
                                  f"hpcb-sampler-{jn.cancel_id or kw['record']}-{host}"))
    except Exception as exc:  # noqa: BLE001 - one line; then it idles until its job ends
        log.warning("this sampler stopped sampling: %s", why(exc))
    return idle(end, "it could not go on sampling") if end.ended is None else 0


# ---- the role, and main --------------------------------------------------------------------------------------------

ROLES = {"swarm": run_swarm, "steward": run_steward, "sampler": run_sampler}   # each role this build has


def role_of(argv: list[str]) -> tuple[str, list[str]]:
    """The role this launch names (`--role`), and the rest of its arguments: the role's own, ids and paths, for its
    parser. None named reads as `swarm` (a swarm's job script names none). A role this build does not have refuses to
    start: argparse's error, saying so, and exit status 2 — before counterpart.json or the credential is read."""
    p = argparse.ArgumentParser(prog="counterpart.py", add_help=False, allow_abbrev=False)
    p.add_argument("--role", default="swarm")
    a, rest = p.parse_known_args(argv)
    if a.role not in ROLES:
        p.error(f"no role {a.role!r} in this counterpart (its roles: {', '.join(ROLES)}): it does not start")
    return str(a.role), rest


def main(argv: list[str] | None = None) -> int:   # pragma: no cover
    """The role's start, its logs redacted (`redact_logs`) — what escapes a role is logged through them too, said by
    `why`, its traceback redacted: exit status 1. Otherwise the role's own status (a steward's attach: ATTACH_STOP ends
    its keeper's looks), else 0. `--fabric-host` is no role but a question: its one line is `fabric_host`'s answer,
    which job.sh gives its command as HPCB_FABRIC_HOST (an older build of this file refuses it: exit status 2)."""
    args = list(argv) if argv is not None else sys.argv[1:]
    if args == ["--fabric-host"]:
        print(fabric_host(os.environ.get(INTERFACE_VAR)), file=sys.stdout)
        return 0
    redact_logs()
    role, rest = role_of(args)
    try:
        rc = ROLES[role](rest)
    except Exception as exc:   # logged through the redacted handlers, never the interpreter's own print
        logging.getLogger("hpc_bridge.counterpart").error("the %s role stops: %s", role, why(exc), exc_info=True)
        return 1
    return rc if isinstance(rc, int) else 0


if __name__ == "__main__":   # pragma: no cover
    raise SystemExit(main())
