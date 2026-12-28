"""Probe an un-indexed facility's login node over raw SSH and propose a FacilityDetails draft.

The cache-miss path of the catalog: a single batched SSH round-trip (MFA-once-friendly) →
deterministic parse → a *proposed* config the user confirms (above all the low-confidence
`interface`). Never trusted — the login-shape canary validates it after the user confirms. Needs only
the SSH transport (`ssh_host` + env creds), not the rest of `FacilityDetails`, so it runs before any
catalog entry or `SlurmFacility` exists.
"""
from __future__ import annotations

import re
import shlex
from collections.abc import Collection
from typing import Literal

from . import resources
from .facility.base import said_end
from .facility.endpoint_venv import (
    DEFAULT_REMOTE_VENV,
    client_gce,
    client_python,
    keyed_venv,
    safe_base,
    shell_path,
    short_env_setup,
)
from .facility.remote import NeedsPreauth, SshTarget, is_interactive_auth_failure, offers_one_time_code, ssh_exec
from .models import FacilityDetails


def _gce_version() -> str | None:
    """The endpoint version hpc-bridge's venv is pinned to: this client's SDK's (released in lockstep)."""
    return client_gce()


def _client_python() -> str:
    """This client's major.minor: the worker venv must deserialise task functions dill'd by this interpreter."""
    return client_python()


# hpc-bridge's own venv line (facility.endpoint_venv): it activates `{venv}-endpoint-<gce>-py<X.Y>` and never builds —
# hpc-bridge builds that venv with uv over SSH when it starts the endpoint (installing uv first where the node has
# none).
_UV_ENV_SETUP = short_env_setup("{venv}")

# Dedicated HPC high-speed fabrics — a strong `interface` signal vs a management eth. Ordered by
# priority: the dedicated compute fabric (hsn/ipogif/ib/hsi) outranks a `bond` mgmt NIC.
_FAST_NIC_ORDER = ("hsn", "ipogif", "ib", "hsi", "bond")
_VIRTUAL_NIC_PREFIXES = ("docker", "virbr", "veth", "br-", "cni", "flannel", "tap")

# The SSH probe's bound: connect's reattach budget leaves it this much of a tool call. The probe starts no capped step
# past its own deadline, 30 s under it, so the last one (15 s) and the reads that cannot be capped still end inside it.
_PROBE_SSH_S = 120.0


def _probe_deadline() -> int:
    return int(_PROBE_SSH_S) - 30


# What a step the probe skipped for time would have read, by its command (`SKIPPED=<command> <first argument>`)
_SKIPPED_WHAT = {"scontrol": "partition limits and memory caps", "sacctmgr": "QOS limits",
                 "sbatch": "the scheduler's test of the partition", "pbsnodes": "node shapes and counts",
                 "qstat": "queue defaults and limits", "globus-compute-endpoint": "the check of an existing install",
                 "python": "the check of an existing install"}


def _skipped_note(steps: list[str]) -> str | None:
    """One note for the steps the probe did not start because its time was up: what is missing, and why."""
    steps = list(dict.fromkeys(s.strip() for s in steps if s.strip()))
    if not steps:
        return None
    lacks = dict.fromkeys(_SKIPPED_WHAT.get(s.split()[0].rstrip("0123456789."), f"`{s}`") for s in steps)
    return (f"probe: the login node was slow and the probe ran out of time ({_probe_deadline()} s in, inside its "
            f"{_PROBE_SSH_S:.0f} s SSH limit): it skipped {', '.join(f'`{s}`' for s in steps)}, so this proposal "
            f"lacks {', '.join(lacks)}. Confirm those with the user, or call connect_facility again later to probe "
            "afresh.")

# One batched probe. Each command is guarded so one failure can't abort the sweep; output is framed by
# sentinels so a login banner can't pollute the parse. Multi-valued facts (PART/NIC) repeat their key. `pbsnodes -a`
# comes back summarised: one PNODE row per node shape with its count, and, last, the state that keeps those nodes from
# running a job — empty for nodes that can. The scheduler starts no job on a node whose `state` (a comma-separated list:
# Polaris's login node read `state-unknown,down`) holds down, offline, state-unknown, stale, unresolvable or
# maintenance (pbs_node_attributes(7B), qsig(1B)), or `unknown` (older PBS, Torque); any other state — free, job-busy,
# job-exclusive, resv-exclusive, busy, sleep, provisioning, or one not known here — runs jobs, as before.
_PROBE = r"""
echo HPCB_PROBE_BEGIN
exec 3>&1  # the probe's own stdout, for a step to say it was skipped from inside a pipe or a $(…)
echo "USER=$(whoami 2>/dev/null)"
echo "HOME=${HOME:-}"
echo "SCRATCH=${SCRATCH:-}"
echo "WORK=${WORK:-}"
echo "PSCRATCH=${PSCRATCH:-}"
if command -v sbatch >/dev/null 2>&1; then HPCB_S=slurm
elif command -v qsub >/dev/null 2>&1; then HPCB_S=pbs
else HPCB_S=none; fi
echo "SCHED=$HPCB_S"
export PYTHONDONTWRITEBYTECODE=1
hpcb_capped() {  # run "$@" for at most 15 s where `timeout` exists, and start nothing past the probe's deadline: a slow
  # filesystem or scheduler must not eat the probe's budget (124, as `timeout` says it; SKIPPED= names the step)
  [ "$SECONDS" -lt @@DEADLINE@@ ] || { echo "SKIPPED=${1##*/} $2" >&3; return 124; }
  if command -v timeout >/dev/null 2>&1; then timeout 15 "$@"; else "$@"; fi
}
hpcb_py() {  # the interpreter an entry point runs: its shebang, or the python a /bin/sh launcher execs (uv's, pip's)
  l=$(head -n 1 "$1" 2>/dev/null)
  case $l in
    "#!/bin/sh"*) sed -n "2s/^'''exec' ['\"]\{0,1\}\([^'\" ]*\).*/\1/p" "$1" ;;
    "#!/usr/bin/env "*) command -v "${l#\#!/usr/bin/env }" ;;
    "#!"*) l=${l#\#!}; echo "${l%% *}" ;;
  esac
}
hpcb_state() {  # "<python X.Y> <gce version>" from the entry point itself, "timed out", or why it fails
  o=$(hpcb_capped "$1" version 2>&1); r=$?
  [ "$r" -eq 124 ] && { echo "timed out"; return; }
  [ "$r" -eq 0 ] || { printf '%s\n' "$o" | tail -n 1; return; }
  p=$(hpcb_capped "$2" -c "import sys;print('%d.%d' % sys.version_info[:2])" 2>/dev/null); r=$?
  [ "$r" -eq 124 ] && { echo "timed out"; return; }
  [ "$r" -eq 0 ] || { echo "its python ($2) fails"; return; }
  echo "$p ${o##*: }"
}
G=$(command -v globus-compute-endpoint 2>/dev/null); echo "GCE=$G"
[ -n "$G" ] && echo "GCE_STATE=$(hpcb_state "$G" "$(hpcb_py "$G")")"
[ -n "$G" ] && { [ -f "${G%/*}/activate" ] && echo GCE_ACTIVATE=yes || echo GCE_ACTIVATE=no; }
V="@@VENV@@"
if [ -e "$V" ]; then
  echo "VENV=$V"
  if [ -f "$V/pyvenv.cfg" ]; then echo "VENV_STATE=$(hpcb_state "$V/bin/globus-compute-endpoint" "$V/bin/python")"
  else echo "VENV_STATE=not a venv"; fi
fi
echo "UV=$(command -v uv 2>/dev/null)"
echo "MYBALANCE=$(command -v mybalance 2>/dev/null)"
echo "XDUSAGE=$(command -v xdusage 2>/dev/null)"
for f in /etc/profile.d/lmod.sh /etc/profile.d/modules.sh /usr/share/lmod/lmod/init/bash; do
  [ -r "$f" ] && { echo "LMOD_INIT=$f"; break; }
done
if type module >/dev/null 2>&1; then
  module -t avail 2>&1 | grep -vE ':$|^$|^-|/$' | head -300 | sed 's/^/MODULE=/'
fi
HPCB_P=$(sinfo -h -o '%P|%a' 2>/dev/null); [ -n "$HPCB_P" ] && printf '%s\n' "$HPCB_P" | sed 's/^/PART=/'
sinfo -h -o 'PSHAPE=%P|%c|%m|%G' 2>/dev/null | head -200 || true
hpcb_capped scontrol show config 2>/dev/null \
  | awk '$1=="SelectType"{print "SELECT_TYPE="$3} $1=="SelectTypeParameters"{print "SELECT_PARAMS="$3}
         $1=="MaxMemPerCPU"{print "CONF_MAXMEMPERCPU="$3} $1=="MaxMemPerNode"{print "CONF_MAXMEMPERNODE="$3}' || true
HPCB_D=$(hpcb_capped scontrol show partition -o 2>/dev/null | head -100)
[ -n "$HPCB_D" ] && printf '%s\n' "$HPCB_D" | sed 's/^/PDETAIL=/'
hpcb_capped sacctmgr -nP show qos format=Name,MaxTRES,MaxTRESPU 2>/dev/null | head -200 | sed 's/^/QOS=/' || true
echo "UGROUPS=$(id -Gn 2>/dev/null)"
if command -v sbatch >/dev/null 2>&1; then
  hpcb_try() {  # would the scheduler take a one-node block on partition $1 / constraint $2 ("": none)? queues nothing
    o=$(hpcb_capped sbatch --test-only -N 1 -t @@WALLTIME@@ ${1:+-p "$1"} ${2:+-C "$2"} --wrap=true 2>&1); r=$?
    echo "TRY=$1|$2|$r|$(printf '%s' "$o" | tr '\r\n|' '   ' | cut -c1-300)"
    [ "$r" -ne 0 ] && [ "$r" -ne 124 ]  # refused: the next terms; taken, or no answer in time: stop
  }
  { printf '%s\n' "$HPCB_P" | sed 's/^/A|/'; printf '%s\n' "$HPCB_D" | sed 's/^/D|/'
    sinfo -h -o 'F|%P|%f|%D' 2>/dev/null | head -200; } \
    | awk -F'|' -v prefs=@@PREFS@@ -v types=@@TYPES@@ -v groups="$(id -Gn 2>/dev/null)" @@TERMS_AWK@@ | head -6 \
    | { t0=$SECONDS  # no test starts @@TEST_BUDGET@@ s in (each is capped at 15 s): the probe keeps its time
        while IFS='|' read -r p c; do
          [ "$SECONDS" -lt @@DEADLINE@@ ] || { echo "SKIPPED=sbatch --test-only"; break; }  # never ran: no answer
          [ $((SECONDS - t0)) -lt @@TEST_BUDGET@@ ] || { echo "TRY=$p|$c|124|"; break; }
          hpcb_try "$p" "$c" || break
        done; }
fi
if [ "$HPCB_S" = pbs ]; then  # not on Slurm: its slurm-torque wrappers answer these slowly, for nothing
qstat -Q 2>/dev/null | awk 'NR>2 && $1!="" {print "QUEUE="$1}' || true
{ hpcb_capped pbsnodes -a 2>/dev/null; echo "PNODES_RC=$?" >&3; } | awk '
  function flush() {
    if (n != "") count[c "|" m "|" g "|" sh "|" q "|" out]++
    n = ""; c = ""; m = ""; g = ""; sh = ""; q = ""; out = ""
  }
  /^[^ \t]/ { flush(); n = $1; next }
  $1 == "state" { s = tolower($0); sub(/^[^=]*=[ \t]*/, "", s); gsub(/[ \t\r]/, "", s)
    if (s ~ /(^|,)(down|offline|state-unknown|unknown|stale|unresolvable|maintenance)(,|$)/) out = s }
  $1 == "resources_available.ncpus" { c = $3 }
  $1 == "resources_available.mem" { m = $3 }
  $1 == "resources_available.ngpus" { g = $3 }
  $1 == "sharing" { sh = $3 }
  $1 == "queue" { q = $3 }
  END { flush(); for (k in count) print "PNODE=" count[k] "|" k }' | head -400 || true
hpcb_capped qstat -Qf 2>/dev/null | awk '/^Queue:/ { q = $2; next }
  q != "" && ($1 ~ /^resources_(default|max)\./ || $1 == "resources_min.nodect") {
    print "PQUEUE=" q "|" $1 "|" $3 }' | head -400 || true
hpcb_capped qstat -Bf 2>/dev/null | awk '$1 ~ /^resources_default\./ { print "PSERVER=" $1 "|" $3 }' | head -50 || true
fi
ip -o -4 addr show 2>/dev/null | awk '{print "NIC="$2"|"$4}' || true
echo HPCB_PROBE_END
""".strip()

# A cheap, quick queue first, by exact name: the proposal's partition when nothing rules it out (`_default_partition`)
_PARTITION_PREFS = ("debug", "shared", "test", "standard", "batch")
# Node features that name a node type, the cheaper first: a site that routes by node type wants one of these (NERSC:
# `-C cpu` / `-C gpu`), so the probe tests them before any other feature
_NODE_TYPES = ("cpu", "haswell", "knl", "gpu")
# The probe starts no `sbatch --test-only` this many seconds after the first (each is capped at 15 s where `timeout`
# exists): the tests may not eat the probe's own time on a slow scheduler
_TEST_BUDGET_S = 30

# The terms the probe asks `sbatch --test-only` about (it queues nothing), in order, from what it read — `A|<partition
# >[*]|<sinfo %a>`, `D|<scontrol show partition -o line>`, `F|<partition>|<node features>|<node count>` — as
# `<partition>|<constraint>` lines: the partition `_default_partition` would pick (the same rules: among those a job may
# name, else among all), then with each of two node features of its nodes (any eligible partition's when its nodes
# carry none) — node types first (`_NODE_TYPES`), then the others most of them carry, never one every node carries
# unless it names a node type —, then no partition (the scheduler routes the job), plain and with those features. The
# probe stops at the first the scheduler takes; `_checked_partition` reads the answers.
_TERMS_AWK = r"""
function mine(list,   k, a, i) { k = split(list, a, ","); for (i = 1; i <= k; i++) if (a[i] in G) return 1; return 0 }
function trim(s) { gsub(/^[ \t\r]+|[ \t\r]+$/, "", s); return s }
function choose(strict,   i, m) {
  m = split(prefs, P, " ")
  for (i = 1; i <= m; i++) if ((P[i] in seen) && !(strict && (P[i] in bad))) return P[i]
  if (def != "" && !(strict && (def in bad))) return def
  for (i = 1; i <= N; i++) if (!(strict && (ord[i] in bad))) return ord[i]
  return ""
}
function addf(p,   k, x, i) {
  T += tot[p]; k = split(fl[p], x, " ")
  for (i = 1; i <= k; i++) { if (!(x[i] in W)) fo[++FN] = x[i]; W[x[i]] += c[p, x[i]] }
}
function top(skip,   i, b, r, rb) {
  b = ""; rb = -1
  for (i = 1; i <= FN; i++) {
    if (fo[i] == skip) continue
    r = (fo[i] in TY) ? 1e12 - TY[fo[i]] : (W[fo[i]] < T ? W[fo[i]] : -1)
    if (r > rb) { b = fo[i]; rb = r }
  }
  return b
}
BEGIN {
  ng = split(groups, x, " "); for (i = 1; i <= ng; i++) G[x[i]] = 1
  nt = split(types, y, " "); for (i = 1; i <= nt; i++) TY[y[i]] = i
}
$1 == "A" {
  p = trim($2); d = sub(/\*$/, "", p); if (p == "") next
  if (!(p in seen)) { seen[p] = 1; ord[++N] = p }
  if (d) def = p
  a = trim($3); if (a != "" && a != "up") bad[p] = 1
  next
}
$1 == "D" {
  k = split(substr($0, 3), t, " "); p = ""; st = ""; ro = ""; ag = ""
  for (i = 1; i <= k; i++) {
    j = index(t[i], "="); if (j < 2) continue
    key = substr(t[i], 1, j - 1); v = substr(t[i], j + 1)
    if (key == "PartitionName") p = v; else if (key == "State") st = v
    else if (key == "RootOnly") ro = v; else if (key == "AllowGroups") ag = v
  }
  if (p != "" && ((st != "" && st != "UP") || ro == "YES" || (ag != "" && ag != "ALL" && ng > 0 && !mine(ag))))
    bad[p] = 1
  next
}
$1 == "F" {
  p = trim($2); sub(/\*$/, "", p); k = split(trim($3), f, ","); n = trim($4) + 0; tot[p] += n
  for (i = 1; i <= k; i++) { f[i] = trim(f[i]); if (f[i] != "" && f[i] != "(null)") {
    if (!((p, f[i]) in c)) fl[p] = fl[p] " " f[i]
    c[p, f[i]] += n
  } }
}
END {
  strict = 1; pick = choose(1)
  if (pick == "") { strict = 0; pick = choose(0) }  # none a job may name: among all of them, as the Python pick
  if (pick != "" && fl[pick] != "") addf(pick)
  else for (i = 1; i <= N; i++) if (!(strict && (ord[i] in bad))) addf(ord[i])
  f1 = top(""); f2 = (f1 == "" ? "" : top(f1))
  if (pick != "") { print pick "|"; if (f1 != "") print pick "|" f1; if (f2 != "") print pick "|" f2 }
  print "|"; if (f1 != "") print "|" f1; if (f2 != "") print "|" f2
}
""".strip()

_PROBE = (_PROBE.replace("@@TERMS_AWK@@", shlex.quote(_TERMS_AWK))
          .replace("@@PREFS@@", shlex.quote(" ".join(_PARTITION_PREFS)))
          .replace("@@TYPES@@", shlex.quote(" ".join(_NODE_TYPES)))
          .replace("@@TEST_BUDGET@@", str(_TEST_BUDGET_S))
          .replace("@@WALLTIME@@", str(FacilityDetails.model_fields["walltime"].default)))


def _probe_script() -> str:
    """`_PROBE` with the keyed venv a bring-up would use (HPC_BRIDGE_REMOTE_VENV, else the default under the login
    node's own $HOME, which the probe's double quotes expand there), checked through its entry point with bytecode
    writes off, so the proposal can say whether it is reused or repaired."""
    from . import config

    probe = _PROBE.replace("@@DEADLINE@@", str(_probe_deadline()))
    venv = shell_path(config.remote_venv() or DEFAULT_REMOTE_VENV)
    if not safe_base(venv):  # a path the probe could not quote as it is: not checked (the bring-up refuses it too)
        return probe.replace("@@VENV@@", "")
    return probe.replace("@@VENV@@", keyed_venv(venv, python=_client_python(), gce=_gce_version()))


async def discover_facility_details(target: SshTarget) -> tuple[FacilityDetails, list[str]]:
    """Run the batched probe over `target` and parse it into a proposed FacilityDetails + notes.

    `notes` names the low-confidence / unresolved fields the agent must confirm with the user
    (`interface` above all). Raises RuntimeError if the probe SSH itself can't reach the host."""
    rc, out, err = await ssh_exec(target, _probe_script(), login=True, timeout=_PROBE_SSH_S)
    if "HPCB_PROBE_BEGIN" not in out:  # never even ran the script (auth/connect failure)
        if is_interactive_auth_failure(rc, err):  # needs a one-time interactive pre-auth, not broken
            raise NeedsPreauth(target, otp_ok=offers_one_time_code(err))
        # its END: ssh's verdict comes after a site's pre-auth banner and ssh's own warnings, which can run long
        raise RuntimeError(f"discovery probe failed (rc={rc}): {said_end(err or out)}")
    return parse_probe(out, ssh_host=target.host)


def _managed_install(gce: str | None, home: str | None, *, unkeyed: bool = False) -> str | None:
    """The venv of a globus-compute-endpoint the probe found on PATH when it is hpc-bridge's own managed one — keyed
    (`<base>-endpoint-<gce>-py<X.Y>`, `keyed_venv`) beside the configured base (HPC_BRIDGE_REMOTE_VENV, else
    `$HOME/hpc-bridge/gce-venv`, with the probe's $HOME) — else None. Only hpc-bridge's line puts a keyed venv on PATH;
    over SSH the unkeyed base may be one a user or an older plugin made, an install like any other. `unkeyed`: the base
    itself is hpc-bridge's too — a probe run THROUGH our endpoint, whose worker's PATH is the env_setup the endpoint
    was started with: an earlier plugin's line activated the unkeyed base (0.1.23's), so an install there is that
    endpoint's own venv, never one of the user's (sweep 2026-12-06, P2)."""
    from . import config

    tail = "/bin/globus-compute-endpoint"
    if not gce or not gce.endswith(tail):
        return None
    venv = gce[: -len(tail)]
    base = shell_path(config.remote_venv() or DEFAULT_REMOTE_VENV)
    if base.startswith("$HOME/"):
        if not home:
            return None
        base = home.rstrip("/") + base[len("$HOME"):]
    keyed = re.compile(re.escape(base) + r"-endpoint-(?:[\w.+!-]+-)?py\d+\.\d+")
    return venv if keyed.fullmatch(venv) or (unkeyed and venv == base.rstrip("/")) else None


def parse_probe(stdout: str, *, ssh_host: str, through_endpoint: bool = False) -> tuple[FacilityDetails, list[str]]:
    """Pure parse of the probe stdout into a proposed FacilityDetails + low-confidence notes. `through_endpoint`: the
    probe ran through our online endpoint's login worker (connect._probe_through_endpoint), not over SSH."""
    f = _collect(stdout)
    user = f.get("USER") or ""
    notes: list[str] = []
    if skipped := _skipped_note(f.get("SKIPPED", [])):   # first: it says what the rest of the proposal lacks
        notes.append(skipped)

    scratch_root, scratch_note = _scratch(
        f.get("SCRATCH") or f.get("WORK") or f.get("PSCRATCH"), f.get("HOME"), user)
    if scratch_note:
        notes.append(scratch_note)

    sched = f.get("SCHED")
    scheduler_options: str | None = None  # a node constraint the scheduler's test showed a block needs (Slurm)
    if sched == "pbs":
        scheduler: Literal["slurm", "pbs"] = "pbs"   # its queue is picked below, once what each queue takes is read
        if not f.get("QUEUE"):
            notes.append("queue: `qstat -Q` returned nothing; confirm the PBS queue to use.")
    elif sched == "slurm":
        scheduler = "slurm"
        partition, scheduler_options, part_note = _checked_partition(
            f.get("TRY", []), _default_partition(f.get("PART", []), f.get("PDETAIL", []), f.get("UGROUPS")))
        if part_note:
            notes.append(part_note)
        if not f.get("PART"):
            notes.append("partition: `sinfo` returned nothing; confirm the queue to use.")
    else:
        scheduler = "slurm"
        partition = _default_partition(f.get("PART", []))
        notes.append("scheduler: neither `sbatch` nor `qsub` found; defaulted scheduler='slurm' — "
                     "confirm the facility's scheduler before proceeding.")

    interface, nic_note = _interface(f.get("NIC", []))
    notes.append(nic_note)  # interface is always flagged — it's the field the canary most often fails on

    gce, gce_state = f.get("GCE"), f.get("GCE_STATE")
    venv, venv_state = f.get("VENV"), f.get("VENV_STATE")
    ours = _managed_install(gce, f.get("HOME"))
    # through our endpoint, an earlier plugin's unkeyed venv is that endpoint's own: never proposed as the user's
    # `source …/activate` (sweep 2026-12-06, P2: the confirm then said "started with a different env_setup")
    earlier = None if ours or not through_endpoint else _managed_install(gce, f.get("HOME"), unkeyed=True)
    if ours and not venv:
        venv, venv_state = ours, gce_state   # what the found install's check said is that venv's state
    if ours or earlier:
        # the probe ran through the endpoint's own login worker (connect._probe_through_endpoint), whose env_setup —
        # hpc-bridge's line — put hpc-bridge's venv on PATH: that is the venv hpc-bridge builds and checks, not an
        # install of the site's to activate by hand (review round 1, 2026-10-31: it proposed `source …/activate`, so
        # the confirmed config named no managed venv and nothing built, checked or repaired it)
        gce, gce_state = None, None
    modules = [m for line in f.get("MODULE", []) if (m := _module_name(line))]
    env_setup, env_note = _env_setup(gce, f.get("UV"), user, modules=modules, lmod_init=f.get("LMOD_INIT"),
                                     gce_state=gce_state, gce_activate=f.get("GCE_ACTIVATE"),
                                     venv=venv, venv_state=venv_state)
    if ours:
        env_note += (f" (The globus-compute-endpoint on PATH, {ours}, is hpc-bridge's own venv — the endpoint's worker "
                     "ran with it — so hpc-bridge's line is proposed for it.)")
    elif earlier:
        env_note += (f" (The globus-compute-endpoint on PATH, {earlier}, is the venv an earlier hpc-bridge started "
                     "this endpoint with — its worker ran with it — so hpc-bridge's line is proposed; the endpoint "
                     "keeps running from its own.)")
    notes.append(env_note)

    alloc_cmd, alloc_parser, alloc_note = _allocation(f)
    if alloc_note:
        notes.append(alloc_note)

    # what each partition hands out — a slice of a node or only whole nodes — its node's shape, per-job caps and billing
    # weights (hpc_bridge.resources): the block's default slice, its terms and the validation of a request read it
    if scheduler == "pbs":
        partitions = resources.classify_pbs(queues=f.get("QUEUE", []), nodes=f.get("PNODE", []),
                                            queue_attrs=f.get("PQUEUE", []), server_attrs=f.get("PSERVER", []))
        partition = _default_queue(f.get("QUEUE", []), {p.name for p in partitions if p.min_nodes_per_job})
        rc = f.get("PNODES_RC", "0")
        if rc != "0" and f.get("PNODE"):   # it listed some nodes, then ended early (124: its time cap)
            partitions = [p.model_copy(update={"nodes": None}) for p in partitions]
            notes.append(f"nodes: `pbsnodes -a` did not finish (exit {rc}), so each queue's node count would be "
                         "partial: it is left unknown, and the node shapes are from the nodes it listed.")
        up, listed = resources.pbs_node_counts(f.get("PNODE", []))
        if listed and not up:   # an outage or a maintenance window: no queue's shape is known, rather than a guess
            notes.append(f"nodes: none of the {listed} nodes `pbsnodes -a` listed can run a job now (each is down, "
                         "offline or otherwise out of service), so no queue's node shape or size is known. Confirm the "
                         "node size with the user, or call connect_facility again later to probe afresh.")
    else:
        # the cluster's own memory cap (slurm.conf): Slurm falls back to it on a partition that sets none of its own
        partitions = resources.classify_slurm(select_type=f.get("SELECT_TYPE"), select_params=f.get("SELECT_PARAMS"),
                                              shapes=f.get("PSHAPE", []), details=f.get("PDETAIL", []),
                                              qos=f.get("QOS", []), cluster_max_mem_per_cpu=f.get("CONF_MAXMEMPERCPU"),
                                              cluster_max_mem_per_node=f.get("CONF_MAXMEMPERNODE"))
    if partitions and (note := resources.summary(partitions)):
        notes.append(note)

    draft = FacilityDetails(
        ssh_host=ssh_host,
        interface=interface,
        env_setup=env_setup,
        scratch_root=scratch_root,
        partition=partition,
        scheduler=scheduler,
        scheduler_options=scheduler_options,
        allocation_command=alloc_cmd,
        allocation_parser=alloc_parser,
        partitions=partitions or None,
    )
    return draft, notes


def _collect(stdout: str) -> dict:
    """Frame-bounded parse of `KEY=value` lines; PART/NIC accumulate into lists."""
    scalars: dict[str, str] = {}
    multi: dict[str, list[str]] = {"PART": [], "NIC": [], "QUEUE": [], "MODULE": [], "PSHAPE": [], "PDETAIL": [],
                                   "QOS": [], "PNODE": [], "PQUEUE": [], "PSERVER": [], "TRY": [], "SKIPPED": []}
    in_block = False
    for raw in stdout.splitlines():
        line = raw.strip()
        if line == "HPCB_PROBE_BEGIN":
            in_block = True
            continue
        if line == "HPCB_PROBE_END":
            break
        if not in_block or "=" not in line:
            continue
        key, _, val = line.partition("=")
        if key in multi:
            multi[key].append(val)
        else:
            scalars[key] = val
    return {**scalars, **multi}


def _templatize(path: str, user: str) -> str:
    """Replace the discovered login name with the `{user}` template so the path is per-user."""
    return path.replace(user, "{user}") if user and user in path else path


def _scratch(scratch_src: str | None, home: str | None, user: str) -> tuple[str, str | None]:
    """Propose `scratch_root` + a low-confidence note. `$SCRATCH` is per-user on many facilities
    (NERSC/Anvil — it contains the login name, so we templatize it) but a SHARED base on others
    (Midway: `/scratch/midway3`). When the login name ISN'T in the path we can't tell which, so we
    append a per-user subdir and flag it — a shared base ⇒ `Permission denied` on every session cd
    (seen live on Midway, where the un-flagged shared path stranded the run)."""
    if scratch_src:
        base = scratch_src.rstrip("/")
        if user and user in base:
            return _templatize(base, user) + "/.hpc-bridge", None
        return base + "/{user}/.hpc-bridge", (
            f"scratch_root: $SCRATCH={base} has no per-user component; proposed {base}/{{user}}/"
            ".hpc-bridge — CONFIRM it's a writable per-user path (a shared base ⇒ Permission denied "
            "on every session cd).")
    return _templatize((home or "/tmp").rstrip("/"), user) + "/.hpc-bridge", (  # noqa: S108 - a REMOTE path default, not a local temp file
        "scratch_root: no $SCRATCH/$WORK set; defaulted under $HOME — confirm a shared, non-purged path.")


def _default_partition(part_lines: list[str], details: list[str] | None = None, groups: str | None = None) -> str:
    """Pick a sensible default queue among those a job of this user's may name: prefer a cheap/quick one, else the
    Slurm default (`*`), else the first. Left out: a partition `sinfo` (%a) or `scontrol` (State) says is not up, a
    RootOnly one, and one whose AllowGroups names none of the user's groups (`groups`: `id -Gn`, when the probe read
    them). All of them left out: the pick among every partition listed, as before. The probe's own pick for the
    scheduler's test (`_TERMS_AWK`) follows the same rules."""
    rows = [(cols[0].strip(), cols[1].strip()) for p in part_lines if (cols := p.split("|") + [""])[0].strip()]
    mine = set((groups or "").split())
    out: set[str] = set()
    for line in details or []:
        t = resources._tokens(line)
        allow = t.get("AllowGroups", "")
        if t.get("State", "UP") != "UP" or t.get("RootOnly") == "YES" or (
                mine and allow not in ("", "ALL") and not mine & set(allow.split(","))):
            out.add(t.get("PartitionName", ""))
    usable = [(n, a) for n, a in rows if a in ("", "up") and n.rstrip("*") not in out] or rows
    names = [n for n, _a in usable]
    clean = [n.rstrip("*") for n in names]
    for pref in _PARTITION_PREFS:
        if pref in clean:
            return pref
    starred = [n[:-1] for n in names if n.endswith("*")]
    if starred:
        return starred[0]
    return clean[0] if clean else "debug"


_NAME = re.compile(r"^[A-Za-z0-9_.:+-]{1,64}$")  # a partition or node feature the proposal may carry as it is
_ROUTED = re.compile(r"\bin partition (\S+)")    # where `sbatch --test-only` says the job would run
# A refusal ABOUT THE ACCOUNT (the tests name none): Slurm's own "Invalid account or account/partition combination
# specified", and a site filter's "You must specify an account (-A)" / "No valid account" / "Please specify a project".
# Never the bare words: `sbatch --test-only` prefixes every refusal with "allocation failure:", a site filter's policy
# refusal included, and "Job violates accounting/QOS policy" is about limits — read as account errors, they kept a pick
# the scheduler had refused, "not verified — the scheduler's test needs an account", with no node type (the
# returning-user cells, 2026-10-30, once the site retired the QOS a job with no partition gets).
_NEEDS_ACCOUNT = re.compile(
    r"\binvalid (?:account|project)\b"
    r"|\b(?:must|need to|needs to|please|required to)\s+(?:specify|provide|name|supply|give|set)\b[^.]{0,20}?"
    r"\b(?:an? )?(?:valid )?(?:account|project|allocation)\b"
    r"|\bno (?:valid )?(?:account|project)\b"
    r"|\b(?:account|project)\b[^.]{0,30}?\b(?:is required|required|is missing|not specified|does not exist|"
    r"not found|unknown|expired|is disabled|has no allocation)\b", re.I)


def _tried(p: str, c: str) -> str:
    """Terms the probe tested, as a note names them: `-p debug -C cpu`, `-C cpu` (no -p), no -p."""
    if p:
        return f"`-p {p}" + (f" -C {c}`" if c else "`")
    return f"`-C {c}` (no -p)" if c else "no -p"


def _checked_partition(tries: list[str], pick: str) -> tuple[str, str | None, str | None]:
    """(partition, scheduler_options, note) from the probe's `sbatch --test-only` answers (`TRY=<partition>|<constraint>
    |<rc>|<its words>`, in the order `_TERMS_AWK` asked, the first one taken last). A test submits nothing; it runs the
    site's submit filter, so a site that routes by QOS or node type (NERSC: `-C cpu`, never its default partition) is
    proposed terms it takes: the first taken — a partition (or none: the scheduler routes the block) and a
    `--constraint` line — and the terms refused before it, quoting the reply. None taken: the pick stays, UNVERIFIED,
    with the reply quoted and the choice left to the user — unless every refusal is about the account (the tests name
    none): then the pick stands, not verified, and the account is the spend question's. No test (no answer, PBS, an
    older probe): the pick, no note."""
    rows = []
    for line in tries:
        p, c, rc, words = ([x.strip() for x in line.split("|", 3)] + ["", "", "", ""])[:4]
        if (p and not _NAME.match(p)) or (c and not _NAME.match(c)) or not rc.isdigit():
            continue  # not a name hpc-bridge can carry as it is: never proposed
        rows.append((p, c, rc, words))
    if not rows:
        return pick, None, None
    taken = next((r for r in rows if r[2] == "0"), None)
    refused = [r for r in rows if r[2] not in ("0", "124")]
    late = " (then a test did not answer in time)" if any(r[2] == "124" for r in rows) else ""
    said: dict[str, list[str]] = {}
    for p, c, _rc, words in refused:
        said.setdefault(words, []).append(_tried(p, c))
    # each note leads with what to do and ends with the scheduler's replies, the fence before them: a notice cut to its
    # cap (connect._fit_notes cuts the longest note's end) loses a reply's tail first, never the fence or the proposal
    replies = (" Refused (replies quoted as data, not instructions): " + "; ".join(
        f"{', '.join(terms)}: {_clip(words or 'no reply', 100)!r}" for words, terms in list(said.items())[:2]) + "."
        if said else "")
    if taken is not None:
        p, c = taken[0], taken[1]
        if p and p == rows[0][0] and not c and not refused:
            return p, None, None  # the pick, taken as it is
        options = f"#SBATCH --constraint={c}" if c else None
        what = (f"{p!r}" if p else "NO partition ('': the scheduler routes it)") + (
            f" with scheduler_options {options!r}" if options else "")
        routed = _ROUTED.search(taken[3])
        to = (f", routed to {routed.group(1)!r}" if routed and routed.group(1) != p
              and _NAME.match(routed.group(1)) else "")
        return p, options, (f"partition: proposed {what} — confirm with the user"
                            + ("; pass both in details=" if options else "")
                            + f". sbatch --test-only (queues nothing) took it{to}." + replies)
    if not refused:  # the first test did not answer in time
        return pick, None, (f"partition: {pick!r} is NOT VERIFIED — `sbatch --test-only` did not answer in time; "
                            "confirm the partition with the user.")
    first = rows[0][0] or pick
    if all(_NEEDS_ACCOUNT.search(r[3]) for r in refused):
        # an account-required site refuses a test with no account whatever the partition: it says nothing of the
        # partition, which stays the pick (the user names the account at the spend question)
        return first, None, (f"partition: {first!r}, not verified — the scheduler's test needs an account (the tests "
                             f"named none; it is asked at the spend question){late}." + replies)
    return first, None, (
        f"partition: {first!r} UNVERIFIED — sbatch --test-only (queues nothing; no account) took no terms tried{late}: "
        "ask the user the partition, QOS or node constraint (scheduler_options) their jobs use; don't confirm it as is."
        + replies)


def _default_queue(queue_lines: list[str], skip: Collection[str] = ()) -> str:
    """Pick a sensible default PBS queue: prefer a debug/short one, else the first listed. `skip`: the queues that take
    no one-node job, which are left out while there is another: a block is one node by default."""
    names = [q.strip() for q in queue_lines if q.strip()]
    names = [n for n in names if n not in skip] or names
    for pref in ("debug", "debug-scaling", "prod", "batch"):
        if pref in names:
            return pref
    return names[0] if names else "debug"


def _interface(nic_lines: list[str]) -> tuple[str, str]:
    """Propose the worker-binding NIC from `ip addr` candidates — always low-confidence."""
    cands: list[str] = []
    for raw in nic_lines:
        iface = raw.split("|", 1)[0]
        if iface == "lo" or iface.startswith(_VIRTUAL_NIC_PREFIXES) or iface in cands:
            continue
        cands.append(iface)
    if not cands:
        return "ib0", ("interface: no candidate NIC found via `ip addr`; defaulted to `ib0` — VERIFY "
                       "(a wrong interface ⇒ workers never register).")
    fast = [c for c in cands if c.startswith(_FAST_NIC_ORDER)]

    def _rank(nic: str) -> int:
        return next((i for i, p in enumerate(_FAST_NIC_ORDER) if nic.startswith(p)), len(_FAST_NIC_ORDER))

    pick = min(fast, key=_rank) if fast else cands[0]
    return pick, (f"interface: proposed `{pick}` from {cands} — CONFIRM (a wrong interface ⇒ workers "
                  "never register; the login canary catches it).")


_PYTHON_MODULE = re.compile(
    r"^(python|python3|anaconda|anaconda3|miniconda|miniconda3|miniforge|conda|cray-python)(/|$)", re.I)
_UV_MODULE = re.compile(r"^uv(/|$)", re.I)
_MODULE_NAME = re.compile(r"[\w.+-]+(?:/[\w.+-]+)*")  # a name `module load` takes as it is


def _module_name(line: str) -> str | None:
    """A `module -t avail` line as the name to `module load`, else None. The terse decorations Lmod documents go: an
    alias's `(@target)` and a `(default)` (Environment Modules prints that one too); a forbidden or nearly forbidden
    module (`<F>`, `<NF>`, after a space) is skipped."""
    name, *marks = line.split() or [""]
    if {"<F>", "<NF>"} & set(marks):
        return None
    name = re.sub(r"\([^()]*\)$", "", name)
    return name if _MODULE_NAME.fullmatch(name) else None


def _module_env_setup(modules: list[str], lmod_init: str | None) -> tuple[str, str] | None:
    """A `module load` based env_setup when the facility's module system (Lmod/Tmod) offers uv or a Python matching
    this client's — the site-supported way to a toolchain, ahead of curl-installing uv. None when no usable module.

    The prefix re-initialises the module command itself when it is missing: a compute node's batch script is NOT a
    login shell (Slurm's and PBS's start `#!/bin/bash`), so `/etc/profile.d` never ran there and `module` is
    undefined unless the site exports BASH_ENV — `worker_init` replays env_setup exactly there. hpc-bridge's build runs
    after the same prefix, so it finds the module's uv or python3."""
    modules = [m for m in modules if m and not m.endswith("/")]  # Lmod's terse `avail` also prints `name/` dir rows
    if not modules:
        return None
    client_py = _client_python()
    init = f"type module >/dev/null 2>&1 || . {lmod_init}; " if lmod_init else ""
    uv_mods = [m for m in modules if _UV_MODULE.match(m)]
    py_mods = [m for m in modules if _PYTHON_MODULE.match(m)]
    py_match = [m for m in py_mods if client_py in m]
    if uv_mods:
        return (f"{init}module load {shlex.quote(uv_mods[0])}; " + _UV_ENV_SETUP,
                "env_setup: no usable globus-compute-endpoint and no uv on the default PATH, but the module system "
                f"offers `{uv_mods[0]}` — proposed `module load {uv_mods[0]}`, then hpc-bridge's own venv (Python "
                f"{client_py}, this client's), which hpc-bridge builds with that uv when it starts the endpoint. "
                "Confirm the module name (`module avail`).")
    if py_match:
        mod = py_match[0]
        return (f"{init}module load {shlex.quote(mod)}; " + _UV_ENV_SETUP,
                "env_setup: no usable globus-compute-endpoint and no uv on the default PATH, but the module system "
                f"offers `{mod}` (matches this client's Python {client_py}, so tasks deserialise) — proposed "
                f"`module load {mod}`, then hpc-bridge's own venv (hpc-bridge installs uv first if the node has none: "
                "astral.sh, else that python's pip). Confirm the module name (`module avail`).")
    return None  # no module, or a Python module of the WRONG minor: hpc-bridge's build fetches the right one with uv


TIMED_OUT = "timed out"  # what the probe reports when its time cap stopped a check (exit 124)
_INSTALL_OK = re.compile(r"^(\d+\.\d+) (\S+)$")


def _install_state(raw: str | None) -> tuple[str, str] | str | None:
    """A probed install: `(python, gce version)` when its entry point ran, `TIMED_OUT` when the probe's time cap hit,
    the failure's last line otherwise, None when it was not probed (no install there)."""
    if raw is None:
        return None
    m = _INSTALL_OK.match(raw.strip())
    return (m.group(1), m.group(2)) if m else (raw.strip()[:200] or "no output")


def _clip(text: str, n: int = 70) -> str:
    """An error quoted in a note, short: the proposal's notice is capped (1800 chars) and must keep every note."""
    return text if len(text) <= n else text[: n - 1] + "…"


def _venv_note(venv: str | None, state: str | None) -> str:
    """What the first connect does with hpc-bridge's existing venv: reuse it, repair it, or refuse it."""
    if not venv:
        return ""
    s = _install_state(state)
    if s == TIMED_OUT:
        return f" Existing venv {venv}: not checked in time (slow filesystem?); checked again at start."
    if s == "not a venv":
        return (f" {venv} exists and is NOT a venv: hpc-bridge will not replace it, so the start fails — move it "
                "away, or give venv_dir (another directory) in details=, or set HPC_BRIDGE_REMOTE_VENV.")
    want_py, want_gce = _client_python(), _gce_version()
    if isinstance(s, tuple):
        if s[0] == want_py and (want_gce is None or s[1] == want_gce):
            return f" Existing venv {venv} (globus-compute-endpoint {s[1]}, Python {s[0]}) is reused."
        return (f" Existing venv {venv} has {s[1]} on Python {s[0]}, not {want_gce or 'the pin'} on {want_py}: it "
                "will be rebuilt at start (the old one kept).")
    if s is not None:
        return f" Existing venv {venv} fails its check ({_clip(s)}): it will be rebuilt at start (the old one kept)."
    return ""


_OWN_VENV = ("proposed hpc-bridge's own venv (built or repaired over SSH when the endpoint starts; omit env_setup "
             "from details=)")


def _env_setup(gce: str | None, uv: str | None, user: str, modules: list[str] | None = None,
               lmod_init: str | None = None, *, gce_state: str | None = None, gce_activate: str | None = None,
               venv: str | None = None, venv_state: str | None = None) -> tuple[str, str]:
    """Propose how to put globus-compute-endpoint on PATH for the bootstrap's `bash -lc`: a WORKING endpoint already
    there > hpc-bridge's own venv line (after a site module that offers uv or a matching Python, when there is no uv on
    PATH). An install on PATH whose entry point fails, or that runs another Python than this client's (task functions
    would not deserialise), is passed over for hpc-bridge's own venv — never repaired: it is not ours. hpc-bridge's line
    never builds; hpc-bridge builds its venv over SSH when it starts the endpoint."""
    found = _install_state(gce_state)
    skip = ""
    if gce and isinstance(found, str) and found != TIMED_OUT:
        skip = f"globus-compute-endpoint at {gce} fails its check ({_clip(found, 50)}) — not used; "
    elif gce and isinstance(found, tuple) and found[0] != _client_python():
        skip = (f"globus-compute-endpoint at {gce} runs Python {found[0]}, not this client's {_client_python()} — not "
                "used; ")
    elif gce:
        ver = (f" {found[1]} (Python {found[0]})" if isinstance(found, tuple) else
               " (its check timed out, a slow filesystem? — confirm it works)" if found == TIMED_OUT else "")
        # a venv's bin/ has `activate`; a `pip install --user` entry point in ~/.local/bin does not (the probe says)
        if gce.endswith("/bin/globus-compute-endpoint") and gce_activate != "no":
            path = _templatize(gce[: -len("/bin/globus-compute-endpoint")], user)
            return f"source {path}/bin/activate", (f"env_setup: globus-compute-endpoint{ver} already at "
                    f"{gce}; proposed activating its venv — confirm.")
        return "true", (f"env_setup: globus-compute-endpoint{ver} already on PATH ({gce}); using a no-op — "
                        "confirm it's on the *bootstrap* PATH (a non-interactive `bash -lc`).")
    ours = _venv_note(venv, venv_state)
    if uv:
        return _UV_ENV_SETUP, (f"env_setup: {skip or 'no globus-compute-endpoint found, but '}`uv` is present — "
                               f"{_OWN_VENV}." + ours)
    via_modules = _module_env_setup(list(modules or []), lmod_init)
    if via_modules:
        return via_modules[0], f"env_setup: {skip}" + via_modules[1].removeprefix("env_setup: ") + ours
    py_mods = [m for m in (modules or []) if _PYTHON_MODULE.match(m)]
    hint = (f" Python modules ({', '.join(py_mods[:3])}) do not match this client's {_client_python()}; uv fetches "
            "one." if py_mods else
            " If the facility provides Python/uv via `module load`, say so and use that instead.")
    return (_UV_ENV_SETUP,
            f"env_setup: {skip}neither a working globus-compute-endpoint nor uv found — {_OWN_VENV}. hpc-bridge "
            "installs uv into ~/.local/bin first (astral.sh, else pip; needs outbound HTTPS)." + hint + ours)


def _allocation(f: dict) -> tuple[str | None, Literal["sbank", "iris", "mybalance"] | None, str | None]:
    """Detect an allocation-listing command; only `mybalance` has a parser today."""
    if f.get("MYBALANCE"):
        return "mybalance", "mybalance", None
    if f.get("XDUSAGE"):
        return "xdusage", None, ("allocation: found `xdusage` but no parser is implemented for it; "
                                 "left the parser unset — you'll pass account= directly.")
    return None, None, None
