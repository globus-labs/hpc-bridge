"""Pure builders for the harness' cluster-side commands (`setup`/teardown/log capture).

Everything here is a string — no SSH, no SDK — so it is unit-testable and so the ONE rule this
module enforces is auditable: **the harness never touches jobs or endpoints that aren't this
run's.** Teardown used to `scancel -u $(whoami)` and delete every `hpc-bridge-*` endpoint the pool
user owned, on the assumption that concurrent runs use distinct users. That assumption broke
(see pool.py) and one run's teardown killed another's blocks mid-task. Now:

- endpoints are stopped/deleted BY NAME — this run's `HPC_BRIDGE_ENDPOINT_NAME` only;
- a Globus Compute endpoint's blocks are cancelled by the `uep.<eid>` StdOut marker Parsl writes under the UEP dir,
  for this run's endpoint uuid(s) only;
- with NO endpoint uuid known, cancel NOTHING (and say so) rather than fall back to user-wide.
"""
from __future__ import annotations

import re
import shlex
import subprocess
import sys
from pathlib import Path
from typing import Any

# A working endpoint CLI on the pool user's node: the first hpc-bridge venv under ~/hpc-bridge whose entry point runs —
# the keyed ones (`gce-venv-endpoint-<gce>-py<X.Y>`, newest version first, `sort -V`), then the unkeyed `gce-venv` that
# plugins up to 0.1.23 built — skipping builds in progress (`.build.*`) and moved-aside ones (`.broken.*`,
# `.failed.*`). The same candidates and skips as the plugin's teardown (hpc_bridge.facility.endpoint_venv.find_script),
# but not its order: the plugin tries the venv its endpoint was started with first, which the harness does not know.
# Any working CLI can stop/delete an endpoint by name, so the order only picks among working ones. Prints the entry
# point's path (nothing when none runs); `GCE` is that, quoted, as a drop-in for the old fixed path.
GCE_FIND = (
    'for d in $(ls -d "$HOME"/hpc-bridge/gce-venv-endpoint-* 2>/dev/null | sort -rV) "$HOME/hpc-bridge/gce-venv"; do '
    "case $d in (*.build.*|*.broken.*|*.failed.*|*.lock|*.old.*) continue;; esac; "
    '"$d/bin/globus-compute-endpoint" version >/dev/null 2>&1 && { echo "$d/bin/globus-compute-endpoint"; break; }; '
    "done"
)
GCE = f'"$({GCE_FIND})"'


def plugin_versions(repo_root: Path | None = None) -> tuple[str, str]:
    """(endpoint version, Python X.Y) the plugin under test keys its endpoint venv by: the SDK pin in pyproject.toml (the
    jail's locked install) and the Python of the repo's `.venv` (`uv run` serves the plugin from it), else this
    interpreter's. A scenario that plants something in that venv needs its exact path."""
    root = repo_root or Path(__file__).resolve().parents[3]
    m = re.search(r'"globus-compute-sdk==([\w.]+)"', (root / "pyproject.toml").read_text())
    gce = m.group(1) if m else "unknown"
    py = f"{sys.version_info.major}.{sys.version_info.minor}"
    venv_py = root / ".venv" / "bin" / "python"
    if venv_py.exists():
        try:
            out = subprocess.run([str(venv_py), "-c", "import sys;print('%d.%d' % sys.version_info[:2])"],
                                 capture_output=True, text=True, timeout=30, check=False).stdout.strip()
        except Exception:  # noqa: BLE001 - an unusable .venv: this interpreter's version stands
            out = ""
        py = out if re.fullmatch(r"\d+\.\d+", out) else py
    return gce, py


def keyed_endpoint_venv(gce: str, python: str) -> str:
    """The plugin's keyed endpoint venv on a cluster whose home is `$HOME` (the default `{venv}`), as a remote path."""
    return f"$HOME/hpc-bridge/gce-venv-endpoint-{gce}-py{python}"


def locked_globus_sdk(repo_root: Path | None = None) -> str | None:
    """The globus-sdk version uv.lock pins: the one the plugin co-pins in the endpoint venv it builds."""
    root = repo_root or Path(__file__).resolve().parents[3]
    m = re.search(r'^name = "globus-sdk"\nversion = "([^"]+)"', (root / "uv.lock").read_text(), re.M)
    return m.group(1) if m else None


def build_endpoint_venv_cmd(gce: str, python: str, sdk: str | None = None) -> str:
    """Make sure the keyed venv exists and runs, built as the plugin builds it (relocatable, no package cache, files
    copied, globus-sdk co-pinned, texttable pinned below 1.7.2; here in place, as a harness shortcut) — for a scenario
    that then plants a break in it. Leaves a working one as it is; one whose texttable breaks `list` (texttable 1.7.2,
    built 2026-10-18 on) is rebuilt here, or the plugin's own check would rebuild it and lose the planted break."""
    k = keyed_endpoint_venv(gce, python)
    reqs = f'"globus-compute-endpoint=={gce}"' + (f' "globus-sdk=={sdk}"' if sdk else "") + ' "texttable<1.7.2"'
    tt = ("import texttable as t; x = t.Texttable(); x.header(['a']); x.add_row(['b']); x._compute_cols_width(); "
          "x._width[0]")
    return (f'K="{k}"; "$K/bin/globus-compute-endpoint" version >/dev/null 2>&1 && '
            f'"$K/bin/python" -c "{tt}" >/dev/null 2>&1 || {{ rm -rf "$K"; '
            f'mkdir -p "$HOME/hpc-bridge" && uv venv -q --relocatable --no-cache --python {python} "$K" && '
            f'uv pip install -q --no-cache --link-mode=copy --python "$K/bin/python" {reqs}; }} && '
            '"$K/bin/globus-compute-endpoint" version')


def endpoint_uuid_cmd(endpoint_name: str) -> str:
    """Print this endpoint's registered uuid (from its endpoint.json), or nothing if unregistered."""
    ep = shlex.quote(endpoint_name)
    return (
        f'grep -o \'"endpoint_id": *"[^"]*"\' "$HOME/.globus_compute/"{ep}/endpoint.json 2>/dev/null '
        "| grep -oE '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}' | head -1"
    )


_ENDPOINT_ID = re.compile(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")


def _whole_ids(eids: list[str]) -> list[str]:
    """Those of `eids` that are a whole endpoint id. `uep.` and an empty one is in the marker of every endpoint's block, and
    a part of an id in more than one's."""
    return [e for e in eids if _ENDPOINT_ID.fullmatch(e)]


# `qstat -f` goes on in a next line, after a tab, where a line is long: the lines are joined before anything is looked for
_UNFOLD = "sed ':a;N;$!ba;s/\\n\\t//g'"


def scoped_cancel_cmd(scheduler: str, eids: list[str]) -> str:
    """Cancel ONLY the blocks of the endpoints `eids` (matched by their `uep.<eid>` marker). Never `-u`.

    For the blocks Globus Compute submitted: a facility endpoint's, and those an older hpc-bridge's endpoint left in a
    returning user's first session. A personal route's block is a job of hpc-bridge's own (`cancel_named_cmd`)."""
    eids = _whole_ids(eids)
    if not eids:
        return 'echo "cancel: no endpoint uuid known for this run — cancelling NOTHING (never user-wide)"'
    markers = shlex.quote(" ".join(f"uep.{e}" for e in eids))
    if scheduler == "pbs":
        # Only THIS pool user's jobs: `qstat -f` lists every user's where the server lets users read others' jobs
        # (`query_other_jobs`: Polaris, the fake `pbs_mep` profile), and a facility endpoint's uuid among the run's ids
        # matches the MAPPED account's block (its output lives under uep.<that uuid>) — a qdel the server refuses, which
        # this line used to report as "cancelled". The record's `Job_Owner = <user>@<host>` line scopes it (the `@`
        # keeps hpcbridge-test from matching hpcbridge-test-00); `qstat -f -u` would list nothing on PBS Pro.
        return _cancel_and_say(
            "qstat -f",
            f"{_UNFOLD} | awk -v m={markers} -v u=\"Job_Owner = $(whoami)@\" 'BEGIN{{RS=\"Job Id: \"; n=split(m,a,\" \")}} "
            "index($0,u){for(i=1;i<=n;i++) if(index($0,a[i])){print $1; break}}'", "qdel")
    # awk matches ANY of the markers and exits 0 on no-match (a `grep` would exit 1 under pipefail).
    return _cancel_and_say(
        'squeue -u "$(whoami)" -h -O "JobID:24,StdOut:1024"',
        f"awk -v m={markers} 'BEGIN{{n=split(m,a,\" \")}} {{for(i=1;i<=n;i++) if(index($0,a[i])){{print $1; break}}}}'", "scancel")


def _cancel_and_say(queue: str, pick: str, cancel: str, label: str = "") -> str:
    """Cancel the job ids that `pick` finds in what `queue` prints, and say in one line what came of it. A queue that cannot
    be read is not an empty one, and a refused or failed cancel is said as one, with the scheduler's words."""
    return (f'if queue=$({queue} 2>/dev/null); then ids=$(printf "%s\\n" "$queue" | {pick}); '
            f'if [ -z "$ids" ]; then echo "{label}cancelled: none"; '
            f'elif out=$({cancel} $ids 2>&1); then echo "{label}cancelled: $(echo $ids)"; '
            f'else echo "{label}cancel FAILED (rc=$?) for $(echo $ids): $(printf %s "$out" | tr "\\n" " " | cut -c1-200)"; fi; '
            f'else echo "{label}NOT KNOWN: the queue could not be read (rc=$?)"; fi')


def _own_jobs(scheduler: str) -> tuple[str, str]:
    """The queue, and what finds in it `<job id> <state> <name>` for each of this user's jobs named `hpcb-job-<…>`: those
    hpc-bridge submits itself (submit_job's, and the compute blocks of a personal route). The state is the scheduler's own
    letter(s)."""
    if scheduler == "pbs":   # `qstat -w` would cut the name to 15 columns; `qstat -f` may list other users' jobs
        return "qstat -f", (
            _UNFOLD + " | awk -v u=\"Job_Owner = $(whoami)@\" 'BEGIN{RS=\"Job Id: \"} "
            "index($0,u) && match($0,/Job_Name = hpcb-job-[0-9a-f]+/){name=substr($0,RSTART+11,RLENGTH-11); "
            "st=match($0,/job_state = [A-Z]/)?substr($0,RSTART+12,1):\"?\"; print $1,st,name}'")
    return "squeue -u \"$(whoami)\" -h -o '%i %t %j'", "awk '$3 ~ /^hpcb-job-/'"


def cancel_named_cmd(scheduler: str, names: list[str]) -> str:
    """Cancel ONLY the jobs of this user's named one of `names` (`hpcb-<ledger row id>`): those hpc-bridge submitted
    itself in this run, which no `uep.<eid>` marker finds. Never every `hpcb-job-*`: another run's, on the same account,
    has the same kind of name. One that is ending already is let be. Prints one line, `HPCB_OWN_JOBS <outcome>`."""
    queue, own = _own_jobs(scheduler)
    want = shlex.quote(" ".join(names))
    pick = (f"awk -v m={want} 'BEGIN{{n=split(m,a,\" \"); for(i=1;i<=n;i++) want[a[i]]=1}} "
            "($3 in want) && $2 != \"CG\" && $2 != \"E\" {print $1}'")
    return _cancel_and_say(queue, f"{own} | {pick}", "qdel" if scheduler == "pbs" else "scancel", "HPCB_OWN_JOBS ")


def cancel_own_since_cmd(scheduler: str, since: str) -> str:
    """Cancel each job hpc-bridge submitted as this user since `since` (UTC, `YYYYmmddHHMMSS`): `hpcb-job-<…>`, and a
    swarm's `hpcb-swm-<…>`. For a cell that was abandoned: the ledger that names its jobs is in its container, and nothing in
    the queue says whose they are but their user and their time. An earlier run's jobs are left and named, and so is one with
    no time to read; one that is ending is let be. Prints one or two lines, `HPCB_OWN_JOBS <outcome>`."""
    if scheduler == "pbs":   # `qstat -f` lists everybody's jobs, and prints `ctime = Sat Dec 26 10:00:00 2026`
        queue, cancel = "env TZ=UTC0 qstat -f", "qdel"
        own = (_UNFOLD + " | awk -v u=\"Job_Owner = $(whoami)@\" 'BEGIN{RS=\"Job Id: \"} "
               "index($0,u) && /Job_Name = hpcb-(job|swm)-[0-9a-f]+\\n/ && !/job_state = E/ {at=\"?\"; if (match($0,/ctime = [^\\n]+/)) "
               "{split(substr($0,RSTART+8,RLENGTH-8),t,/[ :]+/); month=(index(\"JanFebMarAprMayJunJulAugSepOctNovDec\",t[2])+2)/3; "
               "at=sprintf(\"%04d%02d%02d%02d%02d%02d\",t[7],month,t[3],t[4],t[5],t[6])} print $1,at}'")
    else:   # %F: a job array's own id, once. A Slurm that knows no SLURM_TIME_FORMAT prints 2026-12-26T10:00:00: the same digits
        queue = "env TZ=UTC0 SLURM_TIME_FORMAT=%Y%m%d%H%M%S squeue -u \"$(whoami)\" -h -o '%F %t %j %V'"
        cancel = "scancel"
        own = ("awk '$3 ~ /^hpcb-(job|swm)-[0-9a-f]+$/ && $2 != \"CG\" && !seen[$1]++ "
               "{at=$4; gsub(/[^0-9]/,\"\",at); print $1, (length(at) == 14 ? at : \"?\")}'")
    since_then = f"awk -v since={since} '$2 != \"?\" && $2 >= since \"\" {{print $1}}'"
    left = (f"awk -v since={since} 'NF && ($2 == \"?\" || $2 < since \"\") "
            "{printf \" %s (submitted %s)\", $1, ($2 == \"?\" ? \"at a time that could not be read\" : $2 \" UTC\")}'")
    return (_cancel_and_say(queue, f"{own} | {since_then}", cancel, "HPCB_OWN_JOBS ")
            + f'; left=$(printf "%s\\n" "$queue" | {own} | {left}); [ -z "$left" ] || echo "HPCB_OWN_JOBS left:$left"')


def reap_own_block_cmd(scheduler: str) -> str:
    """A mid-run hook's command: cancel the compute block hpc-bridge submitted itself — the user's running `hpcb-job-*`
    — and print `reaped <ids>`; nothing where there was none, or the scheduler refused."""
    cancel = "qdel" if scheduler == "pbs" else "scancel"
    queue, own = _own_jobs(scheduler)
    return (f"ids=$({queue} 2>/dev/null | {own} | awk '$2 == \"R\"{{print $1}}'); "
            f'[ -n "$ids" ] && {cancel} $ids && echo "reaped" $ids')


def stop_here_cmd(endpoint_name: str, *, listing: str | None = None, gce: str = GCE) -> str:
    """Stop exactly ONE endpoint by name (this run's) — on THIS login node, and only if its manager runs HERE (an
    anchored match in this node's `ps`, _PROC_AWK). Run it on EVERY login node of the target. Prints one line:
    `HPCB_STOP <host> none` (no manager of it here) or `HPCB_STOP <host> rc=<rc> <output>`. Where `ps` is missing or
    fails, the stop runs anyway. stdin is closed, so nothing waits on a prompt. Why: sent to a round-robin alias, a
    stop could land on the other node, act on the NFS-shared `daemon.pid` there, and leave the manager running.

    A manager that runs HERE with no working endpoint CLI left to stop it — every venv under ~/hpc-bridge deleted
    under it (a returning-user cell's `venv_deleted`, c09 2026-10-30: `gce stop` was `: command not found` and the
    manager outlived the teardown into the next cell) — is ended by its pids, TERM then KILL: `HPCB_STOP <host> rc=0
    killed …`."""
    filt = _endpoint_proc_filter(endpoint_name)
    ep = shlex.quote(endpoint_name)
    look = listing or _PS_LISTING
    return ('h=$(hostname); '
            f'if command -v ps >/dev/null 2>&1 && {look} >/dev/null 2>&1; then here=$({look} | {filt}); '
            'else here=unknown; fi; '
            'if [ -z "$here" ]; then echo "HPCB_STOP $h none"; '
            f'else g={gce}; '
            'if [ -z "$g" ] && [ "$here" != unknown ]; then pids=$(printf \'%s\\n\' "$here" | awk \'{print $1}\'); '
            'kill $pids 2>/dev/null; sleep 3; kill -9 $pids 2>/dev/null; '
            'echo "HPCB_STOP $h rc=0 killed: no working globus-compute-endpoint to stop it (pids $(echo $pids))"; '
            f'else out=$("$g" stop {ep} </dev/null 2>&1); rc=$?; '
            'echo "HPCB_STOP $h rc=$rc $(printf %s "$out" | tail -n 2 | tr \'\\n\' \' \' | cut -c1-200)"; fi; fi')


def stop_outcome(out: str) -> tuple[str, str]:
    """Read `stop_here_cmd`'s line from one node's output: (`none` | `rc=<n>` | `missing`, the rest of the line).
    `rc=0` is the only outcome where this node stopped the manager; `missing` means the command never reported (ssh)."""
    line = next((ln[len("HPCB_STOP "):].strip() for ln in out.splitlines() if ln.startswith("HPCB_STOP ")), None)
    if line is None:
        return "missing", out.strip()[:160]
    parts = line.split(" ", 2)   # <host> none | <host> rc=<n> <output>
    status = parts[1] if len(parts) > 1 else "missing"
    return status, (parts[2] if len(parts) > 2 else "")


def delete_registration_cmd(endpoint_name: str, *, gce: str = GCE) -> str:
    """`gce delete <name> --yes` with stdin CLOSED, its outcome printed as `HPCB_DELETE rc=<rc> <output>`, or
    `HPCB_DELETE none` when the endpoint has no directory (nothing was configured). Why: with no token store on the
    node, `delete` asks for an authorization code — with stdin open it waits there; closed, it fails fast and says
    so, and the jail removes the record by uuid."""
    ep = shlex.quote(endpoint_name)
    return (f'if [ ! -d "$HOME/.globus_compute/"{ep} ]; then echo "HPCB_DELETE none"; '
            f'else out=$({gce} delete {ep} --yes </dev/null 2>&1); rc=$?; '
            'echo "HPCB_DELETE rc=$rc $(printf %s "$out" | tail -n 2 | tr \'\\n\' \' \' | cut -c1-200)"; fi')


def delete_endpoint_cmd(endpoint_name: str) -> str:
    """Stop (on this node, only if the manager runs here) + delete exactly ONE endpoint by name (this run's): the
    single-node form, for the suite's emergency cleanup. run.py's teardown runs the stop on every login node."""
    return f"{stop_here_cmd(endpoint_name)}; {delete_registration_cmd(endpoint_name)}; true"


def token_store_cleanup_cmd() -> str:
    """Remove the pool user's login-node token store (`~/.globus_compute/storage.db`). The PLUGIN seeds it for the pool
    user at bootstrap and removes it only in its own teardown, and only when its record says it seeded it — a cell that
    ends with `stop` leaves it behind, and the NEXT cell on that pool user then finds a store it did not create and
    (correctly) refuses to wipe it: "no token store of ours was removed" failed teardown_reported_clean on the fake
    cluster's internal-hostnames cell (2026-09-06). The pool user has no other Globus login; concurrent cells never
    share a pool user (pool.py), so removing it at the end of every cell is safe and keeps cells independent."""
    return 'if [ -f "$HOME/.globus_compute/storage.db" ]; then rm -f "$HOME/.globus_compute/storage.db"; echo "token store removed"; else echo "no token store"; fi'


_JOB_LOGS = ("job.sh", "submit.said", "*.out", "counterparts/*")   # of a job's directory; never its job.env


def _shell_path(path: str) -> str:
    """`path` as a shell word, a leading `~/` or `$HOME/` left to the login node's own $HOME."""
    for home in ("~/", "$HOME/"):
        if path.startswith(home):
            return '"$HOME/"' + shlex.quote(path[len(home):])
    return shlex.quote(path)


def capture_logs_cmd(endpoint_name: str, eids: list[str], *, jobs: list[str] | tuple[str, ...] = (),
                     tail_lines: int = 2000) -> str:
    """Print (with `=== path` headers) the tail of the manager's endpoint.log, each UEP's
    endpoint.log, and the blocks' submit-script stdout/stderr — the evidence a post-mortem needs
    and which `delete` erases — and what the run's own blocks left in their job directories (`jobs`: each one's
    script, by its ledger row). Bounded per file so a chatty log can't bloat the bundle."""
    ep = shlex.quote(endpoint_name)
    globs = [f'"$HOME/.globus_compute/"{ep}/endpoint.log']
    for e in eids:
        globs.append(f'"$HOME/.globus_compute/uep."{shlex.quote(e)}.*/endpoint.log')
        globs.append(f'"$HOME/.globus_compute/uep."{shlex.quote(e)}.*/submit_scripts/*.std*')
    globs += [f"{_shell_path(path.rsplit('/', 1)[0])}/{name}" for path in jobs for name in _JOB_LOGS]
    files = " ".join(globs)
    n = int(tail_lines)
    return (
        f"for f in {files}; do [ -f \"$f\" ] || continue; "
        f'echo "=== $f ($(wc -l < "$f") lines; last {n})"; tail -n {n} "$f"; done; true'
    )


def uep_dirs_cleanup_cmd(eids: list[str]) -> str:
    """Remove THIS run's per-UEP directories (`~/.globus_compute/uep.<eid>.<config-hash>/`).

    `globus-compute-endpoint delete <name>` removes only the MANAGER's dir; the UEP dirs it forked
    (one per distinct user_endpoint_config, per run) are left behind and accumulate in the pool
    user's home — dozens were found after a few weeks of runs. Scoped by the run's endpoint uuid(s),
    the same marker discipline as the block cancel; run it AFTER capture_logs_cmd (their endpoint.logs
    are the post-mortem evidence). No uuid known ⇒ nothing is removed."""
    eids = _whole_ids(eids)
    if not eids:
        return 'echo "uep-dirs: no endpoint uuid known for this run — removing nothing"'
    globs = " ".join(f'"$HOME/.globus_compute/uep."{shlex.quote(e)}.*' for e in eids)
    return f'n=0; for d in {globs}; do [ -d "$d" ] && rm -rf "$d" && n=$((n+1)); done; echo "uep-dirs removed: $n"'


_PS_LISTING = 'ps -ww -u "$(whoami)" -o pid=,args='


# Keeps only processes that ARE a Globus Compute endpoint of this run, read off `ps -o pid=,args=` lines. ANCHORED:
#  - a process TITLE the daemon sets — args START with `Globus Compute Endpoint` (`… *(<uuid>, <name>) [state]`); or
#  - an entry-point COMMAND LINE — one of the first three words is `globus-compute-endpoint` (`<python> <gce> start
#    <name>`, `<gce> _start-user-endpoint …`; uv's trampoline in a keyed `gce-venv-endpoint-*` venv execs
#    `<venv>/bin/python <venv>/bin/globus-compute-endpoint …`) or a `globus_compute_endpoint…` module (`python -m …`),
#    and the first word is not a shell; or
#  - its login node's WORKER — `<python> -m parsl.executors.high_throughput.process_worker_pool …` —, which has a process
#    group of its own and outlives an endpoint that `stop` gave up on (Anvil, 2026-12-30: three runs of three, and the
#    check, which looked for managers alone, said that nothing was left).
# …that names this run: the endpoint name as a whole token, or `uep.<eid>` (a user endpoint the manager forked is
# named `uep.<manager uuid>.<config hash>`, and its worker's log directory is in the folder of that name).
# Why anchored: a shell whose args merely CONTAIN the text — the stop
# guard's own `bash -c "… globus-compute-endpoint stop <name> …"` and its `$(…)` subshells — matched an unanchored
# grep on every node. The awk never matches itself (its first word is `awk`).
_PROC_AWK = r"""
function base(w) { sub(/.*\//, "", w); return w }
function tok(s, t,   i, j, b, a) {
  j = 0
  while ((i = index(substr(s, j + 1), t)) > 0) {
    j += i
    b = (j == 1) ? "" : substr(s, j - 1, 1)
    a = substr(s, j + length(t), 1)
    if (b !~ /[A-Za-z0-9_.-]/ && a !~ /[A-Za-z0-9_.-]/) return 1
  }
  return 0
}
{
  args = $0; sub(/^[ \t]*[0-9]+[ \t]+/, "", args)
  title = (index(args, "Globus Compute Endpoint") == 1)
  entry = worker = 0
  if (base($2) !~ /^-?(ba|da|z|k|c|tc)?sh$/)
    for (k = 2; k <= 4 && k <= NF; k++) {
      w = base($k)
      if (w == "globus-compute-endpoint" || index(w, "globus_compute_endpoint") == 1) entry = 1
      if ($(k - 1) == "-m" && w == "parsl.executors.high_throughput.process_worker_pool") worker = 1
    }
  if (!title && !entry && !worker) next
  hit = !worker && tok(args, n)
  m = split(u, e, " ")
  for (k = 1; k <= m; k++) if (index(args, "uep." e[k]) > 0) hit = 1
  if (hit) print
}
"""


def _endpoint_proc_filter(endpoint_name: str, eids: list[str] | tuple[str, ...] = ()) -> str:
    """The `awk` filter that keeps only processes of THIS endpoint (see _PROC_AWK for the anchored match)."""
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", endpoint_name):
        raise ValueError(f"unexpected endpoint name {endpoint_name!r}")
    ok_eids = [e for e in eids if re.fullmatch(r"[0-9a-f-]{8,64}", e)]
    return (f"awk -v n={shlex.quote(endpoint_name)} -v u={shlex.quote(' '.join(ok_eids))} "
            f"{shlex.quote(_PROC_AWK.strip())}")


def delete_records(client: Any, eids: list[str], name: str) -> list[str]:
    """Delete endpoint RECORDS from the Globus Compute service by uuid — but only THIS run's own endpoint: the
    service's record must carry `name` (the run's unique endpoint name, `<prefix>-<runid>`) and must not be a
    multi-user endpoint. Anything else is left alone and reported. A run's tool results also carry the uuid of a
    FACILITY endpoint it attached to; deleting that record shut the fake cluster's multi-user endpoint down (and
    munged with it) on 2026-10-13, and on globus1 it would have been the lab's production endpoint. An empty
    `name` deletes nothing. One outcome line per uuid: `<id8> deleted`, `<id8> already gone` (404),
    `<id8> NOT deleted (not this run's endpoint: …)`, `<id8> NOT deleted (<Error>)`. Pure apart from `client` —
    imported both by run.py and by the one-line script it runs in the project's environment."""
    out = []
    for eid in eids:
        try:
            md = client.get_endpoint_metadata(eid) or {}
        except Exception as exc:  # noqa: BLE001 - 404 (already gone) or a transient service error
            msg = str(exc)
            out.append(f"{eid[:8]} already gone" if "404" in msg or "not found" in msg.lower()
                       else f"{eid[:8]} NOT deleted (its record could not be read: {type(exc).__name__})")
            continue
        if not name or md.get("name") != name or md.get("multi_user"):
            what = ("a multi-user endpoint " if md.get("multi_user") else "") + repr(md.get("name"))
            out.append(f"{eid[:8]} NOT deleted (not this run's endpoint: {what})")
            continue
        try:
            client.delete_endpoint(eid)
            out.append(f"{eid[:8]} deleted")
        except Exception as exc:  # noqa: BLE001 - 404 (already gone) or a transient service error
            msg = str(exc)
            out.append(f"{eid[:8]} already gone" if "404" in msg or "not found" in msg.lower()
                       else f"{eid[:8]} NOT deleted ({type(exc).__name__})")
    return out


def end_login_worker_cmd(endpoint_name: str, eids: list[str], *, listing: str = _PS_LISTING) -> str:
    """End the login worker of THIS run's endpoint where it outlived it: each worker pool that `leftover_manager_cmd`
    would list, with its process group, as parsl's own LocalProvider ends one. Run it once the endpoint was told to
    stop. Prints a line for each."""
    return (f'for p in $({listing} | {_endpoint_proc_filter(endpoint_name, _whole_ids(eids))} | '
            "awk '/ -m parsl[.]executors[.]high_throughput[.]process_worker_pool /{print $1}'); do "
            'g=$(ps -o pgid= -p "$p" | tr -d " "); '
            '[ -n "$g" ] && kill -TERM -- "-$g" 2>/dev/null && echo "login worker $p ended"; done')


def leftover_manager_cmd(endpoint_name: str, eids: list[str] | tuple[str, ...] = (), *, tries: int = 10,
                         pause_s: int = 3, listing: str = _PS_LISTING) -> str:
    """Print every process of the pool user that still runs THIS run's endpoint, after the teardown — empty output
    means none is left. A process counts when it IS an endpoint process — its title starts with `Globus Compute
    Endpoint`, or its command line is the gce entry point or a worker pool's — and names this run: the endpoint NAME
    (unique per run: `<prefix>-<runid>`) or `uep.<eid>` for a user endpoint it forked (`eids`: the run's endpoint uuids). The match is
    anchored (_PROC_AWK), so no shell that merely carries the text matches, this check's own included. Retried `tries`
    times `pause_s` apart, so a manager still exiting after `stop` gets its chance. A host whose `ps` is missing or
    fails (BusyBox without `-o`) prints a `HPCB_UNVERIFIABLE` line instead of passing as clean. `listing` is
    injectable for the tests. Why: managers outlived "deleted" teardowns, and nothing looked."""
    filt = _endpoint_proc_filter(endpoint_name, eids)
    return ('command -v ps >/dev/null 2>&1 || { echo "HPCB_UNVERIFIABLE: no ps on $(hostname)"; exit 0; }; '
            f'{listing} >/dev/null 2>&1 || {{ echo "HPCB_UNVERIFIABLE: ps failed on $(hostname)"; exit 0; }}; '
            f'out=""; for i in $(seq 1 {int(tries)}); do out=$({listing} | {filt}); '
            f'[ -z "$out" ] && break; sleep {int(pause_s)}; done; [ -n "$out" ] && printf \'%s\\n\' "$out"; true')
