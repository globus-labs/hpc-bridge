"""hpc-bridge's own footprint on the login node, read there (the value-study pilot, 2026-12-16, product finding 4 and
its H9: the agent told the user "one small process" was left while 8–12 were; vault `Modules/footprint.md`).

An endpoint hpc-bridge stands up over SSH stays on the login node between commands by design (reuse needs no SSH): the
endpoint's manager, a user endpoint per config (the login shape's, a compute block's while one is wanted, an env
build's), each with its interchange and — the login shape's — a worker pool started by a launch shell. This module
counts them, from one read on the node (`script`): every process of this user, the ones whose command line names the
endpoint's id and everything under them, by role. The commands running there at the read (an agent's, hpc-bridge's
own) are counted apart — they end with their work — and the read itself is never counted. `parse` turns its one line
into a `LoginFootprint`; its `words` say it in one sentence, which the server puts in its answers and the skill tells
the agent to repeat as measured, never to estimate.

Pure: the server runs the script (over the login shape, or over the teardown's SSH connection) and parses it here.
"""
from __future__ import annotations

import re
import time
from datetime import UTC, datetime

from .models import LoginFootprint
from .session_shell import CAPPED_SH

FOOTPRINT_MARK = "HPCB_FOOTPRINT"
READS_S = 3   # the read's own cap (`__hb_capped`): within the server's 4 s bound on it
_EID = re.compile(r"[0-9A-Fa-f][0-9A-Fa-f-]{7,63}")

# The read: this user's processes (pid, parent, command line: ps prints each on one line), the endpoint's tree by role.
# A role comes from the process's own command line where it has one (the manager's and a user endpoint's process
# titles, parsl's interchange title, its worker pool), else from its parent's: a worker pool's children are the pool's
# own processes (its workers, its resource tracker), a worker's child is a command it runs, and whatever a command
# starts is that command's. A launch shell is the batch script parsl starts a LocalProvider pool with. `me`: the read's
# own shell, which with all it started is never counted (over the login shape it is itself a command under a worker).
_SCRIPT = r"""__hb_me=$$
__hb_node=$(uname -n 2>/dev/null)
# the table is read capped (`__hb_capped`, all within @@READS@@ s: a read stuck in the kernel never holds the worker),
# and a read that fails or is cut says nothing at all — never a count of 0 (review round 2 of #386, P1)
__hb_reads_until=$(( $(date +%s) + @@READS@@ ))
@@CAPPED@@
__hb_tab=$(__hb_capped ps -U "$(id -u)" -ww -o pid= -o ppid= -o args=) || exit 0
printf '%s\n' "$__hb_tab" |
awk -v eid="@@EID@@" -v me="$__hb_me" -v node="$__hb_node" '
function rl(x,   a, pr, r0) {
  if (x in role) return role[x]
  if (!(x in mine)) return ""
  a = args[x]
  if (a ~ /Globus Compute Endpoint/) r0 = (a ~ /uep\./) ? "uep" : "manager"
  else if (a ~ /HTEX interchange|interchange\.py/) r0 = "interchange"
  else if (a ~ /process_worker_pool/) r0 = "pool"
  else {
    pr = rl(par[x])
    if (pr == "pool") r0 = "poolproc"
    else if (pr == "poolproc") r0 = "cmd"
    else if (pr == "cmd" || pr == "cmdproc") r0 = "cmdproc"
    else if (a ~ /submit_scripts\//) r0 = "launch"
    else r0 = "other"
  }
  role[x] = r0
  return r0
}
{ p = $1; a = $0; sub(/^[ \t]*[0-9]+[ \t]+[0-9]+[ \t]?/, "", a); par[p] = $2; args[p] = a; kids[$2] = kids[$2] " " p
  all[++n] = p }
END {
  skip[me] = 1; s = 1; S[1] = me
  while (s > 0) { x = S[s--]; m = split(kids[x], c, " ")
                  for (j = 1; j <= m; j++) if (!(c[j] in skip)) { skip[c[j]] = 1; S[++s] = c[j] } }
  t = 0
  for (i = 1; i <= n; i++) { x = all[i]; if (index(args[x], eid) && !(x in skip)) { mine[x] = 1; T[++t] = x } }
  h = 1
  while (h <= t) { x = T[h++]; m = split(kids[x], c, " ")
                   for (j = 1; j <= m; j++) if (!(c[j] in mine) && !(c[j] in skip)) { mine[c[j]] = 1; T[++t] = c[j] } }
  for (h = 1; h <= t; h++) cnt[rl(T[h])]++
  total = cnt["manager"] + cnt["uep"] + cnt["interchange"] + cnt["pool"] + cnt["poolproc"] + cnt["launch"] \
    + cnt["other"]
  printf "@@MARK@@ node=%s processes=%d managers=%d user_endpoints=%d interchanges=%d worker_pools=%d", node, total, \
    cnt["manager"], cnt["uep"], cnt["interchange"], cnt["pool"]
  printf " pool_processes=%d launch_shells=%d other=%d commands=%d\n", cnt["pool"] + cnt["poolproc"], cnt["launch"], \
    cnt["other"], cnt["cmd"]
}'
"""

_LINE = re.compile(rf"^{FOOTPRINT_MARK} node=(\S*) (.*)$", re.M)
_FIELDS = ("processes", "managers", "user_endpoints", "interchanges", "worker_pools", "pool_processes",
           "launch_shells", "other", "commands")


def script(endpoint_id: str) -> str:
    """The read for endpoint `endpoint_id` (its id is in every one of its processes' command lines); one line out."""
    if not _EID.fullmatch(endpoint_id or ""):
        raise ValueError(f"not an endpoint id: {endpoint_id!r}")
    return (_SCRIPT.replace("@@CAPPED@@", CAPPED_SH.rstrip("\n")).replace("@@READS@@", str(READS_S))
            .replace("@@EID@@", endpoint_id).replace("@@MARK@@", FOOTPRINT_MARK))


def _n(word: str, count: int, plural: str | None = None) -> str:
    return f"{count} {word if count == 1 else (plural or word + 's')}"


def ago(read_at: str, now: float | None = None) -> float | None:
    """Seconds since the read (`LoginFootprint.read_at`, ISO-8601 UTC), None when it cannot be read."""
    try:
        at = datetime.fromisoformat(read_at).timestamp()
    except (TypeError, ValueError):
        return None
    return max(0.0, (time.time() if now is None else now) - at)


def _when(age: float | None) -> str:
    if age is None:
        return "at an unknown time"
    if age < 10:
        return "just now"
    if age < 120:
        return f"{int(age)} s ago"
    if age < 7200:
        return f"{int(age // 60)} min ago"
    return f"{int(age // 3600)} h ago"


def said(fp: LoginFootprint, now: float | None = None) -> LoginFootprint:
    """`fp` as an answer says it NOW: its `words` rendered from its `read_at` ("read 40 s ago"), never the words of the
    moment it was read — a held read is never "just now" (review round 2 of #386, C4)."""
    return fp.model_copy(update={"words": words(fp, when=_when(ago(fp.read_at, now)))})


def words(fp: LoginFootprint, *, when: str = "just now") -> str:
    """The footprint in one sentence, as measured — to be repeated, never rounded down."""
    where = f"on {fp.node}" if fp.node else "on the login node"
    if fp.processes == 0:
        head = f"no process of hpc-bridge's endpoint is running {where} (read {when})"
    else:
        parts = []
        if fp.managers:
            parts.append("the endpoint's manager" if fp.managers == 1 else _n("manager", fp.managers))
        if fp.user_endpoints:
            parts.append(_n("user endpoint", fp.user_endpoints))
        if fp.interchanges:
            parts.append(_n("interchange", fp.interchanges))
        if fp.worker_pools:
            parts.append(f"{_n('worker pool', fp.worker_pools)} ({_n('process', fp.pool_processes, 'processes')})")
        if fp.launch_shells:
            parts.append(_n("launch shell", fp.launch_shells))
        if fp.other:
            parts.append(f"{fp.other} other")
        head = (f"hpc-bridge's endpoint runs {_n('process', fp.processes, 'processes')} {where} (read {when}): "
                + ", ".join(parts))
    if fp.commands:
        head += f"; {_n('command', fp.commands)} running there besides"
    return head


def parse(stdout: str | None, *, at: float | None = None) -> LoginFootprint | None:
    """The read's line (`script`) as a LoginFootprint, `read_at` the read's time (`at`, epoch seconds; default now);
    None when it printed none (it did not run to its end) or a field is not a count."""
    lines = list(_LINE.finditer(stdout or ""))
    if not lines:
        return None
    m = lines[-1]
    got: dict[str, int] = {}
    for item in m.group(2).split():
        key, _, value = item.partition("=")
        if key in _FIELDS:
            if not value.isdigit():
                return None
            got[key] = int(value)
    if set(got) != set(_FIELDS):
        return None
    read_at = datetime.fromtimestamp(time.time() if at is None else at, tz=UTC).isoformat(timespec="seconds")
    return said(LoginFootprint(node=m.group(1), read_at=read_at, words="", **got))
