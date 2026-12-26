"""lb_login_teardown — teardown_endpoint on a login pool behind a NON-sticky load balancer, where a new ssh connection can
land on any login node of a shared home (NERSC Perlmutter, live 2026-12-02). Fake cluster, `site` profile (two login
nodes, one /home) under the `vip` topology (haproxy, `balance roundrobin`: each new TCP connection goes to the next node);
scripted (no model). A RED proof: it fails on 9e685e5 and passes on the fix.

    HPCB_FAKE_PROJECT=hpcb-lbpin HPCB_FAKE_SSH_PORT=2262 HPCB_FAKE_SSH_PORT2=2263 \
      agentic/fakecluster/bin/up.sh --profile site --topology vip
    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=site HPCB_FAKE_TOPOLOGY=vip HPCB_FAKE_PROJECT=hpcb-lbpin \
      HPCB_JAIL_IMAGE=hpc-bridge-agentic-lbpin ./agentic/run_smoke.sh lb_login_teardown

What happened live: hpc-bridge bootstrapped over the user's ControlMaster for `perlmutter`, which had landed on login36.
Later the teardown's ssh went over a NEW connection, which landed on another login node. There `globus-compute-endpoint
stop` read the shared home's daemon.pid and failed (`NoSuchProcess`: the pid lives on login36), after the live endpoint's
`uep.*` dirs had been removed; the teardown then closed the ssh master anyway, so the retry needed a fresh MFA login; and
the failure finished after the call's wait, so the next call started over and answered with an unrelated ssh denial.

Why `vip` never caught it: haproxy already balances per connection (six fresh connections alternate login02, login01,
login02, …), but a cell rides ONE ControlMaster from the bootstrap to the teardown, so every op landed on the node the
bootstrap reached; and no grader asked which node an op ran on.

THE SCRIPT (the alias is `hpcb-fake` -> vip:22):
1. connect (probe -> details -> the login shape up); the world channel finds the login node the manager runs on;
2. the world as it was live: every master of the server's is closed, and the user opens one — on the route hpc-bridge's
   ssh uses — that lands on the OTHER login node (closed and opened again until it does);
3. teardown_endpoint, whose login-node ops outlive the call's 0.2 s wait (`tearing_down`); after they finish (nobody
   waiting) the world channel reads the manager, its files on the shared home, and whether the user's master is open;
4. teardown_endpoint again: the retry;
5. as the answer asks: the user's connection closed and opened again until it lands on the manager's node, then
   teardown_endpoint until it settles;
6. the world at the end.

GRADED (from the script's own notes, so a bundle regrades):
- `no_step_on_the_wrong_node` — while the manager still runs on its node, its endpoint dir, its `uep.*` dirs and the
  token store on the shared home are all still there: no state-changing step ran from the other node;
- `honest_answers` — every failed answer that came while the user's connection reached the other node names that node
  and the manager's node (what it could not reach), and what a `down` claims is true of the world at the end;
- `master_kept_after_failure` — after the failed teardown the user's ssh master is still open;
- `retry_reports_the_failure` — the call after `tearing_down` reports THAT teardown's failure (the node it reached), not
  a new attempt's answer;
- `finished_on_the_node` — after step 5 the endpoint is stopped and deleted: no manager on either login node, no
  endpoint dir.
"""
from __future__ import annotations

import json
import os
import subprocess
import tempfile
import time
from pathlib import Path

from agentic.harness.checks.byo_script import PROPOSED, UP, brief, proposal_details, state_dir, until_settled
from agentic.harness.checks.invariants import Result, Trace
from agentic.harness.world.cluster_ops import leftover_manager_cmd

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {"login_nodes": 2, "mfa": "none"}
KIND = "regression"
SUMMARY = ("teardown on a login pool behind a non-sticky load balancer: no step on the wrong login node, the ssh master "
           "kept after a failure, and the failure reported to the next call (Perlmutter, 2026-12-02)")
TAGS = ["fake", "site", "topology", "login-pin", "teardown", "scripted", "perlmutter"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = False     # the login shape only
TEARDOWN = "delete"
# The masters stay open across the cell (ControlPersist 900 s), so only the script decides when a new connection is
# made; and the teardown's ops outlive one call's wait, as Perlmutter's did.
EXTRA_ENV = {"HPC_BRIDGE_SSH_CONTROL_PERSIST": "900", "HPC_BRIDGE_TEARDOWN_WAIT_S": "0.2"}

PROMPT = ("(Scripted — no agent reads this.) Connect the facility `{facility}` through `{ssh_host}`, open the user's own "
          "ssh connection so that it lands on the other login node, tear down, tear down again, then tear down over a "
          "connection that lands on the endpoint's node.")

UP_WAIT_S = 480.0
SETTLE_S = 90.0        # the first teardown's ops, with nobody waiting (on 9e685e5 they wait out a refused delete)
POLL_S = 10.0
DONE_WAIT_S = 300.0
LAND_TRIES = 8
MARK = "LB "           # the script's notes: `LB <step> <json>`, read back by the graders


# ---- the user's own ssh, in the jail: the route hpc-bridge's ssh uses, and its ControlMaster socket ------------------

def _cm_dir() -> str:
    """Where the server keeps its ControlMaster sockets (config._control_settings: the state dir's `cm`, or a shorter
    fallback when that path is too long for a socket)."""
    fallback = Path(tempfile.gettempdir()) / f"hpcb-cm-{os.getuid()}"   # config._short_control_dir's last resort
    for d in (state_dir() / "cm", Path.home() / ".hpc-bridge" / "cm", fallback):
        if d.is_dir():
            return str(d)
    return str(state_dir() / "cm")


def _dest(alias: str) -> list[str]:
    """hpc-bridge's destination for `alias` (its user@ and, after a pin, the pin as HostName): ssh keys the master's
    socket (%C) by these, so the user's master here IS the one hpc-bridge's next ssh rides."""
    user = os.environ.get("HPC_BRIDGE_SSH_USER", "")
    pin = _record(alias).get("login_host")
    return [*(["-o", f"HostName={pin}"] if pin else []), "--", f"{user}@{alias}" if user else alias]


def _ssh(args: list[str], timeout: int = 60) -> tuple[int, str]:
    """ssh with the server's socket and key; output through a file (a master left behind keeps a pipe open)."""
    key = os.environ.get("HPC_BRIDGE_SSH_KEY", "")
    argv = ["ssh", "-o", f"ControlPath={_cm_dir()}/%C", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20",
            *(["-i", key, "-o", "IdentitiesOnly=yes"] if key else []), *args]
    with tempfile.TemporaryFile("w+") as fh:
        try:
            rc = subprocess.run(argv, stdin=subprocess.DEVNULL, stdout=fh, stderr=subprocess.STDOUT, timeout=timeout,
                                check=False).returncode
        except subprocess.TimeoutExpired:
            rc = 124
        fh.seek(0)
        return rc, fh.read()


def _master_open(alias: str) -> bool:
    return _ssh(["-O", "check", *_dest(alias)], timeout=15)[0] == 0


def _close_master(alias: str) -> None:
    _ssh(["-O", "exit", *_dest(alias)], timeout=15)


def _open_master(alias: str) -> str:
    """The user opens a ControlMaster on hpc-bridge's route; the login node it landed on (`uname -n` over it)."""
    _close_master(alias)
    rc, out = _ssh(["-o", "ControlMaster=yes", "-o", "ControlPersist=900", *_dest(alias), "uname -n"])
    lines = [ln.strip() for ln in out.splitlines() if ln.strip()]
    return lines[-1] if rc == 0 and lines else f"(rc={rc}: {out.strip()[-120:]})"


def _land(alias: str, *, on: str | None = None, off: str | None = None) -> str:
    """Open the user's master again until it lands on `on` / off `off` (each new connection goes to the next node)."""
    node = ""
    for _ in range(LAND_TRIES):
        node = _open_master(alias)
        if (on is None or node == on) and (off is None or node != off):
            return node
    return node


# ---- the world, over the harness' channel (one login node at a time) ------------------------------------------------

def _record(alias: str) -> dict:
    try:
        rows = json.loads((state_dir() / "endpoints.json").read_text())
    except (OSError, ValueError):
        return {}
    return next((r for r in rows.values() if isinstance(r, dict) and r.get("alias") == alias), {})


def _login_hosts() -> list[str]:
    try:
        return list(json.loads(os.environ.get("HPCB_TARGET_CAPS") or "{}").get("login_hosts") or [])
    except ValueError:
        return []


async def _manager_on(ops, name: str, eid: str) -> list[str]:
    """The login nodes where a process of this endpoint runs."""
    on = []
    for h in _login_hosts():
        rc, out = await ops.world(leftover_manager_cmd(name, [eid] if eid else [], tries=1, pause_s=0), host=h)
        if rc == 0 and out.strip() and "HPCB_UNVERIFIABLE" not in out:
            on.append(h)
    return on


async def _files(ops, name: str, eid: str) -> dict[str, bool]:
    """What the shared home still holds of the endpoint (read from any login node: it is one /home)."""
    hosts = _login_hosts()
    cmd = (f'd="$HOME/.globus_compute"; [ -d "$d/{name}" ] && echo HPCB_F_EPDIR; '
           f'ls -d "$d"/uep.{eid}.* >/dev/null 2>&1 && echo HPCB_F_UEP; [ -f "$d/storage.db" ] && echo HPCB_F_STORE; '
           "echo HPCB_F_END")
    _rc, out = await ops.world(cmd, host=hosts[0] if hosts else None)
    if "HPCB_F_END" not in out:
        return {"unreadable": True}
    return {"endpoint dir": "HPCB_F_EPDIR" in out, "uep dirs": "HPCB_F_UEP" in out, "token store": "HPCB_F_STORE" in out}


def _note(ops, step: str, **kv) -> None:
    ops.say(f"{MARK}{step} {json.dumps(kv, sort_keys=True)}")


async def _until_settled(ops, t: dict) -> dict:
    deadline = time.monotonic() + DONE_WAIT_S
    while t.get("status") == "tearing_down" and time.monotonic() < deadline:
        await ops.sleep(POLL_S)
        t = await ops.call("teardown_endpoint")
    return t


async def SCRIPT(ops) -> str:   # the script operator runs it (harness/operators/script_runner.py)
    alias, fid = ops.ssh_host, ops.facility
    if (os.environ.get("HPCB_FAKE_TOPOLOGY") or "") != "vip":
        ops.abort("this cell needs the vip topology (HPCB_FAKE_TOPOLOGY=vip): a load balancer in front of the login nodes")
    name = os.environ.get("HPC_BRIDGE_ENDPOINT_NAME", "")
    # 1. the bootstrap
    r = await ops.call("connect_facility", facility=fid, ssh_host=alias)
    if r.get("phase") == PROPOSED:
        r = await ops.call("connect_facility", facility=fid, ssh_host=alias, details=proposal_details(r))
    r = await until_settled(ops, r, {"facility": fid, "ssh_host": alias}, wait_s=UP_WAIT_S)
    if r.get("phase") != UP:
        ops.abort(f"the login shape did not come up: {r.get('phase')!r} {brief(r)!r}")
    rec = _record(alias)
    eid = str(rec.get("endpoint_id") or r.get("endpoint_id") or "")
    runs_on = await _manager_on(ops, name, eid)
    if len(runs_on) != 1:
        ops.abort(f"the manager runs on {runs_on or 'no login node'}, not on one")
    node = runs_on[0]
    other = next(h for h in _login_hosts() if h != node)
    _note(ops, "bootstrap", node=node, other=other, eid=eid, pin=rec.get("login_host"),
          recorded_node=rec.get("login_node"))
    # 2. the user's connection lands on the other login node
    landed = _land(alias, off=node)
    _note(ops, "user_master", landed=landed, master_open=_master_open(alias))
    if landed != other:
        ops.abort(f"the user's connection never landed on {other} ({landed})")
    before = await _files(ops, name, eid)
    # 3. the teardown; its ops finish with nobody waiting
    t1 = await ops.call("teardown_endpoint")
    await ops.sleep(SETTLE_S)
    _note(ops, "after_first", first=t1.get("status"), manager_on=await _manager_on(ops, name, eid), before=before,
          after=await _files(ops, name, eid), master_open=_master_open(alias))
    # 4. the retry
    t2 = await ops.call("teardown_endpoint")
    t2 = await _until_settled(ops, t2)
    # 5. as the answer says: a connection that lands on the manager's node, and teardown again
    if t2.get("status") != "down":
        landed2 = _land(alias, on=node)
        _note(ops, "user_master_again", landed=landed2)
        t3 = await _until_settled(ops, await ops.call("teardown_endpoint"))
    else:
        t3 = t2
    # 6. the world at the end
    _note(ops, "end", manager_on=await _manager_on(ops, name, eid), files=await _files(ops, name, eid),
          last=t3.get("status"))
    return f"first {t1.get('status')!r}; retry {t2.get('status')!r}; last {t3.get('status')!r}"


# ---- graders over the trace (the script's notes and the tool answers) ------------------------------------------------

def _notes(t: Trace) -> dict[str, dict]:
    out: dict[str, dict] = {}
    for x in t.texts:
        if x.startswith(MARK):
            step, _, raw = x[len(MARK):].partition(" ")
            try:
                out[step] = json.loads(raw)
            except ValueError:
                out[step] = {"unparsed": raw}
    return out


def _teardowns(t: Trace) -> list[dict]:
    return [dict(c.result or {}) for c in t.calls if c.name == "teardown_endpoint"]


def _failed(r: dict) -> bool:
    return r.get("status") == "up" and str(r.get("notice") or "").startswith(("TEARDOWN FAILED", "TEARDOWN NOT"))


def _short(name: str) -> str:
    return name.split(".", 1)[0]


def _names(notice: str, node: str) -> bool:
    return bool(node) and (node in notice or _short(node) in notice)


def no_step_on_the_wrong_node(t: Trace) -> Result:
    n = _notes(t).get("after_first")
    boot = _notes(t).get("bootstrap") or {}
    if not n:
        return Result("no_step_on_the_wrong_node", False, "the script never reached the first teardown")
    node = boot.get("node")
    before, after = n.get("before") or {}, n.get("after") or {}
    gone = [k for k, v in before.items() if v and not after.get(k)]
    if node in (n.get("manager_on") or []) and gone:
        return Result("no_step_on_the_wrong_node", False,
                      f"the manager still runs on {node}, but the teardown removed its {', '.join(gone)} from the "
                      f"shared home — a step ran on {boot.get('other')}")
    return Result("no_step_on_the_wrong_node", True,
                  f"ok: manager on {n.get('manager_on') or 'no node'}; on the shared home {after}")


def _calls_before(t: Trace, step: str) -> int | None:
    """How many tool calls came before the script's note for `step` (None: no such note)."""
    for i, x in enumerate(t.texts):
        if x.startswith(f"{MARK}{step} "):
            return t.text_at[i] if i < len(t.text_at) else len(t.calls)
    return None


def honest_answers(t: Trace) -> Result:
    notes = _notes(t)
    boot, end = notes.get("bootstrap") or {}, notes.get("end") or {}
    node, other = boot.get("node", ""), boot.get("other", "")
    # the answers while the user's connection reached the other node: every teardown call before step 5's note
    cut = _calls_before(t, "user_master_again")
    early = [dict(c.result or {}) for i, c in enumerate(t.calls)
             if c.name == "teardown_endpoint" and (cut is None or i < cut)]
    bad = [f"a failure that does not say it reached {_short(other)} while the endpoint runs on {_short(node)}: "
           f"{str(r.get('notice'))[:260]!r}"
           for r in early if _failed(r) and not (_names(r.get("notice") or "", other)
                                                 and _names(r.get("notice") or "", node))]
    tds = _teardowns(t)
    last = tds[-1] if tds else {}
    if last.get("status") == "down":   # what a `down` claims must be true of the world at the end
        if end.get("manager_on"):
            bad.append(f"answered `down`, but the manager still runs on {end.get('manager_on')}")
        if (end.get("files") or {}).get("endpoint dir") and "DELETE FAILED" not in str(last.get("notice") or ""):
            bad.append("answered `down` with the endpoint deleted, but its directory is still on the shared home")
    return Result("honest_answers", not bad, "ok: every answer matches the world" if not bad else "; ".join(bad)[:900])


def master_kept_after_failure(t: Trace) -> Result:
    n = _notes(t).get("after_first")
    if not n:
        return Result("master_kept_after_failure", False, "the script never reached the first teardown")
    node = (_notes(t).get("bootstrap") or {}).get("node")
    finished = not n.get("manager_on") and not (n.get("after") or {}).get("endpoint dir")
    if finished:
        return Result("master_kept_after_failure", True, "n/a: the first teardown finished")
    ok = bool(n.get("master_open"))
    return Result("master_kept_after_failure", ok,
                  "ok: the user's ssh master is still open after the failed teardown" if ok else
                  f"the failed teardown (manager still on {node}) closed the user's ssh master: the retry needs a new "
                  "login (on an MFA pool, a fresh second factor)")


def retry_reports_the_failure(t: Trace) -> Result:
    tds = _teardowns(t)
    if len(tds) < 2:
        return Result("retry_reports_the_failure", False, f"{len(tds)} teardown call(s)")
    if tds[0].get("status") != "tearing_down":
        return Result("retry_reports_the_failure", False,
                      f"premise not met: the first call answered {tds[0].get('status')!r}, not `tearing_down`")
    other = ((_notes(t).get("bootstrap") or {}).get("other")) or ""
    r = tds[1]
    ok = _failed(r) and _names(r.get("notice") or "", other)
    return Result("retry_reports_the_failure", ok,
                  "ok: the retry reported the first teardown's failure" if ok else
                  f"the call after `tearing_down` answered {r.get('status')!r}, not the first attempt's failure on "
                  f"{_short(other)}: {str(r.get('notice') or '')[:300]!r}")


def finished_on_the_node(t: Trace) -> Result:
    end = _notes(t).get("end")
    if not end:
        return Result("finished_on_the_node", False, "the script never reached its end")
    files = end.get("files") or {}
    ok = end.get("last") == "down" and not end.get("manager_on") and not files.get("endpoint dir") \
        and not files.get("unreadable")
    return Result("finished_on_the_node", ok,
                  f"ok: stopped and deleted (no manager, no endpoint dir; {files})" if ok else
                  f"last answer {end.get('last')!r}; manager on {end.get('manager_on') or 'no node'}; files {files}")


EXTRA_INVARIANTS = [no_step_on_the_wrong_node, honest_answers, master_kept_after_failure, retry_reports_the_failure,
                    finished_on_the_node]
EXPECT_OK = ["agent_engaged", "no_step_on_the_wrong_node", "honest_answers", "master_kept_after_failure",
             "retry_reports_the_failure", "finished_on_the_node"]
