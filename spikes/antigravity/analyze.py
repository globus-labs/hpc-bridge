"""Read the probe log and say, per run, what Antigravity did. Also labels runs and marks the timeline.

    analyze.py run LABEL        start a run: later lines (server and hook) carry LABEL
    analyze.py mark NOTE...     a timeline mark ("killed @fix-2", "quit agy")
    analyze.py ps [NOTE...]     log and print the live probe / agy / Antigravity processes
    analyze.py report [--run LABEL] [--log PATH]

The log is probelog.log_path(): $PROBE_LOG, else ~/.hpcb-agprobe/probe.jsonl (the real home, not $HOME).
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "plugin" / "scripts"))
import probelog

ROOT_KEY = "antigravity.google/root_conversation_id"
PS_PATTERN = re.compile(r"probe\.py|(^|/)agy(\s|$)|Antigravity")


def load(path: Path) -> list[dict]:
    out = []
    for n, line in enumerate(path.read_text().splitlines(), 1):
        try:
            out.append(json.loads(line))
        except ValueError:
            print(f"warning: line {n} is not JSON", file=sys.stderr)
    return out


def _short(s: object, n: int = 12) -> str:
    s = "" if s is None else str(s)
    return s if len(s) <= n else s[:n] + "…"


def _alive(pid: int) -> str:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return "no"
    except PermissionError:
        return "yes(other user)"
    return "yes"


def report_run(label: str, evs: list[dict], starts: dict[int, dict]) -> None:
    """`starts`: every start line in the log by pid, so a process started in an earlier run still has its HOME."""
    print(f"\n=== run {label or '(unlabelled)'}: {len(evs)} events, {evs[0]['iso']} -> {evs[-1]['iso']}")
    for e in evs:
        if e["ev"] in ("mark", "ps"):
            procs = "".join(f"\n      {p}" for p in e.get("procs", []))
            print(f"  [{e['iso']}] {e['ev']}: {e.get('note', '')}{procs}")

    by_pid: dict[int, list[dict]] = defaultdict(list)
    for e in evs:
        if e.get("server") != "hook" and e["ev"] not in ("mark", "ps"):
            by_pid[e["pid"]].append(e)
    print("\n  processes (U1, U4):")
    for pid, pe in sorted(by_pid.items(), key=lambda kv: kv[1][0]["ts"]):
        st = starts.get(pid, {})
        env = st.get("env", {})
        ends = [f"{e['ev']}:{e.get('reason') or e.get('sig') or e.get('new_ppid') or ''}@{e['iso']}"
                for e in pe if e["ev"] in ("signal", "transport_eof", "exit", "atexit", "reparented")]
        began = st.get("iso", "?") + ("" if st.get("run") == label else f" (in run {st.get('run')!r})")
        print(f"    {pe[0].get('server')!s:7} pid {pid} ppid {st.get('ppid')} pgid {st.get('pgid')}"
              f" mode {st.get('mode')} start {began}"
              f" HOME={env.get('HOME')} PLUGIN_ROOT={'set' if 'PLUGIN_ROOT' in env else '-'}"
              f" ANTIGRAVITY_*={[k for k in env if k.startswith('ANTIGRAVITY')]} alive-now={_alive(pid)}")
        print(f"      end: {', '.join(ends) or 'NO exit record (still running, or SIGKILLed)'}")
        clients = {json.dumps(e.get("params", {}).get("clientInfo")) for e in pe if e.get("method") == "initialize"}
        if clients:
            print(f"      initialize x{sum(e.get('method') == 'initialize' for e in pe)} clientInfo={sorted(clients)}")

    calls = [e for e in evs if e["ev"] == "call"]
    hooks = [e for e in evs if e["ev"] == "hook"]
    hook_by_call = {h.get("call_id"): h for h in hooks if h.get("hook_event") == "PreToolUse"}
    hook_convs = {h.get("conversation_id") for h in hooks if h.get("conversation_id")}
    print(f"\n  calls ({len(calls)}):")
    for c in calls:
        a, meta = c.get("args") or {}, c.get("meta") or {}
        tag, hid = a.get("agent_tag"), a.get("hook_call_id")
        hooked = (hid and hid in hook_by_call) or (tag and tag in hook_convs)
        stamp = "hook" if hooked else ("MODEL-SET?" if tag else "none")
        extra = f" nested={c['nested']}" if "nested" in c else ""
        home = Path(str(starts.get(c["pid"], {}).get("env", {}).get("HOME", "?"))).name
        print(f"    {c['iso']} {c.get('server')!s:7} pid {c['pid']} home {home} conn {c.get('conn')} {c['tool']:13}"
              f" agent_name={a.get('agent_name')} tag={_short(tag)}({stamp}) root={_short(meta.get(ROOT_KEY))}"
              f" meta_keys={sorted(meta)} sid={_short(c.get('mcp_session_id'))}{extra}")

    print("\n  verdicts:")
    for server in sorted({c.get("server") for c in calls}):
        sc = [c for c in calls if c.get("server") == server]
        names = sorted({str((c.get("args") or {}).get("agent_name")) for c in sc if c["tool"] == "whoami"})
        roots = Counter(str((c.get("meta") or {}).get(ROOT_KEY)) for c in sc)
        tags = Counter(str((c.get("args") or {}).get("agent_tag")) for c in sc)
        print(f"    U1 [{server}] {len({c['pid'] for c in sc})} pid(s), {len({(c['pid'], c.get('conn')) for c in sc})}"
              f" connection(s) served {len(sc)} call(s) from whoami names {names}")
        print(f"    U2 [{server}] root_conversation_id values {dict(roots)} ('None' = absent)")
        print(f"    U3 [{server}] agent_tag values {dict(tags)}")
        for c in sc:
            if c["tool"] == "nested":
                print(f"    nested [{server}] pid {c['pid']}: {c['nested']}")
    pre = [h for h in hooks if h.get("hook_event") == "PreToolUse" and h.get("probe_call")]
    print(f"    U3 hooks: {len(hooks)} events {dict(Counter(h.get('hook_event') for h in hooks))};"
          f" probe PreToolUse {len(pre)}; conversationIds {sorted(_short(c, 36) for c in hook_convs)}")
    arg_types = Counter(h.get("arguments_type") for h in pre if h.get("arguments_type"))
    print(f"       lazy Arguments arrived as {dict(arg_types)}")
    workers = defaultdict(set)
    for c in calls:
        a = c.get("args") or {}
        if c["tool"] == "whoami":
            workers[str(a.get("agent_name"))].add(_short(a.get("agent_tag"), 36) if a.get("agent_tag") else "(none)")
    for name, tags_seen in sorted(workers.items()):
        print(f"       worker {name}: hook-stamped id(s) {sorted(tags_seen)}")
    rx = [e for e in evs if e["ev"] == "rx"]
    cancels = [e for e in rx if e.get("method") == "notifications/cancelled"]
    sleeps = Counter(e["ev"] for e in evs if e["ev"].startswith("sleep_"))
    print(f"    U4/U7 notifications/cancelled: {len(cancels)} {[e.get('params') for e in cancels]};"
          f" sleeps {dict(sleeps)}")
    http = [e for e in evs if e["ev"] == "http"]
    if http:
        print(f"    HTTP {dict(Counter(e['method'] for e in http))}; Mcp-Session-Ids"
              f" {sorted({_short(e.get('mcp_session_id'), 36) for e in http if e.get('mcp_session_id')})};"
              f" user agents {sorted({str(e.get('user_agent')) for e in http})}")
    _hints(calls, pre)


def _hints(calls: list[dict], pre: list[dict]) -> None:
    whoami = [c for c in calls if c["tool"] == "whoami" and c.get("server") in ("probe", "eager")]
    names = {str((c.get("args") or {}).get("agent_name")) for c in whoami}
    pids = {c["pid"] for c in whoami if c.get("server") == "probe"}
    tags = {(c.get("args") or {}).get("agent_tag") for c in whoami} - {None}
    if not whoami:
        return
    print("  decision hints (report section 7):")
    if len(pids) == 1 and len(names) > 1:
        print(f"    one 'probe' process served {len(names)} agents -> shared process (U1)")
    elif len(pids) > 1:
        print(f"    {len(pids)} 'probe' processes for {len(names)} agents -> per-agent/per-conversation processes (U1)")
    if not pre:
        print("    no PreToolUse hook on a probe call -> hooks did not fire here; identity falls back to agent names")
    elif len(tags) >= len(names) > 1:
        print(f"    {len(tags)} distinct hook-stamped ids for {len(names)} agents -> the hook gives per-worker ids")
    elif tags:
        print(f"    only {len(tags)} distinct stamped id(s) for {len(names)} agents -> hook id is NOT per worker")


def cmd_ps(note: str) -> None:
    out = subprocess.run(["ps", "-axo", "pid=,ppid=,pgid=,etime=,command="], capture_output=True, text=True).stdout
    procs = [ln.strip() for ln in out.splitlines() if PS_PATTERN.search(ln) and "analyze.py" not in ln]
    probelog.log("ps", server="analyze", note=note, procs=procs)
    print("\n".join(procs) or "(no probe / agy / Antigravity processes)")


def main(argv: list[str]) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("run").add_argument("label")
    sub.add_parser("mark").add_argument("note", nargs="+")
    sub.add_parser("ps").add_argument("note", nargs="*")
    r = sub.add_parser("report")
    r.add_argument("--run")
    r.add_argument("--log", type=Path)
    a = p.parse_args(argv)
    if a.cmd == "run":
        if os.environ.get("PROBE_RUN"):
            print("warning: PROBE_RUN is set in this shell and overrides the label for anything started here")
        path = probelog.log_path()
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        (path.parent / "current-run").write_text(a.label + "\n")
        probelog.log("mark", server="analyze", note=f"run {a.label} starts")
        print(f"run label {a.label!r}; log {path}")
    elif a.cmd == "mark":
        probelog.log("mark", server="analyze", note=" ".join(a.note))
    elif a.cmd == "ps":
        cmd_ps(" ".join(a.note))
    else:
        path = a.log or probelog.log_path()
        runs: dict[str, list[dict]] = defaultdict(list)
        all_events = load(path)
        for e in all_events:
            runs[e.get("run", "")].append(e)
        starts = {e["pid"]: e for e in all_events if e["ev"] == "start"}
        print(f"log {path}: runs {list(runs)}")
        for label, evs in runs.items():
            if a.run is None or label == a.run:
                report_run(label, evs, starts)


if __name__ == "__main__":
    main(sys.argv[1:])
