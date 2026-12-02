"""The probe's JSON-lines log (stdlib only: the hook imports it on every tool call).

One file, appended by every probe server and hook process: `$PROBE_LOG`, else `~/.hpcb-agprobe/probe.jsonl`,
where `~` is the REAL home from the passwd database, not `$HOME`. The runs use a throwaway HOME, and the log
must land in one place outside any workspace whatever HOME the host passes. The run label comes from
`$PROBE_RUN`, else from `current-run` beside the log (`analyze.py run <label>` writes it).
"""
from __future__ import annotations

import json
import os
import pwd
import time
from pathlib import Path

ENV_PREFIXES = ("ANTIGRAVITY", "GEMINI", "PLUGIN_", "AGY", "PROBE_")
ENV_EXACT = ("HOME", "PWD", "TMPDIR")
SECRET_MARKERS = ("KEY", "TOKEN", "SECRET", "PASSWORD", "CREDENTIAL", "AUTH")


def real_home() -> Path:
    return Path(pwd.getpwuid(os.getuid()).pw_dir)


def log_path() -> Path:
    env = os.environ.get("PROBE_LOG")
    return Path(env) if env else real_home() / ".hpcb-agprobe" / "probe.jsonl"


def current_run() -> str:
    if os.environ.get("PROBE_RUN"):
        return os.environ["PROBE_RUN"]
    try:
        return (log_path().parent / "current-run").read_text().strip()
    except OSError:
        return ""


def env_subset() -> dict[str, str]:
    """The env vars the spike asks about. A value whose name looks like a secret (GEMINI_API_KEY, ...) is replaced by
    its length; the probe's own PROBE_* settings are never secrets."""
    out = {}
    for k, v in sorted(os.environ.items()):
        if k.startswith(ENV_PREFIXES) or k in ENV_EXACT:
            secret = not k.startswith("PROBE_") and any(m in k.upper() for m in SECRET_MARKERS)
            out[k] = f"<redacted len={len(v)}>" if secret else v
    return out


def log(ev: str, **fields: object) -> dict:
    """Append one JSON line. One os.write on an O_APPEND fd, so lines from concurrent processes don't interleave."""
    now = time.time()
    rec = {"ts": round(now, 3), "iso": time.strftime("%H:%M:%S", time.localtime(now)) + f".{int(now % 1 * 1000):03d}",
           "ev": ev, "pid": os.getpid(), "run": current_run(), **fields}
    path = log_path()
    try:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
        try:
            os.write(fd, (json.dumps(rec, default=str, sort_keys=False) + "\n").encode())
        finally:
            os.close(fd)
    except OSError as e:  # never take the server down over the log; say so on stderr (Antigravity shows it)
        os.write(2, f"probe: cannot write {path}: {e}\n".encode())
    return rec
