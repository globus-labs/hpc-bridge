#!/usr/bin/env python3
"""Steward spikes, Tier 2: A8 (compute-node egress) and A9 (a steward on Polaris, end to end). BILLED: ALCF Polaris,
project ACCOUNT ONLY, queue debug, 1 node per block, walltime 00:15:00, at most 3 blocks (+ block 3's one expected
relaunch), a hard stop at 1.0 node-hours (everything of ours is cancelled at 0.9), IRI watching every block, and a
30-minute queue patience. NOT product code. Runbook: RUNBOOK.md beside this file.

  a9.py check      free: IRI token, baseline, Polaris and debug-queue status, MEP status, Globus login, Academy sign-in
  a9.py block1     A8 egress probe; the steward venv (academy-py 1.0.0); the exchange token to ~/.hpcb-steward/token
  a9.py block2     a steward via worker_init in a GPU-pinned pool; status()/end() from here with nothing queued
  a9.py block3     A4 on the real MEP: end() with a task queued (relaunch?), then end() with nothing queued
  a9.py sweep      cancel every live job of ours; print the node-hour tally
  a9.py ledger     print the node-hour ledger (free)
  a9.py mailboxes [--terminate]   the steward mailboxes on the hosted exchange (close the silent ones)

The exchange token. It is read from the user's Academy sign-in store (SIGNIN.md; $ACADEMY_HOME) in THIS process and
goes to the node in exactly one place: the argument of the `put_token` Python task, which writes it to
~/.hpcb-steward/token (0600, in a 0700 directory) and reports the mode. It is never printed, logged, put in a shell
string, an environment variable, an argv, the UEC or any file here: every record this writes passes `scrub()`, which
removes the token, the IRI token and any `Bearer …` value. The worker_init names the file's PATH only.
"""
from __future__ import annotations

import concurrent.futures as cf
import getpass
import json
import logging
import os
import pathlib
import re
import shutil
import subprocess
import sys
import threading
import time
import traceback
from typing import Any

# ---------------------------------------------------------------- the caps and the facts (the user's approval)

MEP = "9a947ba5-f537-4681-acf3-cc66485aadec"            # Polaris's multi-user endpoint
RID = "55c1c993-1124-47f9-b823-514ba3849a9a"            # IRI: the Polaris compute resource
FSRID = "6115bd2c-957a-4543-abff-5fae52992ff2"          # IRI: the Home storage resource (paths under /home)
IRI = "https://api.alcf.anl.gov/api/v2"
ACCOUNT = "MyProject"                                   # a placeholder: your ALCF project, before a run
QUEUE = "debug"
WALLTIME = "00:15:00"
BLOCK_NH = 0.25                                         # the most one block can bill: 1 node x 15 min
CAP_NH = 1.0                                            # the hard stop
ABORT_NH = 0.9                                          # cancel everything of ours here
MAX_JOBS = {"b1": 1, "b2": 1, "b3": 2}                  # b3's second job is A4's expected relaunch
MAX_JOBS_TOTAL = 4
QUEUE_PATIENCE_S = 30 * 60
POLL_S = 20
FAST_S = 5
LIVE = ("new", "queued", "held", "active", "running", "pending")
QUEUED = ("new", "queued", "held", "pending")

EXCHANGE_URL = "https://exchange.academy-agents.org/v1"   # academy-py 1.0.0's DEFAULT_EXCHANGE_URL (the hosted one)
EXCHANGE_HOST = "exchange.academy-agents.org"
ACADEMY_SPEC = "academy-py==1.0.0"
PROXY = "http://proxy.alcf.anl.gov:3128"
NO_PROXY = "admin,polaris-adminvm-01,localhost,.polaris.alcf.anl.gov"   # ALCF user-guides, polaris/getting-started.md
NODE_DIR = ".hpcb-steward"                              # in the facility home: venv/, steward.py, steward.json, token
STEWARD_SRC = pathlib.Path(__file__).resolve().parents[1] / "steward.py"
OWNER = os.environ.get("A9_ALCF_USER") or getpass.getuser()

HERE = pathlib.Path(__file__).resolve().parent
EV = pathlib.Path(os.environ.get("A9_EVIDENCE") or HERE / "evidence")

# ---------------------------------------------------------------- secrets never leave scrub()

_SECRETS: set[str] = set()
_BEARER = re.compile(r"(?i)(bearer\s+)[A-Za-z0-9._~+/=-]{8,}")
_LOCK = threading.Lock()


def secret(value: str | None) -> None:
    """Register a value that must never reach a record, a file or the terminal."""
    if value and len(value) >= 8:
        _SECRETS.add(value)


def scrub(text: str) -> str:
    for s in sorted(_SECRETS, key=len, reverse=True):
        text = text.replace(s, "<redacted>")
    return _BEARER.sub(r"\1<redacted>", text)


class Abort(Exception):
    """Stop now: everything of ours has been cancelled (or is being)."""


PHASE = "-"
BULKY = ("raw", "stdout", "record", "result", "ev", "log_tail")


def _ev() -> pathlib.Path:
    EV.mkdir(parents=True, exist_ok=True)
    return EV


def session() -> dict[str, Any]:
    p = _ev() / "session.json"
    try:
        return json.loads(p.read_text())
    except (OSError, ValueError):
        return {}


def run_id() -> str:
    return session().get("run") or "norun"


def emit(event: str, **kw: Any) -> dict[str, Any]:
    """The one way anything is recorded or shown: a JSONL line in evidence/ and a short line on stdout, both
    scrubbed."""
    rec = {"t": time.strftime("%Y-%m-%dT%H:%M:%S"), "ts": round(time.time(), 3), "run": run_id(), "phase": PHASE,
           "event": event, **kw}
    line = scrub(json.dumps(rec, default=str))
    short = scrub(json.dumps({k: v for k, v in kw.items() if k not in BULKY}, default=str))[:700]
    with _LOCK:
        with open(_ev() / f"a9-{rec['run']}.jsonl", "a") as fh:
            fh.write(line + "\n")
        print(f"[{rec['t']}] {PHASE} {event} {short}", flush=True)
    return rec


def write_json(name: str, value: Any) -> None:
    tmp = _ev() / (name + ".tmp")
    tmp.write_text(scrub(json.dumps(value, indent=1, sort_keys=True, default=str)))
    tmp.replace(_ev() / name)


def read_json(name: str, default: Any) -> Any:
    try:
        return json.loads((_ev() / name).read_text())
    except (OSError, ValueError):
        return default


def state() -> dict[str, Any]:
    return read_json("state.json", {})


def save_state(**kw: Any) -> dict[str, Any]:
    st = state()
    st.update(kw)
    write_json("state.json", st)
    return st


class _ScrubFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        return scrub(super().format(record))


def setup_logging() -> None:
    """Library logs (academy, aiohttp, globus) go through scrub() too: an aiohttp error's repr carries its request's
    headers, the Authorization one included."""
    h = logging.StreamHandler()
    h.setFormatter(_ScrubFormatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
    logging.basicConfig(level=logging.WARNING, handlers=[h], force=True)
    logging.getLogger("academy.exchange.cloud.client").setLevel(logging.CRITICAL)   # see steward.py

    def hook(t: type[BaseException], v: BaseException, tb: Any) -> None:
        sys.stderr.write(scrub("".join(traceback.format_exception(t, v, tb))))

    sys.excepthook = hook
    threading.excepthook = lambda a: hook(a.exc_type, a.exc_value, a.exc_traceback)  # type: ignore[arg-type]


def die(msg: str) -> None:
    emit("refused", why=msg)
    raise SystemExit(f"a9: {msg}")


# ---------------------------------------------------------------- what runs on the node (shell)

def esc(cmd: str) -> str:
    """ShellFunction runs cmd.format(**kwargs): double the braces so shell survives it (hpc_bridge.runner's rule)."""
    return cmd.replace("{", "{{").replace("}", "}}")


IDENT = ('echo "HOST=$(hostname)"; echo "JOB=$PBS_JOBID"; echo "WORKDIR=$PBS_O_WORKDIR"; '
         'echo "NOW=$(date -u +%FT%TZ)"\n')


def probe_script() -> str:
    """A8: the hosted exchange's host on 443 from the compute node, directly and through ALCF's proxy (env, as the
    steward's aiohttp would use it), plus PyPI both ways (the venv needs it). Any HTTP answer = reachable."""
    return (IDENT
            + f"H={EXCHANGE_HOST}; P={PROXY}; N={NO_PROXY}\n"
            + "env | grep -i '_proxy=' | sed 's/^/ENVPX /'\n"
            + 'echo "DNS=$(getent hosts $H | head -1)"\n'
            + "pr() { n=$1; shift; o=$(\"$@\" -sS -o /dev/null --max-time 20 "
              "-w '%{http_code} %{time_connect} %{time_appconnect} %{time_total}' 2>&1); rc=$?; "
              "echo \"PROBE $n rc=$rc $(printf '%s' \"$o\" | tr '\\n' ' ')\"; }\n"
            + "pr exchange_direct curl --noproxy '*' https://$H/\n"
            + "pr exchange_proxy_env env https_proxy=$P http_proxy=$P no_proxy=$N curl https://$H/\n"
            + "pr pypi_direct curl --noproxy '*' https://pypi.org/simple/academy-py/\n"
            + "pr pypi_proxy_env env https_proxy=$P http_proxy=$P no_proxy=$N curl https://pypi.org/simple/academy-py/\n"
            + "if timeout 10 bash -c \"exec 3<>/dev/tcp/$H/443\" 2>/dev/null; then echo TCP_DIRECT=ok; "
              "else echo TCP_DIRECT=fail; fi\n")


GPU_TASK = (IDENT + 'echo "CVD=${CUDA_VISIBLE_DEVICES-unset}"; echo "RANK=${PARSL_WORKER_RANK-unset}"; '
            'echo "PID=$$"; echo "GPUS=$(nvidia-smi -L 2>/dev/null | wc -l)"\nsleep 30\n')


LOG_TAIL = IDENT + f"tail -n 60 $HOME/{NODE_DIR}/jobs/$PBS_JOBID/steward.log 2>&1 | sed 's/^/LOG /'\n"


def t1_script(run: str) -> str:
    """Block 3's long task. A rerun (if anything retries it after the cancel) exits at once."""
    m = f"$HOME/{NODE_DIR}/a9-{run}-b3-t1"
    return IDENT + f"if [ -e {m} ]; then echo RETRIED=1; exit 0; fi\ntouch {m}\nsleep 420\necho SLEPT=1\n"


def t2_script(remove_token: bool) -> str:
    """Block 3's queued task. It ends the spike's use of the token file, once this block's steward has registered
    (steward.up: it read the file at start; a removed file leaves its header as it was)."""
    up = f"$HOME/{NODE_DIR}/jobs/$PBS_JOBID/steward.up"
    wait = (f"s=0; for i in $(seq 60); do if [ -e {up} ]; then s=1; break; fi; sleep 1; done; "
            "echo STEWARD_UP=$s\n")
    tail = f"rm -f $HOME/{NODE_DIR}/token && echo TOKEN_REMOVED=1\n" if remove_token else ""
    return IDENT + wait + tail


def parse_kv(stdout: str) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for ln in (stdout or "").splitlines():
        m = re.match(r"([A-Z][A-Z0-9_]*)=(.*)$", ln)
        if m:
            out[m.group(1).lower()] = m.group(2)
    return out


def parse_probe(stdout: str) -> dict[str, Any]:
    out: dict[str, Any] = {"probes": {}, "envpx": []}
    for ln in (stdout or "").splitlines():
        if ln.startswith("ENVPX "):
            out["envpx"].append(ln[6:])
        m = re.match(r"PROBE (\S+) rc=(\d+) ?(.*)$", ln)
        if m:
            rest = m.group(3).split()
            rec: dict[str, Any] = {"rc": int(m.group(2))}
            if int(m.group(2)) == 0 and len(rest) >= 4:
                rec.update(http=rest[0], connect_s=rest[1], tls_s=rest[2], total_s=rest[3])
            else:
                rec["error"] = m.group(3)[:300]
            out["probes"][m.group(1)] = rec
    out.update({k: v for k, v in parse_kv(stdout).items() if k in ("host", "job", "workdir", "dns", "tcp_direct")})
    return out


def egress_mode(probe: dict[str, Any], what: str) -> str:
    """`direct` if the direct probe got any HTTP answer, else `proxy` if the proxy one did, else `none`."""
    p = probe.get("probes", {})
    if p.get(f"{what}_direct", {}).get("rc") == 0:
        return "direct"
    if p.get(f"{what}_proxy_env", {}).get("rc") == 0:
        return "proxy"
    return "none"


def proxy_env(mode: str) -> dict[str, str]:
    return {"https_proxy": PROXY, "http_proxy": PROXY, "no_proxy": NO_PROXY} if mode == "proxy" else {}


# ---------------------------------------------------------------- the worker_init snippet

_SAFE_ARG = re.compile(r"[A-Za-z0-9._-]*")
_SAFE_ENV = re.compile(r"[A-Za-z0-9:/.,_-]+")


def snippet_problems(s: str) -> list[str]:
    """What would break this worker_init on Polaris's template. The MEP json.dumps()es a user string and the template
    writes `worker_init: {{ worker_init[1:-1] }}; <the facility's init>` as a YAML PLAIN scalar, so the snippet must
    be the same after JSON escaping (no `"`, `\\`, control or non-ASCII characters) and a valid plain scalar in the
    middle of a line (no `: `, no ` #`, no leading indicator); braces are kept out for Jinja's sake. And it must end
    with `& :`, so the `; ` that follows parses (A4)."""
    bad = []
    if json.dumps(s)[1:-1] != s:
        bad.append("changes under JSON escaping")
    if not s.isascii() or any(not c.isprintable() for c in s):
        bad.append("non-ASCII or control characters")
    for tok, why in (("'", "single quote"), ("{", "brace"), ("}", "brace"), ("#", "hash"), (": ", "colon-space"),
                     ("`", "backtick"), ("\\", "backslash")):
        if tok in s:
            bad.append(f"contains {why} {tok!r}")
    if s[:1] in "-?:,[]{}#&*!|>'\"%@` ":
        bad.append("starts with a YAML indicator")
    if not s.endswith("& :"):
        bad.append("does not end with '& :'")
    return bad


def steward_snippet(ledger_id: str, collector: str, proxy: dict[str, str]) -> str:
    """Start the steward in the background as a DIRECT child of the batch shell (one simple command before `&`: no
    `&&` list, which would put a subshell between them and defeat PR_SET_PDEATHSIG). The proxy variables are
    assignments on that one command, so neither the batch shell nor the worker gets them. The credential is named by
    its path only."""
    if not _SAFE_ARG.fullmatch(ledger_id) or not _SAFE_ARG.fullmatch(collector):
        raise ValueError("ledger id and collector id: [A-Za-z0-9._-] only")
    for k, v in proxy.items():
        if not re.fullmatch(r"[a-z_]+", k) or not _SAFE_ENV.fullmatch(v):
            raise ValueError(f"proxy variable {k} has unsafe characters")
    h = f"$HOME/{NODE_DIR}"
    env = "".join(f"{k}={v} " for k, v in sorted(proxy.items()))
    cmd = ("HPCB_STEWARD_HOME=$__hpcb_swh HPCB_STEWARD_CRED=$__hpcb_swh/token ACADEMY_HOME=$__hpcb_swh/academy "
           + env + "$__hpcb_swh/venv/bin/python $__hpcb_swh/steward.py "
           + f"--ledger-id {ledger_id} " + (f"--collector {collector} " if collector else "")
           + "--dir $__hpcb_swd </dev/null >>$__hpcb_swd/steward.log 2>&1 & :")
    s = "; ".join([f"__hpcb_swh={h}", "__hpcb_swd=$__hpcb_swh/jobs/$PBS_JOBID", "mkdir -p $__hpcb_swd", cmd])
    bad = snippet_problems(s)
    if bad:
        raise ValueError(f"worker_init snippet: {bad}")
    return s


def uec(phase: str, run: str, *, nonce: str | None = None, worker_init: str | None = None,
        **over: Any) -> dict[str, Any]:
    """A user endpoint config for one block: the caps fixed, a fresh pool token per call (a fresh user endpoint)."""
    cfg: dict[str, Any] = {"account": ACCOUNT, "queue": QUEUE, "walltime": WALLTIME, "nodes_per_block": 1,
                           "init_blocks": 0, "min_blocks": 0, "max_blocks": 1, "max_idletime": 60,
                           "max_workers_per_node": 1,
                           "hpcb_pool": f"a9-{run}-{phase}-{nonce or time.strftime('%H%M%S')}"}
    cfg.update(over)
    if worker_init is not None:
        cfg["worker_init"] = worker_init
    fixed = {"account": ACCOUNT, "queue": QUEUE, "walltime": WALLTIME, "nodes_per_block": 1, "max_blocks": 1,
             "min_blocks": 0, "init_blocks": 0}
    for k, v in fixed.items():
        if cfg[k] != v:
            raise ValueError(f"UEC {k}={cfg[k]!r}: the approved run fixes {v!r}")
    return cfg


def uec_b1(run: str, nonce: str | None = None) -> dict[str, Any]:
    return uec("b1", run, nonce=nonce, max_workers_per_node=2)


def uec_b2(run: str, snippet: str, nonce: str | None = None) -> dict[str, Any]:
    # max_idletime 600: parsl's own scale-in must not beat end() to the block; the user endpoint's idle exit
    # (~5.5 min after the last result) or the walltime still ends it if end() fails.
    return uec("b2", run, nonce=nonce, worker_init=snippet, available_accelerators=4, max_workers_per_node=4,
               max_idletime=600)


def uec_b3(run: str, snippet: str, nonce: str | None = None) -> dict[str, Any]:
    return uec("b3", run, nonce=nonce, worker_init=snippet, max_workers_per_node=1, max_idletime=600)


# ---------------------------------------------------------------- what runs on the node (Python tasks)
# Self-contained (imports inside, no module globals). Submitted ONLY through node_fn(): Globus Compute's default
# serializer (DillCode) pickles a function by value, and a function of this module would carry this module's globals,
# where the secrets live. Code objects ship, so this process must run the workers' Python (3.13).

NODE_PY = (3, 13)


def node_fn(fn: Any) -> Any:
    """`fn` rebuilt from its source in a namespace of its own (a module name nothing can import, so dill ships it by
    value), whose globals are that namespace alone."""
    import inspect
    ns: dict[str, Any] = {"__name__": "hpcb_a9_node"}
    exec(compile(inspect.getsource(fn), f"<a9 node task {fn.__name__}>", "exec"), ns)  # noqa: S102 — our own source
    return ns[fn.__name__]

def put_token(rel_dir: str, token: str) -> dict:
    """Write the exchange token to ~/<rel_dir>/token, 0600 in a 0700 directory; report modes, never the value."""
    import os
    import stat
    try:
        d = os.path.join(os.path.expanduser("~"), rel_dir)
        os.makedirs(d, exist_ok=True)
        os.chmod(d, 0o700)
        path = os.path.join(d, "token")
        tmp = path + ".tmp"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0), 0o600)
        try:
            os.fchmod(fd, 0o600)
            data = token.strip().encode()
            while data:
                data = data[os.write(fd, data):]
        finally:
            os.close(fd)
        os.replace(tmp, path)
        st, dst = os.stat(path), os.stat(d)
        with open(path) as fh:
            same = fh.read().strip() == token.strip()
        return {"path": path, "mode": oct(stat.S_IMODE(st.st_mode)), "dir_mode": oct(stat.S_IMODE(dst.st_mode)),
                "uid_ok": st.st_uid == os.getuid(), "bytes": st.st_size, "matches": same,
                "ok": same and stat.S_IMODE(st.st_mode) == 0o600 and stat.S_IMODE(dst.st_mode) == 0o700}
    except Exception as exc:  # noqa: BLE001 — reported, with the value scrubbed out of the message
        return {"ok": False, "error": type(exc).__name__, "msg": str(exc).replace(token.strip(), "<redacted>")[:300]}


def node_setup(rel_dir: str, steward_src: str, steward_conf: dict, pip_env: dict, spec: str) -> dict:
    """The steward's own venv (academy-py only) and its files in ~/<rel_dir> (0700). No credential here."""
    import hashlib
    import json
    import os
    import subprocess
    import sys
    import time
    home = os.path.expanduser("~")
    base = os.path.join(home, rel_dir)
    out: dict = {"base": base, "worker_python": sys.executable, "worker_version": sys.version.split()[0]}
    try:
        for p in (base, os.path.join(base, "jobs"), os.path.join(base, "academy")):
            os.makedirs(p, exist_ok=True)
            os.chmod(p, 0o700)
        for name, text in (("steward.py", steward_src), ("steward.json", json.dumps(steward_conf, indent=1))):
            p = os.path.join(base, name)
            fd = os.open(p + ".tmp", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w") as fh:
                fh.write(text)
            os.replace(p + ".tmp", p)
        out["steward_sha12"] = hashlib.sha256(steward_src.encode()).hexdigest()[:12]
        venv = os.path.join(base, "venv")
        py = os.path.join(venv, "bin", "python")
        t = time.time()
        if not os.path.exists(py):
            r = subprocess.run([sys.executable, "-m", "venv", venv], capture_output=True, text=True, timeout=600)
            out["venv_rc"], out["venv_err"] = r.returncode, r.stderr[-500:]
        out["venv_s"] = round(time.time() - t, 1)
        env = dict(os.environ)
        env.update(pip_env)
        env["PIP_DISABLE_PIP_VERSION_CHECK"] = "1"
        t = time.time()
        r = subprocess.run([py, "-m", "pip", "install", "--quiet", spec], env=env, capture_output=True, text=True,
                           timeout=900)
        out["pip_rc"], out["pip_s"] = r.returncode, round(time.time() - t, 1)
        out["pip_tail"] = (r.stdout + r.stderr)[-1500:]
        # from a bare environment: the worker_init runs before the facility's own init (no modules, no PATH additions)
        r = subprocess.run(["/usr/bin/env", "-i", "HOME=" + home, "PATH=/usr/bin:/bin", py, "-c",
                            "import academy, aiohttp, sys; print(academy.__version__, sys.version.split()[0])"],
                           capture_output=True, text=True, timeout=180)
        out["bare_import"] = {"rc": r.returncode, "out": r.stdout.strip(), "err": r.stderr[-300:]}
        out["python_realpath"] = os.path.realpath(py)
        out["modes"] = {n: oct(os.stat(os.path.join(base, n)).st_mode & 0o777)
                        for n in (".", "steward.py", "steward.json", "jobs", "academy")}
        out["ok"] = out["pip_rc"] == 0 and r.returncode == 0 and r.stdout.startswith("1.0.0")
    except Exception as exc:  # noqa: BLE001 — reported
        out.update(ok=False, error=f"{type(exc).__name__}: {str(exc)[:300]}")
    return out


def exchange_smoke(rel_dir: str, url: str, proxy: dict) -> dict:
    """From the steward's venv, with the token FILE and the chosen proxy env: open a client on the hosted exchange and
    discover. The script reads the file itself; nothing secret is in its source, its argv or its environment."""
    import json
    import os
    import subprocess
    home = os.path.expanduser("~")
    base = os.path.join(home, rel_dir)
    code = (
        "import asyncio, json, logging, os, time\n"
        "logging.getLogger('academy.exchange.cloud.client').setLevel(logging.CRITICAL)\n"
        "from academy.exchange.cloud.client import HttpExchangeFactory\n"
        "tok = open(os.path.join(os.environ['A9_BASE'], 'token')).read().strip()\n"
        "async def main():\n"
        "    t = time.time()\n"
        "    f = HttpExchangeFactory(os.environ['A9_URL'], additional_headers={'Authorization': 'Bearer ' + tok},"
        " retries=1)\n"
        "    uc = await asyncio.wait_for(f.create_user_client(name='a9-smoke', start_listener=False), 60)\n"
        "    try:\n"
        "        n = len(await asyncio.wait_for(uc.discover('hpcb_steward.Steward'), 30))\n"
        "    finally:\n"
        "        await asyncio.wait_for(uc.close(), 15)\n"
        "    return {'ok': True, 'ms': round((time.time() - t) * 1000), 'stewards_listed': n}\n"
        "try:\n"
        "    r = asyncio.run(main())\n"
        "except BaseException as e:\n"
        "    r = {'ok': False, 'error': (type(e).__name__ + ': ' + str(e))[:300].replace(tok, '<redacted>')}\n"
        "print(json.dumps(r))\n")
    env = {"HOME": home, "PATH": "/usr/bin:/bin", "ACADEMY_HOME": os.path.join(base, "academy"), "A9_BASE": base,
           "A9_URL": url, **proxy}
    try:
        r = subprocess.run([os.path.join(base, "venv", "bin", "python"), "-c", code], env=env,
                           stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=240)
        try:
            res = json.loads(r.stdout.strip().splitlines()[-1])
        except (ValueError, IndexError):
            res = {"ok": False, "rc": r.returncode}
        res["stderr_tail"] = r.stderr[-800:]
    except Exception as exc:  # noqa: BLE001
        res = {"ok": False, "error": f"{type(exc).__name__}: {str(exc)[:300]}"}
    try:
        with open(os.path.join(base, "token")) as fh:
            tok = fh.read().strip()
        if len(tok) >= 8:
            res = json.loads(json.dumps(res).replace(tok, "<redacted>"))
    except OSError:
        pass
    return res


def leak_scan(rel_dir: str) -> dict:
    """A7 on the real node: is the token (read from its file here) in the steward's argv or environment, the worker's
    environment, the job's qstat -f, the steward's logs or any file in the user endpoint's directory? Also: is the
    steward a direct child of the batch shell, and are the proxy variables on the steward only? Reports booleans."""
    import json
    import os
    import subprocess
    home = os.path.expanduser("~")
    base = os.path.join(home, rel_dir)
    try:
        with open(os.path.join(base, "token"), "rb") as fh:
            needle = fh.read().strip()
    except OSError as exc:
        return {"ok": False, "error": f"no token file: {type(exc).__name__}"}
    if len(needle) < 16:
        return {"ok": False, "error": "token file too short to scan for"}
    found: list = []
    checked: list = []

    def read(path: str, limit: int = 50_000_000):
        try:
            with open(path, "rb") as fh:
                return fh.read(limit)
        except OSError:
            return None

    def check(name: str, data) -> None:
        if data is None:
            return
        checked.append(name)
        if needle in data:
            found.append(name)

    def proxy_names(env: bytes) -> list:
        return sorted({kv.split(b"=", 1)[0].decode(errors="replace") for kv in env.split(b"\0")
                       if b"=" in kv and kv.split(b"=", 1)[0].lower().endswith(b"proxy")})

    stewards = []
    try:
        pids = os.listdir("/proc")
    except OSError:   # not Linux (the hermetic tests)
        pids = []
    for d in pids:
        if not d.isdigit():
            continue
        cmd = read(f"/proc/{d}/cmdline") or b""
        if b"steward.py" not in cmd:
            continue
        env = read(f"/proc/{d}/environ") or b""
        check(f"steward {d} cmdline", cmd)
        check(f"steward {d} environ", env)
        try:
            ppid = int((read(f"/proc/{d}/stat") or b"").rsplit(b")", 1)[1].split()[1])
        except (IndexError, ValueError):
            ppid = None
        parent = (read(f"/proc/{ppid}/cmdline") or b"").replace(b"\0", b" ").decode(errors="replace")[:200]
        stewards.append({"pid": int(d), "ppid": ppid, "parent": parent, "proxy_vars": proxy_names(env),
                         "cmdline": cmd.replace(b"\0", b" ").decode(errors="replace")[:400]})
    wenv = read("/proc/self/environ") or b""
    check("worker environ", wenv)
    job = os.environ.get("PBS_JOBID", "")
    if job:
        try:
            check("qstat -f", subprocess.run(["qstat", "-f", job], capture_output=True, timeout=30).stdout)
        except Exception:  # noqa: BLE001
            pass
    n = 0
    for root in (os.path.join(base, "jobs"), os.environ.get("PBS_O_WORKDIR", "")):
        if not root or not os.path.isdir(root):
            continue
        for dp, _dn, fns in os.walk(root):
            for fn in fns:
                n += 1
                if n > 3000:
                    break
                p = os.path.join(dp, fn)
                try:
                    if os.path.getsize(p) > 50_000_000:
                        continue
                except OSError:
                    continue
                check(p, read(p))
    tail = ""
    log = os.path.join(base, "jobs", job, "steward.log")
    data = read(log)
    if data:
        tail = b"\n".join(data.splitlines()[-30:]).decode(errors="replace")
    res = {"ok": True, "clean": not found, "found": found, "checked": len(checked), "stewards": stewards,
           "worker_proxy_vars": proxy_names(wenv), "job": job, "log_tail": tail}
    return json.loads(json.dumps(res).replace(needle.decode(errors="replace"), "<redacted>"))


# ---------------------------------------------------------------- IRI (ALCF): the watch, the ledger, the cancel

_iri: tuple[float, str] | None = None


def _iri_token() -> str:
    global _iri
    if _iri and time.time() - _iri[0] < 600:
        return _iri[1]
    exe = shutil.which("alcf-tokens") or os.path.expanduser("~/.local/bin/alcf-tokens")
    r = subprocess.run([exe, "get-token", "iri"], capture_output=True, text=True, timeout=90)
    lines = [ln.strip() for ln in (r.stdout or "").splitlines() if ln.strip()]
    if r.returncode or not lines:
        raise SystemExit("a9: no IRI token: run `alcf-tokens login iri` in your own terminal")
    secret(lines[-1])
    _iri = (time.time(), lines[-1])
    return lines[-1]


def _h() -> dict[str, str]:
    return {"Authorization": f"Bearer {_iri_token()}", "Content-Type": "application/json"}


def _items(page: Any) -> list[dict[str, Any]]:
    if isinstance(page, list):
        return page
    for k in ("items", "jobs", "data", "results"):
        if isinstance(page, dict) and isinstance(page.get(k), list):
            return page[k]
    return []


def iri_jobs(historical: bool = False, body: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    import requests
    body = {"owner": OWNER, "accountingId": ACCOUNT} if body is None else body
    out: list[dict[str, Any]] = []
    off = 0
    while True:
        r = requests.post(f"{IRI}/compute/status/{RID}", params={"historical": str(historical).lower(), "limit": 100,
                          "offset": off}, json=body, headers=_h(), timeout=60)
        r.raise_for_status()
        items = _items(r.json())
        out += items
        if len(items) < 100 or off > 2000:
            return out
        off += 100


def iri_job(job_id: str) -> Any:
    import requests
    r = requests.get(f"{IRI}/compute/status/{RID}/{job_id}", params={"historical": "true"}, headers=_h(), timeout=60)
    r.raise_for_status()
    return r.json()


def iri_cancel(job_id: str) -> int:
    import requests
    r = requests.delete(f"{IRI}/compute/cancel/{RID}/{job_id}", headers=_h(), timeout=60)
    emit("iri_cancel", job=job_id, http=r.status_code, body=(r.text or "")[:300])
    return r.status_code


def fs_ls(path: str, wait_s: int = 60) -> tuple[int, Any]:
    """IRI filesystem `ls` (asynchronous: a task id to poll). Works on hidden paths; head/tail do not."""
    import requests
    r = requests.post(f"{IRI}/filesystem/ls/{FSRID}", json={"path": path}, headers=_h(), timeout=60)
    try:
        out = r.json()
    except ValueError:
        return r.status_code, r.text[:300]
    if r.status_code != 200 or not (isinstance(out, dict) and out.get("task_id")):
        return r.status_code, out
    t0 = time.time()
    while time.time() - t0 < wait_s:
        j = requests.get(f"{IRI}/task/{out['task_id']}", headers=_h(), timeout=60).json()
        st = str(j.get("status")).lower()
        if st in ("completed", "failed", "canceled", "error"):
            return (200 if st == "completed" else 500), j.get("result", j)
        time.sleep(2)
    return 504, {"timeout": out["task_id"]}


def uep_alive(uep_dir: str) -> bool | None:
    """A MEP-spawned user endpoint keeps daemon.pid in its directory while it lives (Polaris spikes, S3a)."""
    code, out = fs_ls(uep_dir)
    if code != 200:
        emit("fs_ls_err", path=uep_dir, http=code, body=str(out)[:300])
        return None
    return "daemon.pid" in json.dumps(out)


def _dig(d: Any, *paths: str) -> Any:
    for p in paths:
        cur, ok = d, True
        for part in p.split("."):
            if isinstance(cur, dict) and part in cur:
                cur = cur[part]
            else:
                ok = False
                break
        if ok and cur not in (None, ""):
            return cur
    return None


def jid(j: dict[str, Any]) -> str:
    return str(_dig(j, "id", "job_id", "jobId", "native_id") or "")


def jstate(j: dict[str, Any]) -> str:
    return str(_dig(j, "status.state", "state", "status.status", "status") or "").lower()


def short(job: str | None) -> str:
    return (job or "").split(".")[0]


def maybe_ours(j: dict[str, Any], base: set[str]) -> bool:
    """Not in the baseline snapshot, and not in a queue we never use (a record without a queue counts as ours)."""
    q = _dig(j, "job_spec.attributes.queue_name", "queue_name", "queue")
    return bool(jid(j)) and jid(j) not in base and short(jid(j)) not in base and q in (None, QUEUE)


def fold(led: dict[str, Any], live: dict[str, dict[str, Any]], phase: str, now: float) -> list[str]:
    """Fold one IRI read of our live jobs into the ledger (in place). Returns the jobs newly seen ended."""
    for k, j in live.items():
        e = led.setdefault(k, {"phase": phase, "first_seen": now})
        st = jstate(j)
        e["state"], e["last_seen"] = st, now
        if st in ("active", "running"):
            e.setdefault("first_active", now)
            e["last_active"] = now
        if st not in LIVE:
            e.setdefault("ended_seen", now)
    ended = []
    for k, e in led.items():
        if k not in live and "ended_seen" not in e:
            e["ended_seen"] = now
            ended.append(k)
    return ended


def tally(led: dict[str, Any], poll_s: float = POLL_S) -> float:
    """Node-hours, conservatively: each job from its first poll seen active to its last one plus a poll; a job last
    seen active and then seen gone counts until it was seen gone, however long nobody looked."""
    nh = 0.0
    for e in led.values():
        if "first_active" not in e:
            continue
        stop = e["last_active"] + poll_s
        if "ended_seen" in e and e.get("state") in ("active", "running"):
            stop = max(stop, e["ended_seen"])
        nh += (stop - e["first_active"]) / 3600.0
    return nh


def ours_live(led: dict[str, Any]) -> dict[str, Any]:
    return {k: e for k, e in led.items() if "ended_seen" not in e}


def stop_reason(led: dict[str, Any], phase: str, now: float) -> str | None:
    """Why everything of ours must be cancelled now, or None."""
    nh = tally(led)
    if nh >= ABORT_NH:
        return f"cap: {nh:.3f} node-hours observed (abort line {ABORT_NH}, hard stop {CAP_NH})"
    for k, e in ours_live(led).items():
        if e.get("state") in QUEUED and now - e["first_seen"] > QUEUE_PATIENCE_S:
            return f"queue patience: {k} queued {int(now - e['first_seen'])} s (limit {QUEUE_PATIENCE_S})"
    n = sum(1 for e in led.values() if e.get("phase") == phase)
    if n > MAX_JOBS.get(phase, 0):
        return f"blocks: {n} jobs of ours in {phase} (at most {MAX_JOBS.get(phase, 0)})"
    if len(led) > MAX_JOBS_TOTAL:
        return f"blocks: {len(led)} jobs of ours in the session (at most {MAX_JOBS_TOTAL})"
    return None


def preflight(led: dict[str, Any], phase: str) -> str | None:
    """Refuse to start a phase unless its worst case (every job it may make at full walltime) fits under the hard
    stop, so even a runner that dies mid-block cannot pass it."""
    if ours_live(led):
        return f"a job of ours is still live: {sorted(ours_live(led))} (wait, or `a9.py sweep`)"
    worst = tally(led) + MAX_JOBS[phase] * BLOCK_NH
    if worst > CAP_NH + 1e-9:
        return f"worst case {worst:.2f} node-hours > the hard stop {CAP_NH} ({tally(led):.3f} spent)"
    return None


def baseline() -> set[str]:
    b = read_json("baseline.json", None)
    if b is None:
        raise SystemExit("a9: no baseline: run `a9.py check` first")
    return set(b["job_ids"]) | {short(x) for x in b["job_ids"]}


def observe(phase: str) -> dict[str, Any]:
    led = read_json("ledger.json", {})
    base = baseline()
    live = {jid(j): j for j in iri_jobs(historical=False) if maybe_ours(j, base)}
    for k in fold(led, live, phase, time.time()):
        try:
            led[k]["record_final"] = iri_job(k)
        except Exception as exc:  # noqa: BLE001
            led[k]["record_final_err"] = repr(exc)[:200]
        emit("job_ended", job=k, job_phase=led[k].get("phase"), state_last=led[k].get("state"))
    write_json("ledger.json", led)
    return led


def cancel_all(led: dict[str, Any]) -> None:
    for k in ours_live(led):
        iri_cancel(k)


def enforce(led: dict[str, Any], phase: str) -> dict[str, Any]:
    why = stop_reason(led, phase, time.time())
    if why:
        emit("abort", why=why, nh=round(tally(led), 3), live={k: e.get("state") for k, e in ours_live(led).items()})
        cancel_all(led)
        raise Abort(why)
    return led


def guard(phase: str) -> dict[str, Any]:
    return enforce(observe(phase), phase)


def nap(phase: str, seconds: float) -> None:
    """Sleep, still guarding the spend every POLL_S."""
    t0 = time.time()
    while time.time() - t0 < seconds:
        time.sleep(min(POLL_S, max(0.0, seconds - (time.time() - t0))))
        guard(phase)


def entry(led: dict[str, Any], job: str | None) -> tuple[str | None, dict[str, Any] | None]:
    for k, e in led.items():
        if job and short(k) == short(job):
            return k, e
    return None, None


# ---------------------------------------------------------------- Globus Compute

def executor(cfg: dict[str, Any]) -> Any:
    from globus_compute_sdk import Executor
    ex = Executor(endpoint_id=MEP, user_endpoint_config=cfg)
    ex._task_group_id = None   # a fresh, service-minted task group per Executor (spike S1/S8)
    return ex


def shell(cmd: str, walltime: int = 900) -> Any:
    from globus_compute_sdk import ShellFunction
    return ShellFunction(esc(cmd), walltime=walltime, snippet_lines=400)


def result_of(fut: Any, name: str) -> dict[str, Any]:
    try:
        r = fut.result(timeout=0)
    except Exception as exc:  # noqa: BLE001
        emit("task_failed", task=name, error=repr(exc)[:600])
        return {"error": repr(exc)[:600]}
    if isinstance(r, dict):
        emit("task_done", task=name, result=r, ok=r.get("ok"))
        return r
    so = getattr(r, "stdout", str(r))
    info = parse_kv(so)
    info["stdout"] = so
    emit("task_done", task=name, rc=getattr(r, "returncode", None),
         ident={k: v for k, v in info.items() if k != "stdout"}, stdout=so)
    return info


def wait_futs(phase: str, futs: dict[str, Any], timeout_s: int) -> dict[str, Any]:
    """Wait for every future, guarding the spend each poll. A future not done in time is recorded as such."""
    done: dict[str, Any] = {}
    t0 = time.time()
    while len(done) < len(futs) and time.time() - t0 < timeout_s:
        pending = [f for n, f in futs.items() if n not in done]
        cf.wait(pending, timeout=POLL_S, return_when=cf.FIRST_COMPLETED)
        for n, f in futs.items():
            if n not in done and f.done():
                done[n] = result_of(f, n)
        led = guard(phase)
        emit("tick", done=sorted(done), nh=round(tally(led), 3),
             live={k: e.get("state") for k, e in ours_live(led).items()})
    for n in futs:
        if n not in done:
            done[n] = {"error": "timed out waiting"}
            emit("task_timeout", task=n)
    return done


def wait_quiet(phase: str, max_s: int) -> dict[str, Any]:
    t0 = time.time()
    led: dict[str, Any] = {}
    while time.time() - t0 < max_s:
        led = guard(phase)
        if not ours_live(led):
            emit("quiet", after_s=int(time.time() - t0), nh=round(tally(led), 3))
            return led
        time.sleep(POLL_S)
    emit("not_quiet", live={k: e.get("state") for k, e in ours_live(led).items()})
    return led


def watch_end(phase: str, block: str, t_end: float, watch_s: int = 180) -> dict[str, Any]:
    """After end(): when the block left IRI's live list (polled every FAST_S), and whether a new job of ours appeared
    within watch_s. A relaunch is recorded BEFORE the spend rules run (in b2 it is one job too many: abort)."""
    gone = relaunch = relaunch_after = None
    while time.time() - t_end < watch_s:
        led = observe(phase)
        _k, e = entry(led, block)
        if gone is None and (e is None or "ended_seen" in e):
            gone = (e or {}).get("ended_seen", time.time())
            emit("block_gone", job=block, after_end_s=round(gone - t_end, 1))
        new = [x for x, ee in led.items() if short(x) != short(block) and ee["first_seen"] > t_end - 5]
        if new and relaunch is None:
            relaunch = new[0]
            relaunch_after = round(led[relaunch]["first_seen"] - t_end, 1)
            emit("relaunch_seen", job=relaunch, after_end_s=relaunch_after)
        enforce(led, phase)
        if relaunch:
            break
        time.sleep(FAST_S)
    return {"gone_after_s": round(gone - t_end, 1) if gone else None, "relaunch": relaunch,
            "relaunch_after_s": relaunch_after, "watched_s": watch_s}


def wait_block_active(phase: str, max_s: int, futs: list[Any]) -> str | None:
    """The first job of this phase seen active; None after max_s, or as soon as a task already failed."""
    t0 = time.time()
    while time.time() - t0 < max_s:
        led = guard(phase)
        act = [k for k, e in ours_live(led).items() if e.get("phase") == phase and e.get("state") in ("active",
                                                                                                         "running")]
        if act:
            return act[0]
        if any(f.done() for f in futs):
            for i, f in enumerate(futs):
                if f.done():
                    result_of(f, f"early{i}")
            return None
        time.sleep(POLL_S)
    return None


# ---------------------------------------------------------------- Academy: the sign-in and the lead's side

def exchange_header(min_left_h: float = 6.0) -> tuple[str, dict[str, Any]]:
    """The hosted exchange's Authorization header from the user's sign-in store, refreshed if it has under
    min_left_h left. Registered as a secret before anything else sees it. Returns (header, facts without it)."""
    if not os.environ.get("ACADEMY_HOME"):
        raise SystemExit("a9: set ACADEMY_HOME to the sign-in store (SIGNIN.md)")
    for v in ("ACADEMY_EXCHANGE_CLIENT_ID", "ACADEMY_GLOBUS_SCOPE_ID", "ACADEMY_GLOBUS_CLIENT_ID",
              "ACADEMY_GLOBUS_CLIENT_SECRET"):
        if os.environ.get(v):
            raise SystemExit(f"a9: unset {v}: it points academy away from the hosted exchange's user sign-in")
    from academy.exchange.cloud.login import get_user_app
    from academy.exchange.cloud.scopes import AcademyExchangeScopes as S
    app = get_user_app()
    app.add_scope_requirements({S.resource_server: [S.academy_exchange]})
    if app.login_required():
        raise SystemExit("a9: not signed in to Academy's hosted exchange: run SIGNIN.md's command in your terminal")
    authz = app.get_authorizer(S.resource_server)

    def left() -> float:
        try:
            d = app.token_storage.get_token_data(S.resource_server)
        except Exception:  # noqa: BLE001 — unknown expiry counts as none left (a refresh is tried)
            return 0.0
        return (d.expires_at_seconds - time.time()) if d and d.expires_at_seconds else 0.0

    refreshed = False
    if left() < min_left_h * 3600 and hasattr(authz, "handle_missing_authorization"):
        refreshed = bool(authz.handle_missing_authorization())
    hdr = authz.get_authorization_header() or ""
    secret(hdr)
    secret(hdr.split(" ", 1)[-1])
    if not hdr.lower().startswith("bearer "):
        raise SystemExit("a9: the sign-in store gave no bearer token")
    lf = left()
    return hdr, {"expires_in_h": round(lf / 3600, 2), "expires_at": round(time.time() + lf), "refreshed": refreshed,
                 "scope": str(S.academy_exchange)}


class Hub:
    """The lead's side of the hosted exchange: one event-loop thread, one user client, and (optionally) a collector
    agent the block's steward pushes its events to. Every call is bounded."""

    def __init__(self, header: str) -> None:
        import asyncio
        self.header = header
        self.loop = asyncio.new_event_loop()
        self.loop.set_exception_handler(lambda _l, ctx: emit("loop_error", msg=str(ctx.get("message")),
                                                             exc=repr(ctx.get("exception"))[:300]))
        self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        self.thread.start()
        self.events: list[dict[str, Any]] = []
        self.uc: Any = None
        self.rt: Any = None
        self.rt_task: Any = None
        self.collector_id = ""

    def call(self, make: Any, timeout: float) -> Any:
        import asyncio

        async def bounded() -> Any:
            return await asyncio.wait_for(make(), timeout)

        return asyncio.run_coroutine_threadsafe(bounded(), self.loop).result(timeout + 15)

    def _sink(self, ev: dict[str, Any]) -> None:
        with _LOCK:
            self.events.append(ev)
        emit("steward_event", kind=ev.get("kind"), job=ev.get("job"), agent=ev.get("agent"), seq=ev.get("seq"),
             reason=ev.get("reason"), fan_in_ms=round((ev["t_recv"] - ev.get("t_sent", ev["t_recv"])) * 1000, 1),
             ev=ev)

    def open(self, name: str, collector: bool) -> str:
        from academy.agent import Agent, action
        from academy.exchange.cloud.client import HttpExchangeFactory
        from academy.runtime import Runtime, RuntimeConfig
        from academy.serialize import SerializationStrategy
        json_ = SerializationStrategy.JSON
        sink = self._sink

        class A9Collector(Agent):
            @action
            async def event(self, ev: dict[str, Any]) -> bool:
                if not isinstance(ev, dict):
                    return False
                sink({**ev, "t_recv": time.time()})
                return True

        A9Collector.__module__ = "hpcb_a9"

        async def go() -> str:
            import asyncio
            factory = HttpExchangeFactory(EXCHANGE_URL, additional_headers={"Authorization": self.header}, retries=2)
            self.uc = await factory.create_user_client(name=f"a9-lead-{name}")
            if not collector:
                return ""
            reg = await self.uc.register_agent(A9Collector, name=f"a9-collector-{name}")
            self.rt = Runtime(A9Collector(), exchange_factory=factory, registration=reg,
                              config=RuntimeConfig(allowed_deserializers={json_}, default_serializer=json_))
            self.rt_task = asyncio.ensure_future(self.rt.run_until_complete())
            return str(reg.agent_id.uid)

        self.collector_id = self.call(go, 90)
        emit("hub_open", collector=self.collector_id or None)
        return self.collector_id

    def discover(self) -> tuple[list[str], float]:
        async def go() -> list[str]:
            return [str(a.uid) for a in await self.uc.discover("hpcb_steward.Steward")]

        t = time.time()
        ids = self.call(go, 30)
        return ids, round((time.time() - t) * 1000, 1)

    def action(self, aid: str, name: str, timeout: float, *args: Any) -> tuple[float, Any]:
        import uuid

        from academy.handle import Handle
        from academy.identifier import AgentId
        from academy.serialize import SerializationStrategy

        async def go() -> Any:
            h = Handle(AgentId(uid=uuid.UUID(aid)), exchange=self.uc, request_serializer=SerializationStrategy.JSON)
            return await h.action(name, *args)

        t = time.time()
        try:
            r = self.call(go, timeout)
        except Exception as exc:  # noqa: BLE001 — a dead or silent steward: bounded, recorded
            r = {"error": repr(exc)[:300]}
        return round((time.time() - t) * 1000, 1), r

    def statuses(self, ids: list[str], timeout: float = 8) -> dict[str, Any]:
        """status() to many at once, each bounded."""
        import asyncio
        import uuid

        from academy.handle import Handle
        from academy.identifier import AgentId
        from academy.serialize import SerializationStrategy

        async def one(aid: str) -> Any:
            h = Handle(AgentId(uid=uuid.UUID(aid)), exchange=self.uc, request_serializer=SerializationStrategy.JSON)
            try:
                return await asyncio.wait_for(h.action("status"), timeout)
            except Exception as exc:  # noqa: BLE001
                return {"error": repr(exc)[:200]}

        async def go() -> dict[str, Any]:
            res = await asyncio.gather(*(one(a) for a in ids))
            return dict(zip(ids, res, strict=True))

        return self.call(go, timeout + 10) if ids else {}

    def mailbox(self, aid: str) -> Any:
        import uuid

        from academy.identifier import AgentId

        async def go() -> Any:
            st = await self.uc.status(AgentId(uid=uuid.UUID(aid)))
            return getattr(st, "value", str(st))

        return self.call(go, 15)

    def terminate(self, aid: str) -> None:
        import uuid

        from academy.identifier import AgentId

        async def go() -> None:
            await self.uc.terminate(AgentId(uid=uuid.UUID(aid)))

        self.call(go, 15)

    def find_steward(self, phase: str, block: str, max_s: int = 180) -> tuple[str | None, str]:
        """The block's steward: from its `started` event if the collector got one, else discover() + status()."""
        t0 = time.time()
        while time.time() - t0 < max_s:
            with _LOCK:
                hits = [e for e in self.events if e.get("kind") == "started" and short(e.get("job")) == short(block)]
            if hits:
                return str(hits[-1]["agent"]), "collector"
            try:
                ids, ms = self.discover()
                st = self.statuses(ids)
                emit("discover", n=len(ids), ms=ms,
                     answered=sum(1 for v in st.values() if isinstance(v, dict) and "error" not in v))
                for aid, v in st.items():
                    if isinstance(v, dict) and short(v.get("job")) == short(block):
                        return aid, "discover"
            except Exception as exc:  # noqa: BLE001
                emit("discover_err", error=repr(exc)[:300])
            guard(phase)
            time.sleep(10)
        return None, "not found"

    def events_for(self, block: str) -> list[dict[str, Any]]:
        with _LOCK:
            return [{k: e.get(k) for k in ("kind", "seq", "reason", "signal", "t_sent", "t_recv", "agent")}
                    for e in self.events if short(e.get("job")) == short(block)]

    def close(self) -> None:
        async def go() -> None:
            import asyncio
            if self.rt is not None:
                self.rt.signal_shutdown()
                try:
                    await asyncio.wait_for(self.rt_task, 20)
                except Exception as exc:  # noqa: BLE001
                    emit("collector_close_err", error=repr(exc)[:200])
            if self.uc is not None:
                await self.uc.close()

        try:
            self.call(go, 40)
        except Exception as exc:  # noqa: BLE001
            emit("hub_close_err", error=repr(exc)[:200])
        self.loop.call_soon_threadsafe(self.loop.stop)


def steward_status(hub: Hub, aid: str, n: int = 3) -> dict[str, Any]:
    rtts, last = [], None
    for _ in range(n):
        ms, last = hub.action(aid, "status", 10)
        rtts.append(ms)
    return {"rtt_ms": rtts, "last": last}


def steward_end(hub: Hub, aid: str) -> tuple[float, dict[str, Any]]:
    t = time.time()
    ms, r = hub.action(aid, "end", 20)
    rec = {"t_call": t, "ms": ms, "result": r}
    emit("end_called", agent=aid, **rec)
    return t, rec


# ---------------------------------------------------------------- the commands

def cmd_check(_a: list[str]) -> None:
    import requests
    s = session()
    if not s:
        s = {"run": time.strftime("%m%d%H%M"), "t": time.time(), "owner": OWNER}
        write_json("session.json", s)
    emit("check_start", owner=OWNER, account=ACCOUNT, queue=QUEUE, cap_nh=CAP_NH, abort_nh=ABORT_NH)
    r = requests.get(f"{IRI}/status/resources/{RID}", timeout=60)
    emit("polaris_status", http=r.status_code, raw=r.text[:2000])
    exe = shutil.which("alcf-tokens") or os.path.expanduser("~/.local/bin/alcf-tokens")
    t = subprocess.run([exe, "test-token", "iri"], capture_output=True, text=True, timeout=90)
    emit("iri_test_token", rc=t.returncode)
    mine = iri_jobs(historical=True)
    live_mine = [(jid(j), jstate(j)) for j in mine if jstate(j) in LIVE]
    emit("iri_my_jobs", n=len(mine), live=live_mine)
    if read_json("baseline.json", None) is None:
        write_json("baseline.json", {"t": time.time(), "job_ids": [jid(j) for j in mine if jid(j)]})
        emit("baseline_written", n=len(mine))
    try:
        dq = iri_jobs(historical=False, body={"queue": QUEUE})
        states = [jstate(j) for j in dq]
        emit("debug_queue", n=len(dq), states={st: states.count(st) for st in set(states)})
    except Exception as exc:  # noqa: BLE001
        emit("debug_queue_err", error=repr(exc)[:300])
    try:
        from globus_compute_sdk import Client
        st = Client().get_endpoint_status(MEP)
        emit("mep_status", status=st.get("status") if isinstance(st, dict) else str(st)[:200])
    except Exception as exc:  # noqa: BLE001
        emit("mep_status_err", error=repr(exc)[:300])
    try:
        from hpc_bridge.login import LoginFlow
        emit("globus_login_ok", ok=not LoginFlow().login_required())
    except Exception as exc:  # noqa: BLE001
        emit("globus_login_err", error=repr(exc)[:300])
    try:
        hdr, facts = exchange_header()
        emit("academy_signin", present=True, **facts)
        hub = Hub(hdr)
        try:
            hub.open("check", collector=False)
            ids, ms = hub.discover()
            emit("exchange_ok", discover_ms=ms, stewards_listed=len(ids))
        finally:
            hub.close()
    except SystemExit as exc:
        emit("academy_signin", present=False, why=str(exc))
    except Exception as exc:  # noqa: BLE001
        emit("exchange_err", error=repr(exc)[:300])
    led = read_json("ledger.json", {})
    emit("check_done", steward_sha12=_sha12(STEWARD_SRC.read_text()), nh=round(tally(led), 3),
         python=sys.version.split()[0], python_ok=sys.version_info[:2] == NODE_PY,
         preflight={p: preflight(led, p) or "ok" for p in MAX_JOBS},
         done={p: bool(state().get(p)) for p in MAX_JOBS})


def _sha12(text: str) -> str:
    import hashlib
    return hashlib.sha256(text.encode()).hexdigest()[:12]


def _start(phase: str) -> tuple[str, dict[str, Any]]:
    global PHASE
    PHASE = phase
    run = run_id()
    if run == "norun":
        raise SystemExit("a9: no session: run `a9.py check` first")
    if sys.version_info[:2] != NODE_PY:
        die(f"run this with Python {NODE_PY[0]}.{NODE_PY[1]}, the MEP workers' (DillCode ships code objects)")
    led = observe(phase)
    why = preflight(led, phase)
    if why:
        die(why)
    return run, led


def cmd_block1(_a: list[str]) -> None:
    run, _led = _start("b1")
    hdr, facts = exchange_header()          # before any spend: the sign-in must be there
    cfg = uec_b1(run)
    emit("b1_start", cfg=cfg, signin=facts)     # expiry and scope only
    ex = executor(cfg)
    try:
        _block1(ex, hdr, facts)
    finally:
        ex.shutdown(wait=False, cancel_futures=True)
    wait_quiet("b1", 8 * 60)


def _block1(ex: Any, hdr: str, facts: dict[str, Any]) -> None:
    got = wait_futs("b1", {"probe": ex.submit(shell(probe_script()))}, timeout_s=45 * 60)
    probe = parse_probe(got["probe"].get("stdout", ""))
    ex_mode, pypi_mode = egress_mode(probe, "exchange"), egress_mode(probe, "pypi")
    emit("a8_egress", exchange=ex_mode, pypi=pypi_mode, probes=probe.get("probes"), dns=probe.get("dns"),
         tcp_direct=probe.get("tcp_direct"), worker_env_proxies=probe.get("envpx"), job=probe.get("job"))
    save_state(b1={"probe": probe, "exchange_mode": ex_mode, "pypi_mode": pypi_mode, "job": probe.get("job"),
                   "uep": probe.get("workdir")})
    if ex_mode == "none" or pypi_mode == "none":
        emit("b1_stop", why="no egress for the exchange or PyPI: no steward here (A8's answer)")
        return
    conf = {"facility": "polaris", "exchange": EXCHANGE_URL, "collector": "", "hb_s": 30, "exchange_hb_s": 30}
    got = wait_futs("b1", {"setup": ex.submit(node_fn(node_setup), NODE_DIR, STEWARD_SRC.read_text(), conf,
                                              proxy_env(pypi_mode), ACADEMY_SPEC)}, timeout_s=25 * 60)
    setup = got["setup"]
    if not setup.get("ok"):
        save_state(b1={**state()["b1"], "setup": setup})
        emit("b1_stop", why="the steward venv did not come up")
        return
    # THE token hand-off: the task's argument, nothing else.
    got = wait_futs("b1", {"token": ex.submit(node_fn(put_token), NODE_DIR, hdr.split(" ", 1)[1])},
                    timeout_s=10 * 60)
    tok = got["token"]
    got = wait_futs("b1", {"smoke": ex.submit(node_fn(exchange_smoke), NODE_DIR, EXCHANGE_URL, proxy_env(ex_mode))},
                    timeout_s=10 * 60)
    smoke = got["smoke"]
    save_state(b1={**state()["b1"], "setup": setup, "token": tok, "smoke": smoke,
                   "token_expires_at": facts["expires_at"],
                   "ready": bool(tok.get("ok") and smoke.get("ok"))})
    emit("b1_verdict", exchange_egress=ex_mode, pypi_egress=pypi_mode, venv_ok=setup.get("ok"),
         token_mode=tok.get("mode"), token_dir_mode=tok.get("dir_mode"), token_ok=tok.get("ok"),
         exchange_from_node=smoke.get("ok"), exchange_ms=smoke.get("ms"))


def _ready_for_steward() -> dict[str, Any]:
    b1 = state().get("b1") or {}
    if not b1.get("ready"):
        die("block 1 did not leave a working steward venv, token and exchange path (see state.json)")
    left_h = (b1.get("token_expires_at", 0) - time.time()) / 3600
    if left_h < 1:
        die(f"the token on the node has {left_h:.1f} h left: run block1 again")
    return b1


def cmd_block2(_a: list[str]) -> None:
    run, _led = _start("b2")
    b1 = _ready_for_steward()
    hdr, _facts = exchange_header()
    hub = Hub(hdr)
    ex = None
    try:
        cid = hub.open(f"{run}-b2", collector=True)
        snippet = steward_snippet(f"a9-{run}-b2", cid, proxy_env(b1["exchange_mode"]))
        cfg = uec_b2(run, snippet)
        emit("b2_start", cfg=cfg)
        ex = executor(cfg)
        _block2(ex, hub)
    finally:
        if ex is not None:
            ex.shutdown(wait=False, cancel_futures=True)
        hub.close()
    wait_quiet("b2", 8 * 60)


def pinned(cvd: dict[str, Any]) -> bool:
    return sorted(str(v) for v in cvd.values() if v not in (None, "unset")) == ["0", "1", "2", "3"]


def _block2(ex: Any, hub: Hub) -> None:
    got = wait_futs("b2", {f"gpu{i}": ex.submit(shell(GPU_TASK)) for i in range(4)}, timeout_s=45 * 60)
    cvd = {n: got[n].get("cvd") for n in sorted(got)}
    jobs = sorted({str(got[n].get("job")) for n in got if got[n].get("job")})
    block = jobs[0] if jobs else None
    emit("b2_gpu_pins", cvd=cvd, distinct=sorted({str(v) for v in cvd.values()}), pinned_0_to_3=pinned(cvd),
         workers={n: got[n].get("rank") for n in got}, gpus_on_node={n: got[n].get("gpus") for n in got}, jobs=jobs)
    if not block:
        emit("b2_stop", why="no task reported its PBS job")
        return
    leak = wait_futs("b2", {"leak": ex.submit(node_fn(leak_scan), NODE_DIR)}, timeout_s=10 * 60)["leak"]
    emit("b2_leak_scan", clean=leak.get("clean"), found=leak.get("found"), checked=leak.get("checked"),
         stewards=[{k: s.get(k) for k in ("pid", "ppid", "parent", "proxy_vars")} for s in leak.get("stewards") or []],
         worker_proxy_vars=leak.get("worker_proxy_vars"), log_tail=leak.get("log_tail"))
    aid, how = hub.find_steward("b2", block)
    if not aid:
        emit("b2_stop", why="no steward found for the block (the user endpoint's idle exit will end it)")
        return
    status = steward_status(hub, aid)
    emit("b2_status", agent=aid, found_by=how, **status)
    t_end, end_rec = steward_end(hub, aid)       # nothing is queued: the four GPU tasks and the scan are done
    w = watch_end("b2", block, t_end, watch_s=180)
    if w["gone_after_s"] is None:                # end() did not end it: did qdel run, and what did it say?
        tail = wait_futs("b2", {"log": ex.submit(shell(LOG_TAIL))}, timeout_s=5 * 60)["log"]
        emit("b2_end_failed_log", stdout=tail.get("stdout") or tail.get("error"))
    nap("b2", 3)
    emit("b2_verdict", steward_found_by=how, status_rtt_ms=status["rtt_ms"], end_ms=end_rec["ms"],
         end_answer=end_rec["result"], **w, no_relaunch_3min=w["relaunch"] is None, events=hub.events_for(block),
         pinned_0_to_3=pinned(cvd), leak_clean=leak.get("clean"))
    save_state(b2={"block": block, "agent": aid, "cvd": cvd, "status": status, "end": end_rec, "watch": w,
                   "leak_clean": leak.get("clean"), "uep": got["gpu0"].get("workdir")})


def cmd_block3(a: list[str]) -> None:
    run, _led = _start("b3")
    b1 = _ready_for_steward()
    remove_token = "--keep-token" not in a
    hdr, _facts = exchange_header()
    hub = Hub(hdr)
    ex = None
    try:
        cid = hub.open(f"{run}-b3", collector=True)
        snippet = steward_snippet(f"a9-{run}-b3", cid, proxy_env(b1["exchange_mode"]))
        cfg = uec_b3(run, snippet)
        emit("b3_start", cfg=cfg, remove_token=remove_token)
        ex = executor(cfg)
        _block3(ex, hub, run, remove_token)
    finally:
        if ex is not None:
            ex.shutdown(wait=False, cancel_futures=True)
        hub.close()
    wait_quiet("b3", 8 * 60)


def _block3(ex: Any, hub: Hub, run: str, remove_token: bool) -> None:
    f1 = ex.submit(shell(t1_script(run)))
    block = wait_block_active("b3", 40 * 60, [f1])
    if not block:
        emit("b3_stop", why="no block of ours went active")
        return
    aid, how = hub.find_steward("b3", block)
    if not aid:
        emit("b3_stop", why="no steward on the block")
        return
    emit("b3_steward_a", agent=aid, found_by=how, **steward_status(hub, aid, n=1))
    nap("b3", 45)                                    # the one worker takes T1
    f2 = ex.submit(shell(t2_script(remove_token)))   # queued behind T1
    nap("b3", 30)
    t_end1, end1 = steward_end(hub, aid)
    w1 = watch_end("b3", block, t_end1, watch_s=7 * 60)
    emit("b3_end_with_queued", **w1, end_answer=end1["result"], events=hub.events_for(block))
    if not w1["relaunch"]:
        got = wait_futs("b3", {"T1": f1, "T2": f2}, timeout_s=3 * 60)
        emit("b3_verdict", relaunched=False, T1=got["T1"].get("error") or "ok", T2=got["T2"].get("error") or "ok")
        save_state(b3={"block": block, "end1": end1, "watch1": w1})
        return
    relaunch = w1["relaunch"]
    got = wait_futs("b3", {"T1": f1, "T2": f2}, timeout_s=30 * 60)
    t_last = time.time()
    uep = got["T2"].get("workdir") or got["T1"].get("workdir")
    emit("b3_tasks", T1=got["T1"].get("error") or "ok", T2=got["T2"].get("error") or "ok",
         T2_job=got["T2"].get("job"), steward_up=got["T2"].get("steward_up"),
         token_removed=bool(got["T2"].get("token_removed")), uep=uep)
    aid_b, how_b = hub.find_steward("b3", relaunch)
    w2: dict[str, Any] = {}
    end2: dict[str, Any] = {}
    if aid_b:
        emit("b3_steward_b", agent=aid_b, found_by=how_b, **steward_status(hub, aid_b, n=1))
        t_end2, end2 = steward_end(hub, aid_b)   # nothing queued now: T1 failed with its block, T2 is done
        w2 = watch_end("b3", relaunch, t_end2, watch_s=180)
    else:
        emit("b3_no_steward_b", note="the relaunch had no reachable steward; its user endpoint's idle exit ends it")
    uep_exit_s = None
    if uep:
        while time.time() - t_last < 9 * 60:
            if uep_alive(uep) is False:
                uep_exit_s = round(time.time() - t_last, 1)
                break
            nap("b3", POLL_S)
    emit("b3_verdict", relaunched=True, relaunch_after_s=w1["relaunch_after_s"], end1_gone_after_s=w1["gone_after_s"],
         end2_gone_after_s=w2.get("gone_after_s"), end2_relaunch=w2.get("relaunch"),
         no_relaunch_after_end2_3min=bool(w2) and w2.get("relaunch") is None,
         uep_exit_after_last_result_s=uep_exit_s, events_a=hub.events_for(block), events_b=hub.events_for(relaunch))
    save_state(b3={"block": block, "relaunch": relaunch, "end1": end1, "watch1": w1, "end2": end2, "watch2": w2,
                   "uep": uep, "uep_exit_after_last_result_s": uep_exit_s,
                   "token_removed": bool(got["T2"].get("token_removed"))})


def cmd_sweep(_a: list[str]) -> None:
    global PHASE
    PHASE = "sweep"
    led = observe("sweep")
    cancel_all(led)
    time.sleep(5)
    led = observe("sweep")
    emit("sweep", nh=round(tally(led), 3), live={k: e.get("state") for k, e in ours_live(led).items()},
         jobs={k: {"phase": e.get("phase"), "state": e.get("state")} for k, e in led.items()})


def cmd_ledger(_a: list[str]) -> None:
    led = read_json("ledger.json", {})
    for k, e in sorted(led.items(), key=lambda kv: kv[1].get("first_seen", 0)):
        act = (e["last_active"] - e["first_active"]) if "first_active" in e else 0
        print(f"{k:50} {e.get('phase'):5} {e.get('state', '?'):10} active~{int(act)} s"
              f"{'  ended' if 'ended_seen' in e else '  LIVE'}")
    print(f"node-hours (conservative): {tally(led):.3f} of {CAP_NH} (abort at {ABORT_NH})")
    print("preflight: " + json.dumps({p: preflight(led, p) or "ok" for p in MAX_JOBS}))


def cmd_mailboxes(a: list[str]) -> None:
    hdr, _ = exchange_header()
    hub = Hub(hdr)
    try:
        hub.open("mailboxes", collector=False)
        ids, ms = hub.discover()
        st = hub.statuses(ids)
        for aid in ids:
            v = st.get(aid)
            mb = hub.mailbox(aid)
            alive = isinstance(v, dict) and "error" not in v
            emit("mailbox", agent=aid, mailbox=mb, answers=alive, job=(v or {}).get("job") if alive else None)
            if "--terminate" in a and not alive and mb != "TERMINATED":
                hub.terminate(aid)
                emit("mailbox_terminated", agent=aid)
        emit("mailboxes", n=len(ids), discover_ms=ms)
    finally:
        hub.close()


COMMANDS = {"check": cmd_check, "block1": cmd_block1, "block2": cmd_block2, "block3": cmd_block3,
            "sweep": cmd_sweep, "ledger": cmd_ledger, "mailboxes": cmd_mailboxes}


def main(argv: list[str]) -> int:
    setup_logging()
    for name in ("globus_compute_sdk", "globus_sdk", "urllib3", "aiohttp", "asyncio"):
        logging.getLogger(name).setLevel(logging.WARNING)
    cmd = argv[0] if argv else "check"
    if cmd not in COMMANDS:
        print(__doc__)
        return 2
    try:
        COMMANDS[cmd](argv[1:])
    except Abort as exc:
        print(f"a9: ABORTED: {exc}. Everything of ours was cancelled; check with `a9.py sweep`.", file=sys.stderr)
        return 3
    except KeyboardInterrupt:
        if cmd.startswith("block"):
            emit("interrupted", note="cancelling everything of ours")
            cancel_all(observe(PHASE))
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
