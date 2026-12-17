"""The node program in roles, and its install in a module of its own (the steward build's step 2: no behaviour change).

hpc_bridge.counterpart is the ONE node program for every mode, run in the role each launch names on its command line
(`--role`), never in counterpart.json: that file is one per facility home, shared by a swarm's nodes and a job's
steward alike. Its roles are `swarm` and (since step 3a) `steward`. Its install in the facility home moved from
swarm_sched into hpc_bridge.node_install.

What it pins:
(a) a missing role reads as `swarm` (a swarm's job script names none), and so does `--role swarm`; the swarm's own
    arguments are handed on as they were;
(b) a role this build does not have refuses to start, saying so — the shipped file, run as a node runs it, exits 2
    before it reads counterpart.json or the credential;
(c) the install's command is, byte for byte, the one main (0b53d56) built, with and without the facility's proxy — the
    shipped file aside (a stand-in here, whose sha256 and base64 main's command carried);
(d) the credential is written as main wrote it: counterpart.write_secret, a function task on the login shape, to
    `.hpc-bridge/counterpart/credential`, its result waited on 120 s;
(e) counterpart.json holds what main's did: the exchange, and the facility's `node_proxy` when it names one;
(f) a swarm's job script starts the counterpart from the same directory, and names no role; its counterpart.json is
    the exchange alone, as before.
The whole swarm open was also compared, main against this branch, once (login commands, job script, files, function
tasks, normalised for ids and the shipped file's bytes): identical.
"""
from __future__ import annotations

import base64
import gzip
import hashlib
import os
import re
import shlex
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

SRC = Path(__file__).resolve().parents[1] / "src" / "hpc_bridge"

SWARM_ARGV = ["--swarm", "swm-0123456789ab", "--job", "job-0123456789ab", "--node", "1", "--dir", "/x/jobs/j",
              "--dead-man-s", "3600", "--deadline", "1796260000", "--mailbox", "0b7c9a52-1d3e-4f60-8a71-92b3c4d5e6f7",
              "--native", "1001.pbsserver", "--scheduler", "pbs"]


# ---- (a), (b): the role ------------------------------------------------------------------------------------------------

def test_the_roles_are_swarm_and_steward_and_a_missing_role_reads_as_swarm():
    from hpc_bridge import counterpart

    assert list(counterpart.ROLES) == ["swarm", "steward"]   # the steward: tests/test_steward_node.py
    assert counterpart.role_of(SWARM_ARGV) == ("swarm", SWARM_ARGV)                     # none named: swarm
    assert counterpart.role_of(["--role", "swarm", *SWARM_ARGV]) == ("swarm", SWARM_ARGV)
    assert counterpart.role_of([*SWARM_ARGV, "--role=swarm"]) == ("swarm", SWARM_ARGV)
    role, rest = counterpart.role_of([*SWARM_ARGV, "--lead"])
    assert role == "swarm" and counterpart.parse_args(rest) == {**counterpart.parse_args(SWARM_ARGV), "lead": True}
    assert counterpart.role_of(["--rol", "steward"]) == ("swarm", ["--rol", "steward"])   # never an abbreviation


def test_a_role_this_build_does_not_have_refuses_to_start_saying_so(capsys):
    from hpc_bridge import counterpart

    with pytest.raises(SystemExit) as got:
        counterpart.role_of(["--role", "telemetry", *SWARM_ARGV])
    assert got.value.code == 2
    err = capsys.readouterr().err
    assert "no role 'telemetry' in this counterpart (its roles: swarm, steward): it does not start" in err, err


def test_the_shipped_file_refuses_an_unknown_role_before_it_reads_anything(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    proc = subprocess.run([sys.executable, "-I", str(SRC / "counterpart.py"), "--role", "telemetry", *SWARM_ARGV],
                          env={"HOME": str(home), "PATH": os.environ.get("PATH", "/usr/bin:/bin")},
                          capture_output=True, text=True, timeout=60, cwd=str(tmp_path))
    assert proc.returncode == 2, (proc.returncode, proc.stdout, proc.stderr)
    assert "no role 'telemetry'" in proc.stderr and "Traceback" not in proc.stderr, proc.stderr
    assert not any(home.iterdir())                                # no counterpart.json read, nothing made


# ---- (c), (d), (e): the install, as main built it ----------------------------------------------------------------------

# node_install.install_cmd's answers on main (0b53d56, then swarm_sched.install_cmd) for these two counterpart.json,
# with the shipped file b"# the shipped program\n" and an install lock wait of 777 s.
MAIN_PLAIN = (
    'umask 077; d="$HOME/.hpc-bridge/counterpart"; '
    'mkdir -p "$d" && chmod 700 "$d" || { echo "HPCB_CP_FAILED cannot create $d"; exit 0; }; '
    'exec 9>"$d/install.lock"; command -v flock >/dev/null 2>&1 && flock -w 777 9; '
    'h=$( (sha256sum "$d/counterpart.py" 2>/dev/null || shasum -a 256 "$d/counterpart.py" 2>/dev/null) | '
    'cut -c1-64); if [ "$h" != "2b222d56bad33be2e3abddfa8c9ffb26217484ecd3db7b94e110be3c906d7bb7" ]; '
    'then printf %s \'IyB0aGUgc2hpcHBlZCBwcm9ncmFtCg==\' | base64 --decode > "$d/counterpart.py.new" && mv '
    '"$d/counterpart.py.new" "$d/counterpart.py"; fi; if [ ! -f "$d/venv/.ready" ]; '
    'then u=$(command -v uv 2>/dev/null || echo "$HOME/.local/bin/uv"); '
    '{ rm -rf "$d/venv" && "$u" venv "$d/venv" --python ">=3.10" && "$u" pip install --python '
    '"$d/venv/bin/python" "academy-py==1.0.0" && touch "$d/venv/.ready"; '
    '} >"$d/venv.log" 2>&1 || { echo "HPCB_CP_FAILED the counterpart venv (see $d/venv.log)"; exit 0; }; '
    "fi; printf %s 'eyJleGNoYW5nZSI6ICJodHRwczovL2V4Y2hhbmdlLmV4YW1wbGUuaW52YWxpZCJ9' | base64 --decode "
    '> "$d/counterpart.json"; echo HPCB_CP_READY'
)
MAIN_PROXY = (
    'umask 077; d="$HOME/.hpc-bridge/counterpart"; '
    'mkdir -p "$d" && chmod 700 "$d" || { echo "HPCB_CP_FAILED cannot create $d"; exit 0; }; '
    'exec 9>"$d/install.lock"; command -v flock >/dev/null 2>&1 && flock -w 777 9; '
    'h=$( (sha256sum "$d/counterpart.py" 2>/dev/null || shasum -a 256 "$d/counterpart.py" 2>/dev/null) | '
    'cut -c1-64); if [ "$h" != "2b222d56bad33be2e3abddfa8c9ffb26217484ecd3db7b94e110be3c906d7bb7" ]; '
    'then printf %s \'IyB0aGUgc2hpcHBlZCBwcm9ncmFtCg==\' | base64 --decode > "$d/counterpart.py.new" && mv '
    '"$d/counterpart.py.new" "$d/counterpart.py"; fi; if [ ! -f "$d/venv/.ready" ]; '
    'then u=$(command -v uv 2>/dev/null || echo "$HOME/.local/bin/uv"); '
    '{ { rm -rf "$d/venv" && "$u" venv "$d/venv" --python ">=3.10" && "$u" pip install --python '
    '"$d/venv/bin/python" "academy-py==1.0.0" && touch "$d/venv/.ready"; '
    '} || ( export https_proxy=http://proxy.example.invalid:3128 '
    'http_proxy=http://proxy.example.invalid:3128 HTTPS_PROXY=http://proxy.example.invalid:3128 '
    'HTTP_PROXY=http://proxy.example.invalid:3128; '
    'rm -rf "$d/venv" && "$u" venv "$d/venv" --python ">=3.10" && "$u" pip install --python '
    '"$d/venv/bin/python" "academy-py==1.0.0" && touch "$d/venv/.ready" ); '
    '} >"$d/venv.log" 2>&1 || { echo "HPCB_CP_FAILED the counterpart venv (see $d/venv.log)"; exit 0; }; '
    "fi; printf %s 'eyJleGNoYW5nZSI6ICJodHRwczovL2V4Y2hhbmdlLmV4YW1wbGUuaW52YWxpZCIsICJwcm94eSI6ICJodHRwO"
    'i8vcHJveHkuZXhhbXBsZS5pbnZhbGlkOjMxMjgifQ==\' | base64 --decode > "$d/counterpart.json"; '
    'echo HPCB_CP_READY'
)


def _as_main_built_it_gzipped(main: str, src: bytes) -> str:
    """main's command with only the shipped file's transfer changed — gzip-compressed, `gzip -dc` after the decode —
    and, after the write, the file in place checked against the shipped sha256 (review round 2 of the stewards: READY
    had been answered over an older file when the write failed), and, before its last word, the block stewards' prune
    of jobs/ (stewards step 4: node_install.PRUNE_JOBS); and the venv as steward hardening builds it (2026-12-17):
    built unless its marker holds `venv_tag()` (not merely exists), with the constraints file written first (gzipped,
    as the shipped file) and passed as `-c`, and that tag written as its marker in place of a `touch`."""
    from hpc_bridge import node_install

    tag = shlex.quote(node_install.venv_tag())
    c64 = base64.b64encode(gzip.compress(node_install.constraints(), mtime=0)).decode()
    main = main.replace('if [ ! -f "$d/venv/.ready" ]; then u=$(command -v uv 2>/dev/null || echo "$HOME/.local/bin/uv"); { ',
                        f'if [ "$(cat "$d/venv/.ready" 2>/dev/null)" != {tag} ]; then u=$(command -v uv 2>/dev/null || '
                        f'echo "$HOME/.local/bin/uv"); {{ printf %s \'{c64}\' | base64 --decode | gzip -dc > '
                        '"$d/constraints.txt" && { ')
    main = main.replace('} >"$d/venv.log"', '}; } >"$d/venv.log"')
    main = main.replace('"$d/venv/bin/python" "academy-py==1.0.0" && touch "$d/venv/.ready"',
                        f'"$d/venv/bin/python" -c "$d/constraints.txt" "academy-py==1.0.0" && printf \'%s\\n\' {tag} > '
                        '"$d/venv/.ready"')
    plain = base64.b64encode(src).decode()
    packed = base64.b64encode(gzip.compress(src, mtime=0)).decode()
    sha = hashlib.sha256(src).hexdigest()
    out = main.replace(f"printf %s '{plain}' | base64 --decode > \"$d/counterpart.py.new\"",
                       f"printf %s '{packed}' | base64 --decode | gzip -dc > \"$d/counterpart.py.new\"")
    written = 'mv "$d/counterpart.py.new" "$d/counterpart.py"; fi; '
    checked = (written + 'h=$( (sha256sum "$d/counterpart.py" 2>/dev/null || shasum -a 256 "$d/counterpart.py" '
               f'2>/dev/null) | cut -c1-64); if [ "$h" != "{sha}" ]; then rm -f "$d/counterpart.py.new"; '
               'echo "HPCB_CP_FAILED counterpart.py not written"; exit 0; fi; ')
    out = out.replace(written, checked)
    assert out != main and out.count("counterpart.py not written") == 1 and out.endswith("; echo HPCB_CP_READY")
    return out.removesuffix("echo HPCB_CP_READY") + node_install.PRUNE_JOBS + "echo HPCB_CP_READY"


def test_the_install_command_is_mains_with_the_shipped_file_gzipped(monkeypatch):
    from hpc_bridge import node_install

    src = b"# the shipped program\n"
    monkeypatch.setattr(node_install, "shipped", lambda: src)
    monkeypatch.setattr(node_install, "_lock_s", lambda: 777)
    url = "https://exchange.example.invalid"
    assert node_install.install_cmd({"exchange": url}) == _as_main_built_it_gzipped(MAIN_PLAIN, src)
    assert node_install.install_cmd({"exchange": url, "proxy": "http://proxy.example.invalid:3128"}) == \
        _as_main_built_it_gzipped(MAIN_PROXY, src)


def test_the_install_ships_counterpart_py_as_it_is():
    from hpc_bridge import node_install

    src = (SRC / "counterpart.py").read_bytes()
    assert node_install.shipped() == src
    cmd = node_install.install_cmd({"exchange": "https://exchange.example.invalid"})
    assert hashlib.sha256(src).hexdigest() in cmd
    packed = re.search(r"printf %s '([A-Za-z0-9+/=]+)' \| base64 --decode \| gzip -dc", cmd).group(1)
    out = subprocess.run(["sh", "-c", 'printf %s "$1" | base64 --decode | gzip -dc', "sh", packed],
                         capture_output=True, check=True).stdout
    assert out == src                                        # the login node's own decode gives the file back whole
    assert node_install.COUNTERPART_DIR == ".hpc-bridge/counterpart" and node_install.ACADEMY == "academy-py==1.0.0"


@pytest.mark.parametrize("case", ["shipped", "cut_short", "no_gzip", "no_gzip_older_file"])
def test_the_install_answers_ready_only_with_the_shipped_file_in_place(tmp_path, case):
    """Under this machine's bash, the venv already marked ready: the shipped file written answers READY; a write cut
    short (a partial payload) or a gzip that fails answers HPCB_CP_FAILED, leaves no .new behind, and never READY over
    an older node program left in place (review round 2 of the stewards)."""
    import shutil

    from hpc_bridge import node_install

    bash = shutil.which("bash")
    if bash is None:
        pytest.skip("needs bash")
    want = hashlib.sha256(node_install.shipped()).hexdigest()
    cmd = node_install.install_cmd({"exchange": "https://exchange.example.invalid"})
    home = tmp_path / "home"
    d = home / node_install.COUNTERPART_DIR
    (d / "venv").mkdir(parents=True)
    (d / "venv" / ".ready").write_text(node_install.venv_tag() + "\n")   # built for this build: nothing is built
    path = os.environ["PATH"]
    if case == "cut_short":
        packed = re.search(r"printf %s '([A-Za-z0-9+/=]{1000,})' \| base64 --decode \| gzip -dc", cmd).group(1)
        cmd = cmd.replace(packed, packed[: len(packed) // 2])
    if case.startswith("no_gzip"):
        stub = tmp_path / "stub"
        stub.mkdir()
        (stub / "gzip").write_text("#!/bin/sh\necho 'gzip: not here' >&2\nexit 127\n")
        (stub / "gzip").chmod(0o755)
        path = f"{stub}:{path}"
    if case == "no_gzip_older_file":
        (d / "counterpart.py").write_text("# an older node program\n")
    p = subprocess.run([bash, "-c", cmd], env={"HOME": str(home), "PATH": path}, capture_output=True, text=True,
                       timeout=60)
    out = p.stdout + p.stderr
    cp = d / "counterpart.py"
    if case == "shipped":
        assert "HPCB_CP_READY" in out and hashlib.sha256(cp.read_bytes()).hexdigest() == want, out
        return
    assert "HPCB_CP_READY" not in out and "HPCB_CP_FAILED counterpart.py not written" in out, out
    assert not (d / "counterpart.py.new").exists()
    if case == "no_gzip_older_file":
        assert cp.read_text() == "# an older node program\n"   # left as it was, and said not written
    else:
        assert not cp.exists()


def test_the_install_command_fits_one_linux_argument_with_room_to_spare():
    """session_shell base64-encodes it again (x4/3) and ShellFunction hands it to `bash -c` as ONE argument, which
    Linux caps at 128 KiB (MAX_ARG_STRLEN): uncompressed, the node program with its steward role made it ~141 KB there
    and the install never ran (live on Anvil, 2026-12-14)."""
    from hpc_bridge import node_install

    cmd = node_install.install_cmd({"exchange": "https://exchange.example.invalid",
                                    "proxy": "http://proxy.example.invalid:3128"})
    assert len(cmd.encode()) <= node_install.MAX_CMD_BYTES
    assert len(cmd.encode()) * 4 / 3 + 16 * 1024 < 128 * 1024


async def test_the_credential_goes_as_main_sent_it(monkeypatch):
    from hpc_bridge import counterpart, node_install, warmth

    sent: list[tuple] = []

    class _Fut:
        def result(self, timeout=None):
            sent.append(("waited", timeout))
            return {"path": "~/.hpc-bridge/counterpart/credential", "mode": "0600"}

    class _Runner:
        def submit_function(self, fn, *args):
            sent.append((fn, args))
            return _Fut()

    shapes: list[str] = []
    monkeypatch.setattr(warmth, "_runner_for", lambda app, shape: shapes.append(shape) or _Runner())
    await node_install.write_credential(object(), "tok-1")
    assert shapes == ["login"]
    # its expiry rides beside it (None: not known here, so an older credential.exp goes — a steward then tries it)
    assert sent == [(counterpart.write_secret, (".hpc-bridge/counterpart/credential", "tok-1", None)), ("waited", 120)]


def test_counterpart_json_holds_the_exchange_and_the_facilitys_node_proxy():
    from hpc_bridge import node_install

    def app(**profile):
        return SimpleNamespace(facility=SimpleNamespace(profile=SimpleNamespace(**profile)))

    url = "https://exchange.example.invalid"
    proxy = "http://proxy.example.invalid:3128"
    assert node_install.node_config(app(node_proxy=proxy), url) == {"exchange": url, "proxy": proxy}
    assert node_install.node_config(app(node_proxy=None), url) == {"exchange": url}
    assert node_install.node_config(app(), url) == {"exchange": url}
    assert node_install.node_config(SimpleNamespace(facility=SimpleNamespace()), url) == {"exchange": url}


# ---- (f): the swarm's job script -------------------------------------------------------------------------------------

async def test_the_swarms_job_script_starts_the_counterpart_from_the_same_place_and_names_no_role(tmp_path,
                                                                                                    monkeypatch):
    from hpc_bridge import node_install, telemetry
    from tests.swarm_world import BASH, counterpart_dir, pbs_world, read_json, swarm_job
    from tests.test_swarm_phase2 import _fake_globus
    from tests.test_swarm_phase3 import _open

    if BASH is None:
        pytest.skip("needs bash")
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await _open(w, g)
    got = read_json(counterpart_dir(w) / "counterpart.json")   # no role in it, ever (the node-telemetry period is
    assert got == {"exchange": w.exchange.url,                 # the facility home's, with telemetry on: its default)
                   **({"telemetry_s": node_install.TELEMETRY_S} if telemetry.on(w.app) else {})}
    text = Path(swarm_job(w)["script_path"]).read_text()
    assert '\n__hpcb_cp="$HOME/.hpc-bridge/counterpart"\n' in text
    cmd = re.search(r'^__hpcb_cmd="(.*)"$', text, re.M).group(1)
    assert cmd.startswith("'$__hpcb_cp/venv/bin/python' '$__hpcb_cp/counterpart.py' --swarm "), cmd
    assert "--role" not in text                                    # a missing role: the swarm's, as before
