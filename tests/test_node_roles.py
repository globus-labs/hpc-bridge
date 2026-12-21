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

def test_the_roles_are_swarm_steward_and_sampler_and_a_missing_role_reads_as_swarm():
    from hpc_bridge import counterpart

    # the steward: tests/test_steward_node.py; the sampler (#395): tests/test_node_samplers_node.py
    assert list(counterpart.ROLES) == ["swarm", "steward", "sampler"]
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
    assert "no role 'telemetry' in this counterpart (its roles: swarm, steward, sampler): it does not start" in err, err


def test_the_shipped_file_refuses_an_unknown_role_before_it_reads_anything(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    proc = subprocess.run([sys.executable, "-I", str(SRC / "counterpart.py"), "--role", "telemetry", *SWARM_ARGV],
                          env={"HOME": str(home), "PATH": os.environ.get("PATH", "/usr/bin:/bin")},
                          capture_output=True, text=True, timeout=60, cwd=str(tmp_path))
    assert proc.returncode == 2, (proc.returncode, proc.stdout, proc.stderr)
    assert "no role 'telemetry'" in proc.stderr and "Traceback" not in proc.stderr, proc.stderr
    assert not any(home.iterdir())                                # no counterpart.json read, nothing made


# ---- (c), (d), (e): the install, pinned ---------------------------------------------------------------------------------

# node_install.install_cmd's answer, pinned byte for byte for a stand-in shipped file and constraints, an install lock
# wait of 777 s, and two counterpart.json. Its history: main's (0b53d56, then swarm_sched.install_cmd); the shipped file
# gzipped; the file in place checked after its write (stewards' review round 2); the block stewards' prune of jobs/
# (step 4); then steward hardening — the venv built with the constraints, marked with what it was built for
# (node_install.venv_tag), and (its review round 1) built BESIDE the one in use in a directory of its own
# (node_install.venv_dir), the `venv` link switched to it only once it is whole, builds but this one and the one before
# pruned, and the node program written only after that; (review round 2) whole meaning its marker AND its python, and
# a build pruned only once out of use for KEEP_BUILD_DAYS. The gzip payloads are computed (zlib builds differ).
SHIPPED = b"# the shipped program\n"
CONSTRAINTS = b"academy-py==1.0.0 ; python_full_version >= '3.11'\n"
CFG_PLAIN = "eyJleGNoYW5nZSI6ICJodHRwczovL2V4Y2hhbmdlLmV4YW1wbGUuaW52YWxpZCJ9"
CFG_PROXY = ("eyJleGNoYW5nZSI6ICJodHRwczovL2V4Y2hhbmdlLmV4YW1wbGUuaW52YWxpZCIsICJwcm94eSI6ICJodHRwOi8vcHJveHkuZXhhbXBsZS5p"
             "bnZhbGlkOjMxMjgifQ==")
PROXY = "http://proxy.example.invalid:3128"


def _pinned(cfg64: str, proxy: str | None) -> str:
    def packed(b: bytes) -> str:
        return base64.b64encode(gzip.compress(b, mtime=0)).decode()

    build = ('rm -rf "$d/$v" && "$u" venv "$d/$v" --python ">=3.10" && "$u" pip install --python "$d/$v/bin/python" '
             '-c "$d/constraints.txt" "academy-py==1.0.0" && printf \'%s\\n\' "$t" > "$d/$v/.ready"')
    if proxy:
        build = (f"{{ {build}; }} || ( export https_proxy={proxy} http_proxy={proxy} HTTPS_PROXY={proxy} "
                 f"HTTP_PROXY={proxy}; {build} )")
    check = ('h=$( (sha256sum "$d/counterpart.py" 2>/dev/null || shasum -a 256 "$d/counterpart.py" 2>/dev/null) | '
             'cut -c1-64); if [ "$h" != "2b222d56bad33be2e3abddfa8c9ffb26217484ecd3db7b94e110be3c906d7bb7" ]; then ')
    return ('umask 077; d="$HOME/.hpc-bridge/counterpart"; '
            'mkdir -p "$d" && chmod 700 "$d" || { echo "HPCB_CP_FAILED cannot create $d"; exit 0; }; '
            'exec 9>"$d/install.lock"; command -v flock >/dev/null 2>&1 && flock -w 777 9; '
            # the venv: this build's tag and directory (the stand-in constraints' hashes)
            "t='academy-py==1.0.0 589245ead41e7aa1'; v=venv-451347bac1a1; "
            # whole: its marker AND its python (review round 2)
            'whole() { [ "$(cat "$1/.ready" 2>/dev/null)" = "$t" ] && [ -x "$1/bin/python" ]; }; '
            'if ! whole "$d/venv"; then '
            'if ! whole "$d/$v"; then '
            'u=$(command -v uv 2>/dev/null || echo "$HOME/.local/bin/uv"); '
            f"{{ printf %s '{packed(CONSTRAINTS)}' | base64 --decode | gzip -dc > \"$d/constraints.txt\" && "
            f"{{ {build}; }}; }} "
            '>"$d/venv.log" 2>&1 || { echo "HPCB_CP_FAILED the counterpart venv (see $d/venv.log)"; exit 0; }; fi; '
            'whole "$d/$v" || { echo "HPCB_CP_FAILED the counterpart venv is not whole (see $d/venv.log)"; exit 0; }; '
            # the switch, once it is whole: an older install's `venv` directory moved aside, the link renamed into
            # place, the build it leaves marked out of use, and builds out of use for a week pruned (round 2)
            'p=$(readlink "$d/venv" 2>/dev/null); if [ -z "$p" ] && [ -e "$d/venv" ]; then p=venv-0; '
            'rm -rf "$d/venv-0" && mv "$d/venv" "$d/venv-0" '
            '|| { echo "HPCB_CP_FAILED the counterpart venv not switched"; exit 0; }; fi; '
            'rm -f "$d/venv.new"; ln -s "$v" "$d/venv.new" && { mv -T "$d/venv.new" "$d/venv" 2>/dev/null '
            '|| { rm -f "$d/venv.new"; ln -sfn "$v" "$d/venv"; }; } '
            '|| { echo "HPCB_CP_FAILED the counterpart venv not switched"; exit 0; }; '
            '[ -z "$p" ] || [ ! -e "$d/$p/.ready" ] || touch "$d/$p/.ready"; '
            'for o in "$d"/venv-*; do case "${o##*/}" in "$v"|"$p") ;; *) m="$o/.ready"; [ -e "$m" ] || m="$o"; '
            '[ -z "$(find "$m" -maxdepth 0 -mtime +7 2>/dev/null)" ] '
            '|| { rm -f "$o/.ready"; rm -rf "$o"; };; esac; done; fi; '
            # the node program, only then
            f"{check}printf %s '{packed(SHIPPED)}' | base64 --decode | gzip -dc > \"$d/counterpart.py.new\" "
            '&& mv "$d/counterpart.py.new" "$d/counterpart.py"; fi; '
            f'{check}rm -f "$d/counterpart.py.new"; echo "HPCB_CP_FAILED counterpart.py not written"; exit 0; fi; '
            f"printf %s '{cfg64}' | base64 --decode > \"$d/counterpart.json\"; "
            'find "$d/jobs" -mindepth 1 -maxdepth 1 -mtime +7 -exec rm -rf {} + 2>/dev/null; '
            'find "$d/nodes" -path "*/agents/*.json" -mtime +7 -exec rm -f {} + 2>/dev/null; '
            'echo HPCB_CP_READY')


def test_the_install_command_is_pinned(monkeypatch):
    from hpc_bridge import node_install

    monkeypatch.setattr(node_install, "shipped", lambda: SHIPPED)
    monkeypatch.setattr(node_install, "constraints", lambda: CONSTRAINTS)
    monkeypatch.setattr(node_install, "_lock_s", lambda: 777)
    url = "https://exchange.example.invalid"
    assert node_install.install_cmd({"exchange": url}) == _pinned(CFG_PLAIN, None)
    assert node_install.install_cmd({"exchange": url, "proxy": PROXY}) == _pinned(CFG_PROXY, PROXY)


def test_the_install_ships_counterpart_py_as_it_is():
    from hpc_bridge import node_install

    src = (SRC / "counterpart.py").read_bytes()
    assert node_install.shipped() == src
    cmd = node_install.install_cmd({"exchange": "https://exchange.example.invalid"})
    assert hashlib.sha256(src).hexdigest() in cmd
    packed = re.search(r"printf %s '([A-Za-z0-9+/=]+)' \| base64 --decode \| gzip -dc > \"\$d/counterpart\.py\.new\"",
                       cmd).group(1)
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
    (d / "venv" / "bin").mkdir(parents=True)                             # whole for this build: nothing is built
    (d / "venv" / "bin" / "python").write_text("#!/bin/sh\nexit 0\n")    # (a stand-in, a plain file of this test's)
    (d / "venv" / "bin" / "python").chmod(0o755)
    (d / "venv" / ".ready").write_text(node_install.venv_tag() + "\n")
    path = os.environ["PATH"]
    if case == "cut_short":
        packed = re.search(r"printf %s '([A-Za-z0-9+/=]+)' \| base64 --decode \| gzip -dc > \"\$d/counterpart\.py\.new\"",
                           cmd).group(1)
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

@pytest.mark.slow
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
