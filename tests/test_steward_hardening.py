"""Steward hardening: two failure modes a dependency-risk review found (vault `Planned/Stewards.md` §17;
`Modules/node_install.md`, `Modules/stewards.md`). Written failing first, on main at 0283d8b.

1. Version skew on the node. The node venv's `.ready` marker recorded nothing of what it was built for: a release that
   bumped academy-py (node_install.ACADEMY) never rebuilt an existing facility home's venv, while counterpart.py is
   replaced whenever its hash changes — new node code on an old academy, a steward that crashes, and nothing heard. And
   academy's own dependencies floated on the node. Now the marker holds `node_install.venv_tag()` (the academy pin and
   a hash of the constraints file); anything else reads not ready and is built again by the existing rules; and the
   build takes the constraints file (academy-py and its dependencies as uv.lock pins them: what CI tests).
2. A breaker on placement. In an exchange outage every placement spent its budget on a mailbox the exchange never
   made. After BREAKER_FAILURES (3) in a row, placements are skipped for BREAKER_COOL_S (10 min) — `exchange_unavailable`,
   at once, and the job or block goes ahead with no steward — then tried again.

The install's shell runs under this machine's bash; with HPCB_TEST_LINUX_IMAGE set (e.g. hpcb-fake:latest) it runs
under that Linux image's bash instead — GNU coreutils and util-linux flock, as on a facility's login and compute nodes —
offline (`--network none`), the test's tmp dir mounted at its own path:
`HPCB_TEST_LINUX_IMAGE=hpcb-fake:latest python -m pytest tests/test_steward_hardening.py`.
"""
from __future__ import annotations

import asyncio
import importlib.util
import os
import shutil
import subprocess
import time
from pathlib import Path

import pytest

from hpc_bridge import counterpart, login, node_install, stewards, telemetry
from tests.support import node_home
from tests.swarm_world import FakeClock, FakeExchange
from tests.test_stewards import HOUR, STEWARD_MARKS, TOKEN, _box, _script, _submit, _world
from tests.test_stewards_mep import _box as _block_box
from tests.test_stewards_mep import _mep, _uec, _yes

ROOT = Path(__file__).resolve().parent.parent
BASH = shutil.which("bash")
LINUX_IMAGE = os.environ.get("HPCB_TEST_LINUX_IMAGE", "")
NH = node_install.COUNTERPART_DIR
# the architecture the install's shell runs on (its `uname -m`): this machine's, or the Linux image's (the same
# processor, which Linux names aarch64 where macOS says arm64)
ARCH = {"arm64": "aarch64"}.get(node_home.ARCH, node_home.ARCH) if LINUX_IMAGE else node_home.ARCH
pytestmark = [pytest.mark.skipif(BASH is None and not LINUX_IMAGE, reason="needs bash")]


@pytest.fixture
def no_login(monkeypatch):
    """No hpc-bridge login on this machine holds the exchange's scope (as tests/test_stewards.py's)."""
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: None)


@pytest.fixture
def on(tmp_path, monkeypatch, no_login):
    """tests/test_stewards.py's world, stewards on, a token handed in, `stewards._now` its clock."""
    w = _world(tmp_path, on=True)
    monkeypatch.setattr(stewards, "_now", w.clock)
    stewards.hand_token(w.app, TOKEN, w.clock.t + 48 * HOUR)
    return w


@pytest.fixture
def hub():
    return FakeExchange(FakeClock())


# ---- 1. the venv knows what it was built for -------------------------------------------------------------------------

# a stub uv: records each call; `uv venv <dir> …` makes <dir>/bin/python; `uv pip install … -c <file> …` keeps a copy
# of the constraints file as the build read it
_UV = "#!/bin/sh\n" + node_home.UV_VERSION + r"""
printf '%s\n' "uv $*" >> "$HOME/uv.calls"
case "$1" in
  venv) mkdir -p "$2/bin" && printf '#!/bin/sh\nexit 0\n' > "$2/bin/python" && chmod 755 "$2/bin/python";;
  pip) p=""; for a in "$@"; do [ "$p" = -c ] && cp "$a" "$HOME/constraints.seen"; p="$a"; done;;
esac
exit 0
"""
# a stand-in for a compute node worker's own Python (HPCB_PY): `-m venv <dir>` makes <dir>/bin/python (a copy of this
# file); `-m pip install … -c <file> …` records the call and keeps a copy of the constraints file
_PY = r"""#!/bin/sh
printf '%s\n' "py $*" >> "$HOME/py.calls"
if [ "$1" = -m ] && [ "$2" = venv ]; then mkdir -p "$3/bin" && cp "$0" "$3/bin/python" && chmod 755 "$3/bin/python"; exit 0; fi
p=""; for a in "$@"; do [ "$p" = -c ] && cp "$a" "$HOME/constraints.seen"; p="$a"; done
exit 0
"""


def _home(tmp_path: Path, *, uv: bool = True) -> tuple[Path, dict[str, str]]:
    """A facility home and the shell's environment: the stubs (wrapper scripts written here, never a link) first on a
    PATH of the system's own directories alone (so no real uv: none is in /usr/bin or /bin, here or in the image)."""
    home = tmp_path / "home"
    home.mkdir()
    stubs = tmp_path / "stubs"
    stubs.mkdir()
    for name, text in ([("uv", _UV)] if uv else []) + [("py", _PY)]:
        (stubs / name).write_text(text)
        (stubs / name).chmod(0o755)
    return home, {"HOME": str(home), "PATH": f"{stubs}:/usr/bin:/bin", "HPCB_PY": str(stubs / "py")}


def _sh(cmd: str, env: dict[str, str], root: Path) -> str:
    """`cmd` under bash: this machine's, or (HPCB_TEST_LINUX_IMAGE) the Linux image's, offline, `root` mounted at its
    own path and run as this user. Its stdout and stderr."""
    if LINUX_IMAGE:
        argv = ["docker", "run", "--rm", "--network", "none", "--user", f"{os.getuid()}:{os.getgid()}",
                "-v", f"{root}:{root}", "--entrypoint", "bash"]
        for k, v in env.items():
            argv += ["-e", f"{k}={v}"]
        p = subprocess.run([*argv, LINUX_IMAGE, "-c", cmd], capture_output=True, text=True, timeout=120)
    else:
        p = subprocess.run([str(BASH), "-c", cmd], env=env, capture_output=True, text=True, timeout=60)
    return p.stdout + p.stderr


def _install(tmp_path: Path, env: dict[str, str], *, python: bool = False) -> str:
    """The files uploaded, then the install's command."""
    node_home.stage(Path(env["HOME"]))
    cmd = node_install.install_cmd({"exchange": "https://exchange.example.invalid"}, python=python)
    return _sh(cmd, env, tmp_path.resolve())


def _calls(home: Path, name: str = "uv.calls") -> list[str]:
    f = home / name
    return f.read_text().splitlines() if f.exists() else []


def _marker(home: Path) -> str:
    return (node_home.venv(home, ARCH) / ".ready").read_text()


def _older_build(home: Path, marker: str) -> Path:
    """A venv an earlier version built and uses: its build directory `venv-older`, the link to it, its `.ready` as given
    and a file of its own."""
    a = node_home.root(home) / ARCH
    (a / "venv-older" / "lib").mkdir(parents=True)
    (a / "venv-older" / "lib" / "old-academy").write_text("")
    (a / "venv-older" / ".ready").write_text(marker)
    (a / "venv").symlink_to("venv-older")
    return a


def test_the_marker_names_the_academy_pin_and_the_constraints_hash():
    import hashlib

    tag = node_install.venv_tag()
    assert tag == f"{node_install.ACADEMY} {hashlib.sha256(node_install.constraints()).hexdigest()[:16]}"
    assert "'" not in tag and "\n" not in tag   # it goes single-quoted into the install's shell, on one line


def test_a_fresh_install_builds_with_the_constraints_and_marks_what_it_was_built_for(tmp_path):
    home, env = _home(tmp_path)
    out = _install(tmp_path, env)
    assert "HPCB_CP_READY" in out, out
    assert _marker(home) == node_install.venv_tag() + "\n"
    assert (home / "constraints.seen").read_bytes() == node_install.constraints()   # as the build read it
    v = node_home.root(home) / ARCH / node_install.venv_dir()          # its own directory; `venv` links to it (r1)
    deps = node_home.staged(home, "constraints.txt")
    assert _calls(home) == [f'uv venv {v} --python >=3.10',
                            f'uv pip install --python {v}/bin/python -c {deps} {node_install.ACADEMY}']


@pytest.mark.parametrize("marker", ["", "academy-py==0.9.0 0123456789abcdef", "{academy} fedcba9876543210"],
                         ids=["empty-as-before", "older-academy", "other-dependencies"])
def test_a_marker_without_a_version_or_with_an_old_one_reads_not_ready_and_is_rebuilt(tmp_path, marker):
    """An empty marker is what every install before this one left (`touch`); an older academy pin, or the same pin on
    another dependency set, is another build: each is built again from nothing, by a first build's rules — beside the
    old one, which is kept as the one before (tests/test_steward_hardening_r1.py)."""
    home, env = _home(tmp_path)
    a = _older_build(home, marker.format(academy=node_install.ACADEMY))
    out = _install(tmp_path, env)
    assert "HPCB_CP_READY" in out, out
    assert [c.split()[:2] for c in _calls(home)] == [["uv", "venv"], ["uv", "pip"]]
    assert not (a / "venv" / "lib" / "old-academy").exists()          # built again, not patched over
    assert (a / "venv-older" / "lib" / "old-academy").exists()         # …beside it: the old one kept, as the one before
    assert _marker(home) == node_install.venv_tag() + "\n"


def test_a_matching_marker_is_untouched_and_a_second_install_builds_nothing(tmp_path):
    home, env = _home(tmp_path)
    _install(tmp_path, env)
    lib = node_home.venv(home, ARCH) / "lib"
    lib.mkdir(parents=True)
    (lib / "academy").write_text("")
    n, before = len(_calls(home)), _marker(home)
    out = _install(tmp_path, env)
    assert "HPCB_CP_READY" in out, out
    assert len(_calls(home)) == n and _marker(home) == before          # idempotent: nothing built, nothing rewritten
    assert (lib / "academy").exists()


def test_a_compute_nodes_install_with_no_uv_builds_with_the_constraints_by_its_own_python(tmp_path):
    """A facility endpoint's lay-down (python=True): no uv on the node, the worker's own Python builds the venv — with
    the constraints too, and the same marker; an old marker is built again, a matching one never."""
    home, env = _home(tmp_path, uv=False)
    a = _older_build(home, "")                                         # what an older install left
    out = _install(tmp_path, env, python=True)
    assert "HPCB_CP_READY" in out, out
    deps = node_home.staged(home, "constraints.txt")
    assert _calls(home, "py.calls") == [f"py -m venv {a / node_install.venv_dir()}",
                                        f"py -m pip install -q -c {deps} {node_install.ACADEMY}"]
    assert (home / "constraints.seen").read_bytes() == node_install.constraints()
    assert _marker(home) == node_install.venv_tag() + "\n"
    out = _install(tmp_path, env, python=True)
    assert "HPCB_CP_READY" in out and len(_calls(home, "py.calls")) == 2, out


def test_home_ready_reads_what_the_venv_was_built_for_and_writes_nothing(tmp_path, monkeypatch):
    """The check-only task (a small facility block's): ready only for THIS build's venv; nothing written or built."""
    monkeypatch.setenv("HOME", str(tmp_path))
    tag = node_install.venv_tag()
    assert node_install.home_ready(NH, tag) == {"ready": False}
    assert not (tmp_path / NH).exists()
    marker = node_home.whole_venv(tmp_path) / ".ready"                 # whole: its python too (review round 2)
    before = sorted(p.name for p in (tmp_path / NH).rglob("*"))
    for text, ready in (("", False), ("academy-py==0.9.0 0123456789abcdef\n", False), (tag + "\n", True)):
        marker.write_text(text)
        assert node_install.home_ready(NH, tag) == {"ready": ready}, text
    assert sorted(p.name for p in (tmp_path / NH).rglob("*")) == before


@pytest.mark.parametrize(("marker", "said"), [(None, "started"), ("", "started"), ("old", "started"),
                                              ("tag", "ready")])
def test_a_facility_lay_down_says_ready_only_for_this_builds_venv(tmp_path, monkeypatch, marker, said):
    """lay_down's `ready` (the home known ready, so a small block may carry a steward there) is this build's venv
    only: an older one is built again by its install, which a small block must never run."""
    monkeypatch.setenv("HOME", str(tmp_path))
    for k in ("SLURM_JOB_ID", "PBS_JOBID"):
        monkeypatch.delenv(k, raising=False)
    tag = node_install.venv_tag()
    if marker is not None:
        node_home.whole_venv(tmp_path, tag={"tag": tag, "old": "academy-py==0.9.0 0"}.get(marker, ""))
    got = counterpart.lay_down(NH, {}, cmd="true", tag=tag)
    assert got["install"] == said


def test_a_lay_down_told_not_to_build_starts_no_install_where_the_home_has_no_venv_for_this_node(tmp_path,
                                                                                                monkeypatch):
    """A block too small to build the venv, on a home known ready for another architecture: the token lands, and
    nothing is started. Where the venv is there, its install (which then builds nothing) runs as ever."""
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("SLURM_JOB_ID", "77")
    monkeypatch.delenv("PBS_JOBID", raising=False)
    started: list = []
    monkeypatch.setattr(subprocess, "Popen", lambda *a, **kw: started.append(a))
    node_home.whole_venv(tmp_path, node_home.OTHER)
    args = (NH, {}, "example", None, "true", "0" * 64, stewards.LAID, node_install.venv_tag())
    got = counterpart.lay_down(*args, build=False)
    assert (got["install"], got["laid"], got["credential"]) == ("needs_build", "", "0600") and not started
    node_home.whole_venv(tmp_path)
    got = counterpart.lay_down(*args, build=False)
    assert (got["install"], got["laid"]) == ("ready", "77") and len(started) == 1


def test_a_home_known_ready_in_the_ledger_is_known_for_this_venv_build_only(tmp_path, monkeypatch, no_login):
    """The ledger's `steward_home` (a facility home known ready, for a server started later) is per build of the node
    program AND of its venv: a new academy pin or dependency set is checked again."""
    w = _world(tmp_path, on=True)
    eid = w.app.state.endpoint_id
    stewards._mark_home_ready(w.app, eid)
    assert stewards.home_ready(w.app) is True
    monkeypatch.setattr(node_install, "venv_tag", lambda: "academy-py==9.9.9 0123456789abcdef")
    assert stewards.home_ready(w.app) is False


def _generator():
    spec = importlib.util.spec_from_file_location("node_constraints", ROOT / "scripts" / "node_constraints.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_the_constraints_pin_academy_and_its_dependencies_as_the_lock_does():
    """What CI tests is the lock (`uv sync`): the constraints are generated from it (scripts/node_constraints.py), and
    a `uv lock` that moves academy or a dependency of it without regenerating them fails here."""
    text = node_install.constraints().decode()
    assert _generator().render((ROOT / "uv.lock").read_text()) == text, \
        "regenerate: python scripts/node_constraints.py"
    pins = {ln.split("==")[0]: ln.split("==")[1].split(" ;")[0] for ln in text.splitlines()
            if ln and not ln.startswith("#")}
    assert pins["academy-py"] == node_install.ACADEMY.split("==")[1]      # the install's pin is the lock's
    assert {"aiohttp", "globus-sdk", "pydantic", "pydantic-core", "redis", "yarl"} <= set(pins)
    assert text.isascii()   # pip reads it in the node's locale, which may be C


def test_the_constraints_ship_in_the_package_and_a_change_rebuilds_uvx():
    from importlib import resources

    assert resources.files("hpc_bridge").joinpath(node_install.CONSTRAINTS).read_bytes() == node_install.constraints()
    assert '{ file = "src/**/*.txt" }' in (ROOT / "pyproject.toml").read_text()   # uvx's cache keys see it


# ---- 2. a breaker on placement -------------------------------------------------------------------------------------

def _hang(w) -> list[str]:
    """The exchange takes every mailbox request and never answers (an outage that hangs, the slow case)."""
    calls: list[str] = []

    async def hangs(kind: str = "swarm") -> str:
        calls.append(kind)
        await asyncio.sleep(3600)
        return ""

    w.exchange.new_mailbox = hangs
    return calls


async def _place(w, ref: str = "job-0123456789ab") -> stewards.Placement:
    return await stewards.place(w.app, "job", ref, walltime_s=HOUR, footprint_ok=True)


async def _open_the_breaker(w, monkeypatch) -> list[str]:
    calls = _hang(w)
    monkeypatch.setattr(stewards, "CALL_TIMEOUT_S", 0.2)   # each failure quick here (10 s in use)
    for i in range(stewards.BREAKER_FAILURES):
        got = await _place(w, f"job-00000000000{i}")
        assert got == stewards.Placement(None, "mailbox"), got
    monkeypatch.setattr(stewards, "CALL_TIMEOUT_S", 10.0)   # as in use: one more call would wait this long
    return calls


async def test_the_breaker_opens_after_3_exchange_failures_and_skips_placements_at_once(on, monkeypatch):
    assert stewards.BREAKER_FAILURES == 3 and stewards.BREAKER_COOL_S == 600.0
    assert "exchange_unavailable" in stewards.WHY_NONE
    calls = await _open_the_breaker(on, monkeypatch)
    assert len(calls) == 3
    t0 = time.monotonic()
    got = await _place(on)
    assert got == stewards.Placement(None, "exchange_unavailable")
    assert len(calls) == 3 and time.monotonic() - t0 < stewards.CALL_TIMEOUT_S   # the exchange never called
    assert _box(on, "job-0123456789ab")["why_none"] == "exchange_unavailable"     # the record says why


async def test_while_it_is_open_a_job_is_submitted_at_once_with_no_steward(on, monkeypatch):
    calls = await _open_the_breaker(on, monkeypatch)
    t0 = time.monotonic()
    out = await _submit(on.app)
    assert time.monotonic() - t0 < stewards.CALL_TIMEOUT_S and len(calls) == 3
    assert _box(on, out.job.job_id)["why_none"] == "exchange_unavailable"
    assert not any(m in _script(on, out.job.job_id) for m in STEWARD_MARKS)   # the script as with no steward


async def test_after_the_cool_down_placements_are_tried_again_and_a_mailbox_closes_it(on, monkeypatch):
    calls = await _open_the_breaker(on, monkeypatch)
    on.clock.advance(stewards.BREAKER_COOL_S - 1)
    assert (await _place(on, "job-0000000000a1")).why_none == "exchange_unavailable" and len(calls) == 3
    on.clock.advance(2)
    del on.exchange.new_mailbox                                         # the exchange is back
    got = await _place(on, "job-0000000000a2")
    assert got.mailbox is not None and got.why_none is None
    on.exchange.mailbox_fails = "the exchange is unreachable"           # closed: it takes 3 in a row again
    for i in range(stewards.BREAKER_FAILURES - 1):
        assert (await _place(on, f"job-0000000000b{i}")).why_none == "mailbox"
    on.exchange.mailbox_fails = None
    assert (await _place(on, "job-0000000000c1")).mailbox is not None


async def test_a_failure_right_after_the_cool_down_opens_it_again_at_once(on, monkeypatch):
    """While the exchange stays down, ONE placement tries it in each cool-down, not three."""
    calls = await _open_the_breaker(on, monkeypatch)
    on.clock.advance(stewards.BREAKER_COOL_S + 1)
    monkeypatch.setattr(stewards, "CALL_TIMEOUT_S", 0.2)
    assert (await _place(on, "job-0000000000a1")).why_none == "mailbox" and len(calls) == 4
    assert (await _place(on, "job-0000000000a2")).why_none == "exchange_unavailable" and len(calls) == 4


async def test_only_the_exchange_failing_counts(on, monkeypatch):
    """A placement that never reached the exchange — here a credential not written — counts nothing toward it."""
    async def refused(app, tok, expires_at=None):
        raise RuntimeError("the function task failed")

    written = node_install.write_credential
    monkeypatch.setattr(node_install, "write_credential", refused)
    for i in range(stewards.BREAKER_FAILURES + 1):
        assert (await _place(on, f"job-00000000000{i}")).why_none == "install_failed"
    monkeypatch.setattr(node_install, "write_credential", written)
    assert (await _place(on, "job-0000000000a1")).mailbox is not None


async def test_while_it_is_open_a_facility_block_goes_ahead_with_no_steward(monkeypatch, hub, no_login):
    """A block's placement (here a facility endpoint's) takes the same breaker: the block comes up, its config with no
    steward key, its record saying why."""
    app = await _mep(monkeypatch, hub, on=True)
    hub.mailbox_fails = "the exchange is unreachable"
    for _ in range(stewards.BREAKER_FAILURES):
        got = await stewards.prepare(app, "block", walltime_s=HOUR, footprint_ok=True, facility=True)
        assert got == stewards.Placement(None, "mailbox"), got
    await _yes(app)
    assert stewards.KEY not in _uec(app) and _block_box(app)["why_none"] == "exchange_unavailable"


def test_the_dashboard_says_why_where_why_none_already_surfaces():
    assert "exchange" in telemetry._NO_STEWARD["exchange_unavailable"]
