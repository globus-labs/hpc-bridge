"""A facility block's worker runs the parsl the facility's own endpoint runs (worker_env strategy `match`, 2026-12-09).

parsl's interchange<->worker protocol changes between releases without compatibility: a worker on another parsl than
the facility endpoint's interchange runs and bills while every result is dropped, and the facility endpoint relaunches
blocks for the outstanding task for up to 48 h (Delta, 2026-10-06, about 1.7 GPU-h). `pin` goes stale when the facility
upgrades (Delta moved to gce 4.19.0, its parsl unknown); `float` matches only until the next weekly parsl release
(Anvil). Under `match` a block's worker_init reads the parsl from the newest interchange.log of the facility endpoint's
user endpoints in the user's home — it logs `Platform info: {'parsl_v': …}` at its start, before any block — installs
exactly that, and refuses to start a worker it cannot match: one line on stderr and `exit 1`, so the block dies at once.

Every worker_init here is the real seed's, as hpc-bridge sends it and as a facility template renders it into the
block's job script, run under a real bash in a temporary HOME with a stub `uv` on PATH that records its arguments:
nothing is installed and nothing reaches the network."""
import os
import subprocess
import sys
import time
from importlib.metadata import version
from pathlib import Path

import pytest
import yaml

from hpc_bridge import template_render
from hpc_bridge.catalog.entry import CatalogEntry, Compute
from hpc_bridge.facility.mep import MEPFacility

SEEDS = Path(__file__).resolve().parents[1] / "src" / "hpc_bridge" / "catalog" / "seed"
DELTA_UUID = "4a266c83-3c68-4a75-99b3-9c7459f2f7ef"
ANVIL_UUID = "5aafb4c1-27b2-40d8-a038-a0277611868f"
OTHER_UUID = "00000000-1111-2222-3333-444444444444"   # another facility's endpoint: its logs are not ours to read
PY = f"{sys.version_info.major}.{sys.version_info.minor}"

# The two forms of the line, as one Anvil interchange.log holds them (read 2026-12-09; user and host replaced).
GCE_FORM = ("2026-12-09 10:00:00,000 4242 MainThread globus_compute_endpoint.endpoint.interchange:137 __init__ "
            "Platform info: {'parsl_v': '@V@', 'python_v': '3.13.12', 'os': 'Linux', 'hname': 'login00.example.org', "
            "'funcx_sdk_version': '4.16.0', 'funcx_endpoint_version': '4.16.0', 'dir': '/home/<user>'}")
PARSL_FORM = ("2026-12-09 10:00:01.000 interchange:188 parsl.executors.high_throughput.interchange:188 __init__ INFO: "
              "Platform info: {'parsl_v': '@V@', 'python_v': '3.13.12', 'os': 'Linux', "
              "'hostname': 'login00.example.org', 'dir': '/home/<user>'}")
NOISE = "2026-12-09 10:00:02,000 4242 MainThread interchange:200 start Starting Engine\n"


def _seed(name, entry_id):
    rows = yaml.safe_load((SEEDS / name).read_text())
    return CatalogEntry.model_validate(next(r for r in rows if r["id"] == entry_id))


FACILITIES = {   # seed, entry id, the facility endpoint's uuid, the globus-compute-endpoint the worker gets
    "delta": ("ncsa-delta.yaml", "delta", DELTA_UUID, "4.19.0"),
    "anvil": ("anvil.yaml", "anvil", ANVIL_UUID, version("globus-compute-sdk")),   # worker_version: client
}


def _sent_worker_init(name):
    """The worker_init hpc-bridge sends this facility (its entry's env_setup, resolved at attach), as the facility's
    template puts it in the block's job script: every string a config carries is JSON-quoted into the YAML it renders."""
    seed, eid, _uuid, _gce = FACILITIES[name]
    fac = MEPFacility.from_entry(_seed(seed, eid), account="abc123456")
    fac.endpoint_version = "4.19.0"   # Delta's endpoint today (Anvil's worker follows this client's SDK instead)
    wi = fac.sanitize_uec(fac.config_template(None)[1])["worker_init"]
    tmpl = "engine:\n  provider:\n    type: SlurmProvider\n    worker_init: {{ worker_init }}\n"
    rendered = template_render.render(tmpl, {"worker_init": wi})["engine"]["provider"]["worker_init"]
    assert rendered == wi   # it reaches the job script exactly as sent
    return wi


def _home(tmp_path):
    home = tmp_path / "home"
    (home / ".globus_compute").mkdir(parents=True)
    return home


def _log(home, facility_uuid, uep, lines, *, age_s):
    """One user endpoint's interchange.log, last written `age_s` seconds ago."""
    d = home / ".globus_compute" / f"uep.{facility_uuid}.{uep}" / "GlobusComputeEngine-HighThroughputExecutor"
    d.mkdir(parents=True)
    f = d / "interchange.log"
    f.write_text("".join(lines))
    t = time.time() - age_s
    os.utime(f, (t, t))
    return f


def _line(form, v):
    return form.replace("@V@", v) + "\n"


def _run(tmp_path, home, worker_init, *, pip_exit=0):
    """Run the block's job script as parsl writes it (the worker_init, then the worker's launch) under bash, with a stub
    uv that records every call. Returns (exit code, stderr, the recorded uv calls, whether the worker started)."""
    stub = tmp_path / "stub"
    stub.mkdir(exist_ok=True)
    calls = tmp_path / "uv.calls"
    uv = stub / "uv"
    uv.write_text(
        "#!/bin/sh\n"
        f'printf "%s\\n" "$*" >> "{calls}"\n'
        'case "$1" in\n'
        '  venv) mkdir -p "$2/bin" && : > "$2/bin/activate" ;;\n'
        # as uv does with a requirement it cannot parse (`parsl=={facility_parsl}`): `Couldn't parse requirement`, 2
        "  pip) case \"$*\" in *'{'*) echo \"error: Couldn't parse requirement\" >&2; exit 2 ;; esac\n"
        f"       exit {pip_exit} ;;\n"
        "esac\n"
    )
    uv.chmod(0o755)
    job = tmp_path / "job.sh"
    job.write_text("#!/bin/bash\n\n" + worker_init + "\n\necho WORKER-STARTED\n")
    env = {"HOME": str(home), "PATH": f"{stub}:/usr/bin:/bin"}
    p = subprocess.run(["bash", str(job)], env=env, cwd=tmp_path, capture_output=True, text=True, timeout=60)
    recorded = calls.read_text().splitlines() if calls.exists() else []
    return p.returncode, p.stderr, recorded, "WORKER-STARTED" in p.stdout


def _installs(recorded):
    return [c for c in recorded if c.startswith("pip install")]


# ---- the registry entries ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("name", sorted(FACILITIES))
def test_delta_and_anvil_match_their_facility_endpoints_parsl(name):
    from hpc_bridge.catalog.entry import worker_env_problems

    seed, eid, uuid, _gce = FACILITIES[name]
    e = _seed(seed, eid)
    assert e.compute_mep_uuid == uuid
    assert e.compute.worker_env.strategy == "match"
    assert '"parsl=={facility_parsl}"' in e.compute.env_setup and "--upgrade" not in e.compute.env_setup
    assert worker_env_problems(e.compute) == []


def _compute(env_setup, strategy):
    return Compute(scheduler="slurm", interface="ib0", env_setup=env_setup, scratch_root="$HOME/.hpc-bridge",
                   worker_env={"strategy": strategy, "verified_with": "4.16.0"})


def test_the_curator_check_reads_a_match_install():
    from hpc_bridge.catalog.entry import worker_env_problems

    install = 'uv pip install -q "globus-compute-endpoint=={gce_version}" "parsl=={facility_parsl}"'
    refusal = ' || { echo "hpc-bridge: could not install it: this worker will not start" >&2; exit 1; }'
    assert worker_env_problems(_compute(install + refusal, "match")) == []
    # the parsl the facility runs is the install's: a match with no {facility_parsl} on it matches nothing
    no_token = 'uv pip install -q "globus-compute-endpoint=={gce_version}"' + refusal
    assert any("{facility_parsl}" in p for p in worker_env_problems(_compute(no_token, "match")))
    # an install that fails must end the worker (an older plugin leaves the token unresolved, and uv refuses it)
    assert any("exit 1" in p for p in worker_env_problems(_compute(install, "match")))
    # the token is read only under match: a pin or a float would send it unresolved
    for other in ("pin", "float"):
        assert any("only under" in p for p in worker_env_problems(_compute(install + refusal, other))), other


# ---- the worker_init, run ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("name", sorted(FACILITIES))
def test_the_worker_installs_the_parsl_the_newest_log_of_its_facility_names(tmp_path, name):
    _seed_name, _eid, uuid, gce = FACILITIES[name]
    home = _home(tmp_path)
    _log(home, uuid, "aaaa", [_line(GCE_FORM, "2026.08.10"), NOISE], age_s=3000)       # an older user endpoint
    # the newest: started twice — its latest start (the last line) is the one running now
    _log(home, uuid, "bbbb", [_line(GCE_FORM, "2026.10.05"), NOISE, _line(GCE_FORM, "2026.11.30"),
                              _line(PARSL_FORM, "2026.11.30"), NOISE], age_s=100)
    (home / ".globus_compute" / f"uep.{uuid}.cccc").mkdir()                              # a newer one, with no log yet
    _log(home, OTHER_UUID, "dddd", [_line(GCE_FORM, "2099.01.01")], age_s=0)             # another facility's: newest
    rc, err, recorded, started = _run(tmp_path, home, _sent_worker_init(name))
    assert rc == 0 and started, err
    assert _installs(recorded) == [f"pip install -q globus-compute-endpoint=={gce} parsl==2026.11.30"]


@pytest.mark.parametrize("form", [GCE_FORM, PARSL_FORM], ids=["globus-compute-endpoint", "parsl"])
def test_either_form_of_the_line_is_read(tmp_path, form):
    home = _home(tmp_path)
    _log(home, DELTA_UUID, "aaaa", [NOISE, _line(form, "2026.08.10"), NOISE], age_s=10)
    rc, err, recorded, started = _run(tmp_path, home, _sent_worker_init("delta"))
    assert rc == 0 and started, err
    assert _installs(recorded) == ["pip install -q globus-compute-endpoint==4.19.0 parsl==2026.08.10"]


def _refused(rc, err, recorded, started, says):
    lines = [ln for ln in err.splitlines() if ln.strip()]
    assert rc == 1 and not started
    assert lines[-1].startswith("hpc-bridge: ") and says in lines[-1] and "will not start" in lines[-1], err
    return lines[-1]


@pytest.mark.parametrize("name", sorted(FACILITIES))
def test_no_log_of_this_facility_refuses_the_worker(tmp_path, name):
    _seed_name, _eid, uuid, _gce = FACILITIES[name]
    home = _home(tmp_path)
    _log(home, OTHER_UUID, "dddd", [_line(GCE_FORM, "2026.11.30")], age_s=0)   # only another facility's
    (home / ".globus_compute" / f"uep.{uuid}.cccc").mkdir()                     # ours, with no log
    rc, err, recorded, started = _run(tmp_path, home, _sent_worker_init(name))
    line = _refused(rc, err, recorded, started, "no interchange.log")
    assert uuid in line
    assert recorded == []   # refused before anything is built or installed


def test_a_log_with_no_version_line_refuses_the_worker(tmp_path):
    home = _home(tmp_path)
    _log(home, DELTA_UUID, "aaaa", [NOISE, NOISE], age_s=10)
    rc, err, recorded, started = _run(tmp_path, home, _sent_worker_init("delta"))
    line = _refused(rc, err, recorded, started, "names no parsl version")
    assert "interchange.log" in line and recorded == []


def test_a_version_carrying_shell_text_is_not_read(tmp_path):
    # the log is text in the user's home: only digits, letters, '.', '+' and '-' are ever taken as the version
    home = _home(tmp_path)
    _log(home, DELTA_UUID, "aaaa", [_line(GCE_FORM, "2026.11.30$(touch PWNED)"),
                                    _line(PARSL_FORM, "2026.11.30\"; touch PWNED; \"")], age_s=10)
    rc, err, recorded, started = _run(tmp_path, home, _sent_worker_init("delta"))
    _refused(rc, err, recorded, started, "names no parsl version")
    assert not (tmp_path / "PWNED").exists() and not (home / "PWNED").exists()


@pytest.mark.parametrize("name", sorted(FACILITIES))
def test_an_install_that_fails_refuses_the_worker(tmp_path, name):
    _seed_name, _eid, uuid, _gce = FACILITIES[name]
    home = _home(tmp_path)
    _log(home, uuid, "aaaa", [_line(GCE_FORM, "2026.11.30")], age_s=10)
    rc, err, recorded, started = _run(tmp_path, home, _sent_worker_init(name), pip_exit=1)
    line = _refused(rc, err, recorded, started, "could not install")
    assert "parsl==2026.11.30" in line and len(_installs(recorded)) == 1


@pytest.mark.parametrize("name", sorted(FACILITIES))
def test_an_older_plugin_that_leaves_the_token_unresolved_starts_no_worker(tmp_path, name):
    # every installed plugin reads the registry; one from before `match` resolves only {gce_version} and
    # {python_version}, so uv is handed `parsl=={facility_parsl}`, refuses it, and the install's own refusal ends the
    # job: that block dies at once instead of running a worker on whatever parsl its venv holds
    seed, eid, uuid, _gce = FACILITIES[name]
    old = (_seed(seed, eid).compute.env_setup.replace("{gce_version}", "4.19.0").replace("{python_version}", PY))
    home = _home(tmp_path)
    _log(home, uuid, "aaaa", [_line(GCE_FORM, "2026.11.30")], age_s=10)
    rc, err, recorded, started = _run(tmp_path, home, old)
    _refused(rc, err, recorded, started, "could not install")
    assert _installs(recorded) == ["pip install -q globus-compute-endpoint==4.19.0 parsl=={facility_parsl}"]


def test_the_endpoint_read_is_the_entrys_own():
    from hpc_bridge.facility.mep import match_facility_parsl

    wi = _sent_worker_init("delta")
    assert f"uep.{DELTA_UUID}.*/" in wi and "{facility_parsl}" not in wi
    # only a uuid ever reaches the shell there: anything else is refused before a worker_init is made
    with pytest.raises(ValueError):
        match_facility_parsl('uv pip install "parsl=={facility_parsl}"', '$(touch PWNED)')
