"""A facility block's worker runs the parsl its own user endpoint runs (worker_env strategy `match`, 2026-12-09).

parsl's interchange<->worker protocol changes between releases without compatibility: a worker on another parsl than
the interchange of the user endpoint that started its block runs and bills while every result is dropped, and the
facility endpoint relaunches blocks for the outstanding task for up to 48 h (Delta, 2026-10-06, about 1.7 GPU-h). `pin`
goes stale when the facility upgrades (Delta moved to gce 4.19.0, its parsl unknown); `float` matches only until the
next weekly parsl release (Anvil). Under `match` the entry's env_setup starts with a reader (`facility_parsl_reader`,
plain shell written into the seed) that finds the block's OWN user endpoint — the one whose `submit_scripts/` holds this
job's script, which parsl names after the job — reads the parsl its interchange logged at its start (`Platform info:
{'parsl_v': …}`), and the install takes exactly that. A worker it cannot match refuses to start: one line on stderr and
`exit 1`, so the block dies at once. Two user endpoints of one facility can run different parsl (Anvil builds each one's
venv at its start), so the newest log is not the answer (review round 1: `probe_selection.sh`).

Every worker_init here is the real seed's, as hpc-bridge sends it and as a facility template renders it into the
block's job script, run under a real bash in a temporary HOME with a stub `uv` on PATH that records its arguments:
nothing is installed and nothing reaches the network."""
import os
import re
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
ENGINE = "GlobusComputeEngine-HighThroughputExecutor"
JOB = "parsl.GlobusComputeEngine-HighThroughputExecutor.block-0.1765300000.123"   # parsl's job (and script) name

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


def _old_plugin_worker_init(name):
    """What a plugin from before `match` (0.1.32) sends from the same seed: it resolves only {gce_version} and
    {python_version} (str.replace), and passes the rest through as written."""
    seed, eid, _uuid, gce = FACILITIES[name]
    return _seed(seed, eid).compute.env_setup.replace("{gce_version}", gce).replace("{python_version}", PY)


def _home(tmp_path):
    home = tmp_path / "home"
    (home / ".globus_compute").mkdir(parents=True)
    return home


def _uep(home, facility_uuid, uep, lines=None, *, age_s=0, job=None, engine=ENGINE, gc=None):
    """One user endpoint's directory: its interchange.log (last written `age_s` seconds ago) when `lines` is given, and
    the submit script parsl wrote there for `job` when given."""
    d = (gc or home / ".globus_compute") / f"uep.{facility_uuid}.{uep}"
    d.mkdir(parents=True)
    if lines is not None:
        _log_in(d, engine, lines, age_s=age_s)
    if job is not None:
        (d / "submit_scripts").mkdir()
        (d / "submit_scripts" / job).write_text("#!/bin/bash\n")
    return d


def _log_in(uep_dir, engine, lines, *, age_s=0):
    """An interchange.log in a user endpoint's `engine` folder, last written `age_s` seconds ago."""
    (uep_dir / engine).mkdir()
    f = uep_dir / engine / "interchange.log"
    f.write_text("".join(lines))
    t = time.time() - age_s
    os.utime(f, (t, t))
    return f


def _line(form, v):
    return form.replace("@V@", v) + "\n"


def _run(tmp_path, home, worker_init, *, pip_exit=0, env=None, prelude=""):
    """Run the block's job script as parsl writes it (the worker_init, then the worker's launch) under bash, with a stub
    uv that records every call, inside the job `JOB` unless `env` says otherwise. Returns (exit code, stderr, the
    recorded uv calls, whether the worker started)."""
    stub = tmp_path / "stub"
    stub.mkdir(exist_ok=True)
    calls = tmp_path / "uv.calls"
    uv = stub / "uv"
    uv.write_text(
        "#!/bin/sh\n"
        f'printf "%s\\n" "$*" >> "{calls}"\n'
        'case "$1" in\n'
        '  venv) mkdir -p "$2/bin" && : > "$2/bin/activate" ;;\n'
        # as uv does with a requirement it cannot parse: `Couldn't parse requirement`, exit 2
        "  pip) case \"$*\" in *'{'*) echo \"error: Couldn't parse requirement\" >&2; exit 2 ;; esac\n"
        f"       exit {pip_exit} ;;\n"
        "esac\n"
    )
    uv.chmod(0o755)
    job = tmp_path / "job.sh"
    job.write_text("#!/bin/bash\n" + prelude + "\n" + worker_init + "\n\necho WORKER-STARTED\n")
    run_env = {"HOME": str(home), "PATH": f"{stub}:/usr/bin:/bin", "SLURM_JOB_NAME": JOB, **(env or {})}
    run_env = {k: v for k, v in run_env.items() if v is not None}
    p = subprocess.run(["bash", str(job)], env=run_env, cwd=tmp_path, capture_output=True, text=True, timeout=60)
    recorded = calls.read_text().splitlines() if calls.exists() else []
    return p.returncode, p.stderr, recorded, "WORKER-STARTED" in p.stdout


def _installs(recorded):
    return [c for c in recorded if c.startswith("pip install")]


def _venvs(recorded):
    return [c for c in recorded if c.startswith("venv ")]


def _refused(rc, err, started, says):
    lines = [ln for ln in err.splitlines() if ln.strip()]
    assert rc == 1 and not started, err
    assert lines and lines[-1].startswith("hpc-bridge: ") and says in lines[-1] and "will not start" in lines[-1], err
    return lines[-1]


# ---- the registry entries ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("name", sorted(FACILITIES))
def test_delta_and_anvil_start_with_the_reader_for_their_own_facility_endpoint(name):
    from hpc_bridge.catalog.entry import facility_parsl_reader, match_env_setup, worker_env_problems

    seed, eid, uuid, _gce = FACILITIES[name]
    e = _seed(seed, eid)
    assert e.compute_mep_uuid == uuid and e.compute.worker_env.strategy == "match"
    # the seed carries the reader and the install as plain shell, exactly as the one function writes them: the two
    # cannot drift
    assert e.compute.env_setup == match_env_setup(uuid)
    assert e.compute.env_setup.startswith(facility_parsl_reader(uuid) + "; ")
    assert '"parsl==$__hb_parsl"' in e.compute.env_setup and "--upgrade" not in e.compute.env_setup
    assert worker_env_problems(e.compute, e.compute_mep_uuid) == []
    # no placeholder an older plugin could not resolve: only the two every plugin resolves
    assert set(re.findall(r"(?<!\$)\{(\w+)\}", e.compute.env_setup)) == {"gce_version", "python_version"}


def _compute(env_setup, strategy="match"):
    return Compute(scheduler="slurm", interface="ib0", env_setup=env_setup, scratch_root="$HOME/.hpc-bridge",
                   worker_env={"strategy": strategy, "verified_with": "4.16.0"})


def test_the_curator_check_reads_a_match_entry_against_its_own_facility_endpoint():
    from hpc_bridge.catalog.entry import facility_parsl_reader, match_env_setup, worker_env_problems

    good = match_env_setup(DELTA_UUID)
    assert good.startswith(facility_parsl_reader(DELTA_UUID) + "; ")
    assert worker_env_problems(_compute(good), DELTA_UUID) == []
    # the reader of ANOTHER facility endpoint reads another facility's user endpoints
    assert any("reader" in p for p in worker_env_problems(_compute(good), ANVIL_UUID))
    no_reader = good.removeprefix(facility_parsl_reader(DELTA_UUID) + "; ")
    assert any("reader" in p for p in worker_env_problems(_compute(no_reader), DELTA_UUID))
    assert any("compute_mep_uuid" in p for p in worker_env_problems(_compute(good)))            # not a facility's
    # an install that fails must end the worker, and the install must take the parsl the reader read
    no_refusal = good[:good.index(" || { echo \"hpc-bridge: could")]
    assert worker_env_problems(_compute(no_refusal), DELTA_UUID)
    other_parsl = good.replace('"parsl==$__hb_parsl" ||', '"parsl==2026.8.10" ||')
    assert worker_env_problems(_compute(other_parsl), DELTA_UUID)
    with pytest.raises(ValueError):   # only a uuid ever reaches the shell there
        facility_parsl_reader('$(touch PWNED)')


def test_the_curator_check_refuses_a_match_entry_that_could_float_parsl():
    # review round 2: an env_setup that installs parsl some other way, or pins it somewhere the worker does not run,
    # must not pass as `match` — only the one install, last, into the activated venv
    from hpc_bridge.catalog.entry import facility_parsl_reader, worker_env_problems

    seed = _seed("ncsa-delta.yaml", "delta").compute.env_setup
    reader = facility_parsl_reader(DELTA_UUID)
    refuse = ' || { echo "hpc-bridge: could not install: this worker will not start" >&2; exit 1; }'
    install = 'uv pip install -q "globus-compute-endpoint=={gce_version}" "parsl==$__hb_parsl"'
    floating = {
        # the reviewer's two cases
        "floats, then only echoes the pin": reader + '; V=$HOME/v; . $V/bin/activate; uv pip install -q -U '
                                            '"globus-compute-endpoint=={gce_version}" parsl; echo "parsl==$__hb_parsl"'
                                            + refuse,
        "pins into another env": reader + '; V=$HOME/v; . $V/bin/activate; uv pip install -q -U '
                                 '"globus-compute-endpoint=={gce_version}"; uv pip install --python '
                                 '/elsewhere/bin/python "parsl==$__hb_parsl"' + refuse,
        # the seed's own install, changed one way each
        "-U": seed.replace(install, install.replace("-q ", "-q -U ")),
        "--upgrade": seed.replace(install, install.replace("-q ", "-q --upgrade ")),
        "--python": seed.replace(install, install.replace("-q ", "-q --python /elsewhere/bin/python ")),
        "--target": seed.replace(install, install.replace("-q ", "-q --target /elsewhere ")),
        "--prefix": seed.replace(install, install.replace("-q ", "-q --prefix /elsewhere ")),
        "another parsl first": seed.replace(". $V/bin/activate;", '. $V/bin/activate; uv pip install "parsl>=2026.1";'),
        "another parsl beside": seed.replace(install, install + ' "parsl>=2026.1"'),
        "a command after it": seed + "; true",
    }
    assert worker_env_problems(_compute(seed), DELTA_UUID) == []
    for name, env_setup in floating.items():
        assert env_setup != seed, name   # each case changes the seed
        assert worker_env_problems(_compute(env_setup), DELTA_UUID), name


# ---- the worker_init, run ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("name", sorted(FACILITIES))
def test_the_worker_installs_the_parsl_its_own_user_endpoint_runs(tmp_path, name):
    _seed_name, _eid, uuid, gce = FACILITIES[name]
    home = _home(tmp_path)
    # the block's own user endpoint: started twice (its latest start, the last line, runs now); its interchange idle
    # while the block sat in the queue
    _uep(home, uuid, "aaaa", [_line(GCE_FORM, "2026.10.05"), NOISE, _line(GCE_FORM, "2026.11.30"),
                              _line(PARSL_FORM, "2026.11.30"), NOISE], age_s=3000, job=JOB)
    # another user endpoint of the SAME facility endpoint, started after a parsl release, busy and logging now
    _uep(home, uuid, "bbbb", [_line(PARSL_FORM, "2026.12.14")], age_s=0, job="parsl.other.block-0.1765300999.1")
    _uep(home, uuid, "cccc", None, job=None)                                   # one with no log yet
    _uep(home, OTHER_UUID, "dddd", [_line(GCE_FORM, "2099.01.01")], age_s=0, job=JOB)   # another facility's
    rc, err, recorded, started = _run(tmp_path, home, _sent_worker_init(name))
    assert rc == 0 and started, err
    assert _installs(recorded) == [f"pip install -q globus-compute-endpoint=={gce} parsl==2026.11.30"]
    # its own venv, keyed by that parsl: a block needing another never reinstalls under a running worker
    assert _venvs(recorded) == [f"venv {home}/hpc-bridge/gce-venv-{gce}-py{PY}-parsl2026.11.30 --python {PY}"]


def test_a_newer_user_endpoint_on_another_parsl_is_never_read(tmp_path):
    # the order of the logs cannot decide it (review round 1: `ls -t` -> `ls -r` passed every test): the block's own
    # user endpoint is found by its job, whichever log is newer or older
    for own_age, other_age in ((3000, 0), (0, 3000)):
        home = _home(tmp_path / f"own{own_age}")
        _uep(home, DELTA_UUID, "aaaa", [_line(PARSL_FORM, "2026.11.30")], age_s=own_age, job=JOB)
        _uep(home, DELTA_UUID, "bbbb", [_line(PARSL_FORM, "2026.12.14")], age_s=other_age, job="parsl.other.1")
        rc, err, recorded, started = _run(tmp_path / f"own{own_age}", home, _sent_worker_init("delta"))
        assert rc == 0 and started, err
        assert _installs(recorded) == ["pip install -q globus-compute-endpoint==4.19.0 parsl==2026.11.30"], own_age


@pytest.mark.parametrize("form", [GCE_FORM, PARSL_FORM], ids=["globus-compute-endpoint", "parsl"])
def test_either_form_of_the_line_is_read(tmp_path, form):
    home = _home(tmp_path)
    _uep(home, DELTA_UUID, "aaaa", [NOISE, _line(form, "2026.08.10"), NOISE], job=JOB)
    rc, err, recorded, started = _run(tmp_path, home, _sent_worker_init("delta"))
    assert rc == 0 and started, err
    assert _installs(recorded) == ["pip install -q globus-compute-endpoint==4.19.0 parsl==2026.08.10"]


def test_a_pbs_job_a_moved_globus_compute_dir_and_another_engine_name_are_read(tmp_path):
    home = _home(tmp_path)
    gc = tmp_path / "elsewhere" / "gc"
    _uep(home, ANVIL_UUID, "aaaa", [_line(GCE_FORM, "2026.11.30")], job="parsl.pbs.block-0.1", engine="MyEngine", gc=gc)
    rc, err, recorded, started = _run(tmp_path, home, _sent_worker_init("anvil"),
                                      env={"SLURM_JOB_NAME": None, "PBS_JOBNAME": "parsl.pbs.block-0.1",
                                           "GLOBUS_COMPUTE_USER_DIR": str(gc)})
    assert rc == 0 and started, err
    assert _installs(recorded)[0].endswith(" parsl==2026.11.30")


def test_no_job_name_refuses_the_worker(tmp_path):
    home = _home(tmp_path)
    _uep(home, DELTA_UUID, "aaaa", [_line(GCE_FORM, "2026.11.30")], job=JOB)
    rc, err, recorded, started = _run(tmp_path, home, _sent_worker_init("delta"), env={"SLURM_JOB_NAME": None})
    _refused(rc, err, started, "SLURM_JOB_NAME")
    assert recorded == []   # refused before anything is built or installed


@pytest.mark.parametrize("name", sorted(FACILITIES))
def test_a_job_in_no_user_endpoint_of_this_facility_refuses_the_worker(tmp_path, name):
    _seed_name, _eid, uuid, _gce = FACILITIES[name]
    home = _home(tmp_path)
    _uep(home, uuid, "aaaa", [_line(GCE_FORM, "2026.11.30")], job="parsl.another.job")   # newest log, not this job's
    _uep(home, OTHER_UUID, "dddd", [_line(GCE_FORM, "2026.11.30")], job=JOB)            # this job, other facility
    rc, err, recorded, started = _run(tmp_path, home, _sent_worker_init(name))
    line = _refused(rc, err, started, "0 user endpoints")
    assert uuid in line and JOB in line and recorded == []


def test_a_job_in_two_user_endpoints_refuses_the_worker(tmp_path):
    home = _home(tmp_path)
    _uep(home, DELTA_UUID, "aaaa", [_line(GCE_FORM, "2026.11.30")], job=JOB)
    _uep(home, DELTA_UUID, "bbbb", [_line(GCE_FORM, "2026.12.14")], job=JOB)
    rc, err, recorded, started = _run(tmp_path, home, _sent_worker_init("delta"))
    _refused(rc, err, started, "2 user endpoints")
    assert recorded == []


def test_its_user_endpoint_with_no_log_refuses_the_worker(tmp_path):
    home = _home(tmp_path)
    _uep(home, DELTA_UUID, "aaaa", None, job=JOB)
    _uep(home, DELTA_UUID, "bbbb", [_line(GCE_FORM, "2026.11.30")], job="parsl.other.1")
    rc, err, recorded, started = _run(tmp_path, home, _sent_worker_init("delta"))
    _refused(rc, err, started, "no readable interchange.log")
    assert recorded == []


def test_an_unreadable_log_refuses_with_its_line_under_set_e_and_pipefail(tmp_path):
    # review round 2, probe D: a log that is there but cannot be read ended the job with sed's own error, no line
    home = _home(tmp_path)
    d = _uep(home, DELTA_UUID, "aaaa", [_line(GCE_FORM, "2026.11.30")], job=JOB)
    log = d / ENGINE / "interchange.log"
    log.chmod(0)
    try:
        if os.access(log, os.R_OK):
            pytest.skip("this user reads a mode-000 file (root)")
        for prelude in ("set -euo pipefail", ""):
            rc, err, recorded, started = _run(tmp_path, home, _sent_worker_init("delta"), prelude=prelude)
            _refused(rc, err, started, "no readable interchange.log")
            assert recorded == [], prelude
    finally:
        log.chmod(0o644)


def test_its_user_endpoint_with_two_engine_logs_reads_the_newer(tmp_path):
    # review round 2: a facility that changed its engine's label between two lives of the same user endpoint leaves
    # two engine folders there, both that user endpoint's own: the newer log is its current life
    for newer, version_read in (("GlobusComputeEngine-HighThroughputExecutor", "2026.11.30"),
                                ("AnOldEngineLabel", "2026.10.05")):
        home = _home(tmp_path / newer)
        d = _uep(home, DELTA_UUID, "aaaa", None, job=JOB)
        _log_in(d, ENGINE, [_line(GCE_FORM, "2026.11.30")], age_s=0 if newer == ENGINE else 3000)
        _log_in(d, "AnOldEngineLabel", [_line(GCE_FORM, "2026.10.05")], age_s=3000 if newer == ENGINE else 0)
        rc, err, recorded, started = _run(tmp_path / newer, home, _sent_worker_init("delta"))
        assert rc == 0 and started, err
        assert _installs(recorded) == [f"pip install -q globus-compute-endpoint==4.19.0 parsl=={version_read}"], newer


def test_a_log_with_no_version_line_refuses_the_worker(tmp_path):
    home = _home(tmp_path)
    _uep(home, DELTA_UUID, "aaaa", [NOISE, NOISE], job=JOB)
    rc, err, recorded, started = _run(tmp_path, home, _sent_worker_init("delta"))
    line = _refused(rc, err, started, "names no parsl version")
    assert "interchange.log" in line and recorded == []


def test_a_version_carrying_shell_text_is_not_read(tmp_path):
    # the log is text in the user's home: only digits, letters, '.', '+' and '-' are ever taken as the version
    home = _home(tmp_path)
    _uep(home, DELTA_UUID, "aaaa", [_line(GCE_FORM, "2026.11.30$(touch PWNED)"),
                                    _line(PARSL_FORM, "2026.11.30\"; touch PWNED; \"")], job=JOB)
    rc, err, recorded, started = _run(tmp_path, home, _sent_worker_init("delta"))
    _refused(rc, err, started, "names no parsl version")
    assert not (tmp_path / "PWNED").exists() and not (home / "PWNED").exists() and recorded == []


@pytest.mark.parametrize("name", sorted(FACILITIES))
def test_an_install_that_fails_refuses_the_worker(tmp_path, name):
    _seed_name, _eid, uuid, _gce = FACILITIES[name]
    home = _home(tmp_path)
    _uep(home, uuid, "aaaa", [_line(GCE_FORM, "2026.11.30")], job=JOB)
    rc, err, recorded, started = _run(tmp_path, home, _sent_worker_init(name), pip_exit=1)
    line = _refused(rc, err, started, "could not install")
    assert "parsl==2026.11.30" in line and len(_installs(recorded)) == 1


@pytest.mark.parametrize("case", ["no job name", "no user endpoint", "none at all", "no version"])
def test_the_refusal_line_is_printed_under_set_e_and_pipefail(tmp_path, case):
    home = _home(tmp_path)
    if case != "none at all":   # (none at all: this facility endpoint never started a user endpoint here)
        _uep(home, DELTA_UUID, "aaaa", [NOISE] if case == "no version" else [_line(GCE_FORM, "2026.11.30")],
             job="parsl.another.job" if case == "no user endpoint" else JOB)
    env = {"SLURM_JOB_NAME": None} if case == "no job name" else None
    rc, err, recorded, started = _run(tmp_path, home, _sent_worker_init("delta"), env=env,
                                      prelude="set -euo pipefail")
    _refused(rc, err, started, "hpc-bridge")
    assert recorded == []   # the line came first: nothing was built or installed


@pytest.mark.parametrize("name", sorted(FACILITIES))
def test_an_older_plugin_matches_too(tmp_path, name):
    # every installed plugin reads the registry; one from before `match` resolves only {gce_version} and
    # {python_version}, and the reader is plain shell, so its block reads and installs the same parsl
    _seed_name, _eid, uuid, gce = FACILITIES[name]
    home = _home(tmp_path)
    _uep(home, uuid, "aaaa", [_line(GCE_FORM, "2026.11.30")], age_s=60, job=JOB)
    _uep(home, uuid, "bbbb", [_line(GCE_FORM, "2026.12.14")], age_s=0, job="parsl.other.1")
    rc, err, recorded, started = _run(tmp_path, home, _old_plugin_worker_init(name))
    assert rc == 0 and started, err
    assert _installs(recorded) == [f"pip install -q globus-compute-endpoint=={gce} parsl==2026.11.30"]


async def test_a_match_facility_never_falls_back_to_its_own_worker_init(tmp_path):
    # the facility's default worker_init floats parsl: with no version to pin globus-compute-endpoint to, a match
    # entry's worker refuses to start instead (it was dropped, and the facility's default ran)
    class _NoMetadata:
        def get_endpoint_metadata(self, endpoint_id):
            raise RuntimeError("metadata unavailable")

        def get_endpoint_status(self, endpoint_id):
            return {"status": "online"}

    entry = _seed("ncsa-delta.yaml", "delta")
    entry.compute.worker_env.verified_with = None
    fac = MEPFacility.from_entry(entry, client_factory=_NoMetadata)
    await fac.load_template()
    wi = fac.sanitize_uec(fac.config_template(None)[1]).get("worker_init")
    assert wi is not None and "{gce_version}" not in wi
    home = _home(tmp_path)
    _uep(home, DELTA_UUID, "aaaa", [_line(GCE_FORM, "2026.11.30")], job=JOB)
    rc, err, recorded, started = _run(tmp_path, home, wi)
    _refused(rc, err, started, "globus-compute-endpoint")
    assert recorded == []
