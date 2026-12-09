"""Hermetic tests for a9.py: no network, no Globus, no Polaris, no Academy exchange. a9 is loaded under a name that is
never `__main__`, and its main() is replaced, so nothing here can start a command.

  HPC_BRIDGE_TEST_GUARD=1 HPC_BRIDGE_STATE_DIR=<scratch> uv run --offline python -m pytest spikes/steward/tier2 -q
"""
from __future__ import annotations

import base64
import importlib.util
import inspect
import json
import logging
import os
import pathlib
import stat
import subprocess
import sys
import time

import pytest

HERE = pathlib.Path(__file__).resolve().parent
DUMMY = "AgDUMMYexchangeTOKENvalue0123456789abcdefXYZ"   # a made-up value standing for the exchange token
COLLECTOR = "0f8fad5b-d9cb-469f-a165-70867728950e"


@pytest.fixture
def a9(tmp_path, monkeypatch):
    monkeypatch.setenv("A9_EVIDENCE", str(tmp_path / "evidence"))
    spec = importlib.util.spec_from_file_location("a9_under_test", HERE / "a9.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    def no_main(*_a, **_k):
        raise AssertionError("a test must never start an a9 command")

    mod.main = no_main
    for name in ("iri_jobs", "iri_job", "iri_cancel", "fs_ls", "executor", "exchange_header"):
        monkeypatch.setattr(mod, name, lambda *a, _n=name, **k: (_ for _ in ()).throw(AssertionError(f"{_n} called")))
    mod._SECRETS.clear()
    return mod


def job(first_seen, state, first_active=None, last_active=None, phase="b1", ended=None):
    e = {"phase": phase, "first_seen": first_seen, "state": state, "last_seen": last_active or first_seen}
    if first_active is not None:
        e.update(first_active=first_active, last_active=last_active)
    if ended is not None:
        e["ended_seen"] = ended
    return e


# ---------------------------------------------------------------- the caps: tally, abort, patience, block counts

def test_the_approved_caps(a9):
    assert (a9.ACCOUNT, a9.QUEUE, a9.WALLTIME) == ("MyProject", "debug", "00:15:00")
    assert (a9.CAP_NH, a9.ABORT_NH, a9.QUEUE_PATIENCE_S) == (1.0, 0.9, 1800)
    assert a9.MAX_JOBS == {"b1": 1, "b2": 1, "b3": 2} and a9.MAX_JOBS_TOTAL == 4
    # every job the session may make, each at full walltime, still fits under the hard stop
    assert sum(a9.MAX_JOBS.values()) * a9.BLOCK_NH <= a9.CAP_NH


def test_tally_counts_first_to_last_active_plus_a_poll(a9):
    led = {"1": job(0, "running", 100, 1900), "2": job(0, "queued")}
    assert a9.tally(led) == pytest.approx((1800 + a9.POLL_S) / 3600)


def test_tally_counts_an_unwatched_gap_until_the_job_was_seen_gone(a9):
    # last seen running at 400, nobody looked until 4000: count to 4000, not 400 + one poll
    led = {"1": job(0, "running", 100, 400, ended=4000)}
    assert a9.tally(led) == pytest.approx((4000 - 100) / 3600)
    led = {"1": job(0, "running", 100, 400, ended=410)}   # watched: the poll allowance covers it
    assert a9.tally(led) == pytest.approx((400 + a9.POLL_S - 100) / 3600)


def test_abort_at_point_nine_not_before(a9):
    now = 10_000.0
    under = {"1": job(0, "running", 0, 0.89 * 3600 - a9.POLL_S, phase="b2")}
    at = {"1": job(0, "running", 0, 0.90 * 3600 - a9.POLL_S, phase="b2")}
    assert a9.stop_reason(under, "b2", now) is None
    assert a9.stop_reason(at, "b2", now).startswith("cap")


def test_queue_patience_thirty_minutes(a9):
    now = 100_000.0
    assert a9.stop_reason({"1": job(now - 1799, "queued")}, "b1", now) is None
    assert a9.stop_reason({"1": job(now - 1801, "queued")}, "b1", now).startswith("queue patience")
    assert a9.stop_reason({"1": job(now - 5000, "running", now - 60, now)}, "b1", now) is None


def test_block_counts(a9):
    now = 1000.0
    two_b2 = {"1": job(1, "running", 1, 2, phase="b2"), "2": job(3, "queued", phase="b2")}
    assert a9.stop_reason(two_b2, "b2", now).startswith("blocks")
    two_b3 = {"1": job(1, "running", 1, 2, phase="b3", ended=5), "2": job(6, "queued", phase="b3")}
    assert a9.stop_reason(two_b3, "b3", now) is None                     # A4's relaunch is expected
    three_b3 = {**two_b3, "3": job(7, "queued", phase="b3")}
    assert a9.stop_reason(three_b3, "b3", now).startswith("blocks")
    five = {str(i): job(1, "running", 1, 2, phase=f"x{i}", ended=3) for i in range(5)}
    assert "in the session" in a9.stop_reason(five, "b1", now)


def test_preflight_worst_case_fits_the_hard_stop(a9):
    def spent(nh):
        return {"1": job(0, "running", 0, nh * 3600 - a9.POLL_S, ended=nh * 3600 - a9.POLL_S)}

    assert a9.preflight(spent(0.5), "b3") is None                 # 0.5 + 2 x 0.25 = 1.0
    assert "worst case" in a9.preflight(spent(0.51), "b3")
    assert a9.preflight(spent(0.75), "b1") is None
    assert "worst case" in a9.preflight(spent(0.76), "b2")
    assert "still live" in a9.preflight({"1": job(0, "queued")}, "b1")


def test_fold_follows_a_job_through_queued_running_gone(a9):
    led: dict = {}
    assert a9.fold(led, {"7.pbs": {"id": "7.pbs", "status": {"state": "queued"}}}, "b1", 10) == []
    assert led["7.pbs"]["first_seen"] == 10 and "first_active" not in led["7.pbs"]
    a9.fold(led, {"7.pbs": {"id": "7.pbs", "status": {"state": "active"}}}, "b2", 30)
    assert led["7.pbs"]["phase"] == "b1" and led["7.pbs"]["first_active"] == 30
    assert a9.fold(led, {}, "b2", 50) == ["7.pbs"]
    assert led["7.pbs"]["ended_seen"] == 50 and a9.ours_live(led) == {}


def test_ours_means_not_in_the_baseline_and_not_another_queue(a9):
    base = {"5.polaris-pbs-01", "5", "6"}
    assert not a9.maybe_ours({"id": "5.polaris-pbs-01"}, base)
    assert not a9.maybe_ours({"id": "6.polaris-pbs-01"}, base)          # the baseline by short id
    assert a9.maybe_ours({"id": "8", "job_spec": {"attributes": {"queue_name": "debug"}}}, base)
    assert not a9.maybe_ours({"id": "9", "job_spec": {"attributes": {"queue_name": "prod"}}}, base)
    assert a9.maybe_ours({"id": "10"}, base)                             # no queue in the record: counted as ours


def test_enforce_cancels_everything_live_of_ours_then_aborts(a9, monkeypatch):
    cancelled = []
    monkeypatch.setattr(a9, "iri_cancel", lambda j: cancelled.append(j) or 204)
    led = {"1": job(0, "running", 0, 3600, phase="b2"), "2": job(0, "running", 0, 10, phase="b1", ended=20)}
    with pytest.raises(a9.Abort, match="cap"):
        a9.enforce(led, "b2")
    assert cancelled == ["1"]


# ---------------------------------------------------------------- the worker_init snippet

# Polaris's MEP template, as read 2026-11-30 (Batch spikes Polaris, S3b): the lines that place worker_init. The MEP
# json.dumps()es every user string before rendering (globus_compute_endpoint config/utils._sanitize_user_json).
POLARIS_TEMPLATE = """\
{%  set _default_init = "export TMPDIR=/tmp; export PATH=\\"$PATH\\":/opt/globus-compute-agent/venv-py313/bin/" -%}
engine:
  provider:
    type: PBSProProvider
{% if worker_init is defined %}
    worker_init: {{ worker_init[1:-1] }}; {{ _default_init }}
{% else %}
    worker_init: {{ _default_init }}
{% endif %}
    queue: {{ queue }}
"""
DEFAULT_INIT = 'export TMPDIR=/tmp; export PATH="$PATH":/opt/globus-compute-agent/venv-py313/bin/'


def render_worker_init(snippet: str) -> str:
    jinja2 = pytest.importorskip("jinja2")
    yaml = pytest.importorskip("yaml")
    from jinja2.sandbox import SandboxedEnvironment
    env = SandboxedEnvironment(undefined=jinja2.StrictUndefined)
    text = env.from_string(POLARIS_TEMPLATE).render(worker_init=json.dumps(snippet), queue=json.dumps("debug"))
    return yaml.safe_load(text)["engine"]["provider"]["worker_init"]


@pytest.mark.parametrize("mode", ["proxy", "direct"])
def test_snippet_is_one_line_and_ends_with_amp_colon(a9, mode):
    s = a9.steward_snippet("a9-1202-b2", COLLECTOR, a9.proxy_env(mode))
    assert "\n" not in s and s.endswith("& :") and a9.snippet_problems(s) == []
    assert ("https_proxy=http://proxy.alcf.anl.gov:3128" in s) is (mode == "proxy")
    assert "no_proxy=admin,polaris-adminvm-01,localhost,.polaris.alcf.anl.gov" in s or mode == "direct"


@pytest.mark.parametrize("mode", ["proxy", "direct"])
def test_snippet_survives_the_polaris_template_and_bash_parses_it(a9, mode):
    s = a9.steward_snippet("a9-1202-b3", COLLECTOR, a9.proxy_env(mode))
    rendered = render_worker_init(s)
    assert rendered == s + "; " + DEFAULT_INIT                       # nothing lost to JSON or YAML
    assert subprocess.run(["bash", "-n", "-c", rendered], capture_output=True).returncode == 0
    assert subprocess.run(["bash", "-n", "-c", s + "; echo next"], capture_output=True).returncode == 0


def test_the_rules_have_teeth(a9):
    # controls: what the snippet rules forbid really breaks
    assert subprocess.run(["bash", "-n", "-c", "sleep 1 &; echo next"], capture_output=True).returncode != 0
    quoted = 'echo "$HOME" & :'
    assert render_worker_init(quoted) != quoted + "; " + DEFAULT_INIT    # JSON escaping adds backslashes
    for bad in ('x "y" & :', "x: y & :", "x #y & :", "x ${y} & :", "x \\y & :", "x &", "- x & :"):
        assert a9.snippet_problems(bad), bad
    with pytest.raises(ValueError):
        a9.steward_snippet("a9 x", COLLECTOR, {})
    with pytest.raises(ValueError):
        a9.steward_snippet("a9-x", COLLECTOR, {"https_proxy": 'http://x"y'})


def test_snippet_starts_the_steward_as_a_direct_child_with_the_proxy_on_it_alone(a9, tmp_path):
    home = tmp_path / "home"
    sw = home / ".hpcb-steward"
    (sw / "venv" / "bin").mkdir(parents=True)
    (sw / "token").write_text(DUMMY)
    os.chmod(sw / "token", 0o600)
    fake = sw / "venv" / "bin" / "python"
    fake.write_text('#!/bin/sh\n{ echo "PPID=$PPID"; echo "ARGS=$*"; env; } > "$HOME/.hpcb-steward/fake.out"\n')
    fake.chmod(0o755)
    line = render_worker_init(a9.steward_snippet("a9-T-b2", COLLECTOR, a9.proxy_env("proxy")))
    script = line + '\necho "BATCH=$$"\necho "BATCH_PROXY=${https_proxy-unset}"\nwait\n'
    r = subprocess.run(["bash", "-c", script], env={"HOME": str(home), "PATH": "/usr/bin:/bin",
                                                    "PBS_JOBID": "123.test-pbs"},
                       capture_output=True, text=True, timeout=30)
    assert r.returncode == 0, r.stderr
    batch = dict(ln.split("=", 1) for ln in r.stdout.splitlines() if "=" in ln)
    out = (sw / "fake.out").read_text()
    seen = dict(ln.split("=", 1) for ln in out.splitlines() if "=" in ln)
    assert seen["PPID"] == batch["BATCH"]                  # a direct child of the batch shell (PR_SET_PDEATHSIG)
    assert batch["BATCH_PROXY"] == "unset"                 # the proxy is on the steward's command only
    assert seen["https_proxy"] == "http://proxy.alcf.anl.gov:3128"
    assert seen["HPCB_STEWARD_CRED"] == f"{home}/.hpcb-steward/token"   # a path, never a value
    assert seen["ARGS"].split()[:1] == [f"{home}/.hpcb-steward/steward.py"]
    assert f"--collector {COLLECTOR}" in seen["ARGS"] and "--ledger-id a9-T-b2" in seen["ARGS"]
    assert DUMMY not in out and DUMMY not in r.stdout + r.stderr
    assert (sw / "jobs" / "123.test-pbs" / "steward.log").exists()


# ---------------------------------------------------------------- the token: never in a shell string, a log, a payload

def all_shell_strings(a9) -> list[str]:
    run = "1202"
    snips = [a9.steward_snippet(f"a9-{run}-b2", COLLECTOR, a9.proxy_env(m)) for m in ("proxy", "direct")]
    uecs = [a9.uec_b1(run), a9.uec_b2(run, snips[0]), a9.uec_b3(run, snips[1])]
    return [a9.IDENT, a9.probe_script(), a9.GPU_TASK, a9.LOG_TAIL, a9.t1_script(run), a9.t2_script(True),
            a9.t2_script(False), *snips, *(json.dumps(u) for u in uecs)]


def test_no_shell_string_or_uec_carries_the_token(a9):
    a9.secret(DUMMY)
    for s in all_shell_strings(a9):
        assert DUMMY not in s
        assert "token" not in s or "/token" in s or "TOKEN_REMOVED" in s     # the file's path, never a value


def test_the_builders_cannot_be_handed_a_token(a9):
    for fn in (a9.steward_snippet, a9.uec, a9.uec_b1, a9.uec_b2, a9.uec_b3, a9.t1_script, a9.t2_script,
               a9.probe_script, a9.shell):
        for name, p in inspect.signature(fn).parameters.items():
            if any(w in name.lower() for w in ("token", "secret", "header", "cred", "bearer")):
                assert p.annotation == "bool", f"{fn.__name__}({name}) could carry a value"   # a flag at most


@pytest.mark.parametrize("script", ["IDENT", "probe_script", "GPU_TASK", "LOG_TAIL", "t1", "t2"])
def test_shell_tasks_survive_shellfunction_format_and_parse(a9, script):
    s = {"IDENT": a9.IDENT, "probe_script": a9.probe_script(), "GPU_TASK": a9.GPU_TASK, "LOG_TAIL": a9.LOG_TAIL,
         "t1": a9.t1_script("1202"), "t2": a9.t2_script(True)}[script]
    assert a9.esc(s).format() == s
    assert subprocess.run(["bash", "-n", "-c", s], capture_output=True).returncode == 0


def test_emit_and_write_json_scrub_the_token_and_any_bearer(a9, capsys):
    a9.secret(DUMMY)
    a9.emit("x", token=DUMMY, nested={"a": [f"Bearer {DUMMY}"]}, err=repr(RuntimeError(f"boom {DUMMY}")),
            other="{'Authorization': 'Bearer unregisteredValue123456'}", result={"stdout": DUMMY})
    a9.write_json("state.json", {"k": DUMMY})
    files = "".join(p.read_text() for p in a9.EV.iterdir())
    out = capsys.readouterr()
    for text in (files, out.out, out.err):
        assert DUMMY not in text and "unregisteredValue123456" not in text
    assert "<redacted>" in files


def test_library_logs_and_tracebacks_are_scrubbed(a9, capsys, monkeypatch):
    monkeypatch.setattr(sys, "excepthook", sys.excepthook)
    import threading
    monkeypatch.setattr(threading, "excepthook", threading.excepthook)
    root = logging.getLogger()
    saved = (root.handlers[:], root.level)
    try:
        a9.setup_logging()
        a9.secret(DUMMY)
        headers = {"Authorization": f"Bearer {DUMMY}"}
        logging.getLogger("academy.exchange").warning("request failed: headers %s", headers)
        try:
            raise RuntimeError(f"ClientResponseError(RequestInfo(headers={{'Authorization': 'Bearer {DUMMY}'}}))")
        except RuntimeError:
            sys.excepthook(*sys.exc_info())
    finally:
        root.handlers[:] = saved[0]
        root.setLevel(saved[1])
    err = capsys.readouterr().err
    assert "request failed" in err and "ClientResponseError" in err and DUMMY not in err


def test_node_fn_payload_never_carries_this_modules_secrets(a9):
    serialize = pytest.importorskip("globus_compute_sdk.serialize")
    a9.secret(DUMMY)

    def holds(blob: str) -> bool:
        """In the text, or in the base64 body (wrapped over many lines) after the strategy header line."""
        body = "".join(blob.split("\n")[1:])
        return DUMMY in blob or DUMMY.encode() in base64.b64decode(body + "=" * (-len(body) % 4))

    s = serialize.ComputeSerializer()
    assert holds(s.serialize(a9.put_token))            # the control: a module function ships the module's globals
    for fn in (a9.put_token, a9.node_setup, a9.exchange_smoke, a9.leak_scan):
        rebuilt = a9.node_fn(fn)
        assert rebuilt.__module__ == "hpcb_a9_node"
        assert set(rebuilt.__globals__) <= {"__name__", "__builtins__", fn.__name__}
        assert not holds(s.serialize(rebuilt)), fn.__name__
    again = s.deserialize(s.serialize(a9.node_fn(a9.put_token)))
    assert callable(again)


def test_put_token_writes_0600_in_0700_and_reports_no_value(a9, tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    (tmp_path / ".hpcb-steward").mkdir(mode=0o755)
    r = a9.node_fn(a9.put_token)(".hpcb-steward", DUMMY + "\n")
    assert r["ok"] and r["matches"] and r["mode"] == "0o600" and r["dir_mode"] == "0o700"
    p = tmp_path / ".hpcb-steward" / "token"
    assert stat.S_IMODE(p.stat().st_mode) == 0o600 and p.read_text() == DUMMY
    assert DUMMY not in json.dumps(r)
    assert "subprocess" not in inspect.getsource(a9.put_token) and "system(" not in inspect.getsource(a9.put_token)


def test_exchange_smoke_passes_the_token_by_file_only(a9, tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    sw = tmp_path / ".hpcb-steward"
    (sw / "venv" / "bin").mkdir(parents=True)
    (sw / "token").write_text(DUMMY)
    fake = sw / "venv" / "bin" / "python"
    fake.write_text('#!/bin/sh\n{ echo "ARGS=$*"; env; } > "$A9_BASE/smoke.out"\n'
                    't=$(cat "$A9_BASE/token")\nprintf \'{"ok": true, "echo": "%s"}\\n\' "$t"\n')
    fake.chmod(0o755)
    r = a9.node_fn(a9.exchange_smoke)(".hpcb-steward", a9.EXCHANGE_URL, a9.proxy_env("proxy"))
    seen = (sw / "smoke.out").read_text()
    assert r["ok"] is True and r["echo"] == "<redacted>"          # even an echo of the file is scrubbed
    assert DUMMY not in seen                                       # neither its argv nor its environment
    assert "https_proxy=http://proxy.alcf.anl.gov:3128" in seen and "ACADEMY_HOME=" in seen


def test_leak_scan_finds_a_planted_copy_and_reports_no_value(a9, tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("PBS_JOBID", "9.test")
    uep = tmp_path / "uep"
    uep.mkdir()
    (uep / "endpoint.log").write_text("clean\n")
    (uep / "leaky.txt").write_text(f"oops {DUMMY}\n")
    monkeypatch.setenv("PBS_O_WORKDIR", str(uep))
    sw = tmp_path / ".hpcb-steward"
    (sw / "jobs" / "9.test").mkdir(parents=True)
    (sw / "token").write_text(DUMMY)
    (sw / "jobs" / "9.test" / "steward.log").write_text(f"INFO credential (re)read\nWARN {DUMMY}\n")
    r = a9.node_fn(a9.leak_scan)(".hpcb-steward")
    assert r["ok"] and not r["clean"]
    assert any(f.endswith("leaky.txt") for f in r["found"]) and not any(f.endswith("endpoint.log") for f in r["found"])
    assert DUMMY not in json.dumps(r) and "<redacted>" in r["log_tail"]


# ---------------------------------------------------------------- the UECs

def test_uec_shapes(a9):
    s2 = a9.steward_snippet("a9-1202-b2", COLLECTOR, a9.proxy_env("proxy"))
    s3 = a9.steward_snippet("a9-1202-b3", COLLECTOR, a9.proxy_env("proxy"))
    b1, b2, b3 = a9.uec_b1("1202", "n1"), a9.uec_b2("1202", s2, "n2"), a9.uec_b3("1202", s3, "n3")
    for u in (b1, b2, b3):
        assert (u["account"], u["queue"], u["walltime"], u["nodes_per_block"]) == ("MyProject", "debug", "00:15:00", 1)
        assert (u["max_blocks"], u["min_blocks"], u["init_blocks"]) == (1, 0, 0)
        json.dumps(u)
    assert "worker_init" not in b1 and b1["max_idletime"] == 60
    assert b2["available_accelerators"] == 4 and b2["max_workers_per_node"] == 4 and b2["worker_init"] == s2
    assert b3["max_workers_per_node"] == 1 and b3["worker_init"] == s3 and "available_accelerators" not in b3
    assert b2["max_idletime"] > 300 and b3["max_idletime"] > 300   # parsl's scale-in must not beat end()
    assert len({b1["hpcb_pool"], b2["hpcb_pool"], b3["hpcb_pool"]}) == 3
    assert b1["hpcb_pool"] == "a9-1202-b1-n1"


def test_a_fresh_pool_token_per_block(a9):
    first = a9.uec_b1("1202")["hpcb_pool"]
    time.sleep(1.05)
    assert a9.uec_b1("1202")["hpcb_pool"] != first


def test_uec_refuses_to_leave_the_approved_shape(a9):
    for over in ({"walltime": "01:00:00"}, {"nodes_per_block": 2}, {"queue": "prod"}, {"account": "Other"},
                 {"max_blocks": 2}, {"min_blocks": 1}, {"init_blocks": 1}):
        with pytest.raises(ValueError):
            a9.uec("b1", "1202", **over)


# ---------------------------------------------------------------- A8's probe and the GPU pins

PROBE_OUT = """HOST=x3001c0s13b0n0
JOB=7903300.polaris-pbs-01.hsn.cm.polaris.alcf.anl.gov
DNS=104.18.1.1 exchange.academy-agents.org
PROBE exchange_direct rc=28 curl: (28) Connection timed out after 20001 milliseconds
PROBE exchange_proxy_env rc=0 404 0.004 0.120 0.130
PROBE pypi_direct rc=7 curl: (7) Failed to connect
PROBE pypi_proxy_env rc=0 200 0.003 0.050 0.200
TCP_DIRECT=fail
"""


def test_probe_parsing_and_the_egress_decision(a9):
    p = a9.parse_probe(PROBE_OUT)
    assert p["probes"]["exchange_proxy_env"] == {"rc": 0, "http": "404", "connect_s": "0.004", "tls_s": "0.120",
                                                 "total_s": "0.130"}
    assert p["probes"]["exchange_direct"]["rc"] == 28 and p["tcp_direct"] == "fail"
    assert a9.egress_mode(p, "exchange") == "proxy" and a9.egress_mode(p, "pypi") == "proxy"
    direct = a9.parse_probe(PROBE_OUT.replace("exchange_direct rc=28 curl: (28) Connection timed out after 20001 "
                                              "milliseconds", "exchange_direct rc=0 404 0.01 0.1 0.1"))
    assert a9.egress_mode(direct, "exchange") == "direct"
    assert a9.egress_mode(a9.parse_probe(PROBE_OUT.replace("rc=0", "rc=7")), "exchange") == "none"
    assert a9.proxy_env("direct") == {} and set(a9.proxy_env("proxy")) == {"https_proxy", "http_proxy", "no_proxy"}


def test_gpu_pins(a9):
    assert a9.pinned({"gpu0": "0", "gpu1": "1", "gpu2": "2", "gpu3": "3"})
    assert not a9.pinned({"gpu0": "0", "gpu1": "0", "gpu2": "2", "gpu3": "3"})
    assert not a9.pinned({"gpu0": "unset", "gpu1": "1", "gpu2": "2", "gpu3": "3"})
    assert a9.parse_kv("CVD=2\nRANK=2\nPROBE x rc=0\n") == {"cvd": "2", "rank": "2"}
