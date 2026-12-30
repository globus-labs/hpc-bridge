"""The swarm review of 2026-12-20 (RV1, on bfab500a): a scheduler read that cannot be read is never "the job is gone",
and a qdel the scheduler did not take is never "the stop was done" — each written failing first, against bfab500a.

What it pins:
- C1: the swarm's listing (`swarm_sched._listing_cmd`) keeps the scheduler's own words (`2>&1`) and its exit. A listing
  the scheduler refused is read as "gone" only when its words say it does not know the job (PBS `Unknown Job Id`,
  Slurm `Invalid job id specified`); any other refusal (its server unreachable, a timeout) is not read. It had closed
  an open swarm whose job ran on — envelope closed, renewals stopped, the job billing to its dead-man time — and an
  abort during the outage had answered "down … Nothing of it bills".
- C2: a qdel (scancel) counts as sent only once the scheduler took it: its own exit 0 (`HPCB_QDEL_RC=`), or the
  listing after it shows the job ending or gone. A qdel that ran but failed stays owed (`qdel_due`), so the loop, the
  next cancel and the user's `hpc-bridge close` send it again; before, it was marked sent and never sent again.
- C3: a swarm's terms count in Jobs mode's unit (`sched_jobs.spec_of`'s), never the allocation listing's label (Anvil's
  "SU") on a figure in billing units: HPC_BRIDGE_ENVELOPE_MAX had refused every swarm, or every submit_job, on Anvil.

The outage is a wrapper script in the test's tmp `stubs/` dir, ahead of the fake scheduler on the login PATH (or of
FakeSched's own bin), never a link to a real binary. All data synthetic: the fake PBS of `tests/swarm_world.py`, job
ids of the fake schedulers, made-up agent ids.
"""
from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from tests.fake_sched import FakeSched
from tests.swarm_world import BASH, pbs_world, swarm_job
from tests.test_swarm_phase2 import COORD, _fake_globus, _ledger
from tests.test_swarm_phase3 import _as, _assign, _running
from tests.test_swarm_phase3 import pytestmark as _phase3_marks

pytestmark = _phase3_marks


@pytest.fixture(autouse=True)
def _no_qdel_words_between_tests(monkeypatch):
    """`swarm_sched.QDEL_SAID` is process-local: every test's "server" starts with none (review round 3 of the PR).
    (`raising=False`: the same file runs red on a build without it.)"""
    from hpc_bridge import swarm_sched

    monkeypatch.setattr(swarm_sched, "QDEL_SAID", {}, raising=False)


PBS_DOWN = "cannot connect to server pbsserver (errno=15010)"
SLURM_DOWN = "slurm_load_jobs error: Unable to contact slurm controller (connect failure)"


def _wrap(stubs: Path, real_bin: Path, flag: Path, name: str, *, words: str, rc: int = 1) -> None:
    """`name` fails as the scheduler does (its `words` on stderr, exit `rc`) while `flag` exists; otherwise it runs the
    fake scheduler's own. A wrapper script, never a link to a real binary."""
    p = stubs / name
    p.write_text("#!/bin/sh\n"
                 f'if [ -f "{flag}" ]; then echo "{words}" >&2; exit {rc}; fi\n'
                 f'exec "{real_bin / name}" "$@"\n')
    p.chmod(0o755)


def _outage(w, *names: str, words: str = "") -> Path:
    """PBS's server cannot be reached for `names` (qstat, qdel) while the returned flag file exists."""
    flag = w.tmp / "pbs_down"
    for name in names:
        _wrap(w.stubs, w.sched.bin, flag, name, words=words or f"{name}: {PBS_DOWN}")
    return flag


# ---- C1: a failed listing is not read --------------------------------------------------------------------------------

@pytest.mark.parametrize("sched, rc, words, gone", [
    ("pbs", 1, f"qstat: {PBS_DOWN}", False),                         # PBS's server unreachable
    ("pbs", 2, "qstat: Server busy", False),
    ("pbs", 153, "qstat: Unknown Job Id 1001.pbsserver", True),      # purged from its history: gone
    ("slurm", 1, SLURM_DOWN, False),                                 # slurmctld does not answer
    ("slurm", 1, "squeue: error: Socket timed out on send/recv operation", False),
    ("slurm", 1, "slurm_load_jobs error: Invalid job id specified", True),   # purged from its memory: gone
    ("slurm", 1, "", False),                                         # nothing said at all
])
def test_a_refused_listing_is_gone_only_when_the_scheduler_does_not_know_the_job(sched, rc, words, gone):
    from hpc_bridge import swarm_sched

    out = f"HPCB_QSTAT_BEGIN\n{words}\nHPCB_QSTAT_END {rc}\n" + (f"HPCB_QSTAT_RC={rc}\n" if sched == "pbs" else "")
    got = swarm_sched._parse_listing(sched, out)
    assert (got == {}) if gone else (got is None), got


def test_a_word_on_stderr_beside_qstats_json_still_reads():
    from hpc_bridge import swarm_sched

    out = ('HPCB_QSTAT_BEGIN\n{"Jobs":{"1001.pbsserver":{"job_state":"R"}}}\nqstat: a warning of the site\n'
           "HPCB_QSTAT_END 0\nHPCB_QSTAT_RC=0\n")
    assert swarm_sched._parse_listing("pbs", out)["1001"].state == "R"


def _slurm(tmp_path: Path, name: str, words: str) -> tuple[str, dict[str, str]]:
    """A RUNNING job on the fake Slurm, and the login PATH with `name` failing as slurmctld does (`words` on stderr,
    exit 1)."""
    sched = FakeSched(tmp_path / "sched", scheduler="slurm", user="u")
    jid = sched.add_job(state="RUNNING", start_time=1.0)
    stubs, flag = tmp_path / "stubs", tmp_path / "slurm_down"
    stubs.mkdir()
    _wrap(stubs, sched.bin, flag, name, words=words)
    flag.write_text("")
    env = {**os.environ, **sched.env()}
    env["PATH"] = f"{stubs}:{env['PATH']}"
    return jid, env


def _run(cmd: str, env: dict[str, str]) -> str:
    return subprocess.run([BASH, "-c", cmd], capture_output=True, text=True, env=env, timeout=60).stdout


@pytest.mark.parametrize("words, read", [
    (SLURM_DOWN, None),                                                       # not read
    ("slurm_load_jobs error: Invalid job id specified", {}),                  # gone
])
def test_the_slurm_listing_keeps_squeues_words_so_an_outage_is_not_a_purge(tmp_path, words, read):
    """The listing command itself (`2>&1`): squeue's words reach the parser through bash."""
    from hpc_bridge import swarm_sched

    jid, env = _slurm(tmp_path, "squeue", words)
    assert swarm_sched._parse_listing("slurm", _run(swarm_sched._listing_cmd("slurm", [jid]), env)) == read


async def test_a_failed_squeue_is_not_read_as_the_job_gone(monkeypatch):
    """Slurm: `squeue -j <id>` that cannot reach slurmctld exits 1 — on bfab500a with nothing kept but the exit, which
    was never read: it read GONE, and the swarm was closed."""
    from hpc_bridge import swarm_sched

    async def failed(app, cmd, row=None):
        return f"HPCB_QSTAT_BEGIN\n{SLURM_DOWN}\nHPCB_QSTAT_END 1\n"

    monkeypatch.setattr(swarm_sched, "_login_run", failed)
    monkeypatch.setattr(swarm_sched, "_led", lambda app: SimpleNamespace())
    assert await swarm_sched._read_job(SimpleNamespace(), "slurm", "4242") is None


async def test_one_failed_qstat_does_not_close_an_open_swarm_whose_job_still_runs(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid = out.swarm.swarm_id
    await _assign(w, sid, "w1")
    flag = _outage(w, "qstat")
    flag.write_text("")                       # one look while PBS's server does not answer
    w.clock.advance(60)
    await swarm_nodes.tick(w.app)
    flag.unlink()
    assert swarm_job(w)["state"] == "RUNNING"            # the job runs on, billing
    led = _ledger()
    row = led.swarm(sid)
    assert row["state"] == "open", (row["state"], row["close_reason"])
    assert led.envelope(row["envelope_id"])["state"] == "open"
    assert not any(n.get("state") == "ended" for n in led.swarm_slices(sid)), led.swarm_slices(sid)
    w.clock.advance(60)
    await swarm_nodes.tick(w.app)                         # PBS answers again: still open, the job still its own
    assert _ledger().swarm(sid)["state"] == "open"


async def test_a_job_pbs_no_longer_knows_still_closes_its_swarm(tmp_path, monkeypatch):
    """The other side of C1: PBS's own word that it does not know the job (purged from its history) is the job gone."""
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid, native = out.swarm.swarm_id, out.job.native_id
    flag = w.tmp / "purged"
    _wrap(w.stubs, w.sched.bin, flag, "qstat", words=f"qstat: Unknown Job Id {native}", rc=153)
    flag.write_text("")
    w.clock.advance(60)
    await swarm_nodes.tick(w.app)
    row = _ledger().swarm(sid)
    assert row["state"] == "closed" and row["close_reason"] == "its job ended", row


async def test_an_abort_during_a_pbs_outage_never_says_down(tmp_path, monkeypatch):
    """PBS's server down: the qdel and the listing both fail. The answer says the qdel failed and is sent again — never
    "down … Nothing of it bills" — and once PBS answers, the loop's next look sends it."""
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid, native = out.swarm.swarm_id, out.job.native_id
    flag = _outage(w, "qstat", "qdel")
    flag.write_text("")
    got = await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    assert swarm_job(w)["state"] == "RUNNING"            # nothing ended it
    assert got.status == "draining", got.notice
    assert f"`qdel {native}` failed (qdel: {PBS_DOWN})" in got.notice and "sends it again" in got.notice, got.notice
    assert "Nothing of it bills" not in got.notice and "sent," not in got.notice, got.notice
    assert _ledger().swarm_jobs(sid)[0]["stop"] == "qdel_due"
    flag.unlink()
    w.clock.advance(60)
    await swarm_nodes.tick(w.app)                         # the loop sends it again
    assert w.sched.calls("qdel") == [["qdel", native]]
    assert swarm_job(w)["state"] != "RUNNING"


# ---- C1, the sweeper's listing: a failed read is never "no job of its name" ------------------------------------------

@pytest.mark.parametrize("sched, out", [
    ("pbs", "HPCB_NAMES_BEGIN\nHPCB_NAMES_END 1\n"),            # qselect: its server unreachable
    ("slurm", "HPCB_NAMES_BEGIN\n\nHPCB_NAMES_END 1\n"),        # squeue: slurmctld does not answer
])
def test_a_refused_lookup_by_name_is_not_read(sched, out):
    from hpc_bridge import swarm_sched

    assert swarm_sched._parse_named(sched, out) is None


def test_the_slurm_lookup_by_name_carries_squeues_exit(tmp_path):
    from hpc_bridge import swarm_sched

    _jid, env = _slurm(tmp_path, "squeue", SLURM_DOWN)
    assert swarm_sched._parse_named("slurm", _run(swarm_sched._named_cmd("slurm"), env)) is None


def test_the_sweepers_pbs_read_survives_another_job_finishing_between_qselect_and_qstat(tmp_path):
    """Review round 1 of the PR (R2, a regression it had made): one of the user's OTHER jobs finishes between the
    qselect and the qstat. PBS's `qstat -f` (no -x) of several ids then prints the others' JSON, says "Job has finished,
    use -x or -H …" for that one and exits non-zero — the whole look had been dropped, the swarm's own live job in it.
    With `-x` (as `meter.pbs_cmd`) the finished job is listed (F) and the read stands. Emulation: qselect lists the
    finished job too (it was live when qselect ran); qstat without -x answers for it as PBS does."""
    from hpc_bridge import swarm_sched

    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u")
    jid = sched.add_job(state="RUNNING", start_time=1.0, name="hpcb-swm-0123456789ab")
    other = sched.add_job(state="COMPLETED", start_time=1.0, name="short")    # just finished
    stubs = tmp_path / "stubs"
    stubs.mkdir()
    (stubs / "qselect").write_text("#!/bin/sh\n"
                                   f'"{sched.bin / "qselect"}" "$@"; rc=$?\n'
                                   f'echo "{other}.pbsserver"\n'
                                   "exit $rc\n")
    (stubs / "qstat").write_text("#!/bin/sh\n"
                                 f'case " $* " in *" -x "*) exec "{sched.bin / "qstat"}" "$@";; esac\n'
                                 f'"{sched.bin / "qstat"}" "$@"\n'
                                 f'echo "qstat: {other}.pbsserver Job has finished, use -x or -H to obtain historical '
                                 'job information" >&2; exit 35\n')
    for n in ("qselect", "qstat"):
        (stubs / n).chmod(0o755)
    env = {**os.environ, **sched.env()}
    env["PATH"] = f"{stubs}:{env['PATH']}"
    out = _run(swarm_sched._named_cmd("pbs"), env)
    got = swarm_sched._parse_named("pbs", out)
    assert got is not None and got.get(f"{jid}.pbsserver") == ("hpcb-swm-0123456789ab", "R"), (got, out)


async def test_the_sweeper_never_closes_an_undecided_submit_on_a_failed_listing(tmp_path, monkeypatch):
    """A swarm whose qsub landed but never answered (its receipt lost) reaches its deadline undecided while PBS's
    qselect fails: the sweeper's listing is not read, so nothing is decided — on bfab500a it read "no job of its name"
    and closed the swarm saying none ever appeared, its job unrecorded. Once PBS answers, the job is found by its name
    and ended by its id."""
    from hpc_bridge import swarm_nodes, swarm_sched
    from tests.test_swarm_phase2 import _user_confirms
    from tests.test_swarm_phase3 import _ask, _clocked

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    w.sched.knob(no_receipt=True, qselect_fail=True)
    await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert _ledger().swarm(sid)["job_id"] == "submitting"
    native = swarm_job(w)["id"]                                               # the qsub DID land
    w.clock.t = swarm_sched.deadline_of(_ledger(), _ledger().swarm(sid)) + 1
    await swarm_nodes.tick(w.app)
    await swarm_nodes.tick(w.app)
    row = _ledger().swarm(sid)
    assert row["state"] == "closing" and "no job" not in (row["close_reason"] or ""), row
    w.sched.knob(qselect_fail=False)
    await swarm_nodes.tick(w.app)
    assert [c[1].split(".")[0] for c in w.sched.calls("qdel")] == [str(native)]
    assert _ledger().job(_ledger().swarm(sid)["job_id"])["native_id"].split(".")[0] == str(native)


# ---- C2: a qdel the scheduler did not take is sent again -------------------------------------------------------------

async def test_a_qdel_that_failed_is_sent_again_by_the_loop(tmp_path, monkeypatch):
    """The qdel ran but PBS refused it for the moment; the listing after it came back and lists the job running. The
    stop stays owed, the answer says the qdel failed (never "sent"), and the loop's next look sends it again."""
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid, native = out.swarm.swarm_id, out.job.native_id
    flag = _outage(w, "qdel", words="qdel: Server busy")
    flag.write_text("")                       # only the qdel fails, once
    first = await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    assert first.status == "draining", first.notice
    assert f"`qdel {native}` failed (qdel: Server busy); hpc-bridge sends it again" in first.notice, first.notice
    assert _ledger().swarm_jobs(sid)[0]["stop"] == "qdel_due"                         # owed again
    flag.unlink()                             # PBS answers again
    w.clock.advance(60)
    await swarm_nodes.tick(w.app)
    assert w.sched.calls("qdel") == [["qdel", native]]                        # the loop sent it (the first never got in)
    assert swarm_job(w)["state"] != "RUNNING"
    assert _ledger().swarm_jobs(sid)[0]["stop"] == "qdel_sent" or _ledger().swarm(sid)["state"] == "closed"


async def test_a_qdel_that_failed_is_sent_again_by_the_next_cancel(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid, native = out.swarm.swarm_id, out.job.native_id
    flag = _outage(w, "qdel", words="qdel: Server busy")
    flag.write_text("")
    await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    flag.unlink()
    again = await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    assert w.sched.calls("qdel") == [["qdel", native]], (again.notice, w.sched.calls("qdel"))
    assert swarm_job(w)["state"] != "RUNNING"
    assert "failed" not in again.notice, again.notice


async def test_the_users_close_after_a_failed_qdel_says_so_and_the_loop_sends_it(tmp_path, monkeypatch):
    from hpc_bridge import confirm, swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid, native = out.swarm.swarm_id, out.job.native_id
    flag = _outage(w, "qdel", words="qdel: Server busy")
    flag.write_text("")
    said: list[str] = []
    ok = confirm.close(sid, say=said.append, run_login=lambda cmd: w.login.submit(cmd).result().stdout)
    text = "\n".join(said)
    assert ok is False and f"`qdel {native}` failed (qdel: Server busy)" in text, text
    assert f"End its job yourself on the facility: qdel {native}" in text and "Sent" not in text, text
    assert _ledger().swarm_jobs(sid)[0]["stop"] == "qdel_due"
    flag.unlink()
    w.clock.advance(60)
    await swarm_nodes.tick(w.app)                         # "Otherwise hpc-bridge sends it on its next look": it does
    assert w.sched.calls("qdel") == [["qdel", native]]
    assert swarm_job(w)["state"] != "RUNNING"


async def test_a_refused_qdel_of_a_job_already_ending_is_not_sent_again(tmp_path, monkeypatch):
    """The scheduler took an earlier end (PBS lists the job E, exiting) and refuses the qdel for that state: the listing
    shows it on its way out, so the stop counts as done — no qdel sent again on every look."""
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid, native = out.swarm.swarm_id, out.job.native_id
    w.sched.knob(cancel_lag=1000)                         # once qdel'd, PBS lists it E (exiting) a long while
    p = w.stubs / "qdel"                                  # the qdel lands, then says what PBS says of an exiting job
    p.write_text("#!/bin/sh\n"
                 f'"{w.sched.bin / "qdel"}" "$@"\n'
                 'echo "qdel: Request invalid for state of job $1" >&2; exit 168\n')
    p.chmod(0o755)
    first = await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    assert _ledger().swarm_jobs(sid)[0]["stop"] == "qdel_sent", first.notice
    assert f"`qdel {native}` sent" in first.notice, first.notice
    w.clock.advance(60)
    await swarm_nodes.tick(w.app)
    assert w.sched.calls("qdel") == [["qdel", native]]    # never sent again


async def test_a_stop_whose_qdel_failed_never_says_the_swarm_ended(tmp_path, monkeypatch):
    """Review round 1 of the PR (R1, on main): `stop_endpoint(swarms="cancel")` dropped end_job's words and said
    "Swarm(s) … ended (qdel of the job)" for a qdel PBS refused, the job still RUNNING. It names the swarm as not ended,
    with the qdel still owed and the qdel to run."""
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid, native = out.swarm.swarm_id, out.job.native_id
    _outage(w, "qdel", words="qdel: Server busy").write_text("")
    st = await _as(w.app, COORD, "stop_endpoint", swarms="cancel")
    assert swarm_job(w)["state"] == "RUNNING"                   # nothing ended it
    assert _ledger().swarm_jobs(sid)[0]["stop"] == "qdel_due"
    notice = st.notice or ""
    assert "ended (qdel of the job)" not in notice and st.status != "down", (st.status, notice)
    # in the scheduler's own words (round 2 of the PR's review: end_job's line carried into the stop's answer)
    assert f"Not ended: swarm {sid} — `qdel {native}` failed (qdel: Server busy), so its job can still bill" in notice
    assert f"run `qdel {native}` on the facility" in notice, notice


async def test_a_teardown_whose_qdel_failed_never_says_the_swarm_ended(tmp_path, monkeypatch):
    from hpc_bridge import server, swarm_sched
    from hpc_bridge.models import EndpointStatus

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid, native = out.swarm.swarm_id, out.job.native_id
    monkeypatch.setattr(swarm_sched, "GONE_WAIT_S", 0.3)
    monkeypatch.setattr(swarm_sched, "GONE_POLL_S", 0.01)
    _outage(w, "qdel", words="qdel: Server busy").write_text("")   # refused on every try of the teardown's wait

    async def delete(app, jobs=None, campaigns=None, **kw):
        return EndpointStatus(status="down", block_state="cold", endpoint_id=None)

    monkeypatch.setattr("hpc_bridge.stopping._teardown_endpoint_rest", delete)
    st = await server._teardown_endpoint(w.app, swarms="cancel")
    assert swarm_job(w)["state"] == "RUNNING"
    notice = st.notice or ""
    assert "ended (qdel of the job)" not in notice and st.status != "down", (st.status, notice)
    assert f"Not ended: swarm {sid} — `qdel {native}` failed (qdel: Server busy)" in notice, notice


def test_a_stop_with_no_word_of_the_qdel_says_it_was_not_taken(monkeypatch):
    """Where this process has no word of the qdel's last try (another server's look left it owed): the plain words."""
    from hpc_bridge import server, swarm_sched

    monkeypatch.setattr(swarm_sched, "_terms", lambda row: SimpleNamespace(scheduler="pbs"))
    words = server._qdel_owed({"id": "swm-0000000000aa"}, {"id": "job-0000000000aa", "native_id": "1001.pbsserver"})
    assert words.startswith("Not ended: swarm swm-0000000000aa — `qdel 1001.pbsserver` was not taken by the scheduler "
                            "(it failed, or no answer of it came back), so its job can still bill."), words


async def test_a_stop_of_a_swarm_whose_submit_is_undecided_names_its_job_by_name(tmp_path, monkeypatch):
    """Review round 2 of the PR (N1): a swarm whose qsub landed but never answered (`job_id` "submitting") has no id to
    qdel. Its stop had said "`qdel <its job id>` was not taken … run `qdel <its job id>`", with nothing sent; it says
    the submit is undecided, that hpc-bridge ends a job of its name by its id, and how to look that name up."""
    from tests.test_swarm_phase2 import _user_confirms
    from tests.test_swarm_phase3 import _ask, _clocked

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    w.sched.knob(no_receipt=True, qselect_fail=True)
    await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert _ledger().swarm(sid)["job_id"] == "submitting"
    st = await _as(w.app, COORD, "stop_endpoint", swarms="cancel")
    notice = st.notice or ""
    assert w.sched.calls("qdel") == []                       # nothing was sent: there is no id
    assert st.status != "down" and "ended (qdel of the job)" not in notice, (st.status, notice)
    assert "was not taken" not in notice and "<its" not in notice, notice
    assert f"Not ended: swarm {sid} — its submit is not decided yet (no job id has come back from its qsub" in notice
    assert f"or looks for a job named `hpcb-{sid}`, on each look and ends it by its id" in notice, notice
    assert f"(`qselect -N hpcb-{sid}`) and `qdel` what it lists" in notice, notice


def test_a_qdel_taken_with_its_listing_unread_counts_as_sent():
    """Its own exit 0 is the scheduler taking it, whatever the listing after it said."""
    from hpc_bridge import swarm_sched

    assert swarm_sched._qdel_answer("HPCB_QDEL_BEGIN\nHPCB_QDEL_RC=0\nHPCB_QSTAT_BEGIN\nHPCB_QSTAT_END 1\n") == (0, "")
    assert swarm_sched._qdel_answer("HPCB_QDEL_BEGIN\nscancel: error: Kill job error on job id 7: Unable to contact "
                                    "slurm controller (connect failure)\nHPCB_QDEL_RC=1\n")[0] == 1
    assert swarm_sched._qdel_answer("") == (None, "")                       # no evidence it ran
    words = swarm_sched.end_words("qdel", "7", True, None, "HPCB_QDEL_BEGIN\nHPCB_QDEL_RC=0\n", owed=False)
    assert words.startswith("`qdel 7` sent") and "could not be read" in words, words


async def test_a_stop_of_a_swarm_whose_qsub_is_still_on_its_way_never_says_its_answer_was_lost(tmp_path, monkeypatch):
    """Review round 3 of the PR (S2): `job_id` "submitting" is also a qsub whose task Globus Compute still holds (its
    rate limit, live on Aurora): nothing was lost. The stop says the submit is not decided yet; once the task answers,
    the loop decides it from the qsub's own receipt and ends the job by its id."""
    from hpc_bridge import swarm_nodes
    from tests.test_swarm_phase3 import _clocked
    from tests.test_swarm_phase3_r5 import _collect_held

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    sid, late = await _collect_held(w, g)
    row = _ledger().swarm(sid)
    assert row["job_id"] == "submitting" and row["submit_task"], row      # its qsub's task: still running
    st = await _as(w.app, COORD, "stop_endpoint", swarms="cancel")
    notice = st.notice or ""
    assert w.sched.calls("qdel") == [] and st.status != "down", (st.status, notice)
    assert "answer was lost" not in notice, notice
    assert "not decided yet (no job id has come back from its qsub: still on its way, or lost)" in notice, notice
    late[0].release()
    await swarm_nodes.tick(w.app)
    assert len(w.sched.calls("qdel")) == 1                    # decided from its own receipt, ended by its id


async def test_a_teardown_whose_tries_never_reach_the_login_node_quotes_no_earlier_words(tmp_path, monkeypatch):
    """Review round 3 of the PR (S1): the abort met "qdel: Server busy"; later every try of a teardown's wait fails
    before the login node answers. Its answer had quoted the abort's words as the qdel's state now — each try clears
    them as it starts, so the plain words are said."""
    from hpc_bridge import server, swarm_sched
    from hpc_bridge.models import EndpointStatus

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid, native = out.swarm.swarm_id, out.job.native_id
    _outage(w, "qdel", words="qdel: Server busy").write_text("")
    first = await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    assert "failed (qdel: Server busy)" in (first.notice or ""), first.notice
    monkeypatch.setattr(swarm_sched, "GONE_WAIT_S", 0.3)
    monkeypatch.setattr(swarm_sched, "GONE_POLL_S", 0.01)
    tries: list[str] = []

    async def unreachable(app, cmd, row=None):
        tries.append(cmd)
        raise RuntimeError("the login task failed: endpoint not answering")

    monkeypatch.setattr(swarm_sched, "_login_run", unreachable)

    async def delete(app, jobs=None, campaigns=None, **kw):
        return EndpointStatus(status="down", block_state="cold", endpoint_id=None)

    monkeypatch.setattr("hpc_bridge.stopping._teardown_endpoint_rest", delete)
    st = await server._teardown_endpoint(w.app, swarms="cancel")
    notice = st.notice or ""
    assert tries and _ledger().swarm_jobs(sid)[0]["stop"] == "qdel_due"
    assert "Server busy" not in notice, notice
    assert f"Not ended: swarm {sid} — `qdel {native}` was not taken by the scheduler" in notice, notice


async def test_a_stop_on_a_mix_of_swarms_names_each_as_it_is(tmp_path, monkeypatch):
    """Review round 3 of the PR: one answer for A ended (closed), B's qdel taken but still listed, C's qdel refused
    (this process has its words), D's qdel owed with no word of it here, E's submit not decided yet."""
    from hpc_bridge import ledger_session, server, swarm_sched
    from hpc_bridge.ledger import Owner
    from hpc_bridge.models import EndpointStatus

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid, native = out.swarm.swarm_id, out.job.native_id
    _outage(w, "qdel", words="qdel: Server busy").write_text("")
    await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    led = ledger_session.ledger_of(w.app)
    real, job = led.swarm(sid), led.swarm_jobs(sid)[0]
    assert job["stop"] == "qdel_due" and swarm_sched.QDEL_SAID.get(job["id"]), job

    def another(x: str, state: str, stop: str, *, submitted: bool = True) -> dict:
        its = f"swm-{x * 12}"
        led.ask_swarm(its, facility=real["facility"], endpoint_id=real["endpoint_id"], root_id=None, coordinator=x,
                      identity="i", terms=json.loads(real["terms"]), digest=x, owner=Owner.here())
        env, jid = f"env-{x * 12}", f"job-{x * 12}"
        led.add_envelope(env, facility=real["facility"], account=None, unit="node-hours", cap=100.0, deadline=4e9,
                         approved_by=its, owner=Owner.here())
        led.reserve_job(env, jid, session=its, worst_case=1.0, source="swarm", walltime_s=60.0)
        led.update_job(jid, stop=stop, **({"native_id": native, "state": "queued"} if submitted else {}))
        led.update_swarm(its, state=state, envelope_id=env, job_id=jid if submitted else "submitting")
        return led.swarm(its)

    a, b = another("a", "closed", "qdel_sent"), another("b", "closing", "qdel_sent")
    d, e = another("d", "closing", "qdel_due"), another("e", "closing", "qdel_due", submitted=False)
    st = server._after_swarms(w.app, EndpointStatus(status="down", block_state="cold"), [], [a, b, real, d, e])
    notice = st.notice or ""
    assert st.status == "draining", st.status
    head = notice.partition("Not ended")[0]
    assert head == ("Swarm(s) swm-aaaaaaaaaaaa, swm-bbbbbbbbbbbb ended (qdel of the job); still listed, or not read "
                    "yet: swm-bbbbbbbbbbbb — call again to confirm. "), head
    assert f"Not ended: swarm {sid} — `qdel {native}` failed (qdel: Server busy), so its job can still bill." in notice
    assert (f"Not ended: swarm swm-dddddddddddd — `qdel {native}` was not taken by the scheduler (it failed, or no "
            "answer of it came back), so its job can still bill.") in notice, notice
    assert "Not ended: swarm swm-eeeeeeeeeeee — its submit is not decided yet" in notice, notice
    assert notice.count("Not ended:") == 3 and "sends it again" not in notice, notice


def test_a_qdel_that_could_not_be_sent_is_sent_not_sent_again():
    """Review round 3 of the PR: "could not be sent yet" is followed by "sends it on its next look", never "again"."""
    from hpc_bridge import swarm_sched

    words = swarm_sched.end_words("qdel", "7", True, None, "", owed=True)
    assert words == "`qdel 7` could not be sent yet (the login node gave no answer); hpc-bridge sends it on its next look"
    ran = swarm_sched.end_words("qdel", "7", True, False, "HPCB_QDEL_BEGIN\nqdel: Server busy\nHPCB_QDEL_RC=15\n",
                                owed=True)
    assert ran == "`qdel 7` failed (qdel: Server busy); hpc-bridge sends it again on its next look", ran


def test_a_qdel_answer_keeps_the_schedulers_words_beside_a_wrappers_lines():
    """Review round 2 of the PR: every line between the markers, joined (the last 200 characters) — a site wrapper's
    line after PBS's error never hides the error."""
    from hpc_bridge import swarm_sched

    out = "HPCB_QDEL_BEGIN\nsite: qdel wrapper v2\nqdel: Server busy\nsite: retry later\nHPCB_QDEL_RC=15\n"
    assert swarm_sched._qdel_answer(out) == (15, "site: qdel wrapper v2; qdel: Server busy; site: retry later")
    assert len(swarm_sched._qdel_answer("HPCB_QDEL_BEGIN\n" + "x" * 500 + "\nHPCB_QDEL_RC=1\n")[1]) == 200


def test_a_qdel_that_fails_silently_quotes_nothing_printed_before_it():
    """Review round 1 of the PR: only the qdel's own words are quoted — never a line the login session printed first."""
    from hpc_bridge import swarm_sched

    out = "a line the login session printed\nHPCB_QDEL_BEGIN\nHPCB_QDEL_RC=2\nHPCB_QSTAT_BEGIN\n"
    assert swarm_sched._qdel_answer(out) == (2, "")
    assert swarm_sched.qdel_failed("qdel", "7", out) == "`qdel 7` failed (exit 2)"


def test_the_scancel_line_carries_its_own_exit(tmp_path):
    """Slurm: the end's command keeps scancel's exit and words (`_end_cmd`), so a refusal is never read as taken."""
    from hpc_bridge import swarm_sched

    words = "scancel: error: Kill job error on job id 1001: Unable to contact slurm controller (connect failure)"
    jid, env = _slurm(tmp_path, "scancel", words)
    out = _run(swarm_sched._end_cmd("slurm", jid, qdel=True), env)
    assert swarm_sched._qdel_answer(out) == (1, words), out
    assert swarm_sched._parse_listing("slurm", out)[jid].state == "RUNNING"
    assert swarm_sched.qdel_failed("scancel", jid, out) == f"`scancel {jid}` failed ({words})"


# ---- C3: one unit for one figure -------------------------------------------------------------------------------------

def test_a_swarm_counts_the_unit_jobs_mode_counts_for_the_same_figure(tmp_path, monkeypatch):
    """Anvil after connect_facility: its allocation listing sets app.charge_unit "SU". The swarm's figure is
    `sched_jobs.spec_of`'s (billing units), labelled as Jobs mode labels it, so a bare-number HPC_BRIDGE_ENVELOPE_MAX (billing
    units) holds both — on bfab500a the swarm said "SU" and the ceiling refused it (two units never add)."""
    from hpc_bridge import sched_channel, sched_jobs, swarm, swarm_sched
    from tests.test_campaign_phase3a import _world as slurm_world

    w = slurm_world(tmp_path)
    w.app.charge_unit = "SU"
    spec = sched_jobs.spec_of(w.app, command="true", session_id="default", account=None, partition=None, nodes=1,
                              cores=None, memory_gb=None, gpus=None, whole_node=True, walltime="01:00:00", array=None,
                              depends_on=None)
    terms = swarm.terms_for(w.app, agents=1, walltime="01:00:00", coordinator="c")
    assert terms.worst_case == pytest.approx(sched_channel._up(spec.per_task))      # the same figure…
    assert terms.unit == spec.unit == sched_channel.UNIT, (terms.unit, spec.unit)    # …in the same unit
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "1000000")                # a bare number: billing units
    assert swarm_sched.ceiling_refusal(w.app, terms) is None


# ---- the PR's review round 4, wording (W1, W2; folded in by the train) -----------------------------------------------

def test_an_undecided_slurm_submit_is_worded_in_slurms_own_commands():
    """W1: a Slurm swarm whose submit is not decided yet names sbatch and scancel, never PBS's qsub, qdel or qselect."""
    from hpc_bridge import server
    from hpc_bridge.models import SwarmTerms

    terms = SwarmTerms(scheduler="slurm", agents=1, jobs=1, nodes_per_job=1, walltime="00:10:00", request="sbatch",
                       hours_per_agent=0.2, deadline_hours=1.0, cap=1.0, rate=1.0, worst_case=1.0)
    row = {"id": "swm-00000000abcd", "terms": terms.model_dump_json(), "job_id": "submitting"}
    words = server._submit_undecided(row, f"hpcb-{row['id']}")
    assert "no job id has come back from its sbatch" in words and "reads its sbatch's answer" in words, words
    assert "no scancel can be sent without its id" in words, words
    assert "`squeue -h -n hpcb-swm-00000000abcd -o %i`" in words and "`scancel` what it lists" in words, words
    assert not any(w in words for w in ("qsub", "qdel", "qselect")), words


@pytest.mark.slow
async def test_a_stop_whose_qdel_was_taken_with_its_listing_unread_never_says_still_listed(tmp_path, monkeypatch):
    """W2: the qdel exits 0 (taken), then the listing after it fails (qstat's server busy). The stop counts the qdel as
    sent and says the job may be still listed or not read yet — never "still listed", a listing it did not read."""
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid = out.swarm.swarm_id
    _outage(w, "qstat", words="qstat: Server busy").write_text("")
    st = await _as(w.app, COORD, "stop_endpoint", swarms="cancel")
    notice = st.notice or ""
    row, job = _ledger().swarm(sid), _ledger().swarm_jobs(sid)[0]
    assert job["stop"] == "qdel_sent" and row["state"] == "closing", (row, job)
    assert st.status != "down", st.status
    assert f"still listed: {sid}" not in notice, notice
    assert f"still listed, or not read yet: {sid} — call again to confirm." in notice, notice
