"""The stewards' rotation live check, one rotation (`live/rotation.py`; vault `Planned/Stewards - live sweep 2026-12.md`):
hermetic. hpc-bridge and the facility are fakes, and a clock of the test's own runs the ~20 h schedule at once.

Pinned: the job's terms are checked against the approved job and the 25 SU hard cap before its one yes (behind its
own budget check), it is booked in the month first; status keeps the login shape up every 10 minutes, credential.exp is
read hourly and every 10 minutes once the rewrite is due; the check ends once the rewrite and a first-hand answer after
it are both seen, else at 22.5 h; the job is cancelled by its own id (first, on a Ctrl-C) and the scheduler's record
read; the endpoint is always torn down; the results stay local, scrubbed.
"""
from __future__ import annotations

import asyncio
import json
import os
import sys
import types
from itertools import pairwise
from pathlib import Path
from typing import Any

import pytest

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from live import connects, rotation, run, runs, steward_checks  # noqa: E402

T0 = 1_797_000_000.0      # the test's wall clock at the start
NATIVE = "77654500"
AGENT = "0b1f3a2e-0000-4000-8000-00000000a6e8"
H = 3600.0
# stand-ins for run.globus_state (each part checked current by a real refresh; tests/test_train_c_live_consents.py)
CURRENT = {"login": ("works", None), "consent": ("works", None)}
STALE_CONSENT = {"login": ("works", None), "consent": ("expired", None)}


def _job_terms(**over: Any) -> Any:
    from hpc_bridge.models import JobTerms

    base = {"facility": "anvil-personal", "account": "cis999111", "partition": "shared", "nodes": 1,
            "cores_per_node": 1, "walltime": "23:00:00", "rate": 1.0, "unit": "billing units", "worst_case": 23.05,
            "basis": "1/h × (23 h walltime + 3 min a facility may bill past it)", "deadline": "2026-12-17T20:00:00Z",
            "binds": "the cap"}
    base.update(over)
    return JobTerms(**base)


class _App:
    def __init__(self) -> None:
        self.session_facilities: dict = {}
        self.shapes: dict = {}
        self.facility = types.SimpleNamespace(partitions=None, allocation_units=None)


class _Fake:
    """steward_checks.StewardApi's methods as Anvil and the exchange would answer them, on the test's clock: the job
    queued for its first status, then running; credential.exp the placement's until `rotate_at` hours after the job
    started running, then the rewrite's."""

    def __init__(self, now: list[float], *, rotate_at: float | None = 20.1, terms: Any = None, placed: bool = True,
                 agents: int = 1, first_hand: bool = True, hang_at: float | None = None, queued: bool = False,
                 foreign: bool = False):
        self.now, self.rotate_at, self.placed, self.agents = now, rotate_at, placed, agents
        self.foreign = foreign
        self.first_hand, self.hang_at, self.queued = first_hand, hang_at, queued
        self.terms = terms or _job_terms()
        self.calls: list[tuple] = []
        self.unapproved: list[str] = []
        self.running_at: float | None = None
        self.cancelled_at: float | None = None
        self.status_n = 0

    def new_app(self) -> _App:
        return _App()

    def forget_config(self, host: Any) -> None:
        pass

    async def connect(self, app: Any, facility: str, **kw: Any) -> Any:
        self.calls.append(("connect", facility))
        return types.SimpleNamespace(phase="needs_account", notice="up")

    async def install(self, app: Any, deadline: float) -> None:
        self.calls.append(("install",))

    async def job_terms(self, app: Any, **kw: Any) -> Any:
        self.calls.append(("job_terms", kw))
        return types.SimpleNamespace(phase="needs_confirmation", terms=self.terms, job=None, notice="yes?")

    async def submit_job_yes(self, app: Any, **kw: Any) -> Any:
        if runs.approved(app, job=True) is None:
            self.unapproved.append("submit_job_yes")
        self.calls.append(("submit_job_yes", kw))
        return types.SimpleNamespace(phase="queued", terms=self.terms, notice="queued",
                                     job=types.SimpleNamespace(job_id="job-rot1", native_id=NATIVE))

    def box(self, app: Any, kind: str, ref: str) -> dict:
        if not self.placed:
            return {"mailbox": None, "why_none": "installing"}
        return {"mailbox": "b0b0b0b0-0000-4000-8000-000000000002",
                "closed_at": T0 if self.cancelled_at is not None else None}

    def rows(self, app: Any, kind: str, ref: str) -> list[dict]:
        if self.running_at is None:
            return []
        return [{"agent": f"{AGENT[:-1]}{i}", "started_at": self.running_at, "last_seq": 3, "state": "up"}
                for i in range(self.agents)]

    async def job_status(self, app: Any, job_id: str) -> Any:
        self.calls.append(("status", self.now[0]))
        self.status_n += 1
        if self.cancelled_at is not None:
            return types.SimpleNamespace(phase="cancelled", notice="Job CANCELLED.",
                                         job=types.SimpleNamespace(state="CANCELLED", exit_code=None))
        if self.hang_at is not None and self.running_at is not None and self.now[0] - self.running_at >= \
                self.hang_at * H:
            await asyncio.Event().wait()
        if self.status_n == 1 or self.queued:
            return types.SimpleNamespace(phase="queued", notice="Job PENDING.",
                                         job=types.SimpleNamespace(state="PENDING", exit_code=None))
        if self.running_at is None:
            self.running_at = self.now[0]
        words = "Its steward answered just now: running on a301 (first-hand)." if self.first_hand else ""
        return types.SimpleNamespace(phase="running", notice=f"Job RUNNING. {words}",
                                     job=types.SimpleNamespace(state="RUNNING", exit_code=None))

    async def cancel_job(self, app: Any, job_id: str) -> Any:
        self.calls.append(("cancel_job", job_id, self.now[0]))
        self.cancelled_at = self.now[0]
        return types.SimpleNamespace(status="cancelled", notice="cancelled")

    async def run_shell(self, app: Any, command: str) -> Any:
        if command == rotation.EXP_CMD:
            self.calls.append(("exp", self.now[0]))
            exp = (self.running_at + self.rotate_at * H + 48 * H) if self._rotated() else (T0 + 48 * H)
            out = f"{exp:.0f}\n\nHPCB_EXP_RC=0\n"
        elif "HPCB_END_RC" in command:
            self.calls.append(("end_read",))
            out = f"{NATIVE}|CANCELLED by 1|0:15|{int(self.cancelled_at or T0)}\nHPCB_END_RC=0\n"
        elif "scontrol show partition" in command:
            out = "PartitionName=shared TRESBillingWeights=CPU=1.0\nHPCB_SCONTROL_RC=0\n"
        elif "sacct" in command:
            self.calls.append(("accounting",))
            ran = int((self.cancelled_at or T0) - (self.running_at or T0))
            out = f"{NATIVE}|CANCELLED by 1|{ran}|1|billing=1,cpu=1,mem=1896M,node=1\nHPCB_SACCT_RC=0\n"
        else:
            raise AssertionError(command)
        return types.SimpleNamespace(phase="complete", exit_code=0, stdout=out, stderr_snippet="", notice=None)

    def written(self, app: Any) -> tuple[float, float] | None:
        """This process's last write of the credential: the placement's at the yes, its rotation's once due (or
        another writer's move, `foreign`: this process's own record unchanged)."""
        if not any(c[0] == "submit_job_yes" for c in self.calls):
            return None
        if self._rotated() and not self.foreign:
            at = self.running_at + self.rotate_at * H
            return at, at + 48 * H
        return T0 + 1, T0 + 48 * H

    def _rotated(self) -> bool:
        return (self.rotate_at is not None and self.running_at is not None
                and self.now[0] - self.running_at >= self.rotate_at * H)

    async def teardown(self, app: Any) -> Any:
        self.calls.append(("teardown",))
        return types.SimpleNamespace(status="down", notice="")


def _target() -> connects.Target:
    return connects.Target("anvil", "personal", "personal", connect_as="anvil-personal", entry=None, host="h",
                           endpoint_name=rotation.ENDPOINT, scheduler="slurm")


def _go(tmp: Path, cancel_after: float | None = None, **fake: Any) -> tuple[rotation.Rotation, _Fake, runs.Ledger,
                                                                            list[str]]:
    now = [T0]
    api = _Fake(now, **fake)
    ledger = runs.Ledger(tmp / "spend.json")
    said: list[str] = []

    async def sleep(s: float) -> None:
        now[0] += s
        await asyncio.sleep(0)

    async def go() -> rotation.Rotation:
        task = asyncio.create_task(rotation.run_check(api, _target(), "cis999111", ledger, sweep="rotation-test",
                                                      sleep=sleep, clock=lambda: now[0], out=said.append))
        if cancel_after is not None:
            await asyncio.sleep(cancel_after)
            task.cancel()
        return await task

    r = asyncio.run(asyncio.wait_for(go(), 20))
    return r, api, ledger, said


def test_one_rotation_end_to_end(tmp_path):
    r, api, ledger, said = _go(tmp_path)
    names = [c[0] for c in api.calls]
    assert names[:4] == ["connect", "install", "job_terms", "submit_job_yes"] and not api.unapproved
    kw = api.calls[3][1]
    assert (kw["partition"], kw["cores"], kw["walltime"], kw["command"]) == ("shared", 1, "23:00:00", "sleep 86400")
    assert kw["envelope"]["max_jobs"] == 1 and kw["envelope"]["deadline_hours"] > 23
    # status every 10 minutes (the login shape kept up); credential.exp hourly, every 10 minutes once it is due
    st = [c[1] for c in api.calls if c[0] == "status"]
    assert all(b - a == pytest.approx(rotation.STATUS_EVERY_S) for a, b in pairwise(st[:-1]))   # the last: after it
    exp = [c[1] - api.running_at for c in api.calls if c[0] == "exp"]
    early = [b - a for a, b in pairwise(exp) if b <= rotation.EXP_DUE_S]
    late = [b - a for a, b in pairwise(exp) if a >= rotation.EXP_DUE_S]
    assert early and all(d == pytest.approx(H) for d in early)
    assert late and all(d == pytest.approx(rotation.STATUS_EVERY_S) for d in late)
    # done soon after the rewrite: well before 22.5 h, cancelled by its own id, then the scheduler's record
    ran_h = (api.cancelled_at - api.running_at) / H
    assert 20.1 <= ran_h <= 20.6
    assert names.index("cancel_job") < names.index("end_read") < names.index("accounting") < names.index("teardown")
    assert ("cancel_job", "job-rot1", api.cancelled_at) in api.calls
    assert r.verdict() == ("pass", [])
    assert r.first_hand_before is not None and r.rewrite_at is not None and r.first_hand_after > r.rewrite_at
    assert r.agents == 1 and r.end["state"] == "CANCELLED" and r.closed is True and r.torn_down is True
    assert r.bill["scheduler"] == pytest.approx(ran_h, rel=1e-3) and r.bill["scheduler"] < rotation.CAP_SU
    # booked in the month at its worst before the yes, settled at the scheduler's figure
    entries = [e for e in ledger.entries() if e["route"] == "personal-rotation"]
    assert len(entries) == 1 and entries[0]["worst"] == pytest.approx(23.05)   # 23 h and the 3 min allowance
    assert entries[0]["spend"] == pytest.approx(ran_h, rel=1e-3)
    assert runs.approved(api, job=True) is None
    assert any("credential.exp moved on" in line for line in said)
    assert any(f"to end it by hand: `scancel {NATIVE}`" in line for line in said)


def test_no_rewrite_by_22_5_h_is_cancelled_then_and_fails(tmp_path):
    r, api, _ledger, _said = _go(tmp_path, rotate_at=None)
    assert (api.cancelled_at - api.running_at) / H == pytest.approx(22.5, abs=0.2)
    verdict, why = r.verdict()
    assert verdict == "fail" and any("no rewrite seen" in w for w in why)
    assert [c[0] for c in api.calls][-1] == "teardown"


def test_a_move_by_another_writer_on_the_home_is_never_taken_for_the_rotation(tmp_path):
    """The home's credential is one file: a sweep's placement (or another process's swarm) moves credential.exp too.
    Only this process's own later write counts as the rewrite."""
    r, api, _ledger, said = _go(tmp_path, foreign=True)
    assert r.rewrite_at is None and r.other_writes and r.verdict()[0] == "fail"
    assert any("not by this check's rotation" in line for line in said)
    assert (api.cancelled_at - api.running_at) / H == pytest.approx(22.5, abs=0.2)


def test_a_job_over_the_hard_cap_or_not_as_approved_is_never_confirmed(tmp_path):
    for terms, words in ((_job_terms(worst_case=30.0, walltime="23:00:00"), "over the 25 SU cap"),
                         (_job_terms(walltime="48:00:00", worst_case=24.0), "walltime"),
                         (_job_terms(partition="highmem"), "partition")):
        r, api, ledger, _said = _go(tmp_path, terms=terms)
        names = [c[0] for c in api.calls]
        assert "submit_job_yes" not in names and "cancel_job" not in names and names[-1] == "teardown"
        assert r.verdict()[0] == "refused" and words in r.refused
        assert [e for e in ledger.entries() if e["route"] == "personal-rotation"] == []


def test_a_job_with_no_steward_placed_is_cancelled_at_once(tmp_path):
    r, api, _ledger, _said = _go(tmp_path, placed=False)
    names = [c[0] for c in api.calls]
    assert "status" not in names[:names.index("cancel_job")] and api.cancelled_at == T0   # never watched
    assert r.verdict()[0] == "fail" and "no steward placed (installing)" in r.verdict()[1][0]


def test_a_ctrl_c_cancels_the_job_by_its_id_before_the_teardown(tmp_path):
    r, api, _ledger, _said = _go(tmp_path, hang_at=3.0, cancel_after=0.3)
    names = [c[0] for c in api.calls]
    assert names.index("cancel_job") < names.index("teardown") and r.interrupted
    assert r.verdict()[0] == "fail"


def test_two_agents_or_no_first_hand_answer_fail(tmp_path):
    r, _api, _l, _s = _go(tmp_path, agents=2)
    assert any("2 agents" in w for w in r.verdict()[1])
    r, api, _l, _s = _go(tmp_path, first_hand=False)
    why = r.verdict()[1]
    assert any("before the rewrite" in w for w in why) and any("after the rewrite" in w for w in why)
    assert (api.cancelled_at - api.running_at) / H == pytest.approx(22.5, abs=0.2)


def test_a_job_still_queued_is_cancelled_after_the_queue_budget(tmp_path):
    r, api, _ledger, _said = _go(tmp_path, queued=True)
    assert api.cancelled_at - T0 == pytest.approx(rotation.QUEUE_WAIT_S, abs=rotation.STATUS_EVERY_S)
    assert r.stopped.startswith("still queued") and "exp" not in [c[0] for c in api.calls]


def test_credential_exp_is_read_as_epoch_seconds():
    assert rotation.parse_exp("1797172800\n\nHPCB_EXP_RC=0\n") == 1797172800.0
    assert rotation.parse_exp("1797172800.5\n") == 1797172800.5
    assert rotation.parse_exp("\nHPCB_EXP_RC=1\n") is None
    assert rotation.parse_exp("cat: no such file\n") is None


# --------------------------------------------------------------------------------------------- the command line


MANIFEST_TEXT = """
facilities:
  - {id: anvil, name: Purdue Anvil, short: Anvil, org: Purdue, registry: anvil,
     routes: {facility: globus, personal: key}, levels: [connects, runs],
     needs: {facility: A project to charge and your Globus login, personal: A project to charge and an SSH key}}
"""
LOCAL_TEXT = "facilities:\n  anvil: {ssh_host: anvilalias, accounts: {personal: cis999111}}\n"


@pytest.fixture
def cli(tmp_path, monkeypatch):
    from hpc_bridge import server

    (tmp_path / "facilities.yaml").write_text(MANIFEST_TEXT)
    (tmp_path / "facilities.local.yaml").write_text(LOCAL_TEXT)
    for k in ("HPC_BRIDGE_STATE_DIR", "CLAUDE_PLUGIN_DATA", "HPC_BRIDGE_SSH_CONTROL_DIR", "HPC_BRIDGE_TEST_GUARD",
              *run.OVERRIDES):
        monkeypatch.setenv(k, "")
    monkeypatch.setattr(server, "STEWARDS", True)   # as a fresh process reads it after the check set it
    monkeypatch.setattr(run, "globus_state", lambda: dict(CURRENT))   # never the real token store
    monkeypatch.setattr(run, "ssh_view", lambda host: (set(), set()))
    args = ["--manifest", str(tmp_path / "facilities.yaml"), "--local", str(tmp_path / "facilities.local.yaml"),
            "--root", str(tmp_path / "root"), "--ssh-control-dir", str(tmp_path / "cm")]
    return {"tmp": tmp_path, "args": args}


def test_the_dry_run_says_the_job_the_cap_the_month_and_the_consent(cli, capsys, monkeypatch):
    monkeypatch.setattr(run, "globus_state", lambda: dict(STALE_CONSENT))
    assert rotation.main([*cli["args"], "--dry-run"]) == rotation.EXIT_OK
    out = capsys.readouterr().out
    assert "shared, 1 core, 23:00:00, account c********" in out and "cis999111" not in out
    assert "worst case 23.05 SU, hard cap 25 SU" in out and "past the runner's 20 a month" in out
    assert "--globus-login" in out and os.environ["HPC_BRIDGE_STEWARDS"] == "1"
    assert not (cli["tmp"] / "root" / "stewards").exists()


def test_it_runs_nothing_without_the_consent_or_with_its_stewards_off(cli, capsys, monkeypatch):
    from hpc_bridge import server

    monkeypatch.setattr(run, "globus_state", lambda: dict(STALE_CONSENT))
    assert rotation.main([*cli["args"], "--yes"], spawn_awake=lambda: False) == rotation.EXIT_REFUSED
    assert "Nothing was run." in capsys.readouterr().out
    monkeypatch.setattr(server, "STEWARDS", False)
    assert rotation.main([*cli["args"], "--yes"], spawn_awake=lambda: False) == rotation.EXIT_REFUSED
    assert "stewards off" in capsys.readouterr().out


def test_a_run_logs_locally_scrubbed_and_keeps_the_mac_awake(cli, capsys, monkeypatch):
    now = [T0]

    class Api(_Fake):
        def __init__(self) -> None:
            super().__init__(now, rotate_at=2.0)

        async def job_status(self, app: Any, job_id: str) -> Any:
            now[0] += 600.0                        # the wall clock, advanced as the check would wait
            return await super().job_status(app, job_id)

    monkeypatch.setattr(steward_checks, "StewardApi", Api)
    for knob in ("STATUS_EVERY_S", "END_POLL_S"):
        monkeypatch.setattr(rotation, knob, 0.0)
    awake: list[bool] = []
    code = rotation.main([*cli["args"], "--yes"], spawn_awake=lambda: awake.append(True) or True,
                         wall=lambda: now[0])
    out = capsys.readouterr().out
    assert code == rotation.EXIT_OK, out
    logs = sorted((cli["tmp"] / "root" / run.STEWARDS_DIR).glob("rotation-*.log"))
    assert len(logs) == 1 and logs[0].stat().st_mode & 0o777 == 0o600 and awake == [True]
    text = logs[0].read_text()
    assert "RESULT PASS" in text and "cis999111" not in text and "anvilalias" not in text
    result = json.loads(logs[0].with_suffix(".json").read_text())
    assert result["verdict"] == "pass" and result["native"] == NATIVE
