"""The live runner's `--stewards` sweep (`live/steward_checks.py`; vault `Planned/Stewards - live sweep 2026-12.md`):
hermetic. hpc-bridge, the exchange and the facility are fakes; nothing here reaches a facility, Globus or GitHub.

What each mode does, pinned here: the flag reaches hpc-bridge the way the product reads it (HPC_BRIDGE_STEWARDS, once,
at server start), the dry run says each route's block, its job and the spend per unit, the sweep refuses past the
standing budget and without the exchange's consent, its results stay local, and on one route the block's steward
(placed or honestly not), the stop's `end()`, the scheduler's End and the job's steward are each read and judged —
while every billed call still sits behind its own budget check.
"""
from __future__ import annotations

import ast
import asyncio
import contextlib
import json
import os
import sys
import time
import types
from pathlib import Path
from typing import Any

import pytest

REPO = Path(__file__).resolve().parents[1]
LIVE = REPO / "live"
if str(REPO) not in sys.path:   # `live` is a top-level folder of the checkout, beside src/
    sys.path.insert(0, str(REPO))

from live import connects, manifest, run, runs, steward_checks, workers  # noqa: E402


def _globus(*, login: str = "works", consent: str = "works") -> Any:
    """A stand-in for `run.globus_state` (never the real token store): each part's verdict, the consent only with
    stewards on or a personal route's runs block in the plan, as the runner reads it
    (tests/test_train_c_live_consents.py drives the real one over fake flows)."""
    def state(*, node_blocks: bool = False) -> dict[str, tuple[str, str | None]]:
        return {"login": (login, None), **({"consent": (consent, None)} if node_blocks or run.stewards_on() else {})}
    return state


JOB = "77654321"          # the block's job
TINY = "77654400"         # the stewards sweep's job
AGENT = "0b1f3a2e-0000-4000-8000-00000000a6e7"
SACCT = "{job}|COMPLETED|108|1|billing=1,cpu=1,mem=1896M,node=1\nHPCB_SACCT_RC=0\n"
PARTITION_ANVIL = ("PartitionName=shared AllowGroups=ALL Default=YES MaxTime=4-00:00:00 State=UP DefMemPerCPU=1896 "
                   "MaxMemPerCPU=1896 TRESBillingWeights=CPU=1.0\nHPCB_SCONTROL_RC=0\n")
REACHED = ("HPCB_EGRESS_ENV=unset\nHPCB_EGRESS_DIRECT_HTTP=404\nHPCB_EGRESS_DIRECT_RC=0\n")
NOT_REACHED = ("HPCB_EGRESS_ENV=unset\nHPCB_EGRESS_DIRECT_HTTP=000\nHPCB_EGRESS_DIRECT_RC=7\n")


def _node(**over: Any) -> runs.NodeSeen:
    """A personal route's block that answers over the exchange: its first answer 14 s after its job began."""
    base: dict[str, Any] = {"up": True, "running": True, "stuck": False, "submitted": True, "host": "a123",
                            "job_began": 1765445400.0, "answered": 1765445414.0}
    return runs.NodeSeen(**{**base, **over})


UNREACHED = _node(up=False, stuck=True, answered=None, words="Its job runs, and its node program never reached the "
                                                             "Academy exchange.")


def _cfg(cap: str = "0.5 SU", **over: Any) -> manifest.RunsConfig:
    amount, unit = cap.split(" ", 1)
    return manifest.RunsConfig(cap=manifest.Cap(float(amount), unit), partition="shared", cores=3,
                               walltime="00:05:00", **over)


def _terms(**over: Any) -> Any:
    from hpc_bridge.models import BlockTerms

    base = {"queue": "shared", "queue_source": "this_call", "account": "cis999111", "account_source": "this_call",
            "nodes": 1, "walltime": "00:05:00", "max_node_hours": 0.0833, "whole_node": False, "cores_per_node": 3,
            "memory_default": True, "max_charge": 0.25, "charge_unit": "SU", "charge_basis": "3 cores × 0.0833 h",
            "memory_gb": 5.5}
    base.update(over)
    return BlockTerms(**base)


def _job_terms(**over: Any) -> Any:
    from hpc_bridge.models import JobTerms

    base = {"facility": "anvil-personal", "account": "cis999111", "partition": "shared", "nodes": 1,
            "cores_per_node": 1, "walltime": "00:03:00", "rate": 1.0, "unit": "billing units", "worst_case": 0.1,
            "basis": "1/h × (3 min walltime + 3 min a facility may bill past it)", "deadline": "2026-12-11T10:30:00Z",
            "binds": "the cap"}
    base.update(over)
    return JobTerms(**base)


class _App:
    def __init__(self) -> None:
        self.session_facilities: dict = {}
        self.shapes: dict = {}
        self.left_blocks: list = []
        self.facility = types.SimpleNamespace(partitions=None, allocation_units=None)


class _FakeSteward:
    """runs.Billed's and steward_checks.StewardApi's methods, answered as a facility with an exchange would: every
    call recorded, every billed one checked against its approval at call time."""

    def __init__(self, *, kind: str = "personal", placed: str | None = "mailbox", heard: bool = True,
                 heartbeat: bool = True, end_accepted: bool = True, egress: str = REACHED, job_heard: bool = True,
                 job_terms: Any = None, job_hang: bool = False, end_delta: float = 1.0, block_ref_error: bool = False,
                 node: Any = None, stop_status: str = "down", sacct: str = SACCT):
        self.kind, self.placed, self.heard, self.heartbeat = kind, placed, heard, heartbeat
        self.end_accepted, self.egress, self.job_heard, self.job_hang = end_accepted, egress, job_heard, job_hang
        self.end_delta, self.block_ref_error = end_delta, block_ref_error
        self.node = node or _node()   # a personal route's block, as its driver sees it (runs.NodeSeen)
        self.stop_status, self.sacct = stop_status, sacct
        self.job_terms_answer = job_terms or _job_terms()
        self.calls: list[tuple] = []
        self.unapproved: list[str] = []
        self.log: list[dict] | None = None
        self.ended: list[dict] = []
        self.recorded_stop = False
        self.reads = 0
        self.job_polls = 0
        self.block_rows: list[dict] = []
        self.job_rows: list[dict] = []
        self.job_submitted = False

    # -- runs.Billed

    def new_app(self) -> _App:
        return _App()

    def forget_config(self, host: Any) -> None:
        pass

    def canary(self, app: Any) -> None:
        return None

    def compute_canary(self, app: Any) -> None:
        return None

    async def connect(self, app: Any, facility: str, **kw: Any) -> Any:
        self.calls.append(("connect", facility))
        return types.SimpleNamespace(phase="needs_account", notice="up")

    async def terms(self, app: Any, **kw: Any) -> Any:
        self.calls.append(("terms", kw))
        return types.SimpleNamespace(status="needs_confirmation", block=_terms(), notice="confirm?",
                                     block_job_id=None)

    async def start_block(self, app: Any, **kw: Any) -> Any:
        if runs.approved(app) is None:
            self.unapproved.append("start_block")
        self.calls.append(("start_block", kw))
        up = self.kind == "facility" or self.node.up
        return types.SimpleNamespace(status="up" if up else "provisioning", block_job_id=JOB, notice="up" if up else
                                     self.node.words)

    def node_block(self, app: Any) -> Any:
        """A personal route's block is a job of hpc-bridge's own; a facility endpoint's is Globus Compute's."""
        return None if self.kind == "facility" else self.node

    async def run_compute(self, app: Any, command: str) -> Any:
        if runs.approved(app) is None:
            self.unapproved.append("run_compute")
        if "HPCB_EGRESS" in command:
            self.calls.append(("egress", command))
            return types.SimpleNamespace(phase="complete", exit_code=0, stdout=self.egress, stderr_snippet="",
                                         notice=None)
        if "steward.log" in command:
            self.calls.append(("on_block_log", command))
            return types.SimpleNamespace(phase="complete", exit_code=0, stdout="no such file\n", stderr_snippet="",
                                         notice=None)
        self.calls.append(("command", command))
        return types.SimpleNamespace(phase="complete", exit_code=0, stdout="a123.anvil.example\n3\n",
                                     stderr_snippet="", notice=None)

    async def run_shell(self, app: Any, command: str) -> Any:
        if "HPCB_END_RC" in command:
            self.calls.append(("end_read", command))
            job = TINY if TINY in command else JOB
            if job == TINY:
                out = f"{TINY}|COMPLETED|0:0|1765445600\nHPCB_END_RC=0\n"
            else:
                at = self.ended[0]["at"] if self.ended else 1765445500.0
                out = f"{JOB}|CANCELLED by 1|0:15|{int(at + self.end_delta)}\nHPCB_END_RC=0\n"
        elif "scontrol show partition" in command:
            self.calls.append(("partition", command))
            out = PARTITION_ANVIL
        elif "sacct" in command:
            self.calls.append(("accounting", command))
            out = SACCT.format(job=TINY) if TINY in command else self.sacct.format(job=JOB)
        else:
            raise AssertionError(command)
        return types.SimpleNamespace(phase="complete", exit_code=0, stdout=out, stderr_snippet="", notice=None)

    async def stop(self, app: Any) -> Any:
        self.calls.append(("stop",))
        self.recorded_stop = self.log is not None
        if self.log is not None and self.heard and self.end_accepted:
            self.log.append({"agent": AGENT, "answer": {"cancelling": JOB}, "at": time.time()})
            self.ended = list(self.log)
        return types.SimpleNamespace(status="draining" if self.kind == "facility" else self.stop_status,
                                     block_job_id=JOB, notice="released",
                                     spend_stopped=self.kind != "facility" and self.stop_status == "down")

    def session_spend(self, app: Any, st: Any) -> tuple[float, str]:
        return 0.01, "node-hours"

    def left_end_named(self, app: Any, job: Any) -> bool:
        return True

    def meter_from(self, app: Any) -> str:
        return "the job's start"

    def per_unit(self, app: Any, terms: Any, unit: str) -> None:
        return None

    def gpu_weight(self, app: Any, queue: Any) -> None:
        return None

    def shape(self, app: Any, queue: Any) -> None:
        return None

    async def fingerprint(self, uuid: str) -> dict:
        return {"endpoint_version": "4.21.0"}

    async def teardown(self, app: Any) -> Any:
        self.calls.append(("teardown",))
        return types.SimpleNamespace(status="down", notice="")

    async def job_terms(self, app: Any, **kw: Any) -> Any:
        self.calls.append(("job_terms", kw))
        return types.SimpleNamespace(phase="needs_confirmation", terms=self.job_terms_answer, job=None,
                                     reason="envelope", notice="yes?")

    async def submit_job_yes(self, app: Any, **kw: Any) -> Any:
        if runs.approved(app, job=True) is None:
            self.unapproved.append("submit_job_yes")
        self.calls.append(("submit_job_yes", kw))
        self.job_submitted = True
        return types.SimpleNamespace(phase="queued", terms=self.job_terms_answer, reason=None, notice="queued",
                                     job=types.SimpleNamespace(job_id="job-1a2b", native_id=TINY))

    # -- steward_checks.StewardApi

    async def install(self, app: Any, deadline: float) -> None:
        self.calls.append(("install",))
        return

    def block_ref(self, app: Any) -> tuple[str, bool]:
        if self.block_ref_error:
            raise RuntimeError("the ledger is locked")
        return "eid/cfg:abc", self.placed == "mailbox"

    def box(self, app: Any, kind: str, ref: str) -> dict:
        if kind == "job":
            return {"mailbox": "b0b0b0b0-0000-4000-8000-000000000001", "closed_at": 1.0 if self.job_polls > 2
                    else None}
        if self.placed == "mailbox":
            return {"mailbox": "b0b0b0b0-0000-4000-8000-000000000000", "closed_at": 1.0 if self.recorded_stop
                    else None}
        return {"mailbox": None, "why_none": self.placed}

    def rows(self, app: Any, kind: str, ref: str) -> list[dict]:
        return list(self.job_rows if kind == "job" else self.block_rows)

    async def read(self, app: Any, kind: str, ref: str) -> bool:
        self.calls.append(("read", kind))
        self.reads += 1
        if kind == "block" and self.heard:
            if not self.block_rows:
                self.block_rows = [{"agent": AGENT, "host": "a123", "started_at": 100.0, "last_seq": 1,
                                    "state": "up"}]
            elif self.heartbeat:
                self.block_rows[0]["last_seq"] += 1
        return True

    async def ask(self, app: Any, kind: str, ref: str) -> dict:
        self.calls.append(("ask", kind))
        return {AGENT: {"answer": {"host": "a123"}, "at": 101.0}} if self.heard else {}

    @contextlib.contextmanager
    def recording(self, app: Any, log: list) -> Any:
        self.log = log
        try:
            yield
        finally:
            self.log = None

    async def job_status(self, app: Any, job_id: str) -> Any:
        self.calls.append(("job_status", job_id))
        self.job_polls += 1
        if self.job_hang:
            await asyncio.Event().wait()
        if self.job_polls == 1:
            phase, state, words = "queued", "PENDING", ""
        elif self.job_polls == 2:
            phase, state = "running", "RUNNING"
            words = "Its steward answered just now: running on a124 (first-hand)."
            if self.job_heard:
                self.job_rows = [{"agent": AGENT, "host": "a124", "started_at": 200.0, "last_seq": 2, "state": "up"}]
        else:
            phase, state, words = "done", "COMPLETED", "Its steward reported its command exited 0."
            if self.job_heard:
                self.job_rows = [{"agent": AGENT, "host": "a124", "started_at": 200.0, "last_seq": 4,
                                  "state": "exited", "rc": 0}]
        return types.SimpleNamespace(phase=phase, notice=f"Job {state}. {words}",
                                     job=types.SimpleNamespace(state=state, exit_code=0 if phase == "done" else None))

    async def cancel_job(self, app: Any, job_id: str) -> Any:
        self.calls.append(("cancel_job", job_id))
        return types.SimpleNamespace(status="cancelled", notice="cancelled")

    async def close_ended(self, app: Any) -> None:
        pass

    def exchange_url(self, app: Any) -> str:
        return "https://exchange.academy-agents.org/v1"

    def node_proxy(self, app: Any) -> None:
        return None


def _target(kind: str = "personal") -> connects.Target:
    if kind == "facility":
        return connects.Target("anvil", "facility", "facility", connect_as="anvil", entry=None, scheduler="slurm")
    return connects.Target("anvil", "personal", "personal", connect_as="anvil-personal", entry=None, host="h",
                           endpoint_name="hpc-bridge-live-anvil-personal", scheduler="slurm")


def _ask(kind: str = "personal", cfg: manifest.RunsConfig | None = None) -> runs.Ask:
    return runs.Ask(account="cis999111", cfg=cfg or _cfg(job=manifest.JobConfig(cap=manifest.Cap(0.1, "SU"))),
                    partition="shared", send_walltime=False, gpu_ok=False, later=kind == "facility")


def _expect(**over: Any) -> steward_checks.Expect:
    """What a facility route's block is held against, unless `over` says otherwise."""
    base = {"block_footprint": True, "block_memory_mb": 5688.0, "job_carries": True, "job_memory_mb": 1896.0,
            "node_exchange": "direct", "node_proxy": False}
    base.update(over)
    return steward_checks.Expect(**base)


def _go(api: _FakeSteward, kind: str = "personal", *, tmp: Path, cfg: manifest.RunsConfig | None = None,
        expect: steward_checks.Expect | None = None, cancel_after: float | None = None
        ) -> tuple[connects.Outcome, runs.Ctx, steward_checks.Witness, list[str]]:
    import tempfile

    ledger = runs.Ledger(Path(tempfile.mkdtemp(dir=tmp)) / "spend.json")
    ctx = runs.Ctx(ledger=ledger, sweep="2026-12-16T09:30:00Z")
    ask = _ask(kind, cfg)
    w = steward_checks.Witness(_target(kind), ask, expect=expect or _expect())
    said: list[str] = []
    now = [0.0]

    async def sleep(s: float) -> None:   # a clock of its own: a wait is instant and advances it
        now[0] += s
        await asyncio.sleep(0)

    async def go() -> connects.Outcome:
        task = asyncio.create_task(runs.run_runs(api, _target(kind), ask, ctx, sleep=sleep, clock=lambda: now[0],
                                                 out=said.append, witness=w))
        if cancel_after is not None:
            await asyncio.sleep(cancel_after)
            task.cancel()
        return await task

    o = asyncio.run(asyncio.wait_for(go(), 10))
    return o, ctx, w, said


# --------------------------------------------------------------------------------------------- one route, watched


def test_a_personal_route_reads_its_own_node_its_end_and_the_jobs_steward(tmp_path):
    """Its block is a job of hpc-bridge's own: the node program that runs its commands is its steward, so no steward's
    mailbox is read, asked or ended beside it. The runs level's own evidence (`Outcome.node`) is what judges it."""
    api = _FakeSteward()
    o, ctx, _w, said = _go(api, tmp=tmp_path)
    names = [c[0] for c in api.calls]
    # the install before the block; the egress probe on it, once; its bill (which has its end); then the job, its
    # steward, its End and its bill
    assert names[:4] == ["connect", "install", "terms", "start_block"]
    assert names.index("command") < names.index("egress") < names.index("stop") < names.index("accounting") < \
        names.index("job_terms") < names.index("submit_job_yes") < names.index("job_status") < \
        names.index("end_read") < names.index("teardown")
    assert names.count("egress") == 1 and "read" not in names and "ask" not in names
    assert [c[1] for c in api.calls if c[0] == "end_read" and JOB in c[1]] == []   # the accounting has its end
    assert not api.recorded_stop and not api.unapproved
    assert (o.result, o.evidence["reconciled"]) == ("pass", True)   # the runs level's own result, as ever
    s = o.stewards
    assert s is not None
    assert s["block"] == {} and s["node"] == o.node
    n = s["node"]
    assert (n["reached"], n["path"], n["start_s"], n["stopped"], n["confirmed"]) == (True, "direct", 14.0, True, True)
    j = s["job"]
    assert (j["job_id"], j["native"], j["heard"], j["state_after"], j["rc"]) == ("job-1a2b", TINY, True, "exited", 0)
    assert j["scheduler"]["state"] == "COMPLETED" and j["bill"]["scheduler"] == pytest.approx(0.03)
    assert any("Its steward answered just now: running" in w for w in j["said"])
    assert s["verdict"] == {"block": "pass", "block_why": s["verdict"]["block_why"], "job": "pass",
                            "job_why": s["verdict"]["job_why"], "egress": "direct egress"}
    # the job booked in the month as a block is, then settled at the scheduler's figure
    jobs = [e for e in ctx.ledger.entries() if e["route"] == "personal-job"]
    assert len(jobs) == 1 and jobs[0]["spend"] == pytest.approx(0.03) and jobs[0]["worst"] == pytest.approx(0.1)
    assert runs.approved(api, job=True) is None and runs.approved(api) is None
    # its job id said the moment it is known, with the command that ends it by that id
    assert any(f"is {TINY} (to end it by hand: `scancel {TINY}`)" in line for line in said)
    # the job's command and size as the maintainer approved
    kw = dict(api.calls[names.index("submit_job_yes")][1])
    assert kw["command"] == steward_checks.JOB_COMMAND == "sleep 60; hostname" and kw["walltime"] == "00:03:00"
    assert kw["cores"] == 1 and kw["envelope"]["max_jobs"] == 1


def test_a_personal_block_is_judged_by_its_own_nodes_word(tmp_path):
    def verdict(**kw: Any) -> tuple[connects.Outcome, dict[str, Any]]:
        o, _ctx, _w, _said = _go(_FakeSteward(**kw), tmp=tmp_path)
        return o, o.stewards["verdict"]

    # its node never reached the exchange: the runs level fails, and so does its block here; no job runs after it
    o, v = verdict(node=UNREACHED)
    assert o.result == "failed" and (o.stewards["node"]["reached"], v["block"]) == (False, "fail")
    assert o.stewards["job"] is None
    # its stop not confirmed: a block of hpc-bridge's own must end by its stop
    o, v = verdict(stop_status="draining")
    assert (o.stewards["node"]["stopped"], v["block"]) == (False, "fail")
    # its job left the queue by hpc-bridge's word, and the scheduler's accounting was not read: no verdict on its end
    o, v = verdict(sacct="HPCB_SACCT_RC=0\n")
    assert (o.stewards["node"]["stopped"], o.stewards["node"]["confirmed"], v["block"]) == (True, False, "info")
    # its node's egress is the job's yardstick too: a job's steward never heard on a node with no way out claims none
    o, v = verdict(job_heard=False, egress=NOT_REACHED)
    assert (v["job"], v["egress"]) == ("pass", "no direct egress")
    o, v = verdict(job_heard=False)
    assert (v["job"], v["egress"]) == ("fail", "direct egress")


def _later(api: _FakeSteward, o: connects.Outcome, ctx: runs.Ctx) -> connects.Outcome:
    """A facility route's bill and End, read by job id over the personal route's login node (runs.reconcile_later)."""
    settled, _warn, _int = asyncio.run(runs.reconcile_later(api, _target("personal"), [o], ctx,
                                                            sleep=lambda s: asyncio.sleep(0)))
    return settled[0]


def test_a_facility_route_has_no_install_and_no_job_and_reads_its_end_over_the_personal_route(tmp_path):
    api = _FakeSteward(kind="facility")
    o, ctx, w, _said = _go(api, "facility", tmp=tmp_path)
    names = [c[0] for c in api.calls]
    # reads only until its steward is heard, then its heartbeat and status(), then the egress probe; the stop recorded
    assert names.index("command") < names.index("read") < names.index("ask") < names.index("egress") < \
        names.index("stop")
    assert api.recorded_stop and not api.unapproved and o.node is None
    b = o.stewards["block"]
    assert (b["mailbox"], b["heard"], b["host"], b["status_host"]) == (True, True, "a123", "a123")
    assert b["heartbeats"] >= 1 and b["closed"] is True
    assert "install" not in names and "job_terms" not in names and "end_read" not in names
    assert o.later is not None and o.later.witness is w
    # the stop's note says the steward ended it, not that hpc-bridge could not (the live sweep, 2026-12-16)
    assert any("its steward accepted the stop's end()" in n for n in o.notes)
    assert not any("cannot cancel it" in n for n in o.notes)
    assert o.stewards["block"]["end_accepted"] is True and "scheduler" not in o.stewards["block"]
    # reconcile_later reads its bill and its End by job id over the personal route's login node
    settled = _later(api, o, ctx)
    sched = settled.stewards["block"]["scheduler"]
    assert sched["state"] == "CANCELLED" and abs(sched["delta_s"]) <= 2
    assert settled.stewards["verdict"]["block"] == "pass"
    assert settled.stewards["job"] is None


def test_no_steward_placed_is_a_pass_when_honest_and_the_node_is_still_probed(tmp_path):
    api = _FakeSteward(kind="facility", placed="small")
    o, _ctx, _w, _said = _go(api, "facility", tmp=tmp_path,
                             expect=_expect(block_footprint=False, block_memory_mb=1000.0))
    names = [c[0] for c in api.calls]
    assert "egress" in names   # the node probed all the same
    assert [c for c in api.calls if c[0] == "read" and c[1] == "block"] == []
    v = o.stewards["verdict"]
    assert v["block"] == "pass" and "small" in v["block_why"]
    # `small` where the block holds its floor (stewards.BLOCK_MIN_MEM_MB) or more is no honest answer
    api = _FakeSteward(kind="facility", placed="small")
    o, _ctx, _w, _said = _go(api, "facility", tmp=tmp_path, expect=_expect(block_footprint=True))
    assert o.stewards["verdict"]["block"] == "fail"


def test_a_steward_never_heard_is_judged_by_whether_the_node_reaches_the_exchange(tmp_path):
    for egress, verdict in ((NOT_REACHED, "pass"), (REACHED, "fail")):
        api = _FakeSteward(kind="facility", heard=False, egress=egress)
        o, _ctx, _w, said = _go(api, "facility", tmp=tmp_path)
        # a facility route has no login node: its log's tail is read from the block itself
        assert "on_block_log" in [c[0] for c in api.calls]
        assert o.stewards["block"]["heard"] is False and o.stewards["verdict"]["block"] == verdict, egress
        assert o.stewards["egress"]["direct_ok"] is (egress == REACHED)
        assert any("NOT heard" in line for line in said)


def test_a_steward_heard_whose_end_did_not_go_through_it_fails(tmp_path):
    api = _FakeSteward(kind="facility", end_accepted=False)
    o, _ctx, _w, _said = _go(api, "facility", tmp=tmp_path)
    assert o.stewards["verdict"]["block"] == "fail" and "did not go through it" in o.stewards["verdict"]["block_why"]
    api = _FakeSteward(kind="facility", heartbeat=False)
    o, _ctx, _w, _said = _go(api, "facility", tmp=tmp_path)
    assert o.stewards["verdict"]["block"] == "fail" and "heartbeat" in o.stewards["verdict"]["block_why"]
    api = _FakeSteward(kind="facility", end_delta=120.0)
    o, ctx, _w, _said = _go(api, "facility", tmp=tmp_path)
    o = _later(api, o, ctx)
    assert o.stewards["verdict"]["block"] == "fail" and o.stewards["block"]["scheduler"]["delta_s"] > 30


def test_a_job_over_its_cap_is_never_confirmed(tmp_path):
    api = _FakeSteward(job_terms=_job_terms(worst_case=0.2, rate=4.0))
    o, ctx, _w, _said = _go(api, tmp=tmp_path)
    names = [c[0] for c in api.calls]
    assert "job_terms" in names and "submit_job_yes" not in names
    assert o.stewards["job"]["skipped"].startswith("budget: runs: over budget")
    assert o.stewards["verdict"]["job"] == "info"
    assert [e for e in ctx.ledger.entries() if e["route"] == "personal-job"] == []
    # nor one whose terms are not the job asked (a longer walltime)
    api = _FakeSteward(job_terms=_job_terms(walltime="00:10:00"))
    o, _ctx, _w, _said = _go(api, tmp=tmp_path)
    assert "submit_job_yes" not in [c[0] for c in api.calls] and "walltime" in o.stewards["job"]["skipped"]


def test_ctrl_c_during_the_job_cancels_it_by_its_own_id_and_the_route_is_interrupted(tmp_path):
    api = _FakeSteward(job_hang=True)
    o, _ctx, _w, _said = _go(api, tmp=tmp_path, cancel_after=0.2)
    names = [c[0] for c in api.calls]
    assert ("cancel_job", "job-1a2b") in api.calls and names.index("cancel_job") < names.index("teardown")
    assert o.interrupted and o.result == "skipped"
    assert o.stewards["job"]["cancelled_by_runner"]["status"] == "cancelled"


def test_what_a_steward_did_never_changes_the_runs_result(tmp_path):
    api = _FakeSteward(kind="facility", block_ref_error=True)
    o, ctx, _w, _said = _go(api, "facility", tmp=tmp_path)
    o = _later(api, o, ctx)
    assert (o.result, o.evidence["reconciled"]) == ("pass", True)
    assert any("RuntimeError" in e for e in o.stewards["errors"])
    assert "teardown" in [c[0] for c in api.calls]


def test_a_job_on_a_whole_node_partition_asks_the_node_not_cores():
    """Polaris's `debug` hands out whole nodes: hpc-bridge refuses cores= there (the live sweep, 2026-12-16)."""
    entries = manifest.seed_entries()
    polaris = entries["polaris"].route("personal")
    t = connects.Target("polaris", "personal", "personal", connect_as="polaris-personal", entry=polaris,
                        scheduler="pbs")
    cfg = manifest.RunsConfig(cap=manifest.Cap(0.09, "node-hours"), nodes=1,
                              job=manifest.JobConfig(cap=manifest.Cap(0.1, "node-hours")))
    ask = runs.Ask(account="p", cfg=cfg, partition="debug", send_walltime=False, gpu_ok=True)
    kw = steward_checks.Witness(t, ask)._job_kwargs(cfg.the_job())
    assert kw["whole_node"] is True and "cores" not in kw and "memory_gb" not in kw
    anvil = entries["anvil"].route("personal")
    t2 = connects.Target("anvil", "personal", "personal", connect_as="anvil-personal", entry=anvil, scheduler="slurm")
    kw2 = steward_checks.Witness(t2, _ask())._job_kwargs(_ask().cfg.the_job())
    assert kw2["cores"] == 1 and "whole_node" not in kw2


def test_the_jobs_yes_is_refused_at_run_time_without_its_own_budget_check(monkeypatch):

    reached: list[dict] = []

    async def fake(app: Any, **kw: Any) -> None:
        reached.append(kw)

    monkeypatch.setattr("hpc_bridge.core._submit_job", fake)
    app = _App()
    billed = runs.Billed()
    runs.approve(app, runs.Approval("anvil", "personal", "SU", 0.25, 0.5))   # the block's check is not the job's
    with pytest.raises(runs.BudgetNotPassed):
        asyncio.run(billed.submit_job_yes(app, command="x"))
    assert reached == []
    asyncio.run(billed.job_terms(app, command="x"))                           # the terms: never a spend confirmation
    assert reached == [{"confirm_spend": False, "command": "x"}]
    runs.approve_job(app, runs.Approval("anvil", "personal-job", "SU", 0.1, 0.1))
    asyncio.run(billed.submit_job_yes(app, command="x"))
    assert reached[-1] == {"confirm_spend": True, "command": "x"}
    runs.revoke(app)
    assert runs.approved(app, job=True) is None and runs.approved(app) is None


def test_steward_checks_never_names_a_billed_entry_point():
    """live/steward_checks.py reaches hpc-bridge's billed calls only through runs.Billed (the job's yes, the block's
    commands): no submit_job, ensure_endpoint_up, batch, campaign or swarm name, no spend confirmation and no compute
    shape of its own."""
    banned = {"submit_job", "_submit_job", "run_batch", "_run_batch", "open_campaign", "_open_campaign", "open_swarm",
              "_open_swarm", "ensure_endpoint_up", "_ensure_endpoint_up", "_batch_ensure_up"}
    tree = ast.parse((LIVE / "steward_checks.py").read_text())
    for node in ast.walk(tree):
        if isinstance(node, ast.Name):
            assert node.id not in banned, node.lineno
        if isinstance(node, ast.Attribute):
            assert node.attr not in banned, node.lineno
        if isinstance(node, ast.Call):
            kw = {k.arg for k in node.keywords}
            assert "confirm_spend" not in kw and "shape" not in kw, node.lineno


# --------------------------------------------------------------------------------------------- what it reads


def test_the_egress_probe_asks_each_path_and_judges_the_stewards_own():
    cmd = steward_checks.egress_cmd("https://exchange.academy-agents.org/", None)
    assert "env -u https_proxy" in cmd and "--max-time 10" in cmd and "--proxy" not in cmd
    with_proxy = steward_checks.egress_cmd("https://exchange.academy-agents.org/", "http://proxy.example:3128")
    assert "--proxy http://proxy.example:3128" in with_proxy
    got = steward_checks.parse_egress(NOT_REACHED)
    assert (got["direct_ok"], got["reaches"], got["path"], got["env_proxy"]) == (False, False, "direct", False)
    via = steward_checks.parse_egress(NOT_REACHED + "HPCB_EGRESS_PROXY_HTTP=502\nHPCB_EGRESS_PROXY_RC=0\n")
    assert (via["direct_ok"], via["reaches"], via["path"]) == (False, True, "proxy")   # any answer is a reach
    env = steward_checks.parse_egress("HPCB_EGRESS_ENV=set\nHPCB_EGRESS_DIRECT_RC=28\nHPCB_EGRESS_AS_IS_RC=0\n")
    assert (env["env_proxy"], env["reaches"], env["path"]) == (True, True, "as_is")
    assert steward_checks.parse_egress("")["reaches"] is None
    assert steward_checks.origin("https://exchange.academy-agents.org/v1") == "https://exchange.academy-agents.org/"


def test_the_schedulers_end_is_read_by_job_id_on_both_schedulers():
    assert steward_checks.end_cmd("slurm", JOB).startswith("env TZ=UTC0 SLURM_TIME_FORMAT=%s sacct -X -n -P -j 77654321")
    assert "qstat -x -f -F json 8150.polaris-pbs-01" in steward_checks.end_cmd("pbs", "8150.polaris-pbs-01")
    for bad in ("4242; rm -rf ~", "-u someone", ""):
        with pytest.raises(ValueError):
            steward_checks.end_cmd("slurm", bad)
    got = steward_checks.parse_end("slurm", JOB, f"{JOB}|CANCELLED by 1|0:15|1765445501\nHPCB_END_RC=0\n")
    assert got == {"read": True, "left": True, "state": "CANCELLED", "exit": "0:15", "end": 1765445501.0}
    still = steward_checks.parse_end("slurm", JOB, f"{JOB}|RUNNING|0:0|Unknown\nHPCB_END_RC=0\n")
    assert (still["left"], still["end"]) == (False, None)
    pbs = json.dumps({"Jobs": {"8150.polaris-pbs-01.hsn": {"job_state": "F", "Exit_status": 271,
                                                            "obittime": "Wed Dec 16 12:00:05 2026"}}})
    got = steward_checks.parse_end("pbs", "8150.polaris-pbs-01", pbs + "\nHPCB_END_RC=0\n")
    assert got["left"] and got["exit"] == 271 and got["end"] == 1797422405.0
    assert steward_checks.parse_end("slurm", JOB, "boom")["read"] is False


def test_the_jobs_price_never_understates_it_in_any_unit():
    t = _job_terms()
    fac = types.SimpleNamespace(partitions=None, allocation_units=None)
    # 1 core × (3 min + the 3 min a facility may bill past it), the product's worst case counts it alike
    assert steward_checks.job_price(t, "SU", fac).worst == pytest.approx(0.1)
    assert steward_checks.job_price(_job_terms(worst_case=0.15), "SU", fac).worst == pytest.approx(0.15)
    nh = steward_checks.job_price(_job_terms(unit="node-hours", whole_node=True, cores_per_node=32), "node-hours", fac)
    assert nh.worst == pytest.approx(0.1) and nh.node_hours == pytest.approx(0.1)
    units = types.SimpleNamespace(billing_per_unit=1000)
    gpu = _job_terms(gpus_per_node=1, cores_per_node=2, worst_case=50.0)
    assert steward_checks.job_price(gpu, "GPU-hours", types.SimpleNamespace(partitions=None,
                                                                            allocation_units=units)).worst == \
        pytest.approx(0.1)
    assert steward_checks.job_price(t, "GPU-hours", fac) is None   # no GPU held: a GPU-hours cap cannot price it


def test_the_verdicts_say_no_steward_is_a_pass_only_when_honest():
    v = steward_checks.verdicts
    assert v({"block": {"mailbox": False, "why_none": "unreachable"}, "egress": {"reaches": False,
                                                                                 "direct_ok": False}})["block"] == "pass"
    assert v({"block": {"mailbox": False, "why_none": "unreachable"}, "egress": {"reaches": True}})["block"] == "info"
    assert v({"block": {"mailbox": False, "why_none": "install_failed"}, "egress": {}})["block"] == "fail"
    assert v({"block": {"mailbox": False, "why_none": "installing"}, "egress": {}})["block"] == "info"
    assert v({"block": {}, "egress": {}})["block"] == "info"
    # a job placed as an agent with no process to carry it is not heard, by design
    j = {"job_id": "job-1", "mailbox": True, "heard": False}
    assert v({"block": {}, "job": j, "egress": {"reaches": True}, "expect": {"job_carries": False}})["job"] == "info"
    assert v({"block": {}, "job": j, "egress": {"reaches": True}, "expect": {"job_carries": True}})["job"] == "fail"
    assert v({"block": {}, "job": {**j, "heard": True, "state_after": "exited", "rc": 3}, "egress": {},
              "expect": {}})["job"] == "fail"


def test_a_personal_blocks_verdict_comes_from_its_node_alone():
    node = {"reached": True, "path": "direct", "start_s": 14.0, "start_from": "the scheduler's start", "ran": True,
            "submitted": True, "stopped": True, "confirmed": True, "why": ""}

    def block(n: dict | None, **block: Any) -> str:
        return steward_checks.verdicts({"kind": "personal", "node": n, "block": block, "egress": {}})["block"]

    assert block(node) == "pass"
    assert block({**node, "start_s": None, "start_from": None}) == "pass"   # its start not timed: still a pass
    assert block({**node, "reached": False}) == "fail"
    assert block({**node, "reached": None}) == "info"                      # its job never ran, or was never heard
    assert block({**node, "stopped": False}) == "fail"
    assert block({**node, "confirmed": False, "why": "no accounting"}) == "info"
    assert block(None) == "info"                                            # no block, or no word of it read
    # a facility route's is judged by the steward beside it, whatever a node said
    assert steward_checks.verdicts({"kind": "facility", "node": node, "block": {"mailbox": False,
                                    "why_none": "install_failed"}, "egress": {}})["block"] == "fail"


def test_the_dry_runs_expectations_come_from_the_registry():
    entries = manifest.seed_entries()
    anvil, anvil_mep = entries["anvil"].route("personal"), entries["anvil"].route("facility")
    e = steward_checks.expect(anvil, _cfg(), "shared", ssh=True)
    assert e.node_program is True and e.job_carries is True and e.node_exchange == "direct"
    one_core = manifest.RunsConfig(cap=manifest.Cap(0.5, "SU"), cores=1)
    one = steward_checks.expect(anvil, one_core, "shared", ssh=True)
    assert one.block_footprint is True and one.block_memory_mb == 1896
    fac = steward_checks.expect(anvil_mep, one_core, "shared", ssh=False)
    assert fac.node_program is False and fac.block_footprint is True   # one core: 1896 MB, over a block's 1456
    expanse = entries["expanse"].route("personal")
    # a personal route has no steward beside a worker pool: its node program is both
    small = steward_checks.expect(expanse, one_core, "debug", ssh=True)
    assert small.block_footprint is True and small.block_memory_mb == 2000 and small.block_default_mb == 1024
    assert "small" not in steward_checks.expect_words(small, ssh=True)
    delta = entries["delta"].route("personal")
    beside = steward_checks.expect(delta, one_core, "cpu", ssh=False)     # 1000 MB, and none added there (below)
    assert beside.block_footprint is False and beside.block_memory_mb == 1000
    assert "small" in steward_checks.expect_words(beside, ssh=False)
    # a one-core block asks its partition's block memory, as the product does with stewards on (#383): 2000 MB, only
    # where the product's rate rule bills it the same — the one thing a steward changes in a block's request
    raised = steward_checks.expect(delta, one_core, "cpu", ssh=True)
    assert raised.block_memory_mb == 2000 and raised.block_default_mb == 1000 and raised.block_rate_same is True
    said = steward_checks.bill_words(raised)
    assert "1000 → 2000 MB with stewards" in said and "at the same rate" in said and "the bill unchanged" in said
    assert "the bill as without them" in steward_checks.bill_words(one)   # Anvil: nothing added
    # a facility template takes whole GB: on Delta's `cpu` 2 GB would bill 2048 MB's share, so nothing is added there
    assert steward_checks.expect(delta, one_core, "cpu", ssh=False).block_rate is None
    assert steward_checks.expect(expanse, one_core, "shared", ssh=True).block_footprint is True
    tiny = manifest.RunsConfig(cap=manifest.Cap(0.09, "GPU-hours"), cores=5, gpus=1,
                               job=manifest.JobConfig(cores=1, gpus=1))
    d = steward_checks.expect(delta, tiny, "gpuA40x4-interactive", ssh=True)
    assert d.block_footprint is True and d.job_carries is True        # 1 core: 1000 MB, the carrier floor exactly
    low = manifest.RunsConfig(cap=manifest.Cap(0.09, "GPU-hours"), cores=5, gpus=1,
                              job=manifest.JobConfig(cores=1, gpus=1, memory_gb=0.5))
    d = steward_checks.expect(delta, low, "gpuA40x4-interactive", ssh=True)
    assert d.job_carries is False and d.job_memory_mb == 512           # under the 1000 MB carrier floor
    assert "will not be heard" in steward_checks.expect_words(d, ssh=True)
    polaris = entries["polaris"].route("personal")
    p = steward_checks.expect(polaris, manifest.RunsConfig(cap=manifest.Cap(0.09, "node-hours"), nodes=1), "debug",
                              ssh=True)
    # ALCF's proxy on Polaris personal (the user's call of 2026-12-16, on main since)
    assert p.block_footprint is True and p.node_exchange == "proxy" and p.node_proxy
    assert "through the facility's proxy" in steward_checks.expect_words(p, ssh=True)
    assert steward_checks.estimate(anvil, "SU", partition="shared", nodes=None, cores=3, gpus=None, whole=None,
                                   walltime="00:05:00") == pytest.approx(0.4)   # 3 cores × (5 + 3 min)
    expanse = manifest.seed_entries()["expanse"].route("personal")
    assert steward_checks.estimate(expanse, "SU", partition="debug", nodes=None, cores=1, gpus=None, whole=None,
                                   walltime="00:05:00") == pytest.approx(1.0)     # 0.14 by the clock; SDSC charges 1
    assert steward_checks.estimate(delta, "GPU-hours", partition="gpuA40x4-interactive", nodes=None, cores=5, gpus=1,
                                   whole=None, walltime="00:05:00") == pytest.approx(0.1333, abs=1e-3)
    assert steward_checks.estimate(polaris, "node-hours", partition="debug", nodes=1, cores=None, gpus=None,
                                   whole=None, walltime="00:03:00") == pytest.approx(0.1)


def test_the_sweeps_total_is_summed_per_unit_and_never_across_units():
    e = _expect()
    rows = [steward_checks.Planned("a (p)", "SU", 0.5, 0.25, 0.06, 0.05, e, True),
            steward_checks.Planned("a (f)", "SU", 0.5, None, None, None, e, False),
            steward_checks.Planned("d (p)", "GPU-hours", 0.09, 0.083, 0.06, 0.05, e, True)]
    t = steward_checks.totals(rows)
    assert t["SU"] == (pytest.approx(1.06), pytest.approx(0.8)) and t["GPU-hours"][0] == pytest.approx(0.15)
    assert steward_checks.over_total(rows) == []
    big = [*rows, steward_checks.Planned("x (p)", "SU", 1.0, 1.0, None, None, e, False)]
    assert steward_checks.over_total(big) == ["2.06 SU (estimate 1.8)"]


# --------------------------------------------------------------------------------------------- the job's config


def test_a_runs_block_takes_a_job_within_the_stewards_sweeps_limits():
    def parse(job: dict, gpu: bool = False) -> manifest.RunsConfig:
        return manifest._runs_block({"cap": "0.5 SU", "cores": 3, "job": job}, gpu, "x")

    j = parse({"cores": 1, "memory_gb": 2, "cap": "0.06 SU"}).job
    assert j == manifest.JobConfig(cap=manifest.Cap(0.06, "SU"), cores=1, memory_gb=2.0, walltime="00:03:00")
    assert manifest._runs_block({"cap": "0.5 SU"}, False, "x").the_job().cap == manifest.Cap(0.5, "SU")
    assert parse({"walltime": "00:05:00"}).job.walltime == "00:05:00"   # the shortest that ALCF's queues take
    for job, match in (({"walltime": "00:06:00"}, "walltime"), ({"cores": 5}, "cores"), ({"gpus": 1}, "opt-in"),
                       ({"cap": "0.1 node-hours"}, "block's unit"), ({"nodes": 2}, "unknown"),
                       ({"memory_gb": 64}, "memory_gb")):
        with pytest.raises(manifest.ManifestError, match=match):
            parse(job)
    assert parse({"gpus": 1, "cores": 2}, gpu=True).job.gpus == 1


# --------------------------------------------------------------------------------------------- the flag and the CLI


def test_the_flag_reaches_hpc_bridge_as_the_product_reads_it(tmp_path, monkeypatch):
    for k in ("HPC_BRIDGE_STATE_DIR", "CLAUDE_PLUGIN_DATA", "HPC_BRIDGE_SSH_CONTROL_DIR", "HPC_BRIDGE_TEST_GUARD",
              *run.OVERRIDES):
        monkeypatch.setenv(k, "x")   # restored after the test
    monkeypatch.setenv("HPC_BRIDGE_EXCHANGE_URL", "http://127.0.0.1:1/")
    run.isolate(tmp_path, str(tmp_path / "cm"), stewards=True)
    assert os.environ["HPC_BRIDGE_STEWARDS"] == "1" and "HPC_BRIDGE_EXCHANGE_URL" not in os.environ
    assert "HPC_BRIDGE_STEWARD_TEST_TOKEN_S" not in os.environ
    from hpc_bridge import config

    assert config.stewards() is True
    # by default the product's own default (on since 0.1.36): the variable dropped, whatever the shell had ("x", "0")
    run.isolate(tmp_path, str(tmp_path / "cm"))
    assert "HPC_BRIDGE_STEWARDS" not in os.environ and config.stewards() is config.STEWARDS_DEFAULT is True
    monkeypatch.setenv("HPC_BRIDGE_STEWARDS", "0")
    run.isolate(tmp_path, str(tmp_path / "cm"))
    assert run.stewards_on() is True
    run.isolate(tmp_path, str(tmp_path / "cm"), stewards=False)   # --no-stewards
    assert os.environ["HPC_BRIDGE_STEWARDS"] == "0" and config.stewards() is False and run.stewards_on() is False
    # the runner's session carries the flag as hpc-bridge reads it (config.stewards, from what isolate set) — never a
    # reading this process's server took at its import, before isolate
    from hpc_bridge import server

    monkeypatch.setattr(server, "STEWARDS", True)
    assert connects.HpcBridge().new_app().stewards is False
    run.isolate(tmp_path, str(tmp_path / "cm"))
    monkeypatch.setattr(server, "STEWARDS", False)
    app = connects.HpcBridge().new_app()
    assert app.stewards is True and app.telemetry is config.telemetry()


def test_node_telemetry_follows_the_product_and_the_maintainers_own_off_is_kept(tmp_path, monkeypatch):
    from hpc_bridge import config

    for k in ("HPC_BRIDGE_STATE_DIR", "CLAUDE_PLUGIN_DATA", "HPC_BRIDGE_SSH_CONTROL_DIR", "HPC_BRIDGE_TEST_GUARD",
              *run.OVERRIDES):
        monkeypatch.setenv(k, "x")   # restored after the test
    assert "HPC_BRIDGE_TELEMETRY" not in run.OVERRIDES
    monkeypatch.delenv("HPC_BRIDGE_TELEMETRY", raising=False)
    run.isolate(tmp_path, str(tmp_path / "cm"))
    app = connects.HpcBridge().new_app()
    assert app.stewards is True and app.telemetry is config.TELEMETRY_DEFAULT is True   # on, with the stewards
    monkeypatch.setenv("HPC_BRIDGE_TELEMETRY", "0")   # the maintainer's own: kept
    run.isolate(tmp_path, str(tmp_path / "cm"))
    assert os.environ["HPC_BRIDGE_TELEMETRY"] == "0"
    app = connects.HpcBridge().new_app()
    assert app.stewards is True and app.telemetry is False


MANIFEST_TEXT = """
facilities:
  - {id: anvil, name: Purdue Anvil, short: Anvil, org: Purdue, registry: anvil,
     routes: {facility: globus, personal: key}, levels: [connects, runs],
     needs: {facility: A project to charge and your Globus login, personal: A project to charge and an SSH key}}
"""
LOCAL_TEXT = """
facilities:
  anvil:
    accounts: {facility: cis999111, personal: cis999111}
    runs:
      facility: {partition: shared, cores: 3, cap: 0.5 SU}
      personal: {partition: shared, cores: 3, cap: 0.5 SU, job: {cores: 1, cap: 0.1 SU}}
"""


@pytest.fixture
def cli(tmp_path, monkeypatch):
    """The runner's CLI with its own manifest, local file and root, no SSH and no Globus: every remote step a fake
    (a worker in this process, hpc-bridge answered by `_FakeSteward`), the branch and the publish refused outright."""
    (tmp_path / "facilities.yaml").write_text(MANIFEST_TEXT)
    (tmp_path / "facilities.local.yaml").write_text(LOCAL_TEXT)
    for k in ("HPC_BRIDGE_STATE_DIR", "CLAUDE_PLUGIN_DATA", "HPC_BRIDGE_SSH_CONTROL_DIR", "HPC_BRIDGE_TEST_GUARD",
              *run.OVERRIDES):
        monkeypatch.setenv(k, "")
    monkeypatch.setattr(run, "keep_awake", lambda: False)
    monkeypatch.setattr(run, "globus_state", _globus())
    monkeypatch.setattr(workers, "START", workers.InThisProcess)

    def refused(*a: Any, **kw: Any) -> None:
        raise AssertionError("a stewards sweep touched the public branch")

    monkeypatch.setattr(run.branch, "prepare", refused)
    monkeypatch.setattr(run, "publish", refused)
    monkeypatch.setattr(run, "write_verifications", refused)
    fakes: list[_FakeSteward] = []

    class Api(_FakeSteward):
        def __init__(self) -> None:
            super().__init__()
            fakes.append(self)

        async def connect(self, app: Any, facility: str, **kw: Any) -> Any:
            self.kind = "facility" if facility == "anvil" else "personal"
            return await super().connect(app, facility, **kw)

        async def run_shell(self, app: Any, command: str) -> Any:   # the connects level's login checks
            if "sinfo" in command:
                return types.SimpleNamespace(phase="complete", exit_code=0, stdout="shared up 4-00:00:00 1/2/0/3 a\n",
                                             stderr_snippet="", notice=None)
            if "mybalance" in command:
                return types.SimpleNamespace(phase="complete", exit_code=0, stdout="", stderr_snippet="", notice=None)
            return await super().run_shell(app, command)

    monkeypatch.setattr(steward_checks, "StewardApi", Api)
    for knob in ("POLL_S", "COLD_POLL_S", "TEARDOWN_POLL_S"):
        monkeypatch.setattr(connects, knob, 0)
    for knob in ("HEARD_POLL_S", "END_POLL_S", "JOB_POLL_S", "INSTALL_POLL_S"):
        monkeypatch.setattr(steward_checks, knob, 0)
    args = ["--manifest", str(tmp_path / "facilities.yaml"), "--local", str(tmp_path / "facilities.local.yaml"),
            "--root", str(tmp_path / "root"), "--ssh-control-dir", str(tmp_path / "cm"), "--level", "runs"]
    return {"tmp": tmp_path, "args": args, "fakes": fakes}


def test_stewards_needs_the_runs_level_and_keeps_its_results_local(cli, capsys):
    base = cli["args"][:-2]
    assert run.main([*base, "--stewards"], ask=lambda p: "") == run.EXIT_REFUSED
    assert "--level runs" in capsys.readouterr().out
    for extra in (["--push"], ["--results", str(cli["tmp"] / "r")]):
        assert run.main([*cli["args"], "--stewards", *extra], ask=lambda p: "") == run.EXIT_REFUSED
        assert "LOCAL" in capsys.readouterr().out


def test_a_stewards_dry_run_says_each_block_its_job_the_spend_and_the_consent(cli, capsys, monkeypatch):
    monkeypatch.setattr(run, "globus_state", _globus(consent="missing"))
    assert run.main([*cli["args"], "--stewards", "--dry-run"], ask=lambda p: "") == run.EXIT_OK
    out = capsys.readouterr().out
    assert "hpc-bridge's stewards ON (--stewards: each route watched through them)" in out
    assert "+ one job: shared, 1 core, 00:03:00, cap 0.1 SU: `sleep 60; hostname`" in out
    assert "a steward never changes a job's request" in out
    assert "expected: block steward: one expected; the exchange: direct" in out                # the facility route's
    assert "expected: block steward: its own node program" in out                             # the personal route's
    assert "bill: no memory added by the stewards (the block holds 5688 MB): the bill as without them" in out
    assert "total SU: at most 1.1 (the caps), about 0.9 (the estimates)" in out   # each estimate + 3 min
    assert "--globus-login" in out and "Consent once, in your own terminal" in out
    assert "cis999111" not in out and "c********" in out
    assert not cli["fakes"]   # nothing remote


def test_a_plain_dry_run_has_the_products_stewards_on_and_says_what_they_do_to_each_bill(cli, capsys, monkeypatch):
    """The runner tests what ships: stewards on unless --no-stewards (the maintainer's shell does not decide it). With
    them on, each runs block says its steward and its bill — the stewards add nothing to it but a partition's block
    memory at the same rate — and the consent the exchange's scope needs; no job is run without --stewards."""
    monkeypatch.setattr(run, "globus_state", _globus(consent="missing"))
    monkeypatch.setenv("HPC_BRIDGE_STEWARDS", "0")   # dropped: the runner's default is the product's
    assert run.main([*cli["args"], "--dry-run"], ask=lambda p: "") == run.EXIT_OK
    out = capsys.readouterr().out
    assert "hpc-bridge's stewards ON (the product's default)" in out
    assert "expected: block steward: one expected; the exchange: direct" in out
    assert "expected: block steward: its own node program" in out
    assert "bill: no memory added by the stewards" in out and "+ one job" not in out
    assert "Stewards sweep, the spend" not in out
    assert "--globus-login" in out and "Consent once, in your own terminal" in out
    assert run.stewards_on() is True
    assert not cli["fakes"]


def test_no_stewards_turns_them_off_and_cannot_be_asked_with_stewards(cli, capsys, monkeypatch):
    monkeypatch.setattr(run, "globus_state", _globus(consent="missing"))
    assert run.main([*cli["args"], "--no-stewards", "--dry-run"], ask=lambda p: "") == run.EXIT_OK
    out = capsys.readouterr().out
    assert "hpc-bridge's stewards OFF (--no-stewards)" in out
    assert "bill:" not in out and "expected:" not in out
    assert "Consent once" in out   # its personal route's runs block needs the exchange's consent, stewards or not
    assert os.environ["HPC_BRIDGE_STEWARDS"] == "0" and run.stewards_on() is False
    assert run.main([*cli["args"], "--no-stewards", "--stewards", "--dry-run"], ask=lambda p: "") == run.EXIT_REFUSED
    assert "one or the other" in capsys.readouterr().out
    assert not cli["fakes"]


def test_a_stewards_sweep_without_the_consent_runs_nothing(cli, capsys, monkeypatch):
    monkeypatch.setattr(run, "globus_state", _globus(consent="missing"))
    assert run.main([*cli["args"], "--stewards"], ask=lambda p: "") == run.EXIT_REFUSED
    out = capsys.readouterr().out
    assert "--globus-login" in out and "Nothing was run." in out and out.count("Consent once") == 1
    assert not cli["fakes"]


def test_a_stewards_sweep_past_the_budget_stops_before_anything(cli, capsys):
    text = LOCAL_TEXT.replace("facility: {partition: shared, cores: 3, cap: 0.5 SU}",
                              "facility: {partition: shared, cores: 3, cap: 1.5 SU}")
    (cli["tmp"] / "facilities.local.yaml").write_text(text)
    assert run.main([*cli["args"], "--stewards"], ask=lambda p: "") == run.EXIT_REFUSED
    out = capsys.readouterr().out
    assert "STOP: the caps sum past 2 in a unit (2.1 SU" in out and "Nothing was run." in out
    assert not cli["fakes"]
    assert run.main([*cli["args"], "--stewards", "--dry-run"], ask=lambda p: "") == run.EXIT_OK
    assert "Nothing would run." in capsys.readouterr().out


def test_a_stewards_sweep_end_to_end_keeps_everything_local(cli, capsys):
    code = run.main([*cli["args"], "--stewards"], ask=lambda p: "")
    out = capsys.readouterr().out
    assert code == run.EXIT_OK, out
    root = cli["tmp"] / "root"
    saved = sorted((root / run.STEWARDS_DIR).glob("*.json"))
    assert len(saved) == 1 and saved[0].stat().st_mode & 0o777 == 0o600
    assert not (root / "results").exists() or not list((root / "results").glob("*.json"))
    data = json.loads(saved[0].read_text())
    assert data["stewards"] is True and {r["route"] for r in data["routes"]} == {"facility", "personal"}
    personal = next(r for r in data["routes"] if r["route"] == "personal")
    assert personal["verdict"]["block"] == "pass" and personal["verdict"]["job"] == "pass"
    assert personal["node"]["reached"] is True and personal["node"]["confirmed"] is True
    assert "its first answer came 14 s after its job began" in out
    facility = next(r for r in data["routes"] if r["route"] == "facility")
    assert facility["verdict"]["block"] == "pass" and facility["job"] is None
    assert "raw" not in personal                              # what hpc-bridge said stays in the log
    assert "cis999111" not in saved[0].read_text()            # scrubbed
    assert "Stewards, per route:" in out and "anvil (personal): job PASS" in out
    logs = {p.name: json.loads(p.read_text()) for p in (root / "logs").rglob("anvil-*-runs.json")}
    assert logs["anvil-personal-runs.json"]["node"]["reached"] is True   # and in the sweep's own log
    assert logs["anvil-facility-runs.json"]["node"] is None


def test_a_workers_outcome_carries_its_steward_and_node_evidence_back_as_json(tmp_path):
    p = run.Planned(manifest.Facility("anvil", "Purdue Anvil", "anvil", (manifest.Route("personal", "key"),),
                                      ("connects", "runs"), 0), manifest.Route("personal", "key"), "runs",
                    _target())
    job = workers.Job("anvil", [p], set(), "s", tmp_path, run.scrub.Scrubber(), True, True)
    o = connects.Outcome("pass", "x", stewards={"verdict": {"block": "pass"}, "block": {"heard": True}},
                         node={"reached": True, "path": "direct", "start_s": 14})
    back = workers.result_from(job, workers.result_text(job, workers.Result([(p, o)])))
    assert back.done[0][1].stewards == {"verdict": {"block": "pass"}, "block": {"heard": True}}
    assert back.done[0][1].node == {"reached": True, "path": "direct", "start_s": 14}


def test_globus_login_is_hpc_bridges_own_and_only_ever_the_maintainers_to_run():
    class Flow:
        app_factory = object()   # a test's flow: no real identity read (login_gate.consent_state)

        def __init__(self, required: list[bool], mode: str = "browser", state: str = "done") -> None:
            self.required, self.mode, self.state, self.error = required, mode, state, None

        def login_required(self) -> bool:
            return self.required.pop(0)

        def check_stored_login(self, *, force_refresh: bool = False) -> tuple[str, None]:
            assert force_refresh   # current, by a real refresh (tests/test_train_c_live_consents.py)
            return "works", None

        def start(self) -> Any:
            return types.SimpleNamespace(mode=self.mode, login_url="https://auth.globus.org/x")

        def wait(self, s: float) -> str:
            return self.state

        def complete_with_code(self, code: str) -> None:
            raise RuntimeError("bad code")

        def status(self) -> str:
            return self.state

    said: list[str] = []
    assert run.globus_sign_in(stewards=True, flow=Flow([False]), consent=Flow([False]), out=said.append) == run.EXIT_OK
    assert said == ["Your Globus login and consents are current, everything this sweep needs: nothing to do."]
    assert run.globus_sign_in(stewards=True, flow=Flow([True, False]), consent=Flow([True, False]),
                              out=said.append) == run.EXIT_OK
    assert any("Academy exchange" in s for s in said)
    assert run.globus_sign_in(stewards=True, flow=Flow([True], mode="paste"), consent=Flow([]), out=said.append,
                              ask=lambda p: "x") == run.EXIT_REFUSED
    # the exchange's consent is a login of its own (optional in hpc-bridge, vault Planned/Stewards.md §8, B): with the
    # login held only it is asked, and with stewards off never
    said.clear()
    assert run.globus_sign_in(stewards=True, flow=Flow([False]), consent=Flow([True, False]),
                              out=said.append) == run.EXIT_OK
    assert any("the Academy exchange's consent" in s for s in said)
    assert not any("hpc-bridge's own login" in s for s in said)
    assert run.globus_sign_in(stewards=False, flow=Flow([False]), consent=Flow([]), out=said.append) == run.EXIT_OK
    # the sweep never calls it: only `--globus-login`, which runs nothing else
    tree = ast.parse((LIVE / "run.py").read_text())
    callers = [n for n in ast.walk(tree) if isinstance(n, ast.Call) and getattr(n.func, "id", None) == "globus_sign_in"]
    assert len(callers) == 1
