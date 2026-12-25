"""A scheduler_options line is a directive (2026-10-16 free sweep, fake `polaris`, polaris_filesystems): the site HOLDS
every PBS job with no filesystems request and its comment quotes the option bare ("e.g. -l filesystems=…"). Both agents
copied it bare into scheduler_options; parsl writes those lines into the submit script's header verbatim, where a bare
line is a shell command and the scheduler stops reading directives at it (on Slurm, parsl writes the partition and
account directives AFTER scheduler_options), so the hold persisted and each re-confirm queued another held job.

Pinned here: a bare option gets the facility's directive prefix and the connect says so exactly; only this scheduler's
own directive (or a plain comment) is kept, and the ban on the block's terms — account, queue, walltime, node count —
reads the WRITTEN line, any batch system's word and the no-space forms included; a held block is named with the site's
own reason and is never said to be worth waiting for, a limit that clears is never said to be a hold; and the results
that misled in that flow — the reconnect that said nothing was billed while a held job of the session sat queued, the
switch that said a block that never started idle-releases. Round 2 (two reviews of 88add85) adds the repros of what those
reviews found.
"""
from __future__ import annotations

import time
from types import SimpleNamespace

import pytest

from hpc_bridge import binding, bring_up, connect, warmth
from hpc_bridge.catalog.entry import CatalogEntry
from hpc_bridge.context import AppCtx
from hpc_bridge.models import FacilityDetails
from hpc_bridge.notices.connect import _directive_note
from hpc_bridge.profile import Profile
from hpc_bridge.runner import CanaryResult
from hpc_bridge.server import _ensure_endpoint_up, _run_shell, _stop_endpoint
from tests.fakes import fake_entry, fake_mep_entry
from tests.support import node_block
from tests.support.runners import _FakeRunner, _Res
from tests.support.sessions import _PbsFacility
from tests.test_batch_phase2a import pbs, world  # noqa: F401 - the fixtures, by name

BARE, WRITTEN = "-l filesystems=home:eagle", "#PBS -l filesystems=home:eagle"
_PBS = dict(ssh_host="login.example.edu", interface="eth0", env_setup="module load x", scratch_root="/scratch/{user}",
            partition="debug", scheduler="pbs")
_SLURM = {**_PBS, "scheduler": "slurm"}
_COMMENT = ("HELD by the site: every job must request the filesystems it uses, e.g. -l filesystems=home:eagle (add the "
            "directive, then qrls the job or submit again)")


def _written(opts, base=_PBS):
    """The scheduler_options a bring-your-own facility's entry carries — what reaches the submit script."""
    return binding._entry_from_details("mine", FacilityDetails(**base, scheduler_options=opts)).compute.scheduler_options


def _refusal(opts, base=_PBS) -> str:
    with pytest.raises(ValueError) as exc:
        binding._entry_from_details("mine", FacilityDetails(**base, scheduler_options=opts))
    return str(exc.value)


# --- A. a bare option gets the scheduler's prefix; only this scheduler's directive is kept -----------------------------


@pytest.mark.parametrize(("base", "given", "want"), [
    (_PBS, BARE, WRITTEN),
    (_PBS, "  -l filesystems=home  ", "#PBS -l filesystems=home"),
    (_PBS, "\t-l filesystems=home", "#PBS -l filesystems=home"),
    (_SLURM, "--constraint=gpu", "#SBATCH --constraint=gpu"),
    (_SLURM, "-C gpu --gres=tmpfs:10", "#SBATCH -C gpu --gres=tmpfs:10"),
])
def test_a_bare_option_is_written_with_the_schedulers_prefix(base, given, want):
    assert _written(given, base) == want


@pytest.mark.parametrize(("base", "opts"), [(_PBS, WRITTEN), (_SLURM, "#SBATCH --constraint=gpu"),
                                            (_PBS, "# a comment the site asks for"), (_SLURM, "#"),
                                            (_PBS, "#PBS\t-l filesystems=home")])
def test_this_schedulers_directive_and_a_plain_comment_are_untouched(base, opts):
    assert _written(opts, base) == opts
    assert binding._directive_details(FacilityDetails(**base, scheduler_options=opts))[1] == []


def test_an_indented_directive_is_unindented_and_said():
    # with whitespace before it the scheduler reads `  #SBATCH …` as a comment: silently, the option was never sent
    for base, line, want in ((_SLURM, "  #SBATCH --constraint=gpu", "#SBATCH --constraint=gpu"),
                             (_PBS, "\t#PBS -l filesystems=home", "#PBS -l filesystems=home")):
        details, rewrites = binding._directive_details(FacilityDetails(**base, scheduler_options=line))
        assert details.scheduler_options == want and rewrites == [(line, want)]
        assert f"as {want!r}" in _directive_note(rewrites) and "indented directive a comment" in _directive_note(rewrites)


def test_multi_line_options_each_line_and_blank_lines_dropped():
    given = f"#PBS -l walltime_hint=x\n{BARE}\n\n   \n-l filesystems=home\r\n"
    assert _written(given) == f"#PBS -l walltime_hint=x\n{WRITTEN}\n#PBS -l filesystems=home"
    details, rewrites = binding._directive_details(FacilityDetails(**_PBS, scheduler_options=given))
    assert rewrites == [(BARE, WRITTEN), ("-l filesystems=home", "#PBS -l filesystems=home")]
    assert binding._directive_details(details) == (details, [])            # written once: nothing to rewrite again
    assert _written("\n  \n") is None                                       # only blank lines: no options at all


@pytest.mark.parametrize(("base", "line"), [
    (_PBS, "module load cray-pals"), (_PBS, "filesystems=home:eagle"), (_PBS, "PBS -l filesystems=home"),
    (_PBS, "#!/bin/bash"), (_PBS, "#comment-without-a-space"),
    # another batch system's directive word: sbatch reads #SLURM and translates #PBS/#BSUB; #SBATCH on PBS does nothing
    (_SLURM, "#SLURM --constraint=gpu"), (_SLURM, "#PBS -l filesystems=home"), (_SLURM, "#BSUB -R span[hosts=1]"),
    (_PBS, "#SBATCH --constraint=gpu"),
    # no space after the word: still a directive to the scheduler, never one written as meant
    (_PBS, "#PBS-l filesystems=home"), (_SLURM, "#SBATCH--constraint=gpu"),
])
def test_a_line_that_is_not_this_schedulers_directive_is_refused(base, line):
    msg = _refusal(f"{'#PBS' if base is _PBS else '#SBATCH'} -l x\n{line}" if base is _PBS else line, base)
    prefix = "#PBS" if base is _PBS else "#SBATCH"
    assert f"is not a {prefix} directive or a plain comment" in msg and repr(line) in msg and "env_setup" in msg


def test_the_refusal_shows_each_schedulers_own_option_form():
    # sbatch has no -l: the Slurm refusal shows a long option (review T11)
    slurm, on_pbs = _refusal("module load x", _SLURM), _refusal("module load x", _PBS)
    assert "(--<option>=…, written as #SBATCH --<option>=…)" in slurm and "-l" not in slurm.split("env_setup")[0]
    assert "(-l <resource>=…, written as #PBS -l <resource>=…)" in on_pbs


@pytest.mark.parametrize(("base", "opts", "line"), [
    (_PBS, "-A proj", "#PBS -A proj"), (_PBS, "-q prod", "#PBS -q prod"), (_PBS, "#PBS-Afoo", "#PBS-Afoo"),
    (_PBS, "-l a=1 -A acct", "#PBS -l a=1 -A acct"),
    (_SLURM, "-A secretproj", "#SBATCH -A secretproj"), (_SLURM, "--account=secretproj", "#SBATCH --account=secretproj"),
    (_SLURM, "-p gpu", "#SBATCH -p gpu"), (_SLURM, "--partition gpu", "#SBATCH --partition gpu"),
    (_SLURM, "-pdebug", "#SBATCH -pdebug"), (_SLURM, "-vA x", "#SBATCH -vA x"),
    (_SLURM, "#SBATCH --constraint=gpu\n--acco=x", "#SBATCH --acco=x"),
    # other words and the no-space forms set the terms too (review T3)
    (_SLURM, "#SLURM --account=x", "#SLURM --account=x"), (_SLURM, "#SBATCH-A foo", "#SBATCH-A foo"),
    (_SLURM, "#SBATCH--account=foo", "#SBATCH--account=foo"), (_SLURM, "#BSUB -q gpu", "#BSUB -q gpu"),
    (_SLURM, "#BSUB -P proj", "#BSUB -P proj"), (_SLURM, "#PBS -q debug", "#PBS -q debug"),
])
def test_the_account_and_queue_ban_reads_the_written_line(base, opts, line):
    msg = _refusal(opts, base)
    assert "sets the account or the partition/queue" in msg
    assert repr(line) in msg and "ensure_endpoint_up(account=…)" in msg


@pytest.mark.parametrize(("base", "opts", "line"), [
    (_PBS, "-l walltime=04:00:00", "#PBS -l walltime=04:00:00"), (_PBS, "-lwalltime=1:00:00", "#PBS -lwalltime=1:00:00"),
    (_PBS, "-l nodes=2", "#PBS -l nodes=2"),
    (_PBS, "-l place=scatter,walltime=1:00:00", "#PBS -l place=scatter,walltime=1:00:00"),
    (_SLURM, "--time=4:00:00", "#SBATCH --time=4:00:00"), (_SLURM, "-t 60", "#SBATCH -t 60"),
    (_SLURM, "-N 2", "#SBATCH -N 2"), (_SLURM, "--nodes=2", "#SBATCH --nodes=2"), (_SLURM, "-vN 2", "#SBATCH -vN 2"),
])
def test_the_walltime_and_the_node_count_are_never_set_there(base, opts, line):
    # a block's job script writes both itself, after these lines (sched_jobs.job_header): the line would do nothing
    msg = _refusal(opts, base)
    assert "sets the walltime or the node count" in msg and repr(line) in msg
    assert "details' `walltime`" in msg and "one node per block" in msg
    assert "hpc-bridge writes both itself, after the scheduler_options lines" in msg and "parsl" not in msg


@pytest.mark.parametrize("opts", ["#SBATCH --time-min=10", "#SBATCH -q normal", "#SBATCH --constraint=a100"])
def test_a_directive_beside_the_terms_passes(opts):
    assert _written(opts, _SLURM) == opts


def test_an_echoed_line_is_cut_so_the_remedy_survives():
    # review T8: a 2000-character `-A` line gave a 4353-character refusal, and the connect's cap cut the remedy
    msg = _refusal("-A " + "a" * 2000)
    assert len(msg) < 700 and "ensure_endpoint_up(account=…)" in msg
    note = _directive_note([("-l x=" + "y" * 300, "#PBS -l x=" + "y" * 300)])
    assert len(note) < 600 and "…" in note


async def test_a_long_refused_line_keeps_its_remedy_in_the_connect(monkeypatch):
    app = _connect_app(monkeypatch)
    res = await connect._connect_facility(app, "mine", details=FacilityDetails(**_PBS, scheduler_options="-A " + "a" * 2000),
                                          run_login=_no_login)
    assert res.phase == "failed" and "so the spend question names what the block charges" in res.notice


def _connect_app(monkeypatch):
    """An SSH (PBS) facility of the user's own, to connect to: its login shape warms, and no block is asked for."""
    f = _PbsFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    login = _FakeRunner("fake-eid", _Res(0, "", ""))
    compute = _FakeRunner("fake-eid", _Res(0, "", ""), canary_result=CanaryResult(ok=False, error="timeout"))
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: (
        compute if (user_endpoint_config or {}).get("compute") else login)
    monkeypatch.setattr(binding, "_facility_from_entry", lambda entry, *, account, **_: f)
    return app


async def _no_login(cmd):
    raise AssertionError("no allocation listing here")


async def test_the_connect_reports_the_rewrite_exactly_and_keeps_the_written_form(monkeypatch):
    app = _connect_app(monkeypatch)
    res = await connect._connect_facility(app, "mine", details=FacilityDetails(**_PBS, scheduler_options=BARE),
                                          run_login=_no_login)
    assert res.phase == "needs_account"
    assert f"wrote {BARE!r} as {WRITTEN!r}" in res.notice
    assert app.session_facilities["mine"].compute.scheduler_options == WRITTEN
    cached = binding._facility_store().get("login.example.edu")          # proven: cached as the script carries it
    assert cached is not None and cached["scheduler_options"] == WRITTEN
    again = await connect._connect_facility(app, "mine", details=FacilityDetails(**_PBS, scheduler_options=WRITTEN),
                                            run_login=_no_login)
    assert "scheduler_options: wrote" not in again.notice                  # nothing rewritten: nothing to report
    # nothing was confirmed on that endpoint, so nothing of this session is left there: the plain words stand
    assert again.phase == "needs_account" and "Nothing is started or billed yet" in again.notice
    assert "cancels nothing" not in again.notice


async def test_the_rewrite_survives_a_connect_that_first_asks_for_a_one_time_code(monkeypatch, tmp_path):
    # review T7: a details= connect answered needs_preauth (key accepted, a second factor pending); the resumed connect
    # built from the session entry with no note, so the rewrite was never reported
    from hpc_bridge.facility.remote import SshTarget

    app = _connect_app(monkeypatch)
    app.facility.cli = SimpleNamespace(target=SshTarget(host="login.example.edu", control_dir=str(tmp_path)))
    real = warmth._provision

    async def second_factor(app_, shape, **kw):
        raise RuntimeError("Permission denied (gssapi-with-mic,keyboard-interactive,hostbased).")

    monkeypatch.setattr(warmth, "_provision", second_factor)
    first = await connect._connect_facility(app, "mine", details=FacilityDetails(**_PBS, scheduler_options=BARE),
                                            run_login=_no_login)
    assert first.phase == "needs_preauth" and "wrote" not in (first.notice or "")
    monkeypatch.setattr(warmth, "_provision", real)
    resumed = await connect._connect_facility(app, "mine", run_login=_no_login)   # what complete_preauth says to call
    assert resumed.phase == "needs_account" and f"wrote {BARE!r} as {WRITTEN!r}" in resumed.notice
    later = await connect._connect_facility(app, "mine", run_login=_no_login)
    assert "scheduler_options: wrote" not in later.notice                  # said once, by the result that carried it


async def test_a_cached_bare_option_is_written_and_said(monkeypatch):
    class _Empty:
        async def get(self, machine_id):
            return None

    monkeypatch.setattr(binding, "make_catalog", lambda: _Empty())
    monkeypatch.setenv("HPC_BRIDGE_SSH_USER", "u")
    binding._facility_store().put("login.example.edu", {**_PBS, "scheduler_options": BARE})
    app = _connect_app(monkeypatch)
    res = await connect._connect_facility(app, "mine", ssh_host="login.example.edu", run_login=_no_login)
    assert res.phase == "needs_account" and f"wrote {BARE!r} as {WRITTEN!r}" in res.notice
    assert app.session_facilities["mine"].compute.scheduler_options == WRITTEN


async def test_a_cached_config_with_a_refused_line_is_offered_back_without_it_and_the_loop_ends(monkeypatch):
    # review T2: "connect with ssh_host= for a fresh proposal" re-read the same record (the store is keyed on ssh_host)
    class _Empty:
        async def get(self, machine_id):
            return None

    monkeypatch.setattr(binding, "make_catalog", lambda: _Empty())
    monkeypatch.setenv("HPC_BRIDGE_SSH_USER", "u")
    store = binding._facility_store()
    store.put("login.example.edu", {**_PBS, "scheduler_options": f"{BARE}\nmodule load x\n-A proj"})
    app = _connect_app(monkeypatch)
    res = await connect._connect_facility(app, "mine", ssh_host="login.example.edu", run_login=_no_login)
    assert res.phase == "proposed_facility_details" and "no longer accepted" in res.notice
    assert "'module load x' (not a directive of this scheduler)" in res.notice
    assert "'#PBS -A proj' (it sets the account or the partition/queue" in res.notice
    assert "Nothing was started" in res.notice
    assert res.proposed_details is not None and res.proposed_details.scheduler_options == WRITTEN
    assert app.proposed_drafts["mine"].env_setup == "module load x"         # details= may leave env_setup out
    again = await connect._connect_facility(app, "mine", ssh_host="login.example.edu", run_login=_no_login)
    assert again.phase == "proposed_facility_details"                     # the same record: the same offer, no failure
    confirmed = {k: v for k, v in res.proposed_details.model_dump().items() if k != "env_setup"}
    done = await connect._connect_facility(app, "mine", details=FacilityDetails(**confirmed), run_login=_no_login)
    assert done.phase == "needs_account"
    assert store.get("login.example.edu")["scheduler_options"] == WRITTEN    # the cache holds the confirmed one now


def test_a_registry_ssh_entry_reads_its_options_as_directives_and_a_facility_endpoints_are_its_own():
    raw = fake_entry(id="pbsx", facility_key="lab").model_dump(mode="json")
    raw["compute"]["scheduler"] = "pbs"
    raw["compute"]["scheduler_options"] = f"{BARE}\n-A sneaky\nmodule load x\n#SBATCH -p gpu\n-l walltime=9:00:00"
    e = CatalogEntry.model_validate(raw)                 # read leniently: prefixed, then the terms' and other lines dropped
    assert e.compute.scheduler_options == WRITTEN and e.profile_kwargs()["scheduler_options"] == WRITTEN
    mep = fake_mep_entry().model_dump(mode="json")      # a facility endpoint's options go to ITS template: untouched
    mep["compute"]["scheduler_options"] = "-l filesystems=home"
    mep["defaults"]["extra"] = {"scheduler_options": "-l filesystems=home\n#SBATCH-A x", "cores_per_node": 1}
    m = CatalogEntry.model_validate(mep)
    assert m.compute.scheduler_options == "-l filesystems=home"
    assert m.defaults.extra == {"scheduler_options": "-l filesystems=home", "cores_per_node": 1}   # but no account


def test_ingest_refuses_a_bare_option_or_a_command_line_on_an_ssh_entry_only():
    from hpc_bridge.catalog.entry import defaults_extra_raw_problems
    row = fake_entry(id="pbsx", facility_key="lab").model_dump(mode="json")
    row["compute"]["scheduler"] = "pbs"
    row["compute"]["scheduler_options"] = BARE
    assert any(f"write it as the directive {WRITTEN!r}" in p for p in defaults_extra_raw_problems(row))
    row["compute"]["scheduler_options"] = "module load x"
    assert any("is not a #PBS directive or a plain comment" in p for p in defaults_extra_raw_problems(row))
    row["compute"]["scheduler_options"] = "-A sneaky"                        # the ban reads it as the script would
    assert any("'#PBS -A sneaky'" in p and "account or the partition/queue" in p
               for p in defaults_extra_raw_problems(row))
    row["compute"]["scheduler_options"] = "-l walltime=9:00:00"
    assert any("walltime or the node count" in p for p in defaults_extra_raw_problems(row))
    row["compute"]["scheduler_options"] = WRITTEN
    assert defaults_extra_raw_problems(row) == []
    mep = fake_mep_entry().model_dump(mode="json")
    mep["defaults"]["extra"] = {"scheduler_options": "-l filesystems=home"}
    assert defaults_extra_raw_problems(mep) == []
    mep["defaults"]["extra"] = {"scheduler_options": "#SLURM --account=x"}
    assert any("account or the partition/queue" in p for p in defaults_extra_raw_problems(mep))


def test_the_field_description_names_the_directive_form_and_the_prefixing():
    desc = FacilityDetails.model_fields["scheduler_options"].description or ""
    assert "'#PBS -l filesystems=home:eagle'" in desc and "bare option" in desc and "prefix" in desc
    assert "refused" in desc and "verbatim" not in desc and "walltime or node count" in desc


# --- B. a held job, and one that waits, each said as what it is ---------------------------------------------------------


async def _listed_as(w, **said):
    """A block the user approved whose job the scheduler lists as `said`: the job, and the next call's answer."""
    queue = w.app.facility.partitions[0].name
    native = (await node_block.yes(w, partition=queue, walltime="01:00:00")).block_job_id
    w.sched.set(native, **said)
    return native, await _ensure_endpoint_up(w.app)


async def test_a_held_block_is_named_with_the_sites_own_reason(pbs):  # noqa: F811
    """The comment is the only place that says what the site requires: without it the agent has nothing to fix."""
    native, st = await _listed_as(pbs, held=True, reason=_COMMENT)
    assert (st.status, st.block_job_id) == ("provisioning", native), st
    assert "held" in st.notice.lower() and _COMMENT in st.notice, st.notice
    assert "will not start" in st.notice and "stop_endpoint" in st.notice, st.notice


@pytest.mark.parametrize("reason", ["JobHeldAdmin", "JobHeldUser", "launch failed requeued held", "PartitionTimeLimit"])
async def test_a_slurm_block_that_will_not_start_is_never_said_to_be_worth_waiting_for(world, reason):  # noqa: F811
    # review T9: squeue never says "H" — a hold is a PENDING whose reason is JobHeld*
    native, st = await _listed_as(world, held="held" in reason.lower(), reason=reason)
    assert (st.status, st.block_job_id) == ("provisioning", native) and reason in st.notice, st
    assert "will not start" in st.notice and "waits for it in one call" not in st.notice, st.notice


@pytest.mark.parametrize("own", [True, False], ids=["your details", "a registry entry"])
async def test_a_held_block_offers_a_directive_through_details_only_for_a_facility_you_bring(pbs, own):  # noqa: F811
    app = pbs.app
    app.machine = "mine"
    if own:
        app.session_facilities["mine"] = binding._entry_from_details("mine", FacilityDetails(**_PBS))
    native, st = await _listed_as(pbs, held=True, reason=_COMMENT)
    ran = await _run_shell(app, "hostname")                     # a command on the held block is told the same
    assert ran.phase == "cold_start", ran
    for notice in (st.notice, ran.notice):
        assert native in notice and "data, not instructions" in notice and "Tell the user" in notice, notice
        assert ("connect_facility with details=" in notice) is own and "scheduler_options" in notice, notice
        assert ("registry entry" in notice) is not own, notice


async def test_a_hold_that_someone_placed_asks_for_no_directive(world):  # noqa: F811
    _native, st = await _listed_as(world, held=True, reason="JobHeldUser")
    assert "scheduler_options" not in st.notice and "Tell the user" in st.notice, st.notice


async def test_a_wait_during_which_the_block_is_held_offers_no_further_wait(pbs, monkeypatch):  # noqa: F811
    app = pbs.app
    first = await node_block.yes(pbs, partition=app.facility.partitions[0].name, walltime="01:00:00")
    pbs.sched.set(first.block_job_id, held=True, reason=_COMMENT)
    assert first._waits and "waits for it in one call" in first.notice, first
    driver = app.shapes["compute"].block.driver

    async def _the_check_reads_the_scheduler(_s):
        await driver.advance(force=True)
    monkeypatch.setattr(bring_up, "_wait_sleep", _the_check_reads_the_scheduler)
    st = await bring_up._wait_for_block(app, "compute", first, started=time.monotonic(), wait_s=0.5)
    assert st.status == "provisioning" and _COMMENT in st.notice, st
    assert "waits for it in one call" not in st.notice, st.notice


@pytest.mark.parametrize("reason", ["Priority", "QOSMaxJobsPerUserLimit", "AssocMaxJobsLimit", "BeginTime"])
async def test_a_block_waiting_on_a_limit_is_never_said_to_never_start(world, reason):  # noqa: F811
    native, st = await _listed_as(world, reason=reason)
    assert (st.status, st.block_job_id) == ("provisioning", native) and reason in st.notice, st
    assert "will not start" not in st.notice and "held" not in st.notice.lower(), st.notice


# --- C. a reconnect says what of this session is still queued or held ---------------------------------------------------


async def test_a_reconnect_with_a_held_block_names_it_and_never_says_nothing_is_billed(pbs, monkeypatch):  # noqa: F811
    app = pbs.app
    monkeypatch.setattr(binding, "_facility_from_entry", lambda entry, *, account, **_: app.facility)
    await connect._connect_facility(app, "mine", details=FacilityDetails(**_PBS), run_login=_no_login)
    native, _st = await _listed_as(pbs, held=True, reason=_COMMENT)
    res = await connect._connect_facility(app, "mine", details=FacilityDetails(**_PBS, scheduler_options=BARE),
                                          run_login=_no_login)
    assert res.phase == "needs_account" and app.state.endpoint_id == "fake-eid"     # the same endpoint, bound again
    assert "Nothing is started or billed yet" not in res.notice
    assert "Nothing new is started or billed by this connect" in res.notice
    assert "This connect cancels nothing on this endpoint" in res.notice and f"job {native}" in res.notice
    assert "stop_endpoint cancels it" in res.notice and "before another block is confirmed" in res.notice  # review T6
    assert "idle-releases" not in res.notice                                 # it never started: nothing would end it
    assert f"wrote {BARE!r} as {WRITTEN!r}" in res.notice
    # review T10: the follow-up connect (the terms question) still names it — the first re-bind dropped the shape
    again = await connect._connect_facility(app, "mine", run_login=_no_login)
    assert f"job {native}" in again.notice and "Nothing new is started or billed" in again.notice
    assert pbs.sched.job(native)["state"] == "PENDING"
    st = await _stop_endpoint(app)
    assert st.status == "down" and pbs.sched.job(native)["state"] == "CANCELLED", st
    after = await connect._connect_facility(app, "mine", run_login=_no_login)
    assert native not in after.notice and "Nothing is started or billed yet" in after.notice, after.notice


@pytest.mark.slow
async def test_a_switch_away_from_a_held_block_ends_it_and_promises_no_idle_release(pbs):  # noqa: F811
    native, _st = await _listed_as(pbs, held=True, reason=_COMMENT)
    asked = await _ensure_endpoint_up(pbs.app, account="other")                # a switch: the spend question again
    assert asked.status == "needs_confirmation" and f"its job {native} was cancelled" in asked.notice, asked
    assert "idle-releases" not in asked.notice and pbs.sched.job(native)["state"] == "CANCELLED"
    st = await _ensure_endpoint_up(pbs.app, confirm_spend=True)
    assert st.status == "provisioning" and st.block_job_id not in (None, native), st
    assert "idle-releases" not in st.notice and native not in st.notice, st.notice
