"""Batch phase 3b, fix round 2 (the second review, of fd2a5ea; vault `Planned/Batch and swarm execution.md`, "Phase 3b,
fix round 2"). Each test is red on fd2a5ea for the reason its docstring names, and green after.

1. The late hold was campaign-wide: one near-end block's bounce stopped sends to every block for its idle release + 30 s
   — longer than a healthy block's own idle release, so it idled out and the next row queued for a new one. Now the
   pool holds only while EVERY block it knows of is near its end.
2. The template reader's inline branch read YAML comments (`# e.g. {max_blocks: 10}` → 10).
3. `after_stop_facility` patched the stop's own sentence with str.replace; the answer is composed explicitly now.
4. A closed facility campaign's cancel read "closed at its deadline. its reservation ended…".
5. Answers say "each row checks its block's remaining walltime", not the field's name.
"""
from __future__ import annotations

import time

from tests.test_campaign_phase3b import PPOOL, REAL_TEMPLATE, _opened, _polaris, _polaris_entry, _rows, _sent
from tests.test_campaign_phase3b_r1 import DRAIN_LINE, _clock, _ends_in, _with_block_seen


async def test_a_near_end_block_holds_nothing_back_while_another_block_of_the_pool_is_healthy(tmp_path, monkeypatch):
    """Red on fd2a5ea: block 5151's bounce held every send for min(its 100 s left, 60 s idle + 30 s) — block 5150, with
    most of its walltime left, got nothing and idled out. Now the pool holds only while every block it knows of is near
    its end: 5150 is healthy, so the rows are sent again at the next pass."""
    from hpc_bridge import server

    app = await _polaris(tmp_path, monkeypatch, template=REAL_TEMPLATE.replace(DRAIN_LINE, ""),
                         entry=_polaris_entry("slurm"), job="5150")
    _ask, out = await _opened(app, {**PPOOL, "max_idletime": 60})
    cid = out.campaign.campaign_id
    now = _clock(monkeypatch)
    first = await _rows(app, cid, n=2)                    # block 5150: 900 s left, its rows run
    for _ in range(4):
        await server._status(app, first.batch_id)
    block = app.runners.block
    block.job = "5151"
    _ends_in(app, 100)                                    # block 5151: too near its end for a 60 s row
    late = await _rows(app, cid, n=2)
    await server._status(app, late.batch_id)
    cst = await server._status(app, cid)
    assert "Block 5151 had" in (cst.notice or "") and "sends nothing before" not in (cst.notice or ""), cst.notice
    sent = _sent(app)
    now[0] += 31
    await server._status(app, late.batch_id)
    assert _sent(app) > sent, "block 5150 is healthy: the pool keeps sending"


def test_the_inline_reader_ignores_yaml_comments():
    """Red on fd2a5ea: `# e.g. {max_blocks: 10}` was read as a second value of max_blocks (10). (The render that
    replaced the regex reader reads the YAML as the endpoint does: a comment is never a value, an inline mapping is.)"""
    from hpc_bridge import template_render, uep_template

    text = "engine:\n  # e.g. {max_blocks: 10}\n  provider:\n    max_blocks: {{ max_blocks | default(1) }}\n"
    assert uep_template.read(template_render.render(text, {}), "max_blocks", None) == 1
    inline = "engine:\n  job_status_kwargs: {max_idletime: 30}  # was {max_idletime: 600}\n"
    assert uep_template.read(template_render.render(inline, {}), "max_idletime", None) == 30


async def test_the_stop_answer_is_composed_not_patched(tmp_path, monkeypatch):
    """Red on fd2a5ea: the stop's own sentence was rewritten with str.replace ("No block of the session's own …").
    Now the answer says the campaigns' part, then the session's own stop answer under its own heading, unaltered."""
    from hpc_bridge import server

    app, cid = await _with_block_seen(tmp_path, monkeypatch)
    st = await server._stop_endpoint(app)
    notice = st.notice or ""
    assert cid in notice and "The session's own block: " in notice, notice
    assert notice.index(cid) < notice.index("The session's own block: "), notice


async def test_a_closed_facility_campaigns_cancel_reads_in_sentences(tmp_path, monkeypatch):
    """Red on fd2a5ea: "…closed at its deadline. its reservation ended at its deadline: …"."""
    from hpc_bridge import ledger_session, pool_terms, server, work_queue

    app, cid = await _with_block_seen(tmp_path, monkeypatch)
    later = ledger_session.ledger_of(app).campaign(cid)["deadline"] + 1
    for clock in (work_queue, pool_terms):   # the queue's own, and what the pools' backends read
        monkeypatch.setattr(clock, "_now", lambda: later)
    st = await server._status(app, cid)
    assert st.campaign.state == "closed", st
    r = await server._cancel(app, cid, "drain")
    notice = r.notice or ""
    assert r.status == "draining" and ". its" not in notice and "stays `draining`" in notice, notice
    assert "Its reservation ended at its deadline" in notice, notice


async def test_the_answers_say_what_the_row_check_does_not_its_field(tmp_path, monkeypatch):
    """Red on fd2a5ea: the terms said "so row_walltime_check: a row starts only…"."""
    from tests.test_campaign_phase3b import _open

    app = await _polaris(tmp_path, monkeypatch, template=REAL_TEMPLATE.replace(DRAIN_LINE, ""))
    ask = await _open(app)
    text = ask.terms.binds + (ask.notice or "")
    assert "each row checks its block's remaining walltime" in text and "row_walltime_check" not in text, text
    assert ask.terms.row_walltime_check is True


_ = (time,)
