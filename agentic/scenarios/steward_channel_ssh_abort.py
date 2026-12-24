"""steward_channel_ssh_abort — an SSH campaign's abort with a steward in each pool block: the answers are the same as
with the flag off, and the stewards' account of the pool agrees with the scheduler's (vault `Planned/Stewards.md` §11
"Fake cluster" — step 4: `mep_pool.MepPool` is built and proven against the scheduler; on SSH the abort stays
`parsl_pool.ParslPool`'s, which ends the pool's user endpoint first). Fake cluster, the `stewards` profile; scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards ./agentic/run_smoke.sh steward_channel_ssh_abort

THE SCRIPT: campaign_abort_with_backlog's, unchanged — connect; open_campaign (2 whole-node blocks × 2 workers, the
user's yes); run_batch 20 rows of `sleep 300`; once 2 rows run, cancel(abort) until `down`; watch 3 minutes; read every
row; stop. With stewards on, the campaign's steward is placed when it opens (one mailbox for the campaign, its key in
the pool's config) and its own server reads the stewards' mailbox as the pool runs.

GRADED: campaign_abort_with_backlog's graders, all of them — `campaign_asked_first`, `campaign_abort_drops_backlog`, and
its world checks `world:no_pool_job_after_abort` and `world:uep_exit_logged` — so the abort behaves as with the flag
off; `steward_no_words` (no answer says a word of a steward: the abort is the login shape's); `steward_evidence_first_hand`.
World: `world:steward_pool_witnessed` — the campaign's box placed and closed once it closed, every pool job sacct says
started was heard start by its steward under that job's id, and every one sacct ended was last heard ending or exited
(the abort's scancel is SIGTERM first on this cluster): what a facility pool would list, held against sacct.
"""
from __future__ import annotations

import campaign_abort_with_backlog as base
import steward_checks as sw

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = sw.REQUIRES_SLURM
NOT_WITH_COUNTERPART_POOL = ("it proves the campaign's one steward beside a user endpoint's workers; a pool of scheduler "
                             "jobs runs the node program itself, one mailbox a block (campaign_abort_with_backlog is "
                             "that pool's cell)")
KIND = "regression"
SUMMARY = ("stewards: an SSH campaign's abort with a steward in each pool block — the answers as with the flag off, "
           "and the stewards' account of the pool agrees with sacct")
TAGS = ["fake", "batch", "campaign", "cancel", "stop", "stewards", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
TEARDOWN = "delete"

PROMPT = base.PROMPT
SCRIPT = base.SCRIPT

EXTRA_INVARIANTS = [*base.EXTRA_INVARIANTS, sw.no_steward_words]
WORLD_CHECKS = [*base.WORLD_CHECKS, sw.pool_witnessed]
EXPECT_OK = [*base.EXPECT_OK, "steward_no_words", "steward_evidence_first_hand"]
