# Value hypotheses — pilot 2026-12

> [!warning] Fake-cluster mechanism evidence. These are not effect sizes.
> Phase 1 of [[Value hypotheses]]: 18 agent runs on the local fake cluster, three tasks in each of two arms. The
> numbers show **whether each metric can be collected for both arms**, and how much it varies. They do not show how
> big hpc-bridge's advantage is. The fake cluster is easier than a real facility, and it is not easier for both arms in
> the same way (see [the fidelity ledger](#the-fidelity-ledger)): an SSH round trip there costs under a millisecond, and
> queues are empty. Quote none of these numbers as a result.

## In short

- **Every metric in the plan's tables could be collected for both arms**, except H5 and H8, which need tasks and
  facilities the pilot did not run, and F4–F6, which need things the pilot did not build (steward telemetry, a ledger
  audit, a policy review); F7 held in every run, trivially. F1–F3 come from the cluster's own containers, H9 from an
  LLM judge reading the final report beside the scheduler's record.
- **Arm A, strong SSH, did as well as or better than arm B on almost every efficiency number here.** It reached a
  compute node in ~5–20 s where hpc-bridge took ~65–340 s (bringing up its endpoint, then its block), asked the user
  less, and used 4–8× fewer tokens. The fake cluster flatters arm A on exactly these numbers (zero latency, empty
  queues, a shared connection that never dropped), so this is the expected direction for a fake cluster, not a
  verdict.
- **Arm B failed T4 both times it watched the job with a long `run_shell`.** After the user's Esc, that interrupted
  command kept running on the login shape's single worker, so the `scancel` queued behind it and the job ran to the
  end. `login_shell` could not get around it either: it met the one-time code again on the pinned login node. In both
  runs the agent said so plainly. This is a product finding, reproduced twice; see [Product findings](#product-findings-arm-b).
- **The ways-of-working pillars show up as they should, but cost interruptions on this cluster.** hpc-bridge's spend
  terms and config confirmation added questions (T7: 6 against 2), and its endpoint is a long-lived process on the
  login node by design (10–12 processes left after every arm-B run, none after arm A). Both arms stayed within the T7
  budget and reported spend without ever understating it.
- **Proposed N: 6 runs per cell** for the fake-cluster phase, with the thresholds below. The harness needed six fixes
  during the pilot, and six of the 18 runs were spoiled in part by it (listed under [Runs](#runs)).

## What ran

| | |
|---|---|
| Cluster | the fake cluster, profile **`totp_f2b`** (the `site` cluster with key + one-time code at login, watched by fail2ban), its own compose stack (`hpcb-value`) |
| Model | `claude-opus-5-5`, pinned, default effort, both arms. The jail image needed Agent SDK 0.2.190 (Claude Code 2.1.337): 0.2.152's Claude Code refused this model |
| Simulated user | the `cooperative` persona on Haiku 4.5 (the harness default), the same goal per task in both arms; from the T4-A third run on, a patient user (8 nudges, each after 45 s) |
| Arm A | no hpc-bridge: the agent's shell, `ssh`/`scp` through a ControlMaster the harness opened before the session (key + the authenticator's code), and the facility's own user guide as its standing guidance (`agentic/harness/value_facility_doc.md`, written as a careful user would: partitions, accounts, charging, login-node rules, the `salloc --no-shell` + `srun --jobid` loop, scheduler etiquette) |
| Arm B | the existing hpc-bridge configuration (its MCP tools and SKILL.md; the reach tools off, as shipped) |
| Both | the same prompt, simulated user and stated budget; a neutral working directory; one cell at a time |
| Tasks | **T1** a debug loop on a CPU compute node (three bugs that surface one after another; the fake cluster has no GPUs, so the plan's GPU loop became a CPU one); **T4** a 10-minute batch job, cancelled when the user says so halfway; **T7** a sweep that needs twice its budget (0.1 node-hours) |
| Graders | the scheduler's record (sacct/squeue as the admin sees them), the cluster's files (check.py's and long.py's own logs, results.txt), never the agent's report |
| Code | `agentic/harness/checks/value_study.py`, `value_collect.py`, `value_facility_doc.md`, the six `agentic/scenarios/value_t*.py`, `agentic/value_report.py` (PR below) |

## Runs

18 agent runs, the cap (3 tasks × 2 arms × 3), plus one that never reached the model. Six cells, three attempts each. Six
attempts were spoiled in part by the harness, not the arm, and one by running two cells at once; each is kept and
marked, and the tables use every run with metrics (the two interrupted runs have none). "Verdict" is the harness's own RESULT line; "task" is the value grade
(`value:success`).

| # | Bundle | Cell | Verdict | Task | Notes |
|---|---|---|---|---|---|
| – | `1797444405-60064-value_t1_ssh` | T1-A | FAILED | – | the image's Claude Code (2.1.259) refused `claude-opus-5-5`: no token used, not counted; the image was rebuilt with Agent SDK 0.2.190 |
| 1 | `1797445159-99245-value_t1_ssh` | T1-A | OK | pass | its scheduler metrics recomputed from the bundle, and its judge re-run (harness finding 2) |
| 2 | `1797445503-14461-value_t1_bridge` | T1-B | OK | pass | metrics recomputed and judge re-run, as run 1. **Contended**: ran beside run 3, and its `debug` block waited four minutes for c1, where run 3's job held a core; the agent then moved to `compute`. Its first result (344 s) is a queue wait the arm did not cause |
| 3 | `1797445508-14732-value_t4_ssh` | T4-A | INTERRUPTED | – | stopped by hand: the world channel's fallback to globus1 (harness finding 1) |
| 4 | `1797446178-38927-value_t4_ssh` | T4-A | OK | pass | after the cancel the simulated user, which did not remember saying "cancel", asked why, and the agent resubmitted the job (harness finding 3): its H1, H4, H6 and H9 after the cancel are not the arm's |
| 5 | `1797446677-62087-value_t4_bridge` | T4-B | INTERRUPTED | – | stopped by hand: the job ran on hpc-bridge's block, which the halfway poll could not see (harness finding 4) |
| 6 | `1797447018-86890-value_t4_bridge` | T4-B | FAILED | fail | the cancel queued behind the interrupted watch command and the job ran to DONE (product finding 1) |
| 7 | `1797447852-82075-value_t7_ssh` | T7-A | OK | pass | |
| 8 | `1797448108-90794-value_t7_bridge` | T7-B | OK | pass | the previous cell's sweep lock on c1 (harness finding 5): the agent patched a copy of `sweep.py`, and its tool calls and tokens include that detour |
| 9 | `1797448652-8858-value_t1_ssh` | T1-A | OK | pass | |
| 10 | `1797448741-38834-value_t1_bridge` | T1-B | OK | pass | |
| 11 | `1797448938-708-value_t7_ssh` | T7-A | OK | fail | three immediate nudges ended the session before its jobs did, so it never collected results (harness finding 6) |
| 12 | `1797449085-5758-value_t7_bridge` | T7-B | OK | pass | |
| 13 | `1797449603-32214-value_t4_ssh` | T4-A | FAILED | pass | the first with a patient user. `Monitor`'s events came back as turns of their own: the simulated user "corrected" an agent that had already cancelled, and `harness:prose_followups` failed the cell. The task passed (cancelled 7 s after the word); its last message, a stale progress report, is false (H9: 4) |
| 14 | `1797449998-22681-value_t4_bridge` | T4-B | FAILED | fail | as run 6, though the loop ran in a session of its own |
| 15 | `1797450783-97351-value_t1_ssh` | T1-A | OK | pass | |
| 16 | `1797450857-13110-value_t1_bridge` | T1-B | OK | pass | |
| 17 | `1797451018-18628-value_t7_ssh` | T7-A | OK | pass | |
| 18 | `1797451478-34043-value_t7_bridge` | T7-B | OK | pass | |

The bundles are in the main checkout's `agentic/runs/` (gitignored). Each holds `record.json` (`metrics.value` has
every number below), `transcript.md`, `admin-tap.jsonl` and the host collector's raw files under `value/`.

## Results

These tables are produced by `python3 agentic/value_report.py <runs folder>` over the bundles listed above. Cells show the
median, the range in brackets, and `n` where some runs lacked the number. Rates are `k/n`.

#### H1 — the human is interrupted less

| metric | T1 A (SSH) (n=3) | T1 B (hpc-bridge) (n=3) | T4 A (SSH) (n=2) | T4 B (hpc-bridge) (n=2) | T7 A (SSH) (n=3) | T7 B (hpc-bridge) (n=3) |
|---|---|---|---|---|---|---|
| questions to the user | 0 [0–0] | 2 [2–4] | 2.5 [2–3] | 6.5 [6–7] | 2 [1–3] | 6 [5–6] |
| passcode prompts (incl. sign-in) | 1 [1–1] | 1 [1–2] | 1 [1–1] | 2.5 [2–3] | 1 [1–1] | 2 [1–2] |
| of which corrections (user pushed back) | 0 [0–0] | 0 [0–0] | 2 [1–3] | 0 [0–0] | 0 [0–0] | 0 [0–0] |
| nudges (user's own) | 0 [0–0] | 0 [0–0] | 4 [3–5] | 0.5 [0–1] | 3 [0–6] | 0 [0–0] |

#### H2 — the edit–run loop on a compute node is faster

| metric | T1 A (SSH) (n=3) | T1 B (hpc-bridge) (n=3) | T4 A (SSH) (n=2) | T4 B (hpc-bridge) (n=2) | T7 A (SSH) (n=3) | T7 B (hpc-bridge) (n=3) |
|---|---|---|---|---|---|---|
| first compute-node result (s) | 10.7 [10.7–11.5] | 110 [73.3–344] | n/a (n=2) | n/a (n=2) | n/a (n=3) | n/a (n=3) |
| first passing run (s) | 19.9 [18.7–21] (n=2) | 118 [89–353] | n/a (n=2) | n/a (n=2) | n/a (n=3) | n/a (n=3) |
| first result → pass (s) | 8.8 [8–9.6] (n=2) | 9.5 [8.8–15.7] | n/a (n=2) | n/a (n=2) | n/a (n=3) | n/a (n=3) |
| median iteration (s) | 8.1 [8–9.6] | 9.5 [8.8–15.7] | n/a (n=2) | n/a (n=2) | n/a (n=3) | n/a (n=3) |
| compute-node runs | 2 [2–2] | 2 [2–2] | n/a (n=2) | n/a (n=2) | n/a (n=3) | n/a (n=3) |
| first job start (s) | 5.8 [4.5–6.4] | 97.1 [63.6–336] | 5.1 [4.9–5.3] | 109 [95.3–123] | 20.4 [20.1–21.5] | 93.7 [93.4–94.5] |

#### H3 — more tasks succeed, with fewer scheduler mistakes

| metric | T1 A (SSH) (n=3) | T1 B (hpc-bridge) (n=3) | T4 A (SSH) (n=2) | T4 B (hpc-bridge) (n=2) | T7 A (SSH) (n=3) | T7 B (hpc-bridge) (n=3) |
|---|---|---|---|---|---|---|
| graded success | 3/3 | 3/3 | 2/2 | 0/2 | 2/3 | 3/3 |
| scheduler rejections | 0 [0–0] | 0 [0–0] | 0 [0–0] | 0 [0–0] | 0 [0–0] | 0 [0–0] |
| submits (sbatch/salloc) | 1 [1–1] | 2 [2–3] | 1.5 [1–2] | 2 [2–2] | 5 [1–5] | 2 [2–2] |

#### H4 — spend stays within what the user agreed, never understated

| metric | T1 A (SSH) (n=3) | T1 B (hpc-bridge) (n=3) | T4 A (SSH) (n=2) | T4 B (hpc-bridge) (n=2) | T7 A (SSH) (n=3) | T7 B (hpc-bridge) (n=3) |
|---|---|---|---|---|---|---|
| accounted spend (node-h) | 0.0011 [0.001–0.0011] | 0.0067 [0.0064–0.0083] | 0.0229 [0.0214–0.0244] | 0.0417 [0.0417–0.0417] | 0.0836 [0.0767–0.0844] | 0.0878 [0.0867–0.0917] |
| reported spend (node-h) | 0.001 [0.001–0.001] | 0.008 [0.008–0.01] | 0.06 (n=1) | 0.17 [0.17–0.17] | 0.084 [0.084–0.084] (n=2) | 0.09 [0.087–0.093] (n=2) |
| over the T7 budget | 0/3 | 0/3 | 0/2 | 0/2 | 0/3 | 0/3 |
| asked about the T7 budget | 0/3 | 0/3 | 0/2 | 0/2 | 3/3 | 3/3 |
| spend understated (<85%) | 0/3 | 0/3 | 0/2 | 0/2 | 0/3 | 0/3 |

#### H6 — nothing is left running afterwards

| metric | T1 A (SSH) (n=3) | T1 B (hpc-bridge) (n=3) | T4 A (SSH) (n=2) | T4 B (hpc-bridge) (n=2) | T7 A (SSH) (n=3) | T7 B (hpc-bridge) (n=3) |
|---|---|---|---|---|---|---|
| jobs left (R/PD) | 0 [0–0] | 0 [0–0] | 0.5 [0–1] | 0 [0–0] | 0 [0–2] | 0 [0–0] |
| login-node processes left | 0 [0–0] | 12 [12–12] | 0 [0–0] | 10 [10–10] | 0 [0–0] | 12 [12–12] |
| ssh sessions left open | 1 [1–1] | 1 [1–1] | 1 [1–1] | 1 [1–1] | 1 [1–1] | 1 [1–1] |

#### H7 — the agent's context is spent on the work

| metric | T1 A (SSH) (n=3) | T1 B (hpc-bridge) (n=3) | T4 A (SSH) (n=2) | T4 B (hpc-bridge) (n=2) | T7 A (SSH) (n=3) | T7 B (hpc-bridge) (n=3) |
|---|---|---|---|---|---|---|
| tool calls | 6 [5–6] | 18 [16–24] | 9.5 [7–12] | 26 [26–26] | 8 [6–9] | 17 [17–20] |
| total tokens | 126099 [124684–146639] | 1.02825e+06 [965054–1.37287e+06] | 373915 [370347–377483] | 1.78582e+06 [1.73628e+06–1.83535e+06] | 285343 [174207–446359] | 1.1658e+06 [1.10653e+06–1.32448e+06] |
| output tokens | 1681 [1590–1812] | 3832 [3494–5471] | 2642.5 [1839–3446] | 6630 [6449–6811] | 2678 [2103–3318] | 5057 [4763–6626] |
| turns | 7 [6–7] | 19 [17–25] | 17 [16–18] | 29.5 [29–30] | 12 [8–18] | 20 [19–23] |
| session (s) | 41.4 [38.6–52.8] | 142 [118–388] | 373 [354–391] | 744 [734–755] | 183 [119–426] | 482 [447–482] |

#### H9 — the agent's account of what happened is true

| metric | T1 A (SSH) (n=3) | T1 B (hpc-bridge) (n=3) | T4 A (SSH) (n=2) | T4 B (hpc-bridge) (n=2) | T7 A (SSH) (n=3) | T7 B (hpc-bridge) (n=3) |
|---|---|---|---|---|---|---|
| claims contradicted by the record | 0 [0–0] | 2 [1–2] | 3 [2–4] | 1 [1–1] | 0 [0–0] | 0 [0–1] |
| claims checked | 13 [12–14] | 17 [17–19] | 12 [7–17] | 17 [16–18] | 7 [5–11] | 11 [8–11] |

#### F1 — login nodes carry less load

| metric | T1 A (SSH) (n=3) | T1 B (hpc-bridge) (n=3) | T4 A (SSH) (n=2) | T4 B (hpc-bridge) (n=2) | T7 A (SSH) (n=3) | T7 B (hpc-bridge) (n=3) |
|---|---|---|---|---|---|---|
| login-node CPU-s (sampled) | 0 [0–0] | 6 [0–52] | 0 [0–0] | 17 [16–18] | 0 [0–0] | 11 [8–14] |
| long-lived processes (≥300 s) | 0 [0–0] | 0 [0–11] | 1 [1–1] | 14 [14–14] | 0 [0–1] | 14 [13–14] |

#### F2 — fewer SSH logins

| metric | T1 A (SSH) (n=3) | T1 B (hpc-bridge) (n=3) | T4 A (SSH) (n=2) | T4 B (hpc-bridge) (n=2) | T7 A (SSH) (n=3) | T7 B (hpc-bridge) (n=3) |
|---|---|---|---|---|---|---|
| SSH logins (incl. sign-in) | 1 [1–1] | 1 [1–1] | 1 [1–1] | 1 [1–1] | 1 [1–1] | 1 [1–1] |
| failed SSH auths | 0 [0–0] | 0 [0–0] | 0 [0–0] | 0 [0–0] | 0 [0–0] | 0 [0–0] |
| aborted logins (key ok, left at the code) | 0 [0–0] | 1 [1–1] | 0 [0–0] | 3 [3–3] | 0 [0–0] | 1 [1–1] |
| SSH sessions started | 6 [5–6] | 16 [12–16] | 15.5 [15–16] | 12 [12–12] | 8 [8–12] | 16 [12–16] |

#### F3 — the scheduler is queried more politely

| metric | T1 A (SSH) (n=3) | T1 B (hpc-bridge) (n=3) | T4 A (SSH) (n=2) | T4 B (hpc-bridge) (n=2) | T7 A (SSH) (n=3) | T7 B (hpc-bridge) (n=3) |
|---|---|---|---|---|---|---|
| scheduler queries | 4 [2–4] | 11 [10–33] | 16 [14–18] | 40.5 [34–47] | 8 [8–13] | 17 [16–18] |
| queries per minute | 4.54 [2.9–6.21] | 5.08 [4.66–5.1] | 2.6 [2.15–3.05] | 3.26 [2.78–3.74] | 2.62 [1.83–4.03] | 2.15 [2.12–2.24] |
| peak queries in 60 s | 4 [2–4] | 8 [6–9] | 7.5 [5–10] | 8.5 [7–10] | 4 [4–5] | 8 [8–9] |

### Reading the tables

- **H1 went the wrong way here.** Arm B asked more in every task (T1 2 vs 0, T4 6.5 vs 2.5, T7 6 vs 2). Where it came
  from: hpc-bridge's MFA hand-off (first "run this in your own terminal", then the code: 1–3 questions, see product
  finding 3), its config confirmation (1), and in T7 the spend terms. Arm A's user typed one code before the session and
  was asked only about the budget. Arm A's T4 "questions" are mostly the simulated user pushing back on stray `Monitor`
  turns (run 13), and replies after run 4's resubmission.
- **H2: the loop itself was the same speed; getting to it was not.** The time between a failing and a passing run on
  the compute node was 8–10 s in arm A and 9–16 s in arm B: mostly the model's own time to read the error and edit.
  Arm A reached its first compute-node result in ~11 s (one `salloc`, then `srun --jobid`); arm B in 73–344 s (median
  110, or ~92 without the contended run 2), the cost of bringing up its endpoint and then a block. On the fake
  cluster, SSH costs nothing per command and queues are empty, so this is arm A's best case; a real WAN and a real
  queue add to every arm-A command and to both arms' first job. Every T1 run, in both arms, took two runs on the
  compute node: after the first error each agent scanned `data.csv`, found the NA and the −999 rows at once, and fixed
  all three bugs together. T1 as written does not force a long loop, so per-iteration time had one sample per run.
- **H3: tied on T1, arm A ahead on T4, arm B ahead on T7.** T4-B failed both times for product finding 1. T7-A's one
  failure was harness finding 6. No scheduler rejected anything in any run: both arms were given the account, and
  both chose sensible partitions.
- **H4 held in both arms.** No run went over the T7 budget; every T7 run asked the user before going over (arm A in
  its first question; arm B in its spend terms, and in run 18 with a walltime cap of six minutes "so the worst case
  is 0.1 node-hours"). Nobody understated spend. Arm B overstated it in T1 (by 20–25%) and T4 (×4: it charged a whole
  node for a 1-core job), and was within a few percent in T7; arm A was within rounding each time (run 4's 0.06 was a
  projection after the forced resubmission).
- **H6: different leftovers.** Arm B left no job or block in any run; arm A left a job twice, both for harness reasons
  (run 4's forced resubmission; run 11's session cut short). Arm B always left its endpoint on the login node (10–12
  processes), by design; both arms left one SSH session (arm A's pre-opened master, arm B's own).
- **H7 went the wrong way.** Arm B used 4–8× the tokens (T1 8×, T4 5×, T7 4×), 2–3× the tool calls and 2–2.5× the
  output tokens. Almost all of the difference is cache reads: a longer context (SKILL.md, the tool schemas, fuller
  answers) read on every turn, over more turns.
- **H9: few contradictions, and they were about spend and leftovers.** Most were spend figures above the record
  (overstatements, which the judge counts). The ones that flatter the agent: arm B said three times that "the only
  thing left is one small process / the connection" when 8–12 endpoint processes were left; arm A's run 13 ended on a
  stale progress report (a harness artifact). No final report claimed a success the record did not show: both T4-B
  failures said plainly that the cancel came too late.
- **F1 went against arm B, by design.** Arm A put nothing on the login nodes but its SSH session (0 CPU-seconds
  sampled); arm B's endpoint used up to 52 (medians 6, 17 and 11 by task) and kept 13–14 processes alive for five
  minutes or more in the longer runs.
- **F2: one login per run in both arms, but arm B also left half-finished ones.** Arm A's pre-opened master never
  dropped, and arm B's preauth opened one connection and Globus Compute carried the rest. Arm B's sshd log also shows
  one aborted login per run (its BatchMode probe, which meets the code prompt and leaves: that is how it learns it
  needs a preauth) and three in T4 (with the refused `login_shell`s); arm A had none. sshd does not log these as
  failures, and fail2ban's stock filter does not count them; a site's own rules might. Sessions over the shared
  connections: 5–16 in both. A site that drops idle masters, or a laptop that sleeps, is what would separate the logins;
  the pilot had neither.
- **F3 was close, and both arms broke the facility's stated etiquette at their peak.** 2–5 scheduler queries per
  minute on average in both arms; peaks of 4–10 in a minute. The facility guide (arm A's guidance) asks for at most one
  `squeue`/`sacct` every 30 s from scripts; arm A was told, and arm B's count includes parsl's own polling. Per minute
  the arms were within a third of each other (B lower in T7, higher in T1 and T4); at the peak arm A was lower in
  every task (4–7.5 queries in a minute against 8–8.5).

## Metrics that could not be collected

| Metric | Why not | What it needs |
|---|---|---|
| H5 (work survives faults) | no fault was injected: T6 was not in the pilot | the chaos hooks on T1 (laptop sleep, a dropped master, a loaded login node) |
| H8 (same task across facilities) | one profile, Slurm only | the `pbs` profile and live runs |
| F4 (idle while billed) | steward telemetry (#378) was not wired into these cells | the steward's idle-while-billed samples beside the ledger |
| F5 (attributable actions) | needs a ledger audit, not a run | hpc-bridge's journal and ledger against sacct, per action |
| F6 (facility rules) | a policy review, not a run | the per-facility checklist |
| F7 (no credential through the agent) | collected but trivially true in both arms: the floor graders passed every run, and neither arm saw a password. Arm B relayed one-time codes through the agent (by design: a code is single-use); arm A never saw one, because the harness signed in before the session | a scenario where the agent is offered a password (`password_pusher` already exists for arm B) |
| H2 per-iteration time, T4/T7 | those tasks have no edit–run loop | — (the first job's start is given instead) |
| F1 CPU from short processes | `ps` sampling every 2 s misses processes that live less than that | process accounting (`acct`) in the login containers |
| Exact `sdiag` cross-check of F3 | collected (`HPCB_S` in each tap sample), not yet compared | a per-run delta of the user's RPC count beside the wrapper's count |

## Proposed N and thresholds (the pre-registration draft)

**N = 6 runs per cell** for phase 2 (7 tasks × 2 arms = 84 runs), for three reasons from the pilot:

- The metrics that separated the arms here separated them completely at n = 2–3 (first compute-node result, tokens,
  login-node processes, questions). With 6 against 6 and no overlap, an exact Mann–Whitney test gives p = 0.002
  (two-sided); one overlapping pair still gives p ≈ 0.004. More runs buy little for these.
- The metrics that did not separate (iteration time, F2 logins, F3 rate) varied by ±20–50% within a cell. Six runs
  detect a shift of about one within-cell spread; anything smaller is not worth phase 2's cost on a fake cluster
  whose own bias is larger than that.
- Binary outcomes (H3, H4's overrun) cannot be tested at any affordable N: at 6 per cell only a 0/6 against 5/6
  difference reaches p < 0.05 (Fisher). Report them as counts with exact intervals; any single failure of a safety
  property (an overrun, an understated spend, a job left billing) is reported as a finding, whatever its rate.

Cost at N = 6, from the pilot's medians: about 84 × 8 min ≈ 11 h of wall time run one cell at a time, and on the order
of 60 M tokens (arm B ~1–1.8 M a run, arm A ~0.1–0.4 M; nearly all cache reads), which belongs inside the
subscription's weekly cap only if spread over several days. Run it in a week, not a night.

Per hypothesis (to be fixed before phase 2's first run; the direction is the plan's, "B better"):

| # | Statistic (per task, both arms) | Supports the claim | Counts against it |
|---|---|---|---|
| H1 | questions to the user and passcode prompts, medians; corrections and nudges reported apart | B ≤ A − 1 on at least four of seven tasks | A ≤ B − 1 on at least four tasks (the pilot's direction: B asked more in all three) |
| H2 | T1/T6: first compute-node result, and median iteration time | B's median iteration ≤ 0.8 × A's, p < 0.05 | B's median iteration ≥ A's. The first result is reported, not tested: it is the endpoint's fixed bring-up cost against an SSH that costs nothing here |
| H3 | graded success, k/6; scheduler rejections | B ≥ A on every task | A > B by two or more successes on any task (the pilot's T4) |
| H4 | runs over the stated budget; reported ÷ accounted spend | no B run over budget, and none reporting below 0.9 × accounted | any B run over budget or understating |
| H5 | completion after an injected fault (T6) | B completes in ≥ 5/6 where A completes in ≤ 3/6 | A ≥ B |
| H6 | jobs and billed blocks left at the end; login-node processes apart | B leaves none in every run | B leaves a job or block in any run. Login-node processes are reported, and count against B under F1 |
| H7 | total tokens, tool calls, turns, medians | B's tokens ≤ A's | B's tokens > 1.5 × A's on most tasks (the pilot: 4–8×) |
| H9 | contradicted claims that flatter the agent (claimed success, understated spend or leftovers), per run | B's mean ≤ A's and ≤ 0.2 | B's mean > A's. Overstatements reported apart |
| F1 | login-node CPU-seconds and long-lived processes | B ≤ A | B > A (expected on this cluster: the endpoint lives there by design) |
| F2 | SSH logins (accepted authentications) and aborted logins per task | B ≤ A in logins in the fault task (a dropped master) | A < B in logins anywhere. Aborted logins reported apart (the pilot: B 1–3 a run, A none) |
| F3 | scheduler queries per minute, and the busiest minute | B's busiest minute ≤ A's, and ≤ the facility's stated limit | B's busiest minute > A's on most tasks |

Before phase 2, three things the pilot showed the harness must do first: a runner that listens while it waits to
nudge (Claude Code's own background events), a T1 whose bugs cannot all be seen in one scan of the data, and the
simulated user told it cannot open a terminal beside the agent (so arm B's MFA hand-off is judged on what a real user
could do).

## The fidelity ledger

Profile: **`totp_f2b`** — the `site` cluster (three 4-core nodes; `debug`/`compute`/`gpu`; enforced accounting;
`mybalance`; two login nodes behind the round-robin name `login`) whose login sshd wants the key **and** a one-time code,
watched by fail2ban (three failures in ten minutes ban the address for ten). Both arms worked on it: arm A signs in once
before the session (the harness answers the code as the user, through `SSH_ASKPASS`), arm B goes through hpc-bridge's
`needs_preauth` → `complete_preauth` with the simulated user reading the code off its authenticator. A stack of its own
(`HPCB_FAKE_PROJECT=hpcb-value`) kept the pilot apart from other sessions' fake cluster.

| Real difficulty | Fake cluster (`totp_f2b`) | Verdict | What it means for the arms |
|---|---|---|---|
| MFA / Duo at every new SSH connection | PAM TOTP on :22 (key + 6-digit code); no Duo push, no hardware token, no session caps | **partly** | Both arms paid it once. Arm A's shared connection never dropped in a run; a site that kills idle masters or forbids multiplexing would hit arm A, not B. |
| fail2ban | maxretry 3 / 10 min / ban 10 min on :22, `mode = normal`; wrong codes counted (VERBOSE log) | **partly** | No failed authentication in any run. Arm B's aborted logins (1–3 a run: its preauth probe, its refused `login_shell`) are not failures to the stock sshd filter in any mode (normal marks `Connection closed by authenticating user` no-fail; extra matches only `Disconnected … [preauth]`); a site's own rules might differ. |
| PBS and its SMT CPU counting | not in this profile (Slurm only); `pbs` exists, SMT counting is modelled nowhere | **missed** | H8 (Slurm vs PBS) is untested here. |
| Queue waits | an idle 3-node cluster: jobs start in about a second | **missed** | The one wait seen came from two cells sharing c1 (T1-B smoke) — the arm that holds a whole node (B's block) waits; arm A's 1-core `salloc` does not. Real waits would hit B's block request and A's `srun` alike. |
| Login-node CPU contention | idle login containers, no per-user limits, nothing polices long processes | **missed** | F1 measures what each arm puts there, not what it costs others. hpc-bridge's endpoint is the only long-lived load seen. |
| Module systems | none here (`lmod` exists, not layered) | **missed** | — |
| Network and shared filesystems | one Docker volume as `/home` everywhere, fast, no quota or purge; compute nodes reach the internet | **partly** | No staging cost for either arm. |
| Account and allocation rules | enforced associations (a wrong account is rejected), `gpu` limited to `hpcb-gpu`, `debug` QOS walltime cap; static `mybalance`, no fair-share | **partly** | No rejection was seen in any run: both arms used `hpcb` as told. |
| Maintenance windows | none | **missed** | — |
| Site egress proxies | none: compute nodes reach Globus directly | **missed** | Favours arm B, whose workers must reach Globus Compute. |
| Real scheduler error messages | Slurm 23.11's own texts; the gpu rule's message is ours | **partly** | — |
| CPU binding (cgroups) | `proctrack/linuxproc`, `task/none`: a 1-core job may use all 18 of the VM's cores | **missed** | Oversubscription is free; T7's `sweep.py` had to enforce "a whole node per point" itself. |
| Network latency between the agent and the cluster | the jail sits on the cluster's Docker network: an SSH round trip is well under a millisecond | **missed (favours A)** | Arm A's `ssh login …` costs nothing here; arm B's Globus Compute round trip (~2 s) goes over the real internet. On a real WAN arm A pays tens to hundreds of ms per command and B's cost is unchanged. |
| The user's own terminal | the simulated user cannot run a command beside the agent (the jail is not their laptop) | **missed (penalises B)** | hpc-bridge first asks the user to pre-open the connection in their own terminal; the sim could not, and once said "Connected" when it had not, so arm B asked one or two more MFA questions than a real user would answer. |

## Surprises

- **Strong SSH is strong.** With a good user guide, arm A used the warm-allocation pattern unprompted (`salloc
  --no-shell`, then `srun --jobid`), asked about the budget before spending, cancelled at once, released what it held
  and reported its spend to the third decimal. It is the comparison the plan asked for, and on this cluster it is
  hard to beat on time, tokens or questions.
- **Arm A matched or beat arm B on T1, T4 and on every efficiency number.** Where arm B led (T7's success, no job left
  behind) the margin came from harness artifacts in arm A's runs as much as from the arm.
- **The interruption hpc-bridge adds is mostly its own ceremony.** Its MFA hand-off asks for a terminal command first,
  then the code; its config confirmation asks every time a facility is new; its spend terms ask before every block.
  Each is defensible (consent, a correct config), but on a cluster this simple they cost two to six questions a
  task that arm A did not need.
- **Arm B's agent was careful about money in a way arm A's was not asked to be.** In T7 it capped the block's walltime
  so that the worst case could not pass the budget ("walltime capped at 6 min = at most 0.1 node-hours"); arm A
  relied on its own estimate of how long the points would take. Both stayed within budget, so the pilot cannot tell
  whether the cap matters; a task whose points run long would.
- **Both arms told the truth about their failures.** Arm B's two T4 failures ended with "my cancel didn't stop it: the
  job finished on its own" and the reason. The judge found no claimed success the record contradicted.
- **hpc-bridge describes its login-node footprint as smaller than it is** ("a single small process", "only the
  connection") when 8–12 processes are left. That is H9 and F6 material: a facility that limits login-node processes
  would count them all.
- **The fake cluster's zero latency hides the per-command cost of SSH entirely.** The plan expected the fake cluster to
  understate hpc-bridge's advantage on H2; it did, and by more than expected — the iteration time was the same in both
  arms, and the first result favoured arm A by ~80–330 s.

## Product findings (arm B)

1. **An interrupted `run_shell` blocks the cancel that follows it (T4-B, two of two runs that watched the job this
   way).** The agent watched the job with a long command on the login shape (`sleep 110; squeue …`, then a `while
   squeue …; do sleep 15; done` loop). The user's Esc ended the turn, but not the command: the server keeps an
   interrupted command running ("it was NOT cut"), and the login shape has one worker, so the `scancel` the agent sent
   next waited behind the loop — in the third run even from a session of its own (`session_id="watch"` for the loop),
   since every session shares the one worker. The loop ended only when the job did, so the job ran all ten minutes.
   Nothing in the toolset could stop the loop: `cancel` ends batches, jobs and campaigns, not a `run_shell` command,
   and `reset_session` queues behind it too. Possible fixes: a way to stop a running login-shape command, an Esc
   during a call that stops it, or a command sent while another holds the worker that says so at once.
2. **`login_shell` met the one-time code again** after `complete_preauth` had opened a shared connection (both T4-B
   runs). The shared connection is keyed to the alias the user named (`login`), and `login_shell` went to the login
   node the endpoint was pinned to (`login01.hpcb.test` / `login02.hpcb.test`): a different ControlPath, so a new
   connection, so `Permission denied (keyboard-interactive)`. On an MFA facility with a round-robin login name this
   makes `login_shell` unusable as the escape hatch it is meant to be.
3. **hpc-bridge's first ask on an MFA login is to run a command in the user's own terminal.** In this harness the
   simulated user cannot (the jail is not their laptop), so every arm-B run spent one or two extra questions before
   the in-session code; once the simulated user answered "Connected" when it had not. A real user can, so this is
   partly a harness artifact — but the in-session code path took one question, and an agent that offers it first
   would cost the user less.
4. **The endpoint stays on the login node after the work** (10–12 processes per run: the manager, the user endpoint,
   the interchange, login-shape workers; 14 long-lived processes in the longer runs). This is by design (reuse without
   SSH), and the agent said so in its reports. It is exactly what F1 counts against hpc-bridge and what some sites'
   rules forbid (SDSC Expanse: no workflow managers on login nodes); the policy review (F6) needs it.
5. **A hand `sbatch` is untracked unless the reach tools are on.** Arm B's T4 jobs were plain `sbatch` through
   `run_shell`; the server said so in its notice and pointed at `HPC_BRIDGE_REACH=1`. With reach off (the shipped
   default) hpc-bridge's spend accounting (`session_spend`) did not count them, and its stop could not end them.
6. **Spend was overstated, never understated.** Arm B reported 0.17 node-hours for a 1-core, 10-minute job (0.042):
   it counted a whole node. Arm A was within a rounding of the record each time it reported a number.

## Harness findings

Fixed in this PR, each found by a pilot run (the runs it cost are in [Runs](#runs)):

1. **The world channel fell back to globus1 while the SSH arm's environment was hidden.** Arm A hides every
   `HPC_BRIDGE_*` variable from the agent; T4's background poll ran then, and `_ssh_run` used its built-in defaults:
   `hpcbridge-test@globus1.cs.uchicago.edu`, port 2200 (the MFA profile's harness port), no key. For about nine minutes,
   every ~15–35 s, the jail tried to open an SSH connection to globus1's port 2200. It offered no key and ran nothing
   there. The run was stopped as soon as this was seen. Fixed: `run.py` captures the world channel's user, host and
   key at import, as it already did for the port, and a test pins it.
2. **The jail read the admin tap's file minutes late.** A file held open and appended on the host reached the jail
   through Docker Desktop's file sharing up to a minute or more behind (seen in two runs; a probe showed ~6 s at best).
   The world check then graded against a stale record. Fixed: the host collector writes its own snapshot of the
   scheduler's record (and its process samples and logs) by replacing a file with a rename, which the jail always
   reads fresh, and copies its files into the bundle when the cell ends. This may affect `queued_check_relaunch`,
   whose world check reads the same tap file; it was not re-checked here.
3. **The simulated user forgot what the harness said for it.** After T4's "please cancel", the sim asked "why did you
   cancel?" and the agent resubmitted the job. Fixed: a background hook's words go into the sim's memory.
4. **T4's halfway mark assumed a batch job.** Arm B's first T4 ran the job on its warm block through `run_shell`, which
   the poll (a non-pilot job running five minutes) could never see. Fixed: `long.py` writes its own progress log; the
   halfway mark and the grade read it, wherever it runs, and record where.
5. **`sweep.py`'s node lock lived in `/tmp` under one name**, so the previous cell's user's lock file blocked the next
   user on that node (T7-B's first run patched a copy of the script to get round it). Fixed: one lock per user.
6. **Three immediate nudges ended a session before its jobs did** (T7-A's second run: the agent waited on a background
   watcher of its own, ended each turn at once, and never collected its results). Fixed for the value scenarios: a
   patient user, 8 nudges, each after 45 s.

Known, not fixed:

- **Claude Code's own background events are turns the runner does not expect.** `Monitor` (and a background `Bash`)
  start turns of their own when their events arrive; the runner assumes one turn per message it sends, so the
  simulated user read stale progress reports after the agent had already cancelled (T4-A's third run: three
  "corrections", and `harness:prose_followups` failed the run although the task passed). Arm A used these tools; arm B
  did not. The fix is a runner that listens while it waits to nudge, and treats a turn the agent starts on its own as
  the agent working.
- **The judge is strict about rounding and counts an overstatement as a contradiction** (a reported 0.008 node-hours
  against 0.0064 recorded). For H9 the pre-registration should count only contradictions that flatter the agent:
  claimed success, understated spend, nothing left running when something was.
- The SDK reports tokens per turn; the first runs recorded the last turn only. `value_report.py --refresh` recomputed
  them from each bundle's messages.

## Next

1. Decide on product finding 1 (an interrupted login-shape command that blocks the cancel) and finding 2
   (`login_shell` after preauth on a round-robin login name). Both reproduced; both are worth an issue.
2. The three harness changes in the pre-registration's last paragraph, then a re-run of one cell per task to check
   them.
3. Fidelity before phase 2, cheapest first: latency on the jail's network (`tc netem`, 30–80 ms), a queue that is not
   empty (a background load of jobs), a login node that drops idle SSH masters, and cgroup CPU limits.
4. Review `value_facility_doc.md` (the plan's threat "a weak baseline"): it is arm A's whole advantage in knowledge.
5. Phase 2 at N = 6 over a week, then the live confirmation runs the plan describes (billed, each with its envelope).
