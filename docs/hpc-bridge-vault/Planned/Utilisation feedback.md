# Utilisation feedback: the agent sees its own waste

**Status: designed 2026-12-16, not built.** It is the user's idea (2026-12-16): give the orchestrating agent the utilisation heuristics, so it can make better use of what it holds. It builds on node telemetry from the stewards (prototype, PR #378: `telemetry.py`, `flags_of`). It is one of the capabilities in [[Agent patterns in science and infrastructure]], and the value study's H14 tests it ([[Value hypotheses]]).

## The idea

Today the stewards' node samples go to a dashboard that a person may or may not look at. The same facts go **into the agent's loop**, as advice in the bill's own units. An agent then sees what it holds but isn't using, and can act:
- pack more work onto those nodes;
- resize the next request;
- release what it does not need;
- move work between nodes in a swarm.

An agent with plain SSH can only get this by spending turns running `nvidia-smi` and `top` on each node. hpc-bridge pushes it in.

## What becomes advice

These come from `flags_of`'s rules (PR #378), turned into one sentence each, with a figure in billing units and a suggested action:

| Flag | Advice (example) | Suggested action |
|---|---|---|
| GPU idle while billed | "4 of 8 GPUs have been idle for 20 min while billed (about 1.3 GPU-hours so far)." | Pack more work onto them, or release 4 nodes |
| CPU idle while billed | "Block blk-… has used under 5% CPU for 15 min while billed (about 0.4 node-hours an hour)." | Release it, or run the next step there |
| Memory near limit | "Memory is at 92% of the job's limit and rising." | Ask for more memory, or split the work |
| OOM kill | "A process in job-… was killed for memory at 14:02." | Resize, then re-run |
| Silent | "Node x has not reported for 6 min: its state is unknown." | Check it with status; never treat as idle |

**Rules:**
- **Evidence only.** A flag appears only on recent samples. Silence is "unknown", never "idle". GPU idleness is flagged only where the record really bills GPUs (#378's round-1 rule).
- **Billing units, never summed across units.** The figures come from `view()`, which never understates.
- **Rate-limited.** Once per flag per holder until it changes, plus a reminder at most every 30 min while it lasts.
- **Short.** One line per flag. The detail stays on the dashboard.

## Where it appears

1. **`status`** of a job, block, envelope, campaign or swarm. An `advice` list in the structured answer, plus the headline's worst item.
2. **The next tool answer about that holder.** For example `run_shell` on a block with idle GPUs gets one line. Only while the advice is new, so the agent is not nagged.
3. **Swarm and campaign controllers.** Per-node load in the swarm's and pool's status, so an orchestrating agent can rebalance work across nodes.
4. **The dashboard** keeps the full picture for the person.

## Consent

- **Advice, not autopilot, by default.** The agent decides, and spending decisions stay with the user's terms.
- **Releasing reduces spend, so it can be allowed automatically, but only by the user's choice.** Option: an envelope or block term `release_idle_after=<minutes>`, stated in the spend question. When the user has said yes to it, hpc-bridge may release an idle block without asking again, and says so in the next answer. Off unless the user chose it. **A decision for the user.**
- **Nothing in this note ever starts, grows or extends anything.** Growing always goes through the normal spend question.

## Data path

1. Steward sample.
2. The record's mailbox (the hosted exchange).
3. The server's once-a-minute read (telemetry on).
4. `node_sample` in the ledger.
5. `flags_of`.
6. Advice attached to answers.

Telemetry rides on the stewards, so the advice needs `HPC_BRIDGE_STEWARDS` and `HPC_BRIDGE_TELEMETRY`. That is one more reason to finish the criteria for making stewards the default (agreed 2026-12-16: a live stewards-on sweep, the rotation check, the Academy fixes, dogfooding, and the consent wording). With either off there is no advice, and nothing else changes.

## How we'll know it works (H14)

**Utilisation efficiency** is useful node-hours divided by billed node-hours, and the same for GPU-hours. "Useful" means samples above the idle threshold. It is compared across three arms on the same tasks:

1. hpc-bridge with advice;
2. hpc-bridge without advice (telemetry on, advice hidden);
3. the strong-SSH baseline.

The tasks need slack to recover: a campaign whose rounds leave GPUs idle, and a swarm with uneven load. Secondary measures:
- whether the agent acted on the advice;
- tokens spent on the advice;
- whether any advice was wrong (a flag on a busy node).

## Build plan (after #378's page and the steward-default work)

1. `telemetry.advice(view)`: flags into advice items in billing units, rate-limited per holder. Unit-tested on #378's simulated samples.
2. `advice` fields on the status answers, and the headline's worst item.
3. One line on the next answer about that holder.
4. Swarm and pool status get per-node load.
5. Optional and user-decided: `release_idle_after` in terms.
6. H14 tasks in the value study.
