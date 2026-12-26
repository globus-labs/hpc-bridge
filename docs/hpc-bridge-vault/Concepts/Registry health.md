# Registry health

> [!abstract] In one line
> The registry is only as good as its last proof. Two tiers keep it honest: a **free drift check**, run on demand
> (does the index serve the seeds; is each facility still what its entry was proven against; what does a fresh install
> get), and a **paid re-prove** (a real block per facility) when the check finds drift and before any event.

## Why (2026-10-06)
Re-proving the four registry facilities found three broken in ways no entry could see: Anvil's endpoint floated to
a newer parsl than our worker, Delta's fixed install sat on an older one than a fresh worker venv picks (the block
ran and billed while every result was dropped, and Delta kept relaunching GPU blocks for the queued check), and
Expanse's `shared` partition could never start a whole-node block. Three days later the health check's first run
found the fourth: a fresh `uvx --from git+…` install resolved `globus-compute-sdk` 4.18.0 against a 4.16.0 lock,
because `uvx` ignores `uv.lock` — every Pi / Hermes / Codex user ran an untested client.

## The free tier — `hpc-bridge-registry-health`
`src/hpc_bridge/catalog/health.py`; exit 0 ok / 1 warn / 2 fail; `--state` remembers findings and alerts only on new
ones (keyed on the whole finding, so an escalation re-alerts); `--notify` posts a desktop notification (the text is
passed as an argument, never spliced into AppleScript). A missing or expired Globus login is a `fail` finding (the
other checks still run), not a crash.

**Run it on demand — it is not scheduled** (maintainer's decision, 2026-10-09). When to run it: before an event or a
demo, when a facility announces an upgrade or maintenance, when a session fails in a way the entry should have
prevented, and after any re-ingest. How: from anywhere, against main's seeds,
`uvx --refresh --from git+https://github.com/globus-labs/hpc-bridge hpc-bridge-registry-health`; from a checkout on
main, `uv run hpc-bridge-registry-health`. It needs a Globus login with the Search scope (the same one
`hpc-bridge-catalog` uses). `scripts/registry_monitor.sh install [MIN]` would schedule it as a launchd job (main's
build via `uvx --refresh`, alerting on new findings) if that is ever wanted.

| check | what it compares | catches |
|---|---|---|
| `index` | every seed vs the live index, field for field (as the client parses it); subjects with no seed | a forgotten re-ingest, a retired entry still listed |
| `facility` | a facility endpoint's status and published metadata vs the entry's `verification` block: endpoint version, Python, template+schema digest, manager-config digest | an upgrade, a redeploy, a template change, an outage |
| `ssh` | the login host answers TCP :22 | a renamed or retired login host (a login needs the user) |
| `releases` | the latest parsl vs the parsl the worker reported when a `float` entry was proven (by date if none recorded); none floats since 2026-12-09 (Delta and Anvil `match`) | the window where a floating endpoint and our worker disagree |
| `install` | what `uv pip compile` resolves from main's pyproject today (py3.13, py3.12) vs main's `uv.lock` | an SDK or dill a fresh install would get untested |

What it cannot see: the facility endpoint's **parsl** (not published — only a live block shows it; the canary now
reports the worker's, and a `match` worker reads it on the node, below), a partition's QOS rules, an SSH facility past
its login prompt.

## The worker's parsl — `match` (2026-12-09)
Delta's `pin` went stale when NCSA moved to gce 4.19.0, and Anvil's `float` matched only until the next weekly parsl
release. Under `match` ([[Facility catalog]] `worker_env`) the seed's `env_setup` is plain shell
(`match_env_setup`): a reader that finds the block's OWN user endpoint — the one whose `submit_scripts/` holds this job's
script — reads the parsl its newest readable `interchange.log` names, installs exactly that into a venv keyed by it,
and **refuses** a worker it cannot match: one `hpc-bridge: … this worker will not start` line on stderr and `exit 1`
(no job name, not exactly one such user endpoint, no readable log there, no version line, a failed install). Not the
newest log of the facility: two user endpoints of
one facility can run different parsl (Anvil builds each one's venv at its start). Every plugin version runs the
reader, since it is no placeholder. parsl writes the job's stderr into its block error, so the line reaches the
check's failure text. Proofs: `tests/test_worker_parsl_match.py` (the real seeds' worker_init under bash, and as a
0.1.32 plugin sends it).

What a pilot that exits at once does next on a **facility** endpoint (parsl 2026.10: HTEX reads a terminal job that
never connected as MISSING; `simple_error_handler` sets bad state when every block that executor ever had is FAILED or
MISSING, threshold `max(1, init_blocks)`). Without stewards, hpc-bridge does not give a facility endpoint a fresh user endpoint per
block request, so it depends on the user endpoint the config lands on:
- **A user endpoint with no block before it** (the usual case: Delta's and Anvil's user endpoints exit five idle
  minutes after their last task, `idle_heartbeats_soft: 10`): its first pilot dies → bad state → the check fails,
  parsl's strategy skips an executor in bad state, and the user endpoint stops. The facility relaunches nothing. But
  hpc-bridge reads the failure as no terminal verdict (`_terminal_failure` takes only a refused submit, no account or
  a conflict streak), so the next `ensure_endpoint_up` or `run_shell` sends a new check, and the facility starts the
  user endpoint again: one more short block per call that follows a failure. Where gce 4.18's publisher loses that
  failure (it stops right after bad state), the service lists the check as queued; hpc-bridge waits on it, but only
  for `_CANARY_MAX_WAIT_S` (300 s, [[runner]] `canary`), then sends a new check, and the stopped user endpoint starts
  again: about one more block per 300 s while calls continue. Worst case for a refusing facility under
  a caller that keeps asking for 900 s (a call every ~38 s — the 8 s check and a 30 s pause): about 11 short
  blocks, one per failure cycle (parsl's status poll, ≤ 60 s, then the next pass), each billing only the seconds the
  refusal takes; about 4 where the failures are lost (checks at about 0, 300 and 600 s, plus the call that crosses
  900 s).
- **A user endpoint that already had a block connect** (the same config again inside its idle window): a dead pilot
  is not every block failed, so no bad state — parsl relaunches a block for the still-queued check each time one dies,
  for as long as the check waits: up to the facility template's `idle_heartbeats_hard` (5,760 × 30 s = 48 h on Delta
  and Anvil). No client cancel exists there; a stop drains. Each such block bills only the seconds its worker_init
  takes to refuse (or a failed install's). Since the same config reads the same log, this arises from what changed
  between blocks — most likely a transient install failure, which a later relaunch can clear. What stops it otherwise:
  the user's `scancel` of each pilot until that user endpoint's hard limit, or the facility.

## The paid tier — `python -m live.run --only ENTRY --level runs`
One real block through hpc-bridge's real functions (connect → confirm spend → worker answers → `hostname` → stop), run
by the live facility runner ([[Live facility testing]]; `live/README.md`) within the cap its private config sets for that
route. On a pass of a facility route it writes the entry's `verification` block (date, versions, digests, and what the
worker reported: Python, dill, **parsl**, node) and bumps `last_validated` and `worker_env.verified_with`, editing the
seed text in place (comments kept; `live/verification.py`). Then commit, PR, ingest. It writes nothing if the facility's
metadata changed during the run, and it stops the block whatever happens from the first submit on. A facility endpoint
cannot cancel a block: its stop drains, and the runner prints the job id and the command that ends it now. Ingest refuses
a facility-endpoint block without its date and endpoint version; a field the facility does not publish is left out and
reported by the health check as `incomplete`. (Until 2026-12-25 a script of its own, `agentic/registry_reprove.py`, did
this for one entry.)

Cost per run: one block for a few minutes (≈0.05 GPU-h on Delta, ≈0.05 SU on Anvil, free on the lab cluster).

## How fixes reach users
- **Registry fixes reach everyone on their next connect**: the plugin reads the live index first (the local cache
  only serves when the index is unreachable). Re-ingest is the fast path.
- **Plugin code fixes do not**: `uvx` reuses its cached environment after the first run (uv docs, "Tool versions"),
  so a participant needs `uvx --refresh …` once; Claude Code users need the plugin to update (the manifest version).
- **The client SDK is pinned** (`globus-compute-sdk==4.18.0`) to the version the facilities were proven with, so a
  fresh install cannot drift to an untested one; moving the pin means a re-prove first.

## Event runbook (a hackathon, a demo)
1. **T−1 day:** re-prove every facility (`--level runs`), commit, ingest; `hpc-bridge-registry-health` all ok.
2. **During:** run the drift check at the start of each session block and whenever a participant hits something
   odd. A `match` facility (Delta, Anvil) follows its endpoint's parsl by itself; a `float` one (none today) needs a
   re-prove after Monday's parsl release (~22:45 UTC).
3. **A facility goes red:** read the finding. Version/Python/template moved → re-prove it; if the worker no longer
   answers, fix its `worker_env`/`env_setup` in the seed, re-prove, ingest — users get it on their next connect. Tell
   anyone mid-session to `connect_facility` again. A facility you cannot fix in time: say so to participants (the
   plugin's STALE ENTRY note will too) and steer them to another.
4. **A stuck billed block on a facility endpoint** (the Delta failure): the user's `squeue` shows it RUNNING;
   `scancel` it and stop the session; if blocks keep reappearing, the facility's endpoint is relaunching for a queued
   check — fix the worker so the queued task can finish, or ask the facility. A `match` worker that refused says so
   in the job's `.stderr` (`hpc-bridge: … this worker will not start`) and in the check's failure.

## Who can use what
A registry entry is necessary, not sufficient: a facility endpoint maps only identities with an account there (Delta,
Anvil), the lab cluster maps only its own users, and an SSH facility needs an account. A participant without one gets
a clear `NO ACCOUNT` / `NO SSH ACCESS`, nothing billed.

See also: [[Facility catalog]] (`worker_env`, `verification`), [[Warmth, the canary & cold-start]], [[Cost control]].
