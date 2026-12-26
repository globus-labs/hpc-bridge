# live/ — the live facility runner

A script, no model, that checks hpc-bridge on every facility the maintainer can reach through hpc-bridge's own
functions, and records each result by date on the `facility-status` branch. It draws the README's tile there
(`tile.svg`: hpc-bridge's wordmark over one pill per facility known good) and the status page the tile links to
(`STATUS.md`). Design and decisions: the vault's `Planned/Live facility testing.md`.

**`connects` is free** (the default level). A facility route attaches to the facility's endpoint and detaches; a
personal route (or a cluster brought as your own) brings up the login node, runs the version, scheduler and
allocation listings there with `run_shell(shape="login")`, and tears the endpoint down. Nothing at this level can
start a billed block (`tests/test_live_runner.py` guards it at run time and in the source).

**`runs` is billed, small** (`--level runs`, stage 2): after a route's connects passes, one small block on the account
and within the cap your local file gives it, `hostname; nproc` on it, released, and its cost reconciled with the
scheduler's own record ([below](#a-runs-sweep)). `full` is not built yet.

**Facilities run side by side** (`workers.py`): each in a worker process of its own, at most `--jobs N` at once
(default 4; `--jobs 1` is one after another), its routes always one after another (they share a login node and an
account, and some debug queues allow one job per user). Each worker's lines come prefixed `[<facility>]`; the sweep
still writes one results file and one log, and pushes once.

**It tests what ships: hpc-bridge's stewards are on** (the product's default since 0.1.36; [below](#a-stewards-sweep)).
`--no-stewards` turns them off (`HPC_BRIDGE_STEWARDS=0`), as the runner ran before. Node telemetry rides them as the
product has it (on), unless your own shell sets `HPC_BRIDGE_TELEMETRY=0`. Each runs block's dry-run line says what its
steward should do and what the stewards do to its bill: nothing, except a one-core block on a partition with block
memory (Delta's and Expanse's 2000 MB), which is asked only where hpc-bridge's rate rule bills it the same. A job's
request never changes.

**Whose job a runs block is.** A facility route's block is Globus Compute's, as before. A personal route's (or a
cluster brought as your own) is a job hpc-bridge submits itself over the login node; the node program in it takes the
commands over the Academy exchange, and is its own steward. So a sweep needs the exchange's consent, asked apart from
hpc-bridge's login, when the stewards are on **or** a personal route's runs block is in the plan, whatever
`--no-stewards` says: `python -m live.run --globus-login`, once, in your own terminal, or
`authenticate(stewards=True)` in a session. Without it nothing runs ([below](#a-stewards-sweep)).

```sh
cp live/facilities.local.example.yaml live/facilities.local.yaml   # once: your SSH hosts (gitignored)
python -m live.run --dry-run                 # the plan, and which MFA connections are open; nothing remote
python -m live.run [--only crux,anvil] [--jobs 4]   # sign in where asked, in your own terminal; then it runs, commits
python -m live.run --push                    # ... and pushes facility-status at the end (a fast-forward)
python -m live.run --level runs --dry-run    # each route's block: partition, size, walltime, account masked, cap
python -m live.run --level runs [--only anvil] [--push]   # connects, then one small billed block per route
python -m live.run --apply <root>/results/<sweep>.json [--push]    # publish a kept sweep (--dry-run: say what)
python -m live.run --retire crux:facility [--push]                  # take a facility or a route off the branch
python -m live.recolour STATUS_DIR           # redraw a checkout of facility-status's tile by date (the daily workflow)
```

**The tile and the status page.** One pill per facility with at least one route passing, in the manifest's order:
three depth chevrons (the deepest level any route passed lit), the facility's short name, and one mark per route — a
dot for the facility's own endpoint, a block cursor for your own endpoint over SSH. A mark is solid accent for a pass
within 30 days, solid and darker within 90, hollow when older, a coral ✕ when the route's last check failed, a dashed
outline when not checked yet; a skipped check (not signed in) changes nothing. STATUS.md has the tile, a one-line key,
then one section per facility A to Z: a row per route and level checked (when, the result, what that proved), "Try it"
(`connect to <short>`), "You need" (each route's line from `facilities.yaml`), the levels not checked yet, and a
footer with the hpc-bridge version of the latest results. Both are drawn from the facility documents alone (which
carry the manifest's short name, `org` and needs lines), so the daily redraw needs neither the registry nor the
manifest; the tile, which ages, is redrawn daily, and STATUS.md changes only with the results.

**The branch is public, so what is published is an allow-list** (`public.py`): a result's reason is a step and a
failure kind from a fixed vocabulary, its evidence strict values only (versions, counts, hpc-bridge's own phases), a
needs line only the manifest's own (reviewed, one line, no markup, address, path or link), and every file on the
branch is checked against it before a commit — the tile and STATUS.md must be exactly what the documents draw, and
nothing else may be there (an old badge's JSON included). Nothing hpc-bridge or a facility printed is copied in;
that stays in the local log. A document a newer checkout published passes through untouched unless this run changes
it; if it would, and this checkout does not know all of it, the run stops: update the checkout.

**Origin's `facility-status` is the source of truth.** A sweep resets its worktree to it and puts only its own results
on top (the later sweep wins), so a result removed there by hand stays removed, and the commit always fast-forwards.
A sweep run without `--push` is set aside by the next one; every run ends by listing each saved sweep origin does not
have yet, with the `--apply` command that publishes it. A sweep keeps every facility and route already on the branch,
whatever this checkout's manifest lists (an older checkout never wipes a newer one's results); `--retire` is the one
way a facility or a route leaves, and the files on the branch are always exactly what its documents imply.

| File | What it is |
|---|---|
| `facilities.yaml` | the facilities, committed: public facts only (registry id, routes and sign-in kinds, levels; the short name, `org` and each route's needs line STATUS.md shows) |
| `facilities.local.yaml` | yours, gitignored: `ssh_host`, `accounts`, `gpu` and `runs` (each route's block and cap) per facility; `scrub` |
| `run.py` | the CLI: plan, sign-in round, sweep, results |
| `workers.py` | one worker process per facility, at most `--jobs` at once: started, watched, Ctrl-C passed on, gathered |
| `connects.py` | the `connects` level over hpc-bridge's functions |
| `runs.py` | the `runs` level: the budget check, the block, the accounting read, the reconciliation, the month's ledger |
| `steward_checks.py` | `--stewards`: each route's block and job watched through its steward, the verdicts, kept local |
| `rotation.py` | the stewards' rotation check, one rotation: one ~20 h job on Anvil, its credential rewritten once |
| `verification.py` | a registry entry's `verification` block, written into the seed |
| `signin.py` | the sign-in round, on your shared SSH sign-ins |
| `public.py` | the allow-list the public files are built from and checked against |
| `scrub.py` | the scrub of the local log and the terminal |
| `output.py` | a run writes on when nobody reads its output any more (a Ctrl-C ends a `tee` it is piped into); `python -m agentic` uses it too |
| `status.py`, `tile.py`, `recolour.py` | the results, the tile and STATUS.md (stdlib only) |
| `branch.py` | the orphan `facility-status` branch, in its own worktree |

**The runner shares your open SSH sign-ins.** Its hpc-bridge keeps its sockets in `~/.hpc-bridge/cm`, where your ssh
config keeps your MFA facilities' masters (`HPC_BRIDGE_SSH_CONTROL_DIR`; `--ssh-control-dir` names another dir), so a
connection you already opened is used, and for one that is not open the runner prints your own `ssh <alias> true` when
your ssh config keeps that master there at least 8 h (`--sign-in-min-hours`), else hpc-bridge's pre-auth line for the
same dir, kept 24 h, so no sign-in expires mid-sweep; one already open that your config keeps less is pointed out,
with how to open a longer one. A teardown never closes a shared master. hpc-bridge from before PR #322 ignores the setting and keeps its sockets in the runner's state dir:
the runner says so, and its sign-in lines then open masters there.

**The workers share your Globus login: you sign in once.** hpc-bridge keeps no tokens of its own: it rides the Globus
Compute SDK's token store (`storage.db` in `~/.globus_compute`, or `GLOBUS_COMPUTE_USER_DIR`), which its state dir
does not move, so every worker reads the one store the runner checked before the sweep. The store is SQLite, whose
own file lock orders the writes of a token refresh, and a Globus refresh token stays valid while it is used, so
workers refreshing at once all stay signed in.

Ctrl-C stops a sweep after each facility's route in flight, whose release and teardown still run, and no facility
starts after it. Only the runner hears the terminal: each worker runs in a session of its own, its output in a file
the runner reads, so a Ctrl-C never reaches a worker's ssh; the runner passes the first on to every worker and waits
for them all, and says a later one without passing it on. Ctrl-\ (or `kill <pid>`) is passed on, and everything quits
at once. A worker whose route is in a teardown holds a Ctrl-C until the teardown is done; a worker counts a Ctrl-C from
its first line to its last (it starts with it blocked), so one landing as it starts or ends never costs a result. The
runner watches its workers until the last has ended, whatever it meets (a terminal gone, a worker that will not
start, an error of its own: then it stops them as a Ctrl-C would). Each worker says a block's job id the moment
hpc-bridge names it, so even a worker that hands back nothing names the job to cancel. A run in the background
leaves the terminal alone, and so does git (which never prompts: a push that needs you to authenticate fails fast and
says how to publish later). What finished is written; at the end every warning (an endpoint left on a login node, a
block that may still bill) is said again in one place. A Ctrl-C also ends the reader of a piped run (`… | tee log`): what
the runner still writes is then lost, but it finishes, publishes what it did and exits with its own code.

Everything else the runner keeps is under `<root>`
(`hpcb-live` in your user cache, or `--root` / `HPC_BRIDGE_LIVE_DIR`; never inside `~/.hpc-bridge`): hpc-bridge's
state, one dir per facility so no two share a session (`HPC_BRIDGE_STATE_DIR=<root>/state/<facility>`), its plugin
data (`CLAUDE_PLUGIN_DATA`), the `facility-status` worktree, each sweep's results and its raw log (local only: each
route's record, and `transcript.txt` with each facility's lines together), the workers' hand-over files while they
run (`<root>/work`), and the runs level's month ledger (`spend.json`, local only, shared by the workers under its lock
`spend.json.lock`). One sweep at a time on a `<root>`: a sweep holds `<root>/sweep.lock` until it ends (its workers
inherit it, and the runner lets go only by closing its own descriptor, so the lock stays while any worker runs), and a
second one says so and runs nothing (exit 2).

## A runs sweep

1. **Give each route its block** in `live/facilities.local.yaml` (the example shows the shape): `accounts` (the one
   allocation each route may charge) and `runs: {route: {partition, cores | gpus | whole_node | nodes, walltime, cap}}`.
   `cap` is the most the block may cost, `0.5 SU`, `0.25 GPU-hours` or `0.25 node-hours`, at most 2 (the standing
   budget); `walltime` defaults to `00:05:00` (the check needs under a minute, and a short job backfills sooner; a
   facility endpoint whose template fixes the walltime refuses another, `runs: terms not as asked`: name the route's
   own there); the partition and size default to the registry route's. A GPU block needs `gpu: true` for the
   facility. A route with no account or no runs block is skipped. So is a personal route's block where the registry
   says the facility's compute nodes cannot reach the Academy exchange (`node_exchange: none`; `runs: its nodes do not
   reach the exchange`): it could never take a command.
2. `python -m live.run --level runs --dry-run` prints each route's block (the account masked). Nothing remote.
3. `python -m live.run --level runs [--only …]`. Per route, after its connects passes:
   - **the budget, before anything bills:** hpc-bridge's own terms for the block (ensure_endpoint_up with no spend
     confirmation: nothing is provisioned) must be the block you configured, and its worst case in your cap's unit must
     fit the cap and what is left of the facility's month (20 a facility a month, per unit, counted in
     `<root>/spend.json` in the month the block starts: each block at its worst until the scheduler's figure is known;
     the month read and the block booked under one hold of the ledger's lock, which the workers share).
     Otherwise `skipped`: `runs:
     over budget`, `runs: over the monthly cap`, `runs: cost not known`, `runs: terms not as asked`, `runs: GPU not
     opted in`;
   - **one block:** confirmed and waited for within its queue budget (`queue_wait_min`, default 90: pending is free;
     past it the block
     is stopped — on a personal route hpc-bridge cancels it by its job id — and the route is `skipped`, `runs: queued too
     long`, or `failed` if that stop is not confirmed); `hostname; nproc` on it; then `stop_endpoint`. A facility
     endpoint cannot cancel a block: its stop drains, and the runner prints the job id and the `scancel <id>` /
     `qdel <id>` that ends it now;
   - **a personal route's node:** the terminal says what its node did, in one line: whether it reached the exchange, and
     how (directly, or through a proxy), how long after its job began its first answer came, and whether the stop ended
     the job and the scheduler's accounting has its end. A job that runs three minutes with nothing heard from its node
     is stopped at once, not at the end of its queue budget, and the route is `failed`, `runs: its nodes do not reach the
     exchange`; one hpc-bridge cannot submit is given up after a few looks. A short probe (`curl` from the block to the
     exchange's address) says which way out the node has; it never changes the result. All of it is `node` in the
     sweep's local log, with the node's name: only the reason and the result are published;
   - **the reconciliation:** once the job has left the queue, the scheduler's own record for that job id (`sacct -j`,
     `qstat -x -f`) is read over a login node — the personal route's own; a facility route's over the same facility's
     personal route, after it — and checked against the worst case hpc-bridge's terms gave before the block started.
     Where hpc-bridge's terms quote the block's cost in the allocation's own unit (`allocation_units` in the
     facility's seed: Delta's and DeltaAI's 1000 billing units to a GPU-hour, A100- or GH200-normalised — Delta's
     gpuA100x8 weighs a GPU-hour 1500, which is 1.5 of them), the worst case is that figure in your cap's unit (in
     another of its units — GPU-hours against an SU cap — `runs: cost not known`) and the bill is Slurm's billing over
     the same factor (`runs.Billed.per_unit`, taken from the terms; no billing in the record: not known). Expanse's
     terms quote no cost, and its SU bill is its billing over its seed's 3600 (its partitions weigh a core-hour at
     `cpu=3600`). Anywhere else, one billing unit is an SU, and a GPU-hours bill the larger of the GPUs × hours and
     the billing over one GPU's own weight. So the registry must be re-ingested before a sweep reads a facility whose
     seed gained `allocation_units`. Never a partition's live CPU weight: elsewhere a weight is a price (Anvil's
     `highmem`, `CPU=4.0`, charges a core-hour 4 SU). For SU that weight is read over the same login node
     (`scontrol show partition <p> -o`) and said in the local log, as evidence only;
   - the teardown, as connects does, whatever happened. Ctrl-C mid-block stops the block first and says what may
     still bill.
4. **Reading the result.** One test decides it: the scheduler's bill must be at most the terms' worst case (5 s of the
   block's walltime allowed for the scheduler's rounding) — hpc-bridge's promise that its terms never understate the
   bill. Within it: a pass, `reconciled: true`. Above it: a **failed** result naming both, `runs: spend understated
   (worst 0.25 < bill 0.26 SU)` — a product bug, to become a hermetic test (L8). Not read: `reconciled: "unknown"`
   with the reason (`runs: ran a command; spend not reconciled (still in the queue)`, `(no login route)` …); an error
   reading it: failed, `runs: bill not read (<error class>)`. `spend` is the bill in the cap's unit (the worst case when
   it could not be read), with `unit`; `meter` is hpc-bridge's session meter for the block and `gap` the meter less the
   bill — evidence only (the meter starts at the block's job's start where hpc-bridge read it, else at the worker's
   first answer, when a negative gap is expected; the local detail says which). STATUS.md's
   runs row says which.
5. A facility route's pass writes its registry entry's `verification` block into this checkout's seed
   (`src/hpc_bridge/catalog/seed/<file>.yaml`): review and commit it, then ingest.

## A stewards sweep

Every sweep runs hpc-bridge's [stewards](../docs/hpc-bridge-vault/Planned/Stewards.md) as it ships them (on).
`--level runs --stewards` goes further: it watches each route through them, and on an SSH route runs one tiny job
for its steward (`steward_checks.py`; vault `Planned/Stewards - live sweep 2026-12.md`). `--stewards` is no longer
what turns them on; it is the watch, and it stays.

- **The flag, as the product reads it.** `HPC_BRIDGE_STEWARDS` is the runner's, before any worker starts, whatever
  your shell has: the product's default (on: the variable dropped) unless `--no-stewards` (0); `--stewards` and
  `--no-stewards` together are refused. hpc-bridge reads it once, at server start, and the runner's session reads it
  the same way. Node telemetry rides the stewards at its default (on) unless your shell sets `HPC_BRIDGE_TELEMETRY=0`.
  A steward is placed only once the Academy exchange's consent is given: a second login of its own, apart from
  hpc-bridge's (vault `Planned/Stewards.md` §8, B).
- **The consent, current.** Before any sweep the runner checks that hpc-bridge's login is CURRENT and, with stewards on
  or a personal route's runs block in the plan, that consent too, each by a real refresh of its tokens, never only that
  a token is stored (the maintainer's decision, 2026-12-17; `run.globus_state`). One that is missing, or that Globus
  refuses to refresh (revoked, or expired unused), and the sweep runs nothing: without the consent hpc-bridge submits
  no block on a personal route and places no steward. The dry run says where each stands, and gives the one command to run in your own terminal:
  `python -m live.run --globus-login`. It asks again only what is not current — hpc-bridge's own login, the
  exchange's consent, or both — and a browser opens Globus's consent page (`authenticate(stewards=True)` in a session
  asks the consent too).
- **The bill.** Each block's dry-run line says what the stewards do to it: nothing, but a one-core block's partition
  block memory where hpc-bridge's rate rule shows it billed the same (`steward_checks.bill_words`). The caps and the
  month's ledger read hpc-bridge's own terms, which include it.
- **Per route that passes runs:**
  - the node program's install is waited for first (SSH);
  - a facility route's block steward: its placement (a mailbox, or why none), then its `started`, a heartbeat and a live
    `status()`. An SSH route's block has none beside it: its own node program is judged, by what a runs sweep records of
    its node (above), and passes when it answered and the scheduler's accounting has the end its stop asked for;
  - an egress probe from the block to the exchange's address (directly, as the job's environment has it, and through
    the registry's `node_proxy`);
  - on a facility route, the stop's `end()` calls, recorded, and the scheduler's End for the block's job, by its id;
  - on an SSH route, one tiny job: the runs block's `job: {cores, gpus, memory_gb, walltime ≤ 00:05:00, cap}`,
    default one core for 3 minutes with the block's cap, running `sleep 60; hostname`. Its steward's `started` and `exit` are read,
    and it is booked and settled in the month as a block is. Its yes sits behind its own budget check.
- **No steward** passes when it is honest: a `why_none` the facts bear out, or a steward never heard on a node that
  cannot reach the exchange.
- **Kept local.** Nothing is published, and no seed is changed. `--push`, `--apply`, `--retire` and `--results` are
  refused. The results go to `<root>/stewards/<sweep>.json`. The sweep stops before anything if the caps, summed
  per unit, pass 2.

```sh
python -m live.run --level runs --stewards --dry-run [--only anvil,delta]   # blocks, jobs, the spend, the consent
python -m live.run --globus-login                                           # once, in your own terminal
python -m live.run --level runs --stewards [--only anvil,delta]             # the sweep: results in <root>/stewards/
```

**The rotation check, one rotation** (`rotation.py`, approved 2026-12-16, at most 25 SU):
- One 1-core job on Anvil personal's `shared` partition, walltime 23 h, with its steward. It is held while hpc-bridge
  rewrites the stewards' credential, about 20 h in.
- `status` runs every 10 minutes to keep the login shape up, and `credential.exp` is read hourly (every 10 minutes
  once the rewrite is due).
- It ends once the rewrite and a first-hand answer after it are both seen. Otherwise the job is cancelled by its id at
  22.5 h. Either way sacct confirms the end.
- It uses an endpoint and a session of its own, runs under caffeinate, and logs to `<root>/stewards/rotation-*.log`.
  Its 23 SU booking takes Anvil's month past the runner's 20, so run a sweep's Anvil routes first.

```sh
python -m live.rotation --dry-run     # the job, the cap, the month, the consent; nothing remote
python -m live.rotation --yes         # about 20.5 h, about 20.5 SU (at most 23)
```

The live-agent tier, which drives a model and costs money, is `agentic/`; it stays separate. It can run one scenario on a
facility (`python -m agentic run --target facility:<id>`), with the settings, the monthly ledger and the lock of this runner.
