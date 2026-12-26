# Live facility testing and the README tile

> [!abstract] In one line
> A scripted runner (no model) checks hpc-bridge on every facility the maintainer can reach, at three levels: connects, runs, full. It records each result with its date, and the README opens with a tile the runner draws — hpc-bridge's wordmark over one pill per facility known good, each route's mark showing how recently it was proven — linked to a status page, so a reader can see what works where. Decided 2026-12-08 (maintainer). **Stage 1 built 2026-12-11** (branch `feat/live-facility-badges`): the free part — the manifest, the sign-in round, `connects` on both routes, the results on `facility-status`, the daily redraw ([[#Stage 1 as built]]). **The tile replaced the per-route badges on 2026-12-12** (L33; branch `feat/facility-tile`). **Stage 2, the billed `runs` level, built 2026-12-12** (branch `feat/live-runs`; L34–L44, [[#Stage 2 (runs) as built]]). **Facilities run in parallel since 2026-12-12** (branch `feat/live-parallel`; L45–L48, [[#Parallel per facility (2026-12-12)]]). `full` is not built yet. It follows [[Facility routes]].

## Why

Only real facilities find some bugs. Two ad-hoc Anvil sessions (2026-11) found eight that the hermetic and fake-cluster tiers missed. A re-prove of the registry (2026-10-06) found three of four facilities broken in ways no entry could see ([[Registry health]]). Nothing re-checks a facility on the next release, and a reader of the README cannot tell which facilities work today. The maintainer asked for real-facility testing to be systematic on 2026-11-11, set its budget on 2026-11-30, and asked for README badges on 2026-12-08.

## Decisions (maintainer)

- **L1. Every facility the maintainer can reach gets a badge** (2026-12-08; a pill on the tile since L33, once a route passes). The table below lists them; Stampede3 is added once its account clears.
- **L2. A badge shows the level reached and the date, per route** (2026-12-08). The levels:
  - **connects** (free): sign-in; the endpoint comes up; on the personal route, login-node commands answer.
  - **runs** (billed, small): one block runs a command, and the spend is reconciled with the scheduler's own record.
  - **full** (billed, personal route): Jobs, a campaign and a swarm.

  Colour: green if passed within 30 days, yellow within 90, grey if older, red if the last run failed. "Skipped" (not signed in) never turns a badge red. (Since L33 the same four states are the tile's marks, in shape as well as colour.)
- **L3. Results live on a `facility-status` branch that is never merged** (2026-12-08). It holds one JSON file per facility plus what is drawn from them (the badges' JSON until L33; the tile and STATUS.md). The README reads it, so a sweep needs no PR.
- **L4. The maintainer starts a sweep, with one sign-in round** (2026-12-08). The runner lists the facilities whose MFA connection is not open, and the maintainer signs in to each once, in their own terminal (24 h connections). Then it runs without them. It never handles a password or one-time code ([[MFA and interactive SSH auth]]).
- **L5. A standing budget** (2026-11-30): at most 2 SU or node-hours per run and 20 per month per facility, GPU opt-in, every run reporting its spend. The runner enforces it.
- **L6. What each facility charges is the maintainer's to set** (2026-09-04, 2026-11-30, 2026-12-08). The runner reads
  each facility's allocation from a gitignored local file; no project id is written in the repo, which is public
  (2026-12-09). One allocation per facility, chosen by the maintainer; any other project the maintainer belongs to is
  never charged.
- **L7. No model in the runner.** It drives hpc-bridge's own functions. The live-agent tier (`agentic/`) stays separate.
  Since 2026-12-26 it can run one scenario on a facility, with this runner's settings, ledger and lock (below).
- **L8. Every live finding becomes a hermetic or fake-cluster test,** so the live suite stays small.
- **L9. The runner lives in a top-level `live/`** (2026-12-11), beside `src/`; the paid live-agent tier `agentic/`
  stays separate (L7). In stage 2 it absorbed `agentic/registry_reprove.py`, removed 2026-12-25.
- **L10. The badges are in the main README and point at files on `facility-status`** (2026-12-11; the badges
  superseded by the tile, L33, which keeps the rule: written once on `main`, drawn on `facility-status`). The README's
  table is written once, on `main`; a sweep commits to `facility-status` only. A badge was
  `[![Crux personal](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/globus-labs/hpc-bridge/facility-status/badges/crux-personal.json)](https://github.com/globus-labs/hpc-bridge/blob/facility-status/STATUS.md)`.
- **L11. `facility-status` is an orphan branch** (no code history), worked on in its own worktree that the runner
  creates, never the main checkout (2026-12-11).
- **L12. Re-colour daily** (2026-12-11; since L33 it redraws the tile, whose marks age the same way, and the badge
  text below is gone). A badge's colour depends on its result's age: `brightgreen` for a pass within
  30 days, `yellow` within 90, `lightgrey` when older; `red` when the last run failed; a `skipped` run never changes
  it (the result before it stands); a route never run is grey "not yet run". So that the colour stays true without a
  sweep, a stdlib-only `live/recolour.py` recomputes every badge from the per-facility results by date, and a
  scheduled workflow (`.github/workflows/facility-status.yml`: daily cron and `workflow_dispatch`, `contents:
  write`, the default token only) runs it from `main` on a checkout of `facility-status`, commits and pushes only
  what changed, and does nothing until the branch exists. The badge's label is the route (`facility` / `personal`),
  its message `<level> · <YYYY-MM-DD>` (or `failed · <date>`, `not yet run`).
- **L13. A teardown never closes the shared SSH ControlMaster** (2026-12-11): a product change on its own branch
  (ControlPersist reaps an idle master); the runner ends every `connects` with a full teardown and builds nothing
  around the master.

From the first review of the build (2026-12-11):
- **L14. Privacy by allow-list.** The public results are built from an allow-list, never from scrubbed raw text. A
  reason is a step and a failure kind from a fixed vocabulary (`live/public.py`: `connect: not up within 15 min`,
  `ssh: cannot reach`, `versions: command failed (rc 2)`, `teardown: not confirmed (up)`, `error: RuntimeError` …);
  evidence holds allow-listed keys with strict values (versions `^\d+(\.\d+){0,2}$`, three parts at most since the
  second review, counts as ints, phases and statuses from hpc-bridge's own literals), every pattern matched whole. A
  schema check of every file on the branch gates every commit (exit 3). What hpc-bridge or a facility printed stays in
  the local log (scrubbed, 0600).
- **L15. Ctrl-C loses nothing and leaves nothing unsaid.** The route in flight is `interrupted` (skipped, never a
  pass); its teardown still runs, with further Ctrl-C held off until it ends (L21); one that does not finish names the
  endpoint and how to tear it down. The log and the results so far are always written (exit 130).
- **L16. Git can neither lose a result nor force anything.** The worktree is prepared and cleaned before any connect;
  a sweep's results are saved under `<root>/results/` before git is touched (`--apply` publishes them later); before
  a commit the worktree is reset to origin's branch (L20), so the commit fast-forwards whatever the daily re-colour
  pushed. Never a force-push.
- **L17. One clock reading**, after the sign-in round: the sweep's id and every result's date, UTC.
- **L18. The never-bills rail is tested at run time.** The end-to-end test runs behind guards on every server entry
  point the runner can reach, bound by their real signatures (a shape or a spend confirmation by position counts); the
  source scan stays as a second line.
- **L19. The runner's state, all of it.** Its plugin data too (`CLAUDE_PLUGIN_DATA=<root>/plugin-data`: the registry
  cache a probe writes), and the per-user overrides (`HPC_BRIDGE_SSH_USER`, `_SSH_KEY`, `_SCRATCH`, `_REMOTE_VENV`,
  `_CATALOG_FILE`) dropped. The remote endpoint venv stays shared with the maintainer's own: hpc-bridge keys it per
  endpoint version and Python, side by side (`{venv}-endpoint-<gce>-py<X.Y>`), so a different pin builds its own. A live
  endpoint's title in the Globus web app is its name too.

From the second review (2026-12-11):
- **L20. Origin is the source of truth.** A sweep (or an `--apply`) resets the worktree to `origin/facility-status`
  and puts only its own results on top; it never unions the worktree's own documents. A result removed on origin by
  hand stays removed. A sweep run without `--push` leaves a local commit that the next sweep sets aside, and says so:
  its results come back only by an explicit `--apply` of its kept file. Wherever results combine, the later sweep
  wins: an `--apply` of an older sweep changes nothing it has since been superseded on.
- **L21. The file set derives from the documents** (amended by L25). A publish (and the daily re-colour) writes
  exactly the files the facility documents imply and deletes every other generated one, so no stale badge stays
  behind. `check_tree` stays strict.
- **L22. Ctrl-C at the terminal is held off too** (completed by L26). A terminal Ctrl-C signals the whole foreground
  process group, the teardown's ssh included, whatever Python does with its own SIGINT: during a teardown (and the
  results' write) the runner turns the terminal's ISIG off and restores it after, an error included. With no terminal
  it says so and holds off its own SIGINT. A cancel that reaches the shielded teardown waits for it; it is never
  abandoned.
- **L23. The runner shares the maintainer's open SSH sign-ins** (maintainer, 2026-12-11). Its state stays its own,
  but its hpc-bridge keeps its SSH sockets in `~/.hpc-bridge/cm` (`HPC_BRIDGE_SSH_CONTROL_DIR`, PR #322;
  `--ssh-control-dir` names another), where the maintainer's ssh config keeps their MFA facilities' masters, so a
  connection already open is used. The sign-in round checks the masters where hpc-bridge will look, and for one not
  open prints the maintainer's own `ssh <alias> true` when their config lands it there (`ssh -G`: ControlMaster on,
  ControlPersist, ControlPath `<dir>/%C`), else hpc-bridge's pre-auth line for that dir. Safe since a teardown never
  closes a shared master (#321). A bad dir (relative, too long, a symlink, a file, another user's) is refused before
  anything is done; a `--root` inside `~/.hpc-bridge` is refused (the runner's state is never the maintainer's), and
  hpc-bridge still refuses its default state dir outright (`HPC_BRIDGE_TEST_GUARD`). The refusal of a root too long
  for a socket path, which only kept hpc-bridge off the maintainer's masters, is gone. **Before PR #322** hpc-bridge
  ignores the setting (an unknown env var) and keeps its sockets in the runner's state dir: the runner says so, and
  its sign-in lines then open masters there.
- **Smaller rulings:** `--dry-run` wins everywhere (with `--apply` it prints what would be committed and touches
  nothing); an `--apply` colours the badges as of today, UTC, and its commit message names the sweep by the id the
  file holds, never the file's name; the runner removes its own worktree registration when its folder is gone and
  never runs a repo-wide `git worktree prune`; the versions are never read from a command's output (L24).

From the third review (2026-12-11):
- **L24. The versions are the canary's.** hpc-bridge's session wrapper takes the endpoint venv off PATH for every
  `run_shell` (`session_shell.ENDPOINT_VENV_SCRUB`), so a login-shape `python3` is the node's own, with no endpoint to
  ask: the earlier marker-line check failed on every real personal route (its fake answered 0). The Python and endpoint
  versions are the login worker's canary's structured fields (`CanaryResult.worker_python`, `worker_gce`; the canary
  is never wrapped), each published only when it matches the version pattern; no command asks for them. The fakes now
  answer as the wrapper does (a `python3` without the endpoint fails).
- **L25. Publishing keeps every document and route; `--retire` is the one way out.** A sweep or an `--apply` from an
  older checkout, whose manifest lacks a facility or a route a newer one added, must not wipe its results: the rebuild
  keeps every document and route on the branch, known to the manifest or not, and deletes only generated files no kept
  document implies. `python -m live.run --retire FACILITY[:ROUTE]` (repeatable, `--dry-run` aware) removes one on
  purpose — results, document (or the route in it) and badges — on top of origin's branch. A route dropped from the
  manifest therefore stays (with its badge) until retired; a retired facility the manifest still lists comes back,
  "not yet run", at the next sweep.
- **L26. A Ctrl-C typed during the hold is read, not lost.** With ISIG off no SIGINT comes, so during a hold ICANON is
  off too and the runner reads the terminal: a 0x03 is a press, said once (the teardown finishes, the route is marked
  interrupted and the sweep stops after it); a 0x1c (Ctrl-\\) gives the terminal back and quits at once (SIGQUIT), as
  it always did. On the way out the terminal is restored and pending input flushed (`tcflush`), so no stray `^C` reaches
  the shell. The terminal is touched only from the foreground (`tcgetpgrp == getpgrp`): from the background
  `tcsetattr` would stop the run (SIGTTOU), so there it is left alone, said once, and only the runner's own SIGINT is
  held.
- **L27. A sign-in must outlast the sweep.** The maintainer's own `ssh <alias> true` is offered only when their ssh
  config lands its master in the shared dir AND keeps it at least 8 h (`ControlPersist`; `--sign-in-min-hours`);
  otherwise the runner prints hpc-bridge's own line, which keeps it 24 h.
- **L29 (fourth review). git runs with the terminal as the maintainer has it.** The watcher of L26 would eat a
  credential, passphrase, host-key or pinentry prompt, so around git (the results' write, the commit, the push) only
  the runner's own SIGINT is held, and git runs with `GIT_TERMINAL_PROMPT=0`: a push that needs the maintainer fails
  fast, says "git needs you to authenticate first", keeps the results and gives the `--apply … --push` command (exit
  4). The watcher returns when the terminal hangs up (an empty read) instead of spinning.
- **L30 (fourth review). An open sign-in that may not last is warned about.** A master already open whose
  maintainer's ssh config keeps it under the minimum (`ssh -G` ControlPersist < `--sign-in-min-hours`) is named, with
  its persist time and how to replace it with one kept 24 h; the round neither asks nor skips for it.
- **L31 (fourth review). A document a checkout does not know passes through; one it would change must validate.**
  What a newer checkout published (a stage-2 evidence key, say) is already public. A document this run does not change
  is written back byte for byte and is not checked (`public.within`: origin's, or origin's minus retired routes); one it
  changes must pass this checkout's allow-list after the change, else the run refuses — "this checkout is older than
  the results on facility-status: update it" (exit 3). `--retire` of such a document is allowed. STATUS.md and the
  badges render only the routes, levels and fields this checkout knows (a badge of a route it does not know is kept as
  it is), so `check_tree`'s STATUS.md equality still holds and no unknown key is ever copied verbatim.
- **L32 (the first live sweep, 2026-12-11). Every call into hpc-bridge has a budget.** Midway3's probe hung over SSH
  for 16 minutes, and the sweep with it: the 15-minute wait had been checked only between calls. Each call now runs
  under `asyncio.wait_for` (`connects._within`): the connect phase, the probe included, within `CONNECT_WAIT_S` (one
  deadline per route), each login check within `LOGIN_CALL_S`, each teardown call within `TEARDOWN_CALL_S`. A call that
  never answers is `connect: not up within 15 min` or `login: no answer in time`; the teardown runs either way, and one
  that never answers is "not confirmed", with the endpoint named for a teardown by hand. hpc-bridge's SSH helper kills
  its ssh child when cancelled.
- **L28. A set-aside sweep is never silently lost.** Every run on `facility-status` ends by listing each saved sweep
  in `<root>/results/` whose results origin does not have yet (one that would change origin's documents if applied),
  with the exact `python -m live.run --apply <file> --push` for each; a `--push` run (sweep or `--apply`) says it at
  its start too.

From the design review of the README's presentation (2026-12-12; the maintainer chose boards D and E of the design
canvas, and its encoding board):
- **L33. The tile replaces the badges; one link, to the status page** (maintainer, 2026-12-12). The README's wordmark
  and its "Where it runs" table of shields badges give way to one image the runner draws, `tile.svg` on
  `facility-status` ([[#The README tile]]), linked to `STATUS.md` there ([[#The status page]]), with a small "What
  these mean" link under it to the same page. The tile names the facilities known good itself, so the README names
  none and needs no edit when one joins. The badge JSON is no longer generated; a rebuild (a sweep's, an `--apply`'s,
  a `--retire`'s or the daily redraw's) deletes the old `badges/`, and the allow-list refuses a badge file. Decided
  with it:
  - *the facilities shown:* those with at least one route passing (L1's "known good"), in the manifest's order; a
    stale pass is shown (hollow), a route whose last check failed is a ✕ beside a passing one;
  - *the documents carry what the page shows* (schema 2): the manifest's short name (`short`: the pill, `connect to
    <short>`), `org` (who runs a facility's own endpoint: "<org>'s own endpoint", else "the facility's own
    endpoint"; a field, not derived from the name) and each route's needs line, copied at every sweep, so the tile
    and the page are drawn from the branch alone and the daily redraw needs neither the registry nor the manifest;
  - *the needs lines are reviewed text:* one line per route in `live/facilities.yaml`, public facts only (from the
    registry entries' `account_hint` and `auth_method` and the user docs), one line with no markup, address, path or
    link (`public.NEEDS`); given the manifest, `check_tree` publishes none but the manifest's own. A facility route's
    line names the project to charge too (an account is required there as well);
  - *the page:* one row per route and level decided (so each date is that level's own), skips not shown (they change
    nothing), the key extended to every mark state, no h1 (the tile heads it).

From the build of stage 2, the `runs` level (2026-12-12; the maintainer's spec of that day, and its approved first
sweep):
- **L34. The budget check is hpc-bridge's own terms, before anything bills.** The route is bound, then
  ensure_endpoint_up is asked for the block with no spend confirmation: `needs_confirmation`, with the block's terms
  (`max_node_hours`, `max_charge` and its unit), nothing provisioned. The terms must be the block the maintainer
  configured (the one account, the partition, the walltime, the size), else `skipped`, `runs: terms not as asked` — a
  call whose arguments hpc-bridge refused answers with the *current* terms, so they are always compared. The worst case
  is read in the cap's unit (`runs.price_of`): node-hours, `max_node_hours`; SU, `max_charge` where it is in SU or
  Slurm's billing units, and the cores held × hours where no memory can raise them (the larger); GPU-hours, the GPUs
  held × hours, and `max_charge` over one GPU's billing weight where known (the larger). Where the terms converted the
  cost to the registry's allocation unit (L49), their figure in the cap's unit instead — and none in another of its
  units. Not readable (a size or walltime the facility keeps to itself): `runs: cost not known`, skipped.
- **L35. Caps per route, and the month in a local ledger.** Each route's cap is in the gitignored local file (`runs:
  {route: {…, cap: "0.5 SU"}}`, SU / GPU-hours / node-hours), at most 2 (L5's per-run ceiling, refused at load). The
  month is 20 per facility per unit (L5), counted in `<root>/spend.json` (0600, never on the branch): a block is
  reserved there at its worst case BEFORE the billed call and settled to the scheduler's figure once read; one never
  read stays at its worst. A GPU block needs the facility's `gpu: true` (L5's opt-in), in the config and in the terms
  (a route whose default holds a GPU, Delta's, is refused without it). A GPU-hours cap on a block that holds no GPU
  has no worst case (never 0): `runs: cost not known`. Since the review (L43) the month is read at each reservation,
  and a ledger amount that is not a finite number ≥ 0 stops the sweep as an unreadable ledger does.
- **L36. A billed call only behind a passed budget check.** Every spend confirmation and compute-shape command is a
  method of `runs.Billed` whose first statement is `_require_approval(app)`: the budget check records an approval for
  that app only once it passed, and it is revoked when the route ends. The source scan holds it (billed names only in
  `live/runs.py`, each in such a function); the runtime guards hold it in the sweeps: at `--level connects` no billed
  call at all, at `--level runs` none for an app without a passed check.
- **L37. A queue budget; a cancel only by job id.** A block still queued past `queue_wait_min` (default 30; 90 since
  L47) is stopped
  and the route `skipped`, `runs: queued too long` (a busy queue is not hpc-bridge's failure) — `failed` when that stop
  is not confirmed (the block may still start and bill; review of stage 2). The runner itself never
  cancels anything: a personal route's block is released by hpc-bridge's stop (its cancel, by job id); a facility
  endpoint has no cancel, so the job id and `scancel <id>` / `qdel <id>` are named (`runs.cancel_command`, which takes a
  checked job id only). Ctrl-C mid-block: the block is stopped first (shielded, as a teardown is), then the route torn
  down, and what may still bill is said with its job id and cancel command.
- **L38. The reconciliation: one test, the terms' worst case against the bill** (the maintainer's decision,
  2026-12-12, replacing the build's meter-against-bill tolerance). The bill is the scheduler's record of that job id,
  every run of it (Slurm `sacct -X -D -j`: billing TRES × elapsed for SU, nodes × elapsed for node-hours, GPUs ×
  elapsed for GPU-hours; PBS `qstat -x -f -F json` through `meter.parse_pbs`). `reconciled: true` — a pass — when the
  bill is at most the worst case hpc-bridge's terms gave for the block before it started, with only the scheduler's
  rounding allowed (`runs.ROUNDING_S`, 5 s of the block's walltime): the product's promise that the terms never
  understate the bill. Above it, a FAILED result naming both, `runs: spend understated (worst <W> < bill <B> <unit>)`
  (a product bug: L8). Not read: `"unknown"`, with the reason; an error reading it: FAILED, `runs: bill not read
  (<error class>)` (L44). hpc-bridge's session meter is still measured — its figure on the stop's answer (node-hours,
  from the block's job's start where hpc-bridge read it, else the worker's first answer — `Billed.meter_from`, said
  in the local detail — to the release; on a facility route to the latest end the stop named for the block
  it left, `LeftBlock.until`, which the stop banks into the session's spend), priced at the terms' own rate (worst case
  ÷ `max_node_hours`) — and published beside the bill (`meter`, and `gap` = meter − bill), never deciding anything.
  Until 2026-12-13 the runner added that facility tail to the stop's figure a second time (`left_bound_h`): sweep 1
  read Anvil's facility block at 0.497 SU against a bill of 0.038 (worst case 0.25), and the sweep of 2026-12-13
  Delta's at 0.163 GPU-hours against 0.038 (worst case 0.09) — twice the walltime less the seconds the block had run.
  Counted once, a facility block whose idle window hpc-bridge does not know reads its walltime: an upper bound, the
  most the terms said it could cost. The published `spend` is the bill, else
  the worst case — never under.
- **L39. A facility route's accounting over its personal route.** A facility endpoint has no login shape: its block
  is read by job id over the same facility's personal route once that route has run in the sweep (its connects
  passed), with a login node brought up for the read and torn down after; with no such route, `unknown`, `no login
  route`.
- **L40. A facility route's pass writes its verification block.** That is: the
  facility's published metadata before and after the block (unchanged, else not written: the proof is of neither
  state) and what the worker reported, into the checkout's seed — reported as a file to commit and ingest, never
  committed by the runner. The seed edit is `live/verification.py`.
- **L41. The public fields of a runs result.** `spend` (the result's own field, now a strict number: at most four
  decimals, 0 to 9999), and in its evidence `unit` (SU, GPU-hours, node-hours), `reconciled` (true, false,
  "unknown"), `meter` (hpc-bridge's session meter, a strict number) and `gap` (meter − bill, signed, strict), `cpus`
  (what `nproc` showed), `block` and `release` (hpc-bridge's statuses). No account, job id, hostname or accounting
  text: they stay in the local log. STATUS.md's runs row: "started a small billed block, ran a command on a compute
  node, and the scheduler's own record of its cost stayed within what hpc-bridge said it could cost" — or that it was
  not checked; an understatement's failure row says the scheduler billed more than hpc-bridge said the block could
  cost, with both figures.

From the review of stage 2 (2026-12-12; confirmed findings):
- **L42. One sweep at a time on a runner's dir.** Two would share its ledger (each losing the other's reservations),
  its hpc-bridge state and its endpoint names. A sweep, at either level, takes an exclusive non-blocking `flock` on
  `<root>/sweep.lock` before anything remote and holds it until it ends; a second one says so in one line and exits 2
  (nothing run). A dry run needs no lock.
- **L43. The month is the block's own.** It is read (UTC) at each reservation — the budget check and the booking in
  one month, the one the block starts in — never fixed at the sweep's start (a sweep across midnight books the later
  block in the new month).
- **L44. The teardown always runs; an error reading the bill is a failure.** After the release, the teardown runs in a
  `finally`. An error (not a Ctrl-C) in the accounting read fails the route, `runs: bill not read (<error class>)`, the
  ledger keeping the worst case; a ledger that cannot be saved when a block is settled is said, and stops neither the
  route's result nor the other routes, whose results, log and verification files are still written.

After the first billed sweep (2026-12-12: Delta and Expanse lost to queues longer than the 30-minute wait; the
maintainer approved L45–L47, and L48 is a confirmed bug):
- **L45. One worker process per facility, at most `--jobs N` at once (default 4).** A facility's routes stay one after
  another in its worker (they share a login node and an account; some debug queues allow one job per user). The
  parent holds `<root>/sweep.lock` for the whole sweep, starts and watches the workers, writes one results file and
  one log, and pushes once. Each worker keeps hpc-bridge's state in `<root>/state/<facility>` (one bound endpoint, one
  meter, one spend approval: never shared across facilities), and shares the one Globus login (signed in once: below)
  and the maintainer's SSH sign-ins (different facilities, different hosts). The first Ctrl-C goes to every worker;
  each worker's shielded release and teardown still run, and the parent waits for them, then says what may still bill.
  `--jobs 1` is the sequential sweep; `--dry-run`, `--only`, `--level` and `--push` are unchanged.
- **L46. The month's ledger under a lock.** Every load-check-reserve-save and every settle happens under an exclusive
  `flock` on a sidecar, `<root>/spend.json.lock`, the file re-read from disk each time, never trusted from memory:
  two workers booking at once can neither lose an entry nor pass a facility's monthly 20 in a unit.
- **L47. Shorter blocks, longer waits.** A runs block's walltime defaults to `00:05:00` (the check needs under a
  minute; a short job backfills), and `queue_wait_min` to 90 (pending is free).
- **L48. An SU bill in the facility's own units.** Expanse's partitions bill by MAX_TRES with
  `TRESBillingWeights=cpu=3600,mem=1800.00G,node=0` (read live 2026-12-12): one core-hour is 3600 billing units, and its
  SU are core-hours, so a bill of billing × elapsed failed every Expanse block "spend understated" at 3600 times. An SU
  bill is its billing over a committed per-facility constant, billing units per SU (`runs.BILLING_UNITS_PER_SU`:
  Expanse 3600, every other facility 1). Never the partition's live CPU weight: the first build divided by it, and the
  review of the parallel build (2026-12-12) found that elsewhere a weight is a price — Anvil's `highmem` (`CPU=4.0`,
  in the repo's own seed) charges a core-hour 4 SU, so its bill would have read 4× low and passed an understated worst
  case. The live weight is still read at reconciliation (`scontrol show partition <p> -o`; not a finite number above 0
  counts as none) and said in the result's local log, as evidence only (its public evidence keeps to the allow-list,
  L41). Since L49 the constant is the registry's (`BILLING_UNITS_PER_SU` is gone).

After the third billed sweep (2026-12-13; the user chose option A of three):
- **L49. One factor, the product's: terms in the allocation's own unit.** NCSA charges Delta's allocations Slurm's
  billing ÷ 1000 (its job accounting; the running-jobs charge factors × 1000 are the seed's weights): A100-normalised
  GPU-hours on its GPU partitions, core-hours on `cpu`. The product had quoted Delta in raw billing units (accurate,
  but not what a balance counts); the runner had read GPU-hours as billing ÷ the PARTITION's own GPU weight — right on
  a 1.0 partition (gpuA40x4-interactive, ghx4: the sweeps that passed), twice the allocation's figure on gpuA40x4 and
  UNDER it 1.5× on gpuA100x8 and 3× on gpuH200x8. Now a registry fact, `defaults.allocation_units` ([[Facility
  catalog]]: Delta `{1000, gpu: GPU-hours, cpu: core-hours}`, DeltaAI `{1000, gpu: GPU-hours}`, Expanse `{3600, cpu:
  SU}`), which the terms quote a block's cost in, and which the runner reads its bill by. The runner's factor is the
  terms' own (`Billed.per_unit`, review round 1): where they converted the cost (their `charge_unit` is a registry
  unit's name — hpc-bridge never puts one on a raw figure), the worst case is their figure in the cap's unit (in
  another of the allocation's units, e.g. GPU-hours against an SU cap: not priced, `runs: cost not known`), and the bill
  is billing ÷ the factor (no `billing=` in the record: not known); anywhere else main's rules exactly, the GPU's own
  weight included (`Billed.gpu_weight`). Expanse's terms state no charge (no weights curated), so there the factor
  applies where the registry names the cap's unit (SU) for the partition the terms name, and only reads the bill — in
  one place now, beside Delta's. Taking the factor from the terms, never from a partition looked up apart, means a
  template that drops the partition (the terms name none) can never read the bill ÷ the factor against a worst case in
  raw billing units. The sweeps' figures still reconcile (pinned: Anvil 0.0125 and 0.0384 SU, Expanse
  0.0103 SU, Delta 0.0225 and 0.0378 GPU-hours, DeltaAI 0.0095 GPU-hours; `tests/test_allocation_units.py`). The
  runner reads the PUBLISHED registry: re-ingest before the next sweep, or Expanse's bill reads 3600× (a false
  `spend understated`) and Delta's GPU-hours blocks are refused over their caps (billing units read as GPU-hours).

## The facilities

| Facility | Routes | Charges | Levels | Sign-in |
|---|---|---|---|---|
| Anvil | facility, personal | an ACCESS allocation (CPU and GPU accounts) | all | Globus; SSH key |
| Delta | facility, personal | an ACCESS allocation (GPU account) | all | Globus; NCSA password + Duo |
| DeltaAI | personal | an ACCESS allocation | all | NCSA password + Duo |
| Expanse | personal | an ACCESS allocation | all | ACCESS password + one-time code |
| ACES | personal | an ACCESS allocation | all | a key from the ACES portal (49 h), through a jump host on port 8822 |
| Bridges-2 RM | personal | — (no core-hours left) | connects | PSC password; down for a migration from 2026-11-09 (4–6 weeks) |
| Perlmutter | personal | a NERSC project (GPU) | all (GPU) | NERSC MFA |
| Polaris | facility, personal | an ALCF project | all | Globus; MobilePASS+ |
| Aurora | personal | an ALCF project (ends 2027-01-17) | all | MobilePASS+ |
| Crux | facility, personal | an ALCF project | all | Globus; MobilePASS+ |
| Sophia | personal | an ALCF project | all | MobilePASS+ |
| Midway3 | personal | a UChicago RCC account | all | Duo |

**Delta and DeltaAI were paused** from 2026-12-08 until NCSA Duo was enrolled on the maintainer's new phone; back on
2026-12-09.

Facilities without a registry entry (now ACES, Bridges-2, Midway3) are tested as brought clusters first; the manifest's `details` correct the probe's proposal with public settings. ACES's puts hpc-bridge's endpoint venv on its scratch (`venv_dir`, #324): its `/home` allows 10,000 files, and the 2026-12-11 sweep's bring-up failed building the venv there ("Disk quota exceeded"; nothing started) — its `connects` is to be re-run. Perlmutter, Aurora, Sophia and DeltaAI passed `connects` on 2026-12-11 and joined the registry from the configurations their probes found, curated (personal route only); the manifest names their entries. Each is added to the registry once it passes `connects`, from the configuration the probe found. Crux joined the registry with both routes in 0.1.34 (2026-12-10).

## Design

### The facility list (manifest)
Two YAML files beside the runner (as built, 2026-12-11):
- **`live/facilities.yaml`, committed: public facts only.** Per facility: an id (its document's name), a display name,
  a short name (`short`: the tile's pill, `connect to <short>`), the organisation that runs its own endpoint (`org`),
  one needs line per route (`needs`: STATUS.md's "You need", L33), the
  registry id (or null for a brought cluster, whose routes are `personal` only), the routes with their sign-in kind
  (`globus` for a facility route; `key` or `mfa` for a personal one), the levels that apply, and at most the public
  login host; optionally `paused` (a reason: every sweep records it as skipped) and, for a brought cluster,
  `details` (public corrections to the probe's proposal, e.g. Midway3's `interface: bond0`). A per-user key there
  (`account`, `ssh_host`, `alias`, `user`, `gpu`, `project` …) is refused, at any depth, and so is a registry id the
  seed does not have or a route it does not offer.
- **`live/facilities.local.yaml`, gitignored: the maintainer's.** Per facility: `ssh_host` (the host or alias their
  `~/.ssh/config` knows: required for a brought cluster, optional for a registry personal route, whose registry host
  is the default), `accounts` (route → the one allocation it may charge), `gpu` (the GPU opt-in) and `runs` (route →
  its block: `partition`, `cores` / `gpus` / `whole_node` / `nodes`, `walltime` (default `00:05:00`, L47), `cap` (a
  number and a unit: SU, GPU-hours or node-hours) and `queue_wait_min` (default 90, L47); the partition and size default to the
  registry route's, L35); and `scrub`, more strings never to publish. `live/facilities.local.example.yaml` is the
  committed template, with placeholders.

### A sweep
1. **Sign-in round.**
   - `ssh -O check <alias>` for each `mfa` facility.
   - List the ones not open, with the line to run (`ssh <alias> true`), and wait until the maintainer says go.
   - Check the Globus login once (`authenticate` status).
   - A facility still closed is `skipped`.
2. **Per facility and route, in order, stopping at the first failure:**
   - **connects:**
     - `connect_facility`, then wait for the endpoint;
     - on the personal route: `run_shell(shape="login")` for the scheduler listing, the allocation listing where a parser exists, and the Python and endpoint versions;
     - then stop. On the facility route this is attach and detach.
   - **runs** (built 2026-12-12: [[#Stage 2 (runs) as built]]):
     - the budget check: the worst case from hpc-bridge's own terms, against the route's cap and what is left of the facility's month; refuse before asking otherwise;
     - one block as configured, `hostname; nproc`, then stop;
     - once the job has left the queue, read the scheduler's accounting for its job id (`sacct -j` / `qstat -x -f`) and compare it with hpc-bridge's figure for the block.
     - On a facility route a pass writes the entry's `verification` block (L40).
   - **full** (personal route only):
     - `submit_job` (a tiny job), `open_campaign` (two rows, drain), then a one-node swarm with one command;
     - each is stopped and checked to have left the queue.
3. **Results.**
   - One JSON file per facility on `facility-status`, in its own worktree, never the main checkout. Per route and level it records: result, date, hpc-bridge version, spend, and a short reason; beside them, the manifest's short name, `org` and needs lines (L33).
   - `tile.svg`, the README's tile ([[#The README tile]]), drawn as seen that day.
   - `STATUS.md`, the status page ([[#The status page]]).
   - Committed, then pushed at the end of the sweep the maintainer started.

### The README tile
The README opens with one image, `https://raw.githubusercontent.com/globus-labs/hpc-bridge/facility-status/tile.svg`
(width 640, centred, static alt text "hpc-bridge: the HPC facilities it has been tested on — click for details"),
linked to `STATUS.md` on the status branch: the tile is the one link (L33; a small "What these mean" link under it
was taken out, the maintainer, 2026-12-12). It
replaces both the wordmark image and the "Where it runs" table. The tile (`live/tile.py`, drawn by
`status.render_tile`; stdlib only, as the daily redraw needs) is the design's board D in the wordmark's brand
(`docs/media/wordmark.html`): the navy tile (`#10233a`, a faint white edge, radius 18) with the chevron, `hpc-bridge`
and the block cursor on top, then one pill (`#18324f`, radius 8) per facility with at least one route passing, in the
manifest's order, flowing in centred rows as full as the tile's width allows. A pill holds:
- three depth chevrons: the deepest level any of its routes passed lit in the accent (`#56d0d6`), the rest dim
  (`#2b4560`);
- the facility's short name, semibold monospace;
- one mark per route: a dot for the facility route, a block cursor for the personal one, each in its route's state —
  solid accent for a pass within 30 days, solid `#2e7f86` within 90, hollow (1.5 px `#7d8da0`) when older, a coral
  `#ff7b72` ✕ when the last check failed, a dashed `#5b6f86` outline when not checked yet. Shape changes as well as
  colour; a skipped run changes nothing (L2).

System fonts only (`ui-monospace, 'SF Mono', Menlo, Consolas, 'DejaVu Sans Mono', monospace`): every text run's width
is fixed (`textLength`, `lengthAdjust="spacingAndGlyphs"`, 0.6 em a glyph) and the layout computed from those widths,
so no OS's font can make it overflow. `role="img"`, and a `<title>` and `aria-label` that say each facility and each
route's state in words (no dates, so the tile changes only when a state does). No external reference, script or
foreignObject. The allow-list requires `tile.svg` to be exactly what the documents draw as seen that day.

### The status page
`STATUS.md` on `facility-status` (board E; GitHub Markdown only, drawn by `status.render_status` from the documents
alone, with no date of today in it, so it changes only with the results):
- the tile (`tile.svg`, a relative path, width 600) and a one-line key: the chevrons, the dot, the cursor and each
  mark state;
- one section per facility, A to Z by name (no h1: the tile heads the page): a heading; a table — Way in ("<org>'s
  own endpoint (no SSH)", or "the facility's own endpoint (no SSH)" without an `org`; "your own endpoint over SSH") /
  Checked / Result / What that proved — with one row per route and level decided (a route with none: "not checked
  yet"), what a level proved in plain words (connects on a facility route: "attached to the facility's endpoint and
  let go"; on a personal route: "set up on a login node, ran commands there, left nothing running"; a failure: "the
  check failed (<step>: <kind>)"); "Try it", a code block `connect to <short>`; "You need", each route's line from the
  manifest; "Not checked yet", the levels above the deepest passed. Skips are not shown (L2: they change nothing);
- a footer naming the hpc-bridge version of the latest results and linking here.

### Rails
- Spend stays inside L5 and L6. A wait whose estimate passes the run's walltime is `skipped`, not billed.
- `qdel` / `scancel` by job id only. Every billed step ends with a stop and an empty-queue check.
- The runner's own state directory, never `~/.hpc-bridge` (`HPC_BRIDGE_STATE_DIR`). SSH reuses the maintainer's connections through their `~/.ssh/config`.
- A failure leaves its evidence: the step, hpc-bridge's answer, and the job id, in the facility's JSON.

### The README, until 2026-12-12
A "Where it runs" table, one row per facility, with one shields badge per route (`badges/<id>-<route>.json` on the
branch: label the route, message `<level> · <date>`) — only the facilities and routes whose check had passed (the
maintainer, 2026-12-11: "the badges for facilities that are known good"). The tile replaced it (L33).

## Stage 1 as built (2026-12-11)

`live/` (L9): `run.py` (the CLI and the sweep), `manifest.py`, `signin.py`, `connects.py`, `scrub.py` (the local
log's), `branch.py`, and the stdlib-only `status.py` (the results format, the tile's states and STATUS.md), `tile.py`
(the tile's SVG, since L33), `public.py` (the allow-list, L14) and `recolour.py`. Tests: `tests/test_live_runner.py` (hermetic, in the unit tier): the end-to-end
sweep runs behind runtime guards on every server entry point it can reach (L18), and a source scan fails if anything
in `live/` names a billed call (`shape="compute"`, `confirm_spend`, `ensure_endpoint_up`, `submit_job`, `run_batch`,
`open_campaign`, `open_swarm`; `export_handoff` until consolidation Stage 3 deleted it). Since stage 2 the scan allows a block in `live/runs.py` alone, each
billed call behind a passed budget check (L36).

- **`connects`, facility route:** `connect_facility` (attach; `needs_account` is a pass), then `teardown_endpoint`
  (a detach: this process's state only). No SSH.
- **`connects`, personal route and brought cluster:** `connect_facility` until the login node is up (`provisioning`
  polled for up to 15 minutes; a brought cluster is probed afresh every sweep — the config a sweep before proved is
  dropped from hpc-bridge's cache in the runner's state first — and the proposal is confirmed as it stands, `env_setup`
  left to the server, the manifest's `details` applied); then `run_shell(shape="login")` for the scheduler's listing
  (`sinfo -h -s` / `qstat -Q`, stdout counted, no pipe) and, where hpc-bridge has a parser, the allocation listing
  (parsed, counted); the Python and endpoint versions are the login worker's canary's (L24); then a full
  `teardown_endpoint` (L13), retried while it answers `tearing_down`. A teardown that
  does not reach `down` fails the level and is printed as a warning naming the endpoint and how to tear it down.
- **What counts as skipped:** a host still closed after the sign-in round, `needs_preauth`, `needs_login`, and a
  connect refused with NO SSH ACCESS (a sign-in matter, never red); `paused`; a brought cluster with no `ssh_host` in
  the local file; an interrupted route (L15). Anything else that is not up is failed, with its step and a kind:
  `ssh: cannot reach`, `ssh: timed out`, `connect: endpoint offline`, `connect: not up within 15 min`,
  `connect: answered <phase>`, `<check>: command failed (rc N)`, `error: <exception class>`.
- **The order of a sweep:** the plan; the Globus login; the `facility-status` worktree (L16: a git problem stops here,
  before any connect); the sign-in round; the one clock reading (L17); the routes; then the log and the results are
  written under `<root>` and published with Ctrl-C held off.
- **Findings that shaped it:**
  - *Where hpc-bridge looks for a sign-in.* hpc-bridge passes its own `-o ControlPath=<control dir>/%C`, which wins
    over the maintainer's `~/.ssh/config`; its control dir was its state dir's `cm`. With a state dir of the runner's
    own, the maintainer's open masters (their config keeps them at `~/.hpc-bridge/cm/%C`) were never ridden, and a
    teardown closed whatever master it used. The first build therefore opened masters of its own; the product changes
    #321 (a teardown never closes a shared master) and #322 (`HPC_BRIDGE_SSH_CONTROL_DIR`) made sharing the
    maintainer's the better answer (L23).
  - *The runner's endpoints have names of their own* (`hpc-bridge-live-<route id>`; a brought cluster's through
    `HPC_BRIDGE_ENDPOINT_NAME`), and titles the same (L19): under the maintainer's Globus identity the default names
    (`hpc-bridge-<host>`, `hpc-bridge-<id>-personal`) are their own endpoints', which a connect would reattach to and
    a teardown delete.
  - *Stop or teardown:* `stop_endpoint` leaves the manager running on the login node (by design); `teardown_endpoint`
    stops and deletes it, and (since #321) never closes the shared master it borrowed.
- **Privacy (L14):** the public files are built from the allow-list alone and checked against it, file by file, before
  every commit: a facility document's every field (a needs line the manifest's own, L33), and the tile, STATUS.md and
  README.md as drawn from them; any other file is refused, an old badge's JSON included. The first build scrubbed raw text into the reasons, and the review found what a scrub misses
  (an address before a full stop, compressed IPv6, an account the local file does not list, a login joined with `_`).
  The scrub now serves the local log and the terminal only: the maintainer's login names (local, and each host's and
  its ProxyJump's from `ssh -G`), the accounts and hosts in the local file, the accounts an allocation listing showed,
  the jump hosts, its `scrub` list, and anyone's `user@`, home paths and IP addresses.

### How to run a sweep

1. Once: copy `live/facilities.local.example.yaml` to `live/facilities.local.yaml` and fill in your hosts.
2. `python -m live.run --dry-run` prints the plan and which MFA connections are open (your own, in
   `~/.hpc-bridge/cm`: L23). Nothing remote.
3. `python -m live.run [--only crux,anvil]`: the Globus login is checked; the runner lists each MFA connection not
   open with the line to run in your own terminal (usually your own `ssh <alias> true`) and waits for Enter (`skip`
   goes without them); then it runs.
4. It keeps the results in `<root>/results/<sweep>.json`, commits to `facility-status` in its worktree
   (`<root>/facility-status`) and says what it did. Add `--push` to push at the end (a fast-forward); `--results DIR`
   writes to a plain folder instead (no git). Every run ends with the saved sweeps origin does not have yet, each with
   its command (L28): `python -m live.run --apply <root>/results/<sweep>.json [--push]` publishes one; with
   `--dry-run` it only says what it would commit.
5. To take a facility or a route off the branch: `python -m live.run --retire FACILITY[:ROUTE] [--push]` (L25;
   `--dry-run` says what would go).

`<root>` is `hpcb-live` in the user cache (`~/Library/Caches` on macOS, `$XDG_CACHE_HOME` or `~/.cache` elsewhere), or
`--root` / `HPC_BRIDGE_LIVE_DIR`. hpc-bridge's state is one dir per facility's worker, `<root>/state/<facility>` (L45;
`<root>/state` until then: `HPC_BRIDGE_STATE_DIR`, with `HPC_BRIDGE_TEST_GUARD=1` so the default `~/.hpc-bridge` is
refused outright) and its plugin data `<root>/plugin-data`
(`CLAUDE_PLUGIN_DATA`); its SSH sockets are the maintainer's (`HPC_BRIDGE_SSH_CONTROL_DIR=~/.hpc-bridge/cm`, L23; on
hpc-bridge from before PR #322, `<root>/state/cm`). The first sweep on a facility may build hpc-bridge's endpoint venv
on its login node (free, minutes), as any first connect does. Exit: 0, all passed or skipped; 1, a failure among the
results; 2, nothing run (a refusal: no Globus login, a bad manifest or SSH control dir, a root inside `~/.hpc-bridge`,
`--level full`, a spend ledger that cannot be read, git refusing the worktree); 3, the allow-list refused the public
files (nothing committed); 4, git failed after the sweep (the results kept); 130, interrupted.

## Stage 2 (runs) as built (2026-12-12)

`live/runs.py` (the level, its ledger and its accounting read), `live/verification.py` (the seed edit),
and in `run.py` the plan (each route's connects, then its runs), the facility-route
read over the personal route, and the verification writes. `connects.py` gave up its bring-up (`bring_up`) and its
shielded teardown (`shielded`, `teardown_said`) for both levels to share. Tests: `tests/test_live_runner.py`, the runs
section: the end-to-end runs sweep behind guards that allow a billed call only for an app whose budget check passed,
the connects sweep behind guards that allow none, and the source scan (L36).

**The sweep** holds `<root>/sweep.lock` (an exclusive `flock`) from before anything remote until it ends (L42).

**Per route, after its connects passed in the same sweep** (`runs.run_runs`):
1. **Plan:** the route's account and runs block from the local file, else `skipped` (`runs: no account`, `runs: not
   configured`) without connecting; the partition defaults to the registry route's, and the walltime is sent only where
   it differs from the route's default (a facility template may fix it: `walltime_refusal`).
2. **Bind** as connects does (a brought cluster reuses the config its connects just proved).
3. **Terms:** `ensure_endpoint_up(shape="compute", confirm_spend=False, account=, partition=, size…)` →
   `needs_confirmation` with the block's terms; checked against the block configured (L34).
4. **Budget** (`runs.refusal`), after a facility route's metadata is read (for L40): the GPU opt-in, the worst case
   known, within the cap, within the month the block starts in, read now (L35, L43). Refused: `skipped`, then the
   teardown; nothing was reserved or confirmed. The check and the booking below happen under one hold of the ledger's
   lock, the month re-read from disk (`runs.check_and_book`, L46).
5. **The block:** the worst case reserved in the ledger, in that same month (an entry with an `id`, by which it is
   settled); the approval recorded (L36); `ensure_endpoint_up(confirm_spend=True)` polled every 30 s within the queue
   budget (L37; 90 min by default, L47), each job id
   it names kept; up → `run_shell("hostname; nproc", shape="compute")` (a cold worker waited for), `nproc` published
   as `cpus`, the worker's canary kept (a facility stop drops the shape).
6. **The release** (shielded: a Ctrl-C or a second cancel waits for it): `stop_endpoint`, retried until `down` on a
   personal route (a cancel by job id), `draining` on a facility route (final). Not confirmed: `; then release: not
   confirmed (<status>)`, a failure — a block queued too long included — and a warning with the job id and its cancel
   command. A facility route's drain is a note naming the same.
7. **hpc-bridge's meter** (L38), then the reading: a personal route's accounting over its own login shape, polled
   every 60 s until the job has left the queue (20 min at most) — an error there fails the route, `runs: bill not
   read (<class>)` (L44); for an SU bill on Slurm, then the partition's CPU billing weight over the same login node,
   as evidence beside the bill, never its divisor (`runs.cpu_weight`, L48); a facility route's metadata read again
   (unchanged: its verification block), its accounting deferred (L39). Each job id hpc-bridge names for the block is
   said at once, in one plain line with its cancel command (`runs.note_job`), so a worker that hands back nothing still
   names the job to cancel.
8. **Teardown** (a detach on a facility route), shielded and in a `finally`: it always runs (L44); the approval
   revoked.
9. **Settle** (`runs.settle`): the ledger takes the bill (a save that fails is said, never fatal); the result its
   spend, unit, meter and gap, and the one test — the bill within the terms' worst case (L38).

After a facility's last route: its facility route's block read over its personal route (`runs.reconcile_later`: a
login node up, each job read, torn down) and settled; a sweep interrupted before that settles it `unknown`
(interrupted). Then, before the results are written, each facility route's runs pass writes its verification block
into the checkout's seed (`run.write_verifications`), printed as a file to commit.

**The approved first sweep** (the maintainer's yes, 2026-12-12; each route's runs block in the local file): Anvil
facility and personal, `shared`, 1 core, 15 min, 0.5 SU each; Expanse personal, `shared`, 1 core, 15 min, 0.25 SU;
Midway3, its smallest CPU slice, 15 min, 1 SU; Delta facility and personal, 1 GPU, 15 min, 0.5 GPU-hours each;
DeltaAI, 1 GH200, 15 min, 0.3 GPU-hours (raised from 0.25 by the maintainer, 2026-12-12: hpc-bridge's terms cost its
default slice at about 0.30, summed rather than MAX_TRES — its seed's note); Perlmutter, `debug`, 1 GPU node, 15 min,
0.25 node-hours; Polaris facility and personal, `debug`, 1 node, 15 min, 0.25 node-hours each; Aurora, `debug`, 1
node, 15 min, 0.25; Crux facility and personal, `debug`, 1 node, 15 min, 0.25 each; Sophia, `single-gpu`, 15 min,
0.25.

**Expected of the first sweep (read before it):** a block that runs `hostname; nproc` and is released at once bills
far below its 15-minute worst case, so `runs: spend understated` would mean a real gap in hpc-bridge's terms (L8).
hpc-bridge's session meter starts at the worker's first answer, not at the job's start, so the worker's boot is in the
bill and not in the meter: expect a negative `gap` on most routes — evidence, not a failure. A facility template that
keeps the node count or walltime to itself gives no `max_node_hours`: that route is `runs: cost not known`.

**What the first sweep found** (2026-12-12): Delta and Expanse queued past their 30 minutes (L45, L47), and the
reconciliation would have failed every Expanse block at 3600 times its bill (L48). Since L47 a block with no
`walltime` of its own is 5 minutes, so a facility endpoint whose template fixes its walltime (another than 5 minutes)
refuses it: `runs: terms not as asked` (skipped). Name the route's own walltime in its runs block there.

## Parallel per facility (2026-12-12)

`live/workers.py` (L45). `run.py`'s sweep splits the plan into one job per facility (`workers.jobs_for`, the plan's
order) and `workers.run_all` runs them, at most `--jobs` at once (default 4), started in the plan's order and gathered
in it, whatever order they finish in. Each job is pickled into `<root>/work/<sweep>/<facility>.spec` (0600) for its
worker — a snapshot of the plan, so an edit of the local file during the sweep never reaches a worker started later —
and the worker, `python -m live.workers <spec>`, runs `run.sweep` over the facility's steps exactly as the sequential
sweep did (the runs level's reads over the personal route and its interrupted-settling included), then hands back its
outcomes beside the spec as JSON (`workers.result_text`: each step by its place in the job, its outcome's fields),
which the parent reads against its own steps (`result_from`). The parent then writes the verification blocks, the one
results file, the one log (each route's record, and `transcript.txt` with each facility's lines together, scrubbed)
and publishes once; the hand-over files are removed.

- **A worker's process.** A session of its own (`start_new_session`) with its stdin `/dev/null`: the terminal's Ctrl-C
  reaches the parent alone, never a worker's ssh, so no worker needs to hold the terminal. Its stdout and stderr go to
  `<root>/work/<sweep>/<facility>.out`, which the parent passes on line by line, prefixed `[<facility>]`: a worker never
  blocks on the parent, and should the parent die it runs on to its end, its releases and teardowns included. It
  inherits the descriptor of `<root>/sweep.lock` (`pass_fds`), so the lock is held until the last worker ends; the
  parent lets go only by closing its own descriptor (`run.release_lock`), since an unlock on the shared open file
  description would let the lock go under its workers. Its `PYTHONPATH` starts with this checkout and the
  `hpc_bridge` the parent imported: it runs the code under test.
- **The parent watches to the end.** `run_all` returns only once every worker it started has ended, whatever it meets
  meanwhile: a line it cannot print (stdout a pipe whose reader died with the Ctrl-C) is dropped; a worker the system
  will not start (EAGAIN, ENOSPC) is said, nothing of it ran, and none starts after it (`Gathered.unstarted`); any
  other error of its own stops every worker as a Ctrl-C would and waits for them (`Gathered.error`: the sweep exits 1).
- **Its state.** `HPC_BRIDGE_STATE_DIR=<root>/state/<facility>` (`workers.own_state`): its bound endpoint, meter,
  spend approval and login-node records are its own. The rest of the isolation (`run.isolate`: the test guard, the
  plugin data, the shared SSH control dir, the overrides dropped) is the parent's environment, inherited.
- **The Globus login, signed in once.** hpc-bridge keeps no tokens of its own: `hpc_bridge/login.py` rides the Globus
  Compute SDK's token store, `storage.db` in `~/.globus_compute` (or `GLOBUS_COMPUTE_USER_DIR`), which
  `HPC_BRIDGE_STATE_DIR` does not move; the runner sets neither. So every worker reads the one store the parent checked
  (`globus_state`, each part refreshed: current, not just present) — a test reads each worker's store path and finds
  the parent's. Sharing it is safe: it is
  SQLite (the SDK's `SQLiteTokenStorage`), whose file lock orders the writes of a refresh, and Globus Auth's refresh
  tokens stay valid while they are used (not single-use), so workers refreshing at once all stay signed in. A login
  copied to a login node is built from it in a temp dir of its own (`credentials.build_minimal_storage_db`).
- **Ctrl-C.** The parent counts presses while the workers run; the first goes to every worker running (SIGINT to each
  worker's process alone, never its ssh): each worker's sweep is cancelled as the sequential sweep's was, its route in
  flight stopped, its block's release and its teardown shielded and run to their end. No facility starts after it, the
  parent waits for every worker, then writes what finished and says again, in one place, every warning (an endpoint
  left, a block that may still bill, with its job id). A later press is said, not passed on. Ctrl-\ or SIGTERM is
  passed on to every worker, and all quit at once, as the runner always has. A worker that comes back interrupted
  without a Ctrl-C also stops further starts. A worker never meets Python's default Ctrl-C handler, whose
  KeyboardInterrupt could land after its sweep and cost what finished (review, 2026-12-12): the parent starts it with
  SIGINT blocked (`workers._sigint_blocked`, inherited), its first line sets a handler that counts presses for its whole
  life and unblocks SIGINT (a press held since its start lands there), and the first press cancels its sweep's task,
  cooperatively (`_until_pressed`); its result is written under the same handler. `caffeinate` runs in a session of its
  own, so the terminal's Ctrl-C does not end keep-awake while the releases and teardowns run.
- **A worker that hands back nothing** (it died before writing its results): its lines are kept, the sweep exits 1,
  and the parent says what its facility may have left, with every block job id the worker said and
  `python -m live.run --only <facility>` to clear it.
- **Tests** (`tests/test_live_runner.py`, "one worker per facility" and the review's section): the loop with fake
  workers (at most `--jobs` at once, the plan's order, a real SIGINT passed on once; a worker that will not start, a
  dead terminal, an error of the parent's own, each watched to the end), and real worker processes running a fake
  hpc-bridge (`tests/live_fake_worker.py`): two at once with `--jobs 2`, one after another with `--jobs 1`, each its own
  state dir, the one token store, its own session; a Ctrl-C reaching both workers, each torn down, the third never
  started; a worker that hands back nothing; a dead terminal; a Ctrl-C landing as a worker ends (its results still
  come back) and as it starts (held for its handler); the lock held by a worker after the parent let go. The sweep's
  other tests run each worker in the test's own process (`workers.InThisProcess`, through the same JSON hand-back),
  where their fakes are.

## With stewards on (2026-12-16; the default since 2026-12-17)

**The runner tests what ships** (the maintainer's call, 2026-12-17, #382): hpc-bridge's stewards are on in every sweep, as the product's default (0.1.36) has them — `run.isolate` drops `HPC_BRIDGE_STEWARDS` whatever the shell had, so the product's own default applies, read as the product reads it. `--no-stewards` sets it to 0, as the runner ran before (`PINNED`, gone). Node telemetry rides them as the product has it (on), and the maintainer's own `HPC_BRIDGE_TELEMETRY=0` is kept. With them on, every sweep needs the Academy exchange's consent for the stewards to be heard — optional in hpc-bridge and asked apart from its login since 2026-12-17 ([[Stewards]] §8, B) — beside the login itself (`python -m live.run --globus-login`, run by the maintainer, or `authenticate(stewards=True)` in a session); a sweep without them runs nothing. Each must be CURRENT, not just present: before any sweep `run.globus_state` refreshes both (the maintainer's decision, train C), and `--globus-login` asks again only the one that is not current. Each runs block's dry-run line says what its steward should do and what the stewards do to its bill: nothing but a one-core block's partition block memory (Delta's and Expanse's 2000 MB), asked only where the product's rate rule bills it the same (`steward_checks.bill_words`); the caps and the month's ledger read hpc-bridge's own terms, which include it, and a job's request never changes.

`--level runs --stewards` is the watch: on each route it watches the block's steward, the stop's `end()` and the scheduler's End, and on an SSH route one tiny job's steward (`live/steward_checks.py`). Its results stay local (`<root>/stewards/`): nothing is published. It no longer turns the stewards on (they are on); it stays, as the watch, and with `--no-stewards` it is refused. The plan, the dry run and the rotation check (finished 2026-12-17: PASS) are in [[Stewards - live sweep 2026-12]].

## A scenario of the live-agent tier on a facility (2026-12-26)

`python -m agentic run --target facility:<id>[:personal|:facility] <scenario>` puts a model in front of a real facility, one
scenario at a time, by hand. It is `agentic/`'s, but the money and the sign-ins are this runner's, by import: the settings
(`manifest.load_local`), the month (`runs.Ledger`, `MONTHLY_CAP`), the lock (`run.take_lock`: a sweep and a scenario never run
together), the isolation (`run.isolate`), the login check (`run.globus_state`) and the shared ssh folder (`signin`). An entry in
the ledger says `agentic-<run id>` as its sweep. A sweep starts a ledger where there is none; a scenario refuses to, because
a wrong folder would give it a new, empty month and a lock of its own.

A model is less predictable than the runner's own steps, so three things are stricter. Its server runs behind a guard that
refuses a spend outside the settings. The model has hpc-bridge's tools and no shell, because there is no container
round it. And its catalog holds one facility, whose personal endpoint is the run's own, `hpc-bridge-eval-<id>-<run id>`.
The teardown ends that server before it cancels anything, and the process that books the cost does the teardown itself
when the run was killed (the run leaves a `torn-down` file in its folder when it did its own). A guard that was killed
cannot end its server, so its log has the server's pid and the teardown ends that process group, once its command line shows
that it is still the server. No part of this depends on anybody reading the output: a closed pipe or terminal is written past.
Its results are bundles in `agentic/runs/`: they never touch the badges. How to use it, and what it refuses, is in
`agentic/README.md`, "A real facility". It first ran on Crux on 2026-12-26: three scenarios on ALCF's own endpoint.

On a facility's own endpoint the facility submits the block's job, and only hpc-bridge's answers name it. So the cost is read
from the run's own record: the jobs its answers name, taken only when the run ended with a final stop, no stop speaks of
another block, and no two calls to the block were more than two minutes apart. A block that comes up after a call has
stopped waiting, and is let go before the next one, is named by no answer (found in review: hpc-bridge drops the late
answer of a check when the next one is answered by another job). The scheduler is asked over an ssh sign-in that is already open, and otherwise the whole cap stays booked: the
ledger may say too much, never too little.

## Open (to settle in the build)
- ~~Where the runner lives~~: a top-level `live/` (L9, 2026-12-11).
- What `full` asks of a swarm on facilities whose small jobs queue for hours. The swarm step may move to its own level.
- Perlmutter's sign-in: NERSC's 24 h SSH key (sshproxy) or a ControlMaster.
- Bridges-2 was down for a migration from 2026-11-09 (4–6 weeks): `paused:` in the manifest skips it, if it still is.

## See also
[[Facility routes]] · [[Registry health]] · [[MFA and interactive SSH auth]] · [[Cost control]] · [[Batch and swarm execution]] · [[Agent swarms]] · [[Facility catalog]] · [[Stewards - live sweep 2026-12]]
