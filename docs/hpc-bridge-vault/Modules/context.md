# context

> [!abstract] Role
> The server's runtime state as pure data: `SessionState` (what is the session's own, one per server), `ClientCtx` (what is one MCP client's own, one per connection), `AppCtx` (what a tool call works on: a view of the session by ONE of its clients, from ONE of its facilities, [[facility_manager]] `FacilityContext`), `ShapeRuntime` (per resource shape: Executor, warmth/canary, spend clock, the sticky no-account verdict), `TaskHandle` (a command still running past the sync-wait), and `DEFAULT_SHAPE`, plus the derived reads on them (`_supported_shapes`, `_no_facility_bound`, `_idle_release_s`) and the bound facility read through its typed seams: `facility_caps`, `facility_meta`, `facility_uep`, `facility_ssh` ([[facility-base]]) and `sched_of` / `scheduler_of` ([[sched_adapter]]; consolidation Stage 5 — `_has_login_shape` is gone, each reader names the capability it needs). No behaviour lives here.

**A view, not a holder (consolidation Stage 7; [[Several facilities at once]]).** An `AppCtx` holds no state of its own. It reads and writes one `FacilityContext` (`app.here`) for what is a facility's, one `ClientCtx` (`app.client`) for what is a client's, and the shared `SessionState` (`app.session`) for the rest, so `app.shapes`, `app.lock` or `app.tasks` are always those of the facility the call is for. The fields named `AppCtx.x` below are on one of those three; no name is on two (`tests/test_core.py`).

**What is a client's, and what is the server's (Wave 3C-1a, 2026-12-28).** Several MCP connections can share one session ([[core]] `Core.new_client`); the stdio server has one client.
- *A client's own* (`ClientCtx`): the facility of its calls that name none (`default_of`, `last_connected`), its `session_token`, what it was proposed and has not said yes to (`proposed_facility`, `proposed_drafts`, `jobs_proposals`, `campaign_proposals`, `ask_again_on`), the one-time logins it was asked for (`pending_preauth`), the swarms it opened (`swarms`), its ceiling (`envelope_max`), its tools (`reach`), its last calls (`recent_calls`), and what it has been told once (`wake_note`, `aborts_said`, `abort_waits_said`).
- *The server's*: the ledger, the facilities and their blocks, the Globus login, the background tasks, the clocks and what was billed. So two clients on one facility share its one block, and one's re-connect or stop of that facility is felt by the other.
- **Two questions of ownership.** *Did this client's user say yes?* is `== app.session_token`: an envelope, a campaign's rows, a bill. *Is it this server's to look after?* is `is_ours(app, token)`: a client's it has now, or one's that left (`left_tokens`). Blocks, stewards and campaign passes ask the second; asked the first, a client had read another's live block as an earlier server's.
- **The agents nobody names** are another one at each client: `client_key` (`""` at the client the server started with) stands for them in what a facility keeps by conversation or agent. So a yes to its block, the terms and quotes shown, the earlier blocks named, and the shell `default` are one client's, though the block is shared ([[agents]] `Agent.client`).
- **Said once, to each.** `note_wake` ([[warmth]]) writes its note to every client. An abort at a deadline stays in `deadline_aborts`, and `take_abort` gives it to each client once.
- `swarm_openers` — which client opened a swarm, by its id: whose spend it is, also once it is over ([[spend_view]]).

- `app.on(context)` — the same call seen from another facility; `app.for_client(client)` — the same session seen by another client; `app.views()` — one view per facility; `app.for_call(scope, context)` — a tool call's own view. Each keeps the client. `AppCtx(facility=…, profile=…, **fields)` still starts a session with one client from the fields of any of the three.
- `app.call` (`Call`) — what belongs to one tool call: its conversation (`agent_scope`), its agent (`agent`), the facility it named (`named`) or bound (`bound`), and the note of a Globus login that landed during it.
- `app.login_channel` (`LoginChannel`, a protocol) — hpc-bridge's own commands on the free login shape: `runner`, `reader`, `busy` and `idle`, each on the endpoint of the view it is given. The server's is `commands.LoginWorker`; a test gives a session another. It replaced four callbacks on [[work_queue]] that the server had set at import.
- `default_facility(app)` — the facility of this agent's calls that name none (`ClientCtx.default_of`): its own, else its conversation's, else its client's (`app.last`: the last one connected by any agent of the client, else the one it started on; always that for a call nothing names the agent of). `connected(app)` sets it, for a connect, and binds the facility. A connect that nothing names the agent of moves no agent that has a default of its own; until Wave 3C-1a it wiped them all.
- `view_of(app, endpoint_id, facility)` — the session seen from the facility a record names, for work found by its record (an id, a swarm).
- `ask_preauth`, `preauths`, `forget_preauth` — the one-time logins waited for, kept per (conversation, facility) as `PendingPreauth` (the ssh target, and the call to make again). The facility is its key (`facility_key`: `polaris-personal`), the name every answer gives it; a connect that got in clears what was asked under any of its names.
- `call_words(app, tool, …)` — the call to make again, as an answer writes it: with `facility=` when the agent's default is another.

Split step 1 of the [[Review 2026-09-03 — code quality|code-quality review]]'s plan (2026-09-03): a leaf module so the modules that follow (config, notices, warmth, tasks, …) can import the state without importing `server`. `server` re-exports the four names, so `from hpc_bridge.server import AppCtx` — every test and tool — keeps working. Field-level rationale comments moved with the fields. `TaskHandle.client_cancelled` marks a command whose call the client cancelled mid sync-wait. It is tracked like any running task, and the flag only lets the notices explain a task id the agent never received. `TaskHandle.runtime` is the shape runtime the task was dispatched on. A task whose block was released under it is noted nowhere else (never on a rebuilt or newer runtime). `TaskHandle.reset` marks a `reset_session`, for its notices. `AppCtx.released_inflight` holds compute runtimes dropped while a call was still in its sync-wait on them. A stop still sees that call while the endpoint it went to is the bound one. `LeftBlock` / `AppCtx.left_blocks` record the blocks (or a queued check) a facility-MEP stop, detach, reconnect or switch let go without a cancel (no cancel channel there, [#178](https://github.com/globus-labs/hpc-bridge/issues/178)) — job, kind, latest end, when and how, partition and account, whether hpc-bridge confirmed it — ONLY so later notices still name them, never to bill them again; `AppCtx.billed_to` is the per-(endpoint, job) high-water mark of what a stop's bank has counted, so a later tail for that job adds only what is beyond it; `AppCtx.worker_user` is the local account the last check ran as (the facility's identity mapping), for `squeue -u`. `AppCtx.recent_calls` is a ring of the last 20 tool calls' outcomes ([[issue_report]] `RecentCall`: the tool, its summary, its notice), in memory only, for a bug report. `ShapeRuntime.confirmed_at` is when spend was last confirmed. `ShapeRuntime.rejection` is a submission the scheduler rejected (a `Rejection`: its cause, terms, size and walltime; [[warmth]] `_void_rejected`). `AppCtx.terms_origin` (a `TermsOrigin`, [[models]]) is where the bound facility's default partition and account came from — the registry, an env preset, a facility you bring yourself (its details, or the probe's proposal they kept) — whether its entry says an account is needed, and its `account_hint`; [[connect]] records it at the bind, `Core.start` from the startup pin (`Pin.origin`); [[terms]] `block_terms` reads it for every block's terms.

**Facility routes (2026-12-08, [[Facility routes]]).** `AppCtx.personal_route` is the facility id whose personal route the bound facility endpoint points at — set at [[connect]]'s bind (`binding.offer_of`) and by `Core.start` from a startup pin (`Pin.offer`), None on any other binding — which [[notices]] `personal_route_pointer` names in every limit a facility endpoint meets. `ClientCtx.route_chosen` keeps the route the client's user chose for each facility (registry id → `facility` | `personal`), so a later connect naming none is not asked again; another client's is. Every client starts with a startup pin's route (`FacilityManager.pinned_route`).

`_no_facility_bound(app)` is true while the facility is the server's implicit local default (no machine pinned or connected, local dev not opted into: the `implicit` mark that [[binding]] `_default_local_facility` sets, never the facility's type). `AppCtx.proposed_facility` is the id the LAST `connect_facility` answered with `proposed_facility_details`; the no-facility notice names it, and every connect clears it first ([[connect]]). `AppCtx.unlisted_facilities` is every facility id a connect named that the registry answered it does not know, with every `ssh_host` a call for it gave (a set; `""` for none), whatever came of it (asked for the host, proposed, failed to probe): names the user gave, which a bug report never shows ([[issue_report]] `_session_values`; review RV3, F6). [[connect]] `_ladder_entry` records it before it probes or asks.

`SshLeft` is what a re-bind leaves of a personal route's node job, or what a stop could not see ended (whether a worker had answered, the job, its name), kept per endpoint in `AppCtx.ssh_left`; `AppCtx.directive_notes` keeps a connect's report of rewritten `scheduler_options` until a result carries it, or until the details= config it describes is dropped ([[connect]]).

**Resource requests (2026-10-24).** `AppCtx.compute_choice` is `dict[str, Any]` now: the size keys
([[resources]] `SIZE_KEYS`) persist there beside the partition and account, a key set to None being one the session
cleared. `ShapeRuntime.switch.terms` / `switch.reap_terms` are `(partition, account, size, walltime)` ([[terms]] `block_key`);
`rejection.size` is a rejected block's size.

**ShapeRuntime's groups (code review 2026-12).** The fields that are set and cleared together are small records, so
each is reset in one line:
- `block` (`Block`): the current block's liveness (`warm_confirmed_at`), age (`since`), its job's start as the
- `block.driver` (`BlockDriver | None`, [[block_runner]]): who runs the block, decided when it was asked for: a node job's ([[counterpart_driver]]), or None for a block behind Globus Compute. `driven` counts the calls on such a block. The node jobs of blocks the session moved on from are the facility's ([[facility_manager]] `leaving`).
  scheduler reports it where the check read one (`scheduler_start`: its age and spend clock count from it), scheduler `job`,
  `last_proof_at`, `clock_stopped_at` and cold-start grace clock (`cold_since`, once `ShapeRuntime.provisioning_since`).
  A reap ([[warmth]] `_mark_reaped`), a rejected submission (`_void_rejected`) and a switch (`_repoint`) set
  `rt.block = Block()`; `_void_warm` clears `block.warm_confirmed_at` alone, since a failed dispatch or check keeps the
  block's identity. `warm_since` (the spend clock) stays a plain field. The record IS the block's identity (2026-12-06,
  the modelling review's M1 C2): evidence carries the record it was gathered on (`TaskHandle.block`, a batch row's
  `Sent.note` ([[session_block]] `send`)), and `warmth._same_block` — `rt.block is block` — is the one
  rule for whether it is news about the shape's block. `block_epoch` (bumped by a switch) is read for wording only.
  The block also keeps what is out on it and what it answered (review round 1, 2026-12-06): `waiting` (calls in their
  sync-wait, beside the runtime's `inflight`) and `rows` (batch rows, beside `batch_inflight`). The runtime's counts
  beyond them went out on an earlier block. `answer` is the last check a worker of it answered, which a first
  confirmation dates it by and names it from. `may_be_queued` is the failed check whose submit command exited 0, printed a
  job receipt or timed out: the confirmation stands for that job, and no further check is sent on the block while it is set
  (`warmth._job_may_exist`, #212). `behind_from` / `behind_until` are D9's clock: where it started, and the latest
  it bills to once the earlier work has ended (`warmth._billed_behind`). `behind_held` is the earlier work the last
  call found out: poll handles (one popped by an orphan poll stays out until its own end), let-go rows, and the
  runtime itself for calls and rows beyond the block's counts.
- `LetGoRow` / `AppCtx.let_go_rows`: a batch row another server's lease took over while it ran — its `Block`, its
  future, its endpoint, and the ledger row it is (batch, index, attempt). It ends on evidence only (its future, or the
  ledger row moved on; review round 4 of the spend clock, N8). `LeftBehind` / `AppCtx.left_behind`: a block let go
  of while D9's clock ran on it with that work still out — from when, how many nodes, the work, the idle window, the
  endpoint, and the block's job, scheduler and ledger row — counted to now by [[cost]] until the work ends ([[warmth]] `_carry_behind`, `_settle_left_behind`).
- `reap` (`Reap`): why the block is presumed or known gone (`why`), whether the agent was `told`, and whether a check
  found it (`kicked`). `_mark_reaped` sets `Reap(why, kicked=…)`; a confirmation sets `Reap()`.
- `switch` (`Switch`): what a switch since the last confirmation left (`terms`, `left` behind Globus Compute, `ends`
  where the old block was a job of ours, `reap_terms`, `size_moved`, `walltime_moved`). A confirmation sets `Switch()`.
- `presumed` (`Presumed`): the block an idle presumption may have left up (`since`, `job`, `until`, `billed_until`).
  `_check_reaped` sets it; `_forget_presumed` sets `Presumed()`.
- `rejection` (`Rejection | None`, frozen): a failed submission's `cause`, `partition`, `account`, `by_scheduler` and
  `size`. A confirmation sets None.

None of it is written to disk: `ShapeRuntime` is built only in memory (`warmth._shape_runtime`, `connect`'s terms
preview), and what reaches the ledger and the state files are values read from it (a job id, a time), not the record.

**The session's spend (2026-12-06, decision #8 and its review round 1).** `AppCtx.released_spend` holds the node-hours
of every block a binding let go, on any binding, and nothing clears it. `AppCtx.block_clocks` holds the part each block
with a row in the ledger counted (`BlockClock`, by its reservation's id: hours, whether it was seen up, how it was let
go), which [[spend_view]] `write_clocks` puts on that row; a yes that got no row, or has no ledger, has its clock there
too, under an id no row has, so that its block's job is never counted on another's row, nor in another client's bill. `AppCtx.billed_block_seen` keeps a block seen
up from ever reading 0. `AppCtx.billed_on` is the set of facilities whose blocks' clocks have started, by
`facility_key(app)`: the catalog id of the entry connect bound (`AppCtx.bound_entry`, always ONE route's entry — a personal route's id is `<id>-personal`, so its envelopes and spend never mix with the facility route's, [[Facility routes]]; else the machine as typed), else the catalog id the startup pin resolved to
(`FacilityContext.pinned_machine`, set by [[core]] `Core.start` from `Pin.entry`: HPC_BRIDGE_MACHINE by its id, its
subject or an alias), else the facility's name, else its endpoint id. That is the key the envelopes use ([[sched_channel]], [[governance]]
and [[sched_jobs]] import it from here). Review round 2 (N3): only connect set the machine, so a pin of a facility endpoint whose entry
names its endpoint (`compute.endpoint_name`, the facility's name) and a connect to the same machine were two
facilities, and the factor was dropped. Round 2 keyed the pin by its spelling, which split one machine into two keys
(round 3, N6): `HPC_BRIDGE_ENVELOPE_MAX` sums per key, so two servers pinned by two spellings went past it, and the
envelopes an SSH pin had recorded (its facility's name is its catalog id) were stranded. The resolved id moves no SSH
pin's key. Round 4 keyed a connect by its entry's id too (a connect by an alias was a key of its own). The keys
changed with it: what an older version recorded under another spelling (a facility pin's endpoint name, a connect's
typed spelling) is not read, and nothing rewrites it (round 5 dropped round 4's move of those records: it stranded a
live older server's). [[cost]] `_factor` prices the figure only while one facility is in it.

**Configs read from the cache (2026-10-29).** `AppCtx.from_cache` marks the facility ids whose `session_facilities`
config the cache rung read from `facilities.json` (id → the `ssh_host` the call named, None when found under the id). It
lets [[connect]] drop such a config when its bring-up fails or hands off, and re-read the record for that host on the
next connect (Perlmutter report, left-over local state). A `details=` for the id removes the mark.

**Blocks an earlier server left (2026-11-06; [[earlier]]).** `EarlierBlock` is a ledger `block` record of an earlier server process as this one last read it from the scheduler (its live jobs as (job, state, reason, word), `verified`, `mep`, its terms, the hash of its config as sent, when it came up and its walltime, and `held`: why a held request's job may be queued, #212 — never reused); `EarlierView` one endpoint's read (when, the blocks, why the scheduler could not be read). `AppCtx.earlier` keeps the latest view per endpoint, `AppCtx.earlier_told` the blocks a spend question of this process named (a yes after that is given knowing), and `ShapeRuntime.earlier_reused` the block a confirmation took over, for its answer.

**Blocks a stop left (#178).** `LeftBlock` is what a facility endpoint's stop, detach, reconnect or partition/account switch left running, kept in `AppCtx.left_blocks` only to name it later. `_left_state` says what one is now: `up` (may still bill), `released` (presumed gone by its latest end, not verified) or `queued` (only a check of ours, or — kind `held`, #212 — a job a held block's submit may have queued, its cause in `held`; a block left while held carries `held` too). It sits beside the record (moved from [[warmth]] in the notices split's review round), so [[notices]] `notices.stop`, which words it, does not import the state machine.

**Block environments (PR 3, 2026-11-05; [[envs]]).** These fields hold the session's env state:
- `AppCtx.env_spec`: the session's env (an `envs.EnvSpec`). It applies to the user's commands on both shapes, and never to the internal session.
- `env_pending` and `env_note` (review round 1, S4): a new built env still being built, and what became of it, said once.
- `env_seq` (review round 2, R2-S6): of two env choices at once the later wins; one that waited applies nothing.
- `env_known`: what this server knows of each env, by root and key (its state, a build or check out, when its full check last passed).
- `env_said_install`: whether the install warning was said.
- `env_runner` and `env_runner_key`: the build user endpoint on the login node, and the endpoint and config it was made for.
- `TaskHandle.env`: a polled command's env (nonce, activation), so a refusal read later is still a command that never ran (S9).
- `TaskHandle.by`: which agent sent the command, as its call named it; a swarm's worker polls only its own ([[waits]] `_sent`).
- `TaskHandle.reads`: a file transfer's ([[transfer]] `_late`): makes a command's result of its answer, whoever reads it (`warmth._finished_outcome`). None: a command.

They outlive a stop. A binding change or teardown forgets them ([[warmth]] `_drop_all_shapes`, which also closes the runner).

## See also
[[facility_manager]] · [[core]] · [[server]] · [[shapes]] · [[lifecycle]] · [[runner]] · [[block_runner]]
