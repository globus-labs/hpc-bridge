# Event-driven waits: waking the agent when its job ends

> [!abstract] In one line
> Designed 2026-12-16. **Built 2026-12-26 ([[waits]]): `status(id, wait_s)` waits for every kind of id, up to 90 s, and `wait_for(ids, wait_s)` for several at once, on one scheduler read a facility every 8 s, shared by every wait there. Not built: the listen on the steward's mailbox, a bound past 90 s, and levels 2 and 3.** An agent waiting on a job should hear the job end when it ends, at the cost of one scheduler read, rather than poll for it. There are three levels. **(1)** The server's own wait listens on the job's steward mailbox and returns the moment `exit` arrives, falling back to the scheduler when there is no steward. This works for every host. **(2)** A real wake-up through MCP's Tasks extension, for hosts that support it. **(3)** A wake across sessions, which needs an outside hook (future work). The offline spike found that hpc-bridge's MCP SDK (`mcp` 1.30.0) cannot serve the Tasks extension. Level 1 is buildable now; level 2 waits on the `mcp` 2.x migration and the extension.

_Design note, 2026-12-16, against `main` at 892056b. Docs only: no product code changed. The user approved the note and an offline spike on 2026-12-16. The spike read the installed `mcp` package, hpc-bridge's source and published docs (Context7, code.claude.com, modelcontextprotocol.io); it downloaded nothing and ran nothing live._

## 0. The calls in brief

1. **Level 1 first, for every host.** `status("job-…", wait_s=…)` becomes a real wait (built 2026-12-26 with scheduler reads alone: [[waits]]). With a steward heard, the wait listens on the job's mailbox. Without one, it reads the scheduler at a polite pace. Either way it reads the scheduler once at the end, and its answer is the one `status` gives today.
2. **The wake reports and never acts.** No resubmit, cancel, release or spend follows from an event. Consent is unchanged (§5).
3. **Silence is "unknown".** A silent steward, a failed read or no steward at all sends the wait to the scheduler. It never says ended or lost.
4. **Level 2 lives behind the same call.** On a host that declared the Tasks extension, a wait the bound would cut becomes a task handle that completes when the job ends. It needs the `mcp` 2.x migration plus the extension, from the SDK or written by hpc-bridge (§6.1). Until then, Tasks hosts get level 1.
5. **Level 3 is described, not planned.** Events are already durable. Waking a new session needs a scheduled agent or a webhook.
6. **The value claim is measured, not promised** (H15, §8): fewer turns and fewer scheduler queries per wait, with no loss of correctness.
7. **In a local Claude Code terminal the plugin can deliver the wake itself** (§6.5, added 2026-12-17): a documented `asyncRewake` hook, or the plugin's mod. MCP Tasks doesn't wake there, and channels are a research preview (D6, D7).

## 1. The problem

How an agent waited at `main` when this was written (since 2026-12-26 a job is waited for as a batch is, up to 90 s: [[waits]]):

| What it waits for | How | What each poll costs |
|---|---|---|
| A `run_shell` command past the sync-wait | `poll_task(task_id, wait≤600)` | Nothing on the facility: it waits on the Globus Compute future in memory, and the result arrives over AMQP. This is already push. |
| A batch's rows | `status("batch-…", wait_s≤60)` ([[work_queue|batch]] `status`) | The ledger and the Compute results. This is already push. |
| A block coming up | `ensure_endpoint_up(wait_s≤90)` ([[bring_up]] `_wait_for_block`) | An in-memory read of the check it watches. |
| **A `submit_job` job** | **`status("job-…")` with no wait at all**: `server._status` passes `wait_s` only to batches, and [[sched_jobs]] `status(app, ident)` takes none | One meter read (`governance.tick`: `sacct`/`squeue` or `qstat`, as a task on the login shape's one worker). While PENDING, a second read (`queues.while_queued`: `squeue --start` or `qstat -f`). Then up to 6 s on the steward (`stewards.look`). And one model turn. |
| A job watched by hand | `run_shell("sleep N; squeue …", shape="login")`, then `poll_task` | The login shape's only worker, held for the whole sleep. In the pilot this made a cancel queue behind the loop (finding 1, branch `fix/pilot-findings`). |

So the one wait that matters for long work, a scheduler job, is the one with no wait. An agent has to poll it, and every poll costs a model turn and a scheduler query on a shared login node. The value pilot's token audit (2026-12-16; the maintainer's working copy is `.claude/worktrees/_live/value-study/token-audit.md`, §4) measured the cost. In T4-B (the long-job task), polls through `poll_task`/`status` took 3.5 requests and about 256k tokens per run, and `squeue` polls through a shell took 4.5 requests and about 316k. Each hpc-bridge poll re-reads a whole context (about 70k tokens), against about 23k for the SSH arm. An agent with plain SSH has no better option: it polls, or it blocks in `srun`.

The steward already has what is missing. Stewards are designed in [[Stewards]] and built through step 6 ([[stewards]]). A steward sits beside each job hpc-bridge writes and pushes `started`, a `heartbeat` every 30 s, `exit` (the payload's exit code) and `ending` (a SIGTERM) into the job's own mailbox on the exchange. Today hpc-bridge reads that mailbox only when someone calls `status`.

**Why it matters for the value case.** [[Agent patterns in science and infrastructure]] (on branch `docs/value-hypotheses`) names pattern 4, **steward or monitor**: an agent that "watches jobs, instruments or data, and reacts to events". Today "the agent's session is the only presence, and its view of a job is whatever it last polled". Event-driven waits put the steward's first-hand events into the agent's loop: the agent hears an end when it happens instead of at its next poll. They also make the long-session, real-queue case cheaper. That is where the pilot's revision ([[Value hypotheses]], "Revision after the pilot") expects hpc-bridge's fixed costs to pay off, so the claim stays "measure, don't promise" (§8).

## 2. Level 1: event-driven waits on the server, for every host

**For the agent, one argument changes.** `status("job-…", wait_s=…)` waits. It is a plain, bounded tool call, so it needs nothing from the host.

**What ends the wait:** the job's phase changes, as `status(wait_s)` already does for a batch ([[waits]] `_Batch.look`):
- queued → running;
- running → ended: the current run's steward `exit` or `ending` is read, or the scheduler says the job left `JOB_LIVE`;
- a requeue: an `ending`, then a newer steward's `started`, or the scheduler listing the job queued again;
- PENDING under a site limit (`governance.site_limit`). The skill already says to tell the user rather than wait that out;
- the envelope's deadline passing, or the session's endpoint changing (`tick`'s `rebound`);
- the bound.

**How it waits.** Choose by what the ledger says of the job's steward ([[stewards]] `evidence`):

| Steward | During the wait | At the end |
|---|---|---|
| **Heard** (its `started` read, no `exit`/`ending`, events within `SILENT_S`) | Listen on the job's mailbox (§6.4). Each event is kept in the ledger as it is read (`Ledger.hear`). No scheduler reads. | A short settle after a terminal event, then **one** meter read (`governance.tick`). The settle is at most 20 s: job.sh waits up to `sched_jobs.STEWARD_WAIT_S` (15 s) for the report, then the scheduler records its own end. So the read usually finds the job ended. |
| **Silent** mid-wait (nothing for `SILENT_S` = 90 s after a read that succeeded) | Switch to the scheduler-paced row from that moment. Keep listening: a steward heard again counts again. | As below. |
| **None**, unread, or on another exchange | One meter read per fallback interval (proposed: 60 s, never under 30 s). | One meter read. |

**The answer is `status("job-…")`'s answer**: the meter's state and charge, then the steward's first-hand words under the existing rules (`stewards.words`, `_tied`). An `exit` tied to the end the scheduler reports reads "exited 3 …; the scheduler's accounting follows". One the scheduler does not yet show (COMPLETING, or accounting still catching up) reads neutrally, and the meter holds the job at its full walltime until the accounting lists it, as it does today. The wake changes when the answer comes, not what it says.

**The bound.** Proposed: up to 600 s, as `poll_task` already allows (decision D2). A long bound is what removes turns, and the listen is what makes a long bound cheap and prompt. With a steward, a 600 s wait costs one scheduler read instead of ten. Without one, it costs what a polite poll costs, without the turns. Progress notifications every `_HEARTBEAT_S` (`server._heartbeat`) keep the call alive under a host's idle timeout. On Claude Code, an MCP call still running at 2 minutes moves to a background call by default (`CLAUDE_CODE_MCP_AUTO_BACKGROUND_MS`, default 120000; documented in the env-vars and mcp docs), so a long wait already continues in the background there, within the session.

**Later, the same shape for other records:** `env-…` (any job of the envelope), `camp-…` (a pool's block stewards), and a block steward's `ending` reported inside `poll_task` and `status("batch-…")` waits. That last one would say "the block your command ran on reported ending (walltime); its result has not come; the endpoint may start a new block for it". It reports only: a relaunch can still run the task.

## 3. Level 2: a real wake-up through MCP Tasks

**The protocol.** Revision 2026-07-28 moved tasks out of the core protocol into an official extension, `io.modelcontextprotocol/tasks` ([SEP-2663](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/2663)). Its changelog says the extension "replaces the blocking `tasks/result` method with polling via `tasks/get` and a new `tasks/update` for client-to-server input, removes `tasks/list`, and allows servers to return task handles unsolicited without per-request opt-in". The server advertises it under `capabilities.extensions`. It decides per request whether a `tools/call` returns a task (`resultType: "task"`), and a completed task inlines its result in `tasks/get`. The base protocol also says a server "**MUST NOT** rely on capabilities the client has not declared". So a task goes only to a client that declared the extension in that request's `clientCapabilities`; every other client gets level 1.

**In hpc-bridge (decision D1; my lean is A).**
- **A. The same call.** On a client that declared Tasks, `status("job-…", wait_s=…)` answers a wait the bound would cut with a task handle, at once. The task completes when the level-1 wait would have returned "ended". This adds no schema and no guidance: the host does the waking.
- B. A new `wait_for(id)` tool. Its intent is clearer, but it adds one more schema to every request (the token audit counts those).
- C. `submit_job` itself returns the task. Rejected: the submit's answer (its terms, `needs_confirmation`, the job id, the envelope) must stay synchronous, and a task answer hides it until the end.

**How the task is served:**
- **Its id is answerable from the ledger alone**: derived from the record, for example `hpcb-wait:job-0123456789ab:<n>`. `tasks/get` reads the job row and the steward events and nothing else. It is cheap, because Claude Code polls it every `pollIntervalMs` (clamped to 250–30000 ms; we would send 30000). After a restart, which is what resuming a stdio server means, a new process answers from the ledger and restarts the watcher on the first ask. Claude Code's docs ask for exactly this: "Keep the ID answerable across connections, because after a resume Claude Code asks about it on a new connection."
- **The watcher** is a server-owned asyncio task, as `app.teardown_task` is. It is not tied to the request. It listens as level 1 does, in bounded slices, and never takes `app.lock`. It uses the login channel only for its scheduler reads. It is bounded by the job's own end (its walltime plus the settle, at most the envelope's deadline, itself at most 168 h). At that bound it completes with the scheduler's answer. Results are kept at least an hour after completion, as Claude Code asks.
- **`tasks/cancel` stops the watching, never the job.** Esc and `/tasks` → `x` send it. `cancel(id)` stays the only way to end a job.
- **`completed`** carries the `status` answer. **`failed`** means hpc-bridge itself could not answer (an unreadable ledger), never a job that failed: that is a completed wait whose result says so. **`input_required`** is never used, because the wake asks nothing.

**What the host does at completion** is in §6.2. In short: in a local Claude Code terminal the agent stops polling, but the documented contract is a transcript line and "Ask Claude for the result", not a new turn. Cloud sessions "usually" pick the result up unprompted. An Agent SDK or stream-json session can get another turn.

**An interim wake that works today (decision D3).** Add a `hpc-bridge wait <id>` command: bounded, it reads the ledger and the job's mailbox and exits when the job ends. A host runs it as a background command and wakes the agent when it exits. Claude Code does this for background commands. This harness's Bash tool says `run_in_background` "re-invokes you when it exits", and the headless docs say of a `-p` run: "Claude then takes one more turn with the outcome". Hermes does it with `terminal(background=true, notify_on_complete=true)`. Baesian already uses the pattern (`baesian wait … --until-answered`). The catch: telling the agent to run it in the background is harness behaviour, and the skill teaches domain, not harness. Its words would go in a tool's description or a server notice, and stay host-neutral.

## 4. Level 3: across sessions (future work)

**Already true at `main`:** the events are durable. A steward's events wait in its mailbox on the exchange until read, and any hpc-bridge process of the same Globus identity can read them. Once read, they are in the ledger (`Ledger.hear`). The next session's `status("job-…")`, or the `status()` listing, shows what happened while nobody was there.

**Waking a new session needs an outside hook:**
- **A scheduled agent:** a cloud scheduled task, or a host's own scheduler, that runs `status` on open records and tells the user what ended.
- **A webhook:** a small always-on listener on the record mailboxes that posts to the user, or starts a session with "job-… ended; status says …".
- **A remote MCP server:** Claude Code keeps following a remote server's task after exit and picks it up on `--resume`. hpc-bridge runs over stdio, whose tasks die with Claude Code.

The rules of §5 still hold. The hook reports, and nothing it hears spends or ends anything. Consent stays with the user's next session. The hook needs a read credential for the exchange off the laptop, which is a decision for the user when this is built. It ties to the value study's T13 (resume a long job in a new session) and H13.

## 5. Rules

> [!warning] The wake reports; it never acts
> An event ends a wait and nothing else. No event resubmits, cancels, releases, extends or spends. Steward evidence still never writes a job, block, campaign or envelope row, never moves a state, a charge or a hold, and never sets a `native_id` ([[stewards]], "One flag"). The agent decides what to do next, and anything that spends goes through the existing consent.

- **Every wait is bounded.** At level 1, by `wait_s` (at most the bound, D2). At level 2, by the job's walltime plus the settle, within the envelope's deadline, and by the task's retention. Every listen slice and every scheduler read has its own bound. A cancelled call (Esc) closes its listen at once.
- **The scheduler confirms at the end.** A wait ends with a meter read. The answer's state and charge come from the scheduler, and the steward's words are first-hand and tied, or neutral, by the existing rules. A wait that ends on its bound says what the scheduler says now.
- **Consent is unchanged.** Envelopes, `confirm_spend`, the stop's questions and the exchange-scope consent for stewards ([[Stewards]] §8) are what they are today. A wait never asks the user anything.
- **Silence reads "unknown".** A silent steward, a failed or cut read, a laptop's sleep or an exchange outage sends the wait to the scheduler. It never says ended, lost or `down` ([[stewards]] `evidence`: `silent`, `unread`).
- **"No steward" is first-class.** The wait works with stewards off (`HPC_BRIDGE_STEWARDS`), paced by the scheduler. Its answer has the same shape.
- **Never under `app.lock`; the login channel only for a read.** A wait holds nothing between reads, so a `cancel`, a stop or another tool never queues behind it (the pilot's finding 1).
- **Whoever reads, the ledger keeps.** Reading a mailbox takes messages off the exchange, so a concurrent `status` may take an event the wait was listening for. Both keep what they read in the ledger at once, deduplicated by (agent, seq), and the wait checks the ledger after each slice, not only its own stream.

## 6. The spike's findings

Each finding is marked **documented** (read in code or docs, quoted or cited) or **inferred** (our reasoning).

### 6.1 Does hpc-bridge's MCP SDK support Tasks? No.

`uv.lock` pins `mcp` 1.30.0 (`pyproject.toml`: `mcp>=1.28.1,<2`, with 2.x a planned migration). I read the installed package in `.claude/worktrees/_live/test-venv/lib/python3.13/site-packages/mcp`.

- **The Tasks extension is absent (documented).** No `io.modelcontextprotocol/tasks` anywhere. `mcp.types.ServerCapabilities` has no `extensions` field. `mcp.types.LATEST_PROTOCOL_VERSION = "2025-11-25"`, and `mcp.shared.version.SUPPORTED_PROTOCOL_VERSIONS` ends there, so a 1.30.0 server cannot negotiate 2026-07-28.
- **The old experimental tasks are there, but deprecated, low-level only and opt-in (documented):**
  - `mcp.server.lowlevel.server.Server.experimental` returns `mcp.server.lowlevel.experimental.ExperimentalHandlers`. Its `enable_tasks(store, queue)` registers default handlers for `tasks/get`, `tasks/result`, `tasks/list` and `tasks/cancel`, and `update_capabilities` sets `ServerCapabilities.tasks` (`ServerTasksCapability`).
  - `mcp.server.experimental.request_context.Experimental.run_task(work)` creates the task, runs `work` in the `TaskSupport` task group and returns a `CreateTaskResult`. `mcp.server.experimental.task_context.ServerTaskContext` has `update_status`, `complete` and `fail`, which send `notifications/tasks/status`. The store and queue are `mcp.shared.experimental.tasks` (`InMemoryTaskStore`, `InMemoryTaskMessageQueue`). The types are `mcp.types.Task`, `CreateTaskResult`, `GetTaskRequest` (`"tasks/get"`), `ToolExecution.taskSupport` and `TaskStatusNotification`.
  - `Server.experimental` is marked deprecated: "The experimental tasks API is deprecated and will be removed in mcp 2.0: tasks (SEP-1686) were removed from the MCP specification and are expected to return as a separate MCP extension."
  - It is opt-in per request. `run_task` raises "Request is not task-augmented (no task field in params)" unless the client sent `task` metadata, so a 1.30.0 server cannot hand out a task unsolicited.
  - FastMCP does not wire it. `FastMCP.list_tools` builds each `Tool` without `execution`, so no `taskSupport` is advertised. `FastMCP.call_tool` returns content through the tool manager, with no `CreateTaskResult` path. hpc-bridge uses `mcp.server.fastmcp.FastMCP`.
- **No target host uses the old design (documented).** Claude Code needs revision 2026-07-28 for tasks, and its server-author table says "`tasks/result`, `tasks/list`, `notifications/tasks` | Not used, so put the outcome in your `tasks/get` responses."
- **Upstream (documented, through Context7: python-sdk `main`).** `docs/migration.md`: "The 2026-07-28 revision reintroduces Tasks as an official extension … This SDK does not implement the extension yet." `ROADMAP.md`: deferred at 2.0 "because the 2026-07-28 design is wire-incompatible with the earlier in-core Tasks", tracked in [python-sdk#2806](https://github.com/modelcontextprotocol/python-sdk/issues/2806). The 2.x server has an extension API: `mcp.server.extension.MethodBinding` ("A new request method an extension serves, e.g. `tasks/get`") and `Extension.intercept_tool_call`.
- **Inferred:** on 2.x, hpc-bridge could serve the extension itself through that API without waiting for #2806. This is not checked in code, because 2.x is not installed and the spike downloaded nothing.

**Verdict.** Level 2 needs the `mcp` 2.x migration (FastMCP becomes MCPServer, with a new import path) and then the Tasks extension, from the SDK or written by hpc-bridge on its extension API. The 1.30.0 experimental tasks are a dead end for our hosts.

### 6.2 Does Claude Code support MCP tasks, and does it wake the agent? It supports them; a wake is documented only outside the local terminal.

Sources: [code.claude.com/docs/en/mcp](https://code.claude.com/docs/en/mcp), [env-vars](https://code.claude.com/docs/en/env-vars), [headless](https://code.claude.com/docs/en/headless). I read them directly, through Context7, and through a docs agent whose key quotes I re-checked against the pages.

- **Support (documented).** "MCP tasks require Claude Code v2.1.304 or later." This covers terminal CLI sessions, Agent SDK sessions and GitHub Actions runs. The server must be HTTP, stdio or a claude.ai connector "connected on protocol revision 2026-07-28". The call must come from the main conversation, or (v2.1.331+, interactive terminal) a non-fork subagent. Claude Code "sends `tasks/get` with `{ "taskId": ... }` right after the task answer, then repeats it once per poll interval". The interval is clamped to 250–30000 ms, with 2000 as the default.
- **Local interactive terminal: no automatic wake is documented.** "When the task ends, a line such as this one appears in the transcript: `MCP task <server task id> (<server>/<tool>) completed.` Ask Claude for the result." Also: "While Claude Code stays open, the result arrives in your current conversation." Inferred: the agent stops polling and can end its turn, but the person prompts it to act. Even so, this saves every polling turn.
- **Cloud sessions and claude.ai: a wake is documented, hedged.** "When it completes or fails, Claude usually picks up the result unprompted, even in a session that stopped for inactivity."
- **Agent SDK and `stream-json` (documented in general terms).** These need `CLAUDE_AUTO_BACKGROUND_TASKS=1` and open input: "Keep an Agent SDK or stream-json session's input open, because the run doesn't wait for MCP tasks after input closes. A one-shot `claude -p "<prompt>"` run doesn't get MCP tasks." The headless docs say "a message such as a task notification can follow a result and start another turn". Inferred: an MCP task's completion arrives as such a turn. The message format for MCP tasks is not documented.
- **Waiting instead (documented).** `CLAUDE_CODE_MCP_AUTO_BACKGROUND_MS=0` or `CLAUDE_CODE_DISABLE_MCP_TASK_BACKGROUND=1` makes Claude wait in place. Esc then cancels the task, which is why `tasks/cancel` must stop only the watching (§3).
- **Exit and resume (documented).** "A stdio server's process stops when Claude Code exits." A remote server's task keeps running, and `--resume`/`--continue` of the same session follows it again "if it finished meanwhile and the server still knows it".
- **`McpTaskCheck` (inferred).** The parent session reports a deferred tool of that name whose description says to use it when the user asks how a background MCP task is going, and never to poll with it. It is not in this agent's tool list, and the mcp docs page names no such tool. Its rule fits the documented model, in which Claude Code follows the task itself through `tasks/get`. It does not by itself show a wake.

**Answer.** Claude Code supports MCP tasks (documented). It wakes the agent on completion in cloud sessions ("usually", documented) and, in general terms, in Agent SDK and stream-json sessions (documented as "a task notification can … start another turn"). In a local terminal session the documented behaviour is a transcript line and "Ask Claude for the result": no automatic turn.

### 6.3 Other hosts

| Host | MCP Tasks | A wake on completion | Basis |
|---|---|---|---|
| Claude Agent SDK | Yes (v2.1.304+; `CLAUDE_AUTO_BACKGROUND_TASKS=1`; input kept open) | Another turn after a task notification (general wording) | Documented (Claude Code mcp and headless docs) |
| Codex CLI | No, per its source: its MCP client declares no tasks capability or `io.modelcontextprotocol/tasks` extension, and sends plain `tools/call` with no `tasks/get`. The initialize code seen asks for revision 2025-06-18 (the client also has a "modern" protocol mode, not examined). | Unknown | Inferred from `openai/codex` source as indexed by Context7 (`codex-rs/codex-mcp/src/rmcp_client.rs`, `codex-rs/rmcp-client/src/rmcp_client.rs`). Not stated in its docs. |
| Hermes Agent | Not documented. Its MCP tool calls have a per-server timeout (`timeouts.mcp.tool_call`; a plugin's `ctx.call_mcp` clamps 1–600 s). Its A2A plugin's `tasks/get` is A2A, not MCP. | Yes for its own background terminal processes (`terminal(background=true, notify_on_complete=true)`), not for MCP | Documented (hermes-agent docs: plugins, tools); Tasks unknown |

Hosts without Tasks get level 1. Codex and Hermes can still get the interim wake (D3) wherever they wake on a background command.

### 6.4 What the wait needs in hpc-bridge's server

**How the mailbox is read today (documented).** [[stewards]] `read` → `_read` refreshes the token (`_token`, against `exchange.TOKEN_MARGIN_S`), then calls [[exchange]] `AcademyExchange.read_events`. That is a short listen on a transport of its own: `factory._create_transport(mailbox_id=…)`, a private Academy call that [#274](https://github.com/globus-labs/hpc-bridge/issues/274) wants made public upstream. The listen stops after 1 s idle or at its budget, and is cut 2 s past the budget. Each event goes through `clean` to `Ledger.hear` as it is read, and the result lands in `read_at` or `read_error` (a failed read is no evidence of silence). `stewards.look` bounds all of a `status`'s steward work to `STATUS_S` (6 s). All of it is documented "never under app.lock".

**The listen guard (documented).** `AcademyExchange._user` installs [[counterpart]] `guard_listen` (#274, the academy#421 stopgap) and `client_timeout` (`SOCK_READ_S` = 60 s; the hosted exchange pings every 15 s). A cut or stalled stream reconnects instead of killing the listener, but the cut can lose the message in flight. The counterpart sends `started`, `exit` and `ending` twice, `TWICE_GAP_S` (1 s) apart (`JobSteward._send(twice=True)`), so a cut costs at most one copy.

**What a listen-backed wait adds (inferred):**
1. **A long listen.** `Exchange.listen_events(mailbox, keep, *, until, stop)`: `read_events` without the 1 s idle exit, run in slices of 30 s at most. Each slice keeps events through `Ledger.hear`. After each slice the wait checks the ledger for the current run's terminal event (`Ledger.stewards_of`, `_newest`), so an event a concurrent `status` took still ends it.
2. **The token across hours.** `stewards._token` is called between slices, and a level-2 watcher refreshes it from the stored login as `place` does.
3. **Cuts and sleeps.** `guard_listen` reconnects; events sent meanwhile wait in the mailbox. A message lost in a cut is covered by the twice-sent terminal events and, in the end, by the confirming scheduler read. Correctness never rests on an event arriving.
4. **No `app.lock`.** The listen touches only the exchange client, which has its own `_building` lock, and the ledger (SQLite, its own locking). `governance.tick` does not take `app.lock`. It waits for the login channel (`_login_free`) for one short read and gives it back. So a listen can back a task, or a level-1 wait, without holding `app.lock`. Neither the steward path nor the meter path needs it.
5. **Closing.** A cancelled wait closes its transport in `finally`, as `read_events` does. Academy's listen route notices a gone client only between messages, which is the residual loss the twice-send covers.
6. **Scale.** Each wait is one SSE stream on the user's one exchange client. That is fine for the handful of jobs a session waits on: A5 ran 5,000 stewards on one exchange ([[Job stewards]]).
7. **Level 2 only.** The watcher registry (one asyncio task per waited record, found again from the ledger after a restart) and the `tasks/get` handler (a ledger read).

### 6.5 The local Claude Code terminal: wakes the plugin itself can deliver (added 2026-12-17)

§6.2 leaves one gap: a local interactive terminal gets no documented wake from an MCP task. A docs check on 2026-12-17 (code.claude.com, not tried live) and the plugin mod API's types (Claude Code 2.1.337) found four host-side routes. All are Claude Code only; every other host keeps level 1 and D3.

| Route | What it does | Status | Fit |
|---|---|---|---|
| **A plugin `asyncRewake` hook** | A command hook that "runs in the background and wakes Claude on exit code 2"; its stderr reaches Claude as a system reminder. "An `asyncRewake` hook that exits with code 2 wakes an idle session immediately." | Documented (hooks docs). Plugins ship hooks in `hooks/hooks.json` already. Claude Code "still enforces `timeout`" on it; the default and the largest allowed timeout are not confirmed. | **Best today.** A `PostToolUse` hook on a wait that ends on its bound runs `hpc-bridge wait <id>`. That is D3's command, started by the plugin instead of the agent, so no harness words are needed in a tool description. |
| **The plugin's mod** (`hooks/display.tsx` already ships) | `$.prompt.submit({ text })` starts "a turn of its own, once the session is idle", framed as the plugin's message, never the person's words. `$.clock.every` and `$.fs.stat`/`read` let it watch a small file the server writes, at no token cost. A `tool.call` hook sees which waits this session asked for. | Types only (2.1.337): not in the public docs, not tried. Unknown: permission modes, the VS Code and desktop surfaces, `-p`/SDK (no prompt box). | Richer: it can coalesce several job ends into one wake, and draw the event in the display. It is newer API, so it needs a spike first. |
| **Channels** (`claude/channel`) | An MCP server pushes `notifications/claude/channel` into the open session; "several notifications … are delivered together on the next turn". | Research preview. The user must start Claude Code with `--channels plugin:…`; non-allowlisted plugins need `--dangerously-load-development-channels`, which `-p` and the SDK ignore. Team and Enterprise orgs must enable `channelsEnabled`. Not on Bedrock, Vertex or Foundry. | The right shape, wrong time: revisit when it leaves preview. |
| **MCP events beta** | `CLAUDE_CODE_EXPERIMENTAL_MCP_EVENTS=1` (v2.1.345+): the user asks Claude to subscribe to a named event and approves it. | Beta. The docs don't say how an event reaches the model or whether it wakes an idle session. | Watch it. |

**A correction to D3's premise.** The public docs document a background command's exit starting a turn only for `-p` runs ("Claude then takes one more turn with the outcome"). For an idle interactive session they don't, and community reports say it is inconsistent. The Bash tool's own description ("re-invokes you when it exits") is the only basis. So D3 is reliable headless; in an interactive terminal, the `asyncRewake` hook is the documented wake.

**Monitor** feeds each output line back mid-conversation, but each watch lasts 5 minutes by default and 30 at most. That is too short for most jobs, and its idle wake isn't documented either.

**Rules for any host-side wake**, on top of §5's:
- **Only this session's waits.** The wait's handle comes from this session's own tool result, so a second session on the same machine is never woken for someone else's job.
- **One wake per wait, coalesced, never for heartbeats or samples.** Each wake costs a turn.
- **It reports and asks nothing.** Its text is the `status` headline and "call status('job-…') for the details"; no instruction beyond that.
- **The server's facts only.** The hook or mod relays what `status` would say; it adds nothing.

## 7. Build plan

1. **Step 1, level 1a: the job wait, scheduler-paced** (no stewards needed).
   - `status("job-…", wait_s)` waits for the phase changes of §2. It reads the scheduler once per fallback interval, never under `app.lock`, and never holds the login channel between reads. Esc cancels it, and a `cancel` never queues behind it. The `status` description says `wait_s` covers job ids; `skills/` is unchanged (no wait cadence in the skill).
   - Tests: hermetic (a counting meter; the phase-change rules; the bound) and the fake cluster (scheduler commands per wait).
2. **Step 2, level 1b: the steward listen.** Add `Exchange.listen_events` as §6.4 describes, and have the wait use it while a steward is heard, with the settle and one confirming read on a terminal event. Fall back to step 1 on silence or a failed read. Tests:
   - the hermetic exchange (`tests/swarm_world.py`);
   - a cut mid-wait (`tests/test_exchange_cut.py`): at most one copy lost, the wait still ends;
   - a killed steward: silence, then the scheduler, never "ended";
   - a requeue: `ending`, then a newer `started`;
   - stewards off: the step 1 path, the same answer.
3. **Step 3 (optional):** `env-` and `camp-` waits, and block stewards' `ending` reported in `poll_task` and `status("batch-…")` waits.
4. **Step 4: measure H15** (§8) on the fake cluster before claiming anything. One live, small, billed check on a facility with a real queue can follow under the standing budget.
5. **Step 5, level 2 (gated):** after the `mcp` 2.x migration, the Tasks extension from the SDK (python-sdk#2806) or our own on its extension API. Then the task form of `status(wait_s)` (D1), `tasks/get` from the ledger, and `tasks/cancel` that stops only the watching. Check free against Claude Code v2.1.304+ in a terminal session and in an Agent SDK session (`CLAUDE_AUTO_BACKGROUND_TASKS=1`).
6. **Level 3** is not planned.

**Recommended next:** steps 1 and 2 as one PR on the fake cluster, then step 4. Level 2 waits on the SDK.

## 8. Hypothesis for the value study

**H15 (E as a capability, Ag; measured, not promised).** With event-driven waits, an agent waiting for a job uses fewer turns and fewer scheduler queries per wait. It reports the job's end state, exit code and charge as correctly as with polling.

- **Unit:** one job wait, from the submit to the agent's report of the job's end.
- **Metrics:**
  - turns (model requests) spent waiting;
  - scheduler commands per wait: login-channel `squeue`/`sacct`/`qstat`, from the fake cluster's command log, plus the agent's own shell polls;
  - notice latency: the scheduler's end time to the answer that reports it;
  - correctness: end state and exit code match the scheduler's accounting, and the charge matches the meter once accounting lists the job. Zero "ended" or "lost" said on silence, under chaos: steward killed, exchange cut, laptop sleep.
- **Arms:**
  - (a) `main` today: `status` polls and shell `squeue`;
  - (b) level 1 with stewards off;
  - (c) level 1 with stewards on;
  - (d) level 2 on an Agent SDK host, once built;
  - (e) the strong SSH baseline.
- **Prediction.** Scheduler commands per wait: (c) at most 2 whatever the job's length (the confirming read, plus one at the start if the ledger's view is old); (b) about length ÷ 60 s, plus 1; (a) 1–2 per poll. Turns: (a) about length ÷ the agent's poll spacing; (b) and (c) about length ÷ the bound; (d) 1–2. Latency: (c) about the settle (≤ 20 s); (b) up to the interval; (a) up to the poll spacing. Correctness: equal across arms, because every arm ends on a scheduler read.
- **Tasks:** T13 (start a long job, end the session, resume) and a T4-style watch. Both use the fake cluster with stewards on (its steward cells, [[stewards]] "On the fake cluster").
- **Caveats:**
  - The fake cluster has no queue waits and about 1 ms of latency (the fidelity ledger). Real waits inflate the polling arms, so the fake cluster understates the effect, which is the safe direction for a claim.
  - In Claude Code and SDK runs, automatic backgrounding (`CLAUDE_CODE_MCP_AUTO_BACKGROUND_MS`) changes how a long wait counts as a turn. Record the setting per run.

## 9. Open decisions (for the user)

- **D1. Where level 2's task lives:** (A) the same `status(id, wait_s)` call (my lean), (B) a new `wait_for(id)`, or (C) `submit_job` (not recommended).
- **D2. The job wait's bound:** 60 s, as a batch's, or 600 s, as `poll_task`'s. My lean is 600.
- **D3. The interim CLI wake** (`hpc-bridge wait <id>` as a host background command) before Tasks: yes or no. Its words would go in a tool description, host-neutral, never in the skill.
- **D4. The fallback interval without a steward:** 60 s proposed, never under 30 s.
- **D5 (level 3, later).** Whether a read credential for the exchange may live off the laptop for a hook.
- **D6. A local-terminal wake for Claude Code (§6.5):** (A) a plugin `asyncRewake` hook running D3's `hpc-bridge wait` (my lean: documented, small), (B) the plugin's mod with `$.prompt.submit` (after a spike), or (C) neither until MCP Tasks wakes locally or channels leave preview.
- **D7. On by default, or opt-in?** Each wake costs the user a turn. My lean: on for waits the agent started (it asked to hear the answer), with `HPC_BRIDGE_WAKE=0` to turn it off.

## See also

[[Stewards]] · [[stewards]] · [[Job stewards]] · [[exchange]] · [[counterpart]] · [[jobs]] · [[meter]] · [[queues]] · [[ledger]] · [[server]] · [[work_queue|batch]] · [[Session continuity]] · [[Cross-harness portability]] · [[Agent patterns in science and infrastructure]] · [[Value hypotheses]]
