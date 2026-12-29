# Several facilities at once

> [!abstract] In one line
> A session can be connected to several facilities, each with its own endpoint, blocks, commands and lock. A call says which one with `facility=`; one that names none is for the facility its agent connected last.

## Why

Until consolidation Stage 7 a server had one binding, shared by every agent, and `connect_facility` moved it. Connecting to a second machine dropped the first one's shapes and task handles while its block billed on, two agents could not work on two machines, and a slow bring-up on one held the lock for the other.

## What a session holds

- **The session's own** ([[context]] `SessionState`): the Globus login, the ledger, the spend already released, the background tasks ([[reconciler]]), the configs and routes chosen.
- **Each client's own** ([[context]] `ClientCtx`; the stdio server has one client): which facility each of its agents is on, what it was proposed and said yes to, the one-time logins it was asked for.
- **Each facility's own** ([[facility_manager]] `FacilityContext`): its endpoint, shapes and blocks, commands, batches, choices, lock and call guard.
- **A call's view** (`AppCtx`): the session seen from one facility. `Core.call` makes it at the entry and the call keeps it to its end, so nothing switches the facility under a running call.

## Which facility a call is for

1. The one `facility=` names. Not connected: an error, and nothing ran.
2. Else the one its id is on (`poll_task`, by our task id or Globus's; `status`, `cancel`; a batch, campaign, swarm or swarm node id). A call that names one facility with an id of another's is refused, and nothing runs: a batch is one facility's, and two loops on it would send its rows twice.
3. Else the one its agent connected last, or the one its first call ran on (signing in, or a connect that bound nothing, is no such call). Each agent has its own ([[agents]]: a sub-agent and the main agent are two), and another agent's `connect_facility` never moves it: two sub-agents of one conversation can work on two machines. An agent that has made no call yet starts on the one its conversation connected last.

Where nothing says which agent calls (a harness that names none, or whose hook failed for that one call), the call is for the facility its client connected last, whichever agent did. A connect by such a call moves the calls that name no agent, and those of an agent with no facility of its own yet. It leaves every other agent where it is (until Wave 3C-1a it moved them all). So an agent whose hook failed for its own connect stays on its earlier facility: its answers name the facility they are about, and `facility=` or another connect moves it.

Another client of the same server ([[core]] `Core.new_client`) has defaults of its own, and no connect of one client's moves another's.

An answer about a facility other than the agent's default says so ("This is about polaris: give each call it suggests facility='polaris'."), because the calls a notice suggests are written without the name, and a `confirm_spend=True` must reach the machine its price was for.

## Connecting

- **To another machine:** the new facility gets its own context, and the others stay as they are. The answer names them and what each has up ([[elsewhere]]).
- **To the same machine again, its other route, or its endpoint under another name:** a re-bind of that one facility ([[connect]] `_rebind`): its state is let go of, as it always was.
- **Two first connects at once** each get their own context: the first takes the empty local default's place, at once, and gives it back if it binds nothing. Neither waits for the other: the empty default is no facility, and its guard holds nothing.

## What may run side by side

- **Two facilities:** everything. Each has its own lock, so a bring-up on one never holds up a command on the other.
- **One facility:** as before. The lock serialises provision, runner-swap and stop. A re-bind of it (`connect_facility`, `teardown_endpoint`) waits for the calls in flight on it, and they for it ([[sched_channel]] "The re-bind guard"); calls elsewhere are not asked.

## Stopping

`stop_endpoint` and `teardown_endpoint` are for ONE facility. The answer's `elsewhere` lists what the session has up on the others, each with the call that stops it — and, from the ledger, a block another server left there and any conversation's swarm: they can bill too. A campaign tied to no endpoint ([[work_queue]]) is listed there with its blocks that can still bill, also at a facility the session is not connected to, and does not keep the stop of another facility from `down`. A block whose own stop or teardown was not confirmed is still listed, and so is one no stop reaches any more but which is still counted, with the user's own cancel. Why the figure grows is said on every answer, whichever facility it grows on. A server that runs keeps its own block: only a stop with no endpoint of its own names one, and leaves it alone. The headline leads with it too: "stopped — spend stopped here · delta still up".

## What stays the session's

- **The swarms' loop is one** ([[swarm_nodes]] `ensure_loop`). It runs on whichever facility first started it, and looks at each swarm from that swarm's own (`swarm_sched.on_its_facility`), where its tasks and its login shape are.
- **The Globus login is one.** A new one drops the old identity's verdicts and runners on every facility ([[warmth]] `_forget_identity_verdicts`). A laptop's sleep is noted on every facility too (`note_wake`).
- **The spend figure is one** (`session_spend`), over every facility.
- **A one-time code** is waited for per conversation and facility. `complete_preauth(code)` needs no name while one login waits. With two, it asks which; any name the facility answers to will do.

> [!note] Accepted edges
> - Two contexts can hold one endpoint when a bring-your-own id is given `details=` for a host another connected facility already uses. Each knows its own blocks; a stop on either cancels every block of that endpoint.
> - A stop on a facility this server never brought up, at the same moment as another agent's connect and confirm there, can end the block that agent just got.

## See also
[[facility_manager]] · [[core]] · [[connect]] · [[elsewhere]] · [[The MCP tools]] · [[Session continuity]] · [[Cost control]]
