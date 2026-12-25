# mep_pool.py

> [!abstract] Role
> A campaign's pool on a facility's multi-user endpoint (`MepPool`, a [[pool_backend]]): shaped by what the facility's template renders or fixes, and drain-only unless a steward is in its blocks. The campaign itself (envelope, rows, states) is [[work_queue]]'s.

## What it is

On a facility's multi-user endpoint (Polaris, …) hpc-bridge owns neither the template nor any channel to
the scheduler, so a campaign there is shaped by what the facility's template renders or fixes, and it is drain-only: an
abort is refused by name, a drain answers `draining` for good, and the campaign holds its reservation until its deadline.
Same tool, same pool keys; `gpus` there pins one worker per GPU.

## How it works

- **The gate** (`fit_facility_pool`): it builds the config the pool would send — the facility's compute defaults
  (`warmth._seed_uec`, fitted to its schema), the pool's keys, `init_blocks` 0, `min_blocks` 0, `nodes_per_block` 1 —
  maps it to the wire (`dispatch_uec`), drops every key the template does not render (and hpc-bridge's `compute` and
  `interface` markers), checks it against the schema (as the endpoint does before it renders), then renders the
  template with it as the endpoint would (`template_render.render`) — with hpc-bridge's own
  client runtime (`template_render.client_runtime`, as the endpoint's version passes it), since hpc-bridge submits
  the pool — and reads
  the figures where parsl reads them ([[uep_template]] `read`): `max_blocks`, `min_blocks`, `init_blocks`, `nodes_per_block`
  and `walltime` must come out as the pool needs (else `not_rendered`, naming the template's value and the fix; one
  built from what only the endpoint knows, a template that uses such a name other than to print it (named, with its
  line), a template that does not render for the pool's config, or a template `scheduler_options` that adds a
  directive outside the list a config may carry ([[uep_template]] `template_directive`, on the rendered value, saying
  what the scheduler takes it over; lines the config sent itself are skipped — only registry-curated lines and
  hpc-bridge's own are ever sent, see [[uep_template]] — and lines that move no figure, `--constraint` or `--exclude`, are
  refused too, conservatively): `unbounded`, naming why; a template that does not parse or
  includes another file: `mep`). The gate and the plan
  run in a worker thread (`asyncio.to_thread`): the render is bounded ([[template_render]]) but never on the event
  loop. The idle release is the
  template's, the pool's where it renders `max_idletime`, or the engine's 120 s where it sets none (said in the terms).
  `drain_period` is sent where it renders, and the drain the terms count is the one the template renders (a template
  that fixes its own is refused `not_rendered` where it differs from the pool's); where it does not render, the terms
  say `row_walltime_check` and `room` answers `check_left`, so each chunk
  (`chunk_script(need_left_s=)`) is told to start no row while its block has less than `task_walltime_s` + the wrapper's tail
  + [[row_engine]] `MARGIN_S` left — read in the block as every row's wrapper reads it (`session_shell.REMAINING_SH`) — sending
  the rest back (`HPCB_UNSTARTED <i> walltime <s left> <job>`): that block is recorded (blocks_seen; status names it).
  Only while EVERY block the pool knows of is that near its end (`room`, `learn`, `_held_until`; fix round 2) does the pool send nothing,
  until the first of them ends or idle-releases (min(its time left, max_idletime + `LATE_IDLE_MARGIN_S`)), so it goes
  and new work gets a fresh block; a healthy block keeps getting work. An end that cannot be read starts the row; status
  names such blocks (a row there may be cut at the walltime). Pinning (`gpus`) needs `available_accelerators` and
  `max_workers_per_node` rendered; `workers_per_node` needs `max_workers_per_node`; cores / memory_gb / whole_node only
  where the facility takes them (`takes_size_key`), and only a size the partition can give ([[pool_terms]] `size_refusal`, the
  session's [[resources]] `refusal`: a slice of a whole-node partition, more than a node has — the SSH plan asks it
  too, where `gpus` is a size (review round 1); the Anvil field report of 2026-12-09, where `cores: 8` on `wholenode` had
  been accepted and the 8 dropped at the wire). A whole node sends the node's cores as `cores_per_node` ([[facility-mep]] `_wire`). The schema bounds every
  value (`schema`); a missing account is `needs_account`.
- **The pool token (`hpcb_pool`)** (spike S3a): the service keys a user endpoint on the config it is sent, so the pool
  token rides as an unrendered key on an open schema (Polaris), or at the start of `worker_init` (`true hpcb_pool=<n>;
  <the facility's own>`) on a strict one; with neither, refused.
- **The terms** (`plan`): the one rate rule ([[resources]] `rate_of`); where it knows none (a whole node whose
  cores are not known), node-hours (the envelope in the same unit); `gpus` checked against the node's GPUs where the registry knows them (more, or any on a queue with none:
  refused by name; fewer on a whole node: the node's real count said); `binds` without the SSH-only sentence; [[pool_terms]] `worst_case(…, after=2)`: no `--deadline` reaches a facility's blocks; the basis says the idle release is the
  usual end and the walltime the sure one ([[uep_template]] `skipped_end`: S6's relaunched block was held past `max_idletime` to
  its user endpoint's exit). What else the user runs cannot be read there, so the cap covers this campaign alone and the
  yes opens it. The ask carries `user_endpoint_config`: the template keys it would send. `workers_per_node` is what
  parsl runs ([[uep_template]] `workers_of`: the rendered max_workers_per_node, at most one per CPU its worker gets — the
  field report's block ran 1 where the terms had said the template's 128), and `usable_cpus` the CPUs a row's
  processes can use where the template sets them (`uep_template.usable_cpus`); below the block's cores, the basis says so
  (`_usable_words`).
- **The basis's usable CPUs** (`_usable_words`) follow the session's rule ([[notices]] `_usable_cpus_sentence`): said
  for a whole node whose worker gets fewer than its cores, or a block the template sizes that may be a whole node;
  not for a slice, nor a size the pool asked where the partition decides — `cores`, `memory_gb`, or an explicit
  `whole_node: false` (review round 2: that one had been said in the pool's basis and not in the session's terms).
- **The stop, with no steward:** `why_no_end` says nothing here can. `cancel(…, "abort")` is refused by name (`cancel_answer`); `cancel(…, "drain")`
  (`_drained_facility`) pauses admission and answers `draining`, never `down`, with `blocks_left` from the rows' own
  reports (`_left_facility`: each job's latest end is its first row's start + the walltime and the 3 min a facility may bill past it, [[resources]] `bill_bound_s`; the user's own
  qdel/scancel — only once nothing is queued or running, in the campaign's own scheduler's words; a block still
  pending cannot be named) and "draining — reservation held until <deadline>". [[work_queue]] `_refresh_campaign` closes such a campaign at its deadline,
  by the clock (`over_by_clock`), once nothing of it is out. `stop_endpoint` and `teardown_endpoint` there drain every live campaign
  with no question ([[work_queue]] `stop_keep`, `after_stop_drained`, then `stop_answer`, which names them as they are after the pause, with their blocks);
  an envelope's cancel drains them too (`sched_jobs.cancel`), `draining` final there. `at_deadline: "abort"` is refused at the open.
- **Where it is lifted, said (2026-12-08, D4 of [[Facility routes]]).** The terms' `binds` (`plan`) and the
  at_deadline-abort refusal end with [[notices]] `personal_route_pointer`: the facility's personal route, where the
  registry offers one, else the cluster brought as your own. A campaign stays on the endpoint it started on, so
  `cancel_answer`'s abort refusal of a facility pool first says it stays drain-only wherever the session connects
  next, and that a campaign opened on your own endpoint can be aborted; the pointer follows only while that campaign's
  own facility endpoint is bound (`camp["facility"]` is the session's `facility_key`), since it names the bound
  facility (review round 1: following it had left the campaign's block billing, still drain-only; round 2: a polaris
  campaign had been pointed at anvil's route).

## A task out, and what came back

The pool sends its rows itself (no shared base: it is the one pool that is Globus Compute tasks).

- **A task is a chunk** ([[row_engine]] `chunk_script`): one or more rows of one batch, sent through the pool's own runner (`runner_for`): the campaign's OWN endpoint and recorded config, never the bound one's, so a server bound elsewhere never sends a campaign's rows there. A send that raises drops the runner.
- **What came back** (`read`, `failure`): the chunk's output says which rows ran, which never started and whether its block was too near its end. A task the service says failed is the endpoint's verdict on the whole task. A failure of the SDK's own result channel ([[globus_tasks]] `client_side`) is no answer: the chunk keeps its slot, the old runner is set aside until nothing is out, and the result is read from the service.
- **A send may leave later** (`SEND_GRACE_S`, 60 s): the SDK's own thread submits after `send` returned, so an abort settles nothing until that long after the last one.
- **A chunk with no future here** (`recover`): asked for by its task id, then in the campaign's task groups. With no group on the record there is nowhere to look, and nothing is decided.

## Its stewards

- **A facility pool's steward** (step 5, stewards on): `prepare` fits the pool, then `_place_steward` — `stewards.prepare_pool(…, facility=True)` (`installing` unless this process's last lay-down on that facility home covers the pool's walltime and an hour: a pool sends no task of its own, as an extra task beside its rows could make its user endpoint start one more block), then `fit_facility_pool(…, steward=key)` again (the key in the runtime config, turned into the first line of worker_init by the facility's `dispatch_uec`), kept only where `stewards.adds_only_the_steward` holds — else the pool's config as it was and `not_rendered`, its mailbox discarded.
- **Its end, through stewards** (`end`, `listing`; [[stewards]]): with stewards on and one placed in its blocks (its mailbox open: `_steward_placed`), `why_no_end` says it can, and the pool is read and ended through them. `end` only once the campaign is drained (no row holds a slot; the last send and the abort `SEND_GRACE_S` old — a queued or in-flight task makes a replacement block, A4), then `end()` to its stewards heard start with no `exit`/`ending`, at most once each; `listing` reads the mailbox (`ok`: the read), `jobs` its block jobs not ended first-hand (stewards up, and `blocks_seen` jobs with no steward), and it is never `quiet` (`unproven`: there is no manager's log to read here), so [[work_queue]] `_abort_step` never settles `down` on it: silence or the stewards alone never close a campaign. So, with a steward, an abort is not refused by name (step 5): `cancel_campaign(…, "abort")` there answers through `cancel_answer` and `_aborted_facility`: `draining` for good, each block a steward's `end()` was accepted for named first-hand ([[notices]] `_steward_ended`; `Ended.cancelled`), the others with the user's own command; a drain stays `_drained_facility`'s. `end` calls each steward once (`stewards._end_calls(…, once=True)`), so the campaign's loop asking again costs nothing. An aborting facility pool with a steward closes at its deadline by the clock (`over_by_clock`, [[work_queue]] `_refresh_campaign`), as a drained one does.

> [!warning] Rules a change must keep
> - **It is never `down`** (`own_jobs` False). Silence, or the stewards alone, never close a campaign: `listing` is never `quiet`.
> - **`end()` only once drained** (no row holds a slot, the last send and the abort `SEND_GRACE_S` old): a queued or running task makes a replacement block (A4).
> - **A campaign's rows go only to its own endpoint and config, and a steward's words settle nothing**: they go to the steward table, never to a campaign, batch or row record.
> - **It does not import** the queue or [[backends]]; what the pools share is in [[pool_terms]] and [[pool_backend]]. Only [[backends]] imports it.

## What it doesn't do
- Write anything in a block's file system: `stop_rows` answers why not, so a cancelled batch's rows run to their end.
- The live proof of the facility cells (`mep_campaign_drain_only`, `mep_campaign_min_blocks_refused`) and of per-GPU
  pinning through hpc-bridge on Polaris (A9 proved `available_accelerators` there with a raw SDK client).

## See also
[[work_queue]] · [[pool_backend]] · [[pool_terms]] · [[globus_tasks]] · [[counterpart_pool]] · [[backends]] · [[uep_template]] · [[template_render]] · [[facility-mep]] · [[stewards]] · [[MEP & templated endpoints]] · [[Facility routes]]
