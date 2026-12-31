# node_job.py

> [!abstract] Role
> One scheduler job that runs the node program ([[counterpart]]): its script, its submit, hearing that it started, and the calls on it. For a caller that has a ledger row, a holder's name, a size and a mailbox; it knows neither the campaign pool nor the session driver. The lines of the script below the scheduler directives are here too, and [[swarm_sched]] writes a swarm's jobs with them too.

## How it works

- **What it is given** (`NodeJob`): the row `job_id`, reserved in the ledger by the caller; `holder`, whose it is (the program's `--swarm`, repeated in its events and its `status`); a [[sched_jobs]] `Spec` (size, queue, account, walltime); the mailbox; when it ends at the latest; and how it runs: `idle_s`, `min_life_s`, `lead_only`, `whole_node`, `results_in_scratch`, `setup`. A swarm's jobs say more: `dead_man_s` (a lease its owner renews), `slices_per_node` and `gpus_per_slice` (each node cut into shares, [[counterpart]]), `scheduler` and `request` (the one the user confirmed, and its lines, used word for word) and `comment`. What could not go into a script is refused (ValueError) as it is made.
- **What must be there first**: the program, its credential and the mailbox — [[stewards]] `make_ready`.
- **The script** (`script`): the `request` lines where given, else the directives of any Jobs-mode job of that size ([[sched_jobs]] `job_header`), then `body`: the job's hosts in order, `job.env` (its scheduler variables for the commands on every node), one node program per other host (`launch_line`), and the lead's in the foreground — when it exits, the job ends.
  - **When the job began** (`--t0`, 2026-12-27): the script notes the time on its first line, before the facility's `setup`, and passes it to every node's program for its start-up timings ([[counterpart]] `Node.timings`). A program of an earlier build has no `--t0` and would refuse to start, and by the time a queued job starts another hpc-bridge may have installed one on the home. So the script first looks for `T0_MARK`, a line of this build's `parse_args`, in the `counterpart.py` it is about to run, and passes nothing where it is missing.
  - **Its lease is its walltime** (`--dead-man-s`) unless `dead_man_s` says otherwise. Nothing renews it: a job whose server is gone finishes what it runs and writes its results. Idleness (`idle_s`), the deadline and the walltime end it.
  - **`whole_node`** (`is_whole`): what the caller says, else what the directives ask for (`--exclusive`, `place=excl`). A partition may give whole nodes to a job that asks for less, and no directive says so.
  - **`idle_s` in a job of several nodes needs `lead_only`** (`check_idle`): the lead sees its own node's commands only.
  - **`min_life_s`** (`--min-life-s`, 2026-12-28): idleness does not end the job before it is this old ([[pool_terms]]: a campaign's block, for its queue's minimum charge). Only where it is longer than `idle_s`, else the script has no line for it. The command line says `--idle-s` with the longer of the two, all an earlier build's program knows; the script then looks for `MIN_LIFE_MARK` in the `counterpart.py` it is about to run, as for `--t0`, and only there adds the real `--idle-s` and `--min-life-s` (the last `--idle-s` counts). So an earlier program keeps the block idle too long, never too short.
  - **`setup`** (the facility's `block_setup`, [[facility-base]]): shell text the job's own shell runs first, with `eval`, so commands inherit what it exports, `export -f` functions too. What fails in it or does not parse is said in the job's log, and the job goes on; an `exit` in it ends the job, as it ends an endpoint's block. A PYTHONHOME or PYTHONPATH it sets is for the commands: the program's interpreter runs with `-E`. An `LD_LIBRARY_PATH` reaches both. The other nodes of a job that are reached over ssh do not have it. With no `setup` the script has no line for one, so a swarm's is unchanged.
- **The submit** (`submit`): [[sched_jobs]] `submit_reserved`, the path a Jobs-mode job takes, and its answer (`JobSubmit`); a caller's `stands` is handed on, to be asked right before the submit is sent. A script that cannot be written gives the whole reservation back (`Ledger.drop_reservation`): what the yes added to the cap too, and a block budget opened for it closes.

| `fate` | What happened | The row |
|---|---|---|
| `submitted` | the scheduler gave a job id (`native`) | `queued`, with its id at once |
| `refused` | the scheduler said no, in its words (`why`) | `refused`: it holds nothing |
| `unknown` | no receipt, or an error that leaves it open whether there is a job | `submit_unknown`: it keeps its reservation and is never sent again. The next reading finds the job by its name `hpcb-<job id>`, or proves that there is none, and then the row is `refused`; where the scheduler's history is too short to prove it, the row is `ended` at its worst case ([[sched_channel]] "A job's submit") |
| `not_sent` | nothing reached the scheduler (`cause`: the login channel busy or silent, the endpoint changed, a stop came first, the script refused) | `refused`: it holds nothing |

- **Hearing that it started**, two ways:
  - `hear`: the events waiting in the mailbox. Each `started` of this job goes to `keep`, which must have it in the ledger when it returns: a read takes the event off the exchange. For the same reason it keeps the nodes' samples itself, however the read ended ([[telemetry]] on, else none), as those of the job the event names (`record`); and what a node advertises ([[services]] `take`), whether telemetry is on or not.
  - `read_box`: the same mailbox once the lead is known, once a minute for the telemetry pass ([[telemetry]] `read_once`). It says how the read went, in [[stewards]] `read_how`'s words, and sets the row's `box_read_at`: silence counts only after a read that succeeded. A lead's `started` still waiting there (the caller had it from `look`) goes on the row as `heard_at`, which [[counterpart_pool]] judges the block by.
  - `look_nodes`: the job's directory, over the login shape, when the exchange is silent — for each node, `counterparts/node<i>.json` (the same words; with `ended` once the job gave its allocation back for want of work), or its `refused.<host>.<i>.json` ([[node_install]] `refusal`). A swarm passes its own way to the login shape, and the endpoint that goes through: a refusal has the next install there run again. `look` is the lead alone.
- **The calls** (`run`, `poll`, `status`, `end`): the program's actions with typed answers.
- **A signal to a command's processes** (`signal`): TERM, KILL, or CONT to count what is left of it.
  - A `run` nobody answered is asked again once with the same `request`: a node that has it answers the ticket it gave. The caller may ask it again later the same way.
  - `Declined` is the program's own no: nothing was started. The one exception is `maybe_ran`: the first ask was lost and the job is now stopping.
- **A command's whole output** (`output`): what the answer carries, else the file the `run` had it written to, checked ([[node_install]] `read_result`).
- **A long command** (`stage`): over `INLINE_BYTES` (256 KiB as the exchange carries it, JSON in JSON in JSON; its server takes 1 MiB) it is first written to `<job directory>/commands/<name>.sh` (named for its content) by a function task on the login node, and the node sources that file, so its session's shell is kept.

> [!warning] Rules a change must keep
> - **`NoAnswer` proves nothing**: the job may run, and so may the command. Only `Declined`, `Refused`, an `Answer` and the scheduler are verdicts.
> - **`MailboxGone` is the exchange's own word** that the program closed its mailbox (its commands were stopped first). Whether the job ended is the scheduler's to say.
> - **A submit is sent once.** An `unknown` one is looked for, never repeated.
> - **`body` is a swarm's job too.** A new flag is said only where the job is not as every swarm's, so a swarm's script stays what it was.
> - **The script says the facility's way to the exchange** (`HPCB_COUNTERPART_PROXY`: its `node_proxy`, or empty for none), and the program takes that over counterpart.json's ([[counterpart]] `read_config`). That file is the home's, and machines that share a home (ALCF's Polaris, Crux and Sophia) can have different ways out: the last install's won, so a Crux block came up, billed and never answered (live, 2026-12-25, after an install for Sophia, whose entry named no proxy then). A variable and not a flag: an earlier build's program passes over it, and would stop at a flag. No command gets it. The word is [[node_install]]'s `proxy_word`, which every other script that starts the node program uses too. `interface_word` stands beside it: the network interface the entry names, for the node's address.
> - It never imports [[swarm_sched]].

## What it doesn't do
- Reserve, price or close a ledger row, or size a job: the caller and [[governance]] do.
- Write who started to the ledger: `hear` hands each start to its caller, who does.
- Cancel at the scheduler: [[sched_channel]] `_scancel`.
- Start the mailbox's listener again: `exchange_of(app).reconnect(now)` ([[exchange]]) is for a caller whose agents are all silent.

## See also
[[counterpart]] · [[swarm_sched]] · [[sched_jobs]] · [[node_install]] · [[stewards]] · [[exchange]] · [[governance]] · [[counterpart_driver]]
