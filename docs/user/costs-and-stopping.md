# Costs and stopping

## Nothing is billed without your say-so

Connecting, listing facilities, and logging in are free. Discovery on an SSH-bootstrap facility runs
on a free login-node worker. What costs allocation is a compute block (a batch's rows run on one too) and a job.
Before the first block on a facility, the agent asks you one question, only for what you have not said: which
allocation account to charge, where one is needed (when the registry knows where you find yours, the
agent passes that on), and whether the partition and the size are fine. The question names the partition and the
account, where each came from (the registry's default, your own choice, a preset), the block's size, the number of
nodes and the walltime, and your yes is the confirmation. If you named the partition and the account
yourself, or said "the defaults", the agent states them back in one line and starts. An account or
partition set with `HPC_BRIDGE_ACCOUNT` or `HPC_BRIDGE_PARTITION` counts as named, and the agent says
it is the preset; an account it remembers from an earlier session is only suggested, never used
without asking. Jobs have a budget of their own, approved once: see [Jobs and their budget](#jobs-and-their-budget).

Changing the partition, the account, the size or the walltime later means a new block, so it asks again, and the
switch does not by itself end the old block at once. On your own endpoint over SSH, hpc-bridge cancels the old job once
its node says nothing runs there, and until then names and counts it. On a facility-run endpoint nothing can cancel it: the agent gives you its job id, when
hpc-bridge knows it, and the command that ends it. The partition, account, size and walltime you chose are kept for
the session, after a stop too. On a facility-run, compute-only endpoint there is no free tier at all, so the question
comes at the first command.

## What a block is

On your own endpoint (the SSH bootstrap), a compute block is an ordinary batch job that hpc-bridge submits for you.
`squeue` or `qstat` shows it as `hpcb-job-…`, and you can cancel it there as you would any job. Its node takes your
commands through the Academy exchange, a hosted message service, so compute there needs your consent to that exchange
(asked in your browser the first time; [The Globus login](login.md)) and compute nodes that can reach it. A campaign's
blocks are jobs of the same kind. The first block on a facility also installs a small program of hpc-bridge's in your
home there, which can add a minute or two. On a facility-run endpoint, the block is started by the facility's endpoint.

## What a block costs

A block is a scheduler job sized to the work, held for as long as you are active plus the facility's idle timeout
(the agent quotes it when the facility publishes it, and says so when it does not). Its walltime is the facility's
default unless you ask for another (as `HH:MM:SS`, within the queue's limit: the scheduler refuses a longer one; a
facility-run endpoint whose template fixes the walltime refuses the request). The most a block can bill counts its
walltime and 3 minutes more: a facility may bill a job past its walltime (ALCF bills a job from its start to its end),
so every worst case hpc-bridge states or holds against a budget — a block's, a job's, a campaign's, a swarm's — adds
those 3 minutes to each job, at every facility. What a job has used is read as it ran, with nothing added.

- **On a partition that shares nodes** (billed per core), the spend question proposes a slice of one node: 8 cores,
  never more than half a node or a per-job cap allows, with the partition's default memory per core. Confirm it, or
  ask for the cores, memory or GPUs the work needs, or a whole node.
- **On a partition that hands out only whole nodes,** a block is a whole node, and bills every core of it.
- **Several nodes** (not offered on a facility-run endpoint) are one shell on the first node: work reaches the
  others through `srun` or `mpiexec`, and nodes the work does not use still bill.
- **A batch with no block yet** gets one derived from its rows: see [Batches](batches-jobs-envs.md#batches).

Where the partition's billing weights are known, the terms carry the most the block can cost, for example "at most
4 SU: 8 cores × 0.5 h".

**Memory beyond the cores' share.** A Slurm partition can cap the memory each core may hold (`MaxMemPerCPU`), and
then gives, and bills, a block that asks for more memory than its cores' share the extra cores that memory needs.
Where hpc-bridge knows the cap, the block asks for those cores itself and the terms say so, for example "15.5 GB
needs 9 cores' memory share on partition 'shared' (1896 MB each): 9 cores are billed, and the block asks for 9, not
8". Where it does not know the cap, it guesses nothing, and the terms say the scheduler may give, and bill, more cores
than asked. On PBS, it raises the cores only where the registry's entry for the facility states the share.

The agent reports what the session has spent so far, with its unit: your blocks, and any jobs, campaigns and swarms you
confirmed in it. The unit is the one the terms named: your allocation's own (GPU-hours, SU) where hpc-bridge knows it,
else the scheduler's billing units, else node-hours. A node-hour is not your allocation's unit on most Slurm sites,
where a service unit is often a core-hour. While a block runs, the figure is the larger of the scheduler's own reading
and hpc-bridge's clock; after it ends, the scheduler's, where hpc-bridge can read it. Amounts in two units are given
apart, never added. A cancelled job that the scheduler's accounting does not list yet is counted at its worst case until
it does, and a reading made while it was still queued says nothing about what it billed afterwards.

Where the rate is not known, set `HPC_BRIDGE_CHARGE_FACTOR` to your allocation's service-unit rate per node-hour, and the
figure is node-hours × that rate. The rate is for one facility: once the session has spent on a second one, each amount
is in its own unit again. Set it to `0` for a machine that does not meter its blocks. A block that has been seen up never
reads zero otherwise. A zero means no block of yours has been seen up yet, but one still starting may already be
billing. The figure covers the whole session: connecting to another facility, or tearing an endpoint down, keeps what
earlier blocks billed.

## Warm between commands

The block stays warm between commands, so a sequence of short commands costs one block, not many.
Your working directory and environment persist between commands on the same block.

## Long-running work

A command that takes longer than about two minutes comes back as a running task with a handle, and
the agent polls it for you. This is the right way to run long work: a running task keeps the block
busy, so the idle timeout never reclaims it under you. Do not ask for work to be backgrounded with
`nohup` or `&`: hpc-bridge cannot poll a detached process. On a facility-run endpoint it does not keep the block alive, so
the block can be released while it is still running; on your own endpoint it keeps the block's job running, and billing,
with nothing to show for it. A command is reported as lost only when the block it ran on is gone.

A task cannot outlive its block (the block's walltime is 30 minutes on Expanse by default, 15 on Anvil's facility
endpoint). Each task's limit is the block's walltime less 20 seconds, counted from when the task starts. A task that
reaches it is killed with exit code 124 (137 if it ignores the polite stop) and you get the output it produced up to
then. A task started later in the block reaches the block's end first: the scheduler ends it with the block, and its
output may not come back. hpc-bridge does not resubmit either. For work longer than a block, ask for a longer block,
have it checkpoint and resume on the next block, or ask the agent to run it as a [job](batches-jobs-envs.md#jobs),
which has its own walltime and outlives the session.

## Jobs and their budget

A job the agent submits for you costs allocation like a block, and runs under a budget you approve once. The first
job proposes it, with nothing submitted yet: the job's worst case (every array task × its size × its walltime and 3
minutes, never below the queue's minimum charge), a cap in the facility's billing units, and a deadline (24 hours
unless you say otherwise, at most 7 days). Jobs of yours already in the queue that hpc-bridge did not start count against the cap
and are named, so you can leave out one that isn't yours to count. Inside the budget, a job that fits starts at once;
one that does not asks again, and the agent never splits or shrinks work to slip under it.

hpc-bridge reads what its jobs have used from the scheduler's accounting (`sacct` on Slurm, `qstat` on PBS), and
counts what a running job may still use (its remaining walltime, and 3 minutes) as held. Every Slurm job carries the deadline
(`--deadline`), so none runs past it; on PBS the deadline is the server's to enforce. At the deadline the budget
admits nothing more and, by default, lets what is still running finish (it *drains*). Ask for it to *abort* instead
and hpc-bridge cancels what is still running the first time it looks at the budget after the deadline: the next
request, from any session, that reads it. Nothing watches the clock in between. With no session running, nothing is
cancelled until you ask the agent something, and a job you submitted by hand with a time limit of its own runs on to
that limit. (A campaign's pool is ended by its own server while that server runs.) The budget binds only what
hpc-bridge starts, and a new session asks for it again, naming what is left.

A job of yours that hpc-bridge did not start counts against the budget. If one bills in another unit than the budget
(node-hours against billing units, on a site that has both), nothing more is admitted while it can bill, because the
two are never added together or converted. Wait for it to end, cancel it, or tell the agent it is not one to count,
and the agent excludes it with your yes.

A job you submit by hand (`sbatch`, `qsub`) bills too. While a budget is open, hpc-bridge asks first, runs your
command as you wrote it, and adopts the jobs it started into the budget. With no budget open, the agent asks before
it submits one, and hpc-bridge does not track it unless you ask the agent to adopt it.

> **Edge case: a job of yours with no time limit.** hpc-bridge runs a hand `sbatch` or `qsub` exactly as you wrote
> it and adds no limit to it. A job with no time limit of its own is rare: on Slurm, a job without `--time` gets its
> partition's default limit and the partition's maximum always applies, so it takes a partition set to `UNLIMITED`
> with no QOS cap; on PBS, a queue with no default walltime. Under a budget that drains at its deadline (the
> default), nothing ends such a job, and it keeps billing past the deadline. hpc-bridge says so when it adopts the
> job, keeps counting what it bills, and never calls that figure a bound. A budget set to abort at its deadline ends
> it the first time hpc-bridge looks at the budget after the deadline, which takes a request from some session; until
> then it keeps billing. To bound it yourself, give it a time limit or cancel it. On Slurm, `scontrol update JobId=<id>
> TimeLimit=<time>`: you may lower your own job's limit, even while it runs, and only an administrator can raise
> it. On PBS, `qalter -l walltime=<time> <id>`, where your site allows it.

Jobs need a facility hpc-bridge reaches over SSH. A facility-run endpoint gives it no way to check on or cancel a
job, so the agent refuses to submit one there: run the work as a [batch](batches-jobs-envs.md#batches) on one block
instead.

## Stopping

"Stop" means stop spending, not tear everything down.

A session can be connected to several facilities at once. A stop is for one of them, and its answer names what the
session still has up on the others, so ask the agent to stop each one.

- **SSH-bootstrap facility:** the agent cancels the block's job (`scancel` or `qdel`) and says it is stopped only once
  the scheduler no longer lists it. Until then it says `draining`, with what is left and, where it matters, the commands
  you can run yourself. A block another session of yours is still using is named and left alone, and a teardown is
  refused while there is one (below). Your personal endpoint on the login node stays online, costing nothing (a `globus-compute-endpoint` process in
  your home directory there), so the next session reconnects with no SSH. It runs only your login-node commands. Ask for
  a teardown only if you want it removed entirely, for instance because your facility forbids persistent processes on
  login nodes.
- **Facility-run endpoint:** hpc-bridge has no cancel channel into the facility's block, so a stop
  issues no cancel. No more work is sent, and the block keeps billing until the facility's idle
  timeout reclaims it (about ten minutes on `globus-labs`) or its walltime ends. The stop says so
  first, then names the block's scheduler job, the latest time it can bill until, and the command
  that ends it now, which you run on the facility yourself: `scancel <id>` (or `qdel <id>` on a PBS
  facility), and `squeue -j <id>` to check on it. When the id is unknown, `squeue -u` lists your jobs
  there. Globus Compute names its blocks `parsl.GlobusComputeEngine-…` (squeue shows `parsl.Gl`), but so
  is every other Globus Compute block on an account the facility maps several people to, so check the
  start time and partition before cancelling one.
  The agent should relay those, report `draining` as
  the final state, and not keep polling for "down". It should not check from here after the stop
  either: hpc-bridge cannot see the facility's queue, and a command sent then could keep the block
  alive or start a new one. Leaving the endpoint (a teardown here only detaches) leaves the block
  billing the same way and says the same. The session spend counts the block up to that latest time,
  an upper bound. If you use the block again after the stop, it counts from that new confirmation, so
  that stretch can count twice; a later stop never counts the same tail again. A block an earlier stop
  left is still in the session spend, counted to the end named then, and a block a still-queued check
  starts is not counted.
- **Jobs:** while jobs hpc-bridge started can still bill, a stop asks first and names each one, with nothing
  cancelled yet. *Cancel* ends them too and closes their budget; the stop says `down` only once the scheduler lists
  none of them. *Keep* releases only the blocks and leaves the jobs running under their budget and deadline; the
  stop's `draining` then names them and how to end them. Either way, nothing new is admitted after a stop: the next
  job asks for a new budget.
- **Batches:** a stop is refused while a batch's rows are running on the block. Ask the agent to abort the batch, or
  let its rows finish, then stop.

A stop is refused while a command of yours is still running on the block, because it would cut that command off (your
own endpoint) or could not end it (a facility-run one). Interrupting a long command (Esc in Claude Code) ends it on your
own endpoint, and leaves the block; on a facility-run endpoint it cancels only the agent's call, and the command keeps
running as a task until it ends or the agent polls it to completion. On your own endpoint a teardown abandons it. On a
facility-run endpoint nothing can end it early, and the stop waits for it unless it has had no result long after its
time limit. It is then presumed lost and abandoned.

An endpoint you run yourself (`HPC_BRIDGE_ENDPOINT_ID`) behaves like a facility-run one: a stop says `draining`, and a
teardown only disconnects from it.

## A block an earlier session left

Each new chat usually starts a fresh hpc-bridge server, but a block the last session confirmed can still be running.
hpc-bridge records every billed block before it asks the scheduler for it, and a later session checks those records
against the scheduler before it starts anything:

- **The connect names it:** its job, in the scheduler's own words (running, or pending and why), its terms, and
  when it will end on its own.
- **A yes on the same terms reuses it,** with no second block. Any other yes first asks, naming it, and starts
  nothing.
- **A stop reaches it even with nothing connected.** On an SSH-bootstrap facility the stop cancels it and says
  `down` only once that is confirmed; otherwise it says `draining` and gives you the job id and the command that
  ends it.

Only blocks started from this machine by a session that is gone are reused, or released by a stop; a block another
session is still using, or another machine started, is named and left alone. A **teardown** of your own endpoint is
refused while another running session has a block there, because once the endpoint is gone hpc-bridge cannot end that
block any more. The answer names its job, and nothing is cancelled or changed: ask for a stop in that session first,
then for the teardown again. If you can't get to that session, cancel the job yourself with the command shown.

A block that an **older version of hpc-bridge** started on your own endpoint is named too, but never cancelled or
reused: cancel it yourself with the command shown. It
normally ends with its endpoint too, but hpc-bridge cannot confirm that after a teardown: check with the command. On a
facility-run endpoint the earlier block is named but can't be checked or cancelled, like any block there.

## If you walk away

Idle blocks release themselves after the facility's timeout. A session that ends without a stop
therefore costs at most that timeout on top of what you used (on your own endpoint the block's job ends itself after the
same idle time, once nothing runs on it). Quitting Claude Code does not cancel
a block; ask for a stop first if you want it released now. Jobs run on until they finish, reach their walltime or
reach their budget's deadline; ending a session does not cancel them.
