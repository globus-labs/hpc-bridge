# The steward beside your work

Each billed job and compute block hpc-bridge starts also runs a **steward**: a small process beside your work that
tells hpc-bridge first-hand that the work started, that it is still running, and how it ended. With **node telemetry**
it also reports, about once a minute, how your job is using its CPUs, memory and GPUs. hpc-bridge uses the reports to
answer more precisely (which node a job runs on, its exit code, a walltime or a cancel) and to draw a node-health page
on your own machine (`hpc-bridge dashboard`). Both are on by default, and each turns off with one setting
([below](#turning-it-off)).

## One optional consent, asked once

The steward reports through the hosted **Academy exchange** (`exchange.academy-agents.org`), which needs your
permission. That permission is **optional, and separate from hpc-bridge's own Globus login**: the login asks only what
hpc-bridge itself needs (Globus Compute and Auth), and it is complete without it.

hpc-bridge asks for it the first time a steward is about to start (your first billed job or compute block in a
session): Globus opens **one consent page, for the Academy exchange**, in your browser (or, in a remote session, the
agent gives you a link and Globus shows a code to paste back). Your work does not wait for it: that first job or block
simply runs without a steward.

- **Approve it** and stewards are on: the jobs and blocks started after that get one where their facility and size
  allow ([below](#what-runs-on-the-node)), with no restart. Later sessions do not ask again. If you approved it under
  an earlier release, nothing changes and nothing is asked.
- **Decline it, or ignore it**, and nothing else changes: your login stays as it was, and hpc-bridge works as before,
  without stewards, for the rest of that session. It is asked once per session, never again within it.
- **Changed your mind?** Ask the agent to turn stewards on: it calls `authenticate(stewards=True)`, which shows the
  same consent page again. To never be asked, set `HPC_BRIDGE_STEWARDS=0` ([below](#turning-it-off)).

The consent is a sign-in of its own, as the same Globus identity as your login, and its tokens are kept apart from
your login's: giving it or declining it never touches the login hpc-bridge works with. If it stops working later
(revoked at app.globus.org, or unused for months), the next job or block that would have a steward asks for it once
more.

That permission stays on your machine. What reaches the facility is one access token for the exchange alone, good for
48 hours, in a file only you can read (mode 600) in your home directory there. hpc-bridge writes a fresh one while your
work runs; should one lapse, the steward goes quiet and your work carries on. That file never holds your Globus Compute
login or any other credential.

## What runs on the node

- **One steward process, about 80 MB of memory,** started by the job's or block's own script beside your work. It is
  not one of your tasks and has no allocation of its own. Your jobs on the same node share one process; a block has its
  own. A block with less than 4 GB of memory gets none. The free login shape never has one.
- It ends when its job ends, at the latest at the walltime. It never starts, holds or extends a job or a block.
- It has no shell and runs nothing of yours. hpc-bridge can ask it three things: its status, to send its job a
  checkpoint signal, and to cancel its own job (what a stop already does through the scheduler).

## What it sends

The steward sends to the Academy exchange, into mailboxes there that belong to your Globus identity. Messages stay in
those mailboxes until hpc-bridge on your machine reads them (it takes them off as it reads) or closes the mailbox once
the job has ended.

- **On every message**, events and samples alike: its format version and kind, the steward's own id (a random UUID), a
  sequence number, the time, hpc-bridge's label for the job or block, the scheduler (Slurm or PBS), the job id the
  scheduler gave it (and its array task), and the node's hostname.
- **Its events:** `started` (with the job's end time and the steward's start-up times), a `heartbeat` every 30 seconds,
  `exit` (the exit code of your work) and `ending` (why it is ending: `end`, `walltime`, `signal` or `script_exited`,
  with the signal and when it came). Its answers to hpc-bridge's status calls carry the same facts: how long it has run
  and has left, the exit code, the reason it is ending.
- **With node telemetry, about once a minute,** a `sample` of numbers only (about 0.5 KB, plus about 50 bytes a GPU).
  In the words the node-health page and `hpc-bridge dashboard --help` use:

> Each steward samples once a minute: its job's CPU use, CPUs, memory use, memory limit and OOM kills (its cgroup);
> the node's CPU count and memory size; and the utilisation and memory of the job's own GPUs, never another job's
> (none where the scheduler does not name them). The node's own CPU, load and memory use go only where the job's
> cgroup cannot be read. Numbers only: no path, user name, process name or command.

  Field by field:

| Field | What |
|---|---|
| `job_cpu_used`, `job_cpus` | the CPU cores your job kept busy since the last sample; the cores it has |
| `job_mem_mb`, `job_mem_limit_mb` | your job's memory in use; its limit |
| `job_oom_kills` | how many times the job's memory limit killed a process (out-of-memory kills) |
| `gpus` | for each of your job's own GPUs (at most 16): `util` (utilisation, %), `mem` and `total` (memory used and total, MB); `null`, with `gpu` in `unknown`, where the scheduler does not name the job's GPUs (so another job's are never sent) |
| `ncpu`, `mem_total_mb` | the node's size: how many CPUs and how much memory it has |
| `node_cpu_pct`, `load1`, `mem_used_mb` | the whole node's CPU use (%), 1-minute load average and memory in use: sent only when your job's own figures cannot be read, and then `unknown` lists `cgroup` (on a shared node they include other users' work) |
| `unknown` | which parts could not be read: `node`, `cgroup`, `gpu`, `sample` |
| `period_s` | how often it samples, in seconds |

**This is new:** with telemetry on, the exchange carries a per-minute record of how each of your jobs used its CPUs,
memory and GPUs, linked there to your Globus identity. hpc-bridge reads it into its own state on your machine to draw
the node-health page.

**What is never sent:** no file contents, no command output, no credentials. No file path, user name, command line or
environment variable is ever sent either.

## Facilities with no outbound network

Some facilities' compute nodes cannot reach the internet. Where the registry knows it, hpc-bridge starts no steward
there. Where it does not know, the steward tries, cannot connect and gives up, and your work runs exactly as it would
have without it. Either way the job, its scheduler and what it costs are unaffected: hpc-bridge reads the scheduler
whether or not a steward reports. A facility that would rather have none can ask for its registry entry to say so
(`node_exchange: none`; [Adding a facility](../adding-a-facility.md)).

## Turning it off

| Setting | Effect |
|---|---|
| `HPC_BRIDGE_STEWARDS=0` | no stewards, so no node telemetry either; the consent for the exchange is never asked |
| `HPC_BRIDGE_TELEMETRY=0` | stewards still run and report their events; no node samples |

`false`, `no` and `off` work as well as `0`. Set it where every hpc-bridge server you run starts — the `env` block of
Claude Code's `settings.json`, or your other MCP host's settings for the server ([Other MCP hosts](other-hosts.md));
each session runs a server of its own — and restart them: hpc-bridge reads both when it starts. A server still running
with them on keeps going as it was.

A change applies to jobs and blocks started after that; stewards already running keep reporting their events until
their jobs end. For the samples, in the words the node-health page and `hpc-bridge dashboard --help` use:

> Node telemetry is on by default, with the stewards it rides. To turn node telemetry off, set HPC_BRIDGE_TELEMETRY=0
> in the environment of every hpc-bridge server you run (each MCP server's) and restart them; HPC_BRIDGE_STEWARDS=0
> turns it off with the stewards it rides. A server with it off keeps no sample (one still on, bound to the same
> endpoint, would). Stewards already running on compute nodes stop sampling within a minute of the next install on
> their facility, which rewrites its counterpart.json without the sampling period (an SSH route's next steward
> placement, or a facility endpoint's next session block that carries a steward), else when their jobs end; what they
> send meanwhile is never kept by a server with it off. Samples already kept expire after 7 days.

With stewards off, hpc-bridge still closes the mailboxes an earlier session's stewards left once their jobs have
ended; it reads no steward and sends nothing else.
