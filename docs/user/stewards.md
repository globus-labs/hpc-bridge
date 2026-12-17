# The steward beside your work

Each billed job and compute block hpc-bridge starts also runs a **steward**: a small process beside your work that
tells hpc-bridge first-hand that the work started, that it is still running, and how it ended. With **node telemetry**
it also reports, about once a minute, how your job is using its CPUs, memory and GPUs. hpc-bridge uses the reports to
answer more precisely (which node a job runs on, its exit code, a walltime or a cancel) and to draw a node-health page
on your own machine (`hpc-bridge dashboard`). Both are on by default, and each turns off with one setting
([below](#turning-it-off)).

## One extra consent at your next login

The steward reports through the hosted **Academy exchange** (`exchange.academy-agents.org`), so hpc-bridge's Globus
login also asks for permission to use it. If you logged in before this release, your next connect after you upgrade
asks you to log in once more: the browser opens on Globus as before, with **one extra consent page, for the Academy
exchange**. Approve it and you are done; later sessions do not ask again. A new user sees that page as part of the
first login.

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

The steward sends to the Academy exchange, into mailboxes there that belong to your Globus identity, where they wait
until hpc-bridge on your machine reads them.

- **On every message**, events and samples alike: its format version and kind, the steward's own id (a random UUID), a
  sequence number, the time, hpc-bridge's label for the job or block, the scheduler (Slurm or PBS), the job id the
  scheduler gave it (and its array task), and the node's hostname.
- **Its events:** `started` (with the job's end time and the steward's start-up times), a `heartbeat` every 30 seconds,
  `exit` (the exit code of your work) and `ending` (why it is ending: `end`, `walltime`, `signal` or `script_exited`,
  with the signal and when it came). Its answers to hpc-bridge's status calls carry the same facts: how long it has run
  and has left, the exit code, the reason it is ending.
- **With node telemetry, about once a minute,** a `sample` of numbers only (about 480 bytes):

| Field | What |
|---|---|
| `job_cpu_used`, `job_cpus` | the CPU cores your job kept busy since the last sample; the cores it has |
| `job_mem_mb`, `job_mem_limit_mb` | your job's memory in use; its limit |
| `job_oom_kills` | how many times the job's memory limit killed a process (out-of-memory kills) |
| `gpus` | for each GPU the job can see (at most 16): `util` (utilisation, %), `mem` and `total` (memory used and total, MB) |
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
| `HPC_BRIDGE_STEWARDS=0` | no stewards, so no node telemetry either; the login asks no consent for the exchange |
| `HPC_BRIDGE_TELEMETRY=0` | stewards still run and report their events; no node samples |

`false`, `no` and `off` work as well as `0`. Set it in the `env` block of Claude Code's `settings.json` (or your other
MCP host's settings for the server, [Other MCP hosts](other-hosts.md)) and restart the session: hpc-bridge reads both
when it starts. A change applies to jobs and blocks started after that. Stewards already running keep reporting until
their jobs end; with telemetry turned off they stop sampling within a minute of hpc-bridge's next job or block on that
facility (it rewrites the facility's steward settings), and hpc-bridge keeps no sample they send meanwhile. Samples
already kept on your machine expire after 7 days. `hpc-bridge dashboard --help` and the page itself say the same.
