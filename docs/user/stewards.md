# The steward beside your work

Each billed job hpc-bridge starts, and each compute block on a facility's own endpoint, also runs a **steward**: a small process beside your work that
tells hpc-bridge first-hand that the work started, that it is still running, and how it ended. With **node telemetry**
it also reports, about once a minute, how your job is using its CPUs, memory and GPUs. hpc-bridge uses the reports to
answer more precisely (which node a job runs on, its exit code, a walltime or a cancel) and to draw a node-health page
on your own machine (`hpc-bridge dashboard`). Both are on by default, and each turns off with one setting
([below](#turning-it-off)).

On **your own endpoint over SSH**, a compute block or a campaign's block has no separate steward. The block is a batch
job that runs hpc-bridge's node program, which reports the same way and also **carries your commands**: see
[Your own endpoint: the block itself uses the exchange](#your-own-endpoint-the-block-itself-uses-the-exchange).

## One consent, asked once

The steward reports through the hosted **Academy exchange** (`exchange.academy-agents.org`), which needs your
permission. That permission is **separate from hpc-bridge's own Globus login**, which asks only what hpc-bridge itself
needs (Globus Compute and Auth). For stewards it is **optional**; a compute block or a campaign on your own endpoint
[cannot start without it](#your-own-endpoint-the-block-itself-uses-the-exchange).

hpc-bridge asks for it the first time a steward is about to start (your first `submit_job` in a session, or your first
block on a facility-run endpoint): Globus opens **one consent page, for the Academy exchange**, in your browser (or, in
a remote session, the agent gives you a link and Globus shows a code to paste back). Your work does not wait for it:
that first job or block simply runs without a steward.

- **Approve it** and stewards are on: the jobs and blocks started after that get one where their facility and size
  allow ([below](#what-runs-on-the-node)), with no restart. Later sessions do not ask again. If you approved it under
  an earlier release, nothing changes and nothing is asked.
- **Decline it, or ignore it**, and your login stays as it was. On a facility-run endpoint hpc-bridge works as before,
  without stewards, for the rest of that session. It is asked once per session, never again within it.
- **Changed your mind?** Ask the agent to turn stewards on: it calls `authenticate(stewards=True)`, which shows the
  same consent page again. With `HPC_BRIDGE_STEWARDS=0` ([below](#turning-it-off)) it is never asked for stewards.
- **Declining a page asked again** while an earlier consent still works changes nothing: that consent stands, and the
  answer says so.

The consent is a sign-in of its own, as the same Globus identity as your login, and its tokens are kept apart from
your login's: giving it or declining it never touches the login hpc-bridge works with. If it stops working later
(revoked at app.globus.org, or unused for months), the next job or block that would have a steward asks for it once
more.

That permission stays on your machine. What reaches the facility is one access token for the exchange alone, good for
48 hours, in a file only you can read (mode 600) in your home directory there. hpc-bridge writes a fresh one while your
work runs; should one lapse, the steward goes quiet and your work carries on. That file never holds your Globus Compute
login or any other credential.

## Your own endpoint: the block itself uses the exchange

A compute block (and each block of a campaign) on your own endpoint takes its work over the exchange, so it needs the
consent above, whether stewards are on or off, and nodes that can reach the exchange. The first call that needs a block
opens the consent page and waits for you; until you approve it, nothing is submitted. What travels through it, between
hpc-bridge on your machine and your job's node:

- **your commands** (and a batch's rows or a campaign's), as the text that will run, with the session's settings;
- **their answers**: exit code and the end of the output (the last 8,000 characters of each stream; longer output is
  read from a file in your job's directory over the login endpoint instead);
- the node's own reports: that it started, what it is running, its job id and hostname, and, with telemetry on, the
  usage samples below.

It uses the same credential file in your home there as the stewards do. The node program ends with the job, and ends an
idle job itself after the facility's idle time. `HPC_BRIDGE_STEWARDS=0` does not turn this off; a facility-run endpoint
does not use it for your commands.

## What runs on the node

- **One steward process, about 80 MB of memory,** started by the job's or block's own script beside your work. It is
  not one of your tasks and has no allocation of its own. Your jobs on the same node share one process; a block has its
  own. A block with less than 4 GB of memory gets none. The free login shape never has one.
- **On a job of several nodes, one node sampler on every node** — about 80 MB on each of its other nodes; the one on
  the node its script runs on only waits, as the steward samples that node —, started by the job's own script with the
  scheduler's own launcher (Slurm's `srun --overlap`, from Slurm 22.05, which never takes resources your own steps
  need — on an older Slurm none starts; PBS's `mpiexec` on Cray PALS systems, else `pbsdsh`), so the scheduler ends them
  with the job. Each samples its node as the steward samples its own and sends the same `sample`, naming the job's
  steward; it answers its status and nothing else, and writes only to its own log beside the job's script, never to
  your job's output. A checkpoint signal reaches your command, never them. A job too small to carry the steward's
  process gets none. With telemetry off they take no samples: each waits, without connecting to anything, until your
  job names a [service](#services-your-job-runs) on its node, and then sends only that. On Slurm they are a step of
  your job (`sacct` lists it as `hpcb-samplers`, step 0). Each ends with your job, at the latest two minutes past its
  walltime.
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
- **With node telemetry, about once a minute,** a `sample` of numbers (about 0.5 KB, plus about 50 bytes a GPU,
  plus at most 1.5 KB of the numbers your job writes itself).
  In the words the node-health page and `hpc-bridge dashboard --help` use:

> Each steward, each other node of a multi-node job (its node sampler), and each node of a swarm or of a compute
> block or campaign on an endpoint hpc-bridge set up, samples once a minute: its job's CPU use, CPUs, memory use, memory limit and OOM kills (its cgroup); the node's CPU count and memory size; and the utilisation and memory of the job's own
> GPUs, never another job's
> (every GPU of a node the job holds whole; elsewhere none the scheduler does not name). The node's own CPU, load
> and memory use go only where the job's cgroup cannot be read. What a job writes itself to its $HPCB_METRICS_FILE goes
> too: at most 24 numbers, each under the name the job gives it. Beside those names, numbers only: no path, user name,
> process name or command.

  Field by field:

| Field | What |
|---|---|
| `job_cpu_used`, `job_cpus` | the CPU cores your job kept busy since the last sample; the cores it has |
| `job_mem_mb`, `job_mem_limit_mb` | your job's memory in use; its limit |
| `job_oom_kills` | how many times the job's memory limit killed a process (out-of-memory kills) |
| `gpus` | for each of your job's own GPUs (at most 16): `util` (utilisation, %), `mem` and `total` (memory used and total, MB). On a node your job holds whole (no other job can run there), every GPU of the node is its own; elsewhere `null`, with `gpu` in `unknown`, where the scheduler does not name the job's GPUs (so another job's are never sent). GPUs are read with `nvidia-smi`; Intel's (Aurora's), on a node whose GPUs are all Intel's, with `xpu-smi`, found on the `PATH` or in Aurora's software tree (never by loading a module): its readings have no `total` (`null`), lag the rest of the sample by about one period (each reading is the one the sample before started), and count only on a node your job holds whole. On a node that has GPUs neither can read, `null` with `gpu` in `unknown` — never "no GPUs". To tell, the steward looks at the GPU makers' device ids under `/sys/class/drm`, and, where `nvidia-smi` is there but fails, under `/sys/bus/pci/devices` (numbers only; none is sent) |
| `ncpu`, `mem_total_mb` | the node's size: how many CPUs and how much memory it has |
| `node_cpu_pct`, `load1`, `mem_used_mb` | the whole node's CPU use (%), 1-minute load average and memory in use: sent only when your job's own figures cannot be read, and then `unknown` lists `cgroup` (on a shared node they include other users' work) |
| `custom` | the numbers your job wrote to its `$HPCB_METRICS_FILE`, each under the name it gave: only where it wrote some ([below](#your-jobs-own-numbers)) |
| `custom_age_s` | how long ago that file was written, in seconds, by the node's clock |
| `unknown` | which parts could not be read: `node`, `cgroup`, `cpu` (the job's memory was read, its CPU use was not: some sites do not count CPU per job, and the whole node's is never sent in its place), `gpu`, `custom` (your job's own file is there, and some or all of it could not be used), `sample` |
| `period_s` | how often it samples, in seconds |

- **When your job names services** ([below](#services-your-job-runs)), a `services` message each time the list
  changes, and the same list again every 5 minutes: for each service the name, port, protocol, readiness and numbers
  your job wrote, and whether anything listens on the port; and the address other nodes reach that node at. It goes
  with node telemetry off, too.

**A swarm's nodes** (with `HPC_BRIDGE_REACH=1`, a swarm runs a small program on every node of its job, the node's
shell for the agent that holds it): with node telemetry it sends the same `sample` of its node once a minute, into the
swarm's own mailbox on the exchange, with two keys more — `swarm` (the swarm's id) and `node` (the node's index in the
job) —; its id is that program's own, and its job label the swarm's job. It is turned off the same way (below).

**A compute block's or a campaign's nodes, on an endpoint hpc-bridge set up,** run the same program, which takes your
commands there. With node telemetry it sends the same `sample` into the block's own mailbox, with the same two keys
(`swarm` is the id of the block or the campaign it runs for).

**A multi-node job's node samplers** send the same `sample` of their node into the job's own mailbox, with one key
more — `lead`, the id of the job's steward it stands beside —; its id is the sampler's own, and its host its node's.

**This is new:** with telemetry on, the exchange carries a per-minute record of how each of your jobs used its CPUs,
memory and GPUs, linked there to your Globus identity. hpc-bridge reads it into its own state on your machine to draw
the node-health page.

**What a steward never sends** (a block on your own endpoint carries your commands and output, as said above): no file contents, no command output, no credentials. No file path, user name, command line or
environment variable is ever sent either. The one exception is the two files made for it: the names and numbers your job
writes to its `$HPCB_METRICS_FILE`, and the services it names in its `$HPCB_SERVICES_FILE`, so put nothing private in
a name.

### Your job's own numbers

A job can add numbers of its own to its node's samples: a training loss, a step count, the length of a queue. It
writes them as one flat JSON object to the file `$HPCB_METRICS_FILE` names, whenever it likes, and each sample carries
what the file says then:

```bash
echo '{"loss": 0.42, "step": 1200}' > "$HPCB_METRICS_FILE.tmp" && mv "$HPCB_METRICS_FILE.tmp" "$HPCB_METRICS_FILE"
```

(Another file first, then the rename: a sample then never finds half of one.)

- **What it may hold:** at most 24 names, each a letter and then up to 47 letters, digits, `_`, `.` or `-`, and a
  finite number for each, negative ones too; the file at most 4 KB, and what is sent of it 1.5 KB. An entry that is
  not one is left out, the others are sent, and the sample lists `custom` in `unknown`. The file must be a plain file
  of your own, not a link.
- **Where it is set:** in a `submit_job` job, and in the commands hpc-bridge runs on the nodes of a swarm, and of a
  compute block or campaign on an endpoint hpc-bridge set up. A block on a facility's own endpoint has none.
- **One file a node.** All that runs on a node shares it: a campaign's rows there write the same one, and the last
  written is what a sample carries. Each task of a job array has a file of its own.
- **Several nodes:** `srun` and `mpiexec` hand every rank the first node's file. In a `submit_job` job, a rank on
  another node writes `$HPCB_METRICS_DIR/$(uname -n).json` (in an array, `$(uname -n).<task index>.json`), and one
  rank a node does it. On a swarm, a block or a campaign, a node's file is `$HPCB_METRICS_DIR/node<its index>.json`.
- **An old file still counts:** nothing clears it, so `custom_age_s` is what tells numbers written now from those a
  job run again under the same id, or a loop that has stopped, left behind.
- hpc-bridge sets both variables for each job and node. A session keeps neither, and setting them yourself does not
  move where the node looks.

### Services your job runs

A job that serves something, a model or a database say, can tell hpc-bridge its port, so that your agent can point a
client in another job at it. It writes a JSON list to the file `$HPCB_SERVICES_FILE` names:

```bash
echo '[{"name": "llm", "port": 8000, "protocol": "http", "ready": true, "meta": {"slots": 32}}]' \
  > "$HPCB_SERVICES_FILE.tmp" && mv "$HPCB_SERVICES_FILE.tmp" "$HPCB_SERVICES_FILE"
```

The program hpc-bridge runs on that node (your job's steward, or a block's own) looks at the file every few seconds.
When it changed, it sends the list with two things it adds: the address other nodes reach this node at, and whether
something listens on the port. It never connects to your service to find out. It sends the same list again every 5
minutes, in case a message was lost. Of a list that keeps changing, the first five changes are sent as they come, then
at most one message every 30 seconds, with the list as it is then.

- **What it may hold:** at most 8 services, 4 KB in all. Each has a `name` (up to 48 letters, digits, `_`, `.` or `-`)
  and a `port`. `protocol` is `tcp`, `http` or `grpc` (`tcp` unless you say). `ready` is false while a server still
  loads, and true unless you say. `meta` holds at most 8 numbers or booleans of your own, sent at most every 30
  seconds when nothing else changed. An entry that is not one, or that names a host, is left out. The file must be a
  plain file of your own, not a link.
- **Keep it true:** write it again when something changes, and remove it when the server stops. A server that died
  without doing so is listed as not listening.
- **Bind the server to `$HPCB_FABRIC_HOST`,** this node's address on the network other nodes use, or to every
  interface. One that listens on `127.0.0.1` alone is said to be so: no other node reaches it.
- **Other users of the machine can usually reach the port too.** Have the server ask for a key or a password when its
  data or its compute is not for them.
- **Where it is set:** where `$HPCB_METRICS_FILE` is, and one file a node in the same way. A block on a facility's own
  endpoint has none. A `submit_job` job always has the file, but only a job with a steward has anyone to read it: in
  one without, `$HPCB_FABRIC_HOST` is just the node's name.
- **Several nodes:** `srun` and `mpiexec` hand every rank the first node's file and the first node's address. In a
  `submit_job` job, a server on another node writes `$HPCB_SERVICES_DIR/$(uname -n).json` (in an array,
  `$(uname -n).<task index>.json`) and does not use `$HPCB_FABRIC_HOST`: it listens on every interface, and that node
  adds its own address to the list. On a swarm, a block or a campaign, a node's file is
  `$HPCB_SERVICES_DIR/node<its index>.json`.

## The node-health page

`hpc-bridge dashboard` writes it (`--serve` serves it on `127.0.0.1`, rebuilt each minute). It reads hpc-bridge's
state on your machine only: it reaches no facility, and changes nothing. Your agent can ask for the same facts with
its `node_telemetry` tool, which reads the newest samples from the exchange first.

- **One line** says what runs now, the nodes it holds and how many report, and two numbers:
  - **billed now**: what the jobs that can be running now bill, an hour;
  - **held against your caps**: what hpc-bridge's spend meter still holds for the jobs the page no longer counts
    (ended, not confirmed; never read) until the scheduler confirms how they ended, in each envelope's own unit. It
    is the same figure `status` shows for those jobs. A job can read "ended, not confirmed" and still be held: both are
    true until hpc-bridge next reads that facility's scheduler, which the next connect to it does, or a stop.
- **One row per job** (or block, or campaign): where it runs (facility · queue), its nodes ("1 of 5 reporting"), its
  state, since when (your local time), its rate, its CPU and GPU now, its memory's peak in the window, a flag, and a
  small strip of the window where samples exist. A row opens the job's page: one sentence, a note on anything that
  matters, one chart (a row per node, a cell per minute), and the ids behind "Ids and the ledger's words".
- **Not sampled** (an empty outlined row): nothing samples that node yet. A job's steward runs on the node its job
  script starts on, and a node sampler on each of its other nodes, so a 5-node job reads "5 of 5 reporting" once they
  are up (a job placed with no steward, or too small to carry one, has none). Not sampled is not idle: nothing is
  known of those nodes, and the summary line says so ("idle unknown: 4 nodes not sampled") rather than "nothing
  idle".
- **A compute block, or a campaign, on an endpoint hpc-bridge set up:** every node samples itself, and a campaign's row
  has the nodes of all its blocks. A block that released itself reads "ended" once hpc-bridge has read the scheduler.
- **A swarm** is one row named by its swarm ("Aurora · capacity · swarm swm-…"), "queued: 4 nodes requested" while its
  job waits. Its page lists every node of its job: its host, the worker holding it, its state (held, free, busy), its
  CPU and memory now and its flag; each node sampled has its own row in the chart.
- **No report** (grey hatch): a steward was heard there and has sent nothing for 3 minutes. Unknown, not idle; the
  job still bills.
- **Not in yet** (an empty cell at the right end of a row): a node sends a sample once a minute, and hpc-bridge reads
  them once a minute, so the newest one is often not read yet. The node still counts as reporting. A minute missed
  between two samples is hatched.
- **Ended, not confirmed** (a collapsed group): a job last seen running (by a reading of the scheduler, or when you
  adopted it) whose walltime has run out since. It is in no figure of now, but the scheduler has not said how it
  ended, and where it could have run it again (a job you adopted, or one whose script allowed a rerun) the page says
  "may have re-run: not confirmed": it may still be running and billing. The page says when it was last seen. A job
  adopted with no time limit of its own ends this way only once the scheduler lists it no more, and the page says
  so. A job still within its walltime but last read more
  than 15 minutes ago says "last read 3 h ago": hpc-bridge reads the scheduler only while a session runs.
- **Never read** (the same group): a job hpc-bridge holds as running that nothing has ever seen running. Whether it
  runs is unknown, so it is in no figure of now either; the summary line says how many there are.
- **Seen running by its steward:** a fresh sample from its steward outweighs all of these: the job runs, and it is
  counted.
- **Node CPU, Node memory:** where the job's own cgroup cannot be read, the figures are the whole node's, and say so.
- **On a node your job holds whole** (whole nodes: PBS `place=excl`, Slurm `--exclusive`), every GPU of the node is the
  job's, so its GPUs are sampled and counted as billed.
- **Flags:** ◐ GPU (or CPU) idle while billed — every GPU under 10 % (or the job's CPUs under 5 %, its GPUs quiet) for
  5 samples in a row; ▲ memory at or above 90 % of the job's limit; ✕ an OOM kill. GPUs that cannot be read (Intel's,
  on Aurora where `xpu-smi` cannot be found) are unknown, shown "?", so a job feeding them from a few CPU cores is
  never called CPU idle; the summary line then says "can't tell (GPUs unread on N nodes)", never "nothing idle". A
  job whose CPU use cannot be read is unknown in the same way ("CPU unread on N nodes").

## Facilities with no outbound network

Some facilities' compute nodes cannot reach the internet. Where the registry knows it, hpc-bridge starts no steward
there. Where it does not know, the steward tries, cannot connect and gives up, and your work runs exactly as it would
have without it. A compute block or campaign on your own endpoint cannot work without the exchange: none is offered
where the registry says the nodes cannot reach it (use a batch job), and where it does not know, the block's job runs
and bills, hpc-bridge says its node never reached the exchange, and you stop it. For stewards, either way the job, its
scheduler and what it costs are unaffected: hpc-bridge reads the scheduler
whether or not a steward reports. A facility that would rather have none can ask for its registry entry to say so
(`node_exchange: none`; [Adding a facility](../adding-a-facility.md)).

## Turning it off

| Setting | Effect |
|---|---|
| `HPC_BRIDGE_STEWARDS=0` | no stewards, so no node telemetry either, and no services from `submit_job` jobs (swarms, and blocks and campaigns on your own endpoint, still say theirs); the consent for the exchange is asked only for a compute block or a campaign on your own endpoint |
| `HPC_BRIDGE_TELEMETRY=0` | stewards still run and report their events, and the services your jobs name; no node samples |

`false`, `no` and `off` work as well as `0`. Set it where every hpc-bridge server you run starts — the `env` block of
Claude Code's `settings.json`, or your other MCP host's settings for the server ([Other MCP hosts](other-hosts.md)) —
and start your sessions again: hpc-bridge reads both when it starts, and sessions with other settings than before get
another server. One still running with them on keeps going as it was, until its sessions and its work are over
([`hpc-bridge daemon status`](install.md#one-server-for-all-your-sessions) shows it).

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
ended; it reads no steward and sends nothing else. If you had approved the consent, it also goes on renewing the
48-hour token above on a facility where a swarm of yours is running, whose nodes use that same file.
