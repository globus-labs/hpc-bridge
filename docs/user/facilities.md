# Facilities

Asking *What HPC facilities can I use?* answers from a public registry. Each entry says how it is
reached, and that decides what you need before you connect.

A registry entry is trusted configuration: for an SSH facility it names the login host hpc-bridge will
connect to as you and the shell line it runs there to set up the endpoint. Entries are curated by review
in this repository (see [Adding a facility](../adding-a-facility.md)), and on first contact the agent
shows you the host and that line. hpc-bridge only ever connects to a host your own `ssh` already trusts:
an unknown host key is refused with **"UNKNOWN HOST KEY"** until you have connected to it once yourself.

## What each access kind needs from you

| Access | You need | hpc-bridge does |
|---|---|---|
| **Facility-run endpoint** (a Globus Compute *multi-user endpoint*, "MEP", run by the facility; zero SSH) | an account at the facility with your Globus identity mapped to it | attaches to the facility's endpoint; the first block start tests your mapping |
| **SSH bootstrap** | an account and SSH to the login node, compute nodes that can reach the Academy exchange (for compute blocks and campaigns), (`~/.ssh/config` with `User`, and `IdentityFile` for a key); where the facility asks for a second factor at every login (a one-time passcode on Expanse and the ALCF systems; NCSA's Duo, a push or a passcode, on Delta; a password and a one-time code on Perlmutter), that as well: the listing's `needs` says which | one SSH to stand up a personal endpoint in your home directory (it runs your login-node commands), then reuses it with no further SSH; compute blocks are batch jobs it submits for you |
| **Bring your own cluster** | the same as SSH bootstrap, plus a minute to confirm the discovered configuration | probes the login node, proposes a configuration, caches it once you confirm |

**Two routes into one facility.** A registry entry can offer both: the facility-run endpoint (the *facility*
route) and SSH bootstrap (the *personal* route, an endpoint of your own). The listing shows each route with what it
can do, what it needs, and whether it has been proven live yet. A facility-run endpoint is compute only: every
command runs on a billed block, there are no free login-node commands, and a stop drains the block rather than
cancelling it; with the reach tools on (`HPC_BRIDGE_REACH=1`), campaigns there can only drain and there are no Jobs or
swarms. Your own endpoint over SSH does all of these. The agent proposes a route from what you want to do
(login-node commands, a stop that cancels, or campaigns, Jobs and swarms: personal; quick compute: facility), says why,
and asks you; it keeps your answer for the session.

## Registered facilities

| Facility | Access | Scheduler | Notes |
|---|---|---|---|
| **Purdue Anvil** (`anvil`, ACCESS) | facility-run endpoint, zero SSH | Slurm | your ACCESS identity must map to your Anvil account. Compute-only; account = your ACCESS project id lowercased (e.g. `abc123456`); default partition `shared`, one core per block. The entry sends no GPU request, and Anvil's GPU partitions need one, so a GPU job (and its `-gpu` account) cannot be used through this entry yet: hpc-bridge has no per-session way to add scheduler directives to a registry facility. Validated 2026-10-09. A personal route (SSH bootstrap on `anvil.rcac.purdue.edu`, key-based SSH; default partition `debug`) was validated live on 2026-12-08 and is in the published entry since 0.1.32: the agent asks which route you want. |
| **SDSC Expanse** (`expanse`, ACCESS) | SSH bootstrap on `login.expanse.sdsc.edu`, with a one-time code | Slurm | every login needs a TOTP code even with a key; the agent gives you an `ssh` command to run in your own terminal, where you type the code, and hpc-bridge shares the session it opens (only if you cannot run it does the agent take the current code in the chat; a password is never handled there). The first connect installs `uv` and Globus Compute into your home there (a minute or two). Account = your Expanse project id (e.g. `abc123`); default partition `shared`, `debug` for short tests. SDSC asks that workflow tools not run on its login nodes: see [below](#sdsc-expanse-and-its-login-nodes). Validated 2026-10-06, on an older Globus Compute client than today's. |
| **NCSA Delta** (`delta`, ACCESS) | facility-run endpoint, zero SSH | Slurm | compute-only; every command runs on a billed block. You need a Delta allocation and its NCSA project code as the account (looks like `abcd-delta-gpu`; see it with `accounts` on a Delta login node). Default partition `gpuA40x4`, a slice of one core and one GPU per block; CPU partitions charge a CPU allocation. Delta bills a block by the largest of its cores, memory and GPUs (Slurm's MAX_TRES), and the terms count it so: one A40 GPU-hour is 500 billing units, one A100 GPU-hour 1000. Validated 2026-09-04. A personal route (SSH bootstrap on `login.delta.ncsa.illinois.edu`, with your NCSA password and Duo at login, handed to you before any SSH; default partition `gpuA40x4` with one GPU per block — sessions, campaigns, Jobs and swarms alike — none on `cpu`, `gpus=0` for none) was validated live on 2026-12-09 and is in the published entry since 0.1.33: the agent asks which route you want. |
| **NCSA DeltaAI** (`deltaai`, ACCESS) | SSH bootstrap on `dtai-login.delta.ncsa.illinois.edu`, with your NCSA password and Duo | Slurm | your own endpoint over SSH (DeltaAI has no facility-run endpoint), signed in as on Delta's personal route: the login is handed to you before any SSH. Nodes of 4 NVIDIA GH200 superchips on ARM (aarch64) CPUs, shared between jobs: a block is a slice, by default one GH200 (one GPU and a few cores). Account = your NCSA project code for a DeltaAI allocation (looks like `abcd-dtai-gh`; `accounts` on the login node lists yours). Default partition `ghx4`; `ghx4-interactive` (up to 2 h, one job, twice the charge). A GH200 GPU-hour is 1000 of Slurm's billing units; DeltaAI bills by the largest of a slice's cores, memory and GPU (MAX_TRES), but hpc-bridge's terms add them up — its default memory is set per GPU, which hpc-bridge does not model yet — so they may read more than the bill, never less. Your DeltaAI home is not your Delta home. Validated live on 2026-12-11 by a free check (bring-up on a login node, no block run on it yet). |
| **ALCF Polaris** (`polaris`) | facility-run endpoint, zero SSH | PBS Pro | link your ALCF identity (ALCF username + MobilePASS+) to your Globus login so the facility can map you to your ALCF account. Compute-only; account = your ALCF project name (e.g. `MyProject`); default queue `debug` (`partition` sets the queue); `prod` takes 10 nodes or more per job, so a one-node block there is refused before it is submitted. Jobs ask for `-l filesystems=home:eagle`, on both routes; one that needs another filesystem cannot request it through this entry (hpc-bridge has no per-session way to add scheduler directives to a registry facility). Workers run ALCF's own Python 3.13 install. A stopped block idle-releases after 240 s. Validated 2026-10-13. A personal route (SSH bootstrap on `polaris.alcf.anl.gov`, with a MobilePASS+ passcode at login, handed to you before any SSH as on Expanse; default queue `debug`, one whole node per block) was validated live on 2026-12-09 and is in the published entry since 0.1.33: the agent asks which route you want. Both routes were validated with `filesystems=home`; `home:eagle` has not been checked live. |
| **ALCF Crux** (`crux`) | facility-run endpoint, zero SSH; or your own endpoint over SSH | PBS Pro | ALCF's CPU-only system: nodes of 2× AMD EPYC 7742 (128 cores; PBS counts 256 CPUs) and 251 GB, and every job gets whole nodes. The facility route works as on Polaris: link your ALCF identity (ALCF username + MobilePASS+) to your Globus login; compute-only; account = your ALCF project name (e.g. `MyProject`); default queue `debug` (1–4 nodes, up to 2 h, one running job per user; `workq-route` for production, `preemptable`), `-l filesystems=home:eagle` on both routes; workers run ALCF's own Python 3.13 install and use all of the node's CPUs; a stopped block idle-releases after 240 s. Validated live 2026-12-10 on one debug block. The personal route (SSH bootstrap on `crux.alcf.anl.gov`, with a MobilePASS+ passcode at login, handed to you before any SSH; default queue `debug`, one whole node per block) was validated live on 2026-12-10 by a free check (bring-up on a login node, no block run on it yet). Both routes were validated with `filesystems=home`; `home:eagle` has not been checked live. |
| **ALCF Aurora** (`aurora`) | SSH bootstrap on `aurora.alcf.anl.gov`, with a MobilePASS+ passcode | PBS Pro | Aurora has no facility-run endpoint, so this is your own endpoint over SSH; the passcode is handed to you before any SSH, as on Polaris. Nodes of 6 Intel Max GPUs; every job gets whole nodes. Account = your ALCF project name with an Aurora allocation (e.g. `MyProject`); default queue `debug` (1–2 nodes, up to 1 h, one running job per user), `debug-scaling` (up to 256 nodes, 1 h), `capacity` (up to 16 nodes, 168 h, two running), `prod` for 256 nodes or more, so a smaller block there is refused before it is submitted; `-l filesystems=home:flare`. Validated live on 2026-12-11 by a free check (bring-up on a login node, no block run on it yet). |
| **ALCF Sophia** (`sophia`) | SSH bootstrap on `sophia.alcf.anl.gov`, with a MobilePASS+ passcode | PBS Pro | your own endpoint over SSH, the passcode handed to you before any SSH. Nodes of 8 A100s, shared between jobs, so a block is a slice: the agent proposes a few cores and asks. Account = your ALCF project name with a Sophia allocation (e.g. `MyProject`); default queue `single-gpu` (one node, at most one GPU, up to 12 h); `single-node`, `by-gpu` and `by-node` (up to 8 nodes) too; `-l filesystems=home:eagle`; its compute nodes reach the internet through ALCF's proxy. Validated live on 2026-12-11 by a free check (bring-up on a login node, no block run on it yet), with `filesystems=home`; neither `home:eagle` nor the proxy has been checked live. |
| **NERSC Perlmutter** (`perlmutter`) | SSH bootstrap on `perlmutter.nersc.gov`, with your NERSC password and a one-time code | Slurm | your own endpoint over SSH; the password and code go in your own terminal, never the chat. GPU nodes (4 A100s each; `--constraint=gpu`), whole nodes with their 4 GPUs by default. Account = your project's GPU allocation account, as Iris lists it (usually with `_g`, e.g. `MyProject_g`): NERSC bills CPU and GPU nodes from separate allocations, and this entry runs on GPU nodes only. Default partition `debug`, NERSC's debug QOS (up to 8 nodes and 30 min, two running jobs per user); the scratch is under your home. Validated live on 2026-12-11 by a free check (bring-up on a login node, no block run on it yet). |
| **Globus Labs cluster** (`globus-labs`) | facility-run endpoint, zero SSH | Slurm | Globus Labs members only (the facility maps their identities). Compute-only: there is no login node, every command runs on a billed block on partition `main` that stays warm between commands; no allocation account needed; unmetered lab hardware (3 ARM DGX Spark nodes, aarch64: bring ARM builds) |

More facilities operate Globus Compute multi-user endpoints (NeSI's, in early access). hpc-bridge reads each facility endpoint's published template contract when it attaches,
so adding one is a registry entry plus a live check; see the vault's
[MEP facilities survey](../hpc-bridge-vault/Reference/MEP%20facilities%20survey.md).

## What SDSC Expanse charges for a short job

SDSC charges [at least 1 SU for any job](https://expanse-docs.sdsc.edu/job-charging), however short: two cores for ten
minutes would be 0.33 SU by the clock, and cost 1. On `shared` and `debug`, the terms the agent shows you say so before
anything starts, and `session_spend` and a job's cost count it. Several short commands on one block cost less than a job for
each.

## SDSC Expanse and its login nodes

SDSC's [Expanse user guide](https://expanse-docs.sdsc.edu/system-access) ("Logging in to Expanse", notes
and hints) asks you not to use the login nodes "as hosts for running workflow management tools". The registry
reaches Expanse by the SSH bootstrap, which runs a Globus Compute endpoint (a small manager process, idle between
tasks) on the login node and leaves it running between sessions so the next connect needs no SSH. The free
discovery commands the agent runs (`sinfo`, `squeue`) and the submission of your blocks' jobs run through it too, and
hpc-bridge builds its programs' environments there; your commands run in the billed block on a compute node. That plausibly falls under SDSC's rule, so on Expanse:

- ask the agent for a *teardown* at the end of each session: it stops and removes the endpoint, and the next
  session sets it up again (one SSH login with a one-time code, and a minute or two), as for any facility that
  [forbids persistent processes on login nodes](#what-hpc-bridge-does-on-your-cluster);
- or ask SDSC, through ACCESS support, whether a Globus Compute endpoint on a login node is acceptable for your use.

## Which Globus identity to use

A facility-run endpoint maps a specific identity, usually your institutional one, to your local
account. The facility does the mapping when it creates your account or when you ask; if you have never
used Globus there, ask the facility to map your identity, and the first block start is the test. Globus
tries every identity linked to your account, so a login through any linked identity works, but an
unlinked personal identity, a Google login for instance, will be refused with "NO ACCOUNT at this
facility". Log in with the identity the facility knows, or link it.

## Compute-only facilities

A facility-run endpoint is often compute-only: the facility refuses a free login-node worker, so
everything, including cheap discovery commands like `sinfo`, runs on the billed block. The block
stays warm between commands and the facility's idle timeout reclaims it, so the cost of a session is
one block for as long as you are active plus that timeout, not one block per command.

## Bringing your own cluster

> Connect me to the cluster at `login.example.edu`

The agent probes the login node over SSH, proposes the facility settings it discovered (scheduler,
the network interface the endpoint should bind, scratch space, an environment setup line) and asks
you to confirm or correct them. On a multi-factor facility the probe cannot log in by itself: the
agent gives you an `ssh` command to run in your own terminal, where you type the password or one-time code,
which opens a session hpc-bridge then shares, so you authenticate once. Where the facility takes a one-time
code and you cannot run the command, the agent can take the current code in the chat instead; a password,
never (nor a passcode prompt that says "Password", as ALCF's does). The confirmed configuration is cached locally, and later sessions
reconnect with no probe and no SSH. For a facility that is in the registry, the registry's entry always
wins over that local cache, so editing a discovered configuration for Anvil has no effect.

Some sites hold or refuse a job that lacks a directive they require (ALCF, for example, requires every Polaris job to
name the filesystems it uses). Such a directive goes into the configuration's `scheduler_options`, one per line, in the
scheduler's own form: `#PBS -l filesystems=home:eagle` on PBS, `#SBATCH --constraint=gpu` on Slurm. A line written
bare, the way a site's message often quotes it (`-l filesystems=home:eagle`), is given that prefix, and the agent is
told how it was written. A line that is not this scheduler's directive (a shell command, another batch system's
`#SLURM`, `#PBS` or `#BSUB` line) is refused, and the block's terms are never set there — the account, the queue, the
walltime and the node count: you name the account and the queue when the agent asks before the first block, and the
walltime is the configuration's unless you ask for another. Neither are the job's output or error files (hpc-bridge names them itself) or a job array. Nor
is the block's size — its cores, memory, GPUs, or a whole node (`#SBATCH --exclusive`, `-c`, `-n`, `--mem`,
`--gres=gpu:…`, `--gpus…`, `--core-spec`; `#PBS -l place/ncpus/mem/ngpus`; `--exclude=` and `--mem-bind=` are fine):
the agent asks for those when it starts a block
(`ensure_endpoint_up(cores=…, memory_gb=…, gpus=…, whole_node=…)`), so the spend question names what the block holds and
bills. On PBS, a system type each node must have goes in the configuration's `select_options` instead of a `-l
select=` line: `select_options="system=polaris"` makes the block ask for `select=1:ncpus=…:system=polaris`, so the node
count stays the one the agent named when it asked you to confirm the spend (an endpoint configured before this setting
existed must be torn down and connected again to use it; the connect says so). Anything else a select line named, such
as `filesystems=home:eagle`, stays a `#PBS -l …` line of its own. A job the site holds stays in its queue until it is cancelled: reconnecting with a corrected
configuration does not cancel it, and stopping the endpoint does.

To make a cluster available to everyone, add it to the registry: see
[Adding a facility](../adding-a-facility.md).

## What hpc-bridge does on your cluster

Read-only first: the probe runs a short shell script on the login node that prints the hostname, which
scheduler is present (`sbatch` or `qsub`), the partitions or queues, the network interfaces, the scratch
variables, and whether `uv` and Globus Compute are already installed (and whether an install it finds
actually works). Nothing is installed or changed (asking an existing endpoint install for its version can create an
empty `~/.globus_compute`).

Then, only after you confirm the proposed settings, hpc-bridge sets up the endpoint. It runs your login-node commands
and is how hpc-bridge submits and watches your jobs; no compute block runs through it.

- **Its Python environment.** hpc-bridge keeps one in your home directory there, under `~/hpc-bridge/`, named
  for the endpoint version and Python it was built for (for example `gce-venv-endpoint-4.18.0-py3.13`). It checks
  that environment each time it starts the endpoint, and builds a new one when it is missing or broken, with `uv`
  (installing `uv` into `~/.local/bin` first if the login node has none, without editing your shell profiles). The new one is built beside the old, under
  a name ending in `.build.<token>`, checked, and only then renamed into place; a broken one it replaces is kept
  under a name ending in `.broken.<time>`, and a build that fails under `.failed.<time>`. Nothing is deleted. A newer
  endpoint version or Python gets a new environment beside the old ones, since an endpoint may still be running from
  them. Remove the ones you no longer use if your home quota is tight. A home too small for it (some sites cap the
  number of files in a home directory, and the environment is thousands of files) can keep it elsewhere: the
  facility's `venv_dir` names the directory (a registry facility's entry may set it; for a cluster you bring, give
  `venv_dir` with its settings, a directory on a larger filesystem, such as your scratch space, with `{user}` for your login name). If you prepare an environment yourself at
  `HPC_BRIDGE_REMOTE_VENV` (the same endpoint version and Python as your client), hpc-bridge uses it instead of
  building one: a login node without internet access works that way.
- **A program for your compute nodes.** Before the first compute block or campaign, hpc-bridge puts a small program
  (one Python file) under `~/.hpc-bridge/counterpart/` in your home there. `venv_dir` does not move it. Each block's job
  starts it, and it takes your commands over the Academy exchange. The exchange token it uses is a file only you can
  read (mode 600) in the same directory. It installs no packages. It needs Python 3.10 or later: where the system's is
  older, hpc-bridge has `uv` put one in your home (about 100 MB), under `~/.local/share/uv/python/`.
- **The endpoint.** It writes the endpoint's configuration under `~/.globus_compute/hpc-bridge-<host>/`, copies a
  trimmed Globus token store there (mode 600) so the endpoint can register, and starts the endpoint. The process you
  will see in `ps` is `globus-compute-endpoint`; it stays running on the login node between sessions so the next
  connect needs no SSH.

The environment line hpc-bridge proposes (`env_setup`) only activates that environment; it never installs
anything. It is for the endpoint: a block's or job's script runs only what comes before hpc-bridge's own part of the line
(a site's `module load`), or all of a line you wrote yourself. You do not need to copy that line anywhere: when you
accept a proposed configuration, the agent leaves it out and hpc-bridge keeps the one it proposed.

If your facility's policy forbids persistent user processes on login nodes, ask the agent for a *teardown* at the
end of each session; it stops and removes the endpoint. To remove everything, tear down, then delete
`~/hpc-bridge/`, `~/.hpc-bridge/` and `~/.globus_compute/` there (the middle one once nothing of yours runs there).

