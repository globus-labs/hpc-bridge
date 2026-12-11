<p align="center">
  <img src="https://raw.githubusercontent.com/globus-labs/hpc-bridge/main/docs/media/wordmark.png" alt="hpc-bridge" width="400">
</p>

<p align="center"><b>Drive a supercomputer from your coding agent.</b><br>
Ask for a compute node in plain language: the agent shows you what it will cost, asks, then runs your work on it.</p>

<p align="center">
  <a href="#install">Install</a> ·
  <a href="#your-first-session">First session</a> ·
  <a href="#how-it-works">How it works</a> ·
  <a href="docs/user/README.md">User guide</a> ·
  <a href="https://www.youtube.com/watch?v=uw9n9v657c8">Video</a>
</p>

<p align="center">
  <img src="https://raw.githubusercontent.com/globus-labs/hpc-bridge/main/docs/media/demo.gif" width="100%" alt="A Claude Code session that connects to a cluster, asks before it starts a billed block, runs a batch and releases the block">
</p>
<p align="center"><sub>Claude Code connects to a small Slurm test cluster and shows the terms of the block it would start: its
partition, its size and the most it can bill. After a yes, six rows of a batch run on the block, two at a time, and
the block is released.</sub></p>

hpc-bridge is a Claude Code plugin, and an MCP server for any other agent host. It finds the facility you name, or
discovers a cluster you bring, and logs you in to Globus once. It sets up a Globus Compute endpoint on the login node,
or uses the facility's own, and starts a scheduler job sized to the work, a *block*, only after you say yes to what it
can cost. Your commands run there in a shell that keeps its place, and the block is released when you are done.

## Install

Inside Claude Code; the repository is its own plugin marketplace:

```text
/plugin marketplace add globus-labs/hpc-bridge
/plugin install hpc-bridge@hpc-bridge
```

Then ask: *What HPC facilities can I use?* That first answer needs no login and no configuration.

<details>
<summary><b>Other MCP hosts</b></summary>

hpc-bridge is a standard MCP server. Codex, Pi, Hermes, Claude Desktop, Cursor and the OpenAI Agents SDK all run the
same command:

```sh
uvx --python 3.13 --from git+https://github.com/globus-labs/hpc-bridge hpc-bridge
```

[Other MCP hosts](docs/user/other-hosts.md) has a tested recipe for each, and how to give the agent hpc-bridge's
guidance.
</details>

<details>
<summary><b>What you need</b></summary>

- [`uv`](https://docs.astral.sh/uv/) on your machine. It fetches Python 3.11 or newer itself.
- A Globus account, logged in with the identity your facility knows you by, usually your institution's or ACCESS's.
- An account at a facility: one that maps your Globus identity to it, for **zero SSH**, or one you reach with
  key-based SSH from `~/.ssh/config`.

You install nothing on the facility yourself. [Install](docs/user/install.md) has the details, and
[what you bring and what's included](docs/user/README.md#what-you-bring-whats-included).
</details>

## Your first session

1. *What HPC facilities can I use?*
2. *Connect me to Anvil*, a facility from step 1, or *the cluster at `login.example.edu`* for one that isn't listed
3. *Run `hostname` on a compute node*
4. *Release the compute block*

The connect opens your browser for Globus once. Before the first command, the agent names the block it would start
and asks. A block takes a couple of minutes to start on a quiet cluster; after that, commands run at once. The
[Quickstart](docs/user/quickstart.md) walks through each step.

## What it can do

### Commands on a warm node

Your working directory and environment carry over from one command to the next, as in a terminal. A long command
comes back as a task the agent polls, and keeps the block busy while it runs.

### Batches, sized per row

The same command over many inputs is one batch. You size a row as you would an sbatch array task, in cores, memory and
GPUs; hpc-bridge derives the block from the rows, pins each row to its own CPUs, and records every row in a ledger
that outlives the session. Not sure of the size? A pilot runs one row alone on the block and proposes one from what it
used. [Batches](docs/user/batches-jobs-envs.md#batches) has the prompts and the limits.

### Jobs that outlive the session

Long or array work can go to the scheduler as jobs, under a budget you approve once: a cap and a deadline, with each
job's worst case counted against it. Jobs need a facility hpc-bridge reaches over SSH; see
[Jobs](docs/user/batches-jobs-envs.md#jobs).

### Starting batches and jobs is opt-in

Batches, jobs, campaigns, endpoint handoffs and swarms reach past one agent at its prompt, so the tools that start
them are off by default. The tools that list and end them are always there, so any session can stop what bills. To
turn them on, set `HPC_BRIDGE_REACH=1` in the `env` block of Claude Code's `settings.json` (or in the server's
environment on another host) and restart; [Install](docs/user/install.md#optional-environment-variables) has each
route.

### Environments

Name an environment once, and every command, row and job runs in it: a `module load` or `conda activate` line on any
facility, or, where hpc-bridge set up the endpoint itself, one it builds from a requirements list on the login node,
for free. Switching environments starts no new block; see [Environments](docs/user/batches-jobs-envs.md#environments).

### The spend gate

Nothing billed starts without your yes. Before a block, a job or a batch that needs one, the agent shows its terms:
the partition, the account, the size, the walltime and the most it can bill, never understated. The check is in the
server, not in the agent's judgement. [Costs and stopping](docs/user/costs-and-stopping.md) has the
details.

### Picking up where you left off

A block an earlier session left running is named when you reconnect. A yes on the same terms reuses it, anything else
asks first, and a stop covers it too, so a new chat never starts a second block beside it or calls it gone while it
bills.

## How it works

1. **SSH once, or not at all.** On the first connect, hpc-bridge uses your SSH key once to set up a Globus Compute
   endpoint in your home directory on the login node. Where the facility runs its own endpoint, your mapped Globus
   identity is the access, and there is no SSH at all.
2. **An endpoint on the login node.** From then on, discovery and commands travel through Globus with a scoped token.
   Reconnecting later needs no SSH.
3. **A billed compute block.** Once you say yes to its terms, the endpoint submits a Slurm or PBS job, and your
   commands run in a shell on its node, which stays warm between them.
4. **Idle self-release.** A stop cancels the block (on a facility's own endpoint, which can't cancel, the facility's
   idle timeout ends it), and a block left idle releases itself. Your own endpoint stays up between sessions, costing
   nothing.

<p align="center"><img src="https://raw.githubusercontent.com/globus-labs/hpc-bridge/main/docs/media/how-it-works.png" width="100%" alt="Your laptop's agent and hpc-bridge reach the facility's login node through Globus; the endpoint there runs your commands on a billed compute block"></p>
<p align="center"><sub>The one SSH, dashed, sets up the endpoint. Everything after it, and everything on a facility that runs
its own endpoint, goes through Globus.</sub></p>

## Facilities

The public registry includes **ALCF Polaris** and **ALCF Crux** (PBS), **Purdue Anvil** and **NCSA Delta**, each
through the facility's own endpoint with zero SSH or through your own endpoint over SSH, and **SDSC Expanse**
(Slurm), over SSH with a one-time code, though SDSC asks that workflow tools not run on its login nodes
([what that means here](docs/user/facilities.md#sdsc-expanse-and-its-login-nodes)).
Any other Slurm or PBS cluster you reach with an SSH key works too: the agent probes its login node and proposes the
settings for you to confirm. [Facilities](docs/user/facilities.md) says what each one needs from you, and
[Adding a facility](docs/adding-a-facility.md) how a cluster joins the registry.

## Where it runs

Each badge is the last live check of one route: `facility` is the facility's own endpoint (zero SSH), `personal` an
endpoint hpc-bridge stands up over SSH. It names the level reached and its date: **connects** (free: sign-in, the
endpoint up, commands on the login node), **runs** (one small billed block) or **full** (Jobs, a campaign and a
swarm). Green within 30 days, yellow within 90, grey when older, red when the last check failed; facilities outside
the registry are checked as clusters you bring. [Details](https://github.com/globus-labs/hpc-bridge/blob/facility-status/STATUS.md).

| Facility | Last checked |
|---|---|
| Purdue Anvil | [![Anvil facility](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/globus-labs/hpc-bridge/facility-status/badges/anvil-facility.json)](https://github.com/globus-labs/hpc-bridge/blob/facility-status/STATUS.md) [![Anvil personal](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/globus-labs/hpc-bridge/facility-status/badges/anvil-personal.json)](https://github.com/globus-labs/hpc-bridge/blob/facility-status/STATUS.md) |
| NCSA Delta | [![Delta facility](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/globus-labs/hpc-bridge/facility-status/badges/delta-facility.json)](https://github.com/globus-labs/hpc-bridge/blob/facility-status/STATUS.md) [![Delta personal](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/globus-labs/hpc-bridge/facility-status/badges/delta-personal.json)](https://github.com/globus-labs/hpc-bridge/blob/facility-status/STATUS.md) |
| NCSA DeltaAI | [![DeltaAI personal](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/globus-labs/hpc-bridge/facility-status/badges/deltaai-personal.json)](https://github.com/globus-labs/hpc-bridge/blob/facility-status/STATUS.md) |
| SDSC Expanse | [![Expanse personal](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/globus-labs/hpc-bridge/facility-status/badges/expanse-personal.json)](https://github.com/globus-labs/hpc-bridge/blob/facility-status/STATUS.md) |
| TAMU ACES | [![ACES personal](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/globus-labs/hpc-bridge/facility-status/badges/aces-personal.json)](https://github.com/globus-labs/hpc-bridge/blob/facility-status/STATUS.md) |
| PSC Bridges-2 RM | [![Bridges-2 personal](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/globus-labs/hpc-bridge/facility-status/badges/bridges2-personal.json)](https://github.com/globus-labs/hpc-bridge/blob/facility-status/STATUS.md) |
| NERSC Perlmutter | [![Perlmutter personal](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/globus-labs/hpc-bridge/facility-status/badges/perlmutter-personal.json)](https://github.com/globus-labs/hpc-bridge/blob/facility-status/STATUS.md) |
| ALCF Polaris | [![Polaris facility](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/globus-labs/hpc-bridge/facility-status/badges/polaris-facility.json)](https://github.com/globus-labs/hpc-bridge/blob/facility-status/STATUS.md) [![Polaris personal](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/globus-labs/hpc-bridge/facility-status/badges/polaris-personal.json)](https://github.com/globus-labs/hpc-bridge/blob/facility-status/STATUS.md) |
| ALCF Aurora | [![Aurora personal](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/globus-labs/hpc-bridge/facility-status/badges/aurora-personal.json)](https://github.com/globus-labs/hpc-bridge/blob/facility-status/STATUS.md) |
| ALCF Crux | [![Crux facility](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/globus-labs/hpc-bridge/facility-status/badges/crux-facility.json)](https://github.com/globus-labs/hpc-bridge/blob/facility-status/STATUS.md) [![Crux personal](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/globus-labs/hpc-bridge/facility-status/badges/crux-personal.json)](https://github.com/globus-labs/hpc-bridge/blob/facility-status/STATUS.md) |
| ALCF Sophia | [![Sophia personal](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/globus-labs/hpc-bridge/facility-status/badges/sophia-personal.json)](https://github.com/globus-labs/hpc-bridge/blob/facility-status/STATUS.md) |
| UChicago Midway3 | [![Midway3 personal](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/globus-labs/hpc-bridge/facility-status/badges/midway3-personal.json)](https://github.com/globus-labs/hpc-bridge/blob/facility-status/STATUS.md) |

## Security and trust

After the one-time setup, every command carries a scoped Globus token and no SSH material, and SSH itself is key-only
and used once. The agent never handles a password: a facility that wants one gets an `ssh` command to run in your own
terminal, and only a one-time code ever passes through the chat. What the facility prints reaches the agent as data,
unfiltered, so read [Trusting the facility](docs/user/trust.md) before you connect to a cluster you don't fully trust.

## Status

**0.1.27.** Tested live on Purdue Anvil in November 2026, this release's batches, sized rows and environments
included, and on ALCF Polaris and NCSA Delta in October 2026; also against a local Slurm and PBS test cluster. Each
release's changes are in the [CHANGELOG](CHANGELOG.md). Please
[report rough edges](https://github.com/globus-labs/hpc-bridge/issues).

## Docs

- **[User guide](docs/user/README.md):** install, quickstart, facilities, the Globus login, costs and stopping,
  troubleshooting.
- **[Adding a facility](docs/adding-a-facility.md):** for facility staff and contributors.
- **[Vault](docs/hpc-bridge-vault/Home.md):** how it is built. [HANDOFF.md](HANDOFF.md) is where things stand today.

## Development

```sh
git clone https://github.com/globus-labs/hpc-bridge.git && cd hpc-bridge
claude --plugin-dir .                                    # Claude Code with this checkout as the plugin
uv sync --extra dev                                      # the test tools, pytest-xdist (`-n`) among them
python -m pytest -q -n auto                              # unit tests: hermetic, in parallel (pytest-xdist)
python -m pytest agentic/harness/test_invariants.py -q   # the agentic grading core, also hermetic
uv run ruff check .                                      # lint
uv run --with mypy python -m mypy                        # types
```

`agentic/` also holds a live-agent regression tier, which drives a real cluster and costs money; see its
[README](agentic/README.md). `scripts/readme-media/build.sh` remakes this README's images.

## Licence

hpc-bridge is licensed under the [Apache License 2.0](LICENSE).
