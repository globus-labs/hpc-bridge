# Install

Inside Claude Code:

```
/plugin marketplace add globus-labs/hpc-bridge
/plugin install hpc-bridge@hpc-bridge
```

You may see *SSH not configured, cloning via HTTPS* while the marketplace is added: that is GitHub, not your
cluster, and it is fine.

Then ask **"What HPC facilities can I use?"** The agent lists the registered facilities and what each
needs from you; no login, configuration or SSH is involved in that answer. If the agent says it has no
hpc-bridge tools, the server did not start: open `/plugin` and check its **Errors** tab, or `/mcp` for the
server's own output, and see [Troubleshooting](troubleshooting.md#the-agent-has-no-hpc-bridge-tools). The usual
cause is `uv` not being found.

## Before you install

- **Claude Code**, a recent one (2.1.190 or newer; check with `claude --version`, update with
  `brew upgrade claude-code` or `npm install -g @anthropic-ai/claude-code@latest`): the CLI, the desktop app
  or an IDE extension.
- **[`uv`](https://docs.astral.sh/uv/)** on this machine. The plugin starts its server with `uv run`, which
  fetches the server's Python dependencies on first start, and downloads a Python 3.11 or newer for itself
  if none is installed. Install `uv` with `curl -LsSf https://astral.sh/uv/install.sh | sh` (or
  `brew install uv`) if you don't have it. The desktop app and IDE extensions do not see your shell's
  `PATH`, so the plugin looks for `uv` in the usual install locations itself (`~/.local/bin`, Homebrew,
  `~/.cargo/bin`); if yours lives somewhere else, symlink it into `~/.local/bin`.
- **A Globus account.** Log in with the identity your facility knows you by, usually your institutional
  or ACCESS identity; see [Facilities](facilities.md#which-globus-identity-to-use).
- **Access to the facility you want to use.** Either an account there with your Globus identity mapped
  to it (a facility-run endpoint, such as `anvil`, `delta` or `globus-labs`: nothing to set up on the
  machine), or an account plus key-based SSH to its login node (an SSH-bootstrap facility, such as Expanse).
  For SSH, a `Host` block in `~/.ssh/config` is all hpc-bridge reads; it never asks for a password:

  ```
  Host login.expanse.sdsc.edu
      User your-expanse-username
      IdentityFile ~/.ssh/id_ed25519
  ```

  The `Host` pattern must match the login host name hpc-bridge will use: the registry's host for a
  catalogued facility (`login.expanse.sdsc.edu` above), or exactly the name you give the agent for your own
  cluster. A short alias such as `expanse` only works if you also say "connect me to `expanse`".

- **For compute on an SSH facility:** your consent to the Academy exchange, a hosted service your block's commands
  travel through. It is one extra Globus consent page, asked the first time it is needed ([The Globus
  login](login.md)). The facility's compute nodes must be able to reach `exchange.academy-agents.org`.

Nothing is installed on the facility by you. On an SSH facility the first connect installs Globus
Compute into your home directory there, and the first compute block or campaign installs hpc-bridge's node program;
on a facility-run endpoint you set up nothing there.

## Updating

```
/plugin marketplace update hpc-bridge
/plugin update hpc-bridge@hpc-bridge
/reload-plugins
```

Work that is running is not cut short by an update: while the old version's server looks after a block, a batch or a
swarm, or still has a session open, your new sessions use it too. The new version starts once that is over
([One server for all your sessions](#one-server-for-all-your-sessions)).

The plugin is installed for you across all projects by default; `/plugin install hpc-bridge@hpc-bridge
--scope project` shares it with a repository's collaborators instead. The same commands work from a
shell as `claude plugin …`. Adding a marketplace is a trust decision: a plugin runs with your
privileges, and this one is the repository you can read.

## Removing

```
/plugin uninstall hpc-bridge@hpc-bridge
```

That removes the plugin. To remove what it made: ask the agent for a *teardown* first if you stood up an
endpoint on an SSH facility (it removes the endpoint and the Globus token copy from the login node; `~/hpc-bridge/` and
`~/.hpc-bridge/` in your home there hold its Python environments and can be deleted after, once none of your blocks or
jobs runs there), then delete `~/.hpc-bridge/` locally, and
`~/.globus_compute/storage.db` to log out of Globus. The consent you gave can be revoked at
[app.globus.org/settings/consents](https://app.globus.org/settings/consents).

## From a clone (developers)

```bash
git clone https://github.com/globus-labs/hpc-bridge.git
cd hpc-bridge
claude --plugin-dir .            # start Claude Code with this checkout loaded as the plugin
```

`uv run` resolves the server's dependencies on first start, so no separate install step is needed; if the
server fails to start, `/mcp` shows its output.

## Reference

### Where things live on your machine

| What | Where |
|---|---|
| Globus tokens | Globus Compute's standard token store, `~/.globus_compute/storage.db` (mode 600) |
| known facilities, endpoint pins, SSH multiplexing sockets | `~/.hpc-bridge/` (local; note the dot) |
| on an SSH facility: the endpoint's Python environment and its state | `~/hpc-bridge/` and `~/.globus_compute/` in your home *there* |
| on an SSH facility: the node program your blocks and campaigns run, and its exchange token | `~/.hpc-bridge/counterpart/` in your home *there* |
| the plugin's catalog cache | Claude Code's plugin data directory |
| the socket your sessions share hpc-bridge's server by | `/tmp/hpcb-<your user id>/` (yours alone) |

Deleting `~/.hpc-bridge` makes hpc-bridge forget the clusters it discovered itself (registry facilities
are unaffected); deleting the token store logs you out of Globus.

### One server for all your sessions

On macOS and Linux, your sessions share one hpc-bridge server, a small background process: a second session, or
another MCP host with the same settings, can use the facilities the first one has connected. Each session still has its
own tools, and gives its own approvals for spending. The first session starts the server. It ends by itself five minutes
after the last session has closed, or later while it has something to look after: a block that is up or in the queue,
rows of a batch or a campaign that are out, a swarm. A swarm whose session you closed goes on while something runs on its
nodes. It closes once nothing runs there and none of its agents has made a call for 15 minutes, or at its deadline.

```
hpc-bridge daemon status          # is it running, for how many sessions, and what it looks after
hpc-bridge daemon stop            # end it; refused while it is in use, unless you add --force
```

Claude Code's plugin does not put `hpc-bridge` on your PATH: there it is `.venv/bin/hpc-bridge` in the plugin's own
folder, `~/.claude/plugins/cache/hpc-bridge/hpc-bridge/<version>/`. On another host, put `daemon status` after the
command that starts the server. The server writes its log to `~/.hpc-bridge/daemon.log`. Set `HPC_BRIDGE_DAEMON=0` for
a server in each session instead, as on Windows.

If you write a program that starts agents of its own, `hpc-bridge daemon mint-token --help` says how to give one a token
that holds it to its part of a swarm.

The server runs with the `PATH` of the session that started it. If your `ssh` configuration needs a program that only
your terminal finds (a `ProxyCommand` outside the system's directories, Homebrew's and `~/.local/bin`), name it there
by its full path.

### Optional environment variables

The defaults are right for almost everyone. Set a variable where hpc-bridge's server starts, then restart:

- **Claude Code** (the terminal, the desktop app or an IDE extension): the `env` block of a `settings.json`, either
  `~/.claude/settings.json` for every project or `.claude/settings.local.json` in one. The desktop app and the IDE
  extensions start the server with a minimal environment, so a variable exported in your shell reaches it only when
  you start Claude Code from that shell.

  ```json
  { "env": { "HPC_BRIDGE_REACH": "1" } }
  ```

- **Codex, Pi, Hermes and other hosts**: the server's environment in that host's MCP configuration; see
  [Other MCP hosts](other-hosts.md#turning-on-the-reach-tools).

| Variable | Use |
|---|---|
| `HPC_BRIDGE_REACH` | `1` turns on the tools that start [batches, jobs, campaigns and swarms](batches-jobs-envs.md) (off by default; the tools that list and end them are always there) |
| `HPC_BRIDGE_SSH_USER`, `HPC_BRIDGE_SSH_KEY` | SSH login name and key when `~/.ssh/config` can't provide them |
| `HPC_BRIDGE_CHARGE_FACTOR` | your allocation's service-unit rate per node-hour, for one facility: the session's spend is then its node-hours × that rate, until the session also spends on another facility (unset by default: the spend is in the unit the terms named, never 0 once a block has been seen up; set `0` for a machine that does not meter) |
| `HPC_BRIDGE_SYNC_WAIT_S` | how long a command blocks before it becomes a background task you can poll (default `120`) |
| `HPC_BRIDGE_MAX_TASK_S` | a cap on one task's runtime, in seconds: on a billed block the task is killed there; on the free login node hpc-bridge only stops waiting for it (default: the block's walltime, less 20 seconds) |
| `HPC_BRIDGE_LOGIN_WAIT_S` | how long the login step waits for your browser before handing you the link (default `90`) |
| `HPC_BRIDGE_STATE_DIR` | relocate hpc-bridge's local state (default `~/.hpc-bridge`). It must be a local disk, not NFS, Lustre or GPFS: where it is not (a shared home on a login node), hpc-bridge cannot count a block's cost, so it starts none and asks you to set this. Keep the path short: SSH sockets live there |
| `HPC_BRIDGE_DAEMON` | `0` gives each session [a server of its own](#one-server-for-all-your-sessions) (on by default; never on Windows) |
| `HPC_BRIDGE_SEARCH_INDEX` | point at a different facility registry (the public one is built in) |

The full reference, including developer and testing knobs, is the vault's
[Configuration](../hpc-bridge-vault/Reference/Configuration.md) page.

### Platforms

- **macOS and Linux** are supported for every path above.
- **Windows**: CI checks that Claude Code loads the plugin and connects to its server on Windows Server (x64)
  and Windows 11 on Arm. Using a facility from Windows has not been tested end to end. The SSH-bootstrap path
  relies on OpenSSH connection multiplexing, which Windows OpenSSH does not support: use a facility's own
  endpoint (zero SSH), or WSL. On Windows on Arm the plugin runs its server on an x64 Python, which Windows
  runs under emulation, because one dependency (`cryptography`) publishes no Arm build for Windows. Set
  `UV_PYTHON` yourself to choose another.
- Local development against an endpoint on your own machine: run the endpoint yourself (the Globus
  Compute endpoint daemon is Linux-only: a container, WSL or a login node) and set
  `HPC_BRIDGE_ENDPOINT_ID=<uuid>`. hpc-bridge dispatches to it from any OS rather than starting one.
  Normal use never needs this. There hpc-bridge cannot cancel blocks: a stop
  says `draining`, and a teardown only disconnects.
