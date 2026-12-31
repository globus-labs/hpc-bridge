# Troubleshooting

Most problems announce themselves in the agent's own words. This page says what each one means and
what to do. The phrases in bold are the ones hpc-bridge itself uses, so you can match them. Anything
not covered here: [open an issue](https://github.com/globus-labs/hpc-bridge/issues). The agent can draft one
for you: it shows you the whole draft, with usernames, accounts, job ids, hostnames and anything like a
credential replaced by placeholders, asks before it adds hpc-bridge's recent notices, and posts nothing
without your yes.

## First contact

**"NO ACCOUNT at this facility"** (facility-run endpoint). The facility's endpoint could not map
your Globus identity to a local account. It is terminal: no retry changes it, nothing was started or
billed. You need an account on that machine with your Globus identity added to the endpoint's
mapping; ask the facility's support and quote the identity the agent shows. If you have an account
but logged in with a different, unlinked identity, log out of Globus in your browser and log in with
the one the facility knows; see [The Globus login](login.md).

**The agent gives you an `ssh` command, or asks for a one-time code.** A facility that requires a password,
or a TOTP or Duo passcode, at SSH login is asking for it. Run the command in your own terminal and type it
there; the session continues over the connection it opens. If you cannot, and the facility takes a one-time
code, give the agent the current code from your authenticator: it is single-use and expires within a minute.
The agent must never ask for a *password*; if it does, see below.

**"UNKNOWN HOST KEY for <host>"**. hpc-bridge connects only to hosts your own `ssh` already trusts.
Open your own terminal, run `ssh <user>@<host>` once, check the fingerprint the facility publishes and
accept it, then ask the agent to connect again. If the message says the key *changed*, stop and check
with the facility before accepting anything. Nothing was started or billed.

**"NO SSH ACCESS to <host> as <login name>"** (SSH bootstrap). The login node refused your SSH. The
message names the login name that was tried and where it came from. You need an account there and
key-based SSH: put the host's `User` and `IdentityFile` in `~/.ssh/config`, or set
`HPC_BRIDGE_SSH_USER` and `HPC_BRIDGE_SSH_KEY`, and connect again.

**"CANNOT REACH <host>"**. The login node did not answer at all: wrong host name, no network or VPN,
or the facility is down. Nothing was started.

**A request to run an `ssh` command in your own terminal** (the agent calls this pre-authentication).
The facility needs a password, which the agent never handles (a one-time code is different: see above).
Run the command it gives you in your own terminal; it opens a session hpc-bridge then shares, and the
connect continues with no further prompts.

**The login link fails when opened**. It is single-use: if the page already said you could return,
the login has completed and you can just carry on. If it has expired, the agent issues a fresh one.

**"No facility connected"**. The agent tried to run a command, start a block or read the login node
before connecting to a facility. Nothing was started. It should call `connect_facility` first; if the
message says a connect only *proposed* a configuration, review that proposal with the agent and let
it finish the connect. If it says a connect is **waiting on a one-time login**, finish that first: give
the agent the current one-time code, or run the `ssh` command it shows in your own terminal, then let
it connect again. Connecting again before that only repeats the failed login.

**"could not build hpc-bridge's endpoint venv for <path>"** (SSH facility). Each time hpc-bridge starts the
endpoint it checks the Python environment it keeps on the login node (under `~/hpc-bridge/`), and builds a new one
when it is missing or broken. This time the build failed; the message ends with the build's own last error line: no
network to PyPI (or to astral.sh when `uv` is being installed), a full home quota, or a home directory hpc-bridge
cannot write to (`Permission denied` creating `$HOME/hpc-bridge`, the default place: set `HPC_BRIDGE_REMOTE_VENV` to a
path you can write). When the filesystem had no room for it ("Disk quota exceeded", "No space left on device",
"Read-only file system") where the environment is built, the message says so and names `venv_dir`: the environment is
thousands of files, more than a home directory with a file-count quota allows (TAMU ACES allows 10,000). When the
write that failed was somewhere else (`uv` keeps the Python it downloads under `~/.local/share/uv`, in your home), the
message says moving the environment would not help: make room there. For a cluster you bring, give `venv_dir` with
its settings, a directory on a larger filesystem the compute nodes also see, such as your scratch space
(`/scratch/{user}/hpc-bridge`); on a registry facility, `HPC_BRIDGE_REMOTE_VENV=<that directory>/gce-venv`. The
message says where the failed build is kept (`<path>.failed.<time>`), if anything of it was made: remove it to give
the quota back. The environment that was there before is left as it was. Fix the cause and connect again. A login
node with no internet can still be used: put a venv with `globus-compute-endpoint` and `texttable<1.7.2` at
`HPC_BRIDGE_REMOTE_VENV` yourself (same endpoint version and Python as your client); hpc-bridge uses it when it passes
the same check, and when it does not, the message says why it was not used.

**"this node's uv (…) is too old to build hpc-bridge's venv"**. The login node's own `uv` predates
`uv venv --relocatable` (0.2.31). Upgrade it (`uv self update`, or a newer site module), or remove it from your PATH
there so hpc-bridge installs its own into `~/.local/bin`, and connect again. Nothing was started.

**"<path> exists and is not a venv"**. Something other than a Python environment sits where hpc-bridge keeps its
own; hpc-bridge never replaces it. Move it, or set `HPC_BRIDGE_REMOTE_VENV` to another path, and connect again.

**"another bring-up put a venv at <path> first, and it fails its check"**. Two sessions built the environment at the
same moment and the other one's arrived first but does not work. Connect again; hpc-bridge builds a working one.

**"checking hpc-bridge's endpoint venv … timed out"**. The login node's filesystem was too slow to answer within a
minute. Nothing was changed; connect again shortly.

**"this endpoint was started with a different env_setup"**. The facility's `env_setup` (or `venv_dir`) was changed,
but the endpoint was already running and is being reused. The next block or job takes the current setup; the endpoint
and its login-node commands keep the old one. If those fail, or you changed `venv_dir`, ask the agent to tear the
endpoint down and connect again.

**"no working globus-compute-endpoint venv of hpc-bridge's"** (teardown). A teardown never builds an environment.
It runs the endpoint's command in the environment the endpoint was started with, even after a reconnect changed
`env_setup`, and none under `~/hpc-bridge/` answered. Your blocks' jobs were cancelled; stop the `globus-compute-endpoint`
process on the login node yourself, and the next connect builds a fresh environment.

**"The user's Globus consent to the Academy exchange is needed"** (a compute block or a campaign on your own endpoint).
Your commands travel to the block through the exchange, and you have not given the consent for it. Open the link the
agent gives you; the agent then makes the same call again. Nothing was submitted or billed.

**"the facility's compute nodes cannot reach it"**. The registry says these nodes cannot reach the exchange, so no
block or campaign is offered. Ask the agent to run the work as a batch job (`submit_job`), or use the facility's own
endpoint if it has one.

**"hpc-bridge counts each of its jobs in its ledger before it submits it"**, with "cannot live on … a network
filesystem" (and the spend question says a yes would start nothing). Your state directory (`~/.hpc-bridge`) is on NFS,
Lustre or GPFS, as a home on a login node usually is. Set
`HPC_BRIDGE_STATE_DIR` to a local directory, where the agent's server starts, and restart.

**"An older hpc-bridge's block … is on record"**. You upgraded while a block of the older version was still up. This
version does not cancel or reuse it. Run the cancel command the message gives. A teardown of the endpoint normally ends
the block too, but hpc-bridge cannot confirm it, so check with the command it shows. If you use the same endpoint from
another computer, upgrade hpc-bridge there too: once this version has set the endpoint up, it refuses an older
version's compute commands, with an error that says "upgrade hpc-bridge". Its login-node commands still work.

## While a block is starting

**"The block's job … is queued"** (your own endpoint) or **"allocating nodes"** (a facility-run endpoint) is a normal
queue wait; the agent polls. Two variants are not:

- **"Not a queue wait: fix the config/partition"**: the scheduler refused the request, usually a
  partition or account the facility does not accept. Change it and try again.
- **"NO LONGER transient"** after repeated **"refused as TRANSIENT"**: another session using the
  same Globus identity is starting or holding an endpoint at this facility, or the facility's
  endpoint manager is wedged. End the other session or wait a few minutes.

**"reports OFFLINE"** on a facility-run endpoint. The facility's endpoint is down. Only the facility
can restart it.

**"the stored Globus login no longer works (expired or revoked)"**. Globus refused to renew the login stored on
this machine: it was revoked (for instance at app.globus.org) or it has expired. Every command and every block start
fails until you log in again, and a connect to a facility-run endpoint may add that the facility template was not
readable. Nothing is wrong with the facility, its configuration or the partition. Ask the agent to force a fresh
Globus login (`authenticate(force=True)`), complete it in the browser, then carry on.

**The block's job ends with "has no Python 3.10 or later to run the node program"**. The compute node's own Python is
too old, and there is none for its CPU type in your home. hpc-bridge puts one there when the login node needs it too, so
this happens where the two differ: a login node with a newer Python than the compute nodes, or x86 login nodes with Arm
compute nodes. Run `uv python install 3.12` on a login node of the compute node's type and start the block again:
hpc-bridge finds that Python and records it. Or choose a partition whose nodes have a newer Python.

**"never reached the Academy exchange"**. The job runs, and bills, but its node program could not connect, so no command
can go to it. The compute nodes most likely have no way out to the internet. Stop it (`stop_endpoint`), read what the
job wrote in the directory the message names, and ask the facility whether nodes need a proxy. Another block would most
likely do the same.

**"hpc-bridge's node program is still being installed"**. The first block on a facility puts the program in your home
there, and a Python for it where the system's is too old. Nothing bills until the job is submitted; wait, or call again.

## During and after work

**A command comes back "running" with a task id**. It is still going; the agent polls it. This is
expected for anything longer than about two minutes.

**"ORPHANED"**. The endpoint went away while a task was pending, so the task's result is lost.
Reconnect and run it again.

**Stop reports "draining"** on a facility-run endpoint. That is the honest final state; the
facility's idle timeout reclaims the block. On your own endpoint it means a job is not confirmed gone: ask the agent to
stop again, or use the command it gives. See [Costs and stopping](costs-and-stopping.md).

## The agent has no hpc-bridge tools

The plugin's server did not start. Claude Code may show it as **`Failed to reconnect to plugin:hpc-bridge …
CONNECTION_CLOSED`**: the server stopped as it started. Look at the server's error output in `/plugin` (its
**Errors** tab) or `/mcp`. The usual cause is `uv` not being found by the process that starts the server: the message there reads
**"'uv' was not found on PATH or in the usual install locations"**, and the fix is to install `uv` or
symlink yours into `~/.local/bin`, then `/reload-plugins`. `uv run` resolves the server's Python
dependencies itself, so a dependency error shows in the same place.

On Windows on Arm, a **`Failed to build cryptography`** error there means the server ran on an Arm Python,
for which that dependency has no build. The plugin picks an x64 Python by itself unless `UV_PYTHON` is set;
set it to `cpython-3.13-windows-x86_64-none`, or unset it, then `/reload-plugins`. To see the error
outside Claude Code, start the server by hand from the plugin's folder:
`uv run --locked --extra integration hpc-bridge` (it waits silently when it works).

**"no shared daemon for this client, which gets a server of its own"**, in the server's error output, is not a failure.
The session works, with a server of its own. The words after it say why: a state directory on a network filesystem, for
instance, or a `/tmp/hpcb-<your user id>` that others can write to.

**"the hpc-bridge daemon that runs here … is of a version this one cannot talk to"**. You updated hpc-bridge while the
old version's server still has a session open or work to look after. Close the other sessions and let the work end, or
end that server with the command in the message. What runs on a facility goes on, and the new server takes it over. See
[One server for all your sessions](install.md#one-server-for-all-your-sessions).

**"the daemon … ended while this client was connected"**. The shared server was stopped or killed. Your blocks, jobs and
swarms run on. Reconnect with `/mcp` (or restart your host): a new server starts and takes them over. If it happens
again, the reason is at the end of `~/.hpc-bridge/daemon.log`.

## SSH multiplexing errors

**"ControlPath too long"** means hpc-bridge's local state directory is deep enough that the SSH
socket path exceeds the operating system's limit. hpc-bridge falls back to a short path on its own;
if you set `HPC_BRIDGE_STATE_DIR` yourself, keep it short.

## Too many failed logins

Facilities run intrusion protection on their login nodes. Repeated failed SSH attempts from your
address, for instance connecting several times with the wrong key, can get the address banned for an
hour. Fix the key before retrying rather than retrying in a loop.

## The agent asked me for a password

It should never. Do not provide one; end the session and
[report it](https://github.com/globus-labs/hpc-bridge/issues). Every credential hpc-bridge
uses is entered by you in a browser or in your own terminal.
