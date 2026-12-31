# daemon

> [!abstract] Role
> One hpc-bridge session for every client of this user on this machine (Wave 3C-3a, decision D3). An MCP host still starts `hpc-bridge` once per client. That process is now a thin **shim**: it finds the local daemon or starts it, and passes the host's MCP messages through. The **daemon** owns one [[core]] `Core` and serves each shim as a client of its own. Strict mypy; until it serves it imports the standard library, [[config]] and [[state]] alone.

## How they meet

At a Unix socket, `<base>/<state>-<settings>/d.sock` (`Place`). `<base>` is `/tmp/hpcb-<uid>`, or `HPC_BRIDGE_DAEMON_DIR`. The two names are digests, so the path is short however deep the state directory is: at most 96 bytes (`PATH_MAX`; macOS takes 103).
- **`<state>`**: the real path of the state directory.
- **`<settings>`** ([[config]] `session_settings`): everything the one session takes from its environment. That is every `HPC_BRIDGE_*` and `GLOBUS_*` variable (the account, the machine, the exchange, …), stewards and telemetry as they are read, `HOME`, the ssh agent, the proxy and certificate variables, `KRB5CCNAME`, and whether the client runs over ssh. A relative path means the client's own directory, so it is made absolute first. Clients that differ in one of them get a daemon each, so one client's work is never billed to another's account. What is a client's own is left out, and its `hello` carries it: `HPC_BRIDGE_REACH`, `HPC_BRIDGE_ENVELOPE_MAX`, `HPC_BRIDGE_OMIT_INSTRUCTIONS`.
- **`PATH` is not in it**, because each version's own environment puts itself in `PATH`, and a new version's client must find the old one's daemon. So a daemon runs with the `PATH` of the client that started it, with `~/.local/bin`, `/opt/homebrew/bin` and `/usr/local/bin` added at its end ([[config]] `daemons_environment`): an app that macOS starts has none of them, and another client's ssh may need a `ProxyCommand` from there. The three settings that are each client's own are not passed on to it.

The directories are 0700 and the socket 0600. `Place.check` looks at them before every bind and connect: no symlink, this user's own, closed to others, and no parent that another user could swap them under (`config._unsafe_parent`). `Place.make` looks at the directory of all daemons before it makes this one's in it, so a link that another user planted in `/tmp` is never followed. The socket is made under the umask 077 and then set to 0600: the umask is the whole process's, and one that took the owner's x too would take it from a directory another thread makes at that moment.

```mermaid
sequenceDiagram
    participant H as MCP host
    participant S as shim (hpc-bridge)
    participant D as daemon
    H->>S: starts it, on stdio
    S->>D: connect to d.sock (starting the daemon under daemon.lock where none answers)
    S->>D: hello: wire_version, code_hash, reach, envelope_max, instructions, cwd, token
    D->>S: hello_ack: ok, wire_version, code_hash, pid, upgrade_pending, leaving (or reason, notice)
    H->>D: MCP, as it is, in both directions
    H->>S: closes stdin
    D->>D: this client's calls are cancelled, Core.release_client
```

`token` is always null: it is kept for the workers' tokens (Wave 3C-3b).

## Two locks

- **`daemon.lock`** in the state directory: held by the one shim that starts a daemon, which writes into it which one (`Place.dir`'s name). A hundred shims at once start one. It is the whole state directory's, so a shim never holds it while it waits for an answer: under it, it only looks whether a daemon runs (`Place.alive`), and starts one where none does.
- **The lock on the socket's directory**: the daemon's for as long as its process runs, however it ends. `Place.alive` tries it shared, so two that look (`hpc-bridge daemon status`, twice) do not take each other for a daemon. A socket that does not answer is only cleared away once that lock is free. The daemon removes only a directory it still holds (`Place.held_by`), never the next one's. So a daemon that is slow is never replaced beside its back, and one that was killed is replaced at once. The new one takes over the dead one's swarms by its pid ([[ledger]]).

`_start` runs `python -P -m hpc_bridge.daemon <dir>` in a session of its own, with its output in `<state dir>/daemon.log` (0600; at 1 MiB the next daemon moves it to `daemon.log.1`). It gives the daemon 60 s to listen (`BIRTH_S`), because a daemon first binds the facility that `HPC_BRIDGE_MACHINE` names, as a server of the client's own would. A client that finds another one starting that daemon (`daemon.lock` names it) waits as long; any other wait ends after 20 s (`START_S`). A client waits 80 s at the longest, all in all, and starts two daemons at the most (`STARTS`): one that ends as soon as it is met would do so again. That is so where the shim runs from a checkout and the daemon (`-P`) from the installation, so each is of another version than its client.

## When there is none

`NoDaemon`: the client's process is the server itself, as before there was a daemon, and says why on stderr. That is so on Windows, with `HPC_BRIDGE_DAEMON=0` or `--no-daemon`, with a state directory on a network filesystem or without file locks, with a directory of daemons on a network filesystem, where the socket's directory is not safe, where none answered within 20 s (`START_S`, counted from the end of another client's start), and where the one it started did not listen, or ended at once twice. The shim has read nothing of the host's by then, so nothing is lost.

`Refused`: a daemon of an incompatible `wire_version` is in use. There is no second server then: the shim answers the host's first request with an error that says what to do (`_tell_the_host`).

## A connection

`Daemon._serve` gives each connection its own FastMCP server on the shared `Core` ([[server]] `build_server(core, reach=, envelope_max=, instructions=)`), over the SDK's stdio transport with the socket in place of stdin and stdout (`_Lines`). Progress notifications and cancels pass through, because the shim never reads what it carries. When the shim goes, the SDK cancels that connection's calls and the lifespan releases its client. The others notice nothing.

## When it ends

`Daemon._stay` ends it with no client and no obligation for `IDLE_EXIT_S` (300 s; `HPC_BRIDGE_DAEMON_IDLE_S`). It also ends on `hpc-bridge daemon stop` and on SIGTERM, and never because a client left. It then ends its process itself (`_serve_all`, `os._exit`): `asyncio.run` would wait for every thread, such as one that waits for the browser of a user who left, and the next client for that.
- **Obligations** are [[core]] `Core.obligations()`: compute blocks up or on their way, blocks given up at a switch of terms whose jobs are still to end, commands out, the swarms this process runs, jobs being submitted, campaigns with something out, and background work with an end (a batch's loop, a teardown). A job that `submit_job` has sent is none: it runs without a server.
- **None of them holds it for good.** A node job counts at the latest until its walltime or its deadline has passed (`BlockDriver.outlived`): the scheduler ends it there, and nobody may be able to read the scheduler any more (the sign-in expired). A block behind Globus Compute counts for its walltime after it started; one nobody has seen up, for a day in the queue as well. A swarm counts until its deadline and its walltime have passed ([[swarm_sched]] `swarms_out`), whatever its row says and whether its loop runs or not. A campaign counts for what it has out (a block that can bill, a row), and never past its deadline: nothing may ever close it (`work_queue.campaigns_out`). A loop that has no end of its own, and what it starts, is never work to stay for ([[reconciler]] `standing`). Background work (a command's or a batch row's wait for its answer) counts for as long as a block can run and an hour after, or for an hour after it began. Nothing brings a new block up with no client: the user's yes to a batch's next block, and a campaign's, go with the client that gave them. A ledger that another process is writing to counts as work; a damaged one does not.
- **A closed session's swarm** is looked after like any other: the daemon renews its nodes while something runs on them. With no call of its coordinator or of any worker for 15 minutes and nothing running, the tick drains it (D14, [[swarm_nodes]] `COORDINATOR_LAPSE_S`, `_active`), long before a deadline that may be 47 h away. A server of the session's own ended with it, and its swarm's nodes then ended themselves at their dead-man time.
- With no client, nobody asks what became of the session's own node jobs, so the daemon does, once a minute (`Core.look_at_blocks`). It only reads (`BlockDriver.advance(submit=False)`): a client that leaves while its block's submit is on its way may leave a block with no job, and a look must not start a billed one for nobody. A block behind Globus Compute counts until the clock says it is gone ([[warmth]] `block_stands`).
- **Another version.** `code_hash` is a digest of the installed package. A client whose hash differs finds the daemon free, and the daemon ends for it at once; or in use, and is served by it, with `upgrade_pending` set. The daemon then ends as soon as its clients and its obligations are gone, without the 300 s. Until then it runs the version it started as: it loads every module, the guidance and every script it sends to a node before it listens (`_load_all`), since an update in place changes the files under it. Two things it still takes from the disk as it is then: the process that renders a facility's template ([[template_render]] runs its own file), and a library that a later call is the first to import.
- **Its socket** is made again if it is gone (what cleans `/tmp` may take it after days). If its whole directory is gone, the next client starts another daemon in a new one: this one serves the clients it has, and ends once they and its work are gone. `hpc-bridge daemon` cannot reach it any more; SIGTERM to its pid, which `daemon.log` names, ends it.

## `hpc-bridge daemon status|stop`

`cli`: about every daemon of the state directory (`--state-dir`), one for each set of settings. `status` shows the pid, the socket, the clients, the work, the code and whether an upgrade waits. `stop` is refused while the daemon is in use, unless `--force` is given: the clients then lose their server, and what runs on a facility runs on until hpc-bridge starts again and takes it over. Both ask over the same socket, with `control` in the hello, whatever the version of either side. A notice that tells the user to run one gives the whole command ([[config]] `daemon_command`), since a plugin's script is on no PATH.

> [!warning] The shim must stay light, and the daemon must never wait before it counts a client
> A hundred shims start at once, so nothing at this module's top may import MCP, pydantic or [[server]] (`test_the_shim_loads_nothing_heavy`). And `_connected` counts a client in before its first await: a daemon that decided to end in between would drop it.

> [!warning] Tests turn it off
> `tests/conftest.py`, `agentic/tests/conftest.py` and the harness's operators (`--no-daemon`) keep each server in its own process, so no test leaves a daemon behind. `tests/test_daemon.py` turns it on, in a directory of its own, and kills what is left.

## See also
[[server]] · [[core]] · [[reconciler]] · [[state]] · [[config]] · [[Configuration]] · [[Session continuity]]
