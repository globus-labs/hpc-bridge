# counterpart.py

> [!abstract] Role
> The program that runs on each node of a swarm's job: the node's shell for the agent that holds it. Shipped as it is to the facility home (`~/.hpc-bridge/counterpart/`, [[swarm_nodes]] `install_cmd`) and run with its own venv's Python: the standard library at import, Academy only in `main()`. Design: [[Agent swarms]] §8, §10, D19, D20.

## What it does

- **`Node`** is its whole behaviour (the tests drive it directly):
  - **`act(action, args)`**: every call the exchange delivers, JSON in and JSON out; an unknown action or arguments that are not an object are refused. `status`, `run` (a ticket; the same `request` id again is the same ticket, run once), `poll` (state `running | exited | killed`, rc, the output's last `TAIL_CHARS` characters, `truncated`), `signal`, `reset` (one session, or every one: kills each command's process group and the processes carrying its marker, clears the session, pushes `node_free`), `renew` (its own clock: the caller's times are never read; answers `lease_until` and what is running), `end` (the lead only: it stops, so the job script exits and the job ends).
  - **Sessions:** each command runs under `/bin/sh` in a new process group, in its session's working directory and environment (saved after each command), with the marker `HPCB_SWARM_WORK=<counterpart>/<session>`; the counterpart's own settings (`HPCB_COUNTERPART_*`) and a proxy it set for itself are never a command's.
  - **`tick`:** pushes a heartbeat every `HEARTBEAT_S` (30 s) and each command's exit (with its request id); winds down at the swarm's deadline, or when no renewal has come for the dead-man time: TERM to every command (`lease_stale` for the dead-man), `GRACE_S` (120 s), kill, `node_free`, stop. The lead's stop pushes `ending` (reason `dead_man | deadline | end()`); a counterpart started past the deadline stops at once.
  - **`status`:** the lease left, what runs (commands and the work they detached: D20), per session.
- **Work and its kill:** a command's process group, plus (Linux, through `/proc`) the processes carrying its marker — what `nohup`/`setsid` detached. Never anything by uid.
- **The credential:** `read_credential` refuses a file anyone else can read; `write_secret` (run as a function task on the login node) writes it 0600 in a 0700 directory and never returns it.
- **`parse_args`:** what the job script passes (`--swarm --job --node --dir --dead-man-s --deadline --mailbox --native --scheduler [--lead]`).
- **`main()`:** reads `counterpart.json` and the credential, registers one Academy agent (JSON only: `RuntimeConfig(allowed_deserializers={JSON})`), forwards `call(name, args)` to `Node.act`, ticks every second and pushes events to the swarm's mailbox. No scheduler command runs on a compute node.
