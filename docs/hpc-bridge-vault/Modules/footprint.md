# footprint.py

> [!abstract] Role
> hpc-bridge's own footprint on the login node, **measured there**: the processes of its endpoint, by role, from one read. Pure: the script and its parser; [[server]] runs the read and puts it in its answers.

## Why

The value-study pilot (2026-12-16, `Planned/Value hypotheses - pilot 2026-12.md` on the pilot's branch): an agent told the user "the only thing left running is a small process on the login node" while 8–12 processes of hpc-bridge's endpoint ran there (its H9; product finding 4). Nothing in hpc-bridge's answers said how many, and the skill itself called the endpoint "a free login-node process". An endpoint hpc-bridge stands up over SSH stays on the login node between commands by design (reuse needs no SSH) — so hpc-bridge says what it leaves there, and the skill tells the agent to repeat that, never to estimate.

## What it does

- **`script(endpoint_id)`** — one read on the node: `ps -U <uid> -ww -o pid=,ppid=,args=` (this user's processes, each command line on one line), then awk. The endpoint's processes are those whose command line names its id (the manager's process title `Globus Compute Endpoint *(<eid>, <name>)`, each user endpoint's `… (<uep>, uep.<eid>.<uep>)`, each launch shell's `~/.globus_compute/uep.<eid>.…/submit_scripts/…`) and everything under them. A role comes from a process's own command line where it has one — `manager`, `uep` (user endpoint), `interchange` (parsl's `HTEX interchange` title), `pool` (`process_worker_pool`) — else from its parent's, resolved first (a recursive awk function): a pool's children are the pool's own processes (its workers, its resource tracker), a worker's child is a **command** it runs, whatever a command starts is that command's; a `submit_scripts/` shell is a launch shell; anything else under the endpoint is `other`. The read's own shell (`$$`) and everything it started are never counted — over the login shape the read is itself a command under a worker. Its one line: `HPCB_FOOTPRINT node=<uname -n> processes=… managers=… user_endpoints=… interchanges=… worker_pools=… pool_processes=… launch_shells=… other=… commands=…`. `processes` is everything but the commands, which end with their work. The id is checked (hex and dashes) before it is spliced.
- **`parse(stdout, at=None)`** → a `LoginFootprint` ([[models]]; the last such line, every field a count) with `read_at` (ISO UTC) and `words`; None when the read printed no line.
- **`said(fp, now=None)`** — `fp` with its words rendered NOW from its `read_at` ("read 40 s ago", "read 3 min ago"; review round 2 of #386, C4): every answer says a read through it, so a held read is never "just now". `parse` renders through it too.
- **The read is capped** (P1): its `ps` runs through `__hb_capped` within `READS_S` (3 s), and a table read that fails or is cut prints no line at all — never a count of 0.
- **`words(fp, when=…)`** — one sentence, as measured: "hpc-bridge's endpoint runs 10 processes on login02 (read just now): the endpoint's manager, 1 user endpoint, 1 interchange, 1 worker pool (4 processes), 3 launch shells" (+ "; 1 command running there besides"), or "no process of hpc-bridge's endpoint is running on …".

The pilot's own endpoint (one-worker login shape, no compute block) read 10: the manager, its login user endpoint and interchange, three launch shells, the pool with its resource tracker and two `spawn_main` processes. A compute block's user endpoint and interchange add two while one is wanted; an env build's user endpoint adds its own tree; after the 2026-12-16 upgrade an endpoint stood up before also keeps its old login user endpoint until it restarts ([[shapes]] `LOGIN_WORKERS`) — all are counted, since all carry the endpoint's id.

## Where it is read and said

[[commands]] `_login_footprint` / `_with_footprint`: one internal read over the free login shape when it is already up — never bringing it up, never a sign-in — sent only while a login worker is free and bounded to 4 s, and held for a minute, a failed read too (review round 1 of #386, F1). On the login node up (`connect_facility`, `ensure_endpoint_up(shape="login")`), `status` with no id (which never waits: what is held, else "not read just now" and a read for the next answer), and `stop_endpoint` (a fresh read within what is left of the stop's budget: "Left on the login node: …"). The teardown reads it over a shared connection already open on the endpoint's node only, checking the node again ([[facility-remote]] `RemoteEndpointCLI.footprint`, F3): "Read after the teardown: …". A facility's own multi-user endpoint has no login node of ours: never read there. Where a read was possible and none came back, the answer says it was not read. The skill's line: repeat `login_footprint.words` from the latest answer that has it; no `login_footprint` means nothing was read.

Proof: `tests/test_login_footprint.py` builds a process tree shaped like the endpoint's (its titles set with `exec -a`, as setproctitle sets the real ones), runs the read for real, and checks every place it is said — through the real `stop_endpoint` tool too, with both workers busy (nothing sent, nothing waits) and the stop's budget spent; `tests/test_one_master_after_preauth.py` the teardown's read over a fake `ssh`.

## See also
[[server]] · [[facility-remote]] · [[shapes]] · [[Cost control]]
