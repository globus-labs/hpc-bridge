# node_install.py

> [!abstract] Role
> The node program's install in the facility home, `~/.hpc-bridge/counterpart/`: what every mode that starts the [[counterpart]] on a facility lays down first, over the free login shape. It builds the install's command and writes the exchange credential; where the command runs (which login session) and how a lost or slow install is retried are the caller's — [[swarm_sched]] `install(app, exchange_url, session)`, in a swarm's own session (`lay_down`) or the stewards' (`_hpc-bridge-steward`, [[stewards]] `place`). Moved unchanged out of `swarm_sched` (the job stewards' step 2; [[Job stewards]]).

## What it does

- **`install_cmd(cfg)`**: one POSIX command for the login shape. It makes the directory (0700, `umask 077`); writes `counterpart.py` from the shipped file (`shipped()`: `hpc_bridge/counterpart.py` as it is, sent base64) only when its sha256 differs; builds a venv with `ACADEMY` (`academy-py==1.0.0`, the same pin as `pyproject.toml`: bump both, then `uv lock`) once, ON THE LOGIN NODE, with the user's `uv` and a Python >= 3.10 — PyPI direct, then once more through the facility's `node_proxy` when it names one (the proxy set for that build alone), marked `.ready` only when whole, its log in `venv.log`; and writes `counterpart.json` (`cfg`). One install at a time per facility home: where the login node has `flock`, a second waits for the first's lock at most a login task's ceiling (`_lock_s`). Last, it prunes what block stewards leave under `jobs/` (a log and a marker per block job, [[stewards]] step 4) older than 7 days (`PRUNE_JOBS`). It answers `HPCB_CP_READY` — only once the `counterpart.py` in place hashes as the shipped one — or `HPCB_CP_FAILED` and why (`counterpart.py not written`: a write cut short, a missing `gzip`, a full disk, an older file left in place; any `.new` removed; review round 2 of the stewards).
- **`node_config(app, exchange_url)`**: counterpart.json — the exchange, and the facility's `node_proxy` (its details or catalog entry) when it names one, which only the node program's own traffic uses. Nothing in it is a job's own: the file is one per facility home, rewritten by every install, so a job's settings (a swarm's ids, its deadline, and the role) are on its job script's command line.
- **`write_credential(app, tok)`**: the exchange token into `credential` (0600, in the 0700 directory) by a **function task** on the login shape (`GlobusRunner.submit_function`: [[counterpart]] `write_secret`, sent as its source, the token its argument), never in a shell's text, where another user's `ps` on the login node would show it. Its result is waited on 120 s.
- `COUNTERPART_DIR` (`.hpc-bridge/counterpart`, relative to the facility home) is also where a swarm's job script runs the program from (`__hpcb_cp`, [[swarm_sched]] `job_script`).

> [!warning] The command is pinned byte for byte
> `tests/test_node_roles.py` holds the command main built before the move (with a stand-in shipped file), with and without a proxy. A change to the install is a change to every facility home's directory: make it on purpose, and update the pin with it.

## See also
[[counterpart]] · [[swarm_sched]] · [[runner]] · [[Agent swarms]] · [[Job stewards]]
