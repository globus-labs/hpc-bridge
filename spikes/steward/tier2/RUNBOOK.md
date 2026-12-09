# Steward spikes, Tier 2 (Polaris): A8 and A9, runbook

`a9.py` is a scripted, capped run on ALCF Polaris's facility endpoint (MEP `9a947ba5-…`). **It is billed.** The plan is in
`docs/hpc-bridge-vault/Planned/Job stewards.md` (A8, A9). The model is the Polaris batch spikes' runner
(`Reference/Batch spikes Polaris 2026-11-30.md`).

## The caps (enforced in code)

| What | Limit |
|---|---|
| Project, queue | `MyProject` (put your ALCF project in `a9.py`'s `ACCOUNT`), `debug` only (the UEC builder refuses anything else) |
| A block | 1 node, walltime `00:15:00`, `min_blocks 0`, `max_blocks 1`, `init_blocks 0`: at most 0.25 node-hours |
| Blocks | b1: 1, b2: 1, b3: 2 (block 3's second is A4's expected relaunch); 4 in the session. One more → cancel all, stop |
| Hard stop | 1.0 node-hours. Every poll (≤ 20 s, 5 s after an `end()`) the IRI-observed tally is checked: at **0.9** everything of ours is cancelled and the command stops |
| Preflight | a block command refuses to start unless the tally plus its worst case (every job it may make at full walltime) fits under 1.0, and nothing of ours is live. So the bill stays under the hard stop even if the runner dies mid-block |
| Queue patience | a job of ours queued over 30 min → cancel all, stop |
| "Ours" | a job on the user's project list that is not in `check`'s baseline snapshot and not in another queue. **Submit nothing else to the project's debug queue during the session** |

## Before you start

1. **Academy sign-in** (the user, in their own terminal): `SIGNIN.md`.
2. **IRI**: `alcf-tokens login iri` in your own terminal (48 h). **Globus Compute**: hpc-bridge's login (`check` says so).
3. **Python 3.13**, the MEP workers' version: Python tasks ship as code objects (DillCode). `uv run` here gives 3.13.

```bash
cd /path/to/hpc-bridge   # the checkout (the run used a worktree, .claude/worktrees/steward-tier2)
export ACADEMY_HOME=/path/to/hpc-bridge/.claude/worktrees/_live/steward/academy-home   # the sign-in store (SIGNIN.md)
A9="uv run -q --offline --with academy-py==1.0.0 python spikes/steward/tier2/a9.py"
```

## Run order

Run one command at a time and read its verdict line before the next. Everything goes to `spikes/steward/tier2/evidence/`.
That folder is git-ignored: `a9-<run>.jsonl` holds every event, `ledger.json` the node-hours, `state.json` each
block's results, and `baseline.json` and `session.json` the session.

| # | Command | What it does | Look for |
|---|---|---|---|
| 0 | `$A9 check` | **Free.** Polaris status, IRI token, the baseline snapshot (first run only), the debug queue, MEP status, Globus login, the Academy sign-in (expiry only) and one `discover()` on the hosted exchange. It also prints each block's preflight | `academy_signin present: true`, `exchange_ok`, `python_ok: true`, preflight `ok` ×3 |
| 1 | `$A9 block1` | **A8.** One block, no steward. It probes `exchange.academy-agents.org:443` from the compute node (directly, and with ALCF's proxy env) and PyPI the same two ways. It builds `~/.hpcb-steward/venv` (0700) with `academy-py==1.0.0`, through the proxy if needed, and checks it imports from a bare environment. It writes `steward.py` and `steward.json`, then **the token task** (see below), then a smoke test: from the venv, using the token file and the chosen proxy mode, it opens a client on the hosted exchange and runs `discover()` | `a8_egress` (`exchange`/`pypi`: direct, proxy or none); `b1_verdict` with `token_mode 0o600`, `token_dir_mode 0o700`, `exchange_from_node: true` |
| 2 | `$A9 block2` | **A9, pinned pool.** A fresh pool token, `available_accelerators 4`, `max_workers_per_node 4`, and the steward started by `worker_init`. Four concurrent tasks report `CUDA_VISIBLE_DEVICES`. A leak scan on the node (A7, real): is the token in the steward's argv or environ, the worker's environ, `qstat -f`, the steward's log, or any file of the user endpoint? Is the steward a direct child of the batch shell, with the proxy variables on it only? Then, from here: find the steward (collector `started` event, else `discover()` + `status()`), `status()` ×3, and `end()` with **nothing queued**. The block should be gone (IRI, 5 s polls), and nothing should relaunch within 3 min | `b2_gpu_pins pinned_0_to_3: true`; `b2_leak_scan clean: true`; `b2_verdict` (`gone_after_s`, `no_relaunch_3min: true`, `events` with `ending`/`end()`) |
| 3 | `$A9 block3` | **A4 on the real MEP.** A fresh pool token, `max_workers_per_node 1`, the steward via `worker_init`. T1 runs (`sleep 420`) and T2 is queued behind it. `end()` should be followed by a relaunch about 60 s later (recorded). T2 runs on the relaunch, waits for its steward's `steward.up`, then **removes the token file** (`--keep-token` to skip). Then `end()` on the relaunch's steward with nothing queued: no relaunch within 3 min. Last, IRI `ls` of the user endpoint's directory every 20 s, for the idle exit (`daemon.pid` gone; ~5.4 min expected) | `b3_end_with_queued relaunch_after_s`; `b3_verdict` (`no_relaunch_after_end2_3min: true`, `uep_exit_after_last_result_s`); `b3_tasks token_removed: true` |
| — | `$A9 ledger` | Free: each job, its phase and active time, the tally, the preflights | |
| — | `$A9 sweep` | Cancel every live job of ours, through IRI, and print the tally. Ctrl-C during a block does the same | |
| — | `$A9 mailboxes [--terminate]` | The steward mailboxes on the hosted exchange; with `--terminate`, close those whose steward does not answer `status()` | run once at the end |

`check` writes the session and the baseline once: run it right before block 1. To start a new session (another day),
move `evidence/`'s files aside first. Each block command ends by waiting, at most 8 min, until IRI shows nothing of ours
live. If block 1 says `none` for
the exchange or PyPI, A8 has its answer: stop there (blocks 2–3 refuse without a ready block 1). If block 2's `end()`
does not end the job within 3 min, a task reads the steward's log (the `qdel` output) while the block is still up:
`b2_end_failed_log`. Fix that before block 3.

Expected spend: about 0.05–0.1 node-hours per block, about 0.25 in all. Wall time: each block's queue, plus about
10 min (b1), 10 min (b2) and 25 min (b3).

## The token's path (the user's choice: it travels in a Globus Compute task's payload)

- `a9.py` reads the access token from the user's sign-in store (`ACADEMY_HOME`, academy's `UserApp`). If it has
  under 6 h left, it refreshes it. It registers the token as a secret before anything else sees it.
- The token goes to the node as **the argument of the `put_token` Python task**, and nowhere else. The task writes
  `~/.hpcb-steward/token` with `O_CREAT` 0600, `fchmod`, an atomic rename and a 0700 directory. It reports the modes,
  the size and `matches`, never the value.
- It is never in a shell string, an environment variable, an argv, the UEC, `steward.json`, a log record or a file
  here. The steward reads the file (`HPCB_STEWARD_CRED` names the path); the smoke test and the leak scan read it on
  the node.
- Every record, file and library log line here passes `scrub()`, which removes the registered values and any
  `Bearer …`. That covers aiohttp's error reprs, which carry the request's headers.
- **Python tasks are rebuilt from source in a namespace of their own** (`node_fn`). Globus Compute's default serializer
  pickles a function by value. A function of this module would carry the module's globals, the secrets among them.
  The tests show this happens for a module function, and not for `node_fn`'s.
- After the run: T2 removes the file. If block 3 did not get that far, the token expires within 48 h, or remove the
  file yourself (`~/.hpcb-steward/token` on Polaris).

## The worker_init snippet

It is one line: `__hpcb_swh=$HOME/.hpcb-steward; …; mkdir -p …; HPCB_STEWARD_HOME=… HPCB_STEWARD_CRED=…/token
ACADEMY_HOME=…/academy [https_proxy=… http_proxy=… no_proxy=…] …/venv/bin/python …/steward.py --ledger-id … --collector
<id> --dir … </dev/null >>…/steward.log 2>&1 & :`.

- **It survives Polaris's template.** The MEP `json.dumps()`es the string, and the template writes
  `worker_init: {{ worker_init[1:-1] }}; <the facility's init>` as a YAML **plain** scalar. So the snippet has no `"`,
  `\`, `: `, ` #` or braces; a test renders it through that template.
- **It ends with `& :`** (A4).
- **The steward is a direct child of the batch shell.** It is one simple command before the `&`, so
  `PR_SET_PDEATHSIG` works.
- **The proxy variables are assignments on that command only.**

## Tests (hermetic, nothing is run against anything)

```bash
HPC_BRIDGE_TEST_GUARD=1 HPC_BRIDGE_STATE_DIR=<scratch> uv run -q --offline --with pytest --with jinja2 \
  python -m pytest spikes/steward/tier2/test_a9.py -q
```

## Changes to the Tier-1 steward (`spikes/steward/steward.py`)

- `HPCB_STEWARD_CRED`: the credential file's path (default `~/.hpc-bridge/steward/credential`).
- `--collector`: the collector's id per block, overriding `steward.json`.
- `end()`'s `qdel`/`scancel` output goes to the steward's log, which is how a failed self-`qdel` from a compute node
  shows.
