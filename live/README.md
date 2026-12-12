# live/ — the live facility runner

A script, no model, that checks hpc-bridge on every facility the maintainer can reach through hpc-bridge's own
functions, and records each result by date on the `facility-status` branch. It draws the README's tile there
(`tile.svg`: hpc-bridge's wordmark over one pill per facility known good) and the status page the tile links to
(`STATUS.md`). Design and decisions: the vault's `Planned/Live facility testing.md`.

**Stage 1 is free:** the `connects` level only. A facility route attaches to the facility's endpoint and detaches; a
personal route (or a cluster brought as your own) brings up the login node, runs the version, scheduler and
allocation listings there with `run_shell(shape="login")`, and tears the endpoint down. Nothing here can start a billed
block (`tests/test_live_runner.py` guards it at run time and in the source). `runs` and `full` are stage 2.

```sh
cp live/facilities.local.example.yaml live/facilities.local.yaml   # once: your SSH hosts (gitignored)
python -m live.run --dry-run                 # the plan, and which MFA connections are open; nothing remote
python -m live.run [--only crux,anvil]       # sign in where asked, in your own terminal; then it runs and commits
python -m live.run --push                    # ... and pushes facility-status at the end (a fast-forward)
python -m live.run --apply <root>/results/<sweep>.json [--push]    # publish a kept sweep (--dry-run: say what)
python -m live.run --retire crux:facility [--push]                  # take a facility or a route off the branch
python -m live.recolour STATUS_DIR           # redraw a checkout of facility-status's tile by date (the daily workflow)
```

**The tile and the status page.** One pill per facility with at least one route passing, in the manifest's order:
three depth chevrons (the deepest level any route passed lit), the facility's short name, and one mark per route — a
dot for the facility's own endpoint, a block cursor for your own endpoint over SSH. A mark is solid accent for a pass
within 30 days, solid and darker within 90, hollow when older, a coral ✕ when the route's last check failed, a dashed
outline when not checked yet; a skipped check (not signed in) changes nothing. STATUS.md has the tile, a one-line key,
then one section per facility A to Z: a row per route and level checked (when, the result, what that proved), "Try it"
(`connect to <short>`), "You need" (each route's line from `facilities.yaml`), the levels not checked yet, and a
footer with the hpc-bridge version of the latest results. Both are drawn from the facility documents alone (which
carry the manifest's short name, `org` and needs lines), so the daily redraw needs neither the registry nor the
manifest; the tile, which ages, is redrawn daily, and STATUS.md changes only with the results.

**The branch is public, so what is published is an allow-list** (`public.py`): a result's reason is a step and a
failure kind from a fixed vocabulary, its evidence strict values only (versions, counts, hpc-bridge's own phases), a
needs line only the manifest's own (reviewed, one line, no markup, address, path or link), and every file on the
branch is checked against it before a commit — the tile and STATUS.md must be exactly what the documents draw, and
nothing else may be there (an old badge's JSON included). Nothing hpc-bridge or a facility printed is copied in;
that stays in the local log. A document a newer checkout published passes through untouched unless this run changes
it; if it would, and this checkout does not know all of it, the run stops: update the checkout.

**Origin's `facility-status` is the source of truth.** A sweep resets its worktree to it and puts only its own results
on top (the later sweep wins), so a result removed there by hand stays removed, and the commit always fast-forwards.
A sweep run without `--push` is set aside by the next one; every run ends by listing each saved sweep origin does not
have yet, with the `--apply` command that publishes it. A sweep keeps every facility and route already on the branch,
whatever this checkout's manifest lists (an older checkout never wipes a newer one's results); `--retire` is the one
way a facility or a route leaves, and the files on the branch are always exactly what its documents imply.

| File | What it is |
|---|---|
| `facilities.yaml` | the facilities, committed: public facts only (registry id, routes and sign-in kinds, levels; the short name, `org` and each route's needs line STATUS.md shows) |
| `facilities.local.yaml` | yours, gitignored: `ssh_host`, `accounts`, `gpu` per facility; `scrub` |
| `run.py` | the CLI: plan, sign-in round, sweep, results |
| `connects.py` | the `connects` level over hpc-bridge's functions |
| `signin.py` | the sign-in round, on your shared SSH sign-ins |
| `public.py` | the allow-list the public files are built from and checked against |
| `scrub.py` | the scrub of the local log and the terminal |
| `status.py`, `tile.py`, `recolour.py` | the results, the tile and STATUS.md (stdlib only) |
| `branch.py` | the orphan `facility-status` branch, in its own worktree |

**The runner shares your open SSH sign-ins.** Its hpc-bridge keeps its sockets in `~/.hpc-bridge/cm`, where your ssh
config keeps your MFA facilities' masters (`HPC_BRIDGE_SSH_CONTROL_DIR`; `--ssh-control-dir` names another dir), so a
connection you already opened is used, and for one that is not open the runner prints your own `ssh <alias> true` when
your ssh config keeps that master there at least 8 h (`--sign-in-min-hours`), else hpc-bridge's pre-auth line for the
same dir, kept 24 h, so no sign-in expires mid-sweep; one already open that your config keeps less is pointed out,
with how to open a longer one. A teardown never closes a shared master. hpc-bridge from before PR #322 ignores the setting and keeps its sockets in the runner's state dir:
the runner says so, and its sign-in lines then open masters there.

Ctrl-C stops a sweep after the route in flight, whose teardown still runs: while a teardown runs, the runner reads
the terminal itself, so its ssh is not killed with it, and a Ctrl-C typed then stops the sweep once the teardown is
done (Ctrl-\ still quits at once). A run in the background leaves the terminal alone, and so does git (which never
prompts: a push that needs you to authenticate fails fast and says how to publish later). What finished is written. Everything else the runner keeps is under `<root>` (`hpcb-live` in your user cache, or `--root` /
`HPC_BRIDGE_LIVE_DIR`; never inside `~/.hpc-bridge`): hpc-bridge's state and plugin data (`HPC_BRIDGE_STATE_DIR`,
`CLAUDE_PLUGIN_DATA`), the `facility-status` worktree, each sweep's results and its raw log (local only).

The live-agent tier, which drives a model and costs money, is `agentic/`; it stays separate.
