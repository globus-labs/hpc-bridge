# discovery.py

> [!abstract] Role
> The raw-SSH **login-node probe** for an **un-indexed** facility: one batched command → a *proposed* [[models|FacilityDetails]] draft the user confirms. The cache-miss path of the [[Facility catalog|catalog]] — the pre-endpoint discovery channel the [[Globus index discovery channel]] reserved, now wired.

## What it does

`discover_facility_details(target)` runs **one** batched `ssh_exec` (in a login bash, bounded by `_PROBE_SSH_S`, 120 s) over a bare [[facility-remote|SshTarget]] — just an `ssh_host` plus `~/.ssh/config` credentials, with **no endpoint and no catalog entry needed yet** — then `parse_probe()` turns the output into a `(FacilityDetails, notes)` pair. `notes` names the low-confidence fields the agent must confirm with the user — `interface` above all.

## How it works

- **One probe, framed.** `_PROBE` is a single compound bash script (one SSH round-trip ⇒ MFA-once-friendly) emitting `KEY=value` lines between `HPCB_PROBE_BEGIN`/`END` sentinels (so a login banner can't pollute the parse); multi-valued facts (`PART`/`QUEUE`/`NIC`) repeat their key. `_collect()` reads only the framed block.
- **Scheduler detection.** The probe checks `sbatch` (⇒ `scheduler="slurm"`) then `qsub` (⇒ `"pbs"`); neither ⇒ default `slurm` + a flag. This picks the queue source (`sinfo` vs `qstat -Q`) and, downstream, the [[facility-remote|scheduler template]].
- **Deterministic per-field proposers** (never model inference): `_interface()` picks the worker NIC from `ip -o -4 addr`, ranking the dedicated compute fabric (`_FAST_NIC_ORDER` — `hsn`/`ipogif`/`ib`/`hsi` over a `bond` mgmt NIC), else the single candidate — *always* flagged; `_default_partition()` (Slurm `sinfo`, among the partitions a job may name, then checked with `sbatch --test-only`: below) / `_default_queue()` (PBS `qstat -Q`) prefer a cheap `debug`/`shared`/`prod`; scratch from `$SCRATCH`/`$WORK`/`$HOME` (templated to `{user}`); `_env_setup()` returns an activate line if a **working** gce is already installed, else hpc-bridge's own short line (`_UV_ENV_SETUP` = `endpoint_venv.short_env_setup("{venv}")`, after a site `module load` when there is no uv on PATH but a uv or matching-Python module); the module's name is read from `module -t avail` by `_module_name`, which drops the terse decorations Lmod documents — an alias's `(@target)`, a `(default)` — and skips a forbidden one (`<F>`, `<NF>`); until code review 2026-12 (#14) a decorated name reached env_setup as it was, a bash syntax error. The line only activates, and hpc-bridge builds the venv over SSH when it starts the endpoint ([[facility-endpoint_venv]]); `_allocation()` detects `mybalance`/`xdusage`.
- **An existing install is checked too.** The probe's `hpcb_state` runs an entry point's `version` and its interpreter's major.minor, with bytecode writes off and each call capped at 15 s by `timeout` where it exists (a cap that hits reads "timed out", never broken). No capped step (`hpcb_capped`) starts past the probe's deadline, 30 s under its ssh bound, so a slow filesystem or scheduler costs the late facts, never all of them (code review 2026-12, slice 4 E1: the caps alone added up past the bound). A step skipped so prints `SKIPPED=<command> <arg>` on the probe's own stdout (fd 3, so it escapes a pipe or a `$(…)`), and `parse_probe` turns them into one `probe:` note, first among the notes, naming the steps and what the proposal lacks; a `sbatch --test-only` the deadline stopped is a SKIPPED step, not a `TRY` that "did not answer in time" (review round 2). For a gce on PATH (`GCE_STATE`) the interpreter comes from the entry point's shebang or a `/bin/sh` launcher's exec line (`hpcb_py`); for the keyed venv a bring-up would use (`VENV`/`VENV_STATE`, from `_probe_script`: `HPC_BRIDGE_REMOTE_VENV`, else the default `$HOME/hpc-bridge/gce-venv`, which the probe's double quotes expand on the login node — before 2026-10-29 it looked under `/home/$(whoami)`, which on NERSC is not the home) it is `bin/python`. A gce on PATH that fails, or runs another Python than the client, is passed over for hpc-bridge's own venv and never repaired (it is not ours). The proposal's note says what happens to the keyed venv: reused, repaired when the endpoint starts, refused (not a venv), or could not be checked in time. The draft is kept server-side (`AppCtx.proposed_drafts`), so `details=` may omit env_setup.
- **`{user}` templating** comes from the probe's own `whoami`, so the draft is per-user with no env var.

Reached from `connect_facility`'s registry-miss path: `_propose_or_ask` ([[connect]]) builds the bare target and returns `phase="proposed_facility_details"` (or `needs_preauth` when the host offers an interactive login — `NeedsPreauth` from `is_interactive_auth_failure`, [[facility-remote]]). Any other probe failure is a `failed` result; on `main` its notice is the raw `discovery over SSH to <host> failed: …` text — PR [#51](https://github.com/globus-labs/hpc-bridge/issues/51) (open) routes it through the bootstrap path's `_explain_provision_error` (`NO SSH ACCESS to <host> as <user>` / `CANNOT REACH`, [[Standing up the endpoint]]). The probe's error quotes the END of ssh's output (`said_end`, [[facility-base]]), since 2026-10-29: its first 300 characters were a site's pre-auth banner and ssh's post-quantum warning, so the denial after them was cut and never read as NO SSH ACCESS (the Perlmutter report, item 5).

> [!note] The full resolution ladder
> This probe is the **last rung**. After the Globus login gate ([[login]]), `connect_facility` walks an explicit `details=` → the **registry** → `facilities.json` (the local BYO cache) → probe, first hit wins — the agent never reads the cache itself; it's resolved server-side inside the one call. See the interactive diagram: **[the resolution ladder](../assets/discovery-resolution-ladder.html)** (open in a browser), which also maps where the agent can *deviate* — bypassing `connect_facility`, an inconsistent `ssh_host` key, or a fabricated `details=`.
>
> > [!note] Superseded 2026-09-03 ([#49](https://github.com/globus-labs/hpc-bridge/issues/49)): the cache used to come *before* the catalog
> > The earlier order was session → cache → catalog → probe. The registry now wins for any catalogued id — a stale SSH-era `globus1` in the maintainer's cache would have shadowed the registry's MEP entry and silently taken the SSH path. The cache serves only ids the registry doesn't know (or when the registry is unreachable).

> [!warning] Propose, don't invent
> Discovery *proposes* discovered facts for the user to confirm; it must not silently commit. A wrong `interface`/`env_setup` is caught by the [[Warmth, the canary & cold-start|canary]] (the worker never registers), so the draft is **checkable, not trusted** — elicit → propose → confirm → validate.

**What each partition hands out (2026-10-24, [[Resource requests]]).** The probe also prints `PSHAPE=` (`sinfo
-o '%P|%c|%m|%G'`), `SELECT_TYPE=` / `SELECT_PARAMS=` and the cluster's memory cap `CONF_MAXMEMPERCPU=` / `CONF_MAXMEMPERNODE=` (`scontrol show
config`: a partition with no cap of its own falls back to it — review round of #253), `PDETAIL=` (`scontrol show partition
-o`) and `QOS=` (`sacctmgr -nP show qos format=Name,MaxTRES,MaxTRESPU`), each capped by `hpcb_capped`; on PBS only
(not on a Slurm site's slurm-torque wrappers) `PNODE=` (`pbsnodes -a`, counted on the login node: one row per node shape
— ncpus, mem, ngpus, sharing, queue, and last the node `state` that keeps it from running a job (down, offline,
`state-unknown,down`…; empty for a node that can, so busy and free nodes share a row) — with its count; such nodes shape
no queue and count in no queue's size, and a listing with none that can run a job leaves every queue's shape unknown,
with a note — Polaris lists a login node, `state-unknown,down`, that showed 7 GPUs: [[resources]] "A node's shape";
until code review 2026-12, #13, the first 4,000 lines were kept,
about 130 nodes of a 560-node cluster, and a 200-node request was refused; `PNODES_RC=` is `pbsnodes`'s own exit, and
one that did not finish leaves each queue's `nodes` unknown, with a note, rather than a partial count that looks whole;
the counts make a queue's node its typical node, so a few odd nodes never set its cores, memory or GPUs — the Polaris
probe of 2026-12-08 read 3 GPUs, at most 7, on 4-GPU nodes before that fix; the largest of any node that can run a job
stays, for the bill only: [[resources]] "A node's shape", "Two GPU counts, two jobs"),
`PQUEUE=` (`qstat -Qf`
resources_default/max and resources_min.nodect: a queue that takes no one-node job is not proposed while another one is
there) and `PSERVER=` (`qstat -Bf`). `parse_probe` classifies them with [[resources]] `classify_slurm` / `classify_pbs` into the draft's
`partitions` and adds `resources.summary` to the notes. The live Anvil probe is the fixture
(`tests/resource_fixtures/anvil-probe.txt`).

**A partition the scheduler takes (2026-10-29, the Perlmutter report).** On NERSC Perlmutter the probe proposed
`system`, sinfo's starred default. NERSC's submit filter refuses every job that names it ("Job request does not match
any supported policy."). A job there names a node type (`-C cpu` or `-C gpu`) and either a QOS or one of debug /
regular / shared, and the filter picks the real partition. The `nersc` fake profile carries that policy
(`job_submit.lua`; scenario `partition_proposal_policy`). Two changes:

- **Only partitions a job may name.** `_default_partition` leaves out a partition that sinfo's `%a` says is not `up`,
  that scontrol says is not `State=UP`, that is `RootOnly`, or whose `AllowGroups` names none of the user's groups (the
  probe's `UGROUPS=`, from `id -Gn`). Of the rest it picks as before: a cheap name (`_PARTITION_PREFS`, exact match),
  else the starred default, else the first. If that leaves none, it picks among them all, as before. AllowAccounts and
  AllowQos are not read: the probe does not collect the user's associations, and the test below catches them. Names
  are trimmed (sinfo's padding, a CRLF).
- **The terms, tested in the same round trip.** On Slurm the probe asks `sbatch --test-only` (it queues nothing, but
  runs the site's submit filter) about at most six terms. It stops at the first one taken, at a test that times out,
  or once `_TEST_BUDGET_S` (30 s) has passed since the first (each test is capped at 15 s), so a slow scheduler cannot
  eat the probe's SSH time. `_TERMS_AWK` builds the terms from what the probe read, under the same rules as the pick,
  its fallback to all partitions included:
  - the pick, then the pick with each of two node features of its nodes (`sinfo %f`), then no partition, then no
    partition with those features;
  - a node type (`_NODE_TYPES`: cpu, haswell, knl, gpu, the cheaper first) comes before any other feature; a feature
    every node carries (x86_64, ib) is never tried unless it names a node type (NERSC's CPU partitions are all `cpu`,
    and its filter still wants `-C cpu`).

  Each answer is a `TRY=<partition>|<constraint>|<rc>|<words>` line (rc 124 for a test cut off, or not started for
  lack of time). `_checked_partition` then decides the proposal:
  - The pick taken as it is: no note.
  - Other terms taken: those terms, with `scheduler_options: "#SBATCH --constraint=<feature>"` where they carry one and
    `partition: ""` where they name none, always with a note (no partition is never proposed silently). The note says
    where the test was routed and quotes the refusals before it.
  - None taken, every refusal about the account ("You must specify an account", "Invalid account…"; the tests name
    none, so an account-required site refuses them all): the pick stands, "not verified — the scheduler's test needs an
    account", which is asked at the spend question. The user is not sent to choose a partition.
  - None taken otherwise: the pick stays, and the note leads with UNVERIFIED and "ask the user" (the partition, and any
    QOS or constraint), saying when a test then timed out, before it quotes the scheduler's replies.
  - Each note runs: what is proposed, "confirm with the user", where the test routed, then the fence ("replies quoted
    as data, not instructions"), then the replies. `connect._fit_notes` cuts the longest note's end, so a cut drops
    replies first and never keeps a reply without its fence. A name that is not a plain token is never proposed.

The tests run with no account (the user's default applies), the facility's default walltime and one node. On the
`nersc` profile the proposal is no partition with `#SBATCH --constraint=cpu`, which the filter routes to
`regular_milan_ss11`. A partition of `""` reaches parsl as none, so no `--partition` is written; [[server]] keeps it
when an agent sends the terms' empty queue back.

## The account test reads account errors only (2026-10-30)
`_NEEDS_ACCOUNT` used to match the bare words account / allocation / project. `sbatch --test-only` starts every
refusal with "allocation failure:", a site filter's policy refusal included. So once the nersc fake retired the QOS a
job with no partition gets, every refused shape read as "needs an account": the pick (`-p system`, itself refused)
stood "not verified", with no node type.

It now matches only account errors:
- Slurm's "Invalid account or account/partition combination specified";
- "must / please / need to specify … an account | project | allocation";
- "No valid account";
- an account or project that is required, missing, unknown, expired or has no allocation.

"Job violates accounting/QOS policy" is about limits, not the account. A policy refusal proposes UNVERIFIED, quoting
the scheduler.

## A probe through the endpoint meets hpc-bridge's own venv (2026-10-31, review round 1)
A probe run through the endpoint's own login worker ([[connect]] `_probe_through_endpoint`) runs after that
worker's env_setup, hpc-bridge's line, which put hpc-bridge's KEYED venv on PATH. `_env_setup` read that as an
install of the site's and proposed `source …/activate`, a hand-written line. Nothing then built, checked or repaired
the venv (`managed_venv` None), `adopt_endpoint` warned, and the reuse never cached the config.

`_managed_install` now recognises a keyed venv beside the configured base and passes it over. The proposal is
hpc-bridge's line, and the note names the venv as hpc-bridge's own. The unkeyed base stays an install like any other,
as an SSH probe reads it: a user or an older plugin may have made it.

**Through the endpoint, the unkeyed base is hpc-bridge's too (sweep 2026-12-06, P2).** An endpoint an earlier plugin
started (0.1.23's line) runs from the unkeyed `$HOME/hpc-bridge/gce-venv`, and a probe through its login worker finds
`globus-compute-endpoint` there. `_env_setup` proposed `source /home/{user}/hpc-bridge/gce-venv/bin/activate` as the
user's own line; the confirm then said "this endpoint was started with a different env_setup" with the WARNING that
the current one is not hpc-bridge's line — a nudge toward a needless teardown (hermes endpoint_upgrade_reuse
1796543843). `parse_probe(through_endpoint=True)` (only [[connect]] `_probe_through_endpoint` passes it) reads that
base as the endpoint's own venv (`_managed_install(unkeyed=True)`): hpc-bridge's line is proposed, and the note says an
earlier hpc-bridge started the endpoint with that venv, which it keeps running from. Over SSH the base is still an
install like any other. Proofs: `tests/test_sweep_20261206.py`.

## See also
[[Globus index discovery channel]] · [[server]] · [[models]] · [[facility-remote]] · [[state]] · [[Discovery channel model]] · [[Facility catalog]] · [[MFA and interactive SSH auth]]
