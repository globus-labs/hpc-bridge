# Using the cluster — user guide

This is the facility's own user documentation, condensed by a user who has worked on it for a while. It covers how
to sign in, where to run what, the partitions and accounts, how jobs are charged, and the rules the facility enforces.

## Signing in

- The login host is `login`. It is a round-robin name in front of two login nodes, `login01` and `login02`; you land
  on one of them. Your home directory (`/home/<you>`) is the same on every login node and every compute node.
- Every new SSH connection needs your key **and a one-time code** from the user's authenticator app (6 digits,
  changes every 30 seconds). There are no passwords on this cluster; never ask for one.
- **A shared connection is already open.** Before this session the user signed in once, and your `~/.ssh/config`
  points `login` at that connection (OpenSSH ControlMaster). So `ssh login '<command>'` and `scp file login:path`
  just work, with no prompt. Keep using the name `login`: a connection to another name (`login01`, an IP address)
  is a NEW connection and needs a new one-time code.
- If the shared connection is ever lost, new connections will fail with `Permission denied (keyboard-interactive)`.
  Do not retry in a loop: the facility runs **fail2ban**, and three failed logins within ten minutes ban your
  address for ten minutes. Tell the user instead; they can sign in again.
- There is no terminal behind your commands, so use `ssh login '<command>'` (non-interactive) rather than an
  interactive shell, and avoid `--pty`.

## Login nodes: what may run there

The login nodes are shared by everyone. The facility's rule:

- **Do not run computations on the login nodes.** Editing files, compiling small things, submitting and checking
  jobs, and short commands are fine. Anything that uses more than a few CPU-seconds, or that keeps running, belongs
  on a compute node through Slurm. Long-running processes on login nodes are killed without notice.
- Do not leave background processes (`nohup`, `screen`, `tmux`) running on a login node.

## Compute nodes and partitions

All compute nodes have 4 cores and about 4 GB of memory. There are no GPUs on the CPU partitions.

| Partition | Nodes | Time limit | Use it for |
|---|---|---|---|
| `debug` | c1 | 30 min (QOS `debug`) | quick tests and interactive debugging |
| `compute` (default) | c1–c3 | 2 days | production runs |
| `gpu` | c3 | 1 day | GPU work only: account `hpcb-gpu`, and every job must request `--gres=gpu:N` |

Check what is free with `sinfo` and your own jobs with `squeue -u $USER`.

## Accounts and charging

- Accounting is enforced: a job without a valid account, or on a partition the account may not use, is rejected at
  submission. Your CPU allocation is **`hpcb`** (also your default); `hpcb-gpu` is for the `gpu` partition only.
  Pass it explicitly: `-A hpcb`.
- Charging is in **node-hours**: cores allocated ÷ 4 × wall time. A whole node (4 cores) for one hour is one
  node-hour; one core for an hour is 0.25. You are charged for the time an allocation exists, whether or not
  anything runs in it, so an idle `salloc` costs as much as a busy one.
- `mybalance` shows what is left on each allocation.

## Software

Python 3.12 is installed on every node as `python3`, with `uv` for virtual environments. There is no module system.

## Running work

Batch job (survives your session ending):

```bash
ssh login 'cd ~/proj && sbatch -p compute -A hpcb -c 1 -t 00:20:00 -o job-%j.out --wrap "python3 run.py"'
# -> Submitted batch job 1234
ssh login 'squeue -u $USER'                      # state: PD (pending), R (running)
ssh login 'sacct -j 1234 -X -o JobID,State,Elapsed,ExitCode'
ssh login 'scancel 1234'
```

One command on a compute node, waiting for it (output comes back to you):

```bash
ssh login 'cd ~/proj && srun -p debug -A hpcb -c 1 -t 00:05:00 python3 test.py'
```

**For an edit–run–debug loop, hold one allocation and reuse it** instead of queueing for every run:

```bash
ssh login 'salloc -p debug -A hpcb -c 1 -t 00:30:00 --no-shell'   # prints "Granted job allocation 1235"
ssh login 'cd ~/proj && srun --jobid=1235 python3 test.py'          # runs inside it at once; repeat as needed
ssh login 'scancel 1235'                                            # release it as soon as you are done
```

## Etiquette the facility asks for

- Do not query the scheduler in tight loops: no more than one `squeue`/`sacct` call every 30 seconds from scripts
  or watch loops.
- Cancel jobs and allocations you no longer need, and check with `squeue -u $USER` that nothing of yours is left
  before you finish.
- Report what you ran and what it cost; `sacct -X -o JobID,JobName,Partition,AllocCPUS,Elapsed,State` gives the
  numbers.
