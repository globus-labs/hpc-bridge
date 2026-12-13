<p align="center"><img src="tile.svg" width="600" alt="hpc-bridge: the HPC facilities it has been tested on"></p>

<p align="center"><sub>Chevrons: how far the check went (connects, runs, full). Dot: the facility's own endpoint. Cursor: your own endpoint over SSH. Bright: passed in the last 30 days; dimmer: in the last 90; hollow: longer ago; ✕: the last check failed; dashed: not checked yet.</sub></p>

## ALCF Aurora

| Way in | Checked | Result | What that proved |
|---|---|---|---|
| your own endpoint over SSH | 2026-12-12 | ✓ connects | set up on a login node, ran commands there, left nothing running |
| your own endpoint over SSH | 2026-12-12 | ✓ runs | started a small billed block, ran a command on a compute node, and the scheduler's own record of its cost stayed within what hpc-bridge said it could cost (0.0273 node-hours) |

**Try it.** Ask your agent:

```
connect to Aurora
```

**You need:** An ALCF account and a project with an Aurora allocation to charge; your MobilePASS+ passcode, once, in your own terminal.

**Not checked yet:** jobs, campaigns and swarms (full).

## ALCF Crux

| Way in | Checked | Result | What that proved |
|---|---|---|---|
| ALCF's own endpoint (no SSH) | 2026-12-12 | ✓ connects | attached to the facility's endpoint and let go |
| ALCF's own endpoint (no SSH) | 2026-12-12 | ✓ runs | started a small billed block, ran a command on a compute node, and the scheduler's own record of its cost stayed within what hpc-bridge said it could cost (0.0706 node-hours) |
| your own endpoint over SSH | 2026-12-12 | ✓ connects | set up on a login node, ran commands there, left nothing running |
| your own endpoint over SSH | 2026-12-12 | ✓ runs | started a small billed block, ran a command on a compute node, and the scheduler's own record of its cost stayed within what hpc-bridge said it could cost (0.0117 node-hours) |

**Try it.** Ask your agent:

```
connect to Crux
```

**You need:**

- ALCF's own endpoint (no SSH): An ALCF project to charge; your Globus login linked to your ALCF account.
- Your own endpoint over SSH: An ALCF account and a project to charge; your MobilePASS+ passcode, once, in your own terminal.

**Not checked yet:** jobs, campaigns and swarms (full).

## ALCF Polaris

| Way in | Checked | Result | What that proved |
|---|---|---|---|
| ALCF's own endpoint (no SSH) | 2026-12-13 | ✓ connects | attached to the facility's endpoint and let go |
| ALCF's own endpoint (no SSH) | 2026-12-12 | ✓ runs | started a small billed block, ran a command on a compute node, and the scheduler's own record of its cost stayed within what hpc-bridge said it could cost (0.0759 node-hours) |
| your own endpoint over SSH | 2026-12-13 | ✓ connects | set up on a login node, ran commands there, left nothing running |
| your own endpoint over SSH | 2026-12-13 | ✓ runs | started a small billed block, ran a command on a compute node, and the scheduler's own record of its cost stayed within what hpc-bridge said it could cost (0.0128 node-hours) |

**Try it.** Ask your agent:

```
connect to Polaris
```

**You need:**

- ALCF's own endpoint (no SSH): An ALCF project to charge; your Globus login linked to your ALCF account.
- Your own endpoint over SSH: An ALCF account and a project to charge; your MobilePASS+ passcode, once, in your own terminal.

**Not checked yet:** jobs, campaigns and swarms (full).

## ALCF Sophia

| Way in | Checked | Result | What that proved |
|---|---|---|---|
| your own endpoint over SSH | 2026-12-12 | ✓ connects | set up on a login node, ran commands there, left nothing running |
| your own endpoint over SSH | 2026-12-12 | ✓ runs | started a small billed block, ran a command on a compute node, and the scheduler's own record of its cost stayed within what hpc-bridge said it could cost (0.01 node-hours) |

**Try it.** Ask your agent:

```
connect to Sophia
```

**You need:** An ALCF account and a project to charge; your MobilePASS+ passcode, once, in your own terminal.

**Not checked yet:** jobs, campaigns and swarms (full).

## NCSA Delta

| Way in | Checked | Result | What that proved |
|---|---|---|---|
| NCSA's own endpoint (no SSH) | 2026-12-13 | ✓ connects | attached to the facility's endpoint and let go |
| NCSA's own endpoint (no SSH) | 2026-12-13 | ✓ runs | started a small billed block, ran a command on a compute node, and the scheduler's own record of its cost stayed within what hpc-bridge said it could cost (0.0378 GPU-hours) |
| your own endpoint over SSH | 2026-12-13 | ✓ connects | set up on a login node, ran commands there, left nothing running |
| your own endpoint over SSH | 2026-12-13 | ✓ runs | started a small billed block, ran a command on a compute node, and the scheduler's own record of its cost stayed within what hpc-bridge said it could cost (0.0225 GPU-hours) |

**Try it.** Ask your agent:

```
connect to Delta
```

**You need:**

- NCSA's own endpoint (no SSH): An NCSA project code for a Delta allocation to charge; your Globus login linked to your Delta account.
- Your own endpoint over SSH: An NCSA project code for a Delta allocation to charge; your NCSA password and Duo, once, in your own terminal.

**Not checked yet:** jobs, campaigns and swarms (full).

## NCSA DeltaAI

| Way in | Checked | Result | What that proved |
|---|---|---|---|
| your own endpoint over SSH | 2026-12-12 | ✓ connects | set up on a login node, ran commands there, left nothing running |
| your own endpoint over SSH | 2026-12-12 | ✓ runs | started a small billed block, ran a command on a compute node, and the scheduler's own record of its cost stayed within what hpc-bridge said it could cost (0.0095 GPU-hours) |

**Try it.** Ask your agent:

```
connect to DeltaAI
```

**You need:** An NCSA project code for a DeltaAI allocation to charge; your NCSA password and Duo, once, in your own terminal.

**Not checked yet:** jobs, campaigns and swarms (full).

## NERSC Perlmutter

| Way in | Checked | Result | What that proved |
|---|---|---|---|
| your own endpoint over SSH | 2026-12-12 | ✓ connects | set up on a login node, ran commands there, left nothing running |
| your own endpoint over SSH | 2026-12-12 | ✓ runs | started a small billed block, ran a command on a compute node, and the scheduler's own record of its cost stayed within what hpc-bridge said it could cost (0.0284 node-hours) |

**Try it.** Ask your agent:

```
connect to Perlmutter
```

**You need:** A NERSC project with a GPU allocation to charge; your NERSC password and a one-time code, once, in your own terminal.

**Not checked yet:** jobs, campaigns and swarms (full).

## PSC Bridges-2 RM

| Way in | Checked | Result | What that proved |
|---|---|---|---|
| your own endpoint over SSH | — | not checked yet | — |

**Try it.** Ask your agent:

```
connect to Bridges-2
```

**You need:** A PSC allocation to charge; your PSC password, once, in your own terminal; it is brought as your own cluster: give the agent bridges2.psc.edu and confirm the settings it finds.

**Not checked yet:** the free check (connects).

## Purdue Anvil

| Way in | Checked | Result | What that proved |
|---|---|---|---|
| Purdue's own endpoint (no SSH) | 2026-12-12 | ✓ connects | attached to the facility's endpoint and let go |
| Purdue's own endpoint (no SSH) | 2026-12-12 | ✓ runs | started a small billed block, ran a command on a compute node, and the scheduler's own record of its cost stayed within what hpc-bridge said it could cost (0.0384 SU) |
| your own endpoint over SSH | 2026-12-12 | ✓ connects | set up on a login node, ran commands there, left nothing running |
| your own endpoint over SSH | 2026-12-12 | ✓ runs | started a small billed block, ran a command on a compute node, and the scheduler's own record of its cost stayed within what hpc-bridge said it could cost (0.0125 SU) |

**Try it.** Ask your agent:

```
connect to Anvil
```

**You need:**

- Purdue's own endpoint (no SSH): An ACCESS project on Anvil to charge; your Globus login linked to your ACCESS identity.
- Your own endpoint over SSH: An ACCESS project on Anvil to charge; SSH to Anvil with a key.

**Not checked yet:** jobs, campaigns and swarms (full).

## SDSC Expanse

| Way in | Checked | Result | What that proved |
|---|---|---|---|
| your own endpoint over SSH | 2026-12-13 | ✓ connects | set up on a login node, ran commands there, left nothing running |
| your own endpoint over SSH | 2026-12-13 | ✓ runs | started a small billed block, ran a command on a compute node, and the scheduler's own record of its cost stayed within what hpc-bridge said it could cost (0.0103 SU) |

**Try it.** Ask your agent:

```
connect to Expanse
```

**You need:** An Expanse project to charge; your ACCESS password and a one-time code, once, in your own terminal.

**Not checked yet:** jobs, campaigns and swarms (full).

## TAMU ACES

| Way in | Checked | Result | What that proved |
|---|---|---|---|
| your own endpoint over SSH | — | not checked yet | — |

**Try it.** Ask your agent:

```
connect to ACES
```

**You need:** An ACCESS project on ACES to charge; a key from the ACES portal (valid 49 h) and its jump host in your ssh config; it is brought as your own cluster: confirm the settings the agent finds.

**Not checked yet:** the free check (connects) · a billed block (runs) · jobs, campaigns and swarms (full).

## UChicago Midway3

| Way in | Checked | Result | What that proved |
|---|---|---|---|
| your own endpoint over SSH | 2026-12-12 | ✓ connects | set up on a login node, ran commands there, left nothing running |
| your own endpoint over SSH | 2026-12-12 | ✓ runs | started a small billed block, ran a command on a compute node, and the scheduler's own record of its cost stayed within what hpc-bridge said it could cost (0.0028 SU) |

**Try it.** Ask your agent:

```
connect to Midway3
```

**You need:** An RCC allocation to charge; your password and Duo, once, in your own terminal; it is brought as your own cluster: give the agent midway3.rcc.uchicago.edu and confirm the settings it finds.

**Not checked yet:** jobs, campaigns and swarms (full).

---

<sub>Checked by hpc-bridge's live runner with hpc-bridge 0.1.35 · [How the checks work](https://github.com/globus-labs/hpc-bridge/blob/main/docs/hpc-bridge-vault/Planned/Live%20facility%20testing.md)</sub>
