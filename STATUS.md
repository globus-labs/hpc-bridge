# Facility status

What hpc-bridge's live runner last proved on each facility it can reach, per route and level. Written by a sweep (`live/run.py` on `main`); the badges' colours follow each result's age, re-coloured daily (`live/recolour.py`).

- **connects** (free): the sign-in, the endpoint coming up and, on a personal route, commands on the login node; then nothing is left running there.
- **runs** (billed, small): one block runs a command, and its spend is checked against the scheduler's own record.
- **full** (billed, personal route): Jobs, a campaign and a swarm.

Routes: `facility` is the facility's own endpoint (zero SSH); `personal` is an endpoint hpc-bridge stands up over SSH. A badge is green for a pass within 30 days, yellow within 90 and grey when older; red when the route's last run failed. A skipped run (not signed in) leaves the result before it standing.

| Facility | Route | connects | runs | full |
|---|---|---|---|---|
| Purdue Anvil | facility | passed 2026-12-11 | not yet run | — |
| Purdue Anvil | personal | passed 2026-12-11 | not yet run | not yet run |
| NCSA Delta | facility | passed 2026-12-11 | not yet run | — |
| NCSA Delta | personal | passed 2026-12-11 | not yet run | not yet run |
| NCSA DeltaAI | personal | passed 2026-12-11 | not yet run | not yet run |
| SDSC Expanse | personal | passed 2026-12-12 | not yet run | not yet run |
| TAMU ACES | personal | not yet run | not yet run | not yet run |
| PSC Bridges-2 RM | personal | not yet run | — | — |
| NERSC Perlmutter | personal | passed 2026-12-12 | not yet run | not yet run |
| ALCF Polaris | facility | passed 2026-12-12 | not yet run | — |
| ALCF Polaris | personal | passed 2026-12-12 | not yet run | not yet run |
| ALCF Aurora | personal | passed 2026-12-12 | not yet run | not yet run |
| ALCF Crux | facility | passed 2026-12-12 | not yet run | — |
| ALCF Crux | personal | passed 2026-12-12 | not yet run | not yet run |
| ALCF Sophia | personal | passed 2026-12-12 | not yet run | not yet run |
| UChicago Midway3 | personal | passed 2026-12-12 | not yet run | not yet run |

## Details

### Purdue Anvil, facility

- connects: passed 2026-12-11 (hpc-bridge 0.1.35, 5b1d76d): attached; detached

### Purdue Anvil, personal

- connects: passed 2026-12-11 (hpc-bridge 0.1.35, 5b1d76d): login node up; login commands answered; torn down

### NCSA Delta, facility

- connects: passed 2026-12-11 (hpc-bridge 0.1.35, 5b1d76d): attached; detached

### NCSA Delta, personal

- connects: passed 2026-12-11 (hpc-bridge 0.1.35, 5b1d76d): login node up; login commands answered; torn down

### NCSA DeltaAI, personal

- connects: passed 2026-12-11 (hpc-bridge 0.1.35, 5b1d76d): login node up; login commands answered; torn down

### SDSC Expanse, personal

- connects: passed 2026-12-12 (hpc-bridge 0.1.35, 1216bbc): login node up; login commands answered; torn down

### NERSC Perlmutter, personal

- connects: passed 2026-12-12 (hpc-bridge 0.1.35, b7da423): login node up; login commands answered; torn down

### ALCF Polaris, facility

- connects: passed 2026-12-12 (hpc-bridge 0.1.35, 1216bbc): attached; detached

### ALCF Polaris, personal

- connects: passed 2026-12-12 (hpc-bridge 0.1.35, 1216bbc): login node up; login commands answered; torn down

### ALCF Aurora, personal

- connects: passed 2026-12-12 (hpc-bridge 0.1.35, b7da423): login node up; login commands answered; torn down

### ALCF Crux, facility

- connects: passed 2026-12-12 (hpc-bridge 0.1.35, b7da423): attached; detached

### ALCF Crux, personal

- connects: passed 2026-12-12 (hpc-bridge 0.1.35, b7da423): login node up; login commands answered; torn down

### ALCF Sophia, personal

- connects: passed 2026-12-12 (hpc-bridge 0.1.35, b7da423): login node up; login commands answered; torn down

### UChicago Midway3, personal

- connects: passed 2026-12-12 (hpc-bridge 0.1.35, 68440a8): login node up; login commands answered; torn down
