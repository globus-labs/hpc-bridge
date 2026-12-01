# Steward spikes, Tier 1 (fake cluster): runbook

Scripts for spikes A2 and A5–A7 of the steward plan (findings: `docs/hpc-bridge-vault/Planned/Job stewards.md`).
Free: no Globus Compute, no Globus Auth, no model, nothing billed. Side stacks only (`hpcb-steward` on 2262,
`hpcb-steward-pbs` on 2264); `hpcb-fake` is never touched. Downloads: `academy-py==1.0.0` and its dependencies only.

| File | What |
|---|---|
| `steward.py` | the straw-man steward (runs on the nodes, from the facility home's `~/.hpc-bridge/steward/`) |
| `collector.py` | the collector agent (ours): `event`, `view`, `stats`; events to `$OUT/events.jsonl` |
| `ctl.py` | one-shot control client: `status`, `end`, `checkpoint`, `mbox`, `terminate`, `discover`, `view`, `pull` |
| `exchange.toml` | the self-hosted exchange: auth OFF, Python backend |
| `stack.sh` | stacks up (local images, no build, no pull), venvs, exchange, collector, `steward.json`, teardown |
| `a2.py` | A2's cases (`normal`, `end`, `scancel`, `walltime`, `kill`, `noexchange`, `footprint`) → `$OUT/a2-<case>.json` |

## Run

```bash
export OUT=<a host dir for the collector's events and results>   # e.g. the session scratchpad
spikes/steward/stack.sh up slurm          # hpcb-steward on 2262; waits for READY
spikes/steward/stack.sh nodes slurm       # steward venv (academy-py 1.0.0) + steward.py in hpcbridge-test-00's home
spikes/steward/stack.sh ours              # venv volume hpcb-steward_ours for the exchange + collector
spikes/steward/stack.sh exchange          # container hpcb-steward-ex, alias `exchange`, internal network only
spikes/steward/stack.sh collector         # container hpcb-steward-col; its id → $OUT/collector.id
spikes/steward/stack.sh conf slurm fake-slurm http://exchange:8700 10 30   # push heartbeat 10 s, exchange heartbeat 30 s
python3 spikes/steward/a2.py              # every case (~14 min; `kill` stops c1 for 7 min, then restarts it)
spikes/steward/stack.sh down              # our containers + volume, then down.sh --wipe on both projects
```

## Notes

- Every timestamp a result uses is taken inside the Docker VM (job, steward, collector, controller), never on the host.
- `ctl.py` runs inside the collector's container: `docker exec hpcb-steward-col /opt/ours/venv/bin/python /spike/ctl.py …`.
- The steward line in a job script is one line (it survives `; ` concatenation). After the payload the script waits,
  at most 15 s, for the exit report only from a steward that registered (`steward.up` beside the script); the steward
  ends with the script (`PR_SET_PDEATHSIG`).
- `kill` leaves c1 restarted and resumed; if it is not `idle` after the case, `scontrol update nodename=c1 state=resume`.
