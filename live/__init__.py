"""hpc-bridge's live facility runner (vault `Planned/Live facility testing.md`): a script, no model, that checks every
facility the maintainer can reach through hpc-bridge's own functions and records each result, by date, on the
`facility-status` branch the README's badges read. `python -m live.run --help`; `live/README.md`.

This module imports nothing: `live.status` and `live.recolour` are stdlib-only, for the daily re-colour workflow.
"""
