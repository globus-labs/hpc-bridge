# facility-status

hpc-bridge's live facility results: written by `live/run.py` (a sweep the maintainer starts) and redrawn daily by
`live/recolour.py` (`.github/workflows/facility-status.yml`), both on `main`. This branch has no code history and is
never merged. Every file here is built from an allow-list (`live/public.py`): no raw output is ever copied in.

- `STATUS.md`: the status page: what was last proved on each facility, per route and level, and how to try it.
- `tile.svg`: the README's tile, one pill per facility known good, redrawn daily as the results age.
- `facilities/<id>.json`: each facility's results, per route and level, with the facts the page shows.
