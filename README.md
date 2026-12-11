# facility-status

hpc-bridge's live facility results: written by `live/run.py` (a sweep the maintainer starts) and re-coloured daily by
`live/recolour.py` (`.github/workflows/facility-status.yml`), both on `main`. This branch has no code history and is
never merged. Every file here is built from an allow-list (`live/public.py`): no raw output is ever copied in.

- `STATUS.md`: what was last proved on each facility, per route and level.
- `facilities/<id>.json`: each facility's results, per route and level.
- `badges/<id>-<route>.json`: the README's badges (shields.io endpoint JSON).
