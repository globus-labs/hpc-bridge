"""Re-colour every badge on the `facility-status` branch by its result's age, so a badge stays true without a sweep
(green within 30 days, yellow within 90, grey when older; red and "not yet run" as they were). Stdlib only.

    python -m live.recolour STATUS_DIR [--today YYYY-MM-DD]

STATUS_DIR is a checkout of the branch. The daily workflow (.github/workflows/facility-status.yml) runs this from a
checkout of main and commits what changed; with no results yet (no branch, no `facilities/`) it changes nothing and
exits 0.
"""
from __future__ import annotations

import argparse
import datetime as dt
from pathlib import Path

from live import status


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m live.recolour", description=(__doc__ or "").split("\n\n")[0])
    ap.add_argument("status_dir", type=Path, help="a checkout of the facility-status branch")
    ap.add_argument("--today", type=dt.date.fromisoformat, default=None,
                    help="the date to colour by (default: today, UTC)")
    a = ap.parse_args(argv)
    today = a.today or dt.datetime.now(dt.UTC).date()
    if not (a.status_dir / status.FACILITIES_DIR).is_dir():
        print(f"no results under {a.status_dir}: nothing to re-colour")
        return 0
    changed = status.recolour(a.status_dir, today)
    print(f"re-coloured for {today}: " + (", ".join(changed) if changed else "nothing changed"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
