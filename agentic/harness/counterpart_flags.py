"""The counterpart flags of a run: which of hpc-bridge's compute paths its server starts with.

    HPCB_COUNTERPART_POOL=1   -> the server gets HPC_BRIDGE_COUNTERPART_POOL=1: a campaign's blocks are scheduler jobs
                                 hpc-bridge submits itself, not a user endpoint's pilots
    HPCB_COUNTERPART_REPL=1   -> the server gets HPC_BRIDGE_COUNTERPART_REPL=1: the same for the session's compute block

Set for a whole invocation (run_smoke.sh, run_suite.py, a sweep lane), off when unset, empty or 0; a run with neither
is the run it always was. They are the harness's own names, so that a product flag in the user's shell never decides
what a cell proves. The run's record keeps what its server got (config["extra_env"], config["counterpart_flags"]).

Both paths need an Academy exchange: without one the server says so and runs the usual path. A flag that is on
therefore adds `exchange = "academy"` to every cell's needs, and a cell on another profile is refused, not run to
prove nothing. A scenario may say more, per flag:

    REQUIRES_COUNTERPART_POOL = {...}     # its needs with the flag on, in place of REQUIRES (its graders read either
                                          #   scheduler there, say)
    NOT_WITH_COUNTERPART_POOL = "<why>"   # nothing to prove with the flag on: run.py reports the cell SKIPPED, with a
                                          #   bundle that says why
and the same two with REPL.

Pure (the host's scenario_knobs.py and the jail's run.py both import it)."""
from __future__ import annotations

import os
from typing import Any

POOL = "POOL"
REPL = "REPL"
_FLAGS = (POOL, REPL)


def on(flag: str) -> bool:
    """Whether this run has `flag` (POOL or REPL) on."""
    return os.environ.get(f"HPCB_COUNTERPART_{flag}", "").strip() not in ("", "0")


def server_env() -> dict[str, str]:
    """The product's variables for the flags that are on; {} with none."""
    return {f"HPC_BRIDGE_COUNTERPART_{flag}": "1" for flag in _FLAGS if on(flag)}


def not_applicable(scen: Any) -> str | None:
    """Why `scen` has nothing to prove with a flag this run has on (NOT_WITH_COUNTERPART_<flag>), or None."""
    for flag in _FLAGS:
        why = getattr(scen, f"NOT_WITH_COUNTERPART_{flag}", None)
        if on(flag) and why:
            return f"not with HPC_BRIDGE_COUNTERPART_{flag}=1: {why}"
    return None


def requires(scen: Any) -> dict[str, Any]:
    """What the cell needs of the cluster (its REQUIRES) with the flags this run has on: per flag, the scenario's own
    REQUIRES_COUNTERPART_<flag> or else its REQUIRES, and an exchange; with both on, every need either has. A cell that
    does not apply needs nothing: it has to get as far as run.py, which writes its bundle."""
    usual = dict(getattr(scen, "REQUIRES", None) or {})
    flags = [flag for flag in _FLAGS if on(flag)]
    if not flags:
        return usual
    if not_applicable(scen):
        return {}
    needs: dict[str, Any] = {}
    for flag in flags:
        own = getattr(scen, f"REQUIRES_COUNTERPART_{flag}", None)
        needs.update(usual if own is None else own)
    return {**needs, "exchange": "academy"}
