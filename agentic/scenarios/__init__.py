"""The scenarios, one file each, in a folder for each domain.

A folder is for the reader alone. A scenario's name is its file's, unique over all of them, and it is imported as
`agentic.scenarios.<name>` wherever the file is: the folders are on this package's path and are no packages themselves. So
never write `agentic.scenarios.<folder>.<name>`: that imports the file a second time, as another module.
`agentic.harness.spec.discover()` lists them all."""
from __future__ import annotations

from pathlib import Path

DOMAINS = (
    "core",       # connect, run, reuse, stop, tear down: the path every user takes
    "spend",      # what a block or a job costs, who agrees to it, and what counts against a budget
    "batch",      # batches, campaigns, a row's size, a block's environment and shape
    "mep",        # facility endpoints: no SSH, a mapped account
    "swarm",      # agents on a shared job's nodes
    "stewards",   # what a job's steward reports, and what the server does without one
    "site",       # one site's own ways: sign-ins, bans, login pools, modules, hostile output, a user who comes back
    "value",      # pairs of arms, run by hand (agentic/harness/checks/value_study.py, wave3a_ab.py)
)

__path__ += [str(Path(__file__).parent / domain) for domain in DOMAINS]
