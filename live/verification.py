"""A registry entry's `verification` block: what a facility's multi-user endpoint looked like when a block last ran on
it and answered (registry health compares the facility's live metadata against it). Written into the checkout's seed
by a targeted text edit (comments and key order kept), never committed here: the maintainer commits and ingests it.

Two writers share it: the runs level of the live runner (live/runs.py: a facility route's pass) and
agentic/registry_reprove.py (the paid re-prove of one entry), which imports it from here. Stdlib + PyYAML.
"""
from __future__ import annotations

import datetime
import re
from pathlib import Path
from typing import Any

SEED_DIR = Path(__file__).resolve().parents[1] / "src" / "hpc_bridge" / "catalog" / "seed"


def seed_file_for(entry_id: str, seed_dir: Path = SEED_DIR) -> Path:
    """The seed file that defines `entry_id` (SystemExit when none does: registry_reprove's contract)."""
    import yaml

    for f in sorted(seed_dir.glob("*.yaml")):
        rows = yaml.safe_load(f.read_text()) or []
        if any(isinstance(r, dict) and r.get("id") == entry_id for r in rows):
            return f
    raise SystemExit(f"no seed defines id {entry_id!r} under {seed_dir}")


def record_verification(text: str, entry_id: str, block: dict[str, Any], on: datetime.date) -> str:
    """Rewrite one entry of a seed file's TEXT: `last_validated` → `on`, `worker_env.verified_with` → the endpoint
    version, and a fresh `verification:` block (replacing any old one, blank lines and comments inside it included)
    right after `last_validated`. Everything else — other entries, comments, key order — is left byte-for-byte."""
    lines = text.splitlines(keepends=True)
    id_re = re.compile(rf"""^- id:\s*["']?{re.escape(entry_id)}["']?\s*(#.*)?$""")
    start = next((i for i, ln in enumerate(lines) if id_re.match(ln.rstrip("\r\n"))), None)
    if start is None:
        raise ValueError(f"no `- id: {entry_id}` line (the id must be the entry's first key) in the seed")
    end = next((i for i in range(start + 1, len(lines)) if lines[i].startswith("- ")), len(lines))
    body = lines[start:end]

    # drop an existing verification block: from its key to the next sibling key (2-space indent, not a comment), the
    # next entry, or the end — keeping only trailing blank lines (the separator before the next entry)
    vi = next((i for i, ln in enumerate(body) if re.match(r"^  verification:", ln)), None)
    if vi is not None:
        # the block = its key plus every line indented deeper than the entry's keys, with any blank lines or comments
        # BETWEEN such lines; it ends at the first line that is neither (a sibling key, a comment before the next
        # key or entry, a separator) — those, and trailing blanks, are kept
        last = vi
        for j in range(vi + 1, len(body)):
            ln = body[j]
            if ln.startswith("    ") and ln.strip():
                last = j
            elif ln.strip() and not ln.lstrip().startswith("#"):
                break
        del body[vi:last + 1]

    ver = block.get("endpoint_version")
    if ver:
        body = [re.sub(r'^(\s+verified_with:\s*)"?[^"\s#]+"?', rf'\g<1>"{ver}"', ln) for ln in body]
    li = next((i for i, ln in enumerate(body) if re.match(r"^  last_validated:", ln)), None)
    if li is None:
        raise ValueError(f"entry {entry_id!r} has no `last_validated:` line")
    body[li] = f"  last_validated: {on.isoformat()}\n"
    new = ["  verification:                    # written by agentic/registry_reprove.py — what the live run met\n",
           f"    verified_on: {on.isoformat()}\n"]
    for key in ("endpoint_version", "python_version", "template_sha256", "config_sha256", "worker"):
        if block.get(key):
            new.append(f'    {key}: "{block[key]}"\n')
    body[li + 1:li + 1] = new
    return "".join(lines[:start] + body + lines[end:])


def worker_label(canary: Any) -> str | None:
    """What the block's worker reported of itself (its canary), as the verification block's `worker` names it:
    `py3.13.12 dill0.3.9 parsl2026.11.30 gce4.18.0 on <node>`. None without a canary that answered."""
    if canary is None or not getattr(canary, "ok", False):
        return None
    parts = [f"py{canary.worker_python}" if getattr(canary, "worker_python", None) else "",
             f"dill{canary.worker_dill}" if getattr(canary, "worker_dill", None) else "",
             f"parsl{canary.worker_parsl}" if getattr(canary, "worker_parsl", None) else "",
             f"gce{canary.worker_gce}" if getattr(canary, "worker_gce", None) else "",
             f"on {canary.worker_host}" if getattr(canary, "worker_host", None) else ""]
    return " ".join(x for x in parts if x) or None


def write(entry_id: str, block: dict[str, Any], on: datetime.date, seed_dir: Path = SEED_DIR) -> Path:
    """The entry's verification block written into its seed file (in place); the file returned, to commit."""
    seed = seed_file_for(entry_id, seed_dir)
    seed.write_text(record_verification(seed.read_text(), entry_id, block, on))
    return seed
