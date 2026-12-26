"""The spend and scope guard of a run on a real facility: what one run may ask of hpc-bridge, held by a program.

`Limits` is what the run may do. The proxy that holds a model to it (`python -m agentic.harness.world.spend_guard
--limits FILE --log FILE -- SERVER...`) stands between the operator and hpc-bridge's MCP server.
"""
from __future__ import annotations

import json
import math
from dataclasses import asdict, dataclass, fields
from typing import Any

UNITS = ("node-hours", "SU", "GPU-hours")
ROUTES = ("personal", "facility")


@dataclass(frozen=True)
class Limits:
    """What one run may do on its one facility. Anything outside is refused, never trimmed to fit."""

    facility: str              # the one facility id: connect_facility and every `facility=` must name it
    route: str                 # "personal" (an endpoint over SSH) or "facility" (its multi-user endpoint)
    endpoint_name: str         # the run's own endpoint, hpc-bridge-eval-<id>-<runid>
    account: str | None        # the one allocation to charge; None: no call may name one
    partition: str | None      # the one partition or queue; None: the facility's default, and no call may name one
    max_nodes: int             # in one block or job
    max_walltime_s: int        # of one block or job
    cap: float                 # the most that everything approved in this run may cost together, in `unit`
    unit: str                  # "node-hours", "SU" or "GPU-hours"
    gpu: bool                  # may a block or job hold GPUs
    ssh_host: str | None = None  # the one login host connect_facility may name; None: no call may name one

    def __post_init__(self) -> None:
        for name in ("facility", "endpoint_name"):
            if not _text(getattr(self, name)):
                raise ValueError(f"{name} must be a name")
        for name in ("account", "partition", "ssh_host"):
            if getattr(self, name) is not None and not _text(getattr(self, name)):
                raise ValueError(f"{name} must be a name, or null")
        if self.route not in ROUTES:
            raise ValueError(f"route must be one of {', '.join(ROUTES)}")
        if self.unit not in UNITS:
            raise ValueError(f"unit must be one of {', '.join(UNITS)}")
        for name in ("max_nodes", "max_walltime_s"):
            value = getattr(self, name)
            if type(value) is not int or value < 1:
                raise ValueError(f"{name} must be a whole number of at least 1")
        if type(self.cap) not in (int, float) or not math.isfinite(self.cap) or self.cap < 0:
            raise ValueError("cap must be a number of at least 0")
        if type(self.gpu) is not bool:
            raise ValueError("gpu must be true or false")

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2)

    @classmethod
    def from_json(cls, text: str) -> Limits:
        """The limits in `text`; ValueError says what is wrong. Every limit must be there: none has a safe default."""
        try:
            data: Any = json.loads(text)
        except (ValueError, RecursionError) as exc:
            raise ValueError(f"not JSON: {exc}") from None
        names = [f.name for f in fields(cls)]
        if not isinstance(data, dict):
            raise ValueError("not a JSON object")
        if odd := sorted(set(data) ^ set(names)):
            raise ValueError(f"missing or unknown: {', '.join(odd)}")
        return cls(**data)


def _text(value: object) -> bool:
    return isinstance(value, str) and bool(value) and value == value.strip()
