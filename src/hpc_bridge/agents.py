"""Who is calling: the one place hpc-bridge tells agents apart (swarm phase 2; vault `Planned/Agent swarms.md` §5).

What it is: hpc-bridge serves one agent, and a client that sends nothing special is that one agent (the IMPLICIT agent:
everything behaves as it always has). When a harness runs several agents through one hpc-bridge process, it names each
in the request's own MCP `_meta`; `resolve` reads that name, and the server keys each agent's state on it — its shell
session, its busy guard, its spend yes — so two agents never share a shell and one agent's yes never covers another's
call. No tool takes an argument for this.

The `_meta` keys are the harness's, so they are named here and nowhere else. A harness with no per-agent `_meta` (Claude
Code's subagents sharing one server, say) is one implicit agent: an explicit argument may come later if one needs it.
"""
from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from typing import Any

# the per-agent id, then the swarm's (Antigravity CLI >= 1.4.4 / 1.5.22, the probe of 2026-12-02)
AGENT_META_KEYS: tuple[str, ...] = ("antigravity.google/conversation_id",)
SWARM_META_KEYS: tuple[str, ...] = ("antigravity.google/root_conversation_id",)
_MAX_SESSION = 64   # session_shell's limit on a session id
NAMED_SESSION = re.compile(r"^ag-[0-9a-f]{10}-")   # a named agent's own session (Agent.session)


@dataclass(frozen=True)
class Agent:
    """One caller. `id` "" is the implicit agent (no per-agent `_meta`); `root` is the swarm's id when the request
    named one (it names no agent)."""

    id: str = ""
    root: str | None = None

    @property
    def implicit(self) -> bool:
        return not self.id

    def session(self, session_id: str) -> str:
        """The session a call of this agent runs in: the implicit agent's is `session_id` as given (unchanged); a named
        agent's is its own — prefixed with a hash of its id, so no other agent's call can reach it."""
        if self.implicit:
            return session_id
        tag = hashlib.sha256(self.id.encode()).hexdigest()[:10]
        own = f"ag-{tag}-{session_id}"
        if len(own) > _MAX_SESSION:   # a long session id: still its own, still a valid one
            own = f"ag-{tag}-h{hashlib.sha256(session_id.encode()).hexdigest()[:24]}"
        return own

    def foreign(self, session_id: str) -> bool:
        """Is `session_id` a named agent's own session, which this call must not reach? Only the implicit agent's ids
        are taken as given; a named agent's ids are always prefixed with its own tag, so they never reach another's."""
        return self.implicit and bool(NAMED_SESSION.match(session_id))


IMPLICIT = Agent()


def _first(extra: dict[str, Any], keys: tuple[str, ...]) -> str | None:
    for k in keys:
        v = extra.get(k)
        if isinstance(v, str) and v.strip():
            return v.strip()
    return None


def resolve(ctx: Any) -> Agent:
    """The agent a tool call comes from: the request's `_meta` (the MCP SDK keeps a request's `_meta` on
    `ctx.request_context.meta`, its keys beyond the spec's in `model_extra`), else the implicit agent. Never raises: a
    context with no request or no `_meta` is the implicit agent."""
    try:
        meta = getattr(ctx.request_context, "meta", None)
    except (AttributeError, ValueError):   # FastMCP raises ValueError outside a request
        return IMPLICIT
    extra = getattr(meta, "model_extra", None)
    if not isinstance(extra, dict):
        return IMPLICIT
    return Agent(id=_first(extra, AGENT_META_KEYS) or "", root=_first(extra, SWARM_META_KEYS))
