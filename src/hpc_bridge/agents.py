"""Who is calling: the one place hpc-bridge tells agents apart (swarm phase 2; vault `Planned/Agent swarms.md` §5).

What it is: hpc-bridge serves one agent, and a client that says nothing of its agents is that one agent (the IMPLICIT
agent: everything behaves as it always has). When a harness runs several agents through one hpc-bridge process, each
call says which agent makes it. The server keys each agent's own work on its id — its shell session and its busy
guard — so two agents never share a shell and a hang stays in its own agent; and the spend yes on the CONVERSATION
(`Agent.consent`, `yes_covers`): consent is the user's, so a yes any agent of a conversation relays covers every agent
of it, and an agent of another conversation, or the implicit agent, still needs its own. No tool's schema has an
argument for this.

`resolve` reads, in order:
1. the request's own MCP `_meta`, which the harness sets and the model cannot write (`META_SOURCES`): a per-agent key
   and a root key (the conversation the agents belong to). Codex's keys carry no vendor prefix, so they are read only
   beside its own turn metadata, never alone; its root thread (its id is the root) is the main agent;
2. else the STAMP: two reserved keys, `_hpcb_agent` and `_hpcb_root`, that a harness's hook writes into the tool
   call's arguments (`hooks/agent_stamp.py`). The server takes them off in its outermost tool-call wrapper
   (`take_stamp`), before the arguments are validated, journalled or put in a headline, and carries them here for the
   call (`stamped`, a context variable); no tool ever receives them. A `_meta` root wins over a stamped one, and a
   stamped agent named `main:…` is refused (the server derives main names);
3. else the conversation this server LEARNT it serves: the first stamped call's root (`stamped_root`; the newest
   when a later one differs — a /clear'd session —, never merged) is kept on its app (`AppCtx.conversation`), and an
   unstamped call is then that conversation's main agent — Claude Code's auto mode leaves the main thread's own calls
   unstamped;
4. else the implicit agent.

The harnesses' key names live here and in `hooks/agent_stamp.py`, and nowhere else.

A harness's MAIN agent — Claude Code's main thread, stamped with an empty agent and the root (its subagents carry an
id, it has none), or unstamped once the conversation is learnt; Codex's root thread — stays the implicit agent for its
shell: the same session as a call with no stamp, so a one-agent session is unchanged. Its yes is its conversation's,
which its subagents share. It has a NAME (`Agent.name`, `main:<root>`), so it may coordinate a swarm whose workers are
the agents of its root. A swarm's roles — its coordinator, a node handle's holder — are keyed on `name`; an agent's
shell on `id`; a spend yes on `consent`.
"""
from __future__ import annotations

import hashlib
import re
from collections.abc import Collection, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, replace
from typing import Any

# The harnesses' own `_meta`, in order: (the per-agent key, the root key, a key that must sit beside them or None,
# whether an agent whose id IS the root is the harness's main agent).
META_SOURCES: tuple[tuple[str, str, str | None, bool], ...] = (
    # Antigravity CLI >= 1.4.4 / 1.5.22 (the probe of 2026-12-02): vendor-prefixed, read as they come
    ("antigravity.google/conversation_id", "antigravity.google/root_conversation_id", None, False),
    # Codex >= 0.162.0: `threadId` per agent, `sessionId` shared by the root thread and all its descendants; no prefix.
    # The root thread's sessionId is its own threadId (codex-rs core session.rs: "session_id is equal to the root
    # thread's ID"; a child's must differ), so that thread is the main agent: a one-agent Codex session is unchanged.
    ("threadId", "sessionId", "x-codex-turn-metadata", True),
)
# The stamp: the reserved argument keys a harness's hook writes (hooks/agent_stamp.py); never in any tool's schema
STAMP_AGENT, STAMP_ROOT = "_hpcb_agent", "_hpcb_root"
STAMP_KEYS: tuple[str, ...] = (STAMP_AGENT, STAMP_ROOT)
MAIN_PREFIX = "main:"   # the main agent's name: this, then its root
ROOT_PREFIX = "root:"   # a spend yes given in a conversation: held under this, then its root (Agent.consent)
_MAX_ID = 256           # a longer id is not one a harness gives
_MAX_SESSION = 64   # session_shell's limit on a session id
NAMED_SESSION = re.compile(r"^ag-[0-9a-f]{10}-")   # a named agent's own session (Agent.session)
_STAMP: ContextVar[dict[str, Any] | None] = ContextVar("hpc_bridge_agent_stamp", default=None)


@dataclass(frozen=True)
class Agent:
    """One caller. `id` "" is the implicit agent (no per-agent id); `root` is the conversation its harness named (it
    names no agent by itself); `main`: a hook's stamp said this is its root's own main agent."""

    id: str = ""
    root: str | None = None
    main: bool = False

    @property
    def implicit(self) -> bool:
        return not self.id

    @property
    def consent(self) -> str:
        """The key a spend yes of this agent is held under (a block's, a budget envelope's): its conversation's,
        `root:` and its root, so one yes covers every agent of that conversation; with no root, its own id — "" for
        the implicit agent."""
        return f"{ROOT_PREFIX}{self.root}" if self.root else self.id

    @property
    def name(self) -> str:
        """Who this agent is in a swarm's roles (its coordinator, a node handle's holder): its id; the main agent's,
        `main:` and its root; else "" — no name, never a coordinator nor a node's holder."""
        if self.id:
            return self.id
        return f"{MAIN_PREFIX}{self.root}" if self.main and self.root else ""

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


def _text(v: Any) -> str | None:
    if isinstance(v, str) and v.strip() and len(v.strip()) <= _MAX_ID:
        return v.strip()
    return None


def yes_covers(keys: Collection[str], consent: str) -> bool:
    """Does a spend yes held under `keys` (the consent keys of the calls that gave it) cover a call whose key is
    `consent`? It covers every agent of a conversation one was given in, and no other; none recorded (a yes set
    directly, as before agents were told apart) is the implicit agent's."""
    return consent in keys or (not keys and consent == "")


def _first(extra: dict[str, Any], keys: tuple[str, ...]) -> str | None:
    for k in keys:
        if (v := _text(extra.get(k))) is not None:
            return v
    return None


# ---- the stamp: taken off the arguments, carried for the call ------------------------------------------------------

def take_stamp(arguments: Any) -> tuple[Any, dict[str, Any] | None]:
    """A tool call's arguments without the reserved keys, and what those keys held (None: the call carried none).
    The arguments come back as given when they carry none. Never raises."""
    if not isinstance(arguments, dict) or not any(k in arguments for k in STAMP_KEYS):
        return arguments, None
    return ({k: v for k, v in arguments.items() if k not in STAMP_KEYS},
            {k: arguments[k] for k in STAMP_KEYS if k in arguments})


@contextmanager
def stamped(stamp: dict[str, Any] | None) -> Iterator[None]:
    """The call's stamp, for `resolve`, while the call runs (and in every task it starts)."""
    token = _STAMP.set(stamp)
    try:
        yield
    finally:
        _STAMP.reset(token)


def _from_stamp(stamp: dict[str, Any] | None) -> Agent | None:
    """The agent a stamp names: a subagent (its id, its root), or the main agent (an empty agent and a root, as the
    hook writes for an agent with no id of its own). Anything else names none."""
    if not stamp:
        return None
    agent, root = _text(stamp.get(STAMP_AGENT)), _text(stamp.get(STAMP_ROOT))
    if agent is not None and agent.startswith(MAIN_PREFIX):   # reserved: the server derives main names, never a hook
        return None
    if agent is not None:
        return Agent(id=agent, root=root)
    if root is not None and stamp.get(STAMP_AGENT) == "":
        return Agent(root=root, main=True)
    return None


# ---- the resolver ----------------------------------------------------------------------------------------------------

def _from_meta(ctx: Any) -> Agent | None:
    """The agent the request's own `_meta` names (the MCP SDK keeps a request's `_meta` on
    `ctx.request_context.meta`, its keys beyond the spec's in `model_extra`): the first source whose keys it carries.
    A root alone is an Agent with no id. None when it names nothing, or there is no request."""
    try:
        meta = getattr(ctx.request_context, "meta", None)
    except (AttributeError, ValueError):   # FastMCP raises ValueError outside a request
        return None
    extra = getattr(meta, "model_extra", None)
    if not isinstance(extra, dict):
        return None
    for agent_key, root_key, beside, root_is_main in META_SOURCES:
        if beside is not None and beside not in extra:
            continue
        agent, root = _first(extra, (agent_key,)), _first(extra, (root_key,))
        if root_is_main and agent is not None and agent == root:
            return Agent(root=root, main=True)
        if agent is not None or root is not None:
            return Agent(id=agent or "", root=root)
    return None


def _app(ctx: Any) -> Any:
    try:
        return getattr(ctx.request_context, "lifespan_context", None)
    except (AttributeError, ValueError):
        return None


def stamped_root(ctx: Any) -> str | None:
    """The conversation this call's STAMP names, when its root is the one `resolve` takes (no `_meta` root wins over
    it): what a server learns it serves (`AppCtx.conversation`). None for anything else — a `_meta` root included."""
    stamp = _from_stamp(_STAMP.get())
    if stamp is None or stamp.root is None:
        return None
    meta = _from_meta(ctx)
    return None if meta is not None and (meta.id or meta.root) else stamp.root


def resolve(ctx: Any) -> Agent:
    """The agent a tool call comes from: the request's `_meta` when it names an agent (or the harness's main agent);
    else the call's stamp, its root a `_meta` root's where there is one; else what `_meta` said of the root alone;
    else, once a stamped call has shown this server the conversation it serves (`AppCtx.conversation`), that
    conversation's main agent — an unstamped call is its main thread (Claude Code's auto mode leaves the main thread's
    own calls unstamped); else the implicit agent. Never raises."""
    meta = _from_meta(ctx)
    if meta is not None and (meta.id or meta.main):
        return meta
    stamp = _from_stamp(_STAMP.get())
    if stamp is not None:
        if meta is not None and meta.root and stamp.root != meta.root:   # the harness's root wins over a stamped one
            return replace(stamp, root=meta.root)
        return stamp
    if meta is not None:
        return meta
    learnt = _text(getattr(_app(ctx), "conversation", None))
    return Agent(root=learnt, main=True) if learnt is not None else IMPLICIT
