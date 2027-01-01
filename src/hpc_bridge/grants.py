"""What a token lets the agent that connects with it do (Wave 3C-3b, decision D3; vault `Modules/grants.md`).

What it is: the local daemon (hpc_bridge.daemon) serves whoever of this user connects, and takes a client's word for
which of its agents calls. A parent that starts an agent of its own for one swarm need not trust it that far. It has the
daemon mint a token (`hpc-bridge daemon mint-token`) and starts the agent with it. A client that connects with a token
is that one agent, in that one role, in that one swarm (`Grant`), whatever it says of itself, and has the tools of the
role alone (`TOOLS`).

Where it is held: the daemon looks a token up as its client connects (`Grants`), and the server asks at every call
whether it still stands (`standing`) and whether it covers the call (`covered`), before the tool hears of it. The rest
is as for any agent of that role: `Agent.grant` tells `swarm._role`, `swarm.worker_in` and `swarm.manages` which it is,
and what it may see, wait for and spend follows from those.

A token is opaque and lives in the daemon that minted it, which keeps a digest of it alone. It ends with that daemon,
with its swarm, at its time (`TTL_MAX_S` at the latest), when it is revoked, and a lead's when the coordinator takes the
role back or gives it anew.
"""
from __future__ import annotations

import hashlib
import math
import secrets
import sqlite3
import time
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, get_args

from . import ledger_session, swarm, swarm_nodes
from .agents import RESERVED_PREFIXES, Agent, named
from .ledger import SWARM_MAX_HOURS, LedgerError

if TYPE_CHECKING:
    from .context import AppCtx

Role = Literal["swarm_lead", "worker"]
ROLES: tuple[Role, ...] = get_args(Role)
TTL_MAX_S = SWARM_MAX_HOURS * 3600.0   # no swarm is open for longer

# The tools of each role. What else there is starts other spend, signs in, or is the session's.
_WORKERS = frozenset({"run_shell", "poll_task", "cancel", "status", "node_telemetry", "wait_for"})
TOOLS: dict[Role, frozenset[str]] = {"worker": _WORKERS, "swarm_lead": _WORKERS | {"assign_node", "open_swarm"}}


class NotGranted(Exception):
    """A token does not let its bearer do this, and why: a sentence with no final period."""


class _Unread(NotGranted):
    """…because the ledger, which would say, cannot be read now."""


@dataclass(eq=False)
class Grant:
    """What one token lets its bearer do."""

    role: Role
    agent: str              # who the bearer is (`Agent.id`)…
    root: str | None        # …and of which conversation (`Agent.root`)
    swarm_id: str
    expires_at: float       # epoch seconds
    lead_gen: int | None = None   # a lead's: which of the swarm's leads it is (`Ledger.set_swarm_lead`)
    handles: frozenset[str] = frozenset()   # a worker's: the nodes it may use, by their handles; none: any given to it
    revoked: bool = False

    @property
    def bearer(self) -> Agent:
        return Agent(id=self.agent, root=self.root, grant=self)

    @property
    def reason(self) -> str:
        """The role as a refusal names it (`swarm._role`)."""
        return "swarm_lead" if self.role == "swarm_lead" else "swarm_worker"

    def over(self) -> bool:
        """Whether it was revoked or its time is up."""
        return self.revoked or time.time() >= self.expires_at

    def leads(self, row: Mapping[str, Any]) -> bool:
        """Whether it makes its bearer the lead of a swarm, by its row in the ledger, now. The coordinator may have
        given the role out anew since, to the same agent too."""
        return (self.role == "swarm_lead" and not self.over()
                and (row.get("id"), row.get("lead_gen")) == (self.swarm_id, self.lead_gen))

    def covers(self, handle: Mapping[str, Any] | None) -> bool:
        """Whether a node's handle, by its row in the ledger, is one that the bearer may use where it is its own."""
        return (handle is not None and handle["swarm_id"] == self.swarm_id
                and (not self.handles or handle["handle"] in self.handles))


class Grants:
    """The tokens one daemon has minted, each by its digest."""

    def __init__(self) -> None:
        self._by: dict[str, Grant] = {}

    @staticmethod
    def _digest(token: str) -> str:
        return hashlib.sha256(token.encode("utf-8", "surrogateescape")).hexdigest()

    def add(self, grant: Grant) -> str:
        """A new token for `grant`. It is said once, here."""
        self._by = {digest: g for digest, g in self._by.items() if not g.over()}
        token = f"hpcbt-{secrets.token_urlsafe(24)}"
        self._by[self._digest(token)] = grant
        return token

    def of(self, token: Any) -> Grant | None:
        return self._by.get(self._digest(token)) if isinstance(token, str) else None

    def revoke(self, token: Any) -> bool:
        """End a token now, for a client that is connected with it too. False: there is no such token."""
        if (grant := self.of(token)) is None:
            return False
        grant.revoked = True
        return True


# ---- minting ---------------------------------------------------------------------------------------------------------

def mint(app: AppCtx, *, role: Any, swarm_id: Any, agent: Any, root: Any = None, handles: Any = (),
         ttl_s: Any = None) -> Grant:
    """What a token for `agent` is to let it do in the open swarm `swarm_id`, which this process looks after. A lead's
    takes the role that the coordinator has given out (`open_swarm(delegate=…)`), as the agent itself would by its
    handle. The nodes that a worker's names are its own from now on, as by its first command on each. Raises
    NotGranted."""
    if role not in ROLES:
        raise NotGranted(f"a token's role is {' or '.join(ROLES)}, not {str(role)[:40]!r}")
    who, chat = named(agent), None if root is None else named(root)
    if who is None or who.startswith(RESERVED_PREFIXES):
        raise NotGranted(f"{str(agent)[:80]!r} cannot be an agent's name: it is 1 to 256 printable characters and does "
                         f"not begin with {' or '.join(RESERVED_PREFIXES)}")
    if root is not None and chat is None:
        raise NotGranted(f"{str(root)[:80]!r} cannot be a conversation's id")
    if ttl_s is not None and (isinstance(ttl_s, bool) or not (
            isinstance(ttl_s, int | float) and math.isfinite(ttl_s) and ttl_s > 0)):
        raise NotGranted("a token's time is a number of seconds above 0")
    if not isinstance(handles, list | tuple):
        raise NotGranted("a token's nodes are a list of their handles")
    led, sid = ledger_session.ledger_of(app), str(swarm_id)
    row = led.swarm(sid) if swarm.SWARM_ID.match(sid) else None
    if row is None or row["state"] != "open":
        raise NotGranted(f"{sid[:40]!r} is no swarm that is open")
    if not led.take_swarm(sid, ledger_session.owner_of(app), now=swarm_nodes._now(), stale_s=swarm_nodes.STALE_S):
        raise NotGranted(f"another hpc-bridge process (pid {row.get('owner_pid')}) looks after swarm {sid}, and a "
                         "token is good only at the daemon that looks after its swarm")
    if any(swarm._coordinator(r) == who for r in led.swarms(states=("requested", "open", "closing"))):
        raise NotGranted(f"{who!r} coordinates a swarm, and a token is for another agent than its coordinator")
    if row.get("root_id") and chat not in (None, row["root_id"]):
        raise NotGranted(f"swarm {sid} is another conversation's than {chat!r}")
    grant = Grant(role=role, agent=who, root=row.get("root_id") or chat, swarm_id=sid,
                  expires_at=time.time() + min(TTL_MAX_S, ttl_s or TTL_MAX_S))
    if role == "swarm_lead":
        if handles:
            raise NotGranted("the nodes a token is for are a worker's: a lead has all of its swarm's to give out")
        if not row.get("lead_handle"):
            raise NotGranted(f"the coordinator of swarm {sid} has named no lead: it calls "
                             f"open_swarm(swarm_id=\"{sid}\", delegate=\"…\") first")
        took = swarm._claim(app, Agent(id=who, root=grant.root), led, row, sid, str(row["lead_handle"]))
        if took.phase != "open":
            raise NotGranted(str(took.notice).rstrip("."))
        grant.lead_gen = int((led.swarm(sid) or row)["lead_gen"])
        return grant
    if handles:   # its own from now on: all of them, or none of them and no token
        nodes, most = [str(h) for h in handles], swarm_nodes._terms(row).nodes_per_agent
        why, handle = led.bind_handles(sid, nodes, who, per_agent=most)
        if why == "other":
            raise NotGranted(f"node {handle} is another agent's already, so it cannot be {who!r}'s: give it back with "
                             f"cancel(\"{handle}\") and assign another (assign_node)")
        if why == "per_agent_max":
            raise NotGranted(f"an agent of swarm {sid} may hold {most} node(s) at once, and {handle} would be one more "
                             f"for {who!r}")
        if why != "ok":
            raise NotGranted(f"{handle[:40]!r} is no node of swarm {sid} that {who!r} may use")
        grant.handles = frozenset(nodes)
    return grant


# ---- every call ------------------------------------------------------------------------------------------------------

def standing(app: AppCtx, grant: Grant) -> dict[str, Any]:
    """The swarm's row, where the grant lets its bearer do anything now: read afresh each time. Raises NotGranted, also
    where the ledger cannot say."""
    if grant.revoked:
        raise NotGranted("this agent's token was revoked")
    if grant.over():
        raise NotGranted("this agent's token has expired")
    row = _read(app, lambda led: led.swarm(grant.swarm_id))
    if row is None or row["state"] not in ("open", "closing"):
        raise NotGranted(f"swarm {grant.swarm_id} is closed, and this agent's token was for it alone")
    if grant.role == "swarm_lead" and (row["lead_gen"], row["lead_id"]) != (grant.lead_gen, grant.agent):
        raise NotGranted(f"the coordinator of swarm {grant.swarm_id} took the lead's role back from this agent")
    return dict(row)


def ended(app: AppCtx, grant: Grant) -> bool:
    """Whether the grant will never again let its bearer do anything. Not while the ledger, which says so, cannot be
    read: then it ends at its time."""
    try:
        standing(app, grant)
    except NotGranted as exc:
        return not isinstance(exc, _Unread)
    return False


def no_tool(grant: Grant) -> NotGranted:
    """What is said of a tool that is not of the grant's role."""
    return NotGranted(f"{_who(grant)} has the tools {', '.join(sorted(TOOLS[grant.role]))}, and no other. Ask its "
                      "coordinator about the rest")


def covered(app: AppCtx, grant: Grant, tool: str, given: Mapping[str, Any], defaults: Mapping[str, Any]
            ) -> dict[str, Any]:
    """The arguments to add to a call of `tool` with `given`, every argument as the tool would get it. Raises NotGranted
    for a call that the grant does not cover. Of an id that is no node's handle, the tool itself says whether it is the
    agent's, as for any agent of its role."""
    row, lead = standing(app, grant), grant.role == "swarm_lead"
    if tool not in TOOLS[grant.role]:
        raise no_tool(grant)
    sid, home = grant.swarm_id, app.facility_manager.facilities.get(str(row["facility"]))
    if "swarm_id" in given and given["swarm_id"] != sid:
        raise NotGranted(f"{_who(grant)} has to do with that swarm alone")
    if (at := given.get("facility")) is not None and at not in ({row["facility"]} if home is None else home.names):
        raise NotGranted(f"swarm {sid} is on {row['facility']}: leave facility out")
    for ident in (str(i).strip() for i in (given.get("id"), given.get("task_id"), given.get("node"),
                                           *(given.get("ids") or ())) if i is not None):
        handle = ident.partition(".")[0]
        if ident.startswith("hnd-") and not grant.covers(_read(app, lambda led, h=handle: led.swarm_handle(h))):
            raise NotGranted(f"{handle[:40]!r} is no node that this agent's token lets it use")
    if tool == "run_shell" and given["node"] is not None and not swarm_nodes.HANDLE.match(given["node"]):
        raise NotGranted(f"{given['node'][:40]!r} is no node's handle (hnd-…)")
    if tool == "run_shell" and given["node"] is None:
        if lead:
            raise NotGranted("a lead runs commands on a node it holds, and nowhere else: give its handle (node=…)")
        if given["shape"] != "login" or given["confirm_spend"]:
            raise NotGranted("a worker runs commands on the node it was given (node=\"hnd-…\"), and free ones on the "
                             "login node (shape=\"login\"). It starts no compute block and confirms no spend")
        if home is None:
            raise NotGranted(f"{row['facility']}, where swarm {sid} is, is not connected in this session now. Ask the "
                             "coordinator to connect it")
        return {"facility": home.key}   # (the client connects to none itself)
    if tool == "poll_task" and lead and not given["task_id"].startswith("hnd-"):
        raise NotGranted("a lead polls the commands on a node it holds (hnd-….n), and no other")
    if tool == "cancel" and not given["id"].startswith("hnd-") and not (
            lead and (_read(app, lambda led: led.swarm_of_job(given["id"])) or {}).get("id") == sid):
        raise NotGranted("a lead takes the swarm's nodes back (hnd-…) and ends its jobs (job-…), and ends nothing else"
                         if lead else "a worker gives back the node it holds (hnd-…), and ends nothing else")
    if tool == "open_swarm" and {name for name, v in given.items() if v != defaults[name]} - {"facility"} != {
            "swarm_id", "add_nodes"}:
        raise NotGranted(f"a lead adds nodes to its swarm (open_swarm(swarm_id=\"{sid}\", add_nodes=…)), and does "
                         "nothing else with open_swarm")
    return {}


def _who(grant: Grant) -> str:
    return f"{'the lead' if grant.role == 'swarm_lead' else 'a worker'} of swarm {grant.swarm_id}"


def _read(app: AppCtx, what: Any) -> Any:
    """What `what` reads in the ledger. Raises NotGranted where it cannot be read: a bearer is never let through for
    that."""
    try:
        return what(ledger_session.ledger_of(app))
    except (LedgerError, sqlite3.Error) as exc:
        raise _Unread(f"hpc-bridge's ledger, which says what this agent may do, could not be read "
                      f"({type(exc).__name__}: {str(exc).rstrip('.')}). Call again") from exc
