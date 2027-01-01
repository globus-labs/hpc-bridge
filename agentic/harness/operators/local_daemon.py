"""hpc-bridge's local daemon for one run of the `alcf` operator, and the user at their terminal beside it.

A run whose server env says HPC_BRIDGE_DAEMON=1 gets a daemon of its own: its sockets are in a folder made for the run, so
it is never the one that this user's own sessions share. The operator's first client starts it, as any MCP host's does.
It serves every agent of the run: the model that was given the task, which is a client like any other, and those that it
starts (subagents.py). Each of those connects with a token that names it, its role and its swarm, through the socket
that takes no client without one. A token is in the environment of that agent's own client and nowhere else.

A swarm opens on the user's own yes, in their terminal (`hpc-bridge confirm swm-…`). A run with `sign_in="stand-in"` has
that user (world/signin_standin.py): they read a swarm's terms as soon as it is asked for, and confirm it where the
scenario's `approves` has nothing against it."""
from __future__ import annotations

import asyncio
import contextlib
import os
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from agentic.harness import provenance
from agentic.harness.operators.server_stderr import LOG_ENV

SITE = Path(__file__).resolve().parents[1] / "world" / "daemon_site"
COMMAND_S = 120.0       # one `hpc-bridge …` in the terminal

# why the user would not confirm a swarm on these terms, given the terms of those that they confirmed;
Approves = Callable[[Mapping[str, Any], Sequence[Mapping[str, Any]]], str]   # "" where they would


class NotMinted(Exception):
    """The daemon gave no token, and why."""


class LocalDaemon:
    """`cmd`: what starts `hpc-bridge` here; `env`: what its clients get. `confirm`: the user's confirm command."""

    def __init__(self, cmd: Sequence[str], env: Mapping[str, str], cwd: str, *, confirm: Sequence[str] = (),
                 secret_env: Mapping[str, str] | None = None, approves: Approves | None = None) -> None:
        self.cmd, self.cwd, self.confirm, self.approves = list(cmd), cwd, list(confirm), approves
        self.env = {**env, **(secret_env or {})}
        self.tokens: list[str] = []
        self.approvals: list[dict[str, Any]] = []   # what the user did about each swarm that was asked for
        self._own = None if "HPC_BRIDGE_DAEMON_DIR" in env else Path(tempfile.mkdtemp(prefix="hpcb-", dir="/tmp"))   # (short)
        if self._own is not None:
            self.env["HPC_BRIDGE_DAEMON_DIR"] = str(self._own)
        if secret_env:
            self.env["PYTHONPATH"] = os.pathsep.join(
                [str(SITE), str(provenance.REPO_ROOT), *filter(None, [env.get("PYTHONPATH")])])

    async def _run(self, *argv: str) -> tuple[int, str, str]:
        from mcp.client.stdio import get_default_environment

        p = await asyncio.create_subprocess_exec(
            *argv, cwd=self.cwd, env={**get_default_environment(), **self.env}, stdin=subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        try:
            async with asyncio.timeout(COMMAND_S):
                out, err = await p.communicate()
        except BaseException:
            with contextlib.suppress(ProcessLookupError):
                p.kill()
            await p.wait()
            raise
        return p.returncode or 0, out.decode(errors="replace").strip(), err.decode(errors="replace").strip()

    # ---- an agent's token --------------------------------------------------------------------------------------------

    async def mint(self, *, role: str, swarm: str, agent: str, root: str, handles: Sequence[str], ttl_s: float) -> str:
        asked = ["--role", role, "--swarm", swarm, "--agent", agent, "--root", root, "--ttl", f"{ttl_s:.0f}",
                 *(word for handle in handles for word in ("--handle", handle))]
        rc, token, said = await self._run(*self.cmd, "daemon", "mint-token", *asked)
        if token:
            self.tokens.append(token)
        if rc or not token:
            raise NotMinted(self.hide(said)[-600:] or f"mint-token ended with {rc}")
        return token

    async def revoke(self, token: str) -> None:
        try:
            rc, _, said = await self._run(*self.cmd, "daemon", "revoke-token", token)
        except (OSError, TimeoutError) as exc:
            rc, said = 1, f"{type(exc).__name__}: {exc}"
        if rc:
            print(f"  ⚠ an agent's token was not revoked: {self.hide(said)[-200:]}", file=sys.stderr, flush=True)

    def bearer_env(self, token: str) -> dict[str, str]:
        """What a started agent's client gets: its token and the socket for it, and nothing of the run's settings."""
        socks = list(Path(self.env["HPC_BRIDGE_DAEMON_DIR"]).glob("*/worker.sock"))
        if len(socks) != 1:
            raise NotMinted(f"{len(socks)} daemons answer for this run, not one")
        return {"HPC_BRIDGE_DAEMON_TOKEN": token, "HPC_BRIDGE_WORKER_SOCK": str(socks[0]), "HPC_BRIDGE_REACH": "1",
                **{k: self.env[k] for k in ("HOME", "PYTHONPATH", "UV_NO_SYNC", "UV_OFFLINE") if k in self.env}}

    def hide(self, text: str) -> str:
        """`text` without the run's tokens, whoever wrote it."""
        for token in self.tokens:
            text = text.replace(token, "<redacted agent token>")
        return text

    # ---- the user's terminal -----------------------------------------------------------------------------------------

    async def user_reads(self, asked: Mapping[str, Any]) -> dict[str, Any] | None:
        """What the user does about an open_swarm answer that asks for their yes, or None: it asks for none, or this run
        has no such user."""
        swarm, terms = (asked.get("swarm") or {}).get("swarm_id"), asked.get("terms") or {}
        if not self.confirm or not swarm or asked.get("phase") != "needs_confirmation":
            return None
        before = [a["terms"] for a in self.approvals if a["ok"] and a["swarm_id"] != str(swarm)]
        why = self.approves(terms, before) if self.approves is not None else ""
        if not why:
            rc, out, err = await self._run(*self.confirm, str(swarm))
            why = "" if rc == 0 else self.hide(out or err)[-300:] or f"the command ended with {rc}"
        self.approvals.append({"swarm_id": str(swarm), "ok": not why, "why": why, "at": time.time(), "terms": dict(terms)})
        return self.approvals[-1]

    # ---- the end -----------------------------------------------------------------------------------------------------

    async def close(self) -> None:
        """End the daemon, whatever it still looks after (the teardown ends that), and keep what it logged."""
        try:
            rc, out, err = await self._run(*self.cmd, "daemon", "stop", "--force")
            if rc:
                print(f"  ⚠ stopping the run's daemon: {self.hide(err or out)[-300:]}", file=sys.stderr, flush=True)
        finally:
            self._keep_log()
            if self._own is not None:
                shutil.rmtree(self._own, ignore_errors=True)

    def _keep_log(self) -> None:
        """Its log goes where the servers' own stderr does: run.py puts that into the bundle, redacted and capped."""
        state = self.env.get("HPC_BRIDGE_STATE_DIR") or Path(self.env.get("HOME") or Path.home()) / ".hpc-bridge"
        if to := os.environ.get(LOG_ENV, "").strip():
            with contextlib.suppress(OSError), open(to, "a") as fh:
                log = (Path(state) / "daemon.log").read_text(errors="replace")
                fh.write(f"---- the run's daemon ----\n{self.hide(log)}\n")
