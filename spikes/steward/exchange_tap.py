#!/usr/bin/env python3
"""Spike A7: the self-hosted exchange with a tap. Academy's own app (auth OFF), plus ONE aiohttp middleware that

- records each request's path, peer and a 12-hex sha256 of its Authorization header to <tap>/requests.jsonl (never
  the header itself), and
- answers 403 "Token expired or revoked." (the exchange's own answer for an expired token) to a request whose header
  hashes to a line of <tap>/revoked: a dummy credential's expiry, simulated.

  exchange_tap.py --config exchange.toml --tap /out/tap
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import time
from collections.abc import Awaitable, Callable

from academy.exchange.cloud.app import create_app
from academy.exchange.cloud.config import ExchangeServingConfig
from aiohttp import web


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    ap.add_argument("--tap", required=True)
    args = ap.parse_args()
    config = ExchangeServingConfig.from_toml(args.config)
    config.logger.init_logger()
    os.makedirs(args.tap, exist_ok=True)
    log = open(os.path.join(args.tap, "requests.jsonl"), "a", buffering=1)  # noqa: SIM115
    revoked_path = os.path.join(args.tap, "revoked")
    cache: dict[str, object] = {"mtime": None, "set": set()}

    def revoked() -> set[str]:
        try:
            m = os.stat(revoked_path).st_mtime
        except FileNotFoundError:
            return set()
        if m != cache["mtime"]:
            with open(revoked_path) as fh:
                cache["set"] = {ln.strip() for ln in fh if ln.strip()}
            cache["mtime"] = m
        return cache["set"]  # type: ignore[return-value]

    @web.middleware
    async def tap(request: web.Request,
                  handler: Callable[[web.Request], Awaitable[web.StreamResponse]]) -> web.StreamResponse:
        auth = request.headers.get("Authorization", "")
        h = hashlib.sha256(auth.encode()).hexdigest()[:12] if auth else None
        refused = h is not None and h in revoked()
        log.write(json.dumps({"t": time.time(), "method": request.method, "path": request.path, "auth": h,
                              "refused": refused, "peer": request.remote}) + "\n")
        if refused:
            return web.Response(status=403, text="Token expired or revoked.")
        return await handler(request)

    app = create_app(config)
    app.middlewares.insert(0, tap)
    web.run_app(app, host=config.host, port=config.port, print=None)


if __name__ == "__main__":
    main()
