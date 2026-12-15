#!/usr/bin/env python3
"""The fake cluster's EXPIRING exchange (vault `Planned/Stewards.md` §15; the steward rotation cell): Academy's own
exchange app — as `python -m academy.exchange.cloud` runs it, auth off — plus ONE aiohttp middleware that answers 403
"Token expired or revoked." (the hosted exchange's own answer for an expired token) to a request whose bearer token is
a stand-in hpc-bridge mints under its TEST-ONLY knob (hpc_bridge.stewards._stand_in: `hpcb-test.<expiry>.<hex>`) once
that expiry has passed. Every other request — no token, or any other — passes untouched, so a cell that mints none sees
Academy's exchange exactly. It never logs a token: refusals are counted, by path, on stderr (docker logs).

run_smoke.sh starts it in place of `-m academy.exchange.cloud` for a scenario that declares `EXCHANGE_EXPIRY = True`
(scenario_knobs.py), from the jail image's venv, with fakecluster/academy-exchange.toml:

    python exchange_expiry.py --config exchange.toml
"""
from __future__ import annotations

import argparse
import re
import sys
import time
from collections import Counter
from collections.abc import Awaitable, Callable

STAND_IN = re.compile(r"^Bearer hpcb-test\.(\d{9,12})\.[0-9a-f]{32}$")


def expired(auth: str, now: float) -> bool:
    """Is `auth` (a request's Authorization header) a stand-in token whose expiry has passed?"""
    m = STAND_IN.match(auth or "")
    return bool(m) and int(m.group(1)) <= now


def main() -> None:
    from academy.exchange.cloud.app import create_app
    from academy.exchange.cloud.config import ExchangeServingConfig
    from aiohttp import web

    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    args = ap.parse_args()
    config = ExchangeServingConfig.from_toml(args.config)
    config.logger.init_logger()
    refused: Counter[str] = Counter()

    @web.middleware
    async def expiry(request: web.Request,
                     handler: Callable[[web.Request], Awaitable[web.StreamResponse]]) -> web.StreamResponse:
        if expired(request.headers.get("Authorization", ""), time.time()):
            refused[request.path] += 1
            print(f"exchange_expiry: refused an expired stand-in token on {request.path} "
                  f"({sum(refused.values())} refused so far)", file=sys.stderr, flush=True)
            return web.Response(status=403, text="Token expired or revoked.")
        return await handler(request)

    app = create_app(config)
    app.middlewares.insert(0, expiry)
    web.run_app(app, host=config.host, port=config.port, print=None)


if __name__ == "__main__":
    main()
