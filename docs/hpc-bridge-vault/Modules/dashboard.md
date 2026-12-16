# dashboard.py

> [!abstract] Role
> The node telemetry page — a prototype ([[Node telemetry]]): `hpc-bridge dashboard` writes one self-contained HTML file (no network, nothing fetched; styles and a small hover script inline) from [[telemetry]] `view`, or serves it on 127.0.0.1. It reads the ledger only.

## What it does

- **`main(argv)`** (`hpc-bridge dashboard`, dispatched by [[server]] `main`): `--state-dir` (default the state dir), `--out` (default `<state dir>/dashboard.html`), `--hours` (6), `--serve` and `--port` (8765). No ledger there: exit 1, nothing created.
- **`page(state_dir, hours=…)`**: the page from that ledger (`Ledger.open`, never created just to look).
- **`serve(state_dir, port=…, hours=…)`**: a `ThreadingHTTPServer` bound to 127.0.0.1 only; `/` is the page, rebuilt at each load and reloading itself every `REFRESH_S` (60 s); any other path 404, a Host header naming anything but `localhost` / `127.0.0.1` (any case, any port) 403 (DNS rebinding); an unreadable ledger is said on the page, never a traceback. The ledger's path is shown with the home directory as `~`.
- **`render(holdings, now, …)`**: tiles, the flag key, a card per steward (worst flag first) with its holder, node, billing, flags (icon + label + detail), three charts and a table view. Every text escaped.
- **`chart(points, value, …)`**: one small chart, 0–100 % against the page's one time window: a 2 px line broken where samples are further apart than `telemetry.GAP_PERIODS` periods, a 10 % wash, the newest value labelled at its end with a ringed 8 px dot, hairlines at 0 and 100; its hover points in `data-pts` (x, value, time).
- Colours: the dataviz skill's reference slot 1 (validated light and dark), status colours only on flags with their own shapes; dark mode by `prefers-color-scheme` and a `data-theme` scope.

## See also
[[Node telemetry]] · [[telemetry]] · `scripts/dashboard_demo.py` (the demo: simulated samples, no facility)
