# dashboard.py

> [!abstract] Role
> The node telemetry page — a prototype ([[Node telemetry]]): `hpc-bridge dashboard` writes one self-contained HTML file (no network, nothing fetched; its styles, script and data inline) from [[telemetry]] `timeline`, or serves it on 127.0.0.1. Laid out as the **timeline wall** (the design survey's direction C, picked by the user, 2026-12-16). It reads the ledger only.

## What it does

- **`main(argv)`** (`hpc-bridge dashboard`, dispatched by [[server]] `main`): `--state-dir` (default the state dir), `--out` (default `<state dir>/dashboard.html`), `--hours` (3: the 15 min, 1 h and 3 h views), `--serve` and `--port` (8765). No ledger there: exit 1, nothing created.
- **`page(state_dir, hours=…)`**: the page from that ledger (`Ledger.open`, never created just to look) — `render(telemetry.timeline(…))`.
- **`render(payload, note=…, source=…, refresh_s=…)`**: one HTML document: `dashboard_page/core.css` inline, the payload inside ONE `<script type="application/json" id="hpcb-data">` (`script_json`: `<`, `>`, `&` and the two line separators escaped inside its strings, so no text can end the element), then `data.js`, `ui.js`, `wall.js`, `page.js` in one strict IIFE. Every text the page shows goes in by `textContent` (the script's own rule; no `innerHTML`).
- **`serve(state_dir, port=…, hours=…)`**: a `ThreadingHTTPServer` bound to 127.0.0.1 only; `/` is the page, rebuilt at each load and reloading itself every `REFRESH_S` (60 s); any other path 404, a Host header naming anything but `localhost` / `127.0.0.1` (any case, any port) 403 (DNS rebinding); an unreadable ledger is said on the page, never a traceback. The ledger's path is shown with the home directory as `~`.

## The layout: the timeline wall (`dashboard_page/`)

Ported from the design mockup (`_live/dashboard-design/mockups/c-timeline-wall.html`, its `src/`), its look and its validated colours kept; `data.js` replaces the mockup's simulation with the embedded data.

- **Top:** the brand, the source (or the demo's DEMO note), the clock ("now" is the last column), the theme button (auto / light / dark). One filter row: the time window (15 min · 1 h · 3 h; more with `--hours`), facility, holder kind, flag; the whole drill path in the URL hash (`#w=1h&h=<holder>&n=<node>`).
- **The fleet line:** nodes shown, reporting, not reporting, ended; what bills now, per unit (never added across units; a holder whose rate is not known here is said, never counted as 0); idle while billed now and accrued in the window, per unit.
- **The wall** (`wall.js`): one row per holder, **ordered by waste so far** (`ui.js` `rankHolders`: idle while billed now — GPUs before CPUs — then idle earlier in the window, each by what it accrued; then an OOM kill, memory risk, unknown; then by rate). One cell per minute (2 minutes at 3 h), now at the right; a collapsed holder row's cell is the median utilisation of its reporting nodes (the blue ramp), with the share of its nodes idle while billed as a magenta bar (◐) from the baseline, at memory risk as amber (▲), not reporting as a grey hatch from the top ("?"), and an OOM kill as a red ✕ (the only red). Flags now (with since / ago) on the left, idle while billed accrued (in the holder's unit, short) on the right. One crosshair through every row, with the clock. ▸ expands a holder into one row per node (flagged first), rendered only when open.
- **The drawer** (`ui.js`): a holder's node × time heatmap with margins (min / median / max across nodes on top, each node's mean on the right), its flag sentences, its billing as the ledger words it, and its node table; a node's small multiples — job CPU, node CPU, load per CPU, job memory, node memory, then each GPU's utilisation and memory — one axis each, one shared time axis and crosshair, a hatch where it sent nothing; and its last sample as the ledger kept it.
- **Width:** the wall's time axis narrows with the page; below ~880 px the wall scrolls inside its own box. The page never widens past the screen (a stable scroll-bar gutter, so the wall sized once never gets pushed past it).
- **Colours:** the blue metric ramp (five bins), magenta waste, amber risk, red failure (OOM only), grey hatched unknown — each validated light and dark with the dataviz skill's script (the mockups' README); status colours only on flags, always with their icon and label; no green.

## See also
[[Node telemetry]] · [[telemetry]] · `scripts/dashboard_demo.py` (the demo: ~600 simulated nodes, no facility)
