"""The node telemetry page: `hpc-bridge dashboard` (vault `Planned/Node telemetry.md`). A prototype.

What it is: one self-contained HTML file — no network, nothing fetched, its styles and its small hover script inline —
written from hpc_bridge.telemetry's `view`: each node or slice a steward witnesses, over the last hours, with who holds
it (job, block or campaign; its session and envelope), what it bills (the meter's charged and committed; a block's time
held), small charts of its CPU, memory and GPU use (one 0–100 % axis each), and the rule flags. The health data is the
stewards' samples; the rest is the ledger's. It READS the ledger only: it writes no row and reaches no facility.

`hpc-bridge dashboard [--state-dir DIR] [--out FILE] [--hours H]` writes the file (default: the state dir's
dashboard.html); `--serve [--port N]` serves it on 127.0.0.1 only, rebuilt at each load, the page reloading itself every
minute. The colours follow the dataviz method: one series hue, validated in both modes; the status colours only on
flags, each with its own shape and its label; dark mode its own steps.
"""
from __future__ import annotations

import argparse
import html
import json
import sys
import time
from collections.abc import Iterable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from . import telemetry
from .telemetry import Holding, Point

REFRESH_S = 60       # a served page reloads itself this often (the stewards sample once a minute)
DEFAULT_PORT = 8765
W, H = 248, 64       # a chart's viewBox
PAD_T, PAD_B, PAD_R = 6, 6, 40   # room above, below, and at the right for the end label

_LEVEL_WORDS = {"critical": "critical", "serious": "serious", "warning": "warning", "unknown": "unknown"}
# each flag level's own shape (never colour alone): a circle, a triangle, a diamond, a hollow circle
_ICONS = {
    "critical": '<circle cx="8" cy="8" r="7" class="fill-critical"/><path d="M5.5 5.5l5 5M10.5 5.5l-5 5" '
                'class="ink-on"/>',
    "serious": '<path d="M8 1.5l7 12.5H1z" class="fill-serious"/><path d="M8 6v4M8 11.6v.4" class="ink-on"/>',
    "warning": '<path d="M8 1l7 7-7 7-7-7z" class="fill-warning"/><path d="M8 4.8v4M8 10.8v.4" class="ink-dark"/>',
    "unknown": '<circle cx="8" cy="8" r="6.5" class="ring-unknown"/><path d="M6.2 6.3a1.9 1.9 0 1 1 2.6 1.8c-.5.2'
               '-.8.6-.8 1.1v.5M8 11.6v.3" class="ink-unknown"/>',
}
_RULES = (
    ("critical", "OOM kill", "its job's cgroup counted an out-of-memory kill"),
    ("serious", "GPU idle while billed", f"every GPU its job sees under {telemetry.GPU_IDLE_PCT:.0f} % for "
                                         f"{telemetry.IDLE_N} samples in a row, while the record bills GPUs"),
    ("warning", "Memory near its limit", f"at least {telemetry.MEM_NEAR:.0%} of its job's memory limit"),
    ("warning", "CPU idle while billed", f"under {telemetry.CPU_IDLE_PCT:.0f} % of its job's CPUs for "
                                         f"{telemetry.IDLE_N} samples in a row, while the record bills"),
    ("unknown", "No sample lately / not read lately", f"nothing for {telemetry.SILENT_PERIODS} periods after a read of "
                                                       "ours that succeeded, or no read lately: unknown, nothing more"),
)

_CSS = """
.viz-root{color-scheme:light;--surface-1:#ffffff;--page:#f9f9f9;--text-primary:#191919;--text-secondary:#666666;
--grid:#e7e7e7;--axis:#c2c2c2;--border:rgba(11,11,11,0.10);--series-1:#257de0;--critical:#dc3c3d;--serious:#f18a59;
--warning:#fbb315;--on-fill:#ffffff;--on-warning:#0b0b0b}
@media (prefers-color-scheme: dark){:root:where(:not([data-theme="light"])) .viz-root{color-scheme:dark;
--surface-1:#191919;--page:#0b0b0b;--text-primary:#efefef;--text-secondary:#9c9c9c;--grid:#303030;--axis:#474747;
--border:rgba(255,255,255,0.10);--series-1:#338ced}}
:root[data-theme="dark"] .viz-root{color-scheme:dark;--surface-1:#191919;--page:#0b0b0b;--text-primary:#efefef;
--text-secondary:#9c9c9c;--grid:#303030;--axis:#474747;--border:rgba(255,255,255,0.10);--series-1:#338ced}
*{box-sizing:border-box}
body.viz-root{margin:0;background:var(--page);color:var(--text-primary);
font:14px/1.45 system-ui,-apple-system,"Segoe UI",sans-serif}
.wrap{max-width:1180px;margin:0 auto;padding:24px 20px 40px}
h1{font-size:20px;font-weight:600;margin:0 0 4px}
.sub,.meta,figcaption,.det,footer,.axis-note{color:var(--text-secondary)}
.sub{margin:0 0 4px;font-size:13px}
.note{display:inline-block;margin:8px 0 0;padding:4px 10px;border:1px solid var(--border);border-radius:6px;
background:var(--surface-1);font-size:13px}
.tiles{display:flex;flex-wrap:wrap;gap:12px;margin:20px 0 16px}
.tile{background:var(--surface-1);border:1px solid var(--border);border-radius:8px;padding:10px 14px;min-width:150px}
.tile .lbl{font-size:12px;color:var(--text-secondary)}
.tile .val{font-size:22px;font-weight:600}
.key{display:flex;flex-wrap:wrap;gap:6px 18px;margin:0 0 18px;padding:0;list-style:none;font-size:12px;
color:var(--text-secondary)}
.key li{display:flex;align-items:center;gap:6px}
.key b{color:var(--text-primary);font-weight:600}
.cards{display:grid;gap:14px}
.card{background:var(--surface-1);border:1px solid var(--border);border-radius:10px;padding:14px 16px}
.card-h{display:flex;flex-wrap:wrap;justify-content:space-between;gap:8px 20px}
.card h2{font-size:15px;font-weight:600;margin:0 0 2px;word-break:break-all}
.meta{margin:0;font-size:12.5px}
.flags{list-style:none;margin:0;padding:0;display:flex;flex-direction:column;gap:6px;max-width:470px}
.flag{display:grid;grid-template-columns:16px auto;column-gap:8px;align-items:start;font-size:13px}
.flag .lbl{font-weight:600}
.flag .det{grid-column:2;font-size:12px}
.ico{width:16px;height:16px;margin-top:2px}
.fill-critical{fill:var(--critical)}.fill-serious{fill:var(--serious)}.fill-warning{fill:var(--warning)}
.ink-on{stroke:var(--on-fill);stroke-width:1.8;stroke-linecap:round;fill:none}
.ink-dark{stroke:var(--on-warning);stroke-width:1.8;stroke-linecap:round;fill:none}
.ring-unknown{fill:none;stroke:var(--text-secondary);stroke-width:1.4}
.ink-unknown{stroke:var(--text-secondary);stroke-width:1.4;stroke-linecap:round;fill:none}
.charts{display:grid;grid-template-columns:repeat(auto-fit,minmax(230px,1fr));gap:10px 18px;margin:12px 0 4px}
figure{margin:0}
figcaption{font-size:12px;margin:0 0 2px}
svg.spark{display:block;width:100%;height:auto;overflow:visible;outline:none}
svg.spark:focus-visible{outline:2px solid var(--series-1);outline-offset:2px;border-radius:4px}
.grid{stroke:var(--grid);stroke-width:1}.base{stroke:var(--axis);stroke-width:1}
.line{fill:none;stroke:var(--series-1);stroke-width:2;stroke-linejoin:round;stroke-linecap:round}
.area{fill:var(--series-1);fill-opacity:.1;stroke:none}
.dot{fill:var(--series-1);stroke:var(--surface-1);stroke-width:2}
.end{fill:var(--text-primary);font-size:11px;font-variant-numeric:tabular-nums}
.none{fill:var(--text-secondary);font-size:11px}
.cross{stroke:var(--text-secondary);stroke-width:1;visibility:hidden}
.axis-note{display:flex;justify-content:space-between;font-size:10.5px;margin-right:16%}
details{margin-top:8px;font-size:12.5px}
summary{cursor:pointer;color:var(--text-secondary)}
table{border-collapse:collapse;margin-top:6px;font-variant-numeric:tabular-nums;font-size:12px}
th,td{padding:3px 10px 3px 0;text-align:right;border-bottom:1px solid var(--grid);white-space:nowrap}
th:first-child,td:first-child{text-align:left}
th{color:var(--text-secondary);font-weight:500}
#tip{position:fixed;pointer-events:none;background:var(--surface-1);color:var(--text-primary);
border:1px solid var(--border);border-radius:6px;padding:6px 9px;font-size:12px;box-shadow:0 2px 8px rgba(0,0,0,.12);
display:none;z-index:10}
#tip strong{display:block;font-size:13px}
#tip span{color:var(--text-secondary)}
.empty{background:var(--surface-1);border:1px solid var(--border);border-radius:10px;padding:18px}
footer{margin-top:24px;font-size:12px}
.sr{position:absolute;width:1px;height:1px;overflow:hidden;clip:rect(0 0 0 0);white-space:nowrap}
"""

# The hover layer: a crosshair that snaps to the nearest sample, one tooltip (value first, then its time). Keyboard
# focus shows the newest sample; the arrow keys step. Labels go in by textContent only.
_JS = """
(function(){var tip=document.getElementById('tip');
function show(svg,i){var p=JSON.parse(svg.dataset.pts);if(!p.length)return;i=Math.max(0,Math.min(p.length-1,i));
svg.dataset.i=i;var c=svg.querySelector('.cross');c.setAttribute('x1',p[i][0]);c.setAttribute('x2',p[i][0]);
c.style.visibility='visible';tip.textContent='';var s=document.createElement('strong');s.textContent=p[i][1]+' %';
var t=document.createElement('span');t.textContent=svg.dataset.label+' · '+new Date(p[i][2]*1000).toISOString()
.slice(0,19).replace('T',' ')+'Z';tip.appendChild(s);tip.appendChild(t);
var r=svg.getBoundingClientRect(),x=r.left+r.width*p[i][0]/svg.viewBox.baseVal.width;tip.style.display='block';
var w=tip.offsetWidth;tip.style.left=Math.min(window.innerWidth-w-8,Math.max(8,x-w/2))+'px';
tip.style.top=(r.top-tip.offsetHeight-6)+'px'}
function hide(svg){svg.querySelector('.cross').style.visibility='hidden';tip.style.display='none'}
document.querySelectorAll('svg.spark[data-pts]').forEach(function(svg){
svg.addEventListener('pointermove',function(e){var p=JSON.parse(svg.dataset.pts);if(!p.length)return;
var r=svg.getBoundingClientRect(),x=(e.clientX-r.left)*svg.viewBox.baseVal.width/r.width,b=0,d=1e9;
p.forEach(function(q,k){var dd=Math.abs(q[0]-x);if(dd<d){d=dd;b=k}});show(svg,b)});
svg.addEventListener('pointerleave',function(){hide(svg)});
svg.addEventListener('focus',function(){show(svg,JSON.parse(svg.dataset.pts).length-1)});
svg.addEventListener('blur',function(){hide(svg)});
svg.addEventListener('keydown',function(e){var i=+svg.dataset.i||0;if(e.key==='ArrowLeft'){show(svg,i-1);
e.preventDefault()}else if(e.key==='ArrowRight'){show(svg,i+1);e.preventDefault()}})});
})();
"""


def _e(v: Any) -> str:
    return html.escape("" if v is None else str(v), quote=True)


def _utc(t: float | None) -> str:
    return "—" if t is None else time.strftime("%Y-%m-%d %H:%M:%SZ", time.gmtime(t))


def _hm(t: float | None) -> str:
    return "—" if t is None else time.strftime("%H:%M", time.gmtime(t))


def _when_of(p: Point) -> float:
    return p.t if p.t is not None else p.at


def chart(points: list[Point], value: Any, *, label: str, start: float, end: float, period: float) -> str:
    """One small chart: `value(point)` (0–100, or None: no reading) against time from `start` to `end` — every chart on
    the page shares that window. A 2 px line broken where samples are further apart than telemetry.GAP_PERIODS periods
    (silence is a gap, never a line drawn across it), a 10 % wash under it, the newest value labelled at its end with an
    8 px dot ringed in the surface colour; a hairline at 0 and at 100. Its hover points ride `data-pts`."""
    span = max(1.0, end - start)
    plot_w, plot_h = W - PAD_R, H - PAD_T - PAD_B

    def x(t: float) -> float:
        return round(max(0.0, min(1.0, (t - start) / span)) * plot_w, 1)

    def y(v: float) -> float:
        return round(PAD_T + plot_h * (1 - max(0.0, min(100.0, v)) / 100.0), 1)

    pts = [(p, value(p)) for p in points if start <= _when_of(p) <= end]
    have = [(p, v) for p, v in pts if v is not None]
    runs: list[list[tuple[Point, float]]] = []
    for p, v in pts:
        if v is None:
            if runs and runs[-1]:
                runs.append([])
            continue
        if runs and runs[-1] and _when_of(p) - _when_of(runs[-1][-1][0]) > telemetry.GAP_PERIODS * period:
            runs.append([])
        if not runs:
            runs.append([])
        runs[-1].append((p, float(v)))
    marks = [f'<line class="grid" x1="0" x2="{plot_w}" y1="{y(100)}" y2="{y(100)}"/>',
             f'<line class="base" x1="0" x2="{plot_w}" y1="{y(0)}" y2="{y(0)}"/>']
    for run in (r for r in runs if r):
        line = " ".join(f"{x(_when_of(p))},{y(v)}" for p, v in run)
        if len(run) == 1 and run[0][0] is not have[-1][0]:   # a lone sample between gaps: a dot (the newest: its own)
            marks.append(f'<circle class="dot" cx="{x(_when_of(run[0][0]))}" cy="{y(run[0][1])}" r="4"/>')
        if len(run) > 1:
            x0, x1 = x(_when_of(run[0][0])), x(_when_of(run[-1][0]))
            marks.append(f'<polygon class="area" points="{x0},{y(0)} {line} {x1},{y(0)}"/>')
            marks.append(f'<polyline class="line" points="{line}"/>')
    if have:
        p, v = have[-1]
        marks.append(f'<circle class="dot" cx="{x(_when_of(p))}" cy="{y(float(v))}" r="4"/>')
        marks.append(f'<text class="end" x="{plot_w + 8}" y="{y(float(v)) + 4}">{float(v):.0f} %</text>')
    else:
        marks.append(f'<text class="none" x="{plot_w / 2}" y="{H / 2 + 4}" text-anchor="middle">no reading</text>')
    marks.append(f'<line class="cross" x1="0" x2="0" y1="{PAD_T}" y2="{H - PAD_B}"/>')
    hover = [[x(_when_of(p)), round(float(v)), int(_when_of(p))] for p, v in have]   # x, value, time (epoch s)
    return (f'<svg class="spark" viewBox="0 0 {W} {H}" role="img" tabindex="0" data-label="{_e(label)}" '
            f'aria-label="{_e(label)}: {len(have)} samples' + (f", newest {float(have[-1][1]):.0f} %" if have else "")
            + f'" data-pts="{_e(json.dumps(hover, separators=(",", ":")))}">' + "".join(marks) + "</svg>")


def _flags(h: Holding) -> str:
    if not h.flags:
        return ""
    items = "".join(f'<li class="flag lv-{_e(f.level)}"><svg class="ico" viewBox="0 0 16 16" aria-hidden="true">'
                    f'{_ICONS[f.level]}</svg><span class="lbl">{_e(f.label)}'
                    f'<span class="sr"> ({_LEVEL_WORDS[f.level]})</span></span><span class="det">{_e(f.detail)}</span>'
                    "</li>" for f in sorted(h.flags, key=lambda f: telemetry.LEVELS.index(f.level)))
    return f'<ul class="flags" aria-label="flags">{items}</ul>'


def _table(h: Holding) -> str:
    if not h.points:
        return ""
    head = ("time (UTC, its clock)", "job CPU %", "CPUs", "job mem MB", "limit MB", "OOM kills", "node CPU %", "load",
            "node mem %", "GPUs", "GPU mean %", "GPU max %", "unknown")

    def n(v: Any, fmt: str = "{:.0f}") -> str:
        return "—" if v is None else fmt.format(v)

    rows = []
    for p in reversed(h.points[-120:]):
        r = p.raw
        rows.append("<tr>" + "".join(f"<td>{_e(c)}</td>" for c in (
            _utc(_when_of(p)), n(p.cpu_pct), n(r.get("job_cpus")), n(r.get("job_mem_mb")),
            n(r.get("job_mem_limit_mb")), n(r.get("job_oom_kills")), n(p.node_cpu_pct), n(r.get("load1"), "{:.2f}"),
            n(p.node_mem_pct), str(p.gpus) if p.gpus else "—", n(p.gpu_mean), n(p.gpu_max),
            ", ".join(r.get("unknown") or []) or "—")) + "</tr>")
    more = f" (newest 120 of {len(h.points)})" if len(h.points) > 120 else ""
    return (f"<details><summary>Samples as a table{more}</summary><table><thead><tr>"
            + "".join(f"<th>{_e(c)}</th>" for c in head) + "</tr></thead><tbody>" + "".join(rows)
            + "</tbody></table></details>")


def _caption(h: Holding) -> tuple[str, str, str, Any, Any]:
    """The three charts' captions and which value the first two plot (the job's own where its cgroup was read, else
    the node's, said so)."""
    last = h.points[-1].raw if h.points else {}
    job_cpu = any(p.cpu_pct is not None for p in h.points)
    job_mem = any(p.mem_pct is not None for p in h.points)
    cpus = last.get("job_cpus")
    cpu_cap = (f"CPU · % of its job's {cpus:.0f} CPUs" if job_cpu and isinstance(cpus, int | float)
               else "CPU · % of its job's CPUs" if job_cpu else "CPU · % of the node (its job's cgroup unread)")
    lim = last.get("job_mem_limit_mb")
    mem_cap = (f"Memory · % of its job's {lim / 1024:.1f} GB limit" if job_mem and isinstance(lim, int | float)
               else "Memory · % of its job's limit" if job_mem else "Memory · % of the node")
    gpus = max((p.gpus for p in h.points), default=0)
    gpu_cap = f"GPU · mean utilisation of {gpus} GPU{'s' if gpus != 1 else ''}" if gpus else "GPU · none seen"
    cpu_val = (lambda p: p.cpu_pct) if job_cpu else (lambda p: p.node_cpu_pct)
    mem_val = (lambda p: p.mem_pct) if job_mem else (lambda p: p.node_mem_pct)
    return cpu_cap, mem_cap, gpu_cap, cpu_val, mem_val


def _card(h: Holding, *, start: float, end: float) -> str:
    where = " · ".join(x for x in (
        h.host and f"node {h.host}", h.native and f"scheduler job {h.native}", h.partition and f"partition "
        f"{h.partition}", h.facility, h.session and f"session {h.session}") if x)
    cpu_cap, mem_cap, gpu_cap, cpu_val, mem_val = _caption(h)
    axis = f'<div class="axis-note"><span>{_hm(start)}</span><span>{_hm(end)} UTC</span></div>'
    charts = "".join(
        f"<figure><figcaption>{_e(cap)}</figcaption>"
        + chart(h.points, fn, label=cap.split(" · ")[0], start=start, end=end, period=h.period_s) + axis
        + "</figure>" for cap, fn in ((cpu_cap, cpu_val), (mem_cap, mem_val), (gpu_cap, lambda p: p.gpu_mean)))
    status = ("bills now" if h.live else "not billing now" if h.current else "an earlier run")
    return (f'<article class="card" aria-label="{_e(h.holder)}"><div class="card-h"><div>'
            f"<h2>{_e(h.holder)}</h2><p class=\"meta\">{_e(where or 'no node heard yet')}</p>"
            f"<p class=\"meta\">{_e(h.state)}{' · ' if h.state else ''}{_e(status)}"
            f"{' · ' + _e(h.billing) if h.billing else ''}</p><p class=\"meta\">{_e(h.steward)}</p></div>"
            f"{_flags(h)}</div><div class=\"charts\">{charts}</div>{_table(h)}</article>")


def render(holdings: Iterable[Holding], now: float, *, hours: float = 6.0, source: str = "",
           note: str | None = None, refresh_s: int | None = None) -> str:
    """The whole page, one self-contained HTML document: nothing it shows is fetched, every text from the ledger or a
    node escaped. `note`: a line shown under the title (the demo's: its samples are simulated). `refresh_s`: the page
    reloads itself (served)."""
    hs = list(holdings)
    start = now - hours * 3600.0
    s = telemetry.summary(hs)
    tiles = (("Live records", s["live"]), ("Nodes reporting", s["hosts"]),
             ("Flags", s["critical"] + s["serious"] + s["warning"]), ("Unknown", s["unknown"]))
    key = "".join(f'<li><svg class="ico" viewBox="0 0 16 16" aria-hidden="true">{_ICONS[lv]}</svg><b>{_e(name)}</b> '
                  f"{_e(rule)}</li>" for lv, name, rule in _RULES)
    cards = ("".join(_card(h, start=start, end=now) for h in hs) if hs else
             '<div class="empty">No steward was heard in this window, and no live record has one: nothing to show. '
             "Node telemetry needs the stewards and telemetry on in the hpc-bridge server.</div>")
    refresh = f'<meta http-equiv="refresh" content="{int(refresh_s)}">' if refresh_s else ""
    return (
        "<!DOCTYPE html>\n<html lang=\"en\"><head><meta charset=\"utf-8\">"
        '<meta name="viewport" content="width=device-width,initial-scale=1">'
        f"{refresh}<title>hpc-bridge · node telemetry</title><style>{_CSS}</style></head>"
        '<body class="viz-root"><div class="wrap"><header><h1>Node telemetry</h1>'
        f'<p class="sub">{_e(_utc(now))} · the last {hours:g} h · node health from the stewards on the nodes; '
        f"what holds each node and what it bills from hpc-bridge's ledger{' · ' + _e(source) if source else ''}</p>"
        + (f'<p class="note">{_e(note)}</p>' if note else "") + "</header>"
        '<section class="tiles" aria-label="summary">'
        + "".join(f'<div class="tile"><div class="lbl">{_e(lbl)}</div><div class="val">{v}</div></div>'
                  for lbl, v in tiles) + "</section>"
        f'<ul class="key" aria-label="the flags">{key}</ul><main class="cards">{cards}</main>'
        "<footer>Each chart is 0–100 % over the same window; a gap is time with no sample. Silence is unknown, never "
        "an end. Read-only: this page changes nothing.</footer></div>"
        f'<div id="tip" role="status"></div><script>{_JS}</script></body></html>\n')


# ---- the command -----------------------------------------------------------------------------------------------------

def _state_dir(given: str | None) -> Path:
    from .state import _state_dir as default

    return Path(given).expanduser() if given else default()


def _home_short(path: Path) -> str:
    """`path` with the home directory written `~` (the page never shows the user's name)."""
    home = str(Path.home())
    s = str(path)
    return "~" + s[len(home):] if home and (s == home or s.startswith(home.rstrip("/") + "/")) else s


def page(state_dir: Path, *, hours: float, note: str | None = None, refresh_s: int | None = None,
         now: float | None = None) -> str:
    """The page from the ledger in `state_dir` (which must exist: it is never created just to look)."""
    from .ledger import Ledger

    path = state_dir / "ledger.sqlite3"
    if not path.exists():
        raise FileNotFoundError(f"no hpc-bridge ledger at {path}")
    led = Ledger.open(state_dir)
    try:
        t = time.time() if now is None else now
        return render(telemetry.view(led, t, hours=hours), t, hours=hours, source=f"ledger {_home_short(path)}",
                      note=note, refresh_s=refresh_s)
    finally:
        led.close()


def _host_name(header: str | None) -> str:
    """The host name a Host header names, its port (`:<digits>`) taken off, in lower case; "" when there is none."""
    h = (header or "").strip().lower()
    name, sep, port = h.rpartition(":")
    return name if sep and port.isdigit() else h


def serve(state_dir: Path, *, port: int, hours: float, note: str | None = None) -> ThreadingHTTPServer:
    """A server on 127.0.0.1 only (never another interface) whose `/` is the page, rebuilt from the ledger at each
    load and reloading itself every REFRESH_S. Only a request whose Host header names this machine's loopback by
    name — `localhost` or `127.0.0.1`, any case, any port (a forwarded port, `ssh -L` or an editor's, arrives under
    another) — is answered; any other gets 403, so a web page whose own name was made to point at 127.0.0.1 (DNS
    rebinding) cannot read it. The caller runs it (`serve_forever`)."""
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:   # (http.server's name)
            if _host_name(self.headers.get("Host")) not in ("localhost", "127.0.0.1"):
                self.send_error(403)
                return
            if self.path.split("?", 1)[0] not in ("/", "/index.html"):
                self.send_error(404)
                return
            try:
                body = page(state_dir, hours=hours, note=note, refresh_s=REFRESH_S).encode()
                code = 200
            except Exception as exc:  # noqa: BLE001 - said on the page, never a traceback
                body = render([], time.time(), hours=hours, note=f"The ledger could not be read: "
                                                                f"{type(exc).__name__}").encode()
                code = 500
            self.send_response(code)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002 - http.server's name
            pass

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


def main(argv: list[str] | None = None) -> int:
    """`hpc-bridge dashboard`: 0 once written (or served until Ctrl-C), 1 when there is no ledger to read."""
    p = argparse.ArgumentParser(prog="hpc-bridge dashboard", description=(
        "Write the node telemetry page: what the stewards on the nodes sampled, joined with what hpc-bridge's ledger "
        "says holds each node and what it bills. It reads the ledger only."))
    p.add_argument("--state-dir", default=None, help="hpc-bridge's state directory (its HPC_BRIDGE_STATE_DIR)")
    p.add_argument("--out", default=None, help="the HTML file to write (default: <state dir>/dashboard.html)")
    p.add_argument("--hours", type=float, default=6.0, help="how far back the page looks (default 6)")
    p.add_argument("--serve", action="store_true", help="serve the page on 127.0.0.1, rebuilt at each load")
    p.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"the port --serve listens on (default "
                                                                   f"{DEFAULT_PORT})")
    p.add_argument("--note", default=None, help=argparse.SUPPRESS)   # a line under the title (the demo's)
    args = p.parse_args(argv)
    state = _state_dir(args.state_dir)
    if not (state / "ledger.sqlite3").exists():
        print(f"hpc-bridge dashboard: no ledger at {state / 'ledger.sqlite3'}: nothing to show (pass --state-dir)",
              file=sys.stderr)
        return 1
    if args.serve:
        httpd = serve(state, port=args.port, hours=args.hours, note=args.note)
        print(f"hpc-bridge dashboard: http://127.0.0.1:{httpd.server_address[1]}/ (Ctrl-C ends it)", file=sys.stdout,
              flush=True)
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            httpd.server_close()
        return 0
    out = Path(args.out).expanduser() if args.out else state / "dashboard.html"
    out.write_text(page(state, hours=args.hours, note=args.note))
    print(f"hpc-bridge dashboard: wrote {out}", file=sys.stdout)   # (the command's answer: stdout on purpose)
    return 0
