/* ui.js — shared UI: state in the URL, theme, colours, tooltip, icons, the chrome (top bar, one filter row, the
   footer), canvas helpers, the legend and the totals, and the served page's reload (its view kept). Every label goes
   in by textContent. The overview is overview.js's; a job's page is job.js's. */

/* ---------- DOM helpers ---------- */
function el(tag, attrs, ...kids) {
  const e = document.createElement(tag);
  setAttrs(e, attrs);
  for (const k of kids.flat(3)) if (k != null && k !== false) e.append(k instanceof Node ? k : document.createTextNode(String(k)));
  return e;
}
const SVGNS = "http://www.w3.org/2000/svg";
function sv(tag, attrs, ...kids) {
  const e = document.createElementNS(SVGNS, tag);
  setAttrs(e, attrs);
  for (const k of kids.flat(3)) if (k != null && k !== false) e.append(k instanceof Node ? k : document.createTextNode(String(k)));
  return e;
}
function setAttrs(e, attrs) {
  if (!attrs) return;
  for (const [k, v] of Object.entries(attrs)) {
    if (v == null || v === false) continue;
    if (k === "class") e.setAttribute("class", v);
    else if (k === "text") e.textContent = v;
    else if (k.startsWith("on") && typeof v === "function") e.addEventListener(k.slice(2), v);
    else if (k === "style") e.style.cssText = v;
    else e.setAttribute(k, v === true ? "" : v);
  }
}

/* ---------- state (kept in the URL hash: a job's page is a link) ---------- */
const DEFAULTS = {w: "1h", fac: "all", kind: "all", flag: "all", h: "", n: "", m: ""};
const S = Object.assign({}, DEFAULTS);
function readHash() {
  const p = new URLSearchParams(location.hash.slice(1));
  for (const k of Object.keys(DEFAULTS)) S[k] = p.has(k) ? p.get(k) : DEFAULTS[k];
  if (!own(WINDOWS, S.w)) S.w = "1h";
}
function writeHash() {
  const p = new URLSearchParams();
  for (const k of Object.keys(DEFAULTS)) if (S[k] !== DEFAULTS[k] && S[k] !== "" && S[k] != null) p.set(k, S[k]);
  const s = p.toString();
  history.replaceState(null, "", s ? "#" + s : location.pathname + location.search);
}
let PAGE = null;
function setState(patch, scope) {
  Object.assign(S, patch);
  writeHash();
  if (scope !== "drawer") renderMain();
  renderDrawer();
}
/* A disclosure a person opened stays open: across a re-render, and across the served page's reload (`saveView`). */
const OPEN = new Set();
function disclosure(key, attrs, ...kids) {
  return el("details", Object.assign({}, attrs, {open: OPEN.has(key),
    ontoggle: (e) => { if (e.currentTarget.open) OPEN.add(key); else OPEN.delete(key); }}), ...kids);
}

/* ---------- theme and colours ---------- */
let C = {};
const THEMES = ["auto", "light", "dark"];
let theme = "auto";
function readColors() {
  const cs = getComputedStyle(document.body);
  const g = (n) => cs.getPropertyValue(n).trim();
  C = {surface: g("--surface-1"), page: g("--page"), text: g("--text-primary"), text2: g("--text-secondary"),
       grid: g("--grid"), axis: g("--axis"), series: g("--series-1"), sel: g("--sel"), wash: g("--wash"),
       ramp: [0, 1, 2, 3, 4].map((i) => g("--ramp-" + i)), waste: g("--waste"), risk: g("--risk"),
       failure: g("--failure"), unknown: g("--unknown"), ndBg: g("--nodata-bg"), ndLine: g("--nodata-line"),
       onRisk: g("--on-risk")};
}
function isDark() {
  return theme === "dark" || (theme === "auto" && matchMedia("(prefers-color-scheme: dark)").matches);
}
function applyTheme(t) {
  theme = t;
  if (t === "auto") document.documentElement.removeAttribute("data-theme");
  else document.documentElement.setAttribute("data-theme", t);
  try { localStorage.setItem("hpcb-dashboard-theme", t); } catch (e) { /* file:// may refuse */ }
  readColors();
  const b = document.getElementById("themebtn");
  if (b) b.textContent = "Theme: " + (t === "auto" ? "auto (" + (isDark() ? "dark" : "light") + ")" : t);
}

/* ---------- canvas helpers ---------- */
function sizeCanvas(cv, w, h) {
  const d = window.devicePixelRatio || 1;
  cv.width = Math.max(1, Math.round(w * d)); cv.height = Math.max(1, Math.round(h * d));
  cv.style.width = w + "px"; cv.style.height = h + "px";
  const ctx = cv.getContext("2d");
  ctx.setTransform(d, 0, 0, d, 0, 0);
  ctx.clearRect(0, 0, w, h);
  return ctx;
}
let hatchCanvas = null;
function hatch(ctx) {
  const d = window.devicePixelRatio || 1;
  if (!hatchCanvas || hatchCanvas._d !== d || hatchCanvas._k !== C.ndLine + C.ndBg) {
    const s = 5, c = document.createElement("canvas");
    c.width = c.height = Math.round(s * d);
    const x = c.getContext("2d");
    x.scale(d, d); x.fillStyle = C.ndBg; x.fillRect(0, 0, s, s);
    x.strokeStyle = C.ndLine; x.lineWidth = 1.1; x.beginPath();
    x.moveTo(-1, s + 1); x.lineTo(s + 1, -1); x.moveTo(-1, 1); x.lineTo(1, -1); x.moveTo(s - 1, s + 1); x.lineTo(s + 1, s - 1);
    x.stroke();
    c._d = d; c._k = C.ndLine + C.ndBg; hatchCanvas = c;
  }
  const p = ctx.createPattern(hatchCanvas, "repeat");
  p.setTransform(new DOMMatrix().scale(1 / d));
  return p;
}
function rampColor(v) { return C.ramp[Math.min(4, Math.max(0, Math.floor(v / 20)))]; }

/* A glyph on a canvas, the same shapes as the SVG icons: ◐ waste, ▲ risk, ✕ failure, ? unknown. */
function glyph(ctx, kind, cx, cy, r) {
  ctx.save();
  if (kind === "waste") {
    ctx.beginPath(); ctx.arc(cx, cy, r, 0, Math.PI * 2); ctx.fillStyle = C.surface; ctx.fill();
    ctx.lineWidth = Math.max(1, r * 0.34); ctx.strokeStyle = C.waste; ctx.stroke();
    ctx.beginPath(); ctx.arc(cx, cy, r, Math.PI / 2, Math.PI * 1.5); ctx.closePath(); ctx.fillStyle = C.waste; ctx.fill();
  } else if (kind === "risk") {
    ctx.beginPath(); ctx.moveTo(cx, cy - r * 1.05); ctx.lineTo(cx + r * 1.1, cy + r * 0.85); ctx.lineTo(cx - r * 1.1, cy + r * 0.85); ctx.closePath();
    ctx.lineWidth = 1.5; ctx.strokeStyle = C.surface; ctx.stroke(); ctx.fillStyle = C.risk; ctx.fill();
  } else if (kind === "failure") {
    ctx.beginPath(); ctx.arc(cx, cy, r, 0, Math.PI * 2); ctx.fillStyle = C.failure; ctx.fill();
    ctx.lineWidth = 1.2; ctx.strokeStyle = C.surface; ctx.stroke();
    const k = r * 0.48; ctx.beginPath(); ctx.moveTo(cx - k, cy - k); ctx.lineTo(cx + k, cy + k); ctx.moveTo(cx + k, cy - k); ctx.lineTo(cx - k, cy + k);
    ctx.lineWidth = Math.max(1.2, r * 0.32); ctx.strokeStyle = "#ffffff"; ctx.lineCap = "round"; ctx.stroke();
  } else if (kind === "unknown") {
    ctx.fillStyle = C.text2; ctx.font = "700 " + Math.round(r * 2.1) + "px system-ui,sans-serif";
    ctx.textAlign = "center"; ctx.textBaseline = "middle"; ctx.fillText("?", cx, cy + 0.5);
  }
  ctx.restore();
}

/* ---------- flags: one vocabulary everywhere (legend, lists, cells, tooltips) ---------- */
const FLAGDEF = {
  gpu: {icon: "waste", label: "GPU idle · billed", word: "waste"},
  cpu: {icon: "waste", label: "CPU idle · billed", word: "waste"},
  oom: {icon: "failure", label: "OOM kill", word: "failure"},
  mem: {icon: "risk", label: "Memory near limit", word: "risk"},
  silent: {icon: "unknown", label: "No report", word: "unknown"},
};
function icon(kind, size) {
  const s = size || 14;
  const a = {class: "ico", viewBox: "0 0 16 16", width: s, height: s, "aria-hidden": "true"};
  if (kind === "waste") return sv("svg", a, sv("circle", {cx: 8, cy: 8, r: 6.1, class: "i-ws"}), sv("path", {d: "M8 1.9a6.1 6.1 0 0 0 0 12.2z", class: "i-wf"}));
  if (kind === "risk") return sv("svg", a, sv("path", {d: "M8 1.3l7 12.9H1z", class: "i-rf"}), sv("path", {d: "M8 5.8v4.1M8 11.9v.2", class: "i-ri"}));
  if (kind === "failure") return sv("svg", a, sv("circle", {cx: 8, cy: 8, r: 7, class: "i-ff"}), sv("path", {d: "M5.4 5.4l5.2 5.2M10.6 5.4l-5.2 5.2", class: "i-fi"}));
  return sv("svg", a, sv("circle", {cx: 8, cy: 8, r: 6.4, class: "i-us"}), sv("path", {d: "M6.1 6.3a1.95 1.95 0 1 1 2.7 1.8c-.5.2-.8.6-.8 1.1v.5M8 11.5v.3", class: "i-ui"}));
}
function chip(key, text, extra) {
  const d = FLAGDEF[key];
  return el("span", {class: "chip"}, icon(d.icon), el("span", {class: "lbl", text: text || d.label}), extra ? el("span", {class: "muted", text: extra}) : null);
}
function nodeFlagNow(nd) {
  const n = nd.now;
  if (n.silent) return "silent";
  if (n.waste) return n.waste.bit === B_WG ? "gpu" : "cpu";
  if (n.oom) return "oom";
  if (n.mem) return "mem";
  return null;
}
/* A holder's one flag now, its worst, as a chip (none: null). */
function holderChip(s) {
  if (s.wasteNow.length) { const k = s.flagKeys.includes("gpu") ? "gpu" : "cpu"; return chip(k, null, dur(T - 1 - s.wasteSince)); }
  if (s.ooms.length) return chip("oom", null, ago(T - 1 - s.ooms[0].at));
  if (s.memNear.length) return chip("mem", "Memory " + s.memMax + " %", null);
  if (s.silent.length) return chip("silent", null, ago(T - s.silentSince));
  return null;
}

/* ---------- tooltip ---------- */
let tipEl = null;
function showTip(x, y, kids) {
  tipEl.replaceChildren(...kids.filter(Boolean));
  tipEl.style.display = "block";
  const w = tipEl.offsetWidth, h = tipEl.offsetHeight;
  let L = x + 14, Tp = y + 16;
  if (L + w > innerWidth - 8) L = x - w - 14;
  if (Tp + h > innerHeight - 8) Tp = y - h - 12;
  tipEl.style.left = Math.max(8, L) + "px"; tipEl.style.top = Math.max(8, Tp) + "px";
}
function hideTip() { if (tipEl) tipEl.style.display = "none"; }
const tV = (t) => el("span", {class: "v", text: t});
const tS = (t) => el("span", {class: "s", text: t});
const tF = (iconKind, t) => el("span", {class: "f"}, icon(iconKind, 12), el("span", {text: t}));

/* ---------- filtering and the totals now ---------- */
function flagMatch(s) {
  if (S.flag === "all") return true;
  if (S.flag === "any") return s.flagged;
  return s.flagKeys.includes(S.flag);
}
function visible(win) {
  return DATA.holders.filter((h) => (S.fac === "all" || h.fac === S.fac) && (S.kind === "all" || h.kind === S.kind))
    .map((h) => holderSummary(h, win)).filter(flagMatch);
}
/* What bills now, over the live holders only (a job past its walltime since its last reading is in none of it): the
   nodes they hold — reporting, not reporting, not sampled — and their rates, idle time and its accrual, each unit
   apart (never added across units; a rate not known here is said, never 0); and the nodes reporting whose GPUs, or
   whose CPU, are unread at their newest sample (`gpuUnread`, `cpuUnread`: whether they idle cannot be told — but for a
   node whose CPU is unread and whose GPUs tell: at work, or idle while billed already). And what is held against the caps for
   what bills nothing now: the jobs counted in nothing now (`capUnconfirmed`) and the queued swarms (`capQueued`). */
function fleetTotals(sums) {
  const t = {live: 0, held: 0, reporting: 0, quiet: 0, notSampled: 0, gpuUnread: 0, cpuUnread: 0, bill: {}, waste: {}, acc: {},
             rateUnknown: 0, unread: 0, capHeld: {}, capUnconfirmed: 0, capQueued: 0};
  const add = (o, u, v) => { o[u] = (o[u] || 0) + v; };
  for (const s of sums) {
    const h = s.h;
    if (h.phase === "unread") t.unread++;   // never read: unknown, said apart, in nothing of now
    // the second number: what the spend meter still holds against the caps for the jobs counted in nothing now,
    // until the scheduler confirms how they ended — each in its envelope's own unit
    if (NOT_NOW.includes(h.phase) && h.capHeld > 0) { add(t.capHeld, h.unit, h.capHeld); t.capUnconfirmed++; }
    // …and a queued swarm's worst case: money held while its job waits, billing nothing yet (the maintainer's
    // decision, review round 1 of #403) — once: queued is neither live nor counted in nothing now
    else if (h.swarm && h.phase === "queued" && !h.live && h.capHeld > 0) { add(t.capHeld, h.unit, h.capHeld); t.capQueued++; }
    if (!h.live) continue;
    t.live++;
    const reporting = h.nodes.filter((nd) => nd.current && reportsNow(nd)), on = reporting.length;
    t.held += h.held; t.reporting += on; t.notSampled += h.notSampled;
    t.quiet += Math.max(0, h.held - on - h.notSampled);
    t.gpuUnread += reporting.filter((nd) => unreadNow(nd, B_GUNK)).length;
    const gpusTell = (nd) => nd.now.waste || (nd.gx[nd.now.lastP] !== NA && nd.gx[nd.now.lastP] >= GPU_IDLE);
    t.cpuUnread += reporting.filter((nd) => unreadNow(nd, B_CUNK) && !gpusTell(nd)).length;
    if (h.rate == null) t.rateUnknown++; else add(t.bill, h.unit, h.rate);
    if (s.wasteRate) add(t.waste, h.wunit, s.wasteRate);
    if (s.wasteAcc) add(t.acc, h.wunit, s.wasteAcc);
  }
  return t;
}
/* Which nodes billing now nothing can be said of, for the summary line's idle part: "4 nodes not sampled", "4 nodes
   not sampled, 1 no report", "1 node no report", "1 node not sampled, GPUs unread on 2 nodes" — "" where every node
   held reports and every GPU and CPU reporting is read. "Nothing idle while billed now" is said only then: a node not
   sampled, or silent, or whose GPUs are unread (Intel's with no xpu-smi, another job's view of a node), or whose CPU is
   (a site that counts it in its daemon's cgroup), is unknown, never idle and never not idle. */
function idleUnknownWords(tot) {
  const parts = [];
  if (tot.notSampled) parts.push(plural(tot.notSampled, "node") + " not sampled");
  if (tot.quiet) parts.push((parts.length ? tot.quiet.toLocaleString("en-US") : plural(tot.quiet, "node")) + " no report");
  if (tot.gpuUnread) parts.push("GPUs unread on " + plural(tot.gpuUnread, "node"));
  if (tot.cpuUnread) parts.push("CPU unread on " + plural(tot.cpuUnread, "node"));
  return parts.join(", ");
}
/* A unit as said of `v` of it: "1 node-hour", "5 node-hours". */
function unitOf(v, unit) { return v === 1 ? String(unit).replace(/s$/, "") : unit; }
function perUnit(o, suffix) {
  const ks = Object.keys(o);
  if (!ks.length) return [el("b", {text: "0"})];
  const out = [];
  ks.sort().forEach((u, i) => { if (i) out.push(" · "); out.push(el("b", {text: fmt(o[u])}), " " + unitOf(o[u], u) + (suffix || "")); });
  return out;
}
/* Ordered by waste so far: idle while billed now (GPUs before CPUs), then idle earlier in the window, each by what it
   accrued; then the other flags (failure, risk, unknown); then by bill rate. */
function rankClass(s) { return s.worst <= 1 ? s.worst : s.wasteAcc > 0 ? 1.5 : s.flagged ? 2 + s.worst : 9; }
function rankHolders(sums) {
  return sums.slice().sort((a, b) => rankClass(a) - rankClass(b) || b.wasteAcc - a.wasteAcc
    || (b.h.rate || 0) - (a.h.rate || 0) || b.n - a.n || (a.h.id < b.h.id ? -1 : 1));
}

/* ---------- words a person reads ---------- */
/* "Polaris · debug-scaling" (and the kind, where it is not a job; "swarm" for a swarm's job). */
function placeWords(h) {
  return facName(h.fac) + (h.part && h.part !== "–" ? " · " + h.part : "")
    + (h.swarm ? " · swarm" : h.kind !== "job" ? " · " + h.kind : "");
}
/* A swarm's node as a person reads it: "node 2 · x4102c0s2b0n0 · held by worker-1 (busy)", or "… · free". */
function swarmNodeWords(n) {
  const who = n.worker ? "held by " + n.worker + (n.state && n.state !== "held" ? " (" + n.state + ")" : "") : (n.state || "");
  return ["node " + n.idx, n.host || null, who || null].filter(Boolean).join(" · ");
}
function plural(n, one, many) { return n + " " + (n === 1 ? one : (many || one + "s")); }
/* "1 of 5 reporting" — the nodes it holds by the ledger, and those whose steward reports now (one node: whether it
   reports, is not sampled, or went quiet). Once it ended: "1 of 5 sampled", as it was while it ran. */
function nodesWords(h, on) {
  if (!h.live) {
    const heard = h.nodes.filter((nd) => nd.current).length;
    return heard && h.held > 1 ? heard + " of " + h.held + " sampled" : plural(h.held || h.n || 1, "node");
  }
  if (h.held === 1) return "1 node, " + (on ? "reporting" : h.notSampled ? "not sampled" : "no report");
  return (on === h.held ? "all " + h.held : on ? on + " of " + h.held : "none of " + h.held) + " reporting";
}
/* Its state in plain words: running, queued, ended (and how), ended but not confirmed, or never read. */
function phaseWords(h) {
  if (h.phase === "unread") return "never read";
  if (h.phase === "unconfirmed") return "ended, not confirmed";
  if (h.phase === "ended") return "ended" + (h.outcome && h.outcome !== "ended" ? " (" + h.outcome + ")" : "");
  if (h.phase === "queued") return h.swarm ? "queued: " + plural(h.swarm.requested || h.held || 1, "node") + " requested" : "queued";
  return "running";
}
/* "last read 3 h ago", where the meter last read it more than 15 minutes ago (nothing where it is recent or a block). */
function staleWords(h) {
  if (h.kind !== "job" || !h.live) return "";
  if (h.lastRead == null) return "not read yet";
  if (AT - h.lastRead <= 900) return "";
  return (h.seenBy === "adoption" ? "seen when adopted " : "last read ") + agoSec(h.lastRead);
}
function sinceWords(h) {
  const what = h.sinceWhat === "started" ? "running since" : h.sinceWhat === "up" ? "up since"
    : h.sinceWhat === "adopted" ? "adopted" : "submitted";
  return h.since == null ? "" : what + " " + when(h.since);
}
/* "still held: 48 node-hours" — what the spend meter holds for a job counted in nothing now (none held: ""). */
function heldWords(h) { return h.capHeld > 0 ? "still held: " + fmt(h.capHeld) + " " + unitOf(h.capHeld, h.unit) : ""; }
/* How a hold clears: the next reading of its facility's scheduler — a connect to it reads its jobs, or a stop does. */
function clearWords(facs) {
  const names = [...new Set(facs.map(facName))];
  return "The next connect to " + (names.length ? names.join(" or ") : "its facility") + " reads "
    + (facs.length === 1 ? "it" : "them") + " and settles the hold, or a stop does.";
}
function rateWords(h, long) {
  if (!h.live) return "";
  if (h.rate == null) return "rate not known here";
  return fmt(h.rate) + " " + unitOf(h.rate, h.unit) + (long ? " an hour" : "/h");
}

/* ---------- chrome: top bar + the one filter row ---------- */
function chrome(root) {
  const btn = el("button", {class: "btn", id: "themebtn", type: "button", title: "Cycle auto / light / dark",
    onclick: () => { applyTheme(THEMES[(THEMES.indexOf(theme) + 1) % 3]); renderMain(); renderDrawer(); }});
  const day = new Date(NOW_MS).toLocaleDateString("en-GB", {day: "numeric", month: "short", year: "numeric"});
  const top = el("header", {class: "top"},
    el("div", {class: "brand"}, el("b", {text: "hpc-bridge"}), " node telemetry"),
    P.note ? el("div", {class: "sim", title: P.note}, el("b", {text: "DEMO"}), el("span", {class: "hide-narrow", text: P.note}))
      : el("div", {class: "muted hide-narrow", style: "font-size:12px", text: P.source || ""}),
    el("div", {class: "right"}, el("span", {class: "nowclock", text: "now " + clock(T - 1) + (TZ ? " " + TZ : "") + " · " + day}), btn));
  const filters = el("div", {class: "filters", role: "toolbar", "aria-label": "Filters"});
  root.append(top);
  return filters;
}
function seg(label, value, options, onpick) {
  const g = el("div", {class: "seg", role: "group", "aria-label": label});
  for (const [v, text] of options) {
    g.append(el("button", {type: "button", "aria-pressed": String(v === value), text,
      onclick: () => onpick(v)}));
  }
  return label ? el("label", null, label, g) : g;
}
function select(label, value, options, onpick) {
  const s = el("select", {"aria-label": label, onchange: (e) => onpick(e.target.value)});
  for (const [v, text] of options) { const o = el("option", {value: v, text}); if (v === value) o.selected = true; s.append(o); }
  return el("label", null, label, s);
}
/* The window and the facility; the kind and the flag only where the data has more than one kind, or a flag. */
function renderFilters(bar, win) {
  const flagged = DATA.holders.some((h) => holderSummary(h, win).flagged);
  const custom = S.fac !== "all" || S.kind !== "all" || S.flag !== "all";
  bar.replaceChildren(...[
    seg("Window", S.w, Object.entries(WINDOWS).map(([k, w]) => [k, w.label.replace(" (all)", "")]), (v) => setState({w: v})),
    FACILITIES.length > 1 || S.fac !== "all"
      ? select("Facility", S.fac, [["all", "all facilities"], ...FACILITIES.map((f) => [f, f])], (v) => setState({fac: v})) : null,
    KINDS.length > 1 || S.kind !== "all"
      ? select("Kind", S.kind, [["all", "jobs, blocks and campaigns"], ...KINDS.map((k) => [k, k + "s"])], (v) => setState({kind: v})) : null,
    flagged || S.flag !== "all"
      ? select("Flag", S.flag, [["all", "all jobs"], ["any", "any flag"], ["gpu", "◐ GPU idle · billed"], ["cpu", "◐ CPU idle · billed"],
        ["oom", "✕ OOM kill"], ["mem", "▲ Memory near limit"], ["silent", "? No report"]], (v) => setState({flag: v})) : null,
    el("span", {class: "spacer"}),
    custom ? el("button", {class: "btn reset", type: "button", text: "Show all",
      onclick: () => setState({fac: "all", kind: "all", flag: "all"})}) : null].filter(Boolean));
}

/* ---------- legend: only what is on screen ---------- */
/* `items`: any of "ramp" (with `rampLabel`), "waste", "risk", "oom", "silent", "unread", "notSampled", "blank", "band";
   and "due", a cell left empty as its sample is not in yet: said only where the legend says what empty means. */
function legend(items, rampLabel) {
  const has = (k) => items.includes(k);
  const ramp = el("span", {class: "ramp"}, ...C.ramp.map((c) => el("i", {style: "background:" + c})));
  return el("div", {class: "legend", role: "note", "aria-label": "Legend"},
    has("ramp") ? el("span", {class: "item"}, el("span", {text: (rampLabel || "Utilisation") + ":"}), " 0", ramp, "100 %") : null,
    has("band") ? el("span", {class: "item"}, el("span", {class: "sw band"}), "median of the nodes, band from lowest to highest") : null,
    has("waste") ? el("span", {class: "item"}, icon("waste"), "idle while billed") : null,
    has("risk") ? el("span", {class: "item"}, icon("risk"), "memory ≥ 90 % of its limit") : null,
    has("oom") ? el("span", {class: "item"}, icon("failure"), "OOM kill") : null,
    has("silent") ? el("span", {class: "item"}, el("span", {class: "sw hatch"}), "no report (unknown, not idle)") : null,
    has("unread") ? el("span", {class: "item"}, el("span", {class: "sw hatch"}), "could not be read (unknown, not idle)") : null,
    has("notSampled") ? el("span", {class: "item"}, el("span", {class: "sw nosample"}), "not sampled (nothing samples that node: unknown, not idle)") : null,
    has("blank") ? el("span", {class: "item", text: "blank: not held then" + (has("due") ? ", or not in yet" : "")}) : null);
}

/* ---------- boot ---------- */
let mainEl = null, filterBar = null, drawerEl = null, scrimEl = null;
function renderMain() {
  const win = windowOf(S.w);
  const sums = visible(win);
  renderFilters(filterBar, win);
  const y = window.scrollY;
  PAGE.render(mainEl, {win, sums, tot: fleetTotals(sums)});
  window.scrollTo(0, y);
}
/* The fine print: one line, a link to the user's page, and how to turn telemetry off one click away. */
function footer() {
  return el("footer", {class: "foot"},
    el("p", null, "Samples from hpc-bridge's programs on your jobs' nodes, about once a minute; what each job holds and bills from "
      + "hpc-bridge's ledger. This page changes nothing. ",
      P.docs ? el("a", {href: P.docs, target: "_blank", rel: "noopener noreferrer", text: "What the page shows and what is sampled"}) : null),
    disclosure("optout", null, el("summary", {text: "How to turn node telemetry off"}),
      el("p", {text: P.optOut || ""}), el("p", {text: P.sampleWords || ""})));
}

/* ---------- the served page's reload: the view kept across it ---------- */
/* A served page reloads itself every P.refresh seconds: a fresh page from the ledger, nothing of its own to drift.
   The view rides across the reload. The URL's hash holds the job open, its node and metric, the window and the
   filters, and a reload keeps the hash (a <meta> refresh did not: it reloads the URL the page was first loaded at, so
   a job's page closed at every refresh). The scroll of the page and of the job's page, and the disclosures open, go
   to sessionStorage just before the reload and are read back, once, at the next boot. The reload waits until the
   person has been still for QUIET_MS (no click, drag, key or scroll): never mid-click. Without JavaScript, the page's
   <noscript> <meta> refresh reloads it as before. The page written to a file has no P.refresh: it never reloads. */
const VIEW_KEY = "hpcb-dashboard-view", QUIET_MS = 3000;
function saveView() {
  const body = drawerEl.querySelector(".dr-b");
  const view = {h: S.h, y: Math.round(scrollY), dy: body ? Math.round(body.scrollTop) : 0, open: [...OPEN]};
  try { sessionStorage.setItem(VIEW_KEY, JSON.stringify(view)); } catch (e) { /* refused: the hash keeps the job */ }
}
/* The view the last reload saved, or null — read once, so a reload of the person's own starts afresh. */
function takeSavedView() {
  try {
    const view = JSON.parse(sessionStorage.getItem(VIEW_KEY) || "null");
    sessionStorage.removeItem(VIEW_KEY);
    return view && typeof view === "object" ? view : null;
  } catch (e) { return null; }   // file:// may refuse; a bad entry is no view
}
/* Back where it was read: the page's scroll, and the job's page's own where the same job is open again (a job no
   longer on the page opens nothing: renderDrawer finds no holder). */
function restoreScroll(view) {
  window.scrollTo(0, Number(view.y) || 0);
  const body = drawerEl.querySelector(".dr-b");
  if (body && view.h === S.h) body.scrollTop = Number(view.dy) || 0;
}
function reloadEvery(seconds) {
  let lastInput = 0;
  const busy = (e) => { if (e.type !== "pointermove" || e.buttons) lastInput = Date.now(); };   // a drag, not a hover
  for (const t of ["pointerdown", "pointermove", "keydown", "wheel"]) addEventListener(t, busy, {passive: true});
  addEventListener("scroll", busy, {passive: true, capture: true});   // the page's, and the job's page's own
  const tick = () => {
    if (Date.now() - lastInput < QUIET_MS) { setTimeout(tick, 1000); return; }
    saveView();
    location.reload();
  };
  setTimeout(tick, seconds * 1000);
}

function boot(page) {
  PAGE = page;
  readHash();
  const saved = takeSavedView();   // the view the served page's last reload kept, if any
  if (saved && Array.isArray(saved.open)) saved.open.forEach((k) => OPEN.add(String(k)));
  let t = "auto";
  try { t = localStorage.getItem("hpcb-dashboard-theme") || "auto"; } catch (e) { /* ignore */ }
  document.body.className = "viz-root";
  tipEl = el("div", {id: "tip", role: "status"});
  const wrap = el("div", {class: "wrap"});
  filterBar = chrome(document.body);
  mainEl = el("main", {id: "main"});
  wrap.append(filterBar, mainEl, footer());
  scrimEl = el("div", {class: "scrim", onclick: () => setState({h: "", n: "", m: ""}, "drawer")});
  drawerEl = el("aside", {class: "drawer", "aria-label": "Job detail"});
  document.body.append(wrap, scrimEl, drawerEl, tipEl, hatchDefs());
  applyTheme(t);
  // the listeners first: whatever one render meets, the page still answers a hash change, Escape and a resize
  matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => { applyTheme(theme); renderMain(); renderDrawer(); });
  let rt = 0;
  addEventListener("resize", () => { clearTimeout(rt); rt = setTimeout(() => { renderMain(); renderDrawer(); }, 120); });
  addEventListener("keydown", (e) => { if (e.key === "Escape" && S.h) setState({h: "", n: "", m: ""}, "drawer"); });
  addEventListener("hashchange", () => { readHash(); renderMain(); renderDrawer(); });
  renderMain();
  renderDrawer();
  if (saved) restoreScroll(saved);
  if (P.refresh) reloadEvery(P.refresh);
}
function hatchDefs() {
  return sv("svg", {width: 0, height: 0, style: "position:absolute", "aria-hidden": "true"},
    sv("defs", null, sv("pattern", {id: "hatchpat", width: 5, height: 5, patternUnits: "userSpaceOnUse", patternTransform: "rotate(45)"},
      sv("rect", {width: 5, height: 5, class: "hp-bg"}), sv("line", {x1: 0, y1: 0, x2: 0, y2: 5, class: "hp-line"}))));
}
function openHolder(id, nodeIdx) { setState({h: id, n: nodeIdx == null ? "" : String(nodeIdx), m: ""}, "drawer"); }
