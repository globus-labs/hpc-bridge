/* ui.js — shared UI: state in the URL, theme, colours, tooltip, icons, the chrome (top bar + one filter row), canvas
   helpers, and the drawer (level 3 holder detail: node × time heatmap with margins; level 4 node detail: small
   multiples). Every label goes in by textContent. Ported from the design mockup (direction C) for real data: the
   chrome, the units (each holder's own: never added together), the billing words (the ledger's, never understated)
   and the raw last sample (the steward's own) read the payload. */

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

/* ---------- state (kept in the URL hash: the drill path is shareable) ---------- */
const DEFAULTS = {w: "1h", fac: "all", kind: "all", flag: "all", h: "", n: "", m: "", tab: "rows", fill: "auto", sort: "flag"};
const S = Object.assign({}, DEFAULTS);
function readHash() {
  const p = new URLSearchParams(location.hash.slice(1));
  for (const k of Object.keys(DEFAULTS)) if (p.has(k)) S[k] = p.get(k);
  if (!WINDOWS[S.w]) S.w = "1h";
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
const STATUS_COLOR = () => ({waste: C.waste, risk: C.risk, failure: C.failure, unknown: C.unknown});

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
function bindTip(node, fn) {
  node.addEventListener("pointermove", (e) => { const k = fn(e); if (k) showTip(e.clientX, e.clientY, k); else hideTip(); });
  node.addEventListener("pointerleave", hideTip);
}

/* ---------- filtering and fleet totals ---------- */
function flagMatch(s) {
  if (S.flag === "all") return true;
  if (S.flag === "any") return s.flagged;
  return s.flagKeys.includes(S.flag);
}
function visible(win) {
  return DATA.holders.filter((h) => (S.fac === "all" || h.fac === S.fac) && (S.kind === "all" || h.kind === S.kind))
    .map((h) => holderSummary(h, win)).filter(flagMatch);
}
function fleetTotals(sums) {
  // by unit: a holder's own unit for its rate, its idle time's unit (`wunit`) for waste — never added across units
  const t = {holders: sums.length, nodes: 0, silent: 0, ended: 0, bill: {}, waste: {}, acc: {}, rateUnknown: 0};
  const add = (o, u, v) => { o[u] = (o[u] || 0) + v; };
  for (const s of sums) {
    const h = s.h;
    // a record's one not-reporting row stands for the nodes it holds (`count`)
    const cnt = (nds) => nds.reduce((a, nd) => a + nd.count, 0);
    t.nodes += cnt(h.nodes); t.silent += cnt(s.silent); t.ended += cnt(h.nodes.filter((nd) => nd.now.ended));
    if (h.live) { if (h.rate == null) t.rateUnknown++; else add(t.bill, h.unit, h.rate); }
    if (s.wasteRate) add(t.waste, h.wunit, s.wasteRate);
    if (s.wasteAcc) add(t.acc, h.wunit, s.wasteAcc);
  }
  return t;
}
function perUnit(o, suffix) {
  const ks = Object.keys(o);
  if (!ks.length) return [el("b", {text: "0"})];
  const out = [];
  ks.sort().forEach((u, i) => { if (i) out.push(" · "); out.push(el("b", {text: fmt(o[u])}), " " + u + (suffix || "")); });
  return out;
}
/* The compact one-line fleet summary: nodes, what bills now (each unit apart; a rate not known is said, never 0), what
   idles while billed now and what it accrued in the window. */
function fleetLine(tot, win) {
  const sep = () => el("span", {class: "fl-sep", text: "·"});
  const reporting = tot.nodes - tot.silent - tot.ended;
  return el("section", {class: "fleetline", "aria-label": "Fleet now"},
    el("span", null, el("b", {text: tot.nodes.toLocaleString("en-US")}), " nodes shown, ", reporting.toLocaleString("en-US"), " reporting, ", icon("unknown", 12), " ", el("b", {text: String(tot.silent)}), " no report", tot.ended ? ", " + tot.ended + " ended" : ""),
    sep(),
    el("span", null, "billed now ", ...perUnit(tot.bill, "/h"), tot.rateUnknown ? ` (and ${tot.rateUnknown} holder${tot.rateUnknown > 1 ? "s" : ""} at a rate not known here)` : ""),
    sep(),
    el("span", {class: "fl-waste"}, icon("waste"), " idle while billed now ", ...perUnit(tot.waste, "/h")),
    sep(),
    el("span", null, "accrued in the last " + win.label.replace(" (all)", "") + " ", ...perUnit(tot.acc)));
}
/* Ordered by waste so far: idle while billed now (GPUs before CPUs), then idle earlier in the window, each by what it
   accrued; then the other flags (failure, risk, unknown); then by bill rate. */
function rankClass(s) { return s.worst <= 1 ? s.worst : s.wasteAcc > 0 ? 1.5 : s.flagged ? 2 + s.worst : 9; }
function rankHolders(sums) {
  return sums.slice().sort((a, b) => rankClass(a) - rankClass(b) || b.wasteAcc - a.wasteAcc
    || (b.h.rate || 0) - (a.h.rate || 0) || b.n - a.n || (a.h.id < b.h.id ? -1 : 1));
}

/* ---------- chrome: top bar + the one filter row ---------- */
function chrome(root) {
  const btn = el("button", {class: "btn", id: "themebtn", type: "button", title: "Cycle auto / light / dark",
    onclick: () => { applyTheme(THEMES[(THEMES.indexOf(theme) + 1) % 3]); renderMain(); renderDrawer(); }});
  const day = new Date(NOW_MS).toLocaleDateString("en-GB", {day: "numeric", month: "short", year: "numeric", timeZone: "UTC"});
  const top = el("header", {class: "top"},
    el("div", {class: "brand"}, el("b", {text: "hpc-bridge"}), " node telemetry ", el("span", {class: "dir", text: "· " + PAGE.dir})),
    P.note ? el("div", {class: "sim", title: P.note}, el("b", {text: "DEMO"}), el("span", {class: "hide-narrow", text: P.note}))
      : el("div", {class: "muted hide-narrow", style: "font-size:12px", text: P.source || ""}),
    el("div", {class: "right"}, el("span", {class: "nowclock", text: "now " + clock(T - 1) + " · " + day}), btn));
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
function renderFilters(bar, shown) {
  bar.replaceChildren(
    seg("Window", S.w, Object.entries(WINDOWS).map(([k, w]) => [k, w.label.replace(" (all)", "")]), (v) => setState({w: v})),
    select("Facility", S.fac, [["all", "all facilities"], ...FACILITIES.map((f) => [f, f])], (v) => setState({fac: v})),
    select("Holder kind", S.kind, [["all", "all kinds"], ...KINDS.map((k) => [k, k])], (v) => setState({kind: v})),
    select("Flag", S.flag, [["all", "all holders"], ["any", "any flag"], ["gpu", "◐ GPU idle · billed"], ["cpu", "◐ CPU idle · billed"],
      ["oom", "✕ OOM kill"], ["mem", "▲ Memory near limit"], ["silent", "? No report"]], (v) => setState({flag: v})),
    ...(PAGE.controls ? PAGE.controls() : []),
    el("span", {class: "spacer"}),
    el("span", {class: "muted hide-narrow", text: shown.holders + " holders · " + shown.nodes.toLocaleString("en-US") + " nodes shown"}),
    el("button", {class: "btn reset", type: "button", text: "Reset",
      onclick: () => setState({w: "1h", fac: "all", kind: "all", flag: "all", h: "", n: "", m: ""})}));
}

/* ---------- legend (same pairing everywhere) ---------- */
function legend(opts) {
  const o = opts || {};
  const ramp = el("span", {class: "ramp"}, ...C.ramp.map((c) => el("i", {style: "background:" + c})));
  return el("div", {class: "legend", role: "note", "aria-label": "Legend"},
    el("span", {class: "item"}, el("span", {text: o.rampLabel || "Utilisation"}), " 0", ramp, "100 %"),
    el("span", {class: "item"}, icon("waste"), el("b", {text: "Idle while billed"})),
    el("span", {class: "item"}, icon("failure"), el("b", {text: "OOM kill"})),
    el("span", {class: "item"}, icon("risk"), el("b", {text: "Memory ≥ 90 % of limit"})),
    el("span", {class: "item"}, el("span", {class: "sw hatch"}), icon("unknown"), el("b", {text: "No report (unknown, not down)"})),
    o.blank === false ? null : el("span", {class: "item"}, el("span", {class: "sw blank"}), "not held / no GPU"),
    o.extra || null);
}

/* ---------- small shared marks ---------- */
/* A tiny per-bucket share strip: magenta bars from the baseline for the share of nodes idle while billed (or amber
   at risk), the hatch from the top for the share not reporting. One mark per bucket. */
function shareStrip(hb, key, w, h) {
  const cv = el("canvas", {class: "share"});
  const ctx = sizeCanvas(cv, w, h);
  const bw = w / hb.length;
  ctx.fillStyle = C.grid; ctx.fillRect(0, h - 1, w, 1);
  const col = key === "risk" ? C.risk : key === "miss" ? null : C.waste;
  hb.forEach((b, k) => {
    const x = k * bw;
    if (b.held === 0) return;
    const share = key === "risk" ? b.risk : key === "miss" ? b.miss : b.waste;
    if (key === "miss") {
      if (share > 0) { ctx.fillStyle = hatch(ctx); ctx.fillRect(x, h - Math.max(2, share * h), Math.max(1, bw - (bw > 3 ? 1 : 0)), Math.max(2, share * h)); }
      return;
    }
    if (key === "oom") { if (b.oom) glyph(ctx, "failure", x + bw / 2, h / 2, Math.min(h / 2 - 1, 5)); return; }
    if (share > 0) { ctx.fillStyle = col; const hh = Math.max(2, share * (h - 1)); ctx.fillRect(x, h - 1 - hh, Math.max(1, bw - (bw > 3 ? 1 : 0)), hh); }
  });
  return cv;
}

/* min / median / max envelope over the window, one 0–100 % axis (a 10 % wash for the band, a 2 px median line). */
function envelope(hb, w, h, opts) {
  const o = opts || {};
  const s = sv("svg", {width: w, height: h, viewBox: `0 0 ${w} ${h}`, class: "env", role: "img"});
  const y = (v) => 1 + (h - 2) * (1 - v / 100);
  const x = (k) => (k + 0.5) * w / hb.length;
  s.append(sv("line", {x1: 0, x2: w, y1: h - 0.5, y2: h - 0.5, class: "sm-base"}));
  let band = [], med = [];
  const flush = () => {
    if (band.length > 1) {
      const top = band.map((p) => `${p[0]},${y(p[2])}`).join(" ");
      const bot = band.slice().reverse().map((p) => `${p[0]},${y(p[1])}`).join(" ");
      s.append(sv("polygon", {points: top + " " + bot, class: "sm-area"}));
      s.append(sv("polyline", {points: med.join(" "), class: "sm-line", style: "stroke-width:1.5"}));
    }
    band = []; med = [];
  };
  hb.forEach((b, k) => {
    if (b.med == null) { flush(); return; }
    band.push([x(k), b.min, b.max]); med.push(`${x(k)},${y(b.med)}`);
  });
  flush();
  if (o.label) s.setAttribute("aria-label", o.label);
  return s;
}

/* One small cell per node, fixed position, current value of the holder's metric. Micro cells (< 10 px) draw a flag
   as the flag colour itself (the row beside it carries the icon and label); bigger cells keep the metric fill and add
   a border and the glyph. */
function nodeStrip(h, metric, opts) {
  const o = Object.assign({cell: 5, gap: 1, cols: 32}, opts || {});
  const n = h.nodes.length, cols = Math.min(o.cols, n), rows = Math.ceil(n / cols), p = o.cell + o.gap;
  const w = cols * p - o.gap, hh = rows * p - o.gap;
  const cv = el("canvas", {class: "nstrip"});
  const ctx = sizeCanvas(cv, w, hh);
  h.nodes.forEach((nd, i) => {
    const x = (i % cols) * p, y = Math.floor(i / cols) * p;
    paintNodeNow(ctx, nd, metric, x, y, o.cell);
  });
  cv._hit = (ex, ey) => {
    const c = Math.floor(ex / p), r = Math.floor(ey / p);
    if (c < 0 || c >= cols || r < 0) return null;
    return h.nodes[r * cols + c] || null;
  };
  return cv;
}
function nodeFlagNow(nd) {
  const n = nd.now;
  if (n.silent) return "silent";
  if (n.waste) return n.waste.bit === B_WG ? "gpu" : "cpu";
  if (n.oom) return "oom";
  if (n.mem) return "mem";
  return null;
}
function paintNodeNow(ctx, nd, metric, x, y, s) {
  const f = nodeFlagNow(nd);
  const v = nodeNowValue(nd, metric);
  if (f === "silent" || v === NA) {
    ctx.fillStyle = hatch(ctx); ctx.fillRect(x, y, s, s);
    if (s >= 10) glyph(ctx, "unknown", x + s / 2, y + s / 2, s * 0.32);
    return;
  }
  if (s < 10 && f) {
    ctx.fillStyle = f === "oom" ? C.failure : f === "mem" ? C.risk : C.waste; ctx.fillRect(x, y, s, s); return;
  }
  if (v === -1) { ctx.strokeStyle = C.grid; ctx.lineWidth = 1; ctx.strokeRect(x + 0.5, y + 0.5, s - 1, s - 1); }
  else { ctx.fillStyle = rampColor(v); ctx.fillRect(x, y, s, s); }
  if (f) {
    const col = f === "oom" ? C.failure : f === "mem" ? C.risk : C.waste;
    ctx.strokeStyle = col; ctx.lineWidth = 2; ctx.strokeRect(x + 1, y + 1, s - 2, s - 2);
    glyph(ctx, FLAGDEF[f].icon, x + s / 2, y + s / 2, s * 0.27);
  }
}
function nodeTip(nd, metric) {
  const f = nodeFlagNow(nd), v = nodeNowValue(nd, metric), h = nd.h;
  const mName = metric === "gpu" ? "GPU util" : metric === "mem" ? "memory, % of limit" : "CPU, % of its CPUs";
  const out = [tV(v === NA ? "no report" : v === -1 ? "n/a (no GPU)" : Math.round(v) + " % " + mName),
               tS(nd.host + " · " + h.kind + " " + h.id + " · " + h.fac)];
  out.push(...flagLines(nd));
  return out;
}
function flagLines(nd) {
  const n = nd.now, h = nd.h, out = [];
  if (n.silent) out.push(tF("unknown", "No report · last heard " + (n.heardAgo == null ? "never" : ago(n.heardAgo)) + (n.lastP >= 0 ? " (" + clock(n.lastP) + ")" : "")));
  if (n.waste) out.push(tF("waste", (n.waste.bit === B_WG ? "GPU idle · billed · " : "CPU idle · billed · ") + dur(T - 1 - n.waste.start) + " (since " + clock(n.waste.start) + ")"));
  if (n.oom) out.push(tF("failure", "OOM kill · " + ago(T - 1 - n.oom.at) + " (" + clock(n.oom.at) + ")"));
  if (n.mem) out.push(tF("risk", "Memory " + n.mem.pct + " % of limit · " + dur(T - 1 - n.mem.start)));
  return out;
}

/* ---------- boot ---------- */
let mainEl = null, filterBar = null, drawerEl = null, scrimEl = null;
function renderMain() {
  const win = windowOf(S.w);
  const sums = visible(win);
  const tot = fleetTotals(sums);
  renderFilters(filterBar, tot);
  const y = window.scrollY;
  PAGE.render(mainEl, {win, sums, tot});
  window.scrollTo(0, y);
}
function boot(page) {
  PAGE = page;
  readHash();
  let t = "auto";
  try { t = localStorage.getItem("hpcb-dashboard-theme") || "auto"; } catch (e) { /* ignore */ }
  document.body.className = "viz-root";
  tipEl = el("div", {id: "tip", role: "status"});
  const wrap = el("div", {class: "wrap"});
  filterBar = chrome(document.body);
  mainEl = el("main", {id: "main"});
  wrap.append(filterBar, mainEl,
    el("footer", {class: "foot"},
      "Node health from the stewards on the nodes (one sample a minute); what holds each node and what it bills from hpc-bridge's ledger. ",
      String(DATA.nodes.length), " nodes, ", String(DATA.holders.length), " holders, the last ", String(Math.round(T / 60 * 10) / 10), " h. ",
      "Each holder's unit stands apart: units are never added together. Idle time is counted in the holder's bill unit where its rate is known, else in node-hours. ",
      "Silence is shown as unknown, never as down; a gap stays a gap. ",
      "Flag rules as in hpc_bridge.telemetry: idle = every GPU under " + GPU_IDLE + " % (or the job's CPUs under " + CPU_IDLE + " %, its GPUs quiet) for " + IDLE_N + " samples in a row while billed; memory ≥ " + MEM_NEAR + " % of the job's limit; an OOM kill; no sample for " + SILENT_N + " minutes.",
      " A record that bills with no node heard (no steward heard yet, or none placed) is one row, not reporting, and counts in what bills now at its ledger rate. ",
      P.sampleWords ? " " + P.sampleWords : "",
      P.optOut ? " " + P.optOut : "",
      " Read-only: this page changes nothing."));
  scrimEl = el("div", {class: "scrim", onclick: () => setState({h: "", n: "", m: ""}, "drawer")});
  drawerEl = el("aside", {class: "drawer", "aria-label": "Holder detail"});
  document.body.append(wrap, scrimEl, drawerEl, tipEl, hatchDefs());
  applyTheme(t);
  renderMain();
  renderDrawer();
  matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => { applyTheme(theme); renderMain(); renderDrawer(); });
  let rt = 0;
  addEventListener("resize", () => { clearTimeout(rt); rt = setTimeout(() => { renderMain(); renderDrawer(); }, 120); });
  addEventListener("keydown", (e) => { if (e.key === "Escape" && S.h) setState({h: "", n: "", m: ""}, "drawer"); });
  addEventListener("hashchange", () => { readHash(); renderMain(); renderDrawer(); });
}
function hatchDefs() {
  return sv("svg", {width: 0, height: 0, style: "position:absolute", "aria-hidden": "true"},
    sv("defs", null, sv("pattern", {id: "hatchpat", width: 5, height: 5, patternUnits: "userSpaceOnUse", patternTransform: "rotate(45)"},
      sv("rect", {width: 5, height: 5, class: "hp-bg"}), sv("line", {x1: 0, y1: 0, x2: 0, y2: 5, class: "hp-line"}))));
}
function openHolder(id, nodeIdx) { setState({h: id, n: nodeIdx == null ? "" : String(nodeIdx), m: ""}, "drawer"); }

/* ======================================================================================================== */
/* Drawer: level 3 (holder: node × time heatmap with margins) and level 4 (node: small multiples).            */
/* ======================================================================================================== */
const METRIC_NAME = {gpu: "GPU utilisation", cpu: "CPU, % of the job's CPUs", mem: "Memory, % of the job's limit"};
function holderTitle(h) { return h.kind + " " + h.id; }

function renderDrawer() {
  if (!drawerEl) return;
  const h = S.h ? DATA.holders.find((x) => x.id === S.h) : null;
  if (!h) { drawerEl.classList.remove("open"); scrimEl.classList.remove("open"); drawerEl.replaceChildren(); return; }
  const keepScroll = drawerEl.querySelector(".dr-b");
  const st = keepScroll ? keepScroll.scrollTop : 0;
  drawerEl.classList.add("open"); scrimEl.classList.add("open");
  const win = windowOf(S.w);
  const s = holderSummary(h, win);
  const metric = S.m && (S.m !== "gpu" || h.g) ? S.m : h.metric;
  const nodes = S.sort === "name" ? h.nodes.slice() : sortNodes(h.nodes, win);
  const sel = S.n !== "" ? h.nodes[Number(S.n)] : null;

  const crumb = el("nav", {class: "crumb", "aria-label": "Drill path"},
    el("a", {tabindex: 0, text: "Fleet", onclick: () => setState({h: "", n: "", m: ""}, "drawer")}), "›",
    sel ? el("a", {tabindex: 0, text: holderTitle(h), onclick: () => setState({n: ""}, "drawer")}) : el("b", {text: holderTitle(h)}),
    sel ? "›" : null, sel ? el("b", {text: "node " + sel.host}) : null);
  const head = el("div", {class: "dr-h"}, crumb, el("span", {class: "muted", text: "window " + win.label + " · now " + clock(T - 1)}),
    el("button", {class: "btn x", type: "button", text: "Close ✕", onclick: () => setState({h: "", n: "", m: ""}, "drawer")}));
  const body = el("div", {class: "dr-b"});

  body.append(el("div", {class: "dr-title"}, el("h2", {text: holderTitle(h)}),
    el("span", {class: "muted", text: [h.title, h.fac, "partition " + h.part, h.session ? "session " + h.session : null].filter(Boolean).join(" · ")})));
  if (h.note) body.append(el("div", {class: "muted", style: "font-size:12px", text: h.note}));
  body.append(el("div", {class: "kv"},
    (() => { const heard = h.nodes.filter((nd) => !nd.placeholder).length;
             return el("span", null, el("b", {text: heard ? String(heard) : "no"}), " node" + (heard === 1 ? "" : "s") + " heard" + (h.g ? " · up to " + h.g + " GPUs each" : "")); })(),
    el("span", null, "bills ", el("b", {text: h.unit}), h.billsGpu ? " (GPUs billed)" : ""),
    h.live && h.rate != null ? el("span", null, "now ", el("b", {text: fmt(h.rate) + " " + h.unit + "/h"})) : null,
    el("span", null, "idle while billed in window ", el("b", {text: fmt(s.wasteAcc) + " " + h.wunit}))));
  body.append(sentences(h, s));

  // controls: metric and sort
  const metrics = h.g ? [["gpu", "GPU util"], ["cpu", "CPU"], ["mem", "Memory"]] : [["cpu", "CPU"], ["mem", "Memory"]];
  body.append(el("div", {class: "ctl"},
    seg("Metric", metric, metrics, (v) => setState({m: v}, "drawer")),
    seg("Rows", S.sort, [["flag", "flagged first"], ["name", "by node"]], (v) => setState({sort: v}, "drawer")),
    el("span", {text: "1 cell = " + win.bucket + " min · " + METRIC_NAME[metric] + " · now at the right"})));

  const hmWrap = el("div", {class: "hm-wrap"});
  body.append(hmWrap);
  body.append(legend({rampLabel: metric === "mem" ? "Memory, % of limit" : metric === "gpu" ? "GPU util" : "CPU", extra:
    el("span", {class: "item"}, "top: min · median · max across nodes · right: each node's mean over the window")}));

  // node table (the heatmap's table twin)
  body.append(el("div", {class: "sub-h"}, "Nodes", el("span", {class: "muted", text: "sorted " + (S.sort === "name" ? "by node" : "by flag, then by waste") + " · click a row for its charts"})));
  body.append(nodeTable(h, nodes, metric, win, sel));
  if (sel) body.append(nodeDetail(sel, win));

  drawerEl.replaceChildren(head, body);
  // the heatmap needs the laid-out width
  const w = Math.max(600, body.clientWidth - 32);
  hmWrap.append(heatmap(h, nodes, metric, win, w, sel));
  body.scrollTop = st;
  const selKey = sel ? sel.key : "";
  if (sel && drawerEl._sel !== selKey) {      // a node newly picked: bring its charts into view
    const nd = body.querySelector(".nodedetail");
    if (nd) body.scrollTop = Math.max(0, nd.offsetTop - 8);
  }
  drawerEl._sel = selKey;
}

function sentences(h, s) {
  const ul = el("ul", {class: "sentences"});
  if (s.wasteNow.length) {
    const k = s.flagKeys.includes("gpu") ? "gpu" : "cpu";
    ul.append(el("li", null, icon("waste"), el("span", null, el("b", {text: FLAGDEF[k].label + ": "}),
      `${s.wasteNow.length} of ${s.n} nodes ${k === "gpu" ? "have had every GPU under " + GPU_IDLE + " %" : "have used under " + CPU_IDLE + " % of their CPUs"} since ${clock(s.wasteSince)} (${dur(T - 1 - s.wasteSince)}), while the ${h.kind} bills ${h.unit}: ${fmt(s.wasteRate)} ${h.wunit}/h now, ${fmt(s.wasteAcc)} ${h.wunit} in this window. Release the idle nodes, or find what they wait on.`)));
  }
  for (const o of s.ooms) {
    ul.append(el("li", null, icon("failure"), el("span", null, el("b", {text: "OOM kill: "}),
      `node ${o.nd.host}'s job cgroup killed a process ${ago(T - 1 - o.at)} (${clock(o.at)}). The flag stays while the cgroup's count is non-zero.`)));
  }
  if (s.memNow.length) {
    ul.append(el("li", null, icon("risk"), el("span", null, el("b", {text: "Memory near limit: "}),
      `${s.memNow.length} of ${s.n} nodes at or above 90 % of the job's memory limit (highest ${s.memMax} %), the first since ${clock(s.memSince)} (${dur(T - 1 - s.memSince)}).`)));
  }
  if (s.silent.length) {
    ul.append(el("li", null, icon("unknown"), el("span", null, el("b", {text: "No report: "}),
      (s.silent.every((nd) => nd.now.heardAgo == null)
        ? `${s.silent.length === s.n ? "None" : s.silent.length} of its nodes ${s.silent.length === 1 ? "has" : "have"} been heard${h.why ? " (" + h.why + ")" : ""}. Unknown, not down: the ${h.kind} still bills`
        : `${s.silent.length} of ${s.n} nodes have sent nothing since ${clock(s.silentSince - 1)} (last heard ${ago(T - s.silentSince)}). Unknown, not down: the ${h.kind} still bills`)
      + (s.unknownWhy === "rate" ? " (its rate is not known here)." : s.unknownWhy === "never" ? (h.live && h.rate != null ? `, ${fmt(h.rate)} ${h.unit}/h now; what it billed while unknown is unknown.` : "; what it billed while unknown is unknown.") : `, ${fmt(s.unknownBilled)} ${h.unit} so far while unknown.`))));
  }
  if (!ul.children.length) ul.append(el("li", {class: "muted", text: "No flags in this window."}));
  return ul;
}

function nodeTable(h, nodes, metric, win, sel) {
  const tb = el("tbody");
  for (const nd of nodes) {
    const f = nodeFlagNow(nd), n = nd.now;
    const v = nodeNowValue(nd, metric), mean = nodeMean(nd, metric, win), w = nodeWaste(nd, win);
    let fl = el("span", {class: "muted", text: "–"});
    if (f === "silent") fl = chip("silent", "No report", "last heard " + (n.heardAgo == null ? "never" : ago(n.heardAgo)));
    else if (f === "gpu" || f === "cpu") fl = chip(f, null, dur(T - 1 - n.waste.start));
    else if (f === "oom") fl = chip("oom", null, ago(T - 1 - n.oom.at));
    else if (f === "mem") fl = chip("mem", "Memory " + n.mem.pct + " %", dur(T - 1 - n.mem.start));
    const tr = el("tr", {class: "click" + (sel === nd ? " sel" : ""), tabindex: 0,
      onclick: () => setState({n: String(nd.i)}, "drawer"),
      onkeydown: (e) => { if (e.key === "Enter") setState({n: String(nd.i)}, "drawer"); }},
      el("td", {class: "hname", text: nd.host}),
      el("td", null, fl),
      el("td", {class: "r num", text: v === NA ? "?" : v === -1 ? "n/a" : Math.round(v) + " %"}),
      el("td", {class: "r num", text: mean == null ? "–" : Math.round(mean) + " %"}),
      el("td", {class: "r num", text: w ? fmt(w) + " " + h.wunit : "–"}),
      el("td", {class: "r num muted", text: n.lastP < 0 ? "never" : n.silent ? ago(n.heardAgo) : clock(n.lastP) + (n.ended ? " (ended)" : "")}));
    tb.append(tr);
  }
  return el("div", {class: "nodetable"}, el("table", {class: "t"},
    el("thead", null, el("tr", null, el("th", {text: "Node"}), el("th", {text: "Flag now"}),
      el("th", {class: "r", text: "Now"}), el("th", {class: "r", text: "Mean (window)"}),
      el("th", {class: "r", text: "Idle while billed"}), el("th", {class: "r", text: "Last sample"}))), tb));
}

/* The node × time heatmap with summary margins: top = min / median / max across nodes per bucket; right = each node's
   mean over the window; left = the node's flag now and its name; below = flag and OOM events on the time axis. */
function heatmap(h, nodes, metric, win, W, sel) {
  const n = nodes.length;
  const rh = Math.max(5, Math.min(16, Math.floor(640 / n)));
  const gap = rh >= 7 ? 1 : 0;
  const GL = 16, LAB = rh >= 10 ? 62 : 26, L = GL + LAB, R = 100, ENV = 74, EG = 20, EV = 18, AX = 18;
  const P = W - L - R, bw = P / win.nb;
  const rowsTop = ENV + EG, rowsH = n * rh, Hh = rowsTop + rowsH + EV + AX;
  const cv = el("canvas", {tabindex: 0, role: "img", "aria-label": `Heatmap of ${METRIC_NAME[metric]} for ${n} nodes over ${win.label}; the node table below has the same values.`});
  const ctx = sizeCanvas(cv, W, Hh);
  const hb = holderBuckets(h, metric, win);
  const cells = nodes.map((nd) => win.buckets.map((bk) => nodeBucket(nd, metric, bk)));
  const yv = (v) => 4 + (ENV - 8) * (1 - v / 100);

  function draw(hover) {
    ctx.clearRect(0, 0, W, Hh);
    // envelope
    ctx.font = "10px system-ui,sans-serif"; ctx.textBaseline = "middle";
    for (const g of [0, 50, 100]) {
      ctx.fillStyle = g === 0 ? C.axis : C.grid; ctx.fillRect(L, Math.round(yv(g)) + 0.5, P, 1);
      ctx.fillStyle = C.text2; ctx.textAlign = "right"; ctx.fillText(g + " %", L - 4, yv(g));
    }
    ctx.textAlign = "left";
    let run = [];
    const flush = () => {
      if (run.length > 1) {
        ctx.beginPath();
        run.forEach((p, i) => (i ? ctx.lineTo(p.x, yv(p.max)) : ctx.moveTo(p.x, yv(p.max))));
        for (let i = run.length - 1; i >= 0; i--) ctx.lineTo(run[i].x, yv(run[i].min));
        ctx.closePath(); ctx.globalAlpha = 0.14; ctx.fillStyle = C.series; ctx.fill(); ctx.globalAlpha = 1;
        ctx.beginPath(); run.forEach((p, i) => (i ? ctx.lineTo(p.x, yv(p.med)) : ctx.moveTo(p.x, yv(p.med))));
        ctx.lineWidth = 2; ctx.strokeStyle = C.series; ctx.lineJoin = "round"; ctx.stroke();
      }
      run = [];
    };
    hb.forEach((b, k) => { if (b.med == null) { flush(); return; } run.push({x: L + (k + 0.5) * bw, min: b.min, med: b.med, max: b.max}); });
    flush();
    const last = [...hb].reverse().find((b) => b.med != null);
    if (last) {   // end labels, pushed apart so they never overlap, kept inside the envelope band
      const ys = [yv(last.max), yv(last.med), yv(last.min)];
      ys[0] = Math.max(6, ys[0]);
      for (let i = 1; i < 3; i++) ys[i] = Math.max(ys[i], ys[i - 1] + 11);
      const over = ys[2] - (ENV - 2);
      if (over > 0) for (let i = 2; i >= 0; i--) ys[i] = Math.max(6 + i * 11, ys[i] - over);
      ctx.fillStyle = C.text2; ctx.fillText("max " + Math.round(last.max), L + P + 6, ys[0]);
      ctx.fillStyle = C.text; ctx.fillText("median " + Math.round(last.med) + (last === hb[hb.length - 1] ? "" : " (" + relMin(last.bk.b - 1) + ")"), L + P + 6, ys[1]);
      ctx.fillStyle = C.text2; ctx.fillText("min " + Math.round(last.min), L + P + 6, ys[2]);
    }
    // rows
    const ov = Math.max(2, Math.round(rh * 0.34));
    nodes.forEach((nd, r) => {
      const y = rowsTop + r * rh, hh = rh - gap;
      cells[r].forEach((c, k) => {
        const x = L + k * bw, ww = bw - (bw >= 4 ? 1 : 0) + (bw >= 4 ? 0 : 0.4);
        if (c.v === -1) return;
        if (c.v === NA) { ctx.fillStyle = hatch(ctx); ctx.fillRect(x, y, ww, hh); return; }
        ctx.fillStyle = rampColor(c.v); ctx.fillRect(x, y, ww, hh);
        if (c.fl & (B_WG | B_WC)) { ctx.fillStyle = C.waste; ctx.fillRect(x, y + hh - ov, ww, ov); }
        else if (c.fl & B_MEM) { ctx.fillStyle = C.risk; ctx.fillRect(x, y + hh - ov, ww, ov); }
      });
      cells[r].forEach((c, k) => { if (c.fl & B_OOM) glyph(ctx, "failure", L + (k + 0.5) * bw, y + hh / 2, Math.max(3.5, Math.min(6, hh / 2 + 1))); });
      const f = nodeFlagNow(nd);
      if (f && rh >= 6) glyph(ctx, FLAGDEF[f].icon, GL / 2, y + hh / 2, Math.min(5.5, hh / 2));
      else if (f) { ctx.fillStyle = f === "silent" ? C.unknown : f === "oom" ? C.failure : f === "mem" ? C.risk : C.waste; ctx.fillRect(3, y, 10, hh); }
      if (rh >= 10) { ctx.fillStyle = sel === nd ? C.text : C.text2; ctx.font = (sel === nd ? "600 " : "") + (rh >= 12 ? "10px" : "9px") + " system-ui,sans-serif"; ctx.textAlign = "left"; ctx.fillText(nd.host, GL + 2, y + hh / 2); }
      const mean = nodeMean(nd, metric, win);
      if (mean != null) {
        ctx.fillStyle = C.series; ctx.globalAlpha = 0.55; ctx.fillRect(L + P + 6, y + 1, (R - 40) * mean / 100, Math.max(1, hh - 2)); ctx.globalAlpha = 1;
        if (rh >= 9) { ctx.fillStyle = C.text2; ctx.font = "10px system-ui,sans-serif"; ctx.textAlign = "right"; ctx.fillText(Math.round(mean) + "", W - 2, y + hh / 2); }
      } else if (rh >= 9) { ctx.fillStyle = C.text2; ctx.textAlign = "right"; ctx.fillText("?", W - 2, y + hh / 2); }
      if (sel === nd) { ctx.strokeStyle = C.text; ctx.lineWidth = 1.5; ctx.strokeRect(L - 1, y - 0.5, P + 2, hh + 1); }
    });
    ctx.textAlign = "left";
    // events lane: OOM kills and the start of each idle-while-billed stretch
    const ey = rowsTop + rowsH + EV / 2 + 1;
    ctx.fillStyle = C.grid; ctx.fillRect(L, rowsTop + rowsH + 2, P, 1);
    const starts = new Map();
    for (const nd of nodes) {
      for (const ru of nd.runs) if (ru.start >= win.start) { const k = Math.floor((ru.start - win.start) / win.bucket); starts.set(k, (starts.get(k) || 0) + 1); }
      for (const o of nd.oom) if (o >= win.start) glyph(ctx, "failure", L + (Math.floor((o - win.start) / win.bucket) + 0.5) * bw, ey, 5);
    }
    let labelled = false;
    [...starts.entries()].sort((a, b) => b[1] - a[1]).forEach(([k, c]) => {
      const x = L + (k + 0.5) * bw; glyph(ctx, "waste", x, ey, 4.5);
      if (!labelled && c > 1) { ctx.fillStyle = C.text2; ctx.font = "10px system-ui,sans-serif"; ctx.fillText(c + " nodes idle from " + clock(win.buckets[k].a), x + 8, ey); labelled = true; }
    });
    // the minute nodes went silent (unknown, never "down"): a "?" on the lane
    const quiet = new Map();
    for (const nd of nodes) if (nd.now.silent && nd.now.lastP + 1 >= win.start) { const k = Math.floor((nd.now.lastP + 1 - win.start) / win.bucket); quiet.set(k, (quiet.get(k) || 0) + 1); }
    [...quiet.entries()].sort((a, b) => b[1] - a[1]).forEach(([k, c], i) => {
      const x = L + (k + 0.5) * bw; glyph(ctx, "unknown", x, ey, 4.5);
      if (i === 0) { ctx.fillStyle = C.text2; ctx.font = "10px system-ui,sans-serif"; ctx.textAlign = labelled ? "right" : "left";
        ctx.fillText((c > 1 ? c + " nodes" : "1 node") + " silent from " + clock(win.buckets[k].a), labelled ? x - 8 : x + 8, ey); ctx.textAlign = "left"; }
    });
    // axis (below the rows, and repeated in the gap under the envelope so a tall heatmap keeps its time labels)
    const ay = rowsTop + rowsH + EV + 11;
    const step = win.min <= 15 ? 5 : win.min <= 60 ? 10 : 30;
    ctx.fillStyle = C.text2; ctx.font = "10px system-ui,sans-serif"; ctx.textAlign = "center";
    for (let m = win.min; m > 0; m -= step) { const x = L + (win.min - m) / win.min * P; if (L + P - x > 40) ctx.fillText("−" + m + "m", Math.max(L + 12, x), ENV + 9); }
    ctx.textAlign = "right"; ctx.fillText("now", L + P, ENV + 9);
    ctx.fillStyle = C.text2; ctx.font = "10px system-ui,sans-serif"; ctx.textAlign = "center";
    for (let m = win.min; m > 0; m -= step) {
      const x = L + (win.min - m) / win.min * P;
      ctx.fillRect(x, rowsTop + rowsH + EV - 2, 1, 3);
      if (L + P - x > 70) ctx.fillText("−" + m + "m", Math.max(L + 12, x), ay);
    }
    ctx.textAlign = "right"; ctx.fillText("now " + clock(T - 1), L + P, ay);
    ctx.textAlign = "left"; ctx.fillText("mean", L + P + 6, ay);
    // hover crosshair
    if (hover) {
      const x = L + (hover.k + 0.5) * bw;
      ctx.fillStyle = C.text2; ctx.fillRect(Math.round(x), 2, 1, rowsTop + rowsH);
      if (hover.r != null) { ctx.strokeStyle = C.text2; ctx.lineWidth = 1; ctx.strokeRect(L - 0.5, rowsTop + hover.r * rh - 0.5, P + 1, rh - gap + 1); }
    }
  }
  draw(null);
  const pick = (e) => {
    const b = cv.getBoundingClientRect(), x = e.clientX - b.left, y = e.clientY - b.top;
    if (x < L || x > L + P) return null;
    const k = Math.min(win.nb - 1, Math.max(0, Math.floor((x - L) / bw)));
    const r = y >= rowsTop && y < rowsTop + rowsH ? Math.floor((y - rowsTop) / rh) : null;
    return {k, r, inEnv: y < ENV + 2};
  };
  cv.addEventListener("pointermove", (e) => {
    const p = pick(e);
    if (!p) { draw(null); hideTip(); cv.style.cursor = "default"; return; }
    draw(p);
    const bk = win.buckets[p.k];
    const when = win.bucket === 1 ? clock(bk.a) : clock(bk.a) + "–" + clock(bk.b - 1);
    const rel = relMin(bk.b - 1);
    if (p.r != null) {
      const nd = nodes[p.r], c = cells[p.r][p.k];
      cv.style.cursor = "pointer";
      const lines = [tV(c.v === NA ? "no report" : c.v === -1 ? (bk.b <= nd.t0 ? "not held yet" : "n/a") : Math.round(c.v) + " %"),
                     tS(nd.host + " · " + when + " (" + rel + ")")];
      if (c.fl & (B_WG | B_WC)) lines.push(tF("waste", (c.fl & B_WG ? "GPU" : "CPU") + " idle · billed"));
      if (c.fl & B_OOM) lines.push(tF("failure", "OOM kill at this minute"));
      if (c.fl & B_MEM) lines.push(tF("risk", "Memory ≥ 90 % of limit"));
      if (c.fl & B_GUNK && metric === "gpu") lines.push(tF("unknown", "GPU part unknown (nvidia-smi gave nothing)"));
      else if (c.v === NA) lines.push(tF("unknown", "No sample in this " + (win.bucket === 1 ? "minute" : "bucket")));
      lines.push(tS("click: this node's charts"));
      showTip(e.clientX, e.clientY, lines);
    } else {
      cv.style.cursor = "default";
      const b = hb[p.k];
      showTip(e.clientX, e.clientY, [tV(b.med == null ? "no report" : "median " + Math.round(b.med) + " %"),
        tS(when + " (" + rel + ") · " + b.held + " nodes held"),
        b.med == null ? null : tS("min " + Math.round(b.min) + " % · max " + Math.round(b.max) + " %"),
        b.nWaste ? tF("waste", b.nWaste + " nodes idle · billed") : null,
        b.miss ? tF("unknown", Math.round(b.miss * b.held) + " nodes without a sample") : null]);
    }
  });
  cv.addEventListener("pointerleave", () => { draw(null); hideTip(); });
  cv.addEventListener("click", (e) => { const p = pick(e); if (p && p.r != null) setState({n: String(nodes[p.r].i)}, "drawer"); });
  return cv;
}

/* ---------- level 4: one node, small multiples sharing the time axis ---------- */
function nodeDetail(nd, win) {
  const h = nd.h, n = nd.now;
  const box = el("section", {class: "nodedetail"});
  box.append(el("div", {class: "sub-h", style: "font-size:14px;margin-top:22px"}, "Node " + nd.host,
    el("span", {class: "muted", text: `node ${nd.i + 1} of ${h.nodes.length} in ${holderTitle(h)} · steward ${nd.agent.slice(0, 8)}${nd.native ? " · scheduler job " + nd.native : ""} · ` +
      (n.lastP < 0 ? "no sample yet" : "last sample " + clock(n.lastP) + (n.silent ? " (" + ago(n.heardAgo) + ": unknown since)" : ""))})));
  const fl = flagLines(nd);
  if (fl.length) box.append(el("div", {class: "sentences"}, ...fl));
  box.append(el("div", {class: "kv"},
    el("span", null, el("b", {text: nd.ncpu == null ? "?" : String(nd.ncpu)}), " CPUs"),
    el("span", null, el("b", {text: gb(nd.memTotal) + " GB"}), " memory, job limit " + gb(nd.memLimit) + " GB"),
    nd.g ? el("span", null, el("b", {text: nd.g + " GPUs"}), " × " + gb(nd.gpuTotal) + " GB") : el("span", {class: "muted", text: "no GPUs seen"}),
    el("span", null, "OOM kills ", el("b", {text: String(nd.oomKills)})),
    nd.steward ? el("span", {class: "muted", text: nd.steward}) : null));

  // node-wide numbers (the node's CPU, load and memory used: other users' work too, on a shared node) are sent only
  // where the job's own cgroup cannot be read — then its charts are node-wide, said so; otherwise there are none
  const nodeWide = nd.cpuSrc !== "job" || nd.memSrc !== "job";
  const charts = [
    {short: nd.cpuSrc === "job" ? "Job CPU" : "Node CPU", cap: nd.cpuSrc === "job" ? `Job CPU (cgroup) · % of its ${nd.ncpu ?? "?"} CPUs` : "Node CPU · % of the node, node-wide (its job's cgroup unread)", get: (t) => nd.cpu[t]},
    ...(nodeWide ? [{short: "Load per CPU", cap: "Load per CPU · node-wide (load1 ÷ CPUs; its job's cgroup unread)", get: (t) => (isNaN(nd.load[t]) ? NA : nd.load[t] / nd.ncpu), max: 1.5, unit: ""}] : []),
    {short: nd.memSrc === "job" ? "Job memory" : "Node memory", cap: nd.memSrc === "job" ? `Job memory (cgroup) · % of its ${gb(nd.memLimit)} GB limit` : "Node memory · % used, node-wide (its job's cgroup unread)", get: (t) => nd.mem[t], lim: MEM_NEAR},
  ];
  for (let k = 0; k < nd.g; k++) charts.push({short: `GPU ${k} util`, cap: `GPU ${k} · utilisation %`, get: (t) => (nd.fl[t] & B_GUNK ? NA : nd.pg[k * T + t])});
  for (let k = 0; k < nd.g; k++) charts.push({short: `GPU ${k} memory`, cap: `GPU ${k} · memory, % of ${gb(nd.gpuTotal)} GB`, get: (t) => (nd.fl[t] & B_GUNK ? NA : nd.pm[k * T + t])});

  const grid = el("div", {class: "smalls"});
  const figs = charts.map((c) => small(nd, c, win));
  figs.forEach((f) => grid.append(f.fig));
  // one crosshair for all: hovering any chart shows every chart's value at that minute
  const sync = (t, e) => {
    figs.forEach((f) => f.cross(t));
    if (t == null) { hideTip(); return; }
    const lines = [tS(clock(t) + " (" + relMin(t) + ")")];
    charts.forEach((c) => {
      const v = c.get(t);
      lines.push(el("span", {class: "s"}, el("i", {class: "k"}), c.short + ": ",
        el("b", {style: "color:var(--text-primary)", text: v === NA || t < nd.t0 ? "–" : c.max ? v.toFixed(2) : Math.round(v) + " %"})));
    });
    showTip(e.clientX, e.clientY, lines);
  };
  figs.forEach((f) => f.bind(sync));
  box.append(el("div", {class: "sub-h"}, "Charts", el("span", {class: "muted", text: "one 0–100 % axis each (load: per CPU) · a hatch is time with no sample · hover any chart: all show that minute" + (nodeWide ? "" : " · node-wide numbers are sent only where the job's own cgroup cannot be read")})));
  box.append(grid);
  box.append(el("div", {class: "sub-h"}, "Last sample, as the steward sent it", el("span", {class: "muted", text: "its numbers, as the ledger kept them"})));
  box.append(el("pre", {class: "raw", text: rawSample(nd)}));
  return box;
}

function small(nd, c, win) {
  const W = 240, H = 66, PT = 6, PB = 14, PR = 38, pw = W - PR, ph = H - PT - PB;
  const max = c.max || 100;
  const x = (t) => (t - win.start + 0.5) / win.min * pw;
  const y = (v) => PT + ph * (1 - Math.min(max, Math.max(0, v)) / max);
  const s = sv("svg", {viewBox: `0 0 ${W} ${H}`, role: "img", tabindex: 0, "aria-label": c.cap});
  s.append(sv("line", {x1: 0, x2: pw, y1: y(max), y2: y(max), class: "sm-grid"}), sv("line", {x1: 0, x2: pw, y1: y(max / 2), y2: y(max / 2), class: "sm-grid"}),
    sv("line", {x1: 0, x2: pw, y1: y(0), y2: y(0), class: "sm-base"}));
  if (c.lim) s.append(sv("line", {x1: 0, x2: pw, y1: y(c.lim), y2: y(c.lim), class: "sm-lim"}));
  // gaps: hatched where no sample, while held
  let gs = -1;
  for (let t = win.start; t <= T; t++) {
    const miss = t < T && t >= nd.t0 && c.get(t) === NA;
    if (miss && gs < 0) gs = t;
    if (!miss && gs >= 0) { s.append(sv("rect", {x: x(gs) - 0.5 * pw / win.min, y: PT, width: (t - gs) * pw / win.min, height: ph, class: "sm-gap"})); gs = -1; }
  }
  let pts = [];
  const flush = () => {
    if (pts.length > 1) {
      s.append(sv("polygon", {points: `${pts[0][0]},${y(0)} ` + pts.map((p) => p.join(",")).join(" ") + ` ${pts[pts.length - 1][0]},${y(0)}`, class: "sm-area"}));
      s.append(sv("polyline", {points: pts.map((p) => p.join(",")).join(" "), class: "sm-line"}));
    } else if (pts.length === 1) s.append(sv("circle", {cx: pts[0][0], cy: pts[0][1], r: 2, class: "sm-dot"}));
    pts = [];
  };
  let lastT = -1;
  for (let t = Math.max(win.start, nd.t0); t < T; t++) {
    const v = c.get(t);
    if (v === NA) { flush(); continue; }
    pts.push([+x(t).toFixed(1), +y(v).toFixed(1)]); lastT = t;
  }
  flush();
  if (lastT >= 0) {
    const v = c.get(lastT);
    s.append(sv("circle", {cx: x(lastT), cy: y(v), r: 3.5, class: "sm-dot"}));
    s.append(sv("text", {x: pw + 6, y: y(v) + 3.5, class: "sm-end", text: c.max ? v.toFixed(2) : Math.round(v) + " %"}));
  } else s.append(sv("text", {x: pw / 2, y: H / 2, class: "sm-tick", "text-anchor": "middle", text: "no reading"}));
  s.append(sv("text", {x: 0, y: H - 2, class: "sm-tick", text: "−" + win.min + "m"}), sv("text", {x: pw, y: H - 2, class: "sm-tick", "text-anchor": "end", text: "now"}));
  if (c.max) s.append(sv("text", {x: pw + 6, y: y(max) + 3, class: "sm-tick", text: String(max)}));
  const cross = sv("line", {x1: 0, x2: 0, y1: PT, y2: PT + ph, class: "sm-cross", visibility: "hidden"});
  s.append(cross);
  const fig = el("figure", null, el("figcaption", {text: c.cap, title: c.cap}), s);
  return {
    fig,
    cross: (t) => { if (t == null) cross.setAttribute("visibility", "hidden"); else { cross.setAttribute("x1", x(t)); cross.setAttribute("x2", x(t)); cross.setAttribute("visibility", "visible"); } },
    bind: (sync) => {
      s.addEventListener("pointermove", (e) => {
        const b = s.getBoundingClientRect(), px = (e.clientX - b.left) * W / b.width;
        const t = Math.max(win.start, Math.min(T - 1, Math.round(win.start + px / pw * win.min - 0.5)));
        sync(t, e);
      });
      s.addEventListener("pointerleave", () => sync(null));
      s.addEventListener("focus", () => { const b = s.getBoundingClientRect(); sync(T - 1, {clientX: b.right, clientY: b.top}); });
      s.addEventListener("blur", () => sync(null));
    },
  };
}

function rawSample(nd) {
  const o = nd.last;
  if (!o || !Object.keys(o).length) return "(no sample read yet)";
  const line = (k) => (k === "gpus" && Array.isArray(o[k]) && o[k].length
    ? '  "gpus": [\n' + o[k].map((g) => "    " + JSON.stringify(g)).join(",\n") + "\n  ]"
    : "  " + JSON.stringify(k) + ": " + JSON.stringify(o[k]));
  return "{\n" + Object.keys(o).sort().map(line).join(",\n") + "\n}";
}
