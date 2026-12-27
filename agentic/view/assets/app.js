/* app.js: what the other three files share (the DOM, the words, the state in the URL), and the start of the page. It is
   the last file. Every text goes into the page by textContent: nothing here reads a string as HTML. */

const DATA = JSON.parse(document.getElementById("view-data").textContent);

/* ---------- the DOM ---------- */
function own(o, k) { return Object.prototype.hasOwnProperty.call(o, k); }
function put(e, attrs, kids) {
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v == null || v === false) continue;
    if (k.startsWith("on")) e.addEventListener(k.slice(2), v);
    else e.setAttribute(k, v === true ? "" : v);
  }
  for (const k of kids.flat(4)) if (k != null && k !== false) e.append(k instanceof Node ? k : String(k));
  return e;
}
function el(tag, attrs, ...kids) { return put(document.createElement(tag), attrs, kids); }
function sv(tag, attrs, ...kids) { return put(document.createElementNS("http://www.w3.org/2000/svg", tag), attrs, kids); }

/* The four status icons. An icon always stands beside its words. */
function icon(kind) {
  const line = {fill: "none", "stroke-width": 2, "stroke-linecap": "round", "stroke-linejoin": "round"};
  const parts = {
    ok: [sv("path", {d: "M3.5 8.5l3 3 6-7", stroke: "var(--text-secondary)", ...line})],
    failed: [sv("circle", {cx: 8, cy: 8, r: 7, fill: "var(--failure)"}), sv("path", {d: "M5.5 5.5l5 5m0-5l-5 5", stroke: "#fff", ...line})],
    risk: [sv("path", {d: "M8 1.8L15 14.2H1z", fill: "var(--risk)"}), sv("path", {d: "M8 6.5v3.4M8 12v.1", stroke: "#0b0b0b", ...line})],
    none: [sv("circle", {cx: 8, cy: 8, r: 5.5, stroke: "var(--control)", ...line})],
  }[kind];
  return sv("svg", {class: "ico", viewBox: "0 0 16 16", "aria-hidden": "true"}, parts);
}
function chip(kind, words, title) { return el("span", {class: "chip", title}, icon(kind), words); }

/* ---------- the words ---------- */
const VERDICTS = {"OK": ["ok", "Passed"], "FAILED": ["failed", "Failed"], "INFRA": ["risk", "Infrastructure"], "SETUP FAILED": ["risk", "Setup failed"],
  "RATE_LIMITED": ["risk", "Rate limited"], "INTERRUPTED": ["risk", "Interrupted"], "NOT RECORDED": ["none", "Not recorded"]};
function verdict(v) { return own(VERDICTS, v) ? VERDICTS[v] : ["none", String(v)]; }
const NONE = "—";
function broken(s) { return String(s).replace(/\\n/g, "\n"); }   // a check quotes an answer with its line breaks written out
function plural(n, one, many) { return n.toLocaleString() + " " + (n === 1 ? one : many || one + "s"); }
function two(n) { return String(n).padStart(2, "0"); }
/* A moment of the run: 1:07 is a minute and seven seconds after it began. */
function clock(t) {
  const s = Math.max(0, Math.round(t)), h = Math.floor(s / 3600), m = Math.floor(s / 60) % 60;
  return (h ? h + ":" + two(m) : m) + ":" + two(s % 60);
}
function span(s) {
  if (s < 10) return (s < 0.05 ? "0" : s.toFixed(1)) + " s";
  if (s < 59.5) return Math.round(s) + " s";
  const m = Math.round(s / 60);
  if (s < 600) return Math.floor(Math.round(s) / 60) + " min" + (Math.round(s) % 60 ? " " + Math.round(s) % 60 + " s" : "");
  return m < 60 ? m + " min" : Math.floor(m / 60) + " h " + m % 60 + " min";
}
function when(epoch, second) {
  return epoch == null ? NONE : new Date(epoch * 1000).toLocaleString([], {day: "numeric", month: "short", hour: "2-digit", minute: "2-digit", second, hourCycle: "h23"});
}
function ago(epoch) {
  const h = (Date.now() / 1000 - epoch) / 3600;
  return h < 1 ? "within the hour" : h < 48 ? Math.round(h) + " h ago" : Math.round(h / 24) + " days ago";
}
/* What a run spent, as its answers state it: [amount, unit], the unit with what it billed in others. One that used no
   compute spent none, stated or not. */
function spend(r) {
  if (r.compute.state === "none" && !(r.spend && r.spend.amount)) return ["none", null];
  if (!r.spend) return ["not stated", null];
  const n = (x) => Number(x.toPrecision(3)), other = Object.entries(r.spend.other).map(([unit, x]) => n(x) + " " + unit);
  return [(r.spend.at_most ? "at most " : r.spend.at_least ? "at least " : "") + n(r.spend.amount), [r.spend.unit, ...other].join(" and ")];
}
function place(r) { return (r.target && r.facility && r.target.startsWith(r.facility) ? r.target : r.facility) || NONE; }   // "fake · site" says both
function model(r) { return r.model && r.model !== r.operator ? r.model.split("/").pop() : null; }

/* ---------- the state: all of it in the URL, so what is on the screen is a link ---------- */
const FACETS = [["facility", "Facility"], ["target", "Target"], ["route", "Route"], ["operator", "Operator"], ["model", "Model"],
  ["scenario", "Scenario"], ["verdict", "Verdict"]];
const DEFAULTS = {run: "", step: "", t0: "", t1: "", waits: "", side: "", tl: "", sort: ""};
for (const [k] of FACETS) DEFAULTS[k] = "";
const S = {};
function readHash() {
  const p = new URLSearchParams(location.hash.slice(1));
  for (const k of Object.keys(DEFAULTS)) S[k] = p.get(k) || "";
}
function hash(patch) {
  const p = new URLSearchParams();
  for (const [k, v] of Object.entries({...S, ...patch})) if (v) p.set(k, v);
  return "#" + p;
}
/* `go` is another page of this one (Back returns from it); `keep` changes how this one is shown. */
function go(patch) { history.pushState(null, "", hash(patch)); readHash(); show(); }
function keep(patch) { Object.assign(S, patch); history.replaceState(null, "", hash({})); }

/* ---------- the theme ---------- */
const THEMES = ["auto", "light", "dark"];
function theme() { return document.documentElement.getAttribute("data-theme") || "auto"; }
function setTheme(t) {
  if (t === "auto") document.documentElement.removeAttribute("data-theme");
  else document.documentElement.setAttribute("data-theme", t);
  try { localStorage.setItem("agentic-view-theme", t); } catch (e) { /* a file:// page may be refused storage */ }
}
function themeButton() {
  const b = el("button", {class: "btn", type: "button", onclick: () => { setTheme(THEMES[(THEMES.indexOf(theme()) + 1) % 3]); b.textContent = "Theme: " + theme(); }},
    "Theme: " + theme());
  return b;
}

/* ---------- the tooltip ---------- */
const TIP = el("div", {id: "tip", hidden: true});
function tip(e, title, lines) {
  if (!title) { TIP.hidden = true; return; }
  TIP.replaceChildren(el("b", null, title), ...lines.filter(Boolean).map((x) => el("span", null, x)));
  TIP.hidden = false;
  const w = TIP.offsetWidth, h = TIP.offsetHeight;
  TIP.style.left = Math.max(4, e.clientX + 14 + w > innerWidth ? e.clientX - w - 10 : e.clientX + 14) + "px";
  TIP.style.top = Math.max(4, e.clientY + 18 + h > innerHeight ? e.clientY - h - 10 : e.clientY + 18) + "px";
}

/* ---------- a run's page ---------- */
let OPEN_RUN = null;   // {run, timeline, story}: what the two panes say to each other goes through here

/* One step picked, in either pane: both show it, and the other scrolls to it. */
function pick(step, from) {
  keep({step});
  OPEN_RUN.timeline.pick(step);
  OPEN_RUN.story.pick(step, from !== "story");
  markPicked(step);
}
/* The pointer is over a step in one pane: the other shows where that is. */
function hover(step, from) {
  if (from !== "timeline") OPEN_RUN.timeline.hover(step);
  if (from !== "story") OPEN_RUN.story.hover(step);
}
/* The stretch of time both panes show; null, null for all of it. */
function zoom(t0, t1) {
  keep({t0: t0 == null ? "" : t0.toFixed(1), t1: t1 == null ? "" : t1.toFixed(1)});
  OPEN_RUN.timeline.draw();
  OPEN_RUN.story.zoom();
}
function zoomed() {
  const a = parseFloat(S.t0), b = parseFloat(S.t1);
  return a >= 0 && b > a ? [a, b] : null;
}

function facts(r) {
  const cells = [["Where", [place(r), r.route && r.route + " route"].filter(Boolean).join(", ")],
    ["Operator", [r.operator, model(r), r.persona].filter(Boolean).join(" · ")], ["Took", r.wall == null ? "not timed" : span(r.wall)],
    ["Compute", [worrying(r) ? [icon("risk"), " "] : null, r.compute.label]],
    ["Spend", spend(r).filter(Boolean).join(" ") + (r.spend && r.spend.at_most ? ", counted to its latest end" : "")]];
  const passed = r.checks.filter((c) => c.tier === "passed").length;
  return el("dl", {class: "facts"}, cells.map(([k, v]) => el("div", null, el("dt", null, k), el("dd", null, v || NONE))),
    el("div", null, passed ? el("button", {class: "linkbtn", type: "button", onclick: () => OPEN_RUN.story.passed()}, plural(passed, "check") + " passed")
      : el("span", {class: "muted"}, r.checks.length ? "No check passed" : "No check recorded")));
}
/* The failures, before anything else: each names the step it is about, and goes there. One gives its reason at once; of
   several the reasons are a list to open. */
function failures(r) {
  const failed = r.checks.filter((c) => c.tier === "failed"), flagged = r.checks.filter((c) => c.tier === "flagged"), all = [...failed, ...flagged];
  if (!all.length && !r.why) return null;
  const stepOf = (c) => (c.calls.length ? "c" + c.calls[0] : "end");
  const jump = (c) => el("button", {class: "btn check", type: "button", title: c.detail, "data-step": stepOf(c), "aria-pressed": "false", onclick: () => pick(stepOf(c))},
    chip(c.tier === "failed" ? "failed" : "risk", c.name), el("span", {class: "to"}, c.calls.length ? "call " + c.calls[0] : "whole run"));
  const label = (n, words) => (n ? el("span", {class: "lab"}, plural(n, "check") + words) : null), stated = r.why ? [icon("risk"), el("span", {class: "why", title: r.why}, r.why)] : null;
  const box = el("div", {class: "verdicts"}), toggle = (open) => el("button", {class: "linkbtn", type: "button", "aria-expanded": String(open), onclick: () => fill(!open)}, open ? "Hide the reasons" : "Show the reasons");
  const fill = (open) => {
    box.classList.toggle("open", open);
    box.replaceChildren(...put(document.createElement("div"), null, open ? [stated, label(failed.length, " failed" + (flagged.length ? ", " + flagged.length + " flagged and not counted" : "")) || label(flagged.length, " flagged, not counted"), toggle(true),
      el("ul", {class: "reasons"}, all.map((c) => el("li", null, jump(c), el("span", null, broken(c.detail)))))]
      : [stated, label(failed.length, " failed:"), failed.map(jump), label(flagged.length, " flagged, not counted:"), flagged.map(jump),
        all.length === 1 ? el("span", {class: "why", title: all[0].detail}, broken(all[0].detail)) : all.length ? toggle(false) : null]).childNodes);
    markPicked(S.step);
  };
  fill(false);
  return box;
}
function markPicked(step) { for (const b of document.querySelectorAll(".verdicts .check")) b.setAttribute("aria-pressed", String(b.dataset.step === step)); }

/* The bar between the panes: dragged, or moved with the arrow keys. How far it was moved is kept in this page only. */
let part = {top: "", side: ""};
function splitter(work) {
  const apply = () => { const v = part[S.side ? "side" : "top"]; if (v) work.style.setProperty("--part", v); else work.style.removeProperty("--part"); };
  const move = (px) => {
    const box = work.getBoundingClientRect(), all = S.side ? box.width : box.height;
    part[S.side ? "side" : "top"] = Math.min(Math.max(px, all * 0.15), all * (S.side ? 0.8 : 0.62)) + "px";
    apply();
  };
  const at = () => { const p = work.firstElementChild.getBoundingClientRect(); return S.side ? p.width : p.height; };
  const bar = el("div", {class: "split", role: "separator", tabindex: 0, "aria-label": "Resize the timeline", "aria-orientation": S.side ? "vertical" : "horizontal",
    onpointerdown: (e) => { bar.setPointerCapture(e.pointerId); e.preventDefault(); },
    onpointermove: (e) => { if (bar.hasPointerCapture(e.pointerId)) { const b = work.getBoundingClientRect(); move(S.side ? e.clientX - b.left : e.clientY - b.top); } },
    ondblclick: () => { part[S.side ? "side" : "top"] = ""; apply(); },
    onkeydown: (e) => {
      const step = {ArrowUp: -24, ArrowLeft: -24, ArrowDown: 24, ArrowRight: 24}[e.key];
      if (step) { move(at() + step); e.preventDefault(); }
    }});
  apply();
  return bar;
}

function runPage(r) {
  const [kind, words] = verdict(r.verdict);
  const flat = !r.timed || (r.compute.state === "none" && S.tl !== "1");   // nothing to draw, or nothing worth the room until asked for
  const side = S.side && !flat;
  const work = el("div", {class: "work" + (flat ? " flat" : side ? " side" : "")});
  OPEN_RUN = {run: r, timeline: flat ? {node: banner(r), pick() {}, hover() {}, draw() {}} : timeline(r), story: story(r)};
  work.append(OPEN_RUN.timeline.node, ...(flat ? [] : [splitter(work)]), OPEN_RUN.story.node);
  document.body.className = "viz-root on-run";
  document.body.replaceChildren(el("header", {class: "top"},
    el("a", {class: "btn", href: hash({run: "", step: "", t0: "", t1: "", tl: ""}), style: "color:inherit;text-decoration:none"}, "‹ All runs"),
    el("h1", {title: r.what}, r.scenario), chip(kind, words), el("span", {class: "meta"}, r.id + " · began " + when(r.at)),
    el("div", {class: "right"},
      flat ? null : el("button", {class: "btn", type: "button", "aria-pressed": String(!!S.side), onclick: () => { keep({side: S.side ? "" : "1"}); show(); }}, "Side by side"),
      themeButton())), el("main", {class: "runpage"}, facts(r), failures(r), work), TIP);
  OPEN_RUN.timeline.draw();
  OPEN_RUN.story.zoom();
  if (S.step) pick(S.step);
}

/* ---------- the start ---------- */
function show() {
  TIP.hidden = true;
  const r = DATA.runs.find((x) => x.id === S.run);
  document.title = (r ? r.scenario + " · " : "") + "hpc-bridge test runs";
  if (r) runPage(r);
  else { OPEN_RUN = null; document.body.className = "viz-root"; document.body.replaceChildren(...overview(), TIP); }
}
try { setTheme(THEMES.find((t) => t === localStorage.getItem("agentic-view-theme")) || "auto"); } catch (e) { /* as above */ }
readHash();
if (DATA.asked && DATA.runs.length === 1 && !S.run && !location.hash) keep({run: DATA.runs[0].id});   // one run asked for: its page
addEventListener("popstate", () => { readHash(); show(); });
show();
