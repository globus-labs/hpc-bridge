/* job.js — a job's page (a block's or a campaign's too), opened from its row: one plain sentence first (where, its
   nodes and how many report, its state and since when, its rate), then what is worth knowing (ended but not
   confirmed, last read long ago, nodes not sampled, a flag), a swarm's job its nodes one per row (host, worker, state,
   CPU and memory now, flag), then ONE chart on one time axis: a row per node, a cell per minute (the min / median / max
   line above it only where two nodes or more report), a row per node not sampled; a legend of what is on screen only;
   a node's own charts when its row is clicked; and the ids behind a disclosure. */

const METRIC = {
  gpu: () => ["GPU", "GPU utilisation, %"],
  cpu: (h) => (h.cpuNode ? ["Node CPU", "Node CPU, % of the node (the job's own cgroup could not be read)"] : ["CPU", "CPU, % of the job's CPUs"]),
  mem: (h) => (h.memNode ? ["Node memory", "Node memory, % used (the job's own cgroup could not be read)"]
    : h.nodes.some((nd) => nd.memSrc === "job" && nd.memLimit == null) ? ["Memory", "Memory, % of the node's memory (no limit set)"]
      : ["Memory", "Memory, % of the job's limit"]),
};
const NOT_SAMPLED_ROWS = 24;   // past this many, the rest are one row

/* The metric the URL hash names, if it is one this page has for this job (never a prototype's key), else its own. */
function metricOf(m, h) { return own(METRIC, m) && (m !== "gpu" || h.g) ? m : h.metric; }

function renderDrawer() {
  if (!drawerEl) return;
  const h = S.h ? DATA.holders.find((x) => x.id === S.h) : null;
  if (!h) { drawerEl.classList.remove("open"); scrimEl.classList.remove("open"); drawerEl.replaceChildren(); return; }
  const keep = drawerEl.querySelector(".dr-b");
  const st = keep ? keep.scrollTop : 0;
  drawerEl.classList.add("open"); scrimEl.classList.add("open");
  const win = windowOf(S.w);
  const s = holderSummary(h, win);
  const metric = metricOf(S.m, h);
  const sel = S.n !== "" ? h.nodes[Number(S.n)] : null;

  const head = el("div", {class: "dr-h"},
    el("a", {class: "back", tabindex: 0, text: "‹ All jobs", onclick: () => setState({h: "", n: "", m: ""}, "drawer"),
      onkeydown: (e) => { if (e.key === "Enter") setState({h: "", n: "", m: ""}, "drawer"); }}),
    el("button", {class: "btn x", type: "button", text: "Close", onclick: () => setState({h: "", n: "", m: ""}, "drawer")}));
  const body = el("div", {class: "dr-b"});
  body.append(el("h2", {class: "lead", text: leadSentence(h)}));
  const notes = jobNotes(h, s);
  if (notes.children.length) body.append(notes);
  if (h.swarm && h.phase !== "queued" && h.swarm.nodes.length) body.append(swarmTable(h));

  let chartBox = null;
  if (h.nodes.length) {   // (none heard: its note says so — a chart of empty rows would say nothing more)
    const metrics = (h.g ? ["gpu", "cpu", "mem"] : ["cpu", "mem"]).map((m) => [m, METRIC[m](h)[0]]);
    body.append(el("div", {class: "ctl"},
      seg("Show", metric, metrics, (v) => setState({m: v}, "drawer")),
      el("span", {class: "muted", text: METRIC[metric](h)[1] + (win.bucket > 1 ? " · one cell = " + win.bucket + " min" : " · one cell a minute")})));
    chartBox = el("div", {class: "chartbox"});
    body.append(chartBox);
  }
  if (sel) body.append(nodeDetail(sel, win));
  if (h.services.length) body.append(servicesTable(h));
  body.append(idsDetails(h));
  drawerEl.replaceChildren(head, body);
  if (chartBox) {   // the chart needs the laid-out width
    const got = nodeChart(h, metric, win, Math.max(560, chartBox.clientWidth || body.clientWidth - 32), sel);
    chartBox.append(got.chart, legend(got.legend, metric === "gpu" ? "GPU utilisation" : METRIC[metric](h)[0]));
  }
  body.scrollTop = st;
  const selKey = sel ? sel.key : "";
  if (sel && drawerEl._sel !== selKey) {      // a node newly picked: bring its charts into view
    const nd = body.querySelector(".nodedetail");
    if (nd) body.scrollTop = Math.max(0, nd.offsetTop - 8);
  }
  drawerEl._sel = selKey;
}

/* "Polaris · debug-scaling · 5 nodes, 1 reporting · running since 12:34 CST · 5 node-hours an hour"; a swarm's:
   "Aurora · capacity · swarm swm-… · 4 nodes, 3 reporting · …", or "… · queued: 4 nodes requested, submitted 12:00". */
function leadSentence(h) {
  const on = h.nodes.filter((nd) => nd.current && reportsNow(nd)).length;
  const heard = h.nodes.filter((nd) => nd.current).length;
  const queuedSwarm = h.swarm && h.phase === "queued";   // its phase says the nodes it asked
  const nodes = queuedSwarm ? null
    : !h.live ? (heard && h.held > 1 ? h.held + " nodes, " + heard + " sampled" : plural(h.held || h.n || 1, "node"))
    : h.held === 1 ? nodesWords(h, on)
    : h.held + " nodes, " + (on === h.held ? "all reporting" : on ? on + " reporting" : "none reporting");
  const tz = TZ ? " " + TZ : "";
  let state;
  if (h.phase === "unread") state = "never read";
  else if (h.phase === "unconfirmed") state = "ended, not confirmed";
  else if (h.phase === "ended") state = phaseWords(h) + (h.nodes.length ? " " + clock(Math.max(...h.nodes.map((nd) => nd.t1))) + tz : "");
  else if (h.phase === "queued") state = phaseWords(h) + (h.since != null ? ", " + sinceWords(h) + tz : "");
  else state = h.since != null ? sinceWords(h) + tz : h.phase;
  return [placeWords(h) + (h.swarm ? " " + h.swarm.id : ""), nodes, state, rateWords(h, true)].filter(Boolean).join(" · ");
}

/* What is worth knowing beyond the sentence, each one line: ended but not confirmed; last read long ago; nodes not
   sampled; and each flag now. */
function jobNotes(h, s) {
  const ul = el("ul", {class: "sentences"});
  const li = (ic, ...kids) => ul.append(el("li", null, ic, el("span", null, ...kids)));
  const read = h.lastRead == null ? null : when(h.lastRead) + (TZ ? " " + TZ : "") + " (" + agoSec(h.lastRead) + ")";
  if (h.phase === "unread") {
    li(null, el("b", {text: "Never read. "}),
      `hpc-bridge has not read this job since it was ${h.adopted ? "adopted" : "submitted"}${h.since != null ? " " + agoSec(h.since) + " (" + when(h.since) + (TZ ? " " + TZ : "") + ")" : ""}: `
      + "whether it runs, and what it bills, is unknown. It is in no figure of now.");
  } else if (h.phase === "unconfirmed") {
    li(null, el("b", {text: "Ended, not confirmed. "}), h.unlisted
      ? `The scheduler lists it neither queued nor running, and its accounting does not say how it ended${read ? `; it was ${h.seenBy === "adoption" ? "seen running when it was adopted" : "last read running"} ${read}` : ""}. It is in no figure of now.`
      : `It was ${h.seenBy === "adoption" ? "seen running when it was adopted" : "last read running"} ${read || "when it was submitted"}, and its ${h.walltime ? span(h.walltime) + " " : ""}walltime has run out since. `
      + "The scheduler has not listed it since; it is in no figure of now."
      + (h.mayRerun ? ` It may have re-run (${h.adopted ? "an adopted job" : "its script did not ask the scheduler not to rerun it"}): not confirmed.` : ""));
  } else if (h.sampledPastBound || h.sampledNeverRead) {   // a fresh sample beat the page's guess: say what was seen
    const last = Math.max(-1, ...h.nodes.map((nd) => nd.now.lastP));
    const when_ = last < 0 ? "lately" : ago(T - 1 - last);
    li(null, el("b", {text: "Seen running by its steward. "}),
      (h.sampledPastBound ? `Its walltime had run out by the last reading (${read || "unknown"}), yet its steward sampled ${when_}`
        : `The scheduler has never been read for it, yet its steward sampled ${when_}`)
      + ": it runs, so it is counted as running and billing until the scheduler says otherwise.");
  } else if (h.live && staleWords(h)) {
    li(null, el("b", {text: (h.seenBy === "adoption" ? "Seen running when it was adopted " : "Last read ") + (read || "never") + ". "}),
      "hpc-bridge reads the scheduler while a session runs; what it says here is as of then.");
  }
  if (h.swarm && h.phase === "queued") {   // a swarm's job waiting: what it asked, and what it holds meanwhile
    li(null, el("b", {text: "Queued: " + plural(h.swarm.requested || h.held || 1, "node") + " requested. "}),
      "Its job waits for the scheduler: nothing bills yet, and its nodes are not sampled until it runs."
      + (h.capHeld > 0 ? ` Held against your caps meanwhile: ${fmt(h.capHeld)} ${unitOf(h.capHeld, h.unit)}, its worst case.` : ""));
  }
  if (NOT_NOW.includes(h.phase) && h.capHeld > 0) {   // the page's "ended" and the meter's hold, both, plainly
    li(null, el("b", {text: "Still held against your caps: " + fmt(h.capHeld) + " " + unitOf(h.capHeld, h.unit)}),
      ", until the scheduler confirms how it ended. " + clearWords([h.fac]));
  }
  if (h.notSampled) {
    const all = h.notSampled >= h.held, verb = h.live ? (h.notSampled === 1 && !all ? "is" : "are") : (h.notSampled === 1 && !all ? "was" : "were");
    const subj = all ? (h.held === 1 ? "Its node " + (h.live ? "is" : "was") : "Its " + h.held + " nodes " + verb)
      : h.notSampled + " of its " + h.held + " nodes " + verb;
    li(el("span", {class: "sw nosample"}), el("b", {text: subj + " not sampled"}),
      (h.notSampledWhy ? ": " + h.notSampledWhy : "") + ". Not sampled is not idle: nothing is known of " + (h.notSampled === 1 ? "it." : "them."));
  }
  // "Its sampled node has" / "2 of its 5 sampled nodes have"
  const some = (k) => (s.n === 1 ? "Its sampled node has" : `${k} of its ${s.n} sampled nodes ${k === 1 ? "has" : "have"}`);
  if (s.wasteNow.length) {
    const k = s.flagKeys.includes("gpu") ? "gpu" : "cpu";
    li(icon("waste"), el("b", {text: FLAGDEF[k].label + ": "}),
      `${some(s.wasteNow.length)} ${k === "gpu" ? "had every GPU under " + GPU_IDLE + " %" : "used under " + CPU_IDLE + " % of its CPUs"} since ${clock(s.wasteSince)} (${span((T - 1 - s.wasteSince) * 60)}), while billed: ${fmt(s.wasteRate)} ${unitOf(s.wasteRate, h.wunit)} an hour.`);
  }
  for (const o of s.ooms) {
    li(icon("failure"), el("b", {text: "OOM kill: "}), `on ${o.nd.host}, ${ago(T - 1 - o.at)} (${clock(o.at)}): its job's memory limit killed a process.`);
  }
  if (s.memNear.length) {   // in the window: the overview's "Memory peak" is its highest there
    // (a node whose cgroup was unread is judged on the node's memory: said so)
    const of = s.memNear.every((nd) => nd.memSrc === "job") ? "of its limit" : "of its limit (of the node's memory, where its cgroup was unread)";
    li(icon("risk"), el("b", {text: "Memory near its limit: "}),
      `${some(s.memNear.length)} reached 90 % or more ${of} in the last ${s.win.label.replace(" (all)", "")} (highest ${s.memMax} %, first at ${clock(s.memSince)}).`);
  }
  if (s.silent.length) {   // since its last sample, or, never heard, since it began
    const since = Math.max(s.silentSince - 1, Math.min(...s.silent.map((nd) => nd.t0)));
    li(icon("unknown"), el("b", {text: "No report: "}),
      `${some(s.silent.length)} sent nothing since ${clock(since)}. Unknown, not idle: it still bills.`);
  }
  return ul;
}

/* ---------- services ---------- */
/* what programs on its nodes advertise now: their names, so text only (`el` sets textContent) */
function servicesTable(h) {
  const tb = el("tbody");
  for (const s of h.services) {
    const at = (String(s.host).includes(":") ? "[" + s.host + "]" : s.host || "?") + ":" + s.port;
    const is = [s.ready ? "ready" : "not ready", s.listening === false ? "nothing listens there" : "",
      s.loopback_only ? "on its own node only" : "", s.stale ? "not heard lately: may be gone" : ""];
    tb.append(el("tr", null, el("td", {text: s.name}), el("td", {class: "num", text: at}), el("td", {text: s.protocol}),
      el("td", {text: s.node || "–"}), el("td", {text: is.filter(Boolean).join(", ")})));
  }
  if (h.servicesTotal > h.services.length) {
    const all = `status(detail="services"${h.kind === "block" ? "" : `, id="${h.ref}"`})`;
    tb.append(el("tr", null, el("td", {class: "muted", colspan: 5,
      text: `${h.services.length} of ${h.servicesTotal} services shown: ${all} lists them all`})));
  }
  return el("table", {class: "t services", "aria-label": "Services its nodes advertise"},
    el("thead", null, el("tr", null, ...["Service", "Address", "Protocol", "Node", "State"].map((t) => el("th", {text: t})))),
    tb);
}

/* ---------- a swarm's nodes ---------- */
/* A swarm's job, node by node (every node of its job, sampled or not): its host, the worker holding it (the swarm's
   assignment) and its state (held · free · busy …), its CPU and memory now, its GPUs now where it has some sampled
   ("?" where unknown), and its flag now. A sampled node's row opens its own charts; one not sampled says so — unknown,
   never idle. */
function swarmTable(h) {
  const th = (t, cls) => el("th", {class: cls || null, text: t});
  const tb = el("tbody");
  const now = (nd, m) => {
    const v = nodeNowValue(nd, m);
    return v === -1 ? "–" : v === NA ? (m === "gpu" ? "?" : gapNow(nd, m)) : Math.round(v) + " %";
  };
  for (const n of h.swarm.nodes) {
    const nd = h.nodes.find((x) => x.idx === n.idx && x.current) || null;
    const f = nd ? nodeFlagNow(nd) : null;
    const gpu = !nd ? null : nd.g ? now(nd, "gpu") : unreadNow(nd, B_GUNK) ? "?" : "–";
    const cells = [el("td", {class: "num", text: String(n.idx)}), el("td", {text: n.host || "–"}),
      el("td", {text: n.worker || "–"}), el("td", {text: n.state || "–"})];
    if (nd) {
      cells.push(el("td", {class: "r num", text: now(nd, "cpu")}), el("td", {class: "r num", text: now(nd, "mem")}),
        el("td", {class: "r num", text: gpu}), el("td", {class: "flag"}, f ? chip(f) : ""));
    } else {
      cells.push(el("td", {class: "muted", colspan: 4}, el("span", {class: "sw nosample"}), " not sampled: unknown, not idle"));
    }
    tb.append(el("tr", nd ? {class: "click", tabindex: 0, "data-node": String(nd.i),
      onclick: () => setState({n: String(nd.i)}, "drawer"), onkeydown: (e) => { if (e.key === "Enter") setState({n: String(nd.i)}, "drawer"); }}
      : {class: "nosample-node"}, ...cells));
  }
  return el("table", {class: "t swarmnodes", "aria-label": "Swarm " + h.swarm.id + ": its nodes"},
    el("thead", null, el("tr", null, th("Node", "num"), th("Host"), th("Worker"), th("State"), th("CPU now", "r"),
      th("Memory now", "r"), th("GPU now", "r"), th("Flag"))), tb);
}

/* ---------- the one chart ---------- */
/* A row per node heard (flagged first), a cell per bucket of the window; a row per node not sampled; the min / median /
   max line above only where two nodes or more have values in the window; one time axis below. Returns the chart and
   the legend's items (what it drew). */
function nodeChart(h, metric, win, W, sel) {
  const LW = 168, VW = 96, TL = Math.max(240, Math.floor(W - LW - VW));
  const bw = TL / win.nb;
  const nodes = sortNodes(h.nodes, win);
  const shownNs = Math.min(h.notSampled, NOT_SAMPLED_ROWS);   // (kept once it ended, as while it ran)
  const n = nodes.length + shownNs + (h.notSampled > NOT_SAMPLED_ROWS ? 1 : 0);
  const rh = n <= 8 ? 20 : n <= 24 ? 14 : n <= 64 ? 8 : 5;
  const seen = new Set();
  const box = el("div", {class: "chart", role: "group", "aria-label": METRIC[metric](h)[1] + " over the last " + win.label,
                         style: `--lw:${LW}px;--tl:${TL}px;--vw:${VW}px;--rh:${rh}px`});
  const xh = el("div", {class: "xhair"});
  const showX = (k) => { if (k == null) { xh.style.display = "none"; return; } xh.style.display = "block"; xh.style.left = (LW + (k + 0.5) * bw) + "px"; };
  const pickK = (e, cv) => { const r = cv.getBoundingClientRect(); return Math.min(win.nb - 1, Math.max(0, Math.floor((e.clientX - r.left) / r.width * win.nb))); };
  const whenK = (k) => { const bk = win.buckets[k]; return (win.bucket === 1 ? clock(bk.a) : clock(bk.a) + "–" + clock(bk.b - 1)) + " (" + relMin(bk.b - 1) + ")"; };

  const cells = nodes.map((nd) => win.buckets.map((bk) => nodeBucket(nd, metric, bk)));
  const valued = cells.filter((row) => row.some((c) => c.v >= 0 && c.v !== NA)).length;
  if (valued >= 2) {   // the line across the nodes: only where there is more than one
    const hb = holderBuckets(h, metric, win), EH = 64;
    const cv = el("canvas", {class: "envcv", role: "img", "aria-label": "median, lowest and highest of the nodes"});
    const ctx = sizeCanvas(cv, TL, EH);
    const y = (v) => 3 + (EH - 6) * (1 - v / 100);
    for (const g of [0, 50, 100]) { ctx.fillStyle = g === 0 ? C.axis : C.grid; ctx.fillRect(0, Math.round(y(g)), TL, 1); }
    let run = [];
    const flush = () => {
      if (run.length > 1) {
        ctx.beginPath(); run.forEach((p, i) => (i ? ctx.lineTo(p.x, y(p.max)) : ctx.moveTo(p.x, y(p.max))));
        for (let i = run.length - 1; i >= 0; i--) ctx.lineTo(run[i].x, y(run[i].min));
        ctx.closePath(); ctx.globalAlpha = 0.14; ctx.fillStyle = C.series; ctx.fill(); ctx.globalAlpha = 1;
        ctx.beginPath(); run.forEach((p, i) => (i ? ctx.lineTo(p.x, y(p.med)) : ctx.moveTo(p.x, y(p.med))));
        ctx.lineWidth = 2; ctx.strokeStyle = C.series; ctx.lineJoin = "round"; ctx.stroke();
      }
      run = [];
    };
    hb.forEach((b, k) => { if (b.med == null) { flush(); return; } run.push({x: (k + 0.5) * bw, min: b.min, med: b.med, max: b.max}); });
    flush();
    const last = [...hb].reverse().find((b) => b.med != null);
    cv.addEventListener("pointermove", (e) => {
      const k = pickK(e, cv), b = hb[k]; showX(k);
      showTip(e.clientX, e.clientY, [tV(b.med == null ? gapWords(metric, b) : "median " + Math.round(b.med) + " %"), tS(whenK(k)),
        b.med == null ? null : tS("lowest " + Math.round(b.min) + " % · highest " + Math.round(b.max) + " % of " + plural(b.held, "node"))]);
    });
    cv.addEventListener("pointerleave", () => { showX(null); hideTip(); });
    box.append(el("div", {class: "crow env"}, el("div", {class: "clab muted"}, el("span", {text: "100 %"}), el("span", {text: "0"})),
      el("div", {class: "ctl-cv"}, cv), el("div", {class: "cval", text: last ? "median " + Math.round(last.med) + " %" : ""})));
    seen.add("band");
  }

  const small = rh < 12;
  nodes.forEach((nd, r) => {
    const row = cells[r];
    const cv = el("canvas", {role: "img", "aria-label": nd.host + ": " + METRIC[metric](h)[0] + " over the last " + win.label});
    const ctx = sizeCanvas(cv, TL, rh - (rh >= 8 ? 2 : 1));
    const H = rh - (rh >= 8 ? 2 : 1), g = bw >= 4 ? 1 : 0;
    row.forEach((c, k) => {
      const x = k * bw, w = bw - g + (g ? 0 : 0.4);
      if (c.v === -1) { seen.add("blank"); return; }
      if (c.due) { seen.add("due"); return; }
      if (c.v === NA) { ctx.fillStyle = hatch(ctx); ctx.fillRect(x, 0, w, H); seen.add(unreadGap(metric, c.fl) ? "unread" : "silent"); return; }
      ctx.fillStyle = rampColor(c.v); ctx.fillRect(x, 0, w, H); seen.add("ramp");
      const u = Math.max(2, Math.round(H * 0.3));
      if (c.fl & (B_WG | B_WC)) { ctx.fillStyle = C.waste; ctx.fillRect(x, H - u, w, u); seen.add("waste"); }
      else if (c.fl & B_MEM) { ctx.fillStyle = C.risk; ctx.fillRect(x, H - u, w, u); seen.add("risk"); }
    });
    row.forEach((c, k) => { if (c.fl & B_OOM) { glyph(ctx, "failure", (k + 0.5) * bw, H / 2, Math.max(3.5, Math.min(6, H / 2))); seen.add("oom"); } });
    const v = nodeNowValue(nd, metric), f = nodeFlagNow(nd);
    const now = nd.now.ended ? "ended " + clock(nd.t1) : v === NA ? gapNow(nd, metric) : v === -1 ? "–" : Math.round(v) + " %";
    const label = (nd.idx != null ? "node " + nd.idx + " · " : "") + nd.host + (nd.worker ? " · " + nd.worker : "")
      + (nd.current ? "" : " (earlier run)");
    const rowEl = el("div", {class: "crow nrow click" + (sel === nd ? " sel" : ""), tabindex: 0, "data-node": String(nd.i),
      onclick: () => setState({n: String(nd.i)}, "drawer"), onkeydown: (e) => { if (e.key === "Enter") setState({n: String(nd.i)}, "drawer"); }},
      el("div", {class: "clab" + (small ? " sr-lab" : ""), title: label}, f ? icon(FLAGDEF[f].icon, 11) : null, el("span", {text: label})),
      el("div", {class: "ctl-cv"}, cv),
      el("div", {class: "cval" + (small ? " sr-lab" : ""), text: now}));
    cv.addEventListener("pointermove", (e) => {
      const k = pickK(e, cv), c = row[k]; showX(k);
      showTip(e.clientX, e.clientY, [tV(c.v === NA ? gapWords(metric, c) : c.v === -1 ? "not held then" : Math.round(c.v) + " %"), tS(nd.host + " · " + whenK(k)),
        c.fl & (B_WG | B_WC) ? tF("waste", "idle while billed") : null, c.fl & B_OOM ? tF("failure", "OOM kill") : null,
        c.fl & B_MEM ? tF("risk", "memory ≥ 90 % of its limit") : null, c.v === NA && !c.due ? tF("unknown", (unreadGap(metric, c.fl) ? "" : "no sample: ") + "unknown, not idle") : null,
        tS("click: this node's own charts")]);
    });
    cv.addEventListener("pointerleave", () => { showX(null); hideTip(); });
    box.append(rowEl);
  });
  // the nodes it holds that no steward samples: a row each (never a value, never idle), then the rest as one — a
  // swarm's each by its index and host
  const unsampled = h.swarm ? h.swarm.nodes.filter((x) => !x.sampled) : [];
  for (let i = 0; i < shownNs; i++) {
    const sn = unsampled[i];
    box.append(el("div", {class: "crow nrow nosample-row"},
      el("div", {class: "clab muted" + (small ? " sr-lab" : ""), text: sn ? "node " + sn.idx + (sn.host ? " · " + sn.host : "") + ": not sampled" : "node not sampled"}),
      el("div", {class: "ctl-cv"}, el("div", {class: "nstrack", style: `height:${rh - (rh >= 8 ? 2 : 1)}px`})),
      el("div", {class: "cval muted" + (small ? " sr-lab" : ""), text: "–"})));
    seen.add("notSampled");
  }
  if (h.notSampled > NOT_SAMPLED_ROWS) {
    box.append(el("div", {class: "crow nrow nosample-row"},
      el("div", {class: "clab muted", text: "+ " + (h.notSampled - NOT_SAMPLED_ROWS) + " more not sampled"}),
      el("div", {class: "ctl-cv"}, el("div", {class: "nstrack", style: "height:6px"})), el("div", {class: "cval"})));
  }

  // one time axis, below
  const axis = el("canvas", {"aria-hidden": "true"});
  const actx = sizeCanvas(axis, TL, 20);
  const step = win.min <= 15 ? 5 : win.min <= 60 ? 10 : 30;
  actx.font = "11px system-ui,sans-serif"; actx.fillStyle = C.text2; actx.textBaseline = "middle";
  for (let m = win.min; m > 0; m -= step) {
    const x = (win.min - m) / win.min * TL;
    actx.fillRect(Math.round(x), 0, 1, 4);
    if (TL - x < 90) continue;
    actx.textAlign = m === win.min ? "left" : "center"; actx.fillText("−" + m + " min", m === win.min ? x + 2 : x, 13);
  }
  actx.textAlign = "right"; actx.fillText("now " + clock(T - 1) + (TZ ? " " + TZ : ""), TL, 13);
  box.append(el("div", {class: "crow axis"}, el("div"), el("div", {class: "ctl-cv"}, axis), el("div")));
  box.append(xh);
  return {chart: box, legend: ["ramp", "band", "waste", "risk", "oom", "silent", "unread", "notSampled", "blank", "due"].filter((k) => seen.has(k))};
}

/* ---------- a node's own charts (its row clicked) ---------- */
function nodeDetail(nd, win) {
  const h = nd.h, n = nd.now;
  const box = el("section", {class: "nodedetail"});
  const title = nd.idx != null ? swarmNodeWords({idx: nd.idx, host: nd.host, worker: nd.worker, state: nd.nodeState}) : nd.host;
  box.append(el("h3", null, title, el("span", {class: "muted", text: " · " + (n.lastP < 0 ? "no sample yet"
    : n.ended ? (nd.idx != null ? "its counterpart" : h.unheard ? "its node program" : "its steward") + " ended " + clock(nd.t1)
      : "last sample " + clock(n.lastP) + (n.silent ? " (" + ago(n.heardAgo) + ": unknown since)" : ""))}),
    el("a", {class: "back small", tabindex: 0, text: " close", onclick: () => setState({n: ""}, "drawer")})));
  box.append(el("div", {class: "kv"},
    el("span", null, el("b", {text: nd.ncpu == null ? "?" : String(nd.ncpu)}), nd.cpuSrc === "job" ? " CPUs (its job's)" : " CPUs (the node's)",
      unreadNow(nd, B_CUNK) ? ", their use could not be read" : ""),
    el("span", null, el("b", {text: gb(nd.memTotal) + " GB"}), " memory" + (nd.memSrc !== "job" ? ""
      : nd.memLimit == null ? ", job limit none set" : ", job limit " + gb(nd.memLimit) + " GB")),
    // (Intel's GPUs, read by xpu-smi, come with no memory size: their count alone)
    nd.g ? el("span", null, el("b", {text: nd.g + " GPUs"}), nd.gpuTotal == null ? "" : " × " + gb(nd.gpuTotal) + " GB")
      : el("span", {class: "muted", text: "no GPUs seen"}),
    nd.oomKills ? el("span", null, "OOM kills ", el("b", {text: String(nd.oomKills)})) : null));
  const own = ownNumbers(nd);
  if (own) box.append(own);
  // node-wide numbers (other users' work too, on a shared node) are sent only where the job's own cgroup cannot be
  // read: then its charts are the node's, said so
  const nodeWide = nd.cpuSrc !== "job" || nd.memSrc !== "job";
  const charts = [
    {short: nd.cpuSrc === "job" ? "CPU" : "Node CPU", cap: nd.cpuSrc === "job" ? `CPU · % of its job's ${nd.ncpu ?? "?"} CPUs` : "Node CPU · % of the node", get: (t) => nd.cpu[t]},
    ...(nodeWide ? [{short: "Load per CPU", cap: "Node load per CPU (load1 ÷ CPUs)", get: (t) => (isNaN(nd.load[t]) ? NA : nd.load[t] / nd.ncpu), max: 1.5}] : []),
    {short: nd.memSrc === "job" ? "Memory" : "Node memory",
     cap: nd.memSrc !== "job" ? "Node memory · % used" : nd.memLimit == null ? "Memory · % of the node's (its job sets no limit)"
       : `Memory · % of its job's ${gb(nd.memLimit)} GB limit`,
     get: (t) => nd.mem[t], lim: nd.memSrc === "job" && nd.memLimit == null ? null : MEM_NEAR},
  ];
  for (let k = 0; k < nd.g; k++) charts.push({short: `GPU ${k}`, cap: `GPU ${k} · utilisation %`, get: (t) => (nd.fl[t] & B_GUNK ? NA : nd.pg[k * T + t])});
  // a GPU's memory as a share of its size: only where its size is known (xpu-smi's readings carry none)
  if (nd.gpuTotal != null) for (let k = 0; k < nd.g; k++) charts.push({short: `GPU ${k} memory`, cap: `GPU ${k} · memory, % of ${gb(nd.gpuTotal)} GB`, get: (t) => (nd.fl[t] & B_GUNK ? NA : nd.pm[k * T + t])});
  const grid = el("div", {class: "smalls"});
  const figs = charts.map((c) => small(nd, c, win));
  figs.forEach((f) => grid.append(f.fig));
  const sync = (t, e) => {   // one crosshair for all: hovering any chart shows every chart's value at that minute
    figs.forEach((f) => f.cross(t));
    if (t == null) { hideTip(); return; }
    const lines = [tS(clock(t) + " (" + relMin(t) + ")")];
    charts.forEach((c) => {
      const v = c.get(t);
      lines.push(el("span", {class: "s"}, c.short + ": ", el("b", {style: "color:var(--text-primary)",
        text: t < nd.t0 ? "–" : v === NA ? (notInYet(nd, t) ? "not in yet" : "–") : c.max ? v.toFixed(2) : Math.round(v) + " %"})));
    });
    showTip(e.clientX, e.clientY, lines);
  };
  figs.forEach((f) => f.bind(sync));
  box.append(grid);
  box.append(disclosure("raw", {class: "rawbox"}, el("summary", {text: "Its last sample, as its node sent it"}), el("pre", {class: "raw", text: rawSample(nd)})));
  return box;
}

/* What the program on the node says of itself: the numbers in its $HPCB_METRICS_FILE when its last sample was taken
   (`custom`), and how old the file was then. The names are the program's: its own entries only, each put in as text.
   null: it wrote none. */
function ownNumbers(nd) {
  const last = nd.last || {}, c = last.custom;
  const nums = c && typeof c === "object" && !Array.isArray(c) ? Object.entries(c).filter(([, v]) => Number.isFinite(v)) : [];
  const bad = Array.isArray(last.unknown) && last.unknown.includes("custom");   // all of its file, or a part
  if (nums.length) {
    const age = last.custom_age_s;
    return el("div", {class: "kv"}, el("span", {class: "muted", text: "Its program's own numbers"
      + (Number.isFinite(age) ? `, written ${age < 90 ? Math.round(age) + " s" : span(age)} before its last sample` : "")
      + (bad ? "; some of what it wrote could not be used" : "")}),
      nums.map(([k, v]) => el("span", null, k + " ", el("b", {text: String(Number.isInteger(v) ? v : Number(v.toPrecision(6)))}))));
  }
  return bad
    ? el("div", {class: "kv"}, el("span", {class: "muted", text: "The file at $HPCB_METRICS_FILE could not be used in its last sample"})) : null;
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
  let gs = -1;   // gaps: hatched where no sample, while held (none where it is only waited for)
  for (let t = win.start; t <= T; t++) {
    const miss = t < T && t >= nd.t0 && t <= nd.t1 && c.get(t) === NA && !notInYet(nd, t);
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
  for (let t = Math.max(win.start, nd.t0); t < T && t <= nd.t1; t++) {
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
        sync(Math.max(win.start, Math.min(T - 1, Math.round(win.start + px / pw * win.min - 0.5))), e);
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

/* The ids table's name for its billing words: a job that ended billed, and holds nothing (telemetry._hold_words). */
function billingLabel(h) { return h.kind === "job" && h.phase === "ended" ? "what it billed" : "what it holds"; }

/* The ids and the ledger's own words, behind a disclosure: for a person who needs them, out of everyone else's way. */
function idsDetails(h) {
  const row = (k, v) => (v == null || v === "" ? null : el("tr", null, el("th", {text: k}), el("td", {text: String(v)})));
  return disclosure("ids", {class: "ids"}, el("summary", {text: "Ids and the ledger's words"}),
    el("table", {class: "t kvt"}, el("tbody", null,
      row("swarm", h.swarm ? h.swarm.id + (h.swarm.state ? " (" + h.swarm.state + ")" : "") : null),
      row(h.kind === "job" ? "hpc-bridge job" : h.kind, h.ref),
      row("envelope", h.envelope),
      row("scheduler's job id", h.native),
      row("facility (route)", h.fac),
      row("agent's shell session", h.shell),
      row(billingLabel(h), h.billing),
      row("its rate", h.rateWhy),
      row("last read by the meter", h.lastRead == null ? null : when(h.lastRead) + (TZ ? " " + TZ : "") + " (" + agoSec(h.lastRead) + ")"),
      row("its walltime", h.walltime ? span(h.walltime) : null),
      row(h.swarm || h.unheard ? "why not sampled" : "why no steward", h.why))));
}
