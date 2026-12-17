/* wall.js — Direction C: a status-history wall. One row per holder (collapsed by default), each expanding into one row
   per node; X = the time window, one cell per steward interval (2 min at 3 h), now on the right.
   Collapsed holder row, per cell: the fill is the median utilisation of its reporting nodes (the one-hue ramp); a
   magenta bar from the baseline is the share of its nodes idle while billed (amber: at memory risk); the hatch from the
   top is the share not reporting; ✕ marks an OOM kill. Node row, per cell: the node's utilisation, a magenta/amber
   underline while flagged, the hatch where it sent nothing. */

const wallOpen = new Set();
const NAMEW = 232, FLAGW = 178, WASTEW = 104;

function wallControls() { return []; }

function timelineWall(sums, win, width) {
  const ranked = rankHolders(sums);
  const TL = Math.max(320, Math.floor(width - NAMEW - FLAGW - WASTEW - 2));
  const bw = TL / win.nb;
  const wall = el("div", {class: "wall", style: `--tl:${TL}px`, role: "table", "aria-label": "Holders over time"});
  const xh = el("div", {class: "xhair"}, el("span", {class: "xlab"}));
  const showX = (k) => {
    if (k == null) { xh.style.display = "none"; return; }
    xh.style.display = "block"; xh.style.left = (NAMEW + FLAGW + (k + 0.5) * bw) + "px";
    const bk = win.buckets[k];
    xh.firstChild.textContent = clock(bk.a) + " · " + relMin(bk.b - 1);
  };

  // header: the time axis
  const axis = el("canvas", {"aria-hidden": "true"});
  const actx = sizeCanvas(axis, TL, 22);
  const step = win.min <= 15 ? 5 : win.min <= 60 ? 10 : 30;
  actx.font = "10.5px system-ui,sans-serif"; actx.fillStyle = C.text2; actx.textBaseline = "middle";
  for (let m = win.min; m > 0; m -= step) {
    const x = (win.min - m) / win.min * TL;
    actx.fillRect(Math.round(x), 15, 1, 7);
    if (TL - x < 84) continue;                                   // leave room for the "now" label
    actx.textAlign = m === win.min ? "left" : "center"; actx.fillText("−" + m + "m", m === win.min ? x + 2 : x, 9);
  }
  actx.textAlign = "right"; actx.fillText("now " + clock(T - 1) + " ▸", TL, 9);
  wall.append(el("div", {class: "wrow whead", role: "row"},
    el("div", {class: "wname", role: "columnheader", text: "Holder · nodes"}),
    el("div", {class: "wflag", role: "columnheader", text: "Flags now · since"}),
    el("div", {class: "wtl", role: "columnheader"}, axis),
    el("div", {class: "wwaste", role: "columnheader", text: "Idle · billed"})));

  for (const s of ranked) {
    const h = s.h, open = wallOpen.has(h.id);
    const hb = holderBuckets(h, h.metric, win);
    const cv = el("canvas", {class: "wcv", tabindex: 0, role: "img",
      "aria-label": `${holderTitle(h)}: median ${h.metric.toUpperCase()} utilisation and share of nodes flagged over ${win.label}`});
    const ctx = sizeCanvas(cv, TL, 20);
    paintHolderRow(ctx, hb, bw, 20);
    const flags = el("div", {class: "wflag"});
    if (s.wasteNow.length) flags.append(el("span", {class: "chip"}, icon("waste"), el("b", {text: String(s.wasteNow.length)}), el("span", {class: "muted", text: (s.flagKeys.includes("gpu") ? "GPU " : "CPU ") + dur(T - 1 - s.wasteSince)})));
    if (s.ooms.length) flags.append(el("span", {class: "chip"}, icon("failure"), el("b", {text: String(s.ooms.length)}), el("span", {class: "muted", text: ago(T - 1 - s.ooms[0].at)})));
    if (s.memNow.length) flags.append(el("span", {class: "chip"}, icon("risk"), el("b", {text: String(s.memNow.length)}), el("span", {class: "muted", text: s.memMax + " % " + dur(T - 1 - s.memSince)})));
    if (s.silent.length) flags.append(el("span", {class: "chip"}, icon("unknown"), el("b", {text: String(s.silent.length)}), el("span", {class: "muted", text: ago(T - s.silentSince)})));
    const toggle = el("button", {class: "wtog", type: "button", "aria-expanded": String(open), "aria-label": (open ? "Collapse " : "Expand ") + holderTitle(h),
      text: open ? "▾" : "▸", onclick: (e) => { e.stopPropagation(); if (open) wallOpen.delete(h.id); else wallOpen.add(h.id); renderMain(); }});
    const row = el("div", {class: "wrow wholder" + (s.flagged ? " flagged" : ""), role: "row", "data-h": h.id},
      el("div", {class: "wname"}, toggle,
        el("a", {class: "hname", tabindex: 0, onclick: () => openHolder(h.id), onkeydown: (e) => { if (e.key === "Enter") openHolder(h.id); }},
          el("span", {class: "k", text: h.kind + " "}), h.id),
        el("span", {class: "hmeta", text: " " + s.n + " · " + h.fac})),
      flags.children.length ? flags : el("div", {class: "wflag muted", text: "–"}),
      el("div", {class: "wtl"}, cv),
      el("div", {class: "wwaste num"}, s.wasteAcc ? [el("b", {text: fmt(s.wasteAcc)}), " ", el("span", {class: "muted", text: shortUnit(h.wunit), title: h.wunit})] : el("span", {class: "muted", text: "–"})));
    const pickK = (e) => { const b = cv.getBoundingClientRect(); return Math.min(win.nb - 1, Math.max(0, Math.floor((e.clientX - b.left) / b.width * win.nb))); };
    cv.addEventListener("pointermove", (e) => {
      const k = pickK(e); showX(k);
      const b = hb[k], bk = b.bk;
      const when = (win.bucket === 1 ? clock(bk.a) : clock(bk.a) + "–" + clock(bk.b - 1)) + " (" + relMin(bk.b - 1) + ")";
      if (!b.held) { showTip(e.clientX, e.clientY, [tV("not held yet"), tS(holderTitle(h) + " · " + when)]); return; }
      showTip(e.clientX, e.clientY, [
        tV(b.med == null ? "no report" : "median " + Math.round(b.med) + " % " + (h.metric === "gpu" ? "GPU" : "CPU")),
        tS(holderTitle(h) + " · " + when),
        b.nWaste ? tF("waste", b.nWaste + " of " + b.held + " nodes idle · billed") : null,
        b.risk ? tF("risk", Math.round(b.risk * b.held) + " of " + b.held + " nodes ≥ 90 % memory") : null,
        b.oom ? tF("failure", "OOM kill in this " + (win.bucket === 1 ? "minute" : "bucket")) : null,
        b.miss ? tF("unknown", Math.round(b.miss * b.held) + " of " + b.held + " nodes without a sample") : null,
        tS("click: node × time detail")]);
    });
    cv.addEventListener("pointerleave", () => { showX(null); hideTip(); });
    cv.addEventListener("click", () => openHolder(h.id));
    wall.append(row);

    if (open) {
      const nodes = sortNodes(h.nodes, win);
      for (const nd of nodes) {
        const ncv = el("canvas", {class: "wcv", role: "img", "aria-label": nd.host + " over " + win.label});
        const nctx = sizeCanvas(ncv, TL, 10);
        const cells = win.buckets.map((bk) => nodeBucket(nd, h.metric, bk));
        paintNodeRow(nctx, cells, bw, 10);
        const f = nodeFlagNow(nd), n = nd.now;
        let fl = el("span", {class: "muted", text: ""});
        if (f === "silent") fl = chip("silent", "No report", ago(n.heardAgo));
        else if (f === "gpu" || f === "cpu") fl = chip(f, f === "gpu" ? "GPU idle" : "CPU idle", dur(T - 1 - n.waste.start));
        else if (f === "oom") fl = chip("oom", "OOM", ago(T - 1 - n.oom.at));
        else if (f === "mem") fl = chip("mem", "Mem " + n.mem.pct + " %", dur(T - 1 - n.mem.start));
        else if (n.ended) fl = el("span", {class: "muted", text: "ended " + clock(nd.t1)});
        const w = nodeWaste(nd, win);
        const nrow = el("div", {class: "wrow wnode", role: "row", onclick: () => openHolder(h.id, nd.i)},
          el("div", {class: "wname", text: nd.host}), el("div", {class: "wflag"}, fl), el("div", {class: "wtl"}, ncv),
          el("div", {class: "wwaste num muted", text: w ? fmt(w) : ""}));
        ncv.addEventListener("pointermove", (e) => {
          const b = ncv.getBoundingClientRect(), k = Math.min(win.nb - 1, Math.max(0, Math.floor((e.clientX - b.left) / b.width * win.nb)));
          showX(k);
          const c = cells[k], bk = win.buckets[k];
          const when = (win.bucket === 1 ? clock(bk.a) : clock(bk.a) + "–" + clock(bk.b - 1)) + " (" + relMin(bk.b - 1) + ")";
          showTip(e.clientX, e.clientY, [tV(c.v === NA ? "no report" : c.v === -1 ? (k * win.bucket + win.start > nd.t1 ? "ended" : "not held") : Math.round(c.v) + " %"), tS(nd.host + " · " + when),
            c.fl & (B_WG | B_WC) ? tF("waste", "idle · billed") : null, c.fl & B_OOM ? tF("failure", "OOM kill") : null,
            c.fl & B_MEM ? tF("risk", "memory ≥ 90 % of limit") : null, c.v === NA ? tF("unknown", "no sample") : null]);
        });
        ncv.addEventListener("pointerleave", () => { showX(null); hideTip(); });
        wall.append(nrow);
      }
    }
  }
  if (!ranked.length) wall.append(el("div", {class: "muted", style: "padding:10px", text: "No holder matches this filter."}));
  wall.append(xh);
  return wall;
}

function paintHolderRow(ctx, hb, bw, H) {
  const g = bw >= 4 ? 1 : 0;
  hb.forEach((b, k) => {
    if (!b.held) return;
    const x = k * bw, w = bw - g + (g ? 0 : 0.4);
    if (b.med == null) { ctx.fillStyle = hatch(ctx); ctx.fillRect(x, 0, w, H); return; }
    ctx.fillStyle = rampColor(b.med); ctx.fillRect(x, 0, w, H);
    // the share bars never cover the whole cell: the top 4 px always show the median (fill = metric, bar = flag)
    const room = H - 5;
    if (b.miss > 0) { const hh = Math.max(1, Math.round(b.miss * room)); ctx.fillStyle = hatch(ctx); ctx.fillRect(x, 0, w, hh); }
    if (b.waste > 0) { const hh = Math.max(3, Math.round(b.waste * room)); ctx.fillStyle = C.surface; ctx.fillRect(x, H - hh - 1, w, 1); ctx.fillStyle = C.waste; ctx.fillRect(x, H - hh, w, hh); }
    else if (b.risk > 0) { const hh = Math.max(3, Math.round(b.risk * room)); ctx.fillStyle = C.surface; ctx.fillRect(x, H - hh - 1, w, 1); ctx.fillStyle = C.risk; ctx.fillRect(x, H - hh, w, hh); }
  });
  hb.forEach((b, k) => { if (b.oom) glyph(ctx, "failure", k * bw + bw / 2, H / 2, 5.5); });
}
function paintNodeRow(ctx, cells, bw, H) {
  const g = bw >= 4 ? 1 : 0;
  cells.forEach((c, k) => {
    const x = k * bw, w = bw - g + (g ? 0 : 0.4);
    if (c.v === -1) return;
    if (c.v === NA) { ctx.fillStyle = hatch(ctx); ctx.fillRect(x, 0, w, H); return; }
    ctx.fillStyle = rampColor(c.v); ctx.fillRect(x, 0, w, H);
    if (c.fl & (B_WG | B_WC)) { ctx.fillStyle = C.waste; ctx.fillRect(x, H - 4, w, 4); }
    else if (c.fl & B_MEM) { ctx.fillStyle = C.risk; ctx.fillRect(x, H - 4, w, 4); }
  });
  cells.forEach((c, k) => { if (c.fl & B_OOM) glyph(ctx, "failure", k * bw + bw / 2, H / 2, 4.5); });
}
function wallHighlight(id) {
  document.querySelectorAll(".wholder.hl").forEach((r) => r.classList.remove("hl"));
  if (id) document.querySelectorAll(`.wholder[data-h="${CSS.escape(id)}"]`).forEach((r) => r.classList.add("hl"));
}
