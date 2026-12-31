/* overview.js — the page's first view: one line of what bills now, then one table row per job (or block, or
   campaign): where it runs, its nodes and how many report, its state in plain words, since when, its rate, its CPU and
   GPU now, its memory's peak, its flag, and a small strip of the window where it has samples. The jobs the ledger says
   run that the page counts in nothing now are in one collapsed group below: those past their walltime since they were
   last read running ("ended, not confirmed", with when they were last read) and those never read ("not read since it
   was adopted 5 days ago"). A swarm's job is one row named by its swarm ("Aurora · capacity · swarm swm-…"), "queued:
   4 nodes requested" while its job waits; its page lists its nodes. A row opens the job's page (job.js). */

const STRIPW = 132, STRIPH = 16;

function overview(main, {win, sums, tot}) {
  const live = rankHolders(sums.filter((s) => s.h.live));
  const queued = rankHolders(sums.filter((s) => !s.h.live && s.h.phase === "queued"));   // a swarm's job waiting
  const ended = rankHolders(sums.filter((s) => !s.h.live && s.h.phase !== "queued" && !NOT_NOW.includes(s.h.phase)));
  const gone = sums.filter((s) => NOT_NOW.includes(s.h.phase))
    .sort((a, b) => (a.h.phase === b.h.phase ? (b.h.lastRead || b.h.since || 0) - (a.h.lastRead || a.h.since || 0)
      : a.h.phase === "unconfirmed" ? -1 : 1));
  main.replaceChildren(summaryLine(tot, win));
  const box = el("div", {class: "tablebox"});
  main.append(box);
  if (live.length || queued.length || ended.length) box.append(jobTable(live.concat(queued, ended), win));
  else box.append(el("p", {class: "empty muted", text: sums.length ? "Nothing runs now." : "No job, block or campaign in this window."}));
  if (gone.length) main.append(unconfirmedGroup(gone));
}

/* One line: what runs, the nodes it holds and how many report, what bills now, what idles while billed (and, nodes
   not sampled or silent, that whether they idle is unknown). */
function summaryLine(tot, win) {
  const sep = () => el("span", {class: "fl-sep", text: "·"});
  const parts = [el("span", null, el("b", {text: String(tot.live)}), " running")];
  if (tot.live) {
    parts.push(sep(), el("span", null, el("b", {text: tot.held.toLocaleString("en-US")}), " " + (tot.held === 1 ? "node" : "nodes") + " held: ",
      el("b", {text: tot.reporting.toLocaleString("en-US")}), " reporting",
      tot.quiet ? ", " + tot.quiet.toLocaleString("en-US") + " no report" : "",
      tot.notSampled ? ", " + tot.notSampled.toLocaleString("en-US") + " not sampled" : ""));
    parts.push(sep(), el("span", null, "billed now ", ...perUnit(tot.bill, "/h"),
      tot.rateUnknown ? ` (and ${tot.rateUnknown} more at a rate not known here)` : ""));
    // what idles while billed now — and, where nodes are not sampled or silent, or their GPUs or CPU unread, that their
    // idleness is unknown: never "nothing idle" beside nodes nothing is known of. Every node reporting, only a part
    // unread (Aurora's GPUs, with no xpu-smi): "can't tell (GPUs unread on 4 nodes)"
    const idle = Object.keys(tot.waste).length, unknown = idleUnknownWords(tot);
    const onlyUnread = unknown && !tot.notSampled && !tot.quiet;
    parts.push(sep(), idle ? el("span", {class: "fl-waste"}, icon("waste"), " idle while billed now ", ...perUnit(tot.waste, "/h"))
      : onlyUnread ? el("span", {class: "muted"}, icon("unknown"), " idle while billed now: can't tell (" + unknown + ")")
        : unknown ? el("span", {class: "muted"}, icon("unknown"), " idle unknown: " + unknown)
          : el("span", {class: "muted", text: "nothing idle while billed now"}));
    if (idle && unknown) parts.push(sep(), el("span", {class: "muted"}, icon("unknown"), " idle unknown: " + unknown));
    if (Object.keys(tot.acc).length) parts.push(sep(), el("span", null, "idle while billed in the last " + win.label.replace(" (all)", "") + " ", ...perUnit(tot.acc)));
  }
  // the second number: what the meter still holds against the caps for the jobs counted in nothing now — and a queued
  // swarm's worst case, said so
  if (Object.keys(tot.capHeld).length) {
    const queued = tot.capQueued === 1 ? "a queued swarm's worst case" : tot.capQueued + " queued swarms' worst cases";
    parts.push(sep(), el("span", null, "held against your caps: ", ...perUnit(tot.capHeld),
      tot.capQueued ? (tot.capUnconfirmed ? " until the scheduler confirms, " + queued + " included" : ", " + queued)
        : " until the scheduler confirms"));
  }
  if (tot.unread) parts.push(sep(), el("span", null, el("b", {text: plural(tot.unread, "job")}), " never read: unknown"));
  return el("section", {class: "fleetline", "aria-label": "Now"}, ...parts);
}

function jobTable(sums, win) {
  const tb = el("tbody");
  for (const s of sums) tb.append(jobRow(s, win));
  const th = (t, cls, title) => el("th", {class: cls || null, text: t, title: title || null});
  return el("table", {class: "t jobs"},
    el("thead", null, el("tr", null, th("Where"), th("Nodes"), th("State"), th("Since" + (TZ ? " (" + TZ + ")" : "")),
      th("Rate", "r"), th("CPU now", "r"), th("GPU now", "r"), th("Memory peak", "r", "the highest in the window: 90 % of its limit or more is flagged"),
      th("Flag"), th("Last " + win.label.replace(" (all)", ""), "strip"))), tb);
}

function pct(st) { return st == null ? null : Math.round(st.v) + " %"; }
function jobRow(s, win) {
  const h = s.h, now = holderNow(h, win);
  const on = h.nodes.filter((nd) => nd.current && reportsNow(nd)).length;
  const stale = staleWords(h);
  const cell = (cls, ...kids) => el("td", {class: cls || null}, ...kids);
  const range = (st) => (st && st.n > 1 ? el("span", {class: "muted small", text: " " + Math.round(st.lo) + "–" + Math.round(st.hi)}) : null);
  const gpu = h.g ? [pct(now.gpu) || (now.gpuUnknown ? "?" : "–"), range(now.gpu)] : [now.gpuUnknown ? "?" : "–"];
  const strip = h.nodes.length ? stripCanvas(h, win)
    : el("span", {class: "muted small", text: h.live ? "not sampled" : h.phase === "queued" ? "queued" : ""});
  const flag = holderChip(s);
  const tr = el("tr", {class: "jrow click" + (h.live || h.phase === "queued" ? "" : " gone"), "data-h": h.id, tabindex: 0,
    onclick: () => openHolder(h.id), onkeydown: (e) => { if (e.key === "Enter") openHolder(h.id); }},
    cell("where", el("b", {text: facName(h.fac)}), h.part && h.part !== "–" ? " · " + h.part : "",
      h.swarm ? el("span", {class: "muted", text: " · swarm " + h.swarm.id}) : h.kind !== "job" ? el("span", {class: "muted", text: " · " + h.kind}) : null),
    cell("num", nodesWords(h, on)),
    cell(null, phaseWords(h), stale ? el("span", {class: "muted", text: " · " + stale}) : null,
      !h.live && h.phase === "ended" && h.nodes.length ? el("span", {class: "muted", text: " " + clock(Math.max(...h.nodes.map((nd) => nd.t1)))}) : null),
    cell("num", h.since == null ? "–" : when(h.since), h.sinceWhat === "submitted" ? el("span", {class: "muted small", text: " submitted"}) : null),
    cell("r num", h.live ? rateWords(h) : "–"),
    cell("r num", pct(now.cpu) || (now.cpuUnknown ? "?" : "–"), range(now.cpu), now.cpu && h.cpuNode ? el("span", {class: "muted small", text: " node", title: "node-wide: the job's own cgroup could not be read"}) : null),
    cell("r num", ...gpu),
    cell("r num", now.memPeak == null ? "–" : Math.round(now.memPeak) + " %", now.memPeakNode ? el("span", {class: "muted small", text: " node", title: now.memPeakNode}) : null),
    cell("flag", flag || ""),
    cell("strip", strip));
  return tr;
}

/* The window in one small strip: each cell the median of its nodes reporting (the blue ramp), magenta from the
   baseline where any idles while billed (amber: memory at risk), the hatch where none reported, nothing where every
   node missing is only waited for, ✕ an OOM kill. */
function stripCanvas(h, win) {
  const cv = el("canvas", {class: "minis", role: "img", "aria-label": placeWords(h) + ": " + (h.metric === "gpu" ? "GPU" : "CPU") + " over the last " + win.label});
  const ctx = sizeCanvas(cv, STRIPW, STRIPH);
  const hb = holderBuckets(h, h.metric, win);
  const bw = STRIPW / win.nb;
  hb.forEach((b, k) => {
    if (!b.held) return;
    const x = k * bw, w = Math.max(1, bw - (bw >= 4 ? 1 : 0) + (bw >= 4 ? 0 : 0.4));
    if (b.med == null && b.due) return;
    if (b.med == null) { ctx.fillStyle = hatch(ctx); ctx.fillRect(x, 0, w, STRIPH); return; }
    ctx.fillStyle = rampColor(b.med); ctx.fillRect(x, 0, w, STRIPH);
    if (b.waste > 0) { ctx.fillStyle = C.waste; ctx.fillRect(x, STRIPH - 4, w, 4); }
    else if (b.risk > 0) { ctx.fillStyle = C.risk; ctx.fillRect(x, STRIPH - 4, w, 4); }
  });
  hb.forEach((b, k) => { if (b.oom) glyph(ctx, "failure", k * bw + bw / 2, STRIPH / 2, 5); });
  cv.addEventListener("pointermove", (e) => {
    const r = cv.getBoundingClientRect(), k = Math.min(win.nb - 1, Math.max(0, Math.floor((e.clientX - r.left) / r.width * win.nb)));
    const b = hb[k], bk = b.bk;
    showTip(e.clientX, e.clientY, [tV(!b.held ? "not held then" : b.med == null ? gapWords(h.metric, b) : Math.round(b.med) + " % " + (h.metric === "gpu" ? "GPU" : "CPU")),
      tS((win.bucket === 1 ? clock(bk.a) : clock(bk.a) + "–" + clock(bk.b - 1)) + " (" + relMin(bk.b - 1) + ")"),
      b.nWaste ? tF("waste", b.nWaste + " of " + b.held + " idle while billed") : null,
      b.risk ? tF("risk", "memory ≥ 90 % of its limit") : null, b.oom ? tF("failure", "OOM kill") : null]);
  });
  cv.addEventListener("pointerleave", hideTip);
  return cv;
}

/* What a job counted in nothing now says of itself, in one line: "last read running Mon 14 Dec 13:25 (3 days ago) ·
   its 6 h walltime has run out since[ · may have re-run: not confirmed]", "… · the scheduler lists it no more", or "not
   read since it was adopted 5 days ago". */
function goneWords(h) {
  if (h.phase === "unread") {
    return h.since == null ? "never read" : "not read since it was " + (h.adopted ? "adopted" : "submitted") + " " + agoSec(h.since);
  }
  return (h.lastRead == null ? (h.adopted ? "not read running since it was adopted" : "never read running")
    : (h.seenBy === "adoption" ? "seen running when it was adopted " : "last read running ") + when(h.lastRead) + " (" + agoSec(h.lastRead) + ")")
    + (h.unlisted ? " · the scheduler lists it no more"
      : " · its " + (h.walltime ? span(h.walltime) + " " : "") + "walltime has run out since"
        + (h.mayRerun ? " · may have re-run: not confirmed" : ""));
}

/* The jobs counted in nothing now, collapsed: those ended but not confirmed, then those never read. */
function unconfirmedGroup(gone) {
  const n = (p) => gone.filter((s) => s.h.phase === p).length;
  const ended = n("unconfirmed"), unread = n("unread");
  const tb = el("tbody");
  for (const s of gone) {
    const h = s.h;
    tb.append(el("tr", {class: "jrow click gone", "data-h": h.id, tabindex: 0,
      onclick: () => openHolder(h.id), onkeydown: (e) => { if (e.key === "Enter") openHolder(h.id); }},
      el("td", {class: "where"}, el("b", {text: facName(h.fac)}), h.part && h.part !== "–" ? " · " + h.part : ""),
      el("td", {class: "num", text: plural(h.held || 1, "node")}),
      el("td", {text: h.phase === "unread" ? "never read" : "ended, not confirmed"}),
      el("td", {class: "num", text: heldWords(h)}),
      el("td", {class: "muted", text: goneWords(h)})));
  }
  const title = [ended ? plural(ended, "job") + " ended, not confirmed" : null, unread ? plural(unread, "job") + " never read" : null]
    .filter(Boolean).join(" · ");
  const held = gone.filter((s) => s.h.capHeld > 0);
  return disclosure("unconfirmed", {class: "unconfirmed"},
    el("summary", null, el("b", {text: title}), el("span", {class: "muted", text: " · not counted in what bills now"
      + (held.length ? "; still held against your caps" : "")})),
    held.length ? el("p", {class: "clear muted", text: "Held against your caps until the scheduler confirms how they ended. "
      + clearWords(held.map((s) => s.h.fac))}) : null,
    el("table", {class: "t"}, tb));
}
