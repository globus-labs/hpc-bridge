/* data.js — the page's data: hpc-bridge's ledger as hpc_bridge.telemetry.timeline() reads it, embedded in the page as
   JSON (#hpcb-data). Each holder (a job, block or campaign a steward witnesses) carries what the ledger says of it — its
   billing words, its unit and rate, whether it bills now — and one per-minute series per node, from the stewards'
   samples, over the window (the last minute is now). 255 is a minute with no reading: a gap, never interpolated.
   The flag rules are telemetry.py's, their thresholds passed in the payload: every GPU under 10 % (or the job's CPUs
   under 5 %, its GPUs quiet) for 5 samples in a row while billed, memory >= 90 % of its limit, an OOM kill, and silence
   (no sample for 3 minutes) shown as unknown. Adapted from the design mockup's simulation (direction C). */

const P = JSON.parse(document.getElementById("hpcb-data").textContent);
const T = P.T;                 // minutes of history; index T-1 is "now"
const NA = 255;                // no sample (or no reading for that part)
const NOW_MS = P.now * 1000;
const GPU_IDLE = P.rules.gpuIdle, CPU_IDLE = P.rules.cpuIdle, IDLE_N = P.rules.idleN, MEM_NEAR = P.rules.memNear;
const SILENT_N = P.rules.silentN, GAP_MAX = Math.floor(P.rules.gap);   // samples further apart: not one stretch
const WINDOWS = {"15m": {min: 15, bucket: 1, label: "15 min"}, "1h": {min: Math.min(60, T), bucket: 1, label: "1 h"}};
if (T >= 180) WINDOWS["3h"] = {min: 180, bucket: 2, label: T === 180 ? "3 h (all)" : "3 h"};
if (T > 180) WINDOWS["all"] = {min: T, bucket: Math.ceil(T / 90), label: Math.round(T / 60) + " h (all)"};
const FACILITIES = P.facilities;
const KINDS = P.kinds;
// per-minute flag bits on a node
const B_WG = 1, B_WC = 2, B_MEM = 4, B_OOM = 8, B_OOMA = 16, B_MISS = 32, B_GUNK = 64;

const clamp = (v, a, b) => (v < a ? a : v > b ? b : v);
function bytes(b64) {
  const s = atob(b64 || ""), a = new Uint8Array(s.length);
  for (let i = 0; i < s.length; i++) a[i] = s.charCodeAt(i);
  return a;
}
function filled(b64, n) { const a = bytes(b64); if (a.length === n) return a; const b = new Uint8Array(n).fill(NA); b.set(a.subarray(0, n)); return b; }

function fromPayload() {
  const holders = [], nodes = [];
  P.holders.forEach((x, hi) => {
    const known = x.perNode != null && isFinite(x.perNode);
    const h = {id: x.id, ref: x.ref, kind: x.kind, fac: x.fac, part: x.part, session: x.session, agent: x.session,
               title: x.title, billing: x.billing, state: x.state, live: x.live, hi, nodes: [],
               billsGpu: !!x.billsGpu, unit: x.unit, rate: x.rate == null ? null : x.rate,
               perNode: known ? x.perNode : null, rateWhy: x.rateWhy || "", why: x.why || "",
               // idle time is counted in the bill's unit where a node's rate is known, else in node-hours (never mixed)
               wunit: known ? x.unit : "node-hours", wPerNode: known ? x.perNode : 1};
    let g = 0, t0 = T;
    x.nodes.forEach((y, i) => {
      const nd = {h, i, host: y.host, g: y.g || 0, t0: y.t0, t1: y.t1, key: x.id + "/" + i, ncpu: y.ncpu, memTotal: y.memTotal,
                  memLimit: y.memLimit, gpuTotal: y.gpuTotal, agent: y.agent || "", native: y.native, cpuSrc: y.cpuSrc,
                  memSrc: y.memSrc, last: y.last, current: y.current, steward: y.steward,
                  // one row for a live record with no node heard: not reporting, standing for its `count` nodes
                  placeholder: !!y.placeholder, count: y.placeholder ? Math.max(1, y.count || 1) : 1,
                  cpu: filled(y.cpu, T), mem: filled(y.mem, T), ncp: filled(y.ncp, T), nmm: filled(y.nmm, T),
                  gu: filled(y.gu, T), gx: filled(y.gx, T), pg: filled(y.pg, (y.g || 0) * T), pm: filled(y.pm, (y.g || 0) * T),
                  load: new Float32Array(T).fill(NaN), oom: (y.oom || []).slice(), oomKills: y.kills || 0,
                  fl: new Uint8Array(T), runs: []};
      const lp = filled(y.lp, T), gk = filled(y.gk, T);
      for (let t = 0; t < T; t++) {
        if (lp[t] !== NA && nd.ncpu) nd.load[t] = lp[t] / 100 * nd.ncpu;
        if (gk[t] === 1) nd.fl[t] |= B_GUNK;
      }
      g = Math.max(g, nd.g); t0 = Math.min(t0, nd.t0);
      h.nodes.push(nd); nodes.push(nd);
    });
    h.g = g; h.n = h.nodes.length; h.start = T - t0; h.metric = g > 0 ? "gpu" : "cpu";
    h.note = [x.state, x.billing, x.rateWhy, x.why].filter(Boolean).join(" · ");
    holders.push(h);
  });
  for (const nd of nodes) deriveFlags(nd);
  return {holders, nodes};
}

/* The flag rules, per node per minute (bits in nd.fl), and its state now (nd.now). A node whose run ended (t1 before
   now) is not silent: after its end it is not held. */
function deriveFlags(nd) {
  const h = nd.h, fl = nd.fl;
  const present = (t) => nd.cpu[t] !== NA;
  const idleG = (t) => nd.gx[t] !== NA && nd.gx[t] < GPU_IDLE;
  // the job's CPUs idle — and its GPUs quiet: idle too, or none seen, none unknown and none billed
  const quietG = (t) => (nd.g && nd.gx[t] !== NA ? nd.gx[t] < GPU_IDLE : !h.billsGpu && !(fl[t] & B_GUNK));
  const idleC = (t) => nd.cpu[t] < CPU_IDLE && quietG(t);
  function runs(isIdle, bit) {
    let start = -1, last = -1, count = 0;
    const close = () => {
      if (count >= IDLE_N) {
        for (let t = start; t <= last; t++) if (present(t) && isIdle(t)) fl[t] |= bit;
        nd.runs.push({bit, start, end: last});
      }
      start = -1; count = 0;
    };
    for (let t = nd.t0; t <= nd.t1; t++) {
      if (!present(t)) continue;
      if (start >= 0 && t - last > GAP_MAX) close();
      if (isIdle(t)) { if (start < 0) start = t; last = t; count++; } else if (start >= 0) close();
    }
    if (start >= 0) close();
  }
  if (h.billsGpu) runs(idleG, B_WG);
  runs(idleC, B_WC);
  for (let t = nd.t0; t <= nd.t1; t++) {
    if (!present(t)) { fl[t] |= B_MISS; continue; }
    if (nd.mem[t] !== NA && nd.mem[t] >= MEM_NEAR) fl[t] |= B_MEM;
  }
  for (const o of nd.oom) { fl[o] |= B_OOM; for (let t = o; t <= nd.t1; t++) fl[t] |= B_OOMA; }
  let lastP = -1;
  for (let t = nd.t1; t >= nd.t0; t--) if (present(t)) { lastP = t; break; }
  const ended = nd.t1 < T - 1;
  const silent = !ended && lastP < T - SILENT_N;
  const now = {lastP, silent, ended, heardAgo: lastP < 0 ? null : T - 1 - lastP, waste: null, mem: null, oom: null};
  if (!silent && !ended) {
    const run = nd.runs.filter((x) => x.end === lastP).sort((a, b) => a.bit - b.bit)[0];
    if (run) now.waste = {bit: run.bit, start: run.start};
    if (fl[lastP] & B_MEM) {
      let s = lastP;
      while (s - 1 >= nd.t0 && (fl[s - 1] & (B_MEM | B_MISS))) s--;
      while (!(fl[s] & B_MEM)) s++;
      now.mem = {start: s, pct: nd.mem[lastP]};
    }
  }
  if (nd.oom.length) now.oom = {at: nd.oom[nd.oom.length - 1], kills: nd.oomKills};
  nd.now = now;
}

const DATA = fromPayload();

/* ---------- time ---------- */
function minuteMs(t) { return NOW_MS - (T - 1 - t) * 60000; }
function clock(t) { const d = new Date(minuteMs(t)); return String(d.getUTCHours()).padStart(2, "0") + ":" + String(d.getUTCMinutes()).padStart(2, "0") + "Z"; }
function dur(min) {
  min = Math.max(0, Math.round(min));
  if (min < 60) return min + "m";
  const h = Math.floor(min / 60), m = min % 60;
  return h + "h" + (m ? String(m).padStart(2, "0") : "");
}
function relMin(t) { const m = T - 1 - t; return m <= 0 ? "now" : "−" + m + "m"; }
function ago(min) { return min <= 0 ? "now" : dur(min) + " ago"; }
function fmt(v) {
  if (v == null || !isFinite(v)) return "–";
  const a = Math.abs(v);
  if (a === 0) return "0";
  if (a < 10) return v.toFixed(1);
  return Math.round(v).toLocaleString("en-US");
}
function gb(mb) { return mb == null || !isFinite(mb) ? "?" : fmt(mb / 1024); }
/* A unit short enough for the wall's narrow column (the drawer and the fleet line say it in full). */
function shortUnit(u) { return u === "GPU-hours" ? "GPU-h" : u === "node-hours" ? "NH" : u; }

/* ---------- windows and buckets ---------- */
function windowOf(key) {
  const w = WINDOWS[key] || WINDOWS["1h"];
  const start = T - w.min, nb = Math.ceil(w.min / w.bucket);
  const buckets = [];
  for (let k = 0; k < nb; k++) buckets.push({a: start + k * w.bucket, b: Math.min(T, start + (k + 1) * w.bucket)});
  return {key, min: w.min, bucket: w.bucket, start, nb, buckets, label: w.label};
}

/* A node's value for `metric` at minute t: a number, NA (no sample / part unknown), or -1 (not held / n/a). */
function valueAt(nd, metric, t) {
  if (t < nd.t0 || t > nd.t1) return -1;
  if (metric === "gpu") { if (!nd.g) return -1; return nd.fl[t] & B_GUNK ? NA : nd.gu[t]; }
  if (metric === "mem") return nd.mem[t];
  return nd.cpu[t];
}
/* One bucket of a node: {v (mean or NA or -1), fl (OR of its minutes' bits)} */
function nodeBucket(nd, metric, bk) {
  let s = 0, n = 0, fl = 0, held = 0;
  for (let t = bk.a; t < bk.b; t++) {
    const v = valueAt(nd, metric, t);
    if (t >= nd.t0 && t <= nd.t1) { held++; fl |= nd.fl[t]; }
    if (v >= 0 && v !== NA) { s += v; n++; }
  }
  const v = held === 0 ? -1 : n ? s / n : (metric === "gpu" && !nd.g ? -1 : NA);
  return {v, fl};
}

/* Idle while billed, accrued by a node in a window: in its holder's bill unit where a node's rate is known, else in
   node-hours (the holder's `wunit`). */
function nodeWaste(nd, win) {
  let m = 0;
  for (let t = win.start; t < T; t++) if (nd.fl[t] & (B_WG | B_WC)) m++;
  return m * nd.h.wPerNode / 60;
}
function nodeMean(nd, metric, win) {
  let s = 0, n = 0;
  for (let t = win.start; t < T; t++) { const v = valueAt(nd, metric, t); if (v >= 0 && v !== NA) { s += v; n++; } }
  return n ? s / n : null;
}
function nodeNowValue(nd, metric) {
  if (nd.now.ended) return -1;
  if (nd.now.silent) return NA;
  for (let t = T - 1; t >= Math.max(nd.t0, T - SILENT_N); t--) { const v = valueAt(nd, metric, t); if (v !== NA) return v; }
  return metric === "gpu" && !nd.g ? -1 : NA;
}

/* ---------- per-holder summary for a window ---------- */
function holderSummary(h, win) {
  const s = {h, n: h.nodes.length, silent: [], wasteNow: [], memNow: [], ooms: [], wasteAcc: 0, unknownBilled: 0, unknownWhy: null,
             wasteSince: null, memSince: null, memMax: 0, flagged: false, worst: 9};
  for (const nd of h.nodes) {
    const now = nd.now;
    s.wasteAcc += nodeWaste(nd, win);
    if (now.silent) {
      s.silent.push(nd);
      // billed while unknown: since it was last heard, at a node's rate — never heard, or its rate not known: unknown
      if (now.heardAgo == null) s.unknownWhy = s.unknownWhy || "never";
      else if (h.perNode == null) s.unknownWhy = "rate";
      s.unknownBilled = s.unknownWhy || s.unknownBilled == null ? null : s.unknownBilled + now.heardAgo * h.perNode / 60;
    }
    if (now.waste) { s.wasteNow.push(nd); s.wasteSince = s.wasteSince == null ? now.waste.start : Math.min(s.wasteSince, now.waste.start); }
    if (now.mem) { s.memNow.push(nd); s.memSince = s.memSince == null ? now.mem.start : Math.min(s.memSince, now.mem.start); s.memMax = Math.max(s.memMax, now.mem.pct); }
    if (now.oom) s.ooms.push({nd, at: now.oom.at});
  }
  s.ooms.sort((a, b) => b.at - a.at);
  s.wasteRate = s.wasteNow.length * h.wPerNode;
  s.silentSince = s.silent.length ? Math.min(...s.silent.map((nd) => nd.now.lastP + 1)) : null;
  s.flagged = !!(s.wasteNow.length || s.memNow.length || s.ooms.length || s.silent.length);
  const gpuWaste = s.wasteNow.some((nd) => nd.now.waste.bit === B_WG);
  // worst: 0 waste (GPU), 1 waste (CPU), 2 failure, 3 risk, 4 unknown, 9 none — the attention order
  s.worst = s.wasteNow.length ? (gpuWaste ? 0 : 1) : s.ooms.length ? 2 : s.memNow.length ? 3 : s.silent.length ? 4 : 9;
  s.flagKeys = [];
  if (s.wasteNow.length) s.flagKeys.push(gpuWaste ? "gpu" : "cpu");
  if (s.ooms.length) s.flagKeys.push("oom");
  if (s.memNow.length) s.flagKeys.push("mem");
  if (s.silent.length) s.flagKeys.push("silent");
  return s;
}

/* Per-bucket roll-up of a holder: median/min/max of reporting nodes, the share of its held nodes in a waste state, at
   risk, without a sample, and whether an OOM kill fell in the bucket. */
function holderBuckets(h, metric, win, nodesSubset) {
  const nodes = nodesSubset || h.nodes;
  return win.buckets.map((bk) => {
    const vals = []; let held = 0, waste = 0, risk = 0, miss = 0, oom = 0;
    for (const nd of nodes) {
      if (bk.b <= nd.t0 || bk.a > nd.t1) continue;                      // not held then
      const b = nodeBucket(nd, metric, bk);
      held++;
      if (b.fl & (B_WG | B_WC)) waste++;
      if (b.fl & B_MEM) risk++;
      if (b.fl & B_OOM) oom++;
      if (b.v === NA) miss++; else if (b.v >= 0) vals.push(b.v);
    }
    vals.sort((a, b) => a - b);
    const q = (p) => (vals.length ? vals[Math.min(vals.length - 1, Math.floor(p * (vals.length - 1) + 0.5))] : null);
    return {bk, held, min: vals.length ? vals[0] : null, med: q(0.5), max: vals.length ? vals[vals.length - 1] : null,
            waste: held ? waste / held : 0, risk: held ? risk / held : 0, miss: held ? miss / held : 0, oom, nWaste: waste};
  });
}

/* Node order inside a holder: flagged first (waste, failure, risk, unknown), then by waste, then by name. */
function nodeRank(nd) {
  const n = nd.now;
  return n.waste ? 0 : n.oom ? 1 : n.mem ? 2 : n.silent ? 3 : n.ended ? 5 : 4;
}
function sortNodes(nodes, win) {
  return nodes.slice().sort((a, b) => nodeRank(a) - nodeRank(b) || nodeWaste(b, win) - nodeWaste(a, win) || a.i - b.i);
}
