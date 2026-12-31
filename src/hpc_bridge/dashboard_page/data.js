/* data.js — the page's data: hpc-bridge's ledger as hpc_bridge.telemetry.timeline() reads it, embedded in the page as
   JSON (#hpcb-data). Each holder (a job, block or campaign a steward witnesses, or one the ledger says bills) carries
   what the ledger says of it — its phase (running, queued, ended, or `unconfirmed`: past its walltime since it was last
   read running), when it was last read, its billing words, its unit and rate, the nodes it holds and how many no
   steward samples (`notSampled`); a swarm's job its `swarm` (its id, queue, nodes asked, and each node's host, worker
   and state, its counterparts' samples its nodes' series) — and one per-minute series per node heard, from the
   stewards' samples, over the window
   (the last minute is now). 255 is a minute with no reading: a gap, never interpolated — or, after the last sample of
   a node that is not silent, a minute whose sample is not in yet (`notInYet`). The flag rules are
   telemetry.py's, their thresholds passed in the payload: every GPU under 10 % (or the job's CPUs under 5 %, its GPUs
   quiet) for 5 samples in a row while billed, memory >= 90 % of its limit, an OOM kill, and silence (no sample for 3
   minutes) shown as unknown. Times are shown in the reader's local time, its zone named. */

const P = JSON.parse(document.getElementById("hpcb-data").textContent);
const T = P.T;                 // minutes of history; index T-1 is "now"
const NA = 255;                // no sample (or no reading for that part)
const NOT_NOW = ["unconfirmed", "unread"];   // the phases counted in nothing now (telemetry.NOT_NOW)
const NOW_MS = P.now * 1000;
const GPU_IDLE = P.rules.gpuIdle, CPU_IDLE = P.rules.cpuIdle, IDLE_N = P.rules.idleN, MEM_NEAR = P.rules.memNear;
const SILENT_N = P.rules.silentN, GAP_MAX = Math.floor(P.rules.gap);   // samples further apart: not one stretch
const WINDOWS = {"15m": {min: 15, bucket: 1, label: "15 min"}, "1h": {min: Math.min(60, T), bucket: 1, label: "1 h"}};
if (T >= 180) WINDOWS["3h"] = {min: 180, bucket: 2, label: T === 180 ? "3 h (all)" : "3 h"};
if (T > 180) WINDOWS["all"] = {min: T, bucket: Math.ceil(T / 90), label: Math.round(T / 60) + " h (all)"};
const FACILITIES = P.facilities;
const KINDS = P.kinds;
// per-minute flag bits on a node
const B_WG = 1, B_WC = 2, B_MEM = 4, B_OOM = 8, B_OOMA = 16, B_MISS = 32, B_GUNK = 64, B_CUNK = 128;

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
    const h = {id: x.id, ref: x.ref, kind: x.kind, fac: x.fac, part: x.part, billing: x.billing, state: x.state,
               live: !!x.live, hi, nodes: [], billsGpu: !!x.billsGpu, unit: x.unit, rate: x.rate == null ? null : x.rate,
               perNode: known ? x.perNode : null, rateWhy: x.rateWhy || "", why: x.why || "",
               phase: x.phase || (x.live ? "running" : "ended"), outcome: x.outcome || "", lastRead: x.lastRead,
               ranOut: x.ranOut, mayRerun: !!x.mayRerun, adopted: !!x.adopted, unlisted: !!x.unlisted, walltime: x.walltime, since: x.since,
               sinceWhat: x.sinceWhat || "",
               native: x.native, envelope: x.envelope, shell: x.shell,
               nodesHeld: x.nodesHeld, heard: x.heard || 0, notSampled: x.notSampled || 0, notSampledWhy: x.notSampledWhy || "",
               seenBy: x.seenBy || "", sampledPastBound: !!x.sampledPastBound, sampledNeverRead: !!x.sampledNeverRead,
               // a swarm's job: its id, queue, the nodes it asked, and each node's host, worker and state (else null)
               swarm: x.swarm || null,
               services: x.services || [],   // what its nodes advertise now (names a program there chose)…
               servicesTotal: x.servicesTotal || 0,   // …the first of so many, where that is not all (0: it is)
               // a block or campaign whose nodes their own node program samples: why one has no sample ("": a steward's)
               unheard: x.unheard || "",
               // what the spend meter holds for it against its envelope's cap (ledger.job_hold; `held` is nodes held)
               capHeld: Number.isFinite(x.held) ? x.held : null,
               // what it has billed so far, the figure its envelope's `spent` counts, and where it comes from
               // (meter.billed: scheduler | clock | worst_case); null: not known yet, or not a job
               billed: Number.isFinite(x.billed) ? x.billed : null, billedBasis: x.billedBasis || "",
               // idle time is counted in the bill's unit where a node's rate is known, else in node-hours (never mixed)
               wunit: known ? x.unit : "node-hours", wPerNode: known ? x.perNode : 1};
    let g = 0, t0 = T;
    x.nodes.forEach((y, i) => {
      const nd = {h, i, host: y.host, g: y.g || 0, t0: y.t0, t1: y.t1, key: x.id + "/" + i, ncpu: y.ncpu, memTotal: y.memTotal,
                  memLimit: y.memLimit, gpuTotal: y.gpuTotal, agent: y.agent || "", native: y.native, cpuSrc: y.cpuSrc,
                  memSrc: y.memSrc, last: y.last, current: y.current, steward: y.steward,
                  // a swarm's node: its index in the job, the worker holding it, its state (held, free, busy …)
                  idx: Number.isInteger(y.idx) ? y.idx : null, worker: y.worker || null, nodeState: y.nodeState || null,
                  cpu: filled(y.cpu, T), mem: filled(y.mem, T), ncp: filled(y.ncp, T), nmm: filled(y.nmm, T),
                  gu: filled(y.gu, T), gx: filled(y.gx, T), pg: filled(y.pg, (y.g || 0) * T), pm: filled(y.pm, (y.g || 0) * T),
                  load: new Float32Array(T).fill(NaN), oom: (y.oom || []).slice(), oomKills: y.kills || 0,
                  fl: new Uint8Array(T), runs: []};
      const lp = filled(y.lp, T), gk = filled(y.gk, T), ck = filled(y.ck, T);
      for (let t = 0; t < T; t++) {
        if (lp[t] !== NA && nd.ncpu) nd.load[t] = lp[t] / 100 * nd.ncpu;
        if (gk[t] === 1) nd.fl[t] |= B_GUNK;
        if (ck[t] === 1) nd.fl[t] |= B_CUNK;
      }
      g = Math.max(g, nd.g); t0 = Math.min(t0, nd.t0);
      h.nodes.push(nd); nodes.push(nd);
    });
    h.g = g; h.n = h.nodes.length; h.start = T - t0; h.metric = g > 0 ? "gpu" : "cpu";
    // node-wide numbers stand in where the job's own cgroup could not be read: said so wherever they are shown
    h.cpuNode = h.nodes.some((nd) => nd.cpuSrc !== "job"); h.memNode = h.nodes.some((nd) => nd.memSrc !== "job");
    // the nodes it holds by the ledger (never fewer than are heard); unknown: those heard and those not sampled
    h.held = Math.max(Number.isFinite(x.nodesHeld) ? x.nodesHeld : 0, h.heard + h.notSampled);
    holders.push(h);
  });
  for (const nd of nodes) deriveFlags(nd);
  return {holders, nodes};
}

/* The flag rules, per node per minute (bits in nd.fl), and its state now (nd.now). A node whose run ended (t1 before
   now) is not silent: after its end it is not held. Nor is one that reports without its CPU (B_CUNK): its CPU is
   unknown then, never idle. One that has sent nothing yet is silent as many minutes after its start as another is after
   its last sample. */
function deriveFlags(nd) {
  const h = nd.h, fl = nd.fl;
  const present = (t) => nd.cpu[t] !== NA || !!(fl[t] & B_CUNK);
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
    // near its limit: never where the job's cgroup sets none (its memory is then a share of the node's) — judged on
    // every minute with a memory reading, as the "Memory peak" column reads them, CPU or not (the first sample of a
    // steward's run, or one after a gap, has memory and no CPU: its CPU is a delta of two readings; review round 1 of
    // #412)
    if (nd.mem[t] !== NA && nd.mem[t] >= MEM_NEAR && !(nd.memSrc === "job" && nd.memLimit == null)) fl[t] |= B_MEM;
    if (!present(t)) fl[t] |= B_MISS;
  }
  for (const o of nd.oom) { fl[o] |= B_OOM; for (let t = o; t <= nd.t1; t++) fl[t] |= B_OOMA; }
  let lastP = -1;
  for (let t = nd.t1; t >= nd.t0; t--) if (present(t)) { lastP = t; break; }
  const ended = nd.t1 < T - 1;
  const silent = !ended && Math.max(lastP, nd.t0 - 1) < T - SILENT_N;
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

/* Whether a node reports now: its run goes on, it has sent a sample, and the last is not SILENT_N minutes old. */
function reportsNow(nd) { return nd.now.lastP >= 0 && !nd.now.ended && !nd.now.silent; }
/* Whether the sample of minute `t` is waited for: it would come after the node's last one, and the node runs and is not
   silent. A node samples once a minute, and hpc-bridge reads what it sent once a minute, so its newest minute is often
   not read yet: shown empty, never as a gap. */
function notInYet(nd, t) { return t > nd.now.lastP && !nd.now.ended && !nd.now.silent; }

const DATA = fromPayload();

/* ---------- time: the reader's local time, its zone named once where it is shown ---------- */
function minuteMs(t) { return NOW_MS - (T - 1 - t) * 60000; }
/* The reader's zone, short: its name where a locale has one ("CST", "NZDT"), else its offset ("GMT+13"). */
const TZ = (() => {
  let got = "";
  for (const loc of [undefined, "en-US", "en-GB", "en-AU", "en-NZ"]) {
    try {
      const p = new Intl.DateTimeFormat(loc, {timeZoneName: "short"}).formatToParts(new Date(NOW_MS || Date.now()));
      const z = (p.find((x) => x.type === "timeZoneName") || {}).value || "";
      if (z && !/^(GMT|UTC)[+-−]/.test(z)) return z;
      got = got || z;
    } catch (e) { /* the next */ }
  }
  return got;
})();
function hhmm(ms) { const d = new Date(ms); return String(d.getHours()).padStart(2, "0") + ":" + String(d.getMinutes()).padStart(2, "0"); }
/* A minute index of the window as the local clock reads it: "14:05". */
function clock(t) { return hhmm(minuteMs(t)); }
/* A moment (epoch seconds) in local time: "14:05" today, else "Thu 11 Dec 14:05". */
function when(sec) {
  if (sec == null || !isFinite(sec)) return "–";
  const d = new Date(sec * 1000), now = new Date(NOW_MS);
  if (d.toDateString() === now.toDateString()) return hhmm(d);
  return d.toLocaleDateString("en-GB", {weekday: "short", day: "numeric", month: "short"}).replace(",", "") + " " + hhmm(d);
}
function dur(min) {
  min = Math.max(0, Math.round(min));
  if (min < 60) return min + "m";
  const h = Math.floor(min / 60), m = min % 60;
  return h + "h" + (m ? String(m).padStart(2, "0") : "");
}
/* How long ago a moment (epoch seconds) was, in words: "4 min ago", "3 h ago", "6 days ago". */
const AT = P.at || P.now + 60;   // the page's moment (P.now is the start of the last whole minute)
function agoSec(sec) {
  const s = Math.max(0, AT - sec);
  if (s < 90) return "just now";
  if (s < 5400) return Math.round(s / 60) + " min ago";
  if (s < 2 * 86400) return Math.round(s / 3600) + " h ago";
  return Math.round(s / 86400) + " days ago";
}
/* A span of seconds in words: "45 min", "8 h", "1.5 h". */
function span(sec) {
  if (sec == null || !isFinite(sec)) return "?";
  if (sec < 5400) return Math.round(sec / 60) + " min";
  const h = sec / 3600;
  return (Number.isInteger(Math.round(h * 10) / 10) ? Math.round(h) : (Math.round(h * 10) / 10)) + " h";
}
function relMin(t) { const m = T - 1 - t; return m <= 0 ? "now" : "−" + m + "m"; }
function ago(min) { return min <= 0 ? "now" : dur(min) + " ago"; }
function fmt(v) {
  if (v == null || !isFinite(v)) return "–";
  const a = Math.abs(v);
  if (a === 0) return "0";
  if (Number.isInteger(v)) return v.toLocaleString("en-US");
  if (a < 10) return v.toFixed(1);
  return Math.round(v).toLocaleString("en-US");
}
/* The facility's name as a person says it: its registry key less the route ("polaris-personal" → "Polaris"). */
function facName(key) {
  const k = String(key || "").replace(/-(personal|mep)$/, "");
  return k && k !== "–" ? k.charAt(0).toUpperCase() + k.slice(1) : "–";
}
function gb(mb) { return mb == null || !isFinite(mb) ? "?" : fmt(Math.round(mb / 1024 * 10) / 10); }

/* ---------- windows and buckets ---------- */
/* A key the URL hash gave, looked up in `obj` by its OWN keys only ("__proto__" or "constructor" is no key here). */
function own(obj, key) { return typeof key === "string" && Object.prototype.hasOwnProperty.call(obj, key); }
function windowOf(key) {
  if (!own(WINDOWS, key)) key = "1h";
  const w = WINDOWS[key];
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
/* One bucket of a node: {v (mean or NA or -1), fl (OR of its minutes' bits), due (nothing of it is in yet)} */
function nodeBucket(nd, metric, bk) {
  let s = 0, n = 0, fl = 0, held = 0;
  for (let t = bk.a; t < bk.b; t++) {
    const v = valueAt(nd, metric, t);
    if (t >= nd.t0 && t <= nd.t1) { held++; fl |= nd.fl[t]; }
    if (v >= 0 && v !== NA) { s += v; n++; }
  }
  const v = held === 0 ? -1 : n ? s / n : (metric === "gpu" && !nd.g ? -1 : NA);
  return {v, fl, due: v === NA && notInYet(nd, bk.a)};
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

/* Whether a part of a node (B_GUNK its GPUs, B_CUNK its CPU) is unknown at its newest sample. */
function unreadNow(nd, bit) { return nd.now.lastP >= 0 && !!(nd.fl[nd.now.lastP] & bit); }
/* A bucket with no figure for `metric` (a node's, or a holder's): not in yet, or by its bits a CPU or GPUs the node could
   not read, or no report. */
function unreadGap(metric, fl) { return !!(fl & (metric === "cpu" ? B_CUNK : metric === "gpu" ? B_GUNK : 0)); }
function gapWords(metric, b) { return b.due ? "not in yet" : unreadGap(metric, b.fl) ? "not read" : "no report"; }
/* …and why a node shows none now. */
function gapNow(nd, metric) {
  const n = nd.now;
  return gapWords(metric, {due: n.lastP < 0 && !n.silent, fl: n.silent ? 0 : nd.fl[n.lastP]});
}

/* A node's memory near its limit in a window: its first minute at or above MEM_NEAR there (the B_MEM bit, never where
   its job sets no limit) and its highest share then, or null. */
function memNearIn(nd, win) {
  let start = -1, pct = 0;
  for (let t = Math.max(win.start, nd.t0); t <= Math.min(T - 1, nd.t1); t++) {
    if (nd.fl[t] & B_MEM) { if (start < 0) start = t; pct = Math.max(pct, nd.mem[t]); }
  }
  return start < 0 ? null : {start, pct};
}

/* ---------- per-holder summary for a window ---------- */
function holderSummary(h, win) {
  const s = {h, win, n: h.nodes.length, silent: [], wasteNow: [], memNear: [], ooms: [], wasteAcc: 0,
             wasteSince: null, memSince: null, memMax: 0, flagged: false, worst: 9};
  for (const nd of h.nodes) {
    const now = nd.now;
    s.wasteAcc += nodeWaste(nd, win);
    if (now.silent && h.live) s.silent.push(nd);   // (a record that bills no more: its quiet nodes are no flag)
    if (now.waste) { s.wasteNow.push(nd); s.wasteSince = s.wasteSince == null ? now.waste.start : Math.min(s.wasteSince, now.waste.start); }
    // memory near its limit at any minute of the window — the figure the overview's "Memory peak" shows (its highest
    // there), so the flag fires on what the row shows (the Aurora S2b run: "Memory peak 92 %" beside an empty flag
    // column, the flag then judged on the newest minute alone). An event, as an OOM kill is.
    const mem = memNearIn(nd, win);
    if (mem) { s.memNear.push(nd); s.memSince = s.memSince == null ? mem.start : Math.min(s.memSince, mem.start); s.memMax = Math.max(s.memMax, mem.pct); }
    if (now.oom) s.ooms.push({nd, at: now.oom.at});
  }
  s.ooms.sort((a, b) => b.at - a.at);
  s.wasteRate = s.wasteNow.length * h.wPerNode;
  // (one never heard: since it began)
  s.silentSince = s.silent.length ? Math.min(...s.silent.map((nd) => nd.now.lastP < 0 ? nd.t0 : nd.now.lastP + 1)) : null;
  s.flagged = !!(s.wasteNow.length || s.memNear.length || s.ooms.length || s.silent.length);
  const gpuWaste = s.wasteNow.some((nd) => nd.now.waste.bit === B_WG);
  // worst: 0 waste (GPU), 1 waste (CPU), 2 failure, 3 risk, 4 unknown, 9 none — the attention order
  s.worst = s.wasteNow.length ? (gpuWaste ? 0 : 1) : s.ooms.length ? 2 : s.memNear.length ? 3 : s.silent.length ? 4 : 9;
  s.flagKeys = [];
  if (s.wasteNow.length) s.flagKeys.push(gpuWaste ? "gpu" : "cpu");
  if (s.ooms.length) s.flagKeys.push("oom");
  if (s.memNear.length) s.flagKeys.push("mem");
  if (s.silent.length) s.flagKeys.push("silent");
  return s;
}

/* A holder's figures now, as the overview's columns show them: the CPU and GPU utilisation of its nodes reporting now
   (one node: its value; more: their median, and the lowest and highest), whether either is unknown, and its memory's
   highest share in the window — of the job's limit, the figure the memory flag judges (`holderSummary`); or a share of
   the node's memory (`memPeakNode` says why: its cgroup unread, or its job sets no limit — then no limit is near). */
function holderNow(h, win) {
  const on = h.nodes.filter(reportsNow);
  const stat = (m) => {
    const v = on.map((nd) => nodeNowValue(nd, m)).filter((x) => x >= 0 && x !== NA).sort((a, b) => a - b);
    return v.length ? {v: v[Math.floor((v.length - 1) / 2)], lo: v[0], hi: v[v.length - 1], n: v.length} : null;
  };
  const gpuUnknown = on.some((nd) => unreadNow(nd, B_GUNK)), cpuUnknown = on.some((nd) => unreadNow(nd, B_CUNK));
  let memPeak = null, memPeakNode = null;
  for (const nd of h.nodes) {
    for (let t = win.start; t < T; t++) {
      const v = valueAt(nd, "mem", t);
      if (v >= 0 && v !== NA && (memPeak == null || v > memPeak)) {
        memPeak = v;
        memPeakNode = nd.memSrc !== "job" ? "node-wide: the job's own cgroup could not be read"
          : nd.memLimit == null ? "a share of the node's memory: its job sets no memory limit, so none is near" : null;
      }
    }
  }
  return {cpu: stat("cpu"), gpu: h.g ? stat("gpu") : null, gpuUnknown, cpuUnknown, memPeak, memPeakNode, reporting: on.length};
}

/* Per-bucket roll-up of a holder: median/min/max of reporting nodes, the share of its held nodes in a waste state, at
   risk, without a sample, its nodes' bits together (`fl`), whether an OOM kill fell in the bucket, and whether every
   node with no figure in it is only waited for (`due`). */
function holderBuckets(h, metric, win, nodesSubset) {
  const nodes = nodesSubset || h.nodes;
  return win.buckets.map((bk) => {
    const vals = []; let held = 0, waste = 0, risk = 0, miss = 0, due = 0, oom = 0, fl = 0;
    for (const nd of nodes) {
      if (bk.b <= nd.t0 || bk.a > nd.t1) continue;                      // not held then
      const b = nodeBucket(nd, metric, bk);
      held++; fl |= b.fl;
      if (b.fl & (B_WG | B_WC)) waste++;
      if (b.fl & B_MEM) risk++;
      if (b.fl & B_OOM) oom++;
      if (b.v === NA) { miss++; if (b.due) due++; } else if (b.v >= 0) vals.push(b.v);
    }
    vals.sort((a, b) => a - b);
    const q = (p) => (vals.length ? vals[Math.min(vals.length - 1, Math.floor(p * (vals.length - 1) + 0.5))] : null);
    return {bk, held, min: vals.length ? vals[0] : null, med: q(0.5), max: vals.length ? vals[vals.length - 1] : null,
            waste: held ? waste / held : 0, risk: held ? risk / held : 0, miss: held ? miss / held : 0, oom, nWaste: waste, fl,
            due: miss > 0 && due === miss};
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
