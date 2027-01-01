/* timeline.js: what the run did and used, over its time. A row for the agent and the user, one for each agent that was
   started in the run, then a row for each thing the run had on the cluster. One SVG unit is one CSS pixel, always: the width is measured, and everything is drawn again when
   it changes. A label goes in its bar where it fits, else beside it where nothing else is; the tooltip and the story have the
   words in any case. A bar that runs out of the drawing goes on: past the zoom, or past the end of the run. */

const LONG_WAIT = 15;       // seconds with nothing new: what "Collapse waits" folds
const BREAK = 30;           // pixels a folded wait takes
const FEW = 24;             // nodes or tasks drawn one by one; more are drawn as a count
const BAR = 24, LANE = 28;  // a bar, and a bar with its gap

const RULER = document.createElement("canvas").getContext("2d");
/* As wide as the SVG draws it: view.css gives .plot's text this same font, and no fixed-width digits, which a canvas has not. */
function textWidth(text) { RULER.font = '12.5px system-ui, -apple-system, "Segoe UI", sans-serif'; return RULER.measureText(text).width; }

/* As much of the text as the room takes, where that is enough to know it by. */
function cutTo(text, room) {
  let n = text.length;
  while (n > 11 && textWidth(text.slice(0, n) + "…") > room) n--;
  return n > 11 ? text.slice(0, n).trimEnd() + "…" : null;
}

/* ---------- the time axis ---------- */
/* The run's quiet spells: nothing began, ended or changed for longer than LONG_WAIT. A little of each side stays. */
function waits(r) {
  const at = [0, r.wall];
  const life = (x) => { for (const s of x.stretches) at.push(s.t0, s.t1); x.nodes.forEach(life); for (const k of x.rows) at.push(k.t0, k.t1); };
  for (const c of r.calls) at.push(c.t0, c.t1);
  for (const a of r.agents || []) { at.push(a.t0, a.t1); for (const c of a.calls) at.push(c.t0, c.t1); }
  r.tracks.forEach(life);
  for (const x of [...r.texts, ...r.marks, ...r.dialogue]) at.push(x.t);
  const times = at.filter((t) => t != null).sort((a, b) => a - b);
  return times.slice(1).map((t, i) => [times[i] + 2, t - 2]).filter(([a, b]) => b - a > LONG_WAIT - 4);
}
/* Time to pixels, over [a, b]: straight, but for each folded wait. One that reaches out of [a, b] is not folded: who zooms
   into a wait wants to see it. A folded wait takes the same room however long it was, and a run has had 23, so only
   the longest are folded where all of them would leave less than half of the width to the rest. */
function scaleOf(a, b, width, folded) {
  const most = Math.floor(width * 0.5 / BREAK), within = folded.filter(([g0, g1]) => g0 >= a && g1 <= b && g1 - g0 < b - a);
  const gaps = within.sort((p, q) => q[1] - q[0] - (p[1] - p[0])).slice(0, most).sort((p, q) => p[0] - q[0]);
  const kept = b - a - gaps.reduce((n, [g0, g1]) => n + g1 - g0, 0), per = (width - gaps.length * BREAK) / kept;
  const pieces = [];
  let t = a, x = 0;
  for (const [g0, g1] of gaps) {
    if (g0 > t) pieces.push({t0: t, t1: g0, x0: x, x1: x += (g0 - t) * per});
    pieces.push({t0: g0, t1: g1, x0: x, x1: x += BREAK, gap: true});
    t = g1;
  }
  if (b > t) pieces.push({t0: t, t1: b, x0: x, x1: width});
  const from = (key, to, v) => {
    const p = pieces.find((q) => v <= q[key + 1]) || pieces[pieces.length - 1];
    return p[to + 0] + (Math.max(p[key + 0], Math.min(p[key + 1], v)) - p[key + 0]) / (p[key + 1] - p[key + 0]) * (p[to + 1] - p[to + 0]);
  };
  return {a, b, width, per, pieces, x: (v) => from("t", "x", v), t: (v) => from("x", "t", v)};
}
function tickStep(per) {
  return [1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 14400].find((s) => s * per >= 72) || 28800;
}

/* ---------- the rows ---------- */
/* Items that overlap in time go on lanes of their own. `slack`: how far two may overlap and still not be at once, for
   times that were rounded. */
function lanes(items, slack) {
  const ends = [];
  for (const it of [...items].sort((a, b) => a.t0 - b.t0)) {
    let k = ends.findIndex((end) => end <= it.t0 + (slack || 0));
    if (k < 0) k = ends.push(0) - 1;
    ends[k] = Math.max(it.t1, it.t0 + 0.01);
    it.lane = k;
  }
  return Math.max(1, ends.length);
}
function firstLine(s) { return String(s || "").trim().split("\n")[0].slice(0, 160); }
function counted(counts, n) {
  if (!counts) return null;
  const done = (counts.done || 0) + (counts.failed || 0);
  return (n ? done + " of " + n : done) + " done" + (counts.failed ? ", " + counts.failed + " failed" : "");
}
const STATE_WORDS = {
  login: {queued: "starting", running: "login node up", draining: "being removed"},
  block: {queued: "queued", running: "up", draining: "stop not confirmed"},
  job: {queued: "queued", running: "running", draining: "stop not confirmed"},
  batch: {queued: "waiting for a block", running: "running", draining: "stop not confirmed"},
  campaign: {queued: "no block yet", running: "running", draining: "draining"},
  swarm: {queued: "queued", running: "up", draining: "closing"},
  node: {queued: "not up yet", running: "at work", idle: "no worker", draining: "draining", lost: "lost"},
};
const NAMES = {login: "Login node", block: "Compute block", job: "Job", batch: "Batch", campaign: "Campaign", swarm: "Swarm", node: "Node"};

function lifeBars(x) {
  return x.stretches.map((s) => {
    const words = STATE_WORDS[x.kind][s.state], long = span(s.t1 - s.t0), named = x.kind === "node" && s.state === "running" ? s.words || words : words;
    const cls = x.kind === "login" && s.state === "running" ? "free" : (x.kind === "batch" || x.kind === "node") && s.state === "running" ? "work" : s.state === "idle" ? "running" : s.state;
    const ended = s === x.stretches[x.stretches.length - 1] && x.end && x.end !== "replaced" ? named + ", " + long + ", then " + x.end : null;
    const still = s.open && s.state === "running" ? "still " + named + ", " + long : null;
    return {t0: s.t0, t1: s.t1, open: s.open, cls, lane: 0, step: stepAt(s.call), long, tail: ended && "then " + x.end, labels: [s.open ? named + ", " + long + ", to the end of the run" : ended, x.kind === "login" ? null : still, named + ", " + long, named],
      title: trackName(x) + ": " + named, lines: [clock(s.t0) + " to " + (s.open ? "the end of the run" : clock(s.t1)) + " (" + long + ")", s.state === "draining" ? firstLine(s.words) : null,
        x.end === "replaced" && s === x.stretches[x.stretches.length - 1] ? "its end was not stated: another block was up by then" : null]};
  });
}
function trackName(x) {
  if (x.kind === "login") return NAMES.login;
  return x.kind === "block" ? "Compute " + x.id : NAMES[x.kind] + " " + x.id;
}
/* How the thing was left, where that is not simply "it ended". */
function leftOver(r, x) {
  if (x.end || x.kind === "login" || x.kind === "node" || x.kind === "batch") return null;
  const last = x.stretches.length ? x.stretches[x.stretches.length - 1].state : null;
  if (r.compute.state === "gone") return null;
  return ["risk", last === "draining" ? "stop not confirmed" : "left up"];
}
function lifeRow(r, x) {
  const f = x.facts, size = [f.nodes && plural(f.nodes, "node"), f.cores && plural(f.cores, "core"), f.gpus && plural(f.gpus, "GPU")].filter(Boolean).join(", ");
  const left = leftOver(r, x);
  const of = x.nodes.length ? plural(x.nodes.length, "node") : size, room = S.side ? 190 : 210;   // of what it is, as much as its column holds
  const says = [[left && left[1], f.queue, of || (f.job && "job " + f.job)], [left && left[1], of], [left && left[1], f.nodes && plural(f.nodes, "node")], [left && left[1]]].map((s) => s.filter(Boolean).join(" · ")).find((s) => textWidth(s) <= room);
  const sub = x.kind === "login" ? f.node || x.facility : x.kind === "batch" ? counted(f.counts, f.tasks)
    : x.kind === "campaign" ? [plural((f.batches || []).length, "batch", "batches"), plural(f.blocks || 0, "block")].join(", ")
      : x.kind === "node" ? f.host : says;
  const more = [f.queue, of, f.account && "account " + f.account, f.walltime && "walltime " + f.walltime, f.job && "job " + f.job, f.command && firstLine(f.command)].filter(Boolean);
  return {name: trackName(x), sub, icon: left && left[0], child: x.kind === "node", title: [trackName(x), sub, ...more].filter(Boolean).join("\n"), items: lifeBars(x), lanes: 1};
}
/* Many things at once, as how many were in each state over the time, in this order from the bottom. */
const STACK = [["running", "work"], ["work", "work"], ["idle", "running"], ["draining", "draining"], ["lost", "lost"], ["queued", "queued"]];   // a state, and how it is drawn
function countRow(name, sub, lists) {
  const at = [...new Set(lists.flatMap((l) => l.flatMap((s) => [s.t0, s.t1])))].sort((a, b) => a - b);
  const steps = at.slice(1).map((t1, i) => {
    const n = {}, mid = (at[i] + t1) / 2;
    for (const l of lists) { const s = l.find((q) => q.t0 <= mid && mid < q.t1); if (s) n[s.state] = (n[s.state] || 0) + 1; }
    return {t0: at[i], t1, n};
  });
  const most = Math.max(1, ...steps.map((s) => Object.values(s.n).reduce((a, b) => a + b, 0)));
  const lost = lists.filter((l) => l.some((s) => s.state === "lost")).length;   // too few to see in the band, and what matters most
  return {name, sub: (lost ? lost + " lost · " : "") + sub, subIcon: lost ? "risk" : null, child: true, title: name + "\n" + sub, count: {steps, most}, items: [], lanes: 2, height: 88};
}

/* A call's name, whole and then as short as still says which it is: "connect_facility", "connect…". One a check failed
   at has its number too, which is what the check is listed with. */
function callNames(c, checked) {
  const name = c.kind === "ask" ? "asks the user" : c.name, short = name.split(/[_ ]/)[0], less = c.kind === "ask" ? short : short + "…";
  if (c.outcome === "failed") return [name + ", failed", less + " failed", "failed"];
  return [c.command ? name + ": " + firstLine(c.command) : null, name, short === name ? null : less, checked ? "call " + c.i : null];
}

/* Whether the test's script made a phase's calls: "script", or the script with a part of its own ("script@previous"). */
function scripted(operator) { return String(operator || "").startsWith("script"); }

/* The step of a call that a track names: the run's own by its number, one of an agent that was started by the step itself. */
function stepAt(call) { return typeof call === "number" ? "c" + call : call; }
/* An agent's calls. `of` goes before the name of each one's step, and `who` into its title, where the agent is not the run's own. */
function callBars(calls, checked, of = "", who = "") {
  return calls.filter((c) => c.t0 != null && c.kind !== "said").map((c) => ({t0: c.t0, t1: c.t1 == null ? c.t0 : c.t1, cls: c.outcome === "failed" ? "call bad" : c.outcome === "not made" ? "call unmade" : "call", step: of + "c" + c.i,
    first: checked(c.i) ? 0 : c.outcome === "failed" ? 1 : 2, labels: callNames(c, checked(c.i)), title: (who ? who + ", call " : "Call ") + c.i + ": " + c.name + (c.outcome === "failed" ? ", failed" : ""),
    lines: [c.t1 == null ? "at " + clock(c.t0) + ", never answered" : clock(c.t0) + " to " + clock(c.t1) + " (" + span(c.t1 - c.t0) + ")", c.command ? firstLine(c.command) : null, c.summary]}));
}

/* What an agent used, as far as it is recorded: its turns, and its largest input. A row's label has room for that in short only. */
function usedBy(a) { return [a.turns == null ? null : plural(a.turns, "turn"), a.peak_input_tokens == null ? null : "peak " + a.peak_input_tokens.toLocaleString() + " tokens"]; }
function peakOf(a) { return a.peak_input_tokens == null ? null : "peak " + a.peak_input_tokens.toLocaleString("en", {notation: "compact"}); }
function startedBy(a) { return [a.role, "started by " + (a.parent_agent_id || "an agent that is not recorded")].filter(Boolean).join(", "); }
function failedAgent(a) { return !!a.outcome && a.outcome !== "success"; }
/* The agents that were started in the run: each has its life, and under that its calls. One that is shut has its life alone,
   and those that it started are not shown. */
function agentRows(r) {
  const out = [];
  let deepest = Infinity;
  for (const [k, a] of (r.agents || []).entries()) {
    if (a.depth > deepest) continue;
    deepest = a.shut ? a.depth : Infinity;
    const calls = a.shut ? [] : callBars(a.calls, () => false, "a" + k, a.agent_id), n = calls.length ? lanes(calls) : 0, by = startedBy(a), bad = failedAgent(a);
    for (const c of calls) c.lane++;
    const long = a.t0 == null ? null : span(a.t1 - a.t0), sub = [bad ? "failed" : a.notes.length ? "incomplete" : null, peakOf(a), usedBy(a)[0]].filter(Boolean).join(" · ");
    const life = a.t0 == null ? [] : [{t0: a.t0, t1: a.t1, cls: "agent", lane: 0, step: "a" + k, labels: [by + ", " + long, by, a.role, long], title: a.agent_id, lines: [by, clock(a.t0) + " to " + clock(a.t1) + " (" + long + ")", bad ? a.outcome : null]}];
    out.push({name: a.agent_id, sub, icon: bad ? "failed" : a.notes.length ? "risk" : null, child: true, agent: a, title: [a.agent_id, by, ...usedBy(a), bad ? a.outcome : null, ...a.notes].filter(Boolean).join("\n"), items: [...life, ...calls], lanes: 1 + n});
  }
  return out;
}

function rowsOf(r) {
  const checked = (k) => r.checks.some((g) => g.tier === "failed" && g.calls[0] === k), calls = callBars(r.calls, checked);
  const said = [];
  for (const d of r.dialogue) {
    const c = d.call == null ? null : r.calls[d.call], t = c ? c.t1 : d.t;
    if (t != null) said.push({t, step: c ? "c" + c.i : "r" + r.dialogue.indexOf(d), title: "The user answered", lines: ["at " + clock(t), firstLine(d.reply || (d.asked || []).map((q) => q.answer).filter(Boolean).join("; "))]});
  }
  for (const c of r.calls) if (c.kind === "said" && c.t0 != null) said.push({t: c.t0, step: "c" + c.i, title: "The user spoke up", lines: ["at " + clock(c.t0), firstLine(c.input.text)]});
  const trouble = [];   // the worst check about each call, as an icon over it
  for (const g of r.checks) for (const k of g.tier === "failed" || g.tier === "flagged" ? g.calls.slice(0, 1) : []) if (r.calls[k].t0 != null) {
    const there = trouble.find((x) => x.step === "c" + k);
    if (there) { there.lines.push("also " + g.name); if (g.tier === there.tier) there.n++; }
    else trouble.push({t: r.calls[k].t0, end: r.calls[k].t1, step: "c" + k, tier: g.tier, n: 1, title: g.name + (g.tier === "failed" ? " failed here" : " is flagged here"), lines: [broken(g.detail)]});
  }
  const byScript = r.calls.filter((c) => r.phases[c.phase] && scripted(r.phases[c.phase].operator)).length, unmade = r.calls.filter((c) => c.outcome === "not made").length;
  const top = r.agents ? "orchestrator" : "Agent", peak = r.agents ? peakOf(r) : null;
  const rows = [{name: said.length ? top + " and user" : top, sub: [plural(r.calls.length - unmade, "call"), peak, byScript && byScript < r.calls.length && byScript + " by the script", unmade && unmade + " not made", said.length && plural(said.length, "answer")].filter(Boolean).join(", "),
    title: "Every call the agent made" + (said.length ? "; a diamond is where the user answered" : ""), items: calls, said, trouble, lanes: lanes(calls)}, ...agentRows(r)];

  const commands = r.tracks.filter((x) => x.kind === "command" && x.stretches.length);
  const works = commands.map((x) => ({t0: x.stretches[0].t0, t1: x.stretches[0].t1, open: !x.end, cls: "work", step: stepAt(x.facts.calls[0]), labels: [firstLine(x.facts.command), (room) => cutTo(firstLine(x.facts.command), room), firstLine(x.facts.command).split(" ")[0] + " …"],
    title: firstLine(x.facts.command) || "A command", lines: [clock(x.stretches[0].t0) + " to " + (x.end ? clock(x.stretches[0].t1) : "the end of the run, not collected") + " (" + span(x.stretches[0].t1 - x.stretches[0].t0) + ")",
      x.facts.on ? "on " + x.facts.on : null, x.facts.exit_code == null ? null : "exit " + x.facts.exit_code, x.facts.calls.length > 1 ? "run_shell, then " + plural(x.facts.calls.length - 1, "poll_task call") : null]}));
  const failed = commands.filter((x) => x.facts.exit_code).length;
  const work = {name: "Commands", sub: plural(works.length, "command") + " on compute" + (failed ? ", " + failed + " not exit 0" : ""), title: "Each command on the compute nodes, from its call to the answer that says it is over", items: works, lanes: lanes(works)};

  const rank = (x) => ["login", "block"].indexOf(x.kind) + 1 || 3;   // the work goes under the blocks it ran on
  const others = r.tracks.filter((x) => x.kind !== "command" && x.stretches.length).sort((a, b) => rank(a) - rank(b));
  const last = others.map((x) => x.kind).lastIndexOf("block");   // the commands go under the last block they could have run on
  others.forEach((x, i) => {
    rows.push(lifeRow(r, x));
    if (x.nodes.length > FEW) rows.push(countRow(plural(x.nodes.length, "node"), "nodes by state", x.nodes.map((n) => n.stretches)));
    else for (const n of x.nodes) if (n.stretches.length) rows.push(lifeRow(r, n));
    const tasks = x.rows.filter((k) => k.t0 != null).map((k) => ({t0: k.t0, t1: k.t1 == null ? k.t0 : k.t1, cls: "work", step: stepAt(x.stretches[0].call), state: "work",
      labels: ["task " + k.index + (k.exit_code ? ", exit " + k.exit_code : ""), String(k.index)], title: "Task " + k.index + ": " + k.state, lines: [clock(k.t0) + ", " + (k.wall_s == null ? "still running" : span(k.wall_s)), k.host ? "on " + k.host : null, k.exit_code == null ? null : "exit " + k.exit_code]}));
    if (tasks.length) {
      const n = lanes(tasks, 0.1 /* a start is kept to the tenth of a second */), at = "at most " + n + " at once";
      rows.push(tasks.length > FEW || n > 6 ? countRow(plural(tasks.length, "task"), at, Array.from({length: n}, (_, k) => tasks.filter((t) => t.lane === k)))
        : {name: plural(tasks.length, "task"), sub: at, title: "The batch's tasks, by their own start times", child: true, items: tasks, lanes: n});
    }
    if (i === last && works.length) rows.push(work);
  });
  if (last < 0 && works.length) rows.push(work);
  if (r.marks.length) rows.push({name: "Cluster's own log", sub: plural(r.marks.length, "entry", "entries"), title: "What the scheduler and the nodes wrote themselves", items: [], lanes: 1,
    marks: r.marks.map((m, i) => ({t: m.t, step: "m" + i, title: m.what, labels: [m.what, m.what.split(" on ")[0], m.job ? "Job cancelled" : "Program started"], lines: ["at " + clock(m.t)]}))});
  for (const row of rows) { row.top = row.said && row.said.length + row.trouble.length ? 20 : 8; row.height = row.height || row.top + row.lanes * LANE + 4; }
  return rows;
}

/* ---------- the legend: what is on the screen, and nothing else ---------- */
const LEGEND = [["call", "call"], ["call bad", "failed call"], ["call unmade", "call not made"], ["agent", "an agent it started"], ["queued", "queued or starting"], ["running", "up: it bills"], ["work", "command, task or worker"], ["free", "login node: free"],
  ["draining", "stop not confirmed"], ["lost", "lost"]];
function legend(rows, seen) {
  const at = (m) => seen(m.t, m.end == null ? m.t : m.end);
  const drawn = new Set(rows.flatMap((w) => [...w.items.filter((i) => seen(i.t0, i.t1)).map((i) => i.cls), ...(w.count ? w.count.steps.filter((s) => seen(s.t0, s.t1)).flatMap((s) => STACK.filter(([k]) => s.n[k]).map(([, cls]) => cls)) : [])]));
  const swatch = (...shape) => sv("svg", {width: 16, height: 12, viewBox: "0 0 16 12", "aria-hidden": "true"}, shape);
  return el("div", {class: "legend"}, rows[0].said.some(at) ? el("span", null, swatch(sv("path", {class: "said", d: "M8 0l6 6-6 6-6-6z"})), "user") : null,
    LEGEND.filter(([k]) => drawn.has(k)).map(([k, words]) => el("span", null, swatch(sv("rect", {class: "bar " + k, x: 1, y: 1, width: 14, height: 10, rx: 2})), words)),
    rows.some((w) => w.marks && w.marks.some(at)) ? el("span", null, swatch(sv("circle", {class: "mark", cx: 8, cy: 6, r: 4.5})), "log entry") : null,
    ["failed", "flagged"].map((tier) => rows[0].trouble.some((t) => t.tier === tier && at(t)) ? el("span", null, icon(tier === "failed" ? "failed" : "risk"), tier + " check") : null));
}

/* ---------- drawing ---------- */
/* Said in the timeline's place, and with the timeline shown: its button stays where it was. */
function noCompute(r, words, tl) {
  return el("div", {class: "nocompute"}, el("span", null, "This run used no compute."), el("span", {class: "meta"}, plural(r.calls.length, "call") + " in " + span(r.wall)),
    el("button", {class: "btn", type: "button", onclick: () => { keep({tl}); show(); }}, words));
}
function banner(r) {
  if (r.timed && !r.unread) return el("div", {class: "banner"}, noCompute(r, "Show the timeline", "1"));
  return el("div", {class: "banner"}, r.unread ? icon("none") : null, el("span", null, r.unread || "This bundle has no time stamps: its steps are in order below, and there is no timeline to draw."));
}

function timeline(r) {
  const quiet = waits(r);
  const key = el("div", {class: "key"}), axis = el("div"), plot = el("div", {class: "plot"}), labels = el("div"), zoomNote = el("span");
  const spots = [];        // what the pointer can be over: {step, t0, t1, title, lines, node}
  let rows = [], height = 0, scale = null, picked = S.step, cross = null;

  /* An agent's name opens and shuts its row, and the button that did it keeps the focus. */
  function fold(a) {
    a.shut = !a.shut;
    lay();
    draw();
    labels.children[rows.findIndex((w) => w.agent === a)].querySelector("button").focus({preventScroll: true});
  }
  function lay() {
    rows = rowsOf(r);
    height = rows.reduce((n, w) => n + w.height, 0);
    labels.replaceChildren(...rows.map((w) => el("div", {class: "track" + (w.child ? " child" : ""), style: "height:" + w.height + "px;padding-top:" + (w.height - (w.sub ? 34 : 17)) / 2 + "px" + (w.agent ? ";padding-left:" + 14 * Math.min(w.agent.depth + 1, 5) + "px" : ""), title: w.title},
      el("div", {class: "name"}, w.agent ? el("button", {class: "fold", type: "button", "aria-expanded": String(!w.agent.shut), onclick: () => fold(w.agent)}, el("span", null, w.name)) : null, w.icon ? icon(w.icon) : null, w.agent ? null : el("span", null, w.name)),
      w.sub ? el("span", {class: "sub"}, w.subIcon ? [icon(w.subIcon), " "] : null, w.sub) : null)));
  }
  lay();

  function drawAxis(marks) {
    const upper = r.phases.length > 1 || scale.pieces.some((p) => p.gap), h = upper ? 38 : 22, taken = [], out = [];
    const write = (lane, x, ...texts) => {   // centred on x, kept inside: the first that no other label is in the way of
      for (const text of texts) {
        const w = textWidth(text), at = Math.max(0, Math.min(scale.width - w, x - w / 2));
        if (taken.some((q) => q.lane === lane && at < q.x1 + 10 && q.x0 < at + w + 10)) continue;
        taken.push({lane, x0: at, x1: at + w});
        out.push(sv("text", {x: at, y: lane ? h - 6 : 13}, text));
        return;
      }
    };
    if (r.phases.length > 1) for (const p of r.phases) if (p.t >= scale.a && p.t <= scale.b) write(0, scale.x(p.t), "phase " + (p.phase + 1));
    for (const p of scale.pieces) if (p.gap) write(0, (p.x0 + p.x1) / 2, span(p.t1 - p.t0) + " folded", span(p.t1 - p.t0));
    for (const [x, t] of marks) write(1, x, clock(t));
    axis.replaceChildren(sv("svg", {width: scale.width, height: h, viewBox: "0 0 " + scale.width + " " + h, "aria-hidden": "true"}, out));
  }

  function draw() {
    const width = Math.floor(plot.clientWidth);
    if (width < 50) return;
    const [a, b] = zoomed() || [0, Math.max(1, r.wall)];
    scale = scaleOf(a, b, width, S.waits ? quiet : []);
    spots.length = 0;
    const ticks = [], step = tickStep(scale.per);
    for (const p of scale.pieces) if (!p.gap) for (let t = Math.ceil(p.t0 / step) * step; t <= p.t1; t += step) ticks.push([scale.x(t), t]);
    drawAxis(ticks);
    const under = ticks.map(([x]) => sv("line", {class: "gridline", x1: Math.round(x) + 0.5, x2: Math.round(x) + 0.5, y1: 0, y2: height}));
    const bars = [], over = [], words = [];
    const spot = (it, node) => { spots.push({...it, node}); node.dataset.spot = spots.length - 1; return node; };
    const seen = (t0, t1) => t1 >= a && t0 <= b, folds = scale.pieces.filter((p) => p.gap);

    /* a label goes in the longest part of its bar that no folded wait cuts, and only if all of it fits there */
    const inside = (texts, x0, x1, y, bar, cls) => {
      let from = x0, best = [x0, x0];
      for (const p of [...folds.filter((q) => q.x1 > x0 && q.x0 < x1), {x0: x1, x1}]) {
        if (Math.min(p.x0, x1) - from > best[1] - best[0]) best = [from, Math.min(p.x0, x1)];
        from = Math.max(from, p.x1);
      }
      const room = best[1] - best[0] - 14, text = texts.map((s) => (typeof s === "function" ? s(room) : s)).find((s) => s && room >= textWidth(s));
      if (text) words.push(sv("text", {class: cls === "running" ? "on-bill" : null, x: best[0] + 7, y: y + 4.5, "data-bar": bar, "pointer-events": "none"}, text));
      return text;
    };
    /* what found no room in its bar goes after it, up to the next thing in its lane, or before it where only that is free.
       Those that matter most choose first. It keeps three times as far from the next thing as from its own. */
    const beside = (left, taken) => {
      taken.push(...r.phases.slice(1).map((p) => [scale.x(p.t) - 1, scale.x(p.t) + 1]));
      const free = (x0, x1) => !taken.some((q) => x0 < q[1] && q[0] < x1) && !folds.some((p) => x0 < p.x1 && p.x0 < x1);
      for (const it of left.sort((p, q) => p.first - q.first || p.x0 - q.x0)) for (const text of it.texts.filter((s) => s && typeof s === "string")) {
        const w = textWidth(text), right = it.x1 + 7, left = it.x0 - 7 - w;
        const at = right + w <= width && free(it.x1 + 0.5, right + w + 21) ? right : !it.after && left >= 0 && free(left - 21, it.x0 - 0.5) ? left : null;
        if (at == null) continue;
        taken.push([at, at + w]);
        words.push(sv("text", {x: at, y: it.y + 4.5, "data-beside": it.bar, "pointer-events": "none"}, text));
        break;
      }
    };
    let y = 0;
    for (const w of rows) {
      under.push(sv("line", {class: "rowline", x1: 0, x2: width, y1: y + w.height - 0.5, y2: y + w.height - 0.5}));
      const byLane = Array.from({length: w.lanes}, () => ({left: [], taken: []}));
      for (const it of w.items) {
        if (!seen(it.t0, it.t1)) continue;
        const x0 = Math.min(scale.x(it.t0), width - 3), x1 = Math.max(scale.x(it.t1), x0 + 3), top = y + w.top + it.lane * LANE;
        const before = it.t0 < a ? 8 : 0, after = it.t1 > b || it.open ? 8 : 0;   // it goes on: its end is out of the drawing
        bars.push(spot(it, sv("rect", {class: "bar " + it.cls, x: x0 - before + 0.5, y: top + 0.5, width: Math.max(2, x1 - x0 - 1 + before + after), height: BAR - 1, rx: Math.min(4, (x1 - x0) / 3)})));
        const texts = it.long && (before || it.t1 > b) ? it.labels.map((s) => s && s.replace(it.long, it.long + " in all")) : it.labels, lane = byLane[it.lane];
        lane.taken.push([x0, x1]);
        const told = inside(texts, x0, x1, top + BAR / 2, spots.length - 1, it.cls), rest = {x0, x1, y: top + BAR / 2, bar: spots.length - 1, first: it.first == null ? 1 : it.first};
        if (!told) lane.left.push({...rest, texts});
        else if (it.tail && !told.includes(it.tail) && it.t1 <= b) lane.left.push({...rest, texts: [it.tail], after: true});   // how it ended, where the bar was too short to say
      }
      for (const {left, taken} of byLane) beside(left, taken);
      if (w.count) for (const s of w.count.steps) {
        if (!seen(s.t0, s.t1)) continue;
        const full = w.height - 16, x0 = scale.x(s.t0), x1 = Math.max(scale.x(s.t1), x0 + 1), here = STACK.filter(([k]) => s.n[k]);
        const heights = here.map(([k]) => Math.max(6, s.n[k] * full / w.count.most));   // two of 96 are still to be seen: the tallest gives way
        heights[heights.indexOf(Math.max(...heights))] -= Math.max(0, heights.reduce((a, b) => a + b, 0) - full);
        let base = y + w.height - 8;
        for (const [i, [, cls]] of here.entries()) {
          const h = heights[i];
          bars.push(spot({t0: s.t0, t1: s.t1, title: here.map(([q]) => s.n[q] + " " + (STATE_WORDS.node[q] || "running")).join(", "), lines: [clock(s.t0) + " to " + clock(s.t1)]},
            sv("rect", {class: "bar count " + cls, x: x0, y: base - h, width: x1 - x0, height: h})));
          if (h >= 17) inside([s.n[here[i][0]] + " " + (STATE_WORDS.node[here[i][0]] || "running"), String(s.n[here[i][0]])], x0, x1, base - h / 2, spots.length - 1, cls);
          base -= h;
        }
      }
      for (const m of w.said || []) if (seen(m.t, m.t)) {
        const x = Math.max(6, Math.min(width - 6, scale.x(m.t)));
        over.push(spot(m, sv("path", {class: "said", d: "M" + x + " " + (y + 4) + "l6 6-6 6-6-6z"})));
      }
      for (const m of w.trouble || []) if (seen(m.t, m.end == null ? m.t : m.end)) {
        let x = Math.max(8, Math.min(width - 8, (scale.x(m.t) + scale.x(m.end == null ? m.t : m.end)) / 2));
        const near = w.said.map((s) => scale.x(s.t)).find((s) => Math.abs(s - x) < 14);
        if (near != null) x = Math.max(8, near - 14);
        const at = "M" + x + " " + (y + 10);
        over.push(spot(m, sv("g", {class: "trouble"}, m.tier === "failed" ? sv("circle", {cx: x, cy: y + 10, r: 6.5}) : sv("path", {class: "tri", d: at + "m0-7l7.5 13h-15z"}),
          sv("path", {class: "sign", d: at + (m.tier === "failed" ? "m-2.5-2.5l5 5m0-5l-5 5" : "m0-2.5v3.6m0 2.4v.1")}))));
        if (m.n > 1 && x + 20 < width && !w.said.some((s) => Math.abs(scale.x(s.t) - x - 13) < 12)) words.push(sv("text", {x: x + 9, y: y + 14.5, "pointer-events": "none"}, "×" + m.n));
      }
      const dots = (w.marks || []).filter((m) => seen(m.t, m.t)).map((m) => {
        const x = Math.max(6, Math.min(width - 6, scale.x(m.t)));
        over.push(spot(m, sv("circle", {class: "mark", cx: x, cy: y + w.height / 2, r: 5})));
        return {texts: m.labels, x0: x - 6, x1: x + 6, y: y + w.height / 2, bar: spots.length - 1, first: 1};
      });
      beside(dots, dots.map((d) => [d.x0, d.x1]));
      y += w.height;
    }
    for (const p of r.phases.slice(1)) if (p.t > a && p.t < b) under.push(sv("line", {class: "phase", x1: scale.x(p.t), x2: scale.x(p.t), y1: 0, y2: height}));
    for (const p of scale.pieces) if (p.gap) {
      const n = Math.ceil(height / 8), edge = (x) => "M" + x + " 0" + Array.from({length: n}, (_, i) => "l" + (i % 2 ? -4 : 4) + " 8").join("");
      over.unshift(sv("rect", {class: "gap", x: p.x0 + 3, y: 0, width: BREAK - 6, height}), sv("path", {class: "zig", d: edge(p.x0 + 2)}), sv("path", {class: "zig", d: edge(p.x1 - 6)}));
    }
    cross = sv("line", {class: "cross", y1: 0, y2: height, visibility: "hidden", "pointer-events": "none"});
    plot.replaceChildren(sv("svg", {width, height, viewBox: "0 0 " + width + " " + height, role: "img", "aria-label": "Timeline of " + span(r.wall) + ": " + rows.map((w) => w.name).join(", ") + ". The story below has every step."},
      sv("defs", null, sv("pattern", {id: "hatch", width: 7, height: 7, patternUnits: "userSpaceOnUse", patternTransform: "rotate(45)"},
        sv("rect", {class: "hatch-bg", width: 7, height: 7}), sv("line", {class: "hatch-line", x1: 0, x2: 0, y1: 0, y2: 7}))), under, bars, over, words, cross));
    const z = zoomed();
    zoomNote.replaceChildren(...(z ? [clock(z[0]) + " to " + clock(z[1]) + " ", el("button", {class: "linkbtn", type: "button", onclick: () => zoom(null, null)}, "Show all")] : ["Drag across the timeline to zoom in"]));
    rows.forEach((w, i) => labels.children[i].classList.toggle("away", !!z && ![...w.items, ...(w.count ? w.count.steps : [])].some((it) => seen(it.t0, it.t1)) && !(w.marks || []).some((m) => seen(m.t, m.t))));
    const inView = quiet.filter(([g0, g1]) => g0 >= a && g1 <= b).length;
    if (foldBox) { foldBox.lastChild.textContent = "Fold waits (" + (z && !inView ? "none here" : folds.length && folds.length < inView ? "the " + folds.length + " longest of " + inView : inView) + ")"; foldBox.firstChild.disabled = !inView; }
    key.replaceChildren(legend(rows, seen));
    ring();
  }

  function mark(cls, step) { for (const s of spots) s.node.classList.toggle(cls, !!step && s.step === step); }
  /* round what is picked, in the colour the story gives the same step */
  function ring() {
    const svg = plot.firstChild;
    if (!svg) return;
    svg.querySelectorAll(".ring").forEach((e) => e.remove());
    for (const s of spots) if (picked && s.step === picked && !s.node.matches(".trouble")) {
      const q = s.node.getBBox();
      svg.append(sv("rect", {class: "ring", x: q.x - 3.5, y: q.y - 3.5, width: q.width + 7, height: q.height + 7, rx: 6}));
    }
  }
  function crossAt(t) {
    if (!cross) return;
    if (t == null || t < scale.a || t > scale.b) { cross.setAttribute("visibility", "hidden"); return; }
    cross.setAttribute("x1", scale.x(t)); cross.setAttribute("x2", scale.x(t)); cross.setAttribute("visibility", "visible");
  }

  /* the pointer: over the plot it reads a time; dragged, it takes a stretch of it */
  let from = null, box = null;
  const spotAt = (e) => { const n = e.target.closest("[data-spot]"); return n ? spots[n.dataset.spot] : null; };
  const xOf = (e) => Math.max(0, Math.min(scale.width, e.clientX - plot.getBoundingClientRect().left));
  plot.addEventListener("pointerdown", (e) => { if (e.button === 0 && scale) from = xOf(e); });
  plot.addEventListener("pointermove", (e) => {
    if (!scale) return;
    const x = xOf(e);
    if (from != null && (box || Math.abs(x - from) > 5)) {
      if (!box) { box = sv("rect", {class: "brush", y: 0, height}); plot.firstChild.append(box); plot.setPointerCapture(e.pointerId); }
      box.setAttribute("x", Math.min(x, from)); box.setAttribute("width", Math.abs(x - from));
      tip(e, clock(scale.t(Math.min(x, from))) + " to " + clock(scale.t(Math.max(x, from))), []);
      return;
    }
    const s = spotAt(e);
    crossAt(scale.t(x));
    tip(e, s ? s.title : clock(scale.t(x)), s ? s.lines : []);
    hover(s && s.step ? s.step : OPEN_RUN.story.at(scale.t(x)), "timeline");
  });
  const leave = () => { crossAt(null); tip(null); hover(null, "timeline"); };
  plot.addEventListener("pointerleave", leave);
  plot.addEventListener("pointercancel", () => { from = null; if (box) box.remove(); box = null; leave(); });
  plot.addEventListener("pointerup", (e) => {
    if (box) { const ends = [from, xOf(e)].sort((p, q) => p - q).map((x) => scale.t(x)); box.remove(); box = null; if (ends[1] - ends[0] >= 0.5) zoom(...ends); }
    else if (from != null) { const s = spotAt(e); if (s && s.step) pick(s.step, "timeline"); }
    from = null;
  });
  plot.addEventListener("dblclick", () => { if (zoomed()) zoom(null, null); });

  const foldBox = quiet.length ? el("label", null, el("input", {type: "checkbox", onchange: (e) => { keep({waits: e.target.checked ? "1" : ""}); draw(); }}), "Fold waits (" + quiet.length + ")") : null;
  if (foldBox) foldBox.firstChild.checked = !!S.waits;
  const node = el("section", {class: "pane tl", "aria-label": "Timeline"},
    el("div", {class: "tl-ctl"}, r.compute.state === "none" ? noCompute(r, "Hide the timeline", "") : null, foldBox, zoomNote, key),
    el("div", {class: "tl-scroll"}, el("div", {class: "tl-grid tl-axis"}, el("div", {class: "corner"}, "Time since it began"), axis), el("div", {class: "tl-grid"}, labels, plot), bigTables(r)));
  new ResizeObserver(() => { if (!scale || Math.floor(plot.clientWidth) !== scale.width) draw(); }).observe(plot);
  return {node, draw, pick: (step) => { picked = step; ring(); },
    hover: (step) => { mark("hot", step); const s = spots.find((q) => q.step === step); crossAt(s ? (s.t == null ? s.t0 : s.t) : null); }};
}

/* What was drawn as a count, one row each: a large swarm's nodes, a large batch's tasks. */
function bigTables(r) {
  const table = (title, heads, rows) => el("details", {class: "more"}, el("summary", null, title), el("div", {class: "tablebox"}, el("table", {class: "t"},
    el("thead", null, el("tr", null, heads.map((h) => el("th", {scope: "col"}, h)))), el("tbody", null, rows.map((cells) => el("tr", null, cells.map((c) => el("td", {class: "num"}, c == null ? NONE : c))))))));
  const inState = (n, ...states) => span(n.stretches.filter((s) => states.includes(s.state)).reduce((t, s) => t + s.t1 - s.t0, 0));
  return r.tracks.flatMap((x) => [
    x.nodes.length > FEW ? table("All " + x.nodes.length + " nodes of " + x.id, ["Node", "Host", "Last worker", "Last state", "At work", "No worker"],
      x.nodes.map((n) => [n.id, n.facts.host, n.facts.worker, n.facts.last, inState(n, "running"), inState(n, "idle")])) : null,
    x.rows.length > FEW ? table("All " + x.rows.length + " tasks of " + x.id, ["Task", "State", "Host", "Began", "Took", "Exit"],
      x.rows.map((k) => [k.index, k.state, k.host, k.t0 == null ? null : clock(k.t0), k.wall_s == null ? null : span(k.wall_s), k.exit_code])) : null]);
}
