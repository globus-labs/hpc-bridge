/* story.js: the run read from its start to its end: what was asked, what the agent said and did, what the user answered,
   and what the checks made of it, each check at the step it is about. The failures are open; what passed is one line. */

/* ---------- text a model wrote ---------- */
/* **bold** and `code` in one line of it. An empty pair of backquotes is no code: it does not open one either. */
function inline(line) {
  return line.split(/(\*\*[^*]+\*\*|``|`[^`]+`)/).map((s) => (s.length > 4 && s.startsWith("**") && s.endsWith("**") ? el("b", null, s.slice(2, -2))
    : s.length > 2 && s.startsWith("`") && s.endsWith("`") ? el("code", null, s.slice(1, -1)) : s));
}
/* The little Markdown the agents write (headings, lists, bold, code, tables) as elements; the rest as it stands. */
function prose(text) {
  const out = [], lines = String(text).trim().split("\n"), cells = (l) => l.trim().replace(/^\||\|$/g, "").split("|").map((c) => c.trim());
  for (let i = 0; i < lines.length; i++) {
    if (/^\s*\|.*\|\s*$/.test(lines[i]) && /^\s*\|[\s:|-]+\|\s*$/.test(lines[i + 1] || "")) {
      const head = cells(lines[i]), rows = [];
      for (i += 2; i < lines.length && /^\s*\|.*\|\s*$/.test(lines[i]); i++) rows.push(cells(lines[i]));
      i--;
      out.push(el("div", {class: "tablebox", style: "white-space:normal;width:fit-content;max-width:100%"}, el("table", {class: "t"}, el("thead", null, el("tr", null, head.map((c) => el("th", null, inline(c))))),
        el("tbody", null, rows.map((r) => el("tr", null, r.map((c) => el("td", null, inline(c)))))))));
      continue;
    }
    const heading = lines[i].match(/^#{1,6}\s+(.*)/);
    const code = /^(?: {4}|\t)\s*[^\s*-]/.test(lines[i]);   // a line set in by four is a command
    out.push(heading ? el("b", null, inline(heading[1])) : code ? el("code", null, lines[i]) : inline(lines[i].replace(/^(\s*)[-*]\s+/, "$1• ")), "\n");
  }
  const box = el("div", {class: "prose"}, out);
  if (lines.length <= 14 && text.length < 1500) return box;
  box.classList.add("short");
  const more = el("button", {class: "linkbtn", type: "button", onclick: () => { more.textContent = box.classList.toggle("short") ? "Show all of it" : "Show less"; }}, "Show all of it");
  return el("div", null, box, more);
}

/* ---------- the parts of a step ---------- */
function raw(title, make) {   // what is inside is made when it is first opened
  const d = el("details", {class: "raw", ontoggle: () => { if (d.open && d.childElementCount === 1) d.append(make()); }}, el("summary", null, title));
  return d;
}
function pretty(x) { return el("pre", null, JSON.stringify(x, null, 2)); }

const OUTCOMES = {"failed": ["failed", "failed"], "not made": ["none", "the call was not made"], "held back": ["none", "held back by the test's spend guard"], "unanswered": ["none", "never answered"]};
function callHead(c) {
  const exit = c.result && c.result.exit_code;
  return [own(OUTCOMES, c.outcome) ? chip(...OUTCOMES[c.outcome]) : null, c.shape && c.outcome !== "not made" ? el("span", {class: "tag"}, c.shape) : null, exit ? el("span", {class: "tag"}, "exit " + exit) : null];
}
function callBody(c) {
  const lines = c.output ? c.output.trimEnd().split("\n") : [];
  return [c.kind === "ask" || !c.summary ? null : el("p", null, c.summary),
    c.command ? el("pre", {class: "cmd", tabindex: 0, "aria-label": "The command"}, c.command) : null,
    lines.length && lines.length <= 4 ? el("pre", {class: "cmd", tabindex: 0, "aria-label": "Its output"}, c.output.trimEnd()) : null,
    el("div", {class: "raws"}, lines.length > 4 ? raw("Output, " + lines.length + " lines", () => el("pre", null, c.output)) : null,
    c.notice ? raw("Notice", () => el("div", {class: "box"}, prose(c.notice))) : null,
    raw("Input and answer", () => el("div", null, pretty(c.input), c.result == null ? el("p", {class: "muted"}, "No answer.") : pretty(c.result))))];
}
/* The questions of an AskUserQuestion call, each with what the user chose. */
function questions(d, c) {
  const asked = d ? d.asked : (Array.isArray(c.input.questions) ? c.input.questions : []).map((q) => ({question: q && q.question, options: [], answer: null}));
  return el("dl", {class: "qa"}, asked.map((q) => [el("dt", null, inline(q.question || "(no question)")), q.options.length ? el("div", {class: "options"}, "Offered: " + q.options.join(" · ")) : null,
    el("dd", null, q.answer ? [el("span", {class: "said-by"}, "User: "), Array.isArray(q.answer) ? q.answer.join(", ") : String(q.answer)] : el("span", {class: "muted"}, "No answer was given"))]));
}
function callout(g, first) {
  const kind = g.tier === "failed" ? "failed" : g.tier === "flagged" ? "risk" : "none";
  if (!first) return el("p", {class: "meta"}, icon(kind), " " + g.name + " names this call too");
  return el("div", {class: "callout " + g.tier}, icon(kind), el("div", null, el("b", null, g.name), g.tier === "flagged" ? el("span", {class: "muted"}, " (flagged, not counted in the verdict)") : null, el("p", {class: "detail"}, broken(g.detail))));
}

/* ---------- the story ---------- */
function story(r) {
  const steps = [];   // {id, t0, t1, node}, and `near`: its time, or that of the step before one that has none
  const bad = r.checks.filter((g) => g.tier === "failed" || g.tier === "flagged");
  const list = el("ol", {class: "steps"}), parts = [];   // the headings of a chain's phases, each with the steps under it

  function step(id, t0, t1, head, body, dialogueNote, into = list) {
    const time = t0 == null ? null : [clock(t0), t1 != null && t1 - t0 >= 0.95 ? el("span", null, span(t1 - t0)) : null];
    const node = el("li", {class: "step", id: "step-" + id, onpointerenter: () => hover(id, "story"), onpointerleave: () => hover(null, "story")},
      el("div", {class: "when"}, time), el("div", null, el("div", {class: "head"}, el("button", {class: "pick", type: "button", onclick: () => pick(id, "story")}, head[0]), head.slice(1), dialogueNote ? el("span", {class: "meta"}, dialogueNote) : null), body));
    const before = steps[steps.length - 1];
    steps.push({id, t0, t1: t1 == null ? t0 : t1, near: t0 == null && before ? before.near : t0, node});
    if (parts.length && id !== "end") parts[parts.length - 1].steps.push(steps[steps.length - 1]);
    into.append(node);
  }

  const cfg = [["Goal of the simulated user", r.goal], ["Persona", r.persona], ["Tokens", r.tokens.input ? r.tokens.input.toLocaleString() + " in, " + r.tokens.output.toLocaleString() + " out" : null], ["Peak input", r.peak_input_tokens == null || !r.agents ? null : r.peak_input_tokens.toLocaleString() + " tokens, by the orchestrator"], ["Commit", r.commit],
    ["Scheduler", r.scheduler], ["Model", r.model], ["Bundle", DATA.runsDir + "/" + r.id]].filter(([, v]) => v);
  step("p0", r.timed ? 0 : null, null, [r.phases.length > 1 ? "A run of " + r.phases.length + " phases" : "The task"], [r.phases.length > 1 || !r.prompt ? null : el("div", {class: "bubble"}, prose(r.prompt)),
    el("details", {class: "raw"}, el("summary", null, "Run details"), el("div", {class: "box"}, el("dl", {class: "qa", style: "margin:0"}, cfg.map(([k, v]) => [el("dt", {class: "muted"}, k), el("div", null, inline(String(v)))]))))]);

  /* the cluster's own log lines go where their time puts them, among steps that have one */
  const marks = r.marks.map((m, i) => ({...m, id: "m" + i}));
  const marksBefore = (t) => { while (marks.length && (t == null ? false : marks[0].t <= t)) { const m = marks.shift(); step(m.id, m.t, null, ["Cluster's own log"], el("p", null, m.what)); } };
  let phase = r.phases.length > 1 ? -1 : Infinity;
  const phaseUpTo = (k) => {
    while (phase < k && phase + 1 < r.phases.length) {
      const p = r.phases[++phase];
      const node = el("li", {class: "sep"}, "Phase " + (p.phase + 1) + (scripted(p.operator) ? ", made by the test's script" : p.operator ? ", driven by " + p.operator : ""));
      parts.push({steps: [], node});
      list.append(node);
      if (p.prompt) step("p" + (p.phase + 1), p.t, null, ["The task"], el("div", {class: "bubble"}, prose(p.prompt)));
    }
  };
  for (const [kind, k] of r.order) {
    if (kind === "text") {
      const x = r.texts[k];
      phaseUpTo(x.phase); marksBefore(x.t);
      step("t" + k, x.t, null, ["Agent"], prose(x.text));
    } else if (kind === "reply") {
      const d = r.dialogue[k];
      step("r" + k, d.t, null, ["User"], el("div", {class: "bubble"}, d.reply ? prose(d.reply) : el("span", {class: "muted"}, "No answer was given")),
        [d.note && d.note.replace(/^\(|\)$/g, ""), d.at ? null : "where in the run was not recorded"].filter(Boolean).join(", "));
    } else {
      const c = r.calls[k], d = r.dialogue.find((x) => x.call === k), here = bad.filter((g) => g.calls.includes(k));
      phaseUpTo(c.phase); marksBefore(c.t0);
      const name = c.kind === "ask" ? "Agent asks the user" : c.kind === "said" ? "User, unasked" : c.name;
      step("c" + k, c.t0, c.t1, [name, el("span", {class: "meta"}, "call " + k), ...(c.kind === "ask" && c.outcome === "ok" ? [] : callHead(c))],
        [here.map((g) => callout(g, g.calls[0] === k)), c.kind === "said" ? el("div", {class: "bubble"}, prose(c.input.text || "")) : c.kind === "ask" ? [questions(d, c), callBody(c)] : callBody(c)],
        d && d.scripted ? "answered by the test's script" : null);
      for (const h of r.hooks.filter((x) => x.call === k)) list.append(el("li", {class: "step"}, el("div", {class: "when"}), el("div", null, el("div", {class: "head"}, el("b", null, "The test stepped in: " + h.name), h.rc ? el("span", {class: "tag"}, "exit " + h.rc) : null),
        el("p", {class: "muted"}, h.trigger), h.out ? el("pre", {class: "cmd"}, h.out) : null)));
    }
  }
  marksBefore(Infinity);

  /* the agents that were started in the run, each with its calls in a list of its own: they ran at once, so no one order is that of the run */
  if (r.agents) {
    parts.push({steps: [], node: el("li", {class: "sep"}, "The agents that were started")});
    list.append(parts[parts.length - 1].node);
  }
  for (const [k, a] of (r.agents || []).entries()) {
    const made = el("ol", {class: "steps"}), id = "a" + k;
    step(id, a.t0, a.t1, [a.agent_id, failedAgent(a) ? chip("failed", a.outcome) : null, el("span", {class: "meta"}, [startedBy(a), ...usedBy(a)].filter(Boolean).join(" · "))],
      [a.notes.map((n) => el("p", null, icon("risk"), " " + n)), a.result ? prose(a.result) : null, a.calls.length ? el("details", {class: "raw"}, el("summary", null, plural(a.calls.length, "call")), made) : el("p", {class: "muted"}, "No call of it is recorded.")]);
    steps[steps.length - 1].near = a.t0;   // one with no time is no later than the last step: a zoom leaves it
    for (const c of a.calls) step(id + "c" + c.i, c.t0, c.t1, [c.name, el("span", {class: "meta"}, a.agent_id + ", call " + c.i), ...callHead(c)], callBody(c), null, made);
  }

  /* after the run: the checks about all of it, and those that passed */
  const loose = bad.filter((g) => !g.calls.length), skipped = r.checks.filter((g) => g.tier === "skipped"), passed = r.checks.filter((g) => g.tier === "passed");
  const lines = (gs) => el("ul", {class: "passed"}, gs.map((g) => el("li", null, el("b", null, g.name), el("span", {class: "muted"}, " " + (g.detail === "ok" ? "" : broken(g.detail))))));
  const passedBox = passed.length ? el("details", {class: "raw", id: "passed"}, el("summary", null, plural(passed.length, "check") + " passed"), el("div", {class: "box", style: "max-height:none"}, lines(passed))) : null;
  const end = r.dialogue.filter((d) => d.kind === "conclude" && d.note);
  step("end", r.wall, null, ["After the run"], [end.map((d) => el("p", null, el("span", {class: "muted"}, "How the simulated user left it: "), d.note.replace(/^\((?:concluded: )?|\)$/g, ""))), r.unread ? el("p", null, r.unread) : null, loose.map((g) => callout(g, true)),
    r.checks.length ? null : el("p", {class: "muted"}, "No check is recorded for this run."),
    skipped.length ? el("details", {class: "raw"}, el("summary", null, plural(skipped.length, "check") + " skipped"), el("div", {class: "box"}, lines(skipped))) : null, passedBox]);

  const outside = el("p", {class: "outside", hidden: true});
  const node = el("section", {class: "pane story", "aria-label": "Story", tabindex: -1}, outside, list);
  const find = (id) => steps.find((s) => s.id === id);
  let hot = null, sel = null;
  return {node,
    pick(id, scroll) {
      if (sel) sel.node.classList.remove("sel");
      sel = find(id) || null;
      if (!sel) return;
      sel.node.classList.add("sel");
      for (let up = sel.node; up !== node; up = up.parentElement) {   // a call of a started agent is in that agent's own step
        if (up.tagName === "DETAILS") up.open = true;
        if (scroll) up.hidden = false;
      }
      if (scroll) node.scrollTop += sel.node.getBoundingClientRect().top - node.getBoundingClientRect().top - 12;
    },
    hover(id) { if (hot) hot.node.classList.remove("hot"); hot = find(id) || null; if (hot) hot.node.classList.add("hot"); },
    at(t) { let last = null; for (const s of steps) if (s.t0 != null && s.t0 <= t && s.id[0] !== "a") last = s; return last && last.id; },   // the run's own step that was under way at `t`
    passed() { if (passedBox) passedBox.open = true; pick("end"); },
    zoom() {
      const z = zoomed();
      let shown = 0;
      const away = (from, to) => !!z && from != null && (to < z[0] || from > z[1]);
      for (const s of steps) { s.node.hidden = away(s.near, s.t1 == null ? s.near : s.t1); if (!s.node.hidden) shown++; }
      for (const p of parts) p.node.hidden = !!z && p.steps.every((s) => s.node.hidden);
      outside.hidden = !z || shown === steps.length;
      outside.replaceChildren(shown + " of " + plural(steps.length, "step") + (shown === 1 ? " is" : " are") + " in the stretch of time the timeline shows. ", el("button", {class: "linkbtn", type: "button", onclick: () => zoom(null, null)}, "Show all"));
    }};
}
