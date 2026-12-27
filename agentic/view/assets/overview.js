/* overview.js: every run on the page as one table, with its filters, and the facilities' state above it. */

/* ---------- the facilities ---------- */
const LEVELS = {connects: "Connects", runs: "Runs a command", full: "Full set"};   // a level that is not here is shown by its own name
let matrixOpen = false;   // kept while the page is: choosing a route draws it anew

/* Its stop was not confirmed, and no bill was read since, which only a job that is over has. */
function unended(p) { return p.release === "draining" && !p.billed; }
function proofCell(p) {
  if (!p) return el("td", {class: "nw"}, chip("none", "Not tried"));
  const later = p.skipped && String(p.skipped.reason || "").replace(/^\w+: /, "");   // "runs: not configured": the column says the level
  const [kind, words] = p.result === "pass" ? ["ok", "Passed"] : p.result === "failed" ? ["failed", "Failed"] : ["none", String(p.result)];
  const cost = p.spend ? (p.billed ? "" : "at most ") + Number(p.spend.toPrecision(3)) + (p.unit ? " " + p.unit : "") : null;
  return el("td", {title: [p.reason, p.commit && "commit " + p.commit].filter(Boolean).join(" · ")}, chip(kind, words),
    el("span", {class: "sub nw"}, [p.at && ago(p.at), p.version, cost].filter(Boolean).join(" · ")),
    unended(p) ? el("span", {class: "sub nw"}, icon("risk"), " its stop was not confirmed") : null,
    p.skipped ? el("span", {class: "sub"}, "tried again " + (p.skipped.at ? ago(p.skipped.at) : "since") + ", and skipped" + (later ? ": " + later : "")) : null);
}
function matrix() {
  const all = DATA.facilities;
  if (!all.length) return el("p", {class: "meta"}, "Facilities: their state is not in this checkout. ", el("code", null, "git fetch origin facility-status"), " brings it.");
  const routes = all.flatMap((f) => Object.entries(f.routes).map(([name, proofs]) => ({f, name, proofs})));
  const tried = new Set(routes.flatMap((r) => Object.keys(r.proofs).filter((l) => r.proofs[l]))), named = Object.keys(LEVELS).filter((l) => tried.has(l));
  const levels = [...named, ...[...tried].filter((l) => !own(LEVELS, l))], proofs = routes.flatMap((r) => levels.map((l) => r.proofs[l]).filter(Boolean));
  const failed = proofs.filter((p) => p.result === "failed").length, at = proofs.map((p) => p.at).filter(Boolean).sort((a, b) => a - b);
  const newest = at.length && ago(at[at.length - 1]), oldest = at.length && ago(at[0]), unsure = proofs.filter(unended).length;
  const top = named[named.length - 1];
  const reached = top ? routes.filter((r) => r.proofs[top] && r.proofs[top].result === "pass").length : 0, untried = routes.filter((r) => !levels.some((l) => r.proofs[l])).length;
  const line = [plural(all.length, "facility", "facilities"), top && reached + " of " + plural(routes.length, "route") + " passed “" + LEVELS[top].toLowerCase() + "”",
    failed ? failed + " failed" : "none failed", untried && untried + " not tried", newest && "last tried " + (newest === oldest ? newest : newest.replace(/ ago$/, "") + " to " + oldest)].filter(Boolean).join(" · ");
  const row = (r, i) => {
    const on = S.facility === r.f.id && S.route === r.name, runs = on ? {facility: "", route: ""} : {facility: r.f.id, route: r.name};
    const choose = (e) => { if (e.metaKey || e.ctrlKey) return; e.preventDefault(); go(runs); document.querySelector(".filters").scrollIntoView({block: "center"}); };
    return el("tr", {class: "click" + (on ? " on" : ""), onclick: choose, title: on ? "Show every run again" : "Show this route's runs in the table below"},
      el("td", {class: "nw"}, i && routes[i - 1].f === r.f ? el("span", {class: "sr"}, r.f.name) : el("b", null, r.f.name)), el("td", {class: "nw"}, r.f.scheduler || el("span", {class: "muted"}, "not known")),
      el("td", null, el("a", {href: hash(runs), "aria-current": on ? "true" : null}, r.name)), levels.map((l) => proofCell(r.proofs[l])), el("td", {class: "muted"}, r.f.needs[r.name] || NONE));
  };
  return el("details", {class: "matrix", open: matrixOpen, ontoggle: (e) => { matrixOpen = e.target.open; }}, el("summary", null, el("b", null, "Facilities, live "), el("span", {class: "muted"}, line),
      unsure ? el("span", {class: "after"}, icon("risk"), " " + plural(unsure, "stop") + " not confirmed") : null),
    el("div", {class: "tablebox"}, el("table", {class: "t"},
      el("thead", null, el("tr", null, ["Facility", "Scheduler", "Route", ...levels.map((l) => (own(LEVELS, l) ? LEVELS[l] : l)), "What it needs"].map((h) => el("th", {scope: "col"}, h)))),
      el("tbody", null, routes.map(row)))),
    el("p", {class: "note meta"}, "As live/ last left it, read from " + DATA.facilitySource + "."));
}

/* ---------- the runs ---------- */
function facetOf(r, k) { return (k === "verdict" ? verdict(r.verdict)[1] : r[k]) || NONE; }
function matching(but) { return DATA.runs.filter((r) => FACETS.every(([k]) => k === but || !S[k] || facetOf(r, k) === S[k])); }

/* Each list counts the runs the other lists leave, so that a choice never leads to an empty table unseen. */
function filters(shown) {
  const lists = FACETS.map(([k, label]) => {
    const n = new Map();
    for (const r of matching(k)) n.set(facetOf(r, k), (n.get(facetOf(r, k)) || 0) + 1);
    if (S[k] && !n.has(S[k])) n.set(S[k], 0);
    const pickOne = el("select", {class: S[k] ? "on" : null, onchange: (e) => go({[k]: e.target.value})}, el("option", {value: ""}, "All"),
      [...n].sort((a, b) => a[0].localeCompare(b[0])).map(([v, c]) => el("option", {value: v}, v + " (" + c + ")")));
    pickOne.value = S[k];
    return el("label", null, label, pickOne);
  });
  const none = FACETS.every(([k]) => !S[k]);
  return el("div", {class: "filters", role: "group", "aria-label": "Filters"}, lists,
    el("button", {class: "btn", type: "button", disabled: none, onclick: () => go(Object.fromEntries(FACETS.map(([k]) => [k, ""])))}, "Reset"),
    el("span", {class: "count meta"}, shown.length === DATA.runs.length ? plural(shown.length, "run") : shown.length + " of " + plural(DATA.runs.length, "run")));
}

/* Why, in a line: [words, what follows them however short the room, an icon before them]. */
function why(r) {
  const bad = r.checks.filter((c) => c.tier === "failed");
  if (bad.length) return [bad[0].name, bad.length > 1 ? " and " + (bad.length - 1) + " more" : null];
  if (r.why) return [r.why];
  const flagged = r.checks.filter((c) => c.tier === "flagged").length;
  return flagged ? [flagged + " flagged", null, icon("risk")] : null;
}
function worrying(r) { return ["draining", "left"].includes(r.compute.state) || r.compute.lost; }   // it may bill still, or nodes of it were lost
const SHOWN_FIRST = ["FAILED", "SETUP FAILED", "INFRA", "RATE_LIMITED", "INTERRUPTED", "NOT RECORDED"];
const COLUMNS = [["Run", "20%"], ["Verdict", "18%"], ["Facility and route", "13%"], ["Operator and model", "17%"], ["Compute", "14%"], ["Spend", "10%", "r"], ["Took", "8%", "r"]];

function ledger(rows) {
  const byVerdict = S.sort === "verdict";
  const rank = (r) => { const at = SHOWN_FIRST.indexOf(r.verdict); return at < 0 ? SHOWN_FIRST.length : at; };
  const sorted = byVerdict ? [...rows].sort((a, b) => rank(a) - rank(b)) : rows;
  const line = (text, cls) => el("span", {class: (cls ? cls + " " : "") + "clip", title: text}, text);
  const heading = ([name, width, cls]) => el("th", {scope: "col", class: cls, style: "width:" + width},
    name === "Verdict" ? el("button", {class: "sortable", type: "button", title: "Failures first, or the newest first", onclick: () => go({sort: byVerdict ? "" : "verdict"})},
      byVerdict ? "Verdict, failures first ▾" : "Verdict") : name + (name === "Run" && !byVerdict ? ", newest first" : ""));
  return el("div", {class: "tablebox"}, el("table", {class: "t runs"}, el("thead", null, el("tr", null, COLUMNS.map(heading))),
    el("tbody", null, sorted.map((r) => {
      const [kind, words] = verdict(r.verdict), open = {run: r.id}, said = why(r), [used, left] = r.compute.label.split(" · "), [amount, unit] = spend(r);
      return el("tr", {class: "click", onclick: (e) => { if (!e.target.closest("a")) go(open); }},
        el("td", null, el("a", {class: "run clip", href: hash(open), title: r.what}, r.scenario), line(when(r.at, "2-digit"), "sub")),
        el("td", null, chip(kind, words), said ? el("span", {class: "sub pair"}, said[2], line(said[0]), said[1] ? el("span", null, said[1]) : null) : null),
        el("td", null, line(place(r)), line(r.route ? r.route + " route" : NONE, "sub")),
        el("td", null, line(r.operator || NONE), model(r) || r.persona ? line([model(r), r.persona].filter(Boolean).join(" · "), "sub") : null),
        el("td", null, line(used), left ? el("span", {class: "sub clip", title: left}, worrying(r) ? [icon("risk"), " "] : null, left) : null),
        el("td", {class: "r num"}, line(amount, unit ? null : "muted"), unit ? line(unit, "sub") : null),
        el("td", {class: "r num nw"}, r.wall == null ? NONE : span(r.wall)));
    }))), sorted.length ? null : el("p", {class: "empty muted"}, DATA.runs.length ? "No run matches these filters." : "No run is stored in " + DATA.runsDir + "."));
}

function overview() {
  const shown = matching(null), count = (v) => DATA.runs.filter((r) => r.verdict === v).length;
  const failed = count("FAILED"), passed = count("OK"), other = DATA.runs.length - failed - passed;
  const which = DATA.asked ? plural(DATA.runs.length, "run") : DATA.stored > DATA.runs.length ? "The newest " + DATA.runs.length + " of " + plural(DATA.stored, "run") : plural(DATA.runs.length, "run");
  return [el("header", {class: "top"}, el("h1", null, "hpc-bridge test runs"), el("span", {class: "meta"}, DATA.runsDir + " · read " + when(DATA.made) + (DATA.commit ? " at " + DATA.commit : "")),
    el("div", {class: "right"}, themeButton())),
  el("main", {class: "wrap"}, el("p", {class: "lead"}, which + ": " + [passed + " passed", failed + " failed", other ? other + " without a verdict" : null].filter(Boolean).join(", ") + "."),
    matrix(), filters(shown), ledger(shown))];
}
