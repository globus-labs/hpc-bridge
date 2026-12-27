// The node telemetry page run in jsdom (tests/test_dashboard_billing.py; adapted from the readiness review's probe).
// Usage: node dashboard_dom.js <path to the jsdom package> <page.html>. No network: the page is inline, no resource is
// loaded; the canvas is a no-op. Prints one JSON object: the errors, the summary line, the overview's rows (the
// ended-not-confirmed group's too, `gone`), each one's page text (opened by the URL hash, as a click does) and its
// chart's node rows, its first node's own part (`node`), the legend each page drew, and the footer.
const {JSDOM, VirtualConsole} = require(process.argv[2]);
const fs = require("fs");
const html = fs.readFileSync(process.argv[3], "utf8");
const errors = [];
const vc = new VirtualConsole();
vc.on("jsdomError", (e) => { if (!/Not implemented/.test(String(e.message))) errors.push("jsdomError: " + (e.stack || e.message)); });
vc.on("error", (e) => errors.push("console.error: " + e));
const noop = () => {};
const ctx = () => new Proxy({}, {get: (t, k) => (k in t ? t[k] : (k === "createPattern" ? () => ({setTransform: noop}) : noop)),
                                 set: (t, k, v) => { t[k] = v; return true; }});
const dom = new JSDOM(html, {
  runScripts: "dangerously", pretendToBeVisual: true, virtualConsole: vc, url: "http://127.0.0.1:8765/",
  beforeParse(w) {
    w.HTMLCanvasElement.prototype.getContext = function () { return ctx(); };
    w.matchMedia = () => ({matches: false, addEventListener: noop});
    w.DOMMatrix = class { scale() { return this; } };
    w.CSS = {escape: (s) => String(s).replace(/["\\]/g, "\\$&")};
    w.scrollTo = noop;
    w.addEventListener("error", (e) => errors.push("window.error: " + ((e.error && e.error.stack) || e.message)));
  },
});
const w = dom.window, doc = w.document;
const text = (el) => (el ? el.textContent.replace(/\s+/g, " ").trim() : null);
const out = {fleetline: text(doc.querySelector(".fleetline")), footer: text(doc.querySelector(".foot")),
             clear: text(doc.querySelector("details.unconfirmed .clear")),
             holders: [...doc.querySelectorAll("tr.jrow")].map((r) => ({id: r.getAttribute("data-h"), text: text(r),
                                                                        gone: !!r.closest("details.unconfirmed")})),
             drawers: {}, lead: {}, legends: {}, rows: {}, node: {}};
const go = (hash) => { w.location.hash = hash; w.dispatchEvent(new w.HashChangeEvent("hashchange")); };
for (const h of out.holders) {
  go("h=" + encodeURIComponent(h.id));
  out.drawers[h.id] = text(doc.querySelector(".drawer"));
  out.lead[h.id] = text(doc.querySelector(".drawer h2.lead"));
  out.legends[h.id] = text(doc.querySelector(".drawer .legend"));
  out.rows[h.id] = {nodes: doc.querySelectorAll(".drawer .nrow").length,
                    notSampled: doc.querySelectorAll(".drawer .nosample-row").length,
                    band: !!doc.querySelector(".drawer .crow.env")};
  go("h=" + encodeURIComponent(h.id) + "&n=0");   // its first node's own charts
  out.node[h.id] = text(doc.querySelector(".drawer .nodedetail"));
}
for (const win of ["15m", "1h", "3h"]) go("w=" + win);
go("");
out.nodeRows = Object.values(out.rows).reduce((a, r) => a + r.nodes, 0);
out.errors = errors;
console.log(JSON.stringify(out));
