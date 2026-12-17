/* page.js — the node telemetry page: direction C, the timeline wall. One row per holder over the window (ordered by
   waste so far), expanding into one row per node; the fleet line and the legend above; the drawer for a holder's
   heatmap and a node's charts. The wall fits the page down to ~880 px (its time axis narrows); below that it scrolls
   inside its own box: the page never widens past the screen. */
boot({
  dir: "timeline wall",
  render(main, {win, sums, tot}) {
    main.replaceChildren(fleetLine(tot, win),
      legend({rampLabel: "Median utilisation", extra: el("span", {class: "item", text: "holder row: magenta bar = share of its nodes idle while billed · hatch from the top = share not reporting · ▸ opens its nodes"})}));
    const box = el("div", {class: "wallbox"});
    main.append(box);
    box.append(timelineWall(sums, win, main.clientWidth));
  },
});
