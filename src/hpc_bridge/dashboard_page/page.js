/* page.js — the node telemetry page: the overview (overview.js) — one line of what bills now and one row per job —
   and a job's page (job.js) over it, opened from its row. The table fits the page down to ~1000 px; below that it
   scrolls inside its own box: the page never widens past the screen. */
boot({render: overview});
