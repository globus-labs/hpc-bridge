# backends.py

> [!abstract] Role
> Which backend runs what: the one module that names every kind of slice, so [[work_queue]] (its only importer) and the stop know none.

## How it works

- `for_batch(app, bid, rt, ensure_up, old)`: a batch outside a campaign runs on the session's compute block ([[session_block]] `for_batch`). `rt` None: a batch taken over from a server that is gone, whose block nothing here knows.
- `for_opening(app)`: a campaign opened now runs on the bound endpoint's kind, [[mep_pool]] on a facility endpoint, else [[parsl_pool]].
- `for_campaign(app, rec)`: by the config recorded when it opened, never by what is bound now. A facility endpoint's carries no `hpcb_block`.

> [!warning] A campaign keeps its kind
> Choosing by what is bound would end or read a pool through the wrong facility after a switch.

## What it doesn't do
- Run, settle or keep anything: it only chooses.

## See also
[[pool_backend]] · [[parsl_pool]] · [[mep_pool]] · [[work_queue]] · [[session_block]] · [[block_terms]]
