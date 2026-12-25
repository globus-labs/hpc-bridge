# backends.py

> [!abstract] Role
> Which backend runs what: the one module that names every kind of slice, so [[work_queue]] (its only importer) and the stop know none.

## How it works

- `for_batch(app, bid, rt, ensure_up, old)`: a batch outside a campaign runs on the session's compute block, by its kind (`Block.driver`): [[counterpart_block]] where the node program runs it, [[session_block]] where Globus Compute does. `rt` None: a batch taken over from a server that is gone, whose block nothing here knows; its record names the kind (`batch.backend`, written by `kind_of`). Rows still out on a block of the other kind, after a resume, stay with the class that sent them ([[counterpart_block]] `Handover`).
- `for_opening(app)`: a campaign opened now runs on the bound endpoint's kind: [[mep_pool]] on a facility endpoint; on one of the user's own [[parsl_pool]], or [[counterpart_pool]] when `HPC_BRIDGE_COUNTERPART_POOL=1`.
- `for_campaign(app, rec)`: by the config recorded when it opened, never by what is bound now, nor by what the flag says now. A facility endpoint's carries no `hpcb_block`; a [[counterpart_pool]] campaign's row names it (`backend`).

> [!warning] A campaign keeps its kind
> Choosing by what is bound would end or read a pool through the wrong facility after a switch.

## What it doesn't do
- Run, settle or keep anything: it only chooses.

## See also
[[pool_backend]] · [[parsl_pool]] · [[counterpart_pool]] · [[mep_pool]] · [[work_queue]] · [[session_block]] · [[counterpart_block]] · [[block_terms]]
