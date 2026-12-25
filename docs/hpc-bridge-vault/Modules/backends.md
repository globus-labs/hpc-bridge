# backends.py

> [!abstract] Role
> Which backend runs what: the one module that names every kind of slice, so [[work_queue]] (its only importer) and the stop know none.

## How it works

- `for_batch(app, bid, rt, ensure_up, old)`: a batch outside a campaign runs on the session's compute block, by the route ([[counterpart_driver]] `serves`): [[counterpart_block]] on a personal route, [[session_block]] behind Globus Compute. `rt` None: a batch taken over from a server that is gone, whose block nothing here knows; its record names the kind (`batch.backend`, written by `kind_of`). Rows still out on a block of the other kind, after a resume, stay with the class that sent them ([[counterpart_block]] `Handover`).
- `for_opening(app)`: a campaign opened now runs on the bound endpoint's kind: [[mep_pool]] on a facility endpoint, else [[counterpart_pool]].
- `for_campaign(app, rec)`: by what was recorded when it opened, never by what is bound now. A [[counterpart_pool]] campaign's row names it (`backend`). `EarlierPool` stands for a campaign an earlier hpc-bridge opened on blocks its personal endpoint started (`why_not_driven`: its config carries `hpcb_block`): nothing runs, reads or ends one, and it closes by the clock.

> [!warning] A campaign keeps its kind
> Choosing by what is bound would end or read a pool through the wrong facility after a switch.

## What it doesn't do
- Run, settle or keep anything: it only chooses.

## See also
[[pool_backend]] · [[counterpart_pool]] · [[mep_pool]] · [[work_queue]] · [[session_block]] · [[counterpart_block]] · [[block_terms]]
