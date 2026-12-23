# backends.py

> [!abstract] Role
> Which pool a campaign gets: the one module that names the pool classes, so the queue and the stop know none.

## How it works

- `for_opening(app)`: a campaign opened now runs on the bound endpoint's kind, [[mep_pool]] on a facility endpoint, else [[parsl_pool]].
- `for_campaign(app, rec)`: by the config recorded when it opened, never by what is bound now. A facility endpoint's carries no `hpcb_block`.

> [!warning] A campaign keeps its kind
> Choosing by what is bound would end or read a pool through the wrong facility after a switch.

## What it doesn't do
- Choose a batch's backend: the session's block is built by [[session_block]] `for_batch`, from [[batch]].

## See also
[[pool_backend]] · [[parsl_pool]] · [[mep_pool]] · [[pool]] · [[session_block]]
