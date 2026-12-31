# block_runner.py

> [!abstract] Role
> What a session asks of its compute block, whatever runs it: two Protocols, no logic. A block is Parsl's (a user endpoint of Globus Compute submits the pilot, [[runner]] `GlobusRunner` talks to it) or a node job ([[counterpart_driver]]).

## How it works

- **The kind is decided once per yes**, where a block's request is made ([[warmth]] `_fresh_block`, which asks `warmth.DRIVERS`), and kept on the block's own record: `context.Block.driver`, None for Parsl's. A switch, a reap and a stop put a new `Block` in its place, so the next yes decides again.
- **`BlockRunner`** is what commands and checks go through: `submit`, `canary`, the reads of a check that is out, `look_up`, `close`. `GlobusRunner` satisfies it as it was. It is a view of the block: one that is rebuilt submits no job, and `close` ends none.
- **`BlockDriver`** is what only a node job has: `advance` (which only reads with `submit=False`), `cold`, `gone`, `landed`, `send`, `cancel`, `let_go`, and its job's `row`, `native`, `name`.
- **`BlockDrivers`** makes a driver: `fresh` for a new block, `adopt` for one an earlier server left ([[earlier]]).
- Values both sides pass: `Gone`, `Cold`, `Released`; `CommandLost`, a command nothing will answer any more, and `NotTakenOver`, a block that `adopt` could not take over: both in words for the user.

> [!warning] Rules a change must keep
> - **No other code asks which kind a block is by name.** It calls what is here, or asks whether the block has a driver where Parsl's side has a step the other does not need.
> - **`advance` runs off `app.lock`, the check under it.** The check (`canary`) only reads what the last `advance` kept: every scheduler command goes over the login shape, which takes that lock itself.

## See also
[[counterpart_driver]] · [[counterpart_block]] · [[runner]] · [[warmth]] · [[context]] · [[bring_up]] · [[commands]] · [[stopping]]
